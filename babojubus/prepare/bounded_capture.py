"""Capture both pipes of a subprocess within byte and time limits."""

import os
import selectors
import subprocess
import threading
import time
from dataclasses import dataclass


_CHUNK_BYTES = 64 * 1024
MAX_GIT_STDERR_BYTES = 64 * 1024
OUTPUT_LIMIT_ERROR = "Git output exceeds the allowed size."
_PROCESS_CLEANUP_TIMEOUT = 0.1


@dataclass(frozen=True)
class _Captured:
    chunks: tuple[bytes, ...]
    eof: bool
    oversized: bool


class _Accumulator:
    def __init__(self, limit: int):
        self.limit = max(0, limit)
        self.total = 0
        self.chunks: list[bytes] = []
        self.eof = False
        self.oversized = False

    @property
    def read_size(self) -> int:
        return min(_CHUNK_BYTES, self.limit + 1 - self.total)

    def add(self, chunk: bytes) -> None:
        if chunk == b"":
            self.eof = True
        elif not isinstance(chunk, bytes):
            raise ValueError("Process stream read returned non-bytes.")
        elif self.total + len(chunk) > self.limit:
            self.oversized = True
        else:
            self.chunks.append(chunk)
            self.total += len(chunk)

    def snapshot(self) -> _Captured:
        return _Captured(tuple(self.chunks), self.eof, self.oversized)


@dataclass(frozen=True)
class _Observation:
    stdout: _Captured | None
    stderr: _Captured | None
    timed_out: bool
    error: BaseException | None
    readers_complete: bool = True


def _finish(
    process, observation: _Observation, command: list[str], timeout: float, stdout_message: str,
) -> tuple[int, bytes, bytes]:
    stdout, stderr = observation.stdout, observation.stderr
    if observation.timed_out:
        raise subprocess.TimeoutExpired(command, timeout)
    if stdout is not None and stdout.oversized:
        raise ValueError(stdout_message)
    if stderr is not None and stderr.oversized:
        raise ValueError(OUTPUT_LIMIT_ERROR)
    if observation.error is not None:
        raise observation.error
    returncode = process.poll()
    if (
        returncode is None or not observation.readers_complete
        or stdout is None or stderr is None or not stdout.eof or not stderr.eof
    ):
        raise ValueError("Git process streams did not reach EOF; failing closed.")
    return returncode, b"".join(stdout.chunks), b"".join(stderr.chunks)


def _terminate_process_bounded(process, cleanup_deadline: float) -> None:
    try:
        if process.poll() is None:
            try:
                process.kill()
            except BaseException:
                pass
        if process.poll() is None:
            try:
                process.wait(timeout=max(0.0, cleanup_deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                pass
            except BaseException:
                pass
    except BaseException:
        pass


def _emergency_cleanup(process, state: dict) -> None:
    """Best-effort bounded cleanup for failures outside a path's own guard.

    Only supervisor-owned streams are closed; reader-owned streams stay owned by
    their reader, and cleanup failures never replace the original exception.
    """
    cleanup_deadline = time.monotonic() + _PROCESS_CLEANUP_TIMEOUT
    try:
        _terminate_process_bounded(process, cleanup_deadline)
        for key in ("stdout", "stderr"):
            if state["owners"].get(key) == "supervisor":
                stream = getattr(process, key, None)
                if stream is not None:
                    try:
                        stream.close()
                    except BaseException:
                        pass
                state["owners"][key] = "closed"
    finally:
        state["cleanup_done"] = True


def _run_bounded_threads(
    process, *, state: dict, deadline: float, captures: dict[str, _Accumulator],
) -> _Observation:
    """Non-POSIX inspection fallback.

    Each stream has a lock-protected handoff. A reader must claim an unclaimed
    stream before touching it; cleanup atomically cancels unclaimed handoffs and
    closes those streams itself. A cancelled late reader never reads or closes
    the stream. Claimed streams remain owned by their readers.
    """
    lock = threading.Lock()
    handoff_lock = threading.Lock()
    handoffs = {
        "stdout": {"state": "pending", "stream": process.stdout},
        "stderr": {"state": "pending", "stream": process.stderr},
    }
    results: dict[str, _Captured] = {}
    first_error: BaseException | None = None
    abort_event = threading.Event()

    def record_error(error: BaseException) -> None:
        nonlocal first_error
        with lock:
            if first_error is None:
                first_error = error

    def claim(key: str):
        with handoff_lock:
            handoff = handoffs[key]
            if handoff["state"] != "pending":
                return None
            handoff["state"] = "claimed"
            state["owners"][key] = "reader"
            return handoff["stream"]

    def cancel(key: str) -> bool:
        with handoff_lock:
            handoff = handoffs[key]
            if handoff["state"] != "pending":
                return False
            handoff["state"] = "cancelled"
            state["owners"][key] = "supervisor"
            return True

    def mark_closed(key: str) -> None:
        with handoff_lock:
            if handoffs[key]["state"] == "claimed":
                handoffs[key]["state"] = "closed"

    def launch(key: str) -> None:
        stream = claim(key)
        if stream is None:
            return
        capture = captures[key]
        try:
            while not capture.eof and not capture.oversized:
                capture.add(stream.read(capture.read_size))
            if capture.oversized:
                abort_event.set()
        except BaseException as error:
            record_error(error)
            abort_event.set()
        finally:
            try:
                stream.close()
            except BaseException as error:
                record_error(error)
                abort_event.set()
            mark_closed(key)
            with lock:
                results[key] = capture.snapshot()
                if not capture.eof:
                    abort_event.set()

    threads: list[threading.Thread] = []
    timed_out = False
    try:
        for key in captures:
            thread = threading.Thread(target=launch, args=(key,), daemon=True)
            threads.append(thread)
            thread.start()
        while True:
            with lock:
                done = len(results)
            if done == 2 and process.poll() is not None:
                break
            if abort_event.is_set():
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            abort_event.wait(min(0.01, remaining))
    finally:
        cleanup_deadline = time.monotonic() + _PROCESS_CLEANUP_TIMEOUT
        try:
            _terminate_process_bounded(process, cleanup_deadline)
            for thread in threads:
                try:
                    thread.join(timeout=max(0.0, cleanup_deadline - time.monotonic()))
                except BaseException:
                    pass
            for key in ("stdout", "stderr"):
                if cancel(key):
                    stream = getattr(process, key, None)
                    if stream is not None:
                        try:
                            stream.close()
                        except BaseException:
                            pass
                    with handoff_lock:
                        handoffs[key]["state"] = "closed"
        finally:
            state["cleanup_done"] = True
    with lock:
        stdout, stderr = results.get("stdout"), results.get("stderr")
        error = first_error
    return _Observation(
        stdout, stderr, timed_out=timed_out, error=error,
        readers_complete=not any(thread.is_alive() for thread in threads),
    )


def _run_bounded_posix(
    process, *, state: dict, deadline: float, captures: dict[str, _Accumulator],
) -> _Observation | None:
    if os.name != "posix":
        return None
    selector = None
    try:
        try:
            stdout_fd = process.stdout.fileno()
            stderr_fd = process.stderr.fileno()
        except (AttributeError, OSError, ValueError):
            return None
        if not isinstance(stdout_fd, int) or not isinstance(stderr_fd, int) or stdout_fd == stderr_fd:
            return None
        try:
            selector = selectors.DefaultSelector()
            os.set_blocking(stdout_fd, False)
            os.set_blocking(stderr_fd, False)
            selector.register(stdout_fd, selectors.EVENT_READ, "stdout")
            selector.register(stderr_fd, selectors.EVENT_READ, "stderr")
        except BaseException:
            if selector is not None:
                try:
                    selector.close()
                except BaseException:
                    pass
                selector = None
            for fd in (stdout_fd, stderr_fd):
                try:
                    os.set_blocking(fd, True)
                except BaseException:
                    pass
            raise
        stdout, stderr = captures["stdout"], captures["stderr"]
        timed_out = False
        stream_error = None
        try:
            while True:
                both_eof = stdout.eof and stderr.eof
                if both_eof and process.poll() is not None:
                    break
                if stream_error is not None or stdout.oversized or stderr.oversized:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    timed_out = True
                    break
                if both_eof:
                    try:
                        process.wait(timeout=min(0.05, remaining))
                    except subprocess.TimeoutExpired:
                        pass
                    continue
                try:
                    ready = selector.select(timeout=min(0.05, remaining))
                except OSError as error:
                    stream_error = error
                    break
                for key, _mask in ready:
                    capture = captures[key.data]
                    if not capture.eof:
                        try:
                            chunk = os.read(key.fd, capture.read_size)
                        except BlockingIOError:
                            continue
                        except OSError as error:
                            stream_error = error
                            break
                        capture.add(chunk)
                    if capture.eof:
                        try:
                            selector.unregister(key.fd)
                        except (KeyError, ValueError):
                            pass
                    elif capture.oversized:
                        break
        finally:
            try:
                if selector is not None:
                    selector.close()
                    selector = None
            except BaseException:
                pass
            _terminate_process_bounded(process, time.monotonic() + _PROCESS_CLEANUP_TIMEOUT)
            # Supervisor owns both streams in this loop; no reader thread holds a pipe lock.
            for key in ("stdout", "stderr"):
                if state["owners"].get(key) == "supervisor":
                    stream = getattr(process, key, None)
                    if stream is not None:
                        try:
                            stream.close()
                        except BaseException as error:
                            if stream_error is None:
                                stream_error = error
                    state["owners"][key] = "closed"
            state["cleanup_done"] = True
        return _Observation(stdout.snapshot(), stderr.snapshot(), timed_out=timed_out, error=stream_error)
    finally:
        if selector is not None:
            try:
                selector.close()
            except BaseException:
                pass


def run(
    command: list[str], *, env: dict[str, str], timeout: float,
    max_stdout: int, stdout_message: str, max_stderr: int = MAX_GIT_STDERR_BYTES,
) -> tuple[int, bytes, bytes]:
    """Run one child and return bounded stdout and stderr after complete capture."""
    captures = {"stdout": _Accumulator(max_stdout), "stderr": _Accumulator(max_stderr)}
    process = None
    state = None
    try:
        process = subprocess.Popen(
            command, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        state = {
            "owners": {"stdout": "supervisor", "stderr": "supervisor"},
            "cleanup_done": False,
        }
        deadline = time.monotonic() + timeout
        observation = _run_bounded_posix(process, state=state, deadline=deadline, captures=captures)
        if observation is None:
            observation = _run_bounded_threads(process, state=state, deadline=deadline, captures=captures)
        return _finish(process, observation, command, timeout, stdout_message)
    except BaseException:
        if process is not None:
            if state is None:
                state = {
                    "owners": {"stdout": "supervisor", "stderr": "supervisor"},
                    "cleanup_done": False,
                }
            if not state["cleanup_done"]:
                _emergency_cleanup(process, state)
        raise

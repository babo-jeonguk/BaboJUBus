"""Wait for facts in delivery integration tests."""

import asyncio


_WAIT_SECONDS = 30.0


async def wait_until(predicate, *, description: str, timeout: float = _WAIT_SECONDS):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        observed = predicate()
        if observed:
            return observed
        await asyncio.sleep(0.01)
    raise AssertionError(f"Did not observe {description} within {timeout:g}s")


async def wait_for_receipt(
    doorbell, notification_id: str, state: str, *, timeout: float = _WAIT_SECONDS,
):
    def current():
        receipt = doorbell.notification_receipt(notification_id)
        return receipt if receipt["state"] == state else None

    return await wait_until(
        current,
        description=f"notification {notification_id!r} in state {state!r}",
        timeout=timeout,
    )

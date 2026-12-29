"""Local diagnostics. Never open the queue, start a worker or contact a service."""
import os
import stat
from pathlib import Path
from typing import Literal, NotRequired, TypedDict

from .configuration.settings import Config, oauth_workers, resolve_config_path, smtp_facts
from .dispatch.profiles import load_catalog, resolve_profiles_path


class _Check(TypedDict):
    code: str
    status: Literal["passed", "failed", "skipped"]


class DoctorReport(TypedDict):
    ok: bool
    config: str | None
    workers: list[str]
    oauth_workers: list[str]
    checks: list[_Check]
    profiles: NotRequired[int]
    remote_default_worker: NotRequired[str | None]
    standalone_default_worker: NotRequired[str | None]


def render_text(report: DoctorReport) -> str:
    lines = [
        f"Config: {report['config']}",
        "Workers: " + (", ".join(report["workers"]) or "unknown"),
        "OAuth workers: " + (", ".join(report["oauth_workers"]) or "none confirmed"),
    ]
    for field in ("remote_default_worker", "standalone_default_worker"):
        if field in report:
            lines.append(f"Configured default: {report[field] or '(none)'}")
    if "profiles" in report:
        lines.append(f"Profiles: {report['profiles']} configured")
    lines.extend(f"{check['status']} {check['code']}" for check in report["checks"])
    return "\n".join(lines)


def diagnose(explicit: str | None, *, include_profiles: bool = False, profiles_file: str | None = None) -> DoctorReport:
    report: DoctorReport = {"ok": True, "config": None, "workers": [], "oauth_workers": [], "checks": []}

    def check(code: str, status: Literal["passed", "failed", "skipped"] = "passed"):
        report["checks"].append({"code": code, "status": status})
        if status == "failed":
            report["ok"] = False

    try:
        path = Path(resolve_config_path(explicit))
        report["config"] = str(path)
        if ".." in path.parts or any(p.is_symlink() for p in (*reversed(path.parents), path)):
            check("CONFIG_UNSAFE_PATH", "failed")
            return report
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            check("CONFIG_NOT_REGULAR", "failed")
            return report
        if os.name == "posix":
            for item, mode, code in ((path.parent.stat(), 0o700, "DIRECTORY_PERMISSIONS"),
                                     (info, 0o600, "CONFIG_PERMISSIONS")):
                private = item.st_uid == os.geteuid() and stat.S_IMODE(item.st_mode) == mode
                check(code, "passed" if private else "failed")
            if not report["ok"]:
                return report
        else:
            check("CONFIG_ACL", "skipped")
        config = Config.load_verified(path)
    except FileNotFoundError:
        check("CONFIG_MISSING", "failed")
        return report
    except OSError:
        check("CONFIG_INACCESSIBLE", "failed")
        return report
    except ValueError:
        check("CONFIG_INVALID", "failed")
        return report

    check("CONFIG_VALID")
    report["workers"] = sorted(config.workers)
    if config.remote is not None:
        # Only the Hub knows its registrations, so nothing here can tell whether this ID is one.
        report["remote_default_worker"] = config.remote.default_worker
    elif config.mode == "standalone":
        report["standalone_default_worker"] = config.default_worker
        if config.default_worker is not None and config.default_worker not in config.workers:
            check("DEFAULT_WORKER_NOT_REGISTERED", "failed")
    if include_profiles:
        try:
            path_to_profiles = resolve_profiles_path(profiles_file, config=report["config"])
        except ValueError:
            check("PROFILES_INVALID", "failed")
        else:
            if profiles_file is None and not os.path.lexists(path_to_profiles):
                check("PROFILES", "skipped")
            else:
                try:
                    report["profiles"] = len(load_catalog(path_to_profiles))
                except ValueError:
                    check("PROFILES_INVALID", "failed")
                else:
                    check("PROFILES_VALID")
    if config.oauth:
        report["oauth_workers"] = sorted(worker.worker_id for worker in oauth_workers(config) if worker.subject)
        if report["oauth_workers"]:
            check("OAUTH_CONFIGURED" if report["oauth_workers"] == report["workers"] else "OAUTH_PARTIAL")
        else:
            check("OAUTH_SUBJECT_MISSING", "failed")
    else:
        check("OAUTH", "skipped")

    mail = (smtp_facts(config, worker) for worker in config.workers.values())
    senders = {facts.password_env: facts for facts in mail if facts.config and facts.sender}
    if senders:
        if None in senders:
            check("SMTP_SENDER_MISSING", "failed")
        elif not all(facts.credential(os.environ) for facts in senders.values()):
            check("SMTP_PASSWORD_MISSING", "failed")
        else:
            check("SMTP_PASSWORD_PRESENT")
    else:
        check("SMTP", "skipped")
    for code in ("WORKER_SERVICE", "HTTPS_CONNECTIVITY", "NOTIFICATION_DELIVERY"):
        check(code, "skipped")
    return report

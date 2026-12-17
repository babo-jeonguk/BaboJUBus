"""Local diagnostics. Never open the queue, start a worker or contact a service."""
import os
import stat
from pathlib import Path

from .config import Config, resolve_config_path


def diagnose(explicit: str | None) -> dict:
    checks = []
    report = {"ok": True, "config": None, "workers": [], "oauth_workers": [], "checks": checks}

    def check(code: str, status: str = "passed"):
        checks.append({"code": code, "status": status})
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
        config = Config.load(path)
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
    if config.oauth:
        report["oauth_workers"] = [key for key in report["workers"] if config.workers[key].oauth_subject]
        if report["oauth_workers"]:
            check("OAUTH_CONFIGURED" if report["oauth_workers"] == report["workers"] else "OAUTH_PARTIAL")
        else:
            check("OAUTH_SUBJECT_MISSING", "failed")
    else:
        check("OAUTH", "skipped")

    senders = {w.owner_email.lower() for w in config.workers.values() if w.owner_email}
    if config.smtp and senders:
        variables = config.smtp.password_env_by_sender
        if senders - variables.keys():
            check("SMTP_SENDER_MISSING", "failed")
        elif not all(os.environ.get(variables[s]) for s in senders):
            check("SMTP_PASSWORD_MISSING", "failed")
        else:
            check("SMTP_PASSWORD_PRESENT")
    else:
        check("SMTP", "skipped")
    for code in ("WORKER_SERVICE", "HTTPS_CONNECTIVITY", "NOTIFICATION_DELIVERY"):
        check(code, "skipped")
    return report

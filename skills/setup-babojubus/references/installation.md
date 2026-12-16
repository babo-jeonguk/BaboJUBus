# Installation, Paths, and Config Precedence

Installation lanes, Windows/WSL boundaries, config precedence, and private permission rules bundled with [SKILL.md](../SKILL.md).

## 1. Prerequisites

- **Local host:** Python 3.11+ and Git.
- **ChatGPT Dot connection:** Public HTTPS endpoint (TLS reverse proxy or supported Secure MCP Tunnel) and an OAuth 2.1 provider supporting authorization code + PKCE with `RS256` access tokens.
- Verify available tools before installing: `python3 --version`, `git --version`, and `command -v uv pipx babojubus` (on Windows PowerShell: `py -3 --version`, `git --version`, `where.exe babojubus`).

## 2. Installation lanes

Choose one lane; do not mix tool-installed launchers with editable checkout environments unintentionally.

### Option A: Tool install without cloning (recommended)

BaboJUBus is installed from Git (not PyPI). Pin a reviewed Git tag or full commit SHA (`@<commit-or-tag>`) for reproducible installs:

```sh
# uv tool (replace <commit-or-tag> with the reviewed ref)
uv tool install "git+https://github.com/babo-jeonguk/BaboJUBus.git@<commit-or-tag>"

# or pipx
pipx install "git+https://github.com/babo-jeonguk/BaboJUBus.git@<commit-or-tag>"
```

Verify the stable absolute launcher path and actual installed revision after installation:

- **POSIX:** `cli="$(command -v babojubus)"` and `"$cli" --help`
- **Windows PowerShell:** `$cli = (Get-Command babojubus -CommandType Application).Source` (or `where.exe babojubus`)
- Confirm the installed revision matches the pinned commit/tag (for example via `uv tool list` / `pipx list --include-injected` or checking package `direct_url.json` metadata in the tool venv).

### Option B: Source checkout (development only)

Gate installation on checkout success and an exact match against the reviewed commit SHA before creating `.venv`:

```sh
set -e
expected_sha="<reviewed-40-char-commit-sha>"
git clone https://github.com/babo-jeonguk/BaboJUBus.git
cd BaboJUBus
git checkout --detach "$expected_sha"
[ "$(git rev-parse HEAD)" = "$expected_sha" ]
python3 -m venv .venv
.venv/bin/pip install -e .
```

- **POSIX launcher:** `/absolute/path/to/BaboJUBus/.venv/bin/babojubus`
- **Windows PowerShell:** `.venv\Scripts\pip install -e .` and `C:\absolute\path\to\BaboJUBus\.venv\Scripts\babojubus.exe`

## 3. Windows and WSL separation

- Treat Windows native (`%APPDATA%`, PowerShell `PATH`, Windows `.exe` launchers) and WSL (`$HOME`, `$XDG_CONFIG_HOME`, POSIX `PATH`, Linux launchers) as separate environments.
- Do not cross-register a WSL binary in a Windows MCP client/Task Scheduler (or vice versa) without explicit path bridging, and keep `config.json` and SQLite state on the same OS filesystem as the processes that open them.

## 4. Config precedence and private permissions

Runtime config resolution order across `worker`, `dispatcher`, `dispatch`, and `status` (`prepare` and `--help` read no config):

| Priority | Source | Rules |
| --- | --- | --- |
| 1 | Global `--config PATH` (before subcommand) | Relative paths anchor once lexically to caller CWD without dereferencing symlinks. |
| 2 | `BABOJUBUS_CONFIG` env var | Must be an absolute path after optional current-user `~` expansion (no `~user`, blank values, or shell interpolation). |
| 3 (Linux / WSL) | `$XDG_CONFIG_HOME/babojubus/config.json` or `~/.config/babojubus/config.json` | Empty or relative `XDG_CONFIG_HOME` falls back to `~/.config`. |
| 3 (macOS) | `~/Library/Application Support/babojubus/config.json` | User Application Support directory. |
| 3 (Windows) | `%APPDATA%\babojubus\config.json` | Falls back to `<home>\AppData\Roaming\babojubus\config.json` if `APPDATA` is unset/empty; malformed `APPDATA` errors. |

- `./.babojubus/config.json` is never probed implicitly, and missing or invalid configs never fall back.
- Relative `database` paths resolve against `config.json`'s lexical parent directory; absolute `database` paths are used as-is.
- Pin literal absolute paths for both `$cli` and `$config` in services and MCP registrations.
- **Permissions:** On POSIX, require a canonical absolute path with no `..`/`.` segments or symlinked ancestors, create new dedicated directories under `umask 077` (verifying ownership and `0700` mode without calling `chmod`), create `config.json` exclusively, and immediately verify the created file is a regular user-owned `0600` file (stop if default ACLs granted broader permissions). On Windows, restrict directory and file ACLs to the current user (`icacls` removing inherited broad access). Avoid shared directories or symlinked destinations, and never overwrite an existing `config.json` silently.

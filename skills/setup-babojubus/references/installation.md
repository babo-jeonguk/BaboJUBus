# Installation, Paths, and Config Precedence

## 1. Prerequisites

- **Local host:** Python 3.11+ and Git.
- **Managed (unattended) host:** an independently approved, verified release and its verified operations kit from the operator. `uv`, `pipx`, `git+` and a checkout at a pinned ref are for local or development use only; they are not sufficient for a managed host and have no in-place upgrade path. If the verified operations kit is absent on a Dispatcher host, stop and ask the operator for the verified kit; never fall back to `pipx`, `uv`, `git+` or a checkout.
- **Standalone ChatGPT Dot connection:** Public HTTPS endpoint (TLS reverse proxy or supported Secure MCP Tunnel) and an OAuth 2.1 provider supporting authorization code + PKCE with `RS256` access tokens.
- Verify available tools before installing: `python3 --version`, `git --version`, and `command -v uv pipx babojubus` (on Windows PowerShell: `py -3 --version`, `git --version`, `where.exe babojubus`).

## 2. Choose one installation method (local or development only)

These methods are for local, standalone or development testing. Do not use them to install or upgrade a managed Hub or Dispatcher.

### Option A: Tool install without cloning (recommended for local use)

Pin a reviewed Git tag or full commit SHA.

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
- Use launchers, services, config and SQLite files from the same environment.

## 4. Config precedence and private permissions

Pin absolute launcher and config paths in services and MCP registrations. Resolution uses `--config` before the subcommand, then absolute `BABOJUBUS_CONFIG`, then the platform default. Check the selected path with `"$cli" doctor --json`. Select checkout-local `./.babojubus/config.json` explicitly.

Set `$config` to the absolute path. Platform defaults follow.

- Linux/WSL — `${XDG_CONFIG_HOME:-$HOME/.config}/babojubus/config.json` (use the home default for relative XDG paths)
- macOS — `$HOME/Library/Application Support/babojubus/config.json`
- Windows — `%APPDATA%\babojubus\config.json`

- Relative `database` paths resolve against `config.json`'s lexical parent directory; absolute `database` paths are used as-is.
- Create a new private directory under `umask 077` and create the file exclusively. Use a canonical path without symlinked ancestors. Verify ownership and modes after default ACLs apply (directory `0700`, regular file `0600`), or Windows user-only ACLs. Preserve existing configs and merge requested changes.

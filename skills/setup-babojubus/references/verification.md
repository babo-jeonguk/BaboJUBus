# Layered Verification and Diagnostics

Verification layers and failure diagnostics bundled with [SKILL.md](../SKILL.md). Do not run Layers 2–3 without explicit user approval; if skipped, report end-to-end connectivity as **unverified**. Layers 2–3 use a nonsensitive snapshot-only smoke test by default. Test read-only pinned GitHub access only for `committed_paths` with non-sensitive material and an independent trusted basis; never request credentials or broaden permissions automatically, and stay snapshot-only if `committed_paths` is absent or empty, or repository identity, pinning, or access is uncertain.

## Layer 1a: Static inspection and CLI help check

Run `PYTHONDONTWRITEBYTECODE=1 "$cli" --json-errors --config "$config" doctor --json` with the trusted installed CLI. Omit the config option to discover the runtime default. Exit 1 returns failed checks. Verify the path and static checks. For OAuth, confirm the target ID appears in `oauth_workers`. Inspect only gaps separately. SMTP presence describes the current process, and skipped checks require separate verification.

1. **Read-only filesystem & config inspection (zero writes):** Verify `$config` exists at the intended canonical absolute path, has no symlinked ancestors, is not in a shared directory, is a regular user-owned `0600` file inside a user-owned `0700` directory (or Windows user-only ACL), validates against the config schema, keeps SMTP secrets off the worker side, and check whether `babojubus worker` or the HTTPS proxy/tunnel is already running (never start a duplicate worker instance against the same config/port).
2. **CLI launcher check (process execution):** Confirm `$cli` is the pinned absolute binary at the expected revision and run `PYTHONDONTWRITEBYTECODE=1 "$cli" --help` (avoiding `.pyc` writes while confirming the CLI entry point).

## Layer 1b: Local worker startup check (stateful)

Starting `babojubus worker` opens the configured SQLite database and atomically initializes the fresh v2 database/sentinel if absent. Legacy or unknown databases are refused without mutation, so use a fresh `database` path for v2. Run this check only when no worker service is already running and DB initialization is intended: confirm `"$cli" --json-errors --config "$config" worker --oauth` (or bearer mode for local tests) starts cleanly on the intended bind, which defaults to `127.0.0.1:<port>` and is selectable with `--host`, without config or auth-verifier errors. Bearer-mode tests are limited to `127.0.0.1`, `::1` (including equivalent IPv6 spellings), or case-insensitive `localhost`; other valid binds require `--oauth`, and `127/8` or DNS names that resolve to loopback are not treated as loopback.

## Layer 2 & Layer 3: Authorized live connection tests

`channel="none"` is not a dry-run. It writes and queues a real task in SQLite while suppressing notification delivery. Likewise, `status` is a write operation (`readOnlyHint=False`) that expires stale claims globally.

Keep one frozen set of trusted bindings (`$cli`, `$config`, `$worker`, fresh non-sensitive `$batch_id`, approved `$channel`) across preparation, inspection, dispatch, and status checks—and strictly separate preparation from external dispatch:

1. **Prepare in a private directory (no dispatch):**
   - Choose the authorized worktree root `$repo_root` and create a private temp directory (`umask 077`, `0700` on POSIX / user-only ACL on Windows).
   - Pick one committed, non-sensitive regular file (`$test_file`) in the authorized test repository (`$project`) and write a short read-only UTF-8 instruction to `$work/task-1.md`.
   - Prepare the task JSON (abort without dispatching if `prepare` fails) and record the frozen bindings in a plain-data manifest (`bindings.txt`, rejecting embedded CR/LF and never sourced or executed):
     ```sh
     head="$(env -i PATH="$PATH" GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 git --no-replace-objects -C "$repo_root" rev-parse --verify --end-of-options 'HEAD^{commit}')" || exit 1
     "$cli" --json-errors prepare --repo "$repo_root" --project "$project" \
       --model gpt-6.3-astra --effort high --instruction-file "$work/task-1.md" \
       --base "$head" --head "$head" --include="$test_file" > "$work/task-1.json"
     ```
2. **Pre-dispatch inspection (required before sending):**
   - Inspect `$work/task-1.json` (selected file snapshot, identical base and head SHAs, instruction text) and the frozen bindings (`$batch_id`, `$worker`, `$channel`, `$config`) to verify zero secrets, credentials, tokens, configs, DBs, or logs are included.
   - Verify the exact inspected file (`$work/task-1.json`) and trusted bindings are unchanged before dispatching (for example by checking its path/digest if crossing steps).
3. **Dispatch and verify status with the same pinned bindings:**
   ```sh
   "$cli" --json-errors --config "$config" dispatch "$batch_id" --worker "$worker" \
     --channel "$channel" --task "$work/task-1.json"
   ```
   Remove `$work` only after dispatch succeeds; preserve `$work` and its manifest on any unresolved failure.
   - **Layer 2 (`channel="none"`):** Run Steps 1–3 with explicit approval, a fresh `$batch_id`, and `channel="none"`. Confirm `notification.state == "disabled"` (zero transport attempts), ask Dot directly to claim `"$batch_id"` over MCP, then poll boundedly with the same pinned `$cli`, `$config`, and `$batch_id` (fast workers may transition past intermediate `queued`/`claimed` states before a poll):
     ```sh
     "$cli" --json-errors --config "$config" status "$batch_id"
     ```
     Read `result.body` once terminal (`completed`, `unverified`, or `blocked`). Separate MCP claim/response verification from task outcome—proceed to Layer 3 only after confirming Dot claimed the batch and returned a valid MCP response (and resolve any blocker if the task ended `blocked` due to auth/access errors).
   - **Layer 3 (`channel="auto"`):** Only after Layer 2 succeeds and with explicit approval, repeat Steps 1–3 with a **new** `$batch_id` and `channel="auto"` (never reuse Layer 2's ID), then wait boundedly using the same pinned `$cli`, `$config`, and `$batch_id`:
     ```sh
     "$cli" --json-errors --config "$config" status "$batch_id" --wait 120
     ```
     Confirm `notifications` records the expected transport attempt (`smtp` or `mcp-events`) separately from task completion and `result.body`.

## Layer 4: Background service restart check

When background services are installed, obtain approval before restarting because restarts can interrupt active leases or in-flight requests. Restart both the worker and proxy/tunnel services when safe, and confirm both return healthy and remain reachable over HTTPS.

## Failure diagnostics

| Symptom | Root cause & action |
| --- | --- |
| HTTP `401 Unauthorized` on `/mcp` | OAuth token verification failed. Verify `RS256` signature, `iss == oauth.issuer`, `aud == oauth.resource_url`, `scope` includes `oauth.scope`, unexpired `exp`, token size `<= 16 KiB`, and `sub == workers.<id>.oauth_subject`. |
| HTTP `421` / invalid `Host` header | Worker DNS rebinding protection rejects a `Host` header (including port) that is not one of the allowed authorities. Compare the forwarded `Host` and port with the allowed authorities in [the Connection guide](connection.md). A wildcard listener (`0.0.0.0` or `::`) does not authorize a wildcard `Host` authority. Configure the HTTPS reverse proxy or tunnel to forward an allowed authority. |
| `notification.state == "disabled"` | Zero transport attempts: either `channel="none"` was requested, or neither SMTP (`smtp` + `dot_email` + `owner_email`) nor an active MCP Events subscription exists for the worker. Fix configuration or confirm Dot subscribed to `bridge.work_available`. |
| `notification.state == "sending"` | Delivery was claimed and may still be in flight or was interrupted (duplicate-delivery risk). Inspect status and webhook/mail server logs before ringing with a new `request_id`. |
| `No SMTP credential is configured` | The env var named in `smtp.password_env_by_sender` is unset or empty in the process running `dispatch` or `dispatcher` (or missing from the MCP client's `env` block). |
| `Could not load config at ...` | Config path missing, invalid JSON/schema, or wrong precedence (`--config` > `BABOJUBUS_CONFIG` > platform default). No silent fallback occurs. |
| Tasks stay `queued` while Dot is reachable | Check whether the worker already holds 6 active unexpired leases across all batches, or whether the worker or HTTPS proxy/tunnel service stopped. |

# Locate the failure

Use the symptom or sanitized receipt. For local configuration issues, run this static check with a trusted installed CLI in the affected environment. If unavailable, recommend installation or upgrade.

```sh
babojubus doctor --json
```

For an explicitly identified config, place `--config "$config"` before `doctor`. Confirm the reported path corresponds to the affected process. Exit 1 still returns a report. Skipped checks establish nothing about service health.

| Evidence | Next check |
| --- | --- |
| Missing, invalid, or unsafe config | Verify the intended path, regular file, owner and permissions before repair. Shell and service defaults may differ. |
| Remote connection | Compare the reported origin, Hub and node IDs with operator records. Only `server_confirmed: true` in a fresh `remote status` confirms identity. Worker and mail settings live on the Hub. |
| OAuth missing or skipped, HTTP 401 | For OAuth, check that the target ID appears in `oauth_workers`. A mixed setup can pass with only some IDs listed. Verify issuer, resource URL ending in /mcp, scope and worker subject. |
| HTTP 421 or unreachable worker | For 421, check the forwarded `Host` against the worker's allowed authorities. For an unreachable worker, check the proxy's backend address and its routes for `/mcp` and `/.well-known/oauth-protected-resource/mcp`. `doctor --json` checks configuration, not live routing. |
| GitHub repository or commit unavailable or denied | Treat this as an independent connector failure, not a BaboJUBus OAuth error. Fall back to supplied snapshots, report the limitation, and do not request credentials or expand permissions automatically. |
| SMTP sender or password missing | Check the sender mapping and the sending process environment (standalone Dispatcher or Hub). A shell result cannot establish what a running service inherited. Keep SMTP secrets in that process environment. |
| Disabled notice | Check the original channel and whether Dot subscribed to bridge.work_available. |
| Failed, uncertain or accepted notice | The batch may already be running. Recommend inspecting the existing batch before any reminder. Never recommend resubmission for a notification failure. |

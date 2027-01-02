# Changelog

## 0.3.7

- The same app as 0.3.6. That version was tagged, but its release files were never built because a check failed on a test file.

## 0.3.6

- When the sign-in service fails for a moment, Storage asks it once more. If there is still no answer, the drive, `/o` and `/mcp` answer 503 with `Retry-After`. They used to answer 401 or 403, as if access had been taken away.
- A sign-in that fails on the way back to the app shows a page, in Japanese or English, that says what happened and offers to sign in again. It used to show raw JSON.

## 0.3.5

- Session and sign-in cookies are marked `Secure` when the configured public app or callback URL is HTTPS, including behind a TLS-terminating proxy.
- The MCP server reports the package version instead of the stale `0.2.4`.
- The Edge v2 module pins the rebuilt Worker by commit and SHA-256.

## 0.3.0

- Replaced app-local `tksvc_` HMAC grants with current-state Takosumi Interface OAuth verification without static Interface id/revision module inputs.
- Isolated `/o` data by resolved InterfaceBinding id.
- Added `mcp.invoke` Interface OAuth while retaining an explicit direct/self-host bearer option.
- Removed generated signing, MCP, admin, and session credentials plus all credential Outputs.
- Removed reserved `app_deployment` / `service_exports` Outputs and the Takosumi provider wrapper.
- Added restartable legacy-key migration and provider-credential pre-destroy R2 cleanup with the canonical Takosumi provider-configuration envelope, explicit default-Cloudflare binding semantics, and explicit standalone direct mode.
- Kept the random provider as a v0.2.x state-destroy bridge only; no random resources remain.

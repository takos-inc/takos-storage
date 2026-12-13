# Takos Storage on `takos-inc/edge` `1.0.1`

This OpenTofu module deploys Takos Storage to any Takoform v1 (`takoform.com/v1`) Host implementing Edge Forms `1.0.0` using `registry.opentofu.org/takos-inc/edge` `~> 1.0` (locked at `1.0.1`, including Takoserver at `https://api.takoserver.com`).

## Resources Provisioned

- `edge_module_worker` — portable Worker identity
- `edge_object_bucket` (`BUCKET`) — workspace Drive and `/o` object store
- `edge_worker_bundle`, `edge_worker_version` (using write-only `private_inputs_wo` + `private_inputs_wo_version`), and `edge_worker_deployment`
- `edge_worker_endpoint` (`depends_on = [edge_worker_deployment.worker]`) — assigns the canonical HTTPS endpoint URL once the deployment is active

## Pinned Artifacts & Takosumi v2.6 1-Tap Install

`variables.tf` pins the immutable `v0.3.1` `WorkerBundle/1.0.0` JSON manifest by commit SHA and SHA-256 digest (direct HTTP 200, zero redirects, `identity` encoding). Install directly via Takosumi:

```text
https://app.takosumi.com/install?git=https%3A%2F%2Fgithub.com%2Ftakos-inc%2Ftakos-storage.git&path=deploy%2Ftakoform-edge-v1
```

To deploy a custom build instead, build `dist/worker.js` with `bun run build:worker`, publish `worker.js` and `worker-manifest.json` to a direct HTTP 200 static origin (no 3xx redirects, no compressed `Content-Encoding`), and override `worker_manifest_url` and `worker_manifest_sha256`:

```json
{
  "entrypoint": "worker.js",
  "files": [
    {
      "path": "worker.js",
      "url": "https://artifacts.example.com/takos-storage/worker.js",
      "sha256": "<64-hex-sha256>",
      "mediaType": "application/javascript+module"
    }
  ]
}
```

## Secrets & Write-Only Rotation

All secrets (`APP_SESSION_SECRET`, optional `OIDC_CLIENT_SECRET`, and optional `PUBLISHED_MCP_AUTH_TOKEN`) are delivered via OpenTofu write-only `private_inputs_wo` + `private_inputs_wo_version` and are never written to `edge_worker_version` state.

- **1-tap default**: Leaving `app_session_secret` empty generates a 32-byte key once via `random_bytes`.
- **Zero-secret OpenTofu state**: Supply `app_session_secret` explicitly via `TF_VAR_app_session_secret` so `random_bytes` count drops to `0`.
- **Rotating secrets**: Pass updated values and increment `private_inputs_version`.

## CLI Quickstart

```bash
export TAKOFORM_ENDPOINT="https://api.takoserver.com"
export TAKOFORM_TOKEN="<host-bearer-token>"
export TAKOFORM_ALLOWANCE_ID="<allowance-id>"
export TF_VAR_takosumi_capsule_id="<capsule-id>"
export TF_VAR_takosumi_accounts_issuer_url="https://accounts.example.com"
export TF_VAR_takosumi_accounts_client_id="<oidc-client-id>"
export TF_VAR_app_session_secret="$(openssl rand -hex 32)"

tofu -chdir=deploy/takoform-edge-v1 init
tofu -chdir=deploy/takoform-edge-v1 apply
```

## Validation

```bash
tofu -chdir=deploy/takoform-edge-v1 init -backend=false -lockfile=readonly
tofu -chdir=deploy/takoform-edge-v1 validate
tofu -chdir=deploy/takoform-edge-v1 test
```

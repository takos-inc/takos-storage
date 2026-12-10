# Takos Storage on `takos-inc/edge` `1.0.1`

This OpenTofu module deploys Takos Storage to any Takoform v1 (`takoform.com/v1`) Host implementing Edge Forms `1.0.0` using `registry.opentofu.org/takos-inc/edge` `~> 1.0` (including Takoserver at `https://api.takoserver.com`).

## Resources provisioned

- `edge_module_worker` — portable Worker identity
- `edge_object_bucket` (`BUCKET`) — workspace Drive and `/o` object store
- `edge_worker_bundle`, `edge_worker_version` (using write-only `private_inputs_wo` + `private_inputs_wo_version`), and `edge_worker_deployment`
- `edge_worker_endpoint` (`depends_on = [edge_worker_deployment.worker]`) — assigns the canonical HTTPS endpoint URL once the deployment is active

## Artifact manifest format

Takoform Edge Hosts fetch `WorkerBundle/1.0.0` artifacts anonymously with `redirect: "manual"` and `accept-encoding: identity` over public DNS HTTPS:

- No 3xx redirects (do not pass a GitHub `releases/download` redirect URL).
- No compressed `Content-Encoding` (serve identity bytes).
- Strict JSON manifest (`worker-manifest.json`):
  `{ "entrypoint": "worker.js", "files": [{ "path": "worker.js", "url": "https://...", "sha256": "<64-hex>", "mediaType": "application/javascript+module" }] }`.

Build `dist/worker.js` with `bun run build:worker`, publish `worker.js` and `worker-manifest.json` to a direct HTTP 200 static origin, and pass `worker_manifest_url` and `worker_manifest_sha256`.

## CLI quickstart

```bash
export TAKOFORM_ENDPOINT="https://api.takoserver.com"
export TAKOFORM_TOKEN="<host-bearer-token>"
export TAKOFORM_ALLOWANCE_ID="<allowance-id>"
export TF_VAR_worker_manifest_url="https://artifacts.example.com/takos-storage/v0.3.0/worker-manifest.json"
export TF_VAR_worker_manifest_sha256="<64-hex-sha256-of-manifest>"
export TF_VAR_takosumi_capsule_id="<capsule-id>"
export TF_VAR_takosumi_accounts_issuer_url="https://accounts.example.com"
export TF_VAR_takosumi_accounts_client_id="<oidc-client-id>"
export TF_VAR_app_session_secret="$(openssl rand -hex 32)"

tofu -chdir=deploy/takoform-edge-v1 init
tofu -chdir=deploy/takoform-edge-v1 apply
```

To rotate any write-only secret (`app_session_secret`, `takosumi_accounts_client_secret`, or `published_mcp_auth_token`), update its value and bump `private_inputs_version`.

## Validation

```bash
tofu -chdir=deploy/takoform-edge-v1 init -backend=false
tofu -chdir=deploy/takoform-edge-v1 validate
tofu -chdir=deploy/takoform-edge-v1 test
```

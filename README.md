# Takos Storage

Standalone workspace object store, Drive web UI, and MCP file server built as a portable Worker backed by an object bucket (`BUCKET`).

Repository: <https://github.com/takos-inc/takos-storage>

## Launch Options

| Target                           | Path                                                                             | Notes                                                                                               |
| -------------------------------- | -------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| Takosumi v2.6 / Takoform Edge v1 | [`deploy/takoform-edge-v1/`](deploy/takoform-edge-v1/README.md)                  | 1-tap install (`takos-inc/edge` `1.0.1`), `edge_object_bucket`, pinned `v0.3.1` WorkerBundle        |
| Local development                | `bun run dev`                                                                    | Bun server with filesystem-backed R2 adapter (`.data/takos-storage`)                                |
| Docker Compose                   | [`deploy/docker/`](deploy/docker/)                                               | Self-hosted container with persistent `/data` volume                                                |
| Cloudflare Direct (OpenTofu)     | [`deploy/cloudflare/`](deploy/cloudflare/README.md) or root [`main.tf`](main.tf) | `cloudflare/cloudflare` `5.19.1` Worker + R2 + workers.dev or Custom Domain                         |
| Cloudflare Direct (Wrangler)     | [`wrangler.toml`](wrangler.toml)                                                 | Direct Cloudflare Worker + R2 deploy via `wrangler`                                                 |
| Legacy Takoform module           | [`deploy/takoform/`](deploy/takoform/README.md)                                  | Portable source-built module referenced by [`.well-known/takosumi.json`](.well-known/takosumi.json) |

### 1. Takosumi v2.6 1-Tap Install / Takoform Edge v1 (Recommended)

Install directly into Takosumi using the canonical repository URL and Edge v1 module path (matching [`.well-known/tcs.json`](.well-known/tcs.json)):

```text
https://app.takosumi.com/install?git=https%3A%2F%2Fgithub.com%2Ftakos-inc%2Ftakos-storage.git&path=deploy%2Ftakoform-edge-v1
```

`deploy/takoform-edge-v1/variables.tf` pins the immutable `v0.3.1` `WorkerBundle/1.0.0` manifest by commit SHA and SHA-256 digest and provisions `edge_module_worker`, `edge_object_bucket` (`BUCKET`), `edge_worker_bundle`, `edge_worker_version`, `edge_worker_deployment`, and `edge_worker_endpoint`.

For CLI deployment on Takoserver or any Takoform v1 Host implementing Edge Forms `1.0.0`:

```bash
export TAKOFORM_ENDPOINT="https://api.takoserver.com"
export TAKOFORM_TOKEN="<host-bearer-token>"
export TAKOFORM_ALLOWANCE_ID="<allowance-id>"
export TF_VAR_takosumi_capsule_id="<capsule-id>"
export TF_VAR_takosumi_accounts_issuer_url="https://accounts.example.com"
export TF_VAR_takosumi_accounts_client_id="<oidc-client-id>"
# Optional: pass explicit app_session_secret for zero-secret OpenTofu state
export TF_VAR_app_session_secret="$(openssl rand -hex 32)"

tofu -chdir=deploy/takoform-edge-v1 init
tofu -chdir=deploy/takoform-edge-v1 apply
```

See [`deploy/takoform-edge-v1/README.md`](deploy/takoform-edge-v1/README.md) for custom manifest overrides and write-only secret rotation.

### Local ObjectBucket/1.0.0 candidate

For a **new empty ObjectBucket/1.0.0 resource only**, build the opt-in Worker
entrypoint to an explicit local path:

```bash
candidate_dir="$(mktemp -d "${TMPDIR:?set TMPDIR to a local SSD temp directory}/takos-storage-object-bucket.XXXXXX")"
bun run scripts/build-object-bucket-worker.ts --out "$candidate_dir/worker.mjs"
bun run scripts/build-object-bucket-worker.ts --check
```

The single ESM file uses the raw ObjectBucket JavaScript Binding named
`BUCKET`. The binding is supplied by a WorkerVersion's `bucketBindings`;
this entrypoint does not select or create a bucket. The build refuses to
overwrite an existing file, including the published `dist/worker.js`.
`--check` validates the module without writing it. Storage wraps the Binding
for its existing Drive, object HTTP and MCP operations. Each live physical
object is one Storage binary envelope containing the body, Content-Type, custom
metadata and a fresh revision nonce. The app's 50 MiB object limit fits
ObjectBucket's single-`put` limit. Public HTTP ETags are opaque validators
derived from the envelope's Binding ETag; conditional writes resolve them
against the current envelope and commit with the Binding's atomic `ifMatch`
or `ifNoneMatch`.

Deletion finalizes the exact tombstone revision with another conditional
`put`. It leaves a small, logically invisible placeholder rather than calling
ObjectBucket's unconditional `delete`. A later create-only write replaces
that placeholder under its exact raw ETag. The placeholder retains its key and
envelope bytes until reuse or a separate fenced garbage-collection procedure;
the current candidate has no online physical deletion.

Metadata reads use the first 16 KiB plus the fixed header prefix. Each listing
scans at most 128 physical entries, including placeholders. Follow the returned
cursor whenever the page is truncated, even on an empty page. A failed
finalization can be resumed from the pending deletion shown by Drive.

The candidate has no legacy decoder or migration path. A foreign or old object
fails closed. Do not mount it on a nonempty R2 or ObjectBucket resource. The
normal R2 Worker entrypoint, release artifact, manifest and deployment
configuration remain separate.

### 2. Local Development

```bash
bun install
cp .env.example .env
bun run dev
```

The server listens on `http://127.0.0.1:8787` (`GET /healthz`, Drive UI at `/`, MCP at `POST /mcp`). By default `.env.example` sets `ALLOW_UNAUTHENTICATED_DRIVE=1` for loopback development only; unset it and configure `OIDC_*` + `APP_SESSION_SECRET` for shared environments.

### 3. Docker Compose Self-Host

```bash
cp deploy/docker/.env.example deploy/docker/.env
# Edit deploy/docker/.env with your OIDC and session secret settings
docker compose -f deploy/docker/compose.yml up -d --build
```

Data is persisted in the `takos_storage_data` volume mounted at `/data`.

### 4. Cloudflare Direct

**With OpenTofu (`deploy/cloudflare/`):**

```bash
bun run build:worker
export CLOUDFLARE_API_TOKEN="<token>"
tofu -chdir=deploy/cloudflare init
tofu -chdir=deploy/cloudflare apply \
  -var cloudflare_account_id="<32-hex-account-id>" \
  -var cloudflare_workers_subdomain="<workers-dev-subdomain>" \
  -var project_name="takos-storage" \
  -var app_url="https://takos-storage.<workers-dev-subdomain>.workers.dev" \
  -var takosumi_capsule_id="<capsule-id>" \
  -var takosumi_accounts_issuer_url="https://accounts.example.com" \
  -var takosumi_accounts_client_id="<oidc-client-id>"
```

**With Wrangler:**

```bash
bun run build:worker
wrangler r2 bucket create takos-storage-objects
wrangler secret put APP_SESSION_SECRET
wrangler deploy
```

See [`deploy/cloudflare/README.md`](deploy/cloudflare/README.md) for custom-domain and secret options. Root [`main.tf`](main.tf) remains available for Takosumi-managed Cloudflare installations and release-artifact installs.

## HTTP Surface

| Method                   | Path            | Authorization                                                            |
| ------------------------ | --------------- | ------------------------------------------------------------------------ |
| `GET`                    | `/healthz`      | None                                                                     |
| `GET`                    | `/`, `/ui`      | Browser OIDC session (unless `ALLOW_UNAUTHENTICATED_DRIVE=1`)            |
| `GET` / `PUT` / `DELETE` | `/api/drive/*`  | Authenticated Drive member session + same-origin CSRF check on mutations |
| `POST`                   | `/mcp`          | `mcp.invoke` Interface OAuth or explicit `PUBLISHED_MCP_AUTH_TOKEN`      |
| `PUT`                    | `/o/<key>`      | `storage.object.write` Interface OAuth                                   |
| `GET` / `HEAD`           | `/o/<key>`      | `storage.object.read` Interface OAuth                                    |
| `DELETE`                 | `/o/<key>`      | `storage.object.delete` Interface OAuth                                  |
| `GET`                    | `/o?prefix=<p>` | `storage.object.list` Interface OAuth                                    |

### Concurrency and Deletion Semantics

- **Conditional writes**: `PUT /o/<key>` is create-only when preconditions are omitted. Update existing objects with `If-Match: "<etag>"` (obtained from `GET`/`HEAD`), or assert creation with `If-None-Match: *`. `DELETE` requires `If-Match: "<etag>"` (missing returns `428`; mismatch returns `412`).
- **Logical deletion tombstones**: Deletes commit a fresh UUID deletion marker with `If-Match` before removing the physical key. Interrupted cleanups remain hidden from reads and listings and can be resolved in the Drive UI via `GET/POST /api/drive/cleanup`.
- **Browser folder operations**: `POST /api/drive/folder` executes conditional per-object copies/deletes over a verified snapshot (up to 128 entries, 50 MiB per file, 128 MiB total) and returns `409 folder_operation_incomplete` with `completed`/`remaining` paths if an intermediate step fails.
- **Response isolation**: Object downloads (`GET`/`HEAD`) preserve valid media types while setting `Content-Disposition: attachment`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, and `Content-Security-Policy: default-src 'none'; sandbox`.

## Authorization Model

- **Interface OAuth (`/o` and `/mcp`)**: Every request validates an invocation-only bearer token against the configured OIDC issuer's UserInfo endpoint (`OIDC_ISSUER_URL`) for exact `aud`, single operation permission, configured `APP_CAPSULE_ID` (plus optional compatibility `APP_WORKSPACE_ID`), non-empty `sub`, and InterfaceBinding revision evidence.
  - Personal `/o` tokens (`token_use = interface_oauth`) isolate objects under `interface-bindings/<binding-id>/`.
  - App-shared `/o` tokens (`token_use = interface_app_data`, when `APP_CAPSULE_ID` is configured) store shared app data under `interface-app-data/<namespace-id>/` after validating closed `takosumi.interface-app-data/v1` link and epoch claims.
  - Direct `/mcp` clients may alternatively use an operator-supplied `PUBLISHED_MCP_AUTH_TOKEN` (>= 32 chars).
- **Browser Drive (`/`, `/api/drive/*`)**: Private by default. Session cookies encrypt the retained OAuth access token with context-bound AES-GCM (`APP_SESSION_SECRET`), and every data request revalidates the subject, configured `APP_CAPSULE_ID`, and current `owner`/`member` role against UserInfo (falling back to matching `APP_WORKSPACE_ID` membership only while `app_role` is absent).

## MCP Tools

The six MCP tools operate on the Drive (`drive/`) namespace and enforce optimistic concurrency using the quoted `etag` returned by `storage_file_read` / `storage_file_info`:

- `storage_file_list`, `storage_file_info`, `storage_file_read`
- `storage_file_write`: create-only when `expected_etag` is omitted; requires `expected_etag` for updates
- `storage_file_delete`: requires `expected_etag`
- `storage_file_move`: requires `expected_source_etag`; destination is create-only unless `overwrite: true` and `expected_destination_etag` are supplied

Validation or concurrency failures return MCP `result.isError: true`.

## Operations

### Pre-Destroy R2 Purge

Cloudflare refuses to destroy a non-empty R2 bucket. Run the standalone pre-destroy cleanup before `tofu destroy`:

```bash
TAKOSUMI_OUTPUTS_JSON="$(tofu output -json)" \
CLOUDFLARE_API_TOKEN="<token>" \
TAKOS_STORAGE_CLOUDFLARE_API_MODE=direct \
bun run storage:pre-destroy
```

### Legacy Key-Prefix Migration (v0.2.x to v0.3.0)

Copy legacy `/o` keys into an explicit InterfaceBinding prefix (restartable, copy-only; stops on mismatch):

```bash
CLOUDFLARE_API_TOKEN="<token>" \
CLOUDFLARE_ACCOUNT_ID="<account-id>" \
TAKOS_STORAGE_R2_BUCKET_NAME="<bucket-name>" \
TAKOS_STORAGE_LEGACY_KEY_PREFIX="workspace/app" \
TAKOS_STORAGE_INTERFACE_BINDING_ID="<binding-id>" \
bun run storage:migrate-binding-prefix
```

## Verification & Checks

Run the complete portable repository gate before committing:

```bash
bun run check
bun run lint
bun run build:worker
tofu -chdir=deploy/cloudflare validate && tofu -chdir=deploy/cloudflare test
docker compose -f deploy/docker/compose.yml config
```

## Security & License

- **Security**: Browser Drive, `/o`, and `/mcp` surfaces fail closed (`503`) when authentication is misconfigured, downloaded objects are isolated with `Content-Disposition: attachment` and sandbox CSP, and Edge v1 delivers secrets via write-only `private_inputs_wo`. See [`SECURITY.md`](SECURITY.md) for vulnerability reporting.
- **License**: AGPL-3.0-only. See [`LICENSE`](LICENSE).

# Takos Storage on Direct Cloudflare (`cloudflare/cloudflare` `5.19.1`)

Deploys Takos Storage directly to a Cloudflare account using the official `cloudflare/cloudflare` provider with one Worker, one R2 bucket (`BUCKET`), and either a `workers.dev` subdomain or a Workers Custom Domain.

## Prerequisites

- Cloudflare API token with Workers Scripts Write, R2 Storage Write, and (for custom domains) Zone Read/Workers Custom Domains permissions
- Built Worker artifact (`bun run build:worker` -> `dist/worker.js`)

## Deploy

```bash
bun install --frozen-lockfile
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

To attach a custom domain instead of `workers.dev`, pass `app_url="https://storage.example.com"` and `cloudflare_zone_id="<32-hex-zone-id>"`.

## Validation

```bash
tofu -chdir=deploy/cloudflare init -backend=false
tofu -chdir=deploy/cloudflare validate
tofu -chdir=deploy/cloudflare test
```

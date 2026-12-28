terraform {
  required_version = ">= 1.8"

  required_providers {
    cloudflare = {
      source  = "cloudflare/cloudflare"
      version = "= 5.19.1"
    }
    random = {
      source  = "hashicorp/random"
      version = "= 3.9.0"
    }
  }
}

variable "cloudflare_account_id" {
  description = "Cloudflare account ID receiving all Takos Storage resources."
  type        = string

  validation {
    condition     = can(regex("^[a-f0-9]{32}$", var.cloudflare_account_id))
    error_message = "cloudflare_account_id must be a 32-character lowercase hex Cloudflare account ID."
  }
}

variable "cloudflare_workers_subdomain" {
  description = "Cloudflare account workers.dev subdomain label. Required when app_url uses workers.dev."
  type        = string
  default     = ""

  validation {
    condition     = var.cloudflare_workers_subdomain == "" || can(regex("^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$", var.cloudflare_workers_subdomain))
    error_message = "cloudflare_workers_subdomain must be empty or one lowercase workers.dev subdomain label."
  }
}

variable "project_name" {
  description = "Prefix for Cloudflare resources created for this instance (R2 bucket and default Worker name)."
  type        = string
  default     = "takos-storage"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,50}[a-z0-9]$", var.project_name))
    error_message = "project_name must be 3-52 lowercase letters, numbers, or hyphens, starting and ending with an alphanumeric character."
  }
}

variable "worker_name" {
  description = "Optional Cloudflare Worker script name override. Defaults to the workers.dev label or project_name."
  type        = string
  default     = ""

  validation {
    condition     = var.worker_name == "" || can(regex("^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$", var.worker_name))
    error_message = "worker_name must be empty or a 1-63 character lowercase DNS label."
  }
}

variable "app_url" {
  description = "Canonical HTTPS origin (https://<worker>.<subdomain>.workers.dev or custom domain in cloudflare_zone_id)."
  type        = string

  validation {
    condition     = can(regex("^https://[a-z0-9]([a-z0-9-]*[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$", var.app_url))
    error_message = "app_url must be a lowercase https origin with no port, path, query, fragment, or trailing slash."
  }
}

variable "cloudflare_zone_id" {
  description = "Cloudflare Zone ID hosting a custom app_url domain. Required when app_url is not a workers.dev origin."
  type        = string
  default     = ""

  validation {
    condition     = var.cloudflare_zone_id == "" || can(regex("^[a-f0-9]{32}$", var.cloudflare_zone_id))
    error_message = "cloudflare_zone_id must be empty or a 32-character lowercase hex zone ID."
  }
}

variable "worker_bundle_path" {
  description = "Path to the source-built Worker bundle (defaults to ../../dist/worker.js produced by bun run build:worker)."
  type        = string
  default     = ""
}

variable "takosumi_capsule_id" {
  description = "Installed app/Capsule ID matched against browser claims and Interface OAuth evidence."
  type        = string
  default     = ""
  nullable    = false

  validation {
    condition     = trimspace(var.takosumi_capsule_id) == "" || can(regex("^[^[:space:]]{1,512}$", trimspace(var.takosumi_capsule_id)))
    error_message = "takosumi_capsule_id must be empty or a bounded ID without whitespace."
  }
}

variable "takosumi_workspace_id" {
  description = "Optional compatibility Workspace ID matched against legacy browser membership and Interface OAuth evidence."
  type        = string
  default     = ""
  nullable    = false

  validation {
    condition     = trimspace(var.takosumi_workspace_id) == "" || can(regex("^[^[:space:]]{1,512}$", trimspace(var.takosumi_workspace_id)))
    error_message = "takosumi_workspace_id must be empty or a bounded ID without whitespace."
  }
}

variable "takosumi_accounts_issuer_url" {
  description = "Bare HTTPS OIDC issuer origin for drive sign-in and Interface OAuth verification."
  type        = string
  default     = ""

  validation {
    condition     = trimspace(var.takosumi_accounts_issuer_url) == "" || can(regex("^https://[^[:space:]]+$", trimspace(var.takosumi_accounts_issuer_url)))
    error_message = "takosumi_accounts_issuer_url must be empty or an https URL."
  }
}

variable "takosumi_accounts_client_id" {
  description = "Public PKCE OIDC client ID registered for this instance."
  type        = string
  default     = ""
}

variable "takosumi_accounts_client_secret" {
  description = "Optional confidential OIDC client secret."
  type        = string
  default     = ""
  sensitive   = true
}

variable "takosumi_accounts_redirect_uri" {
  description = "Optional registered OIDC callback URI (<app_url>/api/auth/callback/takos)."
  type        = string
  default     = ""
}

variable "app_session_secret" {
  description = "Optional secret (>= 16 chars) sealing browser session cookies. Leave empty to generate once via random_bytes."
  type        = string
  default     = ""
  sensitive   = true

  validation {
    condition     = trimspace(var.app_session_secret) == "" || length(trimspace(var.app_session_secret)) >= 16
    error_message = "app_session_secret must be empty or at least 16 characters."
  }
}

variable "published_mcp_auth_token" {
  description = "Optional standalone bearer token (>= 32 chars) protecting /mcp for direct clients."
  type        = string
  default     = ""
  sensitive   = true

  validation {
    condition     = trimspace(var.published_mcp_auth_token) == "" || length(trimspace(var.published_mcp_auth_token)) >= 32
    error_message = "published_mcp_auth_token must be empty or at least 32 characters."
  }
}

variable "allow_unauthenticated_drive" {
  description = "Serve the Drive UI and /api/drive without sign-in. Disabled by default."
  type        = bool
  default     = false
}

variable "worker_compatibility_date" {
  description = "Cloudflare Workers compatibility date."
  type        = string
  default     = "2026-04-01"
}

variable "worker_compatibility_flags" {
  description = "Cloudflare Workers compatibility flags."
  type        = set(string)
  default     = ["global_fetch_strictly_public"]
}

locals {
  worker_bundle_path = trimspace(var.worker_bundle_path) != "" ? trimspace(var.worker_bundle_path) : "${path.module}/../../dist/worker.js"
  app_host           = trimprefix(var.app_url, "https://")
  workers_dev_name   = try(regex("^([a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)\\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\\.workers\\.dev$", local.app_host)[0], "")
  worker_name        = var.worker_name != "" ? var.worker_name : (local.workers_dev_name != "" ? local.workers_dev_name : var.project_name)
  workers_dev_url    = var.cloudflare_workers_subdomain != "" ? "https://${local.worker_name}.${var.cloudflare_workers_subdomain}.workers.dev" : ""
  app_on_workers     = endswith(local.app_host, ".workers.dev")
  custom_domain      = local.app_on_workers ? "" : local.app_host

  accounts_issuer_url     = trimsuffix(trimspace(var.takosumi_accounts_issuer_url), "/")
  capsule_id              = trimspace(var.takosumi_capsule_id)
  workspace_id            = trimspace(var.takosumi_workspace_id)
  has_oidc                = local.accounts_issuer_url != "" && trimspace(var.takosumi_accounts_client_id) != ""
  has_session_secret_var  = nonsensitive(trimspace(var.app_session_secret) != "")
  allocate_session_secret = local.has_oidc && !local.has_session_secret_var
  session_secret          = local.has_session_secret_var ? trimspace(var.app_session_secret) : (local.allocate_session_secret ? random_bytes.app_session_secret[0].hex : "")

  plain_vars = merge(
    {
      APP_URL = var.app_url
    },
    local.accounts_issuer_url != "" ? { OIDC_ISSUER_URL = local.accounts_issuer_url } : {},
    local.has_oidc ? { OIDC_CLIENT_ID = trimspace(var.takosumi_accounts_client_id) } : {},
    local.has_oidc && trimspace(var.takosumi_accounts_redirect_uri) != "" ? { OIDC_REDIRECT_URI = trimspace(var.takosumi_accounts_redirect_uri) } : {},
    local.capsule_id != "" ? { APP_CAPSULE_ID = local.capsule_id } : {},
    local.workspace_id != "" ? { APP_WORKSPACE_ID = local.workspace_id } : {},
    var.allow_unauthenticated_drive ? { ALLOW_UNAUTHENTICATED_DRIVE = "1" } : {},
  )
}

resource "random_bytes" "app_session_secret" {
  count  = local.allocate_session_secret ? 1 : 0
  length = 32
}

resource "cloudflare_r2_bucket" "objects" {
  account_id = var.cloudflare_account_id
  name       = "${var.project_name}-objects"
}

resource "cloudflare_workers_script" "worker" {
  account_id          = var.cloudflare_account_id
  script_name         = local.worker_name
  content_file        = local.worker_bundle_path
  content_sha256      = filesha256(local.worker_bundle_path)
  main_module         = "worker.js"
  compatibility_date  = var.worker_compatibility_date
  compatibility_flags = var.worker_compatibility_flags

  bindings = concat(
    [
      {
        type        = "r2_bucket"
        name        = "BUCKET"
        bucket_name = cloudflare_r2_bucket.objects.name
      },
    ],
    [
      for name in sort(keys(local.plain_vars)) : {
        type = "plain_text"
        name = name
        text = local.plain_vars[name]
      }
    ],
    local.has_oidc ? [
      {
        type = "secret_text"
        name = "APP_SESSION_SECRET"
        text = local.session_secret
      },
    ] : [],
    local.has_oidc && nonsensitive(trimspace(var.takosumi_accounts_client_secret) != "") ? [
      {
        type = "secret_text"
        name = "OIDC_CLIENT_SECRET"
        text = trimspace(var.takosumi_accounts_client_secret)
      },
    ] : [],
    nonsensitive(trimspace(var.published_mcp_auth_token) != "") ? [
      {
        type = "secret_text"
        name = "PUBLISHED_MCP_AUTH_TOKEN"
        text = trimspace(var.published_mcp_auth_token)
      },
    ] : [],
  )

  lifecycle {
    precondition {
      condition     = var.allow_unauthenticated_drive || local.has_oidc
      error_message = "Drive sign-in requires takosumi_accounts_issuer_url, takosumi_accounts_client_id, and takosumi_capsule_id (or legacy takosumi_workspace_id), unless allow_unauthenticated_drive = true."
    }

    precondition {
      condition     = !local.has_oidc || local.capsule_id != "" || local.workspace_id != ""
      error_message = "OIDC-authenticated installs require takosumi_capsule_id (or legacy takosumi_workspace_id) so browser and Interface OAuth claims match this installation."
    }

    precondition {
      condition     = !local.app_on_workers || var.cloudflare_workers_subdomain == "" || var.app_url == local.workers_dev_url
      error_message = "A workers.dev app_url must equal https://<worker_name>.<cloudflare_workers_subdomain>.workers.dev."
    }

    precondition {
      condition     = local.custom_domain == "" || var.cloudflare_zone_id != ""
      error_message = "A custom app_url hostname requires cloudflare_zone_id."
    }

    precondition {
      condition     = trimspace(var.takosumi_accounts_redirect_uri) == "" || trimspace(var.takosumi_accounts_redirect_uri) == "${var.app_url}/api/auth/callback/takos"
      error_message = "takosumi_accounts_redirect_uri must equal <app_url>/api/auth/callback/takos."
    }
  }
}

resource "cloudflare_workers_script_subdomain" "worker" {
  account_id       = var.cloudflare_account_id
  script_name      = cloudflare_workers_script.worker.script_name
  enabled          = local.app_on_workers
  previews_enabled = false
}

resource "cloudflare_workers_custom_domain" "app" {
  count      = local.custom_domain != "" ? 1 : 0
  account_id = var.cloudflare_account_id
  zone_id    = var.cloudflare_zone_id
  hostname   = local.custom_domain
  service    = cloudflare_workers_script.worker.script_name
}

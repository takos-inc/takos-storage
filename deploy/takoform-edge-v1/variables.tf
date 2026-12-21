variable "project_name" {
  description = "Unique resource-name prefix for this Takos Storage installation in the target Edge Space."
  type        = string
  default     = "takos-storage"
  nullable    = false

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,50}[a-z0-9]$", var.project_name))
    error_message = "project_name must be 3-52 lowercase letters, numbers, or hyphens, starting with a letter and ending with an alphanumeric character."
  }
}

variable "app_url" {
  description = "Optional explicit canonical HTTPS origin (no trailing slash). Leave empty to derive origin from the assigned WorkerEndpoint."
  type        = string
  default     = ""
  nullable    = false

  validation {
    condition     = var.app_url == "" || can(regex("^https://[a-z0-9]([a-z0-9-]*[a-z0-9])?(\\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+$", var.app_url))
    error_message = "app_url must be empty or a lowercase https origin with no port, path, query, fragment, or trailing slash."
  }
}

variable "worker_manifest_url" {
  description = "Public HTTPS URL of the WorkerBundle/1.0.0 JSON manifest (direct HTTP 200, zero redirects, identity encoding)."
  type        = string
  default     = "https://raw.githubusercontent.com/takos-inc/takos-storage/bf1c1b85b2279f8c40be37b2d4af982e8cb564e0/deploy/takoform-edge-v1/artifacts/worker-endpoint-manifest.json"
  nullable    = false

  validation {
    condition = (
      length(var.worker_manifest_url) <= 8192 &&
      can(regex("^https://[A-Za-z0-9][A-Za-z0-9.-]*\\.[A-Za-z0-9-]+(/[^?#[:space:]]*)?$", var.worker_manifest_url)) &&
      !can(regex("^https://[0-9]+(\\.[0-9]+){3}(/|$)", var.worker_manifest_url)) &&
      !can(regex("^https://[^/:?#]+\\.(localhost|local|internal|lan|home\\.arpa|test|invalid|example)(/|$)", lower(var.worker_manifest_url)))
    )
    error_message = "worker_manifest_url must be a public-DNS https URL with no port, credentials, query, or fragment."
  }
}

variable "worker_manifest_sha256" {
  description = "Lowercase 64-hex SHA-256 digest of the WorkerBundle/1.0.0 JSON manifest bytes."
  type        = string
  default     = "e5049062b5dae5f2c4a7d2c7d8416a7286c43a774b9f1e7449c42b48e0bd0526"
  nullable    = false

  validation {
    condition     = can(regex("^[0-9a-f]{64}$", var.worker_manifest_sha256))
    error_message = "worker_manifest_sha256 must be a 64-character lowercase hexadecimal SHA-256 digest."
  }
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
  nullable    = false

  validation {
    condition     = trimspace(var.takosumi_accounts_issuer_url) == "" || can(regex("^https://([A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?|\\[[0-9A-Fa-f:]+\\])(:[0-9]{1,5})?/?$", trimspace(var.takosumi_accounts_issuer_url)))
    error_message = "takosumi_accounts_issuer_url must be empty or a bare HTTPS origin."
  }
}

variable "takosumi_accounts_client_id" {
  description = "Public PKCE OIDC client ID registered for this installation."
  type        = string
  default     = ""
  nullable    = false
}

variable "takosumi_accounts_client_secret" {
  description = "Optional OIDC client secret for confidential clients. Delivered write-only."
  type        = string
  default     = ""
  sensitive   = true
  nullable    = false
}

variable "takosumi_accounts_redirect_uri" {
  description = "Optional registered OIDC callback URI (<app_url>/api/auth/callback/takos)."
  type        = string
  default     = ""
  nullable    = false

  validation {
    condition     = trimspace(var.takosumi_accounts_redirect_uri) == "" || can(regex("^https://[^/?#@]+/api/auth/callback/takos$", trimspace(var.takosumi_accounts_redirect_uri)))
    error_message = "takosumi_accounts_redirect_uri must be empty or an HTTPS /api/auth/callback/takos URI."
  }
}

variable "takosumi_accounts_owner_sub" {
  description = "Optional pairwise owner subject metadata from OIDC registration."
  type        = string
  default     = ""
  nullable    = false
}

variable "app_session_secret" {
  description = "Optional HMAC/AES-GCM secret (>= 16 chars) sealing browser session cookies. Leave empty to generate once via random_bytes; supply explicitly for zero-secret state."
  type        = string
  default     = ""
  sensitive   = true
  nullable    = false

  validation {
    condition     = trimspace(var.app_session_secret) == "" || length(trimspace(var.app_session_secret)) >= 16
    error_message = "app_session_secret must be empty or at least 16 characters."
  }
}

variable "published_mcp_auth_token" {
  description = "Optional standalone bearer token (>= 32 chars) protecting /mcp for direct clients. Delivered write-only."
  type        = string
  default     = ""
  sensitive   = true
  nullable    = false

  validation {
    condition     = trimspace(var.published_mcp_auth_token) == "" || length(trimspace(var.published_mcp_auth_token)) >= 32
    error_message = "published_mcp_auth_token must be empty or at least 32 characters."
  }
}

variable "allow_unauthenticated_drive" {
  description = "Serve the Drive UI and /api/drive without sign-in. Disabled by default."
  type        = bool
  default     = false
  nullable    = false
}

variable "private_inputs_version" {
  description = "Opaque rotation marker bound to edge_worker_version.private_inputs_wo_version. Bump whenever rotating any write-only secret."
  type        = string
  default     = "1"
  nullable    = false

  validation {
    condition     = trimspace(var.private_inputs_version) != "" && length(var.private_inputs_version) <= 128
    error_message = "private_inputs_version must be a non-empty string of at most 128 characters."
  }
}

terraform {
  required_version = ">= 1.11.0"

  required_providers {
    edge = {
      source  = "registry.opentofu.org/takos-inc/edge"
      version = "~> 1.0"
    }
    random = {
      source  = "registry.opentofu.org/hashicorp/random"
      version = "= 3.9.0"
    }
  }
}

locals {
  worker_artifact = {
    url    = var.worker_manifest_url
    sha256 = var.worker_manifest_sha256
  }

  accounts_issuer_url = trimsuffix(trimspace(var.takosumi_accounts_issuer_url), "/")
  accounts_client_id  = trimspace(var.takosumi_accounts_client_id)
  accounts_owner_sub  = trimspace(var.takosumi_accounts_owner_sub)
  redirect_uri        = trimspace(var.takosumi_accounts_redirect_uri)
  workspace_id        = trimspace(var.takosumi_workspace_id)
  capsule_id          = trimspace(var.takosumi_capsule_id)

  has_oidc                 = local.accounts_issuer_url != "" && local.accounts_client_id != ""
  has_session_secret_var   = nonsensitive(trimspace(var.app_session_secret) != "")
  has_client_secret_var    = nonsensitive(trimspace(var.takosumi_accounts_client_secret) != "")
  has_published_mcp_token  = nonsensitive(trimspace(var.published_mcp_auth_token) != "")
  allocate_session_secret  = local.has_oidc && !local.has_session_secret_var
  effective_session_secret = local.has_session_secret_var ? trimspace(var.app_session_secret) : (local.allocate_session_secret ? random_bytes.app_session_secret[0].hex : "")

  worker_handlers = ["fetch"]

  # APP_URL is optional: when omitted, Takos Storage resolves the canonical
  # HTTPS origin from incoming requests on the assigned WorkerEndpoint.
  worker_vars = merge(
    var.app_url != "" ? { APP_URL = var.app_url } : {},
    local.has_oidc && var.app_url == "" && local.redirect_uri == "" && !local.has_client_secret_var && local.capsule_id != "" && local.accounts_owner_sub != "" ? { APP_ORIGIN_SOURCE = "worker_endpoint" } : {},
    local.accounts_issuer_url != "" ? { OIDC_ISSUER_URL = local.accounts_issuer_url } : {},
    local.has_oidc ? { OIDC_CLIENT_ID = local.accounts_client_id } : {},
    local.has_oidc && local.redirect_uri != "" ? { OIDC_REDIRECT_URI = local.redirect_uri } : {},
    local.has_oidc && local.accounts_owner_sub != "" ? { OIDC_OWNER_SUB = local.accounts_owner_sub } : {},
    local.capsule_id != "" ? { APP_CAPSULE_ID = local.capsule_id } : {},
    local.workspace_id != "" ? { APP_WORKSPACE_ID = local.workspace_id } : {},
    var.allow_unauthenticated_drive ? { ALLOW_UNAUTHENTICATED_DRIVE = "1" } : {},
  )

  worker_private_names = sort(concat(
    local.has_oidc ? ["APP_SESSION_SECRET"] : [],
    local.has_oidc && local.has_client_secret_var ? ["OIDC_CLIENT_SECRET"] : [],
    local.has_published_mcp_token ? ["PUBLISHED_MCP_AUTH_TOKEN"] : [],
  ))

  worker_private_inputs = merge(
    local.has_oidc ? { APP_SESSION_SECRET = local.effective_session_secret } : {},
    local.has_oidc && local.has_client_secret_var ? { OIDC_CLIENT_SECRET = trimspace(var.takosumi_accounts_client_secret) } : {},
    local.has_published_mcp_token ? { PUBLISHED_MCP_AUTH_TOKEN = trimspace(var.published_mcp_auth_token) } : {},
  )

  bindings = {
    bucket = {
      BUCKET = "${var.project_name}-objects"
    }
  }

  worker_bundle_revision = substr(sha256(jsonencode(local.worker_artifact)), 0, 16)

  # Content-addressed name kept within the 128-character Edge resource limit so
  # create_before_destroy rotations never collide.
  worker_version_name = "${var.project_name}-ver-${substr(sha256(jsonencode({
    bundle                 = local.worker_bundle_revision
    handlers               = local.worker_handlers
    vars                   = local.worker_vars
    private_names          = local.worker_private_names
    private_inputs_version = var.private_inputs_version
    bindings               = local.bindings
  })), 0, 16)}"
}

# Only created when OIDC drive sign-in is enabled and app_session_secret is not
# supplied externally. Pass app_session_secret explicitly for zero-secret state.
resource "random_bytes" "app_session_secret" {
  count  = local.allocate_session_secret ? 1 : 0
  length = 32
}

resource "edge_module_worker" "worker" {
  name = var.project_name
}

resource "edge_object_bucket" "objects" {
  name = local.bindings.bucket.BUCKET
}

resource "edge_worker_bundle" "worker" {
  name = "${var.project_name}-bundle-${local.worker_bundle_revision}"
  spec = {
    artifact = local.worker_artifact
  }

  lifecycle {
    create_before_destroy = true
  }
}

resource "edge_worker_version" "worker" {
  name                      = local.worker_version_name
  private_inputs_wo         = length(local.worker_private_names) > 0 ? local.worker_private_inputs : null
  private_inputs_wo_version = length(local.worker_private_names) > 0 ? var.private_inputs_version : null

  spec = {
    worker = {
      resource_uid = edge_module_worker.worker.id
    }
    bundle = {
      resource_uid = edge_worker_bundle.worker.id
    }
    handlers                = local.worker_handlers
    vars_json               = jsonencode(local.worker_vars)
    required_sensitive_vars = local.worker_private_names
    bucket_bindings = [
      {
        name     = "BUCKET"
        resource = { resource_uid = edge_object_bucket.objects.id }
      },
    ]
  }

  lifecycle {
    create_before_destroy = true

    precondition {
      condition     = var.allow_unauthenticated_drive || local.has_oidc
      error_message = "Drive sign-in requires both takosumi_accounts_issuer_url and takosumi_accounts_client_id, unless allow_unauthenticated_drive = true is explicitly set."
    }

    precondition {
      condition     = !local.has_oidc || local.capsule_id != "" || local.workspace_id != ""
      error_message = "OIDC-authenticated installs require takosumi_capsule_id (or legacy takosumi_workspace_id) so browser and Interface OAuth claims match this installation."
    }

    precondition {
      condition     = local.redirect_uri == "" || var.app_url == "" || local.redirect_uri == "${var.app_url}/api/auth/callback/takos"
      error_message = "takosumi_accounts_redirect_uri must equal <app_url>/api/auth/callback/takos when app_url is set."
    }
  }
}

resource "edge_worker_deployment" "worker" {
  name = "${var.project_name}-deployment"
  spec = {
    worker = {
      resource_uid = edge_module_worker.worker.id
    }
    versions = [
      {
        worker_version = {
          resource_uid = edge_worker_version.worker.id
        }
        weight = 10000
      },
    ]
  }
}

# WorkerEndpoint/1.0.0 requires an active WorkerDeployment before creation and
# must be destroyed before the deployment.
resource "edge_worker_endpoint" "worker" {
  name = "${var.project_name}-endpoint"
  spec = {
    worker = {
      resource_uid = edge_module_worker.worker.id
    }
  }

  depends_on = [edge_worker_deployment.worker]
}

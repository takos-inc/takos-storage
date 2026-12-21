mock_provider "edge" {
  mock_resource "edge_worker_endpoint" {
    defaults = {
      hostname = "v1-mockstorage.apps.takoserver.com"
      url      = "https://v1-mockstorage.apps.takoserver.com/"
    }
  }
}

mock_provider "random" {
  mock_resource "random_bytes" {
    defaults = {
      hex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    }
  }
}

variables {
  project_name           = "demo-storage"
  worker_manifest_url    = "https://artifacts.takos.jp/takos-storage/v0.3.0/worker-manifest.json"
  worker_manifest_sha256 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
}

run "oidc_install_provisions_bucket_and_endpoint" {
  command = apply

  variables {
    takosumi_capsule_id          = "cap_storage_demo"
    takosumi_accounts_issuer_url = "https://accounts.takos.jp"
    takosumi_accounts_client_id  = "storage-public-client"
    takosumi_accounts_owner_sub  = "owner-subject"
  }

  assert {
    condition     = edge_module_worker.worker.name == "demo-storage"
    error_message = "ModuleWorker name must match project_name."
  }

  assert {
    condition     = edge_object_bucket.objects.name == "demo-storage-objects"
    error_message = "ObjectBucket name must derive from project_name."
  }

  assert {
    condition     = length(random_bytes.app_session_secret) == 1
    error_message = "Omitting app_session_secret on an OIDC install must allocate one random_bytes secret."
  }

  assert {
    condition     = toset(edge_worker_version.worker.spec.required_sensitive_vars) == toset(["APP_SESSION_SECRET"])
    error_message = "OIDC install without MCP bearer must require only APP_SESSION_SECRET."
  }

  assert {
    condition = (
      jsondecode(edge_worker_version.worker.spec.vars_json).APP_CAPSULE_ID == "cap_storage_demo" &&
      jsondecode(edge_worker_version.worker.spec.vars_json).OIDC_ISSUER_URL == "https://accounts.takos.jp" &&
      jsondecode(edge_worker_version.worker.spec.vars_json).OIDC_CLIENT_ID == "storage-public-client" &&
      jsondecode(edge_worker_version.worker.spec.vars_json).APP_ORIGIN_SOURCE == "worker_endpoint" &&
      !contains(keys(jsondecode(edge_worker_version.worker.spec.vars_json)), "APP_URL")
    )
    error_message = "OIDC vars and APP_CAPSULE_ID must be wired while APP_URL stays omitted when var.app_url is empty."
  }

  assert {
    condition = (
      length(output.edge_resource_ids) == 6 &&
      one(edge_worker_version.worker.spec.bucket_bindings).name == "BUCKET" &&
      one(edge_worker_version.worker.spec.bucket_bindings).resource.resource_uid == edge_object_bucket.objects.id &&
      one(edge_worker_deployment.worker.spec.versions).worker_version.resource_uid == edge_worker_version.worker.id &&
      one(edge_worker_deployment.worker.spec.versions).weight == 10000 &&
      output.launch_url == "https://v1-mockstorage.apps.takoserver.com/" &&
      output.api_url == "https://v1-mockstorage.apps.takoserver.com/o" &&
      output.mcp_url == "https://v1-mockstorage.apps.takoserver.com/mcp"
    )
    error_message = "All 6 Edge 1.0.0 resources and outputs must wire Host-assigned IDs cleanly."
  }
}

run "explicit_secrets_keep_random_state_empty_and_rotate_version_name" {
  command = plan

  variables {
    app_url                      = "https://storage.takos.jp"
    takosumi_capsule_id          = "cap_storage_demo"
    takosumi_accounts_issuer_url = "https://accounts.takos.jp"
    takosumi_accounts_client_id  = "storage-public-client"
    app_session_secret           = "explicit-session-secret-0123456789"
    published_mcp_auth_token     = "explicit-mcp-bearer-token-0123456789abcdef"
    private_inputs_version       = "2"
  }

  assert {
    condition     = length(random_bytes.app_session_secret) == 0
    error_message = "Supplying app_session_secret must not allocate random_bytes."
  }

  assert {
    condition     = toset(edge_worker_version.worker.spec.required_sensitive_vars) == toset(["APP_SESSION_SECRET", "PUBLISHED_MCP_AUTH_TOKEN"])
    error_message = "Explicit MCP token must be declared in required_sensitive_vars."
  }

  assert {
    condition     = edge_worker_version.worker.private_inputs_wo_version == "2" && length(edge_worker_version.worker.name) <= 128
    error_message = "private_inputs_wo_version must track private_inputs_version and stay within 128 chars."
  }
}

run "rejects_install_without_drive_auth_or_explicit_anonymous_opt_in" {
  command = plan

  expect_failures = [
    edge_worker_version.worker,
  ]
}

run "rejects_non_public_artifact_manifest_url" {
  command = plan

  variables {
    allow_unauthenticated_drive = true
    worker_manifest_url         = "https://artifacts.localhost/worker-manifest.json"
  }

  expect_failures = [
    var.worker_manifest_url,
  ]
}

run "rejects_mismatched_redirect_uri" {
  command = plan

  variables {
    app_url                        = "https://storage.takos.jp"
    takosumi_capsule_id            = "cap_storage_demo"
    takosumi_accounts_issuer_url   = "https://accounts.takos.jp"
    takosumi_accounts_client_id    = "storage-public-client"
    takosumi_accounts_redirect_uri = "https://other.takos.jp/api/auth/callback/takos"
  }

  expect_failures = [
    edge_worker_version.worker,
  ]
}

mock_provider "cloudflare" {}
mock_provider "random" {}

variables {
  cloudflare_account_id        = "00000000000000000000000000000000"
  cloudflare_workers_subdomain = "example-sub"
  project_name                 = "demo-storage"
  app_url                      = "https://demo-storage.example-sub.workers.dev"
  worker_bundle_path           = "tests/fixtures/worker.js"
  takosumi_capsule_id          = "cap_storage_demo"
  takosumi_accounts_issuer_url = "https://accounts.example.com"
  takosumi_accounts_client_id  = "storage-client"
}

run "workers_dev_oidc_install" {
  command = plan

  assert {
    condition     = output.launch_url == "https://demo-storage.example-sub.workers.dev" && output.api_url == "https://demo-storage.example-sub.workers.dev/o" && output.mcp_url == "https://demo-storage.example-sub.workers.dev/mcp"
    error_message = "Outputs must derive from app_url."
  }

  assert {
    condition     = cloudflare_r2_bucket.objects.name == "demo-storage-objects" && cloudflare_workers_script.worker.script_name == "demo-storage"
    error_message = "R2 bucket and Worker names must derive from project_name."
  }

  assert {
    condition     = cloudflare_workers_script_subdomain.worker.enabled == true && length(cloudflare_workers_custom_domain.app) == 0
    error_message = "workers.dev installs must enable workers.dev and attach no custom domain."
  }
}

run "custom_domain_disables_workers_dev" {
  command = plan

  variables {
    app_url            = "https://storage.example.com"
    cloudflare_zone_id = "11111111111111111111111111111111"
  }

  assert {
    condition     = cloudflare_workers_script_subdomain.worker.enabled == false && cloudflare_workers_custom_domain.app[0].hostname == "storage.example.com"
    error_message = "Custom-domain installs must attach the custom domain and disable workers.dev."
  }
}

run "custom_domain_requires_zone_id" {
  command = plan

  variables {
    app_url = "https://storage.example.com"
  }

  expect_failures = [
    cloudflare_workers_script.worker,
  ]
}

run "rejects_unauthenticated_install_without_explicit_opt_in" {
  command = plan

  variables {
    takosumi_accounts_issuer_url = ""
    takosumi_accounts_client_id  = ""
  }

  expect_failures = [
    cloudflare_workers_script.worker,
  ]
}

run "rejects_oidc_install_without_capsule_or_workspace_id" {
  command = plan

  variables {
    takosumi_capsule_id   = ""
    takosumi_workspace_id = ""
  }

  expect_failures = [
    cloudflare_workers_script.worker,
  ]
}

run "rejects_invalid_capsule_id_with_whitespace" {
  command = plan

  variables {
    takosumi_capsule_id = "bad capsule id"
  }

  expect_failures = [
    var.takosumi_capsule_id,
  ]
}

run "rejects_invalid_workspace_id_with_whitespace" {
  command = plan

  variables {
    takosumi_capsule_id   = ""
    takosumi_workspace_id = "bad workspace id"
  }

  expect_failures = [
    var.takosumi_workspace_id,
  ]
}

run "accepts_legacy_workspace_id_without_capsule_id" {
  command = plan

  variables {
    takosumi_capsule_id   = ""
    takosumi_workspace_id = "ws_legacy_demo"
  }

  assert {
    condition     = output.launch_url == "https://demo-storage.example-sub.workers.dev"
    error_message = "Legacy workspace-bound OIDC install must still plan cleanly."
  }
}

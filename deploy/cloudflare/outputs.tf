output "launch_url" {
  description = "Public HTTPS origin of this Takos Storage instance."
  value       = var.app_url
}

output "api_url" {
  description = "Object API endpoint (/o)."
  value       = "${var.app_url}/o"
}

output "mcp_url" {
  description = "Published MCP endpoint (/mcp)."
  value       = "${var.app_url}/mcp"
}

output "worker_name" {
  description = "Cloudflare Worker script name."
  value       = cloudflare_workers_script.worker.script_name
}

output "object_bucket_name" {
  description = "Cloudflare R2 bucket name."
  value       = cloudflare_r2_bucket.objects.name
}

output "cloudflare_resource_ids" {
  description = "Cloudflare resource identifiers created for this instance."
  value = {
    worker        = cloudflare_workers_script.worker.id
    r2_bucket     = cloudflare_r2_bucket.objects.name
    custom_domain = try(cloudflare_workers_custom_domain.app[0].hostname, null)
  }
}

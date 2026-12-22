output "worker_name" {
  description = "Portable Edge Worker name."
  value       = edge_worker.worker.name
}

output "launch_url" {
  description = "Canonical HTTPS address assigned by the Edge Worker."
  value       = edge_worker.worker.url
}

output "app_url" {
  description = "Canonical Takos Storage origin (explicit var.app_url when set, otherwise Worker endpoint origin without trailing slash)."
  value       = var.app_url != "" ? var.app_url : trimsuffix(edge_worker.worker.url, "/")
}

output "api_url" {
  description = "Object API endpoint (/o)."
  value       = "${var.app_url != "" ? var.app_url : trimsuffix(edge_worker.worker.url, "/")}/o"
}

output "mcp_url" {
  description = "Published MCP endpoint (/mcp)."
  value       = "${var.app_url != "" ? var.app_url : trimsuffix(edge_worker.worker.url, "/")}/mcp"
}

output "edge_resource_ids" {
  description = "Host-assigned Edge 2.0.0 resource UIDs created for this Takos Storage instance."
  value = {
    worker  = edge_worker.worker.id
    objects = edge_object_bucket.objects.id
  }
}

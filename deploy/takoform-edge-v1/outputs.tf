output "worker_name" {
  description = "Portable Edge ModuleWorker name."
  value       = edge_module_worker.worker.name
}

output "worker_version_name" {
  description = "Content-addressed Edge WorkerVersion resource name."
  value       = local.worker_version_name
}

output "launch_url" {
  description = "Canonical HTTPS address assigned by the Edge WorkerEndpoint."
  value       = edge_worker_endpoint.worker.url
}

output "app_url" {
  description = "Canonical Takos Storage origin (explicit var.app_url when set, otherwise WorkerEndpoint origin without trailing slash)."
  value       = var.app_url != "" ? var.app_url : trimsuffix(edge_worker_endpoint.worker.url, "/")
}

output "api_url" {
  description = "Object API endpoint (/o)."
  value       = "${var.app_url != "" ? var.app_url : trimsuffix(edge_worker_endpoint.worker.url, "/")}/o"
}

output "mcp_url" {
  description = "Published MCP endpoint (/mcp)."
  value       = "${var.app_url != "" ? var.app_url : trimsuffix(edge_worker_endpoint.worker.url, "/")}/mcp"
}

output "edge_resource_ids" {
  description = "Host-assigned Edge 1.0.0 resource UIDs created for this Takos Storage instance."
  value = {
    worker            = edge_module_worker.worker.id
    worker_bundle     = edge_worker_bundle.worker.id
    worker_version    = edge_worker_version.worker.id
    worker_deployment = edge_worker_deployment.worker.id
    worker_endpoint   = edge_worker_endpoint.worker.id
    objects           = edge_object_bucket.objects.id
  }
}

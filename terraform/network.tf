resource "google_compute_network" "vpc" {
  count = var.deploy_control_plane && var.create_shared_network_resources ? 1 : 0

  name                    = var.vpc_name
  auto_create_subnetworks = false
  depends_on              = [google_project_service.apis]
}

resource "google_compute_subnetwork" "subnet" {
  count = var.deploy_control_plane && var.create_shared_network_resources ? 1 : 0

  name          = var.subnet_name
  ip_cidr_range = var.subnet_cidr
  region        = var.region
  network       = google_compute_network.vpc[0].id
}

data "google_compute_network" "existing_vpc" {
  count = (var.deploy_pipeline && !var.deploy_control_plane) || (var.deploy_control_plane && !var.create_shared_network_resources) ? 1 : 0
  name  = var.vpc_name
}

data "google_compute_subnetwork" "existing_subnet" {
  count  = (var.deploy_pipeline && !var.deploy_control_plane) || (var.deploy_control_plane && !var.create_shared_network_resources) ? 1 : 0
  name   = var.subnet_name
  region = var.region
}

locals {
  # null fallback allows workspaces that set neither deploy_control_plane nor
  # deploy_pipeline (e.g. the alerting workspace) to evaluate these locals
  # without error. Resources that consume them are all gated on
  # deploy_control_plane, so null is never actually used.
  active_vpc_name      = try(google_compute_network.vpc[0].name,      data.google_compute_network.existing_vpc[0].name,      null)
  active_vpc_id        = try(google_compute_network.vpc[0].id,        data.google_compute_network.existing_vpc[0].id,        null)
  active_vpc_self_link = try(google_compute_network.vpc[0].self_link, data.google_compute_network.existing_vpc[0].self_link, null)
  active_subnet_id     = try(google_compute_subnetwork.subnet[0].id,  data.google_compute_subnetwork.existing_subnet[0].id,  null)
}

# Required for Cloud SQL private IP on this VPC.
resource "google_compute_global_address" "private_service_range" {
  count = var.deploy_control_plane ? 1 : 0

  name          = var.service_networking_range_name
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = var.service_networking_prefix_length
  network       = local.active_vpc_id

  depends_on = [google_project_service.apis["servicenetworking.googleapis.com"]]
}

resource "google_service_networking_connection" "private_vpc_connection" {
  count = var.deploy_control_plane ? 1 : 0

  network                 = local.active_vpc_id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.private_service_range[0].name]
  deletion_policy         = "ABANDON"

  depends_on = [google_project_service.apis["servicenetworking.googleapis.com"]]
}

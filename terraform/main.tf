locals {
  control_plane_apis = concat([
    "run.googleapis.com",
    "artifactregistry.googleapis.com",
    "cloudbuild.googleapis.com",
    "vpcaccess.googleapis.com",
    "compute.googleapis.com",
    "logging.googleapis.com",
    "servicenetworking.googleapis.com",
    "cloudfunctions.googleapis.com",
    "secretmanager.googleapis.com",
    "sqladmin.googleapis.com",
    "cloudscheduler.googleapis.com",
    ],
    # Composer API is only needed when creating a new environment
    (var.deploy_control_plane && var.deploy_composer && trimspace(var.existing_composer_environment_name) == "")
    ? ["composer.googleapis.com"]
    : [],
    # Small extractor CF needs these APIs (not in control_plane_apis by default)
    (var.deploy_control_plane && var.deploy_small_extractor)
    ? [
      "cloudfunctions.googleapis.com",
      "bigquery.googleapis.com",
      "secretmanager.googleapis.com",
      "sqladmin.googleapis.com",
    ]
    : []
  )

  pipeline_apis = [
    "cloudfunctions.googleapis.com",
    "run.googleapis.com",
    "artifactregistry.googleapis.com",
    "cloudbuild.googleapis.com",
    "secretmanager.googleapis.com",
    "sqladmin.googleapis.com",
    "servicenetworking.googleapis.com",
    "vpcaccess.googleapis.com",
    "compute.googleapis.com",
    "pubsub.googleapis.com",
    "bigquery.googleapis.com",
    "logging.googleapis.com",
    "cloudscheduler.googleapis.com"
  ]

  required_apis = distinct(concat(
    var.deploy_control_plane ? local.control_plane_apis : [],
    var.deploy_pipeline ? local.pipeline_apis : []
  ))
}

resource "google_project_service" "apis" {
  for_each           = toset(local.required_apis)
  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

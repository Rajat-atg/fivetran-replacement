terraform {
  required_providers {
    archive = {
      source  = "hashicorp/archive"
      version = ">= 2.5.0"
    }
    google = {
      source  = "hashicorp/google"
      version = ">= 7.10.0, < 7.30.0"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
      version = ">= 7.10.0, < 7.30.0"
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.6.0"
    }
  }
}

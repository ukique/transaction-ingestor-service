variable "secrets_manager_url" {
  type = string
  sensitive = true
}

provider "aws" {
  region = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  endpoints {
    secretsmanager = var.secrets_manager_url
  }
}
# Terraform and provider versions for the email notification service.
# One root module, on purpose: there is a single production shape, and a reader
# new to Terraform can follow the files in this directory without jumping
# through nested modules. Environment differences are variable values.

terraform {
  required_version = ">= 1.6"

  required_providers {
    # ~> 5.100 means 5.100 up to, but not including, 6.0. 5.100.0 is the last
    # 5.x release and includes the Microsoft Teams Chatbot resource. Provider 6
    # renames arguments, so this module stays on 5.x.
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100"
    }

    # Zips the small function that restarts tasks after the database password
    # rotates. The AWS provider deploys Lambda from a zip file.
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.0"
    }

    # Generates the shared secret the gateway writes onto every request.
    random = {
      source  = "hashicorp/random"
      version = "~> 3.0"
    }
  }

  # Remote state is commented out on purpose. Validate this module with
  # `terraform init -backend=false`. Do not apply it from a checkout that has
  # no AWS credentials. Before a real deploy, uncomment the block and point it
  # at a bucket your account owns. On Terraform 1.10 and newer, S3 can lock
  # the state file itself (use_lockfile). On 1.6 through 1.9, create a DynamoDB
  # lock table and set dynamodb_table instead of use_lockfile.
  #
  # backend "s3" {
  #   bucket       = "REPLACE_WITH_STATE_BUCKET"
  #   key          = "email-service/terraform.tfstate"
  #   region       = "REPLACE_WITH_REGION"
  #   encrypt      = true
  #   use_lockfile = true
  # }
}

# Credentials are not set here. Whoever runs apply uses their own AWS login
# (environment variables or an SSO profile). This file must not grow an access key.
provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Application = "email-notification-service"
      ManagedBy   = "terraform"
    }
  }
}

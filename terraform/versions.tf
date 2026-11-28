terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  profile = "terraform"
  region  = var.aws_region
  # Credentials are read from the standard AWS shared credentials/config files.
}

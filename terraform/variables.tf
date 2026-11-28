variable "aws_region" {
  description = "AWS region of the existing resources."
  type        = string
  default     = "eu-north-1"
}

variable "bucket_name" {
  description = "Name of the existing S3 bucket holding the raw weather data."
  type        = string
  default     = "ahmed-weather-raw-2026"
}

variable "glue_database_name" {
  description = "Name of the existing Glue Data Catalog database."
  type        = string
  default     = "weather_db"
}

variable "crawler_name" {
  description = "Name of the existing Glue crawler."
  type        = string
  default     = "weather-crawler"
}

variable "crawler_role_name" {
  description = "Name of the existing IAM role used by the Glue crawler (unmanaged)."
  type        = string
  default     = "AWSGlueServiceRole-weather"
}

variable "athena_workgroup_name" {
  description = "Name of the existing Athena workgroup."
  type        = string
  default     = "primary"
}

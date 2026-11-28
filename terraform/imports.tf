# Import blocks adopt existing resources during plan; no resources are created.
# The crawler main.tf block was generated from the live configuration via
# `terraform plan -generate-config-out=generated.tf` and then cleaned.
# The AWS-managed Athena workgroup `primary` is intentionally NOT managed.

import {
  to = aws_s3_bucket.raw
  id = var.bucket_name
}

import {
  to = aws_glue_catalog_database.weather
  id = "${data.aws_caller_identity.current.account_id}:${var.glue_database_name}"
}

import {
  to = aws_glue_crawler.weather
  id = var.crawler_name
}

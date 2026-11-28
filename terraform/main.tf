data "aws_caller_identity" "current" {}

data "aws_iam_role" "crawler" {
  name = var.crawler_role_name
}

# Adopted as-is. Only the bucket name is managed; all other bucket settings
# (versioning, encryption, ACLs, lifecycle rules, etc.) remain unmanaged.
resource "aws_s3_bucket" "raw" {
  bucket        = var.bucket_name
  force_destroy = false

  lifecycle {
    prevent_destroy = true
  }
}

# The Glue table inside this database is intentionally unmanaged (crawler-owned).
resource "aws_glue_catalog_database" "weather" {
  # The provider has no force_destroy argument for this resource.
  name = var.glue_database_name

  lifecycle {
    prevent_destroy = true
  }
}

# Adopted from the live GetCrawler response. Computed/read-only attributes
# (arn, id, region, tags_all) and empty optional settings are left unmanaged.
resource "aws_glue_crawler" "weather" {
  name          = var.crawler_name
  database_name = var.glue_database_name

  # GetCrawler returns the path-qualified role name, not the full ARN.
  role = "${trimprefix(data.aws_iam_role.crawler.path, "/")}${data.aws_iam_role.crawler.name}"

  # Exact string from the live crawler configuration.
  configuration = "{\"Version\":1.0,\"CreatePartitionIndex\":true}"

  lineage_configuration {
    crawler_lineage_settings = "DISABLE"
  }

  recrawl_policy {
    recrawl_behavior = "CRAWL_EVERYTHING"
  }

  s3_target {
    # No SampleSize is set on the real crawler; the provider rejects 0,
    # so the attribute is omitted (its zero value matches reality).
    path = "s3://${var.bucket_name}/weather/"
  }

  schema_change_policy {
    delete_behavior = "DEPRECATE_IN_DATABASE"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  lifecycle {
    prevent_destroy = true
  }
}

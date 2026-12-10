variable "environment" {}

variable "ingest_step_function_name" {}

variable "ingest_sfn_arn" {}

variable "source_name" {
  validation {
    condition     = var.source_name == lower(var.source_name)
    error_message = "The source_name should be lowercased"
  }
}

variable "sns_topic_subscription" {
  type = object({
    topic_arn     = string
    filter_policy = string
  })
  default = null
}

variable "ingest_lock" {
  type = object({
    group_id_gsi_name = string
    table_arn         = string
    table_name        = string
  })
}

variable "ingest_raw_cache_bucket_name" {}

variable "bucket_kms_arn" {
  default = null
}

variable "copy_source_bucket_arn" {}

variable "private_security_group_ids" {
  default = []
}

variable "private_subnet_ids" {
  default = []
}

variable "aggregator_lambda" {
  type = object({
    timeout = number
  })
  default = {
    # Set to max as we're not sure how long it'll take to do 10k messages and we’re seeing the Lambda timeout across multiple source systems causing items to reach the DLQ as duplicates
    timeout = 900
  }
}

variable "importer_lambda" {
  type = object({
    timeout                    = optional(number, 180)
    visibility_timeout         = optional(number, 300)
    handler                    = optional(string, "lambda_function.lambda_handler")
    runtime                    = optional(string, "python3.14")
    architecture               = optional(string, "arm64")
    memory_size                = optional(number, 128)
    additional_lambda_policies = optional(map(string), {})
    additional_lambda_env_vars = optional(map(string), {})
  })
  default = {}
}

variable "package_builder_lambda" {
  type = object({
    handler = string
  })
  default = {
    handler = "uk.gov.nationalarchives.preingesttdrpackagebuilder.Lambda::handleRequest"
  }
}

variable "aggregator_primary_grouping_window_seconds" {
  default = 300
}

variable "aggregator_secondary_grouping_window_seconds" {
  default     = 180
  description = "Additional time we wait before starting preingest to allow multiple invocations to form a single group, this is added to the aggregator_lambda_timeout_seconds when we start a group."
}

variable "vpc" {
  type = object({
    id  = string
    arn = string
  })
}

variable "delete_from_source" {
  type        = bool
  description = "Whether to delete the files and metadata from the source bucket"
  default     = false
}

variable "lambda_code_version" {}

variable "notifications_topic_arn" {}

variable "code_deploy_bucket" {}

variable "slack_api_destination_arn" {}

variable "general_notifications_channel_id" {}

variable "dri_migration_bucket_name" {}
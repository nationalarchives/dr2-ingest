variable "adhoc_bucket_name" {}

variable "aggregation_sqs_arns" {
  type = object({
    ad_hoc         = string
    court_document = string
    dri            = string
    tdr            = string
  })
}

variable "api_destination_arn" {}

variable "architecture_arm64" {}

variable "cc_queue_creator_queue" {}

variable "cleanup_handler_lambda_role_arn" {}

variable "cloudflare_and_vpc_endpoints_security_groups" {}

variable "code_deploy_bucket" {}

variable "ddb_security_group_id" {}

variable "outbound_https_to_discovery_security_group_id" {}

variable "dev_admin_role" {}

variable "dri_migration_bucket_name" {}

variable "entity_event_lambda_name" {}

variable "environment" {}

variable "e2e_test_roles" {}

variable "general_notifications_channel_id" {}

variable "get_latest_preservica_version_name" {}

variable "ingest_lock_dynamo_table_name" {}

variable "ingest_raw_cache_bucket_name" {}

variable "ingest_run_workflow_sfn_arn" {}

variable "ingest_step_function_name" {}

variable "ip_lock_checker_lambda_name" {}

variable "java_lambda" {
  type = object({
    memory_size     = number
    runtime         = string
    timeout_seconds = number
  })
}

variable "lambda_alias_name" {}

variable "lambda_code_version" {}

variable "lifecycle_rules" {}

variable "messages_visible_threshold" {}

variable "notifications_sns_arn" {}

variable "notifications_topic_name" {}

variable "object_store_bucket_name" {}

variable "org_wiz_access_role_arn" {}

variable "outbound_https_to_any_ip_security_group_id" {}

variable "postingest_table_name" {}

variable "preingest_module" {
  type = object({
    ad_hoc         = any
    cc_restore     = any
    court_document = any
    dri            = any
    pa             = any
    tdr            = any
  })
}

variable "preservica" {

  type = object({
    demo_secret_arn            = string
    demo_secret_name           = string
    ingest_bucket              = string
    rotate_password_name       = string
    rotate_password_lambda_arn = string
    secret = object({
      arn                                      = string
      name                                     = string
      read_metadata_arn                        = string
      read_metadata_name                       = string
      read_update_metadata_insert_content_arn  = string
      read_update_metadata_insert_content_name = string
      ssm_rotation                             = object({})
    })
    tenant = string
    url    = string
  })

}

variable "python_lambda" {
  type = object({
    memory_size     = number
    runtime         = string
    timeout_seconds = number
  })
}

variable "queue_creator_name" {}

variable "reconciler_output_prefix" {}

variable "s3_security_group_id" {}

variable "source_systems" {
  type = object({
    ss_uppercased = list(string)
    current_flow_control_ss = object({
      default = string
      dri     = string
    })
  })
}

variable "sse_encryption" {}

variable "terraform_role_arn" {}

variable "tre_prod_account_num" {}

variable "vpc" {
  type = object({
    arn             = string
    id              = string
    private_subnets = list(string)
  })
}

variable "https_to_vpc_endpoints_security_group_id" {}

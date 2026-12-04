data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

data "aws_ssm_parameter" "archivist_role" {
  name = "/${local.environment}/archivist_role"
}


locals {
  additional_user_roles = local.environment != "prod" ? [var.dev_admin_role] : []
  aws_region_name       = data.aws_region.current.region
  dashboard_lambdas = concat([
    local.entity_event_lambda_name,
    local.get_latest_preservica_version,
    local.ingest_asset_opex_creator_lambda_name,
    local.ingest_asset_reconciler_lambda_name,
    local.ingest_failure_notifications_lambda_name,
    local.ingest_find_existing_asset_name,
    local.ingest_folder_opex_creator_lambda_name,
    local.ingest_mapper_lambda_name,
    local.ingest_parent_folder_opex_creator_lambda_name,
    var.queue_creator_name,
    local.ingest_start_workflow_lambda_name,
    local.ingest_upsert_archive_folders_lambda_name,
    local.ingest_validate_generic_ingest_inputs_lambda_name,
    local.ingest_workflow_monitor_lambda_name,
    local.ip_lock_checker_lambda_name,
    var.preservica.rotate_password_name,
    var.preingest_module.tdr.aggregator_lambda.function_name,
    var.preingest_module.tdr.package_builder_lambda.function_name,
    var.preingest_module.tdr.importer_lambda.function_name,
    var.preingest_module.dri.aggregator_lambda.function_name,
    var.preingest_module.dri.package_builder_lambda.function_name,
    var.preingest_module.dri.importer_lambda.function_name,
    var.preingest_module.ad_hoc.aggregator_lambda.function_name,
    var.preingest_module.ad_hoc.package_builder_lambda.function_name,
    var.preingest_module.ad_hoc.importer_lambda.function_name
  ])
  environment = var.environment
  flow_control_configs = {
    intg = {
      maxConcurrency = 2,
      enabled        = true,
      sourceSystems = [
        {
          systemName       = var.source_systems.current_flow_control_ss.default
          reservedChannels = 0
          probability      = 100
        }
      ]
    }
    prod = {
      maxConcurrency = 4,
      enabled        = true,
      sourceSystems = [
        {
          systemName       = var.source_systems.current_flow_control_ss.dri
          reservedChannels = 0
          probability      = 1
        },
        {
          systemName       = var.source_systems.current_flow_control_ss.default
          reservedChannels = 1
          probability      = 99
        }
      ]
    }
    staging = {
      maxConcurrency = 2,
      enabled        = true,
      sourceSystems = [
        {
          systemName       = var.source_systems.current_flow_control_ss.default
          reservedChannels = 0
          probability      = 100
        }
      ]
    }
  }

  selected_flow_control_config = local.flow_control_configs[local.environment]
  # ingest_name                                  = "${local.environment}-dr2-ingest-${var.source_name}"

  ingest_raw_cache_bucket_name = "${local.environment}-dr2-ingest-raw-cache"
  sample_files_bucket_name     = "${local.environment}-dr2-sample-files"

  ingest_sfn_arn                                = "arn:aws:states:eu-west-2:${data.aws_caller_identity.current.account_id}:stateMachine:${var.ingest_step_function_name}"
  ingest_state_bucket_name                      = "${local.environment}-dr2-ingest-state"
  ingest_step_function_mapper_lambda_state_name = "Get metadata and update Files table"
  step_function_failure_log_group               = "step-function-failures"

  files_dynamo_table_name        = "${local.environment}-dr2-ingest-files"
  ingest_queue_dynamo_table_name = "${local.environment}-dr2-ingest-queue"

  files_table_batch_parent_global_secondary_index_name = "BatchParentPathIdx"
  ingest_lock_table_group_id_gsi_name                  = "IngestLockGroupIdx"
  ingest_lock_table_hash_key                           = "assetId"
  retry_statement                                      = jsonencode([{ ErrorEquals = ["States.ALL"], IntervalSeconds = 2, MaxAttempts = 6, BackoffRate = 2, JitterStrategy = "FULL" }])


  ingest_run_workflow_step_function_name = "${local.environment}-dr2-ingest-run-workflow"
  enable_point_in_time_recovery          = true

  tna_to_preservica_role_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${local.environment}-tna-to-preservica-ingest-s3-${var.preservica.tenant}"
  find_asset_heartbeat       = 1200

  ingest_run_workflow_sfn_arn = "arn:aws:states:${local.aws_region_name}:${data.aws_caller_identity.current.account_id}:stateMachine:${local.ingest_run_workflow_step_function_name}"
}


module "create_ingest_sfn_lambda_alias" {
  source     = "../create_lambda_alias"
  alias_name = var.lambda_alias_name
  lambdas = {
    (local.ingest_mapper_lambda_name)                         = module.dr2_ingest_mapper_lambda.lambda_function.version
    (local.ingest_validate_generic_ingest_inputs_lambda_name) = module.dr2_ingest_validate_generic_ingest_inputs_lambda.lambda_function.version
    (local.ingest_find_existing_asset_name)                   = module.ingest_find_existing_asset.lambda_function.version
    (local.ingest_asset_opex_creator_lambda_name)             = module.dr2_ingest_asset_opex_creator_lambda.lambda_function.version
    (local.ingest_folder_opex_creator_lambda_name)            = module.dr2_ingest_folder_opex_creator_lambda.lambda_function.version
    (local.ingest_parent_folder_opex_creator_lambda_name)     = module.dr2_ingest_parent_folder_opex_creator_lambda.lambda_function.version
    (local.ingest_asset_reconciler_lambda_name)               = module.dr2_ingest_asset_reconciler_lambda.lambda_function.version
    (local.ingest_flow_control_lambda_name)                   = module.dr2_ingest_flow_control_lambda.lambda_function.version
  }
}


module "dr2_ingest_step_function" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//sfn"
  step_function_definition = templatefile("${path.module}/templates/sfn/ingest_sfn_definition.json.tpl", {
    step_function_name                                = var.ingest_step_function_name,
    account_id                                        = data.aws_caller_identity.current.account_id
    ingest_validate_generic_ingest_inputs_lambda_name = local.ingest_validate_generic_ingest_inputs_lambda_name
    ingest_mapper_lambda_name                         = local.ingest_mapper_lambda_name
    ingest_mapper_lambda_state_name                   = local.ingest_step_function_mapper_lambda_state_name
    ingest_find_existing_asset_name_queue_url         = module.ingest_find_existing_asset_queue.sqs_queue_url
    ingest_asset_opex_creator_lambda_name             = local.ingest_asset_opex_creator_lambda_name
    ingest_folder_opex_creator_lambda_name            = local.ingest_folder_opex_creator_lambda_name
    ingest_parent_folder_opex_creator_lambda_name     = local.ingest_parent_folder_opex_creator_lambda_name
    ingest_asset_reconciler_lambda_name               = local.ingest_asset_reconciler_lambda_name
    ingest_lock_table_name                            = var.ingest_lock_dynamo_table_name
    ingest_lock_table_group_id_gsi_name               = local.ingest_lock_table_group_id_gsi_name
    ingest_lock_table_hash_key                        = local.ingest_lock_table_hash_key
    ingest_run_workflow_sfn_name                      = local.ingest_run_workflow_step_function_name
    notifications_topic_name                          = var.notifications_topic_name
    ingest_state_bucket_name                          = local.ingest_state_bucket_name
    ingest_raw_cache_bucket_name                      = local.ingest_raw_cache_bucket_name
    preservica_bucket_name                            = var.preservica.ingest_bucket
    ingest_files_table_name                           = local.files_dynamo_table_name
    ingest_queue_table_name                           = local.ingest_queue_dynamo_table_name
    ingest_flow_control_lambda_name                   = local.ingest_flow_control_lambda_name
    retry_statement                                   = local.retry_statement
    postingest_table_name                             = var.postingest_table_name
    alias_name                                        = var.lambda_alias_name
    find_asset_heartbeat                              = local.find_asset_heartbeat
    reconciler_output_prefix                          = var.reconciler_output_prefix
  })
  step_function_name = var.ingest_step_function_name
  step_function_role_policy_attachments = {
    step_function_policy = module.dr2_ingest_step_function_policy.policy_arn
  }
  depends_on = [module.create_ingest_sfn_lambda_alias]
}

module "dr2_ingest_run_workflow_step_function" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//sfn"
  step_function_definition = templatefile("${path.module}/templates/sfn/ingest_run_workflow_sfn_definition.json.tpl", {
    step_function_name                        = local.ingest_run_workflow_step_function_name
    account_id                                = data.aws_caller_identity.current.account_id
    ingest_upsert_archive_folders_lambda_name = local.ingest_upsert_archive_folders_lambda_name
    ingest_start_workflow_lambda_name         = local.ingest_start_workflow_lambda_name
    ingest_workflow_monitor_lambda_name       = local.ingest_workflow_monitor_lambda_name
    retry_statement                           = local.retry_statement,
    upsert_lambda_retry_statement             = jsonencode([{ ErrorEquals = ["States.ALL"], IntervalSeconds = module.dr2_ingest_upsert_archive_folders_lambda.lambda_function.timeout, MaxAttempts = 10, BackoffRate = 1, JitterStrategy = "FULL" }])
    alias_name                                = var.lambda_alias_name
  })
  step_function_name = local.ingest_run_workflow_step_function_name
  step_function_role_policy_attachments = {
    step_function_policy = module.dr2_ingest_run_workflow_step_function_policy.policy_arn
  }
  depends_on = [module.create_run_workflow_sfn_lambda_alias]
}

module "create_run_workflow_sfn_lambda_alias" {
  source = "../create_lambda_alias"
  lambdas = {
    (local.ingest_upsert_archive_folders_lambda_name) = module.dr2_ingest_upsert_archive_folders_lambda.lambda_function.version
    (local.ingest_start_workflow_lambda_name)         = module.dr2_ingest_start_workflow_lambda.lambda_function.version
    (local.ingest_workflow_monitor_lambda_name)       = module.dr2_ingest_workflow_monitor_lambda.lambda_function.version
  }
  alias_name = var.lambda_alias_name
}

module "ingest_state_bucket" {
  source      = "git::https://github.com/nationalarchives/da-terraform-modules//s3"
  bucket_name = local.ingest_state_bucket_name
  bucket_policy = templatefile("./templates/s3/lambda_access_bucket_policy.json.tpl", {
    lambda_role_arns = jsonencode([module.dr2_ingest_mapper_lambda.lambda_role_arn]),
    bucket_name      = local.ingest_state_bucket_name
  })
  kms_key_arn     = module.dr2_developer_key.kms_key_arn
  lifecycle_rules = var.lifecycle_rules
}


module "dr2_ingest_step_function_policy" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//iam_policy"
  name   = "${local.environment}-dr2-ingest-step-function-policy"
  policy_string = templatefile("${path.module}/templates/iam_policy/ingest_step_function_policy.json.tpl", {
    account_id                                        = data.aws_caller_identity.current.account_id
    ingest_validate_generic_ingest_inputs_lambda_name = local.ingest_validate_generic_ingest_inputs_lambda_name
    ingest_mapper_lambda_name                         = local.ingest_mapper_lambda_name
    ingest_upsert_archive_folders_lambda_name         = local.ingest_upsert_archive_folders_lambda_name
    ingest_asset_opex_creator_lambda_name             = local.ingest_asset_opex_creator_lambda_name
    ingest_folder_opex_creator_lambda_name            = local.ingest_folder_opex_creator_lambda_name
    ingest_parent_folder_opex_creator_lambda_name     = local.ingest_parent_folder_opex_creator_lambda_name
    ingest_start_workflow_lambda_name                 = local.ingest_start_workflow_lambda_name
    ingest_workflow_monitor_lambda_name               = local.ingest_workflow_monitor_lambda_name
    ingest_asset_reconciler_lambda_name               = local.ingest_asset_reconciler_lambda_name
    ingest_flow_control_lambda_name                   = local.ingest_flow_control_lambda_name
    ingest_lock_table_name                            = var.ingest_lock_dynamo_table_name
    ingest_lock_table_group_id_gsi_name               = local.ingest_lock_table_group_id_gsi_name
    notifications_topic_name                          = var.notifications_topic_name
    ingest_queue_table_name                           = local.ingest_queue_dynamo_table_name
    ingest_state_bucket_name                          = local.ingest_state_bucket_name
    ingest_raw_cache_bucket_name                      = local.ingest_raw_cache_bucket_name
    ingest_sfn_name                                   = var.ingest_step_function_name
    ingest_run_workflow_sfn_name                      = local.ingest_run_workflow_step_function_name
    tna_to_preservica_role_arn                        = local.tna_to_preservica_role_arn
    preingest_tdr_step_function_arn                   = var.preingest_module.tdr.preingest_sfn_arn
    preingest_dri_step_function_arn                   = var.preingest_module.dri.preingest_sfn_arn
    preingest_adhoc_step_function_arn                 = var.preingest_module.ad_hoc.preingest_sfn_arn
    preingest_restore_step_function_arn               = var.preingest_module.cc_restore.preingest_sfn_arn
    preingest_court_document_step_function_arn        = var.preingest_module.court_document.preingest_sfn_arn
    ingest_run_workflow_sfn_arn                       = local.ingest_run_workflow_sfn_arn
    postingest_table_name                             = var.postingest_table_name
    ingest_find_existing_asset_queue_arn              = module.ingest_find_existing_asset_queue.sqs_queue.arn
  })
}

module "dr2_ingest_run_workflow_step_function_policy" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//iam_policy"
  name   = "${local.environment}-dr2-ingest-run-workflow-step-function-policy"
  policy_string = templatefile("${path.module}/templates/iam_policy/ingest_run_workflow_step_function_policy.json.tpl", {
    account_id                                = data.aws_caller_identity.current.account_id
    ingest_upsert_archive_folders_lambda_name = local.ingest_upsert_archive_folders_lambda_name
    ingest_start_workflow_lambda_name         = local.ingest_start_workflow_lambda_name
    ingest_workflow_monitor_lambda_name       = local.ingest_workflow_monitor_lambda_name,
    ingest_step_function_name                 = var.ingest_step_function_name
  })
}


module "files_table" {
  source                         = "git::https://github.com/nationalarchives/da-terraform-modules//dynamo"
  hash_key                       = { name = "id", type = "S" }
  range_key                      = { name = "batchId", type = "S" }
  table_name                     = local.files_dynamo_table_name
  server_side_encryption_enabled = true
  kms_key_arn                    = module.dr2_kms_key.kms_key_arn
  ttl_attribute_name             = "ttl"
  stream_enabled                 = true
  stream_view_type               = "NEW_IMAGE"
  deletion_protection_enabled    = true
  additional_attributes = [
    { name = "batchId", type = "S" },
    { name = "parentPath", type = "S" }
  ]
  global_secondary_indexes = [
    {
      name            = local.files_table_batch_parent_global_secondary_index_name
      hash_key        = "batchId"
      range_key       = "parentPath"
      projection_type = "ALL"
    }
  ]
  point_in_time_recovery_enabled = local.enable_point_in_time_recovery
}

module "ingest_lock_table" {
  source                         = "git::https://github.com/nationalarchives/da-terraform-modules//dynamo"
  hash_key                       = { name = local.ingest_lock_table_hash_key, type = "S" }
  table_name                     = var.ingest_lock_dynamo_table_name
  server_side_encryption_enabled = false
  additional_attributes = [
    { name = "groupId", type = "S" }
  ]
  global_secondary_indexes = [
    {
      name            = local.ingest_lock_table_group_id_gsi_name
      hash_key        = "groupId"
      projection_type = "ALL"
    }
  ]
  point_in_time_recovery_enabled = local.enable_point_in_time_recovery
}

module "ingest_queue_table" {
  source                         = "git::https://github.com/nationalarchives/da-terraform-modules//dynamo"
  hash_key                       = { name = "sourceSystem", type = "S" }
  range_key                      = { name = "queuedAt", type = "S" }
  table_name                     = local.ingest_queue_dynamo_table_name
  server_side_encryption_enabled = false
  deletion_protection_enabled    = true
  point_in_time_recovery_enabled = local.enable_point_in_time_recovery
}


module "sample_files_bucket" {
  source            = "git::https://github.com/nationalarchives/da-terraform-modules//s3"
  bucket_name       = local.sample_files_bucket_name
  create_log_bucket = false
  kms_key_arn       = module.dr2_kms_key.kms_key_arn
  lifecycle_rules   = var.lifecycle_rules
}

module "ingest_raw_cache_bucket" {
  source      = "git::https://github.com/nationalarchives/da-terraform-modules//s3"
  bucket_name = local.ingest_raw_cache_bucket_name
  kms_key_arn = module.dr2_kms_key.kms_key_arn
  lifecycle_rules = concat(
    var.lifecycle_rules,
    [
      {
        id     = "delete-objects-with-to-be-deleted-tag"
        status = "Enabled"
        filter = {
          tag = {
            key   = "TO_BE_DELETED"
            value = "true"
          }
        }
        expiration = {
          days = 1
        }
      },
      {
        id     = "delete-expired-delete-markers"
        status = "Enabled",
        expiration = {
          expired_object_delete_marker = true
        }
      },
      {
        id     = "delete-noncurrent-versions-after-seven-days"
        status = "Enabled"
        noncurrent_version_expiration = {
          noncurrent_days = 7
        }
      }
  ])
}

module "dr2_developer_key" {
  source   = "git::https://github.com/nationalarchives/da-terraform-modules//kms"
  key_name = "${local.environment}-kms-dr2-dev"
  default_policy_variables = {
    user_roles = [
      var.dev_admin_role,
      var.org_wiz_access_role_arn,
      module.dr2_ingest_mapper_lambda.lambda_role_arn,
      module.dr2_ingest_step_function.step_function_role_arn
    ]
    ci_roles = [var.terraform_role_arn]
    service_details = [
      { service_name = "s3" },
      { service_name = "sns" },
      { service_name = "logs.eu-west-2" },
      { service_name = "cloudwatch" }
    ]
  }
}

module "dr2_kms_key" {
  source   = "git::https://github.com/nationalarchives/da-terraform-modules//kms"
  key_name = "${local.environment}-kms-dr2"
  default_policy_variables = {
    user_roles = concat([
      var.org_wiz_access_role_arn,
      module.ingest_find_existing_asset.lambda_role_arn,
      module.ingest_find_existing_asset.lambda_role_arn,
      module.dr2_ingest_validate_generic_ingest_inputs_lambda.lambda_role_arn,
      module.dr2_ingest_mapper_lambda.lambda_role_arn,
      module.dr2_ingest_asset_opex_creator_lambda.lambda_role_arn,
      module.dr2_ingest_folder_opex_creator_lambda.lambda_role_arn,
      module.dr2_ingest_upsert_archive_folders_lambda.lambda_role_arn,
      module.dr2_ingest_parent_folder_opex_creator_lambda.lambda_role_arn,
      module.dr2_ingest_asset_reconciler_lambda.lambda_role_arn,
      module.dr2_ingest_step_function.step_function_role_arn,
      var.preingest_module.pa.aggregator_lambda.role,
      var.preingest_module.pa.package_builder_lambda.role,
      var.preingest_module.pa.importer_lambda.role,
      var.preingest_module.tdr.aggregator_lambda.role,
      var.preingest_module.tdr.package_builder_lambda.role,
      var.preingest_module.tdr.importer_lambda.role,
      var.preingest_module.dri.aggregator_lambda.role,
      var.preingest_module.dri.package_builder_lambda.role,
      var.preingest_module.dri.importer_lambda.role,
      var.preingest_module.ad_hoc.aggregator_lambda.role,
      var.preingest_module.ad_hoc.package_builder_lambda.role,
      var.preingest_module.ad_hoc.importer_lambda.role,
      var.preingest_module.cc_restore.aggregator_lambda.role,
      var.preingest_module.cc_restore.package_builder_lambda.role,
      var.preingest_module.cc_restore.importer_lambda.role,
      var.preingest_module.court_document.aggregator_lambda.role,
      var.preingest_module.court_document.package_builder_lambda.role,
      var.preingest_module.court_document.importer_lambda.role,
      var.cleanup_handler_lambda_role_arn,
      local.tna_to_preservica_role_arn,
    ], local.additional_user_roles, var.e2e_test_roles)
    ci_roles = [var.terraform_role_arn]
    service_details = [
      { service_name = "cloudwatch" },
      { service_name = "sns", service_source_account = var.tre_prod_account_num },
      { service_name = "sns" },
    ]
  }
}

resource "aws_cloudwatch_dashboard" "ingest_dashboard" {
  dashboard_body = templatefile("${path.module}/templates/logs/ingest_dashboard.json.tpl", {
    account_id                      = data.aws_caller_identity.current.account_id,
    environment                     = local.environment,
    step_function_failure_log_group = local.step_function_failure_log_group
    source_list                     = join(" | ", [for lambda in local.dashboard_lambdas : format("SOURCE '/aws/lambda/%s'", lambda)])
  })
  dashboard_name = "${local.environment}-dr2-ingest-dashboard"
}


resource "aws_ssm_parameter" "flow_control_config" {
  name  = "/${local.environment}/flow-control-config"
  type  = "String"
  value = jsonencode(local.selected_flow_control_config)

  lifecycle {
    precondition {
      condition     = sum([for i in local.selected_flow_control_config.sourceSystems : i.probability]) == 100
      error_message = "The sum of probabilities for source systems must equal 100."
    }

    precondition {
      condition     = sum([for i in local.selected_flow_control_config.sourceSystems : i.reservedChannels]) <= local.selected_flow_control_config.maxConcurrency
      error_message = "The sum of reserved channels for source systems must not exceed the maximum concurrency."
    }
  }
}

module "failed_ingest_step_function_event_bridge_rule" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//eventbridge_api_destination_rule"
  event_pattern = templatefile("${path.module}/templates/eventbridge/step_function_failed_event_pattern.json.tpl", {
    step_function_arns = jsonencode([
      module.dr2_ingest_step_function.step_function_arn,
      var.preingest_module.tdr.preingest_sfn_arn,
      var.preingest_module.dri.preingest_sfn_arn,
      var.preingest_module.ad_hoc.preingest_sfn_arn,
      module.dr2_ingest_run_workflow_step_function.step_function_arn
    ])
  })
  name                = "${local.environment}-dr2-eventbridge-ingest-step-function-failure"
  api_destination_arn = var.api_destination_arn
  api_destination_input_transformer = {
    input_paths = {
      "name"   = "$.detail.name",
      "status" = "$.detail.status",
      "sfnArn" = "$.detail.stateMachineArn"
    }
    input_template = templatefile("${path.module}/templates/eventbridge/slack_message_input_template.json.tpl", {
      channel_id   = var.general_notifications_channel_id
      slackMessage = ":warning: Step function `<sfnArn>` with name <name> has <status>"
    })
  }
  log_group_destination_input_transformer = {
    log_group_name = local.step_function_failure_log_group
    input_paths = {
      "name"      = "$.detail.name",
      "status"    = "$.detail.status",
      "startDate" = "$.detail.startDate",
      "sfnArn"    = "$.detail.stateMachineArn"
    }
    input_template = templatefile("${path.module}/templates/eventbridge/cloudwatch_message_input_template.json.tpl", {
      message = "Step function `<sfnArn>` with name <name> has <status>"
    })
  }
  lambda_target_arn = "arn:aws:lambda:eu-west-2:${data.aws_caller_identity.current.account_id}:function:${local.ingest_failure_notifications_lambda_name}"
}
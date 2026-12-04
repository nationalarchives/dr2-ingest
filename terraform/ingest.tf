module "ingest" {
  source = "./modules/ingest"

  adhoc_bucket_name = local.adhoc_bucket_name
  aggregation_sqs_arns = {
    ad_hoc         = module.preingest["ad_hoc"].aggregator_sqs.sqs_arn,
    court_document = module.preingest["court_document"].aggregator_sqs.sqs_arn
    dri            = module.preingest["dri"].aggregator_sqs.sqs_arn,
    tdr            = module.preingest["tdr"].aggregator_sqs.sqs_arn,
  }
  api_destination_arn                           = module.eventbridge_alarm_notifications_destination.api_destination_arn
  architecture_arm64                            = local.architecture_arm64
  cc_queue_creator_queue                        = module.dr2_custodial_copy_queue_creator_queue.sqs_arn
  cleanup_handler_lambda_role_arn               = module.cleanup_handler_lambda.lambda_role_arn
  cloudflare_and_vpc_endpoints_security_groups  = local.clouflare_and_vpc_endpoints_security_groups
  code_deploy_bucket                            = local.code_deploy_bucket
  ddb_security_group_id                         = module.outbound_https_access_for_dynamo_db.security_group_id
  dev_admin_role                                = data.aws_ssm_parameter.dev_admin_role.value
  dri_migration_bucket_name                     = local.dri_migration_bucket_name
  e2e_test_roles                                = local.e2e_test_roles
  environment                                   = local.environment
  general_notifications_channel_id              = local.general_notifications_channel_id
  outbound_https_to_discovery_security_group_id = module.outbound_https_to_discovery.security_group_id
  https_to_vpc_endpoints_security_group_id      = module.https_to_vpc_endpoints_security_group.security_group_id
  ingest_lock_dynamo_table_name                 = local.ingest_lock_dynamo_table_name
  ingest_raw_cache_bucket_name                  = local.ingest_raw_cache_bucket_name
  ingest_step_function_name                     = local.ingest_step_function_name
  java_lambda = {
    memory_size     = local.java_lambda_memory_size
    runtime         = local.java_runtime
    timeout_seconds = local.java_timeout_seconds
  }
  lambda_alias_name                          = local.lambda_alias_name
  lambda_code_version                        = var.lambda_code_version
  lifecycle_rules                            = local.lifecycle_rules
  messages_visible_threshold                 = local.messages_visible_threshold
  notifications_sns_arn                      = module.dr2_notifications_sns.sns_arn
  notifications_topic_name                   = local.notifications_topic_name
  object_store_bucket_name                   = local.object_store_bucket_name
  org_wiz_access_role_arn                    = data.aws_iam_role.org_wiz_access_role.arn
  outbound_https_to_any_ip_security_group_id = module.outbound_https_to_any_ip_sg.security_group_id
  postingest_table_name                      = module.postingest.postingest_table_name
  preingest_module = {
    ad_hoc         = module.preingest["ad_hoc"]
    cc_restore     = module.preingest["cc_restore"]
    court_document = module.preingest["court_document"]
    dri            = module.preingest["dri"]
    pa             = module.preingest["pa"]
    tdr            = module.preingest["tdr"]
  }
  preservica = {
    demo_secret_arn            = aws_secretsmanager_secret.demo_preservica_secret.arn
    demo_secret_name           = aws_secretsmanager_secret.demo_preservica_secret.name
    ingest_bucket              = local.preservica_ingest_bucket
    rotate_password_name       = local.rotate_preservation_system_password_name
    rotate_password_lambda_arn = module.dr2_rotate_preservation_system_password_lambda.lambda_arn
    secret = {
      arn                                      = aws_secretsmanager_secret.preservica_secret.arn
      name                                     = aws_secretsmanager_secret.preservica_secret.name
      read_metadata_arn                        = aws_secretsmanager_secret.preservica_read_metadata.arn
      read_metadata_name                       = aws_secretsmanager_secret.preservica_read_metadata.name
      read_update_metadata_insert_content_arn  = aws_secretsmanager_secret.preservica_read_update_metadata_insert_content.arn
      read_update_metadata_insert_content_name = aws_secretsmanager_secret.preservica_read_update_metadata_insert_content.name
      ssm_rotation                             = aws_secretsmanager_secret_rotation.secret_rotation
    }
    tenant = local.preservica_tenant
    url    = data.aws_ssm_parameter.preservica_url.value
  }
  python_lambda = {
    memory_size            = local.python_lambda_memory_size
    runtime         = local.python_runtime
    timeout_seconds = local.python_timeout_seconds
  }
  queue_creator_name   = local.ingest_queue_creator_name
  reconciler_output_prefix = local.reconciler_output_prefix
  s3_security_group_id = module.outbound_https_access_for_s3.security_group_id
  source_systems = {
    ss_uppercased = local.source_systems
    current_flow_control_ss = {
      default = local.default
      dri     = local.dri
    }
  }
  sse_encryption       = local.sse_encryption
  terraform_role_arn   = local.terraform_role_arn
  tre_prod_account_num = module.tre_config.account_numbers["prod"]
  vpc = {
    arn             = module.vpc.vpc.arn
    id              = module.vpc.vpc.id
    private_subnets = module.vpc.private_subnets
  }
}


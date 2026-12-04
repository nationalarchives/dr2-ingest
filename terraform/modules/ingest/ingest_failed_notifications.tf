locals {
  ingest_failure_notifications_lambda_key  = "ingest-failure-notifications"
  ingest_failure_notifications_lambda_name = "${local.environment}-dr2-${local.ingest_failure_notifications_lambda_key}"
}

module "dr2_ingest_failure_notifications_lambda" {
  source        = "git::https://github.com/nationalarchives/da-terraform-modules//lambda"
  function_name = local.ingest_failure_notifications_lambda_name
  handler       = "uk.gov.nationalarchives.ingestfailurenotifications.Lambda::handleRequest"
  policies = {
    "${local.ingest_failure_notifications_lambda_name}-policy" = templatefile("${path.module}/templates/iam_policy/failure_notifications_policy.json.tpl", {
      account_id               = data.aws_caller_identity.current.account_id
      lambda_name              = local.ingest_failure_notifications_lambda_name
      dynamo_db_file_table_arn = module.ingest_lock_table.table_arn
      gsi_name                 = local.ingest_lock_table_group_id_gsi_name
      sns_arn                  = var.notifications_sns_arn
      vpc_id                   = var.vpc.id
    })
  }
  s3_bucket       = var.code_deploy_bucket
  s3_key          = "${var.lambda_code_version}/${local.ingest_failure_notifications_lambda_key}"
  timeout_seconds = var.java_lambda.timeout_seconds
  memory_size     = var.java_lambda.memory_size
  runtime         = var.java_lambda.runtime
  architecture    = var.architecture_arm64
  tags            = {}
  plaintext_env_vars = {
    LOCK_DDB_TABLE                  = var.ingest_lock_dynamo_table_name
    LOCK_DDB_TABLE_GROUPID_GSI_NAME = local.ingest_lock_table_group_id_gsi_name
    OUTPUT_TOPIC_ARN                = var.notifications_sns_arn
  }
  lambda_invoke_permissions = {
    "events.amazonaws.com" = module.failed_ingest_step_function_event_bridge_rule.rule_arn
  }

  vpc_config = {
    subnet_ids         = var.vpc.private_subnets
    security_group_ids = [var.ddb_security_group_id, var.https_to_vpc_endpoints_security_group_id] # Needs: DynamoDB and SNS.
  }
}

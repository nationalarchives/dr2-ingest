locals {
  pause_ingest_key = "pause-ingest"
  pause_ingest     = "${local.environment}-dr2-${local.pause_ingest_key}"
}
module "pause_ingest_lambda" {
  source        = "git::https://github.com/nationalarchives/da-terraform-modules//lambda"
  function_name = local.pause_ingest
  handler       = "pause_ingest.lambda_handler"
  policies = {
    "${local.pause_ingest}-policy" : templatefile("${path.module}/templates/iam_policy/pause_ingest_lambda_policy.json.tpl", {
      account_number = data.aws_caller_identity.current.account_id
      environment    = local.environment
      lambda_name    = local.pause_ingest
    })
  }
  s3_bucket       = local.code_deploy_bucket
  s3_key          = "${var.lambda_code_version}/${local.pause_ingest_key}"
  timeout_seconds = 10
  memory_size     = local.python_lambda_memory_size
  runtime         = local.python_runtime
  architecture    = local.architecture_arm64
  tags            = {}
  lambda_invoke_permissions = {
    "events.amazonaws.com" = module.pause_ingest_checker_cloudwatch_event.event_arn
  }
  plaintext_env_vars = {
    TRIGGER_ARNS = jsonencode([
      local.preingest_ad_hoc_module.aggregator_sqs.sqs_arn,
      local.preingest_court_doc_module.aggregator_sqs.sqs_arn,
      local.preingest_dri_module.aggregator_sqs.sqs_arn,
      local.preingest_tdr_module.aggregator_sqs.sqs_arn,
      module.ingest.ingest_find_existing_asset_queue_sqs_arn
    ])
    ENVIRONMENT = local.environment
  }
  vpc_config = {
    subnet_ids         = module.vpc.private_subnets
    security_group_ids = [module.outbound_https_to_any_ip_sg.security_group_id, module.https_to_vpc_endpoints_security_group.security_group_id] # Needs: EventBridge, AWS Lambda API and SSM Parameter Store.
  }
}

module "pause_ingest_checker_cloudwatch_event" {
  source                  = "git::https://github.com/nationalarchives/da-terraform-modules//cloudwatch_events"
  rule_name               = "${local.environment}-dr2-pause-ingest-event-schedule"
  schedule                = "cron(0 7-18 ? * MON-FRI *)"
  lambda_event_target_arn = "arn:aws:lambda:eu-west-2:${data.aws_caller_identity.current.account_id}:function:${local.pause_ingest}"
}

locals {
  ingest_metric_collector_lambda_key  = "ingest-metric-collector"
  ingest_metric_collector_lambda_name = "${local.environment}-dr2-${local.ingest_metric_collector_lambda_key}"
  invocation_event_rule_name          = "${local.environment}-dr2-${local.ingest_metric_collector_lambda_key}-invocation-rule"
  cloudwatch_event_target_lambda      = "${local.environment}-dr2-${local.ingest_metric_collector_lambda_key}-lambda-target"
  ingest_metric_collector_count       = local.environment == "prod" ? 1 : 0
}

module "dr2_ingest_metric_collector_lambda" {
  count           = local.ingest_metric_collector_count
  source          = "git::https://github.com/nationalarchives/da-terraform-modules//lambda"
  description     = "A lambda function to collect ingest metrics"
  function_name   = local.ingest_metric_collector_lambda_name
  handler         = "ingest_metric_collector.lambda_handler"
  timeout_seconds = local.python_timeout_seconds
  runtime         = local.python_runtime
  architecture    = local.architecture_arm64
  s3_bucket       = local.code_deploy_bucket
  s3_key          = "${var.lambda_code_version}/${local.ingest_metric_collector_lambda_key}"
  policies = {
    "${local.ingest_metric_collector_lambda_name}-policy" = templatefile("./templates/iam_policy/ingest_metric_collection_lambda_policy.json.tpl", {
      account_id                 = data.aws_caller_identity.current.account_id
      lambda_name                = local.ingest_metric_collector_lambda_name
      workflow_step_function_arn = module.dr2_ingest_run_workflow_step_function.step_function_arn
      ingest_queue_table_arn     = module.ingest_queue_table.table_arn
    })
  }
  plaintext_env_vars = {
    SOURCE_SYSTEMS           = jsonencode(local.source_systems)
    MAPPER_LAMBDA_STATE_NAME = local.ingest_step_function_mapper_lambda_state_name
  }
  vpc_config = {
    subnet_ids         = module.vpc.private_subnets
    security_group_ids = [module.outbound_https_to_any_ip_sg.security_group_id, module.https_to_vpc_endpoints_security_group.security_group_id] # Needs: Step Functions, DynamoDB and CloudWatch Metrics.
  }
  tags = {
    Name = local.ingest_metric_collector_lambda_name
  }
}

resource "aws_cloudwatch_event_rule" "fire_event_every_minute" {
  count               = local.ingest_metric_collector_count
  name                = local.invocation_event_rule_name
  description         = "triggers the lambda every minute"
  schedule_expression = "rate(1 minute)"
}

resource "aws_cloudwatch_event_target" "lambda_trigger" {
  count     = local.ingest_metric_collector_count
  rule      = aws_cloudwatch_event_rule.fire_event_every_minute[count.index].name
  target_id = local.cloudwatch_event_target_lambda
  arn       = module.dr2_ingest_metric_collector_lambda[count.index].lambda_arn
}

resource "aws_lambda_permission" "allow_eventbridge" {
  count         = local.ingest_metric_collector_count
  statement_id  = "AllowExecutionFromEventBridge"
  action        = "lambda:InvokeFunction"
  function_name = local.ingest_metric_collector_lambda_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.fire_event_every_minute[count.index].arn
}

moved {
  from = aws_lambda_permission.allow_eventbridge
  to   = aws_lambda_permission.allow_eventbridge[0]
}

moved {
  from = aws_cloudwatch_event_target.lambda_trigger
  to   = aws_cloudwatch_event_target.lambda_trigger[0]
}

moved {
  from = aws_cloudwatch_event_rule.fire_event_every_minute
  to   = aws_cloudwatch_event_rule.fire_event_every_minute[0]
}

moved {
  from = module.dr2_ingest_metric_collector_lambda
  to   = module.dr2_ingest_metric_collector_lambda[0]
}
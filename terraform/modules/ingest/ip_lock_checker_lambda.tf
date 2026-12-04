locals {
  ip_lock_checker_lambda_key  = "ip-lock-checker"
  ip_lock_checker_lambda_name = "${local.environment}-dr2-${local.ip_lock_checker_lambda_key}"
}

module "dr2_ip_lock_checker_cloudwatch_event" {
  source                  = "git::https://github.com/nationalarchives/da-terraform-modules//cloudwatch_events"
  rule_name               = "${local.environment}-dr2-ip-lock-checker-schedule"
  schedule                = "rate(1 hour)"
  lambda_event_target_arn = "arn:aws:lambda:eu-west-2:${data.aws_caller_identity.current.account_id}:function:${local.ip_lock_checker_lambda_name}"
}

module "dr2_ip_lock_checker_lambda" {
  source        = "git::https://github.com/nationalarchives/da-terraform-modules//lambda"
  function_name = local.ip_lock_checker_lambda_name

  handler         = "ip_lock_checker.lambda_handler"
  timeout_seconds = var.python_lambda.timeout_seconds
  policies = {
    "${local.ip_lock_checker_lambda_name}-policy" = templatefile("./templates/iam_policy/ip_lock_checker_policy.json.tpl", {
      account_id  = data.aws_caller_identity.current.account_id
      lambda_name = local.ip_lock_checker_lambda_name
    })
  }
  s3_bucket = var.code_deploy_bucket
  s3_key    = "${var.lambda_code_version}/${local.ip_lock_checker_lambda_key}"
  lambda_invoke_permissions = {
    "events.amazonaws.com" = module.dr2_ip_lock_checker_cloudwatch_event.event_arn
  }
  memory_size  = var.python_lambda.memory_size
  runtime      = var.python_lambda.runtime
  architecture = var.architecture_arm64
  plaintext_env_vars = {
    PRESERVICA_URL = var.preservica.url
  }
  tags = {}
}

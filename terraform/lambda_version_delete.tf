locals {
  delete_lambda_version_name = "${local.environment}-dr2-delete-lambda-version"
}
module "dr2_delete_lambda_version_schedule" {
  source                  = "git::https://github.com/nationalarchives/da-terraform-modules//cloudwatch_events?ref=main"
  rule_name               = "${local.delete_lambda_version_name}-schedule"
  schedule                = "rate(1 day)"
  lambda_event_target_arn = "arn:aws:lambda:eu-west-2:${data.aws_caller_identity.current.account_id}:function:${local.delete_lambda_version_name}"
}

data "archive_file" "delete_lambda_version_code" {
  type        = "zip"
  source_file = "${path.module}/templates/lambda/delete_lambda_versions.py"
  output_path = "${path.module}/templates/lambda/function.zip"
}

module "dr2_delete_lambda_version_lambda" {
  source          = "git::https://github.com/nationalarchives/da-terraform-modules//lambda?ref=main"
  function_name   = local.delete_lambda_version_name
  handler         = "delete_lambda_versions.lambda_handler"
  filename        = data.archive_file.delete_lambda_version_code.output_path
  timeout_seconds = 900
  memory_size     = local.python_lambda_memory_size
  runtime         = local.python_runtime
  tags            = {}
  policies = {
    "${local.delete_lambda_version_name}-policy" = templatefile("${path.module}/templates/iam_policy/version_delete.json.tpl", {
      account_id  = data.aws_caller_identity.current.account_id,
      lambda_name = local.delete_lambda_version_name,
      lambdas_to_delete = jsonencode(flatten([
        for l in concat(
          flatten(
            [for name, lambda in module.ingest.step_function_lambdas : lambda.lambda_function]
            ), [
            local.preingest_cc_restore_module.package_builder_lambda,
            local.preingest_dri_module.package_builder_lambda,
            local.preingest_tdr_module.package_builder_lambda,
            local.preingest_ad_hoc_module.package_builder_lambda,
            local.preingest_court_doc_module.package_builder_lambda,
            local.preingest_pa_module.package_builder_lambda
          ]
        ) : ["${l.arn}:*", l.arn]
      ]))
    })
  }
  lambda_invoke_permissions = {
    "events.amazonaws.com" = module.dr2_delete_lambda_version_cloudwatch_event.event_arn
  }
  vpc_config = {
    subnet_ids         = module.vpc.private_subnets
    security_group_ids = [module.outbound_https_to_any_ip_sg.security_group_id] # Needs: AWS Lambda API.
  }
}

module "dr2_delete_lambda_version_cloudwatch_event" {
  source                  = "git::https://github.com/nationalarchives/da-terraform-modules//cloudwatch_events"
  rule_name               = local.delete_lambda_version_name
  schedule                = "rate(30 days)"
  lambda_event_target_arn = "arn:aws:lambda:eu-west-2:${data.aws_caller_identity.current.account_id}:function:${local.delete_lambda_version_name}"
}

locals {
  ingest_validate_generic_ingest_inputs_key_name    = "ingest-validate-generic-ingest-inputs"
  ingest_validate_generic_ingest_inputs_lambda_name = "${local.environment}-dr2-${local.ingest_validate_generic_ingest_inputs_key_name}"
}

module "dr2_ingest_validate_generic_ingest_inputs_lambda" {
  source          = "git::https://github.com/nationalarchives/da-terraform-modules//lambda"
  function_name   = local.ingest_validate_generic_ingest_inputs_lambda_name
  handler         = "uk.gov.nationalarchives.ingestvalidategenericingestinputs.Lambda::handleRequest"
  timeout_seconds = var.java_lambda.timeout_seconds
  policies = {
    "${local.ingest_validate_generic_ingest_inputs_lambda_name}-policy" = templatefile("./templates/iam_policy/ingest_validate_generic_ingest_inputs_policy.json.tpl", {
      raw_cache_bucket_name = local.ingest_raw_cache_bucket_name
      account_id            = data.aws_caller_identity.current.account_id
      lambda_name           = local.ingest_validate_generic_ingest_inputs_lambda_name
      vpc_arn               = var.vpc.arn
    })
  }
  publish_version = true
  snap_start      = true
  memory_size     = var.java_lambda.memory_size
  s3_bucket       = var.code_deploy_bucket
  s3_key          = "${var.lambda_code_version}/${local.ingest_validate_generic_ingest_inputs_key_name}"
  runtime         = var.java_lambda.runtime
  architecture    = var.architecture_arm64
  vpc_config = {
    subnet_ids         = var.vpc.private_subnets
    security_group_ids = [var.s3_security_group_id] # Needs: S3.
  }
  tags = {
    Name        = local.ingest_validate_generic_ingest_inputs_lambda_name
    SfnFunction = "true"

  }
}

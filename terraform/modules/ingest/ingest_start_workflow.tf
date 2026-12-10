locals {
  ingest_start_workflow_key_name    = "ingest-start-workflow"
  ingest_start_workflow_lambda_name = "${local.environment}-dr2-${local.ingest_start_workflow_key_name}"
}

module "dr2_ingest_start_workflow_lambda" {
  source          = "git::https://github.com/nationalarchives/da-terraform-modules//lambda"
  function_name   = local.ingest_start_workflow_lambda_name
  handler         = "uk.gov.nationalarchives.ingeststartworkflow.Lambda::handleRequest"
  timeout_seconds = var.java_lambda.timeout_seconds
  policies = {
    "${local.ingest_start_workflow_lambda_name}-policy" = templatefile("./templates/iam_policy/ingest_start_workflow_policy.json.tpl", {
      account_id                 = data.aws_caller_identity.current.account_id
      lambda_name                = local.ingest_start_workflow_lambda_name
      secrets_manager_secret_arn = var.preservica.secret.arn
      vpc_id                     = var.vpc.id
    })
  }
  s3_bucket       = var.code_deploy_bucket
  s3_key          = "${var.lambda_code_version}/${local.ingest_start_workflow_key_name}"
  publish_version = true
  snap_start      = true
  memory_size     = var.java_lambda.memory_size
  runtime         = var.java_lambda.runtime
  architecture    = var.architecture_arm64
  plaintext_env_vars = {
    PRESERVICA_SECRET_NAME = var.preservica.secret.name
  }
  vpc_config = {
    subnet_ids         = var.vpc.private_subnets
    security_group_ids = var.cloudflare_and_vpc_endpoints_security_groups # Needs: Preservica (via Cloudflare) and Secrets Manager.
  }
  tags = {
    Name        = local.ingest_start_workflow_lambda_name
    SfnFunction = "true"
  }
}

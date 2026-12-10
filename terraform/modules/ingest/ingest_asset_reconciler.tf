locals {
  ingest_asset_reconciler_key_name    = "ingest-asset-reconciler"
  ingest_asset_reconciler_lambda_name = "${local.environment}-dr2-${local.ingest_asset_reconciler_key_name}"
}

module "dr2_ingest_asset_reconciler_lambda" {
  source          = "git::https://github.com/nationalarchives/da-terraform-modules//lambda"
  function_name   = local.ingest_asset_reconciler_lambda_name
  handler         = "uk.gov.nationalarchives.ingestassetreconciler.Lambda::handleRequest"
  timeout_seconds = var.java_lambda.timeout_seconds
  policies = {
    "${local.ingest_asset_reconciler_lambda_name}-policy" = templatefile("./templates/iam_policy/ingest_asset_reconciler_policy.json.tpl", {
      account_id                 = data.aws_caller_identity.current.account_id
      lambda_name                = local.ingest_asset_reconciler_lambda_name
      dynamo_db_file_table_arn   = module.files_table.table_arn
      gsi_name                   = local.files_table_batch_parent_global_secondary_index_name
      dynamo_db_lock_table_arn   = module.ingest_lock_table.table_arn
      secrets_manager_secret_arn = var.preservica.secret.read_metadata_arn
      vpc_id                     = var.vpc.id
    })
  }
  publish_version = true
  snap_start      = true
  s3_bucket       = var.code_deploy_bucket
  s3_key          = "${var.lambda_code_version}/${local.ingest_asset_reconciler_key_name}"
  memory_size     = var.java_lambda.memory_size
  runtime         = var.java_lambda.runtime
  architecture    = var.architecture_arm64
  plaintext_env_vars = {
    FILES_DDB_TABLE                      = local.files_dynamo_table_name
    FILES_DDB_TABLE_BATCHPARENT_GSI_NAME = local.files_table_batch_parent_global_secondary_index_name
    LOCK_DDB_TABLE                       = var.ingest_lock_dynamo_table_name
    PRESERVICA_SECRET_NAME               = var.preservica.secret.read_metadata_name
  }
  vpc_config = {
    subnet_ids         = var.vpc.private_subnets
    security_group_ids = flatten([var.cloudflare_and_vpc_endpoints_security_groups, [var.ddb_security_group_id]]) # Needs: Preservica (via Cloudflare), Secrets Manager and DynamoDB.
  }
  tags = {
    Name        = local.ingest_asset_reconciler_lambda_name
    SfnFunction = "true"
  }
}


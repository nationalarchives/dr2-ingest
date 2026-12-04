locals {
  ingest_upsert_archive_folders_key_name    = "ingest-upsert-archive-folders"
  ingest_upsert_archive_folders_lambda_name = "${local.environment}-dr2-${local.ingest_upsert_archive_folders_key_name}"
}

module "dr2_ingest_upsert_archive_folders_lambda" {
  source          = "git::https://github.com/nationalarchives/da-terraform-modules//lambda"
  function_name   = local.ingest_upsert_archive_folders_lambda_name
  handler         = "uk.gov.nationalarchives.ingestupsertarchivefolders.Lambda::handleRequest"
  timeout_seconds = var.java_lambda.timeout_seconds
  policies = {
    "${local.ingest_upsert_archive_folders_lambda_name}-policy" = templatefile("./templates/iam_policy/ingest_upsert_archive_folders_policy.json.tpl", {
      account_id                 = data.aws_caller_identity.current.account_id
      lambda_name                = local.ingest_upsert_archive_folders_lambda_name
      dynamo_db_file_table_arn   = module.files_table.table_arn
      secrets_manager_secret_arn = var.preservica.secret.read_update_metadata_insert_content_arn
      vpc_id                     = var.vpc.id
    })
  }
  publish_version = true
  snap_start      = true
  s3_bucket       = var.code_deploy_bucket
  s3_key          = "${var.lambda_code_version}/${local.ingest_upsert_archive_folders_key_name}"
  memory_size     = var.java_lambda.memory_size
  runtime         = var.java_lambda.runtime
  architecture    = var.architecture_arm64
  plaintext_env_vars = {
    FILES_DDB_TABLE        = local.files_dynamo_table_name
    PRESERVICA_SECRET_NAME = var.preservica.secret.read_update_metadata_insert_content_name
  }
  vpc_config = {
    subnet_ids         = var.vpc.private_subnets
    security_group_ids = flatten([var.cloudflare_and_vpc_endpoints_security_groups, [var.ddb_security_group_id]]) # Needs: Preservica (via Cloudflare), Secrets Manager and DynamoDB.
  }
  reserved_concurrency = 1
  tags = {
    Name        = local.ingest_upsert_archive_folders_lambda_name
    SfnFunction = "true"
  }
}

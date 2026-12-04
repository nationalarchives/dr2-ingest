locals {
  ingest_folder_opex_creator_key_name    = "ingest-folder-opex-creator"
  ingest_folder_opex_creator_lambda_name = "${local.environment}-dr2-${local.ingest_folder_opex_creator_key_name}"
}

module "dr2_ingest_folder_opex_creator_lambda" {
  source          = "git::https://github.com/nationalarchives/da-terraform-modules//lambda"
  function_name   = local.ingest_folder_opex_creator_lambda_name
  handler         = "uk.gov.nationalarchives.ingestfolderopexcreator.Lambda::handleRequest"
  timeout_seconds = var.java_lambda.timeout_seconds
  policies = {
    "${local.ingest_folder_opex_creator_lambda_name}-policy" = templatefile("./templates/iam_policy/ingest_folder_opex_creator_policy.json.tpl", {
      account_id                  = data.aws_caller_identity.current.account_id
      bucket_name                 = var.preservica.ingest_bucket
      account_id                  = data.aws_caller_identity.current.account_id
      lambda_name                 = local.ingest_folder_opex_creator_lambda_name
      dynamo_db_file_table_arn    = module.files_table.table_arn
      gsi_name                    = local.files_table_batch_parent_global_secondary_index_name
      copy_to_preservica_role_arn = module.copy_tna_to_preservica_role.role_arn
      vpc_id                      = var.vpc.id
    })
  }
  publish_version = true
  snap_start      = true
  s3_bucket       = var.code_deploy_bucket
  s3_key          = "${var.lambda_code_version}/${local.ingest_folder_opex_creator_key_name}"
  memory_size     = var.java_lambda.memory_size
  runtime         = var.java_lambda.runtime
  architecture    = var.architecture_arm64
  plaintext_env_vars = {
    FILES_DDB_TABLE                      = local.files_dynamo_table_name
    FILES_DDB_TABLE_BATCHPARENT_GSI_NAME = local.files_table_batch_parent_global_secondary_index_name
    OUTPUT_BUCKET_NAME                   = var.preservica.ingest_bucket
    S3_ROLE_ARN                          = module.copy_tna_to_preservica_role.role_arn
  }
  vpc_config = {
    subnet_ids         = var.vpc.private_subnets
    security_group_ids = [var.s3_security_group_id, var.ddb_security_group_id, var.https_to_vpc_endpoints_security_group_id] # Needs: S3, DynamoDB and STS (to assume the cross-account S3 role).
  }
  tags = {
    Name        = local.ingest_folder_opex_creator_lambda_name
    SfnFunction = "true"
  }
}

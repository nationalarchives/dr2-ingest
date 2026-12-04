module "dr2_archivists_key" {
  source   = "git::https://github.com/nationalarchives/da-terraform-modules//kms"
  key_name = "${local.environment}-kms-dr2-archivist"
  default_policy_variables = {
    ci_roles = [var.terraform_role_arn],
    user_roles = concat([
      data.aws_ssm_parameter.archivist_role.value,
      var.preingest_module.ad_hoc.importer_lambda.role,
    ], var.e2e_test_roles)
  }
}

module "ingest_adhoc_cache_bucket" {
  source          = "git::https://github.com/nationalarchives/da-terraform-modules//s3"
  bucket_name     = var.adhoc_bucket_name
  kms_key_arn     = module.dr2_archivists_key.kms_key_arn
  lifecycle_rules = var.lifecycle_rules
}
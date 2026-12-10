locals {
  all_repository_filters = [
    "repo:nationalarchives@10154228/dr2-ingest@770892421:environment:${local.environment}",
    "repo:nationalarchives@10154228/dr2-ingest@770892421:ref:refs/heads/main"
  ]
}
module "deploy_lambda_role" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//iam_role"
  assume_role_policy = templatefile("${path.module}/templates/iam_role/github_assume_role.json.tpl", {
    account_id = data.aws_caller_identity.current.account_id,
  repo_filters = jsonencode(local.all_repository_filters) })
  name = "${local.environment_title}DPGithubActionsDeployLambdaRole"
  policy_attachments = {
    deploy_policy = module.deploy_lambda_policy.policy_arn
  }
  tags = {}
}

module "deploy_lambda_policy" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//iam_policy"
  name   = "${local.environment_title}DPGithubActionsDeployLambdaPolicy"
  policy_string = templatefile("${path.module}/templates/iam_policy/deploy_lambda_policy.json.tpl", {
    lambda_arns = jsonencode(flatten(
      [
        flatten([ for lambda in values(module.ingest.step_function_lambdas) : lambda.lambda_arn ]),
        module.dr2_custodial_copy_queue_creator_lambda.lambda_arn,
        local.preingest_tdr_module.aggregator_lambda.arn,
        local.preingest_tdr_module.package_builder_lambda.arn,
        local.preingest_tdr_module.importer_lambda.arn,
        local.preingest_dri_module.aggregator_lambda.arn,
        local.preingest_dri_module.package_builder_lambda.arn,
        local.preingest_dri_module.importer_lambda.arn,
        local.preingest_ad_hoc_module.aggregator_lambda.arn,
        local.preingest_ad_hoc_module.package_builder_lambda.arn,
        local.preingest_ad_hoc_module.importer_lambda.arn,
        local.preingest_cc_restore_module.aggregator_lambda.arn,
        local.preingest_cc_restore_module.package_builder_lambda.arn,
        local.preingest_cc_restore_module.importer_lambda.arn,
        local.preingest_court_doc_module.aggregator_lambda.arn,
        local.preingest_court_doc_module.package_builder_lambda.arn,
        local.preingest_court_doc_module.importer_lambda.arn,
        module.postingest.postingest_state_change_lambda_arn,
        module.postingest.postingest_resender_lambda_arn,
        module.cleanup_handler_lambda.lambda_arn
      ]
    ))
    bucket_name = "mgmt-dp-code-deploy",
    account_id  = data.aws_caller_identity.current.account_id
  })
}

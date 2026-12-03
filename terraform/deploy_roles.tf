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
        module.dr2_ingest_flow_control_lambda.lambda_arn,
        module.ingest_find_existing_asset.lambda_arn,
        module.dr2_ip_lock_checker_lambda.lambda_arn,
        module.dr2_custodial_copy_queue_creator_lambda.lambda_arn,
        module.dr2_entity_event_generator_lambda.lambda_arn,
        module.dr2_ingest_mapper_lambda.lambda_arn,
        module.dr2_ingest_asset_opex_creator_lambda.lambda_arn,
        module.dr2_ingest_failure_notifications_lambda.lambda_arn,
        module.dr2_ingest_folder_opex_creator_lambda.lambda_arn,
        module.dr2_ingest_upsert_archive_folders_lambda.lambda_arn,
        module.dr2_ingest_parent_folder_opex_creator_lambda.lambda_arn,
        module.dr2_ingest_start_workflow_lambda.lambda_arn,
        module.dr2_ingest_asset_reconciler_lambda.lambda_arn,
        module.dr2_ingest_workflow_monitor_lambda.lambda_arn,
        module.dr2_ingest_metric_collector_lambda.*.lambda_arn,
        module.dr2_get_latest_preservica_version_lambda.lambda_arn,
        module.dr2_rotate_preservation_system_password_lambda.lambda_arn,
        module.preingest["tdr"].aggregator_lambda.arn,
        module.preingest["tdr"].package_builder_lambda.arn,
        module.preingest["tdr"].importer_lambda.arn,
        module.preingest["dri"].aggregator_lambda.arn,
        module.preingest["dri"].package_builder_lambda.arn,
        module.preingest["dri"].importer_lambda.arn,
        module.preingest["ad_hoc"].aggregator_lambda.arn,
        module.preingest["ad_hoc"].package_builder_lambda.arn,
        module.preingest["ad_hoc"].importer_lambda.arn,
        module.preingest["cc_restore"].aggregator_lambda.arn,
        module.preingest["cc_restore"].package_builder_lambda.arn,
        module.preingest["cc_restore"].importer_lambda.arn,
        module.preingest["court_document"].aggregator_lambda.arn,
        module.preingest["court_document"].package_builder_lambda.arn,
        module.preingest["court_document"].importer_lambda.arn,
        module.dr2_ingest_validate_generic_ingest_inputs_lambda.lambda_arn,
        module.pause_ingest_lambda.lambda_arn,
        module.pause_preservica_activity_lambda.lambda_arn,
        module.postingest.postingest_state_change_lambda_arn,
        module.postingest.postingest_resender_lambda_arn,
        module.cleanup_handler_lambda.lambda_arn
      ]
    ))
    bucket_name = "mgmt-dp-code-deploy",
    account_id  = data.aws_caller_identity.current.account_id
  })
}

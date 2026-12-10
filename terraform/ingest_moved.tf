moved {
  from = module.dr2_archivists_key
  to   = module.ingest.module.dr2_archivists_key
}

moved {
  from = module.ingest_adhoc_cache_bucket
  to   = module.ingest.module.ingest_adhoc_cache_bucket
}

moved {
  from = module.dr2_dri_migration_key
  to   = module.ingest.module.dr2_dri_migration_key
}

moved {
  from = module.ingest_dri_migration_cache_bucket
  to   = module.ingest.module.ingest_dri_migration_cache_bucket
}

moved {
  from = module.dr2_dri_migration_role
  to   = module.ingest.module.dr2_dri_migration_role
}

moved {
  from = module.dr2_dri_migration_policy
  to   = module.ingest.module.dr2_dri_migration_policy
}

moved {
  from = module.create_ingest_sfn_lambda_alias
  to   = module.ingest.module.create_ingest_sfn_lambda_alias
}

moved {
  from = module.dr2_ingest_step_function
  to   = module.ingest.module.dr2_ingest_step_function
}

moved {
  from = module.dr2_ingest_run_workflow_step_function
  to   = module.ingest.module.dr2_ingest_run_workflow_step_function
}

moved {
  from = module.create_run_workflow_sfn_lambda_alias
  to   = module.ingest.module.create_run_workflow_sfn_lambda_alias
}

moved {
  from = module.ingest_state_bucket
  to   = module.ingest.module.ingest_state_bucket
}

moved {
  from = module.dr2_ingest_step_function_policy
  to   = module.ingest.module.dr2_ingest_step_function_policy
}

moved {
  from = module.dr2_ingest_run_workflow_step_function_policy
  to   = module.ingest.module.dr2_ingest_run_workflow_step_function_policy
}

moved {
  from = module.files_table
  to   = module.ingest.module.files_table
}

moved {
  from = module.ingest_lock_table
  to   = module.ingest.module.ingest_lock_table
}

moved {
  from = module.ingest_queue_table
  to   = module.ingest.module.ingest_queue_table
}

moved {
  from = module.sample_files_bucket
  to   = module.ingest.module.sample_files_bucket
}

moved {
  from = module.ingest_raw_cache_bucket
  to   = module.ingest.module.ingest_raw_cache_bucket
}

moved {
  from = module.dr2_developer_key
  to   = module.ingest.module.dr2_developer_key
}

moved {
  from = module.dr2_kms_key
  to   = module.ingest.module.dr2_kms_key
}

moved {
  from = aws_cloudwatch_dashboard.ingest_dashboard
  to   = module.ingest.aws_cloudwatch_dashboard.ingest_dashboard
}

moved {
  from = aws_ssm_parameter.flow_control_config
  to   = module.ingest.aws_ssm_parameter.flow_control_config
}

moved {
  from = module.failed_ingest_step_function_event_bridge_rule
  to   = module.ingest.module.failed_ingest_step_function_event_bridge_rule
}

moved {
  from = module.dr2_ingest_asset_opex_creator_lambda
  to   = module.ingest.module.dr2_ingest_asset_opex_creator_lambda
}

moved {
  from = module.dr2_ingest_asset_reconciler_lambda
  to   = module.ingest.module.dr2_ingest_asset_reconciler_lambda
}

moved {
  from = module.dr2_ingest_failure_notifications_lambda
  to   = module.ingest.module.dr2_ingest_failure_notifications_lambda
}

moved {
  from = module.ingest_find_existing_asset
  to   = module.ingest.module.ingest_find_existing_asset
}

moved {
  from = module.ingest_find_existing_asset_queue
  to   = module.ingest.module.ingest_find_existing_asset_queue
}

moved {
  from = module.dr2_ingest_flow_control_lambda
  to   = module.ingest.module.dr2_ingest_flow_control_lambda
}

moved {
  from = module.dr2_ingest_folder_opex_creator_lambda
  to   = module.ingest.module.dr2_ingest_folder_opex_creator_lambda
}

moved {
  from = module.dr2_ingest_mapper_lambda
  to   = module.ingest.module.dr2_ingest_mapper_lambda
}

moved {
  from = aws_vpc_endpoint.discovery
  to   = module.ingest.aws_vpc_endpoint.discovery
}

moved {
  from = module.discovery_inbound_https
  to   = module.ingest.module.discovery_inbound_https
}

moved {
  from = module.dr2_ingest_metric_collector_lambda
  to   = module.ingest.module.dr2_ingest_metric_collector_lambda
}

moved {
  from = aws_cloudwatch_event_rule.fire_event_every_minute
  to   = module.ingest.aws_cloudwatch_event_rule.fire_event_every_minute
}

moved {
  from = aws_cloudwatch_event_target.lambda_trigger
  to   = module.ingest.aws_cloudwatch_event_target.lambda_trigger
}

moved {
  from = aws_lambda_permission.allow_eventbridge
  to   = module.ingest.aws_lambda_permission.allow_eventbridge
}

moved {
  from = module.copy_tna_to_preservica_role
  to   = module.ingest.module.copy_tna_to_preservica_role
}

moved {
  from = module.copy_tna_to_preservica_policy
  to   = module.ingest.module.copy_tna_to_preservica_policy
}

moved {
  from = module.dr2_ingest_parent_folder_opex_creator_lambda
  to   = module.ingest.module.dr2_ingest_parent_folder_opex_creator_lambda
}

moved {
  from = module.dr2_ingest_start_workflow_lambda
  to   = module.ingest.module.dr2_ingest_start_workflow_lambda
}

moved {
  from = module.dr2_ingest_upsert_archive_folders_lambda
  to   = module.ingest.module.dr2_ingest_upsert_archive_folders_lambda
}

moved {
  from = module.dr2_ingest_validate_generic_ingest_inputs_lambda
  to   = module.ingest.module.dr2_ingest_validate_generic_ingest_inputs_lambda
}

moved {
  from = module.dr2_ingest_workflow_monitor_lambda
  to   = module.ingest.module.dr2_ingest_workflow_monitor_lambda
}

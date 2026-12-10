output "files_table_arn" {
  value = module.files_table.table_arn
}

output "flow_control_lambda_arn" {
  value = module.dr2_ingest_flow_control_lambda.lambda_arn
}

output "ingest_find_existing_asset_queue_sqs_arn" {
  value = module.ingest_find_existing_asset_queue.sqs_arn
}

output "lock_table_arn" {
  value = module.ingest_lock_table.table_arn
}

output "step_function_arn" {
  value = module.dr2_ingest_step_function.step_function_arn
}

output "step_function_role_arn" {
  value = module.dr2_ingest_step_function.step_function_role_arn
}

output "step_function_lambdas" {
  description = "Map of all Step Function Lambda function objects"
  value       = local.step_function_lambdas
}

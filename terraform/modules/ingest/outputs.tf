output "ingest_sfn_arn" {
  value = local.ingest_sfn_arn
}

output "mapper_lambda_role_arn" {
  value = module.dr2_ingest_mapper_lambda.lambda_role_arn
}

output "step_function_role_arn" {
  value = module.dr2_ingest_step_function.step_function_role_arn
}
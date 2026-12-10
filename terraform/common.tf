locals {
  adhoc_bucket_name                                    = "${local.environment}-dr2-ingest-adhoc-cache"
  az_count                                             = local.environment == "prod" ? 2 : 1
  ingest_raw_cache_bucket_name                         = "${local.environment}-dr2-ingest-raw-cache"
  sample_files_bucket_name                             = "${local.environment}-dr2-sample-files"
  ingest_step_function_name                            = "${local.environment}-dr2-ingest"
  ingest_sfn_arn                                       = "arn:aws:states:${local.aws_region_name}:${data.aws_caller_identity.current.account_id}:stateMachine:${local.ingest_step_function_name}"
  ingest_run_workflow_step_function_name               = "${local.environment}-dr2-ingest-run-workflow"
  additional_user_roles                                = local.environment != "prod" ? [data.aws_ssm_parameter.dev_admin_role.value] : []
  e2e_test_roles                                       = local.environment == "prod" ? [] : [module.dr2_run_e2e_tests_role[0].role_arn]
  files_dynamo_table_name                              = "${local.environment}-dr2-ingest-files"
  ingest_lock_dynamo_table_name                        = "${local.environment}-dr2-ingest-lock"
  files_table_batch_parent_global_secondary_index_name = "BatchParentPathIdx"
  ingest_lock_table_group_id_gsi_name                  = "IngestLockGroupIdx"
  dev_notifications_channel_id                         = local.environment == "prod" ? "C06EDJPF0VB" : "C052LJASZ08"
  general_notifications_channel_id                     = local.environment == "prod" ? "C06E20AR65V" : "C068RLCPZFE"
  java_runtime                                         = "java21"
  architecture_arm64                                   = "arm64"
  java_lambda_memory_size                              = 512
  java_timeout_seconds                                 = 180
  python_runtime                                       = "python3.14"
  reconciler_output_prefix                             = "reconcilerOutput"
  python_lambda_memory_size                            = 128
  python_timeout_seconds                               = 30
  step_function_failure_log_group                      = "step-function-failures"
  terraform_role_arn                                   = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${local.environment_title}TerraformRole"
  dr2_preservica_tenants                               = { "intg" = "tnatest", "staging" = "tnastage", "prod" = "tna" }
  preservica_tenant                                    = local.dr2_preservica_tenants[local.environment]
  preservica_ingest_bucket                             = "com.preservica.${local.preservica_tenant}.bulk1"
  tna_to_preservica_role_arn                           = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:role/${local.environment}-tna-to-preservica-ingest-s3-${local.preservica_tenant}"
  creator                                              = "dr2-terraform-environments"
  sse_encryption                                       = "sse"
  visibility_timeout                                   = 180
  tre_environment_name                                 = local.environment == "intg" ? "int" : local.environment
  find_asset_heartbeat                                 = 1200
  nacl_inbound_from_subnet_https = [for idx, cidr in module.vpc.private_cidr_blocks : {
    rule_no    = 100 * (idx + 2)
    cidr_block = cidr
    action     = "allow"
    from_port  = 443
    to_port    = 443
    egress     = false
  }]
  nacl_outbound_to_subnet_ephemeral = [for idx, cidr in module.vpc.private_cidr_blocks : {
    rule_no    = 100 * (idx + 2)
    cidr_block = cidr
    action     = "allow"
    from_port  = 1024
    to_port    = 65535
    egress     = true
  }]
  aws_region_name             = data.aws_region.current.region
  ingest_run_workflow_sfn_arn = "arn:aws:states:${local.aws_region_name}:${data.aws_caller_identity.current.account_id}:stateMachine:${local.ingest_run_workflow_step_function_name}"
  custodial_copy_queues = [
    module.dr2_custodial_copy_queue,
    module.dr2_custodial_copy_queue_creator_queue,
    module.dr2_custodial_copy_db_builder_queue
  ]
  ingest_queues = flatten([
    module.dr2_external_notifications_queue,
    module.cleanup_trigger_queue,
    local.custodial_copy_queues
  ])


  retry_statement            = jsonencode([{ ErrorEquals = ["States.ALL"], IntervalSeconds = 2, MaxAttempts = 6, BackoffRate = 2, JitterStrategy = "FULL" }])
  messages_visible_threshold = 1000000
  # The list comes from https://www.cloudflare.com/en-gb/ips
  cloudflare_ip_ranges                        = toset(["173.245.48.0/20", "103.21.244.0/22", "103.22.200.0/22", "103.31.4.0/22", "141.101.64.0/18", "108.162.192.0/18", "190.93.240.0/20", "188.114.96.0/20", "197.234.240.0/22", "198.41.128.0/17", "162.158.0.0/15", "104.16.0.0/13", "104.24.0.0/14", "172.64.0.0/13", "131.0.72.0/22"])
  clouflare_and_vpc_endpoints_security_groups = [module.outbound_cloudflare_https_access.security_group_id, module.https_to_vpc_endpoints_security_group.security_group_id]
  tdr_export_bucket                           = "tdr-export-${local.environment}"
  lifecycle_rules = jsondecode(local.environment == "prod" ? "[]" : jsonencode([
    { id = "delete-noncurrent-versions", status = "Enabled", noncurrent_version_expiration = { noncurrent_days = 1 } },
    { id = "expire-current-versions", status = "Enabled", expiration = { days = 29 } },
    { id = "expire-object-delete-marker", status = "Enabled", expiration = { expired_object_delete_marker = true } }
  ]))
  ss_map = {
    adhoc    = "ADHOC"
    courtdoc = "COURTDOC"
    default  = "DEFAULT"
    dri      = "DRI"
    tdr      = "TDR"
  }
  source_systems = values(local.ss_map)

  flow_control_configs = {
    intg = {
      maxConcurrency = 2,
      enabled        = true,
      sourceSystems = [
        {
          systemName       = local.ss_map.default
          reservedChannels = 0
          probability      = 100
        }
      ]
    }
    prod = {
      maxConcurrency = 4,
      enabled        = true,
      sourceSystems = [
        {
          systemName       = local.ss_map.dri
          reservedChannels = 0
          probability      = 1
        },
        {
          systemName       = local.ss_map.default
          reservedChannels = 1
          probability      = 99
        }
      ]
    }
    staging = {
      maxConcurrency = 2,
      enabled        = true,
      sourceSystems = [
        {
          systemName       = local.ss_map.default
          reservedChannels = 0
          probability      = 100
        }
      ]
    }
  }
  selected_flow_control_config = local.flow_control_configs[local.environment]
  preingest_ad_hoc_module      = module.preingest["ad_hoc"]
  preingest_cc_restore_module  = module.preingest["cc_restore"]
  preingest_court_doc_module   = module.preingest["court_document"]
  preingest_dri_module         = module.preingest["dri"]
  preingest_pa_module          = module.preingest["pa"]
  preingest_tdr_module         = module.preingest["tdr"]
}

data "aws_iam_role" "org_wiz_access_role" {
  name = "org-wiz-access-role"
}

resource "random_password" "preservica_password" {
  length = 20
}

resource "random_string" "preservica_user" {
  length  = 10
  special = false
}

resource "aws_secretsmanager_secret" "preservica_secret" {
  name = "${local.environment}-preservica-api-login-details-${random_string.preservica_user.result}"
}

resource "aws_secretsmanager_secret" "preservica_read_metadata_read_content" {
  name = "${local.environment}-preservica-api-read-metadata-read-content"
}

resource "aws_secretsmanager_secret" "preservica_read_metadata" {
  name = "${local.environment}-preservica-api-read-metadata"
}

resource "aws_secretsmanager_secret" "preservica_read_update_metadata_insert_content" {
  name = "${local.environment}-preservica-api-read-update-metadata-insert-content"
}

resource "aws_secretsmanager_secret_rotation" "secret_rotation" {
  for_each = toset([
    aws_secretsmanager_secret.preservica_secret.id,
    aws_secretsmanager_secret.preservica_read_metadata_read_content.id,
    aws_secretsmanager_secret.preservica_read_metadata.id,
    aws_secretsmanager_secret.preservica_read_update_metadata_insert_content.id
  ])
  rotation_lambda_arn = module.dr2_rotate_preservation_system_password_lambda.lambda_arn
  secret_id           = each.key
  rotation_rules {
    schedule_expression = "rate(4 hours)"
  }
}

resource "aws_secretsmanager_secret" "demo_preservica_secret" {
  name = "${local.environment}-demo-preservica-api-login-details-${random_string.preservica_user.result}"
}

data "aws_ssm_parameter" "slack_webhook_url" {
  name = "/${local.environment}/slack/cloudwatch-alarm-webhook"
}

data "aws_region" "current" {}

module "vpc" {
  source                         = "git::https://github.com/nationalarchives/da-terraform-modules//vpc"
  vpc_name                       = "${local.environment}-vpc"
  az_count                       = local.az_count
  elastic_ip_allocation_ids      = data.aws_eip.eip.*.id
  use_nat_gateway                = var.disable_networking == false
  create_s3_gateway_endpoint     = var.disable_networking == false
  create_dynamo_gateway_endpoint = var.disable_networking == false
  environment                    = local.environment
  private_nacl_rules = concat([
    { rule_no = 100, cidr_block = "0.0.0.0/0", action = "allow", from_port = 443, to_port = 443, egress = true },
    { rule_no = 100, cidr_block = "0.0.0.0/0", action = "allow", from_port = 1024, to_port = 65535, egress = false },
  ], local.nacl_inbound_from_subnet_https, local.nacl_outbound_to_subnet_ephemeral)
  public_nacl_rules = concat([
    { rule_no = 100, cidr_block = "0.0.0.0/0", action = "allow", from_port = 1024, to_port = 65535, egress = false },
    { rule_no = 100, cidr_block = "0.0.0.0/0", action = "allow", from_port = 443, to_port = 443, egress = true },
    { rule_no = 200, cidr_block = "0.0.0.0/0", action = "allow", from_port = 1024, to_port = 65535, egress = true },
  ], local.nacl_inbound_from_subnet_https)
  s3_gateway_endpoint_policy = templatefile("${path.module}/templates/vpc/s3_endpoint_policy.json.tpl", {
    account_id               = data.aws_caller_identity.current.account_id,
    preservica_ingest_bucket = local.preservica_ingest_bucket
    tdr_export_bucket        = local.tdr_export_bucket
    tre_export_bucket_arn    = module.tre_config.terraform_config[local.tre_environment_name]["s3_common_bucket_arn"]
    object_store_bucket_name = local.object_store_bucket_name
    pa_transfer_bucket_name  = local.pa_source_bucket
  })
  dynamo_gateway_endpoint_policy = templatefile("${path.module}/templates/vpc/dynamo_endpoint_policy.json.tpl", {
    account_id = data.aws_caller_identity.current.account_id
  })

  interface_endpoints = var.disable_networking ? {} : {
    events = {
      name = "com.amazonaws.${local.aws_region_name}.events",
      policy = templatefile("${path.module}/templates/vpc/default_endpoint_policy.json.tpl", {
        service_name = "events"
        org_id       = data.aws_organizations_organization.org.id
      })
      security_group_ids = [module.interface_endpoints_security_group.security_group_id]
      enable_private_dns = true
    },
    secretsmanager = {
      name = "com.amazonaws.${local.aws_region_name}.secretsmanager",
      policy = templatefile("${path.module}/templates/vpc/default_endpoint_policy.json.tpl", {
        service_name = "secretsmanager"
        org_id       = data.aws_organizations_organization.org.id
      })
      security_group_ids = [module.interface_endpoints_security_group.security_group_id]
      enable_private_dns = true
    },
    sns = {
      name = "com.amazonaws.${local.aws_region_name}.sns",
      policy = templatefile("${path.module}/templates/vpc/default_endpoint_policy.json.tpl", {
        service_name = "sns"
        org_id       = data.aws_organizations_organization.org.id
      })
      security_group_ids = [module.interface_endpoints_security_group.security_group_id]
      enable_private_dns = true
    },
    sqs = {
      name = "com.amazonaws.${local.aws_region_name}.sqs",
      policy = templatefile("${path.module}/templates/vpc/default_endpoint_policy.json.tpl", {
        service_name = "sqs"
        org_id       = data.aws_organizations_organization.org.id
      })
      security_group_ids = [module.interface_endpoints_security_group.security_group_id]
      enable_private_dns = true
    },
    stepfunctions = {
      name = "com.amazonaws.${local.aws_region_name}.states",
      policy = templatefile("${path.module}/templates/vpc/default_endpoint_policy.json.tpl", {
        service_name = "states"
        org_id       = data.aws_organizations_organization.org.id
      })
      security_group_ids = [module.interface_endpoints_security_group.security_group_id]
      enable_private_dns = true
    },
    sts = {
      name = "com.amazonaws.${local.aws_region_name}.sts",
      policy = templatefile("${path.module}/templates/vpc/default_endpoint_policy.json.tpl", {
        service_name = "sts"
        org_id       = data.aws_organizations_organization.org.id
      })
      security_group_ids = [module.interface_endpoints_security_group.security_group_id]
      enable_private_dns = true
    }
  }
}

data "aws_eip" "eip" {
  count = local.az_count
  filter {
    name   = "tag:Name"
    values = ["${local.environment}-eip-${count.index}"]
  }
}

data "aws_ec2_managed_prefix_list" "s3_prefix_list" {
  name = "com.amazonaws.eu-west-2.s3"
}

data "aws_ec2_managed_prefix_list" "dynamo_db_prefix_list" {
  name = "com.amazonaws.eu-west-2.dynamodb"
}

module "outbound_https_to_any_ip_sg" {
  source      = "git::https://github.com/nationalarchives/da-terraform-modules//security_group"
  common_tags = {}
  description = "A  security group to allow outbound HTTPS only to any IP"
  name        = "${local.environment}-outbound-https"
  vpc_id      = module.vpc.vpc.id
  rules = {
    egress = [
      {
        port        = 443
        description = "Outbound https any IP"
        cidr_ip_v4  = "0.0.0.0/0"
        protocol    = "tcp"
      }
    ]
  }
}

module "outbound_https_access_for_s3" {
  source      = "git::https://github.com/nationalarchives/da-terraform-modules//security_group"
  common_tags = {}
  description = "A  security group to allow outbound HTTPS only to S3"
  name        = "${local.environment}-outbound-https-to-s3"
  vpc_id      = module.vpc.vpc.id
  rules = {
    egress = [
      {
        port           = 443
        description    = "Outbound https for S3 access"
        prefix_list_id = data.aws_ec2_managed_prefix_list.s3_prefix_list.id
        protocol       = "tcp"
      }
    ]
  }
}

module "outbound_https_access_for_dynamo_db" {
  source      = "git::https://github.com/nationalarchives/da-terraform-modules//security_group"
  common_tags = {}
  description = "A  security group to allow outbound HTTPS only to DynamoDB"
  name        = "${local.environment}-outbound-https-to-dynamodb"
  vpc_id      = module.vpc.vpc.id
  rules = {
    egress = [
      {
        port           = 443
        description    = "Outbound https for DynamoDB access"
        prefix_list_id = data.aws_ec2_managed_prefix_list.dynamo_db_prefix_list.id
        protocol       = "tcp"
      }
    ]
  }
}

module "outbound_https_to_discovery" {
  source      = "git::https://github.com/nationalarchives/da-terraform-modules//security_group"
  common_tags = {}
  description = "A security group to allow outbound access to discovery"
  name        = "${local.environment}-outbound-https-to-discovery"
  rules = {
    egress = [
      {
        port              = 443
        description       = "Outbound https to discovery VPC endpoint"
        security_group_id = module.outbound_https_to_discovery.security_group_id
        protocol          = "tcp"
      },
    ]
  }
  vpc_id = module.vpc.vpc.id
}

resource "aws_ec2_managed_prefix_list" "cloudflare_prefix_list" {
  address_family = "IPv4"
  max_entries    = length(local.cloudflare_ip_ranges) + 5
  name           = "${local.environment}-cloudflare-ranges"
  dynamic "entry" {
    for_each = local.cloudflare_ip_ranges
    content {
      cidr = entry.value
    }
  }
}

module "outbound_cloudflare_https_access" {
  source      = "git::https://github.com/nationalarchives/da-terraform-modules//security_group"
  common_tags = {}
  description = "A security group to allow outbound access to Cloudflare IPs only"
  name        = "${local.environment}-outbound-https-to-cloudflare"
  vpc_id      = module.vpc.vpc.id
  rules = {
    egress = [{
      port           = 443
      description    = "Outbound https Cloudflare access",
      prefix_list_id = aws_ec2_managed_prefix_list.cloudflare_prefix_list.id
      protocol       = "tcp"
    }]
  }
}

data "aws_ssm_parameter" "dev_admin_role" {
  name = "/${local.environment}/developer_role"
}

data "aws_ssm_parameter" "archivist_role" {
  name = "/${local.environment}/archivist_role"
}

data "aws_ssm_parameter" "slack_token" {
  name            = "/mgmt/slack/token"
  with_decryption = true
}

module "eventbridge_alarm_notifications_destination" {
  source                     = "git::https://github.com/nationalarchives/da-terraform-modules//eventbridge_api_destination"
  authorisation_header_value = "Bearer ${data.aws_ssm_parameter.slack_token.value}"
  name                       = "${local.environment}-dr2-eventbridge-slack-destination"
}

module "cloudwatch_event_alarm_event_bridge_rule_alarm_only_for_ingest_queues" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//eventbridge_api_destination_rule"
  event_pattern = templatefile("${path.module}/templates/eventbridge/cloudwatch_alarm_event_pattern.json.tpl", {
    cloudwatch_alarms = jsonencode(
      flatten([
        [for queue in local.ingest_queues : queue.event_alarms],
        module.postingest.postingest_queue_oldest_message_alarm_arns,
        [awscc_cloudwatch_log_alarm.entity_event.arn]
      ])
    ),
    state_value = "ALARM"
  })
  name                = "${local.environment}-dr2-eventbridge-ingest-queue-alarm-only"
  api_destination_arn = module.eventbridge_alarm_notifications_destination.api_destination_arn
  api_destination_input_transformer = {
    input_paths = {
      "alarmName"    = "$.detail.alarmName",
      "currentValue" = "$.detail.state.value"
    }
    input_template = templatefile("${path.module}/templates/eventbridge/slack_message_input_template.json.tpl", {
      channel_id   = local.general_notifications_channel_id
      slackMessage = ":warning: Cloudwatch alarm <alarmName> has entered state <currentValue>"
    })
  }
}

module "cloudwatch_alarm_event_bridge_rule_for_unprocessed_messages" {
  for_each = toset(["OK", "ALARM"])
  source   = "git::https://github.com/nationalarchives/da-terraform-modules//eventbridge_api_destination_rule"
  event_pattern = templatefile("${path.module}/templates/eventbridge/cloudwatch_alarm_event_pattern.json.tpl", {
    cloudwatch_alarms = jsonencode(flatten([for queue in flatten([local.custodial_copy_queues, values(module.postingest.postingest_queues)]) : queue.unprocessed_message_alarm]))
    state_value       = each.value
  })
  name                = "${local.environment}-dr2-eventbridge-unprocessed-messages-${lower(each.value)}"
  api_destination_arn = module.eventbridge_alarm_notifications_destination.api_destination_arn
  api_destination_input_transformer = {
    input_paths = {
      "alarmName"    = "$.detail.alarmName",
      "currentValue" = "$.detail.state.value"
    }
    input_template = templatefile("${path.module}/templates/eventbridge/slack_message_input_template.json.tpl", {
      channel_id   = local.general_notifications_channel_id
      slackMessage = ":${each.value == "OK" ? "green-tick" : "alert-noflash-slow"}: Cloudwatch alarm <alarmName> has entered state <currentValue>"
    })
  }
}

module "cloudwatch_alarm_event_bridge_rule_for_ingest_queues" {
  for_each = toset(["OK", "ALARM"])
  source   = "git::https://github.com/nationalarchives/da-terraform-modules//eventbridge_api_destination_rule"
  event_pattern = templatefile("${path.module}/templates/eventbridge/cloudwatch_alarm_event_pattern.json.tpl", {
    cloudwatch_alarms = jsonencode(flatten([for queue in local.ingest_queues : queue.alarms]))
    state_value       = each.value
  })
  name                = "${local.environment}-dr2-eventbridge-ingest-queue-${lower(each.value)}"
  api_destination_arn = module.eventbridge_alarm_notifications_destination.api_destination_arn
  api_destination_input_transformer = {
    input_paths = {
      "alarmName"    = "$.detail.alarmName",
      "currentValue" = "$.detail.state.value"
    }
    input_template = templatefile("${path.module}/templates/eventbridge/slack_message_input_template.json.tpl", {
      channel_id   = local.general_notifications_channel_id
      slackMessage = ":${each.value == "OK" ? "green-tick" : "alert-noflash-slow"}: Cloudwatch alarm <alarmName> has entered state <currentValue>"
    })
  }
}

module "guard_duty_findings_eventbridge_rule" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//eventbridge_api_destination_rule"
  event_pattern = templatefile("${path.module}/templates/eventbridge/source_detail_type_event_pattern.json.tpl", {
    source = "aws.guardduty", detail_type = "GuardDuty Finding"
  })
  name                = "${local.environment}-dr2-guard-duty-notify"
  api_destination_arn = module.eventbridge_alarm_notifications_destination.api_destination_arn
  api_destination_input_transformer = {
    input_paths = {
      "account" : "$.account",
      "id" : "$.detail.id",
      "region" : "$.region",
      "title" : "$.detail.title"
    }
    input_template = templatefile("${path.module}/templates/eventbridge/guard_duty_slack_message.json.tpl", {
      channel_id = local.general_notifications_channel_id
    })
  }
}

module "secret_rotation_eventbridge_rule" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//eventbridge_api_destination_rule"
  event_pattern = templatefile("${path.module}/templates/eventbridge/secrets_manager_rotation.json.tpl", {
    rotation_event = "RotationFailed"
  })
  name                = "${local.environment}-dr2-failed-secrets-manager-rotation"
  api_destination_arn = module.eventbridge_alarm_notifications_destination.api_destination_arn
  api_destination_input_transformer = {
    input_paths = {
      "secretId" : "$.detail.additionalEventData.SecretId"
    }
    input_template = templatefile("${path.module}/templates/eventbridge/slack_message_input_template.json.tpl", {
      channel_id   = local.general_notifications_channel_id
      slackMessage = ":alert-noflash-slow: Secret rotation for secret `<secretId>` has failed"
    })
  }
}

module "dev_slack_message_eventbridge_rule" {
  source              = "git::https://github.com/nationalarchives/da-terraform-modules//eventbridge_api_destination_rule"
  api_destination_arn = module.eventbridge_alarm_notifications_destination.api_destination_arn
  event_pattern       = templatefile("${path.module}/templates/eventbridge/custom_detail_type_event_pattern.json.tpl", { detail_type = "DR2DevMessage" })
  name                = "${local.environment}-dr2-eventbridge-dev-slack-message"
  api_destination_input_transformer = {
    input_paths = {
      "slackMessage" = "$.detail.slackMessage"
    }
    input_template = templatefile("${path.module}/templates/eventbridge/slack_message_input_template.json.tpl", {
      channel_id   = local.dev_notifications_channel_id
      slackMessage = "<slackMessage>"
    })
  }
}

module "general_slack_message_eventbridge_rule" {
  source              = "git::https://github.com/nationalarchives/da-terraform-modules//eventbridge_api_destination_rule"
  api_destination_arn = module.eventbridge_alarm_notifications_destination.api_destination_arn
  event_pattern       = templatefile("${path.module}/templates/eventbridge/custom_detail_type_event_pattern.json.tpl", { detail_type = "DR2Message" })
  name                = "${local.environment}-dr2-eventbridge-general-slack-message"
  api_destination_input_transformer = {
    input_paths = {
      "slackMessage" = "$.detail.slackMessage"
    }
    input_template = templatefile("${path.module}/templates/eventbridge/slack_message_input_template.json.tpl", {
      channel_id   = local.general_notifications_channel_id
      slackMessage = "<slackMessage>"
    })
  }
}

resource "aws_cloudwatch_log_resource_policy" "eventbridge_resource_policy" {
  policy_document = templatefile("${path.module}/templates/logs/logs_resource_policy.json.tpl", { account_id = data.aws_caller_identity.current.account_id })
  policy_name     = "${local.environment}-dr2-trust-events-to-store-log-events"
}

module "interface_endpoints_security_group" {
  source      = "git::https://github.com/nationalarchives/da-terraform-modules//security_group"
  common_tags = {}
  description = "A security group for interface type vpc endpoints"
  name        = "${local.environment}-vpc-endpoints"
  vpc_id      = module.vpc.vpc.id
  rules = {
    ingress = [
      {
        port              = 443,
        description       = "Allow inbound https traffic to services from internal components",
        security_group_id = module.https_to_vpc_endpoints_security_group.security_group_id
      }
    ]
  }
}

module "https_to_vpc_endpoints_security_group" {
  source      = "git::https://github.com/nationalarchives/da-terraform-modules//security_group"
  common_tags = {}
  description = "A security group for outbound https to vpc endpoints"
  name        = "${local.environment}-outbound-https-to-vpc-endpoints"
  vpc_id      = module.vpc.vpc.id
  rules = {
    egress = [
      {
        port              = 443,
        description       = "Allow outbound https traffic to services through interface endpoints",
        security_group_id = module.interface_endpoints_security_group.security_group_id
      }
    ]
  }
}

module "archivist_sso_policy" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//iam_policy"
  name   = "AWSSSO_DAArchivist"
  policy_string = templatefile("${path.module}/templates/iam_policy/archivist_sso_policy.json.tpl", {
    account_id  = data.aws_caller_identity.current.account_id
    environment = local.environment
  })
}

module "archivist_pa_sso_policy" {
  source = "git::https://github.com/nationalarchives/da-terraform-modules//iam_policy"
  name   = "AWSSSO_DAPAArchivist"
  policy_string = templatefile("${path.module}/templates/iam_policy/archivist_pa_sso_policy.json.tpl", {
    pa_bucket_name    = local.pa_source_bucket
    pa_importer_queue = local.preingest_pa_module.importer_sqs.sqs_arn
  })
}


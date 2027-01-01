provider "aws" {
  region = var.aws_region
}

# IAM-роль для основной Lambda-функции бота
resource "aws_iam_role" "lambda_role" {
  name = "lambda_execution_role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
      },
    ]
  })
}

# Permissions Policy для основной Lambda (строго least privilege, БЕЗ доступа к /telethon/*!)
resource "aws_iam_role_policy" "lambda_policy" {
  name = "lambda_execution_policy"
  role = aws_iam_role.lambda_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowReadTelegramQueue"
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:GetQueueAttributes",
        ]
        Resource = [
          aws_sqs_queue.local_cloud_bot_queue.arn,
        ]
      },
      {
        Sid    = "AllowSendQueues"
        Effect = "Allow"
        Action = ["sqs:SendMessage"]
        Resource = [
          aws_sqs_queue.local_cloud_bot_queue.arn,
          aws_sqs_queue.ecs_jobs_queue.arn,
          aws_sqs_queue.telethon_queue.arn,
        ]
      },
      {
        Sid    = "AllowParameterStoreAccess"
        Effect = "Allow"
        Action = ["ssm:GetParameter"]
        Resource = [
          aws_ssm_parameter.telegram_bot_token.arn,
          aws_ssm_parameter.openrouter_api_key.arn,
          "arn:aws:ssm:${var.aws_region}:*:parameter/local-cloud-bot/google/*",
          "arn:aws:ssm:${var.aws_region}:*:parameter/local-cloud-bot/mcp/*",
        ]
      },
      {
        Sid    = "AllowDynamoDBAccess"
        Effect = "Allow"
        Action = [
          "dynamodb:PutItem",
          "dynamodb:GetItem",
          "dynamodb:UpdateItem",
          "dynamodb:DeleteItem",
          "dynamodb:Query",
        ]
        Resource = [
          aws_dynamodb_table.bot_memory.arn,
          "${aws_dynamodb_table.bot_memory.arn}/index/*",
        ]
      },
      {
        Sid    = "AllowManageEventBridgeSchedules"
        Effect = "Allow"
        Action = [
          "scheduler:CreateSchedule",
          "scheduler:UpdateSchedule",
          "scheduler:DeleteSchedule",
          "scheduler:GetSchedule",
          "scheduler:GetScheduleGroup",
        ]
        Resource = [
          "arn:aws:scheduler:${var.aws_region}:*:schedule/${aws_scheduler_schedule_group.bot_schedules.name}/*",
          aws_scheduler_schedule_group.bot_schedules.arn,
        ]
      },
      {
        Sid      = "AllowListEventBridgeSchedules"
        Effect   = "Allow"
        Action   = ["scheduler:ListSchedules"]
        Resource = ["*"]
      },
      {
        Sid      = "AllowPassSchedulerRole"
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = [aws_iam_role.eventbridge_scheduler_role.arn]
        Condition = {
          StringEquals = {
            "iam:PassedToService" = "scheduler.amazonaws.com"
          }
        }
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_logs" {
  role       = aws_iam_role.lambda_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

# Основная Lambda-функция бота и агентского харнесса
resource "aws_lambda_function" "local_cloud_bot" {
  filename         = "${path.module}/lambda_function.zip"
  source_code_hash = filebase64sha256("${path.module}/lambda_function.zip")
  function_name    = "local-cloud-bot"
  role             = aws_iam_role.lambda_role.arn
  handler          = "lambda_function.lambda_handler"
  runtime          = "python3.13"
  timeout          = 180
  memory_size      = 512 # комфортный запас для мультимодальной обработки фото/видео (до 15 MB)

  environment {
    variables = {
      BOT_NAME                 = var.bot_name
      BOT_PERSONA_PROMPT       = var.bot_persona_prompt
      ADMIN_TELEGRAM_ID        = var.admin_telegram_id
      MAX_AGENT_STEPS          = "40"
      CONTEXT_COMPACT_TOKENS   = "128000"
      DEFAULT_TIMEZONE         = "Europe/Kyiv"
      TELEGRAM_TOKEN_PARAM     = aws_ssm_parameter.telegram_bot_token.name
      OPENROUTER_API_KEY_PARAM = aws_ssm_parameter.openrouter_api_key.name
      OPENROUTER_MODEL         = "mistralai/mistral-5-flash"
      OPENROUTER_COMPACT_MODEL = "mistralai/mistral-5-nano"
      DYNAMODB_TABLE           = aws_dynamodb_table.bot_memory.name
      BOT_QUEUE_URL            = aws_sqs_queue.local_cloud_bot_queue.url
      BOT_QUEUE_ARN            = aws_sqs_queue.local_cloud_bot_queue.arn
      ECS_JOBS_QUEUE_URL       = aws_sqs_queue.ecs_jobs_queue.url
      TELETHON_QUEUE_URL       = aws_sqs_queue.telethon_queue.url
      TELETHON_QUEUE_ARN       = aws_sqs_queue.telethon_queue.arn
      SCHEDULER_GROUP_NAME     = aws_scheduler_schedule_group.bot_schedules.name
      SCHEDULER_ROLE_ARN       = aws_iam_role.eventbridge_scheduler_role.arn
      PUBLIC_BASE_URL          = aws_apigatewayv2_api.bot_api.api_endpoint
      ECS_LOG_GROUP            = aws_cloudwatch_log_group.agent_logs.name
    }
  }

  depends_on = [
    aws_iam_role_policy_attachment.lambda_logs,
    aws_iam_role_policy.lambda_policy,
  ]
}

resource "aws_lambda_event_source_mapping" "sqs_trigger" {
  event_source_arn = aws_sqs_queue.local_cloud_bot_queue.arn
  function_name    = aws_lambda_function.local_cloud_bot.arn
  batch_size       = 1
  enabled          = true
  depends_on       = [aws_iam_role_policy.lambda_policy]
}

resource "aws_cloudwatch_log_group" "lambda_logs" {
  name              = "/aws/lambda/${aws_lambda_function.local_cloud_bot.function_name}"
  retention_in_days = 7
}

# =============================================================================
# LAMBDA #0 — WEBHOOK ROUTER (Вариант A: проверка секрета + MessageGroupId=user-<uid>)
# Заменяет старый Authorizer и прямой API GW -> SQS, обеспечивая multi-user параллелизм.
# =============================================================================
resource "aws_iam_role" "webhook_router_role" {
  name = "local-cloud-bot-webhook-router-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "webhook_router_logs" {
  role       = aws_iam_role.webhook_router_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "webhook_router_policy" {
  name = "local-cloud-bot-webhook-router-policy"
  role = aws_iam_role.webhook_router_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "AllowReadWebhookSecret"
        Effect   = "Allow"
        Action   = ["ssm:GetParameter"]
        Resource = [aws_ssm_parameter.tg_webhook_secret.arn]
      },
      {
        Sid      = "AllowSendBotQueue"
        Effect   = "Allow"
        Action   = ["sqs:SendMessage"]
        Resource = [aws_sqs_queue.local_cloud_bot_queue.arn]
      },
    ]
  })
}

resource "aws_cloudwatch_log_group" "webhook_router_logs" {
  name              = "/aws/lambda/local-cloud-bot-webhook-router"
  retention_in_days = 7
}

resource "aws_lambda_function" "webhook_router" {
  filename         = "${path.module}/lambda_function.zip"
  source_code_hash = filebase64sha256("${path.module}/lambda_function.zip")
  function_name    = "local-cloud-bot-webhook-router"
  role             = aws_iam_role.webhook_router_role.arn
  handler          = "lambda_function.webhook_router_handler"
  runtime          = "python3.13"
  timeout          = 5
  memory_size      = 128

  environment {
    variables = {
      TG_WEBHOOK_SECRET_PARAM = aws_ssm_parameter.tg_webhook_secret.name
      BOT_QUEUE_URL           = aws_sqs_queue.local_cloud_bot_queue.url
    }
  }

  depends_on = [
    aws_iam_role_policy_attachment.webhook_router_logs,
    aws_iam_role_policy.webhook_router_policy,
    aws_cloudwatch_log_group.webhook_router_logs,
  ]
}

# =============================================================================
# LAMBDA #3 — ECS DISPATCHER (читает SQS #2 и поднимает Fargate-контейнер)
# =============================================================================
resource "aws_iam_role" "ecs_dispatcher_role" {
  name = "local-cloud-bot-ecs-dispatcher-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "lambda.amazonaws.com"
        }
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_dispatcher_logs" {
  role       = aws_iam_role.ecs_dispatcher_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "ecs_dispatcher_policy" {
  name = "local-cloud-bot-ecs-dispatcher-policy"
  role = aws_iam_role.ecs_dispatcher_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowReadEcsJobsQueue"
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:GetQueueAttributes",
        ]
        Resource = [aws_sqs_queue.ecs_jobs_queue.arn]
      },
      {
        Sid    = "AllowRunEcsTask"
        Effect = "Allow"
        Action = ["ecs:RunTask"]
        Resource = [
          "${aws_ecs_task_definition.agent_task.arn_without_revision}:*",
        ]
        Condition = {
          ArnEquals = {
            "ecs:cluster" = aws_ecs_cluster.agent_cluster.arn
          }
        }
      },
      {
        Sid    = "AllowPassEcsTaskRoles"
        Effect = "Allow"
        Action = ["iam:PassRole"]
        Resource = [
          aws_iam_role.ecs_execution_role.arn,
          aws_iam_role.ecs_DynamoDB_role.arn,
        ]
        Condition = {
          StringEquals = {
            "iam:PassedToService" = "ecs-tasks.amazonaws.com"
          }
        }
      },
      {
        Sid      = "AllowUpdateJobStatus"
        Effect   = "Allow"
        Action   = ["dynamodb:UpdateItem"]
        Resource = [aws_dynamodb_table.bot_memory.arn]
      },
    ]
  })
}

resource "aws_cloudwatch_log_group" "ecs_dispatcher_logs" {
  name              = "/aws/lambda/local-cloud-bot-ecs-dispatcher"
  retention_in_days = 7
}

resource "aws_lambda_function" "ecs_dispatcher" {
  filename         = "${path.module}/lambda_function.zip"
  source_code_hash = filebase64sha256("${path.module}/lambda_function.zip")
  function_name    = "local-cloud-bot-ecs-dispatcher"
  role             = aws_iam_role.ecs_dispatcher_role.arn
  handler          = "lambda_function.ecs_dispatcher_handler"
  runtime          = "python3.13"
  timeout          = 30

  environment {
    variables = {
      DYNAMODB_TABLE     = aws_dynamodb_table.bot_memory.name
      ECS_CLUSTER        = aws_ecs_cluster.agent_cluster.name
      ECS_TASK_DEF       = aws_ecs_task_definition.agent_task.arn
      ECS_SUBNET_ID      = aws_subnet.agent_subnet.id
      ECS_SG_ID          = aws_security_group.agent_sg.id
      ECS_CONTAINER_NAME = "local-cloud-bot-container"
    }
  }

  depends_on = [
    aws_iam_role_policy_attachment.ecs_dispatcher_logs,
    aws_iam_role_policy.ecs_dispatcher_policy,
    aws_cloudwatch_log_group.ecs_dispatcher_logs,
  ]
}

resource "aws_lambda_event_source_mapping" "ecs_jobs_trigger" {
  event_source_arn = aws_sqs_queue.ecs_jobs_queue.arn
  function_name    = aws_lambda_function.ecs_dispatcher.arn
  batch_size       = 1
  enabled          = true

  scaling_config {
    maximum_concurrency = 2
  }

  depends_on = [aws_iam_role_policy.ecs_dispatcher_policy]
}

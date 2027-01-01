# =============================================================================
# telethon.tf — Изолированный Single-Actor Telethon Worker (Lambda #4 + Layer)
# Единственная роль в аккаунте с доступом к /local-cloud-bot/telethon/* в SSM!
# =============================================================================
resource "aws_lambda_layer_version" "telethon_layer" {
  filename                 = "${path.module}/telethon_layer.zip"
  source_code_hash         = filebase64sha256("${path.module}/telethon_layer.zip")
  layer_name               = "local-cloud-bot-telethon-deps"
  compatible_runtimes      = ["python3.13"]
  compatible_architectures = ["x86_64"]
  description              = "Telethon + cryptg (Linux x86_64, Python 3.13)"
}

resource "aws_iam_role" "telethon_worker_role" {
  name = "local-cloud-bot-telethon-role"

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

resource "aws_iam_role_policy_attachment" "telethon_worker_logs" {
  role       = aws_iam_role.telethon_worker_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole"
}

resource "aws_iam_role_policy" "telethon_worker_policy" {
  name = "local-cloud-bot-telethon-policy"
  role = aws_iam_role.telethon_worker_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowReadTelethonQueue"
        Effect = "Allow"
        Action = [
          "sqs:ReceiveMessage",
          "sqs:DeleteMessage",
          "sqs:GetQueueAttributes",
        ]
        Resource = [aws_sqs_queue.telethon_queue.arn]
      },
      {
        Sid      = "AllowTriggerDigestQueue"
        Effect   = "Allow"
        Action   = ["sqs:SendMessage"]
        Resource = [
          aws_sqs_queue.local_cloud_bot_queue.arn,
          aws_sqs_queue.telethon_queue.arn,
        ]
      },
      {
        Sid    = "AllowTelethonDynamoDB"
        Effect = "Allow"
        Action = [
          "dynamodb:PutItem",
          "dynamodb:BatchWriteItem",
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
        Sid    = "AllowTelethonAndAuthPortalSSM"
        Effect = "Allow"
        Action = ["ssm:GetParameter", "ssm:PutParameter"]
        Resource = [
          "arn:aws:ssm:${var.aws_region}:*:parameter/local-cloud-bot/telethon/*",
          "arn:aws:ssm:${var.aws_region}:*:parameter/local-cloud-bot/google/*",
        ]
      },
      {
        Sid    = "AllowReadBotAndOpenRouterSecrets"
        Effect = "Allow"
        Action = ["ssm:GetParameter"]
        Resource = [
          aws_ssm_parameter.openrouter_api_key.arn,
          aws_ssm_parameter.telegram_bot_token.arn,
        ]
      },
    ]
  })
}

resource "aws_cloudwatch_log_group" "telethon_logs" {
  name              = "/aws/lambda/local-cloud-bot-telethon"
  retention_in_days = 14
}

resource "aws_lambda_function" "telethon_worker" {
  filename         = "${path.module}/lambda_function.zip"
  source_code_hash = filebase64sha256("${path.module}/lambda_function.zip")
  function_name    = "local-cloud-bot-telethon"
  role             = aws_iam_role.telethon_worker_role.arn
  handler          = "telethon_worker.telethon_handler"
  runtime          = "python3.13"
  timeout          = 120
  memory_size      = 512
  layers           = [aws_lambda_layer_version.telethon_layer.arn]

  environment {
    variables = {
      DYNAMODB_TABLE           = aws_dynamodb_table.bot_memory.name
      TELEGRAM_TOKEN_PARAM     = aws_ssm_parameter.telegram_bot_token.name
      OPENROUTER_API_KEY_PARAM = aws_ssm_parameter.openrouter_api_key.name
      OPENROUTER_COMPACT_MODEL = "mistralai/mistral-5-nano"
      TELETHON_SESSION_PREFIX  = "/local-cloud-bot/telethon/user-"
      BOT_QUEUE_URL            = aws_sqs_queue.local_cloud_bot_queue.url
      TELETHON_QUEUE_URL       = aws_sqs_queue.telethon_queue.url
      PUBLIC_BASE_URL          = aws_apigatewayv2_api.bot_api.api_endpoint
    }
  }

  depends_on = [
    aws_iam_role_policy_attachment.telethon_worker_logs,
    aws_iam_role_policy.telethon_worker_policy,
    aws_cloudwatch_log_group.telethon_logs,
  ]
}

resource "aws_lambda_event_source_mapping" "telethon_sqs_trigger" {
  event_source_arn = aws_sqs_queue.telethon_queue.arn
  function_name    = aws_lambda_function.telethon_worker.arn
  batch_size       = 1
  enabled          = true
  depends_on       = [aws_iam_role_policy.telethon_worker_policy]
}

# Разрешаем осознанное самопродолжение (backfill / build_index по чанкам через SQS FIFO > 16 шагов),
# иначе встроенная AWS Recursive Loop Detection обрывает цепочку ровно на 17-м чанке и кидает его в DLQ.
resource "aws_lambda_function_recursion_config" "telethon_worker_recursion" {
  function_name  = aws_lambda_function.telethon_worker.function_name
  recursive_loop = "Allow"
}

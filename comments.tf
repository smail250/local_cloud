# =============================================================================
# comments.tf — вывод основных адресов и ресурсов проекта после terraform apply
# =============================================================================

output "lambda_function_name" {
  description = "Имя основной AWS Lambda-функции бота"
  value       = aws_lambda_function.local_cloud_bot.function_name
}

output "lambda_function_arn" {
  description = "ARN основной Lambda-функции"
  value       = aws_lambda_function.local_cloud_bot.arn
}

output "api_gateway_webhook_url" {
  description = "URL API Gateway (POST -> Webhook Router -> SQS FIFO user-<uid> -> Lambda) для Telegram Webhook"
  value       = "${aws_apigatewayv2_api.bot_api.api_endpoint}/send-message"
}

output "sqs_queue_url" {
  description = "URL очереди SQS #1 FIFO (входящие Telegram + EventBridge)"
  value       = aws_sqs_queue.local_cloud_bot_queue.url
}

output "ecs_jobs_queue_url" {
  description = "URL очереди SQS #2 FIFO (задачи для агента в ECS Fargate)"
  value       = aws_sqs_queue.ecs_jobs_queue.url
}

output "telethon_queue_url" {
  description = "URL очереди SQS #3 FIFO (Single-Actor канал Telethon)"
  value       = aws_sqs_queue.telethon_queue.url
}

output "telethon_worker_name" {
  description = "Имя изолированной Lambda-функции Telethon Worker"
  value       = aws_lambda_function.telethon_worker.function_name
}

output "scheduler_group_name" {
  description = "Имя группы расписаний EventBridge Scheduler"
  value       = aws_scheduler_schedule_group.bot_schedules.name
}

output "ecs_cluster_name" {
  description = "Имя созданного ECS-кластера"
  value       = aws_ecs_cluster.agent_cluster.name
}

output "ecs_cluster_arn" {
  description = "ARN созданного ECS-кластера"
  value       = aws_ecs_cluster.agent_cluster.arn
}

output "ecs_log_group" {
  description = "CloudWatch Log Group, куда контейнер пишет вывод"
  value       = aws_cloudwatch_log_group.agent_logs.name
}

output "ecr_repository_url" {
  description = "URL приватного Amazon ECR репозитория для Docker-образа агента"
  value       = aws_ecr_repository.agent_repo.repository_url
}

output "ecs_console_cluster_output" {
  description = "Ссылка на консоль ECS-кластера"
  value       = "https://console.aws.amazon.com/ecs/home?region=${var.aws_region}#/clusters/${aws_ecs_cluster.agent_cluster.name}"
}

output "dynamodb_table_name" {
  description = "Имя таблицы памяти DynamoDB"
  value       = aws_dynamodb_table.bot_memory.name
}

output "demo_summary" {
  description = "Краткая памятка после terraform apply"
  value       = <<-EOT
    ============================================================
    Local Cloud Bot v2 успешно развёрнут!
    Регион:         ${var.aws_region}
    Webhook URL:    ${aws_apigatewayv2_api.bot_api.api_endpoint}/send-message
    Webhook Router: ${aws_lambda_function.webhook_router.function_name}
    Bot Lambda:     ${aws_lambda_function.local_cloud_bot.function_name}
    Telethon:       ${aws_lambda_function.telethon_worker.function_name}
    Scheduler Grp:  ${aws_scheduler_schedule_group.bot_schedules.name}
    DynamoDB:       ${aws_dynamodb_table.bot_memory.name}
    ECS кластер:    ${aws_ecs_cluster.agent_cluster.name}
    ECR образ:      ${aws_ecr_repository.agent_repo.repository_url}:${var.agent_image_tag}
    Логи ECS:       ${aws_cloudwatch_log_group.agent_logs.name}
    ============================================================
  EOT
}

output "github_actions_role_arn" {
  description = "ARN IAM-роли для GitHub Actions (вставить в Secret AWS_ROLE_ARN)"
  value       = aws_iam_role.github_oidc_role.arn
}
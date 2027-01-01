# =============================================================================
# events.tf — Amazon EventBridge Scheduler (расписания пользователей и Telethon poll)
# =============================================================================
resource "aws_scheduler_schedule_group" "bot_schedules" {
  name = "local-cloud-bot-schedules"
}

# IAM-роль, от имени которой EventBridge Scheduler кладёт события в SQS FIFO
resource "aws_iam_role" "eventbridge_scheduler_role" {
  name = "local-cloud-bot-scheduler-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "scheduler.amazonaws.com"
        }
      },
    ]
  })
}

resource "aws_iam_role_policy" "eventbridge_scheduler_sqs_policy" {
  name = "local-cloud-bot-scheduler-sqs-policy"
  role = aws_iam_role.eventbridge_scheduler_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowSchedulerSendToBotAndTelethonQueues"
        Effect = "Allow"
        Action = ["sqs:SendMessage"]
        Resource = [
          aws_sqs_queue.local_cloud_bot_queue.arn,
          aws_sqs_queue.telethon_queue.arn,
        ]
      },
    ]
  })
}

# Системное расписание тихого опроса Telethon для администратора (дефолт: каждые 30 минут).
# Пользователь может в любой момент менять интервал (15m/30m/1h/3h/off) через /events или агента —
# ignore_changes гарантирует, что terraform apply не перезапишет живые настройки пользователя.
resource "aws_scheduler_schedule" "admin_telethon_poll" {
  name                         = "u-${var.admin_telegram_id}-telethon-poll"
  group_name                   = aws_scheduler_schedule_group.bot_schedules.name
  description                  = "Тихий инкрементальный опрос Telethon для admin"
  schedule_expression          = "rate(30 minutes)"
  schedule_expression_timezone = "Europe/Kyiv"
  state                        = "ENABLED"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_sqs_queue.telethon_queue.arn
    role_arn = aws_iam_role.eventbridge_scheduler_role.arn
    input = jsonencode({
      source     = "eventbridge_scheduler"
      origin     = "scheduler"
      event_id   = "telethon-poll"
      event_type = "telethon_poll"
      op         = "poll"
      user_id    = var.admin_telegram_id
      chat_id    = tonumber(var.admin_telegram_id)
      silent     = true
    })

    sqs_parameters {
      message_group_id = "user-${var.admin_telegram_id}"
    }

    retry_policy {
      maximum_event_age_in_seconds = 300
      maximum_retry_attempts       = 0
    }
  }

  lifecycle {
    ignore_changes = [
      schedule_expression,
      schedule_expression_timezone,
      state,
      target,
    ]
  }
}

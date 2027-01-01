# Очередь №1: входящие сообщения от Telegram и события EventBridge (Webhook Router / Scheduler -> SQS -> основная Lambda)
resource "aws_sqs_queue" "local_cloud_bot_queue" {
  name                        = "local-cloud-bot-queue.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  visibility_timeout_seconds  = 240 # 4 мин (больше Lambda timeout 180s, без долгой блокировки FIFO)
  sqs_managed_sse_enabled     = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.local_cloud_bot_dead_letter_queue.arn
    maxReceiveCount     = 2
  })
}

resource "aws_sqs_queue" "local_cloud_bot_dead_letter_queue" {
  name                        = "local-cloud-bot-dead-letter-queue.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  sqs_managed_sse_enabled     = true
}

# Очередь №2: задачи для тяжёлого агента в ECS Fargate (основная Lambda -> SQS #2 -> Dispatcher Lambda -> ECS)
resource "aws_sqs_queue" "ecs_jobs_queue" {
  name                        = "local-cloud-bot-ecs-jobs.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  visibility_timeout_seconds  = 180 # >= 6 x Dispatcher Lambda timeout (30s)
  sqs_managed_sse_enabled     = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.ecs_jobs_dlq.arn
    maxReceiveCount     = 3
  })
}

resource "aws_sqs_queue" "ecs_jobs_dlq" {
  name                        = "local-cloud-bot-ecs-jobs-dlq.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  sqs_managed_sse_enabled     = true
}

# Очередь №3: изолированный Single-Actor канал для Telethon (MessageGroupId = user-<uid>)
# maxReceiveCount = 1 -> при падении уходит сразу в DLQ, исключая накладывающиеся MTProto-ретраи!
resource "aws_sqs_queue" "telethon_queue" {
  name                        = "local-cloud-bot-telethon.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  visibility_timeout_seconds  = 300 # > 2x Telethon Lambda timeout (120s)
  sqs_managed_sse_enabled     = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.telethon_dlq.arn
    maxReceiveCount     = 1
  })
}

resource "aws_sqs_queue" "telethon_dlq" {
  name                        = "local-cloud-bot-telethon-dlq.fifo"
  fifo_queue                  = true
  content_based_deduplication = true
  sqs_managed_sse_enabled     = true
}

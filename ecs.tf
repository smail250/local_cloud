resource "aws_ecs_cluster" "agent_cluster" {
  name = "local-cloud-bot-cluster"
}

resource "aws_ecs_cluster_capacity_providers" "agent_cluster" {
  cluster_name = aws_ecs_cluster.agent_cluster.name

  capacity_providers = ["FARGATE", "FARGATE_SPOT"]
}

resource "aws_vpc" "agent_vpc" {
  cidr_block           = "10.0.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags = {
    Name = "local-cloud-bot-vpc"
  }
}

resource "aws_internet_gateway" "agent_igw" {
  vpc_id = aws_vpc.agent_vpc.id
  tags = {
    Name = "local-cloud-bot-igw"
  }
}

resource "aws_subnet" "agent_subnet" {
  vpc_id     = aws_vpc.agent_vpc.id
  cidr_block = "10.0.1.0/24"
  tags = {
    Name = "local-cloud-bot-subnet"
  }
}

resource "aws_route_table" "agent_route_table" {
  vpc_id = aws_vpc.agent_vpc.id
  tags = {
    Name = "local-cloud-bot-route-table"
  }
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.agent_igw.id
  }
}

resource "aws_route_table_association" "agent_route_table_assoc" {
  subnet_id      = aws_subnet.agent_subnet.id
  route_table_id = aws_route_table.agent_route_table.id
}

resource "aws_security_group" "agent_sg" {
  name        = "local-cloud-bot-sg"
  description = "Security group for Local Cloud Bot ECS tasks"
  vpc_id      = aws_vpc.agent_vpc.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_cloudwatch_log_group" "agent_logs" {
  name              = "/ecs/local-cloud-bot"
  retention_in_days = 7
}

resource "aws_iam_role" "ecs_execution_role" {
  name = "local-cloud-bot-ecs-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "ecs-tasks.amazonaws.com"
        }
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_execution_policy" {
  role       = aws_iam_role.ecs_execution_role.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role" "ecs_DynamoDB_role" {
  name = "local-cloud-bot-ecs-dynamodb-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Action = "sts:AssumeRole"
        Effect = "Allow"
        Principal = {
          Service = "ecs-tasks.amazonaws.com"
        }
      },
    ]
  })
}

resource "aws_iam_role_policy" "ecs_task_DynamoDB_policy" {
  name = "ecs_task_runtime_policy"
  role = aws_iam_role.ecs_DynamoDB_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AllowAgentDynamoDB"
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
        Sid    = "AllowAgentReadSecrets"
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
        Sid    = "AllowAgentSendQueues"
        Effect = "Allow"
        Action = ["sqs:SendMessage"]
        Resource = [
          aws_sqs_queue.local_cloud_bot_queue.arn,
          aws_sqs_queue.telethon_queue.arn,
        ]
      },
      {
        Sid    = "AllowAgentManageSchedules"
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
        Sid      = "AllowAgentListSchedules"
        Effect   = "Allow"
        Action   = ["scheduler:ListSchedules"]
        Resource = ["*"]
      },
      {
        Sid      = "AllowAgentPassSchedulerRole"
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

resource "aws_ecs_task_definition" "agent_task" {
  family                   = "local-cloud-bot-task"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "1024"
  memory                   = "2048"
  execution_role_arn       = aws_iam_role.ecs_execution_role.arn
  task_role_arn            = aws_iam_role.ecs_DynamoDB_role.arn

  container_definitions = jsonencode([
    {
      name      = "local-cloud-bot-container"
      image     = "${aws_ecr_repository.agent_repo.repository_url}:${var.agent_image_tag}"
      essential = true
      environment = [
        { name = "AWS_REGION", value = var.aws_region },
        { name = "BOT_NAME", value = var.bot_name },
        { name = "BOT_PERSONA_PROMPT", value = var.bot_persona_prompt },
        { name = "DYNAMODB_TABLE", value = aws_dynamodb_table.bot_memory.name },
        { name = "TELEGRAM_TOKEN_PARAM", value = aws_ssm_parameter.telegram_bot_token.name },
        { name = "OPENROUTER_API_KEY_PARAM", value = aws_ssm_parameter.openrouter_api_key.name },
        { name = "OPENROUTER_MODEL", value = "mistralai/mistral-5-flash" },
        { name = "OPENROUTER_COMPACT_MODEL", value = "mistralai/mistral-5-nano" },
        { name = "DEFAULT_TIMEZONE", value = "Europe/Kyiv" },
        { name = "MAX_AGENT_STEPS", value = "80" },
        { name = "CONTEXT_COMPACT_TOKENS", value = "128000" },
        { name = "REQUIRE_SHELL_APPROVAL", value = "true" },
        { name = "BOT_QUEUE_URL", value = aws_sqs_queue.local_cloud_bot_queue.url },
        { name = "BOT_QUEUE_ARN", value = aws_sqs_queue.local_cloud_bot_queue.arn },
        { name = "TELETHON_QUEUE_URL", value = aws_sqs_queue.telethon_queue.url },
        { name = "TELETHON_QUEUE_ARN", value = aws_sqs_queue.telethon_queue.arn },
        { name = "SCHEDULER_GROUP_NAME", value = aws_scheduler_schedule_group.bot_schedules.name },
        { name = "SCHEDULER_ROLE_ARN", value = aws_iam_role.eventbridge_scheduler_role.arn },
      ]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.agent_logs.name
          "awslogs-region"        = var.aws_region
          "awslogs-stream-prefix" = "ecs"
        }
      }
    }
  ])
}
# =============================================================================
# ecr.tf — приватный реестр Docker-образов (Amazon ECR) для агентского контейнера
# =============================================================================

resource "aws_ecr_repository" "agent_repo" {
  name                 = "local-cloud-bot-agent"
  image_tag_mutability = "MUTABLE" # для простоты деплоя тега latest; в проде лучше IMMUTABLE + версионные теги
  force_delete         = true      # позволяет спокойно делать terraform destroy даже с образами внутри

  encryption_configuration {
    encryption_type = "AES256"
  }

  image_scanning_configuration {
    scan_on_push = true # бесплатное базовое сканирование уязвимостей при каждом push
  }

  tags = {
    Name = "local-cloud-bot-agent"
  }
}

# FinOps: автоматически храним только 3 последних образа (образ с Chromium весит ~1.2 GB)
resource "aws_ecr_lifecycle_policy" "agent_repo_lifecycle" {
  repository = aws_ecr_repository.agent_repo.name

  policy = jsonencode({
    rules = [
      {
        rulePriority = 1
        description  = "Keep only the last 3 images to minimize ECR storage cost"
        selection = {
          tagStatus   = "any"
          countType   = "imageCountMoreThan"
          countNumber = 3
        }
        action = {
          type = "expire"
        }
      }
    ]
  })
}

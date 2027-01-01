# =============================================================================
# deploy_agent_image.ps1 — сборка Docker-образа агентского контейнера и push в Amazon ECR
# Запуск из корня репозитория:
#   powershell -ExecutionPolicy Bypass -File .\deploy_agent_image.ps1
# =============================================================================
$ErrorActionPreference = "Stop"

$region = "eu-central-1"
$imageTag = "latest"
$repoUrl = (terraform output -raw ecr_repository_url).Trim()
$registry = $repoUrl.Split("/")[0]

Write-Host "1/4 Авторизация Docker в Amazon ECR ($registry)..."
aws ecr get-login-password --region $region | docker login --username AWS --password-stdin $registry

Write-Host "2/4 Сборка Docker-образа (linux/amd64 для AWS Fargate)..."
docker build --platform linux/amd64 -t "local-cloud-bot-agent:$imageTag" ./agent

Write-Host "3/4 Тегирование образа -> ${repoUrl}:${imageTag}..."
docker tag "local-cloud-bot-agent:$imageTag" "${repoUrl}:${imageTag}"

Write-Host "4/4 Отправка образа в ECR..."
docker push "${repoUrl}:${imageTag}"

Write-Host "Готово! Образ загружен: ${repoUrl}:${imageTag}"

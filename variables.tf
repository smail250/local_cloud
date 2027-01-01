variable "aws_region" {
  type    = string
  default = "eu-central-1"
}

# Числовой Telegram User ID главного администратора бота (безлимит, /ecs, /allow, /revoke, /model).
# Задай через terraform.tfvars или TF_VAR_admin_telegram_id. Если оставить пустым — напиши боту, он подскажет твой ID.
variable "admin_telegram_id" {
  type    = string
  default = ""
}

# Имя ассистента и опциональные инструкции персоны/стиля общения (передаются в системный промпт)
variable "bot_name" {
  type    = string
  default = "Local Cloud Bot"
}

variable "bot_persona_prompt" {
  type    = string
  default = ""
}

# OIDC sub claim для GitHub Actions (формат: repo:<owner>/<repo>:ref:refs/heads/main)
variable "github_oidc_sub" {
  type    = string
  default = "repo:YOUR_GITHUB_USER/YOUR_REPO:ref:refs/heads/main"
}

# Тег Docker-образа агентского контейнера в Amazon ECR
variable "agent_image_tag" {
  type    = string
  default = "latest"
}

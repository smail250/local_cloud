resource "aws_ssm_parameter" "telegram_bot_token" {
  name  = "/local-cloud-bot/telegram-bot-token"
  type  = "SecureString"
  value = "CHANGE_ME"

  lifecycle {
    ignore_changes = [value]
  }
}

resource "aws_ssm_parameter" "openrouter_api_key" {
  name  = "/local-cloud-bot/openrouter-api-key"
  type  = "SecureString"
  value = "CHANGE_ME"

  lifecycle {
    ignore_changes = [value]
  }
}

# Секретная строка для заголовка X-Telegram-Bot-Api-Secret-Token (защита вебхука от чужих POST-запросов)
resource "aws_ssm_parameter" "tg_webhook_secret" {
  name  = "/local-cloud-bot/tg-webhook-secret"
  type  = "SecureString"
  value = "CHANGE_ME"

  lifecycle {
    ignore_changes = [value]
  }
}

# Общий OAuth 2.0 Client (client_id + client_secret) для Google APIs;
# заполняется одноразовым скриптом `scripts/google_oauth_init.py`.
resource "aws_ssm_parameter" "google_oauth_client" {
  name  = "/local-cloud-bot/google/oauth-client"
  type  = "SecureString"
  value = "CHANGE_ME"

  lifecycle {
    ignore_changes = [value]
  }
}

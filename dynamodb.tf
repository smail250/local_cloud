# =============================================================================
# dynamodb.tf — единая таблица памяти ассистента (Single-Table Design)
# =============================================================================
# В DynamoDB заранее объявляются ТОЛЬКО ключевые поля (ключи таблицы и индексов).
# Все остальные поля сообщения (text, sender_name, chat_title, role и т.д.)
# можно свободно класть в JSON-запись из Python без изменения схемы в Terraform!
#
# Multi-tenant схема ключей для Telegram-ассистента (одна таблица на всех пользователей):
#   1) Сообщение пользователя (полная изоляция по user_id):
#      pk     = "USER#<user_id>#CHAT#<chat_id>"
#      sk     = "MSG#<ISO-время>#<message_id>"
#      gsi1pk = "USER#<user_id>#DAY#<YYYY-MM-DD>"
#      gsi1sk = "<ISO-время>#<chat_id>#<msg_id>"
#      + text, sender_name, role ("user"/"assistant"), expires_at (TTL)
#
#   2) Профиль и права доступа (Allowlist + роли admin/friend):
#      pk = "USER#<user_id>", sk = "PROFILE"
#
#   3) Индивидуальная модель / настройки чата:
#      pk = "USER#<user_id>#CHAT#<chat_id>", sk = "SETTINGS"
#
#   4) Курсор для будущего Telethon-сборщика и дневные саммари:
#      pk = "USER#<user_id>#CHAT#<chat_id>", sk = "META" / "SUMMARY#<YYYY-MM-DD>"
# =============================================================================

resource "aws_dynamodb_table" "bot_memory" {
  name         = "local-cloud-bot-memory"
  billing_mode = "PAY_PER_REQUEST" # On-Demand: $0 при простое, плата только за реальные запросы
  hash_key     = "pk"              # Partition Key (по какому чату группируем)
  range_key    = "sk"              # Sort Key (сортировка внутри чата по времени/типу)

  # Объявляем типы только для атрибутов, которые участвуют в ключах и индексах
  attribute {
    name = "pk"
    type = "S" # String
  }

  attribute {
    name = "sk"
    type = "S" # String
  }

  attribute {
    name = "gsi1pk"
    type = "S"
  }

  attribute {
    name = "gsi1sk"
    type = "S"
  }

  # Глобальный вторичный индекс (GSI): позволяет за 1 быстрый Query без Scan
  # получить ВСЕ сообщения за нужный день сразу по ВСЕМ чатам (для проактивных дайджестов)
  global_secondary_index {
    name            = "timeline-index"
    projection_type = "ALL"

    key_schema {
      attribute_name = "gsi1pk"
      key_type       = "HASH"
    }

    key_schema {
      attribute_name = "gsi1sk"
      key_type       = "RANGE"
    }
  }

  # Автоматическое удаление старых записей по Unix-timestamp в поле expires_at (бесплатно).
  # Записи без поля expires_at (например, META и SUMMARY) хранятся вечно.
  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }

  # Шифрование на диске ключом AWS по умолчанию (бесплатно)
  server_side_encryption {
    enabled = true
  }

  tags = {
    Name = "local-cloud-bot-memory"
  }
}

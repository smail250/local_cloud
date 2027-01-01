# Local Cloud Bot

Личный и семейный AI-ассистент в Telegram, который живёт на **100% serverless AWS** и стоит копейки в простое (без вечно крутящихся VPS).

Умеет быстро отвечать в чате, запускать по требованию изолированный контейнер с браузером Chromium и shell, помнит многолетнюю историю твоих личных переписок в Telegram, работает с Google Workspace и сам присылает утренние/вечерние сводки.

> Если ты разработчик или открыл проект в AI-редакторе — подробная техническая спецификация, схема ключей DynamoDB и архитектурные инварианты вынесены в [`AGENTS.md`](AGENTS.md).

---

## Что умеет бот

- **Быстрый чат + тяжёлый агент по требованию.** Обычные вопросы, поиск по памяти, почта и календарь крутятся в AWS Lambda (ответ за секунды, фото/видео/голосовые/документы). Если нужно что-то тяжёлое — парсинг сайтов в браузере, код, `ffmpeg`, генерация файлов — бот поднимает контейнер ECS Fargate с Playwright и присылает готовый результат файлом.
- **Память по личному Telegram (Telethon).** Выгружает историю выбранных личных чатов и групп и сжимает её в 3-уровневый индекс (сырые сообщения → саммари чанков → месячные сводки). Бот сначала ищет по саммари и подгружает оригиналы только нужного куска — можно спросить «что мы обсуждали про поездку летом 2024?» без сжигания сотен тысяч токенов.
- **Google Workspace.** Чтение и отправка Gmail, Google Calendar (включая годовые выборки с пагинацией), Google Tasks, Drive, Docs и Sheets.
- **Проактивные сводки и расписания.** Дайджесты по твоему расписанию (время настраивается кнопками в `/digest`) и фоновая проверка новых сообщений с фильтрами VIP / Игнор. В сводку можно подмешать события календаря, задачи и важные непрочитанные письма.
- **Multi-user прямо с телефона.** Можно дать доступ семье или друзьям (`/allow <id>`). Для подключения их Telegram и Google не нужен терминал или доступ в AWS — бот выдаёт одноразовую HTTPS-ссылку на встроенный мобильный портал авторизации.
- **Кастомные MCP / REST инструменты.** Подключение своих API-серверов с правами доступа (`allow` / `deny` / подтверждение кнопкой).
- **Защита от инъекций и случайных действий.** Входящие письма и чужие сообщения изолированы как недоверенные данные, в контейнере заблокированы SSRF и чтение метаданных AWS, а опасные действия (отправка писем, удаление событий, shell) при выключенном `YOLO` требуют подтверждения кнопкой в Telegram.

---

## Как это устроено

![Local Cloud Bot Architecture](docs/architecture.jpg)

Вся инфраструктура описана в Terraform (`*.tf`). Холостых серверов нет — платишь только за реальные вызовы.

---

## Быстрый старт

Понадобятся: аккаунт **AWS** (с настроенным `aws cli`), **Terraform >= 1.5**, **Python 3.12+**, **Docker**, токен бота от `@BotFather` и ключ **OpenRouter**.

### 1. Создай `terraform.tfvars` в корне проекта

```hcl
aws_region        = "eu-central-1"
admin_telegram_id = "123456789" # твой Telegram ID (можно узнать у @userinfobot)
bot_name          = "Local Cloud Bot"

# Опционально: свой стиль общения / характер бота
# bot_persona_prompt = "- Отвечай коротко, без воды и канцелярита."

# Если хочешь автосборку Docker-образа через GitHub Actions (OIDC):
github_oidc_sub   = "repo:YOUR_GITHUB_USER/YOUR_REPO:ref:refs/heads/main"
```

### 2. Собери архив Lambda и подними инфраструктуру

```bash
python3 scripts/build_lambda_zip.py
terraform init
terraform apply
```

### 3. Положи базовые секреты в AWS SSM

```bash
aws ssm put-parameter --region eu-central-1 --name "/local-cloud-bot/telegram-bot-token" --type SecureString --overwrite --value "<BOT_TOKEN>"
aws ssm put-parameter --region eu-central-1 --name "/local-cloud-bot/openrouter-api-key" --type SecureString --overwrite --value "<OPENROUTER_KEY>"
aws ssm put-parameter --region eu-central-1 --name "/local-cloud-bot/tg-webhook-secret" --type SecureString --overwrite --value "$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
```

### 4. Привяжи Telegram Webhook

```bash
WEBHOOK_URL=$(terraform output -raw api_gateway_webhook_url)
BOT_TOKEN=$(aws ssm get-parameter --region eu-central-1 --name "/local-cloud-bot/telegram-bot-token" --with-decryption --query Parameter.Value --output text)
WEBHOOK_SECRET=$(aws ssm get-parameter --region eu-central-1 --name "/local-cloud-bot/tg-webhook-secret" --with-decryption --query Parameter.Value --output text)

curl -sS -X POST "https://api.telegram.org/bot${BOT_TOKEN}/setWebhook" \
  -H "Content-Type: application/json" \
  -d "{\"url\":\"${WEBHOOK_URL}\",\"secret_token\":\"${WEBHOOK_SECRET}\"}"
```

### 5. Залей Docker-образ для ECS-агента

```bash
REPO_URL=$(terraform output -raw ecr_repository_url)
REGISTRY="${REPO_URL%%/*}"
aws ecr get-login-password --region eu-central-1 | docker login --username AWS --password-stdin "$REGISTRY"
docker build --platform linux/amd64 -t "${REPO_URL}:latest" ./agent
docker push "${REPO_URL}:latest"
```

*(Либо просто добавь `AWS_ROLE_ARN` из `terraform output` в GitHub Secrets — дальше образ будет собираться сам через GitHub Actions при пуше в `agent/`.)*

### 6. Подключи Telethon и Google с телефона

Напиши боту `/menu` (и `/sync_menu`, чтобы появились подсказки команд):
- **Telethon → Подключить** — откроется страница входа, где вводятся `API ID / API Hash` (один раз с [my.telegram.org](https://my.telegram.org)) и номер телефона/код.
- **Google → Подключить** — админ один раз указывает OAuth Client ID/Secret из Google Cloud Console (Redirect URI: `https://<твой-api-gw>/oauth/google/callback`), после чего любой разрешённый юзер авторизуется в пару тапов.

---

## Основные команды

- `/menu` — главная панель со всеми кнопками
- `/new`, `/chats` — начать новый чистый чат или переключиться между ветками
- `/telethon` — поллинг, VIP/Игнор чаты, выбор групп для саммари, бэкфилл и индексация
- `/digest` — дайджест сейчас, время расписания (`/digest time 09:00,20:00`), вкл/выкл Calendar и Gmail
- `/events` — напоминания и задачи по расписанию
- `/google`, `/mcp` — статус и подключение интеграций
- `/model` — смена LLM-модели (для всех пользователей, только админ)
- `/yolo` — режим автономности без кнопок подтверждения
- `/ecs <задача>` — прямой запуск контейнерного агента (только админ)
- `/allow <id>`, `/revoke <id>` — выдать или забрать доступ у другого человека (только админ)

---

## Сколько это стоит

Для 1–3 пользователей в обычном режиме:
- **AWS (Lambda, API GW, SQS, EventBridge, DynamoDB, SSM):** обычно до **\$0.50–\$1/мес** (многое попадает в Free Tier).
- **ECS Fargate:** \$0 в простое, списывается только когда ты реально запускаешь контейнерную задачу.
- **OpenRouter (LLM):** с кэшированием промптов и экономными моделями (например, `meta/muse-ember-1.1` на Google Vertex ZDR или flash/nano-модели) выходит примерно **\$1–\$4/мес**.

---

## Тесты

```bash
python3 -m unittest tests/test_bot_v2.py
```

Все 18 тестов гоняются локально без доступа к AWS/Telegram/Google. Детали устройства кода, ключи DynamoDB и чеклист для правок — в [`AGENTS.md`](AGENTS.md).

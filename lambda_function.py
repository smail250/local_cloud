import base64
import hashlib
import hmac
import html
import ipaddress
import json
import os
import re
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

import boto3
from boto3.dynamodb.conditions import Key

# Поддержка локального запуска из корня репозитория (в lambda_function.zip папка bot_lib/ лежит рядом)
_HERE = Path(__file__).resolve().parent
if (_HERE / "agent" / "bot_lib").is_dir() and str(_HERE / "agent") not in sys.path:
    sys.path.insert(0, str(_HERE / "agent"))

from bot_lib.auth_portal import create_auth_token
from bot_lib.config_store import (
    DEFAULT_COMPACT_MODEL,
    DEFAULT_COMPACT_TOKENS,
    DEFAULT_MAIN_MODEL,
    MAX_COMPACT_TOKENS,
    MAX_WORKING_WINDOW_MESSAGES,
    MIN_COMPACT_TOKENS,
    MIN_WORKING_WINDOW_MESSAGES,
    apply_openrouter_model_defaults,
    get_digest_prefs,
    get_global_yolo,
    get_user_chat_id,
    get_user_config,
    is_emergency_cancelled,
    log_structured,
    remember_user_chat_id,
    set_emergency_cancel,
    set_global_yolo,
    update_digest_prefs,
    update_user_config,
)
from bot_lib.events_client import (
    TELETHON_POLL_EVENT_ID,
    delete_user_event,
    execute_event_tool,
    mark_event_run,
    toggle_user_event,
    trigger_event_now,
    upsert_user_event,
)
from bot_lib.google_client import execute_google_tool, get_google_status
from bot_lib.mcp_client import (
    build_mcp_prompt_catalog,
    delete_mcp_server,
    execute_mcp_tool,
    refresh_mcp_tools,
    toggle_mcp_server,
    upsert_mcp_server,
)
from bot_lib.media_utils import (
    build_multimodal_payload,
    extract_telegram_media,
    is_video_unsupported_error,
    measure_content_chars_safe,
    replace_last_user_content,
    summarize_media_for_storage,
)
from bot_lib.memory_tools import execute_memory_tool
from bot_lib.safeguards import (
    ANTI_INJECTION_SYSTEM_RULE,
    is_high_risk_proactive_action,
    redact_secrets,
    safe_urlopen,
    sanitize_tool_output,
    wrap_untrusted_text,
)
from bot_lib.config_store import (
    get_global_model_config,
    is_dialog_selected_for_summary,
    set_global_model_config,
)
from bot_lib.telethon_bridge import dispatch_telethon_action
from bot_lib.tg_markdown import prepare_telegram_html_chunks
from bot_lib.ui_panels import (
    BOT_COMMANDS,
    build_digest_panel,
    build_digest_time_panel,
    build_events_panel,
    build_google_panel,
    build_main_menu_panel,
    build_mcp_panel,
    build_memory_panel,
    build_model_panel,
    build_telethon_archive_panel,
    build_telethon_dialogs_panel,
    build_telethon_panel,
    build_telethon_summary_picker_panel,
    build_yolo_panel,
    format_tokens_short,
)

# =============================================================================
# 1. ИНИЦИАЛИЗАЦИЯ КЛИЕНТОВ AWS (выполняется 1 раз при «холодном старте» Lambda)
# =============================================================================
# В этом файле живут 3 точки входа (вместе с telethon_worker.py — 4 Lambda в одном zip):
#   1) webhook_router_handler — вход API Gateway: проверка секрета + динамический MessageGroupId = user-<uid>
#   2) lambda_handler         — основной чат-бот + агентский цикл + EventBridge agent_task/digest
#   3) ecs_dispatcher_handler — диспетчер очереди SQS #2 -> запуск контейнера в ECS Fargate
ssm_client = boto3.client("ssm")
sqs_client = boto3.client("sqs")
ecs_client = boto3.client("ecs")
dynamodb = boto3.resource("dynamodb")

# Кэш ТОЛЬКО общих секретов (токены бота/OpenRouter/webhook secret).
# Пользовательские секреты (Google/MCP) кэшируются с ключом полного имени параметра SSM (per-user!).
_secret_cache = {}

MESSAGE_TTL_DAYS = 90
JOB_TTL_DAYS = 14
APPROVAL_TTL_SECONDS = 3600

MAX_AGENT_STEPS = int(os.environ.get("MAX_AGENT_STEPS", "40"))
MAX_TURN_BILLABLE_TOKENS = int(os.environ.get("MAX_TURN_BILLABLE_TOKENS", "300000"))
MAX_HTTP_RESPONSE_CHARS = 6000
CONTEXT_COMPACT_TOKENS = int(os.environ.get("CONTEXT_COMPACT_TOKENS", str(DEFAULT_COMPACT_TOKENS)))
DEFAULT_CHARS_PER_TOKEN = 3.0
DEFAULT_CONV_ID = "default"

BOT_NAME = (os.environ.get("BOT_NAME") or "Local Cloud Bot").strip() or "Local Cloud Bot"
BOT_PERSONA_PROMPT = (os.environ.get("BOT_PERSONA_PROMPT") or "").strip()

_DEFAULT_PERSONA_BLOCK = f"""СТИЛЬ ОБЩЕНИЯ:
- Идентифицируй себя как **{BOT_NAME}**.
- Отвечай чётко, по делу, структурированно и на языке пользователя.
- ВНЕШНИЕ СООБЩЕНИЯ: когда пишешь письма в Gmail или сообщения другим людям в Telegram от имени пользователя — используй тон, уместный для адресата."""


def build_system_prompt():
    name = (os.environ.get("BOT_NAME") or BOT_NAME or "Local Cloud Bot").strip() or "Local Cloud Bot"
    custom_persona = (os.environ.get("BOT_PERSONA_PROMPT") or BOT_PERSONA_PROMPT or "").strip()
    persona_block = f"ЛИЧНОСТЬ И СТИЛЬ:\n{custom_persona}" if custom_persona else _DEFAULT_PERSONA_BLOCK
    return f"""Ты — **{name}**, личный проактивный AI-ассистент пользователя в Telegram (multi-user serverless архитектура AWS).

{persona_block}

ПРОТОКОЛ ИНСТРУМЕНТОВ:
Ты можешь выполнять шаги последовательно, пока не соберёшь нужные данные. Пиши строго валидный JSON внутри ОДНОГО тега за шаг:

1) Архив переписок Telegram (Telethon: многолетний архив личных чатов и выбранных групп, проиндексированный в иерархические саммари-чанки) и старая история бота (НИКОГДА не гадай о прошлых сообщениях — сначала проверь индекс!):"""


SYSTEM_PROMPT = build_system_prompt() + """
<MEMORY_TOOL>
{"action": "search_summaries|get_dialog_index|get_chunk|list_dialogs|get_by_date|get_recent|search|bot_history_query", "dialog_id": "...", "chunk_id": "...", "level": "auto|months|chunks", "date_from": "YYYY-MM-DDTHH:MM|YYYY-MM-DD|YYYY-MM|YYYY", "date_to": "YYYY-MM-DDTHH:MM|YYYY-MM-DD|YYYY-MM|YYYY", "time_from": "HH:MM", "time_to": "HH:MM", "hours": 14, "dialog_type": "dm|group|channel", "only_incoming": true, "query": "...", "limit": 200, "focus_query": "..."}
</MEMORY_TOOL>
- **ОБЯЗАТЕЛЬНЫЙ ПОРЯДОК РАБОТЫ С АРХИВОМ (SUMMARY-FIRST):**
  1. При любом вопросе по прошлым перепискам/истории **ПЕРВЫМ ДЕЛОМ** обращайся к саммари-индексу:
     - `search_summaries` (с `query` по всем проиндексированным чатам или внутри `dialog_id`) — мгновенно находит нужные эпизоды по саммари и тегам.
     - `get_dialog_index` (с `dialog_id`, опционально `date_from`/`year`/`query`) — сначала показывает карту месяцев (`level="months"`), а по месяцу или `query` выдаёт конкретные чанки с `chunk_id`, датами, саммари и тегами.
  2. Выбери по саммари **конкретный релевантный `chunk_id`**. Если саммари достаточно — отвечай сразу. Если нужны точные цитаты, ссылки, суммы или детали — читай оригиналы **ИСКЛЮЧИТЕЛЬНО этого чанка** через `get_chunk` (`{"action": "get_chunk", "dialog_id": "...", "chunk_id": "..."}`), **НЕ выгружай** сотни лишних сообщений всего чата через `get_recent`/`get_by_date`!
  3. Используй `get_by_date` (с точным временем `"YYYY-MM-DDTHH:MM"`) / `get_recent` (`hours: N`) ТОЛЬКО для самых свежих сообщений (последние часы/сегодня, которые ещё не попали в чанк) или для мелких чатов без индекса (`indexed_chunks` отсутствует в `list_dialogs`).
- Используй `list_dialogs` чтобы найти `dialog_id` по имени (возвращает `total_stored`, `indexed_chunks`, `oldest_msg_at`).
- Чтобы отсечь шум групп и свои исходящие при проверке свежих уведомлений, передавай `"only_incoming": true` и/или `"dialog_type": "dm"`.

2) События и расписания (EventBridge Scheduler + мгновенный запуск):
<EVENT_TOOL>
{"action": "list|create|update|set_telethon_interval|pause|resume|delete|trigger_now", "event_id": "...", "event_type": "agent_task|digest|telethon_poll", "schedule": "30m|1h|3h|rate(...)|cron(...)|at(YYYY-MM-DDTHH:MM:SS)", "timezone": "Europe/Kyiv", "prompt": "...", "title": "...", "mode": "lambda|ecs"}
</EVENT_TOOL>

3) Личный Telegram через изолированного Telethon-воркера (свежий поллинг — не более 1 раза за ход, статус бэкфилла/индексации или отправка от имени пользователя):
<TELETHON_TOOL>
{"op": "poll|send_message|mark_read|get_dialogs|backfill|build_index", "action": "status|start|cancel", "peer": "dialog_id_or_username", "text": "...", "wait_seconds": 15}
</TELETHON_TOOL>

4) Все сервисы Google APIs (Gmail, Calendar, Drive, Docs, Sheets, Tasks + любой *.googleapis.com через `api_request`):
<GOOGLE_TOOL>
{"action": "status|gmail_list|gmail_get|gmail_draft|gmail_send|gcal_list_calendars|gcal_list_events|gcal_create_event|gcal_delete_event|gdrive_search|gdrive_get_text|gdocs_get|gdocs_append|gsheets_read|gsheets_write|gsheets_append|gtasks_list_lists|gtasks_list|gtasks_create|gtasks_complete|api_request", ...}
</GOOGLE_TOOL>
- Для Calendar/Tasks за большой период (месяцы/год): передавай `max_results` (до 250 в Calendar, до 100 в Tasks), `time_min`/`time_max` (ISO-8601), `q`, `page_token` (если `has_more: true`), для прошлых выполненных задач — `show_completed: true`, `show_hidden: true`, `due_min`/`due_max`; все календари/списки задач смотри через `gcal_list_calendars` / `gtasks_list_lists`.

5) Кастомные MCP / REST серверы (с жёсткой политикой прав allow/deny/approval):
<MCP_TOOL>
{"action": "list_servers|describe|refresh|register|toggle|delete|call", "server_id": "...", "tool": "...", "arguments": {...}}
</MCP_TOOL>
- Перед первым вызовом тула на MCP-сервере вызови `describe`, чтобы увидеть его схему параметров.

6) Произвольный публичный HTTP/REST запрос:
<HTTP_REQUEST>
{"method": "GET", "url": "https://api.example.com/data", "headers": {}, "body": null}
</HTTP_REQUEST>

7) Запустить тяжёлую задачу в контейнере ECS Fargate (браузер Chromium, сложный кодинг, ffmpeg, файлы, долгие циклы):
<RUN_ECS>
{"prompt": "подробное и самодостаточное описание задачи для агента в контейнере"}
</RUN_ECS>

8) Финальный ответ пользователю (ТОЛЬКО когда все нужные шаги сделаны):
<END_RESPONSE>
Твой итоговый понятный ответ пользователю на его языке.
</END_RESPONSE>

ПРАВИЛА:
- На одном шаге вызывай ОДИН инструмент и НЕ пиши <END_RESPONSE>, пока не получишь результат.
- Если инструменты не нужны — сразу верни ответ внутри <END_RESPONSE>...</END_RESPONSE>.
- Если инструмент вернул `needs_approval: true` — сообщи пользователю, что в чат отправлены кнопки подтверждения, и заверши шаг через <END_RESPONSE>.
- Не выдумывай результаты API и прошлые сообщения: всегда проверяй через инструменты."""


# =============================================================================
# 2. СЕКРЕТЫ (SSM PARAMETER STORE) И ТАБЛИЦА DYNAMODB
# =============================================================================
SECRET_DYNAMIC_TTL_SEC = 60


def get_secret(param_name):
    """Читает SecureString-параметр из SSM Parameter Store с безопасным кэшированием."""
    now = time.time()
    cached = _secret_cache.get(param_name)
    if cached is not None:
        if isinstance(cached, tuple):
            val, exp = cached
            if exp == 0 or now < exp:
                return val
        else:
            return cached

    response = ssm_client.get_parameter(Name=param_name, WithDecryption=True)
    value = response["Parameter"]["Value"]
    # Никогда не кэшируем незаполненные плейсхолдеры (CHANGE_ME...), чтобы подключение через портал работало сразу
    if is_secret_configured(value):
        is_dynamic = any(seg in str(param_name) for seg in ("/google/", "/mcp/", "/telethon/"))
        exp = (now + SECRET_DYNAMIC_TTL_SEC) if is_dynamic else 0
        _secret_cache[param_name] = (value, exp)
    return value


def is_secret_configured(value):
    return bool(value) and not value.startswith("CHANGE_ME")


def get_memory_table():
    return dynamodb.Table(os.environ["DYNAMODB_TABLE"])


# =============================================================================
# 3. LAMBDA #0 — WEBHOOK ROUTER (ВАРИАНТ A: ПРОВЕРКА СЕКРЕТА + PER-USER FIFO)
# =============================================================================
def _extract_update_user_id(update):
    """Извлекает стабильный user_id из любого типа Telegram Update для MessageGroupId."""
    if not isinstance(update, dict):
        return "anonymous"
    for field in ("message", "edited_message", "callback_query", "my_chat_member", "chat_member", "inline_query"):
        obj = update.get(field)
        if isinstance(obj, dict):
            frm = obj.get("from")
            if isinstance(frm, dict) and frm.get("id") is not None:
                return str(frm["id"])
            chat = obj.get("chat")
            if isinstance(chat, dict) and chat.get("id") is not None:
                return str(chat["id"])
    for field in ("channel_post", "edited_channel_post"):
        obj = update.get(field)
        if isinstance(obj, dict):
            chat = obj.get("chat")
            if isinstance(chat, dict) and chat.get("id") is not None:
                return str(chat["id"])
    return "anonymous"


def webhook_router_handler(event, context):
    """
    Лёгкий входной маршрутизатор API Gateway HTTP v2 -> SQS FIFO #1:
      1) Проверяет X-Telegram-Bot-Api-Secret-Token (заменяет отдельный Authorizer, Вариант A).
      2) Парсит user_id из JSON-тела Telegram Update.
      3) Отправляет в local-cloud-bot-queue.fifo с динамическим MessageGroupId = "user-<uid>".
    """
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    incoming_secret = headers.get("x-telegram-bot-api-secret-token", "")
    param_name = os.environ.get("TG_WEBHOOK_SECRET_PARAM", "/local-cloud-bot/tg-webhook-secret")
    expected_secret = get_secret(param_name)

    if not is_secret_configured(expected_secret) or not hmac.compare_digest(incoming_secret, expected_secret):
        log_structured("WebhookRouter", "unauthorized")
        return {"statusCode": 401, "headers": {"Content-Type": "application/json"}, "body": '{"ok":false}'}

    raw_body = event.get("body") or ""
    if event.get("isBase64Encoded") and raw_body:
        raw_body = base64.b64decode(raw_body).decode("utf-8", errors="replace")

    try:
        update = json.loads(raw_body) if raw_body else {}
    except json.JSONDecodeError:
        log_structured("WebhookRouter", "bad_json", body_len=len(raw_body))
        return {"statusCode": 400, "headers": {"Content-Type": "application/json"}, "body": '{"ok":false}'}

    user_id = _extract_update_user_id(update)
    update_id = update.get("update_id")
    group_id = f"user-{user_id}"

    send_kwargs = {
        "QueueUrl": os.environ["BOT_QUEUE_URL"],
        "MessageBody": raw_body,
        "MessageGroupId": group_id,
    }
    if update_id is not None:
        send_kwargs["MessageDeduplicationId"] = f"tg-{update_id}"

    sqs_client.send_message(**send_kwargs)
    log_structured("WebhookRouter", "routed", user_id=user_id, group_id=group_id, update_id=update_id)
    return {"statusCode": 200, "headers": {"Content-Type": "application/json"}, "body": '{"ok":true}'}


def authorizer_handler(event, context):
    """Deprecated compatibility handler (Вариант A переносит проверку в webhook_router_handler)."""
    headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    incoming_secret = headers.get("x-telegram-bot-api-secret-token", "")
    param_name = os.environ.get("TG_WEBHOOK_SECRET_PARAM", "/local-cloud-bot/tg-webhook-secret")
    expected_secret = get_secret(param_name)
    if not is_secret_configured(expected_secret):
        return {"isAuthorized": False}
    return {"isAuthorized": hmac.compare_digest(incoming_secret, expected_secret)}


# =============================================================================
# 4. АВТОРИЗАЦИЯ ПОЛЬЗОВАТЕЛЕЙ И РОЛИ В DYNAMODB
# =============================================================================
def get_user_profile(user_id):
    user_id_str = str(user_id)
    admin_id = (os.environ.get("ADMIN_TELEGRAM_ID") or "").strip()

    if admin_id and user_id_str == admin_id:
        return {"user_id": user_id_str, "role": "admin", "enabled": True}

    response = get_memory_table().get_item(Key={"pk": f"USER#{user_id_str}", "sk": "PROFILE"})
    item = response.get("Item")
    if not item or not item.get("enabled", False):
        return None
    return {"user_id": user_id_str, "role": item.get("role", "friend"), "enabled": True}


def allow_user(target_user_id):
    target_str = str(target_user_id)
    get_memory_table().update_item(
        Key={"pk": f"USER#{target_str}", "sk": "PROFILE"},
        UpdateExpression="SET user_id = :u, #r = :r, enabled = :e, updated_at = :ts",
        ExpressionAttributeNames={"#r": "role"},
        ExpressionAttributeValues={
            ":u": target_str,
            ":r": "friend",
            ":e": True,
            ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
    )
    log_structured("Auth", "allowed_user", target_user_id=target_str)


def revoke_user(target_user_id):
    target_str = str(target_user_id)
    get_memory_table().update_item(
        Key={"pk": f"USER#{target_str}", "sk": "PROFILE"},
        UpdateExpression="SET enabled = :e, updated_at = :ts",
        ExpressionAttributeValues={
            ":e": False,
            ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
    )
    log_structured("Auth", "revoked_user", target_user_id=target_str)


# =============================================================================
# 5. MULTI-TENANT ПАМЯТЬ, ЧАТЫ, СКОЛЬЗЯЩЕЕ ОКНО И КОМПАКТИЗАЦИЯ (mistral-5-nano)
# =============================================================================
def conversation_messages_pk(user_id, chat_id, conv_id=None):
    cid = (conv_id or DEFAULT_CONV_ID).strip() or DEFAULT_CONV_ID
    if cid == DEFAULT_CONV_ID:
        return f"USER#{user_id}#CHAT#{chat_id}"
    return f"USER#{user_id}#CHAT#{chat_id}#CONV#{cid}"


def get_active_conv_id(user_id, chat_id):
    response = get_memory_table().get_item(Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": "SETTINGS"})
    item = response.get("Item") or {}
    return (item.get("active_conv_id") or DEFAULT_CONV_ID).strip() or DEFAULT_CONV_ID


def set_active_conv_id(user_id, chat_id, conv_id):
    cid = (conv_id or DEFAULT_CONV_ID).strip() or DEFAULT_CONV_ID
    get_memory_table().update_item(
        Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": "SETTINGS"},
        UpdateExpression="SET active_conv_id = :c, updated_at = :ts",
        ExpressionAttributeValues={
            ":c": cid,
            ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
    )


def get_conversation_meta(user_id, chat_id, conv_id):
    cid = (conv_id or DEFAULT_CONV_ID).strip() or DEFAULT_CONV_ID
    resp = get_memory_table().get_item(Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": f"CONV#{cid}"})
    return resp.get("Item")


def create_conversation(user_id, chat_id, title=""):
    conv_id = uuid.uuid4().hex[:8]
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    clean_title = (title or "").strip()[:60] or "Новый чат"

    item = {
        "pk": f"USER#{user_id}#CHAT#{chat_id}",
        "sk": f"CONV#{conv_id}",
        "conv_id": conv_id,
        "title": clean_title,
        "auto_title": not bool((title or "").strip()),
        "summary": "",
        "compacted_before_sk": "",
        "message_count": 0,
        "created_at": now_iso,
        "updated_at": now_iso,
    }
    get_memory_table().put_item(Item=item)
    set_active_conv_id(user_id, chat_id, conv_id)
    return item


def touch_conversation_meta(user_id, chat_id, conv_id, first_user_text=None):
    cid = (conv_id or DEFAULT_CONV_ID).strip() or DEFAULT_CONV_ID
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    table = get_memory_table()
    meta = get_conversation_meta(user_id, chat_id, cid)

    if meta is None:
        default_title = "Основной чат" if cid == DEFAULT_CONV_ID else "Новый чат"
        if first_user_text:
            snippet = " ".join(first_user_text.split())[:55]
            if snippet:
                default_title = snippet
        table.put_item(
            Item={
                "pk": f"USER#{user_id}#CHAT#{chat_id}",
                "sk": f"CONV#{cid}",
                "conv_id": cid,
                "title": default_title,
                "auto_title": not bool(first_user_text),
                "summary": "",
                "compacted_before_sk": "",
                "message_count": 1,
                "created_at": now_iso,
                "updated_at": now_iso,
            }
        )
        return

    update_expr = "SET updated_at = :ts ADD message_count :one"
    expr_vals = {":ts": now_iso, ":one": 1}
    if first_user_text and meta.get("auto_title"):
        snippet = " ".join(first_user_text.split())[:55]
        if snippet:
            update_expr = "SET updated_at = :ts, title = :title, auto_title = :af ADD message_count :one"
            expr_vals[":title"] = snippet
            expr_vals[":af"] = False

    table.update_item(
        Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": f"CONV#{cid}"},
        UpdateExpression=update_expr,
        ExpressionAttributeValues=expr_vals,
    )


def list_conversations(user_id, chat_id, limit=20):
    resp = get_memory_table().query(
        KeyConditionExpression=Key("pk").eq(f"USER#{user_id}#CHAT#{chat_id}") & Key("sk").begins_with("CONV#"),
    )
    items = list(resp.get("Items", []))
    has_default = any(it.get("conv_id") == DEFAULT_CONV_ID for it in items)
    if not has_default:
        legacy = get_memory_table().query(
            KeyConditionExpression=Key("pk").eq(f"USER#{user_id}#CHAT#{chat_id}") & Key("sk").begins_with("MSG#"),
            Limit=1,
        )
        if legacy.get("Items") or get_active_conv_id(user_id, chat_id) == DEFAULT_CONV_ID:
            items.append(
                {
                    "conv_id": DEFAULT_CONV_ID,
                    "title": "Основной чат (история)",
                    "updated_at": "",
                    "message_count": 0,
                    "summary": "",
                }
            )
    items.sort(key=lambda x: str(x.get("updated_at") or ""), reverse=True)
    return items[:limit]


def save_conversation_compaction(user_id, chat_id, conv_id, summary, compacted_before_sk):
    cid = (conv_id or DEFAULT_CONV_ID).strip() or DEFAULT_CONV_ID
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    table = get_memory_table()
    if get_conversation_meta(user_id, chat_id, cid) is None:
        touch_conversation_meta(user_id, chat_id, cid)

    table.update_item(
        Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": f"CONV#{cid}"},
        UpdateExpression=(
            "SET summary = :s, compacted_before_sk = :sk, compacted_at = :ts, "
            "updated_at = :ts, last_prompt_tokens = :zero, last_prompt_chars = :zero"
        ),
        ExpressionAttributeValues={
            ":s": summary,
            ":sk": compacted_before_sk,
            ":ts": now_iso,
            ":zero": 0,
        },
    )


def _clamp_cpt(value):
    try:
        v = float(value)
    except (TypeError, ValueError):
        return DEFAULT_CHARS_PER_TOKEN
    return max(1.2, min(v, 6.0))


def update_conversation_token_stats(user_id, chat_id, conv_id, prompt_tokens, sent_chars):
    if not prompt_tokens or prompt_tokens <= 0 or not sent_chars or sent_chars <= 0:
        return
    cid = (conv_id or DEFAULT_CONV_ID).strip() or DEFAULT_CONV_ID
    cpt = _clamp_cpt(sent_chars / prompt_tokens)
    try:
        if get_conversation_meta(user_id, chat_id, cid) is None:
            touch_conversation_meta(user_id, chat_id, cid)
        get_memory_table().update_item(
            Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": f"CONV#{cid}"},
            UpdateExpression="SET last_prompt_tokens = :pt, last_prompt_chars = :pc, chars_per_token = :cpt",
            ExpressionAttributeValues={
                ":pt": int(prompt_tokens),
                ":pc": int(sent_chars),
                ":cpt": f"{cpt:.3f}",
            },
        )
    except Exception as err:
        log_structured("Tokens", "save_error", conv_id=cid, error=str(err))


def keep_tail_tokens_for_window(threshold_tokens):
    return max(2000, min(int(threshold_tokens * 0.2), 20000))


def parse_token_window(raw_text):
    s = (raw_text or "").strip().lower().replace("_", "").replace(" ", "")
    if not s:
        return None
    mult = 1
    if s.endswith("k"):
        mult = 1000
        s = s[:-1]
    elif s.endswith("m"):
        mult = 1000000
        s = s[:-1]
    try:
        return int(round(float(s) * mult))
    except ValueError:
        return None


def save_message(user_id, chat_id, message_id, sender_name, role, text, conv_id=None, media_meta=None):
    """Сохраняет сообщение в DynamoDB (только текст + лёгкие метаданные медиа, без base64!)."""
    cid = (conv_id or get_active_conv_id(user_id, chat_id)).strip() or DEFAULT_CONV_ID
    pk = conversation_messages_pk(user_id, chat_id, cid)
    now = datetime.now(timezone.utc)
    iso_ts = now.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    day_str = now.strftime("%Y-%m-%d")
    expires_at = int(time.time()) + MESSAGE_TTL_DAYS * 86400

    item = {
        "pk": pk,
        "sk": f"MSG#{iso_ts}#{message_id}",
        "gsi1pk": f"USER#{user_id}#DAY#{day_str}",
        "gsi1sk": f"{iso_ts}#{chat_id}#{message_id}",
        "user_id": str(user_id),
        "chat_id": int(chat_id),
        "conv_id": cid,
        "message_id": str(message_id),
        "sender_name": sender_name,
        "role": role,
        "text": text,
        "created_at": iso_ts,
        "expires_at": expires_at,
    }
    if media_meta:
        item["media_meta"] = media_meta
        item["media_tag"] = summarize_media_for_storage(media_meta)

    get_memory_table().put_item(Item=item)
    touch_conversation_meta(
        user_id=user_id,
        chat_id=chat_id,
        conv_id=cid,
        first_user_text=text if role == "user" else None,
    )


def _query_uncompacted_messages(user_id, chat_id, conv_id, compacted_before_sk="", max_items=500):
    pk = conversation_messages_pk(user_id, chat_id, conv_id)
    table = get_memory_table()
    if compacted_before_sk:
        # '#' (35) < '$' (36): остаёмся строго внутри MSG# и не цепляем SETTINGS/CONV#
        kce = Key("pk").eq(pk) & Key("sk").between(compacted_before_sk, "MSG$")
    else:
        kce = Key("pk").eq(pk) & Key("sk").begins_with("MSG#")

    collected = []
    kwargs = {"KeyConditionExpression": kce, "ScanIndexForward": True}
    while len(collected) < max_items:
        resp = table.query(**kwargs)
        for item in resp.get("Items", []):
            sk = item.get("sk", "")
            if compacted_before_sk and sk <= compacted_before_sk:
                continue
            role = item.get("role", "user")
            text = item.get("text", "")
            if role in ("user", "assistant") and text:
                collected.append((sk, {"role": role, "content": text}))
                if len(collected) >= max_items:
                    break
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key

    return collected


def _fallback_compact_summary(prev_summary, dropped_pairs, max_chars=2500):
    lines = []
    if prev_summary:
        lines.append(prev_summary[:1000])
    for _, msg in dropped_pairs:
        role = "Пользователь" if msg["role"] == "user" else "Ассистент"
        snippet = " ".join(str(msg["content"]).split())[:220]
        lines.append(f"- {role}: {snippet}")
    combined = "\n".join(lines)
    if len(combined) > max_chars:
        combined = "...\n" + combined[-max_chars:]
    return combined


def _summarize_conversation_chunk(compact_model, prev_summary, dropped_pairs):
    """Сжимает старую часть разговора через дешёвую compact_model (по умолчанию mistralai/mistral-5-nano)."""
    transcript_parts = []
    if prev_summary:
        transcript_parts.append(f"ПРЕДЫДУЩЕЕ РЕЗЮМЕ:\n{prev_summary}")
    transcript_parts.append("НОВЫЕ СООБЩЕНИЯ ДЛЯ СЖАТИЯ:")
    for _, msg in dropped_pairs:
        role = "Пользователь" if msg["role"] == "user" else "Ассистент"
        body = str(msg["content"])
        if len(body) > 3000:
            body = body[:2500] + "\n...[truncated]...\n" + body[-300:]
        transcript_parts.append(f"[{role}]: {body}")

    transcript = "\n\n".join(transcript_parts)[:28000]
    prompt_msgs = [
        {
            "role": "system",
            "content": (
                "Ты — модуль компактизации памяти AI-ассистента. "
                "Сожми историю диалога в краткое, но точное резюме (до 2000 символов) на языке диалога. "
                "Сохрани: цели пользователя, принятые решения, даты, важные факты/ID/пути/URL, "
                "результаты задач и нерешённые вопросы. Без воды."
            ),
        },
        {"role": "user", "content": transcript},
    ]
    try:
        summary = call_openrouter_once(compact_model, prompt_msgs)
        if summary:
            return summary[:2500]
    except Exception as err:
        log_structured("Compact", "llm_fallback", model=compact_model, error=str(err))
    return _fallback_compact_summary(prev_summary, dropped_pairs)


def _estimate_conversation_tokens(chars_total, meta):
    cpt = _clamp_cpt((meta or {}).get("chars_per_token"))
    last_pt = int((meta or {}).get("last_prompt_tokens") or 0)
    last_pc = int((meta or {}).get("last_prompt_chars") or 0)
    if last_pt > 0 and last_pc > 0 and chars_total >= last_pc:
        delta_chars = chars_total - last_pc
        return last_pt + int(round(delta_chars / cpt)), cpt
    return int(round(chars_total / cpt)), cpt


def load_conversation_context(user_id, chat_id, conv_id=None, force_compact=False):
    """
    Загружает рабочий контекст разговора (Слой A):
      - Учитывает и токен-порог (compact_tokens), и скользящее окно working_window_messages (дефолт 30).
      - Сжатие выполняется через дешёвую compact_model (mistralai/mistral-5-nano).
      - Все старые сообщения остаются в DynamoDB и доступны агенту через MEMORY_TOOL (bot_history_query).
    """
    table = get_memory_table()
    cfg = get_user_config(table, user_id)
    compact_model = cfg["compact_model"]
    working_window = int(cfg["working_window_messages"])

    cid = (conv_id or get_active_conv_id(user_id, chat_id)).strip() or DEFAULT_CONV_ID
    meta = get_conversation_meta(user_id, chat_id, cid) or {}
    summary = (meta.get("summary") or "").strip()
    compacted_before_sk = (meta.get("compacted_before_sk") or "").strip()
    compact_threshold = get_chat_compact_tokens(user_id, chat_id)

    pairs = _query_uncompacted_messages(user_id, chat_id, cid, compacted_before_sk=compacted_before_sk)
    chars_before = len(SYSTEM_PROMPT) + len(summary) + sum(len(str(m["content"])) for _, m in pairs)
    tokens_before, cpt = _estimate_conversation_tokens(chars_before, meta)
    compacted = False

    exceeded_tokens = tokens_before >= compact_threshold and len(pairs) >= 3
    exceeded_window = len(pairs) > working_window + 10
    should_compact = exceeded_tokens or exceeded_window or (force_compact and len(pairs) >= 2)

    if should_compact:
        if force_compact:
            keep_tokens = 1500
            max_keep_msgs = min(6, working_window)
        else:
            keep_tokens = keep_tail_tokens_for_window(compact_threshold)
            max_keep_msgs = working_window

        keep_chars_budget = int(keep_tokens * cpt)
        keep_count = 0
        kept_chars = 0
        for _, msg in reversed(pairs):
            msg_len = len(str(msg["content"]))
            if keep_count < 2 or (keep_count < max_keep_msgs and kept_chars + msg_len <= keep_chars_budget):
                keep_count += 1
                kept_chars += msg_len
            else:
                break

        if keep_count >= len(pairs) and len(pairs) >= 2:
            keep_count = 1

        split_idx = len(pairs) - keep_count
        if split_idx > 0:
            to_compact = pairs[:split_idx]
            to_keep = pairs[split_idx:]
            summary = _summarize_conversation_chunk(compact_model, summary, to_compact)
            new_boundary_sk = to_compact[-1][0]
            save_conversation_compaction(user_id, chat_id, cid, summary, new_boundary_sk)
            pairs = to_keep
            compacted = True

    # Жёсткий потолок рабочего окна на случай длинных сообщений
    if len(pairs) > working_window:
        pairs = pairs[-working_window:]

    history = [m for _, m in pairs]
    chars_after = len(SYSTEM_PROMPT) + len(summary) + sum(len(str(m["content"])) for m in history)
    tokens_after = int(round(chars_after / cpt)) if compacted else tokens_before
    log_structured(
        "Context",
        "loaded",
        user_id=str(user_id),
        conv_id=cid,
        msgs=len(history),
        est_tok=tokens_after,
        threshold=compact_threshold,
        compacted=compacted,
        compact_model=compact_model if compacted else None,
    )
    return summary, history, {
        "conv_id": cid,
        "chars_before": chars_before,
        "chars_after": chars_after,
        "tokens_before": tokens_before,
        "tokens_after": tokens_after,
        "threshold_tokens": compact_threshold,
        "chars_per_token": cpt,
        "compacted": compacted,
        "msg_count": len(history),
        "has_summary": bool(summary),
    }


def get_chat_model(user_id, chat_id):
    """Возвращает глобальную основную модель бота (SYSTEM / GLOBAL_MODEL_CONFIG), единую для всех пользователей."""
    return get_global_model_config(get_memory_table())["main_model"]


def set_chat_model(user_id, chat_id, model_id):
    """Обновляет глобальную основную модель бота (применяется сразу ко всем пользователям)."""
    set_global_model_config(get_memory_table(), main_model=model_id, updated_by=str(user_id))


def get_chat_yolo(user_id, chat_id):
    """Читает глобальный флаг YOLO пользователя."""
    return get_global_yolo(get_memory_table(), user_id, chat_id)


def set_chat_yolo(user_id, chat_id, enabled):
    """Устанавливает глобальный флаг YOLO пользователя."""
    return set_global_yolo(get_memory_table(), user_id, enabled, chat_id=chat_id)


def get_chat_compact_tokens(user_id, chat_id):
    response = get_memory_table().get_item(Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": "SETTINGS"})
    item = response.get("Item") or {}
    raw = item.get("compact_tokens")
    if raw is not None:
        try:
            val = int(raw)
            if MIN_COMPACT_TOKENS <= val <= MAX_COMPACT_TOKENS:
                return val
        except (TypeError, ValueError):
            pass
    return CONTEXT_COMPACT_TOKENS


def set_chat_compact_tokens(user_id, chat_id, tokens):
    val = int(tokens)
    get_memory_table().update_item(
        Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": "SETTINGS"},
        UpdateExpression="SET compact_tokens = :t, updated_at = :ts",
        ExpressionAttributeValues={
            ":t": val,
            ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
    )


# =============================================================================
# 6. ИНСТРУМЕНТЫ МОДЕЛИ: HTTP, ECS, PENDING ACTIONS (APPROVAL ПРИ YOLO=OFF)
# =============================================================================
def _is_safe_public_url(url):
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return False, "Разрешены только корректные http/https URL."
    try:
        infos = socket.getaddrinfo(parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80))
    except socket.gaierror as err:
        return False, f"Не удалось разрешить хост {parsed.hostname}: {err}"
    for info in infos:
        ip_obj = ipaddress.ip_address(info[4][0])
        if (
            ip_obj.is_private
            or ip_obj.is_loopback
            or ip_obj.is_link_local
            or ip_obj.is_multicast
            or ip_obj.is_reserved
            or ip_obj.is_unspecified
        ):
            return False, f"Доступ к внутреннему адресу {info[4][0]} запрещён (SSRF protection)."
    return True, ""


def execute_http_request(spec):
    method = str(spec.get("method", "GET")).upper()
    url = str(spec.get("url", "")).strip()
    headers = spec.get("headers") or {}
    body = spec.get("body")

    if method not in ("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"):
        return {"ok": False, "error": f"Неподдерживаемый HTTP-метод: {method}"}

    is_safe, reason = _is_safe_public_url(url)
    if not is_safe:
        return {"ok": False, "error": reason}

    data = None
    safe_headers = {"User-Agent": "LocalCloudBot/2.0"}
    if isinstance(headers, dict):
        for k, v in headers.items():
            safe_headers[str(k)] = str(v)

    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            safe_headers.setdefault("Content-Type", "application/json")
        else:
            data = str(body).encode("utf-8")

    request = urllib.request.Request(url=url, data=data, headers=safe_headers, method=method)
    try:
        with safe_urlopen(request, timeout=15, allow_redirects=True, max_redirects=5) as response:
            raw_text = response.read(MAX_HTTP_RESPONSE_CHARS + 1).decode("utf-8", errors="replace")
            truncated = len(raw_text) > MAX_HTTP_RESPONSE_CHARS
            if truncated:
                raw_text = raw_text[:MAX_HTTP_RESPONSE_CHARS] + "\n...[truncated]"
            return {"ok": True, "status_code": response.status, "truncated": truncated, "body": raw_text}
    except urllib.error.HTTPError as err:
        err_text = err.read(MAX_HTTP_RESPONSE_CHARS).decode("utf-8", errors="replace")
        return {"ok": False, "status_code": err.code, "body": err_text}
    except Exception as err:
        return {"ok": False, "error": str(err)}


def _cached_secret_values():
    vals = []
    for v in _secret_cache.values():
        raw = v[0] if isinstance(v, tuple) else v
        if isinstance(raw, str) and len(raw) >= 12:
            vals.append(raw)
    return vals


def enqueue_ecs_job(user_id, chat_id, sender_name, prompt, conv_id=None, media_meta=None):
    cid = (conv_id or get_active_conv_id(user_id, chat_id)).strip() or DEFAULT_CONV_ID
    job_id = uuid.uuid4().hex[:12]
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    expires_at = int(time.time()) + JOB_TTL_DAYS * 86400

    job_item = {
        "pk": f"USER#{user_id}",
        "sk": f"AGENT_JOB#{job_id}",
        "job_id": job_id,
        "user_id": str(user_id),
        "chat_id": int(chat_id),
        "conv_id": cid,
        "sender_name": sender_name,
        "prompt": prompt,
        "status": "QUEUED",
        "created_at": now_iso,
        "expires_at": expires_at,
    }
    if media_meta:
        job_item["media_meta"] = media_meta
    get_memory_table().put_item(Item=job_item)

    queue_url = os.environ["ECS_JOBS_QUEUE_URL"]
    job_payload = {
        "job_id": job_id,
        "user_id": str(user_id),
        "chat_id": int(chat_id),
        "conv_id": cid,
        "sender_name": sender_name,
        "prompt": prompt,
    }
    sqs_client.send_message(
        QueueUrl=queue_url,
        MessageBody=json.dumps(job_payload, ensure_ascii=False),
        MessageGroupId=f"user-{user_id}",
        MessageDeduplicationId=f"ecs-{job_id}",
    )
    log_group = os.environ.get("ECS_LOG_GROUP", "/ecs/local-cloud-bot")
    log_structured("SQS#2", "ecs_job_queued", user_id=str(user_id), job_id=job_id, conv_id=cid, has_media=bool(media_meta))
    return {"queued": True, "job_id": job_id, "conv_id": cid, "log_group": log_group}


def queue_pending_action_for_approval(user_id, chat_id, action_type, action_spec, summary):
    """Сохраняет действие в DynamoDB и шлёт пользователю кнопки [✅ Выполнить / ❌ Отменить] (только при YOLO=OFF)."""
    act_id = uuid.uuid4().hex[:10]
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    get_memory_table().put_item(
        Item={
            "pk": f"USER#{user_id}",
            "sk": f"PENDING_ACTION#{act_id}",
            "act_id": act_id,
            "user_id": str(user_id),
            "chat_id": int(chat_id),
            "action_type": action_type,
            "action_spec": json.dumps(action_spec, ensure_ascii=False),
            "summary": summary[:600],
            "status": "PENDING",
            "created_at": now_iso,
            "expires_at": int(time.time()) + APPROVAL_TTL_SECONDS,
        }
    )
    kb = {
        "inline_keyboard": [
            [
                {"text": "✅ Выполнить", "callback_data": f"exec_act:{act_id}"},
                {"text": "❌ Отменить", "callback_data": f"drop_act:{act_id}"},
            ]
        ]
    }
    send_telegram_message(
        chat_id,
        f"🔐 <b>Требуется подтверждение действия</b> (<code>{act_id}</code>):\n\n{html.escape(summary[:900])}",
        reply_markup=kb,
        parse_mode="HTML",
    )
    return {
        "ok": True,
        "awaiting_user_approval": True,
        "act_id": act_id,
        "note": "Кнопки подтверждения отправлены пользователю в Telegram.",
    }


def _execute_confirmed_pending_action(user_id, chat_id, action_type, action_spec):
    """Исполняет действие после нажатия пользователем [✅ Выполнить]."""
    table = get_memory_table()
    if action_type == "google_tool":
        return execute_google_tool(user_id, action_spec, get_secret_fn=get_secret, yolo_mode=True)
    if action_type == "mcp_tool":
        return execute_mcp_tool(table, user_id, action_spec, get_secret_fn=get_secret, yolo_mode=True)
    if action_type == "telethon_tool":
        return dispatch_telethon_action(table, user_id, action_spec, yolo_mode=True, wait_seconds=20)
    if action_type == "event_tool":
        return execute_event_tool(table, user_id, chat_id, action_spec)
    return {"ok": False, "error": f"Неизвестный action_type: {action_type}"}


# =============================================================================
# 7. OPENROUTER (С ПОДДЕРЖКОЙ ВИДЕО/ФОТО + FALLBACK) И АГЕНТСКИЙ ЦИКЛ
# =============================================================================
def _strip_code_fence(body):
    s = str(body or "").strip()
    m = re.match(r"^```(?:json|xml)?\s*(.*?)\s*```$", s, flags=re.DOTALL | re.IGNORECASE)
    return m.group(1).strip() if m else s


def _extract_tag(text, tag_names):
    """Извлекает содержимое XML-тега, устойчиво к пробелам внутри скобок (< TAG > ... </ TAG >)."""
    for tag in tag_names:
        match = re.search(
            rf"<\s*{tag}\s*>\s*(.*?)\s*<\s*/\s*{tag}\s*>",
            text,
            flags=re.DOTALL | re.IGNORECASE,
        )
        if match:
            return match.group(1).strip()
        match_plain = re.search(
            rf"\b{tag}\b\s*(.*?)\s*/\s*{tag}\b",
            text,
            flags=re.DOTALL | re.IGNORECASE,
        )
        if match_plain:
            return match_plain.group(1).strip()
    return None


def _extract_tool_block(text, tag_name):
    """
    Извлекает JSON-тело вызова инструмента:
      1. Полный тег (включая варианты с пробелами `< MEMORY_TOOL > ... </ MEMORY_TOOL >` и code-fence внутри).
      2. Незакрытый тег `< MEMORY_TOOL > {...}` через json.JSONDecoder().raw_decode().
    Возвращает строку тела или None.
    """
    closed = _extract_tag(text, (tag_name,))
    if closed is not None:
        return _strip_code_fence(closed)

    open_match = re.search(rf"<\s*{tag_name}\s*>\s*", text, flags=re.IGNORECASE)
    if not open_match:
        return None
    remainder = _strip_code_fence(text[open_match.end():].strip())
    if not remainder:
        return None
    decoder = json.JSONDecoder()
    try:
        obj, end_idx = decoder.raw_decode(remainder)
        if isinstance(obj, (dict, list)):
            return remainder[:end_idx]
    except json.JSONDecodeError:
        pass
    return remainder


def _looks_like_leaked_tool_tag(text, tool_tags):
    if not text:
        return False
    tags_alt = "|".join(re.escape(t) for t in tool_tags)
    return bool(re.search(rf"<\s*/?\s*(?:{tags_alt})\b", text, flags=re.IGNORECASE))


def _strip_end_response_tags(text):
    return re.sub(r"<\s*/?\s*END_RESPON[SC]E\s*>", "", str(text or ""), flags=re.IGNORECASE).strip()


def call_openrouter_with_usage(model, messages, video_fallback_content=None, purpose="main"):
    """
    Запрос к OpenRouter Chat Completions API с ретраем на 429/5xx
    и автоматическим fallback video_url -> image_url (кадры/thumbnail), если модель не принимает video_url.
    """
    api_key_param = os.environ.get("OPENROUTER_API_KEY_PARAM", "/local-cloud-bot/openrouter-api-key")
    api_key = get_secret(api_key_param)

    if not is_secret_configured(api_key):
        raise RuntimeError(f"Ключ OpenRouter не задан в Parameter Store ({api_key_param})")

    url = "https://openrouter.ai/api/v1/chat/completions"
    active_messages = messages
    used_video_fallback = False
    backoff_delays = (2, 5)

    for attempt in range(len(backoff_delays) + 2):
        payload = {"model": model, "messages": active_messages}
        apply_openrouter_model_defaults(model, payload, purpose=purpose)
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(
            url=url,
            data=data,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {api_key}",
                "HTTP-Referer": "https://github.com/local-cloud-bot",
                "X-Title": "Local Cloud Bot",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=35) as response:
                body = json.loads(response.read().decode("utf-8"))
                content = (body["choices"][0]["message"].get("content") or "").strip()
                used_model = body.get("model", model)
                usage = body.get("usage") or {}
                log_structured(
                    "OpenRouter",
                    "step_ok",
                    model=used_model,
                    chars=len(content),
                    prompt_tok=usage.get("prompt_tokens"),
                    comp_tok=usage.get("completion_tokens"),
                    cached=(usage.get("prompt_tokens_details") or {}).get("cached_tokens", 0),
                    video_fallback=used_video_fallback or None,
                )
                return content, usage
        except urllib.error.HTTPError as err:
            error_body = err.read().decode("utf-8", errors="replace")
            log_structured("OpenRouter", "http_error", model=model, status=err.code, attempt=attempt + 1, body=error_body[:300])
            if (
                not used_video_fallback
                and video_fallback_content is not None
                and is_video_unsupported_error(err.code, error_body)
            ):
                log_structured("Media", "video_url_fallback", model=model, status=err.code)
                active_messages = replace_last_user_content(active_messages, video_fallback_content)
                used_video_fallback = True
                continue
            if err.code in (429, 502, 503, 504) and attempt < len(backoff_delays):
                time.sleep(backoff_delays[attempt])
                continue
            raise RuntimeError(f"HTTP {err.code}: {error_body[:240]}") from err

    raise RuntimeError("OpenRouter исчерпал попытки.")


def call_openrouter_once(model, messages, purpose="compact"):
    content, _ = call_openrouter_with_usage(model, messages, purpose=purpose)
    return content


def _current_time_banner(tz_name="Europe/Kyiv"):
    now_utc = datetime.now(timezone.utc)
    utc_str = now_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
    if ZoneInfo is not None:
        try:
            local_str = now_utc.astimezone(ZoneInfo(tz_name)).strftime("%Y-%m-%d %H:%M:%S %Z")
            return f"Текущее время: {utc_str} | Локальное ({tz_name}): {local_str}"
        except Exception:
            pass
    return f"Текущее время: {utc_str}"


def _prune_lambda_loop_context(working_messages, threshold_tokens, last_prompt_tokens=0, last_sent_chars=0, cpt=DEFAULT_CHARS_PER_TOKEN):
    total_chars = sum(measure_content_chars_safe(m.get("content")) for m in working_messages)
    if last_prompt_tokens > 0 and last_sent_chars > 0 and total_chars >= last_sent_chars:
        est_tokens = last_prompt_tokens + int(round((total_chars - last_sent_chars) / cpt))
    else:
        est_tokens = int(round(total_chars / cpt))

    if est_tokens < threshold_tokens or len(working_messages) <= 5:
        return

    for idx in range(1, len(working_messages) - 4):
        content = working_messages[idx].get("content")
        if isinstance(content, str) and content.startswith("[РЕЗУЛЬТАТ ") and len(content) > 600:
            working_messages[idx]["content"] = (
                f"[Результат инструмента сжат для экономии контекста, исходно {len(content)} симв.]\n"
                + content[:450]
                + "\n...[compacted]"
            )


def run_agent_loop(
    user_id,
    chat_id,
    sender_name,
    history,
    summary="",
    conv_id=None,
    origin="user",
    media_attachments=None,
    op_id=None,
):
    """
    Универсальный агентский цикл Lambda (до MAX_AGENT_STEPS шагов) с поддержкой:
      - мультимодального ввода (изображения + видео с авто-fallback),
      - всех инструментов (MEMORY, EVENT, TELETHON, GOOGLE, MCP, HTTP, RUN_ECS),
      - глобального YOLO (минимум интеракции + проверка экстренной отмены CANCEL#<op_id>).
    """
    table = get_memory_table()
    cfg = get_user_config(table, user_id)
    model = get_chat_model(user_id, chat_id)
    yolo_mode = get_chat_yolo(user_id, chat_id)
    compact_threshold = get_chat_compact_tokens(user_id, chat_id)
    mcp_catalog = build_mcp_prompt_catalog(table, user_id)

    system_parts = [
        SYSTEM_PROMPT,
        ANTI_INJECTION_SYSTEM_RULE,
        _current_time_banner(cfg["timezone"]),
        f"Глобальный режим YOLO: {'ВКЛ (полная автономность без запросов подтверждений)' if yolo_mode else 'ВЫКЛ (внешние отправки требуют подтверждения)'}",
    ]
    if mcp_catalog:
        system_parts.append(mcp_catalog)
    if summary:
        system_parts.append(f"[СЖАТЫЙ КОНТЕКСТ ПРЕДЫДУЩЕЙ ЧАСТИ ЧАТА]\n{summary}")

    working_messages = [{"role": "system", "content": "\n\n".join(system_parts)}] + [dict(m) for m in history]

    # Подмешиваем мультимодальные вложения в последнее user-сообщение (только в RAM, не в DynamoDB!)
    video_fallback_content = None
    if media_attachments and working_messages and working_messages[-1].get("role") == "user":
        bot_token = get_secret(os.environ.get("TELEGRAM_TOKEN_PARAM", "/local-cloud-bot/telegram-bot-token"))
        primary_content, fallback_content, _ = build_multimodal_payload(
            user_text=str(working_messages[-1].get("content") or ""),
            attachments=media_attachments,
            bot_token=bot_token,
            max_media_bytes=int(cfg.get("media_max_bytes") or 15 * 1024 * 1024),
        )
        working_messages[-1]["content"] = primary_content
        if cfg.get("video_frame_fallback", True):
            video_fallback_content = fallback_content

    last_raw_output = ""
    last_prompt_tokens = 0
    last_sent_chars = 0
    cpt = DEFAULT_CHARS_PER_TOKEN
    loop_started_at = time.time()
    soft_deadline_sec = float(os.environ.get("AGENT_LOOP_SOFT_DEADLINE_SEC", "125"))
    poll_dispatched_this_turn = False
    turn_billable_tokens = 0
    last_tool_sig = ""
    same_tool_repeat_count = 0

    tool_tags = (
        "MEMORY_TOOL",
        "EVENT_TOOL",
        "TELETHON_TOOL",
        "GOOGLE_TOOL",
        "MCP_TOOL",
        "HTTP_REQUEST",
        "RUN_ECS",
    )

    for step in range(1, MAX_AGENT_STEPS + 1):
        if op_id and is_emergency_cancelled(table, user_id, op_id):
            log_structured("AgentLoop", "emergency_stopped", user_id=str(user_id), op_id=op_id, step=step)
            return f"🛑 Операция `{op_id}` экстренно остановлена пользователем на шаге {step}."

        deadline_hit = step > 1 and (time.time() - loop_started_at) >= soft_deadline_sec
        budget_hit = step > 1 and MAX_TURN_BILLABLE_TOKENS > 0 and turn_billable_tokens >= MAX_TURN_BILLABLE_TOKENS
        if deadline_hit or budget_hit:
            reason = "token_budget" if budget_hit else "soft_deadline"
            log_structured(
                "AgentLoop",
                f"{reason}_synthesis",
                user_id=str(user_id),
                step=step,
                billable_tokens=turn_billable_tokens,
            )
            working_messages.append(
                {
                    "role": "user",
                    "content": (
                        "Лимит времени/токенов на этот ход исчерпан. Больше НЕ вызывай инструменты — "
                        "сразу дай максимально полезный итоговый ответ пользователю внутри <END_RESPONSE>...</END_RESPONSE> "
                        "на основе уже собранных данных."
                    ),
                }
            )
            try:
                synth_out, _ = call_openrouter_with_usage(model, working_messages)
                end_text = _extract_tag(synth_out or "", ("END_RESPONSE", "END_RESPONCE"))
                reply = end_text if end_text is not None else _strip_end_response_tags(synth_out or "")
                if reply and not _looks_like_leaked_tool_tag(reply, tool_tags):
                    return redact_secrets(reply, extra_secrets=_cached_secret_values())
            except Exception as err:
                log_structured("AgentLoop", "soft_deadline_error", user_id=str(user_id), error=str(err))
            return "Достигнут лимит шагов/бюджета на один ответ. Попробуй уточнить запрос или сузить период."

        _prune_lambda_loop_context(
            working_messages,
            threshold_tokens=compact_threshold,
            last_prompt_tokens=last_prompt_tokens,
            last_sent_chars=last_sent_chars,
            cpt=cpt,
        )
        sent_chars = sum(measure_content_chars_safe(m.get("content")) for m in working_messages)
        try:
            raw_output, usage = call_openrouter_with_usage(
                model,
                working_messages,
                video_fallback_content=video_fallback_content if step == 1 else None,
            )
        except Exception as err:
            return (
                f"OpenRouter вернул ошибку ({err}) для модели `{model}`.\n"
                f"Подробности в CloudWatch Logs. Сменить модель: /model <model_id>"
            )

        pt = int((usage or {}).get("prompt_tokens") or 0)
        ct = int((usage or {}).get("completion_tokens") or 0)
        cached_pt = int(((usage or {}).get("prompt_tokens_details") or {}).get("cached_tokens") or 0)
        turn_billable_tokens += max(0, pt - cached_pt) + ct
        if pt > 0:
            last_prompt_tokens = pt
            last_sent_chars = sent_chars
            cpt = _clamp_cpt(sent_chars / pt)
            if step == 1 and not media_attachments and origin == "user":
                update_conversation_token_stats(user_id, chat_id, conv_id, pt, sent_chars)

        if not raw_output:
            return "OpenRouter вернул пустой ответ. Попробуй ещё раз или смени модель через /model."

        last_raw_output = raw_output

        # Ищем вызов любого из инструментов (включая варианты с пробелами < MEMORY_TOOL > и незакрытые теги)
        matched_tag = None
        matched_body = None
        for tname in tool_tags:
            block = _extract_tool_block(raw_output, tname)
            if block is not None:
                matched_tag = tname
                matched_body = block
                break

        if matched_tag is not None:
            raw_body_str = str(matched_body or "")
            try:
                canonical_body = json.dumps(json.loads(raw_body_str), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
            except Exception:
                canonical_body = re.sub(r"\s+", "", raw_body_str)
            tool_sig = f"{matched_tag}:{hashlib.sha256(canonical_body.encode('utf-8')).hexdigest()}"
            if tool_sig == last_tool_sig:
                same_tool_repeat_count += 1
            else:
                last_tool_sig = tool_sig
                same_tool_repeat_count = 1

            working_messages.append({"role": "assistant", "content": raw_output})
            if same_tool_repeat_count >= 3:
                log_structured("AgentLoop", "repeated_tool_loop_guard", user_id=str(user_id), step=step, tag=matched_tag)
                working_messages.append(
                    {
                        "role": "user",
                        "content": (
                            f"Ты 3 раза подряд вызвал один и тот же инструмент `{matched_tag}` с одинаковыми аргументами. "
                            f"Останови цикл и сразу дай честный итоговый ответ внутри <END_RESPONSE>...</END_RESPONSE> на основе уже полученных данных."
                        ),
                    }
                )
                continue
            try:
                spec = json.loads(matched_body)
            except json.JSONDecodeError as err:
                tool_result = {"ok": False, "error": f"Невалидный JSON внутри <{matched_tag}>: {err}"}
            else:
                if matched_tag == "MEMORY_TOOL":
                    tool_result = execute_memory_tool(
                        table=table,
                        user_id=user_id,
                        chat_id=chat_id,
                        spec=spec,
                        llm_call_fn=call_openrouter_once,
                        active_conv_id=conv_id or DEFAULT_CONV_ID,
                    )
                elif matched_tag == "EVENT_TOOL":
                    tool_result = execute_event_tool(
                        table=table,
                        user_id=user_id,
                        chat_id=chat_id,
                        spec=spec,
                        origin=origin,
                        sqs_client=sqs_client,
                    )
                elif matched_tag == "TELETHON_TOOL":
                    req_op = str(spec.get("op") or spec.get("action") or "").strip().lower()
                    if req_op == "poll" and poll_dispatched_this_turn:
                        tool_result = {
                            "ok": True,
                            "skipped": True,
                            "note": "Поллинг Telethon уже запускался в этом ходе — не вызывай poll повторно, сразу читай архив через MEMORY_TOOL (get_by_date с временем YYYY-MM-DDTHH:MM или get_recent с hours).",
                        }
                    else:
                        if req_op == "poll":
                            poll_dispatched_this_turn = True
                        wait_s = min(int(spec.get("wait_seconds") or 12), 20)
                        tool_result = dispatch_telethon_action(
                            table=table,
                            user_id=user_id,
                            spec=spec,
                            yolo_mode=yolo_mode,
                            approval_fn=None,
                            wait_seconds=wait_s,
                            sqs_client=sqs_client,
                        )
                elif matched_tag == "GOOGLE_TOOL":
                    tool_result = execute_google_tool(
                        user_id=user_id,
                        spec=spec,
                        get_secret_fn=get_secret,
                        yolo_mode=yolo_mode,
                        approval_fn=None,
                    )
                elif matched_tag == "MCP_TOOL":
                    tool_result = execute_mcp_tool(
                        table=table,
                        user_id=user_id,
                        spec=spec,
                        get_secret_fn=get_secret,
                        yolo_mode=yolo_mode,
                        approval_fn=None,
                    )
                elif matched_tag == "HTTP_REQUEST":
                    tool_result = execute_http_request(spec)
                elif matched_tag == "RUN_ECS":
                    uprof = get_user_profile(user_id)
                    if not uprof or uprof.get("role") != "admin":
                        tool_result = {"queued": False, "error": "Запуск ECS-контейнера разрешён только администратору."}
                    else:
                        prompt_for_ecs = str(spec.get("prompt") or "").strip()
                        if not prompt_for_ecs:
                            tool_result = {"queued": False, "error": "Поле 'prompt' внутри RUN_ECS пустое."}
                        else:
                            tool_result = enqueue_ecs_job(
                                user_id,
                                chat_id,
                                sender_name,
                                prompt_for_ecs,
                                conv_id=conv_id,
                                media_meta=media_attachments,
                            )
                        end_text = _extract_tag(raw_output, ("END_RESPONSE", "END_RESPONCE"))
                        if end_text is not None:
                            return redact_secrets(end_text, extra_secrets=_cached_secret_values())
                else:
                    tool_result = {"ok": False, "error": f"Неизвестный тег {matched_tag}"}

            # Если при YOLO=OFF инструмент потребовал подтверждения кнопками -> ставим PENDING_ACTION и уведомляем
            if isinstance(tool_result, dict) and tool_result.get("needs_approval"):
                tool_result = queue_pending_action_for_approval(
                    user_id=user_id,
                    chat_id=chat_id,
                    action_type=tool_result["action_type"],
                    action_spec=tool_result["action_spec"],
                    summary=tool_result.get("summary") or matched_tag,
                )

            safe_result = sanitize_tool_output(
                matched_tag,
                tool_result,
                extra_secrets=_cached_secret_values(),
                user_id=user_id,
            )
            working_messages.append(
                {
                    "role": "user",
                    "content": (
                        f"[РЕЗУЛЬТАТ {matched_tag}]\n"
                        f"{json.dumps(safe_result, ensure_ascii=False)[:14000]}\n\n"
                        f"Проанализируй ответ. Если нужны ещё действия — вызови следующий инструмент, "
                        f"иначе дай финальный ответ строго внутри <END_RESPONSE>...</END_RESPONSE>."
                    ),
                }
            )
            continue

        # Анти-утечка: не выпускаем в Telegram сырой/незавершённый тег инструмента
        if _looks_like_leaked_tool_tag(raw_output, tool_tags) and step < MAX_AGENT_STEPS:
            log_structured("AgentLoop", "leaked_tool_tag_retry", user_id=str(user_id), step=step)
            working_messages.append({"role": "assistant", "content": raw_output})
            working_messages.append(
                {
                    "role": "user",
                    "content": (
                        "Ты вывел некорректный/незавершённый тег инструмента без валидного JSON. "
                        "Пиши тег строго без пробелов внутри скобок (например, <MEMORY_TOOL>{\"action\":\"...\"}</MEMORY_TOOL>) "
                        "либо дай готовый ответ пользователю внутри <END_RESPONSE>...</END_RESPONSE>."
                    ),
                }
            )
            continue

        end_text = _extract_tag(raw_output, ("END_RESPONSE", "END_RESPONCE"))
        final_reply = end_text if end_text is not None else _strip_end_response_tags(raw_output)
        return redact_secrets(final_reply, extra_secrets=_cached_secret_values())

    fallback = _extract_tag(last_raw_output, ("END_RESPONSE", "END_RESPONCE"))
    if fallback:
        return redact_secrets(fallback, extra_secrets=_cached_secret_values())
    if _looks_like_leaked_tool_tag(last_raw_output, tool_tags):
        return f"Достигнут лимит шагов агента ({MAX_AGENT_STEPS}) при вызове инструментов. Уточни запрос или сузь период/диалог."
    return redact_secrets(
        f"Достигнут лимит шагов ({MAX_AGENT_STEPS}). Последний вывод:\n{_strip_end_response_tags(last_raw_output)}",
        extra_secrets=_cached_secret_values(),
    )


# =============================================================================
# 8. TELEGRAM BOT API + ОБРАБОТКА INLINE-КНОПОК И СОБЫТИЙ EVENTBRIDGE
# =============================================================================
def _telegram_api_call(method, payload):
    token_param = os.environ.get("TELEGRAM_TOKEN_PARAM", "/local-cloud-bot/telegram-bot-token")
    token = get_secret(token_param)
    url = f"https://api.telegram.org/bot{token}/{method}"
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")

    request = urllib.request.Request(
        url=url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=8) as response:
            return response.read().decode("utf-8")
    except urllib.error.HTTPError as err:
        error_body = err.read().decode("utf-8", errors="replace")
        log_structured("Telegram", "api_error", method=method, status=err.code, body=error_body[:300])
        raise


def send_telegram_message(chat_id, text, reply_markup=None, parse_mode=None):
    raw_text = str(text or "")
    # Явный parse_mode (например, HTML из интерактивных UI-панелей) отправляем без перекодировки
    if parse_mode is not None:
        safe_text = raw_text if len(raw_text) <= 4000 else raw_text[:3997] + "..."
        payload = {"chat_id": chat_id, "text": safe_text}
        if reply_markup:
            payload["reply_markup"] = reply_markup
        if parse_mode and str(parse_mode).upper() != "PLAIN":
            payload["parse_mode"] = parse_mode
        return _telegram_api_call("sendMessage", payload)

    # Для всех ответов агента, дайджестов и событий: Markdown -> нативный Telegram HTML + умная разбивка на чанки
    chunks = prepare_telegram_html_chunks(raw_text)
    last_resp = None
    total = len(chunks)
    for idx, (html_part, plain_part) in enumerate(chunks):
        is_last = idx == total - 1
        if html_part:
            payload = {"chat_id": chat_id, "text": html_part, "parse_mode": "HTML"}
            if is_last and reply_markup:
                payload["reply_markup"] = reply_markup
            try:
                last_resp = _telegram_api_call("sendMessage", payload)
                continue
            except urllib.error.HTTPError as err:
                if err.code != 400:
                    raise
                log_structured("TelegramFormat", "html_fallback_plain", chat_id=str(chat_id), chunk=idx + 1)

        fallback_payload = {"chat_id": chat_id, "text": plain_part[:4000]}
        if is_last and reply_markup:
            fallback_payload["reply_markup"] = reply_markup
        last_resp = _telegram_api_call("sendMessage", fallback_payload)
    return last_resp


def edit_telegram_message(chat_id, message_id, text, reply_markup=None, parse_mode=None):
    safe_text = text if len(text) <= 4000 else text[:3997] + "..."
    payload = {"chat_id": chat_id, "message_id": message_id, "text": safe_text}
    if reply_markup:
        payload["reply_markup"] = reply_markup
    if parse_mode:
        payload["parse_mode"] = parse_mode
    try:
        return _telegram_api_call("editMessageText", payload)
    except urllib.error.HTTPError as err:
        if err.code == 400:
            return None
        return send_telegram_message(chat_id, safe_text, reply_markup=reply_markup, parse_mode=parse_mode)
    except Exception:
        return send_telegram_message(chat_id, safe_text, reply_markup=reply_markup, parse_mode=parse_mode)


def _render_panel(chat_id, text, reply_markup, message_id=None, parse_mode="HTML"):
    if message_id:
        return edit_telegram_message(chat_id, message_id, text, reply_markup=reply_markup, parse_mode=parse_mode)
    return send_telegram_message(chat_id, text, reply_markup=reply_markup, parse_mode=parse_mode)


def sync_bot_commands():
    _telegram_api_call("setMyCommands", {"commands": BOT_COMMANDS})
    _telegram_api_call("setChatMenuButton", {"menu_button": {"type": "commands"}})
    log_structured("Telegram", "commands_synced", count=len(BOT_COMMANDS))


def _safe_answer_callback_query(cb_id, text):
    if not cb_id:
        return
    try:
        _telegram_api_call("answerCallbackQuery", {"callback_query_id": cb_id, "text": text[:180]})
    except Exception:
        pass


def _get_active_chat_usage_snapshot(user_id, chat_id):
    active_conv = get_active_conv_id(user_id, chat_id)
    meta = get_conversation_meta(user_id, chat_id, active_conv) or {}
    title = meta.get("title") or ("Основной чат" if active_conv == DEFAULT_CONV_ID else active_conv)
    summary = (meta.get("summary") or "").strip()
    pairs = _query_uncompacted_messages(
        user_id, chat_id, active_conv, compacted_before_sk=(meta.get("compacted_before_sk") or "").strip()
    )
    chars_now = len(SYSTEM_PROMPT) + len(summary) + sum(len(str(m["content"])) for _, m in pairs)
    est_tok, cpt = _estimate_conversation_tokens(chars_now, meta)
    return {
        "conv_id": active_conv,
        "title": title,
        "msg_count": len(pairs),
        "est_tokens": est_tok,
        "cpt": cpt,
        "has_summary": bool(summary),
    }


def _build_chats_panel(user_id, chat_id, notice=""):
    active_id = get_active_conv_id(user_id, chat_id)
    convs = list_conversations(user_id, chat_id, limit=10)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""

    lines = [f"{notice_block}💬 <b>Твои чаты</b> <i>(каждый изолирован в DynamoDB)</i>:\n"]
    buttons = []
    for c in convs:
        cid = c.get("conv_id") or DEFAULT_CONV_ID
        title = (c.get("title") or ("Основной чат" if cid == DEFAULT_CONV_ID else cid))[:38]
        marker = "👉" if cid == active_id else "•"
        compact_badge = " 🗜" if c.get("summary") else ""
        updated = (c.get("updated_at") or "")[:10]
        date_str = f" <i>({updated})</i>" if updated else ""
        lines.append(f"{marker} <code>{html.escape(cid)}</code> — {html.escape(title)}{compact_badge}{date_str}")
        btn_prefix = "✅ " if cid == active_id else "💬 "
        buttons.append([{"text": f"{btn_prefix}{title[:28]} ({cid})", "callback_data": f"switch_conv:{cid}"}])

    buttons.append([
        {"text": "➕ Новый чат", "callback_data": "ui:new_conv"},
        {"text": "⬅️ Меню", "callback_data": "ui:menu"},
    ])
    lines.append("\n<i>Свой заголовок: <code>/new Название темы</code></i>")
    return "\n".join(lines), {"inline_keyboard": buttons}


def _menu_panel_for(user_id, chat_id, notice=""):
    return build_main_menu_panel(
        table=get_memory_table(),
        user_id=user_id,
        chat_id=chat_id,
        snap=_get_active_chat_usage_snapshot(user_id, chat_id),
        model=get_chat_model(user_id, chat_id),
        compact_tok=get_chat_compact_tokens(user_id, chat_id),
        notice=notice,
    )


def _memory_panel_for(user_id, chat_id, notice=""):
    return build_memory_panel(
        table=get_memory_table(),
        user_id=user_id,
        chat_id=chat_id,
        snap=_get_active_chat_usage_snapshot(user_id, chat_id),
        compact_tok=get_chat_compact_tokens(user_id, chat_id),
        keep_tail_fn=keep_tail_tokens_for_window,
        notice=notice,
    )


def _is_in_quiet_hours(quiet_hours_str, tz_name):
    s = str(quiet_hours_str or "").strip()
    m = re.fullmatch(r"(\d{1,2}):(\d{2})\s*-\s*(\d{1,2}):(\d{2})", s)
    if not m:
        return False
    h1, m1, h2, m2 = map(int, m.groups())
    now = datetime.now(timezone.utc)
    if ZoneInfo is not None:
        try:
            now = now.astimezone(ZoneInfo(tz_name))
        except Exception:
            pass
    cur = now.hour * 60 + now.minute
    start = h1 * 60 + m1
    end = h2 * 60 + m2
    if start <= end:
        return start <= cur < end
    return cur >= start or cur < end


def _collect_google_digest_context(user_id, prefs, tz_name, now_utc, is_incremental=False, origin="scheduler"):
    """
    Собирает компактный и защищённый контекст Google для дайджеста:
      - Calendar (сегодня + завтра) + активные Tasks: если include_google_calendar=True
        (в after_poll служит анти-дубль контекстом, чтобы агент не создавал повторных встреч/задач).
      - Gmail (непрочитанные без промо/соцсетей, только From/Subject/Snippet): если include_google_gmail=True
        и ТОЛЬКО для плановых/ручных сводок (НЕ на каждый 30-минутный after_poll!), с курсором last_gmail_digest_ts.
    Всё содержимое оборачивается через wrap_untrusted_text (защита от prompt injection).
    """
    want_cal = bool(prefs.get("include_google_calendar", True))
    want_gmail = bool(prefs.get("include_google_gmail", True)) and (not is_incremental)
    empty_res = {
        "blocks": [],
        "calendar_count": 0,
        "tasks_count": 0,
        "gmail_count": 0,
        "gmail_checked": False,
    }
    if not (want_cal or want_gmail):
        return empty_res

    try:
        g_status = get_google_status(user_id, get_secret)
        if not g_status.get("connected"):
            return empty_res
    except Exception as err:
        log_structured("DigestGoogle", "status_error", user_id=str(user_id), error=str(err))
        return empty_res

    blocks = []
    cal_count = 0
    tasks_count = 0
    gmail_count = 0
    gmail_checked = False

    if want_cal:
        cal_start_dt = now_utc
        if ZoneInfo is not None and tz_name:
            try:
                loc_now = now_utc.astimezone(ZoneInfo(str(tz_name)))
                cal_start_dt = loc_now.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
            except Exception:
                cal_start_dt = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
        else:
            cal_start_dt = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)
        cal_end_dt = cal_start_dt + timedelta(hours=48)

        cal_lines = []
        try:
            cal_res = execute_google_tool(
                user_id,
                {
                    "action": "gcal_list_events",
                    "time_min": cal_start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "time_max": cal_end_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "max_results": 20,
                },
                get_secret_fn=get_secret,
                yolo_mode=True,
            )
            if cal_res.get("ok"):
                for ev in (cal_res.get("events") or [])[:20]:
                    s_ts = str(ev.get("start") or "")[:16].replace("T", " ")
                    e_ts = str(ev.get("end") or "")[11:16] if "T" in str(ev.get("end") or "") else ""
                    title = str(ev.get("summary") or "(без названия)")[:120]
                    loc = f" | {str(ev.get('location'))[:60]}" if ev.get("location") else ""
                    time_part = f"{s_ts}-{e_ts}" if e_ts else s_ts
                    cal_lines.append(f"- [{time_part}] {title}{loc}")
                cal_count = len(cal_lines)
        except Exception as err:
            log_structured("DigestGoogle", "calendar_error", user_id=str(user_id), error=str(err))

        task_lines = []
        try:
            t_res = execute_google_tool(
                user_id,
                {"action": "gtasks_list", "show_completed": False},
                get_secret_fn=get_secret,
                yolo_mode=True,
            )
            if t_res.get("ok"):
                if isinstance(t_res.get("tasks"), list):
                    raw_tasks = t_res["tasks"]
                elif isinstance(t_res.get("data"), dict):
                    raw_tasks = t_res["data"].get("items") or []
                else:
                    raw_tasks = []
                for tk in raw_tasks[:20]:
                    if str(tk.get("status") or "").lower() == "completed":
                        continue
                    t_title = str(tk.get("title") or "").strip()[:120]
                    if not t_title:
                        continue
                    due = str(tk.get("due") or "")[:10]
                    due_s = f" (до {due})" if due else ""
                    task_lines.append(f"- [ ] {t_title}{due_s}")
                tasks_count = len(task_lines)
        except Exception as err:
            log_structured("DigestGoogle", "tasks_error", user_id=str(user_id), error=str(err))

        if cal_lines or task_lines:
            ct_parts = []
            if cal_lines:
                ct_parts.append("GOOGLE CALENDAR (сегодня и завтра):\n" + "\n".join(cal_lines))
            if task_lines:
                ct_parts.append("GOOGLE TASKS (активные задачи):\n" + "\n".join(task_lines))
            blocks.append(
                wrap_untrusted_text(
                    "\n\n".join(ct_parts)[:5000],
                    source="google_calendar_tasks",
                    user_id=user_id,
                )
            )

    if want_gmail:
        gmail_checked = True
        base_q = "is:unread -category:promotions -category:social -in:spam -in:trash"
        last_ts = int(prefs.get("last_gmail_digest_ts") or 0)
        now_epoch = int(now_utc.timestamp())
        if origin != "manual_trigger" and last_ts > 0 and (now_epoch - last_ts) <= 7 * 86400:
            q_str = f"{base_q} after:{last_ts}"
        else:
            q_str = f"{base_q} newer_than:1d"
        try:
            gm_res = execute_google_tool(
                user_id,
                {"action": "gmail_list", "q": q_str, "max_results": 12},
                get_secret_fn=get_secret,
                yolo_mode=True,
            )
            if gm_res.get("ok"):
                gm_lines = []
                for m in (gm_res.get("messages") or [])[:12]:
                    frm = str(m.get("from") or "?")[:90]
                    subj = str(m.get("subject") or "(без темы)")[:140]
                    dt_s = str(m.get("date") or "")[:32]
                    snip = str(m.get("snippet") or "").replace("\n", " ")[:200]
                    gm_lines.append(f"- [{dt_s}] От: {frm} | Тема: {subj} | Фрагмент: {snip}")
                gmail_count = len(gm_lines)
                if gm_lines:
                    blocks.append(
                        wrap_untrusted_text(
                            "GMAIL (свежие непрочитанные письма без рассылок):\n" + "\n".join(gm_lines)[:6000],
                            source="gmail_digest",
                            user_id=user_id,
                        )
                    )
        except Exception as err:
            log_structured("DigestGoogle", "gmail_error", user_id=str(user_id), error=str(err))

    log_structured(
        "DigestGoogle",
        "collected",
        user_id=str(user_id),
        origin=origin,
        calendar=cal_count,
        tasks=tasks_count,
        gmail=gmail_count,
    )
    return {
        "blocks": blocks,
        "calendar_count": cal_count,
        "tasks_count": tasks_count,
        "gmail_count": gmail_count,
        "gmail_checked": gmail_checked,
    }


def process_scheduled_event(envelope):
    """
    Обрабатывает событие из EventBridge Scheduler или ручной триггер (origin='scheduler'|'manual_trigger').
    Соблюдает тихий режим: если новостей нет или тихие часы (для планового запуска) — пишет лог в CloudWatch и молчит.
    """
    table = get_memory_table()
    user_id = str(envelope.get("user_id") or "").strip()
    event_id = str(envelope.get("event_id") or "event")
    event_type = str(envelope.get("event_type") or "agent_task").strip().lower()
    origin = str(envelope.get("origin") or "scheduler")
    chat_id = envelope.get("chat_id") or get_user_chat_id(table, user_id)

    if not user_id or not chat_id:
        log_structured("ScheduledEvent", "invalid_envelope", envelope=envelope)
        return

    if get_user_profile(user_id) is None:
        log_structured("ScheduledEvent", "unauthorized_user", user_id=user_id, event_id=event_id)
        return

    cfg = get_user_config(table, user_id)
    prefs = get_digest_prefs(table, user_id)
    log_structured("ScheduledEvent", "start", user_id=user_id, event_id=event_id, event_type=event_type, origin=origin)

    # 1) Событие дайджеста (инкрементальный after_poll по курсору last_digest_at или плановый/ручной за 24ч)
    if event_type == "digest":
        if origin != "manual_trigger" and _is_in_quiet_hours(prefs.get("quiet_hours"), cfg["timezone"]):
            log_structured("Digest", "skipped_quiet_hours", user_id=user_id, quiet_hours=prefs.get("quiet_hours"))
            return

        now_utc = datetime.now(timezone.utc)
        now_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        now_epoch = int(now_utc.timestamp())
        is_incremental = origin == "telethon_after_poll"
        proactive_scope = str(prefs.get("proactive_scope") or "all").strip().lower()
        last_cursor_raw = str(prefs.get("last_digest_at") or "").strip()

        if is_incremental:
            window_start_dt = now_utc - timedelta(hours=2)
            if last_cursor_raw:
                try:
                    parsed_c = datetime.fromisoformat(last_cursor_raw.replace("Z", "+00:00"))
                    if parsed_c.tzinfo is None:
                        parsed_c = parsed_c.replace(tzinfo=timezone.utc)
                    parsed_c = parsed_c.astimezone(timezone.utc)
                    # Берём строго со следующей микросекунды после последнего обработанного сообщения (не старше 48ч)
                    if (now_utc - parsed_c) <= timedelta(hours=48) and parsed_c < now_utc:
                        window_start_dt = parsed_c + timedelta(microseconds=1)
                except ValueError:
                    pass
        else:
            window_start_dt = now_utc - timedelta(hours=24)

        window_start_iso = window_start_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        query_spec = {
            "action": "get_by_date",
            "date_from": window_start_iso,
            "date_to": now_iso,
            "source": "telethon",
            "raw": True,
            "limit": 200,
        }
        if is_incremental and proactive_scope in ("dms_and_vip", "vip_only"):
            query_spec["scope"] = proactive_scope

        slice_res = execute_memory_tool(
            table=table,
            user_id=user_id,
            chat_id=chat_id,
            spec=query_spec,
            llm_call_fn=call_openrouter_once,
        )
        content = (slice_res.get("content") or "").strip()
        incoming_cnt = int(slice_res.get("incoming_count") or 0)
        newest_msg_at = str(slice_res.get("newest_msg_at") or "").strip()
        next_cursor_iso = newest_msg_at or now_iso

        # Для after_poll выходим сразу, если нет новых входящих Telegram (Google Calendar сам по себе не будит 30-мин полл!)
        if is_incremental and (not content or incoming_cnt == 0):
            log_structured(
                "Digest",
                "empty_no_notify",
                user_id=user_id,
                origin=origin,
                incoming_count=incoming_cnt,
            )
            if newest_msg_at:
                update_digest_prefs(table, user_id, {"last_digest_at": newest_msg_at})
            mark_event_run(table, user_id, event_id, status="EMPTY", details=f"incoming={incoming_cnt}", origin=origin)
            return

        # Подтягиваем Google Calendar + Tasks (и Gmail для плановой/ручной сводки), защищённые через safeguards
        google_ctx = _collect_google_digest_context(
            user_id=user_id,
            prefs=prefs,
            tz_name=cfg.get("timezone") or "Europe/Kyiv",
            now_utc=now_utc,
            is_incremental=is_incremental,
            origin=origin,
        )
        has_google_data = bool(google_ctx.get("blocks"))

        if not content and not has_google_data:
            log_structured(
                "Digest",
                "empty_no_notify",
                user_id=user_id,
                origin=origin,
                incoming_count=incoming_cnt,
            )
            if origin == "manual_trigger":
                send_telegram_message(chat_id, "📰 За последние 24 часа новых сообщений в Telegram и событий в Google нет.")
            mark_event_run(table, user_id, event_id, status="EMPTY", details=f"incoming={incoming_cnt}", origin=origin)
            return

        bg_model = cfg.get("background_model") or cfg.get("compact_model") or DEFAULT_COMPACT_MODEL
        yolo = get_chat_yolo(user_id, chat_id)
        local_now_str = now_utc.strftime("%Y-%m-%d %H:%M UTC")
        if ZoneInfo is not None:
            try:
                local_now_str = now_utc.astimezone(ZoneInfo(cfg["timezone"])).strftime(f"%Y-%m-%d %H:%M ({cfg['timezone']})")
            except Exception:
                pass

        proactive_hint = (
            "Если в новых входящих есть конкретное полезное действие (создать задачу в Google Tasks, "
            "событие в Calendar, черновик/письмо в Gmail, ответ в Telegram или напоминание), добавь в самом конце "
            "JSON-блок <PROACTIVE_ACTIONS>[...]</PROACTIVE_ACTIONS>, где каждый элемент имеет поля "
            '{"action_type": "telethon_tool|google_tool|event_tool", "summary": "...", "spec": {...}}.\n'
            "ВАЖНО: если ниже передан список текущих событий Google Calendar / Google Tasks, "
            "НИКОГДА не предлагай и не создавай дубликаты уже существующих встреч или задач!\n"
            "Примеры spec:\n"
            '- Google Tasks: {"action": "gtasks_create", "title": "...", "notes": "...", "due": "YYYY-MM-DD"}\n'
            '- Google Calendar: {"action": "gcal_create_event", "summary": "...", "start": "YYYY-MM-DDTHH:MM:SS+02:00", "end": "..."}\n'
            '- Gmail черновик: {"action": "gmail_draft", "to": "...", "subject": "...", "body": "..."}\n'
            '- Ответ в Telegram: {"action": "send_message", "peer": "<dialog_id>", "text": "..."}'
            if prefs.get("proactive_enabled", True)
            else ""
        )
        mode_instruction = (
            "РЕЖИМ: инкрементальная проверка ТОЛЬКО новых сообщений Telegram с последнего поллинга "
            "(Google Calendar/Tasks ниже даны только как контекст, чтобы не создавать дубликаты — сами по себе не пересказывай их, если нет новых событий в чатах). "
            "Пиши пользователю ТОЛЬКО если есть действительно полезная/срочная информация, договорённость, дедлайн, "
            "вопрос, требующий реакции, или сработало правило пользователя. "
            "Обычную болтовню, мемы, спам и сообщения, на которые пользователь ('Я') УЖЕ САМ ответил в этом же окне — "
            "игнорируй и верни строго одно слово NO_DIGEST."
            if is_incremental
            else (
                "РЕЖИМ: сводка за последние 24 часа (переписки Telegram + Google Calendar/Tasks + важные непрочитанные Gmail, если переданы). "
                "Кратко сгруппируй: 📅 Календарь и задачи (если есть), ✉️ Важное в Gmail (игнорируй рассылки/уведомления), 💬 Главное из Telegram. "
                "Если ничего важного нет — ответь строго словом NO_DIGEST."
            )
        )

        user_payload_blocks = []
        if content:
            user_payload_blocks.append(
                wrap_untrusted_text(content[-24000:], source="telegram_digest", user_id=user_id)
            )
        user_payload_blocks.extend(google_ctx.get("blocks") or [])

        prompt_msgs = [
            {
                "role": "system",
                "content": (
                    f"Ты — личный ассистент, анализирующий входящие сообщения Telegram и контекст Google.\n"
                    f"Текущее время: {local_now_str}.\n"
                    f"{mode_instruction}\n"
                    f"Стиль: {prefs.get('digest_style')}.\n"
                    f"VIP-контакты: {prefs.get('vip_dialogs')}.\n"
                    f"Особые правила реакции пользователя: {prefs.get('custom_instructions') or 'нет (стандартно: дедлайны, встречи, важные вопросы в ЛС и VIP)'}.\n"
                    f"{ANTI_INJECTION_SYSTEM_RULE}\n"
                    f"{proactive_hint}"
                ),
            },
            {
                "role": "user",
                "content": "\n\n".join(user_payload_blocks),
            },
        ]
        try:
            raw_digest = call_openrouter_once(bg_model, prompt_msgs)
        except Exception as err:
            log_structured("Digest", "llm_error", user_id=user_id, model=bg_model, error=str(err))
            mark_event_run(table, user_id, event_id, status="ERROR", details=str(err)[:200], origin=origin)
            return

        cursor_patch = {"last_digest_at": next_cursor_iso}
        if google_ctx.get("gmail_checked"):
            cursor_patch["last_gmail_digest_ts"] = now_epoch

        stripped_upper = (raw_digest or "").strip().upper()
        if not raw_digest or stripped_upper == "NO_DIGEST" or (len(stripped_upper) <= 40 and "NO_DIGEST" in stripped_upper):
            log_structured("Digest", "no_relevant_items", user_id=user_id, origin=origin, incoming_count=incoming_cnt)
            update_digest_prefs(table, user_id, cursor_patch)
            if origin == "manual_trigger":
                send_telegram_message(chat_id, "📰 Важных событий за последние 24 часа не обнаружено.")
            mark_event_run(table, user_id, event_id, status="NO_RELEVANT", origin=origin)
            return

        actions_block = _extract_tool_block(raw_digest, "PROACTIVE_ACTIONS") or _extract_tag(raw_digest, ("PROACTIVE_ACTIONS",))
        clean_digest = re.sub(
            r"<\s*PROACTIVE_ACTIONS\s*>.*?<\s*/\s*PROACTIVE_ACTIONS\s*>",
            "",
            raw_digest,
            flags=re.DOTALL | re.IGNORECASE,
        ).strip()
        clean_digest = re.sub(r"<\s*PROACTIVE_ACTIONS\s*>.*$", "", clean_digest, flags=re.DOTALL | re.IGNORECASE).strip()

        header_prefix = "⚡ **Новое важное после поллинга:**" if is_incremental else "📰 **Персонализированный дайджест:**"
        if clean_digest:
            send_telegram_message(chat_id, f"{header_prefix}\n\n{clean_digest}")

        # Обработка предложенных проактивных действий:
        # Внешние отправки/удаления из фонового дайджеста ВСЕГДА идут через кнопку подтверждения (защита от prompt injection в группах).
        if actions_block and prefs.get("proactive_enabled", True):
            try:
                actions = json.loads(_strip_code_fence(actions_block))
                if isinstance(actions, list):
                    for act in actions[:5]:
                        atype = str(act.get("action_type") or "")
                        aspec = act.get("spec") or {}
                        asum = str(act.get("summary") or atype)
                        if yolo and not is_high_risk_proactive_action(atype, aspec):
                            exec_res = _execute_confirmed_pending_action(user_id, chat_id, atype, aspec)
                            log_structured("ProactiveYOLO", "executed", user_id=user_id, action_type=atype, ok=exec_res.get("ok"))
                        else:
                            if yolo and is_high_risk_proactive_action(atype, aspec):
                                log_structured("SecurityGuard", "proactive_high_risk_gated", user_id=user_id, action_type=atype)
                            queue_pending_action_for_approval(user_id, chat_id, atype, aspec, f"[Дайджест / защита] {asum}")
            except Exception as perr:
                log_structured("Digest", "proactive_parse_error", user_id=user_id, error=str(perr))

        update_digest_prefs(table, user_id, cursor_patch)
        mark_event_run(
            table,
            user_id,
            event_id,
            status="OK",
            details=(
                f"sent len={len(clean_digest)}, incoming={incoming_cnt}, "
                f"gcal={google_ctx['calendar_count']}, gtasks={google_ctx['tasks_count']}, gmail={google_ctx['gmail_count']}"
            ),
            origin=origin,
        )
        return

    # 2) Произвольное событие агента (`agent_task`)
    task_prompt = str(envelope.get("prompt") or "").strip()
    if not task_prompt:
        log_structured("ScheduledEvent", "empty_prompt", user_id=user_id, event_id=event_id)
        return

    mode = str(envelope.get("mode") or "lambda").lower()
    if mode == "ecs":
        queued = enqueue_ecs_job(user_id, chat_id, f"event:{event_id}", task_prompt, conv_id=DEFAULT_CONV_ID)
        mark_event_run(table, user_id, event_id, status="QUEUED_ECS", details=queued["job_id"], origin=origin)
        return

    op_id = f"ev-{event_id}-{uuid.uuid4().hex[:6]}"
    notify_only = bool(envelope.get("notify_only_if_relevant", True))
    event_prompt = (
        f"[СРАБОТАЛО СОБЫТИЕ '{event_id}' (origin={origin})]\n"
        f"Инструкция: {task_prompt}\n\n"
        + (
            "Если ничего важного не произошло и уведомлять пользователя не о чем — верни строго <END_RESPONSE>NO_ACTION</END_RESPONSE>."
            if notify_only
            else ""
        )
    )
    reply_text = run_agent_loop(
        user_id=user_id,
        chat_id=chat_id,
        sender_name=f"event:{event_id}",
        history=[{"role": "user", "content": event_prompt}],
        summary="",
        conv_id=DEFAULT_CONV_ID,
        origin="scheduler" if origin == "scheduler" else "manual_trigger",
        op_id=op_id,
    )
    if notify_only and reply_text.strip().upper() in ("NO_ACTION", "[SILENT]", "NONE", ""):
        log_structured("ScheduledEvent", "silent_no_action", user_id=user_id, event_id=event_id)
        mark_event_run(table, user_id, event_id, status="NO_ACTION", origin=origin)
        return

    send_telegram_message(chat_id, f"📅 Событие `{event_id}`:\n\n{reply_text}")
    mark_event_run(table, user_id, event_id, status="OK", details=f"sent len={len(reply_text)}", origin=origin)


def send_mobile_auth_link(user_id, chat_id, target, role="friend"):
    """Генерирует одноразовую HTTPS-ссылку (10 мин) для подключения Telegram или Google прямо с телефона -> AWS SSM."""
    base_url = (os.environ.get("PUBLIC_BASE_URL") or "").strip().rstrip("/")
    if not base_url:
        send_telegram_message(chat_id, "⚠️ PUBLIC_BASE_URL не задан в переменных окружения Lambda.")
        return

    table = get_memory_table()
    if target == "telethon":
        token = create_auth_token(table, user_id, chat_id, purpose="telethon_login", role=role)
        url = f"{base_url}/auth/telethon?t={token}"
        label = "🔑 Подключить Telegram (ссылка на 10 мин)"
        text = (
            "📡 <b>Подключение личного Telegram с телефона</b>\n\n"
            "Нажми кнопку ниже — откроется защищённая HTTPS-страница твоей AWS Lambda.\n"
            "• Номер, код и 2FA не попадают в историю этого чата.\n"
            "• Облачная сессия сохранится напрямую в AWS SSM (<code>SecureString</code>).\n"
            "• Ссылка одноразовая и действует <b>10 минут</b>."
        )
    elif target == "google":
        token = create_auth_token(table, user_id, chat_id, purpose="google_oauth", role=role)
        url = f"{base_url}/oauth/google/start?t={token}"
        label = "🔗 Войти в Google (ссылка на 10 мин)"
        text = (
            "🌐 <b>Подключение Google APIs с телефона</b>\n\n"
            "Нажми кнопку ниже — выберешь нужные сервисы и войдёшь в Google в браузере телефона.\n"
            "• <code>refresh_token</code> сохранится напрямую в AWS SSM (<code>SecureString</code>).\n"
            "• Ссылка одноразовая и действует <b>10 минут</b>."
        )
    else:
        return

    send_telegram_message(
        chat_id,
        text,
        reply_markup={"inline_keyboard": [[{"text": label, "url": url}]]},
        parse_mode="HTML",
    )


def _toggle_telethon_dialog_pref(table, user_id, target, list_kind):
    """
    Переключает диалог в vip_dialogs ('vip') или ignored_dialogs ('ignore') с взаимоисключением:
    добавление в VIP автоматически убирает из Игнора и наоборот.
    Возвращает (added: bool, display_label: str, notice_text: str).
    """
    raw = str(target or "").strip()
    if not raw:
        return False, "", "Укажи ID или название диалога."

    # Пытаемся сопоставить с известным CURSOR#* для красивого названия и единого dialog_id
    dlgs = execute_memory_tool(table, user_id, user_id, {"action": "list_dialogs", "query": raw, "limit": 5})
    matched = None
    for d in (dlgs.get("dialogs") or []):
        if str(d.get("dialog_id") or "") == raw:
            matched = d
            break
    if matched is None and (dlgs.get("dialogs") or []):
        matched = dlgs["dialogs"][0]

    canonical_id = str(matched["dialog_id"]) if matched else raw
    display_label = str(matched.get("title") or canonical_id)[:45] if matched else raw[:45]

    # Все возможные алиасы этого диалога, которые могли быть добавлены вручную раньше
    aliases = {raw.lower(), canonical_id.lower()}
    if matched:
        if matched.get("title"):
            aliases.add(str(matched["title"]).strip().lower())
        if matched.get("username"):
            u = str(matched["username"]).strip().lower().lstrip("@")
            aliases.add(u)
            aliases.add(f"@{u}")

    prefs = get_digest_prefs(table, user_id)
    vips = [str(x) for x in (prefs.get("vip_dialogs") or []) if str(x).strip()]
    igns = [str(x) for x in (prefs.get("ignored_dialogs") or []) if str(x).strip()]

    def _present(lst):
        return any(str(x).strip().lower() in aliases for x in lst)

    def _remove(lst):
        return [x for x in lst if str(x).strip().lower() not in aliases]

    if list_kind == "vip":
        if _present(vips):
            vips = _remove(vips)
            update_digest_prefs(table, user_id, {"vip_dialogs": vips})
            return False, display_label, f"Убран из ⭐ VIP: {display_label}"
        vips.append(canonical_id)
        igns = _remove(igns)
        update_digest_prefs(table, user_id, {"vip_dialogs": vips, "ignored_dialogs": igns})
        return True, display_label, f"Добавлен в ⭐ VIP: {display_label}"

    # list_kind == "ignore"
    if _present(igns):
        igns = _remove(igns)
        update_digest_prefs(table, user_id, {"ignored_dialogs": igns})
        return False, display_label, f"Убран из 🚫 игнора: {display_label}"
    igns.append(canonical_id)
    vips = _remove(vips)
    update_digest_prefs(table, user_id, {"ignored_dialogs": igns, "vip_dialogs": vips})
    return True, display_label, f"Добавлен в 🚫 игнор: {display_label}"


def _toggle_telethon_summary_dialog(table, user_id, target):
    """
    Включает/выключает диалог в бэкфиле и чанковом саммари-индексе пользователя.
    Работает одинаково корректно для групп/каналов и ЛС (как в режиме «Все ЛС ВКЛ», так и «ВЫКЛ»).
    """
    raw = str(target or "").strip()
    if not raw:
        return False, "", "Укажи ID или название диалога."

    matched = None
    try:
        cur_resp = table.get_item(Key={"pk": f"TG_INBOX#{user_id}", "sk": f"CURSOR#{raw}"})
        if cur_resp.get("Item"):
            it = cur_resp["Item"]
            matched = {
                "dialog_id": str(it.get("dialog_id") or raw),
                "title": str(it.get("dialog_title") or raw),
                "type": str(it.get("dialog_type") or "dm"),
                "username": str(it.get("username") or ""),
            }
    except Exception:
        matched = None

    if matched is None:
        dlgs = execute_memory_tool(table, user_id, user_id, {"action": "list_dialogs", "query": raw, "limit": 5})
        for d in (dlgs.get("dialogs") or []):
            if str(d.get("dialog_id") or "") == raw:
                matched = d
                break
        if matched is None and (dlgs.get("dialogs") or []):
            matched = dlgs["dialogs"][0]

    canonical_id = str(matched["dialog_id"]) if matched else raw
    display_label = str(matched.get("title") or canonical_id)[:45] if matched else raw[:45]
    dtype = str(matched.get("type") or "group").strip().lower() if matched else "group"
    uname = str(matched.get("username") or "").strip() if matched else ""

    aliases = {raw.lower(), canonical_id.lower()}
    if display_label:
        aliases.add(display_label.strip().lower())
    if matched and matched.get("title"):
        aliases.add(str(matched["title"]).strip().lower())
    if uname:
        u = uname.lstrip("@").lower()
        aliases.add(u)
        aliases.add(f"@{u}")

    prefs = get_digest_prefs(table, user_id)
    inc_dms = bool(prefs.get("summary_include_dms", True))
    sum_dlgs = [str(x) for x in (prefs.get("summary_dialogs") or []) if str(x).strip()]
    sum_excl = [str(x) for x in (prefs.get("summary_excluded_dialogs") or []) if str(x).strip()]
    igns = [str(x) for x in (prefs.get("ignored_dialogs") or []) if str(x).strip()]

    def _remove(lst):
        return [x for x in lst if str(x).strip().lower() not in aliases]

    currently_selected = is_dialog_selected_for_summary(canonical_id, dtype, display_label, uname, prefs)
    if currently_selected:
        sum_dlgs = _remove(sum_dlgs)
        sum_excl = _remove(sum_excl)
        if dtype == "dm" and inc_dms:
            sum_excl.append(canonical_id)
        update_digest_prefs(
            table,
            user_id,
            {"summary_dialogs": sum_dlgs, "summary_excluded_dialogs": sum_excl},
        )
        return False, display_label, f"Убран из саммари: {display_label}"

    sum_dlgs = _remove(sum_dlgs)
    sum_excl = _remove(sum_excl)
    igns = _remove(igns)
    if not (dtype == "dm" and inc_dms):
        sum_dlgs.append(canonical_id)
    update_digest_prefs(
        table,
        user_id,
        {
            "summary_dialogs": sum_dlgs,
            "summary_excluded_dialogs": sum_excl,
            "ignored_dialogs": igns,
        },
    )
    return True, display_label, f"Выбран для саммари: {display_label}"


def _ensure_user_telethon_poll_schedule(table, user_id, chat_id):
    """Если у пользователя ещё не включён telethon-poll, автоматически включает его (30m) для самовосстановления бэкфила."""
    try:
        evs = list_user_events(table, user_id)
        poll_ev = next((e for e in evs if str(e.get("event_id") or "") == TELETHON_POLL_EVENT_ID), None)
        if poll_ev and poll_ev.get("enabled"):
            return False
        res = upsert_user_event(
            table=table,
            user_id=user_id,
            chat_id=chat_id,
            event_id=TELETHON_POLL_EVENT_ID,
            event_type="telethon_poll",
            schedule="30m",
            title="Telethon Polling",
            enabled=True,
        )
        return bool(res.get("ok"))
    except Exception:
        return False


def handle_callback_query(callback_query):
    cb_id = callback_query.get("id")
    sender = callback_query.get("from") or {}
    user_id = sender.get("id")
    cb_data = callback_query.get("data") or ""
    msg = callback_query.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id")
    msg_id = msg.get("message_id")

    profile = get_user_profile(user_id) if user_id is not None else None
    if profile is None:
        _safe_answer_callback_query(cb_id, "Нет доступа.")
        return

    if ":" not in cb_data:
        _safe_answer_callback_query(cb_id, "Неизвестное действие.")
        return

    table = get_memory_table()
    action, arg = cb_data.split(":", 1)

    # 0) Одноразовые мобильные ссылки для входа в Telethon / Google прямо в AWS SSM
    if action == "auth_link" and chat_id and arg in ("telethon", "google"):
        _safe_answer_callback_query(cb_id, "Создаю одноразовую ссылку...")
        send_mobile_auth_link(user_id, chat_id, arg, role=profile.get("role", "friend"))
        return

    # 1) Навигация по UI-панелям
    if action == "ui" and chat_id:
        if arg == "menu":
            text, kb = _menu_panel_for(user_id, chat_id)
            _safe_answer_callback_query(cb_id, "Панель обновлена")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "chats":
            text, kb = _build_chats_panel(user_id, chat_id)
            _safe_answer_callback_query(cb_id, "Чаты")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "model":
            text, kb = build_model_panel(
                table,
                user_id,
                chat_id,
                get_chat_model(user_id, chat_id),
                is_admin=(profile.get("role") == "admin"),
            )
            _safe_answer_callback_query(cb_id, "Модели")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "yolo":
            text, kb = build_yolo_panel(table, user_id, chat_id)
            _safe_answer_callback_query(cb_id, "Режим YOLO")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg in ("context", "memory"):
            text, kb = _memory_panel_for(user_id, chat_id)
            _safe_answer_callback_query(cb_id, "Память и токены")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "events":
            text, kb = build_events_panel(table, user_id)
            _safe_answer_callback_query(cb_id, "События")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "telethon":
            text, kb = build_telethon_panel(table, user_id)
            _safe_answer_callback_query(cb_id, "Telethon")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "tg_archive":
            text, kb = build_telethon_archive_panel(table, user_id)
            _safe_answer_callback_query(cb_id, "Архив и саммари")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "digest":
            text, kb = build_digest_panel(table, user_id)
            _safe_answer_callback_query(cb_id, "Дайджест")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "dg_time":
            text, kb = build_digest_time_panel(table, user_id)
            _safe_answer_callback_query(cb_id, "Время сводки")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "google":
            text, kb = build_google_panel(user_id, get_secret)
            _safe_answer_callback_query(cb_id, "Google APIs")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "mcp":
            text, kb = build_mcp_panel(table, user_id)
            _safe_answer_callback_query(cb_id, "MCP")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "new_conv":
            conv = create_conversation(user_id, chat_id)
            text, kb = _menu_panel_for(user_id, chat_id, notice=f"✨ Создан новый чат {conv['conv_id']} (контекст чистый).")
            _safe_answer_callback_query(cb_id, f"Новый чат {conv['conv_id']}")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "compact":
            conv_id = get_active_conv_id(user_id, chat_id)
            _, _, stats = load_conversation_context(user_id, chat_id, conv_id=conv_id, force_compact=True)
            notice = (
                f"🗜 Чат {conv_id} сжат: ~{stats['tokens_before']:,} -> ~{stats['tokens_after']:,} токенов."
                if stats["compacted"]
                else f"ℹ️ Чат {conv_id} пока короткий ({stats['msg_count']} сообщ.)."
            )
            text, kb = _memory_panel_for(user_id, chat_id, notice=notice)
            _safe_answer_callback_query(cb_id, "Готово")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return

    # 2) Глобальный YOLO
    if action == "set_yolo" and chat_id:
        if arg == "toggle_menu":
            new_val = not get_chat_yolo(user_id, chat_id)
            set_chat_yolo(user_id, chat_id, new_val)
            label = "⚡ Глобальный YOLO ВКЛ" if new_val else "🔒 Глобальный YOLO ВЫКЛ"
            text, kb = _menu_panel_for(user_id, chat_id, notice=label)
            _safe_answer_callback_query(cb_id, label)
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg in ("on", "off"):
            new_val = arg == "on"
            set_chat_yolo(user_id, chat_id, new_val)
            label = "⚡ Глобальный YOLO ВКЛ" if new_val else "🔒 Глобальный YOLO ВЫКЛ"
            text, kb = build_yolo_panel(table, user_id, chat_id, notice=label)
            _safe_answer_callback_query(cb_id, label)
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return

    # 3) Сброс глобальных моделей (только для администратора)
    if action == "set_model" and chat_id:
        is_admin = profile.get("role") == "admin"
        if not is_admin:
            text, kb = build_model_panel(
                table,
                user_id,
                chat_id,
                get_chat_model(user_id, chat_id),
                notice="🔒 Изменять модели может только администратор бота.",
                is_admin=False,
            )
            _safe_answer_callback_query(cb_id, "Только для администратора")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return
        if arg == "default":
            default_main = os.environ.get("OPENROUTER_MODEL", DEFAULT_MAIN_MODEL)
            set_global_model_config(table, main_model=default_main, updated_by=str(user_id))
            notice = f"♻️ Глобальная основная модель сброшена (для всех): {default_main}"
        elif arg == "compact_default":
            set_global_model_config(table, compact_model=DEFAULT_COMPACT_MODEL, updated_by=str(user_id))
            notice = f"♻️ Глобальная compact-модель сброшена (для всех): {DEFAULT_COMPACT_MODEL}"
        else:
            _safe_answer_callback_query(cb_id, "Используй /model <id>")
            return
        text, kb = build_model_panel(
            table,
            user_id,
            chat_id,
            get_chat_model(user_id, chat_id),
            notice=notice,
            is_admin=True,
        )
        _safe_answer_callback_query(cb_id, "Обновлено для всех")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    # 4) Память и окно компактизации
    if action == "set_ctx" and chat_id:
        parsed = parse_token_window(arg)
        if parsed is None or not (MIN_COMPACT_TOKENS <= parsed <= MAX_COMPACT_TOKENS):
            _safe_answer_callback_query(cb_id, "Некорректное окно.")
            return
        set_chat_compact_tokens(user_id, chat_id, parsed)
        short = format_tokens_short(parsed)
        text, kb = _memory_panel_for(user_id, chat_id, notice=f"✅ Порог компактизации: {parsed:,} ({short})")
        _safe_answer_callback_query(cb_id, f"Окно: {short}")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "set_mem" and chat_id:
        parts = arg.split(":")
        if len(parts) == 2 and parts[0] == "win" and parts[1].isdigit():
            val = max(MIN_WORKING_WINDOW_MESSAGES, min(int(parts[1]), MAX_WORKING_WINDOW_MESSAGES))
            update_user_config(table, user_id, {"working_window_messages": val})
            text, kb = _memory_panel_for(user_id, chat_id, notice=f"✅ Рабочее окно чата: {val} сообщений.")
            _safe_answer_callback_query(cb_id, f"Окно: {val}")
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return

    # 5) Чаты
    if action == "switch_conv" and arg and chat_id:
        target_id = arg.strip()
        meta = get_conversation_meta(user_id, chat_id, target_id)
        if meta is None and target_id != DEFAULT_CONV_ID:
            _safe_answer_callback_query(cb_id, "Чат не найден.")
            return
        set_active_conv_id(user_id, chat_id, target_id)
        title = (meta or {}).get("title") or ("Основной чат" if target_id == DEFAULT_CONV_ID else target_id)
        text, kb = _build_chats_panel(user_id, chat_id, notice=f"✅ Активный чат: {target_id} — {title}")
        _safe_answer_callback_query(cb_id, f"Чат: {title[:30]}")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    # 6) События (EventBridge Scheduler + Run Now)
    if action == "ev_tg_int" and chat_id:
        res = upsert_user_event(
            table=table,
            user_id=user_id,
            chat_id=chat_id,
            event_id=TELETHON_POLL_EVENT_ID,
            event_type="telethon_poll",
            schedule=arg,
            title="Telethon Polling",
            enabled=(arg.lower() != "off"),
        )
        notice = f"✅ Telethon poll: {arg}" if res.get("ok") else f"⚠️ {res.get('error')}"
        text, kb = build_events_panel(table, user_id, notice=notice)
        _safe_answer_callback_query(cb_id, f"Telethon: {arg}" if res.get("ok") else "Ошибка")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "ev_run" and chat_id:
        res = trigger_event_now(table, user_id, arg, chat_id=chat_id, sqs_client=sqs_client)
        notice = (
            f"▶️ Запущено событие '{arg}' (run_id={res.get('run_id')})."
            if res.get("ok")
            else f"⚠️ {res.get('error')}"
        )
        text, kb = build_events_panel(table, user_id, notice=notice)
        _safe_answer_callback_query(cb_id, "Запущено!" if res.get("ok") else "Ошибка")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "ev_toggle" and chat_id and ":" in arg:
        eid, flag = arg.rsplit(":", 1)
        res = toggle_user_event(table, user_id, eid, enabled=(flag == "1"))
        notice = f"✅ Событие '{eid}' {'включено' if flag == '1' else 'на паузе'}." if res.get("ok") else f"⚠️ {res.get('error')}"
        text, kb = build_events_panel(table, user_id, notice=notice)
        _safe_answer_callback_query(cb_id, "Обновлено")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "ev_del" and chat_id:
        res = delete_user_event(table, user_id, arg)
        notice = f"🗑 Событие '{arg}' удалено." if res.get("ok") else f"⚠️ {res.get('error')}"
        text, kb = build_events_panel(table, user_id, notice=notice)
        _safe_answer_callback_query(cb_id, "Удалено" if res.get("ok") else "Ошибка")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    # 7) Telethon и Дайджест настройки
    if action == "tg_pref" and chat_id and arg in ("include_dms", "include_groups", "include_channels"):
        prefs = get_digest_prefs(table, user_id)
        new_val = not bool(prefs.get(arg))
        update_digest_prefs(table, user_id, {arg: new_val})
        text, kb = build_telethon_panel(table, user_id, notice=f"✅ {arg} = {'ВКЛ' if new_val else 'ВЫКЛ'}")
        _safe_answer_callback_query(cb_id, "Обновлено")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "tg_dlgs" and chat_id:
        parts = arg.split(":")
        tab = parts[0] if parts else "group"
        page = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
        text, kb = build_telethon_dialogs_panel(table, user_id, filter_type=tab, page=page)
        _safe_answer_callback_query(cb_id, "Список диалогов")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action in ("tg_v", "tg_i") and chat_id:
        parts = arg.split(":")
        if len(parts) >= 3:
            did = parts[0]
            tab = parts[1]
            page = int(parts[2]) if parts[2].isdigit() else 0
            kind = "vip" if action == "tg_v" else "ignore"
            _, label, notice_txt = _toggle_telethon_dialog_pref(table, user_id, did, kind)
            text, kb = build_telethon_dialogs_panel(
                table,
                user_id,
                filter_type=tab,
                page=page,
                notice=f"✅ {notice_txt}",
            )
            _safe_answer_callback_query(cb_id, notice_txt[:60])
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return

    if action == "tg_pref_arc" and chat_id and arg in ("summary_include_dms", "auto_index_after_backfill"):
        prefs = get_digest_prefs(table, user_id)
        new_val = not bool(prefs.get(arg, True))
        update_digest_prefs(table, user_id, {arg: new_val})
        label = "Все ЛС для саммари" if arg == "summary_include_dms" else "Авто-саммари после бэкфила"
        text, kb = build_telethon_archive_panel(table, user_id, notice=f"✅ {label}: {'ВКЛ' if new_val else 'ВЫКЛ'}")
        _safe_answer_callback_query(cb_id, "Обновлено")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "tg_sum" and chat_id:
        parts = arg.split(":")
        tab = parts[0] if parts else "group"
        page = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
        text, kb = build_telethon_summary_picker_panel(table, user_id, filter_type=tab, page=page)
        _safe_answer_callback_query(cb_id, "Выбор для саммари")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "tg_s" and chat_id:
        parts = arg.split(":")
        if len(parts) >= 3:
            did = parts[0]
            tab = parts[1]
            page = int(parts[2]) if parts[2].isdigit() else 0
            _, _, notice_txt = _toggle_telethon_summary_dialog(table, user_id, did)
            text, kb = build_telethon_summary_picker_panel(
                table,
                user_id,
                filter_type=tab,
                page=page,
                notice=f"✅ {notice_txt}",
            )
            _safe_answer_callback_query(cb_id, notice_txt[:60])
            _render_panel(chat_id, text, kb, message_id=msg_id)
            return

    if action == "tg_sync" and chat_id:
        _safe_answer_callback_query(cb_id, "Загружаю список чатов из Telegram...")
        res = dispatch_telethon_action(
            table,
            user_id,
            {"op": "sync_dialogs", "limit": 200},
            wait_seconds=15,
            sqs_client=sqs_client,
        )
        if res.get("ok") and res.get("synced") is not None:
            notice = f"✅ Загружено диалогов: {res.get('synced')} (ЛС: {res.get('dms', 0)}, групп/каналов: {res.get('groups', 0)})."
        elif res.get("ok") and res.get("pending"):
            notice = "⏳ Список чатов подгружается в фоне — нажми «Обновить» через пару секунд."
        else:
            notice = f"⚠️ Не удалось загрузить чаты: {res.get('error') or res.get('reason') or 'проверь подключение Telethon'}"
        if arg in ("group", "dm", "sel"):
            text, kb = build_telethon_summary_picker_panel(table, user_id, filter_type=arg, page=0, notice=notice)
        else:
            text, kb = build_telethon_archive_panel(table, user_id, notice=notice)
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "tg_bf" and chat_id and arg in ("start", "cancel"):
        if arg == "start":
            prefs = get_digest_prefs(table, user_id)
            auto_idx = bool(prefs.get("auto_index_after_backfill", True))
            poll_created = _ensure_user_telethon_poll_schedule(table, user_id, chat_id)
            res = dispatch_telethon_action(
                table,
                user_id,
                {
                    "op": "backfill",
                    "action": "start",
                    "notify_chat_id": int(chat_id),
                    "auto_index": auto_idx,
                },
                wait_seconds=0,
                sqs_client=sqs_client,
            )
            if res.get("ok"):
                extra_poll = " (+ включён фоновый poll 30m)" if poll_created else ""
                extra_idx = " После него автоматически запустится саммари-индекс." if auto_idx else ""
                notice = f"🚀 Бэкфил запущен в фоне{extra_poll}!{extra_idx} Пришлю уведомление по завершении."
            else:
                notice = f"⚠️ Не удалось запустить бэкфил: {res.get('error')}"
            _safe_answer_callback_query(cb_id, "Бэкфил запущен!" if res.get("ok") else "Ошибка")
        else:
            res = dispatch_telethon_action(
                table,
                user_id,
                {"op": "backfill", "action": "cancel"},
                wait_seconds=10,
                sqs_client=sqs_client,
            )
            notice = "⏹ Бэкфил отменён." if res.get("ok") else f"⚠️ {res.get('error')}"
            _safe_answer_callback_query(cb_id, "Отменено" if res.get("ok") else "Ошибка")
        text, kb = build_telethon_archive_panel(table, user_id, notice=notice)
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "tg_idx" and chat_id and arg in ("start", "cancel"):
        if arg == "start":
            res = dispatch_telethon_action(
                table,
                user_id,
                {
                    "op": "build_index",
                    "action": "start",
                    "notify_chat_id": int(chat_id),
                },
                wait_seconds=0,
                sqs_client=sqs_client,
            )
            notice = (
                "🧠 Индексация саммари по выбранным диалогам запущена в фоне! Пришлю уведомление по готовности."
                if res.get("ok")
                else f"⚠️ Не удалось запустить индексацию: {res.get('error')}"
            )
            _safe_answer_callback_query(cb_id, "Индексация запущена!" if res.get("ok") else "Ошибка")
        else:
            res = dispatch_telethon_action(
                table,
                user_id,
                {"op": "build_index", "action": "cancel"},
                wait_seconds=10,
                sqs_client=sqs_client,
            )
            notice = "⏹ Индексация саммари отменена." if res.get("ok") else f"⚠️ {res.get('error')}"
            _safe_answer_callback_query(cb_id, "Отменено" if res.get("ok") else "Ошибка")
        text, kb = build_telethon_archive_panel(table, user_id, notice=notice)
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "dg_mode" and chat_id and arg in ("scheduled", "on_demand", "after_poll"):
        update_digest_prefs(table, user_id, {"digest_mode": arg})
        text, kb = build_digest_panel(table, user_id, notice=f"✅ Режим дайджеста: {arg}")
        _safe_answer_callback_query(cb_id, f"Режим: {arg}")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "dg_toggle" and chat_id and arg in ("proactive", "gcal", "gmail"):
        prefs = get_digest_prefs(table, user_id)
        toggle_map = {
            "proactive": ("proactive_enabled", "Проактивность"),
            "gcal": ("include_google_calendar", "Google Calendar + Tasks в сводке"),
            "gmail": ("include_google_gmail", "Gmail (важные непрочитанные) в сводке"),
        }
        pref_key, pref_label = toggle_map[arg]
        nv = not bool(prefs.get(pref_key, True))
        update_digest_prefs(table, user_id, {pref_key: nv})
        text, kb = build_digest_panel(table, user_id, notice=f"✅ {pref_label}: {'ВКЛ' if nv else 'ВЫКЛ'}")
        _safe_answer_callback_query(cb_id, "Обновлено")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "dg_scope" and chat_id and arg in ("all", "dms_and_vip", "vip_only"):
        scope_names = {"all": "Все (кроме игнора)", "dms_and_vip": "Только ЛС + VIP", "vip_only": "Только VIP"}
        update_digest_prefs(table, user_id, {"proactive_scope": arg})
        text, kb = build_digest_panel(table, user_id, notice=f"✅ Охват after_poll: {scope_names[arg]}")
        _safe_answer_callback_query(cb_id, f"Охват: {scope_names[arg]}")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "dg_time" and chat_id:
        ok_t, notice_t = _apply_digest_time_setting(table, user_id, chat_id, arg)
        text, kb = build_digest_time_panel(table, user_id, notice=notice_t)
        _safe_answer_callback_query(cb_id, "Расписание обновлено" if ok_t else "Ошибка")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    # 8) MCP-серверы
    if action == "mcp_toggle" and chat_id and ":" in arg:
        sid, flag = arg.rsplit(":", 1)
        res = toggle_mcp_server(table, user_id, sid, enabled=(flag == "1"))
        notice = f"✅ MCP '{sid}' {'включён' if flag == '1' else 'выключен'}." if res.get("ok") else f"⚠️ {res.get('error')}"
        text, kb = build_mcp_panel(table, user_id, notice=notice)
        _safe_answer_callback_query(cb_id, "Обновлено")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "mcp_refresh" and chat_id:
        res = refresh_mcp_tools(table, user_id, arg, get_secret_fn=get_secret)
        notice = (
            f"🔄 MCP '{arg}': доступно {res.get('visible', res.get('tools_count', 0))} тулов."
            if res.get("ok")
            else f"⚠️ {res.get('error')}"
        )
        text, kb = build_mcp_panel(table, user_id, notice=notice)
        _safe_answer_callback_query(cb_id, "Готово" if res.get("ok") else "Ошибка")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    if action == "mcp_del" and chat_id:
        delete_mcp_server(table, user_id, arg)
        text, kb = build_mcp_panel(table, user_id, notice=f"🗑 MCP '{arg}' удалён.")
        _safe_answer_callback_query(cb_id, "Удалён")
        _render_panel(chat_id, text, kb, message_id=msg_id)
        return

    # 9) Экстренная остановка в YOLO-режиме
    if action == "emergency_cancel" and arg:
        set_emergency_cancel(table, user_id, arg)
        _safe_answer_callback_query(cb_id, "🛑 Сигнал остановки отправлен")
        if chat_id:
            send_telegram_message(chat_id, f"🛑 Экстренная остановка запрошена для операции `{arg}`.")
        return

    # 10) Подтверждение / отмена отложенных действий (при YOLO=OFF)
    if action in ("exec_act", "drop_act") and arg:
        item = (table.get_item(Key={"pk": f"USER#{user_id}", "sk": f"PENDING_ACTION#{arg}"})).get("Item")
        if not item or item.get("status") != "PENDING":
            _safe_answer_callback_query(cb_id, "Запрос уже обработан или истёк.")
            return
        if action == "drop_act":
            table.update_item(
                Key={"pk": f"USER#{user_id}", "sk": f"PENDING_ACTION#{arg}"},
                UpdateExpression="SET #s = :st",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":st": "DROPPED"},
            )
            _safe_answer_callback_query(cb_id, "❌ Отменено")
            if chat_id:
                send_telegram_message(chat_id, f"❌ Действие `{arg}` отменено.")
            return

        table.update_item(
            Key={"pk": f"USER#{user_id}", "sk": f"PENDING_ACTION#{arg}"},
            UpdateExpression="SET #s = :st",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":st": "EXECUTED"},
        )
        _safe_answer_callback_query(cb_id, "⏳ Выполняю...")
        try:
            spec = json.loads(item.get("action_spec") or "{}")
            res = _execute_confirmed_pending_action(user_id, chat_id, item.get("action_type"), spec)
        except Exception as err:
            res = {"ok": False, "error": str(err)}
        if chat_id:
            status_line = "✅ Выполнено" if res.get("ok") else "⚠️ Ошибка"
            send_telegram_message(chat_id, f"{status_line} (`{arg}`):\n{json.dumps(res, ensure_ascii=False)[:2000]}")
        return

    # 11) Human-in-the-Loop подтверждения для ECS
    if action in ("approve", "deny") and arg:
        decision = "APPROVED" if action == "approve" else "DENIED"
        table.put_item(
            Item={
                "pk": f"USER#{user_id}",
                "sk": f"APPROVAL#{arg}",
                "req_id": arg,
                "user_id": str(user_id),
                "status": decision,
                "decided_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "expires_at": int(time.time()) + APPROVAL_TTL_SECONDS,
            }
        )
        label = "✅ Разрешено" if decision == "APPROVED" else "❌ Отменено"
        _safe_answer_callback_query(cb_id, label)
        if chat_id:
            send_telegram_message(chat_id, f"{label} (запрос `{arg}`). Передано агенту в ECS.")
        return

    _safe_answer_callback_query(cb_id, "Некорректная кнопка.")


# =============================================================================
# 9. СЛУЖЕБНЫЕ SLASH-КОМАНДЫ
# =============================================================================
def handle_model_command(user_id, chat_id, user_text, role="friend"):
    table = get_memory_table()
    parts = user_text.split()
    default_main = os.environ.get("OPENROUTER_MODEL", DEFAULT_MAIN_MODEL)
    is_admin = role == "admin"

    if len(parts) == 1:
        text, kb = build_model_panel(table, user_id, chat_id, get_chat_model(user_id, chat_id), is_admin=is_admin)
        _render_panel(chat_id, text, kb)
        return

    if not is_admin:
        text, kb = build_model_panel(
            table,
            user_id,
            chat_id,
            get_chat_model(user_id, chat_id),
            notice="🔒 Изменять модели может только администратор бота.",
            is_admin=False,
        )
        _render_panel(chat_id, text, kb)
        return

    if parts[1].lower() == "compact":
        if len(parts) < 3:
            text, kb = build_model_panel(table, user_id, chat_id, get_chat_model(user_id, chat_id), is_admin=True)
            _render_panel(chat_id, text, kb)
            return
        choice = parts[2].strip()
        target = DEFAULT_COMPACT_MODEL if choice.lower() in ("default", "reset") else choice
        set_global_model_config(table, compact_model=target, updated_by=str(user_id))
        text, kb = build_model_panel(
            table,
            user_id,
            chat_id,
            get_chat_model(user_id, chat_id),
            notice=f"✅ Глобальная compact-модель (для всех): {target}",
            is_admin=True,
        )
        _render_panel(chat_id, text, kb)
        return

    choice = parts[1].strip()
    target = default_main if choice.lower() in ("reset", "default") else choice
    set_global_model_config(table, main_model=target, updated_by=str(user_id))
    text, kb = build_model_panel(
        table,
        user_id,
        chat_id,
        target,
        notice=f"✅ Глобальная основная модель (для всех): {target}",
        is_admin=True,
    )
    _render_panel(chat_id, text, kb)


def handle_yolo_command(user_id, chat_id, user_text):
    table = get_memory_table()
    parts = user_text.split(maxsplit=1)
    current = get_chat_yolo(user_id, chat_id)

    if len(parts) == 1:
        text, kb = build_yolo_panel(table, user_id, chat_id)
        _render_panel(chat_id, text, kb)
        return

    arg = parts[1].strip().lower()
    if arg in ("on", "1", "true", "enable", "вкл"):
        new_value = True
    elif arg in ("off", "0", "false", "disable", "выкл", "reset"):
        new_value = False
    elif arg == "toggle":
        new_value = not current
    else:
        text, kb = build_yolo_panel(table, user_id, chat_id, notice="ℹ️ Используй /yolo on | off | toggle.")
        _render_panel(chat_id, text, kb)
        return

    set_chat_yolo(user_id, chat_id, new_value)
    notice = "⚡ Глобальный режим YOLO ВКЛЮЧЁН." if new_value else "🔒 Глобальный режим YOLO ВЫКЛЮЧЕН."
    text, kb = build_yolo_panel(table, user_id, chat_id, notice=notice)
    _render_panel(chat_id, text, kb)


def handle_memory_or_context_command(user_id, chat_id, user_text):
    table = get_memory_table()
    parts = user_text.split()
    if len(parts) == 1:
        text, kb = _memory_panel_for(user_id, chat_id)
        _render_panel(chat_id, text, kb)
        return

    sub = parts[1].lower()
    if sub in ("window", "win") and len(parts) >= 3 and parts[2].isdigit():
        val = max(MIN_WORKING_WINDOW_MESSAGES, min(int(parts[2]), MAX_WORKING_WINDOW_MESSAGES))
        update_user_config(table, user_id, {"working_window_messages": val})
        text, kb = _memory_panel_for(user_id, chat_id, notice=f"✅ Рабочее окно: {val} сообщений.")
        _render_panel(chat_id, text, kb)
        return
    if sub == "raw" and len(parts) >= 3 and parts[2].isdigit():
        val = max(15, min(int(parts[2]), 200))
        update_user_config(table, user_id, {"raw_retrieval_limit": val})
        text, kb = _memory_panel_for(user_id, chat_id, notice=f"✅ Лимит сырой выборки: {val} сообщений.")
        _render_panel(chat_id, text, kb)
        return
    if sub in ("reset", "default"):
        set_chat_compact_tokens(user_id, chat_id, CONTEXT_COMPACT_TOKENS)
        text, kb = _memory_panel_for(user_id, chat_id, notice=f"♻️ Порог сброшен: {format_tokens_short(CONTEXT_COMPACT_TOKENS)}")
        _render_panel(chat_id, text, kb)
        return

    parsed = parse_token_window(parts[1])
    if parsed is None or not (MIN_COMPACT_TOKENS <= parsed <= MAX_COMPACT_TOKENS):
        text, kb = _memory_panel_for(user_id, chat_id, notice="⚠️ Формат: /context 64k или /memory window 30 | raw 80.")
        _render_panel(chat_id, text, kb)
        return
    set_chat_compact_tokens(user_id, chat_id, parsed)
    text, kb = _memory_panel_for(user_id, chat_id, notice=f"✅ Порог компактизации: {parsed:,} ({format_tokens_short(parsed)})")
    _render_panel(chat_id, text, kb)


def handle_events_command(user_id, chat_id, user_text):
    table = get_memory_table()
    parts = user_text.split(maxsplit=2)
    if len(parts) == 1:
        text, kb = build_events_panel(table, user_id)
        _render_panel(chat_id, text, kb)
        return

    sub = parts[1].lower()
    if sub == "run" and len(parts) >= 3:
        res = trigger_event_now(table, user_id, parts[2].strip(), chat_id=chat_id, sqs_client=sqs_client)
        notice = f"▶️ Запущено '{parts[2].strip()}'" if res.get("ok") else f"⚠️ {res.get('error')}"
        text, kb = build_events_panel(table, user_id, notice=notice)
        _render_panel(chat_id, text, kb)
        return
    if sub in ("telethon", "poll") and len(parts) >= 3:
        iv = parts[2].strip()
        res = upsert_user_event(
            table, user_id, chat_id, TELETHON_POLL_EVENT_ID, "telethon_poll", iv, title="Telethon Polling", enabled=(iv.lower() != "off")
        )
        notice = f"✅ Telethon poll: {iv}" if res.get("ok") else f"⚠️ {res.get('error')}"
        text, kb = build_events_panel(table, user_id, notice=notice)
        _render_panel(chat_id, text, kb)
        return
    if sub == "tz" and len(parts) >= 3:
        tz = parts[2].strip()
        update_user_config(table, user_id, {"timezone": tz})
        text, kb = build_events_panel(table, user_id, notice=f"✅ Таймзона: {tz}")
        _render_panel(chat_id, text, kb)
        return

    text, kb = build_events_panel(table, user_id, notice="ℹ️ /events run <id> | /events poll 30m | /events tz Europe/Kyiv")
    _render_panel(chat_id, text, kb)


def handle_telethon_command(user_id, chat_id, user_text, role="friend"):
    table = get_memory_table()
    parts = user_text.split(maxsplit=2)
    if len(parts) == 1:
        text, kb = build_telethon_panel(table, user_id)
        _render_panel(chat_id, text, kb)
        return
    sub = parts[1].lower()
    if sub in ("login", "connect", "auth"):
        send_mobile_auth_link(user_id, chat_id, "telethon", role=role)
        return
    if sub in ("archive", "backfill", "index"):
        text, kb = build_telethon_archive_panel(table, user_id)
        _render_panel(chat_id, text, kb)
        return
    if sub == "summary":
        if len(parts) < 3:
            text, kb = build_telethon_summary_picker_panel(table, user_id, filter_type="group", page=0)
            _render_panel(chat_id, text, kb)
            return
        _, _, note = _toggle_telethon_summary_dialog(table, user_id, parts[2].strip())
        text, kb = build_telethon_archive_panel(table, user_id, notice=f"✅ {note}")
        _render_panel(chat_id, text, kb)
        return
    if sub == "sync":
        res = dispatch_telethon_action(table, user_id, {"op": "sync_dialogs", "limit": 200}, wait_seconds=15, sqs_client=sqs_client)
        note = (
            f"✅ Загружено диалогов: {res.get('synced')} (ЛС: {res.get('dms', 0)}, групп: {res.get('groups', 0)})."
            if res.get("ok") and res.get("synced") is not None
            else "⏳ Список чатов подгружается в фоне..."
        )
        text, kb = build_telethon_summary_picker_panel(table, user_id, filter_type="group", page=0, notice=note)
        _render_panel(chat_id, text, kb)
        return
    if sub in ("groups", "chats", "dialogs", "list"):
        tab = "dm" if sub == "chats" else "group"
        text, kb = build_telethon_dialogs_panel(table, user_id, filter_type=tab, page=0)
        _render_panel(chat_id, text, kb)
        return
    if sub == "vip":
        if len(parts) < 3:
            text, kb = build_telethon_dialogs_panel(table, user_id, filter_type="vip", page=0)
            _render_panel(chat_id, text, kb)
            return
        _, _, note = _toggle_telethon_dialog_pref(table, user_id, parts[2].strip(), "vip")
        text, kb = build_telethon_panel(table, user_id, notice=f"✅ {note}")
        _render_panel(chat_id, text, kb)
        return
    if sub in ("ignore", "ign"):
        if len(parts) < 3:
            text, kb = build_telethon_dialogs_panel(table, user_id, filter_type="ign", page=0)
            _render_panel(chat_id, text, kb)
            return
        _, _, note = _toggle_telethon_dialog_pref(table, user_id, parts[2].strip(), "ignore")
        text, kb = build_telethon_panel(table, user_id, notice=f"✅ {note}")
        _render_panel(chat_id, text, kb)
        return
    text, kb = build_telethon_panel(table, user_id)
    _render_panel(chat_id, text, kb)


def _apply_digest_time_setting(table, user_id, chat_id, raw_arg):
    """
    Парсит время ежедневной сводки ('09:00', '09:00,20:00', 'off', либо cron(...)/rate(...))
    и создаёт/обновляет расписание EventBridge Scheduler `event_id='digest'` в локальном часовом поясе пользователя.
    Возвращает (ok: bool, notice: str).
    """
    raw = str(raw_arg or "").strip()
    low = raw.lower()
    cfg = get_user_config(table, user_id)
    tz_name = cfg.get("timezone") or "Europe/Kyiv"

    if low in ("off", "none", "выкл", "disable", "stop"):
        existing_expr = "cron(0 9 * * ? *)"
        try:
            evs = list_user_events(table, user_id)
            ev = next((e for e in evs if str(e.get("event_id") or "") == "digest"), None)
            if ev and (ev.get("schedule_expr") or ev.get("schedule")):
                existing_expr = str(ev.get("schedule_expr") or ev.get("schedule"))
        except Exception:
            pass
        res = upsert_user_event(
            table=table,
            user_id=user_id,
            chat_id=chat_id,
            event_id="digest",
            event_type="digest",
            schedule=existing_expr,
            title="Ежедневная сводка",
            enabled=False,
        )
        if res.get("ok"):
            return True, "⏸ Плановая сводка по времени выключена."
        return False, f"⚠️ Не удалось выключить расписание: {res.get('error')}"

    # Если передан готовый cron(...) / rate(...) / 6h / 12h — пропускаем напрямую
    if low.startswith(("cron(", "rate(")) or re.fullmatch(r"\d+\s*(h|hr|hrs|hour|hours|d|day|days)", low):
        cron_expr = raw
        human = raw
    else:
        tokens = [t.strip() for t in re.split(r"[,\s;]+", raw) if t.strip()]
        if not tokens:
            return False, "⚠️ Укажи время, например: /digest time 09:00 или /digest time 09:00,20:00"
        parsed_times = []
        for tok in tokens:
            m = re.fullmatch(r"(\d{1,2})(?::(\d{2}))?", tok)
            if not m:
                return False, f"⚠️ Некорректное время '{tok}'. Формат: ЧЧ:ММ (например 09:00 или 09:00,20:00)."
            hh = int(m.group(1))
            mm = int(m.group(2)) if m.group(2) is not None else 0
            if not (0 <= hh <= 23 and 0 <= mm <= 59):
                return False, f"⚠️ Некорректное время '{tok}'. Часы 0-23, минуты 0-59."
            parsed_times.append((hh, mm))
        minutes_set = {mm for _, mm in parsed_times}
        if len(minutes_set) > 1:
            return (
                False,
                "⚠️ Для нескольких запусков в одном правиле минуты должны совпадать (например 09:00,20:00 или 08:30,20:30).",
            )
        mm_val = parsed_times[0][1]
        hours_sorted = sorted({hh for hh, _ in parsed_times})
        cron_expr = f"cron({mm_val} {','.join(str(h) for h in hours_sorted)} * * ? *)"
        human = ", ".join(f"{h:02d}:{mm_val:02d}" for h in hours_sorted)

    res = upsert_user_event(
        table=table,
        user_id=user_id,
        chat_id=chat_id,
        event_id="digest",
        event_type="digest",
        schedule=cron_expr,
        title="Ежедневная сводка",
        enabled=True,
    )
    if not res.get("ok"):
        return False, f"⚠️ {res.get('error')}"

    prefs = get_digest_prefs(table, user_id)
    if prefs.get("digest_mode") == "on_demand":
        update_digest_prefs(table, user_id, {"digest_mode": "scheduled"})
    return True, f"✅ Плановая сводка: ежедневно в {human} ({tz_name})."


def handle_digest_command(user_id, chat_id, user_text):
    table = get_memory_table()
    parts = user_text.split(maxsplit=2)
    if len(parts) == 1:
        text, kb = build_digest_panel(table, user_id)
        _render_panel(chat_id, text, kb)
        return
    sub = parts[1].lower()
    if sub in ("time", "at", "schedule", "время"):
        if len(parts) < 3:
            text, kb = build_digest_time_panel(table, user_id)
            _render_panel(chat_id, text, kb)
            return
        _, note = _apply_digest_time_setting(table, user_id, chat_id, parts[2].strip())
        text, kb = build_digest_panel(table, user_id, notice=note)
        _render_panel(chat_id, text, kb)
        return
    if sub == "quiet" and len(parts) >= 3:
        val = "" if parts[2].strip().lower() in ("off", "none") else parts[2].strip()
        update_digest_prefs(table, user_id, {"quiet_hours": val})
        text, kb = build_digest_panel(table, user_id, notice=f"✅ Тихие часы: {val or 'выкл'}")
        _render_panel(chat_id, text, kb)
        return
    if sub == "style" and len(parts) >= 3:
        update_digest_prefs(table, user_id, {"digest_style": parts[2].strip()[:200]})
        text, kb = build_digest_panel(table, user_id, notice="✅ Стиль дайджеста обновлён.")
        _render_panel(chat_id, text, kb)
        return
    if sub in ("rules", "rule", "instructions") and len(parts) >= 3:
        raw_rules = parts[2].strip()
        val = "" if raw_rules.lower() in ("off", "none", "clear", "reset") else raw_rules[:500]
        update_digest_prefs(table, user_id, {"custom_instructions": val})
        notice = "✅ Правила реакции обновлены." if val else "✅ Правила реакции сброшены на стандартные."
        text, kb = build_digest_panel(table, user_id, notice=notice)
        _render_panel(chat_id, text, kb)
        return
    if sub == "reset":
        update_digest_prefs(table, user_id, {"last_digest_at": "", "last_gmail_digest_ts": 0})
        text, kb = build_digest_panel(table, user_id, notice="✅ Курсоры дайджеста (Telegram и Gmail) сброшены.")
        _render_panel(chat_id, text, kb)
        return
    if sub == "now":
        trigger_event_now(table, user_id, "digest", chat_id=chat_id, sqs_client=sqs_client)
        text, kb = build_digest_panel(table, user_id, notice="▶️ Запущена сборка дайджеста.")
        _render_panel(chat_id, text, kb)
        return
    text, kb = build_digest_panel(table, user_id)
    _render_panel(chat_id, text, kb)


def handle_mcp_command(user_id, chat_id, user_text):
    table = get_memory_table()
    parts = user_text.split(maxsplit=2)
    if len(parts) == 1:
        text, kb = build_mcp_panel(table, user_id)
        _render_panel(chat_id, text, kb)
        return
    if parts[1].lower() == "add" and len(parts) >= 3:
        try:
            cfg = json.loads(parts[2])
            res = upsert_mcp_server(table, user_id, cfg)
            notice = f"✅ MCP '{res['server']['server_id']}' сохранён." if res.get("ok") else f"⚠️ {res.get('error')}"
        except json.JSONDecodeError as err:
            notice = f"⚠️ Невалидный JSON: {err}"
        text, kb = build_mcp_panel(table, user_id, notice=notice)
        _render_panel(chat_id, text, kb)
        return
    text, kb = build_mcp_panel(table, user_id)
    _render_panel(chat_id, text, kb)


def handle_admin_command(profile, chat_id, user_text):
    if profile["role"] != "admin":
        send_telegram_message(chat_id, "Эта команда доступна только администратору.")
        return

    parts = user_text.split()
    cmd = parts[0].lower().split("@", 1)[0]

    if cmd == "/sync_menu":
        sync_bot_commands()
        send_telegram_message(chat_id, f"✅ Меню slash-команд синхронизировано ({len(BOT_COMMANDS)} команд).")
        return
    if cmd == "/allow" and len(parts) >= 2 and parts[1].isdigit():
        allow_user(parts[1])
        send_telegram_message(chat_id, f"✅ Открыт полный доступ для USER#{parts[1]}.")
        return
    if cmd == "/revoke" and len(parts) >= 2 and parts[1].isdigit():
        revoke_user(parts[1])
        send_telegram_message(chat_id, f"🔒 Доступ для USER#{parts[1]} закрыт.")
        return
    send_telegram_message(chat_id, "Команды админа: /allow <id>, /revoke <id>, /sync_menu")


# =============================================================================
# 10. ГЛАВНЫЙ ОБРАБОТЧИК СООБЩЕНИЙ TELEGRAM (LAMBDA #1)
# =============================================================================
def process_telegram_update(update):
    if "callback_query" in update:
        handle_callback_query(update["callback_query"])
        return

    message = update.get("message")
    if not message:
        return

    chat_id = message["chat"]["id"]
    sender = message.get("from") or {}
    user_id = sender.get("id")
    sender_name = sender.get("first_name", "друг")
    message_id = message.get("message_id", int(time.time()))
    user_text = (message.get("text") or message.get("caption") or "").strip()
    media_attachments = extract_telegram_media(message)

    if user_id is None:
        return

    profile = get_user_profile(user_id)
    if profile is None:
        log_structured("Auth", "denied", user_id=str(user_id))
        send_telegram_message(
            chat_id,
            f"Доступ к боту закрыт.\nТвой Telegram User ID: {user_id}\n"
            f"Попроси владельца выполнить /allow {user_id}.",
        )
        return

    remember_user_chat_id(get_memory_table(), user_id, chat_id)

    if not user_text and not media_attachments:
        send_telegram_message(chat_id, "Поддерживаются текст, фото, изображения-документы, видео, кружочки и GIF.")
        return

    # Служебные slash-команды (только если без медиа или явно начинаются со слэша)
    first_token = user_text.split(maxsplit=1)[0].lower() if user_text else ""
    base_cmd = first_token.split("@", 1)[0]

    if base_cmd in ("/menu", "/start", "/help"):
        text, kb = _menu_panel_for(user_id, chat_id)
        _render_panel(chat_id, text, kb)
        return
    if base_cmd == "/whoami":
        cfg = get_user_config(get_memory_table(), user_id)
        yolo_label = "ВКЛ ⚡ (глобальный)" if get_chat_yolo(user_id, chat_id) else "ВЫКЛ 🔒"
        snap = _get_active_chat_usage_snapshot(user_id, chat_id)
        compact_tok = get_chat_compact_tokens(user_id, chat_id)
        status_html = (
            f"🪪 <b>Профиль и настройки</b>\n\n"
            f"• <b>User ID:</b> <code>{user_id}</code> ({html.escape(profile['role'])})\n"
            f"• <b>Активный чат:</b> <code>{html.escape(snap['conv_id'])}</code> ({html.escape(snap['title'][:45])})\n"
            f"• <b>Основная модель:</b> <code>{html.escape(get_chat_model(user_id, chat_id))}</code>\n"
            f"• <b>Compact-модель:</b> <code>{html.escape(cfg['compact_model'])}</code>\n"
            f"• <b>YOLO:</b> {yolo_label}\n"
            f"• <b>Telethon poll:</b> <code>{html.escape(str(cfg['telethon_poll_interval']))}</code> | 🕒 <code>{html.escape(cfg['timezone'])}</code>\n"
            f"• <b>Окно:</b> <code>{format_tokens_short(compact_tok)}</code> / {cfg['working_window_messages']} сообщ."
        )
        _render_panel(chat_id, status_html, {"inline_keyboard": [[{"text": "🎛 Панель управления", "callback_data": "ui:menu"}]]})
        return
    if base_cmd in ("/allow", "/revoke", "/sync_menu"):
        handle_admin_command(profile, chat_id, user_text)
        return
    if base_cmd == "/model":
        handle_model_command(user_id, chat_id, user_text, role=profile.get("role", "friend"))
        return
    if base_cmd == "/yolo" or user_text.lower() in ("yolo on", "yolo off", "yolo toggle", "yolo"):
        handle_yolo_command(user_id, chat_id, user_text)
        return
    if base_cmd in ("/context", "/ctx", "/window", "/memory"):
        handle_memory_or_context_command(user_id, chat_id, user_text)
        return
    if base_cmd == "/events":
        handle_events_command(user_id, chat_id, user_text)
        return
    if base_cmd == "/telethon":
        handle_telethon_command(user_id, chat_id, user_text, role=profile.get("role", "friend"))
        return
    if base_cmd == "/digest":
        handle_digest_command(user_id, chat_id, user_text)
        return
    if base_cmd == "/google":
        g_parts = user_text.split(maxsplit=1)
        if len(g_parts) > 1 and g_parts[1].strip().lower() in ("connect", "login", "auth"):
            send_mobile_auth_link(user_id, chat_id, "google", role=profile.get("role", "friend"))
            return
        text, kb = build_google_panel(user_id, get_secret)
        _render_panel(chat_id, text, kb)
        return
    if base_cmd == "/mcp":
        handle_mcp_command(user_id, chat_id, user_text)
        return
    if base_cmd in ("/new", "/new_chat", "/new_conversation"):
        parts = user_text.split(maxsplit=1)
        conv = create_conversation(user_id, chat_id, title=parts[1].strip() if len(parts) > 1 else "")
        text, kb = _menu_panel_for(user_id, chat_id, notice=f"✨ Создан новый чат {conv['conv_id']} — {conv['title']}")
        _render_panel(chat_id, text, kb)
        return
    if base_cmd in ("/chats", "/conversations", "/list"):
        text, kb = _build_chats_panel(user_id, chat_id)
        _render_panel(chat_id, text, kb)
        return
    if base_cmd in ("/chat", "/switch"):
        parts = user_text.split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip():
            text, kb = _build_chats_panel(user_id, chat_id)
            _render_panel(chat_id, text, kb)
            return
        tid = parts[1].strip()
        meta = get_conversation_meta(user_id, chat_id, tid)
        if meta is None and tid != DEFAULT_CONV_ID:
            text, kb = _build_chats_panel(user_id, chat_id, notice=f"⚠️ Чат {tid} не найден.")
            _render_panel(chat_id, text, kb)
            return
        set_active_conv_id(user_id, chat_id, tid)
        text, kb = _menu_panel_for(user_id, chat_id, notice=f"💬 Активный чат: {tid}")
        _render_panel(chat_id, text, kb)
        return
    if base_cmd == "/compact":
        conv_id = get_active_conv_id(user_id, chat_id)
        _, _, stats = load_conversation_context(user_id, chat_id, conv_id=conv_id, force_compact=True)
        notice = (
            f"🗜 Чат {conv_id} сжат: ~{stats['tokens_before']:,} -> ~{stats['tokens_after']:,} ток."
            if stats["compacted"]
            else f"ℹ️ Чат {conv_id} пока короткий ({stats['msg_count']} сообщ.)."
        )
        text, kb = _memory_panel_for(user_id, chat_id, notice=notice)
        _render_panel(chat_id, text, kb)
        return

    active_conv_id = get_active_conv_id(user_id, chat_id)
    media_marker = summarize_media_for_storage(media_attachments)
    stored_text = f"{media_marker} {user_text}".strip() if media_marker else user_text

    save_message(
        user_id=user_id,
        chat_id=chat_id,
        message_id=message_id,
        sender_name=sender_name,
        role="user",
        text=stored_text,
        conv_id=active_conv_id,
        media_meta=media_attachments or None,
    )

    if base_cmd == "/ecs":
        if profile.get("role") != "admin":
            send_telegram_message(chat_id, "🔒 Запуск задач в контейнере ECS доступен только администратору.")
            return
        parts = user_text.split(maxsplit=1)
        task_prompt = parts[1].strip() if len(parts) > 1 and parts[1].strip() else (
            "Проанализируй приложенный файл/медиа." if media_attachments else "ping"
        )
        queued = enqueue_ecs_job(
            user_id, chat_id, sender_name, task_prompt, conv_id=active_conv_id, media_meta=media_attachments or None
        )
        yolo = get_chat_yolo(user_id, chat_id)
        yolo_line = "\nРежим: ⚡ YOLO (автономно; экстренная отмена кнопкой)" if yolo else ""
        reply_text = (
            f"Задача отправлена в очередь ECS (SQS #2)!\n"
            f"Job ID: {queued['job_id']} | Чат: `{active_conv_id}`{yolo_line}\n"
            f"Логи: {queued['log_group']}"
        )
        kb = (
            {"inline_keyboard": [[{"text": "🛑 Экстренно остановить", "callback_data": f"emergency_cancel:{queued['job_id']}"}]]}
            if yolo
            else None
        )
        save_message(user_id, chat_id, f"{message_id}-reply", "assistant", "assistant", reply_text, conv_id=active_conv_id)
        send_telegram_message(chat_id, reply_text, reply_markup=kb)
        return

    summary, history, _ = load_conversation_context(user_id=user_id, chat_id=chat_id, conv_id=active_conv_id)
    reply_text = run_agent_loop(
        user_id=user_id,
        chat_id=chat_id,
        sender_name=sender_name,
        history=history,
        summary=summary,
        conv_id=active_conv_id,
        origin="user",
        media_attachments=media_attachments or None,
    )

    save_message(
        user_id=user_id,
        chat_id=chat_id,
        message_id=f"{message_id}-reply",
        sender_name="assistant",
        role="assistant",
        text=reply_text,
        conv_id=active_conv_id,
    )
    send_telegram_message(chat_id, reply_text)


def lambda_handler(event, context):
    """Точка входа Lambda #1 (триггер SQS FIFO #1 — Telegram Updates + EventBridge Scheduler)."""
    records = event.get("Records", [])
    log_structured("BotLambda", "batch_received", count=len(records))

    for record in records:
        raw_body = record.get("body", "")
        try:
            payload = json.loads(raw_body)
        except json.JSONDecodeError:
            log_structured("BotLambda", "invalid_json", body=raw_body[:200])
            continue
        if isinstance(payload, dict) and payload.get("source") == "eventbridge_scheduler":
            process_scheduled_event(payload)
        else:
            process_telegram_update(payload)

    return {"status": "ok", "processed": len(records)}


# =============================================================================
# 11. LAMBDA #3 — ECS DISPATCHER (SQS #2 -> FARGATE)
# =============================================================================
def ecs_dispatcher_handler(event, context):
    cluster = os.environ["ECS_CLUSTER"]
    task_def = os.environ["ECS_TASK_DEF"]
    subnet_id = os.environ["ECS_SUBNET_ID"]
    sg_id = os.environ["ECS_SG_ID"]
    container_name = os.environ.get("ECS_CONTAINER_NAME", "local-cloud-bot-container")
    table_name = os.environ["DYNAMODB_TABLE"]

    records = event.get("Records", [])
    log_structured("ECSDispatcher", "batch_received", count=len(records))

    for record in records:
        job = json.loads(record.get("body") or "{}")
        job_id = str(job["job_id"])
        user_id = str(job["user_id"])
        chat_id = str(job["chat_id"])
        conv_id = str(job.get("conv_id") or DEFAULT_CONV_ID)

        response = ecs_client.run_task(
            cluster=cluster,
            launchType="FARGATE",
            taskDefinition=task_def,
            networkConfiguration={
                "awsvpcConfiguration": {
                    "subnets": [subnet_id],
                    "securityGroups": [sg_id],
                    "assignPublicIp": "ENABLED",
                }
            },
            overrides={
                "containerOverrides": [
                    {
                        "name": container_name,
                        "environment": [
                            {"name": "JOB_ID", "value": job_id},
                            {"name": "OWNER_USER_ID", "value": user_id},
                            {"name": "CHAT_ID", "value": chat_id},
                            {"name": "CONV_ID", "value": conv_id},
                            {"name": "DYNAMODB_TABLE", "value": table_name},
                        ],
                    }
                ]
            },
        )
        failures = response.get("failures", [])
        if failures:
            raise RuntimeError(f"ECS не смог запустить job {job_id}: {failures}")

        task_arn = response["tasks"][0]["taskArn"]
        task_id = task_arn.rsplit("/", 1)[-1]
        log_structured("ECSDispatcher", "task_launched", job_id=job_id, task_id=task_id, user_id=user_id, conv_id=conv_id)

        get_memory_table().update_item(
            Key={"pk": f"USER#{user_id}", "sk": f"AGENT_JOB#{job_id}"},
            UpdateExpression="SET #s = :status, task_id = :tid, launched_at = :ts",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={
                ":status": "LAUNCHED",
                ":tid": task_id,
                ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
        )

    return {"status": "ok", "dispatched": len(records)}

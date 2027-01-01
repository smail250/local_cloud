import hashlib
import ipaddress
import json
import mimetypes
import os
import re
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

import boto3

from bot_lib.config_store import (
    DEFAULT_COMPACT_MODEL,
    DEFAULT_MAIN_MODEL,
    apply_openrouter_model_defaults,
    get_global_yolo,
    get_user_config,
    is_emergency_cancelled,
    log_structured,
)
from bot_lib.events_client import execute_event_tool
from bot_lib.google_client import execute_google_tool
from bot_lib.mcp_client import build_mcp_prompt_catalog, execute_mcp_tool
from bot_lib.media_utils import (
    build_multimodal_payload,
    download_telegram_file,
    is_video_unsupported_error,
    measure_content_chars_safe,
    replace_last_user_content,
)
from bot_lib.memory_tools import execute_memory_tool
from bot_lib.safeguards import (
    ANTI_INJECTION_SYSTEM_RULE,
    build_safe_shell_env,
    check_shell_command_safety,
    redact_secrets,
    sanitize_tool_output,
    validate_public_http_url,
)
from bot_lib.telethon_bridge import dispatch_telethon_action
from bot_lib.tg_markdown import prepare_telegram_html_chunks

# =============================================================================
# 1. НАСТРОЙКИ И КЛИЕНТЫ AWS (контейнер ECS Fargate, права из task_role_arn)
# =============================================================================
# Контейнер запускается диспетчером по задаче из SQS #2.
# Входящие порты в Security Group полностью закрыты (0 inbound) — всё общение
# с AWS, OpenRouter и Telegram идёт строго ИСХОДЯЩИМИ HTTPS-запросами.
AWS_REGION = os.environ.get("AWS_REGION", "eu-central-1")
DYNAMODB_TABLE = os.environ["DYNAMODB_TABLE"]
JOB_ID = os.environ["JOB_ID"]
OWNER_USER_ID = str(os.environ["OWNER_USER_ID"])
CHAT_ID = int(os.environ["CHAT_ID"])
CONV_ID = (os.environ.get("CONV_ID") or "").strip()
DEFAULT_CONV_ID = "default"

WORKSPACE_DIR = Path(os.environ.get("AGENT_WORKSPACE", "/workspace")).resolve()
MAX_AGENT_STEPS = int(os.environ.get("MAX_AGENT_STEPS", "80"))
APPROVAL_TIMEOUT_SEC = int(os.environ.get("APPROVAL_TIMEOUT_SEC", "300"))
REQUIRE_SHELL_APPROVAL = os.environ.get("REQUIRE_SHELL_APPROVAL", "true").lower() == "true"
DEFAULT_YOLO_MODE = os.environ.get("YOLO_MODE", "false").lower() == "true"
MAX_OUTPUT_CHARS = int(os.environ.get("MAX_OUTPUT_CHARS", "6000"))
CONTEXT_COMPACT_TOKENS = int(os.environ.get("CONTEXT_COMPACT_TOKENS", "128000"))
MIN_COMPACT_TOKENS = 4000
MAX_COMPACT_TOKENS = 1000000
DEFAULT_CHARS_PER_TOKEN = 3.0

ssm_client = boto3.client("ssm", region_name=AWS_REGION)
dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
table = dynamodb.Table(DYNAMODB_TABLE)

_secret_cache = {}


def _current_time_banner(tz_name="Europe/Kyiv"):
    """Возвращает текущую дату и время (UTC + локальная таймзона), чтобы агент не тратил шаг на команду `date`."""
    now_utc = datetime.now(timezone.utc)
    utc_str = now_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
    if ZoneInfo is not None:
        try:
            local_str = now_utc.astimezone(ZoneInfo(tz_name)).strftime("%Y-%m-%d %H:%M:%S %Z")
            return f"Текущее время: {utc_str} | Локальное ({tz_name}): {local_str}"
        except Exception:
            pass
    return f"Текущее время: {utc_str}"


# Схема инструментов в нативном формате OpenAI/OpenRouter Function Calling (`tools`).
# Модель вызывает их структурированно через JSON, а не руками в текстовых XML-тегах —
# это полностью исключает баги вроде оборванных тегов `< BROWSE R >` или незакрытого `<WRITE_FILE>`.
AGENT_TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "browser_action",
            "description": (
                "Управление встроенным headless-браузером Chromium (Playwright уже установлен и готов). "
                "Сессия браузера сохраняется между шагами."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["goto", "text", "links", "click", "fill", "wait", "screenshot"],
                        "description": (
                            "goto — открыть URL; text — прочитать видимый текст страницы; "
                            "links — получить список ссылок на странице; click — кликнуть по CSS-селектору; "
                            "fill — ввести текст в поле; wait — подождать загрузки JS; "
                            "screenshot — сохранить PNG-скриншот в /workspace."
                        ),
                    },
                    "url": {"type": "string", "description": "URL для action='goto'."},
                    "selector": {"type": "string", "description": "CSS-селектор для action='click' или 'fill'."},
                    "value": {"type": "string", "description": "Текст для action='fill'."},
                    "path": {
                        "type": "string",
                        "description": "Относительный путь для скриншота, например 'schedule.png' (для action='screenshot').",
                    },
                    "full_page": {
                        "type": "boolean",
                        "description": "Сделать скриншот всей страницы целиком (для action='screenshot').",
                    },
                    "wait_ms": {
                        "type": "integer",
                        "description": "Сколько миллисекунд подождать после загрузки/в action='wait' (до 10000).",
                    },
                    "require_approval": {
                        "type": "boolean",
                        "description": "True, если перед кликом/отправкой формы нужно запросить кнопки подтверждения у пользователя.",
                    },
                },
                "required": ["action"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "send_file",
            "description": "Отправить файл из /workspace (скриншот, отчёт, скрипт, CSV) прямо в чат пользователю в Telegram.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Относительный путь к файлу в /workspace, например 'schedule.png'."},
                    "caption": {"type": "string", "description": "Подпись к файлу в Telegram."},
                },
                "required": ["path"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "write_file",
            "description": "Создать или перезаписать текстовый файл внутри /workspace.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Относительный путь файла в /workspace."},
                    "content": {"type": "string", "description": "Содержимое файла."},
                },
                "required": ["path", "content"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Прочитать текстовый файл из /workspace.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Относительный путь файла в /workspace."},
                },
                "required": ["path"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_shell",
            "description": (
                "Выполнить shell-команду в /workspace. Перед запуском пользователь получит "
                "кнопки подтверждения в Telegram, поэтому используй только когда браузера и файловых инструментов недостаточно."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "cmd": {"type": "string", "description": "Команда bash для выполнения в /workspace."},
                    "reason": {"type": "string", "description": "Краткое понятное объяснение пользователю, зачем нужна команда."},
                },
                "required": ["cmd", "reason"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "ask_approval",
            "description": "Явно запросить разрешение пользователя кнопками [Разрешить / Отменить] перед важным шагом.",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {"type": "string", "description": "Понятное описание действия, на которое нужно согласие."},
                },
                "required": ["action"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "memory_tool",
            "description": (
                "Summary-first поиск по многолетнему архиву переписок Telegram (личные чаты и выбранные группы) и истории бота. "
                "ПЕРВЫМ ДЕЛОМ используй search_summaries или get_dialog_index (карта месяцев -> чанки с chunk_id, саммари и тегами), "
                "а затем читай оригиналы ИСКЛЮЧИТЕЛЬНО нужного чанка через get_chunk(dialog_id, chunk_id). "
                "get_by_date/get_recent используй только для самых свежих сообщений (последние часы/сегодня) или мелких чатов без индекса."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": [
                            "search_summaries",
                            "get_dialog_index",
                            "get_chunk",
                            "list_dialogs",
                            "get_by_date",
                            "get_recent",
                            "search",
                            "bot_history_query",
                        ],
                    },
                    "dialog_id": {"type": "string"},
                    "chunk_id": {"type": "string", "description": "ID чанка из get_dialog_index / search_summaries для точечного чтения оригиналов через get_chunk"},
                    "level": {"type": "string", "enum": ["auto", "months", "chunks"], "description": "Уровень индекса для get_dialog_index"},
                    "date_from": {"type": "string", "description": "YYYY-MM-DDTHH:MM, YYYY-MM-DD, YYYY-MM или YYYY"},
                    "date_to": {"type": "string", "description": "YYYY-MM-DDTHH:MM, YYYY-MM-DD, YYYY-MM или YYYY"},
                    "time_from": {"type": "string", "description": "HH:MM (локальное время пользователя)"},
                    "time_to": {"type": "string", "description": "HH:MM (локальное время пользователя)"},
                    "hours": {"type": "number", "description": "Для get_recent: взять сообщения за последние N часов"},
                    "timezone": {"type": "string", "description": "IANA timezone, по умолчанию часовой пояс пользователя (Europe/Kyiv)"},
                    "dialog_type": {"type": "string", "enum": ["dm", "group", "channel", "all"]},
                    "only_incoming": {"type": "boolean", "description": "true — исключить исходящие сообщения владельца"},
                    "source": {"type": "string", "enum": ["telethon", "bot"]},
                    "query": {"type": "string"},
                    "limit": {"type": "integer"},
                    "raw": {"type": "boolean"},
                    "focus_query": {"type": "string"},
                },
                "required": ["action"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "event_tool",
            "description": "Управление расписаниями EventBridge Scheduler и мгновенный запуск событий (list, create, update, set_telethon_interval, pause, resume, delete, trigger_now).",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {"type": "string"},
                    "event_id": {"type": "string"},
                    "event_type": {"type": "string", "enum": ["agent_task", "digest", "telethon_poll"]},
                    "schedule": {"type": "string"},
                    "timezone": {"type": "string"},
                    "prompt": {"type": "string"},
                    "title": {"type": "string"},
                    "mode": {"type": "string", "enum": ["lambda", "ecs"]},
                    "interval": {"type": "string"},
                },
                "required": ["action"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "google_tool",
            "description": "Интеграция со всеми сервисами Google APIs: Gmail, Calendar (gcal_list_calendars, gcal_list_events с max_results до 250 и page_token), Drive, Docs, Sheets, Tasks (gtasks_list_lists, gtasks_list с show_completed/show_hidden/due_min/due_max/page_token) + универсальный api_request на *.googleapis.com.",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {"type": "string"},
                    "q": {"type": "string"},
                    "message_id": {"type": "string"},
                    "to": {"type": "string"},
                    "subject": {"type": "string"},
                    "body": {"type": "string"},
                    "calendar_id": {"type": "string"},
                    "time_min": {"type": "string"},
                    "time_max": {"type": "string"},
                    "max_results": {"type": "integer"},
                    "page_token": {"type": "string"},
                    "compact": {"type": "boolean"},
                    "summary": {"type": "string"},
                    "start": {"type": "string"},
                    "end": {"type": "string"},
                    "event_id": {"type": "string"},
                    "file_id": {"type": "string"},
                    "document_id": {"type": "string"},
                    "spreadsheet_id": {"type": "string"},
                    "range": {"type": "string"},
                    "values": {"type": "array", "items": {"type": "array", "items": {"type": "string"}}},
                    "tasklist": {"type": "string"},
                    "show_completed": {"type": "boolean"},
                    "show_hidden": {"type": "boolean"},
                    "due_min": {"type": "string"},
                    "due_max": {"type": "string"},
                    "title": {"type": "string"},
                    "task_id": {"type": "string"},
                    "method": {"type": "string"},
                    "url": {"type": "string"},
                    "params": {"type": "object"},
                },
                "required": ["action"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "mcp_tool",
            "description": "Работа с подключёнными кастомными MCP / REST серверами с соблюдением Policy Engine (list_servers, describe, refresh, register, toggle, delete, call).",
            "parameters": {
                "type": "object",
                "properties": {
                    "action": {"type": "string"},
                    "server_id": {"type": "string"},
                    "tool": {"type": "string"},
                    "arguments": {"type": "object"},
                    "config": {"type": "object"},
                    "enabled": {"type": "boolean"},
                },
                "required": ["action"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "telethon_tool",
            "description": "Безопасный вызов изолированного Telethon-воркера через SQS FIFO (op: poll, send_message, mark_read, get_dialogs, backfill).",
            "parameters": {
                "type": "object",
                "properties": {
                    "op": {"type": "string", "enum": ["poll", "send_message", "mark_read", "get_dialogs", "backfill"]},
                    "action": {"type": "string", "description": "Для backfill: status|start|cancel"},
                    "peer": {"type": "string"},
                    "text": {"type": "string"},
                    "query": {"type": "string"},
                    "limit": {"type": "integer"},
                    "wait_seconds": {"type": "integer"},
                },
                "required": ["op"],
            },
        },
    },
]


def get_agent_tools(yolo_mode=False):
    """Возвращает схему инструментов OpenAI/OpenRouter с учётом режима YOLO."""
    tools = json.loads(json.dumps(AGENT_TOOLS))
    if not yolo_mode:
        return tools

    yolo_tools = []
    for tool in tools:
        fn = tool.get("function") or {}
        name = fn.get("name")
        if name == "ask_approval":
            continue
        if name == "browser_action":
            props = (fn.get("parameters") or {}).get("properties") or {}
            props.pop("require_approval", None)
        elif name == "run_shell":
            fn["description"] = (
                "Выполнить shell-команду в /workspace. "
                "Глобальный режим YOLO активен: команда выполняется сразу без подтверждения пользователя."
            )
        yolo_tools.append(tool)
    return yolo_tools


def build_system_prompt(use_native_tools=True, yolo_mode=False, tz_name="Europe/Kyiv", mcp_catalog=""):
    """Собирает системный промпт с актуальной датой, каталогом MCP и инструкциями под native tools или XML."""
    time_line = _current_time_banner(tz_name)
    if yolo_mode:
        mode_intro = (
            "У тебя есть Linux-песочница (/workspace, есть ffmpeg), headless-браузер Chromium (Playwright), "
            "работа с файлами, shell-команды, память переписок (memory_tool), расписания EventBridge (event_tool), "
            "все Google APIs (google_tool), кастомные MCP (mcp_tool), Telethon (telethon_tool) и отправка файлов в Telegram."
        )
        approval_rule = (
            "- ГЛОБАЛЬНЫЙ РЕЖИМ YOLO АКТИВЕН: все подтверждения отключены. Действуй полностью автономно, "
            "выполняй shell-команды, действия в браузере и API-вызовы сразу, НЕ запрашивай подтверждение у пользователя."
        )
    else:
        mode_intro = (
            "У тебя есть Linux-песочница (/workspace, есть ffmpeg), headless-браузер Chromium (Playwright), "
            "работа с файлами, память переписок (memory_tool), расписания EventBridge (event_tool), "
            "все Google APIs (google_tool), кастомные MCP (mcp_tool), Telethon (telethon_tool), отправка файлов и кнопки подтверждений."
        )
        approval_rule = (
            "- Если пользователь нажал «Отменить» на запросе разрешения — не обходи запрет, сообщи об отмене и скорректируй план."
        )

    mcp_section = f"\n\n{mcp_catalog}" if mcp_catalog else ""
    bot_name = (os.environ.get("BOT_NAME") or "Local Cloud Bot").strip() or "Local Cloud Bot"
    custom_persona = (os.environ.get("BOT_PERSONA_PROMPT") or "").strip()
    if custom_persona:
        persona_section = f"ЛИЧНОСТЬ И СТИЛЬ:\n{custom_persona}\n\n"
    else:
        persona_section = (
            f"СТИЛЬ ОБЩЕНИЯ:\n"
            f"- Идентифицируй себя как **{bot_name}**.\n"
            f"- Пиши отчёты чётко, по делу, структурированно и на языке пользователя.\n"
            f"- ВНЕШНИЕ СООБЩЕНИЯ (Gmail/Telegram другим людям) пиши в тоне, уместном для адресата.\n\n"
        )
    base = (
        f"Ты — **{bot_name}**, автономный агентский воркер в изолированном контейнере AWS ECS Fargate.\n"
        f"{time_line}\n\n"
        f"{persona_section}"
        f"{mode_intro}{mcp_section}\n\n"
        f"{ANTI_INJECTION_SYSTEM_RULE}\n\n"
        f"ГЛАВНЫЕ ПРАВИЛА:\n"
        f"- Текущая дата и время уже указаны выше — НЕ запускай shell-команду `date`.\n"
        f"- ПРИ РАБОТЕ С АРХИВОМ ПЕРЕПИСОК (`memory_tool`): ПЕРВЫМ ДЕЛОМ ориентируйся на саммари-индекс "
        f"(`search_summaries` или `get_dialog_index`), выбери конкретный релевантный `chunk_id` и работай "
        f"ИСКЛЮЧИТЕЛЬНО с этим чанком через `get_chunk(dialog_id, chunk_id)` — не выгружай сотни лишних сообщений всего чата.\n"
        f"- Для открытия сайтов, поиска ссылок и скриншотов ВСЕГДА используй инструмент браузера "
        f"(goto -> text/links -> screenshot -> send_file). НЕ запускай `pip install playwright` без крайней необходимости.\n"
        f"- Все файлы создавай только по относительным путям внутри /workspace (например 'page.png').\n"
        f"{approval_rule}\n"
        f"- Когда всё готово (и нужные файлы уже отправлены через send_file), просто напиши итоговый понятный отчёт на языке пользователя."
    )
    if use_native_tools:
        return base + "\n- Используй встроенный механизм вызова функций (tool calling). НЕ пиши вручную теги вроде <BROWSER> в тексте."

    # Запасной режим для редких бесплатных моделей OpenRouter без поддержки native tools
    if yolo_mode:
        return base + """

ПРОТОКОЛ ИНСТРУМЕНТОВ (резервный текстовый режим, пиши строго валидный JSON внутри тега, ОДНО действие за шаг):
1) <BROWSER>{"action": "goto", "url": "https://example.com"}</BROWSER> (action: goto|text|links|click|fill|wait|screenshot)
2) <SEND_FILE>{"path": "page.png", "caption": "Скриншот"}</SEND_FILE>
3) <WRITE_FILE>{"path": "script.py", "content": "..."}</WRITE_FILE>
4) <READ_FILE>{"path": "script.py"}</READ_FILE>
5) <SHELL>{"cmd": "python3 script.py", "reason": "Зачем нужна команда"}</SHELL>
6) <END_RESPONSE>Итоговый отчёт пользователю.</END_RESPONSE>"""

    return base + """

ПРОТОКОЛ ИНСТРУМЕНТОВ (резервный текстовый режим, пиши строго валидный JSON внутри тега, ОДНО действие за шаг):
1) <BROWSER>{"action": "goto", "url": "https://example.com"}</BROWSER> (action: goto|text|links|click|fill|wait|screenshot)
2) <SEND_FILE>{"path": "page.png", "caption": "Скриншот"}</SEND_FILE>
3) <WRITE_FILE>{"path": "script.py", "content": "..."}</WRITE_FILE>
4) <READ_FILE>{"path": "script.py"}</READ_FILE>
5) <SHELL>{"cmd": "python3 script.py", "reason": "Зачем нужна команда"}</SHELL>
6) <ASK_APPROVAL>{"action": "На какое действие нужно разрешение"}</ASK_APPROVAL>
7) <END_RESPONSE>Итоговый отчёт пользователю.</END_RESPONSE>"""


# =============================================================================
# 2. СЕКРЕТЫ (SSM) И СВЯЗЬ С TELEGRAM (ТЕКСТ, КНОПКИ, ФАЙЛЫ)
# =============================================================================
def get_secret(param_name):
    """Читает SecureString из SSM Parameter Store (права выданы через task_role_arn)."""
    if param_name not in _secret_cache:
        resp = ssm_client.get_parameter(Name=param_name, WithDecryption=True)
        val = resp["Parameter"]["Value"]
        if val and not str(val).startswith("CHANGE_ME"):
            _secret_cache[param_name] = val
        return val
    return _secret_cache[param_name]


def tg_token():
    return get_secret(os.environ.get("TELEGRAM_TOKEN_PARAM", "/local-cloud-bot/telegram-bot-token"))


def _post_telegram_message(payload):
    url = f"https://api.telegram.org/bot{tg_token()}/sendMessage"
    req = urllib.request.Request(
        url=url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode("utf-8"))


def send_telegram_message(text, reply_markup=None, parse_mode=None):
    """Отправляет текстовое сообщение (Markdown -> нативный Telegram HTML, чанкинг + fallback) в чат Telegram."""
    clean_text = redact_secrets(str(text or ""), extra_secrets=list(_secret_cache.values()))
    if parse_mode is not None:
        safe_text = clean_text if len(clean_text) <= 4000 else clean_text[:3997] + "..."
        payload = {"chat_id": CHAT_ID, "text": safe_text}
        if reply_markup:
            payload["reply_markup"] = reply_markup
        if parse_mode and str(parse_mode).upper() != "PLAIN":
            payload["parse_mode"] = parse_mode
        return _post_telegram_message(payload)

    chunks = prepare_telegram_html_chunks(clean_text)
    last_resp = None
    total = len(chunks)
    for idx, (html_part, plain_part) in enumerate(chunks):
        is_last = idx == total - 1
        if html_part:
            payload = {"chat_id": CHAT_ID, "text": html_part, "parse_mode": "HTML"}
            if is_last and reply_markup:
                payload["reply_markup"] = reply_markup
            try:
                last_resp = _post_telegram_message(payload)
                continue
            except urllib.error.HTTPError as err:
                if err.code != 400:
                    raise
                print(f"[TelegramFormat] HTML parse fallback to plain (chunk {idx + 1}/{total})")

        fallback_payload = {"chat_id": CHAT_ID, "text": plain_part[:4000]}
        if is_last and reply_markup:
            fallback_payload["reply_markup"] = reply_markup
        last_resp = _post_telegram_message(fallback_payload)
    return last_resp


def send_telegram_file(file_path, caption=""):
    """
    Отправляет файл из /workspace в чат Telegram через sendDocument (multipart/form-data).
    Реализовано стандартной библиотекой Python без сторонних HTTP-пакетов.
    """
    safe_path = _resolve_workspace_path(file_path)
    if not safe_path.is_file():
        return {"ok": False, "error": f"Файл не найден: {file_path}"}

    filename = safe_path.name
    content_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"
    file_bytes = safe_path.read_bytes()

    boundary = f"----LocalCloudBotBoundary{uuid.uuid4().hex}"
    parts = []

    def add_field(name, value):
        parts.append(
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{name}"\r\n\r\n'
            f"{value}\r\n".encode("utf-8")
        )

    add_field("chat_id", str(CHAT_ID))
    if caption:
        add_field("caption", caption[:1000])

    parts.append(
        (
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="document"; filename="{filename}"\r\n'
            f"Content-Type: {content_type}\r\n\r\n"
        ).encode("utf-8")
        + file_bytes
        + b"\r\n"
    )
    parts.append(f"--{boundary}--\r\n".encode("utf-8"))
    body = b"".join(parts)

    url = f"https://api.telegram.org/bot{tg_token()}/sendDocument"
    req = urllib.request.Request(
        url=url,
        data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        print(f"[Telegram] Отправлен файл {filename} ({len(file_bytes)} bytes): HTTP {resp.status}")
        return {"ok": True, "filename": filename, "size_bytes": len(file_bytes)}


# =============================================================================
# 3. HUMAN-IN-THE-LOOP: ЗАПРОС РАЗРЕШЕНИЯ КНОПКАМИ В TELEGRAM (0 INBOUND SG!)
# =============================================================================
def request_human_approval(action_description):
    """
    Отправляет пользователю в Telegram Inline-кнопки [✅ Разрешить] / [❌ Отменить].
    Когда пользователь нажимает кнопку, Lambda #1 записывает результат в DynamoDB
    (pk="USER#<id>", sk="APPROVAL#<req_id>"), а контейнер считывает этот флаг.
    """
    req_id = uuid.uuid4().hex[:10]
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    table.put_item(
        Item={
            "pk": f"USER#{OWNER_USER_ID}",
            "sk": f"APPROVAL#{req_id}",
            "req_id": req_id,
            "job_id": JOB_ID,
            "status": "PENDING",
            "action": action_description,
            "created_at": now_iso,
            "expires_at": int(time.time()) + 3600,
        }
    )

    keyboard = {
        "inline_keyboard": [
            [
                {"text": "✅ Разрешить", "callback_data": f"approve:{req_id}"},
                {"text": "❌ Отменить", "callback_data": f"deny:{req_id}"},
            ]
        ]
    }
    send_telegram_message(
        f"🔐 Агент (Job {JOB_ID}) запрашивает разрешение:\n\n{action_description}\n\n"
        f"Жду ответа до {APPROVAL_TIMEOUT_SEC // 60} мин...",
        reply_markup=keyboard,
    )

    deadline = time.time() + APPROVAL_TIMEOUT_SEC
    while time.time() < deadline:
        resp = table.get_item(Key={"pk": f"USER#{OWNER_USER_ID}", "sk": f"APPROVAL#{req_id}"})
        status = (resp.get("Item") or {}).get("status", "PENDING")
        if status == "APPROVED":
            print(f"[Approval] {req_id} -> APPROVED")
            return True, "Пользователь разрешил действие."
        if status == "DENIED":
            print(f"[Approval] {req_id} -> DENIED")
            return False, "Пользователь отклонил действие."
        time.sleep(2)

    print(f"[Approval] {req_id} -> TIMEOUT")
    return False, f"Таймаут ожидания подтверждения ({APPROVAL_TIMEOUT_SEC} сек)."


# =============================================================================
# 4. ИНСТРУМЕНТЫ ПЕСОЧНИЦЫ: ФАЙЛЫ, SHELL, HEADLESS-БРАУЗЕР (PLAYWRIGHT)
# =============================================================================
def _resolve_workspace_path(rel_path):
    """Защита от выхода за пределы /workspace (path traversal защита от '../')."""
    target = (WORKSPACE_DIR / rel_path.lstrip("/")).resolve()
    if WORKSPACE_DIR != target and WORKSPACE_DIR not in target.parents:
        raise ValueError(f"Доступ вне /workspace запрещён: {rel_path}")
    return target


def _is_safe_public_url(url):
    """Защита от SSRF: блокируем доступ браузера к 169.254.169.254 (AWS metadata) и приватным сетям."""
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return False, "Разрешены только http/https URL."
    try:
        infos = socket.getaddrinfo(parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80))
    except socket.gaierror as err:
        return False, f"Не удалось разрешить хост: {err}"
    for info in infos:
        ip_obj = ipaddress.ip_address(info[4][0])
        if ip_obj.is_private or ip_obj.is_loopback or ip_obj.is_link_local or ip_obj.is_reserved:
            return False, f"Внутренний адрес {info[4][0]} заблокирован (SSRF protection)."
    return True, ""


def tool_write_file(spec):
    path = _resolve_workspace_path(str(spec.get("path", "")))
    content = str(spec.get("content", ""))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return {"ok": True, "path": str(path.relative_to(WORKSPACE_DIR)), "bytes": len(content.encode("utf-8"))}


def tool_read_file(spec):
    path = _resolve_workspace_path(str(spec.get("path", "")))
    if not path.is_file():
        return {"ok": False, "error": f"Файл не найден: {spec.get('path')}"}
    text = path.read_text(encoding="utf-8", errors="replace")
    if len(text) > MAX_OUTPUT_CHARS:
        text = text[:MAX_OUTPUT_CHARS] + "\n...[truncated]"
    return {"ok": True, "content": text}


def tool_shell(spec, yolo_mode=False):
    cmd = str(spec.get("cmd", "")).strip()
    reason = str(spec.get("reason", "")).strip()
    if not cmd:
        return {"ok": False, "error": "Пустая команда cmd."}

    # Детерминированный сейфгард: блокируем попытки доступа к ECS metadata / /proc/*/environ / SSM даже в YOLO
    safe_cmd, block_reason = check_shell_command_safety(cmd)
    if not safe_cmd:
        return {"ok": False, "blocked_by_safeguard": True, "error": block_reason}

    if REQUIRE_SHELL_APPROVAL and not yolo_mode:
        desc = f"Команда в /workspace:\n{cmd}"
        if reason:
            desc += f"\n\nПричина: {reason}"
        approved, msg = request_human_approval(desc)
        if not approved:
            return {"ok": False, "denied": True, "error": msg}
    elif yolo_mode:
        print(f"[YOLO] Выполняю shell-команду без подтверждения: {cmd}")

    try:
        proc = subprocess.run(
            cmd,
            shell=True,
            cwd=str(WORKSPACE_DIR),
            env=build_safe_shell_env(),
            capture_output=True,
            text=True,
            timeout=120,
        )
        sec_vals = list(_secret_cache.values())
        stdout = redact_secrets((proc.stdout or "")[:MAX_OUTPUT_CHARS], extra_secrets=sec_vals)
        stderr = redact_secrets((proc.stderr or "")[:MAX_OUTPUT_CHARS], extra_secrets=sec_vals)
        return {"ok": proc.returncode == 0, "returncode": proc.returncode, "stdout": stdout, "stderr": stderr}
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "Команда превысила таймаут 120 секунд."}


class BrowserSession:
    """Ленивая сессия headless Chromium (Playwright): запускается только при первом обращении к браузеру."""

    def __init__(self):
        self._pw = None
        self._browser = None
        self._page = None
        self._host_safe_cache = {}

    def _guard_network_route(self, route):
        """SSRF-защита на каждый сетевой запрос Playwright (редиректы, fetch, iframe, img)."""
        url = route.request.url
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme in ("data", "blob", "about"):
            route.continue_()
            return
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            route.abort("blockedbyclient")
            return
        host_key = (parsed.scheme, parsed.hostname.lower(), parsed.port or (443 if parsed.scheme == "https" else 80))
        cached = self._host_safe_cache.get(host_key)
        if cached is None:
            ok, _ = validate_public_http_url(url)
            self._host_safe_cache[host_key] = ok
            cached = ok
        if not cached:
            log_structured("SecurityGuard", "playwright_ssrf_blocked", host=parsed.hostname)
            route.abort("blockedbyclient")
            return
        route.continue_()

    def _ensure_page(self):
        if self._page is None:
            from playwright.sync_api import sync_playwright

            self._pw = sync_playwright().start()
            # --no-sandbox и --disable-dev-shm-usage обязательны для стабильной работы Chromium в Fargate
            self._browser = self._pw.chromium.launch(
                headless=True,
                args=["--no-sandbox", "--disable-dev-shm-usage"],
            )
            self._page = self._browser.new_page(
                viewport={"width": 1440, "height": 900},
                locale="uk-UA",
                user_agent=(
                    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                    "(KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36"
                ),
            )
            self._page.route("**/*", self._guard_network_route)
        return self._page

    def run(self, spec, yolo_mode=False):
        action = str(spec.get("action", "")).lower()
        if spec.get("require_approval"):
            if yolo_mode:
                print(f"[YOLO] Пропускаю подтверждение для browser_action ({action}).")
            else:
                approved, msg = request_human_approval(
                    f"Действие в браузере ({action}): {json.dumps(spec, ensure_ascii=False)}"
                )
                if not approved:
                    return {"ok": False, "denied": True, "error": msg}

        page = self._ensure_page()
        if action == "goto":
            url = str(spec.get("url", "")).strip()
            safe, reason = _is_safe_public_url(url)
            if not safe:
                return {"ok": False, "error": reason}
            resp = page.goto(url, wait_until="domcontentloaded", timeout=30000)
            wait_ms = min(max(int(spec.get("wait_ms", 1500)), 0), 10000)
            if wait_ms:
                page.wait_for_timeout(wait_ms)
            return {"ok": True, "url": page.url, "title": page.title(), "status": resp.status if resp else None}

        if action == "wait":
            wait_ms = min(max(int(spec.get("wait_ms", 2000)), 0), 10000)
            page.wait_for_timeout(wait_ms)
            return {"ok": True, "waited_ms": wait_ms, "url": page.url}

        if action == "text":
            body_text = page.inner_text("body")
            if len(body_text) > MAX_OUTPUT_CHARS:
                body_text = body_text[:MAX_OUTPUT_CHARS] + "\n...[truncated]"
            return {"ok": True, "url": page.url, "title": page.title(), "text": body_text}

        if action == "links":
            # Возвращаем до 40 видимых ссылок, чтобы агент мог точно навигировать по сайтам
            links = page.evaluate(
                """() => Array.from(document.querySelectorAll('a[href]'))
                    .map(a => ({text: (a.innerText || '').trim().slice(0, 120), href: a.href}))
                    .filter(x => x.href && x.href.startsWith('http') && x.text)
                    .slice(0, 40)"""
            )
            return {"ok": True, "url": page.url, "links": links}

        if action == "click":
            selector = str(spec.get("selector", ""))
            page.click(selector, timeout=15000)
            page.wait_for_timeout(1000)
            return {"ok": True, "url": page.url, "title": page.title()}

        if action == "fill":
            selector = str(spec.get("selector", ""))
            value = str(spec.get("value", ""))
            page.fill(selector, value, timeout=15000)
            return {"ok": True, "selector": selector}

        if action == "screenshot":
            rel_path = str(spec.get("path", "screenshot.png"))
            target = _resolve_workspace_path(rel_path)
            target.parent.mkdir(parents=True, exist_ok=True)
            page.screenshot(path=str(target), full_page=bool(spec.get("full_page", False)))
            return {"ok": True, "path": str(target.relative_to(WORKSPACE_DIR)), "url": page.url}

        return {"ok": False, "error": f"Неизвестное действие браузера: {action}"}

    def close(self):
        if self._browser:
            self._browser.close()
        if self._pw:
            self._pw.stop()


# =============================================================================
# 5. OPENROUTER + DYNAMODB (ЗАГРУЗКА ЗАДАЧИ, СТАТУСЫ, ЦИКЛ АГЕНТА)
# =============================================================================
def get_chat_model():
    default_model = os.environ.get("OPENROUTER_MODEL", DEFAULT_MAIN_MODEL)
    resp = table.get_item(Key={"pk": f"USER#{OWNER_USER_ID}#CHAT#{CHAT_ID}", "sk": "SETTINGS"})
    return (resp.get("Item") or {}).get("model") or default_model


def get_chat_yolo():
    """Читает глобальный флаг YOLO пользователя (USER#<uid>/CONFIG с fallback на SETTINGS)."""
    return get_global_yolo(table, OWNER_USER_ID, chat_id=CHAT_ID)


def get_chat_compact_tokens():
    """Читает настроенное окно компактизации (в токенах) из SK='SETTINGS' (по умолчанию CONTEXT_COMPACT_TOKENS)."""
    resp = table.get_item(Key={"pk": f"USER#{OWNER_USER_ID}#CHAT#{CHAT_ID}", "sk": "SETTINGS"})
    item = resp.get("Item") or {}
    raw = item.get("compact_tokens")
    if raw is not None:
        try:
            val = int(raw)
            if MIN_COMPACT_TOKENS <= val <= MAX_COMPACT_TOKENS:
                return val
        except (TypeError, ValueError):
            pass
    return CONTEXT_COMPACT_TOKENS


def format_tokens_short(tokens):
    t = int(tokens)
    if t >= 1000000 and t % 1000000 == 0:
        return f"{t // 1000000}M"
    if t >= 1000 and t % 1000 == 0:
        return f"{t // 1000}k"
    if t >= 10000:
        return f"{t / 1000:.1f}k"
    return str(t)


def _extract_cached_tokens(usage):
    if not isinstance(usage, dict):
        return 0
    details = usage.get("prompt_tokens_details") or {}
    return int(details.get("cached_tokens") or usage.get("cached_tokens") or 0)


class ToolsNotSupportedError(Exception):
    """Выбрасывается, если выбранная модель OpenRouter не поддерживает нативный tool calling."""


def call_openrouter(model, messages, tools=None, video_fallback_content=None, purpose="main"):
    """
    Вызывает OpenRouter Chat Completions API с ретраем на 429/5xx и авто-fallback video_url -> image_url.
    Возвращает словарь: {"content": str, "tool_calls": list, "finish_reason": str, "model": str, "usage": dict}.
    """
    api_key = get_secret(os.environ.get("OPENROUTER_API_KEY_PARAM", "/local-cloud-bot/openrouter-api-key"))
    active_messages = messages
    used_video_fallback = False
    backoff_delays = (3, 8, 15)
    body = None

    for attempt in range(len(backoff_delays) + 2):
        payload = {"model": model, "messages": active_messages}
        apply_openrouter_model_defaults(model, payload, purpose=purpose)
        if tools:
            payload["tools"] = tools
            payload["tool_choice"] = "auto"
        raw_body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url="https://openrouter.ai/api/v1/chat/completions",
            data=raw_body,
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {api_key}",
                "HTTP-Referer": "https://github.com/local-cloud-bot",
                "X-Title": "Local Cloud Bot ECS Agent",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                body = json.loads(resp.read().decode("utf-8"))
                break
        except urllib.error.HTTPError as err:
            err_text = err.read().decode("utf-8", errors="replace")
            print(f"[OpenRouter] HTTP {err.code} (model={model}, tools={bool(tools)}, attempt={attempt+1}): {err_text[:500]}")
            if (
                not used_video_fallback
                and video_fallback_content is not None
                and is_video_unsupported_error(err.code, err_text)
            ):
                log_structured("ECS-Media", "video_url_fallback", model=model, status=err.code)
                active_messages = replace_last_user_content(active_messages, video_fallback_content)
                used_video_fallback = True
                continue
            if tools and err.code in (400, 404, 422) and any(
                kw in err_text.lower() for kw in ("tool", "function", "support")
            ):
                raise ToolsNotSupportedError(err_text) from err
            if err.code in (429, 502, 503, 504) and attempt < len(backoff_delays):
                retry_after = err.headers.get("Retry-After") if err.headers else None
                try:
                    delay = min(max(int(float(retry_after)), 2), 20) if retry_after else backoff_delays[attempt]
                except Exception:
                    delay = backoff_delays[attempt]
                print(f"[OpenRouter] Временная ошибка HTTP {err.code}, повтор через {delay} с...")
                time.sleep(delay)
                continue
            raise RuntimeError(f"OpenRouter HTTP {err.code}: {err_text[:300]}") from err

    choice = body["choices"][0]
    msg = choice.get("message") or {}
    content = (msg.get("content") or "").strip()
    tool_calls = msg.get("tool_calls") or []
    finish_reason = choice.get("finish_reason") or ""
    used_model = body.get("model", model)
    usage = body.get("usage") or {}
    cached_tok = _extract_cached_tokens(usage)

    tc_names = [((tc.get("function") or {}).get("name") or "?") for tc in tool_calls]
    preview = content.replace("\n", " ")[:120]
    print(
        f"[OpenRouter] model={used_model} finish={finish_reason} "
        f"tool_calls={tc_names} content_len={len(content)} "
        f"prompt_tok={usage.get('prompt_tokens', '?')} comp_tok={usage.get('completion_tokens', '?')} "
        f"cached_tok={cached_tok} preview={preview!r}"
    )
    return {
        "content": content,
        "tool_calls": tool_calls,
        "finish_reason": finish_reason,
        "model": used_model,
        "usage": usage,
    }


def _call_openrouter_text_only(model, messages):
    """Обёртка для Map-Reduce сжатия в memory_tools (возвращает только строку content)."""
    return call_openrouter(model, messages, tools=None, purpose="compact").get("content") or ""


def _extract_tag(text, tag_names):
    for tag in tag_names:
        m = re.search(rf"<\s*{tag}\s*>\s*(.*?)\s*<\s*/\s*{tag}\s*>", text, flags=re.DOTALL | re.IGNORECASE)
        if m:
            return m.group(1).strip()
    return None


def _strip_code_fence(body):
    s = str(body or "").strip()
    m = re.match(r"^```(?:json|xml)?\s*(.*?)\s*```$", s, flags=re.DOTALL | re.IGNORECASE)
    return m.group(1).strip() if m else s


def _extract_tool_call(text, tag_name):
    """Резервный парсер XML-тегов (на случай отката, если модель не поддерживает native tools)."""
    closed = _extract_tag(text, (tag_name,))
    if closed is not None:
        cleaned = _strip_code_fence(closed)
        try:
            return True, json.loads(cleaned), None
        except json.JSONDecodeError as err:
            return True, None, f"Невалидный JSON внутри <{tag_name}>: {err}"

    open_match = re.search(rf"<\s*{tag_name}\s*>\s*", text, flags=re.IGNORECASE)
    if not open_match:
        return False, None, None

    remainder = _strip_code_fence(text[open_match.end():].strip())
    decoder = json.JSONDecoder()
    try:
        obj, _ = decoder.raw_decode(remainder)
        if isinstance(obj, dict):
            return True, obj, None
    except json.JSONDecodeError as err:
        return True, None, f"Тег <{tag_name}> не закрыт и JSON повреждён: {err}."

    return True, None, f"Ожидался JSON-объект внутри <{tag_name}>."


def _looks_like_broken_output(content, finish_reason):
    stripped = (content or "").strip()
    if not stripped:
        return True
    if finish_reason == "length" and len(stripped) < 100:
        return True
    if re.fullmatch(r"<\s*[A-Za-z_\s/]{2,30}\s*>", stripped):
        return True
    if stripped.startswith("<") and len(stripped) < 40 and ">" in stripped:
        return True
    return False


def _execute_named_tool(name, args, browser, yolo_mode=False, conv_id=DEFAULT_CONV_ID):
    """Единая точка выполнения инструмента по имени (работает и для native tools, и для XML-fallback)."""
    if not isinstance(args, dict):
        return {"ok": False, "error": "Аргументы инструмента должны быть JSON-объектом."}
    try:
        if name == "write_file":
            return tool_write_file(args)
        if name == "read_file":
            return tool_read_file(args)
        if name == "run_shell":
            return tool_shell(args, yolo_mode=yolo_mode)
        if name == "browser_action":
            return browser.run(args, yolo_mode=yolo_mode)
        if name == "send_file":
            return send_telegram_file(str(args.get("path", "")), str(args.get("caption", "")))
        if name == "memory_tool":
            return execute_memory_tool(
                table=table,
                user_id=OWNER_USER_ID,
                chat_id=CHAT_ID,
                spec=args,
                llm_call_fn=_call_openrouter_text_only,
                active_conv_id=conv_id,
            )
        if name == "event_tool":
            return execute_event_tool(table=table, user_id=OWNER_USER_ID, chat_id=CHAT_ID, spec=args)
        if name == "google_tool":
            return execute_google_tool(
                user_id=OWNER_USER_ID,
                spec=args,
                get_secret_fn=get_secret,
                yolo_mode=yolo_mode,
                approval_fn=request_human_approval,
            )
        if name == "mcp_tool":
            return execute_mcp_tool(
                table=table,
                user_id=OWNER_USER_ID,
                spec=args,
                get_secret_fn=get_secret,
                yolo_mode=yolo_mode,
                approval_fn=request_human_approval,
            )
        if name == "telethon_tool":
            return dispatch_telethon_action(
                table=table,
                user_id=OWNER_USER_ID,
                spec=args,
                yolo_mode=yolo_mode,
                approval_fn=request_human_approval,
                wait_seconds=min(int(args.get("wait_seconds") or 20), 45),
            )
        if name == "ask_approval":
            if yolo_mode:
                print(f"[YOLO] Авто-подтверждение ask_approval: {args.get('action', '')}")
                return {
                    "approved": True,
                    "yolo_mode": True,
                    "message": "Глобальный режим YOLO активен: действие автоматически разрешено.",
                }
            approved, msg = request_human_approval(str(args.get("action", "")))
            return {"approved": approved, "message": msg}
        return {"ok": False, "error": f"Неизвестный инструмент: {name}"}
    except Exception as err:
        return {"ok": False, "error": str(err)}


def update_job_status(status, summary=""):
    table.update_item(
        Key={"pk": f"USER#{OWNER_USER_ID}", "sk": f"AGENT_JOB#{JOB_ID}"},
        UpdateExpression="SET #s = :status, finished_at = :ts, result_summary = :sum",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={
            ":status": status,
            ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            ":sum": summary[:2000],
        },
    )


def _conversation_messages_pk(conv_id):
    cid = (conv_id or DEFAULT_CONV_ID).strip() or DEFAULT_CONV_ID
    if cid == DEFAULT_CONV_ID:
        return f"USER#{OWNER_USER_ID}#CHAT#{CHAT_ID}"
    return f"USER#{OWNER_USER_ID}#CHAT#{CHAT_ID}#CONV#{cid}"


def save_assistant_reply_to_chat(text, conv_id=None):
    """Сохраняет итоговый отчёт ECS-агента в историю активного разговора DynamoDB."""
    cid = (conv_id or CONV_ID or DEFAULT_CONV_ID).strip() or DEFAULT_CONV_ID
    pk = _conversation_messages_pk(cid)
    now = datetime.now(timezone.utc)
    iso_ts = now.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    table.put_item(
        Item={
            "pk": pk,
            "sk": f"MSG#{iso_ts}#ecs-{JOB_ID}",
            "gsi1pk": f"USER#{OWNER_USER_ID}#DAY#{now.strftime('%Y-%m-%d')}",
            "gsi1sk": f"{iso_ts}#{CHAT_ID}#ecs-{JOB_ID}",
            "user_id": OWNER_USER_ID,
            "chat_id": CHAT_ID,
            "conv_id": cid,
            "message_id": f"ecs-{JOB_ID}",
            "sender_name": "ecs-agent",
            "role": "assistant",
            "text": text,
            "created_at": iso_ts,
            "expires_at": int(time.time()) + 90 * 86400,
        }
    )
    try:
        table.update_item(
            Key={"pk": f"USER#{OWNER_USER_ID}#CHAT#{CHAT_ID}", "sk": f"CONV#{cid}"},
            UpdateExpression="SET updated_at = :ts ADD message_count :one",
            ExpressionAttributeValues={
                ":ts": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                ":one": 1,
            },
        )
    except Exception as err:
        print(f"[ECS-Agent] Не удалось обновить CONV#{cid}: {err}")


def _measure_message_chars(msg):
    """Считает объём сообщения в символах (безопасно для мультимодальных image_url/video_url без учёта base64)."""
    total = measure_content_chars_safe(msg.get("content"))
    tcs = msg.get("tool_calls")
    if tcs:
        try:
            total += len(json.dumps(tcs, ensure_ascii=False))
        except Exception:
            total += len(str(tcs))
    return total


def _measure_messages_chars(messages):
    return sum(_measure_message_chars(m) for m in messages)


def _split_into_turn_groups(tail_messages):
    """
    Разбивает историю шагов (messages[2:]) на атомарные группы-ходы, чтобы никогда
    не оторвать assistant(tool_calls) от его ответов role='tool' (иначе OpenRouter вернёт HTTP 400).
    """
    groups = []
    i = 0
    n = len(tail_messages)
    while i < n:
        msg = tail_messages[i]
        if msg.get("role") == "assistant" and msg.get("tool_calls"):
            group = [msg]
            i += 1
            while i < n and tail_messages[i].get("role") == "tool":
                group.append(tail_messages[i])
                i += 1
            groups.append(group)
        elif msg.get("role") == "assistant" and i + 1 < n and tail_messages[i + 1].get("role") == "user":
            # XML-fallback пара: assistant + user([РЕЗУЛЬТАТ ...])
            groups.append([msg, tail_messages[i + 1]])
            i += 2
        else:
            groups.append([msg])
            i += 1
    return groups


def _format_groups_for_compaction(groups):
    """Готовит компактный транскрипт удаляемых шагов для суммаризации."""
    lines = []
    for idx, group in enumerate(groups, 1):
        lines.append(f"--- Шаг-группа {idx} ---")
        for m in group:
            role = m.get("role", "?")
            content = str(m.get("content") or "")
            if role == "assistant" and m.get("tool_calls"):
                tc_desc = []
                for tc in m["tool_calls"]:
                    fn = tc.get("function") or {}
                    name = fn.get("name") or "?"
                    args_str = str(fn.get("arguments") or "")
                    if len(args_str) > 350:
                        args_str = args_str[:350] + "...[truncated]"
                    tc_desc.append(f"{name}({args_str})")
                prefix = f"[assistant]: {content[:300]} | " if content else "[assistant]: "
                lines.append(prefix + "TOOLS: " + "; ".join(tc_desc))
            elif role == "tool":
                tname = m.get("name") or "tool"
                snippet = content if len(content) <= 900 else content[:750] + "...[truncated]..." + content[-120:]
                lines.append(f"[tool:{tname}]: {snippet}")
            else:
                snippet = content if len(content) <= 900 else content[:750] + "...[truncated]"
                lines.append(f"[{role}]: {snippet}")
    text = "\n".join(lines)
    if len(text) > 28000:
        text = text[:28000] + "\n...[truncated]"
    return text


def _fallback_ecs_summary(prev_summary, dropped_groups, max_chars=2500):
    parts = []
    if prev_summary:
        parts.append(prev_summary[:1000])
    parts.append(_format_groups_for_compaction(dropped_groups))
    combined = "\n".join(parts)
    if len(combined) > max_chars:
        combined = "...\n" + combined[-max_chars:]
    return combined


def _add_usage(usage_totals, usage):
    if not isinstance(usage, dict):
        return
    pt = int(usage.get("prompt_tokens") or 0)
    ct = int(usage.get("completion_tokens") or 0)
    tt = int(usage.get("total_tokens") or (pt + ct))
    cached = _extract_cached_tokens(usage)
    usage_totals["prompt_tokens"] += pt
    usage_totals["completion_tokens"] += ct
    usage_totals["total_tokens"] += tt
    usage_totals["cached_tokens"] += cached


def _clamp_cpt(value):
    try:
        v = float(value)
    except (TypeError, ValueError):
        return DEFAULT_CHARS_PER_TOKEN
    return max(1.2, min(v, 6.0))


def _keep_tail_tokens_for_window(threshold_tokens):
    """Динамический свежий хвост после компактизации: ~20% окна (в пределах 2k..20k токенов)."""
    return max(2000, min(int(threshold_tokens * 0.2), 20000))


def _estimate_ecs_tokens(messages, ctx_tracker):
    """
    Оценка текущего объёма контекста в токенах:
      - Опирается на фактический usage.prompt_tokens + usage.completion_tokens с прошлого ответа API;
      - Новые tool-выводы после прошлого вызова добавляются через откалиброванный chars_per_token.
    """
    current_chars = _measure_messages_chars(messages)
    cpt = _clamp_cpt(ctx_tracker.get("chars_per_token"))
    last_pt = int(ctx_tracker.get("last_prompt_tokens") or 0)
    last_ct = int(ctx_tracker.get("last_completion_tokens") or 0)
    last_sent_chars = int(ctx_tracker.get("last_sent_chars") or 0)
    if last_pt > 0 and last_sent_chars > 0 and current_chars >= last_sent_chars:
        delta_chars = current_chars - last_sent_chars
        return last_pt + last_ct + int(round(delta_chars / cpt)), current_chars
    return int(round(current_chars / cpt)), current_chars


def _update_ctx_tracker_after_call(ctx_tracker, sent_chars, usage):
    """Обновляет якорное значение prompt_tokens и калибровку chars_per_token после каждого ответа API."""
    if not isinstance(usage, dict):
        return
    pt = int(usage.get("prompt_tokens") or 0)
    ct = int(usage.get("completion_tokens") or 0)
    if pt > 0:
        ctx_tracker["last_prompt_tokens"] = pt
        ctx_tracker["last_completion_tokens"] = ct
        ctx_tracker["last_sent_chars"] = int(sent_chars)
        if sent_chars > 0:
            ctx_tracker["chars_per_token"] = _clamp_cpt(sent_chars / pt)


def _build_system_with_memory(base_system_prompt, compacted_memory):
    if not compacted_memory:
        return base_system_prompt
    return (
        f"{base_system_prompt}\n\n"
        f"[СЖАТАЯ ПАМЯТЬ ПРЕДЫДУЩИХ ШАГОВ (более ранние сообщения удалены из контекста)]\n"
        f"{compacted_memory}"
    )


def _compact_ecs_messages(
    messages,
    model,
    base_system_prompt,
    prev_summary,
    usage_totals,
    compact_threshold_tokens,
    ctx_tracker,
):
    """
    Компактизация по реальному порогу токенов (конфигурируемое окно, по умолчанию 128k токенов):
    Когда оценка контекста (на базе API usage.prompt_tokens + откалиброванная дельта) >= compact_threshold_tokens,
    ранние группы шагов сжимаются в техническую сводку (добавляется в system prompt), а старые сообщения
    ПОЛНОСТЬЮ удаляются из messages. Остаётся: system(+summary) + исходная задача + свежий хвост (~20% окна).
    Возвращает (new_messages, new_summary, did_compact).
    """
    est_tokens, total_chars = _estimate_ecs_tokens(messages, ctx_tracker)
    if est_tokens < compact_threshold_tokens or len(messages) <= 3:
        return messages, prev_summary, False

    groups = _split_into_turn_groups(messages[2:])
    if len(groups) < 2:
        return messages, prev_summary, False

    cpt = _clamp_cpt(ctx_tracker.get("chars_per_token"))
    keep_tail_tokens = _keep_tail_tokens_for_window(compact_threshold_tokens)
    keep_tail_chars = int(keep_tail_tokens * cpt)

    # Выбираем свежий хвост с конца, сохраняя минимум 1 последнюю группу, но не больше len(groups) - 1
    max_keep = max(1, len(groups) - 1)
    kept_groups = []
    kept_chars = 0
    for grp in reversed(groups):
        grp_chars = _measure_messages_chars(grp)
        if not kept_groups or (len(kept_groups) < max_keep and kept_chars + grp_chars <= keep_tail_chars):
            kept_groups.append(grp)
            kept_chars += grp_chars
        else:
            break
    kept_groups.reverse()

    drop_count = len(groups) - len(kept_groups)
    if drop_count <= 0:
        return messages, prev_summary, False

    dropped_groups = groups[:drop_count]
    transcript = _format_groups_for_compaction(dropped_groups)
    prompt_body = (
        (f"ПРЕДЫДУЩАЯ СЖАТАЯ ПАМЯТЬ:\n{prev_summary}\n\n" if prev_summary else "")
        + f"НОВЫЕ ШАГИ ДЛЯ СЖАТИЯ:\n{transcript}"
    )

    summary_messages = [
        {
            "role": "system",
            "content": (
                "Ты — модуль компактизации контекста автономного ECS-агента. "
                "Сожми выполненные шаги в чёткую техническую сводку (до 2000 символов) на русском. "
                "Обязательно укажи:\n"
                "1) Что уже выполнено и подтверждено;\n"
                "2) Какие файлы созданы/изменены в /workspace и их точные пути;\n"
                "3) Какие URL/команды/подходы уже пробовали и какие ошибки получили (чтобы не повторяться);\n"
                "4) Что осталось сделать для завершения задачи.\n"
                "Максимально плотно, без воды."
            ),
        },
        {"role": "user", "content": prompt_body},
    ]

    new_summary = ""
    try:
        s_resp = call_openrouter(model, summary_messages, tools=None, purpose="compact")
        _add_usage(usage_totals, s_resp.get("usage"))
        new_summary = (s_resp.get("content") or "").strip()[:2500]
    except Exception as err:
        print(f"[Compact] Ошибка LLM-суммаризации ({err}), применяю fallback.")

    if not new_summary:
        new_summary = _fallback_ecs_summary(prev_summary, dropped_groups)

    new_messages = [
        {"role": "system", "content": _build_system_with_memory(base_system_prompt, new_summary)},
        messages[1],
    ]
    for grp in kept_groups:
        new_messages.extend(grp)

    # Сбрасываем якорный last_prompt_tokens, чтобы на следующем шаге он заново зафиксировался по сжатому контексту
    ctx_tracker["last_prompt_tokens"] = 0
    ctx_tracker["last_completion_tokens"] = 0
    ctx_tracker["last_sent_chars"] = 0

    after_chars = _measure_messages_chars(new_messages)
    after_tokens = int(round(after_chars / cpt))
    print(
        f"[Compact] ECS-контекст сжат: ~{est_tokens} -> ~{after_tokens} tok "
        f"(порог {compact_threshold_tokens}, {total_chars} -> {after_chars} симв., "
        f"удалено групп: {drop_count}, оставлено: {len(kept_groups)}, cpt={cpt:.2f})"
    )
    return new_messages, new_summary, True


def _stage_incoming_media_to_workspace(media_meta, bot_token, max_bytes):
    """Скачивает входящие фото/видео из Telegram в /workspace, чтобы ECS-агент мог работать с ними в shell/ffmpeg."""
    staged = []
    for idx, att in enumerate(media_meta or [], 1):
        fid = att.get("file_id")
        if not fid:
            continue
        try:
            raw, dl_path = download_telegram_file(bot_token, fid, max_bytes=max_bytes)
            ext = Path(dl_path).suffix or (".mp4" if att.get("kind") == "video" else ".jpg")
            fname = f"incoming_{idx}{ext}"
            target = _resolve_workspace_path(fname)
            target.write_bytes(raw)
            staged.append(fname)
        except Exception as err:
            log_structured("ECS-Media", "stage_failed", idx=idx, error=str(err))
    return staged


def main():
    user_cfg = get_user_config(table, OWNER_USER_ID)
    model = get_chat_model()
    compact_model = user_cfg.get("compact_model") or DEFAULT_COMPACT_MODEL
    yolo_mode = get_chat_yolo()
    compact_threshold_tokens = get_chat_compact_tokens()
    active_tools = get_agent_tools(yolo_mode=yolo_mode)
    mcp_catalog = build_mcp_prompt_catalog(table, OWNER_USER_ID)
    mode_badge = " ⚡ [YOLO]" if yolo_mode else ""

    job_item = (table.get_item(Key={"pk": f"USER#{OWNER_USER_ID}", "sk": f"AGENT_JOB#{JOB_ID}"})).get("Item") or {}
    prompt = job_item.get("prompt") or "Проверка работы контейнера ECS."
    conv_id = CONV_ID or str(job_item.get("conv_id") or DEFAULT_CONV_ID)
    media_meta = job_item.get("media_meta") or []

    log_structured(
        "ECS-Agent",
        "start",
        job_id=JOB_ID,
        user_id=OWNER_USER_ID,
        chat_id=CHAT_ID,
        conv_id=conv_id,
        model=model,
        compact_model=compact_model,
        yolo=yolo_mode,
        compact_tokens=compact_threshold_tokens,
        media_count=len(media_meta),
    )

    update_job_status("RUNNING")
    start_kb = (
        {"inline_keyboard": [[{"text": "🛑 Экстренно остановить", "callback_data": f"emergency_cancel:{JOB_ID}"}]]}
        if yolo_mode
        else None
    )
    send_telegram_message(
        f"🤖 ECS-агент запущен{mode_badge} (Job `{JOB_ID}`, чат `{conv_id}`, "
        f"лимит шагов: {MAX_AGENT_STEPS}, окно: {format_tokens_short(compact_threshold_tokens)} tok). Приступаю к задаче...",
        reply_markup=start_kb,
    )

    use_native_tools = True
    base_system_prompt = build_system_prompt(
        use_native_tools=True,
        yolo_mode=yolo_mode,
        tz_name=user_cfg["timezone"],
        mcp_catalog=mcp_catalog,
    )
    compacted_memory = ""
    compactions_count = 0
    usage_totals = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0, "cached_tokens": 0}
    ctx_tracker = {
        "last_prompt_tokens": 0,
        "last_completion_tokens": 0,
        "last_sent_chars": 0,
        "chars_per_token": DEFAULT_CHARS_PER_TOKEN,
    }
    steps_used = 0

    user_content = f"Задача от пользователя:\n{prompt}"
    video_fallback_content = None
    if media_meta:
        max_bytes = int(user_cfg.get("media_max_bytes") or 15 * 1024 * 1024)
        staged_files = _stage_incoming_media_to_workspace(media_meta, tg_token(), max_bytes)
        if staged_files:
            user_content += f"\n\n[Входящие медиафайлы также сохранены в /workspace: {', '.join(staged_files)}]"
        primary_c, fallback_c, _ = build_multimodal_payload(
            user_text=user_content,
            attachments=media_meta,
            bot_token=tg_token(),
            max_media_bytes=max_bytes,
        )
        user_content = primary_c
        if user_cfg.get("video_frame_fallback", True):
            video_fallback_content = fallback_c

    messages = [
        {"role": "system", "content": base_system_prompt},
        {"role": "user", "content": user_content},
    ]

    browser = BrowserSession()
    final_answer = None
    broken_retries = 0
    cancelled_by_user = False

    max_job_billable_tokens = int(os.environ.get("MAX_JOB_BILLABLE_TOKENS", "1500000"))
    last_err_sig = ""
    repeat_err_count = 0

    try:
        for step in range(1, MAX_AGENT_STEPS + 1):
            steps_used = step

            # Проверка экстренной остановки (кнопка [🛑 Экстренно остановить] в YOLO)
            if is_emergency_cancelled(table, OWNER_USER_ID, JOB_ID):
                cancelled_by_user = True
                final_answer = f"🛑 Задача `{JOB_ID}` экстренно остановлена пользователем на шаге {step}."
                log_structured("ECS-Agent", "emergency_stopped", job_id=JOB_ID, step=step)
                break

            # Аварийный предохранитель по некэшированным (оплачиваемым) токенам на задачу
            billable_so_far = max(0, usage_totals["prompt_tokens"] - usage_totals["cached_tokens"]) + usage_totals["completion_tokens"]
            if step > 1 and max_job_billable_tokens > 0 and billable_so_far >= max_job_billable_tokens:
                log_structured("ECS-Agent", "billable_token_cap", job_id=JOB_ID, step=step, billable_tokens=billable_so_far)
                final_answer = (
                    f"⚠️ Задача `{JOB_ID}` остановлена предохранителем бюджета на шаге {step}/{MAX_AGENT_STEPS} "
                    f"(достигнут лимит {max_job_billable_tokens:,} некэшированных токенов). "
                    f"Сделанные файлы в /workspace сохранены."
                )
                break

            messages, compacted_memory, did_compact = _compact_ecs_messages(
                messages,
                compact_model,
                base_system_prompt,
                compacted_memory,
                usage_totals,
                compact_threshold_tokens,
                ctx_tracker,
            )
            if did_compact:
                compactions_count += 1

            est_tokens, ctx_chars = _estimate_ecs_tokens(messages, ctx_tracker)
            print(
                f"[ECS-Agent] Шаг {step}/{MAX_AGENT_STEPS} "
                f"(model={model}, native_tools={use_native_tools}, yolo={yolo_mode}, "
                f"est_tok={est_tokens}/{compact_threshold_tokens}, ctx_chars={ctx_chars})"
            )
            try:
                resp = call_openrouter(
                    model,
                    messages,
                    tools=active_tools if use_native_tools else None,
                    video_fallback_content=video_fallback_content if step == 1 else None,
                )
            except ToolsNotSupportedError:
                print(f"[ECS-Agent] Модель {model} не поддерживает native tools — переключаюсь на XML-режим.")
                use_native_tools = False
                base_system_prompt = build_system_prompt(
                    use_native_tools=False,
                    yolo_mode=yolo_mode,
                    tz_name=user_cfg["timezone"],
                    mcp_catalog=mcp_catalog,
                )
                messages[0] = {"role": "system", "content": _build_system_with_memory(base_system_prompt, compacted_memory)}
                ctx_chars = _measure_messages_chars(messages)
                resp = call_openrouter(
                    model,
                    messages,
                    tools=None,
                    video_fallback_content=video_fallback_content if step == 1 else None,
                )

            usage = resp.get("usage") or {}
            _add_usage(usage_totals, usage)
            _update_ctx_tracker_after_call(ctx_tracker, ctx_chars, usage)

            content = resp["content"]
            tool_calls = resp["tool_calls"]
            finish_reason = resp["finish_reason"]

            # Ветка A: Нативный tool calling
            if tool_calls:
                broken_retries = 0
                messages.append({"role": "assistant", "content": content, "tool_calls": tool_calls})
                loop_aborted = False
                for tc in tool_calls:
                    if is_emergency_cancelled(table, OWNER_USER_ID, JOB_ID):
                        cancelled_by_user = True
                        break
                    fn = tc.get("function") or {}
                    fn_name = fn.get("name") or ""
                    raw_args = fn.get("arguments") or "{}"
                    try:
                        parsed_args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
                    except json.JSONDecodeError as err:
                        result = {"ok": False, "error": f"Невалидный JSON аргументов для {fn_name}: {err}"}
                    else:
                        result = _execute_named_tool(fn_name, parsed_args, browser, yolo_mode=yolo_mode, conv_id=conv_id)

                    safe_result = sanitize_tool_output(
                        fn_name,
                        result,
                        extra_secrets=list(_secret_cache.values()),
                        user_id=OWNER_USER_ID,
                    )
                    print(f"[ECS-Agent] TOOL {fn_name} -> {str(safe_result)[:300]}")
                    messages.append({
                        "role": "tool",
                        "tool_call_id": tc.get("id") or f"call_{uuid.uuid4().hex[:8]}",
                        "name": fn_name,
                        "content": json.dumps(safe_result, ensure_ascii=False),
                    })
                    # Защита от тупого зацикливания на одном и том же падающем вызове (4 раза подряд)
                    if isinstance(result, dict) and result.get("ok") is False:
                        raw_args_str = str(raw_args or "")
                        err_sig = f"{fn_name}:{hashlib.sha256(raw_args_str.encode('utf-8')).hexdigest()}"
                        if err_sig == last_err_sig:
                            repeat_err_count += 1
                        else:
                            last_err_sig = err_sig
                            repeat_err_count = 1
                        if repeat_err_count >= 4:
                            log_structured("ECS-Agent", "repeated_error_loop_abort", job_id=JOB_ID, step=step, tool=fn_name)
                            final_answer = (
                                f"⚠️ Задача `{JOB_ID}` остановлена на шаге {step}: агент 4 раза подряд "
                                f"повторил один и тот же падающий вызов `{fn_name}`.\n"
                                f"Последняя ошибка: {str(result.get('error') or '')[:400]}"
                            )
                            loop_aborted = True
                            break
                    else:
                        last_err_sig = ""
                        repeat_err_count = 0
                if cancelled_by_user:
                    final_answer = f"🛑 Задача `{JOB_ID}` экстренно остановлена пользователем на шаге {step}."
                    break
                if loop_aborted:
                    break
                continue

            # Ветка B: Резервный парсер XML-тегов
            xml_map = [
                ("WRITE_FILE", "write_file"),
                ("READ_FILE", "read_file"),
                ("SHELL", "run_shell"),
                ("BROWSER", "browser_action"),
                ("SEND_FILE", "send_file"),
                ("ASK_APPROVAL", "ask_approval"),
                ("MEMORY_TOOL", "memory_tool"),
                ("EVENT_TOOL", "event_tool"),
                ("GOOGLE_TOOL", "google_tool"),
                ("MCP_TOOL", "mcp_tool"),
                ("TELETHON_TOOL", "telethon_tool"),
            ]
            executed_xml = False
            for tag_name, tool_name in xml_map:
                found, spec, parse_err = _extract_tool_call(content, tag_name)
                if found:
                    executed_xml = True
                    broken_retries = 0
                    messages.append({"role": "assistant", "content": content})
                    result = (
                        {"ok": False, "error": parse_err}
                        if parse_err
                        else _execute_named_tool(tool_name, spec, browser, yolo_mode=yolo_mode, conv_id=conv_id)
                    )
                    safe_result = sanitize_tool_output(
                        tool_name,
                        result,
                        extra_secrets=list(_secret_cache.values()),
                        user_id=OWNER_USER_ID,
                    )
                    print(f"[ECS-Agent] XML {tag_name} -> {str(safe_result)[:300]}")
                    messages.append({
                        "role": "user",
                        "content": f"[РЕЗУЛЬТАТ {tag_name}]\n{json.dumps(safe_result, ensure_ascii=False)}\n\nПродолжай работу.",
                    })
                    break
            if executed_xml:
                continue

            # Ветка C: Защита от оборванного ответа
            if _looks_like_broken_output(content, finish_reason) and broken_retries < 3:
                broken_retries += 1
                print(f"[ECS-Agent] Пойман битый/пустой ответ ({content!r}), повтор {broken_retries}/3...")
                if content:
                    messages.append({"role": "assistant", "content": content})
                hint = (
                    "Твой предыдущий ответ оборвался или содержал обрывок тега. "
                    "Вызови нужную функцию через tool calling или напиши полноценный итоговый ответ пользователю."
                    if use_native_tools
                    else "Твой предыдущий ответ оборвался. Вызови инструмент с валидным JSON и закрытым тегом или верни <END_RESPONSE>...</END_RESPONSE>."
                )
                messages.append({"role": "user", "content": hint})
                continue

            end_text = _extract_tag(content, ("END_RESPONSE", "END_RESPONCE"))
            final_answer = end_text if end_text is not None else content
            break

        if final_answer is None:
            final_answer = f"Достигнут лимит шагов ({MAX_AGENT_STEPS}) для Job {JOB_ID}."

        cached_str = f", cached {usage_totals['cached_tokens']:,}" if usage_totals["cached_tokens"] else ""
        tok_part = (
            f" | Токенов: {usage_totals['total_tokens']:,} "
            f"(in {usage_totals['prompt_tokens']:,} / out {usage_totals['completion_tokens']:,}{cached_str})"
            if usage_totals["total_tokens"]
            else ""
        )
        stats_footer = (
            f"\n\n📊 Шагов: {steps_used}/{MAX_AGENT_STEPS} | "
            f"Окно: {format_tokens_short(compact_threshold_tokens)} | "
            f"Компактизаций: {compactions_count}{tok_part}"
        )

        update_job_status("CANCELLED" if cancelled_by_user else "DONE", final_answer)
        save_assistant_reply_to_chat(final_answer, conv_id=conv_id)
        prefix = "🛑 ECS-агент остановлен" if cancelled_by_user else "✅ ECS-агент завершил задачу"
        send_telegram_message(f"{prefix} (Job `{JOB_ID}`):\n\n{final_answer}{stats_footer}")
        log_structured("ECS-Agent", "finished", job_id=JOB_ID, cancelled=cancelled_by_user, steps=steps_used)
    except Exception as err:
        err_msg = f"❌ Ошибка в ECS-агенте (Job `{JOB_ID}`): {err}"
        print(err_msg)
        update_job_status("FAILED", str(err))
        send_telegram_message(err_msg)
        raise
    finally:
        browser.close()


if __name__ == "__main__":
    main()


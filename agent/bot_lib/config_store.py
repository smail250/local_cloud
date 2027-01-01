"""
Единый реестр настроек пользователя и структурированного логирования (DynamoDB + CloudWatch).

Все параметры хранятся per-user в таблице local-cloud-bot-memory:
  - pk = "USER#<uid>", sk = "CONFIG"        — глобальные настройки (YOLO, compact_model, окна, timezone, лимиты)
  - pk = "USER#<uid>", sk = "DIGEST_PREFS"  — настройки Telethon-поллинга, дайджестов и проактивных действий
  - pk = "USER#<uid>#CHAT#<cid>", sk = "SETTINGS" — локальные настройки чата (model, active_conv_id, compact_tokens)
  - pk = "USER#<uid>", sk = "CANCEL#<op_id>" — сигнал экстренной остановки (для YOLO-режима и фоновых задач)
"""
import json
import os
import time
from datetime import datetime, timezone
from decimal import Decimal

DEFAULT_MAIN_MODEL = os.environ.get("OPENROUTER_MODEL", "mistralai/mistral-5-flash")
DEFAULT_COMPACT_MODEL = os.environ.get("OPENROUTER_COMPACT_MODEL", "mistralai/mistral-5-nano")
DEFAULT_TIMEZONE = os.environ.get("DEFAULT_TIMEZONE", "Europe/Kyiv")
DEFAULT_COMPACT_TOKENS = int(os.environ.get("CONTEXT_COMPACT_TOKENS", "128000"))

MIN_COMPACT_TOKENS = 4000
MAX_COMPACT_TOKENS = 1000000
DEFAULT_WORKING_WINDOW_MESSAGES = 30
MIN_WORKING_WINDOW_MESSAGES = 6
MAX_WORKING_WINDOW_MESSAGES = 200
DEFAULT_RAW_RETRIEVAL_LIMIT = 80
MIN_RAW_RETRIEVAL_LIMIT = 15
MAX_RAW_RETRIEVAL_LIMIT = 200
MAX_RETRIEVAL_MESSAGES = 1000

DEFAULT_USER_CONFIG = {
    "timezone": DEFAULT_TIMEZONE,
    "yolo_mode": False,
    "compact_model": DEFAULT_COMPACT_MODEL,
    "background_model": DEFAULT_COMPACT_MODEL,
    "working_window_messages": DEFAULT_WORKING_WINDOW_MESSAGES,
    "raw_retrieval_limit": DEFAULT_RAW_RETRIEVAL_LIMIT,
    "max_events_per_user": 20,
    "min_event_interval_minutes": 15,
    "auto_create_events": True,
    "telethon_poll_interval": "30m",
    "telethon_cooldown_sec": 5,
    "telethon_retention_days": 90,
    "telethon_max_msgs_per_dialog": 100,
    "media_max_bytes": 15 * 1024 * 1024,
    "video_frame_fallback": True,
}

DEFAULT_DIGEST_PREFS = {
    "enabled": True,
    "digest_mode": "scheduled",  # "scheduled" | "after_poll" | "on_demand" (poll сам по себе тихий!)
    "quiet_hours": "23:00-08:00",
    "include_dms": True,
    "include_groups": True,
    "include_channels": False,
    "vip_dialogs": [],
    "ignored_dialogs": [],
    "summary_include_dms": True,      # включать ли все личные чаты в бэкфил и чанковое саммари
    "summary_dialogs": [],            # выбранные группы/каналы (и отдельные ЛС при summary_include_dms=False)
    "summary_excluded_dialogs": [],   # отдельные чаты, исключённые из бэкфила/саммари
    "auto_index_after_backfill": True,  # автоматически запускать build_index после завершения backfill
    "digest_style": "краткий структурированный (🔴 срочно / 🟡 важно / 🟢 инфо)",
    "custom_instructions": "",
    "proactive_enabled": True,
    "proactive_scope": "all",  # "all" | "dms_and_vip" | "vip_only"
    "last_digest_at": "",      # ISO UTC метка последнего просмотренного сообщения для инкрементального after_poll
    "include_google_calendar": True,  # включать Google Calendar + Tasks в сводку (и анти-дубль контекст в after_poll)
    "include_google_gmail": True,     # включать важные непрочитанные Gmail в плановую/ручную сводку
    "last_gmail_digest_ts": 0,        # epoch (сек) последнего проверенного окна Gmail для сводок
    "proactive_auto_actions": ["gmail_draft", "gtasks_create", "gcal_create_event", "mark_read"],
    "proactive_approval_actions": ["telegram_send", "gmail_send", "gcal_delete_event"],
}


def _match_dialog_in_list(dialog_id, title, username, pref_list):
    norm = {str(x).strip().lower() for x in (pref_list or []) if str(x).strip()}
    if not norm:
        return False
    did = str(dialog_id or "").strip().lower()
    ttl = str(title or "").strip().lower()
    uname = str(username or "").strip().lower().lstrip("@")
    return (
        (did and did in norm)
        or (ttl and ttl in norm)
        or (uname and (uname in norm or f"@{uname}" in norm))
    )


def is_dialog_selected_for_summary(dialog_id, dialog_type, title, username, prefs):
    """
    Единая проверка (для UI, backfill и dialog_indexer):
    должен ли диалог попадать в архивный бэкфил и чанковый индекс саммари.
    """
    prefs = prefs or {}
    if _match_dialog_in_list(dialog_id, title, username, prefs.get("ignored_dialogs") or []):
        return False
    if _match_dialog_in_list(dialog_id, title, username, prefs.get("summary_excluded_dialogs") or []):
        return False
    if _match_dialog_in_list(dialog_id, title, username, prefs.get("summary_dialogs") or []):
        return True
    dtype = str(dialog_type or "dm").strip().lower()
    if dtype == "dm" and bool(prefs.get("summary_include_dms", True)):
        return True
    return False



def _to_plain(obj):
    """Рекурсивно конвертирует Decimal из DynamoDB в int/float для JSON-сериализации."""
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: _to_plain(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_to_plain(v) for v in obj]
    return obj


def _to_ddb_safe(obj):
    """Конвертирует float в строки/Decimal-безопасные типы для DynamoDB."""
    if isinstance(obj, float):
        return Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: _to_ddb_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_to_ddb_safe(v) for v in obj]
    return obj


def apply_openrouter_model_defaults(model, payload, purpose="main"):
    """
    Перманентно применяет параметры OpenRouter для экономии токенов и приватности (ZDR):
      - Все модели: data_collection='deny' и zdr=True (Zero Data Retention).
      - mistralai/mistral-5-nano: default_effort='high', допустимые ['max', 'high', 'low'] -> всегда 'low' + exclude=True.
      - meta/muse-ember*:
          * Провайдер: строго Google Vertex ('google-vertex'), allow_fallbacks=False, ZDR, data_collection='deny'
            (исключает роутинг на non-ZDR эндпоинт Meta).
          * Reasoning: default_effort='max', допустимые ['max', 'xhigh', 'high', 'medium', 'low', 'minimal']:
              - для компактизации/саммари/индексации (purpose='compact') -> 'minimal' + exclude=True;
              - для основного чата/ECS (purpose='main') -> 'high'.
    """
    m = str(model or "").strip().lower()
    if "mistral-5-nano" in m:
        payload.setdefault("reasoning", {"effort": "low", "exclude": True})
    elif "muse-ember" in m:
        if str(purpose or "main").strip().lower() == "compact":
            payload.setdefault("reasoning", {"effort": "minimal", "exclude": True})
        else:
            payload.setdefault("reasoning", {"effort": "high"})
        payload.setdefault(
            "provider",
            {
                "order": ["google-vertex"],
                "only": ["google-vertex"],
                "allow_fallbacks": False,
                "data_collection": "deny",
                "zdr": True,
            },
        )
    else:
        prov = payload.setdefault("provider", {})
        if isinstance(prov, dict):
            prov.setdefault("data_collection", "deny")
            prov.setdefault("zdr", True)
    return payload


def log_structured(component, action, /, **fields):
    """Пишет структурированный JSON-лог в stdout -> CloudWatch Logs (для быстрой отладки без спама в Telegram)."""
    record = {
        "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "component": component,
        "action": action,
    }
    for k, v in fields.items():
        if v is not None:
            key = f"detail_{k}" if k in ("ts", "component", "action") else k
            record[key] = _to_plain(v)
    print(f"[{component}] {json.dumps(record, ensure_ascii=False, default=str)}")


def get_global_model_config(table):
    """Читает глобальные модели бота (SYSTEM / GLOBAL_MODEL_CONFIG), единые для всех пользователей."""
    default_main = os.environ.get("OPENROUTER_MODEL", DEFAULT_MAIN_MODEL)
    default_compact = os.environ.get("OPENROUTER_COMPACT_MODEL", DEFAULT_COMPACT_MODEL)
    res = {
        "main_model": default_main,
        "compact_model": default_compact,
        "updated_at": "",
        "updated_by": "",
    }
    try:
        resp = table.get_item(Key={"pk": "SYSTEM", "sk": "GLOBAL_MODEL_CONFIG"})
        item = _to_plain(resp.get("Item") or {})
        if item.get("main_model"):
            res["main_model"] = str(item["main_model"]).strip()
        if item.get("compact_model"):
            res["compact_model"] = str(item["compact_model"]).strip()
        if item.get("updated_at"):
            res["updated_at"] = str(item["updated_at"])
        if item.get("updated_by"):
            res["updated_by"] = str(item["updated_by"])
    except Exception as err:
        log_structured("GlobalModelConfig", "read_error", error=str(err))
    return res


def set_global_model_config(table, main_model=None, compact_model=None, updated_by=""):
    """Обновляет глобальные модели бота в SYSTEM / GLOBAL_MODEL_CONFIG (только для админа)."""
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    expr_parts = ["updated_at = :ts", "updated_by = :by"]
    attr_vals = {":ts": now_iso, ":by": str(updated_by or "")}
    if main_model is not None:
        expr_parts.append("main_model = :mm")
        attr_vals[":mm"] = str(main_model).strip()
    if compact_model is not None:
        expr_parts.append("compact_model = :cm")
        attr_vals[":cm"] = str(compact_model).strip()

    table.update_item(
        Key={"pk": "SYSTEM", "sk": "GLOBAL_MODEL_CONFIG"},
        UpdateExpression="SET " + ", ".join(expr_parts),
        ExpressionAttributeValues=attr_vals,
    )
    log_structured(
        "GlobalModelConfig",
        "updated",
        main_model=main_model,
        compact_model=compact_model,
        updated_by=str(updated_by or ""),
    )
    return get_global_model_config(table)


def get_user_config(table, user_id):
    """Возвращает полный словарь глобальных настроек пользователя с дефолтами."""
    cfg = dict(DEFAULT_USER_CONFIG)
    try:
        resp = table.get_item(Key={"pk": f"USER#{user_id}", "sk": "CONFIG"})
        item = _to_plain(resp.get("Item") or {})
        for k in DEFAULT_USER_CONFIG:
            if k in item and item[k] is not None:
                cfg[k] = item[k]
    except Exception as err:
        log_structured("Config", "read_error", user_id=str(user_id), error=str(err))
    # Глобальная compact/background-модель управляется исключительно администратором через SYSTEM/GLOBAL_MODEL_CONFIG
    global_models = get_global_model_config(table)
    # Валидация числовых границ
    cfg["working_window_messages"] = max(
        MIN_WORKING_WINDOW_MESSAGES,
        min(int(cfg.get("working_window_messages") or DEFAULT_WORKING_WINDOW_MESSAGES), MAX_WORKING_WINDOW_MESSAGES),
    )
    cfg["raw_retrieval_limit"] = max(
        MIN_RAW_RETRIEVAL_LIMIT,
        min(int(cfg.get("raw_retrieval_limit") or DEFAULT_RAW_RETRIEVAL_LIMIT), MAX_RAW_RETRIEVAL_LIMIT),
    )
    cfg["max_events_per_user"] = max(1, min(int(cfg.get("max_events_per_user") or 20), 100))
    cfg["min_event_interval_minutes"] = max(5, min(int(cfg.get("min_event_interval_minutes") or 15), 1440))
    cfg["telethon_cooldown_sec"] = max(2, min(int(cfg.get("telethon_cooldown_sec") or 5), 60))
    cfg["telethon_retention_days"] = max(7, min(int(cfg.get("telethon_retention_days") or 90), 365))
    cfg["telethon_max_msgs_per_dialog"] = max(10, min(int(cfg.get("telethon_max_msgs_per_dialog") or 100), 500))
    cfg["yolo_mode"] = bool(cfg.get("yolo_mode", False))
    cfg["compact_model"] = str(global_models.get("compact_model") or DEFAULT_COMPACT_MODEL).strip()
    cfg["background_model"] = cfg["compact_model"]
    cfg["timezone"] = str(cfg.get("timezone") or DEFAULT_TIMEZONE).strip()
    return cfg


def update_user_config(table, user_id, patch):
    """Частично обновляет USER#<uid>/CONFIG через UpdateItem (никогда не затирает соседние поля)."""
    if not patch:
        return get_user_config(table, user_id)

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    expr_parts = ["#updated_at = :updated_at"]
    attr_names = {"#updated_at": "updated_at"}
    attr_vals = {":updated_at": now_iso}

    idx = 0
    for key, val in patch.items():
        if key not in DEFAULT_USER_CONFIG:
            continue
        idx += 1
        nk = f"#k{idx}"
        vk = f":v{idx}"
        attr_names[nk] = key
        attr_vals[vk] = _to_ddb_safe(val)
        expr_parts.append(f"{nk} = {vk}")

    table.update_item(
        Key={"pk": f"USER#{user_id}", "sk": "CONFIG"},
        UpdateExpression="SET " + ", ".join(expr_parts),
        ExpressionAttributeNames=attr_names,
        ExpressionAttributeValues=attr_vals,
    )
    log_structured("Config", "updated", user_id=str(user_id), keys=list(patch.keys()))
    return get_user_config(table, user_id)


def get_global_yolo(table, user_id, chat_id=None):
    """
    Читает глобальный флаг YOLO пользователя.
    Приоритет: USER#<uid>/CONFIG.yolo_mode -> обратная совместимость с SETTINGS.yolo_mode -> env YOLO_MODE.
    """
    try:
        resp = table.get_item(Key={"pk": f"USER#{user_id}", "sk": "CONFIG"})
        item = resp.get("Item") or {}
        if "yolo_mode" in item:
            return bool(item["yolo_mode"])
    except Exception:
        pass

    if chat_id is not None:
        try:
            resp = table.get_item(Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": "SETTINGS"})
            item = resp.get("Item") or {}
            if "yolo_mode" in item:
                return bool(item["yolo_mode"])
        except Exception:
            pass

    return os.environ.get("YOLO_MODE", "false").lower() == "true"


def set_global_yolo(table, user_id, enabled, chat_id=None):
    """Устанавливает глобальный флаг YOLO в USER#<uid>/CONFIG (и синхронизирует SETTINGS для обратной совместимости)."""
    enabled_bool = bool(enabled)
    update_user_config(table, user_id, {"yolo_mode": enabled_bool})
    if chat_id is not None:
        try:
            table.update_item(
                Key={"pk": f"USER#{user_id}#CHAT#{chat_id}", "sk": "SETTINGS"},
                UpdateExpression="SET yolo_mode = :y, updated_at = :ts",
                ExpressionAttributeValues={
                    ":y": enabled_bool,
                    ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                },
            )
        except Exception:
            pass
    log_structured("YOLO", "set_global", user_id=str(user_id), enabled=enabled_bool)
    return enabled_bool


def get_digest_prefs(table, user_id):
    """Читает настройки Telethon-фильтров, дайджестов и проактивных действий пользователя."""
    prefs = json.loads(json.dumps(DEFAULT_DIGEST_PREFS))
    try:
        resp = table.get_item(Key={"pk": f"USER#{user_id}", "sk": "DIGEST_PREFS"})
        item = _to_plain(resp.get("Item") or {})
        for k in DEFAULT_DIGEST_PREFS:
            if k in item and item[k] is not None:
                prefs[k] = item[k]
    except Exception as err:
        log_structured("DigestPrefs", "read_error", user_id=str(user_id), error=str(err))
    return prefs


def update_digest_prefs(table, user_id, patch):
    """Частично обновляет USER#<uid>/DIGEST_PREFS."""
    if not patch:
        return get_digest_prefs(table, user_id)

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    expr_parts = ["#updated_at = :updated_at"]
    attr_names = {"#updated_at": "updated_at"}
    attr_vals = {":updated_at": now_iso}

    idx = 0
    for key, val in patch.items():
        if key not in DEFAULT_DIGEST_PREFS:
            continue
        idx += 1
        nk = f"#p{idx}"
        vk = f":p{idx}"
        attr_names[nk] = key
        attr_vals[vk] = _to_ddb_safe(val)
        expr_parts.append(f"{nk} = {vk}")

    table.update_item(
        Key={"pk": f"USER#{user_id}", "sk": "DIGEST_PREFS"},
        UpdateExpression="SET " + ", ".join(expr_parts),
        ExpressionAttributeNames=attr_names,
        ExpressionAttributeValues=attr_vals,
    )
    log_structured("DigestPrefs", "updated", user_id=str(user_id), keys=list(patch.keys()))
    return get_digest_prefs(table, user_id)


def set_emergency_cancel(table, user_id, op_id, reason="user_emergency_stop"):
    """Ставит флаг экстренной остановки операции (используется кнопкой [🛑 Остановить] в YOLO-режиме)."""
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    table.put_item(
        Item={
            "pk": f"USER#{user_id}",
            "sk": f"CANCEL#{op_id}",
            "op_id": str(op_id),
            "cancelled": True,
            "reason": str(reason),
            "created_at": now_iso,
            "expires_at": int(time.time()) + 3600,
        }
    )
    log_structured("EmergencyCancel", "triggered", user_id=str(user_id), op_id=str(op_id), reason=reason)


def is_emergency_cancelled(table, user_id, op_id):
    """Проверяет, нажал ли пользователь кнопку экстренной отмены для op_id."""
    if not op_id:
        return False
    try:
        resp = table.get_item(Key={"pk": f"USER#{user_id}", "sk": f"CANCEL#{op_id}"})
        item = resp.get("Item") or {}
        return bool(item.get("cancelled"))
    except Exception:
        return False


def get_user_chat_id(table, user_id):
    """Возвращает сохранённый primary chat_id для уведомлений пользователя (по умолчанию равен int(user_id) для ЛС)."""
    try:
        resp = table.get_item(Key={"pk": f"USER#{user_id}", "sk": "PROFILE"})
        item = resp.get("Item") or {}
        if item.get("primary_chat_id"):
            return int(item["primary_chat_id"])
    except Exception:
        pass
    try:
        return int(user_id)
    except (TypeError, ValueError):
        return None


def remember_user_chat_id(table, user_id, chat_id):
    """Запоминает primary_chat_id в профиле (без перезаписи role/enabled)."""
    try:
        table.update_item(
            Key={"pk": f"USER#{user_id}", "sk": "PROFILE"},
            UpdateExpression="SET primary_chat_id = :cid, last_seen_at = :ts",
            ExpressionAttributeValues={
                ":cid": int(chat_id),
                ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
        )
    except Exception:
        pass

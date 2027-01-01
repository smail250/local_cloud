"""
Изолированный Single-Actor Telethon Worker (Lambda #4: local-cloud-bot-telethon).

4-уровневая защита от параллельных MTProto-сессий и бана Telegram:
  1. Единственная Lambda с IAM-доступом к SSM-префиксу `/local-cloud-bot/telethon/*`.
  2. Вызывается строго из SQS FIFO `local-cloud-bot-telethon.fifo` с `MessageGroupId = "user-<uid>"`,
     `batch_size = 1`, `visibility_timeout = 300s`, `maxReceiveCount = 1` -> DLQ (никаких накладывающихся ретраев!).
  3. Распределённый атомарный Lease Lock + Post-Disconnect Cooldown в DynamoDB:
     `pk = "LOCK#TELETHON", sk = "USER#<uid>"` (cooldown по умолчанию 5s после `client.disconnect()`).
  4. Операционная гигиена: отдельная облачная `StringSession` на юзера, явные метаданные устройства,
     инкрементальные курсоры (`min_id`), jitter-паузы `0.3–0.7s` между диалогами, мягкий стоп при `FloodWaitError`.

Тихий режим логирования:
  - При `op="poll"` НЕ отправляет уведомлений пользователю в Telegram о самом факте срабатывания EventBridge.
  - Вся диагностика (диалоги, кол-во сообщений, курсоры, lock/cooldown, ошибки, длительность) пишется
    структурированным JSON в CloudWatch Logs.
"""
import asyncio
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

# Поддержка локального запуска из корня репозитория (в Lambda zip bot_lib/ лежит в корне рядом с этим файлом)
_HERE = Path(__file__).resolve().parent
if (_HERE / "agent" / "bot_lib").is_dir() and str(_HERE / "agent") not in sys.path:
    sys.path.insert(0, str(_HERE / "agent"))

from bot_lib.config_store import (
    DEFAULT_COMPACT_MODEL,
    _to_plain,
    apply_openrouter_model_defaults,
    get_digest_prefs,
    get_user_chat_id,
    get_user_config,
    is_dialog_selected_for_summary,
    log_structured,
    update_digest_prefs,
)
from bot_lib.events_client import TELETHON_POLL_EVENT_ID, mark_event_run
from bot_lib.memory_tools import coalesce_messages, save_daily_summary

AWS_REGION = os.environ.get("AWS_REGION", "eu-central-1")
DYNAMODB_TABLE = os.environ.get("DYNAMODB_TABLE", "local-cloud-bot-memory")
TELETHON_SESSION_PREFIX = os.environ.get("TELETHON_SESSION_PREFIX", "/local-cloud-bot/telethon/user-")
OPENROUTER_API_KEY_PARAM = os.environ.get("OPENROUTER_API_KEY_PARAM", "/local-cloud-bot/openrouter-api-key")
TELEGRAM_TOKEN_PARAM = os.environ.get("TELEGRAM_TOKEN_PARAM", "/local-cloud-bot/telegram-bot-token")
BOT_QUEUE_URL = os.environ.get("BOT_QUEUE_URL", "")
TELETHON_QUEUE_URL = os.environ.get("TELETHON_QUEUE_URL", "")

ssm_client = boto3.client("ssm", region_name=AWS_REGION)
sqs_client = boto3.client("sqs", region_name=AWS_REGION)
dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)

_secret_cache = {}
LEASE_DURATION_SEC = 180
MAX_DIALOGS_PER_POLL = 40
BACKFILL_SOFT_DEADLINE_SEC = 75.0
BACKFILL_PAGE_LIMIT = 100
BACKFILL_DEFAULT_MAX_PER_DIALOG = 200000
BACKFILL_STALE_RESUME_SEC = 180


def _table():
    return dynamodb.Table(os.environ.get("DYNAMODB_TABLE", DYNAMODB_TABLE))


def _get_secret(param_name):
    if param_name in _secret_cache:
        return _secret_cache[param_name]
    resp = ssm_client.get_parameter(Name=param_name, WithDecryption=True)
    val = resp["Parameter"]["Value"]
    _secret_cache[param_name] = val
    return val


def _load_telethon_credentials(user_id):
    """
    Читает JSON-секрет пользователя из SSM `/local-cloud-bot/telethon/user-<uid>`:
      {"api_id": 12345, "api_hash": "...", "string_session": "...", "device_model": "...", ...}
    """
    param = f"{TELETHON_SESSION_PREFIX}{user_id}"
    try:
        raw = _get_secret(param)
    except Exception as err:
        log_structured("TelethonAuth", "missing_ssm", user_id=str(user_id), param=param, error=str(err))
        return None
    if not raw or raw.startswith("CHANGE_ME"):
        return None
    try:
        data = json.loads(raw)
        if data.get("api_id") and data.get("api_hash") and data.get("string_session"):
            return data
    except json.JSONDecodeError:
        log_structured("TelethonAuth", "invalid_json", user_id=str(user_id), param=param)
    return None


# =============================================================================
# 1. РАСПРЕДЕЛЁННЫЙ LEASE LOCK + COOLDOWN В DYNAMODB (ЗАЩИТА ОТ ГОНКИ MTPROTO)
# =============================================================================
def acquire_telethon_lock(table, user_id, owner_token, lease_sec=LEASE_DURATION_SEC):
    """
    Атомарно захватывает lock `pk='LOCK#TELETHON', sk='USER#<uid>'`.
    Если lock занят или ещё не прошёл post-disconnect cooldown — возвращает (False, wait_sec, reason).
    """
    now = int(time.time())
    lease_until = now + int(lease_sec)
    try:
        table.put_item(
            Item={
                "pk": "LOCK#TELETHON",
                "sk": f"USER#{user_id}",
                "owner": owner_token,
                "acquired_at": now,
                "lease_until": lease_until,
                "cooldown_until": 0,
                "expires_at": now + 3600,
            },
            ConditionExpression=(
                "attribute_not_exists(pk) OR "
                "(lease_until < :now AND (attribute_not_exists(cooldown_until) OR cooldown_until <= :now))"
            ),
            ExpressionAttributeValues={":now": now},
        )
        log_structured("TelethonLock", "acquired", user_id=str(user_id), owner=owner_token, lease_until=lease_until)
        return True, 0, "acquired"
    except ClientError as err:
        if err.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
            raise
        existing = _to_plain((table.get_item(Key={"pk": "LOCK#TELETHON", "sk": f"USER#{user_id}"})).get("Item") or {})
        lease_rem = max(0, int(existing.get("lease_until") or 0) - now)
        cool_rem = max(0, int(existing.get("cooldown_until") or 0) - now)
        if lease_rem > 0:
            log_structured("TelethonLock", "busy_lease", user_id=str(user_id), lease_remaining_sec=lease_rem)
            return False, lease_rem, "active_lease"
        if cool_rem > 0:
            log_structured("TelethonLock", "cooldown_wait", user_id=str(user_id), cooldown_remaining_sec=cool_rem)
            return False, cool_rem, "cooldown"
        return False, 2, "race"


def release_telethon_lock(table, user_id, owner_token, cooldown_sec=5):
    """Снимает lock ПОСЛЕ client.disconnect() и выставляет post-disconnect cooldown (по умолчанию 5s)."""
    now = int(time.time())
    cooldown_until = now + max(2, int(cooldown_sec))
    try:
        table.update_item(
            Key={"pk": "LOCK#TELETHON", "sk": f"USER#{user_id}"},
            UpdateExpression="SET lease_until = :zero, cooldown_until = :cool, released_at = :now, expires_at = :exp",
            ConditionExpression="#o = :owner",
            ExpressionAttributeNames={"#o": "owner"},
            ExpressionAttributeValues={
                ":zero": 0,
                ":cool": cooldown_until,
                ":now": now,
                ":exp": now + 3600,
                ":owner": owner_token,
            },
        )
        log_structured("TelethonLock", "released", user_id=str(user_id), cooldown_sec=cooldown_sec)
    except Exception as err:
        log_structured("TelethonLock", "release_warn", user_id=str(user_id), error=str(err))


def _check_flood_wait(table, user_id):
    resp = table.get_item(Key={"pk": f"TG_INBOX#{user_id}", "sk": "META"})
    item = _to_plain(resp.get("Item") or {})
    until = int(item.get("flood_wait_until") or 0)
    now = int(time.time())
    return max(0, until - now)


def _set_flood_wait(table, user_id, seconds):
    until = int(time.time()) + int(seconds) + 5
    table.update_item(
        Key={"pk": f"TG_INBOX#{user_id}", "sk": "META"},
        UpdateExpression="SET flood_wait_until = :u, updated_at = :ts",
        ExpressionAttributeValues={
            ":u": until,
            ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
    )


def _describe_telethon_media(msg):
    """Компактная метка медиа из Telethon Message (без скачивания тяжёлых байтов в фоне)."""
    if getattr(msg, "photo", None):
        return "[photo]"
    if getattr(msg, "video_note", None):
        dur = getattr(getattr(msg, "file", None), "duration", None)
        return f"[video_note {dur}s]" if dur else "[video_note]"
    if getattr(msg, "video", None):
        dur = getattr(getattr(msg, "file", None), "duration", None)
        return f"[video {dur}s]" if dur else "[video]"
    if getattr(msg, "voice", None):
        dur = getattr(getattr(msg, "file", None), "duration", None)
        return f"[voice {dur}s]" if dur else "[voice]"
    if getattr(msg, "audio", None):
        return "[audio]"
    if getattr(msg, "gif", None):
        return "[gif]"
    if getattr(msg, "sticker", None):
        return "[sticker]"
    if getattr(msg, "document", None):
        name = getattr(getattr(msg, "file", None), "name", "") or "file"
        return f"[document {name[:40]}]"
    return ""


def _dialog_type_of(dialog):
    if getattr(dialog, "is_user", False):
        return "dm"
    if getattr(dialog, "is_channel", False) and not getattr(dialog, "is_group", False):
        return "channel"
    return "group"


def _should_poll_dialog(dialog_id, dialog_type, dialog_title, username, prefs, bot_username=""):
    """Фильтр диалогов по DIGEST_PREFS (ЛС / группы / каналы / VIP / summary_dialogs / ignored)."""
    did_str = str(dialog_id)
    ignored = {str(x).lower() for x in (prefs.get("ignored_dialogs") or [])}
    vips = {str(x).lower() for x in (prefs.get("vip_dialogs") or [])}
    summary_dlgs = {str(x).lower() for x in (prefs.get("summary_dialogs") or [])}

    # Никогда не поллим самого себя (бота), чтобы не было петли
    if bot_username and username and username.lower() == bot_username.lower():
        return False

    if did_str.lower() in ignored or (username and username.lower() in ignored) or dialog_title.lower() in ignored:
        return False

    if did_str.lower() in vips or (username and username.lower() in vips) or dialog_title.lower() in vips:
        return True

    if did_str.lower() in summary_dlgs or (username and username.lower() in summary_dlgs) or dialog_title.lower() in summary_dlgs:
        return True

    if dialog_type == "dm":
        return bool(prefs.get("include_dms", True))
    if dialog_type == "group":
        return bool(prefs.get("include_groups", True))
    if dialog_type == "channel":
        return bool(prefs.get("include_channels", False))
    return False


def _call_openrouter_compact(model, messages):
    """Лёгкий вызов OpenRouter для фонового саммари/индексации (минимальный reasoning для экономии токенов)."""
    api_key = _get_secret(OPENROUTER_API_KEY_PARAM)
    payload = {"model": model, "messages": messages, "max_tokens": 1500}
    apply_openrouter_model_defaults(model, payload, purpose="compact")
    req = urllib.request.Request(
        url="https://openrouter.ai/api/v1/chat/completions",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
            "HTTP-Referer": "https://github.com/local-cloud-bot",
            "X-Title": "Local Cloud Bot Telethon",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        body = json.loads(resp.read().decode("utf-8"))
        usage = body.get("usage") or {}
        comp_det = usage.get("completion_tokens_details") or {}
        log_structured(
            "OpenRouterCompact",
            "ok",
            model=body.get("model", model),
            prompt_tok=usage.get("prompt_tokens", 0),
            comp_tok=usage.get("completion_tokens", 0),
            reason_tok=comp_det.get("reasoning_tokens", 0),
        )
        return (body["choices"][0]["message"].get("content") or "").strip()


DAILY_SUMMARY_MIN_INTERVAL_SEC = 6 * 3600
DAILY_SUMMARY_FORCE_INTERVAL_SEC = 12 * 3600
DAILY_SUMMARY_MIN_NEW_MSGS = 30
DAILY_SUMMARY_INITIAL_MIN_MSGS = 15


def _refresh_daily_summary_if_needed(table, user_id, day_str, compact_model, prefs=None):
    """
    Инкрементально обновляет дневное саммари TG_INBOX#<uid>/SUMMARY#<day> через compact_model:
      - Не чаще 1 раза в 6 часов на один день (экономит ~95% токенов и RCU).
      - Исключает ignored_dialogs пользователя.
      - Если прошлое саммари с last_msg_ts уже есть — читает из DynamoDB и шлёт в LLM СТРОГО только
        новые сообщения после last_msg_ts + краткий текст предыдущего саммари (без повторной отправки старого!).
      - Требует >= 30 новых не-игнорируемых сообщений (либо >= 12 часов и хотя бы 1 новое).
      - Для первой сборки текущего дня ждёт минимум 15 сообщений (для прошлых дней — 5).
    """
    now_utc = datetime.now(timezone.utc)
    existing = None
    elapsed_sec = None
    try:
        ex_resp = table.get_item(Key={"pk": f"TG_INBOX#{user_id}", "sk": f"SUMMARY#{day_str}"})
        existing = _to_plain(ex_resp.get("Item") or {}) or None
    except Exception:
        existing = None

    if existing and existing.get("updated_at"):
        try:
            prev_dt = datetime.fromisoformat(str(existing["updated_at"]).replace("Z", "+00:00"))
            if prev_dt.tzinfo is None:
                prev_dt = prev_dt.replace(tzinfo=timezone.utc)
            elapsed_sec = (now_utc - prev_dt.astimezone(timezone.utc)).total_seconds()
            if elapsed_sec < DAILY_SUMMARY_MIN_INTERVAL_SEC:
                return False
        except ValueError:
            elapsed_sec = None

    if prefs is None:
        prefs = get_digest_prefs(table, user_id)
    ignored_set = {str(x).strip().lower() for x in (prefs.get("ignored_dialogs") or []) if str(x).strip()}

    prev_last_ts = str((existing or {}).get("last_msg_ts") or "").strip()
    prev_summary = str((existing or {}).get("summary") or "").strip()
    prev_cnt = int((existing or {}).get("msg_count") or 0)
    is_incremental = bool(existing and prev_last_ts and prev_summary)

    if is_incremental:
        kce = Key("gsi1pk").eq(f"TG_INBOX#{user_id}#DAY#{day_str}") & Key("gsi1sk").between(
            f"{prev_last_ts}~",
            f"{day_str}T23:59:59.999999Z~",
        )
    else:
        kce = Key("gsi1pk").eq(f"TG_INBOX#{user_id}#DAY#{day_str}")

    resp = table.query(
        IndexName="timeline-index",
        KeyConditionExpression=kce,
        ScanIndexForward=False,
        Limit=300,
    )
    raw_items = [_to_plain(it) for it in resp.get("Items", [])]
    if ignored_set:
        items = [
            it
            for it in raw_items
            if str(it.get("dialog_id") or "").strip().lower() not in ignored_set
            and str(it.get("dialog_title") or "").strip().lower() not in ignored_set
        ]
    else:
        items = raw_items
    items.reverse()
    if not items:
        return False

    newest_ts = max((str(it.get("created_at") or "") for it in items), default="")
    today_str = now_utc.strftime("%Y-%m-%d")

    if existing:
        if is_incremental:
            new_since_last = len(items)
        else:
            new_since_last = max(0, len(items) - prev_cnt) if len(items) < 300 else DAILY_SUMMARY_MIN_NEW_MSGS
        if new_since_last <= 0:
            return False
        if new_since_last < DAILY_SUMMARY_MIN_NEW_MSGS and (elapsed_sec is None or elapsed_sec < DAILY_SUMMARY_FORCE_INTERVAL_SEC):
            return False
    else:
        min_initial = DAILY_SUMMARY_INITIAL_MIN_MSGS if day_str == today_str else 5
        if len(items) < min_initial:
            return False

    lines = coalesce_messages(items, include_dialog_title=True)
    if not lines:
        return False
    transcript = "\n".join(lines)[:20000]

    if is_incremental:
        sys_prompt = (
            "Обнови краткую фактологическую сводку дня (до 1500 символов) на русском. "
            "Тебе дано предыдущее саммари и ТОЛЬКО новые сообщения после него. "
            "Интегрируй новые темы, договорённости и вопросы без ответа, сохранив ключевое из прошлого саммари и #id сообщений."
        )
        user_payload = (
            f"Дата: {day_str}\n\n"
            f"[Предыдущее саммари]:\n{prev_summary[:2000]}\n\n"
            f"[Новые сообщения после {prev_last_ts[:19]}]:\n{transcript}"
        )
        new_total_cnt = prev_cnt + len(items)
    else:
        sys_prompt = (
            "Сожми переписки дня в краткую фактологическую сводку (до 1500 символов) на русском. "
            "Сохрани ключевые темы по собеседникам, договорённости, вопросы без ответа и #id сообщений."
        )
        user_payload = f"Дата: {day_str}\n\n{transcript}"
        new_total_cnt = len(items)

    try:
        summary = _call_openrouter_compact(
            compact_model,
            [
                {"role": "system", "content": sys_prompt},
                {"role": "user", "content": user_payload},
            ],
        )
        if summary:
            save_daily_summary(table, user_id, day_str, summary, msg_count=new_total_cnt, last_msg_ts=newest_ts)
            log_structured(
                "TelethonSummary",
                "updated",
                user_id=str(user_id),
                date=day_str,
                msgs=len(items),
                total_msgs=new_total_cnt,
                incremental=is_incremental,
                model=compact_model,
            )
            return True
    except Exception as err:
        log_structured("TelethonSummary", "error", user_id=str(user_id), date=day_str, error=str(err))
    return False


def _save_telethon_req_result(table, req_id, user_id, status, result):
    if not req_id:
        return
    table.put_item(
        Item={
            "pk": f"TELETHON_REQ#{req_id}",
            "sk": "STATE",
            "req_id": str(req_id),
            "user_id": str(user_id),
            "status": status,
            "result": json.dumps(result, ensure_ascii=False)[:350000],
            "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "expires_at": int(time.time()) + 3600,
        }
    )


def _normalize_title_words(text):
    """Нормализует название чата/запроса: убирает эмодзи, пунктуацию, подчёркивания."""
    cleaned = re.sub(r"[^\w]+", " ", str(text or "").lower().replace("_", " "), flags=re.UNICODE)
    return " ".join(cleaned.split())


def _normalize_title_compact(text):
    return _normalize_title_words(text).replace(" ", "")


def _matches_target_keywords(dialog_id, title, username, keywords):
    """Гибкое сопоставление диалога со списком ключевых названий/ID (устойчиво к эмодзи, пробелам, '_' и регистру)."""
    if not keywords:
        return False
    did_str = str(dialog_id or "").strip().lower()
    uname_low = str(username or "").strip().lower().lstrip("@")
    title_words = _normalize_title_words(title)
    title_compact = _normalize_title_compact(title)

    for raw_kw in keywords:
        kw = str(raw_kw or "").strip()
        if not kw:
            continue
        kw_low = kw.lower().lstrip("@")
        if kw_low == did_str or (uname_low and kw_low == uname_low):
            return True
        kw_words = _normalize_title_words(kw)
        kw_compact = _normalize_title_compact(kw)
        if not kw_compact:
            continue
        if kw_compact in title_compact:
            return True
        tokens = [tok for tok in kw_words.split() if len(tok) >= 3]
        if len(tokens) >= 2 and all(tok in title_compact for tok in tokens):
            return True
    return False


def _extract_input_peer_meta(dlg):
    """Сериализует InputPeer диалога (peer_type, peer_id, access_hash) для без-RPC восстановления в следующих чанках."""
    ie = getattr(dlg, "input_entity", None)
    if ie is None:
        return "unknown", 0, "0"
    cls_name = type(ie).__name__
    if cls_name == "InputPeerSelf":
        return "self", 0, "0"
    if cls_name == "InputPeerUser":
        return "user", int(getattr(ie, "user_id", 0)), str(int(getattr(ie, "access_hash", 0)))
    if cls_name == "InputPeerChannel":
        return "channel", int(getattr(ie, "channel_id", 0)), str(int(getattr(ie, "access_hash", 0)))
    if cls_name == "InputPeerChat":
        return "chat", int(getattr(ie, "chat_id", 0)), "0"
    return "unknown", 0, "0"


def _reconstruct_input_peer(entry):
    """Восстанавливает Telethon InputPeer из сериализованной записи очереди backfill."""
    from telethon.tl.types import InputPeerChannel, InputPeerChat, InputPeerSelf, InputPeerUser

    pt = str(entry.get("pt") or "")
    pid = int(entry.get("pid") or 0)
    ah = int(str(entry.get("ah") or "0"))
    if pt == "self":
        return InputPeerSelf()
    if pt == "user" and pid:
        return InputPeerUser(pid, ah)
    if pt == "channel" and pid:
        return InputPeerChannel(pid, ah)
    if pt == "chat" and pid:
        return InputPeerChat(pid)
    return None


def _load_all_cursors(table, user_id):
    """Загружает все CURSOR#* пользователя с пагинацией."""
    cursors = {}
    kwargs = {
        "KeyConditionExpression": Key("pk").eq(f"TG_INBOX#{user_id}") & Key("sk").begins_with("CURSOR#"),
    }
    while True:
        resp = table.query(**kwargs)
        for it in resp.get("Items", []):
            plain = _to_plain(it)
            did = str(plain.get("dialog_id") or "")
            if did:
                cursors[did] = plain
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key
    return cursors


def _get_backfill_job(table, user_id):
    resp = table.get_item(Key={"pk": f"TG_INBOX#{user_id}", "sk": "BACKFILL#ACTIVE"})
    item = resp.get("Item")
    return _to_plain(item) if item else None


def _save_backfill_job(table, user_id, job):
    item = dict(job)
    item["pk"] = f"TG_INBOX#{user_id}"
    item["sk"] = "BACKFILL#ACTIVE"
    item["updated_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    table.put_item(Item=item)


def _format_backfill_status(job):
    if not job:
        return {"ok": True, "op": "backfill", "status": "none", "note": "Активных или завершённых задач backfill нет."}
    queue = job.get("queue") or []
    done_cnt = sum(1 for q in queue if q.get("done"))
    pending = [q for q in queue if not q.get("done")]
    key_entries = [
        {
            "dialog_id": q.get("did"),
            "title": q.get("t"),
            "type": q.get("dt"),
            "fetched": int(q.get("cnt") or 0),
            "done": bool(q.get("done")),
            "oldest_msg_at": q.get("min_ts") or "",
        }
        for q in queue
        if q.get("key")
    ]
    return {
        "ok": True,
        "op": "backfill",
        "job_id": job.get("job_id") or "",
        "status": job.get("status") or "unknown",
        "chunks_run": int(job.get("chunks_run") or 0),
        "dialogs_total": len(queue),
        "dialogs_done": done_cnt,
        "dialogs_pending": len(pending),
        "total_fetched": int(job.get("total_fetched") or 0),
        "matched_key_dialogs": key_entries,
        "current_dialog": pending[0].get("t") if pending else "",
        "started_at": job.get("started_at") or "",
        "updated_at": job.get("updated_at") or "",
        "completed_at": job.get("completed_at") or "",
        "flood_wait_sec": int(job.get("flood_wait_sec") or 0),
    }


def _send_telegram_notice(chat_id, text):
    """Отправляет разовое служебное уведомление пользователю (например, о завершении backfill или индексации)."""
    if not chat_id or not text:
        return False
    try:
        token = _get_secret(TELEGRAM_TOKEN_PARAM)
        if not token or token.startswith("CHANGE_ME"):
            return False
        from bot_lib.tg_markdown import markdown_to_telegram_html

        html_text = markdown_to_telegram_html(str(text))[:4000]
        payload = json.dumps(
            {"chat_id": int(chat_id), "text": html_text, "parse_mode": "HTML"},
            ensure_ascii=False,
        ).encode("utf-8")
        req = urllib.request.Request(
            url=f"https://api.telegram.org/bot{token}/sendMessage",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10):
            return True
    except Exception as err:
        log_structured("TelethonNotice", "send_error", chat_id=str(chat_id), error=str(err))
        return False


def _enqueue_telethon_self(payload, user_id, dedup_id):
    q_url = os.environ.get("TELETHON_QUEUE_URL", TELETHON_QUEUE_URL).strip()
    if not q_url:
        log_structured("TelethonBackfill", "missing_queue_url", user_id=str(user_id))
        return False
    sqs_client.send_message(
        QueueUrl=q_url,
        MessageBody=json.dumps(payload, ensure_ascii=False),
        MessageGroupId=f"user-{user_id}",
        MessageDeduplicationId=str(dedup_id)[:120],
    )
    return True


def _extract_sender_label(snd, fallback):
    if not snd:
        return fallback
    fn = getattr(snd, "first_name", "") or ""
    ln = getattr(snd, "last_name", "") or ""
    title_s = getattr(snd, "title", "") or ""
    uname_s = getattr(snd, "username", "") or ""
    return (" ".join(p for p in (fn, ln) if p).strip() or title_s or uname_s or fallback)[:80]


def _write_message_batch(table, items):
    if not items:
        return
    if hasattr(table, "batch_writer"):
        with table.batch_writer(overwrite_by_pkeys=["pk", "sk"]) as batch:
            for it in items:
                batch.put_item(Item=it)
    else:
        for it in items:
            table.put_item(Item=it)


def _should_auto_resume_backfill(job):
    """Проверяет, есть ли незавершённый backfill, который стоит мягко продолжить после паузы/FloodWait."""
    if not job:
        return False
    status = str(job.get("status") or "")
    if status not in ("running", "paused_flood"):
        return False
    queue = job.get("queue") or []
    if not any(not q.get("done") for q in queue):
        return False
    if status == "paused_flood":
        return True
    updated_str = str(job.get("updated_at") or "")
    try:
        dt = datetime.fromisoformat(updated_str.replace("Z", "+00:00"))
        age_sec = (datetime.now(timezone.utc) - dt).total_seconds()
        return age_sec >= BACKFILL_STALE_RESUME_SEC
    except Exception:
        return True


async def _run_telethon_operation(user_id, payload, creds, table):
    """Выполняет операцию внутри защищённой MTProto-сессии (вызывается строго под DynamoDB Lease Lock)."""
    from telethon import TelegramClient
    from telethon.errors import FloodWaitError
    from telethon.sessions import StringSession

    op = str(payload.get("op") or "poll").strip().lower()
    cfg = get_user_config(table, user_id)
    prefs = get_digest_prefs(table, user_id)

    client = TelegramClient(
        StringSession(creds["string_session"]),
        int(creds["api_id"]),
        str(creds["api_hash"]),
        device_model=str(creds.get("device_model") or "Linux Cloud Agent"),
        system_version=str(creds.get("system_version") or "Ubuntu 24.04"),
        app_version=str(creds.get("app_version") or "2.0.0"),
        lang_code="uk",
        system_lang_code="uk-UA",
        flood_sleep_threshold=0,  # Не спим в Lambda — сразу ловим FloodWaitError и выходим чисто!
    )

    started_at = time.time()
    try:
        await client.connect()
        if not await client.is_user_authorized():
            log_structured("TelethonSession", "not_authorized", user_id=str(user_id))
            return {"ok": False, "error": "Telethon StringSession не авторизована или отозвана. Перезапусти scripts/telethon_login.py."}

        # ---- OP: SYNC_DIALOGS (быстрая загрузка списка чатов и групп для UI без скачивания истории) ----
        if op == "sync_dialogs":
            limit = max(20, min(int(payload.get("limit") or 200), 500))
            include_bots = bool(payload.get("include_bots", False))
            all_dialogs = await client.get_dialogs(limit=limit)
            now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            synced = 0
            groups_cnt = 0
            dms_cnt = 0
            for dlg in all_dialogs:
                did = str(dlg.id)
                dtype = _dialog_type_of(dlg)
                dtitle = str(getattr(dlg, "name", "") or did)[:100]
                ent = getattr(dlg, "entity", None)
                username = str(getattr(ent, "username", "") or "")[:40]
                is_bot = bool(getattr(ent, "bot", False))
                if (is_bot and not include_bots) or did == "777000":
                    continue
                dlg_dt = getattr(dlg, "date", None)
                if dlg_dt is not None:
                    if dlg_dt.tzinfo is None:
                        dlg_dt = dlg_dt.replace(tzinfo=timezone.utc)
                    dlg_iso = dlg_dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                else:
                    dlg_iso = now_iso
                table.update_item(
                    Key={"pk": f"TG_INBOX#{user_id}", "sk": f"CURSOR#{did}"},
                    UpdateExpression=(
                        "SET dialog_id = :did, dialog_title = :t, dialog_type = :dt, username = :u, "
                        "last_msg_id = if_not_exists(last_msg_id, :zero), "
                        "total_stored = if_not_exists(total_stored, :zero), "
                        "last_msg_at = if_not_exists(last_msg_at, :lma), "
                        "updated_at = :now"
                    ),
                    ExpressionAttributeValues={
                        ":did": did,
                        ":t": dtitle,
                        ":dt": dtype,
                        ":u": username,
                        ":zero": 0,
                        ":lma": dlg_iso,
                        ":now": now_iso,
                    },
                )
                synced += 1
                if dtype == "dm":
                    dms_cnt += 1
                else:
                    groups_cnt += 1
            elapsed_ms = int((time.time() - started_at) * 1000)
            res_sync = {
                "ok": True,
                "op": "sync_dialogs",
                "synced": synced,
                "dms": dms_cnt,
                "groups": groups_cnt,
                "elapsed_ms": elapsed_ms,
            }
            log_structured("TelethonSyncDialogs", "completed", user_id=str(user_id), **res_sync)
            return res_sync

        # ---- OP: BACKFILL (разовый возобновляемый сбор многолетней истории чатов и ключевых групп) ----
        if op == "backfill":
            action = str(payload.get("action") or "start").strip().lower()
            soft_deadline = started_at + float(payload.get("soft_deadline_sec") or BACKFILL_SOFT_DEADLINE_SEC)
            cursors = _load_all_cursors(table, user_id)
            job = _get_backfill_job(table, user_id)

            if action == "start" or not job or job.get("status") in ("completed", "cancelled"):
                eff_prefs = dict(prefs)
                if "include_all_dms" in payload and payload.get("include_all_dms") is not None:
                    eff_prefs["summary_include_dms"] = bool(payload.get("include_all_dms"))
                include_all_dms = bool(eff_prefs.get("summary_include_dms", True))
                include_bots = bool(payload.get("include_bots", False))
                include_service = bool(payload.get("include_service", False))
                permanent_archive = bool(payload.get("permanent_archive", True))
                auto_index = bool(payload.get("auto_index", prefs.get("auto_index_after_backfill", True)))
                force_rescan = bool(payload.get("force", False))
                skip_already_done = bool(payload.get("skip_already_backfilled", True)) and not force_rescan
                target_keywords = [str(k).strip() for k in (payload.get("target_keywords") or []) if str(k).strip()]
                max_per_dialog = max(
                    100,
                    min(int(payload.get("max_messages_per_dialog") or BACKFILL_DEFAULT_MAX_PER_DIALOG), 500000),
                )
                dialog_scan_limit = max(50, min(int(payload.get("dialog_scan_limit") or 500), 1000))
                notify_chat_id = str(payload.get("notify_chat_id") or get_user_chat_id(table, user_id) or "")
                job_id = str(payload.get("job_id") or uuid.uuid4().hex[:10])

                me = await client.get_me()
                my_uid = str(getattr(me, "id", "") or user_id)
                all_dialogs = await client.get_dialogs(limit=dialog_scan_limit)

                small_key_entries = []
                dm_entries = []
                large_key_entries = []
                vip_to_add = []
                skipped_already_done = 0

                for dlg in all_dialogs:
                    did = str(dlg.id)
                    dtype = _dialog_type_of(dlg)
                    dtitle = str(getattr(dlg, "name", "") or did)[:80]
                    ent = getattr(dlg, "entity", None)
                    username = str(getattr(ent, "username", "") or "")[:40]
                    is_bot = bool(getattr(ent, "bot", False))
                    is_service = did == "777000"
                    is_self = did == my_uid or did == str(user_id)

                    is_kw_match = _matches_target_keywords(did, dtitle, username, target_keywords)
                    is_summary_match = is_dialog_selected_for_summary(did, dtype, dtitle, username, eff_prefs)
                    if not (is_kw_match or is_summary_match):
                        continue
                    if not is_kw_match:
                        if is_bot and not include_bots:
                            continue
                        if is_service and not include_service:
                            continue

                    if skip_already_done and bool((cursors.get(did) or {}).get("backfill_done")):
                        skipped_already_done += 1
                        continue

                    is_key_match = is_kw_match or (dtype != "dm" and is_summary_match)
                    pt, pid, ah = _extract_input_peer_meta(dlg)
                    if pt == "unknown" and is_self:
                        pt = "self"
                    top_id = int(getattr(getattr(dlg, "message", None), "id", 0) or 0)
                    entry = {
                        "did": did,
                        "t": dtitle,
                        "dt": dtype,
                        "u": username,
                        "key": bool(is_key_match),
                        "pt": pt,
                        "pid": pid,
                        "ah": ah,
                        "oid": 0,
                        "done": False,
                        "cnt": 0,
                        "min_ts": "",
                        "max_id": 0,
                        "max_ts": "",
                    }
                    if is_key_match:
                        if is_kw_match:
                            vip_to_add.append(did)
                        # Обычные группы (pt == "chat") используют общий глобальный счётчик msg_id (как ЛС),
                        # поэтому их top_id большой даже при сотне сообщений — ставим их в приоритет первыми!
                        if pt == "chat" or top_id < 15000:
                            small_key_entries.append(entry)
                        else:
                            large_key_entries.append(entry)
                    else:
                        dm_entries.append(entry)

                # Порядок: сначала небольшие выбранные группы, затем личные чаты, затем крупные группы
                queue = small_key_entries + dm_entries + large_key_entries

                # Добавляем явно заданные target_keywords в vip_dialogs, чтобы регулярный poll их подхватывал
                if vip_to_add:
                    existing_vips = [str(x) for x in (prefs.get("vip_dialogs") or [])]
                    merged_vips = list(existing_vips)
                    for v in vip_to_add:
                        if v not in merged_vips:
                            merged_vips.append(v)
                    if merged_vips != existing_vips:
                        try:
                            update_digest_prefs(table, user_id, {"vip_dialogs": merged_vips})
                        except Exception as err:
                            log_structured("TelethonBackfill", "vip_update_warn", user_id=str(user_id), error=str(err))

                job = {
                    "job_id": job_id,
                    "status": "running",
                    "include_all_dms": include_all_dms,
                    "include_bots": include_bots,
                    "target_keywords": target_keywords,
                    "permanent_archive": permanent_archive,
                    "auto_index": auto_index,
                    "skipped_already_done": skipped_already_done,
                    "max_messages_per_dialog": max_per_dialog,
                    "notify_chat_id": notify_chat_id,
                    "chunks_run": 0,
                    "total_fetched": 0,
                    "flood_wait_sec": 0,
                    "started_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "completed_at": "",
                    "queue": queue,
                }
                _save_backfill_job(table, user_id, job)
                log_structured(
                    "TelethonBackfill",
                    "discovered",
                    user_id=str(user_id),
                    job_id=job_id,
                    total_dialogs=len(queue),
                    skipped_done=skipped_already_done,
                    auto_index=auto_index,
                    small_key=len(small_key_entries),
                    dms=len(dm_entries),
                    large_key=len(large_key_entries),
                    key_titles=[e["t"] for e in small_key_entries + large_key_entries],
                )
            else:
                # Проверяем соответствие job_id при продолжении
                req_job_id = str(payload.get("job_id") or "").strip()
                if req_job_id and req_job_id != str(job.get("job_id") or ""):
                    return {"ok": True, "op": "backfill", "skipped": True, "reason": "stale_job_id"}
                if payload.get("prioritize_key_dialogs"):
                    q_cur = job.get("queue") or []
                    key_first = [e for e in q_cur if e.get("key") and not e.get("done") and e.get("pt") == "chat"]
                    key_rest = [e for e in q_cur if e.get("key") and not e.get("done") and e.get("pt") != "chat"]
                    others = [e for e in q_cur if not (e.get("key") and not e.get("done"))]
                    job["queue"] = key_first + key_rest + others
                job["status"] = "running"
                job["flood_wait_sec"] = 0

            queue = job.get("queue") or []
            permanent_archive = bool(job.get("permanent_archive", True))
            max_per_dialog = int(job.get("max_messages_per_dialog") or BACKFILL_DEFAULT_MAX_PER_DIALOG)
            retention_days = int(cfg.get("telethon_retention_days") or 90)
            chunk_fetched = 0
            chunk_dialogs_touched = 0
            flood_hit = 0
            peer_refresh_map = None

            for entry in queue:
                if entry.get("done"):
                    continue
                if time.time() >= soft_deadline:
                    break

                did = str(entry["did"])
                dtype = str(entry.get("dt") or "dm")
                dtitle = str(entry.get("t") or did)[:100]
                username = str(entry.get("u") or "")

                input_peer = _reconstruct_input_peer(entry)
                if input_peer is None:
                    if peer_refresh_map is None:
                        refreshed = await client.get_dialogs(limit=500)
                        peer_refresh_map = {str(d.id): d for d in refreshed}
                    rdlg = peer_refresh_map.get(did)
                    if rdlg is None:
                        entry["done"] = True
                        log_structured("TelethonBackfill", "peer_not_found_skip", user_id=str(user_id), dialog_id=did, title=dtitle)
                        continue
                    pt, pid, ah = _extract_input_peer_meta(rdlg)
                    entry["pt"], entry["pid"], entry["ah"] = pt, pid, ah
                    input_peer = rdlg.input_entity

                sender_cache = {}
                dialog_pages = 0
                dialog_stored_this_chunk = 0
                chunk_dialogs_touched += 1

                while time.time() < soft_deadline:
                    remaining_cap = max_per_dialog - int(entry.get("cnt") or 0)
                    if remaining_cap <= 0:
                        entry["done"] = True
                        break
                    page_limit = min(BACKFILL_PAGE_LIMIT, remaining_cap)
                    offset_id = int(entry.get("oid") or 0)

                    try:
                        msgs = await client.get_messages(input_peer, limit=page_limit, offset_id=offset_id)
                    except FloodWaitError as fw:
                        wait_s = int(getattr(fw, "seconds", 60))
                        if wait_s <= 20 and time.time() + wait_s + 6 < soft_deadline:
                            log_structured("TelethonBackfill", "short_flood_sleep", user_id=str(user_id), dialog_id=did, wait_sec=wait_s)
                            await asyncio.sleep(wait_s + 1)
                            continue
                        flood_hit = wait_s
                        _set_flood_wait(table, user_id, flood_hit)
                        log_structured("TelethonBackfill", "flood_wait_pause", user_id=str(user_id), dialog_id=did, wait_sec=flood_hit)
                        break
                    except Exception as err:
                        err_s = str(err)
                        if "Could not find the input entity" in err_s or "PeerIdInvalid" in err_s or "ChannelPrivate" in err_s:
                            entry["done"] = True
                            log_structured("TelethonBackfill", "dialog_inaccessible_skip", user_id=str(user_id), dialog_id=did, title=dtitle, error=err_s)
                            break
                        raise

                    msg_list = list(msgs or [])
                    if not msg_list:
                        entry["done"] = True
                        break

                    dialog_pages += 1
                    pending_items = []
                    min_batch_id = None
                    exp_ts = None if permanent_archive else (int(time.time()) + retention_days * 86400)

                    for m in msg_list:
                        if not m or not getattr(m, "id", None):
                            continue
                        mid = int(m.id)
                        if min_batch_id is None or mid < min_batch_id:
                            min_batch_id = mid

                        dt = getattr(m, "date", None) or datetime.now(timezone.utc)
                        if dt.tzinfo is None:
                            dt = dt.replace(tzinfo=timezone.utc)
                        dt_utc = dt.astimezone(timezone.utc)
                        iso_ts = dt_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                        day_str = dt_utc.strftime("%Y-%m-%d")

                        if not entry.get("min_ts") or iso_ts < entry["min_ts"]:
                            entry["min_ts"] = iso_ts
                        if mid > int(entry.get("max_id") or 0):
                            entry["max_id"] = mid
                            entry["max_ts"] = iso_ts

                        text = (getattr(m, "message", None) or "").strip()
                        media_tag = _describe_telethon_media(m)
                        if not text and not media_tag:
                            continue

                        sender_name = dtitle
                        if getattr(m, "out", False):
                            sender_name = "Я"
                        elif dtype != "dm":
                            sid = getattr(m, "sender_id", None)
                            if sid is not None and sid in sender_cache:
                                sender_name = sender_cache[sid]
                            else:
                                snd = getattr(m, "sender", None)
                                sender_name = _extract_sender_label(snd, f"user_{sid}" if sid else dtitle)
                                if sid is not None:
                                    sender_cache[sid] = sender_name

                        item = {
                            "pk": f"TG_INBOX#{user_id}#DIALOG#{did}",
                            "sk": f"MSG#{iso_ts}#{mid}",
                            "gsi1pk": f"TG_INBOX#{user_id}#DAY#{day_str}",
                            "gsi1sk": f"{iso_ts}#{did}#{mid}",
                            "user_id": str(user_id),
                            "dialog_id": did,
                            "dialog_title": dtitle,
                            "dialog_type": dtype,
                            "message_id": str(mid),
                            "sender_name": sender_name,
                            "is_outgoing": bool(getattr(m, "out", False)),
                            "text": text[:8000],
                            "media_tag": media_tag,
                            "created_at": iso_ts,
                            "backfilled": True,
                        }
                        if exp_ts is not None:
                            item["expires_at"] = exp_ts
                        pending_items.append(item)

                    if pending_items:
                        _write_message_batch(table, pending_items)
                        n_written = len(pending_items)
                        entry["cnt"] = int(entry.get("cnt") or 0) + n_written
                        dialog_stored_this_chunk += n_written
                        chunk_fetched += n_written
                        job["total_fetched"] = int(job.get("total_fetched") or 0) + n_written

                    if min_batch_id is None or (offset_id > 0 and min_batch_id >= offset_id):
                        entry["done"] = True
                        break
                    entry["oid"] = min_batch_id
                    if len(msg_list) < page_limit:
                        entry["done"] = True
                        break

                    await asyncio.sleep(random.uniform(0.35, 0.60))

                # Сохраняем/обновляем CURSOR#<did> (не затирая более свежий last_msg_id!)
                prev_cur = cursors.get(did) or {}
                prev_lmid = int(prev_cur.get("last_msg_id") or 0)
                prev_lat = str(prev_cur.get("last_msg_at") or "")
                prev_stored = int(prev_cur.get("total_stored") or 0)
                prev_oldest = str(prev_cur.get("oldest_msg_at") or "")
                new_lmid = max(prev_lmid, int(entry.get("max_id") or 0))
                new_lat = max(prev_lat, str(entry.get("max_ts") or ""))
                new_stored = max(prev_stored, int(entry.get("cnt") or 0))
                cand_oldest = str(entry.get("min_ts") or "")
                if prev_oldest and cand_oldest:
                    new_oldest = min(prev_oldest, cand_oldest)
                else:
                    new_oldest = cand_oldest or prev_oldest

                if dialog_stored_this_chunk > 0 or entry.get("done") or did not in cursors:
                    table.update_item(
                        Key={"pk": f"TG_INBOX#{user_id}", "sk": f"CURSOR#{did}"},
                        UpdateExpression=(
                            "SET dialog_id = :did, dialog_title = :t, dialog_type = :dt, username = :u, "
                            "last_msg_id = :lmid, last_msg_at = :lma, oldest_msg_at = :oma, "
                            "total_stored = :ts, permanent_archive = :pa, backfill_done = :bd, updated_at = :now"
                        ),
                        ExpressionAttributeValues={
                            ":did": did,
                            ":t": dtitle,
                            ":dt": dtype,
                            ":u": username,
                            ":lmid": new_lmid,
                            ":lma": new_lat,
                            ":oma": new_oldest,
                            ":ts": new_stored,
                            ":pa": permanent_archive,
                            ":bd": bool(entry.get("done")),
                            ":now": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        },
                    )

                if flood_hit > 0:
                    break

            job["chunks_run"] = int(job.get("chunks_run") or 0) + 1
            all_done = all(bool(q.get("done")) for q in queue)
            next_payload = None
            next_dedup = None

            if all_done:
                job["status"] = "completed"
                job["completed_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                if job.get("auto_index"):
                    next_payload = {
                        "op": "build_index",
                        "action": "start",
                        "user_id": str(user_id),
                        "notify_chat_id": job.get("notify_chat_id") or str(user_id),
                    }
                    next_dedup = f"idx-auto-{user_id}-{job['job_id']}"
            elif flood_hit > 30:
                # Длинный FloodWait (>30s): ставим на паузу, регулярный poll сам подхватит позже
                job["status"] = "paused_flood"
                job["flood_wait_sec"] = flood_hit
            else:
                # Короткий FloodWait (<=30s) или нормальный конец 75s-чанка: сразу ставим следующий чанк в очередь
                # (следующий вызов Lambda выждет остаток flood_wait_until и продолжит без 30-минутной паузы!)
                job["status"] = "running"
                job["flood_wait_sec"] = flood_hit
                next_payload = {
                    "op": "backfill",
                    "action": "continue",
                    "user_id": str(user_id),
                    "job_id": job["job_id"],
                }
                next_dedup = f"bf-{user_id}-{job['job_id']}-c{job['chunks_run']}"

            _save_backfill_job(table, user_id, job)
            elapsed_ms = int((time.time() - started_at) * 1000)
            status_out = _format_backfill_status(job)
            status_out.update(
                {
                    "chunk_fetched": chunk_fetched,
                    "chunk_dialogs_touched": chunk_dialogs_touched,
                    "elapsed_ms": elapsed_ms,
                    "auto_index": bool(job.get("auto_index", False)),
                }
            )
            log_structured("TelethonBackfill", "chunk_done", user_id=str(user_id), **status_out)

            if all_done and job.get("notify_chat_id"):
                key_lines = [
                    f"• {k['title']}: {k['fetched']} сообщ. (с {(k['oldest_msg_at'] or '?')[:10]})"
                    for k in status_out.get("matched_key_dialogs") or []
                ]
                key_block = ("\nВыбранные группы/чаты:\n" + "\n".join(key_lines)) if key_lines else ""
                auto_idx_line = (
                    "\n\n🧠 Автоматически запускаю индексацию саммари по выбранным диалогам — пришлю уведомление по готовности."
                    if job.get("auto_index")
                    else ""
                )
                notice = (
                    f"📦 **Бэкфилл архива Telegram завершён!**\n"
                    f"Диалогов обработано: {status_out['dialogs_done']}/{status_out['dialogs_total']}\n"
                    f"Загружено сообщений: {status_out['total_fetched']}"
                    f"{key_block}\n\n"
                    f"Архив сохранён без срока удаления — агент теперь может искать по прошлым годам."
                    f"{auto_idx_line}"
                )
                _send_telegram_notice(job["notify_chat_id"], notice)

            if next_payload:
                status_out["_enqueue_next"] = (
                    next_payload,
                    next_dedup or f"bf-{user_id}-{job['job_id']}-c{job['chunks_run']}",
                )
            return status_out

        # ---- OP: POLL (тихий инкрементальный сбор сообщений в DynamoDB) ----
        if op == "poll":
            retention_days = int(cfg.get("telethon_retention_days") or 90)
            max_per_dialog = int(cfg.get("telethon_max_msgs_per_dialog") or 100)
            compact_model = cfg.get("compact_model") or DEFAULT_COMPACT_MODEL

            # Загружаем текущие курсоры пользователя (с пагинацией)
            cursors = _load_all_cursors(table, user_id)

            dialogs = await client.get_dialogs(limit=MAX_DIALOGS_PER_POLL)
            dialogs_checked = 0
            new_messages_total = 0
            new_incoming_relevant = 0
            touched_days = set()
            touched_indexed_dialogs = []
            flood_hit = 0
            soft_deadline = started_at + 75.0  # Гарантированно укладываемся в 120s таймаут Lambda с запасом на саммари
            sender_cache = {}
            sender_rpc_lookups = 0
            time_budget_hit = False
            proactive_scope = str(prefs.get("proactive_scope") or "all").strip().lower()
            vip_set = {str(x).strip().lower() for x in (prefs.get("vip_dialogs") or []) if str(x).strip()}

            for dlg in dialogs:
                if time.time() >= soft_deadline:
                    time_budget_hit = True
                    log_structured("TelethonPoll", "soft_deadline_reached", user_id=str(user_id), dialogs_checked=dialogs_checked, new_messages=new_messages_total)
                    break

                did = str(dlg.id)
                dtype = _dialog_type_of(dlg)
                dtitle = str(getattr(dlg, "name", "") or did)[:100]
                username = str(getattr(getattr(dlg, "entity", None), "username", "") or "")

                if not _should_poll_dialog(did, dtype, dtitle, username, prefs):
                    continue

                is_vip_dlg = (
                    did.lower() in vip_set
                    or dtitle.lower() in vip_set
                    or (username and username.lower() in vip_set)
                )
                in_proactive_scope = (
                    proactive_scope == "all"
                    or (proactive_scope == "dms_and_vip" and (dtype == "dm" or is_vip_dlg))
                    or (proactive_scope == "vip_only" and is_vip_dlg)
                )

                dialogs_checked += 1
                prev_cursor = cursors.get(did) or {}
                last_msg_id = int(prev_cursor.get("last_msg_id") or 0)
                top_msg_id = int(getattr(getattr(dlg, "message", None), "id", 0) or 0)

                # Быстрый скип: если top_msg_id не вырос — вообще не делаем лишний GetHistory запрос к Telegram!
                if last_msg_id > 0 and top_msg_id > 0 and top_msg_id <= last_msg_id:
                    continue

                # Первый проход по диалогу: ограничиваем глубину initial_seed=30, чтобы не тянуть всю историю за годы
                fetch_limit = max_per_dialog if last_msg_id > 0 else min(30, max_per_dialog)
                try:
                    msgs = await client.get_messages(dlg.entity, limit=fetch_limit, min_id=last_msg_id)
                except FloodWaitError as fw:
                    flood_hit = int(getattr(fw, "seconds", 60))
                    _set_flood_wait(table, user_id, flood_hit)
                    log_structured("TelethonPoll", "flood_wait", user_id=str(user_id), dialog_id=did, wait_sec=flood_hit)
                    break

                max_seen_id = last_msg_id
                last_seen_iso = str(prev_cursor.get("last_msg_at") or "")
                stored_in_dialog = 0
                pending_items = []
                # Если диалог помечен как постоянный архив (после backfill), новые сообщения тоже хранятся без TTL
                is_permanent = bool(prev_cursor.get("permanent_archive", False))
                exp_ts = None if is_permanent else (int(time.time()) + retention_days * 86400)

                for m in reversed(list(msgs)):
                    if not m or not getattr(m, "id", None):
                        continue
                    mid = int(m.id)
                    if mid <= last_msg_id:
                        continue
                    text = (getattr(m, "message", None) or "").strip()
                    media_tag = _describe_telethon_media(m)
                    if not text and not media_tag:
                        continue

                    dt = getattr(m, "date", None) or datetime.now(timezone.utc)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    dt_utc = dt.astimezone(timezone.utc)
                    iso_ts = dt_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
                    day_str = dt_utc.strftime("%Y-%m-%d")

                    sender_name = dtitle
                    if getattr(m, "out", False):
                        sender_name = "Я"
                    elif dtype != "dm":
                        sid = getattr(m, "sender_id", None)
                        if sid is not None and sid in sender_cache:
                            sender_name = sender_cache[sid]
                        else:
                            snd = getattr(m, "sender", None)
                            if snd is None and sender_rpc_lookups < 15:
                                sender_rpc_lookups += 1
                                try:
                                    snd = await m.get_sender()
                                except Exception:
                                    snd = None
                            sender_name = _extract_sender_label(snd, dtitle)
                            if sid is not None:
                                sender_cache[sid] = sender_name

                    is_out = bool(getattr(m, "out", False))
                    item = {
                        "pk": f"TG_INBOX#{user_id}#DIALOG#{did}",
                        "sk": f"MSG#{iso_ts}#{mid}",
                        "gsi1pk": f"TG_INBOX#{user_id}#DAY#{day_str}",
                        "gsi1sk": f"{iso_ts}#{did}#{mid}",
                        "user_id": str(user_id),
                        "dialog_id": did,
                        "dialog_title": dtitle,
                        "dialog_type": dtype,
                        "message_id": str(mid),
                        "sender_name": sender_name,
                        "is_outgoing": is_out,
                        "text": text[:8000],
                        "media_tag": media_tag,
                        "created_at": iso_ts,
                    }
                    if exp_ts is not None:
                        item["expires_at"] = exp_ts
                    pending_items.append(item)
                    stored_in_dialog += 1
                    new_messages_total += 1
                    if not is_out and in_proactive_scope:
                        new_incoming_relevant += 1
                    touched_days.add(day_str)
                    if mid > max_seen_id:
                        max_seen_id = mid
                        last_seen_iso = iso_ts

                if pending_items:
                    _write_message_batch(table, pending_items)

                if max_seen_id > last_msg_id or did not in cursors:
                    table.update_item(
                        Key={"pk": f"TG_INBOX#{user_id}", "sk": f"CURSOR#{did}"},
                        UpdateExpression=(
                            "SET dialog_id = :did, dialog_title = :t, dialog_type = :dt, username = :u, "
                            "last_msg_id = :lmid, last_msg_at = :lma, updated_at = :now "
                            "ADD total_stored :cnt"
                        ),
                        ExpressionAttributeValues={
                            ":did": did,
                            ":t": dtitle,
                            ":dt": dtype,
                            ":u": username,
                            ":lmid": max_seen_id,
                            ":lma": last_seen_iso,
                            ":now": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                            ":cnt": stored_in_dialog,
                        },
                    )

                # Короткая jitter-пауза между активными диалогами (защита от антиспама)
                if stored_in_dialog > 0:
                    if prev_cursor.get("indexed_until_ts"):
                        touched_indexed_dialogs.append((did, dtitle, dtype, prev_cursor))
                    await asyncio.sleep(random.uniform(0.15, 0.35))

            # Обновляем дневные саммари (тихо, через mistral-5-nano) с троттлингом (не чаще 1 раза в 6ч)
            for d_str in sorted(touched_days)[-2:]:
                if time.time() < started_at + 95.0:
                    _refresh_daily_summary_if_needed(table, user_id, d_str, compact_model, prefs=prefs)

            # Тихая инкрементальная доиндексация новых чанков для уже проиндексированных диалогов (ЛС и выбранные группы)
            if touched_indexed_dialogs and time.time() < started_at + 95.0:
                from bot_lib.dialog_indexer import index_dialog_incremental_if_ready

                for i_did, i_title, i_type, i_cur in touched_indexed_dialogs[:3]:
                    if time.time() >= started_at + 95.0:
                        break
                    try:
                        index_dialog_incremental_if_ready(
                            table, user_id, i_did, i_title, i_type, i_cur, _call_openrouter_compact, model=compact_model
                        )
                    except Exception as idx_err:
                        log_structured("DialogIndexer", "incremental_error", user_id=str(user_id), dialog_id=i_did, error=str(idx_err))

            elapsed_ms = int((time.time() - started_at) * 1000)
            summary_stats = {
                "ok": True,
                "op": "poll",
                "dialogs_checked": dialogs_checked,
                "new_messages": new_messages_total,
                "new_incoming_relevant": new_incoming_relevant,
                "touched_days": sorted(touched_days),
                "flood_wait_sec": flood_hit,
                "time_budget_hit": time_budget_hit,
                "elapsed_ms": elapsed_ms,
            }
            # Только структурированный лог в CloudWatch — НИКАКИХ уведомлений пользователю в Telegram о самом поллинге!
            log_structured("TelethonPoll", "completed", user_id=str(user_id), **summary_stats)
            mark_event_run(
                table,
                user_id,
                TELETHON_POLL_EVENT_ID,
                status="FLOOD_WAIT" if flood_hit else "OK",
                details=f"dialogs={dialogs_checked}, new={new_messages_total}, incoming={new_incoming_relevant}, {elapsed_ms}ms",
            )

            # Самовосстановление: если есть приостановленный backfill или build_index -> продолжаем его
            if flood_hit == 0:
                bf_job = _get_backfill_job(table, user_id)
                if _should_auto_resume_backfill(bf_job):
                    summary_stats["_enqueue_next"] = (
                        {
                            "op": "backfill",
                            "action": "continue",
                            "user_id": str(user_id),
                            "job_id": bf_job.get("job_id") or "",
                        },
                        f"bf-resume-{user_id}-{bf_job.get('job_id') or 'x'}-{int(time.time())}",
                    )
                else:
                    from bot_lib.dialog_indexer import get_index_job

                    idx_job = get_index_job(table, user_id)
                    if idx_job and idx_job.get("status") == "running":
                        try:
                            upd = datetime.fromisoformat(str(idx_job.get("updated_at") or "").replace("Z", "+00:00"))
                            if upd.tzinfo is None:
                                upd = upd.replace(tzinfo=timezone.utc)
                            stale = (datetime.now(timezone.utc) - upd.astimezone(timezone.utc)).total_seconds() >= 180
                        except ValueError:
                            stale = True
                        if stale:
                            summary_stats["_enqueue_next"] = (
                                {
                                    "op": "build_index",
                                    "action": "continue",
                                    "user_id": str(user_id),
                                    "job_id": idx_job.get("job_id") or "",
                                    "model": idx_job.get("model") or DEFAULT_COMPACT_MODEL,
                                },
                                f"idx-resume-{user_id}-{idx_job.get('job_id') or 'x'}-{int(time.time())}",
                            )

            # Триггерим инкрементальный дайджест в SQS #1 ТОЛЬКО если выбран after_poll и пришли новые ВХОДЯЩИЕ в нужном охвате
            if (
                new_incoming_relevant > 0
                and prefs.get("enabled")
                and prefs.get("digest_mode") == "after_poll"
                and BOT_QUEUE_URL
            ):
                run_id = uuid.uuid4().hex[:8]
                sqs_client.send_message(
                    QueueUrl=BOT_QUEUE_URL,
                    MessageBody=json.dumps(
                        {
                            "source": "eventbridge_scheduler",
                            "origin": "telethon_after_poll",
                            "event_id": "digest",
                            "event_type": "digest",
                            "user_id": str(user_id),
                            "chat_id": get_user_chat_id(table, user_id),
                            "run_id": run_id,
                            "poll_new_incoming": new_incoming_relevant,
                            "notify_only_if_relevant": True,
                        },
                        ensure_ascii=False,
                    ),
                    MessageGroupId=f"user-{user_id}",
                    MessageDeduplicationId=f"digest-poll-{user_id}-{run_id}",
                )
            return summary_stats

        # ---- OP: SEND_MESSAGE (отправка ответа от имени пользователя) ----
        if op == "send_message":
            peer_raw = payload.get("peer") or payload.get("dialog_id")
            text = str(payload.get("text") or "").strip()
            reply_to = payload.get("reply_to")
            if not peer_raw or not text:
                return {"ok": False, "error": "Укажи peer/dialog_id и text."}
            target_peer = int(peer_raw) if str(peer_raw).lstrip("-").isdigit() else str(peer_raw)
            sent = await client.send_message(target_peer, text, reply_to=int(reply_to) if reply_to else None)
            log_structured("TelethonAction", "message_sent", user_id=str(user_id), peer=str(peer_raw), msg_id=sent.id)
            return {"ok": True, "op": "send_message", "peer": str(peer_raw), "message_id": sent.id}

        # ---- OP: MARK_READ ----
        if op == "mark_read":
            peer_raw = payload.get("peer") or payload.get("dialog_id")
            if not peer_raw:
                return {"ok": False, "error": "Укажи peer/dialog_id."}
            target_peer = int(peer_raw) if str(peer_raw).lstrip("-").isdigit() else str(peer_raw)
            await client.send_read_acknowledge(target_peer, max_id=int(payload["max_id"]) if payload.get("max_id") else None)
            log_structured("TelethonAction", "marked_read", user_id=str(user_id), peer=str(peer_raw))
            return {"ok": True, "op": "mark_read", "peer": str(peer_raw)}

        # ---- OP: GET_DIALOGS (живой список диалогов с опциональным фильтром query) ----
        if op == "get_dialogs":
            limit = max(1, min(int(payload.get("limit") or 25), 500))
            query_filter = str(payload.get("query") or "").strip()
            dialogs = await client.get_dialogs(limit=limit)
            out = []
            for d in dialogs:
                did = str(d.id)
                title = str(getattr(d, "name", "") or did)[:80]
                uname = str(getattr(getattr(d, "entity", None), "username", "") or "")
                if query_filter and not _matches_target_keywords(did, title, uname, [query_filter]):
                    continue
                out.append(
                    {
                        "dialog_id": did,
                        "title": title,
                        "username": uname,
                        "type": _dialog_type_of(d),
                        "unread_count": int(getattr(d, "unread_count", 0) or 0),
                    }
                )
            return {"ok": True, "op": "get_dialogs", "count": len(out), "dialogs": out}

        return {"ok": False, "error": f"Неизвестная операция Telethon: '{op}'."}
    finally:
        try:
            await client.disconnect()
        except Exception:
            pass


def process_telethon_record(payload, table=None):
    """Обрабатывает одно сообщение из local-cloud-bot-telethon.fifo под защитой Lease Lock + Cooldown."""
    tbl = table or _table()
    user_id = str(payload.get("user_id") or "").strip()
    op = str(payload.get("op") or "poll").strip().lower()
    req_id = str(payload.get("req_id") or "").strip()

    if not user_id:
        log_structured("TelethonWorker", "missing_user_id", payload=payload)
        return {"ok": False, "error": "Отсутствует user_id."}

    # Построение/статус/отмена иерархического индекса саммари (DynamoDB + OpenRouter mistral-5-nano; MTProto НЕ нужен!)
    if op == "build_index":
        from bot_lib.dialog_indexer import run_build_index_wave

        res = run_build_index_wave(
            table=tbl,
            user_id=user_id,
            payload=payload,
            llm_call_fn=_call_openrouter_compact,
            notify_fn=_send_telegram_notice,
        )
        enqueue_next = res.pop("_enqueue_next", None) if isinstance(res, dict) else None
        if enqueue_next:
            next_payload, dedup_id = enqueue_next
            try:
                _enqueue_telethon_self(next_payload, user_id, dedup_id)
                log_structured("DialogIndexer", "next_wave_enqueued", user_id=user_id, dedup_id=dedup_id)
            except Exception as err:
                log_structured("DialogIndexer", "enqueue_error", user_id=user_id, error=str(err))
        _save_telethon_req_result(tbl, req_id, user_id, "DONE", res)
        return res

    # Быстрые операции статуса/отмены backfill не требуют MTProto-подключения и lock
    if op == "backfill":
        bf_action = str(payload.get("action") or "start").strip().lower()
        if bf_action == "status":
            res = _format_backfill_status(_get_backfill_job(tbl, user_id))
            _save_telethon_req_result(tbl, req_id, user_id, "DONE", res)
            return res
        if bf_action == "cancel":
            job = _get_backfill_job(tbl, user_id)
            if job:
                job["status"] = "cancelled"
                _save_backfill_job(tbl, user_id, job)
            res = _format_backfill_status(job)
            _save_telethon_req_result(tbl, req_id, user_id, "DONE", res)
            return res

    # Проверка FloodWait до открытия соединения (короткий <=30s спокойно выжидаем, длинный — пропускаем)
    pre_wait_sec = 0.0
    fw_rem = _check_flood_wait(tbl, user_id)
    if 0 < fw_rem <= 30:
        log_structured("TelethonWorker", "waiting_short_flood", user_id=user_id, remaining_sec=fw_rem, op=op)
        time.sleep(fw_rem + 1)
        pre_wait_sec += fw_rem + 1
        fw_rem = _check_flood_wait(tbl, user_id)
    if fw_rem > 0:
        res = {"ok": False, "skipped": True, "reason": f"Активен FloodWait ещё {fw_rem} сек."}
        log_structured("TelethonWorker", "skipped_flood_wait", user_id=user_id, remaining_sec=fw_rem)
        _save_telethon_req_result(tbl, req_id, user_id, "DONE", res)
        return res

    creds = _load_telethon_credentials(user_id)
    if not creds:
        res = {
            "ok": False,
            "error": f"Telethon-сессия для USER#{user_id} не настроена в SSM ({TELETHON_SESSION_PREFIX}{user_id}).",
        }
        log_structured("TelethonWorker", "not_configured", user_id=user_id, op=op)
        _save_telethon_req_result(tbl, req_id, user_id, "DONE", res)
        return res

    cfg = get_user_config(tbl, user_id)
    cooldown_sec = int(cfg.get("telethon_cooldown_sec") or 5)
    owner_token = f"lambda-{uuid.uuid4().hex[:10]}"

    # Берём атомарный Lease Lock (если только cooldown — аккуратно ждём до 15s и перепроверяем)
    acquired = False
    for attempt in range(3):
        ok_lock, wait_sec, reason = acquire_telethon_lock(tbl, user_id, owner_token)
        if ok_lock:
            acquired = True
            break
        if reason == "cooldown" and wait_sec <= 15 and attempt < 2:
            time.sleep(wait_sec + 1)
            pre_wait_sec += wait_sec + 1
            continue
        res = {"ok": False, "skipped": True, "reason": f"Telethon lock занят ({reason}, осталось ~{wait_sec}s)."}
        log_structured("TelethonWorker", "lock_skipped", user_id=user_id, reason=reason, wait_sec=wait_sec)
        _save_telethon_req_result(tbl, req_id, user_id, "DONE", res)
        return res

    if not acquired:
        res = {"ok": False, "skipped": True, "reason": "Не удалось получить Telethon lock."}
        _save_telethon_req_result(tbl, req_id, user_id, "DONE", res)
        return res

    run_payload = dict(payload)
    if op == "backfill" and pre_wait_sec > 0 and "soft_deadline_sec" not in run_payload:
        run_payload["soft_deadline_sec"] = max(25.0, BACKFILL_SOFT_DEADLINE_SEC - pre_wait_sec)

    enqueue_next = None
    try:
        res = asyncio.run(_run_telethon_operation(user_id, run_payload, creds, tbl))
        if isinstance(res, dict) and "_enqueue_next" in res:
            enqueue_next = res.pop("_enqueue_next")
    except Exception as err:
        log_structured("TelethonWorker", "runtime_error", user_id=user_id, op=op, error=str(err))
        res = {"ok": False, "error": str(err)}
    finally:
        # Строго ПОСЛЕ client.disconnect() освобождаем lock с выставлением cooldown_until
        release_telethon_lock(tbl, user_id, owner_token, cooldown_sec=cooldown_sec)

    # Ставим следующий чанк backfill в SQS FIFO уже ПОСЛЕ освобождения lock (следующий воркер спокойно выждет 5s cooldown)
    if enqueue_next:
        next_payload, dedup_id = enqueue_next
        try:
            _enqueue_telethon_self(next_payload, user_id, dedup_id)
            log_structured("TelethonBackfill", "next_chunk_enqueued", user_id=user_id, dedup_id=dedup_id)
        except Exception as err:
            log_structured("TelethonBackfill", "enqueue_error", user_id=user_id, error=str(err))

    _save_telethon_req_result(tbl, req_id, user_id, "DONE", res)
    return res


def telethon_handler(event, context):
    """
    Точка входа Lambda #4 (local-cloud-bot-telethon):
      - HTTP API v2 (/auth/telethon, /oauth/google/*) -> мобильный портал авторизации прямо в AWS SSM
      - SQS FIFO (local-cloud-bot-telethon.fifo)      -> Single-Actor поллинг и действия Telethon
    """
    if isinstance(event, dict) and isinstance((event.get("requestContext") or {}).get("http"), dict):
        from bot_lib.auth_portal import handle_http_auth_event

        return handle_http_auth_event(event, _table(), ssm_client=ssm_client)

    records = event.get("Records", [])
    log_structured("TelethonWorker", "batch_received", count=len(records))
    results = []
    for rec in records:
        try:
            payload = json.loads(rec.get("body") or "{}")
        except json.JSONDecodeError:
            log_structured("TelethonWorker", "invalid_json", body=str(rec.get("body"))[:200])
            continue
        results.append(process_telethon_record(payload))
    return {"status": "ok", "processed": len(results)}

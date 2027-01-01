"""
Движок конфигурируемых событий на базе Amazon EventBridge Scheduler + SQS FIFO.

Возможности:
  - Управляет расписаниями в Schedule Group `local-cloud-bot-schedules` с изоляцией по user_id (`u-<uid>-<slug>`).
  - Поддерживает 3 типа событий:
      1) `telethon_poll` — системный тихий опрос Telethon (дефолт 30m, пресеты 15m/30m/1h/3h/6h/12h/24h/cron/off)
      2) `digest`        — персонализированная сводка переписок за период
      3) `agent_task`    — произвольная задача агента (в Lambda или ECS), одноразовая `at(...)` или периодическая
  - Поддерживает мгновенный запуск `trigger_event_now` прямо в SQS FIFO (минуя EventBridge).
  - Guardrails: строгая привязка к user_id, min interval >= 15 мин, max 20 событий на пользователя,
    anti-loop (событие с origin='scheduler' не может плодить новые recurring-события).
  - Всё логируется структурированным JSON в CloudWatch Logs без лишнего спама пользователю.
"""
import json
import os
import re
import uuid
from datetime import datetime, timezone

import boto3
from boto3.dynamodb.conditions import Key

from bot_lib.config_store import (
    DEFAULT_TIMEZONE,
    _to_plain,
    get_user_chat_id,
    get_user_config,
    log_structured,
    update_user_config,
)

SCHEDULER_GROUP = os.environ.get("SCHEDULER_GROUP_NAME", "local-cloud-bot-schedules")
TELETHON_POLL_EVENT_ID = "telethon-poll"

INTERVAL_PRESETS = {
    "15m": "rate(15 minutes)",
    "30m": "rate(30 minutes)",
    "1h": "rate(1 hour)",
    "3h": "rate(3 hours)",
    "6h": "rate(6 hours)",
    "12h": "rate(12 hours)",
    "24h": "rate(24 hours)",
}


def _slugify(raw):
    cleaned = re.sub(r"[^a-zA-Z0-9_-]+", "-", str(raw or "").strip().lower()).strip("-_")
    return (cleaned or f"ev-{uuid.uuid4().hex[:6]}")[:36]


def schedule_name_for(user_id, event_id):
    """Уникальное имя расписания в AWS EventBridge Scheduler (<= 64 символа)."""
    return f"u-{user_id}-{_slugify(event_id)}"[:64]


def normalize_schedule_expression(expr):
    """
    Приводит краткие пресеты ('15m', '30m', '1h', '3h'...) и выражения rate/cron/at
    к валидному формату EventBridge Scheduler.
    Возвращает (expression, is_one_off).
    """
    raw = str(expr or "").strip()
    low = raw.lower()
    if low in INTERVAL_PRESETS:
        return INTERVAL_PRESETS[low], False

    # Короткая запись вроде '45m' или '2h'
    m_short = re.fullmatch(r"(\d+)\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours|d|day|days)", low)
    if m_short:
        num = int(m_short.group(1))
        unit_raw = m_short.group(2)
        if unit_raw.startswith("m"):
            unit = "minute" if num == 1 else "minutes"
        elif unit_raw.startswith("h"):
            unit = "hour" if num == 1 else "hours"
        else:
            unit = "day" if num == 1 else "days"
        return f"rate({num} {unit})", False

    if low.startswith("rate(") and raw.endswith(")"):
        return raw, False
    if low.startswith("cron(") and raw.endswith(")"):
        return raw, False
    if low.startswith("at(") and raw.endswith(")"):
        inner = raw[3:-1].strip().rstrip("Z")
        # Убираем таймзонный суффикс +02:00 если модель его добавила (Scheduler требует ScheduleExpressionTimezone)
        inner = re.sub(r"[+-]\d{2}:\d{2}$", "", inner)
        return f"at({inner})", True

    # ISO-дата без at(...) -> оборачиваем в at(...)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2})?(Z|[+-]\d{2}:\d{2})?", raw):
        iso = raw.replace(" ", "T").rstrip("Z")
        iso = re.sub(r"[+-]\d{2}:\d{2}$", "", iso)
        if len(iso) == 16:
            iso += ":00"
        return f"at({iso})", True

    raise ValueError(
        f"Некорректное расписание '{expr}'. Используй: 15m, 30m, 1h, 3h, 6h, 12h, 24h, "
        f"rate(N minutes|hours|days), cron(min hour dom month dow year) или at(YYYY-MM-DDTHH:MM:SS)."
    )


def _validate_min_interval(expr, is_one_off, min_minutes):
    """Защита от слишком частых расписаний (минимальный интервал по умолчанию >= 15 минут)."""
    if is_one_off:
        return
    low = expr.strip().lower()
    m_rate = re.fullmatch(r"rate\(\s*(\d+)\s+(minute|minutes|hour|hours|day|days)\s*\)", low)
    if m_rate:
        val = int(m_rate.group(1))
        unit = m_rate.group(2)
        total_min = val if unit.startswith("minute") else (val * 60 if unit.startswith("hour") else val * 1440)
        if total_min < min_minutes:
            raise ValueError(f"Минимальный интервал для повторяющихся событий: {min_minutes} мин (указано {total_min} мин).")
        return

    if low.startswith("cron(") and low.endswith(")"):
        fields = expr[5:-1].strip().split()
        if len(fields) != 6:
            raise ValueError(
                "AWS EventBridge Scheduler требует 6-польный cron: cron(minute hour dom month dow year), "
                "например cron(0 9 * * ? *)."
            )
        minute_field = fields[0]
        if minute_field == "*":
            raise ValueError(f"Слишком частый cron (каждую минуту). Минимальный интервал: {min_minutes} мин.")
        m_step = re.fullmatch(r"(?:\*|\d+(?:-\d+)?)/(\d+)", minute_field)
        if m_step and int(m_step.group(1)) < min_minutes:
            raise ValueError(f"Шаг cron */{m_step.group(1)} меньше минимального порога {min_minutes} мин.")
        # Проверка списков и диапазонов минут (например 0,5,10 или 0-10)
        expanded = set()
        for part in minute_field.split(","):
            part = part.strip()
            if "/" in part:
                base, step_s = part.split("/", 1)
                step_v = int(step_s)
                if step_v < min_minutes:
                    raise ValueError(f"Шаг cron /{step_v} меньше минимального порога {min_minutes} мин.")
                start_v, end_v = (0, 59) if base == "*" else (
                    tuple(int(x) for x in base.split("-", 1)) if "-" in base else (int(base), 59)
                )
                expanded.update(range(start_v, min(end_v, 59) + 1, max(1, step_v)))
            elif "-" in part:
                lo, hi = (int(x) for x in part.split("-", 1))
                if hi > lo:
                    raise ValueError(f"Диапазон минут '{part}' запускает задачу каждую минуту (минимум {min_minutes} мин).")
                expanded.add(lo)
            elif part.isdigit():
                expanded.add(int(part))
        if len(expanded) > 1:
            mins = sorted(expanded)
            gaps = [mins[i + 1] - mins[i] for i in range(len(mins) - 1)] + [60 - mins[-1] + mins[0]]
            if min(gaps) < min_minutes:
                raise ValueError(
                    f"Минимальный интервал между запусками в cron ({min(gaps)} мин) меньше порога {min_minutes} мин."
                )


def _target_queue_for(event_type):
    if event_type == "telethon_poll":
        return (
            os.environ.get("TELETHON_QUEUE_URL", "").strip(),
            os.environ.get("TELETHON_QUEUE_ARN", "").strip(),
        )
    return (
        os.environ.get("BOT_QUEUE_URL", "").strip(),
        os.environ.get("BOT_QUEUE_ARN", "").strip(),
    )


def _scheduler_client():
    return boto3.client("scheduler", region_name=os.environ.get("AWS_REGION", "eu-central-1"))


def _sqs_client():
    return boto3.client("sqs", region_name=os.environ.get("AWS_REGION", "eu-central-1"))


def _is_one_off_completed_or_expired(item, grace_sec=120):
    """Проверяет, что одноразовое событие at(...) уже прошло по времени или отработало."""
    if not item or not item.get("is_one_off"):
        return False
    if str(item.get("event_id") or "") == TELETHON_POLL_EVENT_ID:
        return False
    sched = str(item.get("schedule") or "").strip()
    m = re.match(r"^at\((\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})\)$", sched, flags=re.IGNORECASE)
    if m:
        try:
            from zoneinfo import ZoneInfo

            tz_name = str(item.get("timezone") or DEFAULT_TIMEZONE).strip()
            try:
                tz = ZoneInfo(tz_name)
            except Exception:
                tz = timezone.utc
            dt = datetime.fromisoformat(m.group(1)).replace(tzinfo=tz).astimezone(timezone.utc)
            if (datetime.now(timezone.utc) - dt).total_seconds() > grace_sec:
                return True
            return False
        except Exception:
            pass
    return bool(str(item.get("last_run_at") or "").strip())


def list_user_events(table, user_id):
    """Возвращает все активные события пользователя из DynamoDB, автоматически очищая отработавшие one-off."""
    resp = table.query(
        KeyConditionExpression=Key("pk").eq(f"USER#{user_id}") & Key("sk").begins_with("EVENT#")
    )
    items = []
    for raw in resp.get("Items", []):
        ev = _to_plain(raw)
        if _is_one_off_completed_or_expired(ev):
            eid = str(ev.get("event_id") or "")
            try:
                table.delete_item(Key={"pk": f"USER#{user_id}", "sk": f"EVENT#{eid}"})
                log_structured("Scheduler", "one_off_pruned", user_id=str(user_id), event_id=eid)
            except Exception:
                pass
            continue
        items.append(ev)
    items.sort(key=lambda x: (0 if x.get("event_id") == TELETHON_POLL_EVENT_ID else 1, str(x.get("event_id") or "")))
    return items


def get_user_event(table, user_id, event_id):
    resp = table.get_item(Key={"pk": f"USER#{user_id}", "sk": f"EVENT#{_slugify(event_id)}"})
    item = resp.get("Item")
    return _to_plain(item) if item else None


def upsert_user_event(
    table,
    user_id,
    chat_id,
    event_id,
    event_type,
    schedule,
    prompt="",
    title="",
    tz_name=None,
    enabled=True,
    mode="lambda",
    notify_only_if_relevant=True,
    origin="user",
    scheduler_client=None,
):
    """
    Создаёт или обновляет событие в EventBridge Scheduler + метаданные в DynamoDB.
    """
    cfg = get_user_config(table, user_id)
    ev_type = str(event_type or "agent_task").strip().lower()
    if ev_type not in ("telethon_poll", "digest", "agent_task"):
        return {"ok": False, "error": f"Неизвестный event_type '{ev_type}'. Допустимы: telethon_poll, digest, agent_task."}

    slug = TELETHON_POLL_EVENT_ID if ev_type == "telethon_poll" else _slugify(event_id or title or f"task-{uuid.uuid4().hex[:6]}")
    existing = get_user_event(table, user_id, slug)

    # Проверка лимита событий при создании нового
    if existing is None:
        current_events = list_user_events(table, user_id)
        if len(current_events) >= int(cfg["max_events_per_user"]):
            return {
                "ok": False,
                "error": f"Достигнут лимит событий на пользователя ({cfg['max_events_per_user']}). Удали ненужные через /events.",
            }

    sched_raw = str(schedule or "").strip()
    if sched_raw.lower() == "off":
        enabled = False
        sched_expr = (existing or {}).get("schedule") or "rate(30 minutes)"
        is_one_off = False
    else:
        try:
            sched_expr, is_one_off = normalize_schedule_expression(sched_raw or (existing or {}).get("schedule") or "30m")
            _validate_min_interval(sched_expr, is_one_off, int(cfg["min_event_interval_minutes"]))
        except ValueError as err:
            return {"ok": False, "error": str(err)}

    # Anti-loop guardrail: событие, запущенное самим EventBridge, не может плодить новые recurring-события
    if origin == "scheduler" and not is_one_off and existing is None:
        return {
            "ok": False,
            "error": "Анти-рекурсия: плановое событие (origin=scheduler) не может само создавать новые повторяющиеся расписания.",
        }

    tz_final = str(tz_name or (existing or {}).get("timezone") or cfg.get("timezone") or DEFAULT_TIMEZONE).strip()
    target_chat_id = int(chat_id) if chat_id else get_user_chat_id(table, user_id)
    queue_url, queue_arn = _target_queue_for(ev_type)
    role_arn = os.environ.get("SCHEDULER_ROLE_ARN", "").strip()
    group_name = os.environ.get("SCHEDULER_GROUP_NAME", SCHEDULER_GROUP).strip()
    aws_sched_name = schedule_name_for(user_id, slug)

    if not queue_arn or not role_arn:
        return {
            "ok": False,
            "error": "EventBridge Scheduler не сконфигурирован в переменных окружения Lambda (нет QUEUE_ARN / SCHEDULER_ROLE_ARN).",
        }

    envelope = {
        "source": "eventbridge_scheduler",
        "origin": "scheduler",
        "event_id": slug,
        "event_type": ev_type,
        "op": "poll" if ev_type == "telethon_poll" else ev_type,
        "user_id": str(user_id),
        "chat_id": target_chat_id,
        "prompt": str(prompt or (existing or {}).get("prompt") or "").strip(),
        "mode": "ecs" if str(mode).lower() == "ecs" else "lambda",
        "notify_only_if_relevant": bool(notify_only_if_relevant),
        "silent": ev_type == "telethon_poll",
    }

    target_spec = {
        "Arn": queue_arn,
        "RoleArn": role_arn,
        "Input": json.dumps(envelope, ensure_ascii=False),
        "SqsParameters": {"MessageGroupId": f"user-{user_id}"},
        "RetryPolicy": {
            "MaximumEventAgeInSeconds": 300,
            "MaximumRetryAttempts": 0 if ev_type == "telethon_poll" else 1,
        },
    }

    sched_kwargs = {
        "GroupName": group_name,
        "Name": aws_sched_name,
        "ScheduleExpression": sched_expr,
        "ScheduleExpressionTimezone": tz_final,
        "FlexibleTimeWindow": {"Mode": "OFF"},
        "State": "ENABLED" if enabled else "DISABLED",
        "ActionAfterCompletion": "DELETE" if is_one_off else "NONE",
        "Target": target_spec,
        "Description": (title or slug)[:200],
    }

    client = scheduler_client or _scheduler_client()
    aws_action = "updated"
    try:
        client.update_schedule(**sched_kwargs)
    except client.exceptions.ResourceNotFoundException:
        client.create_schedule(**sched_kwargs)
        aws_action = "created"
    except Exception as err:
        # Поддержка моков в юнит-тестах (без botocore exception class)
        if "ResourceNotFoundException" in str(type(err)) or "not found" in str(err).lower():
            client.create_schedule(**sched_kwargs)
            aws_action = "created"
        else:
            log_structured("Scheduler", "aws_error", user_id=str(user_id), event_id=slug, error=str(err))
            return {"ok": False, "error": f"Ошибка AWS EventBridge Scheduler: {err}"}

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    record = {
        "pk": f"USER#{user_id}",
        "sk": f"EVENT#{slug}",
        "event_id": slug,
        "aws_schedule_name": aws_sched_name,
        "event_type": ev_type,
        "title": (title or (existing or {}).get("title") or ("Telethon Polling" if ev_type == "telethon_poll" else slug))[:100],
        "schedule": sched_expr,
        "schedule_label": sched_raw if sched_raw and sched_raw.lower() != "off" else sched_expr,
        "timezone": tz_final,
        "is_one_off": is_one_off,
        "enabled": bool(enabled),
        "prompt": envelope["prompt"],
        "mode": envelope["mode"],
        "notify_only_if_relevant": bool(notify_only_if_relevant),
        "chat_id": target_chat_id,
        "created_at": (existing or {}).get("created_at") or now_iso,
        "updated_at": now_iso,
        "last_run_at": (existing or {}).get("last_run_at") or "",
        "last_status": (existing or {}).get("last_status") or "",
    }
    table.put_item(Item=record)

    if ev_type == "telethon_poll":
        label_save = "off" if not enabled else (sched_raw if sched_raw.lower() in INTERVAL_PRESETS else sched_expr)
        update_user_config(table, user_id, {"telethon_poll_interval": label_save})

    log_structured(
        "Scheduler",
        aws_action,
        user_id=str(user_id),
        event_id=slug,
        event_type=ev_type,
        schedule=sched_expr,
        timezone=tz_final,
        enabled=bool(enabled),
    )
    return {"ok": True, "action": aws_action, "event": record}


def toggle_user_event(table, user_id, event_id, enabled, scheduler_client=None):
    """Ставит существующее событие на паузу или включает обратно."""
    existing = get_user_event(table, user_id, event_id)
    if not existing:
        if _slugify(event_id) == TELETHON_POLL_EVENT_ID:
            return upsert_user_event(
                table,
                user_id,
                chat_id=get_user_chat_id(table, user_id),
                event_id=TELETHON_POLL_EVENT_ID,
                event_type="telethon_poll",
                schedule="30m",
                title="Telethon Polling",
                enabled=enabled,
                scheduler_client=scheduler_client,
            )
        return {"ok": False, "error": f"Событие '{event_id}' не найдено."}

    return upsert_user_event(
        table=table,
        user_id=user_id,
        chat_id=existing.get("chat_id"),
        event_id=existing["event_id"],
        event_type=existing["event_type"],
        schedule=existing["schedule"],
        prompt=existing.get("prompt", ""),
        title=existing.get("title", ""),
        tz_name=existing.get("timezone"),
        enabled=bool(enabled),
        mode=existing.get("mode", "lambda"),
        notify_only_if_relevant=existing.get("notify_only_if_relevant", True),
        scheduler_client=scheduler_client,
    )


def delete_user_event(table, user_id, event_id, scheduler_client=None):
    """Удаляет пользовательское событие из EventBridge Scheduler и DynamoDB (системный telethon-poll можно только ставить на паузу)."""
    slug = _slugify(event_id)
    if slug == TELETHON_POLL_EVENT_ID:
        return {"ok": False, "error": "Системный ивент telethon-poll нельзя удалить — используй паузу (off)."}

    existing = get_user_event(table, user_id, slug)
    aws_sched_name = (existing or {}).get("aws_schedule_name") or schedule_name_for(user_id, slug)
    group_name = os.environ.get("SCHEDULER_GROUP_NAME", SCHEDULER_GROUP).strip()
    client = scheduler_client or _scheduler_client()

    try:
        client.delete_schedule(GroupName=group_name, Name=aws_sched_name)
    except Exception as err:
        if "ResourceNotFoundException" not in str(type(err)) and "not found" not in str(err).lower():
            log_structured("Scheduler", "delete_error", user_id=str(user_id), event_id=slug, error=str(err))
            return {"ok": False, "error": f"Не удалось удалить расписание в AWS: {err}"}

    table.delete_item(Key={"pk": f"USER#{user_id}", "sk": f"EVENT#{slug}"})
    log_structured("Scheduler", "deleted", user_id=str(user_id), event_id=slug)
    return {"ok": True, "deleted": slug}


def trigger_event_now(table, user_id, event_id, chat_id=None, sqs_client=None, extra_payload=None):
    """
    Мгновенно запускает событие напрямую в нужную SQS FIFO очередь (MessageGroupId = user-<uid>),
    минуя ожидание таймера EventBridge.
    """
    slug = _slugify(event_id)
    existing = get_user_event(table, user_id, slug)

    if not existing and slug == TELETHON_POLL_EVENT_ID:
        ev_type = "telethon_poll"
        prompt = ""
        mode = "lambda"
        notify_only = True
    elif not existing and slug == "digest":
        ev_type = "digest"
        prompt = "Сделай персонализированный дайджест новых сообщений."
        mode = "lambda"
        notify_only = False
    elif existing:
        ev_type = existing["event_type"]
        prompt = existing.get("prompt", "")
        mode = existing.get("mode", "lambda")
        notify_only = existing.get("notify_only_if_relevant", True)
    else:
        return {"ok": False, "error": f"Событие '{event_id}' не найдено."}

    queue_url, _ = _target_queue_for(ev_type)
    if not queue_url:
        return {"ok": False, "error": f"Очередь SQS для типа '{ev_type}' не сконфигурирована."}

    run_id = uuid.uuid4().hex[:10]
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    target_chat_id = int(chat_id) if chat_id else ((existing or {}).get("chat_id") or get_user_chat_id(table, user_id))

    envelope = {
        "source": "eventbridge_scheduler",
        "origin": "manual_trigger",
        "run_id": run_id,
        "triggered_at": now_iso,
        "event_id": slug,
        "event_type": ev_type,
        "op": "poll" if ev_type == "telethon_poll" else ev_type,
        "user_id": str(user_id),
        "chat_id": target_chat_id,
        "prompt": prompt,
        "mode": mode,
        "notify_only_if_relevant": False if ev_type == "digest" else bool(notify_only),
        "silent": ev_type == "telethon_poll",
    }
    if isinstance(extra_payload, dict):
        envelope.update(extra_payload)

    sqs = sqs_client or _sqs_client()
    sqs.send_message(
        QueueUrl=queue_url,
        MessageBody=json.dumps(envelope, ensure_ascii=False),
        MessageGroupId=f"user-{user_id}",
        MessageDeduplicationId=f"manual-{slug}-{run_id}",
    )
    log_structured("Scheduler", "manual_trigger", user_id=str(user_id), event_id=slug, event_type=ev_type, run_id=run_id)
    return {"ok": True, "triggered": slug, "event_type": ev_type, "run_id": run_id}


def mark_event_run(table, user_id, event_id, status="OK", details="", origin="scheduler"):
    """
    Фиксирует время и результат последнего запуска события в DynamoDB.
    Для одноразовых событий (`is_one_off=True`) после срабатывания по расписанию
    удаляет запись из DynamoDB (в AWS EventBridge расписание уже удалено через ActionAfterCompletion=DELETE).
    """
    slug = _slugify(event_id)
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        existing = get_user_event(table, user_id, slug)
        if not existing:
            return
        if (
            existing.get("is_one_off")
            and slug != TELETHON_POLL_EVENT_ID
            and str(origin or "scheduler").lower() != "manual_trigger"
        ):
            table.delete_item(Key={"pk": f"USER#{user_id}", "sk": f"EVENT#{slug}"})
            log_structured(
                "Scheduler",
                "one_off_auto_deleted",
                user_id=str(user_id),
                event_id=slug,
                status=str(status)[:40],
            )
            return

        table.update_item(
            Key={"pk": f"USER#{user_id}", "sk": f"EVENT#{slug}"},
            UpdateExpression="SET last_run_at = :ts, last_status = :st, last_details = :dt",
            ConditionExpression="attribute_exists(pk)",
            ExpressionAttributeValues={
                ":ts": now_iso,
                ":st": str(status)[:40],
                ":dt": str(details)[:400],
            },
        )
    except Exception:
        pass


def execute_event_tool(table, user_id, chat_id, spec, origin="user", scheduler_client=None, sqs_client=None):
    """
    Единая точка выполнения <EVENT_TOOL> / event_tool (вызывается агентом автономно из системного промпта).
    Поддерживает action: list, create, update, pause, resume, delete, trigger_now, set_telethon_interval.
    """
    if not isinstance(spec, dict):
        return {"ok": False, "error": "Аргументы event_tool должны быть JSON-объектом."}

    action = str(spec.get("action") or "").strip().lower()
    log_structured("EventTool", action or "unknown", user_id=str(user_id), origin=origin)

    if action in ("list", "list_events"):
        events = list_user_events(table, user_id)
        cfg = get_user_config(table, user_id)
        return {
            "ok": True,
            "count": len(events),
            "timezone": cfg["timezone"],
            "telethon_poll_interval": cfg["telethon_poll_interval"],
            "events": [
                {
                    "event_id": e.get("event_id"),
                    "event_type": e.get("event_type"),
                    "title": e.get("title"),
                    "schedule": e.get("schedule"),
                    "timezone": e.get("timezone"),
                    "enabled": e.get("enabled"),
                    "is_one_off": e.get("is_one_off"),
                    "prompt": (e.get("prompt") or "")[:200],
                    "last_run_at": e.get("last_run_at") or "",
                    "last_status": e.get("last_status") or "",
                }
                for e in events
            ],
        }

    if action in ("create", "create_event", "update", "update_event"):
        return upsert_user_event(
            table=table,
            user_id=user_id,
            chat_id=chat_id,
            event_id=spec.get("event_id") or spec.get("id") or "",
            event_type=spec.get("event_type") or "agent_task",
            schedule=spec.get("schedule") or spec.get("at") or spec.get("interval") or "",
            prompt=spec.get("prompt") or "",
            title=spec.get("title") or "",
            tz_name=spec.get("timezone"),
            enabled=spec.get("enabled", True),
            mode=spec.get("mode", "lambda"),
            notify_only_if_relevant=spec.get("notify_only_if_relevant", True),
            origin=origin,
            scheduler_client=scheduler_client,
        )

    if action == "set_telethon_interval":
        interval = str(spec.get("interval") or spec.get("schedule") or "30m").strip()
        return upsert_user_event(
            table=table,
            user_id=user_id,
            chat_id=chat_id,
            event_id=TELETHON_POLL_EVENT_ID,
            event_type="telethon_poll",
            schedule=interval,
            title="Telethon Polling",
            tz_name=spec.get("timezone"),
            enabled=interval.lower() != "off",
            origin=origin,
            scheduler_client=scheduler_client,
        )

    if action in ("pause", "disable"):
        return toggle_user_event(table, user_id, spec.get("event_id") or "", False, scheduler_client=scheduler_client)

    if action in ("resume", "enable"):
        return toggle_user_event(table, user_id, spec.get("event_id") or "", True, scheduler_client=scheduler_client)

    if action in ("delete", "delete_event"):
        return delete_user_event(table, user_id, spec.get("event_id") or "", scheduler_client=scheduler_client)

    if action in ("trigger", "trigger_now", "run_now"):
        return trigger_event_now(
            table,
            user_id,
            spec.get("event_id") or TELETHON_POLL_EVENT_ID,
            chat_id=chat_id,
            sqs_client=sqs_client,
        )

    return {
        "ok": False,
        "error": (
            f"Неизвестный action '{action}'. Доступны: "
            "list, create, update, set_telethon_interval, pause, resume, delete, trigger_now."
        ),
    }

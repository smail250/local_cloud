"""
Мост между агентом (Lambda / ECS) и изолированным Single-Actor `telethon-worker` через SQS FIFO.

Ни бот, ни ECS никогда не имеют доступа к SSM `/local-cloud-bot/telethon/*`:
вместо этого любые операции (`poll`, `send_message`, `mark_read`, `get_dialogs`) кладутся в
`local-cloud-bot-telethon.fifo` с `MessageGroupId = f"user-{user_id}"`.
Для синхронного ожидания результата используется Claim-Check `TELETHON_REQ#<req_id>` в DynamoDB.
"""
import json
import os
import time
import uuid

import boto3

from bot_lib.config_store import log_structured


def _sqs_client():
    return boto3.client("sqs", region_name=os.environ.get("AWS_REGION", "eu-central-1"))


def dispatch_telethon_action(
    table,
    user_id,
    spec,
    yolo_mode=False,
    approval_fn=None,
    wait_seconds=0,
    sqs_client=None,
):
    """
    Отправляет команду в `local-cloud-bot-telethon.fifo` от имени user_id.
    Для `send_message` при `yolo_mode=False` запрашивает подтверждение (или возвращает needs_approval).
    При `yolo_mode=True` отправляет немедленно без блокирующей интеракции.
    """
    if not isinstance(spec, dict):
        return {"ok": False, "error": "Аргументы telethon_tool должны быть JSON-объектом."}

    op = str(spec.get("op") or spec.get("action") or "").strip().lower()
    if op not in ("poll", "send_message", "mark_read", "get_dialogs", "sync_dialogs", "backfill", "build_index"):
        return {
            "ok": False,
            "error": f"Неизвестная операция Telethon '{op}'. Допустимы: poll, send_message, mark_read, get_dialogs, sync_dialogs, backfill, build_index.",
        }

    # Проверка подтверждения при YOLO=OFF для отправки сообщений людям от имени пользователя
    if op == "send_message" and not yolo_mode:
        peer = spec.get("peer") or spec.get("dialog_id") or "?"
        text = str(spec.get("text") or "")[:300]
        if approval_fn is None:
            return {
                "ok": False,
                "needs_approval": True,
                "action_type": "telethon_tool",
                "action_spec": spec,
                "summary": f"Отправка в Telegram (peer={peer}): {text}",
            }
        approved, msg = approval_fn(f"Отправка сообщения от твоего имени в Telegram\nПолучатель: {peer}\nТекст: {text}")
        if not approved:
            return {"ok": False, "denied": True, "error": msg}

    queue_url = os.environ.get("TELETHON_QUEUE_URL", "").strip()
    if not queue_url:
        return {"ok": False, "error": "TELETHON_QUEUE_URL не задан в переменных окружения."}

    req_id = uuid.uuid4().hex[:10]
    payload = dict(spec)
    payload["op"] = op
    payload["user_id"] = str(user_id)
    payload["req_id"] = req_id
    payload["origin"] = "agent_tool"

    sqs = sqs_client or _sqs_client()
    sqs.send_message(
        QueueUrl=queue_url,
        MessageBody=json.dumps(payload, ensure_ascii=False),
        MessageGroupId=f"user-{user_id}",
        MessageDeduplicationId=f"tg-{op}-{user_id}-{req_id}",
    )
    log_structured("TelethonBridge", "dispatched", user_id=str(user_id), op=op, req_id=req_id, yolo=bool(yolo_mode))

    if wait_seconds <= 0:
        return {"ok": True, "queued": True, "op": op, "req_id": req_id}

    deadline = time.time() + min(int(wait_seconds), 45)
    while time.time() < deadline:
        resp = table.get_item(Key={"pk": f"TELETHON_REQ#{req_id}", "sk": "STATE"})
        item = resp.get("Item")
        if item and item.get("status") == "DONE":
            try:
                return json.loads(item.get("result") or "{}")
            except json.JSONDecodeError:
                return {"ok": True, "raw": item.get("result")}
        time.sleep(1.5)

    return {
        "ok": True,
        "queued": True,
        "pending": True,
        "op": op,
        "req_id": req_id,
        "note": "Операция поставлена в очередь local-cloud-bot-telethon.fifo и выполняется в фоне.",
    }

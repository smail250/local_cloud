"""
Иерархический индексатор архива переписок Telegram (`mistralai/mistral-5-nano`):
  - Режет каждый диалог (>= 40 сообщений, кроме ignored_dialogs) на хронологические чанки по ~350 сообщений
    (с аккуратным выравниванием по границам календарных месяцев).
  - Сохраняет саммари чанков в DynamoDB:
      pk = TG_INBOX#<uid>#DIALOG#<did>, sk = CHUNK#<from_ts[:19]>#<seq:04d>
  - Для многомесячных диалогов строит верхнеуровневую карту месяцев из готовых чанков:
      pk = TG_INBOX#<uid>#DIALOG#<did>, sk = MONTH#<YYYY-MM>
  - Поддерживает:
      1) Разовую фоновую индексацию всего многолетнего архива (resumable + self-chaining через SQS FIFO,
         параллельные вызовы OpenRouter в 6 потоков, без открытия MTProto-сессии и без риска FloodWait).
      2) Автоматическую инкрементальную доиндексацию новых чанков после поллинга (когда накопилось >= 250 новых).
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import re
import time
import uuid

from boto3.dynamodb.conditions import Key

from bot_lib.config_store import (
    DEFAULT_COMPACT_MODEL,
    _to_plain,
    get_digest_prefs,
    get_global_model_config,
    is_dialog_selected_for_summary,
    log_structured,
)
from bot_lib.memory_tools import coalesce_messages, list_telethon_dialogs

INDEX_MODEL = DEFAULT_COMPACT_MODEL  # mistralai/mistral-5-nano
MIN_DIALOG_MSGS_TO_INDEX = 40
CHUNK_TARGET_MSGS = 350
CHUNK_MONTH_SPLIT_MIN_MSGS = 120
INCREMENTAL_MIN_NEW_MSGS = 250
INDEX_MAX_WORKERS = 6
INDEX_SOFT_DEADLINE_SEC = 75.0
MAX_CHUNKS_PER_WAVE = 6  # 6 чанков (~2100 сообщений) параллельно за одну волну


def _now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def get_index_job(table, user_id):
    try:
        resp = table.get_item(Key={"pk": f"USER#{user_id}", "sk": "INDEX_JOB#ACTIVE"})
        item = _to_plain(resp.get("Item") or {})
        return item if item else None
    except Exception:
        return None


def save_index_job(table, user_id, job):
    item = dict(job)
    item["pk"] = f"USER#{user_id}"
    item["sk"] = "INDEX_JOB#ACTIVE"
    item["updated_at"] = _now_iso()
    table.put_item(Item=item)


def format_index_job_status(job):
    if not job:
        return {"ok": True, "op": "build_index", "status": "none", "note": "Активных или завершённых задач индексации нет."}
    queue = job.get("queue") or []
    done_cnt = sum(1 for q in queue if q.get("done"))
    pending = [q for q in queue if not q.get("done")]
    return {
        "ok": True,
        "op": "build_index",
        "job_id": job.get("job_id") or "",
        "status": job.get("status") or "unknown",
        "model": job.get("model") or INDEX_MODEL,
        "waves_run": int(job.get("waves_run") or 0),
        "dialogs_total": len(queue),
        "dialogs_done": done_cnt,
        "dialogs_pending": len(pending),
        "current_dialog": pending[0].get("t") if pending else "",
        "total_chunks_created": int(job.get("total_chunks_created") or 0),
        "total_months_created": int(job.get("total_months_created") or 0),
        "total_msgs_indexed": int(job.get("total_msgs_indexed") or 0),
        "started_at": job.get("started_at") or "",
        "updated_at": job.get("updated_at") or "",
        "completed_at": job.get("completed_at") or "",
    }


def _strip_json_fence(raw):
    s = str(raw or "").strip()
    m = re.match(r"^```(?:json)?\s*\n?(.*?)\n?```$", s, flags=re.DOTALL | re.IGNORECASE)
    return m.group(1).strip() if m else s


def _parse_summary_json(raw_text):
    """Разбирает ответ модели формата {'summary': '...', 'tags': [...]} с надёжным fallback."""
    cleaned = _strip_json_fence(raw_text)
    if not cleaned:
        return "", []
    try:
        obj = json.loads(cleaned)
        if isinstance(obj, dict):
            summary = str(obj.get("summary") or "").strip()[:900]
            raw_tags = obj.get("tags") or []
            if isinstance(raw_tags, str):
                raw_tags = [t.strip() for t in raw_tags.split(",")]
            tags = [str(t).strip().lower()[:40] for t in raw_tags if str(t).strip()][:12]
            if summary:
                return summary, tags
    except Exception:
        pass
    # Попытка вытащить JSON-объект из произвольного текста
    m = re.search(r"\{.*\}", cleaned, flags=re.DOTALL)
    if m:
        try:
            obj = json.loads(m.group(0))
            if isinstance(obj, dict) and obj.get("summary"):
                summary = str(obj.get("summary") or "").strip()[:900]
                raw_tags = obj.get("tags") or []
                tags = [str(t).strip().lower()[:40] for t in (raw_tags if isinstance(raw_tags, list) else []) if str(t).strip()][:12]
                return summary, tags
        except Exception:
            pass
    return cleaned[:900], []


def _query_unindexed_dialog_messages(table, user_id, dialog_id, after_ts="", limit=2100):
    """Читает до `limit` хронологических сообщений одного диалога строго после `after_ts`."""
    pk = f"TG_INBOX#{user_id}#DIALOG#{dialog_id}"
    if after_ts:
        kce = Key("pk").eq(pk) & Key("sk").between(f"MSG#{after_ts}~", "MSG#9999-99-99~")
    else:
        kce = Key("pk").eq(pk) & Key("sk").begins_with("MSG#")

    collected = []
    has_more = False
    kwargs = {"KeyConditionExpression": kce, "ScanIndexForward": True}
    while len(collected) < limit:
        resp = table.query(**kwargs)
        for it in resp.get("Items", []):
            collected.append(_to_plain(it))
            if len(collected) >= limit:
                has_more = True
                break
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        if len(collected) >= limit:
            has_more = True
            break
        kwargs["ExclusiveStartKey"] = last_key
    return collected, has_more


def _split_items_into_chunks(items, target_size=None, month_split_min=None):
    """
    Режет хронологический список сообщений на чанки по ~target_size сообщений,
    аккуратно разрывая на границе календарного месяца, если в чанке уже >= month_split_min сообщений.
    """
    if target_size is None:
        target_size = CHUNK_TARGET_MSGS
    if month_split_min is None:
        month_split_min = CHUNK_MONTH_SPLIT_MIN_MSGS
    chunks = []
    buf = []
    buf_month = ""
    for it in items:
        ts = str(it.get("created_at") or "")
        ym = ts[:7] if len(ts) >= 7 else ""
        if buf:
            if len(buf) >= target_size or (ym and buf_month and ym != buf_month and len(buf) >= month_split_min):
                chunks.append(buf)
                buf = []
                buf_month = ""
        if not buf_month and ym:
            buf_month = ym
        buf.append(it)
    if buf:
        chunks.append(buf)
    return chunks


def _summarize_chunk_llm(llm_call_fn, model, dialog_title, chunk_items):
    """Генерирует плотное индексируемое саммари + теги для одного чанка сообщений через mistral-5-nano."""
    lines = coalesce_messages(chunk_items, include_dialog_title=False)
    transcript = "\n".join(lines)[:24000]
    from_ts = str(chunk_items[0].get("created_at") or "")
    to_ts = str(chunk_items[-1].get("created_at") or "")
    msgs = [
        {
            "role": "system",
            "content": (
                "Ты — модуль индексации личного архива Telegram. Сожми фрагмент переписки в компактный индексный JSON.\n"
                "Верни СТРОГО валидный JSON без пояснений: "
                '{"summary": "...", "tags": ["тег1", "тег2", ...]}.\n'
                "Правила:\n"
                "- summary (3-6 плотных предложений, до 650 символов на русском): перечисли все ключевые темы, события, "
                "договорённости, планы, подарки/хотелки, покупки, поездки, суммы/цены, упомянутых людей, места и важные даты.\n"
                "- tags (5-10 коротких ключевых слов/сущностей в нижнем регистре: имена, города, товары, темы, бренды, проекты).\n"
                "- Никакой воды, только факты, по которым агент позже быстро найдёт этот кусок."
            ),
        },
        {
            "role": "user",
            "content": f"Диалог: {dialog_title}\nПериод: {from_ts[:16]} .. {to_ts[:16]} ({len(chunk_items)} сообщ.)\n\n{transcript}",
        },
    ]
    raw = llm_call_fn(model, msgs)
    summary, tags = _parse_summary_json(raw)
    if not summary:
        # Аварийный фолбэк: первые/последние реплики
        summary = " | ".join(lines[:3])[:500]
    return summary, tags


def _build_monthly_rollups_for_dialog(table, user_id, dialog_id, dialog_title, llm_call_fn, model=INDEX_MODEL, max_workers=INDEX_MAX_WORKERS):
    """Строит/обновляет месячные сводки MONTH#YYYY-MM из уже сохранённых CHUNK# этого диалога."""
    pk = f"TG_INBOX#{user_id}#DIALOG#{dialog_id}"
    chunks = []
    kwargs = {"KeyConditionExpression": Key("pk").eq(pk) & Key("sk").begins_with("CHUNK#"), "ScanIndexForward": True}
    while True:
        resp = table.query(**kwargs)
        for it in resp.get("Items", []):
            chunks.append(_to_plain(it))
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key

    if not chunks:
        return 0

    by_month = {}
    for ch in chunks:
        ym = str(ch.get("from_ts") or "")[:7]
        if len(ym) == 7:
            by_month.setdefault(ym, []).append(ch)

    # Читаем уже существующие MONTH# чтобы не пересобирать неизменившиеся месяцы
    existing_months = {}
    m_kwargs = {"KeyConditionExpression": Key("pk").eq(pk) & Key("sk").begins_with("MONTH#"), "ScanIndexForward": True}
    while True:
        resp = table.query(**m_kwargs)
        for it in resp.get("Items", []):
            plain = _to_plain(it)
            existing_months[str(plain.get("month") or "")] = plain
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        m_kwargs["ExclusiveStartKey"] = last_key

    tasks = []
    direct_writes = []
    for ym, m_chunks in sorted(by_month.items()):
        total_m_msgs = sum(int(c.get("msg_count") or 0) for c in m_chunks)
        ex = existing_months.get(ym)
        if ex and int(ex.get("chunk_count") or 0) == len(m_chunks) and int(ex.get("msg_count") or 0) == total_m_msgs:
            continue
        from_ts = str(m_chunks[0].get("from_ts") or "")
        to_ts = str(m_chunks[-1].get("to_ts") or "")
        merged_tags = []
        seen_t = set()
        for c in m_chunks:
            for t in c.get("tags") or []:
                tl = str(t).strip().lower()
                if tl and tl not in seen_t:
                    seen_t.add(tl)
                    merged_tags.append(tl)

        # Если за месяц всего 1 чанк — LLM вызывать не нужно, переносим его саммари напрямую!
        if len(m_chunks) == 1:
            direct_writes.append(
                {
                    "pk": pk,
                    "sk": f"MONTH#{ym}",
                    "month": ym,
                    "dialog_id": str(dialog_id),
                    "dialog_title": str(dialog_title),
                    "chunk_count": 1,
                    "msg_count": total_m_msgs,
                    "from_ts": from_ts,
                    "to_ts": to_ts,
                    "summary": str(m_chunks[0].get("summary") or "")[:450],
                    "tags": merged_tags[:12],
                    "model": model,
                    "updated_at": _now_iso(),
                }
            )
        else:
            tasks.append((ym, m_chunks, total_m_msgs, from_ts, to_ts, merged_tags))

    written = 0
    for item in direct_writes:
        table.put_item(Item=item)
        written += 1

    def _rollup_one(args):
        ym, m_chunks, total_m_msgs, from_ts, to_ts, merged_tags = args
        bullet_block = "\n".join(
            f"- [{str(c.get('from_ts') or '')[:10]}..{str(c.get('to_ts') or '')[:10]}] {c.get('summary') or ''}"
            for c in m_chunks
        )[:14000]
        msgs = [
            {
                "role": "system",
                "content": (
                    "Объедини саммари чанков за один месяц в сверхплотную строку оглавления. "
                    'Верни СТРОГО JSON: {"summary": "2-3 предложения (до 320 симв.) с главными событиями и темами месяца", '
                    '"tags": ["до 10 главных тегов"]}.'
                ),
            },
            {"role": "user", "content": f"Диалог: {dialog_title} | Месяц: {ym} ({total_m_msgs} сообщ.)\n\n{bullet_block}"},
        ]
        try:
            raw = llm_call_fn(model, msgs)
            summary, llm_tags = _parse_summary_json(raw)
        except Exception as err:
            log_structured("DialogIndexer", "month_rollup_error", dialog_id=str(dialog_id), month=ym, error=str(err))
            summary, llm_tags = "", []
        if not summary:
            summary = " / ".join(str(c.get("summary") or "")[:120] for c in m_chunks[:3])[:400]
        final_tags = (llm_tags or merged_tags)[:12]
        return {
            "pk": pk,
            "sk": f"MONTH#{ym}",
            "month": ym,
            "dialog_id": str(dialog_id),
            "dialog_title": str(dialog_title),
            "chunk_count": len(m_chunks),
            "msg_count": total_m_msgs,
            "from_ts": from_ts,
            "to_ts": to_ts,
            "summary": summary[:450],
            "tags": final_tags,
            "model": model,
            "updated_at": _now_iso(),
        }

    if tasks:
        if len(tasks) > 1:
            with ThreadPoolExecutor(max_workers=min(max_workers, len(tasks))) as pool:
                month_items = list(pool.map(_rollup_one, tasks))
        else:
            month_items = [_rollup_one(tasks[0])]
        for mi in month_items:
            table.put_item(Item=mi)
            written += 1

    return written


def _update_dialog_index_cursor(table, user_id, dialog_id, indexed_until_ts, added_chunks, added_msgs):
    table.update_item(
        Key={"pk": f"TG_INBOX#{user_id}", "sk": f"CURSOR#{dialog_id}"},
        UpdateExpression="SET indexed_until_ts = :ts, index_updated_at = :now ADD indexed_chunks :ch, indexed_msgs :ms",
        ExpressionAttributeValues={
            ":ts": str(indexed_until_ts),
            ":now": _now_iso(),
            ":ch": int(added_chunks),
            ":ms": int(added_msgs),
        },
    )


def _index_chunk_batch_parallel(table, user_id, dialog_id, dialog_title, dialog_type, chunk_groups, start_seq, llm_call_fn, model=INDEX_MODEL, max_workers=INDEX_MAX_WORKERS):
    """Параллельно суммиризирует и сохраняет пачку чанков одного диалога."""
    if not chunk_groups:
        return 0, 0, ""

    def _work(idx_group):
        seq_offset, grp = idx_group
        seq = start_seq + seq_offset
        from_ts = str(grp[0].get("created_at") or "")
        to_ts = str(grp[-1].get("created_at") or "")
        first_mid = str(grp[0].get("message_id") or "")
        last_mid = str(grp[-1].get("message_id") or "")
        try:
            summary, tags = _summarize_chunk_llm(llm_call_fn, model, dialog_title, grp)
        except Exception as err:
            log_structured("DialogIndexer", "chunk_llm_error", dialog_id=str(dialog_id), seq=seq, error=str(err))
            lines = coalesce_messages(grp, include_dialog_title=False)
            summary = " | ".join(lines[:3])[:450]
            tags = []
        chunk_id = f"{from_ts[:19]}#{seq:04d}"
        return {
            "pk": f"TG_INBOX#{user_id}#DIALOG#{dialog_id}",
            "sk": f"CHUNK#{chunk_id}",
            "chunk_id": chunk_id,
            "dialog_id": str(dialog_id),
            "dialog_title": str(dialog_title),
            "dialog_type": str(dialog_type or "dm"),
            "seq": seq,
            "from_ts": from_ts,
            "to_ts": to_ts,
            "first_msg_id": first_mid,
            "last_msg_id": last_mid,
            "msg_count": len(grp),
            "summary": summary,
            "tags": tags,
            "model": model,
            "created_at": _now_iso(),
        }

    indexed_pairs = list(enumerate(chunk_groups, 1))
    if len(indexed_pairs) > 1:
        with ThreadPoolExecutor(max_workers=min(max_workers, len(indexed_pairs))) as pool:
            chunk_items = list(pool.map(_work, indexed_pairs))
    else:
        chunk_items = [_work(indexed_pairs[0])]

    for ci in chunk_items:
        table.put_item(Item=ci)

    total_msgs = sum(int(ci["msg_count"]) for ci in chunk_items)
    last_ts = str(chunk_items[-1]["to_ts"])
    _update_dialog_index_cursor(table, user_id, dialog_id, last_ts, len(chunk_items), total_msgs)
    return len(chunk_items), total_msgs, last_ts


def index_dialog_incremental_if_ready(table, user_id, dialog_id, dialog_title, dialog_type, cursor_item, llm_call_fn, model=INDEX_MODEL):
    """
    Тихая инкрементальная доиндексация одного диалога после поллинга:
    если диалог уже индексировался (или накопил >= INCREMENTAL_MIN_NEW_MSGS новых сообщений после indexed_until_ts),
    создаёт 1 новый чанк и обновляет сводку месяца.
    """
    after_ts = str((cursor_item or {}).get("indexed_until_ts") or "").strip()
    if not after_ts:
        # Незаиндексированные диалоги индексируются разовым build_index, чтобы не грузить обычный poll
        return 0
    items, _ = _query_unindexed_dialog_messages(table, user_id, dialog_id, after_ts=after_ts, limit=CHUNK_TARGET_MSGS + 50)
    if len(items) < INCREMENTAL_MIN_NEW_MSGS:
        return 0
    batch = items[:CHUNK_TARGET_MSGS]
    prev_seq = int((cursor_item or {}).get("indexed_chunks") or 0)
    created_cnt, _, _ = _index_chunk_batch_parallel(
        table, user_id, dialog_id, dialog_title, dialog_type, [batch], prev_seq, llm_call_fn, model=model, max_workers=1
    )
    if created_cnt > 0:
        _build_monthly_rollups_for_dialog(table, user_id, dialog_id, dialog_title, llm_call_fn, model=model, max_workers=2)
        log_structured("DialogIndexer", "incremental_chunk_added", user_id=str(user_id), dialog_id=str(dialog_id), msgs=len(batch))
    return created_cnt


DEFAULT_INDEX_GROUP_KEYWORDS = []


def _normalize_group_match(text):
    return re.sub(r"[^\w]+", "", str(text or "").lower().replace("_", ""))


def _matches_target_index_group(title, keywords):
    norm_title = _normalize_group_match(title)
    if not norm_title:
        return False
    for kw in keywords or []:
        norm_kw = _normalize_group_match(kw)
        if norm_kw and norm_kw in norm_title:
            return True
    return False


def run_build_index_wave(
    table,
    user_id,
    payload,
    llm_call_fn,
    notify_fn=None,
    model=INDEX_MODEL,
    soft_deadline_sec=INDEX_SOFT_DEADLINE_SEC,
):
    """
    Выполняет одну resumable-волну индексации архива (`action="start"|"continue"|"status"|"cancel"`).
    По умолчанию индексирует личные чаты (`dm`) и группы, выбранные пользователем в `summary_dialogs` (или по `group_keywords`).
    Возвращает dict результата (и опционально `_enqueue_next` для самопродолжения через SQS FIFO).
    """
    action = str(payload.get("action") or "start").strip().lower()
    if action == "status":
        return format_index_job_status(get_index_job(table, user_id))
    if action == "cancel":
        job = get_index_job(table, user_id)
        if job:
            job["status"] = "cancelled"
            save_index_job(table, user_id, job)
        return format_index_job_status(job)

    started_at = time.time()
    deadline = started_at + float(payload.get("soft_deadline_sec") or soft_deadline_sec)
    global_compact = get_global_model_config(table).get("compact_model") or INDEX_MODEL
    use_model = str(payload.get("model") or global_compact or model or INDEX_MODEL).strip()
    force_rebuild = bool(payload.get("force", False))

    job = get_index_job(table, user_id) if action == "continue" else None
    if action == "continue" and (not job or job.get("status") in ("completed", "cancelled")):
        return format_index_job_status(job)

    if not job:
        prefs = get_digest_prefs(table, user_id)
        vip_set = {str(x).strip().lower() for x in (prefs.get("vip_dialogs") or []) if str(x).strip()}
        only_dialog_id = str(payload.get("dialog_id") or "").strip()
        raw_kw = payload.get("group_keywords")
        explicit_group_keywords = [str(k).strip() for k in raw_kw if str(k).strip()] if isinstance(raw_kw, list) else []
        eff_prefs = dict(prefs)
        if "include_dms" in payload and payload.get("include_dms") is not None:
            eff_prefs["summary_include_dms"] = bool(payload.get("include_dms"))

        # Загружаем ВСЕ курсоры пользователя напрямую с пагинацией (без 11k-лимита LLM-инструмента list_telethon_dialogs!)
        cursors = {}
        c_kwargs = {"KeyConditionExpression": Key("pk").eq(f"TG_INBOX#{user_id}") & Key("sk").begins_with("CURSOR#")}
        while True:
            resp = table.query(**c_kwargs)
            for it in resp.get("Items", []):
                plain = _to_plain(it)
                did_k = str(plain.get("dialog_id") or "")
                if did_k:
                    cursors[did_k] = plain
            lk = resp.get("LastEvaluatedKey")
            if not lk:
                break
            c_kwargs["ExclusiveStartKey"] = lk

        queue = []
        for did, cur in cursors.items():
            did = str(did or "").strip()
            title = str(cur.get("dialog_title") or did)[:100]
            dtype = str(cur.get("dialog_type") or "dm").lower()
            uname = str(cur.get("username") or "").strip()
            total_stored = int(cur.get("total_stored") or 0)
            if only_dialog_id and did != only_dialog_id:
                continue
            if not only_dialog_id:
                if total_stored < MIN_DIALOG_MSGS_TO_INDEX:
                    continue
                selected_by_prefs = is_dialog_selected_for_summary(did, dtype, title, uname, eff_prefs)
                selected_by_kw = bool(explicit_group_keywords and _matches_target_index_group(title, explicit_group_keywords))
                if not (selected_by_prefs or selected_by_kw):
                    continue
            prev_ts = "" if force_rebuild else str(cur.get("indexed_until_ts") or "")
            prev_seq = 0 if force_rebuild else int(cur.get("indexed_chunks") or 0)
            last_msg_at = str(cur.get("last_msg_at") or "")
            if not only_dialog_id and not force_rebuild and prev_ts and last_msg_at and prev_ts >= last_msg_at:
                # Диалог уже полностью проиндексирован до последнего сообщения — не тратим запросы повторно
                continue
            is_vip = (
                did.lower() in vip_set
                or title.lower() in vip_set
                or bool(explicit_group_keywords and _matches_target_index_group(title, explicit_group_keywords))
            )
            queue.append(
                {
                    "did": did,
                    "t": title,
                    "dt": dtype,
                    "vip": is_vip,
                    "est": total_stored,
                    "indexed_ts": prev_ts,
                    "seq": prev_seq,
                    "chunks": 0,
                    "msgs": 0,
                    "done": False,
                }
            )

        # Сначала VIP-чаты, затем самые крупные диалоги
        queue.sort(key=lambda x: (not x["vip"], -x["est"]))
        job = {
            "job_id": f"idx{datetime.now(timezone.utc).strftime('%Y%m%d%H%M')}{uuid.uuid4().hex[:4]}",
            "status": "running",
            "model": use_model,
            "waves_run": 0,
            "total_chunks_created": 0,
            "total_months_created": 0,
            "total_msgs_indexed": 0,
            "notify_chat_id": int(payload.get("notify_chat_id") or user_id),
            "started_at": _now_iso(),
            "queue": queue,
        }
        save_index_job(table, user_id, job)

    job["waves_run"] = int(job.get("waves_run") or 0) + 1
    queue = job.get("queue") or []
    hit_deadline = False

    for entry in queue:
        if entry.get("done"):
            continue
        did = entry["did"]
        title = entry["t"]
        dtype = entry.get("dt") or "dm"

        while time.time() < deadline:
            batch_limit = CHUNK_TARGET_MSGS * MAX_CHUNKS_PER_WAVE
            items, has_more = _query_unindexed_dialog_messages(
                table, user_id, did, after_ts=entry.get("indexed_ts") or "", limit=batch_limit
            )
            if not items:
                # Финализируем месячные сводки для диалога и помечаем завершённым
                m_cnt = _build_monthly_rollups_for_dialog(
                    table, user_id, did, title, llm_call_fn, model=use_model, max_workers=INDEX_MAX_WORKERS
                )
                job["total_months_created"] = int(job.get("total_months_created") or 0) + m_cnt
                entry["done"] = True
                save_index_job(table, user_id, job)
                break

            chunk_groups = _split_items_into_chunks(items)
            # Если впереди ещё есть сообщения и последний кусок слишком маленький (< 100), оставим его до следующей волны
            if has_more and len(chunk_groups) > 1 and len(chunk_groups[-1]) < 100:
                chunk_groups = chunk_groups[:-1]

            created_ch, created_ms, last_ts = _index_chunk_batch_parallel(
                table,
                user_id,
                did,
                title,
                dtype,
                chunk_groups,
                int(entry.get("seq") or 0),
                llm_call_fn,
                model=use_model,
                max_workers=INDEX_MAX_WORKERS,
            )
            entry["seq"] = int(entry.get("seq") or 0) + created_ch
            entry["chunks"] = int(entry.get("chunks") or 0) + created_ch
            entry["msgs"] = int(entry.get("msgs") or 0) + created_ms
            if last_ts:
                entry["indexed_ts"] = last_ts

            job["total_chunks_created"] = int(job.get("total_chunks_created") or 0) + created_ch
            job["total_msgs_indexed"] = int(job.get("total_msgs_indexed") or 0) + created_ms
            save_index_job(table, user_id, job)

            if not has_more:
                m_cnt = _build_monthly_rollups_for_dialog(
                    table, user_id, did, title, llm_call_fn, model=use_model, max_workers=INDEX_MAX_WORKERS
                )
                job["total_months_created"] = int(job.get("total_months_created") or 0) + m_cnt
                entry["done"] = True
                save_index_job(table, user_id, job)
                break

        if not entry.get("done"):
            hit_deadline = True
            break

    all_done = all(e.get("done") for e in queue)
    next_payload = None
    if all_done:
        job["status"] = "completed"
        job["completed_at"] = _now_iso()
        save_index_job(table, user_id, job)
    else:
        job["status"] = "running"
        save_index_job(table, user_id, job)
        next_payload = {
            "op": "build_index",
            "action": "continue",
            "user_id": str(user_id),
            "job_id": job["job_id"],
            "model": use_model,
        }

    status_out = format_index_job_status(job)
    log_structured(
        "DialogIndexer",
        "wave_done",
        user_id=str(user_id),
        job_id=job["job_id"],
        status=job["status"],
        waves=job["waves_run"],
        dialogs_done=status_out["dialogs_done"],
        dialogs_total=status_out["dialogs_total"],
        chunks=status_out["total_chunks_created"],
        months=status_out["total_months_created"],
        msgs=status_out["total_msgs_indexed"],
        hit_deadline=hit_deadline,
    )

    if all_done and notify_fn and job.get("notify_chat_id"):
        notice = (
            f"🗂 **Индексация архива переписок завершена!**\n\n"
            f"• Модель: `{use_model}`\n"
            f"• Проиндексировано диалогов: **{status_out['dialogs_done']}/{status_out['dialogs_total']}**\n"
            f"• Создано чанков: **{status_out['total_chunks_created']}** | Месячных сводок: **{status_out['total_months_created']}**\n"
            f"• Охвачено сообщений: **{status_out['total_msgs_indexed']}**\n\n"
            f"Теперь агент первым делом ищет по саммари-индексу и подгружает оригиналы строго нужного чанка."
        )
        notify_fn(job["notify_chat_id"], notice)

    if next_payload:
        status_out["_enqueue_next"] = (
            next_payload,
            f"idx-{user_id}-{job['job_id']}-w{job['waves_run']}",
        )
    return status_out

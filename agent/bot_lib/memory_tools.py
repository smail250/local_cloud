"""
3-уровневая токен-экономичная память и ленивые инструменты выборки (Agentic Retrieval):
  - Слой A: скользящее рабочее окно чата с ботом + компактизация через дешёвую compact_model (mistral-5-nano).
  - Слой B: архив личных чатов Telethon (TG_INBOX#<uid>#DIALOG#<did> + timeline-index GSI по дням)
            с burst-склейкой сообщений (экономия 40-60% токенов) и иерархическими дневными саммари.
  - Слой C: инструменты агента (<MEMORY_TOOL> в Lambda, memory_tool в ECS):
      * list_dialogs       — каталог диалогов Telethon
      * get_by_date        — выборка по дате/диапазону дат (GSI Query без Scan!)
      * get_recent         — последние N сообщений (до 1000) с Map-Reduce сжатием через compact_model
      * search             — поиск по ключевым словам / отправителю с ±2 строками контекста
      * bot_history_query  — поиск по дате/словам в старой (уже скомпактизированной) истории самого бота
"""
import calendar
from concurrent.futures import ThreadPoolExecutor
import json
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from boto3.dynamodb.conditions import Key

from bot_lib.config_store import (
    DEFAULT_COMPACT_MODEL,
    DEFAULT_TIMEZONE,
    MAX_RETRIEVAL_MESSAGES,
    _to_plain,
    get_digest_prefs,
    get_user_config,
    log_structured,
)

BURST_WINDOW_SECONDS = 180  # Склеиваем подряд идущие сообщения одного автора за 3 минуты
MAP_CHUNK_SIZE = 100  # Чанк для Map-Reduce сжатия больших срезов (до 1000 сообщений)
MAX_TOOL_RETURN_CHARS = 12000
MAX_DIALOG_SEARCH_SCAN = 25000  # Верхний предел скана внутри ОДНОЙ партиции диалога при поиске за все годы


def _normalize_compact(text):
    return re.sub(r"[^\w]+", "", str(text or "").lower().replace("_", ""), flags=re.UNICODE)


def _parse_iso_dt(iso_str):
    if not iso_str:
        return None
    s = str(iso_str).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return None


def _get_tz(tz_name):
    try:
        return ZoneInfo(str(tz_name or DEFAULT_TIMEZONE).strip())
    except Exception:
        return timezone.utc


def _has_explicit_time(raw_str):
    s = str(raw_str or "").strip()
    return bool(re.search(r"[T\s]\d{1,2}:\d{2}", s))


def _parse_flex_date_bound(raw_str, is_end=False):
    """Принимает 'YYYY', 'YYYY-MM' или 'YYYY-MM-DD' и возвращает точную границу 'YYYY-MM-DD'."""
    s = str(raw_str or "").strip()
    if re.fullmatch(r"\d{4}", s):
        return f"{s}-12-31" if is_end else f"{s}-01-01"
    if re.fullmatch(r"\d{4}-\d{2}", s):
        y, m = int(s[:4]), int(s[5:7])
        if not (1 <= m <= 12):
            raise ValueError(f"Неверный месяц в дате: {raw_str}")
        last_day = calendar.monthrange(y, m)[1]
        return f"{y:04d}-{m:02d}-{last_day:02d}" if is_end else f"{y:04d}-{m:02d}-01"
    d_str = s[:10]
    datetime.strptime(d_str, "%Y-%m-%d")
    return d_str


def _normalize_date_bounds(date_from, date_to=None):
    """Нормализует диапазон дат ('YYYY' / 'YYYY-MM' / 'YYYY-MM-DD') в пару (start_ymd, end_ymd)."""
    try:
        d1 = _parse_flex_date_bound(date_from, is_end=False)
        d2 = _parse_flex_date_bound(date_to or date_from, is_end=True)
    except ValueError as err:
        raise ValueError(f"Неверный формат даты (ожидается YYYY-MM-DD, YYYY-MM, YYYY или YYYY-MM-DDTHH:MM): {date_from}..{date_to}") from err
    if d2 < d1:
        d1, d2 = d2, d1
    return d1, d2


def _parse_single_datetime_bound(raw_str, time_override="", tz_name=DEFAULT_TIMEZONE, is_end=False):
    """
    Парсит границу диапазона в UTC-datetime:
      - '2026-12-31T22:00' / '2026-12-31 22:00:00' (без смещения -> интерпретируется в tz_name)
      - '2026-12-31T20:00:00Z' / '2026-12-31T22:00+02:00' (со смещением -> уважает смещение)
      - '2026-12-31' + time_override='22:00' (в tz_name)
      - '2026-12-31' / '2024-05' / '2022' без времени -> начало/конец суток в UTC (совместимость со старым API)
    Возвращает (dt_utc, has_time: bool).
    """
    s = str(raw_str or "").strip()
    t_ov = str(time_override or "").strip()
    if _has_explicit_time(s):
        norm = s.replace(" ", "T")
        if norm.endswith("Z"):
            norm = norm[:-1] + "+00:00"
        dt = datetime.fromisoformat(norm)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_get_tz(tz_name))
        if is_end and len(re.findall(r":", s.split("T")[-1].split(" ")[-1].split("+")[0].split("-")[0])) == 1:
            dt = dt.replace(second=59, microsecond=999999)
        return dt.astimezone(timezone.utc), True

    ymd = _parse_flex_date_bound(s, is_end=is_end)
    if t_ov:
        m = re.fullmatch(r"(\d{1,2}):(\d{2})(?::(\d{2}))?", t_ov)
        if not m:
            raise ValueError(f"Неверный формат времени '{t_ov}' (ожидается HH:MM или HH:MM:SS).")
        hh, mm, ss = int(m.group(1)), int(m.group(2)), int(m.group(3) or (59 if is_end else 0))
        y, mo, da = int(ymd[:4]), int(ymd[5:7]), int(ymd[8:10])
        dt = datetime(y, mo, da, hh, mm, ss, 999999 if is_end else 0, tzinfo=_get_tz(tz_name))
        return dt.astimezone(timezone.utc), True

    y, mo, da = int(ymd[:4]), int(ymd[5:7]), int(ymd[8:10])
    if is_end:
        return datetime(y, mo, da, 23, 59, 59, 999999, tzinfo=timezone.utc), False
    return datetime(y, mo, da, 0, 0, 0, 0, tzinfo=timezone.utc), False


def _normalize_datetime_window(date_from, date_to="", time_from="", time_to="", tz_name=DEFAULT_TIMEZONE):
    """Возвращает (start_utc_iso, end_utc_iso, label_from, label_to, has_time_filter)."""
    try:
        dt1, has_t1 = _parse_single_datetime_bound(date_from, time_override=time_from, tz_name=tz_name, is_end=False)
        dt2, has_t2 = _parse_single_datetime_bound(date_to or date_from, time_override=time_to, tz_name=tz_name, is_end=True)
    except ValueError as err:
        raise ValueError(
            f"Неверный формат даты/времени (ожидается YYYY-MM-DD, YYYY-MM, YYYY или YYYY-MM-DDTHH:MM): {date_from}..{date_to}"
        ) from err
    if dt2 < dt1:
        dt1, dt2 = dt2, dt1
    has_time = has_t1 or has_t2
    start_iso = dt1.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    end_iso = dt2.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if has_time:
        label_from = dt1.strftime("%Y-%m-%dT%H:%M:%SZ")
        label_to = dt2.strftime("%Y-%m-%dT%H:%M:%SZ")
    else:
        label_from = dt1.strftime("%Y-%m-%d")
        label_to = dt2.strftime("%Y-%m-%d")
    return start_iso, end_iso, label_from, label_to, has_time


def _expand_date_range(date_from, date_to=None, max_days=31):
    """Разворачивает 'YYYY-MM-DD'..'YYYY-MM-DD' в список дней (ограничено max_days для защиты от Scan/перегруза)."""
    d1_str, d2_str = _normalize_date_bounds(date_from, date_to)
    d1 = datetime.strptime(d1_str, "%Y-%m-%d").date()
    d2 = datetime.strptime(d2_str, "%Y-%m-%d").date()
    days = []
    cur = d1
    while cur <= d2 and len(days) < max_days:
        days.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return days


def coalesce_messages(items, include_dialog_title=False):
    """
    Склеивает подряд идущие сообщения одного автора в одном диалоге (в пределах 3 минут)
    в одну компактную строку. Экономит 40–60% токенов без потери смысла, дат и msg_id.
    """
    if not items:
        return []

    lines = []
    buf = None

    def flush():
        nonlocal buf
        if not buf:
            return
        ts_short = buf["ts"][:16].replace("T", " ")
        dlg_prefix = f"[{buf['dialog']}] " if (include_dialog_title and buf.get("dialog")) else ""
        id_tag = (
            f"#{buf['first_id']}..{buf['last_id']}"
            if buf["first_id"] != buf["last_id"]
            else f"#{buf['first_id']}"
        )
        body = " | ".join(buf["texts"])
        lines.append(f"[{ts_short}] {dlg_prefix}{buf['sender']} ({id_tag}): {body}")
        buf = None

    for it in items:
        text = " ".join(str(it.get("text") or "").split())
        media_tag = str(it.get("media_tag") or "").strip()
        if media_tag and media_tag not in text:
            text = f"{media_tag} {text}".strip()
        if not text:
            continue

        sender = str(it.get("sender_name") or it.get("role") or "unknown")
        dialog = str(it.get("dialog_title") or it.get("dialog_id") or "")
        ts = str(it.get("created_at") or "")
        dt = _parse_iso_dt(ts)
        mid = str(it.get("message_id") or "")

        can_merge = (
            buf is not None
            and buf["sender"] == sender
            and buf["dialog"] == dialog
            and buf["dt"] is not None
            and dt is not None
            and 0 <= (dt - buf["dt"]).total_seconds() <= BURST_WINDOW_SECONDS
            and sum(len(t) for t in buf["texts"]) + len(text) < 900
        )
        if can_merge:
            buf["texts"].append(text)
            buf["last_id"] = mid or buf["last_id"]
            buf["dt"] = dt
        else:
            flush()
            buf = {
                "sender": sender,
                "dialog": dialog,
                "ts": ts,
                "dt": dt,
                "first_id": mid,
                "last_id": mid,
                "texts": [text],
            }
    flush()
    return lines


def _map_reduce_compact(lines, llm_call_fn, compact_model, focus_query="", max_output_chars=8000):
    """
    Сжимает большой массив сообщений (81..1000 сообщений) через дешёвую compact_model (mistral-5-nano)
    в 2 этапа (параллельный Map чанками по ~100 строк -> Reduce в единую выжимку с датами, авторами и msg_id).
    """
    if not lines:
        return ""
    if not llm_call_fn:
        joined = "\n".join(lines)
        return joined[-max_output_chars:]

    focus_hint = f"Фокус запроса пользователя: {focus_query}\n" if focus_query else ""
    chunks = [lines[i : i + MAP_CHUNK_SIZE] for i in range(0, len(lines), MAP_CHUNK_SIZE)]

    log_structured(
        "MemoryMapReduce",
        "start",
        model=compact_model,
        total_lines=len(lines),
        chunks=len(chunks),
        has_focus=bool(focus_query),
    )

    def _run_chunk(idx_chunk):
        idx, chunk = idx_chunk
        chunk_text = "\n".join(chunk)
        if len(chunk_text) > 24000:
            chunk_text = chunk_text[:24000] + "\n...[truncated]"
        msgs = [
            {
                "role": "system",
                "content": (
                    "Ты — модуль сжатия архива переписок. Сделай плотную фактологическую выжимку фрагмента чата "
                    "(до 1200 символов). Обязательно сохраняй точные даты/время, имена отправителей, договорённости, "
                    "ссылки, числа и ID ключевых сообщений (#id). Без воды."
                ),
            },
            {
                "role": "user",
                "content": f"{focus_hint}Фрагмент {idx}/{len(chunks)}:\n{chunk_text}",
            },
        ]
        try:
            out = llm_call_fn(compact_model, msgs)
            if out:
                return f"[Блок {idx}/{len(chunks)}]\n{out.strip()}"
        except Exception as err:
            log_structured("MemoryMapReduce", "chunk_error", chunk=idx, error=str(err))
            return f"[Блок {idx} fallback]\n" + "\n".join(chunk[-15:])
        return ""

    if len(chunks) > 1:
        with ThreadPoolExecutor(max_workers=min(5, len(chunks))) as pool:
            raw_parts = list(pool.map(_run_chunk, enumerate(chunks, 1)))
    else:
        raw_parts = [_run_chunk((1, chunks[0]))]

    partial_summaries = [p for p in raw_parts if p]

    combined = "\n\n".join(partial_summaries)
    if len(chunks) == 1 or len(combined) <= max_output_chars:
        return combined[:max_output_chars]

    # Reduce step
    reduce_msgs = [
        {
            "role": "system",
            "content": (
                "Объедини выжимки нескольких хронологических фрагментов переписки в единый связный отчёт "
                "(до 4000 символов). Сохрани хронологию, даты, авторов, ключевые факты и #id сообщений."
            ),
        },
        {"role": "user", "content": f"{focus_hint}{combined[:28000]}"},
    ]
    try:
        reduced = llm_call_fn(compact_model, reduce_msgs)
        if reduced:
            return reduced.strip()[:max_output_chars]
    except Exception as err:
        log_structured("MemoryMapReduce", "reduce_error", error=str(err))
    return combined[:max_output_chars]


def list_telethon_dialogs(table, user_id, query="", limit=30):
    """Возвращает каталог всех отслеживаемых диалогов Telethon из TG_INBOX#<uid>/CURSOR#* (с пагинацией и итогами)."""
    items = []
    kwargs = {
        "KeyConditionExpression": Key("pk").eq(f"TG_INBOX#{user_id}") & Key("sk").begins_with("CURSOR#"),
    }
    while True:
        resp = table.query(**kwargs)
        for it in resp.get("Items", []):
            items.append(_to_plain(it))
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key

    total_dialogs = len(items)
    total_messages = sum(int(it.get("total_stored") or 0) for it in items)
    archived_dialogs = sum(1 for it in items if it.get("permanent_archive"))
    backfill_done_dialogs = sum(1 for it in items if it.get("backfill_done"))

    q = (query or "").strip().lower()
    q_compact = _normalize_compact(q)
    if q:
        filtered = []
        for it in items:
            title_s = str(it.get("dialog_title") or "")
            uname_s = str(it.get("username") or "")
            did_s = str(it.get("dialog_id") or "")
            if (
                q in title_s.lower()
                or q in uname_s.lower()
                or q in did_s.lower()
                or (q_compact and q_compact in _normalize_compact(title_s))
            ):
                filtered.append(it)
        items = filtered

    prefs = get_digest_prefs(table, user_id)
    vip_set = {str(x).strip().lower() for x in (prefs.get("vip_dialogs") or []) if str(x).strip()}
    ign_set = {str(x).strip().lower() for x in (prefs.get("ignored_dialogs") or []) if str(x).strip()}

    items.sort(key=lambda x: str(x.get("last_msg_at") or x.get("updated_at") or ""), reverse=True)
    cap = max(1, min(int(limit or 30), 200))
    result = []
    approx_chars = 300
    truncated = False

    for it in items[:cap]:
        did_s = str(it.get("dialog_id") or "")
        title_s = str(it.get("dialog_title") or "")
        uname_s = str(it.get("username") or "").lstrip("@")
        keys_low = {did_s.lower(), title_s.lower(), uname_s.lower(), f"@{uname_s.lower()}" if uname_s else ""}
        keys_low.discard("")
        entry = {
            "dialog_id": did_s,
            "title": title_s,
            "type": it.get("dialog_type") or "dm",
            "last_msg_at": it.get("last_msg_at") or "",
            "total_stored": int(it.get("total_stored") or 0),
        }
        if it.get("username"):
            entry["username"] = it.get("username")
        if it.get("oldest_msg_at"):
            entry["oldest_msg_at"] = it.get("oldest_msg_at")
        if it.get("permanent_archive"):
            entry["permanent_archive"] = True
        if it.get("backfill_done"):
            entry["backfill_done"] = True
        if int(it.get("indexed_chunks") or 0) > 0:
            entry["indexed_chunks"] = int(it.get("indexed_chunks") or 0)
            if it.get("indexed_until_ts"):
                entry["indexed_until_ts"] = str(it.get("indexed_until_ts"))[:19]
        if keys_low & vip_set:
            entry["is_vip"] = True
        if keys_low & ign_set:
            entry["is_ignored"] = True

        entry_size = len(json.dumps(entry, ensure_ascii=False)) + 2
        if result and approx_chars + entry_size > 11000:
            truncated = True
            break
        result.append(entry)
        approx_chars += entry_size

    out = {
        "ok": True,
        "count": len(result),
        "total_dialogs": total_dialogs,
        "total_messages": total_messages,
        "archived_dialogs": archived_dialogs,
        "backfill_done_dialogs": backfill_done_dialogs,
        "dialogs": result,
    }
    if truncated or len(items) > len(result):
        out["truncated"] = True
        out["matched_dialogs"] = len(items)
        out["hint"] = "Список ограничен по размеру контекста; для поиска конкретного чата передай query='имя'."
    return out


def get_daily_summaries(table, user_id, days):
    """Читает сохранённые дневные саммари TG_INBOX#<uid>/SUMMARY#<YYYY-MM-DD>."""
    summaries = {}
    for day in days:
        try:
            resp = table.get_item(Key={"pk": f"TG_INBOX#{user_id}", "sk": f"SUMMARY#{day}"})
            item = resp.get("Item")
            if item and item.get("summary"):
                summaries[day] = {
                    "date": day,
                    "msg_count": int(item.get("msg_count") or 0),
                    "summary": str(item.get("summary")),
                }
        except Exception:
            pass
    return summaries


def save_daily_summary(table, user_id, day_str, summary_text, msg_count=0, last_msg_ts=""):
    """Сохраняет/обновляет дневное саммари переписок Telethon (без TTL — хранится долго и стоит копейки)."""
    item = {
        "pk": f"TG_INBOX#{user_id}",
        "sk": f"SUMMARY#{day_str}",
        "date": day_str,
        "summary": str(summary_text)[:4000],
        "msg_count": int(msg_count),
        "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    if last_msg_ts:
        item["last_msg_ts"] = str(last_msg_ts)
    table.put_item(Item=item)


def _item_matches_filters(
    it,
    dialog_id="",
    dialog_type="",
    only_incoming=False,
    ignored_set=None,
    scope="",
    vip_set=None,
):
    it_did = str(it.get("dialog_id") or it.get("chat_id") or "").strip()
    it_title = str(it.get("dialog_title") or "").strip().lower()
    it_type = str(it.get("dialog_type") or "").lower()
    if dialog_id and it_did != dialog_id:
        return False
    if ignored_set and not dialog_id:
        if it_did.lower() in ignored_set or (it_title and it_title in ignored_set):
            return False
    if scope in ("dms_and_vip", "vip_only") and not dialog_id:
        is_vip = bool(vip_set and (it_did.lower() in vip_set or (it_title and it_title in vip_set)))
        if scope == "vip_only" and not is_vip:
            return False
        if scope == "dms_and_vip" and it_type != "dm" and not is_vip:
            return False
    if dialog_type and dialog_type != "all":
        if it_type and it_type != dialog_type:
            return False
    if only_incoming:
        if bool(it.get("is_outgoing")) or str(it.get("sender_name") or "").strip() == "Я":
            return False
    return True


def _utc_days_between(start_iso, end_iso, max_days=31):
    d1 = datetime.strptime(start_iso[:10], "%Y-%m-%d").date()
    d2 = datetime.strptime(end_iso[:10], "%Y-%m-%d").date()
    if d2 < d1:
        d1, d2 = d2, d1
    days = []
    cur = d1
    while cur <= d2 and len(days) < max_days:
        days.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return days


def _query_messages_by_time_window(
    table,
    gsi_prefix,
    start_utc_iso,
    end_utc_iso,
    dialog_id="",
    dialog_type="",
    only_incoming=False,
    ignored_set=None,
    scope="",
    vip_set=None,
    max_items=MAX_RETRIEVAL_MESSAGES,
    newest_first=False,
    max_days=31,
):
    """
    Читает сообщения строго в указанном временном окне [start_utc_iso..end_utc_iso]
    через GSI timeline-index (`gsi1sk BETWEEN lo AND hi`, 0 Scan!).
    При `newest_first=True` идёт с конца (от самых свежих к старым), затем возвращает в хронологическом порядке.
    """
    days = _utc_days_between(start_utc_iso, end_utc_iso, max_days=max_days)
    if not days:
        return []
    first_day = days[0]
    last_day = days[-1]
    iter_days = list(reversed(days)) if newest_first else days

    collected = []
    target_dlg = str(dialog_id or "").strip()
    dtype_norm = str(dialog_type or "").strip().lower()

    for day in iter_days:
        sk_lo = start_utc_iso if day == first_day else f"{day}T00:00:00"
        sk_hi = f"{end_utc_iso}~" if day == last_day else f"{day}T23:59:59.999999Z~"
        kwargs = {
            "IndexName": "timeline-index",
            "KeyConditionExpression": Key("gsi1pk").eq(f"{gsi_prefix}#DAY#{day}") & Key("gsi1sk").between(sk_lo, sk_hi),
            "ScanIndexForward": not newest_first,
        }
        while len(collected) < max_items:
            resp = table.query(**kwargs)
            for it in resp.get("Items", []):
                plain = _to_plain(it)
                if not _item_matches_filters(
                    plain,
                    target_dlg,
                    dtype_norm,
                    only_incoming,
                    ignored_set=ignored_set,
                    scope=scope,
                    vip_set=vip_set,
                ):
                    continue
                collected.append(plain)
                if len(collected) >= max_items:
                    break
            last_key = resp.get("LastEvaluatedKey")
            if not last_key or len(collected) >= max_items:
                break
            kwargs["ExclusiveStartKey"] = last_key
        if len(collected) >= max_items:
            break

    if newest_first:
        collected.reverse()
    return collected


def _query_messages_by_days(table, gsi_prefix, days, dialog_id=None, max_items=MAX_RETRIEVAL_MESSAGES, newest_first=False):
    """Читает сообщения за указанные дни через GSI timeline-index (0 Scan!)."""
    if not days:
        return []
    start_iso = f"{days[0]}T00:00:00.000000Z"
    end_iso = f"{days[-1]}T23:59:59.999999Z"
    return _query_messages_by_time_window(
        table,
        gsi_prefix,
        start_iso,
        end_iso,
        dialog_id=dialog_id or "",
        max_items=max_items,
        newest_first=newest_first,
        max_days=max(31, len(days)),
    )


def _query_dialog_time_range(
    table,
    pk,
    start_utc_iso,
    end_utc_iso,
    only_incoming=False,
    max_items=MAX_RETRIEVAL_MESSAGES,
    newest_first=False,
):
    """Прямой Query по основному ключу одного диалога за произвольное временное окно (включая прошлые годы)."""
    sk_start = f"MSG#{start_utc_iso}"
    sk_end = f"MSG#{end_utc_iso}~"
    kwargs = {
        "KeyConditionExpression": Key("pk").eq(pk) & Key("sk").between(sk_start, sk_end),
        "ScanIndexForward": not newest_first,
    }
    collected = []
    while len(collected) < max_items:
        resp = table.query(**kwargs)
        for it in resp.get("Items", []):
            plain = _to_plain(it)
            if not _item_matches_filters(plain, only_incoming=only_incoming):
                continue
            collected.append(plain)
            if len(collected) >= max_items:
                break
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key
    if newest_first:
        collected.reverse()
    return collected


def _query_dialog_date_range(table, pk, date_from, date_to, max_items=MAX_RETRIEVAL_MESSAGES):
    """Совместимая обёртка для диапазона дат одного диалога."""
    return _query_dialog_time_range(
        table,
        pk,
        f"{date_from}T00:00:00",
        f"{date_to}T23:59:59.999999Z",
        max_items=max_items,
    )


def _search_dialog_partition(
    table,
    pk,
    query_text,
    start_utc_iso="",
    end_utc_iso="",
    only_incoming=False,
    max_hits=30,
    max_scan=MAX_DIALOG_SEARCH_SCAN,
):
    """
    Ищет по всей многолетней истории ОДНОГО диалога (прямой Query по pk, без Scan таблицы и без 31-дневного лимита).
    Идёт от новых сообщений к старым; поддерживает точный поиск подстроки и fallback по всем словам запроса.
    """
    if start_utc_iso:
        sk_start = f"MSG#{start_utc_iso}"
        sk_end = f"MSG#{end_utc_iso}~"
        kce = Key("pk").eq(pk) & Key("sk").between(sk_start, sk_end)
    else:
        kce = Key("pk").eq(pk) & Key("sk").begins_with("MSG#")

    kwargs = {
        "KeyConditionExpression": kce,
        "ScanIndexForward": False,
        "Limit": 500,
    }
    q_low = (query_text or "").strip().lower()
    tokens = [tok for tok in re.split(r"\s+", q_low) if len(tok) >= 2]
    use_tokens = len(tokens) >= 2

    scanned = []
    exact_hit_indices = []
    token_hit_indices = []
    truncated = False

    while len(scanned) < max_scan:
        resp = table.query(**kwargs)
        batch = resp.get("Items", [])
        if not batch:
            break
        for raw_it in batch:
            it = _to_plain(raw_it)
            if not _item_matches_filters(it, only_incoming=only_incoming):
                continue
            idx = len(scanned)
            scanned.append(it)
            if q_low:
                hay = f"{it.get('sender_name', '')} {it.get('dialog_title', '')} {it.get('text', '')}".lower()
                if q_low in hay:
                    exact_hit_indices.append(idx)
                elif use_tokens and all(tok in hay for tok in tokens):
                    token_hit_indices.append(idx)
            if len(scanned) >= max_scan:
                break

        # Останавливаемся рано, как только набрали max_hits точных совпадений + 2 старых сообщения контекста
        if q_low and len(exact_hit_indices) >= max_hits and (len(scanned) - exact_hit_indices[-1]) > 2:
            break

        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        if len(scanned) >= max_scan:
            truncated = True
            break
        kwargs["ExclusiveStartKey"] = last_key

    oldest_scanned_at = str(scanned[-1].get("created_at") or "") if scanned else ""
    if not q_low:
        chosen = list(reversed(scanned[:max_hits]))
        return chosen, len(chosen), len(scanned), oldest_scanned_at, truncated

    hit_indices = exact_hit_indices[:max_hits] if exact_hit_indices else token_hit_indices[:max_hits]
    matched_indices = set()
    for h_idx in hit_indices:
        for n_idx in range(max(0, h_idx - 2), min(len(scanned), h_idx + 3)):
            matched_indices.add(n_idx)

    # Возвращаем в хронологическом порядке (старые -> новые)
    selected = [scanned[i] for i in sorted(matched_indices, reverse=True)]
    return selected, len(hit_indices), len(scanned), oldest_scanned_at, truncated


def _query_recent_from_pk(table, pk, limit, only_incoming=False):
    """Читает последние N сообщений конкретного диалога (ScanIndexForward=False -> reverse)."""
    cap = max(1, min(int(limit or 80), MAX_RETRIEVAL_MESSAGES))
    kwargs = {
        "KeyConditionExpression": Key("pk").eq(pk) & Key("sk").begins_with("MSG#"),
        "ScanIndexForward": False,
        "Limit": min(cap, 200),
    }
    collected = []
    while len(collected) < cap:
        resp = table.query(**kwargs)
        for it in resp.get("Items", []):
            plain = _to_plain(it)
            if not _item_matches_filters(plain, only_incoming=only_incoming):
                continue
            collected.append(plain)
            if len(collected) >= cap:
                break
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key
        kwargs["Limit"] = min(cap - len(collected), 200)
    collected.reverse()
    return collected


def execute_memory_tool(
    table,
    user_id,
    chat_id,
    spec,
    llm_call_fn=None,
    active_conv_id="default",
):
    """
    Единая точка выполнения <MEMORY_TOOL> / memory_tool (Lambda + ECS).
    Поддерживаемые action:
      - list_dialogs
      - get_by_date   (поддерживает точное время YYYY-MM-DDTHH:MM, time_from/time_to, timezone, only_incoming, dialog_type)
      - get_recent    (поддерживает hours=N, limit, only_incoming, dialog_type; всегда от новых к старым!)
      - search        (с dialog_id — по всем прошлым годам; без dialog_id — с точным окном времени/дат)
      - bot_history_query
    """
    if not isinstance(spec, dict):
        return {"ok": False, "error": "Параметры memory_tool должны быть JSON-объектом."}

    action = str(spec.get("action") or "").strip().lower()
    cfg = get_user_config(table, user_id)
    compact_model = cfg.get("compact_model") or DEFAULT_COMPACT_MODEL
    raw_limit = int(cfg.get("raw_retrieval_limit") or 80)
    user_tz = str(spec.get("timezone") or cfg.get("timezone") or DEFAULT_TIMEZONE).strip()
    only_incoming = bool(spec.get("only_incoming", False))
    dialog_type = str(spec.get("dialog_type") or "").strip().lower()
    scope = str(spec.get("scope") or "").strip().lower()
    include_ignored = bool(spec.get("include_ignored", False))
    ignored_set = None
    vip_set = None
    if not spec.get("dialog_id") and (not include_ignored or scope in ("dms_and_vip", "vip_only")):
        prefs = get_digest_prefs(table, user_id)
        if not include_ignored:
            ign_list = prefs.get("ignored_dialogs") or []
            if ign_list:
                ignored_set = {str(x).strip().lower() for x in ign_list if str(x).strip()}
        if scope in ("dms_and_vip", "vip_only"):
            vip_list = prefs.get("vip_dialogs") or []
            vip_set = {str(x).strip().lower() for x in vip_list if str(x).strip()}

    log_structured("MemoryTool", action or "unknown", user_id=str(user_id), dialog_id=spec.get("dialog_id"))

    if action == "list_dialogs":
        return list_telethon_dialogs(
            table,
            user_id,
            query=str(spec.get("query") or ""),
            limit=int(spec.get("limit") or 30),
        )

    if action == "get_by_date":
        date_from = str(spec.get("date_from") or spec.get("date") or "").strip()
        date_to = str(spec.get("date_to") or date_from).strip()
        time_from = str(spec.get("time_from") or "").strip()
        time_to = str(spec.get("time_to") or "").strip()
        if not date_from:
            return {"ok": False, "error": "Укажи date_from в формате YYYY-MM-DD, YYYY-MM, YYYY или YYYY-MM-DDTHH:MM."}

        try:
            start_iso, end_iso, d_start, d_end, has_time = _normalize_datetime_window(
                date_from,
                date_to,
                time_from=time_from,
                time_to=time_to,
                tz_name=user_tz,
            )
        except ValueError as err:
            return {"ok": False, "error": str(err)}

        source = str(spec.get("source") or "telethon").strip().lower()
        dialog_id = str(spec.get("dialog_id") or "").strip()
        raw_requested = bool(spec.get("raw", False))
        focus_query = str(spec.get("focus_query") or "").strip()
        max_items = max(1, min(int(spec.get("limit") or MAX_RETRIEVAL_MESSAGES), MAX_RETRIEVAL_MESSAGES))

        # Для конкретного диалога поддерживаем произвольный диапазон (включая целые прошлые годы и точные часы)
        if source == "telethon" and dialog_id:
            pk = f"TG_INBOX#{user_id}#DIALOG#{dialog_id}"
            items = _query_dialog_time_range(
                table,
                pk,
                start_iso,
                end_iso,
                only_incoming=only_incoming,
                max_items=max_items,
            )
            lines = coalesce_messages(items, include_dialog_title=False)
            truncated = len(items) >= max_items
        else:
            days = _utc_days_between(start_iso, end_iso, max_days=31)
            # Для периодов > 3 дней по всему inbox без флага raw=true и без точного времени сначала отдаём дневные саммари
            if source == "telethon" and not dialog_id and not raw_requested and not has_time and len(days) > 3:
                summaries = get_daily_summaries(table, user_id, days)
                if summaries:
                    return {
                        "ok": True,
                        "mode": "daily_summaries",
                        "date_from": d_start,
                        "date_to": d_end,
                        "days_with_summaries": len(summaries),
                        "summaries": list(summaries.values()),
                        "hint": "Чтобы прочитать точные сообщения за конкретный день/часы, вызови get_by_date с raw=true, временем YYYY-MM-DDTHH:MM или dialog_id.",
                    }

            gsi_prefix = f"USER#{user_id}" if source == "bot" else f"TG_INBOX#{user_id}"
            # Идём newest_first=True для коротких окон (<=3 дня) или окон с точным временем, чтобы при обрезке не терять свежие сообщения!
            items = _query_messages_by_time_window(
                table,
                gsi_prefix,
                start_iso,
                end_iso,
                dialog_type=dialog_type if source == "telethon" else "",
                only_incoming=only_incoming,
                ignored_set=ignored_set if source == "telethon" else None,
                scope=scope if source == "telethon" else "",
                vip_set=vip_set if source == "telethon" else None,
                max_items=max_items,
                newest_first=(has_time or len(days) <= 3),
                max_days=31,
            )
            lines = coalesce_messages(items, include_dialog_title=(source == "telethon"))
            truncated = len(items) >= max_items

        if not lines:
            return {
                "ok": True,
                "source": source,
                "date_from": d_start,
                "date_to": d_end,
                "count": 0,
                "incoming_count": 0,
                "newest_msg_at": "",
                "messages": "",
                "note": "Сообщений за указанный период в DynamoDB не найдено.",
            }

        incoming_count = sum(
            1
            for it in items
            if not bool(it.get("is_outgoing")) and str(it.get("sender_name") or "").strip() != "Я"
        )
        newest_msg_at = max((str(it.get("created_at") or "") for it in items), default="")

        extra_meta = {
            "incoming_count": incoming_count,
            "newest_msg_at": newest_msg_at,
        }
        if truncated and items:
            extra_meta["truncated"] = True
            extra_meta["loaded_range_utc"] = f"{items[0].get('created_at', '')}..{items[-1].get('created_at', '')}"
            extra_meta["hint"] = (
                f"Достигнут лимит выборки ({max_items} сообщ.). Сузь временной промежуток (YYYY-MM-DDTHH:MM), "
                f"укажи dialog_type='dm' / only_incoming=true или конкретный dialog_id."
            )

        if len(lines) > raw_limit:
            compacted = _map_reduce_compact(
                lines,
                llm_call_fn=llm_call_fn,
                compact_model=compact_model,
                focus_query=focus_query,
            )
            return {
                "ok": True,
                "mode": "map_reduce_compacted",
                "compact_model": compact_model,
                "date_from": d_start,
                "date_to": d_end,
                "raw_messages_count": len(items),
                "coalesced_lines": len(lines),
                "content": compacted,
                **extra_meta,
            }

        joined = "\n".join(lines)[:MAX_TOOL_RETURN_CHARS]
        return {
            "ok": True,
            "mode": "raw_coalesced",
            "date_from": d_start,
            "date_to": d_end,
            "raw_messages_count": len(items),
            "content": joined,
            **extra_meta,
        }

    if action == "get_recent":
        source = str(spec.get("source") or "telethon").strip().lower()
        dialog_id = str(spec.get("dialog_id") or "").strip()
        limit = max(1, min(int(spec.get("limit") or raw_limit), MAX_RETRIEVAL_MESSAGES))
        focus_query = str(spec.get("focus_query") or "").strip()
        hours_raw = spec.get("hours")
        hours = None
        if hours_raw is not None and str(hours_raw).strip() != "":
            try:
                hours = max(0.25, min(float(hours_raw), 24.0 * 30.0))
            except (ValueError, TypeError):
                return {"ok": False, "error": f"Некорректное значение hours: {hours_raw}"}

        now_utc = datetime.now(timezone.utc)
        start_utc_iso = (now_utc - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%S.%fZ") if hours is not None else ""
        end_utc_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

        if source == "bot":
            cid = str(spec.get("conv_id") or active_conv_id or "default").strip() or "default"
            pk = f"USER#{user_id}#CHAT#{chat_id}" if cid == "default" else f"USER#{user_id}#CHAT#{chat_id}#CONV#{cid}"
            if hours is not None:
                items = _query_dialog_time_range(table, pk, start_utc_iso, end_utc_iso, max_items=limit, newest_first=True)
            else:
                items = _query_recent_from_pk(table, pk, limit)
            lines = coalesce_messages(items, include_dialog_title=False)
        elif dialog_id:
            pk = f"TG_INBOX#{user_id}#DIALOG#{dialog_id}"
            if hours is not None:
                items = _query_dialog_time_range(
                    table,
                    pk,
                    start_utc_iso,
                    end_utc_iso,
                    only_incoming=only_incoming,
                    max_items=limit,
                    newest_first=True,
                )
            else:
                items = _query_recent_from_pk(table, pk, limit, only_incoming=only_incoming)
            lines = coalesce_messages(items, include_dialog_title=False)
        else:
            # Без dialog_id берём самые СВЕЖИЕ сообщения (newest_first=True!) за последние `hours` часов (или 3 дня)
            win_start = start_utc_iso or (now_utc - timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            items = _query_messages_by_time_window(
                table,
                f"TG_INBOX#{user_id}",
                win_start,
                end_utc_iso,
                dialog_type=dialog_type,
                only_incoming=only_incoming,
                ignored_set=ignored_set,
                max_items=limit,
                newest_first=True,
                max_days=31,
            )
            lines = coalesce_messages(items, include_dialog_title=True)

        if not lines:
            return {"ok": True, "count": 0, "content": "", "note": "Свежих сообщений не найдено."}

        range_meta = {}
        if items:
            range_meta["loaded_range_utc"] = f"{items[0].get('created_at', '')}..{items[-1].get('created_at', '')}"

        if len(lines) > raw_limit:
            compacted = _map_reduce_compact(
                lines,
                llm_call_fn=llm_call_fn,
                compact_model=compact_model,
                focus_query=focus_query,
            )
            return {
                "ok": True,
                "mode": "map_reduce_compacted",
                "compact_model": compact_model,
                "raw_messages_count": len(items),
                "coalesced_lines": len(lines),
                "content": compacted,
                **range_meta,
            }

        return {
            "ok": True,
            "mode": "raw_coalesced",
            "raw_messages_count": len(items),
            "content": "\n".join(lines)[:MAX_TOOL_RETURN_CHARS],
            **range_meta,
        }

    if action in ("search", "bot_history_query"):
        query_text = str(spec.get("query") or "").strip().lower()
        source = "bot" if action == "bot_history_query" else str(spec.get("source") or "telethon").strip().lower()
        dialog_id = str(spec.get("dialog_id") or "").strip()
        date_from = str(spec.get("date_from") or "").strip()
        date_to = str(spec.get("date_to") or "").strip()
        time_from = str(spec.get("time_from") or "").strip()
        time_to = str(spec.get("time_to") or "").strip()
        max_hits = max(1, min(int(spec.get("limit") or 30), 100))

        # Поиск по конкретному диалогу Telethon охватывает ВСЮ многолетнюю историю (или любой указанный диапазон дат/времени)!
        if source == "telethon" and dialog_id:
            start_iso, end_iso, d_start, d_end = "", "", "", ""
            if date_from:
                try:
                    start_iso, end_iso, d_start, d_end, _ = _normalize_datetime_window(
                        date_from,
                        date_to or date_from,
                        time_from=time_from,
                        time_to=time_to,
                        tz_name=user_tz,
                    )
                except ValueError as err:
                    return {"ok": False, "error": str(err)}
            pk = f"TG_INBOX#{user_id}#DIALOG#{dialog_id}"
            selected, hits, scanned_cnt, oldest_scanned, truncated = _search_dialog_partition(
                table,
                pk,
                query_text=query_text,
                start_utc_iso=start_iso,
                end_utc_iso=end_iso,
                only_incoming=only_incoming,
                max_hits=max_hits,
            )
            lines = coalesce_messages(selected, include_dialog_title=False)
            out = {
                "ok": True,
                "source": source,
                "dialog_id": dialog_id,
                "query": query_text,
                "date_from": d_start or "all",
                "date_to": d_end or "all",
                "hits": hits,
                "scanned_messages": scanned_cnt,
                "oldest_scanned_at": oldest_scanned,
                "content": "\n".join(lines)[:MAX_TOOL_RETURN_CHARS],
            }
            if truncated:
                out["truncated"] = True
                out["hint"] = (
                    f"Просканировано {scanned_cnt} сообщений до {oldest_scanned[:10]}. "
                    f"Чтобы искать глубже в прошлом, укажи date_to='{oldest_scanned[:10]}' и более ранний date_from."
                )
            return out

        if date_from:
            try:
                start_iso, end_iso, d_start, d_end, _ = _normalize_datetime_window(
                    date_from,
                    date_to or date_from,
                    time_from=time_from,
                    time_to=time_to,
                    tz_name=user_tz,
                )
            except ValueError as err:
                return {"ok": False, "error": str(err)}
        else:
            today = datetime.now(timezone.utc).date()
            d_start = (today - timedelta(days=13)).strftime("%Y-%m-%d")
            d_end = today.strftime("%Y-%m-%d")
            start_iso = f"{d_start}T00:00:00.000000Z"
            end_iso = f"{d_end}T23:59:59.999999Z"

        gsi_prefix = f"USER#{user_id}" if source == "bot" else f"TG_INBOX#{user_id}"
        items = _query_messages_by_time_window(
            table,
            gsi_prefix,
            start_iso,
            end_iso,
            dialog_type=dialog_type if source == "telethon" else "",
            only_incoming=only_incoming,
            ignored_set=ignored_set if source == "telethon" else None,
            max_items=MAX_RETRIEVAL_MESSAGES,
            newest_first=True,
            max_days=31,
        )

        if not query_text:
            lines = coalesce_messages(items[-raw_limit:], include_dialog_title=(source == "telethon" and not dialog_id))
            return {"ok": True, "count": len(lines), "content": "\n".join(lines)[:MAX_TOOL_RETURN_CHARS]}

        # Ищем совпадения и захватываем ±2 соседних сообщения контекста
        matched_indices = set()
        hits = 0
        for idx, it in enumerate(items):
            hay = f"{it.get('sender_name', '')} {it.get('dialog_title', '')} {it.get('text', '')}".lower()
            if query_text in hay:
                hits += 1
                for n_idx in range(max(0, idx - 2), min(len(items), idx + 3)):
                    matched_indices.add(n_idx)
                if hits >= max_hits:
                    break

        selected = [items[i] for i in sorted(matched_indices)]
        lines = coalesce_messages(selected, include_dialog_title=(source == "telethon" and not dialog_id))
        out = {
            "ok": True,
            "source": source,
            "query": query_text,
            "date_from": d_start,
            "date_to": d_end,
            "hits": hits,
            "content": "\n".join(lines)[:MAX_TOOL_RETURN_CHARS],
        }
        if source == "telethon" and not dialog_id:
            out["hint"] = (
                "Поиск без dialog_id ограничен диапазоном дат. "
                "Для поиска по многолетнему архиву сначала проверь search_summaries / get_dialog_index, а потом открой нужный чанк через get_chunk."
            )
        return out

    if action == "get_dialog_index":
        dialog_id = str(spec.get("dialog_id") or "").strip()
        if not dialog_id:
            return {"ok": False, "error": "Укажи dialog_id (найди через list_dialogs) для чтения индекса саммари."}
        date_from = str(spec.get("date_from") or spec.get("year") or "").strip()
        date_to = str(spec.get("date_to") or date_from).strip()
        query_text = str(spec.get("query") or "").strip().lower()
        level = str(spec.get("level") or "auto").strip().lower()
        cap = max(1, min(int(spec.get("limit") or 30), 100))

        pk = f"TG_INBOX#{user_id}#DIALOG#{dialog_id}"
        d_start_bound = ""
        d_end_bound = ""
        if date_from:
            try:
                d_start_bound, d_end_bound = _normalize_date_bounds(date_from, date_to)
            except ValueError as err:
                return {"ok": False, "error": str(err)}

        def _query_prefix(prefix):
            out_items = []
            kw = {"KeyConditionExpression": Key("pk").eq(pk) & Key("sk").begins_with(prefix), "ScanIndexForward": True}
            while True:
                resp = table.query(**kw)
                for it in resp.get("Items", []):
                    out_items.append(_to_plain(it))
                lk = resp.get("LastEvaluatedKey")
                if not lk:
                    break
                kw["ExclusiveStartKey"] = lk
            return out_items

        def _score_summary_item(it, q_str):
            if not q_str:
                return 1
            hay = (
                f"{it.get('summary') or ''} "
                f"{' '.join(str(t) for t in (it.get('tags') or []))} "
                f"{it.get('dialog_title') or ''}"
            ).lower()
            score = 0
            if q_str in hay:
                score += 10
            words = [w for w in re.split(r"[^\w]+", q_str) if len(w) >= 2]
            for w in words:
                stem = w[: max(4, len(w) - 2)] if len(w) >= 5 else w
                if w in hay:
                    score += 3
                elif stem in hay:
                    score += 1
            return score

        # Если запрошен уровень months или auto без узкой даты и без query — проверяем сначала MONTH#
        months = _query_prefix("MONTH#") if (level in ("auto", "months") and not query_text) else []
        if d_start_bound and months:
            ym_lo, ym_hi = d_start_bound[:7], d_end_bound[:7]
            months = [m for m in months if ym_lo <= str(m.get("month") or "") <= ym_hi]

        if level == "months" or (level == "auto" and not query_text and not d_start_bound and len(months) > 3):
            if months:
                entries = [
                    {
                        "month": m.get("month"),
                        "chunks": int(m.get("chunk_count") or 0),
                        "msgs": int(m.get("msg_count") or 0),
                        "summary": str(m.get("summary") or "")[:360],
                        "tags": (m.get("tags") or [])[:8],
                    }
                    for m in months[-cap:]
                ]
                return {
                    "ok": True,
                    "level": "months",
                    "dialog_id": dialog_id,
                    "months_total": len(months),
                    "months": entries,
                    "hint": (
                        "Выбери нужный месяц и вызови get_dialog_index с date_from='YYYY-MM' (или query='...'), "
                        "чтобы увидеть конкретные chunk_id, а затем читай оригиналы ТОЛЬКО нужного чанка через get_chunk."
                    ),
                }

        chunks = _query_prefix("CHUNK#")
        if not chunks:
            return {
                "ok": True,
                "level": "chunks",
                "dialog_id": dialog_id,
                "chunks_total": 0,
                "chunks": [],
                "note": "Для этого диалога индекс чанков ещё не построен (мелкий чат < 40 сообщ. или индексация не запускалась). Используй get_recent или search.",
            }

        if d_start_bound:
            chunks = [
                c
                for c in chunks
                if str(c.get("to_ts") or "")[:10] >= d_start_bound and str(c.get("from_ts") or "")[:10] <= d_end_bound
            ]

        if query_text:
            scored = []
            for c in chunks:
                sc = _score_summary_item(c, query_text)
                if sc > 0:
                    scored.append((sc, c))
            scored.sort(key=lambda pair: (-pair[0], str(pair[1].get("from_ts") or "")))
            selected = [c for _, c in scored[:cap]]
        else:
            selected = chunks[-cap:]

        entries = [
            {
                "chunk_id": c.get("chunk_id") or str(c.get("sk") or "").replace("CHUNK#", "", 1),
                "from_ts": str(c.get("from_ts") or "")[:19],
                "to_ts": str(c.get("to_ts") or "")[:19],
                "msgs": int(c.get("msg_count") or 0),
                "summary": str(c.get("summary") or "")[:650],
                "tags": (c.get("tags") or [])[:10],
            }
            for c in selected
        ]
        return {
            "ok": True,
            "level": "chunks",
            "dialog_id": dialog_id,
            "chunks_total": len(chunks),
            "returned": len(entries),
            "chunks": entries,
            "hint": "Чтобы прочитать точные оригинальные сообщения ТОЛЬКО нужного эпизода, вызови get_chunk с dialog_id и chunk_id.",
        }

    if action == "get_chunk":
        dialog_id = str(spec.get("dialog_id") or "").strip()
        chunk_id_raw = str(spec.get("chunk_id") or "").strip()
        if not dialog_id or not chunk_id_raw:
            return {"ok": False, "error": "Для get_chunk укажи dialog_id и chunk_id (из get_dialog_index или search_summaries)."}
        chunk_sk = chunk_id_raw if chunk_id_raw.startswith("CHUNK#") else f"CHUNK#{chunk_id_raw}"
        pk = f"TG_INBOX#{user_id}#DIALOG#{dialog_id}"
        resp = table.get_item(Key={"pk": pk, "sk": chunk_sk})
        ch = _to_plain(resp.get("Item") or {})
        if not ch:
            return {"ok": False, "error": f"Чанк '{chunk_id_raw}' в диалоге {dialog_id} не найден."}

        from_ts = str(ch.get("from_ts") or "")
        to_ts = str(ch.get("to_ts") or "")
        if not from_ts or not to_ts:
            return {"ok": False, "error": "У чанка отсутствуют границы from_ts/to_ts."}

        items = _query_dialog_time_range(
            table,
            pk,
            from_ts,
            to_ts,
            only_incoming=only_incoming,
            max_items=min(int(spec.get("limit") or 450), 500),
        )
        q_filter = str(spec.get("query") or "").strip().lower()
        if q_filter and items:
            matched_idx = set()
            for idx, it in enumerate(items):
                hay = f"{it.get('sender_name', '')} {it.get('text', '')}".lower()
                if q_filter in hay:
                    for n_i in range(max(0, idx - 3), min(len(items), idx + 4)):
                        matched_idx.add(n_i)
            if matched_idx:
                items = [items[i] for i in sorted(matched_idx)]

        lines = coalesce_messages(items, include_dialog_title=False)
        content = "\n".join(lines)[:MAX_TOOL_RETURN_CHARS]
        return {
            "ok": True,
            "mode": "chunk_originals",
            "dialog_id": dialog_id,
            "dialog_title": ch.get("dialog_title") or "",
            "chunk_id": ch.get("chunk_id") or chunk_sk.replace("CHUNK#", "", 1),
            "from_ts": from_ts[:19],
            "to_ts": to_ts[:19],
            "chunk_summary": ch.get("summary") or "",
            "tags": ch.get("tags") or [],
            "raw_messages_count": len(items),
            "content": content,
        }

    if action == "search_summaries":
        query_text = str(spec.get("query") or "").strip().lower()
        dialog_id = str(spec.get("dialog_id") or "").strip()
        date_from = str(spec.get("date_from") or "").strip()
        date_to = str(spec.get("date_to") or date_from).strip()
        cap = max(1, min(int(spec.get("limit") or 15), 40))

        if dialog_id:
            return execute_memory_tool(
                table,
                user_id,
                chat_id,
                {
                    "action": "get_dialog_index",
                    "dialog_id": dialog_id,
                    "query": query_text,
                    "date_from": date_from,
                    "date_to": date_to,
                    "level": "chunks",
                    "limit": cap,
                },
                llm_call_fn=llm_call_fn,
                active_conv_id=active_conv_id,
            )

        d_start_bound = ""
        d_end_bound = ""
        if date_from:
            try:
                d_start_bound, d_end_bound = _normalize_date_bounds(date_from, date_to)
            except ValueError as err:
                return {"ok": False, "error": str(err)}

        # Берём все проиндексированные не-игнорируемые диалоги из CURSOR#*
        cursors = []
        c_kw = {"KeyConditionExpression": Key("pk").eq(f"TG_INBOX#{user_id}") & Key("sk").begins_with("CURSOR#")}
        while True:
            resp = table.query(**c_kw)
            for it in resp.get("Items", []):
                plain = _to_plain(it)
                if int(plain.get("indexed_chunks") or 0) <= 0:
                    continue
                did_s = str(plain.get("dialog_id") or "")
                title_s = str(plain.get("dialog_title") or "")
                if ignored_set and (did_s.lower() in ignored_set or title_s.lower() in ignored_set):
                    continue
                cursors.append(plain)
            lk = resp.get("LastEvaluatedKey")
            if not lk:
                break
            c_kw["ExclusiveStartKey"] = lk

        if not cursors:
            return {
                "ok": True,
                "hits": 0,
                "results": [],
                "note": "Индекс чанков ещё не построен. Используй list_dialogs + search или дождись завершения индексации.",
            }

        words = [w for w in re.split(r"[^\w]+", query_text) if len(w) >= 2] if query_text else []
        scored = []
        for cur in cursors:
            did_s = str(cur.get("dialog_id") or "")
            pk = f"TG_INBOX#{user_id}#DIALOG#{did_s}"
            ch_kw = {"KeyConditionExpression": Key("pk").eq(pk) & Key("sk").begins_with("CHUNK#"), "ScanIndexForward": True}
            while True:
                resp = table.query(**ch_kw)
                for raw_c in resp.get("Items", []):
                    c = _to_plain(raw_c)
                    if d_start_bound:
                        if str(c.get("to_ts") or "")[:10] < d_start_bound or str(c.get("from_ts") or "")[:10] > d_end_bound:
                            continue
                    if not query_text:
                        sc = 1
                    else:
                        hay = (
                            f"{c.get('dialog_title') or ''} {c.get('summary') or ''} "
                            f"{' '.join(str(t) for t in (c.get('tags') or []))}"
                        ).lower()
                        sc = 10 if query_text in hay else 0
                        for w in words:
                            stem = w[: max(4, len(w) - 2)] if len(w) >= 5 else w
                            if w in hay:
                                sc += 3
                            elif stem in hay:
                                sc += 1
                    if sc > 0:
                        scored.append((sc, str(c.get("to_ts") or ""), c))
                lk = resp.get("LastEvaluatedKey")
                if not lk:
                    break
                ch_kw["ExclusiveStartKey"] = lk

        scored.sort(key=lambda t: (-t[0], t[1]), reverse=False)
        # Выше score — раньше; при равном score — более свежие раньше
        scored.sort(key=lambda t: (t[0], t[1]), reverse=True)
        top = scored[:cap]
        results = [
            {
                "dialog_id": c.get("dialog_id"),
                "dialog_title": c.get("dialog_title") or "",
                "chunk_id": c.get("chunk_id") or str(c.get("sk") or "").replace("CHUNK#", "", 1),
                "from_ts": str(c.get("from_ts") or "")[:19],
                "to_ts": str(c.get("to_ts") or "")[:19],
                "msgs": int(c.get("msg_count") or 0),
                "summary": str(c.get("summary") or "")[:550],
                "tags": (c.get("tags") or [])[:8],
            }
            for _, _, c in top
        ]
        return {
            "ok": True,
            "query": query_text,
            "indexed_dialogs_scanned": len(cursors),
            "hits": len(scored),
            "returned": len(results),
            "results": results,
            "hint": "Выбери самый релевантный чанк и работай ТОЛЬКО с ним через get_chunk(dialog_id, chunk_id).",
        }

    return {
        "ok": False,
        "error": (
            f"Неизвестный action '{action}'. Доступны: "
            "list_dialogs, search_summaries, get_dialog_index, get_chunk, get_by_date, get_recent, search, bot_history_query."
        ),
    }

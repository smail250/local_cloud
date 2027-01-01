"""
Универсальный клиент Google APIs на стандартной библиотеке Python (`urllib`, без тяжёлых SDK).

Multi-tenant архитектура секретов в SSM Parameter Store:
  - /local-cloud-bot/google/oauth-client    -> JSON {"client_id": "...", "client_secret": "..."}
  - /local-cloud-bot/google/user-<user_id>  -> JSON {"refresh_token": "...", "scopes": [...], "email": "..."}

Два уровня инструментов для агента:
  1) Высокоуровневые обёртки:
       gmail_list, gmail_get, gmail_draft, gmail_send,
       gcal_list_calendars, gcal_list_events, gcal_create_event, gcal_delete_event,
       gdrive_search, gdrive_get_text,
       gdocs_get, gdocs_append,
       gsheets_read, gsheets_write, gsheets_append,
       gtasks_list_lists, gtasks_list, gtasks_create, gtasks_complete
  2) Универсальный шлюз `api_request` — доступ к ЛЮБОМУ Google REST API строго из allowlist `https://*.googleapis.com/*`.
"""
import base64
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from email.mime.text import MIMEText

from bot_lib.config_store import log_structured

GOOGLE_OAUTH_CLIENT_PARAM = os.environ.get("GOOGLE_OAUTH_CLIENT_PARAM", "/local-cloud-bot/google/oauth-client")
GOOGLE_USER_TOKEN_PREFIX = os.environ.get("GOOGLE_USER_TOKEN_PREFIX", "/local-cloud-bot/google/user-")
MAX_GOOGLE_RESPONSE_CHARS = 8000
MAX_GOOGLE_JSON_BYTES = 512 * 1024

# In-memory кэш access_token строго по ключу user_id -> (access_token, expires_at_ts)
_access_token_cache = {}


def _is_google_api_url(url):
    parsed = urllib.parse.urlparse(str(url or "").strip())
    if parsed.scheme != "https" or not parsed.hostname:
        return False, "Для google_api_request разрешены только HTTPS URL на *.googleapis.com."
    host = parsed.hostname.lower()
    if host == "googleapis.com" or host.endswith(".googleapis.com"):
        return True, ""
    return False, f"Хост '{host}' не входит в allowlist *.googleapis.com."


def _read_json_secret(get_secret_fn, param_name):
    raw = get_secret_fn(param_name)
    if not raw or str(raw).startswith("CHANGE_ME"):
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None


def get_google_status(user_id, get_secret_fn):
    """Проверяет, подключены ли Google OAuth-секреты для данного user_id."""
    client_cfg = None
    user_cfg = None
    try:
        client_cfg = _read_json_secret(get_secret_fn, GOOGLE_OAUTH_CLIENT_PARAM)
    except Exception:
        pass
    try:
        user_cfg = _read_json_secret(get_secret_fn, f"{GOOGLE_USER_TOKEN_PREFIX}{user_id}")
    except Exception:
        pass

    has_client = bool(client_cfg and client_cfg.get("client_id") and client_cfg.get("client_secret"))
    has_token = bool(user_cfg and user_cfg.get("refresh_token"))
    return {
        "ok": True,
        "connected": has_client and has_token,
        "oauth_client_configured": has_client,
        "user_token_configured": has_token,
        "email": (user_cfg or {}).get("email") or "",
        "scopes": (user_cfg or {}).get("scopes") or [],
        "client_ssm_param": GOOGLE_OAUTH_CLIENT_PARAM,
        "user_ssm_param": f"{GOOGLE_USER_TOKEN_PREFIX}{user_id}",
    }


def get_access_token(user_id, get_secret_fn):
    """Получает/обновляет OAuth2 access_token для конкретного user_id через refresh_token."""
    uid = str(user_id)
    cached = _access_token_cache.get(uid)
    if cached and cached[1] > time.time() + 60:
        return cached[0]

    client_cfg = _read_json_secret(get_secret_fn, GOOGLE_OAUTH_CLIENT_PARAM)
    if not client_cfg or not client_cfg.get("client_id") or not client_cfg.get("client_secret"):
        raise RuntimeError(
            f"Google OAuth client не настроен в SSM ({GOOGLE_OAUTH_CLIENT_PARAM}). "
            "Запусти scripts/google_oauth_init.py."
        )

    user_param = f"{GOOGLE_USER_TOKEN_PREFIX}{uid}"
    user_cfg = _read_json_secret(get_secret_fn, user_param)
    if not user_cfg or not user_cfg.get("refresh_token"):
        raise RuntimeError(
            f"Google аккаунт для USER#{uid} ещё не подключён в SSM ({user_param}). "
            "Запусти scripts/google_oauth_init.py --user-id " + uid
        )

    form = urllib.parse.urlencode(
        {
            "client_id": client_cfg["client_id"],
            "client_secret": client_cfg["client_secret"],
            "refresh_token": user_cfg["refresh_token"],
            "grant_type": "refresh_token",
        }
    ).encode("utf-8")

    req = urllib.request.Request(
        url="https://oauth2.googleapis.com/token",
        data=form,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        err_body = err.read().decode("utf-8", errors="replace")[:400]
        raise RuntimeError(f"Ошибка обновления Google OAuth token (HTTP {err.code}): {err_body}") from err

    token = data.get("access_token")
    if not token:
        raise RuntimeError(f"Google OAuth не вернул access_token: {data}")
    expires_in = int(data.get("expires_in") or 3500)
    _access_token_cache[uid] = (token, time.time() + expires_in)
    log_structured("GoogleOAuth", "token_refreshed", user_id=uid, expires_in=expires_in)
    return token


def google_http_request(user_id, get_secret_fn, method, url, params=None, body=None, headers=None, expect_json=True):
    """Выполняет авторизованный HTTPS-запрос строго к *.googleapis.com."""
    ok, reason = _is_google_api_url(url)
    if not ok:
        return {"ok": False, "error": reason}

    token = get_access_token(user_id, get_secret_fn)
    full_url = url
    if isinstance(params, dict) and params:
        clean_params = {k: v for k, v in params.items() if v is not None}
        if clean_params:
            sep = "&" if "?" in full_url else "?"
            full_url = f"{full_url}{sep}{urllib.parse.urlencode(clean_params, doseq=True)}"

    req_headers = {
        "Authorization": f"Bearer {token}",
        "User-Agent": "LocalCloudBot/2.0",
    }
    if isinstance(headers, dict):
        for k, v in headers.items():
            if k.lower() != "authorization":
                req_headers[str(k)] = str(v)

    data = None
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            req_headers.setdefault("Content-Type", "application/json")
        elif isinstance(body, bytes):
            data = body
        else:
            data = str(body).encode("utf-8")

    req = urllib.request.Request(url=full_url, data=data, headers=req_headers, method=str(method or "GET").upper())
    try:
        from bot_lib.safeguards import safe_urlopen

        with safe_urlopen(req, timeout=20, allowed_host_suffix="googleapis.com", allow_redirects=False) as resp:
            read_limit = MAX_GOOGLE_JSON_BYTES if expect_json else (MAX_GOOGLE_RESPONSE_CHARS * 4)
            raw = resp.read(read_limit).decode("utf-8", errors="replace")
            if expect_json and raw.strip():
                try:
                    parsed = json.loads(raw)
                    return {"ok": True, "status": resp.status, "data": parsed}
                except json.JSONDecodeError:
                    pass
            truncated = len(raw) > MAX_GOOGLE_RESPONSE_CHARS
            return {
                "ok": True,
                "status": resp.status,
                "truncated": truncated,
                "text": raw[:MAX_GOOGLE_RESPONSE_CHARS],
            }
    except urllib.error.HTTPError as err:
        err_text = err.read(2000).decode("utf-8", errors="replace")
        log_structured("GoogleAPI", "http_error", user_id=str(user_id), method=method, status=err.code)
        return {"ok": False, "status": err.code, "error": err_text}
    except Exception as err:
        return {"ok": False, "error": str(err)}


def _build_raw_rfc2822(to_addr, subject, body_text, in_reply_to=None):
    msg = MIMEText(body_text, "plain", "utf-8")
    msg["To"] = to_addr
    msg["Subject"] = subject
    if in_reply_to:
        msg["In-Reply-To"] = in_reply_to
        msg["References"] = in_reply_to
    return base64.urlsafe_b64encode(msg.as_bytes()).decode("ascii")


def _extract_gmail_plain_body(payload):
    if not isinstance(payload, dict):
        return ""
    mime = payload.get("mimeType", "")
    body_data = (payload.get("body") or {}).get("data")
    if mime == "text/plain" and body_data:
        try:
            padded = body_data + "=" * (-len(body_data) % 4)
            return base64.urlsafe_b64decode(padded).decode("utf-8", errors="replace")
        except Exception:
            return ""
    for part in payload.get("parts") or []:
        text = _extract_gmail_plain_body(part)
        if text:
            return text
    if body_data:
        try:
            padded = body_data + "=" * (-len(body_data) % 4)
            return base64.urlsafe_b64decode(padded).decode("utf-8", errors="replace")
        except Exception:
            return ""
    return ""


def _extract_gdocs_text(doc_json):
    parts = []
    for elem in ((doc_json.get("body") or {}).get("content") or []):
        para = elem.get("paragraph")
        if para:
            for pe in para.get("elements") or []:
                tr = pe.get("textRun")
                if tr and tr.get("content"):
                    parts.append(tr["content"])
    return "".join(parts)


def is_sensitive_google_action(action, spec):
    """Определяет внешние/деструктивные действия Google (требуют подтверждения только при YOLO=OFF)."""
    if action in ("gmail_send", "gcal_delete_event"):
        return True
    if action == "api_request":
        method = str((spec or {}).get("method") or "GET").upper()
        url = str((spec or {}).get("url") or "").lower()
        if method == "DELETE" or "/messages/send" in url:
            return True
    return False


def execute_google_tool(user_id, spec, get_secret_fn, yolo_mode=False, approval_fn=None):
    """
    Единая точка выполнения <GOOGLE_TOOL> / google_tool (Lambda + ECS).
    При yolo_mode=True выполняет все разрешённые действия без блокирующих подтверждений.
    """
    if not isinstance(spec, dict):
        return {"ok": False, "error": "Параметры google_tool должны быть JSON-объектом."}

    action = str(spec.get("action") or "").strip().lower()
    log_structured("GoogleTool", action or "unknown", user_id=str(user_id), yolo=bool(yolo_mode))

    if action == "status":
        return get_google_status(user_id, get_secret_fn)

    # Проверка подтверждения при YOLO=OFF для внешних отправок / удалений
    if not yolo_mode and is_sensitive_google_action(action, spec):
        if approval_fn is None:
            return {
                "ok": False,
                "needs_approval": True,
                "action_type": "google_tool",
                "action_spec": spec,
                "summary": f"Google API ({action}): {json.dumps(spec, ensure_ascii=False)[:350]}",
            }
        approved, msg = approval_fn(f"Google API ({action}):\n{json.dumps(spec, ensure_ascii=False)[:500]}")
        if not approved:
            return {"ok": False, "denied": True, "error": msg}

    try:
        # ---- GMAIL ----
        if action == "gmail_list":
            res = google_http_request(
                user_id,
                get_secret_fn,
                "GET",
                "https://gmail.googleapis.com/gmail/v1/users/me/messages",
                params={"q": spec.get("q") or "", "maxResults": min(int(spec.get("max_results") or 10), 30)},
            )
            if not res.get("ok"):
                return res
            msgs = (res.get("data") or {}).get("messages") or []
            detailed = []
            for m in msgs[: min(int(spec.get("max_results") or 10), 15)]:
                mid = m.get("id")
                mr = google_http_request(
                    user_id,
                    get_secret_fn,
                    "GET",
                    f"https://gmail.googleapis.com/gmail/v1/users/me/messages/{mid}",
                    params={"format": "metadata", "metadataHeaders": ["From", "To", "Subject", "Date"]},
                )
                if mr.get("ok"):
                    md = mr.get("data") or {}
                    hdrs = {h["name"].lower(): h["value"] for h in ((md.get("payload") or {}).get("headers") or [])}
                    detailed.append(
                        {
                            "id": mid,
                            "thread_id": md.get("threadId"),
                            "from": hdrs.get("from", ""),
                            "subject": hdrs.get("subject", ""),
                            "date": hdrs.get("date", ""),
                            "snippet": md.get("snippet", "")[:240],
                        }
                    )
            return {"ok": True, "count": len(detailed), "messages": detailed}

        if action == "gmail_get":
            mid = str(spec.get("message_id") or "").strip()
            if not mid:
                return {"ok": False, "error": "Укажи message_id."}
            res = google_http_request(
                user_id,
                get_secret_fn,
                "GET",
                f"https://gmail.googleapis.com/gmail/v1/users/me/messages/{urllib.parse.quote(mid)}",
                params={"format": "full"},
            )
            if not res.get("ok"):
                return res
            data = res.get("data") or {}
            hdrs = {h["name"].lower(): h["value"] for h in ((data.get("payload") or {}).get("headers") or [])}
            body_text = _extract_gmail_plain_body(data.get("payload")) or data.get("snippet", "")
            return {
                "ok": True,
                "id": data.get("id"),
                "thread_id": data.get("threadId"),
                "from": hdrs.get("from", ""),
                "to": hdrs.get("to", ""),
                "subject": hdrs.get("subject", ""),
                "date": hdrs.get("date", ""),
                "body": body_text[:6000],
            }

        if action == "gmail_draft":
            raw_b64 = _build_raw_rfc2822(
                str(spec.get("to") or ""),
                str(spec.get("subject") or ""),
                str(spec.get("body") or ""),
            )
            payload = {"message": {"raw": raw_b64}}
            if spec.get("thread_id"):
                payload["message"]["threadId"] = str(spec["thread_id"])
            return google_http_request(
                user_id,
                get_secret_fn,
                "POST",
                "https://gmail.googleapis.com/gmail/v1/users/me/drafts",
                body=payload,
            )

        if action == "gmail_send":
            to_addr = str(spec.get("to") or "").strip()
            if not to_addr:
                return {"ok": False, "error": "Укажи получателя 'to'."}
            raw_b64 = _build_raw_rfc2822(
                to_addr,
                str(spec.get("subject") or ""),
                str(spec.get("body") or ""),
            )
            payload = {"raw": raw_b64}
            if spec.get("thread_id"):
                payload["threadId"] = str(spec["thread_id"])
            return google_http_request(
                user_id,
                get_secret_fn,
                "POST",
                "https://gmail.googleapis.com/gmail/v1/users/me/messages/send",
                body=payload,
            )

        # ---- GOOGLE CALENDAR ----
        if action == "gcal_list_calendars":
            params = {
                "maxResults": min(max(int(spec.get("max_results") or 100), 1), 250),
                "pageToken": spec.get("page_token") or spec.get("pageToken"),
            }
            res = google_http_request(
                user_id,
                get_secret_fn,
                "GET",
                "https://www.googleapis.com/calendar/v3/users/me/calendarList",
                params=params,
            )
            if not res.get("ok"):
                return res
            data = res.get("data") or {}
            cals = []
            for cal in data.get("items") or []:
                cals.append(
                    {
                        "id": cal.get("id", ""),
                        "summary": cal.get("summary", ""),
                        "primary": bool(cal.get("primary")),
                        "access_role": cal.get("accessRole", ""),
                        "time_zone": cal.get("timeZone", ""),
                        "selected": bool(cal.get("selected")),
                    }
                )
            next_token = data.get("nextPageToken") or ""
            return {
                "ok": True,
                "count": len(cals),
                "has_more": bool(next_token),
                "next_page_token": next_token,
                "calendars": cals,
            }

        if action == "gcal_list_events":
            raw_cal_id = str(spec.get("calendar_id") or "primary")
            cal_id = urllib.parse.quote(raw_cal_id, safe="")
            max_res = min(max(int(spec.get("max_results") or spec.get("maxResults") or 50), 1), 250)
            params = {
                "singleEvents": "true",
                "orderBy": "startTime",
                "maxResults": max_res,
                "timeMin": spec.get("time_min") or spec.get("timeMin"),
                "timeMax": spec.get("time_max") or spec.get("timeMax"),
                "q": spec.get("q"),
                "pageToken": spec.get("page_token") or spec.get("pageToken"),
            }
            res = google_http_request(
                user_id,
                get_secret_fn,
                "GET",
                f"https://www.googleapis.com/calendar/v3/calendars/{cal_id}/events",
                params=params,
            )
            if not res.get("ok"):
                return res
            data = res.get("data") or {}
            raw_items = data.get("items") or []
            compact_opt = spec.get("compact")
            use_compact = bool(compact_opt) if compact_opt is not None else (len(raw_items) > 40)
            items = []
            for ev in raw_items:
                entry = {
                    "summary": ev.get("summary", ""),
                    "start": (ev.get("start") or {}).get("dateTime") or (ev.get("start") or {}).get("date"),
                    "end": (ev.get("end") or {}).get("dateTime") or (ev.get("end") or {}).get("date"),
                }
                if not use_compact:
                    entry["id"] = ev.get("id")
                    if ev.get("location"):
                        entry["location"] = ev.get("location", "")
                    if ev.get("description"):
                        entry["description"] = (ev.get("description") or "")[:300]
                elif ev.get("location"):
                    entry["location"] = ev.get("location", "")
                items.append(entry)
            next_token = data.get("nextPageToken") or ""
            return {
                "ok": True,
                "calendar_id": raw_cal_id,
                "count": len(items),
                "compact": use_compact,
                "has_more": bool(next_token),
                "next_page_token": next_token,
                "events": items,
            }

        if action == "gcal_create_event":
            cal_id = urllib.parse.quote(str(spec.get("calendar_id") or "primary"), safe="")
            tz = str(spec.get("timezone") or "Europe/Kyiv")
            start_val = str(spec.get("start") or "")
            end_val = str(spec.get("end") or "")
            if not start_val or not end_val:
                return {"ok": False, "error": "Укажи start и end (ISO-8601, напр. 2026-12-31T14:00:00+02:00)."}
            body = {
                "summary": str(spec.get("summary") or "Событие"),
                "description": str(spec.get("description") or ""),
                "start": {"dateTime": start_val, "timeZone": tz} if "T" in start_val else {"date": start_val},
                "end": {"dateTime": end_val, "timeZone": tz} if "T" in end_val else {"date": end_val},
            }
            if spec.get("location"):
                body["location"] = str(spec["location"])
            if isinstance(spec.get("attendees"), list):
                body["attendees"] = [{"email": str(a)} for a in spec["attendees"]]
            return google_http_request(
                user_id,
                get_secret_fn,
                "POST",
                f"https://www.googleapis.com/calendar/v3/calendars/{cal_id}/events",
                body=body,
            )

        if action == "gcal_delete_event":
            cal_id = urllib.parse.quote(str(spec.get("calendar_id") or "primary"), safe="")
            ev_id = urllib.parse.quote(str(spec.get("event_id") or ""), safe="")
            if not ev_id:
                return {"ok": False, "error": "Укажи event_id."}
            return google_http_request(
                user_id,
                get_secret_fn,
                "DELETE",
                f"https://www.googleapis.com/calendar/v3/calendars/{cal_id}/events/{ev_id}",
                expect_json=False,
            )

        # ---- GOOGLE DRIVE ----
        if action == "gdrive_search":
            q = str(spec.get("q") or spec.get("query") or "trashed = false")
            if "trashed" not in q and "=" not in q and "contains" not in q:
                escaped = q.replace("'", "\\'")
                q = f"name contains '{escaped}' and trashed = false"
            return google_http_request(
                user_id,
                get_secret_fn,
                "GET",
                "https://www.googleapis.com/drive/v3/files",
                params={
                    "q": q,
                    "pageSize": min(int(spec.get("page_size") or 15), 50),
                    "fields": "files(id,name,mimeType,modifiedTime,webViewLink,size)",
                },
            )

        if action == "gdrive_get_text":
            fid = urllib.parse.quote(str(spec.get("file_id") or ""), safe="")
            if not fid:
                return {"ok": False, "error": "Укажи file_id."}
            export_mime = str(spec.get("export_mime") or "text/plain")
            # Сначала пробуем export (для Google Docs/Sheets/Slides), затем alt=media
            res = google_http_request(
                user_id,
                get_secret_fn,
                "GET",
                f"https://www.googleapis.com/drive/v3/files/{fid}/export",
                params={"mimeType": export_mime},
                expect_json=False,
            )
            if not res.get("ok") and res.get("status") in (400, 403):
                res = google_http_request(
                    user_id,
                    get_secret_fn,
                    "GET",
                    f"https://www.googleapis.com/drive/v3/files/{fid}",
                    params={"alt": "media"},
                    expect_json=False,
                )
            return res

        # ---- GOOGLE DOCS ----
        if action == "gdocs_get":
            did = urllib.parse.quote(str(spec.get("document_id") or ""), safe="")
            if not did:
                return {"ok": False, "error": "Укажи document_id."}
            res = google_http_request(user_id, get_secret_fn, "GET", f"https://docs.googleapis.com/v1/documents/{did}")
            if not res.get("ok"):
                return res
            doc = res.get("data") or {}
            return {
                "ok": True,
                "document_id": did,
                "title": doc.get("title", ""),
                "text": _extract_gdocs_text(doc)[:MAX_GOOGLE_RESPONSE_CHARS],
            }

        if action == "gdocs_append":
            did = urllib.parse.quote(str(spec.get("document_id") or ""), safe="")
            text = str(spec.get("text") or "")
            if not did or not text:
                return {"ok": False, "error": "Укажи document_id и text."}
            return google_http_request(
                user_id,
                get_secret_fn,
                "POST",
                f"https://docs.googleapis.com/v1/documents/{did}:batchUpdate",
                body={"requests": [{"insertText": {"endOfSegmentLocation": {}, "text": text}}]},
            )

        # ---- GOOGLE SHEETS ----
        if action == "gsheets_read":
            sid = urllib.parse.quote(str(spec.get("spreadsheet_id") or ""), safe="")
            rng = urllib.parse.quote(str(spec.get("range") or "A1:Z50"), safe="")
            if not sid:
                return {"ok": False, "error": "Укажи spreadsheet_id."}
            return google_http_request(
                user_id,
                get_secret_fn,
                "GET",
                f"https://sheets.googleapis.com/v4/spreadsheets/{sid}/values/{rng}",
            )

        if action in ("gsheets_write", "gsheets_append"):
            sid = urllib.parse.quote(str(spec.get("spreadsheet_id") or ""), safe="")
            rng = urllib.parse.quote(str(spec.get("range") or "A1"), safe="")
            values = spec.get("values")
            if not sid or not isinstance(values, list):
                return {"ok": False, "error": "Укажи spreadsheet_id и двумерный массив values."}
            if action == "gsheets_append":
                return google_http_request(
                    user_id,
                    get_secret_fn,
                    "POST",
                    f"https://sheets.googleapis.com/v4/spreadsheets/{sid}/values/{rng}:append",
                    params={"valueInputOption": "USER_ENTERED"},
                    body={"values": values},
                )
            return google_http_request(
                user_id,
                get_secret_fn,
                "PUT",
                f"https://sheets.googleapis.com/v4/spreadsheets/{sid}/values/{rng}",
                params={"valueInputOption": "USER_ENTERED"},
                body={"values": values},
            )

        # ---- GOOGLE TASKS ----
        if action == "gtasks_list_lists":
            params = {
                "maxResults": min(max(int(spec.get("max_results") or 100), 1), 100),
                "pageToken": spec.get("page_token") or spec.get("pageToken"),
            }
            res = google_http_request(
                user_id,
                get_secret_fn,
                "GET",
                "https://tasks.googleapis.com/tasks/v1/users/@me/lists",
                params=params,
            )
            if not res.get("ok"):
                return res
            data = res.get("data") or {}
            lists = [
                {
                    "id": item.get("id", ""),
                    "title": item.get("title", ""),
                    "updated": item.get("updated", ""),
                }
                for item in (data.get("items") or [])
            ]
            next_token = data.get("nextPageToken") or ""
            return {
                "ok": True,
                "count": len(lists),
                "has_more": bool(next_token),
                "next_page_token": next_token,
                "tasklists": lists,
            }

        if action == "gtasks_list":
            raw_tl = str(spec.get("tasklist") or "@default")
            tl = urllib.parse.quote(raw_tl, safe="")
            show_completed_raw = spec.get("show_completed")
            if show_completed_raw is None:
                show_completed_raw = spec.get("showCompleted", False)
            show_completed = bool(show_completed_raw)
            show_hidden_raw = spec.get("show_hidden")
            if show_hidden_raw is None:
                show_hidden_raw = spec.get("showHidden")
            # В Google Tasks API v1 старые/очищенные выполненные задачи возвращаются только с showHidden=true
            show_hidden = show_completed if show_hidden_raw is None else bool(show_hidden_raw)
            max_res = min(max(int(spec.get("max_results") or spec.get("maxResults") or 50), 1), 100)
            params = {
                "showCompleted": str(show_completed).lower(),
                "showHidden": str(show_hidden).lower(),
                "maxResults": max_res,
                "dueMin": spec.get("due_min") or spec.get("dueMin"),
                "dueMax": spec.get("due_max") or spec.get("dueMax"),
                "completedMin": spec.get("completed_min") or spec.get("completedMin"),
                "completedMax": spec.get("completed_max") or spec.get("completedMax"),
                "pageToken": spec.get("page_token") or spec.get("pageToken"),
            }
            res = google_http_request(
                user_id,
                get_secret_fn,
                "GET",
                f"https://tasks.googleapis.com/tasks/v1/lists/{tl}/tasks",
                params=params,
            )
            if not res.get("ok"):
                return res
            data = res.get("data") or {}
            tasks = []
            for tk in data.get("items") or []:
                entry = {
                    "id": tk.get("id", ""),
                    "title": tk.get("title", ""),
                    "status": tk.get("status", ""),
                }
                if tk.get("due"):
                    entry["due"] = tk.get("due")
                if tk.get("completed"):
                    entry["completed"] = tk.get("completed")
                if tk.get("notes"):
                    entry["notes"] = str(tk.get("notes") or "")[:300]
                tasks.append(entry)
            next_token = data.get("nextPageToken") or ""
            return {
                "ok": True,
                "tasklist": raw_tl,
                "count": len(tasks),
                "has_more": bool(next_token),
                "next_page_token": next_token,
                "tasks": tasks,
            }

        if action == "gtasks_create":
            tl = urllib.parse.quote(str(spec.get("tasklist") or "@default"), safe="")
            body = {"title": str(spec.get("title") or "Задача")}
            if spec.get("notes"):
                body["notes"] = str(spec["notes"])
            if spec.get("due"):
                body["due"] = str(spec["due"])
            return google_http_request(
                user_id,
                get_secret_fn,
                "POST",
                f"https://tasks.googleapis.com/tasks/v1/lists/{tl}/tasks",
                body=body,
            )

        if action == "gtasks_complete":
            tl = urllib.parse.quote(str(spec.get("tasklist") or "@default"), safe="")
            tid = urllib.parse.quote(str(spec.get("task_id") or ""), safe="")
            if not tid:
                return {"ok": False, "error": "Укажи task_id."}
            return google_http_request(
                user_id,
                get_secret_fn,
                "PATCH",
                f"https://tasks.googleapis.com/tasks/v1/lists/{tl}/tasks/{tid}",
                body={"status": "completed"},
            )

        # ---- UNIVERSAL GOOGLE REST GATEWAY (*.googleapis.com) ----
        if action == "api_request":
            return google_http_request(
                user_id=user_id,
                get_secret_fn=get_secret_fn,
                method=spec.get("method") or "GET",
                url=spec.get("url") or "",
                params=spec.get("params"),
                body=spec.get("body"),
                headers=spec.get("headers"),
            )

        return {
            "ok": False,
            "error": (
                f"Неизвестный action '{action}'. Доступны: status, gmail_list, gmail_get, gmail_draft, gmail_send, "
                "gcal_list_calendars, gcal_list_events, gcal_create_event, gcal_delete_event, gdrive_search, gdrive_get_text, "
                "gdocs_get, gdocs_append, gsheets_read, gsheets_write, gsheets_append, "
                "gtasks_list_lists, gtasks_list, gtasks_create, gtasks_complete, api_request."
            ),
        }
    except Exception as err:
        log_structured("GoogleTool", "error", user_id=str(user_id), tool_action=action, error=str(err))
        return {"ok": False, "error": str(err)}

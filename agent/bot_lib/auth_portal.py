"""
Мобильный HTTPS-портал авторизации (Zero-PC) прямо на API Gateway -> Lambda -> AWS SSM SecureString.

Позволяет пользователю (и друзьям в multi-user режиме) прямо с телефона по одноразовой ссылке из бота:
  1) Подключить Google APIs (OAuth 2.0 Web flow -> /oauth/google/start -> /oauth/google/callback -> SSM).
  2) Подключить личный Telegram (Telethon StringSession по номеру/коду/2FA -> /auth/telethon -> SSM).
  3) (Только для admin) 1 раз ввести общие credentials приложения (Google client_id/secret и Telegram api_id/hash).

Безопасность:
  - Все страницы и POST-запросы защищены 256-битным одноразовым токеном AUTH_TOKEN#<token> (TTL 10 мин).
  - Ни один код, пароль 2FA или refresh_token не попадает в чат Telegram и не пишется в CloudWatch Logs.
  - После успешного входа AUTH_TOKEN (и временная сессия) немедленно удаляются из DynamoDB.
  - Заголовки Cache-Control: no-store, X-Frame-Options: DENY, Referrer-Policy: no-referrer.
"""
import asyncio
import base64
import html
import json
import os
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import boto3

from bot_lib.config_store import _to_plain, log_structured

AUTH_TOKEN_TTL_SEC = 600  # 10 минут на завершение входа с телефона

GOOGLE_OAUTH_CLIENT_PARAM = os.environ.get("GOOGLE_OAUTH_CLIENT_PARAM", "/local-cloud-bot/google/oauth-client")
GOOGLE_USER_TOKEN_PREFIX = os.environ.get("GOOGLE_USER_TOKEN_PREFIX", "/local-cloud-bot/google/user-")
TELETHON_APP_CREDS_PARAM = os.environ.get("TELETHON_APP_CREDS_PARAM", "/local-cloud-bot/telethon/app-creds")
TELETHON_SESSION_PREFIX = os.environ.get("TELETHON_SESSION_PREFIX", "/local-cloud-bot/telethon/user-")

GOOGLE_SCOPE_CATALOG = [
    ("gmail", "Gmail (чтение, поиск, черновики, отправка)", ["https://www.googleapis.com/auth/gmail.modify", "https://www.googleapis.com/auth/gmail.send"], True),
    ("calendar", "Google Calendar (события и встречи)", ["https://www.googleapis.com/auth/calendar"], True),
    ("drive", "Google Drive (файлы и экспорт)", ["https://www.googleapis.com/auth/drive"], True),
    ("docs", "Google Docs (документы)", ["https://www.googleapis.com/auth/documents"], True),
    ("sheets", "Google Sheets (таблицы)", ["https://www.googleapis.com/auth/spreadsheets"], True),
    ("tasks", "Google Tasks (списки задач)", ["https://www.googleapis.com/auth/tasks"], True),
    ("contacts", "Google Contacts (чтение контактов)", ["https://www.googleapis.com/auth/contacts.readonly"], True),
    ("youtube", "YouTube (чтение подписок/плейлистов)", ["https://www.googleapis.com/auth/youtube.readonly"], False),
]


def create_auth_token(table, user_id, chat_id, purpose, role="friend"):
    """Генерирует одноразовый 256-битный токен в DynamoDB для безопасного входа с телефона."""
    token = secrets.token_urlsafe(32)
    now = int(time.time())
    table.put_item(
        Item={
            "pk": f"AUTH_TOKEN#{token}",
            "sk": "STATE",
            "token": token,
            "user_id": str(user_id),
            "chat_id": int(chat_id),
            "purpose": str(purpose),
            "role": str(role or "friend"),
            "step": "init",
            "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "expires_at": now + AUTH_TOKEN_TTL_SEC,
        }
    )
    log_structured("AuthPortal", "token_created", user_id=str(user_id), purpose=purpose)
    return token


def _load_auth_token(table, token, expected_purpose=None):
    if not token or len(token) < 20:
        return None
    resp = table.get_item(Key={"pk": f"AUTH_TOKEN#{token}", "sk": "STATE"})
    item = _to_plain(resp.get("Item") or {})
    if not item:
        return None
    if int(item.get("expires_at") or 0) < int(time.time()):
        return None
    if expected_purpose and item.get("purpose") != expected_purpose:
        return None
    return item


def _delete_auth_token(table, token):
    if not token:
        return
    try:
        table.delete_item(Key={"pk": f"AUTH_TOKEN#{token}", "sk": "STATE"})
    except Exception:
        pass


def _update_auth_token(table, token, updates):
    expr_parts = []
    names = {}
    vals = {}
    for idx, (k, v) in enumerate(updates.items(), 1):
        names[f"#f{idx}"] = k
        vals[f":v{idx}"] = v
        expr_parts.append(f"#f{idx} = :v{idx}")
    table.update_item(
        Key={"pk": f"AUTH_TOKEN#{token}", "sk": "STATE"},
        UpdateExpression="SET " + ", ".join(expr_parts),
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=vals,
    )


def _html_response(status_code, title, body_html):
    page = f"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1">
<title>{html.escape(title)} — Local Cloud Bot</title>
<style>
  :root {{ --bg:#0f172a; --card:#1e293b; --border:#334155; --text:#f8fafc; --muted:#94a3b8; --accent:#3b82f6; --ok:#10b981; --err:#ef4444; }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; padding:20px 14px 40px; font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif; background:var(--bg); color:var(--text); min-height:100vh; display:flex; align-items:flex-start; justify-content:center; }}
  .card {{ width:100%; max-width:460px; background:var(--card); border:1px solid var(--border); border-radius:16px; padding:22px; box-shadow:0 16px 40px rgba(0,0,0,.35); }}
  h1 {{ margin:0 0 8px; font-size:20px; line-height:1.3; }}
  p {{ margin:0 0 14px; font-size:14px; color:var(--muted); line-height:1.5; }}
  label {{ display:block; font-size:13px; font-weight:600; margin:12px 0 6px; color:#e2e8f0; }}
  input[type=text], input[type=tel], input[type=password], textarea {{
    width:100%; padding:12px 13px; border-radius:10px; border:1px solid var(--border);
    background:#0f172a; color:var(--text); font-size:16px; outline:none;
  }}
  input:focus, textarea:focus {{ border-color:var(--accent); }}
  textarea {{ min-height:90px; font-family:monospace; font-size:13px; }}
  .btn {{ display:block; width:100%; margin-top:16px; padding:13px 16px; border:none; border-radius:10px; background:var(--accent); color:#fff; font-size:15px; font-weight:700; cursor:pointer; text-align:center; text-decoration:none; }}
  .btn-ok {{ background:var(--ok); }}
  .btn-sec {{ background:#334155; font-weight:600; }}
  .alert {{ padding:12px 14px; border-radius:10px; margin-bottom:14px; font-size:13.5px; line-height:1.45; }}
  .alert-err {{ background:rgba(239,68,68,.16); border:1px solid rgba(239,68,68,.45); color:#fecaca; }}
  .alert-ok {{ background:rgba(16,185,129,.16); border:1px solid rgba(16,185,129,.45); color:#a7f3d0; }}
  .alert-info {{ background:rgba(59,130,246,.14); border:1px solid rgba(59,130,246,.4); color:#bfdbfe; }}
  .codebox {{ background:#0b1220; border:1px solid var(--border); border-radius:8px; padding:10px; font-family:monospace; font-size:12px; word-break:break-all; color:#93c5fd; margin:8px 0 12px; }}
  .chk {{ display:flex; align-items:flex-start; gap:10px; margin:8px 0; font-size:14px; color:#e2e8f0; }}
  .chk input {{ width:18px; height:18px; margin-top:2px; accent-color:var(--accent); flex:0 0 auto; }}
  .foot {{ margin-top:16px; font-size:12px; color:#64748b; text-align:center; }}
</style>
</head>
<body>
<div class="card">
{body_html}
<div class="foot">Local Cloud Bot • HTTPS → AWS SSM SecureString</div>
</div>
</body>
</html>"""
    return {
        "statusCode": status_code,
        "headers": {
            "Content-Type": "text/html; charset=utf-8",
            "Cache-Control": "no-store, no-cache, must-revalidate",
            "Pragma": "no-cache",
            "X-Frame-Options": "DENY",
            "Referrer-Policy": "no-referrer",
            "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; form-action 'self' https://accounts.google.com; frame-ancestors 'none'; base-uri 'none'",
        },
        "body": page,
    }


def _redirect_response(location):
    return {
        "statusCode": 302,
        "headers": {
            "Location": location,
            "Cache-Control": "no-store",
            "Referrer-Policy": "no-referrer",
        },
        "body": "",
    }


def _parse_form_body(event):
    raw = event.get("body") or ""
    if event.get("isBase64Encoded") and raw:
        raw = base64.b64decode(raw).decode("utf-8", errors="replace")
    parsed = urllib.parse.parse_qs(raw, keep_blank_values=True)
    return parsed


def _form_val(parsed, key, default=""):
    vals = parsed.get(key)
    return (vals[0] if vals else default).strip()


def _base_url_from_event(event):
    env_base = (os.environ.get("PUBLIC_BASE_URL") or "").strip().rstrip("/")
    if env_base:
        return env_base
    rc = event.get("requestContext") or {}
    domain = rc.get("domainName") or (event.get("headers") or {}).get("host") or ""
    stage = rc.get("stage") or ""
    if stage and stage != "$default":
        return f"https://{domain}/{stage}"
    return f"https://{domain}"


def _ssm_get_json(ssm_client, param_name):
    try:
        val = ssm_client.get_parameter(Name=param_name, WithDecryption=True)["Parameter"]["Value"]
        if not val or val.startswith("CHANGE_ME"):
            return None
        return json.loads(val)
    except Exception:
        return None


def _ssm_put_json(ssm_client, param_name, data):
    ssm_client.put_parameter(
        Name=param_name,
        Value=json.dumps(data, ensure_ascii=False),
        Type="SecureString",
        Overwrite=True,
    )


def _notify_telegram(ssm_client, chat_id, text):
    if not chat_id:
        return
    try:
        token_param = os.environ.get("TELEGRAM_TOKEN_PARAM", "/local-cloud-bot/telegram-bot-token")
        bot_token = ssm_client.get_parameter(Name=token_param, WithDecryption=True)["Parameter"]["Value"]
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{bot_token}/sendMessage",
            data=json.dumps({"chat_id": int(chat_id), "text": text}, ensure_ascii=False).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=8):
            pass
    except Exception as err:
        log_structured("AuthPortal", "tg_notify_warn", error=str(err))


# =============================================================================
# 1. GOOGLE OAUTH 2.0 FLOW (С ТЕЛЕФОНА -> SSM)
# =============================================================================
def _render_google_client_setup(token, callback_url, error_msg="", has_existing=False):
    err_html = f'<div class="alert alert-err">{html.escape(error_msg)}</div>' if error_msg else ""
    back_btn = (
        f'<a class="btn btn-sec" href="/oauth/google/start?t={urllib.parse.quote(token)}">← Назад к выбору сервисов</a>'
        if has_existing
        else ""
    )
    body = f"""
<h1>🌐 Шаг 1: Google OAuth Client</h1>
<p>Один раз укажи данные своего OAuth 2.0 Web Client из Google Cloud Console (подойдёт сразу для всех пользователей бота).</p>
{err_html}
<div class="alert alert-info">
  <b>Authorized Redirect URI</b> (добавь в Google Cloud Console → Credentials → OAuth Web Client):
  <div class="codebox">{html.escape(callback_url)}</div>
</div>
<form method="POST" action="/oauth/google/client">
  <input type="hidden" name="t" value="{html.escape(token)}">
  <label>Вариант A — вставь содержимое client_secret.json целиком:</label>
  <textarea name="client_json" placeholder='{{"web":{{"client_id":"...","client_secret":"..."}}}}'></textarea>
  <label>Или Вариант B — Client ID и Client Secret вручную:</label>
  <input type="text" name="client_id" placeholder="123456-xxx.apps.googleusercontent.com" autocomplete="off">
  <label>Client Secret:</label>
  <input type="password" name="client_secret" placeholder="GOCSPX-..." autocomplete="off">
  <button class="btn" type="submit">Сохранить в SSM и продолжить →</button>
</form>
{back_btn}"""
    return _html_response(200, "Настройка Google OAuth", body)


def _render_google_scope_picker(token, is_admin=False, error_msg=""):
    err_html = f'<div class="alert alert-err">{html.escape(error_msg)}</div>' if error_msg else ""
    checks = []
    for key, label, _, checked in GOOGLE_SCOPE_CATALOG:
        ck = "checked" if checked else ""
        checks.append(
            f'<label class="chk"><input type="checkbox" name="scope" value="{html.escape(key)}" {ck}><span>{html.escape(label)}</span></label>'
        )
    edit_btn = (
        f'<a class="btn btn-sec" href="/oauth/google/start?t={urllib.parse.quote(token)}&edit_client=1">← Изменить Google OAuth Client</a>'
        if is_admin
        else ""
    )
    body = f"""
<h1>🌐 Подключение Google APIs</h1>
<p>Выбери сервисы Google, к которым выдать доступ, и нажми «Войти через Google». Токен сохранится напрямую в AWS SSM.</p>
{err_html}
<form method="POST" action="/oauth/google/start">
  <input type="hidden" name="t" value="{html.escape(token)}">
  {''.join(checks)}
  <label>Доп. scopes (опционально, через пробел):</label>
  <input type="text" name="extra_scopes" placeholder="https://www.googleapis.com/auth/...">
  <button class="btn" type="submit">Войти через Google →</button>
</form>
{edit_btn}"""
    return _html_response(200, "Вход в Google", body)


def _handle_google_routes(method, path, qs, form, event, table, ssm_client):
    callback_url = f"{_base_url_from_event(event)}/oauth/google/callback"

    # ---- Callback от Google ----
    if path == "/oauth/google/callback":
        state_token = (qs.get("state") or "").strip()
        code = (qs.get("code") or "").strip()
        oauth_err = (qs.get("error") or "").strip()

        tok_item = _load_auth_token(table, state_token, expected_purpose="google_oauth")
        if not tok_item:
            return _html_response(403, "Ссылка истекла", '<h1>⏱ Ссылка истекла</h1><p>Запроси новую ссылку в боте через <code>/google</code>.</p>')
        if oauth_err or not code:
            _delete_auth_token(table, state_token)
            return _html_response(400, "Отменено", f'<h1>❌ Вход отменён</h1><p>Google вернул: <code>{html.escape(oauth_err or "нет code")}</code></p>')

        client_cfg = _ssm_get_json(ssm_client, GOOGLE_OAUTH_CLIENT_PARAM)
        if not client_cfg:
            return _html_response(500, "Ошибка", '<h1>Ошибка</h1><p>Google OAuth Client не найден в SSM.</p>')

        token_body = urllib.parse.urlencode(
            {
                "code": code,
                "client_id": client_cfg["client_id"],
                "client_secret": client_cfg["client_secret"],
                "redirect_uri": callback_url,
                "grant_type": "authorization_code",
            }
        ).encode("utf-8")
        try:
            req = urllib.request.Request(
                "https://oauth2.googleapis.com/token",
                data=token_body,
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=20) as resp:
                tdata = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            err_txt = err.read().decode("utf-8", errors="replace")[:400]
            log_structured("AuthPortal", "google_exchange_error", status=err.code)
            return _html_response(400, "Ошибка обмена токена", f'<h1>❌ Ошибка Google OAuth</h1><div class="alert alert-err">{html.escape(err_txt)}</div>')

        refresh_token = tdata.get("refresh_token")
        if not refresh_token:
            return _html_response(
                400,
                "Нет refresh_token",
                '<h1>⚠️ Google не вернул refresh_token</h1><p>Отзови старый доступ этого приложения в myaccount.google.com/permissions и повтори через <code>/google</code>.</p>',
            )

        email = ""
        if tdata.get("access_token"):
            try:
                ureq = urllib.request.Request(
                    "https://www.googleapis.com/oauth2/v2/userinfo",
                    headers={"Authorization": f"Bearer {tdata['access_token']}"},
                )
                with urllib.request.urlopen(ureq, timeout=10) as uresp:
                    email = json.loads(uresp.read().decode("utf-8")).get("email", "")
            except Exception:
                pass

        scopes = (tdata.get("scope") or "").split() or (tok_item.get("requested_scopes") or [])
        uid = tok_item["user_id"]
        user_param = f"{GOOGLE_USER_TOKEN_PREFIX}{uid}"
        _ssm_put_json(ssm_client, user_param, {"refresh_token": refresh_token, "scopes": scopes, "email": email})
        _delete_auth_token(table, state_token)

        log_structured("AuthPortal", "google_connected", user_id=uid, scopes_count=len(scopes))
        _notify_telegram(
            ssm_client,
            tok_item.get("chat_id"),
            f"✅ Google APIs ({email or 'аккаунт'}) успешно подключены!\nВыдано scopes: {len(scopes)}. Секрет сохранён в AWS SSM.",
        )
        return _html_response(
            200,
            "Google подключён",
            f'<h1>✅ Google подключён!</h1><div class="alert alert-ok">Аккаунт <b>{html.escape(email or uid)}</b> сохранён в AWS SSM (<code>{len(scopes)}</code> scopes).</div><p>Эту вкладку можно закрыть и вернуться в Telegram.</p>',
        )

    # ---- Остальные Google-роуты требуют токен `t` ----
    token = (qs.get("t") or _form_val(form, "t")).strip()
    tok_item = _load_auth_token(table, token, expected_purpose="google_oauth")
    if not tok_item:
        return _html_response(403, "Ссылка истекла", '<h1>⏱ Ссылка недействительна или истекла</h1><p>Открой <code>/google</code> в боте и нажми «Подключить Google» заново.</p>')

    is_admin = tok_item.get("role") == "admin"

    # ---- Сохранение OAuth Client (только admin) ----
    if path == "/oauth/google/client" and method == "POST":
        if not is_admin:
            return _html_response(403, "Только для админа", '<h1>🔒 Доступ ограничен</h1><p>OAuth Client может настроить только администратор бота.</p>')
        raw_json = _form_val(form, "client_json")
        cid = _form_val(form, "client_id")
        csec = _form_val(form, "client_secret")
        if raw_json:
            try:
                parsed = json.loads(raw_json)
                inner = parsed.get("web") or parsed.get("installed") or parsed
                cid = str(inner.get("client_id") or "").strip()
                csec = str(inner.get("client_secret") or "").strip()
            except Exception as err:
                return _render_google_client_setup(token, callback_url, f"Невалидный JSON: {err}")
        if not cid or not csec:
            return _render_google_client_setup(token, callback_url, "Укажи client_id и client_secret (или вставь client_secret.json).")

        _ssm_put_json(ssm_client, GOOGLE_OAUTH_CLIENT_PARAM, {"client_id": cid, "client_secret": csec})
        log_structured("AuthPortal", "google_client_saved", user_id=tok_item["user_id"])
        return _render_google_scope_picker(token, is_admin=is_admin)

    # ---- Старт Google OAuth ----
    client_cfg = _ssm_get_json(ssm_client, GOOGLE_OAUTH_CLIENT_PARAM)
    has_existing_client = bool(client_cfg and client_cfg.get("client_id") and client_cfg.get("client_secret"))
    if method == "GET" and qs.get("edit_client") == "1" and is_admin:
        return _render_google_client_setup(token, callback_url, has_existing=has_existing_client)

    if not has_existing_client:
        if is_admin:
            return _render_google_client_setup(token, callback_url, has_existing=False)
        return _html_response(
            400,
            "Не настроено",
            '<h1>⚙️ Google OAuth ещё не инициализирован</h1><p>Попроси администратора сначала один раз задать Google OAuth Client через <code>/google</code>.</p>',
        )

    if method == "GET":
        return _render_google_scope_picker(token, is_admin=is_admin)

    # POST /oauth/google/start -> собираем выбранные scopes и редиректим в Google
    selected_keys = set(form.get("scope") or [])
    scopes = ["openid", "email"]
    for key, _, urls, _ in GOOGLE_SCOPE_CATALOG:
        if key in selected_keys:
            scopes.extend(urls)
    extra = _form_val(form, "extra_scopes")
    if extra:
        scopes.extend(extra.split())
    scopes = list(dict.fromkeys(scopes))

    _update_auth_token(table, token, {"requested_scopes": scopes})
    auth_url = "https://accounts.google.com/o/oauth2/v2/auth?" + urllib.parse.urlencode(
        {
            "client_id": client_cfg["client_id"],
            "redirect_uri": callback_url,
            "response_type": "code",
            "scope": " ".join(scopes),
            "access_type": "offline",
            "prompt": "consent",
            "state": token,
        }
    )
    log_structured("AuthPortal", "google_oauth_redirect", user_id=tok_item["user_id"], scopes_count=len(scopes))
    return _redirect_response(auth_url)


# =============================================================================
# 2. TELETHON LOGIN FLOW (С ТЕЛЕФОНА -> SSM SecureString, БЕЗ КОДОВ В ЧАТЕ!)
# =============================================================================
def _render_telethon_app_setup(token, current_api_id="", error_msg="", has_existing=False):
    err_html = f'<div class="alert alert-err">{html.escape(error_msg)}</div>' if error_msg else ""
    prefill_id = html.escape(str(current_api_id)) if current_api_id else ""
    back_btn = (
        f'<a class="btn btn-sec" href="/auth/telethon?t={urllib.parse.quote(token)}">← Назад ко входу по номеру</a>'
        if has_existing
        else ""
    )
    body = f"""
<h1>📡 Шаг 1: Telegram API ID / Hash</h1>
<p>Возьми <b>App api_id</b> и <b>App api_hash</b> (32 hex-символа <code>0-9, a-f</code>) на <a href="https://my.telegram.org/apps" target="_blank" style="color:#60a5fa">my.telegram.org/apps</a>. Поле API Hash открыто, чтобы удобно проверить на опечатки (например <code>0</code> vs <code>o</code>).</p>
{err_html}
<form method="POST" action="/auth/telethon">
  <input type="hidden" name="t" value="{html.escape(token)}">
  <input type="hidden" name="step" value="save_app">
  <label>API ID (только цифры):</label>
  <input type="tel" name="api_id" value="{prefill_id}" placeholder="12345678" required autocomplete="off">
  <label>API Hash (ровно 32 символа 0-9, a-f):</label>
  <input type="text" name="api_hash" placeholder="0123456789abcdef0123456789abcdef" required autocomplete="off" autocapitalize="none" spellcheck="false">
  <button class="btn" type="submit">Сохранить в SSM и перейти ко входу →</button>
</form>
{back_btn}"""
    return _html_response(200, "Настройка Telethon App", body)


def _render_telethon_phone_form(token, is_admin=False, api_id="", error_msg="", phone_val=""):
    err_html = f'<div class="alert alert-err">{html.escape(error_msg)}</div>' if error_msg else ""
    app_info = (
        f'<div class="alert alert-info">Текущий App API ID: <code>{html.escape(str(api_id))}</code></div>'
        if (is_admin and api_id)
        else ""
    )
    edit_btn = (
        f'<a class="btn btn-sec" href="/auth/telethon?t={urllib.parse.quote(token)}&edit_app=1">← Назад: изменить API ID / Hash</a>'
        if is_admin
        else ""
    )
    prefill_phone = html.escape(str(phone_val)) if phone_val else ""
    body = f"""
<h1>📡 Вход в личный Telegram</h1>
<p>Создаётся отдельное облачное устройство (<code>Linux Cloud Agent</code>) — твои текущие сессии на телефоне и ПК не затронутся. Номер и код идут напрямую по HTTPS в AWS Lambda и не попадают в историю чата.</p>
{err_html}
{app_info}
<form method="POST" action="/auth/telethon">
  <input type="hidden" name="t" value="{html.escape(token)}">
  <input type="hidden" name="step" value="send_code">
  <label>Номер телефона в международном формате:</label>
  <input type="tel" name="phone" value="{prefill_phone}" placeholder="+380XXXXXXXXX" required autocomplete="tel">
  <button class="btn" type="submit">Отправить код в Telegram →</button>
</form>
{edit_btn}"""
    return _html_response(200, "Вход в Telegram", body)


def _render_telethon_code_form(token, phone, need_2fa_only=False, error_msg=""):
    err_html = f'<div class="alert alert-err">{html.escape(error_msg)}</div>' if error_msg else ""
    back_btn = f'<a class="btn btn-sec" href="/auth/telethon?t={urllib.parse.quote(token)}&back=phone">← Назад к номеру телефона</a>'
    if need_2fa_only:
        body = f"""
<h1>🔐 Двухфакторная защита (2FA)</h1>
<p>На аккаунте <b>{html.escape(phone)}</b> включён облачный пароль Telegram. Введи его ниже — он используется один раз для создания сессии и нигде не сохраняется.</p>
{err_html}
<form method="POST" action="/auth/telethon">
  <input type="hidden" name="t" value="{html.escape(token)}">
  <input type="hidden" name="step" value="verify_2fa">
  <label>Облачный пароль Telegram (2FA):</label>
  <input type="password" name="password" required autocomplete="current-password">
  <button class="btn btn-ok" type="submit">Завершить вход →</button>
</form>
{back_btn}"""
    else:
        body = f"""
<h1>✉️ Введи код из Telegram</h1>
<p>Код отправлен в сервисный чат Telegram для номера <b>{html.escape(phone)}</b>.</p>
{err_html}
<form method="POST" action="/auth/telethon">
  <input type="hidden" name="t" value="{html.escape(token)}">
  <input type="hidden" name="step" value="verify_code">
  <label>Код подтверждения (5 цифр):</label>
  <input type="tel" name="code" placeholder="12345" required autocomplete="one-time-code">
  <label>Пароль 2FA (если включён, иначе оставь пустым):</label>
  <input type="password" name="password" placeholder="Необязательно" autocomplete="current-password">
  <button class="btn btn-ok" type="submit">Подключить и сохранить в SSM →</button>
</form>
{back_btn}"""
    return _html_response(200, "Код Telegram", body)


async def _telethon_send_code_async(api_id, api_hash, phone):
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    client = TelegramClient(
        StringSession(),
        int(api_id),
        str(api_hash),
        device_model="Linux Cloud Agent",
        system_version="Ubuntu 24.04",
        app_version="2.0.0",
        lang_code="uk",
        system_lang_code="uk-UA",
    )
    try:
        await client.connect()
        sent = await client.send_code_request(phone)
        temp_session = client.session.save()
        return temp_session, sent.phone_code_hash
    finally:
        await client.disconnect()


async def _telethon_sign_in_async(api_id, api_hash, temp_session, phone, phone_code_hash, code="", password=""):
    from telethon import TelegramClient
    from telethon.errors import SessionPasswordNeededError
    from telethon.sessions import StringSession

    client = TelegramClient(
        StringSession(temp_session),
        int(api_id),
        str(api_hash),
        device_model="Linux Cloud Agent",
        system_version="Ubuntu 24.04",
        app_version="2.0.0",
        lang_code="uk",
        system_lang_code="uk-UA",
    )
    try:
        await client.connect()
        try:
            if code:
                await client.sign_in(phone=phone, code=code, phone_code_hash=phone_code_hash)
            else:
                await client.sign_in(password=password)
        except SessionPasswordNeededError:
            if password:
                await client.sign_in(password=password)
            else:
                return {"need_2fa": True, "temp_session": client.session.save()}

        me = await client.get_me()
        final_session = client.session.save()
        return {
            "ok": True,
            "string_session": final_session,
            "account_id": int(me.id),
            "username": getattr(me, "username", "") or "",
            "first_name": getattr(me, "first_name", "") or "",
        }
    finally:
        await client.disconnect()


def _handle_telethon_routes(method, qs, form, table, ssm_client):
    token = (qs.get("t") or _form_val(form, "t")).strip()
    tok_item = _load_auth_token(table, token, expected_purpose="telethon_login")
    if not tok_item:
        return _html_response(
            403,
            "Ссылка истекла",
            '<h1>⏱ Ссылка недействительна или истекла</h1><p>Открой <code>/telethon</code> в боте и нажми «🔑 Подключить аккаунт».</p>',
        )

    is_admin = tok_item.get("role") == "admin"
    step = _form_val(form, "step")
    app_creds = _ssm_get_json(ssm_client, TELETHON_APP_CREDS_PARAM)
    has_existing_app = bool(app_creds and app_creds.get("api_id") and app_creds.get("api_hash"))

    # ---- Шаг 0: Сохранение api_id / api_hash (только admin) ----
    if method == "POST" and step == "save_app":
        if not is_admin:
            return _html_response(403, "Только для админа", '<h1>🔒 Доступ ограничен</h1><p>API ID/Hash может задать только администратор.</p>')
        raw_id = "".join(_form_val(form, "api_id").split())
        raw_hash = "".join(_form_val(form, "api_hash").split()).lower()
        bad_chars = sorted({c for c in raw_hash if c not in "0123456789abcdef"})
        if not raw_id.isdigit():
            return _render_telethon_app_setup(
                token,
                current_api_id=raw_id,
                error_msg="API ID должен состоять только из цифр (проверь, нет ли букв вроде O/l вместо 0/1).",
                has_existing=has_existing_app,
            )
        if len(raw_hash) != 32 or bad_chars:
            extra = f" Недопустимые символы (не 0-9/a-f): {', '.join(bad_chars[:6])}." if bad_chars else ""
            return _render_telethon_app_setup(
                token,
                current_api_id=raw_id,
                error_msg=(
                    f"API Hash должен состоять ровно из 32 hex-символов (0-9, a-f). "
                    f"Сейчас длина: {len(raw_hash)}.{extra}"
                ),
                has_existing=has_existing_app,
            )
        _ssm_put_json(ssm_client, TELETHON_APP_CREDS_PARAM, {"api_id": int(raw_id), "api_hash": raw_hash})
        log_structured("AuthPortal", "telethon_app_creds_saved", user_id=tok_item["user_id"])
        return _render_telethon_phone_form(token, is_admin=is_admin, api_id=raw_id)

    # Кнопка "← Назад: изменить API ID / Hash" для админа
    if method == "GET" and qs.get("edit_app") == "1" and is_admin:
        return _render_telethon_app_setup(
            token,
            current_api_id=(app_creds or {}).get("api_id", ""),
            has_existing=has_existing_app,
        )

    if not has_existing_app:
        if is_admin:
            return _render_telethon_app_setup(token, has_existing=False)
        return _html_response(
            400,
            "Не настроено",
            '<h1>⚙️ Telethon App ещё не настроен</h1><p>Попроси администратора один раз ввести api_id/api_hash через <code>/telethon</code>.</p>',
        )

    cur_api_id = app_creds["api_id"]

    if method == "GET":
        if qs.get("back") == "phone":
            _update_auth_token(table, token, {"step": "init"})
            return _render_telethon_phone_form(token, is_admin=is_admin, api_id=cur_api_id)
        if tok_item.get("step") == "await_2fa":
            return _render_telethon_code_form(token, tok_item.get("phone", ""), need_2fa_only=True)
        if tok_item.get("step") == "await_code":
            return _render_telethon_code_form(token, tok_item.get("phone", ""), need_2fa_only=False)
        return _render_telethon_phone_form(token, is_admin=is_admin, api_id=cur_api_id)

    # ---- Шаг 1: Отправка кода в Telegram ----
    if step == "send_code":
        phone = _form_val(form, "phone").replace(" ", "").replace("-", "")
        if not phone.startswith("+") or len(phone) < 9:
            return _render_telethon_phone_form(
                token,
                is_admin=is_admin,
                api_id=cur_api_id,
                error_msg="Введи номер в международном формате, например +380XXXXXXXXX.",
                phone_val=phone,
            )
        try:
            temp_session, code_hash = asyncio.run(
                _telethon_send_code_async(app_creds["api_id"], app_creds["api_hash"], phone)
            )
        except Exception as err:
            log_structured("AuthPortal", "telethon_send_code_error", user_id=tok_item["user_id"], error=str(err))
            err_txt = f"Ошибка Telegram: {err}"
            if is_admin and "api_id/api_hash" in str(err).lower():
                err_txt += " Нажми «← Назад: изменить API ID / Hash» ниже и скопируй их заново с my.telegram.org/apps (OCR со скриншота часто путает 0/O, 1/l/I или 8/b)."
            return _render_telethon_phone_form(
                token, is_admin=is_admin, api_id=cur_api_id, error_msg=err_txt, phone_val=phone
            )

        _update_auth_token(
            table,
            token,
            {
                "step": "await_code",
                "phone": phone,
                "phone_code_hash": code_hash,
                "temp_session": temp_session,
            },
        )
        log_structured("AuthPortal", "telethon_code_sent", user_id=tok_item["user_id"])
        return _render_telethon_code_form(token, phone, need_2fa_only=False)

    # ---- Шаг 2/3: Подтверждение кода / 2FA ----
    if step in ("verify_code", "verify_2fa"):
        phone = tok_item.get("phone") or ""
        code_hash = tok_item.get("phone_code_hash") or ""
        temp_session = tok_item.get("temp_session") or ""
        code = _form_val(form, "code").replace(" ", "").replace("-", "") if step == "verify_code" else ""
        password = _form_val(form, "password")

        if not temp_session or not phone:
            return _render_telethon_phone_form(
                token, is_admin=is_admin, api_id=cur_api_id, error_msg="Сессия шага потеряна — введи номер ещё раз."
            )

        try:
            res = asyncio.run(
                _telethon_sign_in_async(
                    app_creds["api_id"],
                    app_creds["api_hash"],
                    temp_session,
                    phone,
                    code_hash,
                    code=code,
                    password=password,
                )
            )
        except Exception as err:
            log_structured("AuthPortal", "telethon_signin_error", user_id=tok_item["user_id"], error=str(err))
            return _render_telethon_code_form(
                token, phone, need_2fa_only=(step == "verify_2fa"), error_msg=f"Ошибка входа: {err}"
            )

        if res.get("need_2fa"):
            _update_auth_token(table, token, {"step": "await_2fa", "temp_session": res["temp_session"]})
            return _render_telethon_code_form(token, phone, need_2fa_only=True)

        uid = tok_item["user_id"]
        session_payload = {
            "api_id": int(app_creds["api_id"]),
            "api_hash": str(app_creds["api_hash"]),
            "string_session": res["string_session"],
            "device_model": "Linux Cloud Agent",
            "system_version": "Ubuntu 24.04",
            "app_version": "2.0.0",
            "account_id": res["account_id"],
            "username": res["username"],
        }
        _ssm_put_json(ssm_client, f"{TELETHON_SESSION_PREFIX}{uid}", session_payload)
        _delete_auth_token(table, token)

        # Сразу подтягиваем лёгкий список диалогов в CURSOR#*, чтобы в /telethon сразу можно было выбрать чаты/группы
        tg_q_url = os.environ.get("TELETHON_QUEUE_URL", "").strip()
        if tg_q_url:
            try:
                sqs_c = boto3.client("sqs", region_name=os.environ.get("AWS_REGION", "eu-central-1"))
                sqs_c.send_message(
                    QueueUrl=tg_q_url,
                    MessageBody=json.dumps(
                        {"op": "sync_dialogs", "user_id": str(uid), "limit": 200, "origin": "auth_portal"},
                        ensure_ascii=False,
                    ),
                    MessageGroupId=f"user-{uid}",
                    MessageDeduplicationId=f"sync-init-{uid}-{int(time.time())}",
                )
            except Exception as sync_err:
                log_structured("AuthPortal", "sync_dialogs_enqueue_warn", user_id=uid, error=str(sync_err))

        uname_str = f"@{res['username']}" if res["username"] else res["first_name"] or str(res["account_id"])
        log_structured("AuthPortal", "telethon_connected", user_id=uid, account_id=res["account_id"])
        _notify_telegram(
            ssm_client,
            tok_item.get("chat_id"),
            (
                f"✅ Личный Telegram ({uname_str}) подключён!\n"
                f"Сессия сохранена в AWS SSM, список чатов уже подтягивается.\n"
                f"Открой /telethon → «🗂 Архив, бэкфил и саммари», чтобы выбрать нужные чаты/группы и запустить бэкфил."
            ),
        )
        return _html_response(
            200,
            "Telegram подключён",
            f'<h1>✅ Telegram подключён!</h1><div class="alert alert-ok">Устройство <b>Linux Cloud Agent</b> авторизовано для <b>{html.escape(uname_str)}</b>. Сессия сохранена напрямую в AWS SSM.</div><p>Эту вкладку можно закрыть и вернуться в бота.</p>',
        )

    return _render_telethon_phone_form(token, is_admin=is_admin, api_id=cur_api_id)


# =============================================================================
# 3. ГЛАВНЫЙ HTTP DISPATCHER (API GATEWAY HTTP API v2)
# =============================================================================
def handle_http_auth_event(event, table, ssm_client=None):
    """Обрабатывает HTTP API v2 маршруты /auth/telethon и /oauth/google/*."""
    ssm = ssm_client or boto3.client("ssm", region_name=os.environ.get("AWS_REGION", "eu-central-1"))
    http_ctx = (event.get("requestContext") or {}).get("http") or {}
    method = str(http_ctx.get("method") or "GET").upper()
    path = str(event.get("rawPath") or http_ctx.get("path") or "/").rstrip("/") or "/"
    qs = event.get("queryStringParameters") or {}
    form = _parse_form_body(event) if method == "POST" else {}

    if path.startswith("/oauth/google"):
        return _handle_google_routes(method, path, qs, form, event, table, ssm)

    if path == "/auth/telethon":
        return _handle_telethon_routes(method, qs, form, table, ssm)

    return _html_response(404, "Не найдено", "<h1>404</h1><p>Маршрут авторизации не найден.</p>")

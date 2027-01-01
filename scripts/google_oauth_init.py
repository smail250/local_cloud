#!/usr/bin/env python3
"""
Одноразовый локальный скрипт OAuth 2.0 авторизации Google APIs -> AWS SSM Parameter Store.

Создаёт:
  1) /local-cloud-bot/google/oauth-client    (client_id + client_secret из Google Cloud Console)
  2) /local-cloud-bot/google/user-<user_id>  (refresh_token + scopes + email)

Использование:
  pip install boto3
  python scripts/google_oauth_init.py --user-id 123456789 --client-secret-json client_secret.json
"""
import argparse
import http.server
import json
import urllib.parse
import urllib.request
import webbrowser

import boto3

DEFAULT_SCOPES = [
    "openid",
    "email",
    "https://www.googleapis.com/auth/gmail.modify",
    "https://www.googleapis.com/auth/gmail.send",
    "https://www.googleapis.com/auth/calendar",
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/documents",
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/tasks",
    "https://www.googleapis.com/auth/contacts.readonly",
    "https://www.googleapis.com/auth/youtube.readonly",
]


def _run_local_oauth(client_id, client_secret, scopes, port=8765):
    redirect_uri = f"http://localhost:{port}/callback"
    auth_params = {
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "scope": " ".join(scopes),
        "access_type": "offline",
        "prompt": "consent",
    }
    auth_url = "https://accounts.google.com/o/oauth2/v2/auth?" + urllib.parse.urlencode(auth_params)
    captured = {"code": None, "error": None}

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urllib.parse.urlparse(self.path)
            qs = urllib.parse.parse_qs(parsed.query)
            captured["code"] = (qs.get("code") or [None])[0]
            captured["error"] = (qs.get("error") or [None])[0]
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(
                b"<html><body><h2>Google OAuth completed. You can close this tab.</h2></body></html>"
            )

        def log_message(self, format, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", port), Handler)
    print("Открой ссылку в браузере (если не открылась сама):\n", auth_url)
    try:
        webbrowser.open(auth_url)
    except Exception:
        pass

    server.handle_request()
    server.server_close()

    if captured["error"] or not captured["code"]:
        raise RuntimeError(f"OAuth не завершён: {captured['error'] or 'нет code'}")

    token_body = urllib.parse.urlencode(
        {
            "code": captured["code"],
            "client_id": client_id,
            "client_secret": client_secret,
            "redirect_uri": redirect_uri,
            "grant_type": "authorization_code",
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        "https://oauth2.googleapis.com/token",
        data=token_body,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        token_data = json.loads(resp.read().decode("utf-8"))

    email = ""
    if token_data.get("access_token"):
        try:
            ureq = urllib.request.Request(
                "https://www.googleapis.com/oauth2/v2/userinfo",
                headers={"Authorization": f"Bearer {token_data['access_token']}"},
            )
            with urllib.request.urlopen(ureq, timeout=10) as uresp:
                email = json.loads(uresp.read().decode("utf-8")).get("email", "")
        except Exception:
            pass

    return token_data, email


def main():
    parser = argparse.ArgumentParser(description="Google OAuth 2.0 init -> AWS SSM")
    parser.add_argument("--user-id", required=True, help="Telegram User ID (напр. 123456789)")
    parser.add_argument("--client-secret-json", required=True, help="Путь к скачанному client_secret_*.json (Desktop app)")
    parser.add_argument("--region", default="eu-central-1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--extra-scopes", default="", help="Доп. scopes через пробел")
    args = parser.parse_args()

    with open(args.client_secret_json, "r", encoding="utf-8") as fh:
        raw = json.load(fh)
    cfg = raw.get("installed") or raw.get("web") or raw
    client_id = cfg["client_id"]
    client_secret = cfg["client_secret"]

    scopes = list(DEFAULT_SCOPES)
    if args.extra_scopes.strip():
        scopes.extend(args.extra_scopes.strip().split())

    token_data, email = _run_local_oauth(client_id, client_secret, scopes, port=args.port)
    refresh_token = token_data.get("refresh_token")
    if not refresh_token:
        raise RuntimeError("Google не вернул refresh_token. Отзови доступ приложения и повтори с prompt=consent.")

    ssm = boto3.client("ssm", region_name=args.region)
    ssm.put_parameter(
        Name="/local-cloud-bot/google/oauth-client",
        Value=json.dumps({"client_id": client_id, "client_secret": client_secret}),
        Type="SecureString",
        Overwrite=True,
    )
    user_param = f"/local-cloud-bot/google/user-{args.user_id}"
    ssm.put_parameter(
        Name=user_param,
        Value=json.dumps({"refresh_token": refresh_token, "scopes": scopes, "email": email}),
        Type="SecureString",
        Overwrite=True,
    )
    print(f"Готово! Google ({email or 'аккаунт'}) подключён для USER#{args.user_id} -> {user_param}")


if __name__ == "__main__":
    main()

"""
Custom MCP (Streamable HTTP / JSON-RPC 2.0) & REST Manifest Policy Engine.

Особенности:
  - Multi-tenant хранение в DynamoDB: pk = "USER#<uid>", sk = "MCP#<server_id>"
  - Два протокола:
      1) "mcp_http"      — стандартный MCP Streamable HTTP (initialize -> tools/list -> tools/call, JSON & SSE)
      2) "rest_manifest" — декларативный JSON-манифест операций для любого своего REST API
  - Policy Engine (декларативные права "что можно / что нельзя"):
      * allowed_tools          — allowlist имён/паттернов (fnmatch) или ["*"]
      * denied_tools           — жёсткий запрет ВСЕГДА (вырезаются из описания ДО LLM и блокируются при вызове)
      * approval_required_tools — при YOLO=OFF запрашивают кнопки подтверждения; при YOLO=ON уважают глобальный флаг YOLO!
      * policy_prompt          — чёткое описание границ для модели
  - Безопасность:
      * SSRF-защита (блокировка loopback/private/link-local/169.254.169.254)
      * Строгая привязка auth_ssm_param к префиксу `/local-cloud-bot/mcp/user-<uid>/` (anti-cross-tenant secret leak!)
  - Экономия токенов:
      * В SYSTEM_PROMPT передаётся только компактный каталог серверов (имена тулов + policy_prompt).
      * Полную JSON-схему нужного сервера агент подтягивает лениво через `describe`.
"""
import fnmatch
import ipaddress
import json
import re
import socket
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from boto3.dynamodb.conditions import Key

from bot_lib.config_store import _to_ddb_safe, _to_plain, log_structured

DEFAULT_MCP_MAX_RESPONSE_CHARS = 6000
DEFAULT_MCP_TIMEOUT_SEC = 20


def _slugify_server_id(raw):
    cleaned = re.sub(r"[^a-zA-Z0-9_-]+", "-", str(raw or "").strip().lower()).strip("-_")
    return cleaned[:40]


def validate_public_url(url):
    """Защита от SSRF: только http/https, запрещены приватные/локальные/AWS metadata адреса."""
    parsed = urllib.parse.urlparse(str(url or "").strip())
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return False, "Разрешены только корректные http/https URL."
    try:
        infos = socket.getaddrinfo(parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80))
    except socket.gaierror as err:
        return False, f"Не удалось разрешить хост {parsed.hostname}: {err}"
    for info in infos:
        ip_obj = ipaddress.ip_address(info[4][0])
        if (
            ip_obj.is_private
            or ip_obj.is_loopback
            or ip_obj.is_link_local
            or ip_obj.is_multicast
            or ip_obj.is_reserved
            or ip_obj.is_unspecified
        ):
            return False, f"Внутренний адрес {info[4][0]} заблокирован (SSRF protection)."
    return True, ""


def _matches_any(name, patterns):
    if not patterns:
        return False
    for pat in patterns:
        if pat == "*" or fnmatch.fnmatchcase(str(name), str(pat)):
            return True
    return False


def check_tool_permission(server_cfg, tool_name, yolo_mode=False):
    """
    Возвращает (decision, reason):
      - ("DENY", reason)         — жёстко запрещено (всегда, даже в YOLO)
      - ("APPROVAL", reason)     — требует подтверждения кнопками (только если YOLO=OFF)
      - ("ALLOW", "")            — можно выполнять
    """
    perms = server_cfg.get("permissions") or {}
    denied = perms.get("denied_tools") or []
    allowed = perms.get("allowed_tools")
    if allowed is None:
        allowed = ["*"]
    approval_req = perms.get("approval_required_tools") or []

    if _matches_any(tool_name, denied):
        return "DENY", f"Инструмент '{tool_name}' находится в denied_tools сервера '{server_cfg.get('server_id')}'."
    if not _matches_any(tool_name, allowed):
        return "DENY", f"Инструмент '{tool_name}' не входит в allowed_tools сервера '{server_cfg.get('server_id')}'."
    if not yolo_mode and _matches_any(tool_name, approval_req):
        return "APPROVAL", f"Инструмент '{tool_name}' требует подтверждения (approval_required_tools)."
    return "ALLOW", ""


def filter_visible_tools(server_cfg, raw_tools):
    """Вырезает все запрещённые (denied / не входящие в allowed) инструменты ДО показа модели."""
    visible = []
    for t in raw_tools or []:
        tname = str(t.get("name") or "")
        if not tname:
            continue
        decision, _ = check_tool_permission(server_cfg, tname, yolo_mode=True)
        if decision == "ALLOW":
            visible.append(t)
    return visible


def _build_auth_headers(user_id, server_cfg, get_secret_fn):
    """Читает токен авторизации MCP из SSM с жёсткой проверкой per-user префикса."""
    headers = {}
    extra = server_cfg.get("headers") or {}
    if isinstance(extra, dict):
        for k, v in extra.items():
            headers[str(k)] = str(v)

    ssm_param = str(server_cfg.get("auth_ssm_param") or "").strip()
    if ssm_param:
        expected_prefix = f"/local-cloud-bot/mcp/user-{user_id}/"
        if not ssm_param.startswith(expected_prefix):
            raise PermissionError(
                f"Недопустимый auth_ssm_param '{ssm_param}': разрешён только префикс '{expected_prefix}'."
            )
        if get_secret_fn is None:
            raise RuntimeError("Не передан get_secret_fn для чтения SSM-ключа MCP.")
        secret_val = get_secret_fn(ssm_param)
        header_name = str(server_cfg.get("auth_header") or "Authorization")
        prefix = server_cfg.get("auth_prefix")
        if prefix is None:
            prefix = "Bearer " if header_name.lower() == "authorization" else ""
        headers[header_name] = f"{prefix}{secret_val}"
    return headers


def list_mcp_servers(table, user_id):
    resp = table.query(
        KeyConditionExpression=Key("pk").eq(f"USER#{user_id}") & Key("sk").begins_with("MCP#")
    )
    items = [_to_plain(it) for it in resp.get("Items", [])]
    items.sort(key=lambda x: str(x.get("server_id") or ""))
    return items


def get_mcp_server(table, user_id, server_id):
    sid = _slugify_server_id(server_id)
    if not sid:
        return None
    resp = table.get_item(Key={"pk": f"USER#{user_id}", "sk": f"MCP#{sid}"})
    item = resp.get("Item")
    return _to_plain(item) if item else None


def upsert_mcp_server(table, user_id, config):
    """Создаёт или обновляет конфигурацию MCP / REST-манифест сервера в DynamoDB."""
    if not isinstance(config, dict):
        return {"ok": False, "error": "Конфиг MCP должен быть JSON-объектом."}

    sid = _slugify_server_id(config.get("server_id") or config.get("id") or config.get("name"))
    if not sid:
        return {"ok": False, "error": "Укажи валидный server_id (латиница, цифры, '-', '_')."}

    protocol = str(config.get("protocol") or "mcp_http").strip().lower()
    if protocol not in ("mcp_http", "rest_manifest"):
        return {"ok": False, "error": "protocol должен быть 'mcp_http' или 'rest_manifest'."}

    url = str(config.get("url") or config.get("base_url") or "").strip()
    ok_url, reason = validate_public_url(url)
    if not ok_url:
        return {"ok": False, "error": reason}

    ssm_param = str(config.get("auth_ssm_param") or "").strip()
    if ssm_param:
        expected_prefix = f"/local-cloud-bot/mcp/user-{user_id}/"
        if not ssm_param.startswith(expected_prefix):
            return {
                "ok": False,
                "error": f"В целях multi-user безопасности auth_ssm_param обязан начинаться с '{expected_prefix}'.",
            }

    existing = get_mcp_server(table, user_id, sid) or {}
    perms_in = config.get("permissions") or {}
    permissions = {
        "allowed_tools": list(perms_in.get("allowed_tools") if perms_in.get("allowed_tools") is not None else (existing.get("permissions") or {}).get("allowed_tools", ["*"])),
        "denied_tools": list(perms_in.get("denied_tools") if perms_in.get("denied_tools") is not None else (existing.get("permissions") or {}).get("denied_tools", [])),
        "approval_required_tools": list(perms_in.get("approval_required_tools") if perms_in.get("approval_required_tools") is not None else (existing.get("permissions") or {}).get("approval_required_tools", [])),
        "policy_prompt": str(perms_in.get("policy_prompt") if "policy_prompt" in perms_in else (existing.get("permissions") or {}).get("policy_prompt", ""))[:1000],
    }

    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    operations = config.get("operations") if "operations" in config else existing.get("operations", [])
    cached_tools = existing.get("cached_tools", [])
    if protocol == "rest_manifest" and isinstance(operations, list):
        cached_tools = [
            {
                "name": str(op.get("name") or ""),
                "description": str(op.get("description") or f"{op.get('method', 'GET')} {op.get('path', '')}"),
                "inputSchema": op.get("inputSchema") or op.get("params_schema") or {"type": "object", "properties": {}},
            }
            for op in operations
            if isinstance(op, dict) and op.get("name")
        ]

    item = {
        "pk": f"USER#{user_id}",
        "sk": f"MCP#{sid}",
        "server_id": sid,
        "title": str(config.get("title") or existing.get("title") or sid)[:80],
        "description": str(config.get("description") or existing.get("description") or "")[:400],
        "protocol": protocol,
        "url": url,
        "enabled": bool(config.get("enabled", existing.get("enabled", True))),
        "auth_ssm_param": ssm_param or existing.get("auth_ssm_param", ""),
        "auth_header": str(config.get("auth_header") or existing.get("auth_header") or "Authorization"),
        "auth_prefix": config.get("auth_prefix") if "auth_prefix" in config else existing.get("auth_prefix"),
        "headers": config.get("headers") if "headers" in config else existing.get("headers", {}),
        "operations": operations if isinstance(operations, list) else [],
        "cached_tools": cached_tools,
        "permissions": permissions,
        "max_response_chars": max(500, min(int(config.get("max_response_chars") or existing.get("max_response_chars") or DEFAULT_MCP_MAX_RESPONSE_CHARS), 20000)),
        "timeout_sec": max(3, min(int(config.get("timeout_sec") or existing.get("timeout_sec") or DEFAULT_MCP_TIMEOUT_SEC), 60)),
        "created_at": existing.get("created_at") or now_iso,
        "updated_at": now_iso,
    }
    table.put_item(Item=_to_ddb_safe(item))
    log_structured("MCP", "upserted", user_id=str(user_id), server_id=sid, protocol=protocol, enabled=item["enabled"])
    return {"ok": True, "server": item}


def toggle_mcp_server(table, user_id, server_id, enabled):
    sid = _slugify_server_id(server_id)
    srv = get_mcp_server(table, user_id, sid)
    if not srv:
        return {"ok": False, "error": f"MCP-сервер '{server_id}' не найден."}
    table.update_item(
        Key={"pk": f"USER#{user_id}", "sk": f"MCP#{sid}"},
        UpdateExpression="SET enabled = :e, updated_at = :ts",
        ExpressionAttributeValues={":e": bool(enabled), ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")},
    )
    log_structured("MCP", "toggled", user_id=str(user_id), server_id=sid, enabled=bool(enabled))
    return {"ok": True, "server_id": sid, "enabled": bool(enabled)}


def delete_mcp_server(table, user_id, server_id):
    sid = _slugify_server_id(server_id)
    table.delete_item(Key={"pk": f"USER#{user_id}", "sk": f"MCP#{sid}"})
    log_structured("MCP", "deleted", user_id=str(user_id), server_id=sid)
    return {"ok": True, "deleted": sid}


def _parse_mcp_http_response(raw_bytes, content_type):
    """Парсит либо обычный JSON-RPC ответ, либо SSE (text/event-stream) из Streamable HTTP MCP."""
    text = raw_bytes.decode("utf-8", errors="replace").strip()
    if not text:
        return {}
    if "text/event-stream" in (content_type or "").lower() or text.startswith("event:") or text.startswith("data:"):
        last_json = None
        for line in text.splitlines():
            if line.startswith("data:"):
                payload = line[5:].strip()
                if payload and payload != "[DONE]":
                    try:
                        last_json = json.loads(payload)
                    except json.JSONDecodeError:
                        pass
        if last_json is not None:
            return last_json
    return json.loads(text)


def _mcp_jsonrpc_post(url, headers, method, params=None, req_id=1, session_id=None, timeout=20):
    req_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
        "User-Agent": "LocalCloudBot-MCP/2.0",
    }
    req_headers.update(headers)
    if session_id:
        req_headers["Mcp-Session-Id"] = session_id

    payload = {"jsonrpc": "2.0", "method": method}
    if req_id is not None:
        payload["id"] = req_id
    if params is not None:
        payload["params"] = params

    from bot_lib.safeguards import safe_urlopen

    req = urllib.request.Request(
        url=url,
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers=req_headers,
        method="POST",
    )
    with safe_urlopen(req, timeout=timeout, allow_redirects=False) as resp:
        new_sid = resp.headers.get("Mcp-Session-Id") or session_id
        ctype = resp.headers.get("Content-Type") or ""
        parsed = _parse_mcp_http_response(resp.read(512 * 1024), ctype)
        return parsed, new_sid


def refresh_mcp_tools(table, user_id, server_id, get_secret_fn):
    """Вызывает initialize + tools/list у mcp_http сервера и кэширует список инструментов в DynamoDB."""
    srv = get_mcp_server(table, user_id, server_id)
    if not srv:
        return {"ok": False, "error": f"MCP-сервер '{server_id}' не найден."}

    if srv.get("protocol") == "rest_manifest":
        visible = filter_visible_tools(srv, srv.get("cached_tools") or [])
        return {"ok": True, "server_id": srv["server_id"], "protocol": "rest_manifest", "tools_count": len(visible), "tools": [t["name"] for t in visible]}

    ok_url, reason = validate_public_url(srv["url"])
    if not ok_url:
        return {"ok": False, "error": reason}

    try:
        headers = _build_auth_headers(user_id, srv, get_secret_fn)
        timeout = int(srv.get("timeout_sec") or DEFAULT_MCP_TIMEOUT_SEC)
        _, sid = _mcp_jsonrpc_post(
            srv["url"],
            headers,
            "initialize",
            params={
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "local-cloud-bot", "version": "2.0"},
            },
            req_id=1,
            timeout=timeout,
        )
        # Notification initialized (best effort)
        try:
            _mcp_jsonrpc_post(srv["url"], headers, "notifications/initialized", params={}, req_id=None, session_id=sid, timeout=5)
        except Exception:
            pass
        resp, _ = _mcp_jsonrpc_post(srv["url"], headers, "tools/list", params={}, req_id=2, session_id=sid, timeout=timeout)
        if "error" in resp:
            return {"ok": False, "error": f"MCP tools/list error: {resp['error']}"}
        tools = ((resp.get("result") or {}).get("tools")) or []
        compact_tools = [
            {
                "name": str(t.get("name") or ""),
                "description": str(t.get("description") or "")[:300],
                "inputSchema": t.get("inputSchema") or {"type": "object", "properties": {}},
            }
            for t in tools
            if isinstance(t, dict) and t.get("name")
        ]
        table.update_item(
            Key={"pk": f"USER#{user_id}", "sk": f"MCP#{srv['server_id']}"},
            UpdateExpression="SET cached_tools = :t, tools_refreshed_at = :ts",
            ExpressionAttributeValues={
                ":t": _to_ddb_safe(compact_tools),
                ":ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
        )
        visible = filter_visible_tools(srv, compact_tools)
        log_structured("MCP", "tools_refreshed", user_id=str(user_id), server_id=srv["server_id"], total=len(compact_tools), visible=len(visible))
        return {"ok": True, "server_id": srv["server_id"], "total": len(compact_tools), "visible": len(visible), "tools": [t["name"] for t in visible]}
    except Exception as err:
        log_structured("MCP", "refresh_error", user_id=str(user_id), server_id=srv["server_id"], error=str(err))
        return {"ok": False, "error": str(err)}


def build_mcp_prompt_catalog(table, user_id):
    """
    Компактный каталог включённых MCP-серверов для SYSTEM_PROMPT (экономит тысячи токенов,
    не подгружая полные JSON Schema в каждый запрос).
    """
    servers = [s for s in list_mcp_servers(table, user_id) if s.get("enabled")]
    if not servers:
        return ""
    lines = ["Подключённые кастомные MCP / REST серверы (перед первым вызовом вызови describe для схемы):"]
    for s in servers:
        visible = filter_visible_tools(s, s.get("cached_tools") or [])
        names = ", ".join(t["name"] for t in visible[:25]) or "(вызови refresh/describe)"
        policy = ((s.get("permissions") or {}).get("policy_prompt") or "").strip()
        p_note = f" | Политика: {policy}" if policy else ""
        lines.append(f"- {s['server_id']} ({s.get('protocol')}): [{names}]{p_note}")
    return "\n".join(lines)


def _execute_rest_manifest_op(user_id, srv, tool_name, arguments, get_secret_fn):
    ops = srv.get("operations") or []
    op = next((o for o in ops if isinstance(o, dict) and o.get("name") == tool_name), None)
    if not op:
        return {"ok": False, "error": f"Операция '{tool_name}' не найдена в rest_manifest '{srv['server_id']}'."}

    args = arguments if isinstance(arguments, dict) else {}
    method = str(op.get("method") or "GET").upper()
    path_tpl = str(op.get("path") or "")
    used_path_keys = set()

    def repl(match):
        key = match.group(1)
        used_path_keys.add(key)
        return urllib.parse.quote(str(args.get(key, "")), safe="")

    resolved_path = re.sub(r"\{([a-zA-Z0-9_]+)\}", repl, path_tpl)
    full_url = srv["url"].rstrip("/") + ("/" + resolved_path.lstrip("/") if resolved_path else "")

    ok_url, reason = validate_public_url(full_url)
    if not ok_url:
        return {"ok": False, "error": reason}

    remaining = {k: v for k, v in args.items() if k not in used_path_keys}
    query_keys = set(op.get("query_params") or [])
    data = None
    headers = _build_auth_headers(user_id, srv, get_secret_fn)
    if isinstance(op.get("headers"), dict):
        for k, v in op["headers"].items():
            headers[str(k)] = str(v)

    if method in ("GET", "HEAD", "DELETE"):
        if remaining:
            sep = "&" if "?" in full_url else "?"
            full_url = f"{full_url}{sep}{urllib.parse.urlencode(remaining, doseq=True)}"
    else:
        q_dict = {k: v for k, v in remaining.items() if k in query_keys}
        b_dict = {k: v for k, v in remaining.items() if k not in query_keys}
        if q_dict:
            sep = "&" if "?" in full_url else "?"
            full_url = f"{full_url}{sep}{urllib.parse.urlencode(q_dict, doseq=True)}"
        if b_dict:
            data = json.dumps(b_dict, ensure_ascii=False).encode("utf-8")
            headers.setdefault("Content-Type", "application/json")

    max_chars = int(srv.get("max_response_chars") or DEFAULT_MCP_MAX_RESPONSE_CHARS)
    timeout = int(srv.get("timeout_sec") or DEFAULT_MCP_TIMEOUT_SEC)
    from bot_lib.safeguards import safe_urlopen

    req = urllib.request.Request(url=full_url, data=data, headers=headers, method=method)
    try:
        with safe_urlopen(req, timeout=timeout, allow_redirects=False) as resp:
            body = resp.read(max_chars + 1).decode("utf-8", errors="replace")
            truncated = len(body) > max_chars
            return {"ok": True, "status": resp.status, "truncated": truncated, "body": body[:max_chars]}
    except urllib.error.HTTPError as err:
        return {"ok": False, "status": err.code, "body": err.read(max_chars).decode("utf-8", errors="replace")}


def execute_mcp_tool(table, user_id, spec, get_secret_fn, yolo_mode=False, approval_fn=None):
    """
    Единая точка выполнения <MCP_TOOL> / mcp_tool (Lambda + ECS).
    Поддерживаемые action:
      - list_servers  — список серверов пользователя
      - describe      — полная схема РАЗРЕШЁННЫХ инструментов конкретного сервера (ленивая загрузка)
      - refresh       — обновить tools/list у mcp_http сервера
      - register      — добавить/обновить MCP или REST-манифест сервер
      - toggle / delete
      - call          — вызвать инструмент (с жёсткой проверкой Policy Engine!)
    """
    if not isinstance(spec, dict):
        return {"ok": False, "error": "Аргументы mcp_tool должны быть JSON-объектом."}

    action = str(spec.get("action") or "").strip().lower()
    server_id = str(spec.get("server_id") or "").strip()
    log_structured("MCPTool", action or "unknown", user_id=str(user_id), server_id=server_id, yolo=bool(yolo_mode))

    if action in ("list", "list_servers"):
        servers = list_mcp_servers(table, user_id)
        return {
            "ok": True,
            "count": len(servers),
            "servers": [
                {
                    "server_id": s["server_id"],
                    "title": s.get("title"),
                    "protocol": s.get("protocol"),
                    "enabled": s.get("enabled"),
                    "visible_tools": [t["name"] for t in filter_visible_tools(s, s.get("cached_tools") or [])],
                    "policy_prompt": (s.get("permissions") or {}).get("policy_prompt", ""),
                }
                for s in servers
            ],
        }

    if action == "describe":
        srv = get_mcp_server(table, user_id, server_id)
        if not srv:
            return {"ok": False, "error": f"MCP-сервер '{server_id}' не найден."}
        visible = filter_visible_tools(srv, srv.get("cached_tools") or [])
        return {
            "ok": True,
            "server_id": srv["server_id"],
            "protocol": srv.get("protocol"),
            "enabled": srv.get("enabled"),
            "permissions": srv.get("permissions"),
            "tools": visible,
        }

    if action == "refresh":
        return refresh_mcp_tools(table, user_id, server_id, get_secret_fn)

    if action in ("register", "upsert"):
        return upsert_mcp_server(table, user_id, spec.get("config") or spec)

    if action == "toggle":
        return toggle_mcp_server(table, user_id, server_id, bool(spec.get("enabled", True)))

    if action == "delete":
        return delete_mcp_server(table, user_id, server_id)

    if action == "call":
        tool_name = str(spec.get("tool") or spec.get("tool_name") or "").strip()
        arguments = spec.get("arguments") or {}
        if not server_id or not tool_name:
            return {"ok": False, "error": "Укажи server_id и tool для вызова MCP."}

        srv = get_mcp_server(table, user_id, server_id)
        if not srv:
            return {"ok": False, "error": f"MCP-сервер '{server_id}' не найден."}
        if not srv.get("enabled"):
            return {"ok": False, "error": f"MCP-сервер '{server_id}' отключён."}

        # Жёсткая проверка Policy Engine ПЕРЕД исполнением
        decision, reason = check_tool_permission(srv, tool_name, yolo_mode=yolo_mode)
        if decision == "DENY":
            log_structured("MCPPolicy", "denied", user_id=str(user_id), server_id=server_id, tool=tool_name)
            return {"ok": False, "denied_by_policy": True, "error": reason}

        if decision == "APPROVAL":
            if approval_fn is None:
                return {
                    "ok": False,
                    "needs_approval": True,
                    "action_type": "mcp_tool",
                    "action_spec": spec,
                    "summary": f"MCP {server_id}.{tool_name}({json.dumps(arguments, ensure_ascii=False)[:300]})",
                }
            approved, msg = approval_fn(
                f"Вызов MCP `{server_id}.{tool_name}`:\n{json.dumps(arguments, ensure_ascii=False)[:500]}"
            )
            if not approved:
                return {"ok": False, "denied": True, "error": msg}

        try:
            if srv.get("protocol") == "rest_manifest":
                return _execute_rest_manifest_op(user_id, srv, tool_name, arguments, get_secret_fn)

            ok_url, url_err = validate_public_url(srv["url"])
            if not ok_url:
                return {"ok": False, "error": url_err}
            headers = _build_auth_headers(user_id, srv, get_secret_fn)
            timeout = int(srv.get("timeout_sec") or DEFAULT_MCP_TIMEOUT_SEC)
            max_chars = int(srv.get("max_response_chars") or DEFAULT_MCP_MAX_RESPONSE_CHARS)

            _, sid = _mcp_jsonrpc_post(
                srv["url"],
                headers,
                "initialize",
                params={
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "local-cloud-bot", "version": "2.0"},
                },
                req_id=1,
                timeout=timeout,
            )
            resp, _ = _mcp_jsonrpc_post(
                srv["url"],
                headers,
                "tools/call",
                params={"name": tool_name, "arguments": arguments},
                req_id=2,
                session_id=sid,
                timeout=timeout,
            )
            if "error" in resp:
                return {"ok": False, "error": resp["error"]}
            result_str = json.dumps(resp.get("result"), ensure_ascii=False)
            return {
                "ok": True,
                "server_id": server_id,
                "tool": tool_name,
                "truncated": len(result_str) > max_chars,
                "result": result_str[:max_chars],
            }
        except Exception as err:
            log_structured("MCP", "call_error", user_id=str(user_id), server_id=server_id, tool=tool_name, error=str(err))
            return {"ok": False, "error": str(err)}

    return {
        "ok": False,
        "error": f"Неизвестный action '{action}'. Доступны: list_servers, describe, refresh, register, toggle, delete, call.",
    }

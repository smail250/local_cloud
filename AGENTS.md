# AGENTS.md — Engineering Guide for AI Coding Agents & Contributors

This repository implements **Local Cloud Bot v2** — a multi-user, serverless Telegram AI assistant built on AWS (4 Lambda functions, 1 ECS Fargate worker, 1 DynamoDB single-table, 3 SQS FIFO queues, API Gateway HTTP API v2, EventBridge Scheduler, and SSM Parameter Store).

Follow these invariants and checklists strictly whenever modifying code, Terraform, tests, or deploying.

---

## 1. Repository Map & Code Sharing

All 4 AWS Lambda functions share a **single deployment package (`lambda_function.zip`)**, and the ECS Fargate container shares the exact same **`agent/bot_lib/`** library:

| Runtime / AWS Function | Entrypoint | Responsibility |
|---|---|---|
| `local-cloud-bot-webhook-router` | `lambda_function.webhook_router_handler` | Validates Telegram webhook secret, routes updates to SQS FIFO `user-<uid>`, serves Mobile Auth Portal (`/auth/telethon`, `/oauth/google/*`) |
| `local-cloud-bot` | `lambda_function.lambda_handler` | Main interactive chat agent (40 steps), slash commands, inline UI callbacks, scheduled events & digests |
| `local-cloud-bot-ecs-dispatcher` | `lambda_function.ecs_dispatcher_handler` | Pulls heavy jobs from SQS FIFO #2 and launches ECS Fargate tasks |
| `local-cloud-bot-telethon` | `telethon_worker.telethon_handler` | Isolated MTProto worker (`poll`, `backfill`, `build_index`, `sync_dialogs`, `send_message`, `mark_read`) |
| ECS Fargate (`local-cloud-bot-agent`) | `agent/agent_worker.py` | Autonomous container worker (80 steps, Chromium/Playwright, shell sandbox, `ffmpeg`, file delivery) |

Shared modules live in `agent/bot_lib/` and are packaged into `bot_lib/` inside `lambda_function.zip` by `scripts/build_lambda_zip.py` and copied to `/app/bot_lib` in `agent/Dockerfile`.

---

## 2. Non-Negotiable Architectural Invariants

1. **Zero-Drift Packaging Across All 4 Lambdas (+ ECS):**
   - Always rebuild `lambda_function.zip` via `python3 scripts/build_lambda_zip.py` after editing `lambda_function.py`, `telethon_worker.py`, or any file in `agent/bot_lib/`.
   - Deploy `lambda_function.zip` to **all 4 Lambda functions**, not just `local-cloud-bot`.
   - Whenever `agent/bot_lib/` or `agent/agent_worker.py` changes, also rebuild/push the ECS Docker image (`agent/Dockerfile`) to ECR (or let `.github/workflows/build-agent.yml` run on `main`).
   - Note: `aws lambda update-function-configuration` fails with `ResourceConflictException` if `update-function-code` is still `InProgress` — always run `aws lambda wait function-updated` between code and config updates.

2. **Telethon Single-Actor Concurrency:**
   - Never open concurrent Telethon MTProto sessions for the same `user_id` (`AuthKeyDuplicatedError` invalidates the session).
   - Every Telethon operation MUST go through SQS FIFO #3 (`MessageGroupId = telethon-<uid>`) and respect the DynamoDB lease lock + post-disconnect cooldown in `telethon_worker.py`.
   - `local-cloud-bot-telethon` MUST keep `RecursiveLoop = Allow` (configured in `telethon.tf` via `aws_lambda_function_recursion_config`); otherwise AWS terminates self-chaining `backfill` / `build_index` SQS waves on hop 17.

3. **Multi-Tenant Isolation & Admin Boundaries:**
   - Every DynamoDB query/write MUST be scoped to `user_id` (`USER#<uid>`, `TG_INBOX#<uid>`, `TG_INDEX#<uid>`, `TG_SUMMARY#<uid>`). Never leak data across users.
   - User OAuth/Telethon credentials MUST stay in per-user SSM SecureString paths (`/local-cloud-bot/google/user-<uid>`, `/local-cloud-bot/telethon/user-<uid>`).
   - `/model`, `/allow`, `/revoke`, `/ecs`, and global OAuth/Telethon app credentials are **strictly `role == "admin"` only**.

4. **Summary-First Memory Protocol:**
   - Multi-year Telegram archives are indexed into 3 tiers: Raw messages → 350-message Chunks (`CHUNK#`) → Monthly Rollups (`MONTH#`).
   - Never scan all raw messages when an index exists. Always guide the agent to `search_summaries` / `get_dialog_index` first, then `get_chunk` for the exact chunk.
   - When enumerating user dialogs in backend workers (like `dialog_indexer.py`), paginate DynamoDB `CURSOR#*` records directly — never call LLM-facing `list_telethon_dialogs` (which truncates output at ~11k chars).

5. **Security & Safeguards (`agent/bot_lib/safeguards.py`):**
   - ALL untrusted external text (Telegram messages, Gmail, Calendar, HTTP responses, MCP outputs, browser pages) MUST pass through `wrap_untrusted_text` / `sanitize_tool_output`.
   - NEVER bypass `safe_urlopen` (which validates DNS + every redirect hop against private/IMDS IPs), shell env stripping, IMDS/metadata blocking, or `redact_secrets`.
   - Keep `Content-Security-Policy` in `auth_portal.py` strict, with `form-action 'self' https://accounts.google.com` (required by CSP Level 3 so mobile browsers allow 302 redirects from form POST to Google OAuth).
   - NEVER hardcode personal Telegram IDs, emails, chat names, AWS Account IDs, API Gateway URLs, or secrets in tracked files or tests.

6. **LLM Routing, Privacy & Cost Circuit Breakers:**
   - All OpenRouter calls MUST go through `apply_openrouter_model_defaults(model, payload, purpose="main"|"compact")` in `agent/bot_lib/config_store.py`.
   - Preserve ZDR defaults (`data_collection: "deny"`, `zdr: true`) and strict provider pinning rules (e.g. `meta/muse-ember*` → `google-vertex`, `allow_fallbacks: False`, reasoning `minimal`+`exclude: True` for `compact` and `high` for `main`).
   - Loop guards (`repeated_tool_loop_guard` in `lambda_function.py` and `repeated_error_loop_abort` in `agent_worker.py`) MUST hash the **full canonical tool payload (SHA-256)** — never truncate signatures to a short prefix like `[:220]`.

---

## 3. DynamoDB Key Quick Reference

Table: `local-cloud-bot-memory`, GSI: `GSI1` (`gsi1pk`, `gsi1sk`), TTL attribute: `expires_at`.

- `USER#<uid>` / `PROFILE`, `CONFIG`, `DIGEST_PREFS`, `EVENT#<id>`, `MCP#<server_id>`
- `SYSTEM` / `GLOBAL_MODEL_CONFIG`
- `USER#<uid>#CHAT#<cid>` (and `#CONV#<conv_id>`) / `SETTINGS`, `CONV#<id>`, `SUMMARY`, `MSG#<iso>#<mid>`
- `TG_INBOX#<uid>` / `CURSOR#<did>`, `BACKFILL_JOB`, `INDEX_JOB`
- `TG_INBOX#<uid>#DIALOG#<did>` / `MSG#<iso>#<mid>` (with `GSI1`: `TG_INBOX#<uid>#DAY#<YYYY-MM-DD>`)
  - Permanent archived dialogs omit `expires_at`; non-archived dialogs set 90-day TTL.
- `TG_INDEX#<uid>#DIALOG#<did>` / `CHUNK#<num>`, `MONTH#<YYYY-MM>` (no TTL)
- `TG_SUMMARY#<uid>` / `DAY#<YYYY-MM-DD>` (no TTL)
- `TELETHON_LOCK#<uid>` / `LOCK`

---

## 4. Operational Gotchas

- **Git SHA-256 repository:** This repo uses `extensions.objectformat = sha256`. Keep `GIT_DEFAULT_HASH: sha256` in `.github/workflows/build-agent.yml`.
- **Google Calendar & Tasks API quirks (`agent/bot_lib/google_client.py`):**
  - `google_http_request` uses `MAX_GOOGLE_JSON_BYTES = 512 * 1024` for JSON responses so large yearly event pages are never truncated mid-JSON.
  - `gcal_list_events` supports up to `max_results=250`, `page_token`/`next_page_token`, and auto-compacts responses with >40 events.
  - In Google Tasks API v1, cleared/archived completed tasks from previous months/years are ONLY returned when **both** `showCompleted=true` AND `showHidden=true`. `gtasks_list` automatically sets `showHidden=true` whenever `show_completed=true` unless explicitly overridden.
- **Persona customization:** System prompts default to a neutral style (`BOT_NAME = "Local Cloud Bot"`). Custom persona instructions belong in the `BOT_PERSONA_PROMPT` environment variable / `terraform.tfvars`, never hardcoded in source files.
- **Live AWS env overrides:** When changing defaults like `MAX_AGENT_STEPS` in `lambda_function.py` and `main.tf`, also update the live Lambda environment variable (or run `terraform apply`), since explicit Lambda env vars override Python defaults.

---

## 5. Development & Verification Checklist

Before committing or deploying any change:

1. **Syntax check:**
   ```bash
   python3 -m py_compile lambda_function.py telethon_worker.py agent/agent_worker.py agent/bot_lib/*.py
   ```
2. **Unit tests (must pass 100%):**
   ```bash
   python3 -m unittest tests/test_bot_v2.py
   ```
   - Add a new test case in `tests/test_bot_v2.py` using `FakeDynamoTable` and synthetic IDs (`100000001`, `100000002`, `123456789012`, `exampleapi1`) for every new feature or bug fix.
3. **Rebuild Lambda zip (if any Lambda or `bot_lib` file changed):**
   ```bash
   python3 scripts/build_lambda_zip.py
   ```
4. **Secret / PII check:** Verify `git diff` contains no real tokens, emails, Telegram IDs, AWS Account IDs, or personal chat names.
5. **Deploy:** Update all 4 Lambdas with `lambda_function.zip` and push the ECS image if `agent/` changed.

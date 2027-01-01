"""
Интерактивные HTML-панели Telegram UI для local-cloud-bot v2:
  - /menu      — главный пульт управления со всеми разделами
  - /chats     — список изолированных разговоров и переключение в 1 клик
  - /model     — текущая основная модель + compact_model (БЕЗ устаревших пресетов!)
  - /yolo      — глобальный флаг YOLO (минимум интеракции + экстренная остановка)
  - /memory    — окно компактизации, working_window, raw_retrieval_limit, compact_model
  - /events    — расписания EventBridge Scheduler, пресеты Telethon (15m/30m/1h/3h/6h/12h/off), Run Now
  - /telethon  — статус сбора, фильтры ЛС/Группы/Каналы, VIP/игнор, ручной запуск
  - /digest    — режим доставки дайджестов, тихие часы, стиль, сбор сейчас
  - /google    — статус OAuth2 подключения Google APIs и scopes
  - /mcp       — список кастомных MCP/REST серверов, вкл/выкл, refresh tools, права
"""
from datetime import datetime, timezone
import html
import os
try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None


def _fmt_local_ts(iso_str, tz_name, include_seconds=False):
    raw = str(iso_str or "").strip()
    if not raw:
        return ""
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        if ZoneInfo is not None and tz_name:
            try:
                dt = dt.astimezone(ZoneInfo(str(tz_name)))
            except Exception:
                pass
        return dt.strftime("%Y-%m-%d %H:%M:%S" if include_seconds else "%Y-%m-%d %H:%M")
    except ValueError:
        return raw[:19 if include_seconds else 16].replace("T", " ")

from bot_lib.config_store import (
    DEFAULT_COMPACT_MODEL,
    DEFAULT_COMPACT_TOKENS,
    DEFAULT_MAIN_MODEL,
    get_digest_prefs,
    get_global_yolo,
    get_user_config,
    is_dialog_selected_for_summary,
)
from bot_lib.events_client import TELETHON_POLL_EVENT_ID, list_user_events
from bot_lib.google_client import get_google_status
from bot_lib.mcp_client import filter_visible_tools, list_mcp_servers
from bot_lib.memory_tools import list_telethon_dialogs

BOT_COMMANDS = [
    {"command": "menu", "description": "🎛 Главная панель управления"},
    {"command": "events", "description": "📅 События, расписания и запуск сейчас"},
    {"command": "telethon", "description": "📡 Telethon-сборщик и фильтры чатов"},
    {"command": "digest", "description": "📰 Персонализированные дайджесты"},
    {"command": "google", "description": "🌐 Статус и настройки Google APIs"},
    {"command": "mcp", "description": "🔌 Кастомные MCP / REST и права"},
    {"command": "memory", "description": "📏 Память, токены и компактизация"},
    {"command": "chats", "description": "💬 Список чатов и переключение"},
    {"command": "new", "description": "✨ Начать новый чистый чат"},
    {"command": "model", "description": "🧠 Настройка LLM-моделей"},
    {"command": "yolo", "description": "⚡ Глобальный режим YOLO"},
    {"command": "whoami", "description": "🪪 Профиль и статус"},
]

CONTEXT_PRESETS = [16000, 32000, 64000, 128000, 256000, 512000]
TELETHON_INTERVAL_BUTTONS = ["15m", "30m", "1h", "3h", "6h", "12h", "24h", "off"]


def format_tokens_short(tokens):
    t = int(tokens)
    if t >= 1000000 and t % 1000000 == 0:
        return f"{t // 1000000}M"
    if t >= 1000 and t % 1000 == 0:
        return f"{t // 1000}k"
    if t >= 10000:
        return f"{t / 1000:.1f}k"
    return str(t)


def context_progress_bar(est_tokens, threshold_tokens, width=10):
    ratio = min(max(est_tokens / max(threshold_tokens, 1), 0.0), 1.0)
    filled = int(round(ratio * width))
    pct = int(round(ratio * 100))
    return f"{'▓' * filled}{'░' * (width - filled)} {pct}%"


def build_main_menu_panel(table, user_id, chat_id, snap, model, compact_tok, notice=""):
    cfg = get_user_config(table, user_id)
    yolo = get_global_yolo(table, user_id, chat_id)
    yolo_status = "<b>ВКЛ ⚡</b> <i>(глобальный, только экстренная отмена)</i>" if yolo else "<b>ВЫКЛ 🔒</b> <i>(с подтверждениями)</i>"
    yolo_btn = "⚡ YOLO: ВКЛ" if yolo else "🔒 YOLO: ВЫКЛ"
    bar = context_progress_bar(snap["est_tokens"], compact_tok)
    compact_mark = " 🗜" if snap["has_summary"] else ""
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""

    text = (
        f"{notice_block}"
        f"🎛 <b>Панель управления local-cloud-bot</b>\n\n"
        f"💬 <b>Чат:</b> <code>{html.escape(snap['conv_id'])}</code> — {html.escape(snap['title'][:42])}{compact_mark}\n"
        f"🧠 <b>Модель:</b> <code>{html.escape(model)}</code>\n"
        f"🗜 <b>Компактинг:</b> <code>{html.escape(cfg['compact_model'])}</code>\n"
        f"⚡ <b>YOLO (глоб.):</b> {yolo_status}\n"
        f"📡 <b>Telethon poll:</b> <code>{html.escape(str(cfg['telethon_poll_interval']))}</code> | 🕒 <code>{html.escape(cfg['timezone'])}</code>\n"
        f"📊 <b>Контекст:</b> <code>{bar}</code> (~{snap['est_tokens']:,}/{format_tokens_short(compact_tok)}, окно {cfg['working_window_messages']} сообщ.)\n\n"
        f"<i>Поддерживаются текст, фото и видео. Выбери раздел:</i>"
    )
    keyboard = {
        "inline_keyboard": [
            [
                {"text": "💬 Чаты", "callback_data": "ui:chats"},
                {"text": "✨ Новый чат", "callback_data": "ui:new_conv"},
            ],
            [
                {"text": "📅 События", "callback_data": "ui:events"},
                {"text": "📡 Telethon", "callback_data": "ui:telethon"},
            ],
            [
                {"text": "📰 Дайджест", "callback_data": "ui:digest"},
                {"text": "📏 Память", "callback_data": "ui:memory"},
            ],
            [
                {"text": "🌐 Google", "callback_data": "ui:google"},
                {"text": "🔌 MCP", "callback_data": "ui:mcp"},
            ],
            [
                {"text": "🧠 Модели", "callback_data": "ui:model"},
                {"text": yolo_btn, "callback_data": "set_yolo:toggle_menu"},
            ],
            [
                {"text": "🔄 Обновить", "callback_data": "ui:menu"},
            ],
        ]
    }
    return text, keyboard


def build_model_panel(table, user_id, chat_id, current_model, notice="", is_admin=False):
    """Панель глобальных моделей бота (единые для всех пользователей; менять может только админ)."""
    default_main = os.environ.get("OPENROUTER_MODEL", DEFAULT_MAIN_MODEL)
    cfg = get_user_config(table, user_id)
    compact_model = cfg["compact_model"]
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""

    if is_admin:
        controls_txt = (
            f"\n\n<b>Админ-команды (применяются сразу ко ВСЕМ пользователям):</b>\n"
            f"• <code>/model vendor/model-id</code> — сменить основную модель всем\n"
            f"• <code>/model compact vendor/model-id</code> — сменить модель сжатия/фона всем\n"
            f"• <code>/model default</code> — сбросить основную на дефолт"
        )
        kb = {
            "inline_keyboard": [
                [
                    {"text": "♻️ Основная по умолчанию", "callback_data": "set_model:default"},
                    {"text": "♻️ Compact по умолчанию", "callback_data": "set_model:compact_default"},
                ],
                [{"text": "⬅️ Меню", "callback_data": "ui:menu"}],
            ]
        }
    else:
        controls_txt = "\n\n<i>🔒 Модели задаются глобально — изменять их может только администратор бота.</i>"
        kb = {"inline_keyboard": [[{"text": "⬅️ Меню", "callback_data": "ui:menu"}]]}

    text = (
        f"{notice_block}"
        f"🧠 <b>Глобальные модели OpenRouter (для всех)</b>\n\n"
        f"• <b>Основная модель:</b> <code>{html.escape(current_model)}</code>\n"
        f"  <i>Дефолт:</i> <code>{html.escape(default_main)}</code>\n"
        f"• <b>Модель компактизации / фона:</b> <code>{html.escape(compact_model)}</code>\n"
        f"  <i>Дефолт:</i> <code>{html.escape(DEFAULT_COMPACT_MODEL)}</code>"
        f"{controls_txt}"
    )
    return text, kb


def build_yolo_panel(table, user_id, chat_id, notice=""):
    current = get_global_yolo(table, user_id, chat_id)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""
    status_label = (
        "<b>ВКЛЮЧЁН ⚡</b> (глобальная автономность)"
        if current
        else "<b>ВЫКЛЮЧЕН 🔒</b> (с кнопками подтверждения)"
    )

    text = (
        f"{notice_block}"
        f"⚡ <b>Глобальный режим YOLO</b>\n\n"
        f"Статус: {status_label}\n\n"
        f"• <b>ВКЛ ⚡</b> — глобальный флаг для всех модулей (ECS, shell, браузер, Google, MCP, Telethon, EventBridge). "
        f"Интеракция с пользователем сведена к минимуму: подтверждения отключены, остаётся только неблокирующая кнопка "
        f"<i>«🛑 Экстренно остановить»</i> для тех, кто следит за ходом работы.\n"
        f"• <b>ВЫКЛ 🔒</b> — перед внешними отправками, удалениями и shell-командами бот спрашивает <i>Разрешить / Отменить</i>.\n\n"
        f"<i>Жёсткие запреты (<code>denied_tools</code> в MCP и анти-рекурсия расписаний) действуют всегда.</i>"
    )
    kb = {
        "inline_keyboard": [
            [
                {"text": f"{'✅ ' if current else ''}⚡ Включить YOLO", "callback_data": "set_yolo:on"},
                {"text": f"{'✅ ' if not current else ''}🔒 Выключить", "callback_data": "set_yolo:off"},
            ],
            [{"text": "⬅️ Меню", "callback_data": "ui:menu"}],
        ]
    }
    return text, kb


def build_memory_panel(table, user_id, chat_id, snap, compact_tok, keep_tail_fn, notice=""):
    cfg = get_user_config(table, user_id)
    tail_tok = keep_tail_fn(compact_tok)
    bar = context_progress_bar(snap["est_tokens"], compact_tok)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""

    text = (
        f"{notice_block}"
        f"📏 <b>Память, контекст и экономия токенов</b>\n\n"
        f"• <b>Порог компактизации:</b> <code>{format_tokens_short(compact_tok)}</code> ({compact_tok:,} ток., хвост ~<code>{format_tokens_short(tail_tok)}</code>)\n"
        f"• <b>Рабочее окно чата:</b> последние <code>{cfg['working_window_messages']}</code> сообщ.\n"
        f"• <b>Лимит сырой выборки архива:</b> <code>{cfg['raw_retrieval_limit']}</code> сообщ. (до 1000 через Map-Reduce)\n"
        f"• <b>Модель сжатия:</b> <code>{html.escape(cfg['compact_model'])}</code>\n"
        f"• <b>Текущий чат <code>{html.escape(snap['conv_id'])}</code>:</b> <code>{bar}</code> (~{snap['est_tokens']:,} ток., {snap['msg_count']} сообщ.)\n\n"
        f"<i>Команды: <code>/context 64k</code>, <code>/memory window 30</code>, <code>/memory raw 80</code>, <code>/compact</code></i>"
    )
    rows = []
    row = []
    for tok in CONTEXT_PRESETS:
        prefix = "✅ " if compact_tok == tok else ""
        row.append({"text": f"{prefix}{format_tokens_short(tok)}", "callback_data": f"set_ctx:{tok}"})
        if len(row) == 3:
            rows.append(row)
            row = []
    if row:
        rows.append(row)

    rows.append([
        {"text": "Окно: 20", "callback_data": "set_mem:win:20"},
        {"text": "Окно: 30", "callback_data": "set_mem:win:30"},
        {"text": "Окно: 60", "callback_data": "set_mem:win:60"},
    ])
    rows.append([
        {"text": "🗜 Сжать чат сейчас", "callback_data": "ui:compact"},
        {"text": "⬅️ Меню", "callback_data": "ui:menu"},
    ])
    return text, {"inline_keyboard": rows}


def build_events_panel(table, user_id, notice=""):
    cfg = get_user_config(table, user_id)
    events = list_user_events(table, user_id)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""

    lines = [
        f"{notice_block}📅 <b>События и расписания (EventBridge Scheduler)</b>",
        f"🕒 Таймзона: <code>{html.escape(cfg['timezone'])}</code> | 📡 Telethon poll: <code>{html.escape(str(cfg['telethon_poll_interval']))}</code>\n",
    ]
    buttons = []

    if not events:
        lines.append("<i>Активных расписаний пока нет. Выбери интервал Telethon ниже или попроси агента создать событие в чате.</i>")
    else:
        for ev in events[:8]:
            eid = ev.get("event_id", "?")
            etype = ev.get("event_type", "agent_task")
            state_icon = "🟢" if ev.get("enabled") else "⏸"
            sched = ev.get("schedule_label") or ev.get("schedule") or "?"
            last_run = _fmt_local_ts(ev.get("last_run_at"), cfg.get("timezone"))
            last_st = ev.get("last_status") or ""
            run_info = f" | посл.: {last_run} {last_st}" if last_run else ""
            lines.append(
                f"{state_icon} <code>{html.escape(eid)}</code> [{html.escape(etype)}] — <code>{html.escape(sched)}</code>{html.escape(run_info)}"
            )
            ev_row = [
                {"text": f"▶️ {eid[:14]}", "callback_data": f"ev_run:{eid}"},
                {
                    "text": "⏸ Пауза" if ev.get("enabled") else "▶️ Вкл",
                    "callback_data": f"ev_toggle:{eid}:{'0' if ev.get('enabled') else '1'}",
                },
            ]
            if eid != TELETHON_POLL_EVENT_ID:
                ev_row.append({"text": "🗑", "callback_data": f"ev_del:{eid}"})
            buttons.append(ev_row)

    # Быстрые кнопки интервала Telethon Polling
    cur_int = str(cfg.get("telethon_poll_interval") or "30m").lower()
    int_row1 = []
    int_row2 = []
    for idx, iv in enumerate(TELETHON_INTERVAL_BUTTONS):
        mark = "✅ " if cur_int == iv else ""
        btn = {"text": f"{mark}📡 {iv}", "callback_data": f"ev_tg_int:{iv}"}
        (int_row1 if idx < 4 else int_row2).append(btn)
    buttons.append(int_row1)
    buttons.append(int_row2)

    buttons.append([
        {"text": "▶️ Poll Telegram сейчас", "callback_data": f"ev_run:{TELETHON_POLL_EVENT_ID}"},
        {"text": "📰 Дайджест сейчас", "callback_data": "ev_run:digest"},
    ])
    buttons.append([
        {"text": "🔄 Обновить", "callback_data": "ui:events"},
        {"text": "⬅️ Меню", "callback_data": "ui:menu"},
    ])

    lines.append("\n<i>Поллинг Telegram работает тихо (логи в CloudWatch). Агент также умеет создавать/запускать события сам.</i>")
    return "\n".join(lines), {"inline_keyboard": buttons}


def _load_all_cursor_dialogs(table, user_id):
    """Загружает все CURSOR#* диалоги пользователя для UI-панели VIP/Игнор."""
    from boto3.dynamodb.conditions import Key
    from bot_lib.config_store import _to_plain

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
    items.sort(key=lambda x: str(x.get("last_msg_at") or x.get("updated_at") or ""), reverse=True)
    return items


def _dialog_in_pref_list(item, pref_list):
    """Проверяет, входит ли диалог в vip_dialogs / ignored_dialogs (по ID, username или названию)."""
    norm = {str(x).strip().lower() for x in (pref_list or []) if str(x).strip()}
    if not norm:
        return False
    did = str(item.get("dialog_id") or "").strip().lower()
    title = str(item.get("dialog_title") or "").strip().lower()
    uname = str(item.get("username") or "").strip().lower().lstrip("@")
    return did in norm or (title and title in norm) or (uname and (uname in norm or f"@{uname}" in norm))


def _resolve_pref_labels(items, pref_list, max_items=6):
    """Превращает ID из vip_dialogs / ignored_dialogs в читаемые названия чатов."""
    by_id = {str(it.get("dialog_id") or ""): str(it.get("dialog_title") or it.get("dialog_id") or "") for it in items}
    labels = []
    for raw in (pref_list or [])[:max_items]:
        s = str(raw).strip()
        if not s:
            continue
        labels.append(by_id.get(s, s)[:36])
    extra = len(pref_list or []) - len(labels)
    if not labels:
        return "нет"
    out = ", ".join(labels)
    return f"{out} (+{extra})" if extra > 0 else out


def build_telethon_dialogs_panel(table, user_id, filter_type="group", page=0, notice=""):
    """
    Интерактивная панель управления ⭐ VIP и 🚫 Игнор для групп, ЛС и каналов.
    Кнопки: вкладки (Группы / ЛС / VIP / Игнор), 6 диалогов на страницу с 1-клик переключателями.
    """
    prefs = get_digest_prefs(table, user_id)
    vips = list(prefs.get("vip_dialogs") or [])
    igns = list(prefs.get("ignored_dialogs") or [])
    all_items = _load_all_cursor_dialogs(table, user_id)

    grp_items = [it for it in all_items if str(it.get("dialog_type") or "dm") in ("group", "channel")]
    dm_items = [it for it in all_items if str(it.get("dialog_type") or "dm") == "dm"]
    vip_items = [it for it in all_items if _dialog_in_pref_list(it, vips)]
    ign_items = [it for it in all_items if _dialog_in_pref_list(it, igns)]

    tab = str(filter_type or "group").strip().lower()
    if tab not in ("group", "dm", "vip", "ign"):
        tab = "group"

    tab_map = {
        "group": ("Группы и каналы", grp_items),
        "dm": ("Личные чаты", dm_items),
        "vip": ("VIP-диалоги", vip_items),
        "ign": ("Игнор-лист", ign_items),
    }
    tab_label, filtered = tab_map[tab]

    per_page = 6
    total_pages = max(1, (len(filtered) + per_page - 1) // per_page)
    cur_page = max(0, min(int(page or 0), total_pages - 1))
    page_items = filtered[cur_page * per_page : (cur_page + 1) * per_page]

    notice_block = f"{html.escape(notice)}\n\n" if notice else ""
    lines = [
        f"{notice_block}⭐ <b>VIP и 🚫 Игнор чатов — {html.escape(tab_label)}</b> (стр. {cur_page + 1}/{total_pages})",
        f"<i>⭐ VIP — всегда опрашиваются и выделяются в дайджесте; 🚫 Игнор — исключаются из поллинга, дайджеста и общих сводок.</i>\n",
    ]
    buttons = [
        [
            {"text": f"{'✅ ' if tab == 'group' else ''}👥 Группы ({len(grp_items)})", "callback_data": "tg_dlgs:group:0"},
            {"text": f"{'✅ ' if tab == 'dm' else ''}👤 ЛС ({len(dm_items)})", "callback_data": "tg_dlgs:dm:0"},
        ],
        [
            {"text": f"{'✅ ' if tab == 'vip' else ''}⭐ VIP ({len(vip_items)})", "callback_data": "tg_dlgs:vip:0"},
            {"text": f"{'✅ ' if tab == 'ign' else ''}🚫 Игнор ({len(ign_items)})", "callback_data": "tg_dlgs:ign:0"},
        ],
    ]

    if not page_items:
        lines.append("<i>В этом разделе пока нет диалогов.</i>")
    else:
        for idx, it in enumerate(page_items, 1):
            did = str(it.get("dialog_id") or "")
            title = str(it.get("dialog_title") or did)[:50]
            stored = int(it.get("total_stored") or 0)
            is_vip = _dialog_in_pref_list(it, vips)
            is_ign = _dialog_in_pref_list(it, igns)
            badge = "⭐" if is_vip else ("🚫" if is_ign else "⚪")
            lines.append(f"<b>{idx}.</b> {badge} {html.escape(title)} <i>({stored:,} сообщ.)</i>")

            vip_btn_text = f"{idx}. ✅ VIP (снять)" if is_vip else f"{idx}. ⭐ В VIP"
            ign_btn_text = f"{idx}. ♻️ Из игнора" if is_ign else f"{idx}. 🚫 В игнор"
            buttons.append([
                {"text": vip_btn_text, "callback_data": f"tg_v:{did}:{tab}:{cur_page}"},
                {"text": ign_btn_text, "callback_data": f"tg_i:{did}:{tab}:{cur_page}"},
            ])

    if total_pages > 1:
        nav = []
        if cur_page > 0:
            nav.append({"text": "⬅️ Назад", "callback_data": f"tg_dlgs:{tab}:{cur_page - 1}"})
        nav.append({"text": f"📄 {cur_page + 1}/{total_pages}", "callback_data": f"tg_dlgs:{tab}:{cur_page}"})
        if cur_page + 1 < total_pages:
            nav.append({"text": "Вперёд ➡️", "callback_data": f"tg_dlgs:{tab}:{cur_page + 1}"})
        buttons.append(nav)

    buttons.append([
        {"text": "📡 Telethon", "callback_data": "ui:telethon"},
        {"text": "⬅️ Меню", "callback_data": "ui:menu"},
    ])
    return "\n".join(lines), {"inline_keyboard": buttons}


def _load_backfill_and_index_jobs(table, user_id):
    from bot_lib.config_store import _to_plain

    bf_job = None
    idx_job = None
    try:
        bf_resp = table.get_item(Key={"pk": f"TG_INBOX#{user_id}", "sk": "BACKFILL#ACTIVE"})
        bf_job = _to_plain(bf_resp.get("Item") or {}) or None
    except Exception:
        bf_job = None
    try:
        idx_resp = table.get_item(Key={"pk": f"USER#{user_id}", "sk": "INDEX_JOB#ACTIVE"})
        idx_job = _to_plain(idx_resp.get("Item") or {}) or None
    except Exception:
        idx_job = None
    return bf_job, idx_job


def _format_archive_jobs_brief(bf_job, idx_job, tz_name):
    bf_active = False
    if not bf_job:
        bf_line = "не запускался"
    else:
        st = str(bf_job.get("status") or "unknown")
        q = bf_job.get("queue") or []
        done_c = sum(1 for e in q if e.get("done"))
        tot_c = len(q)
        fetched = int(bf_job.get("total_fetched") or 0)
        if st == "running":
            bf_active = True
            cur = next((e.get("t") for e in q if not e.get("done")), "")
            bf_line = f"⏳ идёт ({done_c}/{tot_c}, {fetched:,} сообщ.{f', сейчас: {cur[:22]}' if cur else ''})"
        elif st == "paused_flood":
            bf_active = True
            fw = int(bf_job.get("flood_wait_sec") or 0)
            bf_line = f"⏸ пауза FloodWait {fw}s ({done_c}/{tot_c}, {fetched:,} сообщ.)"
        elif st == "completed":
            ts = _fmt_local_ts(bf_job.get("completed_at") or bf_job.get("updated_at"), tz_name)
            bf_line = f"✅ готов ({done_c}/{tot_c}, {fetched:,} сообщ.{f', {ts}' if ts else ''})"
        elif st == "cancelled":
            bf_line = f"⏹ отменён ({done_c}/{tot_c}, {fetched:,} сообщ.)"
        else:
            bf_line = st

    idx_active = False
    if not idx_job:
        idx_line = "не запускался"
    else:
        ist = str(idx_job.get("status") or "unknown")
        iq = idx_job.get("queue") or []
        idone = sum(1 for e in iq if e.get("done"))
        itot = len(iq)
        ch_c = int(idx_job.get("total_chunks_created") or 0)
        m_c = int(idx_job.get("total_months_created") or 0)
        if ist == "running":
            idx_active = True
            cur = next((e.get("t") for e in iq if not e.get("done")), "")
            idx_line = f"⏳ идёт ({idone}/{itot}, {ch_c} чанков{f', сейчас: {cur[:22]}' if cur else ''})"
        elif ist == "completed":
            ts = _fmt_local_ts(idx_job.get("completed_at") or idx_job.get("updated_at"), tz_name)
            idx_line = f"✅ готов ({idone}/{itot}, {ch_c} чанков, {m_c} мес.{f', {ts}' if ts else ''})"
        elif ist == "cancelled":
            idx_line = f"⏹ отменён ({ch_c} чанков)"
        else:
            idx_line = ist

    return bf_line, idx_line, bf_active, idx_active


def build_telethon_archive_panel(table, user_id, notice=""):
    """
    Панель управления автоматическим бэкфилом и выбором чатов/групп для саммари-индекса.
    """
    cfg = get_user_config(table, user_id)
    prefs = get_digest_prefs(table, user_id)
    all_items = _load_all_cursor_dialogs(table, user_id)
    tz_name = cfg.get("timezone") or "Europe/Kyiv"

    bf_job, idx_job = _load_backfill_and_index_jobs(table, user_id)
    bf_line, idx_line, bf_active, idx_active = _format_archive_jobs_brief(bf_job, idx_job, tz_name)

    inc_dms = bool(prefs.get("summary_include_dms", True))
    auto_idx = bool(prefs.get("auto_index_after_backfill", True))
    sum_dlgs = list(prefs.get("summary_dialogs") or [])
    sum_excl = list(prefs.get("summary_excluded_dialogs") or [])

    selected_items = [
        it
        for it in all_items
        if is_dialog_selected_for_summary(
            it.get("dialog_id"), it.get("dialog_type"), it.get("dialog_title"), it.get("username"), prefs
        )
    ]
    bf_done_cnt = sum(1 for it in selected_items if it.get("backfill_done"))
    indexed_cnt = sum(1 for it in selected_items if int(it.get("indexed_chunks") or 0) > 0)
    total_chunks = sum(int(it.get("indexed_chunks") or 0) for it in all_items)

    sum_labels = _resolve_pref_labels(all_items, sum_dlgs, max_items=6)
    excl_labels = _resolve_pref_labels(all_items, sum_excl, max_items=4)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""

    text = (
        f"{notice_block}"
        f"🗂 <b>Архив, бэкфил и саммари переписок</b>\n\n"
        f"• <b>📦 Бэкфил:</b> {html.escape(bf_line)}\n"
        f"• <b>🧠 Индекс саммари:</b> {html.escape(idx_line)}\n"
        f"• <b>Всего чанков в базе:</b> <code>{total_chunks}</code>\n\n"
        f"<b>Охват бэкфила и саммари:</b>\n"
        f"• <b>Все личные чаты (ЛС):</b> {'✅ ВКЛ' if inc_dms else '❌ ВЫКЛ'}\n"
        f"• <b>Выбранные группы/чаты:</b> <code>{html.escape(sum_labels)}</code>\n"
        f"• <b>Исключены из саммари:</b> <code>{html.escape(excl_labels)}</code>\n"
        f"• <b>Авто-саммари после бэкфила:</b> {'✅ ВКЛ' if auto_idx else '❌ ВЫКЛ'}\n"
        f"• <b>Итого выбрано:</b> <code>{len(selected_items)}</code> диалогов "
        f"(архив: <code>{bf_done_cnt}</code>, индекс: <code>{indexed_cnt}</code>)\n\n"
        f"<i>1) Сначала нажми «Выбрать чаты и группы» (если список пуст — «Загрузить список чатов из TG»).</i>\n"
        f"<i>2) Нажми «Запустить бэкфил» — выгрузит только новые выбранные чаты и при включённом «Авто-саммари» сам проиндексирует их.</i>"
    )

    buttons = [
        [{"text": "🗂 Выбрать чаты и группы для саммари", "callback_data": "tg_sum:group:0"}],
        [
            {"text": f"👤 Все ЛС: {'✅' if inc_dms else '❌'}", "callback_data": "tg_pref_arc:summary_include_dms"},
            {"text": f"🤖 Авто-саммари: {'✅' if auto_idx else '❌'}", "callback_data": "tg_pref_arc:auto_index_after_backfill"},
        ],
    ]

    if bf_active:
        buttons.append([
            {"text": "🔄 Обновить статус", "callback_data": "ui:tg_archive"},
            {"text": "⏹ Отменить бэкфил", "callback_data": "tg_bf:cancel"},
        ])
    else:
        bf_btn_label = "🚀 Запустить бэкфил + саммари" if auto_idx else "🚀 Запустить бэкфил"
        buttons.append([{"text": bf_btn_label, "callback_data": "tg_bf:start"}])

    if idx_active:
        buttons.append([
            {"text": "🔄 Обновить статус", "callback_data": "ui:tg_archive"},
            {"text": "⏹ Отменить индексацию", "callback_data": "tg_idx:cancel"},
        ])
    else:
        buttons.append([{"text": "🧠 Индексировать саммари сейчас", "callback_data": "tg_idx:start"}])

    buttons.append([{"text": "🔄 Загрузить список чатов из TG", "callback_data": "tg_sync:archive"}])
    buttons.append([
        {"text": "📡 Telethon", "callback_data": "ui:telethon"},
        {"text": "⬅️ Меню", "callback_data": "ui:menu"},
    ])
    return text, {"inline_keyboard": buttons}


def build_telethon_summary_picker_panel(table, user_id, filter_type="group", page=0, notice=""):
    """
    Интерактивная панель выбора чатов и групп для бэкфила и чанкового саммари-индекса.
    """
    prefs = get_digest_prefs(table, user_id)
    igns = list(prefs.get("ignored_dialogs") or [])
    inc_dms = bool(prefs.get("summary_include_dms", True))
    all_items = _load_all_cursor_dialogs(table, user_id)

    def _is_sel(it):
        return is_dialog_selected_for_summary(
            it.get("dialog_id"), it.get("dialog_type"), it.get("dialog_title"), it.get("username"), prefs
        )

    grp_items = [it for it in all_items if str(it.get("dialog_type") or "dm") in ("group", "channel")]
    dm_items = [it for it in all_items if str(it.get("dialog_type") or "dm") == "dm"]
    sel_items = [it for it in all_items if _is_sel(it)]

    tab = str(filter_type or "group").strip().lower()
    if tab not in ("group", "dm", "sel"):
        tab = "group"

    tab_map = {
        "group": ("Группы и каналы", grp_items),
        "dm": ("Личные чаты", dm_items),
        "sel": ("Выбранные для саммари", sel_items),
    }
    tab_label, filtered = tab_map[tab]

    per_page = 6
    total_pages = max(1, (len(filtered) + per_page - 1) // per_page)
    cur_page = max(0, min(int(page or 0), total_pages - 1))
    page_items = filtered[cur_page * per_page : (cur_page + 1) * per_page]

    notice_block = f"{html.escape(notice)}\n\n" if notice else ""
    dms_mode_txt = "все ЛС включены по умолчанию (можно исключать отдельные)" if inc_dms else "ручной выбор ЛС"
    lines = [
        f"{notice_block}🗂 <b>Выбор для бэкфила и саммари — {html.escape(tab_label)}</b> (стр. {cur_page + 1}/{total_pages})",
        f"<i>Режим ЛС: {html.escape(dms_mode_txt)}. Нажимай на чат, чтобы включить/выключить.</i>\n",
    ]

    buttons = [
        [
            {"text": f"{'✅ ' if tab == 'group' else ''}👥 Группы ({len(grp_items)})", "callback_data": "tg_sum:group:0"},
            {"text": f"{'✅ ' if tab == 'dm' else ''}👤 ЛС ({len(dm_items)})", "callback_data": "tg_sum:dm:0"},
            {"text": f"{'✅ ' if tab == 'sel' else ''}📌 Выбрано ({len(sel_items)})", "callback_data": "tg_sum:sel:0"},
        ]
    ]

    if not page_items:
        if not all_items:
            lines.append("<i>Список чатов пока пуст — нажми кнопку ниже, чтобы быстро загрузить диалоги из Telegram.</i>")
        else:
            lines.append("<i>В этом разделе пока нет диалогов.</i>")
    else:
        for idx, it in enumerate(page_items, 1):
            did = str(it.get("dialog_id") or "")
            title = str(it.get("dialog_title") or did)[:46]
            stored = int(it.get("total_stored") or 0)
            chunks = int(it.get("indexed_chunks") or 0)
            bf_done = bool(it.get("backfill_done"))
            is_ign = _dialog_in_pref_list(it, igns)
            is_sel = _is_sel(it)

            badge = "🚫" if is_ign else ("✅" if is_sel else "⚪")
            meta_parts = [f"{stored:,} сообщ."]
            if chunks > 0:
                meta_parts.append(f"{chunks} чанков")
            elif bf_done:
                meta_parts.append("архив")
            lines.append(f"<b>{idx}.</b> {badge} {html.escape(title)} <i>({' · '.join(meta_parts)})</i>")

            btn_txt = f"{idx}. ✅ Убрать: {title[:22]}" if is_sel else f"{idx}. ➕ Выбрать: {title[:22]}"
            buttons.append([{"text": btn_txt, "callback_data": f"tg_s:{did}:{tab}:{cur_page}"}])

    if total_pages > 1:
        nav = []
        if cur_page > 0:
            nav.append({"text": "⬅️ Назад", "callback_data": f"tg_sum:{tab}:{cur_page - 1}"})
        nav.append({"text": f"📄 {cur_page + 1}/{total_pages}", "callback_data": f"tg_sum:{tab}:{cur_page}"})
        if cur_page + 1 < total_pages:
            nav.append({"text": "Вперёд ➡️", "callback_data": f"tg_sum:{tab}:{cur_page + 1}"})
        buttons.append(nav)

    buttons.append([{"text": "🔄 Загрузить список чатов из TG", "callback_data": f"tg_sync:{tab}"}])
    buttons.append([
        {"text": "🗂 Архив и бэкфил", "callback_data": "ui:tg_archive"},
        {"text": "📡 Telethon", "callback_data": "ui:telethon"},
    ])
    return "\n".join(lines), {"inline_keyboard": buttons}


def build_telethon_panel(table, user_id, notice=""):
    cfg = get_user_config(table, user_id)
    prefs = get_digest_prefs(table, user_id)
    all_items = _load_all_cursor_dialogs(table, user_id)
    total_dlgs = len(all_items)
    total_msgs = sum(int(it.get("total_stored") or 0) for it in all_items)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""

    # Проверяем реальный статус EventBridge-расписания telethon-poll
    poll_label = str(cfg["telethon_poll_interval"])
    try:
        evs = list_user_events(table, user_id)
        poll_ev = next((e for e in evs if str(e.get("event_id") or "") == TELETHON_POLL_EVENT_ID), None)
        if not poll_ev:
            poll_label = "не настроен (включи в ⏱ Интервал)"
        elif not poll_ev.get("enabled"):
            poll_label = "выкл"
        else:
            poll_label = str(poll_ev.get("schedule_expr") or poll_ev.get("schedule") or poll_label)
    except Exception:
        pass

    dms_s = "✅" if prefs.get("include_dms", True) else "❌"
    grp_s = "✅" if prefs.get("include_groups", True) else "❌"
    chn_s = "✅" if prefs.get("include_channels", False) else "❌"
    vips = _resolve_pref_labels(all_items, prefs.get("vip_dialogs") or [], max_items=6)
    igns = _resolve_pref_labels(all_items, prefs.get("ignored_dialogs") or [], max_items=6)

    bf_job, idx_job = _load_backfill_and_index_jobs(table, user_id)
    bf_line, idx_line, _, _ = _format_archive_jobs_brief(bf_job, idx_job, cfg.get("timezone") or "Europe/Kyiv")
    selected_cnt = sum(
        1
        for it in all_items
        if is_dialog_selected_for_summary(
            it.get("dialog_id"), it.get("dialog_type"), it.get("dialog_title"), it.get("username"), prefs
        )
    )

    text = (
        f"{notice_block}"
        f"📡 <b>Telethon Userbot &amp; Архив переписок</b>\n\n"
        f"• <b>Интервал поллинга:</b> <code>{html.escape(poll_label)}</code> (тихий, логи в CloudWatch)\n"
        f"• <b>В архиве:</b> <code>{total_dlgs}</code> диалогов (<code>{total_msgs:,}</code> сообщ.) | Cooldown: <code>{cfg['telethon_cooldown_sec']}s</code>\n"
        f"• <b>Фильтры поллинга:</b> ЛС {dms_s} | Группы {grp_s} | Каналы {chn_s}\n"
        f"• <b>⭐ VIP:</b> <code>{html.escape(vips)}</code>\n"
        f"• <b>🚫 Игнор:</b> <code>{html.escape(igns)}</code>\n"
        f"• <b>🗂 Саммари ({selected_cnt} диалогов):</b> бэкфил — {html.escape(bf_line)} | индекс — {html.escape(idx_line)}\n\n"
        f"<i>Управляй архивом и выбором чатов кнопками ниже или командами <code>/telethon archive</code>, <code>/telethon vip Имя</code>, <code>/telethon ignore Имя</code>.</i>"
    )
    kb = {
        "inline_keyboard": [
            [{"text": "🗂 Архив, бэкфил и саммари", "callback_data": "ui:tg_archive"}],
            [{"text": "⭐ VIP / 🚫 Игнор групп и чатов", "callback_data": "tg_dlgs:group:0"}],
            [{"text": "🔑 Подключить с телефона (ссылка)", "callback_data": "auth_link:telethon"}],
            [
                {"text": f"ЛС {dms_s}", "callback_data": "tg_pref:include_dms"},
                {"text": f"Группы {grp_s}", "callback_data": "tg_pref:include_groups"},
                {"text": f"Каналы {chn_s}", "callback_data": "tg_pref:include_channels"},
            ],
            [
                {"text": "▶️ Подтянуть сейчас (тихо)", "callback_data": f"ev_run:{TELETHON_POLL_EVENT_ID}"},
                {"text": "⏱ Интервал", "callback_data": "ui:events"},
            ],
            [{"text": "⬅️ Меню", "callback_data": "ui:menu"}],
        ]
    }
    return text, kb


def _fmt_digest_schedule(table, user_id, tz_name):
    """Возвращает (human_label, raw_expr, enabled) для расписания EventBridge event_id='digest'."""
    try:
        evs = list_user_events(table, user_id)
        ev = next((e for e in evs if str(e.get("event_id") or "") == "digest"), None)
    except Exception:
        ev = None
    if not ev:
        return "не задано (настрой кнопкой «⏰ Время сводки»)", "", False
    expr = str(ev.get("schedule_expr") or ev.get("schedule") or "").strip()
    if not ev.get("enabled"):
        return f"выкл ({expr or '—'})", expr, False
    m = __import__("re").fullmatch(r"cron\(\s*(\d{1,2})\s+([\d,]+)\s+\*\s+\*\s+\?\s+\*\s*\)", expr, flags=__import__("re").IGNORECASE)
    if m:
        mm = int(m.group(1))
        hours = [int(h) for h in m.group(2).split(",") if h.isdigit()]
        if hours:
            times_str = ", ".join(f"{h:02d}:{mm:02d}" for h in hours)
            return f"ежедневно в {times_str} ({tz_name})", expr, True
    return f"{expr} ({tz_name})", expr, True


def build_digest_time_panel(table, user_id, notice=""):
    """Интерактивная панель выбора времени ежедневной сводки (EventBridge Scheduler)."""
    cfg = get_user_config(table, user_id)
    tz_name = cfg.get("timezone") or "Europe/Kyiv"
    sched_label, _, sched_on = _fmt_digest_schedule(table, user_id, tz_name)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""

    text = (
        f"{notice_block}"
        f"⏰ <b>Время плановой сводки</b>\n\n"
        f"• <b>Текущее расписание:</b> <code>{html.escape(sched_label)}</code>\n"
        f"• <b>Часовой пояс:</b> <code>{html.escape(tz_name)}</code> <i>(сменить: <code>/events tz ...</code>)</i>\n\n"
        f"<i>Выбери готовое время кнопкой ниже или задай любое точное время командой:</i>\n"
        f"• <code>/digest time 09:00</code> — каждый день в 09:00\n"
        f"• <code>/digest time 08:30</code> — в 08:30\n"
        f"• <code>/digest time 09:00,20:00</code> — утром и вечером\n"
        f"• <code>/digest time off</code> — выключить по времени"
    )
    kb = {
        "inline_keyboard": [
            [
                {"text": "🌅 08:00", "callback_data": "dg_time:08:00"},
                {"text": "☀️ 09:00", "callback_data": "dg_time:09:00"},
                {"text": "🕙 10:00", "callback_data": "dg_time:10:00"},
            ],
            [
                {"text": "🕛 12:00", "callback_data": "dg_time:12:00"},
                {"text": "🌆 19:00", "callback_data": "dg_time:19:00"},
                {"text": "🌙 21:00", "callback_data": "dg_time:21:00"},
            ],
            [
                {"text": "🌅+🌙 09:00 и 20:00", "callback_data": "dg_time:09:00,20:00"},
                {"text": "🌅+🌙 08:00 и 21:00", "callback_data": "dg_time:08:00,21:00"},
            ],
            [
                {"text": "⏸ Выключить по времени" if sched_on else "⏸ Выключено", "callback_data": "dg_time:off"},
            ],
            [
                {"text": "⬅️ Дайджест", "callback_data": "ui:digest"},
                {"text": "⬅️ Меню", "callback_data": "ui:menu"},
            ],
        ]
    }
    return text, kb


def build_digest_panel(table, user_id, notice=""):
    cfg = get_user_config(table, user_id)
    prefs = get_digest_prefs(table, user_id)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""
    mode = prefs.get("digest_mode", "scheduled")
    proact = "✅ ВКЛ" if prefs.get("proactive_enabled", True) else "❌ ВЫКЛ"
    gcal_s = "✅" if prefs.get("include_google_calendar", True) else "❌"
    gmail_s = "✅" if prefs.get("include_google_gmail", True) else "❌"
    vip_cnt = len(prefs.get("vip_dialogs") or [])
    ign_cnt = len(prefs.get("ignored_dialogs") or [])
    scope = str(prefs.get("proactive_scope") or "all").strip().lower()
    scope_labels = {
        "all": "Все (кроме игнора)",
        "dms_and_vip": "Только ЛС + VIP",
        "vip_only": "Только VIP",
    }
    scope_label = scope_labels.get(scope, scope_labels["all"])
    next_scope = {"all": "dms_and_vip", "dms_and_vip": "vip_only", "vip_only": "all"}.get(scope, "dms_and_vip")
    rules_txt = str(prefs.get("custom_instructions") or "").strip()
    rules_preview = html.escape(rules_txt[:120]) if rules_txt else "<i>стандартные (дедлайны, встречи, вопросы)</i>"
    cursor_raw = str(prefs.get("last_digest_at") or "").strip()
    tz_name = cfg.get("timezone") or "Europe/Kyiv"
    cursor_local = _fmt_local_ts(cursor_raw, tz_name, include_seconds=True)
    cursor_short = f"<code>{html.escape(cursor_local)}</code>" if cursor_local else "<i>ещё не задан</i>"
    sched_label, _, _ = _fmt_digest_schedule(table, user_id, tz_name)

    text = (
        f"{notice_block}"
        f"📰 <b>Персонализированные дайджесты и проактивность</b>\n\n"
        f"• <b>Статус:</b> {'🟢 ВКЛ' if prefs.get('enabled', True) else '⏸ ВЫКЛ'}\n"
        f"• <b>Режим доставки:</b> <code>{html.escape(mode)}</code>\n"
        f"  <i>scheduled — по расписанию | after_poll — инкрементально после новых входящих | on_demand — по запросу</i>\n"
        f"• <b>⏰ Время сводки:</b> <code>{html.escape(sched_label)}</code>\n"
        f"• <b>Охват after_poll:</b> <code>{html.escape(scope_label)}</code>\n"
        f"• <b>Курсор (last_digest_at):</b> {cursor_short}\n"
        f"• <b>Google в сводке:</b> 📅 Calendar+Tasks {gcal_s} | ✉️ Gmail {gmail_s}\n"
        f"• <b>Тихие часы:</b> <code>{html.escape(str(prefs.get('quiet_hours') or 'выкл'))}</code>\n"
        f"• <b>Проактивные действия:</b> {proact}\n"
        f"• <b>Фильтры чатов:</b> ⭐ VIP: <code>{vip_cnt}</code> | 🚫 Игнор: <code>{ign_cnt}</code>\n"
        f"• <b>Правила реакции:</b> {rules_preview}\n"
        f"• <b>Стиль:</b> {html.escape(str(prefs.get('digest_style') or ''))[:100]}\n\n"
        f"<i>Команды:</i>\n"
        f"<code>/digest time 09:00</code> | <code>/digest time 09:00,20:00</code> | <code>/digest time off</code>\n"
        f"<code>/digest rules дедлайны, встречи, оплаты и прямые вопросы</code>\n"
        f"<code>/digest quiet 23:00-08:00</code> | <code>/digest style ...</code> | <code>/digest reset</code>"
    )
    kb = {
        "inline_keyboard": [
            [
                {"text": f"{'✅ ' if mode == 'scheduled' else ''}По расписанию", "callback_data": "dg_mode:scheduled"},
                {"text": f"{'✅ ' if mode == 'on_demand' else ''}По запросу", "callback_data": "dg_mode:on_demand"},
            ],
            [
                {"text": f"{'✅ ' if mode == 'after_poll' else ''}После поллинга", "callback_data": "dg_mode:after_poll"},
                {"text": f"Проактивность: {proact}", "callback_data": "dg_toggle:proactive"},
            ],
            [
                {"text": "⏰ Задать время сводки", "callback_data": "ui:dg_time"},
            ],
            [
                {"text": f"📅 Cal+Tasks {gcal_s}", "callback_data": "dg_toggle:gcal"},
                {"text": f"✉️ Gmail {gmail_s}", "callback_data": "dg_toggle:gmail"},
            ],
            [
                {"text": f"🎯 Охват: {scope_label}", "callback_data": f"dg_scope:{next_scope}"},
            ],
            [{"text": "⭐ VIP / 🚫 Игнор групп и чатов", "callback_data": "tg_dlgs:group:0"}],
            [
                {"text": "📰 Собрать сводку сейчас", "callback_data": "ev_run:digest"},
                {"text": "⬅️ Меню", "callback_data": "ui:menu"},
            ],
        ]
    }
    return text, kb


def build_google_panel(user_id, get_secret_fn, notice=""):
    st = get_google_status(user_id, get_secret_fn)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""
    conn = "🟢 Подключён" if st["connected"] else "⚪ Не подключён"
    email = st.get("email") or "—"
    scopes_cnt = len(st.get("scopes") or [])

    text = (
        f"{notice_block}"
        f"🌐 <b>Интеграция Google APIs</b>\n\n"
        f"• <b>Статус:</b> {conn}\n"
        f"• <b>Аккаунт:</b> <code>{html.escape(email)}</code>\n"
        f"• <b>Выдано scopes:</b> <code>{scopes_cnt}</code>\n"
        f"• <b>Сервисы:</b> Gmail, Calendar, Drive, Docs, Sheets, Tasks + любой <code>*.googleapis.com</code>\n"
        f"• <b>SSM токен:</b> <code>{html.escape(st['user_ssm_param'])}</code>\n\n"
        f"<i>Нажми кнопку ниже — получишь одноразовую ссылку для входа в Google прямо с телефона (секрет ляжет напрямую в AWS SSM).</i>"
    )
    kb = {
        "inline_keyboard": [
            [{"text": "🔗 Подключить Google с телефона", "callback_data": "auth_link:google"}],
            [
                {"text": "🔄 Проверить статус", "callback_data": "ui:google"},
                {"text": "⬅️ Меню", "callback_data": "ui:menu"},
            ],
        ]
    }
    return text, kb


def build_mcp_panel(table, user_id, notice=""):
    servers = list_mcp_servers(table, user_id)
    notice_block = f"{html.escape(notice)}\n\n" if notice else ""

    lines = [f"{notice_block}🔌 <b>Кастомные MCP / REST серверы</b>\n"]
    buttons = []
    if not servers:
        lines.append("<i>Пока нет подключённых MCP-серверов.</i>")
    else:
        for s in servers[:8]:
            sid = s["server_id"]
            st_icon = "🟢" if s.get("enabled") else "⏸"
            visible = filter_visible_tools(s, s.get("cached_tools") or [])
            denied = (s.get("permissions") or {}).get("denied_tools") or []
            lines.append(
                f"{st_icon} <code>{html.escape(sid)}</code> ({html.escape(str(s.get('protocol')))}) — "
                f"тулов: {len(visible)}, запрещено: {len(denied)}"
            )
            buttons.append([
                {
                    "text": f"{'⏸ Выкл' if s.get('enabled') else '▶️ Вкл'} {sid[:12]}",
                    "callback_data": f"mcp_toggle:{sid}:{'0' if s.get('enabled') else '1'}",
                },
                {"text": "🔄 Tools", "callback_data": f"mcp_refresh:{sid}"},
                {"text": "🗑", "callback_data": f"mcp_del:{sid}"},
            ])

    lines.append(
        "\n<i>Добавить сервер: отправь <code>/mcp add {JSON}</code> или просто опиши API агенту в чате "
        "(секрет кладётся в SSM <code>/local-cloud-bot/mcp/user-" + str(user_id) + "/&lt;id&gt;</code>).</i>"
    )
    buttons.append([
        {"text": "🔄 Обновить", "callback_data": "ui:mcp"},
        {"text": "⬅️ Меню", "callback_data": "ui:menu"},
    ])
    return "\n".join(lines), {"inline_keyboard": buttons}

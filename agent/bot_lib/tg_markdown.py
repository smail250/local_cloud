"""
Конвертер Markdown (вывод LLM) -> нативный Telegram HTML (`parse_mode="HTML"`)
с поддержкой:
  - Блоков кода (```lang ... ```) -> <pre><code class="language-...">
  - Markdown-таблиц (| A | B |) -> выровненная monospace-таблица <pre> для компактных таблиц
    или структурированные карточки <b>Колонка:</b> значение для широких/ссылочных таблиц
  - Инлайн-кода (`code`) -> <code>
  - Заголовков (# .. ######) -> <b>Заголовок</b>
  - Цитат (> ...) -> <blockquote> / <blockquote expandable> (для длинных цитат)
  - Списков (- / * / • / - [x] / - [ ]) -> • / ☑ / ☐
  - Горизонтальных разделителей (--- / ***) -> ──────────
  - Ссылок [текст](https://...) -> <a href="...">текст</a> (только http/https/tg/mailto)
  - Жирного (**text** / __text__), курсива (*text* / _text_), жирного курсива (***text***),
    зачёркнутого (~~text~~), спойлера (||text||) и подчёркнутого (++text++)
  - Умной разбивки длинных ответов (>3900 символов) на чанки без разрыва HTML-тегов.
"""
import html
import re

MAX_TG_CHUNK_CHARS = 3850

_SAFE_LINK_SCHEMES = ("http://", "https://", "tg://", "mailto:")
_TABLE_SEP_RE = re.compile(r"^\s*\|?(?:\s*:?-{2,}:?\s*\|)+\s*:?-{2,}:?\s*\|?\s*$")
_FENCE_RE = re.compile(r"```([A-Za-z0-9_+#.-]*)\s*\n(.*?)```", flags=re.DOTALL)


def _escape_html(text):
    return html.escape(str(text or ""), quote=False)


def _escape_attr(url):
    return html.escape(str(url or ""), quote=True)


def _split_table_row(line):
    s = line.strip()
    if s.startswith("|"):
        s = s[1:]
    if s.endswith("|"):
        s = s[:-1]
    return [cell.strip() for cell in s.split("|")]


def _strip_md_inline_for_pre(cell):
    """Убирает маркдаун-разметку в ячейке для ровного выравнивания внутри <pre>."""
    s = str(cell or "").strip()
    s = re.sub(r"<br\s*/?>", "; ", s, flags=re.IGNORECASE)
    s = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r"\1", s)
    s = re.sub(r"\*\*\*(.+?)\*\*\*", r"\1", s)
    s = re.sub(r"\*\*(.+?)\*\*", r"\1", s)
    s = re.sub(r"__(.+?)__", r"\1", s)
    s = re.sub(r"~~(.+?)~~", r"\1", s)
    s = re.sub(r"`([^`]+)`", r"\1", s)
    s = re.sub(r"(?<!\w)\*(.+?)\*(?!\w)", r"\1", s)
    return s.strip()


def _format_inline(text, placeholders):
    """Конвертирует инлайн-разметку Markdown в валидный Telegram HTML."""
    if not text:
        return ""

    local_tokens = {}

    def _stash(html_fragment):
        key = f"\x00INL{len(local_tokens)}\x00"
        local_tokens[key] = html_fragment
        return key

    s = text

    # 1) Инлайн-код (`...`) — прячем до любого форматирования, чтобы _ и * внутри кода не трогались
    def _repl_code(m):
        return _stash(f"<code>{_escape_html(m.group(1))}</code>")

    s = re.sub(r"`([^`\n]+)`", _repl_code, s)

    # 2) Ссылки [label](url)
    def _repl_link(m):
        label_raw = m.group(1).strip()
        url_raw = m.group(2).strip()
        if not url_raw.lower().startswith(_SAFE_LINK_SCHEMES):
            return _stash(_escape_html(m.group(0)))
        label_html = _format_inline(label_raw, placeholders)
        return _stash(f'<a href="{_escape_attr(url_raw)}">{label_html}</a>')

    s = re.sub(r"\[([^\]\n]+)\]\(([^)\s]+)\)", _repl_link, s)

    # 3) Экранируем весь оставшийся сырой HTML (<, >, &), сохраняя наши маркеры \x00...
    s = _escape_html(s)

    # 4) Спойлер ||text||
    s = re.sub(r"\|\|([^\n|]+?)\|\|", lambda m: f"<tg-spoiler>{m.group(1)}</tg-spoiler>", s)

    # 5) Зачёркнутый ~~text~~
    s = re.sub(r"~~([^\n~]+?)~~", lambda m: f"<s>{m.group(1)}</s>", s)

    # 6) Подчёркнутый ++text++
    s = re.sub(r"\+\+([^\n+]+?)\+\+", lambda m: f"<u>{m.group(1)}</u>", s)

    # 7) Жирный + курсив ***text*** / ___text___
    s = re.sub(r"\*\*\*([^\n*]+?)\*\*\*", lambda m: f"<b><i>{m.group(1)}</i></b>", s)
    s = re.sub(r"(?<!\w)___([^\n_]+?)___(?!\w)", lambda m: f"<b><i>{m.group(1)}</i></b>", s)

    # 8) Жирный **text** / __text__ (поддерживает кириллицу, эмодзи, @упоминания, кавычки)
    s = re.sub(r"\*\*(?!\s)(.+?)(?<!\s)\*\*", lambda m: f"<b>{m.group(1)}</b>", s)
    s = re.sub(r"(?<!\w)__(?!\s)([^\n_]+?)(?<!\s)__(?!\w)", lambda m: f"<b>{m.group(1)}</b>", s)

    # 9) Курсив *text* / _text_ (защита от snake_case и математического 2 * 3)
    s = re.sub(r"(?<!\*)\*(?!\s)([^\n*]+?)(?<!\s)\*(?!\*)", lambda m: f"<i>{m.group(1)}</i>", s)
    s = re.sub(r"(?<!\w)_(?!\s)([^\n_]+?)(?<!\s)_(?!\w)", lambda m: f"<i>{m.group(1)}</i>", s)

    # Возвращаем спрятанные инлайн-токены
    for key, val in local_tokens.items():
        s = s.replace(key, val)
    return s


def _render_markdown_table(table_lines, placeholders):
    """
    Рендерит Markdown-таблицу нативно для Telegram:
      - Компактная таблица (<=5 колонок, макс. ячейка <=32 симв., без ссылок) -> ровная таблица в <pre>
      - Широкая или со ссылками -> читаемые мобильные карточки с жирными заголовками колонок.
    """
    headers = _split_table_row(table_lines[0])
    rows = [_split_table_row(ln) for ln in table_lines[2:] if ln.strip()]
    if not headers:
        return "\n".join(_escape_html(ln) for ln in table_lines)

    col_count = max(len(headers), max((len(r) for r in rows), default=0))
    headers = headers + [""] * (col_count - len(headers))
    norm_rows = [r + [""] * (col_count - len(r)) for r in rows]

    has_links = any("](" in cell for r in [headers] + norm_rows for cell in r)
    plain_headers = [_strip_md_inline_for_pre(h) for h in headers]
    plain_rows = [[_strip_md_inline_for_pre(c) for c in r] for r in norm_rows]

    widths = [len(plain_headers[i]) for i in range(col_count)]
    for r in plain_rows:
        for i in range(col_count):
            widths[i] = max(widths[i], len(r[i]))

    max_cell = max(widths) if widths else 0
    total_width = sum(widths) + 3 * max(0, col_count - 1)

    if not has_links and col_count <= 5 and max_cell <= 32 and total_width <= 68:
        hdr_line = " │ ".join(plain_headers[i].ljust(widths[i]) for i in range(col_count)).rstrip()
        sep_line = "─┼─".join("─" * max(1, widths[i]) for i in range(col_count))
        body_lines = [
            " │ ".join(r[i].ljust(widths[i]) for i in range(col_count)).rstrip()
            for r in plain_rows
        ]
        table_text = "\n".join([hdr_line, sep_line] + body_lines)
        return f"<pre>{_escape_html(table_text)}</pre>"

    # Широкая таблица или с ссылками -> структурированные мобильные карточки
    cards = []
    for r in norm_rows:
        card_lines = []
        for i in range(col_count):
            val = re.sub(r"<br\s*/?>", "; ", r[i].strip(), flags=re.IGNORECASE)
            if not val:
                continue
            h_label = plain_headers[i] or f"Поле {i + 1}"
            val_html = _format_inline(val, placeholders)
            if i == 0:
                if h_label.lower() in ("#", "№", "название", "чат", "имя", "параметр"):
                    clean_title = re.sub(r"</?b>", "", val_html)
                    card_lines.append(f"• <b>{clean_title}</b>")
                else:
                    card_lines.append(f"<b>{_escape_html(h_label)}:</b> {val_html}")
            else:
                card_lines.append(f"  <b>{_escape_html(h_label)}:</b> {val_html}")
        if card_lines:
            cards.append("\n".join(card_lines))
    return "\n\n".join(cards) if cards else ""


def markdown_to_telegram_html(text):
    """Конвертирует произвольный Markdown от LLM в безопасный нативный Telegram HTML."""
    raw = str(text or "")
    if not raw.strip():
        return raw

    placeholders = {}

    def _stash_block(html_block):
        key = f"\x00BLK{len(placeholders)}\x00"
        placeholders[key] = html_block
        return key

    # 1) Выносим fenced code blocks ```lang\n...\n``` в плейсхолдеры (ничего внутри не парсим!)
    def _repl_fence(m):
        lang = (m.group(1) or "").strip()
        code = m.group(2)
        if code.endswith("\n"):
            code = code[:-1]
        esc_code = _escape_html(code)
        if lang:
            block = f'<pre><code class="language-{_escape_attr(lang)}">{esc_code}</code></pre>'
        else:
            block = f"<pre>{esc_code}</pre>"
        return f"\n{_stash_block(block)}\n"

    processed = _FENCE_RE.sub(_repl_fence, raw)

    # 2) Построчный разбор блочных конструкций (таблицы, цитаты, заголовки, списки, разделители)
    lines = processed.split("\n")
    out_lines = []
    i = 0
    n = len(lines)

    while i < n:
        line = lines[i]
        stripped = line.strip()

        # Плейсхолдер блока кода
        if stripped in placeholders:
            out_lines.append(placeholders[stripped])
            i += 1
            continue

        # Markdown-таблица: строка с '|' + следующая строка-разделитель |---|---|
        if (
            "|" in line
            and i + 1 < n
            and _TABLE_SEP_RE.match(lines[i + 1])
        ):
            tbl_lines = [line, lines[i + 1]]
            i += 2
            while i < n and "|" in lines[i] and lines[i].strip():
                tbl_lines.append(lines[i])
                i += 1
            out_lines.append(_render_markdown_table(tbl_lines, placeholders))
            continue

        # Блочная цитата (> ...) — склеиваем подряд идущие строки в один <blockquote>
        if re.match(r"^\s*>\s?", line):
            q_lines = []
            while i < n and re.match(r"^\s*>\s?", lines[i]):
                q_lines.append(re.sub(r"^\s*>\s?", "", lines[i]))
                i += 1
            q_body = "\n".join(_format_inline(ql, placeholders) for ql in q_lines).strip()
            if len(q_lines) >= 6 or len(q_body) >= 350:
                out_lines.append(f"<blockquote expandable>{q_body}</blockquote>")
            else:
                out_lines.append(f"<blockquote>{q_body}</blockquote>")
            continue

        # Горизонтальный разделитель (--- / *** / ___)
        if re.fullmatch(r"\s*(?:[-*_]\s*){3,}", line):
            out_lines.append("──────────")
            i += 1
            continue

        # Заголовки (# .. ######)
        h_match = re.match(r"^\s{0,3}(#{1,6})\s+(.+?)\s*#*\s*$", line)
        if h_match:
            title_raw = h_match.group(2).strip()
            title_html = re.sub(r"</?b>", "", _format_inline(title_raw, placeholders))
            out_lines.append(f"<b>{title_html}</b>")
            i += 1
            continue

        # Чеклисты (- [x] / - [ ])
        chk_match = re.match(r"^(\s*)[-*+]\s+\[([ xX])\]\s+(.*)$", line)
        if chk_match:
            indent = "  " if len(chk_match.group(1)) >= 2 else ""
            box = "☑" if chk_match.group(2).lower() == "x" else "☐"
            out_lines.append(f"{indent}{box} {_format_inline(chk_match.group(3), placeholders)}")
            i += 1
            continue

        # Маркированные списки (- / *)
        bul_match = re.match(r"^(\s*)[-*]\s+(.*)$", line)
        if bul_match:
            depth = len(bul_match.group(1))
            prefix = "  ◦ " if depth >= 2 else "• "
            out_lines.append(f"{prefix}{_format_inline(bul_match.group(2), placeholders)}")
            i += 1
            continue

        # Обычная строка
        out_lines.append(_format_inline(line, placeholders))
        i += 1

    result = "\n".join(out_lines)
    # На случай если плейсхолдер оказался внутри строки
    for key, val in placeholders.items():
        if key in result:
            result = result.replace(key, val)
    # Убираем лишние >2 пустых строк подряд
    result = re.sub(r"\n{3,}", "\n\n", result).strip()
    return result


def split_markdown_chunks(text, max_chunk_chars=3400):
    """
    Разбивает длинный Markdown-текст на безопасные части (не разрывая блоки ```...``` и таблицы),
    чтобы после конвертации в HTML каждая часть гарантированно влезала в 4096 символов Telegram.
    """
    raw = str(text or "")
    if len(raw) <= max_chunk_chars:
        return [raw]

    chunks = []
    lines = raw.split("\n")
    buf = []
    buf_len = 0
    in_fence = False
    fence_header = "```"
    table_header = None  # tuple (header_line, sep_line) while inside a Markdown table

    def _flush():
        nonlocal buf, buf_len
        if buf:
            part = "\n".join(buf).strip()
            if part:
                chunks.append(part)
            buf = []
            buf_len = 0

    idx = 0
    total_lines = len(lines)
    while idx < total_lines:
        line = lines[idx]
        if line.strip().startswith("```"):
            if not in_fence:
                in_fence = True
                fence_header = line.strip()
            else:
                in_fence = False
                fence_header = "```"
            table_header = None
        elif not in_fence:
            if (
                table_header is None
                and "|" in line
                and idx + 1 < total_lines
                and _TABLE_SEP_RE.match(lines[idx + 1])
            ):
                table_header = (line, lines[idx + 1])
                # Если начало таблицы не поместится вместе с накопленным буфером — начнём с нового чанка
                if buf and (buf_len + len(line) + len(lines[idx + 1]) + 2 > max_chunk_chars - 200):
                    _flush()
            elif table_header is not None and ("|" not in line or not line.strip()):
                table_header = None

        add_len = len(line) + 1
        # Если одна строка сама длиннее лимита — режем её кусками
        if not buf and add_len > max_chunk_chars:
            for pos in range(0, len(line), max_chunk_chars):
                chunks.append(line[pos : pos + max_chunk_chars])
            idx += 1
            continue

        if buf and (buf_len + add_len > max_chunk_chars):
            if in_fence:
                if buf_len + add_len > max_chunk_chars + 400:
                    buf.append("```")
                    _flush()
                    buf.append(fence_header)
                    buf_len = len(fence_header) + 1
            elif table_header is not None:
                # Разрыв внутри большой таблицы: переносим шапку + разделитель в новый чанк
                _flush()
                if line != table_header[0] and line != table_header[1]:
                    buf.extend([table_header[0], table_header[1]])
                    buf_len = len(table_header[0]) + len(table_header[1]) + 2
            else:
                _flush()

        buf.append(line)
        buf_len += add_len
        idx += 1

    _flush()
    return chunks or [raw[:max_chunk_chars]]


def prepare_telegram_html_chunks(text, max_html_chars=MAX_TG_CHUNK_CHARS):
    """
    Готовит список пар `(html_chunk, plain_fallback_chunk)` для безопасной отправки в Telegram.
    Если HTML-версия одной части всё же превышает 4000 символов (из-за тегов), разбивает её мельче.
    """
    raw = str(text or "")
    if not raw.strip():
        return [("", "")]

    raw_chunks = split_markdown_chunks(raw, max_chunk_chars=3200)
    final_pairs = []
    for rc in raw_chunks:
        rendered = markdown_to_telegram_html(rc)
        if len(rendered) <= max_html_chars:
            final_pairs.append((rendered, rc[:4000]))
        else:
            # Переразбиваем более мелкими кусками, чтобы HTML гарантированно влез без обрезки тегов
            for sub in split_markdown_chunks(rc, max_chunk_chars=1800):
                sub_html = markdown_to_telegram_html(sub)
                if len(sub_html) <= 4050:
                    final_pairs.append((sub_html, sub[:4000]))
                else:
                    final_pairs.append((None, sub[:4000]))
    return final_pairs or [(_escape_html(raw[:4000]), raw[:4000])]

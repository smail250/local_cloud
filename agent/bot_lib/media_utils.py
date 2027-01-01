"""
Модуль мультимодальной обработки медиа (изображения и видео) для Telegram Bot API + OpenRouter.

Возможности:
  1. Извлекает вложения из Telegram message: photo, document (image/*, video/*), video, video_note, animation, static sticker.
  2. Скачивает файлы через Telegram Bot API (getFile -> /file/bot<token>/<path>) с жёстким лимитом размера (по умолчанию 15 MB).
  3. Формирует OpenRouter Chat Completions content parts:
       - изображения -> {"type": "image_url", "image_url": {"url": "data:<mime>;base64,..."}}
       - видео       -> {"type": "video_url", "video_url": {"url": "data:<mime>;base64,..."}}
  4. Автоматический fallback для видео: если провайдер текущей модели OpenRouter возвращает HTTP 400/404/422
     на video_url (например, модель поддерживает только text+image), автоматически извлекает ключевые кадры
     через ffmpeg (если доступен, напр. в ECS) либо использует Telegram thumbnail как image_url и повторяет запрос.
  5. Безопасный подсчёт текстовых символов в мультимодальных сообщениях (без раздувания токенов от длины base64).
"""
import base64
import json
import os
import shutil
import subprocess
import tempfile
import urllib.error
import urllib.request
from pathlib import Path

from bot_lib.config_store import log_structured

DEFAULT_MAX_MEDIA_BYTES = 15 * 1024 * 1024  # 15 MB (Telegram Bot API getFile max = 20 MB)
DEFAULT_MAX_IMAGE_BYTES = 10 * 1024 * 1024  # 10 MB

SUPPORTED_IMAGE_MIMES = {
    "image/jpeg",
    "image/jpg",
    "image/png",
    "image/webp",
    "image/gif",
}

SUPPORTED_VIDEO_MIMES = {
    "video/mp4",
    "video/mpeg",
    "video/quicktime",
    "video/mov",
    "video/webm",
}


def _normalize_mime(mime, fallback):
    m = (mime or "").strip().lower().split(";", 1)[0]
    if m == "image/jpg":
        return "image/jpeg"
    if m == "video/quicktime":
        return "video/mov"
    return m or fallback


def extract_telegram_media(message):
    """
    Извлекает список метаданных медиавложений из Telegram Message.
    Возвращает list[dict] без сырых байтов (безопасно для сохранения в DynamoDB!).
    """
    if not isinstance(message, dict):
        return []

    attachments = []

    # 1) Фото (массив PhotoSize от мелкого к крупному -> берём лучшее <= 10 MB)
    photos = message.get("photo")
    if isinstance(photos, list) and photos:
        chosen = None
        for p in reversed(photos):
            fsize = int(p.get("file_size") or 0)
            if fsize == 0 or fsize <= DEFAULT_MAX_IMAGE_BYTES:
                chosen = p
                break
        if chosen is None:
            chosen = photos[0]
        attachments.append(
            {
                "kind": "image",
                "source_type": "photo",
                "file_id": chosen.get("file_id", ""),
                "file_unique_id": chosen.get("file_unique_id", ""),
                "mime_type": "image/jpeg",
                "file_size": int(chosen.get("file_size") or 0),
                "width": int(chosen.get("width") or 0),
                "height": int(chosen.get("height") or 0),
            }
        )

    # 2) Видео (обычное видео)
    video = message.get("video")
    if isinstance(video, dict) and video.get("file_id"):
        thumb = video.get("thumbnail") or video.get("thumb") or {}
        attachments.append(
            {
                "kind": "video",
                "source_type": "video",
                "file_id": video.get("file_id", ""),
                "file_unique_id": video.get("file_unique_id", ""),
                "file_name": video.get("file_name") or "video.mp4",
                "mime_type": _normalize_mime(video.get("mime_type"), "video/mp4"),
                "file_size": int(video.get("file_size") or 0),
                "duration": int(video.get("duration") or 0),
                "width": int(video.get("width") or 0),
                "height": int(video.get("height") or 0),
                "thumbnail_file_id": thumb.get("file_id", ""),
            }
        )

    # 3) Видеосообщение (кружочек video_note)
    vnote = message.get("video_note")
    if isinstance(vnote, dict) and vnote.get("file_id"):
        thumb = vnote.get("thumbnail") or vnote.get("thumb") or {}
        attachments.append(
            {
                "kind": "video",
                "source_type": "video_note",
                "file_id": vnote.get("file_id", ""),
                "file_unique_id": vnote.get("file_unique_id", ""),
                "file_name": "video_note.mp4",
                "mime_type": "video/mp4",
                "file_size": int(vnote.get("file_size") or 0),
                "duration": int(vnote.get("duration") or 0),
                "width": int(vnote.get("length") or 0),
                "height": int(vnote.get("length") or 0),
                "thumbnail_file_id": thumb.get("file_id", ""),
            }
        )

    # 4) Анимация (GIF / бесзвучный MP4)
    anim = message.get("animation")
    if isinstance(anim, dict) and anim.get("file_id"):
        thumb = anim.get("thumbnail") or anim.get("thumb") or {}
        attachments.append(
            {
                "kind": "video",
                "source_type": "animation",
                "file_id": anim.get("file_id", ""),
                "file_unique_id": anim.get("file_unique_id", ""),
                "file_name": anim.get("file_name") or "animation.mp4",
                "mime_type": _normalize_mime(anim.get("mime_type"), "video/mp4"),
                "file_size": int(anim.get("file_size") or 0),
                "duration": int(anim.get("duration") or 0),
                "width": int(anim.get("width") or 0),
                "height": int(anim.get("height") or 0),
                "thumbnail_file_id": thumb.get("file_id", ""),
            }
        )

    # 5) Документ (если пользователь отправил фото/видео «как файл без сжатия»)
    doc = message.get("document")
    if isinstance(doc, dict) and doc.get("file_id"):
        mime = _normalize_mime(doc.get("mime_type"), "")
        fname = str(doc.get("file_name") or "")
        ext = Path(fname).suffix.lower()
        if not mime:
            if ext in (".jpg", ".jpeg"):
                mime = "image/jpeg"
            elif ext == ".png":
                mime = "image/png"
            elif ext == ".webp":
                mime = "image/webp"
            elif ext == ".gif":
                mime = "image/gif"
            elif ext in (".mp4", ".m4v"):
                mime = "video/mp4"
            elif ext == ".webm":
                mime = "video/webm"
            elif ext == ".mov":
                mime = "video/mov"
            elif ext in (".mpg", ".mpeg"):
                mime = "video/mpeg"

        thumb = doc.get("thumbnail") or doc.get("thumb") or {}
        if mime.startswith("image/"):
            attachments.append(
                {
                    "kind": "image",
                    "source_type": "document",
                    "file_id": doc.get("file_id", ""),
                    "file_unique_id": doc.get("file_unique_id", ""),
                    "file_name": fname or "image",
                    "mime_type": mime,
                    "file_size": int(doc.get("file_size") or 0),
                }
            )
        elif mime.startswith("video/"):
            attachments.append(
                {
                    "kind": "video",
                    "source_type": "document",
                    "file_id": doc.get("file_id", ""),
                    "file_unique_id": doc.get("file_unique_id", ""),
                    "file_name": fname or "video.mp4",
                    "mime_type": mime,
                    "file_size": int(doc.get("file_size") or 0),
                    "thumbnail_file_id": thumb.get("file_id", ""),
                }
            )

    # 6) Статичный стикер (WebP)
    sticker = message.get("sticker")
    if isinstance(sticker, dict) and sticker.get("file_id"):
        if not sticker.get("is_animated") and not sticker.get("is_video"):
            attachments.append(
                {
                    "kind": "image",
                    "source_type": "sticker",
                    "file_id": sticker.get("file_id", ""),
                    "file_unique_id": sticker.get("file_unique_id", ""),
                    "mime_type": "image/webp",
                    "file_size": int(sticker.get("file_size") or 0),
                    "emoji": sticker.get("emoji") or "",
                }
            )

    return attachments


def summarize_media_for_storage(attachments):
    """Компактная текстовая метка вложений для сохранения в DynamoDB (без base64)."""
    if not attachments:
        return ""
    tags = []
    for att in attachments:
        kind = att.get("kind", "media")
        if kind == "image":
            dims = f" {att['width']}x{att['height']}" if att.get("width") and att.get("height") else ""
            tags.append(f"[Изображение{dims}]")
        elif kind == "video":
            dur = f" {att['duration']}s" if att.get("duration") else ""
            src = "Видеокружок" if att.get("source_type") == "video_note" else "Видео"
            tags.append(f"[{src}{dur}]")
        else:
            tags.append(f"[{kind}]")
    return " ".join(tags)


def download_telegram_file(bot_token, file_id, max_bytes=DEFAULT_MAX_MEDIA_BYTES, timeout=25):
    """
    Скачивает файл из Telegram Bot API по file_id.
    Возвращает (bytes, file_path) или выбрасывает ValueError/RuntimeError.
    """
    if not file_id:
        raise ValueError("Пустой file_id")

    meta_url = f"https://api.telegram.org/bot{bot_token}/getFile?file_id={urllib.request.quote(str(file_id))}"
    req = urllib.request.Request(meta_url, method="GET")
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))

    if not data.get("ok") or not (data.get("result") or {}).get("file_path"):
        raise RuntimeError(f"Telegram getFile не вернул file_path: {data}")

    result = data["result"]
    file_size = int(result.get("file_size") or 0)
    if file_size and file_size > max_bytes:
        raise ValueError(
            f"Файл слишком большой ({file_size / (1024 * 1024):.1f} MB > лимит {max_bytes / (1024 * 1024):.1f} MB)."
        )

    file_path = result["file_path"]
    dl_url = f"https://api.telegram.org/file/bot{bot_token}/{file_path}"
    dl_req = urllib.request.Request(dl_url, method="GET")
    with urllib.request.urlopen(dl_req, timeout=timeout) as dl_resp:
        raw = dl_resp.read(max_bytes + 1)
        if len(raw) > max_bytes:
            raise ValueError(f"Файл превысил лимит {max_bytes / (1024 * 1024):.1f} MB при скачивании.")
        return raw, file_path


def extract_video_keyframes_ffmpeg(video_bytes, mime_type="video/mp4", max_frames=4):
    """
    Если в окружении установлен ffmpeg (например, в ECS), извлекает до max_frames равномерных JPEG-кадров.
    Возвращает list[bytes] или [] если ffmpeg недоступен.
    """
    ffmpeg_bin = shutil.which("ffmpeg")
    if not ffmpeg_bin:
        return []

    ext = ".mp4" if "mp4" in mime_type else ".webm" if "webm" in mime_type else ".mov"
    with tempfile.TemporaryDirectory(prefix="tg_vid_") as tmp:
        in_path = os.path.join(tmp, f"input{ext}")
        with open(in_path, "wb") as fh:
            fh.write(video_bytes)

        # Извлекаем до max_frames кадров (fps=0.5 или scale до 768px ширины для экономии токенов)
        out_pattern = os.path.join(tmp, "frame_%02d.jpg")
        cmd = [
            ffmpeg_bin,
            "-y",
            "-i",
            in_path,
            "-vf",
            "fps=0.5,scale='min(768,iw)':-2",
            "-frames:v",
            str(max_frames),
            "-q:v",
            "5",
            out_pattern,
        ]
        try:
            proc = subprocess.run(cmd, capture_output=True, timeout=20)
            if proc.returncode != 0:
                return []
        except Exception:
            return []

        frames = []
        for p in sorted(Path(tmp).glob("frame_*.jpg"))[:max_frames]:
            try:
                frames.append(p.read_bytes())
            except Exception:
                pass
        return frames


def build_multimodal_payload(
    user_text,
    attachments,
    bot_token,
    max_media_bytes=DEFAULT_MAX_MEDIA_BYTES,
):
    """
    Готовит две версии мультимодального content для OpenRouter Chat Completions:
      - primary_content: list[dict] с image_url и нативным video_url (base64 data URL)
      - fallback_content: list[dict] где video_url заменён на кадры ffmpeg или Telegram thumbnail (image_url),
        на случай если текущая модель OpenRouter поддерживает только text+image.
      - warnings: list[str] (например, файл > 15 MB)
    Если attachments пуст, возвращает (user_text, None, []).
    """
    if not attachments:
        return user_text, None, []

    prompt_text = (user_text or "").strip()
    if not prompt_text:
        has_vid = any(a.get("kind") == "video" for a in attachments)
        prompt_text = (
            "Пользователь отправил видео без подписи. Опиши, что на нём происходит, и помоги по контексту."
            if has_vid
            else "Пользователь отправил изображение без подписи. Проанализируй его и ответь по сути."
        )

    primary_parts = [{"type": "text", "text": prompt_text}]
    fallback_parts = [{"type": "text", "text": prompt_text}]
    has_video_part = False
    warnings = []

    for att in attachments:
        kind = att.get("kind")
        file_id = att.get("file_id")
        mime = att.get("mime_type") or ("image/jpeg" if kind == "image" else "video/mp4")

        try:
            raw_bytes, dl_path = download_telegram_file(bot_token, file_id, max_bytes=max_media_bytes)
        except Exception as err:
            warn = f"Не удалось загрузить {kind} ({att.get('file_name') or file_id[:10]}): {err}"
            warnings.append(warn)
            log_structured("Media", "download_failed", kind=kind, error=str(err))
            # Если само видео слишком большое (>15MB), пробуем хотя бы thumbnail
            thumb_id = att.get("thumbnail_file_id")
            if kind == "video" and thumb_id:
                try:
                    t_bytes, _ = download_telegram_file(bot_token, thumb_id, max_bytes=2 * 1024 * 1024)
                    t_b64 = base64.b64encode(t_bytes).decode("ascii")
                    thumb_part = {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{t_b64}"}}
                    note_part = {
                        "type": "text",
                        "text": f"[Видео слишком большое для прямой загрузки ({err}); приложен кадр превью.]",
                    }
                    primary_parts.extend([note_part, thumb_part])
                    fallback_parts.extend([note_part, thumb_part])
                except Exception:
                    pass
            continue

        b64 = base64.b64encode(raw_bytes).decode("ascii")
        if kind == "image":
            # Уточняем mime по расширению Telegram, если нужно
            if dl_path.lower().endswith(".png"):
                mime = "image/png"
            elif dl_path.lower().endswith(".webp"):
                mime = "image/webp"
            elif dl_path.lower().endswith(".gif"):
                mime = "image/gif"
            img_part = {"type": "image_url", "image_url": {"url": f"data:{mime};base64,{b64}"}}
            primary_parts.append(img_part)
            fallback_parts.append(img_part)
            log_structured("Media", "attached_image", mime=mime, bytes=len(raw_bytes))
        elif kind == "video":
            has_video_part = True
            video_mime = mime if mime in SUPPORTED_VIDEO_MIMES else "video/mp4"
            vid_part = {"type": "video_url", "video_url": {"url": f"data:{video_mime};base64,{b64}"}}
            primary_parts.append(vid_part)
            log_structured("Media", "attached_video", mime=video_mime, bytes=len(raw_bytes), duration=att.get("duration"))

            # Готовим fallback на случай, если OpenRouter/провайдер отклонит video_url
            frames = extract_video_keyframes_ffmpeg(raw_bytes, mime_type=video_mime, max_frames=4)
            if frames:
                fallback_parts.append(
                    {
                        "type": "text",
                        "text": (
                            f"[Примечание системы: модель не приняла нативный video_url, поэтому из видео "
                            f"({att.get('duration', '?')}s) автоматически извлечены {len(frames)} ключевых кадра(ов).]"
                        ),
                    }
                )
                for fr in frames:
                    fr_b64 = base64.b64encode(fr).decode("ascii")
                    fallback_parts.append({"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{fr_b64}"}})
            elif att.get("thumbnail_file_id"):
                try:
                    t_bytes, _ = download_telegram_file(bot_token, att["thumbnail_file_id"], max_bytes=2 * 1024 * 1024)
                    t_b64 = base64.b64encode(t_bytes).decode("ascii")
                    fallback_parts.append(
                        {
                            "type": "text",
                            "text": (
                                f"[Примечание системы: текущая модель на OpenRouter не поддерживает прямой video_url; "
                                f"приложен кадр-превью видео ({att.get('duration', '?')}s). "
                                f"Упомяни это пользователю и предложи при необходимости сменить /model на видео-модель или запустить разбор в /ecs.]"
                            ),
                        }
                    )
                    fallback_parts.append({"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{t_b64}"}})
                except Exception as terr:
                    fallback_parts.append(
                        {
                            "type": "text",
                            "text": f"[Видео ({att.get('duration', '?')}s), превью недоступно: {terr}]",
                        }
                    )
            else:
                fallback_parts.append(
                    {
                        "type": "text",
                        "text": (
                            f"[Видео ({att.get('duration', '?')}s): текущая модель OpenRouter отклонила video_url "
                            f"и превью отсутствует.]"
                        ),
                    }
                )

    if len(primary_parts) == 1:
        # Ни одно медиа не удалось скачать
        note = "\n".join(warnings)
        return (f"{prompt_text}\n\n[Медиа-ошибка: {note}]" if note else prompt_text), None, warnings

    return primary_parts, (fallback_parts if has_video_part else None), warnings


def is_video_unsupported_error(status_code, error_body):
    """Определяет, отклонил ли OpenRouter/провайдер именно video_url (для авто-fallback на image_url)."""
    if status_code not in (400, 404, 422):
        return False
    low = (error_body or "").lower()
    video_markers = (
        "video",
        "video_url",
        "input_video",
        "no endpoints found",
        "unsupported content type",
        "invalid content type",
        "modality",
        "media type",
    )
    return any(m in low for m in video_markers)


def replace_last_user_content(messages, new_content):
    """Возвращает копию messages, где content последнего сообщения role='user' заменён на new_content."""
    out = [dict(m) for m in messages]
    for idx in range(len(out) - 1, -1, -1):
        if out[idx].get("role") == "user":
            out[idx]["content"] = new_content
            break
    return out


def measure_content_chars_safe(content):
    """
    Считает символы для оценки/калибровки токенов.
    НЕ включает длину сырого base64 (иначе 1 картинка сломает chars_per_token!).
    Вместо этого учитывает фиксированный текстовый эквивалент для image_url (~1500) и video_url (~4500).
    """
    if content is None:
        return 0
    if isinstance(content, str):
        return len(content)
    if isinstance(content, list):
        total = 0
        for part in content:
            if not isinstance(part, dict):
                total += len(str(part))
                continue
            ptype = part.get("type")
            if ptype in ("text", "input_text"):
                total += len(str(part.get("text") or ""))
            elif ptype in ("image_url", "input_image"):
                total += 1500
            elif ptype in ("video_url", "input_video"):
                total += 4500
            else:
                total += 200
        return total
    return len(str(content))

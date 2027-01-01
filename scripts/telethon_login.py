#!/usr/bin/env python3
"""
Одноразовый локальный скрипт для генерации ОТДЕЛЬНОЙ облачной Telethon StringSession
и сохранения её в AWS SSM Parameter Store (`SecureString`).

ВАЖНО ДЛЯ ЗАЩИТЫ ОТ БАНА:
  - Никогда не копируй `.session` файл со своего компьютера/телефона в облако!
  - Этот скрипт создаёт НОВОЕ отдельное облачное устройство (отдельный auth_key),
    которое затем используется строго одним инстансом `local-cloud-bot-telethon`.

Установка и запуск локально:
  pip install telethon boto3
  python scripts/telethon_login.py --user-id 123456789 --region eu-central-1
"""
import argparse
import asyncio
import getpass
import json

import boto3
from telethon import TelegramClient
from telethon.sessions import StringSession


async def generate_session(api_id, api_hash, device_model, system_version, app_version):
    async with TelegramClient(
        StringSession(),
        api_id,
        api_hash,
        device_model=device_model,
        system_version=system_version,
        app_version=app_version,
        lang_code="uk",
        system_lang_code="uk-UA",
    ) as client:
        me = await client.get_me()
        session_str = client.session.save()
        return session_str, me


def main():
    parser = argparse.ArgumentParser(description="Создание облачной Telethon StringSession -> AWS SSM")
    parser.add_argument("--user-id", required=True, help="Telegram User ID владельца сессии (напр. 123456789)")
    parser.add_argument("--region", default="eu-central-1", help="Регион AWS (по умолчанию eu-central-1)")
    parser.add_argument("--api-id", type=int, help="Telegram API ID с https://my.telegram.org")
    parser.add_argument("--api-hash", help="Telegram API Hash с https://my.telegram.org")
    parser.add_argument("--device-model", default="Linux Cloud Agent")
    parser.add_argument("--system-version", default="Ubuntu 24.04")
    parser.add_argument("--app-version", default="2.0.0")
    args = parser.parse_args()

    api_id = args.api_id or int(input("Telegram API ID (my.telegram.org): ").strip())
    api_hash = args.api_hash or getpass.getpass("Telegram API Hash (скрытый ввод): ").strip()

    session_str, me = asyncio.run(
        generate_session(api_id, api_hash, args.device_model, args.system_version, args.app_version)
    )
    print(f"Успешный вход как: {me.first_name} (id={me.id}, @{me.username or '-'})")

    if str(me.id) != str(args.user_id):
        print(f"ВНИМАНИЕ: --user-id={args.user_id}, но вход выполнен в аккаунт id={me.id}!")

    param_name = f"/local-cloud-bot/telethon/user-{args.user_id}"
    payload = {
        "api_id": api_id,
        "api_hash": api_hash,
        "string_session": session_str,
        "device_model": args.device_model,
        "system_version": args.system_version,
        "app_version": args.app_version,
        "account_id": me.id,
        "username": me.username or "",
    }

    ssm = boto3.client("ssm", region_name=args.region)
    ssm.put_parameter(
        Name=param_name,
        Value=json.dumps(payload, ensure_ascii=False),
        Type="SecureString",
        Overwrite=True,
    )
    print(f"Готово! Сессия сохранена в SSM Parameter Store: {param_name} ({args.region}).")
    print("Теперь можно включить интервал поллинга в боте через /events или /telethon.")


if __name__ == "__main__":
    main()

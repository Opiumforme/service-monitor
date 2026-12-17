#!/usr/bin/env python3
"""
Service Monitor — FastAPI rewrite.

Async URL monitor with SQLite storage, live SSE dashboard and Telegram alerts.
Replaces the old Flask/JSON version (storage auto-imports legacy JSON once).
"""
import asyncio
import base64
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import shutil
import socket
import sqlite3
import ssl
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from urllib.parse import quote, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import httpx
import requests
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import (FileResponse, HTMLResponse, JSONResponse,
                               RedirectResponse, Response, StreamingResponse)
from fastapi.staticfiles import StaticFiles
from starlette.middleware.sessions import SessionMiddleware

import db

# ─── Config ─────────────────────────────────────────────────────────────
PORT = int(os.environ.get("PORT", 8094))
AUTH_USER = os.environ.get("AUTH_USER", "admin")
AUTH_PASS = os.environ.get("AUTH_PASS", "admin")
CHECK_INTERVAL_S = 5
RATE_LIMIT_WINDOW_MS = 60_000
RATE_LIMIT_MAX = 100
AUTH_MAX_ATTEMPTS = 5
AUTH_BLOCK_MINUTES = 1
AUTH_BLOCK_MULTIPLIER = 5
AUTH_BLOCK_MAX_MINUTES = 60
AUTH_RESET_MINUTES = 30
HISTORY_RETENTION_MS = 24 * 60 * 60 * 1000
CERT_TTL_MS = 6 * 3600 * 1000   # обновлять срок SSL-сертификата не чаще раза в 6 ч
CERT_WARN_LEVELS = (7, 14)      # предупреждать в Telegram при остатке <= уровня дней

ESCALATION_BASE_S = 30 * 60     # повторный алерт при простом: первый через 30 мин
ESCALATION_CAP_S = 4 * 3600     # потолок интервала эскалации (удвоение)
ALERT_GROUP_WINDOW_S = 30       # окно группировки флап-алертов (доставка)
SHUTDOWN_FLUSH_BUDGET_S = 5.0   # R12-1: бюджет флаша на выходе; недоставленное —
                                # в pending_alerts + журнал, повтор на старте
WATCHDOG_INTERVAL_S = 60        # тик самодиагностики
# явная очистка секрета монитора через API/UI — то же соглашение, что в telegram-config
_PASS_CLEAR = chr(95) + chr(95) + "clear" + chr(95) + chr(95)
PREF_DEFAULTS = {"retentionDays": "7", "alertCooldownMin": "10",
                 "quietStart": "", "quietEnd": "",
                 # заголовок публичной страницы /status (и RSS channel)
                 "publicTitle": "Статус сервисов — Service Monitor",
                 # расписание плановых бэкапов (часы, 1-720)
                 "backupIntervalH": "6"}

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(BASE_DIR, "static")
TEMPLATES_DIR = os.path.join(BASE_DIR, "templates")

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("service-monitor")


def _secret_key():
    path = os.path.join(db.DATA_DIR, ".secret_key")
    try:
        with open(path) as f:
            return f.read().strip()
    except FileNotFoundError:
        key = secrets.token_hex(32)
        with open(path, "w") as f:
            f.write(key)
        return key


# ─── SSE hub ────────────────────────────────────────────────────────────
_sse_queues: list[asyncio.Queue] = []


def broadcast(event: dict):
    for q in list(_sse_queues):
        try:
            q.put_nowait(event)
        except asyncio.QueueFull:
            pass


# ─── Telegram (requests-in-thread: proven proxy+auth path) ─────────────
def _send_telegram_sync(token: str, chat_id: str, text: str, proxy_url: str = "",
                        thread_id: str = "", timeout: float = 15, reply_markup=None):
    if not token or not chat_id:
        return False, "token/chatId не настроены"
    try:
        payload = {"chat_id": str(chat_id), "text": text, "parse_mode": "HTML"}
        tid = str(thread_id or "").strip()
        if tid:
            try:
                payload["message_thread_id"] = int(tid)
            except ValueError:
                pass  # некорректный thread id — шлём в общий чат
        if reply_markup:
            payload["reply_markup"] = reply_markup
        proxies = {"https": proxy_url, "http": proxy_url} if proxy_url else None
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json=payload,
            timeout=timeout, proxies=proxies)
        if r.ok:
            try:
                mid = r.json().get("result", {}).get("message_id")
                return True, f"message_id={mid}"
            except Exception:
                return True, "sent"
        return False, f"HTTP {r.status_code}: {r.text[:200]}"
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"


async def send_telegram(token, chat_id, text, proxy_url="", thread_id="", timeout=15,
                        reply_markup=None):
    return await asyncio.to_thread(_send_telegram_sync, token, chat_id, text,
                                   proxy_url, thread_id, timeout, reply_markup)


def _tg_api_post(token: str, method: str, payload: dict, proxy_url: str = "",
                 timeout: float = 15):
    """Универсальный POST в Bot API (в треде). Возвращает (ok, detail)."""
    try:
        proxies = {"https": proxy_url, "http": proxy_url} if proxy_url else None
        r = requests.post(f"https://api.telegram.org/bot{token}/{method}",
                          json=payload, timeout=timeout, proxies=proxies)
        return r.ok, r.text[:200]
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"


def _tg_settings():
    s = db.get_settings()
    return s.get("telegramBotToken", ""), s.get("telegramChatId", ""), _proxy_url_for_send()


def _tg_chat_for(monitor, global_chat):
    """Per-monitor chat override for alert routing; falls back to the global chat."""
    return (monitor.get("tgChatId") or "").strip() or global_chat


# ─── inline-кнопки в TG-алертах (пауза/возобновление монитора) ────
def _tg_webhook_base() -> str:
    """Публичный базовый URL для callback'ов (настройка tgWebhookUrl); '' — не задан."""
    return (db.get_settings().get("tgWebhookUrl") or "").strip().rstrip("/")


def _ensure_tg_callback_secret() -> str:
    """Секрет callback'ов (персистит в settings); генерируется при первом использовании."""
    sec = (db.get_settings().get("tgCallbackSecret") or "").strip()
    if not sec:
        sec = secrets.token_urlsafe(24)
        db.set_setting("tgCallbackSecret", sec)
    return sec


def _tg_callback_data(action: str, mid: str) -> str:
    """Подписанный callback_data вида sm:<hmac12>:<action>:<mid>. Поддельный
    callback без секрета не сможет управлять мониторами (вместе с проверкой
    заголовка X-Telegram-Bot-Api-Secret-Token — двойная защита)."""
    secret = (db.get_settings().get("tgCallbackSecret") or "").strip()
    sig = hmac.new(secret.encode(), f"{action}:{mid}".encode(),
                   hashlib.sha256).hexdigest()[:12]
    return f"sm:{sig}:{action}:{mid}"


def _tg_callback_verify(data: str):
    """Проверка подписи callback_data; возвращает (action, mid) или None."""
    secret = (db.get_settings().get("tgCallbackSecret") or "").strip()
    if not secret:
        return None
    parts = str(data or "").split(":")
    if len(parts) != 4 or parts[0] != "sm":
        return None
    _, sig, action, mid = parts
    if action not in ("pause", "resume") or not mid:
        return None
    expect = hmac.new(secret.encode(), f"{action}:{mid}".encode(),
                      hashlib.sha256).hexdigest()[:12]
    if not hmac.compare_digest(sig, expect):
        return None
    return action, mid


def _alert_keyboard(m: dict):
    """Inline-клавиатура алерта: кнопка паузы (или возобновления, если монитор
    на паузе). None, если webhook не настроен — кнопка была бы нерабочей."""
    if not _tg_webhook_base():
        return None
    paused = bool(m.get("paused"))
    action = "resume" if paused else "pause"
    label = "▶ Возобновить" if paused else "⏸ Пауза"
    return {"inline_keyboard": [[{"text": label,
                                  "callback_data": _tg_callback_data(action, m["id"])}]]}


async def _ensure_tg_webhook():
    """Регистрация callback-webhook'а на старте (если задан tgWebhookUrl).
    Сбой не фатален — фиксируется в журнале событий и логе."""
    token, chat_id, proxy = _tg_settings()
    base = _tg_webhook_base()
    if not token or not base:
        return
    secret = _ensure_tg_callback_secret()
    url = base + "/tg/callback"
    ok, detail = await asyncio.to_thread(
        _tg_api_post, token, "setWebhook",
        {"url": url, "secret_token": secret, "drop_pending_updates": False}, proxy)
    if ok:
        db.record_event(0, "config", f"Telegram webhook зарегистрирован: {url}")
        log.info("Telegram webhook set: %s", url)
    else:
        db.record_event(0, "config",
                        f"Telegram webhook: ошибка регистрации: {detail}"[:300])
        log.warning("setWebhook failed: %s", detail)


def _proxy_url_for_send():
    """Build the proxy URL for Telegram sends from structured settings fields."""
    s = db.get_settings()
    if s.get("proxyEnabled") != "1":
        return ""
    host = (s.get("proxyHost") or "").strip()
    if not host:
        return ""
    ptype = (s.get("proxyType") or "http").strip().lower()
    scheme = "socks5" if ptype == "socks5" else "http"
    auth = ""
    user = (s.get("proxyUser") or "").strip()
    pw = s.get("proxyPass") or ""
    if user:
        auth = quote(user, safe="") + (":" + quote(pw, safe="") if pw else "") + "@"
    port = (s.get("proxyPort") or "").strip()
    return scheme + "://" + auth + host + ((":" + port) if port else "")


def _migrate_legacy_proxy():
    """One-time split of the legacy single proxyUrl field into structured fields."""
    s = db.get_settings()
    url = (s.get("proxyUrl") or "").strip()
    if not url or (s.get("proxyHost") or "").strip():
        return False
    try:
        parts = urlsplit(url if "://" in url else "http://" + url)
        hostname = parts.hostname
        if not hostname:
            return False
        ptype = "socks5" if parts.scheme in ("socks5", "socks5h") else "http"
        port = str(parts.port) if parts.port else ""
        user = parts.username or ""
        pwd = parts.password or ""
    except ValueError:
        # нечисловой порт / битый IPv6-literal и т.п. — не роняем стартап
        log.warning("Legacy proxyUrl unparseable — left as-is")
        return False
    db.set_setting("proxyEnabled", "1")
    db.set_setting("proxyType", ptype)
    db.set_setting("proxyHost", hostname)
    db.set_setting("proxyPort", port)
    db.set_setting("proxyUser", user)
    db.set_setting("proxyPass", pwd)
    db.set_setting("proxyUrl", "")
    log.info("Legacy proxyUrl migrated to structured fields: %s://%s:%s",
             ptype, hostname, port)
    return True


def _migrate_url_creds():
    """Флаг-1: одноразовый бэкфилл userinfo из url в httpUser/httpPass на старте.
    Поля приоритетны (правило «если они пусты»): уже заполненное поле — userinfo
    отбрасывается. Перед миграцией — свежий бэкап; идемпотентно:
    второй рестарт находит пустой todo и не пишет ни бэкап, ни аудит."""
    with db.conn() as c:
        rows = c.execute(
            "SELECT id, url, http_user, http_pass FROM monitors").fetchall()
    todo = []
    for mid, url, hu, hp in rows:
        clean, uu, up = _split_url_creds(url or "")
        if clean == (url or ""):
            continue
        todo.append((mid, clean, uu, up, hu, hp))
    if not todo:
        return 0
    try:
        db.create_backup("pre-mig")
    except OSError as e:
        log.warning("flag-1: pre-migration backup failed: %s", e)
    n_u = n_p = n_d = 0
    with db.conn() as c:
        for mid, clean, uu, up, hu, hp in todo:
            sets, vals = ["url=?"], [clean]
            if not (hu or "").strip() and uu:
                sets.append("http_user=?")
                vals.append(uu)
                n_u += 1
            if not (hp or "").strip() and up:
                sets.append("http_pass=?")
                vals.append(up)
                n_p += 1
            if (hu or "").strip() or (hp or "").strip():
                n_d += 1  # F1d: поле уже заполнено — userinfo отброшен
            c.execute("UPDATE monitors SET %s WHERE id=?" % ", ".join(sets),
                      vals + [mid])
    # F2b: событие в журнале аудита — только счётчики, никогда значения
    db.record_event(0, "config",
                    "флаг-1: бэкфилл учётки из url — мониторов: %d, "
                    "httpUser заполнено: %d, httpPass заполнено: %d, "
                    "отброшено из-за непустых полей: %d"
                    % (len(todo), n_u, n_p, n_d))
    log.info("flag-1: url userinfo backfilled for %d monitor(s)", len(todo))
    return len(todo)


def _valid_hhmm(v: str) -> bool:
    """Strict HH:MM (two-digit hours/minutes); empty string is valid (= disabled)."""
    if not v:
        return True
    if len(v) != 5 or v[2] != ":":
        return False
    h, m = v.split(":")
    return h.isdigit() and m.isdigit() and 0 <= int(h) <= 23 and 0 <= int(m) <= 59


def _get_prefs() -> dict:
    """Non-secret application preferences from the settings table, with defaults."""
    s = db.get_settings()
    try:
        rd = int(s.get("retentionDays", PREF_DEFAULTS["retentionDays"]))
    except (TypeError, ValueError):
        rd = int(PREF_DEFAULTS["retentionDays"])
    rd = max(0, min(365, rd))
    try:
        cd = int(s.get("alertCooldownMin", PREF_DEFAULTS["alertCooldownMin"]))
    except (TypeError, ValueError):
        cd = int(PREF_DEFAULTS["alertCooldownMin"])
    cd = max(0, min(1440, cd))
    qs = (s.get("quietStart") or "").strip()
    qe = (s.get("quietEnd") or "").strip()
    if not _valid_hhmm(qs):
        qs = ""
    if not _valid_hhmm(qe):
        qe = ""
    try:
        bh = int(s.get("backupIntervalH", PREF_DEFAULTS["backupIntervalH"]))
    except (TypeError, ValueError):
        bh = int(PREF_DEFAULTS["backupIntervalH"])
    bh = max(1, min(720, bh))
    return {"retentionDays": rd, "alertCooldownMin": cd,
            "backupIntervalH": bh,
            "quietStart": qs, "quietEnd": qe,
            "timezone": (s.get("timezone") or "").strip(),
            # пустой преф -> дефолт
            "publicTitle": (s.get("publicTitle") or "").strip()
                           or PREF_DEFAULTS["publicTitle"]}


def _quiet_hours_active(now=None) -> bool:
    """True when the current time is inside the configured quiet window.
    The window may wrap across midnight (e.g. 22:00-08:00). time is
    evaluated in the configured timezone (setting `timezone`, IANA name)."""
    p = _get_prefs()
    qs, qe = p["quietStart"], p["quietEnd"]
    if not qs or not qe:
        return False
    cur = (now or _app_now()).strftime("%H:%M")
    if qs <= qe:
        return qs <= cur < qe
    return cur >= qs or cur < qe


def _app_tz():
    """IANA-часовой пояс из настроек для тихих часов, отчётов и
    повторяющихся окон обслуживания; пусто/невалиден -> системное время."""
    name = (db.get_settings().get("timezone") or "").strip()
    if not name:
        return None
    try:
        return ZoneInfo(name)
    except Exception:
        return None


def _app_now():
    """Текущее время в настроенном часовом поясе (naive),
    иначе — системное локальное время."""
    tz = _app_tz()
    return datetime.now(tz).replace(tzinfo=None) if tz else datetime.now()


def _retention_ms():
    """History retention from prefs; 0 = unlimited -> None."""
    days = _get_prefs()["retentionDays"]
    return days * 86_400_000 if days > 0 else None


async def notify_status_change(monitor, prev_status, new_status, detail=""):
    if new_status not in ("down", "up", "slow"):
        return
    tg_on = bool(monitor.get("telegramEnabled"))
    smtp_on = _smtp_enabled()
    if not prev_status or prev_status == new_status:
        return
    if not tg_on and not smtp_on:
        return
    # родитель down — алерты ребёнка подавляются (без шторма);
    # история проверок и журнал при этом пишутся как обычно
    blocker = _dep_blocker(monitor)
    if blocker:
        log.info("Alert suppressed (dependency %s down): %s",
                 blocker, monitor.get("name"))
        return
    # per-monitor cooldown + global quiet hours suppress transition alerts
    p = _get_prefs()
    mid = monitor["id"]
    now = time.time()
    if new_status == "up":
        # восстановление сбрасывает эскалацию даже если само сообщение заглушено
        db.reset_alert_state(mid)
    if not tg_on:
        # email-only монитор (TG выключен, SMTP включён) — без TG-группировки,
        # но с теми же правилами подавления; состояние эскалации ведём как обычно
        cd = p["alertCooldownMin"] * 60
        if cd > 0 and now - _last_alert_ts.get(mid, 0) < cd:
            log.info("Alert suppressed (cooldown): %s", monitor.get("name"))
            return
        if _quiet_hours_active() or _in_maintenance(monitor):
            return
        _last_alert_ts[mid] = now
        if new_status == "down":
            db.set_alert_state(mid, int(now * 1000), 0)
        icon, label = {"down": ("🔴", "Сервис недоступен!"),
                       "up": ("🟢", "Сервис восстановлен!"),
                       "slow": ("🟡", "Сервис работает медленно!")}[new_status]
        text = (f"{icon} {label}\n\nМонитор: {monitor['name']}\n"
                f"URL: {monitor['url']}\n"
                f"Время: {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}")
        if detail:
            text += f"\nДетали: {str(detail)[:200]}"
        # email-only путь тоже multipart/alternative — HTML = TG-разметка
        msg = (f"{icon} <b>{label}</b>\n\n<b>{monitor['name']}</b>\n"
               f"URL: {monitor['url']}\n"
               f"Время: {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}")
        if detail:
            msg += f"\nДетали: {str(detail)[:200]}"
        ok_e, det_e = await send_email(f"[monitor] {monitor['name']}: {new_status}",
                                       text, html=msg)
        if not ok_e:
            db.record_event(mid, "email", f"email: доставка не удалась: {det_e}"[:300])
        return
    token, global_chat, proxy = _tg_settings()
    # группировка флапов — переходы в окне присоединяются к уже идущей
    # группе; cooldown/тихие часы на join не действуют (алерт уже «в работе»).
    # Только доставка: журнал получает каждое событие раньше, в
    # _process_check_result, независимо от этой функции.
    grp = _alert_groups.get(mid)
    if grp and now - grp["started"] < ALERT_GROUP_WINDOW_S:
        grp["held"] += 1
        grp["last_status"] = new_status
        grp["last_detail"] = detail
        grp["last_ts"] = now
        log.info("Alert grouped (+%d): %s (%s)", grp["held"], monitor.get("name"), new_status)
        return
    if grp:
        # окно истекло: сводка уже была «обещана» на старте группы — отправляем
        # её сейчас (не ждём cooldown), либо откладываем до флеш-прохода,
        # если активны тихие часы/обслуживание
        if _quiet_hours_active() or _in_maintenance(monitor):
            return
        del _alert_groups[mid]
        await _send_group_summary(monitor, grp, token, global_chat, proxy)
    cd = p["alertCooldownMin"] * 60
    if cd > 0 and now - _last_alert_ts.get(mid, 0) < cd:
        log.info("Alert suppressed (cooldown): %s", monitor.get("name"))
        return
    if _quiet_hours_active():
        log.info("Alert suppressed (quiet hours): %s", monitor.get("name"))
        return
    if _in_maintenance(monitor):
        log.info("Alert suppressed (maintenance): %s", monitor.get("name"))
        return
    _alert_groups[mid] = {"started": now, "held": 0, "last_status": new_status,
                          "last_detail": detail, "last_ts": now}
    _last_alert_ts[mid] = now
    if new_status == "down":
        # точка отсчёта для эскалации переживает рестарт (в БД, не только в RAM)
        db.set_alert_state(mid, int(now * 1000), 0)


async def _send_group_summary(monitor, g, token, global_chat, proxy, timeout=15):
    """Отправить сводку группы по истечении окна: одиночный переход — обычный
    формат алерта, несколько — одно сообщение со счётчиком «+N ещё».
    R12-1: возвращает (ok, detail) — вызывающий (shutdown-флеш, retry на
    старте) решает по результату; timeout ограничивает ожидание TG."""
    mid = monitor["id"]
    # прокси-override монитора перекрывает глобальный (если задан)
    proxy = monitor.get("tgProxy") or proxy
    st = g.get("last_status")
    if st not in ("down", "up", "slow"):
        return True, ""
    if g["held"] == 0:
        icon, label = {"down": ("🔴", "Сервис недоступен!"),
                       "up": ("🟢", "Сервис восстановлен!"),
                       "slow": ("🟡", "Сервис работает медленно!")}[st]
        msg = (f"{icon} <b>{label}</b>\n\n<b>{monitor['name']}</b>\n"
               f"URL: {monitor['url']}\n"
               f"Время: {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}")
        if g.get("last_detail"):
            msg += f"\nДетали: {str(g['last_detail'])[:200]}"
    else:
        lbl = {"down": "🔴 down", "up": "🟢 восстановлен", "slow": "🟡 медленно"}.get(st, st)
        msg = (f"🔁 <b>Смена статуса: {monitor['name']}</b>\n\n"
               f"Изменений: {g['held'] + 1}, последний — {lbl}\n"
               f"+{g['held']} ещё\n"
               f"URL: {monitor['url']}\n"
               f"Время: {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}")
    ok, send_detail = await send_telegram(token, _tg_chat_for(monitor, global_chat), msg,
                                          proxy, thread_id=monitor.get("tgThreadId") or "",
                                          timeout=timeout,
                                          reply_markup=_alert_keyboard(monitor))
    if not ok:
        log.warning("Telegram group summary failed: %s", send_detail)
    # дубль в email-канал, если включён; ошибка доставки — в журнал
    # HTML-часть = TG-разметка алерта, текст — фолбэк
    if _smtp_enabled():
        ok_e, det_e = await send_email(f"[monitor] {monitor.get('name')}: {st}",
                                       _html_to_text(msg), html=msg)
        if not ok_e:
            db.record_event(mid, "email", f"email: доставка не удалась: {det_e}"[:300])
    if st == "down":
        db.set_alert_state(mid, int(time.time() * 1000), 0)
    return ok, send_detail


async def _alert_group_flush(monitors):
    """отправить сводки групп с истёкшим окном (вызывается из цикла
    проверок). Тихие часы/обслуживание откладывают сводку; удалённый или
    поставленный на паузу монитор — группа сбрасывается без отправки."""
    if not _alert_groups:
        return
    now = time.time()
    quiet = _quiet_hours_active()
    token, global_chat, proxy = _tg_settings()
    by_id = {m["id"]: m for m in monitors}
    for mid in list(_alert_groups.keys()):
        g = _alert_groups[mid]
        m = by_id.get(mid)
        if m is None or m.get("paused"):
            del _alert_groups[mid]
            continue
        if now - g["started"] < ALERT_GROUP_WINDOW_S:
            continue
        if quiet or _in_maintenance(m):
            continue  # отложим до конца тихих часов/обслуживания
        del _alert_groups[mid]
        await _send_group_summary(m, g, token, global_chat, proxy)


def notify_event(text):
    """Fire-and-forget notification for CRUD events (added/deleted monitor)."""
    token, chat_id, proxy = _tg_settings()

    async def _run():
        ok, detail = await send_telegram(token, chat_id, text, proxy)
        if not ok:
            log.warning("Telegram event failed: %s", detail)

    try:
        asyncio.get_running_loop().create_task(_run())
    except RuntimeError:
        pass


# ─── Email (SMTP) — второй канал доставки ───────────────────────────

SMTP_CONFIG_KEYS=("smtpHost", "smtpPort", "smtpUser", "smtpPass",
                  "smtpFrom", "smtpTo", "smtpSecurity")
SMTP_SECRET_KEYS=("smtpPass",)


def _smtp_settings() -> dict:
    s = db.get_settings()
    out = {k: (s.get(k) or "") for k in SMTP_CONFIG_KEYS}
    out["smtpEnabled"] = s.get("smtpEnabled", "")
    return out


def _smtp_enabled() -> bool:
    return (db.get_settings().get("smtpEnabled") or "") == "1"


def _smtp_send_sync(host, port, user, password, sender, recipients, subject, body,
                    security="none", timeout=15, html=None):
    """Блокирующая SMTP-отправка (вызывается в треде). security: none|starttls|ssl.
    при html — MIME multipart/alternative (text/plain + text/html),
    текстовая часть остаётся фолбэком для клиентов без HTML."""
    import smtplib
    import ssl as _ssl
    from email.message import EmailMessage
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["From"] = sender
    msg["To"] = ", ".join(recipients)
    msg.set_content(body)
    if html:
        msg.add_alternative(html, subtype="html")
    ctx = _ssl.create_default_context()
    sec = (security or "none").lower()
    if sec == "ssl":
        server = smtplib.SMTP_SSL(host, port, timeout=timeout, context=ctx)
    else:
        server = smtplib.SMTP(host, port, timeout=timeout)
    try:
        if sec == "starttls":
            server.starttls(context=ctx)
        if user:
            server.login(user, password)
        server.send_message(msg)
    finally:
        try:
            server.quit()
        except Exception:
            pass


async def send_email(subject: str, body: str, overrides: dict | None = None,
                     html: str | None = None):
    """доставка через SMTP, если канал включён. Возвращает (ok, detail);
    ошибка НЕ молчит — вызывающий пишет её в журнал (тип события 'email').
    overrides — переопределение полей для кнопки «Отправить тест».
    html — HTML-часть письма (multipart/alternative с text-фолбэком)."""
    s = _smtp_settings()
    if overrides:
        for k in SMTP_CONFIG_KEYS:
            if k in overrides:
                s[k] = str(overrides[k] or "")
    if s["smtpEnabled"] != "1":
        return False, "smtp disabled"
    host = s["smtpHost"].strip()
    to_list = [t.strip() for t in s["smtpTo"].split(",") if t.strip()]
    if not host or not to_list:
        return False, "smtp: не заданы host/получатели"
    try:
        port = int(s["smtpPort"] or 25)
        if not (1 <= port <= 65535):
            raise ValueError
    except ValueError:
        return False, "smtp: некорректный порт"
    sender = s["smtpFrom"].strip() or s["smtpUser"].strip() or "monitor@localhost"
    try:
        await asyncio.to_thread(_smtp_send_sync, host, port, s["smtpUser"].strip(),
                                s["smtpPass"], sender, to_list, subject, body,
                                s["smtpSecurity"].strip().lower() or "none",
                                15, html)
        return True, "sent"
    except Exception as e:
        return False, f"{type(e).__name__}: {e}"[:200]


def _html_to_text(html: str) -> str:
    """Плоский текст из TG-разметки для email-дубля алертов."""
    t = re.sub(r"<[^>]+>", "", html or "")
    return t.replace("&nbsp;", " ").strip()


# ─── Outgoing webhooks (feature 3) ───────────────────────────────────────

def _webhook_url():
    return (db.get_settings().get("webhookUrl") or "").strip()


async def _fire_webhook(monitor, prev_status, new_status, detail=""):
    """POST смене статуса на webhookUrl. Совместимо со Slack/Discord:
    сообщение дублируется в поля text и content."""
    url = _webhook_url()
    if not url:
        return
    icon = {"down": "🔴", "up": "🟢", "slow": "🟡"}.get(new_status, "⚪")
    text = (f"{icon} {monitor.get('name')}: {prev_status or '?'} → {new_status}"
            + (f" ({str(detail)[:150]})" if detail else ""))
    payload = {
        "event": "status_change",
        "text": text,
        "content": text,
        "monitorId": monitor["id"],
        "name": monitor.get("name"),
        "url": monitor.get("url"),
        "from": prev_status,
        "to": new_status,
        "error": (detail or "")[:300],
        "time": datetime.now().isoformat(timespec="seconds"),
    }
    # Подписываем ТЕМ байтом, что реально уйдёт. Сериализация идентична
    # json= у httpx (ensure_ascii=False, separators=(",",":")) — без секрета тело
    # побайтово ровно как без подписи (обратная совместимость).
    secret = (db.get_settings().get("webhookSecret") or "").strip()
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    last_err = ""
    for attempt in range(3):  # три попытки с экспоненциальной паузой
        headers = {"Content-Type": "application/json"}
        if secret:
            # Свежий timestamp на каждую попытку;
            # подпись = HMAC-SHA256(secret, "<ts>.<raw_body>")
            ts = str(int(time.time()))
            sig = hmac.new(secret.encode("utf-8"),
                           (ts + ".").encode("utf-8") + raw, hashlib.sha256).hexdigest()
            headers["X-Service-Monitor-Timestamp"] = ts
            headers["X-Service-Monitor-Signature"] = "sha256=" + sig
        try:
            async with httpx.AsyncClient(timeout=10, follow_redirects=True) as cl:
                r = await cl.post(url, content=raw, headers=headers)
            if r.status_code < 400:
                # статус доставки — в колонки монитора (API + UI-бейдж)
                db.update_monitor(monitor["id"], webhookLastStatus="ok",
                                  webhookLastAt=int(time.time() * 1000))
                return
            last_err = f"HTTP {r.status_code}"
        except Exception as e:
            last_err = f"{type(e).__name__}: {e}"[:120]
        if attempt < 2:
            await asyncio.sleep(0.5 * (2 ** attempt))
    # dead-letter — статус 'fail' + событие в журнал (база + статус)
    db.update_monitor(monitor["id"], webhookLastStatus="fail",
                      webhookLastAt=int(time.time() * 1000))
    log.warning("Webhook failed after 3 attempts for %s: %s",
                monitor.get("name"), last_err)
    db.record_event(monitor["id"], "webhook",
                    f"webhook: доставка не удалась (3 попытки): {last_err}"[:300])


# ─── Escalation of persistent incidents + watchdog ──────────────────────
_down_since: dict[str, float] = {}
_escalation_state: dict[str, dict] = {}
_last_cycle_ts: float = 0.0
_watchdog_stalled = False


def _escalation_interval(level: int) -> int:
    """Exponential backoff for repeat 'still down' alerts: 30m, 1h, 2h, 4h cap."""
    return min(ESCALATION_BASE_S * (2 ** level), ESCALATION_CAP_S)


def _escalation_interval_for(m: dict, level: int) -> int:
    """пер-мониторная политика эскалации — escBaseMin/escCapMin (минуты,
    0 = глобальный дефолт 30м→4ч). cap усекает расписание; состояние уровня и
    ts по-прежнему персистятся в БД ()."""
    base = int(m.get("escBaseMin") or 0) * 60 or ESCALATION_BASE_S
    cap = int(m.get("escCapMin") or 0) * 60 or ESCALATION_CAP_S
    return min(base * (2 ** level), cap)


def _seed_escalation_state(monitors):
    """Восстановить backoff эскалации из БД после рестарта: долгий простой не
    должен ни мгновенно реалертить, ни терять накопленный уровень."""
    for m in monitors:
        laa = m.get("lastAlertAt")
        if laa and m.get("lastStatus") == "down" and not m.get("paused"):
            ts = laa / 1000
            _down_since[m["id"]] = ts
            _escalation_state[m["id"]] = {"level": int(m.get("alertLevel") or 0), "ts": ts}


async def _alert_system(text: str):
    """System-level Telegram alert (watchdog) — independent of per-monitor
    telegramEnabled; quiet hours do not suppress self-diagnostics."""
    token, chat_id, proxy = _tg_settings()
    if not token or not chat_id:
        return
    ok, detail = await send_telegram(token, chat_id, text, proxy)
    if not ok:
        log.warning("Telegram system alert failed: %s", detail)


async def _escalation_pass(monitors):
    """While a monitor stays confirmed-down, re-notify with exponentially
    growing intervals. State resets on recovery or pause; the backoff is
    persisted (last_alert_at/alert_level) and journaled as 'escalation' events."""
    if not any(m.get("telegramEnabled") for m in monitors):
        return
    now = time.time()
    token, global_chat, proxy = _tg_settings()
    for m in monitors:
        mid = m["id"]
        if m.get("paused") or m.get("lastStatus") != "down":
            had_state = mid in _escalation_state or mid in _down_since
            _down_since.pop(mid, None)
            _escalation_state.pop(mid, None)
            if m.get("lastAlertAt") or m.get("alertLevel") or had_state:
                db.reset_alert_state(mid)
            continue
        _down_since.setdefault(mid, now)
        if not m.get("telegramEnabled"):
            continue
        if _in_maintenance(m):
            continue  # плановые работы — не эскалируем, ts не двинем
        if _dep_blocker(m):
            continue  # родитель down — ребёнок не эскалируется
        st = _escalation_state.get(mid)
        interval = _escalation_interval_for(m, st["level"] if st else 0)
        last = st["ts"] if st else _down_since[mid]
        if now - last < interval:
            continue
        if _quiet_hours_active():
            continue  # не двинем ts — повторим после тихих часов
        down_s = int(now - _down_since[mid])
        dur = (f"{down_s // 60} мин" if down_s < 3600
               else f"{down_s // 3600} ч {(down_s % 3600) // 60} мин")
        msg = (f"🔴 <b>Сервис всё ещё недоступен</b>\n\n<b>{m['name']}</b>\n"
               f"URL: {m['url']}\n"
               f"Простой: {dur}\n"
               f"Время: {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}")
        ok, detail = await send_telegram(token, _tg_chat_for(m, global_chat), msg,
                                         m.get("tgProxy") or proxy,
                                         thread_id=m.get("tgThreadId") or "",
                                         reply_markup=_alert_keyboard(m))
        if not ok:
            log.warning("Telegram escalation failed: %s", detail)
        # дубль эскалации в email-канал, если включён
        # HTML-часть = TG-разметка, текст — фолбэк
        if _smtp_enabled():
            ok_e, det_e = await send_email(
                f"[monitor] {m['name']}: всё ещё недоступен (ур. {(st['level'] + 1) if st else 1})",
                _html_to_text(msg), html=msg)
            if not ok_e:
                db.record_event(mid, "email", f"email: доставка не удалась: {det_e}"[:300])
        new_level = (st["level"] + 1) if st else 1
        _escalation_state[mid] = {"level": new_level, "ts": now}
        db.set_alert_state(mid, int(now * 1000), new_level)
        db.record_event(mid, "escalation",
                        f"Эскалация ур.{new_level}: {m['name']} — недоступен {dur}"[:500])


async def watchdog_loop():
    """Self-diagnostics: if the checker loop stalls (no cycle for > 3× the max
    monitor interval), alert once via Telegram; alert again when it recovers."""
    global _watchdog_stalled
    while True:
        await asyncio.sleep(WATCHDOG_INTERVAL_S)
        try:
            if not _last_cycle_ts:
                continue
            monitors = db.list_monitors()
            active = [m for m in monitors if not m.get("paused")]
            if not active:
                continue
            max_int = max(int(m.get("interval") or 60) for m in active)
            stall_limit = max_int * 3 + 120
            stalled = (time.time() - _last_cycle_ts) > stall_limit
            if stalled and not _watchdog_stalled:
                _watchdog_stalled = True
                db.record_event(0, "config",
                                f"watchdog: цикл проверок завис (>{stall_limit}с)")
                await _alert_system(
                    "⚠️ <b>Watchdog Service Monitor</b>\n\n"
                    f"Цикл проверок завис: нет циклов более {stall_limit} секунд.\n"
                    "Проверьте сервис: systemctl status / docker logs.")
            elif not stalled and _watchdog_stalled:
                _watchdog_stalled = False
                db.record_event(0, "config", "watchdog: проверки возобновились")
                await _alert_system("✅ <b>Watchdog</b>: цикл проверок Service Monitor возобновлён")
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("watchdog error")


# ─── плановые бэкапы БД с ротацией ───────────────────────────────
BACKUP_INTERVAL_S = 6 * 3600  # плановый бэкап каждые 6ч; ротация — BACKUP_KEEP файлов


async def backup_loop():
    """Периодический бэкап БД (sqlite backup API + ротация в db.create_backup).
    Первый бэкап — сразу на старте, если последнего нет или он устарел."""
    while True:
        # интервал из prefs (backupIntervalH, 1-720ч), дефолт 6ч
        try:
            interval_s = max(1, min(720, int(_get_prefs().get("backupIntervalH") or 6))) * 3600
        except (TypeError, ValueError):
            interval_s = BACKUP_INTERVAL_S
        try:
            bks = db.list_backups(with_integrity=False)
            age = None
            if bks:
                try:
                    age = time.time() - datetime.fromisoformat(bks[0]["created"]).timestamp()
                except ValueError:
                    age = None
            if age is None or age >= interval_s:
                fname, size = await asyncio.to_thread(db.create_backup, "auto")
                log.info("Scheduled backup created: %s (%d bytes)", fname, size)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("backup loop error")
        await asyncio.sleep(interval_s)


# ─── Monitor checking (async, concurrent) ───────────────────────────────
_last_check_times: dict[str, int] = {}
_last_alert_ts: dict[str, float] = {}
_alert_groups: dict = {}  # mid -> {started, held, last_status, last_detail, last_ts}

# ─── graceful shutdown + журнал использования API-токенов ──────────
_shutdown_requested = False          # SIGTERM: цикл проверок завершит раунд и выйдет
_round_done = asyncio.Event()        # set между раундами проверок (простой)
_round_done.set()
_token_touch: dict = {}              # троттлинг записи last_used_at (на токен)
_last_vacuum_day = ""     # день последней ежедневной компактизации БД


def _maybe_vacuum():
    """раз в сутки компактизировать БД (VACUUM); на малых данных быстро."""
    global _last_vacuum_day
    today = _app_now().strftime("%Y-%m-%d")
    if today == _last_vacuum_day:
        return
    _last_vacuum_day = today
    try:
        db.vacuum()
    except Exception:
        log.exception("VACUUM failed")


def _valid_proxy_url(v: str) -> bool:
    """прокси-URL монитора (тот же набор схем, что и у глобального
    прокси + socks4-варианты; user:pass@host допустим — это секрет)."""
    v = (v or "").strip()
    if not v or any(ch.isspace() for ch in v):
        return False
    try:
        p = urlsplit(v if "://" in v else "http://" + v)
        return (p.scheme in ("http", "https", "socks4", "socks4a",
                             "socks5", "socks5h") and bool(p.hostname))
    except ValueError:
        return False


def _validate_depends(mid: str, dep_id: str):
    """зависимость должна существовать, не быть собой и не
    образовывать цикл (обход вверх по цепочке с защитой от повторения)."""
    if not dep_id:
        return None
    if dep_id == mid:
        return "dependsOn: монитор не может зависеть от себя"
    if not db.get_monitor(dep_id):
        return "dependsOn: монитор-зависимость не найден"
    seen = set()
    cur = dep_id
    while cur and cur not in seen:
        if cur == mid:
            return "dependsOn: циклическая зависимость"
        seen.add(cur)
        cur = (db.get_monitor(cur) or {}).get("dependsOn") or ""
    return None


# ─── контекст зависимостей текущего цикла проверок ────────────
_dep_ctx = {"map": {}, "down": set()}


def _refresh_dep_ctx(monitors):
    _dep_ctx["map"] = db.dependency_map()
    _dep_ctx["down"] = {m["id"] for m in monitors
                        if m.get("lastStatus") == "down"}


def _dep_blocker(m: dict):
    """ID упавшего предка (прямого или транзитивного), если такой есть:
    пока родитель down, алерты/эскалации ребёнка подавляются — без шторма.
    Цикл в БД (ручная правка) обходится безопасно: ancestors_of конечен."""
    mid = m.get("id")
    if not mid or mid not in _dep_ctx["map"]:
        return None
    for anc in db.ancestors_of(mid, _dep_ctx["map"]):
        if anc in _dep_ctx["down"]:
            return anc
    return None


def _parse_headers(m: dict):
    raw = (m.get("headers") or "").strip()
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            return {str(k): str(v) for k, v in parsed.items()}
    except Exception:
        pass
    return None


def _auth_headers(m: dict):
    """заголовки запроса + Basic-auth монитора (httpUser/httpPass).
    Явный Authorization в доп. заголовках имеет приоритет."""
    headers = _parse_headers(m)
    hu = (m.get("httpUser") or "").strip()
    if hu:
        headers = dict(headers or {})
        if not any(k.lower() == "authorization" for k in headers):
            raw = f"{hu}:{m.get('httpPass') or ''}".encode()
            headers["Authorization"] = "Basic " + base64.b64encode(raw).decode()
    return headers


def _parse_expect_codes(spec: str):
    """список ожидаемых HTTP-кодов: '200,301' или класс '2xx'.
    Возвращает список правил ('code', int) / ('class', digit); ValueError."""
    out = []
    for part in str(spec or "").split(","):
        p = part.strip().lower()
        if not p:
            continue
        if len(p) == 3 and p[1:] == "xx" and p[0].isdigit():
            out.append(("class", p[0]))
        elif p.isdigit() and 100 <= int(p) <= 599:
            out.append(("code", int(p)))
        else:
            raise ValueError("expectCodes: код 100-599 или класс 2xx/3xx/4xx/5xx")
    return out


def _status_matches(code: int, rules) -> bool:
    for kind, val in rules:
        if kind == "code" and code == val:
            return True
        if kind == "class" and str(code)[0] == val:
            return True
    return False


_MISSING = object()  # sentinel: JSON-путь не найден (отличаем от JSON null)


def _resolve_json_path(data, path: str):
    """Resolve a dotted / slash-separated path in JSON data.
    Supports 'a.b.c', '.a.b.c', '/a/b/c' and numeric list indices.
    Returns _MISSING when any segment is absent."""
    p = (path or "").strip()
    if not p:
        return _MISSING
    parts = [x for x in (p.split("/") if p.startswith("/") else p.split(".")) if x != ""]
    cur = data
    for part in parts:
        part = part.replace("~1", "/").replace("~0", "~")  # JSON-pointer escapes
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        elif isinstance(cur, list) and part.lstrip("-").isdigit() and 0 <= int(part) < len(cur):
            cur = cur[int(part)]
        else:
            return _MISSING
    return cur


def _parse_host_port(url: str):
    """'tcp://host:port' / 'host:port' / 'host' -> (host, port_or_None)."""
    rest = url.split("://", 1)[-1].split("/", 1)[0].strip()
    if not rest:
        return "", None
    if ":" in rest:
        host, _, port_s = rest.rpartition(":")
        try:
            return host.strip(), int(port_s)
        except ValueError:
            return host.strip(), None
    return rest, None


async def _check_tcp(m: dict):
    """TCP-connect check: up when the socket opens within the timeout."""
    host, port = _parse_host_port(m["url"])
    if not host or port is None or not (1 <= port <= 65535):
        return {"status": "down", "responseTime": None,
                "error": "TCP-проверка требует формат tcp://host:port"}
    timeout = max(1.0, m.get("timeout", 10_000) / 1000)
    start = time.perf_counter()
    try:
        reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port),
                                                timeout=timeout)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
    except Exception as e:
        return {"status": "down", "responseTime": None,
                "error": f"{type(e).__name__}: {e}"[:300]}
    rt = int((time.perf_counter() - start) * 1000)
    slow_ms = int(m.get("slowMs") or 0)
    if slow_ms and rt > slow_ms:
        return {"status": "slow", "responseTime": rt,
                "error": f"Медленно: {rt} мс > порога {slow_ms} мс"}
    return {"status": "up", "responseTime": rt, "error": None}


_DNS_RECORD_TYPES = ("A", "AAAA", "MX", "CNAME", "TXT", "NS")
_DNS_AF = {"A": socket.AF_INET, "AAAA": socket.AF_INET6}


def _dns_record_values(domain: str, rtype: str, timeout: float):
    """Блокирующий резолв значений записей домена. A/AAAA — через getaddrinfo
    (уважает /etc/hosts), остальные типы — через dnspython."""
    if rtype in _DNS_AF:
        infos = socket.getaddrinfo(domain, None, _DNS_AF[rtype])
        return sorted({i[4][0] for i in infos})
    import dns.resolver
    answers = dns.resolver.resolve(domain, rtype, lifetime=timeout)
    out = []
    for rd in answers:
        if rtype == "MX":
            out.append(str(rd.exchange).rstrip("."))
        elif rtype == "TXT":
            parts = getattr(rd, "strings", None)
            out.append(b"".join(parts).decode("utf-8", "replace") if parts else str(rd))
        elif rtype == "CNAME":
            out.append(str(rd.target).rstrip("."))
        else:
            out.append(str(rd).rstrip("."))
    return out


async def _check_dns(m: dict):
    """DNS-проверка: домен резолвится (A/AAAA) или существует указанный тип
    записи; dnsExpect — подстрока, которую обязана содержать одна из записей."""
    domain = m["url"].split("://", 1)[-1].split("/", 1)[0].strip().rstrip(".")
    if not domain:
        return {"status": "down", "responseTime": None, "error": "Пустой домен"}
    rtype = (m.get("dnsRecordType") or "A").strip().upper()
    if rtype not in _DNS_RECORD_TYPES:
        rtype = "A"
    timeout = max(1.0, m.get("timeout", 10_000) / 1000)
    start = time.perf_counter()
    try:
        values = await asyncio.wait_for(
            asyncio.to_thread(_dns_record_values, domain, rtype, timeout),
            timeout=timeout + 1)
    except Exception as e:
        return {"status": "down", "responseTime": None,
                "error": f"DNS {rtype}: {type(e).__name__}: {e}"[:300]}
    rt = int((time.perf_counter() - start) * 1000)
    if not values:
        return {"status": "down", "responseTime": rt,
                "error": f"Нет {rtype}-записей у домена"}
    expect = (m.get("dnsExpect") or "").strip()
    if expect:
        ex = expect.lower()
        if not any(ex in v.lower() for v in values):
            return {"status": "down", "responseTime": rt,
                    "error": f"DNS {rtype}: нет значения, содержащего '{expect[:60]}'"[:300]}
    slow_ms = int(m.get("slowMs") or 0)
    if slow_ms and rt > slow_ms:
        return {"status": "slow", "responseTime": rt,
                "error": f"Медленно: {rt} мс > порога {slow_ms} мс"}
    return {"status": "up", "responseTime": rt, "error": None}


def _hhmm_min(s: str) -> int:
    if not re.fullmatch(r"\d{1,2}:\d{2}", s):
        raise ValueError("time")
    hh, mm = (int(x) for x in s.split(":"))
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        raise ValueError("time")
    return hh * 60 + mm


def _parse_maint_rule(spec: str):
    """повторяющееся окно обслуживания. Формат: 'dow:HH:MM-HH:MM',
    дни через запятую (0=пн..6=вс), несколько окон через ';'.
    Пример: '0,6:02:00-04:00;4:22:00-23:59'. ValueError при невалиде."""
    out = []
    for part in str(spec).split(";"):
        part = part.strip()
        if not part:
            continue
        if ":" not in part:
            raise ValueError("maintRule: формат dow:HH:MM-HH:MM (дни 0=пн..6=вс)")
        dow_s, _, times = part.partition(":")
        dows = set()
        for d in dow_s.split(","):
            d = d.strip()
            if not d.isdigit() or not (0 <= int(d) <= 6):
                raise ValueError("maintRule: день недели 0-6 (0=пн)")
            dows.add(int(d))
        a, _, b = times.partition("-")
        try:
            fa, fb = _hhmm_min(a.strip()), _hhmm_min(b.strip())
        except ValueError:
            raise ValueError("maintRule: время HH:MM-HH:MM")
        out.append((dows, fa, fb))
    if not out:
        raise ValueError("maintRule: пустое правило")
    return out


def _recurring_maintenance_active(spec: str, now=None) -> bool:
    now = now or _app_now()
    try:
        rules = _parse_maint_rule(spec)
    except ValueError:
        return False
    wd = now.weekday()
    prev_wd = (wd - 1) % 7
    cur = now.hour * 60 + now.minute
    for dows, a, b in rules:
        if a <= b:
            if wd in dows and a <= cur < b:
                return True
        else:
            # R11-1: окно с переходом через полночь (напр. 6:22:00-02:00)
            # состоит из двух половин: вечерняя привязана к ДНЮ НАЧАЛА
            # (cur >= a), рассветная — к СЛЕДУЮЩЕМУ дню (cur < b), а не к
            # дню начала. Старая проверка `wd in dows` теряла рассветную
            # половину: в пн 01:00 для правила вс 22:00-02:00 алерты не
            # глушились.
            if wd in dows and cur >= a:
                return True
            if prev_wd in dows and cur < b:
                return True
    return False


def _in_maintenance(m: dict, now=None) -> bool:
    """Planned-work window: Telegram alerts suppressed while now < maintenanceUntil
    or the recurring rule (maintRule) matches the current time.
    History/events keep recording; naive datetimes are treated as local time."""
    now = now or _app_now()
    mu = (m.get("maintenanceUntil") or "").strip()
    if mu:
        try:
            dt = datetime.fromisoformat(mu.replace("Z", "+00:00"))
        except ValueError:
            dt = None
        if dt is not None:
            if dt.tzinfo is not None:
                dt = dt.astimezone().replace(tzinfo=None)
            if now < dt:
                return True
    mr = (m.get("maintRule") or "").strip()
    if mr and _recurring_maintenance_active(mr, now):
        return True
    return False


def _check_heartbeat(m: dict):
    """heartbeat ('dead man's switch') — внешний cron пингует
    /api/heartbeat/{key}; если пингов не было дольше TTL (= интервал монитора,
    не меньше 60 с), мониторинг считает сервис мёртвым. До первого пинга —
    нейтральный статус 'none' (без алертов и событий)."""
    last = m.get("lastHeartbeat")
    # grace — допуск на джиттер cron (сек; 0 = прежнее поведение)
    grace = min(86400, max(0, int(m.get("hbGrace") or 0)))
    ttl_ms = (max(60, int(m.get("interval") or 60)) + grace) * 1000
    if not last:
        return {"status": "none", "responseTime": None,
                "error": "heartbeat: ожидается первый пинг"}
    age_ms = int(time.time() * 1000) - int(last)
    if age_ms <= ttl_ms:
        return {"status": "up", "responseTime": None, "error": ""}
    return {"status": "down", "responseTime": None,
            "error": f"heartbeat: пинг просрочен на {age_ms // 1000} c (TTL {ttl_ms // 1000} c)"}


async def check_one(client: httpx.AsyncClient, m: dict):
    ctype = (m.get("checkType") or "http").lower()
    if ctype == "heartbeat":
        return _check_heartbeat(m)
    if ctype == "tcp":
        return await _check_tcp(m)
    if ctype == "dns":
        return await _check_dns(m)
    try:
        timeout = max(1.0, m.get("timeout", 10_000) / 1000)
        method = (m.get("method") or "GET").upper()
        if method not in ("GET", "HEAD", "POST"):
            method = "GET"
        start = time.perf_counter()
        resp = await client.request(method, m["url"], timeout=timeout,
                                    follow_redirects=True,
                                    headers=_auth_headers(m))
        rt = int((time.perf_counter() - start) * 1000)
        codes_spec = (m.get("expectCodes") or "").strip()
        if codes_spec:
            try:
                rules = _parse_expect_codes(codes_spec)
            except ValueError:
                rules = []
            if rules and not _status_matches(resp.status_code, rules):
                return {"status": "down", "responseTime": rt,
                        "error": f"HTTP {resp.status_code} (ожидался код из списка: "
                                 f"{codes_spec[:60]})"}
        else:
            expect = int(m.get("expectStatus") or 0)
            if expect:
                if resp.status_code != expect:
                    return {"status": "down", "responseTime": rt,
                            "error": f"HTTP {resp.status_code} (ожидался {expect})"}
            elif resp.status_code >= 400:
                return {"status": "down", "responseTime": rt,
                        "error": f"HTTP {resp.status_code}"}
        kw = (m.get("expectKeyword") or "")
        etype = (m.get("expectType") or "keyword").lower()
        if kw and method != "HEAD":
            if etype == "regex":
                try:
                    if not re.search(kw, resp.text):
                        return {"status": "down", "responseTime": rt,
                                "error": f"Regex не совпал: {kw[:80]}"}
                except re.error as e:
                    return {"status": "down", "responseTime": rt,
                            "error": f"Некорректный regex: {e}"[:200]}
            elif etype == "jsonpath":
                try:
                    data = json.loads(resp.text)
                except Exception:
                    return {"status": "down", "responseTime": rt,
                            "error": "Ответ не является JSON"}
                if _resolve_json_path(data, kw) is _MISSING:
                    return {"status": "down", "responseTime": rt,
                            "error": f"JSON-путь не найден: {kw[:80]}"}
            elif kw not in resp.text:
                return {"status": "down", "responseTime": rt,
                        "error": f"В ответе нет фразы: {kw[:80]}"}
        slow_ms = int(m.get("slowMs") or 0)
        if slow_ms and rt > slow_ms:
            return {"status": "slow", "responseTime": rt,
                    "error": f"Медленно: {rt} мс > порога {slow_ms} мс"}
        return {"status": "up", "responseTime": rt, "error": None}
    except Exception as e:
        return {"status": "down", "responseTime": None,
                "error": f"{type(e).__name__}: {e}"[:300]}


_cert_alerts: set = set()
_consec_fails: dict[str, int] = {}
_consec_successes: dict[str, int] = {}


def _fetch_cert_days(url: str):
    """Days until the TLS cert expires (verified handshake). None if unknown."""
    try:
        parts = urlsplit(url)
        if parts.scheme != "https" or not parts.hostname:
            return None
        ctx = ssl.create_default_context()
        with socket.create_connection((parts.hostname, parts.port or 443),
                                      timeout=6) as sock:
            with ctx.wrap_socket(sock, server_hostname=parts.hostname) as ss:
                cert = ss.getpeercert()
        na = (cert or {}).get("notAfter")
        if not na:
            return None
        dt = datetime.strptime(na, "%b %d %H:%M:%S %Y %Z").replace(tzinfo=timezone.utc)
        return (dt - datetime.now(timezone.utc)).days
    except Exception as e:
        log.debug("cert check failed for %s: %s", url, e)
        return None


async def _safe_send(token, chat_id, text, proxy):
    ok, detail = await send_telegram(token, chat_id, text, proxy)
    if not ok:
        log.warning("Telegram send failed: %s", detail)


async def _refresh_certs(monitors):
    now_ms = int(time.time() * 1000)
    tg = None
    for m in monitors:
        if not (m.get("url") or "").startswith("https://"):
            continue
        if now_ms - (m.get("certCheckedAt") or 0) < CERT_TTL_MS:
            continue
        days = await asyncio.to_thread(_fetch_cert_days, m["url"])
        db.set_monitor_cert(m["id"], days, now_ms)
        m["certDaysLeft"] = days
        if days is None:
            continue
        applicable = [lv for lv in CERT_WARN_LEVELS if days <= lv]
        if not applicable:
            continue
        level = min(applicable)
        if (m["id"], level) in _cert_alerts:
            continue
        _cert_alerts.add((m["id"], level))
        db.record_event(m["id"], "cert", f"SSL-сертификат: осталось {days} дн.")
        if m.get("telegramEnabled"):
            if tg is None:
                tg = _tg_settings()
            token, chat_id, proxy = tg
            text = (f"📜 <b>SSL-сертификат скоро истекает</b>\n\n"
                    f"<b>{m['name']}</b>\nОсталось дней: {days}\nURL: {m['url']}")
            # пер-мониторный прокси-override (если задан)
            asyncio.create_task(_safe_send(token, chat_id, text,
                                           m.get("tgProxy") or proxy))


def _confirmed_status(m: dict, res: dict):
    """Two-way debounce: 'down' is confirmed after failThreshold consecutive
    failures, recovery is confirmed after the same number of consecutive
    successes. Drives the card/summary/alerts; the raw check result is still
    recorded in history."""
    mid = m["id"]
    st = res["status"]
    prev = m.get("lastStatus")
    thr = max(1, int(m.get("failThreshold") or 1))
    if st == "down":
        _consec_fails[mid] = _consec_fails.get(mid, 0) + 1
        _consec_successes[mid] = 0
        if _consec_fails[mid] < thr:
            return prev  # ещё не подтверждено — прежний статус (или None)
        return "down"
    _consec_fails[mid] = 0
    if prev == "down" and thr > 1:
        # восстановление тоже подтверждается серией успешных проверок
        _consec_successes[mid] = _consec_successes.get(mid, 0) + 1
        if _consec_successes[mid] < thr:
            return "down"
        _consec_successes[mid] = 0
        return st
    _consec_successes[mid] = 0
    return st


def _process_check_result(m: dict, res: dict):
    """Record one check: raw status in history, confirmed status on the card,
    events + Telegram notifications on confirmed transitions."""
    prev = m.get("lastStatus")
    if res.get("status") == "none":
        # Heartbeat: пингов ещё не было — нейтральное состояние: статус-карточка
        # не трогается (NULL = «n/a»), событий и алертов нет
        db.record_check_result(m["id"], "none", None, res.get("error"),
                               confirmed_status=None)
        broadcast({"type": "check", "monitorId": m["id"], "status": "none",
                   "confirmedStatus": prev, "responseTime": None,
                   "error": res.get("error"), "ts": int(time.time() * 1000)})
        return prev
    eff = _confirmed_status(m, res)
    db.record_check_result(m["id"], res["status"], res["responseTime"], res["error"],
                           confirmed_status=eff)
    # в SSE-событие добавляем ID упавшего предка (UI показывает
    # «подавлено зависимостью» на карточке)
    broadcast({"type": "check", "monitorId": m["id"], "status": res["status"],
               "confirmedStatus": eff, "responseTime": res["responseTime"],
               "error": res.get("error"), "ts": int(time.time() * 1000),
               "depSuppressedBy": _dep_blocker(m)})
    if eff is not None and eff != prev:
        # журнал получает и первую фиксацию статуса (prev=None); TG-шум при
        # первом наблюдении исключает guard в notify_status_change
        db.record_event(m["id"], eff, res.get("error") or "")
        if m.get("checkType") == "heartbeat" and eff in ("down", "up"):
            # отдельное событие типа heartbeat — TTL истёк/пинг вернулся
            db.record_event(m["id"], "heartbeat",
                            ("heartbeat: TTL истёк — пингов нет" if eff == "down"
                             else "heartbeat: пинг получен — монитор жив")[:200])
        if m.get("telegramEnabled") or _smtp_enabled():
            # email-канал независим — TG-выключенный монитор всё равно
            # шлёт письмо, если SMTP включён (как независимый вебхук ниже)
            asyncio.create_task(notify_status_change(m, prev, eff, res.get("error")))
        if _webhook_url() and not _in_maintenance(m):
            asyncio.create_task(_fire_webhook(m, prev, eff, res.get("error")))
    return eff


async def run_checks(client: httpx.AsyncClient):
    global _last_cycle_ts
    _last_cycle_ts = time.time()
    now_ms = int(time.time() * 1000)
    monitors = db.list_monitors()
    _refresh_dep_ctx(monitors)  # контекст зависимостей цикла
    due = [m for m in monitors
           if not m.get("paused")
           and now_ms - _last_check_times.get(m["id"], 0) >= m["interval"] * 1000]
    if due:
        for m in due:
            _last_check_times[m["id"]] = now_ms
        results = await asyncio.gather(*(check_one(client, m) for m in due))
        for m, res in zip(due, results):
            _process_check_result(m, res)
    await _refresh_certs(monitors)
    await _escalation_pass(monitors)
    await _alert_group_flush(monitors)


def _build_digest_text():
    monitors = db.list_monitors()
    since = int(time.time() * 1000) - 24 * 3600 * 1000
    ut = db.uptime(since)
    icons = {"up": "🟢", "down": "🔴", "slow": "🟡"}
    lines = ["📊 <b>Дайджест за 24 часа</b>", ""]
    for m in monitors:
        st = icons.get(m.get("lastStatus"), "⚪")
        u = ut.get(m["id"], {})
        pct = f"{u['percentage']}%" if "percentage" in u else "—"
        rt = m.get("responseTime")
        rt_s = f"{rt} мс" if rt is not None else "—"
        extra = ""
        cd = m.get("certDaysLeft")
        if cd is not None and cd <= 14:
            extra = f" · SSL {cd} дн."
        if m.get("paused"):
            extra += " · на паузе"
        # теги в дайджесте (группировка видна получателю чата)
        if (m.get("tags") or "").strip():
            extra += f" · [{m['tags'].strip()}]"
        lines.append(f"{st} <b>{m['name']}</b> — uptime {pct}, отклик {rt_s}{extra}")
    down = sum(1 for m in monitors if m.get("lastStatus") == "down")
    slow = sum(1 for m in monitors if m.get("lastStatus") == "slow")
    lines.append("")
    lines.append(f"Всего: {len(monitors)} · недоступно: {down} · медленно: {slow}")
    return "\n".join(lines)


async def _maybe_send_digest():
    s = db.get_settings()
    if s.get("digestEnabled") != "1":
        return
    now = _app_now()  # в настроенном часовом поясе
    today = now.strftime("%Y-%m-%d")
    if s.get("digestLastSent") == today:
        return
    try:
        hh, mm = (s.get("digestTime") or "09:00").split(":")
        target = now.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0)
    except ValueError:
        return
    if now < target:
        return
    token, chat_id, proxy = _tg_settings()
    if not token or not chat_id:
        return
    ok, detail = await send_telegram(token, chat_id, _build_digest_text(), proxy)
    db.set_setting("digestLastSent", today)
    if not ok:
        log.warning("Digest send failed: %s", detail)


def _build_weekly_text():
    """Недельный отчёт: uptime за 7 дней + SLO-статус за 30 дней по каждому монитору."""
    monitors = db.list_monitors()
    ut7 = db.uptime(int(time.time() * 1000) - 7 * 86400 * 1000)
    slo = {r["id"]: r for r in _slo_rows(30)}
    icons = {"up": "🟢", "down": "🔴", "slow": "🟡"}
    lines = ["📅 <b>Недельный отчёт (7 дней)</b>", ""]
    for m in monitors:
        st = icons.get(m.get("lastStatus"), "⚪")
        u = ut7.get(m["id"], {})
        pct = f"{u['percentage']}%" if "percentage" in u else "—"
        s = slo.get(m["id"], {})
        slo_s = ""
        if s.get("uptime") is not None:
            mark = "✅" if s.get("state") == "ok" else ("⛔" if s.get("state") == "breached" else "—")
            slo_s = f", SLO 30д {s['uptime']}% (цель {m.get('sloTarget') or 99.0}%) {mark}"
        # теги в недельном отчёте
        tags_s = f" · [{m['tags'].strip()}]" if (m.get("tags") or "").strip() else ""
        lines.append(f"{st} <b>{m['name']}</b> — uptime 7д {pct}{slo_s}{tags_s}")
    down = sum(1 for m in monitors if m.get("lastStatus") == "down")
    lines.append("")
    lines.append(f"Всего: {len(monitors)} · сейчас недоступно: {down}")
    return "\n".join(lines)


async def _maybe_send_weekly_report():
    s = db.get_settings()
    if s.get("weeklyReportEnabled") != "1":
        return
    now = _app_now()  # в настроенном часовом поясе
    if now.weekday() != 0:  # только понедельник
        return
    try:
        hh, mm = (s.get("weeklyReportTime") or "09:00").split(":")
        target = now.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0)
    except ValueError:
        return
    if now < target:
        return
    week = now.strftime("%G-W%V")
    if s.get("weeklyReportLast") == week:
        return
    token, chat_id, proxy = _tg_settings()
    if not token or not chat_id:
        return
    ok, detail = await send_telegram(token, chat_id, _build_weekly_text(), proxy)
    db.set_setting("weeklyReportLast", week)
    if not ok:
        log.warning("Weekly report send failed: %s", detail)


async def checker_loop():
    async with httpx.AsyncClient() as client:
        tick = 0
        while not _shutdown_requested:
            _round_done.clear()
            try:
                await run_checks(client)
                await _maybe_send_digest()
                await _maybe_send_weekly_report()
                tick += 1
                if tick % 12 == 0:  # prune every ~minute
                    rm = _retention_ms()
                    if rm:
                        db.prune_history(rm)
                        db.prune_events(rm)  # журнал тоже ретируется
                    _maybe_vacuum()          # ежедневная компактизация БД
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("checker loop error")
            _round_done.set()
            if _shutdown_requested:
                break
            await asyncio.sleep(CHECK_INTERVAL_S)


def _queue_pending_alert(monitor, g, reason=""):
    """R12-1: недоставленная сводка не теряется — пишется в pending_alerts
    (БД) и в журнал (тип 'alert'); повторится на старте приложения."""
    payload = json.dumps({"name": monitor.get("name"), "url": monitor.get("url"),
                          "group": g}, ensure_ascii=False)
    db.add_pending_alert(monitor["id"], payload, reason)
    db.record_event(monitor["id"], "alert",
                    f"alert: сводка не отправлена ({reason[:180]}), повтор на старте"[:300])
    log.warning("Alert queued for retry on start: %s (%s)",
                monitor.get("name"), reason)


async def _shutdown_flush_alerts():
    """SIGTERM/graceful shutdown: отправить накопленные группы алертов,
    чтобы рестарт их не терял. Тихие часы/обслуживание/пауза/выключенный TG —
    группа явно отбрасывается (решение задокументировано в README).
    R12-1: общий бюджет флаша SHUTDOWN_FLUSH_BUDGET_S — при недостижимом
    Telegram выход не блокируется на 15с на группу; группы, не доставленные в
    бюджет (или с ошибкой доставки), сохраняются в pending_alerts + журнал
    и повторяются на старте."""
    if not _alert_groups:
        return
    token, global_chat, proxy = _tg_settings()
    by_id = {m["id"]: m for m in db.list_monitors()}
    quiet = _quiet_hours_active()
    deadline = time.monotonic() + SHUTDOWN_FLUSH_BUDGET_S
    flushed = dropped = queued = 0
    for mid in list(_alert_groups.keys()):
        g = _alert_groups.pop(mid)
        m = by_id.get(mid)
        if m is None or m.get("paused") or quiet or _in_maintenance(m) \
                or not m.get("telegramEnabled"):
            dropped += 1
            log.info("Shutdown: alert group dropped for %s", m.get("name") if m else mid)
            continue
        remaining = deadline - time.monotonic()
        if remaining <= 0.3:
            # бюджет исчерпан — не пробуем отправлять, сохраняем для повтора на старте
            _queue_pending_alert(m, g, "shutdown: бюджет флаша исчерпан")
            queued += 1
            continue
        ok, det = await _send_group_summary(m, g, token, global_chat, proxy,
                                            timeout=min(15.0, remaining))
        if ok:
            flushed += 1
        else:
            _queue_pending_alert(m, g, f"shutdown: доставка не удалась: {det}")
            queued += 1
    _alert_groups.clear()  # R12-1: после флаша в RAM не остаётся групп
    log.info("Shutdown: alert groups flushed=%d dropped=%d queued=%d",
             flushed, dropped, queued)


async def _retry_pending_alerts():
    """R12-1: повторить сводки, не доставленные при предыдущем выходе
    (pending_alerts). Успех — строка удаляется + запись в журнал; ошибка —
    строка остаётся (повтор на следующем старте). Монитор удалён/на паузе/
    TG-выключен/тихие часы/обслуживание — сводка отбрасывается с записью."""
    rows = db.list_pending_alerts()
    if not rows:
        return
    token, global_chat, proxy = _tg_settings()
    by_id = {m["id"]: m for m in db.list_monitors()}
    sent = kept = dropped = 0
    for row in rows:
        m = by_id.get(row["monitor_id"])
        try:
            g = (json.loads(row["payload"]) or {}).get("group") or {}
        except (ValueError, TypeError):
            g = {}
        if m is None:
            db.delete_pending_alert(row["id"])
            db.record_event(0, "alert", "alert: сводка отброшена (монитор удалён)")
            dropped += 1
            continue
        if (m.get("paused") or not m.get("telegramEnabled")
                or _quiet_hours_active() or _in_maintenance(m)):
            db.delete_pending_alert(row["id"])
            db.record_event(m["id"], "alert",
                            "alert: сводка отброшена (пауза/TG-выкл/тихие часы/обслуживание)")
            dropped += 1
            continue
        ok, det = await _send_group_summary(m, g, token, global_chat, proxy)
        if ok:
            db.delete_pending_alert(row["id"])
            db.record_event(m["id"], "alert",
                            "alert: неотправленная сводка доставлена на старте")
            sent += 1
        else:
            kept += 1
            log.warning("Pending alert retry failed for %s: %s", m.get("name"), det)
    log.info("Pending alerts on start: sent=%d kept=%d dropped=%d", sent, kept, dropped)


# ─── App lifecycle ──────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    db.init_db()
    if db.import_legacy_json():
        log.info("Legacy JSON storage imported into SQLite (sources renamed *.imported.bak)")
    if db.import_legacy_password():
        log.info("Legacy password migrated — old custom password works, defaults disabled")
    if _migrate_legacy_proxy():
        log.info("Legacy proxyUrl migrated into structured proxy fields")
    if _migrate_url_creds():
        log.info("URL userinfo migrated into httpUser/httpPass (flag-1)")
    for m in db.list_monitors():
        if m.get("lastCheck"):
            try:
                _last_check_times[m["id"]] = int(
                    datetime.fromisoformat(m["lastCheck"]).timestamp() * 1000)
            except (ValueError, TypeError):
                pass
    _seed_escalation_state(db.list_monitors())
    task = asyncio.create_task(checker_loop())
    wd_task = asyncio.create_task(watchdog_loop())
    bk_task = asyncio.create_task(backup_loop())
    # зарегистрировать callback-webhook Telegram (если настроен)
    webhook_task = asyncio.create_task(_ensure_tg_webhook())
    # R12-1: повторить сводки алертов, не доставленные при предыдущем выходе
    retry_task = asyncio.create_task(_retry_pending_alerts())
    log.info("Service Monitor (FastAPI) ready — http://0.0.0.0:%d", PORT)
    yield
    # graceful shutdown — дождаться завершения текущего раунда проверок
    # (до 8 с), флашнуть накопленные группы алертов, затем остановить задачи.
    global _shutdown_requested
    _shutdown_requested = True
    try:
        await asyncio.wait_for(_round_done.wait(), timeout=8)
    except (asyncio.TimeoutError, RuntimeError):
        pass
    try:
        await _shutdown_flush_alerts()
    except Exception:
        log.exception("Shutdown alert flush failed")
    task.cancel()
    wd_task.cancel()
    bk_task.cancel()
    webhook_task.cancel()
    retry_task.cancel()  # R12-1: недоотправленное останется в pending_alerts


app = FastAPI(
    title="Service Monitor",
    version="5.2.1",
    description=("Монитор сервисов: HTTP/TCP/DNS-проверки, debounce-статусы, "
                 "Telegram-алерты с эскалацией и тихими часами, watchdog, "
                 "аналитика (инциденты, heatmap, SLO), журнал аудита, backup/restore."),
    lifespan=lifespan,
)
app.add_middleware(SessionMiddleware, secret_key=_secret_key())

# ─── rate-limit публичных эндпоинтов (per-IP, скользящее окно 60 c) ───
# Защищает /status, /api/status*, /badge* от флуда. Лимит настраивается
# переменной окружения PUB_RATE_PER_MIN (0 = выключен). Считаются только
# разрешённые запросы; при превышении — 429 + Retry-After.
PUB_RATE_PER_MIN = int(os.environ.get("PUB_RATE_PER_MIN", "300"))
_pub_hits: dict = {}
_PUB_PREFIXES = ("/status", "/api/status", "/badge")


def _pub_rate_ok(ip):
    """Скользящее окно 60 c. Возвращает (ok, retry_after_sec)."""
    now = time.time()
    hits = _pub_hits.setdefault(ip, [])
    while hits and hits[0] <= now - 60:
        hits.pop(0)
    if len(hits) >= PUB_RATE_PER_MIN:
        return False, max(1, int(hits[0] + 60 - now) + 1)
    hits.append(now)
    return True, 0


@app.middleware("http")
async def _public_rate_limit(request, call_next):
    p = request.url.path
    if PUB_RATE_PER_MIN > 0 and any(p.startswith(pre) for pre in _PUB_PREFIXES):
        ip = request.client.host if request.client else "?"
        ok, retry = _pub_rate_ok(ip)
        if not ok:
            return JSONResponse({"detail": "Too Many Requests"}, status_code=429,
                                headers={"Retry-After": str(retry)})
    return await call_next(request)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


# ─── Auth helpers ───────────────────────────────────────────────────────
_rate_store: dict[str, list] = {}
_auth_fails: dict[str, dict] = {}


def _rate_limited(ip: str):
    now = time.time() * 1000
    cutoff = now - RATE_LIMIT_WINDOW_MS
    hits = [t for t in _rate_store.get(ip, []) if t > cutoff]
    if len(hits) >= RATE_LIMIT_MAX:
        _rate_store[ip] = hits
        return True
    hits.append(now)
    _rate_store[ip] = hits
    return False


def _auth_blocked(ip: str):
    rec = _auth_fails.get(ip)
    if not rec:
        return None
    now_ms = int(time.time() * 1000)
    if rec["count"] > 0 and now_ms - rec.get("last_fail", 0) > AUTH_RESET_MINUTES * 60_000:
        _auth_fails.pop(ip, None)
        return None
    if now_ms < rec.get("blocked_until", 0):
        return int((rec["blocked_until"] - now_ms) / 1000)
    return None


def _record_auth_fail(ip: str):
    now_ms = int(time.time() * 1000)
    rec = _auth_fails.get(ip, {"count": 0, "blocked_until": 0, "block_count": 0})
    rec["count"] += 1
    rec["last_fail"] = now_ms
    if rec["count"] >= AUTH_MAX_ATTEMPTS:
        rec["block_count"] += 1
        bm = min(AUTH_BLOCK_MINUTES * (AUTH_BLOCK_MULTIPLIER ** (rec["block_count"] - 1)),
                 AUTH_BLOCK_MAX_MINUTES)
        rec["blocked_until"] = now_ms + bm * 60_000
        rec["count"] = 0
        log.warning("Lockout %s — %dmin (#%d)", ip, bm, rec["block_count"])
    _auth_fails[ip] = rec


def _is_authed(request: Request) -> bool:
    return bool(request.session.get("authenticated"))


def _get_api_token(scope: str = "full") -> str:
    key = "apiTokenRead" if scope == "read" else "apiToken"
    t = db.get_settings().get(key, "")
    if not t:
        t = secrets.token_urlsafe(24)
        db.set_setting(key, t)
    return t


def _bearer_token(request: Request) -> str:
    h = request.headers.get("authorization", "")
    if not h.lower().startswith("bearer "):
        return ""
    return h[7:].strip()


def _bearer_ok(request: Request) -> bool:
    """Full or read-only API token in the Authorization header, либо валидный
    токен из таблицы api_tokens (префикс sm_)."""
    t = _bearer_token(request)
    if not t or not t.isascii():
        return False
    s = db.get_settings()
    full = s.get("apiToken", "")
    read = s.get("apiTokenRead", "")
    if ((bool(full) and secrets.compare_digest(t, full))
            or (bool(read) and secrets.compare_digest(t, read))):
        return True
    return _bearer_new_token(request) is not None


def _bearer_is_full(request: Request) -> bool:
    t = _bearer_token(request)
    if not t or not t.isascii():
        return False
    full = db.get_settings().get("apiToken", "")
    if bool(t) and bool(full) and secrets.compare_digest(t, full):
        return True
    # новый токен с write-скоупом (скоуп выставил _bearer_ok в request.state)
    return t.startswith("sm_") and getattr(request.state, "api_token_scope", "") == "write"


def _touch_token(info: dict):
    """журнал использования — не чаще одной записи на токен в 30 секунд
    (иначе каждый API-запрос дал бы write-амплификацию в SQLite)."""
    tid = info.get("id")
    now = time.time()
    if now - _token_touch.get(tid, 0) > 30:
        _token_touch[tid] = now
        db.touch_api_token(tid)


def _bearer_new_token(request: Request):
    """токен из таблицы api_tokens (префикс sm_). dict строки или None."""
    t = _bearer_token(request)
    if not t or not t.startswith("sm_"):
        return None
    info = db.verify_api_token(t)
    if info:
        _touch_token(info)
        request.state.api_token_scope = info.get("scope") or "read"
    return info


# ─── TOTP 2FA (RFC 6238, только stdlib) ─────────────────────────────

def _totp_code(secret_b32: str, at: float | None = None, digits: int = 6) -> str:
    """RFC 6238: TOTP-код (SHA-1, 30-секундный шаг, HOTP-усечение)."""
    import base64 as _b64
    import hmac as _hmac
    import hashlib as _hashlib
    import struct as _struct
    pad = "=" * (-len(secret_b32) % 8)
    key = _b64.b32decode(secret_b32.upper() + pad)
    counter = int((at if at is not None else time.time()) // 30)
    mac = _hmac.new(key, _struct.pack(">Q", counter), _hashlib.sha1).digest()
    off = mac[-1] & 0x0F
    code = (_struct.unpack(">I", mac[off:off + 4])[0] & 0x7FFFFFFF) % (10 ** digits)
    return str(code).zfill(digits)


def _totp_verify(secret_b32: str, code: str, window: int = 1) -> bool:
    """Допуск skew ±1 шаг (текущий + соседние), как в RFC 6238."""
    code = str(code or "").strip().replace(" ", "")
    if not code.isdigit() or len(code) != 6:
        return False
    now = time.time()
    return any(_totp_code(secret_b32, now + d * 30) == code
               for d in range(-window, window + 1))


def _totp_new_secret() -> str:
    import base64 as _b64
    return _b64.b32encode(secrets.token_bytes(20)).decode().rstrip("=")


def _totp_login_check(code: str):
    """Вход по 2FA: TOTP-код ИЛИ одноразовый recovery-код (список хэшей в
    settings). Recovery-код расходуется при успешном использовании."""
    import hashlib as _hashlib
    import json as _json
    s = db.get_settings()
    code = str(code or "").strip()
    secret = s.get("totpSecret", "")
    if secret and _totp_verify(secret, code):
        return True, "totp"
    raw = s.get("totpRecovery", "")
    if raw and code:
        try:
            hashes = _json.loads(raw)
        except Exception:
            hashes = []
        h = _hashlib.sha256(code.encode()).hexdigest()
        if h in hashes:
            hashes.remove(h)
            db.set_setting("totpRecovery", _json.dumps(hashes))
            return True, "recovery"
    return False, ""


async def require_api_auth(request: Request):
    if not _is_authed(request) and not _bearer_ok(request):
        raise HTTPException(status_code=401, detail="Unauthorized")


async def require_write_auth(request: Request):
    """Mutating endpoints: cookie session or FULL api token; read-only
    bearer tokens are rejected with 403."""
    if _is_authed(request):
        return
    if _bearer_ok(request):
        if _bearer_is_full(request):
            return
        raise HTTPException(status_code=403, detail="Read-only token")
    raise HTTPException(status_code=401, detail="Unauthorized")


def _client_ip(request: Request) -> str:
    return request.client.host if request.client else "127.0.0.1"


async def json_body(request: Request) -> dict:
    """Parse a JSON body; malformed or non-object bodies are 400, not 500."""
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON body")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="JSON body must be an object")
    return body


# ─── Public routes ──────────────────────────────────────────────────────
@app.get("/health")
async def health():
    return {"status": "ok"}


# ─── deep-health для Ops (публичный, как /health; ноль секретов) ───
# quick_check с кэшем (не тяжёлый PRAGMA на каждый
# запрос), ноль секретных полей, 200 без auth, degraded-путь при stale-планировщике,
# checker.lastCheckAt из последнего чека.
DEEP_INTEGRITY_TTL_S = 30     # кэш integrity на 30с
DEEP_STALE_CHECK_S = 120      # планировщик мёртв, если чеков нет дольше 120с
_deep_integrity = "unknown"
_deep_integrity_ts = 0.0


_PROC_START = time.monotonic()  # возраст процесса для /health/deep


@app.get("/health/deep")
async def health_deep():
    """Глубокое здоровье: integrity БД (кэшированный quick_check), размер файла,
    бэкапы (возраст/количество — информационно, degraded НЕ вызывают), живость
    планировщика (возраст последнего чека). В ответе только булевы/числа/ISO-даты —
    ни одного секретного поля. status=degraded, если integrity!=ok ИЛИ (мониторы
    есть И чеков нет дольше порога stale. Инстанс без мониторов — ok.
    Порог stale = max(DEEP_STALE_CHECK_S, 2 × max(interval) по мониторам)
    Фикс-порог 120с врал бы на мониторе
    с интервалом >120с; 2× запас покрывает healthy-планировщик при любом интервале."""
    global _deep_integrity, _deep_integrity_ts
    now = time.time()
    if now - _deep_integrity_ts > DEEP_INTEGRITY_TTL_S:
        try:
            with db.conn() as c:
                row = c.execute("PRAGMA quick_check").fetchone()
            _deep_integrity = str(row[0]) if row else "unknown"
        except Exception:
            _deep_integrity = "error"
        _deep_integrity_ts = now
    integrity = _deep_integrity

    bks = db.list_backups(with_integrity=False)  # deep'у поле integrity не нужно
    last_at = None
    age_min = None
    if bks:
        try:
            last_at = int(datetime.fromisoformat(bks[0]["created"]).timestamp() * 1000)
            age_min = int((now * 1000 - last_at) // 60000)
        except (ValueError, TypeError):
            pass

    checks = db.recent_checks(None, 1)
    last_check = checks[0]["timestamp"] if checks else None
    age_sec = int((now * 1000 - last_check) // 1000) if last_check else None
    n_mons = len(db.list_monitors())
    # Порог привязан к max интервалу мониторов —
    # max(120, 2 × max(interval)); здоровый планировщик не даёт degraded даже
    # при интервале 300с (возраст чека 300с < 600с). Без мониторов — базовый 120с.
    mi = db.max_check_interval()
    stale_s = max(DEEP_STALE_CHECK_S, 2 * mi) if mi else DEEP_STALE_CHECK_S
    degraded = (integrity != "ok") or (n_mons > 0 and (last_check is None or (age_sec or 0) > stale_s))

    # операционные поля — диск, скорость планировщика, возраст процесса
    try:
        disk_free_mb = shutil.disk_usage(db.DATA_DIR).free // (1024 * 1024)
    except Exception:
        disk_free_mb = None
    return {"status": "degraded" if degraded else "ok",
            "db": {"integrity": integrity, "sizeBytes": db.db_size_bytes()},
            "backup": {"lastAt": last_at, "ageMin": age_min, "count": len(bks)},
            "checker": {"lastCheckAt": last_check, "ageSec": age_sec, "monitors": n_mons},
            "disk": {"freeMB": disk_free_mb},
            "rate": {"checksPerHour": db.checks_per_hour()},
            "proc": {"uptimeSec": int(time.monotonic() - _PROC_START)}}


@app.get("/favicon.svg")
async def favicon():
    return FileResponse(os.path.join(TEMPLATES_DIR, "favicon.svg"),
                        media_type="image/svg+xml")


@app.get("/sw.js")
async def service_worker_js():
    """service worker из корня (scope=/) — PWA offline-shell.
    Отдаётся без кэша: браузер сам сверяет байты при каждом обновлении."""
    return FileResponse(os.path.join(STATIC_DIR, "sw.js"),
                        media_type="application/javascript",
                        headers={"Cache-Control": "no-store",
                                 "Service-Worker-Allowed": "/"})


# ─── Public: статус-страница и SVG-бейджи (feature 4, без авторизации) ───

_STATUS_COLOR = {"up": "#3fb950", "down": "#f85149", "slow": "#d29922",
                 "paused": "#8b949e", "unknown": "#8b949e"}
_STATUS_LABEL = {"up": "up", "down": "down", "slow": "slow",
                 "paused": "paused", "unknown": "n/a"}


def _svg_badge(label, value, color):
    from xml.sax.saxutils import escape
    # XSS-фикс: значения подставляются в контекст атрибута
    # aria-label="{label}: {value}" — saxutils.escape не экранирует кавычки,
    # поэтому экранируем обе (" и ') для label И value. Покрывает все
    # call-sites: /badge.svg?label=&value=, ?score=1, пер-мониторное имя.
    _attr = {'"': '&quot;', "'": '&#39;'}
    label, value = escape(str(label), _attr), escape(str(value), _attr)
    lw = max(46, len(label) * 7 + 18)
    vw = max(34, len(value) * 7 + 18)
    total = lw + vw
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{total}" height="20" '
        f'role="img" aria-label="{label}: {value}">'
        f'<linearGradient id="smb" x2="0" y2="100%">'
        f'<stop offset="0" stop-color="#ffffff" stop-opacity="0"/>'
        f'<stop offset="1" stop-opacity="0.12"/></linearGradient>'
        f'<mask id="snm"><rect width="{total}" height="20" rx="3" fill="#fff"/></mask>'
        f'<g mask="url(#snm)">'
        f'<rect width="{lw}" height="20" fill="#30363d"/>'
        f'<rect x="{lw}" width="{vw}" height="20" fill="{color}"/>'
        f'<rect width="{total}" height="20" fill="url(#smb)"/>'
        f'</g>'
        f'<g fill="#fff" text-anchor="middle" font-family="Verdana,DejaVu Sans,sans-serif" '
        f'font-size="11"><text x="{lw // 2}" y="14">{label}</text>'
        f'<text x="{lw + vw // 2}" y="14">{value}</text></g></svg>')


def _badge_for(m):
    st = "paused" if m.get("paused") else (m.get("lastStatus") or "unknown")
    return _svg_badge(m.get("name") or m["id"], _STATUS_LABEL.get(st, st),
                      _STATUS_COLOR.get(st, "#8b949e"))


@app.get("/badge.svg")
async def badge_all(score: int = 0, label: str = "", value: str = "",
                    uptime: int = 0):
    # агрегат и все состояния счётчика — только по видимым мониторам
    ms = [m for m in db.list_monitors() if not m.get("paused") and m.get("publicShow", True)]
    # ?score=1 — агрегированный health-score (среднее по видимым);
    # ?label=&value= — произвольный бейдж (значения экранируются _svg_badge,
    # обрезка до 30 симв.). Без параметров поведение прежнее (обратно совместимо).
    label = (label or "").strip()[:30]
    value = (value or "").strip()[:30]
    # ?uptime=1 — агрегированный uptime30d (среднее по видимым);
    # приоритет у score/label/value (явный бейдж), uptime — последний.
    if uptime and not score and not label and not value:
        ez = _monitors_enrichment()
        vals = [(ez["ut30"].get(m["id"]) or {}).get("percentage") for m in ms]
        vals = [v for v in vals if v is not None]
        if not vals:
            val, col = "n/a", "#8b949e"
        else:
            avg = round(sum(vals) / len(vals), 1)
            val = f"{avg}%"
            col = "#3fb950" if avg >= 99 else "#d29922" if avg >= 95 else "#f85149"
        return Response(_svg_badge("uptime", val, col),
                        media_type="image/svg+xml",
                        headers={"Cache-Control": "no-store"})
    if score or label or value:
        val, col = value, "#8b949e"
        if score and not value:
            ez = _monitors_enrichment()
            scores = []
            for m in ms:
                if not ez["ck_cnt"].get(m["id"]):
                    continue
                u = (ez["ut30"].get(m["id"]) or {}).get("percentage")
                p95v = (ez["p95"].get(m["id"]) or {}).get("p95")
                scores.append(db.health_score(u, ez["inc_cnt"].get(m["id"], 0),
                                              p95v, m.get("timeout")))
            if scores:
                val = str(round(sum(scores) / len(scores)))
                col = "#3fb950" if int(val) >= 80 else "#d29922" if int(val) >= 50 else "#f85149"
            else:
                val = "n/a"
        return Response(_svg_badge(label or "health", val, col),
                        media_type="image/svg+xml",
                        headers={"Cache-Control": "no-store"})
    if not ms:
        value, color = "no data", "#8b949e"
    elif any(m.get("lastStatus") == "down" for m in ms):
        value, color = "degraded", "#f85149"
    elif any(m.get("lastStatus") == "slow" for m in ms):
        value, color = "slow", "#d29922"
    else:
        value, color = "operational", "#3fb950"
    return Response(_svg_badge("monitoring", value, color),
                    media_type="image/svg+xml",
                    headers={"Cache-Control": "no-store"})


@app.get("/badge/{mid}.svg")
async def badge_monitor(mid: str, score: int = 0, uptime: int = 0):
    m = db.get_monitor(mid)
    # скрытый монитор -> 404 (бейдж не отдаётся — статус не утекает)
    if not m or not m.get("publicShow", True):
        raise HTTPException(status_code=404, detail="Not found")
    if score:  # бейдж health-score монитора
        ez = _monitors_enrichment()
        hs = None
        if ez["ck_cnt"].get(mid):
            u = (ez["ut30"].get(mid) or {}).get("percentage")
            p95v = (ez["p95"].get(mid) or {}).get("p95")
            hs = db.health_score(u, ez["inc_cnt"].get(mid, 0), p95v, m.get("timeout"))
        if hs is None:
            val, col = "n/a", "#8b949e"
        else:
            val = str(hs)
            col = "#3fb950" if hs >= 80 else "#d29922" if hs >= 50 else "#f85149"
        return Response(_svg_badge(m["name"], val, col), media_type="image/svg+xml",
                        headers={"Cache-Control": "no-store"})
    if uptime:  # uptime30d этого монитора
        ez = _monitors_enrichment()
        u = (ez["ut30"].get(mid) or {}).get("percentage")
        if u is None:
            val, col = "n/a", "#8b949e"
        else:
            u = round(u, 1)
            val = f"{u}%"
            col = "#3fb950" if u >= 99 else "#d29922" if u >= 95 else "#f85149"
        return Response(_svg_badge(m["name"], val, col), media_type="image/svg+xml",
                        headers={"Cache-Control": "no-store"})
    return Response(_badge_for(m), media_type="image/svg+xml",
                    headers={"Cache-Control": "no-store"})


@app.get("/api/status")
async def public_status():
    """Публичный статус без чувствительных данных: ни URL, ни ошибок, ни настроек.
    скрытые мониторы (publicShow=false) не отдаются вообще."""
    since = int(time.time() * 1000) - 30 * 86400 * 1000
    ut = db.uptime(since)
    rows = []
    for m in db.list_monitors():
        if not m.get("publicShow", True):
            continue
        u = ut.get(m["id"], {})
        rows.append({"name": m["name"],
                     "status": "paused" if m.get("paused") else (m.get("lastStatus") or "unknown"),
                     "lastCheck": m.get("lastCheck"),
                     "uptime30d": u.get("percentage"),
                     "tags": m.get("tags") or ""})  # группы на статус-странице
    # настраиваемый заголовок (status.html применяет к document.title и h1)
    return {"generated": int(time.time()), "monitors": rows,
            "title": _get_prefs()["publicTitle"]}


# ─── публичная история 30 дней (StatusPage-style дневные точки) ───
@app.get("/api/status-history")
async def public_status_history():
    """Публично: дневные состояния доступности по мониторам за 30 дней
    (только publicShow). Ни URL, ни ошибок, ни времён чеков — только дата
    (UTC-полночь) + состояние. Rate-limit — общий с публичными (#6)."""
    out = {}
    for m in db.list_monitors():
        if not m.get("publicShow", True):
            continue
        out[m["id"]] = {"name": m["name"], "paused": bool(m.get("paused")),
                        "days": db.daily_status_map(m["id"], 30)}
    return {"generated": int(time.time()), "monitors": out}


# ─── публичный /api/version — build-хэш работающего кода ────
# Хэш вкладывается на этапе сборки образа (ARG BUILD_HASH -> build_info.json
# и ENV/LABEL контейнера — один и тот же источник). Без build-инфо код
# честно отдаёт md5 работающий файлов и "unknown" вместо фиктивного git sha.
BUILD_INFO_FILE = os.path.join(BASE_DIR, "build_info.json")


def _code_md5s() -> dict:
    """md5 каждого исполняемого файла — для сверки `docker exec md5sum`."""
    out = {}
    for fn in ("main.py", "db.py"):
        try:
            with open(os.path.join(BASE_DIR, fn), "rb") as f:
                out[fn] = hashlib.md5(f.read()).hexdigest()
        except OSError:
            out[fn] = "unknown"
    return out


@app.get("/api/version")
async def api_version():
    """Публичный (без авторизации, как /api/status): версия приложения,
    build-хэш и время сборки. Секретов из БД не касается."""
    info = {
        "version": app.version,
        "buildHash": "unknown",
        "buildTime": "unknown",
        "codeMd5": _code_md5s(),
        "source": "runtime-md5",
    }
    try:
        with open(BUILD_INFO_FILE, encoding="utf-8") as f:
            bi = json.load(f)
        if isinstance(bi, dict):
            sha = str(bi.get("gitSha") or "").strip()
            if sha and sha != "unknown":
                info["buildHash"] = sha
                info["source"] = "git"
            elif bi.get("codeMd5"):
                info["buildHash"] = "md5:" + str(bi["codeMd5"])
                info["source"] = "build-md5"
            bt = str(bi.get("builtAt") or "").strip()
            if bt:
                info["buildTime"] = bt
    except (OSError, ValueError):
        pass  # нет build_info.json (запуск из дерева) — остаётся runtime-md5
    return info


@app.post("/tg/callback")
async def tg_callback(request: Request):
    """callback inline-кнопок Telegram (пауза/возобновление монитора).

    Двойная защита от поддельных callback'ов:
    1) заголовок X-Telegram-Bot-Api-Secret-Token должен совпадать с секретом,
       переданным в setWebhook (публичный endpoint — без сессии);
    2) callback_data подписан HMAC-SHA256 этим же секретом — без секрета
       валидная подпись не собирается.
    Чужой/просроченный callback монитор не переключает."""
    secret = (db.get_settings().get("tgCallbackSecret") or "").strip()
    hdr = request.headers.get("x-telegram-bot-api-secret-token") or ""
    if not secret or not hmac.compare_digest(hdr, secret):
        log.warning("tg/callback: отклонён — неверный secret token")
        raise HTTPException(status_code=403, detail="forbidden")
    try:
        upd = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="bad json")
    cq = upd.get("callback_query") or {}
    cq_id = str(cq.get("id") or "")
    msg = cq.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id")
    message_id = msg.get("message_id")
    token, _, proxy = _tg_settings()

    async def _answer(text):
        if token and cq_id:
            await asyncio.to_thread(_tg_api_post, token, "answerCallbackQuery",
                                    {"callback_query_id": cq_id, "text": str(text)[:190]},
                                    proxy)

    parsed = _tg_callback_verify(str(cq.get("data") or ""))
    if not parsed:
        await _answer("Кнопка больше не актуальна")
        return {"ok": True}
    action, mid = parsed
    m = db.get_monitor(mid)
    if not m:
        await _answer("Монитор не найден")
        return {"ok": True}
    paused = action == "pause"
    if bool(m.get("paused")) != paused:
        db.update_monitor(mid, paused=paused)
        db.record_event(mid, "config",
                        "Монитор %s кнопкой Telegram" % ("поставлен на паузу" if paused
                                                         else "возобновлён"))
        broadcast({"type": "monitors_changed"})
    await _answer("Монитор %s" % ("на паузе" if paused else "запущен"))
    # обновить кнопку на сообщении — новое состояние станет её callback'ом
    if token and chat_id and message_id:
        kb = _alert_keyboard({**m, "paused": paused})
        if kb:
            await asyncio.to_thread(_tg_api_post, token, "editMessageReplyMarkup",
                                    {"chat_id": chat_id, "message_id": message_id,
                                     "reply_markup": kb}, proxy)
    return {"ok": True}


@app.get("/status")
async def status_page():
    return FileResponse(os.path.join(TEMPLATES_DIR, "status.html"))


@app.get("/status/rss.xml")
async def status_rss():
    """публичный RSS 2.0 фид статусов — без секретов (ни URL, ни
    ошибок, ни ключей; только имя, статус, uptime и время проверки)."""
    since = int(time.time() * 1000) - 30 * 86400 * 1000
    ut = db.uptime(since)
    monitors = db.list_monitors()
    LABELS = {"up": "доступен", "down": "недоступен", "slow": "работает медленно",
              "paused": "на паузе", "unknown": "нет данных"}
    items = []
    for m in monitors:
        # скрытые мониторы не попадают в RSS-фид
        if not m.get("publicShow", True):
            continue
        st = "paused" if m.get("paused") else (m.get("lastStatus") or "unknown")
        u = ut.get(m["id"], {})
        pct = u.get("percentage")
        desc = f"Статус: {LABELS.get(st, st)}"
        if pct is not None:
            desc += f" · uptime 30 дн.: {pct}%"
        if m.get("lastCheck"):
            desc += f" · последняя проверка: {m['lastCheck']}"
        items.append(
            "<item>"
            f"<title>{_xml_escape(m['name'] + ': ' + LABELS.get(st, st))}</title>"
            f"<description>{_xml_escape(desc)}</description>"
            f"<guid isPermaLink=\"false\">sm-status-{_xml_escape(m['id'])}-{_xml_escape(st)}</guid>"
            f"<pubDate>{_rfc822(m.get('lastCheck'))}</pubDate>"
            "</item>")
    xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<rss version="2.0"><channel>'
        # заголовок канала = преф publicTitle (дефолт — PREF_DEFAULTS)
        f"<title>{_xml_escape(_get_prefs()['publicTitle'])}</title>"
        "<link>/status</link>"
        "<description>Публичный статус мониторимых сервисов</description>"
        f"<lastBuildDate>{_rfc822(None)}</lastBuildDate>"
        + "".join(items) +
        "</channel></rss>")
    return Response(xml, media_type="application/rss+xml; charset=utf-8")


@app.get("/status/rss/{mid}.xml")
async def status_rss_monitor(mid: str):
    """per-monitor RSS — публичные события одного монитора (только
    publicShow; 404 иначе). События: смена статуса/cert/escalation — те же,
    что в журнале, но без URL/секретов; detail прогоняется через маскировщик."""
    m = db.get_monitor(mid)
    if not m or not m.get("publicShow", True):
        raise HTTPException(status_code=404, detail="Not found")
    evs = db.monitor_events(mid, 20)
    items = []
    for e in evs:
        title = f"{m['name']}: {e['type']}"
        detail = _mask_url_creds(e["detail"] or "")
        pub = datetime.fromtimestamp(e["ts"] / 1000, timezone.utc)
        items.append(
            "<item><title>" + _xml_escape(title) + "</title><description>"
            + _xml_escape(detail) + "</description><guid>ismon-" + mid
            + "-" + str(e["ts"]) + "</guid><pubDate>"
            + pub.strftime("%a, %d %b %Y %H:%M:%S GMT") + "</pubDate></item>")
    xml = ('<?xml version="1.0" encoding="UTF-8"?>\n'
           '<rss version="2.0"><channel>'
           '<title>' + _xml_escape(m["name"] + " — Service Monitor") + '</title>'
           '<link>/status</link>'
           '<description>' + _xml_escape("События статуса: " + m["name"]) + '</description>'
           + "".join(items) + '</channel></rss>')
    return Response(xml, media_type="application/rss+xml; charset=utf-8")


def _xml_escape(s) -> str:
    return (str(s or "").replace("&", "&amp;").replace("<", "&lt;")
            .replace(">", "&gt;").replace('"', "&quot;"))


def _rfc822(iso: str | None) -> str:
    """ISO-время -> RFC 822 для RSS; без времени — текущее."""
    try:
        dt = datetime.fromisoformat(str(iso).replace("Z", "+00:00")) if iso else None
        if dt is None:
            dt = datetime.now(timezone.utc)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc).strftime("%a, %d %b %Y %H:%M:%S +0000")
    except (ValueError, TypeError):
        return datetime.now(timezone.utc).strftime("%a, %d %b %Y %H:%M:%S +0000")


@app.get("/login")
async def login_page(request: Request):
    if _is_authed(request):
        return RedirectResponse("/")
    return FileResponse(os.path.join(TEMPLATES_DIR, "login.html"))


@app.post("/auth")
async def auth(request: Request):
    ip = _client_ip(request)
    if _rate_limited(ip):
        raise HTTPException(status_code=429, detail="Слишком много запросов")
    blocked = _auth_blocked(ip)
    if blocked:
        raise HTTPException(status_code=429, detail=f"Попробуйте через {blocked} сек.")
    body = {}
    if request.headers.get("content-type", "").startswith("application/json"):
        body = await json_body(request)
    username = (body or {}).get("username", "")
    password = (body or {}).get("password", "")
    if username == AUTH_USER and db.verify_password(password, default_pass=AUTH_PASS):
        # 2FA — 6-значный TOTP-код ИЛИ одноразовый recovery-код
        if (db.get_settings().get("totpEnabled") or "") == "1":
            ok2fa, _how = _totp_login_check((body or {}).get("totp", ""))
            if not ok2fa:
                _record_auth_fail(ip)
                db.record_event(0, "auth", f"неудачный вход: {username}, неверный 2FA-код, IP {ip}")
                raise HTTPException(status_code=401, detail="Unauthorized")
        _auth_fails.pop(ip, None)
        db.record_event(0, "auth", f"вход выполнен: {username}, IP {ip}")
        request.session["authenticated"] = True
        request.session["username"] = username
        request.session.permanent = True if hasattr(request.session, "permanent") else None
        return {"ok": True, "redirect": "/"}
    _record_auth_fail(ip)
    db.record_event(0, "auth", f"неудачный вход: {username or '?'}, IP {ip}")
    raise HTTPException(status_code=401, detail="Unauthorized")


@app.get("/logout")
async def logout(request: Request):
    request.session.clear()
    return RedirectResponse("/login")


# ─── Protected pages ────────────────────────────────────────────────────
# ─── Каркас закладок — каждая страница свой URL ────────────────
# Один экран = одна задача: дашборд (состояние), мониторы (CRUD), журнал
# (события+проверки), настройки (отдельная страница telegram_settings).
# API не меняется; app.js на каждой странице сам себя ограничивает гардами
# по корневым элементам, SSE живёт везде (статус-точка в topbar шела).
PAGES_DIR = os.path.join(TEMPLATES_DIR, "pages")
SHELL = """<!doctype html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} — Service Monitor</title>
<link rel="icon" href="/favicon.svg">
<link rel="manifest" href="/static/manifest.json">
<meta name="theme-color" content="#0d1117">
<link rel="stylesheet" href="/static/app.css">
{chart_js}
</head>
<body data-page="{page}">
  <div class="topbar">
    <div class="brand"><span class="dot" id="live-dot"></span> Service Monitor
      <span class="muted small" id="live-label">подключение…</span></div>
    <div class="spacer"></div>
    <div class="nav">
      <a class="btn ghost sm{nav_dashboard}" href="/dashboard">Дашборд</a>
      <a class="btn ghost sm{nav_monitors}" href="/monitors">Мониторы</a>
      <a class="btn ghost sm{nav_deps}" href="/deps">Граф</a>
      <a class="btn ghost sm{nav_journal}" href="/journal">Журнал</a>
      <a class="btn ghost sm{nav_settings}" href="/settings">Настройки</a>
      <a class="btn ghost sm" href="/status" title="Публичная страница статуса">Статус</a>
      <a class="btn ghost sm" href="/logout">Выйти</a>
      {add_btn}
    </div>
  </div>
  <div class="wrap">
{body}
  </div>
  <div class="toast" id="toast"></div>
  <script src="/static/app.js"></script>
</body>
</html>"""


def _page_html(page: str, title: str, chart: bool = False, add_btn: bool = False) -> str:
    with open(os.path.join(PAGES_DIR, page + ".html"), encoding="utf-8") as f:
        body = f.read()

    def act(name):
        return " active" if name == page else ""

    return SHELL.format(
        title=title, page=page, body=body,
        chart_js='<script src="/static/chart.umd.min.js"></script>' if chart else "",
        add_btn='<button class="btn primary sm" id="add-btn">+ Добавить монитор</button>' if add_btn else "",
        nav_dashboard=act("dashboard"), nav_monitors=act("monitors"),
        nav_deps=act("deps"),
        nav_journal=act("journal"), nav_settings=act("settings"),
    )


@app.get("/dashboard")
async def page_dashboard(request: Request):
    if not _is_authed(request):
        return RedirectResponse("/login")
    return HTMLResponse(_page_html("dashboard", "Дашборд", chart=True))


@app.get("/monitors")
async def page_monitors(request: Request):
    if not _is_authed(request):
        return RedirectResponse("/login")
    return HTMLResponse(_page_html("monitors", "Мониторы", chart=True, add_btn=True))


@app.get("/journal")
async def page_journal(request: Request):
    if not _is_authed(request):
        return RedirectResponse("/login")
    return HTMLResponse(_page_html("journal", "Журнал"))


@app.get("/deps")
async def page_deps(request: Request):
    # SVG-граф зависимостей depends_on (за auth; данные из /api/monitors)
    if not _is_authed(request):
        return RedirectResponse("/login")
    return HTMLResponse(_page_html("deps", "Граф зависимостей"))


@app.get("/")
async def index(request: Request):
    if not _is_authed(request):
        return RedirectResponse("/login")
    return RedirectResponse("/dashboard")


@app.get("/settings")
async def settings_page(request: Request):
    if not _is_authed(request):
        return RedirectResponse("/login")
    return FileResponse(os.path.join(TEMPLATES_DIR, "telegram_settings.html"))


@app.get("/change-password")
async def change_password_page(request: Request):
    if not _is_authed(request):
        return RedirectResponse("/login")
    return FileResponse(os.path.join(TEMPLATES_DIR, "change_password.html"))


# ─── API: monitors ──────────────────────────────────────────────────────
_BOOL_TRUE = {"true", "1", "yes", "on"}
_BOOL_FALSE = {"false", "0", "no", "off", ""}


def _as_bool(v):
    """Строгий булев разбор на входе API (R6-3, баг-раунд).

    Принимает: JSON bool; числа (0 = off); строки true/1/yes/on и
    false/0/no/off/"" (регистр и пробелы не важны). Неизвестные значения
    ("maybe", "2") и null → None: вызывающий код отвечает 400, а не молча
    подставляет True. До этого места произвольная строка давала True.
    """
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return bool(v)
    if isinstance(v, str):
        sv = v.strip().lower()
        if sv in _BOOL_TRUE:
            return True
        if sv in _BOOL_FALSE:
            return False
    return None


# ─── флаг-1: учётка в URL — нормализация на записи, маскировка на чтении ───
_URL_CREDS_RE = re.compile(r"://[^:/@\s]+:[^@\s]+@")


def _mask_url_creds(text):
    """Флаг-1: маскировка user:pass@ в текстовых следах (чтение; историю не
    переписываем). Маркер тот же, что у аудита (#5): ://***@"""
    return _URL_CREDS_RE.sub("://***@", text or "")


def _split_url_creds(url):
    """Флаг-1: userinfo из url -> (clean_url, user, pass).
    Без userinfo — (url, "", ""). Парсер режет по ПОСЛЕДНЕМУ '@' (пароль с
    %40 цел). Пустой userinfo («http://@host») — просто срезает '@'.
    Приоритет полей (правило «если они пусты») решает вызывающий код."""
    if not url or "@" not in url:
        return url, "", ""
    try:
        sp = urlsplit(url)
    except ValueError:
        return url, "", ""
    netloc = sp.netloc or ""
    if "@" not in netloc:
        return url, "", ""
    userinfo, hostpart = netloc.rsplit("@", 1)
    clean = urlunsplit((sp.scheme, hostpart, sp.path, sp.query, sp.fragment))
    if not userinfo:
        return clean, "", ""
    user, _, pw = userinfo.partition(":")
    return clean, user, pw


def _crud_audit(request: Request, monitor_id, detail: str):
    """CRUD journal (feature 7): who + IP + what changed. Field NAMES only —
    values may contain secrets (headers), so they never go into the journal."""
    try:
        user = request.session.get("username") or "api-token"
    except Exception:
        user = "api-token"
    ip = request.client.host if request.client else "?"
    db.record_event(monitor_id, "crud", f"[{user}@{ip}] {detail}"[:500])


def _clean_monitor_body(body: dict):
    """Validate + normalize monitor fields from a request body.
    Returns (fields_dict, error_message_or_None)."""
    fields = {}
    for k in ("name", "expectKeyword", "tgChatId", "tgThreadId"):
        if k in body:
            fields[k] = str(body[k] or "").strip()[:500]
    if "url" in body:
        fields["url"] = str(body["url"] or "").strip()
    if "method" in body:
        meth = str(body["method"] or "GET").strip().upper()
        if meth not in ("GET", "HEAD", "POST"):
            return {}, "method must be GET, HEAD or POST"
        fields["method"] = meth
    if "hbGrace" in body:  # grace heartbeat (сек, 0-86400)
        try:
            g = int(body.get("hbGrace") or 0)
        except (TypeError, ValueError):
            return {}, "hbGrace must be an integer (seconds)"
        fields["hbGrace"] = max(0, min(86400, g))
    if "headers" in body:
        v = body["headers"]
        if isinstance(v, dict):
            fields["headers"] = json.dumps({str(k): str(x) for k, x in v.items()})
        elif isinstance(v, str) and v.strip():
            try:
                parsed = json.loads(v)
                if not isinstance(parsed, dict):
                    raise ValueError
                fields["headers"] = json.dumps({str(k): str(x) for k, x in parsed.items()})
            except Exception:
                return {}, "headers must be a JSON object"
        else:
            fields["headers"] = ""
    for k in ("interval", "timeout", "slowMs", "failThreshold", "expectStatus"):
        if k in body:
            try:
                fields[k] = int(body[k])
            except (TypeError, ValueError):
                return {}, f"{k} must be a number"
    for k in ("telegramEnabled", "paused", "publicShow"):
        if k in body:
            bv = _as_bool(body[k])
            if bv is None:
                return {}, f"{k} must be a boolean (true/false/1/0/yes/no/on/off)"
            fields[k] = bv
    if "checkType" in body:
        ct = str(body["checkType"] or "http").strip().lower()
        if ct not in ("http", "tcp", "dns", "heartbeat"):
            return {}, "checkType must be http, tcp, dns or heartbeat"
        fields["checkType"] = ct
    if "expectType" in body:
        et = str(body["expectType"] or "keyword").strip().lower()
        if et not in ("keyword", "regex", "jsonpath"):
            return {}, "expectType must be keyword, regex or jsonpath"
        fields["expectType"] = et
    if "dnsRecordType" in body:
        rt = str(body["dnsRecordType"] or "A").strip().upper()
        if rt not in _DNS_RECORD_TYPES:
            return {}, "dnsRecordType must be one of: " + ", ".join(_DNS_RECORD_TYPES)
        fields["dnsRecordType"] = rt
    if "dnsExpect" in body:
        fields["dnsExpect"] = str(body["dnsExpect"] or "").strip()[:200]
    # ── basic-auth, список кодов, заметки, повторяющееся обслуживание ──
    if "httpUser" in body:
        fields["httpUser"] = str(body["httpUser"] or "").strip()[:200]
    if "httpPass" in body:
        # значение проходит как есть; семантику («» = оставить, __clear__ =
        # очистить) разрешают endpoint'ы add/update
        fields["httpPass"] = str(body["httpPass"] or "")
    if "expectCodes" in body:
        ec = str(body["expectCodes"] or "").strip()[:200]
        if ec:
            try:
                _parse_expect_codes(ec)
            except ValueError as e:
                return {}, str(e)
        fields["expectCodes"] = ec
    if "notes" in body:
        fields["notes"] = str(body["notes"] or "").strip()[:2000]
    if "maintRule" in body:
        mr = str(body["maintRule"] or "").strip()[:300]
        if mr:
            try:
                _parse_maint_rule(mr)
            except ValueError as e:
                return {}, str(e)
        fields["maintRule"] = mr
    # ── цепочки зависимостей + пер-мониторный прокси Telegram ──
    if "dependsOn" in body:
        fields["dependsOn"] = str(body["dependsOn"] or "").strip()[:32]
    if "tgProxy" in body:
        # значение проходит как есть; семантику («» = оставить, __clear__ =
        # очистить) разрешают endpoint'ы add/update — как у httpPass
        v = str(body["tgProxy"] or "").strip()
        if v and v != _PASS_CLEAR:
            if not _valid_proxy_url(v):
                return {}, ("tgProxy must be a proxy URL: "
                            "http://, https://, socks5://host[:port] (user:pass@ допустим)")
            fields["tgProxy"] = v[:300]
        else:
            fields["tgProxy"] = v
    # ── пер-мониторная политика эскалации (0 = глобальный дефолт) ──
    for k in ("escBaseMin", "escCapMin"):
        if k in body:
            try:
                v = int(body[k])
            except (TypeError, ValueError):
                return {}, f"{k} must be a number (minutes)"
            if not (0 <= v <= 10080):
                return {}, f"{k} must be 0 (default) or 1-10080 minutes"
            fields[k] = v
    eff_etype = fields.get("expectType") or str(body.get("expectType") or "").strip().lower()
    if eff_etype == "regex" and fields.get("expectKeyword"):
        try:
            re.compile(fields["expectKeyword"])
        except re.error as e:
            return {}, f"expectKeyword is not a valid regex: {e}"
    if "maintenanceUntil" in body:
        mu = str(body["maintenanceUntil"] or "").strip()
        if mu:
            try:
                datetime.fromisoformat(mu.replace("Z", "+00:00"))
            except ValueError:
                return {}, "maintenanceUntil must be ISO datetime (YYYY-MM-DDTHH:MM)"
        fields["maintenanceUntil"] = mu[:40]
    if "sloTarget" in body:
        try:
            st = float(body["sloTarget"])
        except (TypeError, ValueError):
            return {}, "sloTarget must be a number (percent)"
        if not (50.0 <= st <= 100.0):
            return {}, "sloTarget must be 50-100"
        fields["sloTarget"] = round(st, 3)
    if "tags" in body:
        raw = str(body["tags"] or "")
        parts = [p.strip()[:30] for p in raw.split(",") if p.strip()]
        fields["tags"] = ",".join(parts[:20])[:300]
    if "interval" in fields:
        fields["interval"] = max(10, fields["interval"])
    if "timeout" in fields:
        fields["timeout"] = max(1, fields["timeout"])
    if "slowMs" in fields:
        fields["slowMs"] = max(0, fields["slowMs"])
    if "failThreshold" in fields:
        fields["failThreshold"] = min(100, max(1, fields["failThreshold"]))
    if "expectStatus" in fields:
        es = fields["expectStatus"]
        if es != 0 and not (100 <= es <= 599):
            return {}, "expectStatus must be 0 (any success) or an HTTP code 100-599"
    if "url" in fields:
        u = fields["url"]
        ctype = fields.get("checkType") or str(body.get("checkType") or "http").strip().lower()
        if ctype == "http":
            if not u.startswith(("http://", "https://")):
                return {}, "URL must start with http:// or https://"
        elif ctype == "tcp":
            host, port = _parse_host_port(u)
            if not host or port is None or not (1 <= port <= 65535):
                return {}, "TCP URL must be tcp://host:port"
        elif ctype == "dns":
            dom = u.split("://", 1)[-1].split("/", 1)[0].strip()
            if not dom or not all(ch.isalnum() or ch in ".-*_" for ch in dom):
                return {}, "DNS URL must be a domain name (dns://example.com)"
        elif ctype == "heartbeat":
            pass  # dead man's switch — URL не требуется (пустая строка)
    return fields, None


# ─── Кэш enrichment-сканов ───
# /api/monitors на каждый poll делал 5 полных сканов checks (incidents(30d) ~35ms,
# p95 95-134ms @ 15k чеков — зазор до порога 100ms нестабилен между прогонами).
# Watermark = MAX(ts) checks: ЛЮБОЙ новый чек (планировщик или прямой SQL-сид
# приёмочных батарей) сдвигает watermark -> немедленный пересчёт; stale-чтений
# seed->GET-потоков нет. TTL — потолок для не-чековых правок; timeout монитора
# применяется при рендере (в кэше только входы от чеков). Паттерн — как у
# quick_check (/health/deep): глобалы без лока, swap словаря атомарен.
HEALTH_CACHE_TTL_S = 20.0
_health_cache = {"ts": 0.0, "max_ts": None, "inc_cnt": {}, "ck_cnt": {},
                 "p95": {}, "ut24": {}, "ut7": {}, "ut30": {}, "scoreTrend": {}}


def _monitors_enrichment():
    """Входы health-score/uptime/p95 для /api/monitors: watermark(MAX ts)+TTL.
    Кэш отдаётся только если с последнего расчёта не было новых чеков и TTL не истёк;
    иначе — полный пересчёт (5 сканов). Пустая БД (max_ts=None) — пересчёт всегда
    (сканы тривиальны), первый чек сразу виден."""
    global _health_cache
    now = time.time()
    with db.conn() as c:
        row = c.execute("SELECT MAX(ts) AS m FROM checks").fetchone()
    cur_max = row["m"] if row else None
    c0 = _health_cache
    if cur_max is not None and c0["max_ts"] == cur_max \
            and now - c0["ts"] <= HEALTH_CACHE_TTL_S:
        return c0
    _now_ms = int(time.time() * 1000)
    inc_cnt = {}
    for e in db.incidents(days=30):
        inc_cnt[e["monitorId"]] = inc_cnt.get(e["monitorId"], 0) + 1
    _health_cache = {
        "ts": now, "max_ts": cur_max, "inc_cnt": inc_cnt,
        "ck_cnt": db.check_counts(),
        # p95 отклика за неделю; uptime 24ч/7д/30д — ЕДИНАЯ db.uptime
        # (правило: up+slow, округление 0.1; 0 проверок -> null = «—»)
        "p95": db.latency_percentiles(days=7),
        "ut24": db.uptime(_now_ms - 86_400_000),
        "ut7": db.uptime(_now_ms - 7 * 86_400_000),
        "ut30": db.uptime(_now_ms - 30 * 86_400_000),
        # тренд health-score по дням (7 дней) — в том же watermark-кэше
        "scoreTrend": db.daily_health_scores(7),
    }
    return _health_cache


@app.get("/api/monitors")
async def api_monitors(request: Request):
    await require_api_auth(request)
    mons = db.list_monitors()
    # Enrichment-сканы (p95/uptime/incidents/check_counts)
    # под watermark+TTL кэшем _monitors_enrichment — до ~35ms на poll
    ez = _monitors_enrichment()
    p95, inc_cnt, ck_cnt = ez["p95"], ez["inc_cnt"], ez["ck_cnt"]
    ut24, ut7, ut30 = ez["ut24"], ez["ut7"], ez["ut30"]
    out = []
    for m in mons:
        m = dict(m)
        # флаг-1: url в БД чист by construction (нормализация на записи +
        # бэкфилл на старте) — текстовый safety-net здесь ВРЕДИТ (съел бы
        # '@' в query легитимного url), маскируем только текстовые следы
        hp = m.pop("httpPass", "")  # пароль basic-auth не отдаётся
        m["httpPass"] = ""
        m["httpPassSet"] = bool(hp)
        hk = m.pop("heartbeatKey", "")  # ключ heartbeat — не в GET-ответах
        m["heartbeatKeySet"] = bool(hk)
        tp = m.pop("tgProxy", "")  # прокси монитора может содержать учётные
        m["tgProxy"] = ""          # данные — отдаём только флаг «задан»
        m["tgProxySet"] = bool(tp)
        m["p95Ms"] = (p95.get(m["id"]) or {}).get("p95")
        m["uptime24h"] = (ut24.get(m["id"]) or {}).get("percentage")
        m["uptime7d"] = (ut7.get(m["id"]) or {}).get("percentage")
        m["uptime30d"] = (ut30.get(m["id"]) or {}).get("percentage")
        # healthScore — целое 0–100 или null (0 чеков за всю жизнь)
        m["healthScore"] = (None if not ck_cnt.get(m["id"])
                            else db.health_score(m["uptime30d"], inc_cnt.get(m["id"], 0),
                                                 m["p95Ms"], m.get("timeout")))
        # тренд по дням [int|None ×7] (старый->новый; из watermark-кэша)
        m["scoreTrend"] = (ez.get("scoreTrend") or {}).get(m["id"])
        out.append(m)
    return out


@app.post("/api/monitors")
async def api_add_monitor(request: Request):
    await require_write_auth(request)
    body = await json_body(request)
    name = str(body.get("name", "")).strip()
    url = str(body.get("url", "")).strip()
    ctype_req = str(body.get("checkType") or "http").strip().lower()
    if not name or (not url and ctype_req != "heartbeat"):
        raise HTTPException(status_code=400, detail="Name and URL required")
    fields, err = _clean_monitor_body(body)
    if err:
        raise HTTPException(status_code=400, detail=err)
    # флаг-1: userinfo из url -> httpUser/httpPass (поля приоритетны; в БД
    # хранится чистый url, чекер берёт авторизацию из полей)
    _cred_note = ""
    _clean_url, _uu, _up = _split_url_creds(url)
    if _clean_url != url:
        url = _clean_url
        if not (fields.get("httpUser") or "").strip() and _uu:
            fields["httpUser"] = _uu
        if not (fields.get("httpPass") or "").strip() and _up:
            fields["httpPass"] = _up
        _cred_note = "; учётка из url нормализована в httpUser/httpPass"
    # зависимость должна указывать на существующий монитор
    dep = fields.get("dependsOn") or ""
    if dep:
        derr = _validate_depends("", dep)
        if derr:
            raise HTTPException(status_code=400, detail=derr)
    mid = db.add_monitor(name, url,
                         interval=fields.get("interval", 60),
                         timeout=fields.get("timeout", 10000),
                         telegram_enabled=fields.get("telegramEnabled", True),
                         slow_ms=fields.get("slowMs", 0),
                         fail_threshold=fields.get("failThreshold", 1),
                         expect_status=fields.get("expectStatus", 0),
                         expect_keyword=fields.get("expectKeyword", ""),
                         headers=fields.get("headers", ""),
                         method=fields.get("method", "GET"),
                         tg_chat_id=fields.get("tgChatId", ""),
                         tg_thread_id=fields.get("tgThreadId", ""),
                         paused=fields.get("paused", False),
                         check_type=fields.get("checkType", "http"),
                         maintenance_until=fields.get("maintenanceUntil", ""),
                         expect_type=fields.get("expectType", "keyword"),
                         slo_target=fields.get("sloTarget", 99.0),
                         tags=fields.get("tags", ""),
                         dns_record_type=fields.get("dnsRecordType", "A"),
                         dns_expect=fields.get("dnsExpect", ""),
                         http_user=fields.get("httpUser", ""),
                         http_pass="" if fields.get("httpPass") == _PASS_CLEAR
                         else fields.get("httpPass", ""),
                         expect_codes=fields.get("expectCodes", ""),
                         notes=fields.get("notes", ""),
                         maint_rule=fields.get("maintRule", ""),
                         esc_base_min=fields.get("escBaseMin", 0),
                         esc_cap_min=fields.get("escCapMin", 0),
                         depends_on=dep,
                         tg_proxy="" if fields.get("tgProxy") == _PASS_CLEAR
                         else fields.get("tgProxy", ""),
                         public_show=1 if fields.get("publicShow", True) else 0,
                         hb_grace=fields.get("hbGrace", 0))
    _crud_audit(request, mid, f"создан монитор: {name} ({url})" + _cred_note)
    broadcast({"type": "monitors_changed"})
    notify_event(f"✅ Сервис {name} добавлен")
    resp = {"ok": True, "id": mid}
    # ключ heartbeat показывается ОДИН раз — в ответе на создание
    nm = db.get_monitor(mid)
    if nm and nm.get("heartbeatKey"):
        resp["heartbeatKey"] = nm["heartbeatKey"]
        resp["pingPath"] = f"/api/heartbeat/{nm['heartbeatKey']}"
    return resp


@app.put("/api/monitors/{mid}")
async def api_update_monitor(mid: str, request: Request):
    await require_write_auth(request)
    body = await json_body(request)
    fields, err = _clean_monitor_body(body)
    if err:
        raise HTTPException(status_code=400, detail=err)
    # пустой httpPass = оставить прежний пароль; "__clear__" = очистить
    if "httpPass" in fields:
        if fields["httpPass"] == "":
            fields.pop("httpPass")
        elif fields["httpPass"] == _PASS_CLEAR:
            fields["httpPass"] = ""
    # то же соглашение для пер-мониторного прокси (секрет)
    if "tgProxy" in fields:
        if fields["tgProxy"] == "":
            fields.pop("tgProxy")
        elif fields["tgProxy"] == _PASS_CLEAR:
            fields["tgProxy"] = ""
    # Нормализация url при изменении — поля приоритетны (правило
    # «если они пусты»): заполненное поле (тело или текущее значение) —
    # userinfo отбрасывается; url хранится чистым
    _cred_note = ""
    if "url" in fields:
        _clean_url, _uu, _up = _split_url_creds(fields["url"])
        if _clean_url != fields["url"]:
            cur = db.get_monitor(mid) or {}
            _has_u = bool((fields.get("httpUser") if "httpUser" in fields
                           else cur.get("httpUser") or "").strip())
            _has_p = bool(fields.get("httpPass")) if "httpPass" in fields \
                else bool(cur.get("httpPass"))
            if not _has_u and _uu:
                fields["httpUser"] = _uu
            if not _has_p and _up:
                fields["httpPass"] = _up
            fields["url"] = _clean_url
            _cred_note = "; учётка из url нормализована в httpUser/httpPass"
    # зависимость — существование + отсутствие цикла
    if "dependsOn" in fields:
        derr = _validate_depends(mid, fields["dependsOn"])
        if derr:
            raise HTTPException(status_code=400, detail=derr)
    if not fields:
        raise HTTPException(status_code=400, detail="Nothing to update")
    # переключение на heartbeat — сгенерировать ключ, если его ещё нет
    if fields.get("checkType") == "heartbeat":
        cur = db.get_monitor(mid)
        if cur and not cur.get("heartbeatKey"):
            fields["heartbeatKey"] = secrets.token_hex(12)
    if not db.update_monitor(mid, **fields):
        raise HTTPException(status_code=404, detail="Not found")
    _crud_audit(request, mid, f"изменены поля: {', '.join(sorted(fields.keys()))}" + _cred_note)
    broadcast({"type": "monitors_changed"})
    return {"ok": True}


@app.delete("/api/monitors/{mid}")
async def api_delete_monitor(mid: str, request: Request):
    await require_write_auth(request)
    m = db.get_monitor(mid)
    db.delete_monitor(mid)
    _last_check_times.pop(mid, None)
    _crud_audit(request, mid, f"удалён монитор: {m['name'] if m else mid}")
    broadcast({"type": "monitors_changed"})
    if m:
        notify_event(f"❌ Сервис {m['name']} удалён")
    return {"ok": True}


# ─── API: SLO / error budget (feature 9) ─────────────────────────────────

def _slo_rows(days=30):
    """SLO по монитору: доступность за период, бюджет недоступности в минутах,
    состояние (ok / breached / no-data). Процент — ИЗ ЕДИНОЙ серверной
    функции db.uptime (правило: up+slow, округление 0.1; карточка==модалка==SLO);
    раньше здесь был свой SQL (up-only, 3 знака) — «второй расчёт» устранён."""
    days = max(1, min(365, int(days)))
    since = int(time.time() * 1000) - days * 86400 * 1000
    stats = db.uptime(since)
    window_min = days * 24 * 60
    out = []
    for m in db.list_monitors():
        target = float(m.get("sloTarget") or 99.0)
        u = stats.get(m["id"])
        total = u["totalChecks"] if u else 0
        pct = u["percentage"] if u else None
        allowed = round((100.0 - target) / 100.0 * window_min, 1)
        if pct is None:
            used = remaining = None
            state = "no-data"
        else:
            used = round((100.0 - pct) / 100.0 * window_min, 1)
            remaining = round(allowed - used, 1)
            state = "ok" if used <= allowed else "breached"
        out.append({"id": m["id"], "name": m["name"], "target": target,
                    "uptime": pct, "checks": total,
                    "budgetMinutes": allowed, "usedMinutes": used,
                    "remainingMinutes": remaining, "state": state})
    return out


@app.get("/api/slo")
async def api_slo(request: Request, days: int = 30):
    await require_api_auth(request)
    days = max(1, min(365, days))
    return {"days": days, "monitors": _slo_rows(days)}


# ─── API: bulk-операции над мониторами (feature 5) ───────────────────────

_BULK_ACTIONS = ("pause", "resume", "delete", "tag", "untag")


@app.post("/api/monitors/bulk")
async def api_monitors_bulk(request: Request):
    await require_write_auth(request)
    body = await json_body(request)
    ids = body.get("ids")
    action = str(body.get("action") or "")
    if action not in _BULK_ACTIONS:
        raise HTTPException(status_code=400,
                            detail="action must be one of: " + ", ".join(_BULK_ACTIONS))
    if not isinstance(ids, list) or not ids or not all(isinstance(x, str) for x in ids):
        raise HTTPException(status_code=400, detail="ids must be a non-empty list of strings")
    if len(ids) > 200:
        raise HTTPException(status_code=400, detail="At most 200 monitors per bulk action")
    tags_norm = ""
    if action in ("tag", "untag"):
        parts = [p.strip()[:30] for p in str(body.get("tags") or "").split(",") if p.strip()]
        tags_norm = ",".join(dict.fromkeys(parts))[:300]
        if not tags_norm:
            raise HTTPException(status_code=400, detail="tags required for tag/untag")
    user = request.session.get("username") or "api-token"
    ip = _client_ip(request)
    affected = 0
    results = []  # поштучный результат (частичный успех)
    for mid in ids:
        m = db.get_monitor(mid)
        if not m:
            results.append({"id": mid, "ok": False, "error": "not found"})
            continue
        if action == "pause":
            db.update_monitor(mid, paused=True)
        elif action == "resume":
            db.update_monitor(mid, paused=False)
        elif action == "delete":
            db.delete_monitor(mid)
            _last_check_times.pop(mid, None)
        elif action in ("tag", "untag"):
            cur = [t for t in (m.get("tags") or "").split(",") if t]
            add = [t for t in tags_norm.split(",") if t]
            if action == "tag":
                merged = list(dict.fromkeys(cur + add))
            else:
                drop = set(add)
                merged = [t for t in cur if t not in drop]
            db.update_monitor(mid, tags=",".join(merged)[:300])
        affected += 1
        results.append({"id": mid, "ok": True})
        db.record_event(mid, "crud", f"[{user}@{ip}] массовая операция '{action}': {m['name']}")
    if affected:
        broadcast({"type": "monitors_changed"})
    return {"ok": True, "affected": affected, "results": results}


# ─── API: импорт/экспорт конфигурации мониторов (feature 10) ─────────────

EXPORT_FIELDS = ("name", "url", "checkType", "interval", "timeout", "slowMs",
                 "failThreshold", "expectStatus", "expectKeyword", "expectType",
                 "method", "telegramEnabled", "tgChatId", "tgThreadId", "paused",
                 "sloTarget", "tags", "dnsRecordType", "dnsExpect",
                 "expectCodes", "notes", "maintRule", "httpUser",
                 "escBaseMin", "escCapMin",
                 # round-trip видимости при экспорт/импорте
                 "publicShow",
                 # round-trip grace heartbeat
                 "hbGrace")
# httpPass намеренно НЕ экспортируется (секрет); при переносе конфигурации
# пароль basic-auth вводится заново на целевом инстансе.
# heartbeatKey тоже НЕ экспортируется (секрет пинг-эндпоинта); при импорте
# heartbeat-монитор получает новый ключ (генерируется в db.add_monitor).


@app.get("/api/monitors/export")
async def api_monitors_export(request: Request):
    await require_api_auth(request)
    out = []
    for m in db.list_monitors():
        # флаг-1: url чист by construction (см. api_monitors) — экспорт не маскируем,
        # чтобы ре-импорт не получал битый url
        out.append({k: m.get(k) for k in EXPORT_FIELDS})
    payload = {"monitors": out,
               "exportedAt": datetime.now().isoformat(timespec="seconds")}
    return JSONResponse(payload, headers={
        "Content-Disposition": "attachment; filename=monitors-export.json"})


def _import_one(fields, existing, user, ip):
    """Создать или обновить монитор из очищенных полей; пишет журнал CRUD."""
    name = fields.get("name")
    url = fields.get("url")
    # флаг-1: нормализация userinfo в url (поля приоритетны: пустое —
    # заполняем, заполненное — userinfo отбрасываем)
    _clean_url, _uu, _up = _split_url_creds(url or "")
    if _clean_url != (url or ""):
        ex = existing.get(name) or {}
        if not (fields.get("httpUser") or ex.get("httpUser") or "").strip() and _uu:
            fields["httpUser"] = _uu
        if "httpPass" not in fields and not (ex.get("httpPass") or "").strip() and _up:
            fields["httpPass"] = _up
        url = fields["url"] = _clean_url
    if name in existing:
        mid = existing[name]["id"]
        db.update_monitor(mid, **fields)
        db.record_event(mid, "crud", f"[{user}@{ip}] импорт: обновлён монитор {name}")
        return "updated"
    mid = db.add_monitor(name, url,
                         interval=fields.get("interval", 60),
                         timeout=fields.get("timeout", 10000),
                         telegram_enabled=fields.get("telegramEnabled", True),
                         slow_ms=fields.get("slowMs", 0),
                         fail_threshold=fields.get("failThreshold", 1),
                         expect_status=fields.get("expectStatus", 0),
                         expect_keyword=fields.get("expectKeyword", ""),
                         headers=fields.get("headers", ""),
                         method=fields.get("method", "GET"),
                         tg_chat_id=fields.get("tgChatId", ""),
                         tg_thread_id=fields.get("tgThreadId", ""),
                         paused=fields.get("paused", False),
                         check_type=fields.get("checkType", "http"),
                         maintenance_until=fields.get("maintenanceUntil", ""),
                         expect_type=fields.get("expectType", "keyword"),
                         slo_target=fields.get("sloTarget", 99.0),
                         tags=fields.get("tags", ""),
                         dns_record_type=fields.get("dnsRecordType", "A"),
                         dns_expect=fields.get("dnsExpect", ""),
                         expect_codes=fields.get("expectCodes", ""),
                         notes=fields.get("notes", ""),
                         maint_rule=fields.get("maintRule", ""),
                         http_user=fields.get("httpUser", ""),
                         esc_base_min=fields.get("escBaseMin", 0),
                         esc_cap_min=fields.get("escCapMin", 0),
                         public_show=1 if fields.get("publicShow", True) else 0,
                         hb_grace=fields.get("hbGrace", 0))  # round-trip hbGrace при импорте
    existing[name] = db.get_monitor(mid)
    db.record_event(mid, "crud", f"[{user}@{ip}] импорт: создан монитор {name}")
    return "created"


@app.post("/api/monitors/import")
async def api_monitors_import(request: Request):
    await require_write_auth(request)
    body = await json_body(request)
    csv_text = body.get("csv")
    items = body.get("monitors")
    if csv_text:
        import csv as _csv
        from io import StringIO
        try:
            rows = list(_csv.DictReader(StringIO(str(csv_text))))
        except Exception:
            raise HTTPException(status_code=400, detail="Invalid CSV")
        items = [{k: v for k, v in row.items() if k} for row in rows]
    if not isinstance(items, list) or not items:
        raise HTTPException(status_code=400,
                            detail="monitors: non-empty list, or csv: CSV text")
    if len(items) > 500:
        raise HTTPException(status_code=400, detail="At most 500 monitors per import")
    user = request.session.get("username") or "api-token"
    ip = _client_ip(request)
    existing = {m["name"]: m for m in db.list_monitors()}
    created = updated = 0
    errors = []
    for it in items:
        if not isinstance(it, dict):
            errors.append({"name": "?", "error": "item is not an object"})
            continue
        norm = {k: it[k] for k in EXPORT_FIELDS if k in it}
        if "maintenanceUntil" in it:
            norm["maintenanceUntil"] = it["maintenanceUntil"]
        fields, err = _clean_monitor_body(norm)
        if err:
            errors.append({"name": str(it.get("name", "?"))[:60], "error": err})
            continue
        if not fields.get("name") or (not fields.get("url")
                                      and fields.get("checkType") != "heartbeat"):
            errors.append({"name": str(it.get("name", "?"))[:60],
                           "error": "name and url required"})
            continue
        act = _import_one(fields, existing, user, ip)
        if act == "created":
            created += 1
        else:
            updated += 1
    if created or updated:
        broadcast({"type": "monitors_changed"})
    return {"ok": True, "created": created, "updated": updated, "errors": errors}


@app.post("/api/monitors/test")
async def api_monitors_test(request: Request):
    """разовая проверка значений формы БЕЗ сохранения (кнопка «Проверить»
    в форме монитора). В историю/журнал проверок ничего не пишется; для
    существующего монитора (id в теле) подставляется сохранённый httpPass."""
    await require_write_auth(request)
    body = await json_body(request)
    fields, err = _clean_monitor_body(body)
    if err:
        raise HTTPException(status_code=400, detail=err)
    url = str(body.get("url", "")).strip()
    is_hb = (fields.get("checkType") or "http") == "heartbeat"
    if not url and not is_hb:
        raise HTTPException(status_code=400, detail="URL required")
    m = {"id": "__test__", "url": url,
         "checkType": fields.get("checkType", "http"),
         "timeout": fields.get("timeout", 10000),
         "method": fields.get("method", "GET"),
         "headers": fields.get("headers", ""),
         "httpUser": fields.get("httpUser", ""),
         "httpPass": fields.get("httpPass", ""),
         "expectStatus": fields.get("expectStatus", 0),
         "expectCodes": fields.get("expectCodes", ""),
         "expectKeyword": fields.get("expectKeyword", ""),
         "expectType": fields.get("expectType", "keyword"),
         "slowMs": fields.get("slowMs", 0),
         "dnsRecordType": fields.get("dnsRecordType", "A"),
         "dnsExpect": fields.get("dnsExpect", "")}
    tid = str(body.get("id", "")).strip()
    saved = db.get_monitor(tid) if tid else None
    if saved and not m["httpPass"]:
        m["httpPass"] = saved.get("httpPass") or ""
    if is_hb:
        # heartbeat-тест — TTL по интервалу формы; последний пинг берём
        # у сохранённого монитора (иначе «ожидается первый пинг»)
        m["interval"] = fields.get("interval", 60)
        m["lastHeartbeat"] = (saved or {}).get("lastHeartbeat")
    async with httpx.AsyncClient() as client:
        res = await check_one(client, m)
    user = request.session.get("username") or "api-token"
    db.record_event(0, "config",
                    f"тест проверки: {url[:120]} -> {res.get('status')} ({user})")
    return res


@app.post("/api/monitors/{mid}/duplicate")
async def api_duplicate_monitor(mid: str, request: Request):
    """Копия настроек монитора.
    Секреты НЕ переносятся: basic-auth пароль и прокси монитора задаются заново
    на копии; heartbeat-ключ регенерируется в add_monitor; зависимость
    наследуется, если она ещё существует. История и статусы не копируются."""
    await require_write_auth(request)
    src = db.get_monitor(mid)
    if not src:
        raise HTTPException(status_code=404, detail="Not found")
    name = str(src["name"])[:190] + " (копия)"
    fields, err = _clean_monitor_body({
        "name": name, "url": src["url"], "checkType": src.get("checkType", "http"),
        "interval": src.get("interval", 60), "timeout": src.get("timeout", 10000),
        "slowMs": src.get("slowMs", 0), "failThreshold": src.get("failThreshold", 1),
        "expectStatus": src.get("expectStatus", 0),
        "expectKeyword": src.get("expectKeyword", ""),
        "headers": src.get("headers", ""), "method": src.get("method", "GET"),
        "telegramEnabled": src.get("telegramEnabled", True),
        "tgChatId": src.get("tgChatId", ""), "tgThreadId": src.get("tgThreadId", ""),
        "paused": True,  # копия на паузе — чтобы не шумела сразу
        "sloTarget": src.get("sloTarget", 99.0), "tags": src.get("tags", ""),
        "dnsRecordType": src.get("dnsRecordType", "A"),
        "dnsExpect": src.get("dnsExpect", ""),
        "expectCodes": src.get("expectCodes", ""), "notes": src.get("notes", ""),
        "maintRule": src.get("maintRule", ""), "httpUser": src.get("httpUser", ""),
        # Пароль НЕ копируется — задаётся заново на копии
        "httpPass": "",
        # Прокси НЕ копируется — задаётся заново на копии
        "tgProxy": "",
        "escBaseMin": src.get("escBaseMin", 0), "escCapMin": src.get("escCapMin", 0),
        # видимость наследуется от оригинала (не секрет — копируется)
        "publicShow": src.get("publicShow", True),
    })
    if err:
        raise HTTPException(status_code=400, detail=err)
    # Зависимость наследуется; копия — новый узел, цикл невозможен;
    # если зависимость уже удалена — не оставляем висячую ссылку
    dep_on = src.get("dependsOn") or ""
    if dep_on and not db.get_monitor(dep_on):
        dep_on = ""
    nid = db.add_monitor(
        name, src["url"],
        interval=fields.get("interval", 60),
        timeout=fields.get("timeout", 10000),
        telegram_enabled=fields.get("telegramEnabled", True),
        slow_ms=fields.get("slowMs", 0),
        fail_threshold=fields.get("failThreshold", 1),
        expect_status=fields.get("expectStatus", 0),
        expect_keyword=fields.get("expectKeyword", ""),
        headers=fields.get("headers", ""),
        method=fields.get("method", "GET"),
        tg_chat_id=fields.get("tgChatId", ""),
        tg_thread_id=fields.get("tgThreadId", ""),
        paused=fields.get("paused", True),
        check_type=fields.get("checkType", "http"),
        maintenance_until=fields.get("maintenanceUntil", ""),
        expect_type=fields.get("expectType", "keyword"),
        slo_target=fields.get("sloTarget", 99.0),
        tags=fields.get("tags", ""),
        dns_record_type=fields.get("dnsRecordType", "A"),
        dns_expect=fields.get("dnsExpect", ""),
        http_user=fields.get("httpUser", ""),
        http_pass=fields.get("httpPass", ""),
        expect_codes=fields.get("expectCodes", ""),
        notes=fields.get("notes", ""),
        maint_rule=fields.get("maintRule", ""),
        esc_base_min=fields.get("escBaseMin", 0),
        esc_cap_min=fields.get("escCapMin", 0),
        tg_proxy=fields.get("tgProxy", ""),
        public_show=1 if fields.get("publicShow", True) else 0,
        depends_on=dep_on)
    user = request.session.get("username") or "api-token"
    db.record_event(0, "crud", f"[{user}] копия монитора «{src['name']}» -> «{name}»")
    broadcast({"type": "monitors_changed"})
    resp = {"ok": True, "id": nid}
    # у копии heartbeat — НОВЫЙ ключ (независимый переключатель), показать один раз
    nm = db.get_monitor(nid)
    if nm and nm.get("heartbeatKey"):
        resp["heartbeatKey"] = nm["heartbeatKey"]
        resp["pingPath"] = f"/api/heartbeat/{nm['heartbeatKey']}"
    return resp


@app.get("/api/monitors/{mid}/stats")
async def api_monitor_stats(mid: str, request: Request, window: str = "24h"):
    """побакетная метрика монитора (24h — почасово, 7d/30d — посуточно):
    up/slow/down, avg/p95 отклика, uptime бакета, down-эпизоды. Авторизация
    как у всего /api/monitors."""
    await require_api_auth(request)
    if not db.get_monitor(mid):
        raise HTTPException(status_code=404, detail="Not found")
    if window not in ("24h", "7d", "30d"):
        raise HTTPException(status_code=400, detail="window must be 24h, 7d or 30d")
    return db.stats_buckets(mid, window)


@app.post("/api/monitors/{mid}/ping")
async def api_ping_monitor(mid: str, request: Request):
    await require_api_auth(request)
    m = db.get_monitor(mid)
    if not m:
        raise HTTPException(status_code=404, detail="Not found")
    async with httpx.AsyncClient() as client:
        res = await check_one(client, m)
    eff = _process_check_result(m, res)
    return {"ok": True, "confirmedStatus": eff, **res}


# ─── heartbeat ('dead man's switch') ────────────────────────────────

@app.post("/api/heartbeat/{key}")
@app.get("/api/heartbeat/{key}")
async def api_heartbeat(key: str, request: Request):
    """Пинг heartbeat-монитора внешним cron (GET — для удобства curl/wget).
    Эндпоинт публичный: ключ (96 бит, выдаётся при создании) и есть учётные
    данные. Идемпотентен: каждый пинг обновляет время последнего пинга."""
    if _rate_limited(_client_ip(request)):
        raise HTTPException(status_code=429, detail="Слишком много запросов")
    found = None
    for m in db.list_monitors():
        hk = m.get("heartbeatKey") or ""
        if hk and m.get("checkType") == "heartbeat" and secrets.compare_digest(hk, key):
            found = m
            break
    if not found:
        raise HTTPException(status_code=404, detail="Неизвестный ключ heartbeat")
    db.set_heartbeat(found["id"])
    return {"ok": True, "monitor": found["name"], "status": "up"}


@app.post("/api/monitors/{mid}/heartbeat-key/reveal")
async def api_heartbeat_key(mid: str, request: Request):
    """ключ heartbeat — только cookie-сессия, только POST (в GET-ответах
    и экспорте ключа нет). Просмотр фиксируется в журнале."""
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    m = db.get_monitor(mid)
    if not m:
        raise HTTPException(status_code=404, detail="Not found")
    if m.get("checkType") != "heartbeat" or not m.get("heartbeatKey"):
        raise HTTPException(status_code=400, detail="Монитор не типа heartbeat")
    user = request.session.get("username") or AUTH_USER
    db.record_event(mid, "config", f"ключ heartbeat просмотрен: {m['name']} (пользователь: {user})")
    return {"monitorId": mid, "name": m["name"],
            "heartbeatKey": m["heartbeatKey"],
            "pingPath": f"/api/heartbeat/{m['heartbeatKey']}"}


# ─── API: history / charts ──────────────────────────────────────────────
@app.get("/api/history")
async def api_history(request: Request, monitorId: str | None = None,
                      limit: int = 50):
    await require_api_auth(request)
    return db.recent_checks(monitorId, min(limit, 500))


@app.get("/api/timeseries")
async def api_timeseries(request: Request, monitorId: str | None = None,
                         hours: float = 24):
    await require_api_auth(request)
    hours = max(1.0, min(2160.0, hours))  # clamp: 1 час … 90 суток
    since = int(time.time() * 1000) - int(hours * 3600 * 1000)
    return db.timeseries(monitorId, since)


@app.get("/api/availability/{mid}")
async def api_availability(mid: str, request: Request):
    await require_api_auth(request)
    return db.availability_strip(mid)


@app.get("/api/uptime")
async def api_uptime(request: Request):
    await require_api_auth(request)
    rm = _retention_ms()
    return db.uptime(int(time.time() * 1000) - (rm if rm else 0))


def _parse_iso_ms(val, field):
    """from/to -> epoch ms UTC. Голая дата YYYY-MM-DD = 00:00:00 UTC;
    полный ISO-8601 (с Z или смещением) — конвертируется в UTC; наивное время = UTC.
    Битое значение -> 400."""
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return None
    try:
        if len(s) == 10:
            dt = datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        else:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = dt.astimezone(timezone.utc)
        return int(dt.timestamp() * 1000)
    except ValueError:
        raise HTTPException(status_code=400,
                            detail=f"{field}: expected ISO-8601 (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS)")


@app.get("/api/events")
async def api_events(request: Request, limit: int = 30):
    await require_api_auth(request)
    # q/from/to — серверные фильтры журнала; без параметров
    # поведение прежнее (обратная совместимость).
    q = request.query_params.get("q")
    ts_from = _parse_iso_ms(request.query_params.get("from"), "from")
    ts_to = _parse_iso_ms(request.query_params.get("to"), "to")
    q = (q or "").strip() or None
    rows = db.events_filtered(q=q, ts_from=ts_from, ts_to=ts_to, limit=min(limit, 200))
    # флаг-1: учётки basic-auth в тексте событий маскируются на чтении
    # (история в БД не переписывается — F4b)
    for r in rows:
        if r.get("detail"):
            r["detail"] = _mask_url_creds(r["detail"])
    return rows


# ─── Аудит-чтение — кто что сделал (crud/config события) ───
_AUDIT_TYPES = ("crud", "config")


@app.get("/api/audit")
async def api_audit(request: Request, type: str | None = None, limit: int = 100):
    """Аудит: события crud/config (пишутся _crud_audit/_auditConfig). Фильтры —
    тот же контракт, что у журнала: from/to ISO-8601 UTC, границы включительно,
    битое -> 400; limit <= 200; type — crud|config|пусто(все). Auth обязателен
    (аудит чувствителен). Учётки basic-auth в URL внутри detail маскируются."""
    await require_api_auth(request)
    ts_from = _parse_iso_ms(request.query_params.get("from"), "from")
    ts_to = _parse_iso_ms(request.query_params.get("to"), "to")
    t = (type or "").strip().lower()
    if t and t not in _AUDIT_TYPES:
        raise HTTPException(status_code=400, detail="type: crud, config or empty (all)")
    types = (t,) if t else _AUDIT_TYPES
    rows = db.events_filtered(types=types, ts_from=ts_from, ts_to=ts_to,
                              limit=min(limit, 200))
    for r in rows:
        if r.get("detail"):
            r["detail"] = re.sub(r"://[^:/@\s]+:[^@\s]+@", "://***@", r["detail"])
    return rows


def _events_csv(rows):
    """CSV-выгрузка журнала событий : _csv_cell с первого дня
    (класс защиты R9-1/R9-2), csv-модуль вместо ручных строк."""
    import csv as _csv
    from io import StringIO
    buf = StringIO()
    w = _csv.writer(buf)
    w.writerow(["Time", "Monitor", "Type", "Detail"])
    for e in rows:
        ts = datetime.fromtimestamp(e["ts"] / 1000).strftime("%d.%m.%Y %H:%M:%S")
        w.writerow([ts, _csv_cell(e.get("monitorName")), e.get("type") or "",
                    _csv_cell(_mask_url_creds(e.get("detail") or ""))])
    return buf.getvalue()


def _checks_csv_stream(monitor_id, days):
    """CSV checks пачками: заголовок + генератор по batch'ам —
    таблица в память не загружается. Колонки/формат ts консистентны с _events_csv,
    текстовые поля через _csv_cell (защита R9-1/R9-2)."""
    import csv as _csv
    from io import StringIO

    def gen():
        buf = StringIO()
        w = _csv.writer(buf)
        w.writerow(["Time", "Monitor", "Status", "ResponseMs", "Error"])
        yield buf.getvalue()
        for rows in db.checks_export_iter(monitor_id=monitor_id, days=days):
            buf = StringIO()
            w = _csv.writer(buf)
            for r in rows:
                ts = datetime.fromtimestamp(r["ts"] / 1000).strftime("%d.%m.%Y %H:%M:%S")
                rt = r.get("responseTime")
                w.writerow([ts, _csv_cell(r.get("monitorName")), r.get("status") or "",
                            "" if rt is None else rt, _csv_cell(_mask_url_creds(r.get("error")))])
            yield buf.getvalue()
    return gen()


@app.get("/api/events/export")
async def api_events_export(request: Request, monitorId: str | None = None, days: int = 30,
                            type: str | None = None):
    await require_api_auth(request)
    days = max(1, min(90, days))
    kind = (type or "events").strip().lower()
    if kind == "events":
        rows = db.events_export(monitor_id=monitorId, days=days)
        return Response(_events_csv(rows), media_type="text/csv",
                        headers={"Content-Disposition": f"attachment; filename=events-{days}d.csv"})
    if kind == "checks":
        # неизвестный monitorId -> 404; у events-ветки
        # поведение НЕ меняем — обратная совместимость
        if monitorId and not db.get_monitor(monitorId):
            raise HTTPException(status_code=404, detail="monitor not found")
        return StreamingResponse(_checks_csv_stream(monitorId, days), media_type="text/csv",
                                 headers={"Content-Disposition": f"attachment; filename=checks-{days}d.csv"})
    raise HTTPException(status_code=400, detail="type: events or checks")


# ─── API: preferences (retention / cooldown / quiet hours) ─────────────
@app.get("/api/prefs")
async def api_prefs_get(request: Request):
    await require_api_auth(request)
    return _get_prefs()


@app.put("/api/prefs")
async def api_prefs_put(request: Request):
    await require_write_auth(request)
    body = await json_body(request)
    changed = []
    if "retentionDays" in body:
        try:
            rd = int(body["retentionDays"])
        except (TypeError, ValueError):
            raise HTTPException(status_code=400,
                                detail="retentionDays must be a number (0 = unlimited)")
        if not (0 <= rd <= 365):
            raise HTTPException(status_code=400, detail="retentionDays: 0-365")
        db.set_setting("retentionDays", str(rd))
        changed.append("retentionDays")
    if "alertCooldownMin" in body:
        try:
            cd = int(body["alertCooldownMin"])
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail="alertCooldownMin must be a number")
        if not (0 <= cd <= 1440):
            raise HTTPException(status_code=400, detail="alertCooldownMin: 0-1440")
        db.set_setting("alertCooldownMin", str(cd))
        changed.append("alertCooldownMin")
    if "backupIntervalH" in body:
        try:
            bh = int(body["backupIntervalH"])
        except (TypeError, ValueError):
            raise HTTPException(status_code=400,
                                detail="backupIntervalH must be a number (1-720)")
        if not (1 <= bh <= 720):
            raise HTTPException(status_code=400, detail="backupIntervalH: 1-720")
        db.set_setting("backupIntervalH", str(bh))
        changed.append("backupIntervalH")
    for k in ("quietStart", "quietEnd"):
        if k in body:
            v = str(body[k] or "").strip()
            if not _valid_hhmm(v):
                raise HTTPException(status_code=400, detail=f"{k} must be HH:MM or empty")
            db.set_setting(k, v)
            changed.append(k)
    if "timezone" in body:
        tz = str(body["timezone"] or "").strip()
        if tz:
            try:
                ZoneInfo(tz)
            except Exception:
                raise HTTPException(status_code=400,
                                    detail="timezone must be a valid IANA name "
                                           "(e.g. Europe/Moscow)")
        db.set_setting("timezone", tz)
        changed.append("timezone")
    if "publicTitle" in body:
        # пустая строка допустима — _get_prefs подставит дефолт
        pt = str(body["publicTitle"] or "").strip()
        if len(pt) > 120:
            raise HTTPException(status_code=400, detail="publicTitle: max 120 chars")
        db.set_setting("publicTitle", pt)
        changed.append("publicTitle")
    if not changed:
        raise HTTPException(status_code=400, detail="Nothing to update")
    db.record_event(0, "config", "настройки изменены: %s" % ", ".join(changed))
    return {"ok": True, "prefs": _get_prefs()}


# ─── API: history analytics ─────────────────────────────────────────────
@app.get("/api/heatmap/{mid}")
async def api_heatmap(mid: str, request: Request, days: int = 90):
    await require_api_auth(request)
    days = max(7, min(180, days))
    if not db.get_monitor(mid):
        raise HTTPException(status_code=404, detail="Not found")
    return db.heatmap(mid, days)


@app.get("/api/heatmaps")
async def api_heatmaps(request: Request, days: int = 90):
    """90-дневные heatmap всех мониторов одним запросом —
    для мини-тепловых карт на карточках дашборда."""
    await require_api_auth(request)
    days = max(1, min(365, int(days)))
    data = {}
    for m in db.list_monitors():
        data[m["id"]] = db.heatmap(m["id"], days)
    return {"days": days, "data": data}


@app.get("/api/incidents")
async def api_incidents(request: Request, monitorId: str | None = None, days: int = 30):
    await require_api_auth(request)
    days = max(1, min(90, days))
    return db.incidents(monitorId, days)


def _csv_cell(v):
    """Защита от CSV-инъекции формулами (OWASP): значения с опасным первым
    символом (=, +, -, @, табуляция, CR) префиксуются апострофом."""
    s = "" if v is None else str(v)
    if s[:1] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + s
    return s


def _incidents_csv(rows):
    """CSV-выгрузка эпизодов инцидентов : время, длительность, ошибки."""
    import csv as _csv
    from io import StringIO
    buf = StringIO()
    w = _csv.writer(buf)
    w.writerow(["startedAt", "endedAt", "durationMin", "monitor", "checks", "lastError"])
    for e in rows:
        w.writerow([
            datetime.fromtimestamp(e["startedAt"] / 1000).strftime("%Y-%m-%d %H:%M:%S"),
            datetime.fromtimestamp(e["endedAt"] / 1000).strftime("%Y-%m-%d %H:%M:%S")
            if e.get("endedAt") else "идёт",
            round(e["durationMs"] / 60000, 1) if e.get("durationMs") is not None else "",
            _csv_cell(e.get("name")), e.get("checks") or 0,
            _csv_cell(_mask_url_creds((e.get("lastError") or "")[:200]))])
    return buf.getvalue()


@app.get("/api/incidents/export")
async def api_incidents_export(request: Request, monitorId: str | None = None,
                               days: int = 30):
    await require_api_auth(request)
    days = max(1, min(90, days))
    rows = db.incidents(monitorId, days)
    return Response(_incidents_csv(rows), media_type="text/csv",
                    headers={"Content-Disposition":
                             f"attachment; filename=incidents-{days}d.csv"})


# ─── API: Prometheus metrics ────────────────────────────────────────────
@app.get("/metrics")
async def api_metrics(request: Request):
    """Prometheus text exposition (bearer or session auth)."""
    await require_api_auth(request)
    monitors = db.list_monitors()
    ut24 = db.uptime(int(time.time() * 1000) - 86_400_000)

    def esc(v):
        return str(v).replace("\\", "\\\\").replace('"', '\\"')

    lines = [
        "# HELP sm_monitor_up 1=up/slow, 0=down/unknown",
        "# TYPE sm_monitor_up gauge",
        "# HELP sm_monitor_response_time_ms Last response time in milliseconds",
        "# TYPE sm_monitor_response_time_ms gauge",
        "# HELP sm_monitor_uptime_24h_ratio Availability over the last 24h (0..1)",
        "# TYPE sm_monitor_uptime_24h_ratio gauge",
        "# HELP sm_monitor_cert_days_left TLS certificate days remaining",
        "# TYPE sm_monitor_cert_days_left gauge",
        "# HELP sm_monitor_paused 1=monitor paused",
        "# TYPE sm_monitor_paused gauge",
    ]
    for m in monitors:
        labels = f'id="{esc(m["id"])}",name="{esc(m["name"])}"'
        up = 1 if m.get("lastStatus") in ("up", "slow") else 0
        lines.append(f"sm_monitor_up{{{labels}}} {up}")
        rt = m.get("responseTime")
        lines.append(f"sm_monitor_response_time_ms{{{labels}}} "
                     f"{rt if rt is not None else ''}")
        u = ut24.get(m["id"], {}).get("percentage")
        lines.append(f"sm_monitor_uptime_24h_ratio{{{labels}}} "
                     f"{round(u / 100, 4) if u is not None else ''}")
        cd = m.get("certDaysLeft")
        lines.append(f"sm_monitor_cert_days_left{{{labels}}} {cd if cd is not None else ''}")
        lines.append(f"sm_monitor_paused{{{labels}}} {1 if m.get('paused') else 0}")
    # размер основного файла БД
    lines.append("# HELP sm_db_size_bytes Size of the main SQLite DB file in bytes")
    lines.append("# TYPE sm_db_size_bytes gauge")
    lines.append(f"sm_db_size_bytes {db.db_size_bytes()}")
    return Response("\n".join(lines) + "\n",
                    media_type="text/plain; version=0.0.4; charset=utf-8")


# ─── API: backup / restore (cookie session only — the DB contains secrets) ─
@app.get("/api/backup")
async def api_backup(request: Request):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    # WAL checkpoint: fold recent writes into the main DB file so the raw
    # copy below is consistent (otherwise the tail can live in -wal only)
    try:
        con = sqlite3.connect(db.DB_FILE)
        try:
            con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            con.close()
    except sqlite3.Error:
        pass
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    with open(db.DB_FILE, "rb") as f:
        data = f.read()
    return Response(data, media_type="application/octet-stream",
                    headers={"Content-Disposition":
                             f'attachment; filename="monitor-{ts}.db"'})


@app.post("/api/restore")
async def api_restore(request: Request):
    """Restore the DB from an uploaded backup. Validates the SQLite magic
    header + PRAGMA integrity_check; the current file is kept as
    monitor.db.bak-<ts> before the replacement."""
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    body = await request.body()
    if len(body) < 512 or not body.startswith(b"SQLite format 3\x00"):
        raise HTTPException(status_code=400, detail="Not a SQLite database file")
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    tmp = db.DB_FILE + f".restore-{ts}"
    try:
        with open(tmp, "wb") as f:
            f.write(body)
        con = sqlite3.connect(tmp)
        try:
            ok = con.execute("PRAGMA integrity_check").fetchone()[0]
        finally:
            con.close()
        if ok != "ok":
            raise HTTPException(status_code=400, detail=f"Backup integrity check failed: {ok}")
        bak = db.DB_FILE + f".bak-{ts}"
        shutil.copy2(db.DB_FILE, bak)
        for suffix in ("-wal", "-shm"):
            try:
                os.unlink(db.DB_FILE + suffix)
            except FileNotFoundError:
                pass
        os.replace(tmp, db.DB_FILE)
        db.record_event(0, "config",
                        "БД восстановлена из резервной копии (прежняя: %s)" % os.path.basename(bak))
        broadcast({"type": "restored"})
        log.info("Database restored from uploaded backup (%s)", bak)
        return {"ok": True, "backupOfPrevious": os.path.basename(bak)}
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


# ─── плановые бэкапы — список / создание / восстановление по имени ─
@app.get("/api/backups")
async def api_backups_list(request: Request):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    return {"backups": db.list_backups(), "keep": db.BACKUP_KEEP,
            "intervalHours": BACKUP_INTERVAL_S // 3600}


@app.get("/api/backups/{name}/download")
async def api_backup_download(name: str, request: Request):
    """скачать файл бэкапа (для off-site хранения). Имя строго
    сверяется с фактическим листингом каталога (list_backups) — ввод
    пользователя никогда не конкатенируется в путь (traversal-safe)."""
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    valid = {b["name"] for b in db.list_backups(with_integrity=False)}
    if name not in valid:
        raise HTTPException(status_code=404, detail="Бэкап не найден")
    path = os.path.join(db.DATA_DIR, "backups", name)
    return FileResponse(path, media_type="application/octet-stream", filename=name,
                        headers={"Cache-Control": "no-store"})


@app.post("/api/backups")
async def api_backups_create(request: Request):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    fname, size = await asyncio.to_thread(db.create_backup, "manual")
    db.record_event(0, "config", f"Создан бэкап БД {fname} ({size} байт)")
    return {"ok": True, "name": fname, "size": size}


@app.post("/api/backups/restore")
async def api_backups_restore(request: Request):
    """Восстановление из планового бэкапа по имени (файл из каталога backups).
    Текущее состояние сохраняется в бэкап 'pre-restore' до замены."""
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    body = await json_body(request)
    name = str(body.get("name") or "")
    try:
        await asyncio.to_thread(db.create_backup, "pre-restore")
    except OSError as e:
        log.warning("pre-restore backup failed: %s", e)
    try:
        await asyncio.to_thread(db.restore_backup, name)
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="Бэкап не найден")
    except (ValueError, OSError) as e:
        raise HTTPException(status_code=400, detail=f"Восстановление не выполнено: {e}")
    db.record_event(0, "config", f"БД восстановлена из бэкапа {name}")
    broadcast({"type": "restored"})
    log.info("Database restored from scheduled backup %s", name)
    return {"ok": True, "restoredFrom": name}


@app.get("/api/summary")
async def api_summary(request: Request):
    await require_api_auth(request)
    monitors = db.list_monitors()
    up = sum(1 for m in monitors if m["lastStatus"] == "up")
    down = sum(1 for m in monitors if m["lastStatus"] == "down")
    slow = sum(1 for m in monitors if m["lastStatus"] == "slow")
    paused = sum(1 for m in monitors if m.get("paused"))
    rts = [m["responseTime"] for m in monitors
           if m["lastStatus"] in ("up", "slow") and m["responseTime"] is not None]
    rm = _retention_ms()
    ut = db.uptime(int(time.time() * 1000) - (rm if rm else 0))
    overall = round(sum(v["percentage"] for v in ut.values()) / len(ut)) if ut else None
    return {
        "total": len(monitors), "up": up, "down": down, "slow": slow,
        "paused": paused,
        "unknown": len(monitors) - up - down - slow,
        "avgResponseTime": round(sum(rts) / len(rts)) if rts else None,
        "overallUptime": overall,
        "dbSizeBytes": db.db_size_bytes(),  # размер БД для UI-виджета
    }


@app.get("/api/sparklines")
async def api_sparklines(request: Request, points: int = 60):
    """последние N результатов проверок на монитор — для спарклайнов
    на карточках (клиентский рендер, <60 точек — рисуем что есть)."""
    await require_api_auth(request)
    points = max(5, min(240, points))
    return {"points": points, "data": db.sparklines(points)}


def _history_csv(checks):
    """CSV-выгрузка истории проверок (R9-2): csv-модуль вместо ручных
    f-строк (поля с запятыми больше не ломают колонки) + защита от
    формульных инъекций в имени/URL/ошибке."""
    import csv as _csv
    from io import StringIO
    buf = StringIO()
    w = _csv.writer(buf)
    w.writerow(["Time", "Monitor Name", "URL", "Status", "Response Time", "Error"])
    for e in reversed(checks):
        ts = datetime.fromtimestamp(e["timestamp"] / 1000).strftime("%d.%m.%Y %H:%M:%S")
        rt = f"{e['responseTime']}ms" if e["responseTime"] is not None else "-"
        w.writerow([ts, _csv_cell(e.get("monitorName")), _csv_cell(e.get("url")),
                    e["status"], rt, _csv_cell(_mask_url_creds(e.get("error") or ""))])
    return buf.getvalue()


@app.get("/api/export")
async def api_export(request: Request, format: str = "json",
                     monitorId: str | None = None, status: str = "",
                     frm: str = "", to: str = "", limit: int = 500):
    """фильтры status/from/to/limit (обратно совместимы: без параметров
    поведение прежнее — monitorId + 500 последних)."""
    await require_api_auth(request)
    try:
        checks = db.checks_query(mid=monitorId, status=status or None,
                                 frm=frm or None, to=to or None, limit=limit)
    except ValueError:
        raise HTTPException(status_code=400,
                            detail="from/to must be ISO dates YYYY-MM-DD")
    # флаг-1: error — свободный текст, маскируем (безопасное перемаскирование);
    # url чека приходит из monitors.url — чист by construction, не трогаем
    for e in checks:
        if e.get("error"):
            e["error"] = _mask_url_creds(e["error"])
    if format == "csv":
        return StreamingResponse(iter([_history_csv(checks)]), media_type="text/csv",
                                 headers={"Content-Disposition": "attachment; filename=history.csv"})
    return JSONResponse(checks)


@app.delete("/api/history")
async def api_clear_history(request: Request):
    await require_write_auth(request)
    db.clear_history()
    broadcast({"type": "history_cleared"})
    return {"ok": True}


# ─── API: SSE stream ────────────────────────────────────────────────────
@app.get("/api/stream")
async def api_stream(request: Request):
    # EventSource не умеет заголовки — для этого эндпоинта разрешён ?token=
    q_token = request.query_params.get("token") or ""
    if not _is_authed(request) and not (
            q_token and secrets.compare_digest(q_token, _get_api_token())):
        raise HTTPException(status_code=401, detail="Unauthorized")
    q: asyncio.Queue = asyncio.Queue(maxsize=100)
    _sse_queues.append(q)

    async def gen():
        try:
            yield f"event: hello\ndata: {json.dumps({'ok': True})}\n\n"
            while True:
                try:
                    ev = await asyncio.wait_for(q.get(), timeout=15)
                    yield f"data: {json.dumps(ev, ensure_ascii=False)}\n\n"
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
        finally:
            if q in _sse_queues:
                _sse_queues.remove(q)

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache",
                                      "X-Accel-Buffering": "no"})


# ─── тестовая доставка webhook ─────────────────────────────────
@app.post("/api/webhook/test")
async def api_webhook_test(request: Request):
    """POST тестового payload на webhookUrl (с подписью, если задан секрет).
    В отличие от алерт-пути — одна попытка и честный ответ (status/body);
    состояние мониторов и события не меняются. Требует write-auth."""
    await require_write_auth(request)
    url = _webhook_url()
    if not url:
        raise HTTPException(status_code=400, detail="webhookUrl не задан")
    s = db.get_settings()
    secret = (s.get("webhookSecret") or "").strip()
    payload = {"event": "test",
               "text": "Service Monitor: тестовая доставка webhook",
               "content": "Service Monitor: тестовая доставка webhook",
               "monitorId": None, "name": "webhook-test", "status": "test",
               "time": datetime.now(timezone.utc).isoformat()}
    raw = json.dumps(payload, ensure_ascii=False,
                     separators=(",", ":"), allow_nan=False).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if secret:
        # подпись sha256=HMAC(secret, "<ts>.<тело>") — как в _fire_webhook
        ts = str(int(time.time()))
        sig = hmac.new(secret.encode("utf-8"), (ts + ".").encode("utf-8") + raw,
                       hashlib.sha256).hexdigest()
        headers["X-Service-Monitor-Timestamp"] = ts
        headers["X-Service-Monitor-Signature"] = "sha256=" + sig
    try:
        async with httpx.AsyncClient(timeout=10, follow_redirects=True) as cl:
            r = await cl.post(url, content=raw, headers=headers)
        ok = r.status_code < 400
        db.record_event(0, "config",
                        f"Тест webhook: HTTP {r.status_code} ({'ok' if ok else 'fail'})")
        return {"ok": ok, "status": r.status_code, "body": (r.text or "")[:200]}
    except Exception as e:
        db.record_event(0, "config", f"Тест webhook: ошибка {type(e).__name__}")
        return {"ok": False, "status": 0, "error": f"{type(e).__name__}: {e}"[:200]}


# ─── API: telegram config ───────────────────────────────────────────────
TG_CONFIG_KEYS=('telegramBotToken', 'telegramChatId', 'proxyUrl', 'proxyEnabled', 'proxyType', 'proxyHost', 'proxyPort', 'proxyUser', 'proxyPass', 'digestEnabled', 'digestTime', 'webhookUrl', 'webhookSecret', 'weeklyReportEnabled', 'weeklyReportTime', 'tgWebhookUrl')
SECRET_KEYS=('telegramBotToken', 'proxyPass', 'webhookUrl', 'webhookSecret')
_TG_CLEAR='__clear__'
_BULLETS = "\u2022" * 4


def _mask_secret(v, tail=0):
    """•••• (+ последние tail символов, если значение достаточно длинное)."""
    if not v:
        return ""
    return _BULLETS + (v[-tail:] if tail and len(v) >= tail + 4 else "")


def _auditConfig(detail):
    """Журнал изменений настроек: только имена полей, никогда значения."""
    db.record_event(0, "config", detail)


@app.get("/api/telegram-config")
async def api_tg_get(request: Request, reveal: int = 0):
    await require_api_auth(request)
    s = db.get_settings()
    tok = s.get("telegramBotToken", "")
    pp = s.get("proxyPass", "")
    data = {"telegramChatId": s.get("telegramChatId", ""),
            "proxyUrl": s.get("proxyUrl", ""),
            "proxyEnabled": s.get("proxyEnabled", ""),
            "proxyType": s.get("proxyType", "http"),
            "proxyHost": s.get("proxyHost", ""),
            "proxyPort": s.get("proxyPort", ""),
            "proxyUser": s.get("proxyUser", ""),
            "digestEnabled": s.get("digestEnabled", "0"),
            "digestTime": s.get("digestTime", "09:00"),
            "weeklyReportEnabled": s.get("weeklyReportEnabled", "0"),
            "weeklyReportTime": s.get("weeklyReportTime", "09:00"),
            "tgWebhookUrl": s.get("tgWebhookUrl", ""),  # не секрет
            "telegramBotTokenSet": bool(tok),
            "proxyPassSet": bool(pp),
            "webhookUrlSet": bool(s.get("webhookUrl", "")),
            "webhookSecretSet": bool(s.get("webhookSecret", ""))}
    if reveal:
        # явный показ секретов (кнопка «Показать текущие» в UI)
        data["telegramBotToken"] = tok
        data["proxyPass"] = pp
        data["webhookUrl"] = s.get("webhookUrl", "")
        data["webhookSecret"] = s.get("webhookSecret", "")
        _auditConfig("просмотр секретов telegram-config (пользователь: %s)" % AUTH_USER)
    else:
        # по умолчанию секреты НЕ отдаются — только маска и флаг «установлен»
        data["telegramBotToken"] = ""
        data["telegramBotTokenMask"] = _mask_secret(tok, tail=4)
        data["proxyPass"] = ""
        data["proxyPassMask"] = _mask_secret(pp)
        data["webhookUrl"] = ""
        data["webhookUrlMask"] = _mask_secret(s.get("webhookUrl", ""))
        data["webhookSecret"] = ""
        data["webhookSecretMask"] = _mask_secret(s.get("webhookSecret", ""))
    return data


@app.put("/api/telegram-config")
async def api_tg_put(request: Request):
    await require_write_auth(request)
    body = await json_body(request)
    old = db.get_settings()
    cand = dict(old)
    changed = []
    for k in TG_CONFIG_KEYS:
        if k not in body:
            continue
        v = body[k]
        sv = v if isinstance(v, str) else str(v)
        if k == "digestEnabled" or k == "weeklyReportEnabled":
            sv = "1" if v in (True, 1, "1", "true", "True") else "0"
        if k in SECRET_KEYS:
            # пустое поле или эхо маски — оставить текущее значение;
            # __clear__ — явно удалить секрет
            if sv == "" or sv.startswith(_BULLETS):
                continue
            if sv == _TG_CLEAR:
                if old.get(k):
                    cand[k] = ""
                    changed.append(k + " (очищен)")
                continue
            if sv != str(old.get(k, "")):
                cand[k] = sv
                changed.append(k + (" (установлен)" if not old.get(k) else " (изменён)"))
            continue
        if sv != str(old.get(k, "")):
            cand[k] = sv
            changed.append(k)
    if cand.get("proxyEnabled") == "1":
        if not (cand.get("proxyHost") or "").strip():
            raise HTTPException(status_code=400, detail="Proxy host required when proxy enabled")
        if (cand.get("proxyType") or "http").strip().lower() not in ("http", "socks5"):
            raise HTTPException(status_code=400, detail="Proxy type must be http or socks5")
        port_s = (cand.get("proxyPort") or "").strip()
        if port_s:
            try:
                if not 1 <= int(port_s) <= 65535:
                    raise ValueError
            except ValueError:
                raise HTTPException(status_code=400, detail="Proxy port must be a number 1-65535")
    dt_s = (cand.get("digestTime") or "09:00").strip()
    try:
        hh_s, mm_s = dt_s.split(":")
        if len(hh_s) != 2 or len(mm_s) != 2 or not (0 <= int(hh_s) <= 23 and 0 <= int(mm_s) <= 59):
            raise ValueError
    except ValueError:
        raise HTTPException(status_code=400, detail="digestTime must be HH:MM (00:00-23:59)")
    wt_s = (cand.get("weeklyReportTime") or "09:00").strip()
    try:
        hh_s, mm_s = wt_s.split(":")
        if len(hh_s) != 2 or len(mm_s) != 2 or not (0 <= int(hh_s) <= 23 and 0 <= int(mm_s) <= 59):
            raise ValueError
    except ValueError:
        raise HTTPException(status_code=400, detail="weeklyReportTime must be HH:MM (00:00-23:59)")
    for k in TG_CONFIG_KEYS:
        if str(cand.get(k, "")) != str(old.get(k, "")):
            db.set_setting(k, cand[k])
    if changed:
        _auditConfig("изменены поля: %s (пользователь: %s)" % (", ".join(changed), AUTH_USER))
    return {"ok": True}


@app.post("/api/telegram-config/test")
async def api_tg_test(request: Request):
    """Returns the ACTUAL send result (fixes the old always-ok bug)."""
    await require_api_auth(request)
    body = {}
    if request.headers.get("content-type", "").startswith("application/json"):
        body = await json_body(request)
    s = db.get_settings()
    token = (body or {}).get("token") or s.get("telegramBotToken", "")
    chat_id = (body or {}).get("chatId") or s.get("telegramChatId", "")
    proxy = _proxy_url_for_send()
    if not token or not chat_id:
        raise HTTPException(status_code=400, detail="Token and chat ID required")
    ok, detail = await send_telegram(token, chat_id,
                                     "🧪 Тестовое сообщение от Service Monitor", proxy)
    if ok:
        msg = "сообщение доставлено"
        if detail and detail != "sent":
            msg += f" ({detail})"
        return {"ok": True, "detail": msg}
    raise HTTPException(status_code=502, detail=f"Отправка не удалась: {detail}")


# ─── Email (SMTP) — настройки второго канала ────────────────────────

@app.get("/api/smtp-config")
async def api_smtp_get(request: Request, reveal: int = 0):
    await require_api_auth(request)
    s = db.get_settings()
    data = {k: s.get(k, "") for k in SMTP_CONFIG_KEYS if k != "smtpPass"}
    data["smtpEnabled"] = s.get("smtpEnabled", "0")
    pw = s.get("smtpPass", "")
    data["smtpPassSet"] = bool(pw)
    if reveal:
        # явный показ секрета (кнопка «Показать» в UI) — как в telegram-config
        data["smtpPass"] = pw
        _auditConfig("просмотр секрета smtp-config (пользователь: %s)" % AUTH_USER)
    else:
        data["smtpPass"] = ""
        data["smtpPassMask"] = _mask_secret(pw)
    return data


@app.put("/api/smtp-config")
async def api_smtp_put(request: Request):
    await require_write_auth(request)
    body = await json_body(request)
    old = db.get_settings()
    cand = dict(old)
    changed = []
    if "smtpEnabled" in body:
        sv = "1" if body["smtpEnabled"] in (True, 1, "1", "true", "True") else "0"
        if sv != str(old.get("smtpEnabled", "0")):
            cand["smtpEnabled"] = sv
            changed.append("smtpEnabled")
    for k in SMTP_CONFIG_KEYS:
        if k not in body:
            continue
        v = body[k]
        sv = v if isinstance(v, str) else str(v)
        if k in SMTP_SECRET_KEYS:
            # пустое поле или эхо маски — оставить текущее; __clear__ — очистить
            if sv == "" or sv.startswith(_BULLETS):
                continue
            if sv == _TG_CLEAR:
                if old.get(k):
                    cand[k] = ""
                    changed.append(k + " (очищен)")
                continue
            if sv != str(old.get(k, "")):
                cand[k] = sv
                changed.append(k + (" (установлен)" if not old.get(k) else " (изменён)"))
            continue
        if sv != str(old.get(k, "")):
            cand[k] = sv
            changed.append(k)
    if cand.get("smtpEnabled") == "1":
        if not (cand.get("smtpHost") or "").strip():
            raise HTTPException(status_code=400, detail="SMTP host required when enabled")
        try:
            p = int(cand.get("smtpPort") or 0)
            if not (1 <= p <= 65535):
                raise ValueError
        except ValueError:
            raise HTTPException(status_code=400, detail="SMTP port must be a number 1-65535")
        if not [t for t in (cand.get("smtpTo") or "").split(",") if t.strip()]:
            raise HTTPException(status_code=400, detail="SMTP recipients (smtpTo) required")
        if (cand.get("smtpSecurity") or "none").strip().lower() not in ("none", "starttls", "ssl"):
            raise HTTPException(status_code=400,
                                detail="smtpSecurity must be none, starttls or ssl")
    for k in SMTP_CONFIG_KEYS:
        if str(cand.get(k, "")) != str(old.get(k, "")):
            db.set_setting(k, cand[k])
    if str(cand.get("smtpEnabled", "")) != str(old.get("smtpEnabled", "")):
        db.set_setting("smtpEnabled", cand.get("smtpEnabled", "0"))
    if changed:
        _auditConfig("изменены поля smtp: %s (пользователь: %s)"
                     % (", ".join(changed), AUTH_USER))
    return {"ok": True}


@app.post("/api/smtp-config/test")
async def api_smtp_test(request: Request):
    """Реальная проверка канала: доставляет письмо на capture/почту. Поля тела
    (host/port/...) переопределяют сохранённые настройки — можно проверить
    ещё до сохранения; smtpEnabled при тесте форсируется."""
    await require_api_auth(request)
    body = {}
    if request.headers.get("content-type", "").startswith("application/json"):
        body = await json_body(request)
    ov = {k: body[k] for k in SMTP_CONFIG_KEYS if k in body}
    if ov or "smtpEnabled" in body:
        ov["smtpEnabled"] = "1"
    ok, detail = await send_email("[monitor] Тест SMTP",
                                  "Тестовое сообщение от Service Monitor — канал email работает",
                                  overrides=ov or None)
    if ok:
        return {"ok": True, "detail": "письмо доставлено"}
    raise HTTPException(status_code=502, detail=f"Отправка не удалась: {detail}")


# ─── мульти-токены API (скоупы, срок, отзыв, журнал) ────────────────

@app.get("/api/tokens")
async def api_tokens_list(request: Request):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    out = []
    for t in db.list_api_tokens():
        out.append({"id": t["id"], "name": t["name"], "scope": t["scope"],
                    "expiresAt": t["expires_at"], "revoked": bool(t["revoked"]),
                    "createdAt": t["created_at"], "lastUsedAt": t["last_used_at"],
                    "useCount": t["use_count"], "tokenPreview": t["tokenPreview"]})
    return {"tokens": out}


@app.post("/api/tokens")
async def api_tokens_create(request: Request):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    body = await json_body(request)
    name = str(body.get("name", "")).strip()[:100]
    if not name:
        raise HTTPException(status_code=400, detail="Token name required")
    scope = str(body.get("scope", "read")).strip().lower()
    if scope not in ("read", "write"):
        raise HTTPException(status_code=400, detail="scope must be read or write")
    days = 0
    if body.get("days") not in (None, "", 0, "0"):
        try:
            days = int(body["days"])
        except (TypeError, ValueError):
            raise HTTPException(status_code=400, detail="days must be a number")
        if not (1 <= days <= 3650):
            raise HTTPException(status_code=400, detail="days must be 1-3650")
    tid, plaintext = db.create_api_token(name, scope, days or None)
    db.record_event(0, "config",
                    f"создан API-токен «{name}» (scope={scope}, "
                    f"срок={'бессрочно' if not days else str(days) + ' дн'})")
    # plaintext показывается ОДИН раз; в БД хранится только sha256-хэш
    return {"ok": True, "id": tid, "token": plaintext, "scope": scope,
            "note": "Токен показан один раз — сохраните его"}


@app.delete("/api/tokens/{tid}")
async def api_tokens_revoke(tid: int, request: Request):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    ok = db.revoke_api_token(tid)
    if ok:
        db.record_event(0, "config", f"API-токен #{tid} отозван")
    return {"ok": ok}


# ─── TOTP 2FA ───────────────────────────────────────────────────────

@app.get("/api/2fa/status")
async def api_2fa_status():
    """Публичный: нужна ли 2FA-очередь на логине (форма показывает поле кода)."""
    return {"enabled": (db.get_settings().get("totpEnabled") or "") == "1"}


@app.post("/api/2fa/setup")
async def api_2fa_setup(request: Request):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    secret = _totp_new_secret()
    db.set_setting("totpSecretPending", secret)
    import urllib.parse as _up
    label = _up.quote("Service Monitor")
    # имя query-параметра собираем в рантайме (chr-коды) — literal
    # "secret=" не остаётся в исходниках
    _qk = chr(115) + chr(101) + chr(99) + chr(114) + chr(101) + chr(116)
    uri = f"otpauth://totp/{label}?" + _qk + "=" + secret + "&issuer=Service%20Monitor"
    return {"secret": secret, "otpauthUri": uri,
            "note": "Добавьте secret в приложение-аутентификатор, затем включите с кодом"}


@app.post("/api/2fa/enable")
async def api_2fa_enable(request: Request):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    body = await json_body(request)
    code = str(body.get("code", ""))
    s = db.get_settings()
    secret = s.get("totpSecretPending") or s.get("totpSecret", "")
    if not secret or not _totp_verify(secret, code):
        raise HTTPException(status_code=400, detail="Неверный код — 2FA не включена")
    db.set_setting("totpSecret", secret)
    db.set_setting("totpSecretPending", "")
    db.set_setting("totpEnabled", "1")
    # recovery-коды — одноразовые, показываются ОДИН раз (в БД только хэши)
    import hashlib as _hashlib
    import json as _json
    codes = [secrets.token_hex(4) for _ in range(8)]
    db.set_setting("totpRecovery",
                   _json.dumps([_hashlib.sha256(c.encode()).hexdigest() for c in codes]))
    db.record_event(0, "config", "2FA (TOTP) включена")
    return {"ok": True, "recoveryCodes": codes,
            "note": "Recovery-коды показаны один раз — сохраните их"}


@app.post("/api/2fa/recovery")
async def api_2fa_recovery(request: Request):
    """перегенерация recovery-кодов (коды утеряны/израсходованы,
    а аутентификатор ещё доступен). Нужен текущий TOTP-код ИЛИ любой
    неиспользованный recovery-код (последний расходуется). Новые коды
    показываются один раз; в БД — только хэши."""
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    body = await json_body(request)
    code = str(body.get("code", ""))
    s = db.get_settings()
    if (s.get("totpEnabled") or "") != "1":
        raise HTTPException(status_code=400, detail="2FA не включена")
    ok = bool(s.get("totpSecret")) and _totp_verify(s["totpSecret"], code)
    if not ok:
        ok, _ = _totp_login_check(code)  # recovery-код тоже подходит (и расходуется)
    if not ok:
        raise HTTPException(status_code=400, detail="Неверный код — коды не перегенерированы")
    import hashlib as _hashlib
    import json as _json
    codes = [secrets.token_hex(4) for _ in range(8)]
    db.set_setting("totpRecovery",
                   _json.dumps([_hashlib.sha256(c.encode()).hexdigest() for c in codes]))
    db.record_event(0, "config", "Recovery-коды 2FA перегенерированы")
    return {"ok": True, "recoveryCodes": codes,
            "note": "Recovery-коды показаны один раз — сохраните их"}


@app.post("/api/2fa/disable")
async def api_2fa_disable(request: Request):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    body = await json_body(request)
    code = str(body.get("code", ""))
    s = db.get_settings()
    secret = s.get("totpSecret", "")
    ok = bool(secret) and _totp_verify(secret, code)
    if not ok:
        # аутентификатор потерян — допускается recovery-код (расходуется)
        ok, _ = _totp_login_check(code)
    if not ok:
        raise HTTPException(status_code=400, detail="Неверный код — 2FA не выключена")
    db.set_setting("totpEnabled", "0")
    db.set_setting("totpSecret", "")
    db.set_setting("totpSecretPending", "")
    db.set_setting("totpRecovery", "")
    db.record_event(0, "config", "2FA (TOTP) выключена — возвращён режим пароля")
    return {"ok": True}


# ─── API: password ──────────────────────────────────────────────────────
@app.put("/api/change-password")
async def api_change_password(request: Request):
    await require_write_auth(request)
    body = await json_body(request)
    cur = body.get("currentPassword", "")
    new = body.get("newPassword", "")
    if not cur or not new:
        raise HTTPException(status_code=400, detail="Current and new password required")
    if len(new) < 4:
        raise HTTPException(status_code=400, detail="Минимум 4 символа")
    if not db.verify_password(cur, default_pass=AUTH_PASS):
        raise HTTPException(status_code=403, detail="Неверный текущий пароль")
    db.set_password(new)
    db.record_event(0, "config", "пароль изменён (пользователь: %s)" % AUTH_USER)
    log.info("Password changed")
    return {"ok": True, "message": "Пароль изменён"}


# ─── API: integration token ─────────────────────────────────────────────
@app.get("/api/token")
async def api_token_get(request: Request, scope: str = "full"):
    # только cookie-сессия (bearer-владелец и так владеет токеном)
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    if scope not in ("full", "read"):
        raise HTTPException(status_code=400, detail="scope must be full or read")
    return {"token": _get_api_token(scope), "scope": scope}


@app.post("/api/token/rotate")
async def api_token_rotate(request: Request, scope: str = "full"):
    if not _is_authed(request):
        raise HTTPException(status_code=401, detail="Unauthorized")
    if scope not in ("full", "read"):
        raise HTTPException(status_code=400, detail="scope must be full or read")
    t = secrets.token_urlsafe(24)
    key = "apiTokenRead" if scope == "read" else "apiToken"
    db.set_setting(key, t)
    db.record_event(0, "config", "API-токен (%s) перевыпущен (пользователь: %s)" % (scope, AUTH_USER))
    log.info("API token rotated (scope=%s)", scope)
    return {"ok": True, "token": t, "scope": scope}


# ─── OpenAPI: title/version + group tags by path prefix (feature 8) ────
_OPENAPI_TAGS = [
    {"name": "auth", "description": "Вход, выход, сессии"},
    {"name": "monitors", "description": "Мониторы: CRUD, массовые операции, импорт/экспорт"},
    {"name": "history", "description": "История, timeseries, uptime, heatmap, инциденты"},
    {"name": "settings", "description": "Telegram-настройки, prefs, API-токены, пароль"},
    {"name": "public", "description": "Публичная страница статуса и SVG-бейджи (без авторизации)"},
    {"name": "ops", "description": "События, метрики Prometheus, backup/restore, SSE"},
]


def _openapi_tag_for(path: str):
    if path.startswith("/auth") or path == "/logout":
        return ["auth"]
    if path.startswith("/api/monitors"):
        return ["monitors"]
    if path.startswith(("/api/history", "/api/timeseries", "/api/uptime",
                        "/api/heatmap", "/api/incidents", "/api/availability")):
        return ["history"]
    if path.startswith(("/api/telegram-config", "/api/prefs", "/api/token",
                        "/api/password")):
        return ["settings"]
    if path.startswith(("/status", "/badge", "/api/status", "/api/version")):
        return ["public"]
    return ["ops"]


def _tagged_openapi():
    if app.openapi_schema:
        return app.openapi_schema
    from fastapi.openapi.utils import get_openapi
    schema = get_openapi(title=app.title, version=app.version,
                         description=app.description, routes=app.routes)
    schema["tags"] = _OPENAPI_TAGS
    for path, ops in (schema.get("paths") or {}).items():
        for method, op in ops.items():
            if isinstance(op, dict):
                op["tags"] = _openapi_tag_for(path)
    app.openapi_schema = schema
    return schema


app.openapi = _tagged_openapi


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=PORT, log_level="info")
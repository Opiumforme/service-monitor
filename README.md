# Service Monitor

**Self-hosted uptime monitor с полноценной status-страницей** — HTTP(S)/DNS/heartbeat-проверки,
алерты в Telegram/email/webhook, графики отклика, журнал инцидентов, публичная страница состояния,
бэкапы и 2FA. FastAPI + SQLite, один контейнер, без внешних очередей и БД-серверов.

![version](https://img.shields.io/badge/version-5.2.1-blue)
![python](https://img.shields.io/badge/python-3.11-blue)
![fastapi](https://img.shields.io/badge/FastAPI-%E2%89%A50.110-009688)
![sqlite](https://img.shields.io/badge/storage-SQLite-lightgrey)
![deps](https://img.shields.io/badge/dependencies-8%20packages-orange)
![pwa](https://img.shields.io/badge/PWA-offline--shell-6a4c93)

## Быстрый старт

```bash
git clone https://github.com/Opiumforme/service-monitor.git
cd service-monitor
docker compose up -d --build
```

Откройте **http://localhost:8094**, войдите `admin` / `admin` и **сразу смените пароль**
(Настройки → Смена пароля), включите 2FA (Настройки → 2FA).

Данные лежат в именованном volume docker-compose — переживают пересборку и перезапуск контейнера.

## Настройки

Все настройки — в env-переменных (docker-compose.yml или `.env`) и в UI:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `PORT` | `8094` | порт HTTP |
| `AUTH_USER` | `admin` | логин администратора |
| `AUTH_PASS` | `admin` | пароль администратора — **обязательно сменить** |
| `PUB_RATE_PER_MIN` | `300` | rate-limit публичных эндпоинтов, запросов/мин с IP |

Часовой пояс, интервалы проверок, порог slow, ретенция данных, интервал бэкапов, Telegram/SMTP/webhook —
настраиваются в UI (Настройки), в env не дублируются.

## Возможности

**Проверки**
- HTTP(S): метод, заголовки, ожидаемый код/keyword, Basic-auth, per-monitor прокси (в т.ч. SOCKS5)
- DNS: MX/CNAME/TXT/NS с expectations
- Heartbeat (dead man's switch): внешний cron пингует URL, grace-допуск на джиттер
- Расписания: интервал, таймауты, порог slow, порог падений до алерта, окна обслуживания
- Пауза/возобновление, массовые операции, клон монитора, сортировка списка

**Аналитика и дашборд**
- Uptime 24ч/7д/30д, p50/p95 отклика, health-score 0–100, SLO
- График отклика с маркерами инцидентов, 90-дневные heatmap, спарклайны
- Инциденты: эпизоды down с длительностью, лента, экспорт
- Граф зависимостей сервисов: детекция циклов, подавление алертов при дауне родителя
- Журнал проверок и событий с серверными фильтрами, audit-лог чувствительных операций

**Оповещения**
- Telegram: inline-кнопки (пауза/возобновление), cooldown, тихие часы, эскалации, сводки-дайджесты
- Email (SMTP, HTML+текст), вебхуки (3 попытки, dead-letter, HMAC-подпись)
- Антишторм: группировка флап-переходов, дедупликация

**Публичная страница**
- `/status`: статусы, история 30 дней, настраиваемый заголовок, скрытие мониторов
- RSS: общий фид и per-monitor
- Бейджи: `![status](http://YOUR-HOST:8094/badge.svg)` — агрегат,
  `?score=1` (health-score), `?uptime=1` (uptime 30д), `?label=&value=` (свой текст),
  `/badge/{id}.svg` — конкретный монитор
- Rate-limit публичных эндпоинтов

**Экспорт/импорт**
- Мониторы: JSON round-trip всех полей
- Чеки/события/инциденты: CSV с фильтрами (статус, даты, монитор)

**Безопасность**
- Сессии, 2FA (TOTP + recovery-коды), блокировка brute-force по IP
- API-токены: scope (read/write), срок действия, отзыв, журнал использования
- Маскировка учётных данных в URL, журналах и UI; секреты не покидают сервер
- Prometheus-метрики `/metrics` (под авторизацией)

**Эксплуатация**
- Бэкапы БД: автоматические по расписанию (ротация 7 файлов) + ручные, скачивание и восстановление из UI
- `/health` и `/health/deep` (integrity БД, свежесть данных, диск, скорость планировщика)
- PWA: манифест, service worker, офлайн-заглушка (работает в secure context)
- Тёмная тема, быстрая панель Ctrl/Cmd+K, deep-link'и, горячие клавиши

## API (кратко)

| Группа | Маршруты | Доступ |
|---|---|---|
| Публичное состояние | `/status`, `/api/status`, `/api/status-history`, `/status/rss*.xml`, `/badge*.svg`, `/api/version`, `/health`, `/health/deep` | без авторизации (rate-limit) |
| Мониторы | `/api/monitors` (CRUD, bulk, export/import, test, duplicate, stats) | сессия или Bearer-токен; запись — write-scope |
| Heartbeat | `/api/heartbeat/{key}` | ключ монитора |
| Аналитика | `/api/history`, `/api/timeseries`, `/api/availability/{id}`, `/api/uptime`, `/api/events`, `/api/audit`, `/api/incidents`, `/api/heatmap(s)`, `/api/summary`, `/api/sparklines`, `/api/export` | сессия или Bearer |
| Настройки | `/api/prefs`, `/api/telegram-config`, `/api/smtp-config`, `/api/webhook/test`, `/api/change-password` | сессия |
| Безопасность | `/api/tokens`, `/api/2fa/*`, `/api/token`, `/api/token/rotate` | сессия |
| Бэкапы | `/api/backup(s)`, `/api/restore`, `/api/backups/{name}/download` | сессия (cookie-only) |
| Realtime | `/api/stream` (SSE), `/tg/callback` (Telegram) | SSE: сессия/токен; callback: secret + HMAC |

```bash
# пример: мониторы по API-токену
curl -H "Authorization: Bearer sm_..." https://YOUR-HOST:8094/api/monitors
```

## Подпись вебхуков (HMAC-SHA256)

Если задан `webhookSecret` (Настройки → Telegram-канал → Webhook secret), каждый POST
на `webhookUrl` несёт заголовки `X-Service-Monitor-Timestamp: <unix-секунды>` и
`X-Service-Monitor-Signature: sha256=<hex>`. Подпись считается по тем байтам тела,
которые реально ушли (UTF-8, без перестановки объекта; сериализация
`json.dumps(ensure_ascii=False, separators=(",", ":"))`). Пример проверки на приёмной стороне:

```python
import hmac, hashlib

def verify_webhook(secret: str, ts: str, raw_body: bytes, signature: str) -> bool:
    expected = "sha256=" + hmac.new(secret.encode("utf-8"),
                                    f"{ts}.".encode("utf-8") + raw_body,
                                    hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature or "")
```

Без `webhookSecret` заголовки не добавляются. Секрет хранится как секрет: в API —
только флаг `webhookSecretSet` и маска, `PUT` с `__clear__` очищает.

## Обновление и откат

```bash
# обновление (данные в volume сохраняются)
git pull
docker compose build && docker compose up -d

# откат на предыдущий тег
git checkout v5.2.1
docker compose build && docker compose up -d
```

Перед обновлением — бэкап: UI → Настройки → Бэкапы (скачивание файла) или
`docker compose exec service-monitor python -c "import db; print(db.create_backup())"`.
Восстановление — из UI или из файла бэкапа.

## Известные ограничения

- **PWA/service worker** регистрируется только в secure context (https или localhost);
  при доступе по http через LAN-IP браузеры отключают SW — регистрация молча пропускается.
- **Пароль по умолчанию** `admin/admin`, если `AUTH_PASS` не задан. Для прода задавайте
  через env/`.env` (вне репозитория) и смените через UI.
- **Свежесть метрик** на дашборде: агрегаты per-monitor кэшируются (watermark по последнему
  чеку + TTL 20 с) — значения всегда свежи относительно чеков, TTL лишь потолок для
  не-чековых сценариев.

## Стек и структура

FastAPI + Uvicorn, SQLite (WAL), Jinja2-шаблоны, vanilla-JS фронтенд (IIFE, без сборщика),
Chart.js 4.4.1 (self-hosted), bcrypt, httpx/requests (+PySocks для SOCKS5), dnspython,
itsdangerous. 8 зависимостей, весь runtime — один образ `python:3.11-slim`.

```
main.py            FastAPI-приложение: маршруты, планировщик проверок, алерты, бэкапы
db.py              слой SQLite: схема, миграции, запросы, бэкапы, health-score
templates/         Jinja2-шаблоны (shell + страницы)
static/            app.js, app.css, sw.js, Chart.js, qrcode.js, PWA-иконки
Dockerfile         python:3.11-slim, non-root, HEALTHCHECK
docker-compose.yml один сервис, именованный volume данных
```

## Лицензия

MIT — см. [LICENSE](LICENSE).

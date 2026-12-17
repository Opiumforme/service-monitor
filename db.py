"""SQLite storage layer for service-monitor (rewrite).

Replaces the old JSON-file storage. Provides atomic access, WAL mode and a
one-time legacy JSON import so existing monitors/history survive the upgrade.
"""
import sqlite3
import json
import logging
import os
import hashlib
import secrets
import shutil
import time
import uuid
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
DB_FILE = os.path.join(DATA_DIR, "monitor.db")
LEGACY_MONITORS = os.path.join(DATA_DIR, "monitors.json")
LEGACY_HISTORY = os.path.join(DATA_DIR, "history.json")
LEGACY_PASSWD = os.path.join(DATA_DIR, "passwd.json")
log = logging.getLogger("service-monitor")
os.makedirs(DATA_DIR, exist_ok=True)

_write_lock = threading.Lock()


def _casefold_udf(s):
    """None-safe обёртка str.casefold для SQL-UDF. Голый str.casefold
    падает на NULL (events.detail nullable)."""
    return s.casefold() if s is not None else None


@contextmanager
def conn():
    c = sqlite3.connect(DB_FILE, timeout=30)
    c.row_factory = sqlite3.Row
    # Unicode casefold для регистронезависимого q (дефолтный LIKE
    # SQLite — ASCII-only); регистрация в единой точке соединений
    c.create_function("casefold", 1, _casefold_udf)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA busy_timeout=30000")
    try:
        yield c
        c.commit()
    finally:
        c.close()


def _now_ms():
    return int(time.time() * 1000)


def max_check_interval():
    """Максимальный интервал проверок среди мониторов (сек), None если мониторов нет.
    Порог stale-детекции /health/deep привязывается к нему —
    max(120, 2 × max(interval))."""
    with conn() as c:
        row = c.execute("SELECT MAX(interval) AS mi FROM monitors").fetchone()
    return row["mi"] if row and row["mi"] is not None else None


_MONITOR_ADDS = [
    ("slow_ms", "INTEGER NOT NULL DEFAULT 0"),
    ("fail_threshold", "INTEGER NOT NULL DEFAULT 1"),
    ("expect_status", "INTEGER NOT NULL DEFAULT 0"),
    ("expect_keyword", "TEXT NOT NULL DEFAULT ''"),
    ("headers", "TEXT NOT NULL DEFAULT ''"),
    ("method", "TEXT NOT NULL DEFAULT 'GET'"),
    ("paused", "INTEGER NOT NULL DEFAULT 0"),
    ("cert_days_left", "INTEGER"),
    ("cert_checked_at", "INTEGER"),
    ("tg_chat_id", "TEXT NOT NULL DEFAULT ''"),
    ("tg_thread_id", "TEXT NOT NULL DEFAULT ''"),
    ("check_type", "TEXT NOT NULL DEFAULT 'http'"),
    ("hb_grace", "INTEGER NOT NULL DEFAULT 0"),  # grace heartbeat, сек
    ("maintenance_until", "TEXT NOT NULL DEFAULT ''"),
    ("expect_type", "TEXT NOT NULL DEFAULT 'keyword'"),
    ("slo_target", "REAL NOT NULL DEFAULT 99.0"),
    ("tags", "TEXT NOT NULL DEFAULT ''"),
    ("last_alert_at", "INTEGER"),
    ("alert_level", "INTEGER NOT NULL DEFAULT 0"),
    ("dns_record_type", "TEXT NOT NULL DEFAULT 'A'"),
    ("dns_expect", "TEXT NOT NULL DEFAULT ''"),
    ("http_user", "TEXT NOT NULL DEFAULT ''"),
    ("http_pass", "TEXT NOT NULL DEFAULT ''"),
    ("expect_codes", "TEXT NOT NULL DEFAULT ''"),
    ("notes", "TEXT NOT NULL DEFAULT ''"),
    ("maint_rule", "TEXT NOT NULL DEFAULT ''"),
    ("heartbeat_key", "TEXT NOT NULL DEFAULT ''"),
    ("last_heartbeat", "INTEGER"),
    ("esc_base_min", "INTEGER NOT NULL DEFAULT 0"),
    ("esc_cap_min", "INTEGER NOT NULL DEFAULT 0"),
    ("webhook_last_status", "TEXT NOT NULL DEFAULT ''"),
    ("webhook_last_at", "INTEGER"),
    ("depends_on", "TEXT NOT NULL DEFAULT ''"),
    ("tg_proxy", "TEXT NOT NULL DEFAULT ''"),
    # видимость на публичной странице /status (1=виден, 0=скрыт)
    ("public_show", "INTEGER NOT NULL DEFAULT 1"),
]


def _ensure_columns(c):
    """Idempotent ADD COLUMN migrations for existing databases."""
    cols = {r[1] for r in c.execute("PRAGMA table_info(monitors)")}
    for name, ddl in _MONITOR_ADDS:
        if name not in cols:
            c.execute(f"ALTER TABLE monitors ADD COLUMN {name} {ddl}")


def init_db():
    # Auto-backup before a pending schema migration (keeps the pre-migration
    # version recoverable; only created when columns are actually missing).
    if os.path.exists(DB_FILE):
        try:
            with conn() as c:
                cols = {r[1] for r in c.execute("PRAGMA table_info(monitors)")}
            base = {"id", "name", "url", "interval", "timeout", "telegram_enabled",
                    "last_status", "last_check", "response_time", "created_at"}
            expected = base | {n for n, _ in _MONITOR_ADDS}
            if expected - cols:
                ts = datetime.now().strftime("%Y%m%d-%H%M%S")
                bak = os.path.join(DATA_DIR, f"monitor.pre-mig-{ts}.db")
                shutil.copy2(DB_FILE, bak)
                log.info("Pre-migration backup created: %s", bak)
        except OSError as e:
            log.warning("Pre-migration backup failed: %s", e)
    with conn() as c:
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS monitors(
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                url TEXT NOT NULL,
                interval INTEGER NOT NULL DEFAULT 60,
                timeout INTEGER NOT NULL DEFAULT 10000,
                telegram_enabled INTEGER NOT NULL DEFAULT 1,
                last_status TEXT,
                last_check INTEGER,
                response_time INTEGER,
                created_at TEXT,
                slow_ms INTEGER NOT NULL DEFAULT 0,
                fail_threshold INTEGER NOT NULL DEFAULT 1,
                expect_status INTEGER NOT NULL DEFAULT 0,
                expect_keyword TEXT NOT NULL DEFAULT '',
                headers TEXT NOT NULL DEFAULT '',
                method TEXT NOT NULL DEFAULT 'GET',
                paused INTEGER NOT NULL DEFAULT 0,
                cert_days_left INTEGER,
                cert_checked_at INTEGER,
                tg_chat_id TEXT NOT NULL DEFAULT '',
                tg_thread_id TEXT NOT NULL DEFAULT '',
                check_type TEXT NOT NULL DEFAULT 'http',
                maintenance_until TEXT NOT NULL DEFAULT '',
                expect_type TEXT NOT NULL DEFAULT 'keyword',
                slo_target REAL NOT NULL DEFAULT 99.0,
                tags TEXT NOT NULL DEFAULT '',
                last_alert_at INTEGER,
                alert_level INTEGER NOT NULL DEFAULT 0,
                dns_record_type TEXT NOT NULL DEFAULT 'A',
                dns_expect TEXT NOT NULL DEFAULT '',
                http_user TEXT NOT NULL DEFAULT '',
                http_pass TEXT NOT NULL DEFAULT '',
                expect_codes TEXT NOT NULL DEFAULT '',
                notes TEXT NOT NULL DEFAULT '',
                maint_rule TEXT NOT NULL DEFAULT '',
                heartbeat_key TEXT NOT NULL DEFAULT '',
                last_heartbeat INTEGER,
                esc_base_min INTEGER NOT NULL DEFAULT 0,
                esc_cap_min INTEGER NOT NULL DEFAULT 0,
                webhook_last_status TEXT NOT NULL DEFAULT '',
                webhook_last_at INTEGER,
                depends_on TEXT NOT NULL DEFAULT '',
                tg_proxy TEXT NOT NULL DEFAULT '',
                public_show INTEGER NOT NULL DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS checks(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                monitor_id TEXT NOT NULL,
                status TEXT NOT NULL,
                response_time INTEGER,
                error TEXT,
                ts INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_checks_mon_ts ON checks(monitor_id, ts);
            CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
            CREATE TABLE IF NOT EXISTS users(username TEXT PRIMARY KEY, password_hash TEXT);
            CREATE TABLE IF NOT EXISTS events(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                monitor_id TEXT,
                type TEXT NOT NULL,
                detail TEXT,
                ts INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
            CREATE TABLE IF NOT EXISTS api_tokens(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL DEFAULT '',
                token_hash TEXT NOT NULL UNIQUE,
                scope TEXT NOT NULL DEFAULT 'read',
                expires_at INTEGER,
                revoked INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                last_used_at INTEGER,
                use_count INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS pending_alerts(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                monitor_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                reason TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL
            );
            """
        )
        _ensure_columns(c)


# ─── Legacy JSON import ────────────────────────────────────────────────
def import_legacy_json():
    """One-time import from the old JSON storage. Non-destructive: the source
    files are renamed to *.imported.bak after a successful import."""
    with conn() as c:
        n_mon = c.execute("SELECT COUNT(*) FROM monitors").fetchone()[0]
        if n_mon > 0 or not os.path.exists(LEGACY_MONITORS):
            return False
        try:
            with open(LEGACY_MONITORS, encoding="utf-8") as f:
                legacy = json.load(f)
        except (OSError, json.JSONDecodeError) as e:
            log.warning("Legacy monitors.json skipped (unreadable or corrupt): %s", e)
            return False
        monitors = legacy.get("monitors", []) if isinstance(legacy, dict) else []
        now_iso = datetime.now(timezone.utc).isoformat()
        for m in monitors:
            c.execute(
                "INSERT OR REPLACE INTO monitors(id,name,url,interval,timeout,"
                "telegram_enabled,last_status,last_check,response_time,created_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    m.get("id") or uuid.uuid4().hex[:12],
                    m.get("name", ""),
                    m.get("url", ""),
                    int(m.get("interval") or 60),
                    int(m.get("timeout") or 10000),
                    1 if m.get("telegramEnabled", True) else 0,
                    m.get("lastStatus"),
                    None,
                    m.get("responseTime"),
                    m.get("createdAt") or now_iso,
                ),
            )
        # telegram settings
        if isinstance(legacy, dict):
            for k in ("telegramBotToken", "telegramChatId", "proxyUrl"):
                if legacy.get(k):
                    c.execute(
                        "INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)",
                        (k, str(legacy[k])),
                    )
        # history
        if os.path.exists(LEGACY_HISTORY):
            try:
                with open(LEGACY_HISTORY, encoding="utf-8") as f:
                    hist = json.load(f)
                for h in hist if isinstance(hist, list) else []:
                    c.execute(
                        "INSERT INTO checks(monitor_id,status,response_time,error,ts) "
                        "VALUES(?,?,?,?,?)",
                        (
                            h.get("monitorId"),
                            h.get("status"),
                            h.get("responseTime"),
                            h.get("error"),
                            int(h.get("timestamp") or _now_ms()),
                        ),
                    )
            except (OSError, json.JSONDecodeError) as e:
                log.warning("Legacy history.json skipped (unreadable or corrupt): %s", e)
    # rename sources so we never double-import
    for src in (LEGACY_MONITORS, LEGACY_HISTORY):
        if os.path.exists(src):
            try:
                os.replace(src, src + ".imported.bak")
            except OSError:
                pass
    return True


def import_legacy_password():
    """Migrate the old passwd.json ({"hash": <bcrypt>}) into the users table.

    Runs independently of the monitors/history import so a hash is never lost
    even when monitors were already migrated earlier. Non-destructive: on
    success the source is renamed to passwd.json.imported.bak.
    """
    with conn() as c:
        if c.execute("SELECT COUNT(*) FROM users").fetchone()[0] > 0:
            return False
        if not os.path.exists(LEGACY_PASSWD):
            return False
        try:
            with open(LEGACY_PASSWD, encoding="utf-8") as f:
                data = json.load(f)
        except (OSError, json.JSONDecodeError) as e:
            log.warning("Legacy passwd.json skipped (unreadable or corrupt): %s", e)
            return False
        h = (data or {}).get("hash", "")
        if not (isinstance(h, str) and h.startswith("$2") and len(h) >= 59):
            log.warning("Legacy passwd.json contains no valid bcrypt hash; left as-is")
            return False
        c.execute(
            "INSERT OR IGNORE INTO users(username,password_hash) VALUES(?,?)",
            ("admin", h),
        )
    try:
        os.replace(LEGACY_PASSWD, LEGACY_PASSWD + ".imported.bak")
    except OSError:
        pass
    log.info("Legacy password hash imported into users table (passwd.json -> .imported.bak)")
    return True


# ─── Monitors ──────────────────────────────────────────────────────────
def _row_to_monitor(r):
    return {
        "id": r["id"],
        "name": r["name"],
        "url": r["url"],
        "interval": r["interval"],
        "timeout": r["timeout"],
        "telegramEnabled": bool(r["telegram_enabled"]),
        "lastStatus": r["last_status"],
        "lastCheck": (
            datetime.fromtimestamp(r["last_check"] / 1000, timezone.utc).isoformat()
            if r["last_check"] else None
        ),
        "responseTime": r["response_time"],
        "createdAt": r["created_at"],
        "slowMs": r["slow_ms"] if "slow_ms" in r.keys() else 0,
        "failThreshold": r["fail_threshold"] if "fail_threshold" in r.keys() else 1,
        "expectStatus": r["expect_status"] if "expect_status" in r.keys() else 0,
        "expectKeyword": r["expect_keyword"] if "expect_keyword" in r.keys() else "",
        "headers": r["headers"] if "headers" in r.keys() else "",
        "method": (r["method"] if "method" in r.keys() else "") or "GET",
        "paused": bool(r["paused"]) if "paused" in r.keys() else False,
        "certDaysLeft": r["cert_days_left"] if "cert_days_left" in r.keys() else None,
        "certCheckedAt": r["cert_checked_at"] if "cert_checked_at" in r.keys() else None,
        "tgChatId": r["tg_chat_id"] if "tg_chat_id" in r.keys() else "",
        "tgThreadId": r["tg_thread_id"] if "tg_thread_id" in r.keys() else "",
        "checkType": (r["check_type"] if "check_type" in r.keys() else "") or "http",
        "maintenanceUntil": r["maintenance_until"] if "maintenance_until" in r.keys() else "",
        "expectType": (r["expect_type"] if "expect_type" in r.keys() else "") or "keyword",
        "sloTarget": r["slo_target"] if "slo_target" in r.keys() else 99.0,
        "tags": r["tags"] if "tags" in r.keys() else "",
        "lastAlertAt": r["last_alert_at"] if "last_alert_at" in r.keys() else None,
        "alertLevel": r["alert_level"] if "alert_level" in r.keys() else 0,
        "dnsRecordType": (r["dns_record_type"] if "dns_record_type" in r.keys() else "") or "A",
        "dnsExpect": r["dns_expect"] if "dns_expect" in r.keys() else "",
        "httpUser": r["http_user"] if "http_user" in r.keys() else "",
        "httpPass": r["http_pass"] if "http_pass" in r.keys() else "",
        "expectCodes": r["expect_codes"] if "expect_codes" in r.keys() else "",
        "notes": r["notes"] if "notes" in r.keys() else "",
        "maintRule": r["maint_rule"] if "maint_rule" in r.keys() else "",
        "heartbeatKey": r["heartbeat_key"] if "heartbeat_key" in r.keys() else "",
        "lastHeartbeat": r["last_heartbeat"] if "last_heartbeat" in r.keys() else None,
        "escBaseMin": r["esc_base_min"] if "esc_base_min" in r.keys() else 0,
        "escCapMin": r["esc_cap_min"] if "esc_cap_min" in r.keys() else 0,
        "webhookLastStatus": r["webhook_last_status"] if "webhook_last_status" in r.keys() else "",
        "webhookLastAt": r["webhook_last_at"] if "webhook_last_at" in r.keys() else None,
        "dependsOn": r["depends_on"] if "depends_on" in r.keys() else "",
        "tgProxy": r["tg_proxy"] if "tg_proxy" in r.keys() else "",
        # видимость на публичной странице (NULL/отсутствие -> True: совместимость)
        "publicShow": (bool(r["public_show"]) if "public_show" in r.keys() and r["public_show"] is not None else True),
        # grace-период heartbeat (сек; 0 = без grace)
        "hbGrace": (int(r["hb_grace"]) if "hb_grace" in r.keys() and r["hb_grace"] is not None else 0),
    }


def list_monitors():
    with conn() as c:
        rows = c.execute("SELECT * FROM monitors ORDER BY created_at").fetchall()
    return [_row_to_monitor(r) for r in rows]


def get_monitor(mid):
    with conn() as c:
        r = c.execute("SELECT * FROM monitors WHERE id=?", (mid,)).fetchone()
    return _row_to_monitor(r) if r else None


def add_monitor(name, url, interval=60, timeout=10000, telegram_enabled=True,
                slow_ms=0, fail_threshold=1, expect_status=0, expect_keyword="",
                headers="", method="GET", tg_chat_id="", tg_thread_id="", paused=False,
                check_type="http", maintenance_until="", expect_type="keyword",
                slo_target=99.0, tags="", dns_record_type="A", dns_expect="",
                http_user="", http_pass="", expect_codes="", notes="", maint_rule="",
                esc_base_min=0, esc_cap_min=0, depends_on="", tg_proxy="",
                public_show=1, hb_grace=0):
    mid = uuid.uuid4().hex[:12]
    now_iso = datetime.now(timezone.utc).isoformat()
    # heartbeat-мониторы получают секретный ключ для /api/heartbeat/{key}
    hb_key = secrets.token_hex(12) if (check_type or "").lower() == "heartbeat" else ""
    with conn() as c:
        # плейсхолдеры собираются из числа колонок — счёт больше не разъедется
        # (инцидент: 34 маркера на 33 колонки после добавления depends_on/tg_proxy)
        cols = ("id,name,url,interval,timeout,telegram_enabled,"
                "created_at,slow_ms,fail_threshold,expect_status,expect_keyword,headers,method,"
                "tg_chat_id,tg_thread_id,paused,check_type,maintenance_until,expect_type,"
                "slo_target,tags,dns_record_type,dns_expect,http_user,http_pass,"
                "expect_codes,notes,maint_rule,heartbeat_key,esc_base_min,esc_cap_min,"
                "depends_on,tg_proxy,public_show,hb_grace")
        c.execute(
            f"INSERT INTO monitors({cols}) VALUES({','.join(['?'] * len(cols.split(',')))})",
            (mid, name, url, int(interval), int(timeout),
             1 if telegram_enabled else 0, now_iso,
             int(slow_ms), int(fail_threshold), int(expect_status),
             expect_keyword or "", headers or "", (method or "GET").upper(),
             str(tg_chat_id or "").strip(), str(tg_thread_id or "").strip(),
             1 if paused else 0, (check_type or "http").lower(),
             str(maintenance_until or "").strip(), (expect_type or "keyword").lower(),
             float(slo_target) if slo_target else 99.0, str(tags or "").strip(),
             (dns_record_type or "A").upper(), str(dns_expect or "").strip(),
             str(http_user or "").strip(), str(http_pass or ""),
             str(expect_codes or "").strip(), str(notes or "").strip()[:2000],
             str(maint_rule or "").strip(), hb_key,
             int(esc_base_min or 0), int(esc_cap_min or 0),
             str(depends_on or "").strip(), str(tg_proxy or ""),
             1 if public_show else 0, int(hb_grace or 0)),
        )
    return mid


def update_monitor(mid, **fields):
    allowed = {"name": "name", "url": "url", "interval": "interval",
               "timeout": "timeout", "telegramEnabled": "telegram_enabled",
               "slowMs": "slow_ms", "failThreshold": "fail_threshold",
               "expectStatus": "expect_status", "expectKeyword": "expect_keyword",
               "headers": "headers", "method": "method", "paused": "paused",
               "tgChatId": "tg_chat_id", "tgThreadId": "tg_thread_id",
               "checkType": "check_type", "maintenanceUntil": "maintenance_until",
               "expectType": "expect_type", "sloTarget": "slo_target", "tags": "tags",
               "dnsRecordType": "dns_record_type", "dnsExpect": "dns_expect",
               "httpUser": "http_user", "httpPass": "http_pass",
               "expectCodes": "expect_codes", "notes": "notes",
               "maintRule": "maint_rule",
               "heartbeatKey": "heartbeat_key", "lastHeartbeat": "last_heartbeat",
               "escBaseMin": "esc_base_min", "escCapMin": "esc_cap_min",
               "webhookLastStatus": "webhook_last_status",
               "webhookLastAt": "webhook_last_at",
               "dependsOn": "depends_on", "tgProxy": "tg_proxy",
               "publicShow": "public_show", "hbGrace": "hb_grace"}
    int_cols = ("interval", "timeout", "slow_ms", "fail_threshold", "expect_status",
                "esc_base_min", "esc_cap_min", "last_heartbeat", "webhook_last_at",
                "hb_grace")
    float_cols = ("slo_target",)
    bool_cols = ("telegram_enabled", "paused", "public_show")
    sets, vals = [], []
    for k, col in allowed.items():
        if k in fields:
            v = fields[k]
            if col in int_cols:
                v = int(v)
            elif col in float_cols:
                v = float(v)
            elif col in bool_cols:
                v = 1 if v else 0
            sets.append(f"{col}=?")
            vals.append(v)
    if not sets:
        return False
    vals.append(mid)
    with _write_lock, conn() as c:
        cur = c.execute(f"UPDATE monitors SET {', '.join(sets)} WHERE id=?", vals)
        return cur.rowcount > 0


def delete_monitor(mid):
    with _write_lock, conn() as c:
        c.execute("DELETE FROM monitors WHERE id=?", (mid,))
        c.execute("DELETE FROM checks WHERE monitor_id=?", (mid,))
        c.execute("DELETE FROM events WHERE monitor_id=?", (mid,))


# ─── dependency graph helpers ────────────────────────────────────
def dependency_map():
    """{monitor_id: depends_on_id} for monitors with a dependency set."""
    with conn() as c:
        rows = c.execute(
            "SELECT id, depends_on FROM monitors WHERE depends_on != ''").fetchall()
    return {r["id"]: r["depends_on"] for r in rows}


def ancestors_of(mid, dep_map=None):
    """transitive dependency ids for a monitor (cycle-safe)."""
    dep_map = dep_map if dep_map is not None else dependency_map()
    out, seen = [], set()
    cur = dep_map.get(mid)
    while cur and cur not in seen:
        seen.add(cur)
        out.append(cur)
        cur = dep_map.get(cur)
    return out


# ─── scheduled backups with rotation + restore ────────────────────
BACKUP_KEEP = 7


def create_backup(tag="manual"):
    """consistent snapshot via sqlite backup API + rotation.
    Returns (filename, size_bytes) or raises OSError."""
    backup_dir = os.path.join(DATA_DIR, "backups")
    os.makedirs(backup_dir, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d-%H%M%S")
    safe_tag = "".join(ch for ch in str(tag) if ch.isalnum() or ch in "-_")[:20] or "manual"
    fname = f"monitor-{ts}-{safe_tag}.db"
    dst_path = os.path.join(backup_dir, fname)
    src = sqlite3.connect(DB_FILE, timeout=30)
    try:
        dst = sqlite3.connect(dst_path)
        try:
            src.backup(dst)
        finally:
            dst.close()
    finally:
        src.close()
    # rotation: keep only the newest BACKUP_KEEP files
    files = sorted(f for f in os.listdir(backup_dir) if f.endswith(".db"))
    for old in files[:-BACKUP_KEEP]:
        try:
            os.remove(os.path.join(backup_dir, old))
        except OSError:
            pass
    return fname, os.path.getsize(dst_path)


def _backup_integrity(path: str, timeout_s: float) -> str:
    """PRAGMA quick_check в daemon-потоке с потолком по времени.
    ok / corrupt / unknown — unknown при превышении timeout_s (#16c: битый
    или большой файл не должен замораживать список бэкапов; daemon-поток
    не блокирует остановку процесса)."""
    import queue as _queue
    q: "_queue.Queue" = _queue.Queue(maxsize=1)

    def _run():
        try:
            con = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=1)
            try:
                row = con.execute("PRAGMA quick_check").fetchone()
                q.put("ok" if row and row[0] == "ok" else "corrupt")
            finally:
                con.close()
        except Exception:
            try:
                q.put("corrupt")
            except Exception:
                pass

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    try:
        return q.get(timeout=timeout_s)
    except _queue.Empty:
        return "unknown"


def list_backups(with_integrity: bool = True):
    """список {name, size, created} от новых к старым.
    при with_integrity=True — поле integrity ∈ {ok, corrupt, unknown}
    (PRAGMA quick_check; общий потолок 5 c на весь список — #16c).
    /health/deep вызывает с with_integrity=False — там поле не нужно."""
    backup_dir = os.path.join(DATA_DIR, "backups")
    if not os.path.isdir(backup_dir):
        return []
    out = []
    paths = []
    for f in os.listdir(backup_dir):
        if not f.endswith(".db"):
            continue
        p = os.path.join(backup_dir, f)
        try:
            st = os.stat(p)
        except OSError:
            continue
        row = {"name": f, "size": st.st_size,
               "created": datetime.fromtimestamp(st.st_mtime).isoformat()}
        out.append(row)
        if with_integrity:
            paths.append((row, p))
    out.sort(key=lambda d: d["name"], reverse=True)
    if with_integrity:
        deadline = time.monotonic() + 5.0  # #16c: весь список <= 5 c
        for row, p in paths:
            left = deadline - time.monotonic()
            row["integrity"] = _backup_integrity(p, max(0.2, left)) if left > 0 else "unknown"
    return out


def restore_backup(name):
    """restore a backup file over the live DB (backup API, WAL-safe).
    The name must be a plain *.db file inside the backups dir."""
    if not name or "/" in name or "\\" in name or ".." in name or not name.endswith(".db"):
        raise ValueError("invalid backup name")
    backup_dir = os.path.join(DATA_DIR, "backups")
    src_path = os.path.join(backup_dir, name)
    if not os.path.isfile(src_path):
        raise FileNotFoundError(name)
    # sanity: the backup must be a readable sqlite db with our tables
    probe = sqlite3.connect(f"file:{src_path}?mode=ro", uri=True, timeout=30)
    try:
        tables = {r[0] for r in probe.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        if "monitors" not in tables:
            raise ValueError("backup is not a service-monitor database")
    except Exception:
        probe.close()
        raise
    src = probe  # остаётся открытым: read-only backup API читает из него
    try:
        dst = sqlite3.connect(DB_FILE, timeout=30)
        try:
            src.backup(dst)
        finally:
            dst.close()
    finally:
        src.close()
    log.info("Backup restored from %s", name)


_UNSET = object()  # sentinel: "не передавали" ≠ явный None (неподтверждённый статус)


def record_check_result(mid, status, response_time, error, ts=None, confirmed_status=_UNSET):
    """Persist a check result. The checks row keeps the RAW status; the monitor's
    cached last_status gets the CONFIRMED status (flap-threshold aware).
    confirmed_status=None is meaningful: 'unconfirmed yet' -> last_status=NULL."""
    ts = ts or _now_ms()
    eff = status if confirmed_status is _UNSET else confirmed_status
    with _write_lock, conn() as c:
        c.execute(
            "INSERT INTO checks(monitor_id,status,response_time,error,ts) "
            "VALUES(?,?,?,?,?)",
            (mid, status, response_time, error, ts),
        )
        c.execute(
            "UPDATE monitors SET last_status=?, last_check=?, response_time=? WHERE id=?",
            (eff, ts, response_time, mid),
        )


# ─── Events (incident log) ──────────────────────────────────────────────
def record_event(monitor_id, type_, detail=""):
    with _write_lock, conn() as c:
        c.execute("INSERT INTO events(monitor_id,type,detail,ts) VALUES(?,?,?,?)",
                  (monitor_id, type_, detail or "", _now_ms()))


def recent_events(limit=30):
    with conn() as c:
        rows = c.execute(
            "SELECT ev.monitor_id, ev.type, ev.detail, ev.ts, m.name AS monitor_name "
            "FROM events ev LEFT JOIN monitors m ON m.id=ev.monitor_id "
            "ORDER BY ev.ts DESC LIMIT ?", (limit,)
        ).fetchall()
    return [
        {"monitorId": r["monitor_id"], "monitorName": r["monitor_name"],
         "type": r["type"], "detail": r["detail"], "ts": r["ts"]}
        for r in rows
    ]


def events_export(monitor_id=None, days=30):
    """Журнал событий за период для CSV-экспорта; без изменений схемы."""
    since_ms = _now_ms() - days * 86400 * 1000
    with conn() as c:
        q = ("SELECT ev.monitor_id, ev.type, ev.detail, ev.ts, m.name AS monitor_name "
             "FROM events ev LEFT JOIN monitors m ON m.id=ev.monitor_id WHERE ev.ts>=?")
        args = [since_ms]
        if monitor_id:
            q += " AND ev.monitor_id=?"
            args.append(monitor_id)
        q += " ORDER BY ev.ts DESC LIMIT 5000"
        rows = c.execute(q, args).fetchall()
    return [
        {"monitorId": r["monitor_id"], "monitorName": r["monitor_name"],
         "type": r["type"], "detail": r["detail"], "ts": r["ts"]}
        for r in rows
    ]


def events_filtered(q=None, ts_from=None, ts_to=None, limit=200, types=None):
    """Журнал с фильтрами: q — регистронезависимая подстрока
    (Unicode casefold через SQL-UDF — работает и для кириллицы;
    экранирование %/_/\\ на Python-стороне, casefold на ASCII не влияет)
    по detail И имени монитора; ts_from/ts_to — epoch ms,
    границы ВКЛЮЧИТЕЛЬНО; экранирование %/_ и параметризованный запрос (SQLi-безопасно).
    Пустой/None q = без фильтра. types — список типов событий (аудит:
    crud/config). Форма ответа совпадает с recent_events."""
    with conn() as c:
        sql = ("SELECT ev.monitor_id, ev.type, ev.detail, ev.ts, m.name AS monitor_name "
               "FROM events ev LEFT JOIN monitors m ON m.id=ev.monitor_id WHERE 1=1")
        args: list = []
        if ts_from is not None:
            sql += " AND ev.ts>=?"; args.append(int(ts_from))
        if ts_to is not None:
            sql += " AND ev.ts<=?"; args.append(int(ts_to))
        if types:
            sql += " AND ev.type IN (%s)" % ",".join("?" * len(types))
            args += [str(t) for t in types]
        if q:
            like = "%" + str(q).replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
            sql += (" AND (casefold(ev.detail) LIKE casefold(?) ESCAPE '\\' "
                    "OR casefold(m.name) LIKE casefold(?) ESCAPE '\\')")
            args += [like, like]
        sql += " ORDER BY ev.ts DESC LIMIT ?"; args.append(int(limit))
        rows = c.execute(sql, args).fetchall()
    return [
        {"monitorId": r["monitor_id"], "monitorName": r["monitor_name"],
         "type": r["type"], "detail": r["detail"], "ts": r["ts"]}
        for r in rows
    ]


def checks_export_iter(monitor_id=None, days=30, batch=500):
    """Потоковая выборка checks для CSV-экспорта: читает пачками
    курсором, таблицу целиком в память не держит. Окно days, границы по ts."""
    since_ms = _now_ms() - days * 86400 * 1000
    with conn() as c:
        sql = ("SELECT ck.ts, ck.status, ck.response_time, ck.error, m.name AS monitor_name "
               "FROM checks ck LEFT JOIN monitors m ON m.id=ck.monitor_id WHERE ck.ts>=?")
        args = [since_ms]
        if monitor_id:
            sql += " AND ck.monitor_id=?"; args.append(monitor_id)
        sql += " ORDER BY ck.ts DESC"
        cur = c.execute(sql, args)
        while True:
            rows = cur.fetchmany(batch)
            if not rows:
                return
            yield [
                {"ts": r["ts"], "status": r["status"],
                 "responseTime": r["response_time"], "error": r["error"],
                 "monitorName": r["monitor_name"]}
                for r in rows
            ]


def set_monitor_cert(mid, days_left, checked_at):
    with _write_lock, conn() as c:
        c.execute("UPDATE monitors SET cert_days_left=?, cert_checked_at=? WHERE id=?",
                  (days_left, checked_at, mid))


def set_alert_state(mid, last_alert_at, level):
    """Persist escalation backoff state so it survives restarts."""
    with _write_lock, conn() as c:
        c.execute("UPDATE monitors SET last_alert_at=?, alert_level=? WHERE id=?",
                  (int(last_alert_at), int(level), mid))


def reset_alert_state(mid):
    with _write_lock, conn() as c:
        c.execute("UPDATE monitors SET last_alert_at=NULL, alert_level=0 WHERE id=?",
                  (mid,))


# ─── Checks / history ──────────────────────────────────────────────────
def recent_checks(mid=None, limit=50):
    with conn() as c:
        if mid:
            rows = c.execute(
                "SELECT ck.*, m.name AS monitor_name, m.url AS monitor_url "
                "FROM checks ck LEFT JOIN monitors m ON m.id=ck.monitor_id "
                "WHERE ck.monitor_id=? ORDER BY ck.ts DESC LIMIT ?", (mid, limit)
            ).fetchall()
        else:
            rows = c.execute(
                "SELECT ck.*, m.name AS monitor_name, m.url AS monitor_url "
                "FROM checks ck LEFT JOIN monitors m ON m.id=ck.monitor_id "
                "ORDER BY ck.ts DESC LIMIT ?", (limit,)
            ).fetchall()
    return [_check_row(r) for r in rows]


def _check_row(r):
    return {
        "monitorId": r["monitor_id"],
        "monitorName": r["monitor_name"],
        "url": r["monitor_url"],
        "status": r["status"],
        "responseTime": r["response_time"],
        "error": r["error"],
        "timestamp": r["ts"],
    }


def stats_buckets(mid, window="24h"):
    """побакетная метрика монитора для /api/monitors/{mid}/stats.
    window: 24h (почасовые бакеты) | 7d / 30d (посуточные, UTC).
    avg/p95 — по up+slow-чекам с response_time (p95 как в
    latency_percentiles: nearest-rank). uptime бакета = (up+slow)/total.
    incidents = число down-эпизодов (вход в серию down) за окно."""
    now_ms = _now_ms()
    day_ms = 86_400_000
    if window == "7d":
        span_ms, bucket_ms = 7 * day_ms, day_ms
    elif window == "30d":
        span_ms, bucket_ms = 30 * day_ms, day_ms
    else:
        window, span_ms, bucket_ms = "24h", 24 * 3600 * 1000, 3600 * 1000
    since = now_ms - span_ms
    with conn() as c:
        rows = c.execute(
            "SELECT status, response_time, ts FROM checks "
            "WHERE monitor_id=? AND ts>=? ORDER BY ts", (mid, since)).fetchall()
    agg = {}
    incidents = 0
    prev_down = False
    all_rts = []
    for r in rows:
        st = r["status"]
        if st == "down" and not prev_down:
            incidents += 1
        prev_down = (st == "down")
        b = r["ts"] - (r["ts"] % bucket_ms)
        d = agg.setdefault(b, {"up": 0, "slow": 0, "down": 0, "rts": []})
        if st in d:
            d[st] += 1
        if st in ("up", "slow") and r["response_time"] is not None:
            d["rts"].append(r["response_time"])
            all_rts.append(r["response_time"])
    out = []
    b = since - (since % bucket_ms)
    t_up = t_slow = t_down = 0
    while b <= now_ms:
        d = agg.get(b)
        if d:
            n = d["up"] + d["slow"] + d["down"]
            rts = sorted(d["rts"])
            p95 = rts[min(len(rts) - 1, int(0.95 * len(rts)))] if rts else None
            out.append({"ts": b, "up": d["up"], "slow": d["slow"], "down": d["down"],
                        "avg": round(sum(rts) / len(rts)) if rts else None,
                        "p95": p95,
                        "uptime": round((d["up"] + d["slow"]) / n * 100, 2) if n else None})
            t_up += d["up"]; t_slow += d["slow"]; t_down += d["down"]
        else:
            out.append({"ts": b, "up": 0, "slow": 0, "down": 0,
                        "avg": None, "p95": None, "uptime": None})
        b += bucket_ms
    t_n = t_up + t_slow + t_down
    return {"window": window, "bucketMs": bucket_ms, "since": since,
            "buckets": out, "incidents": incidents,
            "total": {"up": t_up, "slow": t_slow, "down": t_down,
                      "avg": round(sum(all_rts) / len(all_rts)) if all_rts else None,
                      "uptime": round((t_up + t_slow) / t_n * 100, 2) if t_n else None}}


def checks_query(mid=None, status=None, frm=None, to=None, limit=500):
    """фильтруемая выборка чеков для /api/export.
    frm/to — ISO-даты YYYY-MM-DD (UTC; to включительно, до конца дня).
    ValueError при некорректной дате — маршрут отдаёт 400."""
    q = ("SELECT ck.*, m.name AS monitor_name, m.url AS monitor_url FROM checks ck "
         "LEFT JOIN monitors m ON m.id=ck.monitor_id WHERE 1=1")
    args = []
    if mid:
        q += " AND ck.monitor_id=?"
        args.append(mid)
    if status in ("up", "slow", "down"):
        q += " AND ck.status=?"
        args.append(status)
    if frm:
        q += " AND ck.ts>=?"
        args.append(int(datetime.fromisoformat(frm).replace(tzinfo=timezone.utc).timestamp() * 1000))
    if to:
        q += " AND ck.ts<?"
        args.append(int((datetime.fromisoformat(to).replace(tzinfo=timezone.utc)
                         + timedelta(days=1)).timestamp() * 1000))
    q += " ORDER BY ck.ts DESC LIMIT ?"
    args.append(max(1, min(int(limit), 50000)))
    with conn() as c:
        rows = c.execute(q, args).fetchall()
    return [_check_row(r) for r in rows]


def checks_per_hour():
    """скорость планировщика — число чеков за последний час."""
    with conn() as c:
        return c.execute("SELECT COUNT(*) FROM checks WHERE ts>=?",
                         (_now_ms() - 3600 * 1000,)).fetchone()[0]


def monitor_events(mid, limit=20):
    """последние события монитора (per-monitor RSS)."""
    with conn() as c:
        rows = c.execute("SELECT type, detail, ts FROM events WHERE monitor_id=? "
                         "ORDER BY ts DESC LIMIT ?", (mid, max(1, min(int(limit), 100)))).fetchall()
    return [{"type": r["type"], "detail": r["detail"] or "", "ts": r["ts"]} for r in rows]


def timeseries(mid=None, since_ms=None):
    since_ms = since_ms or (_now_ms() - 24 * 3600 * 1000)
    with conn() as c:
        q = ("SELECT ck.monitor_id, m.name AS monitor_name, ck.status, "
             "ck.response_time, ck.ts FROM checks ck "
             "LEFT JOIN monitors m ON m.id=ck.monitor_id WHERE ck.ts>=? ")
        args = [since_ms]
        if mid:
            q += "AND ck.monitor_id=? "
            args.append(mid)
        q += "ORDER BY ck.ts ASC"
        rows = c.execute(q, args).fetchall()
    return [
        {
            "monitorId": r["monitor_id"],
            "monitorName": r["monitor_name"],
            "status": r["status"],
            "responseTime": r["response_time"],
            "ts": r["ts"],
        }
        for r in rows
    ]


def uptime(since_ms=None):
    since_ms = since_ms or (_now_ms() - 24 * 3600 * 1000)
    with conn() as c:
        rows = c.execute(
            "SELECT ck.monitor_id, m.name, COUNT(*) AS total, "
            "SUM(CASE WHEN ck.status='up' THEN 1 ELSE 0 END) AS up, "
            "SUM(CASE WHEN ck.status='slow' THEN 1 ELSE 0 END) AS slow "
            "FROM checks ck LEFT JOIN monitors m ON m.id=ck.monitor_id "
            "WHERE ck.ts>=? GROUP BY ck.monitor_id", (since_ms,)
        ).fetchall()
    out = {}
    for r in rows:
        # Правило: up+slow (slow = сервис доступен), округление
        # 0.1, ЕДИНАЯ серверная функция — карточка/модалка/SLO читают её же.
        # 0 проверок -> None (UI рисует «—»).
        pct = round(((r["up"] + (r["slow"] or 0)) / r["total"]) * 100, 1) if r["total"] else None
        out[r["monitor_id"]] = {
            "name": r["name"], "percentage": pct,
            "totalChecks": r["total"], "upChecks": r["up"],
            "slowChecks": r["slow"] or 0,
        }
    return out


def availability_strip(mid, since_ms=None):
    """Per-hour up/down buckets for the last 24h (StatusPage-style strip)."""
    since_ms = since_ms or (_now_ms() - 24 * 3600 * 1000)
    with conn() as c:
        rows = c.execute(
            "SELECT status, ts FROM checks WHERE monitor_id=? AND ts>=? ORDER BY ts",
            (mid, since_ms),
        ).fetchall()
    hour = 3600 * 1000
    start = (since_ms // hour) * hour
    buckets = {}
    for r in rows:
        b = (r["ts"] // hour) * hour
        d = buckets.setdefault(b, {"up": 0, "down": 0, "slow": 0})
        if r["status"] == "up":
            d["up"] += 1
        elif r["status"] == "slow":
            d["slow"] += 1
        else:
            d["down"] += 1
    strip = []
    t = start
    while t < _now_ms():
        d = buckets.get(t, {"up": 0, "down": 0, "slow": 0})
        total = d["up"] + d["down"] + d["slow"]
        if total == 0:
            state = "none"
        elif d["down"] == 0 and d["slow"] == 0:
            state = "up"
        elif d["up"] == 0 and d["down"] == 0:
            state = "slow"
        elif d["down"] == 0:
            state = "partial"
        elif d["up"] == 0 and d["slow"] == 0:
            state = "down"
        else:
            state = "partial"
        strip.append({"t": t, "state": state})
        t += hour
    return strip


def daily_status_map(mid, days=30):
    """публичные дневные состояния доступности (StatusPage-точки).
    День = UTC-сутки (ts // 86400000). Приоритет внутри дня: down > slow > up;
    день без чеков -> state=None (пропуск в ленте). Возвращает список
    {d: начало дня в мс (UTC), state} от старых к новым, длина = days.
    Только для публичного /api/status-history: ни URL, ни ошибок, ни времён чеков."""
    day = 86_400_000
    today_idx = _now_ms() // day
    start_idx = today_idx - (days - 1)
    since_ms = start_idx * day
    with conn() as c:
        rows = c.execute(
            "SELECT status, ts FROM checks WHERE monitor_id=? AND ts>=? ORDER BY ts",
            (mid, since_ms),
        ).fetchall()
    rank = {"up": 1, "slow": 2, "down": 3}
    agg = {}
    for r in rows:
        di = int(r["ts"] // day) - start_idx
        if di < 0 or di >= days:
            continue
        cur = agg.get(di)
        st = r["status"]
        if cur is None or rank.get(st, 0) > rank.get(cur, 0):
            agg[di] = st
    return [{"d": (start_idx + di) * day, "state": agg.get(di)} for di in range(days)]


def prune_history(retention_ms=24 * 3600 * 1000):
    cutoff = _now_ms() - retention_ms
    with _write_lock, conn() as c:
        c.execute("DELETE FROM checks WHERE ts<?", (cutoff,))


def prune_events(retention_ms=24 * 3600 * 1000):
    """журнал событий тоже ретируется (ранее рос бесконечно)."""
    cutoff = _now_ms() - retention_ms
    with _write_lock, conn() as c:
        c.execute("DELETE FROM events WHERE ts<?", (cutoff,))


def vacuum():
    """компактизация БД (освобождение места после удалений)."""
    with _write_lock, conn() as c:
        c.execute("VACUUM")


def latency_percentiles(days=7):
    """p50/p95 времени отклика по мониторам за период (up/slow-проверки).
    Один запрос + перцентили в Python; возвращает {mid: {p50, p95, count}}."""
    since_ms = _now_ms() - days * 86400 * 1000
    with conn() as c:
        rows = c.execute(
            "SELECT monitor_id, response_time FROM checks "
            "WHERE ts>=? AND response_time IS NOT NULL AND status IN ('up','slow')",
            (since_ms,)).fetchall()
    by_mid = {}
    for r in rows:
        by_mid.setdefault(r["monitor_id"], []).append(r["response_time"])
    out = {}
    for mid, vals in by_mid.items():
        vals.sort()
        n = len(vals)
        def pct(q):
            return vals[min(n - 1, int(q * n))]
        out[mid] = {"p50": pct(0.50), "p95": pct(0.95), "count": n}
    return out


def clear_history():
    with _write_lock, conn() as c:
        c.execute("DELETE FROM checks")


# ─── heartbeat, sparklines, API-токены, размер БД ──────────────────

def set_heartbeat(mid, ts=None):
    """external cron ping for a heartbeat ('dead man's switch') monitor."""
    ts = ts or _now_ms()
    with _write_lock, conn() as c:
        c.execute("UPDATE monitors SET last_heartbeat=?, last_check=? WHERE id=?",
                  (ts, ts, mid))


def sparklines(points=60):
    """последние N результатов проверок на монитор (от старых к новым) —
    для спарклайнов на карточках."""
    with conn() as c:
        rows = c.execute(
            "SELECT monitor_id, status, response_time, ts FROM checks "
            "ORDER BY ts DESC, id DESC LIMIT ?",
            (max(1, int(points)) * 200,)).fetchall()
    out = {}
    for mid, status, rt, ts in rows:
        lst = out.setdefault(mid, [])
        if len(lst) < int(points):
            lst.append({"s": status, "rt": rt, "ts": ts})
    for lst in out.values():
        lst.reverse()
    return out


def db_size_bytes():
    """размер основного файла БД (без -wal) для /metrics и виджета."""
    try:
        return os.path.getsize(DB_FILE)
    except OSError:
        return 0


# ─── R12-1: неотправленные сводки алертов (persist + retry on start) ────

def add_pending_alert(mid, payload, reason=""):
    """R12-1: сводка алерта, не доставленная при shutdown, сохраняется в БД
    и повторяется на старте. payload — JSON со сводкой группы."""
    with _write_lock, conn() as c:
        cur = c.execute(
            "INSERT INTO pending_alerts (monitor_id, payload, reason, created_at) "
            "VALUES (?,?,?,?)",
            (mid, payload, (reason or "")[:300], _now_ms()))
        return cur.lastrowid


def list_pending_alerts():
    """R12-1: все отложенные сводки (старые первыми)."""
    with conn() as c:
        return [dict(r) for r in c.execute(
            "SELECT * FROM pending_alerts ORDER BY id").fetchall()]


def delete_pending_alert(pid):
    """R12-1: удалить отложенную сводку после успешной доставки/отбрасывания."""
    with _write_lock, conn() as c:
        c.execute("DELETE FROM pending_alerts WHERE id=?", (pid,))


def create_api_token(name, scope="read", days=None):
    """новый API-токен. Возвращает (id, plaintext) — plaintext показывается
    ОДИН раз, в БД хранится только sha256-хэш. scope: read|write."""
    scope = (scope or "read").lower()
    if scope not in ("read", "write"):
        scope = "read"
    plaintext = "sm_" + secrets.token_urlsafe(24)
    h = hashlib.sha256(plaintext.encode()).hexdigest()
    expires = _now_ms() + int(days) * 86_400_000 if days else None
    with _write_lock, conn() as c:
        cur = c.execute(
            "INSERT INTO api_tokens(name,token_hash,scope,expires_at,created_at) "
            "VALUES(?,?,?,?,?)",
            (str(name or "")[:100], h, scope, expires, _now_ms()))
        return cur.lastrowid, plaintext


def list_api_tokens():
    with conn() as c:
        rows = c.execute("SELECT * FROM api_tokens ORDER BY created_at DESC").fetchall()
    out = []
    for r in rows:
        d = dict(r)
        d["tokenPreview"] = d.pop("token_hash", "")[:10]
        out.append(d)
    return out


def verify_api_token(plaintext):
    """Валидный нетронутый/непросроченный токен -> dict строки, иначе None.
    Статистику использования не трогает (см. touch_api_token)."""
    if not plaintext or not str(plaintext).isascii():
        return None
    h = hashlib.sha256(str(plaintext).encode()).hexdigest()
    with conn() as c:
        r = c.execute("SELECT * FROM api_tokens WHERE token_hash=?", (h,)).fetchone()
    if not r:
        return None
    d = dict(r)
    if d.get("revoked"):
        return None
    if d.get("expires_at") and d["expires_at"] < _now_ms():
        return None
    return d


def touch_api_token(tid):
    with _write_lock, conn() as c:
        c.execute("UPDATE api_tokens SET last_used_at=?, use_count=use_count+1 WHERE id=?",
                  (_now_ms(), tid))


def revoke_api_token(tid):
    with _write_lock, conn() as c:
        cur = c.execute("UPDATE api_tokens SET revoked=1 WHERE id=? AND revoked=0", (tid,))
        return cur.rowcount > 0


# ─── History analytics (heatmap / incidents) ───────────────────────────
def health_score(uptime30, incidents30, p95_ms, timeout_ms):
    """Health-score 0–100 (целое), детерминированный расчёт по данным.

    Формула (единая): score = U + I + L
      U (uptime 30д, макс 60): uptime30 is None -> 30 (нейтраль);
                               иначе round(60 * uptime30 / 100).
      I (инциденты 30д, макс 25): 25 - 5 * min(incidents30, 5).
      L (латентность p95 7д vs timeout, макс 15): p95_ms is None -> 7 (нейтраль);
        timeout_ms <= 0 -> 7; иначе ratio = p95_ms / timeout_ms:
          <= 0.5 -> 15; <= 0.8 -> 10; <= 1.0 -> 5; > 1.0 -> 0.
    Дефолт null принимает вызывающая сторона: 0 чеков за всю жизнь -> None
    (сама функция при конкретных значениях всегда возвращает целое 0–100).
    """
    u = 30 if uptime30 is None else round(60 * uptime30 / 100)
    i = 25 - 5 * min(int(incidents30), 5)
    if p95_ms is None or not timeout_ms or timeout_ms <= 0:
        lat = 7
    else:
        ratio = p95_ms / timeout_ms
        lat = 15 if ratio <= 0.5 else 10 if ratio <= 0.8 else 5 if ratio <= 1.0 else 0
    return max(0, min(100, u + i + lat))


def daily_health_scores(days=7):
    """тренд health-score по дням за последние N дней (старый->новый,
    сегодняшний день последний). ОДИН скан checks за окно N суток, бакеты по
    UTC-суткам. Дневное значение = та же формула health_score(), но на дневных
    окнах: U(uptime дня) + I(epизоды down внутри дня) + L(p95 дня / timeout).
    Ограничение (честно): эпизод, начавшийся до полуночи, в новом дне
    пересчитывается как новый (границы суток разрывают эпизоды).
    День без чеков -> None. Возвращает {mid: [int|None, ...]}."""
    day = 86_400_000
    today_idx = _now_ms() // day
    start_idx = today_idx - (days - 1)
    since_ms = start_idx * day
    with conn() as c:
        rows = c.execute(
            "SELECT monitor_id, status, response_time, ts FROM checks "
            "WHERE ts>=? ORDER BY ts", (since_ms,)).fetchall()
        mons = {r["id"]: dict(r) for r in c.execute("SELECT * FROM monitors").fetchall()}
    per = {}
    for r in rows:
        di = int(r["ts"] // day) - start_idx
        if di < 0 or di >= days:
            continue
        key = (r["monitor_id"], di)
        d = per.get(key)
        if d is None:
            d = per[key] = {"up": 0, "slow": 0, "down": 0, "rt": [], "in_down": False, "eps": 0}
        st = r["status"]
        rt = r["response_time"]
        if st == "up":
            d["up"] += 1
            d["in_down"] = False
            if rt is not None:
                d["rt"].append(rt)   # как в latency_percentiles: p95 по up+slow
        elif st == "slow":
            d["slow"] += 1
            d["in_down"] = False
            if rt is not None:
                d["rt"].append(rt)
        else:
            d["down"] += 1
            if not d["in_down"]:
                d["eps"] += 1
                d["in_down"] = True
    out = {}
    for mid, m in mons.items():
        to = m.get("timeout") or 10000
        series = []
        for di in range(days):
            d = per.get((mid, di))
            tot = (d["up"] + d["slow"] + d["down"]) if d else 0
            if not d or tot == 0:
                series.append(None)
                continue
            ut = round((d["up"] + d["slow"]) / tot * 100, 1)
            p95 = None
            if d["rt"]:
                srt = sorted(d["rt"])
                # ТОТ ЖЕ метод, что в latency_percentiles:
                # vals[min(n-1, int(0.95*n))] — не nearest-rank, а именно он
                p95 = srt[min(len(srt) - 1, int(0.95 * len(srt)))]
            series.append(health_score(ut, d["eps"], p95, to))
        out[mid] = series
    return out


def check_counts():
    """Число чеков на монитор за всю жизнь — {mid: count} (для null-дефолта)."""
    with conn() as c:
        rows = c.execute("SELECT monitor_id, COUNT(*) AS n FROM checks GROUP BY monitor_id").fetchall()
    return {r["monitor_id"]: r["n"] for r in rows}


def incidents(mid=None, days=30):
    """Group consecutive down-checks into episodes. Returns a list of
    {monitorId, name, startedAt, endedAt, durationMs, checks, lastError},
    newest first. Episodes without an end are ongoing incidents."""
    since_ms = _now_ms() - days * 86400 * 1000
    with conn() as c:
        q = ("SELECT ck.monitor_id, m.name, ck.status, ck.ts, ck.error FROM checks ck "
             "LEFT JOIN monitors m ON m.id=ck.monitor_id WHERE ck.ts>=? ")
        args = [since_ms]
        if mid:
            q += "AND ck.monitor_id=? "
            args.append(mid)
        q += "ORDER BY ck.monitor_id, ck.ts"
        rows = c.execute(q, args).fetchall()
    episodes, open_ep, names = {}, {}, {}
    for r in rows:
        m_id = r["monitor_id"]
        names[m_id] = r["name"]
        if r["status"] == "down":
            if m_id not in open_ep:
                open_ep[m_id] = {"startedAt": r["ts"], "endedAt": None,
                                 "durationMs": None, "checks": 0, "lastError": ""}
            ep = open_ep[m_id]
            ep["checks"] += 1
            ep["lastError"] = r["error"] or ep["lastError"]
        else:
            ep = open_ep.pop(m_id, None)
            if ep:
                ep["endedAt"] = r["ts"]
                ep["durationMs"] = r["ts"] - ep["startedAt"]
                episodes.setdefault(m_id, []).append(ep)
    for m_id, ep in open_ep.items():
        episodes.setdefault(m_id, []).append(ep)
    out = []
    for m_id, eps in episodes.items():
        for ep in eps:
            out.append({"monitorId": m_id, "name": names.get(m_id), **ep})
    out.sort(key=lambda e: e["startedAt"], reverse=True)
    return out


def heatmap(mid, days=90):
    """Daily availability buckets for the heatmap grid (local time)."""
    since_ms = _now_ms() - days * 86400 * 1000
    with conn() as c:
        rows = c.execute(
            "SELECT status, ts FROM checks WHERE monitor_id=? AND ts>=?",
            (mid, since_ms)).fetchall()
    buckets = {}
    for r in rows:
        d = datetime.fromtimestamp(r["ts"] / 1000).date().isoformat()
        e = buckets.setdefault(d, {"checks": 0, "down": 0, "slow": 0})
        e["checks"] += 1
        if r["status"] == "down":
            e["down"] += 1
        elif r["status"] == "slow":
            e["slow"] += 1
    out = []
    today = datetime.now().date()
    for i in range(days - 1, -1, -1):
        d = (today - timedelta(days=i)).isoformat()
        e = buckets.get(d) or {"checks": 0, "down": 0, "slow": 0}
        pct = round(100.0 * (e["checks"] - e["down"]) / e["checks"], 1) if e["checks"] else None
        out.append({"date": d, "checks": e["checks"], "down": e["down"],
                    "slow": e["slow"], "pct": pct})
    return out


# ─── Settings ──────────────────────────────────────────────────────────
def get_settings():
    with conn() as c:
        rows = c.execute("SELECT key,value FROM settings").fetchall()
    return {r["key"]: r["value"] for r in rows}


def set_setting(key, value):
    with _write_lock, conn() as c:
        c.execute("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)", (key, str(value)))


# ─── Users / auth ──────────────────────────────────────────────────────
def get_password_hash(username="admin"):
    with conn() as c:
        r = c.execute("SELECT password_hash FROM users WHERE username=?", (username,)).fetchone()
    return r["password_hash"] if r else None


def set_password(plaintext, username="admin"):
    import bcrypt
    h = bcrypt.hashpw(plaintext.encode(), bcrypt.gensalt(rounds=12)).decode()
    with _write_lock, conn() as c:
        c.execute("INSERT OR REPLACE INTO users(username,password_hash) VALUES(?,?)",
                  (username, h))


def verify_password(plaintext, username="admin", default_pass=""):
    h = get_password_hash(username)
    if h:
        import bcrypt
        try:
            return bcrypt.checkpw(plaintext.encode(), h.encode())
        except Exception:
            return False
    return plaintext == default_pass
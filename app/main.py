"""NetMon – otthoni internetkapcsolat-figyelő.

Folyamatosan pingel (router + több internetes cél), DNS- és HTTP-ellenőrzést
végez, időnként sebességtesztet futtat, figyeli a publikus IP változását, és
mindent SQLite-ba + szöveges naplóba ment. Webes felületet ad hozzá.
"""

import asyncio
import random
import base64
import binascii
import hmac
import csv
import html
import io
import json
import logging
import logging.handlers
import os
import re
import shutil
import socket
import sqlite3
import time
from datetime import datetime, timedelta

from aiohttp import ClientSession, ClientTimeout, web


# --------------------------------------------------------------------------
# Konfiguráció (környezeti változókból)
# --------------------------------------------------------------------------
def env_str(name, default):
    return os.environ.get(name, default).strip()


def env_int(name, default):
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


def env_float(name, default):
    try:
        return float(os.environ.get(name, default))
    except ValueError:
        return default


DATA_DIR = env_str("DATA_DIR", "/data")
PORT = env_int("PORT", 8080)
PING_TARGETS = [t.strip() for t in env_str("PING_TARGETS", "1.1.1.1,8.8.8.8,9.9.9.9").split(",") if t.strip()]
GATEWAY_ENV = env_str("GATEWAY", "")  # üres = automatikus felismerés
CHECK_INTERVAL = max(5, env_int("CHECK_INTERVAL", 10))  # mp
PING_COUNT = max(1, env_int("PING_COUNT", 5))
DNS_TEST_HOST = env_str("DNS_TEST_HOST", "www.google.com")
HTTP_TEST_URL = env_str("HTTP_TEST_URL", "http://www.google.com/generate_204")
IP_CHECK_URL = env_str("IP_CHECK_URL", "https://api.ipify.org")
IP_CHECK_INTERVAL = max(60, env_int("IP_CHECK_INTERVAL", 300))
SPEEDTEST_INTERVAL_MIN = env_int("SPEEDTEST_INTERVAL_MIN", 60)  # 0 = csak kézi
SPEEDTEST_ENGINE = env_str("SPEEDTEST_ENGINE", "auto")  # auto | ookla | speedtest-cli
# Az Ookla CLI-t külön néven telepítjük, mert a speedtest-cli pip-csomag is ad egy "speedtest" parancsot.
OOKLA_BIN = env_str("OOKLA_BIN", "speedtest-ookla")
SPEEDTEST_SERVER_ID = env_str("SPEEDTEST_SERVER_ID", "")
SPEEDTEST_AFTER_OUTAGE = env_int("SPEEDTEST_AFTER_OUTAGE", 1)
# Automatikus (ütemezett + kimaradás utáni) tesztek között legalább ennyi perc teljen el.
SPEEDTEST_MIN_GAP_MIN = env_int("SPEEDTEST_MIN_GAP_MIN", 30)
# Ookla "Too many requests" tiltás után ennyi percig szünetel az Ookla (ismétlődésnél duplázódik, max. 24 óra).
SPEEDTEST_LIMIT_COOLDOWN_MIN = env_int("SPEEDTEST_LIMIT_COOLDOWN_MIN", 120)
SUBSCRIBED_DOWN = env_float("SUBSCRIBED_DOWN_MBPS", 0)
SUBSCRIBED_UP = env_float("SUBSCRIBED_UP_MBPS", 0)
MIN_DOWN = env_float("MIN_DOWN_MBPS", 0)
MIN_UP = env_float("MIN_UP_MBPS", 0)
LATENCY_WARN_MS = env_float("LATENCY_WARN_MS", 100)
LOSS_WARN_PCT = env_float("LOSS_WARN_PCT", 5)
DEGRADED_AFTER = max(1, env_int("DEGRADED_AFTER", 3))
RETENTION_DAYS = env_int("RETENTION_DAYS", 365)
LOCATION_NAME = env_str("LOCATION_NAME", "")
# Webes jelszóvédelem (HTTP Basic Auth). Üres jelszó = nincs védelem.
WEB_USER = env_str("WEB_USER", "admin")
WEB_PASSWORD = os.environ.get("WEB_PASSWORD", "")

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
DB_PATH = os.path.join(DATA_DIR, "netmon.db")
LOG_PATH = os.path.join(DATA_DIR, "netmon.log")

STATE_LABELS = {
    "ok": "Rendben",
    "degraded": "Lassú / instabil",
    "down": "Nincs internet",
    "lan_down": "Router nem elérhető",
    "starting": "Indul…",
}
EVENT_LABELS = {
    "down": "Internet-kimaradás",
    "lan_down": "Helyi hálózat / router hiba",
    "degraded": "Romlott minőség",
    "ip_change": "Publikus IP változás",
}


def fmt_ts(ts):
    return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S") if ts else ""


def fmt_dur(sec):
    if sec is None:
        return ""
    sec = int(round(sec))
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h} ó {m} p {s} mp"
    if m:
        return f"{m} p {s} mp"
    return f"{s} mp"


# --------------------------------------------------------------------------
# Adatbázis
# --------------------------------------------------------------------------
SCHEMA = """
CREATE TABLE IF NOT EXISTS probes (
    ts REAL NOT NULL, kind TEXT NOT NULL, target TEXT NOT NULL,
    ok INTEGER NOT NULL, latency_ms REAL, loss_pct REAL, jitter_ms REAL,
    during_speedtest INTEGER NOT NULL DEFAULT 0, detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_probes_ts ON probes(ts);
CREATE TABLE IF NOT EXISTS cycles (
    ts REAL PRIMARY KEY, state TEXT NOT NULL, raw_state TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL,
    ts_start REAL NOT NULL, ts_end REAL, detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts_start);
CREATE TABLE IF NOT EXISTS speedtests (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, ok INTEGER NOT NULL,
    trigger TEXT, engine TEXT, download_mbps REAL, upload_mbps REAL,
    ping_ms REAL, jitter_ms REAL, packet_loss REAL, server TEXT, isp TEXT,
    external_ip TEXT, result_url TEXT, error TEXT
);
CREATE INDEX IF NOT EXISTS idx_speedtests_ts ON speedtests(ts);
CREATE TABLE IF NOT EXISTS logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, level TEXT, msg TEXT
);
CREATE INDEX IF NOT EXISTS idx_logs_ts ON logs(ts);
CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
"""


class DB:
    def __init__(self, path):
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)

    def x(self, sql, args=()):
        return self.conn.execute(sql, args)

    def all(self, sql, args=()):
        return [dict(r) for r in self.conn.execute(sql, args).fetchall()]

    def one(self, sql, args=()):
        r = self.conn.execute(sql, args).fetchone()
        return dict(r) if r else None

    def kv_get(self, k, default=None):
        r = self.one("SELECT v FROM kv WHERE k=?", (k,))
        return r["v"] if r else default

    def kv_set(self, k, v):
        self.x("INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, v))


# --------------------------------------------------------------------------
# Naplózás: konzol + napi forgatott fájl + adatbázis + élő stream (SSE)
# --------------------------------------------------------------------------
log = logging.getLogger("netmon")


class LiveHandler(logging.Handler):
    def __init__(self, monitor):
        super().__init__()
        self.monitor = monitor

    def emit(self, record):
        try:
            entry = {"ts": record.created, "level": record.levelname, "msg": record.getMessage()}
            self.monitor.db.x("INSERT INTO logs(ts,level,msg) VALUES(?,?,?)",
                              (entry["ts"], entry["level"], entry["msg"]))
            loop = self.monitor.loop
            if loop:
                loop.call_soon_threadsafe(self.monitor.broadcast, entry)
        except Exception:  # pragma: no cover
            self.handleError(record)


def setup_logging(monitor):
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
    log.setLevel(logging.INFO)
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    fh = logging.handlers.TimedRotatingFileHandler(LOG_PATH, when="midnight", backupCount=400, encoding="utf-8")
    fh.setFormatter(fmt)
    log.addHandler(sh)
    log.addHandler(fh)
    log.addHandler(LiveHandler(monitor))


# --------------------------------------------------------------------------
# Mérések
# --------------------------------------------------------------------------
RE_PING_STATS = re.compile(r"(\d+) packets transmitted, (\d+) (?:packets )?received")
RE_PING_RTT = re.compile(r"= ([\d.]+)/([\d.]+)/([\d.]+)(?:/([\d.]+))? ms")


async def run_cmd(args, timeout):
    proc = await asyncio.create_subprocess_exec(
        *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        raise
    return proc.returncode, out.decode(errors="replace"), err.decode(errors="replace")


async def ping(host):
    args = ["ping", "-n", "-q", "-c", str(PING_COUNT), "-i", "0.2", "-W", "1", host]
    res = {"ok": False, "latency_ms": None, "loss_pct": 100.0, "jitter_ms": None, "detail": None}
    try:
        _, out, err = await run_cmd(args, timeout=PING_COUNT * 0.2 + 6)
    except asyncio.TimeoutError:
        res["detail"] = "időtúllépés"
        return res
    except FileNotFoundError:
        res["detail"] = "ping parancs nem található"
        return res
    m = RE_PING_STATS.search(out)
    if not m:
        res["detail"] = (err or out).strip()[-200:] or "ismeretlen hiba"
        return res
    tx, rx = int(m.group(1)), int(m.group(2))
    res["loss_pct"] = round(100.0 * (tx - rx) / tx, 1) if tx else 100.0
    res["ok"] = rx > 0
    r = RE_PING_RTT.search(out)
    if r:
        res["latency_ms"] = float(r.group(2))
        if r.group(4):
            res["jitter_ms"] = float(r.group(4))
    return res


async def dns_check(host):
    loop = asyncio.get_running_loop()
    t0 = time.perf_counter()
    try:
        await asyncio.wait_for(loop.getaddrinfo(host, 80, type=socket.SOCK_STREAM), timeout=5)
        return {"ok": True, "latency_ms": round((time.perf_counter() - t0) * 1000, 1), "detail": None}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "latency_ms": None, "detail": str(e) or type(e).__name__}


async def http_check(session, url):
    t0 = time.perf_counter()
    try:
        async with session.get(url, allow_redirects=False, timeout=ClientTimeout(total=8)) as r:
            await r.read()
            ok = r.status < 500
            return {"ok": ok, "latency_ms": round((time.perf_counter() - t0) * 1000, 1),
                    "detail": None if ok else f"HTTP {r.status}"}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "latency_ms": None, "detail": str(e)[:200] or type(e).__name__}


def detect_gateway():
    if GATEWAY_ENV:
        return GATEWAY_ENV
    try:
        with open("/proc/net/route") as f:
            for line in f.readlines()[1:]:
                p = line.split()
                if len(p) > 2 and p[1] == "00000000":
                    return socket.inet_ntoa(bytes.fromhex(p[2])[::-1])
    except OSError:
        pass
    return None


# --------------------------------------------------------------------------
# Monitor
# --------------------------------------------------------------------------
class Monitor:
    def __init__(self):
        os.makedirs(DATA_DIR, exist_ok=True)
        self.db = DB(DB_PATH)
        self.loop = None
        self.subscribers = set()
        self.state = "starting"
        self.state_since = time.time()
        self.pending_state = None
        self.pending_count = 0
        self.open_event_id = None
        self.gateway = None
        self.gw_seen_ok = False
        self.gw_warned = False
        self.last = {}
        self.last_cycle_ts = None
        self.public_ip = self.db.kv_get("public_ip")
        self.isp = self.db.kv_get("isp")
        self.speedtest_lock = asyncio.Lock()
        self.speedtest_running = False
        self.speedtest_progress = None
        self.session = None
        self.started = time.time()

    # ---- SSE ----
    def broadcast(self, entry):
        for q in list(self.subscribers):
            try:
                q.put_nowait(entry)
            except asyncio.QueueFull:
                pass

    # ---- indulás ----
    async def start(self):
        self.loop = asyncio.get_running_loop()
        self.session = ClientSession(headers={"User-Agent": "netmon/1.0"})
        # Ha a program úgy állt le, hogy maradt nyitott esemény, lezárjuk.
        last_cycle = self.db.one("SELECT MAX(ts) AS t FROM cycles")
        last_ts = (last_cycle or {}).get("t")
        for ev in self.db.all("SELECT id, kind FROM events WHERE ts_end IS NULL"):
            self.db.x("UPDATE events SET ts_end=?, detail=COALESCE(detail,'') || ' (a figyelő leállt)' WHERE id=?",
                      (last_ts or time.time(), ev["id"]))
        if last_ts and time.time() - last_ts > CHECK_INTERVAL * 6:
            log.warning("A figyelő nem futott %s és %s között (nincs adat erre az időszakra).",
                        fmt_ts(last_ts), fmt_ts(time.time()))
        self.gateway = detect_gateway()
        log.info("NetMon indul. Router/átjáró: %s, célok: %s, mérési ciklus: %d mp, sebességteszt: %s",
                 self.gateway or "nem ismert", ", ".join(PING_TARGETS), CHECK_INTERVAL,
                 f"{SPEEDTEST_INTERVAL_MIN} percenként" if SPEEDTEST_INTERVAL_MIN > 0 else "csak kézi")
        if self.speedtest_engine() is None:
            log.warning("Nem található sebességteszt-program (%s / speedtest-cli).", OOKLA_BIN)
        asyncio.create_task(self.check_loop())
        asyncio.create_task(self.ip_loop())
        asyncio.create_task(self.speedtest_loop())
        asyncio.create_task(self.cleanup_loop())

    async def stop(self):
        if self.open_event_id:
            self.db.x("UPDATE events SET ts_end=? WHERE id=?", (time.time(), self.open_event_id))
        log.info("NetMon leáll.")
        if self.session:
            await self.session.close()

    # ---- fő mérési ciklus ----
    async def check_loop(self):
        n = 0
        while True:
            t0 = time.monotonic()
            try:
                if n % 30 == 0:
                    gw = detect_gateway()
                    if gw != self.gateway:
                        log.info("Router/átjáró címe: %s", gw)
                        self.gateway = gw
                await self.check_once()
            except Exception:  # noqa: BLE001
                log.exception("Hiba a mérési ciklusban")
            n += 1
            await asyncio.sleep(max(0.5, CHECK_INTERVAL - (time.monotonic() - t0)))

    async def check_once(self):
        ts = time.time()
        tasks = {f"ping:{t}": ping(t) for t in PING_TARGETS}
        if self.gateway:
            tasks["gw"] = ping(self.gateway)
        tasks["dns"] = dns_check(DNS_TEST_HOST)
        tasks["http"] = http_check(self.session, HTTP_TEST_URL)
        keys = list(tasks)
        values = await asyncio.gather(*tasks.values())
        res = dict(zip(keys, values))
        during = 1 if self.speedtest_running else 0

        rows = []
        for t in PING_TARGETS:
            r = res[f"ping:{t}"]
            rows.append((ts, "ping", t, int(r["ok"]), r["latency_ms"], r["loss_pct"], r["jitter_ms"], during, r["detail"]))
        if "gw" in res:
            r = res["gw"]
            rows.append((ts, "gateway", self.gateway, int(r["ok"]), r["latency_ms"], r["loss_pct"], r["jitter_ms"], during, r["detail"]))
        for k, target in (("dns", DNS_TEST_HOST), ("http", HTTP_TEST_URL)):
            r = res[k]
            rows.append((ts, k, target, int(r["ok"]), r["latency_ms"], None, None, during, r["detail"]))
        self.db.conn.executemany(
            "INSERT INTO probes(ts,kind,target,ok,latency_ms,loss_pct,jitter_ms,during_speedtest,detail) "
            "VALUES(?,?,?,?,?,?,?,?,?)", rows)

        # --- állapot meghatározása ---
        inet = [res[f"ping:{t}"] for t in PING_TARGETS]
        inet_ok = any(r["ok"] for r in inet) or res["http"]["ok"]
        gw = res.get("gw")
        gw_ok = gw is None or gw["ok"]
        if gw is not None and gw["ok"]:
            self.gw_seen_ok = True
        if gw is not None and not gw["ok"] and inet_ok and not self.gw_seen_ok and not self.gw_warned:
            log.info("A router (%s) nem válaszol pingre – ez sok routernél normális, a router-ellenőrzést figyelmen kívül hagyom.", self.gateway)
            self.gw_warned = True

        reasons = []
        if not inet_ok:
            raw = "lan_down" if (self.gw_seen_ok and not gw_ok) else "down"
        else:
            losses = [r["loss_pct"] for r in inet]
            lats = [r["latency_ms"] for r in inet if r["latency_ms"] is not None]
            avg_loss = sum(losses) / len(losses)
            avg_lat = sum(lats) / len(lats) if lats else None
            if avg_loss >= LOSS_WARN_PCT:
                reasons.append(f"csomagvesztés {avg_loss:.0f}%")
            if avg_lat is not None and avg_lat >= LATENCY_WARN_MS:
                reasons.append(f"késleltetés {avg_lat:.0f} ms")
            if not res["dns"]["ok"]:
                reasons.append("DNS hiba")
            if not res["http"]["ok"]:
                reasons.append("HTTP hiba")
            # sebességteszt alatt a megnövekedett ping várható, nem jelezzük
            raw = "degraded" if reasons and not during else "ok"

        self.last = {
            "ts": ts,
            "targets": {t: res[f"ping:{t}"] for t in PING_TARGETS},
            "gateway": gw,
            "dns": res["dns"],
            "http": res["http"],
            "raw_state": raw,
            "reasons": reasons,
        }
        self.last_cycle_ts = ts
        self.update_state(raw, ts, reasons, res)
        self.db.x("INSERT OR REPLACE INTO cycles(ts,state,raw_state) VALUES(?,?,?)", (ts, self.state, raw))

    def update_state(self, raw, ts, reasons, res):
        if raw == self.state:
            self.pending_state, self.pending_count = None, 0
            return
        bad = ("down", "lan_down")
        if self.state == "starting":
            needed = 1
        elif raw in bad or self.state in bad:
            needed = 1  # kimaradás azonnal és helyreállás azonnal
        elif raw == "degraded":
            needed = DEGRADED_AFTER
        else:
            needed = 2
        if self.pending_state == raw:
            self.pending_count += 1
        else:
            self.pending_state, self.pending_count = raw, 1
        if self.pending_count < needed:
            return
        self.transition(raw, ts, reasons, res)

    def transition(self, new, ts, reasons, res):
        old, old_since = self.state, self.state_since
        if self.open_event_id:
            self.db.x("UPDATE events SET ts_end=? WHERE id=?", (ts, self.open_event_id))
            self.open_event_id = None
        # degraded esetén a kezdést a debounce-ciklusok elejére tesszük
        start = ts - (self.pending_count - 1) * CHECK_INTERVAL if new == "degraded" else ts
        if new in ("down", "lan_down", "degraded"):
            if new == "down":
                detail = "Egyik internetes cél sem érhető el"
                if res.get("gw") is not None and res["gw"]["ok"]:
                    detail += f"; a router ({self.gateway}) elérhető → szolgáltatói oldali hiba valószínű"
            elif new == "lan_down":
                detail = f"A router ({self.gateway}) sem érhető el → helyi hálózati / router / áramellátási hiba"
            else:
                detail = ", ".join(reasons)
            cur = self.db.x("INSERT INTO events(kind,ts_start,detail) VALUES(?,?,?)", (new, start, detail))
            self.open_event_id = cur.lastrowid
        self.state, self.state_since = new, start
        self.pending_state, self.pending_count = None, 0

        if old == "starting":
            log.info("Kezdeti állapot: %s", STATE_LABELS[new])
            return
        dur = fmt_dur(ts - old_since)
        if new == "down":
            log.error("KIMARADÁS: nincs internetkapcsolat. %s", self.db.one("SELECT detail FROM events WHERE id=?", (self.open_event_id,))["detail"])
        elif new == "lan_down":
            log.error("HIBA: a router (%s) sem érhető el.", self.gateway)
        elif new == "degraded":
            log.warning("Romlott kapcsolat: %s", ", ".join(reasons))
        else:
            if old in ("down", "lan_down"):
                log.warning("Kapcsolat helyreállt (%s tartott: %s).", STATE_LABELS[old].lower(), dur)
                if SPEEDTEST_AFTER_OUTAGE and ts - old_since >= 60:
                    asyncio.get_running_loop().call_later(30, lambda: asyncio.ensure_future(self.speedtest_after_outage()))
            elif old == "degraded":
                log.info("Kapcsolat minősége helyreállt (romlott volt: %s).", dur)
            else:
                log.info("Állapot: %s", STATE_LABELS[new])

    # ---- publikus IP ----
    async def ip_loop(self):
        await asyncio.sleep(5)
        while True:
            try:
                async with self.session.get(IP_CHECK_URL, timeout=ClientTimeout(total=10)) as r:
                    if r.status == 200:
                        ip = (await r.text()).strip()
                        if re.fullmatch(r"[0-9a-fA-F:.]{3,45}", ip):
                            self.note_public_ip(ip, "IP-lekérdezés")
            except Exception:  # noqa: BLE001
                pass
            await asyncio.sleep(IP_CHECK_INTERVAL)

    def note_public_ip(self, ip, source):
        if not ip or ip == self.public_ip:
            return
        old = self.public_ip
        self.public_ip = ip
        self.db.kv_set("public_ip", ip)
        if old:
            ts = time.time()
            self.db.x("INSERT INTO events(kind,ts_start,ts_end,detail) VALUES('ip_change',?,?,?)",
                      (ts, ts, f"{old} → {ip}"))
            log.warning("A publikus IP-cím megváltozott: %s → %s (újracsatlakozás / újrakapcsolódás jele lehet).", old, ip)
        else:
            log.info("Publikus IP-cím: %s (%s)", ip, source)

    # ---- sebességteszt ----
    def ookla_blocked_until(self):
        return float(self.db.kv_get("ookla_blocked_until", "0") or 0)

    def speedtest_engine(self, for_run=False):
        if for_run and self.ookla_blocked_until() > time.time() and SPEEDTEST_ENGINE != "ookla":
            # Ookla tiltás alatt: tartalék motor, ha van
            return "speedtest-cli" if shutil.which("speedtest-cli") else "ookla-blocked"
        if for_run and self.ookla_blocked_until() > time.time():
            return "ookla-blocked"
        ookla = shutil.which(OOKLA_BIN)
        cli = shutil.which("speedtest-cli")
        if SPEEDTEST_ENGINE == "ookla":
            return "ookla" if ookla else None
        if SPEEDTEST_ENGINE == "speedtest-cli":
            return "speedtest-cli" if cli else None
        if ookla:
            return "ookla"
        if cli:
            return "speedtest-cli"
        return None

    async def speedtest_loop(self):
        if SPEEDTEST_INTERVAL_MIN <= 0:
            return
        if SPEEDTEST_INTERVAL_MIN < 30:
            log.warning("SPEEDTEST_INTERVAL_MIN=%d perc nagyon sűrű – az Ookla ilyenkor ideiglenesen letilthat "
                        "(\"Too many requests\"). Javasolt: 60 perc vagy több.", SPEEDTEST_INTERVAL_MIN)
        await asyncio.sleep(90)
        # kis véletlen eltolás, hogy ne mindig ugyanabban a percben fusson
        jitter = random.uniform(-0.1, 0.1) * SPEEDTEST_INTERVAL_MIN * 60
        while True:
            last = self.db.one("SELECT MAX(ts) AS t FROM speedtests WHERE trigger='ütemezett'")
            due = ((last or {}).get("t") or 0) + SPEEDTEST_INTERVAL_MIN * 60 + jitter
            if time.time() >= due and self.state not in ("down", "lan_down") and self.auto_gap_ok():
                await self.run_speedtest("ütemezett")
                jitter = random.uniform(-0.1, 0.1) * SPEEDTEST_INTERVAL_MIN * 60
            await asyncio.sleep(30)

    def auto_gap_ok(self):
        """Volt-e az utóbbi SPEEDTEST_MIN_GAP_MIN percben (bármilyen) sebességteszt?"""
        last = self.db.one("SELECT MAX(ts) AS t FROM speedtests")
        return time.time() - ((last or {}).get("t") or 0) >= SPEEDTEST_MIN_GAP_MIN * 60

    async def speedtest_after_outage(self):
        if self.auto_gap_ok():
            await self.run_speedtest("kimaradás után")
        else:
            log.info("Kimaradás utáni sebességteszt kihagyva (az utóbbi %d percben már volt mérés).", SPEEDTEST_MIN_GAP_MIN)

    def start_speedtest(self, trigger):
        if self.speedtest_running:
            return False
        asyncio.ensure_future(self.run_speedtest(trigger))
        return True

    async def run_speedtest(self, trigger):
        if self.speedtest_lock.locked():
            return
        async with self.speedtest_lock:
            self.speedtest_running = True
            engine = self.speedtest_engine(for_run=True)
            ts = time.time()
            row = {"ts": ts, "ok": 0, "trigger": trigger, "engine": engine}
            log.info("Sebességteszt indul (%s, %s)…", trigger, engine or "nincs program")
            try:
                if engine == "ookla":
                    args = [shutil.which(OOKLA_BIN), "--accept-license", "--accept-gdpr", "-f", "json", "-p", "no"]
                    if SPEEDTEST_SERVER_ID:
                        args += ["-s", SPEEDTEST_SERVER_ID]
                    rc, out, err = await run_cmd(args, timeout=180)
                    data = self._last_json(out)
                    if not data or data.get("type") != "result":
                        msg = data.get("message") if data and data.get("message") else (err or out).strip()[-300:]
                        raise RuntimeError(msg or f"kilépési kód {rc}")
                    srv = data.get("server", {})
                    row.update(
                        ok=1,
                        download_mbps=round(data["download"]["bandwidth"] * 8 / 1e6, 2),
                        upload_mbps=round(data["upload"]["bandwidth"] * 8 / 1e6, 2),
                        ping_ms=data.get("ping", {}).get("latency"),
                        jitter_ms=data.get("ping", {}).get("jitter"),
                        packet_loss=data.get("packetLoss"),
                        server=f"{srv.get('name', '')} – {srv.get('location', '')} (id {srv.get('id', '')})",
                        isp=data.get("isp"),
                        external_ip=data.get("interface", {}).get("externalIp"),
                        result_url=data.get("result", {}).get("url"),
                    )
                elif engine == "speedtest-cli":
                    args = ["speedtest-cli", "--json", "--secure", "--share"]
                    if SPEEDTEST_SERVER_ID:
                        args += ["--server", SPEEDTEST_SERVER_ID]
                    rc, out, err = await run_cmd(args, timeout=180)
                    data = self._last_json(out)
                    if not data and "submit results" in (err + out):
                        # az eredmény-link feltöltése nem sikerült → újra, link nélkül
                        args.remove("--share")
                        rc, out, err = await run_cmd(args, timeout=180)
                        data = self._last_json(out)
                    if not data:
                        raise RuntimeError((err or out).strip()[-300:] or f"kilépési kód {rc}")
                    srv = data.get("server", {})
                    cl = data.get("client", {})
                    row.update(
                        ok=1,
                        download_mbps=round(data["download"] / 1e6, 2),
                        upload_mbps=round(data["upload"] / 1e6, 2),
                        ping_ms=data.get("ping"),
                        server=f"{srv.get('sponsor', '')} – {srv.get('name', '')} (id {srv.get('id', '')})",
                        isp=cl.get("isp"),
                        external_ip=cl.get("ip"),
                        result_url=data.get("share"),
                    )
                elif engine == "ookla-blocked":
                    raise RuntimeError("Ookla ideiglenesen letiltott (túl sok kérés) eddig: "
                                       + fmt_ts(self.ookla_blocked_until()) + " – a teszt kimarad")
                else:
                    raise RuntimeError("nincs telepítve sebességteszt-program")
            except asyncio.TimeoutError:
                row["error"] = "időtúllépés (180 mp)"
            except Exception as e:  # noqa: BLE001
                row["error"] = str(e)[:500]
            finally:
                self.speedtest_running = False

            err_text = (row.get("error") or "").lower()
            if engine == "ookla" and ("limit reached" in err_text or "too many requests" in err_text):
                strikes = int(self.db.kv_get("ookla_strikes", "0") or 0) + 1
                cooldown = min(SPEEDTEST_LIMIT_COOLDOWN_MIN * 2 ** (strikes - 1), 24 * 60)
                until = time.time() + cooldown * 60
                self.db.kv_set("ookla_strikes", str(strikes))
                self.db.kv_set("ookla_blocked_until", str(until))
                row["error"] = f"Ookla korlát: túl sok teszt rövid idő alatt. Szünet {fmt_ts(until)}-ig. (Ookla: {row['error'][:160]})"
                log.warning("Az Ookla túl sok kérés miatt ideiglenesen letiltotta a tesztet. Az Ookla-tesztek %s-ig "
                            "szünetelnek%s. Érdemes ritkítani (SPEEDTEST_INTERVAL_MIN ≥ 60).", fmt_ts(until),
                            ", addig a speedtest-cli fut helyette" if shutil.which("speedtest-cli") and SPEEDTEST_ENGINE != "ookla" else "")
            elif engine == "ookla" and row["ok"]:
                self.db.kv_set("ookla_strikes", "0")

            cols = ["ts", "ok", "trigger", "engine", "download_mbps", "upload_mbps", "ping_ms", "jitter_ms",
                    "packet_loss", "server", "isp", "external_ip", "result_url", "error"]
            self.db.x(f"INSERT INTO speedtests({','.join(cols)}) VALUES({','.join('?' * len(cols))})",
                      [row.get(c) for c in cols])
            if row["ok"]:
                if row.get("isp"):
                    self.isp = row["isp"]
                    self.db.kv_set("isp", row["isp"])
                if row.get("external_ip"):
                    self.note_public_ip(row["external_ip"], "sebességteszt")
                msg = "Sebességteszt: ↓ %.1f Mbps, ↑ %.1f Mbps, ping %.1f ms (%s)"
                args = (row["download_mbps"], row["upload_mbps"], row.get("ping_ms") or 0, row.get("server", ""))
                if MIN_DOWN and row["download_mbps"] < MIN_DOWN or MIN_UP and row["upload_mbps"] < MIN_UP:
                    log.warning(msg + " – A SZERZŐDÉS SZERINTI MINIMUM ALATT!", *args)
                else:
                    log.info(msg, *args)
            else:
                log.error("Sebességteszt sikertelen: %s", row.get("error"))

    @staticmethod
    def _last_json(out):
        for line in reversed(out.strip().splitlines()):
            line = line.strip()
            if line.startswith("{"):
                try:
                    return json.loads(line)
                except ValueError:
                    continue
        return None

    # ---- karbantartás ----
    async def cleanup_loop(self):
        while True:
            await asyncio.sleep(6 * 3600)
            if RETENTION_DAYS > 0:
                cut = time.time() - RETENTION_DAYS * 86400
                self.db.x("DELETE FROM probes WHERE ts<?", (cut,))
                self.db.x("DELETE FROM cycles WHERE ts<?", (cut,))
                self.db.x("DELETE FROM logs WHERE ts<?", (cut,))

    # ---- statisztika ----
    def stats(self, since, until=None):
        until = until or time.time()
        first = self.db.one("SELECT MIN(ts) AS t FROM cycles WHERE ts>=?", (since,))
        eff_since = max(since, (first or {}).get("t") or until)
        cyc = self.db.one("SELECT COUNT(*) AS n FROM cycles WHERE ts>=? AND ts<?", (since, until))["n"]
        expected = max(1, (until - eff_since) / CHECK_INTERVAL)
        coverage = min(100.0, 100.0 * cyc / expected) if cyc else 0.0

        def ev_sum(kinds):
            q = ",".join("?" * len(kinds))
            evs = self.db.all(
                f"SELECT ts_start, COALESCE(ts_end, ?) AS ts_end FROM events WHERE kind IN ({q}) "
                f"AND COALESCE(ts_end, ?) > ? AND ts_start < ?", (until, *kinds, until, since, until))
            durs = [min(e["ts_end"], until) - max(e["ts_start"], since) for e in evs]
            return len(evs), sum(durs), max(durs) if durs else 0

        n_down, t_down, max_down = ev_sum(["down"])
        n_lan, t_lan, _ = ev_sum(["lan_down"])
        n_deg, t_deg, _ = ev_sum(["degraded"])
        n_ip = self.db.one("SELECT COUNT(*) AS n FROM events WHERE kind='ip_change' AND ts_start>=? AND ts_start<?",
                           (since, until))["n"]
        span = max(1, until - eff_since)
        ping = self.db.all(
            "SELECT target, AVG(latency_ms) AS avg_ms, MAX(latency_ms) AS max_ms, AVG(loss_pct) AS loss, "
            "AVG(jitter_ms) AS jitter, COUNT(*) AS n FROM probes "
            "WHERE kind IN ('ping','gateway') AND during_speedtest=0 AND ts>=? AND ts<? GROUP BY target",
            (since, until))
        st = self.db.one(
            "SELECT COUNT(*) AS n, SUM(ok) AS n_ok, AVG(download_mbps) AS avg_down, MIN(download_mbps) AS min_down, "
            "MAX(download_mbps) AS max_down, AVG(upload_mbps) AS avg_up, MIN(upload_mbps) AS min_up, "
            "MAX(upload_mbps) AS max_up, AVG(ping_ms) AS avg_ping, "
            "SUM(CASE WHEN ok=1 AND ? > 0 AND download_mbps < ? THEN 1 ELSE 0 END) AS below_min_down, "
            "SUM(CASE WHEN ok=1 AND ? > 0 AND upload_mbps < ? THEN 1 ELSE 0 END) AS below_min_up "
            "FROM speedtests WHERE ts>=? AND ts<?",
            (MIN_DOWN, MIN_DOWN, MIN_UP, MIN_UP, since, until))
        return {
            "since": since, "until": until, "monitored_since": eff_since, "coverage_pct": round(coverage, 1),
            "availability_pct": round(100.0 * (1 - (t_down + t_lan) / span), 3),
            "isp_availability_pct": round(100.0 * (1 - t_down / span), 3),
            "outages": n_down, "outage_seconds": round(t_down), "longest_outage_seconds": round(max_down),
            "lan_outages": n_lan, "lan_outage_seconds": round(t_lan),
            "degraded": n_deg, "degraded_seconds": round(t_deg), "ip_changes": n_ip,
            "ping": ping, "speedtest": st,
        }

    def status(self):
        lst = self.db.one("SELECT * FROM speedtests ORDER BY ts DESC LIMIT 1")
        return {
            "now": time.time(), "state": self.state, "state_label": STATE_LABELS.get(self.state, self.state),
            "state_since": self.state_since, "last": self.last, "gateway": self.gateway,
            "public_ip": self.public_ip, "isp": self.isp, "speedtest_running": self.speedtest_running,
            "speedtest_engine": self.speedtest_engine(), "last_speedtest": lst,
            "ookla_blocked_until": self.ookla_blocked_until() if self.ookla_blocked_until() > time.time() else None, "started": self.started,
            "config": config_dict(),
        }


def config_dict():
    return {
        "targets": PING_TARGETS, "gateway_env": GATEWAY_ENV or None, "check_interval": CHECK_INTERVAL,
        "ping_count": PING_COUNT, "dns_test_host": DNS_TEST_HOST, "http_test_url": HTTP_TEST_URL,
        "speedtest_interval_min": SPEEDTEST_INTERVAL_MIN, "speedtest_min_gap_min": SPEEDTEST_MIN_GAP_MIN, "speedtest_server_id": SPEEDTEST_SERVER_ID or None,
        "subscribed_down": SUBSCRIBED_DOWN, "subscribed_up": SUBSCRIBED_UP, "min_down": MIN_DOWN, "min_up": MIN_UP,
        "latency_warn_ms": LATENCY_WARN_MS, "loss_warn_pct": LOSS_WARN_PCT, "location": LOCATION_NAME,
    }


# --------------------------------------------------------------------------
# Web
# --------------------------------------------------------------------------
routes = web.RouteTableDef()


def M(request) -> Monitor:
    return request.app["monitor"]


def q_since(request, default_hours=24):
    try:
        hours = float(request.query.get("hours", default_hours))
    except ValueError:
        hours = default_hours
    hours = min(max(hours, 0.1), 24 * 400)
    return time.time() - hours * 3600, hours


@routes.get("/")
async def index(request):
    return web.FileResponse(os.path.join(STATIC_DIR, "index.html"))


@routes.get("/api/status")
async def api_status(request):
    return web.json_response(M(request).status())


@routes.get("/api/stats")
async def api_stats(request):
    since, _ = q_since(request)
    return web.json_response(M(request).stats(since))


@routes.get("/api/series")
async def api_series(request):
    since, hours = q_since(request)
    bucket = max(CHECK_INTERVAL, int(hours * 3600 / 600))
    db = M(request).db
    rows = db.all(
        "SELECT kind, target, CAST(ts/? AS INTEGER)*? AS b, AVG(latency_ms) AS lat, MAX(latency_ms) AS lat_max, "
        "AVG(loss_pct) AS loss, SUM(1-ok) AS fails, COUNT(*) AS n FROM probes "
        "WHERE ts>=? AND kind IN ('ping','gateway') GROUP BY kind, target, b ORDER BY b",
        (bucket, bucket, since))
    series = {}
    for r in rows:
        name = "router" if r["kind"] == "gateway" else r["target"]
        series.setdefault(name, []).append([r["b"], r["lat"], r["lat_max"], r["loss"]])
    events = db.all(
        "SELECT kind, ts_start, ts_end FROM events WHERE kind IN ('down','lan_down','degraded') "
        "AND COALESCE(ts_end, ?) >= ?", (time.time(), since))
    speed = db.all("SELECT ts, download_mbps, upload_mbps, ping_ms FROM speedtests WHERE ok=1 AND ts>=? ORDER BY ts",
                   (since,))
    return web.json_response({"bucket": bucket, "since": since, "now": time.time(), "series": series,
                              "events": events, "speedtests": speed})


@routes.get("/api/events")
async def api_events(request):
    since, _ = q_since(request, 24 * 30)
    rows = M(request).db.all("SELECT * FROM events WHERE ts_start>=? OR ts_end IS NULL ORDER BY ts_start DESC LIMIT 1000",
                             (since,))
    return web.json_response(rows)


@routes.get("/api/speedtests")
async def api_speedtests(request):
    since, _ = q_since(request, 24 * 30)
    rows = M(request).db.all("SELECT * FROM speedtests WHERE ts>=? ORDER BY ts DESC LIMIT 1000", (since,))
    return web.json_response(rows)


@routes.get("/api/logs")
async def api_logs(request):
    try:
        limit = min(int(request.query.get("limit", 300)), 5000)
    except ValueError:
        limit = 300
    rows = M(request).db.all("SELECT ts, level, msg FROM logs ORDER BY id DESC LIMIT ?", (limit,))
    return web.json_response(rows[::-1])


@routes.post("/api/speedtest")
async def api_speedtest(request):
    started = M(request).start_speedtest("kézi")
    return web.json_response({"started": started, "running": True})


@routes.get("/api/stream")
async def api_stream(request):
    mon = M(request)
    resp = web.StreamResponse(headers={"Content-Type": "text/event-stream", "Cache-Control": "no-cache",
                                       "X-Accel-Buffering": "no"})
    await resp.prepare(request)
    q = asyncio.Queue(maxsize=500)
    mon.subscribers.add(q)
    try:
        while True:
            try:
                entry = await asyncio.wait_for(q.get(), timeout=15)
                await resp.write(f"data: {json.dumps(entry, ensure_ascii=False)}\n\n".encode())
            except asyncio.TimeoutError:
                await resp.write(b": ping\n\n")
    except (ConnectionResetError, asyncio.CancelledError):
        pass
    finally:
        mon.subscribers.discard(q)
    return resp


def csv_response(name, header, rows):
    buf = io.StringIO()
    buf.write("﻿")  # Excel kedvéért (UTF-8 BOM)
    w = csv.writer(buf, delimiter=";")
    w.writerow(header)
    w.writerows(rows)
    return web.Response(body=buf.getvalue().encode("utf-8"), content_type="text/csv", charset="utf-8",
                        headers={"Content-Disposition": f'attachment; filename="{name}"'})


@routes.get("/export/{what}.csv")
async def export_csv(request):
    since, hours = q_since(request, 24 * 30)
    db = M(request).db
    what = request.match_info["what"]
    stamp = datetime.now().strftime("%Y%m%d-%H%M")
    if what == "events":
        rows = db.all("SELECT * FROM events WHERE ts_start>=? ORDER BY ts_start", (since,))
        return csv_response(f"kimaradasok-{stamp}.csv", ["kezdete", "vége", "időtartam (mp)", "típus", "részletek"],
                            [[fmt_ts(r["ts_start"]), fmt_ts(r["ts_end"]),
                              round((r["ts_end"] or time.time()) - r["ts_start"]),
                              EVENT_LABELS.get(r["kind"], r["kind"]), r["detail"]] for r in rows])
    if what == "speedtests":
        rows = db.all("SELECT * FROM speedtests WHERE ts>=? ORDER BY ts", (since,))
        return csv_response(f"sebessegtesztek-{stamp}.csv",
                            ["időpont", "sikeres", "indítás", "letöltés (Mbps)", "feltöltés (Mbps)", "ping (ms)",
                             "jitter (ms)", "csomagvesztés (%)", "szerver", "szolgáltató", "külső IP", "eredmény link", "hiba"],
                            [[fmt_ts(r["ts"]), "igen" if r["ok"] else "nem", r["trigger"], r["download_mbps"],
                              r["upload_mbps"], r["ping_ms"], r["jitter_ms"], r["packet_loss"], r["server"], r["isp"],
                              r["external_ip"], r["result_url"], r["error"]] for r in rows])
    if what == "pings":
        rows = db.all("SELECT * FROM probes WHERE ts>=? ORDER BY ts", (since,))
        return csv_response(f"meresek-{stamp}.csv",
                            ["időpont", "típus", "cél", "sikeres", "válaszidő (ms)", "csomagvesztés (%)", "jitter (ms)",
                             "sebességteszt alatt", "részletek"],
                            [[fmt_ts(r["ts"]), r["kind"], r["target"], r["ok"], r["latency_ms"], r["loss_pct"],
                              r["jitter_ms"], r["during_speedtest"], r["detail"]] for r in rows])
    if what == "logs":
        rows = db.all("SELECT * FROM logs WHERE ts>=? ORDER BY id", (since,))
        return csv_response(f"naplo-{stamp}.csv", ["időpont", "szint", "üzenet"],
                            [[fmt_ts(r["ts"]), r["level"], r["msg"]] for r in rows])
    raise web.HTTPNotFound()


@routes.get("/report")
async def report(request):
    """Nyomtatható (PDF-be menthető) jelentés a szolgáltató felé."""
    mon = M(request)
    try:
        days = min(max(int(request.query.get("days", 7)), 1), 400)
    except ValueError:
        days = 7
    now = time.time()
    since = now - days * 86400
    s = mon.stats(since, now)
    e = html.escape
    cfg = config_dict()

    # napi bontás
    day_rows = []
    d0 = datetime.fromtimestamp(since).replace(hour=0, minute=0, second=0, microsecond=0)
    d = d0
    while d.timestamp() < now:
        a, b = d.timestamp(), (d + timedelta(days=1)).timestamp()
        ds = mon.stats(max(a, since), min(b, now))
        if ds["coverage_pct"] > 0:
            st = ds["speedtest"]
            day_rows.append(
                f"<tr><td>{d:%Y-%m-%d}</td><td>{ds['outages']}</td><td>{fmt_dur(ds['outage_seconds']) or '–'}</td>"
                f"<td>{fmt_dur(ds['degraded_seconds']) or '–'}</td><td>{ds['ip_changes']}</td>"
                f"<td>{fmt_num(st['avg_down'])}</td><td>{fmt_num(st['min_down'])}</td><td>{fmt_num(st['avg_up'])}</td>"
                f"<td>{ds['coverage_pct']:.0f}%</td></tr>")
        d += timedelta(days=1)

    evs = mon.db.all("SELECT * FROM events WHERE ts_start>=? AND kind IN ('down','lan_down','ip_change') "
                     "ORDER BY ts_start", (since,))
    ev_rows = "".join(
        f"<tr class='{e(r['kind'])}'><td>{fmt_ts(r['ts_start'])}</td><td>{fmt_ts(r['ts_end']) or 'folyamatban'}</td>"
        f"<td>{fmt_dur((r['ts_end'] or now) - r['ts_start']) if r['kind'] != 'ip_change' else '–'}</td>"
        f"<td>{e(EVENT_LABELS.get(r['kind'], r['kind']))}</td><td>{e(r['detail'] or '')}</td></tr>" for r in evs)
    deg = mon.db.one("SELECT COUNT(*) AS n FROM events WHERE ts_start>=? AND kind='degraded'", (since,))["n"]

    sts = mon.db.all("SELECT * FROM speedtests WHERE ts>=? ORDER BY ts", (since,))
    st_rows = "".join(
        f"<tr class='{'below' if r['ok'] and ((MIN_DOWN and r['download_mbps'] < MIN_DOWN) or (MIN_UP and r['upload_mbps'] < MIN_UP)) else ''}'>"
        f"<td>{fmt_ts(r['ts'])}</td><td>{fmt_num(r['download_mbps'])}</td><td>{fmt_num(r['upload_mbps'])}</td>"
        f"<td>{fmt_num(r['ping_ms'])}</td><td>{e(r['server'] or '')}</td>"
        f"<td>{('<a href=' + chr(34) + e(r['result_url']) + chr(34) + '>link</a>') if r['result_url'] else ''}</td>"
        f"<td>{e(r['error'] or '')}</td></tr>" for r in sts)

    ping_rows = "".join(
        f"<tr><td>{'router (' + e(r['target']) + ')' if r['target'] == mon.gateway else e(r['target'])}</td>"
        f"<td>{fmt_num(r['avg_ms'])}</td><td>{fmt_num(r['max_ms'])}</td><td>{fmt_num(r['jitter'])}</td>"
        f"<td>{fmt_num(r['loss'], 2)}%</td><td>{r['n']}</td></tr>" for r in s["ping"])

    st = s["speedtest"]
    contract = []
    if SUBSCRIBED_DOWN or SUBSCRIBED_UP:
        contract.append(f"Előfizetett (hirdetett) sebesség: ↓ {fmt_num(SUBSCRIBED_DOWN)} / ↑ {fmt_num(SUBSCRIBED_UP)} Mbps")
    if MIN_DOWN or MIN_UP:
        contract.append(f"Szerződés szerinti minimális sebesség: ↓ {fmt_num(MIN_DOWN)} / ↑ {fmt_num(MIN_UP)} Mbps")
    below = ""
    if (MIN_DOWN or MIN_UP) and st["n_ok"]:
        below = (f"<li>A minimális letöltési sebesség alatt: <b>{st['below_min_down'] or 0}</b> / {st['n_ok']} mérés; "
                 f"feltöltési minimum alatt: <b>{st['below_min_up'] or 0}</b> / {st['n_ok']} mérés</li>")

    body = f"""<!doctype html><html lang="hu"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Internetkapcsolat jelentés</title>
<style>
body{{font:14px/1.45 system-ui,-apple-system,Segoe UI,Roboto,sans-serif;color:#111;background:#fff;max-width:1000px;margin:24px auto;padding:0 16px}}
h1{{font-size:22px;margin:0 0 4px}} h2{{font-size:17px;margin:28px 0 8px;border-bottom:1px solid #ccc;padding-bottom:4px}}
table{{border-collapse:collapse;width:100%;font-size:12.5px}} th,td{{border:1px solid #ccc;padding:4px 6px;text-align:left;vertical-align:top}}
th{{background:#f2f2f2}} tr.down td{{background:#fde8e8}} tr.lan_down td{{background:#fff4e0}} tr.below td{{background:#fde8e8}}
.kpi{{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:8px}} .kpi div{{border:1px solid #ccc;border-radius:6px;padding:8px}}
.kpi b{{display:block;font-size:20px}}
.tw{{overflow-x:auto;-webkit-overflow-scrolling:touch}}
@media (max-width:600px){{body{{margin:12px auto;font-size:13px}} table{{font-size:11.5px}} th,td{{padding:3px 4px}} .kpi{{grid-template-columns:repeat(2,minmax(0,1fr))}} .kpi b{{font-size:17px}} h1{{font-size:19px}}}} .muted{{color:#555}} .no-print{{margin:12px 0}}
@media print{{.no-print{{display:none}} body{{margin:0}} a{{color:#111}}}}
</style></head><body>
<div class="no-print"><button onclick="print()">Nyomtatás / mentés PDF-be</button>
 Időszak: {" ".join(f'<a href="?days={x}">{x} nap</a>' for x in (1, 7, 14, 30, 90))} · <a href="/">vissza</a></div>
<h1>Internetkapcsolat mérési jelentés</h1>
<div class="muted">Időszak: {fmt_ts(since)} – {fmt_ts(now)} ({days} nap) · készült: {fmt_ts(now)}<br>
{('Helyszín: ' + e(LOCATION_NAME) + ' · ') if LOCATION_NAME else ''}Szolgáltató (a sebességteszt szerint): {e(mon.isp or 'ismeretlen')} ·
Publikus IP: {e(mon.public_ip or 'ismeretlen')}<br>{'<br>'.join(e(c) for c in contract)}</div>

<h2>Összefoglaló</h2>
<div class="kpi">
<div>Rendelkezésre állás (szolgáltatói)<b>{s['isp_availability_pct']:.3f}%</b></div>
<div>Internet-kimaradások<b>{s['outages']} db</b>{fmt_dur(s['outage_seconds'])} összesen</div>
<div>Leghosszabb kimaradás<b>{fmt_dur(s['longest_outage_seconds']) or '–'}</b></div>
<div>Romlott minőségű időszakok<b>{deg} db</b>{fmt_dur(s['degraded_seconds'])} összesen</div>
<div>Publikus IP-változás<b>{s['ip_changes']} db</b></div>
<div>Átlagos letöltés / feltöltés<b>{fmt_num(st['avg_down'])} / {fmt_num(st['avg_up'])}</b>Mbps ({st['n_ok'] or 0} mérés)</div>
</div>
<ul>
<li>Minimális mért sebesség: ↓ {fmt_num(st['min_down'])} Mbps, ↑ {fmt_num(st['min_up'])} Mbps; maximum: ↓ {fmt_num(st['max_down'])} Mbps, ↑ {fmt_num(st['max_up'])} Mbps</li>
{below}
<li>Helyi hálózati (router) hibák: {s['lan_outages']} db, {fmt_dur(s['lan_outage_seconds']) or '0 mp'} – ezek <i>nem</i> számítanak bele a szolgáltatói rendelkezésre állásba.</li>
<li>Mérési lefedettség: {s['coverage_pct']:.1f}% (a figyelő ennyi ideig futott a vizsgált időszakban, {fmt_ts(s['monitored_since'])} óta)</li>
</ul>

<h2>Módszer</h2>
<p class="muted">A mérőprogram {CHECK_INTERVAL} másodpercenként {PING_COUNT}-{PING_COUNT} ICMP ping csomagot küld a következő
internetes célokra: {e(', '.join(PING_TARGETS))}, valamint a helyi routerre ({e(mon.gateway or 'ismeretlen')}); emellett DNS-feloldást
({e(DNS_TEST_HOST)}) és HTTP-lekérést ({e(HTTP_TEST_URL)}) végez. <b>Internet-kimaradásnak</b> az számít, ha egyik internetes cél sem
válaszol és a HTTP-lekérés is sikertelen, miközben a router elérhető (vagyis a hiba nem a helyi hálózatban van).
<b>Romlott minőség</b>: legalább {DEGRADED_AFTER} egymást követő ciklusban {LOSS_WARN_PCT:g}% feletti átlagos csomagvesztés,
{LATENCY_WARN_MS:g} ms feletti átlagos válaszidő, vagy DNS/HTTP-hiba. A sebességtesztek
{f'{SPEEDTEST_INTERVAL_MIN} percenként' if SPEEDTEST_INTERVAL_MIN > 0 else 'kézi indítással'} futnak (Speedtest.net),
a sebességteszt alatti ping-értékek a minőségi statisztikából ki vannak zárva.</p>

<h2>Napi bontás</h2>
<div class=tw><table><tr><th>Nap</th><th>Kimaradás</th><th>Kiesett idő</th><th>Romlott idő</th><th>IP-váltás</th><th>Átl. ↓ Mbps</th><th>Min ↓ Mbps</th><th>Átl. ↑ Mbps</th><th>Lefedettség</th></tr>
{''.join(day_rows) or '<tr><td colspan=9>nincs adat</td></tr>'}</table></div>

<h2>Ping-statisztika (célonként)</h2>
<div class=tw><table><tr><th>Cél</th><th>Átl. válaszidő (ms)</th><th>Max (ms)</th><th>Jitter (ms)</th><th>Csomagvesztés</th><th>Mérések</th></tr>
{ping_rows or '<tr><td colspan=6>nincs adat</td></tr>'}</table></div>

<h2>Kimaradások és IP-változások ({len(evs)} db)</h2>
<div class=tw><table><tr><th>Kezdete</th><th>Vége</th><th>Időtartam</th><th>Típus</th><th>Részletek</th></tr>
{ev_rows or '<tr><td colspan=5>nem volt kimaradás</td></tr>'}</table></div>

<h2>Sebességtesztek ({len(sts)} db)</h2>
<div class=tw><table><tr><th>Időpont</th><th>↓ Mbps</th><th>↑ Mbps</th><th>Ping (ms)</th><th>Szerver</th><th>Eredmény</th><th>Hiba</th></tr>
{st_rows or '<tr><td colspan=7>nincs mérés</td></tr>'}</table></div>
<p class="muted">A részletes nyers adatok CSV-ben exportálhatók: /export/pings.csv, /export/events.csv, /export/speedtests.csv, /export/logs.csv</p>
</body></html>"""
    return web.Response(text=body, content_type="text/html")


def fmt_num(v, nd=1):
    if v is None:
        return "–"
    return f"{v:.{nd}f}"


@routes.get("/healthz")
async def healthz(request):
    mon = M(request)
    fresh = mon.last_cycle_ts and time.time() - mon.last_cycle_ts < CHECK_INTERVAL * 6
    return web.json_response({"ok": bool(fresh)}, status=200 if fresh else 503)


AUTH_FREE = {"/healthz"}  # a Docker healthcheck jelszó nélkül éri el


def check_auth(header):
    if not header or not header.startswith("Basic "):
        return False
    try:
        user, _, pw = base64.b64decode(header[6:]).decode("utf-8").partition(":")
    except (binascii.Error, UnicodeDecodeError):
        return False
    # konstans idejű összehasonlítás
    ok_user = hmac.compare_digest(user.encode(), WEB_USER.encode())
    ok_pw = hmac.compare_digest(pw.encode(), WEB_PASSWORD.encode())
    return ok_user and ok_pw


@web.middleware
async def auth_middleware(request, handler):
    if WEB_PASSWORD and request.path not in AUTH_FREE:
        if not check_auth(request.headers.get("Authorization")):
            if request.headers.get("Authorization"):
                log.warning("Sikertelen bejelentkezési kísérlet innen: %s", request.remote)
                await asyncio.sleep(1)  # lassítja a jelszópróbálgatást
            return web.Response(status=401, text="Bejelentkezés szükséges",
                                headers={"WWW-Authenticate": 'Basic realm="NetMon", charset="UTF-8"'})
    return await handler(request)


async def on_startup(app):
    await app["monitor"].start()


async def on_cleanup(app):
    await app["monitor"].stop()


def main():
    mon = Monitor()
    setup_logging(mon)
    app = web.Application(middlewares=[auth_middleware])
    app["monitor"] = mon
    if WEB_PASSWORD:
        log.info("Webes jelszóvédelem bekapcsolva (felhasználó: %s).", WEB_USER)
    else:
        log.warning("A webes felület JELSZÓ NÉLKÜL érhető el (WEB_PASSWORD nincs beállítva).")
    app.add_routes(routes)
    app.router.add_static("/static", STATIC_DIR)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    web.run_app(app, port=PORT, print=None, access_log=None)


if __name__ == "__main__":
    main()

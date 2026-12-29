#!/usr/bin/env python3
"""JYSK-Bestandstracker: Filialen im Umkreis + Onlinelager, NTFY-Alarm, lokales Dashboard.

Start:      python3 tracker.py
Testalarm:  python3 tracker.py --test-push
Einmalig:   python3 tracker.py --once ORDNER   (für GitHub Actions, Stand liegt in ORDNER)
Nur Python-Standardbibliothek. Einstellungen: config.json (wird beim ersten Start angelegt).
"""
import gzip, json, math, os, random, secrets, sqlite3, sys, threading, time
import urllib.error, urllib.parse, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEFAULTS = {
    "article_id": "3620179",
    "product_name": "Esszimmerstuhl BREUM",
    "product_url": "https://jysk.de/esszimmer/esszimmerstuhle/esszimmerstuhl-breum-white-stoff-naturl-eichenfarbe",
    "center": [52.52, 13.405],      # Berlin Mitte
    "radius_km": 100,
    "zip": "10115",                 # bestimmt das zuständige Onlinelager
    "online_min_qty": 2,            # online nur paarweise bestellbar
    "interval_seconds": 120,
    "ntfy_server": "https://ntfy.sh",
    "ntfy_topic": "",
    "port": 8787,
}
MARKETS = {"DE": ("https://jysk.de", 1023), "PL": ("https://jysk.pl", 1005)}
OUTAGE_SECONDS = 1800
STORE_KEYS = ("state", "sources", "last_poll", "meta", "meta_at")


def load_config():
    path = HERE / "config.json"
    cfg = {**DEFAULTS, **(json.loads(path.read_text()) if path.exists() else {})}
    if os.environ.get("NTFY_TOPIC"):
        cfg["ntfy_topic"] = os.environ["NTFY_TOPIC"]
    if "--once" in sys.argv:
        cfg["interval_seconds"] = 300
        if not cfg["ntfy_topic"]:
            sys.exit("NTFY_TOPIC fehlt")
    if not cfg["ntfy_topic"]:
        cfg["ntfy_topic"] = "stuhl-" + secrets.token_hex(8)
        path.write_text(json.dumps(cfg, indent=2, ensure_ascii=False) + "\n")
        path.chmod(0o600)
    return cfg


def get_json(url):
    req = urllib.request.Request(url, headers={
        "User-Agent": "stock-tracker/1.0", "Accept": "application/json",
        "Accept-Encoding": "gzip", "X-DEST": "ATPSERVICE"})
    with urllib.request.urlopen(req, timeout=30) as r:
        body = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            body = gzip.decompress(body)
    return json.loads(body)


def distance(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (*a, *b))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 12742 * math.asin(math.sqrt(h))


def de_date(iso):
    return ".".join(reversed(iso.split("-"))) if iso else None


# ---------- Datenquellen ----------

def fetch_shops(cfg, market):
    base, org = MARKETS[market]
    out = {}
    for s in get_json(f"{base}/websapapi/shops/jsonshops/{org}")["shops"]:
        if not (s.get("active") and s.get("latitude") and s.get("longitude")):
            continue
        km = distance(cfg["center"], (s["latitude"], s["longitude"]))
        if km <= cfg["radius_km"]:
            street = " ".join(filter(None, (s.get("street"), s.get("houseNum1") or s.get("houseNo"))))
            out[s["werks"]] = {
                "name": s["city"], "address": f"{street}, {s['postCode']} {s['city']}",
                "phone": s.get("storePhone") or "", "km": round(km), "market": market}
    if not out and market == "DE":
        raise ValueError("Filialliste leer")
    return out


def fetch_stores(cfg, market, shops):
    if not shops:
        return {}
    base, org = MARKETS[market]
    q = urllib.parse.urlencode({"storeIds": ",".join(shops), "includeNegative": "true"}, safe=",")
    data = get_json(f"{base}/websapapi/api/v2/atp/stores/{org}/{cfg['article_id']}?{q}")
    found = {k: v for k, v in data.items() if k in shops and isinstance(v, dict) and v.get("storeAtp")}
    if not found:
        raise ValueError("Bestandsantwort ohne Filialen")
    return {f"store:{k}": {**info, "kind": "store",
                           "qty": int(found[k]["storeAtp"]["quantity"] or 0) if k in found else 0,
                           "on_display": bool(found.get(k, {}).get("onDisplay"))}
            for k, info in shops.items()}


def fetch_dcs(cfg):
    base, org = MARKETS["DE"]
    own = get_json(f"{base}/dc/v1/determination?salesOrg={org}&areaType=ZIP_CODE&areaValue={cfg['zip']}")["dc"]
    ids = [d["dc"] for d in get_json(f"{base}/dc/v1/supplying?salesOrg={org}")["dcs"]]
    return {"own": own, "ids": sorted(set(ids) | {own})}


def fetch_online(cfg, dcs):
    base, org = MARKETS["DE"]
    rows = get_json(f"{base}/websapapi/api/v2/atp/dc/{','.join(dcs['ids'])}"
                    f"?salesOrganisationId={org}&articleIds={cfg['article_id']}")
    out = {}
    for r in rows:
        dc, nxt = r["siteId"], (r.get("nextDcAtp") or [{}])[0]
        own = dc == dcs["own"]
        out[f"online:{dc}"] = {
            "kind": "online" if own else "online_other", "qty": int(r["dcAtp"]["quantity"] or 0),
            "name": "Online (Lieferung Berlin)" if own else f"Online, Lager {dc} (andere Region)",
            "dc": dc, "next_date": nxt.get("availabilityDate"), "next_qty": nxt.get("inTransit")}
    if f"online:{dcs['own']}" not in out:
        raise ValueError("Bestand des Berliner Lagers fehlt")
    return out


# ---------- Zustand, Ereignisse, Push ----------

class Tracker:
    def __init__(self, cfg, db_path):
        self.cfg, self.lock = cfg, threading.RLock()
        self.db = sqlite3.connect(db_path, check_same_thread=False)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, ts INT, type TEXT, title TEXT, detail TEXT);
            CREATE TABLE IF NOT EXISTS outbox(id INTEGER PRIMARY KEY, payload TEXT);
            CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);""")
        self.state = self.kv("state") or {}
        self.sources = self.kv("sources") or {}
        self.last_poll = self.kv("last_poll")
        self.meta, self.meta_at = self.kv("meta") or {}, self.kv("meta_at") or {}

    def kv(self, k):
        row = self.db.execute("SELECT v FROM kv WHERE k=?", (k,)).fetchone()
        return json.loads(row[0]) if row else None

    def save(self):
        for k in STORE_KEYS:
            self.db.execute("REPLACE INTO kv VALUES(?,?)", (k, json.dumps(getattr(self, k))))
        self.db.commit()

    def event(self, type_, title, detail=""):
        self.db.execute("INSERT INTO events(ts,type,title,detail) VALUES(?,?,?,?)",
                        (int(time.time()), type_, title, detail))

    def push(self, title, message, priority=3, tags=()):
        self.db.execute("INSERT INTO outbox(payload) VALUES(?)", (json.dumps({
            "title": title, "message": message, "priority": priority,
            "tags": list(tags), "click": self.cfg["product_url"]}),))

    def flush(self):
        """Verschickt offene Pushes; was fehlschlägt, bleibt für den nächsten Versuch liegen."""
        with self.lock:
            rows = self.db.execute("SELECT id,payload FROM outbox ORDER BY id").fetchall()
        for id_, payload in rows:
            try:
                # Thema erst beim Versand einsetzen: der gespeicherte Stand kann öffentlich sein
                payload = json.dumps({**json.loads(payload), "topic": self.cfg["ntfy_topic"]})
                req = urllib.request.Request(self.cfg["ntfy_server"], payload.encode(),
                                             {"Content-Type": "application/json"})
                urllib.request.urlopen(req, timeout=20).read()
            except Exception as e:
                print("NTFY fehlgeschlagen, neuer Versuch folgt:", e, flush=True)
                return False
            with self.lock:
                self.db.execute("DELETE FROM outbox WHERE id=?", (id_,))
                self.db.commit()
        return True

    def available(self, loc):
        return loc["qty"] >= (1 if loc["kind"] == "store" else self.cfg["online_min_qty"])

    def label(self, loc):
        if loc["kind"] == "store":
            return f"{loc['address']} ({loc['km']} km): {loc['qty']} Stück"
        return f"{loc['name']}: {loc['qty']} Stück"

    def apply(self, source, snapshot):
        """Vergleicht einen Abruf mit dem letzten Stand und erzeugt Ereignisse und Pushes."""
        with self.lock:
            first = source not in self.state
            old = self.state.get(source, {})
            now, new, alerts = int(time.time()), {}, []
            for key, loc in snapshot.items():
                prev = old.get(key)
                loc["avail"] = self.available(loc)
                loc["since"] = prev["since"] if prev and prev["avail"] == loc["avail"] else now
                loc["miss"] = 0
                if prev and prev["avail"] and not loc["avail"] and prev.get("miss", 0) < 1:
                    # Ausverkauf erst nach zwei Abrufen glauben, sonst gibt ein Aussetzer Fehlalarme
                    new[key] = {**prev, "miss": 1}
                    continue
                new[key] = loc
                was = bool(prev and prev["avail"])
                if loc["avail"] and not was:
                    if loc["kind"] != "online_other":
                        alerts.append(loc)
                    if not first:
                        self.event("available", f"{loc['name']}: wieder verfügbar", self.label(loc))
                elif was and not loc["avail"]:
                    self.event("soldout", f"{loc['name']}: ausverkauft", loc.get("address", ""))
                elif was and loc["kind"] == "store" and loc["qty"] != prev["qty"]:
                    self.event("change", f"{loc['name']}: {prev['qty']} → {loc['qty']} Stück", loc["address"])
                if prev and loc["kind"] == "online" and loc["next_date"] != prev.get("next_date"):
                    self.event("change", "Online: Liefertermin geändert",
                               f"{de_date(prev.get('next_date')) or 'keiner'} → {de_date(loc['next_date']) or 'keiner'}")
            self.state[source] = new
            alerts.sort(key=lambda l: (l["kind"] == "store", l.get("km", 0)))
            lines = "\n".join(self.label(l) for l in alerts)
            if first:
                self.event("info", f"Überwachung gestartet: {self.source_name(source)}",
                           lines or "Aktuell nichts verfügbar")
            if alerts:
                online = any(l["kind"] == "online" for l in alerts)
                where = "online" if online else alerts[0]["name"] if len(alerts) == 1 else f"in {len(alerts)} Filialen"
                self.push(f"❗❗❗ STUHL VERFÜGBAR: {where} ❗❗❗",
                          f"❗ {self.cfg['product_name']} ist da ❗\n\n" + "\n".join(f"❗ {self.label(l)}" for l in alerts),
                          4 if first else 5)
            self.save()

    @staticmethod
    def source_name(source):
        return {"online": "Onlineshop", "DE": "Filialen Deutschland", "PL": "Filialen Polen"}[source]

    def result(self, source, error=None):
        with self.lock:
            now = int(time.time())
            s = self.sources.setdefault(source, {"last_ok": None, "fail_since": None, "fails": 0,
                                                 "error": None, "alerted": False})
            name = self.source_name(source)
            if error is None:
                if s["alerted"]:
                    self.event("info", f"{name}: Abruf funktioniert wieder")
                    self.push("Tracker läuft wieder", name)
                s.update(last_ok=now, fail_since=None, fails=0, error=None, alerted=False)
            else:
                s.update(fail_since=s["fail_since"] or now, fails=s["fails"] + 1, error=str(error)[:200])
                if not s["alerted"] and s["fails"] >= 5 and now - s["fail_since"] >= OUTAGE_SECONDS:
                    s["alerted"] = True
                    self.event("error", f"{name}: keine Daten", s["error"])
                    self.push("Tracker bekommt keine Daten", f"{name}: {s['error']}", 4, ("warning",))
            self.save()

    # ---------- Ablauf ----------

    def cached(self, key, fn):
        """Filialliste und Lagerzuordnung ändern sich selten: einmal täglich neu laden."""
        if time.time() - self.meta_at.get(key, 0) > 86400:
            try:
                self.meta[key] = fn()
                self.meta_at[key] = time.time()
            except Exception:
                if key not in self.meta:
                    raise
        return self.meta[key]

    def poll(self):
        cfg, ok = self.cfg, True
        jobs = {
            "online": lambda: fetch_online(cfg, self.cached("dcs", lambda: fetch_dcs(cfg))),
            "DE": lambda: fetch_stores(cfg, "DE", self.cached("DE", lambda: fetch_shops(cfg, "DE"))),
            "PL": lambda: fetch_stores(cfg, "PL", self.cached("PL", lambda: fetch_shops(cfg, "PL"))),
        }
        for source, job in jobs.items():
            try:
                self.apply(source, job())
                self.result(source)
            except Exception as e:
                ok = False
                print(f"{source}: {e!r}", flush=True)
                self.result(source, e)
            self.flush()
        with self.lock:
            self.last_poll = int(time.time())
            self.save()
        return ok

    def run(self):
        base, fails = self.cfg["interval_seconds"], 0
        while True:
            try:
                fails = 0 if self.poll() else fails + 1
            except Exception as e:
                fails += 1
                print("Abruf fehlgeschlagen:", repr(e), flush=True)
            # Bei Fehlern seltener anfragen (höchstens 15 Minuten Pause)
            time.sleep(min(base * 2 ** max(0, fails - 1), 900) * random.uniform(0.95, 1.05))

    def export(self, folder):
        """Schreibt den Stand als JSON (öffentlich lesbar, daher ohne NTFY-Thema)."""
        with self.lock:
            store = {k: getattr(self, k) for k in STORE_KEYS}
            store["events"] = self.db.execute("SELECT * FROM events ORDER BY id DESC LIMIT 2000").fetchall()[::-1]
            store["outbox"] = self.db.execute("SELECT * FROM outbox").fetchall()
            status = {**self.snapshot(), "ntfy": None}
        for name, data in (("store.json", store), ("status.json", status)):
            (Path(folder) / name).write_text(json.dumps(data, ensure_ascii=False, indent=1) + "\n")

    def restore(self, folder):
        path = Path(folder) / "store.json"
        if not path.exists():
            return
        store = json.loads(path.read_text())
        for k in STORE_KEYS:
            setattr(self, k, store[k])
        self.db.executemany("INSERT INTO events VALUES(?,?,?,?,?)", store["events"])
        self.db.executemany("INSERT INTO outbox VALUES(?,?)", store["outbox"])
        self.save()

    def snapshot(self):
        with self.lock:
            locs = [dict(l, id=k) for src in self.state.values() for k, l in src.items()]
            events = self.db.execute("SELECT id,ts,type,title,detail FROM events ORDER BY id DESC LIMIT 300").fetchall()
            pending = self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
            return {
                "product": self.cfg["product_name"], "url": self.cfg["product_url"],
                "radius": self.cfg["radius_km"], "interval": self.cfg["interval_seconds"],
                "ntfy": f"{self.cfg['ntfy_server'].rstrip('/')}/{self.cfg['ntfy_topic']}",
                "last_poll": self.last_poll, "now": int(time.time()), "pending_push": pending,
                "sources": [dict(v, name=self.source_name(k)) for k, v in self.sources.items()],
                "locations": locs,
                "events": [dict(zip(("id", "ts", "type", "title", "detail"), e)) for e in events]}


def make_handler(tracker):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            # Host prüfen, damit fremde Webseiten nicht per DNS-Rebinding mitlesen
            if (self.headers.get("Host") or "").rsplit(":", 1)[0] not in ("localhost", "127.0.0.1"):
                return self.send_error(403)
            if self.path == "/api/status":
                body, ctype = json.dumps(tracker.snapshot()).encode(), "application/json"
            elif self.path == "/":
                body, ctype = (HERE / "docs" / "index.html").read_bytes(), "text/html; charset=utf-8"
            else:
                return self.send_error(404)
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass
    return Handler


def main():
    os.umask(0o077)
    cfg = load_config()
    if "--test-push" in sys.argv:
        t = Tracker(cfg, ":memory:")
        # Erfundener Wareneingang durch dieselbe Logik wie ein echter Alarm, deutlich als Test markiert
        shop = {"kind": "store", "name": "Berlin Mitte", "address": "Rathausstraße 5, 10178 Berlin Mitte", "km": 0}
        for qty in (0, 4):
            t.apply("DE", {"store:test": {**shop, "qty": qty}})
        id_, payload = t.db.execute("SELECT id,payload FROM outbox").fetchone()
        p = json.loads(payload)
        p["title"] = "Testbenachrichtigung: " + p["title"]
        p["message"] = "Testbenachrichtigung, kein echter Bestand!\n\n" + p["message"]
        t.db.execute("UPDATE outbox SET payload=? WHERE id=?", (json.dumps(p), id_))
        sys.exit(0 if t.flush() else 1)
    if "--once" in sys.argv:
        folder = sys.argv[sys.argv.index("--once") + 1]
        t = Tracker(cfg, ":memory:")
        t.restore(folder)
        t.poll()
        t.export(folder)
        print("Verfügbar:", [l["name"] for src in t.state.values() for l in src.values() if l["avail"]])
        return
    # Port zuerst belegen: verhindert, dass zwei Tracker parallel laufen
    server = ThreadingHTTPServer(("127.0.0.1", cfg["port"]), make_handler(None))
    tracker = Tracker(cfg, HERE / "tracker.db")
    server.RequestHandlerClass = make_handler(tracker)
    threading.Thread(target=tracker.run, daemon=True).start()
    print(f"Dashboard: http://localhost:{cfg['port']}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()

import http.server
import socketserver
import json
import sqlite3
import os
import math
import re
import csv
import io
import secrets
import smtplib
import threading
import urllib.parse
from email.message import EmailMessage
from datetime import datetime
from urllib.parse import urlparse, parse_qs, quote
from urllib.request import urlopen, Request, build_opener, HTTPCookieProcessor
from http.cookiejar import CookieJar

try:
    import firebase_admin
    from firebase_admin import credentials, firestore
    HAS_FIREBASE_SDK = True
except ImportError:
    firebase_admin = None
    credentials = None
    firestore = None
    HAS_FIREBASE_SDK = False

PORT = int(os.environ.get("PORT", "8080"))
DB_FILE = os.environ.get("DB_FILE", "gccup2027.db")
MAX_SPOTS_PER_BRACKET = 48

# Default Tournament Dates (Editable live in Admin without changing code)
DEFAULT_EVENT_START_ISO = "2027-05-22T09:00:00+10:00"
DEFAULT_REG_OPEN_ISO = "2027-04-16T09:00:00+10:00"
DEFAULT_REG_CLOSE_ISO = "2027-05-15T23:59:59+10:00"

EARLY_ACCESS_CODE = "ya-mum"
ADMIN_BYPASS_CODE = "gctta01"

# Locked Admin Accounts (profile names cannot be edited)
ADMIN_ACCOUNTS = {
    "jfens7": {"password": "228415", "profile_name": "Jakob Fensom"},
    "gctta": {"password": "001967", "profile_name": "Lukas Kozak"},
}

# Google Sheets Backup Web App URL & Deployment ID
GOOGLE_SHEETS_WEBHOOK_URL = os.environ.get(
    "GOOGLE_SHEETS_WEBHOOK_URL",
    "https://script.google.com/macros/s/AKfycbxdyUPlYdLj7xPXMOqq91zKjsiULejWtwDVUXIgqA0kor9JpR7I93LRPRZtpeQvAbtLyQ/exec",
)
GOOGLE_SHEETS_DEPLOYMENT_ID = os.environ.get(
    "GOOGLE_SHEETS_DEPLOYMENT_ID",
    "AKfycbxdyUPlYdLj7xPXMOqq91zKjsiULejWtwDVUXIgqA0kor9JpR7I93LRPRZtpeQvAbtLyQ",
)

# Optional Stripe Secret Key
STRIPE_SECRET_KEY = os.environ.get("STRIPE_SECRET_KEY", "")

# Optional SMTP Email Settings
SMTP_HOST = os.environ.get("SMTP_HOST", "")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "587"))
SMTP_USER = os.environ.get("SMTP_USER", "")
SMTP_PASS = os.environ.get("SMTP_PASS", "")
SMTP_FROM = os.environ.get("SMTP_FROM", "noreply@gctta.org.au")

TTA_LOGIN_USER = os.environ.get("TTA_LOGIN_USER", "")
TTA_LOGIN_PASS = os.environ.get("TTA_LOGIN_PASS", "")
TTA_BASE_URL = os.environ.get("TTA_BASE_URL", "https://www.tabletennis.org.au")
RC_LIST_URL = os.environ.get("RC_LIST_URL", "https://www.ratingscentral.com/PlayerList.php")

_sync_lock = threading.Lock()
_auto_sync_done = False
_firestore_client = None
_firestore_init_attempted = False


class ThreadedTCPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


def now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def normalize_name(name: str) -> str:
    return re.sub(r"\s+", " ", (name or "").strip().lower())


def assign_bracket(rating: int) -> str:
    if rating < 1001:
        return "Under 1001 (Ineligible)"
    if 1001 <= rating <= 1400:
        return "1001 to 1400"
    return "Over 1000"


def generate_unique_code(conn) -> str:
    alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
    while True:
        code = "GC-" + "".join(secrets.choice(alphabet) for _ in range(6))
        exists = conn.execute("SELECT 1 FROM registrations WHERE unique_code = ?", (code,)).fetchone()
        if not exists:
            return code


def validate_audit_reason(reason: str) -> bool:
    words = [w for w in re.split(r"\s+", (reason or "").strip()) if re.search(r"[A-Za-z0-9]", w)]
    return len(words) >= 4


def get_firestore():
    """Lazily initializes and returns the Cloud Firestore client if credentials are available."""
    global _firestore_client, _firestore_init_attempted
    if _firestore_client is not None:
        return _firestore_client
    if _firestore_init_attempted or not HAS_FIREBASE_SDK:
        return None

    _firestore_init_attempted = True
    try:
        if not firebase_admin._apps:
            raw_json = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON", "").strip()
            key_path = os.environ.get("FIREBASE_CRED_PATH", "serviceAccountKey.json")
            if raw_json:
                cred = credentials.Certificate(json.loads(raw_json))
            elif os.path.exists(key_path):
                cred = credentials.Certificate(key_path)
            else:
                cred = credentials.ApplicationDefault()
            firebase_admin.initialize_app(cred)
        _firestore_client = firestore.client()
        return _firestore_client
    except Exception:
        return None


def firestore_set_doc(collection: str, doc_id: str, data: dict):
    def _worker():
        db = get_firestore()
        if db is None:
            return
        try:
            db.collection(collection).document(str(doc_id)).set(data, merge=True)
        except Exception:
            pass

    threading.Thread(target=_worker, daemon=True).start()


def firestore_delete_doc(collection: str, doc_id: str):
    def _worker():
        db = get_firestore()
        if db is None:
            return
        try:
            db.collection(collection).document(str(doc_id)).delete()
        except Exception:
            pass

    threading.Thread(target=_worker, daemon=True).start()


def init_db():
    db_dir = os.path.dirname(DB_FILE)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
    ''')
    defaults = [
        ("entry_fee", "65.00"),
        ("prize_pool", "2000"),
        ("event_start_iso", DEFAULT_EVENT_START_ISO),
        ("reg_open_iso", DEFAULT_REG_OPEN_ISO),
        ("reg_close_iso", DEFAULT_REG_CLOSE_ISO),
    ]
    for k, v in defaults:
        c.execute("INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)", (k, v))

    c.execute('''
        CREATE TABLE IF NOT EXISTS registrations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            unique_code TEXT UNIQUE NOT NULL,
            national_id TEXT DEFAULT '',
            first_name TEXT NOT NULL,
            last_name TEXT NOT NULL,
            full_name TEXT NOT NULL,
            norm_name TEXT NOT NULL,
            email TEXT NOT NULL,
            phone TEXT NOT NULL,
            dob TEXT NOT NULL,
            gender TEXT DEFAULT '',
            club TEXT DEFAULT '',
            tta_id TEXT DEFAULT '',
            rc_id TEXT DEFAULT '',
            rating INTEGER DEFAULT 0,
            division TEXT NOT NULL,
            fee REAL DEFAULT 65.0,
            paid INTEGER DEFAULT 0,
            is_test_entry INTEGER DEFAULT 0,
            payment_method TEXT DEFAULT '',
            status TEXT DEFAULT 'CONFIRMED',
            rc_verified INTEGER DEFAULT 0,
            rc_profile_info TEXT DEFAULT '',
            admin_rc_notes TEXT DEFAULT '',
            created_at TEXT,
            updated_at TEXT
        )
    ''')

    existing_cols = {row[1] for row in c.execute("PRAGMA table_info(registrations)").fetchall()}
    migrations = {
        "unique_code": "ALTER TABLE registrations ADD COLUMN unique_code TEXT DEFAULT ''",
        "national_id": "ALTER TABLE registrations ADD COLUMN national_id TEXT DEFAULT ''",
        "first_name": "ALTER TABLE registrations ADD COLUMN first_name TEXT DEFAULT ''",
        "last_name": "ALTER TABLE registrations ADD COLUMN last_name TEXT DEFAULT ''",
        "norm_name": "ALTER TABLE registrations ADD COLUMN norm_name TEXT DEFAULT ''",
        "gender": "ALTER TABLE registrations ADD COLUMN gender TEXT DEFAULT ''",
        "rc_id": "ALTER TABLE registrations ADD COLUMN rc_id TEXT DEFAULT ''",
        "is_test_entry": "ALTER TABLE registrations ADD COLUMN is_test_entry INTEGER DEFAULT 0",
        "payment_method": "ALTER TABLE registrations ADD COLUMN payment_method TEXT DEFAULT ''",
        "status": "ALTER TABLE registrations ADD COLUMN status TEXT DEFAULT 'CONFIRMED'",
        "rc_verified": "ALTER TABLE registrations ADD COLUMN rc_verified INTEGER DEFAULT 0",
        "rc_profile_info": "ALTER TABLE registrations ADD COLUMN rc_profile_info TEXT DEFAULT ''",
        "admin_rc_notes": "ALTER TABLE registrations ADD COLUMN admin_rc_notes TEXT DEFAULT ''",
        "updated_at": "ALTER TABLE registrations ADD COLUMN updated_at TEXT DEFAULT ''",
    }
    for col_name, alter_sql in migrations.items():
        if col_name not in existing_cols:
            try:
                c.execute(alter_sql)
            except sqlite3.OperationalError:
                pass

    c.execute('''
        CREATE TABLE IF NOT EXISTS audit_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            admin_username TEXT NOT NULL,
            admin_name TEXT NOT NULL,
            action TEXT NOT NULL,
            target_player TEXT DEFAULT '',
            target_code TEXT DEFAULT '',
            reason TEXT NOT NULL,
            timestamp TEXT NOT NULL
        )
    ''')
    c.execute('''
        CREATE TABLE IF NOT EXISTS rc_players (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rc_id TEXT DEFAULT '',
            full_name TEXT NOT NULL,
            norm_name TEXT NOT NULL,
            rating INTEGER NOT NULL,
            club TEXT DEFAULT '',
            state TEXT DEFAULT '',
            updated_at TEXT
        )
    ''')
    c.execute('''
        CREATE TABLE IF NOT EXISTS sync_state (
            key TEXT PRIMARY KEY,
            value TEXT
        )
    ''')
    c.execute('''
        CREATE TABLE IF NOT EXISTS matches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            division TEXT NOT NULL,
            format_type TEXT DEFAULT 'groups_6',
            stage TEXT DEFAULT 'group',
            group_label TEXT DEFAULT '',
            round_num INTEGER NOT NULL,
            match_num INTEGER NOT NULL,
            player1_id INTEGER,
            player1_name TEXT,
            player1_rating INTEGER,
            player2_id INTEGER,
            player2_name TEXT,
            player2_rating INTEGER,
            score1 INTEGER DEFAULT 0,
            score2 INTEGER DEFAULT 0,
            set_scores TEXT DEFAULT '',
            winner_id INTEGER,
            status TEXT DEFAULT 'scheduled'
        )
    ''')
    conn.commit()
    conn.close()


def get_all_settings(conn=None) -> dict:
    close_after = False
    if conn is None:
        conn = sqlite3.connect(DB_FILE)
        close_after = True
    rows = conn.execute("SELECT key, value FROM settings").fetchall()
    if close_after:
        conn.close()
    cfg = {r[0]: r[1] for r in rows}
    return {
        "entry_fee": float(cfg.get("entry_fee", "65.00")),
        "prize_pool": float(cfg.get("prize_pool", "2000")),
        "event_start_iso": cfg.get("event_start_iso", DEFAULT_EVENT_START_ISO),
        "reg_open_iso": cfg.get("reg_open_iso", DEFAULT_REG_OPEN_ISO),
        "reg_close_iso": cfg.get("reg_close_iso", DEFAULT_REG_CLOSE_ISO),
    }


def is_before_reg_open(cfg: dict) -> bool:
    try:
        open_dt = datetime.fromisoformat(cfg["reg_open_iso"])
        now_dt = datetime.now(open_dt.tzinfo) if open_dt.tzinfo else datetime.now()
        return now_dt < open_dt
    except Exception:
        return False


def is_after_reg_close(cfg: dict) -> bool:
    try:
        close_dt = datetime.fromisoformat(cfg["reg_close_iso"])
        now_dt = datetime.now(close_dt.tzinfo) if close_dt.tzinfo else datetime.now()
        return now_dt >= close_dt
    except Exception:
        return False


def push_to_google_sheets(sheet_tab: str, payload: dict):
    if not GOOGLE_SHEETS_WEBHOOK_URL:
        return

    def _worker():
        try:
            body = json.dumps({
                "deployment_id": GOOGLE_SHEETS_DEPLOYMENT_ID,
                "tab": sheet_tab,
                "timestamp": now_str(),
                "data": payload,
            }).encode("utf-8")
            req = Request(
                GOOGLE_SHEETS_WEBHOOK_URL,
                data=body,
                headers={
                    "Content-Type": "application/json",
                    "User-Agent": "GC-CUP-2027-Backup/1.0",
                },
            )
            urlopen(req, timeout=6).read()
        except Exception:
            pass

    threading.Thread(target=_worker, daemon=True).start()


def send_confirmation_email(reg: dict):
    if not SMTP_HOST or not reg.get("email"):
        return

    def _worker():
        try:
            msg = EmailMessage()
            tag = " [EARLY-ACCESS TEST]" if reg.get("is_test_entry") else ""
            msg["Subject"] = f"Gold Coast Cup 2027 Registration ({reg['unique_code']}){tag}"
            msg["From"] = SMTP_FROM
            msg["To"] = reg["email"]
            pay_status = "PAID — Spot Locked In" if reg.get("paid") else "UNPAID — Pay online using your unique code while spots remain"
            if reg.get("is_test_entry"):
                pay_status = "PAID ($0.00 Early-Access Test — Does not occupy real spot)"
            msg.set_content(
                f"Hi {reg['first_name']},\n\n"
                f"Thanks for registering for the Gold Coast Cup 2027!\n\n"
                f"Your Unique Profile Code: {reg['unique_code']}\n"
                f"Assigned Bracket: {reg['division']}\n"
                f"Entry Fee Charged: ${float(reg['fee']):.2f}\n"
                f"Payment Status: {pay_status}\n"
                f"Registration Status: {reg['status']}\n\n"
                f"Gold Coast Table Tennis Association"
            )
            with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=6) as server:
                server.starttls()
                if SMTP_USER and SMTP_PASS:
                    server.login(SMTP_USER, SMTP_PASS)
                server.send_message(msg)
        except Exception:
            pass

    threading.Thread(target=_worker, daemon=True).start()


def record_audit_log(conn, admin_user: dict, action: str, target_player: str, target_code: str, reason: str):
    ts = now_str()
    conn.execute('''
        INSERT INTO audit_logs (admin_username, admin_name, action, target_player, target_code, reason, timestamp)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    ''', (admin_user["username"], admin_user["profile_name"], action, target_player, target_code, reason.strip(), ts))

    audit_record = {
        "admin_username": admin_user["username"],
        "admin_name": admin_user["profile_name"],
        "action": action,
        "target_player": target_player,
        "target_code": target_code,
        "reason": reason.strip(),
        "timestamp": ts,
    }
    doc_key = f"{ts.replace(' ', '_').replace(':', '-')}_{secrets.token_hex(3)}"
    firestore_set_doc("audit_logs", doc_key, audit_record)
    push_to_google_sheets("AuditLogs", audit_record)


def set_sync_meta(key: str, value: str):
    conn = sqlite3.connect(DB_FILE)
    conn.execute("INSERT OR REPLACE INTO sync_state (key, value) VALUES (?, ?)", (key, value))
    conn.commit()
    conn.close()


def get_sync_meta():
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    rows = conn.execute("SELECT key, value FROM sync_state").fetchall()
    conn.close()
    meta = {r["key"]: r["value"] for r in rows}
    meta["firestore_connected"] = get_firestore() is not None
    return meta


def download_ratingscentral_list(reason: str = "manual"):
    global _auto_sync_done
    with _sync_lock:
        try:
            url = RC_LIST_URL
            if "output=csv" not in url.lower() and "?" not in url:
                url = f"{url}?output=csv"
            req = Request(
                url,
                headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}
            )
            with urlopen(req, timeout=6) as resp:
                raw_text = resp.read().decode("utf-8", errors="ignore")

            imported = 0
            ts = now_str()
            rows_to_insert = []

            sample = raw_text[:1000]
            if "," in sample and "<html" not in sample.lower():
                reader = csv.DictReader(io.StringIO(raw_text))
                for row in reader:
                    keys = {k.strip().lower(): (v or "").strip() for k, v in row.items() if k}
                    name = keys.get("name") or keys.get("player") or f"{keys.get('first name', '')} {keys.get('last name', '')}".strip()
                    rating_raw = keys.get("rating") or keys.get("mean") or ""
                    digits = re.sub(r"[^\d]", "", rating_raw)
                    if name and digits:
                        rows_to_insert.append((
                            keys.get("id") or keys.get("rc id") or keys.get("player id") or "",
                            name,
                            normalize_name(name),
                            int(digits),
                            keys.get("club") or keys.get("primary club") or "",
                            keys.get("state") or keys.get("province") or "",
                            ts
                        ))
            else:
                tr_list = re.findall(r"<tr[^>]*>(.*?)</tr>", raw_text, flags=re.S | re.I)
                for tr in tr_list:
                    cells = [re.sub(r"<[^>]+>", "", td).strip() for td in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, flags=re.S | re.I)]
                    cells = [re.sub(r"\s+", " ", c) for c in cells if c.strip()]
                    if len(cells) >= 2:
                        rating_val = None
                        for c_val in cells[1:]:
                            if re.fullmatch(r"\d{3,4}", c_val):
                                rating_val = int(c_val)
                                break
                        if rating_val:
                            rows_to_insert.append((
                                "",
                                cells[0],
                                normalize_name(cells[0]),
                                rating_val,
                                cells[2] if len(cells) > 2 else "",
                                "",
                                ts
                            ))

            if rows_to_insert:
                conn = sqlite3.connect(DB_FILE)
                conn.execute("DELETE FROM rc_players")
                conn.executemany('''
                    INSERT INTO rc_players (rc_id, full_name, norm_name, rating, club, state, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                ''', rows_to_insert)
                conn.commit()
                conn.close()
                imported = len(rows_to_insert)

            _auto_sync_done = True
            set_sync_meta("last_rc_sync", f"{ts} ({reason}, {imported} players)")
            return {"ok": True, "imported": imported, "reason": reason}
        except Exception as exc:
            ts = now_str()
            set_sync_meta("last_rc_sync_error", f"{ts} ({reason}): {exc}")
            return {"ok": False, "error": str(exc), "reason": reason}


def check_auto_rc_download_trigger():
    if _auto_sync_done:
        return

    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    cfg = get_all_settings(conn)
    past_deadline = is_after_reg_close(cfg)

    o1000 = conn.execute(
        "SELECT COUNT(*) AS cnt FROM registrations WHERE division = 'Over 1000' AND status = 'CONFIRMED' AND paid = 1 AND is_test_entry = 0"
    ).fetchone()["cnt"]
    u1400 = conn.execute(
        "SELECT COUNT(*) AS cnt FROM registrations WHERE division = '1001 to 1400' AND status = 'CONFIRMED' AND paid = 1 AND is_test_entry = 0"
    ).fetchone()["cnt"]
    conn.close()

    allocations_full = (o1000 >= MAX_SPOTS_PER_BRACKET) and (u1400 >= MAX_SPOTS_PER_BRACKET)

    if past_deadline or allocations_full:
        reason = "registrations_closed" if past_deadline else "paid_allocations_full_48"
        threading.Thread(target=download_ratingscentral_list, args=(reason,), daemon=True).start()


def lookup_tta_member(national_id: str = "", name: str = "", login_user: str = "", login_pass: str = ""):
    user = (login_user or TTA_LOGIN_USER).strip()
    pwd = (login_pass or TTA_LOGIN_PASS).strip()
    nid = (national_id or "").strip()
    clean_name = (name or "").strip()

    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    if nid:
        row = conn.execute("SELECT * FROM registrations WHERE national_id = ? OR tta_id = ? LIMIT 1", (nid, nid)).fetchone()
        if row:
            conn.close()
            return {
                "found": True,
                "source": "local_cache",
                "member": {
                    "national_id": row["national_id"] or row["tta_id"],
                    "first_name": row["first_name"],
                    "last_name": row["last_name"],
                    "email": row["email"],
                    "phone": row["phone"],
                    "dob": row["dob"],
                    "gender": row["gender"],
                    "club": row["club"],
                    "rating": row["rating"]
                }
            }
    elif clean_name:
        rows = conn.execute(
            "SELECT national_id, tta_id, full_name, club, rating FROM registrations WHERE norm_name LIKE ? LIMIT 6",
            (f"%{normalize_name(clean_name)}%",)
        ).fetchall()
        if rows:
            conn.close()
            return {
                "found": True,
                "source": "local_cache",
                "matches": [
                    {
                        "national_id": r["national_id"] or r["tta_id"] or "N/A",
                        "full_name": r["full_name"],
                        "club": r["club"],
                        "rating": r["rating"]
                    }
                    for r in rows
                ]
            }
    conn.close()

    if user and pwd and TTA_BASE_URL:
        try:
            jar = CookieJar()
            opener = build_opener(HTTPCookieProcessor(jar))
            login_payload = json.dumps({"username": user, "password": pwd}).encode("utf-8")
            req = Request(
                f"{TTA_BASE_URL.rstrip('/')}/api/login",
                data=login_payload,
                headers={"Content-Type": "application/json", "User-Agent": "GC-CUP-2027/1.0"}
            )
            opener.open(req, timeout=2.5).read()
            query_param = f"id={quote(nid)}" if nid else f"name={quote(clean_name)}"
            lookup_resp = opener.open(f"{TTA_BASE_URL.rstrip('/')}/api/members/lookup?{query_param}", timeout=2.5).read().decode("utf-8")
            parsed = json.loads(lookup_resp)
            if parsed.get("found"):
                return parsed
        except Exception:
            pass

    return {"found": False, "error": "No matching TTA member record found (enter details manually below)."}


def search_ratingscentral_profiles(query: str):
    q = (query or "").strip()
    if len(q) < 2:
        return {"found": False, "profiles": []}

    if "," in q:
        parts = [p.strip() for p in q.split(",", 1)]
        flipped = f"{parts[1]} {parts[0]}".strip()
    else:
        flipped = q

    norms = {normalize_name(q), normalize_name(flipped)}

    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    matches = []
    for n in norms:
        if len(n) >= 2:
            rows = conn.execute(
                "SELECT rc_id, full_name, rating, club, state FROM rc_players WHERE norm_name = ? OR norm_name LIKE ? LIMIT 8",
                (n, f"%{n}%")
            ).fetchall()
            for r in rows:
                matches.append(dict(r))
    conn.close()

    seen = set()
    unique_matches = []
    for m in matches:
        key = (m["full_name"].lower(), m["rating"])
        if key not in seen:
            seen.add(key)
            unique_matches.append(m)

    if unique_matches:
        return {
            "found": True,
            "profiles": [
                {
                    "rc_id": m.get("rc_id") or "",
                    "name": m["full_name"],
                    "rating": int(m["rating"]),
                    "club": m.get("club") or m.get("state") or "Australia",
                    "bracket": assign_bracket(int(m["rating"])),
                    "summary": f"{m['full_name']} • Rating: {m['rating']} • {m.get('club') or 'RC'}"
                }
                for m in unique_matches[:8]
            ]
        }

    try:
        url = f"https://www.ratingscentral.com/PlayerList.php?Name={quote(flipped)}"
        req = Request(url, headers={"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"})
        with urlopen(req, timeout=2.0) as resp:
            html = resp.read().decode("utf-8", errors="ignore")
        tr_list = re.findall(r"<tr[^>]*>(.*?)</tr>", html, flags=re.S | re.I)
        live_profiles = []
        for tr in tr_list:
            cells = [re.sub(r"<[^>]+>", "", td).strip() for td in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, flags=re.S | re.I)]
            cells = [re.sub(r"\s+", " ", c) for c in cells if c.strip()]
            if len(cells) >= 2:
                rating_val = None
                for c_val in cells[1:]:
                    if re.fullmatch(r"\d{3,4}", c_val):
                        rating_val = int(c_val)
                        break
                if rating_val:
                    live_profiles.append({
                        "rc_id": "",
                        "name": cells[0],
                        "rating": rating_val,
                        "club": cells[2] if len(cells) > 2 else "RatingsCentral",
                        "bracket": assign_bracket(rating_val),
                        "summary": f"{cells[0]} • Rating: {rating_val} • {cells[2] if len(cells) > 2 else 'RC'}"
                    })
        if live_profiles:
            return {"found": True, "profiles": live_profiles[:8]}
    except Exception:
        pass

    return {"found": False, "profiles": []}


def snake_seed_groups(players, group_size):
    num_groups = max(1, math.ceil(len(players) / group_size))
    groups = [[] for _ in range(num_groups)]
    for idx, player in enumerate(players):
        cycle = idx // num_groups
        pos = idx % num_groups
        g_idx = pos if (cycle % 2 == 0) else (num_groups - 1 - pos)
        groups[g_idx].append(player)
    return groups


def build_group_stage_and_playoffs(conn, div, players, group_size, format_type):
    c = conn.cursor()
    groups = snake_seed_groups(players, group_size)
    num_groups = len(groups)

    for g_idx, g_players in enumerate(groups):
        g_label = f"Group {chr(65 + g_idx)}" if g_idx < 26 else f"Group {g_idx + 1}"
        roster = list(g_players)
        if len(roster) % 2 == 1:
            roster.append(None)

        n = len(roster)
        rounds_in_group = n - 1
        match_counter = 1
        for r in range(rounds_in_group):
            for i in range(n // 2):
                p1 = roster[i]
                p2 = roster[n - 1 - i]
                if p1 and p2:
                    c.execute('''
                        INSERT INTO matches (
                            division, format_type, stage, group_label, round_num, match_num,
                            player1_id, player1_name, player1_rating,
                            player2_id, player2_name, player2_rating, status
                        )
                        VALUES (?, ?, 'group', ?, ?, ?, ?, ?, ?, ?, ?, ?, 'scheduled')
                    ''', (
                        div, format_type, g_label, r + 1, match_counter,
                        p1["id"], f"({p1['rating']}) {p1['full_name']}", p1["rating"],
                        p2["id"], f"({p2['rating']}) {p2['full_name']}", p2["rating"]
                    ))
                    match_counter += 1
            roster = [roster[0]] + [roster[-1]] + roster[1:-1]

    qualifiers = max(2, 2 ** math.ceil(math.log2(num_groups * 2)))
    ko_rounds = int(math.log2(qualifiers))
    for r in range(1, ko_rounds + 1):
        m_count = qualifiers // (2 ** r)
        for m in range(m_count):
            p1_label = f"Group {chr(65 + (m % num_groups))} #1" if r == 1 else "TBD"
            p2_label = f"Group {chr(65 + ((num_groups - 1 - m) % num_groups))} #2" if r == 1 else "TBD"
            c.execute('''
                INSERT INTO matches (
                    division, format_type, stage, group_label, round_num, match_num,
                    player1_name, player2_name, status
                )
                VALUES (?, ?, 'knockout', 'Championship Bracket', ?, ?, ?, ?, 'pending')
            ''', (div, format_type, r, m + 1, p1_label, p2_label))

    if len(players) >= 6:
        for r in range(1, ko_rounds + 1):
            m_count = qualifiers // (2 ** r)
            for m in range(m_count):
                p1_label = f"Group {chr(65 + (m % num_groups))} #3" if r == 1 else "TBD"
                p2_label = f"Group {chr(65 + ((num_groups - 1 - m) % num_groups))} #4" if r == 1 else "TBD"
                c.execute('''
                    INSERT INTO matches (
                        division, format_type, stage, group_label, round_num, match_num,
                        player1_name, player2_name, status
                    )
                    VALUES (?, ?, 'consolation', 'Consolation Plate', ?, ?, ?, ?, 'pending')
                ''', (div, format_type, r, m + 1, p1_label, p2_label))


def build_knockout_bracket(conn, div, players, format_type, include_consolation=False):
    c = conn.cursor()
    bracket_size = 2 ** math.ceil(math.log2(len(players)))
    total_rounds = int(math.log2(bracket_size))

    def seed_order(n):
        seeds = [1, 2]
        while len(seeds) < n:
            next_seeds = []
            total = len(seeds) * 2 + 1
            for s in seeds:
                next_seeds.extend([s, total - s])
            seeds = next_seeds
        return seeds

    order = seed_order(bracket_size)
    seeded_slots = [players[s - 1] if s <= len(players) else None for s in order]

    r1_matches = bracket_size // 2
    for m in range(r1_matches):
        p1 = seeded_slots[m * 2]
        p2 = seeded_slots[m * 2 + 1]
        p1_id = p1["id"] if p1 else None
        p1_name = f"({p1['rating']}) {p1['full_name']}" if p1 else "BYE"
        p1_rat = p1["rating"] if p1 else 0

        p2_id = p2["id"] if p2 else None
        p2_name = f"({p2['rating']}) {p2['full_name']}" if p2 else "BYE"
        p2_rat = p2["rating"] if p2 else 0

        winner_id = p1_id if (p1 and not p2) else (p2_id if (p2 and not p1) else None)
        status = "bye" if winner_id else "scheduled"

        c.execute('''
            INSERT INTO matches (
                division, format_type, stage, group_label, round_num, match_num,
                player1_id, player1_name, player1_rating,
                player2_id, player2_name, player2_rating, winner_id, status
            )
            VALUES (?, ?, 'knockout', 'Main Draw', 1, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (div, format_type, m + 1, p1_id, p1_name, p1_rat, p2_id, p2_name, p2_rat, winner_id, status))

    for r in range(2, total_rounds + 1):
        num_m = bracket_size // (2 ** r)
        for m in range(num_m):
            c.execute('''
                INSERT INTO matches (
                    division, format_type, stage, group_label, round_num, match_num,
                    player1_name, player2_name, status
                )
                VALUES (?, ?, 'knockout', 'Main Draw', ?, ?, 'TBD', 'TBD', 'pending')
            ''', (div, format_type, r, m + 1))

    if include_consolation and bracket_size >= 4:
        for r in range(1, total_rounds + 1):
            num_m = max(1, (bracket_size // 2) // (2 ** (r - 1)))
            for m in range(num_m):
                c.execute('''
                    INSERT INTO matches (
                        division, format_type, stage, group_label, round_num, match_num,
                        player1_name, player2_name, status
                    )
                    VALUES (?, ?, 'consolation', 'Compass / Consolation', ?, ?, 'R1 Loser / Feed-in', 'R1 Loser / Feed-in', 'pending')
                ''', (div, format_type, r, m + 1))

    conn.commit()

    byes = conn.execute(
        "SELECT * FROM matches WHERE division = ? AND stage = 'knockout' AND round_num = 1 AND status = 'bye'", (div,)
    ).fetchall()
    for b in byes:
        b = dict(b)
        adv_name = b["player1_name"] if b["winner_id"] == b["player1_id"] else b["player2_name"]
        adv_rat = b["player1_rating"] if b["winner_id"] == b["player1_id"] else b["player2_rating"]
        next_m = (b["match_num"] + 1) // 2
        is_top = (b["match_num"] % 2 == 1)
        col_id, col_name, col_rat = ("player1_id", "player1_name", "player1_rating") if is_top else ("player2_id", "player2_name", "player2_rating")
        conn.execute(
            f"UPDATE matches SET {col_id}=?, {col_name}=?, {col_rat}=?, status='scheduled' WHERE division=? AND stage='knockout' AND round_num=2 AND match_num=?",
            (b["winner_id"], adv_name, adv_rat, div, next_m)
        )


def build_swiss_round(conn, div, players, round_num, format_type):
    c = conn.cursor()
    past = conn.execute(
        "SELECT player1_id, player2_id, winner_id FROM matches WHERE division = ? AND stage = 'swiss'",
        (div,)
    ).fetchall()

    wins = {p["id"]: 0 for p in players}
    played_against = {p["id"]: set() for p in players}
    for m in past:
        p1, p2, w = m[0], m[1], m[2]
        if p1 and p2:
            played_against.setdefault(p1, set()).add(p2)
            played_against.setdefault(p2, set()).add(p1)
        if w and w in wins:
            wins[w] += 1

    ordered = sorted(players, key=lambda p: (-wins[p["id"]], -p["rating"], p["id"]))
    unpaired = list(ordered)
    match_num = 1

    while len(unpaired) >= 2:
        p1 = unpaired.pop(0)
        opp_idx = 0
        for idx, candidate in enumerate(unpaired):
            if candidate["id"] not in played_against.get(p1["id"], set()):
                opp_idx = idx
                break
        p2 = unpaired.pop(opp_idx)
        c.execute('''
            INSERT INTO matches (
                division, format_type, stage, group_label, round_num, match_num,
                player1_id, player1_name, player1_rating,
                player2_id, player2_name, player2_rating, status
            )
            VALUES (?, ?, 'swiss', ?, ?, ?, ?, ?, ?, ?, ?, ?, 'scheduled')
        ''', (
            div, format_type, f"Swiss Round {round_num}", round_num, match_num,
            p1["id"], f"({p1['rating']}) {p1['full_name']} [{wins[p1['id']]}W]", p1["rating"],
            p2["id"], f"({p2['rating']}) {p2['full_name']} [{wins[p2['id']]}W]", p2["rating"]
        ))
        match_num += 1

    if unpaired:
        bye_p = unpaired[0]
        c.execute('''
            INSERT INTO matches (
                division, format_type, stage, group_label, round_num, match_num,
                player1_id, player1_name, player1_rating,
                player2_name, winner_id, status
            )
            VALUES (?, ?, 'swiss', ?, ?, ?, ?, ?, ?, 'BYE', ?, 'bye')
        ''', (
            div, format_type, f"Swiss Round {round_num}", round_num, match_num,
            bye_p["id"], f"({bye_p['rating']}) {bye_p['full_name']}", bye_p["rating"], bye_p["id"]
        ))


def compute_group_standings(matches):
    groups = {}
    for m in matches:
        if m.get("stage") != "group":
            continue
        g = m.get("group_label") or "Group A"
        groups.setdefault(g, {})
        for pid, pname, prat in [
            (m.get("player1_id"), m.get("player1_name"), m.get("player1_rating")),
            (m.get("player2_id"), m.get("player2_name"), m.get("player2_rating")),
        ]:
            if pid and pid not in groups[g]:
                groups[g][pid] = {
                    "player_id": pid,
                    "name": pname,
                    "rating": prat or 0,
                    "played": 0,
                    "wins": 0,
                    "losses": 0,
                    "sets_for": 0,
                    "sets_against": 0
                }

        if m.get("status") == "completed" and m.get("player1_id") and m.get("player2_id"):
            p1 = groups[g][m["player1_id"]]
            p2 = groups[g][m["player2_id"]]
            s1 = int(m.get("score1") or 0)
            s2 = int(m.get("score2") or 0)
            p1["played"] += 1
            p2["played"] += 1
            p1["sets_for"] += s1
            p1["sets_against"] += s2
            p2["sets_for"] += s2
            p2["sets_against"] += s1
            if s1 > s2:
                p1["wins"] += 1
                p2["losses"] += 1
            elif s2 > s1:
                p2["wins"] += 1
                p1["losses"] += 1

    result = {}
    for g, p_map in sorted(groups.items()):
        standings = sorted(
            p_map.values(),
            key=lambda x: (-x["wins"], -(x["sets_for"] - x["sets_against"]), -x["sets_for"], -x["rating"])
        )
        result[g] = standings
    return result


def sync_matches_to_firestore(div: str):
    conn = sqlite3.connect(DB_FILE)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT * FROM matches WHERE division = ? ORDER BY stage ASC, group_label ASC, round_num ASC, match_num ASC",
        (div,)
    ).fetchall()
    conn.close()
    match_list = [dict(r) for r in rows]
    firestore_set_doc("draws", div.replace(" ", "_"), {
        "division": div,
        "updated_at": now_str(),
        "matches": match_list
    })


class GCRequestHandler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory="static", **kwargs)

    def log_message(self, format, *args):
        pass

    def send_json(self, data, status=200):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(json.dumps(data).encode("utf-8"))

    def do_OPTIONS(self):
        self.send_response(200)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Admin-User, X-Admin-Pass")
        self.end_headers()

    def get_authenticated_admin(self):
        user = (self.headers.get("X-Admin-User") or "").strip()
        pwd = (self.headers.get("X-Admin-Pass") or "").strip()
        acct = ADMIN_ACCOUNTS.get(user)
        if acct and acct["password"] == pwd:
            return {"username": user, "profile_name": acct["profile_name"]}
        return None

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/api/config":
            threading.Thread(target=check_auto_rc_download_trigger, daemon=True).start()
            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            cfg = get_all_settings(conn)
            before_open = is_before_reg_open(cfg)
            after_close = is_after_reg_close(cfg)

            paid_o1000 = conn.execute(
                "SELECT COUNT(*) AS cnt FROM registrations WHERE division = 'Over 1000' AND status = 'CONFIRMED' AND paid = 1 AND is_test_entry = 0"
            ).fetchone()["cnt"]
            paid_u1400 = conn.execute(
                "SELECT COUNT(*) AS cnt FROM registrations WHERE division = '1001 to 1400' AND status = 'CONFIRMED' AND paid = 1 AND is_test_entry = 0"
            ).fetchone()["cnt"]
            conn.close()

            self.send_json({
                "event_start": cfg["event_start_iso"],
                "reg_open": cfg["reg_open_iso"],
                "reg_close": cfg["reg_close_iso"],
                "is_before_open": before_open,
                "is_after_close": after_close,
                "entry_fee": cfg["entry_fee"],
                "active_charge_fee": 0.0 if before_open else cfg["entry_fee"],
                "prize_pool": cfg["prize_pool"],
                "cap_per_bracket": MAX_SPOTS_PER_BRACKET,
                "paid_spots": {"Over 1000": paid_o1000, "1001 to 1400": paid_u1400},
                "spots_remaining": {
                    "Over 1000": max(0, MAX_SPOTS_PER_BRACKET - paid_o1000),
                    "1001 to 1400": max(0, MAX_SPOTS_PER_BRACKET - paid_u1400)
                },
                "sync_meta": get_sync_meta()
            })
            return

        if path == "/api/registrations":
            threading.Thread(target=check_auto_rc_download_trigger, daemon=True).start()
            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM registrations ORDER BY is_test_entry ASC, paid DESC, rating DESC, id ASC").fetchall()
            audits = conn.execute("SELECT * FROM audit_logs ORDER BY id DESC LIMIT 100").fetchall()
            rc_count = conn.execute("SELECT COUNT(*) AS cnt FROM rc_players").fetchone()["cnt"]
            cfg = get_all_settings(conn)
            conn.close()
            data = [dict(r) for r in rows]

            real_active = [r for r in data if r.get("status") != "REJECTED" and not r.get("is_test_entry")]
            test_entries = [r for r in data if r.get("is_test_entry")]
            total_rev = sum(r["fee"] for r in real_active if r["paid"])
            pending_rev = sum(r["fee"] for r in real_active if not r["paid"])
            on_hold_count = sum(1 for r in real_active if r.get("status") == "ON_HOLD")

            paid_o1000 = sum(1 for r in real_active if r["division"] == "Over 1000" and r["paid"] and r["status"] == "CONFIRMED")
            paid_u1400 = sum(1 for r in real_active if r["division"] == "1001 to 1400" and r["paid"] and r["status"] == "CONFIRMED")

            self.send_json({
                "registrations": data,
                "audit_logs": [dict(a) for a in audits],
                "settings": cfg,
                "sync_meta": get_sync_meta(),
                "stats": {
                    "count": len(real_active),
                    "test_count": len(test_entries),
                    "cap_per_bracket": MAX_SPOTS_PER_BRACKET,
                    "on_hold": on_hold_count,
                    "rc_list_count": rc_count,
                    "total_revenue": total_rev,
                    "pending_revenue": pending_rev,
                    "paid_over_1000": paid_o1000,
                    "paid_u1400": paid_u1400
                }
            })
            return

        if path == "/api/draw":
            qs = parse_qs(parsed.query)
            div = qs.get("division", ["Over 1000"])[0]
            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT * FROM matches WHERE division = ? ORDER BY stage ASC, group_label ASC, round_num ASC, match_num ASC",
                (div,)
            ).fetchall()
            conn.close()
            matches = [dict(r) for r in rows]
            fmt = matches[0]["format_type"] if matches else "groups_6"
            standings = compute_group_standings(matches)
            self.send_json({
                "division": div,
                "format_type": fmt,
                "matches": matches,
                "group_standings": standings
            })
            return

        routes = {
            "/": "/index.html",
            "/register": "/register.html",
            "/registration": "/register.html",
            "/update": "/update.html",
            "/draw": "/draw.html",
            "/admin": "/admin.html"
        }
        if path in routes:
            self.path = routes[path]

        return super().do_GET()

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        content_len = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(content_len).decode("utf-8")) if content_len else {}

        if path == "/api/auth":
            user = (body.get("username") or "").strip()
            pwd = (body.get("password") or "").strip()
            acct = ADMIN_ACCOUNTS.get(user)
            if acct and acct["password"] == pwd:
                self.send_json({"ok": True, "username": user, "profile_name": acct["profile_name"]})
            else:
                self.send_json({"ok": False, "error": "Invalid admin username or password."}, 401)
            return

        if path == "/api/early_access":
            code = (body.get("code") or "").strip()
            if code == EARLY_ACCESS_CODE:
                self.send_json({"ok": True, "mode": "early_access_test", "charge_fee": 0.0})
            else:
                self.send_json({"ok": False, "error": "Invalid early access code."}, 401)
            return

        if path == "/api/bypass":
            code = (body.get("code") or "").strip()
            if code in (ADMIN_BYPASS_CODE, EARLY_ACCESS_CODE) or any(a["password"] == code for a in ADMIN_ACCOUNTS.values()):
                self.send_json({"ok": True})
            else:
                self.send_json({"ok": False, "error": "Invalid code"}, 401)
            return

        if path == "/api/tta-lookup":
            result = lookup_tta_member(
                national_id=body.get("national_id", ""),
                name=body.get("name", ""),
                login_user=body.get("login_user", ""),
                login_pass=body.get("login_pass", "")
            )
            self.send_json(result)
            return

        if path == "/api/rc-lookup":
            result = search_ratingscentral_profiles(body.get("query", ""))
            self.send_json(result)
            return

        if path == "/api/create_stripe_checkout":
            conn = sqlite3.connect(DB_FILE)
            cfg = get_all_settings(conn)
            conn.close()

            is_early_test = (body.get("early_access_code") or "").strip() == EARLY_ACCESS_CODE and is_before_reg_open(cfg)
            charge_amount = 0.0 if is_early_test else cfg["entry_fee"]
            player_name = (body.get("full_name") or "Player").strip()
            division = body.get("division") or "Over 1000"

            if STRIPE_SECRET_KEY and charge_amount > 0:
                try:
                    stripe_data = urllib.parse.urlencode({
                        "mode": "payment",
                        "success_url": f"http://localhost:{PORT}/register?stripe_success=1",
                        "cancel_url": f"http://localhost:{PORT}/register?stripe_cancel=1",
                        "line_items[0][price_data][currency]": "aud",
                        "line_items[0][price_data][product_data][name]": f"Gold Coast Cup 2027 — {division} ({player_name})",
                        "line_items[0][price_data][unit_amount]": str(int(round(charge_amount * 100))),
                        "line_items[0][quantity]": "1",
                    }).encode("utf-8")
                    req = Request(
                        "https://api.stripe.com/v1/checkout/sessions",
                        data=stripe_data,
                        headers={"Authorization": f"Bearer {STRIPE_SECRET_KEY}"}
                    )
                    resp = json.loads(urlopen(req, timeout=6).read().decode("utf-8"))
                    self.send_json({
                        "ok": True,
                        "mode": "stripe_redirect",
                        "checkout_url": resp["url"],
                        "session_id": resp["id"],
                        "charge_amount": charge_amount,
                        "is_test_entry": is_early_test
                    })
                    return
                except Exception as exc:
                    self.send_json({"ok": False, "error": f"Stripe error: {exc}"}, 502)
                    return

            sim_session_id = "cs_test_" + secrets.token_hex(8)
            self.send_json({
                "ok": True,
                "mode": "stripe_embedded_modal",
                "session_id": sim_session_id,
                "charge_amount": charge_amount,
                "is_test_entry": is_early_test
            })
            return

        if path == "/api/lookup_code":
            code = (body.get("unique_code") or "").strip().upper()
            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            reg = conn.execute("SELECT * FROM registrations WHERE unique_code = ?", (code,)).fetchone()
            if not reg:
                conn.close()
                self.send_json({"ok": False, "error": "Registration code not found."}, 404)
                return
            reg = dict(reg)
            paid_in_div = conn.execute(
                "SELECT COUNT(*) AS cnt FROM registrations WHERE division = ? AND status = 'CONFIRMED' AND paid = 1 AND is_test_entry = 0",
                (reg["division"],)
            ).fetchone()["cnt"]
            cfg = get_all_settings(conn)
            conn.close()
            spots_left = max(0, MAX_SPOTS_PER_BRACKET - paid_in_div)
            self.send_json({
                "ok": True,
                "registration": reg,
                "spots_remaining": spots_left,
                "current_entry_fee": reg["fee"] if reg["fee"] is not None else cfg["entry_fee"]
            })
            return

        if path == "/api/pay_by_code":
            code = (body.get("unique_code") or "").strip().upper()
            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            reg = conn.execute("SELECT * FROM registrations WHERE unique_code = ?", (code,)).fetchone()
            if not reg:
                conn.close()
                self.send_json({"ok": False, "error": "Invalid profile code."}, 404)
                return
            reg = dict(reg)
            if reg["paid"]:
                conn.close()
                self.send_json({"ok": True, "already_paid": True, "registration": reg})
                return

            paid_in_div = conn.execute(
                "SELECT COUNT(*) AS cnt FROM registrations WHERE division = ? AND status = 'CONFIRMED' AND paid = 1 AND is_test_entry = 0",
                (reg["division"],)
            ).fetchone()["cnt"]
            if paid_in_div >= MAX_SPOTS_PER_BRACKET:
                conn.close()
                self.send_json({
                    "ok": False,
                    "error": f"Sorry, all {MAX_SPOTS_PER_BRACKET} paid spots in {reg['division']} are now full."
                }, 409)
                return

            ts = now_str()
            conn.execute(
                "UPDATE registrations SET paid = 1, payment_method = 'STRIPE_CODE', updated_at = ? WHERE id = ?",
                (ts, reg["id"])
            )
            conn.commit()
            updated = dict(conn.execute("SELECT * FROM registrations WHERE id = ?", (reg["id"],)).fetchone())
            conn.close()

            firestore_set_doc("registrations", updated["unique_code"], updated)
            push_to_google_sheets("Registrations", updated)
            send_confirmation_email(updated)
            threading.Thread(target=check_auto_rc_download_trigger, daemon=True).start()
            self.send_json({"ok": True, "registration": updated})
            return

        if path == "/api/register":
            admin_user = self.get_authenticated_admin()
            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            cfg = get_all_settings(conn)
            before_open = is_before_reg_open(cfg)
            after_close = is_after_reg_close(cfg)

            early_code = (body.get("early_access_code") or "").strip()
            is_early_test = (early_code == EARLY_ACCESS_CODE) and before_open
            is_admin_entry = bool(body.get("admin_override")) and (admin_user is not None)

            if before_open and not is_early_test and not is_admin_entry:
                conn.close()
                self.send_json({"ok": False, "error": "Registrations have not opened yet."}, 403)
                return

            if after_close and not is_admin_entry and early_code != ADMIN_BYPASS_CODE:
                conn.close()
                self.send_json({"ok": False, "error": "Registrations have closed."}, 403)
                return

            first_name = (body.get("first_name") or "").strip()
            last_name = (body.get("last_name") or "").strip()
            full_name = f"{first_name} {last_name}".strip() or (body.get("full_name") or "").strip()
            norm = normalize_name(full_name)
            national_id = (body.get("national_id") or "").strip()
            email = (body.get("email") or "").strip().lower()
            phone = (body.get("phone") or "").strip()
            dob = (body.get("dob") or "").strip()
            gender = (body.get("gender") or "").strip()
            club = (body.get("club") or "").strip()
            tta_id = (body.get("tta_id") or national_id).strip()
            rc_id = (body.get("rc_id") or "").strip()
            rating = int(body.get("rating") or 0)
            paid = 1 if body.get("paid", True) else 0
            payment_method = (body.get("payment_method") or ("STRIPE" if paid else "UNPAID")).strip()
            rc_verified = 1 if body.get("rc_verified") else 0
            rc_profile_info = (body.get("rc_profile_info") or "").strip()
            admin_rc_notes = (body.get("admin_rc_notes") or "").strip()
            audit_reason = (body.get("audit_reason") or "").strip()

            if is_admin_entry and not validate_audit_reason(audit_reason):
                conn.close()
                self.send_json({"ok": False, "error": "Admin entries require an audit reason of at least 4 words."}, 400)
                return

            if not full_name or not dob or not email or not phone:
                conn.close()
                self.send_json({"ok": False, "error": "First name, last name, DOB, email, and mobile number are required."}, 400)
                return

            if rating <= 1000 and not is_admin_entry:
                conn.close()
                self.send_json({
                    "ok": False,
                    "error": "This event is strictly for players rated over 1000 on RatingsCentral."
                }, 400)
                return

            if not rc_verified and not admin_rc_notes and not is_admin_entry:
                conn.close()
                self.send_json({
                    "ok": False,
                    "error": "Please select your RatingsCentral profile or enter your RatingsCentral profile details for admin review."
                }, 400)
                return

            division = assign_bracket(rating)

            if is_early_test:
                fee = 0.0
                paid = 1
                payment_method = "STRIPE_TEST_$0"
            elif is_admin_entry and body.get("fee") is not None:
                fee = float(body.get("fee"))
            else:
                fee = cfg["entry_fee"]

            c = conn.cursor()
            dup = c.execute('''
                SELECT id, full_name, status, unique_code FROM registrations
                WHERE status != 'REJECTED' AND is_test_entry = 0 AND (
                    (norm_name = ? AND dob = ?)
                    OR LOWER(email) = ?
                    OR REPLACE(phone, ' ', '') = REPLACE(?, ' ', '')
                    OR (? != '' AND (national_id = ? OR tta_id = ?))
                )
            ''', (norm, dob, email, phone, tta_id, tta_id, tta_id)).fetchone()

            if dup and not is_admin_entry and not is_early_test:
                conn.close()
                self.send_json({
                    "ok": False,
                    "error": f"Duplicate registration blocked: {dup['full_name']} is already registered (Code: {dup['unique_code']}, Status: {dup['status']})."
                }, 409)
                return

            paid_confirmed_count = c.execute(
                "SELECT COUNT(*) AS cnt FROM registrations WHERE division = ? AND status = 'CONFIRMED' AND paid = 1 AND is_test_entry = 0",
                (division,)
            ).fetchone()["cnt"]

            if paid and not is_early_test and paid_confirmed_count >= MAX_SPOTS_PER_BRACKET and not is_admin_entry:
                conn.close()
                self.send_json({
                    "ok": False,
                    "error": f"All {MAX_SPOTS_PER_BRACKET} paid spots in {division} are currently full."
                }, 409)
                return

            status = "CONFIRMED"
            if not rc_verified and not is_admin_entry:
                status = "ON_HOLD"

            unique_code = generate_unique_code(conn)
            ts = now_str()
            c.execute('''
                INSERT INTO registrations (
                    unique_code, national_id, first_name, last_name, full_name, norm_name,
                    email, phone, dob, gender, club, tta_id, rc_id, rating,
                    division, fee, paid, is_test_entry, payment_method, status,
                    rc_verified, rc_profile_info, admin_rc_notes, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                unique_code, national_id, first_name, last_name, full_name, norm,
                email, phone, dob, gender, club, tta_id, rc_id, rating,
                division, fee, paid, (1 if is_early_test else 0), payment_method, status,
                rc_verified, rc_profile_info, admin_rc_notes, ts, ts
            ))
            new_id = c.lastrowid

            if is_admin_entry and admin_user:
                record_audit_log(
                    conn, admin_user,
                    f"Created registration ({division}, {'PAID' if paid else 'UNPAID'})",
                    full_name, unique_code, audit_reason
                )

            saved_reg = dict(conn.execute("SELECT * FROM registrations WHERE id = ?", (new_id,)).fetchone())
            conn.commit()
            conn.close()

            firestore_set_doc("registrations", unique_code, saved_reg)
            push_to_google_sheets("Registrations", saved_reg)
            send_confirmation_email(saved_reg)
            threading.Thread(target=check_auto_rc_download_trigger, daemon=True).start()

            self.send_json({
                "ok": True,
                "id": new_id,
                "unique_code": unique_code,
                "status": status,
                "paid": bool(paid),
                "is_test_entry": bool(is_early_test),
                "fee": fee,
                "assigned_bracket": division
            })
            return

        admin_user = self.get_authenticated_admin()
        if not admin_user:
            self.send_json({"ok": False, "error": "Unauthorized admin session."}, 401)
            return

        if path == "/api/update_settings":
            reason = (body.get("reason") or "").strip()
            if not validate_audit_reason(reason):
                self.send_json({"ok": False, "error": "Please enter a reason of at least 4 words to update tournament settings."}, 400)
                return

            conn = sqlite3.connect(DB_FILE)
            old_cfg = get_all_settings(conn)
            updates = []

            if body.get("entry_fee") is not None:
                new_fee = float(body["entry_fee"])
                if new_fee < 0:
                    conn.close()
                    self.send_json({"ok": False, "error": "Fee cannot be negative."}, 400)
                    return
                conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('entry_fee', ?)", (f"{new_fee:.2f}",))
                if old_cfg["entry_fee"] != new_fee:
                    updates.append(f"Fee: ${old_cfg['entry_fee']:.2f} -> ${new_fee:.2f}")

            for field, label in [
                ("event_start_iso", "Event Start"),
                ("reg_open_iso", "Registrations Open"),
                ("reg_close_iso", "Registrations Close"),
            ]:
                if body.get(field):
                    new_val = str(body[field]).strip()
                    datetime.fromisoformat(new_val)
                    conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (field, new_val))
                    if old_cfg[field] != new_val:
                        updates.append(f"{label}: {old_cfg[field]} -> {new_val}")

            summary = "; ".join(updates) if updates else "Updated tournament settings"
            record_audit_log(conn, admin_user, summary, "Tournament Settings", "SETTINGS", reason)
            conn.commit()
            new_cfg = get_all_settings(conn)
            conn.close()

            firestore_set_doc("settings", "tournament_config", new_cfg)
            self.send_json({"ok": True})
            return

        if path == "/api/purge_test_entries":
            reason = (body.get("reason") or "").strip()
            if not validate_audit_reason(reason):
                self.send_json({"ok": False, "error": "Enter an audit reason of at least 4 words to clear test entries."}, 400)
                return
            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            test_rows = [dict(r) for r in conn.execute("SELECT unique_code FROM registrations WHERE is_test_entry = 1").fetchall()]
            conn.execute("DELETE FROM registrations WHERE is_test_entry = 1")
            record_audit_log(conn, admin_user, f"Purged {len(test_rows)} early-access test registrations", "Test Entries", "TEST", reason)
            conn.commit()
            conn.close()

            for tr in test_rows:
                if tr.get("unique_code"):
                    firestore_delete_doc("registrations", tr["unique_code"])

            self.send_json({"ok": True, "deleted": len(test_rows)})
            return

        if path == "/api/edit_registration":
            reg_id = body.get("id")
            reason = (body.get("reason") or "").strip()
            if not validate_audit_reason(reason):
                self.send_json({"ok": False, "error": "Audit log requires a reason of at least 4 words."}, 400)
                return

            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            reg = conn.execute("SELECT * FROM registrations WHERE id = ?", (reg_id,)).fetchone()
            if not reg:
                conn.close()
                self.send_json({"ok": False, "error": "Registration not found."}, 404)
                return
            reg = dict(reg)

            new_paid = 1 if body.get("paid") else 0
            new_status = body.get("status", reg["status"])
            new_rating = int(body.get("rating", reg["rating"]))
            new_fee = float(body.get("fee", reg["fee"]))
            new_method = (body.get("payment_method") or ("CASH_ADMIN" if new_paid else "UNPAID")).strip()
            new_div = assign_bracket(new_rating) if new_rating > 1000 else reg["division"]

            if (not reg.get("is_test_entry")) and new_paid == 1 and new_status == "CONFIRMED" and not (reg["paid"] == 1 and reg["status"] == "CONFIRMED" and reg["division"] == new_div):
                paid_cnt = conn.execute(
                    "SELECT COUNT(*) AS cnt FROM registrations WHERE division = ? AND status = 'CONFIRMED' AND paid = 1 AND is_test_entry = 0 AND id != ?",
                    (new_div, reg_id)
                ).fetchone()["cnt"]
                if paid_cnt >= MAX_SPOTS_PER_BRACKET:
                    conn.close()
                    self.send_json({
                        "ok": False,
                        "error": f"Cannot confirm paid spot: {new_div} already has {MAX_SPOTS_PER_BRACKET}/{MAX_SPOTS_PER_BRACKET} paid players."
                    }, 409)
                    return

            ts = now_str()
            conn.execute('''
                UPDATE registrations SET
                    paid = ?, payment_method = ?, status = ?, rating = ?,
                    division = ?, fee = ?, rc_verified = 1, updated_at = ?
                WHERE id = ?
            ''', (new_paid, new_method, new_status, new_rating, new_div, new_fee, ts, reg_id))

            changes = []
            if reg["paid"] != new_paid:
                changes.append(f"Paid: {'YES' if reg['paid'] else 'NO'} -> {'YES' if new_paid else 'NO'} ({new_method})")
            if reg["status"] != new_status:
                changes.append(f"Status: {reg['status']} -> {new_status}")
            if reg["rating"] != new_rating:
                changes.append(f"Rating: {reg['rating']} -> {new_rating} ({new_div})")
            if float(reg["fee"]) != new_fee:
                changes.append(f"Fee: ${float(reg['fee']):.2f} -> ${new_fee:.2f}")

            summary = "; ".join(changes) if changes else "Edited registration record"
            record_audit_log(conn, admin_user, summary, reg["full_name"], reg["unique_code"], reason)

            updated_reg = dict(conn.execute("SELECT * FROM registrations WHERE id = ?", (reg_id,)).fetchone())
            conn.commit()
            conn.close()

            firestore_set_doc("registrations", updated_reg["unique_code"], updated_reg)
            push_to_google_sheets("Registrations", updated_reg)
            threading.Thread(target=check_auto_rc_download_trigger, daemon=True).start()
            self.send_json({"ok": True})
            return

        if path == "/api/delete_registration":
            reg_id = body.get("id")
            reason = (body.get("reason") or "").strip()
            if not validate_audit_reason(reason):
                self.send_json({"ok": False, "error": "Audit log requires a reason of at least 4 words."}, 400)
                return

            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            reg = conn.execute("SELECT * FROM registrations WHERE id = ?", (reg_id,)).fetchone()
            if reg:
                reg = dict(reg)
                conn.execute("DELETE FROM registrations WHERE id = ?", (reg_id,))
                record_audit_log(conn, admin_user, "Deleted registration", reg["full_name"], reg["unique_code"], reason)
                conn.commit()
                if reg.get("unique_code"):
                    firestore_delete_doc("registrations", reg["unique_code"])
            conn.close()
            self.send_json({"ok": True})
            return

        if path == "/api/sync_rc_now":
            res = download_ratingscentral_list(f"manual_sync_by_{admin_user['username']}")
            self.send_json(res)
            return

        if path == "/api/generate_draw":
            div = body.get("division", "Over 1000")
            format_type = body.get("format_type", "groups_6")
            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            players = conn.execute(
                "SELECT * FROM registrations WHERE division = ? AND status = 'CONFIRMED' AND paid = 1 ORDER BY rating DESC, id ASC",
                (div,)
            ).fetchall()
            players = [dict(p) for p in players]

            if len(players) < 2:
                conn.close()
                self.send_json({"ok": False, "error": f"Need at least 2 PAID & CONFIRMED players in {div} to generate a draw."}, 400)
                return

            if format_type == "swiss_next":
                existing_rounds = conn.execute(
                    "SELECT COALESCE(MAX(round_num), 0) AS max_r FROM matches WHERE division = ? AND stage = 'swiss'",
                    (div,)
                ).fetchone()["max_r"]
                build_swiss_round(conn, div, players, existing_rounds + 1, "swiss_6")
                conn.commit()
                conn.close()
                sync_matches_to_firestore(div)
                self.send_json({"ok": True})
                return

            conn.execute("DELETE FROM matches WHERE division = ?", (div,))

            if format_type == "groups_6":
                build_group_stage_and_playoffs(conn, div, players, 6, format_type)
            elif format_type == "groups_5":
                build_group_stage_and_playoffs(conn, div, players, 5, format_type)
            elif format_type == "groups_4":
                build_group_stage_and_playoffs(conn, div, players, 4, format_type)
            elif format_type == "swiss_6":
                build_swiss_round(conn, div, players, 1, format_type)
            elif format_type == "compass_ko":
                build_knockout_bracket(conn, div, players, format_type, include_consolation=True)
            else:
                build_knockout_bracket(conn, div, players, "single_ko", include_consolation=False)

            conn.commit()
            conn.close()
            sync_matches_to_firestore(div)
            self.send_json({"ok": True})
            return

        if path == "/api/advance_group_qualifiers":
            div = body.get("division", "Over 1000")
            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM matches WHERE division = ?", (div,)).fetchall()
            matches = [dict(r) for r in rows]
            standings = compute_group_standings(matches)
            group_names = sorted(standings.keys())
            num_groups = len(group_names)

            if num_groups == 0:
                conn.close()
                self.send_json({"ok": False, "error": "No group matches found."}, 400)
                return

            ko_r1 = conn.execute(
                "SELECT * FROM matches WHERE division = ? AND stage = 'knockout' AND round_num = 1 ORDER BY match_num ASC",
                (div,)
            ).fetchall()
            for idx, m in enumerate(ko_r1):
                g1 = group_names[idx % num_groups]
                g2 = group_names[(num_groups - 1 - idx) % num_groups]
                s1_list = standings.get(g1, [])
                s2_list = standings.get(g2, [])
                p1 = s1_list[0] if len(s1_list) > 0 else None
                p2 = s2_list[1] if len(s2_list) > 1 else None
                if p1 or p2:
                    conn.execute('''
                        UPDATE matches SET
                            player1_id=?, player1_name=?, player1_rating=?,
                            player2_id=?, player2_name=?, player2_rating=?,
                            status='scheduled'
                        WHERE id=?
                    ''', (
                        p1["player_id"] if p1 else None, p1["name"] if p1 else "BYE", p1["rating"] if p1 else 0,
                        p2["player_id"] if p2 else None, p2["name"] if p2 else "BYE", p2["rating"] if p2 else 0,
                        m["id"]
                    ))

            con_r1 = conn.execute(
                "SELECT * FROM matches WHERE division = ? AND stage = 'consolation' AND round_num = 1 ORDER BY match_num ASC",
                (div,)
            ).fetchall()
            for idx, m in enumerate(con_r1):
                g1 = group_names[idx % num_groups]
                g2 = group_names[(num_groups - 1 - idx) % num_groups]
                s1_list = standings.get(g1, [])
                s2_list = standings.get(g2, [])
                p1 = s1_list[2] if len(s1_list) > 2 else None
                p2 = s2_list[3] if len(s2_list) > 3 else None
                if p1 or p2:
                    conn.execute('''
                        UPDATE matches SET
                            player1_id=?, player1_name=?, player1_rating=?,
                            player2_id=?, player2_name=?, player2_rating=?,
                            status='scheduled'
                        WHERE id=?
                    ''', (
                        p1["player_id"] if p1 else None, p1["name"] if p1 else "BYE", p1["rating"] if p1 else 0,
                        p2["player_id"] if p2 else None, p2["name"] if p2 else "BYE", p2["rating"] if p2 else 0,
                        m["id"]
                    ))

            conn.commit()
            conn.close()
            sync_matches_to_firestore(div)
            self.send_json({"ok": True})
            return

        if path == "/api/update_score":
            match_id = body.get("match_id")
            s1 = int(body.get("score1", 0))
            s2 = int(body.get("score2", 0))
            set_scores = body.get("set_scores", "")
            complete = bool(body.get("complete", False))

            conn = sqlite3.connect(DB_FILE)
            conn.row_factory = sqlite3.Row
            m = conn.execute("SELECT * FROM matches WHERE id = ?", (match_id,)).fetchone()
            if not m:
                conn.close()
                self.send_json({"ok": False, "error": "Match not found"}, 404)
                return
            m = dict(m)

            winner_id = None
            status = "live"
            if complete and (s1 != s2):
                status = "completed"
                winner_id = m["player1_id"] if s1 > s2 else m["player2_id"]
                win_name = m["player1_name"] if s1 > s2 else m["player2_name"]
                win_rat = m["player1_rating"] if s1 > s2 else m["player2_rating"]

                if m["stage"] in ("knockout", "consolation"):
                    next_round = m["round_num"] + 1
                    next_match = (m["match_num"] + 1) // 2
                    is_top_slot = (m["match_num"] % 2 == 1)
                    col_id, col_name, col_rat = ("player1_id", "player1_name", "player1_rating") if is_top_slot else ("player2_id", "player2_name", "player2_rating")
                    conn.execute(f'''
                        UPDATE matches SET {col_id}=?, {col_name}=?, {col_rat}=?, status='scheduled'
                        WHERE division=? AND stage=? AND round_num=? AND match_num=?
                    ''', (winner_id, win_name, win_rat, m["division"], m["stage"], next_round, next_match))

            conn.execute('''
                UPDATE matches SET score1=?, score2=?, set_scores=?, winner_id=?, status=? WHERE id=?
            ''', (s1, s2, set_scores, winner_id, status, match_id))
            conn.commit()
            div_name = m["division"]
            conn.close()
            sync_matches_to_firestore(div_name)
            self.send_json({"ok": True})
            return

        self.send_json({"ok": False, "error": "Not found"}, 404)


if __name__ == "__main__":
    os.makedirs("static", exist_ok=True)
    init_db()
    print(f"Gold Coast Cup 2027 running at http://localhost:{PORT}")
    with ThreadedTCPServer(("", PORT), GCRequestHandler) as httpd:
        httpd.serve_forever()
# app.py
from flask import Flask, render_template, request, redirect, url_for, session, flash, jsonify, g
from functools import wraps
from pathlib import Path
import sqlite3, datetime, json, threading, time
import paho.mqtt.client as mqtt
from werkzeug.security import generate_password_hash, check_password_hash

# ★ แจ้งเตือนผ่าน Make
import alerts

# ==================== Config ====================
BASE_DIR     = Path(__file__).resolve().parent
USERS_DB     = BASE_DIR / "users.db"
SECRET_KEY   = "change-me-please"
MACHINES     = [f"MCC1-{i}" for i in range(1, 24)]  # MCC1-1 .. MCC1-23

# MQTT setup
MQTT_BROKER  = "broker.mqttdashboard.com"
MQTT_PORT    = 1883
MQTT_TOPIC   = "cotto/energy/#"

# Freshness threshold for /api/latest (seconds)
LATEST_STALE_SEC = 10

app = Flask(__name__)
app.config["SECRET_KEY"] = SECRET_KEY

# ======== Session: 1 ชั่วโมง ========
app.config["SESSION_PERMANENT"] = True
app.config["PERMANENT_SESSION_LIFETIME"] = datetime.timedelta(hours=1)

# ==================== Time helpers (TH) ====================
try:
    from zoneinfo import ZoneInfo
    _TH = ZoneInfo("Asia/Bangkok")
except Exception:
    _TH = None

def _now_th() -> datetime.datetime:
    dt = datetime.datetime.utcnow().replace(tzinfo=datetime.timezone.utc)
    if _TH:
        return dt.astimezone(_TH)
    return dt + datetime.timedelta(hours=7)

def now_th_str() -> str:
    return _now_th().strftime("%Y-%m-%d %H:%M:%S")

def to_th_str_from_incoming(ts_any: str | None) -> str:
    if not ts_any:
        return now_th_str()
    try:
        s = ts_any.replace("Z", "").replace("T", " ")
        dt = datetime.datetime.fromisoformat(s.strip())
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        if _TH:
            dt = dt.astimezone(_TH)
        else:
            dt = dt.astimezone(datetime.timezone(datetime.timedelta(hours=7)))
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return now_th_str()

def parse_th(ts_str: str) -> datetime.datetime:
    dt = datetime.datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
    if _TH:
        return dt.replace(tzinfo=_TH)
    return dt.replace(tzinfo=datetime.timezone(datetime.timedelta(hours=7)))

# ==================== Users DB helpers ====================
def get_users_db():
    db = getattr(g, "_users_db", None)
    if db is None:
        db = g._users_db = sqlite3.connect(USERS_DB)
        db.row_factory = sqlite3.Row
    return db

@app.teardown_appcontext
def close_users_db(exception):
    db = getattr(g, "_users_db", None)
    if db is not None:
        db.close()

def ensure_users_schema():
    db = get_users_db()
    db.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            role TEXT NOT NULL DEFAULT 'user',
            email TEXT,
            plant TEXT,
            firstname TEXT,
            lastname TEXT,
            position TEXT,
            section TEXT,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        );
    """)
    db.commit()

def init_admin_if_missing():
    db = get_users_db()
    if not db.execute("SELECT 1 FROM users WHERE username='admin'").fetchone():
        db.execute("""INSERT INTO users (username,password_hash,role,email,firstname,lastname)
                      VALUES (?,?,?,?,?,?)""",
                   ("admin", generate_password_hash("admin123"), "admin",
                    "admin@company.com", "Admin", "Admin"))
        db.commit()
    if not db.execute("SELECT 1 FROM users WHERE username='user'").fetchone():
        db.execute("""INSERT INTO users (username,password_hash,role,email,firstname,lastname)
                      VALUES (?,?,?,?,?,?)""",
                   ("user", generate_password_hash("user123"), "user",
                    "user@company.com", "Normal", "User"))
        db.commit()

# ==================== Per-machine DB ====================
def machine_db_path(machine_id: str) -> Path:
    return BASE_DIR / f"readings_{machine_id}.db"

def get_machine_db(machine_id: str):
    if not machine_id:
        return None
    path = machine_db_path(machine_id)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("""
        CREATE TABLE IF NOT EXISTS readings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT,
            voltage REAL,
            current REAL,
            power REAL,
            energy_kwh REAL,
            frequency REAL,
            pf REAL
        );
    """)
    conn.commit()
    return conn

# ==================== Auth ====================
def login_required(f):
    @wraps(f)
    def wrapped(*args, **kwargs):
        if "user_id" not in session:
            return redirect(url_for("login"))
        return f(*args, **kwargs)
    return wrapped

# --- Idle timeout / auto redirect ---
@app.before_request
def enforce_session_timeout():
    if request.endpoint in {"login", "static"}:
        return
    if "user_id" in session:
        last = session.get("last_seen")
        now = time.time()
        if last is None or (now - float(last)) > 3600:
            session.clear()
            return redirect(url_for("login"))
        else:
            session["last_seen"] = now
    else:
        if request.endpoint not in {"index"}:
            return redirect(url_for("login"))

# ==================== Ingest guard helpers ====================
NUM_FIELDS = ("voltage", "current", "power", "energy_kwh", "frequency", "pf")

def _all_zero_or_none(payload: dict) -> bool:
    for k in NUM_FIELDS:
        v = payload.get(k)
        try:
            if v is None:
                continue
            if float(v) != 0.0:
                return False
        except Exception:
            return False
    return True

def _exists_ts(db: sqlite3.Connection, ts_th: str) -> bool:
    return bool(db.execute("SELECT 1 FROM readings WHERE ts=? LIMIT 1", (ts_th,)).fetchone())

def _is_newer_than_last(db: sqlite3.Connection, ts_th: str) -> bool:
    last = db.execute("SELECT ts FROM readings ORDER BY id DESC LIMIT 1").fetchone()
    if not last:
        return True
    return ts_th > last["ts"]

def _is_same_as_last(db: sqlite3.Connection, payload: dict) -> bool:
    last = db.execute("""
        SELECT voltage, current, power, energy_kwh, frequency, pf
        FROM readings ORDER BY id DESC LIMIT 1
    """).fetchone()
    if not last:
        return False
    for k in ("voltage","current","power","energy_kwh","frequency","pf"):
        v_new = payload.get(k)
        v_old = last[k]
        try:
            if float(v_new or 0) != float(v_old or 0):
                return False
        except Exception:
            return False
    return True

def _save_reading(machine_id: str, payload: dict) -> tuple[bool, str]:
    if not machine_id:
        return (False, "no-machine")
    if _all_zero_or_none(payload):
        return (False, "all-zero")

    ts_th = to_th_str_from_incoming(payload.get("ts"))
    energy_kwh = payload.get("energy_kwh")

    with get_machine_db(machine_id) as db:
        if _exists_ts(db, ts_th):
            return (False, "duplicate-ts")
        if not _is_newer_than_last(db, ts_th):
            return (False, "older-or-equal")
        if _is_same_as_last(db, {**payload, "energy_kwh": energy_kwh}):
            return (False, "same-as-last")

        db.execute("""
            INSERT INTO readings (ts, voltage, current, power, energy_kwh, frequency, pf)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            ts_th,
            payload.get("voltage"),
            payload.get("current"),
            payload.get("power"),
            energy_kwh,
            payload.get("frequency"),
            payload.get("pf"),
        ))
        db.commit()
    return (True, ts_th)

# ==================== MQTT ====================
def on_connect(client, userdata, flags, rc):
    print("[MQTT] Connected:", rc)
    client.subscribe(MQTT_TOPIC)

def on_message(client, userdata, msg):
    try:
        data = json.loads(msg.payload.decode("utf-8"))
    except Exception as e:
        print("[MQTT ERROR] decode:", e)
        return

    # เติม timestamp ถ้าไม่มี (UTC ISO)
    if "ts" not in data or not data.get("ts"):
        data["ts"] = datetime.datetime.utcnow().replace(tzinfo=datetime.timezone.utc).isoformat()

    machine_id = data.get("machine_id")

    # แจ้งเตือนผ่าน Make (ทุกข้อความ)
    try:
        alerts.on_new_reading(
            machine_id = machine_id or "UNKNOWN",
            voltage    = data.get("voltage"),
            current    = data.get("current"),
            power      = data.get("power"),
            energy_kwh = data.get("energy_kwh"),
            frequency  = data.get("frequency"),
            pf         = data.get("pf"),
            ts_iso     = data.get("ts"),
        )
    except Exception as e:
        print("[ALERTS ERROR]", e)

    # บันทึก DB ตามเกณฑ์กรอง
    try:
        _save_reading(machine_id, data)
    except Exception as e:
        print("[DB SAVE ERROR]", e)

def mqtt_worker():
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_BROKER, MQTT_PORT, 60)
    client.loop_forever()

# ==================== Routes: pages ====================
@app.route("/")
def index():
    if "user_id" in session:
        return redirect(url_for("machines"))
    return redirect(url_for("login"))

@app.route("/login", methods=["GET","POST"])
def login():
    ensure_users_schema()
    if request.method == "POST":
        username = request.form.get("username","").strip()
        password = request.form.get("password","")
        db = get_users_db()
        row = db.execute("SELECT id,username,password_hash,role FROM users WHERE username=?",(username,)).fetchone()
        if row and check_password_hash(row["password_hash"], password):
            session.permanent = True
            session["user_id"]=row["id"]
            session["username"]=row["username"]
            session["role"]=row["role"]
            session["last_seen"] = time.time()
            return redirect(url_for("machines"))
        flash("ชื่อผู้ใช้หรือรหัสผ่านไม่ถูกต้อง","error")
    return render_template("login.html", active="login")

@app.route("/logout")
def logout():
    session.clear()
    return redirect(url_for("login"))

@app.route("/profile", methods=["GET","POST"])
@login_required
def profile():
    ensure_users_schema()
    db = get_users_db()

    if request.method == "POST":
        new_pw = request.form.get("new_password","")
        role = session.get("role")

        if role == "admin":
            plant     = request.form.get("plant","").strip()
            firstname = request.form.get("firstname","").strip()
            lastname  = request.form.get("lastname","").strip()
            email     = request.form.get("email","").strip()
            position  = request.form.get("position","").strip()
            section   = request.form.get("section","").strip()
            if new_pw:
                db.execute("UPDATE users SET password_hash=? WHERE id=?",
                           (generate_password_hash(new_pw), session["user_id"]))
            db.execute("""UPDATE users
                          SET plant=?, firstname=?, lastname=?, email=?, position=?, section=?
                          WHERE id=?""",
                       (plant, firstname, lastname, email, position, section, session["user_id"]))
        else:
            if new_pw:
                db.execute("UPDATE users SET password_hash=? WHERE id=?",
                           (generate_password_hash(new_pw), session["user_id"]))
        db.commit()
        return redirect(url_for("profile"))

    profile_row = db.execute("SELECT * FROM users WHERE id=?", (session["user_id"],)).fetchone()
    return render_template("profile.html", profile=profile_row, role=session.get("role"), active="profile")

@app.route("/machines")
@login_required
def machines():
    today = _now_th().strftime("%Y-%m-%d")
    return render_template("machines.html", machines=MACHINES, active="machines", today=today)

@app.route("/machine/<machine_id>")
@login_required
def machine_dashboard(machine_id):
    if machine_id not in MACHINES:
        return redirect(url_for("machines"))
    return render_template("number_machine.html", machine_id=machine_id, active="machines")

# ==================== Routes: APIs ====================
@app.route("/api/machines_status")
def api_machines_status():
    """
    ถ้าไม่มี start/end = realtime:
      - status = จาก last row และเช็ก staleness <= LATEST_STALE_SEC
      - energy_today = last_today - first_today
    ถ้ามี start/end = window:
      - status = มีค่า > 0 อย่างน้อยหนึ่งจุดในช่วง
      - energy = last_in_window - first_in_window (ถ้า hour เฉพาะชั่วโมงเดียวก็ยังเป็น delta)
    """
    start = request.args.get("start")
    end   = request.args.get("end")
    hour  = request.args.get("hour")

    def build_window(start_date: str, end_date: str, hour_str: str | None):
        if not start_date or not end_date:
            return None, None
        if hour_str not in (None, "") and start_date == end_date:
            h = max(0, min(23, int(hour_str)))
            start_ts = f"{start_date} {h:02d}:00:00"
            d0 = datetime.datetime.strptime(start_ts, "%Y-%m-%d %H:%M:%S")
            end_ts = (d0 + datetime.timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
            return start_ts, end_ts
        else:
            start_ts = f"{start_date} 00:00:00"
            d1 = datetime.datetime.strptime(end_date, "%Y-%m-%d")
            end_ts = (d1 + datetime.timedelta(days=1)).strftime("%Y-%m-%d 00:00:00")
            return start_ts, end_ts

    use_filter = bool(start and end)
    win_start, win_end = (None, None)
    if use_filter:
        win_start, win_end = build_window(start, end, hour)

    out = []
    today = _now_th().strftime("%Y-%m-%d")

    for m in MACHINES:
        energy_value = 0.0
        status = "Stop"

        with get_machine_db(m) as db:
            if use_filter and win_start and win_end:
                # energy = last - first ในช่วง
                row_first = db.execute("""
                    SELECT energy_kwh FROM readings
                    WHERE ts >= ? AND ts < ?
                    ORDER BY ts ASC LIMIT 1
                """, (win_start, win_end)).fetchone()
                row_last = db.execute("""
                    SELECT energy_kwh FROM readings
                    WHERE ts >= ? AND ts < ?
                    ORDER BY ts DESC LIMIT 1
                """, (win_start, win_end)).fetchone()

                if row_first and row_last:
                    try:
                        e_first = float(row_first["energy_kwh"] or 0.0)
                        e_last  = float(row_last["energy_kwh"] or 0.0)
                        diff = e_last - e_first
                        energy_value = diff if diff > 0 else 0.0
                    except Exception:
                        energy_value = 0.0
                else:
                    energy_value = 0.0

                row_active = db.execute("""
                    SELECT 1 FROM readings
                    WHERE ts >= ? AND ts < ?
                      AND (IFNULL(voltage,0) > 0 OR IFNULL(current,0) > 0 OR IFNULL(power,0) > 0)
                    LIMIT 1
                """, (win_start, win_end)).fetchone()
                status = "Running" if row_active else "Stop"

            else:
                # --- realtime ---
                # energy_today = last_today - first_today
                row_first_today = db.execute("""
                    SELECT energy_kwh FROM readings
                    WHERE DATE(ts)=?
                    ORDER BY ts ASC LIMIT 1
                """, (today,)).fetchone()

                row_last_any = db.execute("""
                    SELECT ts, voltage, current, power, energy_kwh
                    FROM readings
                    ORDER BY id DESC LIMIT 1
                """).fetchone()

                if row_first_today and row_last_any:
                    try:
                        e_first = float(row_first_today["energy_kwh"] or 0.0)
                        e_last  = float(row_last_any["energy_kwh"] or 0.0)
                        diff = e_last - e_first
                        energy_value = diff if diff > 0 else 0.0
                    except Exception:
                        energy_value = 0.0

                if row_last_any:
                    try:
                        ts = parse_th(row_last_any["ts"])
                        age = (_now_th() - ts).total_seconds()
                    except Exception:
                        age = 999999
                    live = (age <= LATEST_STALE_SEC)
                    active = any([
                        (row_last_any["voltage"] or 0) > 0,
                        (row_last_any["current"] or 0) > 0,
                        (row_last_any["power"]   or 0) > 0
                    ])
                    if live and active:
                        status = "Running"

        cost_value = round(energy_value * 4, 2)

        out.append({
            "machine_id": m,
            "energy_today": energy_value,
            "cost": cost_value,
            "status": status
        })

    return jsonify(out)

@app.route("/api/machines_status_filter")
def api_machines_status_filter():
    """
    โหมด realtime (ไม่มี start/end):
      - ส่ง last row + energy_today (last - first_today) + status ตาม last row สด/ดับ
    โหมด window (มี start/end):
      - ค่า avg ในช่วง
      - energy = last - first ในช่วง
      - status Running ถ้ามีค่า > 0 อย่างน้อยหนึ่งจุด
    """
    machine_id  = request.args.get("machine_id")
    start_date  = request.args.get("start_date")
    end_date    = request.args.get("end_date")
    hour        = request.args.get("hour")

    if not machine_id:
        return jsonify({}), 400

    with get_machine_db(machine_id) as db:
        # -------- realtime --------
        if not (start_date and end_date):
            last = db.execute("""
                SELECT ts, voltage, current, power, energy_kwh, frequency, pf
                FROM readings ORDER BY id DESC LIMIT 1
            """).fetchone()

            today = _now_th().strftime("%Y-%m-%d")
            row0 = db.execute("""
                SELECT energy_kwh FROM readings
                WHERE DATE(ts)=?
                ORDER BY ts ASC LIMIT 1
            """, (today,)).fetchone()

            if not last:
                return jsonify({
                    "mode":"realtime","machine_id":machine_id,"status":"Stop","ts":None,"stale":True,
                    "voltage":0,"current":0,"power":0,"frequency":0,"pf":0,"energy":0.0
                })

            try:
                ts = parse_th(last["ts"])
                age = (_now_th() - ts).total_seconds()
            except Exception:
                age = 999999

            live = (age <= LATEST_STALE_SEC)
            active = any([(last["voltage"] or 0)>0,(last["current"] or 0)>0,(last["power"] or 0)>0])
            status = "Running" if (live and active) else "Stop"

            energy_today = 0.0
            try:
                if row0:
                    energy_today = max(0.0, float((last["energy_kwh"] or 0.0)) - float((row0["energy_kwh"] or 0.0)))
            except Exception:
                energy_today = 0.0

            return jsonify({
                "mode":"realtime","machine_id":machine_id,"status":status,"ts":last["ts"],"stale":not live,
                "voltage":float(last["voltage"] or 0.0),
                "current":float(last["current"] or 0.0),
                "power":float(last["power"] or 0.0),
                "frequency":float(last["frequency"] or 0.0),
                "pf":float(last["pf"] or 0.0),
                "energy":energy_today
            })

        # -------- window --------
        def as_window(s_date: str, e_date: str, h: str | None):
            if h not in (None, "") and s_date == e_date:
                h_i = max(0, min(23, int(h)))
                s_ts = f"{s_date} {h_i:02d}:00:00"
                d0 = datetime.datetime.strptime(s_ts, "%Y-%m-%d %H:%M:%S")
                e_ts = (d0 + datetime.timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
                return s_ts, e_ts
            else:
                s_ts = f"{s_date} 00:00:00"
                d1  = datetime.datetime.strptime(e_date, "%Y-%m-%d")
                e_ts = (d1 + datetime.timedelta(days=1)).strftime("%Y-%m-%d 00:00:00")
                return s_ts, e_ts

        win_start, win_end = as_window(start_date, end_date, hour)

        agg = db.execute("""
            SELECT
              AVG(IFNULL(voltage,0))   AS v_avg,
              AVG(IFNULL(current,0))   AS i_avg,
              AVG(IFNULL(power,0))     AS w_avg,
              AVG(IFNULL(frequency,0)) AS hz_avg,
              AVG(IFNULL(pf,0))        AS pf_avg
            FROM readings
            WHERE ts >= ? AND ts < ?
        """, (win_start, win_end)).fetchone()

        row_first = db.execute("""
            SELECT energy_kwh FROM readings
            WHERE ts >= ? AND ts < ?
            ORDER BY ts ASC LIMIT 1
        """, (win_start, win_end)).fetchone()
        row_last = db.execute("""
            SELECT energy_kwh FROM readings
            WHERE ts >= ? AND ts < ?
            ORDER BY ts DESC LIMIT 1
        """, (win_start, win_end)).fetchone()

        e_win = 0.0
        if row_first and row_last:
            try:
                e_win = float(row_last["energy_kwh"] or 0.0) - float(row_first["energy_kwh"] or 0.0)
                if e_win < 0: e_win = 0.0
            except Exception:
                e_win = 0.0

        row_active = db.execute("""
            SELECT 1 FROM readings
            WHERE ts >= ? AND ts < ?
              AND (IFNULL(voltage,0) > 0 OR IFNULL(current,0) > 0 OR IFNULL(power,0) > 0)
            LIMIT 1
        """, (win_start, win_end)).fetchone()
        status = "Running" if row_active else "Stop"

        return jsonify({
            "mode":"window","machine_id":machine_id,"status":status,
            "window":{"start":win_start,"end":win_end,"hour":hour},
            "voltage":float(agg["v_avg"] or 0.0),
            "current":float(agg["i_avg"] or 0.0),
            "power":float(agg["w_avg"] or 0.0),
            "frequency":float(agg["hz_avg"] or 0.0),
            "pf":float(agg["pf_avg"] or 0.0),
            "energy":e_win
        })

@app.route("/api/readings", methods=["POST"])
def api_readings():
    data = request.get_json(silent=True) or {}
    machine_id = data.get("machine_id")
    if not machine_id:
        return jsonify({"ok": False, "error": "machine_id required"})

    saved, info = _save_reading(machine_id, data)

    # แจ้งเตือนผ่าน Make แม้จะไม่บันทึก (เช่น all-zero ถูกทิ้ง)
    try:
        alerts.on_new_reading(
            machine_id = machine_id,
            voltage    = data.get("voltage"),
            current    = data.get("current"),
            power      = data.get("power"),
            energy_kwh = data.get("energy_kwh"),
            frequency  = data.get("frequency"),
            pf         = data.get("pf"),
            ts_iso     = data.get("ts"),
        )
    except Exception as e:
        print("[ALERTS ERROR] /api/readings", e)

    return jsonify({"ok": bool(saved), "machine_id": machine_id, "info": info})

@app.route("/api/latest")
def api_latest():
    machine_id = request.args.get("machine_id")
    if not machine_id:
        return jsonify({})
    with get_machine_db(machine_id) as db:
        row = db.execute("""
            SELECT ts, voltage, current, power, energy_kwh, frequency, pf
            FROM readings ORDER BY id DESC LIMIT 1
        """).fetchone()

    if not row:
        return jsonify({
            "ts": None,
            "voltage": 0,
            "current": 0,
            "power": 0,
            "energy_kwh": 0,
            "frequency": 0,
            "pf": 0
        })

    try:
        ts = parse_th(row["ts"])
        age = (_now_th() - ts).total_seconds()
    except Exception:
        age = 999999

    if age > LATEST_STALE_SEC:
        return jsonify({
            "ts": row["ts"],
            "voltage": 0,
            "current": 0,
            "power": 0,
            "energy_kwh": 0,
            "frequency": 0,
            "pf": 0
        })

    return jsonify(dict(row))

@app.route("/api/history")
def api_history():
    machine_id = request.args.get("machine_id", "MCC1-1")
    n = int(request.args.get("n", 300))

    start = request.args.get("start")
    end   = request.args.get("end")
    hour  = request.args.get("hour")

    def build_window(start_date: str, end_date: str, hour_str: str | None):
        if not start_date or not end_date:
            return None, None
        if hour_str not in (None, "") and start_date == end_date:
            try:
                h = max(0, min(23, int(hour_str)))
            except Exception:
                h = 0
            start_ts = f"{start_date} {h:02d}:00:00"
            dt0 = datetime.datetime.strptime(start_ts, "%Y-%m-%d %H:%M:%S")
            dt1 = dt0 + datetime.timedelta(hours=1)
            end_ts = dt1.strftime("%Y-%m-%d %H:%M:%S")
            return start_ts, end_ts
        else:
            start_ts = f"{start_date} 00:00:00"
            try:
                d1 = datetime.datetime.strptime(end_date, "%Y-%m-%d")
                d2 = d1 + datetime.timedelta(days=1)
                end_ts = d2.strftime("%Y-%m-%d 00:00:00")
            except Exception:
                end_ts = f"{end_date} 23:59:59"
            return start_ts, end_ts

    use_filter = bool(start and end)
    win_start, win_end = (None, None)
    if use_filter:
        win_start, win_end = build_window(start, end, hour)

    with get_machine_db(machine_id) as db:
        if use_filter and win_start and win_end:
            rows = db.execute("""
                SELECT ts, voltage, current, power, energy_kwh, frequency, pf
                FROM readings
                WHERE ts >= ? AND ts < ?
                ORDER BY ts ASC
            """, (win_start, win_end)).fetchall()
            return jsonify([dict(r) for r in rows])

        rows = db.execute("""
            SELECT ts, voltage, current, power, energy_kwh, frequency, pf
            FROM readings
            ORDER BY id DESC
            LIMIT ?
        """, (n,)).fetchall()
        return jsonify([dict(r) for r in rows])

@app.route("/api/monthly")
def api_monthly():
    machine_id = request.args.get("machine_id")
    if not machine_id:
        return jsonify([])

    now = _now_th()
    year  = request.args.get("year",  str(now.year))
    month = request.args.get("month", f"{now.month:02d}")

    with get_machine_db(machine_id) as db:
        rows = db.execute("""
            SELECT DATE(ts) AS day,
                   MIN(ts)  AS ts,
                   voltage, current, power, energy_kwh, frequency, pf
            FROM readings
            WHERE strftime('%Y', ts)=? AND strftime('%m', ts)=?
            GROUP BY day
            ORDER BY day ASC
        """, (str(year), month)).fetchall()
        return jsonify([dict(r) for r in rows])

# ==================== Main ====================
if __name__ == "__main__":
    with app.app_context():
        ensure_users_schema()
        init_admin_if_missing()

    # watchdog missing-signal
    alerts.start_watchdog(MACHINES)

    threading.Thread(target=mqtt_worker, daemon=True).start()

    app.jinja_env.auto_reload = True
    app.config["TEMPLATES_AUTO_RELOAD"] = True

    app.run(host="0.0.0.0", port=5000, debug=True, use_reloader=False)

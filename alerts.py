# alerts.py
# แจ้งเตือนผ่าน Make (Integromat) เมื่อ:
# 1) Voltage/Current = 0 ต่อเนื่องเกินเกณฑ์
# 2) อุปกรณ์ไม่ส่งค่ามาเลยตามเวลาที่กำหนด (offline/heartbeat)

from __future__ import annotations
import time
import threading
import requests
from dataclasses import dataclass
from typing import Optional, Dict, Any, Iterable
from datetime import datetime, timezone

# ---------- CONFIG ----------
MAKE_WEBHOOK_URL: str = "https://hook.eu2.make.com/h0imse5s4ge6w5gteh9jjeamcmgcyhe3"
REQUEST_TIMEOUT_S = 6

# ศูนย์ต่อเนื่องกี่วิถึงถือว่าดับจริง (กันวูบ)
ZERO_GRACE_SECS   = 10

# ไม่ส่งค่าเกินกี่วิถึงถือว่า offline
HEARTBEAT_TIMEOUT_SECS = 10

# คูดาวน์ (วินาที) ก่อนส่งซ้ำต่อเครื่อง
COOLDOWN_SECS     = 300

# จะส่ง "recovered" เมื่อกลับมาออนไลน์ไหม
SEND_RECOVERY     = True
# ---------------------------

# Thai time formatter
try:
    from zoneinfo import ZoneInfo
    _TH = ZoneInfo("Asia/Bangkok")
except Exception:
    _TH = None

def _fmt_th(ts_iso: Optional[str]) -> str:
    if not ts_iso:
        dt_utc = datetime.utcnow().replace(tzinfo=timezone.utc)
    else:
        s = ts_iso.replace("Z", "").replace("T", " ")
        try:
            dt_utc = datetime.fromisoformat(s)
            if dt_utc.tzinfo is None:
                dt_utc = dt_utc.replace(tzinfo=timezone.utc)
        except Exception:
            dt_utc = datetime.utcnow().replace(tzinfo=timezone.utc)
    if _TH:
        dt_th = dt_utc.astimezone(_TH)
    else:
        dt_th = dt_utc.astimezone(timezone.utc)
    return dt_th.strftime("%Y-%m-%d %H:%M:%S")

@dataclass
class _MachineState:
    # 0-detection
    zero_since: Optional[float] = None
    last_zero_alert_at: float = 0.0

    # heartbeat/offline
    last_seen_ts: float = 0.0
    offline_alerted: bool = False
    last_offline_alert_at: float = 0.0

_state: Dict[str, _MachineState] = {}
_state_lock = threading.Lock()

_monitored: set[str] = set()
_watchdog_started = False

def _now_ts() -> float:
    return time.time()

def _notify_make(payload: Dict[str, Any]) -> None:
    url = MAKE_WEBHOOK_URL.strip()
    if not url:
        print("[ALERT] MAKE_WEBHOOK_URL is empty. Skip push.")
        return
    try:
        r = requests.post(url, json=payload, timeout=REQUEST_TIMEOUT_S)
        r.raise_for_status()
        print("[ALERT] pushed to Make OK:", payload.get("reason"))
    except Exception as e:
        print("[ALERT] push error:", e)

def _notify_reason(
    machine_id: str,
    reason: str,
    voltage: float = 0.0,
    current: float = 0.0,
    power: float = 0.0,
    energy_kwh: float = 0.0,
    frequency: float = 0.0,
    pf: float = 0.0,
    ts_iso: Optional[str] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> None:
    payload = {
        "machine_id": machine_id,
        "reason": reason,
        "voltage": float(voltage or 0.0),
        "current": float(current or 0.0),
        "power": float(power or 0.0),
        "energy_kwh": float(energy_kwh or 0.0),
        "frequency": float(frequency or 0.0),
        "pf": float(pf or 0.0),
        # ส่งทั้ง ISO และ TH (อ่านง่ายใน LINE)
        "ts": ts_iso or datetime.now(timezone.utc).isoformat(),
        "ts_th": _fmt_th(ts_iso),
    }
    if extra:
        payload["extra"] = extra
    _notify_make(payload)

def on_new_reading(
    machine_id: str,
    voltage: Optional[float],
    current: Optional[float],
    power: Optional[float] = None,
    energy_kwh: Optional[float] = None,
    frequency: Optional[float] = None,
    pf: Optional[float] = None,
    ts_iso: Optional[str] = None,
) -> None:
    """เรียกทุกครั้งที่มี message เข้ามาจาก MQTT/HTTP"""
    v = float(voltage or 0.0)
    i = float(current or 0.0)
    p = float(power or 0.0)
    e = float(energy_kwh or 0.0)
    hz = float(frequency or 0.0)
    pf_ = float(pf or 0.0)

    now = _now_ts()

    with _state_lock:
        st = _state.setdefault(machine_id, _MachineState())
        # อัปเดต heartbeat
        st.last_seen_ts = now

        # ถ้าเคยแจ้ง offline อยู่ แล้วกลับมาส่งค่าอีกครั้ง → ส่ง recovered
        if st.offline_alerted and SEND_RECOVERY:
            _notify_reason(machine_id, "recovered", v, i, p, e, hz, pf_, ts_iso)
        st.offline_alerted = False  # clear สถานะ

        # ตรวจ 0 ต่อเนื่อง
        is_zero = (v == 0.0) or (i == 0.0)
        if is_zero:
            if st.zero_since is None:
                st.zero_since = now
            long_enough = (now - st.zero_since) >= ZERO_GRACE_SECS
            cooled_down = (now - st.last_zero_alert_at) >= COOLDOWN_SECS
            if long_enough and cooled_down:
                reason = "voltage_zero" if v == 0.0 else "current_zero"
                _notify_reason(machine_id, reason, v, i, p, e, hz, pf_, ts_iso)
                st.last_zero_alert_at = now
        else:
            st.zero_since = None

def start_watchdog(monitored_ids: Iterable[str], tick_secs: int = 1) -> None:
    """สตาร์ทเธรดตรวจ heartbeat ของแต่ละเครื่อง"""
    global _watchdog_started
    with _state_lock:
        _monitored.clear()
        _monitored.update(monitored_ids or [])
        if _watchdog_started:
            return
        _watchdog_started = True

    def _loop():
        while True:
            now = _now_ts()
            with _state_lock:
                for mid in list(_monitored):
                    st = _state.setdefault(mid, _MachineState())
                    if st.last_seen_ts <= 0:
                        # ยังไม่เคยเห็นเครื่องนี้ส่งค่าเลย → ยังไม่แจ้ง offline
                        continue
                    idle = now - st.last_seen_ts
                    if (idle >= HEARTBEAT_TIMEOUT_SECS
                        and not st.offline_alerted
                        and (now - st.last_offline_alert_at) >= COOLDOWN_SECS):
                        # แจ้ง offline
                        _notify_reason(mid, "offline")
                        st.offline_alerted = True
                        st.last_offline_alert_at = now
                        # reset 0-detection
                        st.zero_since = None
            time.sleep(tick_secs)

    t = threading.Thread(target=_loop, daemon=True)
    t.start()

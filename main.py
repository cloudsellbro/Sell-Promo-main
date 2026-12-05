import asyncio
import html as py_html
import json
import os
import random
import re
import time
from datetime import datetime, timedelta, timezone

import aiohttp
from aiohttp import web
from telethon import Button, TelegramClient, events, utils
from telethon.errors import (
    AuthKeyUnregisteredError,
    ChannelPrivateError,
    ChatAdminRequiredError,
    ChatWriteForbiddenError,
    FloodWaitError,
    InputUserDeactivatedError,
    MessageIdInvalidError,
    MessageNotModifiedError,
    PasswordHashInvalidError,
    PeerFloodError,
    PeerIdInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    RPCError,
    SessionPasswordNeededError,
    SessionRevokedError,
    SlowModeWaitError,
    UserBannedInChannelError,
    UserDeactivatedBanError,
    UserDeactivatedError,
    UserIsBlockedError,
)
from telethon.extensions import html as tg_html
from telethon.sessions import StringSession
from telethon.tl.functions.account import GetAuthorizationsRequest
from telethon.tl.functions.messages import (
    CheckChatInviteRequest,
    GetDialogFiltersRequest,
    ImportChatInviteRequest,
)
from telethon.tl.types import (
    Channel,
    Chat,
    ChatInviteAlready,
    DialogFilter,
    DialogFilterChatlist,
    MessageEmpty,
)

# ==================== ENV CONFIG ====================
BOT_API_ID = int(os.environ.get("BOT_API_ID", "0"))
BOT_API_HASH = os.environ.get("BOT_API_HASH", "")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "0"))
BACKUP_CHAT_ID = os.environ.get("BACKUP_CHAT_ID", "").strip()
PORT = int(os.environ.get("PORT", "10000"))

DB_FILE = "db.json"
IST = timezone(timedelta(hours=5, minutes=30))
MAX_REPLIED_STORE = 5000
MAX_AD_SLOTS = 5
BOT_START_TS = time.time()

# ==================== GLOBAL STATE ====================
bot = TelegramClient("bot_session", BOT_API_ID, BOT_API_HASH)
BOT_USERNAME = "is bot"
db = {"authorized_users": [], "users": {}, "backup_msg_id": 0, "known_users": {}}
runtime = {}
backup_task: asyncio.Task | None = None
cloud_status = "Local Only (BACKUP_CHAT_ID not set)"


# ==================== HELPERS & FORMATTERS ====================
def esc(text) -> str:
    return py_html.escape(str(text or ""))


def now_ist() -> datetime:
    return datetime.now(IST)


def fmt_ist(ts: float) -> str:
    if not ts:
        return "Never"
    return datetime.fromtimestamp(ts, IST).strftime("%d %b, %I:%M %p IST")


def fmt_time_short(ts: float) -> str:
    if not ts:
        return "--:--"
    return datetime.fromtimestamp(ts, IST).strftime("%I:%M %p IST")


def fmt_countdown(target_ts: float) -> str:
    if not target_ts:
        return "Paused"
    rem = int(target_ts - time.time())
    if rem <= 10:
        return "Starting now..."
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"in {h}h {m}m"
    if m:
        return f"in {m}m"
    return f"in {s}s"


def fmt_interval(mins: int) -> str:
    h, m = divmod(int(mins), 60)
    if h and m:
        return f"{h}h {m}m"
    if h:
        return f"{h}h"
    return f"{m}m"


def fmt_uptime(sec: float) -> str:
    sec = int(max(0, sec))
    d, rem = divmod(sec, 86400)
    h, rem = divmod(rem, 3600)
    m, _ = divmod(rem, 60)
    parts = []
    if d:
        parts.append(f"{d}d")
    if h or d:
        parts.append(f"{h}h")
    parts.append(f"{m}m")
    return " ".join(parts)


def make_bar(done: int, total: int, width: int = 10) -> str:
    if total <= 0:
        return "░" * width + " 0%"
    ratio = min(1.0, max(0.0, done / total))
    filled = int(round(ratio * width))
    pct = int(round(ratio * 100))
    return f"{'█' * filled}{'░' * (width - filled)} {pct}%"


def get_group_link(entity, gid: int) -> str:
    uname = getattr(entity, "username", None)
    if uname:
        return f"https://t.me/{uname}"
    s = str(gid)
    if s.startswith("-100"):
        return f"https://t.me/c/{s[4:]}/1"
    return ""


def fmt_group_link(name: str, link: str, gid: int = 0) -> str:
    safe_name = esc(name or str(gid))
    if link:
        return f'<a href="{esc(link)}">{safe_name}</a>'
    return f"<b>{safe_name}</b> (<code>{gid}</code>)" if gid else f"<b>{safe_name}</b>"


def explain_error(e: Exception) -> str:
    if isinstance(e, ChatWriteForbiddenError):
        return "Muted / Admin-Only Chat"
    if isinstance(e, UserBannedInChannelError):
        return "Banned / Restricted in Group"
    if isinstance(e, ChannelPrivateError):
        return "Kicked / Private Group"
    if isinstance(e, ChatAdminRequiredError):
        return "Admin Permission Required"
    if isinstance(e, SlowModeWaitError):
        return f"Slowmode ({e.seconds}s)"
    if isinstance(e, FloodWaitError):
        return f"Telegram FloodWait ({e.seconds}s)"
    if isinstance(e, PeerFloodError):
        return "Account Spam-Flagged (PeerFlood)"
    if isinstance(e, RPCError):
        msg = (getattr(e, "message", "") or "").upper()
        mapping = {
            "CHAT_SEND_PLAIN_FORBIDDEN": "Text Messages Restricted",
            "CHAT_SEND_MEDIA_FORBIDDEN": "Media/Links Restricted",
            "CHAT_GUEST_SEND_FORBIDDEN": "Group Join Required First",
            "TOPIC_CLOSED": "Topic Closed",
            "USER_BANNED_IN_CHANNEL": "Banned / Muted in Group",
            "CHAT_RESTRICTED": "Group Restricted by Telegram",
            "CHAT_FORWARDS_RESTRICTED": "Forwards Restricted",
            "ALLOW_PAYMENT_REQUIRED": "Paid Message Required",
        }
        for key, label in mapping.items():
            if key in msg:
                return label
        return msg.replace("_", " ").title() if msg else type(e).__name__
    return type(e).__name__


def extract_otp_codes(text: str) -> list[str]:
    return re.findall(r"\b\d{5}\b", text or "")


# ==================== DATA MODEL ====================
def default_user_data() -> dict:
    return {
        "api_id": 0,
        "api_hash": "",
        "session_string": "",
        "account_name": "Not Logged In",
        "phone": "Unknown",
        "mode": "all",  # all | folder | links
        "folder_name": "Sell",
        "custom_links": [],
        "blacklist": [],
        "auto_blacklist": False,
        "ad_text": "",
        "ads": [],
        "ad_rotation": "single",     # single | cycle | per_group
        "ad_cycle_idx": 0,
        "link_preview": False,
        "running": False,
        "live_msg_id": 0,
        "interval_minutes": 120,
        "jitter_minutes": 10,
        "min_delay": 0,
        "max_delay": 0,
        "watcher_depth": 3,
        "watcher_alerts": False,     # Silent by default
        "delete_check_enabled": True,
        "watched": {},
        "schedule_mode": "24h",      # 24h | window
        "window_start": "09:00",
        "window_end": "22:00",
        "dm_reply_enabled": True,
        "lead_notify_enabled": True,
        "lead_alert_target": None,   # int user_id or "@username" or None (fallback to current chat)
        "lead_alert_label": "",
        "dm_reply_text": "Dm on @Heb47",
        "replied_users": [],
        "stats": {
            "total_runs": 0,
            "total_sent": 0,
            "total_failed": 0,
            "total_skipped": 0,
            "total_deleted": 0,
            "watcher_sent": 0,
            "total_dm_replies": 0,
            "last_run_ts": 0,
            "last_summary_line": "No runs yet",
            "last_report": "Abhi tak koi broadcast nahi hua.",
            "failed_log": [],
            "deleted_log": [],
        },
    }


def get_user(uid: int) -> dict:
    key = str(uid)
    base = default_user_data()
    if key not in db["users"]:
        db["users"][key] = base
    else:
        u = db["users"][key]
        for k, v in base.items():
            if k not in u:
                u[k] = v
        for sk, sv in base["stats"].items():
            if sk not in u["stats"]:
                u["stats"][sk] = sv
        if not u.get("ads") and (u.get("ad_text") or "").strip():
            u["ads"] = [u["ad_text"]]
    return db["users"][key]


def get_user_ads(u: dict) -> list[str]:
    ads = [a for a in (u.get("ads") or []) if (a or "").strip()]
    if not ads and (u.get("ad_text") or "").strip():
        ads = [u["ad_text"]]
        u["ads"] = ads
    return ads


def pick_ad_for_run(u: dict) -> str:
    ads = get_user_ads(u)
    if not ads:
        return ""
    rot = u.get("ad_rotation", "single")
    if rot == "cycle" and len(ads) > 1:
        idx = int(u.get("ad_cycle_idx", 0)) % len(ads)
        u["ad_cycle_idx"] = (idx + 1) % len(ads)
        return ads[idx]
    return ads[0]


def pick_ad_for_group(u: dict, run_ad: str) -> str:
    ads = get_user_ads(u)
    if not ads:
        return run_ad
    if u.get("ad_rotation") == "per_group" and len(ads) > 1:
        return random.choice(ads)
    return run_ad


def get_rt(uid: int) -> dict:
    if uid not in runtime:
        runtime[uid] = {
            "client": None,
            "me_id": 0,
            "lock": asyncio.Lock(),
            "hud_lock": asyncio.Lock(),
            "cancel_event": asyncio.Event(),
            "broadcasting": False,
            "live_progress": None,
            "next_run_ts": 0.0,
            "state": None,
            "temp": {},
            "watcher_busy": set(),
            "otp_listen_until": 0.0,
            "dead_alerted": False,
        }
    return runtime[uid]


def is_authorized(uid: int) -> bool:
    return uid == OWNER_ID or uid in db["authorized_users"]


def is_valid_group_entity(ent) -> bool:
    if isinstance(ent, Chat):
        return True
    if isinstance(ent, Channel) and (
        getattr(ent, "megagroup", False) or getattr(ent, "gigagroup", False)
    ):
        return True
    return False


async def safe_edit(event, text, buttons=None, parse_mode="html", link_preview=False):
    try:
        await event.edit(text, buttons=buttons, parse_mode=parse_mode, link_preview=link_preview)
    except MessageNotModifiedError:
        pass
    except Exception:
        pass


# ==================== ALERT TARGET RESOLVER ====================
def alert_target_display(u: dict, uid: int) -> str:
    lbl = (u.get("lead_alert_label") or "").strip()
    raw = u.get("lead_alert_target")
    if lbl:
        return lbl
    if raw:
        return str(raw)
    return f"Current Chat ({uid})"


async def resolve_alert_target(u: dict, fallback_uid: int):
    raw = u.get("lead_alert_target")
    if not raw:
        return fallback_uid
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str):
        s = raw.strip()
        if re.fullmatch(r"-?\d+", s):
            val = int(s)
            u["lead_alert_target"] = val
            return val
        uname = s.lstrip("@").lower()
        known_id = db.get("known_users", {}).get(uname)
        if known_id:
            u["lead_alert_target"] = int(known_id)
            u["lead_alert_label"] = f"@{s.lstrip('@')} ({known_id})"
            save_db()
            return int(known_id)
        try:
            ent = await bot.get_entity(uname)
            u["lead_alert_target"] = ent.id
            u["lead_alert_label"] = f"@{s.lstrip('@')} ({ent.id})"
            save_db()
            return ent.id
        except Exception:
            return f"@{s.lstrip('@')}"
    return fallback_uid


async def send_alert_safe(target, text: str) -> tuple[bool, str]:
    """Sends a bot message to target (int ID or @username) and returns (ok, error_reason)."""
    try:
        await bot.send_message(target, text, parse_mode="html", link_preview=False)
        return True, ""
    except UserIsBlockedError:
        return False, "Us account ne bot ko BLOCK kar rakha hai. Unblock karke /start dabao."
    except (PeerIdInvalidError, InputUserDeactivatedError, ValueError) as e:
        return (
            False,
            f"Us Main ID se abhi tak {BOT_USERNAME} par /start nahi bheja gaya (ya username/ID galat hai).",
        )
    except RPCError as e:
        msg = (getattr(e, "message", "") or str(e)).upper()
        if "USER_IS_BLOCKED" in msg or "PEER_ID_INVALID" in msg or "BOT_INITIATED" in msg or "CAN'T INITIATE" in msg:
            return False, f"Us Main ID se pehle {BOT_USERNAME} par /start bhejo!"
        return False, str(e)
    except Exception as e:
        return False, str(e)


# ==================== TIME WINDOW & JITTER MATH ====================
def parse_hhmm(s: str) -> tuple[int, int]:
    h, m = s.split(":")
    return int(h), int(m)


def is_within_window(u: dict, dt: datetime | None = None) -> bool:
    if u.get("schedule_mode", "24h") != "window":
        return True
    dt = dt or now_ist()
    sh, sm = parse_hhmm(u["window_start"])
    eh, em = parse_hhmm(u["window_end"])
    now_m = dt.hour * 60 + dt.minute
    start_m = sh * 60 + sm
    end_m = eh * 60 + em
    if start_m <= end_m:
        return start_m <= now_m < end_m
    return now_m >= start_m or now_m < end_m


def next_window_open_ts(u: dict, dt: datetime | None = None) -> float:
    dt = dt or now_ist()
    sh, sm = parse_hhmm(u["window_start"])
    start_dt = dt.replace(hour=sh, minute=sm, second=0, microsecond=0)
    if start_dt <= dt:
        start_dt += timedelta(days=1)
    return start_dt.timestamp() + random.randint(30, 180)


def calc_next_run(u: dict, base_ts: float) -> float:
    base_sec = max(60, int(u["interval_minutes"]) * 60)
    jitter_sec = int(u.get("jitter_minutes", 0)) * 60
    if jitter_sec > 0:
        max_j = min(jitter_sec, max(30, base_sec // 3))
        offset = random.randint(-max_j, max_j)
    else:
        offset = 0
    candidate = base_ts + max(60, base_sec + offset)
    cand_dt = datetime.fromtimestamp(candidate, IST)
    if not is_within_window(u, cand_dt):
        return next_window_open_ts(u, cand_dt)
    return candidate


def recalc_user_next_run(uid: int):
    u = get_user(uid)
    rt = get_rt(uid)
    if not u.get("running"):
        rt["next_run_ts"] = 0.0
        return
    now = time.time()
    last_ts = float(u["stats"].get("last_run_ts") or 0)
    if last_ts > 0:
        target = calc_next_run(u, last_ts)
        if target <= now:
            rt["next_run_ts"] = (now + random.randint(25, 60)) if is_within_window(u) else next_window_open_ts(u)
        else:
            rt["next_run_ts"] = target
    else:
        rt["next_run_ts"] = calc_next_run(u, now) if is_within_window(u) else next_window_open_ts(u)


# ==================== DB PERSISTENCE (LOCAL + TELEGRAM BACKUP CHANNEL) ====================
def write_db_local():
    tmp_path = DB_FILE + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(db, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, DB_FILE)


def load_db_local():
    global db
    if os.path.exists(DB_FILE):
        try:
            with open(DB_FILE, "r", encoding="utf-8") as f:
                loaded = json.load(f)
            if isinstance(loaded, dict):
                db.update(loaded)
        except Exception as e:
            print(f"[DB Load Error] {e}")
    db.setdefault("authorized_users", [])
    db.setdefault("users", {})
    db.setdefault("backup_msg_id", 0)
    db.setdefault("known_users", {})
    if OWNER_ID not in db["authorized_users"]:
        db["authorized_users"].append(OWNER_ID)


async def restore_db_from_telegram():
    global cloud_status
    if not BACKUP_CHAT_ID:
        cloud_status = "Local Only"
        return False

    base_url = f"https://api.telegram.org/bot{BOT_TOKEN}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{base_url}/getChat", params={"chat_id": BACKUP_CHAT_ID}, timeout=20
            ) as r:
                data = await r.json()
            if not data.get("ok"):
                cloud_status = f"Channel Err: {data.get('description', 'Unknown')[:25]}"
                return False

            pinned = data.get("result", {}).get("pinned_message")
            if not pinned or "document" not in pinned:
                cloud_status = "Connected (Fresh DB)"
                return False

            file_id = pinned["document"]["file_id"]
            async with session.get(
                f"{base_url}/getFile", params={"file_id": file_id}, timeout=20
            ) as r2:
                finfo = await r2.json()
            if not finfo.get("ok"):
                cloud_status = "Restore Failed"
                return False

            fpath = finfo["result"]["file_path"]
            file_url = f"https://api.telegram.org/file/bot{BOT_TOKEN}/{fpath}"
            async with session.get(file_url, timeout=30) as r3:
                raw_bytes = await r3.read()

            parsed = json.loads(raw_bytes.decode("utf-8"))
            if isinstance(parsed, dict) and "users" in parsed:
                with open(DB_FILE, "wb") as f:
                    f.write(raw_bytes)
                load_db_local()
                db["backup_msg_id"] = pinned.get("message_id", db.get("backup_msg_id", 0))
                cloud_status = "Active (Restored)"
                return True
            cloud_status = "Connected"
            return False
    except Exception as e:
        cloud_status = f"Restore Err ({type(e).__name__})"
        print(f"[Cloud Restore Error] {e}")
        return False


async def backup_db_to_telegram():
    global cloud_status
    if not BACKUP_CHAT_ID:
        return False

    write_db_local()
    base_url = f"https://api.telegram.org/bot{BOT_TOKEN}"
    old_msg_id = db.get("backup_msg_id", 0)
    try:
        async with aiohttp.ClientSession() as session:
            form = aiohttp.FormData()
            form.add_field("chat_id", str(BACKUP_CHAT_ID))
            form.add_field(
                "caption",
                f"#MULTIBOT_DB | {fmt_ist(time.time())} | Users: {len(db['authorized_users'])}",
            )
            with open(DB_FILE, "rb") as f:
                form.add_field(
                    "document", f.read(), filename="db.json", content_type="application/json"
                )
            async with session.post(f"{base_url}/sendDocument", data=form, timeout=30) as r:
                res = await r.json()
            if not res.get("ok"):
                cloud_status = f"Backup Err: {res.get('description', '')[:25]}"
                return False

            new_msg_id = res["result"]["message_id"]
            await session.post(
                f"{base_url}/pinChatMessage",
                data={
                    "chat_id": str(BACKUP_CHAT_ID),
                    "message_id": str(new_msg_id),
                    "disable_notification": "true",
                },
                timeout=15,
            )
            if old_msg_id and old_msg_id != new_msg_id:
                await session.post(
                    f"{base_url}/deleteMessage",
                    data={"chat_id": str(BACKUP_CHAT_ID), "message_id": str(old_msg_id)},
                    timeout=15,
                )
            db["backup_msg_id"] = new_msg_id
            write_db_local()
            cloud_status = f"Synced ({now_ist().strftime('%I:%M %p')})"
            return True
    except Exception as e:
        cloud_status = f"Backup Err ({type(e).__name__})"
        print(f"[Cloud Backup Error] {e}")
        return False


async def _debounced_cloud_backup():
    await asyncio.sleep(6)
    await backup_db_to_telegram()


def save_db(immediate_cloud=False):
    global backup_task
    write_db_local()
    if not BACKUP_CHAT_ID:
        return
    try:
        if immediate_cloud:
            if backup_task and not backup_task.done():
                backup_task.cancel()
            asyncio.create_task(backup_db_to_telegram())
        else:
            if backup_task is None or backup_task.done():
                backup_task = asyncio.create_task(_debounced_cloud_backup())
    except RuntimeError:
        pass


# ==================== PERMANENT PINNED LIVE PROMO HUD ====================
def mode_display(u: dict) -> str:
    m = u.get("mode", "all")
    if m == "all":
        return "All Joined Groups"
    if m == "folder":
        return f"Folder: {u.get('folder_name', 'Sell')}"
    return f"Custom Links ({len(u.get('custom_links', []))})"


def schedule_display(u: dict) -> str:
    if u.get("schedule_mode", "24h") == "24h":
        return "24/7 Active"
    return f"{u['window_start']}–{u['window_end']} IST"


def delay_display(u: dict) -> str:
    if u["min_delay"] == 0 and u["max_delay"] == 0:
        return "0s (No Delay)"
    if u["min_delay"] == u["max_delay"]:
        return f"{u['min_delay']}s"
    return f"{u['min_delay']}s–{u['max_delay']}s"


def watcher_display(u: dict) -> str:
    d = int(u.get("watcher_depth", 3))
    return f"Top {d} → Send on {d+1}th" if d > 0 else "OFF"


def rotation_display(u: dict) -> str:
    cnt = len(get_user_ads(u))
    r = u.get("ad_rotation", "single")
    lbl = {"single": "Single", "cycle": "Rotate/Run", "per_group": "Random/Group"}.get(r, r)
    return f"{cnt} Ad{'s' if cnt != 1 else ''} ({lbl})"


def build_live_hud(uid: int) -> tuple[str, list]:
    u = get_user(uid)
    rt = get_rt(uid)
    connected = bool(rt.get("client") and rt["client"].is_connected())
    acc_dot = "🟢" if connected else "🔴"
    st = u["stats"]
    w_len = len(u.get("watched", {}))

    if rt["broadcasting"] and rt.get("live_progress"):
        lp = rt["live_progress"]
        phase = lp.get("phase", "Sending")
        bar = make_bar(lp["done"], lp["total"])
        text = (
            f"<b>📡 LIVE PROMO MONITOR — BROADCASTING</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Account:</b> {acc_dot} {esc(u['account_name'])}\n"
            f"<b>Trigger:</b> <code>{esc(lp['source'])}</code> | <b>Target:</b> <code>{esc(mode_display(u))}</code>\n\n"
            f"<code>{bar}</code> ({lp['done']}/{lp['total']})\n"
            f"✅ Sent: <b>{lp['sent']}</b>  |  👁 Watch-Skip: <b>{lp['skip']}</b>  |  ❌ Fail: <b>{lp['fail']}</b>\n"
            f"<b>Status:</b> <code>{esc(phase)}</code>\n"
            f"<b>Current:</b> <code>{esc(lp['current'][:38])}</code>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>Updated: {now_ist().strftime('%I:%M:%S %p IST')}</i>"
        )
        btns = [
            [Button.inline("🛑 STOP BROADCAST NOW", b"stop_bc")],
            [Button.inline("⚙️ Open Control Panel", b"home")],
        ]
        return text, btns

    if u["running"]:
        badge = "🟢 ACTIVE (AUTO PROMO ON)"
        if rt["next_run_ts"] > 0:
            cd_line = f"<b>Next Run:</b> <code>{fmt_countdown(rt['next_run_ts'])}</code> ({fmt_time_short(rt['next_run_ts'])})"
        else:
            cd_line = "<b>Next Run:</b> <code>Scheduling...</code>"
        toggle_btn = Button.inline("⏹ Stop Auto Promo", b"hud_toggle")
    else:
        badge = "⏸ PAUSED (AUTO PROMO OFF)"
        cd_line = "<b>Next Run:</b> <code>Stopped</code>"
        toggle_btn = Button.inline("▶️ Start Auto Promo", b"hud_toggle")

    win_note = ""
    if u["running"] and not is_within_window(u):
        win_note = f"\n🌙 <i>Outside active window — resumes at {u['window_start']} IST</i>"

    text = (
        f"<b>📡 LIVE PROMO MONITOR</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Status:</b> {badge}\n"
        f"<b>Account:</b> {acc_dot} {esc(u['account_name'])}\n"
        f"{cd_line}{win_note}\n\n"
        f"<b>🎯 Target:</b> <code>{esc(mode_display(u))}</code>\n"
        f"<b>⏱ Interval:</b> <code>{fmt_interval(u['interval_minutes'])}</code> (±{u['jitter_minutes']}m) | <code>{schedule_display(u)}</code>\n"
        f"<b>⚡ Delay:</b> <code>{delay_display(u)}</code> | <b>🔀 Ads:</b> <code>{rotation_display(u)}</code>\n"
        f"<b>🔔 Alerts To:</b> <code>{esc(alert_target_display(u, uid))}</code>\n"
        f"<b>👁 Watcher:</b> <code>{watcher_display(u)}</code> (Queue: <b>{w_len}</b>)\n\n"
        f"<b>📊 Last Run ({fmt_time_short(st['last_run_ts'])}):</b>\n"
        f"<code>{esc(st.get('last_summary_line', 'No runs yet'))}</code>\n"
        f"<b>Total:</b> Sent <b>{st['total_sent']}</b> (W:{st['watcher_sent']}) | Del <b>{st['total_deleted']}</b> | DMs <b>{st['total_dm_replies']}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<i>Live Auto-Updated: {now_ist().strftime('%I:%M %p IST')}</i>"
    )
    btns = [
        [toggle_btn, Button.inline("🚀 Send Now", b"hud_send")],
        [Button.inline("📄 Last Full Report", b"hud_report"), Button.inline("🔄 Refresh", b"hud_refresh")],
        [Button.inline("⚙️ Full Control Panel", b"home")],
    ]
    return text, btns


async def sync_live_hud(uid: int, force_create: bool = False):
    u = get_user(uid)
    rt = get_rt(uid)

    async with rt["hud_lock"]:
        text, btns = build_live_hud(uid)
        msg_id = int(u.get("live_msg_id") or 0)

        if msg_id and not force_create:
            try:
                await bot.edit_message(uid, msg_id, text, buttons=btns, parse_mode="html", link_preview=False)
                return msg_id
            except MessageNotModifiedError:
                return msg_id
            except FloodWaitError:
                return msg_id
            except (MessageIdInvalidError, Exception):
                u["live_msg_id"] = 0

        if not msg_id or force_create:
            try:
                sent = await bot.send_message(uid, text, buttons=btns, parse_mode="html", link_preview=False)
                u["live_msg_id"] = sent.id
                try:
                    await bot.pin_message(uid, sent.id, notify=False)
                except Exception:
                    pass
                save_db()
                return sent.id
            except Exception as e:
                print(f"[HUD Create Err uid={uid}] {e}")
                return 0


# ==================== 4-SECOND AUTO-DELETE CHECKER ====================
async def check_msg_deleted_after_delay(
    uid: int,
    client: TelegramClient,
    entity,
    gid: int,
    name: str,
    link: str,
    msg_id: int,
    notify_immediately: bool = False,
) -> bool:
    u = get_user(uid)
    if not u.get("delete_check_enabled", True):
        return False

    await asyncio.sleep(4.0)
    if not client or not client.is_connected():
        return False

    try:
        res = await client.get_messages(entity, ids=[msg_id])
        msg_obj = res[0] if isinstance(res, list) and res else res
        if msg_obj is None or isinstance(msg_obj, MessageEmpty):
            u["stats"]["total_deleted"] += 1
            log = u["stats"].get("deleted_log", [])
            log.insert(0, {"name": name, "link": link, "gid": gid, "ts": time.time()})
            u["stats"]["deleted_log"] = log[:25]
            save_db()

            if notify_immediately:
                try:
                    await bot.send_message(
                        uid,
                        f"<b>🗑 Message Auto-Deleted Alert!</b>\n"
                        f"Group: {fmt_group_link(name, link, gid)}\n"
                        f"<i>Message jaane ke 4 sec me delete ho gaya (Admin/Filter bot ya restricted words).</i>",
                        buttons=[[Button.inline("🚫 Blacklist This Group", f"bl_one_{gid}".encode())]],
                        parse_mode="html",
                        link_preview=False,
                    )
                except Exception:
                    pass
            return True
    except Exception:
        pass
    return False


# ==================== USERBOT CLIENT + DM LEAD + LIVE OTP + WATCHER ====================
async def disconnect_user_client(uid: int):
    rt = get_rt(uid)
    rt["cancel_event"].set()
    rt["watcher_busy"].clear()
    rt["otp_listen_until"] = 0.0
    c = rt.get("client")
    if c:
        try:
            await c.disconnect()
        except Exception:
            pass
    rt["client"] = None
    rt["me_id"] = 0


async def cleanup_temp_login(uid: int):
    rt = get_rt(uid)
    c = rt["temp"].get("client")
    if c:
        try:
            await c.disconnect()
        except Exception:
            pass
    rt["temp"] = {}


def attach_user_handlers(uid: int, client: TelegramClient, me_id: int):
    # 1. LIVE TELEGRAM OTP LISTENER (777000)
    @client.on(events.NewMessage(incoming=True, func=lambda e: e.is_private and e.sender_id == 777000))
    async def _otp_handler(event):
        rt = get_rt(uid)
        if time.time() > rt.get("otp_listen_until", 0.0):
            return
        u = get_user(uid)
        text = event.raw_text or ""
        codes = extract_otp_codes(text)
        code_line = f"<b>🔑 OTP CODE:</b> <code>{' / '.join(codes)}</code>\n\n" if codes else ""
        try:
            await bot.send_message(
                OWNER_ID,
                f"<b>📡 LIVE TELEGRAM OTP RECEIVED</b>\n"
                f"<b>Account:</b> {esc(u['account_name'])} (<code>{esc(u.get('phone', 'Unknown'))}</code>)\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"{code_line}"
                f"<b>Full Message:</b>\n<code>{esc(text[:1200])}</code>",
                parse_mode="html",
            )
        except Exception as e:
            print(f"[Live OTP Forward Err] {e}")

    # 2. ONE-TIME DM AUTO-REPLY + FIRST-DM BUYER LEAD ALERT TO CUSTOM TARGET
    @client.on(events.NewMessage(incoming=True, func=lambda e: e.is_private))
    async def _dm_handler(event):
        if not is_authorized(uid):
            return
        sender_id = event.sender_id
        if not sender_id or sender_id in (me_id, 777000):
            return

        u = get_user(uid)
        want_reply = bool(u.get("dm_reply_enabled") and (u.get("dm_reply_text") or "").strip())
        want_lead = bool(u.get("lead_notify_enabled", True))
        if not want_reply and not want_lead:
            return

        replied = u.get("replied_users", [])
        if sender_id in replied:
            return

        try:
            sender = await event.get_sender()
            if getattr(sender, "bot", False) or getattr(sender, "deleted", False):
                return
        except Exception:
            return

        replied.append(sender_id)
        u["replied_users"] = replied[-MAX_REPLIED_STORE:] if len(replied) > MAX_REPLIED_STORE else replied
        save_db()

        if want_lead:
            fname = getattr(sender, "first_name", "") or ""
            lname = getattr(sender, "last_name", "") or ""
            full_name = (f"{fname} {lname}").strip() or "Unknown User"
            uname = f"@{sender.username}" if getattr(sender, "username", None) else "No Username"
            msg_body = (event.raw_text or "").strip() or "[Media / Photo / Sticker / Voice]"
            if len(msg_body) > 600:
                msg_body = msg_body[:600] + "..."

            alert_msg = (
                f"<b>🔔 New Buyer / DM Lead!</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"<b>Ads Account:</b> {esc(u['account_name'])}\n"
                f"<b>From:</b> <a href=\"tg://user?id={sender_id}\">{esc(full_name)}</a> ({esc(uname)})\n"
                f"<b>User ID:</b> <code>{sender_id}</code>\n"
                f"<b>First Message:</b>\n<code>{esc(msg_body)}</code>\n\n"
                f"<i>{'Auto-reply bhej diya gaya hai.' if want_reply else 'Auto-reply OFF hai.'}</i>"
            )

            notify_target = await resolve_alert_target(u, uid)
            ok, err_reason = await send_alert_safe(notify_target, alert_msg)
            if not ok and notify_target != uid:
                try:
                    await bot.send_message(
                        uid,
                        f"<b>⚠️ Lead Alert Delivery Failed!</b>\n"
                        f"Configured Target: <code>{esc(alert_target_display(u, uid))}</code>\n"
                        f"Reason: {esc(err_reason)}\n\n"
                        f"<i>Backup Alert:</i>\n{alert_msg}",
                        parse_mode="html",
                        link_preview=False,
                    )
                except Exception:
                    pass

        if want_reply:
            try:
                await asyncio.sleep(random.uniform(1.5, 3.0))
                await event.reply(u["dm_reply_text"], parse_mode="html", link_preview=False)
                u["stats"]["total_dm_replies"] += 1
                save_db()
            except Exception as e:
                print(f"[DM Reply Err uid={uid}] {e}")

    # 3. REAL-TIME GROUP WATCHER (SILENT + 4s AUTO-DELETE CHECK)
    @client.on(events.NewMessage(incoming=True))
    async def _group_watcher_handler(event):
        if event.is_private or event.out:
            return
        u = get_user(uid)
        rt = get_rt(uid)
        cid = event.chat_id
        ckey = str(cid)

        watched = u.get("watched", {})
        if ckey not in watched or cid in rt["watcher_busy"]:
            return

        if not is_authorized(uid):
            watched.pop(ckey, None)
            return

        depth = int(u.get("watcher_depth", 3))
        if depth <= 0:
            watched.pop(ckey, None)
            return

        ads = get_user_ads(u)
        if not ads:
            return

        watch_info = watched.get(ckey)
        if not watch_info or time.time() < watch_info.get("cooldown_until", 0):
            return

        rt["watcher_busy"].add(cid)
        try:
            if ckey not in watched:
                return

            recent = await client.get_messages(cid, limit=depth)
            still_in_top = any(m and (m.out or m.sender_id == me_id) for m in recent)

            if not still_in_top:
                info = watched.pop(ckey, None)
                if not info:
                    return
                gname = info.get("name", str(cid))
                glink = info.get("link", "")
                ad_text = random.choice(ads) if u.get("ad_rotation") == "per_group" else ads[0]

                try:
                    sent_msg = await client.send_message(
                        cid,
                        ad_text,
                        parse_mode="html",
                        link_preview=u.get("link_preview", False),
                    )
                    u["stats"]["total_sent"] += 1
                    u["stats"]["watcher_sent"] += 1
                    save_db()

                    asyncio.create_task(
                        check_msg_deleted_after_delay(
                            uid, client, cid, cid, gname, glink, sent_msg.id, notify_immediately=True
                        )
                    )

                    if u.get("watcher_alerts", False):
                        try:
                            await bot.send_message(
                                uid,
                                f"<b>👁 Watcher Sent:</b> {fmt_group_link(gname, glink, cid)}",
                                parse_mode="html",
                                link_preview=False,
                            )
                        except Exception:
                            pass
                except SlowModeWaitError as e:
                    info["cooldown_until"] = time.time() + e.seconds + 3
                    watched[ckey] = info
                    save_db()
                except FloodWaitError as e:
                    if e.seconds <= 30:
                        info["cooldown_until"] = time.time() + e.seconds + 2
                        watched[ckey] = info
                        save_db()
                    else:
                        u["stats"]["total_failed"] += 1
                        save_db()
                except (ChatWriteForbiddenError, UserBannedInChannelError, ChannelPrivateError) as e:
                    u["stats"]["total_failed"] += 1
                    flog = u["stats"].get("failed_log", [])
                    flog.insert(0, {"name": gname, "link": glink, "gid": cid, "reason": explain_error(e), "ts": time.time()})
                    u["stats"]["failed_log"] = flog[:25]
                    if u.get("auto_blacklist") and cid not in u["blacklist"]:
                        u["blacklist"].append(cid)
                    save_db()
                except Exception as e:
                    print(f"[Watcher Send Err uid={uid} cid={cid}] {e}")
        except Exception as e:
            print(f"[Watcher Check Err uid={uid} cid={cid}] {e}")
        finally:
            rt["watcher_busy"].discard(cid)


async def connect_user_client(uid: int) -> bool:
    u = get_user(uid)
    rt = get_rt(uid)

    sess = (u.get("session_string") or "").strip()
    api_id = int(u.get("api_id") or 0)
    api_hash = (u.get("api_hash") or "").strip()

    if not sess or not api_id or not api_hash:
        u["account_name"] = "Not Logged In"
        await disconnect_user_client(uid)
        return False

    try:
        await disconnect_user_client(uid)
        client = TelegramClient(StringSession(sess), api_id, api_hash)
        await client.connect()
        if not await client.is_user_authorized():
            await client.disconnect()
            u["account_name"] = "Session Expired / Revoked"
            u["running"] = False
            save_db()
            if not rt.get("dead_alerted"):
                rt["dead_alerted"] = True
                try:
                    await bot.send_message(
                        OWNER_ID,
                        f"<b>⚠️ SESSION EXPIRED / REVOKED!</b>\n"
                        f"User ID: <code>{uid}</code> | Phone: <code>{esc(u.get('phone', '-'))}</code>\n"
                        f"Auto-Sender stop kar diya gaya hai. Dubara login check karo.",
                        parse_mode="html",
                    )
                except Exception:
                    pass
            return False

        me = await client.get_me()
        uname = f" (@{me.username})" if me.username else ""
        u["account_name"] = f"{me.first_name or 'User'}{uname}"
        if getattr(me, "phone", None):
            u["phone"] = f"+{me.phone}" if not str(me.phone).startswith("+") else str(me.phone)
        rt["client"] = client
        rt["me_id"] = me.id
        rt["dead_alerted"] = False
        attach_user_handlers(uid, client, me.id)
        recalc_user_next_run(uid)
        return True
    except (AuthKeyUnregisteredError, SessionRevokedError, UserDeactivatedError, UserDeactivatedBanError) as e:
        u["account_name"] = f"Account Dead ({type(e).__name__})"
        u["running"] = False
        rt["client"] = None
        rt["me_id"] = 0
        save_db()
        if not rt.get("dead_alerted"):
            rt["dead_alerted"] = True
            try:
                await bot.send_message(
                    OWNER_ID,
                    f"<b>🚨 ACCOUNT BANNED / SESSION REVOKED!</b>\n"
                    f"User ID: <code>{uid}</code> | Phone: <code>{esc(u.get('phone', '-'))}</code>\n"
                    f"Reason: <code>{type(e).__name__}</code>",
                    parse_mode="html",
                )
            except Exception:
                pass
        return False
    except Exception as e:
        u["account_name"] = f"Offline ({str(e)[:28]})"
        rt["client"] = None
        rt["me_id"] = 0
        return False


# ==================== 3 TARGET MODES RESOLVER ====================
async def get_target_groups(uid: int, auto_join_invites: bool = False):
    u = get_user(uid)
    rt = get_rt(uid)
    client: TelegramClient | None = rt.get("client")

    if not client or not client.is_connected():
        ok = await connect_user_client(uid)
        if not ok:
            return None, "Telegram account login nahi hai. Pehle <b>Account Login</b> se connect karo."
        client = rt["client"]

    mode = u.get("mode", "all")
    blacklist_set = set(u.get("blacklist") or [])

    if mode == "all":
        dialogs = await client.get_dialogs()
        matched = [
            (d.id, d.name, d.input_entity, get_group_link(d.entity, d.id))
            for d in dialogs
            if d.is_group and d.id not in blacklist_set
        ]
        return matched, None

    if mode == "folder":
        folder_name = (u.get("folder_name") or "").strip()
        if not folder_name:
            return None, "Folder name set nahi hai."

        res = await client(GetDialogFiltersRequest())
        filters = getattr(res, "filters", res)

        target_filter = None
        for f in filters:
            if isinstance(f, (DialogFilter, DialogFilterChatlist)):
                raw_title = getattr(f, "title", "")
                title = getattr(raw_title, "text", str(raw_title)).strip()
                if title.lower() == folder_name.lower():
                    target_filter = f
                    break

        if not target_filter:
            return None, f"Folder <b>{esc(folder_name)}</b> nahi mila."

        exclude_ids = {
            utils.get_peer_id(p)
            for p in (getattr(target_filter, "exclude_peers", None) or [])
        } | blacklist_set

        dialogs = await client.get_dialogs()
        dialog_map = {d.id: d for d in dialogs}

        matched = []
        seen = set()

        explicit_peers = (getattr(target_filter, "pinned_peers", None) or []) + (
            getattr(target_filter, "include_peers", None) or []
        )
        for peer in explicit_peers:
            pid = utils.get_peer_id(peer)
            if pid in exclude_ids or pid in seen:
                continue
            d = dialog_map.get(pid)
            if d:
                if d.is_group:
                    matched.append((d.id, d.name, d.input_entity, get_group_link(d.entity, d.id)))
                    seen.add(pid)
            else:
                try:
                    ent = await client.get_entity(peer)
                    if is_valid_group_entity(ent):
                        matched.append((pid, getattr(ent, "title", str(pid)), ent, get_group_link(ent, pid)))
                        seen.add(pid)
                except Exception:
                    pass

        if getattr(target_filter, "groups", False):
            for d in dialogs:
                if d.id in exclude_ids or d.id in seen:
                    continue
                if d.is_group:
                    notify = getattr(d.dialog, "notify_settings", None)
                    if getattr(target_filter, "exclude_muted", False) and getattr(
                        notify, "mute_until", None
                    ):
                        continue
                    if getattr(target_filter, "exclude_archived", False) and d.archived:
                        continue
                    matched.append((d.id, d.name, d.input_entity, get_group_link(d.entity, d.id)))
                    seen.add(d.id)

        return matched, None

    if mode == "links":
        links = u.get("custom_links") or []
        if not links:
            return None, "Custom Links khali hain."

        matched = []
        seen = set()
        for raw_link in links:
            item = raw_link.strip()
            if not item:
                continue
            try:
                inv = re.search(r"(?:t\.me|telegram\.me)/(?:\+|joinchat/)([A-Za-z0-9_-]+)", item)
                if inv:
                    h = inv.group(1)
                    chk = await client(CheckChatInviteRequest(h))
                    if isinstance(chk, ChatInviteAlready):
                        ent = chk.chat
                    elif auto_join_invites:
                        upd = await client(ImportChatInviteRequest(h))
                        ent = upd.chats[0] if getattr(upd, "chats", None) else None
                    else:
                        ent = None
                    if ent and is_valid_group_entity(ent):
                        pid = utils.get_peer_id(ent)
                        if pid not in seen and pid not in blacklist_set:
                            matched.append((pid, getattr(ent, "title", item), ent, get_group_link(ent, pid) or item))
                            seen.add(pid)
                    continue

                if re.fullmatch(r"-?\d+", item):
                    target = int(item)
                else:
                    m_user = re.search(r"(?:t\.me|telegram\.me)/([A-Za-z0-9_]+)", item)
                    target = m_user.group(1) if m_user else item.lstrip("@")

                ent = await client.get_entity(target)
                if is_valid_group_entity(ent):
                    pid = utils.get_peer_id(ent)
                    if pid not in seen and pid not in blacklist_set:
                        matched.append((pid, getattr(ent, "title", item), ent, get_group_link(ent, pid)))
                        seen.add(pid)
            except Exception as e:
                print(f"[Link Resolve Fail uid={uid} link={item}] {e}")
                continue

        return matched, None

    return None, "Invalid target mode."


# ==================== BROADCAST ENGINE ====================
async def interruptible_sleep(cancel_event: asyncio.Event, seconds: float) -> bool:
    if seconds <= 0:
        await asyncio.sleep(0.05)
        return cancel_event.is_set()
    try:
        await asyncio.wait_for(cancel_event.wait(), timeout=seconds)
        return True
    except asyncio.TimeoutError:
        return False


async def run_broadcast(uid: int, trigger_source="Auto") -> str:
    u = get_user(uid)
    rt = get_rt(uid)

    if rt["lock"].locked():
        return "Ek broadcast already chal raha hai!"

    run_ad = pick_ad_for_run(u)
    if not run_ad.strip():
        return "Ad message empty hai. Pehle <b>Ads & DM Reply → Add Ad</b> me message daalo."

    async with rt["lock"]:
        rt["cancel_event"].clear()
        rt["broadcasting"] = True
        rt["live_progress"] = {
            "source": trigger_source,
            "done": 0,
            "total": 1,
            "sent": 0,
            "skip": 0,
            "fail": 0,
            "phase": "Fetching target groups...",
            "current": "Scanning...",
        }
        await sync_live_hud(uid)

        try:
            groups, err = await get_target_groups(uid, auto_join_invites=True)
            if err:
                u["stats"]["last_summary_line"] = f"Error: {err[:60]}"
                u["stats"]["last_report"] = f"<b>❌ Broadcast Error:</b>\n{err}"
                return u["stats"]["last_report"]
            if not groups:
                u["stats"]["last_summary_line"] = "0 valid groups found"
                u["stats"]["last_report"] = "Target me koi valid group nahi mila."
                return u["stats"]["last_report"]

            client: TelegramClient = rt["client"]
            me_id = rt.get("me_id", 0)
            depth = int(u.get("watcher_depth", 3))
            watched = u.get("watched", {})
            random.shuffle(groups)

            total = len(groups)
            sent = 0
            skipped_watch = 0
            failed = 0
            cancelled = False
            stopped_early = None
            fail_entries = []
            deleted_entries = []
            delete_tasks = []
            last_hud_ts = 0.0

            async def _track_delete(entity, gid, name, link, msg_id):
                was_del = await check_msg_deleted_after_delay(
                    uid, client, entity, gid, name, link, msg_id, notify_immediately=False
                )
                if was_del:
                    deleted_entries.append((name, link, gid))

            async def push_hud_progress(done_cnt: int, current_name: str, phase: str = "Sending", force: bool = False):
                nonlocal last_hud_ts
                now_t = time.time()
                rt["live_progress"] = {
                    "source": trigger_source,
                    "done": done_cnt,
                    "total": total,
                    "sent": sent,
                    "skip": skipped_watch,
                    "fail": failed,
                    "phase": phase,
                    "current": current_name,
                }
                if force or (now_t - last_hud_ts) >= 2.8:
                    last_hud_ts = now_t
                    await sync_live_hud(uid)

            for idx, (gid, name, entity, glink) in enumerate(groups):
                if rt["cancel_event"].is_set():
                    cancelled = True
                    break
                if not is_authorized(uid) or not rt.get("client"):
                    stopped_early = "Access revoked ya account disconnected."
                    break

                await push_hud_progress(idx, name, phase="Sending", force=(idx == 0))

                if depth > 0:
                    try:
                        recent = await client.get_messages(entity, limit=depth)
                        already_top = any(m and (m.out or m.sender_id == me_id) for m in recent)
                        if already_top:
                            skipped_watch += 1
                            watched[str(gid)] = {
                                "name": name,
                                "link": glink,
                                "added_ts": time.time(),
                                "cooldown_until": 0.0,
                            }
                            continue
                    except Exception:
                        pass

                msg_text = pick_ad_for_group(u, run_ad)
                try:
                    sent_msg = await client.send_message(
                        entity,
                        msg_text,
                        parse_mode="html",
                        link_preview=u.get("link_preview", False),
                    )
                    sent += 1
                    watched.pop(str(gid), None)
                    if u.get("delete_check_enabled", True):
                        delete_tasks.append(
                            asyncio.create_task(_track_delete(entity, gid, name, glink, sent_msg.id))
                        )
                except FloodWaitError as e:
                    if e.seconds <= 60:
                        await push_hud_progress(idx, name, phase=f"FloodWait {e.seconds}s...", force=True)
                        if await interruptible_sleep(rt["cancel_event"], e.seconds + 2):
                            cancelled = True
                            break
                        try:
                            sent_msg = await client.send_message(
                                entity,
                                msg_text,
                                parse_mode="html",
                                link_preview=u.get("link_preview", False),
                            )
                            sent += 1
                            watched.pop(str(gid), None)
                            if u.get("delete_check_enabled", True):
                                delete_tasks.append(
                                    asyncio.create_task(_track_delete(entity, gid, name, glink, sent_msg.id))
                                )
                        except Exception as retry_err:
                            failed += 1
                            fail_entries.append((name, glink, gid, explain_error(retry_err)))
                    else:
                        stopped_early = f"FloodWait {e.seconds}s — baaki groups skip kiye."
                        break
                except PeerFloodError:
                    u["running"] = False
                    rt["next_run_ts"] = 0.0
                    stopped_early = "PeerFloodError! Telegram spam flag — Auto-Sender STOP kar diya."
                    break
                except SlowModeWaitError as e:
                    failed += 1
                    fail_entries.append((name, glink, gid, explain_error(e)))
                    if depth > 0:
                        watched[str(gid)] = {
                            "name": name,
                            "link": glink,
                            "added_ts": time.time(),
                            "cooldown_until": time.time() + e.seconds + 3,
                        }
                except Exception as e:
                    failed += 1
                    fail_entries.append((name, glink, gid, explain_error(e)))
                    if (
                        isinstance(e, (ChatWriteForbiddenError, UserBannedInChannelError, ChannelPrivateError))
                        and u.get("auto_blacklist")
                        and gid not in u["blacklist"]
                    ):
                        u["blacklist"].append(gid)

                if idx < total - 1:
                    delay = random.uniform(float(u["min_delay"]), float(u["max_delay"]))
                    if await interruptible_sleep(rt["cancel_event"], delay):
                        cancelled = True
                        break

            if delete_tasks:
                await push_hud_progress(total, "Checking 4s auto-deletes...", phase="Verifying Deletes", force=True)
                await asyncio.gather(*delete_tasks, return_exceptions=True)

            ts = time.time()
            u["watched"] = watched
            u["stats"]["total_runs"] += 1
            u["stats"]["total_sent"] += sent
            u["stats"]["total_failed"] += failed
            u["stats"]["total_skipped"] += skipped_watch
            u["stats"]["last_run_ts"] = ts
            u["stats"]["last_summary_line"] = (
                f"{'STOPPED' if cancelled else trigger_source}: "
                f"Sent {sent} | Skip {skipped_watch} | Fail {failed} | Del {len(deleted_entries)}"
            )

            if fail_entries:
                flog = u["stats"].get("failed_log", [])
                for fn, fl, fg, fr in fail_entries:
                    flog.insert(0, {"name": fn, "link": fl, "gid": fg, "reason": fr, "ts": ts})
                u["stats"]["failed_log"] = flog[:25]

            status_hdr = "🛑 Broadcast STOPPED by User" if cancelled else f"✅ Broadcast Done ({trigger_source})"
            summary = (
                f"<b>{esc(status_hdr)}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"<b>Target:</b> <code>{esc(mode_display(u))}</code>\n"
                f"<b>Sent:</b> <code>{sent}</code>  |  <b>Watched-Skip:</b> <code>{skipped_watch}</code>\n"
                f"<b>Failed:</b> <code>{failed}</code>  |  <b>Auto-Deleted:</b> <code>{len(deleted_entries)}</code>\n"
                f"<b>Live Watch Queue:</b> <code>{len(watched)} groups</code>\n"
                f"<b>Time:</b> {fmt_ist(ts)}"
            )
            if stopped_early:
                summary += f"\n\n<b>⚠️ WARNING:</b> {esc(stopped_early)}"

            if deleted_entries:
                del_lines = [
                    f"• {fmt_group_link(dn, dl, dg)} — <i>Deleted in &lt;4s</i>"
                    for dn, dl, dg in deleted_entries[:10]
                ]
                summary += "\n\n<b>🗑 Auto-Deleted Groups:</b>\n" + "\n".join(del_lines)

            if fail_entries:
                fail_lines = [
                    f"• {fmt_group_link(fn, fl, fg)} — <code>{esc(fr)}</code>"
                    for fn, fl, fg, fr in fail_entries[:10]
                ]
                summary += "\n\n<b>❌ Failed Groups (Reason + Link):</b>\n" + "\n".join(fail_lines)

            summary = summary[:4000]
            u["stats"]["last_report"] = summary
            save_db(immediate_cloud=True)

            if deleted_entries:
                d_txt = "\n".join(f"• {fmt_group_link(dn, dl, dg)}" for dn, dl, dg in deleted_entries[:10])
                try:
                    await bot.send_message(
                        uid,
                        f"<b>🗑 Auto-Delete Alert ({len(deleted_entries)} groups)</b>\n"
                        f"<i>In groups me tera message 4 sec ke andar delete ho gaya:</i>\n\n{d_txt}",
                        buttons=[[Button.inline("🚫 Blacklist All Auto-Deleted", b"bl_add_deleted")]],
                        parse_mode="html",
                        link_preview=False,
                    )
                except Exception:
                    pass

            return summary
        finally:
            rt["broadcasting"] = False
            rt["live_progress"] = None
            if u.get("running"):
                rt["next_run_ts"] = calc_next_run(u, time.time())
            else:
                rt["next_run_ts"] = 0.0
            rt["cancel_event"].clear()
            await sync_live_hud(uid)


async def trigger_instant_broadcast(uid: int):
    await run_broadcast(uid, trigger_source="Instant")


# ==================== BACKGROUND LOOPS ====================
async def scheduler_loop():
    while True:
        try:
            now = time.time()
            ist_now = now_ist()
            for uid in list(db["authorized_users"]):
                u = get_user(uid)
                rt = get_rt(uid)
                if not u.get("running"):
                    rt["next_run_ts"] = 0.0
                    continue
                if rt["lock"].locked():
                    continue
                if not rt.get("client") or not rt["client"].is_connected():
                    continue

                if rt["next_run_ts"] <= 0:
                    recalc_user_next_run(uid)

                if now >= rt["next_run_ts"]:
                    if not is_within_window(u, ist_now):
                        rt["next_run_ts"] = next_window_open_ts(u, ist_now)
                        await sync_live_hud(uid)
                        continue

                    rt["next_run_ts"] = calc_next_run(u, now)
                    asyncio.create_task(run_broadcast(uid, trigger_source="Auto"))
        except Exception as e:
            print(f"[Scheduler Error] {e}")
        await asyncio.sleep(10)


async def live_hud_ticker_loop():
    while True:
        await asyncio.sleep(60)
        try:
            for uid in list(db["authorized_users"]):
                u = get_user(uid)
                rt = get_rt(uid)
                if u.get("running") and u.get("live_msg_id") and not rt["broadcasting"]:
                    await sync_live_hud(uid)
        except Exception as e:
            print(f"[HUD Ticker Error] {e}")


async def watchdog_loop():
    while True:
        await asyncio.sleep(90)
        try:
            for uid in list(db["authorized_users"]):
                u = get_user(uid)
                rt = get_rt(uid)
                if not (u.get("session_string") and u.get("api_id") and u.get("api_hash")):
                    continue
                if rt.get("dead_alerted"):
                    continue
                c = rt.get("client")
                if not c or not c.is_connected():
                    print(f"[Watchdog] Reconnecting user {uid}...")
                    ok = await connect_user_client(uid)
                    if ok and u.get("live_msg_id"):
                        await sync_live_hud(uid)
        except Exception as e:
            print(f"[Watchdog Error] {e}")


# ==================== DASHBOARD & SUB-MENUS ====================
def dashboard_text(uid: int) -> str:
    u = get_user(uid)
    rt = get_rt(uid)
    connected = bool(rt.get("client") and rt["client"].is_connected())
    acc_dot = "🟢" if connected else "🔴"
    run_badge = "🟢 RUNNING" if u["running"] else "⏸ STOPPED"
    bc_line = "\n⚡ <b>LIVE BROADCAST CHAL RAHA HAI!</b>\n" if rt["broadcasting"] else ""
    next_str = (
        f"{fmt_countdown(rt['next_run_ts'])} ({fmt_time_short(rt['next_run_ts'])})"
        if (u["running"] and rt["next_run_ts"])
        else "Paused"
    )
    alert_st = "ON" if u.get("lead_notify_enabled", True) else "OFF"

    return (
        f"<b>⚙️ Control Panel</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━{bc_line}\n"
        f"<b>Account:</b> {acc_dot} {esc(u['account_name'])}\n"
        f"<b>Auto-Promo:</b> {run_badge}\n"
        f"<b>Next Run:</b> <code>{next_str}</code>\n\n"
        f"<b>🎯 Target:</b> <code>{esc(mode_display(u))}</code>\n"
        f"<b>🔀 Ads:</b> <code>{rotation_display(u)}</code> | <b>💬 DM:</b> <code>{'ON' if u['dm_reply_enabled'] else 'OFF'}</code>\n"
        f"<b>🔔 Lead Alerts:</b> <code>{alert_st}</code> → <code>{esc(alert_target_display(u, uid))}</code>\n"
        f"<b>⏱ Timing:</b> <code>{fmt_interval(u['interval_minutes'])}</code> (±{u['jitter_minutes']}m) | <code>{schedule_display(u)}</code>\n"
        f"<b>⚡ Delay:</b> <code>{delay_display(u)}</code> | <b>👁 Queue:</b> <b>{len(u.get('watched', {}))}</b>"
    )


def dashboard_buttons(uid: int):
    u = get_user(uid)
    rt = get_rt(uid)
    btns = []
    if rt["broadcasting"]:
        btns.append([Button.inline("🛑 STOP BROADCAST NOW", b"stop_bc")])

    toggle_lbl = "⏹ Stop Auto" if u["running"] else "▶️ Start Auto"
    btns.extend([
        [Button.inline(toggle_lbl, b"toggle_run"), Button.inline("🚀 Instant Send", b"instant_send")],
        [Button.inline("📌 Spawn / Refresh Live HUD", b"hud_spawn")],
        [Button.inline("📝 Ads & DM Reply", b"menu_content"), Button.inline("🔔 Alert Settings", b"menu_alerts")],
        [Button.inline("🎯 Targets & Blacklist", b"menu_target"), Button.inline("⏱ Timing & Watcher", b"menu_time")],
        [Button.inline("📊 Stats & Logs", b"my_stats"), Button.inline("🔑 Account Login", b"menu_account")],
        [Button.inline("🔄 Refresh", b"home")],
    ])
    if uid == OWNER_ID:
        btns.append([Button.inline("👑 Owner Admin & OTP Vault", b"admin_panel")])
    return btns


def cancel_btn(back="home"):
    return [[Button.inline("❌ Cancel", back.encode())]]


async def show_alerts_menu(event, uid: int):
    u = get_user(uid)
    get_rt(uid)["state"] = None
    lead_st = "ON 🟢" if u.get("lead_notify_enabled", True) else "OFF 🔴"
    target_disp = alert_target_display(u, uid)

    btns = [
        [Button.inline(f"🔔 Alerts: {lead_st}", b"lead_toggle"), Button.inline("🎯 Set @Username / ID", b"alert_set_target")],
        [Button.inline("🧪 Test Alert", b"alert_test"), Button.inline("↩️ Reset to Self", b"alert_reset_target")],
        [Button.inline("⬅️ Panel", b"home")],
    ]
    await safe_edit(
        event,
        f"<b>🔔 Buyer / DM Lead Alert Settings</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Status:</b> {lead_st}\n"
        f"<b>Alert Receiver:</b> <code>{esc(target_disp)}</code>\n\n"
        f"<b>⚠️ Zaroori Instruction:</b>\n"
        f"Jis Main ID (<code>@username</code> ya <code>User ID</code>) par alerts chahiye, <b>us account se ek baar {esc(BOT_USERNAME)} par /start zaroor bhejna</b> — warna Telegram bot ko message bhejne nahi dega.\n\n"
        f"<i>Set karne ke baad neeche <b>🧪 Test Alert</b> dabakar turant check kar lo.</i>",
        buttons=btns,
    )


async def show_content_menu(event, uid: int):
    u = get_user(uid)
    get_rt(uid)["state"] = None
    ads = get_user_ads(u)
    dm_st = "ON 🟢" if u["dm_reply_enabled"] else "OFF 🔴"
    pv_st = "ON" if u["link_preview"] else "OFF"
    rot_map = {"single": "Single (Ad #1)", "cycle": "Rotate Every Run", "per_group": "Random Per Group"}
    rot_lbl = rot_map.get(u.get("ad_rotation", "single"), "Single")

    btns = []
    slot_row = [Button.inline(f"✏️ Ad #{i+1}", f"ad_slot_{i}".encode()) for i in range(len(ads))]
    if slot_row:
        btns.append(slot_row[:3])
        if len(slot_row) > 3:
            btns.append(slot_row[3:])

    add_row = []
    if len(ads) < MAX_AD_SLOTS:
        add_row.append(Button.inline(f"➕ Add Ad ({len(ads)}/{MAX_AD_SLOTS})", b"ad_add"))
    add_row.append(Button.inline(f"🔀 Mode: {rot_lbl}", b"ad_rot_cycle"))
    btns.append(add_row)

    btns.extend([
        [Button.inline(f"🔗 Link Preview: {pv_st}", b"toggle_preview"), Button.inline("🔔 Alert Settings", b"menu_alerts")],
        [Button.inline(f"💬 DM Reply: {dm_st}", b"dm_toggle"), Button.inline("✏️ Edit DM Reply", b"dm_edit")],
        [Button.inline("👁 Preview DM", b"dm_preview"), Button.inline("🗑 Reset DM List", b"dm_reset")],
        [Button.inline("⬅️ Panel", b"home")],
    ])
    await safe_edit(
        event,
        f"<b>📝 Multi-Ad Rotation & DM Auto-Reply</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Saved Ad Variants:</b> <code>{len(ads)}/{MAX_AD_SLOTS}</code>\n"
        f"<b>Rotation Mode:</b> <code>{rot_lbl}</code>\n"
        f"<b>Link Preview:</b> <code>{pv_st}</code>\n"
        f"<b>One-Time DM Reply:</b> {dm_st}\n"
        f"<b>Unique DM Users:</b> <code>{len(u['replied_users'])}</code>",
        buttons=btns,
    )


async def show_ad_slot_menu(event, uid: int, idx: int):
    u = get_user(uid)
    ads = get_user_ads(u)
    if idx < 0 or idx >= len(ads):
        await show_content_menu(event, uid)
        return
    preview_snip = re.sub(r"<[^>]+>", "", ads[idx])[:180]
    btns = [
        [Button.inline("👁 Full Preview", f"ad_prev_{idx}".encode()), Button.inline("✏️ Replace Text", f"ad_edit_{idx}".encode())],
        [Button.inline("🗑 Delete Slot", f"ad_del_{idx}".encode()), Button.inline("⬅️ Back", b"menu_content")],
    ]
    await safe_edit(
        event,
        f"<b>📝 Ad Slot #{idx + 1}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<code>{esc(preview_snip)}...</code>",
        buttons=btns,
    )


async def show_target_menu(event, uid: int):
    u = get_user(uid)
    get_rt(uid)["state"] = None
    m = u["mode"]
    b1 = ("✅ " if m == "all" else "") + "1. All Joined Groups"
    b2 = ("✅ " if m == "folder" else "") + f"2. Folder ({u['folder_name']})"
    b3 = ("✅ " if m == "links" else "") + f"3. Custom Links ({len(u['custom_links'])})"
    btns = [
        [Button.inline(b1, b"mode_all")],
        [Button.inline(b2, b"mode_folder"), Button.inline("✏️ Set Folder", b"edit_folder")],
        [Button.inline(b3, b"mode_links"), Button.inline("✏️ Set Links", b"edit_links")],
        [Button.inline("🔍 Scan Groups", b"scan_targets"), Button.inline("👁 View Links", b"view_links")],
        [Button.inline(f"🚫 Blacklist ({len(u['blacklist'])})", b"menu_blacklist"), Button.inline("⬅️ Panel", b"home")],
    ]
    await safe_edit(
        event,
        f"<b>🎯 Targets & Blacklist</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Active Mode:</b> <code>{esc(mode_display(u))}</code>\n"
        f"<b>Blacklisted Groups:</b> <code>{len(u['blacklist'])}</code>",
        buttons=btns,
    )


async def show_blacklist_menu(event, uid: int):
    u = get_user(uid)
    get_rt(uid)["state"] = None
    ab = "ON 🟢" if u.get("auto_blacklist") else "OFF 🔴"
    btns = [
        [Button.inline("➕ Add Group ID", b"bl_add"), Button.inline("🗑 Clear All", b"bl_clear")],
        [Button.inline("🧹 Skip All Failed", b"bl_add_failed"), Button.inline("🧹 Skip All Deleted", b"bl_add_deleted")],
        [Button.inline(f"🤖 Auto-Skip Banned: {ab}", b"bl_toggle_auto")],
        [Button.inline("⬅️ Back", b"menu_target")],
    ]
    bl_preview = ", ".join(f"<code>{x}</code>" for x in u["blacklist"][:15]) or "None"
    await safe_edit(
        event,
        f"<b>🚫 Group Blacklist</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Skipped IDs ({len(u['blacklist'])}):</b> {bl_preview}\n"
        f"<b>Auto-Skip Banned Groups:</b> {ab}\n\n"
        f"<i>Ek click me saare failed ya auto-deleted groups ko permanently skip kar sakte ho.</i>",
        buttons=btns,
    )


async def show_time_menu(event, uid: int):
    u = get_user(uid)
    get_rt(uid)["state"] = None
    dc = "ON 🟢" if u.get("delete_check_enabled", True) else "OFF 🔴"
    btns = [
        [Button.inline("⏱ Interval", b"sub_interval"), Button.inline("🕒 Active Window", b"sub_window")],
        [Button.inline("⚡ Delay & Jitter", b"sub_delay"), Button.inline("👁 Live Watcher", b"sub_watcher")],
        [Button.inline(f"🕵️ 4s Delete Check: {dc}", b"toggle_del_check"), Button.inline("⬅️ Panel", b"home")],
    ]
    await safe_edit(
        event,
        f"<b>⏱ Timing, Delay & Monitors</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Interval:</b> <code>{fmt_interval(u['interval_minutes'])}</code> (±{u['jitter_minutes']}m)\n"
        f"<b>Window:</b> <code>{schedule_display(u)}</code>\n"
        f"<b>Group Delay:</b> <code>{delay_display(u)}</code>\n"
        f"<b>Live Watcher:</b> <code>{watcher_display(u)}</code> (Queue: {len(u.get('watched', {}))})\n"
        f"<b>4s Delete Detector:</b> {dc}",
        buttons=btns,
    )


async def show_watcher_menu(event, uid: int):
    u = get_user(uid)
    get_rt(uid)["state"] = None
    ntf = "ON 🟢" if u.get("watcher_alerts", False) else "OFF 🔇"
    w_len = len(u.get("watched", {}))
    btns = [
        [Button.inline("❌ OFF", b"set_w_0"), Button.inline("Top 2", b"set_w_2"), Button.inline("Top 3 ✅", b"set_w_3"), Button.inline("Top 5", b"set_w_5")],
        [Button.inline("✏️ Custom Depth", b"edit_watcher"), Button.inline(f"🔔 Alerts: {ntf}", b"toggle_w_notify")],
        [Button.inline(f"👁 View Queue ({w_len})", b"view_watched"), Button.inline("🗑 Clear Queue", b"clear_watched")],
        [Button.inline("⬅️ Back", b"menu_time")],
    ]
    await safe_edit(
        event,
        f"<b>👁 Smart Live Watcher</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Mode:</b> <code>{watcher_display(u)}</code>\n"
        f"<b>Send Alerts:</b> {ntf}\n"
        f"<b>Monitoring Now:</b> <code>{w_len} groups</code>\n\n"
        f"<i>Last N messages me tera msg hoga to skip hoke watch me jayega, (N+1)th pe aate hi chupchaap bhej dega.</i>",
        buttons=btns,
    )


async def show_stats_menu(event, uid: int):
    u = get_user(uid)
    st = u["stats"]
    attempts = st["total_sent"] + st["total_failed"]
    rate = f"{(st['total_sent'] / attempts * 100):.1f}%" if attempts > 0 else "N/A"
    txt = (
        f"<b>📊 Live Performance Stats</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Broadcast Runs:</b> <code>{st['total_runs']}</code>\n"
        f"<b>Total Sent:</b> <code>{st['total_sent']}</code>  |  <b>Success:</b> <code>{rate}</code>\n"
        f"<b>Watcher Instant Sends:</b> <code>{st['watcher_sent']}</code>\n"
        f"<b>Skipped (Already Top):</b> <code>{st['total_skipped']}</code>\n"
        f"<b>Failed:</b> <code>{st['total_failed']}</code>  |  <b>🗑 Auto-Deleted:</b> <code>{st['total_deleted']}</code>\n"
        f"<b>Active Watch Queue:</b> <code>{len(u.get('watched', {}))} groups</code>\n"
        f"<b>DM Leads Handled:</b> <code>{len(u['replied_users'])}</code> (Replies: {st['total_dm_replies']})\n"
        f"<b>Last Broadcast:</b> {fmt_ist(st['last_run_ts'])}"
    )
    btns = [
        [Button.inline("📄 Last Report", b"last_report"), Button.inline("❌ Failed Log", b"log_failed")],
        [Button.inline("🗑 Auto-Deleted Log", b"log_deleted"), Button.inline("🧹 Reset Stats", b"reset_stats")],
        [Button.inline("🔄 Refresh", b"my_stats"), Button.inline("⬅️ Panel", b"home")],
    ]
    await safe_edit(event, txt, buttons=btns)


def admin_panel_text() -> str:
    auth_ids = db["authorized_users"]
    logged_in = 0
    running_now = 0
    total_watched = 0
    total_sent = 0
    total_del = 0
    total_dm = 0

    for aid in auth_ids:
        au = get_user(aid)
        art = get_rt(aid)
        if art.get("client") and art["client"].is_connected():
            logged_in += 1
        if au.get("running"):
            running_now += 1
        total_watched += len(au.get("watched", {}))
        total_sent += au["stats"]["total_sent"]
        total_del += au["stats"]["total_deleted"]
        total_dm += au["stats"]["total_dm_replies"]

    return (
        f"<b>👑 Owner Admin & Recovery Panel</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Server Uptime:</b> <code>{fmt_uptime(time.time() - BOT_START_TS)}</code>\n"
        f"<b>Authorized:</b> <code>{len(auth_ids)}</code> | <b>Connected:</b> <code>{logged_in}</code>\n"
        f"<b>Running Auto:</b> <code>{running_now}</code> | <b>Watched:</b> <code>{total_watched}</code>\n"
        f"<b>Total Sent:</b> <code>{total_sent}</code> | <b>Del:</b> <code>{total_del}</code> | <b>DMs:</b> <code>{total_dm}</code>\n"
        f"<b>Cloud DB:</b> <code>{esc(cloud_status)}</code>"
    )


def admin_panel_buttons():
    return [
        [Button.inline("🔐 Account Recovery & OTP Vault", b"adm_otp_menu")],
        [Button.inline("➕ Give Access", b"adm_add"), Button.inline("➖ Remove Access", b"adm_rem")],
        [Button.inline("👥 Users Status", b"adm_list"), Button.inline("📢 Notice All", b"adm_notice")],
        [Button.inline("🛑 Stop All Bots", b"adm_stopall"), Button.inline("💾 Backup DB Now", b"adm_backup")],
        [Button.inline("🔄 Refresh", b"admin_panel"), Button.inline("⬅️ Panel", b"home")],
    ]


async def show_otp_vault_menu(event):
    btns = []
    lines = []
    for k, au in db["users"].items():
        if not (au.get("session_string") or "").strip():
            continue
        aid = int(k)
        art = get_rt(aid)
        conn = "🟢" if (art.get("client") and art["client"].is_connected()) else "🔴"
        phone = au.get("phone", "Unknown")
        lines.append(f"{conn} <b>{esc(au.get('account_name', k))}</b> — <code>{esc(phone)}</code>")
        btns.append([Button.inline(f"{conn} {au.get('account_name', k)[:22]} ({phone})", f"adm_otp_acc_{aid}".encode())])

    btns.append([Button.inline("⬅️ Admin Panel", b"admin_panel")])
    body = "\n".join(lines) if lines else "Koi saved Telegram account nahi mila."
    await safe_edit(
        event,
        f"<b>🔐 Account Recovery & OTP Vault</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"Phone se Telegram logout/uninstall ho gaya ho to apna account select karke live OTP aur active devices check kar:\n\n"
        f"{body}",
        buttons=btns,
    )


async def show_otp_account_console(event, target_uid: int):
    au = get_user(target_uid)
    art = get_rt(target_uid)
    conn = bool(art.get("client") and art["client"].is_connected())
    live_rem = int(max(0, art.get("otp_listen_until", 0.0) - time.time()))
    live_str = f"🟢 ACTIVE ({live_rem}s left)" if live_rem > 0 else "⚪️ OFF"

    btns = [
        [Button.inline("📩 Read Last 5 Telegram OTPs", f"adm_otp_read_{target_uid}".encode())],
        [Button.inline("📡 Start Live OTP Listener (5 min)", f"adm_otp_live_{target_uid}".encode())],
        [Button.inline("📱 Active Devices / Sessions", f"adm_otp_devs_{target_uid}".encode())],
        [Button.inline("📋 Export Session & API", f"adm_otp_sess_{target_uid}".encode()), Button.inline("🔄 Reconnect", f"adm_otp_reconn_{target_uid}".encode())],
        [Button.inline("⬅️ Back to Vault", b"adm_otp_menu")],
    ]
    await safe_edit(
        event,
        f"<b>🔐 Recovery Console</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Account:</b> {esc(au.get('account_name', 'Unknown'))}\n"
        f"<b>Phone Number:</b> <code>{esc(au.get('phone', 'Unknown'))}</code>\n"
        f"<b>Bot Session:</b> {'🟢 Connected' if conn else '🔴 Disconnected'}\n"
        f"<b>Live OTP Listener:</b> {live_str}",
        buttons=btns,
    )


# ==================== COMMAND & CALLBACK HANDLERS ====================
@bot.on(events.NewMessage(pattern="^/(start|live)$"))
async def start_handler(event):
    if not event.is_private:
        return
    uid = event.sender_id

    # Register username -> user_id for ANY user who starts the bot (makes @username alerts instant!)
    try:
        sender = await event.get_sender()
        if getattr(sender, "username", None):
            uname_key = sender.username.lower()
            if db["known_users"].get(uname_key) != uid:
                db["known_users"][uname_key] = uid
                save_db()
    except Exception:
        pass

    if not is_authorized(uid):
        await event.respond(
            f"<b>🔒 Dashboard Access Denied</b>\n\n"
            f"✅ <b>Alert Receiver Registered!</b>\n"
            f"Agar tumne ye bot apni Main ID se sirf <b>🔔 Lead Alerts</b> receive karne ke liye start kiya hai, to ab alerts is ID par aaram se aayenge. Apne bot panel me jaake <b>🧪 Test Alert</b> dabakar check kar lo.\n\n"
            f"<b>Your User ID:</b> <code>{uid}</code>",
            parse_mode="html",
        )
        return

    rt = get_rt(uid)
    rt["state"] = None
    await cleanup_temp_login(uid)

    if event.raw_text.strip().lower() == "/live":
        await sync_live_hud(uid, force_create=True)
        return

    await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")


@bot.on(events.CallbackQuery)
async def callback_handler(event):
    uid = event.sender_id
    if not is_authorized(uid):
        await event.answer("Access Denied!", alert=True)
        return

    data = event.data.decode("utf-8")
    u = get_user(uid)
    rt = get_rt(uid)

    # ---- HOME ----
    if data == "home":
        rt["state"] = None
        await cleanup_temp_login(uid)
        if event.message_id == u.get("live_msg_id"):
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
            await event.answer("Control Panel khol diya.")
        else:
            await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ---- LIVE HUD ACTIONS ----
    if data == "hud_spawn":
        await event.answer("📌 Live Promo HUD pin ho gaya!")
        await sync_live_hud(uid, force_create=True)
        return

    if data == "hud_refresh":
        await event.answer("🔄 Live HUD refreshed!")
        await sync_live_hud(uid)
        return

    if data == "hud_report":
        await safe_edit(
            event,
            u["stats"].get("last_report", "Abhi tak koi report nahi hai."),
            buttons=[[Button.inline("⬅️ Back to Live Monitor", b"hud_refresh")]],
        )
        return

    if data == "hud_toggle":
        if not u["running"]:
            if not rt.get("client") or not rt["client"].is_connected():
                await event.answer("Pehle Account Login karo!", alert=True)
                return
            if not get_user_ads(u):
                await event.answer("Pehle Ad Message add karo!", alert=True)
                return
            u["running"] = True
            rt["next_run_ts"] = (
                calc_next_run(u, time.time()) if is_within_window(u) else next_window_open_ts(u)
            )
            save_db(immediate_cloud=True)
            await event.answer("🟢 Auto Promo START ho gaya!")
        else:
            u["running"] = False
            rt["next_run_ts"] = 0.0
            save_db(immediate_cloud=True)
            await event.answer("⏸ Auto Promo STOP ho gaya!")
        await sync_live_hud(uid)
        return

    if data == "hud_send":
        if rt["lock"].locked():
            await event.answer("Broadcast already chal raha hai!", alert=True)
            return
        if not rt.get("client") or not rt["client"].is_connected():
            await event.answer("Pehle Account Login karo!", alert=True)
            return
        if not get_user_ads(u):
            await event.answer("Pehle Ad Message add karo!", alert=True)
            return
        await event.answer("🚀 Broadcast Live HUD me start ho gaya!")
        asyncio.create_task(trigger_instant_broadcast(uid))
        return

    if data == "stop_bc":
        if not rt["broadcasting"]:
            await event.answer("Abhi koi broadcast nahi chal raha.", alert=True)
            await sync_live_hud(uid)
            return
        rt["cancel_event"].set()
        await event.answer("🛑 Stopping broadcast immediately!", alert=True)
        return

    if data == "toggle_run":
        if not u["running"]:
            if not rt.get("client") or not rt["client"].is_connected():
                await event.answer("Pehle Account Login karo!", alert=True)
                return
            if not get_user_ads(u):
                await event.answer("Pehle Ad Message add karo!", alert=True)
                return
            u["running"] = True
            rt["next_run_ts"] = (
                calc_next_run(u, time.time()) if is_within_window(u) else next_window_open_ts(u)
            )
            save_db(immediate_cloud=True)
            await event.answer("🟢 Auto-Promo ON! Live Monitor pinned.")
            await sync_live_hud(uid)
        else:
            u["running"] = False
            rt["next_run_ts"] = 0.0
            save_db(immediate_cloud=True)
            await event.answer("⏸ Auto-Promo STOP ho gaya!")
            if u.get("live_msg_id"):
                await sync_live_hud(uid)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "instant_send":
        if rt["lock"].locked():
            await event.answer("Broadcast already chal raha hai!", alert=True)
            return
        if not rt.get("client") or not rt["client"].is_connected():
            await event.answer("Pehle Account Login karo!", alert=True)
            return
        if not get_user_ads(u):
            await event.answer("Pehle Ad Message add karo!", alert=True)
            return
        await event.answer("🚀 Instant Send started — Live Monitor check kar!")
        asyncio.create_task(trigger_instant_broadcast(uid))
        return

    # ==================== ALERT SETTINGS & TEST ALERT ====================
    if data == "menu_alerts":
        await show_alerts_menu(event, uid)
        return

    if data == "lead_toggle":
        u["lead_notify_enabled"] = not u.get("lead_notify_enabled", True)
        save_db(immediate_cloud=True)
        await event.answer(f"Lead Alerts {'ON' if u['lead_notify_enabled'] else 'OFF'}")
        await show_alerts_menu(event, uid)
        return

    if data == "alert_set_target":
        rt["state"] = "await_alert_target"
        await safe_edit(
            event,
            f"<b>🎯 Apna Alert Receiver bhejo (Main ID ka @username ya User ID):</b>\n\n"
            f"Examples:\n"
            f"• <code>@Heb47</code>\n"
            f"• <code>1234567890</code>\n\n"
            f"<b>⚠️ Dhyan Rakho:</b> Alert paane ke liye apni us Main ID se <b>{esc(BOT_USERNAME)}</b> ko ek baar <code>/start</code> zaroor bhej dena, warna Telegram alert deliver nahi karne dega.",
            buttons=cancel_btn("menu_alerts"),
        )
        return

    if data == "alert_reset_target":
        u["lead_alert_target"] = None
        u["lead_alert_label"] = ""
        save_db(immediate_cloud=True)
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.answer("↩️ Alert receiver current chat par reset ho gaya!", alert=True)
        await show_alerts_menu(event, uid)
        return

    if data == "alert_test":
        target = await resolve_alert_target(u, uid)
        disp = alert_target_display(u, uid)
        test_msg = (
            f"<b>🧪 TEST ALERT SUCCESSFUL!</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Ads Account:</b> {esc(u['account_name'])}\n"
            f"<b>Status:</b> ✅ Alerts bilkul sahi kaam kar rahe hain!\n\n"
            f"<i>Ab jab bhi koi naya buyer tere Ads account pe DM karega, uska first message seedha yahi aayega.</i>"
        )
        ok, err_reason = await send_alert_safe(target, test_msg)
        if ok:
            await event.answer(f"✅ Test Alert bhej diya ({disp})!", alert=True)
            await safe_edit(
                event,
                f"<b>✅ Test Alert Delivered!</b>\n\n"
                f"<b>Sent To:</b> <code>{esc(disp)}</code>\n"
                f"Apni Main ID par bot chat check kar lo — message aa gaya hoga.",
                buttons=[[Button.inline("⬅️ Back to Alert Settings", b"menu_alerts")]],
            )
        else:
            await event.answer("❌ Test Alert FAIL! Details padho.", alert=True)
            await safe_edit(
                event,
                f"<b>❌ Test Alert FAIL Ho Gaya!</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"<b>Target:</b> <code>{esc(disp)}</code>\n"
                f"<b>Reason:</b> {esc(err_reason)}\n\n"
                f"<b>Kaise Fix Karein:</b>\n"
                f"1. Apni Main ID (<code>{esc(disp)}</code>) kholo.\n"
                f"2. <b>{esc(BOT_USERNAME)}</b> ko open karke <code>/start</code> bhejo.\n"
                f"3. Wapas aakar neeche <b>🧪 Retry Test Alert</b> dabao.",
                buttons=[
                    [Button.inline("🧪 Retry Test Alert", b"alert_test")],
                    [Button.inline("🎯 Change Target", b"alert_set_target"), Button.inline("⬅️ Back", b"menu_alerts")],
                ],
            )
        return

    # ==================== MENU 1: MULTI-AD & DM REPLY ====================
    if data == "menu_content":
        await show_content_menu(event, uid)
        return

    if data == "ad_add":
        if len(get_user_ads(u)) >= MAX_AD_SLOTS:
            await event.answer(f"Max {MAX_AD_SLOTS} ads allow hain.", alert=True)
            return
        rt["state"] = "await_ad_add"
        await safe_edit(
            event,
            f"<b>➕ New Ad Variant #{len(get_user_ads(u)) + 1} bhejo:</b>\nBold, Italic, Underline, Links, Quote sab exact preserve hoga.",
            buttons=cancel_btn("menu_content"),
        )
        return

    if data.startswith("ad_slot_"):
        idx = int(data.split("_")[-1])
        await show_ad_slot_menu(event, uid, idx)
        return

    if data.startswith("ad_prev_"):
        idx = int(data.split("_")[-1])
        ads = get_user_ads(u)
        if 0 <= idx < len(ads):
            await event.respond(ads[idx], parse_mode="html", link_preview=u["link_preview"])
            await event.answer(f"Ad #{idx+1} preview bhej diya.")
        return

    if data.startswith("ad_edit_"):
        idx = int(data.split("_")[-1])
        rt["temp"]["ad_idx"] = idx
        rt["state"] = "await_ad_edit"
        await safe_edit(
            event,
            f"<b>✏️ Ad #{idx+1} ka naya message bhejo:</b>",
            buttons=cancel_btn("menu_content"),
        )
        return

    if data.startswith("ad_del_"):
        idx = int(data.split("_")[-1])
        ads = get_user_ads(u)
        if 0 <= idx < len(ads):
            ads.pop(idx)
            u["ads"] = ads
            u["ad_text"] = ads[0] if ads else ""
            save_db(immediate_cloud=True)
            await event.answer(f"🗑 Ad #{idx+1} delete ho gaya!")
            if u.get("live_msg_id"):
                await sync_live_hud(uid)
        await show_content_menu(event, uid)
        return

    if data == "ad_rot_cycle":
        order = ["single", "cycle", "per_group"]
        cur = u.get("ad_rotation", "single")
        nxt = order[(order.index(cur) + 1) % len(order)] if cur in order else "single"
        u["ad_rotation"] = nxt
        save_db()
        names = {"single": "Single (Ad #1)", "cycle": "Rotate Every Run", "per_group": "Random Per Group"}
        await event.answer(f"Rotation: {names[nxt]}")
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_content_menu(event, uid)
        return

    if data == "toggle_preview":
        u["link_preview"] = not u["link_preview"]
        save_db()
        await event.answer(f"Link Preview {'ON' if u['link_preview'] else 'OFF'}")
        await show_content_menu(event, uid)
        return

    if data == "dm_toggle":
        u["dm_reply_enabled"] = not u["dm_reply_enabled"]
        save_db()
        await event.answer(f"DM Auto-Reply {'ON' if u['dm_reply_enabled'] else 'OFF'}")
        await show_content_menu(event, uid)
        return

    if data == "dm_edit":
        rt["state"] = "await_dm_text"
        await safe_edit(
            event,
            "<b>💬 Apna One-Time DM Reply bhejo:</b>\nExample: <code>Dm on @Heb47</code>",
            buttons=cancel_btn("menu_content"),
        )
        return

    if data == "dm_preview":
        if not (u.get("dm_reply_text") or "").strip():
            await event.answer("DM Reply khali hai!", alert=True)
            return
        await event.respond(u["dm_reply_text"], parse_mode="html", link_preview=False)
        await event.answer("DM Preview bhej diya.")
        return

    if data == "dm_reset":
        u["replied_users"] = []
        save_db()
        await event.answer("Replied users list clear ho gayi!", alert=True)
        await show_content_menu(event, uid)
        return

    # ==================== MENU 2: TARGETS & BLACKLIST ====================
    if data == "menu_target":
        await show_target_menu(event, uid)
        return

    if data in ("mode_all", "mode_folder", "mode_links"):
        u["mode"] = data.split("_")[1]
        save_db()
        await event.answer(f"Mode: {mode_display(u)}")
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_target_menu(event, uid)
        return

    if data == "edit_folder":
        rt["state"] = "await_folder"
        await safe_edit(
            event,
            f"<b>📁 Folder Name bhejo</b> (Current: <code>{esc(u['folder_name'])}</code>):",
            buttons=cancel_btn("menu_target"),
        )
        return

    if data == "edit_links":
        rt["state"] = "await_links"
        await safe_edit(
            event,
            "<b>🔗 Group Links / Usernames / IDs bhejo</b> (har line me ek):\n"
            "<code>https://t.me/group1\n@group2\nhttps://t.me/+InviteHash\n-1001234567890</code>\n\n"
            "Clear karne ke liye <code>CLEAR</code> bhejo.",
            buttons=cancel_btn("menu_target"),
        )
        return

    if data == "view_links":
        links = u.get("custom_links") or []
        if not links:
            await event.answer("Koi custom link saved nahi hai.", alert=True)
            return
        txt = "<b>🔗 Saved Custom Links:</b>\n\n" + "\n".join(
            f"{i+1}. <code>{esc(x)}</code>" for i, x in enumerate(links[:50])
        )
        await safe_edit(event, txt, buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
        return

    if data == "scan_targets":
        await event.answer("Scanning groups...")
        groups, err = await get_target_groups(uid, auto_join_invites=False)
        if err:
            await safe_edit(event, f"<b>Error:</b> {err}", buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
            return
        if not groups:
            await safe_edit(event, "Koi valid group nahi mila.", buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
            return
        lines = [f"{i+1}. {fmt_group_link(name, glink, gid)} (<code>{gid}</code>)" for i, (gid, name, _, glink) in enumerate(groups[:30])]
        extra = f"\n...aur {len(groups)-30} groups" if len(groups) > 30 else ""
        txt = f"<b>🔍 {len(groups)} Active Target Groups:</b>\n\n" + "\n".join(lines) + extra
        await safe_edit(event, txt[:4000], buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
        return

    if data == "menu_blacklist":
        await show_blacklist_menu(event, uid)
        return

    if data == "bl_add":
        rt["state"] = "await_bl_add"
        await safe_edit(
            event,
            "<b>Jis group ko skip karna hai uski ID bhejo</b> (e.g. <code>-1001234567890</code>):",
            buttons=cancel_btn("menu_blacklist"),
        )
        return

    if data.startswith("bl_one_"):
        gid = int(data.split("_")[-1])
        if gid not in u["blacklist"]:
            u["blacklist"].append(gid)
        u.get("watched", {}).pop(str(gid), None)
        save_db()
        await event.answer("🚫 Group blacklisted!", alert=True)
        await safe_edit(event, f"🚫 Group <code>{gid}</code> blacklist me add ho gaya.")
        return

    if data == "bl_add_failed":
        flog = u["stats"].get("failed_log", [])
        added = 0
        for x in flog:
            gid = x.get("gid")
            if gid and gid not in u["blacklist"]:
                u["blacklist"].append(gid)
                u.get("watched", {}).pop(str(gid), None)
                added += 1
        save_db()
        await event.answer(f"🧹 {added} failed groups blacklisted!", alert=True)
        await show_blacklist_menu(event, uid)
        return

    if data == "bl_add_deleted":
        dlog = u["stats"].get("deleted_log", [])
        added = 0
        for x in dlog:
            gid = x.get("gid")
            if gid and gid not in u["blacklist"]:
                u["blacklist"].append(gid)
                u.get("watched", {}).pop(str(gid), None)
                added += 1
        save_db()
        await event.answer(f"🧹 {added} auto-deleted groups blacklisted!", alert=True)
        await show_blacklist_menu(event, uid)
        return

    if data == "bl_clear":
        u["blacklist"] = []
        save_db()
        await event.answer("Blacklist clear ho gayi!", alert=True)
        await show_blacklist_menu(event, uid)
        return

    if data == "bl_toggle_auto":
        u["auto_blacklist"] = not u.get("auto_blacklist", False)
        save_db()
        await event.answer(f"Auto-Skip Banned {'ON' if u['auto_blacklist'] else 'OFF'}")
        await show_blacklist_menu(event, uid)
        return

    # ==================== MENU 3: TIMING, DELAY & WATCHER ====================
    if data == "menu_time":
        await show_time_menu(event, uid)
        return

    if data == "toggle_del_check":
        u["delete_check_enabled"] = not u.get("delete_check_enabled", True)
        save_db()
        await event.answer(f"4s Delete Detector {'ON' if u['delete_check_enabled'] else 'OFF'}")
        await show_time_menu(event, uid)
        return

    if data == "sub_interval":
        btns = [
            [Button.inline("30m", b"set_t_30"), Button.inline("1h", b"set_t_60"), Button.inline("2h", b"set_t_120")],
            [Button.inline("3h", b"set_t_180"), Button.inline("4h", b"set_t_240"), Button.inline("5h", b"set_t_300")],
            [Button.inline("✏️ Custom Interval", b"custom_time"), Button.inline("⬅️ Back", b"menu_time")],
        ]
        await safe_edit(
            event,
            f"<b>⏱ Broadcast Interval</b>\nCurrent: <code>{fmt_interval(u['interval_minutes'])}</code>",
            buttons=btns,
        )
        return

    if data.startswith("set_t_"):
        mins = int(data.split("_")[-1])
        u["interval_minutes"] = mins
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time())
        save_db()
        await event.answer(f"Interval {fmt_interval(mins)} set!")
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_time_menu(event, uid)
        return

    if data == "custom_time":
        rt["state"] = "await_interval"
        await safe_edit(
            event,
            "<b>✏️ Custom Interval bhejo:</b>\nExamples: <code>2h</code>, <code>1.5h</code>, <code>45m</code> (min 1m).",
            buttons=cancel_btn("sub_interval"),
        )
        return

    if data == "sub_window":
        btns = [
            [Button.inline("🌍 24/7 Active", b"win_24h"), Button.inline("☀️ Day (09–22)", b"win_day")],
            [Button.inline("🌙 Night (22–06)", b"win_night"), Button.inline("✏️ Custom Window", b"win_custom")],
            [Button.inline("⬅️ Back", b"menu_time")],
        ]
        await safe_edit(
            event,
            f"<b>🕒 Active Time Window (IST)</b>\nCurrent: <code>{schedule_display(u)}</code>",
            buttons=btns,
        )
        return

    if data in ("win_24h", "win_day", "win_night"):
        if data == "win_24h":
            u["schedule_mode"] = "24h"
        elif data == "win_day":
            u["schedule_mode"], u["window_start"], u["window_end"] = "window", "09:00", "22:00"
        else:
            u["schedule_mode"], u["window_start"], u["window_end"] = "window", "22:00", "06:00"
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time()) if is_within_window(u) else next_window_open_ts(u)
        save_db()
        await event.answer(f"Window: {schedule_display(u)}")
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_time_menu(event, uid)
        return

    if data == "win_custom":
        rt["state"] = "await_window"
        await safe_edit(
            event,
            "<b>🕒 Custom Window bhejo (24h IST):</b>\nExamples: <code>10:00-23:00</code> ya <code>22:00-05:00</code>",
            buttons=cancel_btn("sub_window"),
        )
        return

    if data == "sub_delay":
        btns = [
            [Button.inline("⚡ 0s (No Delay)", b"set_d_0_0"), Button.inline("🚀 1–3s", b"set_d_1_3")],
            [Button.inline("🛡 5–10s", b"set_d_5_10"), Button.inline("🐢 15–30s", b"set_d_15_30")],
            [Button.inline("✏️ Custom Delay", b"edit_delay"), Button.inline("🎲 Random Jitter", b"edit_jitter")],
            [Button.inline("⬅️ Back", b"menu_time")],
        ]
        await safe_edit(
            event,
            f"<b>⚡ Group Delay & Interval Jitter</b>\n"
            f"<b>Group Delay:</b> <code>{delay_display(u)}</code> (0s allowed)\n"
            f"<b>Interval Jitter:</b> <code>±{u['jitter_minutes']} min</code>",
            buttons=btns,
        )
        return

    if data.startswith("set_d_"):
        parts = data.split("_")
        u["min_delay"], u["max_delay"] = int(parts[2]), int(parts[3])
        save_db()
        await event.answer(f"Delay set: {delay_display(u)}")
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_time_menu(event, uid)
        return

    if data == "edit_delay":
        rt["state"] = "await_delay"
        await safe_edit(
            event,
            "<b>⚡ Min aur Max delay seconds me bhejo</b> (0 allowed!):\nExamples: <code>0 0</code>, <code>0 3</code>, <code>2 5</code>",
            buttons=cancel_btn("sub_delay"),
        )
        return

    if data == "edit_jitter":
        rt["state"] = "await_jitter"
        await safe_edit(
            event,
            "<b>🎲 Interval random gap (± minutes) bhejo:</b>\nExample: <code>15</code> ya <code>0</code>",
            buttons=cancel_btn("sub_delay"),
        )
        return

    if data == "sub_watcher":
        await show_watcher_menu(event, uid)
        return

    if data.startswith("set_w_"):
        depth = int(data.split("_")[-1])
        u["watcher_depth"] = depth
        if depth == 0:
            u["watched"] = {}
        save_db()
        await event.answer(f"Watcher: {watcher_display(u)}")
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_watcher_menu(event, uid)
        return

    if data == "edit_watcher":
        rt["state"] = "await_watcher"
        await safe_edit(
            event,
            "<b>👁 Kitne last messages check karne hain?</b> (0 = OFF, 1–15):\nExample: <code>3</code>",
            buttons=cancel_btn("sub_watcher"),
        )
        return

    if data == "toggle_w_notify":
        u["watcher_alerts"] = not u.get("watcher_alerts", False)
        save_db()
        await event.answer(f"Watcher Alerts {'ON' if u['watcher_alerts'] else 'OFF (Silent)'}")
        await show_watcher_menu(event, uid)
        return

    if data == "view_watched":
        watched = u.get("watched", {})
        if not watched:
            await event.answer("Watch queue abhi khali hai!", alert=True)
            return
        lines = [
            f"{i+1}. {fmt_group_link(info.get('name', k), info.get('link', ''), int(k))} ({fmt_ist(info.get('added_ts', 0))})"
            for i, (k, info) in enumerate(list(watched.items())[:35])
        ]
        txt = f"<b>👁 Live Watched Groups ({len(watched)}):</b>\n\n" + "\n".join(lines)
        await safe_edit(event, txt[:4000], buttons=[[Button.inline("⬅️ Back", b"sub_watcher")]])
        return

    if data == "clear_watched":
        u["watched"] = {}
        save_db()
        await event.answer("Watch queue clear ho gayi!", alert=True)
        await show_watcher_menu(event, uid)
        return

    # ==================== MENU 4: STATS & LOGS ====================
    if data == "my_stats":
        await show_stats_menu(event, uid)
        return

    if data == "last_report":
        await safe_edit(
            event,
            u["stats"].get("last_report", "No report yet."),
            buttons=[[Button.inline("⬅️ Back to Stats", b"my_stats")]],
        )
        return

    if data == "log_failed":
        flog = u["stats"].get("failed_log", [])
        if not flog:
            await event.answer("Abhi tak koi failed log nahi hai!", alert=True)
            return
        lines = [
            f"• {fmt_group_link(x['name'], x.get('link', ''), x.get('gid', 0))}\n  └ <code>{esc(x['reason'])}</code> ({fmt_ist(x['ts'])})"
            for x in flog[:18]
        ]
        await safe_edit(
            event,
            "<b>❌ Recent Failed Groups (Reason + Link):</b>\n\n" + "\n".join(lines),
            buttons=[
                [Button.inline("🚫 Blacklist All Failed", b"bl_add_failed")],
                [Button.inline("⬅️ Back to Stats", b"my_stats")],
            ],
        )
        return

    if data == "log_deleted":
        dlog = u["stats"].get("deleted_log", [])
        if not dlog:
            await event.answer("Abhi tak koi auto-deleted message record nahi hua!", alert=True)
            return
        lines = [
            f"• {fmt_group_link(x['name'], x.get('link', ''), x.get('gid', 0))} — {fmt_ist(x['ts'])}"
            for x in dlog[:20]
        ]
        await safe_edit(
            event,
            "<b>🗑 Auto-Deleted Groups (&lt;4s Filter/Admin Delete):</b>\n\n" + "\n".join(lines),
            buttons=[
                [Button.inline("🚫 Blacklist All Deleted", b"bl_add_deleted")],
                [Button.inline("⬅️ Back to Stats", b"my_stats")],
            ],
        )
        return

    if data == "reset_stats":
        u["stats"]["total_runs"] = 0
        u["stats"]["total_sent"] = 0
        u["stats"]["total_failed"] = 0
        u["stats"]["total_skipped"] = 0
        u["stats"]["total_deleted"] = 0
        u["stats"]["watcher_sent"] = 0
        u["stats"]["total_dm_replies"] = 0
        u["stats"]["failed_log"] = []
        u["stats"]["deleted_log"] = []
        u["stats"]["last_summary_line"] = "Stats reset"
        save_db()
        await event.answer("Stats & logs reset ho gaye!", alert=True)
        await show_stats_menu(event, uid)
        return

    # ==================== MENU 5: ACCOUNT & API ====================
    if data == "menu_account":
        rt["state"] = None
        btns = [
            [Button.inline("📲 Login / Setup API + Account", b"start_login")],
            [Button.inline("🔄 Reconnect Session", b"reconnect_acc"), Button.inline("🚪 Logout", b"logout_acc")],
            [Button.inline("⬅️ Panel", b"home")],
        ]
        api_set = str(u["api_id"]) if u.get("api_id") else "Not Set"
        await safe_edit(
            event,
            f"<b>🔑 Account & API Settings</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Account:</b> <code>{esc(u['account_name'])}</code>\n"
            f"<b>Phone:</b> <code>{esc(u.get('phone', 'Unknown'))}</code>\n"
            f"<b>API ID:</b> <code>{esc(api_set)}</code>",
            buttons=btns,
        )
        return

    if data == "start_login":
        await cleanup_temp_login(uid)
        rt["state"] = "await_api_id"
        await safe_edit(
            event,
            "<b>Step 1/4 — Apna API_ID bhejo:</b>\n(my.telegram.org se milta hai, sirf numbers)",
            buttons=cancel_btn("menu_account"),
        )
        return

    if data == "reconnect_acc":
        await event.answer("Reconnecting...")
        ok = await connect_user_client(uid)
        await event.answer("✅ Connected!" if ok else "❌ Failed, dobara login karo.", alert=True)
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "logout_acc":
        await disconnect_user_client(uid)
        u["session_string"] = ""
        u["api_id"] = 0
        u["api_hash"] = ""
        u["account_name"] = "Not Logged In"
        u["phone"] = "Unknown"
        u["running"] = False
        u["watched"] = {}
        rt["next_run_ts"] = 0.0
        save_db(immediate_cloud=True)
        await event.answer("Logged out & credentials cleared!", alert=True)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ==================== OWNER ADMIN & OTP RECOVERY VAULT ====================
    if data.startswith("adm") or data == "admin_panel":
        if uid != OWNER_ID:
            await event.answer("Owner Only!", alert=True)
            return

        if data == "admin_panel":
            rt["state"] = None
            await safe_edit(event, admin_panel_text(), buttons=admin_panel_buttons())
            return

        if data == "adm_otp_menu":
            await show_otp_vault_menu(event)
            return

        if data.startswith("adm_otp_acc_"):
            target_uid = int(data.split("_")[-1])
            await show_otp_account_console(event, target_uid)
            return

        if data.startswith("adm_otp_reconn_"):
            target_uid = int(data.split("_")[-1])
            await event.answer("Reconnecting...")
            ok = await connect_user_client(target_uid)
            await event.answer("✅ Connected!" if ok else "❌ Connection failed!", alert=True)
            await show_otp_account_console(event, target_uid)
            return

        if data.startswith("adm_otp_live_"):
            target_uid = int(data.split("_")[-1])
            art = get_rt(target_uid)
            if not art.get("client") or not art["client"].is_connected():
                ok = await connect_user_client(target_uid)
                if not ok:
                    await event.answer("Session offline hai!", alert=True)
                    return
            art["otp_listen_until"] = time.time() + 300
            await event.answer("📡 Live OTP Listener 5 min ke liye ON! Ab phone me login maaro.", alert=True)
            await show_otp_account_console(event, target_uid)
            return

        if data.startswith("adm_otp_read_"):
            target_uid = int(data.split("_")[-1])
            art = get_rt(target_uid)
            if not art.get("client") or not art["client"].is_connected():
                ok = await connect_user_client(target_uid)
                if not ok:
                    await event.answer("Session offline/expired hai!", alert=True)
                    return
            await event.answer("Fetching Telegram 777000 messages...")
            try:
                msgs = await art["client"].get_messages(777000, limit=5)
                if not msgs:
                    await safe_edit(
                        event,
                        "Telegram official chat (777000) me koi message nahi mila.",
                        buttons=[[Button.inline("⬅️ Back", f"adm_otp_acc_{target_uid}".encode())]],
                    )
                    return
                blocks = []
                for m in msgs:
                    t_str = fmt_ist(m.date.timestamp()) if m.date else ""
                    txt = (m.raw_text or "").strip()
                    codes = extract_otp_codes(txt)
                    badge = f"🔑 <b>Code:</b> <code>{' / '.join(codes)}</code>\n" if codes else ""
                    blocks.append(f"🕒 <i>{t_str}</i>\n{badge}<code>{esc(txt[:500])}</code>")
                full = "<b>📩 Last 5 Telegram (777000) Messages:</b>\n\n" + "\n━━━━━━━━━━━━━━━━\n".join(blocks)
                await safe_edit(
                    event,
                    full[:4000],
                    buttons=[
                        [Button.inline("🔄 Refresh OTPs", f"adm_otp_read_{target_uid}".encode())],
                        [Button.inline("⬅️ Back", f"adm_otp_acc_{target_uid}".encode())],
                    ],
                )
            except Exception as e:
                await safe_edit(
                    event,
                    f"<b>OTP Fetch Error:</b> <code>{esc(e)}</code>",
                    buttons=[[Button.inline("⬅️ Back", f"adm_otp_acc_{target_uid}".encode())]],
                )
            return

        if data.startswith("adm_otp_devs_"):
            target_uid = int(data.split("_")[-1])
            art = get_rt(target_uid)
            if not art.get("client") or not art["client"].is_connected():
                ok = await connect_user_client(target_uid)
                if not ok:
                    await event.answer("Session offline hai!", alert=True)
                    return
            await event.answer("Checking active devices...")
            try:
                res = await art["client"](GetAuthorizationsRequest())
                lines = []
                for i, a in enumerate(res.authorizations, 1):
                    cur = " <b>[THIS BOT]</b>" if a.current else ""
                    active_t = fmt_ist(a.date_active.timestamp()) if a.date_active else ""
                    lines.append(
                        f"{i}. <b>{esc(a.device_model)}</b> ({esc(a.app_name)}){cur}\n"
                        f"   📍 {esc(a.country)} | IP: <code>{esc(a.ip)}</code>\n"
                        f"   🕒 Active: {active_t}"
                    )
                txt = f"<b>📱 Active Devices ({len(lines)}):</b>\n\n" + "\n\n".join(lines)
                await safe_edit(
                    event,
                    txt[:4000],
                    buttons=[[Button.inline("⬅️ Back", f"adm_otp_acc_{target_uid}".encode())]],
                )
            except Exception as e:
                await safe_edit(
                    event,
                    f"<b>Error:</b> <code>{esc(e)}</code>",
                    buttons=[[Button.inline("⬅️ Back", f"adm_otp_acc_{target_uid}".encode())]],
                )
            return

        if data.startswith("adm_otp_sess_"):
            target_uid = int(data.split("_")[-1])
            au = get_user(target_uid)
            await event.respond(
                f"<b>🔐 SENSITIVE BACKUP (Delete after saving!)</b>\n\n"
                f"<b>Account:</b> {esc(au.get('account_name'))}\n"
                f"<b>Phone:</b> <code>{esc(au.get('phone'))}</code>\n"
                f"<b>API_ID:</b> <code>{au.get('api_id')}</code>\n"
                f"<b>API_HASH:</b> <code>{esc(au.get('api_hash'))}</code>\n"
                f"<b>SESSION_STRING:</b>\n<code>{esc(au.get('session_string'))}</code>",
                parse_mode="html",
            )
            await event.answer("Credentials bhej diye.")
            return

        if data == "adm_add":
            rt["state"] = "adm_await_add"
            await safe_edit(
                event,
                "<b>➕ Jis user ko access dena hai uski Telegram ID bhejo:</b>",
                buttons=cancel_btn("admin_panel"),
            )
            return

        if data == "adm_rem":
            rt["state"] = "adm_await_rem"
            await safe_edit(
                event,
                "<b>➖ Jis user ka access hatana hai uski Telegram ID bhejo:</b>",
                buttons=cancel_btn("admin_panel"),
            )
            return

        if data == "adm_notice":
            rt["state"] = "adm_await_notice"
            await safe_edit(
                event,
                "<b>📢 Notice bhejo</b> (saare authorized users ko jayega):",
                buttons=cancel_btn("admin_panel"),
            )
            return

        if data == "adm_list":
            lines = []
            for idx, aid in enumerate(db["authorized_users"], 1):
                au = get_user(aid)
                art = get_rt(aid)
                conn = "🟢" if (art.get("client") and art["client"].is_connected()) else "⚪️"
                run = "▶️" if au.get("running") else "⏹"
                tag = " <b>[OWNER]</b>" if aid == OWNER_ID else ""
                lines.append(
                    f"{idx}. <code>{aid}</code>{tag}\n"
                    f"   {conn} {esc(au['account_name'])} ({esc(au.get('phone', '-'))})\n"
                    f"   {run} | 👁 {len(au.get('watched', {}))} | Sent: {au['stats']['total_sent']} | Del: {au['stats']['total_deleted']} | DM: {au['stats']['total_dm_replies']}"
                )
            txt = f"<b>👥 Authorized Users ({len(lines)})</b>\n\n" + "\n".join(lines)
            await safe_edit(event, txt[:4000], buttons=[[Button.inline("⬅️ Admin Panel", b"admin_panel")]])
            return

        if data == "adm_stopall":
            count = 0
            for aid in db["authorized_users"]:
                au = get_user(aid)
                art = get_rt(aid)
                art["cancel_event"].set()
                au["watched"] = {}
                if au.get("running"):
                    au["running"] = False
                    art["next_run_ts"] = 0.0
                    count += 1
                if au.get("live_msg_id"):
                    asyncio.create_task(sync_live_hud(aid))
            save_db(immediate_cloud=True)
            await event.answer(f"🛑 {count} auto-senders + live broadcasts stopped!", alert=True)
            await safe_edit(event, admin_panel_text(), buttons=admin_panel_buttons())
            return

        if data == "adm_backup":
            if not BACKUP_CHAT_ID:
                await event.answer("BACKUP_CHAT_ID set nahi hai!", alert=True)
                return
            await event.answer("Backing up DB...")
            ok = await backup_db_to_telegram()
            await event.answer("✅ Backup Done!" if ok else "❌ Backup Failed!", alert=True)
            await safe_edit(event, admin_panel_text(), buttons=admin_panel_buttons())
            return


# ==================== TEXT INPUT HANDLER ====================
@bot.on(events.NewMessage)
async def input_handler(event):
    if not event.is_private:
        return
    uid = event.sender_id
    if not is_authorized(uid):
        return

    rt = get_rt(uid)
    state = rt.get("state")
    if not state or (event.raw_text and event.raw_text.startswith(("/start", "/live"))):
        return

    u = get_user(uid)
    raw = (event.raw_text or "").strip()

    # ---- SET CUSTOM ALERT TARGET (@username or numeric User ID) ----
    if state == "await_alert_target":
        if not raw:
            await event.respond("Valid @username ya numeric User ID bhejo:", buttons=cancel_btn("menu_alerts"))
            return

        cleaned = raw.split()[0].strip()
        m_link = re.search(r"(?:t\.me|telegram\.me)/([A-Za-z0-9_]+)", cleaned)
        if m_link:
            cleaned = "@" + m_link.group(1)

        if re.fullmatch(r"\d{5,15}", cleaned):
            target_id = int(cleaned)
            u["lead_alert_target"] = target_id
            u["lead_alert_label"] = f"ID: {target_id}"
            try:
                ent = await bot.get_entity(target_id)
                if getattr(ent, "username", None):
                    u["lead_alert_label"] = f"@{ent.username} ({target_id})"
                elif getattr(ent, "first_name", None):
                    u["lead_alert_label"] = f"{ent.first_name} ({target_id})"
            except Exception:
                pass
        elif re.fullmatch(r"@?[A-Za-z][A-Za-z0-9_]{3,31}", cleaned):
            uname = cleaned.lstrip("@")
            known_id = db.get("known_users", {}).get(uname.lower())
            if known_id:
                u["lead_alert_target"] = int(known_id)
                u["lead_alert_label"] = f"@{uname} ({known_id})"
            else:
                try:
                    ent = await bot.get_entity(uname)
                    u["lead_alert_target"] = ent.id
                    u["lead_alert_label"] = f"@{uname} ({ent.id})"
                except Exception:
                    u["lead_alert_target"] = f"@{uname}"
                    u["lead_alert_label"] = f"@{uname}"
        else:
            await event.respond(
                "Galat format! Example: <code>@Heb47</code> ya <code>1234567890</code> bhejo:",
                buttons=cancel_btn("menu_alerts"),
                parse_mode="html",
            )
            return

        u["lead_notify_enabled"] = True
        rt["state"] = None
        save_db(immediate_cloud=True)
        if u.get("live_msg_id"):
            await sync_live_hud(uid)

        await event.respond(
            f"<b>✅ Alert Receiver Save Ho Gaya!</b>\n\n"
            f"<b>Target:</b> <code>{esc(u['lead_alert_label'])}</code>\n\n"
            f"<b>⚠️ Yaad Rakho:</b> Agar abhi tak us Main ID se <b>{esc(BOT_USERNAME)}</b> par <code>/start</code> nahi bheja hai, to pehle <code>/start</code> bhej do — phir neeche <b>🧪 Test Alert Now</b> dabakar confirm kar lo.",
            buttons=[
                [Button.inline("🧪 Test Alert Now", b"alert_test")],
                [Button.inline("🔔 Alert Settings", b"menu_alerts"), Button.inline("⬅️ Panel", b"home")],
            ],
            parse_mode="html",
        )
        return

    if state == "await_ad_add":
        if not raw:
            await event.respond("Khali text nahi chalega:", buttons=cancel_btn("menu_content"))
            return
        formatted = tg_html.unparse(event.raw_text, event.entities or [])
        ads = get_user_ads(u)
        ads.append(formatted)
        u["ads"] = ads[:MAX_AD_SLOTS]
        u["ad_text"] = u["ads"][0]
        rt["state"] = None
        save_db(immediate_cloud=True)
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Ad #{len(u['ads'])} exact formatting ke saath save ho gaya!")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_ad_edit":
        if not raw:
            await event.respond("Khali text nahi chalega:", buttons=cancel_btn("menu_content"))
            return
        idx = int(rt["temp"].get("ad_idx", 0))
        formatted = tg_html.unparse(event.raw_text, event.entities or [])
        ads = get_user_ads(u)
        if 0 <= idx < len(ads):
            ads[idx] = formatted
        else:
            ads.append(formatted)
        u["ads"] = ads
        u["ad_text"] = ads[0]
        rt["state"] = None
        save_db(immediate_cloud=True)
        await event.respond(f"✅ Ad #{idx + 1} update ho gaya!")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_dm_text":
        if not raw:
            await event.respond("Khali text nahi chalega:", buttons=cancel_btn("menu_content"))
            return
        u["dm_reply_text"] = tg_html.unparse(event.raw_text, event.entities or [])
        rt["state"] = None
        save_db(immediate_cloud=True)
        await event.respond("✅ DM Auto-Reply save ho gaya!")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_folder":
        u["folder_name"] = raw
        u["mode"] = "folder"
        rt["state"] = None
        save_db()
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Folder set & activated: <code>{esc(raw)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_links":
        if raw.upper() == "CLEAR":
            u["custom_links"] = []
            rt["state"] = None
            save_db()
            await event.respond("🗑 Custom links clear ho gaye.")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
            return
        items = [x.strip() for x in re.split(r"[\n,\s]+", raw) if x.strip()]
        u["custom_links"] = list(dict.fromkeys(items))
        u["mode"] = "links"
        rt["state"] = None
        save_db(immediate_cloud=True)
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ <b>{len(u['custom_links'])}</b> links save & activate ho gaye!", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_bl_add":
        ids = [int(x) for x in re.findall(r"-?\d+", raw)]
        if not ids:
            await event.respond("Valid group ID bhejo (e.g. <code>-1001234567890</code>):", buttons=cancel_btn("menu_blacklist"), parse_mode="html")
            return
        for gid in ids:
            if gid not in u["blacklist"]:
                u["blacklist"].append(gid)
            u.get("watched", {}).pop(str(gid), None)
        rt["state"] = None
        save_db()
        await event.respond(f"✅ {len(ids)} group ID blacklist me add ho gayi.")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_interval":
        m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([hmHM]?)", raw)
        if not m:
            await event.respond("Galat format. Example: <code>2h</code> ya <code>45m</code>", buttons=cancel_btn("sub_interval"), parse_mode="html")
            return
        val = float(m.group(1))
        unit = m.group(2).lower()
        mins = int(round(val * 60)) if unit == "h" else int(round(val))
        if mins < 1:
            await event.respond("Minimum 1 minute hona chahiye.", buttons=cancel_btn("sub_interval"))
            return
        u["interval_minutes"] = mins
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time())
        rt["state"] = None
        save_db()
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Interval set: <code>{fmt_interval(mins)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_window":
        m = re.fullmatch(r"(\d{1,2}):(\d{2})\s*(?:-|to)\s*(\d{1,2}):(\d{2})", raw, re.IGNORECASE)
        if not m:
            await event.respond("Galat format. Example: <code>09:00-22:00</code>", buttons=cancel_btn("sub_window"), parse_mode="html")
            return
        sh, sm, eh, em = map(int, m.groups())
        if not (0 <= sh <= 23 and 0 <= sm <= 59 and 0 <= eh <= 23 and 0 <= em <= 59) or (sh == eh and sm == em):
            await event.respond("Valid 24h time bhejo aur Start != End hona chahiye.", buttons=cancel_btn("sub_window"))
            return
        u["schedule_mode"] = "window"
        u["window_start"] = f"{sh:02d}:{sm:02d}"
        u["window_end"] = f"{eh:02d}:{em:02d}"
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time()) if is_within_window(u) else next_window_open_ts(u)
        rt["state"] = None
        save_db()
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Active Window set: <code>{schedule_display(u)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_delay":
        parts = raw.split()
        if len(parts) == 1 and parts[0].isdigit():
            d1 = d2 = int(parts[0])
        elif len(parts) == 2 and all(p.isdigit() for p in parts):
            d1, d2 = int(parts[0]), int(parts[1])
        else:
            await event.respond("Example: <code>0 0</code> ya <code>0 3</code> ya <code>2 5</code>", buttons=cancel_btn("sub_delay"), parse_mode="html")
            return
        if d1 < 0 or d2 < d1:
            await event.respond("Min >= 0 aur Max >= Min hona chahiye.", buttons=cancel_btn("sub_delay"))
            return
        u["min_delay"], u["max_delay"] = d1, d2
        rt["state"] = None
        save_db()
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Group delay set: <code>{delay_display(u)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_jitter":
        val_str = re.sub(r"[^0-9]", "", raw)
        if not val_str:
            await event.respond("Minutes me number bhejo (e.g. <code>10</code> ya <code>0</code>):", buttons=cancel_btn("sub_delay"), parse_mode="html")
            return
        j = int(val_str)
        if j > 180:
            await event.respond("Max 180 min tak rakho.", buttons=cancel_btn("sub_delay"))
            return
        u["jitter_minutes"] = j
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time())
        rt["state"] = None
        save_db()
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Interval jitter set: <code>±{j} min</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_watcher":
        if not raw.isdigit() or not (0 <= int(raw) <= 15):
            await event.respond("0 se 15 ke beech number bhejo (0 = OFF, 3 = Recommended):", buttons=cancel_btn("sub_watcher"))
            return
        d = int(raw)
        u["watcher_depth"] = d
        if d == 0:
            u["watched"] = {}
        rt["state"] = None
        save_db()
        if u.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Live Watcher set: <code>{watcher_display(u)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # ---- LOGIN FLOW ----
    if state == "await_api_id":
        if not raw.isdigit():
            await event.respond("API_ID sirf numbers me hota hai:", buttons=cancel_btn("menu_account"))
            return
        rt["temp"]["api_id"] = int(raw)
        rt["state"] = "await_api_hash"
        await event.respond("<b>Step 2/4 — Apna API_HASH bhejo:</b>", buttons=cancel_btn("menu_account"), parse_mode="html")
        return

    if state == "await_api_hash":
        if len(raw) < 16:
            await event.respond("API_HASH galat lag raha hai. Dubara bhejo:", buttons=cancel_btn("menu_account"))
            return
        rt["temp"]["api_hash"] = raw
        rt["state"] = "await_phone"
        await event.respond(
            "<b>Step 3/4 — Phone Number bhejo country code ke saath:</b>\nExample: <code>+919876543210</code>",
            buttons=cancel_btn("menu_account"),
            parse_mode="html",
        )
        return

    if state == "await_phone":
        phone = re.sub(r"[^\d+]", "", raw)
        try:
            tc = TelegramClient(StringSession(), rt["temp"]["api_id"], rt["temp"]["api_hash"])
            await tc.connect()
            sent = await tc.send_code_request(phone)
            rt["temp"]["client"] = tc
            rt["temp"]["phone"] = phone
            rt["temp"]["hash"] = sent.phone_code_hash
            rt["state"] = "await_otp"
            await event.respond(
                "<b>Step 4/4 — OTP bhejo (SPACE daal kar!):</b>\nExample: <code>1 2 3 4 5</code>",
                buttons=cancel_btn("menu_account"),
                parse_mode="html",
            )
        except Exception as e:
            await cleanup_temp_login(uid)
            rt["state"] = None
            await event.respond(f"❌ OTP Error: <code>{esc(e)}</code>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_otp":
        code = re.sub(r"\D", "", raw)
        tc = rt["temp"].get("client")
        try:
            await tc.sign_in(phone=rt["temp"]["phone"], code=code, phone_code_hash=rt["temp"]["hash"])
            sess, api_id, api_hash, phone = (
                tc.session.save(),
                rt["temp"]["api_id"],
                rt["temp"]["api_hash"],
                rt["temp"]["phone"],
            )
            await cleanup_temp_login(uid)
            u["api_id"], u["api_hash"], u["session_string"], u["phone"] = api_id, api_hash, sess, phone
            rt["state"] = None
            await connect_user_client(uid)
            save_db(immediate_cloud=True)
            await event.respond("✅ <b>Login Successful!</b> Session + Phone Recovery Vault me save ho gaya hai.", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        except SessionPasswordNeededError:
            rt["state"] = "await_2fa"
            await event.respond("<b>🔐 2-Step Verification Password bhejo:</b>", buttons=cancel_btn("menu_account"), parse_mode="html")
        except (PhoneCodeInvalidError, PhoneCodeExpiredError):
            await event.respond("OTP galat/expire ho gaya. Space dekar dubara bhejo:", buttons=cancel_btn("menu_account"))
        except Exception as e:
            await cleanup_temp_login(uid)
            rt["state"] = None
            await event.respond(f"❌ Login failed: <code>{esc(e)}</code>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_2fa":
        tc = rt["temp"].get("client")
        try:
            await tc.sign_in(password=raw)
            sess, api_id, api_hash, phone = (
                tc.session.save(),
                rt["temp"]["api_id"],
                rt["temp"]["api_hash"],
                rt["temp"]["phone"],
            )
            await cleanup_temp_login(uid)
            u["api_id"], u["api_hash"], u["session_string"], u["phone"] = api_id, api_hash, sess, phone
            rt["state"] = None
            await connect_user_client(uid)
            save_db(immediate_cloud=True)
            await event.respond("✅ <b>2FA Login Successful!</b> Session + Phone Recovery Vault me save ho gaya hai.", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        except PasswordHashInvalidError:
            await event.respond("2FA password galat hai. Dubara bhejo:", buttons=cancel_btn("menu_account"))
        except Exception as e:
            await cleanup_temp_login(uid)
            rt["state"] = None
            await event.respond(f"❌ 2FA Error: <code>{esc(e)}</code>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # ---- OWNER ADMIN INPUTS ----
    if uid == OWNER_ID:
        if state == "adm_await_add":
            ids = [int(x) for x in re.findall(r"\d+", raw)]
            if not ids:
                await event.respond("Valid numeric User ID bhejo:", buttons=cancel_btn("admin_panel"))
                return
            added = []
            for tid in ids:
                if tid not in db["authorized_users"]:
                    db["authorized_users"].append(tid)
                    get_user(tid)
                    added.append(str(tid))
            rt["state"] = None
            save_db(immediate_cloud=True)
            await event.respond(f"✅ Access granted: <code>{', '.join(added) if added else 'Already added'}</code>", parse_mode="html")
            await event.respond(admin_panel_text(), buttons=admin_panel_buttons(), parse_mode="html")
            return

        if state == "adm_await_rem":
            ids = [int(x) for x in re.findall(r"\d+", raw)]
            if not ids:
                await event.respond("Valid numeric User ID bhejo:", buttons=cancel_btn("admin_panel"))
                return
            removed = []
            for tid in ids:
                if tid == OWNER_ID:
                    continue
                if tid in db["authorized_users"]:
                    db["authorized_users"].remove(tid)
                    tu = get_user(tid)
                    tu["running"] = False
                    tu["watched"] = {}
                    get_rt(tid)["next_run_ts"] = 0.0
                    await disconnect_user_client(tid)
                    removed.append(str(tid))
            rt["state"] = None
            save_db(immediate_cloud=True)
            await event.respond(f"🗑 Revoked & disconnected: <code>{', '.join(removed) if removed else 'Not found'}</code>", parse_mode="html")
            await event.respond(admin_panel_text(), buttons=admin_panel_buttons(), parse_mode="html")
            return

        if state == "adm_await_notice":
            notice_html = tg_html.unparse(event.raw_text, event.entities or [])
            rt["state"] = None
            sent_n = 0
            for aid in db["authorized_users"]:
                if aid == OWNER_ID:
                    continue
                try:
                    await bot.send_message(aid, f"<b>📢 Owner Notice:</b>\n\n{notice_html}", parse_mode="html")
                    sent_n += 1
                except Exception:
                    pass
            await event.respond(f"✅ Notice <b>{sent_n}</b> users ko bhej diya gaya.", parse_mode="html")
            await event.respond(admin_panel_text(), buttons=admin_panel_buttons(), parse_mode="html")
            return


# ==================== RENDER KEEP-ALIVE WEB SERVER ====================
async def health_handler(request):
    return web.Response(text="Bot Alive")


async def start_web_server():
    app = web.Application()
    app.router.add_get("/", health_handler)
    app.router.add_get("/health", health_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    print(f"[Web] Health server running on port {PORT}")


# ==================== MAIN ENTRYPOINT ====================
async def main():
    global BOT_USERNAME
    if not BOT_API_ID or not BOT_API_HASH or not BOT_TOKEN or not OWNER_ID:
        raise ValueError("BOT_API_ID, BOT_API_HASH, BOT_TOKEN, aur OWNER_ID Env Vars set karo!")

    await start_web_server()
    load_db_local()
    await restore_db_from_telegram()
    load_db_local()

    await bot.start(bot_token=BOT_TOKEN)
    me_bot = await bot.get_me()
    BOT_USERNAME = f"@{me_bot.username}" if getattr(me_bot, "username", None) else "this bot"

    for uid in list(db["authorized_users"]):
        u = get_user(uid)
        if u.get("session_string") and u.get("api_id") and u.get("api_hash"):
            ok = await connect_user_client(uid)
            print(f"[Startup] User {uid} connected={ok}")
            if ok and u.get("live_msg_id"):
                await sync_live_hud(uid)

    save_db(immediate_cloud=True)

    asyncio.create_task(scheduler_loop())
    asyncio.create_task(live_hud_ticker_loop())
    asyncio.create_task(watchdog_loop())
    print(f"[Bot] {BOT_USERNAME} started with Custom Alert Target + Test Alert.")
    await bot.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())

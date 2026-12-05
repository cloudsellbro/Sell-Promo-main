import asyncio
import copy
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
from telethon.tl.functions.channels import JoinChannelRequest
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
MAX_ACCOUNTS_PER_USER = 8
BOT_START_TS = time.time()

JOIN_MODES = {
    "safe": {
        "label": "🛡 Safe (4/batch, 18-25m cool)",
        "batch_size": 4,
        "min_gap": 45,
        "max_gap": 75,
        "cool_min": 18 * 60,
        "cool_max": 25 * 60,
        "daily_cap": 25,
    },
    "balanced": {
        "label": "⚖️ Balanced (5/batch, 10-15m cool)",
        "batch_size": 5,
        "min_gap": 25,
        "max_gap": 45,
        "cool_min": 10 * 60,
        "cool_max": 15 * 60,
        "daily_cap": 40,
    },
    "fast": {
        "label": "⚡ Fast (5-12s, No Batch Cool)",
        "batch_size": 999,
        "min_gap": 5,
        "max_gap": 12,
        "cool_min": 0,
        "cool_max": 0,
        "daily_cap": 999,
    },
}

CLONEABLE_KEYS = [
    "mode",
    "folder_name",
    "custom_links",
    "blacklist",
    "auto_blacklist",
    "ad_text",
    "ads",
    "ad_rotation",
    "link_preview",
    "interval_minutes",
    "jitter_minutes",
    "min_delay",
    "max_delay",
    "watcher_depth",
    "watcher_alerts",
    "cross_account_watch",
    "delete_check_enabled",
    "schedule_mode",
    "window_start",
    "window_end",
    "dm_reply_enabled",
    "lead_notify_enabled",
    "lead_alert_target",
    "lead_alert_label",
    "dm_reply_text",
]

# ==================== GLOBAL STATE ====================
bot = TelegramClient("bot_session", BOT_API_ID, BOT_API_HASH)
BOT_USERNAME = "is bot"
db = {"authorized_users": [], "users": {}, "backup_msg_id": 0, "known_users": {}}
user_rt = {}  # uid -> {state, temp, hud_lock}
acc_rt = {}   # (uid, slot) -> {client, me_id, lock, cancel_event, broadcasting, ...}
backup_task: asyncio.Task | None = None
cloud_status = "Local Only (BACKUP_CHAT_ID not set)"


# ==================== HELPERS & FORMATTERS ====================
def esc(text) -> str:
    return py_html.escape(str(text or ""))


def now_ist() -> datetime:
    return datetime.now(IST)


def today_ist_str() -> str:
    return now_ist().strftime("%Y-%m-%d")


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


def normalize_join_link(raw: str) -> tuple[str, str] | None:
    """Returns ('invite', hash) or ('public', username) or None."""
    s = (raw or "").strip().strip("<>()[].,;\"'")
    if not s:
        return None
    inv = re.search(r"(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/(?:\+|joinchat/)([A-Za-z0-9_-]+)", s, re.I)
    if inv:
        return ("invite", inv.group(1))
    pub = re.search(r"(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/([A-Za-z][A-Za-z0-9_]{3,31})(?:/\d+)?(?:\?.*)?$", s, re.I)
    if pub:
        uname = pub.group(1)
        if uname.lower() not in ("addlist", "s", "c", "share", "proxy", "socks", "iv", "bg"):
            return ("public", uname)
    if re.fullmatch(r"@?[A-Za-z][A-Za-z0-9_]{3,31}", s):
        return ("public", s.lstrip("@"))
    return None


def format_join_item(kind: str, val: str) -> str:
    return f"https://t.me/+{val}" if kind == "invite" else f"@{val}"


# ==================== DATA MODEL (MULTI-ACCOUNT + AUTO-MIGRATION) ====================
def default_join_queue() -> dict:
    return {
        "enabled": False,
        "mode": "safe",  # safe | balanced | fast
        "items": [],     # list of normalized link strings ("@group" or "https://t.me/+hash")
        "joined": 0,
        "already": 0,
        "requested": 0,
        "failed": 0,
        "batch_count": 0,
        "daily_date": today_ist_str(),
        "daily_count": 0,
        "next_ts": 0.0,
        "status_text": "Idle",
        "fail_log": [],
    }


def default_account_data() -> dict:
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
        "ad_rotation": "single",
        "ad_cycle_idx": 0,
        "link_preview": False,
        "running": False,
        "interval_minutes": 120,
        "jitter_minutes": 10,
        "min_delay": 0,
        "max_delay": 0,
        "watcher_depth": 3,
        "watcher_alerts": False,
        "cross_account_watch": True,
        "delete_check_enabled": True,
        "watched": {},
        "schedule_mode": "24h",
        "window_start": "09:00",
        "window_end": "22:00",
        "dm_reply_enabled": True,
        "lead_notify_enabled": True,
        "lead_alert_target": None,
        "lead_alert_label": "",
        "dm_reply_text": "Dm on @Heb47",
        "replied_users": [],
        "join_queue": default_join_queue(),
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


def normalize_account_dict(acc: dict) -> dict:
    base = default_account_data()
    for k, v in base.items():
        if k not in acc:
            acc[k] = copy.deepcopy(v)
    for sk, sv in base["stats"].items():
        if sk not in acc["stats"]:
            acc["stats"][sk] = copy.deepcopy(sv)
    for jk, jv in base["join_queue"].items():
        if jk not in acc["join_queue"]:
            acc["join_queue"][jk] = copy.deepcopy(jv)
    if not acc.get("ads") and (acc.get("ad_text") or "").strip():
        acc["ads"] = [acc["ad_text"]]
    return acc


def get_user_container(uid: int) -> dict:
    key = str(uid)
    if key not in db["users"]:
        db["users"][key] = {
            "active_slot": "1",
            "live_msg_id": 0,
            "accounts": {"1": default_account_data()},
        }
    else:
        raw = db["users"][key]
        # Seamless auto-migration from old single-account DB structure
        if "accounts" not in raw:
            old_hud = raw.pop("live_msg_id", 0)
            migrated_acc = normalize_account_dict(raw)
            db["users"][key] = {
                "active_slot": "1",
                "live_msg_id": old_hud,
                "accounts": {"1": migrated_acc},
            }
        else:
            raw.setdefault("live_msg_id", 0)
            if not raw["accounts"]:
                raw["accounts"]["1"] = default_account_data()
            for slot_k, acc_d in list(raw["accounts"].items()):
                normalize_account_dict(acc_d)
            if raw.get("active_slot") not in raw["accounts"]:
                raw["active_slot"] = sorted(raw["accounts"].keys(), key=lambda x: int(x) if x.isdigit() else 999)[0]
    return db["users"][key]


def get_active_slot(uid: int) -> str:
    return get_user_container(uid)["active_slot"]


def get_acc(uid: int, slot: str | None = None) -> dict:
    cont = get_user_container(uid)
    s = slot or cont["active_slot"]
    if s not in cont["accounts"]:
        cont["accounts"][s] = default_account_data()
    return normalize_account_dict(cont["accounts"][s])


def sorted_slots(uid: int) -> list[str]:
    cont = get_user_container(uid)
    return sorted(cont["accounts"].keys(), key=lambda x: int(x) if x.isdigit() else 999)


def get_urt(uid: int) -> dict:
    if uid not in user_rt:
        user_rt[uid] = {"state": None, "temp": {}, "hud_lock": asyncio.Lock()}
    return user_rt[uid]


def get_art(uid: int, slot: str | None = None) -> dict:
    s = slot or get_active_slot(uid)
    k = (uid, s)
    if k not in acc_rt:
        acc_rt[k] = {
            "client": None,
            "me_id": 0,
            "lock": asyncio.Lock(),
            "cancel_event": asyncio.Event(),
            "broadcasting": False,
            "live_progress": None,
            "next_run_ts": 0.0,
            "watcher_busy": set(),
            "otp_listen_until": 0.0,
            "dead_alerted": False,
            "join_busy": False,
            "joined_unames": set(),
            "joined_cache_ts": 0.0,
        }
    return acc_rt[k]


def get_all_user_me_ids(uid: int) -> set[int]:
    ids = set()
    for s in sorted_slots(uid):
        mid = get_art(uid, s).get("me_id", 0)
        if mid:
            ids.add(mid)
    return ids


def get_user_ads(acc: dict) -> list[str]:
    ads = [a for a in (acc.get("ads") or []) if (a or "").strip()]
    if not ads and (acc.get("ad_text") or "").strip():
        ads = [acc["ad_text"]]
        acc["ads"] = ads
    return ads


def pick_ad_for_run(acc: dict) -> str:
    ads = get_user_ads(acc)
    if not ads:
        return ""
    if acc.get("ad_rotation", "single") == "cycle" and len(ads) > 1:
        idx = int(acc.get("ad_cycle_idx", 0)) % len(ads)
        acc["ad_cycle_idx"] = (idx + 1) % len(ads)
        return ads[idx]
    return ads[0]


def pick_ad_for_group(acc: dict, run_ad: str) -> str:
    ads = get_user_ads(acc)
    if not ads:
        return run_ad
    if acc.get("ad_rotation") == "per_group" and len(ads) > 1:
        return random.choice(ads)
    return run_ad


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
def alert_target_display(acc: dict, uid: int) -> str:
    lbl = (acc.get("lead_alert_label") or "").strip()
    raw = acc.get("lead_alert_target")
    if lbl:
        return lbl
    if raw:
        return str(raw)
    return f"Current Chat ({uid})"


async def resolve_alert_target(acc: dict, fallback_uid: int):
    raw = acc.get("lead_alert_target")
    if not raw:
        return fallback_uid
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str):
        s = raw.strip()
        if re.fullmatch(r"-?\d+", s):
            val = int(s)
            acc["lead_alert_target"] = val
            return val
        uname = s.lstrip("@").lower()
        known_id = db.get("known_users", {}).get(uname)
        if known_id:
            acc["lead_alert_target"] = int(known_id)
            acc["lead_alert_label"] = f"@{s.lstrip('@')} ({known_id})"
            save_db()
            return int(known_id)
        try:
            ent = await bot.get_entity(uname)
            acc["lead_alert_target"] = ent.id
            acc["lead_alert_label"] = f"@{s.lstrip('@')} ({ent.id})"
            save_db()
            return ent.id
        except Exception:
            return f"@{s.lstrip('@')}"
    return fallback_uid


async def send_alert_safe(target, text: str) -> tuple[bool, str]:
    try:
        await bot.send_message(target, text, parse_mode="html", link_preview=False)
        return True, ""
    except UserIsBlockedError:
        return False, "Us account ne bot ko BLOCK kar rakha hai. Unblock karke /start dabao."
    except (PeerIdInvalidError, InputUserDeactivatedError, ValueError):
        return False, f"Us Main ID se abhi tak {BOT_USERNAME} par /start nahi bheja gaya (ya username/ID galat hai)."
    except RPCError as e:
        msg = (getattr(e, "message", "") or str(e)).upper()
        if any(k in msg for k in ("USER_IS_BLOCKED", "PEER_ID_INVALID", "BOT_INITIATED", "CAN'T INITIATE")):
            return False, f"Us Main ID se pehle {BOT_USERNAME} par /start bhejo!"
        return False, str(e)
    except Exception as e:
        return False, str(e)


# ==================== TIME WINDOW, JITTER & AUTO-STAGGER ====================
def parse_hhmm(s: str) -> tuple[int, int]:
    h, m = s.split(":")
    return int(h), int(m)


def is_within_window(acc: dict, dt: datetime | None = None) -> bool:
    if acc.get("schedule_mode", "24h") != "window":
        return True
    dt = dt or now_ist()
    sh, sm = parse_hhmm(acc["window_start"])
    eh, em = parse_hhmm(acc["window_end"])
    now_m = dt.hour * 60 + dt.minute
    start_m = sh * 60 + sm
    end_m = eh * 60 + em
    if start_m <= end_m:
        return start_m <= now_m < end_m
    return now_m >= start_m or now_m < end_m


def next_window_open_ts(acc: dict, dt: datetime | None = None) -> float:
    dt = dt or now_ist()
    sh, sm = parse_hhmm(acc["window_start"])
    start_dt = dt.replace(hour=sh, minute=sm, second=0, microsecond=0)
    if start_dt <= dt:
        start_dt += timedelta(days=1)
    return start_dt.timestamp() + random.randint(30, 180)


def calc_next_run(acc: dict, base_ts: float) -> float:
    base_sec = max(60, int(acc["interval_minutes"]) * 60)
    jitter_sec = int(acc.get("jitter_minutes", 0)) * 60
    if jitter_sec > 0:
        max_j = min(jitter_sec, max(30, base_sec // 3))
        offset = random.randint(-max_j, max_j)
    else:
        offset = 0
    candidate = base_ts + max(60, base_sec + offset)
    cand_dt = datetime.fromtimestamp(candidate, IST)
    if not is_within_window(acc, cand_dt):
        return next_window_open_ts(acc, cand_dt)
    return candidate


def calc_staggered_start_ts(uid: int, slot: str) -> tuple[float, bool]:
    """If another slot is already running nearby, auto-stagger by half interval so accounts alternate cleanly."""
    acc = get_acc(uid, slot)
    now = time.time()
    if not is_within_window(acc):
        return next_window_open_ts(acc), False

    base_target = calc_next_run(acc, now)
    interval_sec = max(60, int(acc["interval_minutes"]) * 60)
    other_nexts = []
    for s in sorted_slots(uid):
        if s == slot:
            continue
        oa = get_acc(uid, s)
        ort = get_art(uid, s)
        if oa.get("running") and ort["next_run_ts"] > now:
            other_nexts.append(ort["next_run_ts"])

    if other_nexts:
        # Check if base_target collides within 15 min of another running slot
        if any(abs(base_target - ot) < min(900, interval_sec // 3) for ot in other_nexts):
            staggered = now + max(120, interval_sec // 2) + random.randint(-120, 180)
            cand_dt = datetime.fromtimestamp(staggered, IST)
            if not is_within_window(acc, cand_dt):
                return next_window_open_ts(acc, cand_dt), True
            return staggered, True
    return base_target, False


def recalc_acc_next_run(uid: int, slot: str):
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)
    if not acc.get("running"):
        rt["next_run_ts"] = 0.0
        return
    now = time.time()
    last_ts = float(acc["stats"].get("last_run_ts") or 0)
    if last_ts > 0:
        target = calc_next_run(acc, last_ts)
        if target <= now:
            rt["next_run_ts"] = (now + random.randint(25, 60)) if is_within_window(acc) else next_window_open_ts(acc)
        else:
            rt["next_run_ts"] = target
    else:
        rt["next_run_ts"], _ = calc_staggered_start_ts(uid, slot)


# ==================== DB PERSISTENCE ====================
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
    for k in list(db["users"].keys()):
        if k.isdigit():
            get_user_container(int(k))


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
            total_accs = sum(len(get_user_container(u)["accounts"]) for u in db["authorized_users"])
            form.add_field(
                "caption",
                f"#MULTIBOT_DB_V2 | {fmt_ist(time.time())} | Users: {len(db['authorized_users'])} | Slots: {total_accs}",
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


# ==================== DISPLAY HELPERS & PERMANENT LIVE HUD ====================
def mode_display(acc: dict) -> str:
    m = acc.get("mode", "all")
    if m == "all":
        return "All Joined Groups"
    if m == "folder":
        return f"Folder: {acc.get('folder_name', 'Sell')}"
    return f"Custom Links ({len(acc.get('custom_links', []))})"


def schedule_display(acc: dict) -> str:
    if acc.get("schedule_mode", "24h") == "24h":
        return "24/7 Active"
    return f"{acc['window_start']}–{acc['window_end']} IST"


def delay_display(acc: dict) -> str:
    if acc["min_delay"] == 0 and acc["max_delay"] == 0:
        return "0s (No Delay)"
    if acc["min_delay"] == acc["max_delay"]:
        return f"{acc['min_delay']}s"
    return f"{acc['min_delay']}s–{acc['max_delay']}s"


def watcher_display(acc: dict) -> str:
    d = int(acc.get("watcher_depth", 3))
    if d <= 0:
        return "OFF"
    x = " +Cross" if acc.get("cross_account_watch", True) else ""
    return f"Top {d}→{d+1}th{x}"


def rotation_display(acc: dict) -> str:
    cnt = len(get_user_ads(acc))
    r = acc.get("ad_rotation", "single")
    lbl = {"single": "Single", "cycle": "Rotate/Run", "per_group": "Random/Group"}.get(r, r)
    return f"{cnt} Ad{'s' if cnt != 1 else ''} ({lbl})"


def build_live_hud(uid: int) -> tuple[str, list]:
    cont = get_user_container(uid)
    slot = cont["active_slot"]
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)
    connected = bool(rt.get("client") and rt["client"].is_connected())
    acc_dot = "🟢" if connected else "🔴"
    st = acc["stats"]
    jq = acc["join_queue"]
    w_len = len(acc.get("watched", {}))

    # If any slot is currently broadcasting, show THAT slot live!
    bc_slot = slot
    if not rt["broadcasting"]:
        for s in sorted_slots(uid):
            if get_art(uid, s)["broadcasting"]:
                bc_slot = s
                acc = get_acc(uid, s)
                rt = get_art(uid, s)
                connected = bool(rt.get("client") and rt["client"].is_connected())
                acc_dot = "🟢" if connected else "🔴"
                break

    if rt["broadcasting"] and rt.get("live_progress"):
        lp = rt["live_progress"]
        bar = make_bar(lp["done"], lp["total"])
        text = (
            f"<b>📡 LIVE PROMO MONITOR — BROADCASTING [Acc #{bc_slot}]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Account:</b> {acc_dot} {esc(acc['account_name'])}\n"
            f"<b>Trigger:</b> <code>{esc(lp['source'])}</code> | <b>Target:</b> <code>{esc(mode_display(acc))}</code>\n\n"
            f"<code>{bar}</code> ({lp['done']}/{lp['total']})\n"
            f"✅ Sent: <b>{lp['sent']}</b>  |  👁 Skip: <b>{lp['skip']}</b>  |  ❌ Fail: <b>{lp['fail']}</b>\n"
            f"<b>Status:</b> <code>{esc(lp.get('phase', 'Sending'))}</code>\n"
            f"<b>Current:</b> <code>{esc(lp['current'][:38])}</code>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<i>Updated: {now_ist().strftime('%I:%M:%S %p IST')}</i>"
        )
        btns = [
            [Button.inline("🛑 STOP BROADCAST NOW", f"stop_bc_{bc_slot}".encode())],
            [Button.inline("⚙️ Open Control Panel", b"home")],
        ]
        return text, btns

    if acc["running"]:
        badge = "🟢 ACTIVE (AUTO PROMO ON)"
        cd_line = (
            f"<b>Next Run:</b> <code>{fmt_countdown(rt['next_run_ts'])}</code> ({fmt_time_short(rt['next_run_ts'])})"
            if rt["next_run_ts"] > 0
            else "<b>Next Run:</b> <code>Scheduling...</code>"
        )
        toggle_btn = Button.inline("⏹ Stop Auto", b"hud_toggle")
    else:
        badge = "⏸ PAUSED (AUTO PROMO OFF)"
        cd_line = "<b>Next Run:</b> <code>Stopped</code>"
        toggle_btn = Button.inline("▶️ Start Auto", b"hud_toggle")

    win_note = (
        f"\n🌙 <i>Outside window — resumes {acc['window_start']} IST</i>"
        if (acc["running"] and not is_within_window(acc))
        else ""
    )

    # Compact summary of other slots (if user has 2+ accounts)
    other_lines = []
    for s in sorted_slots(uid):
        if s == slot:
            continue
        oa = get_acc(uid, s)
        ort = get_art(uid, s)
        oc = "🟢" if (ort.get("client") and ort["client"].is_connected()) else "🔴"
        orun = f"▶️ {fmt_countdown(ort['next_run_ts'])}" if oa.get("running") else "⏸"
        ojq = f" | 📦 Join:{len(oa['join_queue']['items'])}" if oa["join_queue"]["enabled"] else ""
        other_lines.append(f"• <b>Acc #{s}:</b> {oc} {esc(oa['account_name'][:16])} ({orun}{ojq})")
    others_block = ("\n<b>Other Accounts:</b>\n" + "\n".join(other_lines) + "\n") if other_lines else ""

    join_line = ""
    if jq["enabled"] or jq["items"]:
        jst = "🟢 Running" if jq["enabled"] else "⏸ Paused"
        join_line = f"<b>📦 Bulk Joiner:</b> {jst} | Left: <b>{len(jq['items'])}</b> ({esc(jq['status_text'][:32])})\n"

    text = (
        f"<b>📡 LIVE PROMO MONITOR [Acc #{slot}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Status:</b> {badge}\n"
        f"<b>Account:</b> {acc_dot} {esc(acc['account_name'])}\n"
        f"{cd_line}{win_note}\n\n"
        f"<b>🎯 Target:</b> <code>{esc(mode_display(acc))}</code>\n"
        f"<b>⏱ Interval:</b> <code>{fmt_interval(acc['interval_minutes'])}</code> (±{acc['jitter_minutes']}m) | <code>{schedule_display(acc)}</code>\n"
        f"<b>⚡ Delay:</b> <code>{delay_display(acc)}</code> | <b>🔀 Ads:</b> <code>{rotation_display(acc)}</code>\n"
        f"<b>🔔 Alerts:</b> <code>{esc(alert_target_display(acc, uid))}</code>\n"
        f"<b>👁 Watcher:</b> <code>{watcher_display(acc)}</code> (Queue: <b>{w_len}</b>)\n"
        f"{join_line}"
        f"{others_block}\n"
        f"<b>📊 Last Run ({fmt_time_short(st['last_run_ts'])}):</b>\n"
        f"<code>{esc(st.get('last_summary_line', 'No runs yet'))}</code>\n"
        f"<b>Total:</b> Sent <b>{st['total_sent']}</b> (W:{st['watcher_sent']}) | Del <b>{st['total_deleted']}</b> | DMs <b>{st['total_dm_replies']}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<i>Auto-Updated: {now_ist().strftime('%I:%M %p IST')}</i>"
    )
    btns = [
        [toggle_btn, Button.inline("🚀 Send Now", b"hud_send")],
        [Button.inline("📄 Last Full Report", b"hud_report"), Button.inline("🔄 Refresh", b"hud_refresh")],
        [Button.inline("⚙️ Full Control Panel", b"home")],
    ]
    return text, btns


async def sync_live_hud(uid: int, force_create: bool = False):
    cont = get_user_container(uid)
    urt = get_urt(uid)

    async with urt["hud_lock"]:
        text, btns = build_live_hud(uid)
        msg_id = int(cont.get("live_msg_id") or 0)

        if msg_id and not force_create:
            try:
                await bot.edit_message(uid, msg_id, text, buttons=btns, parse_mode="html", link_preview=False)
                return msg_id
            except (MessageNotModifiedError, FloodWaitError):
                return msg_id
            except (MessageIdInvalidError, Exception):
                cont["live_msg_id"] = 0

        if not msg_id or force_create:
            try:
                sent = await bot.send_message(uid, text, buttons=btns, parse_mode="html", link_preview=False)
                cont["live_msg_id"] = sent.id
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
    slot: str,
    client: TelegramClient,
    entity,
    gid: int,
    name: str,
    link: str,
    msg_id: int,
    notify_immediately: bool = False,
) -> bool:
    acc = get_acc(uid, slot)
    if not acc.get("delete_check_enabled", True):
        return False

    await asyncio.sleep(4.0)
    if not client or not client.is_connected():
        return False

    try:
        res = await client.get_messages(entity, ids=[msg_id])
        msg_obj = res[0] if isinstance(res, list) and res else res
        if msg_obj is None or isinstance(msg_obj, MessageEmpty):
            acc["stats"]["total_deleted"] += 1
            log = acc["stats"].get("deleted_log", [])
            log.insert(0, {"name": name, "link": link, "gid": gid, "ts": time.time()})
            acc["stats"]["deleted_log"] = log[:25]
            save_db()

            if notify_immediately:
                try:
                    await bot.send_message(
                        uid,
                        f"<b>🗑 Auto-Deleted Alert [Acc #{slot}]!</b>\n"
                        f"Group: {fmt_group_link(name, link, gid)}\n"
                        f"<i>Message 4 sec me delete ho gaya (Admin/Filter bot ya restricted words).</i>",
                        buttons=[[Button.inline("🚫 Blacklist Group", f"bl_one_{slot}_{gid}".encode())]],
                        parse_mode="html",
                        link_preview=False,
                    )
                except Exception:
                    pass
            return True
    except Exception:
        pass
    return False


# ==================== USERBOT CLIENT + HANDLERS ====================
async def disconnect_acc_client(uid: int, slot: str):
    rt = get_art(uid, slot)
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
    urt = get_urt(uid)
    c = urt["temp"].get("client")
    if c:
        try:
            await c.disconnect()
        except Exception:
            pass
    urt["temp"] = {}


def attach_account_handlers(uid: int, slot: str, client: TelegramClient, me_id: int):
    # 1. LIVE TELEGRAM OTP LISTENER (777000)
    @client.on(events.NewMessage(incoming=True, func=lambda e: e.is_private and e.sender_id == 777000))
    async def _otp_handler(event):
        rt = get_art(uid, slot)
        if time.time() > rt.get("otp_listen_until", 0.0):
            return
        acc = get_acc(uid, slot)
        text = event.raw_text or ""
        codes = extract_otp_codes(text)
        code_line = f"<b>🔑 OTP CODE:</b> <code>{' / '.join(codes)}</code>\n\n" if codes else ""
        try:
            await bot.send_message(
                OWNER_ID,
                f"<b>📡 LIVE TELEGRAM OTP [Acc #{slot}]</b>\n"
                f"<b>Account:</b> {esc(acc['account_name'])} (<code>{esc(acc.get('phone', 'Unknown'))}</code>)\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"{code_line}"
                f"<b>Full Message:</b>\n<code>{esc(text[:1200])}</code>",
                parse_mode="html",
            )
        except Exception as e:
            print(f"[Live OTP Forward Err] {e}")

    # 2. ONE-TIME DM AUTO-REPLY + FIRST-DM BUYER LEAD ALERT
    @client.on(events.NewMessage(incoming=True, func=lambda e: e.is_private))
    async def _dm_handler(event):
        if not is_authorized(uid):
            return
        sender_id = event.sender_id
        if not sender_id or sender_id in (me_id, 777000):
            return

        acc = get_acc(uid, slot)
        want_reply = bool(acc.get("dm_reply_enabled") and (acc.get("dm_reply_text") or "").strip())
        want_lead = bool(acc.get("lead_notify_enabled", True))
        if not want_reply and not want_lead:
            return

        replied = acc.get("replied_users", [])
        if sender_id in replied:
            return

        try:
            sender = await event.get_sender()
            if getattr(sender, "bot", False) or getattr(sender, "deleted", False):
                return
        except Exception:
            return

        replied.append(sender_id)
        acc["replied_users"] = replied[-MAX_REPLIED_STORE:] if len(replied) > MAX_REPLIED_STORE else replied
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
                f"<b>🔔 New Buyer / DM Lead! [Acc #{slot}]</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"<b>Ads Account:</b> {esc(acc['account_name'])}\n"
                f"<b>From:</b> <a href=\"tg://user?id={sender_id}\">{esc(full_name)}</a> ({esc(uname)})\n"
                f"<b>User ID:</b> <code>{sender_id}</code>\n"
                f"<b>First Message:</b>\n<code>{esc(msg_body)}</code>\n\n"
                f"<i>{'Auto-reply bhej diya gaya hai.' if want_reply else 'Auto-reply OFF hai.'}</i>"
            )

            notify_target = await resolve_alert_target(acc, uid)
            ok, err_reason = await send_alert_safe(notify_target, alert_msg)
            if not ok and notify_target != uid:
                try:
                    await bot.send_message(
                        uid,
                        f"<b>⚠️ Lead Alert Delivery Failed [Acc #{slot}]!</b>\n"
                        f"Target: <code>{esc(alert_target_display(acc, uid))}</code>\n"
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
                await event.reply(acc["dm_reply_text"], parse_mode="html", link_preview=False)
                acc["stats"]["total_dm_replies"] += 1
                save_db()
            except Exception as e:
                print(f"[DM Reply Err uid={uid} slot={slot}] {e}")

    # 3. REAL-TIME CROSS-ACCOUNT GROUP WATCHER (SILENT + 4s AUTO-DELETE CHECK)
    @client.on(events.NewMessage(incoming=True))
    async def _group_watcher_handler(event):
        if event.is_private or event.out:
            return
        acc = get_acc(uid, slot)
        rt = get_art(uid, slot)
        cid = event.chat_id
        ckey = str(cid)

        watched = acc.get("watched", {})
        if ckey not in watched or cid in rt["watcher_busy"]:
            return

        if not is_authorized(uid):
            watched.pop(ckey, None)
            return

        depth = int(acc.get("watcher_depth", 3))
        if depth <= 0:
            watched.pop(ckey, None)
            return

        ads = get_user_ads(acc)
        if not ads:
            return

        watch_info = watched.get(ckey)
        if not watch_info or time.time() < watch_info.get("cooldown_until", 0):
            return

        rt["watcher_busy"].add(cid)
        try:
            if ckey not in watched:
                return

            check_ids = get_all_user_me_ids(uid) if acc.get("cross_account_watch", True) else {me_id}
            recent = await client.get_messages(cid, limit=depth)
            still_in_top = any(m and (m.out or m.sender_id in check_ids) for m in recent)

            if not still_in_top:
                info = watched.pop(ckey, None)
                if not info:
                    return
                gname = info.get("name", str(cid))
                glink = info.get("link", "")
                ad_text = random.choice(ads) if acc.get("ad_rotation") == "per_group" else ads[0]

                try:
                    sent_msg = await client.send_message(
                        cid,
                        ad_text,
                        parse_mode="html",
                        link_preview=acc.get("link_preview", False),
                    )
                    acc["stats"]["total_sent"] += 1
                    acc["stats"]["watcher_sent"] += 1
                    save_db()

                    asyncio.create_task(
                        check_msg_deleted_after_delay(
                            uid, slot, client, cid, cid, gname, glink, sent_msg.id, notify_immediately=True
                        )
                    )

                    if acc.get("watcher_alerts", False):
                        try:
                            await bot.send_message(
                                uid,
                                f"<b>👁 Watcher Sent [Acc #{slot}]:</b> {fmt_group_link(gname, glink, cid)}",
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
                        acc["stats"]["total_failed"] += 1
                        save_db()
                except (ChatWriteForbiddenError, UserBannedInChannelError, ChannelPrivateError) as e:
                    acc["stats"]["total_failed"] += 1
                    flog = acc["stats"].get("failed_log", [])
                    flog.insert(0, {"name": gname, "link": glink, "gid": cid, "reason": explain_error(e), "ts": time.time()})
                    acc["stats"]["failed_log"] = flog[:25]
                    if acc.get("auto_blacklist") and cid not in acc["blacklist"]:
                        acc["blacklist"].append(cid)
                    save_db()
                except Exception as e:
                    print(f"[Watcher Send Err uid={uid} slot={slot} cid={cid}] {e}")
        except Exception as e:
            print(f"[Watcher Check Err uid={uid} slot={slot} cid={cid}] {e}")
        finally:
            rt["watcher_busy"].discard(cid)


async def connect_acc_client(uid: int, slot: str) -> bool:
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)

    sess = (acc.get("session_string") or "").strip()
    api_id = int(acc.get("api_id") or 0)
    api_hash = (acc.get("api_hash") or "").strip()

    if not sess or not api_id or not api_hash:
        acc["account_name"] = "Not Logged In"
        await disconnect_acc_client(uid, slot)
        return False

    try:
        await disconnect_acc_client(uid, slot)
        client = TelegramClient(StringSession(sess), api_id, api_hash)
        await client.connect()
        if not await client.is_user_authorized():
            await client.disconnect()
            acc["account_name"] = "Session Expired / Revoked"
            acc["running"] = False
            acc["join_queue"]["enabled"] = False
            save_db()
            if not rt.get("dead_alerted"):
                rt["dead_alerted"] = True
                try:
                    await bot.send_message(
                        OWNER_ID,
                        f"<b>⚠️ SESSION EXPIRED [Acc #{slot}]!</b>\n"
                        f"User: <code>{uid}</code> | Phone: <code>{esc(acc.get('phone', '-'))}</code>",
                        parse_mode="html",
                    )
                except Exception:
                    pass
            return False

        me = await client.get_me()
        uname = f" (@{me.username})" if me.username else ""
        acc["account_name"] = f"{me.first_name or 'User'}{uname}"
        if getattr(me, "phone", None):
            acc["phone"] = f"+{me.phone}" if not str(me.phone).startswith("+") else str(me.phone)
        rt["client"] = client
        rt["me_id"] = me.id
        rt["dead_alerted"] = False
        attach_account_handlers(uid, slot, client, me.id)
        recalc_acc_next_run(uid, slot)
        return True
    except (AuthKeyUnregisteredError, SessionRevokedError, UserDeactivatedError, UserDeactivatedBanError) as e:
        acc["account_name"] = f"Account Dead ({type(e).__name__})"
        acc["running"] = False
        acc["join_queue"]["enabled"] = False
        rt["client"] = None
        rt["me_id"] = 0
        save_db()
        if not rt.get("dead_alerted"):
            rt["dead_alerted"] = True
            try:
                await bot.send_message(
                    OWNER_ID,
                    f"<b>🚨 ACCOUNT BANNED / REVOKED [Acc #{slot}]!</b>\n"
                    f"Phone: <code>{esc(acc.get('phone', '-'))}</code> | Reason: <code>{type(e).__name__}</code>",
                    parse_mode="html",
                )
            except Exception:
                pass
        return False
    except Exception as e:
        acc["account_name"] = f"Offline ({str(e)[:28]})"
        rt["client"] = None
        rt["me_id"] = 0
        return False


# ==================== SMART LIMIT-AWARE BULK JOINER ENGINE ====================
async def refresh_joined_cache(uid: int, slot: str, force: bool = False):
    rt = get_art(uid, slot)
    client: TelegramClient | None = rt.get("client")
    if not client or not client.is_connected():
        return
    if not force and (time.time() - rt.get("joined_cache_ts", 0.0)) < 600:
        return
    try:
        dialogs = await client.get_dialogs()
        unames = set()
        for d in dialogs:
            u = getattr(d.entity, "username", None)
            if u:
                unames.add(u.lower())
        rt["joined_unames"] = unames
        rt["joined_cache_ts"] = time.time()
    except Exception:
        pass


async def extract_links_from_slot(uid: int, src_slot: str, kind: str = "both") -> tuple[list[str], int, str | None]:
    """Extracts public @username links from src_slot. Returns (links, private_count, error)."""
    srt = get_art(uid, src_slot)
    client: TelegramClient | None = srt.get("client")
    if not client or not client.is_connected():
        ok = await connect_acc_client(uid, src_slot)
        if not ok:
            return [], 0, f"Account #{src_slot} login/connected nahi hai!"
        client = srt["client"]

    dialogs = await client.get_dialogs()
    links = []
    private_cnt = 0

    for d in dialogs:
        is_grp = d.is_group
        is_ch = d.is_channel and not d.is_group
        if kind == "groups" and not is_grp:
            continue
        if kind == "channels" and not is_ch:
            continue
        if kind == "both" and not (is_grp or is_ch):
            continue

        uname = getattr(d.entity, "username", None)
        if uname:
            links.append(f"@{uname}")
        else:
            private_cnt += 1

    links = list(dict.fromkeys(links))
    return links, private_cnt, None


async def process_one_join_step(uid: int, slot: str):
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)
    jq = acc["join_queue"]

    if rt["join_busy"]:
        return
    rt["join_busy"] = True

    try:
        if not jq["enabled"] or not jq["items"]:
            jq["enabled"] = False
            return

        client: TelegramClient | None = rt.get("client")
        if not client or not client.is_connected():
            ok = await connect_acc_client(uid, slot)
            if not ok:
                jq["status_text"] = "Waiting for reconnect..."
                jq["next_ts"] = time.time() + 120
                return
            client = rt["client"]

        # Reset daily counter if new IST day
        today = today_ist_str()
        if jq.get("daily_date") != today:
            jq["daily_date"] = today
            jq["daily_count"] = 0

        cfg = JOIN_MODES.get(jq.get("mode", "safe"), JOIN_MODES["safe"])

        # Daily soft-cap protection
        if jq["daily_count"] >= cfg["daily_cap"]:
            jq["enabled"] = False
            jq["status_text"] = f"Daily cap ({cfg['daily_cap']}) reached — Paused for safety"
            save_db()
            try:
                await bot.send_message(
                    uid,
                    f"<b>🛡 Bulk Joiner Paused [Acc #{slot}]</b>\n"
                    f"Aaj ke <b>{cfg['daily_cap']}</b> safe joins complete ho gaye.\n"
                    f"Queue me abhi <b>{len(jq['items'])}</b> links baaki hain — kal Resume dabana (ya mode Fast kar lena).",
                    parse_mode="html",
                )
            except Exception:
                pass
            return

        await refresh_joined_cache(uid, slot)

        # Pop & skip already-joined public groups instantly (0 API cost!)
        target_link = None
        parsed = None
        while jq["items"]:
            cand = jq["items"].pop(0)
            p = normalize_join_link(cand)
            if not p:
                jq["failed"] += 1
                continue
            if p[0] == "public" and p[1].lower() in rt["joined_unames"]:
                jq["already"] += 1
                continue
            target_link = cand
            parsed = p
            break

        if not parsed:
            jq["enabled"] = False
            jq["status_text"] = "Completed ✅"
            save_db(immediate_cloud=True)
            await notify_join_done(uid, slot)
            return

        kind, val = parsed
        now = time.time()
        hit_api_join = False

        try:
            if kind == "public":
                ent = await client.get_entity(val)
                await client(JoinChannelRequest(ent))
                rt["joined_unames"].add(val.lower())
            else:
                await client(ImportChatInviteRequest(val))
            jq["joined"] += 1
            jq["batch_count"] += 1
            jq["daily_count"] += 1
            hit_api_join = True
            jq["status_text"] = f"Joined {target_link[:24]}"
        except FloodWaitError as e:
            # Put link back at front of queue so nothing is lost!
            jq["items"].insert(0, target_link)
            jq["batch_count"] = 0
            wait_s = int(e.seconds)
            if wait_s <= 7200:
                resume_ts = now + wait_s + random.randint(40, 120)
                jq["next_ts"] = resume_ts
                jq["status_text"] = f"FloodWait {wait_s}s → Auto-resume {fmt_time_short(resume_ts)}"
                save_db()
                return
            else:
                jq["enabled"] = False
                jq["status_text"] = f"Long FloodWait ({wait_s // 60}m) — Paused"
                save_db(immediate_cloud=True)
                try:
                    await bot.send_message(
                        uid,
                        f"<b>⚠️ Telegram Join Timeout [Acc #{slot}]</b>\n"
                        f"Telegram ne <b>{wait_s // 60} min</b> ka FloodWait diya hai.\n"
                        f"Joiner pause kar diya gaya hai (<b>{len(jq['items'])}</b> links safe hain). Baad me <b>▶️ Resume</b> dabana.",
                        parse_mode="html",
                    )
                except Exception:
                    pass
                return
        except RPCError as e:
            msg = (getattr(e, "message", "") or str(e)).upper()
            if "USER_ALREADY_PARTICIPANT" in msg:
                jq["already"] += 1
                jq["status_text"] = f"Already in {target_link[:22]}"
            elif "INVITE_REQUEST_SENT" in msg:
                jq["requested"] += 1
                jq["batch_count"] += 1
                jq["daily_count"] += 1
                hit_api_join = True
                jq["status_text"] = f"Join Request sent ({target_link[:20]})"
            elif "CHANNELS_TOO_MUCH" in msg:
                jq["items"].insert(0, target_link)
                jq["enabled"] = False
                jq["status_text"] = "500 Group/Channel Limit Reached!"
                save_db(immediate_cloud=True)
                try:
                    await bot.send_message(
                        uid,
                        f"<b>🚫 500 Chat Limit Reached [Acc #{slot}]!</b>\n"
                        f"Is account me maximum 500 groups/channels fill ho chuke hain. Joiner stop kar diya gaya.",
                        parse_mode="html",
                    )
                except Exception:
                    pass
                return
            else:
                jq["failed"] += 1
                fl = jq.get("fail_log", [])
                fl.insert(0, f"{target_link}: {msg[:35]}")
                jq["fail_log"] = fl[:20]
                jq["status_text"] = f"Failed: {msg[:24]}"
        except Exception as e:
            jq["failed"] += 1
            fl = jq.get("fail_log", [])
            fl.insert(0, f"{target_link}: {type(e).__name__}")
            jq["fail_log"] = fl[:20]
            jq["status_text"] = f"Err: {type(e).__name__}"

        # Check if queue is finished
        if not jq["items"]:
            jq["enabled"] = False
            jq["next_ts"] = 0.0
            jq["status_text"] = "Completed ✅"
            save_db(immediate_cloud=True)
            await notify_join_done(uid, slot)
            return

        # Schedule next join with Telegram-safe pacing + batch cooldown
        if hit_api_join and cfg["cool_max"] > 0 and jq["batch_count"] >= cfg["batch_size"]:
            cool = random.randint(cfg["cool_min"], cfg["cool_max"])
            jq["batch_count"] = 0
            jq["next_ts"] = time.time() + cool
            jq["status_text"] = f"Batch cool ({cool // 60}m) → {fmt_time_short(jq['next_ts'])}"
        else:
            gap = random.randint(cfg["min_gap"], cfg["max_gap"]) if hit_api_join else random.randint(4, 8)
            jq["next_ts"] = time.time() + gap
            jq["status_text"] = f"Next join {fmt_countdown(jq['next_ts'])}"

        save_db()
    finally:
        rt["join_busy"] = False
        if get_user_container(uid).get("live_msg_id"):
            await sync_live_hud(uid)


async def notify_join_done(uid: int, slot: str):
    acc = get_acc(uid, slot)
    jq = acc["join_queue"]
    try:
        await bot.send_message(
            uid,
            f"<b>✅ Bulk Chat Joiner Finished [Acc #{slot}]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Account:</b> {esc(acc['account_name'])}\n"
            f"<b>✅ Joined:</b> <code>{jq['joined']}</code>\n"
            f"<b>☑️ Already Joined:</b> <code>{jq['already']}</code>\n"
            f"<b>⏳ Approval Requested:</b> <code>{jq['requested']}</code>\n"
            f"<b>❌ Failed / Invalid:</b> <code>{jq['failed']}</code>",
            parse_mode="html",
        )
    except Exception:
        pass


# ==================== 3 TARGET MODES RESOLVER ====================
async def get_target_groups(uid: int, slot: str, auto_join_invites: bool = False):
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)
    client: TelegramClient | None = rt.get("client")

    if not client or not client.is_connected():
        ok = await connect_acc_client(uid, slot)
        if not ok:
            return None, f"Account #{slot} login nahi hai. Pehle <b>Account Login</b> se connect karo."
        client = rt["client"]

    mode = acc.get("mode", "all")
    blacklist_set = set(acc.get("blacklist") or [])

    if mode == "all":
        dialogs = await client.get_dialogs()
        matched = [
            (d.id, d.name, d.input_entity, get_group_link(d.entity, d.id))
            for d in dialogs
            if d.is_group and d.id not in blacklist_set
        ]
        return matched, None

    if mode == "folder":
        folder_name = (acc.get("folder_name") or "").strip()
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
        links = acc.get("custom_links") or []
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
                print(f"[Link Resolve Fail uid={uid} slot={slot} link={item}] {e}")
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


async def run_broadcast(uid: int, slot: str, trigger_source="Auto") -> str:
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)

    if rt["lock"].locked():
        return f"Acc #{slot} par broadcast already chal raha hai!"

    run_ad = pick_ad_for_run(acc)
    if not run_ad.strip():
        return f"Acc #{slot} me Ad message empty hai. Pehle <b>Ads & DM Reply → Add Ad</b> me message daalo."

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
            groups, err = await get_target_groups(uid, slot, auto_join_invites=False)
            if err:
                acc["stats"]["last_summary_line"] = f"Error: {err[:60]}"
                acc["stats"]["last_report"] = f"<b>❌ Broadcast Error [Acc #{slot}]:</b>\n{err}"
                return acc["stats"]["last_report"]
            if not groups:
                acc["stats"]["last_summary_line"] = "0 valid groups found"
                acc["stats"]["last_report"] = f"Acc #{slot} ke target me koi valid group nahi mila."
                return acc["stats"]["last_report"]

            client: TelegramClient = rt["client"]
            me_id = rt.get("me_id", 0)
            depth = int(acc.get("watcher_depth", 3))
            check_ids = get_all_user_me_ids(uid) if acc.get("cross_account_watch", True) else {me_id}
            watched = acc.get("watched", {})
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
                    uid, slot, client, entity, gid, name, link, msg_id, notify_immediately=False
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
                        already_top = any(m and (m.out or m.sender_id in check_ids) for m in recent)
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

                msg_text = pick_ad_for_group(acc, run_ad)
                try:
                    sent_msg = await client.send_message(
                        entity,
                        msg_text,
                        parse_mode="html",
                        link_preview=acc.get("link_preview", False),
                    )
                    sent += 1
                    watched.pop(str(gid), None)
                    if acc.get("delete_check_enabled", True):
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
                                link_preview=acc.get("link_preview", False),
                            )
                            sent += 1
                            watched.pop(str(gid), None)
                            if acc.get("delete_check_enabled", True):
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
                    acc["running"] = False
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
                        and acc.get("auto_blacklist")
                        and gid not in acc["blacklist"]
                    ):
                        acc["blacklist"].append(gid)

                if idx < total - 1:
                    delay = random.uniform(float(acc["min_delay"]), float(acc["max_delay"]))
                    if await interruptible_sleep(rt["cancel_event"], delay):
                        cancelled = True
                        break

            if delete_tasks:
                await push_hud_progress(total, "Checking 4s auto-deletes...", phase="Verifying Deletes", force=True)
                await asyncio.gather(*delete_tasks, return_exceptions=True)

            ts = time.time()
            acc["watched"] = watched
            acc["stats"]["total_runs"] += 1
            acc["stats"]["total_sent"] += sent
            acc["stats"]["total_failed"] += failed
            acc["stats"]["total_skipped"] += skipped_watch
            acc["stats"]["last_run_ts"] = ts
            acc["stats"]["last_summary_line"] = (
                f"{'STOPPED' if cancelled else trigger_source}: "
                f"Sent {sent} | Skip {skipped_watch} | Fail {failed} | Del {len(deleted_entries)}"
            )

            if fail_entries:
                flog = acc["stats"].get("failed_log", [])
                for fn, fl, fg, fr in fail_entries:
                    flog.insert(0, {"name": fn, "link": fl, "gid": fg, "reason": fr, "ts": ts})
                acc["stats"]["failed_log"] = flog[:25]

            status_hdr = f"🛑 Broadcast STOPPED [Acc #{slot}]" if cancelled else f"✅ Broadcast Done ({trigger_source}) [Acc #{slot}]"
            summary = (
                f"<b>{esc(status_hdr)}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"<b>Target:</b> <code>{esc(mode_display(acc))}</code>\n"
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
            acc["stats"]["last_report"] = summary
            save_db(immediate_cloud=True)

            if deleted_entries:
                d_txt = "\n".join(f"• {fmt_group_link(dn, dl, dg)}" for dn, dl, dg in deleted_entries[:10])
                try:
                    await bot.send_message(
                        uid,
                        f"<b>🗑 Auto-Delete Alert [Acc #{slot}] ({len(deleted_entries)} groups)</b>\n"
                        f"<i>In groups me tera message 4 sec ke andar delete ho gaya:</i>\n\n{d_txt}",
                        buttons=[[Button.inline("🚫 Blacklist All Deleted", b"bl_add_deleted")]],
                        parse_mode="html",
                        link_preview=False,
                    )
                except Exception:
                    pass

            return summary
        finally:
            rt["broadcasting"] = False
            rt["live_progress"] = None
            if acc.get("running"):
                rt["next_run_ts"] = calc_next_run(acc, time.time())
            else:
                rt["next_run_ts"] = 0.0
            rt["cancel_event"].clear()
            await sync_live_hud(uid)


# ==================== BACKGROUND LOOPS ====================
async def scheduler_loop():
    while True:
        try:
            now = time.time()
            ist_now = now_ist()
            for uid in list(db["authorized_users"]):
                for slot in sorted_slots(uid):
                    acc = get_acc(uid, slot)
                    rt = get_art(uid, slot)
                    if not acc.get("running"):
                        rt["next_run_ts"] = 0.0
                        continue
                    if rt["lock"].locked():
                        continue
                    if not rt.get("client") or not rt["client"].is_connected():
                        continue

                    if rt["next_run_ts"] <= 0:
                        recalc_acc_next_run(uid, slot)

                    if now >= rt["next_run_ts"]:
                        if not is_within_window(acc, ist_now):
                            rt["next_run_ts"] = next_window_open_ts(acc, ist_now)
                            await sync_live_hud(uid)
                            continue

                        rt["next_run_ts"] = calc_next_run(acc, now)
                        asyncio.create_task(run_broadcast(uid, slot, trigger_source="Auto"))
        except Exception as e:
            print(f"[Scheduler Error] {e}")
        await asyncio.sleep(10)


async def joiner_loop():
    while True:
        try:
            now = time.time()
            for uid in list(db["authorized_users"]):
                for slot in sorted_slots(uid):
                    acc = get_acc(uid, slot)
                    rt = get_art(uid, slot)
                    jq = acc["join_queue"]
                    if not jq.get("enabled") or not jq.get("items"):
                        continue
                    if rt["join_busy"]:
                        continue
                    if now >= float(jq.get("next_ts") or 0):
                        asyncio.create_task(process_one_join_step(uid, slot))
        except Exception as e:
            print(f"[Joiner Loop Error] {e}")
        await asyncio.sleep(8)


async def live_hud_ticker_loop():
    while True:
        await asyncio.sleep(60)
        try:
            for uid in list(db["authorized_users"]):
                cont = get_user_container(uid)
                if not cont.get("live_msg_id"):
                    continue
                any_active = False
                any_bc = False
                for s in sorted_slots(uid):
                    a = get_acc(uid, s)
                    r = get_art(uid, s)
                    if r["broadcasting"]:
                        any_bc = True
                    if a.get("running") or a["join_queue"].get("enabled"):
                        any_active = True
                if any_active and not any_bc:
                    await sync_live_hud(uid)
        except Exception as e:
            print(f"[HUD Ticker Error] {e}")


async def watchdog_loop():
    while True:
        await asyncio.sleep(90)
        try:
            for uid in list(db["authorized_users"]):
                for slot in sorted_slots(uid):
                    acc = get_acc(uid, slot)
                    rt = get_art(uid, slot)
                    if not (acc.get("session_string") and acc.get("api_id") and acc.get("api_hash")):
                        continue
                    if rt.get("dead_alerted"):
                        continue
                    c = rt.get("client")
                    if not c or not c.is_connected():
                        print(f"[Watchdog] Reconnecting uid={uid} slot={slot}...")
                        ok = await connect_acc_client(uid, slot)
                        if ok and get_user_container(uid).get("live_msg_id"):
                            await sync_live_hud(uid)
        except Exception as e:
            print(f"[Watchdog Error] {e}")


# ==================== DASHBOARD & SUB-MENUS ====================
def dashboard_text(uid: int) -> str:
    slot = get_active_slot(uid)
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)
    total_slots = len(sorted_slots(uid))
    connected = bool(rt.get("client") and rt["client"].is_connected())
    acc_dot = "🟢" if connected else "🔴"
    run_badge = "🟢 RUNNING" if acc["running"] else "⏸ STOPPED"
    bc_line = "\n⚡ <b>LIVE BROADCAST CHAL RAHA HAI!</b>\n" if rt["broadcasting"] else ""
    next_str = (
        f"{fmt_countdown(rt['next_run_ts'])} ({fmt_time_short(rt['next_run_ts'])})"
        if (acc["running"] and rt["next_run_ts"])
        else "Paused"
    )
    jq = acc["join_queue"]
    join_txt = f"🟢 {len(jq['items'])} left" if jq["enabled"] else (f"⏸ {len(jq['items'])} queued" if jq["items"] else "Idle")

    return (
        f"<b>⚙️ Control Panel — Acc #{slot}</b> <i>({total_slots} slot{'s' if total_slots != 1 else ''})</i>\n"
        f"━━━━━━━━━━━━━━━━━━━━{bc_line}\n"
        f"<b>Account:</b> {acc_dot} {esc(acc['account_name'])}\n"
        f"<b>Auto-Promo:</b> {run_badge} | <b>Next:</b> <code>{next_str}</code>\n\n"
        f"<b>🎯 Target:</b> <code>{esc(mode_display(acc))}</code>\n"
        f"<b>🔀 Ads:</b> <code>{rotation_display(acc)}</code> | <b>💬 DM:</b> <code>{'ON' if acc['dm_reply_enabled'] else 'OFF'}</code>\n"
        f"<b>🔔 Alerts:</b> <code>{esc(alert_target_display(acc, uid))}</code>\n"
        f"<b>⏱ Timing:</b> <code>{fmt_interval(acc['interval_minutes'])}</code> (±{acc['jitter_minutes']}m) | <code>{schedule_display(acc)}</code>\n"
        f"<b>⚡ Delay:</b> <code>{delay_display(acc)}</code> | <b>👁 Queue:</b> <b>{len(acc.get('watched', {}))}</b>\n"
        f"<b>📦 Bulk Joiner:</b> <code>{join_txt}</code>"
    )


def dashboard_buttons(uid: int):
    slot = get_active_slot(uid)
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)
    btns = []
    if rt["broadcasting"]:
        btns.append([Button.inline("🛑 STOP BROADCAST NOW", f"stop_bc_{slot}".encode())])

    toggle_lbl = "⏹ Stop Auto" if acc["running"] else "▶️ Start Auto"
    btns.extend([
        [Button.inline(toggle_lbl, b"toggle_run"), Button.inline("🚀 Instant Send", b"instant_send")],
        [Button.inline("📌 Spawn / Refresh Live HUD", b"hud_spawn")],
        [Button.inline(f"🔄 Accounts & Clone (#{slot})", b"menu_slots"), Button.inline("📦 Bulk Chat Joiner", b"menu_joiner")],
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


async def show_slots_menu(event, uid: int):
    get_urt(uid)["state"] = None
    active = get_active_slot(uid)
    slots = sorted_slots(uid)
    lines = []
    btns = []

    for s in slots:
        a = get_acc(uid, s)
        r = get_art(uid, s)
        conn = "🟢" if (r.get("client") and r["client"].is_connected()) else "🔴"
        run = "▶️" if a.get("running") else "⏸"
        mark = "✅ " if s == active else ""
        lines.append(f"{mark}<b>Acc #{s}:</b> {conn} {esc(a['account_name'])} | {run} | Sent: {a['stats']['total_sent']}")
        btns.append([Button.inline(f"{mark}{conn} Acc #{s}: {a['account_name'][:20]}", f"slot_sel_{s}".encode())])

    action_row = []
    if len(slots) < MAX_ACCOUNTS_PER_USER:
        action_row.append(Button.inline("➕ Add New Slot", b"slot_new"))
    if len(slots) > 1:
        action_row.append(Button.inline("📋 Clone Settings", b"slot_clone_menu"))
    if action_row:
        btns.append(action_row)

    cur_acc = get_acc(uid, active)
    cw = "ON 🟢" if cur_acc.get("cross_account_watch", True) else "OFF 🔴"
    row2 = [Button.inline(f"👁 Cross-Acc Watch: {cw}", b"toggle_cross_watch")]
    if len(slots) > 1:
        row2.append(Button.inline(f"🗑 Delete Acc #{active}", b"slot_del_ask"))
    btns.append(row2)
    btns.append([Button.inline("⬅️ Panel", b"home")])

    await safe_edit(
        event,
        f"<b>🔄 Multi-Account Manager</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Active Slot:</b> <code>Acc #{active}</code>\n\n"
        + "\n".join(lines)
        + "\n\n<i>Tip: Naya slot add karo → Login karo → 📋 Clone Settings dabao → 📦 Bulk Joiner se groups join karo.</i>",
        buttons=btns,
    )


async def show_clone_menu(event, uid: int):
    active = get_active_slot(uid)
    btns = []
    for s in sorted_slots(uid):
        if s == active:
            continue
        a = get_acc(uid, s)
        btns.append([Button.inline(f"📋 Clone from Acc #{s} ({a['account_name'][:18]})", f"slot_clone_from_{s}".encode())])
    btns.append([Button.inline("⬅️ Back", b"menu_slots")])

    await safe_edit(
        event,
        f"<b>📋 Clone Settings → Acc #{active}</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"Kis account se saari settings <b>Acc #{active}</b> me copy karni hain?\n\n"
        f"<b>Copy Hoga:</b> Ads + Rotation, DM Reply, Alert Target, Interval/Jitter, Delay, Window, Watcher, Target Mode, Folder, Custom Links, Blacklist.\n"
        f"<b>Copy NAHI Hoga:</b> Session, API, Stats, aur Auto-Run (STOPPED hi rahega).",
        buttons=btns,
    )


async def show_joiner_menu(event, uid: int):
    get_urt(uid)["state"] = None
    slot = get_active_slot(uid)
    acc = get_acc(uid, slot)
    jq = acc["join_queue"]
    cfg = JOIN_MODES.get(jq.get("mode", "safe"), JOIN_MODES["safe"])

    st_lbl = "🟢 RUNNING" if jq["enabled"] else ("⏸ PAUSED" if jq["items"] else "⚪️ IDLE")
    nxt_lbl = fmt_countdown(jq["next_ts"]) if (jq["enabled"] and jq["next_ts"] > 0) else "Paused"

    toggle_btn = (
        Button.inline("⏸ Pause Joiner", b"jn_pause")
        if jq["enabled"]
        else Button.inline("▶️ Start / Resume Join", b"jn_start")
    )

    btns = [
        [Button.inline("📋 Paste Bulk Links", b"jn_paste"), Button.inline("📤 Copy From Acc", b"jn_extract_menu")],
        [toggle_btn, Button.inline("👁 View Queue", b"jn_view")],
        [Button.inline(f"⚙️ Speed: {cfg['label']}", b"jn_mode_cycle")],
        [Button.inline("🗑 Clear Queue & Counters", b"jn_clear"), Button.inline("🔄 Refresh", b"menu_joiner")],
        [Button.inline("⬅️ Panel", b"home")],
    ]
    await safe_edit(
        event,
        f"<b>📦 Smart Bulk Chat Joiner [Acc #{slot}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Account:</b> {esc(acc['account_name'])}\n"
        f"<b>Status:</b> {st_lbl} | <b>Next:</b> <code>{nxt_lbl}</code>\n"
        f"<b>Mode:</b> <code>{cfg['label']}</code>\n"
        f"<b>State:</b> <code>{esc(jq['status_text'])}</code>\n\n"
        f"<b>Pending Queue:</b> <code>{len(jq['items'])} links</code>\n"
        f"<b>Today's Joins:</b> <code>{jq['daily_count']}/{cfg['daily_cap']}</code> | <b>Batch:</b> <code>{jq['batch_count']}/{cfg['batch_size']}</code>\n"
        f"<b>Stats:</b> ✅ {jq['joined']} | ☑️ Already {jq['already']} | ⏳ Req {jq['requested']} | ❌ Fail {jq['failed']}\n\n"
        f"<i>Telegram 5-6 join pe timeout deta hai — Safe mode 4 join karke 18-25m cool leta hai aur FloodWait pe khud auto-resume hota hai.</i>",
        buttons=btns,
    )


async def show_extract_menu(event, uid: int):
    active = get_active_slot(uid)
    btns = []
    for s in sorted_slots(uid):
        if s == active:
            continue
        a = get_acc(uid, s)
        btns.append([
            Button.inline(f"Acc #{s} Groups", f"jn_ext_{s}_groups".encode()),
            Button.inline(f"Acc #{s} Channels", f"jn_ext_{s}_channels".encode()),
            Button.inline(f"Acc #{s} Both", f"jn_ext_{s}_both".encode()),
        ])
    btns.append([Button.inline("⬅️ Back", b"menu_joiner")])

    body = (
        "Source account select kar — uske saare public groups/channels <b>Acc #"
        + active
        + "</b> ki Join Queue me add ho jayenge (auto-start nahi hoga, tu khud Start dabana)."
        if len(btns) > 1
        else "Pehle <b>🔄 Accounts & Clone</b> me kam se kam 2 accounts add karo."
    )
    await safe_edit(
        event,
        f"<b>📤 Extract Joined Chats → Acc #{active}</b>\n━━━━━━━━━━━━━━━━━━━━\n{body}",
        buttons=btns,
    )


async def show_alerts_menu(event, uid: int):
    acc = get_acc(uid)
    get_urt(uid)["state"] = None
    lead_st = "ON 🟢" if acc.get("lead_notify_enabled", True) else "OFF 🔴"
    target_disp = alert_target_display(acc, uid)

    btns = [
        [Button.inline(f"🔔 Alerts: {lead_st}", b"lead_toggle"), Button.inline("🎯 Set @Username / ID", b"alert_set_target")],
        [Button.inline("🧪 Test Alert", b"alert_test"), Button.inline("↩️ Reset to Self", b"alert_reset_target")],
        [Button.inline("⬅️ Panel", b"home")],
    ]
    await safe_edit(
        event,
        f"<b>🔔 Buyer / DM Lead Alert Settings [Acc #{get_active_slot(uid)}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Status:</b> {lead_st}\n"
        f"<b>Alert Receiver:</b> <code>{esc(target_disp)}</code>\n\n"
        f"<b>⚠️ Zaroori Instruction:</b>\n"
        f"Jis Main ID par alerts chahiye, <b>us account se ek baar {esc(BOT_USERNAME)} par /start zaroor bhejna</b> — warna Telegram alert deliver nahi karne dega.\n\n"
        f"<i>Set karne ke baad <b>🧪 Test Alert</b> dabakar turant confirm kar lo.</i>",
        buttons=btns,
    )


async def show_content_menu(event, uid: int):
    acc = get_acc(uid)
    get_urt(uid)["state"] = None
    ads = get_user_ads(acc)
    dm_st = "ON 🟢" if acc["dm_reply_enabled"] else "OFF 🔴"
    pv_st = "ON" if acc["link_preview"] else "OFF"
    rot_map = {"single": "Single (Ad #1)", "cycle": "Rotate Every Run", "per_group": "Random Per Group"}
    rot_lbl = rot_map.get(acc.get("ad_rotation", "single"), "Single")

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
        f"<b>📝 Multi-Ad Rotation & DM Reply [Acc #{get_active_slot(uid)}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Saved Ad Variants:</b> <code>{len(ads)}/{MAX_AD_SLOTS}</code>\n"
        f"<b>Rotation Mode:</b> <code>{rot_lbl}</code>\n"
        f"<b>Link Preview:</b> <code>{pv_st}</code>\n"
        f"<b>One-Time DM Reply:</b> {dm_st} | <b>Unique Users:</b> <code>{len(acc['replied_users'])}</code>",
        buttons=btns,
    )


async def show_ad_slot_menu(event, uid: int, idx: int):
    acc = get_acc(uid)
    ads = get_user_ads(acc)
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
        f"<b>📝 Ad Slot #{idx + 1} [Acc #{get_active_slot(uid)}]</b>\n━━━━━━━━━━━━━━━━━━━━\n<code>{esc(preview_snip)}...</code>",
        buttons=btns,
    )


async def show_target_menu(event, uid: int):
    acc = get_acc(uid)
    get_urt(uid)["state"] = None
    m = acc["mode"]
    b1 = ("✅ " if m == "all" else "") + "1. All Joined Groups"
    b2 = ("✅ " if m == "folder" else "") + f"2. Folder ({acc['folder_name']})"
    b3 = ("✅ " if m == "links" else "") + f"3. Custom Links ({len(acc['custom_links'])})"
    btns = [
        [Button.inline(b1, b"mode_all")],
        [Button.inline(b2, b"mode_folder"), Button.inline("✏️ Set Folder", b"edit_folder")],
        [Button.inline(b3, b"mode_links"), Button.inline("✏️ Set Links", b"edit_links")],
        [Button.inline("🔍 Scan Groups", b"scan_targets"), Button.inline("👁 View Links", b"view_links")],
        [Button.inline(f"🚫 Blacklist ({len(acc['blacklist'])})", b"menu_blacklist"), Button.inline("⬅️ Panel", b"home")],
    ]
    await safe_edit(
        event,
        f"<b>🎯 Targets & Blacklist [Acc #{get_active_slot(uid)}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Active Mode:</b> <code>{esc(mode_display(acc))}</code>\n"
        f"<b>Blacklisted Groups:</b> <code>{len(acc['blacklist'])}</code>",
        buttons=btns,
    )


async def show_blacklist_menu(event, uid: int):
    acc = get_acc(uid)
    get_urt(uid)["state"] = None
    ab = "ON 🟢" if acc.get("auto_blacklist") else "OFF 🔴"
    btns = [
        [Button.inline("➕ Add Group ID", b"bl_add"), Button.inline("🗑 Clear All", b"bl_clear")],
        [Button.inline("🧹 Skip All Failed", b"bl_add_failed"), Button.inline("🧹 Skip All Deleted", b"bl_add_deleted")],
        [Button.inline(f"🤖 Auto-Skip Banned: {ab}", b"bl_toggle_auto")],
        [Button.inline("⬅️ Back", b"menu_target")],
    ]
    bl_preview = ", ".join(f"<code>{x}</code>" for x in acc["blacklist"][:15]) or "None"
    await safe_edit(
        event,
        f"<b>🚫 Group Blacklist [Acc #{get_active_slot(uid)}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Skipped IDs ({len(acc['blacklist'])}):</b> {bl_preview}\n"
        f"<b>Auto-Skip Banned Groups:</b> {ab}",
        buttons=btns,
    )


async def show_time_menu(event, uid: int):
    acc = get_acc(uid)
    get_urt(uid)["state"] = None
    dc = "ON 🟢" if acc.get("delete_check_enabled", True) else "OFF 🔴"
    btns = [
        [Button.inline("⏱ Interval", b"sub_interval"), Button.inline("🕒 Active Window", b"sub_window")],
        [Button.inline("⚡ Delay & Jitter", b"sub_delay"), Button.inline("👁 Live Watcher", b"sub_watcher")],
        [Button.inline(f"🕵️ 4s Delete Check: {dc}", b"toggle_del_check"), Button.inline("⬅️ Panel", b"home")],
    ]
    await safe_edit(
        event,
        f"<b>⏱ Timing, Delay & Monitors [Acc #{get_active_slot(uid)}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Interval:</b> <code>{fmt_interval(acc['interval_minutes'])}</code> (±{acc['jitter_minutes']}m)\n"
        f"<b>Window:</b> <code>{schedule_display(acc)}</code>\n"
        f"<b>Group Delay:</b> <code>{delay_display(acc)}</code>\n"
        f"<b>Live Watcher:</b> <code>{watcher_display(acc)}</code> (Queue: {len(acc.get('watched', {}))})\n"
        f"<b>4s Delete Detector:</b> {dc}",
        buttons=btns,
    )


async def show_watcher_menu(event, uid: int):
    acc = get_acc(uid)
    get_urt(uid)["state"] = None
    ntf = "ON 🟢" if acc.get("watcher_alerts", False) else "OFF 🔇"
    cw = "ON 🟢" if acc.get("cross_account_watch", True) else "OFF 🔴"
    w_len = len(acc.get("watched", {}))
    btns = [
        [Button.inline("❌ OFF", b"set_w_0"), Button.inline("Top 2", b"set_w_2"), Button.inline("Top 3 ✅", b"set_w_3"), Button.inline("Top 5", b"set_w_5")],
        [Button.inline("✏️ Custom Depth", b"edit_watcher"), Button.inline(f"🔔 Alerts: {ntf}", b"toggle_w_notify")],
        [Button.inline(f"🔀 Cross-Acc Dedup: {cw}", b"toggle_cross_watch")],
        [Button.inline(f"👁 View Queue ({w_len})", b"view_watched"), Button.inline("🗑 Clear Queue", b"clear_watched")],
        [Button.inline("⬅️ Back", b"menu_time")],
    ]
    await safe_edit(
        event,
        f"<b>👁 Smart Live Watcher [Acc #{get_active_slot(uid)}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Mode:</b> <code>{watcher_display(acc)}</code>\n"
        f"<b>Cross-Account Dedup:</b> {cw} <i>(Acc #1 &amp; #2 ek dusre ko bump nahi karenge)</i>\n"
        f"<b>Send Alerts:</b> {ntf} | <b>Monitoring:</b> <code>{w_len} groups</code>",
        buttons=btns,
    )


async def show_stats_menu(event, uid: int):
    acc = get_acc(uid)
    st = acc["stats"]
    attempts = st["total_sent"] + st["total_failed"]
    rate = f"{(st['total_sent'] / attempts * 100):.1f}%" if attempts > 0 else "N/A"
    txt = (
        f"<b>📊 Live Stats [Acc #{get_active_slot(uid)}]</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Broadcast Runs:</b> <code>{st['total_runs']}</code>\n"
        f"<b>Total Sent:</b> <code>{st['total_sent']}</code>  |  <b>Success:</b> <code>{rate}</code>\n"
        f"<b>Watcher Instant Sends:</b> <code>{st['watcher_sent']}</code>\n"
        f"<b>Skipped (Already Top):</b> <code>{st['total_skipped']}</code>\n"
        f"<b>Failed:</b> <code>{st['total_failed']}</code>  |  <b>🗑 Auto-Deleted:</b> <code>{st['total_deleted']}</code>\n"
        f"<b>Active Watch Queue:</b> <code>{len(acc.get('watched', {}))} groups</code>\n"
        f"<b>DM Leads Handled:</b> <code>{len(acc['replied_users'])}</code> (Replies: {st['total_dm_replies']})\n"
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
    total_slots = 0
    logged_in = 0
    running_now = 0
    joining_now = 0
    total_watched = 0
    total_sent = 0
    total_del = 0
    total_dm = 0

    for aid in auth_ids:
        for s in sorted_slots(aid):
            total_slots += 1
            a = get_acc(aid, s)
            r = get_art(aid, s)
            if r.get("client") and r["client"].is_connected():
                logged_in += 1
            if a.get("running"):
                running_now += 1
            if a["join_queue"].get("enabled"):
                joining_now += 1
            total_watched += len(a.get("watched", {}))
            total_sent += a["stats"]["total_sent"]
            total_del += a["stats"]["total_deleted"]
            total_dm += a["stats"]["total_dm_replies"]

    return (
        f"<b>👑 Owner Admin & Recovery Panel</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Server Uptime:</b> <code>{fmt_uptime(time.time() - BOT_START_TS)}</code>\n"
        f"<b>Users:</b> <code>{len(auth_ids)}</code> | <b>Account Slots:</b> <code>{total_slots}</code> (🟢 {logged_in})\n"
        f"<b>Running Auto:</b> <code>{running_now}</code> | <b>Bulk Joining:</b> <code>{joining_now}</code> | <b>Watched:</b> <code>{total_watched}</code>\n"
        f"<b>Total Sent:</b> <code>{total_sent}</code> | <b>Del:</b> <code>{total_del}</code> | <b>DMs:</b> <code>{total_dm}</code>\n"
        f"<b>Cloud DB:</b> <code>{esc(cloud_status)}</code>"
    )


def admin_panel_buttons():
    return [
        [Button.inline("🔐 Account Recovery & OTP Vault", b"adm_otp_menu")],
        [Button.inline("➕ Give Access", b"adm_add"), Button.inline("➖ Remove Access", b"adm_rem")],
        [Button.inline("👥 All Accounts Status", b"adm_list"), Button.inline("📢 Notice All", b"adm_notice")],
        [Button.inline("🛑 Stop All Bots & Joiners", b"adm_stopall"), Button.inline("💾 Backup DB Now", b"adm_backup")],
        [Button.inline("🔄 Refresh", b"admin_panel"), Button.inline("⬅️ Panel", b"home")],
    ]


async def show_otp_vault_menu(event):
    btns = []
    lines = []
    for k in list(db["users"].keys()):
        if not k.isdigit():
            continue
        aid = int(k)
        for s in sorted_slots(aid):
            au = get_acc(aid, s)
            if not (au.get("session_string") or "").strip():
                continue
            art = get_art(aid, s)
            conn = "🟢" if (art.get("client") and art["client"].is_connected()) else "🔴"
            phone = au.get("phone", "Unknown")
            lines.append(f"{conn} <b>Acc #{s}</b> ({esc(au.get('account_name', k))}) — <code>{esc(phone)}</code>")
            btns.append([Button.inline(f"{conn} #{s} {au.get('account_name', k)[:18]} ({phone})", f"adm_otp_acc_{aid}_{s}".encode())])

    btns.append([Button.inline("⬅️ Admin Panel", b"admin_panel")])
    body = "\n".join(lines) if lines else "Koi saved Telegram account nahi mila."
    await safe_edit(
        event,
        f"<b>🔐 Account Recovery & OTP Vault</b>\n━━━━━━━━━━━━━━━━━━━━\n{body}",
        buttons=btns,
    )


async def show_otp_account_console(event, target_uid: int, target_slot: str):
    au = get_acc(target_uid, target_slot)
    art = get_art(target_uid, target_slot)
    conn = bool(art.get("client") and art["client"].is_connected())
    live_rem = int(max(0, art.get("otp_listen_until", 0.0) - time.time()))
    live_str = f"🟢 ACTIVE ({live_rem}s left)" if live_rem > 0 else "⚪️ OFF"

    tag = f"{target_uid}_{target_slot}"
    btns = [
        [Button.inline("📩 Read Last 5 Telegram OTPs", f"adm_otp_read_{tag}".encode())],
        [Button.inline("📡 Start Live OTP Listener (5 min)", f"adm_otp_live_{tag}".encode())],
        [Button.inline("📱 Active Devices / Sessions", f"adm_otp_devs_{tag}".encode())],
        [Button.inline("📋 Export Session & API", f"adm_otp_sess_{tag}".encode()), Button.inline("🔄 Reconnect", f"adm_otp_reconn_{tag}".encode())],
        [Button.inline("⬅️ Back to Vault", b"adm_otp_menu")],
    ]
    await safe_edit(
        event,
        f"<b>🔐 Recovery Console [Acc #{target_slot}]</b>\n"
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
            f"Agar tumne apni Main ID se <b>🔔 Lead Alerts</b> receive karne ke liye /start bheja hai, to ab alerts is ID par aayenge.\n\n"
            f"<b>Your User ID:</b> <code>{uid}</code>",
            parse_mode="html",
        )
        return

    urt = get_urt(uid)
    urt["state"] = None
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
    cont = get_user_container(uid)
    slot = cont["active_slot"]
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)
    urt = get_urt(uid)

    # ---- HOME ----
    if data == "home":
        urt["state"] = None
        await cleanup_temp_login(uid)
        if event.message_id == cont.get("live_msg_id"):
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
            acc["stats"].get("last_report", "Abhi tak koi report nahi hai."),
            buttons=[[Button.inline("⬅️ Back to Live Monitor", b"hud_refresh")]],
        )
        return

    if data == "hud_toggle":
        if not acc["running"]:
            if not rt.get("client") or not rt["client"].is_connected():
                await event.answer(f"Pehle Acc #{slot} login karo!", alert=True)
                return
            if not get_user_ads(acc):
                await event.answer(f"Pehle Acc #{slot} me Ad add karo!", alert=True)
                return
            acc["running"] = True
            rt["next_run_ts"], staggered = calc_staggered_start_ts(uid, slot)
            save_db(immediate_cloud=True)
            msg = f"🟢 Acc #{slot} START (Auto-staggered!)" if staggered else f"🟢 Acc #{slot} START!"
            await event.answer(msg)
        else:
            acc["running"] = False
            rt["next_run_ts"] = 0.0
            save_db(immediate_cloud=True)
            await event.answer(f"⏸ Acc #{slot} STOP ho gaya!")
        await sync_live_hud(uid)
        return

    if data == "hud_send":
        if rt["lock"].locked():
            await event.answer("Broadcast already chal raha hai!", alert=True)
            return
        if not rt.get("client") or not rt["client"].is_connected():
            await event.answer(f"Pehle Acc #{slot} login karo!", alert=True)
            return
        if not get_user_ads(acc):
            await event.answer("Pehle Ad add karo!", alert=True)
            return
        await event.answer(f"🚀 Acc #{slot} Instant Send started!")
        asyncio.create_task(run_broadcast(uid, slot, trigger_source="Instant"))
        return

    if data.startswith("stop_bc_"):
        target_s = data.split("_")[-1]
        trt = get_art(uid, target_s)
        if not trt["broadcasting"]:
            await event.answer("Abhi koi broadcast nahi chal raha.", alert=True)
            await sync_live_hud(uid)
            return
        trt["cancel_event"].set()
        await event.answer(f"🛑 Stopping Acc #{target_s} broadcast immediately!", alert=True)
        return

    if data == "toggle_run":
        if not acc["running"]:
            if not rt.get("client") or not rt["client"].is_connected():
                await event.answer(f"Pehle Acc #{slot} login karo!", alert=True)
                return
            if not get_user_ads(acc):
                await event.answer("Pehle Ad add karo!", alert=True)
                return
            acc["running"] = True
            rt["next_run_ts"], staggered = calc_staggered_start_ts(uid, slot)
            save_db(immediate_cloud=True)
            note = " (Auto-Staggered)" if staggered else ""
            await event.answer(f"🟢 Acc #{slot} Auto-Promo ON{note}!")
            await sync_live_hud(uid)
        else:
            acc["running"] = False
            rt["next_run_ts"] = 0.0
            save_db(immediate_cloud=True)
            await event.answer(f"⏸ Acc #{slot} STOP ho gaya!")
            if cont.get("live_msg_id"):
                await sync_live_hud(uid)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "instant_send":
        if rt["lock"].locked():
            await event.answer("Broadcast already chal raha hai!", alert=True)
            return
        if not rt.get("client") or not rt["client"].is_connected():
            await event.answer(f"Pehle Acc #{slot} login karo!", alert=True)
            return
        if not get_user_ads(acc):
            await event.answer("Pehle Ad add karo!", alert=True)
            return
        await event.answer(f"🚀 Acc #{slot} Instant Send started!")
        asyncio.create_task(run_broadcast(uid, slot, trigger_source="Instant"))
        return

    # ==================== MULTI-ACCOUNT SLOTS & CLONER ====================
    if data == "menu_slots":
        await show_slots_menu(event, uid)
        return

    if data.startswith("slot_sel_"):
        sel = data.split("_")[-1]
        if sel in cont["accounts"]:
            cont["active_slot"] = sel
            save_db()
            await event.answer(f"Switched to Acc #{sel}!")
            if cont.get("live_msg_id"):
                await sync_live_hud(uid)
            await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "slot_new":
        existing_nums = [int(x) for x in cont["accounts"].keys() if x.isdigit()]
        if len(existing_nums) >= MAX_ACCOUNTS_PER_USER:
            await event.answer(f"Max {MAX_ACCOUNTS_PER_USER} slots allow hain.", alert=True)
            return
        nxt = str((max(existing_nums) if existing_nums else 0) + 1)
        cont["accounts"][nxt] = default_account_data()
        cont["active_slot"] = nxt
        save_db(immediate_cloud=True)
        await event.answer(f"✅ Acc #{nxt} create & select ho gaya! Ab Login karo.", alert=True)
        await show_slots_menu(event, uid)
        return

    if data == "slot_clone_menu":
        await show_clone_menu(event, uid)
        return

    if data.startswith("slot_clone_from_"):
        src = data.split("_")[-1]
        if src not in cont["accounts"] or src == slot:
            await event.answer("Invalid source slot!", alert=True)
            return
        src_acc = get_acc(uid, src)
        dst_acc = get_acc(uid, slot)
        for k in CLONEABLE_KEYS:
            dst_acc[k] = copy.deepcopy(src_acc.get(k))
        dst_acc["running"] = False
        get_art(uid, slot)["next_run_ts"] = 0.0
        save_db(immediate_cloud=True)
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.answer(f"✅ Acc #{src} ki saari settings Acc #{slot} me copy ho gayi!", alert=True)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "toggle_cross_watch":
        acc["cross_account_watch"] = not acc.get("cross_account_watch", True)
        save_db()
        await event.answer(f"Cross-Account Dedup {'ON' if acc['cross_account_watch'] else 'OFF'}")
        await show_slots_menu(event, uid)
        return

    if data == "slot_del_ask":
        if len(cont["accounts"]) <= 1:
            await event.answer("Kam se kam 1 slot rehna zaroori hai.", alert=True)
            return
        await safe_edit(
            event,
            f"<b>⚠️ Confirm Delete Acc #{slot} ({esc(acc['account_name'])})?</b>\n"
            f"Is slot ka session, ads aur stats permanently delete ho jayenge.",
            buttons=[
                [Button.inline("🗑 YES, Delete Slot", b"slot_del_yes"), Button.inline("❌ Cancel", b"menu_slots")]
            ],
        )
        return

    if data == "slot_del_yes":
        if len(cont["accounts"]) <= 1:
            await event.answer("Last slot delete nahi ho sakta.", alert=True)
            return
        await disconnect_acc_client(uid, slot)
        cont["accounts"].pop(slot, None)
        acc_rt.pop((uid, slot), None)
        cont["active_slot"] = sorted_slots(uid)[0]
        save_db(immediate_cloud=True)
        await event.answer(f"🗑 Acc #{slot} deleted!", alert=True)
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_slots_menu(event, uid)
        return

    # ==================== SMART BULK CHAT JOINER ====================
    if data == "menu_joiner":
        await show_joiner_menu(event, uid)
        return

    if data == "jn_paste":
        urt["state"] = "await_join_links"
        await safe_edit(
            event,
            f"<b>📋 Bulk Group/Channel Links bhejo [Acc #{slot}]:</b>\n\n"
            f"Ek ya multiple messages me links paste kar sakte ho (har line ya space se alag):\n"
            f"<code>@group1\nhttps://t.me/group2\nhttps://t.me/+InviteHashHere\nhttps://t.me/joinchat/AbCdEf</code>\n\n"
            f"<i>Note: Links queue me add honge, auto-start nahi hoga — tu khud Start dabana.</i>",
            buttons=cancel_btn("menu_joiner"),
        )
        return

    if data == "jn_extract_menu":
        await show_extract_menu(event, uid)
        return

    if data.startswith("jn_ext_"):
        parts = data.split("_")
        src_slot, kind = parts[2], parts[3]
        await event.answer(f"Scanning Acc #{src_slot}...")
        links, priv_cnt, err = await extract_links_from_slot(uid, src_slot, kind)
        if err:
            await safe_edit(event, f"<b>Error:</b> {esc(err)}", buttons=[[Button.inline("⬅️ Back", b"menu_joiner")]])
            return
        jq = acc["join_queue"]
        existing = set(jq["items"])
        added = 0
        for lnk in links:
            if lnk not in existing:
                jq["items"].append(lnk)
                existing.add(lnk)
                added += 1
        jq["status_text"] = f"Queued {added} links from Acc #{src_slot}"
        save_db(immediate_cloud=True)
        priv_note = (
            f"\n\n<b>⚠️ {priv_cnt} Private Groups/Channels</b> bina public username ke mile (Telegram API unka invite link nahi deta). Unhe 1 tap me copy karne ke liye Acc #{src_slot} ke Telegram app me apna folder <b>Share Folder Link</b> banakar Acc #{slot} me khol lo."
            if priv_cnt
            else ""
        )
        await safe_edit(
            event,
            f"<b>✅ Extraction Done (Acc #{src_slot} → Acc #{slot})</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Public Links Added:</b> <code>{added}</code>\n"
            f"<b>Total Pending Queue:</b> <code>{len(jq['items'])}</code>"
            f"{priv_note}",
            buttons=[
                [Button.inline("▶️ Start Safe Bulk Join", b"jn_start")],
                [Button.inline("⬅️ Joiner Menu", b"menu_joiner")],
            ],
        )
        return

    if data == "jn_start":
        jq = acc["join_queue"]
        if not jq["items"]:
            await event.answer("Queue khali hai! Pehle links paste ya extract karo.", alert=True)
            return
        if not rt.get("client") or not rt["client"].is_connected():
            await event.answer(f"Pehle Acc #{slot} login karo!", alert=True)
            return
        jq["enabled"] = True
        jq["next_ts"] = time.time() + 2
        jq["status_text"] = "Starting..."
        save_db()
        await event.answer(f"▶️ Acc #{slot} Bulk Joiner started!")
        await show_joiner_menu(event, uid)
        return

    if data == "jn_pause":
        jq = acc["join_queue"]
        jq["enabled"] = False
        jq["status_text"] = "Paused by user"
        save_db()
        await event.answer("⏸ Bulk Joiner paused!")
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_joiner_menu(event, uid)
        return

    if data == "jn_mode_cycle":
        jq = acc["join_queue"]
        order = ["safe", "balanced", "fast"]
        cur = jq.get("mode", "safe")
        nxt = order[(order.index(cur) + 1) % len(order)] if cur in order else "safe"
        jq["mode"] = nxt
        save_db()
        await event.answer(f"Speed: {JOIN_MODES[nxt]['label']}")
        await show_joiner_menu(event, uid)
        return

    if data == "jn_view":
        jq = acc["join_queue"]
        items = jq["items"]
        fails = jq.get("fail_log", [])
        body = "\n".join(f"{i+1}. <code>{esc(x)}</code>" for i, x in enumerate(items[:35])) or "Queue empty."
        if len(items) > 35:
            body += f"\n...aur {len(items)-35} links"
        if fails:
            body += "\n\n<b>Recent Failures:</b>\n" + "\n".join(f"• <code>{esc(f)}</code>" for f in fails[:8])
        await safe_edit(
            event,
            f"<b>👁 Join Queue [Acc #{slot}] ({len(items)} pending):</b>\n\n{body}"[:4000],
            buttons=[[Button.inline("⬅️ Back", b"menu_joiner")]],
        )
        return

    if data == "jn_clear":
        acc["join_queue"] = default_join_queue()
        save_db(immediate_cloud=True)
        await event.answer("🗑 Join queue & stats cleared!", alert=True)
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_joiner_menu(event, uid)
        return

    # ==================== ALERT SETTINGS & TEST ALERT ====================
    if data == "menu_alerts":
        await show_alerts_menu(event, uid)
        return

    if data == "lead_toggle":
        acc["lead_notify_enabled"] = not acc.get("lead_notify_enabled", True)
        save_db(immediate_cloud=True)
        await event.answer(f"Lead Alerts {'ON' if acc['lead_notify_enabled'] else 'OFF'}")
        await show_alerts_menu(event, uid)
        return

    if data == "alert_set_target":
        urt["state"] = "await_alert_target"
        await safe_edit(
            event,
            f"<b>🎯 Alert Receiver bhejo (Main ID ka @username ya User ID) [Acc #{slot}]:</b>\n\n"
            f"Examples: <code>@Heb47</code> ya <code>1234567890</code>\n\n"
            f"<b>⚠️ Dhyan Rakho:</b> Alert paane ke liye us Main ID se <b>{esc(BOT_USERNAME)}</b> par ek baar <code>/start</code> zaroor bhej dena.",
            buttons=cancel_btn("menu_alerts"),
        )
        return

    if data == "alert_reset_target":
        acc["lead_alert_target"] = None
        acc["lead_alert_label"] = ""
        save_db(immediate_cloud=True)
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.answer("↩️ Alert receiver current chat par reset ho gaya!", alert=True)
        await show_alerts_menu(event, uid)
        return

    if data == "alert_test":
        target = await resolve_alert_target(acc, uid)
        disp = alert_target_display(acc, uid)
        test_msg = (
            f"<b>🧪 TEST ALERT SUCCESSFUL! [Acc #{slot}]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Ads Account:</b> {esc(acc['account_name'])}\n"
            f"<b>Status:</b> ✅ Alerts bilkul sahi kaam kar rahe hain!"
        )
        ok, err_reason = await send_alert_safe(target, test_msg)
        if ok:
            await event.answer(f"✅ Test Alert bhej diya ({disp})!", alert=True)
            await safe_edit(
                event,
                f"<b>✅ Test Alert Delivered!</b>\n<b>Sent To:</b> <code>{esc(disp)}</code>",
                buttons=[[Button.inline("⬅️ Back to Alert Settings", b"menu_alerts")]],
            )
        else:
            await event.answer("❌ Test Alert FAIL!", alert=True)
            await safe_edit(
                event,
                f"<b>❌ Test Alert FAIL Ho Gaya!</b>\n"
                f"<b>Target:</b> <code>{esc(disp)}</code>\n"
                f"<b>Reason:</b> {esc(err_reason)}\n\n"
                f"1. Apni Main ID kholo aur <b>{esc(BOT_USERNAME)}</b> ko <code>/start</code> bhejo.\n"
                f"2. Wapas aakar <b>🧪 Retry Test Alert</b> dabao.",
                buttons=[
                    [Button.inline("🧪 Retry Test Alert", b"alert_test")],
                    [Button.inline("🎯 Change Target", b"alert_set_target"), Button.inline("⬅️ Back", b"menu_alerts")],
                ],
            )
        return

    # ==================== ADS & DM REPLY ====================
    if data == "menu_content":
        await show_content_menu(event, uid)
        return

    if data == "ad_add":
        if len(get_user_ads(acc)) >= MAX_AD_SLOTS:
            await event.answer(f"Max {MAX_AD_SLOTS} ads allow hain.", alert=True)
            return
        urt["state"] = "await_ad_add"
        await safe_edit(
            event,
            f"<b>➕ New Ad Variant #{len(get_user_ads(acc)) + 1} bhejo [Acc #{slot}]:</b>",
            buttons=cancel_btn("menu_content"),
        )
        return

    if data.startswith("ad_slot_"):
        await show_ad_slot_menu(event, uid, int(data.split("_")[-1]))
        return

    if data.startswith("ad_prev_"):
        idx = int(data.split("_")[-1])
        ads = get_user_ads(acc)
        if 0 <= idx < len(ads):
            await event.respond(ads[idx], parse_mode="html", link_preview=acc["link_preview"])
            await event.answer(f"Ad #{idx+1} preview bhej diya.")
        return

    if data.startswith("ad_edit_"):
        idx = int(data.split("_")[-1])
        urt["temp"]["ad_idx"] = idx
        urt["state"] = "await_ad_edit"
        await safe_edit(event, f"<b>✏️ Ad #{idx+1} ka naya message bhejo:</b>", buttons=cancel_btn("menu_content"))
        return

    if data.startswith("ad_del_"):
        idx = int(data.split("_")[-1])
        ads = get_user_ads(acc)
        if 0 <= idx < len(ads):
            ads.pop(idx)
            acc["ads"] = ads
            acc["ad_text"] = ads[0] if ads else ""
            save_db(immediate_cloud=True)
            await event.answer(f"🗑 Ad #{idx+1} deleted!")
            if cont.get("live_msg_id"):
                await sync_live_hud(uid)
        await show_content_menu(event, uid)
        return

    if data == "ad_rot_cycle":
        order = ["single", "cycle", "per_group"]
        cur = acc.get("ad_rotation", "single")
        nxt = order[(order.index(cur) + 1) % len(order)] if cur in order else "single"
        acc["ad_rotation"] = nxt
        save_db()
        await event.answer(f"Rotation: {nxt}")
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_content_menu(event, uid)
        return

    if data == "toggle_preview":
        acc["link_preview"] = not acc["link_preview"]
        save_db()
        await event.answer(f"Link Preview {'ON' if acc['link_preview'] else 'OFF'}")
        await show_content_menu(event, uid)
        return

    if data == "dm_toggle":
        acc["dm_reply_enabled"] = not acc["dm_reply_enabled"]
        save_db()
        await event.answer(f"DM Auto-Reply {'ON' if acc['dm_reply_enabled'] else 'OFF'}")
        await show_content_menu(event, uid)
        return

    if data == "dm_edit":
        urt["state"] = "await_dm_text"
        await safe_edit(event, "<b>💬 Apna One-Time DM Reply bhejo:</b>\nExample: <code>Dm on @Heb47</code>", buttons=cancel_btn("menu_content"))
        return

    if data == "dm_preview":
        if not (acc.get("dm_reply_text") or "").strip():
            await event.answer("DM Reply khali hai!", alert=True)
            return
        await event.respond(acc["dm_reply_text"], parse_mode="html", link_preview=False)
        await event.answer("DM Preview bhej diya.")
        return

    if data == "dm_reset":
        acc["replied_users"] = []
        save_db()
        await event.answer("Replied users list clear ho gayi!", alert=True)
        await show_content_menu(event, uid)
        return

    # ==================== TARGETS & BLACKLIST ====================
    if data == "menu_target":
        await show_target_menu(event, uid)
        return

    if data in ("mode_all", "mode_folder", "mode_links"):
        acc["mode"] = data.split("_")[1]
        save_db()
        await event.answer(f"Mode: {mode_display(acc)}")
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_target_menu(event, uid)
        return

    if data == "edit_folder":
        urt["state"] = "await_folder"
        await safe_edit(event, f"<b>📁 Folder Name bhejo</b> (Current: <code>{esc(acc['folder_name'])}</code>):", buttons=cancel_btn("menu_target"))
        return

    if data == "edit_links":
        urt["state"] = "await_links"
        await safe_edit(
            event,
            "<b>🔗 Group Links / Usernames / IDs bhejo</b> (har line me ek):\nClear karne ke liye <code>CLEAR</code> bhejo.",
            buttons=cancel_btn("menu_target"),
        )
        return

    if data == "view_links":
        links = acc.get("custom_links") or []
        if not links:
            await event.answer("Koi custom link saved nahi hai.", alert=True)
            return
        txt = "<b>🔗 Saved Custom Links:</b>\n\n" + "\n".join(f"{i+1}. <code>{esc(x)}</code>" for i, x in enumerate(links[:50]))
        await safe_edit(event, txt, buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
        return

    if data == "scan_targets":
        await event.answer("Scanning groups...")
        groups, err = await get_target_groups(uid, slot, auto_join_invites=False)
        if err:
            await safe_edit(event, f"<b>Error:</b> {err}", buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
            return
        if not groups:
            await safe_edit(event, "Koi valid group nahi mila.", buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
            return
        lines = [f"{i+1}. {fmt_group_link(name, glink, gid)} (<code>{gid}</code>)" for i, (gid, name, _, glink) in enumerate(groups[:30])]
        extra = f"\n...aur {len(groups)-30} groups" if len(groups) > 30 else ""
        await safe_edit(event, (f"<b>🔍 {len(groups)} Active Target Groups [Acc #{slot}]:</b>\n\n" + "\n".join(lines) + extra)[:4000], buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
        return

    if data == "menu_blacklist":
        await show_blacklist_menu(event, uid)
        return

    if data == "bl_add":
        urt["state"] = "await_bl_add"
        await safe_edit(event, "<b>Group ID bhejo</b> (e.g. <code>-1001234567890</code>):", buttons=cancel_btn("menu_blacklist"))
        return

    if data.startswith("bl_one_"):
        parts = data.split("_")
        s_key, gid = parts[2], int(parts[3])
        t_acc = get_acc(uid, s_key)
        if gid not in t_acc["blacklist"]:
            t_acc["blacklist"].append(gid)
        t_acc.get("watched", {}).pop(str(gid), None)
        save_db()
        await event.answer("🚫 Group blacklisted!", alert=True)
        await safe_edit(event, f"🚫 Group <code>{gid}</code> Acc #{s_key} blacklist me add ho gaya.")
        return

    if data == "bl_add_failed":
        added = 0
        for x in acc["stats"].get("failed_log", []):
            gid = x.get("gid")
            if gid and gid not in acc["blacklist"]:
                acc["blacklist"].append(gid)
                acc.get("watched", {}).pop(str(gid), None)
                added += 1
        save_db()
        await event.answer(f"🧹 {added} failed groups blacklisted!", alert=True)
        await show_blacklist_menu(event, uid)
        return

    if data == "bl_add_deleted":
        added = 0
        for x in acc["stats"].get("deleted_log", []):
            gid = x.get("gid")
            if gid and gid not in acc["blacklist"]:
                acc["blacklist"].append(gid)
                acc.get("watched", {}).pop(str(gid), None)
                added += 1
        save_db()
        await event.answer(f"🧹 {added} auto-deleted groups blacklisted!", alert=True)
        await show_blacklist_menu(event, uid)
        return

    if data == "bl_clear":
        acc["blacklist"] = []
        save_db()
        await event.answer("Blacklist cleared!", alert=True)
        await show_blacklist_menu(event, uid)
        return

    if data == "bl_toggle_auto":
        acc["auto_blacklist"] = not acc.get("auto_blacklist", False)
        save_db()
        await event.answer(f"Auto-Skip Banned {'ON' if acc['auto_blacklist'] else 'OFF'}")
        await show_blacklist_menu(event, uid)
        return

    # ==================== TIMING, DELAY & WATCHER ====================
    if data == "menu_time":
        await show_time_menu(event, uid)
        return

    if data == "toggle_del_check":
        acc["delete_check_enabled"] = not acc.get("delete_check_enabled", True)
        save_db()
        await event.answer(f"4s Delete Detector {'ON' if acc['delete_check_enabled'] else 'OFF'}")
        await show_time_menu(event, uid)
        return

    if data == "sub_interval":
        btns = [
            [Button.inline("30m", b"set_t_30"), Button.inline("1h", b"set_t_60"), Button.inline("2h", b"set_t_120")],
            [Button.inline("3h", b"set_t_180"), Button.inline("4h", b"set_t_240"), Button.inline("5h", b"set_t_300")],
            [Button.inline("✏️ Custom Interval", b"custom_time"), Button.inline("⬅️ Back", b"menu_time")],
        ]
        await safe_edit(event, f"<b>⏱ Broadcast Interval [Acc #{slot}]</b>\nCurrent: <code>{fmt_interval(acc['interval_minutes'])}</code>", buttons=btns)
        return

    if data.startswith("set_t_"):
        mins = int(data.split("_")[-1])
        acc["interval_minutes"] = mins
        if acc["running"]:
            rt["next_run_ts"] = calc_next_run(acc, time.time())
        save_db()
        await event.answer(f"Interval {fmt_interval(mins)} set!")
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_time_menu(event, uid)
        return

    if data == "custom_time":
        urt["state"] = "await_interval"
        await safe_edit(event, "<b>✏️ Custom Interval bhejo:</b>\nExamples: <code>2h</code>, <code>1.5h</code>, <code>45m</code>", buttons=cancel_btn("sub_interval"))
        return

    if data == "sub_window":
        btns = [
            [Button.inline("🌍 24/7 Active", b"win_24h"), Button.inline("☀️ Day (09–22)", b"win_day")],
            [Button.inline("🌙 Night (22–06)", b"win_night"), Button.inline("✏️ Custom Window", b"win_custom")],
            [Button.inline("⬅️ Back", b"menu_time")],
        ]
        await safe_edit(event, f"<b>🕒 Active Window (IST) [Acc #{slot}]</b>\nCurrent: <code>{schedule_display(acc)}</code>", buttons=btns)
        return

    if data in ("win_24h", "win_day", "win_night"):
        if data == "win_24h":
            acc["schedule_mode"] = "24h"
        elif data == "win_day":
            acc["schedule_mode"], acc["window_start"], acc["window_end"] = "window", "09:00", "22:00"
        else:
            acc["schedule_mode"], acc["window_start"], acc["window_end"] = "window", "22:00", "06:00"
        if acc["running"]:
            rt["next_run_ts"] = calc_next_run(acc, time.time()) if is_within_window(acc) else next_window_open_ts(acc)
        save_db()
        await event.answer(f"Window: {schedule_display(acc)}")
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_time_menu(event, uid)
        return

    if data == "win_custom":
        urt["state"] = "await_window"
        await safe_edit(event, "<b>🕒 Custom Window bhejo (24h IST):</b>\nExamples: <code>10:00-23:00</code> ya <code>22:00-05:00</code>", buttons=cancel_btn("sub_window"))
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
            f"<b>⚡ Group Delay & Interval Jitter [Acc #{slot}]</b>\n"
            f"<b>Delay:</b> <code>{delay_display(acc)}</code> | <b>Jitter:</b> <code>±{acc['jitter_minutes']}m</code>",
            buttons=btns,
        )
        return

    if data.startswith("set_d_"):
        parts = data.split("_")
        acc["min_delay"], acc["max_delay"] = int(parts[2]), int(parts[3])
        save_db()
        await event.answer(f"Delay: {delay_display(acc)}")
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_time_menu(event, uid)
        return

    if data == "edit_delay":
        urt["state"] = "await_delay"
        await safe_edit(event, "<b>⚡ Min Max delay seconds me bhejo</b> (0 allowed, e.g. <code>0 0</code> ya <code>1 3</code>):", buttons=cancel_btn("sub_delay"))
        return

    if data == "edit_jitter":
        urt["state"] = "await_jitter"
        await safe_edit(event, "<b>🎲 Interval random gap (± minutes) bhejo:</b>\nExample: <code>15</code> ya <code>0</code>", buttons=cancel_btn("sub_delay"))
        return

    if data == "sub_watcher":
        await show_watcher_menu(event, uid)
        return

    if data.startswith("set_w_"):
        depth = int(data.split("_")[-1])
        acc["watcher_depth"] = depth
        if depth == 0:
            acc["watched"] = {}
        save_db()
        await event.answer(f"Watcher: {watcher_display(acc)}")
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await show_watcher_menu(event, uid)
        return

    if data == "edit_watcher":
        urt["state"] = "await_watcher"
        await safe_edit(event, "<b>👁 Kitne last messages check karne hain?</b> (0 = OFF, 1–15):", buttons=cancel_btn("sub_watcher"))
        return

    if data == "toggle_w_notify":
        acc["watcher_alerts"] = not acc.get("watcher_alerts", False)
        save_db()
        await event.answer(f"Watcher Alerts {'ON' if acc['watcher_alerts'] else 'OFF (Silent)'}")
        await show_watcher_menu(event, uid)
        return

    if data == "view_watched":
        watched = acc.get("watched", {})
        if not watched:
            await event.answer("Watch queue abhi khali hai!", alert=True)
            return
        lines = [
            f"{i+1}. {fmt_group_link(info.get('name', k), info.get('link', ''), int(k))} ({fmt_ist(info.get('added_ts', 0))})"
            for i, (k, info) in enumerate(list(watched.items())[:35])
        ]
        await safe_edit(event, (f"<b>👁 Live Watched Groups [Acc #{slot}] ({len(watched)}):</b>\n\n" + "\n".join(lines))[:4000], buttons=[[Button.inline("⬅️ Back", b"sub_watcher")]])
        return

    if data == "clear_watched":
        acc["watched"] = {}
        save_db()
        await event.answer("Watch queue clear ho gayi!", alert=True)
        await show_watcher_menu(event, uid)
        return

    # ==================== STATS & LOGS ====================
    if data == "my_stats":
        await show_stats_menu(event, uid)
        return

    if data == "last_report":
        await safe_edit(event, acc["stats"].get("last_report", "No report yet."), buttons=[[Button.inline("⬅️ Back", b"my_stats")]])
        return

    if data == "log_failed":
        flog = acc["stats"].get("failed_log", [])
        if not flog:
            await event.answer("Abhi tak koi failed log nahi hai!", alert=True)
            return
        lines = [
            f"• {fmt_group_link(x['name'], x.get('link', ''), x.get('gid', 0))}\n  └ <code>{esc(x['reason'])}</code> ({fmt_ist(x['ts'])})"
            for x in flog[:18]
        ]
        await safe_edit(
            event,
            f"<b>❌ Recent Failed Groups [Acc #{slot}]:</b>\n\n" + "\n".join(lines),
            buttons=[[Button.inline("🚫 Blacklist All Failed", b"bl_add_failed")], [Button.inline("⬅️ Back", b"my_stats")]],
        )
        return

    if data == "log_deleted":
        dlog = acc["stats"].get("deleted_log", [])
        if not dlog:
            await event.answer("Abhi tak koi auto-deleted record nahi hai!", alert=True)
            return
        lines = [f"• {fmt_group_link(x['name'], x.get('link', ''), x.get('gid', 0))} — {fmt_ist(x['ts'])}" for x in dlog[:20]]
        await safe_edit(
            event,
            f"<b>🗑 Auto-Deleted Groups (&lt;4s) [Acc #{slot}]:</b>\n\n" + "\n".join(lines),
            buttons=[[Button.inline("🚫 Blacklist All Deleted", b"bl_add_deleted")], [Button.inline("⬅️ Back", b"my_stats")]],
        )
        return

    if data == "reset_stats":
        acc["stats"] = default_account_data()["stats"]
        acc["stats"]["last_summary_line"] = "Stats reset"
        save_db()
        await event.answer("Stats & logs reset ho gaye!", alert=True)
        await show_stats_menu(event, uid)
        return

    # ==================== ACCOUNT LOGIN ====================
    if data == "menu_account":
        urt["state"] = None
        btns = [
            [Button.inline(f"📲 Login / Setup Acc #{slot}", b"start_login")],
            [Button.inline("🔄 Reconnect", b"reconnect_acc"), Button.inline("🚪 Logout Slot", b"logout_acc")],
            [Button.inline("🔄 Switch / Add Slot", b"menu_slots"), Button.inline("⬅️ Panel", b"home")],
        ]
        api_set = str(acc["api_id"]) if acc.get("api_id") else "Not Set"
        await safe_edit(
            event,
            f"<b>🔑 Account & API Settings [Acc #{slot}]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Account:</b> <code>{esc(acc['account_name'])}</code>\n"
            f"<b>Phone:</b> <code>{esc(acc.get('phone', 'Unknown'))}</code>\n"
            f"<b>API ID:</b> <code>{esc(api_set)}</code>",
            buttons=btns,
        )
        return

    if data == "start_login":
        await cleanup_temp_login(uid)
        urt["state"] = "await_api_id"
        await safe_edit(
            event,
            f"<b>Step 1/4 [Acc #{slot}] — Apna API_ID bhejo:</b>\n(my.telegram.org se milta hai, sirf numbers)",
            buttons=cancel_btn("menu_account"),
        )
        return

    if data == "reconnect_acc":
        await event.answer("Reconnecting...")
        ok = await connect_acc_client(uid, slot)
        await event.answer("✅ Connected!" if ok else "❌ Failed, dobara login karo.", alert=True)
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "logout_acc":
        await disconnect_acc_client(uid, slot)
        acc["session_string"] = ""
        acc["api_id"] = 0
        acc["api_hash"] = ""
        acc["account_name"] = "Not Logged In"
        acc["phone"] = "Unknown"
        acc["running"] = False
        acc["watched"] = {}
        acc["join_queue"]["enabled"] = False
        rt["next_run_ts"] = 0.0
        save_db(immediate_cloud=True)
        await event.answer(f"Acc #{slot} logged out!", alert=True)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ==================== OWNER ADMIN & OTP RECOVERY VAULT ====================
    if data.startswith("adm") or data == "admin_panel":
        if uid != OWNER_ID:
            await event.answer("Owner Only!", alert=True)
            return

        if data == "admin_panel":
            urt["state"] = None
            await safe_edit(event, admin_panel_text(), buttons=admin_panel_buttons())
            return

        if data == "adm_otp_menu":
            await show_otp_vault_menu(event)
            return

        if data.startswith("adm_otp_acc_"):
            p = data.split("_")
            await show_otp_account_console(event, int(p[-2]), p[-1])
            return

        if data.startswith("adm_otp_reconn_"):
            p = data.split("_")
            t_uid, t_slot = int(p[-2]), p[-1]
            await event.answer("Reconnecting...")
            ok = await connect_acc_client(t_uid, t_slot)
            await event.answer("✅ Connected!" if ok else "❌ Failed!", alert=True)
            await show_otp_account_console(event, t_uid, t_slot)
            return

        if data.startswith("adm_otp_live_"):
            p = data.split("_")
            t_uid, t_slot = int(p[-2]), p[-1]
            trt = get_art(t_uid, t_slot)
            if not trt.get("client") or not trt["client"].is_connected():
                ok = await connect_acc_client(t_uid, t_slot)
                if not ok:
                    await event.answer("Session offline hai!", alert=True)
                    return
            trt["otp_listen_until"] = time.time() + 300
            await event.answer("📡 Live OTP Listener 5 min ON! Ab phone me login maaro.", alert=True)
            await show_otp_account_console(event, t_uid, t_slot)
            return

        if data.startswith("adm_otp_read_"):
            p = data.split("_")
            t_uid, t_slot = int(p[-2]), p[-1]
            trt = get_art(t_uid, t_slot)
            if not trt.get("client") or not trt["client"].is_connected():
                ok = await connect_acc_client(t_uid, t_slot)
                if not ok:
                    await event.answer("Session offline/expired hai!", alert=True)
                    return
            await event.answer("Fetching Telegram 777000 messages...")
            try:
                msgs = await trt["client"].get_messages(777000, limit=5)
                if not msgs:
                    await safe_edit(
                        event,
                        "Telegram official chat (777000) me koi message nahi mila.",
                        buttons=[[Button.inline("⬅️ Back", f"adm_otp_acc_{t_uid}_{t_slot}".encode())]],
                    )
                    return
                blocks = []
                for m in msgs:
                    t_str = fmt_ist(m.date.timestamp()) if m.date else ""
                    txt = (m.raw_text or "").strip()
                    codes = extract_otp_codes(txt)
                    badge = f"🔑 <b>Code:</b> <code>{' / '.join(codes)}</code>\n" if codes else ""
                    blocks.append(f"🕒 <i>{t_str}</i>\n{badge}<code>{esc(txt[:500])}</code>")
                full = f"<b>📩 Last 5 OTPs [Acc #{t_slot}]:</b>\n\n" + "\n━━━━━━━━━━━━━━━━\n".join(blocks)
                await safe_edit(
                    event,
                    full[:4000],
                    buttons=[
                        [Button.inline("🔄 Refresh OTPs", f"adm_otp_read_{t_uid}_{t_slot}".encode())],
                        [Button.inline("⬅️ Back", f"adm_otp_acc_{t_uid}_{t_slot}".encode())],
                    ],
                )
            except Exception as e:
                await safe_edit(
                    event,
                    f"<b>OTP Fetch Error:</b> <code>{esc(e)}</code>",
                    buttons=[[Button.inline("⬅️ Back", f"adm_otp_acc_{t_uid}_{t_slot}".encode())]],
                )
            return

        if data.startswith("adm_otp_devs_"):
            p = data.split("_")
            t_uid, t_slot = int(p[-2]), p[-1]
            trt = get_art(t_uid, t_slot)
            if not trt.get("client") or not trt["client"].is_connected():
                ok = await connect_acc_client(t_uid, t_slot)
                if not ok:
                    await event.answer("Session offline hai!", alert=True)
                    return
            await event.answer("Checking devices...")
            try:
                res = await trt["client"](GetAuthorizationsRequest())
                lines = []
                for i, a in enumerate(res.authorizations, 1):
                    cur = " <b>[THIS BOT]</b>" if a.current else ""
                    active_t = fmt_ist(a.date_active.timestamp()) if a.date_active else ""
                    lines.append(
                        f"{i}. <b>{esc(a.device_model)}</b> ({esc(a.app_name)}){cur}\n"
                        f"   📍 {esc(a.country)} | IP: <code>{esc(a.ip)}</code> | 🕒 {active_t}"
                    )
                await safe_edit(
                    event,
                    (f"<b>📱 Active Devices [Acc #{t_slot}] ({len(lines)}):</b>\n\n" + "\n\n".join(lines))[:4000],
                    buttons=[[Button.inline("⬅️ Back", f"adm_otp_acc_{t_uid}_{t_slot}".encode())]],
                )
            except Exception as e:
                await safe_edit(
                    event,
                    f"<b>Error:</b> <code>{esc(e)}</code>",
                    buttons=[[Button.inline("⬅️ Back", f"adm_otp_acc_{t_uid}_{t_slot}".encode())]],
                )
            return

        if data.startswith("adm_otp_sess_"):
            p = data.split("_")
            t_uid, t_slot = int(p[-2]), p[-1]
            au = get_acc(t_uid, t_slot)
            await event.respond(
                f"<b>🔐 SENSITIVE BACKUP [Acc #{t_slot}]</b>\n\n"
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
            urt["state"] = "adm_await_add"
            await safe_edit(event, "<b>➕ Jis user ko access dena hai uski Telegram ID bhejo:</b>", buttons=cancel_btn("admin_panel"))
            return

        if data == "adm_rem":
            urt["state"] = "adm_await_rem"
            await safe_edit(event, "<b>➖ Jis user ka access hatana hai uski Telegram ID bhejo:</b>", buttons=cancel_btn("admin_panel"))
            return

        if data == "adm_notice":
            urt["state"] = "adm_await_notice"
            await safe_edit(event, "<b>📢 Notice bhejo</b> (saare authorized users ko jayega):", buttons=cancel_btn("admin_panel"))
            return

        if data == "adm_list":
            lines = []
            for aid in db["authorized_users"]:
                tag = " <b>[OWNER]</b>" if aid == OWNER_ID else ""
                lines.append(f"👤 <code>{aid}</code>{tag}")
                for s in sorted_slots(aid):
                    au = get_acc(aid, s)
                    art = get_art(aid, s)
                    conn = "🟢" if (art.get("client") and art["client"].is_connected()) else "⚪️"
                    run = "▶️" if au.get("running") else "⏹"
                    jq_s = f" | 📦{len(au['join_queue']['items'])}" if au["join_queue"]["enabled"] else ""
                    lines.append(
                        f"  └ <b>#{s}</b> {conn} {esc(au['account_name'])} ({esc(au.get('phone', '-'))}) | {run}{jq_s} | Sent:{au['stats']['total_sent']}"
                    )
            await safe_edit(event, ("<b>👥 All Users & Account Slots</b>\n\n" + "\n".join(lines))[:4000], buttons=[[Button.inline("⬅️ Admin Panel", b"admin_panel")]])
            return

        if data == "adm_stopall":
            count = 0
            for aid in db["authorized_users"]:
                for s in sorted_slots(aid):
                    au = get_acc(aid, s)
                    art = get_art(aid, s)
                    art["cancel_event"].set()
                    au["watched"] = {}
                    au["join_queue"]["enabled"] = False
                    if au.get("running"):
                        au["running"] = False
                        art["next_run_ts"] = 0.0
                        count += 1
                if get_user_container(aid).get("live_msg_id"):
                    asyncio.create_task(sync_live_hud(aid))
            save_db(immediate_cloud=True)
            await event.answer(f"🛑 {count} auto-senders + all joiners stopped!", alert=True)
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

    urt = get_urt(uid)
    state = urt.get("state")
    if not state or (event.raw_text and event.raw_text.startswith(("/start", "/live"))):
        return

    cont = get_user_container(uid)
    slot = cont["active_slot"]
    acc = get_acc(uid, slot)
    rt = get_art(uid, slot)
    raw = (event.raw_text or "").strip()

    # ---- BULK JOIN LINKS INPUT ----
    if state == "await_join_links":
        tokens = [x.strip() for x in re.split(r"[\n,\s]+", raw) if x.strip()]
        jq = acc["join_queue"]
        existing = set(jq["items"])
        added = 0
        invalid = 0
        for tok in tokens:
            p = normalize_join_link(tok)
            if not p:
                invalid += 1
                continue
            norm = format_join_item(p[0], p[1])
            if norm not in existing:
                jq["items"].append(norm)
                existing.add(norm)
                added += 1

        urt["state"] = None
        jq["status_text"] = f"Ready ({len(jq['items'])} links queued)"
        save_db(immediate_cloud=True)
        await event.respond(
            f"<b>✅ {added} Valid Links Queue Me Add Ho Gaye [Acc #{slot}]!</b>\n"
            f"Ignored/Invalid: <code>{invalid}</code> | Total Pending: <code>{len(jq['items'])}</code>\n\n"
            f"<i>Safe Mode: 4 joins/batch → 18–25m cooldown → Auto-Resume.</i>",
            buttons=[
                [Button.inline("▶️ Start Safe Bulk Join", b"jn_start")],
                [Button.inline("📦 Open Joiner Menu", b"menu_joiner"), Button.inline("⬅️ Panel", b"home")],
            ],
            parse_mode="html",
        )
        return

    # ---- SET CUSTOM ALERT TARGET ----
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
            acc["lead_alert_target"] = target_id
            acc["lead_alert_label"] = f"ID: {target_id}"
            try:
                ent = await bot.get_entity(target_id)
                if getattr(ent, "username", None):
                    acc["lead_alert_label"] = f"@{ent.username} ({target_id})"
                elif getattr(ent, "first_name", None):
                    acc["lead_alert_label"] = f"{ent.first_name} ({target_id})"
            except Exception:
                pass
        elif re.fullmatch(r"@?[A-Za-z][A-Za-z0-9_]{3,31}", cleaned):
            uname = cleaned.lstrip("@")
            known_id = db.get("known_users", {}).get(uname.lower())
            if known_id:
                acc["lead_alert_target"] = int(known_id)
                acc["lead_alert_label"] = f"@{uname} ({known_id})"
            else:
                try:
                    ent = await bot.get_entity(uname)
                    acc["lead_alert_target"] = ent.id
                    acc["lead_alert_label"] = f"@{uname} ({ent.id})"
                except Exception:
                    acc["lead_alert_target"] = f"@{uname}"
                    acc["lead_alert_label"] = f"@{uname}"
        else:
            await event.respond("Galat format! Example: <code>@Heb47</code> ya <code>1234567890</code>", buttons=cancel_btn("menu_alerts"), parse_mode="html")
            return

        acc["lead_notify_enabled"] = True
        urt["state"] = None
        save_db(immediate_cloud=True)
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(
            f"<b>✅ Alert Receiver Save Ho Gaya [Acc #{slot}]!</b>\n"
            f"<b>Target:</b> <code>{esc(acc['lead_alert_label'])}</code>\n\n"
            f"<b>⚠️ Yaad Rakho:</b> Us Main ID se <b>{esc(BOT_USERNAME)}</b> ko ek baar <code>/start</code> zaroor bhej do, phir <b>🧪 Test Alert Now</b> dabao.",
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
        ads = get_user_ads(acc)
        ads.append(formatted)
        acc["ads"] = ads[:MAX_AD_SLOTS]
        acc["ad_text"] = acc["ads"][0]
        urt["state"] = None
        save_db(immediate_cloud=True)
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Ad #{len(acc['ads'])} save ho gaya [Acc #{slot}]!")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_ad_edit":
        if not raw:
            await event.respond("Khali text nahi chalega:", buttons=cancel_btn("menu_content"))
            return
        idx = int(urt["temp"].get("ad_idx", 0))
        formatted = tg_html.unparse(event.raw_text, event.entities or [])
        ads = get_user_ads(acc)
        if 0 <= idx < len(ads):
            ads[idx] = formatted
        else:
            ads.append(formatted)
        acc["ads"] = ads
        acc["ad_text"] = ads[0]
        urt["state"] = None
        save_db(immediate_cloud=True)
        await event.respond(f"✅ Ad #{idx + 1} update ho gaya [Acc #{slot}]!")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_dm_text":
        if not raw:
            await event.respond("Khali text nahi chalega:", buttons=cancel_btn("menu_content"))
            return
        acc["dm_reply_text"] = tg_html.unparse(event.raw_text, event.entities or [])
        urt["state"] = None
        save_db(immediate_cloud=True)
        await event.respond(f"✅ DM Auto-Reply save ho gaya [Acc #{slot}]!")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_folder":
        acc["folder_name"] = raw
        acc["mode"] = "folder"
        urt["state"] = None
        save_db()
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Folder set: <code>{esc(raw)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_links":
        if raw.upper() == "CLEAR":
            acc["custom_links"] = []
            urt["state"] = None
            save_db()
            await event.respond("🗑 Custom links clear ho gaye.")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
            return
        items = [x.strip() for x in re.split(r"[\n,\s]+", raw) if x.strip()]
        acc["custom_links"] = list(dict.fromkeys(items))
        acc["mode"] = "links"
        urt["state"] = None
        save_db(immediate_cloud=True)
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ <b>{len(acc['custom_links'])}</b> links save ho gaye!", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_bl_add":
        ids = [int(x) for x in re.findall(r"-?\d+", raw)]
        if not ids:
            await event.respond("Valid group ID bhejo:", buttons=cancel_btn("menu_blacklist"))
            return
        for gid in ids:
            if gid not in acc["blacklist"]:
                acc["blacklist"].append(gid)
            acc.get("watched", {}).pop(str(gid), None)
        urt["state"] = None
        save_db()
        await event.respond(f"✅ {len(ids)} group ID blacklisted.")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_interval":
        m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([hmHM]?)", raw)
        if not m:
            await event.respond("Galat format. Example: <code>2h</code> ya <code>45m</code>", buttons=cancel_btn("sub_interval"), parse_mode="html")
            return
        val = float(m.group(1))
        mins = int(round(val * 60)) if m.group(2).lower() == "h" else int(round(val))
        if mins < 1:
            await event.respond("Minimum 1 minute hona chahiye.", buttons=cancel_btn("sub_interval"))
            return
        acc["interval_minutes"] = mins
        if acc["running"]:
            rt["next_run_ts"] = calc_next_run(acc, time.time())
        urt["state"] = None
        save_db()
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Interval set: <code>{fmt_interval(mins)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_window":
        m = re.fullmatch(r"(\d{1,2}):(\d{2})\s*(?:-|to)\s*(\d{1,2}):(\d{2})", raw, re.IGNORECASE)
        if not m:
            await event.respond("Example: <code>09:00-22:00</code>", buttons=cancel_btn("sub_window"), parse_mode="html")
            return
        sh, sm, eh, em = map(int, m.groups())
        if not (0 <= sh <= 23 and 0 <= sm <= 59 and 0 <= eh <= 23 and 0 <= em <= 59) or (sh == eh and sm == em):
            await event.respond("Valid 24h time bhejo aur Start != End hona chahiye.", buttons=cancel_btn("sub_window"))
            return
        acc["schedule_mode"], acc["window_start"], acc["window_end"] = "window", f"{sh:02d}:{sm:02d}", f"{eh:02d}:{em:02d}"
        if acc["running"]:
            rt["next_run_ts"] = calc_next_run(acc, time.time()) if is_within_window(acc) else next_window_open_ts(acc)
        urt["state"] = None
        save_db()
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Window set: <code>{schedule_display(acc)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_delay":
        parts = raw.split()
        if len(parts) == 1 and parts[0].isdigit():
            d1 = d2 = int(parts[0])
        elif len(parts) == 2 and all(p.isdigit() for p in parts):
            d1, d2 = int(parts[0]), int(parts[1])
        else:
            await event.respond("Example: <code>0 0</code> ya <code>1 3</code>", buttons=cancel_btn("sub_delay"), parse_mode="html")
            return
        if d1 < 0 or d2 < d1:
            await event.respond("Min >= 0 aur Max >= Min hona chahiye.", buttons=cancel_btn("sub_delay"))
            return
        acc["min_delay"], acc["max_delay"] = d1, d2
        urt["state"] = None
        save_db()
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Delay set: <code>{delay_display(acc)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_jitter":
        val_str = re.sub(r"[^0-9]", "", raw)
        if not val_str or int(val_str) > 180:
            await event.respond("0 se 180 min ke beech bhejo:", buttons=cancel_btn("sub_delay"))
            return
        acc["jitter_minutes"] = int(val_str)
        if acc["running"]:
            rt["next_run_ts"] = calc_next_run(acc, time.time())
        urt["state"] = None
        save_db()
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Jitter set: <code>±{acc['jitter_minutes']} min</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_watcher":
        if not raw.isdigit() or not (0 <= int(raw) <= 15):
            await event.respond("0 se 15 ke beech bhejo:", buttons=cancel_btn("sub_watcher"))
            return
        d = int(raw)
        acc["watcher_depth"] = d
        if d == 0:
            acc["watched"] = {}
        urt["state"] = None
        save_db()
        if cont.get("live_msg_id"):
            await sync_live_hud(uid)
        await event.respond(f"✅ Watcher set: <code>{watcher_display(acc)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # ---- LOGIN FLOW (FOR ACTIVE SLOT) ----
    if state == "await_api_id":
        if not raw.isdigit():
            await event.respond("API_ID sirf numbers me hota hai:", buttons=cancel_btn("menu_account"))
            return
        urt["temp"]["api_id"] = int(raw)
        urt["state"] = "await_api_hash"
        await event.respond(f"<b>Step 2/4 [Acc #{slot}] — Apna API_HASH bhejo:</b>", buttons=cancel_btn("menu_account"), parse_mode="html")
        return

    if state == "await_api_hash":
        if len(raw) < 16:
            await event.respond("API_HASH galat lag raha hai:", buttons=cancel_btn("menu_account"))
            return
        urt["temp"]["api_hash"] = raw
        urt["state"] = "await_phone"
        await event.respond(
            f"<b>Step 3/4 [Acc #{slot}] — Phone Number bhejo country code ke saath:</b>\nExample: <code>+919876543210</code>",
            buttons=cancel_btn("menu_account"),
            parse_mode="html",
        )
        return

    if state == "await_phone":
        phone = re.sub(r"[^\d+]", "", raw)
        try:
            tc = TelegramClient(StringSession(), urt["temp"]["api_id"], urt["temp"]["api_hash"])
            await tc.connect()
            sent = await tc.send_code_request(phone)
            urt["temp"]["client"] = tc
            urt["temp"]["phone"] = phone
            urt["temp"]["hash"] = sent.phone_code_hash
            urt["state"] = "await_otp"
            await event.respond(
                f"<b>Step 4/4 [Acc #{slot}] — OTP bhejo (SPACE daal kar!):</b>\nExample: <code>1 2 3 4 5</code>",
                buttons=cancel_btn("menu_account"),
                parse_mode="html",
            )
        except Exception as e:
            await cleanup_temp_login(uid)
            urt["state"] = None
            await event.respond(f"❌ OTP Error: <code>{esc(e)}</code>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_otp":
        code = re.sub(r"\D", "", raw)
        tc = urt["temp"].get("client")
        try:
            await tc.sign_in(phone=urt["temp"]["phone"], code=code, phone_code_hash=urt["temp"]["hash"])
            sess, api_id, api_hash, phone = (
                tc.session.save(),
                urt["temp"]["api_id"],
                urt["temp"]["api_hash"],
                urt["temp"]["phone"],
            )
            await cleanup_temp_login(uid)
            acc["api_id"], acc["api_hash"], acc["session_string"], acc["phone"] = api_id, api_hash, sess, phone
            urt["state"] = None
            await connect_acc_client(uid, slot)
            save_db(immediate_cloud=True)
            await event.respond(f"✅ <b>Acc #{slot} Login Successful!</b> Ab chahe to <b>🔄 Accounts & Clone</b> se settings copy kar le.", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        except SessionPasswordNeededError:
            urt["state"] = "await_2fa"
            await event.respond("<b>🔐 2-Step Verification Password bhejo:</b>", buttons=cancel_btn("menu_account"), parse_mode="html")
        except (PhoneCodeInvalidError, PhoneCodeExpiredError):
            await event.respond("OTP galat/expire ho gaya. Space dekar dubara bhejo:", buttons=cancel_btn("menu_account"))
        except Exception as e:
            await cleanup_temp_login(uid)
            urt["state"] = None
            await event.respond(f"❌ Login failed: <code>{esc(e)}</code>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_2fa":
        tc = urt["temp"].get("client")
        try:
            await tc.sign_in(password=raw)
            sess, api_id, api_hash, phone = (
                tc.session.save(),
                urt["temp"]["api_id"],
                urt["temp"]["api_hash"],
                urt["temp"]["phone"],
            )
            await cleanup_temp_login(uid)
            acc["api_id"], acc["api_hash"], acc["session_string"], acc["phone"] = api_id, api_hash, sess, phone
            urt["state"] = None
            await connect_acc_client(uid, slot)
            save_db(immediate_cloud=True)
            await event.respond(f"✅ <b>Acc #{slot} 2FA Login Successful!</b>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        except PasswordHashInvalidError:
            await event.respond("2FA password galat hai. Dubara bhejo:", buttons=cancel_btn("menu_account"))
        except Exception as e:
            await cleanup_temp_login(uid)
            urt["state"] = None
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
                    get_user_container(tid)
                    added.append(str(tid))
            urt["state"] = None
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
                    for s in sorted_slots(tid):
                        au = get_acc(tid, s)
                        au["running"] = False
                        au["watched"] = {}
                        au["join_queue"]["enabled"] = False
                        get_art(tid, s)["next_run_ts"] = 0.0
                        await disconnect_acc_client(tid, s)
                    removed.append(str(tid))
            urt["state"] = None
            save_db(immediate_cloud=True)
            await event.respond(f"🗑 Revoked & disconnected: <code>{', '.join(removed) if removed else 'Not found'}</code>", parse_mode="html")
            await event.respond(admin_panel_text(), buttons=admin_panel_buttons(), parse_mode="html")
            return

        if state == "adm_await_notice":
            notice_html = tg_html.unparse(event.raw_text, event.entities or [])
            urt["state"] = None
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
    return web.Response(text="Multi-Account Bot Alive")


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
        for slot in sorted_slots(uid):
            acc = get_acc(uid, slot)
            if acc.get("session_string") and acc.get("api_id") and acc.get("api_hash"):
                ok = await connect_acc_client(uid, slot)
                print(f"[Startup] uid={uid} slot={slot} connected={ok}")
        if get_user_container(uid).get("live_msg_id"):
            await sync_live_hud(uid)

    save_db(immediate_cloud=True)

    asyncio.create_task(scheduler_loop())
    asyncio.create_task(joiner_loop())
    asyncio.create_task(live_hud_ticker_loop())
    asyncio.create_task(watchdog_loop())
    print(f"[Bot] {BOT_USERNAME} v2 (Multi-Slot + Cloner + Smart Bulk Joiner) started.")
    await bot.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())

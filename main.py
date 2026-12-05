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
    ChannelPrivateError,
    ChatWriteForbiddenError,
    FloodWaitError,
    MessageNotModifiedError,
    PasswordHashInvalidError,
    PeerFloodError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    SessionPasswordNeededError,
    SlowModeWaitError,
    UserBannedInChannelError,
)
from telethon.extensions import html as tg_html
from telethon.sessions import StringSession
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
BOT_START_TS = time.time()

# ==================== GLOBAL STATE ====================
bot = TelegramClient("bot_session", BOT_API_ID, BOT_API_HASH)
db = {"authorized_users": [], "users": {}, "backup_msg_id": 0}
runtime = {}
backup_task: asyncio.Task | None = None
cloud_status = "Local Only (BACKUP_CHAT_ID not set)"


# ==================== HELPERS & DATA MODEL ====================
def esc(text) -> str:
    return py_html.escape(str(text or ""))


def now_ist() -> datetime:
    return datetime.now(IST)


def fmt_ist(ts: float) -> str:
    if not ts:
        return "Never"
    return datetime.fromtimestamp(ts, IST).strftime("%d %b, %I:%M %p IST")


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


def default_user_data() -> dict:
    return {
        "api_id": 0,
        "api_hash": "",
        "session_string": "",
        "account_name": "Not Logged In",
        "mode": "all",  # all | folder | links
        "folder_name": "Sell",
        "custom_links": [],
        "blacklist": [],
        "auto_blacklist": False,
        "ad_text": "",
        "link_preview": False,
        "running": False,
        "interval_minutes": 120,  # default 2 hours
        "jitter_minutes": 10,     # +/- 10 min random gap
        "min_delay": 0,           # 0s delay allowed
        "max_delay": 0,
        "watcher_depth": 3,       # skip if my msg in last 3, send instantly on 4th
        "watcher_notify": True,
        "schedule_mode": "24h",   # 24h | window
        "window_start": "09:00",
        "window_end": "22:00",
        "dm_reply_enabled": True,
        "dm_reply_text": "Dm on @Heb47",
        "replied_users": [],
        "stats": {
            "total_runs": 0,
            "total_sent": 0,
            "total_failed": 0,
            "total_skipped": 0,
            "watcher_sent": 0,
            "total_dm_replies": 0,
            "last_run_ts": 0,
            "last_report": "Abhi tak koi broadcast nahi hua.",
        },
    }


def get_user(uid: int) -> dict:
    key = str(uid)
    base = default_user_data()
    if key not in db["users"]:
        db["users"][key] = base
    else:
        for k, v in base.items():
            if k not in db["users"][key]:
                db["users"][key][k] = v
        for sk, sv in base["stats"].items():
            if sk not in db["users"][key]["stats"]:
                db["users"][key]["stats"][sk] = sv
    return db["users"][key]


def get_rt(uid: int) -> dict:
    if uid not in runtime:
        runtime[uid] = {
            "client": None,
            "me_id": 0,
            "lock": asyncio.Lock(),
            "cancel_event": asyncio.Event(),
            "broadcasting": False,
            "next_run_ts": 0.0,
            "state": None,
            "temp": {},
            "watched": {},        # chat_id -> {"name": str, "added_ts": float, "cooldown_until": float}
            "watcher_busy": set(),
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


async def safe_edit(event, text, buttons=None, parse_mode="html"):
    try:
        await event.edit(text, buttons=buttons, parse_mode=parse_mode)
    except MessageNotModifiedError:
        pass
    except Exception:
        pass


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
    await asyncio.sleep(15)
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


# ==================== USERBOT CLIENT + DM AUTO-REPLY + SMART LIVE WATCHER ====================
async def disconnect_user_client(uid: int):
    rt = get_rt(uid)
    rt["cancel_event"].set()
    rt["watched"].clear()
    rt["watcher_busy"].clear()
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
    # 1. ONE-TIME DM AUTO-REPLY
    @client.on(events.NewMessage(incoming=True, func=lambda e: e.is_private))
    async def _dm_handler(event):
        if not is_authorized(uid):
            return
        u = get_user(uid)
        if not u.get("dm_reply_enabled"):
            return
        reply_text = (u.get("dm_reply_text") or "").strip()
        if not reply_text:
            return

        sender_id = event.sender_id
        if not sender_id or sender_id in (me_id, 777000):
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

        try:
            await asyncio.sleep(random.uniform(1.5, 3.5))
            await event.reply(reply_text, parse_mode="html", link_preview=False)
            u["stats"]["total_dm_replies"] += 1
            save_db()
        except Exception as e:
            print(f"[DM Reply Err uid={uid}] {e}")

    # 2. REAL-TIME GROUP WATCHER (Instantly sends when my message drops to 4th+ position)
    @client.on(events.NewMessage(incoming=True))
    async def _group_watcher_handler(event):
        if event.is_private or event.out:
            return
        rt = get_rt(uid)
        cid = event.chat_id

        # Ultra-fast filter: agar ye group watch list me nahi hai to 0 work karo
        if cid not in rt["watched"] or cid in rt["watcher_busy"]:
            return

        if not is_authorized(uid):
            rt["watched"].pop(cid, None)
            return

        u = get_user(uid)
        depth = int(u.get("watcher_depth", 3))
        if depth <= 0:
            rt["watched"].pop(cid, None)
            return

        if not (u.get("ad_text") or "").strip():
            return

        # Respect slowmode cooldown if set
        watch_info = rt["watched"].get(cid)
        if not watch_info:
            return
        if time.time() < watch_info.get("cooldown_until", 0):
            return

        rt["watcher_busy"].add(cid)
        try:
            if cid not in rt["watched"]:
                return

            recent = await client.get_messages(cid, limit=depth)
            still_in_top = any(m and (m.out or m.sender_id == me_id) for m in recent)

            # Agar mera message ab top N (e.g. top 3) me nahi raha -> matlab 4th+ me pahuch gaya!
            if not still_in_top:
                info = rt["watched"].pop(cid, None)
                if not info:
                    return
                gname = info.get("name", str(cid))

                try:
                    await client.send_message(
                        cid,
                        u["ad_text"],
                        parse_mode="html",
                        link_preview=u.get("link_preview", False),
                    )
                    u["stats"]["total_sent"] += 1
                    u["stats"]["watcher_sent"] += 1
                    save_db()

                    if u.get("watcher_notify", True):
                        try:
                            await bot.send_message(
                                uid,
                                f"<b>👁 Live Watcher Sent!</b>\n"
                                f"Group: <code>{esc(gname)}</code>\n"
                                f"<i>Tera message {depth + 1}th position pe aaya aur turant send ho gaya.</i>",
                                parse_mode="html",
                            )
                        except Exception:
                            pass
                except SlowModeWaitError as e:
                    info["cooldown_until"] = time.time() + e.seconds + 3
                    rt["watched"][cid] = info
                except FloodWaitError as e:
                    if e.seconds <= 30:
                        info["cooldown_until"] = time.time() + e.seconds + 2
                        rt["watched"][cid] = info
                    else:
                        u["stats"]["total_failed"] += 1
                        save_db()
                except (ChatWriteForbiddenError, UserBannedInChannelError, ChannelPrivateError):
                    u["stats"]["total_failed"] += 1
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
            u["account_name"] = "Session Expired (Re-login karo)"
            u["running"] = False
            save_db()
            return False

        me = await client.get_me()
        uname = f" (@{me.username})" if me.username else ""
        u["account_name"] = f"{me.first_name or 'User'}{uname}"
        rt["client"] = client
        rt["me_id"] = me.id
        attach_user_handlers(uid, client, me.id)
        recalc_user_next_run(uid)
        return True
    except Exception as e:
        u["account_name"] = f"Error: {str(e)[:35]}"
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
            (d.id, d.name, d.input_entity)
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
            return None, f"Folder <b>{esc(folder_name)}</b> nahi mila. Exact folder name check karo."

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
                    matched.append((d.id, d.name, d.input_entity))
                    seen.add(pid)
            else:
                try:
                    ent = await client.get_entity(peer)
                    if is_valid_group_entity(ent):
                        matched.append((pid, getattr(ent, "title", str(pid)), ent))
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
                    matched.append((d.id, d.name, d.input_entity))
                    seen.add(d.id)

        return matched, None

    if mode == "links":
        links = u.get("custom_links") or []
        if not links:
            return None, "Custom Links khali hain. <b>Targets → Set Links</b> me links daalo."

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
                            matched.append((pid, getattr(ent, "title", item), ent))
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
                        matched.append((pid, getattr(ent, "title", item), ent))
                        seen.add(pid)
            except Exception as e:
                print(f"[Link Resolve Fail uid={uid} link={item}] {e}")
                continue

        return matched, None

    return None, "Invalid target mode."


# ==================== BROADCAST ENGINE (WITH LIVE PROGRESS + INSTANT STOP + WATCHER) ====================
async def interruptible_sleep(cancel_event: asyncio.Event, seconds: float) -> bool:
    """Returns True if cancelled during sleep."""
    if seconds <= 0:
        await asyncio.sleep(0.05)  # Yield to event loop so Stop button responds instantly
        return cancel_event.is_set()
    try:
        await asyncio.wait_for(cancel_event.wait(), timeout=seconds)
        return True
    except asyncio.TimeoutError:
        return False


async def run_broadcast(uid: int, trigger_source="Auto", status_msg=None) -> str:
    u = get_user(uid)
    rt = get_rt(uid)

    if rt["lock"].locked():
        return "Ek broadcast already chal raha hai!"
    if not (u.get("ad_text") or "").strip():
        return "Ad message empty hai. Pehle <b>Ad & DM Setup → Edit Ad Msg</b> me message daalo."

    async with rt["lock"]:
        rt["cancel_event"].clear()
        rt["broadcasting"] = True
        try:
            groups, err = await get_target_groups(uid, auto_join_invites=True)
            if err:
                return err
            if not groups:
                return "Target me koi valid group nahi mila."

            client: TelegramClient = rt["client"]
            me_id = rt.get("me_id", 0)
            depth = int(u.get("watcher_depth", 3))
            random.shuffle(groups)

            total = len(groups)
            sent = 0
            skipped_watch = 0
            failed = 0
            cancelled = False
            stopped_early = None
            fail_notes = []
            last_edit_ts = 0.0

            async def update_live_progress(done_cnt: int, current_name: str, force: bool = False):
                nonlocal last_edit_ts
                if not status_msg:
                    return
                now_t = time.time()
                if not force and (now_t - last_edit_ts) < 2.8:
                    return
                last_edit_ts = now_t
                txt = (
                    f"<b>🚀 Broadcast Live ({esc(trigger_source)})</b>\n"
                    f"<code>{make_bar(done_cnt, total)}</code> ({done_cnt}/{total})\n\n"
                    f"✅ Sent: <b>{sent}</b>  |  👁 Watch-Skip: <b>{skipped_watch}</b>  |  ❌ Fail: <b>{failed}</b>\n"
                    f"Current: <code>{esc(current_name[:35])}</code>"
                )
                try:
                    await status_msg.edit(
                        txt,
                        buttons=[[Button.inline("🛑 STOP BROADCAST NOW", b"stop_bc")]],
                        parse_mode="html",
                    )
                except Exception:
                    pass

            for idx, (gid, name, entity) in enumerate(groups):
                if rt["cancel_event"].is_set():
                    cancelled = True
                    break
                if not is_authorized(uid) or not rt.get("client"):
                    stopped_early = "Access revoked ya account disconnected."
                    break

                await update_live_progress(idx, name, force=(idx == 0))

                # ---- SMART ANTI-DUPLICATE CHECK (TOP N MESSAGES) ----
                if depth > 0:
                    try:
                        recent = await client.get_messages(entity, limit=depth)
                        already_top = any(m and (m.out or m.sender_id == me_id) for m in recent)
                        if already_top:
                            skipped_watch += 1
                            rt["watched"][gid] = {
                                "name": name,
                                "added_ts": time.time(),
                                "cooldown_until": 0.0,
                            }
                            continue
                    except Exception:
                        pass

                # ---- SEND MESSAGE ----
                try:
                    await client.send_message(
                        entity,
                        u["ad_text"],
                        parse_mode="html",
                        link_preview=u.get("link_preview", False),
                    )
                    sent += 1
                    rt["watched"].pop(gid, None)
                except FloodWaitError as e:
                    if e.seconds <= 60:
                        if await interruptible_sleep(rt["cancel_event"], e.seconds + 2):
                            cancelled = True
                            break
                        try:
                            await client.send_message(
                                entity,
                                u["ad_text"],
                                parse_mode="html",
                                link_preview=u.get("link_preview", False),
                            )
                            sent += 1
                            rt["watched"].pop(gid, None)
                        except Exception as retry_err:
                            failed += 1
                            fail_notes.append(f"{esc(name)}: {type(retry_err).__name__}")
                    else:
                        stopped_early = f"FloodWait {e.seconds}s — baaki groups skip kiye."
                        break
                except PeerFloodError:
                    u["running"] = False
                    rt["next_run_ts"] = 0.0
                    stopped_early = "PeerFloodError! Telegram spam flag — Auto-Sender STOP kar diya."
                    break
                except (ChatWriteForbiddenError, UserBannedInChannelError, ChannelPrivateError) as e:
                    failed += 1
                    fail_notes.append(f"{esc(name)}: {type(e).__name__}")
                    if u.get("auto_blacklist") and gid not in u["blacklist"]:
                        u["blacklist"].append(gid)
                except SlowModeWaitError as e:
                    failed += 1
                    fail_notes.append(f"{esc(name)}: Slowmode ({e.seconds}s)")
                    if depth > 0:
                        rt["watched"][gid] = {
                            "name": name,
                            "added_ts": time.time(),
                            "cooldown_until": time.time() + e.seconds + 3,
                        }
                except Exception as e:
                    failed += 1
                    fail_notes.append(f"{esc(name)}: {type(e).__name__}")

                if idx < total - 1:
                    delay = random.uniform(float(u["min_delay"]), float(u["max_delay"]))
                    if await interruptible_sleep(rt["cancel_event"], delay):
                        cancelled = True
                        break

            ts = time.time()
            u["stats"]["total_runs"] += 1
            u["stats"]["total_sent"] += sent
            u["stats"]["total_failed"] += failed
            u["stats"]["total_skipped"] += skipped_watch
            u["stats"]["last_run_ts"] = ts

            status_hdr = "🛑 Broadcast STOPPED by User" if cancelled else f"✅ Broadcast Done ({trigger_source})"
            summary = (
                f"<b>{esc(status_hdr)}</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━\n"
                f"<b>Target:</b> <code>{esc(mode_display(u))}</code>\n"
                f"<b>Sent:</b> <code>{sent}</code>  |  <b>Watched-Skip:</b> <code>{skipped_watch}</code>\n"
                f"<b>Failed:</b> <code>{failed}</code>  |  <b>Total Groups:</b> <code>{total}</code>\n"
                f"<b>Live Watch Queue:</b> <code>{len(rt['watched'])} groups</code>\n"
                f"<b>Time:</b> {fmt_ist(ts)}"
            )
            if stopped_early:
                summary += f"\n\n<b>⚠️ WARNING:</b> {esc(stopped_early)}"
            if fail_notes:
                summary += "\n\n<b>Failed Details:</b>\n" + "\n".join(f"• {x}" for x in fail_notes[:10])

            u["stats"]["last_report"] = summary
            save_db()
            return summary
        finally:
            rt["broadcasting"] = False
            rt["cancel_event"].clear()


async def instant_send_bg(uid: int, status_msg):
    u = get_user(uid)
    rt = get_rt(uid)
    report = await run_broadcast(uid, trigger_source="Instant", status_msg=status_msg)
    if u.get("running"):
        rt["next_run_ts"] = calc_next_run(u, time.time())
    try:
        await status_msg.edit(
            report,
            buttons=[[Button.inline("⬅️ Back to Dashboard", b"home")]],
            parse_mode="html",
        )
    except Exception:
        try:
            await bot.send_message(
                uid,
                report,
                buttons=[[Button.inline("⬅️ Back to Dashboard", b"home")]],
                parse_mode="html",
            )
        except Exception:
            pass


# ==================== MULTI-USER SCHEDULER LOOP ====================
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
                        continue

                    async def _fire(target_uid=uid):
                        rep = await run_broadcast(target_uid, trigger_source="Auto")
                        tu = get_user(target_uid)
                        trt = get_rt(target_uid)
                        if tu.get("running"):
                            trt["next_run_ts"] = calc_next_run(tu, time.time())
                        else:
                            trt["next_run_ts"] = 0.0
                        try:
                            await bot.send_message(
                                target_uid,
                                rep,
                                buttons=[[Button.inline("⬅️ Dashboard", b"home")]],
                                parse_mode="html",
                            )
                        except Exception:
                            pass

                    rt["next_run_ts"] = calc_next_run(u, now)
                    asyncio.create_task(_fire())
        except Exception as e:
            print(f"[Scheduler Error] {e}")
        await asyncio.sleep(10)


# ==================== CLEAN & INTUITIVE UI ====================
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
    return f"ON (Skip Top {d}, Send on {d+1}th)" if d > 0 else "OFF"


def dashboard_text(uid: int) -> str:
    u = get_user(uid)
    rt = get_rt(uid)
    connected = bool(rt.get("client") and rt["client"].is_connected())
    acc_dot = "🟢" if connected else "🔴"
    run_badge = "🟢 RUNNING" if u["running"] else "⏸ STOPPED"
    bc_line = "\n⚡ <b>LIVE BROADCAST CHAL RAHA HAI!</b>\n" if rt["broadcasting"] else ""
    ad_ok = "✅ Ready" if (u.get("ad_text") or "").strip() else "❌ Not Set"
    dm_ok = f"ON ({len(u['replied_users'])})" if u.get("dm_reply_enabled") else "OFF"
    next_str = fmt_ist(rt["next_run_ts"]) if (u["running"] and rt["next_run_ts"]) else "Paused"

    return (
        f"<b>⚡ Auto-Broadcaster Dashboard</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━{bc_line}\n"
        f"<b>Account:</b> {acc_dot} {esc(u['account_name'])}\n"
        f"<b>Auto-Sender:</b> {run_badge}\n"
        f"<b>Next Run:</b> <code>{next_str}</code>\n\n"
        f"<b>🎯 Target:</b> <code>{esc(mode_display(u))}</code>\n"
        f"<b>⏱ Timing:</b> <code>{fmt_interval(u['interval_minutes'])}</code> (±{u['jitter_minutes']}m) | <code>{schedule_display(u)}</code>\n"
        f"<b>⚡ Delay:</b> <code>{delay_display(u)}</code>\n"
        f"<b>👁 Watcher:</b> <code>{watcher_display(u)}</code> | Queue: <b>{len(rt['watched'])}</b>\n"
        f"<b>📝 Ad Msg:</b> {ad_ok}  |  <b>💬 DM Reply:</b> <code>{dm_ok}</code>"
    )


def dashboard_buttons(uid: int):
    u = get_user(uid)
    rt = get_rt(uid)
    btns = []
    if rt["broadcasting"]:
        btns.append([Button.inline("🛑 STOP RUNNING BROADCAST", b"stop_bc")])

    toggle_lbl = "⏹ Stop Auto" if u["running"] else "▶️ Start Auto"
    btns.extend([
        [Button.inline(toggle_lbl, b"toggle_run"), Button.inline("🚀 Instant Send", b"instant_send")],
        [Button.inline("📝 Ad & DM Setup", b"menu_content"), Button.inline("🎯 Targets & Blacklist", b"menu_target")],
        [Button.inline("⏱ Timing & Watcher", b"menu_time"), Button.inline("📊 Live Stats", b"my_stats")],
        [Button.inline("🔑 Account Login", b"menu_account"), Button.inline("🔄 Refresh", b"home")],
    ])
    if uid == OWNER_ID:
        btns.append([Button.inline("👑 Owner Admin Panel", b"admin_panel")])
    return btns


def cancel_btn(back="home"):
    return [[Button.inline("❌ Cancel", back.encode())]]


def admin_panel_text() -> str:
    auth_ids = db["authorized_users"]
    logged_in = 0
    running_now = 0
    total_watched = 0
    total_sent = 0
    total_watch_sent = 0
    total_dm = 0

    for aid in auth_ids:
        u = get_user(aid)
        rt = get_rt(aid)
        if rt.get("client") and rt["client"].is_connected():
            logged_in += 1
        if u.get("running"):
            running_now += 1
        total_watched += len(rt["watched"])
        total_sent += u["stats"]["total_sent"]
        total_watch_sent += u["stats"]["watcher_sent"]
        total_dm += u["stats"]["total_dm_replies"]

    return (
        f"<b>👑 Owner Admin Panel</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Server Uptime:</b> <code>{fmt_uptime(time.time() - BOT_START_TS)}</code>\n"
        f"<b>Authorized Users:</b> <code>{len(auth_ids)}</code>\n"
        f"<b>Connected Accounts:</b> <code>{logged_in}</code>\n"
        f"<b>Active Auto-Senders:</b> <code>{running_now}</code>\n"
        f"<b>Live Watched Groups:</b> <code>{total_watched}</code>\n\n"
        f"<b>Total Msgs Sent:</b> <code>{total_sent}</code> (Watcher: {total_watch_sent})\n"
        f"<b>Total DM Replies:</b> <code>{total_dm}</code>\n"
        f"<b>Cloud DB:</b> <code>{esc(cloud_status)}</code>"
    )


def admin_panel_buttons():
    return [
        [Button.inline("➕ Give Access", b"adm_add"), Button.inline("➖ Remove Access", b"adm_rem")],
        [Button.inline("👥 Users & Live Status", b"adm_list"), Button.inline("📢 Notice All Users", b"adm_notice")],
        [Button.inline("🛑 Stop All Bots", b"adm_stopall"), Button.inline("💾 Backup DB Now", b"adm_backup")],
        [Button.inline("🔄 Refresh", b"admin_panel"), Button.inline("⬅️ Dashboard", b"home")],
    ]


# ==================== COMMAND & CALLBACK HANDLERS ====================
@bot.on(events.NewMessage(pattern="^/start$"))
async def start_handler(event):
    if not event.is_private:
        return
    uid = event.sender_id
    if not is_authorized(uid):
        await event.respond(
            f"<b>🔒 Access Denied</b>\nTumhe is bot ka access nahi mila hai.\n\nApni ID Owner ko bhejo:\n<code>{uid}</code>",
            parse_mode="html",
        )
        return

    rt = get_rt(uid)
    rt["state"] = None
    await cleanup_temp_login(uid)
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
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ---- STOP RUNNING BROADCAST IMMEDIATELY ----
    if data == "stop_bc":
        if not rt["broadcasting"]:
            await event.answer("Abhi koi broadcast nahi chal raha.", alert=True)
            await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
            return
        rt["cancel_event"].set()
        await event.answer("🛑 Stopping broadcast immediately!", alert=True)
        return

    # ---- START / STOP AUTO ----
    if data == "toggle_run":
        if not u["running"]:
            if not rt.get("client") or not rt["client"].is_connected():
                await event.answer("Pehle Account Login karo!", alert=True)
                return
            if not (u.get("ad_text") or "").strip():
                await event.answer("Pehle Ad Message set karo!", alert=True)
                return
            u["running"] = True
            rt["next_run_ts"] = (
                calc_next_run(u, time.time()) if is_within_window(u) else next_window_open_ts(u)
            )
            save_db()
            await event.answer("✅ Auto-Sender START ho gaya!")
        else:
            u["running"] = False
            rt["next_run_ts"] = 0.0
            save_db()
            await event.answer("⏹ Auto-Sender STOP ho gaya!")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ---- INSTANT SEND (WITH LIVE PROGRESS + STOP BUTTON) ----
    if data == "instant_send":
        if rt["lock"].locked():
            await event.answer("Broadcast already chal raha hai!", alert=True)
            return
        if not rt.get("client") or not rt["client"].is_connected():
            await event.answer("Pehle Account Login karo!", alert=True)
            return
        if not (u.get("ad_text") or "").strip():
            await event.answer("Pehle Ad Message set karo!", alert=True)
            return
        await event.answer("🚀 Instant Send started!")
        status_msg = await event.respond(
            f"<b>🚀 Starting Broadcast...</b>\nTarget: <code>{esc(mode_display(u))}</code>\nGroups fetch ho rahe hain...",
            buttons=[[Button.inline("🛑 STOP BROADCAST NOW", b"stop_bc")]],
            parse_mode="html",
        )
        asyncio.create_task(instant_send_bg(uid, status_msg))
        return

    # ==================== MENU 1: AD & DM SETUP ====================
    if data == "menu_content":
        rt["state"] = None
        ad_st = "Set ✅" if (u.get("ad_text") or "").strip() else "Empty ❌"
        dm_st = "ON 🟢" if u["dm_reply_enabled"] else "OFF 🔴"
        pv_st = "ON" if u["link_preview"] else "OFF"
        btns = [
            [Button.inline("✏️ Edit Ad Message", b"edit_ad"), Button.inline("👁 Preview Ad", b"view_ad")],
            [Button.inline(f"🔗 Link Preview: {pv_st}", b"toggle_preview")],
            [Button.inline(f"💬 DM Reply: {dm_st}", b"dm_toggle"), Button.inline("✏️ Edit DM Text", b"dm_edit")],
            [Button.inline("👁 Preview DM", b"dm_preview"), Button.inline("🗑 Reset DM List", b"dm_reset")],
            [Button.inline("⬅️ Dashboard", b"home")],
        ]
        await safe_edit(
            event,
            f"<b>📝 Ad & DM Auto-Reply Setup</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Ad Message:</b> {ad_st}\n"
            f"<b>Link Preview:</b> <code>{pv_st}</code>\n"
            f"<b>One-Time DM Reply:</b> {dm_st}\n"
            f"<b>Unique Users Replied:</b> <code>{len(u['replied_users'])}</code>",
            buttons=btns,
        )
        return

    if data == "edit_ad":
        rt["state"] = "await_ad"
        await safe_edit(
            event,
            "<b>✏️ Apna Ad Message bhejo:</b>\nBold, Italic, Underline, Links, Spoiler, Quote sab exact same forward hoga.",
            buttons=cancel_btn("menu_content"),
        )
        return

    if data == "view_ad":
        if not (u.get("ad_text") or "").strip():
            await event.answer("Ad message khali hai!", alert=True)
            return
        await event.respond(u["ad_text"], parse_mode="html", link_preview=u["link_preview"])
        await event.answer("Ad Preview bhej diya.")
        return

    if data == "toggle_preview":
        u["link_preview"] = not u["link_preview"]
        save_db()
        await event.answer(f"Link Preview {'ON' if u['link_preview'] else 'OFF'}")
        event.data = b"menu_content"
        await callback_handler(event)
        return

    if data == "dm_toggle":
        u["dm_reply_enabled"] = not u["dm_reply_enabled"]
        save_db()
        await event.answer(f"DM Auto-Reply {'ON' if u['dm_reply_enabled'] else 'OFF'}")
        event.data = b"menu_content"
        await callback_handler(event)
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
        await event.answer("DM replied users list clear ho gayi!", alert=True)
        event.data = b"menu_content"
        await callback_handler(event)
        return

    # ==================== MENU 2: TARGETS & BLACKLIST ====================
    if data == "menu_target":
        rt["state"] = None
        m = u["mode"]
        b1 = ("✅ " if m == "all" else "") + "1. All Joined Groups"
        b2 = ("✅ " if m == "folder" else "") + f"2. Folder ({u['folder_name']})"
        b3 = ("✅ " if m == "links" else "") + f"3. Custom Links ({len(u['custom_links'])})"
        btns = [
            [Button.inline(b1, b"mode_all")],
            [Button.inline(b2, b"mode_folder"), Button.inline("✏️ Set Folder", b"edit_folder")],
            [Button.inline(b3, b"mode_links"), Button.inline("✏️ Set Links", b"edit_links")],
            [Button.inline("🔍 Scan Groups", b"scan_targets"), Button.inline("👁 View Links", b"view_links")],
            [Button.inline(f"🚫 Blacklist ({len(u['blacklist'])})", b"menu_blacklist"), Button.inline("⬅️ Dashboard", b"home")],
        ]
        await safe_edit(
            event,
            f"<b>🎯 Targets & Blacklist</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Active Mode:</b> <code>{esc(mode_display(u))}</code>\n"
            f"<b>Blacklisted Groups:</b> <code>{len(u['blacklist'])}</code>",
            buttons=btns,
        )
        return

    if data == "mode_all":
        u["mode"] = "all"
        save_db()
        await event.answer("Mode: All Joined Groups")
        event.data = b"menu_target"
        await callback_handler(event)
        return

    if data == "mode_folder":
        u["mode"] = "folder"
        save_db()
        await event.answer(f"Mode: Folder ({u['folder_name']})")
        event.data = b"menu_target"
        await callback_handler(event)
        return

    if data == "mode_links":
        u["mode"] = "links"
        save_db()
        await event.answer("Mode: Custom Links")
        event.data = b"menu_target"
        await callback_handler(event)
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
        lines = [f"{i+1}. {esc(name)} (<code>{gid}</code>)" for i, (gid, name, _) in enumerate(groups[:35])]
        extra = f"\n...aur {len(groups)-35} groups" if len(groups) > 35 else ""
        txt = f"<b>🔍 {len(groups)} Active Target Groups:</b>\n\n" + "\n".join(lines) + extra
        await safe_edit(event, txt[:4000], buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
        return

    if data == "menu_blacklist":
        rt["state"] = None
        ab = "ON 🟢" if u.get("auto_blacklist") else "OFF 🔴"
        btns = [
            [Button.inline("➕ Add Group ID to Skip", b"bl_add"), Button.inline("🗑 Clear Blacklist", b"bl_clear")],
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
            f"<i>Scan Groups se kisi bhi group ki ID copy karke yaha skip list me daal sakte ho.</i>",
            buttons=btns,
        )
        return

    if data == "bl_add":
        rt["state"] = "await_bl_add"
        await safe_edit(
            event,
            "<b>Jis group ko skip karna hai uski ID bhejo</b> (e.g. <code>-1001234567890</code>):\nMultiple IDs space dekar bhej sakte ho.",
            buttons=cancel_btn("menu_blacklist"),
        )
        return

    if data == "bl_clear":
        u["blacklist"] = []
        save_db()
        await event.answer("Blacklist clear ho gayi!", alert=True)
        event.data = b"menu_blacklist"
        await callback_handler(event)
        return

    if data == "bl_toggle_auto":
        u["auto_blacklist"] = not u.get("auto_blacklist", False)
        save_db()
        await event.answer(f"Auto-Skip Banned {'ON' if u['auto_blacklist'] else 'OFF'}")
        event.data = b"menu_blacklist"
        await callback_handler(event)
        return

    # ==================== MENU 3: TIMING, DELAY & LIVE WATCHER ====================
    if data == "menu_time":
        rt["state"] = None
        btns = [
            [Button.inline("⏱ Interval", b"sub_interval"), Button.inline("🕒 Active Window", b"sub_window")],
            [Button.inline("⚡ Delay & Jitter", b"sub_delay"), Button.inline("👁 Live Watcher", b"sub_watcher")],
            [Button.inline("⬅️ Dashboard", b"home")],
        ]
        await safe_edit(
            event,
            f"<b>⏱ Timing, Delay & Live Watcher</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Interval:</b> <code>{fmt_interval(u['interval_minutes'])}</code> (±{u['jitter_minutes']}m)\n"
            f"<b>Window:</b> <code>{schedule_display(u)}</code>\n"
            f"<b>Group Delay:</b> <code>{delay_display(u)}</code>\n"
            f"<b>Live Watcher:</b> <code>{watcher_display(u)}</code>\n"
            f"<b>Groups Waiting in Queue:</b> <code>{len(rt['watched'])}</code>",
            buttons=btns,
        )
        return

    # -- Sub: Interval --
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
        event.data = b"menu_time"
        await callback_handler(event)
        return

    if data == "custom_time":
        rt["state"] = "await_interval"
        await safe_edit(
            event,
            "<b>✏️ Custom Interval bhejo:</b>\nExamples: <code>2h</code>, <code>1.5h</code>, <code>45m</code>, <code>10m</code> (min 1m).",
            buttons=cancel_btn("sub_interval"),
        )
        return

    # -- Sub: Active Window --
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
        event.data = b"menu_time"
        await callback_handler(event)
        return

    if data == "win_custom":
        rt["state"] = "await_window"
        await safe_edit(
            event,
            "<b>🕒 Custom Window bhejo (24h IST):</b>\nExamples: <code>10:00-23:00</code> ya <code>22:00-05:00</code>",
            buttons=cancel_btn("sub_window"),
        )
        return

    # -- Sub: Delay & Jitter (0s ALLOWED!) --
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
        event.data = b"menu_time"
        await callback_handler(event)
        return

    if data == "edit_delay":
        rt["state"] = "await_delay"
        await safe_edit(
            event,
            f"<b>⚡ Min aur Max delay seconds me bhejo</b> (0 allowed!):\nExamples: <code>0 0</code>, <code>0 3</code>, <code>2 5</code>\nCurrent: <code>{u['min_delay']} {u['max_delay']}</code>",
            buttons=cancel_btn("sub_delay"),
        )
        return

    if data == "edit_jitter":
        rt["state"] = "await_jitter"
        await safe_edit(
            event,
            f"<b>🎲 Interval random gap (± minutes) bhejo:</b>\nExample: <code>15</code> (ya <code>0</code> exact timing ke liye)\nCurrent: <code>{u['jitter_minutes']}</code>",
            buttons=cancel_btn("sub_delay"),
        )
        return

    # -- Sub: Smart Live Watcher --
    if data == "sub_watcher":
        ntf = "ON 🟢" if u.get("watcher_notify", True) else "OFF 🔴"
        btns = [
            [Button.inline("❌ OFF", b"set_w_0"), Button.inline("Top 2", b"set_w_2"), Button.inline("Top 3 ✅", b"set_w_3"), Button.inline("Top 5", b"set_w_5")],
            [Button.inline("✏️ Custom Depth", b"edit_watcher"), Button.inline(f"🔔 Alerts: {ntf}", b"toggle_w_notify")],
            [Button.inline(f"👁 View Queue ({len(rt['watched'])})", b"view_watched"), Button.inline("🗑 Clear Queue", b"clear_watched")],
            [Button.inline("⬅️ Back", b"menu_time")],
        ]
        await safe_edit(
            event,
            f"<b>👁 Smart Anti-Duplicate Live Watcher</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Mode:</b> <code>{watcher_display(u)}</code>\n"
            f"<b>Notify on Auto-Send:</b> {ntf}\n"
            f"<b>Currently Monitoring:</b> <code>{len(rt['watched'])} groups</code>\n\n"
            f"<i>Kaise kaam karta hai: Agar group ke last 3 messages me tera message hai to skip hoke watch me chala jayega. Jaise hi dusre log bhejenge aur tera msg 4th pe aayega, bot turant bhej dega.</i>",
            buttons=btns,
        )
        return

    if data.startswith("set_w_"):
        depth = int(data.split("_")[-1])
        u["watcher_depth"] = depth
        if depth == 0:
            rt["watched"].clear()
        save_db()
        await event.answer(f"Watcher: {watcher_display(u)}")
        event.data = b"sub_watcher"
        await callback_handler(event)
        return

    if data == "edit_watcher":
        rt["state"] = "await_watcher"
        await safe_edit(
            event,
            "<b>👁 Kitne last messages check karne hain?</b> (0 = OFF, 1–15):\nExample: <code>3</code> bhejoge to last 3 msgs me hone pe skip hoga aur 4th pe aate hi send hoga.",
            buttons=cancel_btn("sub_watcher"),
        )
        return

    if data == "toggle_w_notify":
        u["watcher_notify"] = not u.get("watcher_notify", True)
        save_db()
        await event.answer(f"Watcher Alerts {'ON' if u['watcher_notify'] else 'OFF'}")
        event.data = b"sub_watcher"
        await callback_handler(event)
        return

    if data == "view_watched":
        if not rt["watched"]:
            await event.answer("Watch queue abhi khali hai!", alert=True)
            return
        lines = [
            f"{i+1}. {esc(info['name'])} (since {fmt_ist(info['added_ts'])})"
            for i, (_, info) in enumerate(list(rt["watched"].items())[:40])
        ]
        txt = f"<b>👁 Live Watched Groups ({len(rt['watched'])}):</b>\n\n" + "\n".join(lines)
        await safe_edit(event, txt[:4000], buttons=[[Button.inline("⬅️ Back", b"sub_watcher")]])
        return

    if data == "clear_watched":
        rt["watched"].clear()
        await event.answer("Watch queue clear ho gayi!", alert=True)
        event.data = b"sub_watcher"
        await callback_handler(event)
        return

    # ==================== MENU 4: STATS ====================
    if data == "my_stats":
        st = u["stats"]
        attempts = st["total_sent"] + st["total_failed"]
        rate = f"{(st['total_sent'] / attempts * 100):.1f}%" if attempts > 0 else "N/A"
        txt = (
            f"<b>📊 Live Performance Stats</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Total Broadcast Runs:</b> <code>{st['total_runs']}</code>\n"
            f"<b>Total Sent:</b> <code>{st['total_sent']}</code>  |  <b>Success Rate:</b> <code>{rate}</code>\n"
            f"<b>Watcher Instant Sends:</b> <code>{st['watcher_sent']}</code>\n"
            f"<b>Skipped (Already Top):</b> <code>{st['total_skipped']}</code>\n"
            f"<b>Total Failed:</b> <code>{st['total_failed']}</code>\n"
            f"<b>Active Watch Queue:</b> <code>{len(rt['watched'])} groups</code>\n"
            f"<b>DM Auto-Replies:</b> <code>{st['total_dm_replies']}</code> ({len(u['replied_users'])} unique)\n"
            f"<b>Last Broadcast:</b> {fmt_ist(st['last_run_ts'])}"
        )
        btns = [
            [Button.inline("📄 Last Report", b"last_report"), Button.inline("🗑 Reset Stats", b"reset_stats")],
            [Button.inline("🔄 Refresh", b"my_stats"), Button.inline("⬅️ Dashboard", b"home")],
        ]
        await safe_edit(event, txt, buttons=btns)
        return

    if data == "last_report":
        await safe_edit(
            event,
            u["stats"].get("last_report", "No report yet."),
            buttons=[[Button.inline("⬅️ Back to Stats", b"my_stats")]],
        )
        return

    if data == "reset_stats":
        u["stats"]["total_runs"] = 0
        u["stats"]["total_sent"] = 0
        u["stats"]["total_failed"] = 0
        u["stats"]["total_skipped"] = 0
        u["stats"]["watcher_sent"] = 0
        u["stats"]["total_dm_replies"] = 0
        save_db()
        await event.answer("Stats reset ho gaye!", alert=True)
        event.data = b"my_stats"
        await callback_handler(event)
        return

    # ==================== MENU 5: ACCOUNT & API ====================
    if data == "menu_account":
        rt["state"] = None
        btns = [
            [Button.inline("📲 Login / Setup API + Account", b"start_login")],
            [Button.inline("🔄 Reconnect Session", b"reconnect_acc"), Button.inline("🚪 Logout", b"logout_acc")],
            [Button.inline("⬅️ Dashboard", b"home")],
        ]
        api_set = str(u["api_id"]) if u.get("api_id") else "Not Set"
        await safe_edit(
            event,
            f"<b>🔑 Account & API Settings</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Account:</b> <code>{esc(u['account_name'])}</code>\n"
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
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "logout_acc":
        await disconnect_user_client(uid)
        u["session_string"] = ""
        u["api_id"] = 0
        u["api_hash"] = ""
        u["account_name"] = "Not Logged In"
        u["running"] = False
        rt["next_run_ts"] = 0.0
        save_db(immediate_cloud=True)
        await event.answer("Logged out & credentials cleared!", alert=True)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ==================== OWNER ADMIN PANEL ====================
    if data.startswith("adm") or data == "admin_panel":
        if uid != OWNER_ID:
            await event.answer("Owner Only!", alert=True)
            return

        if data == "admin_panel":
            rt["state"] = None
            await safe_edit(event, admin_panel_text(), buttons=admin_panel_buttons())
            return

        if data == "adm_add":
            rt["state"] = "adm_await_add"
            await safe_edit(
                event,
                "<b>➕ Jis user ko access dena hai uski Telegram ID bhejo:</b>\n(Multiple IDs space/newline se de sakte ho)",
                buttons=cancel_btn("admin_panel"),
            )
            return

        if data == "adm_rem":
            rt["state"] = "adm_await_rem"
            await safe_edit(
                event,
                "<b>➖ Jis user ka access hatana hai uski Telegram ID bhejo:</b>\n(Remove hote hi account disconnect & stop ho jayega)",
                buttons=cancel_btn("admin_panel"),
            )
            return

        if data == "adm_notice":
            rt["state"] = "adm_await_notice"
            await safe_edit(
                event,
                "<b>📢 Announcement bhejo</b> (saare authorized users ko forward hoga):",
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
                    f"   {conn} {esc(au['account_name'])} | {run} | 👁 {len(art['watched'])} | Sent: {au['stats']['total_sent']} (W:{au['stats']['watcher_sent']}) | DM: {au['stats']['total_dm_replies']}"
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
                art["watched"].clear()
                if au.get("running"):
                    au["running"] = False
                    art["next_run_ts"] = 0.0
                    count += 1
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
    if not state or (event.raw_text and event.raw_text.startswith("/start")):
        return

    u = get_user(uid)
    raw = (event.raw_text or "").strip()

    # 1. AD MESSAGE
    if state == "await_ad":
        if not raw:
            await event.respond("Khali text nahi chalega. Message bhejo:", buttons=cancel_btn("menu_content"))
            return
        u["ad_text"] = tg_html.unparse(event.raw_text, event.entities or [])
        rt["state"] = None
        save_db()
        await event.respond("✅ Ad Message exact formatting ke saath save ho gaya!")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 2. DM AUTO-REPLY TEXT
    if state == "await_dm_text":
        if not raw:
            await event.respond("Khali text nahi chalega:", buttons=cancel_btn("menu_content"))
            return
        u["dm_reply_text"] = tg_html.unparse(event.raw_text, event.entities or [])
        rt["state"] = None
        save_db()
        await event.respond("✅ DM Auto-Reply save ho gaya!")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 3. FOLDER NAME
    if state == "await_folder":
        u["folder_name"] = raw
        u["mode"] = "folder"
        rt["state"] = None
        save_db()
        await event.respond(f"✅ Folder set & activated: <code>{esc(raw)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 4. CUSTOM LINKS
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
        save_db()
        await event.respond(f"✅ <b>{len(u['custom_links'])}</b> links save & activate ho gaye!", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 5. BLACKLIST ADD
    if state == "await_bl_add":
        ids = [int(x) for x in re.findall(r"-?\d+", raw)]
        if not ids:
            await event.respond("Valid group ID bhejo (e.g. <code>-1001234567890</code>):", buttons=cancel_btn("menu_blacklist"), parse_mode="html")
            return
        for gid in ids:
            if gid not in u["blacklist"]:
                u["blacklist"].append(gid)
            rt["watched"].pop(gid, None)
        rt["state"] = None
        save_db()
        await event.respond(f"✅ {len(ids)} group ID blacklist me add ho gayi.")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 6. CUSTOM INTERVAL (min 1m)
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
        await event.respond(f"✅ Interval set: <code>{fmt_interval(mins)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 7. CUSTOM TIME WINDOW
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
        await event.respond(f"✅ Active Window set: <code>{schedule_display(u)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 8. PER-GROUP DELAY (0s ALLOWED)
    if state == "await_delay":
        parts = raw.split()
        if len(parts) == 1 and parts[0].isdigit():
            d1 = d2 = int(parts[0])
        elif len(parts) == 2 and all(p.isdigit() for p in parts):
            d1, d2 = int(parts[0]), int(parts[1])
        else:
            await event.respond("Example: <code>0 0</code> ya <code>0 5</code> ya <code>2 6</code>", buttons=cancel_btn("sub_delay"), parse_mode="html")
            return
        if d1 < 0 or d2 < d1:
            await event.respond("Min >= 0 aur Max >= Min hona chahiye.", buttons=cancel_btn("sub_delay"))
            return
        u["min_delay"] = d1
        u["max_delay"] = d2
        rt["state"] = None
        save_db()
        await event.respond(f"✅ Group delay set: <code>{delay_display(u)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 9. RANDOM JITTER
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
        await event.respond(f"✅ Interval jitter set: <code>±{j} min</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 10. WATCHER DEPTH
    if state == "await_watcher":
        if not raw.isdigit() or not (0 <= int(raw) <= 15):
            await event.respond("0 se 15 ke beech number bhejo (0 = OFF, 3 = Recommended):", buttons=cancel_btn("sub_watcher"))
            return
        d = int(raw)
        u["watcher_depth"] = d
        if d == 0:
            rt["watched"].clear()
        rt["state"] = None
        save_db()
        await event.respond(f"✅ Live Watcher set: <code>{watcher_display(u)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 11. LOGIN FLOW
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
            sess, api_id, api_hash = tc.session.save(), rt["temp"]["api_id"], rt["temp"]["api_hash"]
            await cleanup_temp_login(uid)
            u["api_id"], u["api_hash"], u["session_string"] = api_id, api_hash, sess
            rt["state"] = None
            await connect_user_client(uid)
            save_db(immediate_cloud=True)
            await event.respond("✅ <b>Login Successful!</b> Account, DM Reply & Live Watcher active ho gaye.", parse_mode="html")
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
            sess, api_id, api_hash = tc.session.save(), rt["temp"]["api_id"], rt["temp"]["api_hash"]
            await cleanup_temp_login(uid)
            u["api_id"], u["api_hash"], u["session_string"] = api_id, api_hash, sess
            rt["state"] = None
            await connect_user_client(uid)
            save_db(immediate_cloud=True)
            await event.respond("✅ <b>2FA Login Successful!</b>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        except PasswordHashInvalidError:
            await event.respond("2FA password galat hai. Dubara bhejo:", buttons=cancel_btn("menu_account"))
        except Exception as e:
            await cleanup_temp_login(uid)
            rt["state"] = None
            await event.respond(f"❌ 2FA Error: <code>{esc(e)}</code>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 12. OWNER ADMIN INPUTS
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
    return web.Response(text="Multi-User Bot Alive")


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
    if not BOT_API_ID or not BOT_API_HASH or not BOT_TOKEN or not OWNER_ID:
        raise ValueError("BOT_API_ID, BOT_API_HASH, BOT_TOKEN, aur OWNER_ID Env Vars set karo!")

    await start_web_server()
    load_db_local()
    await restore_db_from_telegram()
    load_db_local()

    await bot.start(bot_token=BOT_TOKEN)

    for uid in list(db["authorized_users"]):
        u = get_user(uid)
        if u.get("session_string") and u.get("api_id") and u.get("api_hash"):
            ok = await connect_user_client(uid)
            print(f"[Startup] User {uid} connected={ok}")

    asyncio.create_task(scheduler_loop())
    print("[Bot] Upgraded multi-user system started.")
    await bot.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())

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
# BOT_API_ID / BOT_API_HASH sirf main control bot ko boot karne ke liye hain.
# Har user apna khud ka API_ID aur API_HASH bot ke andar daal kar login karega.
BOT_API_ID = int(os.environ.get("BOT_API_ID", "0"))
BOT_API_HASH = os.environ.get("BOT_API_HASH", "")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "0"))
BACKUP_CHAT_ID = os.environ.get("BACKUP_CHAT_ID", "").strip()
PORT = int(os.environ.get("PORT", "10000"))

DB_FILE = "db.json"
IST = timezone(timedelta(hours=5, minutes=30))
MAX_REPLIED_STORE = 5000

# ==================== GLOBAL STATE ====================
bot = TelegramClient("bot_session", BOT_API_ID, BOT_API_HASH)
db = {"authorized_users": [], "users": {}, "backup_msg_id": 0}
runtime = {}  # uid(int) -> {client, lock, next_run_ts, state, temp}
backup_task: asyncio.Task | None = None
cloud_status = "Local Only (BACKUP_CHAT_ID not set)"


# ==================== DATA MODEL & HELPERS ====================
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


def default_user_data() -> dict:
    return {
        "api_id": 0,
        "api_hash": "",
        "session_string": "",
        "account_name": "Not Logged In",
        "mode": "all",  # all | folder | links
        "folder_name": "Sell",
        "custom_links": [],
        "ad_text": "",
        "link_preview": False,
        "running": False,
        "interval_minutes": 300,  # default 5 hours
        "jitter_minutes": 15,     # +/- 15 min random gap
        "min_delay": 15,
        "max_delay": 30,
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
            "total_dm_replies": 0,
            "last_run_ts": 0,
            "last_report": "Abhi tak koi broadcast nahi hua.",
        },
    }


def get_user(uid: int) -> dict:
    key = str(uid)
    if key not in db["users"]:
        db["users"][key] = default_user_data()
    else:
        base = default_user_data()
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
            "lock": asyncio.Lock(),
            "next_run_ts": 0.0,
            "state": None,
            "temp": {},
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
    # Overnight window (e.g., 22:00 to 06:00)
    return now_m >= start_m or now_m < end_m


def next_window_open_ts(u: dict, dt: datetime | None = None) -> float:
    dt = dt or now_ist()
    sh, sm = parse_hhmm(u["window_start"])
    start_dt = dt.replace(hour=sh, minute=sm, second=0, microsecond=0)
    if start_dt <= dt:
        start_dt += timedelta(days=1)
    # 1-5 min random offset taaki exact 09:00:00 pe robotic burst na ho
    return start_dt.timestamp() + random.randint(60, 300)


def calc_next_run(u: dict, base_ts: float) -> float:
    base_sec = int(u["interval_minutes"]) * 60
    jitter_sec = int(u.get("jitter_minutes", 15)) * 60
    if jitter_sec > 0:
        max_j = min(jitter_sec, max(60, base_sec // 3))
        offset = random.randint(-max_j, max_j)
    else:
        offset = 0
    candidate = base_ts + max(600, base_sec + offset)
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
            if is_within_window(u):
                rt["next_run_ts"] = now + random.randint(45, 120)
            else:
                rt["next_run_ts"] = next_window_open_ts(u)
        else:
            rt["next_run_ts"] = target
    else:
        if is_within_window(u):
            rt["next_run_ts"] = calc_next_run(u, now)
        else:
            rt["next_run_ts"] = next_window_open_ts(u)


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
        cloud_status = "Local Only (BACKUP_CHAT_ID not set)"
        return False

    base_url = f"https://api.telegram.org/bot{BOT_TOKEN}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{base_url}/getChat", params={"chat_id": BACKUP_CHAT_ID}, timeout=20
            ) as r:
                data = await r.json()
            if not data.get("ok"):
                cloud_status = f"Channel Error: {data.get('description', 'Unknown')[:35]}"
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
                cloud_status = "Restore Failed (getFile)"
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
                print("[Cloud DB] Restored successfully from Telegram Backup Channel.")
                return True
            cloud_status = "Connected (No valid backup)"
            return False
    except Exception as e:
        cloud_status = f"Restore Error ({type(e).__name__})"
        print(f"[Cloud DB Restore Error] {e}")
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
                f"#MULTIBOT_DB | Updated: {fmt_ist(time.time())} | Users: {len(db['authorized_users'])}",
            )
            with open(DB_FILE, "rb") as f:
                form.add_field(
                    "document", f.read(), filename="db.json", content_type="application/json"
                )
            async with session.post(f"{base_url}/sendDocument", data=form, timeout=30) as r:
                res = await r.json()
            if not res.get("ok"):
                cloud_status = f"Backup Err: {res.get('description', '')[:30]}"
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
        cloud_status = f"Backup Failed ({type(e).__name__})"
        print(f"[Cloud DB Backup Error] {e}")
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


# ==================== USERBOT CLIENT & ONE-TIME DM AUTO-REPLY ====================
async def disconnect_user_client(uid: int):
    rt = get_rt(uid)
    c = rt.get("client")
    if c:
        try:
            await c.disconnect()
        except Exception:
            pass
    rt["client"] = None


async def cleanup_temp_login(uid: int):
    rt = get_rt(uid)
    c = rt["temp"].get("client")
    if c:
        try:
            await c.disconnect()
        except Exception:
            pass
    rt["temp"] = {}


def attach_dm_autoreply_handler(uid: int, client: TelegramClient, me_id: int):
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

        # Strictly ONCE per user check
        replied = u.get("replied_users", [])
        if sender_id in replied:
            return

        try:
            sender = await event.get_sender()
            if getattr(sender, "bot", False) or getattr(sender, "deleted", False):
                return
        except Exception:
            return

        # Lock sender_id BEFORE sleeping so fast multi-messages don't trigger double reply
        replied.append(sender_id)
        if len(replied) > MAX_REPLIED_STORE:
            u["replied_users"] = replied[-MAX_REPLIED_STORE:]
        else:
            u["replied_users"] = replied
        save_db()

        try:
            await asyncio.sleep(random.uniform(2.0, 5.0))
            await event.reply(reply_text, parse_mode="html", link_preview=False)
            u["stats"]["total_dm_replies"] += 1
            save_db()
        except Exception as e:
            print(f"[DM Auto-Reply Error uid={uid}] {e}")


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
        attach_dm_autoreply_handler(uid, client, me.id)
        recalc_user_next_run(uid)
        return True
    except Exception as e:
        u["account_name"] = f"Error: {str(e)[:35]}"
        rt["client"] = None
        return False


# ==================== 3 TARGET MODES RESOLVER ====================
async def get_target_groups(uid: int, auto_join_invites: bool = False):
    u = get_user(uid)
    rt = get_rt(uid)
    client: TelegramClient | None = rt.get("client")

    if not client or not client.is_connected():
        ok = await connect_user_client(uid)
        if not ok:
            return None, "Telegram account login nahi hai. Pehle <b>Login / API</b> se connect karo."
        client = rt["client"]

    mode = u.get("mode", "all")

    # MODE 1: ALL JOINED GROUPS (Strictly Groups/Supergroups)
    if mode == "all":
        dialogs = await client.get_dialogs()
        matched = [(d.id, d.name, d.input_entity) for d in dialogs if d.is_group]
        return matched, None

    # MODE 2: SELECTED FOLDER (Strictly Groups in that Folder)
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
        }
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

    # MODE 3: CUSTOM GROUP LINKS / USERNAMES / IDs
    if mode == "links":
        links = u.get("custom_links") or []
        if not links:
            return None, "Custom Links list khali hai. Pehle <b>Target Mode → Set Links</b> me links add karo."

        matched = []
        seen = set()
        for raw_link in links:
            item = raw_link.strip()
            if not item:
                continue
            try:
                # Invite link check: t.me/+HASH or t.me/joinchat/HASH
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
                        if pid not in seen:
                            matched.append((pid, getattr(ent, "title", item), ent))
                            seen.add(pid)
                    continue

                # Numeric ID or @username or t.me/username
                if re.fullmatch(r"-?\d+", item):
                    target = int(item)
                else:
                    m_user = re.search(r"(?:t\.me|telegram\.me)/([A-Za-z0-9_]+)", item)
                    target = m_user.group(1) if m_user else item.lstrip("@")

                ent = await client.get_entity(target)
                if is_valid_group_entity(ent):
                    pid = utils.get_peer_id(ent)
                    if pid not in seen:
                        matched.append((pid, getattr(ent, "title", item), ent))
                        seen.add(pid)
            except Exception as e:
                print(f"[Link Resolve Fail uid={uid} link={item}] {e}")
                continue

        return matched, None

    return None, "Invalid target mode."


# ==================== BROADCAST ENGINE ====================
async def run_broadcast(uid: int, trigger_source="Auto") -> str:
    u = get_user(uid)
    rt = get_rt(uid)

    if rt["lock"].locked():
        return "Ek broadcast already chal raha hai, thoda wait karo."
    if not (u.get("ad_text") or "").strip():
        return "Ad message empty hai. Pehle <b>Edit Ad Msg</b> se message set karo."

    async with rt["lock"]:
        groups, err = await get_target_groups(uid, auto_join_invites=True)
        if err:
            return err
        if not groups:
            return "Target me koi valid group nahi mila."

        client: TelegramClient = rt["client"]
        random.shuffle(groups)

        sent = 0
        failed = 0
        stopped_early = None
        fail_notes = []

        for idx, (gid, name, entity) in enumerate(groups):
            if not is_authorized(uid) or not rt.get("client"):
                stopped_early = "Access revoked ya account disconnected."
                break

            try:
                await client.send_message(
                    entity,
                    u["ad_text"],
                    parse_mode="html",
                    link_preview=u.get("link_preview", False),
                )
                sent += 1
            except FloodWaitError as e:
                if e.seconds <= 60:
                    await asyncio.sleep(e.seconds + 2)
                    try:
                        await client.send_message(
                            entity,
                            u["ad_text"],
                            parse_mode="html",
                            link_preview=u.get("link_preview", False),
                        )
                        sent += 1
                    except Exception as retry_err:
                        failed += 1
                        fail_notes.append(f"{esc(name)}: {type(retry_err).__name__}")
                else:
                    stopped_early = f"FloodWait {e.seconds}s — safety ke liye baaki groups skip kiye."
                    break
            except PeerFloodError:
                u["running"] = False
                rt["next_run_ts"] = 0.0
                stopped_early = "PeerFloodError! Telegram ne spam flag kiya hai. Auto-Sender STOP kar diya gaya."
                break
            except (ChatWriteForbiddenError, UserBannedInChannelError, ChannelPrivateError) as e:
                failed += 1
                fail_notes.append(f"{esc(name)}: No permission/Banned ({type(e).__name__})")
            except SlowModeWaitError as e:
                failed += 1
                fail_notes.append(f"{esc(name)}: Slowmode ({e.seconds}s)")
            except Exception as e:
                failed += 1
                fail_notes.append(f"{esc(name)}: {type(e).__name__}")

            if idx < len(groups) - 1:
                delay = random.uniform(u["min_delay"], u["max_delay"])
                await asyncio.sleep(delay)

        ts = time.time()
        u["stats"]["total_runs"] += 1
        u["stats"]["total_sent"] += sent
        u["stats"]["total_failed"] += failed
        u["stats"]["last_run_ts"] = ts

        mode_label = {
            "all": "All Groups",
            "folder": f"Folder: {u['folder_name']}",
            "links": f"Custom Links ({len(u['custom_links'])})",
        }.get(u["mode"], u["mode"])

        summary = (
            f"<b>Broadcast Report ({esc(trigger_source)})</b>\n"
            f"Target: <code>{esc(mode_label)}</code>\n"
            f"Sent: <b>{sent}</b> | Failed: <b>{failed}</b> | Total: <b>{len(groups)}</b>\n"
            f"Time: {fmt_ist(ts)}"
        )
        if stopped_early:
            summary += f"\n\n<b>WARNING:</b> {esc(stopped_early)}"
        if fail_notes:
            summary += "\n\n<b>Failed Details:</b>\n" + "\n".join(f"- {x}" for x in fail_notes[:10])

        u["stats"]["last_report"] = summary
        save_db()
        return summary


async def instant_send_bg(uid: int):
    u = get_user(uid)
    rt = get_rt(uid)
    report = await run_broadcast(uid, trigger_source="Instant Button")
    if u.get("running"):
        rt["next_run_ts"] = calc_next_run(u, time.time())
    try:
        await bot.send_message(
            uid,
            report,
            buttons=[[Button.inline("⬅️ Control Panel", b"home")]],
            parse_mode="html",
        )
    except Exception as e:
        print(f"[Instant Report Send Error] {e}")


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
                        rep = await run_broadcast(target_uid, trigger_source="Auto-Scheduler")
                        tu = get_user(target_uid)
                        trt = get_rt(target_uid)
                        if tu.get("running"):
                            trt["next_run_ts"] = calc_next_run(tu, time.time())
                        else:
                            trt["next_run_ts"] = 0.0
                        try:
                            await bot.send_message(target_uid, rep, parse_mode="html")
                        except Exception:
                            pass

                    # Reserve next slot immediately so loop won't double-fire
                    rt["next_run_ts"] = calc_next_run(u, now)
                    asyncio.create_task(_fire())
        except Exception as e:
            print(f"[Scheduler Error] {e}")
        await asyncio.sleep(10)


# ==================== UI PANELS ====================
def mode_display(u: dict) -> str:
    m = u.get("mode", "all")
    if m == "all":
        return "All Joined Groups"
    if m == "folder":
        return f"Folder ({u.get('folder_name', 'Sell')})"
    return f"Custom Links ({len(u.get('custom_links', []))})"


def schedule_display(u: dict) -> str:
    if u.get("schedule_mode", "24h") == "24h":
        return "24/7 Active"
    return f"{u['window_start']} - {u['window_end']} IST"


def dashboard_text(uid: int) -> str:
    u = get_user(uid)
    rt = get_rt(uid)
    connected = bool(rt.get("client") and rt["client"].is_connected())
    acc_lbl = u["account_name"] if connected else f"{u['account_name']} (Offline)"
    status = "RUNNING" if u["running"] else "STOPPED"
    ad_status = "Set" if (u.get("ad_text") or "").strip() else "NOT SET"
    dm_status = "ON" if u.get("dm_reply_enabled") else "OFF"
    next_str = fmt_ist(rt["next_run_ts"]) if (u["running"] and rt["next_run_ts"]) else "Paused"

    return (
        f"<b>Auto-Broadcaster Control Panel</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Account:</b> {esc(acc_lbl)}\n"
        f"<b>Status:</b> <code>{status}</code>\n"
        f"<b>Target Mode:</b> <code>{esc(mode_display(u))}</code>\n"
        f"<b>Interval:</b> <code>{fmt_interval(u['interval_minutes'])}</code> (±{u['jitter_minutes']}m random)\n"
        f"<b>Group Delay:</b> <code>{u['min_delay']}s - {u['max_delay']}s</code>\n"
        f"<b>Active Time:</b> <code>{schedule_display(u)}</code>\n"
        f"<b>DM Auto-Reply:</b> <code>{dm_status}</code> ({len(u['replied_users'])} replied)\n"
        f"<b>Ad Message:</b> <code>{ad_status}</code>\n"
        f"<b>Next Run:</b> {next_str}"
    )


def dashboard_buttons(uid: int):
    u = get_user(uid)
    toggle_lbl = "⏹ Stop Auto" if u["running"] else "▶️ Start Auto"
    btns = [
        [Button.inline(toggle_lbl, b"toggle_run"), Button.inline("🚀 Instant Send", b"instant_send")],
        [Button.inline("✏️ Edit Ad Msg", b"edit_ad"), Button.inline("👁 Preview Ad", b"view_ad")],
        [Button.inline("🎯 Target Mode", b"menu_target"), Button.inline("🔍 Scan Targets", b"scan_targets")],
        [Button.inline("⏱ Time & Window", b"menu_time"), Button.inline("🛡 Delay & Jitter", b"menu_delay")],
        [Button.inline("💬 DM Auto-Reply", b"menu_dm"), Button.inline("📊 My Stats", b"my_stats")],
        [Button.inline("🔑 Login / API", b"menu_account"), Button.inline("🔄 Refresh", b"home")],
    ]
    # Admin button STRICTLY sirf OWNER_ID ko dikhega
    if uid == OWNER_ID:
        btns.append([Button.inline("👑 Owner Admin Panel", b"admin_panel")])
    return btns


def cancel_btn(back="home"):
    return [[Button.inline("❌ Cancel", back.encode())]]


def admin_panel_text() -> str:
    auth_ids = db["authorized_users"]
    logged_in = 0
    running_now = 0
    total_sent = 0
    total_failed = 0
    total_dm = 0

    for uid in auth_ids:
        u = get_user(uid)
        rt = get_rt(uid)
        if rt.get("client") and rt["client"].is_connected():
            logged_in += 1
        if u.get("running"):
            running_now += 1
        total_sent += u["stats"]["total_sent"]
        total_failed += u["stats"]["total_failed"]
        total_dm += u["stats"]["total_dm_replies"]

    return (
        f"<b>👑 Owner Admin Panel</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"<b>Authorized Users:</b> <code>{len(auth_ids)}</code>\n"
        f"<b>Connected Accounts:</b> <code>{logged_in}</code>\n"
        f"<b>Active Auto-Senders:</b> <code>{running_now}</code>\n"
        f"<b>Total Group Msgs Sent:</b> <code>{total_sent}</code> (Failed: {total_failed})\n"
        f"<b>Total DM Auto-Replies:</b> <code>{total_dm}</code>\n"
        f"<b>Cloud DB:</b> <code>{esc(cloud_status)}</code>"
    )


def admin_panel_buttons():
    return [
        [Button.inline("➕ Give Access", b"adm_add"), Button.inline("➖ Remove Access", b"adm_rem")],
        [Button.inline("👥 Active Users List", b"adm_list"), Button.inline("🛑 Stop All Bots", b"adm_stopall")],
        [Button.inline("💾 Backup DB Now", b"adm_backup"), Button.inline("🔄 Refresh", b"admin_panel")],
        [Button.inline("⬅️ Back to Panel", b"home")],
    ]


# ==================== COMMAND & CALLBACK HANDLERS ====================
@bot.on(events.NewMessage(pattern="^/start$"))
async def start_handler(event):
    if not event.is_private:
        return
    uid = event.sender_id
    if not is_authorized(uid):
        await event.respond(
            f"<b>Access Denied!</b>\nTumhe is bot ka access nahi mila hai.\n\nApni Telegram ID Owner ko bhejo:\n<code>{uid}</code>",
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

    # ---- HOME / REFRESH ----
    if data == "home":
        rt["state"] = None
        await cleanup_temp_login(uid)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ---- START / STOP AUTO ----
    if data == "toggle_run":
        if not u["running"]:
            if not rt.get("client") or not rt["client"].is_connected():
                await event.answer("Pehle Telegram Account login karo!", alert=True)
                return
            if not (u.get("ad_text") or "").strip():
                await event.answer("Pehle Ad Message set karo!", alert=True)
                return
            u["running"] = True
            rt["next_run_ts"] = (
                calc_next_run(u, time.time()) if is_within_window(u) else next_window_open_ts(u)
            )
            save_db()
            await event.answer("Auto-Sender START ho gaya!")
        else:
            u["running"] = False
            rt["next_run_ts"] = 0.0
            save_db()
            await event.answer("Auto-Sender STOP ho gaya!")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ---- INSTANT SEND ----
    if data == "instant_send":
        if rt["lock"].locked():
            await event.answer("Broadcast already chal raha hai!", alert=True)
            return
        if not rt.get("client") or not rt["client"].is_connected():
            await event.answer("Pehle Account login karo!", alert=True)
            return
        if not (u.get("ad_text") or "").strip():
            await event.answer("Pehle Ad Message set karo!", alert=True)
            return
        await event.answer("Instant Send start ho gaya!")
        await safe_edit(
            event,
            f"<b>Sending to {esc(mode_display(u))}...</b>\nRandom order + {u['min_delay']}s-{u['max_delay']}s delay ke saath chal raha hai. Complete hone par report aa jayegi.",
            buttons=[[Button.inline("⬅️ Back to Panel", b"home")]],
        )
        asyncio.create_task(instant_send_bg(uid))
        return

    # ---- AD MESSAGE ----
    if data == "edit_ad":
        rt["state"] = "await_ad"
        await safe_edit(
            event,
            "<b>Apna Ad Message bhejo:</b>\n\nJo bhi words <b>bold</b>, <i>italic</i>, <u>underline</u>, link, quote ya spoiler karoge, exact same-to-same forward hoga.",
            buttons=cancel_btn(),
        )
        return

    if data == "view_ad":
        if not (u.get("ad_text") or "").strip():
            await event.answer("Koi ad message set nahi hai!", alert=True)
            return
        await event.respond(u["ad_text"], parse_mode="html", link_preview=u["link_preview"])
        await event.answer("Preview bhej diya.")
        return

    # ---- TARGET MODE MENU (3 SYSTEMS) ----
    if data == "menu_target":
        m = u["mode"]
        b1 = ("✅ " if m == "all" else "") + "1. All Joined Groups"
        b2 = ("✅ " if m == "folder" else "") + f"2. Folder ({u['folder_name']})"
        b3 = ("✅ " if m == "links" else "") + f"3. Custom Links ({len(u['custom_links'])})"
        prev = f"🔗 Link Preview: {'ON' if u['link_preview'] else 'OFF'}"
        btns = [
            [Button.inline(b1, b"mode_all")],
            [Button.inline(b2, b"mode_folder"), Button.inline("✏️ Set Folder", b"edit_folder")],
            [Button.inline(b3, b"mode_links"), Button.inline("✏️ Set Links", b"edit_links")],
            [Button.inline("👁 View Links", b"view_links"), Button.inline(prev, b"toggle_preview")],
            [Button.inline("⬅️ Back", b"home")],
        ]
        await safe_edit(
            event,
            f"<b>🎯 Target System Select Karo</b>\nCurrent Mode: <code>{esc(mode_display(u))}</code>",
            buttons=btns,
        )
        return

    if data == "mode_all":
        u["mode"] = "all"
        save_db()
        await event.answer("Mode: All Joined Groups")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "mode_folder":
        u["mode"] = "folder"
        save_db()
        await event.answer(f"Mode: Folder ({u['folder_name']})")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "mode_links":
        u["mode"] = "links"
        save_db()
        await event.answer("Mode: Custom Links")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "edit_folder":
        rt["state"] = "await_folder"
        await safe_edit(
            event,
            f"<b>Folder Name bhejo</b> (Current: <code>{esc(u['folder_name'])}</code>):",
            buttons=cancel_btn("menu_target"),
        )
        return

    if data == "edit_links":
        rt["state"] = "await_links"
        await safe_edit(
            event,
            "<b>Group Links / Usernames / IDs bhejo</b> (har line me ek):\n\nExamples:\n<code>https://t.me/group1\n@group2\nhttps://t.me/+AbCdEfGh\n-1001234567890</code>\n\nList clear karne ke liye <code>CLEAR</code> likh kar bhejo.",
            buttons=cancel_btn("menu_target"),
        )
        return

    if data == "view_links":
        links = u.get("custom_links") or []
        if not links:
            await event.answer("Koi link saved nahi hai!", alert=True)
            return
        txt = "<b>Saved Custom Links:</b>\n\n" + "\n".join(
            f"{i+1}. <code>{esc(x)}</code>" for i, x in enumerate(links[:50])
        )
        await safe_edit(event, txt, buttons=[[Button.inline("⬅️ Back", b"menu_target")]])
        return

    if data == "toggle_preview":
        u["link_preview"] = not u["link_preview"]
        save_db()
        await event.answer(f"Link Preview {'ON' if u['link_preview'] else 'OFF'}")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "scan_targets":
        await event.answer("Scanning targets...")
        groups, err = await get_target_groups(uid, auto_join_invites=False)
        if err:
            await safe_edit(event, f"<b>Error:</b> {err}", buttons=[[Button.inline("⬅️ Back", b"home")]])
            return
        if not groups:
            await safe_edit(
                event,
                f"Target <b>{esc(mode_display(u))}</b> me koi valid group nahi mila.",
                buttons=[[Button.inline("⬅️ Back", b"home")]],
            )
            return
        lines = [f"{i+1}. {esc(name)}" for i, (_, name, _) in enumerate(groups[:45])]
        extra = f"\n...aur {len(groups)-45} groups" if len(groups) > 45 else ""
        text = f"<b>Target '{esc(mode_display(u))}' me {len(groups)} groups mile:</b>\n\n" + "\n".join(lines) + extra
        await safe_edit(event, text[:4000], buttons=[[Button.inline("⬅️ Back", b"home")]])
        return

    # ---- TIME INTERVAL & ACTIVE WINDOW MENU ----
    if data == "menu_time":
        btns = [
            [Button.inline("1 hr", b"set_t_60"), Button.inline("2 hr", b"set_t_120"), Button.inline("4 hr", b"set_t_240")],
            [Button.inline("5 hr", b"set_t_300"), Button.inline("6 hr", b"set_t_360"), Button.inline("12 hr", b"set_t_720")],
            [Button.inline("✏️ Custom Interval", b"custom_time")],
            [Button.inline("🌍 24/7 Active", b"win_24h"), Button.inline("☀️ Day (09-22)", b"win_day")],
            [Button.inline("🌙 Night (22-06)", b"win_night"), Button.inline("🕒 Custom Window", b"win_custom")],
            [Button.inline("⬅️ Back", b"home")],
        ]
        await safe_edit(
            event,
            f"<b>⏱ Time & Active Window Settings</b>\n"
            f"Interval: <code>{fmt_interval(u['interval_minutes'])}</code> (±{u['jitter_minutes']}m random)\n"
            f"Active Window: <code>{schedule_display(u)}</code>",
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
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "custom_time":
        rt["state"] = "await_interval"
        await safe_edit(
            event,
            "<b>Custom Interval bhejo:</b>\nExamples: <code>5h</code>, <code>3.5h</code>, <code>90m</code> (minimum 15m).",
            buttons=cancel_btn("menu_time"),
        )
        return

    if data == "win_24h":
        u["schedule_mode"] = "24h"
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time())
        save_db()
        await event.answer("24/7 Active set!")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "win_day":
        u["schedule_mode"] = "window"
        u["window_start"] = "09:00"
        u["window_end"] = "22:00"
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time()) if is_within_window(u) else next_window_open_ts(u)
        save_db()
        await event.answer("Daytime 09:00-22:00 IST set!")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "win_night":
        u["schedule_mode"] = "window"
        u["window_start"] = "22:00"
        u["window_end"] = "06:00"
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time()) if is_within_window(u) else next_window_open_ts(u)
        save_db()
        await event.answer("Night 22:00-06:00 IST set!")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "win_custom":
        rt["state"] = "await_window"
        await safe_edit(
            event,
            "<b>Active Time Window bhejo (24-hour IST format):</b>\n\nExamples:\n- Din ke liye: <code>10:00-21:30</code>\n- Raat ke liye: <code>22:00-05:00</code>",
            buttons=cancel_btn("menu_time"),
        )
        return

    # ---- DELAY & JITTER MENU ----
    if data == "menu_delay":
        btns = [
            [Button.inline("🛡 Set Group Delay (sec)", b"edit_delay")],
            [Button.inline("🎲 Set Random Interval Gap (±min)", b"edit_jitter")],
            [Button.inline("⬅️ Back", b"home")],
        ]
        await safe_edit(
            event,
            f"<b>🛡 Anti-Ban Randomization</b>\n\n"
            f"<b>Per-Group Random Delay:</b> <code>{u['min_delay']}s - {u['max_delay']}s</code>\n"
            f"<b>Random Interval Gap (Jitter):</b> <code>±{u['jitter_minutes']} min</code>\n\n"
            f"<i>Example: 5h interval + ±20m jitter = har baar 4h40m se 5h20m ke beech random time pe jayega.</i>",
            buttons=btns,
        )
        return

    if data == "edit_delay":
        rt["state"] = "await_delay"
        await safe_edit(
            event,
            f"<b>Min aur Max group delay seconds me bhejo</b> (space dekar):\nCurrent: <code>{u['min_delay']} {u['max_delay']}</code>\nRecommended for temp account: <code>15 30</code>",
            buttons=cancel_btn("menu_delay"),
        )
        return

    if data == "edit_jitter":
        rt["state"] = "await_jitter"
        await safe_edit(
            event,
            f"<b>Interval random gap (± minutes) bhejo:</b>\nCurrent: <code>{u['jitter_minutes']}</code>\nExample: <code>20</code> (matlab ±20 min random gap; <code>0</code> for exact).",
            buttons=cancel_btn("menu_delay"),
        )
        return

    # ---- DM AUTO-REPLY MENU ----
    if data == "menu_dm":
        st = "ON" if u["dm_reply_enabled"] else "OFF"
        t_lbl = "🔴 Turn OFF" if u["dm_reply_enabled"] else "🟢 Turn ON"
        btns = [
            [Button.inline(t_lbl, b"dm_toggle"), Button.inline("✏️ Edit Reply Text", b"dm_edit")],
            [Button.inline("👁 Preview Reply", b"dm_preview"), Button.inline("🗑 Reset Replied List", b"dm_reset")],
            [Button.inline("⬅️ Back", b"home")],
        ]
        await safe_edit(
            event,
            f"<b>💬 One-Time DM Auto-Reply</b>\n\n"
            f"<b>Status:</b> <code>{st}</code>\n"
            f"<b>Unique Users Replied:</b> <code>{len(u['replied_users'])}</code>\n"
            f"<b>Total Replies Sent:</b> <code>{u['stats']['total_dm_replies']}</code>\n\n"
            f"<i>Koi bhi is account pe DM karega to usko sirf 1 baar reply jayega.</i>",
            buttons=btns,
        )
        return

    if data == "dm_toggle":
        u["dm_reply_enabled"] = not u["dm_reply_enabled"]
        save_db()
        await event.answer(f"DM Auto-Reply {'ON' if u['dm_reply_enabled'] else 'OFF'}")
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    if data == "dm_edit":
        rt["state"] = "await_dm_text"
        await safe_edit(
            event,
            "<b>Apna DM Auto-Reply message bhejo</b> (Example: <code>Dm on @Heb47</code>):\nBold/italic/links sab preserve honge.",
            buttons=cancel_btn("menu_dm"),
        )
        return

    if data == "dm_preview":
        if not (u.get("dm_reply_text") or "").strip():
            await event.answer("Reply text khali hai!", alert=True)
            return
        await event.respond(u["dm_reply_text"], parse_mode="html", link_preview=False)
        await event.answer("Preview bhej diya.")
        return

    if data == "dm_reset":
        u["replied_users"] = []
        save_db()
        await event.answer("Replied users memory reset ho gayi!", alert=True)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ---- USER STATS ----
    if data == "my_stats":
        st = u["stats"]
        txt = (
            f"<b>📊 Tere Account Ke Stats</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Total Broadcast Runs:</b> <code>{st['total_runs']}</code>\n"
            f"<b>Total Group Msgs Sent:</b> <code>{st['total_sent']}</code>\n"
            f"<b>Total Failed:</b> <code>{st['total_failed']}</code>\n"
            f"<b>DM Auto-Replies Sent:</b> <code>{st['total_dm_replies']}</code>\n"
            f"<b>Unique DM Users Replied:</b> <code>{len(u['replied_users'])}</code>\n"
            f"<b>Last Broadcast:</b> {fmt_ist(st['last_run_ts'])}\n\n"
            f"<b>Last Report:</b>\n{st['last_report']}"
        )
        await safe_edit(event, txt[:4000], buttons=[[Button.inline("⬅️ Back", b"home")]])
        return

    # ---- ACCOUNT / API LOGIN ----
    if data == "menu_account":
        btns = [
            [Button.inline("📲 Login / Setup API + Account", b"start_login")],
            [Button.inline("🔄 Reconnect Session", b"reconnect_acc")],
            [Button.inline("🚪 Logout & Clear Credentials", b"logout_acc")],
            [Button.inline("⬅️ Back", b"home")],
        ]
        api_set = f"{u['api_id']}" if u.get("api_id") else "Not Set"
        await safe_edit(
            event,
            f"<b>🔑 Account & API Settings</b>\n"
            f"<b>Account:</b> <code>{esc(u['account_name'])}</code>\n"
            f"<b>Your API ID:</b> <code>{esc(api_set)}</code>",
            buttons=btns,
        )
        return

    if data == "start_login":
        await cleanup_temp_login(uid)
        rt["state"] = "await_api_id"
        await safe_edit(
            event,
            "<b>Step 1/4 — Apna Telegram API_ID bhejo:</b>\n(my.telegram.org se milta hai, sirf numbers hote hain)",
            buttons=cancel_btn("menu_account"),
        )
        return

    if data == "reconnect_acc":
        await event.answer("Reconnecting...")
        ok = await connect_user_client(uid)
        await event.answer("Connected!" if ok else "Connect nahi hua, dobara login karo.", alert=True)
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
        await event.answer("Account logged out & credentials cleared!", alert=True)
        await safe_edit(event, dashboard_text(uid), buttons=dashboard_buttons(uid))
        return

    # ==================== OWNER ADMIN PANEL (STRICT OWNER LOCK) ====================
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
                "<b>Jis user ko access dena hai uski numeric Telegram ID bhejo:</b>\n(Multiple IDs space ya new line me bhej sakte ho)",
                buttons=cancel_btn("admin_panel"),
            )
            return

        if data == "adm_rem":
            rt["state"] = "adm_await_rem"
            await safe_edit(
                event,
                "<b>Jis user ka access hatana hai uski numeric Telegram ID bhejo:</b>\n(Remove hote hi uska account disconnect + auto-sender band ho jayega)",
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
                tag = " (OWNER)" if aid == OWNER_ID else ""
                lines.append(
                    f"{idx}. <code>{aid}</code>{tag}\n"
                    f"   {conn} {esc(au['account_name'])} | {run} | Sent: {au['stats']['total_sent']} | DM: {au['stats']['total_dm_replies']}"
                )
            txt = f"<b>👥 Authorized Users ({len(lines)})</b>\n\n" + "\n".join(lines)
            await safe_edit(event, txt[:4000], buttons=[[Button.inline("⬅️ Admin Panel", b"admin_panel")]])
            return

        if data == "adm_stopall":
            count = 0
            for aid in db["authorized_users"]:
                au = get_user(aid)
                if au.get("running"):
                    au["running"] = False
                    get_rt(aid)["next_run_ts"] = 0.0
                    count += 1
            save_db(immediate_cloud=True)
            await event.answer(f"{count} active auto-senders STOP kar diye!", alert=True)
            await safe_edit(event, admin_panel_text(), buttons=admin_panel_buttons())
            return

        if data == "adm_backup":
            if not BACKUP_CHAT_ID:
                await event.answer("BACKUP_CHAT_ID env var set nahi hai!", alert=True)
                return
            await event.answer("Backing up DB...")
            ok = await backup_db_to_telegram()
            await event.answer("DB Backup Successful!" if ok else "Backup Failed!", alert=True)
            await safe_edit(event, admin_panel_text(), buttons=admin_panel_buttons())
            return


# ==================== TEXT INPUT STATE MACHINE ====================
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

    # 1. AD MESSAGE (EXACT FORMATTING)
    if state == "await_ad":
        if not raw:
            await event.respond("Khali message save nahi hoga. Text bhejo:", buttons=cancel_btn())
            return
        u["ad_text"] = tg_html.unparse(event.raw_text, event.entities or [])
        rt["state"] = None
        save_db()
        await event.respond("Ad Message exact formatting ke saath save ho gaya!", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 2. FOLDER NAME
    if state == "await_folder":
        u["folder_name"] = raw
        u["mode"] = "folder"
        rt["state"] = None
        save_db()
        await event.respond(f"Folder set & activated: <code>{esc(raw)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 3. CUSTOM LINKS
    if state == "await_links":
        if raw.upper() == "CLEAR":
            u["custom_links"] = []
            rt["state"] = None
            save_db()
            await event.respond("Custom links list clear ho gayi.")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
            return
        items = [x.strip() for x in re.split(r"[\n,\s]+", raw) if x.strip()]
        u["custom_links"] = list(dict.fromkeys(items))
        u["mode"] = "links"
        rt["state"] = None
        save_db()
        await event.respond(f"<b>{len(u['custom_links'])}</b> custom links save & activate ho gaye!", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 4. CUSTOM INTERVAL
    if state == "await_interval":
        m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([hmHM]?)", raw)
        if not m:
            await event.respond("Galat format. Example: <code>5h</code> ya <code>90m</code>", buttons=cancel_btn("menu_time"), parse_mode="html")
            return
        val = float(m.group(1))
        unit = m.group(2).lower()
        mins = int(round(val * 60)) if unit == "h" else int(round(val))
        if mins < 15:
            await event.respond("Minimum 15 minutes rakho warna ban ho jayega.", buttons=cancel_btn("menu_time"))
            return
        u["interval_minutes"] = mins
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time())
        rt["state"] = None
        save_db()
        await event.respond(f"Interval set: <code>{fmt_interval(mins)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 5. CUSTOM TIME WINDOW
    if state == "await_window":
        m = re.fullmatch(r"(\d{1,2}):(\d{2})\s*(?:-|to)\s*(\d{1,2}):(\d{2})", raw, re.IGNORECASE)
        if not m:
            await event.respond("Galat format. Example: <code>09:00-22:00</code> ya <code>22:00-06:00</code>", buttons=cancel_btn("menu_time"), parse_mode="html")
            return
        sh, sm, eh, em = map(int, m.groups())
        if not (0 <= sh <= 23 and 0 <= sm <= 59 and 0 <= eh <= 23 and 0 <= em <= 59) or (sh == eh and sm == em):
            await event.respond("Valid 24-hour time bhejo aur Start != End hona chahiye.", buttons=cancel_btn("menu_time"))
            return
        u["schedule_mode"] = "window"
        u["window_start"] = f"{sh:02d}:{sm:02d}"
        u["window_end"] = f"{eh:02d}:{em:02d}"
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time()) if is_within_window(u) else next_window_open_ts(u)
        rt["state"] = None
        save_db()
        await event.respond(f"Active Window set: <code>{schedule_display(u)}</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 6. PER-GROUP DELAY
    if state == "await_delay":
        parts = raw.split()
        if len(parts) != 2 or not all(p.isdigit() for p in parts):
            await event.respond("2 numbers bhejo space dekar. Example: <code>15 30</code>", buttons=cancel_btn("menu_delay"), parse_mode="html")
            return
        d1, d2 = int(parts[0]), int(parts[1])
        if d1 < 5 or d2 < d1:
            await event.respond("Min kam se kam 5s rakho aur Max >= Min hona chahiye.", buttons=cancel_btn("menu_delay"))
            return
        u["min_delay"] = d1
        u["max_delay"] = d2
        rt["state"] = None
        save_db()
        await event.respond(f"Group delay set: <code>{d1}s - {d2}s</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 7. INTERVAL RANDOM JITTER
    if state == "await_jitter":
        val_str = re.sub(r"[^0-9]", "", raw)
        if not val_str:
            await event.respond("Minutes me number bhejo. Example: <code>20</code>", buttons=cancel_btn("menu_delay"), parse_mode="html")
            return
        j = int(val_str)
        if j > 180:
            await event.respond("Max jitter 180 min tak rakho.", buttons=cancel_btn("menu_delay"))
            return
        u["jitter_minutes"] = j
        if u["running"]:
            rt["next_run_ts"] = calc_next_run(u, time.time())
        rt["state"] = None
        save_db()
        await event.respond(f"Random interval gap set: <code>±{j} min</code>", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 8. DM AUTO-REPLY TEXT
    if state == "await_dm_text":
        if not raw:
            await event.respond("Khali text nahi chalega. Reply bhejo:", buttons=cancel_btn("menu_dm"))
            return
        u["dm_reply_text"] = tg_html.unparse(event.raw_text, event.entities or [])
        rt["state"] = None
        save_db()
        await event.respond("DM Auto-Reply text save ho gaya!", parse_mode="html")
        await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 9. PER-USER LOGIN FLOW: API_ID -> API_HASH -> PHONE -> OTP -> 2FA
    if state == "await_api_id":
        if not raw.isdigit():
            await event.respond("API_ID sirf numbers me hota hai. Sahi API_ID bhejo:", buttons=cancel_btn("menu_account"))
            return
        rt["temp"]["api_id"] = int(raw)
        rt["state"] = "await_api_hash"
        await event.respond(
            "<b>Step 2/4 — Apna API_HASH bhejo:</b>",
            buttons=cancel_btn("menu_account"),
            parse_mode="html",
        )
        return

    if state == "await_api_hash":
        if len(raw) < 16:
            await event.respond("API_HASH galat lag raha hai. Dubara sahi bhejo:", buttons=cancel_btn("menu_account"))
            return
        rt["temp"]["api_hash"] = raw
        rt["state"] = "await_phone"
        await event.respond(
            "<b>Step 3/4 — Telegram Phone Number bhejo country code ke saath:</b>\nExample: <code>+919876543210</code>",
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
                "<b>Step 4/4 — OTP bhejo (SPACE daal kar!):</b>\nExample: agar OTP 12345 hai to <code>1 2 3 4 5</code> bhejo, warna Telegram expire kar dega.",
                buttons=cancel_btn("menu_account"),
                parse_mode="html",
            )
        except Exception as e:
            await cleanup_temp_login(uid)
            rt["state"] = None
            await event.respond(f"OTP Error (API ID/Hash ya number check karo): <code>{esc(e)}</code>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_otp":
        code = re.sub(r"\D", "", raw)
        tc = rt["temp"].get("client")
        try:
            await tc.sign_in(phone=rt["temp"]["phone"], code=code, phone_code_hash=rt["temp"]["hash"])
            sess = tc.session.save()
            api_id = rt["temp"]["api_id"]
            api_hash = rt["temp"]["api_hash"]
            await cleanup_temp_login(uid)
            u["api_id"] = api_id
            u["api_hash"] = api_hash
            u["session_string"] = sess
            rt["state"] = None
            await connect_user_client(uid)
            save_db(immediate_cloud=True)
            await event.respond("<b>Login Successful!</b> Tumhara account + DM Auto-Reply live ho gaya hai.", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        except SessionPasswordNeededError:
            rt["state"] = "await_2fa"
            await event.respond("<b>2-Step Verification Password bhejo:</b>", buttons=cancel_btn("menu_account"), parse_mode="html")
        except (PhoneCodeInvalidError, PhoneCodeExpiredError):
            await event.respond("OTP galat ya expire ho gaya. Space dekar dobara bhejo:", buttons=cancel_btn("menu_account"))
        except Exception as e:
            await cleanup_temp_login(uid)
            rt["state"] = None
            await event.respond(f"Login failed: <code>{esc(e)}</code>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    if state == "await_2fa":
        tc = rt["temp"].get("client")
        try:
            await tc.sign_in(password=raw)
            sess = tc.session.save()
            api_id = rt["temp"]["api_id"]
            api_hash = rt["temp"]["api_hash"]
            await cleanup_temp_login(uid)
            u["api_id"] = api_id
            u["api_hash"] = api_hash
            u["session_string"] = sess
            rt["state"] = None
            await connect_user_client(uid)
            save_db(immediate_cloud=True)
            await event.respond("<b>2FA Login Successful!</b> Account + DM Auto-Reply live ho gaya hai.", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        except PasswordHashInvalidError:
            await event.respond("2FA password galat hai. Sahi password bhejo:", buttons=cancel_btn("menu_account"))
        except Exception as e:
            await cleanup_temp_login(uid)
            rt["state"] = None
            await event.respond(f"2FA Error: <code>{esc(e)}</code>", parse_mode="html")
            await event.respond(dashboard_text(uid), buttons=dashboard_buttons(uid), parse_mode="html")
        return

    # 10. OWNER ADMIN INPUTS
    if state == "adm_await_add" and uid == OWNER_ID:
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
        await event.respond(
            f"Access granted to: <code>{', '.join(added) if added else 'Already authorized'}</code>",
            parse_mode="html",
        )
        await event.respond(admin_panel_text(), buttons=admin_panel_buttons(), parse_mode="html")
        return

    if state == "adm_await_rem" and uid == OWNER_ID:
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
        await event.respond(
            f"Access revoked & disconnected: <code>{', '.join(removed) if removed else 'Not found / Owner'}</code>",
            parse_mode="html",
        )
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

    # Restore all previously logged-in user sessions on startup
    for uid in list(db["authorized_users"]):
        u = get_user(uid)
        if u.get("session_string") and u.get("api_id") and u.get("api_hash"):
            ok = await connect_user_client(uid)
            print(f"[Startup] User {uid} connected={ok}")

    asyncio.create_task(scheduler_loop())
    print("[Bot] Multi-user system started successfully.")
    await bot.run_until_disconnected()


if __name__ == "__main__":
    asyncio.run(main())

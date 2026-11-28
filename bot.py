#!/usr/bin/env python3
"""
Railway Free-Plan Friendly Firebase Reward Monitor + Telegram Control Bot
"""

import os
import re
import sys
import json
import time
import html
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta

import requests
from requests.adapters import HTTPAdapter
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ContextTypes,
    filters,
)

# Force unbuffered UTF-8 output so Railway logs show crashes and progress immediately
os.environ.setdefault("PYTHONUNBUFFERED", "1")
if sys.stdout and hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", line_buffering=True)
if sys.stderr and hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", line_buffering=True)

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(threadName)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("firebase_monitor")

DATA_DIR = os.environ.get("DATA_DIR", os.getcwd())
os.makedirs(DATA_DIR, exist_ok=True)


def data_path(name: str) -> str:
    return os.path.join(DATA_DIR, name)


LINKS_FILE = data_path("link.txt")
HITS_FILE = data_path("reward_hits.json")

TG_BOT_TOKEN = os.environ.get(
    "TG_BOT_TOKEN", "9260807340:AAE2xLpmdCViusFu5Vz0tLcpmexpZpCVXFs"
).strip()
TG_CHAT_ID = os.environ.get("TG_CHAT_ID", "7137720562").strip()
ADMIN_IDS_RAW = os.environ.get("ADMIN_IDS", TG_CHAT_ID).strip()

# Tuned conservatively for Railway Free plan (512 MB RAM)
SCAN_WORKERS = max(1, min(int(os.environ.get("SCAN_WORKERS", "32")), 32))
MESSAGE_LIMIT = max(1, min(int(os.environ.get("MESSAGE_LIMIT", "5")), 100))
MAX_DEVICES_PER_DB = max(1, min(int(os.environ.get("MAX_DEVICES_PER_DB", "200")), 2000))
FB_TIMEOUT = float(os.environ.get("FB_TIMEOUT", "4.0"))
TG_TIMEOUT = float(os.environ.get("TG_TIMEOUT", "8.0"))
CYCLE_SLEEP_SECONDS = float(os.environ.get("CYCLE_SLEEP_SECONDS", "1.0"))
DELETE_REWARD_SMS = (
    os.environ.get("DELETE_REWARD_SMS", "true").strip().lower()
    in ("1", "true", "yes", "on")
)

REWARD_CODE_PATTERN = re.compile(
    r"^\s*Success!\s+Your\s+Reward\s+Code\s+is\s+([A-Z0-9]{6,24})\.\s*"
    r"Please\s+visit\s+https?://(?:www\.)?golddropwins\.com/?\s+to\s+redeem\s+your\s+reward\.\s*"
    r"Team\s+BigCity\s*$",
    re.IGNORECASE,
)

IST = timezone(timedelta(hours=5, minutes=30))

ADMIN_IDS = {
    int(x.strip())
    for x in re.split(r"[,\s]+", ADMIN_IDS_RAW)
    if x.strip().lstrip("-").isdigit()
}

state_lock = threading.Lock()
seen_lock = threading.Lock()
file_lock = threading.Lock()
seen_keys = set()

MONITOR_RUNNING = True
CURRENT_STATUS = "Starting"
START_TIME = time.monotonic()
ACTIVE_SCANNING_COUNT = 0
ACTIVE_TARGETS = []
TOTAL_SCANS_COMPLETED = 0
HOSTS_SCANNED_IN_CYCLE = 0
TOTAL_HOSTS_IN_CYCLE = 0
LAST_CYCLE_SECONDS = 0.0
TOTAL_HITS_FOUND = 0
TOTAL_DELETED = 0
LAST_ERROR = "None"
STOP_EVENT = threading.Event()

_thread_local = threading.local()


def record_error(context_msg: str, exc: Exception | None = None):
    detail = f"{context_msg}: {exc}" if exc else context_msg
    logger.error(detail)
    with state_lock:
        LAST_ERROR = detail[:240]


def get_fb_session() -> requests.Session:
    sess = getattr(_thread_local, "fb_session", None)
    if sess is None:
        sess = requests.Session()
        adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16, max_retries=0)
        sess.mount("https://", adapter)
        sess.mount("http://", adapter)
        _thread_local.fb_session = sess
    return sess


def get_tg_session() -> requests.Session:
    sess = getattr(_thread_local, "tg_session", None)
    if sess is None:
        sess = requests.Session()
        adapter = HTTPAdapter(pool_connections=4, pool_maxsize=4, max_retries=0)
        sess.mount("https://", adapter)
        sess.mount("http://", adapter)
        _thread_local.tg_session = sess
    return sess


def is_admin(user_id: int | None) -> bool:
    if not ADMIN_IDS:
        return True
    if user_id is None:
        return False
    return user_id in ADMIN_IDS


def format_duration(seconds: float) -> str:
    sec = max(0, int(seconds))
    days, rem = divmod(sec, 86400)
    hours, rem = divmod(rem, 3600)
    mins, secs = divmod(rem, 60)
    if days > 0:
        return f"{days}d {hours}h {mins}m {secs}s"
    if hours > 0:
        return f"{hours}h {mins}m {secs}s"
    if mins > 0:
        return f"{mins}m {secs}s"
    return f"{secs}s"


def normalize_firebase_url(line: str) -> str | None:
    item = str(line or "").strip()
    if not item:
        return None
    if item.upper().startswith("URL:"):
        item = item.split(":", 1)[1].strip()
    item = item.rstrip("/")
    if not item.startswith(("http://", "https://")):
        item = "https://" + item
    without_proto = item.split("://", 1)[1]
    if "." not in without_proto or " " in without_proto:
        return None
    return item


def parse_firebase_urls(raw_text: str) -> list[str]:
    found = []
    tokens = re.split(r"[\s,]+", str(raw_text or "").strip())
    for tok in tokens:
        url = normalize_firebase_url(tok)
        if url and url not in found:
            found.append(url)
    return found


def load_firebase_urls() -> list[str]:
    with file_lock:
        if not os.path.exists(LINKS_FILE):
            return []
        try:
            with open(LINKS_FILE, "r", encoding="utf-8", errors="replace") as f:
                return parse_firebase_urls(f.read())
        except Exception as e:
            record_error("Failed reading link.txt", e)
            return []


def add_firebase_urls(new_urls: list[str]) -> tuple[list[str], int]:
    with file_lock:
        existing = []
        if os.path.exists(LINKS_FILE):
            try:
                with open(LINKS_FILE, "r", encoding="utf-8", errors="replace") as f:
                    existing = parse_firebase_urls(f.read())
            except Exception as e:
                record_error("Failed loading existing link.txt", e)

        existing_set = set(existing)
        added = []
        for u in new_urls:
            if u not in existing_set:
                existing.append(u)
                existing_set.add(u)
                added.append(u)

        if added:
            try:
                with open(LINKS_FILE, "w", encoding="utf-8") as f:
                    f.write("\n".join(existing) + "\n")
            except Exception as e:
                record_error("Failed writing link.txt", e)
                return [], len(existing)
        return added, len(existing)


def message_text(msg: dict) -> str:
    return str(msg.get("message") or msg.get("body") or msg.get("text") or "").strip()


def message_sender(msg: dict) -> str:
    return str(msg.get("sender") or msg.get("from") or msg.get("address") or "").strip()


def extract_reward_code(msg) -> str | None:
    if not isinstance(msg, dict):
        return None
    text = message_text(msg)
    if not text:
        return None
    normalized = " ".join(text.splitlines()).strip()
    match = REWARD_CODE_PATTERN.match(normalized)
    if not match:
        return None
    return match.group(1).upper()


def send_alert_sync(db_url: str, device_id: str, msg_key: str, sender: str, reward_code: str, text: str) -> bool:
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        record_error("Missing TG_BOT_TOKEN or TG_CHAT_ID for alert")
        return False
    api_url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"
    body = (
        "🎁 <b>REWARD CODE FOUND</b>\n"
        f"🎟 Code: <code>{html.escape(reward_code)}</code>\n"
        f"🔗 Firebase: <code>{html.escape(db_url)}</code>\n"
        f"📟 Device: <code>{html.escape(str(device_id))}</code>\n"
        f"🔑 Key: <code>{html.escape(str(msg_key))}</code>\n"
        f"📨 Sender: <code>{html.escape(sender or 'unknown')}</code>\n"
        f"💬 <pre>{html.escape(text)}</pre>"
    )[:4000]
    try:
        r = get_tg_session().post(
            api_url,
            json={
                "chat_id": TG_CHAT_ID,
                "text": body,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=TG_TIMEOUT,
        )
        if r.status_code == 200 and bool(r.json().get("ok")):
            return True
        record_error(f"Telegram sendMessage non-OK ({r.status_code}): {r.text[:160]}")
        return False
    except Exception as e:
        record_error("Telegram sendMessage exception", e)
        return False


def delete_message_sync(db_url: str, device_id: str, msg_key: str) -> bool:
    url = f"{db_url.rstrip('/')}/messages/{device_id}/{msg_key}.json"
    try:
        r = get_fb_session().delete(url, timeout=FB_TIMEOUT)
        return r.status_code in (200, 204)
    except Exception as e:
        record_error(f"Failed deleting message {msg_key} on {db_url}", e)
        return False


def save_hit_sync(record: dict):
    with file_lock:
        try:
            existing = []
            if os.path.exists(HITS_FILE):
                with open(HITS_FILE, "r", encoding="utf-8") as f:
                    loaded = json.load(f)
                    if isinstance(loaded, list):
                        existing = loaded
            existing.append(record)
            with open(HITS_FILE, "w", encoding="utf-8") as f:
                json.dump(existing[-300:], f, indent=2, ensure_ascii=False)
        except Exception as e:
            record_error("Failed saving hit record", e)


def fetch_json_sync(url: str):
    try:
        r = get_fb_session().get(url, timeout=FB_TIMEOUT)
        if r.status_code == 200:
            return r.json()
        if r.status_code not in (401, 404):
            logger.debug("HTTP %s for %s", r.status_code, url)
    except Exception as e:
        logger.debug("Fetch error for %s: %s", url, e)
    return None


def scan_one_firebase(db_url: str):
    global ACTIVE_SCANNING_COUNT, ACTIVE_TARGETS, TOTAL_HITS_FOUND, TOTAL_DELETED, HOSTS_SCANNED_IN_CYCLE

    if not MONITOR_RUNNING or STOP_EVENT.is_set():
        return

    short_host = db_url.split("://", 1)[-1].split("/", 1)[0]
    with state_lock:
        ACTIVE_SCANNING_COUNT += 1
        ACTIVE_TARGETS.append(short_host)
        if len(ACTIVE_TARGETS) > 10:
            ACTIVE_TARGETS = ACTIVE_TARGETS[-10:]

    try:
        # Use shallow=true and limitToFirst to avoid downloading huge payloads into 512MB RAM
        clients = fetch_json_sync(f'{db_url}/clients.json?shallow=true&limitToFirst={MAX_DEVICES_PER_DB}')
        if isinstance(clients, dict) and clients:
            device_ids = [str(k) for k in clients.keys() if k][:MAX_DEVICES_PER_DB]
        else:
            msgs_root = fetch_json_sync(f'{db_url}/messages.json?shallow=true&limitToFirst={MAX_DEVICES_PER_DB}')
            device_ids = (
                [str(k) for k in msgs_root.keys() if k][:MAX_DEVICES_PER_DB]
                if isinstance(msgs_root, dict)
                else []
            )

        for dev_id in device_ids:
            if not MONITOR_RUNNING or STOP_EVENT.is_set():
                break
            msg_url = f'{db_url}/messages/{dev_id}.json?orderBy="$key"&limitToLast={MESSAGE_LIMIT}'
            msgs = fetch_json_sync(msg_url)
            if not isinstance(msgs, dict) or not msgs:
                continue

            for msg_key, msg in msgs.items():
                if not MONITOR_RUNNING or STOP_EVENT.is_set():
                    break
                if str(msg_key).lower().startswith("zz_"):
                    continue
                reward_code = extract_reward_code(msg)
                if not reward_code:
                    continue

                uid = f"{db_url}|{dev_id}|{msg_key}"
                with seen_lock:
                    if uid in seen_keys:
                        continue
                    seen_keys.add(uid)
                    if len(seen_keys) > 25000:
                        seen_keys.clear()
                        seen_keys.add(uid)

                text = message_text(msg)
                sender = message_sender(msg)
                logger.info("Reward code %s found on %s device %s", reward_code, short_host, dev_id)
                sent = send_alert_sync(db_url, dev_id, msg_key, sender, reward_code, text)
                deleted = False
                if sent and DELETE_REWARD_SMS:
                    deleted = delete_message_sync(db_url, dev_id, msg_key)

                with state_lock:
                    if sent:
                        TOTAL_HITS_FOUND += 1
                    if deleted:
                        TOTAL_DELETED += 1

                save_hit_sync({
                    "time": datetime.now(IST).isoformat(),
                    "firebase": db_url,
                    "device_id": str(dev_id),
                    "key": str(msg_key),
                    "sender": sender,
                    "reward_code": reward_code,
                    "message": text,
                    "telegram_sent": sent,
                    "deleted": deleted,
                })
    except Exception as e:
        record_error(f"Error scanning {short_host}", e)
    finally:
        with state_lock:
            HOSTS_SCANNED_IN_CYCLE += 1
            ACTIVE_SCANNING_COUNT = max(0, ACTIVE_SCANNING_COUNT - 1)
            if short_host in ACTIVE_TARGETS:
                ACTIVE_TARGETS.remove(short_host)


def monitor_worker_loop():
    global CURRENT_STATUS, TOTAL_SCANS_COMPLETED, LAST_CYCLE_SECONDS
    global ACTIVE_SCANNING_COUNT, ACTIVE_TARGETS, HOSTS_SCANNED_IN_CYCLE, TOTAL_HOSTS_IN_CYCLE

    logger.info("Monitor worker thread started (workers=%s, limit=%s)", SCAN_WORKERS, MESSAGE_LIMIT)

    while not STOP_EVENT.is_set():
        try:
            with state_lock:
                running = MONITOR_RUNNING

            if not running:
                with state_lock:
                    CURRENT_STATUS = "Paused / Stopped"
                    ACTIVE_SCANNING_COUNT = 0
                    ACTIVE_TARGETS = []
                STOP_EVENT.wait(0.5)
                continue

            urls = load_firebase_urls()
            if not urls:
                with state_lock:
                    CURRENT_STATUS = "Idle (No Firebase added)"
                    ACTIVE_SCANNING_COUNT = 0
                    ACTIVE_TARGETS = []
                    HOSTS_SCANNED_IN_CYCLE = 0
                    TOTAL_HOSTS_IN_CYCLE = 0
                STOP_EVENT.wait(1.0)
                continue

            with state_lock:
                CURRENT_STATUS = "Scanning"
                HOSTS_SCANNED_IN_CYCLE = 0
                TOTAL_HOSTS_IN_CYCLE = len(urls)

            cycle_start = time.monotonic()
            workers = min(SCAN_WORKERS, len(urls))
            with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="fb_scan") as pool:
                futures = [pool.submit(scan_one_firebase, u) for u in urls]
                for fut in as_completed(futures):
                    if STOP_EVENT.is_set() or not MONITOR_RUNNING:
                        break
                    try:
                        fut.result()
                    except Exception as e:
                        record_error("Worker future raised exception", e)

            elapsed = time.monotonic() - cycle_start
            with state_lock:
                TOTAL_SCANS_COMPLETED += 1
                LAST_CYCLE_SECONDS = elapsed
                completed_now = TOTAL_SCANS_COMPLETED

            logger.info("Completed cycle #%s across %s host(s) in %.2fs", completed_now, len(urls), elapsed)
            STOP_EVENT.wait(CYCLE_SLEEP_SECONDS)

        except Exception as e:
            record_error("Unhandled exception in monitor_worker_loop", e)
            STOP_EVENT.wait(2.0)


def build_status_text() -> str:
    urls = load_firebase_urls()
    with state_lock:
        uptime_sec = time.monotonic() - START_TIME
        scans_done = TOTAL_SCANS_COMPLETED
        last_sec = LAST_CYCLE_SECONDS
        now_scanning = ACTIVE_SCANNING_COUNT
        done_in_cycle = HOSTS_SCANNED_IN_CYCLE
        total_in_cycle = TOTAL_HOSTS_IN_CYCLE
        targets = list(ACTIVE_TARGETS)
        status_str = CURRENT_STATUS
        hits_cnt = TOTAL_HITS_FOUND
        del_cnt = TOTAL_DELETED
        last_err = LAST_ERROR

    target_preview = ", ".join(targets[:5]) if targets else "None right now"
    if len(targets) > 5:
        target_preview += f" (+{len(targets) - 5} more)"

    cycle_progress = f"{done_in_cycle}/{total_in_cycle}" if total_in_cycle > 0 else "0/0"

    return (
        "📡 <b>FIREBASE MONITOR LIVE STATUS</b>\n\n"
        f"• <b>Current status:</b> <code>{html.escape(status_str)}</code>\n"
        f"• <b>Uptime:</b> <code>{format_duration(uptime_sec)}</code> | "
        f"<b>Completed cycles:</b> <code>{scans_done}</code> (last <code>{last_sec:.2f}s</code>)\n"
        f"• <b>Current cycle progress:</b> <code>{cycle_progress}</code>\n"
        f"• <b>Total Firebase:</b> <code>{len(urls)}</code>\n"
        f"• <b>Now scanning:</b> <code>{now_scanning}</code> / <code>{min(SCAN_WORKERS, max(1, len(urls)))}</code> workers\n"
        f"• <b>Active targets:</b> <code>{html.escape(target_preview)}</code>\n"
        f"• <b>Alerts sent:</b> <code>{hits_cnt}</code> | <b>Deleted:</b> <code>{del_cnt}</code>\n"
        f"• <b>Last error:</b> <code>{html.escape(last_err)}</code>"
    )


def status_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🔄 Refresh Status", callback_data="refresh_status"),
            InlineKeyboardButton("⏸ Pause / ▶️ Resume", callback_data="toggle_monitor"),
        ]
    ])


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user if update else None
    msg_obj = update.message if update else None
    if not user or not msg_obj or not is_admin(user.id):
        return
    msg = (
        "🤖 <b>Firebase Reward Monitor Bot</b>\n\n"
        "• <code>/add &lt;url&gt;</code> — Add one Firebase URL\n"
        "• <code>/addlist &lt;urls&gt;</code> — Add multiple Firebase URLs\n"
        "• Send a <code>.txt</code> file — Bulk import Firebase URLs\n"
        "• <code>/status</code> — View live scanning status\n"
        "• <code>/pause</code> or <code>/resume</code> — Control monitor"
    )
    await msg_obj.reply_text(msg, parse_mode="HTML", reply_markup=status_keyboard())


async def cmd_add(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user if update else None
    msg_obj = update.message if update else None
    if not user or not msg_obj or not is_admin(user.id):
        return
    raw = " ".join(context.args or [])
    urls = parse_firebase_urls(raw)
    if not urls:
        await msg_obj.reply_text(
            "Usage: <code>/add https://example-rtdb.firebaseio.com</code>",
            parse_mode="HTML",
        )
        return
    added, total = add_firebase_urls(urls)
    await msg_obj.reply_text(
        f"✅ Added <code>{len(added)}</code> new Firebase URL(s).\n📊 Total Firebase: <code>{total}</code>",
        parse_mode="HTML",
        reply_markup=status_keyboard(),
    )


async def cmd_addlist(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user if update else None
    msg_obj = update.message if update else None
    if not user or not msg_obj or not is_admin(user.id):
        return
    raw = msg_obj.text.partition(" ")[2] if msg_obj.text else ""
    urls = parse_firebase_urls(raw)
    if not urls:
        await msg_obj.reply_text(
            "Send Firebase URLs after <code>/addlist</code> (one per line).",
            parse_mode="HTML",
        )
        return
    added, total = add_firebase_urls(urls)
    await msg_obj.reply_text(
        f"✅ Added <code>{len(added)}</code> new Firebase URL(s) (parsed <code>{len(urls)}</code>).\n📊 Total Firebase: <code>{total}</code>",
        parse_mode="HTML",
        reply_markup=status_keyboard(),
    )


async def handle_document(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user if update else None
    msg_obj = update.message if update else None
    if not user or not msg_obj or not is_admin(user.id):
        return
    doc = msg_obj.document
    if not doc or not (doc.file_name or "").lower().endswith(".txt"):
        await msg_obj.reply_text(
            "Please upload a <code>.txt</code> file containing Firebase URLs.",
            parse_mode="HTML",
        )
        return
    tg_file = await doc.get_file()
    content_bytes = await tg_file.download_as_bytearray()
    text = content_bytes.decode("utf-8", errors="replace")
    urls = parse_firebase_urls(text)
    added, total = add_firebase_urls(urls)
    await msg_obj.reply_text(
        f"📄 Imported from <code>{html.escape(doc.file_name)}</code>\n"
        f"✅ Added: <code>{len(added)}</code> new | 📊 Total Firebase: <code>{total}</code>",
        parse_mode="HTML",
        reply_markup=status_keyboard(),
    )


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user if update else None
    msg_obj = update.message if update else None
    if not user or not msg_obj or not is_admin(user.id):
        return
    await msg_obj.reply_text(build_status_text(), parse_mode="HTML", reply_markup=status_keyboard())


async def cmd_pause(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global MONITOR_RUNNING
    user = update.effective_user if update else None
    msg_obj = update.message if update else None
    if not user or not msg_obj or not is_admin(user.id):
        return
    with state_lock:
        MONITOR_RUNNING = False
    logger.info("Monitor paused by user %s", user.id)
    await msg_obj.reply_text("⏸ Monitor paused.", reply_markup=status_keyboard())


async def cmd_resume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global MONITOR_RUNNING
    user = update.effective_user if update else None
    msg_obj = update.message if update else None
    if not user or not msg_obj or not is_admin(user.id):
        return
    with state_lock:
        MONITOR_RUNNING = True
    logger.info("Monitor resumed by user %s", user.id)
    await msg_obj.reply_text("▶️ Monitor resumed.", reply_markup=status_keyboard())


async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    global MONITOR_RUNNING
    query = update.callback_query if update else None
    user = query.from_user if query else None
    if not query or not user or not is_admin(user.id):
        return
    await query.answer()

    if query.data == "toggle_monitor":
        with state_lock:
            MONITOR_RUNNING = not MONITOR_RUNNING
            now_running = MONITOR_RUNNING
        logger.info("Monitor toggled via button to running=%s by user %s", now_running, user.id)

    new_text = build_status_text()
    try:
        await query.edit_message_text(new_text, parse_mode="HTML", reply_markup=status_keyboard())
    except Exception as e:
        logger.debug("Callback edit skipped: %s", e)


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE):
    record_error("Telegram application error", context.error)


def main():
    if not TG_BOT_TOKEN:
        logger.critical("TG_BOT_TOKEN is missing or empty")
        raise RuntimeError("TG_BOT_TOKEN is required")

    logger.info("Starting Firebase Monitor Bot (DATA_DIR=%s)", DATA_DIR)

    scanner_thread = threading.Thread(
        target=monitor_worker_loop, name="monitor_loop", daemon=True
    )
    scanner_thread.start()

    app = (
        ApplicationBuilder()
        .token(TG_BOT_TOKEN)
        .connect_timeout(15.0)
        .read_timeout(20.0)
        .write_timeout(15.0)
        .build()
    )
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("add", cmd_add))
    app.add_handler(CommandHandler("addlist", cmd_addlist))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("pause", cmd_pause))
    app.add_handler(CommandHandler("resume", cmd_resume))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(filters.Document.ALL, handle_document))
    app.add_error_handler(on_error)

    try:
        app.run_polling(drop_pending_updates=True)
    except Exception as e:
        record_error("Fatal error in run_polling", e)
        raise
    finally:
        STOP_EVENT.set()
        logger.info("Bot shutdown complete")


if __name__ == "__main__":
    main()
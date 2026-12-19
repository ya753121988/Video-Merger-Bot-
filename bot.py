import os
import re
import ssl
import json
import uuid
import time
import inspect
import subprocess
import asyncio
import threading
import urllib.request
import urllib.error
from datetime import datetime
from http.server import HTTPServer, BaseHTTPRequestHandler

# হাই-স্পিড uvloop অটো সেটআপ (Linux/Render এ স্পিড বাড়ায়)
try:
    import uvloop
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
except ImportError:
    pass

try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

from pyrogram import Client, filters, idle
from pyrogram.types import Message, InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery
from pyrogram.errors import MessageNotModified, FloodWait

# হাই-স্পিড HTTP পিং এর জন্য aiohttp (না থাকলে urllib ব্যাকআপ কাজ করবে)
try:
    import aiohttp
    HAS_AIOHTTP = True
except ImportError:
    HAS_AIOHTTP = False

# হাই-স্পিড এনক্রিপশন চেক (tgcrypto থাকলে স্পিড ১০-২০ গুণ বাড়ে)
try:
    import tgcrypto
    HAS_TGCRYPTO = True
except ImportError:
    HAS_TGCRYPTO = False

# MongoDB ড্রাইভার (pymongo)
try:
    from pymongo import MongoClient
    HAS_PYMONGO = True
except ImportError:
    HAS_PYMONGO = False

# FFmpeg অটো-সেটআপ
try:
    import static_ffmpeg
    static_ffmpeg.add_paths()
except ImportError:
    pass


# --- আপনার ভেরিয়েবলসমূহ ---
API_ID = "19234664"
API_HASH = "29c2f3b3d115cf1b0231d816deb271f5"
BOT_TOKEN = "8876597863:AAHQWbuReCXrA3rgSECW4UZMtNs5-kP6JFY"
MONGO_URI = os.environ.get(
    "MONGO_URI",
    "mongodb+srv://mucomora_db_user:akash@cluster0.nlrztvp.mongodb.net/"
)
MONGO_DB_NAME = "video_merger_bot"
MAX_LIMIT = 2000 * 1024 * 1024  # ২জিবি লিমিট (বাইটসে)

# --- গ্লোবাল আপটাইম ও ইউজার স্টোরেজ ---
UPTIME_FILE = "uptime_urls.json"
SETTINGS_FILE = "user_settings.json"
UPTIME_INTERVAL = 10  # প্রতি ১০ সেকেন্ড পরপর অটো চেক

uptime_lock = threading.Lock()
settings_lock = threading.Lock()

uptime_urls = []
user_settings_cache = {}
user_uptime_input = set()
user_wm_input = set()

progress_last_update = {}
progress_in_flight = {}

if not os.path.exists("downloads"):
    os.makedirs("downloads")
if not os.path.exists("fonts"):
    os.makedirs("fonts")


# --- ডিফল্ট ইউজার সেটিংস ---
def default_user_settings(chat_id):
    return {
        "chat_id": chat_id,
        "filename": f"merged_{chat_id}.mp4",
        "resolution": "auto",        # auto, 360, 480, 720, 1080, 1440, 2160
        "fps": "auto",               # auto, 24, 30, 48, 60
        "quality": "balanced",       # ultra, high, balanced, compact
        "screen_mode": "fit",        # fit (Smart Orientation No-Crop), fill (Full Screen Crop)
        "watermark_text": "",
        "watermark_color": "rainbow",   # rainbow, gold, cyan, red, green, pink, white
        "watermark_anim": "slide_float", # slide_float, pulse, float, static
        "thumb_file_id": None,
    }


# --- MongoDB ও JSON হাইব্রিড স্টোরেজ ম্যানেজার ---
class DatabaseManager:
    def __init__(self):
        self.client = None
        self.db = None
        self.connected = False
        self._connect()

    def _connect(self):
        if not HAS_PYMONGO or not MONGO_URI:
            print("⚠️ pymongo ইনস্টল নেই, লোকাল JSON ব্যাকআপ মোডে চলছে।")
            return
        try:
            self.client = MongoClient(
                MONGO_URI,
                serverSelectionTimeoutMS=5000,
                connectTimeoutMS=5000,
                retryWrites=True,
            )
            self.client.admin.command("ping")
            self.db = self.client[MONGO_DB_NAME]
            self.connected = True
            print("✅ MongoDB সফলভাবে কানেক্ট হয়েছে!")
        except Exception as e:
            self.connected = False
            print(f"⚠️ MongoDB কানেকশন সমস্যা (JSON ব্যাকআপ সক্রিয়): {e}")

    def load_all_uptime(self):
        if self.connected:
            try:
                docs = list(self.db.uptime_urls.find({}, {"_id": 0}))
                if docs:
                    return docs
                # যদি MongoDB খালি থাকে এবং লোকাল JSON থাকে তবে মাইগ্রেট করবে
                if os.path.exists(UPTIME_FILE):
                    with open(UPTIME_FILE, "r", encoding="utf-8") as f:
                        local_data = json.load(f)
                        if isinstance(local_data, list) and local_data:
                            for item in local_data:
                                self.db.uptime_urls.update_one(
                                    {"id": item["id"]}, {"$set": item}, upsert=True
                                )
                            return local_data
                return []
            except Exception as e:
                print(f"⚠️ MongoDB load_all_uptime এরর: {e}")

        if os.path.exists(UPTIME_FILE):
            try:
                with open(UPTIME_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    if isinstance(data, list):
                        return data
            except Exception:
                pass
        return []

    def upsert_uptime(self, entry):
        if self.connected:
            try:
                self.db.uptime_urls.update_one(
                    {"id": entry["id"]}, {"$set": dict(entry)}, upsert=True
                )
            except Exception:
                pass

    def bulk_sync_uptime(self, entries):
        if self.connected and entries:
            try:
                from pymongo import UpdateOne
                ops = [
                    UpdateOne({"id": e["id"]}, {"$set": dict(e)}, upsert=True)
                    for e in entries
                ]
                if ops:
                    self.db.uptime_urls.bulk_write(ops, ordered=False)
            except Exception:
                pass

    def delete_uptime(self, item_id):
        if self.connected:
            try:
                self.db.uptime_urls.delete_one({"id": item_id})
            except Exception:
                pass

    def get_user_settings(self, chat_id):
        with settings_lock:
            if chat_id in user_settings_cache:
                return dict(user_settings_cache[chat_id])

        cfg = default_user_settings(chat_id)
        loaded = None
        if self.connected:
            try:
                doc = self.db.user_settings.find_one({"chat_id": chat_id}, {"_id": 0})
                if doc:
                    loaded = doc
            except Exception:
                pass

        if loaded is None and os.path.exists(SETTINGS_FILE):
            try:
                with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                    all_s = json.load(f)
                    if str(chat_id) in all_s:
                        loaded = all_s[str(chat_id)]
            except Exception:
                pass

        if loaded and isinstance(loaded, dict):
            cfg.update(loaded)

        with settings_lock:
            user_settings_cache[chat_id] = dict(cfg)
        return dict(cfg)

    def save_user_settings_sync(self, chat_id, cfg):
        if self.connected:
            try:
                self.db.user_settings.update_one(
                    {"chat_id": chat_id}, {"$set": dict(cfg)}, upsert=True
                )
                return
            except Exception:
                pass

        try:
            all_s = {}
            if os.path.exists(SETTINGS_FILE):
                with open(SETTINGS_FILE, "r", encoding="utf-8") as f:
                    all_s = json.load(f)
            all_s[str(chat_id)] = dict(cfg)
            with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
                json.dump(all_s, f, ensure_ascii=False, indent=2)
        except Exception:
            pass


db_manager = DatabaseManager()


def get_user_cfg(chat_id):
    return db_manager.get_user_settings(chat_id)


def update_user_cfg(chat_id, **kwargs):
    cfg = db_manager.get_user_settings(chat_id)
    cfg.update(kwargs)
    with settings_lock:
        user_settings_cache[chat_id] = dict(cfg)
    # ব্যাকগ্রাউন্ডে MongoDB সেভ (বটের স্পিড স্লো হবে না)
    threading.Thread(
        target=db_manager.save_user_settings_sync, args=(chat_id, dict(cfg)), daemon=True
    ).start()
    return cfg


def load_uptime_urls():
    global uptime_urls
    loaded = db_manager.load_all_uptime()
    with uptime_lock:
        uptime_urls = loaded


def save_uptime_urls():
    with uptime_lock:
        snapshot = [dict(x) for x in uptime_urls]
    db_manager.bulk_sync_uptime(snapshot)
    try:
        with open(UPTIME_FILE, "w", encoding="utf-8") as f:
            json.dump(snapshot, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


load_uptime_urls()


# --- Render হেলথ চেক ওয়েব সার্ভার ---
class HealthCheckHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"Bot is running!")

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()

    def log_message(self, format, *args):
        pass


def run_health_server():
    port = int(os.environ.get("PORT", 8080))
    while True:
        try:
            server = HTTPServer(("0.0.0.0", port), HealthCheckHandler)
            server.serve_forever()
        except Exception as e:
            print(f"⚠️ ওয়েব সার্ভার রিস্টার্ট হচ্ছে: {e}")
            time.sleep(3)


threading.Thread(target=run_health_server, daemon=True).start()


# --- হাই-স্পিড Pyrogram Client কনফিগারেশন ---
client_kwargs = {
    "api_id": API_ID,
    "api_hash": API_HASH,
    "bot_token": BOT_TOKEN,
    "workers": 64,
    "sleep_threshold": 60,
    "ipv6": False,
}

try:
    sig_params = inspect.signature(Client.__init__).parameters
    if "max_concurrent_transmissions" in sig_params:
        client_kwargs["max_concurrent_transmissions"] = 16
except Exception:
    pass

app = Client("video_merger_v6", **client_kwargs)

user_data = {}


def ensure_session_data(chat_id):
    cfg = get_user_cfg(chat_id)
    if chat_id not in user_data:
        local_thumb = f"downloads/thumb_{chat_id}.jpg"
        user_data[chat_id] = {
            "files": [],  # list of {"msg_id": int, "path": str, "size": int}
            "total_size": 0,
            "thumb": local_thumb if os.path.exists(local_thumb) else None,
            "filename": cfg.get("filename", f"merged_{chat_id}.mp4"),
        }
    else:
        user_data[chat_id]["filename"] = cfg.get("filename", user_data[chat_id].get("filename", f"merged_{chat_id}.mp4"))
    return user_data[chat_id], cfg


# --- ফন্ট ও ওয়াটারমার্ক হেল্পার ---
FONT_CACHE_PATH = None
HAS_DRAWTEXT = None


def check_ffmpeg_drawtext():
    global HAS_DRAWTEXT
    if HAS_DRAWTEXT is not None:
        return HAS_DRAWTEXT
    try:
        res = subprocess.run(["ffmpeg", "-hide_banner", "-filters"], capture_output=True, text=True)
        HAS_DRAWTEXT = "drawtext" in res.stdout
    except Exception:
        HAS_DRAWTEXT = False
    return HAS_DRAWTEXT


def ensure_font_file():
    global FONT_CACHE_PATH
    if FONT_CACHE_PATH and os.path.exists(FONT_CACHE_PATH):
        return FONT_CACHE_PATH

    candidates = [
        "fonts/DejaVuSans-Bold.ttf",
        "fonts/Roboto-Bold.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
        "/usr/share/fonts/truetype/freefont/FreeSansBold.ttf",
        "/usr/share/fonts/truetype/noto/NotoSans-Bold.ttf",
        "/usr/share/fonts/TTF/DejaVuSans-Bold.ttf",
        "C:/Windows/Fonts/arialbd.ttf",
        "C:/Windows/Fonts/segoeui.ttf",
    ]
    for p in candidates:
        if os.path.exists(p):
            FONT_CACHE_PATH = p
            return p

    # সিস্টেম ফন্ট ডিরেক্টরি স্ক্যান
    if os.path.exists("/usr/share/fonts"):
        for root, _, files in os.walk("/usr/share/fonts"):
            for fn in files:
                if fn.lower().endswith((".ttf", ".otf")):
                    if "bold" in fn.lower() or "sans" in fn.lower():
                        FONT_CACHE_PATH = os.path.join(root, fn)
                        return FONT_CACHE_PATH

    # কোনো ফন্ট না থাকলে অটো ডাউনলোড
    dl_font = "fonts/DejaVuSans-Bold.ttf"
    urls = [
        "https://github.com/dejavu-fonts/dejavu-fonts/raw/master/ttf/DejaVuSans-Bold.ttf",
        "https://raw.githubusercontent.com/googlefonts/roboto/main/src/hinted/Roboto-Bold.ttf",
    ]
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    for u in urls:
        try:
            req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=12, context=ctx) as resp:
                data = resp.read()
                if len(data) > 10000:
                    with open(dl_font, "wb") as f:
                        f.write(data)
                    FONT_CACHE_PATH = dl_font
                    return dl_font
        except Exception:
            continue

    return None


def escape_drawtext_value(text):
    text = text.replace("\\", "\\\\")
    text = text.replace("'", "\u2019")
    text = text.replace(":", "\\:")
    text = text.replace("%", "\\%")
    text = text.replace(",", "\\,")
    text = text.replace("[", "\\[").replace("]", "\\]")
    text = text.replace(";", "\\;")
    return text


def escape_font_path(path):
    p = path.replace("\\", "/")
    p = p.replace(":", "\\:")
    p = p.replace("'", "\\'")
    return p


def build_watermark_filter(in_label, out_label, cfg, out_w, out_h):
    wm_text = (cfg.get("watermark_text") or "").strip()
    if not wm_text or not check_ffmpeg_drawtext():
        return f"[{in_label}]null[{out_label}]"

    font_path = ensure_font_file()
    font_opt = f":fontfile='{escape_font_path(font_path)}'" if font_path else ""

    safe_text = escape_drawtext_value(wm_text)
    min_dim = min(out_w, out_h)
    fsize = max(18, int(min_dim * 0.042))
    pad_px = max(14, int(min_dim * 0.025))
    box_pad = max(6, int(fsize * 0.28))

    anim = cfg.get("watermark_anim", "slide_float")
    color_mode = cfg.get("watermark_color", "rainbow")

    if anim == "slide_float":
        x_expr = f"if(lt(t\\,1.2)\\,w-(tw+{pad_px})*(t/1.2)\\,w-tw-{pad_px}+4*sin(t*2.2))"
        y_expr = f"{pad_px}+3*cos(t*2.2)"
        alpha_expr = "0.80+0.20*sin(t*3.5)"
    elif anim == "pulse":
        x_expr = f"w-tw-{pad_px}"
        y_expr = f"{pad_px}"
        alpha_expr = "0.65+0.35*sin(t*4)"
    elif anim == "float":
        x_expr = f"w-tw-{pad_px}+6*sin(t*2.4)"
        y_expr = f"{pad_px}+4*cos(t*2.4)"
        alpha_expr = "0.94"
    else:  # static
        x_expr = f"w-tw-{pad_px}"
        y_expr = f"{pad_px}"
        alpha_expr = "0.95"

    color_map = {
        "gold": "#FFD700",
        "cyan": "#00F5FF",
        "red": "#FF3B3B",
        "green": "#00FF87",
        "pink": "#FF4DFF",
        "white": "#FFFFFF",
    }

    base_style = (
        f"text='{safe_text}'{font_opt}:"
        f"fontsize={fsize}:"
        f"x='{x_expr}':y='{y_expr}':"
        f"alpha='{alpha_expr}':"
        f"borderw=2:bordercolor=black@0.85:"
        f"shadowcolor=black@0.80:shadowx=2:shadowy=2:"
        f"box=1:boxcolor=black@0.45:boxborderw={box_pad}"
    )

    if color_mode == "rainbow":
        cycle_colors = [
            ("#00F5FF", "lt(mod(t\\,4)\\,1)"),
            ("#FFD700", "between(mod(t\\,4)\\,1\\,2)"),
            ("#FF2E93", "between(mod(t\\,4)\\,2\\,3)"),
            ("#00FF87", "gte(mod(t\\,4)\\,3)"),
        ]
        filters_chain = []
        for c_hex, en_expr in cycle_colors:
            filters_chain.append(
                f"drawtext={base_style}:fontcolor={c_hex}:enable='{en_expr}'"
            )
        return f"[{in_label}]" + ",".join(filters_chain) + f"[{out_label}]"
    else:
        hex_col = color_map.get(color_mode, "#FFD700")
        return f"[{in_label}]drawtext={base_style}:fontcolor={hex_col}[{out_label}]"


# --- URL পার্সিং ও পিং হেল্পার ফাংশন ---
def extract_valid_urls(text):
    tokens = re.split(r"[\s,\n]+", text.strip())
    found = []
    for tok in tokens:
        tok = tok.strip()
        if not tok:
            continue
        if not tok.startswith(("http://", "https://")):
            if "." in tok and not tok.startswith("/"):
                tok = "https://" + tok
            else:
                continue
        if re.match(r"^https?://[^\s/$.?#].[^\s]*$", tok, re.IGNORECASE):
            if tok not in found:
                found.append(tok)
    return found


def sync_ping_url(url, timeout=8):
    start = time.perf_counter()
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0 (compatible; AutoUptimeRobot/2.0)"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            code = resp.getcode()
            elapsed = int((time.perf_counter() - start) * 1000)
            return True, code, elapsed, "OK"
    except urllib.error.HTTPError as e:
        elapsed = int((time.perf_counter() - start) * 1000)
        is_up = e.code < 500
        return is_up, e.code, elapsed, f"HTTP {e.code}"
    except Exception as e:
        elapsed = int((time.perf_counter() - start) * 1000)
        return False, 0, elapsed, str(e)[:120]


async def async_ping_url(url, session=None):
    if HAS_AIOHTTP and session is not None:
        start = time.perf_counter()
        try:
            timeout = aiohttp.ClientTimeout(total=8)
            async with session.get(
                url,
                timeout=timeout,
                ssl=False,
                headers={"User-Agent": "Mozilla/5.0 (compatible; AutoUptimeRobot/2.0)"},
            ) as resp:
                code = resp.status
                elapsed = int((time.perf_counter() - start) * 1000)
                is_up = code < 500
                return is_up, code, elapsed, "OK" if is_up else f"HTTP {code}"
        except Exception as e:
            elapsed = int((time.perf_counter() - start) * 1000)
            return False, 0, elapsed, str(e)[:120]
    else:
        return await asyncio.to_thread(sync_ping_url, url)


async def check_single_entry(entry, session=None):
    is_up, code, ms, err = await async_ping_url(entry["url"], session=session)
    now_str = datetime.now().strftime("%d-%m-%Y %H:%M:%S")
    with uptime_lock:
        entry["total_checks"] = entry.get("total_checks", 0) + 1
        if is_up:
            entry["success_checks"] = entry.get("success_checks", 0) + 1
            entry["status"] = "UP"
            entry["last_error"] = "কোনো এরর নেই"
        else:
            entry["fail_checks"] = entry.get("fail_checks", 0) + 1
            entry["status"] = "DOWN"
            entry["last_error"] = err
        entry["status_code"] = code
        entry["response_ms"] = ms
        entry["last_checked"] = now_str


async def run_uptime_cycle(session=None):
    self_urls = []
    port = os.environ.get("PORT", "8080")
    self_urls.append(f"http://127.0.0.1:{port}/")
    for env_key in ("RENDER_EXTERNAL_URL", "APP_URL", "SELF_URL"):
        val = os.environ.get(env_key)
        if val:
            self_urls.append(val)

    for s_url in self_urls:
        try:
            await async_ping_url(s_url, session=session)
        except Exception:
            pass

    with uptime_lock:
        snapshot = list(uptime_urls)

    if snapshot:
        tasks = [check_single_entry(item, session=session) for item in snapshot]
        await asyncio.gather(*tasks, return_exceptions=True)
        save_uptime_urls()


def start_uptime_robot_thread():
    async def robot_loop():
        session = None
        if HAS_AIOHTTP:
            connector = aiohttp.TCPConnector(limit=100, ssl=False)
            session = aiohttp.ClientSession(connector=connector)
        try:
            while True:
                cycle_start = time.monotonic()
                try:
                    await run_uptime_cycle(session=session)
                except Exception as e:
                    print(f"⚠️ আপটাইম রোবট এরর: {e}")
                elapsed = time.monotonic() - cycle_start
                sleep_for = max(1.0, UPTIME_INTERVAL - elapsed)
                await asyncio.sleep(sleep_for)
        finally:
            if session is not None:
                await session.close()

    def thread_target():
        while True:
            new_loop = asyncio.new_event_loop()
            asyncio.set_event_loop(new_loop)
            try:
                new_loop.run_until_complete(robot_loop())
            except Exception as e:
                print(f"⚠️ আপটাইম থ্রেড রিস্টার্ট হচ্ছে: {e}")
                time.sleep(3)
            finally:
                try:
                    new_loop.close()
                except Exception:
                    pass

    threading.Thread(target=thread_target, daemon=True).start()


start_uptime_robot_thread()


# --- আপটাইম UI ও ডিটেইল হেল্পার ---
def build_uptime_main_panel():
    with uptime_lock:
        total = len(uptime_urls)
        up_count = sum(1 for u in uptime_urls if u.get("status") == "UP")
        down_count = sum(1 for u in uptime_urls if u.get("status") == "DOWN")
        checking_count = total - up_count - down_count

    text = (
        "🤖 **অটো আপটাইম রোবট কন্ট্রোল প্যানেল**\n\n"
        f"⏱ **চেকিং ইন্টারভাল:** প্রতি `{UPTIME_INTERVAL}` সেকেন্ড পরপর\n"
        f"🔗 **মোট যুক্ত লিংক:** `{total}` টি (আনলিমিটেড সাপোর্ট)\n"
        f"🟢 **অনলাইন (UP):** `{up_count}` টি\n"
        f"🔴 **অফলাইন (DOWN):** `{down_count}` টি\n"
        f"⏳ **চেকিং:** `{checking_count}` টি\n\n"
        "💡 **ব্যবহারবিধি:**\n"
        "• `/uptime https://example.com` লিখে সরাসরি আনলিমিটেড লিংক এড করুন।\n"
        "• `/detuptaime` দিয়ে সব লিংক সিলেক্ট করে ফুল লিংক, ডিটেইল ও ডিলিট করুন।"
    )
    buttons = InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ নতুন লিংক এড করুন", callback_data="up_add")],
        [InlineKeyboardButton("📋 লিংক সিলেক্ট, ডিটেইল ও ডিলিট", callback_data="up_list:0")],
        [InlineKeyboardButton("🔄 স্ট্যাটাস রিফ্রেশ করুন", callback_data="up_refresh")],
    ])
    return text, buttons


def build_uptime_list_panel(page=0, per_page=8):
    with uptime_lock:
        items = list(uptime_urls)

    total = len(items)
    if total == 0:
        text = (
            "📋 **আপটাইম লিংকের তালিকা খালি!**\n\n"
            "নতুন লিংক যোগ করতে নিচের বাটনে চাপুন অথবা `/uptime https://example.com` পাঠান।"
        )
        buttons = InlineKeyboardMarkup([
            [InlineKeyboardButton("➕ নতুন লিংক এড করুন", callback_data="up_add")],
            [InlineKeyboardButton("🔙 মূল মেনু", callback_data="up_home")],
        ])
        return text, buttons

    max_page = max(0, (total - 1) // per_page)
    page = max(0, min(page, max_page))
    start_idx = page * per_page
    end_idx = min(start_idx + per_page, total)

    text_lines = [
        f"📋 **আপটাইম মনিটরিং তালিকা (পেজ {page + 1}/{max_page + 1})**\n"
        f"মোট লিংক: `{total}` টি | প্রতি `{UPTIME_INTERVAL}` সেকেন্ডে অটো চেক হচ্ছে।\n\n"
        "👇 **বিস্তারিত, ফুল লিংক দেখতে ও ডিলিট করতে যেকোনো লিংক সিলেক্ট করুন:**"
    ]
    keyboard = []
    for idx in range(start_idx, end_idx):
        item = items[idx]
        st = item.get("status", "CHECKING")
        icon = "🟢" if st == "UP" else ("🔴" if st == "DOWN" else "⏳")
        ms = item.get("response_ms", 0)
        url_preview = item["url"].replace("https://", "").replace("http://", "")
        if len(url_preview) > 28:
            url_preview = url_preview[:25] + "..."
        btn_label = f"{idx + 1}. {icon} {url_preview} ({ms}ms)"
        keyboard.append([InlineKeyboardButton(btn_label, callback_data=f"up_view:{item['id']}:{page}")])

    nav_row = []
    if page > 0:
        nav_row.append(InlineKeyboardButton("⬅️ আগের পেজ", callback_data=f"up_list:{page - 1}"))
    if page < max_page:
        nav_row.append(InlineKeyboardButton("পরের পেজ ➡️", callback_data=f"up_list:{page + 1}"))
    if nav_row:
        keyboard.append(nav_row)

    keyboard.append([
        InlineKeyboardButton("➕ লিংক এড", callback_data="up_add"),
        InlineKeyboardButton("🔄 রিফ্রেশ", callback_data=f"up_list:{page}"),
    ])
    keyboard.append([InlineKeyboardButton("🔙 মূল মেনু", callback_data="up_home")])

    return "\n".join(text_lines), InlineKeyboardMarkup(keyboard)


def build_uptime_detail_panel(item_id, page=0):
    with uptime_lock:
        entry = next((u for u in uptime_urls if u["id"] == item_id), None)

    if not entry:
        return "❌ এই লিংকটি খুঁজে পাওয়া যায়নি বা ইতিমধ্যেই ডিলিট করা হয়েছে।", InlineKeyboardMarkup([
            [InlineKeyboardButton("🔙 তালিকায় ফিরুন", callback_data=f"up_list:{page}")]
        ])

    st = entry.get("status", "CHECKING")
    st_text = "🟢 অনলাইন (UP)" if st == "UP" else ("🔴 অফলাইন (DOWN)" if st == "DOWN" else "⏳ চেক হচ্ছে...")
    total_chk = entry.get("total_checks", 0)
    succ_chk = entry.get("success_checks", 0)
    fail_chk = entry.get("fail_checks", 0)
    uptime_pct = (succ_chk / total_chk * 100) if total_chk > 0 else 100.0

    text = (
        "🔍 **আপটাইম লিংকের সম্পূর্ণ ডিটেইলস**\n\n"
        f"🔗 **ফুল লিংক (Full URL):**\n`{entry['url']}`\n\n"
        f"📡 **বর্তমান স্ট্যাটাস:** {st_text}\n"
        f"🔢 **HTTP স্ট্যাটাস কোড:** `{entry.get('status_code', 0)}`\n"
        f"⚡ **রেসপন্স স্পিড:** `{entry.get('response_ms', 0)} ms`\n"
        f"📈 **আপটাইম হার:** `{uptime_pct:.2f}%`\n"
        f"📊 **চেক হিসাব:** মোট `{total_chk}` | সফল `{succ_chk}` | ব্যর্থ `{fail_chk}`\n"
        f"🕒 **সর্বশেষ চেক:** `{entry.get('last_checked', 'এখনো হয়নি')}`\n"
        f"📅 **যুক্ত করা হয়েছে:** `{entry.get('added_at', '-')}`\n"
        f"⚠️ **সর্বশেষ নোট:** `{entry.get('last_error', '-')}`"
    )
    buttons = InlineKeyboardMarkup([
        [InlineKeyboardButton("⚡ এখনই লাইভ চেক করুন", callback_data=f"up_ping:{item_id}:{page}")],
        [InlineKeyboardButton("🗑 এই লিংকটি ডিলিট করুন", callback_data=f"up_delask:{item_id}:{page}")],
        [InlineKeyboardButton("🔙 তালিকায় ফিরে যান", callback_data=f"up_list:{page}")],
    ])
    return text, buttons


# --- সেটিংস ও ওয়াটারমার্ক UI প্যানেল ---
RES_LABELS = {
    "auto": "অরিজিনাল (Auto)",
    "360": "360p",
    "480": "480p (SD)",
    "720": "720p (HD)",
    "1080": "1080p (Full HD)",
    "1440": "1440p (2K)",
    "2160": "2160p (4K)",
}

FPS_LABELS = {
    "auto": "অরিজিনাল (Auto)",
    "24": "24 FPS",
    "30": "30 FPS",
    "48": "48 FPS",
    "60": "60 FPS",
}

QUAL_SETTINGS = {
    "ultra": ("Ultra High (CRF 18)", "18", "veryfast"),
    "high": ("High (CRF 22)", "22", "veryfast"),
    "balanced": ("Balanced (CRF 25)", "25", "ultrafast"),
    "compact": ("Fast & Small (CRF 28)", "28", "ultrafast"),
}

COLOR_LABELS = {
    "rainbow": "🌈 রঙিন অটো-চেঞ্জ (Rainbow)",
    "gold": "🟡 গোল্ডেন (Gold)",
    "cyan": "🔵 নিয়ন সায়ান (Cyan)",
    "red": "🔴 রেড (Red)",
    "green": "🟢 নিয়ন গ্রিন (Green)",
    "pink": "🌸 পিংক (Pink)",
    "white": "⚪ হোয়াইট (White)",
}

ANIM_LABELS = {
    "slide_float": "✨ স্লাইড + ফ্লোট + পালস",
    "pulse": "💫 নিয়ন পালস গ্লো",
    "float": "🌊 ভাসমান (Floating)",
    "static": "📌 স্ট্যাটিক (Fixed)",
}


def build_settings_panel(chat_id):
    cfg = get_user_cfg(chat_id)
    res_txt = RES_LABELS.get(cfg.get("resolution", "auto"), "Auto")
    fps_txt = FPS_LABELS.get(cfg.get("fps", "auto"), "Auto")
    qual_txt = QUAL_SETTINGS.get(cfg.get("quality", "balanced"), QUAL_SETTINGS["balanced"])[0]
    mode_txt = "📐 Smart Fit (No Crop)" if cfg.get("screen_mode", "fit") == "fit" else "📺 Full Screen Fill (Crop)"
    wm_txt = cfg.get("watermark_text") or "❌ সেট করা নেই"

    text = (
        "⚙️ **ভিডিও কোয়ালিটি ও আউটপুট সেটিংস**\n\n"
        f"📐 **রেজুলেশন:** `{res_txt}`\n"
        f"🎞 **FPS (ফ্রেম রেট):** `{fps_txt}`\n"
        f"💎 **কোয়ালিটি:** `{qual_txt}`\n"
        f"🖥 **স্ক্রিন মোড:** `{mode_txt}`\n"
        f"🏷 **ব্র্যান্ড ওয়াটারমার্ক:** `{wm_txt}`\n"
        f"📁 **আউটপুট নাম:** `{cfg.get('filename')}`\n\n"
        "👇 নিচের বাটন থেকে যেকোনো অপশন পরিবর্তন করুন (MongoDB তে অটো সেভ হবে):"
    )
    buttons = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📐 রেজুলেশন", callback_data="cfg_res_menu"),
            InlineKeyboardButton("🎞 FPS", callback_data="cfg_fps_menu"),
        ],
        [
            InlineKeyboardButton("💎 কোয়ালিটি", callback_data="cfg_qual_menu"),
            InlineKeyboardButton("🖥 স্ক্রিন মোড", callback_data="cfg_mode_menu"),
        ],
        [InlineKeyboardButton("🏷 ব্র্যান্ড ওয়াটারমার্ক সেটিংস", callback_data="cfg_wm_menu")],
        [InlineKeyboardButton("✅ সম্পন্ন / বন্ধ করুন", callback_data="cfg_close")],
    ])
    return text, buttons


def build_watermark_panel(chat_id):
    cfg = get_user_cfg(chat_id)
    wm = cfg.get("watermark_text") or "❌ নেই"
    col = COLOR_LABELS.get(cfg.get("watermark_color", "rainbow"), "Rainbow")
    anim = ANIM_LABELS.get(cfg.get("watermark_anim", "slide_float"), "Slide + Float")

    text = (
        "🏷 **ব্র্যান্ড ওয়াটারমার্ক কন্ট্রোল (উপরে ডান কোনায়)**\n\n"
        f"✍️ **বর্তমান ব্র্যান্ড নাম:** `{wm}`\n"
        f"🎨 **কালার:** `{col}`\n"
        f"✨ **এনিমেশন:** `{anim}`\n\n"
        "💡 **কমান্ড:** `/addwatermark <নাম>` | `/delwatermark`"
    )
    buttons = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✍️ নাম এড / পরিবর্তন", callback_data="cfg_wm_set"),
            InlineKeyboardButton("🗑 ওয়াটারমার্ক ডিলিট", callback_data="cfg_wm_del"),
        ],
        [
            InlineKeyboardButton("🎨 কালার বাছাই", callback_data="cfg_wm_color_menu"),
            InlineKeyboardButton("✨ এনিমেশন বাছাই", callback_data="cfg_wm_anim_menu"),
        ],
        [InlineKeyboardButton("🔙 মূল সেটিংস", callback_data="cfg_main")],
    ])
    return text, buttons


# --- সময় ও ভিডিও মেটাডাটা ফাংশন ---
def format_time(seconds):
    try:
        seconds = max(0, int(seconds))
        m, s = divmod(seconds, 60)
        h, m = divmod(m, 60)
        if h > 0:
            return f"{h:02d}:{m:02d}:{s:02d}"
        return f"{m:02d}:{s:02d}"
    except Exception:
        return "00:00"


def parse_ffmpeg_time_to_sec(time_str):
    try:
        parts = time_str.strip().split(":")
        if len(parts) == 3:
            return float(parts[0]) * 3600 + float(parts[1]) * 60 + float(parts[2])
    except Exception:
        pass
    return None


def probe_video_info(file_path):
    info = {
        "duration": 10.0,
        "width": 1280,
        "height": 720,
        "fps": 30.0,
        "has_audio": False,
    }
    try:
        cmd = [
            "ffprobe", "-v", "error", "-print_format", "json",
            "-show_format", "-show_streams", file_path
        ]
        res = subprocess.run(cmd, capture_output=True, text=True)
        if res.returncode != 0 or not res.stdout.strip():
            return info

        data = json.loads(res.stdout)
        fmt = data.get("format", {})
        dur_val = fmt.get("duration")
        if dur_val and dur_val != "N/A":
            info["duration"] = max(0.5, float(dur_val))

        streams = data.get("streams", [])
        for st in streams:
            ctype = st.get("codec_type")
            if ctype == "video":
                w = int(st.get("width") or 1280)
                h = int(st.get("height") or 720)

                # রোটেশন মেটাডাটা চেক (মোবাইল পোর্ট্রেট ভিডিওর জন্য)
                rot = 0
                tags = st.get("tags") or {}
                if "rotate" in tags:
                    try:
                        rot = int(float(tags["rotate"]))
                    except Exception:
                        pass
                for sd in st.get("side_data_list") or []:
                    if "rotation" in sd:
                        try:
                            rot = int(float(sd["rotation"]))
                        except Exception:
                            pass

                if abs(rot) in (90, 270):
                    w, h = h, w

                info["width"] = max(2, (w // 2) * 2)
                info["height"] = max(2, (h // 2) * 2)

                # FPS হিসাব
                fr_str = st.get("avg_frame_rate") or st.get("r_frame_rate") or "30/1"
                if "/" in fr_str:
                    num, den = fr_str.split("/", 1)
                    if float(den) > 0:
                        fps_val = float(num) / float(den)
                        if 10 <= fps_val <= 120:
                            info["fps"] = round(fps_val, 2)
                elif fr_str.replace(".", "", 1).isdigit():
                    fps_val = float(fr_str)
                    if 10 <= fps_val <= 120:
                        info["fps"] = round(fps_val, 2)

                if info["duration"] <= 0.5 and st.get("duration"):
                    try:
                        info["duration"] = max(0.5, float(st["duration"]))
                    except Exception:
                        pass

            elif ctype == "audio":
                info["has_audio"] = True

    except Exception:
        pass
    return info


def get_video_duration(file_path):
    return max(1, int(probe_video_info(file_path)["duration"]))


def compute_target_geometry(video_infos, cfg):
    main_v = video_infos[0]
    mw, mh = main_v["width"], main_v["height"]

    res_choice = cfg.get("resolution", "auto")
    if res_choice == "auto":
        out_w, out_h = mw, mh
    else:
        target_short = int(res_choice)
        if mw >= mh:
            out_h = target_short
            out_w = int(round(mw * (target_short / max(1, mh))))
        else:
            out_w = target_short
            out_h = int(round(mh * (target_short / max(1, mw))))

    # libx264 এর জন্য জোড় সংখ্যা বাধ্যতামূলক
    out_w = max(2, (out_w + 1) // 2 * 2)
    out_h = max(2, (out_h + 1) // 2 * 2)

    fps_choice = cfg.get("fps", "auto")
    if fps_choice == "auto":
        out_fps = main_v.get("fps", 30.0)
        if out_fps < 15 or out_fps > 60:
            out_fps = 30
        else:
            out_fps = int(round(out_fps))
    else:
        out_fps = int(fps_choice)

    return out_w, out_h, out_fps


# --- হাই-স্পিড নন-ব্লকিং ডাউনলোড ও আপলোড প্রোগ্রেস বার ---
async def _safe_edit_progress(status_msg, text, msg_id):
    try:
        await status_msg.edit_text(text)
    except (MessageNotModified, FloodWait, Exception):
        pass
    finally:
        progress_in_flight[msg_id] = False


async def progress_bar(current, total, status_msg, start_time, action):
    now = time.time()
    msg_id = status_msg.id
    last_t = progress_last_update.get(msg_id, 0)

    is_done = current >= total
    if not is_done and ((now - last_t < 4.0) or progress_in_flight.get(msg_id, False)):
        return

    progress_last_update[msg_id] = now
    if is_done:
        progress_last_update.pop(msg_id, None)

    diff = max(0.001, now - start_time)
    total = max(1, total)
    percentage = min(100.0, current * 100 / total)
    speed = current / diff

    if speed >= 1024 * 1024:
        speed_text = f"{speed / (1024 * 1024):.2f} MB/s"
    else:
        speed_text = f"{speed / 1024:.2f} KB/s"

    eta_secs = (total - current) / max(1.0, speed) if not is_done else 0

    filled = int(percentage / 10)
    progress = "[{0}{1}]".format(
        "".join(["■" for _ in range(filled)]),
        "".join(["□" for _ in range(10 - filled)])
    )

    tmp = (
        f"**{action}**\n\n"
        f"{progress} {round(percentage, 1)}%\n"
        f"📊 সাইজ: {current / 1024 / 1024:.2f}MB / {total / 1024 / 1024:.2f}MB\n"
        f"🚀 স্পিড: {speed_text} | ⏳ বাকি: {format_time(eta_secs)}"
    )

    # ব্যাকগ্রাউন্ড টাস্কে এডিট করায় ডাউনলোড/আপলোড স্পিড ব্লক হবে না!
    progress_in_flight[msg_id] = True
    asyncio.create_task(_safe_edit_progress(status_msg, tmp, msg_id))


# --- স্টার্ট কমান্ড ---
@app.on_message(filters.command("start"))
async def start(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)
    user_wm_input.discard(chat_id)

    old_thumb = None
    if chat_id in user_data:
        for item in user_data[chat_id].get("files", []):
            path = item["path"] if isinstance(item, dict) else item
            if os.path.exists(path):
                try:
                    os.remove(path)
                except Exception:
                    pass
        t_path = user_data[chat_id].get("thumb")
        if t_path and os.path.exists(t_path):
            old_thumb = t_path

    cfg = get_user_cfg(chat_id)
    user_data[chat_id] = {
        "files": [],
        "total_size": 0,
        "thumb": old_thumb,
        "filename": cfg.get("filename", f"merged_{chat_id}.mp4"),
    }

    res_txt = RES_LABELS.get(cfg.get("resolution", "auto"), "Auto")
    fps_txt = FPS_LABELS.get(cfg.get("fps", "auto"), "Auto")
    wm_txt = cfg.get("watermark_text") or "নেই"
    db_status = "🟢 MongoDB Active" if db_manager.connected else "🟡 Local JSON"
    speed_engine = "⚡ Turbo (TgCrypto ON)" if HAS_TGCRYPTO else "⚠️ Standard (tgcrypto ইনস্টল করলে স্পিড ১০x বাড়বে)"

    welcome_text = (
        "👋 **হাই-স্পিড ভিডিও মার্জার বটে স্বাগতম!**\n\n"
        f"🗄 **ডাটাবেজ:** `{db_status}`\n"
        f"🚀 **স্পিড ইঞ্জিন:** `{speed_engine}`\n"
        f"📐 **সেটিংস:** `{res_txt}` | `{fps_txt}` | 🏷 ওয়াটারমার্ক: `{wm_txt}`\n\n"
        "🎬 **ব্যবহারবিধি:**\n"
        "১. আপনার ভিডিওগুলো একে একে (বা একসাথে ফরওয়ার্ড করে) পাঠান।\n"
        "২. (ঐচ্ছিক) যেকোনো **লোগো বা থাম্বেল ছবি** পাঠালে অটোমেটিক সেট হয়ে যাবে।\n"
        "৩. সব পাঠানো হলে **Done** লিখুন।\n"
        "৪. বট আপনার সেট করা **রেজুলেশন, FPS, কোয়ালিটি, ফুল স্ক্রিন ও অ্যানিমেটেড ব্র্যান্ড ওয়াটারমার্ক** সহ লাইভ প্রোগ্রেস দেখিয়ে মার্জ করে দেবে।\n\n"
        "⚙️ **সব কমান্ড:**\n"
        "🎛 `/settings` বা `/quality` - রেজুলেশন, FPS, কোয়ালিটি ও স্ক্রিন মোড সেট।\n"
        "🏷 `/watermark` - ওয়াটারমার্ক কন্ট্রোল (কালার ও এনিমেশন)।\n"
        "✍️ `/addwatermark <নাম>` - ব্র্যান্ডের নাম ওয়াটারমার্ক এড।\n"
        "🗑 `/delwatermark` - ওয়াটারমার্ক ডিলিট।\n"
        "✏️ `/setname <নাম>` - ফাইলের নাম পরিবর্তন।\n"
        "🖼 `/delthumb` - সেট করা থাম্বেল মুছে ফেলা।\n"
        "🤖 `/uptime` - আনলিমিটেড লিংক অটো আপটাইম রোবট (প্রতি ১০ সেকেন্ডে চেক)।\n"
        "🔍 `/detuptaime` - ফুল লিংক, ডিটেইলস দেখা ও নির্দিষ্ট লিংক ডিলিট।\n"
        "❌ `/cancel` - বর্তমান ভিডিও কিউ বাতিল।"
    )
    buttons = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("⚙️ কোয়ালিটি / রেজুলেশন / FPS", callback_data="cfg_main"),
            InlineKeyboardButton("🏷 ওয়াটারমার্ক", callback_data="cfg_wm_menu"),
        ]
    ])
    await message.reply_text(welcome_text, reply_markup=buttons)


# --- সেটিংস, রেজুলেশন, FPS ও ওয়াটারমার্ক কমান্ডসমূহ ---
@app.on_message(filters.command(["settings", "quality", "res", "fps"]))
async def settings_command(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)
    user_wm_input.discard(chat_id)
    cmd = message.command[0].lower()

    if cmd == "res":
        cfg = get_user_cfg(chat_id)
        kb = _build_res_keyboard(cfg.get("resolution", "auto"))
        await message.reply_text("📐 **আউটপুট ভিডিও রেজুলেশন সিলেক্ট করুন:**\n*(ভিডিও পোর্ট্রেট বা ল্যান্ডস্কেপ যেভাবে আছে, অটো সেভাবেই ফুল স্ক্রিন হবে)*", reply_markup=kb)
        return
    if cmd == "fps":
        cfg = get_user_cfg(chat_id)
        kb = _build_fps_keyboard(cfg.get("fps", "auto"))
        await message.reply_text("🎞 **আউটপুট FPS (ফ্রেম রেট) সিলেক্ট করুন:**", reply_markup=kb)
        return

    text, buttons = build_settings_panel(chat_id)
    await message.reply_text(text, reply_markup=buttons)


@app.on_message(filters.command(["watermark", "addwatermark", "setwatermark"]))
async def watermark_command(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)
    user_wm_input.discard(chat_id)

    if len(message.command) > 1:
        wm_text = message.text.split(None, 1)[1].strip()
        if len(wm_text) > 50:
            wm_text = wm_text[:50]
        update_user_cfg(chat_id, watermark_text=wm_text)
        text, buttons = build_watermark_panel(chat_id)
        await message.reply_text(
            f"✅ **ব্র্যান্ড ওয়াটারমার্ক সেট হয়েছে:** `{wm_text}`\n\n{text}",
            reply_markup=buttons
        )
    else:
        text, buttons = build_watermark_panel(chat_id)
        await message.reply_text(text, reply_markup=buttons)


@app.on_message(filters.command("delwatermark"))
async def delete_watermark_command(client, message):
    chat_id = message.chat.id
    user_wm_input.discard(chat_id)
    cfg = get_user_cfg(chat_id)
    if cfg.get("watermark_text"):
        update_user_cfg(chat_id, watermark_text="")
        await message.reply_text("🗑 **ব্র্যান্ড ওয়াটারমার্ক ডিলিট করা হয়েছে!** এখন থেকে ভিডিওতে কোনো ওয়াটারমার্ক আসবে না।")
    else:
        await message.reply_text("কোনো ব্র্যান্ড ওয়াটারমার্ক সেট করা নেই।")


def _build_res_keyboard(cur):
    items = [("auto", "অরিজিনাল (Auto)"), ("360", "360p"), ("480", "480p"), ("720", "720p HD"), ("1080", "1080p FHD"), ("1440", "2K (1440p)"), ("2160", "4K (2160p)")]
    rows = []
    row = []
    for key, label in items:
        mark = "✅ " if cur == key else ""
        row.append(InlineKeyboardButton(f"{mark}{label}", callback_data=f"cfg_res:{key}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton("🔙 মূল সেটিংস", callback_data="cfg_main")])
    return InlineKeyboardMarkup(rows)


def _build_fps_keyboard(cur):
    items = [("auto", "অরিজিনাল (Auto)"), ("24", "24 FPS"), ("30", "30 FPS"), ("48", "48 FPS"), ("60", "60 FPS")]
    rows = []
    row = []
    for key, label in items:
        mark = "✅ " if cur == key else ""
        row.append(InlineKeyboardButton(f"{mark}{label}", callback_data=f"cfg_fps:{key}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton("🔙 মূল সেটিংস", callback_data="cfg_main")])
    return InlineKeyboardMarkup(rows)


def _build_qual_keyboard(cur):
    rows = []
    for key, (label, _, _) in QUAL_SETTINGS.items():
        mark = "✅ " if cur == key else ""
        rows.append([InlineKeyboardButton(f"{mark}{label}", callback_data=f"cfg_qual:{key}")])
    rows.append([InlineKeyboardButton("🔙 মূল সেটিংস", callback_data="cfg_main")])
    return InlineKeyboardMarkup(rows)


def _build_mode_keyboard(cur):
    items = [
        ("fit", "📐 Smart Fit (কোনো অংশ কাটবে না, সঠিক রেশিও)"),
        ("fill", "📺 Full Screen Fill (পুরো স্ক্রিন জুড়ে, কালো দাগহীন)"),
    ]
    rows = []
    for key, label in items:
        mark = "✅ " if cur == key else ""
        rows.append([InlineKeyboardButton(f"{mark}{label}", callback_data=f"cfg_mode:{key}")])
    rows.append([InlineKeyboardButton("🔙 মূল সেটিংস", callback_data="cfg_main")])
    return InlineKeyboardMarkup(rows)


def _build_wm_color_keyboard(cur):
    rows = []
    for key, label in COLOR_LABELS.items():
        mark = "✅ " if cur == key else ""
        rows.append([InlineKeyboardButton(f"{mark}{label}", callback_data=f"cfg_wm_color:{key}")])
    rows.append([InlineKeyboardButton("🔙 ওয়াটারমার্ক মেনু", callback_data="cfg_wm_menu")])
    return InlineKeyboardMarkup(rows)


def _build_wm_anim_keyboard(cur):
    rows = []
    for key, label in ANIM_LABELS.items():
        mark = "✅ " if cur == key else ""
        rows.append([InlineKeyboardButton(f"{mark}{label}", callback_data=f"cfg_wm_anim:{key}")])
    rows.append([InlineKeyboardButton("🔙 ওয়াটারমার্ক মেনু", callback_data="cfg_wm_menu")])
    return InlineKeyboardMarkup(rows)


@app.on_callback_query(filters.regex("^cfg_"))
async def handle_config_callbacks(client, callback_query: CallbackQuery):
    data = callback_query.data
    chat_id = callback_query.message.chat.id

    try:
        if data == "cfg_close":
            user_wm_input.discard(chat_id)
            await callback_query.message.delete()
            await callback_query.answer()
            return

        if data == "cfg_main":
            user_wm_input.discard(chat_id)
            text, buttons = build_settings_panel(chat_id)
            await callback_query.message.edit_text(text, reply_markup=buttons)
            await callback_query.answer()

        elif data == "cfg_res_menu":
            cfg = get_user_cfg(chat_id)
            await callback_query.message.edit_text(
                "📐 **আউটপুট রেজুলেশন সিলেক্ট করুন:**\n"
                "*(অরিজিনাল ভিডিওর পোর্ট্রেট/ল্যান্ডস্কেপ অরিয়েন্টেশন অটো ঠিক থাকবে)*",
                reply_markup=_build_res_keyboard(cfg.get("resolution", "auto"))
            )
            await callback_query.answer()

        elif data.startswith("cfg_res:"):
            val = data.split(":", 1)[1]
            update_user_cfg(chat_id, resolution=val)
            await callback_query.answer(f"✅ রেজুলেশন সেট: {RES_LABELS.get(val, val)}")
            text, buttons = build_settings_panel(chat_id)
            await callback_query.message.edit_text(text, reply_markup=buttons)

        elif data == "cfg_fps_menu":
            cfg = get_user_cfg(chat_id)
            await callback_query.message.edit_text(
                "🎞 **ভিডিও FPS (Frame Rate) সিলেক্ট করুন:**",
                reply_markup=_build_fps_keyboard(cfg.get("fps", "auto"))
            )
            await callback_query.answer()

        elif data.startswith("cfg_fps:"):
            val = data.split(":", 1)[1]
            update_user_cfg(chat_id, fps=val)
            await callback_query.answer(f"✅ FPS সেট: {FPS_LABELS.get(val, val)}")
            text, buttons = build_settings_panel(chat_id)
            await callback_query.message.edit_text(text, reply_markup=buttons)

        elif data == "cfg_qual_menu":
            cfg = get_user_cfg(chat_id)
            await callback_query.message.edit_text(
                "💎 **ভিডিও এনকোডিং কোয়ালিটি সিলেক্ট করুন:**",
                reply_markup=_build_qual_keyboard(cfg.get("quality", "balanced"))
            )
            await callback_query.answer()

        elif data.startswith("cfg_qual:"):
            val = data.split(":", 1)[1]
            update_user_cfg(chat_id, quality=val)
            await callback_query.answer(f"✅ কোয়ালিটি সেট: {QUAL_SETTINGS[val][0]}")
            text, buttons = build_settings_panel(chat_id)
            await callback_query.message.edit_text(text, reply_markup=buttons)

        elif data == "cfg_mode_menu":
            cfg = get_user_cfg(chat_id)
            await callback_query.message.edit_text(
                "🖥 **ভিডিও স্ক্রিন মোড সিলেক্ট করুন:**\n\n"
                "• **Smart Fit:** ভিডিও কাটবে না, প্রথম ভিডিওর রেশিওতে ফুল স্ক্রিন হবে।\n"
                "• **Full Screen Fill:** সব ভিডিও ১০০% স্ক্রিন জুড়ে থাকবে (কোনো কালো বর্ডার থাকবে না)।",
                reply_markup=_build_mode_keyboard(cfg.get("screen_mode", "fit"))
            )
            await callback_query.answer()

        elif data.startswith("cfg_mode:"):
            val = data.split(":", 1)[1]
            update_user_cfg(chat_id, screen_mode=val)
            await callback_query.answer("✅ স্ক্রিন মোড আপডেট হয়েছে!")
            text, buttons = build_settings_panel(chat_id)
            await callback_query.message.edit_text(text, reply_markup=buttons)

        elif data == "cfg_wm_menu":
            user_wm_input.discard(chat_id)
            text, buttons = build_watermark_panel(chat_id)
            await callback_query.message.edit_text(text, reply_markup=buttons)
            await callback_query.answer()

        elif data == "cfg_wm_set":
            user_uptime_input.discard(chat_id)
            user_wm_input.add(chat_id)
            await callback_query.message.edit_text(
                "✍️ **আপনার ব্র্যান্ড বা চ্যানেলের নাম পাঠান:**\n\n"
                "এটি ভিডিওর **উপরে ডান কোনায়** কালার ও এনিমেশন সহ যুক্ত হবে।\n"
                "উদাহরণ: `@MyBrandTV` বা `AKASH STUDIO`",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔙 বাতিল / ফিরে যান", callback_data="cfg_wm_menu")]
                ])
            )
            await callback_query.answer()

        elif data == "cfg_wm_del":
            user_wm_input.discard(chat_id)
            update_user_cfg(chat_id, watermark_text="")
            await callback_query.answer("🗑 ওয়াটারমার্ক মুছে ফেলা হয়েছে!", show_alert=True)
            text, buttons = build_watermark_panel(chat_id)
            await callback_query.message.edit_text(text, reply_markup=buttons)

        elif data == "cfg_wm_color_menu":
            cfg = get_user_cfg(chat_id)
            await callback_query.message.edit_text(
                "🎨 **ওয়াটারমার্কের কালার সিলেক্ট করুন:**",
                reply_markup=_build_wm_color_keyboard(cfg.get("watermark_color", "rainbow"))
            )
            await callback_query.answer()

        elif data.startswith("cfg_wm_color:"):
            val = data.split(":", 1)[1]
            update_user_cfg(chat_id, watermark_color=val)
            await callback_query.answer(f"🎨 কালার সেট: {COLOR_LABELS.get(val, val)}")
            text, buttons = build_watermark_panel(chat_id)
            await callback_query.message.edit_text(text, reply_markup=buttons)

        elif data == "cfg_wm_anim_menu":
            cfg = get_user_cfg(chat_id)
            await callback_query.message.edit_text(
                "✨ **ওয়াটারমার্কের এনিমেশন সিলেক্ট করুন:**",
                reply_markup=_build_wm_anim_keyboard(cfg.get("watermark_anim", "slide_float"))
            )
            await callback_query.answer()

        elif data.startswith("cfg_wm_anim:"):
            val = data.split(":", 1)[1]
            update_user_cfg(chat_id, watermark_anim=val)
            await callback_query.answer(f"✨ এনিমেশন সেট: {ANIM_LABELS.get(val, val)}")
            text, buttons = build_watermark_panel(chat_id)
            await callback_query.message.edit_text(text, reply_markup=buttons)

        elif data == "cfg_merge_now":
            await callback_query.answer("⚡ মার্জ শুরু হচ্ছে...")
            await run_merge_process(client, callback_query.message, chat_id, allow_single=True)

    except MessageNotModified:
        await callback_query.answer()
    except Exception as e:
        try:
            await callback_query.answer(f"এরর: {str(e)[:80]}", show_alert=True)
        except Exception:
            pass


# --- ওয়াটারমার্ক টেক্সট ইনপুট হ্যান্ডলার ---
@app.on_message(
    filters.text
    & filters.create(lambda _, __, m: bool(m.chat and m.chat.id in user_wm_input))
    & ~filters.regex("(?i)^done$")
    & ~filters.regex("^/")
)
async def handle_watermark_text_input(client, message):
    chat_id = message.chat.id
    user_wm_input.discard(chat_id)
    wm_text = message.text.strip()[:50]
    update_user_cfg(chat_id, watermark_text=wm_text)
    text, buttons = build_watermark_panel(chat_id)
    await message.reply_text(
        f"✅ **ওয়াটারমার্ক সফলভাবে যুক্ত হয়েছে:** `{wm_text}`\n\n{text}",
        reply_markup=buttons
    )


# --- নাম সেট করা ---
@app.on_message(filters.command("setname"))
async def set_name(client, message):
    chat_id = message.chat.id
    if len(message.command) > 1:
        new_name = message.text.split(None, 1)[1].strip()
        # অবৈধ ফাইল ক্যারেক্টার ক্লিন করা
        new_name = re.sub(r'[\\/:*?"<>|]', "_", new_name)
        if not new_name.lower().endswith(".mp4"):
            new_name += ".mp4"
        update_user_cfg(chat_id, filename=new_name)
        sess, _ = ensure_session_data(chat_id)
        sess["filename"] = new_name
        await message.reply_text(f"✅ ফাইলের নাম সেট করা হয়েছে: `{new_name}`")
    else:
        await message.reply_text("উদাহরণ: `/setname My_Movie.mp4`")


# --- থাম্বেল রিমুভ কমান্ড ---
@app.on_message(filters.command("delthumb"))
async def delete_thumb(client, message):
    chat_id = message.chat.id
    cfg = get_user_cfg(chat_id)
    had_thumb = False

    if chat_id in user_data and user_data[chat_id].get("thumb"):
        t_path = user_data[chat_id]["thumb"]
        if t_path and os.path.exists(t_path):
            try:
                os.remove(t_path)
            except Exception:
                pass
        user_data[chat_id]["thumb"] = None
        had_thumb = True

    local_t = f"downloads/thumb_{chat_id}.jpg"
    if os.path.exists(local_t):
        try:
            os.remove(local_t)
        except Exception:
            pass
        had_thumb = True

    if cfg.get("thumb_file_id"):
        update_user_cfg(chat_id, thumb_file_id=None)
        had_thumb = True

    if had_thumb:
        await message.reply_text("🗑 সেট করা থাম্বেল / লোগো মুছে ফেলা হয়েছে।")
    else:
        await message.reply_text("কোনো থাম্বেল সেট করা নেই।")


# --- বাতিল করা ---
@app.on_message(filters.command("cancel"))
async def cancel_process(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)
    user_wm_input.discard(chat_id)

    if chat_id in user_data:
        for item in user_data[chat_id].get("files", []):
            path = item["path"] if isinstance(item, dict) else item
            if os.path.exists(path):
                try:
                    os.remove(path)
                except Exception:
                    pass
        t_path = user_data[chat_id].get("thumb")
        if t_path and os.path.exists(t_path):
            try:
                os.remove(t_path)
            except Exception:
                pass
        del user_data[chat_id]
        update_user_cfg(chat_id, thumb_file_id=None)
        await message.reply_text("❌ সব প্রসেস বাতিল করা হয়েছে।")
    else:
        await message.reply_text("কোনো প্রসেস রানিং নেই।")


# --- অটো থাম্বেল / লোগো হ্যান্ডলার (ফটো ও ইমেজ ফাইল) ---
def convert_image_to_thumb(src_path, dst_path):
    try:
        cmd = [
            "ffmpeg", "-y", "-i", src_path,
            "-vf", "scale='min(320,iw)':'min(320,ih)':force_original_aspect_ratio=decrease",
            "-q:v", "2",
            dst_path
        ]
        res = subprocess.run(cmd, capture_output=True)
        return res.returncode == 0 and os.path.exists(dst_path) and os.path.getsize(dst_path) > 0
    except Exception:
        return False


def is_image_document(_, __, message):
    if not message.document:
        return False
    mime = (message.document.mime_type or "").lower()
    fname = (message.document.file_name or "").lower()
    return mime.startswith("image/") or fname.endswith((".jpg", ".jpeg", ".png", ".webp", ".bmp"))


def is_video_document(_, __, message):
    if not message.document:
        return False
    mime = (message.document.mime_type or "").lower()
    fname = (message.document.file_name or "").lower()
    return mime.startswith("video/") or fname.endswith((".mp4", ".mkv", ".mov", ".avi", ".webm", ".flv", ".m4v"))


@app.on_message(filters.photo | filters.create(is_image_document))
async def handle_thumbnail(client, message):
    chat_id = message.chat.id
    sess, _ = ensure_session_data(chat_id)

    status_msg = await message.reply_text("🖼 থাম্বেল / লোগো সেট করা হচ্ছে...", quote=True)
    raw_thumb = f"downloads/raw_thumb_{chat_id}_{int(time.time())}"
    final_thumb = f"downloads/thumb_{chat_id}.jpg"

    try:
        downloaded = await message.download(file_name=raw_thumb)
        ok = await asyncio.to_thread(convert_image_to_thumb, downloaded, final_thumb)
        if ok:
            if os.path.exists(downloaded) and downloaded != final_thumb:
                try:
                    os.remove(downloaded)
                except Exception:
                    pass
            sess["thumb"] = final_thumb
        else:
            sess["thumb"] = downloaded

        file_id = message.photo.file_id if message.photo else (message.document.file_id if message.document else None)
        if file_id:
            update_user_cfg(chat_id, thumb_file_id=file_id)

        await status_msg.edit_text(
            "✅ **থাম্বেল / লোগো অটোমেটিক সেট হয়ে গেছে!**\n\n"
            "🎬 এখন ভিডিও মার্জ করলে এই থাম্বেলটি অটো যুক্ত হবে (MongoDB তেও সেভ হয়েছে)।\n"
            "🔄 পরিবর্তন করতে চাইলে নতুন আরেকটি ছবি পাঠান, অথবা মুছতে `/delthumb` লিখুন।"
        )
    except Exception as e:
        await status_msg.edit_text(f"❌ থাম্বেল সেট করতে সমস্যা হয়েছে: `{e}`")


# --- আপটাইম রোবট কমান্ড (/uptime এবং /detuptaime) ---
async def add_urls_and_notify(message_or_target, raw_text, chat_id, edit_msg=None):
    urls = extract_valid_urls(raw_text)
    if not urls:
        msg_txt = "❌ কোনো সঠিক লিংক পাওয়া যায়নি! উদাহরণ: `https://example.com`"
        if edit_msg:
            await edit_msg.edit_text(msg_txt)
        else:
            await message_or_target.reply_text(msg_txt)
        return

    added = []
    duplicates = []
    now_str = datetime.now().strftime("%d-%m-%Y %H:%M:%S")

    with uptime_lock:
        existing_set = {u["url"] for u in uptime_urls}
        for url in urls:
            if url in existing_set:
                duplicates.append(url)
                continue
            entry = {
                "id": uuid.uuid4().hex[:8],
                "url": url,
                "added_by": chat_id,
                "added_at": now_str,
                "status": "CHECKING",
                "status_code": 0,
                "response_ms": 0,
                "last_checked": "চেক হচ্ছে...",
                "total_checks": 0,
                "success_checks": 0,
                "fail_checks": 0,
                "last_error": "-",
            }
            uptime_urls.append(entry)
            existing_set.add(url)
            added.append(entry)

    if added:
        save_uptime_urls()
        await asyncio.gather(*[check_single_entry(e) for e in added], return_exceptions=True)
        save_uptime_urls()

    lines = []
    if added:
        lines.append(f"✅ **{len(added)}টি নতুন লিংক আপটাইম রোবটে যুক্ত হয়েছে!** (প্রতি `{UPTIME_INTERVAL}` সেকেন্ডে অটো চেক হবে)\n")
        for e in added:
            icon = "🟢" if e["status"] == "UP" else "🔴"
            lines.append(f"• {icon} `{e['url']}` ({e['status_code']} | {e['response_ms']}ms)")
    if duplicates:
        lines.append(f"\n⚠️ **ইতিমধ্যে যুক্ত ছিল ({len(duplicates)}টি):**")
        for d in duplicates[:10]:
            lines.append(f"• `{d}`")

    buttons = InlineKeyboardMarkup([
        [InlineKeyboardButton("📋 সব লিংক দেখুন ও ম্যানেজ করুন", callback_data="up_list:0")],
        [InlineKeyboardButton("➕ আরও লিংক এড করুন", callback_data="up_add")],
    ])
    out_text = "\n".join(lines)
    if edit_msg:
        await edit_msg.edit_text(out_text, reply_markup=buttons)
    else:
        await message_or_target.reply_text(out_text, reply_markup=buttons)


@app.on_message(filters.command("uptime"))
async def uptime_command(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)
    user_wm_input.discard(chat_id)

    if len(message.command) > 1:
        raw_text = message.text.split(None, 1)[1]
        wait_msg = await message.reply_text("⏳ লিংকগুলো চেক করে আপটাইম রোবটে যুক্ত করা হচ্ছে...")
        await add_urls_and_notify(message, raw_text, chat_id, edit_msg=wait_msg)
    else:
        text, buttons = build_uptime_main_panel()
        await message.reply_text(text, reply_markup=buttons)


@app.on_message(filters.command(["detuptaime", "detuptime", "deluptime"]))
async def detail_uptime_command(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)
    user_wm_input.discard(chat_id)

    if len(message.command) > 1:
        query = message.text.split(None, 1)[1].strip()
        with uptime_lock:
            found = None
            if query.isdigit():
                idx = int(query) - 1
                if 0 <= idx < len(uptime_urls):
                    found = uptime_urls[idx]
            if not found:
                found = next((u for u in uptime_urls if query in u["url"] or u["id"] == query), None)

        if found:
            text, buttons = build_uptime_detail_panel(found["id"], page=0)
            await message.reply_text(text, reply_markup=buttons)
            return

    text, buttons = build_uptime_list_panel(page=0)
    await message.reply_text(text, reply_markup=buttons)


@app.on_message(
    filters.text
    & filters.create(lambda _, __, m: bool(m.chat and m.chat.id in user_uptime_input))
    & ~filters.regex("(?i)^done$")
    & ~filters.regex("^/")
)
async def handle_uptime_text_input(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)
    wait_msg = await message.reply_text("⏳ লিংকগুলো চেক করে আপটাইম রোবটে যুক্ত করা হচ্ছে...")
    await add_urls_and_notify(message, message.text, chat_id, edit_msg=wait_msg)


@app.on_callback_query(filters.regex("^up_"))
async def handle_uptime_callbacks(client, callback_query: CallbackQuery):
    data = callback_query.data
    chat_id = callback_query.message.chat.id

    try:
        if data == "up_home":
            user_uptime_input.discard(chat_id)
            text, buttons = build_uptime_main_panel()
            await callback_query.message.edit_text(text, reply_markup=buttons)
            await callback_query.answer()

        elif data == "up_refresh":
            await callback_query.answer("🔄 লাইভ চেক চলছে...", show_alert=False)
            await run_uptime_cycle()
            text, buttons = build_uptime_main_panel()
            try:
                await callback_query.message.edit_text(text, reply_markup=buttons)
            except MessageNotModified:
                pass

        elif data == "up_add":
            user_wm_input.discard(chat_id)
            user_uptime_input.add(chat_id)
            await callback_query.message.edit_text(
                "➕ **নতুন লিংক এড করুন (আনলিমিটেড)**\n\n"
                "এখন চ্যাটে আপনার ওয়েবসাইট বা সার্ভিসের লিংক পাঠান।\n"
                "💡 একসাথে একাধিক লিংক আলাদা লাইনে বা স্পেস দিয়েও পাঠাতে পারবেন!\n\n"
                "উদাহরণ:\n`https://mybot.onrender.com`\n`https://google.com`",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔙 বাতিল / ফিরে যান", callback_data="up_home")]
                ])
            )
            await callback_query.answer()

        elif data.startswith("up_list:"):
            user_uptime_input.discard(chat_id)
            page = int(data.split(":")[1])
            text, buttons = build_uptime_list_panel(page=page)
            try:
                await callback_query.message.edit_text(text, reply_markup=buttons)
            except MessageNotModified:
                pass
            await callback_query.answer()

        elif data.startswith("up_view:"):
            _, item_id, page_str = data.split(":")
            text, buttons = build_uptime_detail_panel(item_id, page=int(page_str))
            try:
                await callback_query.message.edit_text(text, reply_markup=buttons)
            except MessageNotModified:
                pass
            await callback_query.answer()

        elif data.startswith("up_ping:"):
            _, item_id, page_str = data.split(":")
            with uptime_lock:
                entry = next((u for u in uptime_urls if u["id"] == item_id), None)
            if entry:
                await callback_query.answer("⚡ পিং করা হচ্ছে...", show_alert=False)
                await check_single_entry(entry)
                save_uptime_urls()
            else:
                await callback_query.answer("❌ লিংকটি পাওয়া যায়নি!", show_alert=True)
            text, buttons = build_uptime_detail_panel(item_id, page=int(page_str))
            try:
                await callback_query.message.edit_text(text, reply_markup=buttons)
            except MessageNotModified:
                pass

        elif data.startswith("up_delask:"):
            _, item_id, page_str = data.split(":")
            with uptime_lock:
                entry = next((u for u in uptime_urls if u["id"] == item_id), None)
            if not entry:
                await callback_query.answer("❌ লিংকটি ইতিমধ্যে ডিলিট করা হয়েছে!", show_alert=True)
                text, buttons = build_uptime_list_panel(page=int(page_str))
                await callback_query.message.edit_text(text, reply_markup=buttons)
                return

            await callback_query.message.edit_text(
                "⚠️ **আপনি কি নিশ্চিতভাবে নিচের লিংকটি ডিলিট করতে চান?**\n\n"
                f"🔗 **ফুল লিংক:**\n`{entry['url']}`",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("✅ হ্যাঁ, ডিলিট করুন", callback_data=f"up_delok:{item_id}:{page_str}")],
                    [InlineKeyboardButton("❌ না, ফিরে যান", callback_data=f"up_view:{item_id}:{page_str}")],
                ])
            )
            await callback_query.answer()

        elif data.startswith("up_delok:"):
            _, item_id, page_str = data.split(":")
            removed_url = None
            with uptime_lock:
                for i, u in enumerate(uptime_urls):
                    if u["id"] == item_id:
                        removed_url = u["url"]
                        uptime_urls.pop(i)
                        break
            if removed_url:
                await asyncio.to_thread(db_manager.delete_uptime, item_id)
                save_uptime_urls()
                await callback_query.answer("🗑 লিংক সফলভাবে ডিলিট হয়েছে!", show_alert=True)
            else:
                await callback_query.answer("⚠️ লিংক পাওয়া যায়নি।", show_alert=False)

            text, buttons = build_uptime_list_panel(page=int(page_str))
            await callback_query.message.edit_text(text, reply_markup=buttons)

    except Exception as e:
        try:
            await callback_query.answer(f"এরর: {str(e)[:80]}", show_alert=True)
        except Exception:
            pass


# --- ভিডিও গ্রহণ হ্যান্ডলার (Video + Video Document সাপোর্ট সহ) ---
@app.on_message(filters.video | filters.create(is_video_document))
async def handle_video(client, message):
    chat_id = message.chat.id
    sess, cfg = ensure_session_data(chat_id)

    if sess["total_size"] >= MAX_LIMIT:
        await message.reply_text("⚠️ লিমিট শেষ (২জিবি পূর্ণ)! এখন **Done** লিখুন।")
        return

    status_msg = await message.reply_text("📥 হাই-স্পিডে ভিডিও ডাউনলোড হচ্ছে...", quote=True)
    start_time = time.time()

    dl_name = f"downloads/vid_{chat_id}_{message.id}_{int(start_time)}.mp4"
    file_path = await message.download(
        file_name=dl_name,
        progress=progress_bar,
        progress_args=(status_msg, start_time, "📥 ডাউনলোড হচ্ছে...")
    )

    # পেন্ডিং প্রোগ্রেস এডিট শেষ হওয়া পর্যন্ত ছোট্ট বিরতি
    await asyncio.sleep(0.2)

    if not file_path or not os.path.exists(file_path):
        await status_msg.edit_text("❌ ভিডিও ডাউনলোড ব্যর্থ হয়েছে, আবার চেষ্টা করুন।")
        return

    f_size = os.path.getsize(file_path)
    sess["files"].append({"msg_id": message.id, "path": file_path, "size": f_size})
    sess["files"].sort(key=lambda x: x["msg_id"])
    sess["total_size"] += f_size

    used_mb = sess["total_size"] / (1024 * 1024)
    remaining_mb = max(0.0, (MAX_LIMIT - sess["total_size"]) / (1024 * 1024))
    has_thumb = (sess.get("thumb") and os.path.exists(sess["thumb"])) or bool(cfg.get("thumb_file_id"))
    thumb_status = "✅ সেট আছে" if has_thumb else "নেই (ছবি পাঠালে অটো সেট হবে)"

    res_txt = RES_LABELS.get(cfg.get("resolution", "auto"), "Auto")
    fps_txt = FPS_LABELS.get(cfg.get("fps", "auto"), "Auto")
    wm_txt = cfg.get("watermark_text") or "নেই"

    buttons = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("⚙️ রেজুলেশন / FPS / কোয়ালিটি", callback_data="cfg_main"),
            InlineKeyboardButton("🏷 ওয়াটারমার্ক", callback_data="cfg_wm_menu"),
        ]
    ])

    await status_msg.edit_text(
        f"✅ ভিডিও **{len(sess['files'])}টি** যুক্ত হয়েছে।\n\n"
        f"📊 মোট সাইজ: `{used_mb:.2f} MB` (খালি: `{remaining_mb:.2f} MB`)\n"
        f"🖼 থাম্বেল: {thumb_status}\n"
        f"📐 আউটপুট: `{res_txt}` | `{fps_txt}` | 🏷 `{wm_txt}`\n\n"
        "পরের ভিডিও পাঠান অথবা মার্জ করতে **Done** লিখুন।",
        reply_markup=buttons
    )


# --- মূল মার্জিং প্রসেস (লাইভ প্রোগ্রেস + ফুল স্ক্রিন + ওয়াটারমার্ক) ---
async def run_merge_process(client, target_msg, chat_id, allow_single=False):
    sess, cfg = ensure_session_data(chat_id)
    raw_items = sess.get("files", [])
    min_req = 1 if allow_single else 2

    if len(raw_items) < min_req:
        if len(raw_items) == 1:
            await target_msg.reply_text(
                "❌ মার্জ করতে কমপক্ষে **২টি** ভিডিও পাঠাতে হবে!\n"
                "*(অথবা শুধু এই ১টি ভিডিও কনভার্ট/ওয়াটারমার্ক করতে চাইলে নিচের বাটনে চাপুন)*",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("🎬 এই ১টি ভিডিও প্রসেস করুন", callback_data="cfg_merge_now")]
                ])
            )
        else:
            await target_msg.reply_text("❌ মার্জ করতে কমপক্ষে ২টি ভিডিও পাঠাতে হবে!")
        return

    # মেসেজ অর্ডার অনুযায়ী সাজানো
    raw_items.sort(key=lambda x: x["msg_id"] if isinstance(x, dict) else 0)
    raw_files = [x["path"] if isinstance(x, dict) else x for x in raw_items]
    raw_files = [p for p in raw_files if os.path.exists(p)]

    if len(raw_files) < min_req:
        await target_msg.reply_text("❌ ফাইলগুলো খুঁজে পাওয়া যায়নি! অনুগ্রহ করে আবার ভিডিও পাঠান।")
        return

    out_name_base = cfg.get("filename") or sess.get("filename") or f"merged_{chat_id}.mp4"
    output_filename = os.path.join("downloads", f"out_{chat_id}_{int(time.time())}_{os.path.basename(out_name_base)}")

    status_msg = await target_msg.reply_text("🔍 **ভিডিও তথ্য বিশ্লেষণ করা হচ্ছে... প্রোগ্রেস লোড হচ্ছে...**")

    # সব ভিডিওর মেটাডাটা প্যারালালি প্রোব করা
    video_infos = await asyncio.gather(*[asyncio.to_thread(probe_video_info, f) for f in raw_files])
    total_duration = max(1.0, sum(v["duration"] for v in video_infos))

    out_w, out_h, out_fps = compute_target_geometry(video_infos, cfg)
    qual_key = cfg.get("quality", "balanced")
    qual_label, crf_val, preset_val = QUAL_SETTINGS.get(qual_key, QUAL_SETTINGS["balanced"])
    screen_mode = cfg.get("screen_mode", "fit")
    wm_text = (cfg.get("watermark_text") or "").strip()
    wm_status = f"`{wm_text}`" if wm_text else "নেই"
    res_display = f"{out_w}x{out_h}"

    try:
        cmd = ["ffmpeg", "-y"]
        filter_parts = []
        concat_inputs = ""

        for idx, file_path in enumerate(raw_files):
            cmd.extend(["-i", file_path])
            vinfo = video_infos[idx]
            dur = vinfo["duration"]
            has_aud = vinfo["has_audio"]

            if screen_mode == "fill":
                scale_chain = (
                    f"scale={out_w}:{out_h}:force_original_aspect_ratio=increase,"
                    f"crop={out_w}:{out_h}"
                )
            else:
                scale_chain = (
                    f"scale={out_w}:{out_h}:force_original_aspect_ratio=decrease,"
                    f"pad={out_w}:{out_h}:(ow-iw)/2:(oh-ih)/2"
                )

            filter_parts.append(
                f"[{idx}:v]{scale_chain},fps={out_fps},format=yuv420p,setsar=1,setpts=PTS-STARTPTS[v{idx}]"
            )

            if has_aud:
                filter_parts.append(
                    f"[{idx}:a]aresample=44100,aformat=sample_fmts=fltp:channel_layouts=stereo,asetpts=PTS-STARTPTS[a{idx}]"
                )
            else:
                filter_parts.append(
                    f"anullsrc=channel_layout=stereo:sample_rate=44100,atrim=0:{dur:.3f},asetpts=PTS-STARTPTS[a{idx}]"
                )

            concat_inputs += f"[v{idx}][a{idx}]"

        if len(raw_files) == 1:
            filter_parts.append("[v0]null[v_pre]")
            filter_parts.append("[a0]anull[outa]")
        else:
            filter_parts.append(f"{concat_inputs}concat=n={len(raw_files)}:v=1:a=1[v_pre][outa]")

        # ব্র্যান্ড ওয়াটারমার্ক (উপরে ডান কোনায় কালার ও এনিমেশন সহ)
        wm_filter = build_watermark_filter("v_pre", "outv", cfg, out_w, out_h)
        filter_parts.append(wm_filter)

        filter_complex = ";".join(filter_parts)

        cmd.extend([
            "-filter_complex", filter_complex,
            "-map", "[outv]",
            "-map", "[outa]",
            "-c:v", "libx264",
            "-preset", preset_val,
            "-crf", crf_val,
            "-pix_fmt", "yuv420p",
            "-threads", "0",
            "-c:a", "aac",
            "-b:a", "128k",
            "-progress", "pipe:1",
            "-nostats",
            "-movflags", "+faststart",
            output_filename
        ])

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )

        # stderr ব্যাকগ্রাউন্ডে রিড করা যাতে পাইপ ব্লক না হয় এবং এরর পাওয়া যায়
        stderr_lines = []

        async def drain_stderr():
            while True:
                err_line = await proc.stderr.readline()
                if not err_line:
                    break
                stderr_lines.append(err_line.decode("utf-8", errors="ignore").strip())
                if len(stderr_lines) > 25:
                    stderr_lines.pop(0)

        stderr_task = asyncio.create_task(drain_stderr())

        encode_start_time = time.time()
        last_update_time = 0.0  # প্রথম প্রোগ্রেসেই সাথে সাথে আপডেট হবে
        speed_str = "1.0x"
        enc_fps = "-"
        current_secs = 0.0

        while True:
            line = await proc.stdout.readline()
            if not line:
                break

            line_str = line.decode("utf-8", errors="ignore").strip()
            if not line_str:
                continue

            if line_str.startswith("speed="):
                s_val = line_str.split("=", 1)[1].strip()
                if s_val and s_val != "N/A":
                    speed_str = s_val
            elif line_str.startswith("fps="):
                f_val = line_str.split("=", 1)[1].strip()
                if f_val and f_val != "N/A":
                    enc_fps = f_val
            elif line_str.startswith("out_time_us="):
                val_str = line_str.split("=", 1)[1].strip()
                if val_str.lstrip("-").isdigit():
                    current_secs = max(0.0, int(val_str) / 1_000_000)
            elif line_str.startswith("out_time_ms="):
                val_str = line_str.split("=", 1)[1].strip()
                if val_str.lstrip("-").isdigit() and current_secs <= 0:
                    current_secs = max(0.0, int(val_str) / 1_000_000)
            elif line_str.startswith("out_time="):
                parsed_sec = parse_ffmpeg_time_to_sec(line_str.split("=", 1)[1])
                if parsed_sec is not None:
                    current_secs = max(0.0, parsed_sec)

            if line_str.startswith("progress="):
                is_end = (line_str == "progress=end")
                now = time.time()
                if is_end or (now - last_update_time >= 3.0):
                    percent = 100.0 if is_end else min(99.5, (current_secs / total_duration) * 100)
                    elapsed = now - encode_start_time
                    if percent > 1.5 and not is_end:
                        eta_secs = elapsed * (100.0 - percent) / percent
                        eta_txt = format_time(eta_secs)
                    elif is_end:
                        eta_txt = "00:00"
                    else:
                        eta_txt = "হিসাব হচ্ছে..."

                    filled = int(percent / 10)
                    progress_blocks = "[{0}{1}]".format(
                        "".join(["■" for _ in range(filled)]),
                        "".join(["□" for _ in range(10 - filled)])
                    )

                    progress_ui = (
                        f"⚙️ **ভিডিও মার্জ ও প্রসেসিং চলছে... (লাইভ)**\n\n"
                        f"{progress_blocks} **{percent:.1f}%**\n"
                        f"📐 **রেজুলেশন:** `{res_display}` | 🎞 **FPS:** `{out_fps}`\n"
                        f"🎬 **মোট ভিডিও:** `{len(raw_files)}টি` | 🏷 **ওয়াটারমার্ক:** {wm_status}\n"
                        f"⏱ **ভিডিও সময়:** `{format_time(current_secs)}` / `{format_time(total_duration)}`\n"
                        f"⏳ **অতিবাহিত:** `{format_time(elapsed)}` | **বাকি (ETA):** `{eta_txt}`\n"
                        f"⚡ **স্পিড:** `{speed_str}` (`{enc_fps} fps`)"
                    )
                    try:
                        await status_msg.edit_text(progress_ui)
                        last_update_time = now
                    except (MessageNotModified, FloodWait, Exception):
                        pass

        await proc.wait()
        await stderr_task

        if proc.returncode != 0 or not os.path.exists(output_filename) or os.path.getsize(output_filename) == 0:
            err_tail = "\n".join(stderr_lines[-5:]) if stderr_lines else "Unknown FFmpeg Error"
            await status_msg.edit_text(
                f"❌ **মার্জ ব্যর্থ হয়েছে!**\n\n"
                f"কারণ:\n`{err_tail[:500]}`"
            )
            return

        # আপলোড প্রসেস
        await status_msg.edit_text("📤 মার্জ সফল! এখন হাই-স্পিডে টেলিগ্রামে আপলোড হচ্ছে...")
        out_info = await asyncio.to_thread(probe_video_info, output_filename)
        duration = max(1, int(out_info["duration"]))
        upload_start = time.time()

        # থাম্বেল নিশ্চিত করা (MongoDB file_id থাকলে রিস্টার্টের পরও রিকভার করবে)
        thumb_path = sess.get("thumb")
        if not thumb_path or not os.path.exists(thumb_path):
            saved_fid = cfg.get("thumb_file_id")
            if saved_fid:
                try:
                    dl_t = f"downloads/thumb_{chat_id}.jpg"
                    await client.download_media(saved_fid, file_name=dl_t)
                    if os.path.exists(dl_t):
                        thumb_path = dl_t
                        sess["thumb"] = dl_t
                except Exception:
                    thumb_path = None
            else:
                thumb_path = None

        file_size_mb = os.path.getsize(output_filename) / (1024 * 1024)
        final_caption = (
            f"🎬 **মার্জ সম্পন্ন হয়েছে!**\n\n"
            f"📁 **ফাইলের নাম:** `{os.path.basename(out_name_base)}`\n"
            f"🎞 **মোট ভিডিও:** `{len(raw_files)}টি`\n"
            f"📐 **রেজুলেশন:** `{out_w}x{out_h}` | **FPS:** `{out_fps}`\n"
            f"💎 **কোয়ালিটি:** `{qual_label}`\n"
            f"🏷 **ওয়াটারমার্ক:** {wm_status}\n"
            f"📊 **সাইজ:** `{file_size_mb:.2f} MB`\n"
            f"⏱ **সময়:** `{format_time(duration)}`"
        )

        await target_msg.reply_video(
            video=output_filename,
            file_name=os.path.basename(out_name_base),
            duration=duration,
            width=out_w,
            height=out_h,
            thumb=thumb_path,
            supports_streaming=True,
            caption=final_caption,
            progress=progress_bar,
            progress_args=(status_msg, upload_start, "📤 আপলোড হচ্ছে...")
        )

        await asyncio.sleep(0.3)
        try:
            await status_msg.delete()
        except Exception:
            pass

    except Exception as e:
        await target_msg.reply_text(f"❌ এরর দেখা দিয়েছে: `{str(e)}`")

    finally:
        # ফাইল ডিলিট ও ক্লিনআপ (সেট করা থাম্বেল অটো-রিমুভ হবে না, পরের মার্জেও কাজ করবে)
        if chat_id in user_data:
            for item in user_data[chat_id].get("files", []):
                path = item["path"] if isinstance(item, dict) else item
                if os.path.exists(path):
                    try:
                        os.remove(path)
                    except Exception:
                        pass
            user_data[chat_id]["files"] = []
            user_data[chat_id]["total_size"] = 0

        if os.path.exists(output_filename):
            try:
                os.remove(output_filename)
            except Exception:
                pass


# --- Done কমান্ড ---
@app.on_message(filters.text & filters.regex("(?i)^done$"))
async def merge_videos_done(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)
    user_wm_input.discard(chat_id)
    await run_merge_process(client, message, chat_id, allow_single=False)


# --- ২৪/৭ নেভার-স্টপ অটো-রিকভারি রানার ---
async def start_bot_forever():
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda l, ctx: print(f"⚠️ লুপ ওয়ার্নিং: {ctx.get('message')}"))

    while True:
        try:
            await app.start()
            print(
                f"🚀 বট সম্পূর্ণভাবে ফিক্সড, হাই-স্পিড ও ২৪/৭ মোডে প্রস্তুত! "
                f"(TgCrypto: {'ON' if HAS_TGCRYPTO else 'OFF'} | "
                f"Aiohttp: {'ON' if HAS_AIOHTTP else 'OFF'} | "
                f"MongoDB: {'ON' if db_manager.connected else 'OFF'})"
            )
            await idle()
            break
        except FloodWait as fw:
            wait_sec = getattr(fw, "value", 10) + 2
            print(f"⏳ FloodWait! {wait_sec} সেকেন্ড পর অটো চালু হবে...")
            await asyncio.sleep(wait_sec)
        except (KeyboardInterrupt, SystemExit):
            break
        except Exception as e:
            print(f"⚠️ বট ক্র্যাশ প্রতিরোধ করা হয়েছে, ৫ সেকেন্ডে রিস্টার্ট হচ্ছে: {e}")
            await asyncio.sleep(5)
        finally:
            try:
                if getattr(app, "is_connected", False):
                    await app.stop()
            except Exception:
                pass


if __name__ == "__main__":
    while True:
        try:
            asyncio.get_event_loop().run_until_complete(start_bot_forever())
            break
        except (KeyboardInterrupt, SystemExit):
            break
        except Exception as fatal_err:
            print(f"⚠️ অটো রিকভারি (রিস্টার্ট হচ্ছে): {fatal_err}")
            time.sleep(5)

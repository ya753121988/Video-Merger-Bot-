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

# FFmpeg অটো-সেটআপ
try:
    import static_ffmpeg
    static_ffmpeg.add_paths()
except ImportError:
    pass

# --- গ্লোবাল আপটাইম ডাটা ও স্টোরেজ ---
UPTIME_FILE = "uptime_urls.json"
UPTIME_INTERVAL = 10  # প্রতি ১০ সেকেন্ড পরপর অটো চেক
uptime_lock = threading.Lock()
uptime_urls = []
user_uptime_input = set()
progress_last_update = {}


def load_uptime_urls():
    global uptime_urls
    with uptime_lock:
        if os.path.exists(UPTIME_FILE):
            try:
                with open(UPTIME_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    if isinstance(data, list):
                        uptime_urls = data
            except Exception:
                uptime_urls = []


def save_uptime_urls():
    with uptime_lock:
        try:
            with open(UPTIME_FILE, "w", encoding="utf-8") as f:
                json.dump(uptime_urls, f, ensure_ascii=False, indent=2)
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

# --- আপনার ভেরিয়েবলসমূহ ---
API_ID = "19234664"
API_HASH = "29c2f3b3d115cf1b0231d816deb271f5"
BOT_TOKEN = "8876597863:AAHQWbuReCXrA3rgSECW4UZMtNs5-kP6JFY"
MAX_LIMIT = 2000 * 1024 * 1024  # ২জিবি লিমিট (বাইটসে)

# --- হাই-স্পিড Pyrogram Client কনফিগারেশন ---
client_kwargs = {
    "api_id": API_ID,
    "api_hash": API_HASH,
    "bot_token": BOT_TOKEN,
    "workers": 32,
    "sleep_threshold": 60,
    "ipv6": False,
}

# ইনস্টল করা Pyrogram/Pyrofork ভার্সন সাপোর্ট করলে max_concurrent_transmissions যুক্ত হবে
try:
    sig_params = inspect.signature(Client.__init__).parameters
    if "max_concurrent_transmissions" in sig_params:
        client_kwargs["max_concurrent_transmissions"] = 10
except Exception:
    pass

app = Client("video_merger_v6", **client_kwargs)

user_data = {}

if not os.path.exists("downloads"):
    os.makedirs("downloads")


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
        # 2xx-3xx ও 405/403 (কিছু ওয়েবসাইট বট ব্লক করলে সার্ভার তবুও রানিং থাকে)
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
    # Render বা হোস্ট সার্ভারের নিজস্ব URL থাকলে সেটিকেও অটো পিং করবে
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


# --- সময় ফরম্যাট করার ফাংশন ---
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


# --- ফাংশন ১: ভিডিওর সময় বের করা ---
def get_video_duration(file_path):
    try:
        cmd = [
            "ffprobe", "-v", "error", "-show_entries", "format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1", file_path
        ]
        result = subprocess.run(cmd, capture_output=True, text=True)
        val = result.stdout.strip()
        if not val or val == "N/A":
            return 10
        return max(1, int(float(val)))
    except Exception:
        return 10


# --- ফাংশন ২: ভিডিওতে অডিও ট্র্যাক আছে কিনা চেক করা ---
def check_has_audio(file_path):
    try:
        cmd = [
            "ffprobe", "-v", "error", "-select_streams", "a:0",
            "-show_entries", "stream=codec_type",
            "-of", "default=noprint_wrappers=1:nokey=1", file_path
        ]
        result = subprocess.run(cmd, capture_output=True, text=True)
        return bool(result.stdout.strip())
    except Exception:
        return False


# --- ফাংশন ৩: হাই-স্পিড অপ্টিমাইজড ডাউনলোড ও আপলোড প্রোগ্রেস বার ---
async def progress_bar(current, total, status_msg, start_time, action):
    now = time.time()
    msg_id = status_msg.id
    last_t = progress_last_update.get(msg_id, 0)

    if (now - last_t >= 3.5) or current == total:
        progress_last_update[msg_id] = now
        if current == total:
            progress_last_update.pop(msg_id, None)

        diff = max(0.001, now - start_time)
        total = max(1, total)
        percentage = current * 100 / total
        speed = current / diff

        if speed >= 1024 * 1024:
            speed_text = f"{speed / (1024 * 1024):.2f} MB/s"
        else:
            speed_text = f"{speed / 1024:.2f} KB/s"

        filled = int(percentage / 10)
        progress = "[{0}{1}]".format(
            ''.join(["■" for _ in range(filled)]),
            ''.join(["□" for _ in range(10 - filled)])
        )

        tmp = (f"**{action}**\n\n"
               f"{progress} {round(percentage, 2)}%\n"
               f"📊 সাইজ: {current/1024/1024:.2f}MB / {total/1024/1024:.2f}MB\n"
               f"🚀 স্পিড: {speed_text}")
        try:
            await status_msg.edit_text(tmp)
        except (MessageNotModified, FloodWait, Exception):
            pass


# --- ৪. স্টার্ট কমান্ড ---
@app.on_message(filters.command("start"))
async def start(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)

    old_thumb = None
    if chat_id in user_data:
        for path in user_data[chat_id].get("files", []):
            if os.path.exists(path):
                try:
                    os.remove(path)
                except Exception:
                    pass
        t_path = user_data[chat_id].get("thumb")
        if t_path and os.path.exists(t_path):
            old_thumb = t_path

    user_data[chat_id] = {
        "files": [],
        "total_size": 0,
        "thumb": old_thumb,
        "filename": f"merged_{chat_id}.mp4"
    }

    welcome_text = (
        "👋 **ভিডিও মার্জার বটে স্বাগতম!**\n\n"
        "🎬 **ব্যবহারবিধি:**\n"
        "১. আপনার ভিডিওগুলো একে একে পাঠান।\n"
        "২. (ঐচ্ছিক) যেকোনো **লোগো বা থাম্বেল ছবি** পাঠালে অটোমেটিক সেট হয়ে যাবে।\n"
        "৩. সব পাঠানো হলে **Done** লিখুন।\n"
        "৪. বট সব ভিডিওকে **একই রেজোলিউশনে লাইভ প্রোগ্রেস সহ** পারফেক্টলি জোড়া লাগিয়ে দেবে।\n\n"
        "⚙️ **কমান্ড:**\n"
        "✏️ `/setname <নাম>` - ফাইলের নাম পরিবর্তন।\n"
        "🖼 `/delthumb` - সেট করা থাম্বেল মুছে ফেলা।\n"
        "🤖 `/uptime` - আনলিমিটেড লিংক অটো আপটাইম রোবট (প্রতি ১০ সেকেন্ডে চেক)।\n"
        "🔍 `/detuptaime` - ফুল লিংক, ডিটেইলস দেখা ও নির্দিষ্ট লিংক ডিলিট।\n"
        "❌ `/cancel` - প্রসেস বাতিল।"
    )
    await message.reply_text(welcome_text)


# --- ৫. নাম সেট করা ---
@app.on_message(filters.command("setname"))
async def set_name(client, message):
    chat_id = message.chat.id
    if len(message.command) > 1:
        new_name = message.text.split(None, 1)[1]
        if not new_name.endswith(".mp4"):
            new_name += ".mp4"
        if chat_id not in user_data:
            user_data[chat_id] = {"files": [], "total_size": 0, "thumb": None, "filename": new_name}
        user_data[chat_id]["filename"] = new_name
        await message.reply_text(f"✅ ফাইলের নাম সেট করা হয়েছে: `{new_name}`")
    else:
        await message.reply_text("উদাহরণ: `/setname My_Movie.mp4`")


# --- ৫.১ থাম্বেল রিমুভ কমান্ড ---
@app.on_message(filters.command("delthumb"))
async def delete_thumb(client, message):
    chat_id = message.chat.id
    if chat_id in user_data and user_data[chat_id].get("thumb"):
        t_path = user_data[chat_id]["thumb"]
        if t_path and os.path.exists(t_path):
            try:
                os.remove(t_path)
            except Exception:
                pass
        user_data[chat_id]["thumb"] = None
        await message.reply_text("🗑 সেট করা থাম্বেল / লোগো মুছে ফেলা হয়েছে।")
    else:
        await message.reply_text("কোনো থাম্বেল সেট করা নেই।")


# --- ৬. বাতিল করা ---
@app.on_message(filters.command("cancel"))
async def cancel_process(client, message):
    chat_id = message.chat.id
    user_uptime_input.discard(chat_id)
    if chat_id in user_data:
        for path in user_data[chat_id].get("files", []):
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
        await message.reply_text("❌ সব প্রসেস বাতিল করা হয়েছে।")
    else:
        await message.reply_text("কোনো প্রসেস রানিং নেই।")


# --- ৬.১ অটো থাম্বেল / লোগো হ্যান্ডলার (ফটো ও ইমেজ ফাইল) ---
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


@app.on_message(filters.photo | filters.create(is_image_document))
async def handle_thumbnail(client, message):
    chat_id = message.chat.id
    if chat_id not in user_data:
        user_data[chat_id] = {
            "files": [],
            "total_size": 0,
            "thumb": None,
            "filename": f"merged_{chat_id}.mp4"
        }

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
            user_data[chat_id]["thumb"] = final_thumb
        else:
            user_data[chat_id]["thumb"] = downloaded

        await status_msg.edit_text(
            "✅ **থাম্বেল / লোগো অটোমেটিক সেট হয়ে গেছে!**\n\n"
            "🎬 এখন ভিডিও মার্জ করলে এই থাম্বেলটি অটো যুক্ত হবে।\n"
            "🔄 পরিবর্তন করতে চাইলে নতুন আরেকটি ছবি পাঠান, অথবা মুছতে `/delthumb` লিখুন।"
        )
    except Exception as e:
        await status_msg.edit_text(f"❌ থাম্বেল সেট করতে সমস্যা হয়েছে: `{e}`")


# --- ৬.২ আপটাইম রোবট কমান্ড (/uptime এবং /detuptaime) ---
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
        # সাথে সাথে প্রথমবার লাইভ চেক করা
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


# --- ৭. ভিডিও গ্রহণ হ্যান্ডলার ---
@app.on_message(filters.video)
async def handle_video(client, message):
    chat_id = message.chat.id
    if chat_id not in user_data:
        user_data[chat_id] = {"files": [], "total_size": 0, "thumb": None, "filename": f"merged_{chat_id}.mp4"}

    if user_data[chat_id]["total_size"] >= MAX_LIMIT:
        await message.reply_text("⚠️ লিমিট শেষ (২জিবি পূর্ণ)! এখন **Done** লিখুন।")
        return

    status_msg = await message.reply_text("📥 ভিডিও ডাউনলোড হচ্ছে...", quote=True)
    start_time = time.time()

    file_path = await message.download(
        progress=progress_bar, progress_args=(status_msg, start_time, "📥 ডাউনলোড হচ্ছে...")
    )

    f_size = os.path.getsize(file_path)
    user_data[chat_id]["files"].append(file_path)
    user_data[chat_id]["total_size"] += f_size

    used_mb = user_data[chat_id]["total_size"] / (1024 * 1024)
    remaining_mb = (MAX_LIMIT - user_data[chat_id]["total_size"]) / (1024 * 1024)
    thumb_status = "✅ সেট আছে" if (user_data[chat_id].get("thumb") and os.path.exists(user_data[chat_id]["thumb"])) else "নেই (ছবি পাঠালে অটো সেট হবে)"

    await status_msg.edit_text(
        f"✅ ভিডিও {len(user_data[chat_id]['files'])}টি যুক্ত হয়েছে।\n\n"
        f"📊 মোট সাইজ: {used_mb:.2f} MB (খালি: {remaining_mb:.2f} MB)\n"
        f"🖼 থাম্বেল: {thumb_status}\n\n"
        f"পরের ভিডিও পাঠান অথবা মার্জ করতে **Done** লিখুন।"
    )


# --- ৮. ফিক্সড লাইভ প্রোগ্রেস মার্জিং (Done কমান্ড) ---
@app.on_message(filters.text & filters.regex("(?i)^done$"))
async def merge_videos_done(client, message):
    chat_id = message.chat.id
    if chat_id not in user_data or len(user_data[chat_id]["files"]) < 2:
        await message.reply_text("❌ মার্জ করতে কমপক্ষে ২টি ভিডিও পাঠাতে হবে!")
        return

    raw_files = user_data[chat_id]["files"]
    output_filename = user_data[chat_id].get("filename", f"merged_{chat_id}.mp4")

    # মোট সময় বের করা
    total_duration = sum(get_video_duration(f) for f in raw_files)
    if total_duration <= 0:
        total_duration = 10

    status_msg = await message.reply_text("⚡ **মার্জিং শুরু হচ্ছে... প্রোগ্রেস লোড হচ্ছে...**")

    try:
        cmd = ["ffmpeg", "-y"]
        filter_complex = ""
        concat_inputs = ""

        for idx, file_path in enumerate(raw_files):
            cmd.extend(["-i", file_path])
            dur = get_video_duration(file_path)
            has_aud = check_has_audio(file_path)

            filter_complex += (
                f"[{idx}:v]scale=1280:720:force_original_aspect_ratio=decrease,"
                f"pad=1280:720:(ow-iw)/2:(oh-ih)/2,setsar=1,fps=30[v{idx}];"
            )

            if has_aud:
                filter_complex += f"[{idx}:a]aformat=sample_fmts=fltp:sample_rates=44100:channel_layouts=stereo[a{idx}];"
            else:
                filter_complex += f"aevalsrc=0:d={dur}[a{idx}];"

            concat_inputs += f"[v{idx}][a{idx}]"

        filter_complex += f"{concat_inputs}concat=n={len(raw_files)}:v=1:a=1[outv][outa]"

        cmd.extend([
            "-filter_complex", filter_complex,
            "-map", "[outv]",
            "-map", "[outa]",
            "-c:v", "libx264",
            "-preset", "ultrafast",       # দ্রুততম স্পিড
            "-crf", "25",
            "-c:a", "aac",
            "-b:a", "128k",
            "-progress", "pipe:1",
            "-movflags", "+faststart",
            output_filename
        ])

        proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL
        )

        last_update_time = time.time()
        speed_str = "1.0x"

        # ২. নিরাপদ প্রোগ্রেস রিডার লুপ (N/A এরর মুক্ত)
        while True:
            line = await proc.stdout.readline()
            if not line:
                break

            line_str = line.decode('utf-8', errors='ignore').strip()

            if line_str.startswith("speed="):
                s_val = line_str.split("=")[1].strip()
                if s_val and s_val != "N/A":
                    speed_str = s_val

            if line_str.startswith("out_time_us="):
                val_str = line_str.split("=")[1].strip()

                # N/A বা নন-ডিজিট ডাটা আসলে স্কিপ করবে যাতে ক্র্যাশ না করে
                if not val_str.isdigit():
                    continue

                us = int(val_str)
                current_secs = us / 1_000_000

                now = time.time()
                # প্রতি ৩.৫ সেকেন্ড পর মেসেজ আপডেট হবে
                if (now - last_update_time >= 3.5):
                    percent = min(99.0, (current_secs / total_duration) * 100)
                    progress_blocks = "[{0}{1}]".format(
                        ''.join(["■" for _ in range(int(percent / 10))]),
                        ''.join(["□" for _ in range(10 - int(percent / 10))])
                    )

                    progress_ui = (
                        f"⚙️ **ভিডিও কনভার্ট ও মার্জ হচ্ছে... (লাইভ)**\n\n"
                        f"{progress_blocks} {percent:.1f}%\n"
                        f"⏱ সময়: `{format_time(current_secs)}` / `{format_time(total_duration)}`\n"
                        f"⚡ এনকোডিং স্পিড: `{speed_str}`\n"
                        f"🎬 মোট ভিডিও: {len(raw_files)}টি"
                    )
                    try:
                        await status_msg.edit_text(progress_ui)
                        last_update_time = now
                    except (MessageNotModified, FloodWait, Exception):
                        pass

        await proc.wait()

        if not os.path.exists(output_filename) or os.path.getsize(output_filename) == 0:
            await status_msg.edit_text("❌ মার্জ ব্যর্থ হয়েছে! ভিডিও ফাইলগুলো ক্রাশড হতে পারে।")
            return

        # ৩. আপলোড প্রসেস
        await status_msg.edit_text("📤 মার্জ সফল! এখন টেলিগ্রামে আপলোড হচ্ছে...")
        duration = get_video_duration(output_filename)
        upload_start = time.time()

        thumb_path = user_data[chat_id].get("thumb")
        if thumb_path and not os.path.exists(thumb_path):
            thumb_path = None

        await message.reply_video(
            video=output_filename,
            duration=duration,
            thumb=thumb_path,
            caption=(
                f"🎬 **মার্জ সম্পন্ন হয়েছে!**\n\n"
                f"📁 মোট ভিডিও: {len(raw_files)}টি\n"
                f"📐 রেজোলিউশন: 720p HD\n"
                f"📊 সাইজ: {os.path.getsize(output_filename)/(1024*1024):.2f} MB\n"
                f"⏱ ভিডিওর সময়: {format_time(duration)}"
            ),
            progress=progress_bar,
            progress_args=(status_msg, upload_start, "📤 আপলোড হচ্ছে...")
        )

        await status_msg.delete()

    except Exception as e:
        await message.reply_text(f"❌ এরর দেখা দিয়েছে: {str(e)}")

    finally:
        # ফাইল ডিলিট ও ক্লিনআপ (সেট করা থাম্বেল অটো-রিমুভ হবে না, পরের মার্জেও কাজ করবে)
        if chat_id in user_data:
            for path in user_data[chat_id].get("files", []):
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


# --- ৯. ২৪/৭ নেভার-স্টপ অটো-রিকভারি রানার ---
async def start_bot_forever():
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda l, ctx: print(f"⚠️ লুপ ওয়ার্নিং: {ctx.get('message')}"))

    while True:
        try:
            await app.start()
            print(
                f"🚀 বট সম্পূর্ণভাবে ফিক্সড, হাই-স্পিড ও ২৪/৭ মোডে প্রস্তুত! "
                f"(TgCrypto: {'ON' if HAS_TGCRYPTO else 'OFF'} | Aiohttp: {'ON' if HAS_AIOHTTP else 'OFF'})"
            )
            await idle()
            break  # সিস্টেম সিগন্যালে (SIGINT/SIGTERM) ক্লিন এক্সিট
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

import os
import time
import subprocess
import asyncio
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler

try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

from pyrogram import Client, filters
from pyrogram.types import Message
from pyrogram.errors import MessageNotModified, FloodWait

# FFmpeg অটো-সেটআপ
try:
    import static_ffmpeg
    static_ffmpeg.add_paths()
except ImportError:
    pass

# --- Render হেলথ চেক ওয়েব সার্ভার ---
class HealthCheckHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"Bot is running!")

    def log_message(self, format, *args):
        pass

def run_health_server():
    port = int(os.environ.get("PORT", 8080))
    server = HTTPServer(("0.0.0.0", port), HealthCheckHandler)
    server.serve_forever()

threading.Thread(target=run_health_server, daemon=True).start()

# --- আপনার ভেরিয়েবলসমূহ ---
API_ID = "19234664"
API_HASH = "29c2f3b3d115cf1b0231d816deb271f5"
BOT_TOKEN = "8876597863:AAHs9QRv8q37xCOkZpLomVwB-qpNJFqR2MQ"
MAX_LIMIT = 2000 * 1024 * 1024  # ২জিবি লিমিট (বাইটসে)

app = Client("video_merger_v6", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN)

user_data = {}

if not os.path.exists("downloads"):
    os.makedirs("downloads")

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

# --- ফাংশন ৩: ডাউনলোড ও আপলোড প্রোগ্রেস বার ---
async def progress_bar(current, total, status_msg, start_time, action):
    now = time.time()
    diff = now - start_time
    if round(diff % 4.0) == 0 or current == total:
        percentage = current * 100 / total
        speed = current / (diff if diff > 0 else 1)
        
        progress = "[{0}{1}]".format(
            ''.join(["■" for _ in range(int(percentage / 10))]),
            ''.join(["□" for _ in range(10 - int(percentage / 10))])
        )
        
        tmp = (f"**{action}**\n\n"
               f"{progress} {round(percentage, 2)}%\n"
               f"📊 সাইজ: {current/1024/1024:.2f}MB / {total/1024/1024:.2f}MB\n"
               f"🚀 স্পিড: {speed/1024:.2f} KB/s")
        try:
            await status_msg.edit_text(tmp)
        except (MessageNotModified, FloodWait, Exception):
            pass

# --- ৪. স্টার্ট কমান্ড ---
@app.on_message(filters.command("start"))
async def start(client, message):
    chat_id = message.chat.id
    user_data[chat_id] = {
        "files": [], 
        "total_size": 0, 
        "thumb": None, 
        "filename": f"merged_{chat_id}.mp4"
    }
    
    welcome_text = (
        "👋 **ভিডিও মার্জার বটে স্বাগতম!**\n\n"
        "🎬 **ব্যবহারবিধি:**\n"
        "১. আপনার ভিডিওগুলো একে একে পাঠান।\n"
        "২. সব পাঠানো হলে **Done** লিখুন।\n"
        "৩. বট সব ভিডিওকে **একই রেজোলিউশনে লাইভ প্রোগ্রেস সহ** পারফেক্টলি জোড়া লাগিয়ে দেবে।\n\n"
        "⚙️ **কমান্ড:**\n"
        "✏️ `/setname <নাম>` - ফাইলের নাম পরিবর্তন।\n"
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
            user_data[chat_id] = {"files": [], "total_size": 0}
        user_data[chat_id]["filename"] = new_name
        await message.reply_text(f"✅ ফাইলের নাম সেট করা হয়েছে: `{new_name}`")
    else:
        await message.reply_text("উদাহরণ: `/setname My_Movie.mp4`")

# --- ৬. বাতিল করা ---
@app.on_message(filters.command("cancel"))
async def cancel_process(client, message):
    chat_id = message.chat.id
    if chat_id in user_data:
        for path in user_data[chat_id].get("files", []):
            if os.path.exists(path): 
                os.remove(path)
        del user_data[chat_id]
        await message.reply_text("❌ সব প্রসেস বাতিল করা হয়েছে।")
    else:
        await message.reply_text("কোনো প্রসেস রানিং নেই।")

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

    await status_msg.edit_text(
        f"✅ ভিডিও {len(user_data[chat_id]['files'])}টি যুক্ত হয়েছে।\n\n"
        f"📊 মোট সাইজ: {used_mb:.2f} MB (খালি: {remaining_mb:.2f} MB)\n\n"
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

        await message.reply_video(
            video=output_filename,
            duration=duration,
            thumb=user_data[chat_id].get("thumb"),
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
        # ফাইল ডিলিট ও ক্লিনআপ
        if chat_id in user_data:
            for path in user_data[chat_id].get("files", []):
                if os.path.exists(path): 
                    os.remove(path)
            user_data[chat_id]["files"] = []
            user_data[chat_id]["total_size"] = 0
            
        if os.path.exists(output_filename):
            os.remove(output_filename)

print("🚀 বট সম্পূর্ণভাবে ফিক্সড ও প্রস্তুত!")
app.run()

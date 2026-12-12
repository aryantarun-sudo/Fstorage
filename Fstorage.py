import os
import time
import asyncio
import itertools
from aiohttp import web
from pyrogram import Client
from pyrogram.errors import FloodWait

# ==========================================
# 1. अपनी Telegram डिटेल्स यहाँ भरें (या Environment Variables से लें)
# ==========================================
API_ID = int(os.environ.get("API_ID", 35674183))
API_HASH = os.environ.get("API_HASH", "400d4b17b3eacbc3e37faf0a6faa685a")
CHANNEL_ID = int(os.environ.get("CHANNEL_ID", -1005836284214))


# यदि Environment Variable में BOT_TOKENS नहीं हैं, तो नीचे लिस्ट से लेगा
ENV_TOKENS = os.environ.get("BOT_TOKENS", "")
if ENV_TOKENS:
    BOT_TOKENS = [t.strip() for t in ENV_TOKENS.split(",") if t.strip()]
else:
    BOT_TOKENS = [
    "9228432331:AAF-yzfzZhNeM5_hiR8zxscQN1GqcLIFdfU",
    "9228432331:AAF-yzfzZhNeM5_hiR8zxscQN1GqcLIFdfU",
    "9254744494:AAGgxRIUVNUOUu-h7gqy2Q868uichJMVjao",
    "9254744494:AAGgxRIUVNUOUu-h7gqy2Q868uichJMVjao",
    "9276571394:AAHBBMKwT-G9ldmHGFvzogsECbWCgo2I_ps",

]


# ==========================================
# 2. Multi-Bot क्लाइंट और Metadata कैश
# ==========================================
active_clients = []
bot_cycler = None
msg_cache = {}
CACHE_TTL = 1800

async def home_handler(request):
    return web.Response(text=f"High-Speed Fstorage Live! Active Bots: {len(active_clients)}")

async def get_cached_message(bot, msg_id):
    now = time.time()
    cache_key = f"{id(bot)}_{msg_id}"
    if cache_key in msg_cache:
        msg, expiry = msg_cache[cache_key]
        if now < expiry:
            return msg

    msg = await bot.get_messages(CHANNEL_ID, msg_id)
    if msg and msg.media:
        msg_cache[cache_key] = (msg, now + CACHE_TTL)
    return msg

async def stream_handler(request):
    if not bot_cycler:
        return web.Response(status=503, text="Bots connecting, retry in 10s...")

    try:
        msg_id = int(request.match_info['msg_id'])
    except ValueError:
        return web.Response(status=400, text="Invalid Message ID")

    active_bot = next(bot_cycler)

    try:
        msg = await get_cached_message(active_bot, msg_id)
    except Exception as e:
        return web.Response(status=500, text=f"Telegram Error: {str(e)}")

    if not msg or not msg.media:
        return web.Response(status=404, text="File not found in channel")

    media = getattr(msg, msg.media.value)
    file_size = media.file_size
    file_name = getattr(media, "file_name", f"video_{msg_id}.mp4")

    mime_type = "video/mp4"
    if file_name.endswith(".m3u8"):
        mime_type = "application/vnd.apple.mpegurl"
    elif file_name.endswith(".ts"):
        mime_type = "video/mp2t"
    elif file_name.endswith(".mkv"):
        mime_type = "video/x-matroska"

    range_header = request.headers.get("Range")
    offset = 0
    limit = file_size - 1

    if range_header:
        bytes_range = range_header.replace("bytes=", "").split("-")
        offset = int(bytes_range[0])
        if len(bytes_range) > 1 and bytes_range[1]:
            limit = int(bytes_range[1])

    chunk_length = limit - offset + 1
    status = 206 if range_header else 200
    disposition = "attachment" if request.query.get("dl") == "1" else "inline"

    headers = {
        "Content-Type": mime_type,
        "Accept-Ranges": "bytes",
        "Content-Length": str(chunk_length),
        "Content-Disposition": f'{disposition}; filename="{file_name}"',
        "Access-Control-Allow-Origin": "*",
    }
    if range_header:
        headers["Content-Range"] = f"bytes {offset}-{limit}/{file_size}"

    response = web.StreamResponse(status=status, headers=headers)
    await response.prepare(request)

    # ==========================================
    # 3. डायरेक्ट Zero-Lag MTProto स्ट्रीमिंग (बिना Queue अटकाव के)
    # ==========================================
    chunk_size = 1024 * 1024  # 1MB ब्लॉक
    start_chunk = offset // chunk_size
    skip_bytes = offset % chunk_size
    bytes_sent = 0

    try:
        async for chunk in active_bot.stream_media(msg, offset=start_chunk):
            if skip_bytes > 0:
                chunk = chunk[skip_bytes:]
                skip_bytes = 0

            if bytes_sent + len(chunk) > chunk_length:
                chunk = chunk[:chunk_length - bytes_sent]

            await response.write(chunk)
            bytes_sent += len(chunk)

            if bytes_sent >= chunk_length:
                break
    except (asyncio.CancelledError, ConnectionResetError):
        pass
    except Exception as e:
        print(f"Stream interrupted: {e}")

    try:
        await response.write_eof()
    except Exception:
        pass

    return response

async def connect_bots():
    global bot_cycler
    for idx, token in enumerate(BOT_TOKENS):
        client = Client(
            name=f"bot_worker_{idx}",
            api_id=API_ID,
            api_hash=API_HASH,
            bot_token=token.strip(),
            in_memory=True
        )
        try:
            await client.start()
            active_clients.append(client)
            bot_cycler = itertools.cycle(active_clients)
            print(f"Bot {idx + 1} Connected!")
            await asyncio.sleep(1.5)
        except FloodWait as e:
            print(f"Bot {idx + 1} FloodWait: {e.value}s")
            await asyncio.sleep(e.value + 2)
            await client.start()
            active_clients.append(client)
            bot_cycler = itertools.cycle(active_clients)
        except Exception as e:
            print(f"Bot {idx + 1} Error: {e}")

async def start_server():
    app = web.Application()
    app.router.add_get("/", home_handler)
    app.router.add_get("/stream/{msg_id}", stream_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT", 8080))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"Server LIVE on port {port}!")

    await connect_bots()
    await asyncio.Event().wait()

if __name__ == "__main__":
    asyncio.run(start_server())

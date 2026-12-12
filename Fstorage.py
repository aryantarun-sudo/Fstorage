import os
import asyncio
import itertools
from aiohttp import web
from pyrogram import Client

API_ID = 35674183                  # अपना api_id (सिर्फ नंबर)
API_HASH = "400d4b17b3eacbc3e37faf0a6faa685a"    # अपना api_hash
CHANNEL_ID = -1005836284214        # अपना Private Channel ID

# अपने सभी 5-6 बॉट्स के टोकन यहाँ डालें (सभी चैनल में Admin होने चाहिए)
BOT_TOKENS = [
    "9228432331:AAF-yzfzZhNeM5_hiR8zxscQN1GqcLIFdfU",
    "9228432331:AAF-yzfzZhNeM5_hiR8zxscQN1GqcLIFdfU",
    "9254744494:AAGgxRIUVNUOUu-h7gqy2Q868uichJMVjao",
    "9254744494:AAGgxRIUVNUOUu-h7gqy2Q868uichJMVjao",
    "9276571394:AAHBBMKwT-G9ldmHGFvzogsECbWCgo2I_ps",

]

# ==========================================
# 2. Multi-Bot क्लाइंट इनिशियलाइज़ेशन
# ==========================================
clients = []
for idx, token in enumerate(BOT_TOKENS):
    client = Client(
        name=f"bot_worker_{idx}",
        api_id=API_ID,
        api_hash=API_HASH,
        bot_token=token.strip(),
        in_memory=True
    )
    clients.append(client)

bot_cycler = itertools.cycle(clients)

async def home_handler(request):
    return web.Response(text="Fstorage Multi-Bot Server is LIVE!")

async def stream_handler(request):
    try:
        msg_id = int(request.match_info['msg_id'])
    except ValueError:
        return web.Response(status=400, text="Invalid Message ID")

    active_bot = next(bot_cycler)

    try:
        msg = await active_bot.get_messages(CHANNEL_ID, msg_id)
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

    chunk_size = 1024 * 1024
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
    except Exception:
        pass

    await response.write_eof()
    return response

async def start_server():
    print("Starting all Telegram Bots...")
    for idx, c in enumerate(clients):
        await c.start()
        print(f"Bot {idx + 1} Connected!")

    app = web.Application()
    app.router.add_get("/", home_handler)
    app.router.add_get("/stream/{msg_id}", stream_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT", 8080))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"High-Speed Multi-Bot Server is LIVE on port {port}!")
    await asyncio.Event().wait()

if __name__ == "__main__":
    asyncio.run(start_server())

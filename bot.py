import os
import re
import time
import json
import asyncio
import tempfile
import logging
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager
from typing import Optional, Dict, Any

import httpx
import psycopg2
from psycopg2.extras import RealDictCursor
import edge_tts
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse, JSONResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo
from telegram.ext import Application, CommandHandler, MessageHandler, filters, ContextTypes

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("pipsense")

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
DATABASE_URL = os.getenv("DATABASE_URL", "")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
TWELVE_DATA_API_KEY = os.getenv("TWELVE_DATA_API_KEY", "")
WEBAPP_URL = os.getenv("WEBAPP_URL", "")
OWNER_CHAT_ID = os.getenv("OWNER_CHAT_ID", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.5-flash")

tg_app: Optional[Application] = None

# Smart caches
CANDLE_CACHE: Dict[str, Dict[str, Any]] = {}
CANDLE_TTL_SEC = 45
BINANCE_TTL_SEC = 10
NEWS_CACHE: Dict[str, Any] = {"ts": 0, "items": []}
NEWS_TTL_SEC = 1800  # 30 minutes

BINANCE_MAP = {
    "BTC/USD": "BTCUSDT",
    "ETH/USD": "ETHUSDT",
    "SOL/USD": "SOLUSDT",
    "BNB/USD": "BNBUSDT",
    "XRP/USD": "XRPUSDT",
}
BINANCE_INTERVAL_MAP = {
    "1min": "1m", "5min": "5m", "15min": "15m",
    "1h": "1h", "4h": "4h", "1day": "1d",
}


def get_db():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL env variable is missing")
    return psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor)


def init_db():
    if not DATABASE_URL:
        logger.warning("DATABASE_URL not set; running without DB init")
        return
    try:
        schema_path = os.path.join(os.path.dirname(__file__), "schema.sql")
        with get_db() as conn:
            with conn.cursor() as cur:
                if os.path.exists(schema_path):
                    with open(schema_path, "r", encoding="utf-8") as f:
                        cur.execute(f.read())
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS price_alerts (
                        id SERIAL PRIMARY KEY,
                        symbol TEXT NOT NULL,
                        condition TEXT NOT NULL,
                        target_price NUMERIC(14, 5) NOT NULL,
                        note TEXT DEFAULT '',
                        triggered BOOLEAN DEFAULT FALSE,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    );
                """)
            conn.commit()
        logger.info("Neon PostgreSQL schema verified.")
    except Exception as e:
        logger.error("DB init error: %s", e)


def clean_text_for_bangla_tts(text: str) -> str:
    """Converts numbers, decimals, and Forex terms so TTS speaks cleanly (no 'পুটকি'!)."""
    t = re.sub(r"<svg[\s\S]*?</svg>", " নিচে একটি ডায়াগ্রাম দেওয়া হয়েছে। ", text, flags=re.IGNORECASE)
    t = re.sub(r"```[\s\S]*?```", " ", t)
    t = re.sub(r"[*_`#>|]", " ", t)
    replacements = [
        ("XAU/USD", "গোল্ড ইউ এস ডি"),
        ("XAG/USD", "সিলভার ইউ এস ডি"),
        ("EUR/USD", "ইউরো ইউ এস ডি"),
        ("GBP/USD", "পাউন্ড ইউ এস ডি"),
        ("USD/JPY", "ডলার ইয়েন"),
        ("BTC/USD", "বিটকয়েন ইউ এস ডি"),
        ("ETH/USD", "ইথেরিয়াম ইউ এস ডি"),
        ("WTI/USD", "অয়েল"),
        ("RSI", "আর এস আই"),
        ("EMA", "ই এম এ"),
        ("SMA", "এস এম এ"),
        ("MACD", "ম্যাকডি"),
        ("VWAP", "ভি ওয়্যাপ"),
        ("ADX", "এ ডি এক্স"),
        ("ATR", "এ টি আর"),
        ("CCI", "সি সি আই"),
        ("S/R", "সাপোর্ট ও রেজিস্ট্যান্স"),
        ("SL", "স্টপ লস"),
        ("TP", "টেক প্রফিট"),
        ("RR", "রিস্ক রিওয়ার্ড"),
        ("PnL", "প্রফিট অ্যান্ড লস"),
        ("NFP", "এন এফ পি"),
        ("CPI", "সি পি আই"),
        ("FOMC", "এফ ও এম সি"),
        ("USD", "ডলার"),
        ("EUR", "ইউরো"),
        ("GBP", "পাউন্ড"),
        ("JPY", "ইয়েন"),
        ("BD Time", "বাংলাদেশ সময়"),
    ]
    for k, v in replacements:
        t = re.sub(rf"\b{re.escape(k)}\b", v, t, flags=re.IGNORECASE)

    # Convert decimal point between digits into " পয়েন্ট " so TTS never reads it awkwardly
    t = re.sub(r"(\d)\.(\d)", r"\1 পয়েন্ট \2", t)
    t = t.replace("$", " ডলার ").replace("%", " পারসেন্ট ")
    t = t.replace("1:2", " এক অনুপাত দুই ")
    t = t.replace("1:", " এক অনুপাত ")
    t = re.sub(r"[•→←⤢⤡★☆⚡🎯🔥🎙️📚📒⚙️🔐💰🎛️📊🧠💡✅❌⚠️🎉😊😅🤔]", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t[:750]


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    kb = [[InlineKeyboardButton("🚀 PipSense AI অ্যাপ খোলো", web_app=WebAppInfo(url=WEBAPP_URL))]] if WEBAPP_URL else None
    await update.message.reply_text(
        "হাই বন্ধু! 😊 আমি PipSense AI — তোমার ফরেক্স লার্নিং ও ডেমো টার্মিনাল।\n"
        f"(তোমার Chat ID: `{chat_id}`)",
        reply_markup=InlineKeyboardMarkup(kb) if kb else None,
        parse_mode="Markdown"
    )


async def cmd_recap(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = "চলো আগের দিনের পড়াটা একটু রিক্যাপ করি! অ্যাপে ঢুকে রিক্যাপ শুরু করো।"
    if DATABASE_URL:
        try:
            with get_db() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT last_lesson_id, xp, streak FROM user_progress WHERE user_id='owner'")
                    row = cur.fetchone()
                    if row:
                        msg = f"📚 সর্বশেষ লিসন: {row['last_lesson_id']} | ⭐ XP: {row['xp']} | 🔥 স্ট্রিক: {row['streak']} দিন"
        except Exception as e:
            logger.error("Recap error: %s", e)
    await update.message.reply_text(msg)


async def ask_gemini(prompt: str, chart_context: str = "", image_base64: str = "", image_mime: str = "image/jpeg", mode: str = "tutor") -> str:
    if not GEMINI_API_KEY:
        return "Render-এ GEMINI_API_KEY সেট করা নেই।"

    diagram_rule = (
        "যদি ইউজার ছবি, ডায়াগ্রাম বা চিত্র দিয়ে বোঝাতে বলে, অথবা কোনো ভিজ্যুয়াল কনসেপ্ট বোঝাতে ডায়াগ্রাম সত্যিই কাজে লাগে, "
        "তাহলে পরিষ্কার ইনলাইন `<svg viewBox=\"0 0 360 180\" ...>...</svg>` ডায়াগ্রাম তৈরি করে উত্তরের সাথে দাও (ডার্ক ব্যাকগ্রাউন্ড #0d1117, সবুজ #10b981, লাল #ef4444, সাদা/হালকা টেক্সট)।"
    )
    if mode == "reexplain":
        sys_prompt = (
            "তুমি নাবা, একজন বন্ধুত্বপূর্ণ ও বুদ্ধিমতী মেয়ে বাংলা ফরেক্স ট্রেডিং টিউটর। "
            "ইউজার আগের কথা বুঝতে পারেনি। এবার সম্পূর্ণ নতুনভাবে ও দৈনন্দিন জীবনের সহজ উদাহরণে শুদ্ধ, স্পষ্ট ও স্বাভাবিক বাংলায় বোঝাও। "
            "ইংরেজি টার্মের অর্থ পাশে বাংলায় বলো। " + diagram_rule + " " + chart_context
        )
    elif mode == "diagram":
        sys_prompt = (
            "তুমি নাবা, একজন বাংলা ফরেক্স ট্রেডিং টিউটর। "
            "ইউজারের প্রশ্নের জন্য অবশ্যই একটি পরিষ্কার ও সুন্দর `<svg viewBox=\"0 0 360 190\" xmlns=\"http://www.w3.org/2000/svg\">...</svg>` "
            "ডায়াগ্রাম বানাও এবং নিচে সহজ বাংলায় ৩–৪ লাইনে ব্যাখ্যা দাও। " + chart_context
        )
    elif mode == "news":
        sys_prompt = (
            "তুমি নাবা, একজন বাংলা ফরেক্স ট্রেডিং টিউটর। "
            "প্রদত্ত ইকোনমিক নিউজটি সহজ বাংলায় বোঝাও: ১) এই নিউজটা কী? ২) এর প্রভাবে সংশ্লিষ্ট কারেন্সি/গোল্ড কীভাবে নড়তে পারে? ৩) নতুন ট্রেডারদের এই সময় কী করা উচিত? সংক্ষেপে গুছিয়ে বলো।"
        )
    else:
        sys_prompt = (
            "তুমি নাবা, একজন বন্ধুত্বপূর্ণ, স্মার্ট ও স্বাভাবিক মেয়ে বাংলা ফরেক্স ট্রেডিং টিউটর। "
            "একদম মানুষের মতো শুদ্ধ ও প্রাঞ্জল বাংলায় উত্তর দাও। অপ্রয়োজনীয় বড় প্যারাগ্রাফ লিখবে না। "
            "শেষে ১টি ছোট চিন্তা করার মতো উল্টো প্রশ্ন করো। " + diagram_rule + " " + chart_context
        )

    parts = [{"text": f"{sys_prompt}\n\nইউজার: {prompt}"}]
    if image_base64:
        clean_b64 = image_base64.split(",", 1)[-1]
        parts.append({"inline_data": {"mime_type": image_mime or "image/jpeg", "data": clean_b64}})

    # Use active model (default gemini-3.5-flash; fallback to gemini-3.5-flash-lite if needed)
    models_to_try = [GEMINI_MODEL]
    for fb in ("gemini-3.5-flash-lite", "gemini-3.1-flash-lite"):
        if fb not in models_to_try:
            models_to_try.append(fb)

    payload = {"contents": [{"parts": parts}]}
    last_err = ""
    async with httpx.AsyncClient(timeout=40) as client:
        for mdl in models_to_try:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{mdl}:generateContent?key={GEMINI_API_KEY}"
            try:
                r = await client.post(url, json=payload)
                if r.status_code == 200:
                    data = r.json()
                    txt = data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                    if txt:
                        return txt
                last_err = f"{mdl} -> {r.status_code}"
                if r.status_code not in (404, 429, 503):
                    break
            except Exception as e:
                last_err = str(e)
    return f"Gemini API এরর ({last_err})। অনুগ্রহ করে Render-এ GEMINI_API_KEY চেক করো।"


async def handle_tg_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    reply = await ask_gemini(update.message.text or "")
    plain = re.sub(r"<svg[\s\S]*?</svg>", "[ডায়াগ্রাম অ্যাপে দেখো]", reply, flags=re.IGNORECASE)
    await update.message.reply_text(plain[:4000])


async def fetch_binance_candles(symbol: str, interval: str, outputsize: int = 120):
    b_sym = BINANCE_MAP.get(symbol)
    if not b_sym:
        return None
    b_int = BINANCE_INTERVAL_MAP.get(interval, "5m")
    url = "https://api.binance.com/api/v3/klines"
    params = {"symbol": b_sym, "interval": b_int, "limit": min(250, max(40, outputsize))}
    async with httpx.AsyncClient(timeout=15) as client:
        r = await client.get(url, params=params)
        if r.status_code != 200:
            return None
        candles = [
            {"t": int(row[0]), "o": float(row[1]), "h": float(row[2]), "l": float(row[3]), "c": float(row[4]), "v": float(row[5])}
            for row in r.json()
        ]
        return {"source": "live_binance", "symbol": symbol, "interval": interval, "candles": candles}


async def fetch_twelvedata_candles(symbol: str, interval: str, outputsize: int = 120):
    if not TWELVE_DATA_API_KEY:
        return {"source": "no_key", "message": "Render-এ TWELVE_DATA_API_KEY সেট করা নেই।", "candles": []}
    url = "https://api.twelvedata.com/time_series"
    params = {
        "symbol": symbol, "interval": interval,
        "outputsize": min(180, max(40, outputsize)),
        "timezone": "Asia/Dhaka", "format": "JSON", "apikey": TWELVE_DATA_API_KEY
    }
    async with httpx.AsyncClient(timeout=20) as client:
        r = await client.get(url, params=params)
        data = r.json()
        if "values" not in data:
            return {"source": "api_error", "message": data.get("message", "Twelve Data error"), "candles": []}
        candles = []
        for row in reversed(data["values"]):
            dt_str = row["datetime"]
            try:
                fmt = "%Y-%m-%d %H:%M:%S" if " " in dt_str else "%Y-%m-%d"
                dt = datetime.strptime(dt_str, fmt).replace(tzinfo=timezone(timedelta(hours=6)))
                ts = int(dt.timestamp() * 1000)
            except Exception:
                ts = int(time.time() * 1000)
            candles.append({
                "t": ts, "o": float(row["open"]), "h": float(row["high"]),
                "l": float(row["low"]), "c": float(row["close"]),
                "v": float(row.get("volume", 0) or 0)
            })
        return {"source": "live_twelvedata", "symbol": symbol, "interval": interval, "candles": candles}


async def fetch_forexfactory_news():
    now = time.time()
    if NEWS_CACHE["items"] and (now - NEWS_CACHE["ts"] < NEWS_TTL_SEC):
        return NEWS_CACHE["items"]
    url = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
    items = []
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            r = await client.get(url, headers={"User-Agent": "Mozilla/5.0"})
            if r.status_code == 200:
                raw = r.json()
                bd_tz = timezone(timedelta(hours=6))
                for ev in raw:
                    dt_raw = ev.get("date", "")
                    bd_str = dt_raw
                    try:
                        dt = datetime.fromisoformat(dt_raw.replace("Z", "+00:00")).astimezone(bd_tz)
                        bd_str = dt.strftime("%a %d %b, %I:%M %p BD")
                    except Exception:
                        pass
                    items.append({
                        "title": ev.get("title", ""),
                        "country": ev.get("country", "ALL"),
                        "impact": ev.get("impact", "Low"),
                        "date_bd": bd_str,
                        "forecast": ev.get("forecast", ""),
                        "previous": ev.get("previous", "")
                    })
                NEWS_CACHE["ts"] = now
                NEWS_CACHE["items"] = items
    except Exception as e:
        logger.warning("ForexFactory news fetch error: %s", e)
    return NEWS_CACHE["items"]


async def alert_watcher_loop():
    while True:
        await asyncio.sleep(60)
        if not DATABASE_URL or not tg_app or not OWNER_CHAT_ID:
            continue
        try:
            with get_db() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT * FROM price_alerts WHERE triggered = FALSE LIMIT 10")
                    alerts = cur.fetchall()
            for a in alerts:
                sym = a["symbol"]
                res = await fetch_binance_candles(sym, "1min", 5) if sym in BINANCE_MAP else await fetch_twelvedata_candles(sym, "1min", 5)
                if not res or not res.get("candles"):
                    continue
                last_p = float(res["candles"][-1]["c"])
                target = float(a["target_price"])
                hit = (a["condition"] == ">=" and last_p >= target) or (a["condition"] == "<=" and last_p <= target)
                if hit:
                    with get_db() as conn:
                        with conn.cursor() as cur:
                            cur.execute("UPDATE price_alerts SET triggered = TRUE WHERE id = %s", (a["id"],))
                        conn.commit()
                    await tg_app.bot.send_message(
                        chat_id=OWNER_CHAT_ID,
                        text=f"🔔 Price Alert!\nপেয়ার: {sym}\nদাম: {last_p}\nটার্গেট: {a['condition']} {target}"
                    )
        except Exception as e:
            logger.error("Alert watcher error: %s", e)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global tg_app
    init_db()
    watcher_task = None
    if BOT_TOKEN:
        try:
            tg_app = Application.builder().token(BOT_TOKEN).build()
            tg_app.add_handler(CommandHandler("start", cmd_start))
            tg_app.add_handler(CommandHandler("recap", cmd_recap))
            tg_app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_tg_text))
            await tg_app.initialize()
            await tg_app.start()
            asyncio.create_task(tg_app.updater.start_polling(drop_pending_updates=True))
            watcher_task = asyncio.create_task(alert_watcher_loop())
            logger.info("Telegram bot polling started.")
        except Exception as e:
            logger.error("Telegram init error: %s", e)
    yield
    if watcher_task:
        watcher_task.cancel()
    if tg_app:
        try:
            await tg_app.updater.stop()
            await tg_app.stop()
            await tg_app.shutdown()
        except Exception:
            pass


app = FastAPI(title="PipSense AI Pro", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/")
async def serve_app():
    html_path = os.path.join(os.path.dirname(__file__), "webapp.html")
    if os.path.exists(html_path):
        return FileResponse(html_path)
    return JSONResponse({"status": "ok", "app": "PipSense AI Pro"})


@app.get("/manifest.json")
async def serve_manifest():
    p = os.path.join(os.path.dirname(__file__), "manifest.json")
    if os.path.exists(p):
        return FileResponse(p, media_type="application/manifest+json")
    return JSONResponse({
        "id": "/",
        "name": "PipSense AI — ফরেক্স লার্নিং ও ডেমো টার্মিনাল",
        "short_name": "PipSense AI",
        "start_url": "/",
        "scope": "/",
        "display": "standalone",
        "background_color": "#0b0e14",
        "theme_color": "#10b981",
        "orientation": "any",
        "icons": [
            {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png", "purpose": "any maskable"},
            {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png", "purpose": "any maskable"}
        ]
    })


@app.get("/icon-192.png")
async def serve_icon_192():
    p = os.path.join(os.path.dirname(__file__), "icon-192.png")
    if os.path.exists(p):
        return FileResponse(p, media_type="image/png")
    raise HTTPException(status_code=404, detail="icon-192.png not found")


@app.get("/icon-512.png")
async def serve_icon_512():
    p = os.path.join(os.path.dirname(__file__), "icon-512.png")
    if os.path.exists(p):
        return FileResponse(p, media_type="image/png")
    raise HTTPException(status_code=404, detail="icon-512.png not found")


@app.get("/sw.js")
async def serve_sw():
    p = os.path.join(os.path.dirname(__file__), "sw.js")
    if os.path.exists(p):
        return FileResponse(p, media_type="application/javascript")
    return Response("self.addEventListener('fetch', () => {});", media_type="application/javascript")


@app.get("/health")
async def health():
    return {
        "status": "alive",
        "gemini_model": GEMINI_MODEL,
        "twelvedata_configured": bool(TWELVE_DATA_API_KEY),
        "gemini_configured": bool(GEMINI_API_KEY),
        "db_configured": bool(DATABASE_URL),
    }


@app.get("/api/candles")
async def get_candles(symbol: str = "EUR/USD", interval: str = "5min", outputsize: int = 120):
    symbol = symbol.strip().upper()
    cache_key = f"{symbol}_{interval}"
    ttl = BINANCE_TTL_SEC if symbol in BINANCE_MAP else CANDLE_TTL_SEC
    now = time.time()
    cached = CANDLE_CACHE.get(cache_key)
    if cached and (now - cached["ts"] < ttl):
        out = dict(cached["data"])
        out["cached"] = True
        return out

    if symbol in BINANCE_MAP:
        data = await fetch_binance_candles(symbol, interval, outputsize)
        if data:
            CANDLE_CACHE[cache_key] = {"ts": now, "data": data}
            return data

    data = await fetch_twelvedata_candles(symbol, interval, outputsize)
    if data.get("candles"):
        CANDLE_CACHE[cache_key] = {"ts": now, "data": data}
    return data


@app.get("/api/news")
async def api_news():
    items = await fetch_forexfactory_news()
    return {"source": "forexfactory" if items else "empty", "count": len(items), "items": items}


class ChatReq(BaseModel):
    prompt: str
    chart_context: str = ""
    image_base64: str = ""
    image_mime: str = "image/jpeg"
    mode: str = "tutor"


@app.post("/api/chat")
async def api_chat(req: ChatReq):
    reply = await ask_gemini(req.prompt, req.chart_context, req.image_base64, req.image_mime, req.mode)
    return {"reply": reply}


class TTSReq(BaseModel):
    text: str
    gender: str = "female"
    rate: float = 1.0


TTS_CACHE: dict[str, bytes] = {}
TTS_CACHE_ORDER: list[str] = []
EDGE_TTS_COOLDOWN_UNTIL = 0.0


@app.post("/api/tts")
async def api_tts(req: TTSReq):
    global EDGE_TTS_COOLDOWN_UNTIL
    voice = "bn-BD-NabanitaNeural" if req.gender == "female" else "bn-BD-PradeepNeural"
    pct = int((max(0.75, min(1.35, req.rate)) - 1.0) * 100)
    rate_str = f"+{pct}%" if pct >= 0 else f"{pct}%"
    clean_text = clean_text_for_bangla_tts(req.text)[:450].strip()
    if not clean_text:
        raise HTTPException(status_code=400, detail="Empty text")

    cache_key = f"{voice}|{rate_str}|{clean_text}"
    if cache_key in TTS_CACHE:
        return Response(content=TTS_CACHE[cache_key], media_type="audio/mpeg", headers={"X-TTS-Cache": "HIT"})

    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".mp3")
    tmp.close()

    audio_bytes = None
    now = time.time()
    if now >= EDGE_TTS_COOLDOWN_UNTIL:
        try:
            communicate = edge_tts.Communicate(clean_text, voice, rate=rate_str)
            await asyncio.wait_for(communicate.save(tmp.name), timeout=4.5)
            if os.path.exists(tmp.name) and os.path.getsize(tmp.name) > 200:
                with open(tmp.name, "rb") as f:
                    audio_bytes = f.read()
        except Exception as e:
            EDGE_TTS_COOLDOWN_UNTIL = now + 600  # 10 min fast-fallback cooldown
            logger.warning("edge-tts slow/failed (%s); switching to fast gTTS for 10m", e)

    if not audio_bytes:
        try:
            from gtts import gTTS
            def _make_gtts():
                gTTS(text=clean_text, lang="bn", slow=False).save(tmp.name)
            await asyncio.wait_for(asyncio.to_thread(_make_gtts), timeout=8.0)
            if os.path.exists(tmp.name) and os.path.getsize(tmp.name) > 200:
                with open(tmp.name, "rb") as f:
                    audio_bytes = f.read()
        except Exception as e:
            logger.error("gTTS failed: %s", e)

    if os.path.exists(tmp.name):
        os.unlink(tmp.name)

    if not audio_bytes:
        raise HTTPException(status_code=500, detail="TTS failed")

    # Save to small in-memory LRU cache (max 60 clips) for instant replay
    TTS_CACHE[cache_key] = audio_bytes
    TTS_CACHE_ORDER.append(cache_key)
    if len(TTS_CACHE_ORDER) > 60:
        old_k = TTS_CACHE_ORDER.pop(0)
        TTS_CACHE.pop(old_k, None)

    return Response(content=audio_bytes, media_type="audio/mpeg", headers={"X-TTS-Cache": "MISS"})


class AlertReq(BaseModel):
    symbol: str
    condition: str = ">="
    target_price: float
    note: str = ""


@app.get("/api/alerts")
async def api_list_alerts():
    if not DATABASE_URL:
        return {"alerts": []}
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM price_alerts ORDER BY id DESC LIMIT 20")
            return {"alerts": cur.fetchall()}


@app.post("/api/alerts")
async def api_add_alert(req: AlertReq):
    if not DATABASE_URL:
        return {"ok": False}
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO price_alerts (symbol, condition, target_price, note) VALUES (%s, %s, %s, %s) RETURNING id",
                (req.symbol.upper(), req.condition, req.target_price, req.note)
            )
            row_id = cur.fetchone()["id"]
        conn.commit()
    return {"ok": True, "id": row_id}


class JournalReq(BaseModel):
    pair: str
    trade_type: str
    lot: float
    entry_price: float = 0
    exit_price: float = 0
    pnl: float
    review: str = ""


@app.post("/api/journal")
async def api_add_journal(req: JournalReq):
    if not DATABASE_URL:
        return {"ok": False}
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO trade_journal (pair, trade_type, lot, entry_price, exit_price, pnl, review)
                   VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id""",
                (req.pair, req.trade_type, req.lot, req.entry_price, req.exit_price, req.pnl, req.review)
            )
            row_id = cur.fetchone()["id"]
        conn.commit()
    return {"ok": True, "id": row_id}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("bot:app", host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
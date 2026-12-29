import os
import time
import json
import asyncio
import tempfile
import logging
from contextlib import asynccontextmanager
from typing import Optional, Dict, Any

import httpx
import psycopg2
from psycopg2.extras import RealDictCursor
import edge_tts
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse, JSONResponse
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

tg_app: Optional[Application] = None

# Smart in-memory cache to protect free API quota (8 calls/min, 800/day on Twelve Data)
CANDLE_CACHE: Dict[str, Dict[str, Any]] = {}
CANDLE_TTL_SEC = 45
BINANCE_TTL_SEC = 10

BINANCE_MAP = {
    "BTC/USD": "BTCUSDT",
    "ETH/USD": "ETHUSDT",
    "SOL/USD": "SOLUSDT",
    "BNB/USD": "BNBUSDT",
    "XRP/USD": "XRPUSDT",
}

BINANCE_INTERVAL_MAP = {
    "1min": "1m",
    "5min": "5m",
    "15min": "15m",
    "1h": "1h",
    "4h": "4h",
    "1day": "1d",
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


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat_id = update.effective_chat.id
    if WEBAPP_URL:
        kb = [[InlineKeyboardButton("🚀 PipSense AI অ্যাপ খোলো", web_app=WebAppInfo(url=WEBAPP_URL))]]
        reply_markup = InlineKeyboardMarkup(kb)
    else:
        reply_markup = None
    await update.message.reply_text(
        "হাই বন্ধু! 😊 আমি PipSense AI — তোমার পার্সোনাল ফরেক্স লার্নিং ও ডেমো ল্যাব।\n"
        "নিচের বাটনে চাপ দিয়ে লাইভ চার্ট, নাবা (বাংলা ভয়েস টিউটর), ড্রয়িং টুলস ও লিসন শুরু করো!\n"
        f"(তোমার Chat ID: `{chat_id}`)",
        reply_markup=reply_markup,
        parse_mode="Markdown"
    )


async def cmd_recap(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = "চলো আগের দিনের পড়াটা একটু রিক্যাপ করি! PipSense AI অ্যাপে গিয়ে 'ভয়েস লার্নিং শুরু' চাপো।"
    if DATABASE_URL:
        try:
            with get_db() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT last_lesson_id, xp, streak FROM user_progress WHERE user_id='owner'")
                    row = cur.fetchone()
                    if row:
                        msg = (
                            f"📚 তোমার সর্বশেষ লিসন নম্বর: {row['last_lesson_id']}\n"
                            f"⭐ মোট XP: {row['xp']} | 🔥 স্ট্রিক: {row['streak']} দিন\n"
                            "চলো আজকে আরও ৫ মিনিট প্র্যাকটিস করি!"
                        )
        except Exception as e:
            logger.error("Recap error: %s", e)
    await update.message.reply_text(msg)


async def ask_gemini(prompt: str, chart_context: str = "", image_base64: str = "", image_mime: str = "image/jpeg", mode: str = "tutor") -> str:
    if not GEMINI_API_KEY:
        return "Render-এ GEMINI_API_KEY সেট করা নেই। Google AI Studio থেকে ফ্রি key বসিয়ে দাও!"

    if mode == "reexplain":
        sys_prompt = (
            "তুমি নাবা, একজন বন্ধুত্বপূর্ণ মেয়ে বাংলা ফরেক্স ট্রেডিং টিউটর। "
            "ইউজার আগের ব্যাখ্যা বুঝতে পারেনি। এবার সম্পূর্ণ নতুনভাবে, দৈনন্দিন জীবনের (যেমন বাজার, দোকান, ক্রিকেট বা রিকশা ভাড়া) "
            "খুব সহজ ১টি উদাহরণ দিয়ে ছোট ও স্পষ্ট বাংলায় বোঝাও। শেষে জিজ্ঞেস করো এবার বুঝতে পেরেছে কি না। "
            f"{chart_context}"
        )
    else:
        sys_prompt = (
            "তুমি নাবা, একজন বন্ধুত্বপূর্ণ ও স্মার্ট মেয়ে বাংলা ফরেক্স ট্রেডিং টিউটর। "
            "একদম সহজ ও ক্যাজুয়াল বাংলায় উত্তর দাও (বড় প্যারাগ্রাফ লিখবে না, গুছিয়ে ছোট করে বলবে)। "
            "প্রতি উত্তরের শেষে ১টি ছোট উল্টো প্রশ্ন করো যাতে ইউজার নিজে চিন্তা করে শেখে। "
            f"{chart_context}"
        )

    parts = [{"text": f"{sys_prompt}\n\nইউজার: {prompt}"}]
    if image_base64:
        clean_b64 = image_base64.split(",", 1)[-1]
        parts.append({"inline_data": {"mime_type": image_mime or "image/jpeg", "data": clean_b64}})

    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-3.5-flash:generateContent?key={GEMINI_API_KEY}"
    payload = {"contents": [{"parts": parts}]}
    try:
        async with httpx.AsyncClient(timeout=35) as client:
            r = await client.post(url, json=payload)
            if r.status_code != 200:
                return f"Gemini API এরর ({r.status_code}): অনুগ্রহ করে Key বা কোটা চেক করো।"
            data = r.json()
            return data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "উত্তর পাওয়া যায়নি।")
    except Exception as e:
        return f"কানেকশন এরর: {str(e)}"


async def handle_tg_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    text = update.message.text or ""
    reply = await ask_gemini(text)
    await update.message.reply_text(reply)


async def fetch_binance_candles(symbol: str, interval: str, outputsize: int = 70):
    b_sym = BINANCE_MAP.get(symbol)
    if not b_sym:
        return None
    b_int = BINANCE_INTERVAL_MAP.get(interval, "5m")
    url = "https://api.binance.com/api/v3/klines"
    params = {"symbol": b_sym, "interval": b_int, "limit": min(120, max(20, outputsize))}
    async with httpx.AsyncClient(timeout=15) as client:
        r = await client.get(url, params=params)
        if r.status_code != 200:
            return None
        rows = r.json()
        candles = []
        for row in rows:
            candles.append({
                "t": int(row[0]),
                "o": float(row[1]),
                "h": float(row[2]),
                "l": float(row[3]),
                "c": float(row[4]),
            })
        return {"source": "live_binance", "symbol": symbol, "interval": interval, "candles": candles}


async def fetch_twelvedata_candles(symbol: str, interval: str, outputsize: int = 70):
    if not TWELVE_DATA_API_KEY:
        return {"source": "no_key", "message": "Render-এ TWELVE_DATA_API_KEY সেট করা নেই।", "candles": []}
    url = "https://api.twelvedata.com/time_series"
    params = {
        "symbol": symbol,
        "interval": interval,
        "outputsize": min(100, max(20, outputsize)),
        "timezone": "Asia/Dhaka",
        "format": "JSON",
        "apikey": TWELVE_DATA_API_KEY
    }
    async with httpx.AsyncClient(timeout=20) as client:
        r = await client.get(url, params=params)
        data = r.json()
        if "values" not in data:
            return {"source": "api_error", "message": data.get("message", "Twelve Data error / limit reached"), "candles": []}
        candles = []
        for row in reversed(data["values"]):
            # Parse Bangladesh timestamp string safely to epoch ms
            from datetime import datetime, timezone, timedelta
            dt_str = row["datetime"]
            try:
                fmt = "%Y-%m-%d %H:%M:%S" if " " in dt_str else "%Y-%m-%d"
                dt = datetime.strptime(dt_str, fmt).replace(tzinfo=timezone(timedelta(hours=6)))
                ts = int(dt.timestamp() * 1000)
            except Exception:
                ts = int(time.time() * 1000)
            candles.append({
                "t": ts,
                "o": float(row["open"]),
                "h": float(row["high"]),
                "l": float(row["low"]),
                "c": float(row["close"]),
            })
        return {"source": "live_twelvedata", "symbol": symbol, "interval": interval, "candles": candles}


async def alert_watcher_loop():
    """Checks pending price alerts every 60s without wasting Twelve Data quota."""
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
                        text=f"🔔 **Price Alert Triggered!**\nপেয়ার: {sym}\nবর্তমান দাম: {last_p}\nটার্গেট ছিল: {a['condition']} {target}\n{a.get('note', '')}",
                        parse_mode="Markdown"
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
            logger.info("Telegram bot polling & alert watcher started.")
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


app = FastAPI(title="PipSense AI Server", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/")
async def serve_app():
    html_path = os.path.join(os.path.dirname(__file__), "webapp.html")
    if os.path.exists(html_path):
        return FileResponse(html_path)
    return JSONResponse({"status": "ok", "app": "PipSense AI", "note": "Upload webapp.html alongside bot.py"})


@app.get("/health")
async def health():
    return {
        "status": "alive",
        "twelvedata_configured": bool(TWELVE_DATA_API_KEY),
        "gemini_configured": bool(GEMINI_API_KEY),
        "db_configured": bool(DATABASE_URL),
    }


@app.get("/api/candles")
async def get_candles(symbol: str = "EUR/USD", interval: str = "5min", outputsize: int = 70):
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


@app.post("/api/tts")
async def api_tts(req: TTSReq):
    voice = "bn-BD-NabanitaNeural" if req.gender == "female" else "bn-BD-PradeepNeural"
    pct = int((max(0.7, min(1.4, req.rate)) - 1.0) * 100)
    rate_str = f"+{pct}%" if pct >= 0 else f"{pct}%"
    clean_text = req.text.replace("*", "").replace("#", "").replace("`", "").strip()[:700]
    if not clean_text:
        raise HTTPException(status_code=400, detail="Empty text")

    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".mp3")
    tmp.close()

    # 1) Try Edge-TTS first (most natural Bengali female/male voice)
    tts_ok = False
    try:
        communicate = edge_tts.Communicate(clean_text, voice, rate=rate_str)
        await communicate.save(tmp.name)
        if os.path.exists(tmp.name) and os.path.getsize(tmp.name) > 200:
            tts_ok = True
    except Exception as e:
        logger.warning("edge-tts failed (%s), switching to gTTS Bengali fallback...", e)

    # 2) Guaranteed Bengali fallback using gTTS (no 403 block on Render)
    if not tts_ok:
        try:
            from gtts import gTTS
            def _make_gtts():
                gTTS(text=clean_text, lang="bn", slow=False).save(tmp.name)
            await asyncio.to_thread(_make_gtts)
            if os.path.exists(tmp.name) and os.path.getsize(tmp.name) > 200:
                tts_ok = True
        except Exception as e:
            logger.error("gTTS fallback also failed: %s", e)

    if not tts_ok:
        if os.path.exists(tmp.name):
            os.unlink(tmp.name)
        raise HTTPException(status_code=500, detail="All Bengali TTS engines failed")

    def iterfile():
        try:
            with open(tmp.name, "rb") as f:
                yield from f
        finally:
            if os.path.exists(tmp.name):
                os.unlink(tmp.name)

    return StreamingResponse(iterfile(), media_type="audio/mpeg")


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
            rows = cur.fetchall()
    return {"alerts": rows}


@app.post("/api/alerts")
async def api_add_alert(req: AlertReq):
    if not DATABASE_URL:
        return {"ok": False, "message": "DATABASE_URL সেট করা নেই।"}
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO price_alerts (symbol, condition, target_price, note) VALUES (%s, %s, %s, %s) RETURNING id",
                (req.symbol.upper(), req.condition, req.target_price, req.note)
            )
            row_id = cur.fetchone()["id"]
        conn.commit()
    return {"ok": True, "id": row_id}


@app.get("/api/settings")
async def api_get_settings():
    if not DATABASE_URL:
        return {"settings": None, "progress": None}
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM app_settings WHERE id=1")
            s = cur.fetchone()
            cur.execute("SELECT * FROM user_progress WHERE user_id='owner'")
            p = cur.fetchone()
    return {"settings": s, "progress": p}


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
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run("bot:app", host="0.0.0.0", port=port)

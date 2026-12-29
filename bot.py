import os
import json
import asyncio
import tempfile
import logging
from contextlib import asynccontextmanager
from typing import Optional

import httpx
import psycopg2
from psycopg2.extras import RealDictCursor
import edge_tts
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, UploadFile, File, Form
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
        with open(schema_path, "r", encoding="utf-8") as f:
            sql = f.read()
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(sql)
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
        "নিচের বাটনে চাপ দিয়ে চার্ট, ভয়েস টিউটর ও লিসন শুরু করো!\n"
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


async def handle_tg_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    text = update.message.text or ""
    if not GEMINI_API_KEY:
        await update.message.reply_text("Gemini API Key সেট করা নেই। Render-এ `GEMINI_API_KEY` যোগ করো।")
        return
    reply = await ask_gemini(text)
    await update.message.reply_text(reply)


async def ask_gemini(prompt: str, chart_context: str = "") -> str:
    if not GEMINI_API_KEY:
        return "Render-এ GEMINI_API_KEY সেট করা নেই।"
    sys_prompt = (
        "তুমি নাবা, একজন বন্ধুত্বপূর্ণ মেয়ে বাংলা ফরেক্স ট্রেডিং টিউটর। "
        "একদম সহজ ও ক্যাজুয়াল বাংলায় উত্তর দাও। প্রতি উত্তরের শেষে ১টি ছোট উল্টো প্রশ্ন করো। "
        f"{chart_context}"
    )
    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key={GEMINI_API_KEY}"
    payload = {"contents": [{"parts": [{"text": f"{sys_prompt}\n\nইউজার: {prompt}"}]}]}
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.post(url, json=payload)
        if r.status_code != 200:
            return f"AI রেসপন্স এরর: {r.status_code}"
        data = r.json()
        return data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "উত্তর পাওয়া যায়নি।")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global tg_app
    init_db()
    if BOT_TOKEN:
        tg_app = Application.builder().token(BOT_TOKEN).build()
        tg_app.add_handler(CommandHandler("start", cmd_start))
        tg_app.add_handler(CommandHandler("recap", cmd_recap))
        tg_app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_tg_text))
        await tg_app.initialize()
        await tg_app.start()
        asyncio.create_task(tg_app.updater.start_polling(drop_pending_updates=True))
        logger.info("Telegram bot polling started.")
    yield
    if tg_app:
        await tg_app.updater.stop()
        await tg_app.stop()
        await tg_app.shutdown()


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
    return {"status": "alive"}


@app.get("/api/candles")
async def get_candles(symbol: str = "EUR/USD", interval: str = "5min", outputsize: int = 60):
    if not TWELVE_DATA_API_KEY:
        return {"source": "no_key", "message": "Set TWELVE_DATA_API_KEY in Render for live market feed."}
    url = "https://api.twelvedata.com/time_series"
    params = {
        "symbol": symbol,
        "interval": interval,
        "outputsize": outputsize,
        "timezone": "Asia/Dhaka",
        "apikey": TWELVE_DATA_API_KEY
    }
    async with httpx.AsyncClient(timeout=20) as client:
        r = await client.get(url, params=params)
        return r.json()


class ChatReq(BaseModel):
    prompt: str
    chart_context: str = ""


@app.post("/api/chat")
async def api_chat(req: ChatReq):
    reply = await ask_gemini(req.prompt, req.chart_context)
    return {"reply": reply}


class TTSReq(BaseModel):
    text: str
    gender: str = "female"


@app.post("/api/tts")
async def api_tts(req: TTSReq):
    voice = "bn-BD-NabanitaNeural" if req.gender == "female" else "bn-BD-PradeepNeural"
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".mp3")
    tmp.close()
    communicate = edge_tts.Communicate(req.text[:500], voice)
    await communicate.save(tmp.name)
    def iterfile():
        with open(tmp.name, "rb") as f:
            yield from f
        os.unlink(tmp.name)
    return StreamingResponse(iterfile(), media_type="audio/mpeg")


@app.get("/api/settings")
async def api_get_settings():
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

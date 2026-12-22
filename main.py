# -*- coding: utf-8 -*-
"""
COIN HUNT - Render backend
Python 3.11+ on Render
Telegram Bot API webhook + REST + WebSocket game sync.
"""
import os
import json
import time
import secrets
import random
import asyncio
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, Optional

import requests
import psycopg2
from psycopg2.extras import RealDictCursor, Json
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect, Header
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()
PUBLIC_URL = os.getenv("PUBLIC_URL", "").rstrip("/")
WEBAPP_URL = os.getenv("WEBAPP_URL", "https://feisall69.github.io/coin-hunt/").strip()
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
IDLE_GAME_MINUTES = int(os.getenv("IDLE_GAME_MINUTES", "5"))
DEFAULT_ROWS = 6
DEFAULT_COLS = 6
DEFAULT_CHOICES = 5
DEFAULT_PRIZES = [10, 15, 20, 30, 50, 70, 100]

app = FastAPI(title="COIN HUNT API", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # For production, restrict to your GitHub Pages origin.
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)

connections: Dict[str, set] = {}
main_loop = None
db_ready = False


def db():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not configured. Add a Render PostgreSQL database.")
    return psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor, connect_timeout=10)


def init_db():
    global db_ready
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY,
                    first_name TEXT NOT NULL DEFAULT '',
                    settings JSONB NOT NULL DEFAULT '{}'::jsonb
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS games (
                    game_id TEXT PRIMARY KEY,
                    creator_id BIGINT NOT NULL,
                    player2_id BIGINT,
                    player1_name TEXT NOT NULL,
                    player2_name TEXT,
                    player1_token TEXT NOT NULL,
                    player2_token TEXT,
                    rows_count INTEGER NOT NULL,
                    cols_count INTEGER NOT NULL,
                    max_choices INTEGER NOT NULL,
                    prizes JSONB NOT NULL,
                    board JSONB NOT NULL,
                    opened JSONB NOT NULL DEFAULT '[]'::jsonb,
                    opened_by JSONB NOT NULL DEFAULT '{}'::jsonb,
                    scores JSONB NOT NULL DEFAULT '{"1":0,"2":0}'::jsonb,
                    counts JSONB NOT NULL DEFAULT '{"1":0,"2":0}'::jsonb,
                    turn INTEGER NOT NULL DEFAULT 1,
                    status TEXT NOT NULL DEFAULT 'waiting',
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    last_activity TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
            """)
        conn.commit()
    db_ready = True


def ensure_db():
    global db_ready
    if not db_ready:
        init_db()


def tg(method: str, payload: dict):
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is not configured.")
    response = requests.post(
        f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
        json=payload,
        timeout=25,
    )
    try:
        data = response.json()
    except Exception:
        raise RuntimeError(f"Telegram returned HTTP {response.status_code}")
    if not data.get("ok"):
        raise RuntimeError(data.get("description", "Telegram API error"))
    return data.get("result")


def user_settings(user_id: int):
    ensure_db()
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT settings FROM users WHERE user_id=%s", (user_id,))
            row = cur.fetchone()
            if not row:
                return {
                    "rows": DEFAULT_ROWS,
                    "cols": DEFAULT_COLS,
                    "choices": DEFAULT_CHOICES,
                    "prizes": DEFAULT_PRIZES,
                }
            result = dict(row["settings"] or {})
    return {
        "rows": int(result.get("rows", DEFAULT_ROWS)),
        "cols": int(result.get("cols", DEFAULT_COLS)),
        "choices": int(result.get("choices", DEFAULT_CHOICES)),
        "prizes": result.get("prizes", DEFAULT_PRIZES),
    }


def save_settings(user_id: int, settings: dict):
    ensure_db()
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO users(user_id, settings) VALUES(%s,%s)
                ON CONFLICT(user_id) DO UPDATE SET settings=EXCLUDED.settings
            """, (user_id, Json(settings)))
        conn.commit()


def get_game(game_id: str):
    ensure_db()
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM games WHERE game_id=%s", (game_id,))
            row = cur.fetchone()
            return dict(row) if row else None


def game_public(g: dict):
    return {
        "game_id": g["game_id"],
        "rows": g["rows_count"],
        "cols": g["cols_count"],
        "max_choices": g["max_choices"],
        "board": g["board"],
        "opened": g["opened"],
        "opened_by": g.get("opened_by") or {},
        "scores": g["scores"],
        "counts": g["counts"],
        "turn": g["turn"],
        "status": g["status"],
        "players": {
            "1": g["player1_name"],
            "2": g["player2_name"] or "در انتظار بازیکن دوم",
        },
    }


async def _broadcast_game(game_id: str, payload: str):
    stale = []
    for ws in list(connections.get(game_id, set())):
        try:
            await ws.send_text(payload)
        except Exception:
            stale.append(ws)
    for ws in stale:
        connections.get(game_id, set()).discard(ws)


def notify_game(game_id: str):
    g = get_game(game_id)
    if not g or main_loop is None or not main_loop.is_running():
        return
    payload = json.dumps({"type": "state", "game": game_public(g)}, ensure_ascii=False)
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if running is main_loop:
        asyncio.create_task(_broadcast_game(game_id, payload))
    else:
        asyncio.run_coroutine_threadsafe(_broadcast_game(game_id, payload), main_loop)


def web_url(game_id: str, token: str):
    sep = "&" if "?" in WEBAPP_URL else "?"
    return f"{WEBAPP_URL}{sep}game={game_id}&token={token}"


def make_game(user_id: int, first_name: str):
    s = user_settings(user_id)
    rows = max(2, min(12, s["rows"]))
    cols = max(2, min(12, s["cols"]))
    choices = max(1, min(rows * cols, s["choices"]))
    prizes = [int(x) for x in s["prizes"] if str(x).isdigit() and int(x) >= 0]
    if not prizes:
        prizes = DEFAULT_PRIZES
    game_id = secrets.token_urlsafe(7).replace("-", "").replace("_", "")[:10]
    token1 = secrets.token_urlsafe(24)
    board = [random.choice(prizes) for _ in range(rows * cols)]
    ensure_db()
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO games(
                    game_id, creator_id, player1_name, player1_token,
                    rows_count, cols_count, max_choices, prizes, board
                ) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (game_id, user_id, first_name or "بازیکن اول", token1,
                  rows, cols, choices, Json(prizes), Json(board)))
        conn.commit()
    return get_game(game_id)


def join_game(game_id: str, user_id: int, first_name: str):
    token = secrets.token_urlsafe(24)
    ensure_db()
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM games WHERE game_id=%s FOR UPDATE", (game_id,))
            g = cur.fetchone()
            if not g:
                raise ValueError("این بازی پیدا نشد.")
            if g["status"] != "waiting":
                if g["player2_id"] == user_id:
                    return dict(g), g["player2_token"]
                raise ValueError("این بازی قبلاً شروع شده است.")
            if g["creator_id"] == user_id:
                raise ValueError("برای پیوستن، از یک حساب تلگرام دیگر استفاده کن.")
            cur.execute("""
                UPDATE games SET player2_id=%s, player2_name=%s, player2_token=%s,
                status='active', updated_at=NOW(), last_activity=NOW()
                WHERE game_id=%s
            """, (user_id, first_name or "بازیکن دوم", token, game_id))
        conn.commit()
    return get_game(game_id), token


class ChooseRequest(BaseModel):
    token: str
    cell: int = Field(ge=0)


def authorize(g: dict, token: str):
    if secrets.compare_digest(token, g["player1_token"]):
        return 1
    if g["player2_token"] and secrets.compare_digest(token, g["player2_token"]):
        return 2
    raise HTTPException(status_code=403, detail="دسترسی به این بازی مجاز نیست.")


@app.on_event("startup")
async def startup():
    global main_loop
    main_loop = asyncio.get_running_loop()
    if DATABASE_URL:
        init_db()
    if BOT_TOKEN and PUBLIC_URL and WEBHOOK_SECRET:
        try:
            tg("setWebhook", {
                "url": PUBLIC_URL + "/telegram/webhook",
                "secret_token": WEBHOOK_SECRET,
                "allowed_updates": ["message", "callback_query"],
                "drop_pending_updates": False,
            })
            print("Telegram webhook registered.")
        except Exception as exc:
            print("Webhook registration failed:", repr(exc))


@app.get("/")
def root():
    return {"name": "COIN HUNT", "status": "online", "api": "v1"}


@app.get("/health")
def health():
    return {"ok": True, "database_configured": bool(DATABASE_URL)}


@app.post("/api/games/{game_id}/join")
def api_join(game_id: str, body: dict):
    user_name = str(body.get("name", "بازیکن دوم"))[:60]
    try:
        g, token = join_game(game_id, int(body.get("telegram_user_id", 0)), user_name)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    notify_game(game_id)
    return {"game": game_public(g), "token": token}


@app.get("/api/games/{game_id}")
def api_state(game_id: str, token: str):
    g = get_game(game_id)
    if not g:
        raise HTTPException(status_code=404, detail="بازی پیدا نشد.")
    authorize(g, token)
    return game_public(g)


@app.post("/api/games/{game_id}/choose")
def api_choose(game_id: str, body: ChooseRequest):
    ensure_db()
    with db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM games WHERE game_id=%s FOR UPDATE", (game_id,))
            g = cur.fetchone()
            if not g:
                raise HTTPException(status_code=404, detail="بازی پیدا نشد.")
            g = dict(g)
            player = authorize(g, body.token)
            if g["status"] != "active":
                raise HTTPException(status_code=409, detail="بازی فعال نیست.")
            now = datetime.now(timezone.utc)
            if now - g["last_activity"] > timedelta(minutes=IDLE_GAME_MINUTES):
                cur.execute("UPDATE games SET status='paused', updated_at=NOW() WHERE game_id=%s", (game_id,))
                conn.commit()
                raise HTTPException(status_code=409, detail="بازی به دلیل بی‌فعالیتی متوقف شده است.")
            if player != g["turn"]:
                raise HTTPException(status_code=409, detail="هنوز نوبت شما نیست.")
            opened = list(g["opened"] or [])
            opened_by = dict(g.get("opened_by") or {})
            if body.cell >= len(g["board"]) or body.cell in opened:
                raise HTTPException(status_code=400, detail="این خانه قابل انتخاب نیست.")
            scores = dict(g["scores"] or {"1": 0, "2": 0})
            counts = dict(g["counts"] or {"1": 0, "2": 0})
            scores[str(player)] = int(scores.get(str(player), 0)) + int(g["board"][body.cell])
            counts[str(player)] = int(counts.get(str(player), 0)) + 1
            opened.append(body.cell)
            opened_by[str(body.cell)] = player
            finished = (
                counts["1"] >= g["max_choices"]
                and counts["2"] >= g["max_choices"]
            ) or len(opened) >= len(g["board"])
            next_turn = 2 if player == 1 else 1
            if counts[str(next_turn)] >= g["max_choices"] and not finished:
                next_turn = player
            status = "finished" if finished else "active"
            cur.execute("""
                UPDATE games SET opened=%s, opened_by=%s, scores=%s, counts=%s, turn=%s,
                status=%s, updated_at=NOW(), last_activity=NOW()
                WHERE game_id=%s
            """, (Json(opened), Json(opened_by), Json(scores), Json(counts), next_turn, status, game_id))
        conn.commit()
    g2 = get_game(game_id)
    notify_game(game_id)
    return game_public(g2)


@app.websocket("/ws/{game_id}")
async def websocket_game(ws: WebSocket, game_id: str):
    token = ws.query_params.get("token", "")
    g = get_game(game_id)
    if not g:
        await ws.close(code=4404)
        return
    try:
        authorize(g, token)
    except HTTPException:
        await ws.close(code=4403)
        return
    await ws.accept()
    connections.setdefault(game_id, set()).add(ws)
    await ws.send_text(json.dumps({"type": "state", "game": game_public(g)}, ensure_ascii=False))
    try:
        while True:
            # Client heartbeat only; actual game changes arrive from API.
            await ws.receive_text()
    except WebSocketDisconnect:
        connections.get(game_id, set()).discard(ws)


def telegram_keyboard(rows):
    return {"inline_keyboard": rows}

def settings_keyboard(settings):
    return telegram_keyboard([
        [{"text": "📐 اندازه جدول", "callback_data": "settings:board"},
         {"text": "🎯 تعداد انتخاب", "callback_data": "settings:choices"}],
        [{"text": "🪙 جوایز", "callback_data": "settings:prizes"},
         {"text": "♻️ بازگشت به پیش‌فرض", "callback_data": "settings:reset"}],
        [{"text": "🎮 ساخت بازی", "callback_data": "newgame"}]
    ])


def settings_text(settings):
    return (
        "⚙️ تنظیمات COIN HUNT\n\n"
        f"📐 اندازه جدول: {settings['rows']}×{settings['cols']}\n"
        f"🎯 تعداد انتخاب هر بازیکن: {settings['choices']}\n"
        f"🪙 جوایز: {', '.join(map(str, settings['prizes']))}\n\n"
        "برای تغییر، یکی از دکمه‌های زیر را انتخاب کن."
    )




def handle_message(message: dict):
    chat_id = message["chat"]["id"]
    user = message.get("from", {})
    user_id = int(user.get("id", 0))
    name = user.get("first_name", "بازیکن")
    text = (message.get("text") or "").strip()

    if text.startswith("/start"):
        tg("sendMessage", {
            "chat_id": chat_id,
            "text": "به COIN HUNT خوش آمدی!\nاز دکمه‌های زیر استفاده کن.",
            "reply_markup": telegram_keyboard([
                [{"text": "⚙️ تنظیمات", "callback_data": "settings:main"}],
                [{"text": "🎮 ساخت بازی", "callback_data": "newgame"}]
            ])
        })
        return

    if text.startswith("/settings"):
        s = user_settings(user_id)
        tg("sendMessage", {
            "chat_id": chat_id,
            "text": settings_text(s),
            "reply_markup": settings_keyboard(s)
        })
        return

    if text.startswith("/board"):
        try:
            value = text.split(maxsplit=1)[1].lower().replace("×", "x")
            r, c = [int(x) for x in value.split("x", 1)]
            if not (2 <= r <= 12 and 2 <= c <= 12):
                raise ValueError()
            s = user_settings(user_id); s["rows"] = r; s["cols"] = c
            s["choices"] = min(s["choices"], r*c)
            save_settings(user_id, s)
            reply = f"اندازه جدول روی {r}×{c} تنظیم شد."
        except Exception:
            reply = "فرمت درست: /board 6x6 (ابعاد بین ۲ تا ۱۲)"
        tg("sendMessage", {"chat_id": chat_id, "text": reply})
        return

    if text.startswith("/choices"):
        try:
            n = int(text.split(maxsplit=1)[1])
            s = user_settings(user_id)
            if not 1 <= n <= s["rows"] * s["cols"]: raise ValueError()
            s["choices"] = n; save_settings(user_id, s)
            reply = f"تعداد انتخاب هر بازیکن روی {n} تنظیم شد."
        except Exception:
            reply = "فرمت درست: /choices 5"
        tg("sendMessage", {"chat_id": chat_id, "text": reply})
        return

    if text.startswith("/prizes"):
        try:
            values = [int(x.strip()) for x in text.split(maxsplit=1)[1].replace("،", ",").split(",")]
            if not values or len(values) > 30 or any(x < 0 for x in values): raise ValueError()
            s = user_settings(user_id); s["prizes"] = values; save_settings(user_id, s)
            reply = "فهرست جوایز ذخیره شد."
        except Exception:
            reply = "فرمت درست: /prizes 10,15,20,30,50,70,100"
        tg("sendMessage", {"chat_id": chat_id, "text": reply})
        return

    if text.startswith("/newgame"):
        g = make_game(user_id, name)
        url = web_url(g["game_id"], g["player1_token"])
        tg("sendMessage", {
            "chat_id": chat_id,
            "text": (
                f"بازی جدید ساخته شد!\nشناسه: {g['game_id']}\n"
                f"جدول: {g['rows_count']}×{g['cols_count']}\n"
                "برای ورود بازیکن دوم، دکمه پیوستن را بزنید."
            ),
            "reply_markup": telegram_keyboard([[
                {"text": "پیوستن بازیکن دوم", "callback_data": f"join:{g['game_id']}"},
                {"text": "ورود به بازی", "web_app": {"url": url}},
            ]]),
        })
        return

    tg("sendMessage", {
        "chat_id": chat_id,
        "text": "دستورها:\n/newgame\n/settings\n/board 6x6\n/choices 5\n/prizes 10,15,20,30",
    })


def handle_callback(query: dict):
    data = query.get("data", "")
    user = query.get("from", {})
    user_id = int(user.get("id", 0))
    name = user.get("first_name", "بازیکن دوم")
    query_id = query["id"]
    if data == "settings:main":
        s = user_settings(user_id)
        tg("editMessageText", {"chat_id": query["message"]["chat"]["id"], "message_id": query["message"]["message_id"], "text": settings_text(s), "reply_markup": settings_keyboard(s)})
        tg("answerCallbackQuery", {"callback_query_id": query_id})
        return
    if data == "settings:board":
        tg("editMessageText", {"chat_id": query["message"]["chat"]["id"], "message_id": query["message"]["message_id"], "text": "📐 اندازه جدول را انتخاب کن:", "reply_markup": telegram_keyboard([
            [{"text": "3×3", "callback_data": "dim:3:3"}, {"text": "4×4", "callback_data": "dim:4:4"}, {"text": "5×5", "callback_data": "dim:5:5"}],
            [{"text": "6×6", "callback_data": "dim:6:6"}, {"text": "7×7", "callback_data": "dim:7:7"}, {"text": "8×8", "callback_data": "dim:8:8"}],
            [{"text": "9×9", "callback_data": "dim:9:9"}, {"text": "10×10", "callback_data": "dim:10:10"}, {"text": "12×12", "callback_data": "dim:12:12"}],
            [{"text": "⬅️ برگشت", "callback_data": "settings:main"}]
        ])})
        tg("answerCallbackQuery", {"callback_query_id": query_id})
        return
    if data == "settings:choices":
        tg("editMessageText", {"chat_id": query["message"]["chat"]["id"], "message_id": query["message"]["message_id"], "text": "🎯 تعداد انتخاب هر بازیکن را انتخاب کن:", "reply_markup": telegram_keyboard([
            [{"text": "1", "callback_data": "choices:1"}, {"text": "3", "callback_data": "choices:3"}, {"text": "5", "callback_data": "choices:5"}],
            [{"text": "7", "callback_data": "choices:7"}, {"text": "10", "callback_data": "choices:10"}, {"text": "15", "callback_data": "choices:15"}],
            [{"text": "⬅️ برگشت", "callback_data": "settings:main"}]
        ])})
        tg("answerCallbackQuery", {"callback_query_id": query_id})
        return
    if data == "settings:prizes":
        tg("editMessageText", {"chat_id": query["message"]["chat"]["id"], "message_id": query["message"]["message_id"], "text": "🪙 فهرست جوایز را انتخاب کن:", "reply_markup": telegram_keyboard([
            [{"text": "پیش‌فرض", "callback_data": "prizes:default"}, {"text": "کم", "callback_data": "prizes:low"}],
            [{"text": "متنوع", "callback_data": "prizes:varied"}],
            [{"text": "⬅️ برگشت", "callback_data": "settings:main"}]
        ])})
        tg("answerCallbackQuery", {"callback_query_id": query_id})
        return
    if data == "settings:reset":
        s = {"rows": DEFAULT_ROWS, "cols": DEFAULT_COLS, "choices": DEFAULT_CHOICES, "prizes": DEFAULT_PRIZES}
        save_settings(user_id, s)
        tg("answerCallbackQuery", {"callback_query_id": query_id, "text": "تنظیمات بازنشانی شد"})
        tg("editMessageText", {"chat_id": query["message"]["chat"]["id"], "message_id": query["message"]["message_id"], "text": settings_text(s), "reply_markup": settings_keyboard(s)})
        return
    if data.startswith("dim:"):
        _, r, c = data.split(":")
        s = user_settings(user_id); s["rows"] = int(r); s["cols"] = int(c)
        s["choices"] = min(int(s["choices"]), int(r) * int(c)); save_settings(user_id, s)
        tg("answerCallbackQuery", {"callback_query_id": query_id, "text": "اندازه جدول ذخیره شد"})
        tg("editMessageText", {"chat_id": query["message"]["chat"]["id"], "message_id": query["message"]["message_id"], "text": settings_text(s), "reply_markup": settings_keyboard(s)})
        return
    if data.startswith("choices:"):
        n = int(data.split(":", 1)[1]); s = user_settings(user_id)
        s["choices"] = min(n, s["rows"] * s["cols"]); save_settings(user_id, s)
        tg("answerCallbackQuery", {"callback_query_id": query_id, "text": "تعداد انتخاب ذخیره شد"})
        tg("editMessageText", {"chat_id": query["message"]["chat"]["id"], "message_id": query["message"]["message_id"], "text": settings_text(s), "reply_markup": settings_keyboard(s)})
        return
    if data.startswith("prizes:"):
        kind = data.split(":", 1)[1]
        presets = {"default": DEFAULT_PRIZES, "low": [1, 2, 3, 5, 10], "varied": [5, 10, 20, 30, 50, 100, 200]}
        s = user_settings(user_id); s["prizes"] = presets.get(kind, DEFAULT_PRIZES); save_settings(user_id, s)
        tg("answerCallbackQuery", {"callback_query_id": query_id, "text": "جوایز ذخیره شد"})
        tg("editMessageText", {"chat_id": query["message"]["chat"]["id"], "message_id": query["message"]["message_id"], "text": settings_text(s), "reply_markup": settings_keyboard(s)})
        return
    if data == "newgame":
        g = make_game(user_id, name)
        url = web_url(g["game_id"], g["player1_token"])
        tg("answerCallbackQuery", {"callback_query_id": query_id, "text": "بازی ساخته شد"})
        tg("sendMessage", {"chat_id": query["message"]["chat"]["id"], "text": f"بازی ساخته شد! شناسه: {g['game_id']}\nجدول: {g['rows_count']}×{g['cols_count']}", "reply_markup": telegram_keyboard([[
            {"text": "پیوستن بازیکن دوم", "callback_data": f"join:{g['game_id']}"},
            {"text": "🎮 باز کردن جدول", "web_app": {"url": url}}
        ]])})
        return
    if data.startswith("join:"):
        game_id = data.split(":", 1)[1]
        try:
            g, token = join_game(game_id, user_id, name)
            tg("answerCallbackQuery", {"callback_query_id": query_id, "text": "به بازی پیوستی!"})
            tg("sendMessage", {
                "chat_id": user_id,
                "text": f"به بازی COIN HUNT پیوستی.\nبازیکن اول: {g['player1_name']}",
                "reply_markup": telegram_keyboard([[
                    {"text": "ورود به جدول بازی", "web_app": {"url": web_url(game_id, token)}}
                ]]),
            })
            notify_game(game_id)
            try:
                tg("sendMessage", {
                    "chat_id": g["creator_id"],
                    "text": f"بازیکن دوم ({name}) وارد بازی شد.",
                    "reply_markup": telegram_keyboard([[
                        {"text": "ورود به جدول بازی", "web_app": {"url": web_url(game_id, g["player1_token"])}}
                    ]]),
                })
            except Exception:
                pass
        except Exception as e:
            tg("answerCallbackQuery", {"callback_query_id": query_id, "text": str(e)[:180], "show_alert": True})


@app.post("/telegram/webhook")
async def telegram_webhook(request: Request, x_telegram_bot_api_secret_token: Optional[str] = Header(default=None)):
    if WEBHOOK_SECRET and x_telegram_bot_api_secret_token != WEBHOOK_SECRET:
        raise HTTPException(status_code=403, detail="Invalid webhook secret")
    update = await request.json()
    try:
        if "message" in update:
            handle_message(update["message"])
        elif "callback_query" in update:
            handle_callback(update["callback_query"])
    except Exception as exc:
        # Avoid returning an error to Telegram for transient handler failures.
        print("Telegram update error:", repr(exc))
    return {"ok": True}



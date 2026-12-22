
# -*- coding: utf-8 -*-
"""COIN HUNT - Telegram Mini App + inline invitation + shared game backend."""

import os
import json
import time
import hmac
import hashlib
import secrets
import random
import asyncio

from urllib.parse import parse_qsl
from datetime import datetime, timezone, timedelta
from typing import Dict, Optional

import requests
import psycopg2
from psycopg2.extras import RealDictCursor, Json

from fastapi import (
    FastAPI, HTTPException, Request, WebSocket,
    WebSocketDisconnect, Header
)
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field


# ==========================================
# CONFIGURATION
# ==========================================

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()

PUBLIC_URL = os.getenv("PUBLIC_URL", "").rstrip("/")
WEBAPP_URL = os.getenv(
    "WEBAPP_URL",
    "https://feisall69.github.io/coin-hunt/"
).strip()

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()

IDLE_GAME_MINUTES = int(os.getenv("IDLE_GAME_MINUTES", "5"))

DEFAULT_SETTINGS = {
    "rows": 6,
    "cols": 6,
    "choices": 5,
    "prizes": [10, 15, 20, 30, 50, 70, 100]
}


# ==========================================
# FASTAPI
# ==========================================

app = FastAPI(
    title="COIN HUNT API",
    version="2.0.0"
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"]
)

connections: Dict[str, set] = {}

db_ready = False
main_loop = None


# ==========================================
# DATABASE
# ==========================================

def db():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not configured.")

    return psycopg2.connect(
        DATABASE_URL,
        cursor_factory=RealDictCursor,
        connect_timeout=10
    )


def init_db():
    global db_ready

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                CREATE TABLE IF NOT EXISTS users(
                    user_id BIGINT PRIMARY KEY,
                    first_name TEXT NOT NULL DEFAULT '',
                    settings JSONB NOT NULL DEFAULT '{}'::jsonb
                )
            """)

            cur.execute("""
                CREATE TABLE IF NOT EXISTS games(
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
    if not db_ready:
        init_db()


# ==========================================
# TELEGRAM API
# ==========================================

def tg(method, payload):

    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is not configured.")

    response = requests.post(
        f"https://api.telegram.org/bot{BOT_TOKEN}/{method}",
        json=payload,
        timeout=25
    )

    try:
        data = response.json()
    except Exception:
        raise RuntimeError(
            f"Telegram HTTP {response.status_code}"
        )

    if not data.get("ok"):
        raise RuntimeError(
            data.get("description", "Telegram API error")
        )

    return data.get("result")


def validate_init_data(init_data: str):

    if not BOT_TOKEN or not init_data:
        raise HTTPException(
            401,
            "تلگرام را از دکمه ربات باز کن."
        )

    pairs = dict(
        parse_qsl(
            init_data,
            keep_blank_values=True
        )
    )

    received_hash = pairs.pop("hash", None)

    if not received_hash:
        raise HTTPException(
            401,
            "اطلاعات اعتبارسنجی تلگرام ناقص است."
        )

    check = "\n".join(
        f"{key}={value}"
        for key, value in sorted(pairs.items())
    )

    secret = hmac.new(
        b"WebAppData",
        BOT_TOKEN.encode(),
        hashlib.sha256
    ).digest()

    calculated = hmac.new(
        secret,
        check.encode(),
        hashlib.sha256
    ).hexdigest()

    if not hmac.compare_digest(
        calculated,
        received_hash
    ):
        raise HTTPException(
            403,
            "اعتبار اطلاعات تلگرام تأیید نشد."
        )

    try:
        auth_date = int(
            pairs.get("auth_date", "0")
        )

        if abs(time.time() - auth_date) > 86400:
            raise ValueError()

        user = json.loads(pairs["user"])
        uid = int(user["id"])

    except Exception:
        raise HTTPException(
            401,
            "نشست تلگرام معتبر نیست."
        )

    return uid, str(
        user.get("first_name") or "بازیکن"
    )


# ==========================================
# USER SETTINGS
# ==========================================

def get_settings(uid):

    ensure_db()

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute(
                "SELECT settings FROM users WHERE user_id=%s",
                (uid,)
            )

            row = cur.fetchone()

    settings = dict(DEFAULT_SETTINGS)

    if row:
        settings.update(
            dict(row["settings"] or {})
        )

    return settings


def save_settings(uid, name, settings):

    ensure_db()

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO users(
                    user_id,
                    first_name,
                    settings
                )
                VALUES(%s, %s, %s)

                ON CONFLICT(user_id)
                DO UPDATE SET
                    first_name=EXCLUDED.first_name,
                    settings=EXCLUDED.settings
            """, (
                uid,
                name,
                Json(settings)
            ))

        conn.commit()


# ==========================================
# GAME DATABASE FUNCTIONS
# ==========================================

def get_game(game_id):

    ensure_db()

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute(
                "SELECT * FROM games WHERE game_id=%s",
                (game_id,)
            )

            row = cur.fetchone()

    return dict(row) if row else None


def game_public(game):

    return {
        "game_id": game["game_id"],

        "rows": game["rows_count"],
        "cols": game["cols_count"],

        "max_choices": game["max_choices"],

        "board": game["board"],
        "opened": game["opened"],

        "opened_by": game.get("opened_by") or {},

        "scores": game["scores"],
        "counts": game["counts"],

        "turn": game["turn"],
        "status": game["status"],

        "players": {
            "1": game["player1_name"],
            "2": game["player2_name"] or "در انتظار بازیکن دوم"
        }
    }


def web_url(game_id, token):

    separator = "&" if "?" in WEBAPP_URL else "?"

    return (
        f"{WEBAPP_URL}"
        f"{separator}game={game_id}"
        f"&token={token}"
    )


def make_game(uid, name, settings):

    rows = int(settings["rows"])
    cols = int(settings["cols"])
    choices = int(settings["choices"])

    prizes = [
        int(value)
        for value in settings["prizes"]
    ]

    gid = secrets.token_urlsafe(8)
    gid = gid.replace("-", "").replace("_", "")[:10]

    token1 = secrets.token_urlsafe(32)

    board = [
        random.choice(prizes)
        for _ in range(rows * cols)
    ]

    ensure_db()

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute("""
                INSERT INTO games(
                    game_id,
                    creator_id,
                    player1_name,
                    player1_token,
                    rows_count,
                    cols_count,
                    max_choices,
                    prizes,
                    board
                )
                VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (
                gid,
                uid,
                name,
                token1,
                rows,
                cols,
                choices,
                Json(prizes),
                Json(board)
            ))

        conn.commit()

    return get_game(gid)


def join_game(gid, uid, name):

    token = secrets.token_urlsafe(32)

    ensure_db()

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute(
                "SELECT * FROM games WHERE game_id=%s FOR UPDATE",
                (gid,)
            )

            row = cur.fetchone()

            if not row:
                raise ValueError("این بازی پیدا نشد.")

            game = dict(row)

            if game["status"] != "waiting":

                if game["player2_id"] == uid:
                    return game, game["player2_token"]

                raise ValueError(
                    "این بازی قبلاً شروع شده است."
                )

            if game["creator_id"] == uid:
                raise ValueError(
                    "سازنده نمی‌تواند به‌عنوان بازیکن دوم وارد شود."
                )

            cur.execute("""
                UPDATE games
                SET
                    player2_id=%s,
                    player2_name=%s,
                    player2_token=%s,
                    status='active',
                    updated_at=NOW(),
                    last_activity=NOW()

                WHERE game_id=%s
            """, (
                uid,
                name,
                token,
                gid
            ))

        conn.commit()

    return get_game(gid), token


def authorize(game, token):

    if token and hmac.compare_digest(
        token,
        game["player1_token"]
    ):
        return 1

    if (
        token
        and game["player2_token"]
        and hmac.compare_digest(
            token,
            game["player2_token"]
        )
    ):
        return 2

    raise HTTPException(
        403,
        "دسترسی به این بازی مجاز نیست."
    )


# ==========================================
# REALTIME
# ==========================================

async def broadcast(gid):

    game = get_game(gid)

    if not game:
        return

    payload = json.dumps(
        {
            "type": "state",
            "game": game_public(game)
        },
        ensure_ascii=False
    )

    for ws in list(connections.get(gid, set())):

        try:
            await ws.send_text(payload)

        except Exception:
            connections.get(gid, set()).discard(ws)


def notify_game(gid):

    if main_loop and main_loop.is_running():

        asyncio.run_coroutine_threadsafe(
            broadcast(gid),
            main_loop
        )


# ==========================================
# REQUEST MODELS
# ==========================================

class InitRequest(BaseModel):
    init_data: str


class SettingsRequest(InitRequest):

    rows: int = Field(ge=2, le=12)
    cols: int = Field(ge=2, le=12)

    choices: int = Field(ge=1, le=144)

    prizes: list[int]


class CreateRequest(SettingsRequest):
    pass


class ChooseRequest(BaseModel):

    token: str
    cell: int = Field(ge=0)


# ==========================================
# STARTUP
# ==========================================

@app.on_event("startup")
async def startup():

    global main_loop

    main_loop = asyncio.get_running_loop()

    if DATABASE_URL:
        init_db()

    if BOT_TOKEN and PUBLIC_URL and WEBHOOK_SECRET:

        try:

            tg(
                "setWebhook",
                {
                    "url": PUBLIC_URL + "/telegram/webhook",
                    "secret_token": WEBHOOK_SECRET,
                    "allowed_updates": [
                        "message",
                        "callback_query",
                        "inline_query"
                    ],
                    "drop_pending_updates": False
                }
            )

            print("Telegram webhook registered.")

        except Exception as error:
            print(
                "Webhook registration failed:",
                repr(error)
            )


# ==========================================
# BASIC ROUTES
# ==========================================

@app.get("/")
def root():

    return {
        "name": "COIN HUNT",
        "status": "online",
        "api": "v2"
    }


@app.get("/health")
def health():

    return {
        "ok": True,
        "database_configured": bool(DATABASE_URL)
    }


# ==========================================
# SETTINGS API
# ==========================================

@app.post("/api/settings")
def api_save_settings(body: SettingsRequest):

    uid, name = validate_init_data(body.init_data)

    if body.choices > body.rows * body.cols:
        raise HTTPException(
            400,
            "تعداد انتخاب از تعداد خانه‌ها بیشتر است."
        )

    if (
        not body.prizes
        or len(body.prizes) > 30
        or any(
            value < 0 or value > 1000000
            for value in body.prizes
        )
    ):
        raise HTTPException(
            400,
            "فهرست جوایز معتبر نیست."
        )

    settings = {
        "rows": body.rows,
        "cols": body.cols,
        "choices": body.choices,
        "prizes": body.prizes
    }

    save_settings(uid, name, settings)

    return {
        "ok": True,
        "settings": settings
    }


@app.get("/api/settings")
def api_get_settings(init_data: str):

    uid, _ = validate_init_data(init_data)

    return get_settings(uid)


# ==========================================
# CREATE GAME
# ==========================================

@app.post("/api/games/create")
def api_create_game(body: CreateRequest):

    uid, name = validate_init_data(body.init_data)

    if body.choices > body.rows * body.cols:
        raise HTTPException(
            400,
            "تعداد انتخاب از خانه‌های جدول بیشتر است."
        )

    if (
        not body.prizes
        or len(body.prizes) > 30
        or any(
            value < 0 or value > 1000000
            for value in body.prizes
        )
    ):
        raise HTTPException(
            400,
            "فهرست جوایز معتبر نیست."
        )

    settings = {
        "rows": body.rows,
        "cols": body.cols,
        "choices": body.choices,
        "prizes": body.prizes
    }

    save_settings(uid, name, settings)

    game = make_game(uid, name, settings)

    return {
        "ok": True,
        "game_id": game["game_id"],
        "share_query": "coininvite_" + game["game_id"],
        "creator_url": web_url(
            game["game_id"],
            game["player1_token"]
        )
    }


# ==========================================
# GET GAME STATE
# ==========================================

@app.get("/api/games/{game_id}")
def api_state(game_id: str, token: str):

    game = get_game(game_id)

    if not game:
        raise HTTPException(
            404,
            "بازی پیدا نشد."
        )

    authorize(game, token)

    return game_public(game)


# ==========================================
# CHOOSE CELL
# ==========================================

@app.post("/api/games/{game_id}/choose")
def api_choose(game_id: str, body: ChooseRequest):

    ensure_db()

    with db() as conn:
        with conn.cursor() as cur:

            cur.execute(
                "SELECT * FROM games WHERE game_id=%s FOR UPDATE",
                (game_id,)
            )

            row = cur.fetchone()

            if not row:
                raise HTTPException(
                    404,
                    "بازی پیدا نشد."
                )

            game = dict(row)

            player = authorize(
                game,
                body.token
            )

            if game["status"] != "active":
                raise HTTPException(
                    409,
                    "بازی فعال نیست یا هنوز بازیکن دوم نپیوسته."
                )

            if (
                datetime.now(timezone.utc)
                - game["last_activity"]
            ) > timedelta(minutes=IDLE_GAME_MINUTES):

                cur.execute("""
                    UPDATE games
                    SET status='paused',
                        updated_at=NOW()
                    WHERE game_id=%s
                """, (game_id,))

                conn.commit()

                raise HTTPException(
                    409,
                    "بازی به دلیل بی‌فعالیتی متوقف شده است."
                )

            if player != game["turn"]:
                raise HTTPException(
                    409,
                    "هنوز نوبت شما نیست."
                )

            opened = list(game["opened"] or [])

            opened_by = dict(
                game.get("opened_by") or {}
            )

            if (
                body.cell >= len(game["board"])
                or body.cell in opened
            ):
                raise HTTPException(
                    400,
                    "این خانه قبلاً انتخاب شده یا معتبر نیست."
                )

            scores = dict(
                game["scores"] or {"1": 0, "2": 0}
            )

            counts = dict(
                game["counts"] or {"1": 0, "2": 0}
            )

            scores[str(player)] = (
                int(scores.get(str(player), 0))
                + int(game["board"][body.cell])
            )

            counts[str(player)] = (
                int(counts.get(str(player), 0)) + 1
            )

            opened.append(body.cell)

            opened_by[str(body.cell)] = player

            finished = (
                (
                    counts["1"] >= game["max_choices"]
                    and counts["2"] >= game["max_choices"]
                )
                or len(opened) >= len(game["board"])
            )

            next_turn = 2 if player == 1 else 1

            if (
                counts[str(next_turn)] >= game["max_choices"]
                and not finished
            ):
                next_turn = player

            cur.execute("""
                UPDATE games
                SET
                    opened=%s,
                    opened_by=%s,
                    scores=%s,
                    counts=%s,
                    turn=%s,
                    status=%s,
                    updated_at=NOW(),
                    last_activity=NOW()

                WHERE game_id=%s
            """, (
                Json(opened),
                Json(opened_by),
                Json(scores),
                Json(counts),
                next_turn,
                "finished" if finished else "active",
                game_id
            ))

        conn.commit()

    result = game_public(
        get_game(game_id)
    )

    notify_game(game_id)

    return result


# ==========================================
# WEBSOCKET
# ==========================================

@app.websocket("/ws/{game_id}")
async def websocket_game(
    ws: WebSocket,
    game_id: str
):

    game = get_game(game_id)

    if not game:
        await ws.close(code=4404)
        return

    try:
        authorize(
            game,
            ws.query_params.get("token", "")
        )

    except HTTPException:
        await ws.close(code=4403)
        return

    await ws.accept()

    connections.setdefault(
        game_id,
        set()
    ).add(ws)

    await ws.send_text(
        json.dumps(
            {
                "type": "state",
                "game": game_public(game)
            },
            ensure_ascii=False
        )
    )

    try:

        while True:
            await ws.receive_text()

    except WebSocketDisconnect:

        connections.get(
            game_id,
            set()
        ).discard(ws)


# ==========================================
# TELEGRAM KEYBOARD
# ==========================================

def keyboard(rows):

    return {
        "inline_keyboard": rows
    }


# ==========================================
# PRIVATE CHAT MESSAGE
# ==========================================

def handle_message(message):

    chat_id = message["chat"]["id"]

    chat_type = message["chat"].get("type")

    if chat_type != "private":

        tg(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": "برای ساخت بازی، ربات را در گفت‌وگوی خصوصی باز کن."
            }
        )

        return

    if (message.get("text") or "").startswith("/start"):

        # Remove old reply keyboard from private chat.
        tg(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": "در حال آماده‌سازی پنل بازی...",
                "reply_markup": {
                    "remove_keyboard": True
                }
            }
        )

    # Only one button is displayed in the bot private chat.
    # Settings and game creation are inside the Mini App.
    tg(
        "sendMessage",
        {
            "chat_id": chat_id,

            "text": (
                "🎮 به COIN HUNT خوش آمدی!\n\n"
                "تنظیمات جدول و ساخت بازی فقط داخل وب‌اپ انجام می‌شود.\n"
                "برای شروع روی دکمه زیر بزن."
            ),

            "reply_markup": keyboard([
                [
                    {
                        "text": "🎮 باز کردن بازی و تنظیمات",
                        "web_app": {
                            "url": WEBAPP_URL
                        }
                    }
                ]
            ])
        }
    )


# ==========================================
# INLINE INVITATION
# ==========================================

def handle_inline_query(query):

    q = (query.get("query") or "").strip()

    if not q.startswith("coininvite_"):
        return

    gid = q[len("coininvite_"):]

    game = get_game(gid)

    if not game or game["status"] != "waiting":
        return

    title = "دعوت به بازی COIN HUNT"

    description = (
        f"{game['rows_count']}×{game['cols_count']} "
        f"· {game['max_choices']} انتخاب برای هر بازیکن"
    )

    result = {
        "type": "article",
        "id": gid,
        "title": title,
        "description": description,

        "input_message_content": {
            "message_text": (
                "🎮 دعوت به بازی COIN HUNT\n"
                f"بازیکن اول: {game['player1_name']}\n"
                f"جدول: {game['rows_count']}×{game['cols_count']}\n"
                "برای پیوستن، دکمه زیر را بزن."
            )
        },

        "reply_markup": keyboard([
            [
                {
                    "text": "🎮 پیوستن به بازی",
                    "callback_data": f"join:{gid}"
                }
            ]
        ])
    }

    tg(
        "answerInlineQuery",
        {
            "inline_query_id": query["id"],
            "results": [result],
            "cache_time": 0,
            "is_personal": True
        }
    )


# ==========================================
# JOIN CALLBACK
# ==========================================

def handle_callback(query):

    data = query.get("data", "")

    user = query.get("from", {})

    if not data.startswith("join:"):
        return

    gid = data.split(":", 1)[1]

    uid = int(user.get("id", 0))

    name = user.get(
        "first_name",
        "بازیکن دوم"
    )

    try:

        game, token2 = join_game(
            gid,
            uid,
            name
        )

        tg(
            "answerCallbackQuery",
            {
                "callback_query_id": query["id"],
                "text": "به بازی پیوستی!"
            }
        )

        inline_id = query.get("inline_message_id")

        if inline_id:

            tg(
                "editMessageReplyMarkup",
                {
                    "inline_message_id": inline_id,

                    "reply_markup": keyboard([
                        [
                            {
                                "text": "🔴 ورود بازیکن اول",
                                "url": web_url(
                                    gid,
                                    game["player1_token"]
                                )
                            }
                        ],
                        [
                            {
                                "text": "🔵 ورود بازیکن دوم",
                                "url": web_url(
                                    gid,
                                    token2
                                )
                            }
                        ]
                    ])
                }
            )

        else:

            tg(
                "sendMessage",
                {
                    "chat_id": uid,
                    "text": "به بازی پیوستی!",

                    "reply_markup": keyboard([
                        [
                            {
                                "text": "ورود به بازی",
                                "url": web_url(
                                    gid,
                                    token2
                                )
                            }
                        ]
                    ])
                }
            )

        notify_game(gid)

    except Exception as error:

        tg(
            "answerCallbackQuery",
            {
                "callback_query_id": query["id"],
                "text": str(error)[:180],
                "show_alert": True
            }
        )


# ==========================================
# TELEGRAM WEBHOOK
# ==========================================

@app.post("/telegram/webhook")
async def telegram_webhook(
    request: Request,
    x_telegram_bot_api_secret_token: Optional[str] = Header(default=None)
):

    if (
        WEBHOOK_SECRET
        and x_telegram_bot_api_secret_token != WEBHOOK_SECRET
    ):
        raise HTTPException(
            403,
            "Invalid webhook secret"
        )

    update = await request.json()

    try:

        if "message" in update:

            handle_message(
                update["message"]
            )

        elif "callback_query" in update:

            handle_callback(
                update["callback_query"]
            )

        elif "inline_query" in update:

            handle_inline_query(
                update["inline_query"]
            )

    except Exception as error:

        print(
            "Telegram update error:",
            repr(error)
        )

    return {
        "ok": True
    }

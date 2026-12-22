from pathlib import Path
p = Path("main.py")
s = p.read_text(encoding="utf-8")
old = '''    if text.startswith("/start"):
        tg("sendMessage", {
            "chat_id": chat_id,
            "text": "به COIN HUNT خوش آمدی!\\nبرای ساخت بازی دستور /newgame را بزن.\\nتنظیمات: /settings",
        })
        return
'''
new = '''    if text.startswith("/start"):
        tg("sendMessage", {"chat_id": chat_id,
            "text": "به COIN HUNT خوش آمدی! برای ساخت بازی و تنظیمات، وب‌اپ را باز کن.",
            "reply_markup": {"inline_keyboard": [[{"text": "⚙️ ساخت بازی و تنظیمات",
                "web_app": {"url": WEBAPP_URL}}]]}})
        return
'''
if old not in s:
    raise SystemExit("بخش /start با نسخه فعلی main.py مطابقت ندارد.")
s = s.replace(old, new)
handler = '''
def handle_inline_query(query: dict):
    q = str(query.get("query", "")).strip()
    if not q.startswith("invite_"):
        tg("answerInlineQuery", {"inline_query_id": query["id"], "results": [], "cache_time": 0, "is_personal": True})
        return
    game_id = q[len("invite_"):]
    g = get_game(game_id)
    if not g or g["status"] != "waiting":
        tg("answerInlineQuery", {"inline_query_id": query["id"], "results": [], "cache_time": 0, "is_personal": True})
        return
    tg("answerInlineQuery", {"inline_query_id": query["id"], "cache_time": 0, "is_personal": True,
        "results": [{"type": "article", "id": "coin_hunt_" + game_id,
            "title": "دعوت به بازی COIN HUNT", "description": "ارسال دعوت به این چت",
            "input_message_content": {"message_text": "🎮 دعوت به بازی COIN HUNT\\nبرای پیوستن، دکمه زیر را بزن."},
            "reply_markup": {"inline_keyboard": [[{"text": "🎮 ورود به بازی", "callback_data": "join:" + game_id}]]}}]})

'''
if "def handle_inline_query(" not in s:
    marker = '@app.post("/telegram/webhook")'
    if marker not in s:
        raise SystemExit("محل webhook پیدا نشد.")
    s = s.replace(marker, handler + marker)
s = s.replace('"allowed_updates": ["message", "callback_query"]', '"allowed_updates": ["message", "callback_query", "inline_query"]')
old_branch = '''        elif "callback_query" in update:
            handle_callback(update["callback_query"])'''
new_branch = '''        elif "callback_query" in update:
            handle_callback(update["callback_query"])
        elif "inline_query" in update:
            handle_inline_query(update["inline_query"])'''
if old_branch not in s:
    raise SystemExit("بخش callback_query پیدا نشد.")
s = s.replace(old_branch, new_branch)
if "webapp_routes import router" not in s:
    s += "\n\nfrom webapp_routes import router as webapp_router\napp.include_router(webapp_router)\n"
p.write_text(s, encoding="utf-8")
print("main.py updated")

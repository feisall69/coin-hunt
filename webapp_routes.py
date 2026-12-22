# COIN HUNT Web App API routes
import json, hmac, hashlib, urllib.parse, time
from fastapi import APIRouter, HTTPException, Request
import main as m
router = APIRouter()

def verify_init_data(raw):
    if not raw:
        raise HTTPException(401, "وب‌اپ را از داخل تلگرام باز کن.")
    try:
        data=dict(urllib.parse.parse_qsl(raw,keep_blank_values=True))
        received=data.pop("hash")
        if abs(int(time.time())-int(data.get("auth_date","0")))>86400: raise ValueError()
        secret=hmac.new(b"WebAppData",m.BOT_TOKEN.encode(),hashlib.sha256).digest()
        check="\n".join(f"{k}={v}" for k,v in sorted(data.items()))
        expected=hmac.new(secret,check.encode(),hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected,received): raise ValueError()
        return json.loads(data["user"])
    except Exception:
        raise HTTPException(401, "تأیید هویت تلگرام ناموفق بود؛ وب‌اپ را دوباره باز کن.")

@router.post("/api/webapp/create")
async def create_from_webapp(request: Request):
    body=await request.json()
    user=verify_init_data(str(body.get("init_data","")))
    try:
        rows,cols,choices=int(body["rows"]),int(body["cols"]),int(body["choices"])
        prizes=[int(x) for x in body["prizes"]]
        if not 2<=rows<=12 or not 2<=cols<=12 or not 1<=choices<=rows*cols//2 or not prizes or len(prizes)>30 or any(x<0 for x in prizes): raise ValueError()
    except Exception:
        raise HTTPException(400,"تنظیمات بازی معتبر نیست.")
    uid=int(user["id"]);name=str(user.get("first_name","بازیکن"))[:60]
    m.save_settings(uid,{"rows":rows,"cols":cols,"choices":choices,"prizes":prizes})
    g=m.make_game(uid,name)
    return {"game_id":g["game_id"],"token":g["player1_token"],"game":m.game_public(g),
            "invite_query":f"invite_{g['game_id']}"}

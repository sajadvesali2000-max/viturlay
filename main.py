
import os
import re
import json
import time
import asyncio
import secrets

from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse


# ==========================================
# HAMMEET - Main Backend
# ==========================================

APP_DIR = Path(__file__).resolve().parent

MAX_PARTICIPANTS = 4
MAX_ROOMS = 300

MAX_MESSAGE_SIZE = 200_000
MAX_CHAT_LENGTH = 500
MAX_NAME_LENGTH = 30

ROOM_PATTERN = re.compile(r"^[A-Za-z0-9_-]{4,40}$")

app = FastAPI(
    title="HAMMEET",
    description="Iranian Online Meeting Platform",
    version="1.0.0"
)


# ==========================================
# حافظه موقت اتاق ها
# ==========================================

# ساختار:
#
# rooms = {
#   "room_id": {
#       "client_id": {
#           "ws": websocket,
#           "name": "User",
#           "last_chat": 0
#       }
#   }
# }

rooms = {}


# ==========================================
# ابزارهای عمومی
# ==========================================

async def safe_send(websocket, data):

    try:
        await websocket.send_json(data)
        return True

    except Exception:
        return False


async def broadcast(room, data, exclude=None):

    for client_id, client in list(room.items()):

        if client_id == exclude:
            continue

        await safe_send(client["ws"], data)


def valid_room_id(room_id):

    return bool(ROOM_PATTERN.fullmatch(room_id))


# ==========================================
# تنظیمات امنیتی HTTP
# ==========================================

@app.middleware("http")
async def security_headers(request, call_next):

    response = await call_next(request)

    response.headers["X-Content-Type-Options"] = "nosniff"

    response.headers["Referrer-Policy"] = (
        "strict-origin-when-cross-origin"
    )

    response.headers["Permissions-Policy"] = (
        "camera=(self), microphone=(self), display-capture=(self)"
    )

    response.headers["Cache-Control"] = "no-store"

    return response


# ==========================================
# صفحه اصلی
# ==========================================

@app.get("/")
async def home():

    frontend = APP_DIR / "index.html"

    if not frontend.exists():

        return JSONResponse(
            {
                "error": "index.html not found"
            },
            status_code=500
        )

    return FileResponse(
        frontend,
        media_type="text/html"
    )


# ==========================================
# سلامت سرور
# ==========================================

@app.get("/health")
async def health():

    return {
        "status": "online",
        "application": "HAMMEET",
        "active_rooms": len(rooms),
        "version": "1.0.0"
    }


# ==========================================
# ساخت اتاق جدید
# ==========================================

@app.post("/api/rooms")
async def create_room():

    room_id = secrets.token_urlsafe(9)

    return {
        "success": True,
        "room_id": room_id
    }


# ==========================================
# تنظیمات WebRTC
# ==========================================

@app.get("/api/config")
async def rtc_config():

    # ارتباط پایه
    ice_servers = [
        {
            "urls": [
                "stun:stun.l.google.com:19302"
            ]
        }
    ]

    # اطلاعات TURN از متغیرهای محیطی
    turn_url = os.getenv("TURN_URL", "").strip()

    turn_username = os.getenv(
        "TURN_USERNAME",
        ""
    ).strip()

    turn_credential = os.getenv(
        "TURN_CREDENTIAL",
        ""
    ).strip()

    # پشتیبانی از چند نشانی TURN
    turn_urls = [
        url.strip()
        for url in turn_url.split(",")
        if url.strip()
    ]

    if (
        turn_urls
        and turn_username
        and turn_credential
    ):

        ice_servers.append(
            {
                "urls": turn_urls,
                "username": turn_username,
                "credential": turn_credential
            }
        )

    return {
        "iceServers": ice_servers
    }


# ==========================================
# مدیریت پیام‌های سیگنالینگ
# ==========================================

@app.websocket("/ws/{room_id}")
async def room_socket(
    websocket: WebSocket,
    room_id: str
):

    # اعتبارسنجی شناسه
    if not valid_room_id(room_id):

        await websocket.close(code=1008)
        return

    await websocket.accept()

    client_id = secrets.token_urlsafe(12)

    joined = False

    room = None
    username = "مهمان"

    try:

        # ----------------------------------
        # دریافت اطلاعات اولیه ورود
        # ----------------------------------

        try:

            raw = await asyncio.wait_for(
                websocket.receive_text(),
                timeout=15
            )

        except asyncio.TimeoutError:

            await safe_send(
                websocket,
                {
                    "type": "error",
                    "message": "زمان ورود به پایان رسید."
                }
            )

            await websocket.close(code=1008)
            return

        if len(raw) > 10_000:

            await websocket.close(code=1009)
            return

        try:

            initial = json.loads(raw)

        except json.JSONDecodeError:

            await websocket.close(code=1008)
            return

        if not isinstance(initial, dict):

            await websocket.close(code=1008)
            return

        if initial.get("type") != "join":

            await safe_send(
                websocket,
                {
                    "type": "error",
                    "message": "درخواست ورود نامعتبر است."
                }
            )

            await websocket.close(code=1008)
            return

        # ----------------------------------
        # دریافت نام کاربر
        # ----------------------------------

        username = str(
            initial.get("name", "")
        ).strip()

        username = username[:MAX_NAME_LENGTH]

        if not username:
            username = "مهمان"

        # ----------------------------------
        # ایجاد یا دریافت اتاق
        # ----------------------------------

        room = rooms.get(room_id)

        if room is None:

            if len(rooms) >= MAX_ROOMS:

                await safe_send(
                    websocket,
                    {
                        "type": "error",
                        "message": "ظرفیت سرور تکمیل است."
                    }
                )

                await websocket.close(code=1013)
                return

            room = {}
            rooms[room_id] = room

        # ----------------------------------
        # بررسی ظرفیت اتاق
        # ----------------------------------

        if len(room) >= MAX_PARTICIPANTS:

            await safe_send(
                websocket,
                {
                    "type": "error",
                    "message": "ظرفیت این جلسه تکمیل شده است."
                }
            )

            await websocket.close(code=1008)
            return

        # ----------------------------------
        # اطلاعات افراد حاضر در جلسه
        # ----------------------------------

        existing_peers = [
            {
                "id": peer_id,
                "name": peer["name"]
            }

            for peer_id, peer in room.items()
        ]

        # ----------------------------------
        # ثبت شرکت کننده
        # ----------------------------------

        room[client_id] = {
            "ws": websocket,
            "name": username,
            "last_chat": 0
        }

        joined = True

        # ----------------------------------
        # اطلاع ورود به کاربر جدید
        # ----------------------------------

        await safe_send(
            websocket,
            {
                "type": "joined",
                "client_id": client_id,
                "room_id": room_id,
                "peers": existing_peers
            }
        )

        # ----------------------------------
        # اطلاع به دیگران
        # ----------------------------------

        await broadcast(
            room,
            {
                "type": "peer_joined",
                "id": client_id,
                "name": username
            },
            exclude=client_id
        )

        # ==================================
        # حلقه اصلی دریافت اطلاعات
        # ==================================

        while True:

            raw_message = await websocket.receive_text()

            # جلوگیری از پیام‌های بیش از اندازه بزرگ
            if len(raw_message) > MAX_MESSAGE_SIZE:
                await websocket.close(code=1009)
                break

            try:

                message = json.loads(raw_message)

            except json.JSONDecodeError:
                continue

            if not isinstance(message, dict):
                continue

            message_type = message.get("type")

            # --------------------------------
            # WebRTC Signaling
            # --------------------------------

            if message_type in (
                "offer",
                "answer",
                "candidate"
            ):

                target_id = str(
                    message.get("to", "")
                )

                payload = message.get("data")

                if not target_id:
                    continue

                target = room.get(target_id)

                if target is None:
                    continue

                if target_id == client_id:
                    continue

                await safe_send(
                    target["ws"],
                    {
                        "type": message_type,
                        "from": client_id,
                        "name": username,
                        "data": payload
                    }
                )

            # --------------------------------
            # پیام‌رسانی
            # --------------------------------

            elif message_type == "chat":

                text = str(
                    message.get("text", "")
                ).strip()

                if not text:
                    continue

                text = text[:MAX_CHAT_LENGTH]

                now = time.monotonic()

                client = room.get(client_id)

                if client is None:
                    break

                # محدودیت ساده ارسال پیام
                if now - client["last_chat"] < 0.4:
                    continue

                client["last_chat"] = now

                chat_message = {
                    "type": "chat",
                    "from": client_id,
                    "name": username,
                    "text": text,
                    "timestamp": int(time.time())
                }

                # ارسال به تمام افراد جلسه
                await broadcast(
                    room,
                    chat_message
                )

            # --------------------------------
            # پیام بررسی اتصال
            # --------------------------------

            elif message_type == "ping":

                await safe_send(
                    websocket,
                    {
                        "type": "pong"
                    }
                )

            # سایر انواع پیام پذیرفته نمی‌شوند.

    except WebSocketDisconnect:

        pass

    except Exception as error:

        print(
            "HAMMEET SOCKET ERROR:",
            type(error).__name__
        )

    finally:

        # ==================================
        # پاکسازی هنگام خروج
        # ==================================

        if joined and room is not None:

            room.pop(client_id, None)

            await broadcast(
                room,
                {
                    "type": "peer_left",
                    "id": client_id,
                    "name": username
                }
            )

            # حذف اتاق خالی
            if not room:

                rooms.pop(room_id, None)


# ==========================================
# پایان بک‌اند
# ==========================================


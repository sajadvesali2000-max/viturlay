
import os
import re
import time
import json
import shutil
import secrets
import asyncio
import hmac

from pathlib import Path
from datetime import timedelta

from fastapi import (
    FastAPI,
    WebSocket,
    WebSocketDisconnect,
    HTTPException,
    UploadFile,
    File,
    Header
)

from fastapi.responses import FileResponse
from pydantic import BaseModel

from livekit import api


# ==================================================
# HAMMEET BACKEND
# ==================================================

app = FastAPI(
    title="HAMMEET",
    description="Online Classroom Platform",
    version="2.0.0"
)

MAX_PARTICIPANTS = 50
MAX_PUBLISHERS = 10
MAX_ROOMS = 250

MAX_CHAT_LENGTH = 500
CHAT_COOLDOWN = 5

MAX_WS_MESSAGE = 64_000

MAX_FILE_SIZE = 25 * 1024 * 1024
MAX_ROOM_STORAGE = 100 * 1024 * 1024
MAX_FILES_PER_ROOM = 60

ROOM_PATTERN = re.compile(r"^[A-Za-z0-9_-]{4,40}$")

FILE_ROOT = Path(
    os.getenv("UPLOAD_DIR", "/tmp/hammeet_uploads")
)

FILE_ROOT.mkdir(
    parents=True,
    exist_ok=True
)

rooms = {}

room_lock = asyncio.Lock()


# ==================================================
# UTILITIES
# ==================================================

def clean_name(value):

    value = str(value or "").strip()

    value = "".join(
        char for char in value
        if char.isprintable()
    )

    return value[:30] or "مهمان"


def valid_room_id(room_id):

    return bool(
        ROOM_PATTERN.fullmatch(room_id)
    )


def valid_point(value):

    try:

        value = float(value)

        if not 0 <= value <= 1:
            return None

        return value

    except (ValueError, TypeError):

        return None


async def safe_send(ws, data):

    try:

        await ws.send_json(data)
        return True

    except Exception:

        return False


async def broadcast(room, data, exclude=None):

    for client_id, client in list(
        room["clients"].items()
    ):

        if client_id == exclude:
            continue

        await safe_send(
            client["ws"],
            data
        )


def public_file(file_id, item):

    return {
        "file_id": file_id,
        "name": item["name"],
        "size": item["size"],
        "uploader": item["uploader"]
    }


def authenticate(room_id, session_key):

    room = rooms.get(room_id)

    if not room or not session_key:
        return None

    for client_id, client in room["clients"].items():

        if hmac.compare_digest(
            client["session_key"],
            session_key
        ):

            return client_id, client

    return None


# ==================================================
# SECURITY HEADERS
# ==================================================

@app.middleware("http")
async def add_security_headers(request, call_next):

    response = await call_next(request)

    response.headers["X-Content-Type-Options"] = "nosniff"

    response.headers["Referrer-Policy"] = "no-referrer"

    response.headers["Permissions-Policy"] = (
        "camera=(self), microphone=(self), "
        "display-capture=(self)"
    )

    response.headers["Cache-Control"] = "no-store"

    return response


# ==================================================
# FRONTEND
# ==================================================

@app.get("/")
async def home():

    file = Path(__file__).parent / "index.html"

    if not file.exists():

        raise HTTPException(
            status_code=500,
            detail="index.html not found"
        )

    return FileResponse(
        file,
        media_type="text/html"
    )


# ==================================================
# HEALTH CHECK
# ==================================================

@app.get("/health")
async def health():

    participants = sum(
        len(room["clients"])
        for room in rooms.values()
    )

    return {
        "status": "online",
        "application": "HAMMEET",
        "version": "2.0.0",
        "active_rooms": len(rooms),
        "participants": participants,
        "room_limit": MAX_PARTICIPANTS,
        "publisher_limit": MAX_PUBLISHERS
    }


# ==================================================
# CREATE ROOM
# ==================================================

@app.post("/api/rooms")
async def create_room():

    if len(rooms) >= MAX_ROOMS:

        raise HTTPException(
            status_code=503,
            detail="ظرفیت ساخت کلاس تکمیل شده است."
        )

    room_id = secrets.token_urlsafe(9)

    return {
        "success": True,
        "room_id": room_id
    }


# ==================================================
# LIVEKIT TOKEN MODEL
# ==================================================

class TokenRequest(BaseModel):

    room_id: str
    client_id: str
    session_key: str


# ==================================================
# LIVEKIT ACCESS TOKEN
# ==================================================

@app.post("/api/token")
async def create_livekit_token(data: TokenRequest):

    livekit_url = os.getenv(
        "LIVEKIT_URL",
        ""
    ).strip()

    livekit_key = os.getenv(
        "LIVEKIT_API_KEY",
        ""
    ).strip()

    livekit_secret = os.getenv(
        "LIVEKIT_API_SECRET",
        ""
    ).strip()

    if not all([
        livekit_url,
        livekit_key,
        livekit_secret
    ]):

        raise HTTPException(
            status_code=503,
            detail="تنظیمات سرویس رسانه هنوز تکمیل نشده است."
        )

    if not valid_room_id(data.room_id):

        raise HTTPException(
            status_code=400,
            detail="شناسه کلاس نامعتبر است."
        )

    async with room_lock:

        room = rooms.get(data.room_id)

        if not room:

            raise HTTPException(
                status_code=404,
                detail="کلاس پیدا نشد."
            )

        client = room["clients"].get(
            data.client_id
        )

        if not client:

            raise HTTPException(
                status_code=403,
                detail="کاربر دیگر در کلاس حضور ندارد."
            )

        if not hmac.compare_digest(
            client["session_key"],
            data.session_key
        ):

            raise HTTPException(
                status_code=403,
                detail="مجوز ورود نامعتبر است."
            )

        can_publish = client["can_publish"]

        username = client["name"]

    # صدور دسترسی محدود برای هر شرکت‌کننده
    grants = api.VideoGrants(

        room_join=True,

        room=data.room_id,

        can_publish=can_publish,

        can_subscribe=True,

        can_publish_data=True

    )

    token = (
        api.AccessToken(
            livekit_key,
            livekit_secret
        )
        .with_identity(data.client_id)
        .with_name(username)
        .with_ttl(timedelta(hours=3))
        .with_grants(grants)
        .to_jwt()
    )

    return {
        "url": livekit_url,
        "token": token,
        "can_publish": can_publish
    }


# ==================================================
# WEBSOCKET CLASSROOM
# ==================================================

@app.websocket("/ws/{room_id}")
async def classroom_socket(
    websocket: WebSocket,
    room_id: str
):

    await websocket.accept()

    if not valid_room_id(room_id):

        await safe_send(
            websocket,
            {
                "type": "error",
                "message": "شناسه کلاس نامعتبر است."
            }
        )

        await websocket.close(code=1008)
        return

    username = clean_name(
        websocket.query_params.get("name")
    )

    client_id = secrets.token_urlsafe(12)

    session_key = secrets.token_urlsafe(32)

    room = None
    joined = False

    # ----------------------------------------------
    # REGISTER PARTICIPANT
    # ----------------------------------------------

    async with room_lock:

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

            room = {
                "clients": {},
                "owner": None,
                "board": [],
                "files": {},
                "chat_history": []
            }

            rooms[room_id] = room

        clients = room["clients"]

        if len(clients) >= MAX_PARTICIPANTS:

            await safe_send(
                websocket,
                {
                    "type": "error",
                    "message": "این کلاس به ظرفیت ۵۰ نفر رسیده است."
                }
            )

            await websocket.close(code=1008)
            return

        # اولین واردشونده مدیر می‌شود
        is_first = len(clients) == 0

        role = "teacher" if is_first else "student"

        if is_first:
            room["owner"] = client_id

        # اختصاص حداکثر ۱۰ جایگاه انتشار
        used_slots = sum(
            1
            for item in clients.values()
            if item["can_publish"]
        )

        can_publish = used_slots < MAX_PUBLISHERS

        client = {
            "ws": websocket,
            "name": username,
            "session_key": session_key,
            "role": role,
            "can_publish": can_publish,
            "last_chat": 0
        }

        existing = [
            {
                "id": cid,
                "name": item["name"],
                "role": item["role"],
                "can_publish": item["can_publish"]
            }

            for cid, item in clients.items()
        ]

        clients[client_id] = client

        joined = True

        # اطلاعات اولیه کاربر
        participant_list = [
            {
                "id": cid,
                "name": item["name"],
                "role": item["role"],
                "can_publish": item["can_publish"]
            }

            for cid, item in clients.items()
        ]

        initial_data = {
            "type": "joined",
            "client_id": client_id,
            "session_key": session_key,
            "room_id": room_id,
            "role": role,
            "can_publish": can_publish,
            "participants": participant_list,
            "board": room["board"],
            "chat_history": room["chat_history"],
            "files": [
                public_file(fid, item)
                for fid, item in room["files"].items()
            ]
        }

    # ----------------------------------------------
    # SEND INITIAL DATA
    # ----------------------------------------------

    await safe_send(
        websocket,
        initial_data
    )

    # ----------------------------------------------
    # ANNOUNCE NEW PARTICIPANT
    # ----------------------------------------------

    await broadcast(
        room,
        {
            "type": "peer_joined",
            "id": client_id,
            "name": username,
            "role": role,
            "can_publish": can_publish
        },
        exclude=client_id
    )

    try:

        # ==========================================
        # MAIN MESSAGE LOOP
        # ==========================================

        while True:

            raw = await websocket.receive_text()

            if len(raw) > MAX_WS_MESSAGE:

                await safe_send(
                    websocket,
                    {
                        "type": "error",
                        "message": "پیام بیش از اندازه بزرگ است."
                    }
                )

                continue

            try:

                message = json.loads(raw)

            except json.JSONDecodeError:

                continue

            if not isinstance(message, dict):
                continue

            kind = message.get("type")

            # --------------------------------------
            # HEARTBEAT
            # --------------------------------------

            if kind == "ping":

                await safe_send(
                    websocket,
                    {"type": "pong"}
                )

            # --------------------------------------
            # CHAT
            # --------------------------------------

            elif kind == "chat":

                text = str(
                    message.get("text", "")
                ).strip()

                if not text:
                    continue

                text = text[:MAX_CHAT_LENGTH]

                now = time.monotonic()

                remaining = (
                    CHAT_COOLDOWN
                    - (now - client["last_chat"])
                )

                if remaining > 0:

                    await safe_send(
                        websocket,
                        {
                            "type": "error",
                            "code": "CHAT_COOLDOWN",
                            "retry_after": max(
                                1,
                                int(remaining) + 1
                            ),
                            "message": (
                                "برای ارسال پیام بعدی "
                                "باید ۵ ثانیه صبر کنی."
                            )
                        }
                    )

                    continue

                client["last_chat"] = now

                chat_message = {
                    "type": "chat",
                    "from": client_id,
                    "name": username,
                    "text": text,
                    "timestamp": int(time.time())
                }

                room["chat_history"].append(
                    chat_message
                )

                room["chat_history"] = (
                    room["chat_history"][-100:]
                )

                await broadcast(
                    room,
                    chat_message
                )

            # --------------------------------------
            # BOARD: BEGIN STROKE
            # --------------------------------------

            elif kind == "board_begin":

                if client["role"] != "teacher":

                    await safe_send(
                        websocket,
                        {
                            "type": "error",
                            "message": (
                                "فقط مدیر کلاس اجازه "
                                "نوشتن روی تخته را دارد."
                            )
                        }
                    )

                    continue

                stroke = message.get("stroke", {})

                if not isinstance(stroke, dict):
                    continue

                stroke_id = str(
                    stroke.get("id", "")
                )

                color = str(
                    stroke.get("color", "#29245f")
                )

                if not re.fullmatch(
                    r"[A-Za-z0-9_-]{1,60}",
                    stroke_id
                ):
                    continue

                if not re.fullmatch(
                    r"#[0-9a-fA-F]{6}",
                    color
                ):
                    color = "#29245f"

                points = stroke.get("points", [])

                if not isinstance(points, list):
                    continue

                if not points or len(points) > 2:
                    continue

                first = points[0]

                if not isinstance(first, dict):
                    continue

                x = valid_point(first.get("x"))
                y = valid_point(first.get("y"))

                if x is None or y is None:
                    continue

                try:

                    width = float(
                        stroke.get("width", 4)
                    )

                except (ValueError, TypeError):

                    width = 4

                width = max(
                    1,
                    min(30, width)
                )

                saved_stroke = {
                    "id": stroke_id,
                    "color": color,
                    "width": width,
                    "erase": bool(
                        stroke.get("erase", False)
                    ),
                    "points": [
                        {"x": x, "y": y}
                    ]
                }

                room["board"].append(
                    saved_stroke
                )

                # محدودیت حافظه تخته
                if len(room["board"]) > 400:
                    room["board"] = room["board"][-400:]

                await broadcast(
                    room,
                    {
                        "type": "board_begin",
                        "stroke": saved_stroke
                    },
                    exclude=client_id
                )

            # --------------------------------------
            # BOARD: POINT
            # --------------------------------------

            elif kind == "board_point":

                if client["role"] != "teacher":
                    continue

                stroke_id = str(
                    message.get("id", "")
                )

                x = valid_point(
                    message.get("x")
                )

                y = valid_point(
                    message.get("y")
                )

                if x is None or y is None:
                    continue

                target = None

                for stroke in reversed(room["board"]):

                    if stroke["id"] == stroke_id:
                        target = stroke
                        break

                if target is None:
                    continue

                if len(target["points"]) >= 1500:
                    continue

                point = {
                    "x": x,
                    "y": y
                }

                target["points"].append(point)

                await broadcast(
                    room,
                    {
                        "type": "board_point",
                        "id": stroke_id,
                        "x": x,
                        "y": y
                    },
                    exclude=client_id
                )

            # --------------------------------------
            # BOARD: END STROKE
            # --------------------------------------

            elif kind == "board_end":

                if client["role"] != "teacher":
                    continue

                await broadcast(
                    room,
                    {
                        "type": "board_end",
                        "id": str(message.get("id", ""))
                    },
                    exclude=client_id
                )

            # --------------------------------------
            # BOARD: CLEAR
            # --------------------------------------

            elif kind == "board_clear":

                if client["role"] != "teacher":
                    continue

                room["board"].clear()

                await broadcast(
                    room,
                    {
                        "type": "board_clear"
                    },
                    exclude=client_id
                )

            # --------------------------------------
            # UNKNOWN MESSAGE
            # --------------------------------------

            else:

                continue

    except WebSocketDisconnect:

        pass

    except Exception as error:

        print(
            "HAMMEET SOCKET ERROR:",
            type(error).__name__
        )

    finally:

        # ==========================================
        # REMOVE PARTICIPANT
        # ==========================================

        if joined:

            role_changed = None
            promoted_media = None
            empty_room = False

            async with room_lock:

                current_room = rooms.get(room_id)

                if current_room:

                    removed = current_room[
                        "clients"
                    ].pop(client_id, None)

                    if removed:

                        # انتقال مدیریت به قدیمی‌ترین عضو
                        if current_room["owner"] == client_id:

                            if current_room["clients"]:

                                new_owner_id = next(
                                    iter(current_room["clients"])
                                )

                                new_owner = current_room[
                                    "clients"
                                ][new_owner_id]

                                new_owner["role"] = "teacher"

                                current_room["owner"] = (
                                    new_owner_id
                                )

                                role_changed = {
                                    "type": "role_changed",
                                    "id": new_owner_id,
                                    "name": new_owner["name"],
                                    "role": "teacher"
                                }

                            else:

                                current_room["owner"] = None

                        # آزاد شدن جایگاه انتشار
                        if removed["can_publish"]:

                            for next_id, next_client in (
                                current_room["clients"].items()
                            ):

                                if not next_client["can_publish"]:

                                    next_client[
                                        "can_publish"
                                    ] = True

                                    promoted_media = {
                                        "ws": next_client["ws"],
                                        "id": next_id
                                    }

                                    break

                        empty_room = not current_room["clients"]

                        if empty_room:

                            rooms.pop(room_id, None)

            # اطلاع خروج
            if not empty_room:

                await broadcast(
                    room,
                    {
                        "type": "peer_left",
                        "id": client_id,
                        "name": username
                    }
                )

                if role_changed:

                    await broadcast(
                        room,
                        role_changed
                    )

                if promoted_media:

                    await safe_send(
                        promoted_media["ws"],
                        {
                            "type": "media_slot_granted",
                            "id": promoted_media["id"]
                        }
                    )

            else:

                # حذف فایل‌های موقت پس از خروج آخرین نفر
                try:

                    folder = FILE_ROOT / room_id

                    if folder.exists():
                        shutil.rmtree(folder)

                except Exception:
                    pass


# ==================================================
# FILE UPLOAD
# ==================================================

@app.post("/api/files/{room_id}")
async def upload_class_file(
    room_id: str,
    file: UploadFile = File(...),
    x_session_key: str = Header(
        default="",
        alias="X-Session-Key"
    )
):

    if not valid_room_id(room_id):

        raise HTTPException(
            status_code=400,
            detail="شناسه کلاس نامعتبر است."
        )

    async with room_lock:

        room = rooms.get(room_id)

        authenticated = authenticate(
            room_id,
            x_session_key
        )

        if not room or not authenticated:

            raise HTTPException(
                status_code=403,
                detail="برای ارسال فایل باید عضو کلاس باشی."
            )

        client_id, client = authenticated

        if len(room["files"]) >= MAX_FILES_PER_ROOM:

            raise HTTPException(
                status_code=400,
                detail="تعداد فایل‌های این کلاس به حد مجاز رسیده است."
            )

        current_storage = sum(
            item["size"]
            for item in room["files"].values()
        )

        uploader_name = client["name"]

    original_name = str(
        file.filename or "shared-file"
    )

    # حذف مسیرهای احتمالی از نام فایل
    original_name = (
        original_name
        .replace("\\", "/")
        .split("/")[-1]
    )

    original_name = "".join(
        char
        for char in original_name
        if char.isprintable()
    )[:150]

    if not original_name:
        original_name = "shared-file"

    file_id = secrets.token_urlsafe(18)

    folder = FILE_ROOT / room_id
    folder.mkdir(
        parents=True,
        exist_ok=True
    )

    destination = folder / file_id

    size = 0

    try:

        with open(destination, "wb") as output:

            while True:

                chunk = await file.read(
                    1024 * 1024
                )

                if not chunk:
                    break

                size += len(chunk)

                if size > MAX_FILE_SIZE:

                    raise HTTPException(
                        status_code=413,
                        detail="حداکثر حجم هر فایل ۲۵ مگابایت است."
                    )

                if current_storage + size > MAX_ROOM_STORAGE:

                    raise HTTPException(
                        status_code=413,
                        detail="فضای اشتراک فایل این کلاس تکمیل شده است."
                    )

                output.write(chunk)

        if size == 0:

            raise HTTPException(
                status_code=400,
                detail="فایل خالی است."
            )

    except Exception:

        try:
            destination.unlink(missing_ok=True)
        except Exception:
            pass

        raise

    finally:

        await file.close()

    file_info = {
        "name": original_name,
        "size": size,
        "uploader": uploader_name,
        "path": str(destination)
    }

    async with room_lock:

        room = rooms.get(room_id)

        if not room or client_id not in room["clients"]:

            destination.unlink(missing_ok=True)

            raise HTTPException(
                status_code=403,
                detail="کاربر از کلاس خارج شده است."
            )

        room["files"][file_id] = file_info

    public_info = public_file(
        file_id,
        file_info
    )

    await broadcast(
        room,
        {
            "type": "file_shared",
            "file": public_info
        }
    )

    return {
        "success": True,
        "file": public_info
    }


# ==================================================
# FILE DOWNLOAD
# ==================================================

@app.get("/api/files/{room_id}/{file_id}")
async def download_class_file(
    room_id: str,
    file_id: str,
    x_session_key: str = Header(
        default="",
        alias="X-Session-Key"
    )
):

    if not valid_room_id(room_id):

        raise HTTPException(
            status_code=400,
            detail="شناسه کلاس نامعتبر است."
        )

    async with room_lock:

        room = rooms.get(room_id)

        authenticated = authenticate(
            room_id,
            x_session_key
        )

        if not room or not authenticated:

            raise HTTPException(
                status_code=403,
                detail="برای دریافت فایل باید عضو کلاس باشی."
            )

        file_info = room["files"].get(file_id)

        if not file_info:

            raise HTTPException(
                status_code=404,
                detail="فایل پیدا نشد."
            )

        file_path = Path(
            file_info["path"]
        )

        file_name = file_info["name"]

    if not file_path.is_file():

        raise HTTPException(
            status_code=404,
            detail="فایل دیگر در دسترس نیست."
        )

    return FileResponse(
        path=file_path,
        filename=file_name,
        media_type="application/octet-stream",
        headers={
            "X-Content-Type-Options": "nosniff",
            "Cache-Control": "no-store"
        }
    )


# ==================================================
# END
# ==================================================


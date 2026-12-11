
import os
import re
import time
import json
import shutil
import secrets
import asyncio
import hmac
import hashlib
import sqlite3
import unicodedata
import csv
import io
from contextlib import contextmanager
from collections import defaultdict, deque
from urllib.parse import urlparse

from pathlib import Path
from datetime import timedelta, datetime, timezone

from fastapi import (
    FastAPI,
    WebSocket,
    WebSocketDisconnect,
    HTTPException,
    UploadFile,
    File,
    Header,
    Request,
    Response
)

from fastapi.responses import FileResponse, StreamingResponse
from pydantic import BaseModel

from livekit import api


# ==================================================
# HAMMEET BACKEND
# ==================================================

app = FastAPI(
    title="HAMMEET",
    description="Online Classroom Platform",
    version="3.0.0"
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
upload_lock = asyncio.Lock()

# Persistent profile and attendance storage. Set DATABASE_PATH to a persistent
# volume path on hosts whose application filesystem is temporary.
PROFILE_COOKIE = "shayan_profile_session"
SESSION_TTL_SECONDS = 30 * 24 * 60 * 60
PASSWORD_ITERATIONS = 310_000
ROOM_IDLE_TTL = 24 * 60 * 60
LOGIN_ATTEMPTS = defaultdict(deque)

DATA_DIR = Path(os.getenv("DATA_DIR", str(Path(__file__).parent / "data")))
DB_PATH = Path(os.getenv("DATABASE_PATH", str(DATA_DIR / "hammeet.sqlite3")))
DB_PATH.parent.mkdir(parents=True, exist_ok=True)


def db_connect():
    conn = sqlite3.connect(str(DB_PATH), timeout=20, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 20000")
    return conn


@contextmanager
def db_session():
    conn = db_connect()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_database():
    with db_session() as conn:
        conn.execute("PRAGMA journal_mode = WAL")
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS profiles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                name_key TEXT NOT NULL UNIQUE,
                password_salt TEXT NOT NULL,
                password_hash TEXT NOT NULL,
                class_name TEXT NOT NULL,
                school_name TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS profile_sessions (
                token_hash TEXT PRIMARY KEY,
                profile_id INTEGER NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
                expires_at INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_profile_sessions_expiry
                ON profile_sessions(expires_at);
            CREATE TABLE IF NOT EXISTS profile_attendance (
                profile_id INTEGER NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
                room_id TEXT NOT NULL,
                attendance_date TEXT NOT NULL,
                student_name TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('present','absent')),
                recorded_at INTEGER NOT NULL,
                PRIMARY KEY(profile_id, room_id, attendance_date)
            );
            CREATE INDEX IF NOT EXISTS idx_profile_attendance_profile
                ON profile_attendance(profile_id, attendance_date DESC);
            CREATE TABLE IF NOT EXISTS room_snapshots (
                room_id TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
        """)
        conn.execute("DELETE FROM profile_sessions WHERE expires_at < ?", (int(time.time()),))


init_database()

MEDIA_PERMISSIONS = ("microphone", "camera", "screen_share")
ALL_PERMISSIONS = {
    "microphone", "camera", "board_write", "file_upload",
    "screen_share", "chat", "raise_hand"
}
ALLOWED_FILE_EXTENSIONS = {
    ".png", ".jpg", ".jpeg", ".webp", ".gif", ".pdf",
    ".mp4", ".webm", ".mov", ".m4v", ".mp3", ".wav", ".ogg", ".m4a"
}


def make_room_state():
    now = time.time()
    return {
        "clients": {}, "owner": None, "board": [], "files": {},
        "chat_history": [], "active_presentation": {"type": "board"},
        "active_prompt": None, "attendance": {},
        "created_at": now, "last_activity": now
    }


def persist_room_state(room_id, room):
    """Store the resumable classroom state; live sockets are never serialized."""
    payload = {
        "board": room.get("board", [])[-400:],
        "files": room.get("files", {}),
        "chat_history": room.get("chat_history", [])[-100:],
        "active_presentation": room.get("active_presentation", {"type": "board"}),
        "attendance": room.get("attendance", {}),
        "created_at": room.get("created_at", time.time()),
        "last_activity": room.get("last_activity", time.time())
    }
    with db_session() as conn:
        conn.execute(
            "INSERT INTO room_snapshots(room_id,payload,updated_at) VALUES(?,?,?) "
            "ON CONFLICT(room_id) DO UPDATE SET payload=excluded.payload,updated_at=excluded.updated_at",
            (room_id, json.dumps(payload, ensure_ascii=False, separators=(",", ":")), int(time.time()))
        )


def restore_room_snapshots():
    """Restore empty rooms after a process restart so boards and attendance survive."""
    now = time.time()
    with db_session() as conn:
        rows = conn.execute("SELECT room_id,payload FROM room_snapshots").fetchall()
    for row in rows:
        room_id = str(row["room_id"])
        if not valid_room_id(room_id):
            continue
        try:
            saved = json.loads(row["payload"])
            if not isinstance(saved, dict):
                continue
            last_activity = float(saved.get("last_activity", now))
            if now - last_activity > ROOM_IDLE_TTL:
                with db_session() as conn:
                    conn.execute("DELETE FROM room_snapshots WHERE room_id=?", (room_id,))
                continue
            room = make_room_state()
            room["board"] = saved.get("board", []) if isinstance(saved.get("board"), list) else []
            room["chat_history"] = saved.get("chat_history", []) if isinstance(saved.get("chat_history"), list) else []
            room["files"] = saved.get("files", {}) if isinstance(saved.get("files"), dict) else {}
            room["files"] = {fid: item for fid, item in room["files"].items() if isinstance(item, dict) and Path(str(item.get("path", ""))).is_file()}
            room["active_presentation"] = saved.get("active_presentation") or {"type": "board"}
            if room["active_presentation"].get("type") == "file" and room["active_presentation"].get("file_id") not in room["files"]:
                room["active_presentation"] = {"type": "board"}
            room["attendance"] = saved.get("attendance", {}) if isinstance(saved.get("attendance"), dict) else {}
            room["created_at"] = float(saved.get("created_at", now))
            room["last_activity"] = last_activity
            room["owner"] = None
            room["active_prompt"] = None
            room["clients"] = {}
            rooms[room_id] = room
        except (ValueError, TypeError, json.JSONDecodeError):
            continue


def normalized_name(value):
    value = unicodedata.normalize("NFKC", str(value or "")).strip()
    value = value.replace("ي", "ی").replace("ك", "ک")
    return " ".join(value.casefold().split())


def password_digest(password, salt):
    return hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt, PASSWORD_ITERATIONS
    ).hex()


def profile_public(row):
    return {
        "id": int(row["id"]), "name": row["name"],
        "class_name": row["class_name"], "school_name": row["school_name"],
        "created_at": int(row["created_at"])
    }


def issue_profile_session(profile_id):
    token = secrets.token_urlsafe(36)
    now = int(time.time())
    with db_session() as conn:
        conn.execute(
            "INSERT INTO profile_sessions(token_hash, profile_id, expires_at, created_at) VALUES(?,?,?,?)",
            (hashlib.sha256(token.encode()).hexdigest(), profile_id,
             now + SESSION_TTL_SECONDS, now)
        )
    return token


def lookup_profile_session(token):
    if not token or len(token) > 256:
        return None
    token_hash = hashlib.sha256(token.encode()).hexdigest()
    with db_session() as conn:
        row = conn.execute(
            "SELECT p.* FROM profile_sessions s JOIN profiles p ON p.id=s.profile_id "
            "WHERE s.token_hash=? AND s.expires_at>?",
            (token_hash, int(time.time()))
        ).fetchone()
    return dict(row) if row else None


def profile_for_request(request: Request):
    profile = lookup_profile_session(request.cookies.get(PROFILE_COOKIE, ""))
    if not profile:
        raise HTTPException(status_code=401, detail="برای مشاهده این بخش ابتدا وارد پروفایل شوید.")
    return profile


def set_profile_cookie(response: Response, request: Request, token: str):
    forwarded = request.headers.get("x-forwarded-proto", "").split(",")[0].strip()
    secure = request.url.scheme == "https" or forwarded == "https"
    response.set_cookie(
        PROFILE_COOKIE, token, max_age=SESSION_TTL_SECONDS,
        httponly=True, secure=secure, samesite="strict", path="/"
    )


def record_profile_attendance(profile_id, room_id, student_name, status):
    if not profile_id or status not in {"present", "absent"}:
        return
    day = datetime.now().astimezone().date().isoformat()
    with db_session() as conn:
        conn.execute(
            "INSERT INTO profile_attendance(profile_id, room_id, attendance_date, student_name, status, recorded_at) "
            "VALUES(?,?,?,?,?,?) ON CONFLICT(profile_id, room_id, attendance_date) DO UPDATE SET "
            "student_name=excluded.student_name, status=excluded.status, recorded_at=excluded.recorded_at",
            (profile_id, room_id, day, student_name, status, int(time.time()))
        )


def has_media_permissions(client):
    permissions = client.get("permissions", {})
    return any(bool(permissions.get(key)) for key in MEDIA_PERMISSIONS)


def refresh_media_slots(room):
    """Keep the room at or below ten publishing participants and promote waiters in order."""
    clients = room.get("clients", {})
    used = sum(1 for c in clients.values() if c.get("can_publish"))
    promoted = []

    # The teacher always keeps the first reserved publishing place.
    for client in clients.values():
        if client.get("role") == "teacher":
            if not client.get("can_publish"):
                client["can_publish"] = True
                used += 1
            client["media_slot_requested"] = False

    used = sum(1 for c in clients.values() if c.get("can_publish"))
    for client_id, client in clients.items():
        if client.get("role") == "teacher":
            continue
        wants_media = has_media_permissions(client)
        if not wants_media:
            if client.get("can_publish"):
                used = max(0, used - 1)
            client["can_publish"] = False
            client["media_slot_requested"] = False
        elif client.get("can_publish"):
            client["media_slot_requested"] = False
        else:
            client["media_slot_requested"] = True
            if used < MAX_PUBLISHERS:
                client["can_publish"] = True
                client["media_slot_requested"] = False
                used += 1
                promoted.append((client_id, client))
    return promoted


def purge_idle_rooms(now=None):
    now = now or time.time()
    expired = [
        room_id for room_id, room in rooms.items()
        if not room.get("clients") and now - room.get("last_activity", now) > ROOM_IDLE_TTL
    ]
    for room_id in expired:
        rooms.pop(room_id, None)
        try:
            with db_session() as conn:
                conn.execute("DELETE FROM room_snapshots WHERE room_id=?", (room_id,))
        except Exception:
            pass
        try:
            shutil.rmtree(FILE_ROOT / room_id, ignore_errors=True)
        except Exception:
            pass


def enforce_login_rate_limit(ip):
    now = time.time()
    bucket = LOGIN_ATTEMPTS[ip]
    while bucket and now - bucket[0] > 900:
        bucket.popleft()
    if len(bucket) >= 8:
        raise HTTPException(status_code=429, detail="تلاش‌های ورود بیش از حد بوده است؛ ۱۵ دقیقه بعد دوباره امتحان کنید.")
    bucket.append(now)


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


restore_room_snapshots()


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
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Cross-Origin-Opener-Policy"] = "same-origin"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"

    response.headers["Permissions-Policy"] = (
        "camera=(self), microphone=(self), "
        "display-capture=(self)"
    )

    response.headers["Cache-Control"] = "no-store"
    if request.url.scheme == "https" or request.headers.get("x-forwarded-proto", "").split(",")[0].strip() == "https":
        response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"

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
        "version": "3.0.0",
        "active_rooms": len(rooms),
        "participants": participants,
        "room_limit": MAX_PARTICIPANTS,
        "publisher_limit": MAX_PUBLISHERS,
        "profile_storage": "sqlite",
        "room_state_storage": "SQLite snapshots + in-memory live sockets (single worker)"
    }


# ==================================================
# STUDENT PROFILES
# ==================================================

class ProfileCreateRequest(BaseModel):
    name: str
    password: str
    class_name: str
    school_name: str


class ProfileLoginRequest(BaseModel):
    name: str
    password: str


@app.post("/api/profiles", status_code=201)
async def create_profile(data: ProfileCreateRequest, request: Request, response: Response):
    name = " ".join(str(data.name or "").split())[:60]
    class_name = " ".join(str(data.class_name or "").split())[:50]
    school_name = " ".join(str(data.school_name or "").split())[:100]
    password = str(data.password or "")
    name_key = normalized_name(name)

    if len(name) < 2 or not class_name or not school_name:
        raise HTTPException(status_code=400, detail="نام، کلاس و مدرسه باید کامل وارد شوند.")
    if len(password) < 8:
        raise HTTPException(status_code=400, detail="رمز عبور باید حداقل ۸ نویسه داشته باشد.")
    if len(password) > 128:
        raise HTTPException(status_code=400, detail="رمز عبور بیش از اندازه بلند است.")

    salt = secrets.token_bytes(16)
    digest = password_digest(password, salt)
    try:
        with db_session() as conn:
            cursor = conn.execute(
                "INSERT INTO profiles(name,name_key,password_salt,password_hash,class_name,school_name,created_at) VALUES(?,?,?,?,?,?,?)",
                (name, name_key, salt.hex(), digest, class_name, school_name, int(time.time()))
            )
            profile_id = cursor.lastrowid
            row = conn.execute("SELECT * FROM profiles WHERE id=?", (profile_id,)).fetchone()
    except sqlite3.IntegrityError:
        raise HTTPException(status_code=409, detail="با این نام قبلاً پروفایل ساخته شده است؛ از صفحه ورود استفاده کنید.")

    token = issue_profile_session(profile_id)
    set_profile_cookie(response, request, token)
    return {"success": True, "profile": profile_public(row)}


@app.post("/api/profiles/login")
async def login_profile(data: ProfileLoginRequest, request: Request, response: Response):
    ip = request.client.host if request.client else "unknown"
    enforce_login_rate_limit(ip)
    name_key = normalized_name(data.name)
    with db_session() as conn:
        row = conn.execute("SELECT * FROM profiles WHERE name_key=?", (name_key,)).fetchone()
    password = str(data.password or "")
    valid = False
    if row and len(password) <= 128:
        expected = password_digest(password, bytes.fromhex(row["password_salt"]))
        valid = hmac.compare_digest(expected, row["password_hash"])
    if not valid:
        raise HTTPException(status_code=401, detail="نام دانش‌آموز یا رمز عبور درست نیست.")
    LOGIN_ATTEMPTS.pop(ip, None)
    token = issue_profile_session(int(row["id"]))
    set_profile_cookie(response, request, token)
    return {"success": True, "profile": profile_public(row)}


@app.get("/api/profiles/me")
async def current_profile(request: Request):
    profile = profile_for_request(request)
    return {"profile": profile_public(profile)}


@app.post("/api/profiles/logout")
async def logout_profile(request: Request, response: Response):
    token = request.cookies.get(PROFILE_COOKIE, "")
    if token:
        with db_session() as conn:
            conn.execute("DELETE FROM profile_sessions WHERE token_hash=?", (hashlib.sha256(token.encode()).hexdigest(),))
    response.delete_cookie(PROFILE_COOKIE, path="/", httponly=True, samesite="strict")
    return {"success": True}


@app.get("/api/attendance/me")
async def my_attendance(request: Request):
    profile = profile_for_request(request)
    with db_session() as conn:
        rows = conn.execute(
            "SELECT room_id,attendance_date,student_name,status,recorded_at FROM profile_attendance "
            "WHERE profile_id=? ORDER BY attendance_date DESC, recorded_at DESC LIMIT 500",
            (profile["id"],)
        ).fetchall()
    records = [dict(row) for row in rows]
    return {
        "profile": profile_public(profile),
        "present_count": sum(1 for row in records if row["status"] == "present"),
        "absent_count": sum(1 for row in records if row["status"] == "absent"),
        "records": records
    }


def make_xlsx_response(rows, filename):
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment
    except ImportError:
        raise HTTPException(status_code=503, detail="کتابخانه openpyxl نصب نیست؛ requirements.txt را نصب کنید.")
    wb = Workbook()
    ws = wb.active
    ws.title = "حضور و غیاب"
    ws.append(["تاریخ", "کد کلاس", "نام دانش‌آموز", "وضعیت"])
    for row in rows:
        ws.append([row.get("attendance_date", ""), row.get("room_id", ""), row.get("student_name", ""), "حاضر" if row.get("status") == "present" else "غایب"])
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="263B5B")
        cell.alignment = Alignment(horizontal="center")
    for column, width in {"A": 18, "B": 20, "C": 28, "D": 16}.items():
        ws.column_dimensions[column].width = width
    ws.freeze_panes = "A2"
    buffer = io.BytesIO()
    wb.save(buffer)
    buffer.seek(0)
    return StreamingResponse(
        buffer,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename}"', "Cache-Control": "no-store"}
    )


@app.get("/api/attendance/me/export.xlsx")
async def export_my_attendance(request: Request):
    profile = profile_for_request(request)
    with db_session() as conn:
        rows = [dict(row) for row in conn.execute(
            "SELECT room_id,attendance_date,student_name,status,recorded_at FROM profile_attendance "
            "WHERE profile_id=? ORDER BY attendance_date DESC",
            (profile["id"],)
        ).fetchall()]
    return make_xlsx_response(rows, "my-attendance.xlsx")


# ==================================================
# CREATE ROOM
# ==================================================

@app.post("/api/rooms")
async def create_room():
    async with room_lock:
        purge_idle_rooms()
        if len(rooms) >= MAX_ROOMS:
            raise HTTPException(status_code=503, detail="ظرفیت ساخت کلاس تکمیل شده است.")
        room_id = secrets.token_urlsafe(9)
        while room_id in rooms:
            room_id = secrets.token_urlsafe(9)
        rooms[room_id] = make_room_state()
        persist_room_state(room_id, rooms[room_id])
    return {"success": True, "room_id": room_id}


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

        permissions = client.get("permissions", {})
        can_publish = bool(client.get("can_publish")) and has_media_permissions(client)
        publish_sources = []
        if can_publish and permissions.get("microphone"):
            publish_sources.append("microphone")
        if can_publish and permissions.get("camera"):
            publish_sources.append("camera")
        if can_publish and permissions.get("screen_share"):
            publish_sources.extend(["screen_share", "screen_share_audio"])
        username = client["name"]

    # LiveKit validates each media source from the signed server-side token.
    grants = api.VideoGrants(
        room_join=True,
        room=data.room_id,
        can_publish=bool(publish_sources),
        can_publish_sources=publish_sources,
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

    profile = lookup_profile_session(websocket.cookies.get(PROFILE_COOKIE, ""))
    username = clean_name(profile["name"] if profile else websocket.query_params.get("name"))
    profile_id = int(profile["id"]) if profile else None

    client_id = secrets.token_urlsafe(12)

    session_key = secrets.token_urlsafe(32)

    room = None
    joined = False

    # ----------------------------------------------
    # REGISTER PARTICIPANT
    # ----------------------------------------------

    async with room_lock:

        purge_idle_rooms()
        room = rooms.get(room_id)
        if room is None:
            await safe_send(websocket, {"type": "error", "message": "کلاس پیدا نشد؛ کد دعوت را بررسی کنید."})
            await websocket.close(code=1008)
            return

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

        can_publish = role == "teacher"

        client = {
            "ws": websocket,
            "name": username,
            "session_key": session_key,
            "role": role,
            "can_publish": can_publish,
            "permissions": {
                "microphone": role == "teacher",
                "camera": role == "teacher",
                "board_write": role == "teacher",
                "file_upload": role == "teacher",
                "screen_share": role == "teacher",
                "chat": True,
                "raise_hand": True
            },
            "last_chat": 0,
            "last_anonymous_question": 0,
            "media_slot_requested": False,
            "profile_id": profile_id
        }

        existing = [
            {
                "id": cid,
                "name": item["name"],
                "role": item["role"],
                "can_publish": item["can_publish"],
                "permissions": item.get("permissions", {})
            }

            for cid, item in clients.items()
        ]

        clients[client_id] = client
        room["last_activity"] = time.time()

        joined = True

        # اطلاعات اولیه کاربر
        participant_list = [
            {
                "id": cid,
                "name": item["name"],
                "role": item["role"],
                "can_publish": item["can_publish"],
                "permissions": item.get("permissions", {})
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
            ],
            "active_presentation": room.get("active_presentation"),
            "active_prompt": room.get("active_prompt"),
            "attendance": room.get("attendance", {})
        }

        if role == "student":
            day = datetime.now().astimezone().date().isoformat()
            room.setdefault("attendance", {}).setdefault(day, {})[client_id] = {
                "name": username, "status": "present"
            }

    if role == "student" and profile_id:
        record_profile_attendance(profile_id, room_id, username, "present")
    persist_room_state(room_id, room)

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
            "can_publish": client.get("can_publish", False),
            "permissions": client.get("permissions", {})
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
            room["last_activity"] = time.time()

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

                if not (client["role"] == "teacher" or client.get("permissions", {}).get("chat", True)):
                    await safe_send(websocket, {"type": "error", "message": "اجازه ارسال پیام ندارید."})
                    continue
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
                persist_room_state(room_id, room)

                await broadcast(
                    room,
                    chat_message
                )

            # --------------------------------------
            # BOARD: BEGIN STROKE
            # --------------------------------------

            elif kind == "class_event":
                event = message.get("event")
                if not isinstance(event, dict):
                    continue
                event_type = str(event.get("type", ""))
                allowed_events = {"prompt", "prompt-close", "answer", "poll-vote", "anonymous-question", "reaction", "raise-hand"}
                if event_type not in allowed_events:
                    continue
                if event_type in {"prompt", "prompt-close"} and client["role"] != "teacher":
                    continue
                if event_type == "raise-hand" and not client.get("permissions", {}).get("raise_hand", True):
                    await safe_send(websocket, {"type": "error", "message": "اجازه درخواست صحبت برای شما فعال نیست."})
                    continue
                if event_type == "anonymous-question":
                    now = time.monotonic()
                    if now - client.get("last_anonymous_question", 0) < 120:
                        await safe_send(websocket, {"type": "error", "message": "برای ارسال سؤال ناشناس بعدی باید دو دقیقه صبر کنید."})
                        continue
                    client["last_anonymous_question"] = now
                clean_event = {k: v for k, v in event.items() if k in {"type", "id", "kind", "text", "options", "choice", "reaction"}}
                if event_type == "prompt":
                    text_value = str(event.get("text", "")).strip()[:240]
                    kind_value = "poll" if event.get("kind") == "poll" else "question"
                    options = [str(x).strip()[:80] for x in event.get("options", []) if str(x).strip()][:8] if isinstance(event.get("options", []), list) else []
                    if not text_value or (kind_value == "poll" and len(options) < 2):
                        await safe_send(websocket, {"type": "error", "message": "اطلاعات سؤال یا نظرسنجی کامل نیست."})
                        continue
                    clean_event.update({"text": text_value, "kind": kind_value, "options": options})
                    prompt_id = str(event.get("id", ""))[:60]
                    if not prompt_id:
                        continue
                    room["active_prompt"] = {
                        "id": prompt_id, "kind": kind_value,
                        "text": text_value, "options": options,
                        "owner": client_id
                    }
                elif event_type == "prompt-close":
                    room["active_prompt"] = None
                elif event_type in {"answer", "poll-vote"}:
                    prompt = room.get("active_prompt")
                    if client["role"] == "teacher" or not prompt or str(event.get("id", "")) != prompt.get("id"):
                        continue
                    answer = str(event.get("text", event.get("choice", ""))).strip()[:300]
                    if not answer:
                        continue
                    if event_type == "poll-vote" and (prompt.get("kind") != "poll" or answer not in prompt.get("options", [])):
                        continue
                    clean_event["text"] = answer
                    clean_event["choice"] = answer
                elif event_type == "anonymous-question":
                    if client["role"] == "teacher":
                        continue
                    clean_event["text"] = str(event.get("text", "")).strip()[:300]
                    if not clean_event["text"]:
                        continue
                elif event_type == "reaction":
                    if client["role"] == "teacher":
                        continue
                    clean_event["reaction"] = str(event.get("reaction", ""))[:40]
                clean_event["name"] = "ناشناس" if event_type == "anonymous-question" else client["name"]
                await broadcast(room, {"type": "class_event", "event": clean_event, "from": client_id, "role": client["role"]})

            elif kind == "permission_set":
                if client["role"] != "teacher":
                    await safe_send(websocket, {"type": "error", "message": "فقط مدرس می‌تواند مجوزها را تغییر دهد."})
                    continue
                target_id = str(message.get("target_id", ""))
                permission = str(message.get("permission", ""))
                allowed = message.get("allowed") is True
                if permission not in ALL_PERMISSIONS:
                    continue
                target = room["clients"].get(target_id)
                if not target or target.get("role") == "teacher":
                    continue
                target.setdefault("permissions", {})[permission] = allowed
                promoted = refresh_media_slots(room) if permission in MEDIA_PERMISSIONS else []
                update = {
                    "type": "permission_update", "id": target_id,
                    "permission": permission, "allowed": allowed,
                    "permissions": target["permissions"],
                    "can_publish": bool(target.get("can_publish"))
                }
                await broadcast(room, update, exclude=target_id)
                await safe_send(target["ws"], update)
                if target.get("media_slot_requested"):
                    await safe_send(target["ws"], {"type": "media_slot_waiting", "id": target_id})
                for promoted_id, promoted_client in promoted:
                    grant = {"type": "media_slot_granted", "id": promoted_id}
                    await safe_send(promoted_client["ws"], grant)
                    await broadcast(room, grant, exclude=promoted_id)
                    await safe_send(promoted_client["ws"], {
                        "type": "permission_update", "id": promoted_id,
                        "permissions": promoted_client["permissions"],
                        "can_publish": True
                    })

            elif kind == "presentation_set":
                if client["role"] != "teacher":
                    continue
                presentation = message.get("presentation")
                if not isinstance(presentation, dict):
                    continue
                ptype = presentation.get("type")
                if ptype not in {"board", "file", "page"}:
                    continue
                if ptype == "file" and presentation.get("file_id") not in room["files"]:
                    continue
                if ptype == "page":
                    current = room.get("active_presentation") or {}
                    if current.get("type") != "file" or current.get("kind") != "pdf":
                        continue
                    try:
                        requested_page = int(presentation.get("page", 1))
                    except (TypeError, ValueError):
                        requested_page = 1
                    presentation = {**current, "page": max(1, min(500, requested_page))}
                room["active_presentation"] = presentation
                persist_room_state(room_id, room)
                await broadcast(room, {"type": "presentation_update", "presentation": presentation})

            elif kind == "attendance_mark":
                if client["role"] != "teacher":
                    continue
                target_id = str(message.get("target_id", ""))
                status = str(message.get("status", ""))
                if status not in {"present", "absent"} or target_id not in room["clients"]:
                    continue
                day = time.strftime("%Y-%m-%d")
                target_client = room["clients"][target_id]
                room.setdefault("attendance", {}).setdefault(day, {})[target_id] = {
                    "name": target_client["name"], "status": status
                }
                if target_client.get("profile_id"):
                    record_profile_attendance(target_client["profile_id"], room_id, target_client["name"], status)
                persist_room_state(room_id, room)
                await broadcast(room, {"type": "attendance_update", "date": day, "records": room["attendance"][day]})

            elif kind == "board_begin":

                if not (client["role"] == "teacher" or client.get("permissions", {}).get("board_write", False)):

                    await safe_send(
                        websocket,
                        {
                            "type": "error",
                            "message": (
                                "اجازه نوشتن روی تخته برای شما فعال نیست."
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

                if not (client["role"] == "teacher" or client.get("permissions", {}).get("board_write", False)):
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

                if not (client["role"] == "teacher" or client.get("permissions", {}).get("board_write", False)):
                    continue
                persist_room_state(room_id, room)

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

                if not (client["role"] == "teacher" or client.get("permissions", {}).get("board_write", False)):
                    continue

                room["board"].clear()
                persist_room_state(room_id, room)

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
            promoted_media = []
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
                                new_owner["can_publish"] = True
                                new_owner["permissions"] = {
                                    "microphone": True, "camera": True,
                                    "board_write": True, "file_upload": True,
                                    "screen_share": True, "chat": True, "raise_hand": True
                                }

                                current_room["owner"] = (
                                    new_owner_id
                                )
                                current_room["active_prompt"] = None

                                role_changed = {
                                    "type": "role_changed",
                                    "id": new_owner_id,
                                    "name": new_owner["name"],
                                    "role": "teacher"
                                }

                            else:

                                current_room["owner"] = None

                        # Assign any newly free publishing places to waiting members.
                        promoted_media = refresh_media_slots(current_room)
                        empty_room = not current_room["clients"]
                        current_room["last_activity"] = time.time()
                        persist_room_state(room_id, current_room)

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

                for promoted_id, promoted_client in promoted_media:
                    grant = {"type": "media_slot_granted", "id": promoted_id}
                    await safe_send(promoted_client["ws"], grant)
                    await broadcast(room, grant, exclude=promoted_id)
                    await safe_send(promoted_client["ws"], {
                        "type": "permission_update", "id": promoted_id,
                        "permissions": promoted_client["permissions"], "can_publish": True
                    })

            # Keep room state and shared files for a day so a class can resume
            # after a temporary disconnect. Old idle rooms are purged on demand.


# ==================================================
# FILE UPLOAD
# ==================================================

@app.post("/api/files/{room_id}")
async def upload_class_file(
    room_id: str,
    file: UploadFile = File(...),
    x_session_key: str = Header(default="", alias="X-Session-Key")
):
    if not valid_room_id(room_id):
        await file.close()
        raise HTTPException(status_code=400, detail="شناسه کلاس نامعتبر است.")

    original_name = str(file.filename or "shared-file")
    original_name = original_name.replace("\\", "/").split("/")[-1]
    original_name = "".join(char for char in original_name if char.isprintable())[:150]
    if not original_name:
        original_name = "shared-file"
    extension = Path(original_name).suffix.lower()
    if extension not in ALLOWED_FILE_EXTENSIONS:
        await file.close()
        raise HTTPException(status_code=415, detail="این نوع فایل پشتیبانی نمی‌شود. تصویر، PDF، صدا یا ویدئو انتخاب کنید.")

    file_id = secrets.token_urlsafe(18)
    folder = FILE_ROOT / room_id
    folder.mkdir(parents=True, exist_ok=True)
    destination = folder / file_id
    size = 0
    room = None
    uploader_name = ""

    # Serialize uploads so parallel requests cannot exceed the room's storage quota.
    async with upload_lock:
        try:
            async with room_lock:
                room = rooms.get(room_id)
                authenticated = authenticate(room_id, x_session_key)
                if not room or not authenticated:
                    raise HTTPException(status_code=403, detail="برای ارسال فایل باید عضو کلاس باشی.")
                client_id, client = authenticated
                if not (client["role"] == "teacher" or client.get("permissions", {}).get("file_upload", False)):
                    raise HTTPException(status_code=403, detail="مدرس هنوز اجازه بارگذاری فایل نداده است.")
                if len(room["files"]) >= MAX_FILES_PER_ROOM:
                    raise HTTPException(status_code=400, detail="تعداد فایل‌های این کلاس به حد مجاز رسیده است.")
                current_storage = sum(int(item.get("size", 0)) for item in room["files"].values())
                if current_storage >= MAX_ROOM_STORAGE:
                    raise HTTPException(status_code=413, detail="فضای اشتراک فایل این کلاس تکمیل شده است.")
                uploader_name = client["name"]

            with open(destination, "wb") as output:
                while True:
                    chunk = await file.read(1024 * 1024)
                    if not chunk:
                        break
                    size += len(chunk)
                    if size > MAX_FILE_SIZE:
                        raise HTTPException(status_code=413, detail="حداکثر حجم هر فایل ۲۵ مگابایت است.")
                    if current_storage + size > MAX_ROOM_STORAGE:
                        raise HTTPException(status_code=413, detail="فضای اشتراک فایل این کلاس تکمیل شده است.")
                    output.write(chunk)

            if size == 0:
                raise HTTPException(status_code=400, detail="فایل خالی است.")

            file_info = {
                "name": original_name,
                "size": size,
                "uploader": uploader_name,
                "path": str(destination)
            }

            async with room_lock:
                room = rooms.get(room_id)
                current = room["clients"].get(client_id) if room else None
                if not room or not current or not (
                    current["role"] == "teacher" or current.get("permissions", {}).get("file_upload", False)
                ):
                    raise HTTPException(status_code=403, detail="اجازه بارگذاری فایل لغو شده یا از کلاس خارج شده‌اید.")
                latest_storage = sum(int(item.get("size", 0)) for item in room["files"].values())
                if len(room["files"]) >= MAX_FILES_PER_ROOM or latest_storage + size > MAX_ROOM_STORAGE:
                    raise HTTPException(status_code=413, detail="ظرفیت اشتراک فایل کلاس تکمیل شده است.")
                room["files"][file_id] = file_info
                persist_room_state(room_id, room)

        except Exception:
            destination.unlink(missing_ok=True)
            raise
        finally:
            await file.close()

    public_info = public_file(file_id, file_info)
    await broadcast(room, {"type": "file_shared", "file": public_info})
    return {"success": True, "file": public_info}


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
# ENs
# ==================================================



# ==================================================
# ATTENDANCE REPORT (CSV compatible with Excel)
# ==================================================
@app.get("/api/attendance/{room_id}")
async def attendance_report(room_id: str, x_session_key: str = Header(default="", alias="X-Session-Key")):
    if not valid_room_id(room_id):
        raise HTTPException(status_code=400, detail="شناسه کلاس نامعتبر است.")
    async with room_lock:
        room = rooms.get(room_id)
        auth = authenticate(room_id, x_session_key)
        if not room or not auth or auth[1]["role"] != "teacher":
            raise HTTPException(status_code=403, detail="فقط مدرس می‌تواند گزارش حضور را دریافت کند.")
        return {"attendance": room.get("attendance", {}), "participants": [{"id": cid, "name": c["name"]} for cid, c in room["clients"].items()]}

@app.get("/api/attendance/{room_id}/export.csv")
async def attendance_export_csv(room_id: str, x_session_key: str = Header(default="", alias="X-Session-Key")):
    data = await attendance_report(room_id, x_session_key)
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["date", "student", "status"])
    for day, records in data["attendance"].items():
        for record in records.values():
            writer.writerow([day, record.get("name", ""), "present" if record.get("status") == "present" else "absent"])
    content = "\ufeff" + output.getvalue()
    return StreamingResponse(iter([content]), media_type="text/csv; charset=utf-8", headers={"Content-Disposition": 'attachment; filename="attendance-report.csv"'})


@app.get("/api/attendance/{room_id}/export.xlsx")
async def attendance_export_xlsx(room_id: str, x_session_key: str = Header(default="", alias="X-Session-Key")):
    data = await attendance_report(room_id, x_session_key)
    rows = []
    for day, records in data["attendance"].items():
        for record in records.values():
            rows.append({
                "attendance_date": day,
                "room_id": room_id,
                "student_name": record.get("name", ""),
                "status": record.get("status", "absent")
            })
    return make_xlsx_response(rows, "class-attendance.xlsx")

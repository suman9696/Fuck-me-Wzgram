import asyncio
import json
import os
import re
import time
import secrets
from os import environ
from urllib.parse import urlparse
from urllib.request import Request, urlopen
from urllib.error import HTTPError
import urllib.parse
import threading
import tempfile
import logging

# Install uvloop before creating any WZGram clients (Linux/Heroku only).
try:
    import uvloop
    uvloop.install()
    print("uvloop enabled")
except ImportError:
    print("uvloop unavailable; using the default asyncio event loop")

from wzgram import Client, filters
from wzgram.errors import (
    FloodWait,
    InviteHashExpired,
    UserAlreadyParticipant,
    UsernameNotOccupied,
)
from wzgram.types import InlineKeyboardMarkup, InlineKeyboardButton

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("wzgram_bot")


def _is_auth_error(error):
    """Recognize expired/revoked sessions and invalid Telegram credentials."""
    name = type(error).__name__.lower()
    message = str(error).lower()
    markers = (
        "unauthorized", "authkeyunregistered", "authkeyduplicated",
        "sessionrevoked", "sessionexpired", "userdeactivated",
        "bot_token_invalid", "access_token_invalid", "api_id_invalid",
        "invalid bot token", "token is invalid", "not authorized",
        "authorization key", "auth key",
        "session string is corrupted", "phone number is banned",
    )
    return any(x in name or x in message for x in markers)


async def _notify_owner(text):
    """Best-effort owner alert; works only while the bot client is connected."""
    if not OWNER_ID:
        return
    try:
        await safe_call(bot.send_message, OWNER_ID, text)
    except Exception:
        logger.exception("Could not send credential alert to OWNER_ID")


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BOT_TOKEN = environ["TOKEN"]
API_HASH = environ["HASH"]
API_ID = int(environ["ID"])
SESSION_STRING = environ.get("STRING", "").strip()

# WZGram has its own parallel media transfer engine. This setting caps
# simultaneous transfers; it does not directly set per-file chunk workers.
# The higher ceiling is configurable, but excessive concurrency can cause
# Telegram FloodWaits, RAM/disk pressure, or lower throughput on small dynos.
# Higher transfer concurrency can improve throughput when the dyno has enough
# CPU, RAM, disk I/O and network capacity. Keep the ceiling configurable.
MAX_CONCURRENT_TRANSMISSIONS = max(
    1, min(64, int(environ.get("MAX_CONCURRENT_TRANSMISSIONS", "32")))
)

# Bound complete link-processing jobs (not individual media posts). This stops
# bursts of incoming links from starting unlimited downloads/screenshots at once.
MAX_ACTIVE_JOBS = max(1, min(4, int(environ.get("MAX_ACTIVE_JOBS", "2"))))
MAX_PENDING_JOBS_PER_USER = max(1, min(10, int(environ.get("MAX_PENDING_JOBS_PER_USER", "10"))))
MAX_TOTAL_PENDING_JOBS = max(1, min(50, int(environ.get("MAX_TOTAL_PENDING_JOBS", "12"))))
_JOB_SEMAPHORE = asyncio.Semaphore(MAX_ACTIVE_JOBS)
_JOB_COUNTS = {}
_TOTAL_PENDING_JOBS = 0
_JOB_COUNTS_LOCK = asyncio.Lock()

bot = Client(
    "mybot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    max_concurrent_transmissions=MAX_CONCURRENT_TRANSMISSIONS,
)

acc = (
    Client(
        "myacc",
        api_id=API_ID,
        api_hash=API_HASH,
        session_string=SESSION_STRING,
        max_concurrent_transmissions=MAX_CONCURRENT_TRANSMISSIONS,
    )
    if SESSION_STRING
    else None
)

OWNER_ID = int(environ.get("OWNER_ID", "0"))
TARGET_CHAT_ID = environ.get("TARGET_CHAT_ID", "").strip()
AUTO_UPLOAD = True
GENERATE_VIDEO_SCREENSHOTS = environ.get("GENERATE_VIDEO_SCREENSHOTS", "true").lower() in ("1", "true", "yes", "on")
SCREENSHOT_GRID_LAYOUT = environ.get("SCREENSHOT_GRID_LAYOUT", "4x3").strip().lower()
SCREENSHOT_GRID_OPTIONS = {
    "3x3": (3, 3),
    "4x3": (4, 3),
    "5x4": (5, 4),
    "6x4": (6, 4),
}
SCREENSHOT_GRID_COLUMNS, SCREENSHOT_GRID_ROWS = SCREENSHOT_GRID_OPTIONS.get(
    SCREENSHOT_GRID_LAYOUT, SCREENSHOT_GRID_OPTIONS["4x3"]
)
SCREENSHOT_COUNT = max(
    4,
    min(
        SCREENSHOT_GRID_COLUMNS * SCREENSHOT_GRID_ROWS,
        int(environ.get("SCREENSHOT_COUNT", str(SCREENSHOT_GRID_COLUMNS * SCREENSHOT_GRID_ROWS))),
    ),
)
TARGET_CONFIG_FILE = "target_config.json"
MAINTENANCE_MODE = False
HEROKU_API_KEY = environ.get("HEROKU_API_KEY", "").strip()
HEROKU_APP_NAME = environ.get("HEROKU_APP_NAME", "").strip()
HEROKU_DYNO_NAME = environ.get("HEROKU_DYNO_NAME", environ.get("DYNO", "worker.1")).strip()

_progress_last_edit = {}

_PENDING_FILTERS = {}
_MEDIA_FILTERS = ("Video", "Document", "Photo", "Audio", "Voice",
                  "Animation", "Sticker", "Text")


def _filter_keyboard(key, selected):
    rows, row = [], []
    for media_type in _MEDIA_FILTERS:
        mark = "✅" if media_type in selected else "▫️"
        row.append(InlineKeyboardButton(
            f"{mark} {media_type}",
            callback_data=f"mf:{key}:{media_type.lower()}",
        ))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton("Done", callback_data=f"mf:{key}:done")])
    rows.append([InlineKeyboardButton("❌ Cancel", callback_data=f"mf:{key}:cancel")])
    return InlineKeyboardMarkup(rows)


def _chat_reference_from_input(value):
    value = value.strip().rstrip("/")
    if value.startswith("@"):
        return value
    if value.startswith(("https://t.me/", "http://t.me/")):
        parts = [part for part in urlparse(value).path.split("/") if part]
        if len(parts) >= 2 and parts[0] == "c" and parts[1].isdigit():
            return int("-100" + parts[1])
        if len(parts) >= 2 and parts[0] == "b":
            return parts[1]
        if parts and parts[0] not in ("+", "joinchat"):
            return parts[0]
        return None
    return value


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _is_transient_network_error(error):
    """Return True only for errors that are normally temporary."""
    if isinstance(error, (asyncio.TimeoutError, TimeoutError, ConnectionError)):
        return True
    # WZGram/HTTP transport exception names vary between versions.
    name = type(error).__name__.lower()
    return any(token in name for token in (
        "timeout", "connectionreset", "connectionclosed",
        "networkerror", "servererror", "serviceunavailable",
        "internalservererror", "temporarilyunavailable",
    ))


def _retry_is_safe(function):
    """Avoid retrying send operations whose result may be ambiguous after timeout."""
    name = getattr(function, "__name__", "").lower()
    unsafe_prefixes = ("send_", "copy_message", "forward_messages", "forward_message")
    return not name.startswith(unsafe_prefixes)


async def safe_call(function, *args, **kwargs):
    """Call WZGram safely: honor FloodWait and retry transient, safe operations."""
    flood_retries = 0
    network_retries = 0
    operation = getattr(function, "__name__", repr(function))

    while True:
        try:
            return await function(*args, **kwargs)
        except FloodWait as error:
            flood_retries += 1
            wait_seconds = max(1, int(getattr(error, "value", getattr(error, "x", 1))))
            logger.warning("FloodWait in %s; waiting %ss (attempt %s/5)",
                           operation, wait_seconds + 1, flood_retries)
            if flood_retries >= 5:
                logger.exception("FloodWait retry limit reached in %s", operation)
                raise
            await asyncio.sleep(wait_seconds + 1)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            if not _is_transient_network_error(error) or not _retry_is_safe(function):
                logger.exception("Non-retryable failure in %s", operation)
                raise
            network_retries += 1
            if network_retries >= 4:
                logger.exception("Network retry limit reached in %s", operation)
                raise
            delay = min(8, 2 ** (network_retries - 1))
            logger.warning("Temporary network error in %s; retrying in %ss (%s/3): %s",
                           operation, delay, network_retries, type(error).__name__)
            await asyncio.sleep(delay)


def _load_target_config():
    global TARGET_CHAT_ID, AUTO_UPLOAD, MAINTENANCE_MODE, GENERATE_VIDEO_SCREENSHOTS
    try:
        with open(TARGET_CONFIG_FILE, "r", encoding="utf-8") as file:
            data = json.load(file)
        TARGET_CHAT_ID = str(data.get("target_chat_id") or TARGET_CHAT_ID).strip()
        AUTO_UPLOAD = bool(data.get("auto_upload", AUTO_UPLOAD))
        MAINTENANCE_MODE = bool(data.get("maintenance_mode", MAINTENANCE_MODE))
        GENERATE_VIDEO_SCREENSHOTS = bool(
            data.get("generate_video_screenshots", GENERATE_VIDEO_SCREENSHOTS)
        )
    except (OSError, ValueError, TypeError):
        pass


def _save_target_config():
    with open(TARGET_CONFIG_FILE, "w", encoding="utf-8") as file:
        json.dump(
            {"target_chat_id": TARGET_CHAT_ID, "auto_upload": AUTO_UPLOAD,
             "maintenance_mode": MAINTENANCE_MODE,
             "generate_video_screenshots": GENERATE_VIDEO_SCREENSHOTS},
            file,
        )


_load_target_config()


def _is_owner(user_id):
    return bool(OWNER_ID and user_id and int(user_id) == OWNER_ID)


async def _maintenance_notice(message):
    if MAINTENANCE_MODE and not _is_owner(getattr(message.from_user, "id", None)):
        await safe_call(
            bot.send_message, message.chat.id,
            "🛠️ **Bot is currently under maintenance.**\nPlease try again later.",
            reply_to_message_id=message.id,
        )
        return True
    return False


def _restart_heroku_dyno():
    if not HEROKU_API_KEY or not HEROKU_APP_NAME:
        raise RuntimeError("Set HEROKU_API_KEY and HEROKU_APP_NAME in Heroku Config Vars first.")
    dyno = HEROKU_DYNO_NAME or "worker.1"
    url = ("https://api.heroku.com/apps/" + urllib.parse.quote(HEROKU_APP_NAME, safe="")
           + "/dynos/" + urllib.parse.quote(dyno, safe=""))
    request = Request(url, method="DELETE", headers={
        "Authorization": f"Bearer {HEROKU_API_KEY}",
        "Accept": "application/vnd.heroku+json; version=3",
        "Content-Type": "application/json",
    })
    try:
        with urlopen(request, timeout=20) as response:
            return response.status
    except HTTPError as error:
        detail = error.read(500).decode("utf-8", "replace")
        raise RuntimeError(f"Heroku API error {error.code}: {detail}") from error


def _admin_keyboard():
    label = "🟢 Disable Maintenance" if MAINTENANCE_MODE else "🛠️ Enable Maintenance"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(label, callback_data="admin:maintenance")],
        [InlineKeyboardButton("🔄 Restart Heroku Dyno", callback_data="admin:restart_confirm")],
        [InlineKeyboardButton("✖️ Close", callback_data="admin:close")],
    ])


def _destinations(private_chat_id):
    destinations = [private_chat_id]
    if AUTO_UPLOAD and TARGET_CHAT_ID:
        target = (
            int(TARGET_CHAT_ID)
            if TARGET_CHAT_ID.lstrip("-").isdigit()
            else TARGET_CHAT_ID
        )
        if target != private_chat_id:
            destinations.append(target)
    return destinations


async def _send_copy_to_destinations(
    source_chat_id, source_message_id, private_chat_id, reply_to_id=None
):
    for destination in _destinations(private_chat_id):
        kwargs = {}
        if destination == private_chat_id and reply_to_id:
            kwargs["reply_to_message_id"] = reply_to_id
        await safe_call(
            bot.copy_message,
            destination,
            source_chat_id,
            source_message_id,
            **kwargs,
        )


def _get_message_type(message):
    for attribute, label in (
        ("document", "Document"),
        ("video", "Video"),
        ("animation", "Animation"),
        ("sticker", "Sticker"),
        ("voice", "Voice"),
        ("audio", "Audio"),
        ("photo", "Photo"),
    ):
        if getattr(message, attribute, None):
            return label
    if getattr(message, "text", None):
        return "Text"
    return None


def _parse_post_link(text):
    """Return (chat reference, first message ID, last message ID, link type)."""
    cleaned = text.strip()
    # Accept both compact ranges (1831-1836) and spaced ranges (1831 - 1836).
    match = re.search(r"https?://t\.me/[^\s]+(?:\s*-\s*\d+)?", cleaned)
    if not match:
        return None

    url = match.group(0).rstrip(".,)")
    parsed = urlparse(url)
    parts = [part for part in parsed.path.split("/") if part]

    if len(parts) >= 3 and parts[0] == "c":
        chat_ref = int("-100" + parts[1])
        message_part = parts[2]
    elif len(parts) >= 3 and parts[0] == "b":
        chat_ref = parts[1]
        message_part = parts[2]
    elif len(parts) >= 2:
        chat_ref = parts[0]
        message_part = parts[1]
    else:
        return None

    # Accept compact ranges (1874-1878) and spaced ranges (1874 - 1878).
    # The spaced form can be included in the parsed URL path, so trim and
    # validate both sides instead of relying on a separate suffix match.
    message_part = message_part.replace("?single", "").strip()
    range_match = re.fullmatch(r"(\d+)\s*-\s*(\d+)", message_part)
    if range_match:
        first, last = range_match.groups()
    elif message_part.isdigit():
        first = last = message_part
    else:
        return None

    return chat_ref, int(first), int(last), parts[0]


def _is_private_link(text):
    return "https://t.me/+" in text or "https://t.me/joinchat/" in text


def _target_value():
    return (
        int(TARGET_CHAT_ID)
        if TARGET_CHAT_ID.lstrip("-").isdigit()
        else TARGET_CHAT_ID
    )


def _make_video_contact_sheet(video_path, output_path, count=12, columns=4, rows=3):
    """Create a quality-filtered contact sheet using the selected grid layout."""
    try:
        import cv2
        from PIL import Image, ImageDraw, ImageFont
    except ImportError as error:
        raise RuntimeError(
            "Screenshot dependencies are missing. Install opencv-python-headless and Pillow."
        ) from error

    capture = cv2.VideoCapture(video_path)
    if not capture.isOpened():
        raise RuntimeError("OpenCV could not open this video file.")

    try:
        fps = capture.get(cv2.CAP_PROP_FPS) or 0
        frame_count = capture.get(cv2.CAP_PROP_FRAME_COUNT) or 0
        if fps <= 0 or frame_count <= 0:
            raise RuntimeError("Could not read the video's duration.")
        duration = frame_count / fps
        if duration <= 0:
            raise RuntimeError("The video has no readable duration.")

        columns = max(1, int(columns))
        rows = max(1, int(rows))
        count = max(1, min(int(count), columns * rows))
        tile_w, tile_h = 288, 512
        sheet = Image.new("RGB", (columns * tile_w, rows * tile_h), "white")
        draw = ImageDraw.Draw(sheet)
        try:
            font = ImageFont.truetype("DejaVuSans-Bold.ttf", 27)
        except OSError:
            font = ImageFont.load_default()

        # Search a small window around each evenly spaced target timestamp.
        # Prefer sharp, normally exposed frames and reject near-black frames.
        for index in range(count):
            target_time = duration * (index + 1) / (count + 1)
            window = max(0.20, min(1.25, duration / max(count * 2, 1)))
            candidates = []
            for offset in (-1.0, -0.5, 0.0, 0.5, 1.0):
                timestamp = max(0.0, min(duration - 0.05, target_time + offset * window))
                capture.set(cv2.CAP_PROP_POS_MSEC, timestamp * 1000)
                ok, frame = capture.read()
                if not ok or frame is None:
                    continue
                gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
                brightness = float(gray.mean())
                if brightness < 18 or brightness > 247:
                    continue
                sharpness = float(cv2.Laplacian(gray, cv2.CV_64F).var())
                # Brightness penalty avoids washed-out frames; sharpness is
                # the primary score so clear frames are favored.
                exposure_penalty = abs(brightness - 118.0) * 0.12
                score = sharpness - exposure_penalty
                candidates.append((score, timestamp, frame))

            if not candidates:
                continue
            _, timestamp, frame = max(candidates, key=lambda item: item[0])
            frame = cv2.cvtColor(frame, cv2.COLOR_BGR2RGB)
            image = Image.fromarray(frame)
            image.thumbnail((tile_w, tile_h), getattr(Image, "Resampling", Image).LANCZOS)

            x = (index % columns) * tile_w
            y = (index // columns) * tile_h
            tile = Image.new("RGB", (tile_w, tile_h), "white")
            tile.paste(image, ((tile_w - image.width) // 2, (tile_h - image.height) // 2))
            sheet.paste(tile, (x, y))

            label = f"{int(timestamp) // 60}:{int(timestamp) % 60:02d}"
            bbox = draw.textbbox((0, 0), label, font=font)
            label_w = bbox[2] - bbox[0]
            label_h = bbox[3] - bbox[1]
            pad = 10
            label_x = x + tile_w - label_w - pad * 2 - 8
            label_y = y + tile_h - label_h - pad * 2 - 8
            draw.rectangle(
                (label_x, label_y, label_x + label_w + pad * 2, label_y + label_h + pad * 2),
                fill=(0, 0, 0),
            )
            draw.text((label_x + pad, label_y + pad - bbox[1]), label, fill="white", font=font)

        sheet.save(output_path, format="JPEG", quality=94, subsampling=0, optimize=True)
        return output_path
    finally:
        capture.release()


async def _send_video_contact_sheet(
    video_path, target_chat, private_chat=None, screenshot_count=None,
    target_reply_to_message_id=None, video_name=None,
):
    """Send automatic screenshots to TARGET_CHAT_ID and -ss screenshots to the requester too.

    An explicit -ss request overrides GENERATE_VIDEO_SCREENSHOTS for that video.
    """
    # Automatic delivery to TARGET_CHAT_ID follows the owner setting. An
    # explicit -ss request always generates screenshots and adds the requester.
    if not GENERATE_VIDEO_SCREENSHOTS and not private_chat:
        return

    destinations = []
    if target_chat:
        destinations.append(target_chat)
    if private_chat and private_chat not in destinations:
        destinations.append(private_chat)
    if not destinations:
        return

    # A numeric -ss value overrides the screenshot count for this request only.
    # Choose a compact near-square grid (9 -> 3x3, 12 -> 4x3, 20 -> 5x4).
    count = SCREENSHOT_COUNT if screenshot_count is None else max(1, min(24, int(screenshot_count)))
    if screenshot_count is None:
        columns, rows = SCREENSHOT_GRID_COLUMNS, SCREENSHOT_GRID_ROWS
        layout_label = SCREENSHOT_GRID_LAYOUT
    else:
        columns = max(1, int(count ** 0.5))
        while columns * columns < count:
            columns += 1
        rows = (count + columns - 1) // columns
        layout_label = f"{columns}x{rows}"

    screenshot_path = None
    try:
        fd, screenshot_path = tempfile.mkstemp(prefix="video_contact_", suffix=".jpg")
        os.close(fd)
        await asyncio.to_thread(
            _make_video_contact_sheet,
            video_path,
            screenshot_path,
            count,
            columns,
            rows,
        )
        for destination in destinations:
            send_options = {}
            # Include the video's filename only when Telegram supplied one.
            clean_video_name = str(video_name or "").strip().replace("`", "ˋ")
            # Keep the screenshot caption clean: show only the video name,
            # and omit the caption entirely when the source has no filename.
            screenshot_caption = f"🎬 `{clean_video_name}`" if clean_video_name else ""
            # In TARGET_CHAT_ID, attach the screenshot to the copied video post.
            # Private -ss delivery remains a normal message in the requester's PM.
            if (
                target_chat
                and destination == target_chat
                and target_reply_to_message_id
            ):
                send_options["reply_to_message_id"] = target_reply_to_message_id
            await safe_call(
                bot.send_photo,
                destination,
                screenshot_path,
                caption=screenshot_caption,
                **send_options,
            )
    except Exception as error:
        print(f"Video screenshot generation/delivery failed: {error!r}")
    finally:
        if screenshot_path and os.path.isfile(screenshot_path):
            try:
                os.remove(screenshot_path)
            except OSError:
                pass


class TransferProgress:
    """Thread-safe progress callback for WZGram transfer worker threads."""

    def __init__(self, status_message, label):
        self.status_message = status_message
        self.label = label
        self.loop = asyncio.get_running_loop()
        self.last_time = time.monotonic()
        self.last_bytes = 0
        self.speed = 0.0
        self.last_edit = 0.0
        self._callback_lock = threading.Lock()
        self._last_scheduled = 0.0

    def __call__(self, current, total):
        # WZGram may call this from transfer worker threads. Throttle BEFORE
        # scheduling to the event loop so thousands of chunks cannot create
        # a backlog of progress-update coroutines.
        if self.loop.is_closed():
            return

        now = time.monotonic()
        with self._callback_lock:
            is_final = bool(total and current >= total)
            if not is_final and now - self._last_scheduled < 1.0:
                return
            self._last_scheduled = now

        try:
            future = asyncio.run_coroutine_threadsafe(
                self._update(current, total), self.loop
            )
            # Do not wait on the future from the transfer worker thread.
            future.add_done_callback(
                lambda f: f.exception() if not f.cancelled() else None
            )
        except RuntimeError:
            pass

    async def _update(self, current, total):
        if not total:
            return

        now = time.monotonic()
        elapsed = now - self.last_time
        if elapsed >= 0.75:
            delta = max(0, current - self.last_bytes)
            instant = delta / elapsed
            # Smooth short network bursts without hiding sustained throughput.
            self.speed = instant if not self.speed else (
                0.55 * self.speed + 0.45 * instant
            )
            self.last_time = now
            self.last_bytes = current

        if now - self.last_edit < 1.2 and current < total:
            return
        self.last_edit = now

        percent = min(100.0, current * 100.0 / total)
        filled = int(percent // 10)
        bar = "█" * filled + "░" * (10 - filled)
        speed_text = (
            f"{self.speed / (1024 * 1024):.2f} MB/s"
            if self.speed > 0
            else "Calculating…"
        )
        remaining = max(0, total - current)
        eta = int(remaining / self.speed) if self.speed > 0 else 0
        eta_text = f"{eta // 60:02d}:{eta % 60:02d}" if self.speed > 0 else "Calculating…"

        details = (
            f"{self.label}\n"
            f"`{bar}` **{percent:.1f}%**\n"
            f"**Size:** {current / 1048576:.1f} / {total / 1048576:.1f} MB\n"
            f"**Speed:** {speed_text}\n"
            f"**ETA:** {eta_text}"
        )
        try:
            await safe_call(
                bot.edit_message_text,
                self.status_message.chat.id,
                self.status_message.id,
                details,
            )
        except Exception:
            # Ignore unchanged-message and transient edit errors.
            pass


async def _run_limited_job(client, message, selected_types=None,
                          send_private_screenshots=None, screenshot_count=None):
    """Run one complete link request within global and per-user limits."""
    global _TOTAL_PENDING_JOBS
    user_id = getattr(getattr(message, "from_user", None), "id", None)
    user_id = int(user_id or 0)

    async with _JOB_COUNTS_LOCK:
        user_pending = _JOB_COUNTS.get(user_id, 0)
        rejected = (
            user_pending >= MAX_PENDING_JOBS_PER_USER
            or _TOTAL_PENDING_JOBS >= MAX_TOTAL_PENDING_JOBS
        )
        if not rejected:
            _JOB_COUNTS[user_id] = user_pending + 1
            _TOTAL_PENDING_JOBS += 1

    if rejected:
        await safe_call(
            bot.send_message,
            message.chat.id,
            "⚠️ **You have too many pending requests.**\n"
            "Please wait for your current downloads to finish before sending more links.",
            reply_to_message_id=message.id,
        )
        return

    try:
        async with _JOB_SEMAPHORE:
            await _process_message(
                client, message, selected_types,
                send_private_screenshots, screenshot_count,
            )
    finally:
        async with _JOB_COUNTS_LOCK:
            remaining = _JOB_COUNTS.get(user_id, 1) - 1
            if remaining > 0:
                _JOB_COUNTS[user_id] = remaining
            else:
                _JOB_COUNTS.pop(user_id, None)
            _TOTAL_PENDING_JOBS = max(0, _TOTAL_PENDING_JOBS - 1)


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------
@bot.on_message(filters.command(["start"]))
async def send_start(client, message):
    await safe_call(
        bot.send_message,
        message.chat.id,
        f"**♻️ 𝙷𝚒** **{message.from_user.mention}**, "
        "**𝐈 𝐚𝐦 𝐒𝐚𝐯𝐞 𝐑𝐞𝐬𝐭𝐫𝐢𝐜𝐭𝐞𝐝 𝐁𝐨𝐭, 𝐈 𝐜𝐚𝐧 𝐬𝐞𝐧𝐝 𝐲𝐨𝐮 "
        "𝐫𝐞𝐬𝐭𝐫𝐢𝐜𝐭𝐞𝐝 𝐜𝐨𝐧𝐭𝐞𝐧𝐭 𝐛𝐲 𝐢𝐭'𝐬 𝐩𝐨𝐬𝐭 𝐥𝐢𝐧𝐤**\n\n"
        "Send a Telegram post link to get started.\n\n"
        ,
        reply_markup=InlineKeyboardMarkup(
            [[InlineKeyboardButton(
                "☢️ 𝐁𝐨𝐭 𝐃𝐞𝐯𝐞𝐥𝐨𝐩𝐞𝐫",
                url="tg://openmessage?user_id=7771180127",
            )]]
        ),
        reply_to_message_id=message.id,
    )


@bot.on_message(filters.command(["settarget"]) & filters.private)
async def set_target_command(client, message):
    global TARGET_CHAT_ID
    if len(message.command) < 2:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "Usage: `/settarget -1001234567890` or `/settarget @channelusername`",
        )

    value = message.command[1].strip()
    try:
        candidate = str(int(value)) if value.lstrip("-").isdigit() else value
        chat = await safe_call(
            bot.get_chat,
            int(candidate) if candidate.lstrip("-").isdigit() else candidate,
        )
        TARGET_CHAT_ID = candidate
        _save_target_config()
        await safe_call(
            bot.send_message,
            message.chat.id,
            f"✅ Target set to **{chat.title or chat.first_name or TARGET_CHAT_ID}** "
            f"(`{TARGET_CHAT_ID}`).",
        )
    except Exception as error:
        await safe_call(
            bot.send_message,
            message.chat.id,
            f"❌ Could not access that chat: `{str(error)[:400]}`\n"
            "Add the bot to the group/channel first and give it posting permission.",
        )


@bot.on_message(filters.command(["removetarget"]) & filters.private)
async def remove_target_command(client, message):
    global TARGET_CHAT_ID, AUTO_UPLOAD
    if not TARGET_CHAT_ID:
        return await safe_call(
            bot.send_message, message.chat.id, "ℹ️ No target is currently configured."
        )

    old_target = TARGET_CHAT_ID
    TARGET_CHAT_ID = ""
    AUTO_UPLOAD = False
    _save_target_config()
    await safe_call(
        bot.send_message,
        message.chat.id,
        f"✅ Target `{old_target}` removed. Auto upload is now **OFF**.",
    )


@bot.on_message(filters.command(["mytargets"]) & filters.private)
async def my_targets_command(client, message):
    status = "ON" if AUTO_UPLOAD else "OFF"
    await safe_call(
        bot.send_message,
        message.chat.id,
        f"**Target:** `{TARGET_CHAT_ID or 'Not set'}`\n**Auto upload:** `{status}`\n"
        f"**Automatic screenshots:** `{'ON' if GENERATE_VIDEO_SCREENSHOTS else 'OFF'}`",
    )


@bot.on_message(filters.command(["autoupload"]) & filters.private)
async def auto_upload_command(client, message):
    global AUTO_UPLOAD
    if len(message.command) < 2 or message.command[1].lower() not in ("on", "off"):
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "Usage: `/autoupload on` or `/autoupload off`",
        )
    if message.command[1].lower() == "on" and not TARGET_CHAT_ID:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "❌ Set a target first using `/settarget`.",
        )

    AUTO_UPLOAD = message.command[1].lower() == "on"
    _save_target_config()
    await safe_call(
        bot.send_message,
        message.chat.id,
        f"✅ Auto upload **{'ON' if AUTO_UPLOAD else 'OFF'}**.",
    )


@bot.on_message(filters.command(["screenshot", "screenshots"]) & filters.private)
async def screenshot_setting_command(client, message):
    global GENERATE_VIDEO_SCREENSHOTS
    if not _is_owner(getattr(message.from_user, "id", None)):
        return await safe_call(bot.send_message, message.chat.id, "⛔ Owner only.")

    if len(message.command) < 2 or message.command[1].lower() not in ("on", "off", "status"):
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "Usage: `/screenshot on`, `/screenshot off`, or `/screenshot status`",
        )

    action = message.command[1].lower()
    if action == "status":
        state = "ON" if GENERATE_VIDEO_SCREENSHOTS else "OFF"
        return await safe_call(
            bot.send_message,
            message.chat.id,
            f"🎞️ Automatic video screenshot generation: **{state}**",
        )

    GENERATE_VIDEO_SCREENSHOTS = action == "on"
    _save_target_config()
    await safe_call(
        bot.send_message,
        message.chat.id,
        f"✅ Automatic video screenshot generation: **{'ON' if GENERATE_VIDEO_SCREENSHOTS else 'OFF'}**.\n"
        "This setting is saved and remains after a bot restart.",
    )


# ---------------------------------------------------------------------------
# Owner controls
# ---------------------------------------------------------------------------
@bot.on_message(filters.command(["admin", "maintenance", "restart"]) & filters.private)
async def admin_command(client, message):
    if not _is_owner(getattr(message.from_user, "id", None)):
        return await safe_call(bot.send_message, message.chat.id, "⛔ Owner only.")
    if message.command[0].lower() == "maintenance":
        global MAINTENANCE_MODE
        if len(message.command) > 1 and message.command[1].lower() in ("on", "off"):
            MAINTENANCE_MODE = message.command[1].lower() == "on"
            _save_target_config()
            return await safe_call(bot.send_message, message.chat.id,
                f"🛠️ Maintenance mode: **{'ON' if MAINTENANCE_MODE else 'OFF'}**")
    if message.command[0].lower() == "restart":
        return await safe_call(bot.send_message, message.chat.id,
            "⚠️ Restart the configured Heroku dyno?",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ Confirm Restart", callback_data="admin:restart"),
                InlineKeyboardButton("Cancel", callback_data="admin:close"),
            ]]))
    await safe_call(bot.send_message, message.chat.id,
        f"**⚙️ BOT CONTROL PANEL**\n\nMaintenance: **{'ON' if MAINTENANCE_MODE else 'OFF'}**\n"
        f"Heroku dyno: `{HEROKU_DYNO_NAME or 'worker.1'}`",
        reply_markup=_admin_keyboard())


@bot.on_callback_query(filters.regex(r"^admin:"))
async def admin_callback(client, query):
    if not _is_owner(getattr(query.from_user, "id", None)):
        return await query.answer("Owner only.", show_alert=True)
    global MAINTENANCE_MODE
    action = query.data.split(":", 1)[1]
    if action == "close":
        await query.answer("Closed.")
        try:
            await safe_call(bot.delete_messages, query.message.chat.id, query.message.id)
        except Exception:
            await safe_call(bot.edit_message_reply_markup, query.message.chat.id,
                            query.message.id, reply_markup=None)
        return
    if action == "maintenance":
        MAINTENANCE_MODE = not MAINTENANCE_MODE
        _save_target_config()
        await query.answer(f"Maintenance {'enabled' if MAINTENANCE_MODE else 'disabled'}.")
        return await safe_call(bot.edit_message_text, query.message.chat.id, query.message.id,
            f"**⚙️ BOT CONTROL PANEL**\n\nMaintenance: **{'ON' if MAINTENANCE_MODE else 'OFF'}**\n"
            f"Heroku dyno: `{HEROKU_DYNO_NAME or 'worker.1'}`",
            reply_markup=_admin_keyboard())
    if action == "restart":
        await query.answer("Sending restart request…")
        try:
            status = await asyncio.to_thread(_restart_heroku_dyno)
            await safe_call(bot.edit_message_text, query.message.chat.id, query.message.id,
                f"✅ Heroku accepted the restart request (HTTP {status}). The bot should reconnect shortly.")
        except Exception as error:
            await safe_call(bot.edit_message_text, query.message.chat.id, query.message.id,
                f"❌ **Restart failed:**\n`{str(error)[:700]}`")


USAGE = """**🈂️ 𝐅𝐨𝐫 𝐏𝐮𝐛𝐥𝐢𝐜 𝐂𝐡𝐚𝐭𝐬 🈂️**
Send a public post link to save its content.

**🈂️ 𝐅𝐨𝐫 𝐏𝐫𝐢𝐯𝐚𝐭𝐞 𝐂𝐡𝐚𝐭𝐬 🈂️**
First send the invite link (if needed), then send the private post link.
The bot's user session must have access to the private group/channel.

**🈂️ 𝐌𝐮𝐥𝐭𝐢 𝐏𝐨𝐬𝐭𝐬 🈂️**
Send a range link, for example:
https://t.me/channelusername/101-110
Choose one or more media types, then press **Done** to start.

**🎬 Video Finder**
Use `/videofind <range-link>` to count video posts and return their message links.
Press **❌ Cancel** to cancel media selection. Deleted or unavailable posts are skipped.

"""


# ---------------------------------------------------------------------------
# Help, recent-post lookup, and media-filter callbacks
# ---------------------------------------------------------------------------
@bot.on_message(filters.command(["h", "help"]))
async def help_command(client, message):
    help_text = USAGE + """**🛠️ Available Commands**

/start - Show the welcome message.
-ss - Add this after a post link to request 9 video screenshots in a 3x3 grid. Screenshots are sent to TARGET_CHAT_ID and to your private bot chat.
-ss 9 - Generate 9 screenshots in a 3x3 grid. Use -ss <number> for 1-24 screenshots.
/screenshot on|off|status - Owner-only control for video screenshot generation.
/h or /help - Show usage instructions and all commands.
/recent @groupusername - Get the latest post link from a public group/channel.
/videofind <message-range-link> - Count videos and return links to video posts.
/settarget <chat_id or @username> - Set the destination chat for auto-upload.
/removetarget - Remove the configured destination and turn auto-upload off.
/mytargets - Show the configured destination and auto-upload status.
/autoupload on|off - Enable or disable automatic uploads to the destination.
/admin - Open the owner control panel.
/maintenance on|off - Enable or disable maintenance mode (owner only).
/restart - Confirm and restart the configured Heroku dyno (owner only).

**Examples**
`/settarget @mychannel`
`/autoupload on`
`/recent @publicgroup`
`https://t.me/channel/123 -ss`
"""
    await safe_call(
        bot.send_message,
        message.chat.id,
        help_text,
        reply_to_message_id=message.id,
    )


@bot.on_message(filters.command(["recent"]))
async def recent_command(client, message):
    if await _maintenance_notice(message):
        return
    if len(message.command) < 2:
        return await safe_call(
            bot.send_message, message.chat.id,
            "Usage: `/recent @groupusername` or `/recent https://t.me/groupusername`",
            reply_to_message_id=message.id,
        )

    chat_ref = _chat_reference_from_input(message.command[1])
    if chat_ref is None:
        return await safe_call(bot.send_message, message.chat.id, "❌ Invalid group/channel link.")

    source_client = bot
    try:
        chat = await safe_call(bot.get_chat, chat_ref)
    except Exception:
        if acc is None:
            return await safe_call(
                bot.send_message, message.chat.id,
                "❌ I cannot access this group. For private groups, configure STRING "
                "and make sure the user session has joined the group.",
                reply_to_message_id=message.id,
            )
        source_client = acc
        try:
            chat = await safe_call(acc.get_chat, chat_ref)
        except Exception as error:
            return await safe_call(
                bot.send_message, message.chat.id,
                f"❌ Could not access the group: `{str(error)[:300]}`",
                reply_to_message_id=message.id,
            )

    try:
        latest = None
        async for item in source_client.get_chat_history(chat.id, limit=50):
            if (
                item
                and not getattr(item, "empty", False)
                and (item.text or item.caption or _get_message_type(item))
            ):
                latest = item
                break
        if latest is None:
            return await safe_call(bot.send_message, message.chat.id, "No recent post was found.")

        if getattr(chat, "username", None):
            post_link = f"https://t.me/{chat.username}/{latest.id}"
        else:
            raw_id = str(chat.id)
            internal_id = raw_id[4:] if raw_id.startswith("-100") else raw_id
            post_link = f"https://t.me/c/{internal_id}/{latest.id}"

        await safe_call(
            bot.send_message, message.chat.id,
            f"**Latest post in {chat.title or chat.first_name or 'group'}:**\n{post_link}",
            reply_to_message_id=message.id, disable_web_page_preview=True,
        )
    except Exception as error:
        await safe_call(
            bot.send_message, message.chat.id,
            f"❌ Could not find the latest post: `{str(error)[:300]}`",
            reply_to_message_id=message.id,
        )


# ---------------------------------------------------------------------------
# Video Finder
# ---------------------------------------------------------------------------
def _is_video_message(message):
    """Recognize native videos, video notes, and video documents."""
    if getattr(message, "video", None) or getattr(message, "video_note", None):
        return True
    document = getattr(message, "document", None)
    if document:
        mime_type = (getattr(document, "mime_type", None) or "").lower()
        if mime_type.startswith("video/"):
            return True
        # Some Telegram clients omit MIME type but expose a video attribute.
        for attribute in (getattr(document, "attributes", None) or []):
            if "video" in type(attribute).__name__.lower():
                return True
    return False


def _message_link(chat, message_id):
    username = getattr(chat, "username", None)
    if username:
        return f"https://t.me/{username}/{message_id}"
    raw_id = str(getattr(chat, "id", ""))
    internal_id = raw_id[4:] if raw_id.startswith("-100") else raw_id
    if not internal_id.isdigit():
        return None
    return f"https://t.me/c/{internal_id}/{message_id}"


@bot.on_message(filters.command(["videofind"]) & filters.private)
async def video_find_command(client, message):
    if await _maintenance_notice(message):
        return
    """Scan a Telegram message range and return links to video posts."""
    if len(message.command) < 2:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "**Usage:** `/videofind https://t.me/c/4452168104/4123-4130`\n\n"
            "You can also use a public channel range, such as "
            "`/videofind https://t.me/channelname/100-120`.\n"
            "For private chats, the configured user session must already have access.",
            reply_to_message_id=message.id,
        )

    link_text = " ".join(message.command[1:]).strip()
    parsed = _parse_post_link(link_text)
    if not parsed:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            "❌ Invalid Telegram message-range link. Example:\n"
            "`/videofind https://t.me/c/4452168104/4123-4130`",
            reply_to_message_id=message.id,
        )

    chat_ref, first_id, last_id, link_kind = parsed
    if last_id < first_id:
        first_id, last_id = last_id, first_id
    total_ids = last_id - first_id + 1
    # Protect the bot from accidentally being asked to scan enormous ranges.
    max_scan = max(1, min(2000, int(environ.get("VIDEOFIND_MAX_MESSAGES", "500"))))
    if total_ids > max_scan:
        return await safe_call(
            bot.send_message,
            message.chat.id,
            f"⚠️ This range contains **{total_ids}** message IDs. "
            f"The current scan limit is **{max_scan}**. Split it into smaller ranges "
            "or increase `VIDEOFIND_MAX_MESSAGES` in your Heroku config.",
            reply_to_message_id=message.id,
        )

    status = await safe_call(
        bot.send_message,
        message.chat.id,
        f"🔎 **Scanning messages…**\nRange: `{first_id}–{last_id}`\n"
        f"Messages to check: `{total_ids}`",
        reply_to_message_id=message.id,
    )

    # Private /c/ links require the logged-in user session. Public links are
    # tried with the bot first and then the user session if needed.
    source_client = acc if link_kind in ("c", "b") else bot
    if source_client is None:
        await safe_call(
            bot.edit_message_text,
            message.chat.id,
            status.id,
            "❌ **User session unavailable.** The bot is online, but `STRING` is missing "
            "or its session failed to start. The owner must add a fresh WZGram session "
            "with access to this private chat/channel.",
        )
        return

    try:
        try:
            chat = await safe_call(source_client.get_chat, chat_ref)
        except Exception:
            if source_client is bot and acc is not None:
                source_client = acc
                chat = await safe_call(source_client.get_chat, chat_ref)
            else:
                raise

        found_links = []
        checked = 0
        inaccessible = 0
        # Batch IDs to reduce Telegram API round trips while keeping requests
        # comfortably below the API's multi-message retrieval limit.
        for batch_start in range(first_id, last_id + 1, 100):
            ids = list(range(batch_start, min(batch_start + 100, last_id + 1)))
            try:
                batch = await safe_call(source_client.get_messages, chat.id, ids)
                if not isinstance(batch, (list, tuple)):
                    batch = [batch]
                checked += len(ids)
                for source_message in batch:
                    if not source_message or getattr(source_message, "empty", False):
                        continue
                    if _is_video_message(source_message):
                        post_url = _message_link(chat, source_message.id)
                        if post_url:
                            found_links.append((source_message.id, post_url))
            except Exception as batch_error:
                # Fall back to individual IDs so one bad item does not hide
                # otherwise accessible videos in the same range.
                print(f"Video Finder batch failed: {batch_error!r}")
                for message_id in ids:
                    try:
                        item = await safe_call(source_client.get_messages, chat.id, message_id)
                        checked += 1
                        if item and not getattr(item, "empty", False) and _is_video_message(item):
                            post_url = _message_link(chat, item.id)
                            if post_url:
                                found_links.append((item.id, post_url))
                    except Exception as item_error:
                        inaccessible += 1
                        print(f"Video Finder could not inspect {message_id}: {item_error!r}")

        found_links.sort(key=lambda item: item[0])
        header = (
            "🎬 **VIDEO SCAN COMPLETE**\n"
            f"**Videos found:** `{len(found_links)}`\n"
            f"**Messages checked:** `{checked}` / `{total_ids}`"
        )
        if inaccessible:
            header += f"\n**Could not inspect:** `{inaccessible}`"
        if not found_links:
            result_text = header + "\n\nNo videos were found in this range."
            await safe_call(bot.edit_message_text, message.chat.id, status.id, result_text)
            return

        # Keep each Telegram message below the 4096-character text limit.
        chunks = []
        current = header + "\n\n**Video links:**"
        for index, (message_id, post_url) in enumerate(found_links, 1):
            line = f"\n{index}. [Video message {message_id}]({post_url})"
            if len(current) + len(line) > 3800:
                chunks.append(current)
                current = "**Video links (continued):**"
            current += line
        chunks.append(current)

        await safe_call(bot.edit_message_text, message.chat.id, status.id, chunks[0], disable_web_page_preview=True)
        for chunk in chunks[1:]:
            await safe_call(
                bot.send_message,
                message.chat.id,
                chunk,
                reply_to_message_id=message.id,
                disable_web_page_preview=True,
            )
    except Exception as error:
        print(f"Video Finder failed: {error!r}")
        await safe_call(
            bot.edit_message_text,
            message.chat.id,
            status.id,
            "❌ **Video scan failed.**\n"
            f"`{str(error)[:700]}`\n\n"
            "Check that the bot or connected user account can access the source chat.",
        )


@bot.on_callback_query(filters.regex(r"^mf:"))
async def media_filter_callback(client, query):
    try:
        _, key_text, choice = query.data.split(":", 2)
        state_key = (query.message.chat.id, key_text)
        state = _PENDING_FILTERS.get(state_key)
        prompt_id = query.message.id
        if not state:
            return await query.answer("This selection has expired.", show_alert=True)
        if query.from_user.id != state["owner_id"]:
            return await query.answer("This filter belongs to another user.", show_alert=True)

        if choice == "cancel":
            _PENDING_FILTERS.pop(state_key, None)
            # Delete the selection prompt when the user cancels.
            try:
                await safe_call(
                    bot.delete_messages,
                    query.message.chat.id,
                    prompt_id,
                )
            except Exception:
                await safe_call(
                    bot.edit_message_reply_markup,
                    query.message.chat.id,
                    prompt_id,
                    reply_markup=None,
                )
            await query.answer("Cancelled.")
            await safe_call(
                bot.send_message,
                query.message.chat.id,
                "❌ Media selection cancelled.",
                reply_to_message_id=state["original_message"].id,
            )
            return

        if choice == "done":
            if not state["selected"]:
                return await query.answer("Select at least one media type.", show_alert=True)
            _PENDING_FILTERS.pop(state_key, None)
            # Remove the whole selection prompt after the user confirms.
            try:
                await safe_call(
                    bot.delete_messages,
                    query.message.chat.id,
                    prompt_id,
                )
            except Exception:
                # If deletion is unavailable, at least remove the buttons.
                await safe_call(
                    bot.edit_message_reply_markup,
                    query.message.chat.id,
                    prompt_id,
                    reply_markup=None,
                )
            await query.answer("Filter applied.")
            await _run_limited_job(
                bot, state["original_message"], set(state["selected"]),
                state.get("send_private_screenshots", False),
                state.get("screenshot_count"),
            )
            return

        media_type = choice.capitalize()
        if media_type in _MEDIA_FILTERS:
            if media_type in state["selected"]:
                state["selected"].remove(media_type)
            else:
                state["selected"].add(media_type)
            # Hide the instruction text as soon as the user makes a
            # selection, while keeping the media buttons available.
            await safe_call(
                bot.edit_message_text,
                query.message.chat.id,
                prompt_id,
                "\u2063",
                reply_markup=_filter_keyboard(key_text, state["selected"]),
            )
        await query.answer()
    except Exception as error:
        print(f"Media filter callback failed: {error!r}")
        try:
            await query.answer("Could not update the filter.", show_alert=True)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Download / upload
# ---------------------------------------------------------------------------
async def handle_private(message, chat_ref, message_id, selected_types=None, send_private_screenshots=False, screenshot_count=None):
    try:
        source_message = await safe_call(acc.get_messages, chat_ref, message_id)
    except Exception as error:
        logger.exception("Could not retrieve private post %s", message_id)
        if _is_auth_error(error):
            await _notify_owner(
                "🚨 **WZGram session authentication failed during a request**\n"
                f"Error: `{type(error).__name__}: {str(error)[:500]}`\n"
                "Please replace Heroku Config Var `STRING` with a fresh WZGram session."
            )
            try:
                await safe_call(
                    bot.send_message,
                    message.chat.id,
                    "🔐 **Your video link could not be processed.** The WZGram user session "
                    "has expired or been revoked. The bot owner has been alerted and must "
                    "update `STRING` with a fresh session.",
                    reply_to_message_id=message.id,
                )
            except Exception:
                logger.exception("Could not report expired session to requester")
            return
        raise
    if not source_message or getattr(source_message, "empty", False):
        print(f"Skipping missing private post {message_id}")
        return

    message_type = _get_message_type(source_message)
    if selected_types is not None and message_type not in selected_types:
        return

    if message_type == "Text":
        sent = await safe_call(
            bot.send_message,
            message.chat.id,
            source_message.text,
            entities=source_message.entities,
            reply_to_message_id=message.id,
        )
        if AUTO_UPLOAD and TARGET_CHAT_ID:
            target = _target_value()
            if target != message.chat.id:
                await safe_call(bot.copy_message, target, sent.chat.id, sent.id)
        return

    if message_type not in {
        "Document", "Video", "Animation", "Sticker", "Voice", "Audio", "Photo"
    }:
        # Silently skip service messages and posts without downloadable media.
        return

    status_message = await safe_call(
        bot.send_message,
        message.chat.id,
        "⏳ **Preparing download…**",
        reply_to_message_id=message.id,
    )

    download_progress = TransferProgress(status_message, "📥 **DOWNLOADING**")
    upload_progress = TransferProgress(status_message, "📤 **UPLOADING**")
    downloaded_file = None
    thumbnail = None
    thumbnail_task = None
    sent = None
    target_video_message_id = None
    target_chat = _target_value() if TARGET_CHAT_ID else None

    # Fetch the tiny Telegram thumbnail while the main media is downloading.
    # This keeps thumbnail support without adding a serial wait after download.
    try:
        media_with_thumb = (
            source_message.document if message_type == "Document"
            else source_message.video if message_type == "Video"
            else None
        )
        if media_with_thumb and getattr(media_with_thumb, "thumbs", None):
            thumbnail_task = asyncio.create_task(
                safe_call(acc.download_media, media_with_thumb.thumbs[0].file_id)
            )

        downloaded_file = await safe_call(
            acc.download_media,
            source_message,
            progress=download_progress,
        )
        if not downloaded_file:
            return

        if thumbnail_task is not None:
            try:
                thumbnail = await thumbnail_task
            except Exception:
                thumbnail = None

        common = {"reply_to_message_id": message.id}
        caption = source_message.caption
        caption_entities = source_message.caption_entities

        if message_type == "Document":
            sent = await safe_call(
                bot.send_document,
                message.chat.id,
                downloaded_file,
                thumb=thumbnail,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Video":
            sent = await safe_call(
                bot.send_video,
                message.chat.id,
                downloaded_file,
                duration=source_message.video.duration,
                width=source_message.video.width,
                height=source_message.video.height,
                thumb=thumbnail,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Animation":
            sent = await safe_call(
                bot.send_animation,
                message.chat.id,
                downloaded_file,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Sticker":
            sent = await safe_call(
                bot.send_sticker, message.chat.id, downloaded_file, **common
            )

        elif message_type == "Voice":
            sent = await safe_call(
                bot.send_voice,
                message.chat.id,
                downloaded_file,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Audio":
            sent = await safe_call(
                bot.send_audio,
                message.chat.id,
                downloaded_file,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        elif message_type == "Photo":
            sent = await safe_call(
                bot.send_photo,
                message.chat.id,
                downloaded_file,
                caption=caption,
                caption_entities=caption_entities,
                progress=upload_progress,
                **common,
            )

        if sent and AUTO_UPLOAD and TARGET_CHAT_ID:
            target = _target_value()
            if target != message.chat.id:
                copied_video = await safe_call(
                    bot.copy_message, target, sent.chat.id, sent.id
                )
                target_video_message_id = getattr(copied_video, "id", None)
            else:
                target_video_message_id = sent.id

        # Generate a contact sheet for native videos and video documents.
        document_mime = (
            (getattr(getattr(source_message, "document", None), "mime_type", None) or "").lower()
        )
        is_video_file = message_type == "Video" or (
            message_type == "Document" and document_mime.startswith("video/")
        )
        if is_video_file:
            await _send_video_contact_sheet(
                downloaded_file,
                _target_value() if TARGET_CHAT_ID else None,
                getattr(message.from_user, "id", None) if send_private_screenshots else None,
                screenshot_count,
                target_video_message_id,
                (
                    getattr(getattr(source_message, "video", None), "file_name", None)
                    or getattr(getattr(source_message, "document", None), "file_name", None)
                ),
            )

    except asyncio.CancelledError:
        logger.warning("Transfer cancelled for source post %s", message_id)
        raise
    except Exception as error:
        logger.exception("Download/upload failed for source post %s", message_id)
        try:
            await safe_call(
                bot.edit_message_text,
                message.chat.id,
                status_message.id,
                "❌ **Transfer failed.**\nTemporary network problems are retried automatically. "
                "Please try again later if the problem continues.",
            )
        except Exception:
            logger.warning("Could not update failure status for post %s", message_id)
        # Keep batch processing alive; the failed post is reported and cleaned up.

    finally:
        if thumbnail_task is not None and not thumbnail_task.done():
            thumbnail_task.cancel()
        if thumbnail_task is not None:
            try:
                await thumbnail_task
            except (asyncio.CancelledError, Exception):
                pass
        for path in (thumbnail, downloaded_file):
            if path and isinstance(path, str) and os.path.isfile(path):
                try:
                    os.remove(path)
                except OSError:
                    pass
        try:
            await safe_call(bot.delete_messages, message.chat.id, status_message.id)
        except Exception:
            pass


async def _process_message(client, message, selected_types=None, send_private_screenshots=None, screenshot_count=None):
    text = message.text or ""
    ss_match = re.search(r"(?:^|\s)-ss(?:\s+(\d+))?(?=\s|$)", text, re.IGNORECASE)
    if send_private_screenshots is None:
        send_private_screenshots = ss_match is not None
    if screenshot_count is None and ss_match:
        # Plain -ss defaults to a 3x3 contact sheet (9 frames).
        screenshot_count = (
            max(1, min(24, int(ss_match.group(1))))
            if ss_match.group(1)
            else 9
        )
    # Remove -ss and its optional numeric frame count before parsing the post URL.
    link_text = re.sub(r"(?:^|\s)-ss(?:\s+\d+)?(?=\s|$)", " ", text, flags=re.IGNORECASE).strip()

    if _is_private_link(text):
        if acc is None:
            await safe_call(
                bot.send_message,
                message.chat.id,
                "🔐 **User session unavailable.** The owner must configure a valid WZGram `STRING` session.",
                reply_to_message_id=message.id,
            )
            return
        try:
            await safe_call(acc.join_chat, text.strip())
            await safe_call(
                bot.send_message,
                message.chat.id,
                "**Chat Joined**",
                reply_to_message_id=message.id,
            )
        except UserAlreadyParticipant:
            await safe_call(
                bot.send_message,
                message.chat.id,
                "**Chat already Joined**",
                reply_to_message_id=message.id,
            )
        except InviteHashExpired:
            await safe_call(
                bot.send_message,
                message.chat.id,
                "**Invalid Link**",
                reply_to_message_id=message.id,
            )
        except Exception as error:
            if _is_auth_error(error):
                await _notify_owner(
                    "🚨 **WZGram session authentication error**\n"
                    f"Error: `{type(error).__name__}: {str(error)[:500]}`\n"
                    "Update Heroku Config Var `STRING` with a fresh session."
                )
                error_text = (
                    "🔐 **User session expired or unauthorized.** The bot owner has been "
                    "alerted and must update `STRING` with a fresh WZGram session."
                )
            else:
                error_text = "❌ **Could not access this link.** Check the link and account permissions."
            await safe_call(
                bot.send_message,
                message.chat.id,
                error_text,
                reply_to_message_id=message.id,
            )
        return

    parsed = _parse_post_link(link_text)
    if not parsed:
        return

    chat_ref, first_id, last_id, link_kind = parsed

    if link_kind in ("c", "b") and acc is None:
        await safe_call(
            bot.send_message,
            message.chat.id,
            "🔐 **User session unavailable.** The owner must configure a valid WZGram `STRING` session.",
            reply_to_message_id=message.id,
        )
        return

    # Multi-post links first ask which media types should be included.
    if last_id > first_id and selected_types is None:
        # Use a unique callback key because Telegram assigns the prompt message
        # ID only after send_message completes. This avoids sending buttons with
        # a temporary/invalid ID and then relying on a second edit request.
        filter_key = secrets.token_hex(4)
        state_key = (message.chat.id, filter_key)
        _PENDING_FILTERS[state_key] = {
            "owner_id": message.from_user.id,
            "original_message": message,
            "selected": set(),
            "send_private_screenshots": send_private_screenshots,
            "screenshot_count": screenshot_count,
        }
        try:
            await safe_call(
                bot.send_message,
                message.chat.id,
                "Select the media types to process. You can choose multiple options, "
                "then press **Done**.",
                reply_to_message_id=message.id,
                reply_markup=_filter_keyboard(filter_key, set()),
            )
        except Exception:
            _PENDING_FILTERS.pop(state_key, None)
            raise
        return

    async def process_one_post(message_id):
        try:
            if link_kind in ("c", "b"):
                await handle_private(message, chat_ref, message_id, selected_types, send_private_screenshots, screenshot_count)
                return

            try:
                source_message = await safe_call(bot.get_messages, chat_ref, message_id)
            except UsernameNotOccupied:
                print(f"Username is not occupied: {chat_ref}")
                return
            except Exception:
                logger.exception("Could not fetch public post %s", message_id)
                return

            if not source_message or getattr(source_message, "empty", False):
                print(f"Skipping missing/deleted post {message_id}")
                return

            message_type = _get_message_type(source_message)
            if selected_types is not None and message_type not in selected_types:
                return

            try:
                await _send_copy_to_destinations(
                    source_message.chat.id, source_message.id,
                    message.chat.id, message.id,
                )
            except Exception as copy_error:
                if acc is None:
                    print(
                        f"Public copy failed and no user session is configured: "
                        f"{copy_error!r}"
                    )
                    return
                await handle_private(message, chat_ref, message_id, selected_types, send_private_screenshots, screenshot_count)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Skipping post %s after an unrecoverable error", message_id)

    # Process posts sequentially; no parallel-post queue or semaphore.
    for message_id in range(first_id, last_id + 1):
        await process_one_post(message_id)


@bot.on_message(filters.text)
async def save(client, message):
    if not message.text or message.text.startswith("/"):
        return
    if await _maintenance_notice(message):
        return
    try:
        await _run_limited_job(client, message)
    except asyncio.CancelledError:
        logger.warning("Task cancelled for chat %s", message.chat.id)
        raise
    except Exception as error:
        logger.exception("Task failed for chat %s / message %s",
                         message.chat.id, message.id)
        if _is_auth_error(error):
            user_text = (
                "🔐 **Telegram session authorization failed.**\n"
                "The configured user session may be expired, revoked, or logged out. "
                "The bot owner must export a fresh WZGram session and update `STRING`."
            )
            await _notify_owner(
                "🚨 **WZGram session authentication error**\n"
                f"Error: `{type(error).__name__}: {str(error)[:500]}`\n"
                "Please replace the `STRING` config var with a fresh session."
            )
        else:
            user_text = (
                "❌ **Task failed.**\nA temporary problem may have interrupted this request. "
                "Please try again. If it keeps happening, contact the bot owner."
            )
        try:
            await safe_call(
                bot.send_message,
                message.chat.id,
                user_text,
                reply_to_message_id=message.id,
            )
        except Exception:
            logger.exception("Could not report task failure to chat %s", message.chat.id)





async def main():
    global acc

    # The bot token is essential. If it is invalid, Telegram will reject the
    # connection and the bot cannot receive links or send Telegram alerts.
    try:
        await bot.start()
    except Exception as error:
        if _is_auth_error(error):
            logger.critical(
                "BOT TOKEN AUTHENTICATION FAILED. Check Heroku Config Var TOKEN. "
                "Telegram messages cannot be sent until a valid token is configured."
            )
        else:
            logger.exception("Bot startup failed")
        raise

    logger.info(
        "WZGram bot started successfully | active_jobs=%s | per_user_pending=%s | total_pending=%s",
        MAX_ACTIVE_JOBS, MAX_PENDING_JOBS_PER_USER, MAX_TOTAL_PENDING_JOBS,
    )

    # A bad/expired user session must not take the bot offline. Keep the bot
    # available for public links and tell the owner to replace STRING.
    if acc is not None:
        try:
            await acc.start()
            logger.info("WZGram user session started successfully")
        except Exception as error:
            if _is_auth_error(error):
                logger.error(
                    "USER SESSION AUTHENTICATION FAILED. STRING is expired, revoked, "
                    "corrupted, or unauthorized. Continuing in bot-only mode."
                )
                try:
                    await acc.stop()
                except Exception:
                    logger.debug("Failed to stop partially-started user client", exc_info=True)
                acc = None
                await _notify_owner(
                    "🚨 **WZGram user session is invalid**\n"
                    f"Error: `{type(error).__name__}: {str(error)[:500]}`\n"
                    "The bot is still online in bot-only mode. Replace the Heroku `STRING` "
                    "config var with a freshly exported WZGram session."
                )
            else:
                logger.exception("User session startup failed; continuing without it")
                try:
                    await acc.stop()
                except Exception:
                    logger.debug("Failed to stop partially-started user client", exc_info=True)
                acc = None
                await _notify_owner(
                    "⚠️ **WZGram user session could not start**\n"
                    f"Error: `{type(error).__name__}: {str(error)[:500]}`\n"
                    "The bot remains online, but private links may not work. Check Heroku `STRING`."
                )

    try:
        # Keep the process alive; Heroku terminates the worker on dyno shutdown.
        await asyncio.Event().wait()
    finally:
        if acc is not None:
            await acc.stop()
        await bot.stop()


if __name__ == "__main__":
    asyncio.run(main())

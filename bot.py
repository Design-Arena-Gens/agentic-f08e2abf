import asyncio
import contextlib
import json
import logging
import os
import random
import sqlite3
import tempfile
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
from telegram import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.constants import ChatAction
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)
from yt_dlp import YoutubeDL


TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "YOUR_BOT_TOKEN")
LASTFM_API_KEY = os.getenv("LASTFM_API_KEY", "YOUR_LASTFM_API_KEY")
DB_PATH = Path(__file__).resolve().parent / "users.db"

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s", level=logging.INFO
)
logger = logging.getLogger("melodyforge")


class UserDatabase:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._ensure_tables()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        return conn

    def _ensure_tables(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    current_mode TEXT NOT NULL DEFAULT 'basic',
                    interactions INTEGER NOT NULL DEFAULT 0,
                    preferences TEXT DEFAULT '{}'
                );

                CREATE TABLE IF NOT EXISTS downloads (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    query TEXT NOT NULL,
                    track_title TEXT NOT NULL,
                    artist TEXT,
                    created_at TEXT NOT NULL DEFAULT (datetime('now')),
                    FOREIGN KEY(user_id) REFERENCES users(user_id)
                );
                """
            )
            conn.commit()
        finally:
            conn.close()

    async def ensure_user(self, user_id: int) -> None:
        await asyncio.to_thread(self._ensure_user_sync, user_id)

    def _ensure_user_sync(self, user_id: int) -> None:
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO users (user_id)
                VALUES (?)
                ON CONFLICT(user_id) DO NOTHING
                """,
                (user_id,),
            )
            conn.commit()
        finally:
            conn.close()

    async def set_mode(self, user_id: int, mode: str) -> None:
        await asyncio.to_thread(self._set_mode_sync, user_id, mode)

    def _set_mode_sync(self, user_id: int, mode: str) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "UPDATE users SET current_mode = ? WHERE user_id = ?", (mode, user_id)
            )
            conn.commit()
        finally:
            conn.close()

    async def get_mode(self, user_id: int) -> str:
        return await asyncio.to_thread(self._get_mode_sync, user_id)

    def _get_mode_sync(self, user_id: int) -> str:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT current_mode FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
            return row["current_mode"] if row else "basic"
        finally:
            conn.close()

    async def increment_interactions(self, user_id: int) -> int:
        return await asyncio.to_thread(self._increment_interactions_sync, user_id)

    def _increment_interactions_sync(self, user_id: int) -> int:
        conn = self._connect()
        try:
            conn.execute(
                """
                UPDATE users
                SET interactions = interactions + 1
                WHERE user_id = ?
                """,
                (user_id,),
            )
            conn.commit()
            row = conn.execute(
                "SELECT interactions FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
            return row["interactions"] if row else 0
        finally:
            conn.close()

    async def record_download(
        self, user_id: int, query: str, track_title: str, artist: Optional[str]
    ) -> None:
        await asyncio.to_thread(
            self._record_download_sync, user_id, query, track_title, artist
        )

    def _record_download_sync(
        self, user_id: int, query: str, track_title: str, artist: Optional[str]
    ) -> None:
        conn = self._connect()
        try:
            conn.execute(
                """
                INSERT INTO downloads (user_id, query, track_title, artist, created_at)
                VALUES (?, ?, ?, ?, datetime('now'))
                """,
                (user_id, query, track_title, artist),
            )
            conn.commit()
        finally:
            conn.close()

    async def append_preferences(
        self, user_id: int, artist: Optional[str], tags: Optional[List[str]]
    ) -> None:
        await asyncio.to_thread(self._append_preferences_sync, user_id, artist, tags)

    def _append_preferences_sync(
        self, user_id: int, artist: Optional[str], tags: Optional[List[str]]
    ) -> None:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT preferences FROM users WHERE user_id = ?", (user_id,)
            ).fetchone()
            data: Dict[str, Any] = {}
            if row and row["preferences"]:
                try:
                    data = json.loads(row["preferences"])
                except json.JSONDecodeError:
                    data = {}
            artists = set(data.get("artists", []))
            if artist:
                artists.add(artist)
            tag_set = set(data.get("tags", []))
            if tags:
                tag_set.update(tags)
            data["artists"] = sorted(artists)
            data["tags"] = sorted(tag_set)
            conn.execute(
                "UPDATE users SET preferences = ? WHERE user_id = ?",
                (json.dumps(data), user_id),
            )
            conn.commit()
        finally:
            conn.close()


db = UserDatabase(DB_PATH)


@dataclass
class TrackInfo:
    title: str
    artist: str
    url: Optional[str]
    image: Optional[str]
    raw: Dict[str, Any]

    @property
    def query(self) -> str:
        return f"{self.artist} - {self.title}"


class DownloadRegistry:
    def __init__(self) -> None:
        self._storage: Dict[str, Dict[str, Any]] = {}
        self._lock = asyncio.Lock()

    async def register(self, payload: Dict[str, Any]) -> str:
        token = uuid.uuid4().hex
        async with self._lock:
            self._storage[token] = {
                "payload": payload,
                "created": datetime.now(timezone.utc),
            }
        return token

    async def get(self, token: str) -> Optional[Dict[str, Any]]:
        async with self._lock:
            entry = self._storage.get(token)
            return entry["payload"] if entry else None

    async def pop(self, token: str) -> Optional[Dict[str, Any]]:
        async with self._lock:
            entry = self._storage.pop(token, None)
            return entry["payload"] if entry else None

    async def cleanup(self, ttl_minutes: int = 15) -> None:
        cutoff = datetime.now(timezone.utc).timestamp() - ttl_minutes * 60
        async with self._lock:
            expired = [
                token
                for token, entry in self._storage.items()
                if entry["created"].timestamp() < cutoff
            ]
            for token in expired:
                self._storage.pop(token, None)


download_registry = DownloadRegistry()


async def fetch_json(session: aiohttp.ClientSession, url: str) -> Dict[str, Any]:
    async with session.get(url) as response:
        response.raise_for_status()
        return await response.json()


async def search_tracks(query: str, limit: int = 5) -> List[TrackInfo]:
    params = {
        "method": "track.search",
        "track": query,
        "api_key": LASTFM_API_KEY,
        "format": "json",
        "limit": str(limit),
    }
    url = "https://ws.audioscrobbler.com/2.0/?" + "&".join(
        f"{key}={aiohttp.helpers.url_quote(value)}" for key, value in params.items()
    )
    async with aiohttp.ClientSession() as session:
        payload = await fetch_json(session, url)
    results = payload.get("results", {}).get("trackmatches", {}).get("track", [])
    if isinstance(results, dict):
        results = [results]
    tracks: List[TrackInfo] = []
    for item in results:
        image = None
        images = item.get("image") or []
        if images:
            image = images[-1].get("#text") or images[0].get("#text")
        tracks.append(
            TrackInfo(
                title=item.get("name", "Unknown"),
                artist=item.get("artist", "Unknown"),
                url=item.get("url"),
                image=image,
                raw=item,
            )
        )
    return tracks


async def get_track_details(artist: str, title: str) -> Dict[str, Any]:
    params = {
        "method": "track.getInfo",
        "api_key": LASTFM_API_KEY,
        "artist": artist,
        "track": title,
        "format": "json",
    }
    url = "https://ws.audioscrobbler.com/2.0/?" + "&".join(
        f"{key}={aiohttp.helpers.url_quote(value)}" for key, value in params.items()
    )
    async with aiohttp.ClientSession() as session:
        try:
            return await fetch_json(session, url)
        except aiohttp.ClientResponseError as exc:
            logger.warning("track.getInfo failed: %s", exc)
            return {}


async def get_similar_tracks(artist: str, title: str, limit: int = 5) -> List[TrackInfo]:
    params = {
        "method": "track.getsimilar",
        "artist": artist,
        "track": title,
        "api_key": LASTFM_API_KEY,
        "format": "json",
        "limit": str(limit),
    }
    url = "https://ws.audioscrobbler.com/2.0/?" + "&".join(
        f"{key}={aiohttp.helpers.url_quote(value)}" for key, value in params.items()
    )
    async with aiohttp.ClientSession() as session:
        try:
            payload = await fetch_json(session, url)
        except aiohttp.ClientResponseError as exc:
            logger.warning("track.getsimilar failed: %s", exc)
            return []
    items = payload.get("similartracks", {}).get("track", [])
    if isinstance(items, dict):
        items = [items]
    recommendations: List[TrackInfo] = []
    for item in items[:limit]:
        image = None
        images = item.get("image") or []
        if images:
            image = images[-1].get("#text") or images[0].get("#text")
        recommendations.append(
            TrackInfo(
                title=item.get("name", "Unknown"),
                artist=item.get("artist", {}).get("name", "Unknown")
                if isinstance(item.get("artist"), dict)
                else item.get("artist", "Unknown"),
                url=item.get("url"),
                image=image,
                raw=item,
            )
        )
    return recommendations


async def get_artist_mix(artist: str, limit: int = 5) -> List[TrackInfo]:
    params = {
        "method": "artist.gettoptracks",
        "artist": artist,
        "api_key": LASTFM_API_KEY,
        "format": "json",
        "limit": str(limit),
    }
    url = "https://ws.audioscrobbler.com/2.0/?" + "&".join(
        f"{key}={aiohttp.helpers.url_quote(value)}" for key, value in params.items()
    )
    async with aiohttp.ClientSession() as session:
        try:
            payload = await fetch_json(session, url)
        except aiohttp.ClientResponseError as exc:
            logger.warning("artist.gettoptracks failed: %s", exc)
            return []
    items = payload.get("toptracks", {}).get("track", [])
    if isinstance(items, dict):
        items = [items]
    selection: List[TrackInfo] = []
    for item in items[:limit]:
        image = None
        images = item.get("image") or []
        if images:
            image = images[-1].get("#text") or images[0].get("#text")
        selection.append(
            TrackInfo(
                title=item.get("name", "Unknown"),
                artist=artist,
                url=item.get("url"),
                image=image,
                raw=item,
            )
        )
    return selection


ADS = [
    "Реклама: Попробуй наш партнёрский бот @CoolMusicBot!",
    "Реклама: Музыкальные новинки от @FreshBeatsHub!",
    "Реклама: Открой новые треки с @TuneExplorer!",
]


async def maybe_send_ad(
    update: Update, context: ContextTypes.DEFAULT_TYPE, count: int
) -> None:
    if count > 0 and count % 10 == 0:
        chat_id = update.effective_chat.id if update.effective_chat else None
        if chat_id:
            message = random.choice(ADS)
            await context.bot.send_message(chat_id=chat_id, text=message)


def format_track_list(tracks: List[TrackInfo]) -> str:
    lines = []
    for idx, track in enumerate(tracks, start=1):
        lines.append(f"{idx}. {track.artist} — {track.title}")
    return "\n".join(lines)


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.effective_user:
        return
    user_id = update.effective_user.id
    await db.ensure_user(user_id)
    await db.set_mode(user_id, "basic")
    interactions = await db.increment_interactions(user_id)
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("Базовый режим", callback_data="mode:basic"),
                InlineKeyboardButton("Расширенный режим", callback_data="mode:advanced"),
            ]
        ]
    )
    greeting = (
        "Привет! Я MelodyForge 🎧\n\n"
        "Выбери режим работы:\n"
        "• Базовый — быстрый поиск и скачивание треков.\n"
        "• Расширенный — рекомендации, плейлисты и миксы."
    )
    if update.message:
        await update.message.reply_text(greeting, reply_markup=keyboard)
    else:
        await context.bot.send_message(
            chat_id=update.effective_chat.id, text=greeting, reply_markup=keyboard
        )
    await maybe_send_ad(update, context, interactions)


async def handle_mode_selection(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    query = update.callback_query
    if not query or not query.data or not update.effective_user:
        return
    await query.answer()
    mode = "advanced" if query.data.endswith("advanced") else "basic"
    user_id = update.effective_user.id
    await db.ensure_user(user_id)
    await db.set_mode(user_id, mode)
    interactions = await db.increment_interactions(user_id)
    description = {
        "basic": (
            "Базовый режим активирован ✅\n"
            "Отправь название трека или исполнителя — я найду и загружу для тебя музыку."
        ),
        "advanced": (
            "Расширенный режим активирован 🚀\n"
            "Отправь запрос, а я подберу лучшие рекомендации, плейлисты и миксы."
        ),
    }
    await query.edit_message_text(description[mode])
    await maybe_send_ad(update, context, interactions)


async def handle_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not update.message or not update.effective_user:
        return
    query = update.message.text.strip()
    if not query:
        return
    user_id = update.effective_user.id
    await db.ensure_user(user_id)
    mode = await db.get_mode(user_id)
    interactions = await db.increment_interactions(user_id)
    await update.message.chat.send_action(ChatAction.TYPING)
    if mode == "advanced":
        await process_advanced_query(update, context, query, user_id)
    else:
        await process_basic_query(update, context, query, user_id)
    await maybe_send_ad(update, context, interactions)


async def process_basic_query(
    update: Update, context: ContextTypes.DEFAULT_TYPE, query: str, user_id: int
) -> None:
    tracks = await search_tracks(query, limit=5)
    if not tracks:
        await update.message.reply_text("Не нашёл ничего подходящего. Попробуй другой запрос.")
        return
    await send_track_options(update, context, tracks, query, mode="basic")


async def process_advanced_query(
    update: Update, context: ContextTypes.DEFAULT_TYPE, query: str, user_id: int
) -> None:
    tracks = await search_tracks(query, limit=1)
    if not tracks:
        await update.message.reply_text(
            "Точных совпадений не нашлось, но можно попробовать переформулировать запрос."
        )
        return
    seed = tracks[0]
    details = await get_track_details(seed.artist, seed.title)
    tags = [
        tag.get("name")
        for tag in details.get("track", {}).get("toptags", {}).get("tag", [])
        if isinstance(tag, dict) and tag.get("name")
    ]
    await db.append_preferences(user_id, seed.artist, tags)
    similar = await get_similar_tracks(seed.artist, seed.title, limit=5)
    if not similar:
        similar = await get_artist_mix(seed.artist, limit=5)
    message_lines = [
        f"🔍 Нашла: {seed.artist} — {seed.title}",
        "",
        "💡 Рекомендации и миксы:",
    ]
    message_lines.append(format_track_list(similar) if similar else "Нет рекомендаций.")
    text = "\n".join(message_lines)
    keyboard_rows: List[List[InlineKeyboardButton]] = []
    seed_token = await download_registry.register(
        {"type": "track", "track": seed.__dict__, "query": query}
    )
    keyboard_rows.append(
        [InlineKeyboardButton("⬇️ Скачать найденный трек", callback_data=f"dl:{seed_token}")]
    )
    if similar:
        for idx, item in enumerate(similar, start=1):
            token = await download_registry.register(
                {"type": "track", "track": item.__dict__, "query": query}
            )
            keyboard_rows.append(
                [
                    InlineKeyboardButton(
                        f"🎧 Рекомендация {idx}", callback_data=f"dl:{token}"
                    )
                ]
            )
        mix_token = await download_registry.register(
            {"type": "mix", "tracks": [item.__dict__ for item in similar]}
        )
        keyboard_rows.append(
            [InlineKeyboardButton("🔥 Показать микс", callback_data=f"mix:{mix_token}")]
        )
    await update.message.reply_text(
        text,
        reply_markup=InlineKeyboardMarkup(keyboard_rows),
        disable_web_page_preview=True,
    )


async def send_track_options(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    tracks: List[TrackInfo],
    query: str,
    mode: str,
) -> None:
    text = "Вот что удалось найти:\n\n" + format_track_list(tracks)
    keyboard_rows: List[List[InlineKeyboardButton]] = []
    for idx, track in enumerate(tracks, start=1):
        token = await download_registry.register(
            {"type": "track", "track": track.__dict__, "query": query}
        )
        keyboard_rows.append(
            [
                InlineKeyboardButton(
                    f"⬇️ Трек {idx}", callback_data=f"dl:{token}"
                )
            ]
        )
    if mode == "basic":
        keyboard_rows.append(
            [
                InlineKeyboardButton(
                    "Перейти в расширенный режим", callback_data="mode:advanced"
                )
            ]
        )
    await update.message.reply_text(
        text,
        reply_markup=InlineKeyboardMarkup(keyboard_rows),
        disable_web_page_preview=True,
    )


async def handle_download_callback(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    query = update.callback_query
    if not query or not query.data or not update.effective_user:
        return
    token = query.data.split(":", maxsplit=1)[-1]
    payload = await download_registry.pop(token)
    if not payload:
        await query.answer("Ссылка устарела. Пожалуйста, повтори поиск.")
        return
    track_data = payload.get("track")
    if not track_data:
        await query.answer("Не удалось получить данные трека.")
        return
    track = TrackInfo(**track_data)
    await query.answer("Готовлю файл...")
    await query.message.chat.send_action(ChatAction.UPLOAD_AUDIO)
    file_path, title = await download_audio(track.query)
    try:
        if not file_path:
            await query.edit_message_text(
                "Не удалось скачать трек. Попробуй позже или выбери другой вариант."
            )
            return
        await send_audio_file(
            context=context,
            chat_id=query.message.chat_id,
            file_path=file_path,
            title=track.title,
            performer=track.artist,
        )
        user_id = update.effective_user.id
        await db.ensure_user(user_id)
        interactions = await db.increment_interactions(user_id)
        await db.record_download(user_id, payload.get("query", track.query), track.title, track.artist)
        await maybe_send_ad(update, context, interactions)
    finally:
        if file_path and file_path.exists():
            file_path.unlink(missing_ok=True)


async def handle_mix_callback(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    query = update.callback_query
    if not query or not query.data or not update.effective_user:
        return
    token = query.data.split(":", maxsplit=1)[-1]
    payload = await download_registry.get(token)
    if not payload:
        await query.answer("Микс устарел. Попробуй сделать новый запрос.")
        return
    tracks_data = payload.get("tracks", [])
    tracks = [TrackInfo(**data) for data in tracks_data]
    if not tracks:
        await query.answer("Сейчас не могу показать микс.")
        return
    await query.answer("Микс готов!")
    text = "🔥 Твой персональный микс:\n\n" + format_track_list(tracks)
    keyboard_rows: List[List[InlineKeyboardButton]] = []
    for idx, track in enumerate(tracks, start=1):
        token_item = await download_registry.register(
            {"type": "track", "track": track.__dict__, "query": track.query}
        )
        keyboard_rows.append(
            [
                InlineKeyboardButton(
                    f"⬇️ Микс трек {idx}", callback_data=f"dl:{token_item}"
                )
            ]
        )
    await query.edit_message_text(
        text,
        reply_markup=InlineKeyboardMarkup(keyboard_rows),
        disable_web_page_preview=True,
    )
    interactions = await db.increment_interactions(update.effective_user.id)
    await maybe_send_ad(update, context, interactions)


async def download_audio(search_query: str) -> Tuple[Optional[Path], str]:
    def _download() -> Tuple[Optional[str], str]:
        options = {
            "format": "bestaudio/best",
            "noplaylist": True,
            "quiet": True,
            "no_warnings": True,
            "outtmpl": os.path.join(tempfile.gettempdir(), "%(id)s.%(ext)s"),
            "postprocessors": [
                {
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "mp3",
                    "preferredquality": "192",
                }
            ],
            "default_search": "ytsearch5",
        }
        try:
            with YoutubeDL(options) as ydl:
                info = ydl.extract_info(search_query, download=True)
                if "entries" in info:
                    info = info["entries"][0]
                file_path = ydl.prepare_filename(info)
                file_path = os.path.splitext(file_path)[0] + ".mp3"
                return (
                    file_path if os.path.exists(file_path) else None,
                    info.get("title", search_query),
                )
        except Exception as exc:  # noqa: BLE001
            logger.error("Не удалось скачать %s: %s", search_query, exc)
            return None, search_query

    path_str, title = await asyncio.to_thread(_download)
    return (Path(path_str) if path_str else None, title)


async def send_audio_file(
    context: ContextTypes.DEFAULT_TYPE,
    chat_id: int,
    file_path: Path,
    title: str,
    performer: str,
) -> None:
    with file_path.open("rb") as audio_file:
        await context.bot.send_audio(
            chat_id=chat_id,
            audio=audio_file,
            title=title,
            performer=performer,
            filename=file_path.name,
        )


async def cleanup_registry() -> None:
    while True:
        try:
            await download_registry.cleanup(ttl_minutes=15)
        except Exception as exc:
            logger.error("Failed to cleanup registry: %s", exc)
        await asyncio.sleep(300)


def build_application() -> Application:
    app = (
        ApplicationBuilder()
        .token(TOKEN)
        .concurrent_updates(True)
        .build()
    )
    app.add_handler(CommandHandler("start", start_command))
    app.add_handler(CallbackQueryHandler(handle_mode_selection, pattern=r"^mode:"))
    app.add_handler(CallbackQueryHandler(handle_download_callback, pattern=r"^dl:"))
    app.add_handler(CallbackQueryHandler(handle_mix_callback, pattern=r"^mix:"))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text))
    return app


async def main() -> None:
    app = build_application()
    cleanup_task = asyncio.create_task(cleanup_registry())
    try:
        await app.initialize()
        await app.start()
        await app.updater.start_polling(drop_pending_updates=True)
        await app.updater.wait_closed()
    finally:
        cleanup_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await cleanup_task
        await app.stop()
        await app.shutdown()


if __name__ == "__main__":
    asyncio.run(main())

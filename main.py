"""
Voyage Media API
Built and maintained by Lord Voyage.
I see you ✌️.
"""
import os
import re
import time
import uuid
import threading
import tempfile
from pathlib import Path
from urllib.parse import urlparse, urlencode
from urllib.request import Request as URLRequest, urlopen
import json
import mimetypes
from typing import Optional

import yt_dlp
from fastapi import FastAPI, HTTPException, Query, Request, BackgroundTasks
from fastapi.responses import FileResponse, HTMLResponse
from starlette.background import BackgroundTask
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

VOYAGE_APP_NAME = "YT-DLP API"
VOYAGE_VERSION = "2.5.0"
TRASHCORE_BASE_URL = os.getenv("TRASHCORE_BASE_URL", "https://api.drextrash.online").rstrip("/")
TRASHCORE_TIMEOUT_SECONDS = float(os.getenv("TRASHCORE_TIMEOUT_SECONDS", "25"))
VOYAGE_MAX_SEARCH_RESULTS = 10
VOYAGE_DOWNLOAD_DIR = Path(tempfile.gettempdir()) / "voyage-media"
VOYAGE_DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)
VOYAGE_JOB_TTL_SECONDS = int(os.getenv("VOYAGE_JOB_TTL_SECONDS", "1800"))
VOYAGE_RATE_WINDOW_SECONDS = 60
VOYAGE_RATE_MAX_REQUESTS = int(os.getenv("VOYAGE_RATE_MAX_REQUESTS", "600"))
VOYAGE_ALLOWED_HOSTS = {
    "youtube.com", "www.youtube.com", "m.youtube.com",
    "music.youtube.com", "youtu.be", "www.youtu.be",
}
VOYAGE_APP_DIR = Path(__file__).resolve().parent
VOYAGE_WEB_DIR = VOYAGE_APP_DIR / "web"

voyage_app = FastAPI(
    title=VOYAGE_APP_NAME,
    description="Public API for YouTube search, metadata, formats, subtitles, playlists, and media downloads. Optional owner-managed YouTube cookies are configured server-side; API users do not sign in.",
    version=VOYAGE_VERSION,
    docs_url="/docs",
    redoc_url="/redoc",
)

voyage_app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=False, allow_methods=["GET","POST","OPTIONS"], allow_headers=["*"])

_voyage_rate_lock = threading.Lock()
_voyage_rate_hits = {}
_voyage_jobs_lock = threading.Lock()
_voyage_jobs = {}
_voyage_download_slots = threading.BoundedSemaphore(int(os.getenv("VOYAGE_MAX_CONCURRENT_DOWNLOADS", "2")))
VOYAGE_MAX_QUEUED_JOBS = int(os.getenv("VOYAGE_MAX_QUEUED_JOBS", "20"))
_voyage_analytics = {"requests": 0, "downloads_started": 0, "downloads_completed": 0, "downloads_failed": 0}

def voyage_check_rate_limit(request: Request):
    voyage_ip = request.client.host if request.client else "unknown"
    voyage_now = time.time()
    with _voyage_rate_lock:
        voyage_hits = [voyage_time for voyage_time in _voyage_rate_hits.get(voyage_ip, []) if voyage_now - voyage_time < VOYAGE_RATE_WINDOW_SECONDS]
        if len(voyage_hits) >= VOYAGE_RATE_MAX_REQUESTS:
            raise HTTPException(status_code=429, detail="Rate limit exceeded. Try again in a minute.")
        voyage_hits.append(voyage_now)
        _voyage_rate_hits[voyage_ip] = voyage_hits
    _voyage_analytics["requests"] += 1

def voyage_validate_youtube_url(voyage_url: str) -> str:
    voyage_url = voyage_url.strip()
    voyage_parsed = urlparse(voyage_url)
    voyage_host = (voyage_parsed.hostname or "").lower()
    if voyage_parsed.scheme not in ("http", "https") or voyage_host not in VOYAGE_ALLOWED_HOSTS:
        raise HTTPException(status_code=400, detail="Only public YouTube URLs are supported.")
    if not voyage_parsed.path or voyage_parsed.path == "/":
        raise HTTPException(status_code=400, detail="A valid YouTube URL is required.")
    return voyage_url

def voyage_ydl_base_options():
    """Build shared yt-dlp options with optional server-side YouTube cookies.

    Configure YOUTUBE_COOKIES_FILE to point to a private Netscape-format
    cookies.txt file. On Render, upload it as a Secret File and set the value
    to /etc/secrets/youtube-cookies.txt. All API operations that use yt-dlp
    inherit this option, so end users never need to authenticate themselves.

    Cookie files are session credentials: never log, return, commit, or bundle
    their contents. Without the environment variable, yt-dlp runs anonymously.
    """
    voyage_options = {
        "quiet": True,
        "no_warnings": True,
        "ignoreerrors": False,
        "socket_timeout": 30,
        "retries": 5,
        "fragment_retries": 5,
        "extractor_retries": 3,
        "cachedir": False,
        "noplaylist": True,
    }

    voyage_cookie_file = os.getenv("YOUTUBE_COOKIES_FILE", "").strip()
    if voyage_cookie_file:
        voyage_cookie_path = Path(voyage_cookie_file).expanduser()
        if not voyage_cookie_path.is_file():
            raise RuntimeError(
                "YOUTUBE_COOKIES_FILE is configured, but the cookie file was "
                "not found. Check the Render Secret File filename and path."
            )
        if not os.access(voyage_cookie_path, os.R_OK) or voyage_cookie_path.stat().st_size == 0:
            raise RuntimeError(
                "The configured YouTube cookie file is empty or unreadable. "
                "Upload a valid Netscape-format cookies.txt Secret File."
            )
        voyage_options["cookiefile"] = str(voyage_cookie_path)

    return voyage_options


def voyage_youtube_error_message(error: Exception, operation: str) -> str:
    """Return a useful error without exposing private cookie contents."""
    message = str(error)
    lowered = message.lower()
    if "sign in to confirm" in lowered or "confirm you’re not a bot" in lowered or "confirm you're not a bot" in lowered:
        return (
            "YouTube challenged this server request. The API's owner-managed "
            "authentication is used automatically; end users do not need to "
            "sign in. Cookies may help, but YouTube can still restrict a "
            "server IP. Try again later."
        )
    if "youtube_cookies_file" in lowered or "cookie file" in lowered:
        return message[:300]
    return f"{operation} failed: {message[:250]}"

def voyage_video_url(voyage_item):
    voyage_candidate = voyage_item.get("webpage_url") or voyage_item.get("url") or ""
    if isinstance(voyage_candidate, str) and voyage_candidate.startswith(("http://", "https://")):
        return voyage_candidate
    voyage_video_id = voyage_item.get("id") or voyage_candidate
    return f"https://www.youtube.com/watch?v={voyage_video_id}" if voyage_video_id else None

def voyage_clean_info(voyage_info):
    return {
        "id": voyage_info.get("id"),
        "title": voyage_info.get("title"),
        "url": voyage_info.get("webpage_url") or voyage_info.get("original_url"),
        "thumbnail": voyage_info.get("thumbnail"),
        "duration": voyage_info.get("duration"),
        "duration_string": voyage_info.get("duration_string"),
        "uploader": voyage_info.get("uploader") or voyage_info.get("channel"),
        "view_count": voyage_info.get("view_count"),
        "upload_date": voyage_info.get("upload_date"),
        "description": (voyage_info.get("description") or "")[:4000],
        "webpage_url": voyage_info.get("webpage_url"),
    }

def voyage_safe_filename(voyage_title: str) -> str:
    voyage_title = re.sub(r'[\\/*?:"<>|]+', "", voyage_title or "voyage-media")
    voyage_title = re.sub(r"\s+", " ", voyage_title).strip()
    return voyage_title[:100] or "voyage-media"

def voyage_remove_file(voyage_path: str):
    try:
        Path(voyage_path).unlink(missing_ok=True)
    except Exception:
        pass

def voyage_prune_jobs():
    voyage_now = time.time()
    with _voyage_jobs_lock:
        for voyage_job_id, voyage_job in list(_voyage_jobs.items()):
            if voyage_now - voyage_job.get("created_at", voyage_now) > VOYAGE_JOB_TTL_SECONDS:
                voyage_file = voyage_job.get("file_path")
                if voyage_file:
                    voyage_remove_file(voyage_file)
                _voyage_jobs.pop(voyage_job_id, None)

def voyage_progress_hook(voyage_job_id):
    def voyage_hook(voyage_data):
        with _voyage_jobs_lock:
            voyage_job = _voyage_jobs.get(voyage_job_id)
            if not voyage_job:
                return
            voyage_status = voyage_data.get("status")
            if voyage_status == "downloading":
                voyage_total = voyage_data.get("total_bytes") or voyage_data.get("total_bytes_estimate") or 0
                voyage_done = voyage_data.get("downloaded_bytes") or 0
                voyage_job["status"] = "downloading"
                voyage_job["progress"] = round((voyage_done / voyage_total) * 100, 1) if voyage_total else None
                voyage_job["downloaded_bytes"] = voyage_done
                voyage_job["total_bytes"] = voyage_total or None
                voyage_job["speed"] = voyage_data.get("speed")
                voyage_job["eta"] = voyage_data.get("eta")
            elif voyage_status == "finished":
                voyage_job["status"] = "processing"
                voyage_job["progress"] = 99
    return voyage_hook

def voyage_download_worker(voyage_job_id, voyage_url, voyage_format):
    # Wait for an available download slot instead of dropping jobs or recursively retrying.
    _voyage_download_slots.acquire()
    try:
        voyage_outtmpl = str(VOYAGE_DOWNLOAD_DIR / f"{voyage_job_id}.%(ext)s")
        voyage_options = {
            **voyage_ydl_base_options(),
            "outtmpl": voyage_outtmpl,
            "overwrites": True,
            "progress_hooks": [voyage_progress_hook(voyage_job_id)],
        }
        if voyage_format == "mp3":
            voyage_options.update({
                "format": "bestaudio/best",
                "postprocessors": [{"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": "192"}],
            })
        elif voyage_format == "m4a":
            voyage_options["format"] = "bestaudio[ext=m4a]/bestaudio"
        elif voyage_format == "opus":
            voyage_options["format"] = "bestaudio[acodec=opus]/bestaudio"
        elif voyage_format in ("360", "480", "720", "1080"):
            voyage_height = int(voyage_format)
            voyage_options["format"] = f"bestvideo[height<={voyage_height}]+bestaudio/best[height<={voyage_height}]"
            voyage_options["merge_output_format"] = "mp4"
        elif voyage_format == "webm":
            voyage_options["format"] = "bestvideo[ext=webm]+bestaudio[ext=webm]/best[ext=webm]"
            voyage_options["merge_output_format"] = "webm"
        elif voyage_format == "mkv":
            voyage_options["format"] = "bestvideo+bestaudio/best"
            voyage_options["merge_output_format"] = "mkv"
        else:
            voyage_options["format"] = "bestvideo+bestaudio/best"
            voyage_options["merge_output_format"] = "mp4"
        with yt_dlp.YoutubeDL(voyage_options) as voyage_ydl:
            voyage_data = voyage_ydl.extract_info(voyage_url, download=True)
        voyage_candidates = [p for p in VOYAGE_DOWNLOAD_DIR.glob(f"{voyage_job_id}.*") if p.is_file() and p.stat().st_size > 0]
        if not voyage_candidates:
            raise FileNotFoundError("The extractor finished without producing a media file.")
        voyage_path = max(voyage_candidates, key=lambda item: item.stat().st_size)
        voyage_ext = voyage_path.suffix.lower()
        voyage_mimes = {
            ".mp3": "audio/mpeg", ".m4a": "audio/mp4", ".opus": "audio/ogg",
            ".ogg": "audio/ogg", ".webm": "video/webm", ".mkv": "video/x-matroska",
            ".mp4": "video/mp4", ".mp3": "audio/mpeg",
        }
        voyage_mime = voyage_mimes.get(voyage_ext, "application/octet-stream")
        with _voyage_jobs_lock:
            if voyage_job_id in _voyage_jobs:
                _voyage_jobs[voyage_job_id].update({
                    "status": "completed", "progress": 100,
                    "title": voyage_data.get("title"), "file_path": str(voyage_path),
                    "filename": voyage_safe_filename(voyage_data.get("title")) + voyage_ext,
                    "mime_type": voyage_mime, "completed_at": time.time(),
                    "download_url": f"/api/jobs/{voyage_job_id}/file", "error": None,
                })
        _voyage_analytics["downloads_completed"] += 1
    except Exception as voyage_error:
        for voyage_item in VOYAGE_DOWNLOAD_DIR.glob(f"{voyage_job_id}.*"):
            voyage_remove_file(str(voyage_item))
        try:
            voyage_fallback = voyage_trashcore_media_file(voyage_url, voyage_format)
            voyage_fallback_path = Path(voyage_fallback["path"])
            voyage_fallback_ext = voyage_fallback["extension"]
            with _voyage_jobs_lock:
                if voyage_job_id in _voyage_jobs:
                    _voyage_jobs[voyage_job_id].update({
                        "status": "completed", "progress": 100,
                        "title": voyage_fallback["title"],
                        "file_path": str(voyage_fallback_path),
                        "filename": voyage_safe_filename(voyage_fallback["title"]) + voyage_fallback_ext,
                        "mime_type": voyage_fallback["mime_type"],
                        "completed_at": time.time(),
                        "download_url": f"/api/jobs/{voyage_job_id}/file",
                        "provider": "trashcore",
                        "error": None,
                    })
            _voyage_analytics["downloads_completed"] += 1
        except Exception as voyage_trashcore_error:
            voyage_message = voyage_youtube_error_message(voyage_error, "Download")
            with _voyage_jobs_lock:
                if voyage_job_id in _voyage_jobs:
                    _voyage_jobs[voyage_job_id].update({
                        "status": "failed",
                        "error": (voyage_message + " | Trashcore: " + str(voyage_trashcore_error))[:500],
                    })
            _voyage_analytics["downloads_failed"] += 1
    finally:
        _voyage_download_slots.release()

class VoyageDownloadRequest(BaseModel):
    url: str = Field(..., min_length=8, max_length=2048)
    format: str = Field(default="mp4", pattern="^(mp3|m4a|opus|mp4|webm|mkv|360|480|720|1080|best)$")

@voyage_app.get("/", response_class=HTMLResponse)
def voyage_home():
    voyage_index = VOYAGE_WEB_DIR / "index.html"
    if not voyage_index.exists():
        return HTMLResponse("<h1>Voyage Media API</h1><p>Web interface is missing.</p>", status_code=500)
    return HTMLResponse(voyage_index.read_text(encoding="utf-8"))

@voyage_app.get("/api")
def voyage_api_root(request: Request):
    # Build endpoint URLs from the incoming public host so Render's assigned
    # service URL is used automatically without a separate API URL setting.
    voyage_base_url = str(request.base_url).rstrip("/")
    return {
        "name": VOYAGE_APP_NAME, "developer": "Lord Voyage", "status": "online",
        "version": VOYAGE_VERSION, "docs": f"{voyage_base_url}/docs", "web": f"{voyage_base_url}/",
        "base_url": voyage_base_url,
        "providers": {"primary": "yt-dlp", "fallback": "Trashcore"},
        "endpoints": {
            "ytplay": f"{voyage_base_url}/downloader/ytplay?url=YOUTUBE_URL",
            "ytsearch": f"{voyage_base_url}/downloader/ytsearch?q=SEARCH_QUERY&limit=5",
            "ytinfo": f"{voyage_base_url}/downloader/ytinfo?url=YOUTUBE_URL",
            "ytformats": f"{voyage_base_url}/downloader/ytformats?url=YOUTUBE_URL",
            "ytmp3": f"{voyage_base_url}/downloader/ytmp3?url=YOUTUBE_URL",
            "ytmp4": f"{voyage_base_url}/downloader/ytmp4?url=YOUTUBE_URL",
            "ytvideo": f"{voyage_base_url}/downloader/ytvideo?url=YOUTUBE_URL",
            "ytaudio": f"{voyage_base_url}/downloader/ytaudio?url=YOUTUBE_URL",
            "ytthumbnail": f"{voyage_base_url}/downloader/ytthumbnail?url=YOUTUBE_URL",
            "ytsubtitle": f"{voyage_base_url}/downloader/ytsubtitle?url=YOUTUBE_URL",
            "ytplaylist": f"{voyage_base_url}/downloader/ytplaylist?url=YOUTUBE_PLAYLIST_URL&limit=20",
            "download_job": f"POST {voyage_base_url}/api/jobs  JSON: {{url, format}}",
            "job_status": f"GET {voyage_base_url}/api/jobs/{{job_id}}",
            "job_file": f"GET {voyage_base_url}/api/jobs/{{job_id}}/file",
            "analytics": f"GET {voyage_base_url}/api/analytics",
            "queue": f"GET {voyage_base_url}/api/queue",
        },
    }

@voyage_app.get("/health")
def voyage_health():
    return {"status": True, "service": "voyage-media-api", "version": VOYAGE_VERSION}


TRASHCORE_ENDPOINTS = {
    "mp3": [
        "ytmp3", "ytmp3v1", "ytmp3v6", "yta", "ytastream",
    ],
    "mp4": [
        "ytmp4", "ytmp4v1", "ytmp4v6", "video", "videov2", "ytv", "ytvideov6",
    ],
    "play": [
        "ytplay", "ytplayv2", "ytplayv3", "ytplayv6",
    ],
}


def voyage_trashcore_call(endpoint: str, query: str):
    """Call one Trashcore endpoint. q is the documented required parameter."""
    voyage_url = f"{TRASHCORE_BASE_URL}/downloader/{endpoint}?{urlencode({'q': query})}"
    voyage_request = URLRequest(
        voyage_url,
        headers={"Accept": "application/json, */*", "User-Agent": "VoyageMediaAPI/2.5"},
        method="GET",
    )
    with urlopen(voyage_request, timeout=TRASHCORE_TIMEOUT_SECONDS) as voyage_response:
        voyage_body = voyage_response.read()
        voyage_content_type = voyage_response.headers.get("Content-Type", "").lower()
        voyage_status = voyage_response.status

    if voyage_status < 200 or voyage_status >= 300:
        raise RuntimeError(f"Trashcore HTTP {voyage_status}")

    if "json" in voyage_content_type or voyage_body[:1] in (b"{", b"["):
        try:
            return json.loads(voyage_body.decode("utf-8")), voyage_content_type
        except Exception as voyage_json_error:
            raise RuntimeError(f"Trashcore returned invalid JSON: {voyage_json_error}")
    return voyage_body, voyage_content_type


def voyage_trashcore_result_object(payload):
    if not isinstance(payload, dict):
        return {}
    voyage_result = payload.get("result")
    if isinstance(voyage_result, dict):
        return voyage_result
    if isinstance(voyage_result, list) and voyage_result and isinstance(voyage_result[0], dict):
        return voyage_result[0]
    return payload


def voyage_trashcore_download_link(payload):
    """Find a provider's direct media URL without mistaking youtube_url for media."""
    voyage_obj = voyage_trashcore_result_object(payload)
    if not isinstance(voyage_obj, dict):
        return None
    for voyage_key in (
        "download_url", "downloadUrl", "media_url", "mediaUrl",
        "download", "link", "file_url", "fileUrl",
    ):
        voyage_value = voyage_obj.get(voyage_key)
        if isinstance(voyage_value, str) and voyage_value.startswith(("https://", "http://")):
            return voyage_value
    return None


def voyage_trashcore_search(query: str):
    """Use the supplied ytvideo endpoint as the YouTube search fallback."""
    voyage_payload, _ = voyage_trashcore_call("ytvideo", query)
    if not isinstance(voyage_payload, dict) or voyage_payload.get("status") is False:
        raise RuntimeError("Trashcore search did not return a successful response.")
    voyage_item = voyage_trashcore_result_object(voyage_payload)
    voyage_video_id = voyage_item.get("video_id") or voyage_item.get("id")
    voyage_youtube_url = voyage_item.get("youtube_url") or voyage_item.get("webpage_url")
    if not voyage_video_id and not voyage_youtube_url:
        raise RuntimeError("Trashcore search response did not contain a video.")
    if not voyage_youtube_url and voyage_video_id:
        voyage_youtube_url = f"https://www.youtube.com/watch?v={voyage_video_id}"
    return {
        "id": voyage_video_id,
        "title": voyage_item.get("title"),
        "url": voyage_youtube_url,
        "thumbnail": voyage_item.get("thumbnail"),
        "duration": voyage_item.get("duration"),
        "duration_string": voyage_item.get("duration_string"),
        "channel": voyage_item.get("channel"),
        "views": voyage_item.get("views"),
        "download_url": voyage_trashcore_download_link(voyage_payload),
        "format": voyage_item.get("format"),
        "source": voyage_item.get("source"),
        "provider": "trashcore",
    }


def voyage_trashcore_media_file(voyage_url: str, media_format: str):
    """Try the documented Trashcore endpoint variants and save the returned media.

    The API may return JSON containing a temporary download URL or a binary body.
    """
    voyage_kind = "mp3" if media_format in ("mp3", "m4a", "opus", "audio") else "mp4"
    voyage_errors = []
    for voyage_endpoint in TRASHCORE_ENDPOINTS[voyage_kind]:
        try:
            voyage_payload, voyage_content_type = voyage_trashcore_call(voyage_endpoint, voyage_url)
            voyage_title = "voyage-media"
            voyage_download_url = None
            voyage_media_bytes = None
            voyage_extension = ".mp3" if voyage_kind == "mp3" else ".mp4"

            if isinstance(voyage_payload, dict):
                if voyage_payload.get("status") is False:
                    raise RuntimeError(str(voyage_payload.get("message") or voyage_payload.get("error") or "Provider returned status=false")[:180])
                voyage_obj = voyage_trashcore_result_object(voyage_payload)
                voyage_title = voyage_obj.get("title") or voyage_obj.get("name") or voyage_title
                voyage_download_url = voyage_trashcore_download_link(voyage_payload)
                voyage_reported_format = str(voyage_obj.get("format") or "").lower()
                if voyage_reported_format in ("mp3", "m4a", "opus", "mp4", "webm", "mkv"):
                    voyage_extension = "." + voyage_reported_format
                if not voyage_download_url:
                    raise RuntimeError("JSON response did not contain a recognized direct download URL.")
                voyage_download_request = URLRequest(
                    voyage_download_url,
                    headers={"User-Agent": "VoyageMediaAPI/2.5"},
                    method="GET",
                )
                with urlopen(voyage_download_request, timeout=TRASHCORE_TIMEOUT_SECONDS) as voyage_download_response:
                    voyage_media_bytes = voyage_download_response.read()
                    voyage_content_type = voyage_download_response.headers.get("Content-Type", voyage_content_type).lower()
                    voyage_disposition = voyage_download_response.headers.get("Content-Disposition", "")
                    if "filename=" in voyage_disposition:
                        voyage_name = voyage_disposition.split("filename=", 1)[1].strip().strip('"')
                        if voyage_name:
                            voyage_title = Path(voyage_name).stem
            else:
                voyage_media_bytes = voyage_payload
                voyage_title = "voyage-media"

            if not voyage_media_bytes:
                raise RuntimeError("Provider returned an empty media file.")

            if "audio/" in voyage_content_type and voyage_kind == "mp3":
                voyage_extension = mimetypes.guess_extension(voyage_content_type.split(";", 1)[0]) or voyage_extension
            elif "webm" in voyage_content_type:
                voyage_extension = ".webm"

            voyage_file_id = uuid.uuid4().hex
            voyage_path = VOYAGE_DOWNLOAD_DIR / f"{voyage_file_id}{voyage_extension}"
            voyage_path.write_bytes(voyage_media_bytes)
            voyage_mime = voyage_content_type.split(";", 1)[0] if "/" in voyage_content_type else (
                "audio/mpeg" if voyage_kind == "mp3" else "video/mp4"
            )
            return {
                "path": str(voyage_path),
                "title": voyage_title,
                "extension": voyage_extension,
                "mime_type": voyage_mime,
                "endpoint": voyage_endpoint,
            }
        except Exception as voyage_error:
            voyage_errors.append(f"{voyage_endpoint}: {str(voyage_error)[:120]}")
    raise RuntimeError("All Trashcore endpoints failed: " + " | ".join(voyage_errors[-4:]))


@voyage_app.get("/downloader/ytsearch")
@voyage_app.get("/api/search")
def voyage_search(request: Request, q: str = Query(..., min_length=2, max_length=200),
                  limit: int = Query(5, ge=1, le=VOYAGE_MAX_SEARCH_RESULTS)):
    voyage_check_rate_limit(request)
    try:
        with yt_dlp.YoutubeDL({**voyage_ydl_base_options(), "skip_download": True}) as voyage_ydl:
            voyage_data = voyage_ydl.extract_info(f"ytsearch{limit}:{q}", download=False)
        voyage_results = []
        for voyage_item in voyage_data.get("entries") or []:
            if voyage_item:
                voyage_results.append({
                    "id": voyage_item.get("id"), "title": voyage_item.get("title"),
                    "url": voyage_item.get("webpage_url") or f"https://www.youtube.com/watch?v={voyage_item.get('id')}",
                    "thumbnail": voyage_item.get("thumbnail"),
                    "duration": voyage_item.get("duration"),
                    "duration_string": voyage_item.get("duration_string"),
                    "channel": voyage_item.get("channel") or voyage_item.get("uploader"),
                    "views": voyage_item.get("view_count"),
                    "provider": "yt-dlp",
                })
        if voyage_results:
            return {"status": True, "query": q, "count": len(voyage_results), "provider": "yt-dlp", "results": voyage_results}
        voyage_fallback = voyage_trashcore_search(q)
        return {"status": True, "query": q, "count": 1, "provider": "trashcore", "results": [voyage_fallback]}
    except Exception as voyage_error:
        try:
            voyage_fallback = voyage_trashcore_search(q)
            return {"status": True, "query": q, "count": 1, "provider": "trashcore", "results": [voyage_fallback]}
        except Exception as voyage_trashcore_error:
            raise HTTPException(status_code=502, detail={
                "message": voyage_youtube_error_message(voyage_error, "Search"),
                "trashcore": str(voyage_trashcore_error)[:250],
            })


@voyage_app.get("/downloader/ytinfo")
@voyage_app.get("/api/info")
def voyage_info(request: Request, url: str = Query(..., min_length=8, max_length=2048)):
    voyage_check_rate_limit(request)
    voyage_url = voyage_validate_youtube_url(url)
    try:
        with yt_dlp.YoutubeDL({**voyage_ydl_base_options(), "skip_download": True}) as voyage_ydl:
            voyage_data = voyage_ydl.extract_info(voyage_url, download=False)
        return {"status": True, "result": voyage_clean_info(voyage_data)}
    except Exception as voyage_error:
        raise HTTPException(status_code=502, detail=voyage_youtube_error_message(voyage_error, "Info extraction"))

@voyage_app.get("/downloader/ytformats")
@voyage_app.get("/api/formats")
def voyage_formats(request: Request, url: str = Query(..., min_length=8, max_length=2048)):
    voyage_check_rate_limit(request)
    voyage_url = voyage_validate_youtube_url(url)
    try:
        with yt_dlp.YoutubeDL({**voyage_ydl_base_options(), "skip_download": True}) as voyage_ydl:
            voyage_data = voyage_ydl.extract_info(voyage_url, download=False)
        voyage_formats = []
        for voyage_item in voyage_data.get("formats", []):
            if voyage_item.get("url"):
                voyage_formats.append({
                    "format_id": voyage_item.get("format_id"), "ext": voyage_item.get("ext"),
                    "resolution": voyage_item.get("resolution"), "height": voyage_item.get("height"),
                    "filesize": voyage_item.get("filesize") or voyage_item.get("filesize_approx"),
                    "vcodec": voyage_item.get("vcodec"), "acodec": voyage_item.get("acodec"),
                    "note": voyage_item.get("format_note"),
                })
        return {"status": True, "video": voyage_clean_info(voyage_data), "count": len(voyage_formats), "formats": voyage_formats[:100]}
    except Exception as voyage_error:
        raise HTTPException(status_code=502, detail=voyage_youtube_error_message(voyage_error, "Format extraction"))

@voyage_app.get("/downloader/ytsubtitle")
@voyage_app.get("/api/subtitles")
def voyage_subtitles(request: Request, url: str = Query(..., min_length=8, max_length=2048)):
    voyage_check_rate_limit(request)
    voyage_url = voyage_validate_youtube_url(url)
    try:
        with yt_dlp.YoutubeDL({**voyage_ydl_base_options(), "skip_download": True, "listsubtitles": True}) as voyage_ydl:
            voyage_data = voyage_ydl.extract_info(voyage_url, download=False)
        return {
            "status": True, "video": voyage_clean_info(voyage_data),
            "subtitles": {key: [{"ext": item.get("ext"), "name": item.get("name")} for item in value] for key, value in (voyage_data.get("subtitles") or {}).items()},
            "automatic_captions": {key: [{"ext": item.get("ext"), "name": item.get("name")} for item in value[:3]] for key, value in (voyage_data.get("automatic_captions") or {}).items()},
        }
    except Exception as voyage_error:
        raise HTTPException(status_code=502, detail=voyage_youtube_error_message(voyage_error, "Subtitle lookup"))

@voyage_app.get("/downloader/ytplaylist")
@voyage_app.get("/api/playlist")
def voyage_playlist(request: Request, url: str = Query(..., min_length=8, max_length=2048),
                    limit: int = Query(20, ge=1, le=100)):
    voyage_check_rate_limit(request)
    voyage_url = voyage_validate_youtube_url(url)
    try:
        voyage_options = {**voyage_ydl_base_options(), "noplaylist": False, "extract_flat": "in_playlist"}
        with yt_dlp.YoutubeDL(voyage_options) as voyage_ydl:
            voyage_data = voyage_ydl.extract_info(voyage_url, download=False)
        voyage_entries = []
        for voyage_item in (voyage_data.get("entries") or [])[:limit]:
            if voyage_item:
                voyage_entries.append({
                    "id": voyage_item.get("id"), "title": voyage_item.get("title"),
                    "url": voyage_video_url(voyage_item),
                    "thumbnail": voyage_item.get("thumbnail"), "duration": voyage_item.get("duration"),
                })
        return {"status": True, "title": voyage_data.get("title"), "count": len(voyage_entries), "entries": voyage_entries}
    except Exception as voyage_error:
        raise HTTPException(status_code=502, detail=voyage_youtube_error_message(voyage_error, "Playlist extraction"))

def voyage_download_options(voyage_format: str, voyage_quality: str = "best", voyage_output: str = ""):
    voyage_options = {**voyage_ydl_base_options(), "outtmpl": voyage_output, "overwrites": True}
    if voyage_format == "mp3":
        voyage_options.update({
            "format": "bestaudio/best",
            "postprocessors": [{"key": "FFmpegExtractAudio", "preferredcodec": "mp3", "preferredquality": str(voyage_quality) if str(voyage_quality).isdigit() else "192"}],
        })
    elif voyage_format == "m4a":
        voyage_options["format"] = "bestaudio[ext=m4a]/bestaudio"
    elif voyage_format == "opus":
        voyage_options["format"] = "bestaudio[acodec=opus]/bestaudio"
    elif voyage_format in ("360", "480", "720", "1080", "1440", "2160"):
        voyage_height = int(voyage_format)
        voyage_options["format"] = f"bestvideo[height<={voyage_height}]+bestaudio/best[height<={voyage_height}]"
        voyage_options["merge_output_format"] = "mp4"
    elif voyage_format == "webm":
        voyage_options["format"] = "bestvideo[ext=webm]+bestaudio[ext=webm]/best[ext=webm]"
        voyage_options["merge_output_format"] = "webm"
    elif voyage_format == "mkv":
        voyage_options["format"] = "bestvideo+bestaudio/best"
        voyage_options["merge_output_format"] = "mkv"
    elif voyage_format == "audio":
        voyage_options["format"] = "bestaudio/best"
    else:
        if voyage_quality.isdigit():
            voyage_height = int(voyage_quality)
            voyage_options["format"] = f"bestvideo[height<={voyage_height}]+bestaudio/best[height<={voyage_height}]"
        else:
            voyage_options["format"] = "bestvideo+bestaudio/best"
        voyage_options["merge_output_format"] = "mp4"
    return voyage_options


def voyage_immediate_media(voyage_url: str, voyage_format: str, voyage_quality: str, inline: bool):
    if not _voyage_download_slots.acquire(blocking=False):
        raise HTTPException(status_code=503, detail="Media workers are busy. Try again shortly.")
    voyage_id = uuid.uuid4().hex
    voyage_template = str(VOYAGE_DOWNLOAD_DIR / f"{voyage_id}.%(ext)s")
    try:
        voyage_options = voyage_download_options(voyage_format, voyage_quality, voyage_template)
        with yt_dlp.YoutubeDL(voyage_options) as voyage_ydl:
            voyage_data = voyage_ydl.extract_info(voyage_url, download=True)
        voyage_files = [item for item in VOYAGE_DOWNLOAD_DIR.glob(f"{voyage_id}.*") if item.is_file() and item.stat().st_size > 0]
        if not voyage_files:
            raise FileNotFoundError("The extractor did not produce a media file.")
        voyage_path = max(voyage_files, key=lambda item: item.stat().st_size)
        voyage_ext = voyage_path.suffix.lower()
        voyage_mimes = {
            ".mp3": "audio/mpeg", ".m4a": "audio/mp4", ".opus": "audio/ogg",
            ".ogg": "audio/ogg", ".webm": "video/webm", ".mkv": "video/x-matroska", ".mp4": "video/mp4",
        }
        voyage_filename = voyage_safe_filename(voyage_data.get("title")) + voyage_ext
        voyage_headers = {"Content-Disposition": ("inline" if inline else "attachment") + "; filename*=UTF-8''" + __import__("urllib.parse", fromlist=["quote"]).quote(voyage_filename)}
        return FileResponse(
            str(voyage_path), media_type=voyage_mimes.get(voyage_ext, "application/octet-stream"),
            headers=voyage_headers, background=BackgroundTask(voyage_remove_file, str(voyage_path)),
        )
    except HTTPException:
        for voyage_item in VOYAGE_DOWNLOAD_DIR.glob(f"{voyage_id}.*"):
            voyage_remove_file(str(voyage_item))
        raise
    except Exception as voyage_error:
        for voyage_item in VOYAGE_DOWNLOAD_DIR.glob(f"{voyage_id}.*"):
            voyage_remove_file(str(voyage_item))
        try:
            voyage_fallback = voyage_trashcore_media_file(voyage_url, voyage_format)
            voyage_fallback_path = Path(voyage_fallback["path"])
            voyage_fallback_filename = voyage_safe_filename(voyage_fallback["title"]) + voyage_fallback["extension"]
            voyage_fallback_headers = {
                "Content-Disposition": ("inline" if inline else "attachment")
                + "; filename*=UTF-8''"
                + __import__("urllib.parse", fromlist=["quote"]).quote(voyage_fallback_filename)
            }
            return FileResponse(
                str(voyage_fallback_path),
                media_type=voyage_fallback["mime_type"],
                headers=voyage_fallback_headers,
                background=BackgroundTask(voyage_remove_file, str(voyage_fallback_path)),
            )
        except Exception as voyage_trashcore_error:
            raise HTTPException(status_code=502, detail={
                "message": voyage_youtube_error_message(voyage_error, "Media extraction"),
                "trashcore": str(voyage_trashcore_error)[:500],
            })
    finally:
        _voyage_download_slots.release()


def voyage_named_downloader(request: Request, url: str, media_format: str, response: str, quality: str, inline: bool = False):
    voyage_check_rate_limit(request)
    voyage_url = voyage_validate_youtube_url(url)
    if response.lower() in ("file", "media", "download"):
        return voyage_immediate_media(voyage_url, media_format, quality, inline)
    if response.lower() != "json":
        raise HTTPException(status_code=400, detail="response must be json or file.")
    voyage_base_url = str(request.base_url).rstrip("/")
    voyage_path = "/downloader/ytplay" if inline else ("/downloader/ytmp3" if media_format in ("mp3", "m4a", "opus") else "/downloader/ytmp4")
    voyage_params = f"url={__import__('urllib.parse', fromlist=['quote']).quote(voyage_url, safe='')}&response=file"
    if quality and quality != "best":
        voyage_params += f"&quality={quality}"
    voyage_media_url = f"{voyage_base_url}{voyage_path}?{voyage_params}"
    try:
        with yt_dlp.YoutubeDL({**voyage_ydl_base_options(), "skip_download": True}) as voyage_ydl:
            voyage_info = voyage_ydl.extract_info(voyage_url, download=False)
        return {
            "status": True, "result": voyage_clean_info(voyage_info),
            "format": media_format, "quality": quality,
            "playback_url" if inline else "download_url": voyage_media_url,
            "media_url": voyage_media_url,
            "response_modes": {"json": "Use response=json", "file": "Use response=file to receive the media file directly"},
        }
    except Exception as voyage_error:
        voyage_kind = "play" if inline else ("mp3" if media_format in ("mp3", "m4a", "opus") else "mp4")
        voyage_trashcore_errors = []
        for voyage_endpoint in TRASHCORE_ENDPOINTS[voyage_kind]:
            try:
                voyage_payload, _ = voyage_trashcore_call(voyage_endpoint, voyage_url)
                if not isinstance(voyage_payload, dict) or voyage_payload.get("status") is False:
                    raise RuntimeError("Provider did not return a successful JSON response.")
                voyage_obj = voyage_trashcore_result_object(voyage_payload)
                voyage_direct_url = voyage_trashcore_download_link(voyage_payload)
                if not voyage_direct_url:
                    raise RuntimeError("No direct media URL in provider response.")
                voyage_result_info = {
                    "id": voyage_obj.get("video_id") or voyage_obj.get("id"),
                    "title": voyage_obj.get("title"),
                    "url": voyage_obj.get("youtube_url") or voyage_url,
                    "thumbnail": voyage_obj.get("thumbnail"),
                    "duration": voyage_obj.get("duration"),
                    "duration_string": voyage_obj.get("duration_string"),
                    "uploader": voyage_obj.get("channel"),
                    "view_count": voyage_obj.get("views"),
                    "description": "",
                    "webpage_url": voyage_obj.get("youtube_url") or voyage_url,
                }
                return {
                    "status": True,
                    "result": voyage_clean_info(voyage_result_info),
                    "format": voyage_obj.get("format") or media_format,
                    "quality": quality,
                    "playback_url" if inline else "download_url": voyage_direct_url,
                    "media_url": voyage_direct_url,
                    "provider": "trashcore",
                    "source": voyage_obj.get("source"),
                    "response_modes": {"json": "Use response=json", "file": "Use response=file to receive the media file directly"},
                }
            except Exception as voyage_fallback_error:
                voyage_trashcore_errors.append(f"{voyage_endpoint}: {str(voyage_fallback_error)[:100]}")
        raise HTTPException(status_code=502, detail={
            "message": voyage_youtube_error_message(voyage_error, "Media information extraction"),
            "trashcore": " | ".join(voyage_trashcore_errors[-4:]),
        })


@voyage_app.get("/downloader/ytplay")
def voyage_ytplay(request: Request, url: str = Query(..., min_length=8, max_length=2048), response: str = Query("json"), quality: str = Query("best")):
    return voyage_named_downloader(request, url, "mp4", response, quality, inline=True)


@voyage_app.get("/downloader/ytmp3")
def voyage_ytmp3(request: Request, url: str = Query(..., min_length=8, max_length=2048), response: str = Query("json"), quality: str = Query("192")):
    return voyage_named_downloader(request, url, "mp3", response, quality)


@voyage_app.get("/downloader/ytmp4")
@voyage_app.get("/downloader/ytvideo")
def voyage_ytmp4(request: Request, url: str = Query(..., min_length=8, max_length=2048), response: str = Query("json"), quality: str = Query("best")):
    return voyage_named_downloader(request, url, "mp4", response, quality)


@voyage_app.get("/downloader/ytaudio")
def voyage_ytaudio(request: Request, url: str = Query(..., min_length=8, max_length=2048), response: str = Query("json"), quality: str = Query("192")):
    return voyage_named_downloader(request, url, "mp3", response, quality)


@voyage_app.get("/downloader/ytthumbnail")
def voyage_ytthumbnail(request: Request, url: str = Query(..., min_length=8, max_length=2048)):
    voyage_check_rate_limit(request)
    voyage_url = voyage_validate_youtube_url(url)
    try:
        with yt_dlp.YoutubeDL({**voyage_ydl_base_options(), "skip_download": True}) as voyage_ydl:
            voyage_data = voyage_ydl.extract_info(voyage_url, download=False)
        return {"status": True, "id": voyage_data.get("id"), "title": voyage_data.get("title"), "thumbnail": voyage_data.get("thumbnail")}
    except Exception as voyage_error:
        raise HTTPException(status_code=502, detail=voyage_youtube_error_message(voyage_error, "Thumbnail extraction"))


@voyage_app.post("/api/jobs")
def voyage_create_job(request: Request, payload: VoyageDownloadRequest, background_tasks: BackgroundTasks):
    voyage_check_rate_limit(request)
    voyage_url = voyage_validate_youtube_url(payload.url)
    voyage_prune_jobs()
    with _voyage_jobs_lock:
        voyage_active_count = sum(1 for item in _voyage_jobs.values() if item.get("status") in ("queued", "downloading", "processing"))
        if voyage_active_count >= VOYAGE_MAX_QUEUED_JOBS:
            raise HTTPException(status_code=503, detail="The download queue is busy. Try again shortly.")
    voyage_job_id = uuid.uuid4().hex[:16]
    with _voyage_jobs_lock:
        _voyage_jobs[voyage_job_id] = {
            "id": voyage_job_id, "status": "queued", "progress": 0,
            "format": payload.format, "created_at": time.time(),
            "expires_in_seconds": VOYAGE_JOB_TTL_SECONDS,
        }
    _voyage_analytics["downloads_started"] += 1
    background_tasks.add_task(voyage_download_worker, voyage_job_id, voyage_url, payload.format)
    voyage_base_url = str(request.base_url).rstrip("/")
    return {"status": True, "job_id": voyage_job_id,
            "status_url": f"{voyage_base_url}/api/jobs/{voyage_job_id}",
            "download_url": f"{voyage_base_url}/api/jobs/{voyage_job_id}/file",
            "message": "Download job queued."}

@voyage_app.get("/api/jobs/{job_id}")
def voyage_job_status(request: Request, job_id: str):
    voyage_check_rate_limit(request)
    voyage_prune_jobs()
    with _voyage_jobs_lock:
        voyage_job = _voyage_jobs.get(job_id)
        if not voyage_job:
            raise HTTPException(status_code=404, detail="Job not found or expired.")
        voyage_result = {key: value for key, value in voyage_job.items() if key != "file_path"}
    voyage_base_url = str(request.base_url).rstrip("/")
    voyage_result["status_url"] = f"{voyage_base_url}/api/jobs/{job_id}"
    voyage_result["download_url"] = f"{voyage_base_url}/api/jobs/{job_id}/file"
    return {"status": True, "job": voyage_result}

@voyage_app.get("/api/jobs/{job_id}/file")
def voyage_job_file(request: Request, job_id: str):
    voyage_check_rate_limit(request)
    voyage_prune_jobs()
    with _voyage_jobs_lock:
        voyage_job = _voyage_jobs.get(job_id)
        if not voyage_job or voyage_job.get("status") != "completed" or not voyage_job.get("file_path"):
            raise HTTPException(status_code=404, detail="Download is not ready or has expired.")
        voyage_path = voyage_job["file_path"]
        voyage_filename = voyage_job.get("filename", "voyage-media")
        voyage_mime = voyage_job.get("mime_type", "application/octet-stream")
    if not Path(voyage_path).exists():
        raise HTTPException(status_code=404, detail="Temporary download file has expired.")
    return FileResponse(voyage_path, media_type=voyage_mime, filename=voyage_filename)

@voyage_app.get("/api/queue")
def voyage_queue(request: Request):
    voyage_check_rate_limit(request)
    voyage_prune_jobs()
    with _voyage_jobs_lock:
        voyage_items = [{"id": item["id"], "status": item["status"], "format": item["format"], "created_at": item["created_at"]} for item in _voyage_jobs.values()]
    return {"status": True, "active": sum(1 for item in voyage_items if item["status"] in ("queued", "downloading", "processing")), "jobs": voyage_items[-100:]}

@voyage_app.get("/api/analytics")
def voyage_analytics(request: Request):
    voyage_check_rate_limit(request)
    return {"status": True, "developer": "Voyage", "version": VOYAGE_VERSION, "usage": dict(_voyage_analytics), "limits": {"requests_per_minute_per_instance": VOYAGE_RATE_MAX_REQUESTS, "authentication_required": False, "captcha_required": False}}

if VOYAGE_WEB_DIR.exists():
    voyage_app.mount("/assets", StaticFiles(directory=str(VOYAGE_WEB_DIR)), name="voyage-assets")

# Voyage YouTube Media API

FastAPI + yt-dlp YouTube extraction and media delivery service.

## Named downloader routes

All routes are hosted on the same deployment origin. The browser and API discover the public origin from the incoming request; no hard-coded Render/Vercel hostname is required.

- `GET /downloader/ytsearch?q=QUERY` — search YouTube
- `GET /downloader/ytinfo?url=YOUTUBE_URL` — video metadata
- `GET /downloader/ytformats?url=YOUTUBE_URL` — available formats
- `GET /downloader/ytplay?url=YOUTUBE_URL` — metadata plus an API-hosted playback URL
- `GET /downloader/ytmp3?url=YOUTUBE_URL` — MP3 download URL
- `GET /downloader/ytmp4?url=YOUTUBE_URL` — MP4 download URL
- `GET /downloader/ytvideo?url=YOUTUBE_URL` — MP4 download alias
- `GET /downloader/ytaudio?url=YOUTUBE_URL` — audio download alias
- `GET /downloader/ytthumbnail?url=YOUTUBE_URL` — thumbnail metadata
- `GET /downloader/ytsubtitle?url=YOUTUBE_URL` — subtitle language listing
- `GET /downloader/ytplaylist?url=PLAYLIST_URL` — playlist entries

Downloader routes return JSON by default. Add `response=file` to receive the actual media response from the deployed API. For example:

`/downloader/ytplay?url=YOUTUBE_URL&response=file`

Optional `quality` accepts a resolution such as `720` or `1080` for video, and a bitrate such as `128`, `192`, or `320` for MP3.

The JSON response contains `playback_url` for `ytplay` and `download_url` for download routes. These URLs use the deployment's own public origin. Media is extracted on demand and temporary files are removed after the response completes.

## Existing API routes

The original `/api/*` endpoints and background-job download workflow remain available. `/api` returns the live endpoint catalogue and detected base URL. `/docs` exposes the generated OpenAPI reference.

## Deployment

Deploy with the included Dockerfile or `render.yaml`. FFmpeg is installed in the Docker image and is required for audio conversion and merging separate video/audio streams.

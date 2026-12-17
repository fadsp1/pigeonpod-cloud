import os
import re
import time
import json
import sqlite3
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import format_datetime
from typing import Optional
from urllib.parse import quote

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel

DATA_DIR = os.environ.get("DATA_DIR", "./data")
os.makedirs(DATA_DIR, exist_ok=True)
DB_PATH = os.path.join(DATA_DIR, "pigeonpod.db")

UA_WEB = "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"
UA_VISIONOS = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Safari/605.1.15"
UA_VR = "com.google.android.apps.youtube.vr.oculus/1.60.19 (Linux; U; Android 12L; eureka-user Build/SQ3A.220605.009.A1) gzip"

app = FastAPI(title="PigeonPod Cloud")

_visitor_cache = {"vd": "", "ts": 0.0}
_stream_cache: dict[str, dict] = {}


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with get_db() as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS feeds (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                type TEXT NOT NULL,
                source_id TEXT NOT NULL UNIQUE,
                source_url TEXT,
                title TEXT NOT NULL,
                author TEXT,
                description TEXT,
                thumbnail_url TEXT,
                media_mode TEXT NOT NULL DEFAULT 'audio',
                created_at INTEGER NOT NULL,
                last_synced_at INTEGER NOT NULL
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS episodes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                feed_id INTEGER NOT NULL,
                video_id TEXT NOT NULL,
                title TEXT NOT NULL,
                description TEXT,
                thumbnail_url TEXT,
                published_at TEXT,
                duration_sec INTEGER DEFAULT 0,
                is_played INTEGER DEFAULT 0,
                UNIQUE(feed_id, video_id) ON CONFLICT IGNORE
            )
        """)


init_db()


# ---------------------------------------------------------------------------
# YouTube Extraction (VISIONOS + ANDROID_VR fallback)
# ---------------------------------------------------------------------------
async def get_visitor_data(client: httpx.AsyncClient) -> str:
    now = time.time()
    if _visitor_cache["vd"] and (now - _visitor_cache["ts"]) < 1200:
        return _visitor_cache["vd"]
    try:
        r = await client.get("https://www.youtube.com/sw.js_data", headers={"User-Agent": UA_WEB}, timeout=10)
        raw = r.text
        if raw.startswith(")]}'"):
            raw = raw[4:]
        data = json.loads(raw)
        vd = data[0][2][0][0][13]
        if vd:
            _visitor_cache["vd"] = vd
            _visitor_cache["ts"] = now
            return vd
    except Exception:
        pass
    return _visitor_cache["vd"]


async def call_innertube(client: httpx.AsyncClient, video_id: str, use_visionos: bool = True) -> dict:
    if use_visionos:
        vd = await get_visitor_data(client)
        ua = UA_VISIONOS
        client_obj = {
            "clientName": "VISIONOS",
            "clientVersion": "0.1",
            "deviceMake": "Apple",
            "deviceModel": "RealityDevice14,1",
            "osName": "visionOS",
            "osVersion": "1.3.21O771",
            "hl": "pt",
            "gl": "PT",
        }
        if vd:
            client_obj["visitorData"] = vd
        headers = {"Content-Type": "application/json", "User-Agent": ua}
        if vd:
            headers["X-Goog-Visitor-Id"] = vd
    else:
        ua = UA_VR
        client_obj = {
            "clientName": "ANDROID_VR",
            "clientVersion": "1.60.19",
            "deviceMake": "Oculus",
            "deviceModel": "Quest 3",
            "osName": "Android",
            "osVersion": "12L",
            "androidSdkVersion": 32,
            "hl": "pt",
            "gl": "PT",
        }
        headers = {"Content-Type": "application/json", "User-Agent": ua}

    body = {
        "context": {"client": client_obj},
        "videoId": video_id,
        "contentCheckOk": True,
        "racyCheckOk": True,
    }
    r = await client.post(
        "https://www.youtube.com/youtubei/v1/player?prettyPrint=false",
        json=body,
        headers=headers,
        timeout=15,
    )
    r.raise_for_status()
    return r.json()


COOKIES_PATH = os.path.join(DATA_DIR, "cookies.txt")


def get_cookies_file() -> Optional[str]:
    env_cookies = os.environ.get("YOUTUBE_COOKIES", "").strip()
    if env_cookies:
        try:
            with open(COOKIES_PATH, "w", encoding="utf-8") as f:
                f.write(env_cookies)
            return COOKIES_PATH
        except Exception:
            pass
    if os.path.exists(COOKIES_PATH) and os.path.getsize(COOKIES_PATH) > 20:
        return COOKIES_PATH
    return None


async def extract_via_ytdlp(video_id: str, is_video: bool) -> Optional[dict]:
    import asyncio
    fmt = "best[ext=mp4]/best" if is_video else "bestaudio[ext=m4a]/bestaudio[ext=webm]/bestaudio"
    cookies_file = get_cookies_file()
    clients_to_try = ["tv,web_safari,mweb,android_vr", "ios,android", "web"]
    for pc in clients_to_try:
        cmd = [
            "yt-dlp",
            "--no-playlist",
            "--no-warnings",
            "-j",
            "-f", fmt,
            "--extractor-args", f"youtube:player_client={pc}",
            f"https://www.youtube.com/watch?v={video_id}",
        ]
        if cookies_file:
            cmd.extend(["--cookies", cookies_file])
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=25)
            if proc.returncode == 0 and stdout:
                info = json.loads(stdout.decode("utf-8", "ignore").splitlines()[0])
                url = info.get("url")
                if url:
                    ext = info.get("ext", "m4a")
                    mime = "video/mp4" if is_video else ("audio/mp4" if ext == "m4a" else f"audio/{ext}")
                    clen = int(info.get("filesize") or info.get("filesize_approx") or 0)
                    ua = (info.get("http_headers") or {}).get("User-Agent", UA_WEB)
                    return {"url": url, "mime": mime, "clen": clen, "ua": ua, "ts": time.time()}
        except Exception:
            continue
    return None


async def extract_stream(video_id: str, is_video: bool) -> dict:
    key = f"{video_id}_{'video' if is_video else 'audio'}"
    cached = _stream_cache.get(key)
    if cached and (time.time() - cached["ts"]) < 1800:
        return cached

    async with httpx.AsyncClient(follow_redirects=True) as client:
        for use_visionos in (True, False):
            try:
                ua = UA_VISIONOS if use_visionos else UA_VR
                data = await call_innertube(client, video_id, use_visionos=use_visionos)
                if data.get("playabilityStatus", {}).get("status") != "OK":
                    continue
                sd = data.get("streamingData") or {}
                best = None
                if is_video:
                    fmts = [f for f in sd.get("formats", []) if f.get("url") and f.get("mimeType", "").startswith("video/mp4")]
                    if fmts:
                        f = max(fmts, key=lambda x: int(x.get("height", 0)))
                        best = {
                            "url": f["url"],
                            "mime": "video/mp4",
                            "clen": int(f.get("contentLength") or 0),
                            "ua": ua,
                            "ts": time.time(),
                        }
                else:
                    af = [f for f in sd.get("adaptiveFormats", []) if f.get("url") and f.get("mimeType", "").startswith("audio/mp4")]
                    if not af:
                        af = [f for f in sd.get("adaptiveFormats", []) if f.get("url") and f.get("mimeType", "").startswith("audio/")]
                    if af:
                        f = max(af, key=lambda x: int(x.get("bitrate", 0)))
                        best = {
                            "url": f["url"],
                            "mime": f["mimeType"].split(";")[0].strip(),
                            "clen": int(f.get("contentLength") or 0),
                            "ua": ua,
                            "ts": time.time(),
                        }

                if best:
                    probe_off = 2000000 if best["clen"] > 2200000 else 0
                    sep = "&" if "?" in best["url"] else "?"
                    pr = await client.get(
                        f"{best['url']}{sep}range={probe_off}-{probe_off + 1023}",
                        headers={"User-Agent": ua},
                        timeout=10,
                    )
                    if pr.status_code in (200, 206):
                        _stream_cache[key] = best
                        return best
            except Exception:
                continue

    # Fallback: yt-dlp (supports YOUTUBE_COOKIES env var or uploaded cookies.txt)
    yt_res = await extract_via_ytdlp(video_id, is_video)
    if yt_res:
        _stream_cache[key] = yt_res
        return yt_res

    raise HTTPException(
        status_code=502,
        detail=f"YouTube bloqueou o IP do servidor para {video_id}. Configura YOUTUBE_COOKIES no Render para desbloquear."
    )


def parse_atom_feed(xml_text: str) -> tuple[dict, list[dict]]:
    root = ET.fromstring(xml_text)
    ns = {
        "atom": "http://www.w3.org/2005/Atom",
        "yt": "http://www.youtube.com/xml/schemas/2015",
        "media": "http://search.yahoo.com/mrss/",
    }
    title = (root.findtext("atom:title", "", ns) or "").strip()
    author = (root.findtext("atom:author/atom:name", "", ns) or title).strip()
    episodes = []
    for entry in root.findall("atom:entry", ns):
        vid = (entry.findtext("yt:videoId", "", ns) or "").strip()
        if not vid:
            continue
        ep_title = (entry.findtext("atom:title", vid, ns) or vid).strip()
        pub = (entry.findtext("atom:published", "", ns) or "").strip()
        desc = (entry.findtext("media:group/media:description", "", ns) or "").strip()
        thumb_el = entry.find("media:group/media:thumbnail", ns)
        thumb = thumb_el.attrib.get("url") if thumb_el is not None else f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg"
        episodes.append({
            "video_id": vid,
            "title": ep_title,
            "description": desc,
            "thumbnail_url": thumb,
            "published_at": pub,
            "duration_sec": 0,
        })
    feed = {
        "title": title or "Podcast YouTube",
        "author": author,
        "description": "Feed de podcast gerado pelo PigeonPod Cloud.",
        "thumbnail_url": episodes[0]["thumbnail_url"] if episodes else "",
    }
    return feed, episodes


async def resolve_youtube_url(raw_input: str, media_mode: str = "audio") -> tuple[dict, list[dict]]:
    text = raw_input.strip()
    m_url = re.search(r"https?://\S+", text)
    if m_url:
        url = m_url.group(0)
    elif text.startswith("@"):
        url = f"https://www.youtube.com/{text}"
    else:
        url = f"https://www.youtube.com/{text}"

    async with httpx.AsyncClient(follow_redirects=True) as client:
        # 1. Playlist
        m_pl = re.search(r"[?&]list=([A-Za-z0-9_-]+)", url)
        if m_pl and ("/playlist" in url or m_pl.group(1).startswith(("PL", "OLAK"))):
            pl_id = m_pl.group(1)
            r = await client.get(f"https://www.youtube.com/feeds/videos.xml?playlist_id={pl_id}", headers={"User-Agent": UA_WEB}, timeout=15)
            r.raise_for_status()
            feed, eps = parse_atom_feed(r.text)
            feed.update({"type": "playlist", "source_id": pl_id, "source_url": url, "media_mode": media_mode})
            return feed, eps

        # 2. Single Video
        vid = None
        for pat in (r"youtu\.be/([A-Za-z0-9_-]{11})", r"[?&]v=([A-Za-z0-9_-]{11})", r"/shorts/([A-Za-z0-9_-]{11})", r"/live/([A-Za-z0-9_-]{11})"):
            mv = re.search(pat, url)
            if mv:
                vid = mv.group(1)
                break
        if vid:
            data = await call_innertube(client, vid, use_visionos=True)
            vd = data.get("videoDetails") or {}
            ep = {
                "video_id": vid,
                "title": vd.get("title", vid),
                "description": vd.get("shortDescription", ""),
                "thumbnail_url": f"https://i.ytimg.com/vi/{vid}/hqdefault.jpg",
                "published_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "duration_sec": int(vd.get("lengthSeconds") or 0),
            }
            feed = {
                "type": "singles",
                "source_id": "singles_feed",
                "source_url": "https://www.youtube.com",
                "title": "Vídeos Avulsos",
                "author": vd.get("author", "YouTube"),
                "description": "Vídeos avulsos do YouTube convertidos em podcast.",
                "thumbnail_url": ep["thumbnail_url"],
                "media_mode": media_mode,
            }
            return feed, [ep]

        # 3. Channel
        m_ch = re.search(r"/channel/(UC[A-Za-z0-9_-]{22})", url)
        ch_id = m_ch.group(1) if m_ch else None
        r_page = await client.get(url, headers={"User-Agent": UA_WEB, "Accept-Language": "pt-PT,pt;q=0.9"}, timeout=15)
        html = r_page.text
        if not ch_id:
            for pat in (r'"externalId":"(UC[A-Za-z0-9_-]{22})"', r'itemprop="identifier"\s+content="(UC[A-Za-z0-9_-]{22})"', r'"channelId":"(UC[A-Za-z0-9_-]{22})"'):
                mc = re.search(pat, html)
                if mc:
                    ch_id = mc.group(1)
                    break
        if not ch_id:
            raise HTTPException(status_code=400, detail="Não foi possível identificar o canal, playlist ou vídeo do YouTube.")

        m_img = re.search(r'<meta\s+property="og:image"\s+content="([^"]+)"', html)
        avatar = m_img.group(1) if m_img else ""

        r_xml = await client.get(f"https://www.youtube.com/feeds/videos.xml?channel_id={ch_id}", headers={"User-Agent": UA_WEB}, timeout=15)
        r_xml.raise_for_status()
        feed, eps = parse_atom_feed(r_xml.text)
        feed.update({
            "type": "channel",
            "source_id": ch_id,
            "source_url": url,
            "media_mode": media_mode,
            "thumbnail_url": avatar or feed["thumbnail_url"],
        })
        return feed, eps


async def sync_feed_by_row(feed_row: sqlite3.Row):
    if feed_row["type"] == "singles":
        return
    url = (
        f"https://www.youtube.com/feeds/videos.xml?channel_id={feed_row['source_id']}"
        if feed_row["type"] == "channel"
        else f"https://www.youtube.com/feeds/videos.xml?playlist_id={feed_row['source_id']}"
    )
    async with httpx.AsyncClient(follow_redirects=True) as client:
        r = await client.get(url, headers={"User-Agent": UA_WEB}, timeout=15)
        r.raise_for_status()
        _, eps = parse_atom_feed(r.text)
    with get_db() as db:
        for ep in eps:
            db.execute(
                """INSERT OR IGNORE INTO episodes (feed_id, video_id, title, description, thumbnail_url, published_at, duration_sec)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (feed_row["id"], ep["video_id"], ep["title"], ep["description"], ep["thumbnail_url"], ep["published_at"], ep["duration_sec"]),
            )
        db.execute("UPDATE feeds SET last_synced_at = ? WHERE id = ?", (int(time.time()), feed_row["id"]))


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def get_base_url(request: Request) -> str:
    proto = request.headers.get("x-forwarded-proto", request.url.scheme)
    host = request.headers.get("x-forwarded-host", request.headers.get("host", request.url.netloc))
    return f"{proto}://{host}"


def xml_esc(s: str) -> str:
    return (s or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;").replace("'", "&apos;")


def to_rfc2822(iso_str: str) -> str:
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
    except Exception:
        dt = datetime.now(timezone.utc)
    return format_datetime(dt.astimezone(timezone.utc))


# ---------------------------------------------------------------------------
# API & Podcast Endpoints
# ---------------------------------------------------------------------------
class AddFeedReq(BaseModel):
    url: str
    media_mode: str = "audio"


class MarkPlayedReq(BaseModel):
    episode_ids: list[int]
    is_played: bool = True


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/api/feeds")
async def list_feeds(request: Request):
    base = get_base_url(request)
    with get_db() as db:
        rows = db.execute("""
            SELECT f.*, (SELECT COUNT(*) FROM episodes e WHERE e.feed_id = f.id) AS ep_count
            FROM feeds f ORDER BY f.created_at DESC
        """).fetchall()
    return [
        {**dict(r), "rss_url": permanent_rss_url(base, r["type"], r["source_id"], r["media_mode"]) if r["type"] in ("channel", "playlist") else f"{base}/rss/{r['id']}.xml"}
        for r in rows
    ]


@app.post("/api/feeds")
async def add_feed(req: AddFeedReq, request: Request):
    feed, eps = await resolve_youtube_url(req.url, req.media_mode)
    now = int(time.time())
    with get_db() as db:
        existing = db.execute("SELECT id FROM feeds WHERE source_id = ?", (feed["source_id"],)).fetchone()
        if existing:
            feed_id = existing["id"]
            db.execute(
                "UPDATE feeds SET title=?, author=?, description=?, thumbnail_url=?, media_mode=?, last_synced_at=? WHERE id=?",
                (feed["title"], feed["author"], feed["description"], feed["thumbnail_url"], feed["media_mode"], now, feed_id),
            )
        else:
            cur = db.execute(
                """INSERT INTO feeds (type, source_id, source_url, title, author, description, thumbnail_url, media_mode, created_at, last_synced_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (feed["type"], feed["source_id"], feed["source_url"], feed["title"], feed["author"], feed["description"], feed["thumbnail_url"], feed["media_mode"], now, now),
            )
            feed_id = cur.lastrowid
        for ep in eps:
            db.execute(
                """INSERT OR IGNORE INTO episodes (feed_id, video_id, title, description, thumbnail_url, published_at, duration_sec)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (feed_id, ep["video_id"], ep["title"], ep["description"], ep["thumbnail_url"], ep["published_at"], ep["duration_sec"]),
            )
    base = get_base_url(request)
    rss_url = (
        permanent_rss_url(base, feed["type"], feed["source_id"], feed["media_mode"])
        if feed["type"] in ("channel", "playlist")
        else (permanent_rss_url(base, "video", eps[0]["video_id"], feed["media_mode"]) if eps else f"{base}/rss/{feed_id}.xml")
    )
    return {"id": feed_id, "title": feed["title"], "rss_url": rss_url, "episodes": len(eps)}


@app.get("/api/feeds/{feed_id}")
async def get_feed_detail(feed_id: int, request: Request):
    with get_db() as db:
        f = db.execute("SELECT * FROM feeds WHERE id = ?", (feed_id,)).fetchone()
        if not f:
            raise HTTPException(status_code=404, detail="Feed não encontrado")
        eps = db.execute("SELECT * FROM episodes WHERE feed_id = ? ORDER BY published_at DESC, id DESC", (feed_id,)).fetchall()
    base = get_base_url(request)
    rss_url = permanent_rss_url(base, f["type"], f["source_id"], f["media_mode"]) if f["type"] in ("channel", "playlist") else f"{base}/rss/{feed_id}.xml"
    return {
        "feed": {**dict(f), "rss_url": rss_url},
        "episodes": [dict(e) for e in eps],
    }


@app.post("/api/feeds/{feed_id}/sync")
async def sync_feed_endpoint(feed_id: int):
    with get_db() as db:
        f = db.execute("SELECT * FROM feeds WHERE id = ?", (feed_id,)).fetchone()
        if not f:
            raise HTTPException(status_code=404, detail="Feed não encontrado")
    await sync_feed_by_row(f)
    return {"ok": True}


@app.post("/api/feeds/{feed_id}/toggle-mode")
async def toggle_mode(feed_id: int):
    with get_db() as db:
        f = db.execute("SELECT media_mode FROM feeds WHERE id = ?", (feed_id,)).fetchone()
        if not f:
            raise HTTPException(status_code=404, detail="Feed não encontrado")
        new_mode = "audio" if f["media_mode"] == "video" else "video"
        db.execute("UPDATE feeds SET media_mode = ? WHERE id = ?", (new_mode, feed_id))
    return {"media_mode": new_mode}


@app.delete("/api/feeds/{feed_id}")
async def delete_feed(feed_id: int):
    with get_db() as db:
        db.execute("DELETE FROM episodes WHERE feed_id = ?", (feed_id,))
        db.execute("DELETE FROM feeds WHERE id = ?", (feed_id,))
    return {"ok": True}


@app.post("/api/episodes/played")
async def mark_episodes_played(req: MarkPlayedReq):
    if not req.episode_ids:
        return {"ok": True}
    with get_db() as db:
        q = ",".join("?" for _ in req.episode_ids)
        db.execute(f"UPDATE episodes SET is_played = ? WHERE id IN ({q})", [1 if req.is_played else 0, *req.episode_ids])
    return {"ok": True}


@app.get("/pigeonpod.opml")
@app.get("/opml.xml")
async def export_opml(request: Request):
    base = get_base_url(request)
    with get_db() as db:
        rows = db.execute("SELECT * FROM feeds ORDER BY created_at DESC").fetchall()
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<opml version="2.0">',
        '  <head><title>PigeonPod Assinaturas</title></head>',
        '  <body>',
    ]
    for f in rows:
        xml_url = f"{base}/rss/{f['id']}.xml"
        html_url = f["source_url"] or base
        lines.append(
            f'    <outline type="rss" text="{xml_esc(f["title"])}" title="{xml_esc(f["title"])}" '
            f'xmlUrl="{xml_esc(xml_url)}" htmlUrl="{xml_esc(html_url)}" />'
        )
    lines.extend(["  </body>", "</opml>"])
    return Response(
        content="\n".join(lines),
        media_type="text/x-opml; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="pigeonpod.opml"'},
    )


def permanent_rss_url(base: str, feed_type: str, source_id: str, media_mode: str = "audio") -> str:
    suffix = "?mode=video" if media_mode == "video" else ""
    if feed_type == "channel":
        return f"{base}/rss/channel/{source_id}.xml{suffix}"
    if feed_type == "playlist":
        return f"{base}/rss/playlist/{source_id}.xml{suffix}"
    return f"{base}/rss/video/{source_id}.xml{suffix}"


def build_rss_xml(title: str, author: str, description: str, source_url: str, thumbnail_url: str,
                  self_rss_url: str, base: str, episodes: list[dict], media_mode: str = "audio") -> str:
    is_video = media_mode == "video"
    ext = ".mp4" if is_video else ".m4a"
    mime = "video/mp4" if is_video else "audio/mp4"

    items = []
    for ep in episodes:
        media_url = f"{base}/media/{ep['video_id']}{ext}"
        dur_tag = f"\n      <itunes:duration>{ep['duration_sec']}</itunes:duration>" if ep.get("duration_sec") else ""
        img_tag = f'\n      <itunes:image href="{xml_esc(ep.get("thumbnail_url", ""))}" />' if ep.get("thumbnail_url") else ""
        items.append(f"""    <item>
      <title>{xml_esc(ep["title"])}</title>
      <link>https://www.youtube.com/watch?v={xml_esc(ep["video_id"])}</link>
      <guid isPermaLink="false">pigeonpod-{xml_esc(ep["video_id"])}</guid>
      <pubDate>{to_rfc2822(ep.get("published_at", ""))}</pubDate>
      <description>{xml_esc(ep.get("description", ""))}</description>
      <enclosure url="{xml_esc(media_url)}" length="10485760" type="{mime}" />{img_tag}{dur_tag}
    </item>""")

    cover_tags = ""
    if thumbnail_url:
        cover_tags = f"""    <itunes:image href="{xml_esc(thumbnail_url)}" />
    <image>
      <url>{xml_esc(thumbnail_url)}</url>
      <title>{xml_esc(title)}</title>
      <link>{xml_esc(base)}</link>
    </image>"""

    return f"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:itunes="http://www.itunes.com/dtds/podcast-1.0.dtd" xmlns:atom="http://www.w3.org/2005/Atom">
  <channel>
    <title>{xml_esc(title)}</title>
    <link>{xml_esc(source_url or base)}</link>
    <atom:link href="{xml_esc(self_rss_url)}" rel="self" type="application/rss+xml" />
    <description>{xml_esc(description)}</description>
    <language>pt-PT</language>
    <itunes:author>{xml_esc(author or title)}</itunes:author>
    <itunes:summary>{xml_esc(description)}</itunes:summary>
    <itunes:explicit>false</itunes:explicit>
{cover_tags}
{chr(10).join(items)}
  </channel>
</rss>
"""


@app.get("/rss/channel/{channel_id}.xml")
@app.head("/rss/channel/{channel_id}.xml")
async def serve_channel_rss(channel_id: str, request: Request, mode: str = "audio"):
    base = get_base_url(request)
    async with httpx.AsyncClient(follow_redirects=True) as client:
        r_xml = await client.get(f"https://www.youtube.com/feeds/videos.xml?channel_id={channel_id}", headers={"User-Agent": UA_WEB}, timeout=15)
        if r_xml.status_code != 200:
            raise HTTPException(status_code=404, detail="Canal YouTube não encontrado")
        feed, eps = parse_atom_feed(r_xml.text)
        avatar = feed["thumbnail_url"]
        try:
            r_page = await client.get(f"https://www.youtube.com/channel/{channel_id}", headers={"User-Agent": UA_WEB}, timeout=10)
            m_img = re.search(r'<meta\s+property="og:image"\s+content="([^"]+)"', r_page.text)
            if m_img:
                avatar = m_img.group(1)
        except Exception:
            pass
    self_url = permanent_rss_url(base, "channel", channel_id, mode)
    xml_out = build_rss_xml(feed["title"], feed["author"], feed["description"],
                            f"https://www.youtube.com/channel/{channel_id}", avatar, self_url, base, eps, mode)
    return Response(content=xml_out, media_type="application/rss+xml; charset=utf-8")


@app.get("/rss/playlist/{playlist_id}.xml")
@app.head("/rss/playlist/{playlist_id}.xml")
async def serve_playlist_rss(playlist_id: str, request: Request, mode: str = "audio"):
    base = get_base_url(request)
    async with httpx.AsyncClient(follow_redirects=True) as client:
        r_xml = await client.get(f"https://www.youtube.com/feeds/videos.xml?playlist_id={playlist_id}", headers={"User-Agent": UA_WEB}, timeout=15)
        if r_xml.status_code != 200:
            raise HTTPException(status_code=404, detail="Playlist YouTube não encontrada")
        feed, eps = parse_atom_feed(r_xml.text)
    self_url = permanent_rss_url(base, "playlist", playlist_id, mode)
    xml_out = build_rss_xml(feed["title"], feed["author"], feed["description"],
                            f"https://www.youtube.com/playlist?list={playlist_id}", feed["thumbnail_url"], self_url, base, eps, mode)
    return Response(content=xml_out, media_type="application/rss+xml; charset=utf-8")


@app.get("/rss/video/{video_id}.xml")
@app.head("/rss/video/{video_id}.xml")
async def serve_video_rss(video_id: str, request: Request, mode: str = "audio"):
    base = get_base_url(request)
    async with httpx.AsyncClient(follow_redirects=True) as client:
        data = await call_innertube(client, video_id, use_visionos=True)
    vd = data.get("videoDetails") or {}
    thumb = f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg"
    ep = {
        "video_id": video_id,
        "title": vd.get("title", video_id),
        "description": vd.get("shortDescription", ""),
        "thumbnail_url": thumb,
        "published_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "duration_sec": int(vd.get("lengthSeconds") or 0),
    }
    self_url = permanent_rss_url(base, "video", video_id, mode)
    xml_out = build_rss_xml(ep["title"], vd.get("author", "YouTube"), ep["description"],
                            f"https://www.youtube.com/watch?v={video_id}", thumb, self_url, base, [ep], mode)
    return Response(content=xml_out, media_type="application/rss+xml; charset=utf-8")


@app.get("/rss/{feed_id}.xml")
@app.head("/rss/{feed_id}.xml")
async def serve_rss(feed_id: int, request: Request):
    with get_db() as db:
        f = db.execute("SELECT * FROM feeds WHERE id = ?", (feed_id,)).fetchone()
    if not f:
        raise HTTPException(status_code=404, detail="Feed não encontrado")

    if f["type"] != "singles" and (time.time() - f["last_synced_at"]) > 300:
        try:
            await sync_feed_by_row(f)
        except Exception:
            pass

    with get_db() as db:
        f = db.execute("SELECT * FROM feeds WHERE id = ?", (feed_id,)).fetchone()
        eps = db.execute("SELECT * FROM episodes WHERE feed_id = ? ORDER BY published_at DESC, id DESC", (feed_id,)).fetchall()

    base = get_base_url(request)
    xml_out = build_rss_xml(
        f["title"], f["author"], f["description"], f["source_url"] or base,
        f["thumbnail_url"], f"{base}/rss/{feed_id}.xml", base, [dict(e) for e in eps], f["media_mode"]
    )
    return Response(content=xml_out, media_type="application/rss+xml; charset=utf-8")


@app.head("/media/{filename}")
async def head_media(filename: str):
    is_video = filename.endswith(".mp4")
    vid = filename.replace(".m4a", "").replace(".mp4", "")
    info = await extract_stream(vid, is_video)
    headers = {
        "Content-Type": info["mime"],
        "Content-Disposition": f'inline; filename="{filename}"',
        "Accept-Ranges": "bytes",
    }
    if info["clen"] > 0:
        headers["Content-Length"] = str(info["clen"])
    return Response(status_code=200, headers=headers)


@app.get("/media/{filename}")
async def get_media(filename: str, request: Request):
    is_video = filename.endswith(".mp4")
    vid = filename.replace(".m4a", "").replace(".mp4", "")
    info = await extract_stream(vid, is_video)
    total = info["clen"]
    range_hdr = request.headers.get("range")

    start, end = 0, (total - 1 if total > 0 else 0)
    partial = False
    if total > 0 and range_hdr and range_hdr.startswith("bytes="):
        partial = True
        spec = range_hdr[6:].split(",")[0].strip()
        p0, p1 = spec.split("-", 1)
        if p0:
            start = int(p0)
        if p1:
            end = min(int(p1), total - 1)

    content_len = (end - start + 1) if total > 0 else None
    headers = {
        "Content-Type": info["mime"],
        "Content-Disposition": f'inline; filename="{filename}"',
        "Accept-Ranges": "bytes",
    }
    if content_len is not None:
        headers["Content-Length"] = str(content_len)
    if partial and total > 0:
        headers["Content-Range"] = f"bytes {start}-{end}/{total}"

    async def stream_chunks():
        chunk_size = 524288
        sep = "&" if "?" in info["url"] else "?"
        async with httpx.AsyncClient(follow_redirects=True, timeout=25) as client:
            if total > 0:
                pos = start
                while pos <= end:
                    c_end = min(pos + chunk_size - 1, end)
                    async with client.stream(
                        "GET",
                        f"{info['url']}{sep}range={pos}-{c_end}",
                        headers={"User-Agent": info["ua"]},
                    ) as resp:
                        resp.raise_for_status()
                        async for data in resp.aiter_bytes(32768):
                            yield data
                    pos = c_end + 1
            else:
                async with client.stream("GET", info["url"], headers={"User-Agent": info["ua"]}) as resp:
                    resp.raise_for_status()
                    async for data in resp.aiter_bytes(32768):
                        yield data

    return StreamingResponse(
        stream_chunks(),
        status_code=206 if partial else 200,
        headers=headers,
        media_type=info["mime"],
    )


# ---------------------------------------------------------------------------
# Dark PigeonPod Web UI / PWA
# ---------------------------------------------------------------------------
HTML_UI = """<!doctype html>
<html lang="pt">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover" />
<meta name="theme-color" content="#121212" />
<title>PigeonPod Cloud</title>
<style>
  :root { --bg:#121212; --surf:#1e1e1e; --elev:#2a2a2a; --bd:#333; --blue:#3b82f6; --green:#22c55e; --red:#ef4444; --txt:#f3f4f6; --mut:#9ca3af; }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--bg); color:var(--txt); font-family:system-ui,-apple-system,sans-serif; padding-bottom:80px; }
  header { display:flex; align-items:center; justify-content:space-between; padding:14px 16px; border-bottom:1px solid var(--bd); position:sticky; top:0; background:var(--bg); z-index:10; }
  .brand { font-size:20px; font-weight:700; display:flex; align-items:center; gap:8px; }
  .pill { background:var(--elev); border:1px solid var(--bd); border-radius:999px; padding:6px 12px; font-size:12px; color:var(--txt); cursor:pointer; text-decoration:none; }
  .btn { background:var(--blue); color:#fff; border:none; border-radius:10px; padding:9px 14px; font-weight:600; cursor:pointer; font-size:13px; }
  .btn-sec { background:var(--elev); color:var(--txt); border:1px solid var(--bd); border-radius:10px; padding:9px 12px; cursor:pointer; font-size:13px; text-decoration:none; display:inline-flex; align-items:center; justify-content:center; }
  .wrap { max-width:760px; margin:0 auto; padding:14px; }
  .sec-head { display:flex; align-items:center; justify-content:space-between; gap:8px; margin-bottom:12px; }
  .grid { display:grid; grid-template-columns:repeat(2,1fr); gap:12px; }
  .card { background:var(--surf); border:1px solid var(--bd); border-radius:14px; padding:10px; cursor:pointer; }
  .card img { width:100%; aspect-ratio:1/1; object-fit:cover; border-radius:10px; background:var(--elev); }
  .card h3 { margin:8px 0 4px; font-size:14px; display:-webkit-box; -webkit-line-clamp:2; -webkit-box-orient:vertical; overflow:hidden; }
  .meta { font-size:12px; color:var(--mut); }
  .ep { display:flex; align-items:center; gap:10px; background:var(--surf); border:1px solid var(--bd); border-radius:12px; padding:10px; margin-bottom:8px; }
  .ep.played { opacity:.55; }
  .thumb-box { position:relative; width:84px; height:54px; flex-shrink:0; cursor:pointer; }
  .thumb-box img { width:100%; height:100%; object-fit:cover; border-radius:8px; }
  .thumb-check { position:absolute; inset:0; background:rgba(37,99,235,.82); color:#fff; font-size:24px; font-weight:700; display:none; align-items:center; justify-content:center; border-radius:8px; }
  .thumb-box.sel .thumb-check { display:flex; }
  .ep-info { flex:1; min-width:0; }
  .ep-title { font-size:13px; font-weight:600; display:-webkit-box; -webkit-line-clamp:2; -webkit-box-orient:vertical; overflow:hidden; }
  .rss-box { background:var(--bg); border:1px solid var(--bd); border-radius:10px; padding:8px 10px; font-size:12px; color:#60a5fa; word-break:break-all; margin:10px 0; }
  .row { display:flex; gap:8px; flex-wrap:wrap; }
  .fab { position:fixed; right:20px; bottom:20px; width:56px; height:56px; border-radius:50%; background:var(--blue); color:#fff; border:none; font-size:28px; box-shadow:0 6px 20px rgba(0,0,0,.5); cursor:pointer; }
  .modal { position:fixed; inset:0; background:rgba(0,0,0,.7); display:none; align-items:center; justify-content:center; padding:16px; z-index:50; }
  .modal.open { display:flex; }
  .modal-card { width:100%; max-width:440px; background:var(--surf); border:1px solid var(--bd); border-radius:16px; padding:18px; }
  input[type=text] { width:100%; padding:11px; border-radius:10px; border:1px solid var(--bd); background:var(--bg); color:var(--txt); font-size:14px; margin:10px 0; }
  audio, video { width:100%; margin-top:10px; border-radius:10px; }
</style>
</head>
<body>
<header>
  <div class="brand">🐦 PigeonPod Cloud</div>
  <div class="row">
    <a class="pill" href="/pigeonpod.opml">⬆ OPML</a>
    <span class="pill" style="color:var(--green)">● HTTPS</span>
  </div>
</header>

<div class="wrap" id="viewHome">
  <div class="sec-head">
    <h2 style="margin:0">Assinaturas</h2>
  </div>
  <div class="grid" id="feedsGrid"></div>
</div>

<div class="wrap" id="viewDetail" style="display:none">
  <div class="sec-head">
    <button class="btn-sec" onclick="showHome()">← Voltar</button>
    <div class="row" id="detailNormalActions">
      <button class="btn-sec" id="btnMode" onclick="toggleMode()"></button>
      <button class="btn-sec" onclick="syncCurrent()">↻</button>
      <button class="btn-sec" style="color:var(--red)" onclick="deleteCurrent()">🗑</button>
    </div>
    <button class="btn" id="btnConfirm" style="display:none" onclick="confirmPlayed()">✓ Confirmar</button>
  </div>

  <div class="card" style="cursor:default;margin-bottom:14px">
    <div style="display:flex;gap:12px;align-items:center">
      <img id="dCover" style="width:64px;height:64px;aspect-ratio:1/1" />
      <div>
        <div id="dTitle" style="font-weight:700;font-size:17px"></div>
        <div id="dMeta" class="meta"></div>
      </div>
    </div>
    <div class="rss-box" id="dRss"></div>
    <div class="row">
      <button class="btn" onclick="copyRss()">📋 Copiar RSS</button>
      <a class="btn-sec" id="btnPocketCasts" target="_blank">🔴 Pocket Casts</a>
      <a class="btn-sec" id="btnPodcastAddict">🎙 Podcast Addict</a>
    </div>
    <div id="playerWrap"></div>
  </div>

  <div class="sec-head">
    <strong id="epHeader">Por ouvir</strong>
    <div class="row">
      <button class="pill" onclick="toggleSelectAll()">☑ Todos</button>
      <button class="pill" id="btnHidePlayed" onclick="toggleHidePlayed()">Ouvidos ocultos</button>
    </div>
  </div>
  <div id="epList"></div>
</div>

<button class="fab" onclick="openAdd()">+</button>

<div class="modal" id="addModal">
  <div class="modal-card">
    <h3 style="margin:0 0 6px">Nova Assinatura YouTube</h3>
    <div class="meta">Cole o link de um canal (@canal), playlist ou vídeo do YouTube:</div>
    <input type="text" id="ytUrl" placeholder="https://youtube.com/@canal" />
    <div class="row" style="margin:8px 0 14px">
      <label><input type="radio" name="mm" value="audio" checked /> 🎧 Áudio (M4A)</label>
      <label><input type="radio" name="mm" value="video" /> 🎬 Vídeo (MP4)</label>
    </div>
    <div class="row" style="justify-content:flex-end">
      <button class="btn-sec" onclick="closeAdd()">Cancelar</button>
      <button class="btn" id="btnAddSubmit" onclick="submitAdd()">Adicionar</button>
    </div>
  </div>
</div>

<script>
let currentFeed = null, currentEps = [], selected = new Set(), hidePlayed = true;

async function loadHome() {
  const res = await fetch('/api/feeds');
  const feeds = await res.json();
  const g = document.getElementById('feedsGrid');
  g.innerHTML = feeds.length ? feeds.map(f => `
    <div class="card" onclick="openFeed(${f.id})">
      <img src="${f.thumbnail_url || ''}" />
      <h3>${esc(f.title)}</h3>
      <div class="meta">${f.media_mode==='video'?'🎬 Vídeo':'🎧 Áudio'} • ${f.ep_count} ep.</div>
    </div>
  `).join('') : '<div class="meta" style="grid-column:1/-1;text-align:center;padding:40px">Nenhuma assinatura ainda. Toca em + para começar.</div>';
}

function showHome() {
  document.getElementById('viewDetail').style.display = 'none';
  document.getElementById('viewHome').style.display = 'block';
  document.getElementById('playerWrap').innerHTML = '';
  loadHome();
}

async function openFeed(id) {
  selected.clear();
  const res = await fetch('/api/feeds/' + id);
  const data = await res.json();
  currentFeed = data.feed;
  currentEps = data.episodes;
  document.getElementById('viewHome').style.display = 'none';
  document.getElementById('viewDetail').style.display = 'block';
  renderDetail();
}

function renderDetail() {
  const f = currentFeed;
  document.getElementById('dCover').src = f.thumbnail_url || '';
  document.getElementById('dTitle').textContent = f.title;
  document.getElementById('dMeta').textContent = (f.media_mode==='video'?'🎬 Vídeo':'🎧 Áudio') + ' • ' + currentEps.length + ' episódios';
  document.getElementById('dRss').textContent = f.rss_url;
  document.getElementById('btnMode').textContent = f.media_mode==='video'?'🎬 Vídeo':'🎧 Áudio';
  const stripped = f.rss_url.replace(/^https?:\\/\\//, '');
  document.getElementById('btnPocketCasts').href = 'pktc://subscribe/' + stripped;
  document.getElementById('btnPodcastAddict').href = 'podcastaddict://' + stripped;

  const playedCount = currentEps.filter(e => e.is_played).length;
  const visible = hidePlayed ? currentEps.filter(e => !e.is_played) : currentEps;
  document.getElementById('epHeader').textContent = (hidePlayed ? 'Por ouvir (' : 'Episódios (') + visible.length + ')';
  document.getElementById('btnHidePlayed').textContent = hidePlayed ? (playedCount ? `Mostrar ouvidos (${playedCount})` : 'Ouvidos ocultos') : 'Ocultar ouvidos';

  const hasSel = selected.size > 0;
  document.getElementById('btnConfirm').style.display = hasSel ? 'inline-block' : 'none';
  document.getElementById('btnConfirm').textContent = `✓ Confirmar (${selected.size})`;
  document.getElementById('detailNormalActions').style.display = hasSel ? 'none' : 'flex';

  const ext = f.media_mode === 'video' ? '.mp4' : '.m4a';
  document.getElementById('epList').innerHTML = visible.map(e => `
    <div class="ep ${e.is_played?'played':''}">
      <div class="thumb-box ${selected.has(e.id)?'sel':''}" onclick="toggleSel(${e.id})">
        <img src="${e.thumbnail_url || ''}" />
        <div class="thumb-check">✓</div>
      </div>
      <div class="ep-info">
        <div class="ep-title">${esc(e.title)}</div>
        <div class="meta">${(e.published_at||'').slice(0,10)}${e.is_played?' • Ouvido':''}</div>
      </div>
      <button class="btn" onclick="playEp('${e.video_id}','${ext}')">▶</button>
    </div>
  `).join('');
}

function toggleSel(id) {
  if (selected.has(id)) selected.delete(id); else selected.add(id);
  renderDetail();
}
function toggleSelectAll() {
  const visible = hidePlayed ? currentEps.filter(e => !e.is_played) : currentEps;
  if (selected.size === visible.length) selected.clear();
  else { selected.clear(); visible.forEach(e => selected.add(e.id)); }
  renderDetail();
}
function toggleHidePlayed() { hidePlayed = !hidePlayed; selected.clear(); renderDetail(); }
async function confirmPlayed() {
  const ids = Array.from(selected);
  const allPlayed = ids.every(id => (currentEps.find(e => e.id === id) || {}).is_played);
  await fetch('/api/episodes/played', {
    method: 'POST', headers: {'Content-Type':'application/json'},
    body: JSON.stringify({episode_ids: ids, is_played: !allPlayed})
  });
  await openFeed(currentFeed.id);
}
function playEp(vid, ext) {
  const tag = ext === '.mp4' ? 'video' : 'audio';
  document.getElementById('playerWrap').innerHTML = `<${tag} controls autoplay src="/media/${vid}${ext}"></${tag}>`;
}
function copyRss() {
  navigator.clipboard.writeText(currentFeed.rss_url);
  alert('Link RSS copiado! Cole no Pocket Casts (Pesquisar > colar URL) ou noutra app.');
}
async function syncCurrent() { await fetch(`/api/feeds/${currentFeed.id}/sync`, {method:'POST'}); await openFeed(currentFeed.id); }
async function toggleMode() { await fetch(`/api/feeds/${currentFeed.id}/toggle-mode`, {method:'POST'}); await openFeed(currentFeed.id); }
async function deleteCurrent() { if(confirm('Remover este podcast?')) { await fetch(`/api/feeds/${currentFeed.id}`, {method:'DELETE'}); showHome(); } }
function openAdd() { document.getElementById('addModal').classList.add('open'); }
function closeAdd() { document.getElementById('addModal').classList.remove('open'); }
async function submitAdd() {
  const url = document.getElementById('ytUrl').value.trim();
  if (!url) return;
  const mode = document.querySelector('input[name=mm]:checked').value;
  const btn = document.getElementById('btnAddSubmit');
  btn.textContent = 'A adicionar...'; btn.disabled = true;
  try {
    const r = await fetch('/api/feeds', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({url, media_mode:mode})});
    const d = await r.json();
    if (!r.ok) throw new Error(d.detail || 'Erro');
    document.getElementById('ytUrl').value = '';
    closeAdd();
    openFeed(d.id);
  } catch(e) { alert('Erro: ' + e.message); }
  finally { btn.textContent = 'Adicionar'; btn.disabled = false; }
}
function esc(s) { return (s||'').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
loadHome();
</script>
</body>
</html>"""


@app.get("/", response_class=HTMLResponse)
async def home():
    return HTMLResponse(HTML_UI)

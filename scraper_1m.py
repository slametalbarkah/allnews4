"""Scraper Gabungan Skala 1.000.000+ Artikel (RSS + Non-RSS + HTTP 304 Cache + PostgreSQL/SQLite).

Menggabungkan ide terbaik dari:
- staticfeed       : ThreadPoolExecutor + HTTP Conditional Caching (ETag / Last-Modified -> 304) + smart URL dedup
- hitem/aggregator : GitHub Actions cron + unified feed workflow
- trafilatura      : Non-RSS discovery (sitemap.xml / HTML links) + clean full-text extraction
- FeedHQ/FreshRSS  : PostgreSQL backend (skala 1.000.000+ baris) dengan fallback SQLite lokal

Cara pakai:
  1. Mode 1 Juta+ Artikel (PostgreSQL / Supabase / Neon / Railway):
     export DATABASE_URL="postgresql://user:pass@host:5432/dbname"
     python scraper_1m.py

  2. Mode Lokal (SQLite fallback tanpa DATABASE_URL):
     python scraper_1m.py
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
import os
import re
import sqlite3
import threading
import time
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse
import xml.etree.ElementTree as ET

import feedparser
import requests
from bs4 import BeautifulSoup

try:
    import trafilatura
    HAS_TRAFILATURA = True
except ImportError:
    HAS_TRAFILATURA = False

try:
    import psycopg2
    from psycopg2.pool import ThreadedConnectionPool
    HAS_PSYCOPG2 = True
except ImportError:
    HAS_PSYCOPG2 = False


# ===================== KONFIGURASI =====================
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
USE_PG = bool(DATABASE_URL) and HAS_PSYCOPG2

SQLITE_PATH = os.environ.get("DB_PATH", "articles_1m.sqlite")
RSS_LIST_FILE = os.environ.get("RSS_LIST_FILE", "rss_list.txt")
NON_RSS_FILE = os.environ.get("NON_RSS_FILE", "non_rss_sites.txt")
CACHE_FILE = os.environ.get("FEED_CACHE_FILE", "feed_cache.json")
CHECKPOINT_FILE = os.environ.get("CHECKPOINT_FILE", "checkpoint_1m.json")
DEAD_LOG_FILE = os.environ.get("DEAD_LOG_FILE", "dead_feeds.log")

BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "400"))
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "12"))
MAX_ENTRIES_PER_FEED = int(os.environ.get("MAX_ENTRIES_PER_FEED", "15"))
MAX_RUNTIME_MINUTES = int(os.environ.get("MAX_RUNTIME_MINUTES", "20"))
HTTP_TIMEOUT = int(os.environ.get("HTTP_TIMEOUT", "12"))

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; Portal1MBot/1.0; +https://github.com)"
}

TRACKING_PARAMS = {
    "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
    "fbclid", "gclid", "mc_cid", "mc_eid", "ref", "source", "oc",
}

CACHE_LOCK = threading.Lock()
DB_LOCK = threading.Lock()
HTTP_CACHE = {}
CACHE_STATS = {"hits_304": 0, "fetched_200": 0, "new_articles": 0, "duplicates": 0}
PG_POOL = None


# ===================== UTILITAS URL, HASH & SLUG =====================
def normalize_url(url: str) -> str:
    """Bersihkan parameter tracking (ala staticfeed) agar deduplikasi lebih akurat."""
    if not url or not url.startswith(("http://", "https://")):
        return ""
    try:
        parsed = urlparse(url.strip())
        query = [
            (k, v) for k, v in parse_qsl(parsed.query, keep_blank_values=True)
            if k.lower() not in TRACKING_PARAMS
        ]
        path = parsed.path.rstrip("/") or "/"
        return urlunparse((
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            path,
            "",
            urlencode(query, doseq=True),
            "",
        ))
    except Exception:
        return url.strip()


def compute_hash(text: str) -> str:
    clean = re.sub(r"\s+", " ", (text or "").strip().lower())
    return hashlib.sha256(clean.encode("utf-8")).hexdigest()


def make_slug(title: str, link: str) -> str:
    base = re.sub(r"[^a-z0-9]+", "-", (title or "article").lower()).strip("-")[:80] or "article"
    suffix = hashlib.md5(link.encode("utf-8")).hexdigest()[:8]
    return f"{base}-{suffix}"


def parse_pub_date(raw_date: str) -> datetime:
    if not raw_date:
        return datetime.now(timezone.utc)
    try:
        dt = parsedate_to_datetime(raw_date)
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        pass
    try:
        dt = datetime.fromisoformat(str(raw_date).replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return datetime.now(timezone.utc)


def clean_html_text(raw: str) -> str:
    if not raw:
        return ""
    return BeautifulSoup(raw, "html.parser").get_text(separator="\n", strip=True)


# ===================== CACHE & CHECKPOINT =====================
def load_json(path: str, default):
    try:
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
    except Exception:
        pass
    return default


def save_json_atomic(path: str, data):
    try:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception:
        pass


def log_dead(url: str, reason: str):
    try:
        with DB_LOCK:
            with open(DEAD_LOG_FILE, "a", encoding="utf-8") as f:
                f.write(f"{datetime.now(timezone.utc).isoformat()} | {url} | {reason}\n")
    except Exception:
        pass


# ===================== DATABASE (POSTGRES / SQLITE) =====================
def init_db():
    global PG_POOL
    if USE_PG:
        PG_POOL = ThreadedConnectionPool(minconn=1, maxconn=max(4, MAX_WORKERS + 2), dsn=DATABASE_URL)
        schema_path = os.path.join(os.path.dirname(__file__) or ".", "schema_1m.sql")
        if os.path.exists(schema_path):
            conn = PG_POOL.getconn()
            try:
                with open(schema_path, "r", encoding="utf-8") as f:
                    sql = f.read()
                with conn.cursor() as cur:
                    cur.execute(sql)
                conn.commit()
            finally:
                PG_POOL.putconn(conn)
        print("[*] Storage Mode : PostgreSQL / Supabase (siap 1.000.000+ artikel)")
    else:
        conn = sqlite3.connect(SQLITE_PATH, timeout=30)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS articles (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                link TEXT UNIQUE,
                slug TEXT UNIQUE,
                title TEXT,
                content TEXT,
                summary TEXT,
                image_url TEXT,
                category TEXT,
                source_name TEXT,
                content_hash TEXT UNIQUE,
                word_count INTEGER,
                published_at TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_articles_pub ON articles (published_at DESC, id DESC)")
        conn.commit()
        conn.close()
        print(f"[*] Storage Mode : SQLite Lokal ({SQLITE_PATH}) — isi DATABASE_URL untuk skala 1M+")


def insert_article(article: dict) -> bool:
    """Kembalikan True jika artikel baru tersimpan, False jika duplikat."""
    link = normalize_url(article["link"])
    if not link:
        return False
    title = (article.get("title") or "Untitled").strip()[:300]
    content = (article.get("content") or "").strip()
    if len(content) < 120:
        return False
    summary = (article.get("summary") or content[:320]).strip()
    image_url = (article.get("image_url") or "").strip()
    category = (article.get("category") or "General").strip()[:60]
    source_name = (article.get("source_name") or urlparse(link).netloc).strip()[:120]
    content_hash = compute_hash(content)
    word_count = len(content.split())
    slug = make_slug(title, link)
    pub_dt = parse_pub_date(article.get("published_at", ""))

    if USE_PG:
        conn = PG_POOL.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO articles
                        (link, slug, title, content, summary, image_url, category, source_name, content_hash, word_count, published_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT DO NOTHING
                    """,
                    (link, slug, title, content, summary, image_url, category, source_name, content_hash, word_count, pub_dt),
                )
                inserted = cur.rowcount > 0
            conn.commit()
            return inserted
        except Exception:
            conn.rollback()
            return False
        finally:
            PG_POOL.putconn(conn)
    else:
        with DB_LOCK:
            conn = sqlite3.connect(SQLITE_PATH, timeout=30)
            try:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO articles
                        (link, slug, title, content, summary, image_url, category, source_name, content_hash, word_count, published_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    (link, slug, title, content, summary, image_url, category, source_name, content_hash, word_count, pub_dt.isoformat()),
                )
                conn.commit()
                return cur.rowcount > 0
            finally:
                conn.close()


# ===================== EKSTRAKSI ARTIKEL (TRAFILATURA + BS4) =====================
def extract_full_article(url: str) -> dict | None:
    if HAS_TRAFILATURA:
        try:
            html_raw = trafilatura.fetch_url(url)
            if html_raw:
                doc = trafilatura.bare_extraction(
                    html_raw, include_comments=False, include_tables=False, with_metadata=True
                )
                if doc and getattr(doc, "text", None) and len(doc.text.strip()) >= 180:
                    return {
                        "title": (doc.title or "").strip(),
                        "content": doc.text.strip(),
                        "image_url": (doc.image or "").strip(),
                        "published_at": str(doc.date or ""),
                        "source_name": (doc.sitename or urlparse(url).netloc).strip(),
                    }
        except Exception:
            pass

    try:
        r = requests.get(url, headers=HEADERS, timeout=HTTP_TIMEOUT)
        if r.status_code != 200 or not r.text:
            return None
        soup = BeautifulSoup(r.text, "html.parser")
        og_img = soup.find("meta", property="og:image")
        paragraphs = [p.get_text(" ", strip=True) for p in soup.find_all("p")]
        body = "\n\n".join(p for p in paragraphs if len(p) > 40)
        if len(body) < 180:
            return None
        title = soup.title.get_text(strip=True) if soup.title else ""
        return {
            "title": title,
            "content": body,
            "image_url": og_img.get("content", "").strip() if og_img else "",
            "published_at": "",
            "source_name": urlparse(url).netloc,
        }
    except Exception:
        return None


# ===================== MODE 1: RSS DENGAN HTTP 304 CACHE =====================
def process_rss_feed(feed_url: str, deadline: float):
    if time.monotonic() >= deadline:
        return
    try:
        req_headers = dict(HEADERS)
        with CACHE_LOCK:
            cached = HTTP_CACHE.get(feed_url) or {}
        if cached.get("etag"):
            req_headers["If-None-Match"] = cached["etag"]
        if cached.get("last_modified"):
            req_headers["If-Modified-Since"] = cached["last_modified"]

        resp = requests.get(feed_url, headers=req_headers, timeout=HTTP_TIMEOUT)
        if resp.status_code == 304:
            with CACHE_LOCK:
                CACHE_STATS["hits_304"] += 1
            return
        if resp.status_code != 200 or not resp.content:
            log_dead(feed_url, f"HTTP {resp.status_code}")
            return

        with CACHE_LOCK:
            CACHE_STATS["fetched_200"] += 1
            if resp.headers.get("ETag") or resp.headers.get("Last-Modified"):
                HTTP_CACHE[feed_url] = {
                    "etag": resp.headers.get("ETag") or cached.get("etag", ""),
                    "last_modified": resp.headers.get("Last-Modified") or cached.get("last_modified", ""),
                }

        parsed = feedparser.parse(resp.content)
        feed_title = getattr(parsed.feed, "title", "") or urlparse(feed_url).netloc
        for entry in (parsed.entries or [])[:MAX_ENTRIES_PER_FEED]:
            if time.monotonic() >= deadline:
                break
            link = normalize_url(entry.get("link", ""))
            if not link:
                continue
            title = (entry.get("title") or "").strip()
            rss_body = clean_html_text(entry.get("summary") or entry.get("description") or "")
            pub_date = entry.get("published") or entry.get("updated") or ""

            art = {
                "link": link,
                "title": title,
                "content": rss_body,
                "summary": rss_body[:320],
                "published_at": pub_date,
                "source_name": feed_title,
                "category": "News",
            }
            if len(rss_body) < 350 and "news.google.com" not in link:
                full = extract_full_article(link)
                if full:
                    art["content"] = full["content"]
                    art["image_url"] = full["image_url"]
                    art["title"] = art["title"] or full["title"]
                    art["published_at"] = art["published_at"] or full["published_at"]

            ok = insert_article(art)
            with CACHE_LOCK:
                if ok:
                    CACHE_STATS["new_articles"] += 1
                else:
                    CACHE_STATS["duplicates"] += 1
    except Exception as err:
        log_dead(feed_url, str(err))


# ===================== MODE 2: NON-RSS (SITEMAP -> HTML) =====================
def discover_non_rss_links(site_url: str, max_links: int = 20) -> list[str]:
    base = site_url.rstrip("/")
    found, seen = [], set()
    for sm in (f"{base}/news-sitemap.xml", f"{base}/sitemap_news.xml", f"{base}/sitemap.xml"):
        try:
            r = requests.get(sm, headers=HEADERS, timeout=HTTP_TIMEOUT)
            if r.status_code != 200 or not r.content:
                continue
            root = ET.fromstring(r.content)
            for el in root.iter():
                if el.tag.endswith("loc") and el.text:
                    u = normalize_url(el.text)
                    if u and u not in seen and not u.lower().endswith((".jpg", ".png", ".webp", ".xml", ".gz")):
                        seen.add(u)
                        found.append(u)
                    if len(found) >= max_links:
                        return found
            if found:
                return found
        except Exception:
            continue

    domain = urlparse(site_url).netloc
    try:
        r = requests.get(site_url, headers=HEADERS, timeout=HTTP_TIMEOUT)
        if r.status_code == 200 and r.text:
            soup = BeautifulSoup(r.text, "html.parser")
            for a in soup.select("article a[href], h2 a[href], h3 a[href]"):
                u = normalize_url(urljoin(site_url, a.get("href", "")))
                p = urlparse(u)
                if u and p.netloc == domain and len(p.path.strip("/")) >= 12 and u not in seen:
                    seen.add(u)
                    found.append(u)
                    if len(found) >= max_links:
                        break
    except Exception:
        pass
    return found


def process_non_rss_site(site_url: str, deadline: float):
    if time.monotonic() >= deadline:
        return
    links = discover_non_rss_links(site_url, max_links=MAX_ENTRIES_PER_FEED)
    for link in links:
        if time.monotonic() >= deadline:
            break
        full = extract_full_article(link)
        if not full:
            continue
        full["link"] = link
        full["category"] = "Web"
        ok = insert_article(full)
        with CACHE_LOCK:
            if ok:
                CACHE_STATS["new_articles"] += 1
            else:
                CACHE_STATS["duplicates"] += 1


# ===================== MAIN RUNNER =====================
def load_url_file(path: str) -> list[str]:
    if not os.path.exists(path):
        return []
    urls, seen = [], set()
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            u = line.strip()
            if not u or u.startswith("#"):
                continue
            nu = normalize_url(u)
            if nu and nu not in seen:
                seen.add(nu)
                urls.append(nu)
    return urls


def main():
    global HTTP_CACHE
    init_db()
    HTTP_CACHE = load_json(CACHE_FILE, {})
    cp = load_json(CHECKPOINT_FILE, {"rss_idx": 0})
    deadline = time.monotonic() + max(60, MAX_RUNTIME_MINUTES * 60)

    rss_urls = load_url_file(RSS_LIST_FILE)
    non_rss_urls = load_url_file(NON_RSS_FILE)

    start_idx = int(cp.get("rss_idx", 0))
    if start_idx >= len(rss_urls):
        start_idx = 0
    batch_rss = rss_urls[start_idx : start_idx + BATCH_SIZE]

    print(f"[*] RSS Total: {len(rss_urls)} | Batch: {start_idx + 1}-{start_idx + len(batch_rss)}")
    print(f"[*] Non-RSS Sites: {len(non_rss_urls)} | Trafilatura: {HAS_TRAFILATURA}")

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futures = [ex.submit(process_rss_feed, u, deadline) for u in batch_rss]
        futures += [ex.submit(process_non_rss_site, u, deadline) for u in non_rss_urls]
        for _ in as_completed(futures):
            pass

    next_idx = start_idx + len(batch_rss)
    if next_idx >= len(rss_urls):
        next_idx = 0
    save_json_atomic(CHECKPOINT_FILE, {"rss_idx": next_idx})
    save_json_atomic(CACHE_FILE, HTTP_CACHE)

    print("=" * 48)
    print(f"[SELESAI] Baru: {CACHE_STATS['new_articles']} | Duplikat: {CACHE_STATS['duplicates']}")
    print(f"[CACHE]   HTTP 200: {CACHE_STATS['fetched_200']} | HTTP 304 hit: {CACHE_STATS['hits_304']}")
    print("=" * 48)

    if USE_PG and PG_POOL:
        PG_POOL.closeall()


if __name__ == "__main__":
    main()

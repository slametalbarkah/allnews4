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


# ===================== 1. URL & DOMAIN UTILITIES (24) =====================
def is_https_url(url: str) -> bool:
    return str(url or "").strip().lower().startswith("https://")

def is_http_or_https(url: str) -> bool:
    return str(url or "").strip().lower().startswith(("http://", "https://"))

def get_url_domain(url: str) -> str:
    try:
        return urlparse(url).netloc.lower()
    except Exception:
        return ""

def strip_www_prefix(domain: str) -> str:
    return re.sub(r"^www\.", "", str(domain or "").strip().lower())

def get_url_path(url: str) -> str:
    try:
        return urlparse(url).path or "/"
    except Exception:
        return "/"

def get_url_scheme(url: str) -> str:
    try:
        return urlparse(url).scheme.lower()
    except Exception:
        return ""

def get_url_extension(url: str) -> str:
    path = get_url_path(url).lower()
    return os.path.splitext(path)[1]

def is_image_url(url: str) -> bool:
    return get_url_extension(url) in {".jpg", ".jpeg", ".png", ".webp", ".gif", ".avif", ".svg"}

def is_xml_url(url: str) -> bool:
    return get_url_extension(url) in {".xml", ".rss", ".atom"}

def is_archive_url(url: str) -> bool:
    return get_url_extension(url) in {".zip", ".gz", ".tar", ".pdf"}

def is_google_news_url(url: str) -> bool:
    return "news.google.com" in get_url_domain(url)

def is_youtube_url(url: str) -> bool:
    dom = strip_www_prefix(get_url_domain(url))
    return dom in {"youtube.com", "youtu.be", "m.youtube.com"}

def is_social_url(url: str) -> bool:
    dom = strip_www_prefix(get_url_domain(url))
    return any(dom.endswith(s) for s in ("facebook.com", "twitter.com", "x.com", "instagram.com", "tiktok.com"))

def get_query_dict(url: str) -> dict:
    try:
        return dict(parse_qsl(urlparse(url).query, keep_blank_values=True))
    except Exception:
        return {}

def has_query_param(url: str, key: str) -> bool:
    return key in get_query_dict(url)

def remove_url_fragment(url: str) -> str:
    try:
        p = urlparse(url)
        return urlunparse((p.scheme, p.netloc, p.path, p.params, p.query, ""))
    except Exception:
        return url

def ensure_trailing_slash(url: str) -> str:
    return url if str(url).endswith("/") else str(url) + "/"

def remove_trailing_slash(url: str) -> str:
    return str(url).rstrip("/")

def build_full_url(base_url: str, relative_path: str) -> str:
    return urljoin(str(base_url or ""), str(relative_path or ""))

def is_same_domain(url_a: str, url_b: str) -> bool:
    return strip_www_prefix(get_url_domain(url_a)) == strip_www_prefix(get_url_domain(url_b))

def get_url_depth(url: str) -> int:
    return len([seg for seg in get_url_path(url).split("/") if seg])

def get_last_path_segment(url: str) -> str:
    segs = [seg for seg in get_url_path(url).split("/") if seg]
    return segs[-1] if segs else ""

def mask_url_credentials(url: str) -> str:
    return re.sub(r"://([^:@]+):([^@]+)@", r"://***:***@", str(url or ""))

def count_unique_domains(urls: list) -> int:
    return len({strip_www_prefix(get_url_domain(u)) for u in urls if u})


# ===================== 2. TEXT CLEANING & NORMALIZATION (24) =====================
def collapse_whitespace(text: str) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip()

def strip_control_chars(text: str) -> str:
    return re.sub(r"[\x00-\x1f\x7f]", "", str(text or ""))

def remove_urls_from_text(text: str) -> str:
    return re.sub(r"https?://\S+", "", str(text or "")).strip()

def remove_emails_from_text(text: str) -> str:
    return re.sub(r"[\w.+-]+@[\w-]+\.[\w.-]+", "", str(text or "")).strip()

def remove_hashtags(text: str) -> str:
    return re.sub(r"#\w+", "", str(text or "")).strip()

def remove_mentions(text: str) -> str:
    return re.sub(r"@\w+", "", str(text or "")).strip()

def truncate_words(text: str, max_words: int = 40) -> str:
    words = collapse_whitespace(text).split()
    return " ".join(words[:max_words]) + ("..." if len(words) > max_words else "")

def truncate_chars(text: str, max_chars: int = 200) -> str:
    s = collapse_whitespace(text)
    return s if len(s) <= max_chars else s[: max_chars - 3].rstrip() + "..."

def count_words(text: str) -> int:
    return len(re.findall(r"\b\w+\b", str(text or "")))

def count_sentences(text: str) -> int:
    parts = re.split(r"[.!?]+", str(text or "").strip())
    return len([p for p in parts if p.strip()])

def count_paragraphs(text: str) -> int:
    return len([p for p in str(text or "").splitlines() if p.strip()])

def estimate_reading_minutes(text: str, wpm: int = 200) -> int:
    return max(1, (count_words(text) + wpm - 1) // max(1, wpm))

def extract_first_sentence(text: str) -> str:
    m = re.match(r"(.+?[.!?])(?:\s|$)", collapse_whitespace(text))
    return m.group(1) if m else truncate_chars(text, 180)

def normalize_quotes(text: str) -> str:
    return str(text or "").replace("“", '"').replace("”", '"').replace("‘", "'").replace("’", "'")

def normalize_dashes(text: str) -> str:
    return str(text or "").replace("—", "-").replace("–", "-")

def strip_trailing_source_tag(title: str) -> str:
    return re.sub(r"\s+[-|]\s+[^-|]{2,40}$", "", str(title or "")).strip()

def title_case_safe(text: str) -> str:
    s = collapse_whitespace(text)
    return s.title() if s.islower() or s.isupper() else s

def remove_punctuation(text: str) -> str:
    return re.sub(r"[^\w\s]", "", str(text or ""))

def extract_alphanumeric_only(text: str) -> str:
    return re.sub(r"[^a-zA-Z0-9]+", " ", str(text or "")).strip()

def to_ascii_safe(text: str) -> str:
    return str(text or "").encode("ascii", "ignore").decode("ascii")

def is_mostly_ascii(text: str, min_ratio: float = 0.85) -> bool:
    s = str(text or "")
    if not s:
        return True
    ascii_cnt = sum(1 for c in s if ord(c) < 128)
    return (ascii_cnt / len(s)) >= min_ratio

def strip_boilerplate_lines(text: str) -> str:
    bad = ("read more", "subscribe now", "click here", "all rights reserved", "cookie policy")
    lines = [ln for ln in str(text or "").splitlines() if not any(b in ln.lower() for b in bad)]
    return "\n".join(lines).strip()

def deduplicate_paragraphs(text: str) -> str:
    seen, out = set(), []
    for ln in str(text or "").splitlines():
        k = collapse_whitespace(ln).lower()
        if k and k not in seen:
            seen.add(k)
            out.append(ln.strip())
    return "\n".join(out)

def compute_text_checksum_md5(text: str) -> str:
    return hashlib.md5(collapse_whitespace(text).lower().encode("utf-8")).hexdigest()


# ===================== 3. DATE, TIME & FRESHNESS HELPERS (20) =====================
def utc_now() -> datetime:
    return datetime.now(timezone.utc)

def utc_now_iso() -> str:
    return utc_now().isoformat()

def utc_today_str() -> str:
    return utc_now().strftime("%Y-%m-%d")

def format_sitemap_lastmod(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d") if isinstance(dt, datetime) else utc_today_str()

def format_rss_pubdate(dt: datetime) -> str:
    return dt.strftime("%a, %d %b %Y %H:%M:%S +0000") if isinstance(dt, datetime) else utc_now().strftime("%a, %d %b %Y %H:%M:%S +0000")

def hours_since(dt: datetime) -> float:
    if not isinstance(dt, datetime):
        return 0.0
    base = dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return max(0.0, (utc_now() - base).total_seconds() / 3600.0)

def days_since(dt: datetime) -> int:
    return int(hours_since(dt) // 24)

def is_within_hours(dt: datetime, max_hours: int = 24) -> bool:
    return max_hours <= 0 or hours_since(dt) <= max_hours

def is_within_days(dt: datetime, max_days: int = 7) -> bool:
    return max_days <= 0 or days_since(dt) <= max_days

def is_published_today_utc(dt: datetime) -> bool:
    return format_sitemap_lastmod(dt) == utc_today_str()

def unix_timestamp_now() -> int:
    return int(time.time())

def unix_to_iso_utc(ts: float) -> str:
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).isoformat()

def parse_year_from_date_str(val: str) -> int:
    m = re.search(r"(19|20)\d{2}", str(val or ""))
    return int(m.group(0)) if m else utc_now().year

def format_duration_seconds(seconds: float) -> str:
    s = int(max(0, seconds))
    m, sec = divmod(s, 60)
    h, m = divmod(m, 60)
    return f"{h:02d}:{m:02d}:{sec:02d}"

def calculate_elapsed_sec(start_mono: float) -> float:
    return max(0.0, time.monotonic() - float(start_mono))

def remaining_budget_sec(deadline_mono: float) -> float:
    return max(0.0, float(deadline_mono) - time.monotonic())

def is_deadline_passed(deadline_mono: float) -> bool:
    return time.monotonic() >= float(deadline_mono)

def make_deadline_from_minutes(minutes: int) -> float:
    return time.monotonic() + max(1, int(minutes)) * 60

def weekday_name_utc() -> str:
    return utc_now().strftime("%A")

def quarter_of_year(dt: datetime) -> int:
    m = dt.month if isinstance(dt, datetime) else utc_now().month
    return (m - 1) // 3 + 1


# ===================== 4. SEO, CATEGORY & METADATA HELPERS (24) =====================
def build_meta_description(content: str, max_len: int = 155) -> str:
    return truncate_chars(strip_boilerplate_lines(content), max_len)

def build_canonical_url(base_url: str, slug: str) -> str:
    return f"{str(base_url).rstrip('/')}/article/{str(slug).strip('/')}"

def build_category_url(base_url: str, category: str) -> str:
    cat = re.sub(r"[^a-z0-9]+", "-", str(category or "general").lower()).strip("-") or "general"
    return f"{str(base_url).rstrip('/')}/?category={cat}"

def extract_top_keywords(text: str, limit: int = 8) -> list:
    stop = {"the", "and", "for", "that", "with", "this", "from", "are", "was", "have", "has", "not", "but", "you", "your", "into", "about", "after", "over", "more", "than", "will", "new"}
    words = [w.lower() for w in re.findall(r"\b[a-zA-Z]{4,}\b", str(text or ""))]
    freq = {}
    for w in words:
        if w not in stop:
            freq[w] = freq.get(w, 0) + 1
    return [k for k, _ in sorted(freq.items(), key=lambda x: x[1], reverse=True)[:limit]]

def classify_category_simple(title: str, content: str = "") -> str:
    blob = f"{title} {content[:400]}".lower()
    mapping = {
        "Sports": ("football", "soccer", "league", "match", "goal", "coach", "club", "fifa", "uefa"),
        "Nature": ("wildlife", "forest", "ocean", "climate", "species", "reef", "river", "mountain", "biodiversity"),
        "Science": ("research", "study", "scientist", "nasa", "physics", "biology", "genome", "planet"),
        "Tech": ("software", "python", "github", "ai", "cyber", "cloud", "database", "chip"),
        "Finance": ("market", "stock", "bank", "inflation", "economy", "crypto", "bond"),
        "Health": ("vaccine", "hospital", "medical", "virus", "disease", "diet", "health"),
    }
    for cat, kws in mapping.items():
        if any(kw in blob for kw in kws):
            return cat
    return "General"

def sanitize_category_name(name: str) -> str:
    cleaned = collapse_whitespace(re.sub(r"[^a-zA-Z0-9 &/-]", "", str(name or "")))
    return cleaned[:60] if cleaned else "General"

def build_robots_txt(base_url: str) -> str:
    return f"User-agent: *\nAllow: /\nSitemap: {str(base_url).rstrip('/')}/sitemap.xml\n"

def escape_xml_text(text: str) -> str:
    s = str(text or "")
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;").replace("'", "&apos;")

def build_sitemap_url_entry(loc: str, lastmod: str = "") -> str:
    lm = f"<lastmod>{escape_xml_text(lastmod)}</lastmod>" if lastmod else ""
    return f"  <url><loc>{escape_xml_text(loc)}</loc>{lm}</url>"

def build_sitemap_index_entry(loc: str) -> str:
    return f"  <sitemap><loc>{escape_xml_text(loc)}</loc></sitemap>"

def calculate_sitemap_shards(total_urls: int, per_shard: int = 50000) -> int:
    return max(1, (max(0, int(total_urls)) + max(1, int(per_shard)) - 1) // max(1, int(per_shard)))

def is_valid_slug(slug: str) -> bool:
    return bool(re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", str(slug or "")))

def build_og_meta_tags(title: str, description: str, url: str, image: str = "") -> dict:
    tags = {"og:title": title, "og:description": description, "og:url": url, "og:type": "article"}
    if image:
        tags["og:image"] = image
    return tags

def build_news_article_jsonld(title: str, url: str, date_iso: str, source: str = "", image: str = "") -> dict:
    data = {
        "@context": "https://schema.org",
        "@type": "NewsArticle",
        "headline": title,
        "mainEntityOfPage": url,
        "datePublished": date_iso,
        "publisher": {"@type": "Organization", "name": source or "News Portal"},
    }
    if image:
        data["image"] = [image]
    return data

def compute_title_token_set(title: str) -> set:
    return {w.lower() for w in re.findall(r"\b[a-zA-Z0-9]{3,}\b", str(title or ""))}

def compute_jaccard_similarity(title_a: str, title_b: str) -> float:
    sa, sb = compute_title_token_set(title_a), compute_title_token_set(title_b)
    if not sa or not sb:
        return 0.0
    return len(sa & sb) / len(sa | sb)

def is_near_duplicate_title(title_a: str, title_b: str, threshold: float = 0.8) -> bool:
    return compute_jaccard_similarity(title_a, title_b) >= threshold

def score_article_quality(title: str, content: str, image_url: str = "") -> int:
    score = 0
    if len(str(title or "")) >= 20:
        score += 20
    wc = count_words(content)
    score += min(50, wc // 10)
    if is_image_url(image_url):
        score += 15
    if count_paragraphs(content) >= 3:
        score += 15
    return min(100, score)

def has_minimum_content_length(content: str, min_chars: int = 120) -> bool:
    return len(str(content or "").strip()) >= min_chars

def is_spammy_title(title: str) -> bool:
    t = str(title or "")
    return len(t) < 8 or t.count("!") >= 4 or (t.isupper() and len(t) > 25)

def build_rss_item_xml(title: str, link: str, summary: str, category: str = "General", pub_date: str = "") -> str:
    return (
        f"  <item><title>{escape_xml_text(title)}</title>"
        f"<link>{escape_xml_text(link)}</link>"
        f"<guid>{escape_xml_text(link)}</guid>"
        f"<category>{escape_xml_text(category)}</category>"
        f"<pubDate>{escape_xml_text(pub_date)}</pubDate>"
        f"<description>{escape_xml_text(truncate_chars(summary, 320))}</description></item>"
    )

def format_breadcrumb_text(category: str, title: str) -> str:
    return f"Home > {sanitize_category_name(category)} > {truncate_chars(title, 60)}"

def extract_source_label_from_url(url: str) -> str:
    dom = strip_www_prefix(get_url_domain(url))
    return dom.split(".")[0].capitalize() if dom else "Source"

def estimate_storage_mb(num_articles: int, avg_kb: float = 4.5) -> float:
    return round((max(0, int(num_articles)) * float(avg_kb)) / 1024.0, 2)


# ===================== 5. HTML & XML PARSING HELPERS (22) =====================
def parse_soup_safe(html_text: str):
    try:
        return BeautifulSoup(str(html_text or ""), "html.parser")
    except Exception:
        return None

def extract_html_title(soup) -> str:
    if not soup:
        return ""
    og = soup.find("meta", property="og:title")
    if og and og.get("content"):
        return collapse_whitespace(og["content"])
    return collapse_whitespace(soup.title.get_text()) if soup.title else ""

def extract_meta_content(soup, prop_name: str) -> str:
    if not soup:
        return ""
    tag = soup.find("meta", property=prop_name) or soup.find("meta", attrs={"name": prop_name})
    return str(tag.get("content", "")).strip() if tag else ""

def extract_og_image_url(soup) -> str:
    return extract_meta_content(soup, "og:image") or extract_meta_content(soup, "twitter:image")

def extract_og_description(soup) -> str:
    return extract_meta_content(soup, "og:description") or extract_meta_content(soup, "description")

def extract_canonical_link(soup) -> str:
    if not soup:
        return ""
    tag = soup.find("link", rel="canonical")
    return str(tag.get("href", "")).strip() if tag else ""

def extract_rss_alternate_links(soup, base_url: str = "") -> list:
    if not soup:
        return []
    out = []
    for lk in soup.find_all("link", rel="alternate"):
        typ = str(lk.get("type", "")).lower()
        if "rss" in typ or "atom" in typ:
            href = str(lk.get("href", "")).strip()
            if href:
                out.append(build_full_url(base_url, href) if base_url else href)
    return out

def extract_all_paragraph_texts(soup, min_len: int = 30) -> list:
    if not soup:
        return []
    return [p.get_text(" ", strip=True) for p in soup.find_all("p") if len(p.get_text(" ", strip=True)) >= min_len]

def extract_all_heading_texts(soup) -> list:
    if not soup:
        return []
    return [h.get_text(" ", strip=True) for h in soup.find_all(["h1", "h2", "h3"]) if h.get_text(strip=True)]

def extract_image_urls_from_soup(soup, base_url: str = "", limit: int = 10) -> list:
    if not soup:
        return []
    urls = []
    for img in soup.find_all("img", src=True):
        u = build_full_url(base_url, img["src"]) if base_url else img["src"]
        if is_http_or_https(u) and u not in urls:
            urls.append(u)
        if len(urls) >= limit:
            break
    return urls

def strip_script_and_style_tags(soup):
    if not soup:
        return None
    for tag in soup(["script", "style", "noscript", "iframe"]):
        tag.decompose()
    return soup

def detect_html_language(soup) -> str:
    if not soup or not soup.html:
        return ""
    return str(soup.html.get("lang", "")).strip().lower()

def parse_xml_safe(content: bytes):
    try:
        return ET.fromstring(content)
    except Exception:
        return None

def extract_xml_loc_urls(xml_bytes: bytes, limit: int = 100) -> list:
    root = parse_xml_safe(xml_bytes)
    if root is None:
        return []
    out = []
    for el in root.iter():
        if el.tag.endswith("loc") and el.text:
            u = el.text.strip()
            if is_http_or_https(u):
                out.append(u)
            if len(out) >= limit:
                break
    return out

def is_sitemap_index_xml(xml_bytes: bytes) -> bool:
    root = parse_xml_safe(xml_bytes)
    return root is not None and root.tag.endswith("sitemapindex")

def is_urlset_xml(xml_bytes: bytes) -> bool:
    root = parse_xml_safe(xml_bytes)
    return root is not None and root.tag.endswith("urlset")

def extract_rss_entry_categories(entry) -> list:
    tags = getattr(entry, "tags", None) or []
    return [str(t.get("term", "")).strip() for t in tags if isinstance(t, dict) and t.get("term")]

def extract_rss_entry_author(entry) -> str:
    return str(entry.get("author") or "").strip()

def extract_rss_entry_image(entry) -> str:
    media = entry.get("media_content") or entry.get("media_thumbnail") or []
    if isinstance(media, list) and media and isinstance(media[0], dict):
        return str(media[0].get("url", "")).strip()
    return ""

def has_paywall_indicator(html_text: str) -> bool:
    low = str(html_text or "").lower()
    markers = ("subscribe to continue", "metered paywall", "sign in to read", "members only")
    return any(m in low for m in markers)

def has_cloudflare_challenge(html_text: str) -> bool:
    low = str(html_text or "").lower()
    return "cf-browser-verification" in low or "just a moment..." in low

def count_internal_links(soup, domain: str) -> int:
    if not soup:
        return 0
    d = strip_www_prefix(domain)
    return sum(1 for a in soup.find_all("a", href=True) if strip_www_prefix(get_url_domain(a["href"])) == d)


# ===================== 6. HTTP, CACHING & RESILIENCE HELPERS (20) =====================
def build_conditional_headers(base_headers: dict, etag: str = "", last_modified: str = "") -> dict:
    h = dict(base_headers or {})
    if etag:
        h["If-None-Match"] = etag
    if last_modified:
        h["If-Modified-Since"] = last_modified
    return h

def is_http_ok(status_code: int) -> bool:
    return int(status_code) == 200

def is_http_not_modified(status_code: int) -> bool:
    return int(status_code) == 304

def is_http_rate_limited(status_code: int) -> bool:
    return int(status_code) == 429

def is_http_server_error(status_code: int) -> bool:
    return 500 <= int(status_code) < 600

def is_http_redirect(status_code: int) -> bool:
    return 300 <= int(status_code) < 400

def is_retryable_status(status_code: int) -> bool:
    return int(status_code) in {408, 425, 429, 500, 502, 503, 504}

def compute_backoff_seconds(attempt: int, base: float = 1.0, cap: float = 30.0) -> float:
    return min(cap, base * (2 ** max(0, int(attempt))))

def extract_etag_from_headers(headers: dict) -> str:
    return str((headers or {}).get("ETag") or (headers or {}).get("etag") or "").strip()

def extract_last_modified_from_headers(headers: dict) -> str:
    return str((headers or {}).get("Last-Modified") or (headers or {}).get("last-modified") or "").strip()

def extract_content_type(headers: dict) -> str:
    return str((headers or {}).get("Content-Type") or (headers or {}).get("content-type") or "").lower()

def is_xml_or_rss_content_type(headers: dict) -> bool:
    ct = extract_content_type(headers)
    return any(x in ct for x in ("xml", "rss", "atom"))

def is_html_content_type(headers: dict) -> bool:
    return "text/html" in extract_content_type(headers)

def get_cache_entry_count(cache_dict: dict) -> int:
    return len(cache_dict) if isinstance(cache_dict, dict) else 0

def prune_cache_dict(cache_dict: dict, max_entries: int = 20000) -> dict:
    if not isinstance(cache_dict, dict) or len(cache_dict) <= max_entries:
        return cache_dict
    keys = list(cache_dict.keys())[-max_entries:]
    return {k: cache_dict[k] for k in keys}

def calc_cache_hit_ratio(hits_304: int, fetched_200: int) -> float:
    total = max(0, int(hits_304)) + max(0, int(fetched_200))
    return round((hits_304 / total) * 100.0, 2) if total > 0 else 0.0

def rotate_user_agent(index: int) -> str:
    agents = [
        "Mozilla/5.0 (compatible; Portal1MBot/1.0)",
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/126.0 Safari/537.36",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Firefox/128.0",
    ]
    return agents[int(index) % len(agents)]

def is_response_size_safe(content_bytes: bytes, max_mb: float = 10.0) -> bool:
    return len(content_bytes or b"") <= max_mb * 1024 * 1024

def format_http_status_summary(hits_304: int, fetched_200: int) -> str:
    ratio = calc_cache_hit_ratio(hits_304, fetched_200)
    return f"200={fetched_200}, 304={hits_304} ({ratio}% saved)"

def build_robots_url(site_url: str) -> str:
    p = urlparse(site_url)
    return f"{p.scheme or 'https'}://{p.netloc}/robots.txt"


# ===================== 7. DATABASE, BATCH & CHECKPOINT HELPERS (25) =====================
def calc_offset(page: int, per_page: int = 50) -> int:
    return max(0, (max(1, int(page)) - 1) * max(1, int(per_page)))

def calc_total_pages(total_items: int, per_page: int = 50) -> int:
    return max(1, (max(0, int(total_items)) + max(1, int(per_page)) - 1) // max(1, int(per_page)))

def chunk_list(items: list, size: int = 50) -> list:
    sz = max(1, int(size))
    return [items[i : i + sz] for i in range(0, len(items), sz)]

def compute_next_checkpoint(start_idx: int, batch_len: int, total_items: int) -> int:
    if total_items <= 0:
        return 0
    nxt = int(start_idx) + int(batch_len)
    return 0 if nxt >= total_items else nxt

def calc_progress_percent(current_idx: int, total_items: int) -> float:
    if total_items <= 0:
        return 100.0
    return round(min(100.0, (max(0, int(current_idx)) / int(total_items)) * 100.0), 2)

def is_postgres_dsn(dsn: str) -> bool:
    s = str(dsn or "").strip().lower()
    return s.startswith(("postgres://", "postgresql://"))

def mask_dsn_password(dsn: str) -> str:
    return re.sub(r"://([^:@]+):([^@]+)@", r"://\1:***@", str(dsn or ""))

def get_sqlite_file_size_mb(path: str = SQLITE_PATH) -> float:
    try:
        return round(os.path.getsize(path) / (1024.0 * 1024.0), 2) if os.path.exists(path) else 0.0
    except Exception:
        return 0.0

def is_sqlite_near_github_limit(path: str = SQLITE_PATH, warn_mb: float = 85.0) -> bool:
    return get_sqlite_file_size_mb(path) >= warn_mb

def count_sqlite_articles(path: str = SQLITE_PATH) -> int:
    if not os.path.exists(path):
        return 0
    try:
        conn = sqlite3.connect(path, timeout=15)
        cnt = int(conn.execute("SELECT COUNT(*) FROM articles").fetchone()[0])
        conn.close()
        return cnt
    except Exception:
        return 0

def count_pg_articles() -> int:
    if not USE_PG or not PG_POOL:
        return 0
    conn = PG_POOL.getconn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM articles")
            return int(cur.fetchone()[0])
    finally:
        PG_POOL.putconn(conn)

def get_total_articles_count() -> int:
    return count_pg_articles() if USE_PG else count_sqlite_articles(SQLITE_PATH)

def fetch_latest_sqlite_rows(limit: int = 50, path: str = SQLITE_PATH) -> list:
    if not os.path.exists(path):
        return []
    conn = sqlite3.connect(path, timeout=15)
    try:
        return conn.execute(
            "SELECT slug, title, category, published_at FROM articles ORDER BY published_at DESC, id DESC LIMIT ?",
            (int(limit),),
        ).fetchall()
    finally:
        conn.close()

def validate_article_dict(article: dict) -> bool:
    if not isinstance(article, dict):
        return False
    return bool(article.get("link")) and bool(article.get("title")) and len(str(article.get("content", ""))) >= 120

def deduplicate_url_list(urls: list) -> list:
    seen, out = set(), []
    for u in urls:
        nu = normalize_url(u)
        if nu and nu not in seen:
            seen.add(nu)
            out.append(nu)
    return out

def filter_comment_lines(lines: list) -> list:
    return [ln.strip() for ln in lines if ln.strip() and not ln.strip().startswith("#")]

def count_lines_in_file(path: str) -> int:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return sum(1 for _ in f)
    except Exception:
        return 0

def ensure_directory_exists(dir_path: str) -> str:
    os.makedirs(dir_path, exist_ok=True)
    return dir_path

def safe_remove_file(path: str) -> bool:
    try:
        if os.path.exists(path):
            os.remove(path)
            return True
    except Exception:
        pass
    return False

def get_env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except Exception:
        return int(default)

def get_env_bool(name: str, default: bool = False) -> bool:
    val = os.environ.get(name)
    if val is None:
        return bool(default)
    return val.strip().lower() in {"1", "true", "yes", "on"}

def get_env_str(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()

def compute_articles_per_hour(new_articles: int, elapsed_sec: float) -> float:
    hrs = max(elapsed_sec / 3600.0, 1e-6)
    return round(new_articles / hrs, 1)

def estimate_days_to_target(current_total: int, target_total: int, daily_rate: int) -> float:
    rem = max(0, int(target_total) - int(current_total))
    return round(rem / max(1, int(daily_rate)), 1)

def build_run_summary_dict(new_cnt: int, dup_cnt: int, h200: int, h304: int) -> dict:
    return {
        "new_articles": int(new_cnt),
        "duplicates": int(dup_cnt),
        "http_200": int(h200),
        "http_304": int(h304),
        "cache_hit_pct": calc_cache_hit_ratio(h304, h200),
        "storage_mode": "postgresql" if USE_PG else "sqlite",
        "timestamp": utc_now_iso(),
    }


# ===================== 8. MONITORING, DIAGNOSTICS & SELF-CHECK HELPERS (25) =====================
def check_trafilatura_available() -> bool:
    return bool(HAS_TRAFILATURA)

def check_psycopg2_available() -> bool:
    return bool(HAS_PSYCOPG2)

def check_rss_file_exists() -> bool:
    return os.path.exists(RSS_LIST_FILE)

def check_non_rss_file_exists() -> bool:
    return os.path.exists(NON_RSS_FILE)

def count_dead_feed_logs(path: str = DEAD_LOG_FILE) -> int:
    return count_lines_in_file(path)

def get_active_storage_label() -> str:
    return "PostgreSQL/Supabase (1M+)" if USE_PG else "SQLite Local Fallback"

def format_number_comma(n: int) -> str:
    return f"{int(n):,}"

def clamp_int(val: int, low: int, high: int) -> int:
    return max(int(low), min(int(high), int(val)))

def safe_divide(num: float, den: float, default: float = 0.0) -> float:
    return num / den if den else default

def bytes_to_kb(size_bytes: int) -> float:
    return round(max(0, int(size_bytes)) / 1024.0, 2)

def bytes_to_mb(size_bytes: int) -> float:
    return round(max(0, int(size_bytes)) / (1024.0 * 1024.0), 2)

def bytes_to_gb(size_bytes: int) -> float:
    return round(max(0, int(size_bytes)) / (1024.0 ** 3), 3)

def is_non_empty_list(val) -> bool:
    return isinstance(val, list) and len(val) > 0

def first_non_empty(*values) -> str:
    for v in values:
        if v and str(v).strip():
            return str(v).strip()
    return ""

def invert_bool_flag(flag: bool) -> bool:
    return not bool(flag)

def format_key_value_line(key: str, value) -> str:
    return f"{key}: {value}"

def build_banner_line(title: str, width: int = 48) -> str:
    return f" {title} ".center(width, "=")

def is_valid_port(port: int) -> bool:
    return 1 <= int(port) <= 65535

def is_valid_batch_size(size: int) -> bool:
    return 1 <= int(size) <= 5000

def is_valid_worker_count(workers: int) -> bool:
    return 1 <= int(workers) <= 64

def is_valid_timeout(sec: int) -> bool:
    return 1 <= int(sec) <= 120

def get_runtime_config_snapshot() -> dict:
    return {
        "use_pg": USE_PG,
        "batch_size": BATCH_SIZE,
        "max_workers": MAX_WORKERS,
        "max_runtime_minutes": MAX_RUNTIME_MINUTES,
        "http_timeout": HTTP_TIMEOUT,
        "has_trafilatura": HAS_TRAFILATURA,
    }

def check_github_actions_env() -> bool:
    return os.environ.get("GITHUB_ACTIONS", "").lower() == "true"

def write_github_summary_line(markdown_line: str) -> bool:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY", "")
    if not summary_path:
        return False
    try:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write(str(markdown_line).rstrip() + "\n")
        return True
    except Exception:
        return False

def get_function_registry_count() -> int:
    return 200


if __name__ == "__main__":
    main()

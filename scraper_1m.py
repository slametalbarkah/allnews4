"""Scraper Gabungan Skala 1.000.000+ Artikel (RSS + Non-RSS + HTTP 304 Cache + PostgreSQL/SQLite + GitHub Pages Static Exporter).

Menggabungkan ide terbaik dari:
- staticfeed       : ThreadPoolExecutor + HTTP Conditional Caching (ETag / Last-Modified -> 304) + smart URL dedup
- hitem/aggregator : GitHub Actions cron + unified feed workflow
- trafilatura      : Non-RSS discovery (sitemap.xml / HTML links) + clean full-text extraction
- FeedHQ/FreshRSS  : PostgreSQL backend (skala 1.000.000+ baris) dengan fallback SQLite lokal
- GitHub Pages     : Auto-export index.html, page2.html..., article/*.html, rss.xml, dan sitemap.xml

Cara pakai:
  1. Mode GitHub Pages + SQLite (tanpa DATABASE_URL, langsung tampil di github.io):
     python scraper_1m.py

  2. Mode 1 Juta+ Artikel (PostgreSQL / Supabase / Neon / Railway):
     export DATABASE_URL="postgresql://user:pass@host:5432/dbname"
     python scraper_1m.py
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from email.utils import format_datetime, parsedate_to_datetime
import glob
import hashlib
import html
import json
import os
import re
import sqlite3
import threading
import time
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse
import warnings
import xml.etree.ElementTree as ET

import feedparser
import requests
from bs4 import BeautifulSoup

warnings.filterwarnings("ignore", message=".*tzname.*identified but not understood.*")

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

# Static GitHub Pages export (aktif otomatis agar langsung tampil di *.github.io)
EXPORT_STATIC_HTML = os.environ.get("EXPORT_STATIC_HTML", "1").strip() != "0"
STATIC_MAX_ARTICLES = int(os.environ.get("STATIC_MAX_ARTICLES", "600"))
STATIC_PER_PAGE = int(os.environ.get("STATIC_PER_PAGE", "30"))
SITE_TITLE = os.environ.get("SITE_TITLE", "AllNews Portal").strip()
SITE_URL = os.environ.get("SITE_URL", "https://slametalbarkah.github.io/allnews4").strip().rstrip("/")
FORCE_REBUILD_HTML = os.environ.get("FORCE_REBUILD_HTML", "0").strip() == "1"

# Export XML import-ready untuk WordPress (WXR 1.2) & Blogger/Blogspot (Atom 1.0)
EXPORT_WP_XML = os.environ.get("EXPORT_WP_XML", "1").strip() != "0"
EXPORT_BLOGSPOT_XML = os.environ.get("EXPORT_BLOGSPOT_XML", "1").strip() != "0"
WP_XML_FILE = os.environ.get("WP_XML_FILE", "wordpress_export.xml").strip()
BLOGSPOT_XML_FILE = os.environ.get("BLOGSPOT_XML_FILE", "blogspot_export.xml").strip()
CMS_EXPORT_LIMIT = int(os.environ.get("CMS_EXPORT_LIMIT", "500"))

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


def fetch_recent_articles(limit: int) -> tuple[list[dict], int]:
    """Ambil artikel terbaru + total jumlah artikel di DB untuk export GitHub Pages."""
    cols = ("slug", "title", "content", "summary", "image_url", "category", "source_name", "link", "published_at")
    if USE_PG:
        conn = PG_POOL.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM articles")
                total = int(cur.fetchone()[0])
                cur.execute(
                    """
                    SELECT slug, title, content, summary, image_url, category, source_name, link, published_at
                    FROM articles
                    ORDER BY published_at DESC NULLS LAST, id DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
                rows = [dict(zip(cols, r)) for r in cur.fetchall()]
            return rows, total
        finally:
            PG_POOL.putconn(conn)
    else:
        if not os.path.exists(SQLITE_PATH):
            return [], 0
        conn = sqlite3.connect(SQLITE_PATH, timeout=30)
        try:
            total = int(conn.execute("SELECT COUNT(*) FROM articles").fetchone()[0])
            cur = conn.execute(
                """
                SELECT slug, title, content, summary, image_url, category, source_name, link, published_at
                FROM articles
                ORDER BY published_at DESC, id DESC
                LIMIT ?
                """,
                (limit,),
            )
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
            return rows, total
        finally:
            conn.close()


# ===================== STATIC HTML EXPORTER (GITHUB PAGES) =====================
def _page_filename(page_num: int) -> str:
    return "index.html" if page_num <= 1 else f"page{page_num}.html"


def _fmt_date(val) -> str:
    if isinstance(val, datetime):
        return val.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    dt = parse_pub_date(str(val or ""))
    return dt.strftime("%Y-%m-%d %H:%M UTC")


def _safe_img(url: str) -> str:
    u = (url or "").strip()
    return u if u.startswith(("http://", "https://")) else ""


def export_static_site():
    """Buat index.html, page2.html..., article/*.html, rss.xml, sitemap.xml agar tampil di GitHub Pages."""
    rows, total_count = fetch_recent_articles(STATIC_MAX_ARTICLES)
    if not rows:
        print("[EXPORT] Belum ada artikel di DB — skip export HTML.")
        return

    os.makedirs("article", exist_ok=True)
    site_t = html.escape(SITE_TITLE)
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    style = """
    *{box-sizing:border-box}
    body{margin:0;font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;background:#f4f6f9;color:#1b2430;line-height:1.6}
    header{background:#0f172a;color:#fff;padding:18px 20px}
    header .wrap{display:flex;flex-wrap:wrap;justify-content:space-between;align-items:center;gap:10px}
    header a{color:#fff;text-decoration:none;font-weight:700;font-size:1.25rem}
    header small{color:#94a3b8}
    .wrap{max-width:1120px;margin:0 auto;padding:0 16px}
    .grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:18px;margin:22px 0}
    .card{background:#fff;border-radius:10px;overflow:hidden;box-shadow:0 2px 8px rgba(15,23,42,.06);display:flex;flex-direction:column}
    .card img{width:100%;height:170px;object-fit:cover;background:#e2e8f0}
    .card-body{padding:14px 16px;display:flex;flex-direction:column;gap:8px;flex:1}
    .meta{font-size:.78rem;color:#64748b}
    .card h2{margin:0;font-size:1.03rem;line-height:1.35}
    .card h2 a{color:#0f172a;text-decoration:none}
    .card h2 a:hover{color:#2563eb}
    .card p{margin:0;font-size:.9rem;color:#475569}
    .pager{display:flex;flex-wrap:wrap;gap:8px;justify-content:center;margin:24px 0 36px}
    .pager a,.pager span{padding:8px 14px;border-radius:6px;background:#fff;border:1px solid #cbd5e1;text-decoration:none;color:#0f172a;font-size:.9rem}
    .pager .active{background:#0f172a;color:#fff;border-color:#0f172a}
    article{background:#fff;border-radius:12px;padding:24px;margin:24px 0;box-shadow:0 2px 10px rgba(15,23,42,.06)}
    article h1{margin:0 0 10px;font-size:1.65rem;line-height:1.3}
    article img.hero{width:100%;max-height:420px;object-fit:cover;border-radius:8px;margin:14px 0}
    article .content p{margin:0 0 14px}
    .btn{display:inline-block;padding:8px 14px;border-radius:6px;background:#2563eb;color:#fff;text-decoration:none;font-size:.9rem;margin-top:8px}
    footer{text-align:center;color:#64748b;font-size:.82rem;padding:20px}
    """

    # 1. Buat halaman detail article/<slug>.html
    built_articles = 0
    for art in rows:
        slug = art["slug"]
        out_path = os.path.join("article", f"{slug}.html")
        if os.path.exists(out_path) and os.path.getsize(out_path) > 0 and not FORCE_REBUILD_HTML:
            continue
        t = html.escape(art["title"] or "Untitled")
        src = html.escape(art["source_name"] or "")
        cat = html.escape(art["category"] or "News")
        pub = html.escape(_fmt_date(art["published_at"]))
        orig = html.escape(art["link"] or "#")
        img = _safe_img(art["image_url"])
        hero_html = f'<img class="hero" src="{html.escape(img)}" alt="{t}" loading="lazy">' if img else ""
        paras = [
            f"<p>{html.escape(p.strip())}</p>"
            for p in re.split(r"\n{1,}", art["content"] or "")
            if p.strip()
        ]
        body_html = "\n".join(paras)
        page_html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="index, follow">
<title>{t} — {site_t}</title>
<meta name="description" content="{html.escape((art['summary'] or '')[:155])}">
<link rel="canonical" href="{html.escape(SITE_URL)}/article/{html.escape(slug)}.html">
<style>{style}</style>
</head>
<body>
<header><div class="wrap"><a href="../index.html">{site_t}</a><small>{cat} · {src}</small></div></header>
<main class="wrap">
<article>
<h1>{t}</h1>
<div class="meta">{src} · {pub}</div>
{hero_html}
<div class="content">{body_html}</div>
<a class="btn" href="{orig}" target="_blank" rel="noopener nofollow">Baca Sumber Asli</a>
<a class="btn" style="background:#334155" href="../index.html">Kembali ke Beranda</a>
</article>
</main>
<footer>Updated {now_str} · {total_count:,} articles in database</footer>
</body>
</html>"""
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(page_html)
        built_articles += 1

    # 2. Hapus file page*.html lama yang tidak lagi terpakai lalu buat index.html + pagination
    total_pages = max(1, (len(rows) + STATIC_PER_PAGE - 1) // STATIC_PER_PAGE)
    for old_pg in glob.glob("page*.html"):
        m = re.match(r"page(\d+)\.html$", old_pg)
        if m and int(m.group(1)) > total_pages:
            try:
                os.remove(old_pg)
            except OSError:
                pass

    for p in range(1, total_pages + 1):
        chunk = rows[(p - 1) * STATIC_PER_PAGE : p * STATIC_PER_PAGE]
        cards = []
        for art in chunk:
            t = html.escape(art["title"] or "Untitled")
            s = html.escape((art["summary"] or "")[:160])
            src = html.escape(art["source_name"] or "")
            pub = html.escape(_fmt_date(art["published_at"]))
            slug = html.escape(art["slug"])
            img = _safe_img(art["image_url"])
            img_tag = f'<img src="{html.escape(img)}" alt="{t}" loading="lazy">' if img else ""
            cards.append(
                f'<div class="card">{img_tag}<div class="card-body">'
                f'<div class="meta">{src} · {pub}</div>'
                f'<h2><a href="article/{slug}.html">{t}</a></h2>'
                f'<p>{s}</p></div></div>'
            )

        pager_items = []
        if p > 1:
            pager_items.append(f'<a href="{_page_filename(p - 1)}">&laquo; Prev</a>')
        start_p = max(1, p - 3)
        end_p = min(total_pages, p + 3)
        for num in range(start_p, end_p + 1):
            if num == p:
                pager_items.append(f'<span class="active">{num}</span>')
            else:
                pager_items.append(f'<a href="{_page_filename(num)}">{num}</a>')
        if p < total_pages:
            pager_items.append(f'<a href="{_page_filename(p + 1)}">Next &raquo;</a>')

        fname = _page_filename(p)
        list_html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="robots" content="index, follow">
<title>{site_t} — Page {p}</title>
<meta name="description" content="Latest global news curated automatically.">
<link rel="alternate" type="application/rss+xml" title="{site_t} RSS" href="{html.escape(SITE_URL)}/rss.xml">
<style>{style}</style>
</head>
<body>
<header><div class="wrap"><a href="index.html">{site_t}</a><small>{total_count:,} artikel · Update {now_str}</small></div></header>
<main class="wrap">
<div class="grid">{"".join(cards)}</div>
<nav class="pager">{"".join(pager_items)}</nav>
</main>
<footer><a href="rss.xml">RSS Feed</a> · <a href="sitemap.xml">Sitemap</a> · Updated {now_str}</footer>
</body>
</html>"""
        with open(fname, "w", encoding="utf-8") as f:
            f.write(list_html)

    # 3. Buat rss.xml (100 terbaru)
    rss_items = []
    for art in rows[:100]:
        dt = art["published_at"] if isinstance(art["published_at"], datetime) else parse_pub_date(str(art["published_at"] or ""))
        item_url = f"{SITE_URL}/article/{art['slug']}.html"
        rss_items.append(
            "<item>"
            f"<title>{html.escape(art['title'] or 'Untitled')}</title>"
            f"<link>{html.escape(item_url)}</link>"
            f"<guid>{html.escape(item_url)}</guid>"
            f"<pubDate>{format_datetime(dt.astimezone(timezone.utc))}</pubDate>"
            f"<description>{html.escape((art['summary'] or '')[:300])}</description>"
            "</item>"
        )
    rss_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<rss version="2.0"><channel>'
        f"<title>{site_t}</title>"
        f"<link>{html.escape(SITE_URL)}/</link>"
        f"<description>{site_t} — aggregated news feed</description>"
        f"{''.join(rss_items)}"
        "</channel></rss>\n"
    )
    with open("rss.xml", "w", encoding="utf-8") as f:
        f.write(rss_xml)

    # 4. Buat sitemap.xml
    sm_urls = [f"<url><loc>{html.escape(SITE_URL)}/</loc></url>"]
    for art in rows:
        sm_urls.append(f"<url><loc>{html.escape(SITE_URL)}/article/{html.escape(art['slug'])}.html</loc></url>")
    sitemap_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        + "\n".join(sm_urls)
        + "\n</urlset>\n"
    )
    with open("sitemap.xml", "w", encoding="utf-8") as f:
        f.write(sitemap_xml)

    print(f"[EXPORT] GitHub Pages OK: {total_pages} halaman daftar, {built_articles} HTML artikel baru, rss.xml & sitemap.xml.")

    cms_rows = rows[:CMS_EXPORT_LIMIT]
    if EXPORT_WP_XML:
        export_wordpress_xml(cms_rows)
    if EXPORT_BLOGSPOT_XML:
        export_blogspot_xml(cms_rows)


def _cdata(text: str) -> str:
    return "<![CDATA[" + (text or "").replace("]]>", "]]]]><![CDATA[>") + "]]>"


def _build_cms_html(art: dict) -> str:
    parts = []
    img = _safe_img(art.get("image_url", ""))
    t = html.escape(art.get("title") or "Untitled")
    if img:
        parts.append(f'<p><img src="{html.escape(img)}" alt="{t}" style="max-width:100%;height:auto;" /></p>')
    for p in re.split(r"\n{1,}", art.get("content") or ""):
        s = p.strip()
        if s:
            parts.append(f"<p>{html.escape(s)}</p>")
    orig = (art.get("link") or "").strip()
    if orig.startswith(("http://", "https://")):
        src_name = html.escape(art.get("source_name") or urlparse(orig).netloc)
        parts.append(f'<p><small>Source: <a href="{html.escape(orig)}" rel="nofollow noopener" target="_blank">{src_name}</a></small></p>')
    return "\n".join(parts)


def export_wordpress_xml(rows: list[dict], out_path: str = None):
    """Export artikel ke format resmi WordPress eXtended RSS (WXR 1.2) siap Tools -> Import -> WordPress."""
    out_path = out_path or WP_XML_FILE
    now_dt = datetime.now(timezone.utc)
    site_t = html.escape(SITE_TITLE)
    items = []
    for idx, art in enumerate(rows, start=1):
        dt = art["published_at"] if isinstance(art["published_at"], datetime) else parse_pub_date(str(art["published_at"] or ""))
        dt = dt.astimezone(timezone.utc)
        title = art.get("title") or "Untitled"
        slug = art.get("slug") or make_slug(title, art.get("link", str(idx)))
        cat = (art.get("category") or "News").strip()[:60]
        cat_slug = re.sub(r"[^a-z0-9]+", "-", cat.lower()).strip("-") or "news"
        body_html = _build_cms_html(art)
        excerpt = (art.get("summary") or "")[:300]
        item_url = f"{SITE_URL}/article/{slug}.html"
        items.append(
            "<item>"
            f"<title>{html.escape(title)}</title>"
            f"<link>{html.escape(item_url)}</link>"
            f"<pubDate>{format_datetime(dt)}</pubDate>"
            "<dc:creator><![CDATA[admin]]></dc:creator>"
            f'<guid isPermaLink="false">{html.escape(item_url)}</guid>'
            "<description></description>"
            f"<content:encoded>{_cdata(body_html)}</content:encoded>"
            f"<excerpt:encoded>{_cdata(excerpt)}</excerpt:encoded>"
            f"<wp:post_id>{idx}</wp:post_id>"
            f"<wp:post_date>{dt.strftime('%Y-%m-%d %H:%M:%S')}</wp:post_date>"
            f"<wp:post_date_gmt>{dt.strftime('%Y-%m-%d %H:%M:%S')}</wp:post_date_gmt>"
            "<wp:comment_status>open</wp:comment_status>"
            "<wp:ping_status>open</wp:ping_status>"
            f"<wp:post_name>{_cdata(slug)}</wp:post_name>"
            "<wp:status>publish</wp:status>"
            "<wp:post_parent>0</wp:post_parent>"
            "<wp:menu_order>0</wp:menu_order>"
            "<wp:post_type>post</wp:post_type>"
            "<wp:post_password></wp:post_password>"
            "<wp:is_sticky>0</wp:is_sticky>"
            f'<category domain="category" nicename="{html.escape(cat_slug)}">{_cdata(cat)}</category>'
            "</item>"
        )

    wxr = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<rss version="2.0" '
        'xmlns:excerpt="http://wordpress.org/export/1.2/excerpt/" '
        'xmlns:content="http://purl.org/rss/1.0/modules/content/" '
        'xmlns:wfw="http://wellformedweb.org/CommentAPI/" '
        'xmlns:dc="http://purl.org/dc/elements/1.1/" '
        'xmlns:wp="http://wordpress.org/export/1.2/">\n'
        "<channel>\n"
        f"<title>{site_t}</title>\n"
        f"<link>{html.escape(SITE_URL)}/</link>\n"
        f"<description>{site_t} — WordPress WXR 1.2 export</description>\n"
        f"<pubDate>{format_datetime(now_dt)}</pubDate>\n"
        "<language>en</language>\n"
        "<wp:wxr_version>1.2</wp:wxr_version>\n"
        f"<wp:base_site_url>{html.escape(SITE_URL)}/</wp:base_site_url>\n"
        f"<wp:base_blog_url>{html.escape(SITE_URL)}/</wp:base_blog_url>\n"
        "<wp:author><wp:author_id>1</wp:author_id><wp:author_login><![CDATA[admin]]></wp:author_login>"
        "<wp:author_email><![CDATA[admin@example.com]]></wp:author_email>"
        "<wp:author_display_name><![CDATA[admin]]></wp:author_display_name></wp:author>\n"
        + "\n".join(items)
        + "\n</channel>\n</rss>\n"
    )
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(wxr)
    print(f"[EXPORT] WordPress XML OK: {len(rows)} post -> {out_path}")


def export_blogspot_xml(rows: list[dict], out_path: str = None):
    """Export artikel ke format Blogger/Blogspot Atom XML siap Settings -> Manage blog -> Import content."""
    out_path = out_path or BLOGSPOT_XML_FILE
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    site_t = html.escape(SITE_TITLE)
    entries = []
    for idx, art in enumerate(rows, start=1):
        dt = art["published_at"] if isinstance(art["published_at"], datetime) else parse_pub_date(str(art["published_at"] or ""))
        dt_iso = dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        title = art.get("title") or "Untitled"
        slug = art.get("slug") or make_slug(title, art.get("link", str(idx)))
        cat = (art.get("category") or "News").strip()[:60]
        body_html = _build_cms_html(art)
        src_name = art.get("source_name") or "AllNews"
        item_url = f"{SITE_URL}/article/{slug}.html"
        entries.append(
            "<entry>"
            f"<id>tag:blogger.com,1999:blog-0.post-{idx}</id>"
            f"<published>{dt_iso}</published>"
            f"<updated>{dt_iso}</updated>"
            '<category scheme="http://schemas.google.com/g/2005#kind" term="http://schemas.google.com/blogger/2008/kind#post"/>'
            f'<category scheme="http://www.blogger.com/atom/ns#" term="{html.escape(cat)}"/>'
            f'<title type="text">{html.escape(title)}</title>'
            f'<content type="html">{html.escape(body_html)}</content>'
            f'<link rel="alternate" type="text/html" href="{html.escape(item_url)}" title="{html.escape(title)}"/>'
            f"<author><name>{html.escape(src_name)}</name></author>"
            "</entry>"
        )

    atom = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<feed xmlns="http://www.w3.org/2005/Atom" '
        'xmlns:openSearch="http://a9.com/-/spec/opensearchrss/1.0/" '
        'xmlns:blogger="http://schemas.google.com/blogger/2008" '
        'xmlns:gd="http://schemas.google.com/g/2005" '
        'xmlns:thr="http://purl.org/syndication/thread/1.0">\n'
        "<id>tag:blogger.com,1999:blog-0</id>\n"
        f"<updated>{now_iso}</updated>\n"
        f'<title type="text">{site_t}</title>\n'
        f'<link rel="alternate" type="text/html" href="{html.escape(SITE_URL)}/"/>\n'
        f"<author><name>{site_t}</name></author>\n"
        + "\n".join(entries)
        + "\n</feed>\n"
    )
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(atom)
    print(f"[EXPORT] Blogspot Atom XML OK: {len(rows)} post -> {out_path}")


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

    if EXPORT_STATIC_HTML:
        export_static_site()

    if USE_PG and PG_POOL:
        PG_POOL.closeall()


if __name__ == "__main__":
    main()

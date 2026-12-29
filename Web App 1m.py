"""Dynamic FastAPI Web Server untuk Portal 1.000.000+ Artikel (PostgreSQL + SQLite fallback).

Endpoints:
  /                      -> Homepage + paginasi + filter kategori (?category=...)
  /search?q=...          -> Full-Text Search cepat (GIN to_tsvector di PostgreSQL)
  /article/{slug}        -> Halaman artikel satuan dinamis (tanpa jutaan file HTML statis)
  /rss.xml               -> Unified RSS 2.0 feed (100 artikel terbaru)
  /sitemap.xml           -> Sitemap Index (otomatis dipecah per 50.000 URL)
  /sitemaps/{page}.xml   -> Sitemap shard (50.000 URL per shard)
  /health                -> Health check

Jalankan:
  uvicorn web_app_1m:app --host 0.0.0.0 --port 8000
"""

import html
import os
import sqlite3
from typing import Optional
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, PlainTextResponse, Response

try:
    import psycopg2
    from psycopg2.pool import ThreadedConnectionPool
    HAS_PG = True
except ImportError:
    HAS_PG = False

DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
USE_PG = bool(DATABASE_URL) and HAS_PG
SQLITE_PATH = os.environ.get("DB_PATH", "articles_1m.sqlite")
BASE_URL = os.environ.get("BASE_URL", "http://localhost:8000").rstrip("/")
SITE_TITLE = os.environ.get("SITE_TITLE", "1M News Portal")
PER_PAGE = 50
SITEMAP_CHUNK = 50000

app = FastAPI(title=SITE_TITLE)
PG_POOL = None


def _get_pg_pool():
    global PG_POOL
    if PG_POOL is None:
        PG_POOL = ThreadedConnectionPool(minconn=1, maxconn=10, dsn=DATABASE_URL)
    return PG_POOL


def _sqlite_conn():
    if not os.path.exists(SQLITE_PATH):
        raise HTTPException(status_code=503, detail=f"{SQLITE_PATH} tidak ditemukan. Jalankan scraper_1m.py dulu.")
    return sqlite3.connect(SQLITE_PATH, timeout=15)


def _shell(title: str, body: str) -> str:
    t = html.escape(title)
    st = html.escape(SITE_TITLE)
    mode = "PostgreSQL (1M+ scale)" if USE_PG else "SQLite local fallback"
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <title>{t} — {st}</title>
  <style>
    body{{font-family:system-ui,-apple-system,sans-serif;max-width:960px;margin:0 auto;padding:20px;line-height:1.6;color:#111;background:#f8fafc}}
    header{{display:flex;flex-wrap:wrap;gap:12px;justify-content:space-between;align-items:center;border-bottom:1px solid #e2e8f0;padding-bottom:12px;margin-bottom:20px}}
    header a{{text-decoration:none;color:#0f172a;font-weight:700}}
    form input{{padding:8px 10px;border:1px solid #cbd5e1;border-radius:6px;width:220px}}
    form button{{padding:8px 14px;border:0;border-radius:6px;background:#2563eb;color:#fff;cursor:pointer}}
    .card{{background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:16px;margin-bottom:12px}}
    .card h2{{margin:0 0 6px;font-size:1.08rem}}
    .card a{{color:#1d4ed8;text-decoration:none}}
    .meta{{font-size:.84rem;color:#64748b}}
    .badge{{display:inline-block;padding:2px 8px;border-radius:999px;background:#eff6ff;color:#1d4ed8;font-size:.76rem;margin-right:6px}}
    .pager{{display:flex;gap:12px;align-items:center;margin-top:20px}}
    .pager a{{padding:6px 12px;border:1px solid #cbd5e1;border-radius:6px;text-decoration:none;color:#0f172a;background:#fff}}
    article img{{max-width:100%;height:auto;border-radius:8px;margin:12px 0}}
  </style>
</head>
<body>
  <header>
    <div><a href="/">{st}</a> · <a href="/rss.xml" style="font-weight:500;color:#2563eb">RSS</a> · <a href="/sitemap.xml" style="font-weight:500;color:#2563eb">Sitemap</a></div>
    <form action="/search" method="get">
      <input type="text" name="q" placeholder="Search articles..." required>
      <button type="submit">Search</button>
    </form>
  </header>
  {body}
  <footer class="meta" style="margin-top:32px;border-top:1px solid #e2e8f0;padding-top:12px">Database: {mode}</footer>
</body>
</html>"""


def _count_articles(category: Optional[str] = None) -> int:
    if USE_PG:
        pool = _get_pg_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                if category:
                    cur.execute("SELECT COUNT(*) FROM articles WHERE category = %s", (category,))
                else:
                    cur.execute("SELECT COUNT(*) FROM articles")
                return int(cur.fetchone()[0])
        finally:
            pool.putconn(conn)
    conn = _sqlite_conn()
    try:
        if category:
            return int(conn.execute("SELECT COUNT(*) FROM articles WHERE category = ?", (category,)).fetchone()[0])
        return int(conn.execute("SELECT COUNT(*) FROM articles").fetchone()[0])
    finally:
        conn.close()


@app.get("/", response_class=HTMLResponse)
def homepage(page: int = Query(1, ge=1), category: Optional[str] = None):
    offset = (page - 1) * PER_PAGE
    total = _count_articles(category)
    total_pages = max(1, (total + PER_PAGE - 1) // PER_PAGE)

    if USE_PG:
        pool = _get_pg_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                if category:
                    cur.execute(
                        "SELECT slug, title, category, source_name, published_at FROM articles "
                        "WHERE category = %s ORDER BY published_at DESC, id DESC LIMIT %s OFFSET %s",
                        (category, PER_PAGE, offset),
                    )
                else:
                    cur.execute(
                        "SELECT slug, title, category, source_name, published_at FROM articles "
                        "ORDER BY published_at DESC, id DESC LIMIT %s OFFSET %s",
                        (PER_PAGE, offset),
                    )
                rows = cur.fetchall()
        finally:
            pool.putconn(conn)
    else:
        conn = _sqlite_conn()
        try:
            if category:
                rows = conn.execute(
                    "SELECT slug, title, category, source_name, published_at FROM articles "
                    "WHERE category = ? ORDER BY published_at DESC, id DESC LIMIT ? OFFSET ?",
                    (category, PER_PAGE, offset),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT slug, title, category, source_name, published_at FROM articles "
                    "ORDER BY published_at DESC, id DESC LIMIT ? OFFSET ?",
                    (PER_PAGE, offset),
                ).fetchall()
        finally:
            conn.close()

    cards = [
        f'<div class="card"><h2><a href="/article/{html.escape(r[0])}">{html.escape(r[1])}</a></h2>'
        f'<div class="meta"><span class="badge"><a href="/?category={html.escape(r[2])}">{html.escape(r[2])}</a></span>'
        f'{html.escape(r[3] or "")} · {html.escape(str(r[4]))}</div></div>'
        for r in rows
    ]
    cat_q = f"&category={html.escape(category)}" if category else ""
    pager = '<div class="pager">'
    if page > 1:
        pager += f'<a href="/?page={page - 1}{cat_q}">← Prev</a>'
    pager += f'<span class="meta">Page {page} / {total_pages:,} · {total:,} articles</span>'
    if page < total_pages:
        pager += f'<a href="/?page={page + 1}{cat_q}">Next →</a>'
    pager += "</div>"

    heading = f"<h1>{html.escape(category)}</h1>" if category else "<h1>Latest Articles</h1>"
    return _shell(f"Page {page}", heading + "".join(cards) + pager)


@app.get("/search", response_class=HTMLResponse)
def search(q: str = Query(..., min_length=2), page: int = Query(1, ge=1)):
    offset = (page - 1) * PER_PAGE
    if USE_PG:
        pool = _get_pg_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT slug, title, category, source_name, published_at FROM articles "
                    "WHERE to_tsvector('english', COALESCE(title, '') || ' ' || COALESCE(summary, '')) "
                    "@@ plainto_tsquery('english', %s) "
                    "ORDER BY published_at DESC, id DESC LIMIT %s OFFSET %s",
                    (q, PER_PAGE, offset),
                )
                rows = cur.fetchall()
        finally:
            pool.putconn(conn)
    else:
        conn = _sqlite_conn()
        try:
            like = f"%{q}%"
            rows = conn.execute(
                "SELECT slug, title, category, source_name, published_at FROM articles "
                "WHERE title LIKE ? OR summary LIKE ? ORDER BY published_at DESC, id DESC LIMIT ? OFFSET ?",
                (like, like, PER_PAGE, offset),
            ).fetchall()
        finally:
            conn.close()

    cards = [
        f'<div class="card"><h2><a href="/article/{html.escape(r[0])}">{html.escape(r[1])}</a></h2>'
        f'<div class="meta"><span class="badge">{html.escape(r[2])}</span>{html.escape(r[3] or "")} · {html.escape(str(r[4]))}</div></div>'
        for r in rows
    ]
    return _shell(f"Search: {q}", f"<h1>Search: {html.escape(q)}</h1>" + ("".join(cards) or '<p class="meta">No results found.</p>'))


@app.get("/article/{slug}", response_class=HTMLResponse)
def read_article(slug: str):
    if USE_PG:
        pool = _get_pg_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT title, content, image_url, category, source_name, published_at, link "
                    "FROM articles WHERE slug = %s LIMIT 1",
                    (slug,),
                )
                row = cur.fetchone()
        finally:
            pool.putconn(conn)
    else:
        conn = _sqlite_conn()
        try:
            row = conn.execute(
                "SELECT title, content, image_url, category, source_name, published_at, link "
                "FROM articles WHERE slug = ? LIMIT 1",
                (slug,),
            ).fetchone()
        finally:
            conn.close()

    if not row:
        raise HTTPException(status_code=404, detail="Article not found")

    title, content, img, cat, src, pub, link = row
    img_html = f'<img src="{html.escape(img)}" alt="{html.escape(title)}">' if img else ""
    paras = "".join(f"<p>{html.escape(p)}</p>" for p in (content or "").split("\n") if p.strip())
    body = (
        f'<article class="card">'
        f'<div class="meta"><span class="badge">{html.escape(cat or "General")}</span>'
        f'{html.escape(src or "")} · {html.escape(str(pub or ""))}</div>'
        f'<h1>{html.escape(title)}</h1>{img_html}{paras}'
        f'<p class="meta" style="margin-top:20px">Source: <a href="{html.escape(link)}" target="_blank" rel="noopener">{html.escape(link)}</a></p>'
        f'</article>'
    )
    return _shell(title, body)


@app.get("/rss.xml")
def rss_feed():
    if USE_PG:
        pool = _get_pg_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT slug, title, summary, category, published_at FROM articles ORDER BY published_at DESC, id DESC LIMIT 100")
                rows = cur.fetchall()
        finally:
            pool.putconn(conn)
    else:
        conn = _sqlite_conn()
        try:
            rows = conn.execute("SELECT slug, title, summary, category, published_at FROM articles ORDER BY published_at DESC, id DESC LIMIT 100").fetchall()
        finally:
            conn.close()

    items = [
        f"  <item><title>{html.escape(r[1])}</title>"
        f"<link>{html.escape(BASE_URL + '/article/' + r[0])}</link>"
        f"<guid>{html.escape(BASE_URL + '/article/' + r[0])}</guid>"
        f"<category>{html.escape(r[3] or 'General')}</category>"
        f"<pubDate>{html.escape(str(r[4]))}</pubDate>"
        f"<description>{html.escape((r[2] or '')[:320])}</description></item>"
        for r in rows
    ]
    xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<rss version="2.0"><channel>'
        f'<title>{html.escape(SITE_TITLE)}</title>'
        f'<link>{html.escape(BASE_URL)}</link>'
        '<description>Unified RSS Feed (1M+ portal)</description>\n'
        + "\n".join(items)
        + "\n</channel></rss>\n"
    )
    return Response(content=xml, media_type="application/rss+xml; charset=utf-8")


@app.get("/sitemap.xml")
def sitemap_index():
    total = _count_articles()
    shards = max(1, (total + SITEMAP_CHUNK - 1) // SITEMAP_CHUNK)
    entries = [f"  <sitemap><loc>{html.escape(BASE_URL)}/sitemaps/{i}.xml</loc></sitemap>" for i in range(1, shards + 1)]
    xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        + "\n".join(entries)
        + "\n</sitemapindex>\n"
    )
    return Response(content=xml, media_type="application/xml; charset=utf-8")


@app.get("/sitemaps/{shard}.xml")
def sitemap_shard(shard: int):
    if shard < 1:
        raise HTTPException(status_code=404, detail="Invalid shard")
    offset = (shard - 1) * SITEMAP_CHUNK
    if USE_PG:
        pool = _get_pg_pool()
        conn = pool.getconn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT slug, published_at FROM articles ORDER BY id ASC LIMIT %s OFFSET %s",
                    (SITEMAP_CHUNK, offset),
                )
                rows = cur.fetchall()
        finally:
            pool.putconn(conn)
    else:
        conn = _sqlite_conn()
        try:
            rows = conn.execute(
                "SELECT slug, published_at FROM articles ORDER BY id ASC LIMIT ? OFFSET ?",
                (SITEMAP_CHUNK, offset),
            ).fetchall()
        finally:
            conn.close()

    urls = [
        f"  <url><loc>{html.escape(BASE_URL)}/article/{html.escape(r[0])}</loc>"
        f"<lastmod>{html.escape(str(r[1])[:10])}</lastmod></url>"
        for r in rows
    ]
    xml = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        + "\n".join(urls)
        + "\n</urlset>\n"
    )
    return Response(content=xml, media_type="application/xml; charset=utf-8")


@app.get("/health", response_class=PlainTextResponse)
def health():
    return "ok"
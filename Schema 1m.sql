-- PostgreSQL Schema untuk Portal Berita Skala 1.000.000+ Artikel
-- Jalankan sekali: psql "$DATABASE_URL" -f schema_1m.sql
-- (atau tempel ke SQL Editor di Supabase / Neon / Railway PostgreSQL)

CREATE TABLE IF NOT EXISTS articles (
    id              BIGSERIAL PRIMARY KEY,
    link            TEXT NOT NULL UNIQUE,
    slug            TEXT NOT NULL UNIQUE,
    title           TEXT NOT NULL,
    content         TEXT NOT NULL,
    summary         TEXT,
    image_url       TEXT,
    category        TEXT NOT NULL DEFAULT 'General',
    source_name     TEXT NOT NULL DEFAULT 'Unknown',
    content_hash    CHAR(64),
    word_count      INTEGER NOT NULL DEFAULT 0,
    published_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Index daftar terbaru (homepage & pagination cepat di 1 juta+ baris)
CREATE INDEX IF NOT EXISTS idx_articles_pub_desc
    ON articles (published_at DESC, id DESC);

-- Index filter kategori
CREATE INDEX IF NOT EXISTS idx_articles_cat_pub
    ON articles (category, published_at DESC, id DESC);

-- Index unik parsial untuk cegah duplikat isi (SHA-256)
CREATE UNIQUE INDEX IF NOT EXISTS idx_articles_hash_unique
    ON articles (content_hash)
    WHERE content_hash IS NOT NULL;

-- Index Full-Text Search (GIN) tanpa LIKE '%...%' yang lambat
CREATE INDEX IF NOT EXISTS idx_articles_fts
    ON articles USING GIN (to_tsvector('english', COALESCE(title, '') || ' ' || COALESCE(summary, '')));

-- Tabel opsional untuk mencatat dead feeds / status crawl
CREATE TABLE IF NOT EXISTS feed_state (
    feed_url        TEXT PRIMARY KEY,
    etag            TEXT,
    last_modified   TEXT,
    fail_count      INTEGER NOT NULL DEFAULT 0,
    last_checked    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
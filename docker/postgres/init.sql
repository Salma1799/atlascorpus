-- Registre des sources : c'est ici que le décideur agit (prioriser / abandonner)
CREATE TABLE IF NOT EXISTS sources (
    source_id    TEXT PRIMARY KEY,
    nom          TEXT NOT NULL,
    type         TEXT NOT NULL CHECK (type IN ('fineweb', 'rss', 'seed', 'wet')),
    url          TEXT,
    priorite     INT  NOT NULL DEFAULT 2,           -- 1 = haute, 3 = basse
    statut       TEXT NOT NULL DEFAULT 'active' CHECK (statut IN ('active', 'en_pause', 'abandonnee')),
    decision_le  TIMESTAMP DEFAULT now(),
    commentaire  TEXT
);

INSERT INTO sources (source_id, nom, type, url, priorite, commentaire) VALUES
  ('fineweb_ary', 'FineWeb-2 (ary_Arab)',        'fineweb', 'https://huggingface.co/datasets/HuggingFaceFW/fineweb-2', 1, 'web brut annoté arabe marocain'),
  ('rss_hespress', 'Hespress (RSS arabe)',        'rss',     'https://www.hespress.com/feed',                         2, 'actualité, surtout arabe standard'),
  ('rss_le360',    'Le360 (RSS)',                 'rss',     'https://ar.le360.ma/rss',                               3, 'actualité'),
  ('seed',         'Échantillon annoté (seed)',   'seed',    NULL,                                                    1, 'phrases de démonstration'),
  ('commoncrawl_wet', 'Common Crawl (fichiers WET)', 'wet', 'https://data.commoncrawl.org/',                       2, 'web brut, ingéré par NiFi')
ON CONFLICT (source_id) DO NOTHING;

ALTER TABLE sources REPLICA IDENTITY FULL;   -- Debezium : l'ancienne ligne complète dans les événements

-- À lancer UNE fois sur une base créée avec la version 1 (le fichier init.sql ne s'exécute qu'à la création)
ALTER TABLE sources DROP CONSTRAINT IF EXISTS sources_type_check;
ALTER TABLE sources ADD CONSTRAINT sources_type_check CHECK (type IN ('fineweb', 'rss', 'seed', 'wet'));
INSERT INTO sources (source_id, nom, type, url, priorite, commentaire) VALUES
  ('commoncrawl_wet', 'Common Crawl (fichiers WET)', 'wet', 'https://data.commoncrawl.org/', 2, 'web brut, ingéré par NiFi')
ON CONFLICT (source_id) DO NOTHING;
ALTER TABLE sources REPLICA IDENTITY FULL;   -- Debezium : l'ancienne ligne complète dans les événements

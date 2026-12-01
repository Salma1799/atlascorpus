"""Producteur Kafka : envoie des documents bruts dans le topic raw.web.

Sources (selon le registre PostgreSQL, seules les sources 'active' sont envoyées) :
  - fineweb_ary : data/raw/fineweb_ary.jsonl (téléchargé par scripts/download_data.py)
  - rss_*       : flux RSS listés dans le registre (feedparser)
  - seed        : documents de démonstration générés à partir de data/seed (avec données personnelles
                  factices pour tester le masquage RGPD)

Le décideur change le statut d'une source dans PostgreSQL -> le producteur en tient compte
au tour suivant (boucle de décision).
"""
import argparse, csv, hashlib, json, os, random, time
from datetime import datetime, timezone
from kafka import KafkaProducer
from config import settings as S

FAKE_PII = [" Contact : ahmed.benali@gmail.com", " Appelez le 06 12 34 56 78", " CIN : BK123456",
            " tel +212 661-234567", ""]


def active_sources():
    try:
        import psycopg2
        with psycopg2.connect(**S.PG) as c, c.cursor() as cur:
            cur.execute("SELECT source_id, type, url FROM sources WHERE statut = 'active'")
            return {r[0]: {"type": r[1], "url": r[2]} for r in cur.fetchall()}
    except Exception as e:
        print(f"[registre] indisponible ({e}) -> toutes les sources")
        return {"fineweb_ary": {"type": "fineweb"}, "seed": {"type": "seed"}}


def fineweb_docs():
    path = os.path.join(S.DATA_RAW, "fineweb_ary.jsonl")
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            d = json.loads(line)
            yield {"source_id": "fineweb_ary", "url": d.get("url") or f"fineweb://{d['id']}", "text": d["text"]}


def seed_docs():
    rows = list(csv.DictReader(open(os.path.join(S.DATA_SEED, "lid_seed.csv"), encoding="utf-8")))
    by = {}
    for r in rows:
        by.setdefault(r["label"], []).append(r["text"])
    i = 0
    while True:
        lab = random.choices(["darija", "msa", "autre"], weights=[0.5, 0.3, 0.2])[0]
        txt = ". ".join(random.sample(by[lab], k=min(3, len(by[lab]))))
        if random.random() < 0.3:
            txt += random.choice(FAKE_PII)
        if random.random() < 0.05:
            txt = "ok"                                   # document trop court -> quarantaine
        i += 1
        # quelques URL répétées -> doublons pour tester le dédoublonnage Gold
        yield {"source_id": "seed", "url": f"seed://doc/{i % 400}", "text": txt}


def rss_docs(source_id, url):
    try:
        import feedparser
        for e in feedparser.parse(url).entries:
            txt = f"{e.get('title', '')}. {e.get('summary', '')}"
            yield {"source_id": source_id, "url": e.get("link", url), "text": txt}
    except Exception as e:
        print(f"[rss] {source_id} : {e}")


def to_message(d):
    now = datetime.now(timezone.utc).isoformat()
    doc_id = hashlib.sha1(f"{d['url']}|{d['text'][:200]}".encode()).hexdigest()[:16]
    return {"doc_id": doc_id, "source_id": d["source_id"], "url": d["url"], "text": d["text"], "collected_at": now}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=20, help="messages par seconde")
    ap.add_argument("--max", type=int, default=0, help="arrêt après N messages (0 = infini)")
    a = ap.parse_args()

    for attempt in range(30):
        try:
            prod = KafkaProducer(bootstrap_servers=S.KAFKA_BOOTSTRAP,
                                 value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                                 key_serializer=lambda k: k.encode("utf-8"))
            break
        except Exception as e:
            print(f"Kafka pas prêt ({e}), nouvel essai..."); time.sleep(5)

    fw, seed, sent, last_check, last_rss = fineweb_docs(), seed_docs(), 0, 0, 0
    sources = active_sources()
    while True:
        if time.time() - last_check > 30:                 # relit les décisions du registre
            sources, last_check = active_sources(), time.time()
            print(f"[registre] sources actives : {sorted(sources)}")
        batch = []
        if "fineweb_ary" in sources and fw is not None:
            d = next(fw, None)
            if d is None:
                fw = None
            else:
                batch.append(d)
        if "seed" in sources:
            batch.append(next(seed))
        if time.time() - last_rss > 600:                  # RSS toutes les 10 minutes
            for sid, meta in sources.items():
                if meta["type"] == "rss" and meta.get("url"):
                    batch.extend(rss_docs(sid, meta["url"]))
            last_rss = time.time()
        for d in batch:
            m = to_message(d)
            prod.send(S.KAFKA_TOPIC, key=m["source_id"], value=m)
            sent += 1
        if sent and sent % 500 < len(batch):
            print(f"{sent} messages envoyés")
        if a.max and sent >= a.max:
            break
        time.sleep(len(batch) / a.rate if batch else 2)
    prod.flush()


if __name__ == "__main__":
    main()

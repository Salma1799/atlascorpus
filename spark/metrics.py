"""Métriques temps réel pour Prometheus (via Pushgateway) -> tableaux de bord Grafana.

Sans dépendance : on envoie le format texte de Prometheus par HTTP.
Métriques publiées (job « atlas_stream ») :
  atlas_input_rows_per_second{query}      débit d'entrée de chaque requête streaming
  atlas_processed_rows_per_second{query}  débit de traitement
  atlas_batch_duration_seconds{query}     durée du dernier micro-lot (retard si > intervalle)
  atlas_kafka_offsets_behind{query}       retard sur Kafka (messages pas encore lus)
  atlas_batch_rows{layer}                 lignes écrites au dernier lot par couche
  atlas_ge_success                        1 si Great Expectations est passé au dernier lot
"""
import urllib.request
from config import settings as S


def _fmt(name, value, labels=None):
    lab = ",".join(f'{k}="{v}"' for k, v in (labels or {}).items())
    return f"{name}{{{lab}}} {float(value)}\n" if lab else f"{name} {float(value)}\n"


_WARNED = {"done": False}


def push(lines: str, group: str = "atlas_stream") -> None:
    if not S.PUSHGATEWAY_URL or not lines:
        return
    try:
        req = urllib.request.Request(f"{S.PUSHGATEWAY_URL}/metrics/job/{group}", data=lines.encode(),
                                     method="PUT", headers={"Content-Type": "text/plain"})
        urllib.request.urlopen(req, timeout=3).close()
    except Exception as e:                       # le monitoring ne doit jamais casser le pipeline
        if not _WARNED["done"]:
            print(f"[metrics] Pushgateway indisponible ({e}) : m?triques d?sactiv?es")
            _WARNED["done"] = True


def push_query_progress(queries) -> None:
    lines = ""
    for q in queries:
        p = q.lastProgress
        if not p:
            continue
        name = p.get("name") or q.name or "query"
        lines += _fmt("atlas_input_rows_per_second", p.get("inputRowsPerSecond") or 0, {"query": name})
        lines += _fmt("atlas_processed_rows_per_second", p.get("processedRowsPerSecond") or 0, {"query": name})
        lines += _fmt("atlas_batch_duration_seconds", (p.get("durationMs", {}).get("triggerExecution") or 0) / 1000,
                      {"query": name})
        for src in p.get("sources", []):
            behind = (src.get("metrics") or {}).get("maxOffsetsBehindLatest")
            if behind is not None:
                lines += _fmt("atlas_kafka_offsets_behind", behind, {"query": name})
    push(lines, "atlas_stream_queries")


def push_batch(rows_by_layer: dict, ge_success) -> None:
    lines = "".join(_fmt("atlas_batch_rows", v, {"layer": k}) for k, v in rows_by_layer.items())
    lines += _fmt("atlas_ge_success", 1 if ge_success else 0)
    push(lines, "atlas_stream_batches")

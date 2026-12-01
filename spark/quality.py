"""Validation Great Expectations à l'entrée de Silver (un rapport JSON par micro-lot)."""
import json, os
from datetime import datetime, timezone
from config import settings as S
from spark.transforms import EMAIL_RE


def validate_batch(pdf, batch_id: int) -> dict:
    """Valide un échantillon pandas du micro-lot ; renvoie un résumé et écrit le rapport détaillé."""
    summary = {"batch_id": int(batch_id), "checked_at": datetime.now(timezone.utc).isoformat(),
               "n_rows": int(len(pdf)), "success": None, "n_expectations": 0, "n_failed": 0}
    if len(pdf) == 0:
        return summary
    try:
        import great_expectations as gx
        g = gx.from_pandas(pdf)
        g.expect_column_values_to_not_be_null("doc_id")
        g.expect_column_values_to_not_be_null("text")
        g.expect_column_values_to_not_be_null("url")
        g.expect_column_values_to_be_unique("doc_id", mostly=0.95)
        g.expect_column_value_lengths_to_be_between("text", min_value=S.MIN_TEXT_LENGTH, mostly=0.9)
        g.expect_column_values_to_not_match_regex("text", EMAIL_RE)
        g.expect_column_values_to_be_in_set("ecriture", ["arabe", "latin"])
        res = g.validate()
        d = res.to_json_dict()
        summary.update(success=bool(d["success"]), n_expectations=len(d["results"]),
                       n_failed=sum(1 for r in d["results"] if not r["success"]))
        out = os.path.join(S.REPORTS, "quality")
        os.makedirs(out, exist_ok=True)
        with open(os.path.join(out, f"batch_{batch_id:06d}.json"), "w") as f:
            json.dump(d, f, indent=1, default=str)
    except Exception as e:      # la qualité ne doit jamais arrêter le streaming
        summary["error"] = str(e)[:300]
    return summary

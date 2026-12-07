"""Sérialisation Avro + Schema Registry, sans dépendance externe.

Format « Confluent wire format » : octet magique 0 + identifiant du schéma (4 octets) + données Avro.
Le schéma est enregistré dans le Schema Registry (sujet raw.web-value) et versionné :
un producteur ne peut pas envoyer un message qui ne respecte pas le schéma.
"""
import json, struct, urllib.request

RAW_WEB_SCHEMA = {
    "type": "record", "name": "RawWebDocument", "namespace": "ma.atlascorpus",
    "doc": "Document brut collecté (web, RSS, échantillon) avant tout traitement",
    "fields": [
        {"name": "doc_id", "type": "string"},
        {"name": "source_id", "type": "string"},
        {"name": "url", "type": "string"},
        {"name": "text", "type": "string"},
        {"name": "collected_at", "type": "string", "doc": "ISO-8601 UTC"},
    ],
}
FIELDS = [f["name"] for f in RAW_WEB_SCHEMA["fields"]]


def _zigzag_varint(n: int) -> bytes:
    n = (n << 1) ^ (n >> 63)
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def encode(record: dict, schema_id: int) -> bytes:
    """Encode un enregistrement (champs string uniquement) au format Avro Confluent."""
    body = bytearray()
    for name in FIELDS:
        data = str(record.get(name) or "").encode("utf-8")
        body += _zigzag_varint(len(data)) + data
    return b"\x00" + struct.pack(">I", schema_id) + bytes(body)


def register_schema(registry_url: str, subject: str = "raw.web-value") -> int:
    """Enregistre (ou retrouve) le schéma et renvoie son identifiant."""
    payload = json.dumps({"schema": json.dumps(RAW_WEB_SCHEMA)}).encode()
    req = urllib.request.Request(f"{registry_url}/subjects/{subject}/versions", data=payload,
                                 headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r)["id"]

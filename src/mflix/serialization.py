"""Serialização fiel de documentos BSON -> linha JSON (JSON Lines) + hash do registro."""
from __future__ import annotations

import datetime as dt
import decimal
import hashlib
import json
from typing import Any, Tuple

import bson
from bson import json_util


def encode_value(o: Any) -> Any:
    """`default` do json.dumps para tipos BSON.

    ObjectId -> str (relacionamentos preservados como referência, ver SAMPLE_MFLIX.md);
    datetime -> ISO-8601 UTC com sufixo 'Z' (ms); Decimal128/Decimal -> str (sem perda de precisão);
    binário -> hex.
    """
    if isinstance(o, bson.ObjectId):
        return str(o)
    if isinstance(o, dt.datetime):
        if o.tzinfo is not None:
            o = o.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return o.isoformat(timespec="milliseconds") + "Z"
    if isinstance(o, dt.date):
        return o.isoformat()
    if isinstance(o, (bson.Decimal128, decimal.Decimal)):
        return str(o)
    if isinstance(o, (bytes, bytearray)):  # inclui bson.Binary
        return bytes(o).hex()
    if isinstance(o, (set, frozenset)):
        return sorted(o, key=str)
    return str(o)


def to_json_line(doc: dict) -> Tuple[str, bool]:
    """Converte o documento em UMA linha JSON. Retorna (linha, usou_fallback).

    NaN/Infinity não são JSON válido (e o Spark rejeitaria a linha); nesse caso usa-se o
    Extended JSON canônico do BSON, que representa esses valores sem perda. Nada é descartado.
    """
    try:
        line = json.dumps(doc, default=encode_value, ensure_ascii=False, allow_nan=False,
                          separators=(",", ":"))
        return line, False
    except ValueError:
        line = json_util.dumps(doc, json_options=json_util.CANONICAL_JSON_OPTIONS,
                               ensure_ascii=False, separators=(",", ":"))
        return line.replace("\n", " ").replace("\r", " "), True


def record_hash(line: str) -> str:
    """SHA-256 (hex) da linha JSON em UTF-8 — idêntico ao `sha2(value, 256)` do Spark."""
    return hashlib.sha256(line.encode("utf-8")).hexdigest()

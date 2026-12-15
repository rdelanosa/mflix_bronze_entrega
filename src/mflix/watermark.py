"""Watermark: parse/format/comparação e rastreamento do maior valor visto na extração."""
from __future__ import annotations

import datetime as dt
import re
from typing import Any, Optional

DATETIME = "datetime"
STRING = "string"
DEFAULT_STRING_FORMAT = r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}"


class WatermarkError(ValueError):
    pass


def get_path(doc: dict, path: str) -> Any:
    """Acesso por caminho pontuado ('a.b.c'); retorna None se algum nível não existir."""
    cur: Any = doc
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


def normalize_value(raw: Any, wm_type: str, string_format: str = DEFAULT_STRING_FORMAT) -> Optional[Any]:
    """Valor comparável (datetime naive UTC ou str) ou None se ausente/inválido para o tipo."""
    if raw is None:
        return None
    if wm_type == DATETIME:
        if isinstance(raw, dt.datetime):
            return raw.astimezone(dt.timezone.utc).replace(tzinfo=None) if raw.tzinfo else raw
        return None
    if wm_type == STRING:
        if isinstance(raw, str) and re.match(string_format, raw):
            return raw
        return None
    raise WatermarkError(f"tipo de watermark desconhecido: {wm_type}")


def format_watermark(value: Any, wm_type: str) -> Optional[str]:
    if value is None:
        return None
    if wm_type == DATETIME:
        return value.isoformat(timespec="milliseconds") + "Z"
    return str(value)


def parse_watermark(text: Optional[str], wm_type: str) -> Optional[Any]:
    if text is None or text == "":
        return None
    if wm_type == DATETIME:
        try:
            return dt.datetime.fromisoformat(text.rstrip("Z"))
        except ValueError as exc:
            raise WatermarkError(f"watermark datetime inválida: {text!r}") from exc
    if wm_type == STRING:
        return text
    raise WatermarkError(f"tipo de watermark desconhecido: {wm_type}")


def build_filter(field: Optional[str], value: Optional[Any]) -> dict:
    """Filtro Mongo da carga incremental: somente registros ESTRITAMENTE após a watermark."""
    if not field or value is None:
        return {}
    return {field: {"$gt": value}}


class WatermarkTracker:
    """Acompanha o maior valor válido do campo watermark durante o streaming do cursor."""

    def __init__(self, field: Optional[str], wm_type: Optional[str], string_format: str = DEFAULT_STRING_FORMAT):
        self.field = field
        self.wm_type = wm_type
        self.string_format = string_format
        self.max_value: Optional[Any] = None
        self.invalid = 0   # presente mas inválido (tipo/formato inesperado)
        self.missing = 0   # campo ausente no documento

    @property
    def enabled(self) -> bool:
        return bool(self.field and self.wm_type)

    def observe(self, doc: dict) -> None:
        if not self.enabled:
            return
        raw = get_path(doc, self.field)  # type: ignore[arg-type]
        if raw is None:
            self.missing += 1
            return
        value = normalize_value(raw, self.wm_type, self.string_format)  # type: ignore[arg-type]
        if value is None:
            self.invalid += 1
            return
        if self.max_value is None or value > self.max_value:
            self.max_value = value

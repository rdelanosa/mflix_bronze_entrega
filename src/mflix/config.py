"""Carregamento e validação da configuração (YAML + JSON). Nada hardcoded no código (R1)."""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import yaml

VALID_MODES = ("full", "incremental")
VALID_WM_TYPES = ("datetime", "string")
_IDENT = re.compile(r"^[A-Za-z0-9_]+$")
_DEST = re.compile(r"^[A-Za-z0-9_]+\.[A-Za-z0-9_]+$")


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class CollectionConfig:
    collection: str
    modo_carga: str
    campo_watermark: Optional[str]
    tipo_watermark: Optional[str]
    destino: str                         # <schema>.<tabela>, ex.: bronze.movies
    exclude_fields: Tuple[str, ...] = ()
    required_fields: Tuple[str, ...] = ()
    justificativa: str = ""

    @property
    def projection(self) -> Optional[Dict[str, int]]:
        """Projection (pushdown) de exclusão: o Mongo nem envia estes campos pela rede."""
        return {f: 0 for f in self.exclude_fields} or None

    @property
    def table_name(self) -> str:
        return self.destino.split(".", 1)[1]

    @property
    def schema_name(self) -> str:
        return self.destino.split(".", 1)[0]


@dataclass(frozen=True)
class SourceConfig:
    database: str
    source_path_label: str
    secret_scope: str
    secret_key: str
    server_selection_timeout_ms: int = 15000
    socket_timeout_ms: int = 300000
    max_pool_size: int = 10
    batch_size: int = 5000
    max_docs_per_file: int = 100000
    max_workers: int = 2
    exact_count: bool = True
    retry_max_attempts: int = 5
    retry_base_delay_sec: float = 2.0
    retry_max_delay_sec: float = 60.0


@dataclass(frozen=True)
class TargetConfig:
    catalog: str
    landing_schema: str = "landing"
    landing_volume: str = "mflix"
    bronze_schema: str = "bronze"
    manifest_table: str = "ingestion_manifest"
    control_table: str = "control_ingestion_log"
    quarantine_table: str = "quarantine_ingestion"
    checkpoint_dir: str = "_checkpoints"
    write_partitions: int = 1
    max_files_per_trigger: int = 1000

    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.landing_schema}/{self.landing_volume}"

    def landing_dir(self, collection: str) -> str:
        return f"{self.volume_root}/{collection}"

    def checkpoint(self, collection: str) -> str:
        return f"{self.volume_root}/{self.checkpoint_dir}/{collection}/bronze"

    @property
    def manifest_fqn(self) -> str:
        return f"{self.catalog}.{self.landing_schema}.{self.manifest_table}"

    @property
    def control_fqn(self) -> str:
        return f"{self.catalog}.{self.bronze_schema}.{self.control_table}"

    @property
    def quarantine_fqn(self) -> str:
        return f"{self.catalog}.{self.bronze_schema}.{self.quarantine_table}"

    def table_fqn(self, destino: str) -> str:
        return f"{self.catalog}.{destino}"


@dataclass(frozen=True)
class QualityConfig:
    divergence_warn_pct: float = 0.0
    divergence_fail_pct: float = 1.0
    null_key_fail_pct: float = 1.0


@dataclass(frozen=True)
class PipelineConfig:
    source: SourceConfig
    target: TargetConfig
    quality: QualityConfig
    collections: Dict[str, CollectionConfig] = field(default_factory=dict)

    def select(self, only: Optional[Sequence[str]] = None) -> List[CollectionConfig]:
        if not only:
            return list(self.collections.values())
        unknown = [c for c in only if c not in self.collections]
        if unknown:
            raise ConfigError(f"coleção(ões) não configurada(s): {unknown}. Disponíveis: {list(self.collections)}")
        return [self.collections[c] for c in only]


def _build_collection(name: str, raw: Dict[str, Any]) -> CollectionConfig:
    if not _IDENT.match(name):
        raise ConfigError(f"nome de coleção inválido: {name!r}")
    mode = raw.get("modo_carga")
    if mode not in VALID_MODES:
        raise ConfigError(f"{name}: modo_carga deve ser um de {VALID_MODES}, veio {mode!r}")
    wm_field, wm_type = raw.get("campo_watermark"), raw.get("tipo_watermark")
    if mode == "incremental":
        if not wm_field:
            raise ConfigError(f"{name}: carga incremental exige campo_watermark")
        if wm_type not in VALID_WM_TYPES:
            raise ConfigError(f"{name}: tipo_watermark deve ser um de {VALID_WM_TYPES}")
    destino = raw.get("destino") or f"bronze.{name}"
    if not _DEST.match(destino):
        raise ConfigError(f"{name}: destino deve ser '<schema>.<tabela>', veio {destino!r}")
    return CollectionConfig(
        collection=name, modo_carga=mode, campo_watermark=wm_field, tipo_watermark=wm_type,
        destino=destino, exclude_fields=tuple(raw.get("exclude_fields", [])),
        required_fields=tuple(raw.get("required_fields", [])), justificativa=raw.get("justificativa", ""),
    )


def load_config(pipeline_yaml: str | Path, collections_json: str | Path,
                overrides: Optional[Dict[str, Any]] = None) -> PipelineConfig:
    """Lê os dois arquivos e valida. `overrides` aceita: catalog, database."""
    overrides = {k: v for k, v in (overrides or {}).items() if v not in (None, "")}
    y = yaml.safe_load(Path(pipeline_yaml).read_text(encoding="utf-8"))
    j = json.loads(Path(collections_json).read_text(encoding="utf-8"))

    src, ext, conn, rty = y["source"], y["source"].get("extraction", {}), y["source"].get("connection", {}), y["source"].get("retry", {})
    source = SourceConfig(
        database=overrides.get("database") or j.get("database") or src["database"],
        source_path_label=src.get("source_path_label", "mongodb_atlas"),
        secret_scope=src["secret_scope"], secret_key=src["secret_key"],
        server_selection_timeout_ms=int(conn.get("server_selection_timeout_ms", 15000)),
        socket_timeout_ms=int(conn.get("socket_timeout_ms", 300000)),
        max_pool_size=int(conn.get("max_pool_size", 10)),
        batch_size=int(ext.get("batch_size", 5000)),
        max_docs_per_file=int(ext.get("max_docs_per_file", 100000)),
        max_workers=int(ext.get("max_workers", 2)),
        exact_count=bool(ext.get("exact_count", True)),
        retry_max_attempts=int(rty.get("max_attempts", 5)),
        retry_base_delay_sec=float(rty.get("base_delay_sec", 2)),
        retry_max_delay_sec=float(rty.get("max_delay_sec", 60)),
    )
    t = y["target"]
    target = TargetConfig(
        catalog=overrides.get("catalog") or t["catalog"],
        landing_schema=t.get("landing_schema", "landing"), landing_volume=t.get("landing_volume", "mflix"),
        bronze_schema=t.get("bronze_schema", "bronze"), manifest_table=t.get("manifest_table", "ingestion_manifest"),
        control_table=t.get("control_table", "control_ingestion_log"),
        quarantine_table=t.get("quarantine_table", "quarantine_ingestion"),
        checkpoint_dir=t.get("checkpoint_dir", "_checkpoints"),
        write_partitions=int(t.get("write_partitions", 1)),
        max_files_per_trigger=int(t.get("max_files_per_trigger", 1000)),
    )
    for ident in (target.catalog, target.landing_schema, target.landing_volume, target.bronze_schema,
                  target.manifest_table, target.control_table, target.quarantine_table):
        if not _IDENT.match(ident):
            raise ConfigError(f"identificador inválido na seção target: {ident!r}")
    q = y.get("quality", {})
    quality = QualityConfig(float(q.get("divergence_warn_pct", 0.0)), float(q.get("divergence_fail_pct", 1.0)),
                            float(q.get("null_key_fail_pct", 1.0)))
    collections = {name: _build_collection(name, raw) for name, raw in j["collections"].items()}
    if not collections:
        raise ConfigError("collections.json não define nenhuma coleção")
    return PipelineConfig(source=source, target=target, quality=quality, collections=collections)

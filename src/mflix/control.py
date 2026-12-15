"""CONTROL: manifesto de extração (landing), log de execuções (R5) e watermark persistida."""
from __future__ import annotations

import datetime as dt
import json
from typing import Any, Dict, List, Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import PipelineConfig
from .extractor import ExtractionResult

MANIFEST_SCHEMA = (
    "_ingestion_id STRING, collection STRING, database STRING, load_type STRING, watermark_field STRING, "
    "watermark_tipo STRING, watermark_inicial STRING, watermark_final STRING, qtd_lida_origem BIGINT, "
    "qtd_origem_total BIGINT, qtd_arquivos INT, arquivos ARRAY<STRING>, projection STRING, "
    "start_time TIMESTAMP, end_time TIMESTAMP, status STRING, mensagem STRING, notas STRING"
)

LOG_SCHEMA = (
    "_ingestion_id STRING, collection STRING, database STRING, load_type STRING, watermark_field STRING, "
    "watermark_inicial STRING, watermark_final STRING, qtd_lida_origem BIGINT, qtd_gravada_destino BIGINT, "
    "qtd_duplicada_ignorada BIGINT, qtd_quarentena BIGINT, qtd_duplicidade_lote BIGINT, "
    "pct_nulos_source_id DOUBLE, qtd_origem_total BIGINT, qtd_bronze_ids_distintos BIGINT, "
    "divergencia_pct DOUBLE, start_time TIMESTAMP, end_time TIMESTAMP, duracao_seg DOUBLE, "
    "status STRING, mensagem_erro STRING"
)
_LOG_COLS = [c.strip().split(" ")[0] for c in LOG_SCHEMA.split(",")]
_MANIFEST_COLS = [c.strip().split(" ")[0] for c in MANIFEST_SCHEMA.replace("ARRAY<STRING>", "ARRAY").split(",")]

QUARANTINE_SCHEMA = (
    "_ingestion_id STRING, _ingestion_timestamp TIMESTAMP, _source_path STRING, _load_type STRING, "
    "_source_database STRING, _source_collection STRING, _source_file STRING, raw_line STRING, "
    "reason STRING, _ingestion_date DATE"
)

_APPEND_ONLY = "TBLPROPERTIES ('delta.appendOnly'='true')"


class ControlStore:
    def __init__(self, spark: SparkSession, cfg: PipelineConfig):
        self.spark, self.cfg = spark, cfg
        self.t = cfg.target

    # ------------------------------------------------------------------ DDL
    def ensure_tables(self) -> None:
        s, t = self.spark, self.t
        s.sql(f"CREATE SCHEMA IF NOT EXISTS {t.catalog}.{t.landing_schema}")
        s.sql(f"CREATE SCHEMA IF NOT EXISTS {t.catalog}.{t.bronze_schema}")
        s.sql(f"CREATE VOLUME IF NOT EXISTS {t.catalog}.{t.landing_schema}.{t.landing_volume}")
        s.sql(f"CREATE TABLE IF NOT EXISTS {t.manifest_fqn} ({MANIFEST_SCHEMA}) USING DELTA {_APPEND_ONLY}")
        s.sql(f"CREATE TABLE IF NOT EXISTS {t.control_fqn} ({LOG_SCHEMA}) USING DELTA {_APPEND_ONLY}")
        s.sql(f"CREATE TABLE IF NOT EXISTS {t.quarantine_fqn} ({QUARANTINE_SCHEMA}) USING DELTA "
              f"PARTITIONED BY (_ingestion_date) {_APPEND_ONLY}")

    # ------------------------------------------------------------ watermark
    def last_watermark(self, collection: str) -> Optional[str]:
        """Última watermark persistida (maior `end_time` entre extrações EXTRACTED com watermark)."""
        rows = (self.spark.table(self.t.manifest_fqn)
                .where((F.col("collection") == collection) & (F.col("status") == "EXTRACTED")
                       & F.col("watermark_final").isNotNull())
                .orderBy(F.col("end_time").desc()).limit(1).select("watermark_final").collect())  # 1 linha
        return rows[0][0] if rows else None

    # ------------------------------------------------------------- manifest
    def append_manifest(self, results: List[ExtractionResult]) -> None:
        rows = [(r.ingestion_id, r.collection, r.database, r.load_type, r.watermark_field, r.watermark_tipo,
                 r.watermark_inicial, r.watermark_final, int(r.qtd_lida_origem), int(r.qtd_origem_total),
                 len(r.files), list(r.files), json.dumps(r.projection) if r.projection else None,
                 r.start_time, r.end_time, r.status, r.mensagem or None,
                 json.dumps({**r.notas, "warnings": r.warnings}, ensure_ascii=False)) for r in results]
        if rows:
            self.spark.createDataFrame(rows, schema=MANIFEST_SCHEMA).write.format("delta").mode("append") \
                .saveAsTable(self.t.manifest_fqn)

    def pending_runs(self, only: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """Extrações EXTRACTED ainda sem linha no control_ingestion_log (pendentes de carga Bronze)."""
        m = self.spark.table(self.t.manifest_fqn).where(F.col("status") == "EXTRACTED")
        if only:
            m = m.where(F.col("collection").isin(only))
        done = self.spark.table(self.t.control_fqn).select("_ingestion_id", "collection")
        pending = m.join(done, ["_ingestion_id", "collection"], "left_anti").orderBy("start_time")
        return [r.asDict() for r in pending.collect()]  # 1 linha por coleção por execução (dezenas no máx.)

    # ------------------------------------------------------------------ log
    def write_log(self, rows: List[Dict[str, Any]]) -> None:
        if not rows:
            return
        data = [tuple(r.get(c) for c in _LOG_COLS) for r in rows]
        self.spark.createDataFrame(data, schema=LOG_SCHEMA).write.format("delta").mode("append") \
            .saveAsTable(self.t.control_fqn)


def failed_log_row(r: ExtractionResult) -> Dict[str, Any]:
    """Linha de log para extração que falhou (R5: status FAILED + mensagem_erro)."""
    return {
        "_ingestion_id": r.ingestion_id, "collection": r.collection, "database": r.database,
        "load_type": r.load_type, "watermark_field": r.watermark_field,
        "watermark_inicial": r.watermark_inicial, "watermark_final": r.watermark_final,
        "qtd_lida_origem": 0, "qtd_gravada_destino": 0, "qtd_duplicada_ignorada": 0, "qtd_quarentena": 0,
        "qtd_duplicidade_lote": 0, "pct_nulos_source_id": 0.0, "qtd_origem_total": 0,
        "qtd_bronze_ids_distintos": 0, "divergencia_pct": None, "start_time": r.start_time,
        "end_time": r.end_time, "duracao_seg": round((r.end_time - r.start_time).total_seconds(), 3),
        "status": "FAILED", "mensagem_erro": r.mensagem[:1000],
    }

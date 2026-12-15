"""LOAD: Landing (Volume, JSON Lines) -> Bronze (Delta append-only) com Auto Loader.

Decisões (detalhadas no README):
  * Bronze guarda o documento COMO VEIO em `document` (string JSON) + `_source_id` + `_record_hash`
    + colunas de controle -> imune a schema drift; a tipagem acontece na Silver (from_json/VARIANT).
  * Linha inválida (JSON quebrado / sem _id) NUNCA é descartada: vai para `quarantine_ingestion`.
  * Idempotência em 3 camadas: (1) checkpoint do Auto Loader (arquivo já lido não é relido);
    (2) anti-join por (_source_id, _record_hash) contra a Bronze (replay/reset de checkpoint/full load
    repetido não duplica; registro alterado na origem entra como NOVA versão); (3) txnAppId/txnVersion
    do Delta nas escritas do foreachBatch (retry do micro-batch não duplica).
  * Tabela `delta.appendOnly=true`: nada é atualizado/removido na Bronze.
"""
from __future__ import annotations

import datetime as dt
import logging
from typing import Dict, Iterable, List, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import CollectionConfig, PipelineConfig
from .quality import RunMetrics

log = logging.getLogger("mflix.bronze")

UUID_RE = r"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
TS_RE = r"_(\d{8}T\d{6}Z)_"

BRONZE_COLUMNS = ["_source_id", "document", "_record_hash", "_ingestion_id", "_ingestion_timestamp",
                  "_source_path", "_load_type", "_source_database", "_source_collection", "_source_file",
                  "_ingestion_date"]
QUARANTINE_COLUMNS = ["_ingestion_id", "_ingestion_timestamp", "_source_path", "_load_type", "_source_database",
                      "_source_collection", "_source_file", "raw_line", "reason", "_ingestion_date"]

BRONZE_DDL = """CREATE TABLE IF NOT EXISTS {fqn} (
  _source_id STRING NOT NULL COMMENT 'ObjectId/_id do documento de origem (como string)',
  document STRING COMMENT 'documento BSON serializado como JSON, exatamente como veio (sem a projection de segurança)',
  _record_hash STRING COMMENT 'sha256 da linha JSON (detecta mudança de conteúdo entre cargas)',
  _ingestion_id STRING COMMENT 'UUID da execução (run id) que extraiu o registro',
  _ingestion_timestamp TIMESTAMP COMMENT 'timestamp UTC da gravação na Bronze',
  _source_path STRING COMMENT 'sistema de origem',
  _load_type STRING COMMENT 'full | incremental',
  _source_database STRING,
  _source_collection STRING,
  _source_file STRING COMMENT 'arquivo da landing de onde o registro veio',
  _ingestion_date DATE COMMENT 'data de ingestão (partição)'
) USING DELTA
PARTITIONED BY (_ingestion_date)
TBLPROPERTIES ('delta.appendOnly'='true', 'delta.autoOptimize.optimizeWrite'='true',
               'delta.autoOptimize.autoCompact'='true')"""


def _with_controls(df: DataFrame, *, collection: str, database: str, source_path: str, load_type: str,
                   ingestion_ts: dt.datetime) -> DataFrame:
    return (df.withColumn("_ingestion_timestamp", F.lit(ingestion_ts))
              .withColumn("_source_path", F.lit(source_path))
              .withColumn("_load_type", F.lit(load_type))
              .withColumn("_source_database", F.lit(database))
              .withColumn("_source_collection", F.lit(collection))
              .withColumn("_ingestion_date", F.to_date(F.lit(ingestion_ts))))


def prepare_batch(raw: DataFrame, *, collection: str, database: str, source_path: str, load_type: str,
                  ingestion_ts: dt.datetime) -> Tuple[DataFrame, DataFrame]:
    """Separa linhas válidas (-> Bronze) de inválidas (-> quarentena). Função pura sobre DataFrames.

    `raw` precisa ter as colunas `value` (linha JSON) e `_source_file` (caminho do arquivo).
    """
    parsed = (raw
              .withColumn("_ingestion_id", F.regexp_extract("_source_file", UUID_RE, 1))
              .withColumn("_parsed", F.from_json(F.col("value"), "_id string, _corrupt_record string",
                                                 {"columnNameOfCorruptRecord": "_corrupt_record"}))
              .withColumn("_source_id", F.col("_parsed._id"))
              .withColumn("reason",
                          F.when(F.col("_parsed._corrupt_record").isNotNull() | F.col("_parsed").isNull(),
                                 F.lit("INVALID_JSON"))
                           .when(F.col("_source_id").isNull() | (F.col("_source_id") == ""), F.lit("MISSING_ID"))))
    ctl = dict(collection=collection, database=database, source_path=source_path, load_type=load_type,
               ingestion_ts=ingestion_ts)
    valid = (_with_controls(parsed.where(F.col("reason").isNull()), **ctl)
             .withColumn("document", F.col("value"))
             .withColumn("_record_hash", F.sha2(F.col("value"), 256))
             .select(*BRONZE_COLUMNS))
    quarantine = (_with_controls(parsed.where(F.col("reason").isNotNull()), **ctl)
                  .withColumn("raw_line", F.col("value"))
                  .select(*QUARANTINE_COLUMNS))
    return valid, quarantine


def dedup_exact(valid: DataFrame) -> DataFrame:
    """Mantém 1 linha por (_source_id, _record_hash) — a mais antiga (por nome de arquivo)."""
    w = Window.partitionBy("_source_id", "_record_hash").orderBy("_source_file")
    return valid.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


class BronzeLoader:
    def __init__(self, spark: SparkSession, cfg: PipelineConfig):
        self.spark, self.cfg, self.t = spark, cfg, cfg.target
        self.spark.conf.set("spark.sql.session.timeZone", "UTC")

    def ensure_table(self, cc: CollectionConfig) -> str:
        fqn = self.t.table_fqn(cc.destino)
        self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.t.catalog}.{cc.schema_name}")
        self.spark.sql(BRONZE_DDL.format(fqn=fqn))
        return fqn

    # ------------------------------------------------------------------ batch
    def _process_batch(self, cc: CollectionConfig, fqn: str, metrics: Dict[str, RunMetrics]):
        def handle(batch_df: DataFrame, batch_id: int) -> None:
            ingestion_ts = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
            batch_df = batch_df.withColumn("_run", F.regexp_extract("_source_file", UUID_RE, 1)) \
                               .withColumn("_ts", F.regexp_extract("_source_file", TS_RE, 1))
            # apenas (run, ts) distintos: poucas linhas -> collect justificado
            runs = sorted({(r["_ts"], r["_run"]) for r in batch_df.select("_ts", "_run").distinct().collect()})
            for _, run_id in runs:  # ordem cronológica de extração
                part = batch_df.where(F.col("_run") == run_id).select("value", "_source_file")
                m = metrics.setdefault(run_id, RunMetrics())
                valid, quarantine = prepare_batch(
                    part, collection=cc.collection, database=self.cfg.source.database,
                    source_path=self.cfg.source.source_path_label, load_type=cc.modo_carga,
                    ingestion_ts=ingestion_ts)

                n_landing = part.count()
                n_quar = quarantine.count()
                n_null_id = quarantine.where("reason = 'MISSING_ID'").count()
                agg = valid.agg(F.count("*").alias("n"), F.countDistinct("_source_id").alias("d")).first()
                n_valid, n_distinct = int(agg["n"]), int(agg["d"])

                cand = dedup_exact(valid)
                n_cand = cand.count()
                existing = self.spark.table(fqn).select("_source_id", "_record_hash")
                new_rows = cand.join(existing, ["_source_id", "_record_hash"], "left_anti")

                before = self.spark.table(fqn).where(F.col("_ingestion_id") == run_id).count()
                (new_rows.select(*BRONZE_COLUMNS).coalesce(self.t.write_partitions)
                 .write.format("delta").mode("append")
                 .option("txnAppId", f"bronze-{cc.collection}-{run_id}").option("txnVersion", int(batch_id))
                 .saveAsTable(fqn))
                after = self.spark.table(fqn).where(F.col("_ingestion_id") == run_id).count()
                inserted = after - before

                if n_quar:
                    (quarantine.coalesce(1).write.format("delta").mode("append")
                     .option("txnAppId", f"quarantine-{cc.collection}-{run_id}").option("txnVersion", int(batch_id))
                     .saveAsTable(self.t.quarantine_fqn))

                m.qtd_landing += n_landing
                m.qtd_quarentena += n_quar
                m.qtd_nulos_id += n_null_id
                m.qtd_dup_ids_lote += n_valid - n_distinct
                m.qtd_dup_exata_descartada += n_valid - n_cand
                m.qtd_inserida_passada += inserted
                m.qtd_previa_bronze += before
                m.qtd_ignorada_existente += n_cand - inserted
                log.info("[%s] batch %s run %s: landing=%d quarentena=%d inseridas=%d ignoradas=%d",
                         cc.collection, batch_id, run_id, n_landing, n_quar, inserted, n_cand - inserted)
        return handle

    # ------------------------------------------------------------------- load
    def load_collection(self, cc: CollectionConfig, pending: List[dict]) -> Dict[str, RunMetrics]:
        """Carrega os arquivos da coleção listados no manifesto e devolve métricas por execução pendente."""
        fqn = self.ensure_table(cc)
        metrics: Dict[str, RunMetrics] = {}
        for p in pending:
            metrics[p["_ingestion_id"]] = RunMetrics(qtd_lida_origem=int(p["qtd_lida_origem"] or 0),
                                                     qtd_origem_total=int(p["qtd_origem_total"] or 0))
        for p in pending:
            rid = p["_ingestion_id"]
            files = list(p.get("arquivos") or [])
            if not files or int(p["qtd_lida_origem"] or 0) == 0:
                continue
            m = metrics[rid]
            ingestion_ts = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
            raw = self.spark.read.text(files).withColumn("_source_file", F.col("_metadata.file_path"))
            valid, quarantine = prepare_batch(
                raw, collection=cc.collection, database=self.cfg.source.database,
                source_path=self.cfg.source.source_path_label, load_type=cc.modo_carga,
                ingestion_ts=ingestion_ts)
            n_landing = raw.count()
            n_quar = quarantine.count()
            n_null_id = quarantine.where("reason = 'MISSING_ID'").count()
            agg = valid.agg(F.count("*").alias("n"), F.countDistinct("_source_id").alias("d")).first()
            n_valid, n_distinct = int(agg["n"]), int(agg["d"])
            cand = dedup_exact(valid)
            n_cand = cand.count()
            existing = self.spark.table(fqn).select("_source_id", "_record_hash")
            new_rows = cand.join(existing, ["_source_id", "_record_hash"], "left_anti")
            before = self.spark.table(fqn).where(F.col("_ingestion_id") == rid).count()
            (new_rows.select(*BRONZE_COLUMNS).coalesce(self.t.write_partitions)
             .write.format("delta").mode("append")
             .option("txnAppId", f"bronze-{cc.collection}-{rid}").option("txnVersion", 0)
             .saveAsTable(fqn))
            after = self.spark.table(fqn).where(F.col("_ingestion_id") == rid).count()
            inserted = after - before
            if n_quar:
                (quarantine.coalesce(1).write.format("delta").mode("append")
                 .option("txnAppId", f"quarantine-{cc.collection}-{rid}").option("txnVersion", 0)
                 .saveAsTable(self.t.quarantine_fqn))
            m.qtd_landing += n_landing
            m.qtd_quarentena += n_quar
            m.qtd_nulos_id += n_null_id
            m.qtd_dup_ids_lote += n_valid - n_distinct
            m.qtd_dup_exata_descartada += n_valid - n_cand
            m.qtd_inserida_passada += inserted
            m.qtd_previa_bronze += before
            m.qtd_ignorada_existente += n_cand - inserted
            log.info("[%s] run %s: landing=%d quarentena=%d inseridas=%d ignoradas=%d",
                     cc.collection, rid, n_landing, n_quar, inserted, n_cand - inserted)

        # verificação independente pós-escrita
        ids = list(metrics)
        confirmed = {r["_ingestion_id"]: int(r["n"]) for r in
                     self.spark.table(fqn).where(F.col("_ingestion_id").isin(ids))
                     .groupBy("_ingestion_id").agg(F.count("*").alias("n")).collect()}
        distinct_ids = int(self.spark.table(fqn).agg(F.countDistinct("_source_id")).first()[0])
        for rid, m in metrics.items():
            m.qtd_gravada_destino = confirmed.get(rid, 0)
            m.bronze_ids_distintos = distinct_ids
        return metrics

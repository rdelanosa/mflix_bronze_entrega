"""Orquestração dos dois estágios: run_ingestion (extract -> landing) e run_bronze (load + controle)."""
from __future__ import annotations

import datetime as dt
import logging
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, List, Optional

from pyspark.sql import SparkSession

from .bronze_loader import BronzeLoader
from .config import PipelineConfig
from .control import ControlStore, failed_log_row
from .extractor import ExtractionResult, MongoExtractor, redact, utcnow
from .quality import FAILED, QualityThresholds, evaluate

log = logging.getLogger("mflix.pipeline")


def run_ingestion(spark: SparkSession, cfg: PipelineConfig, uri: str,
                  only: Optional[List[str]] = None) -> Dict[str, object]:
    """Extrai as coleções para a landing e registra o manifesto (watermark persistida)."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    control = ControlStore(spark, cfg)
    control.ensure_tables()
    colls = cfg.select(only)
    ingestion_id = str(uuid.uuid4())

    # watermarks lidas na thread principal (Spark), extração em threads (I/O bound, sem Spark)
    marks = {c.collection: (control.last_watermark(c.collection) if c.modo_carga == "incremental" else None)
             for c in colls}
    extractor = MongoExtractor(uri, cfg.source)
    try:
        with ThreadPoolExecutor(max_workers=max(1, cfg.source.max_workers)) as pool:
            futures = [pool.submit(extractor.extract, c, marks[c.collection], ingestion_id,
                                   cfg.target.landing_dir(c.collection)) for c in colls]
            results: List[ExtractionResult] = [f.result() for f in futures]
    finally:
        extractor.close()

    control.append_manifest(results)
    failed = [r for r in results if r.status == "FAILED"]
    control.write_log([failed_log_row(r) for r in failed])
    for r in results:
        print(f"[{r.status:9}] {r.collection:16} modo={r.load_type:11} lidos={r.qtd_lida_origem:>7} "
              f"origem_total={r.qtd_origem_total:>7} wm: {r.watermark_inicial} -> {r.watermark_final}")
    if failed:
        raise RuntimeError("extração falhou para: " + ", ".join(f"{r.collection} ({r.mensagem[:120]})" for r in failed))
    return {"ingestion_id": ingestion_id, "results": results}


def run_bronze(spark: SparkSession, cfg: PipelineConfig, only: Optional[List[str]] = None) -> List[dict]:
    """Carrega a landing na Bronze, reconcilia e grava control_ingestion_log (1 linha por coleção/execução)."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    control = ControlStore(spark, cfg)
    control.ensure_tables()
    th = QualityThresholds(cfg.quality.divergence_warn_pct, cfg.quality.divergence_fail_pct,
                           cfg.quality.null_key_fail_pct)
    loader = BronzeLoader(spark, cfg)
    pending_all = control.pending_runs(only)
    log_rows: List[dict] = []

    for cc in cfg.select(only):
        pending = [p for p in pending_all if p["collection"] == cc.collection]
        if not pending:
            continue
        try:
            metrics = loader.load_collection(cc, pending)
            error = None
        except Exception as exc:  # noqa: BLE001 - registrado como FAILED no log, sem abortar as demais coleções
            metrics, error = {}, redact(f"{type(exc).__name__}: {exc}", [])[:1000]
            log.error("[%s] carga Bronze falhou: %s", cc.collection, error)

        for p in pending:
            end = utcnow()
            base = {
                "_ingestion_id": p["_ingestion_id"], "collection": cc.collection, "database": p["database"],
                "load_type": p["load_type"], "watermark_field": p["watermark_field"],
                "watermark_inicial": p["watermark_inicial"], "watermark_final": p["watermark_final"],
                "qtd_lida_origem": int(p["qtd_lida_origem"] or 0), "qtd_origem_total": int(p["qtd_origem_total"] or 0),
                "start_time": p["start_time"], "end_time": end,
                "duracao_seg": round((end - p["start_time"]).total_seconds(), 3),
            }
            if error is not None:
                base.update(status=FAILED, mensagem_erro=error, qtd_gravada_destino=0, qtd_duplicada_ignorada=0,
                            qtd_quarentena=0, qtd_duplicidade_lote=0, pct_nulos_source_id=0.0,
                            qtd_bronze_ids_distintos=0, divergencia_pct=None)
                log_rows.append(base)
                continue
            m = metrics[p["_ingestion_id"]]
            warnings = [w for w in (p.get("mensagem") or "").split("; ") if w]
            status, msgs, derived = evaluate(m, th, warnings)
            base.update(
                status=status, mensagem_erro="; ".join(msgs) or None, qtd_gravada_destino=m.qtd_gravada_destino,
                qtd_duplicada_ignorada=m.qtd_ignorada_existente + m.qtd_dup_exata_descartada,
                qtd_quarentena=m.qtd_quarentena, qtd_duplicidade_lote=m.qtd_dup_ids_lote,
                pct_nulos_source_id=derived["pct_nulos_source_id"], qtd_bronze_ids_distintos=m.bronze_ids_distintos,
                divergencia_pct=derived["divergencia_pct"])
            log_rows.append(base)

    control.write_log(log_rows)
    for r in log_rows:
        print(f"[{r['status']:7}] {r['collection']:16} {r['load_type']:11} lida={r['qtd_lida_origem']:>7} "
              f"gravada={r['qtd_gravada_destino']:>7} ignorada={r['qtd_duplicada_ignorada']:>7} "
              f"quarentena={r['qtd_quarentena']:>3} dur={r['duracao_seg']}s {r['mensagem_erro'] or ''}")
    failed = [r for r in log_rows if r["status"] == FAILED]
    if failed:
        raise RuntimeError("carga Bronze FAILED para: " + ", ".join(r["collection"] for r in failed))
    return log_rows

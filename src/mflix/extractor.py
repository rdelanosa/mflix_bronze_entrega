"""EXTRACT: MongoDB -> arquivos JSON Lines no Volume de landing.

Boas práticas de recursos (R2) implementadas aqui:
  * cursor com batch_size e streaming linha-a-linha (nunca list(cursor) / collect / toPandas);
  * projection (pushdown de exclusão) por coleção;
  * 1 MongoClient reutilizado por todas as threads (connection pooling);
  * retry com backoff exponencial, RETOMANDO do último _id lido (sem duplicar nem reler tudo);
  * arquivos gravados como .tmp e só publicados (rename) no commit final -> o Auto Loader
    nunca vê arquivo parcial e uma falha no meio não deixa lixo na landing.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from pymongo import MongoClient
from pymongo.errors import AutoReconnect, ConnectionFailure

from .config import CollectionConfig, SourceConfig
from .retry import compute_delay, retry_call
from .serialization import to_json_line
from .watermark import (WatermarkTracker, build_filter, format_watermark, get_path, parse_watermark,
                        DEFAULT_STRING_FORMAT)

log = logging.getLogger("mflix.extractor")
RETRYABLE = (AutoReconnect, ConnectionFailure)  # AutoReconnect cobre NetworkTimeout/ServerSelectionTimeout


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def redact(text: str, secrets: Sequence[str]) -> str:
    """Remove segredos (URI, senha) de mensagens antes de logar/persistir."""
    for s in secrets:
        if s:
            text = text.replace(s, "***")
    return text


@dataclass
class ExtractionResult:
    ingestion_id: str
    collection: str
    database: str
    load_type: str
    watermark_field: Optional[str]
    watermark_tipo: Optional[str]
    watermark_inicial: Optional[str]
    watermark_final: Optional[str]
    qtd_lida_origem: int
    qtd_origem_total: int
    files: List[str]
    projection: Optional[Dict[str, int]]
    start_time: dt.datetime
    end_time: dt.datetime
    status: str                      # EXTRACTED | FAILED
    mensagem: str = ""
    warnings: List[str] = field(default_factory=list)
    notas: Dict[str, Any] = field(default_factory=dict)


class RotatingJsonlWriter:
    """Escreve JSON Lines com rotação por nº de documentos; publica tudo só no commit()."""

    def __init__(self, directory: str, stem: str, max_docs: int):
        self.directory, self.stem, self.max_docs = directory, stem, max_docs
        self.total = 0
        self._part = 0
        self._in_file = 0
        self._fh = None
        self._tmp_paths: List[str] = []

    def _rotate(self) -> None:
        self._close()
        self._part += 1
        path = os.path.join(self.directory, f"{self.stem}_part{self._part:04d}.jsonl.tmp")
        self._fh = open(path, "w", encoding="utf-8", newline="\n", buffering=1 << 20)
        self._tmp_paths.append(path)
        self._in_file = 0

    def _close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None

    def write(self, line: str) -> None:
        if self._fh is None or self._in_file >= self.max_docs:
            self._rotate()
        self._fh.write(line)
        self._fh.write("\n")
        self._in_file += 1
        self.total += 1

    def commit(self) -> List[str]:
        self._close()
        finals = []
        for tmp in self._tmp_paths:
            final = tmp[: -len(".tmp")]
            try:
                os.replace(tmp, final)
            except OSError:  # alguns filesystems FUSE não suportam replace atômico
                shutil.move(tmp, final)
            finals.append(final)
        self._tmp_paths = []
        return finals

    def abort(self) -> None:
        self._close()
        for tmp in self._tmp_paths:
            try:
                os.remove(tmp)
            except OSError:
                pass
        self._tmp_paths = []


class MongoExtractor:
    def __init__(self, uri: str, source: SourceConfig, client: Optional[MongoClient] = None,
                 sleep=None):
        self.source = source
        self._secrets = [uri] if uri else []
        self.client = client or MongoClient(
            uri, serverSelectionTimeoutMS=source.server_selection_timeout_ms,
            socketTimeoutMS=source.socket_timeout_ms, maxPoolSize=source.max_pool_size,
            appName="databricks-mflix-ingestion", retryReads=True)
        self._sleep = sleep
        self._retry_kwargs = dict(attempts=source.retry_max_attempts, base_delay=source.retry_base_delay_sec,
                                  max_delay=source.retry_max_delay_sec, retry_on=RETRYABLE)
        if sleep is not None:
            self._retry_kwargs["sleep"] = sleep

    def close(self) -> None:
        self.client.close()

    # ---------------------------------------------------------------- helpers
    def _count(self, coll, flt: dict, description: str) -> int:
        return retry_call(lambda: coll.count_documents(flt), description=description, **self._retry_kwargs)

    # ---------------------------------------------------------------- extract
    def extract(self, cfg: CollectionConfig, watermark: Optional[str], ingestion_id: str,
                landing_dir: str) -> ExtractionResult:
        """Extrai uma coleção. Nunca levanta: falhas voltam em ExtractionResult(status='FAILED')."""
        start = utcnow()
        wm_type = cfg.tipo_watermark if cfg.modo_carga == "incremental" else None
        wm_field = cfg.campo_watermark if cfg.modo_carga == "incremental" else None
        wm_value = parse_watermark(watermark, wm_type) if wm_type else None
        tracker = WatermarkTracker(wm_field, wm_type, DEFAULT_STRING_FORMAT)
        stamp = start.strftime("%Y%m%dT%H%M%SZ")
        stem = f"{cfg.collection}_{stamp}_{ingestion_id}"
        os.makedirs(landing_dir, exist_ok=True)  # garante o diretório mesmo p/ coleção vazia (sessions)
        writer = RotatingJsonlWriter(landing_dir, stem, self.source.max_docs_per_file)
        projection = cfg.projection
        fallback_count = 0
        contract_missing: Dict[str, int] = {f: 0 for f in cfg.required_fields}

        try:
            coll = self.client[self.source.database][cfg.collection]
            base_filter = build_filter(wm_field, wm_value)
            total = self._count(coll, {}, f"count {cfg.collection}") if self.source.exact_count else \
                retry_call(coll.estimated_document_count, description=f"estimated_count {cfg.collection}",
                           **self._retry_kwargs)

            last_id = None
            attempt = 0
            while True:  # laço de retomada: em falha de rede reabre o cursor após o último _id
                flt = base_filter if last_id is None else {"$and": [base_filter, {"_id": {"$gt": last_id}}]} \
                    if base_filter else {"_id": {"$gt": last_id}}
                try:
                    cursor = coll.find(flt, dict(projection) if projection else None, sort=[("_id", 1)], batch_size=self.source.batch_size)
                    for doc in cursor:
                        line, used_fallback = to_json_line(doc)
                        fallback_count += int(used_fallback)
                        writer.write(line)
                        tracker.observe(doc)
                        for f in contract_missing:
                            if get_path(doc, f) is None:
                                contract_missing[f] += 1
                        last_id = doc["_id"]
                    break
                except RETRYABLE as exc:
                    attempt += 1
                    if attempt >= self.source.retry_max_attempts:
                        raise
                    delay = compute_delay(attempt, self.source.retry_base_delay_sec, self.source.retry_max_delay_sec)
                    log.warning("[%s] falha de rede (%s) após %d docs; retomando em %.1fs",
                                cfg.collection, type(exc).__name__, writer.total, delay)
                    (self._sleep or time.sleep)(delay)

            files = writer.commit()
            # watermark final: nunca regride; sem dados novos, carrega a anterior
            final_value = tracker.max_value
            if wm_value is not None and (final_value is None or wm_value > final_value):
                final_value = wm_value
            warnings: List[str] = []
            if tracker.invalid:
                warnings.append(f"{tracker.invalid} doc(s) com valor inválido em '{wm_field}' (ignorados na watermark)")
            if fallback_count:
                warnings.append(f"{fallback_count} doc(s) serializados via Extended JSON (NaN/Infinity)")
            notas = {"watermark_ausente": tracker.missing, "contrato_campos_ausentes": {k: v for k, v in contract_missing.items() if v}}
            return ExtractionResult(
                ingestion_id=ingestion_id, collection=cfg.collection, database=self.source.database,
                load_type=cfg.modo_carga, watermark_field=wm_field, watermark_tipo=wm_type,
                watermark_inicial=watermark, watermark_final=format_watermark(final_value, wm_type) if wm_type else None,
                qtd_lida_origem=writer.total, qtd_origem_total=total, files=files, projection=projection,
                start_time=start, end_time=utcnow(), status="EXTRACTED", mensagem="; ".join(warnings),
                warnings=warnings, notas=notas)
        except Exception as exc:  # noqa: BLE001 - convertido em resultado FAILED (e logado sem segredos)
            writer.abort()
            msg = redact(f"{type(exc).__name__}: {exc}", self._secrets)[:1000]
            log.error("[%s] extração falhou: %s", cfg.collection, msg)
            return ExtractionResult(
                ingestion_id=ingestion_id, collection=cfg.collection, database=self.source.database,
                load_type=cfg.modo_carga, watermark_field=wm_field, watermark_tipo=wm_type,
                watermark_inicial=watermark, watermark_final=watermark, qtd_lida_origem=0, qtd_origem_total=0,
                files=[], projection=projection, start_time=start, end_time=utcnow(), status="FAILED",
                mensagem=msg, warnings=[], notas={})

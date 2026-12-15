"""Testa a transformação Bronze (prepare_batch / dedup_exact) em Spark local, sem Delta/Auto Loader."""
import datetime as dt
import hashlib

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from mflix.bronze_loader import BRONZE_COLUMNS, dedup_exact, prepare_batch  # noqa: E402

RUN = "11111111-2222-3333-4444-555555555555"
FILE = f"/Volumes/c/landing/mflix/comments/comments_20261212T120000Z_{RUN}_part0001.jsonl"
TS = dt.datetime(2026, 12, 12, 12, 0, 0)


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("t").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    yield s
    s.stop()


def raw(spark, lines):
    return spark.createDataFrame([(l, FILE) for l in lines], "value string, _source_file string")


def run(spark, lines):
    return prepare_batch(raw(spark, lines), collection="comments", database="sample_mflix",
                         source_path="mongodb_atlas", load_type="incremental", ingestion_ts=TS)


def test_colunas_de_rastreabilidade_r4_e_hash(spark):
    line = '{"_id":"abc123","name":"x","date":"2012-03-26T23:20:16.000Z"}'
    valid, quar = run(spark, [line])
    assert valid.columns == BRONZE_COLUMNS and quar.count() == 0
    r = valid.first()
    assert r["_source_id"] == "abc123" and r["document"] == line          # fidelidade: documento intacto
    assert r["_ingestion_id"] == RUN
    assert r["_source_path"] == "mongodb_atlas" and r["_load_type"] == "incremental"
    assert r["_ingestion_timestamp"] == TS and r["_ingestion_date"] == TS.date()
    assert r["_record_hash"] == hashlib.sha256(line.encode()).hexdigest()   # Spark == Python


def test_invalidos_vao_para_quarentena_nao_sao_descartados(spark):
    lines = ['{"_id":"1"}', "isso nao e json", '{"name":"sem id"}', '{"_id":""}']
    valid, quar = run(spark, lines)
    assert valid.count() == 1
    reasons = {r["raw_line"]: r["reason"] for r in quar.collect()}
    assert reasons == {"isso nao e json": "INVALID_JSON", '{"name":"sem id"}': "MISSING_ID", '{"_id":""}': "MISSING_ID"}
    assert valid.count() + quar.count() == len(lines)                      # nada some


def test_schema_drift_tipos_divergentes_nao_quebram(spark):
    lines = ['{"_id":"1","year":1999}', '{"_id":"2","year":"1999è"}', '{"_id":"3","novo_campo":{"a":[1,2]}}', '{"_id":4}']
    valid, quar = run(spark, lines)
    assert valid.count() == 4 and quar.count() == 0
    assert {r["_source_id"] for r in valid.collect()} == {"1", "2", "3", "4"}


def test_dedup_exato_mantem_versoes_diferentes(spark):
    valid, _ = run(spark, ['{"_id":"1","v":1}', '{"_id":"1","v":1}', '{"_id":"1","v":2}'])
    dd = dedup_exact(valid)
    assert dd.count() == 2                                                  # idêntica colapsa; versão nova fica

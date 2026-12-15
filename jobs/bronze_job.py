# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # bronze_job — LOAD: Landing (Volume) → Bronze (Delta) + control_ingestion_log
# MAGIC Auto Loader (`cloudFiles`, formato `text`) com `trigger(availableNow=True)` e checkpoint por coleção.
# MAGIC Processa **todas as extrações pendentes** (manifesto sem linha no log), reconcilia (R8) e grava o log (R5).
# MAGIC Parâmetros: `catalog`, `collections` (CSV opcional).

# COMMAND ----------

# MAGIC %pip install -q pyyaml pymongo

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os, sys  # noqa: E401

_root = next((p for p in [os.getcwd(), os.path.dirname(os.getcwd())]
              if os.path.exists(os.path.join(p, "config", "pipeline_config.yaml"))), None)
if _root is None:
    raise FileNotFoundError("Execute o notebook de dentro do repositório (Git folder): config/ não encontrada.")
sys.path.insert(0, os.path.join(_root, "src"))

# COMMAND ----------

from mflix.config import load_config
from mflix.pipeline import run_bronze
from mflix.runtime import get_params, setup_logging, split_csv

setup_logging()
params = get_params(dbutils, {"catalog": "", "collections": ""})
cfg = load_config(os.path.join(_root, "config", "pipeline_config.yaml"),
                  os.path.join(_root, "config", "collections.json"),
                  overrides={"catalog": params["catalog"]})

# COMMAND ----------

rows = run_bronze(spark, cfg, only=split_csv(params["collections"]))  # levanta erro se algum status = FAILED

# COMMAND ----------

# resumo do que acabou de ser gravado no log (fonte de verdade da execução)
ids = list({r["_ingestion_id"] for r in rows})
if ids:
    (spark.table(cfg.target.control_fqn).where(f"_ingestion_id IN ({','.join(repr(i) for i in ids)})")
     .select("collection", "load_type", "watermark_inicial", "watermark_final", "qtd_lida_origem",
             "qtd_gravada_destino", "qtd_duplicada_ignorada", "qtd_quarentena", "duracao_seg", "status", "mensagem_erro")
     .orderBy("collection").show(truncate=False))

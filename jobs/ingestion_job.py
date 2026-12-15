# Databricks notebook source
# MAGIC %md
# MAGIC # ingestion_job — EXTRACT: MongoDB `sample_mflix` → Landing (Volume)
# MAGIC Componente **único e genérico**: lê `config/pipeline_config.yaml` + `config/collections.json`.
# MAGIC Parâmetros: `catalog`, `collections` (CSV opcional; vazio = todas), `database` (opcional).
# MAGIC A connection string vem de **Databricks Secrets** (nunca do código). Veja `notebooks/00_setup_ambiente.py`.

# COMMAND ----------

# MAGIC %pip install -q pymongo pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os, sys  # noqa: E401

# bootstrap: descobre a raiz do repo a partir da pasta do notebook e habilita `import mflix`
_root = next((p for p in [os.getcwd(), os.path.dirname(os.getcwd())]
              if os.path.exists(os.path.join(p, "config", "pipeline_config.yaml"))), None)
if _root is None:
    raise FileNotFoundError("Execute o notebook de dentro do repositório (Git folder): config/ não encontrada.")
sys.path.insert(0, os.path.join(_root, "src"))

# COMMAND ----------

from mflix.config import load_config
from mflix.pipeline import run_ingestion
from mflix.runtime import get_params, setup_logging, split_csv

setup_logging()
params = get_params(dbutils, {"catalog": "", "collections": "", "database": ""})
cfg = load_config(os.path.join(_root, "config", "pipeline_config.yaml"),
                  os.path.join(_root, "config", "collections.json"),
                  overrides={"catalog": params["catalog"], "database": params["database"]})
print(f"catalog={cfg.target.catalog} database={cfg.source.database} coleções={params['collections'] or 'todas'}")

# COMMAND ----------

# segredo lido do Secrets scope; NUNCA imprimir/logar `uri`
uri = dbutils.secrets.get(scope=cfg.source.secret_scope, key=cfg.source.secret_key)
out = run_ingestion(spark, cfg, uri, only=split_csv(params["collections"]))
print("ingestion_id:", out["ingestion_id"])
try:
    dbutils.jobs.taskValues.set(key="ingestion_id", value=out["ingestion_id"])
except Exception:  # noqa: BLE001 - fora de um Job
    pass

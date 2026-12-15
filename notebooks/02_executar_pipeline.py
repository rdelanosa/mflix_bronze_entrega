# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 — Executando a pipeline (extract + load) e ver o log
# MAGIC Roda `jobs/ingestion_job` e `jobs/bronze_job` com os mesmos parâmetros.
# MAGIC * **Execução 1 (full inicial):** `collections` vazio (todas).
# MAGIC * **Execução 2 (incremental sem novidades):** `collections = comments` (ou `comments,movies`).
# MAGIC * **Execução 3 (incremental com dados novos):** rode antes o notebook `03_inserir_comentarios_teste`, depois `collections = comments`.

# COMMAND ----------

# MAGIC %pip install -q pyyaml pymongo

# COMMAND ----------

dbutils.widgets.text("catalog", "meu_catalog", "Catálogo")
dbutils.widgets.text("collections", "", "Coleções (CSV; vazio = todas)")
catalog, collections = dbutils.widgets.get("catalog"), dbutils.widgets.get("collections")
args = {"catalog": catalog, "collections": collections}

# COMMAND ----------

dbutils.notebook.run("../jobs/ingestion_job", 3600, args)

# COMMAND ----------

dbutils.notebook.run("../jobs/bronze_job", 3600, args)

# COMMAND ----------

display(spark.sql(f"""
  SELECT start_time, collection, load_type, watermark_inicial, watermark_final, qtd_lida_origem,
         qtd_gravada_destino, qtd_duplicada_ignorada, qtd_quarentena, duracao_seg, status, mensagem_erro
  FROM {catalog}.bronze.control_ingestion_log
  ORDER BY start_time DESC, collection
  LIMIT 30"""))

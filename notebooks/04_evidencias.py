# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 04 — Evidências de execução
# MAGIC Aqui gera as saídas que devem ser **printadas** e salvas em `docs/evidencias/`:
# MAGIC `execucao_01_full_load.png`, `execucao_02_incremental_sem_novidades.png`, `execucao_03_incremental_com_dados.png`.
# MAGIC Está colado também a saída da query 1 no corpo do Pull Request.

# COMMAND ----------

dbutils.widgets.text("catalog", "meu_catalog", "Catálogo")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

# MAGIC %md ## 1. control_ingestion_log — todas as execuções (R5)

# COMMAND ----------

display(spark.sql(f"""
  SELECT DENSE_RANK() OVER (ORDER BY _ingestion_id) AS exec_ordem_aprox, _ingestion_id, collection, load_type,
         watermark_inicial, watermark_final, qtd_lida_origem, qtd_gravada_destino, qtd_duplicada_ignorada,
         qtd_quarentena, start_time, end_time, duracao_seg, status, mensagem_erro
  FROM {catalog}.bronze.control_ingestion_log
  ORDER BY start_time, collection"""))

# COMMAND ----------

# MAGIC %md ## 2. Reconciliação por coleção: origem × Bronze (R8)

# COMMAND ----------

colecoes = ["movies", "comments", "users", "theaters", "sessions", "embedded_movies"]
union = " UNION ALL ".join(
    f"SELECT '{c}' AS collection, COUNT(*) AS linhas_bronze, COUNT(DISTINCT _source_id) AS ids_distintos, "
    f"COUNT(DISTINCT _ingestion_id) AS execucoes FROM {catalog}.bronze.{c}" for c in colecoes)
display(spark.sql(union))

# COMMAND ----------

# MAGIC %md ## 3. Idempotência: nenhum (`_source_id`, `_record_hash`) repetido (deve retornar 0 linhas)

# COMMAND ----------

for c in colecoes:
    n = spark.sql(f"""SELECT COUNT(*) FROM (SELECT _source_id, _record_hash FROM {catalog}.bronze.{c}
                      GROUP BY 1,2 HAVING COUNT(*) > 1)""").first()[0]
    print(f"{c:16} duplicatas (id,hash): {n}")

# COMMAND ----------

# MAGIC %md ## 4. Rastreabilidade (R4): colunas de controle preenchidas, sem nulos

# COMMAND ----------

display(spark.sql(f"""
  SELECT _ingestion_id, _load_type, _source_path, _ingestion_date, COUNT(*) AS linhas,
         MIN(_ingestion_timestamp) AS primeiro_ts, MAX(_ingestion_timestamp) AS ultimo_ts
  FROM {catalog}.bronze.comments GROUP BY ALL ORDER BY primeiro_ts"""))

# COMMAND ----------

# MAGIC %md ## 5. Segurança: campos sensíveis não chegaram na Bronze (todos devem ser 0)

# COMMAND ----------

print("users com password :", spark.sql(f"SELECT COUNT(*) FROM {catalog}.bronze.users WHERE document LIKE '%\"password\"%'").first()[0])
print("sessions com jwt   :", spark.sql(f"SELECT COUNT(*) FROM {catalog}.bronze.sessions WHERE document LIKE '%\"jwt\"%'").first()[0])
print("embedded c/ vetor  :", spark.sql(f"SELECT COUNT(*) FROM {catalog}.bronze.embedded_movies WHERE document LIKE '%plot_embedding%'").first()[0])

# COMMAND ----------

# MAGIC %md ## 6. Quarentena (registros inválidos preservados)

# COMMAND ----------

display(spark.sql(f"SELECT _source_collection, reason, COUNT(*) AS qtd FROM {catalog}.bronze.quarantine_ingestion GROUP BY 1,2"))

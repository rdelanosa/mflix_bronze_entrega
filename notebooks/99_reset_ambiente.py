# Databricks notebook source
# MAGIC %md
# MAGIC # 99 — Reset do ambiente (DESTRUTIVO)
# MAGIC Apaga tabelas Bronze, controle, manifesto, checkpoints e arquivos da landing, para refazer as 3 execuções
# MAGIC de evidência do zero. Só executa se o widget `confirmar` for exatamente `SIM`.

# COMMAND ----------

dbutils.widgets.text("catalog", "meu_catalog", "Catálogo")
dbutils.widgets.text("confirmar", "NAO", "Digite SIM para apagar")
catalog, ok = dbutils.widgets.get("catalog"), dbutils.widgets.get("confirmar")
assert ok == "SIM", "Reset cancelado (confirmar != SIM)."

# COMMAND ----------

for c in ["movies", "comments", "users", "theaters", "sessions", "embedded_movies"]:
    spark.sql(f"DROP TABLE IF EXISTS {catalog}.bronze.{c}")
for t in ["control_ingestion_log", "quarantine_ingestion"]:
    spark.sql(f"DROP TABLE IF EXISTS {catalog}.bronze.{t}")
spark.sql(f"DROP TABLE IF EXISTS {catalog}.landing.ingestion_manifest")
root = f"/Volumes/{catalog}/landing/mflix"
for item in dbutils.fs.ls(root):
    dbutils.fs.rm(item.path, recurse=True)
print("ambiente zerado")

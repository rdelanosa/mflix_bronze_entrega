# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03 — Inserir comentários novos na origem (Execução 3 das evidências)
# MAGIC Insere 1–3 documentos em `sample_mflix.comments` com `date` **posterior à watermark atual**,
# MAGIC para provar a carga incremental (a próxima execução deve ler apenas estes registros).

# COMMAND ----------

# MAGIC %pip install -q pymongo

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import datetime as dt
from pymongo import MongoClient

dbutils.widgets.text("catalog", "meu_catalog", "Catálogo")
dbutils.widgets.text("quantidade", "3", "Qtde de comentários (1-3)")
catalog = dbutils.widgets.get("catalog")
qtd = max(1, min(3, int(dbutils.widgets.get("quantidade"))))

uri = dbutils.secrets.get(scope="conn-db", key="cnn-mongodb-sampleflix")
client = MongoClient(uri, serverSelectionTimeoutMS=15000)
comments = client["sample_mflix"]["comments"]

# COMMAND ----------

# watermark atual persistida (última extração de comments)
wm = spark.sql(f"""SELECT watermark_final FROM {catalog}.landing.ingestion_manifest
                   WHERE collection='comments' AND status='EXTRACTED' AND watermark_final IS NOT NULL
                   ORDER BY end_time DESC LIMIT 1""").first()
print("watermark atual:", wm[0] if wm else None)

# COMMAND ----------

movie = client["sample_mflix"]["movies"].find_one({}, {"_id": 1})
now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None, microsecond=0)
novos = [{"name": f"Aluno Evidencia {i}", "email": f"evidencia{i}@example.com", "movie_id": movie["_id"],
          "text": f"Comentário de teste de carga incremental #{i}", "date": now + dt.timedelta(seconds=i)}
         for i in range(1, qtd + 1)]
res = comments.insert_many(novos)
print("inseridos:", [str(i) for i in res.inserted_ids], "| date:", now.isoformat())
client.close()

# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC Validando volumes, ranges de watermark, o formato de `movies.lastupdated` e o tamanho de `plot_embedding`
# MAGIC (queries sugeridas em `docs/SAMPLE_MFLIX.md`). Subsidia as decisões do README.

# COMMAND ----------

# MAGIC %pip install -q pymongo
# MAGIC %pip install -q pyyaml

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import re
from pymongo import MongoClient

uri = dbutils.secrets.get(scope="conn-db", key="cnn-mongodb-sampleflix")
client = MongoClient(uri, serverSelectionTimeoutMS=15000)
db = client["sample_mflix"]

# COMMAND ----------

# volumes por coleção
for name in sorted(db.list_collection_names()):
    print(f"{name:18} {db[name].count_documents({}):>8}")

# COMMAND ----------

# range da watermark de comments (ISODate)
print(list(db.comments.aggregate([{"$group": {"_id": None, "min": {"$min": "$date"}, "max": {"$max": "$date"}}}])))

# COMMAND ----------

# movies.lastupdated é STRING: confere formato e ausências antes de depender dele como watermark
pat = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+$")
total = ok = 0
for d in db.movies.find({}, {"lastupdated": 1}, batch_size=5000):
    total += 1
    ok += bool(isinstance(d.get("lastupdated"), str) and pat.match(d["lastupdated"]))
print(f"movies={total} com lastupdated no formato esperado={ok} fora do padrão/ausente={total - ok}")
print("sem o campo:", db.movies.count_documents({"lastupdated": {"$exists": False}}))
print(list(db.movies.aggregate([{"$match": {"lastupdated": {"$exists": True}}},
                                {"$group": {"_id": None, "min": {"$min": "$lastupdated"}, "max": {"$max": "$lastupdated"}}}])))

# COMMAND ----------

# tamanho do embedding (justifica a projection)
doc = db.embedded_movies.find_one({"plot_embedding": {"$exists": True}}, {"plot_embedding": 1})
print("dimensões do plot_embedding:", len(doc["plot_embedding"]))
print("bson size médio (bytes) por doc:", next(db.embedded_movies.aggregate(
    [{"$group": {"_id": None, "avg": {"$avg": {"$bsonSize": "$$ROOT"}}}}]))["avg"])

# COMMAND ----------

# campos sensíveis que NÃO podem chegar na Bronze
print("users com password:", db.users.count_documents({"password": {"$exists": True}}))
print("sessions:", db.sessions.count_documents({}), "| com jwt:", db.sessions.count_documents({"jwt": {"$exists": True}}))
client.close()

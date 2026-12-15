# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 — Setup do ambiente (catálogo, schemas, volume e **secret**)
# MAGIC Rode **somente uma vez**. Separado do restante do projeto: o segredo nunca passa pelo repositório.
# MAGIC
# MAGIC **Como fornecer a connection string sem versionar:** Deve ser preenchido o widget `mongo_uri` (no topo do notebook),
# MAGIC rode as células uma a uma e, ao final, **limpe o widget** (a última célula remove). Não cole a URI em nenhuma célula.
# MAGIC

# COMMAND ----------

dbutils.widgets.text(
    "mongo_uri",
    "",
    "URI do MongoDB"
)

# COMMAND ----------

dbutils.widgets.text("catalog", "meu_catalog", "Catálogo")
dbutils.widgets.text("secret_scope", "conn-db", "Secret scope")
dbutils.widgets.text("secret_key", "cnn-mongodb-sampleflix", "Secret key")
dbutils.widgets.text("mongo_uri", "", "Connection string do Mongo (NÃO versionar)")

catalog = dbutils.widgets.get("catalog")
scope = dbutils.widgets.get("secret_scope")
key = dbutils.widgets.get("secret_key")

# COMMAND ----------

# MAGIC %md ## 1. Catálogo, schemas e volume (Unity Catalog)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.landing")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.bronze")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.mflix")
display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))

# COMMAND ----------

# MAGIC %md ## 2. Secret scope + secret (via API REST do próprio workspace)

# COMMAND ----------

import requests

uri = dbutils.widgets.get("mongo_uri")
assert uri, "Preencha o widget `mongo_uri` antes de rodar esta célula."

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
instance, token = ctx.apiUrl().get(), ctx.apiToken().get()
headers = {"Authorization": f"Bearer {token}"}

r = requests.post(f"{instance}/api/2.0/secrets/scopes/create", headers=headers,
                  json={"scope": scope, "initial_manage_principal": "users"})
if r.status_code == 200:
    print(f"Scope '{scope}' criado.")
elif "RESOURCE_ALREADY_EXISTS" in r.text:
    print(f"Scope '{scope}' já existia.")
else:
    raise RuntimeError(f"Erro ao criar scope ({r.status_code}): {r.text}")

r = requests.post(f"{instance}/api/2.0/secrets/put", headers=headers,
                  json={"scope": scope, "key": key, "string_value": uri})
print("Secret gravado." if r.status_code == 200 else f"Erro ({r.status_code}): {r.text}")
del uri  # não manter o segredo em memória do notebook

# COMMAND ----------

# MAGIC %md ## 3. Verificação (o valor aparece redigido como `[REDACTED]`)

# COMMAND ----------

print(dbutils.secrets.get(scope, key))          # -> [REDACTED]
print([s.key for s in dbutils.secrets.list(scope)])

# COMMAND ----------

# MAGIC %md ## 4. Limpar o widget com a URI

# COMMAND ----------

dbutils.widgets.remove("mongo_uri")

# Databricks notebook source
# MAGIC %md
# MAGIC # 🥈 Silver: estado atual de cada registro
# MAGIC
# MAGIC Lê `cinestream.bronze.<tabela>`, remove as repetições e grava em `cinestream.silver.<tabela>`.
# MAGIC
# MAGIC - **Tabelas incrementais**: fica a versão mais recente de cada chave (maior `updated_at`).
# MAGIC - **`movie_genres`**: vem inteira a cada extração, então fica só a última foto.
# MAGIC - **Recria a tabela a cada execução**: rodar de novo dá sempre o mesmo resultado.
# MAGIC - **Validação no final**: chave nula, registro órfão ou tipo inesperado interrompe o notebook.

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = "cinestream"
METADATA = ["ingest_date", "_source_file", "_ingested_at", "_rescued_data"]

# tabela -> chave primária
INCREMENTAL = {
    "plans": "plan_id",
    "genres": "genre_id",
    "movies": "movie_id",
    "users": "user_id",
    "subscriptions": "subscription_id",
    "payments": "payment_id",
    "viewing_sessions": "session_id",
    "ratings": "rating_id",
}

# tabela -> chaves estrangeiras (coluna -> tabela de referência)
FOREIGN_KEYS = {
    "movie_genres": {"movie_id": "movies", "genre_id": "genres"},
    "subscriptions": {"user_id": "users", "plan_id": "plans"},
    "payments": {"subscription_id": "subscriptions"},
    "viewing_sessions": {"user_id": "users", "movie_id": "movies"},
    "ratings": {"user_id": "users", "movie_id": "movies"},
}

# COMMAND ----------

def latest_version(df, key):
    """Última versão de cada chave. O nome do arquivo tem a data da extração e desempata updated_at iguais."""
    order = Window.partitionBy(key).orderBy(F.desc("updated_at"), F.desc("_source_file"))
    return df.withColumn("_rn", F.row_number().over(order)).filter("_rn = 1").drop("_rn")


def latest_snapshot(df):
    """Só as linhas da última extração, que pode ter mais de um arquivo (_000, _001...)."""
    df = df.withColumn("_run", F.regexp_replace("_source_file", r"_\d{3}\.parquet$", ""))
    last_run = df.agg(F.max("_run")).first()[0]
    return df.filter(F.col("_run") == last_run).drop("_run")


def save(df, table):
    df.drop(*METADATA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{CATALOG}.silver.{table}")

# COMMAND ----------

for table, key in INCREMENTAL.items():
    save(latest_version(spark.table(f"{CATALOG}.bronze.{table}"), key), table)

save(latest_snapshot(spark.table(f"{CATALOG}.bronze.movie_genres")), "movie_genres")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validação

# COMMAND ----------

problemas = []

for table in [*INCREMENTAL, "movie_genres"]:
    inesperados = spark.table(f"{CATALOG}.bronze.{table}").filter("_rescued_data IS NOT NULL").count()
    if inesperados:
        problemas.append(f"{table}: {inesperados} linhas com tipo ou coluna inesperada na Bronze")

for table, key in INCREMENTAL.items():
    nulos = spark.table(f"{CATALOG}.silver.{table}").filter(F.col(key).isNull()).count()
    if nulos:
        problemas.append(f"{table}: {nulos} linhas com {key} nulo")

for table, fks in FOREIGN_KEYS.items():
    for column, parent in fks.items():
        orfaos = (
            spark.table(f"{CATALOG}.silver.{table}")
            .join(spark.table(f"{CATALOG}.silver.{parent}"), column, "left_anti")
            .count()
        )
        if orfaos:
            problemas.append(f"{table}: {orfaos} linhas com {column} que não existe em {parent}")

if problemas:
    raise ValueError("Silver reprovada na validação:\n" + "\n".join(problemas))

# COMMAND ----------

resumo = [
    (t, spark.table(f"{CATALOG}.bronze.{t}").count(), spark.table(f"{CATALOG}.silver.{t}").count())
    for t in [*INCREMENTAL, "movie_genres"]
]
display(spark.createDataFrame(resumo, "tabela string, linhas_bronze long, linhas_silver long"))

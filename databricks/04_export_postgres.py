# Databricks notebook source
# MAGIC %md
# MAGIC # 🚀 Exportação: Gold → Postgres
# MAGIC
# MAGIC Agrega a Gold e recria no Postgres (Neon) as tabelas que o site lê, no schema `dashboard`.
# MAGIC Tudo acontece em uma transação: o site vê os dados antigos até os novos estarem completos.
# MAGIC
# MAGIC A URL de conexão fica no segredo `postgres_url`, do escopo `cinestream`.

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]"

# COMMAND ----------

import psycopg
from psycopg import sql

TABLES = {
    # Visão executiva: uma linha por mês e plano
    "subscribers_monthly": """
        WITH subscribers AS (
          SELECT
            month_start,
            plan_id,
            count_if(status <> 'churned') AS active,
            count_if(status = 'new') AS new,
            count_if(status = 'reactivated') AS reactivated,
            count_if(status = 'retained') AS retained,
            count_if(churn_reason = 'canceled') AS churned_voluntary,
            count_if(churn_reason = 'payment_failed') AS churned_involuntary,
            sum(mrr) AS mrr
          FROM cinestream.gold.fact_subscriber_month
          GROUP BY ALL
        ),
        revenue AS (
          SELECT reference_month AS month_start, plan_id, sum(amount) AS revenue
          FROM cinestream.gold.fact_payments
          GROUP BY ALL
        )
        SELECT
          s.month_start,
          p.plan_name,
          s.* EXCEPT (month_start, plan_id),
          coalesce(r.revenue, 0) AS revenue,
          last_day(s.month_start) <= (SELECT max(date) FROM cinestream.gold.dim_date) AS is_complete
        FROM subscribers s
        JOIN cinestream.gold.dim_plan p USING (plan_id)
        LEFT JOIN revenue r USING (month_start, plan_id)
    """,
    # Conteúdo
    "movies": """
        WITH sessions AS (
          SELECT
            movie_id,
            count(*) AS sessions,
            sum(watched_seconds) / 3600 AS hours,
            avg(int(is_completed)) AS completion_rate,
            avg(int(is_abandoned)) AS abandonment_rate
          FROM cinestream.gold.fact_viewing_sessions
          GROUP BY ALL
        ),
        ratings AS (
          SELECT
            movie_id,
            count(*) AS ratings,
            double(avg(rating)) AS avg_rating,
            -- quantas notas em cada meia estrela, de 0.5 a 5.0
            array(""" + ", ".join(f"count_if(rating = {n / 2})" for n in range(1, 11)) + """) AS rating_histogram
          FROM cinestream.gold.fact_ratings
          GROUP BY ALL
        ),
        overall AS (
          SELECT double(avg(rating)) AS avg_rating FROM cinestream.gold.fact_ratings
        ),
        genres AS (
          SELECT movie_id, sort_array(collect_list(genre_name)) AS genres
          FROM cinestream.gold.bridge_movie_genre
          GROUP BY ALL
        )
        SELECT
          movie_id, m.title, m.title_pt, m.original_title, m.release_year, m.release_date, m.runtime_min,
          m.directors, m.top_cast, m.overview, m.poster_path, m.backdrop_path, m.tmdb_id, g.genres,
          s.* EXCEPT (movie_id), r.* EXCEPT (movie_id),
          -- Média bayesiana, como no IMDb: com poucas notas, o filme fica perto da média geral.
          -- Cada filme ganha 10 notas "virtuais" com a média geral.
          (r.ratings * r.avg_rating + 10 * o.avg_rating) / (r.ratings + 10) AS weighted_rating
        FROM cinestream.gold.dim_movie m
        JOIN sessions s USING (movie_id)
        LEFT JOIN ratings r USING (movie_id)
        LEFT JOIN genres g USING (movie_id)
        CROSS JOIN overall o
    """,
    # Um filme com vários gêneros conta em todos eles
    "genres": """
        SELECT
          genre_name,
          count(*) AS sessions,
          sum(watched_seconds) / 3600 AS hours,
          avg(int(is_completed)) AS completion_rate,
          avg(int(is_abandoned)) AS abandonment_rate
        FROM cinestream.gold.fact_viewing_sessions
        JOIN cinestream.gold.bridge_movie_genre USING (movie_id)
        GROUP BY ALL
    """,
    # Comportamento
    "viewing_by_hour": """
        SELECT day_of_week, hour, count(*) AS sessions, sum(watched_seconds) / 3600 AS hours
        FROM cinestream.gold.fact_viewing_sessions
        JOIN cinestream.gold.dim_date USING (date)
        GROUP BY ALL
    """,
    "viewing_by_device": """
        SELECT device_type, count(*) AS sessions, sum(watched_seconds) / 3600 AS hours
        FROM cinestream.gold.fact_viewing_sessions
        GROUP BY ALL
    """,
    "viewing_by_state": """
        SELECT state_code, count(DISTINCT user_id) AS viewers, count(*) AS sessions, sum(watched_seconds) / 3600 AS hours
        FROM cinestream.gold.fact_viewing_sessions
        JOIN cinestream.gold.dim_user USING (user_id)
        GROUP BY ALL
    """,
    "dataset_info": """
        SELECT max(date) AS data_until, current_timestamp() AS refreshed_at
        FROM cinestream.gold.dim_date
    """,
}

# COMMAND ----------

POSTGRES_TYPES = {
    "string": "text",
    "smallint": "smallint",
    "int": "integer",
    "bigint": "bigint",
    "double": "double precision",
    "boolean": "boolean",
    "date": "date",
    "timestamp": "timestamptz",
    "array<string>": "text[]",
    "array<bigint>": "bigint[]",
}


def postgres_type(spark_type):
    return "numeric" if spark_type.startswith("decimal") else POSTGRES_TYPES[spark_type]


# Consulta tudo antes de abrir a conexão, para a transação no Postgres ser curta
resultados = {}
for table, query in TABLES.items():
    df = spark.sql(query)
    resultados[table] = (df.dtypes, df.collect())

with psycopg.connect(dbutils.secrets.get("cinestream", "postgres_url").strip()) as conn:
    conn.execute("CREATE SCHEMA IF NOT EXISTS dashboard")
    for table, (dtypes, rows) in resultados.items():
        target = sql.Identifier("dashboard", table)
        columns = sql.SQL(", ").join(
            sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(postgres_type(dtype))) for name, dtype in dtypes
        )
        conn.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(target))
        conn.execute(sql.SQL("CREATE TABLE {} ({})").format(target, columns))
        with conn.cursor().copy(sql.SQL("COPY {} FROM STDIN").format(target)) as copy:
            for row in rows:
                copy.write_row(row)
        print(f"✅ dashboard.{table:<20} {len(rows):>6,} linhas")

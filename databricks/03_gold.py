# Databricks notebook source
# MAGIC %md
# MAGIC # 🥇 Gold: modelo dimensional do dashboard
# MAGIC
# MAGIC Lê `cinestream.silver` e recria em `cinestream.gold` as tabelas que alimentam o site.
# MAGIC Nenhum dado pessoal (nome, e-mail, nascimento) chega aqui.
# MAGIC
# MAGIC | Tabela | Uma linha por |
# MAGIC |---|---|
# MAGIC | `dim_date` | dia |
# MAGIC | `dim_plan` | plano |
# MAGIC | `dim_user` | usuário |
# MAGIC | `dim_movie` | filme |
# MAGIC | `bridge_movie_genre` | filme e gênero |
# MAGIC | `fact_subscriber_month` | usuário e mês |
# MAGIC | `fact_payments` | pagamento recebido |
# MAGIC | `fact_viewing_sessions` | sessão |
# MAGIC | `fact_ratings` | avaliação |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimensões

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE cinestream.gold.dim_date AS
# MAGIC SELECT
# MAGIC   date,
# MAGIC   CAST(date_trunc('MONTH', date) AS DATE) AS month_start,
# MAGIC   weekday(date) + 1 AS day_of_week -- 1 = segunda, 7 = domingo
# MAGIC FROM (
# MAGIC   SELECT explode(sequence(CAST(min(started_at) AS DATE), CAST(max(ended_at) AS DATE))) AS date
# MAGIC   FROM cinestream.silver.viewing_sessions
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE cinestream.gold.dim_plan AS
# MAGIC SELECT plan_id, plan_name, monthly_price
# MAGIC FROM cinestream.silver.plans

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE cinestream.gold.dim_user AS
# MAGIC SELECT user_id, state_code, CAST(signup_at AS DATE) AS signup_date
# MAGIC FROM cinestream.silver.users

# COMMAND ----------

# MAGIC %sql
# MAGIC -- A ficha vem do TMDB (02b_cartazes), que já tem uma linha por filme.
# MAGIC -- duration_min é a duração simulada que a origem usa nas sessões; runtime_min é a real.
# MAGIC CREATE OR REPLACE TABLE cinestream.gold.dim_movie AS
# MAGIC SELECT
# MAGIC   m.movie_id, m.title, p.title_pt, p.original_title, m.release_year, p.release_date, m.duration_min, p.runtime_min,
# MAGIC   p.directors, p.top_cast, p.overview, p.poster_path, p.backdrop_path, p.tmdb_id, p.imdb_id
# MAGIC FROM cinestream.silver.movies m
# MAGIC LEFT JOIN cinestream.bronze.movie_posters p ON p.movie_id = m.movie_id AND p.status = 'ok'

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE cinestream.gold.bridge_movie_genre AS
# MAGIC SELECT movie_id, genre_name
# MAGIC FROM cinestream.silver.movie_genres
# MAGIC JOIN cinestream.silver.genres USING (genre_id)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Assinantes por mês
# MAGIC
# MAGIC Foto de quem estava ativo no fim de cada mês, comparada com a do mês anterior:
# MAGIC
# MAGIC - `new`: primeira vez ativo · `reactivated`: voltou · `retained`: continuou · `churned`: saiu
# MAGIC - **Ativos** = `new + reactivated + retained`
# MAGIC - **Churn** = `churned / (retained + churned)`
# MAGIC - `churn_reason`: `canceled` (voluntário) ou `payment_failed` (involuntário)
# MAGIC - **MRR** = soma de `mrr` (zero para quem saiu) · **Ticket médio** = MRR / ativos
# MAGIC
# MAGIC Troca de plano não é churn: o usuário continua ativo, só muda o `plan_id`.
# MAGIC O último mês pode estar incompleto.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE cinestream.gold.fact_subscriber_month AS
# MAGIC WITH months AS (
# MAGIC   SELECT DISTINCT month_start FROM cinestream.gold.dim_date
# MAGIC ),
# MAGIC active AS (
# MAGIC   SELECT m.month_start, s.user_id, s.plan_id, p.monthly_price AS mrr,
# MAGIC     min(m.month_start) OVER (PARTITION BY s.user_id) AS first_month
# MAGIC   FROM months m
# MAGIC   JOIN cinestream.silver.subscriptions s
# MAGIC     ON s.started_at < add_months(m.month_start, 1)
# MAGIC    AND (s.ended_at IS NULL OR s.ended_at >= add_months(m.month_start, 1))
# MAGIC   JOIN cinestream.silver.plans p ON p.plan_id = s.plan_id
# MAGIC ),
# MAGIC previous AS (
# MAGIC   SELECT add_months(month_start, 1) AS month_start, user_id, plan_id
# MAGIC   FROM active
# MAGIC   WHERE month_start < (SELECT max(month_start) FROM months)
# MAGIC ),
# MAGIC ended AS (
# MAGIC   SELECT CAST(date_trunc('MONTH', ended_at) AS DATE) AS month_start, user_id, max_by(end_reason, ended_at) AS end_reason
# MAGIC   FROM cinestream.silver.subscriptions
# MAGIC   WHERE ended_at IS NOT NULL
# MAGIC   GROUP BY ALL
# MAGIC )
# MAGIC SELECT
# MAGIC   month_start,
# MAGIC   user_id,
# MAGIC   coalesce(a.plan_id, p.plan_id) AS plan_id, -- para quem saiu, o plano que tinha
# MAGIC   CASE
# MAGIC     WHEN a.user_id IS NULL THEN 'churned'
# MAGIC     WHEN p.user_id IS NOT NULL THEN 'retained'
# MAGIC     WHEN a.first_month = month_start THEN 'new'
# MAGIC     ELSE 'reactivated'
# MAGIC   END AS status,
# MAGIC   CASE WHEN a.user_id IS NULL THEN e.end_reason END AS churn_reason,
# MAGIC   coalesce(a.mrr, 0) AS mrr
# MAGIC FROM active a
# MAGIC FULL JOIN previous p USING (month_start, user_id)
# MAGIC LEFT JOIN ended e USING (month_start, user_id)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Receita, consumo e avaliações

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Só pagamentos recebidos: falhas e reembolsos não são receita
# MAGIC CREATE OR REPLACE TABLE cinestream.gold.fact_payments AS
# MAGIC SELECT p.payment_id, p.reference_month, s.user_id, s.plan_id, p.amount
# MAGIC FROM cinestream.silver.payments p
# MAGIC JOIN cinestream.silver.subscriptions s USING (subscription_id)
# MAGIC WHERE p.status = 'paid'

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE cinestream.gold.fact_viewing_sessions AS
# MAGIC SELECT
# MAGIC   session_id,
# MAGIC   user_id,
# MAGIC   movie_id,
# MAGIC   CAST(started_at AS DATE) AS date,
# MAGIC   hour(started_at) AS hour,
# MAGIC   device_type,
# MAGIC   watched_seconds,
# MAGIC   progress_pct >= 90 AS is_completed, -- os créditos finais não contam
# MAGIC   progress_pct < 30 AS is_abandoned   -- largou no começo
# MAGIC FROM cinestream.silver.viewing_sessions

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE cinestream.gold.fact_ratings AS
# MAGIC SELECT rating_id, user_id, movie_id, CAST(rated_at AS DATE) AS date, rating
# MAGIC FROM cinestream.silver.ratings

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validação

# COMMAND ----------

def valor(query):
    return spark.sql(query).first()[0]


GOLD, SILVER = "cinestream.gold", "cinestream.silver"
ULTIMO_MES = f"(SELECT max(month_start) FROM {GOLD}.fact_subscriber_month)"

# nome -> (valor na Gold, valor esperado)
conferencias = {
    "assinantes ativos hoje": (
        valor(f"SELECT count(*) FROM {GOLD}.fact_subscriber_month WHERE status <> 'churned' AND month_start = {ULTIMO_MES}"),
        valor(f"SELECT count(*) FROM {SILVER}.subscriptions WHERE status = 'active'"),
    ),
    "usuários repetidos no mesmo mês": (
        valor(f"SELECT count(*) - count(DISTINCT month_start, user_id) FROM {GOLD}.fact_subscriber_month"),
        0,
    ),
    "receita total": (
        valor(f"SELECT sum(amount) FROM {GOLD}.fact_payments"),
        valor(f"SELECT sum(amount) FROM {SILVER}.payments WHERE status = 'paid'"),
    ),
}

problemas = [f"{nome}: {gold} (esperado {esperado})" for nome, (gold, esperado) in conferencias.items() if gold != esperado]
if problemas:
    raise ValueError("Gold reprovada na validação:\n" + "\n".join(problemas))

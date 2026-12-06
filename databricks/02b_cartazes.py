# Databricks notebook source
# MAGIC %md
# MAGIC # 🎞️ Cartazes: imagens e ficha dos filmes no TMDB
# MAGIC
# MAGIC Busca no [TMDB](https://www.themoviedb.org) o cartaz e a ficha de cada filme: título em português, sinopse,
# MAGIC duração real, data de lançamento, direção e elenco principal.
# MAGIC
# MAGIC - **Quem é quem**: o `links.csv` do MovieLens liga o `movie_id` aos ids do TMDB e do IMDb. Ele fica em
# MAGIC   `/Volumes/cinestream/landing/raw/movielens/` e foi enviado uma vez com `databricks fs cp`.
# MAGIC   Quando o id do TMDB está desatualizado, o filme é procurado pelo id do IMDb.
# MAGIC - **Acervo**: cada cartaz fica em `/Volumes/cinestream/bronze/posters/<movie_id>.jpg`, na largura de 342 px.
# MAGIC   O site não lê esses arquivos: ele monta a URL do CDN do TMDB a partir de `poster_path`, no tamanho que precisar.
# MAGIC - **Só o que falta**: filmes que já estão em `cinestream.bronze.movie_posters` não são buscados de novo.
# MAGIC   A tabela é gravada em lotes, então uma falha no meio não perde o que já foi baixado.
# MAGIC - **Filme sem cartaz** também ganha uma linha, com `status` diferente de `ok`, para não ser buscado todo dia.
# MAGIC - **Duração**: `duration_min` da origem é simulada. A duração real é `runtime_min`, do TMDB.
# MAGIC
# MAGIC O token fica no segredo `tmdb_token`, do escopo `cinestream`. O site precisa mostrar a atribuição ao TMDB.

# COMMAND ----------

import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

import requests
from pyspark.sql import functions as F

CATALOG = "cinestream"
TABELA = f"{CATALOG}.bronze.movie_posters"
LINKS = f"/Volumes/{CATALOG}/landing/raw/movielens/links.csv"
ACERVO = f"/Volumes/{CATALOG}/bronze/posters"
API = "https://api.themoviedb.org/3"
IMAGENS = "https://image.tmdb.org/t/p/w342"
LOTE = 500
THREADS = 8  # o TMDB aceita cerca de 50 requisições por segundo
ELENCO = 5  # atores por filme, na ordem dos créditos
TOLERANCIA_ANOS = 3  # relançamentos e festivais explicam diferenças pequenas

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.posters")
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {TABELA} (
    movie_id INT,
    tmdb_id INT COMMENT 'id usado na busca; pode vir do IMDb quando o do MovieLens está desatualizado',
    imdb_id STRING,
    status STRING COMMENT 'ok, sem_cartaz, ano_divergente, nao_encontrado ou sem_tmdb',
    title_pt STRING,
    original_title STRING,
    overview STRING,
    release_date DATE,
    runtime_min INT COMMENT 'duração real, segundo o TMDB',
    directors ARRAY<STRING>,
    top_cast ARRAY<STRING> COMMENT 'elenco principal, na ordem dos créditos',
    poster_path STRING COMMENT 'caminho no CDN do TMDB, ex.: /abc.jpg',
    backdrop_path STRING COMMENT 'imagem de fundo, também no CDN',
    file_path STRING COMMENT 'cópia do cartaz no volume',
    fetched_at TIMESTAMP
  )
""")

esquema = spark.table(TABELA).schema
spark_campos = [c for c in esquema.names if c != "fetched_at"]

sessao = requests.Session()
sessao.headers.update({"Authorization": f"Bearer {dbutils.secrets.get('cinestream', 'tmdb_token')}"})

# COMMAND ----------

def pedir(url, **params):
    """GET com novas tentativas quando o TMDB pede calma (429) ou falha do lado dele (5xx)."""
    for tentativa in range(5):
        resposta = sessao.get(url, params=params, timeout=30)
        if resposta.status_code == 429 or resposta.status_code >= 500:
            time.sleep(int(resposta.headers.get("Retry-After", 2**tentativa)))
            continue
        return resposta
    resposta.raise_for_status()


def ficha(tmdb_id):
    """Detalhes em português com os créditos, ou None se o id não existe mais."""
    resposta = pedir(f"{API}/movie/{tmdb_id}", language="pt-BR", append_to_response="credits")
    if resposta.status_code == 404:
        return None
    resposta.raise_for_status()
    return resposta.json()


def pelo_imdb(imdb_id):
    """Id atual do TMDB a partir do id do IMDb."""
    if not imdb_id:
        return None
    resposta = pedir(f"{API}/find/{imdb_id}", external_source="imdb_id")
    resposta.raise_for_status()
    achados = resposta.json().get("movie_results") or []
    return achados[0]["id"] if achados else None


def diverge(filme, ano):
    """Ano de lançamento no TMDB longe demais do ano do MovieLens: provavelmente é outro filme."""
    lancamento = filme.get("release_date") or ""
    return bool(ano and lancamento[:4].isdigit() and abs(int(lancamento[:4]) - ano) > TOLERANCIA_ANOS)


def buscar(movie_id, tmdb_id, imdb_id, ano):
    linha = {campo: None for campo in spark_campos}
    linha.update(movie_id=movie_id, tmdb_id=tmdb_id, imdb_id=imdb_id, status="sem_tmdb")

    filme = ficha(tmdb_id) if tmdb_id else None
    # id ausente, desatualizado ou apontando para outro filme no MovieLens: tenta pelo IMDb
    if filme is None or diverge(filme, ano):
        novo_id = pelo_imdb(imdb_id)
        alternativa = ficha(novo_id) if novo_id and novo_id != tmdb_id else None
        if alternativa is not None and (filme is None or not diverge(alternativa, ano)):
            filme, linha["tmdb_id"] = alternativa, novo_id
    if filme is None:
        return {**linha, "status": "nao_encontrado" if tmdb_id or imdb_id else "sem_tmdb"}

    overview = filme.get("overview")
    if not overview:  # muitos filmes antigos não têm sinopse em português
        overview = pedir(f"{API}/movie/{linha['tmdb_id']}", language="en-US").json().get("overview")
    creditos = filme.get("credits") or {}
    lancamento = filme.get("release_date")

    linha.update(
        title_pt=filme.get("title"),
        original_title=filme.get("original_title"),
        overview=overview or None,
        release_date=date.fromisoformat(lancamento) if lancamento else None,
        runtime_min=filme.get("runtime") or None,
        directors=[p["name"] for p in creditos.get("crew", []) if p.get("job") == "Director"],
        top_cast=[p["name"] for p in sorted(creditos.get("cast", []), key=lambda p: p.get("order", 999))[:ELENCO]],
        poster_path=filme.get("poster_path"),
        backdrop_path=filme.get("backdrop_path"),
    )
    caminho = f"{ACERVO}/{movie_id}.jpg"
    if diverge(filme, ano):  # guarda o que veio para conferência, mas o site não mostra
        if os.path.exists(caminho):
            os.remove(caminho)  # cartaz de outro filme, baixado antes da conferência por ano
        return {**linha, "status": "ano_divergente"}
    if not linha["poster_path"]:
        return {**linha, "status": "sem_cartaz"}

    # Sempre grava: depois da carga inicial, só passam por aqui filmes novos ou corrigidos
    imagem = pedir(f"{IMAGENS}{linha['poster_path']}")
    imagem.raise_for_status()
    with open(caminho, "wb") as arquivo:
        arquivo.write(imagem.content)
    return {**linha, "status": "ok", "file_path": caminho}

# COMMAND ----------

links = (
    spark.read.option("header", True).csv(LINKS)
    .select(
        F.col("movieId").cast("int").alias("movie_id"),
        F.col("tmdbId").cast("int").alias("tmdb_id"),
        F.concat(F.lit("tt"), F.col("imdbId")).alias("imdb_id"),
    )
)
filmes = spark.table(f"{CATALOG}.silver.movies").select("movie_id", F.col("release_year").alias("ano"))
ja_buscados = (
    spark.table(TABELA).join(filmes, "movie_id")
    # linhas 'ok' com ano divergente vêm de antes da conferência por ano: são buscadas de novo
    .filter(~((F.col("status") == "ok") & (F.abs(F.year("release_date") - F.col("ano")) > TOLERANCIA_ANOS)))
    .select("movie_id")
)
pendentes = filmes.join(links, "movie_id", "left").join(ja_buscados, "movie_id", "left_anti").orderBy("movie_id").collect()
print(f"{len(pendentes):,} filmes para buscar")

for inicio in range(0, len(pendentes), LOTE):
    lote = pendentes[inicio : inicio + LOTE]
    with ThreadPoolExecutor(THREADS) as pool:
        linhas = list(pool.map(lambda p: buscar(p.movie_id, p.tmdb_id, p.imdb_id, p.ano), lote))
    agora = datetime.now(timezone.utc)
    registros = [tuple({**linha, "fetched_at": agora}[campo] for campo in esquema.names) for linha in linhas]
    spark.createDataFrame(registros, esquema).createOrReplaceTempView("lote_cartazes")
    spark.sql(f"""
      MERGE INTO {TABELA} t USING lote_cartazes l ON t.movie_id = l.movie_id
      WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"  {inicio + len(lote):,} / {len(pendentes):,}")

# COMMAND ----------

display(spark.table(TABELA).groupBy("status").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conferência
# MAGIC Diferença de até 3 anos entre o MovieLens e o TMDB é aceita (relançamentos, festivais). Acima disso, o filme
# MAGIC fica como `ano_divergente` e o site não mostra a ficha. Esta lista mostra as diferenças menores, para conferir.

# COMMAND ----------

divergentes = (
    spark.table(TABELA).filter("status = 'ok'")
    .join(spark.table(f"{CATALOG}.silver.movies").select("movie_id", "title", "release_year"), "movie_id")
    .filter(F.abs(F.year("release_date") - F.col("release_year")) > 1)
    .orderBy(F.desc(F.abs(F.year("release_date") - F.col("release_year"))))
    .select("movie_id", "title", "release_year", "title_pt", "release_date", "tmdb_id")
)
print(f"{divergentes.count()} filmes com 2 ou 3 anos de diferença")
display(divergentes)

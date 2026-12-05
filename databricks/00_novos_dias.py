# Databricks notebook source
# MAGIC %md
# MAGIC # 🎲 Novos dias: a plataforma continua funcionando
# MAGIC
# MAGIC O SQL Server local guarda o histórico simulado até 21/10/2026. Daí em diante, os dias novos nascem aqui,
# MAGIC sem depender do PC ligado: o notebook lê o estado atual da Silver, simula os dias que faltam até ontem
# MAGIC e grava Parquet na landing, **no mesmo formato do extrator**. A Bronze não sabe a diferença.
# MAGIC
# MAGIC - **Mesmas regras** de `data_generator/02_simulate_platform.py`: cadastros com sazonalidade, cobrança
# MAGIC   mensal, churn maior nos primeiros meses, trocas de plano, reativações, sessões à noite e no fim de semana.
# MAGIC - **Cada usuário continua quem era**: o ritmo de sessões, o aparelho, os gêneros favoritos e a forma de
# MAGIC   pagamento vêm do histórico dele na Silver.
# MAGIC - **Decisões sorteadas por assinatura e ciclo**: o sorteio depende só de (assinatura, ciclo), então já se sabe
# MAGIC   hoje se ela vai cancelar no próximo aniversário. Assim o uso cai nos 30 dias anteriores, como na simulação.
# MAGIC - **Recupera dias perdidos**: se o job ficar parado, a próxima execução gera todos os dias que faltam
# MAGIC   (até 60 por vez).
# MAGIC - **Não gera o mesmo dia duas vezes**: `_state/simulador.json` guarda o último dia enviado. Se ele ainda não
# MAGIC   chegou à Silver (a Bronze falhou, por exemplo), o notebook não gera nada e deixa a Bronze alcançar.
# MAGIC
# MAGIC Os ids continuam a partir do maior id da Silver. Por isso o SQL Server não deve mais receber dados novos.

# COMMAND ----------

import glob
import json
import os
import unicodedata
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dateutil.relativedelta import relativedelta
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = "cinestream"
SILVER = f"{CATALOG}.silver"
LANDING = f"/Volumes/{CATALOG}/landing/raw"
STATE_PATH = f"{LANDING}/_state/simulador.json"
FUSO = ZoneInfo("America/Sao_Paulo")
MAX_DIAS = 60  # por execução

# "teste" grava em raw/_teste, que a Bronze não lê, e não mexe no estado
dbutils.widgets.dropdown("modo", "gravar", ["gravar", "teste"])
MODO = dbutils.widgets.get("modo")
SAIDA = LANDING if MODO == "gravar" else f"{LANDING}/_teste"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parâmetros
# MAGIC Os mesmos de `data_generator/02_simulate_platform.py`. Se mudar lá, mude aqui.

# COMMAND ----------

SEED = 42

PLAN_MIX = {"Basico": 0.45, "Padrao": 0.38, "Premium": 0.17}
PLAN_ORDER = ["Basico", "Padrao", "Premium"]
PLAN_SESSION_FACTOR = {"Basico": 0.85, "Padrao": 1.0, "Premium": 1.25}
PLAN_CHURN_FACTOR = {"Basico": 1.2, "Padrao": 1.0, "Premium": 0.85}

PLAN_CHANGE_RATE = 0.03
UPGRADE_SHARE = 0.65
PAYMENT_FAIL_RATE = 0.012
REFUND_RATE = 0.004
WINBACK_RATE = 0.15
WINBACK_DAYS = (30, 180)       # quem cancelou volta entre 1 e 6 meses depois
SIGNUP_GROWTH_MONTHLY = 0.03   # a simulação original triplicou os cadastros em 22 meses

SESSIONS_PER_WEEK_MEAN = 1.6
PRE_CHURN_FACTOR = 0.4
FAVORITE_GENRE_SHARE = 0.5
RATING_RATE_COMPLETED = 0.15
RATING_RATE_ABANDONED = 0.03

DEVICES = ["tv", "mobile", "notebook", "tablet"]
DEVICE_MIX = [0.50, 0.25, 0.18, 0.07]
PRIMARY_DEVICE_SHARE = 0.7
PAYMENT_METHODS = ["credit_card", "pix", "boleto"]
PAYMENT_MIX = [0.70, 0.22, 0.08]

DOW_WEIGHT = np.array([0.85, 0.85, 0.90, 0.95, 1.10, 1.25, 1.20])  # seg..dom
MONTH_WEIGHT = {1: 1.15, 2: 0.95, 3: 0.95, 4: 0.95, 5: 0.95, 6: 1.0,
                7: 1.15, 8: 0.95, 9: 0.95, 10: 1.0, 11: 1.0, 12: 1.2}
SIGNUP_MONTH_WEIGHT = {1: 1.25, 7: 1.15, 12: 1.2}

HOUR_WEEKDAY = np.array([0.6, 0.3, 0.15, 0.1, 0.1, 0.1, 0.2, 0.4, 0.5, 0.6, 0.7, 0.9,
                         1.3, 1.2, 0.9, 0.9, 1.0, 1.3, 2.0, 2.8, 3.8, 4.2, 3.6, 1.8])
HOUR_WEEKEND = np.array([1.0, 0.6, 0.35, 0.2, 0.1, 0.1, 0.15, 0.3, 0.6, 1.0, 1.4, 1.7,
                         1.9, 2.0, 2.2, 2.3, 2.3, 2.3, 2.5, 2.9, 3.5, 3.8, 3.4, 2.2])

STATES = {
    "SP": (21.9, "São Paulo"), "MG": (10.0, "Belo Horizonte"), "RJ": (8.1, "Rio de Janeiro"),
    "BA": (6.9, "Salvador"), "PR": (5.6, "Curitiba"), "RS": (5.3, "Porto Alegre"),
    "PE": (4.5, "Recife"), "CE": (4.3, "Fortaleza"), "PA": (4.0, "Belém"),
    "SC": (3.7, "Florianópolis"), "GO": (3.5, "Goiânia"), "MA": (3.3, "São Luís"),
    "AM": (1.9, "Manaus"), "ES": (1.9, "Vitória"), "PB": (1.9, "João Pessoa"),
    "MT": (1.8, "Cuiabá"), "RN": (1.6, "Natal"), "PI": (1.6, "Teresina"),
    "AL": (1.5, "Maceió"), "DF": (1.4, "Brasília"), "MS": (1.4, "Campo Grande"),
    "SE": (1.1, "Aracaju"), "RO": (0.8, "Porto Velho"), "TO": (0.7, "Palmas"),
    "AC": (0.4, "Rio Branco"), "AP": (0.4, "Macapá"), "RR": (0.3, "Boa Vista"),
}

FIRST_NAMES = [
    "Ana", "Maria", "Juliana", "Fernanda", "Camila", "Beatriz", "Larissa", "Gabriela", "Mariana", "Letícia",
    "Patrícia", "Aline", "Bruna", "Carolina", "Amanda", "Vanessa", "Luana", "Isabela", "Rafaela", "Natália",
    "Sofia", "Helena", "Alice", "Laura", "Manuela", "Valentina", "Júlia", "Lívia", "Clara", "Débora",
    "João", "José", "Pedro", "Lucas", "Gabriel", "Rafael", "Mateus", "Gustavo", "Felipe", "Bruno",
    "Rodrigo", "Thiago", "Leonardo", "Eduardo", "Marcelo", "Daniel", "Vinícius", "André", "Diego", "Carlos",
    "Miguel", "Arthur", "Heitor", "Davi", "Bernardo", "Samuel", "Enzo", "Murilo", "Caio", "Henrique",
]
LAST_NAMES = [
    "Silva", "Santos", "Oliveira", "Souza", "Rodrigues", "Ferreira", "Alves", "Pereira", "Lima", "Gomes",
    "Costa", "Ribeiro", "Martins", "Carvalho", "Almeida", "Lopes", "Soares", "Fernandes", "Vieira", "Barbosa",
    "Rocha", "Dias", "Nascimento", "Andrade", "Moreira", "Nunes", "Marques", "Machado", "Mendes", "Freitas",
    "Cardoso", "Ramos", "Gonçalves", "Santana", "Teixeira", "Araújo", "Pinto", "Correia", "Moura", "Cavalcanti",
]
EMAIL_DOMAINS = ["gmail.com", "hotmail.com", "outlook.com", "yahoo.com.br", "uol.com.br", "icloud.com"]
EMAIL_MIX = [0.55, 0.15, 0.12, 0.08, 0.05, 0.05]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Quais dias gerar

# COMMAND ----------

ultimo_silver = spark.table(f"{SILVER}.viewing_sessions").agg(F.max("started_at")).first()[0].date()
estado = json.load(open(STATE_PATH)) if os.path.exists(STATE_PATH) else {}
ontem = datetime.now(FUSO).date() - timedelta(days=1)

if estado.get("ultimo_dia") and date.fromisoformat(estado["ultimo_dia"]) > ultimo_silver:
    dbutils.notebook.exit(
        f"Os dias até {estado['ultimo_dia']} já estão na landing e ainda não chegaram à Silver. Nada gerado."
    )

primeiro = ultimo_silver + timedelta(days=1)
dias = [primeiro + timedelta(days=i) for i in range((ontem - primeiro).days + 1)][:MAX_DIAS]
if not dias:
    dbutils.notebook.exit(f"A Silver já vai até {ultimo_silver}. Nada a gerar.")

FIM_SILVER = pd.Timestamp(ultimo_silver) + pd.Timedelta(days=1, seconds=-1)
LIMITE = pd.Timestamp(dias[-1]) + pd.Timedelta(days=1, seconds=-1)  # nada acontece depois disto
print(f"Silver até {ultimo_silver}. Gerando {len(dias)} dia(s): {dias[0]} a {dias[-1]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Utilitários

# COMMAND ----------

CONTINUA, CANCELA, TROCA, FALHA = 0, 1, 2, 3


def ascii_slug(s: str) -> str:
    return unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()


def horas(rng, n, fim_de_semana):
    w = HOUR_WEEKEND if fim_de_semana else HOUR_WEEKDAY
    return rng.choice(24, size=n, p=w / w.sum())


def _mistura(x):
    """splitmix64: espalha os bits de um inteiro de 64 bits."""
    x = x + np.uint64(0x9E3779B97F4A7C15)
    x = (x ^ (x >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
    x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
    return x ^ (x >> np.uint64(31))


def sorteio(*chaves):
    """Número entre 0 e 1 que depende só das chaves: a mesma assinatura no mesmo ciclo tira sempre o mesmo."""
    chaves = [np.atleast_1d(np.asarray(k)).astype(np.uint64) for k in chaves]
    x = np.full(np.broadcast_shapes(*(k.shape for k in chaves)), SEED, dtype=np.uint64)
    for k in chaves:
        x = _mistura(x ^ k)
    return (x >> np.uint64(11)) / 2.0**53


def meses(inicio, fim):
    """Meses de calendário entre duas séries de datas (o tempo de casa no aniversário)."""
    return (fim.dt.year - inicio.dt.year) * 12 + (fim.dt.month - inicio.dt.month)


def decidir(sub_ids, ciclos, tenure, planos, lam):
    """O que acontece no aniversário de cada assinatura, na mesma ordem da simulação original."""
    planos = pd.Series(np.asarray(planos))
    base = 0.03 + 0.06 * np.exp(-(np.asarray(tenure, float) - 1) / 2.5)
    engajamento = np.where(lam < 0.7, 1.4, np.where(lam > 2.5, 0.7, 1.0))
    p_cancela = base * planos.map(PLAN_CHURN_FACTOR).to_numpy() * engajamento

    idx = planos.map(PLAN_ORDER.index).to_numpy()
    destino = np.where(sorteio(sub_ids, ciclos, 3) < UPGRADE_SHARE, idx + 1, idx - 1)
    troca = (sorteio(sub_ids, ciclos, 2) < PLAN_CHANGE_RATE) & (destino >= 0) & (destino <= 2)

    decisao = np.select(
        [sorteio(sub_ids, ciclos, 1) < p_cancela, troca, sorteio(sub_ids, ciclos, 4) < PAYMENT_FAIL_RATE],
        [CANCELA, TROCA, FALHA],
        CONTINUA,
    )
    return decisao, np.array(PLAN_ORDER)[np.clip(destino, 0, 2)]


def proxima_cobranca(inicio, depois_de):
    """Menor ciclo k cuja cobrança (início + k meses) cai depois de `depois_de`."""
    inicio = inicio.to_pydatetime()
    k = max((depois_de.year - inicio.year) * 12 + depois_de.month - inicio.month, 1)
    while inicio + relativedelta(months=k) <= depois_de:
        k += 1
    return k, pd.Timestamp(inicio + relativedelta(months=k))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Estado atual, lido da Silver

# COMMAND ----------

planos = spark.table(f"{SILVER}.plans").select("plan_id", "plan_name", "monthly_price").toPandas()
PRECO = dict(zip(planos.plan_name, planos.monthly_price))
PLANO_ID = dict(zip(planos.plan_name, planos.plan_id.astype(int)))
PLANO_NOME = dict(zip(planos.plan_id.astype(int), planos.plan_name))

usuarios = spark.table(f"{SILVER}.users").select("user_id", "signup_at").toPandas()
assin = spark.table(f"{SILVER}.subscriptions").toPandas()
assin["plano"] = assin.plan_id.astype(int).map(PLANO_NOME)
assin = assin.set_index("subscription_id", drop=False)

sess = spark.table(f"{SILVER}.viewing_sessions")
por_usuario = (
    sess.groupBy("user_id")
    .agg(F.count("*").alias("n_sessoes"), F.mode("device_type").alias("aparelho"))
    .toPandas().set_index("user_id")
)
ordem = Window.partitionBy("user_id").orderBy(F.desc("n"), "genre_id")
favoritos = (
    sess.join(spark.table(f"{SILVER}.movie_genres"), "movie_id")
    .groupBy("user_id", "genre_id").agg(F.count("*").alias("n"))
    .withColumn("ordem", F.row_number().over(ordem)).filter("ordem <= 2")
    .toPandas().pivot(index="user_id", columns="ordem", values="genre_id")
)
metodo = (
    spark.table(f"{SILVER}.payments")
    .join(spark.table(f"{SILVER}.subscriptions").select("subscription_id", "user_id"), "subscription_id")
    .groupBy("user_id").agg(F.max_by("payment_method", "created_at").alias("metodo"))
    .toPandas().set_index("user_id").metodo
)

# Catálogo: popularidade pelas sessões e "qualidade" pela média das notas, encolhida para 3,5
catalogo = (
    spark.table(f"{SILVER}.movies").select("movie_id", F.col("duration_min").cast("int"))
    .join(sess.groupBy("movie_id").agg(F.count("*").alias("vezes")), "movie_id", "left")
    .join(
        spark.table(f"{SILVER}.ratings").groupBy("movie_id")
        .agg(F.sum(F.col("rating").cast("double")).alias("soma"), F.count("*").alias("notas")),
        "movie_id", "left",
    )
    .fillna(0).toPandas().set_index("movie_id")
)
catalogo["popularity"] = catalogo.vezes + 1.0
catalogo["quality"] = (catalogo.soma + 3.5 * 10) / (catalogo.notas + 10)

movie_genres = spark.table(f"{SILVER}.movie_genres").select("movie_id", "genre_id").toPandas()
mg = movie_genres.merge(catalogo[["popularity"]], left_on="movie_id", right_index=True)
genre_movies = {
    g: (grp.movie_id.to_numpy(), (grp.popularity / grp.popularity.sum()).to_numpy())
    for g, grp in mg.groupby("genre_id")
}
genre_weight = mg.groupby("genre_id").popularity.sum()
GENEROS, GENERO_P = genre_weight.index.to_numpy(), (genre_weight / genre_weight.sum()).to_numpy()

pares = spark.table(f"{SILVER}.ratings").select("user_id", "movie_id").toPandas()
avaliados = set((pares.user_id.astype(np.int64) * 1_000_000 + pares.movie_id).tolist())  # uma nota por par

proximo = spark.sql(f"""
    SELECT (SELECT max(user_id) FROM {SILVER}.users) AS user,
           (SELECT max(subscription_id) FROM {SILVER}.subscriptions) AS subscription,
           (SELECT max(payment_id) FROM {SILVER}.payments) AS payment,
           (SELECT max(session_id) FROM {SILVER}.viewing_sessions) AS session,
           (SELECT max(rating_id) FROM {SILVER}.ratings) AS rating
""").first().asDict()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Perfil de cada usuário
# MAGIC
# MAGIC O ritmo de sessões por semana (`lam`) parte da mesma distribuição da simulação, Gama(2; 0,8), e é
# MAGIC atualizado com o que cada um assistiu até hoje: quem tem muito histórico fica com o próprio ritmo.

# COMMAND ----------

rng0 = np.random.default_rng([SEED, primeiro.toordinal()])

perfil = pd.DataFrame(index=pd.Index(usuarios.user_id.to_numpy(), name="user_id"))
n = len(perfil)
exposicao = (assin.ended_at.fillna(FIM_SILVER) - assin.started_at).dt.total_seconds() / (7 * 86400)
semanas = exposicao.groupby(assin.user_id).sum().reindex(perfil.index).fillna(0)
fator_plano = (
    assin.sort_values("started_at").groupby("user_id").plano.last()
    .reindex(perfil.index).map(PLAN_SESSION_FACTOR).fillna(1.0)
)
n_sessoes = por_usuario.n_sessoes.reindex(perfil.index).fillna(0)
perfil["lam"] = (2.0 + n_sessoes) / (1 / (SESSIONS_PER_WEEK_MEAN / 2.0) + semanas * fator_plano)

aparelho = por_usuario.aparelho.reindex(perfil.index).map({d: i for i, d in enumerate(DEVICES)})
perfil["device"] = aparelho.fillna(pd.Series(rng0.choice(4, n, p=DEVICE_MIX), index=perfil.index)).astype(int)

pagamento = metodo.reindex(perfil.index).map({m: i for i, m in enumerate(PAYMENT_METHODS)})
perfil["pay_method"] = pagamento.fillna(pd.Series(rng0.choice(3, n, p=PAYMENT_MIX), index=perfil.index)).astype(int)

sorteados = pd.DataFrame(rng0.choice(GENEROS, (n, 2), p=GENERO_P), index=perfil.index)
perfil["fav1"] = favoritos.get(1, pd.Series(dtype=float)).reindex(perfil.index).fillna(sorteados[0]).astype(int)
perfil["fav2"] = favoritos.get(2, pd.Series(dtype=float)).reindex(perfil.index).fillna(sorteados[1]).astype(int)

# Viés nas notas: normal(0; 0,4), fixo por usuário
u1, u2 = sorteio(perfil.index, 0, 6), sorteio(perfil.index, 0, 7)
perfil["bias"] = 0.4 * np.sqrt(-2 * np.log(np.maximum(u1, 1e-12))) * np.cos(2 * np.pi * u2)

# Início da sequência atual de assinaturas: trocar de plano não zera o tempo de casa, cancelar zera
quebra = assin[assin.end_reason.isin(["canceled", "payment_failed"])].groupby("user_id").ended_at.max()
na_sequencia = assin.user_id.map(quebra).isna() | (assin.started_at >= assin.user_id.map(quebra))
inicio_sequencia = assin[na_sequencia].groupby("user_id").started_at.min()

# Próxima cobrança de cada assinatura ativa
assin["_ciclo"], assin["_proxima"] = np.nan, pd.NaT
ativas = assin.index[assin.status == "active"]
proximas = [proxima_cobranca(i, FIM_SILVER.to_pydatetime()) for i in assin.loc[ativas, "started_at"]]
assin.loc[ativas, "_ciclo"] = [k for k, _ in proximas]
assin.loc[ativas, "_proxima"] = [p for _, p in proximas]
assin["_proxima"] = pd.to_datetime(assin["_proxima"])

# Cadastros por dia: média dos últimos 28 dias, sem a sazonalidade, com crescimento a partir do meio da janela
janela_ref = pd.date_range(end=pd.Timestamp(ultimo_silver), periods=28)
peso_ref = np.mean([SIGNUP_MONTH_WEIGHT.get(d.month, 1.0) for d in janela_ref])
taxa_cadastro = (usuarios.signup_at >= janela_ref[0]).sum() / 28 / peso_ref
meio_ref = janela_ref[14]

print(f"{len(perfil):,} usuários · {len(ativas):,} assinaturas ativas · {taxa_cadastro:.0f} cadastros/dia")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Simulação, um dia por vez

# COMMAND ----------

novos_usuarios, pagamentos, sessoes, avaliacoes, resumo = [], [], [], [], []
tocadas = set()


def novo_id(tabela):
    proximo[tabela] += 1
    return proximo[tabela]


def cobrar(sid, uid, plano, quando, rng, falhou=False):
    m = int(perfil.at[uid, "pay_method"])
    if falhou:
        status, pago = "failed", pd.NaT
    else:
        status = "refunded" if rng.random() < REFUND_RATE else "paid"
        atraso = (pd.Timedelta(seconds=int(rng.integers(5, 300))) if m == 0
                  else pd.Timedelta(hours=rng.random() * 6) if m == 1
                  else pd.Timedelta(days=1 + rng.random() * 2))
        pago = min(quando + atraso, LIMITE)
    if status == "refunded":
        atualizado = min(pago + pd.Timedelta(days=int(rng.integers(1, 8))), LIMITE)
    else:
        atualizado = quando if pd.isna(pago) else pago
    pagamentos.append({
        "payment_id": novo_id("payment"), "subscription_id": sid, "reference_month": quando.date().replace(day=1),
        "amount": PRECO[plano], "payment_method": PAYMENT_METHODS[m], "status": status,
        "paid_at": pago, "created_at": quando, "updated_at": atualizado,
    })


def encerrar(sid, quando, motivo):
    assin.loc[sid, ["status", "ended_at", "end_reason", "updated_at", "_proxima"]] = (
        ["ended", quando, motivo, quando, pd.NaT]
    )
    tocadas.add(sid)


def abrir(uid, plano, quando, rng):
    sid = novo_id("subscription")
    cobrar(sid, uid, plano, quando, rng)  # a primeira cobrança nunca falha, como na simulação
    tocadas.add(sid)
    return {
        "subscription_id": sid, "user_id": uid, "plan_id": PLANO_ID[plano], "plano": plano, "status": "active",
        "started_at": quando, "ended_at": pd.NaT, "end_reason": None, "created_at": quando, "updated_at": quando,
        "_ciclo": 1, "_proxima": quando + relativedelta(months=1),
    }


def gerar_usuarios(rng, n, dia, fim_de_semana):
    ids = np.array([novo_id("user") for _ in range(n)])
    signup = (pd.Timestamp(dia) + pd.to_timedelta(horas(rng, n, fim_de_semana), unit="h")
              + pd.to_timedelta(rng.integers(0, 3600, n), unit="s")).sort_values()
    first, last1, last2 = rng.choice(FIRST_NAMES, n), rng.choice(LAST_NAMES, n), rng.choice(LAST_NAMES, n)
    domains = rng.choice(EMAIL_DOMAINS, n, p=EMAIL_MIX)
    idade = np.clip(rng.normal(34, 11, n), 18, 75)
    codes = list(STATES)
    pw = np.array([STATES[c][0] for c in codes])
    state = rng.choice(codes, n, p=pw / pw.sum())
    users = pd.DataFrame({
        "user_id": ids,
        "full_name": [f"{f} {a} {b}" for f, a, b in zip(first, last1, last2)],
        "email": [f"{ascii_slug(f)}.{ascii_slug(b)}{u}@{d}" for f, b, u, d in zip(first, last2, ids, domains)],
        "birth_date": (signup - pd.to_timedelta(idade * 365.25, unit="D")).normalize().date,
        "state_code": state,
        "city": [STATES[s][1] for s in state],
        "signup_at": signup,
    })
    users["created_at"] = users["updated_at"] = users["signup_at"]
    favs = np.array([rng.choice(GENEROS, 2, replace=False, p=GENERO_P) for _ in range(n)])
    traits = pd.DataFrame({
        "lam": rng.gamma(2.0, SESSIONS_PER_WEEK_MEAN / 2.0, n),
        "device": rng.choice(4, n, p=DEVICE_MIX),
        "pay_method": rng.choice(3, n, p=PAYMENT_MIX),
        "fav1": favs[:, 0], "fav2": favs[:, 1],
        "bias": rng.normal(0, 0.4, n),
    }, index=pd.Index(ids, name="user_id"))
    return users, traits


def gerar_sessoes(rng, dia, fim_de_semana, janela, fator):
    inicio_dia = pd.Timestamp(dia)
    peso = DOW_WEIGHT[dia.weekday()] * MONTH_WEIGHT[dia.month]
    lam = janela.user_id.map(perfil.lam).to_numpy()
    esperado = lam / 7.0 * janela.plano.map(PLAN_SESSION_FACTOR).to_numpy() * peso * fator
    rep = np.repeat(np.arange(len(janela)), rng.poisson(esperado))
    n = len(rep)
    if n == 0:
        return None

    uid = janela.user_id.to_numpy()[rep]
    started = (inicio_dia + pd.to_timedelta(horas(rng, n, fim_de_semana) * 3600 + rng.integers(0, 3600, n),
                                            unit="s")).to_numpy()
    keep = (started >= janela.started_at.to_numpy()[rep]) & (started <= janela.ended_at.fillna(LIMITE).to_numpy()[rep])

    # filme: metade vem dos gêneros favoritos, o resto da popularidade geral
    movie = rng.choice(catalogo.index.to_numpy(), n, p=(catalogo.popularity / catalogo.popularity.sum()).to_numpy())
    fav = np.where(rng.random(n) < 0.5, perfil.fav1.reindex(uid).to_numpy(), perfil.fav2.reindex(uid).to_numpy())
    do_favorito = rng.random(n) < FAVORITE_GENRE_SHARE
    for g, (g_movies, g_p) in genre_movies.items():
        mask = do_favorito & (fav == g)
        if mask.any():
            movie[mask] = rng.choice(g_movies, mask.sum(), p=g_p)

    device = np.where(rng.random(n) < PRIMARY_DEVICE_SHARE, perfil.device.reindex(uid).to_numpy(),
                      rng.choice(4, n, p=DEVICE_MIX))
    quality = catalogo.quality.reindex(movie).to_numpy()
    duration = catalogo.duration_min.reindex(movie).to_numpy()
    p_complete = np.clip(0.55 + 0.25 * (quality - 3.5), 0.25, 0.85) - np.where(device == 1, 0.08, 0.0)
    completed = rng.random(n) < p_complete
    early = (~completed) & (rng.random(n) < 0.55)
    progress = np.round(np.where(completed, np.where(rng.random(n) < 0.5, 100.0, rng.uniform(92, 100, n)),
                                 np.where(early, rng.uniform(2, 30, n), rng.uniform(30, 92, n))), 2)
    watched = np.round(progress / 100 * duration * 60).astype(np.int64)
    ended = started + (watched * (1 + rng.uniform(0, 0.15, n))).astype("timedelta64[s]")
    keep &= ended <= LIMITE.to_datetime64()

    s = pd.DataFrame({
        "user_id": uid, "movie_id": movie, "device_type": np.array(DEVICES)[device],
        "started_at": started, "ended_at": ended, "watched_seconds": watched, "progress_pct": progress,
        "_quality": quality,
    })[keep].sort_values("started_at", kind="stable").reset_index(drop=True)
    s.insert(0, "session_id", np.arange(proximo["session"] + 1, proximo["session"] + 1 + len(s)))
    proximo["session"] += len(s)
    s["created_at"] = s["updated_at"] = s["ended_at"]
    return s


def gerar_avaliacoes(rng, s):
    completed = s.progress_pct.to_numpy() >= 90
    rated = s[rng.random(len(s)) < np.where(completed, RATING_RATE_COMPLETED, RATING_RATE_ABANDONED)].copy()
    penalty = np.where(rated.progress_pct.to_numpy() >= 90, 0.0, -1.0)
    value = (rated._quality.to_numpy() + perfil.bias.reindex(rated.user_id).to_numpy() + penalty
             + rng.normal(0, 0.6, len(rated)))
    rated["rating"] = np.clip(np.round(value * 2) / 2, 0.5, 5.0)
    rated["rated_at"] = rated.ended_at + pd.to_timedelta(rng.integers(0, 1200, len(rated)), unit="s")
    rated = rated[rated.rated_at <= LIMITE].drop_duplicates(["user_id", "movie_id"])
    chave = rated.user_id.astype(np.int64) * 1_000_000 + rated.movie_id
    rated = rated[~chave.isin(avaliados)]
    avaliados.update(chave[chave.index.isin(rated.index)].tolist())
    r = rated[["user_id", "movie_id", "rating", "rated_at"]].reset_index(drop=True)
    r.insert(0, "rating_id", np.arange(proximo["rating"] + 1, proximo["rating"] + 1 + len(r)))
    proximo["rating"] += len(r)
    r["created_at"] = r["updated_at"] = r["rated_at"]
    return r


for dia in dias:
    rng = np.random.default_rng([SEED, dia.toordinal()])
    inicio_dia, fim_dia = pd.Timestamp(dia), pd.Timestamp(dia) + pd.Timedelta(days=1)
    fim_de_semana = dia.weekday() >= 5
    abertas = []
    eventos = {"canceled": 0, "plan_change": 0, "payment_failed": 0, "renovacoes": 0, "voltas": 0}

    # 1. Aniversários: cancela, troca de plano, falha na cobrança ou renova
    vence = assin[(assin.status == "active") & (assin._proxima >= inicio_dia) & (assin._proxima < fim_dia)]
    if len(vence):
        decisao, destino = decidir(
            vence.subscription_id.to_numpy(), vence._ciclo.to_numpy(),
            meses(vence.user_id.map(inicio_sequencia), vence._proxima).to_numpy(),
            vence.plano.to_numpy(), vence.user_id.map(perfil.lam).to_numpy(),
        )
        for (sid, s), d, novo_plano in zip(vence.iterrows(), decisao, destino):
            quando, uid = s._proxima, int(s.user_id)
            if d == CANCELA:
                encerrar(sid, quando, "canceled")
                eventos["canceled"] += 1
            elif d == TROCA:
                encerrar(sid, quando, "plan_change")
                abertas.append(abrir(uid, novo_plano, quando, rng))
                eventos["plan_change"] += 1
            elif d == FALHA:
                cobrar(sid, uid, s.plano, quando, rng, falhou=True)
                encerrar(sid, quando, "payment_failed")
                eventos["payment_failed"] += 1
            else:
                cobrar(sid, uid, s.plano, quando, rng)
                k = int(s._ciclo) + 1
                assin.loc[sid, ["_ciclo", "_proxima"]] = [k, pd.Timestamp(s.started_at + relativedelta(months=k))]
                eventos["renovacoes"] += 1

    # 2. Cadastros novos, cada um com a primeira assinatura
    meses_desde_ref = (inicio_dia - meio_ref).days / 30
    esperado = taxa_cadastro * SIGNUP_MONTH_WEIGHT.get(dia.month, 1.0) * (1 + SIGNUP_GROWTH_MONTHLY) ** meses_desde_ref
    n_novos = int(rng.poisson(esperado))
    if n_novos:
        users, traits = gerar_usuarios(rng, n_novos, dia, fim_de_semana)
        novos_usuarios.append(users)
        perfil = pd.concat([perfil, traits])
        planos_novos = rng.choice(list(PLAN_MIX), n_novos, p=list(PLAN_MIX.values()))
        for uid, quando, plano in zip(users.user_id, users.signup_at, planos_novos):
            inicio_sequencia.loc[uid] = quando
            abertas.append(abrir(int(uid), plano, quando, rng))

    # 3. Quem cancelou há 1 a 6 meses pode voltar
    ultima = assin.sort_values("started_at").groupby("user_id").tail(1)
    candidatos = ultima[(ultima.end_reason == "canceled")
                        & (ultima.ended_at <= inicio_dia - pd.Timedelta(days=WINBACK_DAYS[0]))
                        & (ultima.ended_at > inicio_dia - pd.Timedelta(days=WINBACK_DAYS[1]))]
    voltam = candidatos[rng.random(len(candidatos)) < WINBACK_RATE / (WINBACK_DAYS[1] - WINBACK_DAYS[0])]
    for uid in voltam.user_id:
        quando = inicio_dia + pd.Timedelta(hours=int(horas(rng, 1, fim_de_semana)[0]),
                                           seconds=int(rng.integers(0, 3600)))
        inicio_sequencia.loc[uid] = quando
        abertas.append(abrir(int(uid), rng.choice(list(PLAN_MIX), p=list(PLAN_MIX.values())), quando, rng))
        eventos["voltas"] += 1

    if abertas:
        assin = pd.concat([assin, pd.DataFrame(abertas).set_index("subscription_id", drop=False)])

    # 4. Sessões de quem teve assinatura em algum momento do dia
    janela = assin[(assin.started_at < fim_dia) & (assin.ended_at.isna() | (assin.ended_at >= inicio_dia))]
    fator = np.where(janela.end_reason.isin(["canceled", "payment_failed"]), PRE_CHURN_FACTOR, 1.0)
    ativa = (janela.status == "active").to_numpy()
    at = janela[ativa]
    dec, _ = decidir(
        at.subscription_id.to_numpy(), at._ciclo.to_numpy(),
        meses(at.user_id.map(inicio_sequencia), at._proxima).to_numpy(),
        at.plano.to_numpy(), at.user_id.map(perfil.lam).to_numpy(),
    )
    vai_sair = np.isin(dec, [CANCELA, FALHA]) & ((at._proxima.dt.normalize() - inicio_dia).dt.days < 30).to_numpy()
    fator[np.flatnonzero(ativa)[vai_sair]] = PRE_CHURN_FACTOR

    s = gerar_sessoes(rng, dia, fim_de_semana, janela, fator)
    n_sessoes_dia, n_notas_dia = 0, 0
    if s is not None:
        sessoes.append(s.drop(columns="_quality"))
        avaliacoes.append(gerar_avaliacoes(rng, s))
        n_sessoes_dia, n_notas_dia = len(s), len(avaliacoes[-1])

    resumo.append((str(dia), n_novos, eventos["renovacoes"], eventos["canceled"], eventos["payment_failed"],
                   eventos["plan_change"], eventos["voltas"], n_sessoes_dia, n_notas_dia))

display(spark.createDataFrame(
    resumo,
    "dia string, cadastros int, renovacoes int, cancelamentos int, falhas_pagamento int, "
    "trocas_plano int, voltas int, sessoes int, avaliacoes int",
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grava na landing
# MAGIC
# MAGIC O schema de cada arquivo é copiado de um Parquet que o extrator já enviou, então os tipos batem
# MAGIC (`DECIMAL(10,2)`, `timestamp` sem fuso etc.). Depois de gravar tudo, o estado registra o último dia.

# COMMAND ----------

agora = datetime.now(timezone.utc)
run_id, ingest_date = agora.strftime("%Y%m%dT%H%M%S"), agora.strftime("%Y-%m-%d")


def decimais(valores, casas):
    return [Decimal(f"{v:.{casas}f}") for v in valores]


def gravar(tabela, df):
    if df.empty:
        print(f"⚪ {tabela:<17} nada novo")
        return
    modelo = sorted(glob.glob(f"{LANDING}/{tabela}/ingest_date=*/*.parquet"))[0]
    schema = pq.read_schema(modelo).remove_metadata()
    df = df[schema.names].copy()
    for campo in schema:
        if pa.types.is_timestamp(campo.type):
            df[campo.name] = pd.to_datetime(df[campo.name]).dt.floor("s")
    destino = f"{SAIDA}/{tabela}/ingest_date={ingest_date}/{tabela}_{run_id}_000.parquet"
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    pq.write_table(pa.Table.from_pandas(df, schema=schema, preserve_index=False), destino, compression="snappy")
    print(f"✅ {tabela:<17} {len(df):>9,} linhas  →  {destino}")


assinaturas = assin.loc[sorted(tocadas)].reset_index(drop=True)
sessoes_df = pd.concat(sessoes, ignore_index=True)
sessoes_df["progress_pct"] = decimais(sessoes_df.progress_pct, 2)
avaliacoes_df = pd.concat(avaliacoes, ignore_index=True)
avaliacoes_df["rating"] = decimais(avaliacoes_df.rating, 1)

gravar("users", pd.concat(novos_usuarios, ignore_index=True) if novos_usuarios else pd.DataFrame())
gravar("subscriptions", assinaturas)
gravar("payments", pd.DataFrame(pagamentos))
gravar("viewing_sessions", sessoes_df)
gravar("ratings", avaliacoes_df)

if MODO == "gravar":
    os.makedirs(os.path.dirname(STATE_PATH), exist_ok=True)
    with open(STATE_PATH, "w") as f:
        json.dump({"ultimo_dia": str(dias[-1]), "run_id": run_id}, f, indent=2)
    print(f"\nEstado: último dia gerado = {dias[-1]}")

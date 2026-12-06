# CineStream Data Platform

Projeto de dados de ponta a ponta para uma **plataforma de streaming fictícia**: os dados saem de um SQL Server, passam pelo Databricks e chegam a um dashboard em 3D na web.

**Site:** https://cine-stream-eight-mu.vercel.app/ (dashboard em construção)

![Mapa do projeto](docs/mapa.png)

<sub>Para editar o mapa, abra `docs/mapa.excalidraw` em [excalidraw.com](https://excalidraw.com).</sub>

## O que o dashboard responde

| Página | Indicadores |
|---|---|
| Visão executiva | Assinantes ativos, novos, cancelamentos, churn, MRR, ticket médio, receita por plano |
| Conteúdo | Top filmes por horas assistidas, gêneros, taxa de conclusão, abandono, nota x popularidade |
| Comportamento | Mapa de calor dia x hora, consumo por dispositivo e por estado |
| Retenção *(v2)* | Análise de coorte |

## Pastas

| Caminho | Para que serve |
|---|---|
| `data_generator/` | Cria o banco de origem, carrega os filmes do MovieLens e simula usuários, assinaturas e sessões |
| `ingestion/` | Envia ao Databricks só o que mudou no SQL Server |
| `databricks/` | Notebooks que geram os dias novos, Bronze, Silver, cartazes do TMDB, Gold e exportação para o Postgres |
| `databricks.yml` | Job que roda os notebooks em sequência, todo dia às 6h |
| `web/` | Site em Next.js |
| `docs/` | Mapa do projeto e modelo do banco de origem |

<details>
<summary>Modelo do banco de origem</summary>

![Modelo da origem](docs/modelo_origem.png)

</details>

## Como rodar

**Pré-requisitos:** Docker Desktop, Python 3.11+, [ODBC Driver 18 for SQL Server](https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server), PowerShell 7, Node 24, [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) e um Postgres (usamos o Neon).

1. Suba o SQL Server e o ambiente Python:
   ```powershell
   .\dev.ps1          # para desligar: .\dev.ps1 down
   ```
2. Crie o banco executando `data_generator/00_create_schema.sql`, conectado em `master`.
3. Baixe o [MovieLens ml-latest-small](https://grouplens.org/datasets/movielens/latest/) e coloque `movies.csv`, `ratings.csv` e `links.csv` em `data/movielens/`.
4. Carregue os filmes e simule a operação:
   ```powershell
   python data_generator/01_load_movielens.py
   python data_generator/02_simulate_platform.py
   ```
5. Entre no Databricks e guarde a URL do Postgres, copiada para a área de transferência. Depois guarde o token de leitura da [API do TMDB](https://www.themoviedb.org/settings/api), que busca os cartazes (o comando pede o valor sem mostrá-lo):
   ```powershell
   databricks auth login --profile cinestream
   databricks secrets create-scope cinestream --profile cinestream
   Get-Clipboard | databricks secrets put-secret cinestream postgres_url --profile cinestream
   databricks secrets put-secret cinestream tmdb_token --profile cinestream
   ```
6. No SQL Editor do Databricks, crie o catálogo, os schemas e o volume que recebe os arquivos:
   ```sql
   CREATE CATALOG IF NOT EXISTS cinestream;
   CREATE SCHEMA IF NOT EXISTS cinestream.landing;
   CREATE SCHEMA IF NOT EXISTS cinestream.bronze;
   CREATE SCHEMA IF NOT EXISTS cinestream.silver;
   CREATE SCHEMA IF NOT EXISTS cinestream.gold;
   CREATE VOLUME IF NOT EXISTS cinestream.landing.raw;
   ```
7. Envie os dados e o `links.csv`, que liga cada filme ao TMDB. Depois publique o job e rode:
   ```powershell
   python ingestion/extract_to_landing.py
   databricks fs cp data/movielens/links.csv dbfs:/Volumes/cinestream/landing/raw/movielens/links.csv --profile cinestream
   databricks bundle deploy
   databricks bundle run atualizar_dashboard
   ```
8. Rode o site em `localhost:3000`:
   ```powershell
   npm --prefix web ci
   npm --prefix web run dev
   ```

> A senha do `docker-compose.yml` é apenas para o ambiente local de desenvolvimento.

## Como contribuir

Toda mudança entra por branch e pull request. Rode `pre-commit install` uma vez: a cada commit, os hooks procuram segredos e checam o código com Ruff, ESLint e Prettier. O GitHub Actions repete os checks de código e faz o build do site no PR.

## Progresso

- [x] Banco de origem e simulação (50 mil usuários e 2,2 milhões de sessões)
- [x] Ingestão incremental no Databricks
- [x] Bronze, Silver e Gold
- [x] Exportação para o Postgres e job que roda tudo
- [ ] Dashboard em 3D (Next.js + Three.js)
- [x] Geração de dados novos todo dia

## Créditos dos dados

Catálogo de filmes: F. Maxwell Harper and Joseph A. Konstan. 2015. *The MovieLens Datasets: History and Context.* ACM Transactions on Interactive Intelligent Systems (TiiS) 5, 4: 19:1–19:19. Usuários, assinaturas, pagamentos e sessões são **dados simulados**.

Cartazes, títulos em português e sinopses: [The Movie Database (TMDB)](https://www.themoviedb.org). Este produto usa a API do TMDB, mas não é endossado nem certificado pelo TMDB.

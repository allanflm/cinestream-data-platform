# CineStream Data Platform

Projeto de dados de ponta a ponta para uma **plataforma de streaming fictícia**: de um banco transacional em SQL Server até um dashboard de negócio em um site 3D, passando por uma arquitetura medalhão no Databricks.

O projeto foi construído **de trás para frente**: primeiro foi definido o que o dashboard precisa responder, e só depois foram modeladas as tabelas e transformações necessárias.

## Arquitetura

```mermaid
flowchart LR
    subgraph Origem
        ML[MovieLens<br/>catálogo real] --> SQL[(SQL Server<br/>Docker · OLTP)]
        GEN[Gerador Python<br/>usuários, assinaturas,<br/>sessões] --> SQL
    end
    subgraph Databricks
        B[Bronze<br/>dado bruto] --> S[Silver<br/>limpo e tipado] --> G[Gold<br/>modelo dimensional]
    end
    SQL -- carga incremental<br/>via updated_at --> B
    G -- indicadores agregados --> PG[(Postgres<br/>Neon)]
    PG --> WEB[Site Next.js + Three.js<br/>Vercel]
```

## Perguntas que o dashboard responde

| Página | Indicadores |
|---|---|
| Visão executiva | Assinantes ativos, novos, cancelamentos, churn, MRR, ticket médio, receita por plano |
| Conteúdo | Top filmes por horas assistidas, gêneros, taxa de conclusão, abandono, nota x popularidade |
| Comportamento | Mapa de calor dia x hora, consumo por dispositivo e por estado |
| Retenção *(v2)* | Análise de coorte |

## Modelo da origem

![Modelo da origem](docs/modelo_origem.png)

Destaques do modelo:

- **Assinatura = um período em um plano.** Troca de plano fecha a linha atual e abre outra (`end_reason = 'plan_change'`), então o churn conta apenas quem realmente cancelou.
- **`updated_at` em todas as tabelas**, base da carga incremental para o Databricks.
- **Restrições no banco** (`CHECK`, `UNIQUE`, FKs), para que até os dados simulados respeitem as regras de negócio.

## Stack

SQL Server 2022 (Docker) · Python (pandas, SQLAlchemy) · Databricks (PySpark, Delta Lake, Unity Catalog) · Postgres (Neon) · Next.js, Three.js · Vercel · GitHub Actions

## Estrutura

```
cinestream-data-platform/
├── sql/              # DDL do banco de origem
├── data_generator/   # carga do MovieLens e simulação dos dados
├── ingestion/        # extrator incremental SQL Server -> landing no Databricks
├── databricks/       # notebooks bronze / silver / gold / exportação
├── databricks.yml    # job que roda os notebooks em sequência
├── web/              # site do dashboard (Next.js)
├── docs/             # diagramas e diário de decisões
└── docker-compose.yml
```

## Como reproduzir

**Pré-requisitos:** Docker Desktop, Python 3.11+, [ODBC Driver 18 for SQL Server](https://learn.microsoft.com/sql/connect/odbc/download-odbc-driver-for-sql-server) e PowerShell 7.

1. Suba o ambiente (Docker, `.venv` e SQL Server) com um comando:
   ```powershell
   .\dev.ps1          # para desligar: .\dev.ps1 down
   ```
2. Crie o banco executando `sql/01_create_schema.sql` (conectado em `master`).
3. Baixe o [MovieLens ml-latest-small](https://grouplens.org/datasets/movielens/latest/) e descompacte em `data/movielens/` (são usados `movies.csv` e `ratings.csv`).
4. Carregue o catálogo e simule a operação:
   ```powershell
   python data_generator/01_load_movielens.py
   python data_generator/02_simulate_platform.py
   ```
5. Envie para o Databricks (requer `databricks auth login --profile cinestream`) e rode os notebooks de `databricks/` na ordem (`01_bronze`, `02_silver`, `03_gold`, `04_export_postgres`). O último precisa da URL do Postgres no segredo `postgres_url`, do escopo `cinestream`:
   ```powershell
   python ingestion/extract_to_landing.py
   ```

6. Para rodar o site (requer Node 24):
   ```powershell
   npm --prefix web ci
   npm --prefix web run dev
   ```

> A senha do `docker-compose.yml` é apenas para o ambiente local de desenvolvimento.

## Como contribuir

Toda mudança entra por branch e pull request. Rode `pre-commit install` uma vez: a cada commit, os hooks procuram segredos e checam o código com Ruff, ESLint e Prettier. O GitHub Actions repete os checks de código e faz o build do site no PR.

## Progresso

- [x] 0. Definição do dashboard
- [x] 1. Ambiente (SQL Server em Docker)
- [x] 2. Modelagem da origem
- [x] 3. Catálogo de filmes (9.742 filmes do MovieLens)
- [x] 4. Simulação de usuários, assinaturas e sessões (2,2 milhões de sessões)
- [x] 5. Ingestão no Databricks (extrator incremental + Bronze com Auto Loader)
- [x] 6. Silver (deduplicação e validação)
- [x] 7. Gold (modelo dimensional)
- [x] 8. Exportação da Gold para o Postgres (Neon)
- [ ] 9. Orquestração e CI/CD
- [ ] 10. Dashboard em site 3D (Next.js + Three.js na Vercel)

As decisões de cada etapa estão registradas em [`docs/diario.md`](docs/diario.md).

## Créditos dos dados

Catálogo de filmes: F. Maxwell Harper and Joseph A. Konstan. 2015. *The MovieLens Datasets: History and Context.* ACM Transactions on Interactive Intelligent Systems (TiiS) 5, 4: 19:1–19:19. Usuários, assinaturas, pagamentos e sessões são **dados simulados**.

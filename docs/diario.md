# Diário do projeto CineStream

Registro das decisões de cada passo: o que foi feito e **por quê**.

---

## Passo 0 — Definir o resultado

O projeto foi construído de trás para frente: primeiro o dashboard, depois as tabelas que ele exige.

- **v1:** 3 páginas no Power BI
  - Visão executiva: assinantes ativos, novos, cancelamentos, churn, MRR, ticket médio, receita por plano
  - Conteúdo: top filmes por horas assistidas, gêneros, taxa de conclusão, abandono, nota x popularidade
  - Comportamento: mapa de calor dia x hora, consumo por dispositivo e por estado
- **v2:** análise de coorte (retenção)

**Por quê:** definir o resultado antes evita modelar tabelas que ninguém vai usar e garante que a origem tenha o que o dashboard precisa.

## Passo 1 — Ambiente

- SQL Server 2022 rodando em **Docker** (`docker-compose.yml` com volume persistente)
- Cliente: extensão **mssql** do VS Code

**Por quê Docker:** a origem sobe com um único comando (`docker compose up -d`), não instala nada no sistema e qualquer pessoa reproduz o ambiente a partir do repositório.

**Problema encontrado:** o Docker Desktop exigia a feature *Virtual Machine Platform*. O comando `Enable-WindowsOptionalFeature` falhou no PowerShell 7 ("Classe não registrada"); resolvido com `dism.exe` + reinício do Windows + `wsl --update`.

**Um comando para subir tudo:** `.\dev.ps1` abre o Docker Desktop se estiver fechado, cria o `.venv` se não existir e sobe o SQL Server, só liberando quando o banco passa no *healthcheck*. `.\dev.ps1 down` desliga. Uma tarefa do VS Code (`runOn: folderOpen`) roda o script ao abrir o projeto.

- O caminho do Docker Desktop não era o padrão; o script usa `docker desktop start` (Docker 4.37+) e, como plano B, localiza o executável a partir do `docker.exe` no PATH.
- Scripts `.ps1` baixados pelo navegador são bloqueados pela política de execução (marca "veio da internet"); resolvido com `Unblock-File`.

## Passo 2 — Modelagem da origem (OLTP)

Banco `CineStream`, schema `app`, 9 tabelas: `plans`, `users`, `subscriptions`, `payments`, `genres`, `movies`, `movie_genres`, `viewing_sessions`, `ratings`.

Decisões:

1. **Modelo normalizado, não estrela.** A origem imita um sistema transacional real; o modelo dimensional fica para a camada Gold.
2. **Assinatura = um período em um plano.** Troca de plano fecha a linha atual (`end_reason = 'plan_change'`) e abre outra. Assim o histórico fica completo e o churn conta só quem realmente saiu (`end_reason = 'canceled'`).
3. **`updated_at` em todas as tabelas.** Permite carga incremental para o Databricks em vez de cópia completa.
4. **Restrições no banco** (`CHECK`, `UNIQUE`, FKs) para garantir que até os dados simulados respeitem as regras de negócio.
5. **Duração dos filmes simulada**, porque o MovieLens não traz essa informação, e ela é necessária para calcular o % assistido.

Script: `sql/01_create_schema.sql`

## Passo 3 — Catálogo de filmes (MovieLens)

Fonte: **MovieLens ml-latest-small** (GroupLens), `movies.csv`. Carga via Python (`pandas` + `SQLAlchemy` + `pyodbc`).

Resultado: **9.742 filmes, 19 gêneros, 22.050 vínculos** filme-gênero. 12 filmes sem ano no título.

Decisões:

1. **Título limpo na origem.** O MovieLens grava "Matrix, The (1999)"; o script separa o ano e devolve o artigo ao início ("The Matrix"), inclusive em títulos com nome alternativo entre parênteses.
2. **Duração simulada por gênero**, com distribuição normal em torno de uma média por gênero (animação ~90 min, guerra ~130 min), limitada entre 70 e 200 min. Resultado: média de 110 min.
3. **Seed fixa (42).** Quem clonar o repositório gera exatamente o mesmo catálogo.
4. **Carga idempotente com proteção.** O script limpa e recarrega o catálogo, mas aborta se já existirem sessões ou avaliações, para não quebrar as FKs.
5. **`data/` fora do Git.** Dado bruto não vai para o repositório; o README explica de onde baixar.

Script: `data_generator/01_load_movielens.py`

**Bug encontrado depois:** `DBCC CHECKIDENT ... RESEED 0` numa tabela que nunca recebeu linhas faz o primeiro IDENTITY ser **0**, não 1, e os gêneros nasceram com `genre_id` começando em 0. Corrigido com uma função `reset_identity` (em `data_generator/db.py`) que só faz o reseed se a tabela já foi usada.

## Passo 4 — Simulação de usuários, assinaturas e sessões

Histórico simulado de **jan/2025 a 21/out/2026**, com seed fixa (reprodutível).

| Tabela | Linhas |
|---|---|
| users | 50.000 |
| subscriptions | 57.905 (31.481 ativas) |
| payments | 336.118 |
| viewing_sessions | 2.227.099 |
| ratings | 212.309 |

Churn mensal médio de **5,9%** e taxa de conclusão de **54,8%**.

Regras de negócio simuladas:

1. **Crescimento com sazonalidade:** cadastros crescem ao longo do tempo, com picos em janeiro, julho e dezembro.
2. **Churn decrescente com o tempo de casa:** ~9% no 1º mês, ~3,5% depois de um ano; maior no plano Básico e em quem assiste pouco.
3. **Troca de plano** (3% por ciclo, 65% upgrades), **falha de pagamento** encerrando a assinatura (churn involuntário) e **reativação** de 15% de quem cancelou.
4. **Sessões realistas:** pico às 21h, mais consumo no fim de semana e nas férias, TV com metade das sessões, cada usuário com aparelho e gêneros favoritos.
5. **Sinal de churn:** quem vai cancelar assiste bem menos nos 30 dias anteriores.
6. **Catálogo real orientando o consumo:** popularidade e qualidade de cada filme vêm das ~100 mil avaliações reais do MovieLens; filmes mal avaliados são mais abandonados, e no celular se abandona mais.
7. **`created_at`/`updated_at` com a data real de cada evento**, e não a data da carga, para que a carga incremental faça sentido.

Desempenho: a simulação leva ~20 s; a gravação leva ~6 min, quase tudo nas 2,2 milhões de sessões (`to_sql` + `fast_executemany`).

Script: `data_generator/02_simulate_platform.py`

## Passo 5 — Ingestão no Databricks (landing + Bronze)

**Problema:** o Databricks Free Edition só tem computação serverless e acesso restrito à internet, então não consegue *puxar* dados de um SQL Server local.

**Solução: empurrar para uma landing zone**, o mesmo padrão de ferramentas como ADF e Fivetran:

```
SQL Server ──extrator Python──► Parquet ──upload──► Volume (landing) ──Auto Loader──► Bronze (Delta)
```

### Extrator (`ingestion/extract_to_landing.py`)

1. **Incremental por `updated_at`**, com watermark por tabela. O limite inferior é **inclusivo** (at-least-once): é melhor repetir uma linha do que perder outra que caiu no mesmo segundo; a Silver deduplica.
2. **Tabelas sem `updated_at` (`movie_genres`) vão inteiras** a cada execução (foto completa).
3. **Schema vindo da origem** (`INFORMATION_SCHEMA`): `DECIMAL(10,2)` chega como `decimal(10,2)` em todos os arquivos, sem o Parquet inferir tipos diferentes por arquivo.
4. **Watermarks guardados no próprio Volume** (`_state/watermarks.json`): se a landing for apagada, o estado vai junto e a próxima execução refaz a carga completa.
5. **Autenticação pela CLI do Databricks** (`databricks auth login`, perfil `cinestream`): nenhum token no código.

Primeira carga: **2.915.245 linhas** em ~5,5 min. Segunda execução: nada novo nas tabelas incrementais, confirmando o watermark.

### Bronze (`databricks/01_bronze.py`)

- **Auto Loader** com checkpoint por tabela: cada arquivo é lido uma única vez.
- **`trigger(availableNow=True)`**: processa o pendente e encerra, o modo suportado no serverless e ideal para jobs.
- **Append-only, sem transformação**, com `ingest_date`, `_source_file` e `_ingested_at` para rastreabilidade.
- O notebook vem do GitHub via **Git folder**, então o código que roda no Databricks é o versionado.

**Problema encontrado:** no serverless, `query.recentProgress` pode vir sem `numInputRows`; a contagem de linhas novas passou a ser feita pela diferença de `count()` antes e depois.

**Observação:** `movie_genres` ficou com 44.100 linhas na Bronze (duas fotos de 22.050), resultado esperado da segunda extração. A Silver precisa tratar os dois tipos de tabela: incremental (última versão por chave) e foto completa (só a última foto).

## Estrutura do repositório e troca do Power BI

- **Site em Next.js + Three.js no lugar do Power BI**, hospedado na Vercel. O site vai ler JSON agregado exportado da Gold, então nenhum token do Databricks fica exposto no navegador.
- **Branches e pull requests:** nada vai direto para a `main`.
- **Quality gates:** Ruff (Python), ESLint e Prettier (site) rodam no pre-commit e no GitHub Actions; o CI também faz o build do site.
- **Gitleaks no pre-commit:** o repositório é público, então um token commitado vaza na hora.
- **`AGENTS.md`** concentra as instruções para agentes de IA; o `CLAUDE.md` só aponta para ele.

## Passo 6 — Silver

A Silver guarda o **estado atual** de cada registro. Os dados já chegam tipados e limpos da origem, então o trabalho aqui é deduplicar e validar.

- **Tabelas incrementais:** fica a versão com o maior `updated_at` de cada chave. Se houver empate, vale o arquivo da extração mais recente.
- **`movie_genres`:** fica só a última foto (de 44.100 para 22.050 linhas).
- **Recriada por inteiro a cada execução**, em vez de `MERGE`: com 2,9 milhões de linhas leva ~2 min, e rodar de novo dá sempre o mesmo resultado.
- **Validação no final:** chave nula, registro órfão ou tipo inesperado interrompe o notebook, e a Gold não roda sobre dado ruim.

**Limitação:** linhas apagadas na origem continuam na Silver, porque a carga por `updated_at` não enxerga exclusões. Só `movie_genres`, que vem inteira, reflete exclusões.

Script: `databricks/02_silver.py`

## Passo 7 — Gold

Modelo dimensional com só o que as 3 páginas do dashboard pedem. **Nenhum dado pessoal** (nome, e-mail, nascimento) chega na Gold, porque ela alimenta um site público.

- **Dimensões:** `dim_date`, `dim_plan`, `dim_user`, `dim_movie` e `bridge_movie_genre` (um filme tem vários gêneros).
- **Fatos:** `fact_subscriber_month`, `fact_payments`, `fact_viewing_sessions` e `fact_ratings`.
- **`fact_subscriber_month`** compara quem estava ativo no fim de cada mês com o mês anterior: `new`, `reactivated`, `retained` ou `churned`. Daí saem ativos, novos, cancelamentos, churn, MRR e ticket médio, e depois a análise de coorte.
- **Validação no final:** ativos e receita precisam bater com a Silver.

**Definições**

| Indicador | Regra |
|---|---|
| Churn | quem estava ativo no fim do mês anterior e não está mais |
| Conclusão | assistiu 90% ou mais do filme |
| Abandono | parou antes de 30% |
| Receita | só pagamentos recebidos, sem falhas nem reembolsos |

**Churn de 5,9% ou 7,0%?** Os 5,9% do passo 4 contam só o cancelamento voluntário. Somando quem saiu por falha de pagamento, a média do mesmo período é 7,0%. A coluna `churn_reason` separa os dois.

**Cuidados para o dashboard:** outubro/2026 está incompleto (dados até o dia 21), então o churn dele parece menor. E um filme com vários gêneros conta em todos eles, então as horas por gênero não devem ser somadas.

Script: `databricks/03_gold.py`

## Passo 8 — Exportação para o Postgres

**Mudança de plano:** o site ia ler arquivos JSON, mas vai ler de um Postgres no Neon. Assim o job atualiza os dados sem precisar de commit nem de deploy do site.

**Por que o site não lê direto do Databricks:** o warehouse desliga quando fica parado, então a primeira visita seria lenta. E, no plano gratuito, estourar a cota derrubaria o site.

- **7 tabelas agregadas** no schema `dashboard`, com 9,7 MB no total.
- **Tudo em uma transação:** o site vê os dados antigos até os novos estarem completos.
- **URL do banco nos segredos do Databricks**, fora do código.
- **Job `atualizar_dashboard` (`databricks.yml`):** Bronze → Silver → Gold → Postgres. Se uma etapa falha, as seguintes não rodam. Ele lê os notebooks da `main` no GitHub, sem precisar de Pull no Databricks.

Script: `databricks/04_export_postgres.py`

## Passo 9 — Atualização dos dados

_(a fazer)_ A simulação parou em 21/10/2026. Falta um script que gere só os dias novos, envie ao Databricks e dispare o job.

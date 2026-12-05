# CineStream Data Platform

Plataforma de streaming fictícia, de ponta a ponta: SQL Server (Docker) → Databricks (Bronze, Silver, Gold) → Postgres (Neon) → site em Next.js + Three.js na Vercel. Documentação, comentários e commits em português.

O progresso está no `README.md`. O histórico de decisões fica nos commits e nos PRs: explique o porquê no corpo da mensagem.

## Fluxo de trabalho

- Nada vai direto para a `main`: crie uma branch (`feat/`, `fix/`, `chore/` ou `docs/`) e abra um pull request.
- O CI (`.github/workflows/ci.yml`) precisa passar antes do merge.
- O job do Databricks lê os notebooks da `main` no GitHub. Só mudanças no `databricks.yml` exigem `databricks bundle deploy`, depois do merge.

## Comandos

```powershell
.\dev.ps1                          # sobe Docker, .venv e SQL Server
pre-commit install                 # uma vez por clone
pre-commit run --all-files         # todos os checks locais
npm --prefix web run dev           # site em localhost:3000
npm --prefix web run build
```

## Dados

- Se o fluxo dos dados mudar, atualize `docs/mapa.excalidraw` e exporte de novo o `docs/mapa.png`.
- O repositório é público: nunca versione tokens. A autenticação no Databricks usa o perfil `cinestream` da CLI. Os outros perfis da máquina são de outros projetos; não os use.
- O Databricks Free Edition não alcança o SQL Server local, então os dados são enviados por `ingestion/extract_to_landing.py`.
- O SQL Server guarda o histórico até 21/10/2026. Os dias seguintes nascem em `databricks/00_novos_dias.py`, primeira tarefa do job diário (6h, Brasília): ele lê o estado da Silver e grava Parquet na landing, no formato do extrator. Não gere dados novos no SQL Server, porque os ids colidiriam. Os parâmetros da simulação existem nos dois arquivos: mude os dois juntos.
- Para testar o gerador sem afetar a Bronze, rode o notebook com `modo=teste`: ele grava em `raw/_teste/` e não mexe no estado.
- A Bronze é append-only e tem linhas repetidas. A Silver deduplica: última versão por chave nas tabelas com `updated_at`, só a última foto em `movie_genres`. Linhas apagadas na origem continuam na Silver, porque a carga por `updated_at` não enxerga exclusões.
- O site não consulta o Databricks: ele lê o schema `dashboard` do Postgres, só no servidor. A URL do banco nunca vai para o navegador nem para o repositório.

## Site (`web/`)

- Use a skill `vercel-react-best-practices` ao escrever ou revisar React.
- 3D só onde ajuda a ler o dado; indicadores como churn e MRR ficam em 2D.

# CineStream Data Platform

Plataforma de streaming fictícia, de ponta a ponta: SQL Server (Docker) → Databricks (Bronze, Silver, Gold) → site em Next.js + Three.js na Vercel. Documentação, comentários e commits em português.

O progresso está no `README.md`; as decisões de cada passo, em `docs/diario.md`. Ao concluir um passo, atualize os dois.

## Fluxo de trabalho

- Nada vai direto para a `main`: crie uma branch (`feat/`, `fix/`, `chore/` ou `docs/`) e abra um pull request.
- O CI (`.github/workflows/ci.yml`) precisa passar antes do merge.
- O Databricks lê os notebooks da `main` por uma Git folder: depois do merge, é preciso dar Pull lá.

## Comandos

```powershell
.\dev.ps1                          # sobe Docker, .venv e SQL Server
pre-commit install                 # uma vez por clone
pre-commit run --all-files         # todos os checks locais
npm --prefix web run dev           # site em localhost:3000
npm --prefix web run build
```

## Dados

- O repositório é público: nunca versione tokens. A autenticação no Databricks usa o perfil `cinestream` da CLI. Os outros perfis da máquina são de outros projetos; não os use.
- O Databricks Free Edition não alcança o SQL Server local, então os dados são enviados por `ingestion/extract_to_landing.py`.
- A Bronze é append-only e tem linhas repetidas. A Silver deduplica: última versão por chave nas tabelas com `updated_at`, só a última foto em `movie_genres`.
- O site não consulta o Databricks: ele lê JSON agregado, exportado da Gold.

## Site (`web/`)

- Use a skill `vercel-react-best-practices` ao escrever ou revisar React.
- 3D só onde ajuda a ler o dado; indicadores como churn e MRR ficam em 2D.

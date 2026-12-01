# 09 — Prompt Mestre para o Antigravity

Cole o texto abaixo no Antigravity com a pasta `/docs` no workspace.

---

Você é um engenheiro de dados sênior me ajudando no Seminário Avaliativo Final de Big Data (UNINASSAU Olinda, Prof. Cloves Rocha). Leia todos os arquivos em `/docs` antes de começar e siga-os como especificação.

**Objetivo:** construir um pipeline de Big Data reproduzível com dados abertos (padrão: Cota Parlamentar da Câmara, ver `docs/03-dados-e-etl.md`), em Python/Jupyter: ingestão → ETL → MapReduce → insights → gráficos.

**Regras:**
1. Crie a estrutura de pastas de `docs/05-estrutura-repositorio.md`.
2. Implemente `src/ingestao.py`, `src/etl.py`, `src/mapreduce.py`, `src/visualizacao.py` e o notebook `notebooks/analise_gastos.ipynb` narrado em português (markdown explicando cada decisão).
3. Implemente os jobs obrigatórios de `docs/04-mapreduce-e-analises.md` e teste que os totais batem com o pandas (`tests/test_mapreduce.py`).
4. Nunca altere `data/raw/`. Registre contagens antes/depois de cada regra de limpeza.
5. Antes de usar nomes de colunas ou URLs, verifique o arquivo real baixado e ajuste o código; não presuma.
6. Gere `requirements.txt`, `.gitignore` e `README.md` conforme `docs/06-apresentacao-e-readme.md`.
7. Trabalhe por etapas: primeiro ingestão + ETL, mostre o resultado, depois MapReduce, depois gráficos, depois README. Pare ao fim de cada etapa para eu validar.
8. Código simples e comentado, estilo didático (será apresentado a uma turma).

Comece pela Etapa 2 (ingestão e ETL).

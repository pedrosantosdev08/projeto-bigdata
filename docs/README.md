# Docs do Projeto — Seminário Avaliativo Final de Big Data (2026.2)

UNINASSAU Olinda · Orientação: Prof. Mentor Cloves Rocha · AV2 = Projeto Prático (60%) + Prova ENADE (40%)

Esta pasta é o **contexto completo** para gerar o projeto pelo Antigravity. Leia na ordem:

| Arquivo | Conteúdo |
|---|---|
| `01-contexto-e-requisitos.md` | Avaliação, entregáveis, persona, restrições |
| `02-arquitetura-pipeline.md` | Arquitetura ponta a ponta (ingestão → ETL → MapReduce → insights) |
| `03-dados-e-etl.md` | Fonte de dados, dicionário de colunas, regras de limpeza |
| `04-mapreduce-e-analises.md` | Jobs MapReduce, análises e gráficos esperados |
| `05-estrutura-repositorio.md` | Árvore de pastas, dependências, convenções |
| `06-apresentacao-e-readme.md` | Roteiro de slides e modelo de README |
| `07-estudo-enade.md` | Conteúdo para a prova de 40% |
| `08-checklist-e-cronograma.md` | Checklist de entrega e cronograma |
| `09-prompt-antigravity.md` | **Prompt mestre** para colar no Antigravity |

## Como usar no Antigravity
1. Crie o repositório e coloque esta pasta em `/docs`.
2. Abra o projeto no Antigravity e cole o prompt de `09-prompt-antigravity.md`.
3. Peça uma etapa por vez (Etapa 2, depois 3...) e valide a saída antes de avançar.

## Premissas a confirmar
- O tema padrão é **Cota Parlamentar (CEAP) da Câmara dos Deputados**, alinhado ao exemplo `gastos_congresso.ipynb` do professor. Confirme no Class Log / Guia do Seminário se o tema é livre ou se há exigência de usar dados de gov.br/urbanos.
- Formato exato da entrega e datas: conferir no Class Log (não constam na imagem do roadmap).
- URLs e nomes de colunas dos dados foram escritos de memória: **verificar no portal** antes de codar.

# 02 — Arquitetura do Pipeline

```
[Fonte: dados abertos]  →  [Ingestão]  →  [ETL / Limpeza]  →  [Armazenamento]  →  [MapReduce]  →  [Insights/Gráficos]  →  [Apresentação]
 camara.leg.br / gov.br     download CSV    pandas, regras      data/raw → data/clean   map/shuffle/reduce   matplotlib/tabelas      slides + README
```

## Camadas
| Camada | Responsabilidade | Saída |
|---|---|---|
| Ingestão | Baixar o CSV (zip), validar tamanho/encoding, salvar bruto | `data/raw/` |
| ETL | Padronizar colunas, tipos, nulos, duplicados, outliers | `data/clean/gastos.csv` (ou parquet) |
| Processamento | Jobs MapReduce sobre os dados limpos | `data/output/*.csv` |
| Análise | Ranking, sazonalidade, outliers, comparativos | gráficos em `reports/figures/` |
| Entrega | Notebook final, README, slides | repositório + apresentação |

## Princípios
- **Raw é imutável**: nunca editar `data/raw/`.
- Cada etapa é uma função/módulo reaproveitável (`src/`), o notebook apenas orquestra e explica.
- Log do que foi removido/corrigido (contagem de linhas antes/depois de cada regra).
- Processar em *chunks* (`pd.read_csv(chunksize=...)`) para demonstrar o conceito de Big Data.

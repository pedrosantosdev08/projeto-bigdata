# 05 — Estrutura do Repositório

```
bigdata-seminario/
├── README.md
├── requirements.txt
├── .gitignore                 # ignora data/raw e data/clean pesados
├── docs/                      # esta pasta
├── data/
│   ├── raw/                   # bruto (imutável)
│   ├── clean/                 # saída do ETL
│   └── output/                # saída dos jobs MapReduce
├── notebooks/
│   └── analise_gastos.ipynb   # notebook principal, narrado
├── src/
│   ├── ingestao.py
│   ├── etl.py
│   ├── mapreduce.py
│   └── visualizacao.py
├── tests/
│   └── test_mapreduce.py
├── reports/
│   └── figures/
└── slides/
    └── apresentacao.pptx
```

## Dependências (`requirements.txt`)
`pandas`, `numpy`, `matplotlib`, `requests`, `jupyter`, `pytest` (opcional: `pyarrow`, `pyspark`).

## Convenções
- Python 3.10+, PEP 8, docstrings curtas em português.
- Commits pequenos e descritivos (`feat: etl de limpeza`, `docs: readme`).
- Branch `main` estável; cada membro trabalha em branch própria e abre PR.
- Dados grandes fora do Git (script de download reproduz tudo).

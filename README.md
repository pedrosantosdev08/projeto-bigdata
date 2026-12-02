# Análise de Gastos Parlamentares (CEAP) — Pipeline de Big Data

Projeto prático desenvolvido para o **Seminário Avaliativo Final de Big Data (2026.2)** da **UNINASSAU Olinda**, sob orientação do **Prof. Mentor Cloves Rocha**.

O projeto implementa um pipeline completo e reproduzível em Python — da ingestão de dados públicos abertos até a agregação em paradigma **MapReduce**, validação com **pandas** e geração de visualizações analíticas — sobre os gastos da **Cota para o Exercício da Atividade Parlamentar (CEAP)** da Câmara dos Deputados nos anos de **2023, 2024 e 2025** (**674.785 registros brutos**).

---

## Objetivo e Pergunta de Pesquisa

**Pergunta central:** *Como os recursos da CEAP se distribuem entre categorias de despesa, meses (sazonalidade e efeito do ano eleitoral de 2024), unidades da federação e fornecedores, e qual o grau de concentração e ocorrência de valores atípicos (outliers)?*

Objetivos específicos:
1. Garantir **ingestão reproduzível** preservando a camada bruta (`data/raw/`) imutável.
2. Executar **ETL em chunks** (`chunksize=50.000`) com relatório de qualidade antes/depois e sinalização de inconsistências por meio de flags.
3. Implementar o modelo **Map → Shuffle → Reduce** de forma didática (`src/mapreduce.py`), incluindo versão paralela com `multiprocessing.Pool` e validação automatizada contra `pandas.groupby`.
4. Extrair **insights visuais** de ranking, sazonalidade, curva de Pareto e diferenças regionais.

---

## Fonte dos Dados

- **Portal:** Dados Abertos da Câmara dos Deputados (`https://www.camara.leg.br/cotas/Ano-{ANO}.csv.zip`)
- **Período analisado:** 2023, 2024 e 2025 (3 anos completos)
- **Volumetria bruta:**
  - `Ano-2023.csv`: 232.770 registros (78,02 MB)
  - `Ano-2024.csv`: 232.930 registros (78,06 MB)
  - `Ano-2025.csv`: 209.110 registros (71,70 MB)
  - **Total consolidado após ETL:** 674.784 registros (32 colunas originais padronizadas para 20 colunas analíticas e flags em `data/clean/gastos.parquet` com 17 MB)

---

## Arquitetura do Pipeline

```text
[Dados Abertos] ──▶ [Ingestão] ──▶ [ETL em Chunks] ──▶ [MapReduce] ──▶ [Validação] ──▶ [Visualização]
 camara.leg.br       data/raw/       data/clean/        data/output/     pytest         reports/figures/
  (ZIP/CSV ;)       (imutável)     (Parquet + CSV)       (7 tabelas)    (vs pandas)       (6 gráficos)
```

- **Camada Raw (`data/raw/`):** arquivos ZIP e CSV originais nunca modificados.
- **Camada Clean (`data/clean/`):** dados padronizados em `snake_case`, tipados, deduplicados e enriquecidos com flags (`flag_estorno`, `flag_valor_zero`, `flag_data_ausente`, `flag_data_fora_competencia`, `flag_outlier_iqr`), além do `relatorio_qualidade.json`.
- **Camada Output (`data/output/`):** saídas CSV dos 5 jobs MapReduce obrigatórios, 2 jobs bônus e `benchmark_mapreduce.json`.

---

## Como Rodar o Projeto

### 1. Clonar o repositório e criar o ambiente virtual

```bash
git clone https://github.com/pedrosantosdev08/projeto-bigdata.git
cd projeto-bigdata
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Executar o pipeline passo a passo

```bash
# 1) Baixar e validar os arquivos brutos (2023–2025)
python src/ingestao.py

# 2) Executar o ETL em chunks e gerar base limpa + relatório de qualidade
python src/etl.py

# 3) Executar os jobs MapReduce (sequencial + benchmark multiprocessing)
python src/mapreduce.py

# 4) Gerar os gráficos em reports/figures/
python src/visualizacao.py

# 5) Rodar os testes de sanidade (MapReduce vs pandas)
pytest -v
```

### 3. Abrir o notebook narrado

```bash
jupyter notebook notebooks/analise_gastos.ipynb
```

---

## Principais Resultados

- **Qualidade de dados (ETL):** dos 674.785 registros brutos, 1 duplicado exato foi removido (674.784 mantidos). Foram preenchidos 2.695 registros sem `uf`/`partido` (lideranças partidárias → `"NI"`), sinalizados **29.919 estornos** (`valor_liquido < 0`), **25.938 datas ausentes**, **3.438 datas fora do ano de competência** e **65.995 outliers IQR** (acima de R$ 2.582,20).
- **Top Categorias:** *Divulgação da Atividade Parlamentar* lidera em volume financeiro (**R$ 298,3M**), seguida por *Locação de Veículos* (**R$ 123,3M**) e *Passagem Aérea - SIGEPA* (**R$ 110,8M**). Em quantidade de notas, lidera *Combustíveis e Lubrificantes* (213.584 notas).
- **Concentração (Pareto):** apenas **5,4% dos fornecedores** (2.248 de 41.537) concentram **80% de todo o gasto**.
- **Sazonalidade:** picos recorrentes em **dezembro** (~R$ 26,8M/mês em 2023 e 2024), puxados por *Divulgação* (R$ 41,7M acumulados nos dezembros), além de retração entre julho e setembro do ano eleitoral de 2024.
- **Diferenças Regionais:** **SP** (R$ 89,7M), **MG** (R$ 73,4M) e **RJ** (R$ 59,5M) concentram os maiores totais por tamanho de bancada, enquanto **AM** (R$ 2.151,67) e **RR** (R$ 2.068,72) apresentam os maiores valores médios por nota.

### Gráficos Gerados

| Ranking de Categorias | Evolução Mensal e Sazonalidade |
|---|---|
| ![Top Categorias](reports/figures/top_categorias.png) | ![Gasto Mensal](reports/figures/gasto_mensal.png) |

| Top Fornecedores | Curva de Pareto (Fornecedores) |
|---|---|
| ![Top Fornecedores](reports/figures/top_fornecedores.png) | ![Pareto Fornecedores](reports/figures/pareto_fornecedores.png) |

| Mapa de Calor (Mês × Categoria) | Distribuição por UF |
|---|---|
| ![Heatmap Mês x Categoria](reports/figures/heatmap_mes_categoria.png) | ![Gasto por UF](reports/figures/gasto_por_uf.png) |

---

## Estrutura de Pastas

```text
projeto-bigdata/
├── README.md
├── pyproject.toml
├── requirements.txt
├── .gitignore
├── docs/                       # Especificação e documentação de apoio do seminário
├── data/
│   ├── raw/                    # Dados brutos imutáveis (ignorados no Git)
│   ├── clean/                  # gastos.csv, gastos.parquet e relatorio_qualidade.json
│   └── output/                 # Tabelas agregadas dos jobs MapReduce e benchmark
├── notebooks/
│   └── analise_gastos.ipynb    # Notebook principal narrado e executável do zero
├── src/
│   ├── ingestao.py             # Download, validação de ZIP e detecção de encoding
│   ├── etl.py                  # Limpeza em chunks, flags e relatório de qualidade
│   ├── mapreduce.py            # Map -> Shuffle -> Reduce + versão multiprocessing
│   └── visualizacao.py         # Geração dos gráficos Matplotlib em reports/figures/
├── tests/
│   └── test_mapreduce.py       # Testes unitários e validação MapReduce vs pandas
├── reports/
│   └── figures/                # Imagens PNG exportadas
└── slides/
    └── roteiro_apresentacao.md # Roteiro dos 10 slides para o seminário
```

---

## Equipe

- **Disciplina:** Big Data — Seminário Avaliativo Final (2026.2)
- **Instituição:** UNINASSAU Olinda — Sistemas de Informação (6º período)
- **Orientador:** Prof. Mentor Cloves Rocha
- **Integrantes:** Pedro Gabriel Siqueira dos Santos, Odenir de Vasconscelos Soares Neto, Diego Henrique Gomes Silva

---

## Licença e Créditos da Fonte

- Código desenvolvido para fins acadêmicos e educacionais.
- **Fonte oficial dos dados:** Câmara dos Deputados — Portal de Dados Abertos (Cota para o Exercício da Atividade Parlamentar — CEAP). Uso público conforme a Lei de Acesso à Informação (Lei nº 12.527/2011).

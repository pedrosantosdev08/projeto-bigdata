# Roteiro da Apresentação (10 Slides) — Seminário de Big Data

Baseado em `docs/06-apresentacao-e-readme.md` e nos números reais obtidos no pipeline.

1. **Capa:** Análise de Gastos Parlamentares (CEAP 2023–2025) com Pipeline de Big Data — Equipe, UNINASSAU Olinda, Prof. Mentor Cloves Rocha.
2. **Problema e Pergunta de Pesquisa:** Como os gastos da CEAP se distribuem por categoria, tempo (sazonalidade/ano eleitoral), UF e fornecedores, e onde há maior concentração e outliers?
3. **Contexto e Relevância:** Importância da transparência pública (Lei de Acesso à Informação) e os 5 Vs do Big Data aplicados a dados governamentais heterogêneos.
4. **Fonte de Dados:** Portal de Dados Abertos da Câmara (`camara.leg.br/cotas/Ano-{ANO}.csv.zip`), anos 2023–2025, **674.785 registros brutos** (~228 MB descomprimido, 32 colunas, separador `;`, encoding `utf-8-sig`).
5. **Arquitetura do Pipeline:** Fluxo `Ingestão (raw imutável) → ETL em chunks (50.000 linhas) → Armazenamento Parquet (17 MB vs 125 MB CSV) → MapReduce → Validação pytest/pandas → Visualização`.
6. **ETL e Qualidade de Dados:** 1 duplicado removido; 2.695 `uf`/`partido` nulos de lideranças preenchidos com `"NI"`; textos normalizados; sinalização via flags (`29.919` estornos, `25.938` datas ausentes, `3.438` datas fora de competência, `65.995` outliers IQR > R$ 2.582,20).
7. **MapReduce na Prática:** Explicação de `map_phase` → `shuffle_phase` → `reduce_phase`, os 5 jobs obrigatórios + 2 bônus, validação com `pytest` contra `pandas.groupby` e lição do benchmark sequencial (0,21s) vs `multiprocessing` (2,35s — custo de IPC em dados que cabem em RAM).
8. **Resultados e Insights (Gráficos):**
   - `top_categorias.png` (*Divulgação* lidera com R$ 298,3M).
   - `gasto_mensal.png` e `heatmap_mes_categoria.png` (picos de dezembro ~R$ 26,8M e queda pré-eleição em 2024).
   - `pareto_fornecedores.png` (5,4% dos fornecedores concentram 80% do valor) e `gasto_por_uf.png`.
9. **Conclusões, Limitações e Escalabilidade:** Variações nominais de fornecedores (futuro agrupamento por CNPJ), dados retroativos de 2025 e como escalar 100x com PySpark/HDFS/particionamento Parquet.
10. **Demonstração ao Vivo e Perguntas:** Execução de `pytest` / `notebooks/analise_gastos.ipynb` e resposta às perguntas da banca.

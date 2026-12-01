# 04 — MapReduce e Análises

## Implementação didática
Funções genéricas em `src/mapreduce.py`:
```python
from collections import defaultdict

def map_phase(records, mapper):
    for r in records:
        yield from mapper(r)          # emite (chave, valor)

def shuffle_phase(pairs):
    groups = defaultdict(list)
    for k, v in pairs:
        groups[k].append(v)
    return groups

def reduce_phase(groups, reducer):
    return {k: reducer(k, vs) for k, vs in groups.items()}
```

## Jobs obrigatórios
| Job | Map emite | Reduce |
|---|---|---|
| Gasto por categoria | `(categoria, valor)` | soma |
| Gasto por mês/ano | `((ano, mes), valor)` | soma |
| Gasto por UF | `(uf, valor)` | soma e média |
| Top fornecedores | `(fornecedor, valor)` | soma |
| Top parlamentares | `(parlamentar, valor)` | soma |

## Jobs bônus
- Contagem de notas por categoria (word-count style).
- Média e desvio por partido.
- Versão paralela com `multiprocessing.Pool` e comparação de tempo contra a versão sequencial.
- Versão em PySpark (se o ambiente permitir) mostrando o mesmo resultado.

## Padrões a extrair
- Ranking de categorias que concentram mais gasto.
- Sazonalidade (meses de pico, efeito de ano eleitoral).
- Concentração em fornecedores (curva de Pareto).
- Outliers por parlamentar/fornecedor.
- Diferenças regionais (UF).

## Gráficos (matplotlib, em `reports/figures/`)
Barras (top categorias), linha (gasto mensal), barras horizontais (top fornecedores), Pareto, mapa de calor mês × categoria.
Cada gráfico: título, eixos rotulados, unidade (R$) e uma frase de interpretação no notebook.

## Validação
Os totais dos jobs MapReduce devem **bater** com `df.groupby(...).sum()` do pandas (teste de sanidade no notebook e em `tests/`).

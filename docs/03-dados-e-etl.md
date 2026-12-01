# 03 — Dados e ETL

## Fonte padrão (confirmar no portal)
Cota para o Exercício da Atividade Parlamentar (CEAP) — Câmara dos Deputados, dados abertos.
- Padrão de URL conhecido: `https://www.camara.leg.br/cotas/Ano-{ANO}.csv.zip` (verificar se continua válido).
- Alternativa: dataset de problemas/serviços urbanos em gov.br/urbanos (se o professor exigir).
- Use 1 a 3 anos para ter volume relevante (centenas de milhares de linhas).

## Colunas esperadas (conferir no arquivo real)
| Coluna | Descrição |
|---|---|
| `txNomeParlamentar` | Nome do parlamentar |
| `sgUF` / `sgPartido` | Estado e partido |
| `numMes` / `numAno` | Competência |
| `txtDescricao` | Categoria da despesa |
| `txtFornecedor` / `txtCNPJCPF` | Fornecedor e documento |
| `datEmissao` | Data de emissão |
| `vlrDocumento` / `vlrGlosa` / `vlrLiquido` | Valores |

Separador `;`, encoding provável `utf-8` ou `latin-1`, decimal pode vir com ponto ou vírgula.

## Regras de limpeza (ETL)
1. Ler com o separador e encoding corretos; registrar linhas lidas.
2. Renomear colunas para `snake_case` (`nome_parlamentar`, `uf`, `partido`, `mes`, `ano`, `categoria`, `fornecedor`, `data_emissao`, `valor_liquido`...).
3. Converter `data_emissao` para `datetime` (erros → `NaT`) e valores para `float`.
4. Tratar nulos: descartar linhas sem `valor_liquido` ou `categoria`; preencher `uf`/`partido` ausentes com `"NI"`.
5. Remover duplicados exatos.
6. Normalizar texto (strip, caixa alta/baixa, remover espaços duplos) em `categoria` e `fornecedor`.
7. Sinalizar inconsistências: valores negativos (estornos), datas fora da competência, valores extremos (IQR ou z-score) — **marcar em coluna `flag_*`**, não apagar sem justificar.
8. Gerar relatório de qualidade: linhas antes/depois, % de nulos por coluna, nº de registros sinalizados.
9. Salvar em `data/clean/` (CSV e/ou Parquet).

## Critério de pronto
- Notebook roda do zero sem erro.
- Relatório de qualidade impresso e comentado.
- Nenhuma alteração manual nos dados brutos.

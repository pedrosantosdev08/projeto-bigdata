# 06 — Apresentação e README

## Roteiro de slides (8 a 10)
1. Capa: título, equipe, UNINASSAU Olinda, Prof. Cloves Rocha.
2. Problema e pergunta de pesquisa.
3. Persona (Lucas Andrade) e por que o tema importa.
4. Fonte de dados (volume, período, colunas).
5. Arquitetura do pipeline (diagrama).
6. ETL: problemas encontrados e como foram tratados (antes/depois).
7. MapReduce: como funciona e quais jobs foram feitos.
8. Resultados: 3 a 4 gráficos com insights.
9. Conclusões, limitações e próximos passos.
10. Demonstração do repositório + perguntas.

## Perguntas prováveis da banca
- Por que MapReduce para esse problema e quando ele compensa?
- Como tratou dados inconsistentes e como garantiu a integridade?
- Como o pipeline escalaria para 100x mais dados?
- Diferença entre batch e streaming; entre ETL e ELT.

## Modelo de README
Seções: título e resumo · objetivo/pergunta · fonte dos dados · arquitetura · como rodar (clone, `pip install -r requirements.txt`, `python src/ingestao.py`, abrir o notebook) · resultados com prints · estrutura de pastas · equipe · licença/créditos da fonte dos dados.

# 01 — Contexto e Requisitos

## Avaliação AV2
- **Projeto Prático: 60%** — pipeline de Big Data com dados públicos, apresentado à turma e ao professor.
- **Prova escrita estilo ENADE: 40%** — 10 questões.
- Repositório GitHub deve estar **finalizado antes da prova**.

## Fontes oficiais citadas no roadmap
- Repositório do professor: `profclovesrocha/bigdata` (exemplo: `gastos_congresso.ipynb`, slides de arquiteturas de Big Data e ETL).
- Dados abertos: gov.br/urbanos e portais de dados públicos.
- Diretrizes: Class Log do Prof. Cloves Rocha + Guia do Seminário.
- Equipe: alinhamento de prazos via WhatsApp/GitHub.

## Jornada (5 etapas)
1. Alinhamento e Equipe — consultar Class Log e Guia.
2. Ingestão e ETL — selecionar dados no gov.br e tratar no Jupyter Notebook.
3. Análise e Mineração — MapReduce e extração de padrões de gastos.
4. Apresentação (60%) — expor o projeto à turma e ao professor.
5. Prova ENADE (40%) — 10 questões escritas.

## Persona (fictícia)
**Lucas Andrade**, 22 anos, Olinda/PE, Sistemas de Informação (6º período), UNINASSAU Olinda.
- Stack: Python, pandas, Jupyter, Git/GitHub. Inglês básico.
- Objetivo: boa nota na AV2 e projeto de Big Data no portfólio.
- Pensa/sente: preocupação em conciliar pipeline e ENADE; quer análise real; sente o peso dos 60%.
- Ouve: diretrizes do professor, equipe cobrando prazos, colegas falando dos simulados.
- Vê: repositório do professor, notebook de exemplo, slides de ETL.
- Fala/faz: manipula dados abertos em Python, reuniões de grupo, simulados.
- Dores: dados governamentais inconsistentes e mal formatados; garantir integridade do pipeline no prazo.
- Ganhos: domínio prático de Big Data, portfólio no GitHub, aprovação na AV2, preparo para o ENADE.

## Restrições
- Linguagem: Python (Jupyter `.ipynb`).
- MapReduce implementado de forma didática (map → shuffle → reduce), idealmente também com uma versão em PySpark ou `multiprocessing` como bônus.
- Tudo reproduzível: qualquer pessoa clona, instala `requirements.txt` e roda o notebook.
- Documentação e comentários em português.

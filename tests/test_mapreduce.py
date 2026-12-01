"""Testes unitários e de sanidade para o módulo MapReduce.

Valida as fases Map -> Shuffle -> Reduce em dados sintéticos e confere se os
totais dos 5 jobs obrigatórios e dos jobs bônus batem exatamente com `pandas.groupby`
na base limpa real (quando disponível em `data/clean/gastos.parquet`).
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.mapreduce import (
    COLUNAS_MAPREDUCE,
    executar_mapreduce,
    executar_mapreduce_paralelo,
    map_phase,
    mapper_categoria,
    mapper_contagem_categoria,
    mapper_fornecedor,
    mapper_mes_ano,
    mapper_parlamentar,
    mapper_partido,
    mapper_uf,
    reduce_phase,
    reducer_contagem,
    reducer_estatisticas,
    reducer_soma,
    reducer_soma_e_media,
    shuffle_phase,
)

CAMINHO_PARQUET_REAL = Path(__file__).resolve().parent.parent / "data" / "clean" / "gastos.parquet"

REGISTROS_EXEMPLO = [
    {
        "nome_parlamentar": "ANA SILVA",
        "uf": "PE",
        "partido": "P1",
        "mes": 1,
        "ano": 2024,
        "categoria": "COMBUSTÍVEIS",
        "fornecedor": "POSTO A",
        "valor_liquido": 100.50,
    },
    {
        "nome_parlamentar": "ANA SILVA",
        "uf": "PE",
        "partido": "P1",
        "mes": 1,
        "ano": 2024,
        "categoria": "COMBUSTÍVEIS",
        "fornecedor": "POSTO B",
        "valor_liquido": 200.00,
    },
    {
        "nome_parlamentar": "BRUNO COSTA",
        "uf": "SP",
        "partido": "P2",
        "mes": 2,
        "ano": 2024,
        "categoria": "TELEFONIA",
        "fornecedor": "POSTO A",
        "valor_liquido": 50.25,
    },
]


def test_fases_map_shuffle_reduce() -> None:
    pares = list(map_phase(REGISTROS_EXEMPLO, mapper_categoria))
    assert pares == [("COMBUSTÍVEIS", 100.50), ("COMBUSTÍVEIS", 200.00), ("TELEFONIA", 50.25)]

    grupos = shuffle_phase(pares)
    assert grupos == {"COMBUSTÍVEIS": [100.50, 200.00], "TELEFONIA": [50.25]}

    reduzido = reduce_phase(grupos, reducer_soma)
    assert reduzido["COMBUSTÍVEIS"] == pytest.approx(300.50)
    assert reduzido["TELEFONIA"] == pytest.approx(50.25)


def test_jobs_obrigatorios_batem_com_pandas_sintetico() -> None:
    df = pd.DataFrame(REGISTROS_EXEMPLO)

    # 1. Categoria
    mr_cat = executar_mapreduce(REGISTROS_EXEMPLO, mapper_categoria, reducer_soma)
    pd_cat = df.groupby("categoria")["valor_liquido"].sum().to_dict()
    for k, v in pd_cat.items():
        assert mr_cat[k] == pytest.approx(v)

    # 2. Mês/Ano
    mr_mes = executar_mapreduce(REGISTROS_EXEMPLO, mapper_mes_ano, reducer_soma)
    pd_mes = df.groupby(["ano", "mes"])["valor_liquido"].sum().to_dict()
    for k, v in pd_mes.items():
        assert mr_mes[k] == pytest.approx(v)

    # 3. UF (soma e média)
    mr_uf = executar_mapreduce(REGISTROS_EXEMPLO, mapper_uf, reducer_soma_e_media)
    pd_uf = df.groupby("uf")["valor_liquido"].agg(["sum", "mean", "count"]).to_dict("index")
    for k, stats in pd_uf.items():
        assert mr_uf[k]["valor_total"] == pytest.approx(stats["sum"])
        assert mr_uf[k]["valor_medio"] == pytest.approx(stats["mean"])
        assert mr_uf[k]["qtd_registros"] == stats["count"]

    # 4. Fornecedor
    mr_forn = executar_mapreduce(REGISTROS_EXEMPLO, mapper_fornecedor, reducer_soma)
    pd_forn = df.groupby("fornecedor")["valor_liquido"].sum().to_dict()
    for k, v in pd_forn.items():
        assert mr_forn[k] == pytest.approx(v)

    # 5. Parlamentar
    mr_parl = executar_mapreduce(REGISTROS_EXEMPLO, mapper_parlamentar, reducer_soma)
    pd_parl = df.groupby("nome_parlamentar")["valor_liquido"].sum().to_dict()
    for k, v in pd_parl.items():
        assert mr_parl[k] == pytest.approx(v)


def test_paralelo_equivale_ao_sequencial() -> None:
    seq = executar_mapreduce(REGISTROS_EXEMPLO, mapper_categoria, reducer_soma)
    par = executar_mapreduce_paralelo(
        REGISTROS_EXEMPLO, mapper_categoria, reducer_soma, num_processos=2, tamanho_particao=2
    )
    assert seq == par


@pytest.mark.skipif(
    not CAMINHO_PARQUET_REAL.exists(),
    reason="Base limpa real não encontrada em data/clean/gastos.parquet.",
)
def test_sanidade_base_real_bate_com_pandas() -> None:
    df = pd.read_parquet(CAMINHO_PARQUET_REAL, columns=COLUNAS_MAPREDUCE)
    registros = df.to_dict("records")

    # 1. Gasto por categoria
    mr_cat = executar_mapreduce(registros, mapper_categoria, reducer_soma)
    pd_cat = df.groupby("categoria")["valor_liquido"].sum().to_dict()
    assert set(mr_cat.keys()) == set(pd_cat.keys())
    for k, v in pd_cat.items():
        assert mr_cat[k] == pytest.approx(v, rel=1e-9, abs=1e-2)

    # 2. Gasto por mês/ano
    mr_mes = executar_mapreduce(registros, mapper_mes_ano, reducer_soma)
    pd_mes = df.groupby(["ano", "mes"])["valor_liquido"].sum().to_dict()
    assert set(mr_mes.keys()) == set(pd_mes.keys())
    for k, v in pd_mes.items():
        assert mr_mes[(int(k[0]), int(k[1]))] == pytest.approx(v, rel=1e-9, abs=1e-2)

    # 3. Gasto por UF (soma e média)
    mr_uf = executar_mapreduce(registros, mapper_uf, reducer_soma_e_media)
    pd_uf = df.groupby("uf")["valor_liquido"].agg(["sum", "mean", "count"]).to_dict("index")
    assert set(mr_uf.keys()) == set(pd_uf.keys())
    for k, stats in pd_uf.items():
        assert mr_uf[k]["valor_total"] == pytest.approx(stats["sum"], rel=1e-9, abs=1e-2)
        assert mr_uf[k]["valor_medio"] == pytest.approx(stats["mean"], rel=1e-9, abs=1e-2)
        assert mr_uf[k]["qtd_registros"] == stats["count"]

    # 4. Top fornecedores
    mr_forn = executar_mapreduce(registros, mapper_fornecedor, reducer_soma)
    pd_forn = df.groupby("fornecedor")["valor_liquido"].sum().to_dict()
    assert len(mr_forn) == len(pd_forn)
    for k in list(pd_forn.keys())[:200]:
        assert mr_forn[k] == pytest.approx(pd_forn[k], rel=1e-9, abs=1e-2)

    # 5. Top parlamentares
    mr_parl = executar_mapreduce(registros, mapper_parlamentar, reducer_soma)
    pd_parl = df.groupby("nome_parlamentar")["valor_liquido"].sum().to_dict()
    assert set(mr_parl.keys()) == set(pd_parl.keys())
    for k, v in pd_parl.items():
        assert mr_parl[k] == pytest.approx(v, rel=1e-9, abs=1e-2)

    # Bônus: contagem por categoria e estatísticas por partido
    mr_cnt = executar_mapreduce(registros, mapper_contagem_categoria, reducer_contagem)
    pd_cnt = df.groupby("categoria")["valor_liquido"].count().to_dict()
    assert mr_cnt == pd_cnt

    mr_part = executar_mapreduce(registros, mapper_partido, reducer_estatisticas)
    pd_part = df.groupby("partido")["valor_liquido"].agg(["sum", "mean", "std"]).to_dict("index")
    for k, stats in pd_part.items():
        assert mr_part[k]["valor_total"] == pytest.approx(stats["sum"], rel=1e-9, abs=1e-2)
        assert mr_part[k]["valor_medio"] == pytest.approx(stats["mean"], rel=1e-9, abs=1e-2)
        if pd.notna(stats["std"]):
            assert mr_part[k]["desvio_padrao"] == pytest.approx(stats["std"], rel=1e-7, abs=1e-2)

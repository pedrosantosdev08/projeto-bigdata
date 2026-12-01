"""Módulo didático de MapReduce em Python (Map -> Shuffle -> Reduce).

Implementa as três fases clássicas do paradigma MapReduce de forma explícita,
além de uma versão paralela com `multiprocessing.Pool` para comparação de
desempenho, aplicando os jobs sobre a base limpa da CEAP (`data/clean/`).
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import json
import math
from multiprocessing import Pool, cpu_count
from pathlib import Path
import time
from typing import Callable, Iterable

import pandas as pd

RAIZ_PROJETO = Path(__file__).resolve().parent.parent
DIR_CLEAN = RAIZ_PROJETO / "data" / "clean"
DIR_OUTPUT = RAIZ_PROJETO / "data" / "output"

COLUNAS_MAPREDUCE = [
    "nome_parlamentar",
    "uf",
    "partido",
    "mes",
    "ano",
    "categoria",
    "fornecedor",
    "valor_liquido",
]


# ---------------------------------------------------------------------------
# Núcleo didático MapReduce (Map -> Shuffle -> Reduce)
# ---------------------------------------------------------------------------

def map_phase(records: Iterable[dict], mapper: Callable[[dict], Iterable[tuple]]) -> Iterable[tuple]:
    """Fase Map: aplica o mapper a cada registro e emite pares (chave, valor)."""
    for registro in records:
        yield from mapper(registro)


def shuffle_phase(pairs: Iterable[tuple]) -> dict:
    """Fase Shuffle: agrupa todos os valores emitidos pela mesma chave."""
    grupos: dict = defaultdict(list)
    for chave, valor in pairs:
        grupos[chave].append(valor)
    return dict(grupos)


def reduce_phase(groups: dict, reducer: Callable[[object, list], object]) -> dict:
    """Fase Reduce: agrega a lista de valores de cada chave em um resultado final."""
    return {chave: reducer(chave, valores) for chave, valores in groups.items()}


def executar_mapreduce(
    records: Iterable[dict],
    mapper: Callable[[dict], Iterable[tuple]],
    reducer: Callable[[object, list], object],
) -> dict:
    """Executa o fluxo completo sequencial: Map -> Shuffle -> Reduce."""
    pares = map_phase(records, mapper)
    grupos = shuffle_phase(pares)
    return reduce_phase(grupos, reducer)


# ---------------------------------------------------------------------------
# Versão paralela com multiprocessing.Pool (partições de registros)
# ---------------------------------------------------------------------------

def _worker_map_e_combine(args: tuple[list[dict], Callable]) -> dict:
    """Executa Map + Shuffle local (combiner em lista) em uma partição."""
    particao, mapper = args
    return shuffle_phase(map_phase(particao, mapper))


def executar_mapreduce_paralelo(
    records: list[dict],
    mapper: Callable[[dict], Iterable[tuple]],
    reducer: Callable[[object, list], object],
    num_processos: int | None = None,
    tamanho_particao: int = 100_000,
) -> dict:
    """Executa a fase Map distribuída em múltiplos processos e reduz no processo principal."""
    if not records:
        return {}

    n_procs = num_processos or min(cpu_count(), 4)
    particoes = [
        (records[i : i + tamanho_particao], mapper)
        for i in range(0, len(records), tamanho_particao)
    ]

    grupos_globais: dict = defaultdict(list)
    with Pool(processes=n_procs) as pool:
        for grupos_locais in pool.map(_worker_map_e_combine, particoes):
            for chave, valores in grupos_locais.items():
                grupos_globais[chave].extend(valores)

    return reduce_phase(dict(grupos_globais), reducer)


# ---------------------------------------------------------------------------
# Mappers e Reducers (funções de topo para compatibilidade com multiprocessing)
# ---------------------------------------------------------------------------

def mapper_categoria(r: dict) -> Iterable[tuple[str, float]]:
    yield (r["categoria"], float(r["valor_liquido"]))


def mapper_mes_ano(r: dict) -> Iterable[tuple[tuple[int, int], float]]:
    yield ((int(r["ano"]), int(r["mes"])), float(r["valor_liquido"]))


def mapper_uf(r: dict) -> Iterable[tuple[str, float]]:
    yield (r["uf"], float(r["valor_liquido"]))


def mapper_fornecedor(r: dict) -> Iterable[tuple[str, float]]:
    yield (r["fornecedor"], float(r["valor_liquido"]))


def mapper_parlamentar(r: dict) -> Iterable[tuple[str, float]]:
    yield (r["nome_parlamentar"], float(r["valor_liquido"]))


def mapper_contagem_categoria(r: dict) -> Iterable[tuple[str, int]]:
    """Estilo WordCount: emite 1 para cada nota/documento na categoria."""
    yield (r["categoria"], 1)


def mapper_partido(r: dict) -> Iterable[tuple[str, float]]:
    yield (r["partido"], float(r["valor_liquido"]))


def reducer_soma(_chave: object, valores: list[float]) -> float:
    return float(sum(valores))


def reducer_contagem(_chave: object, valores: list[int]) -> int:
    return int(sum(valores))


def reducer_soma_e_media(_chave: object, valores: list[float]) -> dict[str, float | int]:
    qtd = len(valores)
    total = float(sum(valores))
    media = total / qtd if qtd else 0.0
    return {"valor_total": total, "valor_medio": media, "qtd_registros": qtd}


def reducer_estatisticas(_chave: object, valores: list[float]) -> dict[str, float | int]:
    """Calcula contagem, soma, média e desvio padrão amostral (ddof=1)."""
    qtd = len(valores)
    total = float(sum(valores))
    media = total / qtd if qtd else 0.0
    if qtd > 1:
        variancia = sum((x - media) ** 2 for x in valores) / (qtd - 1)
        desvio = math.sqrt(variancia)
    else:
        desvio = 0.0
    return {
        "qtd_registros": qtd,
        "valor_total": total,
        "valor_medio": media,
        "desvio_padrao": desvio,
    }


# ---------------------------------------------------------------------------
# Jobs obrigatórios e bônus
# ---------------------------------------------------------------------------

def carregar_registros_limpos(dir_clean: Path = DIR_CLEAN) -> list[dict]:
    """Carrega a base limpa (priorizando Parquet por desempenho) em lista de dicts."""
    caminho_parquet = dir_clean / "gastos.parquet"
    caminho_csv = dir_clean / "gastos.csv"

    if caminho_parquet.exists():
        df = pd.read_parquet(caminho_parquet, columns=COLUNAS_MAPREDUCE)
    elif caminho_csv.exists():
        df = pd.read_csv(caminho_csv, usecols=COLUNAS_MAPREDUCE)
    else:
        raise FileNotFoundError(
            f"Base limpa não encontrada em {dir_clean}. Execute src/etl.py primeiro."
        )

    return df.to_dict("records")


def executar_todos_os_jobs(
    records: list[dict] | None = None,
    dir_clean: Path = DIR_CLEAN,
    dir_output: Path = DIR_OUTPUT,
    rodar_benchmark: bool = True,
) -> dict[str, pd.DataFrame]:
    """Executa os 5 jobs obrigatórios e os jobs bônus, salvando CSVs em data/output/."""
    if records is None:
        print("[MapReduce] Carregando base limpa...")
        records = carregar_registros_limpos(dir_clean=dir_clean)
    print(f"[MapReduce] {len(records):,} registros prontos para processamento.")

    dir_output.mkdir(parents=True, exist_ok=True)
    resultados: dict[str, pd.DataFrame] = {}

    # Job 1 (Obrigatório): Gasto por categoria
    res_cat = executar_mapreduce(records, mapper_categoria, reducer_soma)
    df_cat = (
        pd.DataFrame(
            [{"categoria": k, "valor_total": round(v, 2)} for k, v in res_cat.items()]
        )
        .sort_values("valor_total", ascending=False)
        .reset_index(drop=True)
    )
    df_cat.to_csv(dir_output / "gasto_por_categoria.csv", index=False)
    resultados["gasto_por_categoria"] = df_cat

    # Job 2 (Obrigatório): Gasto por mês/ano
    res_mes = executar_mapreduce(records, mapper_mes_ano, reducer_soma)
    df_mes = (
        pd.DataFrame(
            [
                {"ano": k[0], "mes": k[1], "valor_total": round(v, 2)}
                for k, v in res_mes.items()
            ]
        )
        .sort_values(["ano", "mes"])
        .reset_index(drop=True)
    )
    df_mes.to_csv(dir_output / "gasto_por_mes_ano.csv", index=False)
    resultados["gasto_por_mes_ano"] = df_mes

    # Job 3 (Obrigatório): Gasto por UF (soma e média)
    res_uf = executar_mapreduce(records, mapper_uf, reducer_soma_e_media)
    df_uf = (
        pd.DataFrame(
            [
                {
                    "uf": k,
                    "valor_total": round(v["valor_total"], 2),
                    "valor_medio": round(v["valor_medio"], 2),
                    "qtd_registros": v["qtd_registros"],
                }
                for k, v in res_uf.items()
            ]
        )
        .sort_values("valor_total", ascending=False)
        .reset_index(drop=True)
    )
    df_uf.to_csv(dir_output / "gasto_por_uf.csv", index=False)
    resultados["gasto_por_uf"] = df_uf

    # Job 4 (Obrigatório): Top fornecedores
    res_forn = executar_mapreduce(records, mapper_fornecedor, reducer_soma)
    df_forn = (
        pd.DataFrame(
            [{"fornecedor": k, "valor_total": round(v, 2)} for k, v in res_forn.items()]
        )
        .sort_values("valor_total", ascending=False)
        .reset_index(drop=True)
    )
    df_forn.to_csv(dir_output / "top_fornecedores.csv", index=False)
    resultados["top_fornecedores"] = df_forn

    # Job 5 (Obrigatório): Top parlamentares
    res_parl = executar_mapreduce(records, mapper_parlamentar, reducer_soma)
    df_parl = (
        pd.DataFrame(
            [
                {"nome_parlamentar": k, "valor_total": round(v, 2)}
                for k, v in res_parl.items()
            ]
        )
        .sort_values("valor_total", ascending=False)
        .reset_index(drop=True)
    )
    df_parl.to_csv(dir_output / "top_parlamentares.csv", index=False)
    resultados["top_parlamentares"] = df_parl

    # Job Bônus 1: Contagem de notas por categoria (estilo WordCount)
    res_cnt = executar_mapreduce(records, mapper_contagem_categoria, reducer_contagem)
    df_cnt = (
        pd.DataFrame([{"categoria": k, "qtd_notas": v} for k, v in res_cnt.items()])
        .sort_values("qtd_notas", ascending=False)
        .reset_index(drop=True)
    )
    df_cnt.to_csv(dir_output / "contagem_por_categoria.csv", index=False)
    resultados["contagem_por_categoria"] = df_cnt

    # Job Bônus 2: Média e desvio padrão por partido
    res_part = executar_mapreduce(records, mapper_partido, reducer_estatisticas)
    df_part = (
        pd.DataFrame(
            [
                {
                    "partido": k,
                    "qtd_registros": v["qtd_registros"],
                    "valor_total": round(v["valor_total"], 2),
                    "valor_medio": round(v["valor_medio"], 2),
                    "desvio_padrao": round(v["desvio_padrao"], 2),
                }
                for k, v in res_part.items()
            ]
        )
        .sort_values("valor_total", ascending=False)
        .reset_index(drop=True)
    )
    df_part.to_csv(dir_output / "estatisticas_por_partido.csv", index=False)
    resultados["estatisticas_por_partido"] = df_part

    print(f"[MapReduce] 7 tabelas salvas em {dir_output}/.")

    # Job Bônus 3: Comparação sequencial vs paralelo (multiprocessing.Pool)
    if rodar_benchmark:
        t0 = time.perf_counter()
        seq = executar_mapreduce(records, mapper_categoria, reducer_soma)
        tempo_seq = time.perf_counter() - t0

        n_procs = min(cpu_count(), 4)
        t1 = time.perf_counter()
        par = executar_mapreduce_paralelo(
            records, mapper_categoria, reducer_soma, num_processos=n_procs
        )
        tempo_par = time.perf_counter() - t1

        # Garante que os resultados sequencial e paralelo são idênticos
        assert set(seq.keys()) == set(par.keys())
        for k in seq:
            assert math.isclose(seq[k], par[k], rel_tol=1e-9, abs_tol=1e-6)

        benchmark = {
            "registros": len(records),
            "job_referencia": "gasto_por_categoria",
            "tempo_sequencial_s": round(tempo_seq, 4),
            "tempo_paralelo_s": round(tempo_par, 4),
            "num_processos": n_procs,
            "speedup": round(tempo_seq / tempo_par, 2) if tempo_par > 0 else None,
        }
        with open(dir_output / "benchmark_mapreduce.json", "w", encoding="utf-8") as f:
            json.dump(benchmark, f, ensure_ascii=False, indent=2)
        print(
            f"[Benchmark] Sequencial: {benchmark['tempo_sequencial_s']}s | "
            f"Paralelo ({n_procs} processos): {benchmark['tempo_paralelo_s']}s | "
            f"Speedup: {benchmark['speedup']}x"
        )

    return resultados


def main() -> None:
    parser = argparse.ArgumentParser(description="Executa os jobs MapReduce na base limpa da CEAP.")
    parser.add_argument(
        "--sem-benchmark",
        action="store_true",
        help="Pula a comparação de tempo sequencial vs multiprocessing.",
    )
    args = parser.parse_args()
    executar_todos_os_jobs(rodar_benchmark=not args.sem_benchmark)


if __name__ == "__main__":
    main()

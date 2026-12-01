"""Módulo de ETL (Extração, Transformação e Carga) da Cota Parlamentar (CEAP).

Lê os arquivos CSV brutos de `data/raw/` em blocos (chunks), padroniza nomes e
tipos de dados, trata nulos e duplicados, normaliza textos, sinaliza possíveis
inconsistências por meio de colunas `flag_*` e salva a base tratada em
`data/clean/` junto com um relatório de qualidade de dados.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pandas as pd

RAIZ_PROJETO = Path(__file__).resolve().parent.parent
DIR_RAW = RAIZ_PROJETO / "data" / "raw"
DIR_CLEAN = RAIZ_PROJETO / "data" / "clean"

# Mapeamento das colunas reais da Câmara dos Deputados para snake_case
MAPA_COLUNAS = {
    "txNomeParlamentar": "nome_parlamentar",
    "sgUF": "uf",
    "sgPartido": "partido",
    "numMes": "mes",
    "numAno": "ano",
    "txtDescricao": "categoria",
    "txtFornecedor": "fornecedor",
    "txtCNPJCPF": "cnpj_cpf",
    "txtNumero": "numero_documento",
    "datEmissao": "data_emissao",
    "vlrDocumento": "valor_documento",
    "vlrGlosa": "valor_glosa",
    "vlrLiquido": "valor_liquido",
    "numParcela": "parcela",
    "ideDocumento": "id_documento",
}


def _normalizar_texto(serie: pd.Series, caixa: str = "upper") -> pd.Series:
    """Remove espaços extras, pontuação solta e padroniza caixa de textos."""
    texto = (
        serie.astype("string")
        .str.strip()
        .str.replace(r"\s+", " ", regex=True)
        .str.replace(r"\s+,", ",", regex=True)
        .str.rstrip(".")
        .str.strip()
    )
    if caixa == "upper":
        return texto.str.upper()
    if caixa == "title":
        return texto.str.title()
    return texto


def _converter_valor(serie: pd.Series) -> pd.Series:
    """Converte strings monetárias (com ponto ou vírgula) para float."""
    if pd.api.types.is_numeric_dtype(serie):
        return pd.to_numeric(serie, errors="coerce")
    limpa = serie.astype("string").str.strip().str.replace(",", ".", regex=False)
    return pd.to_numeric(limpa, errors="coerce")


def processar_chunk(chunk: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, int]]:
    """Aplica as regras de limpeza e tipagem em um bloco (chunk) de dados."""
    metricas = {
        "linhas_lidas": len(chunk),
        "nulos_uf_preenchidos": int(chunk["sgUF"].isna().sum()),
        "nulos_partido_preenchidos": int(chunk["sgPartido"].isna().sum()),
        "nulos_fornecedor_preenchidos": int(chunk["txtFornecedor"].isna().sum()),
        "descartadas_sem_valor_ou_categoria": 0,
    }

    # 1. Renomeia apenas as colunas mapeadas para snake_case
    df = chunk[list(MAPA_COLUNAS.keys())].rename(columns=MAPA_COLUNAS).copy()

    # 2. Conversão de tipos (datas e números)
    df["data_emissao"] = pd.to_datetime(df["data_emissao"], errors="coerce")
    for col_val in ("valor_documento", "valor_glosa", "valor_liquido"):
        df[col_val] = _converter_valor(df[col_val])

    df["valor_glosa"] = df["valor_glosa"].fillna(0.0)
    df["mes"] = pd.to_numeric(df["mes"], errors="coerce").astype("Int64")
    df["ano"] = pd.to_numeric(df["ano"], errors="coerce").astype("Int64")
    df["parcela"] = pd.to_numeric(df["parcela"], errors="coerce").fillna(0).astype("Int64")

    # 3. Tratamento de nulos obrigatórios vs opcionais
    antes_drop = len(df)
    df = df.dropna(subset=["valor_liquido", "categoria"]).copy()
    metricas["descartadas_sem_valor_ou_categoria"] = antes_drop - len(df)

    df["uf"] = df["uf"].fillna("NI")
    df["partido"] = df["partido"].fillna("NI")
    df["fornecedor"] = df["fornecedor"].fillna("NÃO INFORMADO")
    df["cnpj_cpf"] = df["cnpj_cpf"].fillna("NI")
    df["numero_documento"] = df["numero_documento"].fillna("")
    df["id_documento"] = df["id_documento"].fillna("")

    # 4. Normalização de texto
    df["nome_parlamentar"] = _normalizar_texto(df["nome_parlamentar"], caixa="upper")
    df["uf"] = _normalizar_texto(df["uf"], caixa="upper")
    df["partido"] = _normalizar_texto(df["partido"], caixa="upper")
    df["categoria"] = _normalizar_texto(df["categoria"], caixa="upper")
    df["fornecedor"] = _normalizar_texto(df["fornecedor"], caixa="upper")

    # 5. Sinalização de inconsistências por flags (sem apagar registros válidos)
    df["flag_estorno"] = df["valor_liquido"] < 0
    df["flag_valor_zero"] = df["valor_liquido"] == 0
    df["flag_data_ausente"] = df["data_emissao"].isna()
    df["flag_data_fora_competencia"] = (
        df["data_emissao"].notna() & df["ano"].notna() & (df["data_emissao"].dt.year != df["ano"])
    )

    return df, metricas


def executar_etl(
    dir_raw: Path = DIR_RAW,
    dir_clean: Path = DIR_CLEAN,
    chunksize: int = 50_000,
    salvar_parquet: bool = True,
) -> tuple[pd.DataFrame, dict[str, object]]:
    """Executa o pipeline completo de ETL em chunks e gera o relatório de qualidade."""
    arquivos_csv = sorted(dir_raw.glob("Ano-*.csv"))
    if not arquivos_csv:
        raise FileNotFoundError(
            f"Nenhum arquivo 'Ano-*.csv' encontrado em {dir_raw}. Execute src/ingestao.py primeiro."
        )

    dir_clean.mkdir(parents=True, exist_ok=True)

    blocos_tratados: list[pd.DataFrame] = []
    totais = {
        "arquivos_processados": [a.name for a in arquivos_csv],
        "chunksize_utilizado": chunksize,
        "linhas_brutas_totais": 0,
        "descartadas_sem_valor_ou_categoria": 0,
        "nulos_uf_preenchidos": 0,
        "nulos_partido_preenchidos": 0,
        "nulos_fornecedor_preenchidos": 0,
    }
    nulos_brutos_por_coluna: dict[str, int] = {}

    for caminho_csv in arquivos_csv:
        print(f"[ETL] Processando {caminho_csv.name} em chunks de {chunksize:,} linhas...")
        leitor = pd.read_csv(
            caminho_csv,
            sep=";",
            encoding="utf-8-sig",
            dtype=str,
            chunksize=chunksize,
        )
        for chunk in leitor:
            # Contabiliza nulos brutos antes de qualquer alteração
            for col_orig, col_dest in MAPA_COLUNAS.items():
                nulos_brutos_por_coluna[col_dest] = nulos_brutos_por_coluna.get(col_dest, 0) + int(
                    chunk[col_orig].isna().sum()
                )

            df_chunk, met = processar_chunk(chunk)
            blocos_tratados.append(df_chunk)

            totais["linhas_brutas_totais"] += met["linhas_lidas"]
            totais["descartadas_sem_valor_ou_categoria"] += met[
                "descartadas_sem_valor_ou_categoria"
            ]
            totais["nulos_uf_preenchidos"] += met["nulos_uf_preenchidos"]
            totais["nulos_partido_preenchidos"] += met["nulos_partido_preenchidos"]
            totais["nulos_fornecedor_preenchidos"] += met["nulos_fornecedor_preenchidos"]

    df_final = pd.concat(blocos_tratados, ignore_index=True)

    # 6. Remoção de duplicados exatos no conjunto consolidado
    antes_duplicados = len(df_final)
    df_final = df_final.drop_duplicates().reset_index(drop=True)
    duplicados_removidos = antes_duplicados - len(df_final)

    # 7. Sinalização global de outliers pelo método IQR (sobre valores positivos)
    positivos = df_final.loc[df_final["valor_liquido"] > 0, "valor_liquido"]
    q1 = float(positivos.quantile(0.25))
    q3 = float(positivos.quantile(0.75))
    iqr = q3 - q1
    limite_superior_iqr = q3 + 1.5 * iqr
    df_final["flag_outlier_iqr"] = df_final["valor_liquido"] > limite_superior_iqr

    # 8. Relatório de qualidade de dados
    total_bruto = totais["linhas_brutas_totais"]
    total_limpo = len(df_final)

    pct_nulos_brutos = {
        col: round((qtd / total_bruto) * 100, 3) if total_bruto else 0.0
        for col, qtd in nulos_brutos_por_coluna.items()
    }
    pct_nulos_limpos = {
        col: round(float(df_final[col].isna().mean()) * 100, 3)
        for col in MAPA_COLUNAS.values()
    }

    flags_resumo = {
        "flag_estorno": int(df_final["flag_estorno"].sum()),
        "flag_valor_zero": int(df_final["flag_valor_zero"].sum()),
        "flag_data_ausente": int(df_final["flag_data_ausente"].sum()),
        "flag_data_fora_competencia": int(df_final["flag_data_fora_competencia"].sum()),
        "flag_outlier_iqr": int(df_final["flag_outlier_iqr"].sum()),
    }

    relatorio: dict[str, object] = {
        **totais,
        "duplicados_exatos_removidos": duplicados_removidos,
        "linhas_limpas_finais": total_limpo,
        "taxa_retencao_pct": round((total_limpo / total_bruto) * 100, 3) if total_bruto else 0.0,
        "iqr_stats": {
            "q1": round(q1, 2),
            "q3": round(q3, 2),
            "iqr": round(iqr, 2),
            "limite_superior_iqr": round(limite_superior_iqr, 2),
        },
        "pct_nulos_brutos": pct_nulos_brutos,
        "pct_nulos_limpos": pct_nulos_limpos,
        "registros_sinalizados": flags_resumo,
    }

    # 9. Persistência na camada clean
    caminho_csv_saida = dir_clean / "gastos.csv"
    df_final.to_csv(caminho_csv_saida, index=False, encoding="utf-8")
    print(f"[ETL] Base limpa salva em {caminho_csv_saida} ({total_limpo:,} linhas).")

    if salvar_parquet:
        caminho_parquet_saida = dir_clean / "gastos.parquet"
        df_final.to_parquet(caminho_parquet_saida, index=False)
        print(f"[ETL] Base limpa salva em {caminho_parquet_saida}.")

    caminho_relatorio = dir_clean / "relatorio_qualidade.json"
    with open(caminho_relatorio, "w", encoding="utf-8") as f:
        json.dump(relatorio, f, ensure_ascii=False, indent=2)
    print(f"[ETL] Relatório de qualidade salvo em {caminho_relatorio}.")

    imprimir_relatorio(relatorio)
    return df_final, relatorio


def imprimir_relatorio(relatorio: dict[str, object]) -> None:
    """Imprime o resumo do relatório de qualidade de forma legível."""
    print("\n" + "=" * 60)
    print("RELATÓRIO DE QUALIDADE DE DADOS (ETL - CEAP)")
    print("=" * 60)
    print(f"Arquivos processados             : {', '.join(relatorio['arquivos_processados'])}")
    print(f"Linhas brutas lidas              : {relatorio['linhas_brutas_totais']:,}")
    print(f"Descartadas (sem valor/categoria): {relatorio['descartadas_sem_valor_ou_categoria']:,}")
    print(f"Duplicados exatos removidos      : {relatorio['duplicados_exatos_removidos']:,}")
    print(f"Linhas limpas finais             : {relatorio['linhas_limpas_finais']:,} ({relatorio['taxa_retencao_pct']}%)")
    print(
        f"Nulos preenchidos                : uf={relatorio['nulos_uf_preenchidos']:,} ('NI'), "
        f"partido={relatorio['nulos_partido_preenchidos']:,} ('NI'), "
        f"fornecedor={relatorio['nulos_fornecedor_preenchidos']:,} ('NÃO INFORMADO')"
    )
    print("\nRegistros sinalizados (flags):")
    for nome_flag, qtd in relatorio["registros_sinalizados"].items():
        print(f"  - {nome_flag}: {qtd:,}")
    iqr_info = relatorio["iqr_stats"]
    print(
        f"\nCritério IQR (positivos): Q1=R$ {iqr_info['q1']:.2f} | "
        f"Q3=R$ {iqr_info['q3']:.2f} | Limite sup.=R$ {iqr_info['limite_superior_iqr']:.2f}"
    )
    print("=" * 60)


def main() -> None:
    parser = argparse.ArgumentParser(description="ETL de dados da CEAP em chunks.")
    parser.add_argument(
        "--chunksize",
        type=int,
        default=50_000,
        help="Tamanho do bloco de leitura do CSV (padrão: 50000).",
    )
    parser.add_argument(
        "--sem-parquet",
        action="store_true",
        help="Não gerar arquivo Parquet (gera apenas CSV).",
    )
    args = parser.parse_args()
    executar_etl(chunksize=args.chunksize, salvar_parquet=not args.sem_parquet)


if __name__ == "__main__":
    main()

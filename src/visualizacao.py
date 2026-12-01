"""Módulo de visualização dos resultados da Cota Parlamentar (CEAP).

Gera gráficos analíticos em Matplotlib a partir das saídas dos jobs MapReduce
(`data/output/*.csv`) e da base limpa (`data/clean/gastos.parquet`), salvando
as figuras em `reports/figures/` com títulos, eixos rotulados e unidade (R$).
"""

from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter
import numpy as np
import pandas as pd

RAIZ_PROJETO = Path(__file__).resolve().parent.parent
DIR_CLEAN = RAIZ_PROJETO / "data" / "clean"
DIR_OUTPUT = RAIZ_PROJETO / "data" / "output"
DIR_FIGURES = RAIZ_PROJETO / "reports" / "figures"

# Estilo visual consistente e legível para apresentação
plt.rcParams.update(
    {
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "axes.edgecolor": "#CCCCCC",
        "axes.grid": True,
        "grid.alpha": 0.3,
        "font.size": 10,
    }
)


def _fmt_milhoes(valor: float, _pos: int) -> str:
    return f"R$ {valor / 1e6:,.1f}M".replace(",", ".")


def _encurtar_rotulo(texto: str, limite: int = 38) -> str:
    texto = str(texto)
    return texto if len(texto) <= limite else texto[: limite - 3] + "..."


def plotar_top_categorias(
    df_cat: pd.DataFrame,
    dir_fig: Path = DIR_FIGURES,
    top_n: int = 10,
) -> Path:
    """Gráfico de barras das categorias que concentram mais gastos (R$)."""
    dir_fig.mkdir(parents=True, exist_ok=True)
    dados = df_cat.nlargest(top_n, "valor_total").copy()
    dados["rotulo"] = dados["categoria"].map(lambda x: _encurtar_rotulo(x, 36))

    fig, ax = plt.subplots(figsize=(11, 6))
    barras = ax.bar(dados["rotulo"], dados["valor_total"], color="#1f77b4", edgecolor="#124e78")
    ax.set_title(f"Top {top_n} Categorias da CEAP por Valor Líquido Total (2023–2025)", fontweight="bold")
    ax.set_xlabel("Categoria de Despesa")
    ax.set_ylabel("Valor Total (R$)")
    ax.yaxis.set_major_formatter(FuncFormatter(_fmt_milhoes))
    plt.xticks(rotation=35, ha="right")

    for barra in barras:
        h = barra.get_height()
        ax.annotate(
            f"R$ {h / 1e6:.1f}M",
            xy=(barra.get_x() + barra.get_width() / 2, h),
            xytext=(0, 4),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=8.5,
        )

    caminho = dir_fig / "top_categorias.png"
    fig.tight_layout()
    fig.savefig(caminho, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return caminho


def plotar_gasto_mensal(
    df_mes: pd.DataFrame,
    dir_fig: Path = DIR_FIGURES,
) -> Path:
    """Gráfico de linha da evolução mensal dos gastos (sazonalidade e ano eleitoral)."""
    dir_fig.mkdir(parents=True, exist_ok=True)
    dados = df_mes.sort_values(["ano", "mes"]).copy()
    dados["competencia"] = (
        dados["ano"].astype(str) + "-" + dados["mes"].astype(str).str.zfill(2)
    )

    fig, ax = plt.subplots(figsize=(12, 5))
    ax.plot(
        dados["competencia"],
        dados["valor_total"],
        marker="o",
        linewidth=2,
        color="#d62728",
        label="Gasto mensal (R$)",
    )

    # Destaca visualmente o ano eleitoral municipal (2024)
    indices_2024 = [i for i, a in enumerate(dados["ano"]) if int(a) == 2024]
    if indices_2024:
        ax.axvspan(
            min(indices_2024) - 0.5,
            max(indices_2024) + 0.5,
            color="#ffeb99",
            alpha=0.35,
            label="Ano eleitoral (2024)",
        )

    ax.set_title("Evolução Mensal e Sazonalidade dos Gastos da CEAP (2023–2025)", fontweight="bold")
    ax.set_xlabel("Competência (Ano-Mês)")
    ax.set_ylabel("Valor Total Mensal (R$)")
    ax.yaxis.set_major_formatter(FuncFormatter(_fmt_milhoes))
    plt.xticks(rotation=45, ha="right")
    ax.legend()

    caminho = dir_fig / "gasto_mensal.png"
    fig.tight_layout()
    fig.savefig(caminho, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return caminho


def plotar_top_fornecedores(
    df_forn: pd.DataFrame,
    dir_fig: Path = DIR_FIGURES,
    top_n: int = 12,
) -> Path:
    """Gráfico de barras horizontais dos maiores fornecedores em volume recebido (R$)."""
    dir_fig.mkdir(parents=True, exist_ok=True)
    dados = df_forn.nlargest(top_n, "valor_total").sort_values("valor_total", ascending=True).copy()
    dados["rotulo"] = dados["fornecedor"].map(lambda x: _encurtar_rotulo(x, 40))

    fig, ax = plt.subplots(figsize=(11, 6.5))
    barras = ax.barh(dados["rotulo"], dados["valor_total"], color="#2ca02c", edgecolor="#1b631b")
    ax.set_title(f"Top {top_n} Fornecedores da CEAP por Valor Recebido (2023–2025)", fontweight="bold")
    ax.set_xlabel("Valor Total Recebido (R$)")
    ax.set_ylabel("Fornecedor")
    ax.xaxis.set_major_formatter(FuncFormatter(_fmt_milhoes))

    for barra in barras:
        w = barra.get_width()
        ax.annotate(
            f"R$ {w / 1e6:.2f}M",
            xy=(w, barra.get_y() + barra.get_height() / 2),
            xytext=(5, 0),
            textcoords="offset points",
            va="center",
            fontsize=8.5,
        )

    ax.set_xlim(0, dados["valor_total"].max() * 1.15)
    caminho = dir_fig / "top_fornecedores.png"
    fig.tight_layout()
    fig.savefig(caminho, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return caminho


def plotar_pareto_fornecedores(
    df_forn: pd.DataFrame,
    dir_fig: Path = DIR_FIGURES,
) -> Path:
    """Curva de Pareto mostrando a concentração de gastos entre fornecedores."""
    dir_fig.mkdir(parents=True, exist_ok=True)
    positivos = df_forn[df_forn["valor_total"] > 0].sort_values("valor_total", ascending=False).copy()
    total_gasto = positivos["valor_total"].sum()
    n_forn = len(positivos)

    positivos["pct_acumulado_gasto"] = (positivos["valor_total"].cumsum() / total_gasto) * 100
    positivos["pct_fornecedores"] = (np.arange(1, n_forn + 1) / n_forn) * 100

    # Encontra o percentual de fornecedores que concentra 80% do valor gasto
    idx_80 = int((positivos["pct_acumulado_gasto"] >= 80.0).idxmax())
    pos_80 = positivos.index.get_loc(idx_80)
    pct_forn_80 = float(positivos.iloc[pos_80]["pct_fornecedores"])
    qtd_forn_80 = pos_80 + 1

    fig, ax = plt.subplots(figsize=(10, 5.5))
    ax.plot(
        positivos["pct_fornecedores"],
        positivos["pct_acumulado_gasto"],
        color="#9467bd",
        linewidth=2.5,
        label="Curva de concentração (Pareto)",
    )
    ax.axhline(80, color="#d62728", linestyle="--", linewidth=1.2, label="Linha de 80% do gasto")
    ax.axvline(
        pct_forn_80,
        color="#ff7f0e",
        linestyle="--",
        linewidth=1.2,
        label=f"{pct_forn_80:.1f}% dos fornecedores ({qtd_forn_80:,} de {n_forn:,})",
    )
    ax.scatter([pct_forn_80], [80], color="#d62728", zorder=5)

    ax.set_title("Curva de Pareto — Concentração de Gastos por Fornecedor (R$)", fontweight="bold")
    ax.set_xlabel("Percentual Acumulado de Fornecedores (%)")
    ax.set_ylabel("Percentual Acumulado do Valor Gasto (%)")
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 102)
    ax.legend(loc="lower right")

    caminho = dir_fig / "pareto_fornecedores.png"
    fig.tight_layout()
    fig.savefig(caminho, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return caminho


def plotar_heatmap_mes_categoria(
    df_limpo: pd.DataFrame,
    dir_fig: Path = DIR_FIGURES,
    top_n_cat: int = 8,
) -> Path:
    """Mapa de calor (mês x categoria) em milhões de reais (R$)."""
    dir_fig.mkdir(parents=True, exist_ok=True)
    top_cats = (
        df_limpo.groupby("categoria")["valor_liquido"]
        .sum()
        .nlargest(top_n_cat)
        .index.tolist()
    )
    filtrado = df_limpo[df_limpo["categoria"].isin(top_cats)].copy()
    tabela = (
        filtrado.pivot_table(
            index="categoria",
            columns="mes",
            values="valor_liquido",
            aggfunc="sum",
            fill_value=0.0,
        )
        .reindex(top_cats)
    )
    # Converte para milhões de reais (R$ M) para legibilidade nas células
    matriz_m = tabela.to_numpy(dtype=float) / 1e6

    fig, ax = plt.subplots(figsize=(12, 6))
    im = ax.imshow(matriz_m, cmap="YlOrRd", aspect="auto")

    ax.set_xticks(np.arange(len(tabela.columns)))
    ax.set_xticklabels([f"Mês {int(m)}" for m in tabela.columns])
    ax.set_yticks(np.arange(len(tabela.index)))
    ax.set_yticklabels([_encurtar_rotulo(c, 36) for c in tabela.index])

    # Anota o valor em R$ milhões dentro de cada célula
    limiar_texto = matriz_m.max() * 0.55
    for i in range(matriz_m.shape[0]):
        for j in range(matriz_m.shape[1]):
            val = matriz_m[i, j]
            cor_texto = "white" if val > limiar_texto else "black"
            ax.text(j, i, f"{val:.1f}", ha="center", va="center", color=cor_texto, fontsize=8)

    cbar = fig.colorbar(im, ax=ax)
    cbar.set_label("Gasto Total (R$ Milhões)")

    ax.set_title(f"Mapa de Calor: Gasto por Mês × Top {top_n_cat} Categorias (R$ Milhões)", fontweight="bold")
    ax.set_xlabel("Mês de Competência (Soma 2023–2025)")
    ax.set_ylabel("Categoria")

    caminho = dir_fig / "heatmap_mes_categoria.png"
    fig.tight_layout()
    fig.savefig(caminho, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return caminho


def plotar_gasto_por_uf(
    df_uf: pd.DataFrame,
    dir_fig: Path = DIR_FIGURES,
) -> Path:
    """Gráfico comparativo de gasto total (R$) por Unidade da Federação (UF)."""
    dir_fig.mkdir(parents=True, exist_ok=True)
    dados = df_uf.sort_values("valor_total", ascending=False).copy()

    fig, ax = plt.subplots(figsize=(12, 5.5))
    ax.bar(dados["uf"], dados["valor_total"], color="#17becf", edgecolor="#0f7c87")
    ax.set_title("Gasto Líquido Total da CEAP por UF (2023–2025)", fontweight="bold")
    ax.set_xlabel("Unidade da Federação (UF) / NI = Não Informado (Lideranças)")
    ax.set_ylabel("Valor Total (R$)")
    ax.yaxis.set_major_formatter(FuncFormatter(_fmt_milhoes))
    plt.xticks(rotation=45, ha="right")

    caminho = dir_fig / "gasto_por_uf.png"
    fig.tight_layout()
    fig.savefig(caminho, dpi=150, bbox_inches="tight")
    plt.close(fig)
    return caminho


def gerar_todos_os_graficos(
    dir_clean: Path = DIR_CLEAN,
    dir_output: Path = DIR_OUTPUT,
    dir_fig: Path = DIR_FIGURES,
) -> list[Path]:
    """Lê os resultados MapReduce e a base limpa e gera todos os gráficos em reports/figures/."""
    df_cat = pd.read_csv(dir_output / "gasto_por_categoria.csv")
    df_mes = pd.read_csv(dir_output / "gasto_por_mes_ano.csv")
    df_forn = pd.read_csv(dir_output / "top_fornecedores.csv")
    df_uf = pd.read_csv(dir_output / "gasto_por_uf.csv")

    caminho_parquet = dir_clean / "gastos.parquet"
    if caminho_parquet.exists():
        df_limpo = pd.read_parquet(caminho_parquet, columns=["categoria", "mes", "valor_liquido"])
    else:
        df_limpo = pd.read_csv(dir_clean / "gastos.csv", usecols=["categoria", "mes", "valor_liquido"])

    caminhos = [
        plotar_top_categorias(df_cat, dir_fig=dir_fig),
        plotar_gasto_mensal(df_mes, dir_fig=dir_fig),
        plotar_top_fornecedores(df_forn, dir_fig=dir_fig),
        plotar_pareto_fornecedores(df_forn, dir_fig=dir_fig),
        plotar_heatmap_mes_categoria(df_limpo, dir_fig=dir_fig),
        plotar_gasto_por_uf(df_uf, dir_fig=dir_fig),
    ]
    for p in caminhos:
        print(f"[Visualização] Gráfico salvo em {p}")
    return caminhos


def main() -> None:
    parser = argparse.ArgumentParser(description="Gera os gráficos da análise da CEAP.")
    parser.parse_args()
    gerar_todos_os_graficos()


if __name__ == "__main__":
    main()

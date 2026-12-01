"""Módulo de ingestão de dados abertos da Cota Parlamentar (CEAP).

Responsável por baixar os arquivos anuais compactados da Câmara dos Deputados,
validar a integridade dos ZIPs, extrair os CSVs para `data/raw/` (camada bruta
e imutável) e verificar encoding e tamanho antes da etapa de ETL.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import zipfile

import requests

# Diretório raiz do projeto calculado a partir deste arquivo (`src/ingestao.py`)
RAIZ_PROJETO = Path(__file__).resolve().parent.parent
DIR_RAW = RAIZ_PROJETO / "data" / "raw"

URL_BASE_CEAP = "https://www.camara.leg.br/cotas/Ano-{ano}.csv.zip"
ANOS_PADRAO = [2023, 2024, 2025]


def baixar_zip_ceap(
    ano: int,
    destino_dir: Path = DIR_RAW,
    forcar: bool = False,
    timeout: int = 120,
) -> Path:
    """Baixa o arquivo ZIP da CEAP referente a um ano para a camada raw."""
    destino_dir.mkdir(parents=True, exist_ok=True)
    caminho_zip = destino_dir / f"Ano-{ano}.csv.zip"

    if caminho_zip.exists() and not forcar:
        tamanho_mb = caminho_zip.stat().st_size / (1024 * 1024)
        print(f"[Ingestão] {caminho_zip.name} já existe ({tamanho_mb:.2f} MB). Pulando download.")
        return caminho_zip

    url = URL_BASE_CEAP.format(ano=ano)
    print(f"[Ingestão] Baixando {url} ...")

    resposta = requests.get(url, stream=True, timeout=timeout)
    resposta.raise_for_status()

    # Escrita em streaming para não carregar todo o arquivo em memória
    caminho_temp = caminho_zip.with_suffix(".zip.part")
    with open(caminho_temp, "wb") as arquivo:
        for bloco in resposta.iter_content(chunk_size=1024 * 64):
            if bloco:
                arquivo.write(bloco)

    caminho_temp.replace(caminho_zip)
    tamanho_mb = caminho_zip.stat().st_size / (1024 * 1024)
    print(f"[Ingestão] Salvo em {caminho_zip} ({tamanho_mb:.2f} MB).")
    return caminho_zip


def extrair_e_validar_zip(caminho_zip: Path, destino_dir: Path = DIR_RAW) -> list[Path]:
    """Valida a integridade do ZIP e extrai os CSVs mantendo o bruto intacto."""
    with zipfile.ZipFile(caminho_zip, "r") as zf:
        arquivo_corrompido = zf.testzip()
        if arquivo_corrompido is not None:
            raise ValueError(f"Arquivo corrompido dentro de {caminho_zip.name}: {arquivo_corrompido}")

        arquivos_extraidos: list[Path] = []
        for membro in zf.namelist():
            if not membro.lower().endswith(".csv"):
                continue
            caminho_csv = destino_dir / Path(membro).name
            if not caminho_csv.exists():
                zf.extract(membro, path=destino_dir)
                # Caso o ZIP possua subpastas, garante que o CSV fique em `destino_dir`
                extraido_original = destino_dir / membro
                if extraido_original != caminho_csv and extraido_original.exists():
                    extraido_original.replace(caminho_csv)
            arquivos_extraidos.append(caminho_csv)

    return arquivos_extraidos


def detectar_encoding_e_resumo(caminho_csv: Path) -> dict[str, object]:
    """Detecta encoding provável (UTF-8 BOM, UTF-8 ou Latin-1) e conta linhas."""
    amostra = caminho_csv.read_bytes()[:65536]

    if amostra.startswith(b"\xef\xbb\xbf"):
        encoding = "utf-8-sig"
    else:
        try:
            amostra.decode("utf-8")
            encoding = "utf-8"
        except UnicodeDecodeError:
            encoding = "latin-1"

    # Contagem eficiente de linhas sem carregar o arquivo inteiro no pandas
    with open(caminho_csv, "rb") as arquivo:
        total_linhas = sum(1 for _ in arquivo)

    tamanho_mb = caminho_csv.stat().st_size / (1024 * 1024)
    with open(caminho_csv, "r", encoding=encoding, errors="replace") as arquivo:
        cabecalho = arquivo.readline().strip()

    colunas = [col.strip('"') for col in cabecalho.split(";")]
    return {
        "arquivo": caminho_csv.name,
        "tamanho_mb": round(tamanho_mb, 2),
        "encoding": encoding,
        "linhas_totais_com_cabecalho": total_linhas,
        "registros_estimados": max(total_linhas - 1, 0),
        "num_colunas": len(colunas),
        "colunas": colunas,
    }


def executar_ingestao(
    anos: list[int] | None = None,
    destino_dir: Path = DIR_RAW,
    forcar: bool = False,
) -> list[dict[str, object]]:
    """Executa a ingestão completa para a lista de anos informada."""
    anos_alvo = anos or ANOS_PADRAO
    resumos: list[dict[str, object]] = []

    for ano in anos_alvo:
        caminho_zip = baixar_zip_ceap(ano=ano, destino_dir=destino_dir, forcar=forcar)
        csvs = extrair_e_validar_zip(caminho_zip=caminho_zip, destino_dir=destino_dir)
        for csv_path in csvs:
            resumo = detectar_encoding_e_resumo(csv_path)
            resumos.append(resumo)
            print(
                f"[Validação] {resumo['arquivo']}: {resumo['registros_estimados']:,} registros | "
                f"{resumo['tamanho_mb']} MB | encoding={resumo['encoding']} | "
                f"{resumo['num_colunas']} colunas"
            )

    return resumos


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestão de dados abertos da CEAP (Câmara).")
    parser.add_argument(
        "--anos",
        nargs="+",
        type=int,
        default=ANOS_PADRAO,
        help="Anos da CEAP a baixar (padrão: 2023 2024 2025).",
    )
    parser.add_argument(
        "--forcar",
        action="store_true",
        help="Força novo download mesmo se o ZIP já existir em data/raw/.",
    )
    args = parser.parse_args()
    executar_ingestao(anos=args.anos, forcar=args.forcar)


if __name__ == "__main__":
    main()

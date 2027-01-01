"""Feriados nacionais publicados pela ANBIMA, usados nos cálculos de dias úteis."""

import datetime as dt
from pathlib import Path
from typing import Final

import polars as pl

DATA_TRANSICAO: Final = dt.date(2023, 12, 26)
_SABADO: Final = 5  # ``date.weekday()``: segunda é 0


def _carregar(nome_arquivo: str) -> list[dt.date]:
    """Lê as datas de feriado do arquivo."""
    return (
        pl.read_csv(
            Path(__file__).parent / nome_arquivo,
            has_header=False,
            new_columns=["data"],
            comment_prefix="#",
        )
        .with_columns(pl.col("data").str.to_date(format="%d/%m/%Y"))
        .get_column("data")
        .to_list()
    )


def _ordinais_em_dia_de_semana(feriados: list[dt.date]) -> list[int]:
    """Ordinais, em ordem crescente, dos feriados que caem de segunda a sexta.

    Feriado em fim de semana não tira dia útil, então fica fora da busca.
    """
    return sorted({data.toordinal() for data in feriados if data.weekday() < _SABADO})


_ANTERIORES = _carregar("anteriores.txt")
_ATUAIS = _carregar("atuais.txt")

# Literais prontos para o parâmetro ``holidays`` do Polars. Montados uma vez no
# import: converter a lista de datas a cada chamada custava ~0,2 ms.
ANTERIORES: Final = pl.lit(_ANTERIORES)
ATUAIS: Final = pl.lit(_ATUAIS)

# As mesmas listas para a contagem escalar, feita em Python.
ORDINAIS_ANTERIORES: Final = _ordinais_em_dia_de_semana(_ANTERIORES)
ORDINAIS_ATUAIS: Final = _ordinais_em_dia_de_semana(_ATUAIS)

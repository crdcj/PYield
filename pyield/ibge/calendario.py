"""Calendário de divulgação de produtos do IBGE."""

import datetime as dt
import json

import polars as pl
import requests

from pyield._internal.retry import requisitar

_URL = "https://servicodados.ibge.gov.br/api/v3/calendario"


def _buscar_calendario(produto: int) -> list[bytes]:
    paginas = []
    pagina = 1
    while True:
        resposta = requisitar(
            requests.get,
            f"{_URL}/{produto}",
            params={"qtd": 100, "page": pagina},
            timeout_leitura=5,
        )
        paginas.append(resposta.content)
        proxima = resposta.json()["nextPage"]
        if type(proxima) is not int:
            raise ValueError("Paginação inválida no calendário do IBGE.")
        if proxima == 0:
            return paginas
        if proxima <= pagina:
            raise ValueError("Paginação inválida no calendário do IBGE.")
        pagina = proxima


def _parsear_calendario(paginas: list[bytes]) -> pl.DataFrame:
    return pl.from_dicts(
        [item for pagina in paginas for item in json.loads(pagina)["items"]],
        schema={
            "produto_id": pl.Int64,
            "tipo_id": pl.Int64,
            "ano_referencia_inicio": pl.Int64,
            "mes_referencia_inicio": pl.Int64,
            "data_divulgacao": pl.String,
        },
    )


def _processar_calendario(dados: pl.DataFrame, produto: int) -> pl.DataFrame:
    calendario = (
        dados.filter((pl.col("produto_id") == produto) & (pl.col("tipo_id") == 1))
        .select(
            competencia=pl.date(
                pl.col("ano_referencia_inicio"), pl.col("mes_referencia_inicio"), 1
            ),
            data_divulgacao=pl.col("data_divulgacao")
            .str.split(" ")
            .list.first()
            .str.to_date("%d/%m/%Y"),
        )
        .unique()
    )
    if calendario.null_count().row(0) != (0, 0):
        raise ValueError("Competência ou data ausente no calendário do IBGE.")
    if calendario["competencia"].is_duplicated().any():
        raise ValueError("Datas conflitantes no calendário do IBGE.")
    return calendario.sort("competencia")


def consultar(ano: int, produto: int) -> pl.DataFrame:
    """Calendário de um produto do IBGE, filtrado pelo ano da competência."""
    if type(ano) is not int or not dt.MINYEAR <= ano <= dt.MAXYEAR:
        raise ValueError("ano deve ser um inteiro entre 1 e 9999.")
    paginas = _buscar_calendario(produto=produto)
    return _processar_calendario(_parsear_calendario(paginas), produto).filter(
        pl.col("competencia").dt.year() == ano
    )

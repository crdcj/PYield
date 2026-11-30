"""Números-índice do IGP-M da FGV reconstruídos com a série 28655 do SGS/BCB."""

import datetime as dt
import json
from decimal import ROUND_HALF_UP, Decimal, localcontext

import polars as pl
import requests

from pyield import relogio
from pyield._internal.converters import converter_datas
from pyield._internal.retry import requisitar
from pyield._internal.types import DateLike, any_is_empty

_URL_VARIACOES = (
    "https://api.bcb.gov.br/dados/serie/bcdata.sgs.28655/dados?formato=json"
)
_PRIMEIRA_COMPETENCIA = dt.date(1994, 8, 1)
_INDICE_BASE = Decimal("100.000")
_TIPO_INDICE = pl.Decimal(precision=18, scale=3)
_ESQUEMA = {"competencia": pl.Date, "indice": _TIPO_INDICE}


def _buscar_historico() -> bytes:
    """Busca o JSON bruto das variações mensais compatíveis com o número-índice."""
    # Mesmo limite das demais consultas ao SGS, medido em 11/2026.
    resposta = requisitar(requests.get, _URL_VARIACOES, timeout_leitura=15)
    return resposta.content


def _parsear_historico(conteudo: bytes) -> list[dict[str, str]]:
    """Decodifica o JSON, mantendo datas e variações como texto."""
    return json.loads(conteudo)


def _processar_historico(dados: list[dict[str, str]]) -> pl.DataFrame:
    """Encadeia as variações mensais a partir da base agosto de 1994 = 100."""
    linhas = []
    indice = _INDICE_BASE
    esperada = _PRIMEIRA_COMPETENCIA
    with localcontext(prec=28):
        for registro in dados:
            competencia = dt.datetime.strptime(registro["data"], "%d/%m/%Y").date()
            if competencia < _PRIMEIRA_COMPETENCIA:
                continue
            # Um mês ausente ou fora de ordem deslocaria todos os índices seguintes.
            if competencia != esperada:
                raise ValueError(
                    "Série SGS 28655 fora de sequência: esperada a competência "
                    f"{esperada:%m/%Y}, recebida {competencia:%d/%m/%Y}."
                )
            if linhas:
                fator = 1 + Decimal(registro["valor"]) / 100
                indice = (indice * fator).quantize(_INDICE_BASE, ROUND_HALF_UP)
            linhas.append((competencia, indice))
            esperada = (competencia + dt.timedelta(days=31)).replace(day=1)
    return pl.DataFrame(linhas, schema=_ESQUEMA, orient="row")


def indice_serie(
    inicio: DateLike | None = None,
    fim: DateLike | None = None,
    *,
    ultimos: int | None = None,
) -> pl.DataFrame:
    """Obtém os números-índice mensais do IGP-M por intervalo ou últimos meses.

    Fonte: FGV, pela série 28655 do SGS do Banco Central (variação mensal
    compatível com o número-índice), com base agosto de 1994 = 100.

    Args:
        inicio: Qualquer data no primeiro mês do intervalo.
        fim: Qualquer data no último mês do intervalo. Se ``None``, usa a
            data atual no Brasil.
        ultimos: Número de meses mais recentes a recuperar. Se informado,
            tem prioridade sobre ``inicio`` e ``fim``.

    Returns:
        DataFrame com os números-índice em ordem crescente de competência.
        Retorna vazio, preservando o esquema, se não houver dados no intervalo.

    Output Columns:
        * competencia (Date): primeiro dia do mês de referência.
        * indice (Decimal(18, 3)): número-índice do IGP-M.

    Notes:
        O SGS publica a variação mensal com dez casas percentuais, não o
        número-índice. Cada índice é o anterior multiplicado por
        ``1 + variação / 100`` e arredondado para três casas, a partir de
        agosto de 1994 = 100. As variações são lidas do texto do JSON
        diretamente como Decimal, sem passagem por float. O encadeamento
        reproduz os números-índice da FGV; a conferência cobriu agosto de 1994
        a outubro de 2026, com a série ``IGP12_IGPM12`` do Ipeadata.
        A cobertura começa em agosto de 1994, base 100 da série,
        com três casas decimais. Os valores anteriores, que exigem mais casas,
        ficam fora do escopo da biblioteca e podem ser consultados diretamente
        na série ``IGP12_IGPM12`` do Ipeadata. Competências anteriores
        ao corte são omitidas; intervalos inteiramente anteriores retornam vazios.
        O limite também se aplica à seleção por ultimos.

    Raises:
        ValueError: Se não informar ``inicio`` nem ``ultimos``, se ``ultimos``
            for menor ou igual a zero, se alguma data for inválida ou se a
            série do SGS vier com competência ausente ou fora de ordem.

    Examples:
        >>> yd.igpm.indice_serie("01-06-2000", "31-07-2000")
        shape: (2, 2)
        ┌─────────────┬───────────────┐
        │ competencia ┆ indice        │
        │ ---         ┆ ---           │
        │ date        ┆ decimal[18,3] │
        ╞═════════════╪═══════════════╡
        │ 2000-06-01  ┆ 183.745       │
        │ 2000-07-01  ┆ 186.634       │
        └─────────────┴───────────────┘
    """
    if ultimos is not None:
        if ultimos <= 0:
            raise ValueError("O número de meses deve ser maior que 0.")
        return _processar_historico(_parsear_historico(_buscar_historico())).tail(
            ultimos
        )
    if inicio is None:
        raise ValueError("Informe 'inicio' ou 'ultimos'.")
    data_inicio = converter_datas(inicio)
    data_fim = converter_datas(fim) if fim is not None else relogio.hoje()
    if data_inicio is None or data_fim is None:
        raise ValueError("As datas do intervalo devem ser informadas.")
    competencia_inicio = data_inicio.replace(day=1)
    competencia_fim = data_fim.replace(day=1)
    if competencia_inicio > competencia_fim or competencia_fim < _PRIMEIRA_COMPETENCIA:
        return pl.DataFrame(schema=_ESQUEMA)
    return _processar_historico(_parsear_historico(_buscar_historico())).filter(
        pl.col("competencia").is_between(competencia_inicio, competencia_fim)
    )


def indice(data: DateLike | None) -> Decimal:
    """Obtém o número-índice do IGP-M para um mês específico.

    Fonte: FGV, pela série 28655 do SGS do Banco Central (variação mensal
    compatível com o número-índice), com base agosto de 1994 = 100.

    Args:
        data: Qualquer data dentro do mês desejado, nos formatos da biblioteca.

    Returns:
        Decimal: Número-índice com três casas decimais ou ``Decimal('NaN')``
        se a data for nula, vazia, anterior a agosto de 1994 ou o índice não
        estiver disponível.

    Notes:
        A cobertura começa em agosto de 1994, base 100 da série. Os dados
        anteriores permanecem disponíveis diretamente no Ipeadata, fora do
        escopo desta consulta.

    Examples:
        >>> yd.igpm.indice("01-06-2000")
        Decimal('183.745')
        >>> yd.igpm.indice("01-06-1989")
        Decimal('NaN')
    """
    if any_is_empty(data):
        return Decimal("NaN")
    df = indice_serie(data, data)
    if df.is_empty():
        return Decimal("NaN")
    return df.item(0, "indice")

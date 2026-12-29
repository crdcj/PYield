"""Última divulgação mensal do IGP-M nos press releases da FGV IBRE."""

import datetime as dt
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal
from urllib.parse import urljoin

import polars as pl
import requests
from lxml import html

from pyield._internal.excel import ler_sem_cabecalho
from pyield._internal.retry import requisitar
from pyield.igpm._calendario import _AdaptadorFGV

_URL = "https://portalibre.fgv.br/press-releases"
_CATEGORIA_IGPM = "94"  # Sem as prévias decendiais, que têm categorias próprias
_XPATH_PLANILHAS = (
    "//div[contains(@class, 'views-field-field-press-complementar')]"
    "//a/@href[contains(., '.xls')]"
)


@dataclass(frozen=True)
class DivulgacaoIGPM:
    competencia: dt.date  # Primeiro dia do mês de referência
    taxa: Decimal  # Variação mensal em unidade decimal


def _localizar_planilha(pagina: bytes) -> str:
    """Endereço da planilha mais recente; a página lista da mais nova à mais antiga."""
    planilhas = html.fromstring(pagina).xpath(_XPATH_PLANILHAS)
    if not planilhas:
        raise ValueError("Planilha do IGP-M não encontrada na FGV IBRE.")
    return urljoin(_URL, planilhas[0])


def _buscar_planilha() -> bytes:
    with requests.Session() as sessao:
        sessao.mount(urljoin(_URL, "/"), _AdaptadorFGV())
        pagina = requisitar(
            _URL,
            sessao=sessao,
            params={"term_node_tid_depth": _CATEGORIA_IGPM},
            timeout_leitura=5,
        )
        return requisitar(
            _localizar_planilha(pagina.content), sessao=sessao, timeout_leitura=5
        ).content


def _parsear_planilha(conteudo: bytes) -> pl.DataFrame:
    """Extrai a tabela de variações mensais, à esquerda da tabela de 12 meses."""
    df = ler_sem_cabecalho(conteudo).select(data="column_1", taxa="column_2")
    if df.rows()[1:3] != [("Data", "IGP-M"), (None, "% mês")]:
        raise ValueError("Colunas inesperadas na planilha do IGP-M da FGV IBRE.")
    return df


def _processar_planilha(df: pl.DataFrame) -> DivulgacaoIGPM:
    # O dia varia entre as linhas (01, 14 ou 28): só o mês identifica a taxa.
    competencia, taxa = (
        df.with_columns(
            competencia=pl.col("data")
            .str.to_datetime("%Y-%m-%d %H:%M:%S", strict=False)
            .dt.date()
            .dt.month_start()
        )
        .select("competencia", "taxa")
        .drop_nulls()
        .sort("competencia")
        .row(-1)
    )
    return DivulgacaoIGPM(
        competencia=competencia,
        taxa=Decimal(taxa).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN),
    )


def ultima_divulgacao() -> DivulgacaoIGPM:
    """Obtém a última variação mensal do IGP-M divulgada pela FGV IBRE.

    Atende ao intervalo entre a divulgação pela FGV e a carga do índice no
    SGS do Banco Central, em que ``yd.igpm.taxa`` ainda retorna
    ``Decimal('NaN')`` para o mês.

    Returns:
        DivulgacaoIGPM: Objeto contendo:
            - competencia (dt.date): Primeiro dia do mês de referência
              (ex.: ``dt.date(2026, 12, 1)``).
            - taxa (Decimal): Variação mensal em unidade decimal, com quatro
              casas decimais (0.0043 representa 0,43%), como em
              ``yd.igpm.taxa``.

    Raises:
        ValueError: Planilha não encontrada na página ou com colunas
            inesperadas.

    Notes:
        Fonte: planilha complementar do press release mais recente do IGP-M,
        na página de press releases da FGV IBRE. Erros de rede são propagados.

        A FGV pode divulgar o índice sem anexar a planilha, como em junho de
        2026. Nesse caso, a função retorna o mês da planilha anterior: confira
        ``competencia`` antes de usar a taxa.

    Examples:
        O resultado muda a cada divulgação mensal:

        >>> divulgacao = yd.igpm.ultima_divulgacao()
        >>> divulgacao.competencia.day
        1
    """
    return _processar_planilha(_parsear_planilha(_buscar_planilha()))

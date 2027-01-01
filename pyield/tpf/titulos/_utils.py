import datetime as dt
import functools
import logging
from collections.abc import Callable, Iterable
from decimal import Decimal

import polars as pl

import pyield._internal.converters as conversores
from pyield._internal.numbers import (
    arredondar,
    potencia,
    truncar,
    truncar_decimal,
)
from pyield._internal.types import ArrayLike, DateLike, any_is_empty
from pyield.du.core import contar_a_partir_de
from pyield.futuro import di1
from pyield.tpf import _taxas

logger = logging.getLogger(__name__)

_SCHEMA_FLUXOS = {"data_pagamento": pl.Date, "valor_pagamento": pl.Float64}

_COLUNAS_DADOS_TPF = (
    "data_referencia",
    "titulo",
    "codigo_selic",
    "data_base",
    "data_vencimento",
    "pu",
    "taxa_compra",
    "taxa_venda",
    "taxa_indicativa",
)


def obter_tpf(
    data_referencia: DateLike,
    tipo_titulo: _taxas.TipoTPF,
) -> pl.DataFrame:
    """Busca taxas indicativas de TPF com as colunas comuns aos títulos."""
    return _taxas.taxas(data_referencia, tipo_titulo).select(_COLUNAS_DADOS_TPF)


def adicionar_taxa_di(df: pl.DataFrame, data_ref: DateLike) -> pl.DataFrame:
    """Adiciona a coluna `taxa_di` ao DataFrame pelo método flat forward."""
    taxas_di = di1.interpolar_taxas(
        datas_referencia=data_ref,
        datas_vencimento=df["data_vencimento"],
        extrapolar=True,
    )
    if taxas_di.is_empty():
        return df.with_columns(taxa_di=pl.lit(None, dtype=pl.Float64))
    return df.with_columns(taxa_di=taxas_di)


def filtrar_vertices_futuros(
    liquidacao: dt.date,
    vencimentos: pl.Series,
    taxas: ArrayLike,
    nome_curva: str,
) -> tuple[pl.Series, pl.Series]:
    """Remove vértices sem taxa ou sem prazo, preservando o alinhamento.

    Vértices com taxa nula ou NaN representam dado ausente e são ignorados,
    assim como vencimentos menores ou iguais à liquidação. Vencimentos
    repetidos com a mesma taxa são considerados uma única vez. O mesmo
    vencimento com taxas diferentes gera erro, pois não há taxa correta a
    escolher.
    """
    if len(vencimentos) != len(taxas):
        raise ValueError(
            f"Vencimentos e taxas de {nome_curva} devem ter o mesmo tamanho."
        )

    df = pl.DataFrame(
        {"data_vencimento": vencimentos, "taxa": taxas},
        schema={"data_vencimento": pl.Date, "taxa": pl.Float64},
    )
    # is_not_nan retorna nulo para taxa nula, e o filtro descarta os dois casos
    com_taxa = df.filter(pl.col("taxa").is_not_nan())
    sem_taxa = df.height - com_taxa.height
    if sem_taxa > 0:
        logger.warning(
            "Vértices de %s sem taxa foram ignorados: %s removidos.",
            nome_curva,
            sem_taxa,
        )

    df = com_taxa.filter(pl.col("data_vencimento") > liquidacao)
    removidos = com_taxa.height - df.height
    if removidos > 0:
        logger.warning(
            "Vencimentos de %s menores ou iguais à liquidação foram ignorados: "
            "%s removidos.",
            nome_curva,
            removidos,
        )

    df = df.unique(maintain_order=True)
    if df["data_vencimento"].n_unique() != df.height:
        raise ValueError(
            f"Vencimentos duplicados de {nome_curva} com taxas diferentes."
        )
    return df["data_vencimento"], df["taxa"]


def validar_curva_zero(curva_zero: pl.DataFrame) -> pl.DataFrame:
    """Valida e normaliza a curva zero usada na precificação.

    Linhas com nulos são descartadas. A curva resultante deve ter ao menos um
    vértice; a ordenação fica a cargo da interpolação.
    """
    if not {"dias_uteis", "taxa_zero"}.issubset(curva_zero.columns):
        raise ValueError(
            "Curva zero deve conter as colunas 'dias_uteis' e 'taxa_zero'."
        )
    curva = curva_zero.select(
        pl.col("dias_uteis").cast(pl.Int64),
        pl.col("taxa_zero").cast(pl.Float64),
    ).drop_nulls()
    if curva.is_empty():
        raise ValueError("A curva deve conter ao menos um vértice válido.")
    return curva


def coluna_ou_expr(valor: pl.Expr | str, nome: str) -> pl.Expr:
    """Normaliza nome de coluna ou expressão Polars para uso em ``pl.struct``."""
    if isinstance(valor, str):
        return pl.col(valor).alias(nome)
    return valor.alias(nome)


def subtrair_meses(data: dt.date, meses: int) -> dt.date:
    """Subtrai `meses` meses de `data`, preservando o dia."""
    mes = data.month - meses
    ano = data.year + (mes - 1) // 12
    mes = (mes - 1) % 12 + 1
    return data.replace(year=ano, month=mes)


def gerar_datas_pagamento(inicio: DateLike, fim: DateLike) -> pl.Series:
    """Gera datas semestrais entre o início exclusivo e o fim inclusivo.

    As datas retrocedem de 6 em 6 meses a partir do fim.
    """
    vazia = pl.Series(name="datas_pagamento", dtype=pl.Date)
    if any_is_empty(inicio, fim):
        return vazia

    data_inicio = conversores.converter_datas(inicio)
    data_pagamento = conversores.converter_datas(fim)
    # Strings em branco passam por any_is_empty e são convertidas em None
    if data_inicio is None or data_pagamento is None:
        return vazia

    return pl.Series(
        name="datas_pagamento",
        values=_datas_semestrais(data_inicio, data_pagamento),
        dtype=pl.Date,
    )


def _datas_semestrais(inicio: dt.date, fim: dt.date) -> list[dt.date]:
    """Datas semestrais, em ordem, entre o início exclusivo e o fim inclusivo.

    As datas retrocedem de 6 em 6 meses a partir do fim.
    """
    datas = []
    data = fim
    while data > inicio:
        datas.append(data)
        data = subtrair_meses(data, 6)
    datas.reverse()
    return datas


def fluxos_semestrais(
    liquidacao: dt.date,
    vencimento: dt.date,
    valor_cupom: float,
    valor_final: float,
) -> tuple[list[dt.date], list[float]]:
    """Datas e valores dos pagamentos semestrais após a liquidação.

    O último pagamento é o final, no vencimento; os demais são cupons.
    """
    datas = _datas_semestrais(liquidacao, vencimento)
    valores = [valor_cupom] * len(datas)
    if valores:
        valores[-1] = valor_final
    return datas, valores


def montar_fluxos_caixa(
    fluxos: Callable[..., tuple[list[dt.date], list[float]]],
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    *args: object,
) -> pl.DataFrame:
    """Monta o DataFrame de fluxos de caixa a partir dos fluxos do título.

    ``fluxos`` é a função do título que devolve datas e valores em listas.
    Entrada ausente ou sem pagamentos após a liquidação resulta em DataFrame
    vazio com o mesmo esquema.
    """
    datas: list[dt.date] = []
    valores: list[float] = []
    if not any_is_empty(data_liquidacao, data_vencimento, *args):
        liquidacao = conversores.converter_datas(data_liquidacao)
        vencimento = conversores.converter_datas(data_vencimento)
        # Strings em branco passam por any_is_empty e são convertidas em None
        if liquidacao is not None and vencimento is not None:
            datas, valores = fluxos(liquidacao, vencimento, *args)
    return pl.DataFrame(
        {"data_pagamento": datas, "valor_pagamento": valores}, schema=_SCHEMA_FLUXOS
    )


def valores_e_dias(
    fluxos: Callable[..., tuple[list[dt.date], list[float]]],
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    *args: object,
) -> tuple[list[float], list[int]]:
    """Valores e prazos, em dias úteis, dos pagamentos do título.

    ``fluxos`` é a função do título que devolve datas e valores em listas.
    Sem pagamentos após a liquidação, as duas listas saem vazias.
    """
    liquidacao = conversores.converter_datas(data_liquidacao)
    vencimento = conversores.converter_datas(data_vencimento)
    # Strings em branco passam por any_is_empty e são convertidas em None
    if liquidacao is None or vencimento is None:
        return [], []
    datas, valores = fluxos(liquidacao, vencimento, *args)
    return valores, contar_a_partir_de(liquidacao, datas)


def valores_e_prazos(
    fluxos: Callable[..., tuple[list[dt.date], list[float]]],
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    *args: object,
) -> tuple[list[float], list[float]]:
    """Valores e prazos, em anos de 252 dias úteis, dos pagamentos do título.

    ``fluxos`` é a função do título que devolve datas e valores em listas.
    Sem pagamentos após a liquidação, as duas listas saem vazias.
    """
    valores, dias = valores_e_dias(fluxos, data_liquidacao, data_vencimento, *args)
    return valores, [d / 252 for d in dias]


def valor_presente(valores: list[float], prazos: list[float], taxa: float) -> float:
    """Soma dos fluxos descontados pela taxa, sem arredondamentos.

    Retorna NaN sem fluxos, com taxa menor ou igual a -1 ou quando o desconto
    excede o alcance do float.
    """
    if not valores or taxa <= -1:
        return float("nan")
    fator = 1 + taxa
    try:
        return sum(valor / fator**prazo for valor, prazo in zip(valores, prazos))
    except (OverflowError, ZeroDivisionError):
        return float("nan")


def valor_presente_por_taxas(
    valores: list[float], prazos: list[float], taxas: list[float]
) -> float:
    """Soma dos fluxos descontados, cada um pela sua taxa, sem arredondamentos.

    Retorna NaN se alguma taxa for NaN ou menor ou igual a -1, ou quando o
    desconto excede o alcance do float.
    """
    if not all(taxa > -1 for taxa in taxas):
        return float("nan")
    try:
        return sum(
            valor / (1 + taxa) ** prazo
            for valor, taxa, prazo in zip(valores, taxas, prazos)
        )
    except (OverflowError, ZeroDivisionError):
        return float("nan")


def duration(valores: list[float], prazos: list[float], taxa: float) -> float:
    """Macaulay duration dos fluxos, na unidade dos prazos.

    Retorna NaN sem fluxos, com taxa menor ou igual a -1 ou quando o desconto
    excede o alcance do float.
    """
    if not valores or taxa <= -1:
        return float("nan")
    fator = 1 + taxa
    try:
        vps = [valor / fator**prazo for valor, prazo in zip(valores, prazos)]
        return sum(vp * prazo for vp, prazo in zip(vps, prazos)) / sum(vps)
    except (OverflowError, ZeroDivisionError):
        return float("nan")


def pu_por_vna(vna: float | Decimal, cotacao: float | Decimal) -> Decimal:
    """Calcula o PU pelo VNA truncado em 6 casas e a cotação em 4 casas.

    O produto é exato, conforme a regra da STN e os PUs publicados. O Excel lê o
    produto com 15 dígitos e pode ficar uma unidade acima na 6ª casa.
    """
    if any_is_empty(vna, cotacao):
        return Decimal("NaN")
    vna_decimal = truncar_decimal(vna, 6)
    cotacao_decimal = truncar_decimal(cotacao, 4)
    return truncar_decimal(vna_decimal * cotacao_decimal / 100, 6)


def normalizar_taxa_precificacao(taxa: float | Decimal) -> float:
    """Trunca a taxa decimal em seis casas percentuais, conforme a STN."""
    return truncar(taxa, 8)


# O truncamento passa por texto e Decimal, e os prazos se repetem entre as chamadas
@functools.cache
def anos_uteis(dias_uteis: int) -> float:
    """Prazo em anos pela regra da STN: DU / 252 truncado em 14 casas."""
    return truncar(dias_uteis / 252, 14)


def fator_desconto(taxa: float, anos: float) -> float:
    """Fator ``(1 + taxa) ** anos``, com a potência calculada como no Excel.

    Retorna NaN com taxa NaN ou menor ou igual a -1.
    """
    if not taxa > -1:
        return float("nan")
    return potencia(1 + taxa, anos)


def valor_presente_stn(valor: float, anos: float, taxa: float, casas: int) -> float:
    """Valor presente de um fluxo pela regra da STN, arredondado em ``casas``.

    ``anos`` é o prazo devolvido por ``anos_uteis``.

    Retorna NaN com taxa NaN, menor ou igual a -1 ou quando o desconto excede o
    alcance do float.
    """
    try:
        return arredondar(valor / fator_desconto(taxa, anos), casas)
    except (OverflowError, ZeroDivisionError):
        return float("nan")


def somar_vps_stn(
    valores: list[float], anos: Iterable[float], taxa: float, casas: int
) -> float:
    """Soma os valores presentes dos fluxos, todos descontados pela mesma taxa."""
    return sum(
        valor_presente_stn(valor, prazo, taxa, casas)
        for valor, prazo in zip(valores, anos)
    )


def cotacao_por_taxas(
    valores: list[float], anos: list[float], taxas: list[float]
) -> float:
    """Soma os valores presentes dos fluxos, cada um descontado pela sua taxa."""
    return sum(
        valor_presente_stn(valor, prazo, taxa, 10)
        for valor, prazo, taxa in zip(valores, anos, taxas)
    )

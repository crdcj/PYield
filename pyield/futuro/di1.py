"""Curva de DI Futuro (DI1).

Fonte:
    Dados históricos de contratos futuros da B3, processados a partir do Price
    Report e usados como curva de ajuste do DI1.
"""

from typing import Literal

import polars as pl

import pyield._internal.converters as cv
from pyield import du
from pyield._internal.types import DateLike, DatesLike, any_is_array_like, any_is_empty
from pyield.futuro.historico import buscar_historico_cacheado
from pyield.futuro.historico import datas_disponiveis as _datas_futuro
from pyield.interpolador import interpolar

TipoTaxaDI1 = Literal["ajuste", "fechamento"]

_COLUNAS_TIPO_TAXA: dict[TipoTaxaDI1, str] = {
    "ajuste": "taxa_ajuste",
    "fechamento": "taxa_fechamento",
}


def dados(
    datas: DateLike | DatesLike,
    inicio_mes: bool = False,
    filtrar_pre: bool = False,
) -> pl.DataFrame:
    """Obtém dados de contratos de futuros de DI para datas de negociação específicas.

    Fornece acesso aos dados de futuros de DI, permitindo ajustes nas datas de
    vencimento (para início do mês) e filtragem opcional com base nos vencimentos
    de títulos públicos prefixados (LTN e NTN-F).

    Args:
        datas: Datas de negociação para as quais obter dados de
            contratos DI.
        inicio_mes: Se True, ajusta todas as datas de vencimento para o primeiro
            dia de seus respectivos meses (ex: 2025-02-03 vira 2025-02-01).
            Padrão: False.
        filtrar_pre: Se True, filtra contratos DI para incluir apenas aqueles cujas
            datas de vencimento coincidem com vencimentos conhecidos de títulos
            públicos prefixados (LTN, NTN-F) do dataset TPF mais próximo da data
            de negociação fornecida. Padrão: False.

    Returns:
        DataFrame contendo dados de contratos de futuros de DI para as datas
        especificadas, ordenados por datas de negociação e vencimento. Retorna
        DataFrame vazio se nenhum dado for encontrado.

    Examples:
        >>> from pyield import di1
        >>> import polars.selectors as cs
        >>> df = di1.dados(datas="16-10-2024", inicio_mes=True)
        >>> df.head(3).select(
        ...     "codigo_negociacao", "data_vencimento", "dias_uteis", "taxa_ajuste"
        ... ).with_columns(cs.starts_with("taxa_") * 100)
        shape: (3, 4)
        ┌───────────────────┬─────────────────┬────────────┬─────────────┐
        │ codigo_negociacao ┆ data_vencimento ┆ dias_uteis ┆ taxa_ajuste │
        │ ---               ┆ ---             ┆ ---        ┆ ---         │
        │ str               ┆ date            ┆ i64        ┆ f64         │
        ╞═══════════════════╪═════════════════╪════════════╪═════════════╡
        │ DI1X24            ┆ 2024-11-01      ┆ 12         ┆ 10.653      │
        │ DI1Z24            ┆ 2024-12-01      ┆ 31         ┆ 10.91       │
        │ DI1F25            ┆ 2025-01-01      ┆ 52         ┆ 11.164      │
        └───────────────────┴─────────────────┴────────────┴─────────────┘

    """
    if any_is_empty(datas):
        return pl.DataFrame()

    datas_convertidas = cv.converter_datas(datas)
    if datas_convertidas is None:
        return pl.DataFrame()
    if isinstance(datas_convertidas, pl.Series):
        datas_lista = datas_convertidas.drop_nulls().unique().sort().to_list()
    else:
        datas_lista = [datas_convertidas]

    df = buscar_historico_cacheado(datas_lista, "DI1")
    if df.is_empty():
        return df

    if filtrar_pre:
        from pyield.tpf._taxas import _vencimentos_historicos  # noqa: PLC0415

        df_tpf = (
            _vencimentos_historicos("PRE")
            .select(
                data_ref_tpf=pl.col("data_referencia"),
                data_vencimento=du.deslocar_expr("data_vencimento", 0),
            )
            .sort("data_ref_tpf", "data_vencimento")
        )

        # Mapear cada data_referencia do DI para a data TPF mais próxima
        df = df.join_asof(
            df_tpf.select("data_ref_tpf").unique().sort("data_ref_tpf"),
            left_on="data_referencia",
            right_on="data_ref_tpf",
            strategy="backward",
        )

        # Filtrar apenas vencimentos que existem no TPF
        df = df.join(df_tpf, on=["data_ref_tpf", "data_vencimento"], how="inner").drop(
            "data_ref_tpf"
        )

    if inicio_mes:
        df = df.with_columns(pl.col("data_vencimento").dt.truncate("1mo"))

    return df.sort("data_referencia", "data_vencimento")


def interpolar_taxas(
    datas_referencia: DateLike | DatesLike,
    datas_vencimento: DateLike | DatesLike,
    extrapolar: bool = True,
    tipo_taxa: TipoTaxaDI1 = "ajuste",
) -> pl.Series:
    """Interpola taxas de DI para datas de negociação e vencimentos especificados.

    Calcula taxas de DI interpoladas usando o método **flat-forward** para
    conjuntos de datas de negociação e vencimentos. Esta função é adequada para
    cálculos vetorizados com múltiplos pares de datas.

    Se taxas de DI não estiverem disponíveis para uma data de negociação, as
    taxas interpoladas correspondentes serão nulas.

    Trata broadcasting: Se um argumento for escalar e o outro for array, o valor
    escalar é aplicado a todos os elementos do array.

    Args:
        datas_referencia: Data(s) de negociação para as taxas.
        datas_vencimento: Data(s) de vencimento correspondentes. Deve ser
            compatível em tamanho com ``datas_referencia`` se ambos forem arrays.
        extrapolar: Se permite extrapolação além do intervalo de taxas DI
            conhecidas para uma data de negociação. Padrão: True.
        tipo_taxa: Tipo de taxa usada como curva de referência. Use
            ``"ajuste"`` para a taxa de ajuste ou ``"fechamento"`` para a
            última taxa negociada. Padrão: ``"ajuste"``.

    Returns:
        Series contendo as taxas DI interpoladas (como floats). Valores serão
        nulos onde interpolação não for possível (ex: sem dados DI para a data
        de negociação ou vencimento anterior a ela). As taxas são retornadas em formato decimal; os exemplos
        abaixo as multiplicam por 100 apenas para facilitar a leitura.

    Raises:
        polars.exceptions.ShapeError: Se ``datas_referencia`` e
            ``datas_vencimento`` forem ambos array-like mas tiverem tamanhos
            diferentes.
        ValueError: Se ``tipo_taxa`` não for ``"ajuste"`` ou ``"fechamento"``.

    Notes:
        - Todas as taxas disponíveis do tipo escolhido são usadas para
          interpolação flat-forward.
        - ``tipo_taxa="fechamento"`` usa a última taxa negociada (last trade),
          que pode ter menos vértices disponíveis que a curva de ajuste.
        - A função trata broadcasting de entradas escalares e array-like.

    Examples:
        Interpola taxas para múltiplas datas de negociação e vencimento:
        >>> # Para contrato com vencimento 01-01-2027 em 08-05-2025
        >>> # A taxa não é interpolada (taxa de liquidação é usada)
        >>> # Não há contrato com vencimento 25-11-2027 em 09-05-2025
        >>> # A taxa é interpolada (método flat-forward)
        >>> # Não há dados para 10-05-2025 (sábado) -> null
        >>> from pyield import di1
        >>> di1.interpolar_taxas(
        ...     datas_referencia=["08-05-2025", "09-05-2025", "10-05-2025"],
        ...     datas_vencimento=["01-01-2027", "25-11-2027", "01-01-2030"],
        ... ) * 100
        shape: (3,)
        Series: 'taxa_interpolada' [f64]
        [
            13.972
            13.461282
            null
        ]

        Interpola taxas para uma data de negociação e múltiplos vencimentos:
        >>> di1.interpolar_taxas(
        ...     datas_referencia="25-04-2025",
        ...     datas_vencimento=["01-01-2027", "01-01-2050"],
        ...     extrapolar=True,
        ... ) * 100
        shape: (2,)
        Series: 'taxa_interpolada' [f64]
        [
            13.901
            13.881
        ]

        >>> # Com extrapolação desabilitada, vencimentos fora do intervalo retornam null
        >>> di1.interpolar_taxas(
        ...     datas_referencia="25-04-2025",
        ...     datas_vencimento=["01-11-2027", "01-01-2050"],
        ...     extrapolar=False,
        ... ) * 100
        shape: (2,)
        Series: 'taxa_interpolada' [f64]
        [
            13.576349
            null
        ]
    """
    coluna_taxa = _COLUNAS_TIPO_TAXA.get(tipo_taxa)
    if coluna_taxa is None:
        raise ValueError("tipo_taxa deve ser 'ajuste' ou 'fechamento'.")

    if any_is_empty(datas_referencia, datas_vencimento):
        return pl.Series("taxa_interpolada", dtype=pl.Float64)

    df_entrada = pl.DataFrame(
        data={"data_referencia": datas_referencia, "data_vencimento": datas_vencimento}
    ).with_columns(
        data_referencia=cv.converter_datas_expr("data_referencia"),
        data_vencimento=cv.converter_datas_expr("data_vencimento"),
    )

    # Carrega curva de DI para todas as datas únicas do alvo.
    datas_unicas = df_entrada["data_referencia"].drop_nulls().unique().sort().to_list()
    df_ref = buscar_historico_cacheado(datas_unicas, "DI1")
    if df_ref.is_empty():
        return pl.repeat(None, df_entrada.height, dtype=pl.Float64, eager=True).alias(
            "taxa_interpolada"
        )

    df_entrada = df_entrada.with_columns(
        dias_uteis=du.contar_expr("data_referencia", "data_vencimento"),
    )

    return interpolar(
        dus_alvo=df_entrada["dias_uteis"],
        dus_curva=df_ref["dias_uteis"],
        taxas_curva=df_ref[coluna_taxa],
        datas_alvo=df_entrada["data_referencia"],
        datas_curva=df_ref["data_referencia"],
        metodo="flat_forward",
        extrapolar=extrapolar,
    )


def interpolar_taxa(
    data_referencia: DateLike,
    data_vencimento: DateLike,
    extrapolar: bool = False,
    tipo_taxa: TipoTaxaDI1 = "ajuste",
) -> float:
    """Interpola ou obtém a taxa DI para uma única data de vencimento.

    Busca dados de contratos DI para a data de negociação especificada e determina
    a taxa de liquidação para o vencimento fornecido. Se existir uma correspondência
    exata para a data de vencimento, sua taxa é retornada. Caso contrário, a taxa
    é interpolada usando o método flat-forward baseado nas taxas dos contratos
    adjacentes.

    Args:
        data_referencia: Data de negociação para a qual obter dados de DI.
        data_vencimento: Data de vencimento alvo para a taxa.
        extrapolar: Se True, permite extrapolação se o ``data_vencimento`` estiver
            fora do intervalo de vencimentos de contratos disponíveis para a
            ``data_referencia``. Padrão: False.
        tipo_taxa: Tipo de taxa usada como curva de referência. Use
            ``"ajuste"`` para a taxa de ajuste ou ``"fechamento"`` para a
            última taxa negociada. Padrão: ``"ajuste"``.

    Returns:
        Taxa de liquidação DI exata ou interpolada para a data e vencimento
        especificados. Retorna ``float("nan")`` se:
        - ``data_referencia`` ou ``data_vencimento`` for nulo.
        - Não há dados DI para a ``data_referencia``.
        - O ``data_vencimento`` é anterior à ``data_referencia``.
        - O ``data_vencimento`` está fora do intervalo e ``extrapolar`` é False.
        - O cálculo de interpolação falhou.

    Examples:
        >>> from pyield import di1
        >>> # Obtém taxa para um vencimento de contrato existente
        >>> taxa = di1.interpolar_taxa("25-04-2025", "01-01-2027")
        >>> f"{taxa:.3%}"
        '13.901%'

        >>> # Obtém taxa para um vencimento não existente
        >>> di1.interpolar_taxa("25-04-2025", "01-11-2027")
        0.13576348733268917

        >>> # Extrapola taxa para uma data de vencimento futura
        >>> taxa = di1.interpolar_taxa("25-04-2025", "01-01-2050", extrapolar=True)
        >>> f"{taxa:.3%}"
        '13.881%'
    """
    if any_is_array_like(data_referencia, data_vencimento):
        raise ValueError(
            "As entradas 'data_referencia' e 'data_vencimento' devem ser datas escalares."
        )

    taxa = interpolar_taxas(
        datas_referencia=data_referencia,
        datas_vencimento=data_vencimento,
        extrapolar=extrapolar,
        tipo_taxa=tipo_taxa,
    )
    if taxa.is_empty():
        return float("nan")

    valor = taxa.item()
    if valor is None:
        return float("nan")

    return valor


def datas_disponiveis() -> pl.Series:
    """Retorna as datas de negociação disponíveis para DI1.

    Obtém valores distintos de 'data_referencia' para DI1, com base no dataset
    histórico PR da B3 (mesmo utilizado por `futuro`). Inclui apenas datas com
    preço e taxa de ajuste já definidos; o pregão do dia corrente não está
    incluído.

    Returns:
        Series ordenada de datas de negociação (dt.date) para as quais dados de
        ajuste de DI estão disponíveis.

    Examples:
        >>> from pyield import di1
        >>> # Série disponível no dataset PR começa em 2018-01-02
        >>> di1.datas_disponiveis().head(5)
        shape: (5,)
        Series: 'data_referencia' [date]
        [
            2018-01-02
            2018-01-03
            2018-01-04
            2018-01-05
            2018-01-08
        ]
    """
    return _datas_futuro("DI1")


__all__ = [
    "dados",
    "datas_disponiveis",
    "interpolar_taxa",
    "interpolar_taxas",
]


def __dir__() -> list[str]:
    return __all__

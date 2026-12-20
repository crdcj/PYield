"""Precificação de NTN-B1."""

import datetime as dt
from decimal import Decimal
from enum import Enum

import polars as pl

import pyield._internal.converters as conversores
from pyield import du, interpolador
from pyield._internal.numbers import converter_taxa, truncar, truncar_decimal
from pyield._internal.types import DateLike, any_is_empty

from . import _ntnb_vna as vna
from . import _utils


class NomeComercial(Enum):
    """
    Enum do nome comercial usado para identificar o tipo de NTN-B1 (Renda+ ou Educa+).
    """

    RENDA_MAIS = "Renda+"
    EDUCA_MAIS = "Educa+"


# Número de amortizações mensais de cada nome comercial
_NUMERO_AMORTIZACOES = {
    NomeComercial.RENDA_MAIS: 240,
    NomeComercial.EDUCA_MAIS: 60,
}


def _obter_parametros_titulo(
    nome_comercial: NomeComercial,
) -> tuple[float, float, int]:
    """
    Retorna parâmetros de amortização conforme o nome comercial.

    Retorna: (pagamento_amortizacao, pagamento_amortizacao_final, numero_amortizacoes)
    """
    try:
        numero_amortizacoes = _NUMERO_AMORTIZACOES[nome_comercial]
    except KeyError as e:
        raise ValueError(f"Nome comercial inválido: {nome_comercial}") from e

    pagamento_amortizacao = truncar(100 / numero_amortizacoes, 6)
    pagamento_amortizacao_final = 100 - (
        pagamento_amortizacao * (numero_amortizacoes - 1)
    )

    return pagamento_amortizacao, pagamento_amortizacao_final, numero_amortizacoes


def _fluxos(
    liquidacao: dt.date, vencimento: dt.date, nome_comercial: NomeComercial
) -> tuple[list[dt.date], list[float]]:
    """Datas e valores das amortizações da NTN-B1 após a liquidação."""
    amortizacao, amortizacao_final, numero = _obter_parametros_titulo(nome_comercial)
    # A última amortização ocorre no dia 15 do mês de vencimento
    ultima = vencimento.replace(day=15)
    datas = [
        data
        for i in range(numero - 1, -1, -1)
        if (data := _utils.subtrair_meses(ultima, i)) > liquidacao
    ]
    valores = [amortizacao] * len(datas)
    if valores:
        valores[-1] = amortizacao_final
    return datas, valores


def datas_pagamento(
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    nome_comercial: NomeComercial,
) -> pl.Series:
    """
    Gera todas as datas de amortização entre liquidação e vencimento.

    A liquidação é exclusiva e o vencimento é inclusivo. Os pagamentos ocorrem
    de 15/01 do ano de conversão até 15/12 do ano de vencimento. As datas são
    contratuais e não são ajustadas para dias úteis.

    Args:
        data_liquidacao (DateLike): Data de liquidação (exclusiva).
        data_vencimento (DateLike): Data de vencimento.
        nome_comercial (NomeComercial): Nome comercial (Renda+ ou Educa+).

    Returns:
        pl.Series: Série de datas de amortização no intervalo. Retorna série
            vazia se não houver amortização após a liquidação, como em um
            título vencido ou que vence na data de liquidação.

    Notes:
        Para obter as datas efetivas de processamento, use
        ``yd.du.deslocar(..., 0)``.

    References:
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro Educa+ (NTN-B1)*.
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro RendA+ (NTN-B1)*.

    Examples:
        >>> from pyield import ntnb1
        >>> r_mais = ntnb1.NomeComercial.RENDA_MAIS
        >>> ntnb1.datas_pagamento("10-05-2024", "15-12-2050", r_mais)
        shape: (240,)
        Series: 'datas_pagamento' [date]
        [
            2031-01-15
            2031-02-15
            2031-03-15
            2031-04-15
            2031-05-15
            …
            2050-08-15
            2050-09-15
            2050-10-15
            2050-11-15
            2050-12-15
        ]
    """
    fluxos = fluxos_caixa(data_liquidacao, data_vencimento, nome_comercial)
    return fluxos["data_pagamento"].alias("datas_pagamento")


def fluxos_caixa(
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    nome_comercial: NomeComercial,
) -> pl.DataFrame:
    """
    Gera os fluxos de caixa da NTN-B1 entre liquidação e vencimento.

    Args:
        data_liquidacao (DateLike): Data de liquidação (exclusiva).
        data_vencimento (DateLike): Data de vencimento.
        nome_comercial (NomeComercial): Nome comercial (Renda+ ou Educa+).

    Returns:
        pl.DataFrame: DataFrame com as colunas de fluxo.

    Output Columns:
        - data_pagamento (Date): Data contratual do pagamento, sem ajuste para
            dia útil.
        - valor_pagamento (Float64): Valor do pagamento em base 100.

    Notes:
        Para obter as datas efetivas de processamento, use
        ``yd.du.deslocar(..., 0)``.

    References:
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro Educa+ (NTN-B1)*.
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro RendA+ (NTN-B1)*.

    Examples:
        >>> from pyield import ntnb1
        >>> r_mais = ntnb1.NomeComercial.RENDA_MAIS
        >>> ntnb1.fluxos_caixa("10-05-2024", "15-12-2060", r_mais)
        shape: (240, 2)
        ┌────────────────┬─────────────────┐
        │ data_pagamento ┆ valor_pagamento │
        │ ---            ┆ ---             │
        │ date           ┆ f64             │
        ╞════════════════╪═════════════════╡
        │ 2041-01-15     ┆ 0.416666        │
        │ 2041-02-15     ┆ 0.416666        │
        │ 2041-03-15     ┆ 0.416666        │
        │ 2041-04-15     ┆ 0.416666        │
        │ 2041-05-15     ┆ 0.416666        │
        │ …              ┆ …               │
        │ 2060-08-15     ┆ 0.416666        │
        │ 2060-09-15     ┆ 0.416666        │
        │ 2060-10-15     ┆ 0.416666        │
        │ 2060-11-15     ┆ 0.416666        │
        │ 2060-12-15     ┆ 0.416826        │
        └────────────────┴─────────────────┘

    """
    return _utils.montar_fluxos_caixa(
        _fluxos, data_liquidacao, data_vencimento, nome_comercial
    )


def cotacao(
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    taxa: float | Decimal | str,
    nome_comercial: NomeComercial,
) -> Decimal:
    """
    Calcula a cotação da NTN-B1 em base 100.

    Args:
        data_liquidacao: Data de liquidação da operação.
        data_vencimento: Data de vencimento da NTN-B1.
        taxa: TIR anual efetiva, em decimal, na base de 252 dias úteis,
            usada no valor presente.
            Aceita também percentual explícito: "5.75%" ou "5,75%".
            A taxa de entrada não é truncada antes do cálculo.
        nome_comercial: Nome comercial (Renda+ ou Educa+).

    Returns:
        Decimal: Cotação da NTN-B1 em base 100, truncada em 4 casas decimais.
            Retorna ``Decimal("NaN")`` para entradas ausentes ou quando não
            há pagamentos após a liquidação.

    References:
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro Educa+ (NTN-B1)*.
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro RendA+ (NTN-B1)*.

    Examples:
        >>> from pyield import ntnb1
        >>> r_mais = ntnb1.NomeComercial.RENDA_MAIS
        >>> ntnb1.cotacao("18-06-2025", "15-12-2084", "7.01%", r_mais)
        Decimal('3.8332')
        >>> educa_mais = ntnb1.NomeComercial.EDUCA_MAIS
        >>> ntnb1.cotacao("22-06-2023", "15-12-2034", "5.36%", educa_mais)
        Decimal('62.6809')
    """
    taxa = converter_taxa(taxa)
    if any_is_empty(data_liquidacao, data_vencimento, taxa, nome_comercial):
        return Decimal("NaN")

    taxa_float = float(taxa)
    liquidacao = conversores.converter_datas(data_liquidacao)
    df_fluxos = fluxos_caixa(liquidacao, data_vencimento, nome_comercial)
    if df_fluxos.is_empty():
        return Decimal("NaN")
    dias_uteis = du.contar(liquidacao, df_fluxos["data_pagamento"])
    # Soma os VPs arredondados em 10 casas e trunca a cotação em 4 (STN)
    soma = _utils.somar_vps(df_fluxos["valor_pagamento"], dias_uteis, taxa_float, 10)
    return truncar_decimal(soma, 4)


def _pagamentos_curva_zero(
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    curva_zero: pl.DataFrame,
    nome_comercial: NomeComercial,
) -> pl.DataFrame:
    """Fluxos com prazo em dias úteis e taxa zero interpolada de cada pagamento."""
    curva = _utils.validar_curva_zero(curva_zero)
    liquidacao = conversores.converter_datas(data_liquidacao)
    fluxos = fluxos_caixa(liquidacao, data_vencimento, nome_comercial)
    if fluxos.is_empty():
        return fluxos
    dias_uteis = du.contar(liquidacao, fluxos["data_pagamento"])
    flat_forward = interpolador.Interpolador(
        curva["dias_uteis"], curva["taxa_zero"], "flat_forward", extrapolar=True
    )
    return fluxos.with_columns(dias_uteis=dias_uteis, taxa=flat_forward(dias_uteis))


def cotacao_curva_zero(
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    curva_zero: pl.DataFrame,
    nome_comercial: NomeComercial,
) -> float:
    """
    Calcula a cotação de uma NTN-B1 descontando cada fluxo pela curva zero.

    A função usa interpolação flat-forward entre os vértices da curva e mantém
    a última taxa zero após o maior vértice. Cada valor presente, em base 100, é
    arredondado na 10ª casa decimal; a soma final não é truncada porque ela é
    o alvo da calibração da TIR equivalente.

    Args:
        data_liquidacao: Data de liquidação.
        data_vencimento: Data da última amortização da NTN-B1.
        curva_zero: DataFrame com as colunas ``dias_uteis`` e ``taxa_zero``.
        nome_comercial: Nome comercial, Renda+ ou Educa+.

    Returns:
        float: Cotação em base 100 calculada pela curva zero. Retorna NaN
            para entradas ausentes ou quando não há pagamentos após a
            liquidação.

    Raises:
        ValueError: Se faltar a coluna ``dias_uteis`` ou ``taxa_zero``, se a
            curva não tiver ao menos um vértice válido ou se um mesmo prazo
            aparecer com taxas diferentes.

    Notes:
        Os documentos oficiais descrevem o desconto dos fluxos por uma taxa
        única pactuada. Eles não definem a interpolação ou a extrapolação da
        curva zero usada nesta função.

    References:
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro Educa+ (NTN-B1)*.
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro RendA+ (NTN-B1)*.
    """
    if any_is_empty(data_liquidacao, data_vencimento, nome_comercial):
        return float("nan")

    pagamentos = _pagamentos_curva_zero(
        data_liquidacao, data_vencimento, curva_zero, nome_comercial
    )
    if pagamentos.is_empty():
        return float("nan")
    return _utils.cotacao_por_taxas(pagamentos)


def _resolver_taxa_equivalente(
    cotacao_alvo: float,
    pagamentos_base: pl.DataFrame,
    taxa_inicial: float,
) -> float:
    """Resolve por bisseção a taxa única que reproduz a cotação-alvo.

    Args:
        cotacao_alvo: Cotação em base 100 a ser reproduzida.
        pagamentos_base: DataFrame com as colunas ``valor_pagamento`` e
            ``dias_uteis`` de cada fluxo. A coluna ``taxa`` é adicionada
            a cada iteração.
        taxa_inicial: Estimativa inicial usada para dimensionar o limite
            superior da busca.
    """

    def erro(taxa: float) -> float:
        pagamentos = pagamentos_base.with_columns(taxa=pl.lit(taxa, dtype=pl.Float64))
        return _utils.cotacao_por_taxas(pagamentos) - cotacao_alvo

    limite_inferior = -0.99
    limite_superior = max(1.0, 2 * taxa_inicial + 0.01)
    erro_inferior = erro(limite_inferior)
    erro_superior = erro(limite_superior)

    for _ in range(32):
        if (erro_inferior < 0) != (erro_superior < 0):
            break
        if erro_inferior == 0 or erro_superior == 0:
            break
        limite_superior = 2 * limite_superior + 1
        erro_superior = erro(limite_superior)

    return _utils.encontrar_raiz(erro, intervalo=(limite_inferior, limite_superior))


def taxa_curva_zero(
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    curva_zero: pl.DataFrame,
    nome_comercial: NomeComercial,
) -> float:
    """
    Calcula a TIR equivalente de uma NTN-B1 pela curva zero.

    Primeiro, cada amortização mensal do Renda+ ou Educa+ é descontada pela
    taxa zero correspondente à sua data. Em seguida, a função encontra por
    bisseção a taxa única que produz a mesma cotação quando aplicada a todos os
    fluxos. Essa é a taxa equivalente do título.

    Args:
        data_liquidacao: Data de liquidação.
        data_vencimento: Data da última amortização da NTN-B1.
        curva_zero: DataFrame com as colunas ``dias_uteis`` e ``taxa_zero``.
        nome_comercial: Nome comercial, Renda+ ou Educa+.

    Returns:
        float: TIR equivalente anualizada, em formato decimal. Retorna NaN
            para entradas ausentes ou quando não há pagamentos após a
            liquidação. Também retorna NaN se a resolução numérica falhar.

    Raises:
        ValueError: Se faltar a coluna ``dias_uteis`` ou ``taxa_zero``, se a
            curva não tiver ao menos um vértice válido ou se um mesmo prazo
            aparecer com taxas diferentes.

    Notes:
        Os documentos oficiais descrevem o desconto dos fluxos por uma taxa
        única pactuada. Eles não definem a interpolação ou a extrapolação da
        curva zero usada nesta função.

    References:
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro Educa+ (NTN-B1)*.
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro RendA+ (NTN-B1)*.
    """
    if any_is_empty(data_liquidacao, data_vencimento, nome_comercial):
        return float("nan")

    pagamentos = _pagamentos_curva_zero(
        data_liquidacao, data_vencimento, curva_zero, nome_comercial
    )
    if pagamentos.is_empty():
        return float("nan")
    return _resolver_taxa_equivalente(
        cotacao_alvo=_utils.cotacao_por_taxas(pagamentos),
        pagamentos_base=pagamentos,
        taxa_inicial=float(pagamentos["taxa"][-1]),
    )


def pu(
    vna: float | Decimal,
    cotacao: float | Decimal,
) -> Decimal:
    """
    Calcula o preço (PU) da NTN-B1 pelas regras do Tesouro Nacional.

    Args:
        vna: Valor nominal atualizado (VNA), truncado em seis casas decimais
            antes do cálculo, sem arredondar.
        cotacao: Cotação da NTN-B1 em base 100.
            Truncada em quatro casas decimais antes do cálculo, sem arredondar.

    Returns:
        Decimal: Preço da NTN-B1 truncado em 6 casas decimais.

    References:
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro Educa+ (NTN-B1)*.
        - Tesouro Direto, *Cálculo da Rentabilidade dos Títulos Públicos
          Ofertados no Tesouro Direto — Tesouro RendA+ (NTN-B1)*.
        - Secretaria do Tesouro Nacional, [consulta pública sobre a composição
          dos pagamentos mensais da NTN-B1](https://www.gov.br/participamaisbrasil/consulta-portaria-composicao-ntn-b11),
          processo SEI `17944.005214/2024-09`.

    Examples:
        >>> from pyield import ntnb1
        >>> ntnb1.pu(4299.160173, 99.3651)
        Decimal('4271.864805')
        >>> ntnb1.pu(4315.498383, 100.6409)
        Decimal('4343.156412')
        >>> ntnb1.pu(4128.272299, 62.6809)
        Decimal('2587.638231')
    """
    return _utils.pu_por_vna(vna, cotacao)


def duration(
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    taxa: float | Decimal | str,
    nome_comercial: NomeComercial,
) -> float:
    """
    Calcula a Macaulay duration da NTN-B1 em anos úteis.

    Args:
        data_liquidacao (DateLike): Data de liquidação da operação.
        data_vencimento (DateLike): Data de vencimento.
        taxa (float | Decimal | str): TIR anual efetiva, em decimal, na base de
            252 dias úteis, usada no cálculo.
            Aceita também percentual explícito: "5.75%" ou "5,75%".
        nome_comercial (NomeComercial): Nome comercial (Renda+ ou Educa+).

    Returns:
        float: Macaulay duration em anos úteis.

    Examples:
        >>> from pyield import ntnb1
        >>> r_mais = ntnb1.NomeComercial.RENDA_MAIS
        >>> ntnb1.duration("23-06-2025", "15-12-2084", "6.86%", r_mais)
        47.10494386899198
    """
    taxa = converter_taxa(taxa)
    if any_is_empty(data_liquidacao, data_vencimento, taxa, nome_comercial):
        return float("nan")

    valores, prazos = _utils.valores_e_prazos(
        _fluxos, data_liquidacao, data_vencimento, nome_comercial
    )
    return _utils.duration(valores, prazos, float(taxa))


def dv01(
    data_liquidacao: DateLike,
    data_vencimento: DateLike,
    taxa: float | Decimal | str,
    pu: float | Decimal,
    nome_comercial: NomeComercial,
) -> float:
    """
    Calcula o DV01 (Dollar Value of 01) da NTN-B1 em R$.

    Representa a variação do PU informado para um aumento de 1 bp (0,01 ponto
    percentual) na taxa.

    Args:
        data_liquidacao (DateLike): Data de liquidação.
        data_vencimento (DateLike): Data de vencimento.
        taxa (float | Decimal | str): TIR anual efetiva da NTN-B1, em decimal, na base
            de 252 dias úteis.
            Aceita também percentual explícito: "5.75%" ou "5,75%".
        pu: PU usado como base para o cálculo.
        nome_comercial (NomeComercial): Nome comercial (Renda+ ou Educa+).

    Returns:
        float: DV01, variação de preço para 1 bp.

    Examples:
        >>> from pyield import ntnb1
        >>> r_mais = ntnb1.NomeComercial.RENDA_MAIS
        >>> cot = ntnb1.cotacao("23-06-2025", "15-12-2084", "6.86%", r_mais)
        >>> pu = ntnb1.pu(4299.160173, cot)
        >>> ntnb1.dv01("23-06-2025", "15-12-2084", "6.86%", pu, r_mais)
        0.774678235249719
    """
    taxa = converter_taxa(taxa)
    if any_is_empty(data_liquidacao, data_vencimento, taxa, pu, nome_comercial):
        return float("nan")
    taxa = float(taxa)

    # Fluxos e prazos não dependem da taxa: servem às duas cotações.
    valores, prazos = _utils.valores_e_prazos(
        _fluxos, data_liquidacao, data_vencimento, nome_comercial
    )
    cot1 = _utils.valor_presente(valores, prazos, taxa)
    cot2 = _utils.valor_presente(valores, prazos, taxa + 0.0001)
    return float(pu) * (1 - cot2 / cot1)


__all__ = [
    "NomeComercial",
    "cotacao",
    "cotacao_curva_zero",
    "datas_pagamento",
    "duration",
    "dv01",
    "fluxos_caixa",
    "pu",
    "taxa_curva_zero",
    "vna",
]


def __dir__() -> list[str]:
    return __all__

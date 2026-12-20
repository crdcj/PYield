import datetime as dt
import logging
import math
from collections.abc import Callable
from decimal import Decimal, InvalidOperation

import polars as pl

import pyield._internal.converters as conversores
from pyield import du
from pyield._internal.numbers import truncar, truncar_decimal
from pyield._internal.types import ArrayLike, DateLike, any_is_empty
from pyield.futuro import di1
from pyield.tpf import _taxas

logger = logging.getLogger(__name__)

SCHEMA_FLUXOS = {"data_pagamento": pl.Date, "valor_pagamento": pl.Float64}

COLUNAS_DADOS_TPF = (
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
    return _taxas.taxas(data_referencia, tipo_titulo).select(COLUNAS_DADOS_TPF)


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
        values=datas_semestrais(data_inicio, data_pagamento),
        dtype=pl.Date,
    )


def datas_semestrais(inicio: dt.date, fim: dt.date) -> list[dt.date]:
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
    datas = datas_semestrais(liquidacao, vencimento)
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
        {"data_pagamento": datas, "valor_pagamento": valores}, schema=SCHEMA_FLUXOS
    )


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
    liquidacao = conversores.converter_datas(data_liquidacao)
    vencimento = conversores.converter_datas(data_vencimento)
    # Strings em branco passam por any_is_empty e são convertidas em None
    if liquidacao is None or vencimento is None:
        return [], []
    datas, valores = fluxos(liquidacao, vencimento, *args)
    return valores, [du.contar(liquidacao, data) / 252 for data in datas]


def valor_presente(valores: list[float], prazos: list[float], taxa: float) -> float:
    """Soma dos fluxos descontados pela taxa, sem arredondamentos.

    Retorna NaN sem fluxos ou com taxa menor ou igual a -1.
    """
    if not valores or taxa <= -1:
        return float("nan")
    fator = 1 + taxa
    return sum(valor / fator**prazo for valor, prazo in zip(valores, prazos))


def duration(valores: list[float], prazos: list[float], taxa: float) -> float:
    """Macaulay duration dos fluxos, na unidade dos prazos.

    Retorna NaN sem fluxos ou com taxa menor ou igual a -1.
    """
    if not valores or taxa <= -1:
        return float("nan")
    fator = 1 + taxa
    vps = [valor / fator**prazo for valor, prazo in zip(valores, prazos)]
    return sum(vp * prazo for vp, prazo in zip(vps, prazos)) / sum(vps)


def pu_por_vna(vna: float | Decimal, cotacao: float | Decimal) -> Decimal:
    """Calcula o PU pelo VNA truncado em 6 casas e a cotação em 4 casas."""
    if any_is_empty(vna, cotacao):
        return Decimal("NaN")
    vna_decimal = truncar_decimal(vna, 6)
    cotacao_decimal = truncar_decimal(cotacao, 4)
    return truncar_decimal(vna_decimal * cotacao_decimal / 100, 6)


def normalizar_taxa_precificacao(taxa: float | Decimal) -> float:
    """Trunca a taxa decimal em seis casas percentuais, conforme a STN."""
    return truncar(taxa, 8)


def calcular_pv(
    fluxos_caixa: pl.Series | list[float],
    taxas: pl.Series | list[float],
    prazos: pl.Series | list[float],
) -> float:
    """Calcula o valor presente de uma série de fluxos de caixa de forma estrita.

    O valor presente é calculado descontando cada fluxo de caixa pela taxa
    correspondente e período, usando a fórmula: VP = CF / (1 + r)^t

    Args:
        fluxos_caixa: Fluxos de caixa a descontar.
        taxas: Taxas de desconto para cada fluxo (em decimal, ex: 0.10 para 10%).
        prazos: Prazos (em anos) para cada fluxo de caixa.

    Returns:
        Soma dos valores presentes. Retorna ``0.0`` se todas as entradas estiverem
        vazias. Retorna ``float('nan')`` se:
        - Qualquer valor de entrada ou resultado do cálculo for null ou NaN.

    Examples:
        Título com cupons anuais de 10% e principal de R$1000, descontado a 8% a.a.:
        >>> fluxos_caixa = [100, 100, 1100]  # Cupons de R$100 + principal no vencimento
        >>> taxas = [0.08, 0.08, 0.08]  # Taxa de desconto de 8% a.a.
        >>> prazos = [1.0, 2.0, 3.0]  # Pagamentos anuais
        >>> round(calcular_pv(fluxos_caixa, taxas, prazos), 2)
        1051.54

        Retorna zero para entradas vazias:
        >>> calcular_pv([], [], [])
        0.0

        Tamanhos incompatíveis seguem a validação do Polars:
        >>> calcular_pv([100], [0.10, 0.10], [1.0])
        Traceback (most recent call last):
        ...
        polars.exceptions.ShapeError: could not create a new DataFrame: height of
        column 'taxas' (2) does not match height of column 'fluxos_caixa' (1)
    """
    df = pl.DataFrame(
        {
            "fluxos_caixa": fluxos_caixa,
            "taxas": taxas,
            "prazos": prazos,
        },
        schema={
            "fluxos_caixa": pl.Float64,
            "taxas": pl.Float64,
            "prazos": pl.Float64,
        },
    )

    if df.is_empty():
        return 0.0

    valores_presentes = df["fluxos_caixa"] / (1 + df["taxas"]) ** df["prazos"]
    if valores_presentes.has_nulls():
        return float("nan")

    return float(valores_presentes.sum())


def _encontrar_intervalo_raiz(  # noqa: PLR0911
    func: Callable[[float], float],
) -> tuple[float, float] | None:
    """
    Encontra um intervalo [a, b] para a TAXA DE JUROS que zera a função.

    Otimizado para o contexto financeiro, buscando a taxa apenas em um
    intervalo entre o próximo float acima de -1 e 10, inclusive. A função
    'func' calcula a diferença de preço dada uma taxa.
    """
    taxa_inicial = 0.01
    taxa_min = math.nextafter(-1.0, 0.0)
    taxa_max = 10.0

    f0 = func(taxa_inicial)
    if not math.isfinite(f0):
        return None
    if f0 == 0:
        return (taxa_inicial, taxa_inicial)

    for limite in (taxa_max, taxa_min):
        a, fa = taxa_inicial, f0
        passo = math.copysign(0.01, limite - taxa_inicial)
        while a != limite:
            b = min(max(a + passo, taxa_min), taxa_max)
            try:
                fb = func(b)
            except (OverflowError, InvalidOperation):
                # Taxas próximas de -1 podem exceder a precisão da precificação.
                return None
            if not math.isfinite(fb):
                return None
            if fb == 0:
                return (b, b)
            if (fa < 0) != (fb < 0):
                return (min(a, b), max(a, b))
            a, fa = b, fb
            passo *= 1.6

    return None


def _metodo_bissecao(  # noqa: PLR0911
    func: Callable[[float], float], a: float, b: float
) -> float:
    """Método da bisseção para encontrar raiz."""
    TOLERANCIA = 1e-12
    MAX_ITERACOES = 100
    fa, fb = func(a), func(b)
    if not math.isfinite(fa) or not math.isfinite(fb):
        return float("nan")
    if fa == 0:
        return a
    if fb == 0:
        return b
    if (fa < 0) == (fb < 0):
        return float("nan")

    for _ in range(MAX_ITERACOES):
        ponto_medio = a / 2 + b / 2
        fmeio = func(ponto_medio)
        if not math.isfinite(fmeio):
            return float("nan")
        if fmeio == 0 or b / 2 - a / 2 < TOLERANCIA:
            return ponto_medio
        if (fmeio < 0) != (fa < 0):
            b = ponto_medio
        else:
            a, fa = ponto_medio, fmeio

    return float("nan")


def encontrar_raiz(
    func_diferenca_preco: Callable[[float], float],
    intervalo: tuple[float, float] | None = None,
) -> float:
    """Encontra a raiz de uma função de diferença de preço.

    Aplica o método da bisseção no intervalo informado. Quando omitido,
    procura automaticamente um intervalo válido para a taxa de juros.

    Args:
        func_diferenca_preco: Função cuja raiz será encontrada.
        intervalo: Limites inferior e superior da busca. Se ``None``, usa
            a busca automática de intervalo entre o próximo float acima de -1
            e 10, inclusive.

    Returns:
        Raiz aproximada, com parada por zero exato da função ou tolerância
        absoluta de 1e-12 na metade da largura do intervalo. Retorna NaN se não
        encontrar mudança de sinal, houver avaliação não finita ou não convergir
        em 100 iterações.
        A busca automática também retorna NaN se a expansão exceder a capacidade
        numérica da precificação (OverflowError ou InvalidOperation).

    Raises:
        ValueError: Limites não finitos ou em ordem decrescente.
    """
    if intervalo is None:
        intervalo = _encontrar_intervalo_raiz(func_diferenca_preco)
        if intervalo is None:
            return float("nan")

    a, b = intervalo
    if not math.isfinite(a) or not math.isfinite(b) or a > b:
        raise ValueError("Os limites do intervalo devem ser finitos e ordenados.")
    return _metodo_bissecao(func_diferenca_preco, a, b)


def somar_vps(
    valores: pl.Series,
    dias_uteis: pl.Series,
    taxas: pl.Series | float,
    casas: int,
) -> float:
    """Soma os fluxos descontados pela regra da STN.

    O prazo de cada fluxo é DU / 252 truncado em 14 casas, e cada valor
    presente é arredondado em ``casas`` decimais antes da soma.

    Args:
        valores: Valor de cada fluxo.
        dias_uteis: Dias úteis entre a liquidação e cada fluxo.
        taxas: Taxa única ou uma taxa por fluxo, em decimal.
        casas: Casas decimais do arredondamento de cada valor presente.
    """
    anos_uteis = truncar(dias_uteis / 252, 14)
    return float((valores / (1 + taxas) ** anos_uteis).round(casas).sum())


def cotacao_por_taxas(pagamentos: pl.DataFrame) -> float:
    """
    Soma os valores presentes dos fluxos, arredondados na 10ª casa decimal.

    Args:
        pagamentos: DataFrame com uma linha por fluxo e as colunas
            ``valor_pagamento`` (Float64), ``dias_uteis`` (Int64) e
            ``taxa`` (Float64) alinhadas por linha.
    """
    return somar_vps(
        pagamentos["valor_pagamento"], pagamentos["dias_uteis"], pagamentos["taxa"], 10
    )

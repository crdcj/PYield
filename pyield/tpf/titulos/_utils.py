import datetime as dt
import functools
import logging
import math
from collections.abc import Callable
from decimal import Decimal, InvalidOperation

import polars as pl

import pyield._internal.converters as conversores
from pyield._internal.numbers import arredondar, truncar, truncar_decimal
from pyield._internal.types import ArrayLike, DateLike, any_is_empty
from pyield.du.core import contar_a_partir_de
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

    O produto é feito em float, como no Excel: em ``Decimal``, o resultado exato
    diverge da planilha quando fica logo abaixo da 6ª casa.
    """
    if any_is_empty(vna, cotacao):
        return Decimal("NaN")
    return truncar_decimal(truncar(vna, 6) * truncar(cotacao, 4) / 100, 6)


def normalizar_taxa_precificacao(taxa: float | Decimal) -> float:
    """Trunca a taxa decimal em seis casas percentuais, conforme a STN."""
    return truncar(taxa, 8)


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
            except (OverflowError, ZeroDivisionError, InvalidOperation):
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


def _metodo_ridders(  # noqa: PLR0911, PLR0912
    func: Callable[[float], float], a: float, b: float
) -> float:
    """Método de Ridders para encontrar raiz.

    É a bisseção com uma correção: a partir do ponto médio, estima a raiz supondo
    uma curva exponencial, que é quase a forma do preço em função da taxa. A raiz
    permanece sempre entre ``a`` e ``b``.
    """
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

    anterior = math.inf
    for _ in range(MAX_ITERACOES):
        meio = a / 2 + b / 2
        fmeio = func(meio)
        if not math.isfinite(fmeio):
            return float("nan")
        if fmeio == 0 or abs(b / 2 - a / 2) < TOLERANCIA:
            return meio

        # fa e fb têm sinais opostos: a raiz quadrada é de fmeio² - fa * fb
        raiz_quadrada = math.hypot(fmeio, math.sqrt(abs(fa)) * math.sqrt(abs(fb)))
        correcao = (fmeio if fa > 0 else -fmeio) / raiz_quadrada
        estimativa = meio + (meio - a) * correcao
        festimativa = func(estimativa)
        if not math.isfinite(festimativa):
            return float("nan")
        if festimativa == 0:
            return estimativa

        if (festimativa < 0) != (fmeio < 0):
            a, fa, b, fb = meio, fmeio, estimativa, festimativa
        elif (festimativa < 0) != (fa < 0):
            b, fb = estimativa, festimativa
        else:
            a, fa = estimativa, festimativa

        if abs(estimativa - anterior) < TOLERANCIA:
            # Duas estimativas próximas só encerram a busca se a função trocar de
            # sinal a menos de TOLERANCIA da última, em direção ao outro limite
            direcao = (a - estimativa) + (b - estimativa)
            fvizinho = func(estimativa + math.copysign(TOLERANCIA, direcao))
            if not math.isfinite(fvizinho):
                return float("nan")
            if (fvizinho < 0) != (festimativa < 0):
                return estimativa
        anterior = estimativa

    return float("nan")


def encontrar_raiz(
    func_diferenca_preco: Callable[[float], float],
    intervalo: tuple[float, float] | None = None,
) -> float:
    """Encontra a raiz de uma função de diferença de preço.

    Aplica o método de Ridders no intervalo informado. Quando omitido,
    procura automaticamente um intervalo válido para a taxa de juros.

    Args:
        func_diferenca_preco: Função cuja raiz será encontrada.
        intervalo: Limites inferior e superior da busca. Se ``None``, usa
            a busca automática de intervalo entre o próximo float acima de -1
            e 10, inclusive.

    Returns:
        Raiz aproximada, com parada por zero exato da função ou por troca de
        sinal a menos de 1e-12 do valor devolvido: na metade da largura do
        intervalo ou, entre duas estimativas seguidas a menos de 1e-12 uma da
        outra, conferida por uma avaliação a essa distância. Retorna NaN se não
        encontrar mudança de sinal, houver avaliação não finita ou não convergir
        em 100 iterações.
        A busca automática também retorna NaN se a expansão exceder a capacidade
        numérica da precificação (OverflowError, ZeroDivisionError ou
        InvalidOperation).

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
    return _metodo_ridders(func_diferenca_preco, a, b)


# O truncamento passa por texto e Decimal, e os prazos se repetem entre as chamadas
@functools.cache
def anos_uteis(dias_uteis: int) -> float:
    """Prazo em anos pela regra da STN: DU / 252 truncado em 14 casas."""
    return truncar(dias_uteis / 252, 14)


def _potencia_inteira(base: float, expoente: int) -> float:
    """Potência de expoente inteiro como no Excel: por quadrados sucessivos."""
    resultado = 1.0
    while expoente:
        if expoente & 1:
            resultado *= base
        base *= base
        expoente >>= 1
    return resultado


def fator_desconto(taxa: float, anos: float) -> float:
    """Fator ``(1 + taxa) ** anos``, com a potência calculada como no Excel.

    Retorna NaN com taxa NaN ou menor ou igual a -1.
    """
    if not taxa > -1:
        return float("nan")
    if anos.is_integer():
        return _potencia_inteira(1 + taxa, int(anos))
    # Com expoente não inteiro, o Excel usa exponencial e logaritmo
    return math.exp(anos * math.log(1 + taxa))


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


def cotacao_por_taxas(
    valores: list[float], anos: list[float], taxas: list[float]
) -> float:
    """Soma os valores presentes dos fluxos, cada um descontado pela sua taxa."""
    return sum(
        valor_presente_stn(valor, prazo, taxa, 10)
        for valor, prazo, taxa in zip(valores, anos, taxas)
    )

import re
from decimal import ROUND_DOWN, Decimal
from typing import overload

import polars as pl

_ERRO_CASAS_NEGATIVAS = "O número de casas decimais não pode ser negativo."


def para_decimal(value: float | int | Decimal) -> Decimal:
    """Converte um escalar para Decimal pela representação textual curta."""
    return value if isinstance(value, Decimal) else Decimal(str(value))


def converter_taxa(taxa: float | Decimal | str) -> float | Decimal:
    """Converte percentual explícito para decimal, sem arredondar ou truncar."""
    if not isinstance(taxa, str):
        return taxa
    texto = taxa.strip()
    if not re.fullmatch(r"[+-]?[0-9]+(?:[.,][0-9]+)?\s*%", texto):
        raise ValueError('Taxa textual deve ter formato percentual, como "5.75%".')
    return Decimal(texto[:-1].strip().replace(",", ".") + "e-2")


def truncar_decimal(value: float | int | Decimal, decimals: int) -> Decimal:
    """Trunca um escalar e preserva o resultado como Decimal.

    O float é lido com 15 dígitos significativos antes do corte para reduzir o
    efeito de resíduos binários e preservar a compatibilidade com os casos
    verificados no Excel. Assim, o ruído de uma conta como ``10.04 / 100``
    (0.10039999999999999) não tira uma unidade da última casa mantida.
    """
    if decimals < 0:
        raise ValueError(_ERRO_CASAS_NEGATIVAS)

    if isinstance(value, float):
        decimal = Decimal(format(value, ".15g"))
    else:
        decimal = para_decimal(value)
    if not decimal.is_finite():
        return decimal
    quantizer = Decimal(f"1e-{decimals}")
    return decimal.quantize(quantizer, rounding=ROUND_DOWN)


@overload
def truncar(values: float | int | Decimal, decimals: int) -> float: ...
@overload
def truncar(values: pl.Series, decimals: int) -> pl.Series: ...


def truncar(
    values: float | int | Decimal | pl.Series, decimals: int
) -> float | pl.Series:
    """Trunca floats escalares ou séries em direção a zero.

    O escalar segue a regra de ``truncar_decimal``. A série usa o truncamento
    nativo do Polars, sem a leitura em 15 dígitos: serve para o prazo em 14
    casas, onde a diferença não chega ao preço, mas com poucas casas corta
    ``0.29`` para ``0.28``.

    Args:
        values: Número escalar ou série Polars.
        decimals: Quantidade de casas decimais, maior ou igual a zero.

    Returns:
        Float para entrada escalar ou ``pl.Series`` para entrada em série.

    Examples:
        >>> truncar(3.14159, 3)
        3.141
        >>> truncar(float("nan"), 3)
        nan
        >>> truncar(pl.Series([3.14159, 2.71828]), 3)
        shape: (2,)
        Series: '' [f64]
        [
           3.141
           2.718
        ]
    """
    if decimals < 0:
        raise ValueError(_ERRO_CASAS_NEGATIVAS)

    if isinstance(values, pl.Series):
        return values.truncate(decimals)
    return float(truncar_decimal(values, decimals))

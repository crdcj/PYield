import math
import re
from decimal import ROUND_DOWN, ROUND_HALF_UP, Context, Decimal

# O resultado não depende da precisão que o usuário configurar no Decimal
_CONTEXTO = Context(prec=28)
# A partir daqui, os 15 dígitos significativos não deixam casa decimal a arredondar
_LIMITE_CASAS_DECIMAIS = 1e15
# Até aqui, ler com 15 dígitos desloca o valor em menos de 0,01 unidade
_LIMITE_ATALHO = 1e13
_MARGEM_EMPATE = 0.1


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
        raise ValueError("O número de casas decimais não pode ser negativo.")

    if isinstance(value, float):
        decimal = Decimal(format(value, ".15g"))
    else:
        decimal = para_decimal(value)
    if not decimal.is_finite():
        return decimal
    quantizer = Decimal(f"1e-{decimals}")
    return decimal.quantize(quantizer, rounding=ROUND_DOWN, context=_CONTEXTO)


def arredondar(valor: float, casas: int) -> float:
    """Arredonda como o ``ROUND`` do Excel.

    O float é lido com 15 dígitos significativos, como em ``truncar_decimal``, e o
    empate se afasta do zero. O ``round`` do Python e o do Polars arredondam o
    valor binário e divergem do Excel perto de um empate.
    """
    if not abs(valor) < _LIMITE_CASAS_DECIMAIS:
        return valor
    # Longe do empate, a leitura em 15 dígitos não muda o resultado
    escala = 10**casas
    escalado = valor * escala
    longe_do_empate = abs(escalado % 1 - 0.5) > _MARGEM_EMPATE
    if longe_do_empate and abs(escalado) < _LIMITE_ATALHO:
        return round(escalado) / escala
    decimal = Decimal(format(valor, ".15g"))
    quantizer = Decimal(f"1e-{casas}")
    return float(decimal.quantize(quantizer, ROUND_HALF_UP, context=_CONTEXTO))


def truncar(value: float | int | Decimal, decimals: int) -> float:
    """Trunca um número em direção a zero, como o ``TRUNC`` do Excel.

    Segue a regra de ``truncar_decimal`` e devolve float.

    Examples:
        >>> truncar(3.14159, 3)
        3.141
        >>> truncar(float("nan"), 3)
        nan
    """
    return float(truncar_decimal(value, decimals))


def potencia(base: float, expoente: float) -> float:
    """Eleva uma base positiva a um expoente não negativo, como o ``^`` do Excel.

    Com expoente inteiro, o Excel multiplica quadrados sucessivos da base; nos
    demais, usa exponencial e logaritmo. Lança ``OverflowError`` se o resultado
    exceder o alcance do float.
    """
    if not expoente.is_integer():
        return math.exp(expoente * math.log(base))
    resultado = 1.0
    restante = int(expoente)
    while restante:
        if restante & 1:
            resultado *= base
        base *= base
        restante >>= 1
    if math.isinf(resultado):
        raise OverflowError("O resultado da potência excede o alcance do float.")
    return resultado

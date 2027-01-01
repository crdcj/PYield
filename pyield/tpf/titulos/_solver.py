"""Busca da raiz de uma função, usada para encontrar taxas de juros."""

import math
from collections.abc import Callable
from decimal import InvalidOperation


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

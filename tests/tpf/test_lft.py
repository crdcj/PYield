import math
from decimal import Decimal

import pytest

from pyield import lft

CASAS_DECIMAIS = 6
CASAS_COTACAO = 4


def test_cotacao_retorna_decimal_truncado() -> None:
    resultado = lft.cotacao("24-07-2024", "01-09-2030", Decimal("0.001717"))

    assert resultado == Decimal("98.9645")
    assert resultado.as_tuple().exponent == -CASAS_COTACAO


def test_cotacao_trunca_taxa_percentual_excedente() -> None:
    assert lft.cotacao("21-05-2008", "07-03-2014", "-0.0200009%") == Decimal("100.1158")


def test_pu_retorna_decimal_truncado() -> None:
    resultado = lft.pu(Decimal("15785.324502"), Decimal("99.9291"))

    assert resultado == Decimal("15774.132706")
    assert resultado.as_tuple().exponent == -CASAS_DECIMAIS


def test_cotacao_e_pu_aceitam_float_sem_alterar_resultado() -> None:
    cotacao = lft.cotacao("24-07-2024", "01-09-2030", 0.001717)

    assert cotacao == Decimal("98.9645")
    assert lft.pu(15785.324502, cotacao) == Decimal("15621.867466")


def test_entradas_nulas_retornam_decimal_nan() -> None:
    assert lft.cotacao(None, "01-09-2030", 0.001717).is_nan()
    resultado = lft.cotacao(
        data_liquidacao=None, data_vencimento="01-09-2030", taxa="0.1717%"
    )
    assert isinstance(resultado, Decimal)
    assert resultado.is_nan()
    assert lft.pu(Decimal("NaN"), Decimal("1")).is_nan()


def test_taxa_aceita_pu_decimal() -> None:
    taxa_esperada = 0.00115966
    pu = lft.pu(
        Decimal("15785.324502"),
        lft.cotacao("24-07-2024", "01-03-2025", Decimal("0.00115966")),
    )
    resultado = lft.taxa("24-07-2024", "01-03-2025", Decimal("15785.324502"), pu)

    # A cotação truncada em 4 casas limita a precisão da taxa recuperada.
    assert resultado == pytest.approx(taxa_esperada, abs=1e-5)


@pytest.mark.parametrize("data_liquidacao", ["01-03-2026", "03-03-2026"])
def test_calculos_rejeitam_prazo_nao_positivo(data_liquidacao: str) -> None:
    data_vencimento = "01-03-2026"

    assert lft.cotacao(data_liquidacao, data_vencimento, 0.0017).is_nan()
    assert math.isnan(lft.taxa(data_liquidacao, data_vencimento, 1_000, 1_000))


def test_pu_trunca_vna_e_cotacao_excedentes() -> None:
    assert lft.pu(3451.2153459, 100.11589) == Decimal("3455.211852")


def test_pu_usa_produto_exato_e_reproduz_anbima() -> None:
    # PU publicado pela ANBIMA em 28/09/2020, com o VNA do dia. O produto exato é
    # 10670.735444999994; lido com 15 dígitos, como no Excel, daria ...445.
    cotacao = lft.cotacao("28-09-2020", "01-09-2023", "0.1187%")
    assert cotacao == Decimal("99.6541")
    assert lft.pu(Decimal("10707.773634"), cotacao) == Decimal("10670.735444")

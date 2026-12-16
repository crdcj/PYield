import math
from decimal import Decimal

import polars as pl
import pytest

from pyield import ltn


def test_pu_retorna_decimal_e_preserva_escala() -> None:
    taxa = Decimal("0.12145")
    esperado = Decimal("535.279902")
    resultado = ltn.pu("05-07-2024", "01-01-2030", taxa)
    taxa_resultado = ltn.taxa("05-07-2024", "01-01-2030", resultado)

    assert resultado.as_tuple() == esperado.as_tuple()
    assert taxa_resultado == pytest.approx(0.12145, abs=1e-8)


def test_pu_reproduz_o_truncamento_do_excel() -> None:
    # Caso de fronteira conferido no Excel, com 1706 dias úteis:
    # =TRUNC(1000/(1+0,11354485)^TRUNC(1706/252;14);6) devolve 482,832163.
    # O float da conta é 482.8321629999996; o Excel lê 15 dígitos significativos,
    # 482,832163000000, antes de truncar.
    resultado = ltn.pu("12-03-2025", "01-01-2032", "11.354485%")

    assert resultado == Decimal("482.832163")


@pytest.mark.parametrize("data_liquidacao", ["01-01-2027", "05-01-2027"])
def test_calculos_rejeitam_prazo_nao_positivo(data_liquidacao: str) -> None:
    data_vencimento = "01-01-2027"

    assert ltn.pu(data_liquidacao, data_vencimento, 0.10).is_nan()
    assert math.isnan(ltn.taxa(data_liquidacao, data_vencimento, 900))
    assert math.isnan(ltn.dv01(data_liquidacao, data_vencimento, 0.10))


@pytest.mark.parametrize("data_liquidacao", ["01-01-2027", "05-01-2027"])
def test_expressoes_rejeitam_prazo_nao_positivo(data_liquidacao: str) -> None:
    df = pl.DataFrame(
        {
            "data_liquidacao": [data_liquidacao],
            "data_vencimento": ["01-01-2027"],
            "taxa": [0.10],
        }
    ).select(
        duration=ltn.duration_expr("data_liquidacao", "data_vencimento"),
        dv01=ltn.dv01_expr(
            "data_liquidacao",
            "data_vencimento",
            "taxa",
        ),
    )

    assert math.isnan(df["duration"].item())
    assert math.isnan(df["dv01"].item())

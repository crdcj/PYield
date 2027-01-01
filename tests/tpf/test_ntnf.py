import datetime as dt
import inspect
import math
from decimal import Decimal

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from pyield import ntnf, tpf


def test_fluxos_caixa_preservam_data_contratual() -> None:
    resultado = ntnf.fluxos_caixa("01-08-2024", "01-01-2025")

    assert resultado["data_pagamento"].to_list() == [dt.date(2025, 1, 1)]


def test_fluxos_caixa_nao_expoem_ajuste_de_datas() -> None:
    parametros = inspect.signature(ntnf.fluxos_caixa).parameters

    assert tuple(parametros) == ("data_liquidacao", "data_vencimento")


def test_premios_pre_substitui_premio_da_ntnf():
    assert tuple(inspect.signature(tpf.premios_pre).parameters) == ("data",)
    assert not hasattr(ntnf, "premio")


@pytest.mark.parametrize(
    ("data_vencimento", "taxa", "pu_esperado"),
    [
        ("01-01-2031", 0.145366, Decimal("864.701572")),
        ("01-01-2033", 0.145764, Decimal("823.854014")),
        ("01-01-2037", 0.145259, Decimal("773.756861")),
    ],
)
def test_pu_e_taxa_reproduzem_referencia_do_back_office(
    data_vencimento: str,
    taxa: float,
    pu_esperado: Decimal,
) -> None:
    """Reproduz preços de NTN-F validados pelo back office em 06/07/2026."""
    data_liquidacao = "06-07-2026"
    taxa_resultado = ntnf.taxa(data_liquidacao, data_vencimento, pu_esperado)

    assert ntnf.pu(data_liquidacao, data_vencimento, taxa) == pu_esperado
    assert taxa_resultado == pytest.approx(taxa, abs=1e-8)


def test_taxas_zero_ignora_vertices_vencidos() -> None:
    parametros = {
        "data_liquidacao": "05-01-2027",
        "vencimentos_ltn": ["01-01-2028"],
        "taxas_ltn": [0.11],
        "vencimentos_ntnf": ["01-01-2029"],
        "taxas_ntnf": [0.12],
        "incluir_cupons": True,
    }
    esperado = ntnf.taxas_zero(**parametros)

    resultado = ntnf.taxas_zero(
        **{
            **parametros,
            "vencimentos_ltn": ["01-01-2027", "01-01-2028"],
            "taxas_ltn": [0.50, 0.11],
            "vencimentos_ntnf": ["01-01-2027", "01-01-2029"],
            "taxas_ntnf": [0.50, 0.12],
        }
    )

    assert_frame_equal(resultado, esperado)


def test_taxas_zero_retorna_vazio_sem_vertices_futuros() -> None:
    resultado = ntnf.taxas_zero(
        data_liquidacao="05-01-2027",
        vencimentos_ltn=["01-01-2027"],
        taxas_ltn=[0.11],
        vencimentos_ntnf=["01-01-2027"],
        taxas_ntnf=[0.12],
    )

    assert resultado.is_empty()
    assert resultado.schema == {
        "data_vencimento": pl.Date,
        "dias_uteis": pl.Int64,
        "taxa_zero": pl.Float64,
    }


def test_pu_trunca_taxa_percentual_excedente() -> None:
    assert ntnf.pu("21-05-2008", "01-01-2014", "13.6600009%") == Decimal("903.075616")


def test_pu_na_fronteira_do_arredondamento_reproduz_excel() -> None:
    # O último VP fica a 3e-13 de um empate na 9ª casa. Conferido no Excel.
    assert ntnf.pu("05-07-2024", "01-01-2035", "5.209040%") == Decimal("1374.617923")


def test_pu_na_fronteira_do_truncamento_reproduz_anbima() -> None:
    # PU publicado pela ANBIMA. A soma dos VPs arredondados em 9 casas dá
    # 802.770077000; sem arredondar cada VP, daria 802.7700769996 e o PU perderia
    # uma unidade na 6ª casa.
    assert ntnf.pu("12-11-2026", "01-01-2035", "15.4235%") == Decimal("802.770077")


def test_premio_limpo_e_nan_alem_do_ultimo_vertice_di() -> None:
    """Sem extrapolação da curva DI, pagamento além do último vértice gera NaN."""
    premio = ntnf.premio_limpo(
        data_liquidacao="23-08-2024",
        data_vencimento="01-01-2035",
        taxa_ntnf=0.116586,
        vencimentos_di=["2025-01-01", "2030-01-01"],
        taxas_di=[0.10823, 0.11594],
    )

    assert math.isnan(premio)


def test_taxas_zero_com_pagamento_unico_apos_ultima_ltn() -> None:
    """Vértice sem cupons anteriores após a última LTN usa a TIR como taxa zero."""
    curva = ntnf.taxas_zero(
        data_liquidacao="03-09-2024",
        vencimentos_ltn=["2024-10-01"],
        taxas_ltn=[0.105],
        vencimentos_ntnf=["2025-01-01", "2027-01-01"],
        taxas_ntnf=[0.108, 0.119],
        incluir_cupons=True,
    )

    assert curva["taxa_zero"].is_finite().all()
    assert curva["taxa_zero"][0] == pytest.approx(0.108)

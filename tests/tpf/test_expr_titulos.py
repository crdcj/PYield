import math
from decimal import Decimal

import polars as pl
import pytest

from pyield import du, lft, ltn, ntnb, ntnb1, ntnbp, ntnc, ntnf


@pytest.mark.parametrize("nome", ["rentabilidade", "premio_limpo"])
def test_ntnf_expr_preserva_linhas_apos_falha_do_solver(monkeypatch, nome):
    escalar = getattr(ntnf, nome)
    expressao = getattr(ntnf, f"{nome}_expr")
    parametros = {
        "data_liquidacao": "26-03-2025",
        "vencimentos_di": ["01-01-2030", "01-01-2035"],
        "taxas_di": [0.11594, 0.11531],
    }
    esperado = escalar(**parametros, data_vencimento="01-01-2035", taxa_ntnf=0.151375)
    resolver = ntnf._solver.encontrar_raiz
    chamadas = 0

    def resolver_com_falha(func, intervalo=None):
        nonlocal chamadas
        chamadas += 1
        if chamadas == 2:  # noqa: PLR2004
            return float("nan")
        return resolver(func, intervalo=intervalo)

    monkeypatch.setattr(ntnf._solver, "encontrar_raiz", resolver_com_falha)
    resultado = pl.DataFrame(
        {"vencimento": ["01-01-2035"] * 3, "taxa": [0.151375] * 3}
    ).select(
        resultado=expressao(
            **parametros, data_vencimento="vencimento", taxa_ntnf="taxa"
        )
    )["resultado"]

    assert resultado.dtype == pl.Float64
    assert resultado[0] == pytest.approx(esperado)
    assert math.isnan(resultado[1])
    assert resultado[2] == pytest.approx(esperado)


@pytest.mark.parametrize("nome", ["rentabilidade_expr", "premio_limpo_expr"])
def test_ntnf_expr_propaga_erro_de_entrada(nome):
    with pytest.raises(ValueError, match="Data inválida"):
        pl.DataFrame({"vencimento": ["data inválida"], "taxa": [0.15]}).select(
            getattr(ntnf, nome)(
                data_liquidacao="26-03-2025",
                data_vencimento="vencimento",
                taxa_ntnf="taxa",
                vencimentos_di=["01-01-2030", "01-01-2035"],
                taxas_di=[0.11594, 0.11531],
            )
        )


def test_lft_rentabilidade_expr_bate_com_calculo_escalar():
    taxa_lft = 0.001124
    taxa_di = 0.13967670224373396

    resultado = pl.DataFrame(
        {
            "taxa_lft": [taxa_lft],
            "taxa_di": [taxa_di],
        }
    ).select(
        rentabilidade=lft.rentabilidade_expr("taxa_lft", "taxa_di"),
    )

    assert resultado["rentabilidade"][0] == pytest.approx(
        lft.rentabilidade(taxa_lft, taxa_di)
    )


def test_ltn_exprs_batem_com_calculos_escalares():
    data_liquidacao = "26-03-2025"
    data_vencimento = "01-01-2032"
    taxa = 0.150970

    resultado = pl.DataFrame(
        {
            "data_liquidacao": [data_liquidacao],
            "data_vencimento": [data_vencimento],
            "taxa": [taxa],
            "taxa_di": [0.149],
        }
    ).select(
        duration=ltn.duration_expr("data_liquidacao", "data_vencimento"),
        rentabilidade=ltn.rentabilidade_expr("taxa", "taxa_di"),
        dv01=ltn.dv01_expr("data_liquidacao", "data_vencimento", "taxa"),
    )

    assert resultado["duration"][0] == pytest.approx(
        du.contar(data_liquidacao, data_vencimento) / 252
    )
    assert resultado["dv01"][0] == pytest.approx(
        ltn.dv01(data_liquidacao, data_vencimento, taxa)
    )
    assert resultado["rentabilidade"][0] == pytest.approx(
        ltn.rentabilidade(taxa, 0.149)
    )


def test_ntnf_exprs_batem_com_calculos_escalares():
    data_liquidacao = "26-03-2025"
    data_vencimento = "01-01-2035"
    taxa = 0.151375
    pu = ntnf.pu(data_liquidacao, data_vencimento, taxa)

    resultado = pl.DataFrame(
        {
            "data_liquidacao": [data_liquidacao],
            "data_vencimento": [data_vencimento],
            "taxa": [taxa],
            "pu": [pu],
        }
    ).select(
        duration=ntnf.duration_expr("data_liquidacao", "data_vencimento", "taxa"),
        rentabilidade=ntnf.rentabilidade_expr(
            data_liquidacao=data_liquidacao,
            data_vencimento="data_vencimento",
            taxa_ntnf="taxa",
            vencimentos_di=[
                "2025-01-01",
                "2030-01-01",
                "2035-01-01",
            ],
            taxas_di=[0.10823, 0.11594, 0.11531],
        ),
        premio_limpo=ntnf.premio_limpo_expr(
            data_liquidacao=data_liquidacao,
            data_vencimento="data_vencimento",
            taxa_ntnf="taxa",
            vencimentos_di=[
                "2025-01-01",
                "2030-01-01",
                "2035-01-01",
            ],
            taxas_di=[0.10823, 0.11594, 0.11531],
        ),
        dv01=ntnf.dv01_expr("data_liquidacao", "data_vencimento", "taxa"),
    )

    assert resultado["duration"][0] == pytest.approx(
        ntnf.duration(data_liquidacao, data_vencimento, taxa)
    )
    assert resultado["dv01"][0] == pytest.approx(
        ntnf.dv01(data_liquidacao, data_vencimento, taxa)
    )
    assert resultado["rentabilidade"][0] == pytest.approx(
        ntnf.rentabilidade(
            data_liquidacao=data_liquidacao,
            data_vencimento=data_vencimento,
            taxa_ntnf=taxa,
            vencimentos_di=["2025-01-01", "2030-01-01", "2035-01-01"],
            taxas_di=[0.10823, 0.11594, 0.11531],
        )
    )
    assert resultado["premio_limpo"][0] == pytest.approx(
        ntnf.premio_limpo(
            data_liquidacao=data_liquidacao,
            data_vencimento=data_vencimento,
            taxa_ntnf=taxa,
            vencimentos_di=["2025-01-01", "2030-01-01", "2035-01-01"],
            taxas_di=[0.10823, 0.11594, 0.11531],
        )
    )


def test_ntnb_exprs_batem_com_calculos_escalares():
    data_liquidacao = "26-03-2025"
    data_vencimento = "15-08-2060"
    taxa = 0.074358
    vna = 4470.979474
    pu = ntnb.pu(vna, ntnb.cotacao(data_liquidacao, data_vencimento, taxa))

    resultado = pl.DataFrame(
        {
            "data_liquidacao": [data_liquidacao],
            "data_vencimento": [data_vencimento],
            "taxa": [taxa],
            "pu": [pu],
        }
    ).select(
        duration=ntnb.duration_expr("data_liquidacao", "data_vencimento", "taxa"),
        dv01=ntnb.dv01_expr("data_liquidacao", "data_vencimento", "taxa", "pu"),
    )

    assert resultado["duration"][0] == pytest.approx(
        ntnb.duration(data_liquidacao, data_vencimento, taxa)
    )
    assert resultado["dv01"][0] == pytest.approx(
        ntnb.dv01(data_liquidacao, data_vencimento, taxa, pu)
    )


def test_ntnc_exprs_batem_com_calculos_escalares():
    data_liquidacao = "21-03-2025"
    data_vencimento = "01-01-2031"
    taxa = 0.067626
    vna = 6598.913723
    pu = ntnc.pu(vna, ntnc.cotacao(data_liquidacao, data_vencimento, taxa))

    resultado = pl.DataFrame(
        {
            "data_liquidacao": [data_liquidacao],
            "data_vencimento": [data_vencimento],
            "taxa": [taxa],
            "pu": [pu],
        }
    ).select(
        duration=ntnc.duration_expr("data_liquidacao", "data_vencimento", "taxa"),
        dv01=ntnc.dv01_expr("data_liquidacao", "data_vencimento", "taxa", "pu"),
    )

    assert resultado["duration"][0] == pytest.approx(
        ntnc.duration(data_liquidacao, data_vencimento, taxa)
    )
    assert resultado["dv01"][0] == pytest.approx(
        ntnc.dv01(data_liquidacao, data_vencimento, taxa, pu)
    )


R_MAIS = ntnb1.NomeComercial.RENDA_MAIS
FUNCOES_COM_TAXA = [
    lambda taxa: ntnb.duration("05-09-2024", "15-08-2040", taxa),
    lambda taxa: ntnc.duration("21-03-2025", "01-01-2031", taxa),
    lambda taxa: ntnf.duration("02-09-2024", "01-01-2035", taxa),
    lambda taxa: ntnb1.duration("23-06-2025", "15-12-2084", taxa, R_MAIS),
    lambda taxa: ntnb1.dv01("23-06-2025", "15-12-2084", taxa, 100.0, R_MAIS),
    lambda taxa: ntnbp.dv01("03-01-2025", "15-05-2035", taxa, 2000.0),
    lambda taxa: ltn.rentabilidade(taxa, Decimal("0.11725")),
    lambda taxa: lft.rentabilidade(taxa, Decimal("0.11725")),
    lambda taxa: ntnf.rentabilidade(
        "23-08-2024", "01-01-2035", taxa, ["2025-01-01", "2035-01-01"], [0.108, 0.115]
    ),
    lambda taxa: ntnf.premio_limpo(
        "23-08-2024", "01-01-2035", taxa, ["2025-01-01", "2035-01-01"], [0.108, 0.115]
    ),
]


@pytest.mark.parametrize("funcao", FUNCOES_COM_TAXA)
def test_taxa_decimal_equivale_a_float_e_a_percentual(funcao):
    """A taxa pode ser float, Decimal ou percentual textual, com o mesmo resultado."""
    esperado = funcao(0.0625)

    assert math.isfinite(esperado)
    assert funcao(Decimal("0.0625")) == esperado
    assert funcao("6.25%") == esperado


FUNCOES_COM_DESCONTO = [
    lambda taxa: ltn.dv01("26-03-2025", "01-01-2032", taxa),
    lambda taxa: ntnf.duration("02-09-2024", "01-01-2035", taxa),
    lambda taxa: ntnf.dv01("02-09-2024", "01-01-2035", taxa),
    lambda taxa: ntnb.duration("05-09-2024", "15-08-2040", taxa),
    lambda taxa: ntnb.dv01("05-09-2024", "15-08-2040", taxa, 4300.0),
    lambda taxa: ntnc.duration("21-03-2025", "01-01-2031", taxa),
    lambda taxa: ntnc.dv01("21-03-2025", "01-01-2031", taxa, 8000.0),
    lambda taxa: ntnb1.duration("23-06-2025", "15-12-2084", taxa, R_MAIS),
    lambda taxa: ntnb1.dv01("23-06-2025", "15-12-2084", taxa, 100.0, R_MAIS),
    lambda taxa: ntnbp.dv01("03-01-2025", "15-05-2035", taxa, 2000.0),
    lambda taxa: ntnf.premio_limpo(
        "23-08-2024", "01-01-2035", taxa, ["2025-01-01", "2035-01-01"], [0.108, 0.115]
    ),
]


@pytest.mark.parametrize("funcao", FUNCOES_COM_DESCONTO)
@pytest.mark.parametrize("taxa", [-2.0, -1.0, 1e200])
def test_taxa_sem_desconto_finito_retorna_nan(funcao, taxa):
    """Taxa menor ou igual a -1 ou além do alcance do float não tem resultado."""
    assert math.isnan(funcao(taxa))


def test_duration_com_fator_de_desconto_nulo_retorna_nan():
    """Perto de -1 o fator de um prazo longo zera no float."""
    taxa = math.nextafter(-1.0, 0.0)

    assert math.isnan(ntnb.duration("31-05-2024", "15-08-2060", taxa))
    assert math.isnan(ntnb.dv01("31-05-2024", "15-08-2060", taxa, 4300.0))


@pytest.mark.parametrize("taxa", [None, -2.0, -1.0, 1e200])
def test_ltn_dv01_expr_sem_resultado_e_nan_como_no_escalar(taxa):
    liquidacao, vencimento = "26-03-2025", "01-01-2032"
    resultado = pl.DataFrame(
        {
            "data_liquidacao": [liquidacao] * 2,
            "data_vencimento": [vencimento] * 2,
            "taxa": [taxa, 0.15097],
        },
        schema_overrides={"taxa": pl.Float64},
    ).select(dv01=ltn.dv01_expr("data_liquidacao", "data_vencimento", "taxa"))["dv01"]

    assert math.isnan(ltn.dv01(liquidacao, vencimento, taxa))
    assert math.isnan(resultado[0])
    # A linha válida do mesmo DataFrame não é afetada
    assert resultado[1] == pytest.approx(ltn.dv01(liquidacao, vencimento, 0.15097))


def test_expr_isola_taxa_fora_do_alcance_do_float():
    """A taxa absurda resulta em NaN só na sua linha."""
    liquidacao, vencimento = "02-09-2024", "01-01-2035"
    resultado = pl.DataFrame(
        {
            "data_liquidacao": [liquidacao] * 2,
            "data_vencimento": [vencimento] * 2,
            "taxa": [1e200, 0.12],
        }
    ).select(
        duration=ntnf.duration_expr("data_liquidacao", "data_vencimento", "taxa"),
        dv01=ntnf.dv01_expr("data_liquidacao", "data_vencimento", "taxa"),
    )

    assert math.isnan(resultado["duration"][0])
    assert math.isnan(resultado["dv01"][0])
    assert resultado["duration"][1] == ntnf.duration(liquidacao, vencimento, 0.12)
    assert resultado["dv01"][1] == ntnf.dv01(liquidacao, vencimento, 0.12)


@pytest.mark.parametrize("modulo", [ltn, lft])
@pytest.mark.parametrize(
    ("taxa", "taxa_di"),
    [(0.1, 0.0), (-0.05, 0.0), (0.0, 0.0), (-2.0, 0.1), (0.1, -2.0), (-1.0, 0.1)],
)
def test_rentabilidade_indefinida_e_nan_no_escalar_e_na_expressao(
    modulo, taxa, taxa_di
):
    """DI zero ou taxa menor ou igual a -1 não definem a razão sobre o DI."""
    df = pl.DataFrame({"taxa": [taxa, 0.118746], "taxa_di": [taxa_di, 0.11725]})
    expressao = df.select(r=modulo.rentabilidade_expr("taxa", "taxa_di"))["r"]

    assert math.isnan(modulo.rentabilidade(taxa, taxa_di))
    assert math.isnan(expressao[0])
    # A linha válida do mesmo DataFrame não é afetada
    assert expressao[1] == modulo.rentabilidade(0.118746, 0.11725)


@pytest.mark.parametrize("taxa_ntnf", [0.1, -0.05, 0.0, -2.0])
def test_rentabilidade_ntnf_indefinida_e_nan(taxa_ntnf):
    vencimentos_di = ["2025-01-01", "2035-01-01"]
    taxas_di = [0.0, 0.0] if taxa_ntnf > -1 else [0.108, 0.115]

    resultado = ntnf.rentabilidade(
        "23-08-2024", "01-01-2035", taxa_ntnf, vencimentos_di, taxas_di
    )

    assert math.isnan(resultado)


def test_rentabilidade_expr_preserva_nulo():
    df = pl.DataFrame({"taxa": [None, 0.1], "taxa_di": [0.11, None]})

    for modulo in (ltn, lft):
        expressao = df.select(r=modulo.rentabilidade_expr("taxa", "taxa_di"))["r"]
        assert expressao.to_list() == [None, None]

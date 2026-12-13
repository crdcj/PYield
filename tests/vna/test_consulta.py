import datetime as dt
from decimal import Decimal, localcontext

import polars as pl
import pytest

import pyield as yd
from pyield.tpf.titulos import _lft_vna as lft  # noqa: PLC2701
from pyield.tpf.titulos import _ntnb_vna as ntnb  # noqa: PLC2701
from pyield.tpf.titulos import _ntnc_vna as ntnc  # noqa: PLC2701

VNA = {"NTN-B": yd.ntnb.vna, "NTN-C": yd.ntnc.vna}


@pytest.fixture
def series(monkeypatch):
    datas = [dt.date(2026, 2, 1), dt.date(2026, 1, 1)]
    monkeypatch.setattr(
        ntnb,
        "_vnas",
        lambda: pl.DataFrame(
            {
                "data": datas,
                "vna": pl.Series(
                    "vna",
                    [Decimal("110.000000"), Decimal("100.000000")],
                    dtype=pl.Decimal(precision=18, scale=6),
                ),
            }
        ),
    )
    monkeypatch.setattr(
        ntnc,
        "_vnas",
        lambda: pl.DataFrame(
            {
                "data": [*datas, datas[1]],
                "vna": pl.Series(
                    "vna",
                    [
                        Decimal("220.000000"),
                        Decimal("200.000000"),
                        Decimal("300.000000"),
                    ],
                    dtype=pl.Decimal(precision=18, scale=6),
                ),
                "anos_vencimento": [[2031], [2031], [2006]],
            }
        ),
    )
    monkeypatch.setattr(
        ntnc._igpm,
        "indice_serie",
        lambda inicio, fim: pl.DataFrame(
            {
                "competencia": [dt.date(2025, 12, 1), dt.date(2026, 1, 1)],
                "indice": [1184.998, 1189.820],
            }
        ),
    )


@pytest.mark.usefixtures("series")
def test_historico_e_ultimo_por_serie():
    assert yd.ntnb.vna.historico()["vna"].to_list() == [
        Decimal("100.000000"),
        Decimal("110.000000"),
    ]
    assert yd.ntnb.vna.historico()["vna"].dtype == pl.Decimal(precision=18, scale=6)
    assert yd.ntnb.vna.ultimo().row(0) == (
        dt.date(2026, 2, 1),
        Decimal("110.000000"),
    )
    assert yd.ntnc.vna.ultimo()["vna"].to_list() == [
        Decimal("300.000000"),
        Decimal("220.000000"),
    ]
    filtrado = yd.ntnc.vna.ultimo("01-01-2031")
    assert filtrado["vna"].to_list() == [220.0]
    vazio = yd.ntnc.vna.ultimo("01-01-2040")
    assert vazio.is_empty()
    assert vazio.schema == yd.ntnc.vna.historico().schema


@pytest.mark.usefixtures("series")
def test_valor_preserva_consultas_existentes():
    assert yd.ntnb.vna.valor("01-02-2026") == Decimal("110.000000")
    assert yd.ntnc.vna.valor("01-02-2026", "01-01-2031") == Decimal("220.000000")
    assert yd.ntnc.vna.valor("01-02-2026").is_nan()
    assert yd.lft.vna.valor().is_nan()


@pytest.mark.parametrize(
    ("titulo", "data", "base", "inflacao", "esperado"),
    [
        ("NTN-B", "30-06-2026", 4731.856412, "0.45%", Decimal("4742.491138")),
        ("NTN-C", "16-06-2026", 6693.537239, "0.30%", Decimal("6703.570025")),
    ],
)
def test_projecao_independe_da_precisao_externa(titulo, data, base, inflacao, esperado):
    with localcontext(prec=9):
        assert VNA[titulo].projetado(data, base, inflacao) == esperado


def test_projecao_ntnb_aceita_float_e_retorna_decimal():
    resultado = yd.ntnb.vna.projetado("30-06-2026", 4731.856412, 0.0045)

    assert isinstance(resultado, Decimal)
    assert resultado == Decimal("4742.491138")


def test_projecao_ntnc_com_numeros_comuns():
    resultado = yd.ntnc.vna.projetado("16-06-2026", 6693.537239, 0.0030)

    assert resultado == Decimal("6703.570025")


def test_projecao_tambem_aceita_decimal():
    resultado = yd.ntnc.vna.projetado(
        "16-06-2026", Decimal("6693.537239"), Decimal("0.0030")
    )

    assert resultado == Decimal("6703.570025")


def test_projecao_lft_usa_a_mesma_operacao_publica():
    resultado = yd.lft.vna.projetado(
        vna_base=Decimal("19905.773236"),
        selic="13.75%",
    )

    assert resultado == Decimal("19915.952451")


def test_vna_e_subnamespace_de_cada_titulo():
    assert not hasattr(yd, "vna")
    assert yd.ntnb.vna is ntnb
    assert yd.ntnc.vna is ntnc
    assert yd.lft.vna is lft
    assert yd.ntnbp.vna is ntnb
    assert yd.ntnb1.vna is ntnb
    mensais = [
        "calcular_base",
        "contexto",
        "historico",
        "projetado",
        "realizado",
        "ultimo",
        "valor",
        "vigencia",
    ]
    assert dir(yd.ntnb.vna) == mensais
    assert dir(yd.ntnc.vna) == mensais
    assert dir(yd.lft.vna) == ["calcular_base", "projetado", "valor", "vigencia"]
    for modulo in (yd.ntnb, yd.ntnc, yd.lft):
        for nome in ("vnas", "vna_projetado", "vigencia"):
            assert not hasattr(modulo, nome)


@pytest.mark.parametrize("titulo", ["NTN-B", "NTN-C"])
@pytest.mark.parametrize("inflacao", [0.0045, Decimal("0.0045"), "0.45%", "0,45%"])
def test_projecao_formatos_equivalentes(titulo, inflacao):
    assert VNA[titulo].projetado("30-06-2026", 4731.856412, inflacao) == (
        VNA[titulo].projetado("30-06-2026", 4731.856412, Decimal("0.0045"))
    )


@pytest.mark.parametrize("titulo", ["NTN-B", "NTN-C"])
@pytest.mark.parametrize("inflacao", ["0.45", "0,45", "NaN%", "inf%", "abc", "-100%"])
def test_projecao_rejeita_percentual_invalido(titulo, inflacao):
    with pytest.raises(ValueError, match="Taxa textual|inflação"):
        VNA[titulo].projetado("30-06-2026", 4731.856412, inflacao)


@pytest.mark.parametrize("titulo", ["NTN-B", "NTN-C"])
@pytest.mark.parametrize(
    ("inflacao", "taxa_arredondada"),
    [("0.465%", "0.46%"), ("-0.465%", "-0.46%")],
)
def test_projecao_preserva_arredondamento_meio_para_par(
    titulo, inflacao, taxa_arredondada
):
    data = "30-06-2026" if titulo == "NTN-B" else "16-06-2026"
    resultado = VNA[titulo].projetado(data, 1000, inflacao)
    assert resultado == VNA[titulo].projetado(data, 1000, taxa_arredondada)


@pytest.mark.parametrize("titulo", ["NTN-B", "NTN-C"])
def test_vigencia_rejeita_data_em_branco(titulo):
    with pytest.raises(ValueError, match="deve ser informada"):
        VNA[titulo].vigencia("  ")


@pytest.mark.parametrize(
    ("titulo", "data", "base", "anterior", "atual", "esperado"),
    [
        ("NTN-B", "15-07-2026", 4739.424756, 7652.37, 7657.73, "4739.424756"),
        ("NTN-B", "12-08-2026", 4739.424756, 7652.37, 7657.73, "4742.423062"),
        ("NTN-B", "13-08-2026", 4739.424756, 7652.37, 7657.73, "4742.530180"),
        ("NTN-B", "14-08-2026", 4739.424756, 7652.37, 7657.73, "4742.637300"),
        ("NTN-C", "16-12-2025", 6450.107485, 1185.175, 1184.998, "6449.641358"),
        ("NTN-C", "27-11-2026", 6769.735230, 1243.905, 1259.360, "6842.571445"),
    ],
)
def test_realizado_usa_os_numeros_indice(titulo, data, base, anterior, atual, esperado):
    assert VNA[titulo].realizado(data, base, anterior, atual) == Decimal(esperado)
    with localcontext(prec=9):
        assert VNA[titulo].realizado(
            data,
            Decimal(str(base)),
            Decimal(str(anterior)),
            Decimal(str(atual)),
        ) == Decimal(esperado)


def test_realizado_entradas_vazias_e_dominio():
    assert yd.ntnb.vna.realizado(None, 4739.424756, 7652.37, 7657.73).is_nan()
    assert yd.ntnb.vna.realizado("13-08-2026", None, 7652.37, 7657.73).is_nan()
    assert yd.ntnb.vna.realizado("13-08-2026", 4739.424756, None, 7657.73).is_nan()
    with pytest.raises(ValueError, match="VNA-base"):
        yd.ntnb.vna.realizado("13-08-2026", 0, 7652.37, 7657.73)
    with pytest.raises(ValueError, match="índice anterior"):
        yd.ntnb.vna.realizado("13-08-2026", 4739.424756, 0, 7657.73)
    with pytest.raises(ValueError, match="índice atual"):
        yd.ntnb.vna.realizado("13-08-2026", 4739.424756, 7652.37, -1)

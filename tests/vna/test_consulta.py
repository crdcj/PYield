import datetime as dt
from decimal import Decimal, localcontext

import polars as pl
import pytest

import pyield as yd
from pyield.vna import _consulta as consulta  # noqa: PLC2701
from pyield.vna import _ntnb as ntnb  # noqa: PLC2701
from pyield.vna import _ntnc as ntnc  # noqa: PLC2701


@pytest.fixture
def series(monkeypatch):
    datas = [dt.date(2026, 2, 1), dt.date(2026, 1, 1)]
    monkeypatch.setattr(
        ntnb,
        "vnas",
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
        "vnas",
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
    assert yd.vna.historico("NTN-B")["vna"].to_list() == [
        Decimal("100.000000"),
        Decimal("110.000000"),
    ]
    assert yd.vna.historico("NTN-B")["vna"].dtype == pl.Decimal(precision=18, scale=6)
    assert yd.vna.ultimo("NTN-B").row(0) == (
        dt.date(2026, 2, 1),
        Decimal("110.000000"),
    )
    assert yd.vna.ultimo("NTN-C")["vna"].to_list() == [
        Decimal("300.000000"),
        Decimal("220.000000"),
    ]
    filtrado = yd.vna.ultimo("NTN-C", "01-01-2031")
    assert filtrado["vna"].to_list() == [220.0]
    vazio = yd.vna.ultimo("NTN-C", "01-01-2040")
    assert vazio.is_empty()
    assert vazio.schema == yd.vna.historico("NTN-C").schema


@pytest.mark.usefixtures("series")
def test_valor_preserva_consultas_existentes():
    assert yd.vna.valor("NTN-B", "01-02-2026") == Decimal("110.000000")
    assert yd.vna.valor("NTN-C", "01-02-2026", "01-01-2031") == Decimal("220.000000")
    assert yd.vna.valor("NTN-C", "16-01-2026", "01-01-2031") == ntnc.vna(
        "16-01-2026", "01-01-2031"
    )
    assert yd.vna.valor("NTN-C", "01-02-2026").is_nan()
    assert yd.vna.valor("LFT").is_nan()


@pytest.mark.parametrize(
    ("titulo", "data", "base", "inflacao", "esperado"),
    [
        ("NTN-B", "30-06-2026", 4731.856412, "0.45%", Decimal("4742.491138")),
        ("NTN-C", "16-06-2026", 6693.537239, "0.30%", Decimal("6703.570025")),
    ],
)
def test_projecao_independe_da_precisao_externa(titulo, data, base, inflacao, esperado):
    with localcontext(prec=9):
        assert yd.vna.projetado(titulo, data, base, inflacao) == esperado


def test_projecao_ntnb_aceita_float_e_retorna_decimal():
    resultado = yd.vna.projetado("NTN-B", "30-06-2026", 4731.856412, 0.0045)

    assert isinstance(resultado, Decimal)
    assert resultado == Decimal("4742.491138")


def test_projecao_ntnc_com_numeros_comuns():
    resultado = yd.vna.projetado("NTN-C", "16-06-2026", 6693.537239, 0.0030)

    assert resultado == Decimal("6703.570025")


def test_projecao_tambem_aceita_decimal():
    resultado = yd.vna.projetado(
        "NTN-C", "16-06-2026", Decimal("6693.537239"), Decimal("0.0030")
    )

    assert resultado == Decimal("6703.570025")


def test_projecao_lft_usa_a_mesma_operacao_publica():
    resultado = yd.vna.projetado(
        "LFT",
        "21-09-2026",
        Decimal("19905.773236"),
        selic="13.75%",
    )

    assert resultado == Decimal("19915.952496")


def test_projecao_lft_informa_selic_com_nome_explicito():
    with pytest.raises(ValueError, match="selic"):
        yd.vna.projetado("LFT", "21-09-2026", 19905.773236, 0.1375)


@pytest.mark.parametrize("titulo", ["LTN", "invalido"])
def test_operacoes_mensais_rejeitam_titulo_invalido(titulo):
    with pytest.raises(ValueError, match="NTN-B e NTN-C"):
        yd.vna.ultimo(titulo)
    with pytest.raises(ValueError, match="NTN-B e NTN-C"):
        yd.vna.vigencia(titulo, "01-01-2026")
    with pytest.raises(ValueError, match="LFT, NTN-B ou NTN-C"):
        yd.vna.projetado(titulo, "01-01-2026", 1000, "0.45%")


def test_argumentos_incompativeis():
    with pytest.raises(ValueError, match="Título"):
        yd.vna.valor("LTN", "01-01-2026")
    with pytest.raises(ValueError, match="Vencimento"):
        yd.vna.valor("NTN-B", "01-01-2026", "01-01-2031")
    with pytest.raises(ValueError, match="Vencimento"):
        yd.vna.historico("NTN-B", "01-01-2031")


def test_namespace_reexporta_implementacoes():
    for nome in (
        "valor",
        "historico",
        "ultimo",
        "vigencia",
        "projetado",
        "realizado",
    ):
        assert getattr(yd.vna, nome) is getattr(consulta, nome)
    assert not hasattr(yd.vna, "projetado_lft")
    for modulo in (yd.ntnb, yd.ntnc, yd.lft):
        for nome in ("vna", "vnas", "vna_projetado", "vigencia"):
            assert not hasattr(modulo, nome)


@pytest.mark.parametrize("titulo", ["NTN-B", "NTN-C"])
@pytest.mark.parametrize("inflacao", [0.0045, Decimal("0.0045"), "0.45%", "0,45%"])
def test_projecao_formatos_equivalentes(titulo, inflacao):
    assert yd.vna.projetado(titulo, "30-06-2026", 4731.856412, inflacao) == (
        yd.vna.projetado(titulo, "30-06-2026", 4731.856412, Decimal("0.0045"))
    )


@pytest.mark.parametrize("titulo", ["NTN-B", "NTN-C"])
@pytest.mark.parametrize("inflacao", ["0.45", "0,45", "NaN%", "inf%", "abc", "-100%"])
def test_projecao_rejeita_percentual_invalido(titulo, inflacao):
    with pytest.raises(ValueError, match="Taxa textual|inflação"):
        yd.vna.projetado(titulo, "30-06-2026", 4731.856412, inflacao)


@pytest.mark.parametrize("titulo", ["NTN-B", "NTN-C"])
@pytest.mark.parametrize(
    ("inflacao", "taxa_arredondada"),
    [("0.465%", "0.46%"), ("-0.465%", "-0.46%")],
)
def test_projecao_preserva_arredondamento_meio_para_par(
    titulo, inflacao, taxa_arredondada
):
    data = "30-06-2026" if titulo == "NTN-B" else "16-06-2026"
    resultado = yd.vna.projetado(titulo, data, 1000, inflacao)
    assert resultado == yd.vna.projetado(titulo, data, 1000, taxa_arredondada)


@pytest.mark.parametrize("titulo", ["NTN-B", "NTN-C"])
def test_vigencia_rejeita_data_em_branco(titulo):
    with pytest.raises(ValueError, match="deve ser informada"):
        yd.vna.vigencia(titulo, "  ")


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
    assert yd.vna.realizado(titulo, data, base, anterior, atual) == Decimal(esperado)
    with localcontext(prec=9):
        assert yd.vna.realizado(
            titulo,
            data,
            Decimal(str(base)),
            Decimal(str(anterior)),
            Decimal(str(atual)),
        ) == Decimal(esperado)


def test_realizado_entradas_vazias_e_dominio():
    assert yd.vna.realizado("NTN-B", None, 4739.424756, 7652.37, 7657.73).is_nan()
    assert yd.vna.realizado("NTN-B", "13-08-2026", None, 7652.37, 7657.73).is_nan()
    assert yd.vna.realizado("NTN-B", "13-08-2026", 4739.424756, None, 7657.73).is_nan()
    with pytest.raises(ValueError, match="NTN-B e NTN-C"):
        yd.vna.realizado("LFT", "13-08-2026", 4739.424756, 7652.37, 7657.73)
    with pytest.raises(ValueError, match="VNA-base"):
        yd.vna.realizado("NTN-B", "13-08-2026", 0, 7652.37, 7657.73)
    with pytest.raises(ValueError, match="índice anterior"):
        yd.vna.realizado("NTN-B", "13-08-2026", 4739.424756, 0, 7657.73)
    with pytest.raises(ValueError, match="índice atual"):
        yd.vna.realizado("NTN-B", "13-08-2026", 4739.424756, 7652.37, -1)

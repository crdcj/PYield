"""Compara a precificação com uma planilha calculada pelo Excel.

``precificacao_excel.xlsx`` foi calculada e salva pelo Excel 16.0 para Windows e
guarda fórmulas e resultados. Boa parte dos casos foi escolhida na fronteira do
truncamento ou do arredondamento, onde o cálculo em binário dá outro valor.
``vna_excel.xlsx`` faz o mesmo para o VNA, no Excel 16.118.1 para macOS.
"""

from decimal import Decimal
from pathlib import Path

import fastexcel
import pytest

from pyield import lft, ltn, ntnb, ntnc, ntnf
from pyield._internal.numbers import arredondar, truncar  # noqa: PLC2701
from pyield.tpf.titulos import _utils, _vna_ntnb_ntnc  # noqa: PLC2701

DADOS = Path(__file__).parent / "data"
PLANILHA = DADOS / "precificacao_excel.xlsx"
PLANILHA_VNA = DADOS / "vna_excel.xlsx"


def _linhas(aba: str, arquivo: Path = PLANILHA) -> list[tuple]:
    planilha = fastexcel.read_excel(arquivo)
    return planilha.load_sheet(aba, header_row=None).to_polars().rows()


def test_prazo_reproduz_trunc_do_excel():
    """TRUNC(DU/252;14), de 1 a 12.600 dias úteis."""
    linhas = _linhas("prazo")
    assert [_utils.anos_uteis(int(dias)) for dias, _ in linhas] == [
        prazo for _, prazo in linhas
    ]


def test_valor_presente_reproduz_round_do_excel():
    """ROUND(fluxo/(1+taxa)^TRUNC(DU/252;14);casas)."""
    for valor, taxa, dias, casas, _, esperado in _linhas("arred"):
        anos = _utils.anos_uteis(int(dias))
        resultado = _utils.valor_presente_stn(valor, anos, taxa, int(casas))
        assert resultado == esperado, (valor, taxa, dias)


def test_truncar_e_arredondar_reproduzem_excel():
    """ROUND e TRUNC de valores a poucos dígitos binários do ponto de virada."""
    for valor, casas, arredondado, truncado in _linhas("degraus"):
        assert truncar(valor, int(casas)) == truncado, (valor, casas)
        assert arredondar(valor, int(casas)) == arredondado, (valor, casas)


def test_pu_ltn_reproduz_excel():
    """TRUNC(1000/(1+taxa)^TRUNC(DU/252;14);6)."""
    for dias, taxa, esperado in _linhas("ltn"):
        pu = ltn.VALOR_FACE / _utils.fator_desconto(taxa, _utils.anos_uteis(int(dias)))
        assert truncar(pu, 6) == esperado, (dias, taxa)


def test_potencia_reproduz_excel_com_prazo_inteiro():
    """(1+taxa)^TRUNC(DU/252;14), quando o prazo em anos é inteiro."""
    casos = [
        (taxa, _utils.anos_uteis(int(dias)), esperado)
        for taxa, dias, esperado, *_ in _linhas("potencia")
    ]
    casos = [caso for caso in casos if caso[1].is_integer()]
    assert casos
    for taxa, anos, esperado in casos:
        assert _utils.fator_desconto(taxa, anos) == esperado, (taxa, anos)


def test_pu_por_vna_reproduz_excel():
    """TRUNC(VNA*cotação/100;6)."""
    for vna, cotacao, esperado, _ in _linhas("pu_vna"):
        # A planilha guarda float, que pode trazer resíduo após a última casa
        resultado = float(ntnb.pu(vna, cotacao))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), (vna, cotacao)


@pytest.mark.parametrize(
    ("titulo", "funcao"),
    [("NTN-F", ntnf.pu), ("NTN-B", ntnb.cotacao), ("NTN-C", ntnc.cotacao)],
)
def test_preco_com_cupom_reproduz_excel(titulo, funcao):
    """PU da NTN-F e cotação da NTN-B e da NTN-C, com todos os fluxos na planilha."""
    casos = [linha for linha in _linhas("precos") if linha[0] == titulo]
    assert casos
    for _, liquidacao, vencimento, taxa, _, esperado in casos:
        # A planilha guarda float, que pode trazer resíduo após a última casa
        resultado = float(funcao(liquidacao, vencimento, taxa))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), (
            liquidacao,
            vencimento,
            taxa,
        )


def test_vna_projetado_da_lft_reproduz_excel():
    """TRUNC(VNA*ROUND((1+selic)^(1/252);8)^dias;6)."""
    for vna, selic, dias, _, esperado in _linhas("vna_lft", PLANILHA_VNA):
        resultado = float(lft.vna.projetado(vna, selic, int(dias)))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), (vna, selic, dias)


def test_vna_projetado_reproduz_excel():
    """TRUNC(TRUNC(VNA;6)*(1+ROUND(inflação;4))^TRUNC(d/n;14);6)."""
    for vna, inflacao, *dias, esperado in _linhas("vna_projetado", PLANILHA_VNA):
        argumentos = Decimal(str(vna)), Decimal(str(inflacao)), *map(int, dias)
        resultado = float(_vna_ntnb_ntnc.calcular_vna_projetado(*argumentos))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), argumentos


def test_vna_realizado_reproduz_excel():
    """TRUNC(TRUNC(VNA;6)*TRUNC(índice/anterior;16)^TRUNC(d/n;14);6)."""
    for *valores, dias, periodo, esperado in _linhas("vna_realizado", PLANILHA_VNA):
        argumentos = *valores, int(dias), int(periodo)
        resultado = float(_vna_ntnb_ntnc.calcular_vna_realizado(*argumentos))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), argumentos


def test_vna_base_reproduz_excel():
    """TRUNC(1000*TRUNC(índice/índice-base;16);6)."""
    for *valores, esperado in _linhas("vna_base", PLANILHA_VNA):
        resultado = float(_vna_ntnb_ntnc.calcular_base(*valores))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), valores

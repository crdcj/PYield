"""Compara a precificação com uma planilha calculada pelo Excel.

``precificacao_excel.xlsx`` foi calculada e salva pelo Excel 16.0 para Windows e
guarda fórmulas e resultados. Boa parte dos casos foi escolhida na fronteira do
truncamento ou do arredondamento, onde o cálculo em binário dá outro valor.
"""

from pathlib import Path

import fastexcel
import pytest

from pyield import ltn, ntnb, ntnc, ntnf
from pyield._internal.numbers import arredondar, truncar  # noqa: PLC2701
from pyield.tpf.titulos import _utils  # noqa: PLC2701

PLANILHA = Path(__file__).parent / "data" / "precificacao_excel.xlsx"


def _linhas(aba: str) -> list[tuple]:
    planilha = fastexcel.read_excel(PLANILHA)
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

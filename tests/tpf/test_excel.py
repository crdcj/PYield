"""Compara a precificação e o VNA com planilhas calculadas pelo Excel.

``precificacao_excel.xlsx`` foi calculada e salva pelo Excel 16.0 para Windows e
guarda fórmulas e resultados. Boa parte dos casos foi escolhida na fronteira do
truncamento ou do arredondamento, onde o cálculo em binário dá outro valor.
``vna_excel.xlsx`` faz o mesmo para o VNA, no Excel 16.118.1 para macOS.

``precificacao_excel_complemento.xlsx``, também do Excel para Windows, cobre o
prazo em anos inteiro, a LFT, a NTN-B Principal, a NTN-B1 e os cálculos de VNA.
Tem cabeçalho em cada aba e a aba LEIA-ME descreve as fórmulas.
"""

from collections import Counter
from decimal import Decimal
from pathlib import Path

import fastexcel
import pytest

from pyield import lft, ltn, ntnb, ntnb1, ntnbp, ntnc, ntnf
from pyield._internal.numbers import arredondar, truncar  # noqa: PLC2701
from pyield.tpf.titulos import _utils, _vna_ntnb_ntnc  # noqa: PLC2701

DADOS = Path(__file__).parent / "data"
PLANILHA = DADOS / "precificacao_excel.xlsx"
PLANILHA_VNA = DADOS / "vna_excel.xlsx"
COMPLEMENTO = DADOS / "precificacao_excel_complemento.xlsx"
# Fatores (taxa, anos) em que o Excel difere no último dígito binário: ele faz
# cada produto em 80 bits antes de arredondar para o float de 64
POTENCIAS_DIFERENTES = {(0.16880185, 29), (0.1405, 47), (0.11005324, 52)}
NOMES_NTNB1 = {
    "Renda+": ntnb1.NomeComercial.RENDA_MAIS,
    "Educa+": ntnb1.NomeComercial.EDUCA_MAIS,
}
VNA_MENSAL = {"NTN-B": ntnb.vna, "NTN-C": ntnc.vna}


def _linhas(aba: str, arquivo: Path = PLANILHA) -> list[tuple]:
    planilha = fastexcel.read_excel(arquivo)
    return planilha.load_sheet(aba, header_row=None).to_polars().rows()


def _casos(aba: str) -> list[dict]:
    planilha = fastexcel.read_excel(COMPLEMENTO)
    return planilha.load_sheet(aba, header_row=0).to_polars().rows(named=True)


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


def test_pu_por_vna_reproduz_excel_salvo_produto_logo_abaixo_da_sexta_casa():
    """TRUNC(VNA*cotação/100;6), com o produto exato da regra da STN.

    O Excel lê o produto com 15 dígitos e sobe uma unidade na 6ª casa quando ele
    fica logo abaixo dela. Nesses casos, vale o produto exato truncado.
    """
    diferencas = Counter()
    for vna, cotacao, excel, _ in _linhas("pu_vna"):
        # A planilha guarda float, que pode trazer resíduo após a última casa
        diferencas[round(Decimal(excel), 6) - ntnb.pu(vna, cotacao)] += 1
    assert diferencas == {Decimal(0): 380, Decimal("0.000001"): 23}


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


def test_vna_projetado_da_lft_na_fronteira_reproduz_excel():
    """TRUNC(VNA*ROUND((1+selic)^(1/252);8)^dias;6)."""
    for vna, selic, dias, _, esperado in _linhas("vna_lft", PLANILHA_VNA):
        resultado = float(lft.vna.projetado(vna, selic, int(dias)))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), (vna, selic, dias)


def test_vna_projetado_na_fronteira_reproduz_excel():
    """TRUNC(TRUNC(VNA;6)*(1+ROUND(inflação;4))^TRUNC(d/n;14);6)."""
    for vna, inflacao, *dias, esperado in _linhas("vna_projetado", PLANILHA_VNA):
        argumentos = Decimal(str(vna)), Decimal(str(inflacao)), *map(int, dias)
        resultado = float(_vna_ntnb_ntnc.calcular_vna_projetado(*argumentos))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), argumentos


def test_vna_realizado_na_fronteira_reproduz_excel():
    """TRUNC(TRUNC(VNA;6)*TRUNC(índice/anterior;16)^TRUNC(d/n;14);6)."""
    for *valores, dias, periodo, esperado in _linhas("vna_realizado", PLANILHA_VNA):
        argumentos = *valores, int(dias), int(periodo)
        resultado = float(_vna_ntnb_ntnc.calcular_vna_realizado(*argumentos))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), argumentos


def test_vna_base_na_fronteira_reproduz_excel():
    """TRUNC(1000*TRUNC(índice/índice-base;16);6)."""
    for *valores, esperado in _linhas("vna_base", PLANILHA_VNA):
        resultado = float(_vna_ntnb_ntnc.calcular_base(*valores))
        assert resultado == pytest.approx(esperado, abs=1e-9, rel=0), valores


def test_potencia_reproduz_excel_com_prazo_de_1_a_60_anos():
    """(1+taxa)^TRUNC(DU/252;14) com prazo inteiro: igual, salvo três fatores."""
    diferentes = set()
    for caso in _casos("potencia_inteira"):
        anos = _utils.anos_uteis(int(caso["dias_uteis"]))
        fator = _utils.fator_desconto(caso["taxa"], anos)
        assert fator == pytest.approx(caso["excel"], rel=1e-14), caso
        if fator != caso["excel"]:
            diferentes.add((caso["taxa"], int(anos)))
    assert diferentes == POTENCIAS_DIFERENTES


def test_valor_presente_reproduz_excel_com_prazo_inteiro():
    """ROUND do fluxo descontado; em 60 casos, exp e ln arredondam para outro lado."""
    for caso in _casos("arred_inteiro"):
        anos = _utils.anos_uteis(int(caso["dias_uteis"]))
        resultado = _utils.valor_presente_stn(
            caso["valor"], anos, caso["taxa"], int(caso["casas"])
        )
        assert resultado == pytest.approx(caso["excel"], abs=1e-12, rel=0), caso


@pytest.mark.parametrize(
    ("titulo", "funcao"), [("LFT", lft.cotacao), ("NTN-B Principal", ntnbp.cotacao)]
)
def test_cotacao_sem_cupom_reproduz_excel(titulo, funcao):
    """TRUNC(100/(1+taxa)^TRUNC(DU/252;14);4)."""
    casos = [caso for caso in _casos("cotacao") if caso["titulo"] == titulo]
    assert casos
    for caso in casos:
        resultado = funcao(caso["liquidacao"], caso["vencimento"], caso["taxa"])
        assert float(resultado) == pytest.approx(caso["excel"], abs=1e-9, rel=0), caso


def test_cotacao_ntnb1_reproduz_excel():
    """Cotação do Renda+ e do Educa+, com todos os fluxos na planilha."""
    for caso in _casos("precos_ntnb1"):
        resultado = ntnb1.cotacao(
            caso["liquidacao"],
            caso["vencimento"],
            caso["taxa"],
            NOMES_NTNB1[caso["nome_comercial"]],
        )
        assert float(resultado) == pytest.approx(caso["excel"], abs=1e-9, rel=0), caso


def test_vna_base_reproduz_excel():
    """TRUNC(vna_origem*TRUNC(indice_atual/indice_base;16);6), mês a mês."""
    for caso in _casos("vna_base"):
        if caso["titulo"] == "NTN-B":
            resultado = ntnb.vna.calcular_base(caso["indice_atual"])
        else:
            ajustada = caso["titulo"] == "NTN-C 2002 e 2006"
            vencimento = "01-01-2002" if ajustada else "01-01-2031"
            resultado = ntnc.vna.calcular_base(caso["indice_atual"], vencimento)
        assert float(resultado) == pytest.approx(caso["excel"], abs=1e-9, rel=0), caso


def test_vna_realizado_reproduz_excel():
    """VNA dentro da vigência mensal, pelos números-índice."""
    for caso in _casos("vna_realizado"):
        resultado = VNA_MENSAL[caso["titulo"]].realizado(
            caso["data"],
            caso["vna_base"],
            caso["indice_anterior"],
            caso["indice_atual"],
        )
        assert float(resultado) == pytest.approx(caso["excel"], abs=1e-9, rel=0), caso


def test_vna_projetado_reproduz_excel():
    """VNA projetado pela inflação, inclusive com empate na 4ª casa decimal."""
    for caso in _casos("vna_projetado"):
        resultado = VNA_MENSAL[caso["titulo"]].projetado(
            caso["data"], caso["vna_base"], caso["inflacao"]
        )
        assert float(resultado) == pytest.approx(caso["excel"], abs=1e-9, rel=0), caso


def test_vna_lft_reproduz_excel():
    """VNA da LFT projetado pela Selic e calculado pelo fator acumulado."""
    for caso in _casos("vna_lft"):
        resultado = lft.vna.projetado(
            vna_base=caso["vna_base"],
            selic=caso["selic"],
            dias_uteis=int(caso["dias_uteis"]),
        )
        assert float(resultado) == pytest.approx(caso["excel"], abs=1e-9, rel=0), caso
    for caso in _casos("vna_lft_base"):
        resultado = lft.vna.calcular_base(caso["fator_acumulado"])
        assert float(resultado) == pytest.approx(caso["excel"], abs=1e-9, rel=0), caso

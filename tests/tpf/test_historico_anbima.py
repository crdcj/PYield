"""Compara a precificação com os preços publicados pela ANBIMA."""

from collections import defaultdict
from decimal import ROUND_CEILING, Decimal

import pytest

import pyield as yd


@pytest.mark.rede
@pytest.mark.parametrize(
    ("titulo", "funcao"), [("LTN", yd.ltn.pu), ("NTN-F", yd.ntnf.pu)]
)
def test_pu_reproduz_historico_da_anbima(titulo, funcao):
    """A taxa indicativa de cada dia leva ao PU publicado, em todo o histórico."""
    df = yd.tpf.taxas_historicas(titulo=titulo).drop_nulls(["pu", "taxa_indicativa"])
    assert not df.is_empty()
    linhas = df.select("data_referencia", "data_vencimento", "taxa_indicativa", "pu")
    divergentes = [
        (referencia, vencimento, taxa, pu)
        for referencia, vencimento, taxa, pu in linhas.iter_rows()
        if float(funcao(referencia, vencimento, taxa)) != pu
    ]
    assert not divergentes


@pytest.mark.rede
@pytest.mark.parametrize(
    ("titulo", "modulo"), [("LFT", yd.lft), ("NTN-B", yd.ntnb), ("NTN-C", yd.ntnc)]
)
def test_pu_com_vna_reproduz_historico_da_anbima(titulo, modulo):
    """Em cada dia, um mesmo VNA leva as cotações a todos os PUs publicados.

    A base não traz o VNA. Usa-se o menor, com 6 casas, que alcança todos os PUs do
    dia: se ele passar de algum, nenhum outro serve. Dia com um só vencimento não
    testa a cotação.
    """
    df = yd.tpf.taxas_historicas(titulo=titulo).drop_nulls(["pu", "taxa_indicativa"])
    assert not df.is_empty()
    linhas = df.select("data_referencia", "data_vencimento", "taxa_indicativa", "pu")
    dias = defaultdict(list)
    for referencia, vencimento, taxa, pu in linhas.iter_rows():
        cotacao = modulo.cotacao(referencia, vencimento, taxa)
        dias[referencia].append((vencimento, cotacao, Decimal(str(pu))))

    divergentes = []
    for referencia, titulos in dias.items():
        vna = max(pu * 100 / cotacao for _, cotacao, pu in titulos)
        vna = vna.quantize(Decimal("1e-6"), rounding=ROUND_CEILING)
        divergentes += [
            (referencia, vencimento, vna, cotacao, pu)
            for vencimento, cotacao, pu in titulos
            if modulo.pu(vna, cotacao) != pu
        ]
    assert not divergentes

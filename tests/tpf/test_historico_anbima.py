"""Compara a precificação com os preços publicados pela ANBIMA."""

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

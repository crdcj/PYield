import importlib

import pytest

aritmetica = importlib.import_module("pyield.tpf.titulos._aritmetica")
truncar = aritmetica.truncar

# Valores conferidos com TRUNCAR no Excel: o número é lido com 15 dígitos
# significativos antes do corte.
CASOS_EXCEL = [
    (10.04 / 100, 4, 0.1004),
    (-10.04 / 100, 4, -0.1004),
    (0.29, 2, 0.29),
    (1.15, 2, 1.15),
    (8.03, 2, 8.03),
    (0.29 * 100, 0, 29.0),
    (4.35 * 100, 0, 435.0),
    (68 / 252, 14, 0.26984126984127),
    (-68 / 252, 14, -0.26984126984127),
    (257 / 252, 14, 1.01984126984127),
    (2521 / 252, 14, 10.0039682539683),
]


@pytest.mark.parametrize(("valor", "casas", "esperado"), CASOS_EXCEL)
def test_truncar_escalar_reproduz_excel(valor, casas, esperado):
    assert truncar(valor, casas) == esperado

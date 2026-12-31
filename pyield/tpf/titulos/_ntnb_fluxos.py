"""Fluxos de pagamento da NTN-B, compartilhados pela precificação e pelo bootstrap."""

import datetime as dt

from . import _utils

# Valores em base 100; a derivação está na docstring de ``ntnb.py``
VALOR_CUPOM = 2.956301
VALOR_FINAL = 102.956301


def fluxos(
    liquidacao: dt.date, vencimento: dt.date
) -> tuple[list[dt.date], list[float]]:
    """Datas e valores dos pagamentos da NTN-B após a liquidação."""
    return _utils.fluxos_semestrais(liquidacao, vencimento, VALOR_CUPOM, VALOR_FINAL)

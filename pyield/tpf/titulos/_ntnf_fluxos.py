"""Fluxos de pagamento da NTN-F, compartilhados pela precificação e pelo bootstrap."""

import datetime as dt

from . import _utils

# Valores em reais; a derivação está na docstring de ``ntnf.py``
VALOR_CUPOM = 48.80885
VALOR_FINAL = 1048.80885


def fluxos(
    liquidacao: dt.date, vencimento: dt.date
) -> tuple[list[dt.date], list[float]]:
    """Datas e valores dos pagamentos da NTN-F após a liquidação."""
    return _utils.fluxos_semestrais(liquidacao, vencimento, VALOR_CUPOM, VALOR_FINAL)

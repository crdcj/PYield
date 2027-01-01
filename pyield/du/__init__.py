"""Dias úteis e calendário brasileiro.

Expõe contagem, deslocamento, geração e verificação de dias úteis, além das
respectivas expressões Polars.

Os feriados são os da [lista de feriados nacionais publicada pela
ANBIMA](https://www.anbima.com.br/feriados/feriados.asp), referência do mercado
para a contagem de dias úteis. Feriados estaduais e municipais não entram nos
cálculos. O parâmetro ``calendario`` escolhe entre as duas versões da lista:

- ``"atual"``: a lista vigente desde 26/12/2023, com o Dia Nacional de Zumbi e da
  Consciência Negra (20/11) a partir de 2024;
- ``"anterior"``: a lista vigente até então, sem esse feriado;
- ``"auto"``, o padrão: escolhe a versão pela data de cada operação.

As listas acompanham a biblioteca e cobrem de 1990 a 2099. As funções não
consultam a rede.
"""

from pyield.du.core import (
    contar,
    contar_expr,
    deslocar,
    deslocar_expr,
    eh_dia_util,
    eh_dia_util_expr,
    gerar,
    ultimo_dia_util,
)

__all__ = [
    "contar",
    "contar_expr",
    "deslocar",
    "deslocar_expr",
    "eh_dia_util",
    "eh_dia_util_expr",
    "gerar",
    "ultimo_dia_util",
]


def __dir__() -> list[str]:
    return __all__

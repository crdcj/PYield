"""Calendário de divulgação do IPCA publicado pelo IBGE."""

import polars as pl

from pyield.ibge import calendario as _ibge

_PRODUTO_IPCA = 9256


def calendario(ano: int) -> pl.DataFrame:
    """Consulta o calendário oficial de divulgação do IPCA no IBGE.

    Args:
        ano: Ano da competência, inclusive dezembro divulgado no ano seguinte.

    Returns:
        DataFrame ordenado por competência. Sem registros para o ano, retorna
        vazio com o mesmo esquema.

    Output Columns:
        * competencia (Date): Primeiro dia do mês de referência do índice.
        * data_divulgacao (Date): Data de divulgação prevista pelo IBGE.

    Notes:
        Fonte: API de calendário do IBGE, produto 9256. Percorre todas as
        páginas e seleciona divulgações de indicadores. A data prevista não
        comprova que o índice já foi publicado. Não estima datas ausentes.
        Erros de rede e payload inválido são propagados.

    Raises:
        ValueError: Ano inválido, paginação inválida ou datas conflitantes.

    Examples:
        Seleciona a divulgação do IPCA de dezembro do ano atual, prevista
        para o ano seguinte. As datas e a disponibilidade dependem do
        calendário publicado pelo IBGE:

        >>> agenda = yd.ipca.calendario(yd.hoje().year)
        >>> dezembro = agenda.filter(pl.col("competencia").dt.month() == 12)
    """
    return _ibge.consultar(ano, _PRODUTO_IPCA)

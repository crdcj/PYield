"""Calendário de divulgação do IPCA-15 publicado pelo IBGE."""

import polars as pl

from pyield.ibge import calendario as _ibge

_PRODUTO_IPCA15 = 9260


def calendario(ano: int) -> pl.DataFrame:
    """Consulta o calendário oficial de divulgação do IPCA-15 no IBGE.

    Args:
        ano: Ano da competência.

    Returns:
        DataFrame ordenado por competência. Sem registros para o ano, retorna
        vazio com o mesmo esquema.

    Output Columns:
        * competencia (Date): Primeiro dia do mês de referência do índice.
        * data_divulgacao (Date): Data de divulgação prevista pelo IBGE.

    Notes:
        Fonte: API de calendário do IBGE, produto 9260. Percorre todas as
        páginas e seleciona divulgações de indicadores. O IPCA-15 de um mês é
        divulgado no próprio mês. A data prevista não comprova que o índice já
        foi publicado. Não estima datas ausentes. Erros de rede e payload
        inválido são propagados.

        A ANBIMA coleta a projeção do IPCA no dia da divulgação do IPCA-15
        e no dia da divulgação do IPCA fechado. A data deste calendário
        antecipa, portanto, o dia de uma nova coleta; a projeção coletada
        só é retornada por ``yd.ipca.taxa_projetada`` a partir da sua data
        de validade.

    Raises:
        ValueError: Ano inválido, paginação inválida ou datas conflitantes.

    Examples:
        Seleciona a divulgação do IPCA-15 de dezembro do ano atual. As datas e
        a disponibilidade dependem do calendário publicado pelo IBGE:

        >>> agenda = yd.ipca15.calendario(yd.hoje().year)
        >>> dezembro = agenda.filter(pl.col("competencia").dt.month() == 12)
    """
    return _ibge.consultar(ano, _PRODUTO_IPCA15)

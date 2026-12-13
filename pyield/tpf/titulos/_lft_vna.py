"""VNA (Valor Nominal Atualizado) da LFT, corrigido pela taxa Selic.

Disponibiliza ``valor``, ``vigencia``, ``calcular_base`` e ``projetado``.

Exemplo de chamada à API:
    https://www3.bcb.gov.br/novoselic/rest/arquivosDiarios/pub/download/3/20240531APC238

Trecho relevante da resposta (cabeçalho e tabela VNA):
    INDICES DE TITULOS COM REMUNERACAO PELA TAXA SELIC PARA O DIA:03/06/2024
    EMISSAO     VENCIMENTO   DATA BASE    TITULO        INDICE
    03/02/2021  01/09/2024   01/07/2000   210100       14903,011480
    30/03/2022  01/03/2025   01/07/2000   210100       14903,011480
    23/08/2019  01/09/2025   01/07/2000   210100       14903,011480
    28/06/2023  01/03/2026   01/07/2000   210100       14903,011480

A resposta bruta do BCB é uma tabela diária com títulos remunerados pela Selic.
O arquivo gerado em um dia útil informa, no cabeçalho, o dia útil seguinte, em
que os índices passam a valer. A função pública recebe essa data de vigência,
busca o arquivo do dia útil anterior, filtra as LFTs (título 210100), valida a
consistência dos valores e retorna o VNA único.
"""

import datetime as dt
import re
from decimal import ROUND_HALF_UP, Decimal, localcontext
from http import HTTPStatus

import requests

from pyield import du, relogio
from pyield._internal.converters import converter_datas
from pyield._internal.numbers import converter_taxa, para_decimal, truncar_decimal
from pyield._internal.retry import requisitar
from pyield._internal.types import DateLike, any_is_empty

CODIGO_LFT = "210100"
_PRECISAO_CALCULO = 28
_VNA_ORIGINAL = Decimal("1000")  # Base em 01/07/2000.
_URL_CONFERENCIA = "https://www.bcb.gov.br/estabilidadefinanceira/selicbaixar"
_DATA_VIGENCIA = re.compile(r"PARA O DIA:\s*(\d{2}/\d{2}/\d{4})")


def projetado(
    vna_base: float | Decimal,
    selic: float | Decimal | str,
    dias_uteis: int = 1,
) -> Decimal:
    """Projeta o VNA da LFT pela Selic anual informada, em dias úteis.

    Args:
        vna_base: VNA de partida em reais, positivo e finito.
        selic: Taxa Selic anual decimal, em base 252 dias úteis, finita e
            maior que -1. Aceita também percentual explícito, como
            ``"13.65%"`` ou ``"13,65%"``.
        dias_uteis: Quantidade de dias úteis de acruamento a partir do
            VNA-base. Padrão: 1, o dia útil seguinte.

    Returns:
        Decimal: VNA projetado, truncado em seis casas decimais. Retorna
            ``Decimal('NaN')`` para entradas ausentes ou NaN.

    Notes:
        Calcula ``T6(vna_base * A8((1 + selic) ** (1 / 252)) ** dias_uteis)``.
        A taxa anual é convertida no fator diário arredondado em oito casas,
        como faz o Banco Central: ``13,65%`` ao ano corresponde ao fator
        ``1,00050788``, o mesmo ``1 + taxa`` da taxa ao dia de ``0,050788%``
        publicada pela série SGS 11. A taxa anual é a da série SGS 1178,
        retornada por ``yd.selic.over``; ``yd.selic.meta`` serve a cenários.
        Com mais de um dia útil, a taxa é mantida constante. Com zero dias
        úteis, retorna o VNA-base truncado em seis casas.

        O cálculo usa Decimal com 28 dígitos de precisão. Entradas float são
        convertidas pela representação decimal textual. Percentuais explícitos
        são convertidos para decimal sem truncamento. O único arredondamento
        intermediário é o do fator diário.

        Não consulta fontes externas nem escolhe automaticamente uma taxa. A
        SGS 11 não acrescenta informação à taxa anual. O Banco Central acumula
        o fator desde a data-base sem truncar o VNA a cada dia, de modo que a
        projeção a partir de um VNA publicado, já truncado, fica uma unidade
        abaixo do oficial na sexta casa em cerca de metade dos dias úteis,
        nunca acima nem por mais de uma unidade. Para o valor exato, use o
        fator acumulado em ``calcular_base``. O VNA de um dia útil acumula a
        Selic do dia útil anterior. Com a Selic Over do dia do VNA-base já
        divulgada e um dia útil, o resultado reproduz o VNA oficial do dia
        útil seguinte, salvo essa unidade. Taxas ainda não divulgadas, de dias
        úteis futuros ou depois de uma reunião do Copom, são cenários. A taxa
        pode ser negativa, desde que maior que -100%.

    Raises:
        TypeError: Se ``dias_uteis`` não for inteiro.
        ValueError: ``dias_uteis`` negativo, VNA não positivo ou não finito,
            taxa não finita ou menor ou igual a -100%, ou percentual textual
            inválido.

    Examples:
        Projeta o VNA de 21/09/2026 com o VNA de 18/09/2026 e a Selic de
        13,65% ao ano; o resultado é o valor publicado pelo Banco Central:

        >>> yd.lft.vna.projetado(vna_base=19905.773236, selic="13.65%")
        Decimal('19915.882980')

        Mantém a taxa por três dias úteis:

        >>> yd.lft.vna.projetado(vna_base=19905.773236, selic="13.65%", dias_uteis=3)
        Decimal('19936.117874')
    """
    if any_is_empty(vna_base, selic, dias_uteis):
        return Decimal("NaN")
    if isinstance(dias_uteis, bool) or not isinstance(dias_uteis, int):
        raise TypeError("dias_uteis deve ser um número inteiro.")
    if dias_uteis < 0:
        raise ValueError("dias_uteis não pode ser negativo.")
    base = para_decimal(vna_base)
    taxa = para_decimal(converter_taxa(selic))
    if not base.is_finite() or base <= 0:
        raise ValueError("O VNA-base deve ser positivo e finito.")
    if not taxa.is_finite() or taxa <= -1:
        raise ValueError("A taxa anual deve ser finita e maior que -100%.")
    with localcontext(prec=_PRECISAO_CALCULO):
        fator_diario = ((1 + taxa) ** (Decimal(1) / 252)).quantize(
            Decimal("1e-8"), rounding=ROUND_HALF_UP
        )
        return truncar_decimal(base * fator_diario**dias_uteis, 6)


def calcular_base(fator_acumulado: float | Decimal) -> Decimal:
    """Calcula o VNA da LFT desde sua origem: R$ 1.000 em 01/07/2000.

    Recebe o fator Selic já acumulado desde 01/07/2000. Não consulta a rede,
    não recebe datas nem acumula a série diária automaticamente.

    Args:
        fator_acumulado: Fator multiplicativo Selic acumulado desde
            01/07/2000 até a data final exclusiva de vigência. Não é taxa
            diária, taxa anual ou fator de apenas um dia. Aceita float ou
            Decimal.

    Returns:
        Decimal: VNA calculado, truncado em seis casas decimais.

    Notes:
        Calcula ``T6(1000 * A16(fator_acumulado))``: arredonda o fator
        acumulado em dezesseis casas (meio para cima) e trunca o VNA em seis
        casas, com precisão local de 28 dígitos, independentemente do
        contexto Decimal do chamador. Entradas float são convertidas pela
        representação textual. A base de R$ 1.000 em 01/07/2000 é constante
        interna. O fator resulta do produtório dos fatores diários, cada um
        ``A8((1 + selic) ** (1 / 252))``, com a Selic anual da série SGS 1178,
        retornada por ``yd.selic.over``. A série SGS 11 publica o mesmo fator
        como taxa percentual ao dia (``1 + taxa / 100``) e não acrescenta
        informação. Preserve a precisão do produtório; truncar o VNA
        diariamente acumula perda.

        O relatório APC238 gerado pelo BCB em um dia informa o VNA para o
        próximo dia útil. Por exemplo, o arquivo de 31/05/2024 informa o VNA
        válido para 03/06/2024 e inclui a taxa Selic de 31/05/2024. A consulta
        ``valor`` recebe a data de vigência, 03/06/2024 no exemplo, e busca o
        arquivo do dia útil anterior. O resultado é calculado, não consultado
        na publicação do Banco Central; eventuais divergências devem ser
        investigadas.

    References:
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-tpf-stn/
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-letras-notas-stn/

    Raises:
        ValueError: Se o fator acumulado não for positivo e finito.

    Examples:
        Usa o fator acumulado da Selic até 31/05/2024 (inclusive), conferido
        com a série SGS 11, para obter o VNA válido em 03/06/2024:

        >>> fator_acumulado = 14.903011480282196
        >>> calculado = yd.lft.vna.calcular_base(fator_acumulado)
        >>> calculado
        Decimal('14903.011480')
        >>> calculado == yd.lft.vna.valor("03-06-2024")
        True
    """
    fator = para_decimal(fator_acumulado)
    if not fator.is_finite() or fator <= 0:
        raise ValueError("O fator acumulado deve ser positivo e finito.")
    with localcontext(prec=_PRECISAO_CALCULO):
        fator = fator.quantize(Decimal("1e-16"), rounding=ROUND_HALF_UP)
        return truncar_decimal(_VNA_ORIGINAL * fator, 6)


def vigencia(data: DateLike) -> tuple[dt.date, dt.date]:
    """Obtém a vigência do VNA da LFT: de um dia útil ao dia útil seguinte.

    Args:
        data: Data contida na vigência; aceita os formatos de data da biblioteca.

    Returns:
        tuple[date, date]: Início inclusivo e fim exclusivo. O início é o dia
            útil em que o VNA-base vige; o fim é o dia útil seguinte, início
            da próxima vigência.

    Notes:
        A vigência é o período em que um VNA-base vige. O Banco Central
        publica um VNA para cada dia útil, de modo que a vigência dura um dia
        útil. Fim de semana e feriado pertencem à vigência aberta no dia útil
        anterior; neles, ``valor`` já retorna o VNA do dia útil seguinte,
        porque a Selic do dia útil anterior já foi incorporada. Usa o
        calendário de feriados brasileiros de ``yd.du``. Não consulta dados
        externos.

    Raises:
        ValueError: Se a data for nula ou vazia.

    Examples:
        >>> yd.lft.vna.vigencia("14-12-2026")
        (datetime.date(2026, 12, 14), datetime.date(2026, 12, 15))

        A vigência aberta na sexta-feira termina na segunda-feira e contém o
        fim de semana:

        >>> yd.lft.vna.vigencia("11-12-2026")
        (datetime.date(2026, 12, 11), datetime.date(2026, 12, 14))
        >>> yd.lft.vna.vigencia("12-12-2026")
        (datetime.date(2026, 12, 11), datetime.date(2026, 12, 14))
    """
    data = converter_datas(data)
    if data is None:
        raise ValueError("A data da vigência deve ser informada.")
    inicio = du.deslocar(data, 0, ajuste="anterior")
    return inicio, du.deslocar(inicio, 1)


def _baixar_texto(data_arquivo: dt.date) -> str | None:
    """Baixa o arquivo diário do SELIC no site do BCB; nulo se não existir."""
    # Exemplo: https://www3.bcb.gov.br/novoselic/rest/arquivosDiarios/pub/download/3/20240418APC238
    url_base = "https://www3.bcb.gov.br/novoselic/rest/arquivosDiarios/pub/download/3/"
    url_file = f"{data_arquivo.strftime('%Y%m%d')}APC238"
    url = url_base + url_file

    try:
        response = requisitar(requests.get, url, timeout_leitura=5)
    except requests.HTTPError as erro:
        # O BCB responde 400 quando não tem o arquivo da data (medido em 12/2026).
        resposta = erro.response
        if resposta is not None and resposta.status_code == HTTPStatus.BAD_REQUEST:
            return None
        raise
    return response.text


def _parsear_relatorio(texto: str) -> tuple[dt.date, list[Decimal]]:
    """Extrai a data de vigência do cabeçalho e os VNAs das linhas de LFT."""
    cabecalho = _DATA_VIGENCIA.search(texto)
    valores = []
    for linha in texto.splitlines():
        # Colunas: EMISSAO, VENCIMENTO, DATA BASE, TITULO e INDICE. Linhas de
        # cabeçalho ou de títulos sem data-base não têm o código na 4ª posição.
        campos = linha.split()
        if campos[3:4] == [CODIGO_LFT]:
            valores.append(Decimal(campos[-1].replace(",", ".")))
    if cabecalho is None or not valores:
        msg = f"Arquivo do BCB em formato inesperado. Verifique em {_URL_CONFERENCIA}"
        raise ValueError(msg)
    data_vigencia = dt.datetime.strptime(cabecalho[1], "%d/%m/%Y").date()
    return data_vigencia, valores


def _validar_valores(valores: list[Decimal]) -> Decimal:
    """Valida se todos os valores VNA são iguais e retorna o valor único."""
    valor = valores[0]
    if any(valor != v for v in valores):
        msg = f"Valores VNA divergentes. Verifique os dados em {_URL_CONFERENCIA}"
        raise ValueError(msg)
    return valor


def valor(data: DateLike | None = None) -> Decimal:
    """Busca o Valor Nominal Atualizado (VNA) da LFT.

    Fonte: Banco Central do Brasil, arquivo diário do SELIC. A resposta bruta
    contém uma tabela de títulos remunerados pela Selic; esta função filtra as
    LFTs (título 210100), valida que todas as linhas têm o mesmo VNA e retorna
    esse valor único.

    Args:
        data: Data de vigência: o dia em que o VNA vige, como a data de
            liquidação. Em dia não útil, vale o VNA do dia útil seguinte.
            Se omitida ou nula, retorna ``Decimal('NaN')``.

    Returns:
        Decimal: VNA da LFT com seis casas decimais, ou com as oito casas
            publicadas pela fonte nas datas até 09/05/2008. Retorna
            ``Decimal('NaN')`` se a entrada for nula ou vazia, ou se o BCB
            não tiver o arquivo necessário: datas futuras além do próximo dia
            útil, o próximo dia útil enquanto o arquivo do dia não foi
            gerado, datas anteriores ao acervo, que começa em 2004, e
            lacunas do acervo.

    Notes:
        O BCB gera o arquivo na noite de cada dia útil com o VNA válido no dia
        útil seguinte, que acumula a Selic até a data do arquivo, inclusive.
        A função busca o arquivo do dia útil anterior à data consultada: o VNA
        de 03/06/2024 vem do arquivo de 31/05/2024. O VNA de hoje está
        disponível durante todo o dia e o do próximo dia útil, depois da
        geração do arquivo de hoje.

        O cabeçalho do arquivo informa a data de vigência, conferida com a
        data consultada, para que uma divergência entre o calendário de dias
        úteis da biblioteca e o do BCB não retorne o VNA de outro dia.

    Raises:
        ValueError: Se os valores VNA extraídos da fonte forem divergentes, se
            o arquivo vier em formato inesperado ou se a data de vigência
            informada no arquivo for anterior à consultada.
        requests.exceptions.HTTPError: Se a requisição ao BCB falhar por
            motivo diferente da ausência do arquivo.

    Examples:
        >>> import pyield as yd
        >>> yd.lft.vna.valor("03-06-2024")
        Decimal('14903.011480')
    """
    if any_is_empty(data):
        return Decimal("NaN")
    data = converter_datas(data)
    if data is None:
        return Decimal("NaN")
    data_arquivo = du.deslocar(data, -1)
    if data_arquivo > relogio.hoje():
        return Decimal("NaN")

    texto = _baixar_texto(data_arquivo)
    if texto is None:
        return Decimal("NaN")
    data_vigencia, valores = _parsear_relatorio(texto)
    if data_vigencia < data:
        msg = (
            f"O arquivo do BCB de {data_arquivo:%d/%m/%Y} informa o VNA de "
            f"{data_vigencia:%d/%m/%Y}, anterior à data consultada. O calendário de "
            "dias úteis diverge do BCB."
        )
        raise ValueError(msg)
    return _validar_valores(valores)


__all__ = ["calcular_base", "projetado", "valor", "vigencia"]


def __dir__() -> list[str]:
    return __all__

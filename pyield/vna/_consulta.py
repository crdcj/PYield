"""Operações de VNA selecionadas pelo título."""

import datetime as dt
from decimal import ROUND_HALF_UP, Decimal, localcontext
from typing import Literal

import polars as pl

from pyield._internal.converters import converter_datas
from pyield._internal.numbers import para_decimal, truncar_decimal
from pyield._internal.types import DateLike, any_is_empty
from pyield.vna import _calculo, _lft, _ntnb, _ntnc

TipoTitulo = Literal["LFT", "NTN-B", "NTN-C"]


def _modulo_mensal(titulo: TipoTitulo):
    if titulo == "NTN-B":
        return _ntnb
    if titulo == "NTN-C":
        return _ntnc
    raise ValueError("Esta operação aceita apenas NTN-B e NTN-C.")


def calcular_base(
    titulo: TipoTitulo,
    indice_atual: float | Decimal,
    vencimento: DateLike | None = None,
) -> Decimal:
    """Calcula o VNA realizado da LFT, NTN-B ou NTN-C desde sua base original.

    Permite calcular o VNA-base mensal após a divulgação do índice pelo
    IBGE (IPCA) ou pela FGV (IGP-M), mesmo antes da publicação do VNA pelo
    Tesouro Nacional. Não consulta a rede e não calcula pró-rata dentro da
    vigência. As bases históricas são selecionadas internamente pelo título
    e, para NTN-C, pela série de vencimento.
    Para LFT, recebe o fator Selic já acumulado desde 01/07/2000.

    Args:
        titulo: LFT, NTN-B ou NTN-C.
        indice_atual: Número-índice realizado do IPCA (NTN-B) ou IGP-M
            (NTN-C), do mês anterior ao início da nova vigência. Por exemplo,
            julho de 2026 para o VNA de 15/08/2026 da NTN-B ou 01/08/2026 da
            NTN-C.
            Aceita float ou Decimal; não recebe taxa percentual de inflação.
            Para LFT, é o fator multiplicativo Selic acumulado desde
            01/07/2000 até a data final exclusiva de vigência. Não é taxa
            diária, taxa anual ou fator de apenas um dia.
        vencimento: Obrigatório para selecionar a série da NTN-C; aceita
            os formatos de data da biblioteca. A seleção usa o ano de
            vencimento. Deve ser omitido para LFT e NTN-B.

    Returns:
        Decimal: VNA-base calculado, truncado em seis casas decimais. Retorna
            ``Decimal('NaN')`` se não houver série de NTN-C para o vencimento.

    Notes:
        Para NTN-B e NTN-C, conforme a metodologia da STN, calcula
        ``T6(vna_base * T16(indice_atual / indice_base))``. Primeiro trunca
        o fator acumulado em dezesseis casas; depois multiplica pela base
        e trunca o VNA em seis casas. Não arredonda os números-índice nem
        usa a taxa mensal percentual arredondada. O cálculo usa 28 dígitos
        de precisão, independentemente do contexto Decimal do chamador.
        Entradas float são convertidas pela representação textual.

        Para LFT, calcula ``T6(1000 * A16(indice_atual))``: arredonda o
        fator acumulado em dezesseis casas (meio para cima) e trunca o VNA
        em seis casas, com precisão local de 28 dígitos. A base de R$ 1.000
        em 01/07/2000 é constante interna. O fator resulta do produtório
        dos fatores diários, cada um ``A8((1 + selic) ** (1 / 252))``, com a
        Selic anual da série SGS 1178, retornada por ``yd.selic.over``. A
        série SGS 11 publica o mesmo fator como taxa percentual ao dia
        (``1 + taxa / 100``) e não acrescenta informação. Preserve a precisão
        do produtório; truncar o VNA diariamente acumula perda.

        O relatório APC238 gerado pelo BCB em um dia informa o VNA para o
        próximo dia útil. Por exemplo, o arquivo de 31/05/2024 informa o VNA
        válido para 03/06/2024 e inclui a taxa Selic de 31/05/2024. A consulta
        ``yd.vna.valor("LFT", data)`` recebe a data de vigência, 03/06/2024
        no exemplo, e busca o arquivo do dia útil anterior. Esta função não
        recebe datas nem acumula a série diária automaticamente.

        A NTN-B usa R$ 1.000 em 15/07/2000 e IPCA de junho de 2000
        (1614,62). A NTN-C dos vencimentos 2005, 2008, 2011, 2017, 2021 e
        2031 usa R$ 1.000 em 01/07/2000 e IGP-M de junho de 2000 (183,745).
        São constantes internas; o usuário informa apenas o índice final.

        Para NTN-C de 2002/2006, a origem é a emissão de 03/12/1999. A base
        ajustada é ``1000 * (178.099 / 174.939) ** T14(29 / 31)``, mantida
        sem truncamento intermediário, com índice-base de dezembro de 1999
        (178,099). As constantes de IGP-M foram verificadas com a série
        FGV/Ipeadata ``IGP12_IGPM12``. Esse ajuste não é uma projeção mensal.

        Usar o VNA mensal anterior já truncado como base perde precisão e
        pode diferir da série oficial na sexta casa. Encadear esses resultados
        acumula essa perda. Para reconstruir a série, a função mantém a base
        original e seu número-índice fixos. O resultado é calculado, não consultado na
        publicação do Tesouro; eventuais divergências devem ser investigadas.

    References:
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-tpf-stn/
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-letras-notas-stn/
        - https://sidra.ibge.gov.br/tabela/1737

    Raises:
        ValueError: Se o título for inválido, o índice não for positivo e
            finito, o vencimento da NTN-C estiver ausente ou malformado, ou
            houver vencimento informado para LFT ou NTN-B.

    Examples:
        Usa o número-índice do IBGE para calcular a base de 15/08/2026:

        >>> indice_atual = 7657.73  # yd.ipca.indice("01-07-2026")
        >>> calculado = yd.vna.calcular_base("NTN-B", indice_atual)
        >>> calculado
        Decimal('4742.744422')
        >>> calculado == yd.vna.valor("NTN-B", "15-08-2026")
        True

        Calcula a base de 01/10/2026 da NTN-C da série com vencimento em 2031:

        >>> indice_atual = 1225.846  # yd.igpm.indice("01-09-2026")
        >>> calculado = yd.vna.calcular_base(
        ...     "NTN-C", indice_atual, vencimento="01-01-2031"
        ... )
        >>> calculado
        Decimal('6671.452284')
        >>> calculado == yd.vna.valor("NTN-C", "01-10-2026", "01-01-2031")
        True

        Usa o fator acumulado da Selic até 31/05/2024 (inclusive), conferido
        com a série SGS 11, para obter o VNA válido em 03/06/2024:

        >>> fator_acumulado = 14.903011480282196
        >>> calculado = yd.vna.calcular_base("LFT", fator_acumulado)
        >>> calculado
        Decimal('14903.011480')
        >>> calculado == yd.vna.valor("LFT", "03-06-2024")
        True
    """
    if titulo not in {"LFT", "NTN-B", "NTN-C"}:
        raise ValueError("Título deve ser LFT, NTN-B ou NTN-C.")
    if titulo != "NTN-C" and vencimento is not None:
        raise ValueError("Vencimento aplica-se apenas à NTN-C.")
    if titulo == "LFT":
        fator = para_decimal(indice_atual)
        if not fator.is_finite() or fator <= 0:
            raise ValueError("O fator acumulado deve ser positivo e finito.")
        with localcontext(prec=_calculo.PRECISAO_CALCULO):
            fator = fator.quantize(Decimal("1e-16"), rounding=ROUND_HALF_UP)
            return truncar_decimal(_calculo.VNA_ORIGINAL * fator, 6)
    if titulo == "NTN-B":
        return _ntnb.calcular_base(indice_atual)

    data_vencimento = converter_datas(vencimento)
    if data_vencimento is None:
        raise ValueError("Informe o vencimento para selecionar a série da NTN-C.")
    return _ntnc.calcular_base(indice_atual, data_vencimento.year)


def valor(
    titulo: TipoTitulo,
    data: DateLike | None = None,
    vencimento: DateLike | None = None,
) -> Decimal:
    """Consulta o VNA do título na data informada.

    Args:
        titulo: LFT, NTN-B ou NTN-C.
        data: Data de vigência: dia para o qual consultar o VNA. Se nula,
            retorna ``Decimal('NaN')``.
        vencimento: Necessário para selecionar a série da NTN-C. Não se
            aplica aos demais títulos.

    Returns:
        Decimal: VNA com seis casas ou ``Decimal('NaN')`` na ausência de dados,
            conforme o contrato da consulta específica do título.

    Notes:
        Fontes: Banco Central (arquivo diário SELIC) para LFT; Tesouro
        Nacional para NTN-B e NTN-C. Fora do início de cada vigência,
        NTN-B e NTN-C seguem a mesma regra: pró-rata do VNA do início da
        vigência com os números-índice realizados (IPCA do IBGE; IGP-M da
        série 28655 do SGS/BCB), sem depender do VNA do fim da vigência. Depois
        do último VNA-base publicado, o VNA do início da vigência é calculado
        com o número-índice, como em ``calcular_base``. Sem o número-índice
        realizado, retorna NaN.
        Não realiza projeção automática. NTN-C sem vencimento retorna NaN.

        Para LFT, a vigência dura um dia útil: a data é o dia em que o VNA
        vige, como a data de liquidação. A consulta busca o arquivo do dia
        útil anterior, que o BCB gera à noite com o VNA do dia útil
        seguinte. Em dia não útil, vale o VNA do dia útil seguinte. Sem o
        arquivo na fonte, retorna NaN.

    Raises:
        ValueError: Se o título for inválido ou o vencimento for informado
            para um título diferente de NTN-C.

    Examples:
        Consulta um VNA-base mensal publicado da NTN-B:

        >>> yd.vna.valor("NTN-B", "15-12-2025")
        Decimal('4570.078408')

        Dentro da vigência da NTN-C, calcula o pró-rata da série selecionada:

        >>> yd.vna.valor("NTN-C", "16-12-2025", vencimento="01-01-2031")
        Decimal('6449.641358')

        Para LFT, informa a data em que o VNA vige. O VNA de 03/06/2024
        vem do arquivo diário do BCB do dia útil anterior, 31/05/2024:

        >>> yd.vna.valor("LFT", "03-06-2024")
        Decimal('14903.011480')
    """
    if titulo not in {"LFT", "NTN-B", "NTN-C"}:
        raise ValueError("Título deve ser LFT, NTN-B ou NTN-C.")
    if titulo == "NTN-C":
        return _ntnc.vna(data, vencimento)
    if vencimento is not None:
        raise ValueError("Vencimento aplica-se apenas à NTN-C.")
    if titulo == "LFT":
        return _lft.vna(data)
    return _ntnb.vna(data)


def historico(
    titulo: Literal["NTN-B", "NTN-C"],
    vencimento: DateLike | None = None,
) -> pl.DataFrame:
    """Busca os VNAs mensais publicados pelo Tesouro Nacional.

    Args:
        titulo: NTN-B ou NTN-C. Histórico de LFT não está disponível.
        vencimento: Filtro opcional de série para NTN-C. Se omitido, retorna
            todas as séries. Não se aplica à NTN-B.

    Returns:
        DataFrame Polars ordenado por data. Sem série correspondente ao
            vencimento, retorna DataFrame vazio com o mesmo schema.

    Output Columns:
        - data (Date): Início da vigência do VNA-base publicado.
        - anos_vencimento (List[Int64]): Apenas NTN-C; anos da série.
        - vna (Decimal(18, 6)): Valor nominal atualizado publicado.

    Notes:
        Fonte: planilhas de Valor Nominal de NTN-B e NTN-C do Tesouro
        Transparente. Preserva o schema das consultas específicas por título.

    Raises:
        ValueError: Se o título não for NTN-B ou NTN-C, ou se houver filtro
            de vencimento para NTN-B.

    Examples:
        Seleciona dois VNAs-base mensais da NTN-B no histórico publicado:

        >>> referencias = yd.vna.historico("NTN-B")
        >>> referencias.filter(
        ...     pl.col("data").is_between(pl.date(2025, 12, 15), pl.date(2026, 1, 15))
        ... )
        shape: (2, 2)
        ┌────────────┬───────────────┐
        │ data       ┆ vna           │
        │ ---        ┆ ---           │
        │ date       ┆ decimal[18,6] │
        ╞════════════╪═══════════════╡
        │ 2025-12-15 ┆ 4570.078408   │
        │ 2026-01-15 ┆ 4585.159356   │
        └────────────┴───────────────┘

        Para NTN-C, filtra o vencimento antes de interpolar para manter
        apenas uma série de VNA:

        >>> referencias = yd.vna.historico("NTN-C", vencimento="01-01-2031")
        >>> yd.vna.calcular_vna(referencias, "16-12-2025")
        Decimal('6449.641358')
    """
    modulo = _modulo_mensal(titulo)
    if vencimento is not None and titulo != "NTN-C":
        raise ValueError("Vencimento aplica-se apenas à NTN-C.")
    data_vencimento = converter_datas(vencimento)
    df = modulo.vnas()
    if data_vencimento is not None:
        df = df.filter(pl.col("anos_vencimento").list.contains(data_vencimento.year))
    return df.sort("data", maintain_order=True)


def ultimo(
    titulo: Literal["NTN-B", "NTN-C"],
    vencimento: DateLike | None = None,
) -> pl.DataFrame:
    """Busca o último VNA-base publicado de cada série de VNA.

    Args:
        titulo: NTN-B ou NTN-C. Última publicação de LFT não está disponível.
        vencimento: Filtro opcional da NTN-C. Sem filtro, retorna o último
            VNA-base de cada série. Não se aplica à NTN-B.

    Returns:
        DataFrame Polars com data e valor da última publicação de cada série.
            Retorna vazio quando o histórico consultado estiver vazio.

    Output Columns:
        - data (Date): Início da vigência do último VNA-base da série.
        - anos_vencimento (List[Int64]): Apenas NTN-C; anos da série.
        - vna (Decimal(18, 6)): VNA-base publicado para essa data.

    Notes:
        Fonte: históricos do Tesouro Nacional obtidos por ``historico``.
        O resultado é publicado, sem projeção até a data atual. Preserva
        as colunas e os tipos do histórico.

    Examples:
        Extrai a data e o valor do último VNA-base da NTN-B. Os valores
        dependem da publicação mais recente do Tesouro Nacional:

        >>> referencia = yd.vna.ultimo("NTN-B")
        >>> data_publicada = referencia.item(0, "data")
        >>> vna_publicado = referencia.item(0, "vna")

        Para NTN-C, seleciona uma série pelo vencimento. Sem esse filtro,
        o resultado pode conter mais de uma linha:

        >>> referencia = yd.vna.ultimo("NTN-C", vencimento="01-01-2031")
    """
    df = historico(titulo, vencimento)
    if titulo == "NTN-C":
        return df.unique(subset="anos_vencimento", keep="last", maintain_order=True)
    return df.tail(1)


def vigencia(titulo: TipoTitulo, data: DateLike) -> tuple[dt.date, dt.date]:
    """Obtém a vigência do VNA que contém a data, sem acesso à rede.

    Args:
        titulo: LFT, NTN-B ou NTN-C.
        data: Data contida na vigência.

    Returns:
        tuple[date, date]: Início inclusivo e fim exclusivo; o fim é o início
            da próxima vigência. NTN-B usa dia 15 a dia 15 e NTN-C usa primeiro
            dia a primeiro dia, sem ajuste útil. LFT usa um dia útil ao dia útil
            seguinte.

    Notes:
        A vigência é o período em que um VNA-base vige: mensal na NTN-B e na
        NTN-C, conforme os calendários de atualização do Tesouro Nacional, e
        de um dia útil na LFT, cujo VNA o Banco Central publica a cada dia
        útil. As regras estão nas funções específicas de cada título.

    Raises:
        ValueError: Se o título não for LFT, NTN-B ou NTN-C ou a data for
            inválida.

    Examples:
        A NTN-B muda de vigência no dia 15, inclusive quando não é dia útil:

        >>> yd.vna.vigencia("NTN-B", "14-07-2026")
        (datetime.date(2026, 6, 15), datetime.date(2026, 7, 15))
        >>> yd.vna.vigencia("NTN-B", "15-07-2026")
        (datetime.date(2026, 7, 15), datetime.date(2026, 8, 15))

        A NTN-C muda no primeiro dia do mês:

        >>> yd.vna.vigencia("NTN-C", "15-07-2026")
        (datetime.date(2026, 7, 1), datetime.date(2026, 8, 1))

        A LFT muda de vigência a cada dia útil; a de sexta-feira termina na
        segunda-feira:

        >>> yd.vna.vigencia("LFT", "14-12-2026")
        (datetime.date(2026, 12, 14), datetime.date(2026, 12, 15))
        >>> yd.vna.vigencia("LFT", "11-12-2026")
        (datetime.date(2026, 12, 11), datetime.date(2026, 12, 14))
    """
    if titulo not in {"LFT", "NTN-B", "NTN-C"}:
        raise ValueError("Título deve ser LFT, NTN-B ou NTN-C.")
    if titulo == "LFT":
        return _lft.vigencia(data)
    return _modulo_mensal(titulo).vigencia(data)


def projetado(
    titulo: TipoTitulo,
    data: DateLike | None = None,
    vna_base: float | Decimal | None = None,
    inflacao: float | Decimal | str | None = None,
    *,
    selic: float | Decimal | str | None = None,
    dias_uteis: int = 1,
) -> Decimal:
    """Projeta o VNA do título conforme sua metodologia.

    Args:
        titulo: LFT, NTN-B ou NTN-C.
        data: Data para a qual projetar o VNA da NTN-B ou da NTN-C. Não se
            aplica à LFT, cuja projeção avança ``dias_uteis``.
        vna_base: VNA-base da projeção: o do início da vigência que contém a
            data, para NTN-B e NTN-C, ou o VNA de partida, para LFT.
        inflacao: Para NTN-B e NTN-C, variação mensal decimal; ``0.0045``
            representa 0,45%. Aceita também percentual explícito, como
            ``"0.45%"`` ou ``"0,45%"``. Para LFT, informe a taxa anual
            em ``selic``.
        selic: Obrigatória apenas para LFT: taxa Selic anual, em base 252
            dias úteis. Aceita taxa decimal ou percentual explícito, como
            ``"13.65%"``. É a taxa da série SGS 1178, retornada por
            ``yd.selic.over``; ``yd.selic.meta`` serve a cenários. Para NTN-B
            e NTN-C, deve ser omitida.
        dias_uteis: Apenas para LFT: quantidade de dias úteis de acruamento a
            partir do VNA-base. Padrão: 1, o dia útil seguinte.

    Returns:
        Decimal: VNA projetado com seis casas; NaN para entradas nulas.

    Notes:
        Entradas numéricas são convertidas para Decimal pela representação
        textual; percentuais explícitos são convertidos para a unidade decimal
        sem arredondamento antes da aplicação das regras do cálculo.
        NTN-B e NTN-C seguem a metodologia STN: base truncada em seis casas,
        inflação percentual arredondada em duas casas (quatro na unidade
        decimal) e expoente em dias corridos truncado em catorze.

        LFT calcula ``T6(vna_base * A8((1 + selic) ** (1 / 252)) ** dias_uteis)``:
        converte a taxa anual no fator diário arredondado em oito casas, como
        faz o Banco Central, e o aplica a cada dia útil. Esse fator é o mesmo
        ``1 + taxa`` da taxa ao dia publicada pelo SGS 11: ``13,65%`` ao ano
        corresponde a ``0,050788%`` ao dia e ao fator ``1,00050788``. A SGS 11
        não acrescenta informação à taxa anual. Com mais de um dia útil, a
        taxa é mantida constante. O Banco Central acumula o fator desde a
        data-base sem truncar o VNA a cada dia; por isso, a projeção a partir
        de um VNA publicado, já truncado, fica uma unidade abaixo do oficial
        na sexta casa em cerca de metade dos dias úteis, nunca acima nem por
        mais de uma unidade. Para o valor exato, use o fator acumulado em
        ``calcular_base``.

        O VNA de um dia útil acumula a Selic do dia útil anterior. Com a
        Selic Over do dia do VNA-base já divulgada e ``dias_uteis=1``, o
        resultado reproduz o VNA oficial do dia útil seguinte, salvo essa
        unidade. Taxas ainda não divulgadas, de dias úteis futuros ou depois
        de uma reunião do Copom, são cenários. A função não busca a taxa
        automaticamente nem faz projeções externas.

    Raises:
        TypeError: Se ``dias_uteis`` não for inteiro.
        ValueError: Se o título for inválido, a taxa for informada para o
            título errado, a data for informada para LFT, ``dias_uteis`` for
            informado para NTN-B ou NTN-C ou for negativo, ou houver violação
            dos limites da metodologia específica, ou percentual textual
            inválido.

    Examples:
        >>> import pyield as yd
        >>> yd.vna.projetado("NTN-B", "30-06-2026", 4731.856412, "0.45%")
        Decimal('4742.491138')

        Projeta o VNA da LFT de 21/09/2026 com o VNA de 18/09/2026 e a Selic
        de 13,65% ao ano; o resultado é o valor publicado pelo Banco Central:

        >>> yd.vna.projetado("LFT", vna_base=19905.773236, selic="13.65%")
        Decimal('19915.882980')

        Projeta a NTN-C a partir da base de 01/12/2025 da série de 2031,
        em um cenário de inflação mensal de 0,45%. A taxa é uma hipótese
        explícita, não a inflação realizada desse mês:

        >>> yd.vna.projetado("NTN-C", "16-12-2025", 6450.107485, "0,45%")
        Decimal('6464.135801')
    """
    if titulo not in {"LFT", "NTN-B", "NTN-C"}:
        raise ValueError("Título deve ser LFT, NTN-B ou NTN-C.")
    if titulo == "LFT":
        if inflacao is not None:
            raise ValueError("Use selic para a projeção da LFT.")
        if data is not None:
            raise ValueError(
                "A projeção da LFT não recebe data: informe vna_base, selic e "
                "dias_uteis."
            )
        if vna_base is None or selic is None:
            return Decimal("NaN")
        return _lft.vna_projetado(vna_base, selic, dias_uteis)
    if selic is not None:
        raise ValueError("selic aplica-se apenas à projeção da LFT.")
    if dias_uteis != 1:
        raise ValueError("dias_uteis aplica-se apenas à projeção da LFT.")
    if data is None or vna_base is None or inflacao is None:
        return Decimal("NaN")
    return _modulo_mensal(titulo).vna_projetado(data, vna_base, inflacao)


def realizado(
    titulo: Literal["NTN-B", "NTN-C"],
    data: DateLike,
    vna_base: float | Decimal,
    indice_anterior: float | Decimal,
    indice_atual: float | Decimal,
) -> Decimal:
    """Calcula o VNA realizado da NTN-B ou NTN-C com os números-índice da vigência.

    É o cálculo que ``valor`` aplica fora do início da vigência, com as
    entradas fornecidas pelo consumidor. Não consulta a rede: serve a quem
    obtém o VNA-base e os números-índice de fontes ou caches próprios.

    Args:
        titulo: NTN-B ou NTN-C.
        data: Data para a qual calcular o VNA; define a vigência mensal.
        vna_base: VNA do início da vigência que contém a data: dia 15 para
            NTN-B e primeiro dia do mês para NTN-C.
        indice_anterior: Número-índice do mês anterior ao do início da
            vigência, o mesmo que determina o VNA-base.
        indice_atual: Número-índice do mês do início da vigência. São as
            colunas ``indice_anterior`` e ``indice_atual`` de ``contexto``.

    Returns:
        Decimal: VNA realizado, truncado em seis casas decimais. Retorna
            ``Decimal('NaN')`` se alguma entrada for nula ou vazia.

    Notes:
        Calcula ``T6(vna_base * T16(indice_atual / indice_anterior) ** T14(d / n))``,
        com ``d`` dias corridos desde o início da vigência e ``n`` dias corridos
        da vigência. O VNA-base é truncado em seis casas, o fator dos índices
        em dezesseis e o expoente em catorze, com precisão de 28 dígitos.
        Entradas float são convertidas pela representação textual.

        Recebe números-índice, não a taxa mensal: a taxa percentual arredondada
        perde precisão em relação à razão entre os índices. Para um cenário com
        inflação informada, use ``projetado``. O VNA do fim da vigência não
        participa do cálculo. No início da vigência, o resultado é o VNA-base.

    Raises:
        ValueError: Se o título não for NTN-B ou NTN-C, a data for inválida,
            o VNA-base não for positivo e finito ou algum índice não for
            positivo e finito.

    Examples:
        NTN-B em 13/08/2026, com o VNA de 15/07/2026 e os números-índice do
        IPCA de junho e julho de 2026:

        >>> yd.vna.realizado("NTN-B", "13-08-2026", 4739.424756, 7652.37, 7657.73)
        Decimal('4742.530180')

        NTN-C em 27/11/2026, com o VNA de 01/11/2026 da série de 2031 e os
        números-índice do IGP-M de outubro e novembro de 2026:

        >>> yd.vna.realizado("NTN-C", "27-11-2026", 6769.735230, 1243.905, 1259.360)
        Decimal('6842.571445')

        No início da vigência, o resultado é o próprio VNA-base:

        >>> yd.vna.realizado("NTN-B", "15-07-2026", 4739.424756, 7652.37, 7657.73)
        Decimal('4739.424756')
    """
    modulo = _modulo_mensal(titulo)
    if any_is_empty(data, vna_base, indice_anterior, indice_atual):
        return Decimal("NaN")
    data_convertida = converter_datas(data)
    inicio, fim = modulo.vigencia(data_convertida)
    return _calculo.calcular_vna_realizado(
        vna_base,
        indice_anterior,
        indice_atual,
        (data_convertida - inicio).days,
        (fim - inicio).days,
    )

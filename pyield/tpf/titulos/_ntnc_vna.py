"""VNA (Valor Nominal Atualizado) da NTN-C, corrigido pelo IGP-M.

Disponibiliza ``valor``, ``historico``, ``ultimo``, ``vigencia``, ``contexto``,
``calcular_base``, ``realizado`` e ``projetado``. A NTN-C possui séries de VNA
distintas conforme o ano de vencimento; ``data_vencimento`` seleciona a série.
"""

import datetime as dt
from decimal import Decimal, localcontext
from functools import partial

import polars as pl

import pyield._internal.converters as conversores
from pyield._internal.types import DateLike, any_is_empty
from pyield.igpm import _indices as _igpm
from pyield.tpf.titulos._aritmetica import converter_taxa, para_decimal, truncar_decimal

from . import _vna_ntnb_ntnc

_INDICE_BASE_IGPM = Decimal("183.745")  # Junho de 2000; base em 01/07/2000.
_IGPM_NOVEMBRO_1999 = Decimal("174.939")
_IGPM_DEZEMBRO_1999 = Decimal("178.099")
# Link permanente da publicação; o Tesouro substitui o arquivo a cada atualização.
_URL_ARQUIVO = "https://thot-arquivos.tesouro.gov.br/publicacao/45833"
_ANOS_VENCIMENTO = {
    "column_2": [2005, 2008, 2011, 2017, 2021, 2031],
    "column_3": [2002, 2006],
}


def _processar(df_bruto: pl.DataFrame) -> pl.DataFrame:
    """Normaliza as duas séries de vencimentos existentes para a NTN-C."""
    df_datado = df_bruto.filter(_vna_ntnb_ntnc.expressao_data().is_not_null())
    series = [
        df_datado.select(
            data=_vna_ntnb_ntnc.expressao_data(),
            anos_vencimento=pl.lit(anos, dtype=pl.List(pl.Int64)),
            vna=_vna_ntnb_ntnc.expressao_vna(coluna),
        ).filter(pl.col("vna") > 0)
        for coluna, anos in _ANOS_VENCIMENTO.items()
    ]
    return (
        pl.concat(series)
        .unique(subset=["data", "anos_vencimento"], keep="last")
        .sort("data", "anos_vencimento")
    )


def _vnas() -> pl.DataFrame:
    """Baixa e normaliza a planilha de VNA da NTN-C do Tesouro Nacional."""
    conteudo = _vna_ntnb_ntnc.baixar_planilha(_URL_ARQUIVO)
    return _processar(_vna_ntnb_ntnc.ler_planilha(conteudo, "NTN-C"))


def historico(data_vencimento: DateLike | None = None) -> pl.DataFrame:
    """Busca os VNAs-base mensais da NTN-C publicados pelo Tesouro Nacional.

    Args:
        data_vencimento: Filtro opcional de série. Se omitido, retorna todas
            as séries.

    Returns:
        DataFrame Polars ordenado por data. Sem série correspondente ao
            vencimento, retorna DataFrame vazio com o mesmo schema.

    Output Columns:
        - data (Date): Início da vigência do VNA-base publicado.
        - anos_vencimento (List[Int64]): Anos de vencimento aos quais o VNA se
            aplica.
        - vna (Decimal(18, 6)): Valor nominal atualizado publicado.

    Notes:
        Fonte: Tesouro Nacional, publicação "Valor Nominal de NTN-C" no portal
        Tesouro Transparente. A planilha possui séries distintas conforme o
        ano de vencimento do título. Os valores são mensais e referem-se ao
        primeiro dia do mês.

    Examples:
        Filtra o vencimento para manter apenas uma série de VNA e seleciona
        dois VNAs-base mensais:

        >>> referencias = yd.ntnc.vna.historico("01-01-2031")
        >>> referencias.filter(
        ...     pl.col("data").is_between(pl.date(2025, 12, 1), pl.date(2026, 1, 1))
        ... ).select("data", "vna")
        shape: (2, 2)
        ┌────────────┬───────────────┐
        │ data       ┆ vna           │
        │ ---        ┆ ---           │
        │ date       ┆ decimal[18,6] │
        ╞════════════╪═══════════════╡
        │ 2025-12-01 ┆ 6450.107485   │
        │ 2026-01-01 ┆ 6449.144194   │
        └────────────┴───────────────┘
    """
    vencimento = conversores.converter_datas(data_vencimento)
    df = _vnas()
    if vencimento is not None:
        df = df.filter(pl.col("anos_vencimento").list.contains(vencimento.year))
    return df.sort("data", maintain_order=True)


def ultimo(data_vencimento: DateLike | None = None) -> pl.DataFrame:
    """Busca o último VNA-base publicado de cada série de VNA da NTN-C.

    Args:
        data_vencimento: Filtro opcional de série. Sem filtro, retorna o
            último VNA-base de cada série.

    Returns:
        DataFrame Polars com data e valor da última publicação de cada série.
            Retorna vazio quando o histórico consultado estiver vazio.

    Output Columns:
        - data (Date): Início da vigência do último VNA-base da série.
        - anos_vencimento (List[Int64]): Anos de vencimento da série.
        - vna (Decimal(18, 6)): VNA-base publicado para essa data.

    Notes:
        Fonte: histórico do Tesouro Nacional obtido por ``historico``.
        O resultado é publicado, sem projeção até a data atual. Preserva
        as colunas e os tipos do histórico.

    Examples:
        Seleciona uma série pelo vencimento. Sem esse filtro, o resultado
        pode conter mais de uma linha:

        >>> referencia = yd.ntnc.vna.ultimo("01-01-2031")
    """
    return historico(data_vencimento).unique(
        subset="anos_vencimento", keep="last", maintain_order=True
    )


def valor(
    data: DateLike | None = None,
    data_vencimento: DateLike | None = None,
) -> Decimal:
    """Obtém o VNA da NTN-C vigente em uma data.

    A fonte possui séries diferentes conforme o vencimento. Por isso, o
    vencimento é necessário para selecionar o VNA correto. No início de cada
    vigência, retorna o VNA-base publicado. Nas demais datas, calcula
    o VNA por pró-rata exponencial em dias corridos com os números-índice do
    IGP-M, a partir do VNA do início da vigência. O VNA do fim da vigência não
    é necessário. Depois do último VNA-base publicado, o VNA do início da
    vigência é calculado com o número-índice, pela mesma regra de
    ``calcular_base``, até o ano de vencimento da série. Não realiza
    projeções: sem o número-índice realizado, não há valor.

    Args:
        data: Data de vigência: dia para o qual consultar o VNA. Os valores
            oficiais são mensais e referem-se ao primeiro dia do mês. Se
            omitida ou nula, retorna ``Decimal('NaN')``.
        data_vencimento: Data de vencimento da NTN-C. Se omitida ou nula,
            retorna ``Decimal('NaN')``.

    Returns:
        Decimal: VNA da NTN-C com seis casas decimais. Retorna
            ``Decimal('NaN')`` quando a data for anterior ao primeiro
            VNA-base publicado, quando ainda não houver um número-índice
            necessário ao cálculo, quando o VNA-base não tiver sido
            publicado e for posterior ao ano de vencimento ou quando não
            houver série para o vencimento.

    Examples:
        >>> import pyield as yd
        >>> yd.ntnc.vna.valor("01-12-2025", "01-01-2031")  # ponto publicado
        Decimal('6450.107485')
        >>> yd.ntnc.vna.valor("16-12-2025", "01-01-2031")  # pró-rata entre pontos
        Decimal('6449.641358')
        >>> yd.ntnc.vna.valor("27-11-2026", "01-01-2031")  # índices do IGP-M
        Decimal('6842.571445')
    """
    if any_is_empty(data, data_vencimento):
        return Decimal("NaN")
    data_convertida = conversores.converter_datas(data)
    vencimento = conversores.converter_datas(data_vencimento)
    if data_convertida is None or vencimento is None:
        return Decimal("NaN")

    ano = vencimento.year
    df = _vnas().filter(pl.col("anos_vencimento").list.contains(ano))
    ponto_exato = df.filter(pl.col("data") == data_convertida)
    if ponto_exato.height == 1:
        return para_decimal(ponto_exato.item(0, "vna"))
    if df.filter(pl.col("data") < data_convertida).is_empty():
        return Decimal("NaN")

    inicio, fim = vigencia(data_convertida)
    # Série encerrada: não há VNA-base a calcular depois do ano de vencimento.
    if inicio.year > ano and df.filter(pl.col("data") == inicio).is_empty():
        return Decimal("NaN")
    indices = _igpm.indice_serie(inicio - dt.timedelta(days=1), inicio)
    return _vna_ntnb_ntnc.obter_vna_realizado(
        df,
        data_convertida,
        inicio,
        fim,
        indices,
        calcular_base_serie=partial(_calcular_base_serie, ano_vencimento=ano),
    )


def calcular_base(
    indice_atual: float | Decimal,
    data_vencimento: DateLike,
) -> Decimal:
    """Calcula o VNA-base da NTN-C desde a origem da série de vencimento.

    Permite calcular o VNA-base mensal após a divulgação do IGP-M pela FGV,
    mesmo antes da publicação do VNA pelo Tesouro Nacional. Não consulta a
    rede e não calcula pró-rata dentro da vigência. As bases históricas são
    selecionadas internamente pela série de vencimento.

    Args:
        indice_atual: Número-índice realizado do IGP-M, do mês anterior ao
            início da nova vigência. Por exemplo, julho de 2026 para o VNA de
            01/08/2026. Aceita float ou Decimal; não recebe taxa percentual
            de inflação.
        data_vencimento: Data de vencimento que seleciona a série; aceita os
            formatos de data da biblioteca. A seleção usa o ano de vencimento.

    Returns:
        Decimal: VNA-base calculado, truncado em seis casas decimais. Retorna
            ``Decimal('NaN')`` se não houver série de NTN-C para o vencimento.

    Notes:
        Conforme a metodologia da STN, calcula
        ``T6(vna_base * T16(indice_atual / indice_base))``. Primeiro trunca
        o fator acumulado em dezesseis casas; depois multiplica pela base
        e trunca o VNA em seis casas. Não arredonda os números-índice nem
        usa a taxa mensal percentual arredondada. O cálculo usa 28 dígitos
        de precisão, independentemente do contexto Decimal do chamador.
        Entradas float são convertidas pela representação textual.

        A NTN-C dos vencimentos 2005, 2008, 2011, 2017, 2021 e 2031 usa
        R$ 1.000 em 01/07/2000 e IGP-M de junho de 2000 (183,745).
        São constantes internas; o usuário informa apenas o índice final.

        Para NTN-C de 2002/2006, a origem é a emissão de 03/12/1999. A base
        ajustada é ``1000 * (178.099 / 174.939) ** T14(29 / 31)``, mantida
        sem truncamento intermediário, com índice-base de dezembro de 1999
        (178,099). As constantes de IGP-M foram verificadas com a série
        FGV/Ipeadata ``IGP12_IGPM12``. Esse ajuste não é uma projeção mensal.

        Usar o VNA mensal anterior já truncado como base perde precisão e
        pode diferir da série oficial na sexta casa. Encadear esses resultados
        acumula essa perda. Para reconstruir a série, a função mantém a base
        original e seu número-índice fixos. O resultado é calculado, não
        consultado na publicação do Tesouro; eventuais divergências devem ser
        investigadas.

    References:
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-tpf-stn/
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-letras-notas-stn/

    Raises:
        ValueError: Se o índice não for positivo e finito ou o vencimento
            estiver ausente ou malformado.

    Examples:
        Calcula a base de 01/10/2026 da série com vencimento em 2031:

        >>> indice_atual = 1225.846  # yd.igpm.indice("01-09-2026")
        >>> calculado = yd.ntnc.vna.calcular_base(indice_atual, "01-01-2031")
        >>> calculado
        Decimal('6671.452284')
        >>> calculado == yd.ntnc.vna.valor("01-10-2026", "01-01-2031")
        True
    """
    vencimento = conversores.converter_datas(data_vencimento)
    if vencimento is None:
        raise ValueError("Informe o vencimento para selecionar a série da NTN-C.")
    return _calcular_base_serie(indice_atual, vencimento.year)


def _calcular_base_serie(indice_atual: float | Decimal, ano_vencimento: int) -> Decimal:
    """Calcula o VNA mensal desde a origem da série; NaN sem série para o ano."""
    with localcontext(prec=_vna_ntnb_ntnc.PRECISAO_CALCULO):
        base = _vna_ntnb_ntnc.VNA_ORIGINAL
        indice_base = _INDICE_BASE_IGPM
        if ano_vencimento in _ANOS_VENCIMENTO["column_3"]:
            expoente = truncar_decimal(Decimal(29) / 31, 14)
            base *= (_IGPM_DEZEMBRO_1999 / _IGPM_NOVEMBRO_1999) ** expoente
            indice_base = _IGPM_DEZEMBRO_1999
        elif ano_vencimento not in _ANOS_VENCIMENTO["column_2"]:
            return Decimal("NaN")
        return _vna_ntnb_ntnc.calcular_base(base, indice_base, indice_atual)


def vigencia(data: DateLike) -> tuple[dt.date, dt.date]:
    """Obtém a vigência mensal do VNA do primeiro dia ao primeiro dia do mês seguinte.

    Args:
        data: Data contida na vigência; aceita os formatos de data da biblioteca.

    Returns:
        tuple[date, date]: Início inclusivo e fim exclusivo, em dias corridos,
            sem ajuste para dias úteis. O fim é o início da próxima vigência.

    Notes:
        A vigência é o período em que um VNA-base vige. Usa o calendário de
        atualização do VNA da NTN-C, conforme a metodologia do Tesouro
        Nacional. Não consulta dados externos.

    Raises:
        ValueError: Se a data for nula ou vazia.

    Examples:
        A NTN-C muda de vigência no primeiro dia do mês:

        >>> yd.ntnc.vna.vigencia("15-07-2026")
        (datetime.date(2026, 7, 1), datetime.date(2026, 8, 1))
        >>> yd.ntnc.vna.vigencia("31-07-2026")
        (datetime.date(2026, 7, 1), datetime.date(2026, 8, 1))
    """
    data = conversores.converter_datas(data)
    if data is None:
        raise ValueError("A data da vigência deve ser informada.")
    inicio = data.replace(day=1)
    fim = (inicio + dt.timedelta(days=32)).replace(day=1)
    return inicio, fim


def contexto(
    data: DateLike,
    data_vencimento: DateLike,
    *,
    inflacao_projetada: float | Decimal | str | None = None,
) -> pl.DataFrame:
    """Consulta os parâmetros disponíveis para a vigência mensal do VNA da NTN-C.

    Args:
        data: Data contida na vigência, nos formatos aceitos pela biblioteca.
        data_vencimento: Data de vencimento que seleciona a série da NTN-C.
        inflacao_projetada: Projeção mensal opcional em unidade decimal:
            0.0045 representa 0,45%. Aceita também percentual explícito, como
            ``"0.45%"`` ou ``"0,45%"``. Convertida para Decimal sem arredondar;
            usada somente se a taxa realizada estiver indisponível.
            Não busca projeções automaticamente.

    Returns:
        DataFrame com uma linha, inclusive quando faltam parâmetros. Dados
        numéricos indisponíveis são nulos, com pendências explícitas de base
        e inflação para projeção por taxa.

    Output Columns:
        * titulo (String): Título consultado: "NTN-C".
        * data (Date): Data para a qual os parâmetros foram selecionados.
        * inicio_vigencia (Date): Início inclusivo, sem ajuste útil.
        * fim_vigencia (Date): Fim exclusivo, sem ajuste útil.
        * competencia (Date): Primeiro dia do mês da inflação da vigência.
        * competencia_anterior (Date): Primeiro dia do mês anterior à competência.
        * vna_base (Decimal(18, 6)): VNA publicado no início; nulo se ausente.
        * vna_fim (Decimal(18, 6)): VNA publicado no fim; nulo se ausente.
        * indice_anterior (Decimal(18, 3)): Número-índice do IGP-M da
            competência anterior. Nulo se ausente.
        * indice_atual (Decimal(18, 3)): Número-índice do IGP-M da competência
            da vigência. Nulo se ausente.
        * origem_indice (String): "SGS/BCB"; nula se ambos os índices
            estiverem ausentes.
        * inflacao (Decimal(38, escala)): Variação mensal decimal, com escala 4
            quando realizada ou indisponível. Para projeções informadas, preserva
            a escala da entrada. Pode ser passada diretamente a projetado,
            que aplica as regras de projeção, mesmo para uma taxa realizada.
        * situacao_inflacao (String): "realizado", "projetado" ou "indisponivel".
        * origem_inflacao (String): "SGS/BCB" ou "informada"; nula sem taxa.
        * pendencias (List[String]): "vna_base_indisponivel" e/ou
            "inflacao_indisponivel". Lista vazia se ambos estiverem disponíveis.
            Refere-se à projeção por taxa; não atesta disponibilidade dos índices.

    Notes:
        Fontes: histórico do Tesouro Nacional; taxa do IGP-M do SGS/BCB;
        números-índice do IGP-M da FGV reconstruídos com a série 28655 do
        SGS/BCB. A competência é o mês do início da vigência: dia 1 para
        NTN-C. As consultas refletem os dados disponíveis agora, sem
        reconstruir o que era conhecido na data solicitada.
        A inflação realizada não comprova publicação do VNA final. Este contexto
        não calcula VNA, não infere inflação da razão entre VNAs e não estima
        uma base ausente. Projeções e dados oficiais permanecem identificados.
        Os números-índice são consultados independentemente da taxa mensal;
        não são estimados por projeção nem pela razão entre VNAs. Para IGP-M,
        a cobertura começa em agosto de 1994. Competências anteriores ao corte
        ficam nulas, inclusive a anterior de agosto/1994. A razão
        indice_atual / indice_anterior preserva informação que a taxa mensal
        arredondada pode perder. Passar essa taxa a projetado não reproduz
        necessariamente o pró-rata realizado com os índices. valor calcula
        esse pró-rata com os índices, sem depender do VNA do fim da vigência;
        realizado faz o mesmo cálculo com vna_base, indice_anterior e
        indice_atual informados. Índices disponíveis não comprovam
        a publicação do VNA final; consulte os campos nulos individualmente.
        Erros operacionais são propagados, sem tratá-los como falta de dados.
        Para detectar transição, compare inicio_vigencia dos contextos de
        operação e liquidação; cada data seleciona sua própria base.

    Raises:
        ValueError: Data inválida, vencimento ausente, projeção não finita ou
            menor ou igual a -1, ou percentual textual inválido.

    Examples:
        Para a vigência atual, informa o vencimento e uma projeção de 0,45%,
        usada somente se a inflação realizada não estiver disponível.
        A situação e as pendências dependem dos dados publicados na consulta:

        >>> parametros = yd.ntnc.vna.contexto(
        ...     yd.hoje(),
        ...     "01-01-2031",
        ...     inflacao_projetada="0,45%",
        ... )
        >>> situacao = parametros.item(0, "situacao_inflacao")
        >>> pendencias = parametros.item(0, "pendencias")
    """
    periodo = vigencia(data)
    if any_is_empty(data_vencimento):
        raise ValueError("Informe o vencimento para selecionar a série da NTN-C.")
    return _vna_ntnb_ntnc.montar_contexto(
        "NTN-C", data, periodo, partial(historico, data_vencimento), inflacao_projetada
    )


def realizado(
    data: DateLike,
    vna_base: float | Decimal,
    indice_anterior: float | Decimal,
    indice_atual: float | Decimal,
) -> Decimal:
    """Calcula o VNA realizado da NTN-C com os números-índice da vigência.

    É o cálculo que ``valor`` aplica fora do início da vigência, com as
    entradas fornecidas pelo consumidor. Não consulta a rede: serve a quem
    obtém o VNA-base e os números-índice de fontes ou caches próprios.

    Args:
        data: Data para a qual calcular o VNA; define a vigência mensal.
        vna_base: VNA do início da vigência que contém a data: primeiro dia
            do mês, na série de vencimento desejada.
        indice_anterior: Número-índice do IGP-M do mês anterior ao do início
            da vigência, o mesmo que determina o VNA-base.
        indice_atual: Número-índice do IGP-M do mês do início da vigência. São
            as colunas ``indice_anterior`` e ``indice_atual`` de ``contexto``.

    Returns:
        Decimal: VNA realizado, truncado em seis casas decimais. Retorna
            ``Decimal('NaN')`` se alguma entrada for nula ou vazia.

    Notes:
        Calcula ``T6(vna_base * T16(indice_atual / indice_anterior) ** T14(d / n))``,
        com ``d`` dias corridos desde o início da vigência e ``n`` dias corridos
        da vigência. O VNA-base é truncado em seis casas, o fator dos índices
        em dezesseis e o expoente em catorze. O cálculo é feito em ponto
        flutuante e reproduz o do Excel, que lê 15 dígitos significativos.

        Recebe números-índice, não a taxa mensal: a taxa percentual arredondada
        perde precisão em relação à razão entre os índices. Para um cenário com
        inflação informada, use ``projetado``. O VNA do fim da vigência não
        participa do cálculo. No início da vigência, o resultado é o VNA-base.

    Raises:
        ValueError: Se a data for inválida, o VNA-base não for positivo e
            finito ou algum índice não for positivo e finito.

    Examples:
        Em 27/11/2026, com o VNA de 01/11/2026 da série de 2031 e os
        números-índice do IGP-M de outubro e novembro de 2026:

        >>> yd.ntnc.vna.realizado("27-11-2026", 6769.735230, 1243.905, 1259.360)
        Decimal('6842.571445')
    """
    if any_is_empty(data, vna_base, indice_anterior, indice_atual):
        return Decimal("NaN")
    data_convertida = conversores.converter_datas(data)
    inicio, fim = vigencia(data_convertida)
    return _vna_ntnb_ntnc.calcular_vna_realizado(
        vna_base,
        indice_anterior,
        indice_atual,
        (data_convertida - inicio).days,
        (fim - inicio).days,
    )


def projetado(
    data: DateLike,
    vna_base: float | Decimal,
    inflacao: float | Decimal | str,
) -> Decimal:
    """Calcula o VNA projetado da NTN-C por pró-rata exponencial.

    O VNA-base deve corresponder ao primeiro dia do mês que contém a data. A
    projeção do IGP-M é distribuída exponencialmente pelos dias corridos até o
    primeiro dia do mês seguinte.

    Args:
        data: Data para a qual o VNA será projetado.
        vna_base: VNA oficial no início da vigência.
        inflacao: Inflação mensal decimal; ``0.0030`` representa 0,30%.
            Aceita também percentual explícito: ``"0.30%"`` ou ``"0,30%"``.

    Returns:
        Decimal: VNA projetado, truncado em seis casas decimais. Retorna
            ``Decimal('NaN')`` se alguma entrada for nula ou vazia.

    Notes:
        Conforme a metodologia da STN, o VNA-base é truncado em seis casas,
        a projeção percentual é arredondada em duas casas (quatro na unidade
        decimal), com empate para longe do zero, e o pró-rata é truncado em
        catorze. O cálculo é feito em ponto flutuante e reproduz o do Excel, sem
        arredondamento antes da aplicação dessas regras.

    References:
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-tpf-stn/

    Raises:
        ValueError: Se o VNA-base não for positivo ou finito, a inflação não
            for finita ou for menor ou igual a -100%, ou o percentual textual
            tiver formato inválido.

    Examples:
        >>> import pyield as yd
        >>> yd.ntnc.vna.projetado("01-06-2026", 6693.537239, "0.30%")
        Decimal('6693.537239')
        >>> yd.ntnc.vna.projetado("16-06-2026", 6693.537239, "0.30%")
        Decimal('6703.570025')
        >>> yd.ntnc.vna.projetado("21-05-2008", 2102.8055189, "1.754%")
        Decimal('2126.473734')

        Projeta a partir da base de 01/12/2025 da série de 2031, em um cenário
        de inflação mensal de 0,45%. A taxa é uma hipótese explícita, não a
        inflação realizada desse mês:

        >>> yd.ntnc.vna.projetado("16-12-2025", 6450.107485, "0,45%")
        Decimal('6464.135801')
    """
    if any_is_empty(data, vna_base, inflacao):
        return Decimal("NaN")
    base = para_decimal(vna_base)
    taxa = para_decimal(converter_taxa(inflacao))
    if not taxa.is_finite() or taxa <= -1:
        raise ValueError("A inflação deve ser finita e maior que -100%.")
    data_convertida = conversores.converter_datas(data)
    inicio, fim = vigencia(data_convertida)
    return _vna_ntnb_ntnc.calcular_vna_projetado(
        base,
        taxa,
        (data_convertida - inicio).days,
        (fim - inicio).days,
    )


__all__ = [
    "calcular_base",
    "contexto",
    "historico",
    "projetado",
    "realizado",
    "ultimo",
    "valor",
    "vigencia",
]


def __dir__() -> list[str]:
    return __all__

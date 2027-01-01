"""VNA (Valor Nominal Atualizado) da NTN-B, corrigido pelo IPCA.

Disponibiliza ``valor``, ``historico``, ``ultimo``, ``vigencia``, ``contexto``,
``calcular_base``, ``realizado`` e ``projetado``. A NTN-B Principal e a NTN-B1
usam o mesmo VNA.
"""

import datetime as dt
from decimal import Decimal

import polars as pl

import pyield._internal.converters as conversores
from pyield._internal.types import DateLike, any_is_empty
from pyield.ipca import historico as _ipca
from pyield.tpf.titulos._aritmetica import converter_taxa, para_decimal

from . import _vna_ntnb_ntnc

_DIA_INICIO_VIGENCIA = 15
_INDICE_BASE_IPCA = Decimal("1614.62")  # Junho de 2000; base em 15/07/2000.
# Link permanente da publicação; o Tesouro substitui o arquivo a cada atualização.
_URL_ARQUIVO = "https://thot-arquivos.tesouro.gov.br/publicacao/53360"


def _processar(df_bruto: pl.DataFrame) -> pl.DataFrame:
    """Normaliza as duas colunas da planilha de NTN-B."""
    return (
        df_bruto.filter(_vna_ntnb_ntnc.expressao_data().is_not_null())
        .select(
            data=_vna_ntnb_ntnc.expressao_data(),
            vna=_vna_ntnb_ntnc.expressao_vna("column_2"),
        )
        .filter(pl.col("vna").is_not_null())
        .unique(subset="data", keep="last")
        .sort("data")
    )


def _vnas() -> pl.DataFrame:
    """Baixa e normaliza a planilha de VNA da NTN-B do Tesouro Nacional."""
    conteudo = _vna_ntnb_ntnc.baixar_planilha(_URL_ARQUIVO)
    return _processar(_vna_ntnb_ntnc.ler_planilha(conteudo, "NTNB"))


def historico() -> pl.DataFrame:
    """Busca os VNAs-base mensais da NTN-B publicados pelo Tesouro Nacional.

    Returns:
        DataFrame Polars ordenado por data.

    Output Columns:
        - data (Date): Início da vigência do VNA-base publicado.
        - vna (Decimal(18, 6)): Valor nominal atualizado publicado.

    Notes:
        Fonte: Tesouro Nacional, publicação "Valor Nominal de NTN-B" no portal
        Tesouro Transparente. Os valores são mensais e referem-se ao dia 15.

    Examples:
        Seleciona dois VNAs-base mensais no histórico publicado:

        >>> referencias = yd.ntnb.vna.historico()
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
    """
    return _vnas().sort("data", maintain_order=True)


def ultimo() -> pl.DataFrame:
    """Busca o último VNA-base da NTN-B publicado pelo Tesouro Nacional.

    Returns:
        DataFrame Polars com a data e o valor da última publicação. Retorna
            vazio quando o histórico consultado estiver vazio.

    Output Columns:
        - data (Date): Início da vigência do último VNA-base.
        - vna (Decimal(18, 6)): VNA-base publicado para essa data.

    Notes:
        Fonte: histórico do Tesouro Nacional obtido por ``historico``.
        O resultado é publicado, sem projeção até a data atual. Preserva
        as colunas e os tipos do histórico.

    Examples:
        Extrai a data e o valor do último VNA-base. Os valores dependem da
        publicação mais recente do Tesouro Nacional:

        >>> referencia = yd.ntnb.vna.ultimo()
        >>> data_publicada = referencia.item(0, "data")
        >>> vna_publicado = referencia.item(0, "vna")
    """
    return historico().tail(1)


def valor(data: DateLike | None = None) -> Decimal:
    """Obtém o VNA da NTN-B vigente em uma data.

    No início de cada vigência, retorna o VNA-base publicado pelo Tesouro
    Nacional. Nas demais datas, calcula o VNA por pró-rata exponencial em dias
    corridos com os números-índice do IPCA publicados pelo IBGE, a partir do
    VNA do início da vigência. O VNA do fim da vigência não é necessário.
    Depois do último VNA-base publicado, o VNA do início da vigência é
    calculado com o número-índice, pela mesma regra de ``calcular_base``.
    Não realiza projeções: sem o número-índice realizado, não há valor.

    Args:
        data: Data de vigência: dia para o qual consultar o VNA. Os valores
            oficiais são mensais e referem-se ao dia 15. Se omitida ou nula,
            retorna ``Decimal('NaN')``.

    Returns:
        Decimal: VNA da NTN-B com seis casas decimais. Retorna
            ``Decimal('NaN')`` quando a data for anterior ao primeiro
            VNA-base publicado ou quando o IBGE ainda não tiver divulgado
            um número-índice necessário ao cálculo.

    Examples:
        >>> import pyield as yd
        >>> yd.ntnb.vna.valor("15-12-2025")  # ponto publicado
        Decimal('4570.078408')
        >>> yd.ntnb.vna.valor("30-12-2025")  # pró-rata entre pontos publicados
        Decimal('4577.369436')
        >>> yd.ntnb.vna.valor("13-08-2026")  # precisão dos índices do IPCA
        Decimal('4742.530180')
    """
    if any_is_empty(data):
        return Decimal("NaN")
    data_convertida = conversores.converter_datas(data)
    if data_convertida is None:
        return Decimal("NaN")
    df = _vnas()
    ponto_exato = df.filter(pl.col("data") == data_convertida)
    if ponto_exato.height == 1:
        return ponto_exato.item(0, "vna")
    if df.filter(pl.col("data") < data_convertida).is_empty():
        return Decimal("NaN")

    inicio, fim = vigencia(data_convertida)
    indices = _ipca.indice_serie(
        inicio.replace(day=1) - dt.timedelta(days=1),
        fim.replace(day=1) - dt.timedelta(days=1),
    )
    return _vna_ntnb_ntnc.obter_vna_realizado(
        df, data_convertida, inicio, fim, indices, calcular_base_serie=calcular_base
    )


def calcular_base(indice_atual: float | Decimal) -> Decimal:
    """Calcula o VNA-base da NTN-B desde sua origem: R$ 1.000 em 15/07/2000.

    Permite calcular o VNA-base mensal após a divulgação do IPCA pelo IBGE,
    mesmo antes da publicação do VNA pelo Tesouro Nacional. Não consulta a
    rede e não calcula pró-rata dentro da vigência. A base histórica é
    selecionada internamente.

    Args:
        indice_atual: Número-índice realizado do IPCA, do mês anterior ao
            início da nova vigência. Por exemplo, julho de 2026 para o VNA de
            15/08/2026. Aceita float ou Decimal; não recebe taxa percentual
            de inflação.

    Returns:
        Decimal: VNA-base calculado, truncado em seis casas decimais.

    Notes:
        Conforme a metodologia da STN, calcula
        ``T6(vna_base * T16(indice_atual / indice_base))``. Primeiro trunca
        o fator acumulado em dezesseis casas; depois multiplica pela base
        e trunca o VNA em seis casas. Não arredonda os números-índice nem
        usa a taxa mensal percentual arredondada. O cálculo usa 28 dígitos
        de precisão, independentemente do contexto Decimal do chamador.
        Entradas float são convertidas pela representação textual.

        A NTN-B usa R$ 1.000 em 15/07/2000 e IPCA de junho de 2000
        (1614,62). São constantes internas; o usuário informa apenas o
        índice final.

        Usar o VNA mensal anterior já truncado como base perde precisão e
        pode diferir da série oficial na sexta casa. Encadear esses resultados
        acumula essa perda. Para reconstruir a série, a função mantém a base
        original e seu número-índice fixos. O resultado é calculado, não
        consultado na publicação do Tesouro; eventuais divergências devem ser
        investigadas.

    References:
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-tpf-stn/
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-letras-notas-stn/
        - https://sidra.ibge.gov.br/tabela/1737

    Raises:
        ValueError: Se o índice não for positivo e finito.

    Examples:
        Usa o número-índice do IBGE para calcular a base de 15/08/2026:

        >>> indice_atual = 7657.73  # yd.ipca.indice("01-07-2026")
        >>> calculado = yd.ntnb.vna.calcular_base(indice_atual)
        >>> calculado
        Decimal('4742.744422')
        >>> calculado == yd.ntnb.vna.valor("15-08-2026")
        True
    """
    return _vna_ntnb_ntnc.calcular_base(
        _vna_ntnb_ntnc.VNA_ORIGINAL, _INDICE_BASE_IPCA, indice_atual
    )


def vigencia(data: DateLike) -> tuple[dt.date, dt.date]:
    """Obtém a vigência mensal do VNA do dia 15 ao dia 15 seguinte.

    Args:
        data: Data contida na vigência; aceita os formatos de data da biblioteca.

    Returns:
        tuple[date, date]: Início inclusivo e fim exclusivo, em dias corridos,
            sem ajuste para dias úteis. O fim é o início da próxima vigência.

    Notes:
        A vigência é o período em que um VNA-base vige. Usa o calendário de
        atualização do VNA da NTN-B, conforme a metodologia do Tesouro
        Nacional. Não consulta dados externos.

    Raises:
        ValueError: Se a data for nula ou vazia.

    Examples:
        A NTN-B muda de vigência no dia 15, inclusive quando não é dia útil:

        >>> yd.ntnb.vna.vigencia("14-07-2026")
        (datetime.date(2026, 6, 15), datetime.date(2026, 7, 15))
        >>> yd.ntnb.vna.vigencia("15-07-2026")
        (datetime.date(2026, 7, 15), datetime.date(2026, 8, 15))
    """
    data = conversores.converter_datas(data)
    if data is None:
        raise ValueError("A data da vigência deve ser informada.")
    if data.day >= _DIA_INICIO_VIGENCIA:
        inicio = data.replace(day=_DIA_INICIO_VIGENCIA)
        fim = (inicio + dt.timedelta(days=32)).replace(day=_DIA_INICIO_VIGENCIA)
    else:
        fim = data.replace(day=_DIA_INICIO_VIGENCIA)
        inicio = (fim.replace(day=1) - dt.timedelta(days=1)).replace(
            day=_DIA_INICIO_VIGENCIA
        )
    return inicio, fim


def contexto(
    data: DateLike,
    *,
    inflacao_projetada: float | Decimal | str | None = None,
) -> pl.DataFrame:
    """Consulta os parâmetros disponíveis para a vigência mensal do VNA da NTN-B.

    Args:
        data: Data contida na vigência, nos formatos aceitos pela biblioteca.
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
        * titulo (String): Título consultado: "NTN-B".
        * data (Date): Data para a qual os parâmetros foram selecionados.
        * inicio_vigencia (Date): Início inclusivo, sem ajuste útil.
        * fim_vigencia (Date): Fim exclusivo, sem ajuste útil.
        * competencia (Date): Primeiro dia do mês da inflação da vigência.
        * competencia_anterior (Date): Primeiro dia do mês anterior à competência.
        * vna_base (Decimal(18, 6)): VNA publicado no início; nulo se ausente.
        * vna_fim (Decimal(18, 6)): VNA publicado no fim; nulo se ausente.
        * indice_anterior (Decimal(18, 2)): Número-índice do IPCA da
            competência anterior. Nulo se ausente.
        * indice_atual (Decimal(18, 2)): Número-índice do IPCA da competência
            da vigência. Nulo se ausente.
        * origem_indice (String): "IBGE"; nula se ambos os índices estiverem
            ausentes.
        * inflacao (Decimal(38, escala)): Variação mensal decimal, com escala 4
            quando realizada ou indisponível. Para projeções informadas, preserva
            a escala da entrada. Pode ser passada diretamente a projetado,
            que aplica as regras de projeção, mesmo para uma taxa realizada.
        * situacao_inflacao (String): "realizado", "projetado" ou "indisponivel".
        * origem_inflacao (String): "IBGE" ou "informada"; nula sem taxa.
        * pendencias (List[String]): "vna_base_indisponivel" e/ou
            "inflacao_indisponivel". Lista vazia se ambos estiverem disponíveis.
            Refere-se à projeção por taxa; não atesta disponibilidade dos índices.

    Notes:
        Fontes: histórico do Tesouro Nacional; taxa e números-índice do IPCA
        do IBGE. A competência é o mês do início da vigência: dia 15 para
        NTN-B. As consultas refletem os dados disponíveis agora, sem
        reconstruir o que era conhecido na data solicitada.
        A inflação realizada não comprova publicação do VNA final. Este contexto
        não calcula VNA, não infere inflação da razão entre VNAs e não estima
        uma base ausente. Projeções e dados oficiais permanecem identificados.
        Os números-índice são consultados independentemente da taxa mensal;
        não são estimados por projeção nem pela razão entre VNAs. A razão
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
        ValueError: Data inválida, projeção não finita ou menor ou igual a -1,
            ou percentual textual inválido.

    Examples:
        Consulta uma vigência histórica e verifica a competência da inflação,
        a base publicada e a disponibilidade dos parâmetros:

        >>> parametros = yd.ntnb.vna.contexto("30-06-2026")
        >>> parametros.select(
        ...     "competencia", "vna_base", "inflacao", "situacao_inflacao", "pendencias"
        ... ).row(0)
        (datetime.date(2026, 6, 1), Decimal('4731.856412'),
         Decimal('0.0016'), 'realizado', [])

        Os números-índice correspondem à competência anterior e à da vigência,
        independentemente da disponibilidade da taxa mensal:

        >>> parametros.select(
        ...     "competencia_anterior", "indice_anterior", "indice_atual"
        ... ).row(0)
        (datetime.date(2026, 5, 1), Decimal('7640.15'), Decimal('7652.37'))
    """
    return _vna_ntnb_ntnc.montar_contexto(
        "NTN-B", data, vigencia(data), historico, inflacao_projetada
    )


def realizado(
    data: DateLike,
    vna_base: float | Decimal,
    indice_anterior: float | Decimal,
    indice_atual: float | Decimal,
) -> Decimal:
    """Calcula o VNA realizado da NTN-B com os números-índice da vigência.

    É o cálculo que ``valor`` aplica fora do início da vigência, com as
    entradas fornecidas pelo consumidor. Não consulta a rede: serve a quem
    obtém o VNA-base e os números-índice de fontes ou caches próprios.

    Args:
        data: Data para a qual calcular o VNA; define a vigência mensal.
        vna_base: VNA do início da vigência que contém a data: dia 15.
        indice_anterior: Número-índice do IPCA do mês anterior ao do início
            da vigência, o mesmo que determina o VNA-base.
        indice_atual: Número-índice do IPCA do mês do início da vigência. São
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
        Em 13/08/2026, com o VNA de 15/07/2026 e os números-índice do IPCA de
        junho e julho de 2026:

        >>> yd.ntnb.vna.realizado("13-08-2026", 4739.424756, 7652.37, 7657.73)
        Decimal('4742.530180')

        No início da vigência, o resultado é o próprio VNA-base:

        >>> yd.ntnb.vna.realizado("15-07-2026", 4739.424756, 7652.37, 7657.73)
        Decimal('4739.424756')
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
    """Calcula o VNA projetado da NTN-B por pró-rata exponencial.

    O VNA-base deve corresponder ao início da vigência mensal que contém a
    data. Para a NTN-B, cada vigência começa no dia 15 e termina no dia 15 do
    mês seguinte. A projeção é distribuída exponencialmente em dias corridos.

    Args:
        data: Data para a qual o VNA será projetado.
        vna_base: VNA oficial no início da vigência.
        inflacao: Inflação mensal decimal; ``0.0045`` representa 0,45%.
            Aceita também percentual explícito: ``"0.45%"`` ou ``"0,45%"``.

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
        >>> yd.ntnb.vna.projetado("15-06-2026", 4731.856412, "0.45%")
        Decimal('4731.856412')
        >>> yd.ntnb.vna.projetado("30-06-2026", 4731.856412, "0.45%")
        Decimal('4742.491138')
        >>> yd.ntnb.vna.projetado("21-05-2008", 1726.9264599, "0.464%")
        Decimal('1728.461136')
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

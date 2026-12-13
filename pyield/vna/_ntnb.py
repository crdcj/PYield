"""Valores oficiais e projetados de VNA da NTN-B."""

import datetime as dt
from decimal import Decimal

import polars as pl

import pyield._internal.converters as conversores
from pyield._internal.numbers import converter_taxa, para_decimal
from pyield._internal.types import DateLike, any_is_empty
from pyield.ipca import historico as _ipca
from pyield.vna import _calculo as _vna
from pyield.vna import _download

_DIA_INICIO_VIGENCIA = 15
_INDICE_BASE_IPCA = Decimal("1614.62")  # Junho de 2000; base em 15/07/2000.
# Link permanente da publicação; o Tesouro substitui o arquivo a cada atualização.
_URL_ARQUIVO = "https://thot-arquivos.tesouro.gov.br/publicacao/53360"


def _processar(df_bruto: pl.DataFrame) -> pl.DataFrame:
    """Normaliza as duas colunas da planilha de NTN-B."""
    return (
        df_bruto.filter(_vna.expressao_data().is_not_null())
        .select(data=_vna.expressao_data(), vna=_vna.expressao_vna("column_2"))
        .filter(pl.col("vna").is_not_null())
        .unique(subset="data", keep="last")
        .sort("data")
    )


def vnas() -> pl.DataFrame:
    """Busca os VNAs oficiais publicados para a NTN-B.

    Fonte: Tesouro Nacional, publicação "Valor Nominal de NTN-B" no portal
    Tesouro Transparente. Os valores são mensais e referem-se ao dia 15.

    Returns:
        DataFrame Polars com o histórico oficial.

    Output Columns:
        - data (Date): Início da vigência do VNA.
        - vna (Decimal(18, 6)): Valor nominal atualizado da NTN-B.
    """
    conteudo = _download.baixar_planilha(_URL_ARQUIVO)
    return _processar(_download.ler_planilha(conteudo, "NTNB"))


def vna(data: DateLike | None = None) -> Decimal:
    """Obtém o VNA da NTN-B vigente em uma data.

    No início de cada vigência, retorna o VNA-base publicado pelo Tesouro
    Nacional. Nas demais datas, calcula o VNA por pró-rata exponencial em dias
    corridos com os números-índice do IPCA publicados pelo IBGE, a partir do
    VNA do início da vigência. O VNA do fim da vigência não é necessário.
    Depois do último VNA-base publicado, o VNA do início da vigência é
    calculado com o número-índice, pela mesma regra de ``yd.vna.calcular_base``.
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
        >>> yd.vna.valor("NTN-B", "15-12-2025")  # ponto publicado
        Decimal('4570.078408')
        >>> yd.vna.valor("NTN-B", "30-12-2025")  # pró-rata entre pontos publicados
        Decimal('4577.369436')
        >>> yd.vna.valor("NTN-B", "13-08-2026")  # precisão dos índices do IPCA
        Decimal('4742.530180')
    """
    if any_is_empty(data):
        return Decimal("NaN")
    data_convertida = conversores.converter_datas(data)
    if data_convertida is None:
        return Decimal("NaN")
    df = vnas()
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
    return _vna.obter_vna_realizado(
        df, data_convertida, inicio, fim, indices, calcular_base_serie=calcular_base
    )


def calcular_base(indice_atual: float | Decimal) -> Decimal:
    """Calcula o VNA mensal desde a origem: R$ 1.000 em 15/07/2000."""
    return _vna.calcular_base(_vna.VNA_ORIGINAL, _INDICE_BASE_IPCA, indice_atual)


def vigencia(data: DateLike) -> tuple[dt.date, dt.date]:
    """Obtém a vigência mensal do VNA do dia 15 ao dia 15 seguinte.

    Args:
        data: Data contida na vigência; aceita os formatos de data da biblioteca.

    Returns:
        tuple[date, date]: Início inclusivo e fim exclusivo, em dias corridos,
            sem ajuste para dias úteis. O fim é o início da próxima vigência.

    Notes:
        Usa o calendário de atualização do VNA da NTN-B,
        conforme a metodologia do Tesouro Nacional. Não consulta dados externos.

    Raises:
        ValueError: Se a data for nula ou vazia.

    Examples:
        >>> yd.vna.vigencia("NTN-B", "15-07-2026")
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


def vna_projetado(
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
        decimal) e o pró-rata é truncado em catorze. Entradas são convertidas
        para Decimal sem arredondamento antes da aplicação dessas regras.

    References:
        - https://crdcj.github.io/PYield/referencias/metodologia-calculo-tpf-stn/

    Raises:
        ValueError: Se o VNA-base não for positivo ou finito, a inflação não
            for finita ou for menor ou igual a -100%, ou o percentual textual
            tiver formato inválido.

    Examples:
        >>> import pyield as yd
        >>> yd.vna.projetado("NTN-B", "15-06-2026", 4731.856412, "0.45%")
        Decimal('4731.856412')
        >>> yd.vna.projetado("NTN-B", "30-06-2026", 4731.856412, "0.45%")
        Decimal('4742.491138')
        >>> yd.vna.projetado("NTN-B", "21-05-2008", 1726.9264599, "0.464%")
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
    return _vna.calcular_vna_projetado(
        base,
        taxa,
        (data_convertida - inicio).days,
        (fim - inicio).days,
    )

"""Valores oficiais e projetados de VNA da NTN-C."""

import datetime as dt
from decimal import Decimal, localcontext
from functools import partial

import polars as pl

import pyield._internal.converters as conversores
from pyield._internal.numbers import converter_taxa, para_decimal, truncar_decimal
from pyield._internal.types import DateLike, any_is_empty
from pyield.igpm import _indices as _igpm
from pyield.vna import _calculo as _vna
from pyield.vna import _download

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
    df_datado = df_bruto.filter(_vna.expressao_data().is_not_null())
    series = [
        df_datado.select(
            data=_vna.expressao_data(),
            anos_vencimento=pl.lit(anos, dtype=pl.List(pl.Int64)),
            vna=_vna.expressao_vna(coluna),
        ).filter(pl.col("vna") > 0)
        for coluna, anos in _ANOS_VENCIMENTO.items()
    ]
    return (
        pl.concat(series)
        .unique(subset=["data", "anos_vencimento"], keep="last")
        .sort("data", "anos_vencimento")
    )


def vnas() -> pl.DataFrame:
    """Busca os VNAs oficiais publicados para a NTN-C.

    Fonte: Tesouro Nacional, publicação "Valor Nominal de NTN-C" no portal
    Tesouro Transparente. A planilha possui séries distintas conforme o ano de
    vencimento do título.

    Returns:
        DataFrame Polars com o histórico oficial.

    Output Columns:
        - data (Date): Início da vigência do VNA.
        - anos_vencimento (List[Int64]): Anos de vencimento aos quais o VNA se
            aplica.
        - vna (Decimal(18, 6)): Valor nominal atualizado da NTN-C.
    """
    conteudo = _download.baixar_planilha(_URL_ARQUIVO)
    return _processar(_download.ler_planilha(conteudo, "NTN-C"))


def vna(
    data: DateLike | None = None,
    vencimento: DateLike | None = None,
) -> Decimal:
    """Obtém o VNA da NTN-C vigente em uma data.

    A fonte possui séries diferentes conforme o vencimento. Por isso, o
    vencimento é necessário para selecionar o VNA correto. No início de cada
    vigência, retorna o VNA-base publicado. Nas demais datas, calcula
    o VNA por pró-rata exponencial em dias corridos com os números-índice do
    IGP-M, a partir do VNA do início da vigência. O VNA do fim da vigência não
    é necessário. Depois do último VNA-base publicado, o VNA do início da
    vigência é calculado com o número-índice, pela mesma regra de
    ``yd.vna.calcular_base``, até o ano de vencimento da série. Não realiza
    projeções: sem o número-índice realizado, não há valor.

    Args:
        data: Data de vigência: dia para o qual consultar o VNA. Os valores
            oficiais são mensais e referem-se ao primeiro dia do mês. Se
            omitida ou nula, retorna ``Decimal('NaN')``.
        vencimento: Data de vencimento da NTN-C. Se omitida ou nula, retorna
            ``Decimal('NaN')``.

    Returns:
        Decimal: VNA da NTN-C com seis casas decimais. Retorna
            ``Decimal('NaN')`` quando a data for anterior ao primeiro
            VNA-base publicado, quando ainda não houver um número-índice
            necessário ao cálculo, quando o VNA-base não tiver sido
            publicado e for posterior ao ano de vencimento ou quando não
            houver série para o vencimento.

    Examples:
        >>> import pyield as yd
        >>> yd.vna.valor("NTN-C", "01-12-2025", "01-01-2031")  # ponto publicado
        Decimal('6450.107485')
        >>> yd.vna.valor("NTN-C", "16-12-2025", "01-01-2031")  # pró-rata entre pontos
        Decimal('6449.641358')
        >>> yd.vna.valor("NTN-C", "27-11-2026", "01-01-2031")  # índices do IGP-M
        Decimal('6842.571445')
    """
    if any_is_empty(data, vencimento):
        return Decimal("NaN")
    data_convertida = conversores.converter_datas(data)
    vencimento_convertido = conversores.converter_datas(vencimento)
    if data_convertida is None or vencimento_convertido is None:
        return Decimal("NaN")

    ano = vencimento_convertido.year
    df = vnas().filter(pl.col("anos_vencimento").list.contains(ano))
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
    return _vna.obter_vna_realizado(
        df,
        data_convertida,
        inicio,
        fim,
        indices,
        calcular_base_serie=partial(calcular_base, ano_vencimento=ano),
    )


def calcular_base(indice_atual: float | Decimal, ano_vencimento: int) -> Decimal:
    """Calcula o VNA mensal desde a origem da série; NaN sem série para o ano."""
    with localcontext(prec=_vna.PRECISAO_CALCULO):
        base = _vna.VNA_ORIGINAL
        indice_base = _INDICE_BASE_IGPM
        if ano_vencimento in _ANOS_VENCIMENTO["column_3"]:
            expoente = truncar_decimal(Decimal(29) / 31, 14)
            base *= (_IGPM_DEZEMBRO_1999 / _IGPM_NOVEMBRO_1999) ** expoente
            indice_base = _IGPM_DEZEMBRO_1999
        elif ano_vencimento not in _ANOS_VENCIMENTO["column_2"]:
            return Decimal("NaN")
        return _vna.calcular_base(base, indice_base, indice_atual)


def vigencia(data: DateLike) -> tuple[dt.date, dt.date]:
    """Obtém a vigência mensal do VNA do primeiro dia ao primeiro dia do mês seguinte.

    Args:
        data: Data contida na vigência; aceita os formatos de data da biblioteca.

    Returns:
        tuple[date, date]: Início inclusivo e fim exclusivo, em dias corridos,
            sem ajuste para dias úteis. O fim é o início da próxima vigência.

    Notes:
        Usa o calendário de atualização do VNA da NTN-C,
        conforme a metodologia do Tesouro Nacional. Não consulta dados externos.

    Raises:
        ValueError: Se a data for nula ou vazia.

    Examples:
        >>> yd.vna.vigencia("NTN-C", "31-07-2026")
        (datetime.date(2026, 7, 1), datetime.date(2026, 8, 1))
    """
    data = conversores.converter_datas(data)
    if data is None:
        raise ValueError("A data da vigência deve ser informada.")
    inicio = data.replace(day=1)
    fim = (inicio + dt.timedelta(days=32)).replace(day=1)
    return inicio, fim


def vna_projetado(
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
        >>> yd.vna.projetado("NTN-C", "01-06-2026", 6693.537239, "0.30%")
        Decimal('6693.537239')
        >>> yd.vna.projetado("NTN-C", "16-06-2026", 6693.537239, "0.30%")
        Decimal('6703.570025')
        >>> yd.vna.projetado("NTN-C", "21-05-2008", 2102.8055189, "1.754%")
        Decimal('2126.473734')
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

import datetime as dt
import re
from typing import overload

import polars as pl

from pyield import relogio
from pyield._internal.types import DateLike, DatesLike, is_array_like

_DIA_MES_ANO = re.compile(r"(\d{2})([-/])(\d{2})\2(\d{4})", re.ASCII)
_ANO_MES_DIA = re.compile(r"(\d{4})-(\d{2})-(\d{2})", re.ASCII)
_ESPACOS = " \t\n\r\x0b\x0c"
_FUSO_BR = str(relogio.BR_TZ)


def data_referencia_valida(date: dt.date | None) -> bool:
    """Verifica se a data é dia útil e não está no futuro."""
    if date is None:
        return False
    from pyield import du, relogio  # noqa: PLC0415

    return du.eh_dia_util(date) and date <= relogio.hoje()


def converter_datas_expr(expr: pl.Expr | str) -> pl.Expr:
    """Converte expressão Polars para ``Date`` com parse tolerante por linha.

    Esta função é voltada para pipelines em ``DataFrame``/``LazyFrame``.
    O parse aceita os formatos ``dd-mm-YYYY``, ``dd/mm/YYYY`` e ``YYYY-mm-dd``,
    e também ``dd-mm-YY`` e ``dd/mm/YY``: o ano de dois dígitos de ``00`` a
    ``69`` vira 2000 a 2069, e de ``70`` a ``99``, 1970 a 1999. Fora do ISO, a
    leitura é sempre dia, mês e ano. Valores inválidos (incluindo string vazia)
    viram ``null``. Coluna que já é ``Date`` passa sem conversão.

    Data e hora sem fuso são de Brasília e valem pela data escrita. Com fuso
    explícito (coluna ``Datetime`` com fuso ou texto com deslocamento), o
    momento é levado ao horário de Brasília antes de tirar a data.

    Args:
        expr: Expressão Polars ou nome da coluna com datas.

    Returns:
        Uma ``pl.Expr`` com dtype ``Date``.

    Examples:
        >>> import polars as pl
        >>> df = pl.DataFrame(
        ...     {"d": ["02-01-2024", "03/01/2024", "2024-01-04", "31-02-2024", ""]}
        ... )
        >>> df.select(converter_datas_expr("d"))
        shape: (5, 1)
        ┌────────────┐
        │ d          │
        │ ---        │
        │ date       │
        ╞════════════╡
        │ 2024-01-02 │
        │ 2024-01-03 │
        │ 2024-01-04 │
        │ null       │
        │ null       │
        └────────────┘

        Ano de dois dígitos:
        >>> df = pl.DataFrame({"d": ["05-07-24", "05/07/69", "05/07/70"]})
        >>> df.select(converter_datas_expr("d"))
        shape: (3, 1)
        ┌────────────┐
        │ d          │
        │ ---        │
        │ date       │
        ╞════════════╡
        │ 2024-07-05 │
        │ 2069-07-05 │
        │ 1970-07-05 │
        └────────────┘
    """
    if isinstance(expr, str):
        expr = pl.col(expr)

    # O tipo só é conhecido quando o plano é montado. O que já é Date ou
    # Datetime dispensa o parse por texto, que custava ~0,3 ms por expressão e
    # ~150 ns por linha.
    return expr.pipe_with_dtype(_coluna_em_data)


def _coluna_em_data(coluna: pl.Expr, dtype: pl.DataType) -> pl.Expr:
    if dtype == pl.Date:
        return coluna
    if isinstance(dtype, pl.Datetime):
        return _momento_em_data(coluna, com_fuso=dtype.time_zone is not None)
    return _texto_em_data(coluna)


def _momento_em_data(momento: pl.Expr, *, com_fuso: bool) -> pl.Expr:
    """Data de Brasília do momento: sem fuso, ele já é de Brasília."""
    if com_fuso:
        momento = momento.dt.convert_time_zone(_FUSO_BR)
    return momento.dt.date()


def _texto_em_data(expr: pl.Expr) -> pl.Expr:
    """Parse tolerante de texto, ou de valor que vira texto, para ``Date``."""
    # Fallback por linha: o primeiro valor não-nulo vence.
    # Se o elemento for null, ele permanece null em todos os termos.
    expr_str = expr.cast(pl.String, strict=False).str.strip_chars()
    # O %Y aceita ano com qualquer número de dígitos ("24" viraria o ano 24),
    # então os formatos com %Y só valem com o ano escrito em quatro dígitos.
    ano_no_fim = expr_str.str.contains(r"[-/][0-9]{4}$")
    ano_no_inicio = expr_str.str.contains(r"^[0-9]{4}-")
    return pl.coalesce(
        expr_str.str.to_date(format="%d-%m-%y", strict=False),
        expr_str.str.to_date(format="%d/%m/%y", strict=False),
        pl.when(ano_no_fim).then(
            pl.coalesce(
                expr_str.str.to_date(format="%d-%m-%Y", strict=False),
                expr_str.str.to_date(format="%d/%m/%Y", strict=False),
            )
        ),
        pl.when(ano_no_inicio).then(
            pl.coalesce(
                expr_str.str.to_date(format="%Y-%m-%d", strict=False),
                # A fração de segundo (%.f) é opcional.
                expr_str.str.to_date(format="%Y-%m-%d %H:%M:%S%.f", strict=False),
                # Com deslocamento de fuso, a data é a de Brasília.
                _momento_em_data(
                    expr_str.str.to_datetime(
                        format="%Y-%m-%d %H:%M:%S%.f%z", strict=False
                    ),
                    com_fuso=True,
                ),
            )
        ),
    )


def escalar_em_data[T](valor: T) -> T | dt.date:
    """Converte em ``date``, sem passar pelo Polars, o valor escalar que permite.

    Ponto único do tratamento de datas escalares, que evita montar um DataFrame
    para uma data só. Converte:

    - texto escrito exatamente em ``DD-MM-YYYY``, ``DD/MM/YYYY`` ou
      ``YYYY-MM-DD``, com ou sem espaços em volta;
    - ``datetime`` pela data de Brasília: sem fuso, ele já é de Brasília e
      vale pela data escrita; com fuso, é levado ao horário de Brasília.

    Qualquer outro valor volta como veio, e quem chama segue para o parse
    tolerante de ``converter_datas_expr``, que continua definindo o resultado.
    É o caso de texto em outro formato, de subclasses de ``datetime`` e de
    coleções.

    Args:
        valor: Valor escalar ou coleção recebido de quem chama.

    Returns:
        A data, se ``valor`` for um dos escalares acima; senão, o próprio
        ``valor``.

    Examples:
        >>> escalar_em_data("25-12-2024")
        datetime.date(2024, 12, 25)
        >>> escalar_em_data("25/12/2024")
        datetime.date(2024, 12, 25)
        >>> escalar_em_data(" 2024-12-25 ")
        datetime.date(2024, 12, 25)
        >>> escalar_em_data(dt.datetime(2024, 12, 25, 23, 59))
        datetime.date(2024, 12, 25)
        >>> escalar_em_data(dt.datetime.fromisoformat("2024-12-25T23:59-03:00"))
        datetime.date(2024, 12, 25)
        >>> escalar_em_data(dt.datetime.fromisoformat("2024-12-26T02:59+00:00"))
        datetime.date(2024, 12, 25)

        Outros formatos, como o ano de dois dígitos, e datas inexistentes
        ficam para o parse tolerante:
        >>> escalar_em_data("25-12-24")
        '25-12-24'
        >>> escalar_em_data("31-02-2024")
        '31-02-2024'

        O que não é texto nem ``datetime`` volta como veio:
        >>> escalar_em_data(None) is None
        True
        >>> escalar_em_data(["25-12-2024"])
        ['25-12-2024']
    """
    if isinstance(valor, dt.datetime):
        # Subclasse segue para o Polars.
        if type(valor) is not dt.datetime:
            return valor
        # Sem fuso, o momento já é de Brasília.
        if valor.tzinfo is not None:
            valor = valor.astimezone(relogio.BR_TZ)
        return valor.date()
    if not isinstance(valor, str):
        return valor
    texto = valor.strip(_ESPACOS)
    if achado := _DIA_MES_ANO.fullmatch(texto):
        dia, _, mes, ano = achado.groups()
    elif achado := _ANO_MES_DIA.fullmatch(texto):
        ano, mes, dia = achado.groups()
    else:
        return valor
    try:
        return dt.date(int(ano), int(mes), int(dia))
    except ValueError:
        return valor


@overload
def converter_datas(dates: None) -> None: ...
@overload
def converter_datas(dates: DateLike) -> dt.date: ...
@overload
def converter_datas(dates: DatesLike) -> pl.Series: ...


def converter_datas(
    dates: DateLike | DatesLike | None,
) -> dt.date | pl.Series | None:
    """Converte diferentes tipos de entrada para ``datetime.date`` ou ``pl.Series``.

    Normaliza datas em diversos formatos para um tipo consistente:
    - Entradas escalares (str, date, datetime) retornam ``datetime.date``
    - Coleções (list, tuple, Series) retornam ``pl.Series`` com dtype ``Date``
    - Entradas nulas retornam ``None``

    O parse de strings é feito por elemento com fallback entre formatos
    suportados. Entradas escalares inválidas levantam ``ValueError``; em
    coleções, valores inválidos viram ``null`` para preservar o pipeline.

    Args:
        dates: Data(s) a converter. Aceita:
            - String nos formatos ``dd-mm-YYYY``, ``dd/mm/YYYY`` ou ``YYYY-mm-dd``
            - String com ano de dois dígitos, ``dd-mm-YY`` ou ``dd/mm/YY``
              (``00`` a ``69`` vira 2000 a 2069; ``70`` a ``99``, 1970 a 1999)
            - ``datetime.date`` ou ``datetime.datetime``
            - Lista, tupla ou Series de datas
            - ``None``

    Returns:
        ``datetime.date`` para entrada escalar, ``pl.Series`` para coleções,
        ou ``None`` para entrada nula.

    Raises:
        ValueError: Se uma entrada escalar não puder ser convertida. Em
            coleções, elementos inválidos são preservados como ``null``.

    Examples:
        Conversão de string escalar:
        >>> import datetime as dt
        >>> converter_datas("25-12-2024")
        datetime.date(2024, 12, 25)

        Ano de dois dígitos, sempre como dia, mês e ano:
        >>> converter_datas("05/07/24")
        datetime.date(2024, 7, 5)

        Conversão de string ISO escalar:
        >>> converter_datas("2024-12-25")
        datetime.date(2024, 12, 25)

        Conversão de objeto date (passthrough):
        >>> converter_datas(dt.date(2024, 12, 25))
        datetime.date(2024, 12, 25)

        Conversão de datetime para date:
        >>> converter_datas(dt.datetime(2024, 12, 25, 14, 30))
        datetime.date(2024, 12, 25)

        Conversão de lista de strings:
        >>> converter_datas(["01-01-2024", "15-06-2024"])
        shape: (2,)
        Series: 'dates' [date]
        [
            2024-01-01
            2024-06-15
        ]

        Entrada nula retorna None:
        >>> converter_datas(None) is None
        True

        String vazia retorna None:
        >>> converter_datas("") is None
        True

        String só com espaços retorna None:
        >>> converter_datas("  ") is None
        True

        Data escalar inválida levanta ValueError:
        >>> converter_datas("31-02-2024")
        Traceback (most recent call last):
            ...
        ValueError: Data inválida: '31-02-2024'.

        Lista com valores nulos propaga os nulls:
        >>> converter_datas(["01-01-2024", None])
        shape: (2,)
        Series: 'dates' [date]
        [
            2024-01-01
            null
        ]

        Lista com strings vazias vira série nula:
        >>> converter_datas(["", "  "])
        shape: (2,)
        Series: 'dates' [date]
        [
            null
            null
        ]

        Em coleções, valores inválidos e vazios viram ``null`` (parse tolerante):
        >>> converter_datas(["01-01-2024", "31-02-2024", ""])
        shape: (3,)
        Series: 'dates' [date]
        [
            2024-01-01
            null
            null
        ]

        Formatos mistos por linha:
        >>> converter_datas(["25-12-2024", "26/12/2024", "2024-12-27"])
        shape: (3,)
        Series: 'dates' [date]
        [
            2024-12-25
            2024-12-26
            2024-12-27
        ]
    """
    # Escalar vazio não tem data.
    if dates is None or (isinstance(dates, str) and not dates.strip()):
        return None
    # O escalar que dispensa o Polars vira data aqui, e o que já é data
    # dispensa o parse por texto.
    dates = escalar_em_data(dates)
    if isinstance(dates, dt.date) and not isinstance(dates, dt.datetime):
        return dates
    if isinstance(dates, pl.Series) and dates.dtype == pl.Date:
        return dates.alias("dates")

    eh_escalar = not is_array_like(dates)
    serie = (
        pl.DataFrame({"dates": pl.Series(values=[dates] if eh_escalar else dates)})
        .select(converter_datas_expr("dates"))
        .get_column("dates")
    )

    if eh_escalar:
        resultado = serie.item()
        if resultado is None:
            raise ValueError(f"Data inválida: {dates!r}.")
        return resultado

    return serie

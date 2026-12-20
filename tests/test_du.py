import datetime as dt
import random

import polars as pl
import pytest

from pyield import du
from pyield.du.core import contar_a_partir_de

DATA_ZUMBI = dt.date(2024, 11, 20)
DIA_SEGUINTE = dt.date(2024, 11, 21)


@pytest.mark.parametrize(
    ("calendario", "contagem", "data_deslocada", "dia_util"),
    [
        ("auto", 0, DIA_SEGUINTE, False),
        ("anterior", 1, DATA_ZUMBI, True),
        ("atual", 0, DIA_SEGUINTE, False),
    ],
)
def test_calendario_funcoes_escalares(
    calendario: str,
    contagem: int,
    data_deslocada: dt.date,
    dia_util: bool,
) -> None:
    assert du.contar(DATA_ZUMBI, DIA_SEGUINTE, calendario) == contagem
    assert (
        du.deslocar(DATA_ZUMBI, 0, ajuste="seguinte", calendario=calendario)
        == data_deslocada
    )
    assert du.eh_dia_util(DATA_ZUMBI, calendario) is dia_util


@pytest.mark.parametrize(
    ("calendario", "esperado"),
    [
        ("auto", (0, DIA_SEGUINTE, False)),
        ("anterior", (1, DATA_ZUMBI, True)),
        ("atual", (0, DIA_SEGUINTE, False)),
    ],
)
def test_calendario_expressoes(
    calendario: str,
    esperado: tuple[int, dt.date, bool],
) -> None:
    df = pl.DataFrame({"inicio": [DATA_ZUMBI], "fim": [DIA_SEGUINTE]})

    resultado = df.select(
        contagem=du.contar_expr("inicio", "fim", calendario),
        data_deslocada=du.deslocar_expr(
            "inicio",
            0,
            ajuste="seguinte",
            calendario=calendario,
        ),
        dia_util=du.eh_dia_util_expr("inicio", calendario),
    )

    assert resultado.row(0) == esperado


@pytest.mark.parametrize(
    ("calendario", "datas_esperadas"),
    [
        ("auto", []),
        ("anterior", [DATA_ZUMBI]),
        ("atual", []),
    ],
)
def test_calendario_gerar(
    calendario: str,
    datas_esperadas: list[dt.date],
) -> None:
    resultado = du.gerar(DATA_ZUMBI, DATA_ZUMBI, calendario=calendario)

    assert resultado.to_list() == datas_esperadas


@pytest.mark.parametrize(
    ("limites_inclusivos", "datas_esperadas"),
    [
        ("ambos", [dt.date(2024, 1, 8), dt.date(2024, 1, 9), dt.date(2024, 1, 10)]),
        ("inicio", [dt.date(2024, 1, 8), dt.date(2024, 1, 9)]),
        ("fim", [dt.date(2024, 1, 9), dt.date(2024, 1, 10)]),
        ("nenhum", [dt.date(2024, 1, 9)]),
    ],
)
def test_limites_inclusivos_gerar(
    limites_inclusivos: str,
    datas_esperadas: list[dt.date],
) -> None:
    resultado = du.gerar(
        "08-01-2024",
        "10-01-2024",
        limites_inclusivos=limites_inclusivos,
    )

    assert resultado.to_list() == datas_esperadas


@pytest.mark.parametrize("calendario", ["auto", "anterior", "atual"])
def test_contar_escalar_igual_a_series(calendario: str) -> None:
    """Duas datas escalares são contadas em Python e as Series, no Polars.

    As duas contagens precisam dar o mesmo número, inclusive com ``fim``
    anterior a ``inicio``, perto de feriados e dos dois lados da transição.
    """
    gerador = random.Random(20261220)
    primeiro = dt.date(1990, 1, 1).toordinal()
    ultimo = dt.date(2100, 12, 31).toordinal()
    transicao = dt.date(2023, 12, 26).toordinal()

    pares = [
        (gerador.randint(primeiro, ultimo), gerador.randint(primeiro, ultimo))
        for _ in range(10_000)
    ]
    for _ in range(10_000):
        inicio = gerador.randint(primeiro, ultimo)
        pares.append((inicio, inicio + gerador.randint(-40, 40)))
    pares += [
        (transicao + i, transicao + j) for i in range(-15, 16) for j in range(-15, 16)
    ]
    inicios = [dt.date.fromordinal(inicio) for inicio, _ in pares]
    fins = [dt.date.fromordinal(fim) for _, fim in pares]

    escalares = [
        du.contar(inicio, fim, calendario)
        for inicio, fim in zip(inicios, fins, strict=True)
    ]

    em_series = du.contar(pl.Series(inicios), pl.Series(fins), calendario)
    assert escalares == em_series.to_list()


def test_contar_a_partir_de_igual_a_contar() -> None:
    """A contagem interna dos fluxos dá o mesmo que ``contar`` data a data."""
    gerador = random.Random(20261220)
    primeiro = dt.date(1990, 1, 1).toordinal()
    ultimo = dt.date(2100, 12, 31).toordinal()
    transicao = dt.date(2023, 12, 26).toordinal()

    inicios = [gerador.randint(primeiro, ultimo) for _ in range(200)]
    inicios += range(transicao - 15, transicao + 16)
    for ordinal in inicios:
        inicio = dt.date.fromordinal(ordinal)
        fins = [
            dt.date.fromordinal(ordinal + gerador.randint(0, 15_000)) for _ in range(50)
        ]
        fins.append(inicio)

        esperado = [du.contar(inicio, fim) for fim in fins]
        assert contar_a_partir_de(inicio, fins) == esperado


def test_contar_escalar_calendario_invalido() -> None:
    with pytest.raises(ValueError, match="calendario"):
        du.contar(DATA_ZUMBI, DIA_SEGUINTE, "feriados")


@pytest.mark.parametrize("formato", ["%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d"])
def test_contar_texto_escalar_igual_a_series(formato: str) -> None:
    """Texto escalar num formato exato é convertido em Python; em lista, no Polars."""
    gerador = random.Random(20261221)
    primeiro = dt.date(1990, 1, 1).toordinal()
    ultimo = dt.date(2100, 12, 31).toordinal()
    inicios, fins = (
        [
            dt.date.fromordinal(gerador.randint(primeiro, ultimo)).strftime(formato)
            for _ in range(2_000)
        ]
        for _ in range(2)
    )

    escalares = [
        du.contar(inicio, fim) for inicio, fim in zip(inicios, fins, strict=True)
    ]

    assert escalares == du.contar(inicios, fins).to_list()


TEXTOS_FORA_DO_FORMATO_EXATO = [
    "31-02-2024",
    "",
    "  ",
    " 05-07-2024 ",
    "5-7-2024",
    "05-07-24",
    "2024/07/05",
    "05-07/2024",
    "2024-07-05 10:30:00",
    "٠٥-٠٧-٢٠٢٤",
    "abc",
]


@pytest.mark.parametrize("texto", TEXTOS_FORA_DO_FORMATO_EXATO)
def test_contar_texto_fora_do_formato_exato_segue_o_polars(texto: str) -> None:
    """Fora dos formatos exatos, o escalar dá o mesmo que o elemento de uma lista."""
    assert du.contar(texto, DIA_SEGUINTE) == du.contar([texto], DIA_SEGUINTE).item()
    assert du.contar(DATA_ZUMBI, texto) == du.contar(DATA_ZUMBI, [texto]).item()


@pytest.mark.parametrize("formato", ["%d-%m-%Y", "%d/%m/%Y", "%Y-%m-%d"])
def test_deslocar_e_eh_dia_util_texto_escalar_igual_a_series(formato: str) -> None:
    """Texto escalar num formato exato é convertido em Python; em lista, no Polars."""
    gerador = random.Random(20261222)
    primeiro = dt.date(1990, 1, 1).toordinal()
    ultimo = dt.date(2100, 12, 31).toordinal()
    textos = [
        dt.date.fromordinal(gerador.randint(primeiro, ultimo)).strftime(formato)
        for _ in range(300)
    ]
    deslocamentos = [gerador.randint(-30, 30) for _ in textos]

    deslocadas = [
        du.deslocar(texto, deslocamento)
        for texto, deslocamento in zip(textos, deslocamentos, strict=True)
    ]
    dias_uteis = [du.eh_dia_util(texto) for texto in textos]

    assert deslocadas == du.deslocar(textos, deslocamentos).to_list()
    assert dias_uteis == du.eh_dia_util(textos).to_list()


@pytest.mark.parametrize("texto", TEXTOS_FORA_DO_FORMATO_EXATO)
def test_deslocar_e_eh_dia_util_texto_fora_do_formato_exato(texto: str) -> None:
    """Fora dos formatos exatos, o escalar dá o mesmo que o elemento de uma lista."""
    assert du.deslocar(texto, 1) == du.deslocar([texto], 1).item()
    assert du.eh_dia_util(texto) == du.eh_dia_util([texto]).item()


@pytest.mark.parametrize("calendario", ["auto", "anterior", "atual"])
@pytest.mark.parametrize("ajuste", ["seguinte", "anterior"])
def test_deslocar_escalar_igual_a_series(ajuste: str, calendario: str) -> None:
    """Data e deslocamento escalares são deslocados em Python e as Series, no Polars.

    Os dois precisam chegar à mesma data, com deslocamento positivo, negativo
    e nulo, partindo de dia útil ou não e dos dois lados da transição.
    """
    gerador = random.Random(20261223)
    primeiro = dt.date(1990, 1, 1).toordinal()
    ultimo = dt.date(2100, 12, 31).toordinal()
    transicao = dt.date(2023, 12, 26).toordinal()

    pares = [
        (gerador.randint(primeiro, ultimo), gerador.randint(-600, 600))
        for _ in range(10_000)
    ]
    pares += [
        (gerador.randint(primeiro, ultimo), gerador.randint(-5, 5))
        for _ in range(10_000)
    ]
    pares += [(transicao + i, n) for i in range(-15, 16) for n in range(-15, 16)]
    datas = [dt.date.fromordinal(ordinal) for ordinal, _ in pares]
    deslocamentos = [deslocamento for _, deslocamento in pares]

    escalares = [
        du.deslocar(data, deslocamento, ajuste, calendario)
        for data, deslocamento in zip(datas, deslocamentos, strict=True)
    ]

    em_series = du.deslocar(
        pl.Series(datas), pl.Series(deslocamentos), ajuste, calendario
    )
    assert escalares == em_series.to_list()


@pytest.mark.parametrize("calendario", ["auto", "anterior", "atual"])
def test_eh_dia_util_escalar_igual_a_series(calendario: str) -> None:
    """Todos os dias de 1990 a 2100: o escalar em Python dá o mesmo que a Series."""
    primeiro = dt.date(1990, 1, 1).toordinal()
    ultimo = dt.date(2100, 12, 31).toordinal()
    datas = [dt.date.fromordinal(ordinal) for ordinal in range(primeiro, ultimo + 1)]

    escalares = [du.eh_dia_util(data, calendario) for data in datas]

    assert escalares == du.eh_dia_util(pl.Series(datas), calendario).to_list()


def test_deslocar_e_eh_dia_util_escalar_opcao_invalida() -> None:
    with pytest.raises(ValueError, match="calendario"):
        du.deslocar(DATA_ZUMBI, 1, calendario="feriados")
    with pytest.raises(ValueError, match="ajuste"):
        du.deslocar(DATA_ZUMBI, 1, ajuste="proximo")
    with pytest.raises(ValueError, match="calendario"):
        du.eh_dia_util(DATA_ZUMBI, "feriados")


@pytest.mark.parametrize("calendario", ["auto", "anterior", "atual"])
@pytest.mark.parametrize("ajuste", ["seguinte", "anterior"])
def test_deslocar_data_escalar_igual_a_data_repetida(
    ajuste: str, calendario: str
) -> None:
    """Data escalar com Series de deslocamentos dá o mesmo que a data repetida."""
    deslocamentos = pl.Series(range(-60, 61))
    datas = [
        dt.date(2020, 11, 20),
        dt.date(2023, 12, 23),
        dt.date(2023, 12, 25),
        dt.date(2023, 12, 26),
        DATA_ZUMBI,
    ]

    for data in datas:
        repetida = pl.Series([data] * len(deslocamentos))
        esperado = du.deslocar(repetida, deslocamentos, ajuste, calendario)

        resultado = du.deslocar(data, deslocamentos, ajuste, calendario)

        assert resultado.to_list() == esperado.to_list()


def test_deslocar_deslocamento_nulo() -> None:
    """Deslocamento nulo propaga: ``None`` entre escalares, nulo dentro de Series."""
    data = dt.date(2024, 9, 19)

    assert du.deslocar(data, None) is None
    assert du.deslocar("19-09-2024", None) is None
    assert du.deslocar(None, None) is None

    assert du.deslocar(data, [None]).to_list() == [None]
    assert du.deslocar([data, data], None).to_list() == [None, None]
    assert du.deslocar(pl.Series([data]), [None]).dtype == pl.Date
    assert du.deslocar(data, [1, None]).to_list() == [dt.date(2024, 9, 20), None]


def test_datetime_sem_fuso_escalar_igual_a_series() -> None:
    """``datetime`` sem fuso escalar é convertido em Python; em lista, no Polars."""
    gerador = random.Random(20261226)
    primeiro = dt.date(1990, 1, 1).toordinal()
    ultimo = dt.date(2100, 12, 31).toordinal()
    momentos = [
        dt.datetime.fromordinal(gerador.randint(primeiro, ultimo))
        + dt.timedelta(microseconds=gerador.randrange(86_400_000_000))
        for _ in range(300)
    ]
    momentos += [
        dt.datetime(2023, 12, 25, 23, 59, 59, 999999),
        dt.datetime(2023, 12, 26),
    ]
    fim = dt.date(2030, 1, 1)

    contagens = [du.contar(momento, fim) for momento in momentos]
    deslocadas = [du.deslocar(momento, 3) for momento in momentos]
    dias_uteis = [du.eh_dia_util(momento) for momento in momentos]

    assert contagens == du.contar(momentos, fim).to_list()
    assert deslocadas == du.deslocar(momentos, 3).to_list()
    assert dias_uteis == du.eh_dia_util(momentos).to_list()


@pytest.mark.parametrize("calendario", ["auto", "anterior", "atual"])
def test_contar_data_escalar_igual_a_data_repetida(calendario: str) -> None:
    """Data escalar numa ponta e Series na outra dá o mesmo que a data repetida.

    Com ``inicio`` escalar, o regime do modo ``"auto"`` é escolhido uma vez,
    fora do Polars. As outras pontas atravessam a transição e o 20 de novembro
    de 2024, que só é feriado na lista atual.
    """
    primeiro = dt.date(2023, 10, 1).toordinal()
    ultimo = dt.date(2025, 1, 31).toordinal()
    outras = pl.Series([dt.date.fromordinal(o) for o in range(primeiro, ultimo + 1)])
    datas = [
        dt.date(2020, 11, 20),
        dt.date(2023, 12, 22),
        dt.date(2023, 12, 25),
        dt.date(2023, 12, 26),
        DATA_ZUMBI,
    ]

    for data in datas:
        repetida = pl.Series([data] * len(outras))

        assert (
            du.contar(data, outras, calendario).to_list()
            == du.contar(repetida, outras, calendario).to_list()
        )
        assert (
            du.contar(outras, data, calendario).to_list()
            == du.contar(outras, repetida, calendario).to_list()
        )


@pytest.mark.parametrize("calendario", ["auto", "anterior", "atual"])
@pytest.mark.parametrize("ajuste", ["seguinte", "anterior"])
def test_faixa_ampla_escalar_igual_a_series(ajuste: str, calendario: str) -> None:
    """Datas de 1900 a 2200 e deslocamentos de até 40 mil dias úteis.

    Os feriados vão de 1990 a 2099: fora disso só contam os fins de semana. O
    deslocamento escalar ajusta a posição feriado a feriado até estabilizar, e
    os deslocamentos longos atravessam a lista de feriados inteira.
    """
    gerador = random.Random(20261227)
    primeiro = dt.date(1900, 1, 1).toordinal()
    ultimo = dt.date(2200, 12, 31).toordinal()
    datas = [
        dt.date.fromordinal(gerador.randint(primeiro, ultimo)) for _ in range(5_000)
    ]
    fins = [dt.date.fromordinal(gerador.randint(primeiro, ultimo)) for _ in datas]
    deslocamentos = [gerador.randint(-40_000, 40_000) for _ in datas]

    contagens = [
        du.contar(data, fim, calendario) for data, fim in zip(datas, fins, strict=True)
    ]
    deslocadas = [
        du.deslocar(data, deslocamento, ajuste, calendario)
        for data, deslocamento in zip(datas, deslocamentos, strict=True)
    ]
    dias_uteis = [du.eh_dia_util(data, calendario) for data in datas]

    serie_datas = pl.Series(datas)
    assert contagens == du.contar(serie_datas, pl.Series(fins), calendario).to_list()
    assert (
        deslocadas
        == du.deslocar(
            serie_datas, pl.Series(deslocamentos), ajuste, calendario
        ).to_list()
    )
    assert dias_uteis == du.eh_dia_util(serie_datas, calendario).to_list()


@pytest.mark.parametrize("data", [DATA_ZUMBI, "20-11-2024", "5-7-2024"])
def test_escalar_retorna_escalar(data: dt.date | str) -> None:
    """Escalar entra, escalar Python sai, também quando o texto cai no Polars."""
    assert type(du.contar(data, DIA_SEGUINTE)) is int
    assert type(du.deslocar(data, 1)) is dt.date
    assert type(du.eh_dia_util(data)) is bool


@pytest.mark.parametrize(
    "colecao", [[DATA_ZUMBI], (DATA_ZUMBI,), pl.Series([DATA_ZUMBI]), []]
)
def test_colecao_retorna_series(colecao: list | tuple | pl.Series) -> None:
    """Coleção entra, Series sai, mesmo com um só elemento ou nenhum."""
    contagem = du.contar(colecao, DIA_SEGUINTE)
    deslocada = du.deslocar(colecao, 1)
    dia_util = du.eh_dia_util(colecao)
    a_partir_de_escalar = du.deslocar(DATA_ZUMBI, [1] * len(colecao))

    assert (contagem.name, contagem.dtype) == ("dias_uteis", pl.Int64)
    assert (deslocada.name, deslocada.dtype) == ("data_ajustada", pl.Date)
    assert (dia_util.name, dia_util.dtype) == ("eh_dia_util", pl.Boolean)
    assert (a_partir_de_escalar.name, a_partir_de_escalar.dtype) == (
        "data_ajustada",
        pl.Date,
    )
    assert len(contagem) == len(deslocada) == len(dia_util) == len(colecao)


@pytest.mark.parametrize(
    "deslocamento", [True, 1.0, [1.0], [True], pl.Series([1.5]), "1"]
)
def test_deslocamento_nao_inteiro_levanta_type_error(deslocamento: object) -> None:
    """Booleano, decimal (mesmo exato) e texto não são deslocamento."""
    with pytest.raises(TypeError, match="deslocamento deve ser inteiro"):
        du.deslocar(DATA_ZUMBI, deslocamento)
    with pytest.raises(TypeError, match="deslocamento deve ser inteiro"):
        du.deslocar([DATA_ZUMBI], deslocamento)


def test_deslocar_expr_deslocamento_nao_inteiro() -> None:
    """Coluna não inteira é recusada quando o Polars monta o plano."""
    df = pl.LazyFrame({"data": [DATA_ZUMBI], "n": [1.0]})
    with pytest.raises(TypeError, match="deslocamento deve ser inteiro"):
        df.select(du.deslocar_expr("data", "n")).collect()
    with pytest.raises(TypeError, match="deslocamento deve ser inteiro"):
        du.deslocar_expr("data", True)


@pytest.mark.parametrize(
    "dtype", [pl.Int8, pl.Int16, pl.Int32, pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64]
)
def test_deslocamento_inteiro_de_qualquer_largura(dtype: pl.DataType) -> None:
    """Todo tipo inteiro desloca como ``Int64``, também em expressão."""
    deslocamentos = pl.Series([0, 1, 5, 100], dtype=dtype)
    esperado = du.deslocar(DATA_ZUMBI, deslocamentos.cast(pl.Int64)).to_list()

    assert du.deslocar(DATA_ZUMBI, deslocamentos).to_list() == esperado
    df = pl.DataFrame({"data": [DATA_ZUMBI] * 4, "n": deslocamentos})
    assert df.select(du.deslocar_expr("data", "n")).to_series().to_list() == esperado

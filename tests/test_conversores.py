import datetime as dt
import importlib
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from pyield import du

converter_datas = importlib.import_module("pyield._internal.converters").converter_datas


@pytest.mark.parametrize(
    ("texto", "esperado"),
    [
        ("05-07-24", dt.date(2024, 7, 5)),
        ("05/07/24", dt.date(2024, 7, 5)),
        ("5/7/24", dt.date(2024, 7, 5)),
        (" 05-07-24 ", dt.date(2024, 7, 5)),
        ("24-07-05", dt.date(2005, 7, 24)),
        ("05-07-00", dt.date(2000, 7, 5)),
        ("05-07-69", dt.date(2069, 7, 5)),
        ("05-07-70", dt.date(1970, 7, 5)),
        ("05-07-99", dt.date(1999, 7, 5)),
    ],
)
def test_ano_de_dois_digitos(texto: str, esperado: dt.date) -> None:
    """Ano de dois dígitos é lido como dia, mês e ano, com virada em 70."""
    assert converter_datas(texto) == esperado
    assert converter_datas([texto]).to_list() == [esperado]


@pytest.mark.parametrize(
    ("texto", "esperado"),
    [
        ("05-07-2024", dt.date(2024, 7, 5)),
        ("05/07/2024", dt.date(2024, 7, 5)),
        ("5-7-2024", dt.date(2024, 7, 5)),
        ("2024-07-05", dt.date(2024, 7, 5)),
        ("2024-07-05 10:30:00", dt.date(2024, 7, 5)),
        ("0024-07-05", dt.date(24, 7, 5)),
    ],
)
def test_ano_de_quatro_digitos(texto: str, esperado: dt.date) -> None:
    assert converter_datas([texto]).to_list() == [esperado]


@pytest.mark.parametrize("texto", ["31-02-24", "05-07-202", "05-07-02024", "05-07/24"])
def test_ano_sem_dois_nem_quatro_digitos_e_malformado(texto: str) -> None:
    """O ``%Y`` aceita ano de qualquer largura; o parse não.

    ``"31-02-24"`` não existe como dia, mês e ano e não pode virar o ISO
    ``0031-02-24``.
    """
    assert converter_datas([texto]).to_list() == [None]
    with pytest.raises(ValueError, match="Data inválida"):
        converter_datas(texto)


MENOS_3 = dt.timezone(dt.timedelta(hours=-3))
SAO_PAULO = ZoneInfo("America/Sao_Paulo")
NOVA_YORK = ZoneInfo("America/New_York")
SEXTA = dt.date(2024, 7, 5)
SABADO = dt.date(2024, 7, 6)

MOMENTOS = [
    # Sem fuso: já é de Brasília, vale a data escrita.
    (dt.datetime(2024, 7, 5, 23, 59), SEXTA),
    (dt.datetime(2024, 7, 6, 0, 1), SABADO),
    # Com o fuso de Brasília, nada muda.
    (dt.datetime(2024, 7, 5, 23, 59, tzinfo=MENOS_3), SEXTA),
    (dt.datetime.fromisoformat("2024-07-05T23:59:00-03:00"), SEXTA),
    (dt.datetime(2024, 7, 5, 23, 59, tzinfo=SAO_PAULO), SEXTA),
    # Com outro fuso, vale a data em Brasília.
    (dt.datetime(2024, 7, 6, 2, 59, tzinfo=dt.UTC), SEXTA),
    (dt.datetime(2024, 7, 6, 3, 1, tzinfo=dt.UTC), SABADO),
    (dt.datetime(2024, 7, 5, 22, 30, tzinfo=NOVA_YORK), SEXTA),
]


@pytest.mark.parametrize(("momento", "esperado"), MOMENTOS)
def test_datetime_vale_pela_data_em_brasilia(
    momento: dt.datetime, esperado: dt.date
) -> None:
    """Sem fuso, presume Brasília; com fuso, converte para Brasília.

    Escalar e coleção dão a mesma data, e ``eh_dia_util`` segue essa data.
    """
    assert converter_datas(momento) == esperado
    assert converter_datas([momento]).to_list() == [esperado]
    assert du.eh_dia_util(momento) is (esperado == SEXTA)
    assert du.eh_dia_util([momento]).to_list() == [esperado == SEXTA]


@pytest.mark.parametrize(
    ("texto", "esperado"),
    [
        ("2024-07-05 23:59:00", SEXTA),
        ("2024-07-05 23:59:00-03:00", SEXTA),
        ("2024-07-06 02:59:00+00:00", SEXTA),
        ("2024-07-06 02:59:00.123+0000", SEXTA),
        ("2024-07-06 03:01:00+00:00", SABADO),
    ],
)
def test_texto_com_hora_vale_pela_data_em_brasilia(
    texto: str, esperado: dt.date
) -> None:
    assert converter_datas(texto) == esperado
    assert converter_datas([texto]).to_list() == [esperado]


def test_coluna_polars_datetime_vale_pela_data_em_brasilia() -> None:
    """Coluna sem fuso é de Brasília; com qualquer fuso, converte para Brasília."""
    escrito = pl.Series([dt.datetime(2024, 7, 6, 2, 59)])
    utc = escrito.dt.replace_time_zone("UTC")

    assert converter_datas(escrito).to_list() == [SABADO]
    assert converter_datas(utc).to_list() == [SEXTA]
    assert converter_datas(utc.dt.convert_time_zone("Asia/Tokyo")).to_list() == [SEXTA]

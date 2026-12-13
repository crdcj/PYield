import datetime as dt
from decimal import Decimal

import pytest
import requests

from pyield import vna
from pyield.vna import _lft as lft  # noqa: PLC2701

CASAS_DECIMAIS = 6

TEXTO_BCB = """
INDICES DE TITULOS COM REMUNERACAO PELA TAXA SELIC PARA O DIA:03/06/2024
EMISSAO VENCIMENTO DATA BASE TITULO INDICE
03/02/2021 01/09/2024 01/07/2000 210100 14903,011480
30/03/2022 01/03/2025 01/07/2000 210100 14903,011480
99999999*
"""

# Trecho do arquivo de 04/01/2010, sem os espaços à direita: quebra de página
# com o cabeçalho repetido, títulos sem data-base e outro código com o mesmo
# índice da LFT.
TEXTO_BCB_2010 = """
         INDICES DE TITULOS COM REMUNERACAO PELA TAXA SELIC PARA O DIA:05/01/2010
         DATA BASE : 04/01/2010                                            FL: 01
                                    TAXA   FATOR DIARIO DE REMUNERACAO
         APURADOS NO SELIC.....  0,032927 % A.D.     1,00032927
     EMISSAO     VENCIMENTO   DATA BASE    TITULO        INDICE
     27/09/2002  15/01/2010                240100        2858,215294
     26/11/2002  20/01/2010   01/07/2000   210100        4100,231939
<BR>
                  * B A N C O  C E N T R A L  D O  B R A S I L  *
                                                                  PO/915180-PC238
         INDICES DE TITULOS COM REMUNERACAO PELA TAXA SELIC PARA O DIA:05/01/2010
         DATA BASE : 04/01/2010                                            FL: 02
     EMISSAO     VENCIMENTO   DATA BASE    TITULO        INDICE
     06/03/2009  07/03/2015   01/07/2000   210100        4100,231939
     04/05/2000  04/05/2015                235478        1541,400430
     06/09/2000  06/09/2015   01/07/2000   240100        4100,231939

 99999999* - - - - - -   F I M  D O  R E L A T O R I O   ====> PC238
"""


def test_vna_retorna_decimal_com_escala_da_fonte(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lft, "_baixar_texto", lambda _, **kwargs: TEXTO_BCB)

    resultado = vna.valor("LFT", "03-06-2024")

    assert resultado == Decimal("14903.011480")
    assert resultado.as_tuple().exponent == -CASAS_DECIMAIS


@pytest.mark.parametrize(
    ("data", "data_arquivo"),
    [
        pytest.param("03-06-2024", dt.date(2024, 5, 31), id="segunda"),
        pytest.param("01-06-2024", dt.date(2024, 5, 31), id="sabado"),
        pytest.param("31-05-2024", dt.date(2024, 5, 29), id="apos-feriado"),
        pytest.param("30-05-2024", dt.date(2024, 5, 29), id="feriado"),
    ],
)
def test_vna_busca_o_arquivo_do_dia_util_anterior(
    monkeypatch: pytest.MonkeyPatch, data: str, data_arquivo: dt.date
) -> None:
    arquivos = []

    def baixar(data_consultada: dt.date) -> str:
        arquivos.append(data_consultada)
        return TEXTO_BCB

    monkeypatch.setattr(lft, "_baixar_texto", baixar)

    assert vna.valor("LFT", data) == Decimal("14903.011480")
    assert arquivos == [data_arquivo]


def test_vna_le_relatorio_antigo_com_varias_paginas(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lft, "_baixar_texto", lambda _: TEXTO_BCB_2010)

    assert vna.valor("LFT", "05-01-2010") == Decimal("4100.231939")


def test_vna_sem_arquivo_na_fonte_retorna_nan(monkeypatch: pytest.MonkeyPatch) -> None:
    def buscar(url: str, **kwargs: object) -> requests.Response:
        resposta = requests.Response()
        resposta.status_code = 400
        resposta.url = url
        return resposta

    monkeypatch.setattr(lft.requests, "get", buscar)

    assert vna.valor("LFT", "03-06-2024").is_nan()


def test_vna_alem_do_proximo_dia_util_retorna_nan_sem_consultar(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arquivos = []

    def baixar(data_consultada: dt.date) -> str:
        arquivos.append(data_consultada)
        return TEXTO_BCB

    monkeypatch.setattr(lft, "_baixar_texto", baixar)
    monkeypatch.setattr(lft.relogio, "hoje", lambda: dt.date(2024, 5, 31))

    assert vna.valor("LFT", "03-06-2024") == Decimal("14903.011480")
    assert vna.valor("LFT", "04-06-2024").is_nan()
    assert arquivos == [dt.date(2024, 5, 31)]


def test_vna_rejeita_data_de_vigencia_do_arquivo_anterior_a_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(lft, "_baixar_texto", lambda _: TEXTO_BCB)

    with pytest.raises(ValueError, match="calendário de dias úteis diverge"):
        vna.valor("LFT", "04-06-2024")


@pytest.mark.parametrize(
    "texto",
    [
        pytest.param(
            TEXTO_BCB.replace("PARA O DIA", "PARA A DATA"), id="sem-data-de-vigencia"
        ),
        pytest.param(TEXTO_BCB.replace("210100", "210200"), id="sem-lft"),
        pytest.param('{"erros":[{"mensagem":"Erro inesperado."}]}', id="corpo-de-erro"),
    ],
)
def test_vna_rejeita_arquivo_em_formato_inesperado(
    monkeypatch: pytest.MonkeyPatch, texto: str
) -> None:
    monkeypatch.setattr(lft, "_baixar_texto", lambda _: texto)

    with pytest.raises(ValueError, match="formato inesperado"):
        vna.valor("LFT", "03-06-2024")


@pytest.mark.parametrize(
    ("data", "inicio", "fim"),
    [
        pytest.param(
            "14-12-2026", dt.date(2026, 12, 14), dt.date(2026, 12, 15), id="segunda"
        ),
        pytest.param(
            "11-12-2026", dt.date(2026, 12, 11), dt.date(2026, 12, 14), id="sexta"
        ),
        pytest.param(
            "12-12-2026", dt.date(2026, 12, 11), dt.date(2026, 12, 14), id="sabado"
        ),
        pytest.param(
            "13-12-2026", dt.date(2026, 12, 11), dt.date(2026, 12, 14), id="domingo"
        ),
        pytest.param(
            "29-05-2024", dt.date(2024, 5, 29), dt.date(2024, 5, 31), id="vespera"
        ),
        pytest.param(
            "30-05-2024", dt.date(2024, 5, 29), dt.date(2024, 5, 31), id="feriado"
        ),
    ],
)
def test_vigencia_vai_do_dia_util_ao_dia_util_seguinte(
    data: str, inicio: dt.date, fim: dt.date
) -> None:
    assert vna.vigencia("LFT", data) == (inicio, fim)


def test_vigencia_rejeita_data_em_branco() -> None:
    with pytest.raises(ValueError, match="data da vigência"):
        vna.vigencia("LFT", "  ")


def test_vna_nulo_retorna_decimal_nan() -> None:
    assert vna.valor("LFT", None).is_nan()


def test_projetado_lft_mantem_a_taxa_por_mais_de_um_dia_util() -> None:
    resultado = vna.projetado(
        "LFT", vna_base=Decimal("19905.773236"), selic="13.75%", dias_uteis=2
    )

    assert resultado == Decimal("19926.136871")


def test_projetado_lft_usa_o_fator_diario_de_oito_casas() -> None:
    # 13,65% ao ano equivale ao fator diário 1,00050788 publicado pelo BCB.
    resultado = vna.projetado("LFT", vna_base=Decimal("1000"), selic="13.65%")

    assert resultado == Decimal("1000.507880")


def test_projetado_lft_sem_dias_uteis_retorna_base_truncada() -> None:
    resultado = vna.projetado(
        "LFT", vna_base=Decimal("19905.7732369"), selic="13.75%", dias_uteis=0
    )

    assert resultado == Decimal("19905.773236")


def test_projetado_lft_nao_recebe_data() -> None:
    with pytest.raises(ValueError, match="não recebe data"):
        vna.projetado("LFT", "21-09-2026", Decimal("19905.773236"), selic="13.65%")


def test_projetado_lft_valida_dias_uteis() -> None:
    with pytest.raises(TypeError, match="dias_uteis"):
        vna.projetado("LFT", vna_base=1000, selic="13.65%", dias_uteis=1.5)
    with pytest.raises(ValueError, match="dias_uteis"):
        vna.projetado("LFT", vna_base=1000, selic="13.65%", dias_uteis=-1)


def test_projetado_mensal_rejeita_dias_uteis() -> None:
    with pytest.raises(ValueError, match="dias_uteis"):
        vna.projetado("NTN-B", "30-06-2026", 4731.856412, "0.45%", dias_uteis=2)


def test_projetado_lft_sem_taxa_ou_base_retorna_nan() -> None:
    assert vna.projetado("LFT", vna_base=1000).is_nan()
    assert vna.projetado("LFT", selic="13.65%").is_nan()

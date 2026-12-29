"""Última divulgação do IGP-M com a página e a planilha reais da FGV IBRE."""

import datetime as dt
from decimal import Decimal
from pathlib import Path

import pytest
import requests

import pyield as yd
from pyield._internal.excel import ler_sem_cabecalho  # noqa: PLC2701
from pyield.igpm import _divulgacao as fgv  # noqa: PLC2701

_DADOS = Path(__file__).parent / "data"
_PAGINA = (_DADOS / "press_releases_2026-12-29.html").read_bytes()
_PLANILHA = (_DADOS / "IGP-M_FGV_complemento_Dez26.xls").read_bytes()


def _resposta(conteudo: bytes) -> requests.Response:
    resposta = requests.Response()
    resposta.status_code = 200
    resposta._content = conteudo
    return resposta


def test_ultima_divulgacao_com_respostas_reais(monkeypatch):
    urls = []

    def enviar(self, requisicao, **kwargs):
        urls.append(requisicao.url)
        return _resposta(_PLANILHA if requisicao.url.endswith(".xls") else _PAGINA)

    monkeypatch.setattr(requests.Session, "send", enviar)

    assert yd.igpm.ultima_divulgacao() == fgv.DivulgacaoIGPM(
        competencia=dt.date(2026, 12, 1), taxa=Decimal("0.0043")
    )
    assert urls == [
        "https://portalibre.fgv.br/press-releases?term_node_tid_depth=94",
        "https://portalibre.fgv.br/system/files/divulgacao/releases/"
        "mat-complementar/2026-12/IGP-M_FGV_complemento_Dez26.xls",
    ]


def test_deflacao_preserva_sinal_e_quatro_casas():
    # Junho de 2026: -0,50%, gravado como -0.005 na planilha.
    df = fgv._parsear_planilha(_PLANILHA)
    ate_junho = df.head(df["data"].to_list().index("2026-06-14 00:00:00") + 1)

    divulgacao = fgv._processar_planilha(ate_junho)

    assert divulgacao.competencia == dt.date(2026, 6, 1)
    assert str(divulgacao.taxa) == "-0.0050"


def test_pagina_sem_planilha(monkeypatch):
    monkeypatch.setattr(
        requests.Session, "send", lambda *_, **__: _resposta(b"<html></html>")
    )
    with pytest.raises(ValueError, match="não encontrada"):
        yd.igpm.ultima_divulgacao()


def test_tabela_de_12_meses_nao_e_lida_como_mensal(monkeypatch):
    acumulado = ler_sem_cabecalho(_PLANILHA).select(
        column_1="column_7", column_2="column_8"
    )
    monkeypatch.setattr(fgv, "ler_sem_cabecalho", lambda _: acumulado)
    with pytest.raises(ValueError, match="Colunas inesperadas"):
        fgv._parsear_planilha(b"")

from decimal import Decimal
from io import BytesIO
from types import SimpleNamespace
from zipfile import ZipFile

import pytest
import requests

import pyield as yd
from pyield.tpf.titulos import _lft_vna as _lft  # noqa: PLC2701
from pyield.tpf.titulos import _ntnb_vna as _ntnb  # noqa: PLC2701
from pyield.tpf.titulos import _ntnc_vna as _ntnc  # noqa: PLC2701
from pyield.tpf.titulos import _vna_ntnb_ntnc  # noqa: PLC2701
from tests.vna.test_lft import TEXTO_BCB

TOTAL_REQUISICOES = 7
TOTAL_DOWNLOADS_VNA = 4


def _planilha(aba: str, valor: int) -> bytes:
    """Cria uma planilha sintética para exercitar o leitor Excel real."""
    arquivo = BytesIO()
    with ZipFile(arquivo, "w") as zip_file:
        zip_file.writestr(
            "_rels/.rels",
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" '
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
            'Target="xl/workbook.xml"/></Relationships>',
        )
        zip_file.writestr(
            "[Content_Types].xml",
            '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
            '<Default Extension="xml" ContentType="application/xml"/>'
            '<Override PartName="/xl/workbook.xml" '
            'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
            "</Types>",
        )
        zip_file.writestr(
            "xl/workbook.xml",
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            f'<sheets><sheet name="{aba}" sheetId="1" r:id="rId1"/></sheets></workbook>',
        )
        zip_file.writestr(
            "xl/_rels/workbook.xml.rels",
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" '
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
            'Target="worksheets/sheet1.xml"/></Relationships>',
        )
        zip_file.writestr(
            "xl/worksheets/sheet1.xml",
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            '<sheetData><row r="1">'
            '<c r="A1" t="inlineStr"><is><t>2025-12-15</t></is></c>'
            f'<c r="B1"><v>{valor}</v></c><c r="C1"><v>1</v></c>'
            "</row></sheetData></worksheet>",
        )
    return arquivo.getvalue()


@pytest.mark.parametrize(("titulo", "modulo"), [("NTN-B", _ntnb), ("NTN-C", _ntnc)])
@pytest.mark.parametrize("operacao", ["valor", "historico", "ultimo"])
def test_consultas_mensais_baixam_dados_a_cada_chamada(
    monkeypatch, titulo, modulo, operacao
):
    downloads = []

    def buscar(url):
        downloads.append(url)
        assert url == modulo._URL_ARQUIVO
        return _planilha(
            "NTNB" if titulo == "NTN-B" else "NTN-C",
            len(downloads) * 2,
        )

    monkeypatch.setattr(_vna_ntnb_ntnc, "_buscar_conteudo", buscar)
    vencimento = ("01-01-2031",) if titulo == "NTN-C" else ()

    def consultar():
        funcao = getattr(modulo, operacao)
        if operacao == "valor":
            return funcao("15-12-2025", *vencimento)
        return funcao(*vencimento).item(0, "vna")

    assert consultar() == Decimal(2)
    assert consultar() == Decimal(4)
    assert consultar() == Decimal(6)
    assert consultar() == Decimal(8)
    assert len(downloads) == TOTAL_DOWNLOADS_VNA
    assert set(downloads) == {modulo._URL_ARQUIVO}


def test_lft_baixa_a_cada_consulta_e_propaga_erro(monkeypatch):
    chamadas = []
    falhar = False

    def buscar(url, **kwargs):
        chamadas.append(url)
        if falhar:
            raise requests.HTTPError("falha de atualização")
        texto = TEXTO_BCB.replace("14903,011480", f"{len(chamadas)},000000")
        return SimpleNamespace(
            text=texto, status_code=200, raise_for_status=lambda: None
        )

    monkeypatch.setattr(_lft.requests, "get", buscar)
    assert yd.lft.vna.valor("31-05-2024") == Decimal(1)
    assert yd.lft.vna.valor("29-05-2024") == Decimal(2)
    assert yd.lft.vna.valor("31-05-2024") == Decimal(3)
    assert yd.lft.vna.valor("31-05-2024") == Decimal(4)
    assert yd.lft.vna.valor("29-05-2024") == Decimal(5)
    falhar = True
    with pytest.raises(requests.HTTPError, match="falha"):
        yd.lft.vna.valor("31-05-2024")
    falhar = False
    assert yd.lft.vna.valor("31-05-2024") == Decimal(7)
    assert len(chamadas) == TOTAL_REQUISICOES


@pytest.mark.parametrize(
    "funcao",
    [
        yd.ntnb.vna.valor,
        yd.ntnb.vna.historico,
        yd.ntnb.vna.ultimo,
        yd.ntnb.vna.contexto,
        yd.ipca.calendario,
        yd.igpm.calendario,
    ],
)
def test_parametro_atualizar_removido(funcao):
    with pytest.raises(TypeError, match="atualizar"):
        funcao(atualizar=True)

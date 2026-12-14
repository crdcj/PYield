import datetime as dt
import importlib
import json
from pathlib import Path

import polars as pl
import pytest
import requests
from polars import selectors as cs

import pyield as yd

modulo_leiloes = importlib.import_module("pyield.tpf._leiloes_tn")

DIRETORIO_DADOS = Path(__file__).parent / "data"
CAMINHO_JSON = DIRETORIO_DADOS / "leilao_20251023.json"
CAMINHO_JSON_20260616 = DIRETORIO_DADOS / "leilao_20260616.json"
CAMINHO_PARQUET = DIRETORIO_DADOS / "leilao_20251023.parquet"

# PTAX dos dias 22, 23 e 24/10/2025 usada na geração do Parquet de referência
DF_PTAX_REFERENCIA = pl.DataFrame(
    {
        "data_ref": [
            dt.date(2025, 10, 22),
            dt.date(2025, 10, 23),
            dt.date(2025, 10, 24),
        ],
        "ptax": [5.3898, 5.384, 5.3797],
    },
    schema={"data_ref": pl.Date, "ptax": pl.Float64},
)


def test_pipeline_leiloes_por_data(monkeypatch):
    """tpf.leiloes() com monkeypatch deve produzir o parquet de referência."""
    monkeypatch.setattr(
        modulo_leiloes,
        "_buscar_dados_leiloes",
        lambda *_, **__: json.loads(CAMINHO_JSON.read_bytes()),
    )
    monkeypatch.setattr(
        modulo_leiloes,
        "_buscar_ptax",
        lambda *_, **__: DF_PTAX_REFERENCIA,
    )
    resultado = yd.tpf.leiloes(data="23-10-2025")
    assert resultado.equals(pl.read_parquet(CAMINHO_PARQUET))


def test_leiloes_falha_da_ptax_deixa_dv01_usd_nulo(monkeypatch):
    """Falha na consulta da PTAX não derruba os leilões: só o DV01 em USD fica nulo."""
    monkeypatch.setattr(
        modulo_leiloes,
        "_buscar_dados_leiloes",
        lambda *_, **__: json.loads(CAMINHO_JSON.read_bytes()),
    )

    def _falhar(*_, **__):
        raise requests.ConnectionError("SGS indisponível")

    monkeypatch.setattr(modulo_leiloes, "_buscar_ptax", _falhar)
    resultado = yd.tpf.leiloes(data="23-10-2025")
    sem_ptax = cs.by_name("ptax") | cs.ends_with("_usd")
    referencia = pl.read_parquet(CAMINHO_PARQUET)
    assert resultado.select(pl.all_horizontal(sem_ptax.is_null().all())).item()
    assert resultado.select(~sem_ptax).equals(referencia.select(~sem_ptax))


def test_pipeline_leiloes_com_ptax_decimal_do_sgs(monkeypatch):
    """A PTAX Decimal deve preservar o contrato e os cálculos dos leilões."""
    sgs = importlib.import_module("pyield.bc.sgs")
    monkeypatch.setattr(
        modulo_leiloes,
        "_buscar_dados_leiloes",
        lambda *_, **__: json.loads(CAMINHO_JSON.read_bytes()),
    )
    monkeypatch.setattr(
        sgs,
        "_chamar_api",
        lambda _: [
            {"data": "22/10/2025", "valor": "5.3898"},
            {"data": "23/10/2025", "valor": "5.384"},
            {"data": "24/10/2025", "valor": "5.3797"},
        ],
    )

    resultado = yd.tpf.leiloes(data="23-10-2025")

    assert resultado.schema["ptax"] == pl.Float64
    assert resultado.equals(pl.read_parquet(CAMINHO_PARQUET))


def test_leiloes_processa_colunas_novas(monkeypatch):
    """Colunas novas da API do Tesouro devem ser expostas no DataFrame final."""
    monkeypatch.setattr(
        modulo_leiloes,
        "_buscar_dados_leiloes",
        lambda *_, **__: json.loads(CAMINHO_JSON_20260616.read_bytes()),
    )
    monkeypatch.setattr(
        modulo_leiloes,
        "_buscar_ptax",
        lambda *_, **__: pl.DataFrame(
            {
                "data_ref": [dt.date(2026, 6, 16)],
                "ptax": [5.078],
            },
            schema={"data_ref": pl.Date, "ptax": pl.Float64},
        ),
    )

    resultado = yd.tpf.leiloes(data="16-06-2026")
    linha_lft = resultado.filter(
        pl.col("titulo") == "LFT",
        pl.col("data_vencimento") == dt.date(2032, 6, 1),
    ).row(0, named=True)
    quantidade_liquidada_1v = 1_000_000
    quantidade_liquidada_2v = 3_000

    assert resultado["tipo_ocorrencia"].unique().to_list() == ["Ordinário"]
    assert linha_lft["quantidade_liquidada_1v"] == quantidade_liquidada_1v
    assert linha_lft["quantidade_liquidada_2v"] == quantidade_liquidada_2v


def test_leiloes_inicio_filtra_localmente(monkeypatch):
    """inicio aplica o recorte por data_1v."""
    dados_23 = json.loads(CAMINHO_JSON.read_bytes())
    dados_28 = [{**registro, "data_leilao": "28/10/2025"} for registro in dados_23]
    monkeypatch.setattr(
        modulo_leiloes,
        "_buscar_dados_leiloes",
        lambda *_, **__: dados_23 + dados_28,
    )
    monkeypatch.setattr(
        modulo_leiloes,
        "_buscar_ptax",
        lambda *_, **__: pl.DataFrame(
            {
                "data_ref": [
                    dt.date(2025, 10, 24),
                    dt.date(2025, 10, 27),
                    dt.date(2025, 10, 28),
                ],
                "ptax": [5.37, 5.36, 5.35],
            },
            schema={"data_ref": pl.Date, "ptax": pl.Float64},
        ),
    )

    resultado = yd.tpf.leiloes(inicio="24-10-2025")

    assert resultado["data_1v"].unique().to_list() == [dt.date(2025, 10, 28)]


def test_leiloes_pu_zerado_na_fonte(monkeypatch):
    """PU médio 0 é recalculado antes do financeiro ofertado; PU mínimo 0 é nulo."""
    registros = json.loads(CAMINHO_JSON.read_bytes())
    registro = next(r for r in registros if r["quantidade_aceita"] > 0)
    registro = {
        **registro,
        "pu_medio": 0,
        "pu_minimo": 0,
        "oferta": registro["quantidade_aceita"] * 2,
    }
    monkeypatch.setattr(
        modulo_leiloes, "_buscar_dados_leiloes", lambda *_, **__: [registro]
    )
    monkeypatch.setattr(
        modulo_leiloes, "_buscar_ptax", lambda *_, **__: DF_PTAX_REFERENCIA
    )

    linha = yd.tpf.leiloes(data="23-10-2025").row(0, named=True)
    pu_calculado = registro["financeiro_aceito"] / registro["quantidade_aceita"]

    assert linha["pu_minimo"] is None
    assert linha["tipo_pu_medio"] == "calculado"
    assert linha["pu_medio"] == pytest.approx(pu_calculado, abs=1e-6)
    assert linha["financeiro_ofertado_1v"] == round(
        registro["oferta"] * linha["pu_medio"], 2
    )


def test_leiloes_rejeita_modos_temporais_ambiguos():
    with pytest.raises(ValueError, match="data não pode ser combinado"):
        yd.tpf.leiloes(data="23-10-2025", inicio="01-10-2025")

    with pytest.raises(ValueError, match="fim só pode ser usado"):
        yd.tpf.leiloes(fim="23-10-2025")

    with pytest.raises(ValueError, match="inicio deve ser menor"):
        yd.tpf.leiloes(inicio="24-10-2025", fim="23-10-2025")


def test_leiloes_rejeita_chave_obrigatoria_ausente(monkeypatch):
    """Chave obrigatória ausente na API deve gerar erro, não coluna nula."""
    registros = json.loads(CAMINHO_JSON.read_bytes())
    sem_vencimento = [
        {k: v for k, v in r.items() if k != "vencimento"} for r in registros
    ]
    monkeypatch.setattr(
        modulo_leiloes, "_buscar_dados_leiloes", lambda *_, **__: sem_vencimento
    )

    with pytest.raises(ValueError, match=r"chaves obrigatórias: \['vencimento'\]"):
        yd.tpf.leiloes(data="23-10-2025")


def test_leiloes_sequencia_de_datas_ordena_e_remove_repetidas(monkeypatch):
    """Datas repetidas ou fora de ordem não duplicam nem desordenam o resultado."""
    dados_23 = json.loads(CAMINHO_JSON.read_bytes())
    dados_por_data = {
        dt.date(2025, 10, 23): dados_23,
        dt.date(2025, 10, 28): [
            {**registro, "data_leilao": "28/10/2025"} for registro in dados_23
        ],
    }
    monkeypatch.setattr(
        modulo_leiloes,
        "_buscar_dados_leiloes",
        lambda data_leilao=None, **__: dados_por_data[data_leilao],
    )
    monkeypatch.setattr(
        modulo_leiloes, "_buscar_ptax", lambda *_, **__: DF_PTAX_REFERENCIA
    )

    resultado = yd.tpf.leiloes(data=["28-10-2025", "23-10-2025", "28-10-2025"])

    assert resultado["data_1v"].is_sorted()
    assert resultado.height == 2 * len(dados_23)

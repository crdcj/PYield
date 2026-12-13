"""Parte do VNA compartilhada pela NTN-B e pela NTN-C.

Os dois títulos têm VNA de vigência mensal, corrigido por um índice de preços
(IPCA na NTN-B, IGP-M na NTN-C), e seguem a mesma metodologia. Este módulo
reúne o que não depende do título: a leitura das planilhas do Tesouro
Nacional, as fórmulas de cálculo e a montagem do contexto da vigência. As
funções públicas e suas docstrings ficam em ``_ntnb_vna`` e ``_ntnc_vna``.
A LFT não usa este módulo.
"""

import datetime as dt
from collections.abc import Callable
from decimal import ROUND_HALF_EVEN, Decimal, localcontext
from typing import Literal

import polars as pl
import requests

from pyield import igpm, ipca
from pyield._internal.converters import converter_datas
from pyield._internal.excel import ler_sem_cabecalho
from pyield._internal.numbers import converter_taxa, para_decimal, truncar_decimal
from pyield._internal.retry import requisitar
from pyield._internal.types import DateLike

TIPO_VNA = pl.Decimal(precision=18, scale=6)
PRECISAO_CALCULO = 28
VNA_ORIGINAL = Decimal("1000")
_ESQUEMA_CONTEXTO = {
    "titulo": pl.String,
    "data": pl.Date,
    "inicio_vigencia": pl.Date,
    "fim_vigencia": pl.Date,
    "competencia": pl.Date,
    "competencia_anterior": pl.Date,
    "vna_base": pl.Decimal(18, 6),
    "vna_fim": pl.Decimal(18, 6),
    "indice_anterior": pl.Decimal(18, 2),
    "indice_atual": pl.Decimal(18, 2),
    "origem_indice": pl.String,
    "inflacao": pl.Decimal(38, 4),
    "situacao_inflacao": pl.String,
    "origem_inflacao": pl.String,
    "pendencias": pl.List(pl.String),
}


def _buscar_conteudo(url: str) -> bytes:
    """Busca o conteúdo bruto de uma URL do Tesouro Nacional."""
    resposta = requisitar(requests.get, url, timeout_leitura=5)
    return resposta.content


def baixar_planilha(url_arquivo: str) -> bytes:
    """Baixa a planilha pelo link permanente da publicação."""
    return _buscar_conteudo(url_arquivo)


def ler_planilha(conteudo: bytes, aba: str) -> pl.DataFrame:
    """Lê uma aba da planilha sem interpretar seu domínio."""
    return ler_sem_cabecalho(conteudo, aba)


def expressao_data() -> pl.Expr:
    """Converte a primeira coluna textual das planilhas em data."""
    return pl.col("column_1").str.to_datetime(strict=False).dt.date()


def expressao_vna(coluna: str) -> pl.Expr:
    """Converte o VNA da planilha, inclusive células de texto no formato BR.

    A conversão é estrita: aplique-a somente às linhas com data válida, para
    que um valor ilegível gere erro em vez de ser descartado em silêncio.
    """
    texto = pl.col(coluna).cast(pl.String).str.strip_chars()
    return (
        pl.when(texto.str.contains(",", literal=True))
        .then(
            texto.str.replace_all(".", "", literal=True).str.replace(
                ",", ".", literal=True
            )
        )
        .otherwise(texto)
        .cast(TIPO_VNA)
    )


def calcular_base(
    vna_base: float | Decimal,
    indice_base: float | Decimal,
    indice_atual: float | Decimal,
) -> Decimal:
    """Aplica ``T6(vna_base * T16(indice_atual / indice_base))``.

    Primitiva interna; as origens e a documentação pública ficam em
    ``calcular_base`` de cada título. Não trunca a base de entrada, preservando
    o ajuste de emissão da série de NTN-C de 2002/2006.
    """
    base = para_decimal(vna_base)
    inicial = para_decimal(indice_base)
    atual = para_decimal(indice_atual)
    if not base.is_finite() or base <= 0:
        raise ValueError("O VNA-base deve ser positivo e finito.")
    if not inicial.is_finite() or inicial <= 0:
        raise ValueError("O índice-base deve ser positivo e finito.")
    if not atual.is_finite() or atual <= 0:
        raise ValueError("O índice atual deve ser positivo e finito.")
    with localcontext(prec=PRECISAO_CALCULO):
        fator = truncar_decimal(atual / inicial, 16)
        return truncar_decimal(base * fator, 6)


def calcular_vna_realizado(
    vna_base: float | Decimal,
    indice_anterior: float | Decimal,
    indice_atual: float | Decimal,
    dias: int,
    dias_periodo: int,
) -> Decimal:
    """Aplica ``T6(T6(vna_base) * T16(indice_atual / indice_anterior) ** T14(d / n))``.

    Primitiva interna; a documentação pública fica em ``realizado`` de cada título.
    """
    anterior = para_decimal(indice_anterior)
    atual = para_decimal(indice_atual)
    if not anterior.is_finite() or anterior <= 0:
        raise ValueError("O índice anterior deve ser positivo e finito.")
    if not atual.is_finite() or atual <= 0:
        raise ValueError("O índice atual deve ser positivo e finito.")
    with localcontext(prec=PRECISAO_CALCULO):
        base = truncar_decimal(vna_base, 6)
        fator = truncar_decimal(atual / anterior, 16)
    return aplicar_pro_rata(base, fator, dias, dias_periodo)


def obter_vna_realizado(
    df: pl.DataFrame,
    data: dt.date,
    inicio: dt.date,
    fim: dt.date,
    indices: pl.DataFrame,
    *,
    calcular_base_serie: Callable[[Decimal], Decimal],
) -> Decimal:
    """Obtém o VNA realizado de uma data com os números-índice da vigência.

    O VNA-base é o publicado no início da vigência; depois do último VNA-base
    publicado, é calculado com ``calcular_base_serie(indice_anterior)``, a mesma
    regra do VNA mensal. ``indice_atual`` é o da competência do início da
    vigência. O VNA do fim da vigência não participa do cálculo.

    Retorna ``Decimal('NaN')`` se faltar um número-índice necessário ou se o
    início da vigência estiver ausente dentro do intervalo publicado.
    """
    competencia = inicio.replace(day=1)
    anterior = (competencia - dt.timedelta(days=1)).replace(day=1)
    por_competencia = dict(indices.select("competencia", "indice").iter_rows())
    if anterior not in por_competencia:
        return Decimal("NaN")
    indice_anterior = por_competencia[anterior]
    base = df.filter(pl.col("data") == inicio)
    if base.height == 1:
        vna_base = para_decimal(base.item(0, "vna"))
    elif df.filter(pl.col("data") > inicio).is_empty():
        vna_base = calcular_base_serie(indice_anterior)
    else:
        return Decimal("NaN")
    if data == inicio:
        return vna_base
    if competencia not in por_competencia:
        return Decimal("NaN")
    return calcular_vna_realizado(
        vna_base,
        indice_anterior,
        por_competencia[competencia],
        (data - inicio).days,
        (fim - inicio).days,
    )


def aplicar_pro_rata(
    vna_base: Decimal,
    fator: Decimal,
    dias: int,
    dias_periodo: int,
) -> Decimal:
    """Calcula ``T6(vna_base * fator ** T14(dias / dias_periodo))``."""
    if not vna_base.is_finite() or vna_base <= 0:
        raise ValueError("O VNA-base deve ser positivo.")
    if not fator.is_finite() or fator <= 0:
        raise ValueError("A variação deve ser maior que -100%.")

    with localcontext(prec=PRECISAO_CALCULO):
        expoente = truncar_decimal(Decimal(dias) / dias_periodo, 14)
        return truncar_decimal(vna_base * fator**expoente, 6)


def calcular_vna_projetado(
    vna_base: Decimal,
    inflacao: Decimal,
    dias: int,
    dias_periodo: int,
) -> Decimal:
    """Aplica ao VNA projetado as precisões intermediárias definidas pela STN.

    VNA-base T-6, projeção decimal A-4 (A-2 percentual, meio para o par), expoente
    T-14 e resultado T-6.
    """
    with localcontext(prec=PRECISAO_CALCULO):
        base = truncar_decimal(vna_base, 6)
        projecao = inflacao.quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)
        return aplicar_pro_rata(base, 1 + projecao, dias, dias_periodo)


def montar_contexto(
    titulo: Literal["NTN-B", "NTN-C"],
    data: DateLike,
    vigencia: tuple[dt.date, dt.date],
    historico: Callable[[], pl.DataFrame],
    inflacao_projetada: float | Decimal | str | None,
) -> pl.DataFrame:
    """Monta o contexto da vigência mensal de um título.

    Primitiva interna; a documentação pública fica em ``contexto`` de cada
    título. ``historico`` só é chamado depois de validada a projeção.
    """
    inicio, fim = vigencia
    projecao = None
    if inflacao_projetada is not None:
        projecao = para_decimal(converter_taxa(inflacao_projetada))
        if not projecao.is_finite() or projecao <= -1:
            raise ValueError("A projeção deve ser finita e maior que -1.")

    dados = dict(historico().select("data", "vna").iter_rows())
    vna_base = dados.get(inicio)
    competencia = inicio.replace(day=1)
    competencia_anterior = (competencia - dt.timedelta(days=1)).replace(day=1)
    indexador = ipca if titulo == "NTN-B" else igpm
    inflacao = indexador.taxa(competencia)
    if inflacao.is_finite():
        situacao = "realizado"
        origem = "IBGE" if titulo == "NTN-B" else "SGS/BCB"
    else:
        inflacao = projecao
        situacao = "projetado" if projecao is not None else "indisponivel"
        origem = "informada" if projecao is not None else None
    indices = indexador.indice_serie(competencia_anterior, competencia).select(
        indice_anterior=pl.col("indice")
        .filter(pl.col("competencia") == competencia_anterior)
        .first(),
        indice_atual=pl.col("indice")
        .filter(pl.col("competencia") == competencia)
        .first(),
    )
    origem_indice = None
    if indices.row(0) != (None, None):
        origem_indice = "IBGE" if titulo == "NTN-B" else "SGS/BCB"
    pendencias = []
    if vna_base is None:
        pendencias.append("vna_base_indisponivel")
    if inflacao is None:
        pendencias.append("inflacao_indisponivel")
    escala = 4 if inflacao is None else max(0, -int(inflacao.as_tuple().exponent))
    return pl.DataFrame(
        [
            {
                "titulo": titulo,
                "data": converter_datas(data),
                "inicio_vigencia": inicio,
                "fim_vigencia": fim,
                "competencia": competencia,
                "competencia_anterior": competencia_anterior,
                "vna_base": vna_base,
                "vna_fim": dados.get(fim),
                **indices.row(0, named=True),
                "origem_indice": origem_indice,
                "inflacao": inflacao,
                "situacao_inflacao": situacao,
                "origem_inflacao": origem,
                "pendencias": pendencias,
            }
        ],
        schema=_ESQUEMA_CONTEXTO
        | indices.schema
        | {"inflacao": pl.Decimal(38, escala)},
    )

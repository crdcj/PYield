"""Uma retentativa curta no transporte, sem repetir parsing ou processamento."""

import logging
import os
import random
import threading
import time
from email.utils import parsedate_to_datetime
from http import HTTPStatus
from typing import Literal

import requests

logger = logging.getLogger(__name__)
_TIMEOUT_CONEXAO_SEGUNDOS = 5
_FATOR_TIMEOUT_LEITURA_RETRY = 2
_ESPERA_MINIMA = 0.5
_ESPERA_MAXIMA = 1.0
_STATUS_HTTP_TRANSITORIOS = {502, 503, 504}
_OCIOSIDADE_MAXIMA_SEGUNDOS = 60


class _EstadoThread(threading.local):
    """Sessão HTTP da thread, com o processo e o instante do último uso."""

    sessao: requests.Session
    pid: int | None = None
    ultimo_uso = 0.0


_estado = _EstadoThread()


def _obter_sessao() -> requests.Session:
    """Reutiliza a sessão da thread para aproveitar conexões já abertas.

    ``requests.Session`` não garante uso seguro entre threads, e um processo criado
    por ``fork`` não pode dividir conexões com o pai. Depois de um período ociosa, a
    sessão é trocada, porque a rede pode ter derrubado a conexão sem avisar.
    """
    agora = time.monotonic()
    ociosidade = agora - _estado.ultimo_uso
    if _estado.pid != os.getpid() or ociosidade > _OCIOSIDADE_MAXIMA_SEGUNDOS:
        _estado.sessao = requests.Session()
        _estado.pid = os.getpid()
    _estado.ultimo_uso = agora
    return _estado.sessao


def _segundos_retry_after(valor: str) -> float | None:
    try:
        if valor.strip().isdecimal():
            return float(valor)
        data = parsedate_to_datetime(valor)
        if data.tzinfo is not None:
            return max(0.0, data.timestamp() - time.time())
    except (ValueError, TypeError, OverflowError):
        return None
    return None


def _espera_apos_falha(erro: Exception) -> float | None:
    if isinstance(erro, requests.exceptions.SSLError):
        return None
    espera = random.uniform(_ESPERA_MINIMA, _ESPERA_MAXIMA)
    if isinstance(erro, requests.HTTPError):
        resposta = erro.response
        if resposta is None or resposta.status_code not in _STATUS_HTTP_TRANSITORIOS:
            return None
        retry_after = resposta.headers.get("Retry-After")
        if retry_after is not None:
            segundos = _segundos_retry_after(retry_after)
            if segundos is None or segundos > _ESPERA_MAXIMA:
                return None
            espera = max(espera, segundos)
    return espera


def requisitar(
    url: str,
    *,
    timeout_leitura: float,
    metodo: Literal["get", "post"] = "get",
    sessao: requests.Session | None = None,
    **kwargs,
) -> requests.Response:
    """Aplica retry leve a uma consulta HTTP explicitamente segura de repetir.

    As conexões são reutilizadas entre chamadas da mesma thread, sem guardar
    respostas nem cookies. ``sessao`` substitui a sessão da thread quando a fonte
    exige configuração própria de transporte.

    O chamador informa apenas o timeout de leitura da primeira tentativa; a
    retentativa usa o dobro. O padrão é 5 segundos; valores maiores exigem medição
    da fonte. O timeout de conexão é fixo em 5 segundos. Apenas envio, download e
    status HTTP participam da retentativa; o corpo é processado pelo chamador.

    Há no máximo duas tentativas. Repete somente falhas transitórias de
    comunicação ou HTTP 502/503/504. Retry-After inválido ou superior a um
    segundo impede a retentativa. A segunda falha é propagada, preservando a
    exceção do transporte.
    """

    def baixar(timeout: float) -> requests.Response:
        sessao_atual = sessao or _obter_sessao()
        sessao_atual.cookies.clear()
        enviar = getattr(sessao_atual, metodo)
        resposta = enviar(url, timeout=(_TIMEOUT_CONEXAO_SEGUNDOS, timeout), **kwargs)
        resposta.raise_for_status()
        if resposta.status_code == HTTPStatus.NOT_MODIFIED:
            # Sem requisição condicional, 304 é resposta inválida da fonte.
            raise requests.HTTPError(
                f"304 Not Modified sem requisição condicional para url: {url}",
                response=resposta,
            )
        return resposta

    try:
        return baixar(timeout_leitura)
    except (
        requests.ConnectionError,
        requests.Timeout,
        requests.exceptions.ChunkedEncodingError,
        requests.HTTPError,
        ConnectionError,
        TimeoutError,
    ) as erro:
        espera = _espera_apos_falha(erro)
        if espera is None:
            raise
        logger.warning(
            "Falha transitória no download (%s). Última tentativa em %.2f segundos.",
            type(erro).__name__,
            espera,
        )
        time.sleep(espera)
    return baixar(timeout_leitura * _FATOR_TIMEOUT_LEITURA_RETRY)

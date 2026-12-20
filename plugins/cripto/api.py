"""Cliente da API pública de dados de mercado da Binance (sem chave)."""

import logging
import os
from datetime import datetime, timezone

import requests

log = logging.getLogger(__name__)

URL = os.getenv("CRIPTO_API_URL", "https://data-api.binance.vision/api/v3/klines")
INTERVALO = "1h"
LIMITE = 1000


def buscar_candles(simbolo, desde, agora=None):
    """Devolve os candles JÁ FECHADOS abertos a partir de `desde`, paginando."""
    agora_ms = int((agora or datetime.now(timezone.utc)).timestamp() * 1000)
    inicio = int(desde.timestamp() * 1000)
    candles = []

    while True:
        resposta = requests.get(
            URL,
            params={"symbol": simbolo, "interval": INTERVALO, "startTime": inicio, "limit": LIMITE},
            timeout=30,
        )
        resposta.raise_for_status()
        pagina = resposta.json()
        # posição 0 = abertura (ms), posição 6 = fechamento (ms)
        candles.extend(c for c in pagina if c[6] < agora_ms)
        if len(pagina) < LIMITE:
            break
        inicio = pagina[-1][0] + 1

    log.info("%s: %d candles fechados recebidos", simbolo, len(candles))
    return candles

"""Configuração compartilhada pelas DAGs."""

import os
from datetime import timedelta

from airflow.datasets import Dataset

from cripto.callbacks import ao_falhar, ao_tentar_novamente

SIMBOLOS = [s.strip() for s in os.getenv("CRIPTO_SIMBOLOS", "BTCUSDT").split(",") if s.strip()]
SILVER = Dataset("postgres://postgres-analytics/cripto/silver/candles")

DEFAULT_ARGS = {
    "owner": "time-de-dados",
    "retries": 3,
    "retry_delay": timedelta(seconds=20),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=5),
    "on_retry_callback": ao_tentar_novamente,
    "on_failure_callback": ao_falhar,
}

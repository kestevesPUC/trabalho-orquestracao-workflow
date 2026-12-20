"""
### Indicadores e alertas (Silver → Gold)

Disparada por evento: roda quando `cripto_ingestao` publica o Dataset da Silver.
Calcula médias móveis, RSI e Bandas de Bollinger e registra alertas de cruzamento.
"""

import logging

import pendulum
from airflow.decorators import dag, task

from cripto import repositorio
from cripto.comum import DEFAULT_ARGS, SILVER, SIMBOLOS

log = logging.getLogger(__name__)


@dag(
    dag_id="cripto_indicadores",
    schedule=[SILVER],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["cripto", "gold"],
    doc_md=__doc__,
)
def cripto_indicadores():
    @task
    def atualizar_gold(simbolo):
        return {"simbolo": simbolo, **repositorio.atualizar_gold(simbolo)}

    @task
    def resumir(resultados):
        for r in resultados:
            log.info("%(simbolo)s: %(indicadores)d linhas na Gold, %(alertas)d alertas novos", r)

    resumir(atualizar_gold.expand(simbolo=SIMBOLOS))


cripto_indicadores()

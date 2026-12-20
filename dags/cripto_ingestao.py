"""
### Ingestão de cotações (Bronze → Silver)

Roda a cada hora. Para cada ativo, busca só os candles posteriores à marca d'água,
grava na Bronze e promove para a Silver. Ao final publica o Dataset da Silver,
que dispara a DAG `cripto_indicadores`.

Para demonstrar a resiliência, use *Trigger DAG w/ config* e marque `simular_falha`.
"""

import pendulum
from airflow.decorators import dag, task, task_group
from airflow.models.param import Param

from cripto import api, repositorio
from cripto.comum import DEFAULT_ARGS, SILVER, SIMBOLOS


@dag(
    dag_id="cripto_ingestao",
    schedule="5 * * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"simular_falha": Param(False, type="boolean", description="Falha a 1ª tentativa da ingestão")},
    tags=["cripto", "bronze", "silver"],
    doc_md=__doc__,
)
def cripto_ingestao():
    @task_group
    def ativo(simbolo):
        @task(pool="api_cotacoes")
        def ingerir_bronze(simbolo, params=None, ti=None):
            if params["simular_falha"] and ti.try_number == 1:
                raise ConnectionError("Falha simulada da API (demonstração de retry)")
            candles = api.buscar_candles(simbolo, repositorio.marca_dagua(simbolo))
            alterados = repositorio.gravar_bronze(simbolo, candles)
            return {"simbolo": simbolo, "recebidos": len(candles), "alterados": alterados}

        @task
        def promover_silver(resultado):
            return repositorio.promover_silver(resultado["simbolo"])

        promover_silver(ingerir_bronze(simbolo))

    # Só publica o Dataset se todos os ativos foram promovidos
    @task(outlets=[SILVER])
    def publicar_silver():
        return SIMBOLOS

    ativo.expand(simbolo=SIMBOLOS) >> publicar_silver()


cripto_ingestao()

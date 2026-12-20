"""Callbacks de ciclo de vida: log + registro em ops.eventos."""

import logging

from cripto.repositorio import registrar_evento

log = logging.getLogger(__name__)


def _registrar(context, evento):
    ti = context["task_instance"]
    erro = context.get("exception")
    log.warning("[%s] %s.%s run=%s erro=%s", evento, ti.dag_id, ti.task_id, context["run_id"], erro)
    try:
        registrar_evento(ti.dag_id, ti.task_id, context["run_id"], evento, ti.try_number,
                         str(erro)[:500] if erro else None)
    except Exception:
        # Falha ao registrar não pode esconder o erro original
        log.exception("Não foi possível registrar o evento")


def ao_tentar_novamente(context):
    _registrar(context, "retry")


def ao_falhar(context):
    _registrar(context, "falha")

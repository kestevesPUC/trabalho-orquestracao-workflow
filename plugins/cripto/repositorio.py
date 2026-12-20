"""Acesso ao banco analítico. Toda escrita é um upsert pela chave natural."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import Json, execute_values

from cripto.indicadores import alertas, calcular
from cripto.qualidade import validar

CONN_ID = "cripto_db"
DIAS_CARGA_INICIAL = 30


@contextmanager
def _transacao():
    """Commit no sucesso, rollback em qualquer erro, conexão sempre fechada."""
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    try:
        with conn, conn.cursor() as cursor:
            yield cursor
    finally:
        conn.close()


def marca_dagua(simbolo):
    """Último candle já ingerido; na primeira execução, 30 dias atrás."""
    with _transacao() as cur:
        cur.execute("SELECT max(abertura) FROM bronze.candles WHERE simbolo = %s", (simbolo,))
        ultimo = cur.fetchone()[0]
    return ultimo or datetime.now(timezone.utc) - timedelta(days=DIAS_CARGA_INICIAL)


def gravar_bronze(simbolo, candles):
    """Insere candles novos e atualiza os revisados. Devolve quantos mudaram."""
    if not candles:
        return 0
    linhas = [(simbolo, datetime.fromtimestamp(c[0] / 1000, timezone.utc), Json(c)) for c in candles]
    with _transacao() as cur:
        mudaram = execute_values(
            cur,
            """
            INSERT INTO bronze.candles AS b (simbolo, abertura, payload) VALUES %s
            ON CONFLICT (simbolo, abertura) DO UPDATE
               SET payload = EXCLUDED.payload, atualizado_em = clock_timestamp()
             WHERE b.payload IS DISTINCT FROM EXCLUDED.payload
            RETURNING 1
            """,
            linhas,
            fetch=True,
        )
    return len(mudaram)


def promover_silver(simbolo):
    """Processa só o que é novo ou mudou na Bronze desde o último processamento."""
    with _transacao() as cur:
        cur.execute(
            """
            SELECT b.abertura, b.payload
              FROM bronze.candles b
              LEFT JOIN silver.candles s    USING (simbolo, abertura)
              LEFT JOIN silver.quarentena q USING (simbolo, abertura)
             WHERE b.simbolo = %s
               AND b.atualizado_em > COALESCE(GREATEST(s.processado_em, q.processado_em), '-infinity')
            """,
            (simbolo,),
        )
        validos, rejeitados = [], []
        for abertura, payload in cur.fetchall():
            dados, motivo = validar(payload)
            if motivo:
                rejeitados.append((simbolo, abertura, motivo, Json(payload)))
            else:
                validos.append((simbolo, abertura, *dados))

        # Um candle revisado nunca fica nas duas tabelas ao mesmo tempo
        for tabela, linhas in (("silver.quarentena", validos), ("silver.candles", rejeitados)):
            for linha in linhas:
                cur.execute(f"DELETE FROM {tabela} WHERE simbolo = %s AND abertura = %s", linha[:2])

        if validos:
            execute_values(
                cur,
                """
                INSERT INTO silver.candles
                    (simbolo, abertura, preco_abertura, maxima, minima, fechamento, volume)
                VALUES %s
                ON CONFLICT (simbolo, abertura) DO UPDATE SET
                    preco_abertura = EXCLUDED.preco_abertura, maxima = EXCLUDED.maxima,
                    minima = EXCLUDED.minima, fechamento = EXCLUDED.fechamento,
                    volume = EXCLUDED.volume, processado_em = clock_timestamp()
                """,
                validos,
            )
        if rejeitados:
            execute_values(
                cur,
                """
                INSERT INTO silver.quarentena (simbolo, abertura, motivo, payload) VALUES %s
                ON CONFLICT (simbolo, abertura) DO UPDATE SET
                    motivo = EXCLUDED.motivo, payload = EXCLUDED.payload,
                    processado_em = clock_timestamp()
                """,
                rejeitados,
            )
    return {"validos": len(validos), "rejeitados": len(rejeitados)}


def atualizar_gold(simbolo):
    """Recalcula a série, grava só o que mudou e avalia alertas nessas linhas."""
    with _transacao() as cur:
        cur.execute(
            "SELECT abertura, fechamento FROM silver.candles WHERE simbolo = %s ORDER BY abertura",
            (simbolo,),
        )
        serie = cur.fetchall()
        if not serie:
            return {"indicadores": 0, "alertas": 0}

        momentos = [abertura for abertura, _ in serie]
        linhas = calcular([float(f) for _, f in serie])
        colunas = ("fechamento", "media_curta", "media_longa", "rsi", "banda_superior", "banda_inferior")

        mudaram = execute_values(
            cur,
            f"""
            INSERT INTO gold.indicadores AS g (simbolo, abertura, {", ".join(colunas)}) VALUES %s
            ON CONFLICT (simbolo, abertura) DO UPDATE SET
                {", ".join(f"{c} = EXCLUDED.{c}" for c in colunas)}
             WHERE ({", ".join(f"g.{c}" for c in colunas)})
                   IS DISTINCT FROM ({", ".join(f"EXCLUDED.{c}" for c in colunas)})
            RETURNING abertura
            """,
            [(simbolo, m, *(l[c] for c in colunas)) for m, l in zip(momentos, linhas)],
            # mesmo arredondamento das colunas, para a comparação não acusar falsa mudança
            template="(%s, %s, %s::numeric(20,8), %s::numeric(20,8), %s::numeric(20,8), "
            "%s::numeric(6,2), %s::numeric(20,8), %s::numeric(20,8))",
            fetch=True,
        )
        alteradas = {abertura for (abertura,) in mudaram}

        novos = [
            (simbolo, momentos[i], regra, valor)
            for i in range(1, len(linhas))
            if momentos[i] in alteradas
            for regra, valor in alertas(linhas[i - 1], linhas[i])
        ]
        inseridos = []
        if novos:
            inseridos = execute_values(
                cur,
                "INSERT INTO gold.alertas (simbolo, abertura, regra, valor) VALUES %s "
                "ON CONFLICT DO NOTHING RETURNING 1",
                novos,
                fetch=True,
            )
    return {"indicadores": len(alteradas), "alertas": len(inseridos)}


def registrar_evento(dag_id, task_id, run_id, evento, tentativa, erro=None):
    with _transacao() as cur:
        cur.execute(
            "INSERT INTO ops.eventos (dag_id, task_id, run_id, evento, tentativa, erro) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (dag_id, task_id, run_id, evento, tentativa, erro),
        )

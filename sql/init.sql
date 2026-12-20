-- Base analítica (executado na primeira criação do volume)
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

-- Bronze: candle exatamente como a API devolveu
CREATE TABLE bronze.candles (
    simbolo       TEXT        NOT NULL,
    abertura      TIMESTAMPTZ NOT NULL,
    payload       JSONB       NOT NULL,
    atualizado_em TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (simbolo, abertura)
);

-- Silver: tipado e validado
CREATE TABLE silver.candles (
    simbolo       TEXT          NOT NULL,
    abertura      TIMESTAMPTZ   NOT NULL,
    preco_abertura NUMERIC(20,8) NOT NULL,
    maxima        NUMERIC(20,8) NOT NULL,
    minima        NUMERIC(20,8) NOT NULL,
    fechamento    NUMERIC(20,8) NOT NULL,
    volume        NUMERIC(28,8) NOT NULL,
    processado_em TIMESTAMPTZ   NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (simbolo, abertura)
);

-- Registros reprovados na validação
CREATE TABLE silver.quarentena (
    simbolo       TEXT        NOT NULL,
    abertura      TIMESTAMPTZ NOT NULL,
    motivo        TEXT        NOT NULL,
    payload       JSONB       NOT NULL,
    processado_em TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (simbolo, abertura)
);

-- Gold: indicadores técnicos
CREATE TABLE gold.indicadores (
    simbolo         TEXT        NOT NULL,
    abertura        TIMESTAMPTZ NOT NULL,
    fechamento      NUMERIC(20,8) NOT NULL,
    media_curta     NUMERIC(20,8),
    media_longa     NUMERIC(20,8),
    rsi             NUMERIC(6,2),
    banda_superior  NUMERIC(20,8),
    banda_inferior  NUMERIC(20,8),
    PRIMARY KEY (simbolo, abertura)
);

CREATE TABLE gold.alertas (
    simbolo   TEXT        NOT NULL,
    abertura  TIMESTAMPTZ NOT NULL,
    regra     TEXT        NOT NULL,
    valor     NUMERIC(20,8) NOT NULL,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (simbolo, abertura, regra)
);

-- Eventos de ciclo de vida (callbacks do Airflow)
CREATE TABLE ops.eventos (
    id         BIGSERIAL PRIMARY KEY,
    dag_id     TEXT NOT NULL,
    task_id    TEXT NOT NULL,
    run_id     TEXT NOT NULL,
    evento     TEXT NOT NULL,
    tentativa  INT  NOT NULL,
    erro       TEXT,
    criado_em  TIMESTAMPTZ NOT NULL DEFAULT now()
);

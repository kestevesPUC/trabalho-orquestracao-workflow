# Pipeline de cotações de criptoativos

Pipeline orquestrado com **Apache Airflow** que coleta candles de 1 hora da API pública da Binance,
organiza os dados em camadas (Bronze → Silver → Gold), calcula indicadores técnicos e registra alertas.

> **Vídeo do pitch:** _adicionar o link aqui_ (YouTube não listado ou Google Drive com acesso por link).

## O problema

Quem acompanha o mercado precisa de um histórico confiável e de avisos quando algo relevante acontece.
Consultar a cotação manualmente não guarda histórico, não sobrevive a falhas da API e não diz quando um
indicador cruzou um limite. O pipeline mantém esse histórico atualizado a cada hora, sem duplicar dados,
e grava um alerta no momento em que cada condição passa a valer.

## Como executar

Pré-requisito: Docker com Compose v2, acesso à internet e as portas 8080 e 5433 livres.

```bash
docker compose up -d
```

1. Aguarde cerca de 2 minutos e acesse http://localhost:8080 (usuário `admin`, senha `admin`).
2. As DAGs já sobem ativas: a primeira execução carrega os últimos 30 dias e as seguintes rodam de hora em hora.
3. Consulte os resultados:

```bash
docker compose exec postgres-analytics psql -U analytics -d cripto -c "SELECT * FROM gold.alertas ORDER BY abertura DESC LIMIT 10"
docker compose exec postgres-analytics psql -U analytics -d cripto -c "SELECT DISTINCT ON (simbolo) * FROM gold.indicadores ORDER BY simbolo, abertura DESC"
```

Para encerrar: `docker compose down` (mantém os dados) ou `docker compose down -v` (apaga tudo).

Os ativos são configuráveis: `CRIPTO_SIMBOLOS=BTCUSDT,ADAUSDT docker compose up -d`.

## Arquitetura

```mermaid
flowchart LR
    API[API Binance<br/>klines 1h] --> B
    subgraph ING["DAG cripto_ingestao (a cada hora)"]
        B[(bronze.candles<br/>JSON bruto)] --> S[(silver.candles<br/>tipado e validado)]
        B -.reprovado.-> Q[(silver.quarentena)]
    end
    S -- Dataset --> ING2
    subgraph ING2["DAG cripto_indicadores (por evento)"]
        G[(gold.indicadores)] --> A[(gold.alertas)]
    end
    ING -. callbacks .-> E[(ops.eventos)]
    ING2 -. callbacks .-> E
```

| Etapa | Task | O que faz |
|---|---|---|
| Bronze | `ativo.ingerir_bronze` | Busca os candles fechados a partir da marca d'água e grava o JSON original |
| Silver | `ativo.promover_silver` | Tipa e valida; reprovados vão para a quarentena com o motivo |
| Evento | `publicar_silver` | Publica o Dataset quando todos os ativos terminam |
| Gold | `atualizar_gold` | Médias 7 e 21, RSI 14, Bandas de Bollinger 20 e alertas |

Alertas: entrada em sobrecompra/sobrevenda (RSI 70/30), rompimento das bandas e cruzamento das médias.

## Requisitos da disciplina

| Requisito | Como é atendido |
|---|---|
| Agendamento / trigger | Cron `5 * * * *` na ingestão; Dataset (evento) nos indicadores |
| Resiliência | 3 retries com backoff exponencial, timeout por task e por requisição, callbacks de retry e falha |
| Idempotência | Upsert pela chave natural em todas as tabelas; transação por etapa |
| Modularidade | DAGs só orquestram; regras em `plugins/cripto` (API, qualidade, indicadores, repositório) |
| Persistência | PostgreSQL, esquemas `bronze`, `silver`, `gold` e `ops` |
| Observabilidade | UI do Airflow, logs por task e tabela `ops.eventos` |

## Ferramentas e justificativas

| Ferramenta | Por quê |
|---|---|
| Airflow 2.10 | Ver decisões abaixo |
| LocalExecutor | Paraleliza as tasks em uma máquina, sem o custo de Celery, Redis e workers |
| PostgreSQL 16 | `ON CONFLICT`, transações e `JSONB` para a Bronze; instância separada dos metadados do Airflow |
| Docker Compose | Ambiente completo com um comando |
| API pública da Binance | Sem chave nem cadastro, com histórico por intervalo de tempo |

## Decisões técnicas

**Por que Airflow e não Prefect.** A carga é periódica e tem dependências fixas, o caso central do
Airflow. Ele oferece scheduler, UI com histórico por task, pools para limitar chamadas à API e Datasets
para encadear DAGs. O Prefect seria mais leve para fluxos dinâmicos ou disparados por eventos externos.

**Por que sem MLflow.** Não há modelo treinado; incluí-lo só acrescentaria infraestrutura.

**Marca d'água em vez de recarga total.** Cada execução pede à API apenas o que veio depois do último
candle gravado. Se o ambiente ficar parado, a execução seguinte recupera o intervalo perdido (com
paginação). Por isso `catchup=False`: a recuperação está nos dados, não em execuções atrasadas.

**Só candles fechados.** O candle em andamento ainda muda de valor e geraria alertas falsos.

**Idempotência.** A chave é `(simbolo, abertura)`, e nos alertas também a regra. A Bronze só atualiza
quando o JSON muda, a Silver só processa o que mudou e a Gold só grava linhas diferentes. Usar a chave
do dado, e não a data da execução, permite reexecutar qualquer run com segurança.

**Gold recalculada sobre a série inteira.** O RSI de Wilder depende de todo o histórico. Com cerca de
9 mil linhas por ativo ao ano, recalcular é simples e determinístico; para volumes muito maiores, o
passo seguinte seria persistir o estado do indicador.

**XCom leve.** Entre as tasks passam apenas contagens; os dados ficam no banco.

**Credenciais.** São de ambiente local. A conexão é injetada por `AIRFLOW_CONN_CRIPTO_DB`; em produção
viriam de um secrets backend.

## Demonstração de resiliência

Na UI, em `cripto_ingestao`, use **Trigger DAG w/ config** e marque `simular_falha`. A primeira tentativa
de cada ativo falha, o Airflow reexecuta e o evento fica registrado:

```bash
docker compose exec postgres-analytics psql -U analytics -d cripto -c "SELECT * FROM ops.eventos ORDER BY id DESC LIMIT 8"
```

## Testes

```bash
docker compose exec airflow-webserver bash -c "pip install -q pytest && cd /opt/airflow && python -m pytest -q -p no:cacheprovider tests"
```

Cobrem indicadores, regras de qualidade, disparo de alertas e importação das DAGs.

## Estrutura

```
dags/            definição das duas DAGs
plugins/cripto/  api, qualidade, indicadores, repositório, callbacks
sql/init.sql     esquemas e tabelas
tests/           testes automatizados
docs/            roteiro do vídeo
```

## Limitações

- Alertas ficam no banco e nos logs; não há envio por e-mail ou chat.
- Na carga inicial, os alertas do histórico também são gerados.
- O esquema é criado só na primeira inicialização do volume; mudanças pedem migração ou `down -v`.

# Roteiro do pitch (cerca de 7 minutos)

Antes de gravar: `docker compose up -d`, abrir http://localhost:8080 e um terminal.

| Tempo | Tela | O que falar |
|---|---|---|
| 0:00–1:00 | README, "O problema" | Histórico confiável e alertas sobre criptoativos, sem consulta manual |
| 1:00–2:30 | README, diagrama | Bronze, Silver, Gold, quarentena e a ligação entre as DAGs por Dataset |
| 2:30–4:00 | UI do Airflow | Disparar `cripto_ingestao`; mostrar o Graph, o mapeamento por ativo e a DAG de indicadores disparando sozinha |
| 4:00–5:00 | Terminal | Consultar `gold.alertas`; contar as linhas, disparar de novo e mostrar que nada duplicou |
| 5:00–6:00 | UI e terminal | Disparar com `simular_falha`; mostrar o retry e a tabela `ops.eventos` |
| 6:00–7:00 | README, "Decisões técnicas" | Airflow e não Prefect, marca d'água, chave natural, só candles fechados |

Contagem de linhas:

    docker compose exec postgres-analytics psql -U analytics -d cripto -c "SELECT (SELECT count(*) FROM silver.candles) silver, (SELECT count(*) FROM gold.alertas) alertas"

Se uma hora virar durante a gravação, entram novos candles (um por ativo). Isso é esperado.

# Ingestão de API pública com paginação e limite de uso

Ingestão de **indicadores populacionais** do Brasil para todos os estados/países disponíveis e para uma lista configurável de indicadores a partir de uma **API pública** (populado com o dataset público [World Bank]([https://datahelpdesk.worldbank.org/knowledgebase/articles/889392-about-the-indicators-api-documentation]),
implementada como Lakeflow Spark Declarative Pipeline (SDP) com arquitetura
medallion. Pipeline `Paginação - Pedido 2` (id `93c42b78-15c4-4071-ad63-b63c3e99792a`,
serverless + Photon), catálogo `workspace`, schema de publicação `paginacao_pedido_2`.

## 1. Arquitetura

```
PostgreSQL de laboratório (Olist)
   │  job de extração (credenciais no secret scope olist_lab_pg)
   │  1 snapshot COMPLETO por tabela/janela → <tabela>_v<NNN>.csv
   ▼
UC Volume /Volumes/workspace/default/olist_ecommerce/pg_landing/
   │
   ├─ BRONZE  (Ingestão por API push (requests))
   │    workspace.paginacao_pedido_2.population_data_mv
   │
   ├─ SILVER (AUTO CDC FROM SNAPSHOT — SCD2, TRACK HISTORY nas colunas de negócio)
   │    workspace.olist.silver_customers / silver_orders / silver_order_items
   │    · WITH VERSION: próxima versão não processada (watermark persistido no flow)
   │    · inserts = chave nova · updates = valor alterado · deletes = chave ausente
   │      (linha encerrada com __END_AT = versão)
   │    · :load_from_date limita a carga inicial (parametrizada)
   │
   └─ GOLD
        workspace.olist.ecommerce_gold               (MV, estado corrente por pedido)
        workspace.olist.ecommerce_gold_orders_per_day (MV, agregado diário)
        workspace.olist.ecommerce_gold_reprocess_window (ST, REPLACE WHERE idempotente)
        workspace.olist.reconciliacao_origem_destino (MV, reconciliação)
        workspace.olist.controle_watermark           (MV, watermark por tabela)
```

### Arquivos (`transformations/`)

| Arquivo | Conteúdo |
| --- | --- |
| `bronze.sql` | 3 streaming tables de arquivamento bruto — Auto Loader, `extract_version` do nome do arquivo, expectation `_rescued_data IS NULL` (WARN: bronze não descarta nada) |
| `silver.sql` | 3 flows `AUTO CDC ... FROM SNAPSHOT ... WITH VERSION` — SCD2, `KEYS` por tabela, `TRACK HISTORY ON * EXCEPT (source_version)` |
| `gold.sql` | MVs gold + janela de reprocessamento (`FLOW REPLACE WHERE` parametrizada) + reconciliação + watermark |
| `config.py` | Contrato da origem e do secret scope — sem valor sensível em código |
| `README.md` | Esta documentação |

## 2. Requisitos — como cada um é atendido

| Requisito | Implementação |
| --- | --- |
| Paginação automática | Dados `meta` da página ingeridos como `data[0]` para efeitos de paginação |
| Retry com backoff para erros transitórios | Retry repete 3 vezes com backoff exponencial, classe TransientError sendo a exceção |
| Timeout e limite de chamadas |  |
| Persistência do payload original | Payload original salva na camada bronze com o dataframe e schema originais |
| Controle de versão do contrato JSON | Watermark canônico persistido no estado do flow (`last_snapshot_version()`); materializado para auditoria em `workspace.olist.controle_watermark` |
| Execução incremental por indicador e período | Origem lida por janelas de extração (um extrato por janela); MVs gold com `CLUSTER BY` (liquid clustering) nas datas |
| Retomada após falha sem duplicar resultados | Secret scope `olist_lab_pg` (chaves `pg_host`, `pg_user`, `pg_password`); nenhum segredo em código-fonte — apenas o NOME do scope |
| Tabela de auditoria por chamada | `workspace.olist.reconciliacao_origem_destino` compara a última extração (bronze) com o estado corrente (silver), por tabela, com diferença e status OK/DIVERGENCIA |
| Tratamento de resposta vazia, parcial ou alterada | §4 abaixo |
| Parametrização sem editar o código | `workspace.olist.ecommerce_gold_reprocess_window`: `FLOW REPLACE WHERE` na janela `[window_start, window_end)` — substituição atômica: apaga e recalcula a janela; N execuções nunca duplicam chaves (verificado: 16 linhas / 16 pedidos após 2 reprocessamentos) |

### Parâmetros do pipeline (settings)

| Parâmetro | Default | Uso |
| --- | --- | --- |
| `load_from_date` | `2018-01-01` | Piso de data da carga inicial de orders |
| `window_start` | `2018-06-01` | Início (inclusivo) da janela de reprocessamento |
| `window_end` | `2018-09-01` | Fim (exclusivo) da janela de reprocessamento |

## 3. Como operar

1. **Carga inicial:** publicar os extratos `_v001.csv` no landing (ou apontar o job de
   extração para o PostgreSQL real) e executar o pipeline. Ajuste `:load_from_date`
   conforme o recorte desejado.
2. **Carga incremental:** cada novo extrato `_vNNN.csv` é processado na próxima
   execução — apenas a versão nova, na ordem, uma por update (watermark avança).
3. **Reprocessar janela:** ajustar `:window_start`/`:window_end` (ou sobrescrever o
   predicado uma única vez via backfill de REPLACE WHERE) e atualizar apenas
   `ecommerce_gold_reprocess_window`. A janela é substituída atomicamente — sem
   duplicar. `pipelines.reset.allowed=false` impede que um full refresh destrua o
   histórico fora da janela.
4. **Reconciliação:** consultar `reconciliacao_origem_destino` após cada carga.

## 4. Comportamento para alterações concorrentes

* **Ordem das versões:** extratos são processados em ordem estritamente crescente de
  versão (`WITH VERSION ... ORDER BY version LIMIT 1`). Versão ≤ watermark é
  rejeitada pelo motor (`OUT_OF_ORDER_SNAPSHOT_VERSION`); arquivos antigos podem
  até reaparecer no landing que não serão reprocessados.
* **Mesma chave, versões diferentes:** a última versão vence — o estado corrente é
  sempre o do snapshot mais recente (`__END_AT IS NULL`).
* **Snapshot completo por janela:** alterações concorrentes no PostgreSQL dentro de
  uma mesma janela de extração colapsam no snapshot final daquela janela (última
  escrita lógica vence). Intermediários não são observáveis — granularidade mínima
  = uma janela.
* **Chave duplicada dentro de um mesmo snapshot:** erro
  `DUPLICATE_KEY_VIOLATION` — o extrato da janela é inválido e a versão não é
  confirmada.
* **Histórico:** SCD2 + `TRACK HISTORY ON * EXCEPT (source_version)` — apenas
  mudanças reais em colunas de negócio geram novas versões; reemissões idênticas
  (só `source_version` novo) atualizam a linha in-place, sem ruído histórico.

## 5. Segredo fora do código / troca pelo PostgreSQL real

* Credenciais no secret scope **`olist_lab_pg`** (`pg_host`, `pg_user`,
  `pg_password`), criado/administrado fora do repositório. Em produção, o job de
  extração lê o scope e injeta via spark conf (`lab_pg.*`) — ver `connection_options()`
  em `config.py`.
* O laboratório é simulado pelos extratos versionados no volume. Para um
  PostgreSQL real, o job de extração (JDBC, fora do SDP) grava os mesmos arquivos
  `_vNNN.csv` no landing — o pipeline não muda. Alternativa: Lakehouse Federation
  com connection catalogada no UC (credenciais igualmente fora do código).

## 6. Evidências (execução de 09/12/2026)

* Extratos v1–v3 processados no primeiro update; v4 (1 insert + 1 update + 1 delete
  por tabela) processado incrementalmente no segundo: `silver_orders` foi de 65 →
  68 linhas (apenas 3 eventos reais — TRACK HISTORY funcionando).
* Delete aplicado: `o00009` e `o00015` encerrados; `o00018` encerrado na v4.
* `reconciliacao_origem_destino`: customers 16/16, orders 24/24, order_items 49/49,
  status `OK`, versão aplicada 4.
* `controle_watermark`: versão 4 nas três tabelas.
* Janela reprocessada 2×: 16 linhas / 16 pedidos distintos em ambas (sem duplicidade);
  `o00026` (30/08, dentro) incluído; `o00027` (05/09, fora) excluído.

## 7. Notas e pendências

* O primeiro update (antes de `TRACK HISTORY`) registrou versões SCD2 extras
  (reemissões idênticas). O estado corrente está correto; um full refresh seletivo
  das tabelas silver reconstrói o histórico limpo se desejado (não executado).
* Datasets antigos órfãos em `workspace.default` (`ecommerce`, `bronze_eco_clean`,
  `customers`, `olist_brazilian_ecommerce` — 0 linhas): podem ser descartados para
  liberar cota, sob demanda.
* `o00027` (05/09/2018) fica fora da janela default — mudar `:window_end` para
  incluí-lo, se necessário.



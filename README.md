# Pipeline de Ingestão `sample_mflix` → Data Lake Bronze (Databricks + Python)

Trabalho final de **Ingestão Moderna de Dados**. Extrai as 6 coleções do banco `sample_mflix` (MongoDB), grava em
uma **landing** (Volume Unity Catalog) e materializa a **camada Bronze** (Delta Lake, append-only) com
**rastreabilidade por registro**, **tabela de controle**, **carga incremental com watermark persistida**,
**idempotência** e **reconciliação** a cada execução.

> Detalhes do diagrama e das decisões por camada: [`docs/ARQUITETURA.md`](docs/ARQUITETURA.md).

## 1. Arquitetura

```mermaid
flowchart LR
    M[(MongoDB sample_mflix)] -->|"find + projection + cursor em lotes"| E["ingestion_job<br/>(MongoExtractor)"]
    E -->|"JSON Lines (rename atômico)"| L["Landing<br/>Volume landing.mflix"]
    E -->|"manifesto + watermark"| MF[("landing.ingestion_manifest")]
    MF -->|"watermark inicial"| E
    L --> A["bronze_job<br/>Auto Loader (availableNow)"]
    MF -->|"execuções pendentes"| A
    A --> B[("Bronze Delta<br/>append-only · partição _ingestion_date")]
    A -->|"inválidos"| Q[("quarantine_ingestion")]
    A -->|"reconciliação R8"| LOG[("bronze.control_ingestion_log")]
```

Fluxo em duas etapas desacopladas (as mesmas do desenho de `docs/ARQUITETURA.md`):

1. **`jobs/ingestion_job.py` (EXTRACT)** — lê o Mongo e deposita um arquivo `.jsonl` por coleção por execução na landing; grava o **manifesto** (contagens, arquivos, watermark inicial/final).
2. **`jobs/bronze_job.py` (LOAD + CONTROL)** — Auto Loader lê só os arquivos novos, valida, calcula o hash, grava na Bronze sem duplicar, reconcilia e escreve o `control_ingestion_log`.

Um único código serve todas as coleções: o que muda está em [`config/collections.json`](config/collections.json).

## 2. Estrutura do repositório

```
├── README.md
├── CONTRIBUICOES.md
├── config/
│   ├── pipeline_config.yaml     # conexão (apenas nome do secret), alvo, limiares de qualidade
│   └── collections.json         # parâmetros por coleção (modo, watermark, destino, projection)
├── src/mflix/                   # código reutilizável (OOP/funções)
│   ├── config.py                # carga/validação da configuração
│   ├── extractor.py             # EXTRACT  (MongoExtractor, RotatingJsonlWriter)
│   ├── bronze_loader.py         # LOAD     (Auto Loader, prepare_batch, BronzeLoader)
│   ├── control.py               # CONTROL  (manifesto, watermark, control_ingestion_log)
│   ├── quality.py               # R8: reconciliação e status (lógica pura)
│   ├── watermark.py · serialization.py · retry.py · pipeline.py · runtime.py
├── jobs/ingestion_job.py · jobs/bronze_job.py
├── notebooks/                   # 00 setup+secret · 01 exploração · 02 executar · 03 inserir teste · 04 evidências · 99 reset
├── resources/workflow_job.json  # Workflow (dependência, retry, agendamento, notificação)
├── sql/observabilidade.sql      # consultas do dashboard sobre o control_ingestion_log
├── tests/                       # testes unitários (pytest)
└── docs/ARQUITETURA.md · docs/evidencias/
```

## 3. Como executar

Pré-requisitos: workspace Databricks com Unity Catalog (Free Edition/serverless serve), repositório importado como **Git folder**.

1. **Setup (uma vez)** — notebook `notebooks/00_setup_ambiente.py`: cria catálogo/schemas/volume e o **secret** `conn-db / cnn-mongodb-sampleflix`. A connection string é digitada no *widget* `mongo_uri` (nunca no código) e o widget é removido ao final.
2. **(Opcional)** `notebooks/01_explorar_origem.py` — confere volumes, formato de `lastupdated`, tamanho do embedding.
3. **Execução 1 — carga inicial:** `notebooks/02_executar_pipeline.py` com `collections` vazio (todas).
4. **Execução 2 — incremental sem novidades:** mesmo notebook com `collections=comments`.
5. **Execução 3 — incremental com dados novos:** `notebooks/03_inserir_comentarios_teste.py` (insere 1–3 comentários com `date` > watermark) e rode o `02` com `collections=comments`.
6. `notebooks/04_evidencias.py` gera as saídas para `docs/evidencias/` (roteiro em `docs/evidencias/README.md`).
7. **Produção/agendamento:** importe `resources/workflow_job.json` (ajuste `git_url` e e-mail). `99_reset_ambiente.py` zera tudo para refazer as evidências.

Parâmetros dos jobs: `catalog`, `collections` (CSV; vazio = todas), `database` (opcional). Tudo o mais vem da configuração (R1).

## 4. Decisões técnicas e justificativas

### R1 — Genérica e parametrizada
Um `MongoExtractor` e um `BronzeLoader` recebem um `CollectionConfig` (`database`, `collection`, `modo_carga`, `campo_watermark`, `destino`, `exclude_fields`). Nenhum nome de coleção ou campo no corpo do código; separação `extract` / `load` / `control` em módulos distintos. A configuração é validada na carga (modo inválido, incremental sem watermark, identificadores suspeitos).

### R2 — Boas práticas de recursos (as 6 técnicas)
| Técnica | Como está implementada |
|---|---|
| Leitura em lotes | cursor com `batch_size` (5.000) e escrita linha-a-linha; memória constante independente do tamanho da coleção; ordenação por `_id` (índice) |
| Projection / pushdown | `exclude_fields` por coleção vira projection no `find`: `users.password`, `sessions.jwt`, `embedded_movies.plot_embedding` nem trafegam pela rede (~42 MB de embeddings evitados) |
| Partições / small files | `coalesce(write_partitions)` na escrita, `optimizeWrite` + `autoCompact`, rotação de arquivos da landing por `max_docs_per_file`. Particionar por `_ingestion_date` é exigência de modelagem; com volumes tão pequenos há 1 arquivo por partição/execução |
| Sem `collect()/toPandas()/list(cursor)` | nenhum sobre dados. Exceções justificadas: `collect()` de (a) 1 linha de watermark, (b) linhas do manifesto pendente (1 por coleção/execução) e (c) os `(ts, run_id)` distintos de um micro-batch — todos com dezenas de linhas no máximo |
| Reuso de conexão | 1 `MongoClient` (`maxPoolSize`) compartilhado por todas as threads de extração |
| Retry com backoff | exponencial com jitter em `AutoReconnect/ConnectionFailure`; em falha no meio do cursor, **retoma do último `_id`** (sem reler nem duplicar) |

Paralelismo: coleções são extraídas em threads (`max_workers`, I/O-bound); a carga Bronze é sequencial por coleção com `availableNow` (volume pequeno; evita contenção no Free Edition).

### R3 — Modos de carga e idempotência
* **Full:** `users`, `theaters`, `sessions`, `embedded_movies`. **Incremental:** `comments` (`date`) e `movies` (`lastupdated`).
* **Watermark persistida** no manifesto (`landing.ingestion_manifest`): ao fim de cada extração grava-se o maior valor **válido** visto; a próxima lê `$gt` (estritamente maior). Nunca regride; sem dados novos, é carregada adiante. Falhas não avançam a watermark.
* **Idempotência em três camadas:** (1) checkpoint do Auto Loader; (2) *anti-join* `(_source_id, _record_hash)` contra a Bronze — repetir uma carga full ou resetar o checkpoint não duplica; registro **alterado** na origem entra como nova versão (histórico preservado); (3) `txnAppId/txnVersion` do Delta no `foreachBatch` (retry de micro-batch não duplica). Estratégia escolhida: **append + dedup por chave/hash**, sem `MERGE/UPDATE` (a tabela é `appendOnly`).
* Prova: `04_evidencias` §3 (0 duplicatas de `(id, hash)`) e a Execução 2 (`qtd_lida_origem = 0`); `tests/test_extractor.py` cobre inicial → sem novidades → novos.

### R4 — Rastreabilidade
Toda tabela Bronze tem: `_ingestion_id` (UUID da execução, extraído do nome do arquivo da landing), `_ingestion_timestamp` (UTC), `_source_path` (`mongodb_atlas`), `_load_type`, `_ingestion_date` (partição); mais `_source_database`, `_source_collection`, `_source_file`, `_source_id` e `_record_hash`. Dá para ir de qualquer linha → execução → arquivo → linha do `control_ingestion_log`.

### R5 — Tabela de controle
`bronze.control_ingestion_log`: uma linha por coleção por execução com `_ingestion_id`, `collection`, `load_type`, `watermark_inicial/final`, `qtd_lida_origem`, `qtd_gravada_destino`, `start_time`, `end_time`, `duracao_seg`, `status` (`SUCCESS|PARTIAL|FAILED`) e `mensagem_erro` (+ `qtd_duplicada_ignorada`, `qtd_quarentena`, `qtd_duplicidade_lote`, `pct_nulos_source_id`, `qtd_origem_total`, `qtd_bronze_ids_distintos`, `divergencia_pct`). Falhas de extração também geram linha `FAILED`.

### R6 — Bronze fiel à origem
Delta, `appendOnly`, particionada por `_ingestion_date`. O documento é guardado **inteiro e sem transformação** em `document`. Convenção de nomes: `<catalog>.bronze.<coleção>`; `landing.mflix/<coleção>/…`. 
**Única exceção deliberada à fidelidade:** os 3 campos sensíveis/gigantes que `SAMPLE_MFLIX.md` manda excluir (`users.password`, `sessions.jwt`, `embedded_movies.plot_embedding`) — por segurança e custo, decisão explícita em `collections.json` e verificada em `04_evidencias` §5. Nenhum outro campo é descartado ou renomeado.

### R7 — Schema drift e registros inválidos
**Decisão:** não inferir schema na Bronze; persistir o documento como JSON string + colunas de controle. Campos novos/ausentes/tipos divergentes (`lastupdated` ausente, `year` como número ou texto, `tomatoes` inexistente) não afetam a ingestão. **Impacto na Silver:** o schema é aplicado lá (`from_json` com schema explícito ou `VARIANT`), onde a evolução é controlada e versionada; trade-off aceito: consultar campos de negócio exige parse. Alternativa avaliada e descartada: `mergeSchema` — adiciona colunas silenciosamente e falha com tipos conflitantes (comum em NoSQL).
**Quarentena:** linha com JSON inválido ou sem `_id` vai para `bronze.quarantine_ingestion` (com `reason` e a linha crua); nunca é descartada em silêncio e marca a execução como `PARTIAL`. Valores de watermark em formato inesperado são ignorados no cálculo do máximo (não "envenenam" a watermark) e geram aviso → `PARTIAL`. `NaN/Infinity` caem em Extended JSON canônico (sem perda).

### R8 — Reconciliação e qualidade (limiares em `pipeline_config.yaml`)
A cada execução/coleção são validados e registrados:
1. origem (lida pelo extrator) × linhas lidas da landing; 2. contabilidade do lote (`landing = quarentena + duplicadas + ignoradas + inseridas`); 3. escrita confirmada (contagem final por `_ingestion_id` = prévia + inserida); 4. % de `_source_id` nulo; 5. `_source_id` duplicado no lote; 6. acumulado: `count_documents` na origem × `_source_id` distintos na Bronze.

| Condição | Limiar (configurável) | Status |
|---|---|---|
| divergência origem × destino (execução ou acumulada) | `> 0%` | `PARTIAL` |
| idem | `> 1%` | `FAILED` |
| `_source_id` nulo | `> 0%` / `> 1%` | `PARTIAL` / `FAILED` |
| contabilidade ou escrita não fecham | qualquer | `FAILED` |
| `_source_id` duplicado no lote, JSON inválido, aviso de watermark | qualquer | `PARTIAL` |

O `bronze_job` termina com erro se alguma coleção ficar `FAILED` (o Workflow notifica/retenta).

## 5. Segurança
* Credencial **somente** no Databricks Secrets (`dbutils.secrets.get`), criada pelo notebook `00`. Mensagens de erro passam por `redact()` antes de serem logadas/persistidas. `tests/test_config.py` falha se aparecer `mongodb://` na configuração.
* Antes de fazer o deployer rode: `git log -p | grep -i "password\|uri\|secret\|token"`. ⚠️ O repositório-base(arquivos originais) tem histórico com a connection string do Mongo e uma senha de Postgres em `code-samples/` (commit `init`): isso vem **do repositório original**, não deste projeto — mas deve ser confirido o que o fork carrega (veja no tópico "Limitações").

## 6. Observabilidade
`sql/observabilidade.sql`: volume por dia/coleção, duração, taxa de `FAILED/PARTIAL`, últimas execuções com problema e rastreio de um registro até a execução. Podem ser usadas direto num dashboard Lakeview.

## 7. Testes
`pytest tests/` — 44 testes: serialização/hash, watermark, configuração, reconciliação (R8), extrator com `mongomock` (inicial → sem novidades → novos; retry com retomada; coleção vazia; projection; sem vazamento de credencial) e a transformação Bronze em Spark local (colunas R4, quarentena, drift, hash Spark = Python).

## 8. Limitações conhecidas
* **Watermark `$gt`:** um documento inserido depois com `date` **exatamente igual** à watermark não é lido. Aceito para evitar reler o limite a cada execução (exigência de `qtd_lida_origem = 0` sem novidades). Mitigação: reconciliação acumulada acusa a divergência.
* **`movies` sem `lastupdated`** (ou com formato inválido) entra na carga inicial, mas **novos** docs sem o campo não são capturados incrementalmente; o campo é checado por regex e a contagem é registrada.
* **Deletes e updates sem alterar a watermark** não são vistos por carga incremental (a reconciliação acumulada sinaliza deletes). CDC real (Change Streams) é a evolução natural.
* Bronze em JSON string: consulta por coluna de negócio depende da Silver.
* O anti-join por `(id, hash)` lê as chaves da tabela destino; para bilhões de linhas trocaria por `MERGE` insert-only com *clustering*/bloom filter.
* Se a Bronze falhar depois da extração, a watermark (no manifesto) já avançou; os dados seguem na landing e a execução fica `FAILED` no log — reprocessar = corrigir e rodar `bronze_job` de novo (checkpoint/idempotência evitam duplicar).
* `99_reset_ambiente` é destrutivo (confirmação `SIM`).

## 9. Desafios bônus implementados
* **Orquestração** — `resources/workflow_job.json` (dependência, `run_if ALL_DONE`, retry, agendamento pausado, notificação de falha).
* **Observabilidade** — `sql/observabilidade.sql`.
* **Testes automatizados** — `tests/` (hash, watermark, transformação, reconciliação, extração).
* **Data contract (parcial)** — `required_fields` por coleção, validado a cada extração e registrado em `notas` do manifesto (informativo, não bloqueia).

## 10. Status de validação
Testes unitários e a transformação Spark foram executados localmente (44 passando). A execução ponta-a-ponta (Auto Loader + Delta + Unity Catalog) e os prints de `docs/evidencias/` foram gerados **no workspace do Databricks dessa entrega**, seguindo a seção 3.

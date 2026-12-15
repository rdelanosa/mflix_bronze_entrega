# Arquitetura — Ingestão sample_mflix

Pipeline **Mongo → Landing (Volume, JSON Lines) → Bronze (Delta, append-only)**, com tabela de controle,
manifesto de extração (watermark persistida), quarentena e reconciliação a cada execução.

## Diagrama

```mermaid
flowchart LR
    subgraph ORIGEM["Origem"]
        M[(MongoDB<br/>sample_mflix<br/>6 coleções)]
    end

    subgraph DBX["Databricks — Unity Catalog"]
        direction TB
        subgraph EXTRACT["jobs/ingestion_job  (EXTRACT)"]
            E["MongoExtractor<br/>cursor batch_size · projection<br/>pool de conexão · retry+backoff<br/>retoma pelo _id"]
        end
        subgraph LANDING["Landing — Volume &lt;catalog&gt;.landing.mflix"]
            L["&lt;collection&gt;/&lt;collection&gt;_&lt;ts&gt;_&lt;ingestion_id&gt;_partNNNN.jsonl<br/>(publicado por rename atômico)"]
        end
        subgraph LOAD["jobs/bronze_job  (LOAD)"]
            A["Auto Loader (cloudFiles, text)<br/>trigger availableNow + checkpoint"]
            P["foreachBatch:<br/>valida JSON/_id · sha256<br/>anti-join (id,hash) · append"]
        end
        subgraph BRONZE["Bronze — &lt;catalog&gt;.bronze"]
            B[("movies · comments · users<br/>theaters · sessions · embedded_movies<br/>Delta appendOnly<br/>PARTITION BY _ingestion_date")]
            Q[("quarantine_ingestion")]
        end
        subgraph CONTROL["Controle / observabilidade"]
            MF[("landing.ingestion_manifest<br/>watermark persistida")]
            LOG[("bronze.control_ingestion_log<br/>status · contagens · reconciliação")]
            DASH["sql/observabilidade.sql<br/>(dashboard)"]
        end
    end

    M -- "find(filtro watermark, projection)" --> E
    E --> L
    E -- "manifesto por coleção" --> MF
    MF -- "watermark inicial" --> E
    L --> A --> P
    P --> B
    P -- "linhas inválidas" --> Q
    MF -- "execuções pendentes" --> P
    P -- "métricas + R8" --> LOG
    LOG --> DASH
```

## Camadas

### Landing
- Volume Unity Catalog: `<catalog>.landing.mflix`.
- Um (ou mais, se passar de `max_docs_per_file`) arquivo(s) `.jsonl` por coleção **por execução**.
- Nome: `<collection>_<yyyymmddThhmmssZ>_<ingestion_id>_part<NNNN>.jsonl` — o `ingestion_id` no nome é o que
  liga cada linha da Bronze à execução que a extraiu.
- Escrita em `.tmp` + rename no commit: o Auto Loader (`pathGlobFilter=*.jsonl`) nunca lê arquivo parcial.

### Bronze
- Tabelas Delta `<catalog>.bronze.<collection>` (padrão de nome: coleção de origem, minúscula, sem prefixo).
- `appendOnly=true`, particionadas por `_ingestion_date`, `optimizeWrite` + `autoCompact`.
- Colunas: `_source_id`, `document` (JSON bruto), `_record_hash` + controle R4 (`_ingestion_id`,
  `_ingestion_timestamp`, `_source_path`, `_load_type`, `_ingestion_date`) + `_source_database`,
  `_source_collection`, `_source_file`.

### Controle
- `<catalog>.landing.ingestion_manifest`: 1 linha por coleção por extração (arquivos, contagens, watermark inicial/final).
  É a **fonte da watermark persistida** e da lista de execuções pendentes para a Bronze.
- `<catalog>.bronze.control_ingestion_log` (R5): 1 linha por coleção por execução, com o resultado da reconciliação.
- `<catalog>.bronze.quarantine_ingestion` (R7): linhas inválidas preservadas com o motivo.

## Decisões técnicas

**Formato dos arquivos na landing:**
```
Decisão: JSON Lines (.jsonl), 1 documento por linha, ObjectId/datas serializados como string ISO.
Justificativa: coleções NoSQL são heterogêneas (campos ausentes, tipos divergentes, aninhados). Parquet exigiria
fixar um schema ANTES da Bronze (perde fidelidade e quebra com drift). JSONL é gravado em streaming linha a linha
(memória constante), é legível por Auto Loader/Spark e preserva o documento como veio.
```

**Trigger do job Bronze:**
```
Decisão: scheduled (Workflow diário) com Auto Loader em trigger(availableNow=True); file_arrival é opcional.
Justificativa: a origem é um lote periódico, não um fluxo contínuo; availableNow processa só os arquivos novos
(checkpoint), encerra e libera o cluster (custo). O Workflow encadeia extração -> Bronze (run_if ALL_DONE).
```

**Estratégia de idempotência na Bronze:**
```
Decisão: append-only + dedup por (_source_id, _record_hash) antes de gravar + checkpoint do Auto Loader +
txnAppId/txnVersion do Delta no foreachBatch.
Justificativa: rodar 2x não duplica (hash igual = ignorado); se o documento mudou na origem, entra como NOVA
versão (Bronze guarda histórico, Silver pega o último). Sem UPDATE/MERGE: preserva a regra append-only.
```

**Tratamento de schema drift:**
```
Decisão: persistir o documento inteiro como JSON string (`document`) + chave/hash/controle em colunas. Sem
inferência de schema na Bronze. Linhas ilegíveis (JSON quebrado / sem _id) vão para quarantine_ingestion.
Justificativa: campo novo/ausente/tipo divergente não pode quebrar nem alterar a ingestão. A Silver aplica
from_json com schema explícito (ou VARIANT) e evolui de forma controlada. Custo: a Bronze não é consultável por
coluna de negócio sem parse (aceito: é camada de preservação).
```

**Modos de carga por coleção:**

| Coleção | Modo | Watermark field | Justificativa |
|---|---|---|---|
| movies | incremental | `lastupdated` (string) | ~21k docs; formato `YYYY-MM-DD HH:MM:SS.nnnnnnnnn` ordena lexicograficamente; validado por regex a cada execução |
| comments | incremental | `date` (ISODate) | maior volume (~50k); campo de data nativo, ideal para watermark |
| users | full | — | ~185 docs; `password` excluído por projection |
| theaters | full | — | ~1,5k docs; GeoJSON aninhado preservado no documento |
| sessions | full | — | pode estar vazia (tratada); `jwt` excluído por projection |
| embedded_movies | full | — | ~3,5k docs; `plot_embedding` (~12 KB/doc) excluído por projection |

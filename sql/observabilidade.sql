-- Consultas para o dashboard (Databricks SQL / Lakeview) sobre bronze.control_ingestion_log.
-- Substitua meu_catalog pelo seu catálogo.

-- 1) Volume gravado por dia e coleção
SELECT DATE(start_time) AS dia, collection, SUM(qtd_gravada_destino) AS linhas_gravadas, SUM(qtd_lida_origem) AS linhas_lidas
FROM meu_catalog.bronze.control_ingestion_log
GROUP BY 1, 2 ORDER BY 1 DESC, 2;

-- 2) Duração média/máxima por coleção
SELECT collection, COUNT(*) AS execucoes, ROUND(AVG(duracao_seg), 2) AS duracao_media_seg, MAX(duracao_seg) AS duracao_max_seg
FROM meu_catalog.bronze.control_ingestion_log GROUP BY 1 ORDER BY duracao_media_seg DESC;

-- 3) Taxa de falha / parcial por dia
SELECT DATE(start_time) AS dia,
       COUNT(*) AS execucoes,
       ROUND(100.0 * SUM(CASE WHEN status = 'FAILED'  THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_failed,
       ROUND(100.0 * SUM(CASE WHEN status = 'PARTIAL' THEN 1 ELSE 0 END) / COUNT(*), 2) AS pct_partial
FROM meu_catalog.bronze.control_ingestion_log GROUP BY 1 ORDER BY 1 DESC;

-- 4) Últimas execuções com problema
SELECT start_time, collection, status, mensagem_erro
FROM meu_catalog.bronze.control_ingestion_log
WHERE status <> 'SUCCESS' ORDER BY start_time DESC LIMIT 50;

-- 5) "O que foi carregado, quando, por qual execução e com qual resultado?" para uma coleção
SELECT _ingestion_id, start_time, end_time, load_type, watermark_inicial, watermark_final,
       qtd_lida_origem, qtd_gravada_destino, status
FROM meu_catalog.bronze.control_ingestion_log
WHERE collection = 'comments' ORDER BY start_time;

-- 6) Linhagem de um registro: de qual execução/arquivo ele veio?
SELECT _source_id, _ingestion_id, _ingestion_timestamp, _source_file, _load_type
FROM meu_catalog.bronze.comments WHERE _source_id = '<ObjectId>';

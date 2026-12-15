# Evidências de execução

Salve aqui os prints exigidos pelo `SEND_WORK.md` (gerados no Databricks pelo notebook `notebooks/04_evidencias.py`):

| Arquivo | O que mostrar |
|---|---|
| `![alt text](image-6.png)` `![alt text](image-7.png)` `![alt text](image-8.png)` `![alt text](image-9.png)` | Preparação do ambiente. |
| `![alt text](image-10.png)` `![alt text](image-11.png)` `![alt text](image-12.png)` | Explorando o ambiente. |
| `![alt text](image-13.png)` `![alt text](image-14.png)` `![alt text](image-15.png)` | Executando a pipeline + Jobs de Extração e Bronze. |
|`![alt text](image-16.png)` `![alt text](image-17.png)`| Execução com comentários. |

| `![alt text](image-2.png)` `![alt text](image-3.png)` `![alt text](image-4.png)` `![alt text](image-5.png)` | reconciliação, idempotência, rastreabilidade segurança |

Roteiro:
1. `00_reset_ambiente` (opcional, para recomeçar do zero) → `02_executar_pipeline` com `collections` vazio → print 1.
2. `02_executar_pipeline` com `collections=comments` → print 2.
3. `03_inserir_comentarios_teste` → `02_executar_pipeline` com `collections=comments` → print 3.
4. `04_evidencias` → prints complementares (reconciliação, idempotência, segurança) e cole a saída do log no corpo do PR.

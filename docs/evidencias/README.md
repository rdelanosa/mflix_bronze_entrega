# Evidências de execução

Salve aqui os prints exigidos pelo `SEND_WORK.md` (gerados no Databricks pelo notebook `notebooks/04_evidencias.py`):

| Arquivo | O que mostrar |
|---|---|
|<img width="886" height="556" alt="image" src="https://github.com/user-attachments/assets/c3d2cd66-ede5-42eb-8041-5618a24893fe" /> | `control_ingestion_log` após a 1ª execução: 6 coleções; `load_type=full` em users/theaters/sessions/embedded_movies; `qtd_lida_origem` batendo com os volumes |
|<img width="886" height="320" alt="image" src="https://github.com/user-attachments/assets/735af3ac-f1bc-4c61-b38d-6391cc44c31f" /><img width="886" height="354" alt="image" src="https://github.com/user-attachments/assets/b363663e-a9f9-4553-a26d-4f04ed95681b" /><img width="886" height="472" alt="image" src="https://github.com/user-attachments/assets/4b4500a9-e60b-4800-b82f-34114abc308d" /><img width="886" height="285" alt="image" src="https://github.com/user-attachments/assets/9d56ac49-07ab-49c6-aa9d-db430e597a5e" /> | Preparação do ambiente |
| `execucao_02_incremental_sem_novidades.png` | 2ª execução (`collections=comments`): `qtd_lida_origem = 0`, `status = SUCCESS` |
| `execucao_03_incremental_com_dados.png` | 3ª execução, após `03_inserir_comentarios_teste`: `qtd_lida_origem` = nº de comentários inseridos; Bronze sem duplicar os anteriores |
|<img width="886" height="428" alt="image" src="https://github.com/user-attachments/assets/1138d311-ebab-4ba2-ac8b-ac996d026a26" /><img width="886" height="308" alt="image" src="https://github.com/user-attachments/assets/d647a72b-f895-44a2-9715-cb69c8aec790" /><img width="886" height="348" alt="image" src="https://github.com/user-attachments/assets/0d3a644e-10cd-4d4e-921f-8624bf47d648" /><img width="886" height="348" alt="image" src="https://github.com/user-attachments/assets/1b48874c-86b1-4884-822b-de930ba54a3a" /> | prints complementares (reconciliação, idempotência, segurança) e saída do log |

Roteiro:
1. `00_reset_ambiente` (opcional, para recomeçar do zero) → `02_executar_pipeline` com `collections` vazio → print 1.
2. `02_executar_pipeline` com `collections=comments` → print 2.
3. `03_inserir_comentarios_teste` → `02_executar_pipeline` com `collections=comments` → print 3.
4. `04_evidencias` → prints complementares (reconciliação, idempotência, segurança) e cole a saída do log no corpo do PR.

# Evidências de execução

Salve aqui os prints exigidos pelo `SEND_WORK.md` (gerados no Databricks pelo notebook `notebooks/04_evidencias.py`):

| Arquivo | O que mostrar |
|---|---|
|<img width="886" height="556" alt="image" src="https://github.com/user-attachments/assets/c3d2cd66-ede5-42eb-8041-5618a24893fe" /> | `control_ingestion_log` após a 1ª execução: 6 coleções; `load_type=full` em users/theaters/sessions/embedded_movies; `qtd_lida_origem` batendo com os volumes |
|<img width="886" height="320" alt="image" src="https://github.com/user-attachments/assets/735af3ac-f1bc-4c61-b38d-6391cc44c31f" /><img width="886" height="354" alt="image" src="https://github.com/user-attachments/assets/b363663e-a9f9-4553-a26d-4f04ed95681b" /><img width="886" height="472" alt="image" src="https://github.com/user-attachments/assets/4b4500a9-e60b-4800-b82f-34114abc308d" /><img width="886" height="285" alt="image" src="https://github.com/user-attachments/assets/9d56ac49-07ab-49c6-aa9d-db430e597a5e" /> | Preparação do ambiente |
|<img width="886" height="626" alt="image" src="https://github.com/user-attachments/assets/af97a565-32ba-4436-8eea-7477e2112fe2" /><img width="886" height="523" alt="image" src="https://github.com/user-attachments/assets/8e80cf0d-aa57-4274-a738-42274f4a33b1" /><img width="886" height="150" alt="image" src="https://github.com/user-attachments/assets/fc309d39-63bf-491a-ab24-d4a0fa04675d" /> | Volume por coleção, watermark de comments, campos sensíveis que NÃO podem chegar na Bronze |
|<img width="886" height="420" alt="image" src="https://github.com/user-attachments/assets/626a4fc3-1057-488d-bed4-a996f88685f0" /><img width="886" height="263" alt="image" src="https://github.com/user-attachments/assets/97465b79-d43b-4eb3-8ad2-742ca0eea150" /><img width="886" height="525" alt="image" src="https://github.com/user-attachments/assets/2b1fa77e-1f1b-4c28-9ae9-65eccc194682" /> | 2ª execução (`collections=comments`): `qtd_lida_origem = 0`, `status = SUCCESS` |
|<img width="886" height="407" alt="image" src="https://github.com/user-attachments/assets/1c75567e-2d7c-461f-9c4f-4d46451e70c8" /><img width="886" height="383" alt="image" src="https://github.com/user-attachments/assets/9ce97017-3a65-499a-97ae-1ffa8187e866" /> | 3ª execução, após `03_inserir_comentarios_teste`: `qtd_lida_origem` = nº de comentários inseridos; Bronze sem duplicar os anteriores |
|<img width="886" height="428" alt="image" src="https://github.com/user-attachments/assets/1138d311-ebab-4ba2-ac8b-ac996d026a26" /><img width="886" height="308" alt="image" src="https://github.com/user-attachments/assets/d647a72b-f895-44a2-9715-cb69c8aec790" /><img width="886" height="348" alt="image" src="https://github.com/user-attachments/assets/0d3a644e-10cd-4d4e-921f-8624bf47d648" /><img width="886" height="494" alt="image" src="https://github.com/user-attachments/assets/33f2ed1d-3b07-4504-86a7-93a23fa0be55" /><img width="1253" height="315" alt="image" src="https://github.com/user-attachments/assets/12f0de55-1dfc-44a1-99a7-fcaf44c4efba" /> | prints complementares (reconciliação, idempotência, segurança) e saída do log |

Roteiro:
1. `00_reset_ambiente` (opcional, para recomeçar do zero) → `02_executar_pipeline` com `collections` vazio → print 1.
2. `02_executar_pipeline` com `collections=comments` → print 2.
3. `03_inserir_comentarios_teste` → `02_executar_pipeline` com `collections=comments` → print 3.
4. `04_evidencias` → prints complementares (reconciliação, idempotência, segurança) e cole a saída do log no corpo do PR.

# ms-pedidos360-kafka-admin

Microservicio administrador de **Apache Kafka** para **Pedidos360** (puerto `8084`). Encapsula `AdminClient` en `KafkaAdminService` para gestionar tópicos, configuraciones de gobernanza e inspección de Consumer Groups.

## Endpoints REST (`/api/kafka-admin`)

| Método | Ruta | Descripción |
|---|---|---|
| `GET` | `/api/kafka-admin/topics` | Lista tópicos con particiones, réplicas, `retention.ms` y `cleanup.policy` |
| `GET` | `/api/kafka-admin/topics/{name}` | Detalle de particiones, líderes, ISR y configuraciones |
| `POST` | `/api/kafka-admin/topics` | Crea un tópico validando nombre, particiones, réplicas, retención y `cleanupPolicy` |
| `PATCH` | `/api/kafka-admin/topics/{name}/config` | Actualiza `retention.ms`, `cleanup.policy` o incrementa particiones |
| `DELETE` | `/api/kafka-admin/topics/{name}` | Elimina un tópico |
| `GET` | `/api/kafka-admin/consumer-groups` | Lista todos los Consumer Groups y su estado |
| `GET` | `/api/kafka-admin/consumer-groups/{groupId}` | Inspecciona miembros activos, particiones asignadas, offsets y `lag` |

Documentación interactiva Swagger UI: `http://localhost:8084/swagger-ui.html`.

## Scripts replicables de gestión

* PowerShell: `.\scripts\kafka-governance.ps1 -Action bootstrap|list-topics|describe-topics|update-retention|inspect-groups`
* Bash: `./scripts/kafka-governance.sh bootstrap|list-topics|describe-topics|update-retention|inspect-groups`

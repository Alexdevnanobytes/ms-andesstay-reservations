# ms-andesstay-reservations

Microservicio de reservas de AndesStay. Gestiona el ciclo de vida de una reserva (creación, edición, cambios de estado y eliminación) y se coordina con `ms-andesstay-catalog` para asignar y liberar unidades.

- **Puerto por defecto:** 8081
- **Stack:** Java 17, Spring Boot 3.4, Spring Data JPA, PostgreSQL (AWS RDS), Spring for Apache Kafka, RabbitMQ
- **Tablas:** `as_reservations` y `as_reservations_processed_events` (las crean las migraciones Flyway de `src/main/resources/db/migration`; Hibernate solo la valida con `ddl-auto: validate`)
- **Acceso:** es un servicio interno. Solo debe ser accesible dentro de la red privada y no debe exponerse directamente a internet.

## Autenticación interna

Todas las rutas exigen el header `X-Internal-Token` con el valor de la variable `INTERNAL_TOKEN`. Sin el header, o con un valor distinto, el servicio responde `401`.

Este servicio también envía ese header a catalog, por lo que **ambos servicios deben usar el mismo token**.

## Configuración

| Variable | Obligatoria | Por defecto | Descripción |
|---|---|---|---|
| `RESERVATIONS_DB_PASSWORD` | Sí | (vacío) | Contraseña de la base de datos |
| `INTERNAL_TOKEN` | Sí | (vacío) | Token compartido entre servicios. Si falta, la app no arranca |
| `RESERVATIONS_DB_USER` | Sí | (sin valor) | Usuario de la base |
| `DB_URL` | Sí | (sin valor) | Cadena de conexión JDBC (`jdbc:postgresql://<host>:5432/andesstay`) |
| `RABBITMQ_PASSWORD` | Sí | (sin valor) | Contraseña de RabbitMQ (AMQP y API de administración) |
| `RABBITMQ_USER` | No | `andesstay` | Usuario de RabbitMQ |
| `RABBITMQ_HOST` | No | `localhost` | Host AMQP de RabbitMQ |
| `RABBITMQ_MANAGEMENT_URL` | No | `http://localhost:15672` | URL de la API de administración de RabbitMQ |
| `CATALOG_URL` | No | `http://localhost:8082` | Dirección de catalog |
| `PORT` | No | `8081` | Puerto HTTP |
| `KAFKA_BOOTSTRAP_SERVERS` | No | `localhost:29092,localhost:29093,localhost:29094` | Brokers Kafka (en AWS: IP privada del EC2 de Kafka) |
| `KAFKA_RESERVATION_TOPIC` | No | `reservation-events` | Tópico donde publica |
| `KAFKA_CATALOG_TOPIC` | No | `catalog-events` | Tópico que consume |
| `KAFKA_RESERVATION_GROUP` | No | `andesstay-reservations-group` | Consumer group |
| `KAFKA_ENABLED` | No | `true` | `false` apaga productor y consumidor (pruebas sin broker) |
| `KAFKA_PARTITIONS`, `KAFKA_REPLICATION_FACTOR` | No | `3`, `3` | Particiones y réplicas de la DLT que crea el servicio |
| `DB_POOL_SIZE` | No | `5` | Conexiones máximas a PostgreSQL |

Las contraseñas y el token no se guardan en el repositorio: se definen como variables de entorno.

## Cómo ejecutarlo

```powershell
$env:RESERVATIONS_DB_PASSWORD="<contraseña>"
$env:INTERNAL_TOKEN="<token compartido>"
$env:RABBITMQ_PASSWORD="<contraseña>"
mvn spring-boot:run
```

Kafka local: levantar el cluster de `andesstay-infraestructura` (brokers en `localhost:29092-29094`). Sin Kafka, usar `KAFKA_ENABLED=false`.

Pruebas automáticas:

```powershell
mvn test
```

Para reservar y confirmar hace falta que catalog esté corriendo en `CATALOG_URL`.

## Modelo de reserva

```json
{
  "id": "b338054e-a2d4-4603-972f-db50b489eafc",
  "guestId": "huesped-1",
  "unitId": "c61709c9-c1f7-4eff-aebb-85c91b2537e8",
  "checkIn": "2026-10-10",
  "checkOut": "2026-10-15",
  "status": "CREADA",
  "createdAt": "2026-09-24T05:25:44.189740Z"
}
```

## Endpoints

Base: `/api/reservations`

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| GET | `/api/reservations` | no lleva. Filtro opcional `?guestId=` | `200` lista de reservas, de la más reciente a la más antigua |
| GET | `/api/reservations/{id}` | no lleva | `200` la reserva. `404` si no existe |
| POST | `/api/reservations` | `guestId`, `unitId`, `checkIn`, `checkOut` | `201` reserva en estado `CREADA`. `400` si los datos son inválidos |
| PUT | `/api/reservations/{id}` | `unitId`, `checkIn`, `checkOut` | `200` reserva actualizada. `409` si no está en `CREADA`. `404` si no existe |
| DELETE | `/api/reservations/{id}` | no lleva | `204`. `409` si no está en `CREADA` ni `CANCELADA`. `404` si no existe |
| PATCH | `/api/reservations/{id}/status` | `{ "status": "<ESTADO>" }` | `200` reserva con el nuevo estado. `409` si la transición no es válida |

Fechas en formato `AAAA-MM-DD`. La salida (`checkOut`) debe ser posterior a la entrada (`checkIn`), o el servicio responde `400`.

## Estados y transiciones

Estados: `CREADA`, `CONFIRMADA`, `CHECKIN_PENDIENTE`, `EN_ESTADIA`, `CHECKOUT`, `CANCELADA`.

```mermaid
stateDiagram-v2
    [*] --> CREADA
    CREADA --> CONFIRMADA
    CONFIRMADA --> CHECKIN_PENDIENTE
    CHECKIN_PENDIENTE --> EN_ESTADIA
    EN_ESTADIA --> CHECKOUT
    CREADA --> CANCELADA
    CONFIRMADA --> CANCELADA
    CHECKIN_PENDIENTE --> CANCELADA
    CHECKOUT --> [*]
    CANCELADA --> [*]
```

`CHECKOUT` y `CANCELADA` son estados finales. Desde `EN_ESTADIA` no se puede cancelar.

### Efecto sobre el catálogo

| Transición | Llamada a catalog |
|---|---|
| `CREADA → CONFIRMADA` | `POST /internal/allocations`: asigna la unidad en esas fechas |
| `EN_ESTADIA → CHECKOUT` | `DELETE /internal/allocations/{id}`: libera la unidad |
| `CONFIRMADA → CANCELADA` o `CHECKIN_PENDIENTE → CANCELADA` | `DELETE /internal/allocations/{id}`: libera la unidad |
| `CREADA → CANCELADA` | ninguna (la unidad nunca se asignó) |

Crear una reserva **no** valida la disponibilidad ni que la unidad exista. Esa validación ocurre al confirmar. Si falla el guardado local después de llamar a catalog, el servicio intenta compensar la operación, pero esto no reemplaza una transacción distribuida.

## Eventos Kafka

Reservations **publica** cada cambio de una reserva en `reservation-events` y **consume** `catalog-events` para reaccionar a cambios de las unidades. Catalog hace lo inverso (ver el README de `ms-andesstay-catalog`).

```
ReservationService ──(evento de dominio)──> después del commit ──┬─> KafkaReservationPublisher ──> reservation-events ──> catalog
                                                                 └─> RabbitReservationPublisher ──> RabbitMQ
catalog-events ──> CatalogEventListener ──> EventValidator ──> CatalogEventHandler ──> ReservationService
```

### Separación negocio / mensajería

- `ReservationService` no conoce Kafka ni RabbitMQ: publica un evento de dominio (`ReservationChanged`) con `ApplicationEventPublisher`.
- `KafkaReservationPublisher` y `RabbitReservationPublisher` lo escuchan con `@TransactionalEventListener(AFTER_COMMIT)`: solo se publica lo que quedó guardado en la base. Ambos envían el mismo `eventId`.
- Si el broker no responde, el error se registra en el log y la operación HTTP no falla (`max.block.ms` = 5 s). La mejora natural es un *outbox* transaccional.

### Contrato `ReservationEvent` v1 (tópico `reservation-events`, clave = `reservationId`)

```json
{
  "eventId": "11b38823-9356-4715-bdc1-c63737378716",
  "schemaVersion": 1,
  "eventType": "reservation.status.confirmada",
  "occurredAt": "2026-12-02T23:13:41.512Z",
  "reservationId": "fd4a1a47-e247-462b-86e4-96a8aedd240f",
  "guestId": "guest-demo-001",
  "unitId": "4af218cf-6652-4ef8-b877-913fd51164c2",
  "status": "CONFIRMADA",
  "checkIn": "2027-01-10",
  "checkOut": "2027-01-12"
}
```

`eventType`: `reservation.created` o `reservation.status.<estado en minúsculas>`. La clave por reserva garantiza que todos sus eventos caen en la misma partición y se consumen en orden. Ejemplo versionado en `src/test/resources/contracts/reservation-event.v1.json`.

### Consumo de `catalog-events` (`CatalogEvent` v1, clave = `unitId`)

| `eventType` | Reacción |
|---|---|
| `unit.deactivated` | Cancela las reservas en `CREADA` de esa unidad (las confirmadas no se tocan: la asignación ya existe) |
| `unit.created`, `unit.updated`, `unit.allocated`, `unit.released` | Solo se registran |

- **Consumer group** `andesstay-reservations-group`, `concurrency: 3` (un hilo por partición).
- **Validación**: Bean Validation sobre el DTO (`EventValidator`). Un evento inválido lanza `InvalidEventException`.
- **Idempotencia**: el `eventId` procesado se guarda en `as_reservations_processed_events` en la misma transacción que el efecto; un duplicado se descarta.
- **Offsets**: `enable-auto-commit: false` y `ack-mode: record`: el offset se confirma después de procesar cada mensaje.

### Configuración del cliente

| Productor | Consumidor |
|---|---|
| `acks=all` + `enable.idempotence=true` (con `min.insync.replicas=2` del tópico) | `ErrorHandlingDeserializer` + `JsonDeserializer` con tipo por defecto y paquete de confianza |
| `retries=10`, `delivery.timeout.ms=120000`, `max.block.ms=5000` | `auto-offset-reset: earliest`, `isolation-level: read-committed` |
| `compression.type=lz4`, `linger.ms=10` | `max-poll-records: 50` |
| `JsonSerializer` sin headers de tipo Java: el contrato es el JSON | `spring.json.use.type.headers: false` |

### Reintentos y DLT

- `DefaultErrorHandler` con backoff exponencial: 3 reintentos (0,5 s, 1 s, 2 s).
- Agotados los reintentos, el mensaje va a `catalog-events.DLT` en la **misma partición**, con headers de la excepción. La DLT la crea el servicio al arrancar (3 particiones, RF 3, retención 14 días).
- No se reintentan: `InvalidEventException` (el evento no va a mejorar) ni JSON corrupto (se publica en la DLT como bytes originales).

### Observabilidad

- Logs con tópico, partición, offset, clave y `eventId` en cada envío y consumo.
- `GET /internal/events/recent`: últimos eventos publicados y consumidos con su resultado (`OK`, `PROCESADO: ...`, `DUPLICADO`, `Enviado a DLT: ...`). El BFF lo expone a ADMIN como `GET /api/kafka/events/reservations`.

### Pruebas automáticas

| Prueba | Qué verifica |
|---|---|
| `EventContractTest` | El JSON coincide con el contrato v1 (fecha ISO-8601 UTC) y la validación rechaza eventos incompletos |
| `KafkaClientConfigTest` | Propiedades de productor y consumidor (acks, idempotencia, deserializadores) |
| `KafkaEventFlowTest` (`@EmbeddedKafka` + H2) | Publicación con clave, consumo de `unit.deactivated` que cancela reservas, duplicado descartado, evento inválido y JSON corrupto a la DLT |

```bash
mvn test   # JDK 17-21
```

## Códigos de error

| Código | Cuándo |
|---|---|
| `400` | Datos inválidos o salida no posterior a la entrada |
| `401` | Falta el header `X-Internal-Token` o es incorrecto |
| `404` | La reserva no existe (o catalog no encuentra la unidad al confirmar) |
| `409` | Edición fuera de `CREADA`, eliminación sin cancelar, transición inválida, o unidad ocupada al confirmar |
| `503` | Catalog no está disponible |

El cuerpo de las respuestas de error incluye `status` y `error` (por ejemplo `Conflict`), pero no el mensaje detallado.

## Pruebas manuales realizadas (reglas de negocio)

Con ambos servicios corriendo contra la misma base y una unidad de prueba:

| Prueba | Resultado |
|---|---|
| Crear dos reservas para la misma unidad con fechas que se superponen | `201` las dos |
| Confirmar la primera | `200`, estado `CONFIRMADA` |
| Confirmar la segunda (unidad ocupada) | `409` |
| Transición inválida `CREADA → EN_ESTADIA` | `409` |
| Editar una reserva `CONFIRMADA` | `409` |
| Eliminar una reserva `CONFIRMADA` sin cancelar | `409` |
| Cancelar la reserva confirmada | `200`, estado `CANCELADA` |
| Consultar disponibilidad de la unidad tras cancelar | `{"available": true}` |
| Confirmar la segunda reserva tras la cancelación | `200`, estado `CONFIRMADA` |

// =====================================================================================================
// CatalogEventListener · ms-andesstay-reservations
// ROL KAFKA: CONSUMIDOR del tópico "catalog-events" (lo publica ms-andesstay-catalog).
//            Consumer group: andesstay-reservations-group · 3 hilos (uno por partición).
// QUÉ HACE : recibe cada mensaje ya deserializado como CatalogEvent, lo valida (contrato + clave) y
//            delega la reacción de negocio en CatalogEventHandler. No contiene lógica de negocio.
// FLUJO    : broker -> ErrorHandlingDeserializer(JsonDeserializer) -> onCatalogEvent() -> EventValidator
//            -> CatalogEventHandler -> commit del offset. Si lanza excepción -> DefaultErrorHandler
//            (reintentos) -> catalog-events.DLT.
// =====================================================================================================
package cl.andesstay.reservations.messaging.kafka;

import cl.andesstay.reservations.CatalogEventHandler;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumidor del tópico catalog-events (grupo andesstay-reservations-group).
 *
 * Solo hace mensajería: valida el contrato y la clave, delega en CatalogEventHandler (negocio) y
 * registra el resultado. El offset se confirma después de procesar cada registro (ack-mode record).
 * Si algo falla, el DefaultErrorHandler de KafkaConfig reintenta y, al agotar, envía a catalog-events.DLT.
 */
@Component
// Solo existe si Kafka está habilitado (KAFKA_ENABLED=true, valor por defecto).
@ConditionalOnProperty(prefix = "andesstay.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class CatalogEventListener {
    private static final Logger log = LoggerFactory.getLogger(CatalogEventListener.class);
    private final EventValidator validator;      // Bean Validation del DTO + versión de contrato
    private final CatalogEventHandler handler;   // lógica de negocio (idempotente)
    private final RecentEvents recent;           // historial para /internal/events/recent

    // -------------------------------------------------------------------------------------------------
    // Constructor: Spring inyecta las dependencias.
    // -------------------------------------------------------------------------------------------------
    public CatalogEventListener(EventValidator validator, CatalogEventHandler handler, RecentEvents recent) {
        this.validator = validator; this.handler = handler; this.recent = recent;
    }

    // -------------------------------------------------------------------------------------------------
    // [CONSUMIR] Un mensaje de catalog-events.
    // @KafkaListener: Spring crea el consumidor con spring.kafka.consumer.* (sin auto-commit,
    //   earliest, read_committed) y lo une al grupo. Tópico y grupo vienen de variables de entorno.
    // Si el método termina sin excepción, el offset se confirma (ack-mode: record).
    // -------------------------------------------------------------------------------------------------
    @KafkaListener(id = "reservations-catalog-events", topics = "${andesstay.kafka.catalog-topic}",
        groupId = "${andesstay.kafka.consumer-group}")
    public void onCatalogEvent(ConsumerRecord<String, CatalogEvent> record) {
        // 1) Valor ya convertido de JSON a CatalogEvent por el JsonDeserializer.
        CatalogEvent event = record.value();
        if (event == null) throw new InvalidEventException("Mensaje sin contenido (null)");
        // 2) Validar el contrato: campos obligatorios, eventType permitido y schemaVersion soportada.
        //    Si falla -> InvalidEventException -> va directo a la DLT (no se reintenta).
        validator.validate(event, event.schemaVersion(), CatalogEvent.SCHEMA_VERSION);
        // 3) La clave del mensaje debe ser el unitId del cuerpo (el productor particiona por unidad).
        if (!Objects.equals(record.key(), event.unitId()))
            throw new InvalidEventException("La clave del mensaje (" + record.key() + ") no coincide con unitId");
        // 4) Negocio: reaccionar al cambio de la unidad (idempotente por eventId).
        String outcome = handler.onUnitChanged(event.eventId(), event.eventType(), event.unitId());
        // 5) Trazabilidad: tópico, partición, offset y resultado en el log y en /internal/events/recent.
        log.info("Kafka consumido topic={} partition={} offset={} key={} eventId={} type={} -> {}",
            record.topic(), record.partition(), record.offset(), record.key(), event.eventId(), event.eventType(), outcome);
        recent.consumed(record, event.eventId(), event.eventType(), outcome);
    }
}

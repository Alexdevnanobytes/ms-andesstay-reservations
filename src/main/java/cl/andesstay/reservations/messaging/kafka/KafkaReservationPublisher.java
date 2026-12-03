// =====================================================================================================
// KafkaReservationPublisher · ms-andesstay-reservations
// ROL KAFKA: PRODUCTOR del tópico "reservation-events" (lo consume ms-andesstay-catalog).
// QUÉ HACE : toma el evento de dominio ReservationChanged (creación o cambio de estado de una reserva),
//            lo convierte al DTO ReservationEvent y lo envía a Kafka con KafkaTemplate.
// FLUJO    : ReservationService -> ReservationChanged -> [commit en BD] -> on() -> KafkaTemplate.send()
//            -> broker (acks=all) -> callback con partición/offset -> log + RecentEvents.
// =====================================================================================================
package cl.andesstay.reservations.messaging.kafka;

import cl.andesstay.reservations.ReservationChanged;
import cl.andesstay.reservations.messaging.ReservationEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * Productor Kafka del tópico reservation-events. Escucha el evento de dominio después del commit y lo
 * envía con clave = reservationId: todos los eventos de una reserva caen en la misma partición y el
 * consumidor los recibe en orden. El envío es asíncrono; el resultado (partición y offset) se registra.
 */
@Component
// Solo existe si Kafka está habilitado (KAFKA_ENABLED=true, valor por defecto). En pruebas sin broker se apaga.
@ConditionalOnProperty(prefix = "andesstay.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class KafkaReservationPublisher {
    private static final Logger log = LoggerFactory.getLogger(KafkaReservationPublisher.class);
    // KafkaTemplate lo crea Spring Boot con la configuración spring.kafka.producer.* de application.yml
    // (acks=all, idempotencia, JsonSerializer sin headers de tipo Java).
    private final KafkaTemplate<String, Object> template;
    private final KafkaTopicsProperties topics;   // nombres de tópicos desde variables de entorno
    private final RecentEvents recent;            // historial en memoria para /internal/events/recent

    // -------------------------------------------------------------------------------------------------
    // Constructor: Spring inyecta las dependencias.
    // -------------------------------------------------------------------------------------------------
    public KafkaReservationPublisher(KafkaTemplate<String, Object> template, KafkaTopicsProperties topics, RecentEvents recent) {
        this.template = template; this.topics = topics; this.recent = recent;
    }

    // -------------------------------------------------------------------------------------------------
    // [PUBLICAR] Evento de dominio -> mensaje Kafka.
    // AFTER_COMMIT: solo se ejecuta si la transacción de la reserva se confirmó en la base de datos.
    //   Si hubo rollback, no se publica nada (Kafka nunca anuncia algo que no quedó guardado).
    // fallbackExecution = true: también se ejecuta si el evento se publica fuera de una transacción.
    // -------------------------------------------------------------------------------------------------
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void on(ReservationChanged change) {
        // 1) Traducir el evento interno al contrato público (DTO versionado con schemaVersion).
        ReservationEvent event = ReservationEvent.from(change);
        String topic = topics.reservationTopic();
        try {
            // 2) Enviar: tópico, CLAVE = reservationId (define la partición y garantiza el orden) y valor = DTO.
            //    send() es asíncrono: devuelve un CompletableFuture y no bloquea la petición HTTP.
            template.send(topic, event.reservationId(), event).whenComplete((result, ex) -> {
                // 3a) El broker rechazó o no confirmó el mensaje tras los reintentos del productor.
                if (ex != null) {
                    log.error("Kafka: no se pudo publicar {} ({}) de la reserva {}", event.eventId(), event.eventType(),
                        event.reservationId(), ex);
                    return;
                }
                // 3b) Confirmado por el broker: registrar partición y offset asignados.
                var meta = result.getRecordMetadata();
                log.info("Kafka publicado topic={} partition={} offset={} key={} eventId={} type={}",
                    topic, meta.partition(), meta.offset(), event.reservationId(), event.eventId(), event.eventType());
                recent.published(topic, meta.partition(), meta.offset(), event.reservationId(), event.eventId(), event.eventType());
            });
        } catch (RuntimeException ex) {
            // 4) Sin metadatos del cluster en max.block.ms (broker caído): la reserva ya está guardada.
            // Mejora posterior: patrón outbox para reintentar la publicación desde la base de datos.
            log.error("Kafka no disponible: evento {} ({}) de la reserva {} no publicado",
                event.eventId(), event.eventType(), event.reservationId(), ex);
        }
    }
}

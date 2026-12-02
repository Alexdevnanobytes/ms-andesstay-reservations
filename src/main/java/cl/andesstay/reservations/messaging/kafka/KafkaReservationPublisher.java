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
@ConditionalOnProperty(prefix = "andesstay.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class KafkaReservationPublisher {
    private static final Logger log = LoggerFactory.getLogger(KafkaReservationPublisher.class);
    private final KafkaTemplate<String, Object> template;
    private final KafkaTopicsProperties topics;
    private final RecentEvents recent;

    public KafkaReservationPublisher(KafkaTemplate<String, Object> template, KafkaTopicsProperties topics, RecentEvents recent) {
        this.template = template; this.topics = topics; this.recent = recent;
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void on(ReservationChanged change) {
        ReservationEvent event = ReservationEvent.from(change);
        String topic = topics.reservationTopic();
        try {
            template.send(topic, event.reservationId(), event).whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("Kafka: no se pudo publicar {} ({}) de la reserva {}", event.eventId(), event.eventType(),
                        event.reservationId(), ex);
                    return;
                }
                var meta = result.getRecordMetadata();
                log.info("Kafka publicado topic={} partition={} offset={} key={} eventId={} type={}",
                    topic, meta.partition(), meta.offset(), event.reservationId(), event.eventId(), event.eventType());
                recent.published(topic, meta.partition(), meta.offset(), event.reservationId(), event.eventId(), event.eventType());
            });
        } catch (RuntimeException ex) {
            // Sin metadatos del cluster en max.block.ms (broker caído): la reserva ya está guardada.
            // Mejora posterior: patrón outbox para reintentar la publicación desde la base de datos.
            log.error("Kafka no disponible: evento {} ({}) de la reserva {} no publicado",
                event.eventId(), event.eventType(), event.reservationId(), ex);
        }
    }
}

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
@ConditionalOnProperty(prefix = "andesstay.kafka", name = "enabled", havingValue = "true", matchIfMissing = true)
public class CatalogEventListener {
    private static final Logger log = LoggerFactory.getLogger(CatalogEventListener.class);
    private final EventValidator validator;
    private final CatalogEventHandler handler;
    private final RecentEvents recent;

    public CatalogEventListener(EventValidator validator, CatalogEventHandler handler, RecentEvents recent) {
        this.validator = validator; this.handler = handler; this.recent = recent;
    }

    @KafkaListener(id = "reservations-catalog-events", topics = "${andesstay.kafka.catalog-topic}",
        groupId = "${andesstay.kafka.consumer-group}")
    public void onCatalogEvent(ConsumerRecord<String, CatalogEvent> record) {
        CatalogEvent event = record.value();
        if (event == null) throw new InvalidEventException("Mensaje sin contenido (null)");
        validator.validate(event, event.schemaVersion(), CatalogEvent.SCHEMA_VERSION);
        if (!Objects.equals(record.key(), event.unitId()))
            throw new InvalidEventException("La clave del mensaje (" + record.key() + ") no coincide con unitId");
        String outcome = handler.onUnitChanged(event.eventId(), event.eventType(), event.unitId());
        log.info("Kafka consumido topic={} partition={} offset={} key={} eventId={} type={} -> {}",
            record.topic(), record.partition(), record.offset(), record.key(), event.eventId(), event.eventType(), outcome);
        recent.consumed(record, event.eventId(), event.eventType(), outcome);
    }
}

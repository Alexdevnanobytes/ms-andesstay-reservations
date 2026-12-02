package cl.andesstay.reservations.messaging;

import cl.andesstay.reservations.ReservationChanged;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

/**
 * Adaptador RabbitMQ: escucha el evento de dominio ReservationChanged y lo publica en los exchanges
 * solo después del commit (AFTER_COMMIT), así nunca se informa una reserva que terminó en rollback.
 * fallbackExecution = true permite publicar también si el evento se emite fuera de una transacción.
 *
 * reservation.created va al exchange direct; los cambios de estado al exchange topic, para que una
 * publicación llegue a varias colas (tickets y auditoría).
 */
@Component
public class RabbitReservationPublisher {
    private static final Logger log = LoggerFactory.getLogger(RabbitReservationPublisher.class);
    private final RabbitTemplate rabbitTemplate;

    public RabbitReservationPublisher(RabbitTemplate rabbitTemplate) { this.rabbitTemplate = rabbitTemplate; }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT, fallbackExecution = true)
    public void on(ReservationChanged change) {
        ReservationEvent event = ReservationEvent.from(change);
        String exchange = ReservationEvent.CREATED.equals(event.eventType())
            ? RabbitTopology.DIRECT_EXCHANGE : RabbitTopology.TOPIC_EXCHANGE;
        try {
            rabbitTemplate.convertAndSend(exchange, event.eventType(), event);
        } catch (AmqpException ex) {
            // La reserva ya está guardada: un broker caído no debe convertir la respuesta en error 500.
            // Mejora posterior: patrón outbox para reintentar la publicación desde la base de datos.
            log.error("RabbitMQ no disponible: evento {} ({}) de la reserva {} no publicado",
                event.eventId(), event.eventType(), event.reservationId(), ex);
        }
    }
}

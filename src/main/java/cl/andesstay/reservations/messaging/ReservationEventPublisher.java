package cl.andesstay.reservations.messaging;

import cl.andesstay.reservations.Reservation;
import java.time.Instant;
import java.util.UUID;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Construye y publica los eventos de reserva solamente después de confirmar la transacción.
 * Así evita informar a RabbitMQ sobre una reserva o cambio de estado que finalmente se revierta
 * en PostgreSQL.
 */
@Component
public class ReservationEventPublisher {
    private final RabbitTemplate rabbitTemplate;

    public ReservationEventPublisher(RabbitTemplate rabbitTemplate) { this.rabbitTemplate = rabbitTemplate; }

    /**
     * Crea el contrato JSON (JavaScript Object Notation) usando los datos ya guardados de la
     * reserva. Cada publicación obtiene un eventId nuevo, independiente del reservationId.
     *
     * Los eventos reservation.created se publican en el exchange direct. Los cambios de estado
     * se publican en el exchange topic para que una publicación pueda llegar a varias colas.
     */
    public void publishAfterCommit(Reservation reservation, String eventType) {
        ReservationEvent event = new ReservationEvent(UUID.randomUUID().toString(), ReservationEvent.SCHEMA_VERSION, eventType,
            Instant.now(), reservation.getId(), reservation.getGuestId(), reservation.getUnitId(),
            reservation.getStatus().name(), reservation.getCheckIn().toString(), reservation.getCheckOut().toString());
        Runnable publish = () -> {
            String exchange = ReservationEvent.CREATED.equals(eventType)
                ? RabbitTopology.DIRECT_EXCHANGE : RabbitTopology.TOPIC_EXCHANGE;
            rabbitTemplate.convertAndSend(exchange, eventType, event);
        };
        // Si existe una transacción activa, registra la publicación para ejecutarla tras el commit.
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override public void afterCommit() { publish.run(); }
            });
        } else {
            // Permite publicar directamente cuando el método se utiliza fuera de una transacción.
            publish.run();
        }
    }
}

package cl.andesstay.reservations.messaging;

import com.rabbitmq.client.Channel;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

/**
 * Consumidores de demostración para notificaciones, tickets y auditoría.
 * Cada consumidor confirma manualmente los eventos válidos mediante ACK (Acknowledgement) y
 * rechaza los inválidos mediante NACK (Negative Acknowledgement) sin reencolarlos. La topología
 * envía los rechazados a su DLQ (Dead Letter Queue) correspondiente.
 */
@Component
public class ReservationEventConsumers {
    private static final Logger log = LoggerFactory.getLogger(ReservationEventConsumers.class);

    @RabbitListener(queues = RabbitTopology.NOTIFICATIONS_QUEUE, ackMode = "MANUAL")
    // Recibe los eventos de creación destinados al proceso de notificaciones.
    public void notifyGuest(ReservationEvent event, Message message, Channel channel) throws IOException {
        consume("notifications", event, message, channel);
    }

    @RabbitListener(queues = RabbitTopology.TICKETS_QUEUE, ackMode = "MANUAL")
    // Recibe los cambios de estado que podrían originar tickets o tareas operativas.
    public void createTicket(ReservationEvent event, Message message, Channel channel) throws IOException {
        consume("tickets", event, message, channel);
    }

    @RabbitListener(queues = RabbitTopology.AUDIT_QUEUE, ackMode = "MANUAL")
    // Recibe una copia de los eventos topic para registrar su trazabilidad.
    public void audit(ReservationEvent event, Message message, Channel channel) throws IOException {
        consume("audit", event, message, channel);
    }

    private void consume(String destination, ReservationEvent event, Message message, Channel channel) throws IOException {
        // El delivery tag identifica esta entrega dentro del canal y se usa para ACK o NACK.
        long tag = message.getMessageProperties().getDeliveryTag();
        try {
            // Validación mínima del contrato. No comprueba todavía fechas, estado ni duplicados.
            if (event == null || event.eventId() == null || event.reservationId() == null || event.eventType() == null)
                throw new IllegalArgumentException("Invalid reservation event");
            log.info("RabbitMQ {} consumer processed event={} reservation={} type={}",
                destination, event.eventId(), event.reservationId(), event.eventType());
            // Confirma únicamente este mensaje después de procesarlo correctamente.
            channel.basicAck(tag, false);
        } catch (RuntimeException ex) {
            log.error("Rejecting invalid event from {} queue; routing to DLQ", destination, ex);
            // Rechaza únicamente este mensaje y no lo reencola; el DLX lo dirige hacia la DLQ.
            channel.basicNack(tag, false, false);
        }
    }
}

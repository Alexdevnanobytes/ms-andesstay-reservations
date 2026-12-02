package cl.andesstay.reservations.messaging;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;

/**
 * Declaración central de la topología RabbitMQ de Reservations.
 * Spring crea al iniciar los exchanges, las colas principales, las DLQ (Dead Letter Queue) y
 * los bindings. Todos los recursos son durables, pero las colas actuales son classic y no quorum.
 */
@Configuration
public class RabbitTopology {
    // Convierte ReservationEvent a JSON al publicar y reconstruye el objeto al consumir.
    @Bean Jackson2JsonMessageConverter rabbitJsonMessageConverter() { return new Jackson2JsonMessageConverter(); }
    public static final String DIRECT_EXCHANGE = "andesstay.events.direct";
    public static final String TOPIC_EXCHANGE = "andesstay.events.topic";
    public static final String DEAD_LETTER_EXCHANGE = "andesstay.events.dlx";
    public static final String NOTIFICATIONS_QUEUE = "q.reservation.notifications";
    public static final String TICKETS_QUEUE = "q.reservation.tickets";
    public static final String AUDIT_QUEUE = "q.reservation.audit";
    public static final String NOTIFICATIONS_DLQ = NOTIFICATIONS_QUEUE + ".dlq";
    public static final String TICKETS_DLQ = TICKETS_QUEUE + ".dlq";
    public static final String AUDIT_DLQ = AUDIT_QUEUE + ".dlq";

    // Exchange direct: exige coincidencia exacta de la routing key.
    @Bean DirectExchange reservationDirectExchange() { return new DirectExchange(DIRECT_EXCHANGE, true, false); }
    // Exchange topic: permite patrones como reservation.status.* y reservation.#.
    @Bean TopicExchange reservationTopicExchange() { return new TopicExchange(TOPIC_EXCHANGE, true, false); }
    // DLX (Dead Letter Exchange): enruta los mensajes rechazados hacia las colas de error.
    @Bean DirectExchange reservationDeadLetterExchange() { return new DirectExchange(DEAD_LETTER_EXCHANGE, true, false); }

    // Colas principales que reciben los eventos para su procesamiento normal.
    @Bean Queue notificationsQueue() { return workQueue(NOTIFICATIONS_QUEUE, NOTIFICATIONS_DLQ); }
    @Bean Queue ticketsQueue() { return workQueue(TICKETS_QUEUE, TICKETS_DLQ); }
    @Bean Queue auditQueue() { return workQueue(AUDIT_QUEUE, AUDIT_DLQ); }
    // Colas de error sin consumidores automáticos; conservan mensajes para diagnóstico.
    @Bean Queue notificationsDlq() { return QueueBuilder.durable(NOTIFICATIONS_DLQ).build(); }
    @Bean Queue ticketsDlq() { return QueueBuilder.durable(TICKETS_DLQ).build(); }
    @Bean Queue auditDlq() { return QueueBuilder.durable(AUDIT_DLQ).build(); }

    // reservation.created llega únicamente a la cola de notificaciones.
    @Bean Binding notificationsBinding(Queue notificationsQueue, DirectExchange reservationDirectExchange) {
        return BindingBuilder.bind(notificationsQueue).to(reservationDirectExchange).with("reservation.created");
    }
    // Cualquier cambio con una palabra final llega a la cola de tickets.
    @Bean Binding ticketsBinding(Queue ticketsQueue, TopicExchange reservationTopicExchange) {
        return BindingBuilder.bind(ticketsQueue).to(reservationTopicExchange).with("reservation.status.*");
    }
    // Los eventos reservation publicados en el topic llegan también a auditoría.
    @Bean Binding auditBinding(Queue auditQueue, TopicExchange reservationTopicExchange) {
        return BindingBuilder.bind(auditQueue).to(reservationTopicExchange).with("reservation.#");
    }
    @Bean Binding notificationsDlqBinding(Queue notificationsDlq, DirectExchange reservationDeadLetterExchange) {
        return BindingBuilder.bind(notificationsDlq).to(reservationDeadLetterExchange).with(NOTIFICATIONS_DLQ);
    }
    @Bean Binding ticketsDlqBinding(Queue ticketsDlq, DirectExchange reservationDeadLetterExchange) {
        return BindingBuilder.bind(ticketsDlq).to(reservationDeadLetterExchange).with(TICKETS_DLQ);
    }
    @Bean Binding auditDlqBinding(Queue auditDlq, DirectExchange reservationDeadLetterExchange) {
        return BindingBuilder.bind(auditDlq).to(reservationDeadLetterExchange).with(AUDIT_DLQ);
    }

    /**
     * Construye una cola durable y define a qué DLQ debe enviarse un mensaje rechazado.
     * La deadLetterRoutingKey permite que el DLX seleccione la DLQ exacta.
     */
    private Queue workQueue(String name, String deadLetterQueue) {
        return QueueBuilder.durable(name)
            .deadLetterExchange(DEAD_LETTER_EXCHANGE)
            .deadLetterRoutingKey(deadLetterQueue)
            .build();
    }
}

package cl.andesstay.reservations;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

/**
 * Evento de dominio: "una reserva se creó o cambió de estado".
 *
 * ReservationService lo publica con ApplicationEventPublisher sin saber nada de RabbitMQ ni de Kafka.
 * Los adaptadores de mensajería (paquete messaging) lo escuchan después del commit y lo traducen
 * al contrato ReservationEvent. Es una foto inmutable de la reserva en ese momento, con un eventId
 * único, así RabbitMQ y Kafka publican el mismo evento con el mismo identificador.
 */
public record ReservationChanged(
    String eventId,
    Instant occurredAt,
    String eventType,
    String reservationId,
    String guestId,
    String unitId,
    String status,
    LocalDate checkIn,
    LocalDate checkOut
) {
    public static final String CREATED = "reservation.created";
    public static final String STATUS_PREFIX = "reservation.status.";

    public static ReservationChanged of(Reservation r, String eventType) {
        return new ReservationChanged(UUID.randomUUID().toString(), Instant.now(), eventType, r.getId(),
            r.getGuestId(), r.getUnitId(), r.getStatus().name(), r.getCheckIn(), r.getCheckOut());
    }

    public static String statusChanged(ReservationStatus status) {
        return STATUS_PREFIX + status.name().toLowerCase();
    }
}

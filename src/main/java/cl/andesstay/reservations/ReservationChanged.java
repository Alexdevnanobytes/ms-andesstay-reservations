// =====================================================================================================
// ReservationChanged · ms-andesstay-reservations
// ROL KAFKA: EVENTO DE DOMINIO (interno, no viaja por la red). Es el punto que separa el negocio de la
//            mensajería: ReservationService lo publica con ApplicationEventPublisher y no sabe quién lo
//            escucha. Lo escuchan KafkaReservationPublisher y RabbitReservationPublisher (AFTER_COMMIT).
// =====================================================================================================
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
    // Tipos de evento: reservation.created o reservation.status.<estado> (ej. reservation.status.confirmada).
    public static final String CREATED = "reservation.created";
    public static final String STATUS_PREFIX = "reservation.status.";

    // -------------------------------------------------------------------------------------------------
    // [CREAR] Foto de la reserva con un eventId nuevo (UUID) y la hora actual.
    // -------------------------------------------------------------------------------------------------
    public static ReservationChanged of(Reservation r, String eventType) {
        return new ReservationChanged(UUID.randomUUID().toString(), Instant.now(), eventType, r.getId(),
            r.getGuestId(), r.getUnitId(), r.getStatus().name(), r.getCheckIn(), r.getCheckOut());
    }

    // -------------------------------------------------------------------------------------------------
    // [TIPO] Nombre del evento para un cambio de estado: CONFIRMADA -> reservation.status.confirmada.
    // -------------------------------------------------------------------------------------------------
    public static String statusChanged(ReservationStatus status) {
        return STATUS_PREFIX + status.name().toLowerCase();
    }
}

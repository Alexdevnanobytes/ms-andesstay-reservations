package cl.andesstay.reservations.messaging;

import java.time.Instant;

/**
 * Contrato del evento que Reservations publica cuando una reserva se crea o cambia de estado.
 *
 * eventId identifica de forma única este evento, mientras que reservationId identifica la
 * reserva de negocio. schemaVersion permite evolucionar el formato y occurredAt registra el
 * momento en que el backend construyó el evento. Los demás campos entregan al consumidor el
 * contexto básico de la reserva sin obligarlo a consultar inmediatamente la base de datos.
 */
public record ReservationEvent(
    String eventId,
    int schemaVersion,
    String eventType,
    Instant occurredAt,
    String reservationId,
    String guestId,
    String unitId,
    String status,
    String checkIn,
    String checkOut
) { }

// =====================================================================================================
// ReservationEvent · ms-andesstay-reservations
// ROL KAFKA: DTO TIPADO / CONTRATO del tópico "reservation-events" (versión 1). Es lo que viaja como
//            JSON por Kafka (y por RabbitMQ). ms-andesstay-catalog tiene su propia copia de esta clase:
//            el acuerdo entre servicios es el JSON, no una librería compartida.
// VALIDACIÓN: las anotaciones (@NotBlank, @Pattern...) las revisa EventValidator en el consumidor.
// EJEMPLO   : src/test/resources/contracts/reservation-event.v1.json
// =====================================================================================================
package cl.andesstay.reservations.messaging;

import cl.andesstay.reservations.ReservationChanged;
import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import java.time.Instant;

/**
 * Contrato del evento que Reservations publica cuando una reserva se crea o cambia de estado.
 * El mismo DTO viaja por RabbitMQ (exchanges andesstay.events.*) y por Kafka (tópico reservation-events,
 * clave = reservationId, para que todos los eventos de una reserva queden ordenados en una partición).
 *
 * eventId identifica de forma única este evento, mientras que reservationId identifica la
 * reserva de negocio. schemaVersion permite evolucionar el formato y occurredAt registra el
 * momento en que el backend construyó el evento. Los demás campos entregan al consumidor el
 * contexto básico de la reserva sin obligarlo a consultar inmediatamente la base de datos.
 *
 * eventType: reservation.created o reservation.status.&lt;estado en minúsculas&gt;
 * (por ejemplo reservation.status.confirmada). Las fechas viajan como texto ISO-8601 (yyyy-MM-dd).
 */
public record ReservationEvent(
    @NotBlank String eventId,                 // id único del evento -> idempotencia en el consumidor
    @Positive int schemaVersion,              // versión del contrato (hoy 1)
    @NotBlank @Pattern(regexp = "reservation\\.(created|status\\.[a-z_]+)") String eventType,
    // Siempre texto ISO-8601 UTC (2026-12-02T18:00:00Z), sin importar el ObjectMapper de cada cliente.
    @NotNull @JsonFormat(shape = JsonFormat.Shape.STRING, timezone = "UTC") Instant occurredAt,
    @NotBlank String reservationId,           // también es la CLAVE del mensaje Kafka
    @NotBlank String guestId,
    @NotBlank String unitId,
    @NotBlank String status,
    @NotBlank @Pattern(regexp = "\\d{4}-\\d{2}-\\d{2}") String checkIn,
    @NotBlank @Pattern(regexp = "\\d{4}-\\d{2}-\\d{2}") String checkOut
) {
    /** Versión actual del contrato. Se incrementa solo ante cambios incompatibles. */
    public static final int SCHEMA_VERSION = 1;
    public static final String CREATED = ReservationChanged.CREATED;
    public static final String STATUS_PREFIX = ReservationChanged.STATUS_PREFIX;

    // -------------------------------------------------------------------------------------------------
    // [TRADUCIR] Evento de dominio interno -> contrato público que viaja por los brokers.
    // -------------------------------------------------------------------------------------------------
    /** Traduce el evento de dominio al contrato que viaja por los brokers. */
    public static ReservationEvent from(ReservationChanged c) {
        return new ReservationEvent(c.eventId(), SCHEMA_VERSION, c.eventType(), c.occurredAt(), c.reservationId(),
            c.guestId(), c.unitId(), c.status(), c.checkIn().toString(), c.checkOut().toString());
    }
}

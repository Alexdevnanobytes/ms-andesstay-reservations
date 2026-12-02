package cl.andesstay.reservations.messaging.kafka;

import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Contrato del evento que ms-andesstay-catalog publica en el tópico catalog-events (clave = unitId).
 * Reservations lo consume para reaccionar a cambios de las unidades que tienen reservas.
 *
 * Es una copia del DTO del productor: cada microservicio mantiene su propia clase y el acuerdo entre
 * ambos es el JSON (versionado con schemaVersion), no una librería compartida.
 *
 * eventType:
 * - unit.created / unit.updated / unit.deactivated: cambios de la ficha de la unidad.
 * - unit.allocated / unit.released: la unidad se ocupó o liberó para una reserva (reservationId presente).
 */
public record CatalogEvent(
    @NotBlank String eventId,
    @Positive int schemaVersion,
    @NotBlank @Pattern(regexp = "unit\\.(created|updated|deactivated|allocated|released)") String eventType,
    // Siempre texto ISO-8601 UTC (2026-12-02T18:00:00Z), sin importar el ObjectMapper de cada cliente.
    @NotNull @JsonFormat(shape = JsonFormat.Shape.STRING, timezone = "UTC") Instant occurredAt,
    @NotBlank String unitId,
    @NotBlank String code,
    @NotBlank String unitType,
    @NotNull BigDecimal nightlyRate,
    boolean active,
    String reservationId
) {
    public static final int SCHEMA_VERSION = 1;
}

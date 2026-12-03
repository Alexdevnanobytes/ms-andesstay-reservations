// =====================================================================================================
// CatalogEvent · ms-andesstay-reservations
// ROL KAFKA: DTO TIPADO / CONTRATO del tópico "catalog-events" (versión 1) que este servicio CONSUME.
//            El JsonDeserializer convierte cada mensaje a esta clase (tipo por defecto configurado en
//            spring.json.value.default.type) y EventValidator revisa sus anotaciones.
//            Es una copia del DTO de ms-andesstay-catalog: el acuerdo es el JSON versionado.
// EJEMPLO   : src/test/resources/contracts/catalog-event.v1.json
// =====================================================================================================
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
    @NotBlank String eventId,                 // id único -> idempotencia (as_reservations_processed_events)
    @Positive int schemaVersion,              // versión del contrato (hoy 1)
    @NotBlank @Pattern(regexp = "unit\\.(created|updated|deactivated|allocated|released)") String eventType,
    // Siempre texto ISO-8601 UTC (2026-12-02T18:00:00Z), sin importar el ObjectMapper de cada cliente.
    @NotNull @JsonFormat(shape = JsonFormat.Shape.STRING, timezone = "UTC") Instant occurredAt,
    @NotBlank String unitId,                  // también es la CLAVE del mensaje Kafka
    @NotBlank String code,
    @NotBlank String unitType,
    @NotNull BigDecimal nightlyRate,
    boolean active,
    String reservationId                      // solo en unit.allocated / unit.released
) {
    public static final int SCHEMA_VERSION = 1;
}

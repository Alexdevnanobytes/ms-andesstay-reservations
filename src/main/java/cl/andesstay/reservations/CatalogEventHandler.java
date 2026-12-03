// =====================================================================================================
// CatalogEventHandler · ms-andesstay-reservations
// ROL KAFKA: LÓGICA DE NEGOCIO que se ejecuta al CONSUMIR catalog-events. No conoce Kafka: la llama
//            CatalogEventListener con datos simples (eventId, eventType, unitId).
// QUÉ HACE : 1) descarta eventos repetidos (idempotencia por eventId);
//            2) si la unidad se desactivó (unit.deactivated), cancela sus reservas en estado CREADA;
//            3) guarda el eventId como procesado en la MISMA transacción que el efecto.
// REACCIÓN EN CADENA: cada cancelación pasa por ReservationService.transition(), que publica a su vez
//            reservation.status.cancelada en reservation-events (y catalog lo consume).
// =====================================================================================================
package cl.andesstay.reservations;

import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Lógica de negocio que reacciona a cambios del catálogo. No conoce Kafka: el listener de mensajería
 * valida el mensaje y llama a este servicio con datos simples.
 *
 * Regla: si una unidad se desactiva, sus reservas en estado CREADA ya no podrán confirmarse
 * (catalog rechaza asignar unidades inactivas), así que se cancelan automáticamente. Cada
 * cancelación publica a su vez reservation.status.cancelada.
 */
@Service
public class CatalogEventHandler {
    private static final Logger log = LoggerFactory.getLogger(CatalogEventHandler.class);
    public static final String DUPLICATE = "DUPLICADO";

    private final ProcessedEventRepository processed;   // tabla as_reservations_processed_events
    private final ReservationRepository reservations;
    private final ReservationService service;

    // -------------------------------------------------------------------------------------------------
    // Constructor: Spring inyecta las dependencias.
    // -------------------------------------------------------------------------------------------------
    public CatalogEventHandler(ProcessedEventRepository processed, ReservationRepository reservations, ReservationService service) {
        this.processed = processed; this.reservations = reservations; this.service = service;
    }

    // -------------------------------------------------------------------------------------------------
    // [REACCIONAR] Un evento de unidad, una sola vez. Devuelve el resultado para el log y la auditoría.
    // @Transactional: el efecto (cancelar reservas) y el registro del eventId se guardan juntos.
    //   Si algo falla, se deshace todo y Kafka reintenta el mensaje completo.
    // -------------------------------------------------------------------------------------------------
    /** Procesa un evento de unidad una sola vez y devuelve el resultado para logs y auditoría. */
    @Transactional
    public String onUnitChanged(String eventId, String eventType, String unitId) {
        // 1) Idempotencia: Kafka entrega "al menos una vez"; si este eventId ya se procesó, no se repite.
        if (processed.existsById(eventId)) return DUPLICATE;
        // 2) Decidir la reacción según el tipo de evento.
        String outcome = switch (eventType) {
            case "unit.deactivated" -> cancelCreatedReservations(unitId);
            default -> "PROCESADO: sin acción para " + eventType;
        };
        // 3) Marcar el evento como procesado (misma transacción que el efecto).
        processed.save(new ProcessedEvent(eventId, eventType, unitId, outcome));
        return outcome;
    }

    // -------------------------------------------------------------------------------------------------
    // [CANCELAR] Reservas CREADA de una unidad desactivada (ya no podrían confirmarse).
    // Las CONFIRMADA no se tocan: catalog no permite desactivar unidades con asignaciones activas.
    // -------------------------------------------------------------------------------------------------
    private String cancelCreatedReservations(String unitId) {
        List<Reservation> pending = reservations.findByUnitIdAndStatus(unitId, ReservationStatus.CREADA);
        pending.forEach(r -> {
            // transition() valida la regla de estados y publica reservation.status.cancelada (después del commit).
            service.transition(r.getId(), ReservationStatus.CANCELADA);
            log.info("Reserva {} cancelada automáticamente: la unidad {} fue desactivada", r.getId(), unitId);
        });
        return "PROCESADO: " + pending.size() + " reserva(s) CREADA cancelada(s)";
    }
}

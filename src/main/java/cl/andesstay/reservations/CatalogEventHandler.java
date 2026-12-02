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

    private final ProcessedEventRepository processed;
    private final ReservationRepository reservations;
    private final ReservationService service;

    public CatalogEventHandler(ProcessedEventRepository processed, ReservationRepository reservations, ReservationService service) {
        this.processed = processed; this.reservations = reservations; this.service = service;
    }

    /** Procesa un evento de unidad una sola vez y devuelve el resultado para logs y auditoría. */
    @Transactional
    public String onUnitChanged(String eventId, String eventType, String unitId) {
        if (processed.existsById(eventId)) return DUPLICATE;
        String outcome = switch (eventType) {
            case "unit.deactivated" -> cancelCreatedReservations(unitId);
            default -> "PROCESADO: sin acción para " + eventType;
        };
        processed.save(new ProcessedEvent(eventId, eventType, unitId, outcome));
        return outcome;
    }

    private String cancelCreatedReservations(String unitId) {
        List<Reservation> pending = reservations.findByUnitIdAndStatus(unitId, ReservationStatus.CREADA);
        pending.forEach(r -> {
            service.transition(r.getId(), ReservationStatus.CANCELADA);
            log.info("Reserva {} cancelada automáticamente: la unidad {} fue desactivada", r.getId(), unitId);
        });
        return "PROCESADO: " + pending.size() + " reserva(s) CREADA cancelada(s)";
    }
}

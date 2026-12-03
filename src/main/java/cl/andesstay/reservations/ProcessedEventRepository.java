// =====================================================================================================
// ProcessedEventRepository · ms-andesstay-reservations
// ROL KAFKA: IDEMPOTENCIA. Acceso a as_reservations_processed_events. CatalogEventHandler usa
//            existsById(eventId) para detectar duplicados y save() para registrar lo procesado.
// =====================================================================================================
package cl.andesstay.reservations;

import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> { }

package cl.andesstay.reservations.messaging.kafka;

import static org.junit.jupiter.api.Assertions.*;

import cl.andesstay.reservations.ProcessedEventRepository;
import cl.andesstay.reservations.ReservationRepository;
import cl.andesstay.reservations.ReservationService;
import cl.andesstay.reservations.ReservationStatus;
import cl.andesstay.reservations.ReservationsController;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;

/**
 * Flujo completo de Reservations con un broker Kafka embebido y H2 (sin RabbitMQ ni PostgreSQL):
 * catalog publica un evento -> el listener lo valida -> la lógica de negocio reacciona -> se publica
 * el evento resultante. También comprueba idempotencia y el envío a la DLT de mensajes inválidos.
 */
@SpringBootTest(properties = {
    "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
    "andesstay.kafka.dlt-replication-factor=1",
    "spring.datasource.url=jdbc:h2:mem:reservations-kafka;DB_CLOSE_DELAY=-1", "spring.datasource.driver-class-name=org.h2.Driver",
    "spring.datasource.username=sa", "spring.datasource.password=",
    "spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.H2Dialect", "spring.jpa.hibernate.ddl-auto=create-drop",
    "spring.flyway.enabled=false", "internal.token=test-secret",
    "spring.rabbitmq.password=test", "rabbitmq.password=test", "spring.rabbitmq.listener.simple.auto-startup=false"
})
@EmbeddedKafka(partitions = 3, topics = {"reservation-events", "catalog-events", "catalog-events.DLT"})
@DirtiesContext
class KafkaEventFlowTest {
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired KafkaTemplate<String, Object> template;
    @Autowired ReservationService service;
    @Autowired ReservationRepository reservations;
    @Autowired ProcessedEventRepository processed;
    @Autowired RecentEvents recent;

    @Test void unitDeactivationCancelsCreatedReservationsAndPublishesTheChange() {
        String unitId = UUID.randomUUID().toString();
        var created = service.create(request(unitId));
        CatalogEvent event = unitEvent(unitId, "unit.deactivated");

        template.send("catalog-events", unitId, event);

        await(() -> reservations.findById(created.getId()).orElseThrow().getStatus() == ReservationStatus.CANCELADA);
        assertTrue(processed.existsById(event.eventId()));
        List<String> published = readAll("reservation-events", Duration.ofSeconds(10),
            json -> json.contains(created.getId()) && json.contains("reservation.status.cancelada"));
        assertFalse(published.isEmpty(), "se publicó reservation.status.cancelada en reservation-events");
    }

    @Test void repeatedEventIsProcessedOnlyOnce() {
        String unitId = UUID.randomUUID().toString();
        CatalogEvent event = unitEvent(unitId, "unit.updated");

        template.send("catalog-events", unitId, event);
        template.send("catalog-events", unitId, event);

        await(() -> recent.latest().stream().filter(e -> event.eventId().equals(e.eventId())).count() == 2);
        assertEquals(1, recent.latest().stream()
            .filter(e -> event.eventId().equals(e.eventId()) && "DUPLICADO".equals(e.outcome())).count());
    }

    @Test void invalidAndCorruptMessagesGoToDeadLetterTopic() throws Exception {
        String unitId = UUID.randomUUID().toString();
        CatalogEvent invalid = new CatalogEvent(UUID.randomUUID().toString(), 1, "unit.renamed", Instant.now(),
            unitId, "C-01", "CABANA", new BigDecimal("1000"), true, null);
        template.send("catalog-events", unitId, invalid).get();
        var rawFactory = new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker),
            new StringSerializer(), new StringSerializer());
        new KafkaTemplate<>(rawFactory).send("catalog-events", unitId, "{esto no es json").get();
        rawFactory.destroy();

        List<String> dlt = readAll("catalog-events.DLT", Duration.ofSeconds(15), json -> true);
        assertTrue(dlt.stream().anyMatch(v -> v.contains("unit.renamed")), dlt.toString());
        assertTrue(dlt.stream().anyMatch(v -> v.contains("{esto no es json")), dlt.toString());
        assertTrue(recent.latest().stream().anyMatch(e -> e.direction() == RecentEvents.Direction.ERROR));
    }

    private ReservationsController.CreateRequest request(String unitId) {
        LocalDate start = LocalDate.now().plusDays(10);
        return new ReservationsController.CreateRequest("guest-1", unitId, start, start.plusDays(2));
    }

    private CatalogEvent unitEvent(String unitId, String type) {
        return new CatalogEvent(UUID.randomUUID().toString(), 1, type, Instant.now(), unitId, "C-01", "CABANA",
            new BigDecimal("85000.00"), !"unit.deactivated".equals(type), null);
    }

    private List<String> readAll(String topic, Duration timeout, java.util.function.Predicate<String> match) {
        var props = KafkaTestUtils.consumerProps("test-" + UUID.randomUUID(), "false", broker);
        props.put("auto.offset.reset", "earliest");
        List<String> found = new ArrayList<>();
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(props,
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of(topic));
            long end = System.currentTimeMillis() + timeout.toMillis();
            while (System.currentTimeMillis() < end) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500)))
                    if (r.value() != null && match.test(r.value())) found.add(r.value());
                if (!found.isEmpty() && topic.endsWith(".DLT") ? found.size() >= 2 : !found.isEmpty()) break;
            }
        }
        return found;
    }

    private static void await(BooleanSupplier condition) {
        long end = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < end) {
            if (condition.getAsBoolean()) return;
            try { Thread.sleep(200); } catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
        }
        fail("La condición no se cumplió en 15 s");
    }
}

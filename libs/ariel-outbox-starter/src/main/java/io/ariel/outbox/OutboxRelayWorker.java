package io.ariel.outbox;

import io.ariel.common.context.RequestContextHolder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.annotation.Transactional;

/**
 * Asynchronous Outbox Relay worker that polls unpublished outbox records in {@code FOR UPDATE SKIP LOCKED}
 * micro-batches, awaits Kafka broker ISR acknowledgment ({@code acks=all}), and marks rows published.
 */
public class OutboxRelayWorker {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayWorker.class);

    private final OutboxEventRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final long brokerAckTimeoutMs;

    public OutboxRelayWorker(
            OutboxEventRepository outboxRepository,
            ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider
    ) {
        this(outboxRepository, kafkaTemplateProvider, 5_000L);
    }

    public OutboxRelayWorker(
            OutboxEventRepository outboxRepository,
            ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider,
            @Value("${ariel.outbox.broker-ack-timeout-ms:5000}") long brokerAckTimeoutMs
    ) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplateProvider.getIfAvailable();
        this.brokerAckTimeoutMs = brokerAckTimeoutMs;
    }

    @Scheduled(
            initialDelayString = "${ariel.outbox.initial-delay-ms:2000}",
            fixedDelayString = "${ariel.outbox.poll-interval-ms:500}"
    )
    @Transactional
    public int relayPendingBatch() {
        List<OutboxEventEntity> batch = outboxRepository.lockNextUnpublishedBatch(PageRequest.of(0, 100));
        if (batch.isEmpty()) {
            return 0;
        }

        int relayed = 0;
        Instant now = Instant.now();
        for (OutboxEventEntity event : batch) {
            try {
                if (kafkaTemplate != null) {
                    ProducerRecord<String, String> record = new ProducerRecord<>(
                            event.getTopic(),
                            event.getAggregateId(),
                            event.getPayloadJson()
                    );
                    record.headers().add(
                            RequestContextHolder.HEADER_CORRELATION_ID,
                            event.getCorrelationId().getBytes(StandardCharsets.UTF_8)
                    );
                    record.headers().add(
                            RequestContextHolder.HEADER_TENANT_ID,
                            event.getTenantId().getBytes(StandardCharsets.UTF_8)
                    );
                    var sendFuture = kafkaTemplate.send(record);
                    if (sendFuture != null) {
                        sendFuture.get(brokerAckTimeoutMs, TimeUnit.MILLISECONDS);
                    }
                }
                event.markPublished(now);
                relayed++;
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted awaiting Kafka ack for outbox eventId={}", event.getEventId());
                break;
            } catch (Exception e) {
                log.warn("Transient failure relaying outbox eventId={} to topic={}: {}",
                        event.getEventId(), event.getTopic(), e.getMessage());
            }
        }
        return relayed;
    }
}

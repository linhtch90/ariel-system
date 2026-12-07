package io.ariel.batch.job;

import io.ariel.batch.domain.CorruptBatchItemException;
import io.ariel.batch.domain.StagedBatchRow;
import io.ariel.common.domain.LedgerEntryDto;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.listener.SkipListener;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Quarantines skipped poison-pill batch records into {@code batch_dead_letters}
 * (using an isolated {@code REQUIRES_NEW} transaction so quarantine records survive chunk rollbacks)
 * and publishes an alert event to {@code ariel.batch.dlq}.
 */
@Component
public class BatchDeadLetterSkipListener implements SkipListener<StagedBatchRow, LedgerEntryDto> {

    private static final Logger log = LoggerFactory.getLogger(BatchDeadLetterSkipListener.class);
    public static final String BATCH_DLQ_TOPIC = "ariel.batch.dlq";

    private static final String INSERT_DLQ_SQL = """
            INSERT INTO batch_dead_letters
                (dlq_id, job_name, batch_id, item_id, raw_payload, error_reason, failed_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbcTemplate;
    private final TransactionTemplate requiresNewTx;
    private final JsonMapper jsonMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public BatchDeadLetterSkipListener(
            JdbcTemplate jdbcTemplate,
            PlatformTransactionManager transactionManager,
            JsonMapper jsonMapper,
            ObjectProvider<KafkaTemplate<String, String>> kafkaTemplateProvider
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.requiresNewTx = new TransactionTemplate(transactionManager);
        this.requiresNewTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.jsonMapper = jsonMapper;
        this.kafkaTemplate = kafkaTemplateProvider.getIfAvailable();
    }

    @Override
    public void onSkipInProcess(StagedBatchRow item, Throwable t) {
        persistDeadLetter("bulkTransactionIngestionJob", item, t);
    }

    @Override
    public void onSkipInWrite(LedgerEntryDto item, Throwable t) {
        String payload = jsonMapper.writeValueAsString(item);
        recordDeadLetterRow("bulkTransactionIngestionJob", item.correlationId(), item.transactionId(), payload, t);
    }

    private void persistDeadLetter(String jobName, StagedBatchRow row, Throwable cause) {
        StagedBatchRow target = (cause instanceof CorruptBatchItemException cbe && cbe.getOffendingRow() != null)
                ? cbe.getOffendingRow()
                : row;
        String payload = jsonMapper.writeValueAsString(target);
        recordDeadLetterRow(jobName, target.batchId(), target.itemId(), payload, cause);
    }

    private void recordDeadLetterRow(String jobName, String batchId, String itemId, String payload, Throwable cause) {
        String reason = cause.getMessage() == null ? cause.getClass().getSimpleName() : cause.getMessage();
        if (reason.length() > 500) {
            reason = reason.substring(0, 500);
        }
        final String truncatedReason = reason;
        log.atWarn()
                .addKeyValue("jobName", jobName)
                .addKeyValue("batchId", batchId)
                .addKeyValue("itemId", itemId)
                .log("Quarantining poison-pill batch itemId={} in job={} to {}: {}",
                        itemId, jobName, BATCH_DLQ_TOPIC, truncatedReason);
        requiresNewTx.executeWithoutResult(_ -> jdbcTemplate.update(
                INSERT_DLQ_SQL,
                UUID.randomUUID().toString(),
                jobName,
                batchId,
                itemId,
                payload,
                truncatedReason,
                Timestamp.from(Instant.now())
        ));

        if (kafkaTemplate != null) {
            try {
                kafkaTemplate.send(BATCH_DLQ_TOPIC, itemId, payload);
            } catch (Exception e) {
                log.debug("Deferred Kafka batch DLQ publish for itemId={}: {}", itemId, e.getMessage());
            }
        }
    }
}

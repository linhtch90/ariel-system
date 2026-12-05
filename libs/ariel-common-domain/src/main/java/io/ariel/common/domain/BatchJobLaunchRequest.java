package io.ariel.common.domain;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import java.util.List;
import java.util.Map;

/**
 * Inbound command to trigger a high-performance partitioned batch job execution.
 */
public record BatchJobLaunchRequest(
        @NotBlank(message = "jobName is required")
        String jobName,

        String settlementDate,

        @Min(value = 1, message = "partitionCount must be >= 1")
        @Max(value = 64, message = "partitionCount must be <= 64")
        int partitionCount,

        @Min(value = 10, message = "chunkSize must be >= 10")
        @Max(value = 10000, message = "chunkSize must be <= 10000")
        int chunkSize,

        List<BulkTransactionItem> inlineItems,

        Map<String, String> parameters
) {
    public BatchJobLaunchRequest {
        partitionCount = partitionCount <= 0 ? 8 : partitionCount;
        chunkSize = chunkSize <= 0 ? 1000 : chunkSize;
        inlineItems = inlineItems == null ? List.of() : List.copyOf(inlineItems);
        parameters = parameters == null ? Map.of() : Map.copyOf(parameters);
    }
}

package io.ariel.batch.job;

import java.util.HashMap;
import java.util.Map;
import org.springframework.batch.core.partition.Partitioner;
import org.springframework.batch.infrastructure.item.ExecutionContext;

/**
 * Slices a high-volume dataset into {@code gridSize} independent hash/bucket partitions
 * so Java 25 Virtual Threads (or remote KEDA worker pods) process slices with zero lock contention.
 */
public class BucketRangePartitioner implements Partitioner {

    public static final String CONTEXT_PARTITION_BUCKET = "partitionBucket";
    public static final String CONTEXT_TOTAL_PARTITIONS = "totalPartitions";

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {
        int effectiveGrid = Math.max(1, gridSize);
        Map<String, ExecutionContext> partitions = new HashMap<>(effectiveGrid);
        for (int bucket = 0; bucket < effectiveGrid; bucket++) {
            ExecutionContext ctx = new ExecutionContext();
            ctx.putInt(CONTEXT_PARTITION_BUCKET, bucket);
            ctx.putInt(CONTEXT_TOTAL_PARTITIONS, effectiveGrid);
            partitions.put("partition-bucket-" + bucket, ctx);
        }
        return partitions;
    }
}

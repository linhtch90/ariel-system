package io.ariel.cache;

import java.nio.charset.StandardCharsets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;

/**
 * Redis Pub/Sub listener subscribed to {@link TwoTierNearCache#INVALIDATION_CHANNEL}.
 * Immediately evicts invalidated keys from this pod's local L1 Caffeine cache when any sibling pod
 * mutates or invalidates shared state.
 */
public class NearCacheInvalidationSubscriber implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(NearCacheInvalidationSubscriber.class);

    private final TwoTierNearCache twoTierNearCache;

    public NearCacheInvalidationSubscriber(TwoTierNearCache twoTierNearCache) {
        this.twoTierNearCache = twoTierNearCache;
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        if (message == null || message.getBody() == null || message.getBody().length == 0) {
            return;
        }
        String invalidatedKey = new String(message.getBody(), StandardCharsets.UTF_8);
        twoTierNearCache.onInvalidationMessage(invalidatedKey);
        log.debug("Evicted L1 near-cache key={} via cluster Pub/Sub invalidation", invalidatedKey);
    }
}

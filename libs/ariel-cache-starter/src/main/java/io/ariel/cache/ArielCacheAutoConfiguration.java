package io.ariel.cache;

import java.time.Duration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

@AutoConfiguration
public class ArielCacheAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public TwoTierNearCache twoTierNearCache(ObjectProvider<StringRedisTemplate> redisTemplateProvider) {
        return new TwoTierNearCache(
                redisTemplateProvider.getIfAvailable(),
                50_000L,
                Duration.ofSeconds(30),
                Duration.ofHours(24)
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public NearCacheInvalidationSubscriber nearCacheInvalidationSubscriber(TwoTierNearCache twoTierNearCache) {
        return new NearCacheInvalidationSubscriber(twoTierNearCache);
    }

    /**
     * Subscribes each pod to {@code ariel:cache:invalidation} over Java 25 Virtual Threads
     * when {@code ariel.cache.pubsub.enabled=true} in multi-pod deployments.
     */
    @Bean
    @ConditionalOnBean(RedisConnectionFactory.class)
    @ConditionalOnProperty(name = "ariel.cache.pubsub.enabled", havingValue = "true")
    @ConditionalOnMissingBean(name = "arielCacheInvalidationListenerContainer")
    public RedisMessageListenerContainer arielCacheInvalidationListenerContainer(
            RedisConnectionFactory connectionFactory,
            NearCacheInvalidationSubscriber subscriber
    ) {
        SimpleAsyncTaskExecutor vtExecutor = new SimpleAsyncTaskExecutor("ariel-cache-pubsub-vt-");
        vtExecutor.setVirtualThreads(true);

        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.setTaskExecutor(vtExecutor);
        container.addMessageListener(subscriber, new ChannelTopic(TwoTierNearCache.INVALIDATION_CHANNEL));
        return container;
    }

    @Bean
    @ConditionalOnMissingBean
    public RedisIdempotencyService redisIdempotencyService(
            TwoTierNearCache twoTierNearCache,
            ObjectProvider<StringRedisTemplate> redisTemplateProvider
    ) {
        return new RedisIdempotencyService(twoTierNearCache, redisTemplateProvider.getIfAvailable());
    }
}

package com.kafkaledger.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.retrytopic.RetryTopicConfiguration;
import org.springframework.kafka.retrytopic.RetryTopicConfigurationBuilder;

/**
 * Kafka topic and DLT (Dead Letter Topic) configuration.
 *
 * DLT pattern:
 *   ledger.transaction.events
 *     → ledger.transaction.events-retry-0  (immediate retry)
 *     → ledger.transaction.events-retry-1  (1s backoff)
 *     → ledger.transaction.events-retry-2  (2s backoff)
 *     → ledger.transaction.events.DLT      (final dead letter)
 *
 * Messages in DLT are monitored and can be replayed manually
 * after investigating the root cause of failure.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${kafkaledger.topics.transaction-events}")
    private String transactionEventsTopic;

    @Value("${kafkaledger.topics.transaction-dlt}")
    private String transactionDltTopic;

    @Value("${kafkaledger.dlt.max-retries}")
    private int maxRetries;

    @Value("${kafkaledger.dlt.retry-backoff-ms}")
    private long retryBackoffMs;

    @Bean
    public NewTopic transactionEventsTopic() {
        return TopicBuilder.name(transactionEventsTopic)
            .partitions(6)       // Partition by accountId for ordering per account
            .replicas(1)
            .config(TopicConfig.RETENTION_MS_CONFIG, "604800000")  // 7 days
            .build();
    }

    @Bean
    public NewTopic transactionDltTopic() {
        return TopicBuilder.name(transactionDltTopic)
            .partitions(3)
            .replicas(1)
            .config(TopicConfig.RETENTION_MS_CONFIG, "2592000000") // 30 days — DLT retained longer
            .build();
    }

    /**
     * Configures Spring Kafka's non-blocking retry with exponential backoff.
     * Failed messages are automatically routed through retry topics before
     * landing in the DLT after maxRetries exhaustion.
     */
    @Bean
    public RetryTopicConfiguration retryTopicConfiguration(
            KafkaTemplate<String, Object> kafkaTemplate) {
        return RetryTopicConfigurationBuilder
            .newInstance()
            .maxAttempts(maxRetries + 1)          // +1 because first attempt is not a retry
            .exponentialBackoff(retryBackoffMs, 2, 10000)
            .retryOn(Exception.class)
            .notRetryOn(IllegalArgumentException.class)  // Don't retry on bad data
            .includeTopic(transactionEventsTopic)
            .create(kafkaTemplate);
    }
}

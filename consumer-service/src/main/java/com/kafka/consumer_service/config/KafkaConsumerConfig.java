package com.kafka.consumer_service.config;

import com.kafka.common_libraries.model.Order;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

import java.util.function.BiConsumer;

@Configuration
public class KafkaConsumerConfig {

    /**
     * Create DefaultErrorHandler that:
     *  - retries N times with fixed backoff
     *  - on final failure, publishes failing record to DLQ topic "<topic>-dlq"
     */
    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> kafkaTemplate) {

        // retry 3 times with 2 second backoff (attempts = maxAttempts + 1 initial)
        FixedBackOff fixedBackOff = new FixedBackOff(2000L, 3);

        // Configure DeadLetterPublishingRecoverer to publish original record to "<topic>-dlq"
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> {
                    // route to topic + "-dlq"
                    return new org.apache.kafka.common.TopicPartition(record.topic() + "-dlq", 0);
                });

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, fixedBackOff);

        // Example: treat IllegalArgumentException as non-retryable (go straight to DLQ)
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);

        // (Optional) log recoveries
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                System.out.printf("Retrying record=%s, attempt=%d, error=%s%n",
                        record != null ? record.key() : "null",
                        deliveryAttempt,
                        ex.getMessage())
        );

        return errorHandler;
    }
}


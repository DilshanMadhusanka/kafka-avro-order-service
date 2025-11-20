//package com.kafka.consumer_service.consumer;
//
//import com.kafka.common_libraries.model.Order;
//import lombok.extern.slf4j.Slf4j;
//import org.apache.kafka.clients.consumer.ConsumerRecord;
//import org.springframework.kafka.annotation.KafkaListener;
//import org.springframework.stereotype.Service;
//import java.util.concurrent.atomic.AtomicLong;
//import java.util.concurrent.atomic.AtomicReference;
//
//@Service
//@Slf4j
//public class KafkaAvroConsumer {
//
//    // Use Atomic types for thread-safe state management in a multi-threaded consumer environment
//    private final AtomicReference<Float> totalPrice = new AtomicReference<>(0.0f);
//    private final AtomicLong orderCount = new AtomicLong(0);
//
//    @KafkaListener(topics = "${topic.name}", groupId = "${spring.kafka.consumer.group-id}")
//    public void consume(ConsumerRecord<String, Order> record) {
//        String key = record.key();
//        Order order = record.value();
//
//        // 1. Update state
//        float newPrice = order.getPrice();
//        totalPrice.updateAndGet(currentTotal -> currentTotal + newPrice);
//        long newCount = orderCount.incrementAndGet();
//
//        // 2. Calculate Running Average
//        float runningAverage = totalPrice.get() / newCount;
//
//        log.info("Received Order: key={}, product={}, price={}", key, order.getProduct(), newPrice);
//        log.info("--- Aggregation Update --- Total Orders: {}, Total Price: {}, Running Average Price: {}",
//                newCount, totalPrice.get(), runningAverage);
//
//
//    }
//}
package com.kafka.consumer_service.consumer;

import com.kafka.common_libraries.model.Order;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@Service
@Slf4j
public class KafkaAvroConsumer {

    // Thread-safe counters
    private final AtomicReference<Float> totalPrice = new AtomicReference<>(0.0f);
    private final AtomicLong orderCount = new AtomicLong(0);

    @KafkaListener(topics = "${topic.name}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, Order> record) {
        Order order = record.value();
        if (order == null) {
            log.warn("Received null order, skipping");
            return;
        }

        // Update totals atomically
        totalPrice.updateAndGet(current -> current + order.getPrice());
        long count = orderCount.incrementAndGet();
        float runningAverage = totalPrice.get() / count;

        log.info("Received Order: key={}, product={}, price={}, topic={}, partition={}, offset={}",
                record.key(),
                order.getProduct(),
                order.getPrice(),
                record.topic(),
                record.partition(),
                record.offset());

        log.info("--- Aggregation Update --- Total Orders: {}, Total Price: {}, Running Average Price: {}",
                count, totalPrice.get(), runningAverage);
    }

    // Accessors for Stats
    public long getOrderCount() {
        return orderCount.get();
    }

    public float getTotalPrice() {
        return totalPrice.get();
    }

    public float getRunningAverage() {
        long count = orderCount.get();
        return count == 0 ? 0.0f : totalPrice.get() / count;
    }
}

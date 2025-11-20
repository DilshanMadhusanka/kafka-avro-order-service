package com.kafka.consumer_service.controller;

import com.kafka.consumer_service.consumer.KafkaAvroConsumer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
public class StatsController {

    private final KafkaAvroConsumer consumer;

    public StatsController(KafkaAvroConsumer consumer) {
        this.consumer = consumer;
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return Map.of(
                "totalOrders", consumer.getOrderCount(),
                "totalPrice", consumer.getTotalPrice(),
                "runningAverage", consumer.getRunningAverage()
        );
    }
}


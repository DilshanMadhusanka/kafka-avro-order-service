package com.kafka.producer_service.controller;

import com.kafka.common_libraries.model.Order;
import com.kafka.producer_service.producer.KafkaAvroProducer;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
public class EventController {

    private final KafkaAvroProducer producer;

    public EventController(KafkaAvroProducer producer) {
        this.producer = producer;
    }

    @PostMapping("/order")
    public ResponseEntity<String> sendOrder(@RequestBody Order order) {
        producer.send(order).whenComplete((r, ex) -> {
            if (ex != null) {
                ex.printStackTrace();
            }
        });
        return ResponseEntity.ok("Message published!");
    }
}


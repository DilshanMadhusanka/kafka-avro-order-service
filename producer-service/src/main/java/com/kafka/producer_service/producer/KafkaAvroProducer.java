//package com.kafka.producer_service.producer;
//
//import com.kafka.common_libraries.model.Order;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.beans.factory.annotation.Value;
//import org.springframework.kafka.core.KafkaTemplate;
//import org.springframework.kafka.support.SendResult;
//import org.springframework.stereotype.Service;
//
//import java.util.UUID;
//import java.util.concurrent.CompletableFuture;
//
//@Service
//public class KafkaAvroProducer {
//
//    @Value("${topic.name}")
//    private String topicName;
//
//    @Autowired
//    private KafkaTemplate<String, Order> kafkaTemplate;
//
//    public void send(Order order) {
//        CompletableFuture<SendResult<String, Order>> future = kafkaTemplate.send(topicName, UUID.randomUUID().toString(), order);
//        future.whenComplete((result, ex) -> {
//            if (ex == null) {
//                System.out.println("Sent message=[" + order + "] with offset=[" + result.getRecordMetadata().offset() + "]");
//            } else {
//                System.err.println("Failed to send message=[" + order + "] due to " + ex.getMessage());
//            }
//        });
//    }
//}
//===============================================================
package com.kafka.producer_service.producer;

import com.kafka.common_libraries.model.Order;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
public class KafkaAvroProducer {

    @Value("${topic.name}")
    private String topicName;

    private final KafkaTemplate<String, Order> kafkaTemplate;

    public KafkaAvroProducer(KafkaTemplate<String, Order> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public CompletableFuture<SendResult<String, Order>> send(Order order) {
        String key = UUID.randomUUID().toString();
        return kafkaTemplate.send(topicName, key, order);  // FIXED
    }
}











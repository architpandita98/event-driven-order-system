package com.example.order.service;

import com.example.common.OrderEvent;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    private final String ordersTopic;

    public OrderEventProducer(
            KafkaTemplate<String, OrderEvent> kafkaTemplate,
            @Value("${app.kafka.topics.orders:orders}") String ordersTopic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.ordersTopic = ordersTopic;
    }

    public void publish(OrderEvent orderEvent) {
        System.out.println("Publishing to topic: " + ordersTopic);

        kafkaTemplate.send(ordersTopic, orderEvent.getOrderId(), orderEvent)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        System.out.println("Message sent successfully: " + result.getRecordMetadata());
                    } else {
                        System.out.println("Failed to send message: " + ex.getMessage());
                        ex.printStackTrace();
                    }
                });
    }
}

package com.example.payment.consumer;

import com.example.common.OrderEvent;
import com.example.payment.entity.Payment;
import com.example.payment.repo.PaymentRepository;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentConsumer {
    private static final Logger LOGGER = LoggerFactory.getLogger(PaymentConsumer.class);

    private final PaymentRepository paymentRepository;

    public PaymentConsumer(PaymentRepository paymentRepository) {
        this.paymentRepository = paymentRepository;
    }

    @KafkaListener(topics = "${app.kafka.topic.orders}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(OrderEvent event) {
        String paymentStatus = event.getAmount().doubleValue() <= 1000.00 ? "SUCCESS" : "FAILED";
        System.out.println("Received order: " + event);

        Payment payment = new Payment();
        payment.setOrderId(event.getOrderId());
        payment.setUserId(event.getUserId());
        payment.setAmount(event.getAmount());
        payment.setPaymentStatus(paymentStatus);
        payment.setProcessedAt(Instant.now());

        paymentRepository.save(payment);
        LOGGER.info("Payment processed for orderId={} with status={}", event.getOrderId(), paymentStatus);
    }
}

package com.example.payment.consumer;

import com.example.common.OrderEvent;
import com.example.payment.entity.Payment;
import com.example.payment.repo.PaymentRepository;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(PaymentConsumer.class);
    private static final String CACHE_KEY_PREFIX = "order:";
    private static final long CACHE_TTL_MINUTES = 10;

    private final PaymentRepository paymentRepository;
    private final RedisTemplate<String, String> redisTemplate;

    public PaymentConsumer(PaymentRepository paymentRepository,
                           RedisTemplate<String, String> redisTemplate) {
        this.paymentRepository = paymentRepository;
        this.redisTemplate = redisTemplate;
    }

    @KafkaListener(topics = "${app.kafka.topic.orders}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(OrderEvent event) {
        String cacheKey = CACHE_KEY_PREFIX + event.getOrderId();

        // Check Redis — if already processed, skip to avoid duplicate DB writes
        String cached = redisTemplate.opsForValue().get(cacheKey);
        if (cached != null) {
            LOGGER.info("Cache hit — skipping duplicate payment for orderId={}", event.getOrderId());
            return;
        }

        // Determine payment status
        String paymentStatus = event.getAmount().doubleValue() <= 1000.00 ? "SUCCESS" : "FAILED";

        // Persist to H2
        Payment payment = new Payment();
        payment.setOrderId(event.getOrderId());
        payment.setUserId(event.getUserId());
        payment.setAmount(event.getAmount());
        payment.setPaymentStatus(paymentStatus);
        payment.setProcessedAt(Instant.now());
        paymentRepository.save(payment);

        // Cache the result in Redis with TTL
        redisTemplate.opsForValue().set(cacheKey, paymentStatus, CACHE_TTL_MINUTES, TimeUnit.MINUTES);

        LOGGER.info("Payment processed for orderId={} with status={}", event.getOrderId(), paymentStatus);
    }
}

// package com.example.payment.consumer;

// import com.example.common.OrderEvent;
// import com.example.payment.entity.Payment;
// import com.example.payment.repo.PaymentRepository;
// import java.time.Instant;
// import org.slf4j.Logger;
// import org.slf4j.LoggerFactory;
// import org.springframework.kafka.annotation.KafkaListener;
// import org.springframework.stereotype.Component;

// @Component
// public class PaymentConsumer {
//     private static final Logger LOGGER = LoggerFactory.getLogger(PaymentConsumer.class);

//     private final PaymentRepository paymentRepository;

//     public PaymentConsumer(PaymentRepository paymentRepository) {
//         this.paymentRepository = paymentRepository;
//     }

//     @KafkaListener(topics = "${app.kafka.topic.orders}", groupId = "${spring.kafka.consumer.group-id}")
//     public void consume(OrderEvent event) {
//         String paymentStatus = event.getAmount().doubleValue() <= 1000.00 ? "SUCCESS" : "FAILED";
//         System.out.println("Received order: " + event);

//         Payment payment = new Payment();
//         payment.setOrderId(event.getOrderId());
//         payment.setUserId(event.getUserId());
//         payment.setAmount(event.getAmount());
//         payment.setPaymentStatus(paymentStatus);
//         payment.setProcessedAt(Instant.now());

//         paymentRepository.save(payment);
//         LOGGER.info("Payment processed for orderId={} with status={}", event.getOrderId(), paymentStatus);
//     }
// }

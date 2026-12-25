package com.banking.transaction.service.service;

import com.banking.transaction.service.entity.Transaction;
import com.banking.transaction.service.entity.TransactionStatus;
import com.banking.transaction.service.repo.TransactionRepo;
import java.security.SecureRandom;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class TransactionEventConsumer {

    private static final String OTP_GENERATED_TOPIC = "otp.generated";
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    private final TransactionRepo transactionRepo;
    private final StringRedisTemplate redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${transaction.otp.expiry-minutes:5}")
    private long otpExpiryMinutes;

    @KafkaListener(topics = "verification.required", groupId = "transaction-service-group")
    public void consumeVerificationRequired(@Payload Map<String, Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("accountNumber");
        String reason = (String) payload.get("reason");

        log.info("Verification required - transaction: {} reason: {}", transactionId, reason);

        Transaction transaction = transactionRepo.findById(transactionId)
                .orElseThrow(() -> new RuntimeException("Transaction not found " + transactionId));

        if (transaction.getStatus() != TransactionStatus.PROCESSING) {
            log.warn("Transaction {} not PROCESSING - skipping", transactionId);
            return;
        }

        String otp = String.format("%06d", SECURE_RANDOM.nextInt(1_000_000));
        String otpKey = "verification:otp:" + transactionId;
        redisTemplate.opsForValue().set(otpKey, otp, otpExpiryMinutes, TimeUnit.MINUTES);

        transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
        transactionRepo.save(transaction);

        log.info("OTP generated for transaction: {} expires in {} min", transactionId, otpExpiryMinutes);

        Map<String, Object> otpEvent = new HashMap<>();
        otpEvent.put("transactionId", transactionId);
        otpEvent.put("accountNumber", accountNumber);
        otpEvent.put("reason", reason);
        otpEvent.put("otp", otp);
        otpEvent.put("amount", payload.get("amount"));
        kafkaTemplate.send(OTP_GENERATED_TOPIC, transactionId, otpEvent);
    }
}

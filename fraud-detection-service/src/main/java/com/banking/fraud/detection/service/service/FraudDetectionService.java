package com.banking.fraud.detection.service.service;

import com.banking.fraud.detection.service.client.AccountClient;
import com.banking.fraud.detection.service.model.FraudCheckResult;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

    private final AccountClient accountClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";
    private static final int MAX_TRANSACTIONS_PER_MINUTE = 3;
    private static final int MAX_RECORDED_AMOUNTS = 100;
    private final Map<String, ArrayDeque<Long>> recentTransactionTimes = new ConcurrentHashMap<>();
    private final Map<String, ArrayDeque<BigDecimal>> recentTransactionAmounts = new ConcurrentHashMap<>();

    /**
     * Applies a basic amount check to an initiated transaction.
     * Transactions over the limit are logged for review.
     */
    public void checkTransaction(Map<String, Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("senderAccountNumber");
        Object amountValue = payload.get("amount");
        if (amountValue == null) {
            throw new IllegalArgumentException("Transaction amount is required");
        }

        BigDecimal amount;
        try {
            amount = amountValue instanceof BigDecimal bigDecimal
                    ? bigDecimal
                    : new BigDecimal(amountValue.toString());
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Transaction amount must be numeric", exception);
        }

        if (amount.signum() <= 0) {
            throw new IllegalArgumentException("Transaction amount must be positive");
        }

        if (accountNumber == null || accountNumber.isBlank()) {
            throw new IllegalArgumentException("Sender account number is required");
        }
        BigDecimal balance = accountClient.getBalance(accountNumber);
        if (balance == null) {
            throw new IllegalStateException("Account service returned no balance");
        }

        log.info("Checking transaction: {} account: {} amount: {} balance: {}",
                transactionId, accountNumber, amount, balance);

        FraudCheckResult result = performFraudChecks(accountNumber, amount, balance);
        if (result.isFraud()) {
            log.info("Suspicious activity detected - account: {} reason: {} - requesting OTP verification",
                    accountNumber, result.getReason());

            Map<String, Object> verificationEvent = new HashMap<>();
            verificationEvent.put("transactionId", transactionId);
            verificationEvent.put("accountNumber", accountNumber);
            verificationEvent.put("amount", amount);
            verificationEvent.put("reason", result.getReason());
            kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC, transactionId, verificationEvent);
        } else {
            log.info("Transaction clean: {}", transactionId);

            Map<String, Object> transactionCleanEvent = new HashMap<>();
            transactionCleanEvent.put("transactionId", transactionId);
            transactionCleanEvent.put("isFraud", false);
            transactionCleanEvent.put("reason", null);
            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transactionId, transactionCleanEvent);
        }
    }

    private FraudCheckResult performFraudChecks(String accountNumber, BigDecimal amount, BigDecimal balance) {
        if (isVelocityExceeded(accountNumber)) {
            return new FraudCheckResult(true,
                    "Too many transactions in 60 seconds - Velocity limit exceeded");
        }

        if (isAmountSuspicious(accountNumber, amount)) {
            return new FraudCheckResult(true,
                    "Unusual transaction amount - exceeds 3x your average");
        }

        if (balance.compareTo(BigDecimal.ZERO) > 0 && isBalanceCheckFailed(balance, amount)) {
            return new FraudCheckResult(true, "Transaction exceeds 90% of account balance");
        }
        return new FraudCheckResult(false, null);
    }

    private boolean isVelocityExceeded(String accountNumber) {
        long now = Instant.now().toEpochMilli();
        ArrayDeque<Long> timestamps = recentTransactionTimes.computeIfAbsent(
                accountNumber, ignored -> new ArrayDeque<>());
        synchronized (timestamps) {
            while (!timestamps.isEmpty() && now - timestamps.peekFirst() >= 60_000) {
                timestamps.removeFirst();
            }
            timestamps.addLast(now);
            return timestamps.size() > MAX_TRANSACTIONS_PER_MINUTE;
        }
    }

    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
        ArrayDeque<BigDecimal> amounts = recentTransactionAmounts.computeIfAbsent(
                accountNumber, ignored -> new ArrayDeque<>());
        synchronized (amounts) {
            BigDecimal average = null;
            if (!amounts.isEmpty()) {
                BigDecimal total = amounts.stream().reduce(BigDecimal.ZERO, BigDecimal::add);
                average = total.divide(BigDecimal.valueOf(amounts.size()), 2, java.math.RoundingMode.HALF_UP);
            }

            boolean suspicious = average != null
                    && amount.compareTo(average.multiply(BigDecimal.valueOf(3))) > 0;
            amounts.addLast(amount);
            if (amounts.size() > MAX_RECORDED_AMOUNTS) {
                amounts.removeFirst();
            }
            return suspicious;
        }
    }

    private boolean isBalanceCheckFailed(BigDecimal senderBalance, BigDecimal amount) {
        return amount.compareTo(senderBalance.multiply(new BigDecimal("0.90"))) > 0;
    }
}

package com.banking.fraud.detection.service.service;

import com.banking.fraud.detection.service.client.AccountClient;
import com.banking.fraud.detection.service.model.FraudCheckResult;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

    private final AccountClient accountClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;

    private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";
    @Value("${fraud.velocity.max-transactions}")
    private int maxTransactionsPerMinute;
    @Value("${fraud.velocity.window-seconds}")
    private long velocityWindowSeconds;
    @Value("${fraud.amount.suspicious-multiplier}")
    private BigDecimal suspiciousAmountMultiplier;
    @Value("${fraud.balance.max-usage-ratio}")
    private BigDecimal maxBalanceUsageRatio;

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
                    "Too many transactions in " + velocityWindowSeconds
                            + " seconds - Velocity limit exceeded");
        }

        if (isAmountSuspicious(accountNumber, amount)) {
            return new FraudCheckResult(true,
                    "Unusual transaction amount - exceeds " + suspiciousAmountMultiplier
                            + "x your average");
        }

        if (balance.compareTo(BigDecimal.ZERO) > 0 && isBalanceCheckFailed(balance, amount)) {
            return new FraudCheckResult(true, "Transaction exceeds "
                    + maxBalanceUsageRatio.multiply(BigDecimal.valueOf(100)).stripTrailingZeros()
                    + "% of account balance");
        }
        return new FraudCheckResult(false, null);
    }

    private boolean isVelocityExceeded(String accountNumber) {
        String key = "fraud:velocity:" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(key);

        if (count != null && count == 1) {
            redisTemplate.expire(key, velocityWindowSeconds, TimeUnit.SECONDS);
        }

        log.info("Velocity check - account: {} count: {}/{}",
                accountNumber, count, maxTransactionsPerMinute);
        return count != null && count > maxTransactionsPerMinute;
    }

    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
        String averageKey = "fraud:avg_amount:" + accountNumber;
        String averageValue = redisTemplate.opsForValue().get(averageKey);

        if (averageValue == null) {
            redisTemplate.opsForValue().set(averageKey, amount.toString());
            return false;
        }

        BigDecimal average = new BigDecimal(averageValue);
        BigDecimal threshold = average.multiply(suspiciousAmountMultiplier);
        BigDecimal newAverage = average.add(amount)
                .divide(BigDecimal.valueOf(2), 2, java.math.RoundingMode.HALF_UP);
        redisTemplate.opsForValue().set(averageKey, newAverage.toString());

        boolean suspicious = amount.compareTo(threshold) > 0;
        log.info("Amount check - amount: {} threshold: {} suspicious: {}",
                amount, threshold, suspicious);
        return suspicious;
    }

    private boolean isBalanceCheckFailed(BigDecimal senderBalance, BigDecimal amount) {
        BigDecimal maxAllowed = senderBalance.multiply(maxBalanceUsageRatio);
        boolean suspicious = amount.compareTo(maxAllowed) > 0;
        log.info("Balance check - amount: {} maxAllowed: {} suspicious: {}",
                amount, maxAllowed, suspicious);
        return suspicious;
    }
}

package com.banking.account.service.service;

import java.math.BigDecimal;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class AccountEventConsumer {

    private final AccountService accountService;

    public AccountEventConsumer(AccountService accountService) {
        this.accountService = accountService;
    }

    /**
     * Credits the receiver account after a transaction completes.
     *
     * @param payload transaction event payload
     */
    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {
        try {
            Object receiverValue = payload.get("receiverAccountNumber");
            Object amountValue = payload.get("amount");
            if (receiverValue == null || amountValue == null) {
                throw new IllegalArgumentException("Event must include receiverAccountNumber and amount");
            }

            String receiverAccount = receiverValue.toString();
            BigDecimal amount = new BigDecimal(amountValue.toString());

            log.info("Crediting account: {} amount: {}", receiverAccount, amount);
            accountService.creditBalance(receiverAccount, amount);
        } catch (Exception exception) {
            log.error("Error crediting account: {}", exception.getMessage(), exception);
        }
    }

    /**
     * Consumes fraud alerts and blocks the flagged account.
     *
     * @param payload fraud event payload
     */
    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(@Payload Map<String, Object> payload) {
        try {
            Object accountValue = payload.get("accountNumber");
            if (accountValue == null || accountValue.toString().isBlank()) {
                throw new IllegalArgumentException("Event must include accountNumber");
            }

            String accountNumber = accountValue.toString();
            log.info("Fraud detected - blocking account: {}", accountNumber);
            accountService.blockAccount(accountNumber);
        } catch (Exception exception) {
            log.error("Error blocking account: {}", exception.getMessage(), exception);
        }
    }
}

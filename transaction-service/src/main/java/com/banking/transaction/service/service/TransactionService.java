package com.banking.transaction.service.service;

import com.banking.transaction.service.client.AccountClient;
import com.banking.transaction.service.dto.TransactionResponse;
import com.banking.transaction.service.dto.TransferRequest;
import com.banking.transaction.service.entity.Transaction;
import com.banking.transaction.service.entity.TransactionStatus;
import com.banking.transaction.service.entity.TransactionType;
import com.banking.transaction.service.event.TransactionInitiatedEvent;
import com.banking.transaction.service.repo.TransactionRepo;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.data.redis.core.StringRedisTemplate;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Slf4j
@Service
@RequiredArgsConstructor
public class TransactionService {

    private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
    private static final String TRANSACTION_FAILED_TOPIC = "transaction.failed";
    private static final String TRANSACTION_FLAGGED_TOPIC = "transaction.flagged";
    private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";

    private final TransactionRepo transactionRepo;
    private final AccountClient accountClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;

    public TransactionResponse transfer(TransferRequest request) {
        if (request.getSenderAccountNumber() == null || request.getReceiverAccountNumber() == null
                || request.getSenderAccountNumber().isBlank() || request.getReceiverAccountNumber().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "Sender and receiver account numbers are required");
        }
        if (request.getAmount() == null || request.getAmount().signum() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Amount must be positive");
        }
        if (request.getSenderAccountNumber().equals(request.getReceiverAccountNumber())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Sender and receiver accounts must be different");
        }

        Transaction transaction = new Transaction();
        transaction.setSenderAccountNumber(request.getSenderAccountNumber());
        transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
        transaction.setAmount(request.getAmount());
        transaction.setType(TransactionType.TRANSFER);
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setDescription(request.getDescription());
        transaction.setReferenceNumber("TXN" + UUID.randomUUID().toString().replace("-", "").toUpperCase());
        transactionRepo.save(transaction);
        return executeTransfer(transaction);
    }

    public TransactionResponse verifyOTP(String transactionId, String otp) {
        Transaction transaction = transactionRepo.findById(transactionId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Transaction not found"));
        if (transaction.getStatus() != TransactionStatus.PENDING_VERIFICATION) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Transaction is not waiting for OTP verification");
        }
        String otpKey = "verification:otp:" + transactionId;
        String expectedOtp = redisTemplate.opsForValue().get(otpKey);
        if (otp == null || expectedOtp == null || !expectedOtp.equals(otp.trim())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid or expired OTP");
        }

        redisTemplate.delete(otpKey);
        return executeTransfer(transaction);
    }

    private TransactionResponse executeTransfer(Transaction transaction) {
        boolean senderDebited = false;
        try {

            accountClient.deductBalance(transaction.getSenderAccountNumber(), transaction.getAmount());
            senderDebited = true;

            TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                    transaction.getId(),
                    transaction.getSenderAccountNumber(),
                    transaction.getReceiverAccountNumber(),
                    transaction.getAmount(),
                    transaction.getReferenceNumber());
            kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, transaction.getId(), event).get(10, TimeUnit.SECONDS);

            transaction.setStatus(TransactionStatus.COMPLETED);
            transaction.setCompletedAt(LocalDateTime.now());
            return toResponse(transactionRepo.save(transaction));
        } catch (Exception exception) {
            String failure = failureMessage(exception);
            transaction.setFailureReason(failure);

            if (senderDebited) {
                try {
                    accountClient.creditBalance(transaction.getSenderAccountNumber(), transaction.getAmount());
                    transaction.setStatus(TransactionStatus.FAILED);
                } catch (Exception compensationException) {
                    transaction.setStatus(TransactionStatus.FLAGGED);
                    transaction.setFailureReason("Transfer failed; sender compensation failed: "
                            + failureMessage(compensationException));
                    log.error("Could not compensate failed transaction {}", transaction.getId(), compensationException);
                }
            } else {
                transaction.setStatus(TransactionStatus.FAILED);
            }

            transactionRepo.save(transaction);
            log.error("Transfer {} failed: {}", transaction.getId(), failure, exception);
            return toResponse(transaction);
        }
    }

    public TransactionResponse getTransaction(String transactionId) {
        Transaction transaction = transactionRepo.findById(transactionId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Transaction not found"));
        return toResponse(transaction);
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber) {
        return transactionRepo
                .findBySenderAccountNumberOrReceiverAccountNumberOrderByCreatedAtDesc(accountNumber, accountNumber)
                .stream()
                .map(this::toResponse)
                .toList();
    }

    private String failureMessage(Exception exception) {
        String message = exception.getMessage();
        if (message == null || message.isBlank()) {
            return exception.getClass().getSimpleName();
        }
        return message.length() <= 255 ? message : message.substring(0, 255);
    }

    private TransactionResponse toResponse(Transaction transaction) {
        return new TransactionResponse(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getType(),
                transaction.getStatus(),
                transaction.getDescription(),
                transaction.getFailureReason(),
                transaction.getReferenceNumber(),
                transaction.getCreatedAt(),
                transaction.getCompletedAt());
    }
}

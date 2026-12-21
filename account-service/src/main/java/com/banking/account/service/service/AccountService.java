package com.banking.account.service.service;

import com.banking.account.service.dto.AccountResponse;
import com.banking.account.service.dto.CreateAccountRequest;
import com.banking.account.service.entity.Account;
import com.banking.account.service.entity.AccountStatus;
import com.banking.account.service.repo.AccountRepo;
import java.math.BigDecimal;
import java.security.SecureRandom;
import java.util.Locale;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class AccountService {

    private static final BigDecimal DEFAULT_DAILY_TRANSACTION_LIMIT = new BigDecimal("10000.00");
    private final SecureRandom secureRandom = new SecureRandom();

    private final AccountRepo accountRepo;

    public AccountService(AccountRepo accountRepo) {
        this.accountRepo = accountRepo;
    }

    public AccountResponse createAccount(CreateAccountRequest request) {
        String email = request.getEmail().trim().toLowerCase(Locale.ROOT);
        String phone = request.getPhone().trim();

        if (accountRepo.existsByEmailIgnoreCase(email)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "An account with this email already exists");
        }
        if (accountRepo.existsByPhone(phone)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "An account with this phone number already exists");
        }

        Account account = new Account();
        account.setAccountNumber(generateAccountNumber());
        account.setAccountHolderName(request.getAccountHolderName());
        account.setEmail(email);
        account.setPhone(phone);
        account.setAccountType(request.getAccountType());
        account.setStatus(AccountStatus.ACTIVE);
        account.setBalance(request.getInitialDeposit());
        account.setDailyTransactionLimit(DEFAULT_DAILY_TRANSACTION_LIMIT);
        try {
            return toResponse(accountRepo.save(account));
        } catch (DataIntegrityViolationException exception) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "An account with this account number, email, or phone number already exists",
                    exception);
        }
    }

    public AccountResponse getAccount(String accountNumber) {
        return toResponse(findAccount(accountNumber));
    }

    public BigDecimal getBalance(String accountNumber) {
        return findAccount(accountNumber).getBalance();
    }

    @Transactional
    public void blockAccount(String accountNumber) {
        Account account = findAccount(accountNumber);
        account.setStatus(AccountStatus.BLOCKED);
        accountRepo.save(account);
    }

    @Transactional
    public void deductBalance(String accountNumber, BigDecimal amount) {
        if (amount == null || amount.signum() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Amount must be positive");
        }

        Account account = findAccount(accountNumber);
        if (account.getStatus() != AccountStatus.ACTIVE) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Account is not active");
        }
        if (account.getBalance().compareTo(amount) < 0) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Insufficient account balance");
        }

        account.setBalance(account.getBalance().subtract(amount));
        accountRepo.save(account);
    }

    @Transactional
    public void creditBalance(String accountNumber, BigDecimal amount) {
        if (amount == null || amount.signum() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Amount must be positive");
        }

        Account account = findAccount(accountNumber);
        account.setBalance(account.getBalance().add(amount));
        accountRepo.save(account);
    }

    private String generateAccountNumber() {
        String accountNumber;
        do {
            long number = secureRandom.nextLong(1_000_000_000_000L);
            accountNumber = String.format("%012d", number);
        } while (accountRepo.existsByAccountNumber(accountNumber));
        return accountNumber;
    }

    private Account findAccount(String accountNumber) {
        return accountRepo.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Account not found"));
    }

    private AccountResponse toResponse(Account account) {
        return new AccountResponse(
                account.getId(),
                account.getAccountNumber(),
                account.getAccountHolderName(),
                account.getEmail(),
                account.getPhone(),
                account.getAccountType(),
                account.getStatus(),
                account.getBalance(),
                account.getDailyTransactionLimit(),
                account.getCreatedAt());
    }
}

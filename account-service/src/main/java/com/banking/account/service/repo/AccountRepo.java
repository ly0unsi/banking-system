package com.banking.account.service.repo;

import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

import com.banking.account.service.entity.Account;

public interface AccountRepo extends JpaRepository<Account, String> {

    Optional<Account> findByAccountNumber(String accountNumber);

    boolean existsByAccountNumber(String accountNumber);

    boolean existsByEmailIgnoreCase(String email);

    boolean existsByPhone(String phone);

}

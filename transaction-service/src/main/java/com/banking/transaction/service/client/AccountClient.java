package com.banking.transaction.service.client;

import java.math.BigDecimal;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestParam;

@FeignClient(name = "account-service", url = "${services.account.url:http://localhost:8081}")
public interface AccountClient {

    @PutMapping("/api/accounts/{accountNumber}/deduct")
    void deductBalance(@PathVariable String accountNumber, @RequestParam BigDecimal amount);

    @PutMapping("/api/accounts/{accountNumber}/credit")
    void creditBalance(@PathVariable String accountNumber, @RequestParam BigDecimal amount);
}

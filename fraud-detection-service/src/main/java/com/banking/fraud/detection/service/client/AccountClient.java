package com.banking.fraud.detection.service.client;

import java.math.BigDecimal;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class AccountClient {

    private final RestClient restClient;

    public AccountClient(
            RestClient.Builder restClientBuilder,
            @Value("${services.account.url:http://localhost:8081}") String accountServiceUrl) {
        this.restClient = restClientBuilder.baseUrl(accountServiceUrl).build();
    }

    public BigDecimal getBalance(String accountNumber) {
        return restClient.get()
                .uri("/api/accounts/{accountNumber}/balance", accountNumber)
                .retrieve()
                .body(BigDecimal.class);
    }
}

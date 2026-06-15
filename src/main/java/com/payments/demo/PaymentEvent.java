package com.payments.demo;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.math.BigDecimal;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record PaymentEvent(
        String     eventId,
        String     fromAccount,
        String     toAccount,
        BigDecimal amount,
        String     currency,
        String     reference,
        Instant    initiatedAt,
        String     producerName,
        String     acksConfig,
        boolean    idempotenceEnabled
) {}

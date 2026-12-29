package com.example.transactionaggregation.api;

import com.example.transactionaggregation.application.TransactionAggregationService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/v1/transactions")
public class TransactionAggregateController {
    private final TransactionAggregationService service;

    public TransactionAggregateController(TransactionAggregationService service) {
        this.service = service;
    }

    @GetMapping("/aggregate")
    public AggregateResponse aggregate() {
        return service.currentAggregate();
    }
}

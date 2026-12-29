package com.example.transactionaggregation;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.transactionaggregation.ingestion.CompletedTransactionListener;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

@SpringBootTest(properties = {
        "spring.profiles.active=api",
        "spring.kafka.listener.auto-startup=false"
})
class ApiRoleProfileTest {
    @Autowired
    private ApplicationContext context;

    @Test
    void apiProfileKeepsHttpRoleAndDisablesKafkaListener() {
        assertThat(context.containsBean("transactionAggregateController")).isTrue();
        assertThat(context.getBeansOfType(CompletedTransactionListener.class)).isEmpty();
    }
}

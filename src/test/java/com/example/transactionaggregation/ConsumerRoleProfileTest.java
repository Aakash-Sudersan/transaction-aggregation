package com.example.transactionaggregation;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.transactionaggregation.ingestion.CompletedTransactionListener;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.boot.web.server.context.WebServerApplicationContext;

@SpringBootTest(properties = {
        "spring.profiles.active=consumer",
        "spring.kafka.listener.auto-startup=false"
})
class ConsumerRoleProfileTest {
    @Autowired
    private ApplicationContext context;

    @Test
    void consumerProfileKeepsKafkaListenerAndDisablesHttpServer() {
        assertThat(context.getBeansOfType(CompletedTransactionListener.class)).hasSize(1);
        assertThat(context).isNotInstanceOf(WebServerApplicationContext.class);
    }
}

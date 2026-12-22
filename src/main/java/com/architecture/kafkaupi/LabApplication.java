package com.architecture.kafkaupi;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class LabApplication {
    static final String TOPIC = "payment.lifecycle.v1";
    public static void main(String[] args) { SpringApplication.run(LabApplication.class, args); }

    @Bean
    @Profile({"payment", "audit"})
    NewTopic paymentTopic() {
        return TopicBuilder.name(TOPIC).partitions(6).replicas(1).build();
    }
}

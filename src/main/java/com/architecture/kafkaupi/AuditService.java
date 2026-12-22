package com.architecture.kafkaupi;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.*;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.util.backoff.FixedBackOff;
import org.springframework.web.bind.annotation.*;

@RestController
@Profile("audit")
@RequestMapping("/audit")
class AuditService {
    private final JdbcTemplate db;
    private final ObjectMapper json;
    AuditService(JdbcTemplate db,ObjectMapper json) {this.db=db;this.json=json;}
    @KafkaListener(topics=LabApplication.TOPIC,groupId="audit-v1")
    void onEvent(ConsumerRecord<String,String> message) throws Exception {
        PaymentEvent e=json.readValue(message.value(),PaymentEvent.class);
        if(e.schemaVersion()!=1 || !e.paymentId().toString().equals(message.key()))
            throw new IllegalArgumentException("Unsupported event schema or key");
        // JDBC commit completes before listener returns, then the record offset is committed.
        // Redelivery after crash is harmless because event_id is unique.
        db.update("INSERT INTO audit.events(event_id,payment_id,event_type,version,payload) VALUES (?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING",
            e.eventId(),e.paymentId(),e.eventType(),e.version(),message.value());
    }
    @GetMapping("/{id}")
    List<Map<String,Object>> find(@PathVariable UUID id) {
        return db.queryForList("SELECT event_id,event_type,version,payload,received_at FROM audit.events WHERE payment_id=? ORDER BY version",id);
    }
}
@Configuration
@Profile("audit")
class AuditConsumerConfig {
    @Bean
    DefaultErrorHandler auditErrorHandler() {
        // Do not silently skip failed audit records. Lab blocks until operator remediation.
        var handler = new DefaultErrorHandler(new FixedBackOff(1000,FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setClassifications(Map.of(), true);
        return handler;
    }
}

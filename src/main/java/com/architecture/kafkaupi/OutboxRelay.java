package com.architecture.kafkaupi;

import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@Profile("payment")
class OutboxRelay {
    record Row(long seq,UUID paymentId,String payload) {}
    private final JdbcTemplate db;
    private final KafkaTemplate<String,String> kafka;
    OutboxRelay(JdbcTemplate db,KafkaTemplate<String,String> kafka) { this.db=db; this.kafka=kafka; }
    @Scheduled(fixedDelay=500)
    void relay() {
        // SINGLE RELAY ONLY in the lab. Production: CDC or sharded, fenced relays.
        var rows=db.query("SELECT seq,payment_id,payload FROM payment.outbox WHERE published_at IS NULL ORDER BY seq LIMIT 100",
            (rs,n) -> new Row(rs.getLong(1),rs.getObject(2,UUID.class),rs.getString(3)));
        for(var row:rows) {
            try {
                kafka.send(LabApplication.TOPIC,row.paymentId().toString(),row.payload()).get(15,TimeUnit.SECONDS);
                db.update("UPDATE payment.outbox SET published_at=now() WHERE seq=?",row.seq());
            } catch(InterruptedException e) {
                Thread.currentThread().interrupt(); return;
            } catch(Exception e) {
                LoggerFactory.getLogger(getClass()).warn("Outbox relay paused; seq={}",row.seq(),e);
                return; // do not pass a failed event in this single relay
            }
        }
    }
}

package com.architecture.kafkaupi;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.server.ResponseStatusException;

@Service
@Profile("payment")
class PaymentService {
    record Payment(UUID id, long amountPaise, PaymentState state, int version) {}
    record Result(UUID paymentId, String operation, long amountPaise, UUID providerReference) {}
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final ObjectMapper json;
    private final RestClient gateway;

    PaymentService(JdbcTemplate db, TransactionTemplate tx, ObjectMapper json,
                   @Value("${gateway.url}") String gatewayUrl) {
        this.db=db; this.tx=tx; this.json=json;
        var factory = new JdkClientHttpRequestFactory(HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2)).build());
        factory.setReadTimeout(Duration.ofSeconds(3));
        this.gateway=RestClient.builder().baseUrl(gatewayUrl).requestFactory(factory).build();
    }

    Payment get(UUID id) {
        return db.query("SELECT id,amount_paise,state,version FROM payment.txn WHERE id=?",
            (rs,n) -> new Payment(rs.getObject(1,UUID.class),rs.getLong(2),
                PaymentState.valueOf(rs.getString(3)),rs.getInt(4)),id).stream().findFirst()
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    Payment start(UUID id,long amount,boolean loseDebitResponse) {
        if(amount<=0) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"amountPaise must be positive");
        boolean created=Boolean.TRUE.equals(tx.execute(status -> {
            int rows=db.update("INSERT INTO payment.txn(id,amount_paise,state) VALUES (?,?,?) ON CONFLICT(id) DO NOTHING",
                id,amount,PaymentState.DEBIT_REQUESTED.name());
            if(rows==1) outbox(get(id),null);
            return rows==1;
        }));
        Payment current=get(id);
        if(current.amountPaise()!=amount) throw new ResponseStatusException(HttpStatus.CONFLICT,"Idempotency key reused");
        if(!created) return current; // a repeat submission must never cause a second debit.
        invoke(current,"debit",loseDebitResponse);
        return continueIfDebitConfirmed(id);
    }

    Payment refresh(UUID id) {
        Payment p=get(id);
        switch(p.state()) {
            case DEBIT_REQUESTED, DEBIT_UNKNOWN -> check(p,"debit");
            case CREDIT_REQUESTED, CREDIT_UNKNOWN -> check(p,"credit");
            default -> { }
        }
        return continueIfDebitConfirmed(id);
    }

    private Payment continueIfDebitConfirmed(UUID id) {
        Payment p=get(id);
        if(p.state()==PaymentState.DEBIT_CONFIRMED &&
           transition(p,PaymentState.CREDIT_REQUESTED,null)) {
            invoke(get(id),"credit",false);
        }
        return get(id);
    }

    private void invoke(Payment p,String op,boolean lose) {
        Result r;
        try {
            r=gateway.post().uri("/mock/{id}/{op}?amountPaise={amount}&loseResponse={lose}",
                p.id(),op,p.amountPaise(),lose).retrieve().body(Result.class);
        } catch(RestClientException ex) {
            transition(p,op.equals("debit")?PaymentState.DEBIT_UNKNOWN:PaymentState.CREDIT_UNKNOWN,null);
            return;
        }
        accept(p,op,r);
    }

    private void check(Payment p,String op) {
        Result r;
        try {
            r=gateway.get().uri("/mock/{id}/{op}",p.id(),op).retrieve().body(Result.class);
        } catch(RestClientException ex) {
            return; // UNKNOWN is not a reason to repeat a debit; escalate unresolved cases.
        }
        accept(p,op,r);
    }

    private void accept(Payment p,String op,Result r) {
        if(r==null || !p.id().equals(r.paymentId()) || p.amountPaise()!=r.amountPaise()
           || !op.equals(r.operation()) || r.providerReference()==null)
            throw new IllegalStateException("Unverified gateway response");
        transition(p,op.equals("debit")?PaymentState.DEBIT_CONFIRMED:PaymentState.COMPLETED,
            r.providerReference().toString());
    }

    private boolean transition(Payment p,PaymentState next,String reference) {
        if(!p.state().permits(next)) return false;
        return Boolean.TRUE.equals(tx.execute(status -> {
            int changed=db.update("UPDATE payment.txn SET state=?,version=version+1 WHERE id=? AND version=? AND state=?",
                next.name(),p.id(),p.version(),p.state().name());
            if(changed==1) outbox(get(p.id()),reference);
            return changed==1;
        }));
    }

    private void outbox(Payment p,String providerReference) {
        UUID eventId=UUID.randomUUID();
        try {
            String payload=json.writeValueAsString(new PaymentEvent(eventId,p.id(),p.state().name(),p.version(),
                p.amountPaise(),Instant.now().toString(),providerReference,1));
            db.update("INSERT INTO payment.outbox(event_id,payment_id,payload) VALUES (?,?,?)",
                eventId,p.id(),payload);
        } catch(com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}

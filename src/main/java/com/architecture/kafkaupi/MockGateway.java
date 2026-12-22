package com.architecture.kafkaupi;

import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

@RestController
@Profile("gateway")
@RequestMapping("/mock")
class MockGateway {
    private final JdbcTemplate db;
    MockGateway(JdbcTemplate db) { this.db = db; }

    record Result(UUID paymentId, String operation, long amountPaise, UUID providerReference) {}

    @PostMapping("/{id}/{operation}")
    ResponseEntity<Result> execute(@PathVariable UUID id, @PathVariable String operation,
          @RequestParam long amountPaise, @RequestParam(defaultValue="false") boolean loseResponse) {
        validate(operation);
        if (amountPaise <= 0) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        // Unique key models the provider's idempotency contract. This is NOT a bank ledger.
        int inserted = db.update("""
            INSERT INTO gateway.operations(payment_id,operation,amount_paise,provider_ref)
            VALUES (?,?,?,?) ON CONFLICT(payment_id,operation) DO NOTHING
            """, id, operation, amountPaise, UUID.randomUUID());
        Result result = status(id, operation);
        if (result.amountPaise() != amountPaise)
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Idempotency key reused with another amount");
        // The durable write committed before the simulated response loss.
        if (inserted == 1 && loseResponse) return ResponseEntity.status(504).build();
        return ResponseEntity.ok(result);
    }

    @GetMapping("/{id}/{operation}")
    Result status(@PathVariable UUID id, @PathVariable String operation) {
        validate(operation);
        return db.query("""
            SELECT payment_id, operation, amount_paise, provider_ref
            FROM gateway.operations WHERE payment_id=? AND operation=?
            """, (rs,n) -> new Result(rs.getObject(1,UUID.class), rs.getString(2),
                rs.getLong(3), rs.getObject(4,UUID.class)), id,operation).stream().findFirst()
            .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,"UNKNOWN"));
    }

    private void validate(String op) {
        if (!op.equals("debit") && !op.equals("credit"))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    }
}

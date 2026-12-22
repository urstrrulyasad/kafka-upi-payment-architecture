package com.architecture.kafkaupi;

import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.ResponseEntity;

@RestController
@Profile("payment")
@RequestMapping("/payments")
class PaymentController {
    record Request(long amountPaise, boolean loseDebitResponse) {}
    private final PaymentService service;
    PaymentController(PaymentService service) { this.service=service; }
    @PostMapping("/{id}")
    ResponseEntity<PaymentService.Payment> start(@PathVariable UUID id,@RequestBody Request request) {
        return response(service.start(id,request.amountPaise(),request.loseDebitResponse()));
    }
    @GetMapping("/{id}")
    PaymentService.Payment get(@PathVariable UUID id) { return service.get(id); }
    @PostMapping("/{id}/refresh")
    ResponseEntity<PaymentService.Payment> refresh(@PathVariable UUID id) { return response(service.refresh(id)); }
    private ResponseEntity<PaymentService.Payment> response(PaymentService.Payment p) {
        return p.state()==PaymentState.COMPLETED ? ResponseEntity.ok(p) : ResponseEntity.accepted().body(p);
    }
}

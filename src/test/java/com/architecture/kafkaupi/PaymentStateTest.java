package com.architecture.kafkaupi;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
class PaymentStateTest {
    @Test void unknownDebitCanOnlyBeConfirmed() {
        assertTrue(PaymentState.DEBIT_UNKNOWN.permits(PaymentState.DEBIT_CONFIRMED));
        assertFalse(PaymentState.DEBIT_UNKNOWN.permits(PaymentState.DEBIT_REQUESTED));
        assertFalse(PaymentState.DEBIT_UNKNOWN.permits(PaymentState.COMPLETED));
    }
    @Test void creditMustFollowDebitConfirmation() {
        assertTrue(PaymentState.DEBIT_CONFIRMED.permits(PaymentState.CREDIT_REQUESTED));
        assertFalse(PaymentState.DEBIT_CONFIRMED.permits(PaymentState.COMPLETED));
        assertTrue(PaymentState.CREDIT_UNKNOWN.permits(PaymentState.COMPLETED));
    }
    @Test void completedIsTerminal() {
        for(var s:PaymentState.values()) assertFalse(PaymentState.COMPLETED.permits(s));
    }
}

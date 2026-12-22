package com.architecture.kafkaupi;

enum PaymentState {
    DEBIT_REQUESTED, DEBIT_UNKNOWN, DEBIT_CONFIRMED,
    CREDIT_REQUESTED, CREDIT_UNKNOWN, COMPLETED;
    boolean permits(PaymentState next) {
        return switch (this) {
            case DEBIT_REQUESTED -> next == DEBIT_UNKNOWN || next == DEBIT_CONFIRMED;
            case DEBIT_UNKNOWN -> next == DEBIT_CONFIRMED;
            case DEBIT_CONFIRMED -> next == CREDIT_REQUESTED;
            case CREDIT_REQUESTED -> next == CREDIT_UNKNOWN || next == COMPLETED;
            case CREDIT_UNKNOWN -> next == COMPLETED;
            case COMPLETED -> false;
        };
    }
}

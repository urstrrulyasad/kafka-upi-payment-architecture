package com.architecture.kafkaupi;

import java.util.UUID;

record PaymentEvent(UUID eventId, UUID paymentId, String eventType, int version,
                    long amountPaise, String occurredAt, String providerReference, int schemaVersion) {}

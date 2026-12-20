package dev.ledgerflow.worker.outbox;

import dev.ledgerflow.persistence.OutboxRepository;

/**
 * Test-only crash points of the publisher. A hook that throws simulates the process dying there: the exception
 * leaves {@link OutboxPublisher#publishBatch()} without any release or mark, exactly as a crash would leave the
 * rows (leased until the lease expires). A hook may also block, to order a race deterministically.
 * Package-private: production code always uses {@link #NONE}.
 */
interface PublisherFaults {

    enum Point {
        /** The claim committed; nothing has been sent. */
        CLAIMED,
        /** Kafka acknowledged this row; it is not marked published yet. */
        ACKNOWLEDGED
    }

    PublisherFaults NONE = (point, claim) -> {
    };

    /** @param claim the row concerned; for {@link Point#CLAIMED} the first row of the batch */
    void at(Point point, OutboxRepository.Claim claim);
}

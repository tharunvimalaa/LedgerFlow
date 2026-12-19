package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.ledger.JournalTransaction;
import java.util.Objects;

/** Outcome of a posting request. A conflicting reuse of an operation key throws instead. */
public sealed interface PostingResult {

    JournalTransaction journal();

    /** This call posted and sealed the journal. */
    record Posted(JournalTransaction journal) implements PostingResult {
        public Posted {
            Objects.requireNonNull(journal, "journal");
        }
    }

    /** The identical journal was already posted under this operation key; nothing new was written. */
    record AlreadyPosted(JournalTransaction journal) implements PostingResult {
        public AlreadyPosted {
            Objects.requireNonNull(journal, "journal");
        }
    }
}

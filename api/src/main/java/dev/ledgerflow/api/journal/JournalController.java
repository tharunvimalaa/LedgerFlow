package dev.ledgerflow.api.journal;

import dev.ledgerflow.api.web.ApiException;
import dev.ledgerflow.api.web.JsonValues;
import dev.ledgerflow.api.web.QueryParams;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.ledger.JournalLine;
import dev.ledgerflow.persistence.JournalDetailQuery;
import dev.ledgerflow.persistence.JournalRepository;
import dev.ledgerflow.persistence.ReadSnapshot;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /v1/journals/{id}} (Stage 3B): the double-entry transaction behind a timeline entry. Read-only; a posted
 * journal is immutable and corrections are separate compensating journals, which this view links to.
 */
@RestController
@RequestMapping("/v1/journals")
public class JournalController {

    /** @param side DEBIT or CREDIT; the amount is always positive */
    public record LineView(int lineNo, String account, String side, String amountMinor) {
        static LineView of(JournalLine l) {
            return new LineView(l.lineNo(), l.account().name(), l.side().name(), JsonValues.money(l.amount().amountMinor()));
        }
    }

    /**
     * @param sealedAt            null while the journal is not sealed
     * @param lineCount           the count the database computed when it sealed the journal; null while unsealed
     * @param totalMinor          the total debits (equal to the total credits) at sealing; null while unsealed
     * @param reversesJournalId   only for COMPENSATION journals: the journal they reverse
     * @param compensatedByJournalId the journal that reverses this one, if one was posted (null: none exists)
     */
    public record JournalView(String asOf, UUID id, String kind, String operationKey, String currency,
                              String createdAt, String sealedAt, Integer lineCount, String totalMinor,
                              UUID reversesJournalId, UUID compensatedByJournalId, List<LineView> lines) {
    }

    private final JournalDetailQuery journals;

    JournalController(JournalDetailQuery journals) {
        this.journals = Objects.requireNonNull(journals);
    }

    @GetMapping("/{id}")
    JournalView get(TenantId tenant, @PathVariable UUID id, HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of());
        ReadSnapshot.Snapshot<JournalDetailQuery.Detail> read = journals.find(tenant, id)
                .orElseThrow(() -> ApiException.notFound("journal"));
        JournalDetailQuery.Detail d = read.value();
        JournalRepository.SealInfo seal = d.seal();
        return new JournalView(JsonValues.timestamp(read.asOf()), d.journal().id(), d.journal().kind().name(),
                d.journal().operationKey(), d.journal().currency().name(), JsonValues.timestamp(d.journal().createdAt()),
                JsonValues.timestamp(seal.sealedAt()), seal.sealed() ? seal.lineCount() : null,
                seal.sealed() ? JsonValues.money(seal.totalMinor()) : null, d.journal().reversesJournalId(),
                d.compensationId(), d.journal().lines().stream().map(LineView::of).toList());
    }
}

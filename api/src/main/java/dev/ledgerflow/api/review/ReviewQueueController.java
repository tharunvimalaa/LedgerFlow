package dev.ledgerflow.api.review;

import dev.ledgerflow.api.web.JsonValues;
import dev.ledgerflow.api.web.Paging;
import dev.ledgerflow.api.web.QueryParams;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import dev.ledgerflow.domain.reconciliation.IssueStatus;
import dev.ledgerflow.domain.reconciliation.ReconciliationIssue;
import dev.ledgerflow.persistence.ReconciliationIssueRepository;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * The review queue ({@code reconciliation_exceptions}): read-only in 1E.1. Review decisions are a
 * later stage.
 */
@RestController
@RequestMapping("/v1/exceptions")
public class ReviewQueueController {

    static final Paging.Limits LIMITS = new Paging.Limits(50, 200);

    /**
     * @param evidence the stored evidence object; every member whose name ends in {@code _minor} is
     *                 an amount and is rendered as a decimal string, like every other amount
     */
    public record ReviewItemView(UUID id, ExceptionReason reason, IssueStatus status, UUID paymentId,
                                 String invoiceSource, String invoiceRef, String createdAt, String resolvedAt,
                                 JsonNode evidence) {
    }

    public record ReviewItemPage(List<ReviewItemView> items, String nextCursor, int limit) {
    }

    private final ReconciliationIssueRepository issues;
    private final JsonMapper json;

    ReviewQueueController(ReconciliationIssueRepository issues, JsonMapper json) {
        this.issues = Objects.requireNonNull(issues);
        this.json = Objects.requireNonNull(json);
    }

    /** Review items in the order they were opened, (created_at, id), optionally by reason and status. */
    @GetMapping
    ReviewItemPage list(TenantId tenant, @RequestParam(required = false) String reason,
                        @RequestParam(required = false) String status, @RequestParam(required = false) String cursor,
                        @RequestParam(required = false) String limit, HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of("reason", "status", "cursor", "limit"));
        ExceptionReason reasonFilter = QueryParams.enumValue("reason", reason, ExceptionReason.class);
        IssueStatus statusFilter = QueryParams.enumValue("status", status, IssueStatus.class);
        int size = LIMITS.parse(limit);
        String scope = "exceptions/" + tenant.value() + "/reason=" + (reasonFilter == null ? "" : reasonFilter.name())
                + "/status=" + (statusFilter == null ? "" : statusFilter.name());
        List<String> key = Paging.decode(scope, cursor, 2);
        ReconciliationIssueRepository.PageKey after = null;
        if (key != null) {
            try {
                after = new ReconciliationIssueRepository.PageKey(Instant.parse(key.get(0)), UUID.fromString(key.get(1)));
            } catch (IllegalArgumentException | DateTimeParseException e) {
                throw Paging.invalidCursor();
            }
        }
        List<ReconciliationIssue> rows = issues.page(tenant, reasonFilter, statusFilter, after, size + 1);
        boolean more = rows.size() > size;
        List<ReconciliationIssue> page = more ? rows.subList(0, size) : rows;
        String next = more ? Paging.encode(scope, page.getLast().createdAt().toString(), page.getLast().id().toString())
                : null;
        return new ReviewItemPage(page.stream().map(this::view).toList(), next, size);
    }

    private ReviewItemView view(ReconciliationIssue issue) {
        InvoiceReference ref = issue.invoiceRef();
        return new ReviewItemView(issue.id(), issue.reason(), issue.status(), issue.paymentId(),
                ref == null ? null : ref.source(), ref == null ? null : ref.externalRef(),
                JsonValues.timestamp(issue.createdAt()), JsonValues.timestamp(issue.resolvedAt()),
                amountsAsStrings(json.readTree(issue.evidenceJson())));
    }

    /** Evidence amounts become decimal strings, read exactly (jsonb keeps them as exact numerics). */
    static JsonNode amountsAsStrings(JsonNode evidence) {
        if (evidence instanceof ObjectNode object) {
            for (Map.Entry<String, JsonNode> member : List.copyOf(object.properties())) {
                JsonNode value = member.getValue();
                if (member.getKey().endsWith("_minor") && value.isIntegralNumber()) {
                    object.put(member.getKey(), value.bigIntegerValue().toString());
                }
            }
        }
        return evidence;
    }
}

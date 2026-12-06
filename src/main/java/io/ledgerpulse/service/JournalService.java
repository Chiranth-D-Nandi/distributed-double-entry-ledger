package io.ledgerpulse.service;

import io.ledgerpulse.api.dto.CreateJournalEntryRequest;
import io.ledgerpulse.api.dto.JournalEntryResponse;
import io.ledgerpulse.api.dto.PostingLegRequest;
import io.ledgerpulse.concurrency.ClearingConcurrencyStrategy.PostingCommand;
import io.ledgerpulse.concurrency.StrategyRouter;
import io.ledgerpulse.domain.ConcurrencyStrategyType;
import io.ledgerpulse.domain.EntryType;
import io.ledgerpulse.domain.JournalEntry;
import io.ledgerpulse.exception.DuplicateReversalException;
import io.ledgerpulse.exception.LedgerException;
import io.ledgerpulse.idempotency.CanonicalHashUtil;
import io.ledgerpulse.idempotency.IdempotencyService;
import io.ledgerpulse.idempotency.IdempotencyService.IdempotencyOutcome;
import io.ledgerpulse.repository.JournalRepository;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Service
public class JournalService {

    private final StrategyRouter strategyRouter;
    private final IdempotencyService idempotencyService;
    private final CanonicalHashUtil hashUtil;
    private final JournalRepository journalRepository;

    public JournalService(
            StrategyRouter strategyRouter,
            IdempotencyService idempotencyService,
            CanonicalHashUtil hashUtil,
            JournalRepository journalRepository
    ) {
        this.strategyRouter = strategyRouter;
        this.idempotencyService = idempotencyService;
        this.hashUtil = hashUtil;
        this.journalRepository = journalRepository;
    }

    public IdempotencyOutcome<JournalEntryResponse> postEntry(
            String idempotencyKey,
            CreateJournalEntryRequest request,
            ConcurrencyStrategyType strategyOverride
    ) {
        String sha256 = hashUtil.sha256Hex(request);
        Optional<IdempotencyOutcome<JournalEntryResponse>> cached =
                idempotencyService.checkRedisFastPath(idempotencyKey, sha256, JournalEntryResponse.class);
        if (cached.isPresent()) {
            return cached.get();
        }

        PostingCommand cmd = new PostingCommand(
                idempotencyKey,
                sha256,
                "POST:/api/v1/entries",
                request,
                EntryType.POSTING,
                null
        );
        return strategyRouter.resolve(strategyOverride).executePosting(cmd);
    }

    public IdempotencyOutcome<JournalEntryResponse> reverseEntry(
            String idempotencyKey,
            UUID targetEntryId,
            ConcurrencyStrategyType strategyOverride
    ) {
        Map<String, Object> canonicalPayload = Map.of("reversedEntryId", targetEntryId.toString());
        String sha256 = hashUtil.sha256Hex(canonicalPayload);

        Optional<IdempotencyOutcome<JournalEntryResponse>> cached =
                idempotencyService.checkRedisFastPath(idempotencyKey, sha256, JournalEntryResponse.class);
        if (cached.isPresent()) {
            return cached.get();
        }

        JournalEntry original = journalRepository.findById(targetEntryId)
                .orElseThrow(() -> new LedgerException(HttpStatus.NOT_FOUND, "ENTRY_NOT_FOUND",
                        "Journal entry not found: " + targetEntryId));

        if (journalRepository.isAlreadyReversed(targetEntryId)) {
            // Still check if THIS idempotencyKey was the one that reversed it
            Optional<IdempotencyOutcome<JournalEntryResponse>> replay =
                    idempotencyService.lockAndCheckInTransaction(idempotencyKey, sha256, JournalEntryResponse.class);
            if (replay.isPresent()) {
                return replay.get();
            }
            throw new DuplicateReversalException(targetEntryId);
        }

        List<PostingLegRequest> reversedLegs = original.postings().stream()
                .map(p -> new PostingLegRequest(
                        p.accountId(),
                        p.currency(),
                        p.direction().opposite(),
                        p.amountMinor()
                ))
                .toList();

        CreateJournalEntryRequest reverseRequest = new CreateJournalEntryRequest(
                "REVERSAL:" + targetEntryId,
                Map.of("reversedEntryId", targetEntryId.toString()),
                reversedLegs
        );

        PostingCommand cmd = new PostingCommand(
                idempotencyKey,
                sha256,
                "POST:/api/v1/entries/" + targetEntryId + "/reverse",
                reverseRequest,
                EntryType.REVERSAL,
                targetEntryId
        );

        try {
            return strategyRouter.resolve(strategyOverride).executePosting(cmd);
        } catch (DuplicateKeyException ex) {
            throw new DuplicateReversalException(targetEntryId);
        }
    }

    public JournalEntryResponse getEntry(UUID entryId) {
        JournalEntry entry = journalRepository.findById(entryId)
                .orElseThrow(() -> new LedgerException(HttpStatus.NOT_FOUND, "ENTRY_NOT_FOUND",
                        "Journal entry not found: " + entryId));
        return JournalEntryResponse.from(entry);
    }
}

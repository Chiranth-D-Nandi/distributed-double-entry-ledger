package io.ledgerpulse.service;

import io.ledgerpulse.api.dto.AccountResponse;
import io.ledgerpulse.api.dto.CreateAccountRequest;
import io.ledgerpulse.api.dto.CreateJournalEntryRequest;
import io.ledgerpulse.api.dto.PostingLegRequest;
import io.ledgerpulse.concurrency.ClearingConcurrencyStrategy.PostingCommand;
import io.ledgerpulse.concurrency.OrderedLockingStrategy;
import io.ledgerpulse.domain.Account;
import io.ledgerpulse.domain.AccountType;
import io.ledgerpulse.domain.EntryType;
import io.ledgerpulse.domain.LedgerPosting;
import io.ledgerpulse.domain.PostingDirection;
import io.ledgerpulse.exception.AccountNotFoundException;
import io.ledgerpulse.idempotency.CanonicalHashUtil;
import io.ledgerpulse.repository.AccountRepository;
import io.ledgerpulse.repository.JournalRepository;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class AccountService {

    private final AccountRepository accountRepository;
    private final JournalRepository journalRepository;
    private final OrderedLockingStrategy orderedLockingStrategy;
    private final CanonicalHashUtil hashUtil;
    private final JdbcTemplate jdbcTemplate;

    public AccountService(
            AccountRepository accountRepository,
            JournalRepository journalRepository,
            OrderedLockingStrategy orderedLockingStrategy,
            CanonicalHashUtil hashUtil,
            JdbcTemplate jdbcTemplate
    ) {
        this.accountRepository = accountRepository;
        this.journalRepository = journalRepository;
        this.orderedLockingStrategy = orderedLockingStrategy;
        this.hashUtil = hashUtil;
        this.jdbcTemplate = jdbcTemplate;
    }

    public AccountResponse createAccount(CreateAccountRequest req) {
        UUID accountId = UUID.randomUUID();
        Account created = accountRepository.createAccount(
                accountId,
                req.externalCode(),
                req.accountType(),
                req.currency(),
                req.allowNegativeBalance(),
                req.isHotAccount(),
                req.shardCount(),
                0L
        );

        if (req.initialBalanceMinor() > 0) {
            UUID genesisId = getOrCreateGenesisAccount(req.currency());
            var fundingReq = new CreateJournalEntryRequest(
                    "GENESIS_FUNDING:" + accountId,
                    Map.of("source", "account_creation_initial_balance"),
                    List.of(
                            new PostingLegRequest(genesisId, req.currency(), PostingDirection.DEBIT, req.initialBalanceMinor()),
                            new PostingLegRequest(accountId, req.currency(), PostingDirection.CREDIT, req.initialBalanceMinor())
                    )
            );
            String idemKey = "genesis-fund-" + accountId;
            orderedLockingStrategy.executePosting(new PostingCommand(
                    idemKey,
                    hashUtil.sha256Hex(fundingReq),
                    "INTERNAL:/accounts/genesis",
                    fundingReq,
                    EntryType.POSTING,
                    null
            ));
            return AccountResponse.from(accountRepository.findById(accountId)
                    .orElseThrow(() -> new AccountNotFoundException(accountId)));
        }

        return AccountResponse.from(created);
    }

    @Transactional
    protected UUID getOrCreateGenesisAccount(String currency) {
        String code = "GENESIS_EQUITY_" + currency;
        jdbcTemplate.queryForObject("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", Object.class, code);
        List<UUID> existing = jdbcTemplate.queryForList(
                "SELECT account_id FROM accounts WHERE external_code = ?",
                UUID.class,
                code
        );
        if (!existing.isEmpty()) {
            return existing.getFirst();
        }
        UUID genesisId = UUID.randomUUID();
        accountRepository.createAccount(
                genesisId,
                code,
                AccountType.EQUITY,
                currency,
                true,
                false,
                0,
                0L
        );
        return genesisId;
    }

    public AccountResponse getAccount(UUID accountId) {
        Account acc = accountRepository.findById(accountId)
                .orElseThrow(() -> new AccountNotFoundException(accountId));
        return AccountResponse.from(acc);
    }

    public List<LedgerPosting> getPostings(UUID accountId, int limit, int offset) {
        if (accountRepository.findById(accountId).isEmpty()) {
            throw new AccountNotFoundException(accountId);
        }
        return journalRepository.findPostingsByAccount(accountId, Math.min(limit, 500), Math.max(offset, 0));
    }
}

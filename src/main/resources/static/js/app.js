(() => {
  const state = {
    accounts: [],
    lastEntryId: null,
    activeHold: null,
  };

  // Tab navigation
  const navButtons = document.querySelectorAll('.nav-btn');
  const tabPanels = document.querySelectorAll('.tab-panel');

  function activateTab(tabId) {
    navButtons.forEach((b) => b.classList.toggle('active', b.dataset.tab === tabId));
    tabPanels.forEach((p) => p.classList.toggle('active', p.id === `tab-${tabId}`));
    if (tabId === 'audit') {
      loadDefaultStrategy();
      loadPrometheusMetrics();
    }
  }

  navButtons.forEach((btn) => btn.addEventListener('click', () => activateTab(btn.dataset.tab)));
  document.querySelectorAll('[data-jump]').forEach((btn) =>
    btn.addEventListener('click', () => activateTab(btn.dataset.jump))
  );

  // Helpers
  function uuidKey(prefix) {
    if (window.crypto && crypto.randomUUID) {
      return `${prefix}-${crypto.randomUUID().slice(0, 12)}`;
    }
    return `${prefix}-${Date.now()}-${Math.floor(Math.random() * 10000)}`;
  }

  async function apiFetch(path, options = {}) {
    const res = await fetch(path, options);
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : {};
    } catch {
      json = { raw: text };
    }
    return { status: res.status, headers: res.headers, body: json };
  }

  function showResponse(label, res) {
    const meta = document.getElementById('response-meta');
    const out = document.getElementById('response-output');
    const replayed = res.headers.get('X-Idempotency-Replayed') === 'true' ? ' · X-Idempotency-Replayed: true' : '';
    meta.textContent = `${label} → HTTP ${res.status}${replayed}`;
    out.textContent = JSON.stringify(res.body, null, 2);
  }

  // Health & Strategy polling
  async function checkHealth() {
    const dot = document.getElementById('health-dot');
    const txt = document.getElementById('health-text');
    try {
      const res = await apiFetch('/actuator/health');
      const up = res.status === 200 && res.body.status === 'UP';
      dot.className = `status-dot ${up ? 'up' : 'down'}`;
      txt.textContent = up ? 'UP' : 'DOWN';
    } catch {
      dot.className = 'status-dot down';
      txt.textContent = 'OFFLINE';
    }
  }

  async function loadDefaultStrategy() {
    try {
      const res = await apiFetch('/api/v1/audit/strategy');
      if (res.status === 200 && res.body.defaultStrategy) {
        document.getElementById('overview-strategy').textContent = res.body.defaultStrategy;
        document.querySelectorAll('.strategy-card').forEach((card) => {
          card.classList.toggle('active', card.dataset.strat === res.body.defaultStrategy);
        });
      }
    } catch {}
  }

  // Account directory rendering
  function renderAccounts() {
    const list = document.getElementById('account-list');
    document.getElementById('session-account-count').textContent = String(state.accounts.length);
    if (state.accounts.length === 0) {
      list.className = 'account-list empty-state';
      list.textContent = 'Create an account above or paste an existing Account UUID to inspect.';
      return;
    }
    list.className = 'account-list';
    list.innerHTML = '';
    state.accounts.forEach((acc) => {
      const item = document.createElement('div');
      item.className = 'account-item';
      item.innerHTML = `
        <div class="account-item-meta">
          <span class="fw-medium">${acc.externalCode} <span class="muted">(${acc.currency}${acc.isHotAccount ? ' · 16 shards' : ''})</span></span>
          <span class="account-item-id mono">${acc.accountId}</span>
        </div>
        <div class="mono" style="text-align:right">
          <div>${acc.postedBalanceMinor.toLocaleString()}</div>
          <div class="muted" style="font-size:11.5px">avail: ${acc.availableBalanceMinor.toLocaleString()}</div>
        </div>
      `;
      list.appendChild(item);
    });
  }

  function upsertAccount(acc) {
    const idx = state.accounts.findIndex((a) => a.accountId === acc.accountId);
    if (idx >= 0) state.accounts[idx] = acc;
    else state.accounts.unshift(acc);

    // Auto-fill empty entry/hold fields for quick evaluation
    const debitEl = document.getElementById('entry-debit-id');
    const creditEl = document.getElementById('entry-credit-id');
    const holdSrc = document.getElementById('hold-src-id');
    const holdDst = document.getElementById('hold-dst-id');
    if (!debitEl.value) debitEl.value = acc.accountId;
    else if (!creditEl.value && debitEl.value !== acc.accountId) creditEl.value = acc.accountId;
    if (!holdSrc.value) holdSrc.value = acc.accountId;
    else if (!holdDst.value && holdSrc.value !== acc.accountId) holdDst.value = acc.accountId;

    renderAccounts();
  }

  async function refreshAllAccounts() {
    for (let i = 0; i < state.accounts.length; i++) {
      const res = await apiFetch(`/api/v1/accounts/${state.accounts[i].accountId}`);
      if (res.status === 200) state.accounts[i] = res.body;
    }
    renderAccounts();
  }

  // Init idempotency key
  document.getElementById('entry-idem-key').value = uuidKey('entry');
  document.getElementById('btn-gen-entry-key').addEventListener('click', () => {
    document.getElementById('entry-idem-key').value = uuidKey('entry');
  });

  // Create Account
  document.getElementById('form-account').addEventListener('submit', async (e) => {
    e.preventDefault();
    const isHot = document.getElementById('acc-hot').checked;
    const payload = {
      externalCode: document.getElementById('acc-code').value.trim(),
      accountType: document.getElementById('acc-type').value,
      currency: document.getElementById('acc-currency').value.trim().toUpperCase(),
      allowNegativeBalance: document.getElementById('acc-neg').checked,
      isHotAccount: isHot,
      shardCount: isHot ? 16 : 0,
      initialBalanceMinor: Number(document.getElementById('acc-initial').value),
    };
    const res = await apiFetch('/api/v1/accounts', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    showResponse('POST /api/v1/accounts', res);
    if (res.status === 201) {
      upsertAccount(res.body);
      document.getElementById('acc-code').value = '';
    }
  });

  // Lookup Account
  document.getElementById('form-lookup-account').addEventListener('submit', async (e) => {
    e.preventDefault();
    const id = document.getElementById('lookup-account-id').value.trim();
    if (!id) return;
    const res = await apiFetch(`/api/v1/accounts/${encodeURIComponent(id)}`);
    showResponse(`GET /api/v1/accounts/${id}`, res);
    if (res.status === 200) upsertAccount(res.body);
  });

  document.getElementById('btn-refresh-accounts').addEventListener('click', refreshAllAccounts);

  // Post Journal Entry
  document.getElementById('form-entry').addEventListener('submit', async (e) => {
    e.preventDefault();
    const amount = Number(document.getElementById('entry-amount').value);
    const currency = document.getElementById('entry-currency').value.trim().toUpperCase();
    const headers = {
      'Content-Type': 'application/json',
      'Idempotency-Key': document.getElementById('entry-idem-key').value.trim(),
    };
    const strat = document.getElementById('entry-strategy').value;
    if (strat) headers['X-Ledger-Strategy'] = strat;

    const payload = {
      referenceId: `UI-${Date.now()}`,
      metadata: { source: 'web-console' },
      postings: [
        { accountId: document.getElementById('entry-debit-id').value.trim(), currency, direction: 'DEBIT', amountMinor: amount },
        { accountId: document.getElementById('entry-credit-id').value.trim(), currency, direction: 'CREDIT', amountMinor: amount },
      ],
    };

    const res = await apiFetch('/api/v1/entries', {
      method: 'POST',
      headers,
      body: JSON.stringify(payload),
    });
    showResponse('POST /api/v1/entries', res);
    if (res.status === 201 || res.status === 200) {
      state.lastEntryId = res.body.journalEntryId;
      document.getElementById('btn-reverse-last').disabled = false;
      await refreshAllAccounts();
    }
  });

  // Reverse Last Entry
  document.getElementById('btn-reverse-last').addEventListener('click', async () => {
    if (!state.lastEntryId) return;
    const res = await apiFetch(`/api/v1/entries/${state.lastEntryId}/reverse`, {
      method: 'POST',
      headers: { 'Idempotency-Key': uuidKey('rev') },
    });
    showResponse(`POST /api/v1/entries/${state.lastEntryId}/reverse`, res);
    await refreshAllAccounts();
  });

  // Two-Phase Holds
  function updateHoldBar(hold) {
    state.activeHold = hold;
    const bar = document.getElementById('active-hold-bar');
    bar.classList.remove('hidden');
    document.getElementById('active-hold-id').textContent = hold.holdId;
    document.getElementById('active-hold-status').textContent = `${hold.status} (${hold.capturedMinor}/${hold.authorizedMinor})`;
  }

  document.getElementById('form-hold').addEventListener('submit', async (e) => {
    e.preventDefault();
    const payload = {
      sourceAccountId: document.getElementById('hold-src-id').value.trim(),
      destinationAccountId: document.getElementById('hold-dst-id').value.trim(),
      currency: document.getElementById('entry-currency').value.trim().toUpperCase() || 'USD',
      amountMinor: Number(document.getElementById('hold-amount').value),
      ttlSeconds: Number(document.getElementById('hold-ttl').value),
    };
    const res = await apiFetch('/api/v1/holds', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': uuidKey('hold') },
      body: JSON.stringify(payload),
    });
    showResponse('POST /api/v1/holds', res);
    if (res.status === 201 || res.status === 200) {
      updateHoldBar(res.body);
      await refreshAllAccounts();
    }
  });

  document.getElementById('btn-capture-hold').addEventListener('click', async () => {
    if (!state.activeHold) return;
    const partialVal = document.getElementById('capture-amount').value.trim();
    const payload = partialVal ? { amountMinor: Number(partialVal) } : {};
    const res = await apiFetch(`/api/v1/holds/${state.activeHold.holdId}/capture`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': uuidKey('cap') },
      body: JSON.stringify(payload),
    });
    showResponse(`POST /api/v1/holds/${state.activeHold.holdId}/capture`, res);
    if (res.status === 200) {
      updateHoldBar(res.body);
      await refreshAllAccounts();
    }
  });

  document.getElementById('btn-void-hold').addEventListener('click', async () => {
    if (!state.activeHold) return;
    const res = await apiFetch(`/api/v1/holds/${state.activeHold.holdId}/void`, {
      method: 'POST',
      headers: { 'Idempotency-Key': uuidKey('void') },
    });
    showResponse(`POST /api/v1/holds/${state.activeHold.holdId}/void`, res);
    if (res.status === 200) {
      updateHoldBar(res.body);
      await refreshAllAccounts();
    }
  });

  // Strategy Switcher
  document.querySelectorAll('.strategy-card').forEach((card) => {
    card.addEventListener('click', async () => {
      const strat = card.dataset.strat;
      const res = await apiFetch(`/api/v1/audit/strategy?strategy=${strat}`, { method: 'PUT' });
      if (res.status === 200) {
        await loadDefaultStrategy();
      }
    });
  });

  // Reconciliation & Rollup
  document.getElementById('btn-run-reconcile').addEventListener('click', async () => {
    const res = await apiFetch('/api/v1/audit/reconcile', { method: 'POST' });
    if (res.status === 200) {
      const r = res.body;
      const badge = document.getElementById('reconcile-badge');
      badge.textContent = r.status;
      badge.className = `status-tag ${r.status === 'PASSED' ? 'ok' : 'err'}`;
      document.getElementById('rec-accounts').textContent = r.accountsChecked;
      document.getElementById('rec-entries').textContent = r.entriesChecked;
      document.getElementById('rec-zerosum').textContent = r.zeroSumViolations;
      document.getElementById('rec-baldrift').textContent = r.balanceDriftCount;
      document.getElementById('rec-holddrift').textContent = r.holdDriftCount;
      document.getElementById('rec-outbox').textContent = r.orphanedOutboxCount;
    }
  });

  document.getElementById('btn-run-rollup').addEventListener('click', async () => {
    await apiFetch('/api/v1/audit/rollup', { method: 'POST' });
    await refreshAllAccounts();
  });

  // Prometheus Metrics Parser
  async function loadPrometheusMetrics() {
    const tbody = document.getElementById('metrics-tbody');
    try {
      const res = await fetch('/actuator/prometheus');
      const text = await res.text();
      const targets = [
        { name: 'ledger_tx_committed_total', role: 'Committed transactions across strategies' },
        { name: 'ledger_ssi_retries_total', role: 'PostgreSQL 40001 serialization retries' },
        { name: 'ledger_deadlocks_total', role: 'PostgreSQL 40P01 deadlocks observed' },
        { name: 'ledger_idempotency_replays_total', role: 'Idempotent replays served' },
        { name: 'ledger_idempotency_conflicts_total', role: 'SHA-256 payload mismatch rejections (409)' },
        { name: 'ledger_outbox_lag_seconds', role: 'Oldest pending outbox event age (s)' },
        { name: 'hikaricp_connections_active', role: 'Active JDBC connections in pool' },
      ];
      const rows = targets.map((t) => {
        let sum = 0;
        let found = false;
        text.split('\n').forEach((line) => {
          if (!line.startsWith('#') && line.startsWith(t.name)) {
            const parts = line.trim().split(/\s+/);
            const val = Number(parts[parts.length - 1]);
            if (!Number.isNaN(val)) {
              sum += val;
              found = true;
            }
          }
        });
        return `<tr><td class="mono">${t.name}</td><td class="mono">${found ? sum : '0'}</td><td class="muted">${t.role}</td></tr>`;
      });
      tbody.innerHTML = rows.join('');
    } catch {
      tbody.innerHTML = '<tr><td colspan="3" class="muted">Unable to fetch /actuator/prometheus.</td></tr>';
    }
  }

  document.getElementById('btn-refresh-metrics').addEventListener('click', loadPrometheusMetrics);

  // Boot
  checkHealth();
  loadDefaultStrategy();
})();

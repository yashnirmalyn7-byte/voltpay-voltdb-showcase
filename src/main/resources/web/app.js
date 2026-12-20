(() => {
    "use strict";

    let latestOverview = null;
    let artifactsCache = null;
    let activeArtifact = "schema.sql";
    let selectsInitialized = false;
    let pollTimer = null;
    let activeTab = "overview";

    const $ = (id) => document.getElementById(id);

    function fmtUsd(cents) {
        return "$" + (Number(cents || 0) / 100).toLocaleString("en-US", {
            minimumFractionDigits: 2,
            maximumFractionDigits: 2
        });
    }

    function fmtNum(n) {
        return Number(n || 0).toLocaleString("en-US");
    }

    function escapeHtml(s) {
        return String(s ?? "")
            .replace(/&/g, "&amp;")
            .replace(/</g, "&lt;")
            .replace(/>/g, "&gt;")
            .replace(/"/g, "&quot;");
    }

    let toastTimer = null;
    function showToast(msg, isError = false) {
        const el = $("toast");
        el.textContent = msg;
        el.className = "toast" + (isError ? " error" : "");
        clearTimeout(toastTimer);
        toastTimer = setTimeout(() => el.classList.add("hidden"), 3800);
    }

    async function api(url, opts = {}) {
        const res = await fetch(url, {
            headers: { "Content-Type": "application/json" },
            ...opts
        });
        const data = await res.json();
        if (!res.ok) {
            throw new Error(data.error || `HTTP ${res.status}`);
        }
        return data;
    }

    // Tabs
    document.querySelectorAll(".tab").forEach((btn) => {
        btn.addEventListener("click", () => {
            activeTab = btn.dataset.tab;
            document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
            document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
            btn.classList.add("active");
            $("tab-" + activeTab).classList.add("active");
            if (activeTab === "blueprint" && !artifactsCache) loadArtifacts();
            if (activeTab === "streams") refreshStreams();
            if (activeTab === "cluster") refreshCluster();
            if (activeTab === "benchmark") refreshBenchmarkHistory();
        });
    });

    // Engine mode buttons
    $("btnConnectVolt").addEventListener("click", async () => {
        try {
            const st = await api("/api/mode/connect-voltdb", { method: "POST" });
            showToast(`Connected to VoltDB ${st.voltVersion} ${st.voltEdition}!`);
            await refresh();
            if (activeTab === "cluster") refreshCluster();
        } catch (err) {
            showToast(err.message, true);
        }
    });

    $("btnSwitchDemo").addEventListener("click", async () => {
        try {
            await api("/api/mode/demo", { method: "POST" });
            showToast("Switched to Demo Simulator mode.");
            await refresh();
            if (activeTab === "cluster") refreshCluster();
        } catch (err) {
            showToast(err.message, true);
        }
    });

    $("chkAutoRefresh").addEventListener("change", setupPolling);

    function setupPolling() {
        clearInterval(pollTimer);
        if ($("chkAutoRefresh").checked) {
            pollTimer = setInterval(() => {
                refresh();
                if (activeTab === "streams") refreshStreams();
                if (activeTab === "cluster") refreshCluster();
            }, 2000);
        }
    }

    async function refresh() {
        try {
            const data = await api("/api/overview");
            latestOverview = data;
            renderStatus(data.status);
            renderKpis(data);
            renderPartitions(data.partitionStats);
            renderCategoryBars(data.categoryStats);
            renderTransactions(data.recentTransactions);
            renderAlerts(data.recentAlerts);
            renderAccounts(data.accounts);
            renderRules(data.rules);
            renderTtlRows(data.ttlSampleRows);
            renderExports(data.exportEvents);
            if (!selectsInitialized && data.accounts.length > 0) {
                populateSelects(data.accounts, data.categories);
                selectsInitialized = true;
            }
            updateTransferShardIndicator();
        } catch (err) {
            console.error("Refresh error:", err);
        }
    }

    function renderStatus(status) {
        const badge = $("modeBadge");
        const isLive = status.mode === "VOLTDB_LIVE";
        const verSuffix = (isLive && status.voltVersion) ? ` · ${status.voltVersion} ${status.voltEdition || ""}` : "";
        badge.textContent = (isLive ? "VOLTDB LIVE" : "DEMO SIMULATOR") + verSuffix.trimEnd();
        badge.className = "mode-pill " + (isLive ? "live" : "demo");
        $("statusMessage").textContent = status.statusMessage;
        $("kpiTtlSec").textContent = status.ttlSeconds;
    }

    function renderKpis(d) {
        $("kpiTotalTx").textContent = fmtNum(d.totalTransactions);
        $("kpiApproved").textContent = fmtNum(d.approvedCount);
        $("kpiDeclined").textContent = fmtNum(d.declinedCount);
        $("kpiFlagged").textContent = fmtNum(d.flaggedCount);
        $("kpiBlocked").textContent = fmtNum(d.blockedCount);
        $("kpiLatency").textContent = `${Math.round(d.avgLatencyMicros || 0)} µs`;
        $("kpiVolume").textContent = fmtUsd(d.totalVolumeCents);
        $("kpiTtl").textContent = fmtNum(d.activeTtlRows);
        $("kpiExports").textContent = fmtNum(d.exportedCount);
    }

    function renderPartitions(parts) {
        $("partitionGrid").innerHTML = (parts || []).map((p) => {
            const total = Math.max(1, p.txCount);
            const appPct = (p.approvedCount / total) * 100;
            const flagPct = (p.flaggedCount / total) * 100;
            const blkPct = (p.blockedCount / total) * 100;
            return `
                <div class="part-card">
                    <div class="part-head">
                        <span class="part-title">PARTITION #${p.partitionId}</span>
                        <span class="muted">${p.accountCount} accounts</span>
                    </div>
                    <div class="part-stats">
                        <span><strong>${fmtNum(p.txCount)}</strong> txns</span>
                        <span><strong>${fmtNum(p.ttlRowCount)}</strong> TTL rows</span>
                    </div>
                    <div class="part-bar">
                        <div class="seg-app" style="width:${appPct}%"></div>
                        <div class="seg-flag" style="width:${flagPct}%"></div>
                        <div class="seg-blk" style="width:${blkPct}%"></div>
                    </div>
                </div>`;
        }).join("");
    }

    function renderCategoryBars(stats) {
        const agg = {};
        for (const row of (stats || [])) {
            agg[row.categoryCode] = (agg[row.categoryCode] || 0) + Number(row.totalAmountCents || 0);
        }
        const entries = Object.entries(agg).sort((a, b) => b[1] - a[1]);
        const max = Math.max(1, ...entries.map((e) => e[1]));
        const container = $("categoryBars");
        if (entries.length === 0) {
            container.innerHTML = `<div class="muted">No transactions recorded yet.</div>`;
            return;
        }
        container.innerHTML = entries.map(([cat, vol]) => `
            <div class="bar-row">
                <div class="bar-label">${escapeHtml(cat)}</div>
                <div class="bar-track"><div class="bar-fill" style="width:${Math.max(4, (vol / max) * 100)}%"></div></div>
                <div class="bar-val">${fmtUsd(vol)}</div>
            </div>
        `).join("");
    }

    function renderTransactions(txs) {
        $("txTableBody").innerHTML = (txs || []).slice(0, 40).map((t) => `
            <tr>
                <td class="mono">${escapeHtml(t.txId)}</td>
                <td class="mono">#${t.accountId} <span class="chip">P${t.partitionId}</span></td>
                <td>${escapeHtml(t.merchantName)} <span class="muted">(${escapeHtml(t.categoryCode)})</span></td>
                <td class="mono">${escapeHtml(t.countryCode)}</td>
                <td class="num">${fmtUsd(t.amountCents)}</td>
                <td><span class="badge badge-${escapeHtml(t.decision)}">${escapeHtml(t.decision)}</span></td>
                <td class="num">${t.riskScore}</td>
                <td class="mono muted">${escapeHtml(t.triggeredRules || "—")}</td>
            </tr>
        `).join("");
    }

    function renderAlerts(alerts) {
        const el = $("alertsList");
        if (!alerts || alerts.length === 0) {
            el.innerHTML = `<div class="muted">No fraud alerts triggered yet. Try a High-Value Crypto payment or Burst Attack!</div>`;
            return;
        }
        el.innerHTML = alerts.slice(0, 20).map((a) => `
            <div class="alert-item ${escapeHtml(a.severity)}">
                <div class="alert-top">
                    <span><span class="badge badge-${escapeHtml(a.severity)}">${escapeHtml(a.severity)}</span> <strong class="mono">${escapeHtml(a.ruleId)}</strong></span>
                    <span class="mono">${fmtUsd(a.amountCents)}</span>
                </div>
                <div class="alert-reason">Acct #${a.accountId} · ${escapeHtml(a.reason)}</div>
            </div>
        `).join("");
    }

    function renderAccounts(accounts) {
        $("accountsTableBody").innerHTML = (accounts || []).map((a) => `
            <tr>
                <td class="mono">#${a.accountId}</td>
                <td>${escapeHtml(a.holderName)}</td>
                <td><span class="chip">${escapeHtml(a.tier)}</span></td>
                <td class="mono">${escapeHtml(a.homeCountry)}</td>
                <td><span class="chip chip-cyan">PARTITION #${a.partitionId}</span></td>
                <td class="num"><strong>${fmtUsd(a.balanceCents)}</strong></td>
                <td><span class="badge badge-APPROVED">${escapeHtml(a.status)}</span></td>
                <td><button class="btn btn-sm" data-reset="${a.accountId}">Reset $50k</button></td>
            </tr>
        `).join("");

        document.querySelectorAll("[data-reset]").forEach((btn) => {
            btn.addEventListener("click", async () => {
                const accountId = Number(btn.dataset.reset);
                try {
                    await api("/api/accounts/reset", {
                        method: "POST",
                        body: JSON.stringify({ accountId, balanceCents: 5000000 })
                    });
                    showToast(`Account #${accountId} balance reset to $50,000.00.`);
                    await refresh();
                } catch (err) {
                    showToast(err.message, true);
                }
            });
        });
    }

    function renderRules(rules) {
        const container = $("rulesList");
        if (document.activeElement && container.contains(document.activeElement)) return;
        container.innerHTML = (rules || []).map((r) => `
            <div class="rule-card">
                <div class="rule-head">
                    <div class="rule-title">${escapeHtml(r.ruleName)} <span class="chip">${escapeHtml(r.ruleId)}</span> <span class="badge badge-${r.action === "BLOCK" ? "BLOCKED" : "FLAGGED"}">${escapeHtml(r.action)}</span></div>
                    <label class="switch" title="Toggle rule live">
                        <input type="checkbox" class="rule-toggle" data-rule="${escapeHtml(r.ruleId)}" ${r.enabled ? "checked" : ""} />
                        <span class="slider"></span>
                    </label>
                </div>
                <div class="rule-desc">${escapeHtml(r.description)}</div>
                <div class="rule-controls">
                    <span class="muted">Threshold:</span>
                    <input type="number" class="rule-threshold" data-rule="${escapeHtml(r.ruleId)}" value="${r.thresholdValue}" />
                    <button class="btn btn-sm rule-save" data-rule="${escapeHtml(r.ruleId)}">Apply Live</button>
                </div>
            </div>
        `).join("");
        container.querySelectorAll(".rule-toggle").forEach((chk) => {
            chk.addEventListener("change", () => saveRule(chk.dataset.rule));
        });
        container.querySelectorAll(".rule-save").forEach((btn) => {
            btn.addEventListener("click", () => saveRule(btn.dataset.rule));
        });
    }

    async function saveRule(ruleId) {
        const enabled = document.querySelector(`.rule-toggle[data-rule="${ruleId}"]`).checked;
        const thresholdValue = Number(document.querySelector(`.rule-threshold[data-rule="${ruleId}"]`).value);
        try {
            await api(`/api/rules/${encodeURIComponent(ruleId)}`, {
                method: "PUT",
                body: JSON.stringify({ enabled, thresholdValue })
            });
            showToast(`Rule ${ruleId} updated live (${enabled ? "ON" : "OFF"}, threshold=${thresholdValue}).`);
            await refresh();
        } catch (err) {
            showToast(err.message, true);
        }
    }

    function renderTtlRows(rows) {
        const body = $("ttlTableBody");
        if (!rows || rows.length === 0) {
            body.innerHTML = `<tr><td colspan="6" class="muted">No active TTL rows. Send a payment to populate the 120s sliding window!</td></tr>`;
            return;
        }
        body.innerHTML = rows.slice(0, 30).map((r) => `
            <tr>
                <td class="mono">${escapeHtml(r.eventId)}</td>
                <td class="mono">#${r.accountId}</td>
                <td><span class="chip">P${r.partitionId}</span></td>
                <td class="num">${fmtUsd(r.amountCents)}</td>
                <td class="mono">${escapeHtml(r.countryCode)}</td>
                <td class="num accent-amber">${r.expiresInSeconds}s</td>
            </tr>
        `).join("");
    }

    function renderExports(events) {
        const el = $("exportFeed");
        if (!events || events.length === 0) {
            el.innerHTML = `<div class="muted">No fraud events exported yet. Trigger a FLAGGED or BLOCKED payment!</div>`;
            return;
        }
        el.innerHTML = events.map((e) => `<div class="csv-line">${escapeHtml(e.csvLine)}</div>`).join("");
    }

    function populateSelects(accounts, categories) {
        const acctOpts = accounts.map((a) =>
            `<option value="${a.accountId}">#${a.accountId} — ${escapeHtml(a.holderName)} (${a.homeCountry}, P${a.partitionId})</option>`
        ).join("");
        $("payAccount").innerHTML = acctOpts;
        $("trFrom").innerHTML = acctOpts;
        $("trTo").innerHTML = acctOpts;
        if (accounts.length > 1) $("trTo").selectedIndex = 1;
        $("payCategory").innerHTML = categories.map((c) =>
            `<option value="${escapeHtml(c.categoryCode)}">${escapeHtml(c.categoryCode)} — ${escapeHtml(c.displayName)}${c.highRisk ? " ⚠" : ""}</option>`
        ).join("");
    }

    function updateTransferShardIndicator() {
        if (!latestOverview) return;
        const from = latestOverview.accounts.find((a) => a.accountId === Number($("trFrom").value));
        const to = latestOverview.accounts.find((a) => a.accountId === Number($("trTo").value));
        if (!from || !to) return;
        const cross = from.partitionId !== to.partitionId;
        $("transferShardIndicator").innerHTML = cross
            ? `P${from.partitionId} → P${to.partitionId} · <strong class="accent-cyan">CROSS-PARTITION ACID TRANSACTION</strong>`
            : `P${from.partitionId} → P${to.partitionId} · <strong class="accent-emerald">SAME PARTITION</strong> (zero cross-shard hop)`;
    }

    $("trFrom").addEventListener("change", updateTransferShardIndicator);
    $("trTo").addEventListener("change", updateTransferShardIndicator);

    // Presets
    document.querySelectorAll("[data-preset]").forEach((btn) => {
        btn.addEventListener("click", () => {
            const p = btn.dataset.preset;
            if (p === "normal") { $("payAmount").value = "12.50"; $("payMerchant").value = "Bean & Brew Cafe"; $("payCategory").value = "DINING"; $("payCountry").value = "US"; }
            else if (p === "highval") { $("payAmount").value = "3200.00"; $("payMerchant").value = "CoinSwift Exchange"; $("payCategory").value = "CRYPTO"; $("payCountry").value = "US"; }
            else if (p === "crossborder") { $("payAmount").value = "640.00"; $("payMerchant").value = "LuckySpin Gaming"; $("payCategory").value = "GAMBLING"; $("payCountry").value = "NG"; }
        });
    });

    // Payment submit
    $("paymentForm").addEventListener("submit", async (e) => {
        e.preventDefault();
        try {
            const res = await api("/api/payments", {
                method: "POST",
                body: JSON.stringify({
                    accountId: Number($("payAccount").value),
                    merchantName: $("payMerchant").value.trim(),
                    categoryCode: $("payCategory").value,
                    countryCode: $("payCountry").value,
                    amountCents: Math.round(Number($("payAmount").value) * 100)
                })
            });
            const box = $("paymentResult");
            box.classList.remove("hidden");
            box.innerHTML = `
                <div><strong>${escapeHtml(res.txId)}</strong> → <span class="badge badge-${escapeHtml(res.decision)}">${escapeHtml(res.decision)}</span> &nbsp;(${res.latencyMicros} µs · ${escapeHtml(res.procedureType)} · P${res.partitionId})</div>
                <div>Risk Score: <strong>${res.riskScore}</strong> · Rules: <strong>${escapeHtml(res.triggeredRules || "none")}</strong></div>
                <div>New Balance: <strong>${fmtUsd(res.newBalanceCents)}</strong> · 60s Window: <strong>${res.windowTxCount} txns / ${fmtUsd(res.windowSumCents)}</strong> · Exported: <strong>${res.exported ? "YES" : "NO"}</strong></div>
                ${res.reason ? `<div class="accent-amber">Reason: ${escapeHtml(res.reason)}</div>` : ""}
            `;
            showToast(`${res.decision}: ${res.txId} (${res.latencyMicros} µs)`);
            await refresh();
        } catch (err) { showToast(err.message, true); }
    });

    // Burst velocity attack
    $("btnBurstAttack").addEventListener("click", async () => {
        const accountId = Number($("payAccount").value);
        const results = [];
        try {
            for (let i = 1; i <= 6; i++) {
                results.push(await api("/api/payments", {
                    method: "POST",
                    body: JSON.stringify({ accountId, merchantName: `RapidPOS #${i}`, categoryCode: "RETAIL", countryCode: "US", amountCents: 4500 })
                }));
            }
            const box = $("paymentResult");
            box.classList.remove("hidden");
            box.innerHTML = `<strong>⚡ 6× Velocity Burst on Account #${accountId}:</strong><br/>` +
                results.map((r, i) => `#${i + 1} ${escapeHtml(r.txId)}: <span class="badge badge-${escapeHtml(r.decision)}">${escapeHtml(r.decision)}</span> (window=${r.windowTxCount}, score=${r.riskScore}, ${r.latencyMicros} µs)`).join("<br/>");
            showToast("Burst complete — events forwarded to Kafka & Webhook consumer!");
            await refresh();
        } catch (err) { showToast(err.message, true); }
    });

    // Transfer submit
    $("transferForm").addEventListener("submit", async (e) => {
        e.preventDefault();
        try {
            const res = await api("/api/transfers", {
                method: "POST",
                body: JSON.stringify({
                    fromAccountId: Number($("trFrom").value),
                    toAccountId: Number($("trTo").value),
                    amountCents: Math.round(Number($("trAmount").value) * 100)
                })
            });
            const box = $("transferResult");
            box.classList.remove("hidden");
            box.innerHTML = `
                <div><strong>${escapeHtml(res.txId)}</strong> → <span class="badge badge-APPROVED">COMMITTED</span> (${res.latencyMicros} µs · ${escapeHtml(res.procedureType)})</div>
                <div>From #${res.fromAccountId} (P${res.fromPartition}) new bal: <strong>${fmtUsd(res.fromNewBalanceCents)}</strong></div>
                <div>To #${res.toAccountId} (P${res.toPartition}) new bal: <strong>${fmtUsd(res.toNewBalanceCents)}</strong></div>
            `;
            showToast(`Atomic transfer ${fmtUsd(res.amountCents)} committed!`);
            await refresh();
        } catch (err) { showToast(err.message, true); }
    });

    // =========================================================================
    // KAFKA & WEBHOOK STREAMS
    // =========================================================================
    async function refreshStreams() {
        try {
            const s = await api("/api/streams");
            $("stKafkaMode").textContent = s.kafkaMode;
            $("stKafkaMode").className = "kpi-value small-val " + (s.kafkaLive ? "accent-emerald" : "accent-amber");
            $("stKafkaTopic").textContent = s.kafkaTopic;
            $("stKafkaProd").textContent = fmtNum(s.kafkaProduced);
            $("stKafkaCons").textContent = fmtNum(s.kafkaConsumed);
            $("stKafkaMsg").textContent = s.kafkaStatusMessage;
            $("stWhDelivered").textContent = fmtNum(s.webhookDelivered);
            $("stWhSent").textContent = fmtNum(s.webhookSent);
            $("stWhFailed").textContent = fmtNum(s.webhookFailed);
            $("stWhLat").textContent = (s.webhookAvgLatencyMs || 0).toFixed(1);
            $("stCsvIngested").textContent = fmtNum(s.csvExportLinesIngested);
            if (document.activeElement !== $("whUrlInput")) {
                $("whUrlInput").value = s.webhookUrl;
            }
            $("chkWhEnabled").checked = s.webhookEnabled;

            $("kafkaTableBody").innerHTML = (s.kafkaMessages || []).length === 0
                ? `<tr><td colspan="4" class="muted">No fraud events consumed yet. Click "Send Test Event" or run a risky payment!</td></tr>`
                : s.kafkaMessages.slice(0, 25).map((m) => `
                    <tr>
                        <td><span class="chip ${m.source === "KAFKA_LIVE" ? "chip-emerald" : "chip-amber"}">${escapeHtml(m.source)}</span></td>
                        <td class="mono">P${m.partition} @ ${m.offset}</td>
                        <td class="mono">${escapeHtml(m.key)}</td>
                        <td class="mono payload-trunc" title="${escapeHtml(m.value)}">${escapeHtml(m.value)}</td>
                    </tr>`).join("");

            $("whDeliveryBody").innerHTML = (s.webhookDeliveries || []).length === 0
                ? `<tr><td colspan="4" class="muted">No webhook deliveries yet.</td></tr>`
                : s.webhookDeliveries.slice(0, 20).map((d) => `
                    <tr>
                        <td class="mono">${escapeHtml(d.deliveryId)}</td>
                        <td><span class="badge ${d.ok ? "badge-APPROVED" : "badge-BLOCKED"}">${d.ok ? "HTTP " + d.httpStatus : "FAIL"}</span></td>
                        <td class="num">${d.latencyMs} ms</td>
                        <td class="mono payload-trunc" title="${escapeHtml(d.error || d.targetUrl)}">${escapeHtml(d.error || d.targetUrl)}</td>
                    </tr>`).join("");

            $("whInboxList").innerHTML = (s.webhookInbox || []).length === 0
                ? `<div class="muted">Built-in receiver is listening for signed POST events.</div>`
                : s.webhookInbox.slice(0, 15).map((item) => `
                    <div class="csv-line">
                        <span class="badge ${item.signatureValid ? "badge-APPROVED" : "badge-BLOCKED"}">${item.signatureValid ? "HMAC VALID" : "INVALID SIG"}</span>
                        &nbsp;${escapeHtml(item.body)}
                    </div>`).join("");
        } catch (err) {
            console.error("Streams error:", err);
        }
    }

    $("btnConnectKafka").addEventListener("click", async () => {
        try {
            await api("/api/streams/kafka/connect", { method: "POST" });
            showToast("Connected to live Apache Kafka!");
            await refreshStreams();
        } catch (err) { showToast(err.message, true); }
    });

    $("btnSendStreamTest").addEventListener("click", async () => {
        try {
            await api("/api/streams/test", { method: "POST" });
            showToast("Test fraud event dispatched to Kafka & Webhook!");
            setTimeout(refreshStreams, 350);
        } catch (err) { showToast(err.message, true); }
    });

    $("webhookConfigForm").addEventListener("submit", async (e) => {
        e.preventDefault();
        try {
            await api("/api/streams/webhook/config", {
                method: "POST",
                body: JSON.stringify({ url: $("whUrlInput").value.trim(), enabled: $("chkWhEnabled").checked })
            });
            showToast("Webhook target updated!");
            await refreshStreams();
        } catch (err) { showToast(err.message, true); }
    });

    $("chkWhEnabled").addEventListener("change", async () => {
        try {
            await api("/api/streams/webhook/config", {
                method: "POST",
                body: JSON.stringify({ url: $("whUrlInput").value.trim(), enabled: $("chkWhEnabled").checked })
            });
            showToast(`Webhooks ${$("chkWhEnabled").checked ? "enabled" : "paused"}.`);
        } catch (err) { showToast(err.message, true); }
    });

    // =========================================================================
    // CLUSTER & HA TOPOLOGY
    // =========================================================================
    async function refreshCluster() {
        try {
            const c = await api("/api/cluster");
            $("clModeChip").textContent = c.mode;
            $("clVersion").textContent = c.version;
            $("clEdition").textContent = c.edition;
            $("clHosts").textContent = c.hostCount;
            $("clSitesPerHost").textContent = c.sitesPerHost;
            $("clKfactor").textContent = `k=${c.kfactor}`;
            $("clPartitions").textContent = c.totalPartitions;
            $("clHaBadge").textContent = c.kfactor >= 1 ? "HA ENABLED" : "SINGLE NODE";
            $("clHaBadge").className = "kpi-value small-val " + (c.kfactor >= 1 ? "accent-emerald" : "accent-amber");
            $("clSummary").textContent = c.haSummary;

            $("clusterNodesGrid").innerHTML = (c.nodes || []).map((n) => `
                <div class="node-card">
                    <div class="part-head">
                        <span class="part-title">${escapeHtml(n.hostname)} (HOST #${n.hostId})</span>
                        <span class="badge badge-APPROVED">${escapeHtml(n.status)}</span>
                    </div>
                    <div class="node-meta">
                        IP: ${escapeHtml(n.ipAddress)}:${n.clientPort}<br/>
                        Build: ${escapeHtml(n.version)} · ${escapeHtml(n.edition)}<br/>
                        Execution sites: ${n.siteCount}
                    </div>
                </div>`).join("");
        } catch (err) {
            console.error("Cluster error:", err);
        }
    }

    $("btnRefreshCluster").addEventListener("click", refreshCluster);

    // =========================================================================
    // BENCHMARK LAB + CUSTOM SVG CHARTS
    // =========================================================================
    $("bmFraudPct").addEventListener("input", () => { $("bmFraudVal").textContent = $("bmFraudPct").value + "%"; });
    $("bmTransferPct").addEventListener("input", () => { $("bmTransferVal").textContent = $("bmTransferPct").value + "%"; });

    $("benchmarkForm").addEventListener("submit", async (e) => {
        e.preventDefault();
        const btn = $("btnRunBench");
        btn.disabled = true;
        btn.textContent = "Running...";
        try {
            const res = await api("/api/benchmark", {
                method: "POST",
                body: JSON.stringify({
                    count: Number($("bmCount").value),
                    concurrency: Number($("bmConcurrency").value),
                    includeFraudMix: Number($("bmFraudPct").value) > 0,
                    fraudPercent: Number($("bmFraudPct").value),
                    transferPercent: Number($("bmTransferPct").value),
                    targetTps: Number($("bmTargetTps").value) || 0
                })
            });
            renderBenchmarkResult(res);
            showToast(`Stress test done: ${Math.round(res.tps).toLocaleString()} TPS (${res.mode})`);
            await refreshBenchmarkHistory();
            await refresh();
        } catch (err) { showToast(err.message, true); }
        finally { btn.disabled = false; btn.textContent = "Run Stress Test"; }
    });

    function renderBenchmarkResult(res) {
        $("benchmarkResult").classList.remove("hidden");
        $("bmTps").textContent = Math.round(res.tps).toLocaleString("en-US");
        $("bmAvg").textContent = `${res.avgLatencyMs.toFixed(2)} ms`;
        $("bmElapsed").textContent = fmtNum(res.elapsedMs);
        $("bmPercentiles").textContent = `${res.p50LatencyMs.toFixed(2)} / ${res.p95LatencyMs.toFixed(2)} / ${res.p99LatencyMs.toFixed(2)} / ${res.maxLatencyMs.toFixed(2)}`;
        $("bmOutcomes").textContent = `${res.approved}✓  ${res.flagged}⚑  ${res.blocked}✕`;
        $("bmTransfers").textContent = fmtNum(res.transfers || 0);
        $("bmFailed").textContent = fmtNum(res.failed);

        renderTpsLineChart(res.throughputSeries || []);
        renderLatencyBarChart(res);
        renderDecisionDonut(res);

        const entries = Object.entries(res.partitionDistribution || {});
        const max = Math.max(1, ...entries.map(([, v]) => v));
        $("bmChart").innerHTML = `<div class="bars-list">` + entries.map(([pid, cnt]) => `
            <div class="bar-row">
                <div class="bar-label">PARTITION #${pid}</div>
                <div class="bar-track"><div class="bar-fill" style="width:${(cnt / max) * 100}%"></div></div>
                <div class="bar-val">${fmtNum(cnt)} txns</div>
            </div>`).join("") + `</div>`;
    }

    function renderTpsLineChart(series) {
        if (!series.length) return;
        const w = 460, h = 165, padL = 48, padR = 14, padT = 14, padB = 26;
        const maxTps = Math.max(1, ...series.map((p) => p.tps)) * 1.15;
        const xFor = (i) => padL + (series.length === 1 ? 0 : (i / (series.length - 1)) * (w - padL - padR));
        const yFor = (v) => padT + (1 - v / maxTps) * (h - padT - padB);
        const pts = series.map((p, i) => `${xFor(i).toFixed(1)},${yFor(p.tps).toFixed(1)}`).join(" ");
        const area = `${xFor(0).toFixed(1)},${h - padB} ${pts} ${xFor(series.length - 1).toFixed(1)},${h - padB}`;

        $("bmTpsChart").innerHTML = `
            <svg viewBox="0 0 ${w} ${h}">
                <defs>
                    <linearGradient id="tpsGrad" x1="0" y1="0" x2="0" y2="1">
                        <stop offset="0%" stop-color="#22d3ee" stop-opacity="0.45"/>
                        <stop offset="100%" stop-color="#22d3ee" stop-opacity="0.02"/>
                    </linearGradient>
                </defs>
                <line x1="${padL}" y1="${padT}" x2="${w - padR}" y2="${padT}" stroke="rgba(148,163,184,0.15)"/>
                <line x1="${padL}" y1="${(h - padB + padT) / 2}" x2="${w - padR}" y2="${(h - padB + padT) / 2}" stroke="rgba(148,163,184,0.15)"/>
                <line x1="${padL}" y1="${h - padB}" x2="${w - padR}" y2="${h - padB}" stroke="rgba(148,163,184,0.35)"/>
                <polygon points="${area}" fill="url(#tpsGrad)"/>
                <polyline points="${pts}" fill="none" stroke="#22d3ee" stroke-width="2.4" stroke-linejoin="round"/>
                ${series.map((p, i) => `<circle cx="${xFor(i).toFixed(1)}" cy="${yFor(p.tps).toFixed(1)}" r="3.2" fill="#10b981"><title>Bucket ${p.bucketIndex}: ${Math.round(p.tps)} TPS, avg ${p.avgLatencyMs.toFixed(2)} ms</title></circle>`).join("")}
                <text x="${padL - 6}" y="${padT + 4}" text-anchor="end" fill="#94a3b8" font-size="10">${Math.round(maxTps)}</text>
                <text x="${padL - 6}" y="${h - padB + 3}" text-anchor="end" fill="#94a3b8" font-size="10">0</text>
                <text x="${padL}" y="${h - 7}" fill="#94a3b8" font-size="10">0 ms</text>
                <text x="${w - padR}" y="${h - 7}" text-anchor="end" fill="#94a3b8" font-size="10">${series[series.length - 1].elapsedMs} ms</text>
            </svg>`;
    }

    function renderLatencyBarChart(res) {
        const items = [
            { label: "p50", val: res.p50LatencyMs, color: "#10b981" },
            { label: "p75", val: res.p75LatencyMs, color: "#22d3ee" },
            { label: "p90", val: res.p90LatencyMs, color: "#38bdf8" },
            { label: "p95", val: res.p95LatencyMs, color: "#f59e0b" },
            { label: "p99", val: res.p99LatencyMs, color: "#fb7185" },
            { label: "max", val: res.maxLatencyMs, color: "#f43f5e" }
        ];
        const w = 460, h = 165, padL = 30, padR = 14, padT = 22, padB = 26;
        const maxVal = Math.max(0.01, ...items.map((i) => i.val)) * 1.15;
        const bw = (w - padL - padR) / items.length;
        $("bmLatChart").innerHTML = `
            <svg viewBox="0 0 ${w} ${h}">
                <line x1="${padL}" y1="${h - padB}" x2="${w - padR}" y2="${h - padB}" stroke="rgba(148,163,184,0.35)"/>
                ${items.map((it, i) => {
                    const bh = Math.max(3, (it.val / maxVal) * (h - padT - padB));
                    const x = padL + i * bw + 8;
                    const y = h - padB - bh;
                    return `
                        <rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${(bw - 16).toFixed(1)}" height="${bh.toFixed(1)}" rx="5" fill="${it.color}" opacity="0.88"/>
                        <text x="${(x + (bw - 16) / 2).toFixed(1)}" y="${(y - 5).toFixed(1)}" text-anchor="middle" fill="#e2e8f0" font-size="10">${it.val.toFixed(2)}</text>
                        <text x="${(x + (bw - 16) / 2).toFixed(1)}" y="${h - 8}" text-anchor="middle" fill="#94a3b8" font-size="10">${it.label}</text>`;
                }).join("")}
            </svg>`;
    }

    function renderDecisionDonut(res) {
        const slices = [
            { label: "Approved", val: res.approved, color: "#10b981" },
            { label: "Flagged", val: res.flagged, color: "#f59e0b" },
            { label: "Blocked", val: res.blocked, color: "#f43f5e" },
            { label: "Declined", val: res.declined, color: "#94a3b8" }
        ].filter((s) => s.val > 0);
        const total = Math.max(1, slices.reduce((a, b) => a + b.val, 0));
        const r = 52, c = 2 * Math.PI * r;
        let offset = 0;
        const arcs = slices.map((s) => {
            const len = (s.val / total) * c;
            const seg = `<circle cx="70" cy="70" r="${r}" fill="none" stroke="${s.color}" stroke-width="18" stroke-dasharray="${len.toFixed(2)} ${c.toFixed(2)}" stroke-dashoffset="${(-offset).toFixed(2)}" transform="rotate(-90 70 70)"/>`;
            offset += len;
            return seg;
        }).join("");

        $("bmDonutChart").innerHTML = `
            <svg width="140" height="140" viewBox="0 0 140 140">
                ${arcs}
                <text x="70" y="68" text-anchor="middle" fill="#e2e8f0" font-size="16" font-weight="700">${fmtNum(res.succeeded)}</text>
                <text x="70" y="84" text-anchor="middle" fill="#94a3b8" font-size="10">txns</text>
            </svg>
            <div class="donut-legend">
                ${slices.map((s) => `<div class="legend-row"><span class="legend-dot" style="background:${s.color}"></span><span>${s.label}: <strong>${fmtNum(s.val)}</strong> (${((s.val / total) * 100).toFixed(1)}%)</span></div>`).join("")}
            </div>`;
    }

    async function refreshBenchmarkHistory() {
        try {
            const list = await api("/api/benchmarks/history");
            if (!list.length) {
                $("bmHistoryBars").innerHTML = `<div class="muted">Run a stress test above to start comparing throughput and tail latency across configurations.</div>`;
                $("bmHistoryBody").innerHTML = "";
                return;
            }
            const maxTps = Math.max(1, ...list.map((r) => r.tps));
            $("bmHistoryBars").innerHTML = list.slice(0, 8).map((r) => `
                <div class="bar-row">
                    <div class="bar-label">${escapeHtml(r.runId)} (${r.concurrency}w)</div>
                    <div class="bar-track"><div class="bar-fill" style="width:${Math.max(4, (r.tps / maxTps) * 100)}%"></div></div>
                    <div class="bar-val">${Math.round(r.tps).toLocaleString()} TPS</div>
                </div>`).join("");
            $("bmHistoryBody").innerHTML = list.map((r) => `
                <tr>
                    <td class="mono">${escapeHtml(r.runId)}</td>
                    <td><span class="chip ${r.mode === "VOLTDB_LIVE" ? "chip-emerald" : "chip-amber"}">${escapeHtml(r.mode)}</span></td>
                    <td class="num">${fmtNum(r.totalRequests)}</td>
                    <td class="num">${r.concurrency}</td>
                    <td class="num">${r.fraudPercent}% / ${r.transferPercent}%</td>
                    <td class="num accent-emerald"><strong>${Math.round(r.tps).toLocaleString()}</strong></td>
                    <td class="num">${r.avgLatencyMs.toFixed(2)}</td>
                    <td class="num">${r.p95LatencyMs.toFixed(2)}</td>
                    <td class="num">${r.p99LatencyMs.toFixed(2)}</td>
                </tr>`).join("");
        } catch (err) { console.error(err); }
    }

    // SQL Explorer
    document.querySelectorAll(".sql-chip").forEach((chip) => {
        chip.addEventListener("click", () => {
            $("sqlInput").value = chip.dataset.sql;
            $("sqlForm").dispatchEvent(new Event("submit"));
        });
    });

    $("sqlForm").addEventListener("submit", async (e) => {
        e.preventDefault();
        try {
            const res = await api("/api/sql", { method: "POST", body: JSON.stringify({ sql: $("sqlInput").value }) });
            if (!res.ok) {
                $("sqlMeta").textContent = "";
                $("sqlOutput").innerHTML = `<div class="result-box" style="color:#fda4af">${escapeHtml(res.error)}</div>`;
                return;
            }
            $("sqlMeta").textContent = `${res.rows.length} rows · ${res.elapsedMicros} µs · ${res.mode}`;
            if (!res.columns.length) {
                $("sqlOutput").innerHTML = `<div class="muted">No columns returned.</div>`;
                return;
            }
            $("sqlOutput").innerHTML = `<table><thead><tr>${res.columns.map((c) => `<th>${escapeHtml(c)}</th>`).join("")}</tr></thead><tbody>${
                res.rows.map((r) => `<tr>${r.map((v) => `<td class="mono">${escapeHtml(v)}</td>`).join("")}</tr>`).join("")
            }</tbody></table>`;
        } catch (err) { showToast(err.message, true); }
    });

    // Blueprint Artifacts
    async function loadArtifacts() {
        try {
            artifactsCache = await api("/api/artifacts");
            renderArtifact(activeArtifact);
        } catch (err) {
            $("artifactViewer").textContent = "Error loading artifacts: " + err.message;
        }
    }

    function renderArtifact(key) {
        activeArtifact = key;
        document.querySelectorAll("#artifactTabs .btn-chip").forEach((b) => b.classList.toggle("active", b.dataset.art === key));
        $("artifactViewer").textContent = (artifactsCache && artifactsCache[key]) || "// Not available";
    }

    document.querySelectorAll("#artifactTabs .btn-chip").forEach((btn) => {
        btn.addEventListener("click", () => renderArtifact(btn.dataset.art));
    });

    // Boot
    refresh();
    setupPolling();
})();

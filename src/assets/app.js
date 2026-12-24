(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const state = {
    status: null,
    lastStatus: null,
    preview: null,
    flowId: null,
    flowTimer: null,
    statusTimer: null,
    previewTimer: null,
    statusLoadedOnce: false,
    lastSyncRun: null,
    lastPreviewAt: 0,
    inputsDirty: false,
    scheduleDirty: false,
    engineDirty: false,
    dryBusy: false,
    twoWayBusy: false,
    libraryData: null,
    downUrlDirty: false,
    downEditing: false,
    scanBusy: false,
    recheckBusy: false,
    downBusy: false,
    nextBusy: false,
    uploadBusy: false,
    fixCoversBusy: false,
    dedupeBusy: false,
    autoBusy: false,
    traceEvents: [],
    traceLastId: 0,
    traceOpen: new Set(),
    traceLoading: false,
    traceLive: true,
    traceSeq: 0,
    activeTab: "dashboard",
    playlistBusy: false,
  };

  const esc = (value) => String(value == null ? "" : value)
    .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;").replace(/'/g, "&#39;");

  async function api(path, options = {}) {
    const opts = { credentials: "same-origin", cache: "no-store", headers: {}, ...options };
    if (opts.body !== undefined && typeof opts.body !== "string") {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(opts.body);
    }
    const res = await fetch(path, opts);
    let data = null;
    try { data = await res.json(); } catch (_) { data = null; }
    if (!res.ok) {
      const message = (data && data.error) || `Request failed (${res.status})`;
      const err = new Error(message);
      err.status = res.status;
      throw err;
    }
    return data;
  }

  function show(view) {
    for (const id of ["setup-view", "login-view", "app-view"]) {
      $(id).classList.toggle("hidden", id !== view);
    }
  }

  function showError(id, message) {
    const el = $(id);
    if (!message) { el.classList.add("hidden"); el.textContent = ""; return; }
    el.textContent = message;
    el.classList.remove("hidden");
  }

  function fmtTime(iso) {
    if (!iso) return "-";
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    return date.toLocaleString();
  }

  function fmtDuration(seconds) {
    const s = Math.max(0, Math.round(Number(seconds) || 0));
    if (s < 60) return `${s}s`;
    const m = Math.floor(s / 60);
    if (m < 60) return `${m} min`;
    const h = Math.floor(m / 60);
    const rm = m % 60;
    return rm ? `${h}h ${rm}m` : `${h}h`;
  }

  function updateScheduleSummary() {
    const el = $("set-schedule-summary");
    if (!el) return;
    const full = Number($("set-sync-interval").value);
    const pl = Number($("set-playlist-interval").value);
    const side = Number($("set-side-interval").value);
    const retry = Number($("set-pending-retry").value);
    const bits = [
      full > 0 ? `Full sync every ${fmtDuration(full)}` : "Full sync timer off",
      pl > 0 ? `playlists every ${fmtDuration(pl)}` : "playlist timer off",
      side > 0 ? `background pass every ${fmtDuration(side)}` : "background pass off",
      retry > 0 ? `pending upload retry after ${fmtDuration(retry)}` : "pending upload retry: 5 s or more",
    ];
    el.textContent = bits.join(" · ");
  }

  async function copyText(text, button) {
    try {
      if (navigator.clipboard && window.isSecureContext) {
        await navigator.clipboard.writeText(text);
      } else {
        const area = document.createElement("textarea");
        area.value = text;
        area.style.position = "fixed";
        area.style.opacity = "0";
        document.body.appendChild(area);
        area.select();
        document.execCommand("copy");
        document.body.removeChild(area);
      }
      if (button) {
        const old = button.textContent;
        button.textContent = "Copied";
        setTimeout(() => { button.textContent = old; }, 1200);
      }
    } catch (_) {
      if (button) {
        const old = button.textContent;
        button.textContent = "Copy failed";
        setTimeout(() => { button.textContent = old; }, 1500);
      }
    }
  }

  // -- Boot -----------------------------------------------------------------

  async function boot() {
    try {
      const session = await api("/api/session");
      if (session.needs_setup) { show("setup-view"); $("setup-token").focus(); return; }
      if (!session.authenticated) { show("login-view"); $("login-username").focus(); return; }
      await enterApp();
    } catch (err) {
      show("login-view");
      showError("login-error", err.message);
    }
  }

  async function enterApp() {
    show("app-view");
    showTab(state.activeTab || "dashboard");
    state.statusLoadedOnce = false;
    state.scheduleDirty = false;
    state.engineDirty = false;
    bindNeedsAttention();
    await refreshStatus();
    await refreshPreview();
    await refreshLibrary();
    await refreshTrace(true).catch(() => {});
    if (state.statusTimer) clearInterval(state.statusTimer);
    state.statusTimer = setInterval(() => { refreshStatus().catch(() => {}); }, 3000);
    if (state.previewTimer) clearInterval(state.previewTimer);
    state.previewTimer = setInterval(() => {
      if (document.visibilityState === "visible") refreshPreview().catch(() => {});
    }, 12000);
    if (state.libraryTimer) clearInterval(state.libraryTimer);
    state.libraryTimer = setInterval(() => {
      if (document.visibilityState === "visible" && !state.libraryLoading) refreshLibrary().catch(() => {});
    }, 15000);
    if (state.traceTimer) clearInterval(state.traceTimer);
    state.traceTimer = setInterval(() => {
      if (document.visibilityState === "visible" && state.traceLive && !state.traceLoading) refreshTrace(false).catch(() => {});
    }, 2000);
  }

  function stopTimers() {
    if (state.statusTimer) clearInterval(state.statusTimer);
    if (state.previewTimer) clearInterval(state.previewTimer);
    if (state.libraryTimer) clearInterval(state.libraryTimer);
    if (state.flowTimer) clearInterval(state.flowTimer);
    if (state.traceTimer) clearInterval(state.traceTimer);
    state.statusTimer = state.previewTimer = state.libraryTimer = state.flowTimer = state.traceTimer = null;
  }

  // -- Setup / login / logout ------------------------------------------------

  $("setup-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    showError("setup-error", "");
    const token = $("setup-token").value.trim();
    const username = $("setup-username").value.trim();
    const password = $("setup-password").value;
    const password2 = $("setup-password2").value;
    if (password.length < 8) { showError("setup-error", "Password must be at least 8 characters."); return; }
    if (password !== password2) { showError("setup-error", "Passwords do not match."); return; }
    try {
      await api("/api/setup", { method: "POST", body: { token, username, password } });
      await enterApp();
    } catch (err) {
      showError("setup-error", err.message);
    }
  });

  $("login-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    showError("login-error", "");
    try {
      await api("/api/login", {
        method: "POST",
        body: { username: $("login-username").value.trim(), password: $("login-password").value },
      });
      $("login-password").value = "";
      await enterApp();
    } catch (err) {
      showError("login-error", err.message);
    }
  });

  $("logout-btn").addEventListener("click", async () => {
    try { await api("/api/logout", { method: "POST" }); } catch (_) {}
    stopTimers();
    show("login-view");
  });

  // -- Status ---------------------------------------------------------------

  async function refreshStatus() {
    let data;
    try {
      data = await api("/api/status");
    } catch (err) {
      if (err.status === 401) {
        stopTimers();
        show("login-view");
      }
      throw err;
    }
    state.status = data;
    state.lastStatus = data;
    renderStatus(data);
  }

  function applySettingsFields(data) {
    const sync = data.sync || {};
    const set = data.settings || {};
    if (!state.scheduleDirty) {
      const scheduleFields = [
        ["set-sync-interval", set.sync_interval_seconds ?? sync.interval_seconds ?? 1800],
        ["set-playlist-interval", set.playlist_sync_interval_seconds ?? (data.playlists && data.playlists.interval_seconds) ?? 60],
        ["set-side-interval", set.side_sync_interval_seconds ?? 15],
        ["set-pending-retry", set.pending_upload_retry_seconds ?? 60],
      ];
      for (const [id, value] of scheduleFields) {
        const el = $(id);
        if (el && document.activeElement !== el) el.value = value;
      }
      const q = $("set-sync-quality");
      if (q && document.activeElement !== q) q.value = set.download_quality ?? sync.quality ?? "orig";
    }
    if (!state.engineDirty) {
      const engineFields = [
        ["set-download-workers", set.download_workers ?? sync.download_workers ?? 3],
        ["set-sync-workers", set.sync_workers ?? sync.sync_workers ?? 3],
        ["set-upload-timeout", set.upload_confirm_timeout_seconds ?? 240],
        ["set-upload-interval", set.upload_confirm_interval_seconds ?? 5],
        ["set-dwn-attempts", set.downtify_confirm_attempts ?? 10],
        ["set-dwn-delay", set.downtify_confirm_delay_ms ?? 1000],
        ["set-library-ttl", set.library_ttl_seconds ?? 120],
      ];
      for (const [id, value] of engineFields) {
        const el = $(id);
        if (el && document.activeElement !== el) el.value = value;
      }
    }
    updateScheduleSummary();
  }

  function renderStatus(data) {
    $("who").textContent = data.username + (data.auth_via_api_key ? " (API key)" : "");
    $("server-version").textContent = "Navi-Broadcast " + (data.server.version || "");
    const lib = data.library || {};
    $("stat-tracks").textContent = lib.tracks ?? "-";
    $("stat-albums").textContent = lib.albums ?? "-";
    $("stat-artists").textContent = lib.artists ?? "-";
    $("stat-playlists").textContent = lib.playlists ?? "-";
    $("stat-library-time").textContent = lib.updated_at ? fmtTime(lib.updated_at) : "never";

    const ib = data.ibroadcast || {};
    $("ib-disconnected").classList.toggle("hidden", ib.connected || !!state.flowId);
    $("ib-connecting").classList.toggle("hidden", !state.flowId);
    $("ib-connected").classList.toggle("hidden", !ib.connected);
    if (ib.client_id && !state.inputsDirty) {
      $("ib-client-id").value = ib.client_id;
    }
    if (ib.connected) {
      $("ib-user-line").textContent = ib.user_id ? `iBroadcast user ${ib.user_id}` : "Token saved";
      $("ib-expires").textContent = ib.token_expires_at ? fmtTime(ib.token_expires_at) : "-";
      $("ib-library-time").textContent = lib.updated_at ? fmtTime(lib.updated_at) : "not loaded yet";
      const libError = lib.last_error || "-";
      $("ib-library-error").textContent = libError;
    }

    // Subsonic card
    $("subsonic-url").textContent = window.location.origin;
    $("subsonic-user").textContent = (data.subsonic && data.subsonic.username) || data.username || "admin";

    // API key
    $("api-key").textContent = data.api_key || "(not generated)";

    // Sync settings + state
    const sync = data.sync || {};
    applySettingsFields(data);
    $("music-dir").textContent = sync.music_dir || "/music";
    $("data-dir").textContent = (data.server && data.server.data_dir) || "/data";
    const phase = $("sync-phase");
    phase.textContent = sync.running ? (sync.stopping ? "stopping" : (sync.phase || "running")) : "idle";
    const resultText = sync.last_result || "";
    phase.className = "badge" + (sync.running ? (sync.stopping ? " bad" : " warn") : (resultText.indexOf("failed") === 0 ? " bad" : (sync.last_error ? " bad" : (resultText === "stopped" ? " warn" : ""))));

    // Auto sync controls (Dashboard and Settings show the same state)
    renderAutoSyncControls(sync);
    const total = sync.total || 0;
    const processed = sync.processed || 0;
    const pct = sync.running && total > 0 ? Math.min(100, Math.round((processed / total) * 100)) : 0;
    $("sync-bar").style.width = (sync.running ? (total > 0 ? pct : 15) : 0) + "%";
    if (sync.running) {
      $("sync-summary").textContent = total > 0 ? `${processed}/${total} tracks` : "working…";
    } else {
      $("sync-summary").textContent = "";
    }
    const bits = [];
    if (sync.last_result) bits.push(`Last result: ${sync.last_result}`);
    if (sync.downloaded) bits.push(`${sync.downloaded} downloaded`);
    if (sync.skipped) bits.push(`${sync.skipped} skipped`);
    if (sync.failed) bits.push(`${sync.failed} failed`);
    if (sync.metadata_updated) bits.push(`${sync.metadata_updated} metadata updated`);
    if (sync.audio_replaced) bits.push(`${sync.audio_replaced} audio replaced`);
    if (sync.artwork_updated) bits.push(`${sync.artwork_updated} cover updated in iBroadcast`);
    if (sync.local_updated) bits.push(`${sync.local_updated} local file(s) updated from iBroadcast`);
    if (sync.update_failed) bits.push(`${sync.update_failed} change(s) failed`);
    if (sync.uploaded_to_ibroadcast) bits.push(`${sync.uploaded_to_ibroadcast} uploaded to iBroadcast`);
    if (sync.upload_failed) bits.push(`${sync.upload_failed} upload(s) failed`);
    if (sync.last_run) bits.push(fmtTime(sync.last_run));
    if (sync.last_error) bits.push(`Error: ${sync.last_error}`);
    $("sync-last").textContent = bits.length ? bits.join(" · ") : "No sync has run yet.";
    const logs = data.logs || [];
    const pre = $("sync-logs");
    const stick = pre.scrollTop + pre.clientHeight >= pre.scrollHeight - 30;
    pre.textContent = logs.length ? logs.join("\n") : "No log lines yet.";
    if (stick) pre.scrollTop = pre.scrollHeight;

    // What-if toggle + preview refresh when a sync finishes
    const dry = !!sync.dry_run;
    if (!state.dryBusy) $("dry-run-toggle").checked = dry;
    $("dry-run-note").textContent = dry
      ? "What-if mode is ON: Sync now only lists what it would download, which repair, tag or cover changes would go to iBroadcast, which iBroadcast edits would be applied to local files, and which new Downtify songs it would upload. Downtify stream requests and uploads are blocked, pending uploads are not retried automatically, and Downtify playlist syncs are previews that do not change iBroadcast. Turning it on also stops a sync that is already running."
      : "What-if mode is OFF: Sync now downloads new songs for real, sends repair, tag and cover changes and new Downtify uploads to iBroadcast, applies iBroadcast edits to mapped local files, and Downtify playlist syncs change iBroadcast playlists for real. The previews below do not change iBroadcast or local files in either mode.";
    // Repair/tag sync toggle
    const twoWay = sync.two_way_sync !== false;
    if (!state.twoWayBusy) $("two-way-toggle").checked = twoWay;
    $("two-way-note").textContent = twoWay
      ? "Repair & tag sync is ON: mapped local repairs, tag edits and cover changes are sent to iBroadcast when a sync runs, edits made in iBroadcast on mapped songs are applied to the local files, and new Downtify songs are uploaded. Pending uploads are retried automatically by the timer when download sync is on and What-if is off. What-if mode lists them without changing anything."
      : "Repair & tag sync is OFF: local repairs and tag edits stay local, iBroadcast edits are not applied to local files, and full sync does not upload new Downtify songs. Downloads from iBroadcast still continue; the Upload missing songs button still works and finishes pending uploads when pressed.";
    // Setup checklist and status view gating
    const { lockedHint } = setupProgress(data.setup);
    $("sync-now").disabled = !(data.setup && data.setup.ready_for_sync);
    $("sync-now").title = data.setup && data.setup.ready_for_sync ? "" : lockedHint;
    const readyNext = !!(data.setup && data.setup.ready_to_enable_download);
    $("sync-next").disabled = !readyNext || !!sync.running || state.nextBusy;
    $("sync-next").title = !readyNext
      ? lockedHint
      : (sync.running
        ? "Wait for the current sync to finish."
        : (dry
          ? "What-if is on. Turn it off to download the next song for real."
          : "Download and confirm only the next new iBroadcast song."));
    renderSetup(data.setup, data);
    if (state.lastSyncRun !== null && state.lastSyncRun !== sync.last_run && !sync.running) {
      refreshPreview().catch(() => {});
      refreshLibrary().catch(() => {});
    }
    renderParallel(data);
    renderJobs(data);
    renderPlaylists(data);
    state.lastSyncRun = sync.last_run || "";
  }

  // -- Tabs -----------------------------------------------------------------

  const TAB_IDS = ["dashboard", "library", "playlists", "activity", "settings"];

  function showTab(name) {
    const tab = TAB_IDS.includes(name) ? name : "dashboard";
    if (state.activeTab === "settings" && tab !== "settings") {
      state.scheduleDirty = false;
      state.engineDirty = false;
    }
    state.activeTab = tab;
    for (const id of TAB_IDS) {
      const panel = $("panel-" + id);
      if (panel) panel.classList.toggle("hidden", id !== tab);
    }
    document.querySelectorAll(".tab-btn").forEach((btn) => {
      const on = btn.dataset.tab === tab;
      btn.classList.toggle("active", on);
      btn.setAttribute("aria-selected", on ? "true" : "false");
    });
    if (tab === "settings" && state.lastStatus) applySettingsFields(state.lastStatus);
  }

  function renderAutoSyncControls(sync) {
    const autoPaused = !!sync.auto_paused;
    const autoActive = !!sync.auto_active;
    const interval = Number(sync.interval_seconds) || 0;
    let label;
    let badgeClass;
    if (autoPaused) {
      label = "Auto sync: PAUSED";
      badgeClass = "warn";
    } else if (interval === 0) {
      label = "Auto sync: OFF (interval 0)";
      badgeClass = "warn";
    } else if (autoActive) {
      label = "Auto sync: ON";
      badgeClass = "ok";
    } else {
      label = "Auto sync: waiting for setup";
      badgeClass = "";
    }
    let info = "";
    if (sync.running) {
      info = sync.stopping ? `Stopping: ${sync.phase || "working"}…` : `Sync running: ${sync.phase || "working"}…`;
    } else if (autoPaused) {
      info = "All automatic timers are off. Sync now and Sync playlists now still run.";
    } else if (interval === 0) {
      info = "The full sync interval is 0, so no scheduled full syncs run. Set one above 0 in Settings.";
    } else if (autoActive) {
      const next = sync.auto_next_run_seconds;
      info = (typeof next === "number" ? `Next run in ${fmtDuration(next)}. ` : "") + `Runs at container startup and every ${fmtDuration(interval)}.`;
    } else if (!sync.download_sync_enabled) {
      info = "Auto sync runs after the setup checklist is done and Enable download sync is on.";
    } else {
      info = "Auto sync starts when iBroadcast is connected and the checklist is done.";
    }
    const canStop = autoActive || !!sync.running || !!sync.stopping;
    for (const [badgeId, infoId, startId, stopId] of [
      ["auto-sync-badge", "auto-sync-info", "auto-sync-start", "auto-sync-stop"],
      ["settings-auto-badge", "settings-auto-info", "settings-auto-start", "settings-auto-stop"],
    ]) {
      const badge = $(badgeId);
      if (!badge) continue;
      badge.textContent = label;
      badge.className = "badge " + badgeClass;
      $(infoId).textContent = info;
      const start = $(startId);
      start.disabled = state.autoBusy || !autoPaused;
      start.title = autoPaused ? "Turn automatic sync on and start a sync now." : "Auto sync is already on. Use Sync now to run one sync.";
      const stop = $(stopId);
      stop.disabled = state.autoBusy || !canStop;
      stop.title = canStop ? "Pause automatic sync and stop a running sync after the current step." : "Automatic sync is already paused and no sync is running.";
    }
  }

  // -- Parallel work and playlist sync ---------------------------------------

  function renderParallel(data) {
    const sync = data.sync || {};
    const pl = data.playlists || {};
    const set = data.settings || {};
    const workers = Math.max(1, Number(set.download_workers ?? sync.download_workers) || 1);
    const syncWorkers = Math.max(1, Number(set.sync_workers ?? sync.sync_workers) || 1);
    const active = Math.max(0, Math.min(workers, Number(sync.active_downloads) || 0));
    const running = !!sync.running;
    const total = Number(sync.total) || 0;
    const processed = Number(sync.processed) || 0;
    const pending = Math.max(0, total - processed);
    const badge = $("parallel-badge");
    if (running) {
      badge.textContent = active > 0 ? `${active} downloading` : (pl.running ? "playlist sync" : "working");
      badge.className = "badge warn";
    } else if (pl.running) {
      badge.textContent = "playlist sync";
      badge.className = "badge warn";
    } else {
      badge.textContent = "idle";
      badge.className = "badge";
    }
    const chips = [
      ["Download workers", workers],
      ["Sync and upload workers", syncWorkers],
      ["Active downloads", running ? active : 0],
      ["Queue waiting", running ? pending : 0],
      ["Processed", `${processed}/${total}`],
      ["Downloaded", sync.downloaded ?? 0],
      ["Failed", sync.failed ?? 0],
      ["Playlist sync", pl.running ? "running" : (pl.auto ? "automatic" : "manual")],
    ];
    $("parallel-summary").innerHTML = chips.map(([label, value]) =>
      `<div class="plan-chip"><strong>${esc(value)}</strong><span>${esc(label)}</span></div>`).join("");
    const cells = [];
    for (let i = 0; i < workers; i += 1) {
      const busy = running && i < active;
      const label = busy ? "downloading" : (running ? "ready" : "idle");
      cells.push(`<div class="worker ${busy ? "active" : ""}">
        <span class="worker-dot"></span>
        <div><strong>Worker ${i + 1}</strong><span>${label}</span></div>
      </div>`);
    }
    $("parallel-workers").innerHTML = cells.join("");
    let note = "No download workers are busy. Sync now or the timer starts them.";
    if (running) {
      const pct = total > 0 ? Math.round((processed / total) * 100) : 0;
      note = `Phase: ${sync.phase || "working"}${total > 0 ? ` · ${pct}% of the queue done` : ""}. Every song is checked against the map before its download; Downtify confirmations are saved one at a time.`;
      if (pl.running) note += " Playlist sync is running beside the downloads.";
    } else if (pl.running) {
      note = "Playlist sync is running. Download workers are idle.";
    }
    $("parallel-note").textContent = note;
  }

  function renderJobs(data) {
    const jobs = data.jobs || {};
    const needs = jobs.needs_attention || [];
    const reasons = jobs.paused_reasons || [];
    const badge = $("jobs-badge");
    if (badge) {
      badge.textContent = needs.length ? `${needs.length} need attention` : "all clear";
      badge.className = "badge " + (needs.length ? "bad" : "ok");
    }
    const paused = $("jobs-paused");
    if (paused) {
      paused.textContent = reasons.length ? `Paused: ${reasons.join(" · ")}` : "Nothing is paused.";
    }
    const counts = $("jobs-counts");
    if (counts) {
      const byKind = jobs.by_kind || {};
      const chips = [];
      for (const [kind, states] of Object.entries(byKind)) {
        const parts = Object.entries(states || {}).map(([state, count]) => `${state} ${count}`);
        const total = parts.reduce((sum, part) => sum + Number(part.split(" ").pop() || 0), 0);
        if (total > 0) chips.push([kind, parts.join(", ")]);
      }
      counts.innerHTML = chips.length
        ? chips.map(([label, value]) => `<div class="plan-chip"><strong>${esc(value)}</strong><span>${esc(label)}</span></div>`).join("")
        : `<div class="plan-chip"><strong>0</strong><span>queued jobs</span></div>`;
    }
    const recent = $("jobs-recent");
    if (recent) {
      const rows = (jobs.recent || []).slice(0, 8);
      recent.innerHTML = rows.length
        ? rows.map((item) => {
          const bad = ["needs_attention", "retry_wait"].includes(item.state);
          const note = item.message || item.reason || "";
          return `<div class="row wrap gap" data-job-id="${esc(item.id)}">
            <div class="grow">
              <strong>${esc(item.item || `Job ${item.id}`)}</strong>
              <span class="muted small">${esc(item.kind || "")} · ${esc(item.state || "")} · attempts ${esc(item.attempts ?? 0)}</span>
              ${note ? `<div class="${bad ? "error" : "muted"} small">${esc(note)}</div>` : ""}
            </div>
          </div>`;
        }).join("")
        : `<p class="muted small">No jobs yet.</p>`;
    }
    const list = $("needs-attention-list");
    if (!list) return;
    if (!needs.length) {
      list.innerHTML = `<p class="muted small">Nothing needs attention. Failed work stays here until you retry or dismiss it.</p>`;
    } else {
      list.innerHTML = needs.map((item) => `
        <div class="row wrap gap" data-job-id="${esc(item.id)}">
          <div class="grow">
            <strong>${esc(item.item || item.dedupe_key || `Job ${item.id}`)}</strong>
            <span class="muted small">${esc(item.kind || "")} · ${esc(item.state || "")} · attempts ${esc(item.attempts ?? 0)}</span>
            <div class="error small">${esc(item.reason || "Needs attention")}</div>
          </div>
          <button type="button" class="btn tiny" data-job-action="retry" data-job-id="${esc(item.id)}">Retry</button>
          <button type="button" class="btn tiny danger" data-job-action="dismiss" data-job-id="${esc(item.id)}">Dismiss</button>
        </div>`).join("");
    }
  }

  function bindNeedsAttention() {
    const list = $("needs-attention-list");
    if (!list || list.dataset.bound) return;
    list.dataset.bound = "1";
    list.addEventListener("click", async (event) => {
      const button = event.target.closest("button[data-job-action]");
      if (!button) return;
      const id = button.dataset.jobId;
      const action = button.dataset.jobAction;
      button.disabled = true;
      try {
        await api(`/api/jobs/${id}/${action}`, { method: "POST" });
      } catch (err) {
        alert(err.message);
      }
      await refreshStatus().catch(() => {});
    });
  }

  function renderPlaylists(data) {
    const pl = data.playlists || {};
    const rep = pl.report || {};
    const badge = $("playlist-sync-badge");
    const result = pl.last_result || "";
    if (pl.running) {
      badge.textContent = "syncing";
      badge.className = "badge warn";
    } else if (result === "failed" || result === "completed with errors") {
      badge.textContent = result;
      badge.className = "badge bad";
    } else if (result === "dry-run") {
      badge.textContent = "what-if";
      badge.className = "badge warn";
    } else if (result === "completed") {
      badge.textContent = "in sync";
      badge.className = "badge ok";
    } else {
      badge.textContent = "not run yet";
      badge.className = "badge";
    }
    const interval = Number(pl.interval_seconds) || 0;
    $("playlist-interval-label").textContent = String(interval);
    const info = [];
    if (interval === 0) info.push("Automatic playlist sync is off (interval 0)");
    else if (pl.auto) info.push(`Automatic every ${fmtDuration(interval)}`);
    else info.push("Automatic sync starts when auto sync is on, both accounts are connected and What-if is off");
    if (pl.last_run) info.push(`Last run ${fmtTime(pl.last_run)}${pl.last_trigger ? ` (${pl.last_trigger})` : ""}`);
    if (pl.running) info.push("Running now…");
    $("playlist-sync-info").textContent = info.join(" · ");
    showError("playlist-sync-error", pl.last_error || "");
    const chips = [
      ["Downtify playlists", rep.downtify_playlists ?? 0],
      ["iBroadcast checked", rep.ib_playlists_checked ?? 0],
      ["iBroadcast created", rep.ib_created ?? 0],
      ["iBroadcast updated", rep.ib_updated ?? 0],
      ["Folder moves", rep.playlists_moved ?? 0],
      ["Downtify created", rep.dwn_created ?? 0],
      ["Downtify updated", rep.dwn_updated ?? 0],
      ["Tracks added", rep.tracks_added ?? 0],
      ["Tracks removed", rep.tracks_removed ?? 0],
      ["Unmapped skipped", rep.unmapped_skipped ?? 0],
      ["Unchanged", rep.unchanged ?? 0],
    ];
    $("playlist-sync-stats").innerHTML = chips.map(([label, value]) =>
      `<div class="plan-chip"><strong>${esc(value)}</strong><span>${esc(label)}</span></div>`).join("");
    const pairs = pl.pairs || [];
    $("playlist-pairs-count").textContent = `${pairs.length} linked`;
    $("playlist-pairs-list").innerHTML = pairs.length ? pairs.map((p) => {
      const err = p.last_error ? `<div class="item-sub error">${esc(p.last_error)}</div>` : "";
      return `<div class="item">
        <div class="item-main">
          <div class="item-title">${esc(p.ib_name || p.downtify_name)} <span class="muted small">← Downtify playlist “${esc(p.downtify_name)}”</span></div>
          <div class="item-sub">Owner: ${esc(p.owner || "-")} · iBroadcast playlist #${esc(p.ib_playlist_id || "-")} · ${esc(p.downtify_tracks ?? 0)} Downtify / ${esc(p.ib_tracks ?? 0)} iBroadcast track(s)${p.last_sync ? " · " + esc(fmtTime(p.last_sync)) : ""}</div>
          <div class="item-sub">${esc(p.last_action || "waiting for first sync")}${p.ib_folder_id ? " · folder #" + esc(p.ib_folder_id) : ""}</div>
          ${err}
        </div>
        <span class="item-tag ${p.last_error ? "warn" : "skip"}">${p.last_error ? "needs attention" : "linked"}</span>
      </div>`;
    }).join("") : `<div class="empty">No playlists are linked yet. Run Sync playlists now or wait for automatic sync.</div>`;
  }

  // -- Setup checklist -------------------------------------------------------

  function setupProgress(setup) {
    const steps = (setup && setup.steps) || [];
    const pendingIdx = steps.findIndex((s) => !s.done);
    const pendingLabel = pendingIdx >= 0 ? steps[pendingIdx].title : "";
    return {
      steps,
      pendingIdx,
      pendingLabel,
      lockedHint: pendingLabel ? `Locked. Next: ${pendingLabel}.` : "Locked until the setup checklist is done.",
    };
  }

  function renderSetup(setup, data) {
    if (!setup) return;
    const { steps, pendingIdx, lockedHint } = setupProgress(setup);
    $("checklist-steps").innerHTML = steps.map((s) => `
      <li class="check-step ${s.done ? "done" : ""}">
        <span class="mark">${s.done ? "✓" : "•"}</span>
        <div><div class="check-step-title">${esc(s.title)}</div><div class="check-step-detail muted small">${esc(s.detail)}</div></div>
      </li>`).join("");
    const next = setup.next_step;
    const badge = $("checklist-next");
    if (next === "done" || pendingIdx < 0) {
      badge.textContent = "All steps done";
      badge.className = "badge ok";
    } else {
      const idx = steps.findIndex((s) => s.id === next);
      badge.textContent = `Next: step ${(idx >= 0 ? idx : pendingIdx) + 1}`;
      badge.className = "badge warn";
    }
    const d = setup.downtify || {};
    if (d.url && !state.downUrlDirty && document.activeElement !== $("downtify-url") && !$("downtify-url").value) {
      $("downtify-url").value = d.url;
    }
    if (d.username && !state.downUrlDirty && document.activeElement !== $("downtify-username") && !$("downtify-username").value) {
      $("downtify-username").value = d.username;
    }
    if (!d.connected) state.downEditing = false;
    const editingDown = !!d.connected && state.downEditing;
    const downSetup = $("downtify-setup");
    if (downSetup) downSetup.classList.toggle("hidden", !!d.connected && !editingDown);
    $("downtify-update").classList.toggle("hidden", !d.connected || editingDown);
    $("downtify-disconnect").classList.toggle("hidden", !d.connected || editingDown);
    $("downtify-cancel").classList.toggle("hidden", !editingDown);
    $("downtify-submit").textContent = editingDown ? "Update credentials" : "Connect Downtify";
    let downStatus = "Not connected.";
    if (d.connected) {
      downStatus = `Connected to ${d.url}${d.username ? " as " + d.username : " (no login)"} · ${d.tracks} track(s) · ${d.linked} linked`;
      if (d.last_error) downStatus += ` · Last error: ${d.last_error}`;
    } else if (d.url) {
      downStatus = `Not connected. Saved URL: ${d.url}`;
    }
    $("downtify-status").textContent = downStatus;
    const fc = setup.folder_check;
    const fcEl = $("folder-check");
    if (fc) {
      fcEl.textContent = fc.detail || "";
      fcEl.className = fc.ok ? (fc.warning ? "warn-text small" : "muted small") : "error";
    } else {
      fcEl.textContent = "Music folder check: not run yet. Connect Downtify and run Scan & link.";
      fcEl.className = "muted small";
    }
    const both = !!(d.connected && data && data.ibroadcast && data.ibroadcast.connected);
    $("scan-link-btn").disabled = !both || state.scanBusy;
    $("scan-link-btn").title = both ? "" : lockedHint;
    const linked = both && !!setup.link;
    $("recheck-btn").disabled = !linked || state.recheckBusy;
    $("recheck-btn").title = linked ? "" : lockedHint;
    const uploadRunning = !!(data && data.sync && data.sync.running);
    const uploadDry = !!(data && data.sync && data.sync.dry_run);
    $("fix-covers-btn").disabled = !linked || state.fixCoversBusy || uploadRunning;
    $("fix-covers-btn").title = !linked
      ? lockedHint
      : (uploadRunning
        ? "Wait for the current sync to finish."
        : (uploadDry
          ? "What-if is on: this only counts songs missing cover art."
          : "Find Downtify songs with no cover art and add the iBroadcast cover."));
    for (const id of ["dedupe-preview-btn"]) {
      $(id).disabled = !linked || state.dedupeBusy || uploadRunning;
      $(id).title = !linked
        ? lockedHint
        : (uploadRunning
          ? "Wait for the current sync to finish."
          : "List duplicate Downtify files, Downtify's keep advice, and merged iBroadcast copies without changing anything.");
    }
    $("dedupe-run-btn").disabled = !linked || state.dedupeBusy || uploadRunning;
    $("dedupe-run-btn").title = !linked
      ? lockedHint
      : (uploadRunning
        ? "Wait for the current sync to finish."
        : (uploadDry
          ? "What-if is on: this only previews iBroadcast duplicate cleanup."
          : "Move iBroadcast playlists, trash extra iBroadcast copies and upload the file Downtify kept. Downtify files are not changed."));
    $("upload-missing-btn").disabled = !linked || state.uploadBusy || uploadRunning;
    $("upload-missing-btn").title = !linked
      ? lockedHint
      : (uploadRunning
        ? "Wait for the current sync to finish."
        : (uploadDry
          ? "What-if is on: this only previews the upload list."
          : "Upload Downtify songs that have no iBroadcast match yet."));
    const canEnable = !!setup.ready_to_enable_download;
    const enabled = !!setup.download_sync_enabled;
    const toggle = $("download-sync-toggle");
    if (!state.downBusy) toggle.checked = enabled;
    toggle.disabled = !enabled && !canEnable;
    if (enabled && setup.ready_for_sync) {
      $("download-sync-msg").textContent = "Download sync is ON. Sync now and the timer can download new iBroadcast songs.";
    } else if (enabled) {
      $("download-sync-msg").textContent = "Checklist is not complete. Run Scan & link, then Recheck. Sync is paused.";
    } else if (canEnable) {
      $("download-sync-msg").textContent = "Ready. Turn this on to allow downloads from iBroadcast.";
    } else {
      $("download-sync-msg").textContent = lockedHint;
    }
  }

  // -- Library status --------------------------------------------------------

  async function refreshLibrary() {
    if (!state.status) return;
    state.libraryLoading = true;
    try {
      const data = await api("/api/library/status");
      state.libraryData = data;
      renderLibrary();
    } catch (err) {
      if (err.status === 401) return;
    } finally {
      state.libraryLoading = false;
    }
  }

  function renderLibrary() {
    const data = state.libraryData;
    if (!data) return;
    const st = data.status || {};
    const sum = st.summary || {};
    const notes = st.notes || [];
    $("library-notes").innerHTML = notes.map((n) => `<div>${esc(n)}</div>`).join("");
    const chips = [
      ["Songs listed", sum.total ?? 0],
      ["In Downtify", sum.downtify_tracks ?? 0],
      ["In iBroadcast", sum.ibroadcast_tracks ?? 0],
      ["Linked in map", sum.linked ?? 0],
      ["Synced", sum.synced ?? 0],
      ["Changed locally", sum.changed ?? 0],
      ["Missing file", sum.missing_file ?? 0],
      ["In Downtify's slskd/ext folder (linked)", sum.downtify_storage ?? 0],
      ["Only in Downtify", sum.only_downtify ?? 0],
      ["Only in Downtify (shared / slskd-ext / no file)", `${sum.only_downtify_shared ?? 0} / ${sum.only_downtify_outside ?? 0} / ${sum.only_downtify_missing_file ?? 0}`],
      ["Only in iBroadcast", sum.only_ibroadcast ?? 0],
    ];
    if (sum.ibroadcast_missing) chips.push(["iBroadcast song gone", sum.ibroadcast_missing]);
    if (sum.incomplete) chips.push(["Incomplete folder (ignored)", sum.incomplete]);
    $("library-summary").innerHTML = chips.map(([label, value]) =>
      `<div class="plan-chip"><strong>${esc(value)}</strong><span>${esc(label)}</span></div>`).join("");
    const filter = $("library-filter").value;
    const q = $("library-search").value.trim().toLowerCase();
    const items = (st.items || []).filter((it) => {
      if (filter !== "all" && it.status !== filter) return false;
      if (!q) return true;
      return [it.title, it.artist, it.album, it.downtify_id, it.ibroadcast_id, it.file]
        .some((v) => String(v || "").toLowerCase().includes(q));
    });
    const shown = items.slice(0, 200);
    $("library-count").textContent = items.length
      ? `Showing ${shown.length} of ${items.length} song(s).` + (items.length > shown.length ? " Use search or the filter to narrow the list." : "")
      : "No songs match this view.";
    const tagClass = (status) => (status === "synced" || status === "downtify_storage" || status === "incomplete") ? "skip"
      : (status === "changed" || status === "missing_file" || status === "ibroadcast_missing") ? "warn" : "new";
    $("library-list").innerHTML = shown.length ? shown.map((it) => `
      <div class="item">
        <div class="item-main">
          <div class="item-title">${esc(it.title || "(no title)")} <span class="muted small">— ${esc(it.artist || "unknown artist")}${it.album ? " · " + esc(it.album) : ""}</span></div>
          <div class="item-sub">File: ${it.file ? `<code>${esc(it.file)}</code>` : "(no local file yet)"}</div>
          <div class="item-sub lib-ids">Downtify: ${esc(it.downtify_id || "-")} · iBroadcast: ${esc(it.ibroadcast_id || "-")}${it.downtify_file && it.downtify_file !== it.file ? " · Downtify file: " + esc(it.downtify_file) : ""}</div>
        </div>
        <span class="item-tag ${tagClass(it.status)}">${esc(it.status_text || it.status)}</span>
      </div>`).join("") : `<div class="empty">No songs to show yet.</div>`;
  }

  // -- iBroadcast OAuth device flow -------------------------------------------

  function stopFlowPolling() {
    if (state.flowTimer) clearInterval(state.flowTimer);
    state.flowTimer = null;
  }

  async function pollFlow() {
    if (!state.flowId) return;
    try {
      const data = await api(`/api/ibroadcast/device/status?flow_id=${encodeURIComponent(state.flowId)}`);
      if (data.state === "authorized") {
        stopFlowPolling();
        state.flowId = null;
        await refreshStatus();
        await refreshPreview();
        return;
      }
      if (data.state === "expired" || data.state === "error") {
        stopFlowPolling();
        $("ib-wait").textContent = (data.error || "The connection attempt ended.") + " Press \"Start again\".";
        $("ib-wait").className = "error";
        $("ib-cancel").textContent = "Start again";
        state.flowId = null;
        return;
      }
    } catch (err) {
      stopFlowPolling();
      state.flowId = null;
      await refreshStatus().catch(() => {});
      showError("ib-error", err.message);
    }
  }

  $("ib-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    showError("ib-error", "");
    const clientId = $("ib-client-id").value.trim();
    const clientSecret = $("ib-client-secret").value.trim();
    try {
      const data = await api("/api/ibroadcast/device/start", { method: "POST", body: { client_id: clientId, client_secret: clientSecret } });
      state.inputsDirty = false;
      state.flowId = data.flow_id;
      $("ib-user-code").textContent = data.user_code;
      const link = $("ib-verify-link");
      link.href = data.verification_uri_complete || data.verification_uri;
      link.textContent = "the iBroadcast approval page";
      $("ib-wait").textContent = `Waiting for approval… (open the link and approve the app)` + (data.expires_in ? ` Code expires in ${fmtDuration(data.expires_in)}.` : "");
      $("ib-wait").className = "muted";
      $("ib-cancel").textContent = "Cancel";
      await refreshStatus();
      stopFlowPolling();
      state.flowTimer = setInterval(() => { pollFlow(); }, Math.max(2000, (data.interval || 5) * 1000));
    } catch (err) {
      showError("ib-error", err.message);
    }
  });

  $("ib-cancel").addEventListener("click", async () => {
    stopFlowPolling();
    state.flowId = null;
    $("ib-wait").textContent = "Waiting for approval…";
    $("ib-wait").className = "muted";
    await refreshStatus().catch(() => {});
  });

  $("ib-disconnect").addEventListener("click", async () => {
    if (!confirm("Disconnect the iBroadcast account? Downloaded files and API keys stay as they are.")) return;
    try {
      await api("/api/ibroadcast/disconnect", { method: "POST" });
      await refreshStatus();
      await refreshPreview();
    } catch (err) {
      alert(err.message);
    }
  });

  // -- Settings, sync, API key -------------------------------------------------

  function flashMessage(id, text) {
    $(id).textContent = text;
    setTimeout(() => { if ($(id).textContent === text) $(id).textContent = ""; }, 3000);
  }

  for (const id of ["set-sync-interval", "set-playlist-interval", "set-side-interval", "set-pending-retry"]) {
    $(id).addEventListener("input", () => {
      state.scheduleDirty = true;
      updateScheduleSummary();
    });
  }
  $("set-sync-quality").addEventListener("change", () => { state.scheduleDirty = true; });

  $("schedule-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const body = {
      sync_interval_seconds: Number($("set-sync-interval").value),
      playlist_sync_interval_seconds: Number($("set-playlist-interval").value),
      side_sync_interval_seconds: Number($("set-side-interval").value),
      pending_upload_retry_seconds: Number($("set-pending-retry").value),
      download_quality: $("set-sync-quality").value,
    };
    try {
      await api("/api/settings", { method: "POST", body });
      state.scheduleDirty = false;
      flashMessage("schedule-msg", "Saved. The new timers apply now.");
      await refreshStatus();
    } catch (err) {
      $("schedule-msg").textContent = err.message;
    }
  });

  for (const id of ["set-download-workers", "set-sync-workers", "set-upload-timeout", "set-upload-interval", "set-dwn-attempts", "set-dwn-delay", "set-library-ttl"]) {
    $(id).addEventListener("input", () => { state.engineDirty = true; });
  }

  $("engine-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    const body = {
      download_workers: Number($("set-download-workers").value),
      sync_workers: Number($("set-sync-workers").value),
      upload_confirm_timeout_seconds: Number($("set-upload-timeout").value),
      upload_confirm_interval_seconds: Number($("set-upload-interval").value),
      downtify_confirm_attempts: Number($("set-dwn-attempts").value),
      downtify_confirm_delay_ms: Number($("set-dwn-delay").value),
      library_ttl_seconds: Number($("set-library-ttl").value),
    };
    try {
      await api("/api/settings", { method: "POST", body });
      state.engineDirty = false;
      flashMessage("engine-msg", "Saved.");
      await refreshStatus();
    } catch (err) {
      $("engine-msg").textContent = err.message;
    }
  });

  $("sync-now").addEventListener("click", async () => {
    try {
      await api("/api/sync/now", { method: "POST" });
      $("sync-msg").textContent = "Sync queued.";
      setTimeout(() => { if ($("sync-msg").textContent === "Sync queued.") $("sync-msg").textContent = ""; }, 2500);
      await refreshStatus();
    } catch (err) {
      $("sync-msg").textContent = err.message;
    }
  });

  async function startAutoSync(msgId) {
    if (state.autoBusy) return;
    state.autoBusy = true;
    $(msgId).textContent = "Starting auto sync…";
    try {
      const data = await api("/api/sync/start", { method: "POST" });
      $(msgId).textContent = data.message || "Auto sync started.";
    } catch (err) {
      $(msgId).textContent = err.message;
    } finally {
      state.autoBusy = false;
      await refreshStatus().catch(() => {});
      await refreshTrace(false).catch(() => {});
    }
  }

  async function stopAutoSync(msgId) {
    if (state.autoBusy) return;
    state.autoBusy = true;
    $(msgId).textContent = "Stopping…";
    try {
      const data = await api("/api/sync/stop", { method: "POST" });
      $(msgId).textContent = data.message || "Auto sync paused.";
    } catch (err) {
      $(msgId).textContent = err.message;
    } finally {
      state.autoBusy = false;
      await refreshStatus().catch(() => {});
      await refreshTrace(false).catch(() => {});
    }
  }

  $("auto-sync-start").addEventListener("click", () => { startAutoSync("auto-sync-msg"); });
  $("settings-auto-start").addEventListener("click", () => { startAutoSync("settings-auto-msg"); });
  $("auto-sync-stop").addEventListener("click", () => { stopAutoSync("auto-sync-msg"); });
  $("settings-auto-stop").addEventListener("click", () => { stopAutoSync("settings-auto-msg"); });

  $("sync-next").addEventListener("click", async () => {
    if (state.nextBusy) return;
    state.nextBusy = true;
    $("sync-next").disabled = true;
    $("next-song-msg").textContent = "Downloading and confirming the next song…";
    try {
      const data = await api("/api/sync/next", { method: "POST" });
      const r = data.report || {};
      if (r.result === "failed" || r.result === "completed with errors") {
        $("next-song-msg").textContent = "Failed: " + (r.error || r.message || r.result);
      } else {
        $("next-song-msg").textContent = r.message || r.result || "Done.";
      }
    } catch (err) {
      $("next-song-msg").textContent = err.message;
    } finally {
      state.nextBusy = false;
      await refreshStatus().catch(() => {});
      await refreshPreview().catch(() => {});
      await refreshLibrary().catch(() => {});
    }
  });

  $("rotate-key").addEventListener("click", async () => {
    if (!confirm("Rotate the API key? The old key stops working at once.")) return;
    try {
      const data = await api("/api/apikey/rotate", { method: "POST" });
      $("api-key").textContent = data.api_key;
      $("key-msg").textContent = "Key rotated. Copy the new key now.";
      await refreshStatus();
    } catch (err) {
      $("key-msg").textContent = err.message;
    }
  });

  document.addEventListener("click", (event) => {
    const button = event.target.closest(".copy");
    if (!button) return;
    const target = $(button.dataset.copy);
    if (target) copyText(target.textContent.trim(), button);
  });

  // -- What-if preview ---------------------------------------------------------

  $("dry-run-toggle").addEventListener("change", async (event) => {
    const wanted = event.target.checked;
    state.dryBusy = true;
    try {
      await api("/api/settings", { method: "POST", body: { dry_run: wanted } });
      state.dryBusy = false;
      await refreshStatus();
      await refreshPreview();
    } catch (err) {
      state.dryBusy = false;
      alert(err.message);
      await refreshStatus().catch(() => {});
    }
  });

  $("two-way-toggle").addEventListener("change", async (event) => {
    const wanted = event.target.checked;
    state.twoWayBusy = true;
    try {
      await api("/api/settings", { method: "POST", body: { two_way_sync: wanted } });
      state.twoWayBusy = false;
      await refreshStatus();
      await refreshPreview();
    } catch (err) {
      state.twoWayBusy = false;
      alert(err.message);
      await refreshStatus().catch(() => {});
    }
  });

  $("preview-refresh").addEventListener("click", () => { refreshPreview(true).catch(() => {}); });

  async function refreshPreview(force) {
    if (!state.status || !state.status.ibroadcast.connected) {
      renderPreview({
        dry_run: state.status ? state.status.sync.dry_run : false,
        connected: false,
        plan: { total: 0, to_download: 0, already_present: 0, duplicates_skipped: 0, incomplete_skipped: 0, items: [] },
        updates: { enabled: false, scanned: 0, unchanged: 0, missing: 0, items: [] },
        uploads: { enabled: false, only_downtify: 0, in_shared_folder: 0, from_downtify: 0, unavailable: 0, duplicates_skipped: 0, incomplete_skipped: 0, pending_merge_skipped: 0, items: [] },
        mirror_events: (state.status && state.status.mirror && state.status.mirror.events) || [],
      });
      return;
    }
    try {
      const data = await api(force ? "/api/preview?refresh=1" : "/api/preview");
      renderPreview(data);
    } catch (err) {
      if (err.status === 401) return;
    }
  }

  function renderPreview(data) {
    state.preview = data;
    const plan = data.plan || { items: [], total: 0, to_download: 0, already_present: 0, duplicates_skipped: 0, incomplete_skipped: 0 };
    const items = plan.items || [];
    const toDownload = items.filter((i) => i.action === "download");
    const skipped = items.filter((i) => i.action === "skip");
    const chips = [
      ["Total in iBroadcast", plan.total ?? 0],
      ["Would download", plan.to_download ?? toDownload.length],
      ["Already in folder", plan.already_present ?? skipped.length],
      ["In Downtify's own folder", plan.in_downtify_folder ?? 0],
      ["Duplicates skipped", plan.duplicates_skipped ?? 0],
      ["Incomplete folder skipped", plan.incomplete_skipped ?? 0],
    ];
    $("plan-summary").innerHTML = chips.map(([label, value]) =>
      `<div class="plan-chip"><strong>${esc(value)}</strong><span>${esc(label)}</span></div>`).join("");
    $("dup-count").textContent = `${plan.duplicates_skipped ?? 0} duplicate${(plan.duplicates_skipped ?? 0) === 1 ? "" : "s"}`;

    const dl = $("plan-download-list");
    if (!data.connected) {
      dl.innerHTML = `<div class="empty">Connect your iBroadcast account to preview downloads.</div>`;
    } else if (!toDownload.length) {
      dl.innerHTML = `<div class="empty">Nothing new to download. Everything in iBroadcast is already in the folder.</div>`;
    } else {
      dl.innerHTML = toDownload.slice(0, 400).map((item) => `
        <div class="item">
          <div class="item-main">
            <div class="item-title">${esc(item.artist)} — ${esc(item.title)}</div>
            <div class="item-sub">${esc(item.album)} · ${esc(item.target)}</div>
          </div>
          <span class="item-tag new">new</span>
        </div>`).join("") + (toDownload.length > 400 ? `<div class="empty">…and ${toDownload.length - 400} more</div>` : "");
    }

    const sk = $("plan-skip-list");
    if (!skipped.length) {
      sk.innerHTML = `<div class="empty">No songs are skipped yet.</div>`;
    } else {
      sk.innerHTML = skipped.slice(0, 400).map((item) => {
        const isDuplicate = item.reason === "duplicate_of_linked" || item.reason === "duplicate_of_downtify";
        const tag = item.reason === "already_in_folder" ? "in folder" : (item.reason === "in_downtify_folder" ? "Downtify folder" : (item.reason === "incomplete_folder" ? "incomplete folder" : (isDuplicate ? "duplicate" : "downloaded")));
        const sub = item.reason === "already_in_folder"
          ? `Matches existing file: ${item.matched_file || item.target}`
          : (item.reason === "in_downtify_folder"
            ? `Already in Downtify's slskd/ext folder: ${item.target}`
            : (item.reason === "incomplete_folder"
              ? `Ignored, path is in an incomplete folder: ${item.target}`
              : (isDuplicate
                ? `Already in Downtify: ${item.matched_file || item.target}`
                : `Already downloaded: ${item.target}`)));
        return `
        <div class="item">
          <div class="item-main">
            <div class="item-title">${esc(item.artist)} — ${esc(item.title)}</div>
            <div class="item-sub">${esc(sub)}</div>
          </div>
          <span class="item-tag skip">${esc(tag)}</span>
        </div>`;
      }).join("") + (skipped.length > 400 ? `<div class="empty">…and ${skipped.length - 400} more</div>` : "");
    }

    const updates = data.updates || { enabled: data.two_way_sync !== false, scanned: 0, items: [] };
    const updateItems = updates.items || [];
    $("update-count").textContent = `${updateItems.length} change${updateItems.length === 1 ? "" : "s"}`;
    const ul = $("update-list");
    if (!updates.enabled) {
      ul.innerHTML = `<div class="empty">Repair &amp; tag sync is off. Turn it on to send local repairs and tag edits to iBroadcast and apply iBroadcast edits to local files.</div>`;
    } else if (!updateItems.length) {
      ul.innerHTML = `<div class="empty">No repairs, tag changes or iBroadcast edits to sync. ${updates.scanned ? esc(updates.scanned) + " mapped song(s) checked." : "Songs get mapped when they are downloaded or matched to files already in the folder (a real sync registers new matches)."}</div>`;
    } else {
      ul.innerHTML = updateItems.slice(0, 200).map((item) => {
        const fromIb = item.direction === "from_ibroadcast" || item.action === "pull_metadata" || item.action === "pull_artwork";
        const pullHasTags = !!(item.fields && item.fields.length);
        let tag;
        if (fromIb) {
          tag = pullHasTags && item.artwork ? "tags + cover from iBroadcast" : (item.artwork ? "cover from iBroadcast" : "tags from iBroadcast");
        } else {
          tag = item.action === "replace_audio" ? "replace audio" : (item.action === "artwork" ? "cover" : (item.artwork ? "tags + cover" : "tags"));
        }
        const sub = item.action === "replace_audio"
          ? `${item.detail}${item.fields && item.fields.length ? " · tags: " + item.fields.join(", ") : ""} · ${item.relpath}`
          : `${item.detail} · ${item.relpath}`;
        return `
        <div class="item">
          <div class="item-main">
            <div class="item-title">${esc(item.artist)} — ${esc(item.title)}</div>
            <div class="item-sub">${esc(sub)}</div>
          </div>
          <span class="item-tag ${fromIb ? "skip" : "new"}">${esc(tag)}</span>
        </div>`;
      }).join("") + (updateItems.length > 200 ? `<div class="empty">…and ${updateItems.length - 200} more</div>` : "");
    }

    const uploads = data.uploads || { enabled: data.two_way_sync !== false, only_downtify: 0, duplicates_skipped: 0, incomplete_skipped: 0, pending_merge_skipped: 0, items: [] };
    const uploadItems = uploads.items || [];
    $("upload-count").textContent = `${uploadItems.length} upload${uploadItems.length === 1 ? "" : "s"}`;
    const upl = $("upload-list");
    if (!uploads.enabled) {
      upl.innerHTML = `<div class="empty">Repair &amp; tag sync is off, so full sync does not upload new Downtify songs. The Upload missing songs button in the checklist still uploads them when you press it.</div>`;
    } else if (!uploadItems.length) {
      upl.innerHTML = `<div class="empty">No new Downtify songs to upload.${uploads.duplicates_skipped ? " " + esc(uploads.duplicates_skipped) + " duplicate song(s) already in iBroadcast were skipped." : ""}${uploads.pending_merge_skipped ? " " + esc(uploads.pending_merge_skipped) + " duplicate copy(ies) wait for Downtify's duplicate merge and were skipped." : ""}${uploads.unavailable ? " " + esc(uploads.unavailable) + " Downtify song(s) have no readable file." : ""}${uploads.incomplete_skipped ? " " + esc(uploads.incomplete_skipped) + " Downtify song(s) in an incomplete folder were skipped." : ""}</div>`;
    } else {
      upl.innerHTML = uploadItems.slice(0, 200).map((item) => {
        const src = item.source === "downtify" ? "from Downtify's slskd/ext folder" : "from the shared music folder";
        return `
        <div class="item">
          <div class="item-main">
            <div class="item-title">${esc(item.artist)} — ${esc(item.title)}</div>
            <div class="item-sub">${esc(item.file)} · ${esc(src)}</div>
          </div>
          <span class="item-tag new">new</span>
        </div>`;
      }).join("") + (uploads.duplicates_skipped ? `<div class="empty">${esc(uploads.duplicates_skipped)} duplicate song(s) already in iBroadcast were skipped.</div>` : "") + (uploads.pending_merge_skipped ? `<div class="empty">${esc(uploads.pending_merge_skipped)} duplicate copy(ies) wait for Downtify's duplicate merge and were skipped; only the copy Downtify recommends keeping is uploaded.</div>` : "") + (uploads.incomplete_skipped ? `<div class="empty">${esc(uploads.incomplete_skipped)} Downtify song(s) in an incomplete folder were skipped.</div>` : "") + (uploadItems.length > 200 ? `<div class="empty">…and ${uploadItems.length - 200} more</div>` : "");
    }

    const ml = $("mirror-list");
    const events = data.mirror_events || [];
    if (!events.length) {
      ml.innerHTML = `<div class="empty">No playlist sync events yet. Playlist sync and Downtify's Navidrome playlist mirror appear here in both directions.</div>`;
    } else {
      ml.innerHTML = events.map((event) => {
        const detail = (event.detail && typeof event.detail === "object" && !Array.isArray(event.detail)) ? event.detail : {};
        const details = Array.isArray(event.detail) ? event.detail : (detail.added || []);
        const tracks = (details || []).slice(0, 8).map((t) => `${t.artist ? t.artist + " — " : ""}${t.title || t.id}`).join(", ");
        const more = (details || []).length > 8 ? ` …+${details.length - 8} more` : "";
        const tagClass = event.dry_run ? "skip" : "new";
        const tagText = event.dry_run ? "what-if" : "live";
        const isFolder = detail.kind === "folder" || event.action === "folder_created" || event.action === "would_create_folder";
        const actionMap = {
          folder_created: "created folder",
          would_create_folder: "would create folder",
          playlist_created: "created iBroadcast playlist",
          would_create_playlist: "would create iBroadcast playlist",
          playlist_updated: "updated iBroadcast playlist",
          would_update_playlist: "would update iBroadcast playlist",
          downtify_playlist_created: "created Downtify playlist",
          would_create_downtify: "would create Downtify playlist",
          downtify_playlist_updated: "updated Downtify playlist (or likes)",
          would_update_downtify: "would update Downtify playlist (or likes)",
        };
        const actionText = actionMap[event.action] || event.action.replace(/_/g, " ");
        const side = detail.source === "ibroadcast" ? "iBroadcast → Downtify" : detail.source === "downtify" ? "Downtify → iBroadcast" : "";
        const folderNote = detail.folder ? ` · folder “${esc(detail.folder)}”` : "";
        return `
        <div class="item">
          <div class="item-main">
            <div class="item-title">${esc(actionText)} “${esc(event.playlist_name || "(unnamed)")}”${isFolder ? "" : folderNote}</div>
            <div class="item-sub">${isFolder ? "iBroadcast playlist folder" : (side ? esc(side) + " · " : "") + esc(event.track_count) + " track(s) · " + esc(event.matched) + " matched · " + esc(event.unmatched) + " unmatched" + (tracks ? " · " + esc(tracks + more) : "")}</div>
            <div class="item-sub">${esc(fmtTime(event.ts))} · ${isFolder ? "folder" : "playlist"} id ${esc(event.playlist_id || "-")}</div>
          </div>
          <span class="item-tag ${tagClass}">${tagText}</span>
        </div>`;
      }).join("");
    }
  }

  // -- Activity & reasoning trace ---------------------------------------------

  function fmtClock(iso) {
    if (!iso) return "";
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return iso;
    return date.toLocaleTimeString([], { hour12: false });
  }

  async function refreshTrace(reset) {
    if (!state.status) return;
    const kind = $("trace-kind").value;
    const q = $("trace-search").value.trim();
    if (reset) {
      state.traceEvents = [];
      state.traceLastId = 0;
      state.traceOpen.clear();
    }
    const buildUrl = (sinceId) => {
      let url = "/api/trace?limit=250";
      if (kind) url += "&kind=" + encodeURIComponent(kind);
      if (q) url += "&q=" + encodeURIComponent(q);
      if (sinceId > 0) url += "&since_id=" + sinceId;
      return url;
    };
    const seq = ++state.traceSeq;
    state.traceLoading = true;
    try {
      let data = await api(buildUrl(reset ? 0 : state.traceLastId));
      if (seq !== state.traceSeq) return;
      const append = (events) => {
        const known = new Set(state.traceEvents.map((ev) => ev.id));
        for (const ev of events || []) {
          if (!known.has(ev.id)) state.traceEvents.push(ev);
        }
      };
      if (reset) state.traceEvents = (data.events || []).slice();
      else append(data.events);
      if (typeof data.last_id === "number") state.traceLastId = data.last_id;
      let guard = 0;
      while (!reset && data.has_more && guard < 5) {
        guard += 1;
        data = await api(buildUrl(state.traceLastId));
        if (seq !== state.traceSeq) return;
        append(data.events);
        if (typeof data.last_id === "number") state.traceLastId = data.last_id;
      }
      if (state.traceEvents.length > 600) state.traceEvents = state.traceEvents.slice(-600);
      renderTrace(data);
    } catch (err) {
      if (err.status === 401) return;
    } finally {
      if (seq === state.traceSeq) state.traceLoading = false;
    }
  }

  function renderTrace(meta) {
    const list = $("trace-list");
    const events = state.traceEvents;
    const info = [];
    info.push(`${events.length} event${events.length === 1 ? "" : "s"} shown`);
    if (meta && meta.run && meta.run.id) {
      info.push(`last run #${meta.run.id}${meta.run.job ? " (" + meta.run.job + ")" : ""}`);
    }
    if (meta) info.push(`${meta.stored ?? 0} of ${meta.capacity ?? 0} kept in memory`);
    info.push("API: GET /api/trace · refreshes every 2 s while Live is on");
    $("trace-info").textContent = info.join(" · ");
    if (!events.length) {
      list.innerHTML = `<div class="empty">No trace events yet. Run Scan &amp; link, Sync now, or wait for a sync; matching searches and decisions appear here.</div>`;
      return;
    }
    const stick = list.scrollTop + list.clientHeight >= list.scrollHeight - 40;
    list.innerHTML = events.map((ev) => {
      const open = state.traceOpen.has(ev.id);
      const raw = open ? esc(JSON.stringify(ev.data == null ? {} : ev.data, null, 2)) : "";
      const kind = String(ev.kind || "event");
      return `
        <div class="item trace-item">
          <div class="item-main">
            <div class="item-title"><span class="trace-time">${esc(fmtClock(ev.ts))}</span><span class="item-tag trace-kind ${esc(kind)}">${esc(kind)}</span><span>${esc(ev.summary)}</span></div>
            ${ev.reason ? `<div class="item-sub trace-reason">Why: ${esc(ev.reason)}</div>` : ""}
            <details class="trace-details" data-trace-id="${esc(ev.id)}"${open ? " open" : ""}>
              <summary>Raw data · run ${esc(ev.run_id)} · event ${esc(ev.id)}</summary>
              <pre class="trace-raw">${raw}</pre>
            </details>
          </div>
        </div>`;
    }).join("");
    list.querySelectorAll("details.trace-details").forEach((details) => {
      details.addEventListener("toggle", () => {
        const id = Number(details.dataset.traceId);
        const ev = state.traceEvents.find((e) => e.id === id);
        if (details.open) {
          state.traceOpen.add(id);
          const pre = details.querySelector("pre");
          if (pre && !pre.textContent) pre.textContent = JSON.stringify(ev && ev.data != null ? ev.data : {}, null, 2);
        } else {
          state.traceOpen.delete(id);
        }
      });
    });
    if (stick) list.scrollTop = list.scrollHeight;
  }

  $("trace-kind").addEventListener("change", () => { refreshTrace(true).catch(() => {}); });
  let traceSearchTimer = null;
  $("trace-search").addEventListener("input", () => {
    clearTimeout(traceSearchTimer);
    traceSearchTimer = setTimeout(() => { refreshTrace(true).catch(() => {}); }, 250);
  });
  $("trace-live-toggle").addEventListener("change", (event) => {
    state.traceLive = event.target.checked;
    if (state.traceLive) refreshTrace(false).catch(() => {});
  });
  $("trace-clear").addEventListener("click", async () => {
    try {
      await api("/api/trace/clear", { method: "POST" });
      await refreshTrace(true);
    } catch (err) {
      $("trace-info").textContent = err.message;
    }
  });

  // -- Downtify connect, scan/link, recheck, download switch -------------------

  for (const id of ["downtify-url", "downtify-username"]) {
    $(id).addEventListener("input", () => { state.downUrlDirty = true; });
  }

  function resetDowntifyFields() {
    $("downtify-password").value = "";
    $("downtify-token").value = "";
    state.downUrlDirty = false;
    const d = (state.status && state.status.setup && state.status.setup.downtify) || {};
    $("downtify-url").value = d.url || "";
    $("downtify-username").value = d.username || "";
  }

  $("downtify-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    showError("downtify-error", "");
    const d = (state.status && state.status.setup && state.status.setup.downtify) || {};
    const updating = !!d.connected && state.downEditing;
    const body = {
      url: $("downtify-url").value.trim(),
      username: $("downtify-username").value.trim(),
      password: $("downtify-password").value,
      token: $("downtify-token").value.trim(),
    };
    try {
      const data = await api(updating ? "/api/downtify/update" : "/api/downtify/connect", { method: "POST", body });
      $("downtify-password").value = "";
      $("downtify-token").value = "";
      state.downUrlDirty = false;
      if (updating) {
        state.downEditing = false;
        $("scan-link-msg").textContent = `Downtify credentials updated: ${data.tracks} track(s) in its library. Track IDs were kept.`;
      } else {
        $("scan-link-msg").textContent = `Downtify library read: ${data.tracks} track(s).`;
      }
      await refreshStatus();
      await refreshLibrary();
      await refreshPreview();
    } catch (err) {
      showError("downtify-error", err.message);
    }
  });

  $("downtify-update").addEventListener("click", () => {
    state.downEditing = true;
    showError("downtify-error", "");
    if (state.status) renderSetup(state.status.setup, state.status);
    $("downtify-setup").scrollIntoView({ block: "nearest" });
    $("downtify-password").focus();
  });

  $("downtify-cancel").addEventListener("click", () => {
    state.downEditing = false;
    resetDowntifyFields();
    showError("downtify-error", "");
    if (state.status) renderSetup(state.status.setup, state.status);
  });

  $("downtify-disconnect").addEventListener("click", async () => {
    if (!confirm("Disconnect Downtify? Track IDs are removed from the map and the checklist starts over.")) return;
    try {
      await api("/api/downtify/disconnect", { method: "POST" });
      state.downUrlDirty = false;
      state.downEditing = false;
      $("scan-link-msg").textContent = "";
      $("recheck-msg").textContent = "";
      await refreshStatus();
      await refreshLibrary();
    } catch (err) {
      showError("downtify-error", err.message);
    }
  });

  $("scan-link-btn").addEventListener("click", async () => {
    state.scanBusy = true;
    $("scan-link-btn").disabled = true;
    $("scan-link-msg").textContent = "Scanning both libraries and linking the map…";
    try {
      const data = await api("/api/library/scan-link", { method: "POST" });
      const r = data.report || {};
      $("scan-link-msg").textContent = data.queued
        ? `Scan & link queued as job #${data.job_id}. It runs when the coordinator is idle.`
        : `Linked ${r.linked} of ${r.downtify_tracks} Downtify track(s) (${r.new_links} new). ${r.only_downtify} only in Downtify. ${r.moved} moved file(s).`;
      $("recheck-msg").textContent = "Now run the sync check (step 4).";
      state.scanBusy = false;
      await refreshStatus();
      await refreshLibrary();
      await refreshPreview();
    } catch (err) {
      state.scanBusy = false;
      $("scan-link-msg").textContent = err.message;
      await refreshStatus().catch(() => {});
    }
  });

  $("recheck-btn").addEventListener("click", async () => {
    state.recheckBusy = true;
    $("recheck-btn").disabled = true;
    $("recheck-msg").textContent = "Checking both libraries…";
    try {
      const data = await api("/api/library/recheck", { method: "POST" });
      const r = data.report || {};
      $("recheck-msg").textContent = data.queued
        ? `Recheck queued as job #${data.job_id}. It runs when the coordinator is idle.`
        : `Checked: ${r.downtify_tracks} in Downtify, ${r.ibroadcast_tracks} in iBroadcast, ${r.linked} linked, ${r.synced} synced, ${r.downtify_storage} in Downtify's slskd/ext folder (not shared), ${r.only_downtify} only in Downtify.`;
      state.recheckBusy = false;
      await refreshStatus();
      await refreshLibrary();
    } catch (err) {
      state.recheckBusy = false;
      $("recheck-msg").textContent = err.message;
      await refreshStatus().catch(() => {});
    }
  });

  $("download-sync-toggle").addEventListener("change", async (event) => {
    const wanted = event.target.checked;
    state.downBusy = true;
    try {
      await api("/api/settings", { method: "POST", body: { download_sync_enabled: wanted } });
      state.downBusy = false;
      await refreshStatus();
      await refreshLibrary();
    } catch (err) {
      state.downBusy = false;
      alert(err.message);
      await refreshStatus().catch(() => {});
    }
  });

  document.querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => showTab(btn.dataset.tab));
  });

  $("playlists-sync-btn").addEventListener("click", async () => {
    if (state.playlistBusy) return;
    state.playlistBusy = true;
    const btn = $("playlists-sync-btn");
    btn.disabled = true;
    $("playlists-sync-msg").textContent = "Syncing playlists between Downtify and iBroadcast…";
    try {
      const data = await api("/api/playlists/sync", { method: "POST" });
      const r = data.report || {};
      const dry = !!data.dry_run;
      let msg = dry
        ? `What-if preview: iBroadcast ${r.ib_created ?? 0} to create / ${r.ib_updated ?? 0} to update / ${r.playlists_moved ?? 0} to move, Downtify ${r.dwn_created ?? 0} to create / ${r.dwn_updated ?? 0} to update, ${r.tracks_added ?? 0} track(s) to add, ${r.tracks_removed ?? 0} to remove, ${r.unmapped_skipped ?? 0} unmapped skipped.`
        : `Done: iBroadcast ${r.ib_created ?? 0} created / ${r.ib_updated ?? 0} updated / ${r.playlists_moved ?? 0} moved, Downtify ${r.dwn_created ?? 0} created / ${r.dwn_updated ?? 0} updated, ${r.tracks_added ?? 0} track(s) added / ${r.tracks_removed ?? 0} removed, ${r.unmapped_skipped ?? 0} unmapped skipped.`;
      if (r.errors && r.errors.length) msg += ` ${r.errors.length} error(s): ${r.errors[0]}`;
      $("playlists-sync-msg").textContent = msg;
      await refreshStatus();
      await refreshPreview().catch(() => {});
      await refreshLibrary().catch(() => {});
    } catch (err) {
      $("playlists-sync-msg").textContent = err.message;
    } finally {
      state.playlistBusy = false;
      btn.disabled = false;
    }
  });

  $("mirror-folders-btn").addEventListener("click", async () => {
    const btn = $("mirror-folders-btn");
    btn.disabled = true;
    $("mirror-msg").textContent = "Syncing playlist folders…";
    try {
      const data = await api("/api/mirror/folders", { method: "POST" });
      const r = data.report || {};
      const dry = !!data.dry_run;
      let msg = dry
        ? `What-if preview: ${r.users ?? 0} Downtify user(s), ${r.folders_created ?? 0} folder(s) to create, ${r.playlists_filed ?? 0} playlist(s) to file, ${r.playlists_moved ?? 0} to move.`
        : `Done: ${r.users ?? 0} Downtify user(s), ${r.folders_created ?? 0} folder(s) created, ${r.playlists_filed ?? 0} playlist(s) filed, ${r.playlists_moved ?? 0} moved.`;
      if (r.errors && r.errors.length) msg += ` ${r.errors.length} error(s): ${r.errors[0]}`;
      $("mirror-msg").textContent = msg;
      await refreshStatus();
      await refreshPreview();
    } catch (err) {
      $("mirror-msg").textContent = err.message;
    } finally {
      btn.disabled = false;
    }
  });

  $("upload-missing-btn").addEventListener("click", async () => {
    if (state.uploadBusy) return;
    state.uploadBusy = true;
    $("upload-missing-btn").disabled = true;
    $("upload-missing-msg").textContent = "Uploading missing songs to iBroadcast… The log shows each song and any wait for iBroadcast to list it.";
    try {
      const data = await api("/api/library/upload-missing", { method: "POST" });
      const r = data.report || {};
      let msg = r.message || r.result || "Done.";
      if (data.queued) msg = `Queued as job #${data.job_id}. ${msg}`;
      if (r.errors && r.errors.length) msg += ` First error: ${r.errors[0]}`;
      $("upload-missing-msg").textContent = msg;
    } catch (err) {
      $("upload-missing-msg").textContent = err.message;
    } finally {
      state.uploadBusy = false;
      await refreshStatus().catch(() => {});
      await refreshPreview().catch(() => {});
      await refreshLibrary().catch(() => {});
    }
  });

  $("fix-covers-btn").addEventListener("click", async () => {
    if (state.fixCoversBusy) return;
    state.fixCoversBusy = true;
    $("fix-covers-btn").disabled = true;
    $("fix-covers-msg").textContent = "Scanning Downtify songs and fixing missing cover art…";
    try {
      const data = await api("/api/library/fix-covers", { method: "POST" });
      const r = data.report || {};
      let msg = r.message || r.result || "Done.";
      if (data.queued) msg = `Queued as job #${data.job_id}. ${msg}`;
      if (r.errors && r.errors.length && !msg.includes(r.errors[0])) msg += ` First error: ${r.errors[0]}`;
      $("fix-covers-msg").textContent = msg;
    } catch (err) {
      $("fix-covers-msg").textContent = err.message;
    } finally {
      state.fixCoversBusy = false;
      await refreshStatus().catch(() => {});
      await refreshPreview().catch(() => {});
      await refreshLibrary().catch(() => {});
    }
  });

  function describeDedupePlan(plan) {
    const s = plan.summary || {};
    let msg = s.groups
      ? `Found ${s.groups} duplicate group(s) in Downtify: ${s.extra_files} extra copy(ies) to merge into the recommended copy (${s.bytes_free} bytes); ${s.extra_ibroadcast_tracks} iBroadcast track(s) linked to copies Downtify would merge. Navi-Broadcast does not change Downtify files.`
      : "No duplicate Downtify files found.";
    if (s.stale_ibroadcast) {
      const actions = [];
      if (s.stale_to_trash) actions.push(`${s.stale_to_trash} to trash`);
      if (s.stale_to_replace) actions.push(`${s.stale_to_replace} to replace with Downtify's kept file`);
      if (s.stale_to_relink) actions.push(`${s.stale_to_relink} to relink`);
      msg += ` ${s.stale_ibroadcast} merged iBroadcast duplicate(s) to clean (${actions.join(", ")}).`;
    }
    const lines = [];
    for (const g of (plan.groups || []).slice(0, 8)) {
      const playlistText = (g.keep_playlists || []).length ? `, in ${g.keep_playlists.length} playlist(s)` : "";
      lines.push(`Keep (Downtify recommendation): ${g.keep}${playlistText}${g.keep_ibroadcast_id ? ` (iBroadcast ${g.keep_ibroadcast_id})` : ""}; merge into it: ${g.extras.join(", ")}`);
      for (const f of (g.files || [])) {
        if (!f.keep) lines.push(`  extra: ${f.file} — ${f.size} bytes, ${(f.playlists || []).length} playlist(s)`);
      }
    }
    if ((plan.groups || []).length > 8) lines.push(`... and ${plan.groups.length - 8} more group(s).`);
    for (const st of (plan.stale_ibroadcast || []).slice(0, 8)) {
      if (st.action === "trash") {
        lines.push(`Trash iBroadcast track ${st.ibroadcast_id} (old file ${st.old_file}); keep iBroadcast track ${st.keep_ibroadcast_id} on ${st.live_file}`);
      } else if (st.action === "replace") {
        lines.push(`Replace iBroadcast track ${st.ibroadcast_id} (old file ${st.old_file}) with Downtify's kept file ${st.live_file}`);
      } else {
        lines.push(`Relink iBroadcast track ${st.ibroadcast_id} from ${st.old_file} to ${st.live_file}`);
      }
    }
    if ((plan.stale_ibroadcast || []).length > 8) lines.push(`... and ${plan.stale_ibroadcast.length - 8} more stale duplicate(s).`);
    return { msg, lines };
  }

  $("dedupe-preview-btn").addEventListener("click", async () => {
    if (state.dedupeBusy) return;
    state.dedupeBusy = true;
    $("dedupe-msg").textContent = "Reading Downtify and iBroadcast to find duplicates…";
    $("dedupe-details").textContent = "";
    try {
      const data = await api("/api/library/duplicates");
      const info = describeDedupePlan(data.plan || {});
      $("dedupe-msg").textContent = info.msg;
      $("dedupe-details").innerHTML = info.lines.map((line) => esc(line)).join("<br>");
    } catch (err) {
      $("dedupe-msg").textContent = err.message;
    } finally {
      state.dedupeBusy = false;
      await refreshStatus().catch(() => {});
    }
  });

  $("dedupe-run-btn").addEventListener("click", async () => {
    if (state.dedupeBusy) return;
    const dry = !!(state.status && state.status.sync && state.status.sync.dry_run);
    if (!dry && !window.confirm("Clean iBroadcast copies of Downtify files that were already merged? This moves playlists, trashes extra iBroadcast tracks, and uploads Downtify's kept file when it differs. Downtify files are not changed.")) return;
    state.dedupeBusy = true;
    $("dedupe-msg").textContent = "Cleaning iBroadcast copies of merged Downtify songs…";
    $("dedupe-details").textContent = "";
    try {
      const data = await api("/api/library/dedupe", { method: "POST" });
      const r = data.report || {};
      let msg = r.message || r.result || "Done.";
      if (data.queued) msg = `Queued as job #${data.job_id}. ${msg}`;
      if (r.errors && r.errors.length && !msg.includes(r.errors[0])) msg += ` First error: ${r.errors[0]}`;
      $("dedupe-msg").textContent = msg;
    } catch (err) {
      $("dedupe-msg").textContent = err.message;
    } finally {
      state.dedupeBusy = false;
      await refreshStatus().catch(() => {});
      await refreshPreview().catch(() => {});
      await refreshLibrary().catch(() => {});
    }
  });

  $("prefixed-clean-btn").addEventListener("click", async () => {
    if (state.dedupeBusy) return;
    const dry = !!(state.status && state.status.sync && state.status.sync.dry_run);
    state.dedupeBusy = true;
    $("dedupe-msg").textContent = "Checking artist-prefixed MP3 duplicate copies…";
    $("dedupe-details").textContent = "";
    try {
      const preview = await api("/api/library/prefixed-duplicates");
      const items = (preview.plan && preview.plan.items) || [];
      if (!items.length) {
        $("dedupe-msg").textContent = "No artist-prefixed MP3 duplicate copies found.";
        return;
      }
      if (!dry && !window.confirm(`Move ${items.length} artist-prefixed MP3 duplicate(s) to the app data backup folder and trash their iBroadcast copies? The larger WAV/FLAC originals stay.`)) return;
      const data = await api("/api/library/prefixed-duplicates", { method: "POST" });
      const r = data.report || {};
      let msg = r.message || r.result || "Done.";
      if (data.queued) msg = `Queued as job #${data.job_id}. ${msg}`;
      if (r.errors && r.errors.length && !msg.includes(r.errors[0])) msg += ` First error: ${r.errors[0]}`;
      $("dedupe-msg").textContent = msg;
      $("dedupe-details").innerHTML = items.slice(0, 20).map((item) => esc(`${item.file} → backup; keep ${item.keep_file}`)).join("<br>");
    } catch (err) {
      $("dedupe-msg").textContent = err.message;
    } finally {
      state.dedupeBusy = false;
      await refreshStatus().catch(() => {});
      await refreshPreview().catch(() => {});
      await refreshLibrary().catch(() => {});
    }
  });

  $("library-refresh").addEventListener("click", () => { refreshLibrary().catch(() => {}); });
  $("library-filter").addEventListener("change", renderLibrary);
  $("library-search").addEventListener("input", renderLibrary);

  // Track edits on the iBroadcast form so status polling does not overwrite typing.
  $("ib-client-id").addEventListener("input", () => { state.inputsDirty = true; });

  boot();
})();

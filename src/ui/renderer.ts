import type { ControlWindowTab, MnevieWhatsAppBridge, WhatsAppControlUiState } from "./ipc-types.js";

declare global {
  interface Window {
    mnevieWhatsApp: MnevieWhatsAppBridge;
  }
}

const api = window.mnevieWhatsApp;

const STATUS_TEXT: Record<WhatsAppControlUiState["shellStatus"], string> = {
  connected: "Connected",
  reconnecting: "Reconnecting",
  requires_reconnect: "Requires Reconnect",
  paused: "Paused",
  disconnected: "Disconnected",
  update_required: "Update Required",
  takeover_displaced: "Active on another computer",
};

let currentState: WhatsAppControlUiState | null = null;
let activeTab: ControlWindowTab = "overview";
let lastDiagnosticsJson = "";

function byId<T extends HTMLElement>(id: string): T {
  const el = document.getElementById(id);
  if (!el) {
    throw new Error(`Missing DOM element #${id}`);
  }
  return el as T;
}

function showTab(tab: ControlWindowTab): void {
  activeTab = tab;
  document.querySelectorAll<HTMLButtonElement>(".tab").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.tab === tab);
  });
  (["overview", "pairing", "chats", "diagnostics"] as const).forEach((name) => {
    byId(`panel-${name}`).classList.toggle("hidden", name !== tab);
  });
}

function renderChats(state: WhatsAppControlUiState): void {
  const listEl = byId<HTMLDivElement>("chat-list");
  const query = byId<HTMLInputElement>("input-chat-search").value.trim().toLowerCase();
  listEl.textContent = "";

  const filtered = state.chats.filter((chat) => {
    if (!query) return true;
    const title = (chat.title ?? "").toLowerCase();
    return title.includes(query) || chat.externalId.toLowerCase().includes(query);
  });

  if (filtered.length === 0) {
    const empty = document.createElement("div");
    empty.className = "sub";
    empty.textContent =
      state.chats.length === 0
        ? "No chats discovered yet. Connect WhatsApp to populate your chat list."
        : "No chats match the current search filter.";
    listEl.appendChild(empty);
    return;
  }

  for (const chat of filtered) {
    const item = document.createElement("div");
    item.className = `chat-item${chat.effectiveExcluded ? " excluded" : ""}`;

    const meta = document.createElement("div");
    meta.className = "chat-meta";

    const title = document.createElement("div");
    title.className = "chat-title";
    title.textContent = chat.title || chat.externalId;

    const sub = document.createElement("div");
    sub.className = "chat-sub";
    const flags: string[] = [chat.type, chat.externalId];
    if (chat.serverExcluded) flags.push("excluded on server");
    else if (chat.localExcluded) flags.push("excluded locally");
    if (chat.effectiveAttachmentsEnabled) flags.push("attachments ON");
    sub.textContent = flags.join(" · ");

    meta.appendChild(title);
    meta.appendChild(sub);

    const controls = document.createElement("div");
    controls.className = "chat-controls";

    const excludeLabel = document.createElement("label");
    excludeLabel.className = "row";
    excludeLabel.style.gap = "5px";
    const excludeChk = document.createElement("input");
    excludeChk.type = "checkbox";
    excludeChk.checked = chat.localExcluded;
    excludeChk.addEventListener("change", () => {
      void runAction(() => api.toggleChatExcluded(chat.externalId, excludeChk.checked));
    });
    const excludeSpan = document.createElement("span");
    excludeSpan.textContent = "Exclude";
    excludeLabel.appendChild(excludeChk);
    excludeLabel.appendChild(excludeSpan);

    const attachLabel = document.createElement("label");
    attachLabel.className = "row";
    attachLabel.style.gap = "5px";
    const attachChk = document.createElement("input");
    attachChk.type = "checkbox";
    attachChk.checked = chat.effectiveAttachmentsEnabled;
    attachChk.disabled = chat.effectiveExcluded;
    attachChk.addEventListener("change", () => {
      void runAction(() => api.toggleChatAttachments(chat.externalId, attachChk.checked));
    });
    const attachSpan = document.createElement("span");
    attachSpan.textContent = "Read attachments";
    attachLabel.appendChild(attachChk);
    attachLabel.appendChild(attachSpan);

    controls.appendChild(excludeLabel);
    controls.appendChild(attachLabel);
    item.appendChild(meta);
    item.appendChild(controls);
    listEl.appendChild(item);
  }
}

function renderState(state: WhatsAppControlUiState): void {
  currentState = state;

  byId("header-sub").textContent = `v${state.clientVersion} · Installation ${
    state.installationId ?? "unregistered"
  } (gen ${state.generation})`;

  const badge = byId("status-badge");
  badge.dataset.status = state.shellStatus;
  badge.textContent = STATUS_TEXT[state.shellStatus];

  byId("takeover-banner").classList.toggle("hidden", !state.takeoverDisplaced);

  const showUpdateBanner =
    state.shellStatus === "update_required" || Boolean(state.updateRequiredMinVersion);
  byId("update-banner").classList.toggle("hidden", !showUpdateBanner);
  if (showUpdateBanner && state.updateRequiredMinVersion) {
    byId("update-banner-title").textContent =
      `Update Required (minimum v${state.updateRequiredMinVersion})`;
  }

  byId("offline-nudge-banner").classList.toggle("hidden", !state.offlineNudgeActive);
  if (state.offlineNudgeActive) {
    const hours = Math.floor(state.offlineDurationSec / 3600);
    byId("offline-nudge-body").textContent =
      `WhatsApp has been disconnected for ${hours} hours. Open Pairing or Relink to resume.`;
  }

  const errBanner = byId("error-banner");
  if (state.lastError && !state.takeoverDisplaced) {
    errBanner.textContent = `Notice: ${state.lastError}`;
    errBanner.classList.remove("hidden");
  } else {
    errBanner.classList.add("hidden");
  }

  const riskAccepted = state.riskDisclosure.accepted;
  const showRiskGate = !state.wiped && !riskAccepted;
  byId("risk-gate-card").classList.toggle("hidden", !showRiskGate);
  const riskChk = byId<HTMLInputElement>("chk-risk-accept");
  const riskBtn = byId<HTMLButtonElement>("btn-accept-risk");
  riskChk.disabled = !showRiskGate;
  if (!showRiskGate) {
    riskChk.checked = false;
  }
  riskBtn.disabled = !showRiskGate || !riskChk.checked;

  byId("m-auth").textContent = state.authState;
  byId("m-wa-account").textContent = state.accountLabel ?? "Not linked";
  byId("m-last-seen").textContent = state.lastSeenAtIso
    ? new Date(state.lastSeenAtIso).toLocaleString()
    : "Never";
  byId("m-queued").textContent = `${state.queuedEvents} (${state.queueAgeSec}s oldest)`;

  const signInBtn = byId<HTMLButtonElement>("btn-signin-mnevie");
  signInBtn.disabled = state.takeoverDisplaced;
  signInBtn.textContent =
    state.authState === "authenticated" ? "Re-authenticate Mnevie" : "Sign in to Mnevie";

  const controlsUnavailable = state.wiped || state.takeoverDisplaced;
  const pauseBtn = byId<HTMLButtonElement>("btn-pause-resume");
  pauseBtn.disabled = controlsUnavailable;
  pauseBtn.textContent = state.syncSettings.localCapturePaused ? "Resume Sync" : "Pause Sync";

  byId<HTMLButtonElement>("btn-relink-overview").disabled = !riskAccepted || controlsUnavailable;
  byId<HTMLButtonElement>("btn-disconnect-ask").disabled = controlsUnavailable;

  // Pairing & Catch-up
  byId<HTMLInputElement>("radio-sync-live").checked = state.syncSettings.mode === "live";
  byId<HTMLInputElement>("radio-sync-backfill").checked = state.syncSettings.mode === "backfill";
  byId<HTMLSelectElement>("select-backfill-days").value = String(state.syncSettings.backfillDays);
  byId("pairing-gate-note").textContent = state.wiped
    ? "Sign in to Mnevie on the Overview tab to initialize your session."
    : riskAccepted
      ? "Risk disclosure accepted. Choose QR code or phone-number pairing below."
      : "Accept the account-risk disclosure above before starting pairing.";
  byId<HTMLButtonElement>("btn-save-sync-settings").disabled = controlsUnavailable;
  byId<HTMLButtonElement>("btn-start-qr").disabled = !riskAccepted || controlsUnavailable;
  byId<HTMLButtonElement>("btn-relink-pairing").disabled = !riskAccepted || controlsUnavailable;
  byId<HTMLButtonElement>("btn-request-pairing-code").disabled =
    !riskAccepted || controlsUnavailable;

  const qrContainer = byId("qr-container");
  if (state.qrDataUrl) {
    byId<HTMLImageElement>("qr-image").src = state.qrDataUrl;
    qrContainer.classList.remove("hidden");
  } else {
    qrContainer.classList.add("hidden");
  }

  const codeContainer = byId("pairing-code-container");
  if (state.pairingCode) {
    byId("pairing-code-value").textContent = state.pairingCode;
    codeContainer.classList.remove("hidden");
  } else {
    codeContainer.classList.add("hidden");
  }

  // Chats & Filters
  byId<HTMLSelectElement>("select-local-filter-mode").value = state.localFilterMode;
  byId("policy-sync-meta").textContent = `Server filter mode: ${
    state.serverFilterMode ?? "not synced"
  } · Last policy sync: ${
    state.lastPolicySyncAtIso ? new Date(state.lastPolicySyncAtIso).toLocaleTimeString() : "never"
  }`;
  renderChats(state);

  // Updates
  const up = state.updaterStatus;
  byId("updater-status-text").textContent = `Updater: ${up.state}${
    up.version ? ` (v${up.version})` : ""
  }${up.message ? ` — ${up.message}` : ""}`;
  byId("btn-download-update").classList.toggle("hidden", up.state !== "available");
  byId("btn-quit-install-update").classList.toggle("hidden", up.state !== "downloaded");
}

async function runAction(fn: () => Promise<WhatsAppControlUiState>): Promise<void> {
  try {
    const next = await fn();
    renderState(next);
  } catch (err) {
    const errBanner = byId("error-banner");
    errBanner.textContent = err instanceof Error ? err.message : String(err);
    errBanner.classList.remove("hidden");
  }
}

function wireEvents(): void {
  document.querySelectorAll<HTMLButtonElement>(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      const tab = btn.dataset.tab as ControlWindowTab | undefined;
      if (tab) showTab(tab);
    });
  });

  const riskChk = byId<HTMLInputElement>("chk-risk-accept");
  const riskBtn = byId<HTMLButtonElement>("btn-accept-risk");
  riskChk.addEventListener("change", () => {
    riskBtn.disabled = !riskChk.checked;
  });
  riskBtn.addEventListener("click", () => {
    void runAction(() => api.acceptRiskDisclosure());
  });

  byId("btn-takeover-here").addEventListener("click", () => {
    void runAction(() => api.takeOverHere());
  });
  byId("btn-banner-download-update").addEventListener("click", () => {
    void runAction(() => api.downloadAndInstallUpdate());
  });

  byId("btn-signin-mnevie").addEventListener("click", () => {
    void runAction(() => api.signInMnevie());
  });
  byId("btn-pause-resume").addEventListener("click", () => {
    if (currentState?.syncSettings.localCapturePaused) {
      void runAction(() => api.resumeCapture());
    } else {
      void runAction(() => api.pauseCapture());
    }
  });
  byId("btn-relink-overview").addEventListener("click", () => {
    showTab("pairing");
    void runAction(() => api.relinkWhatsApp());
  });

  byId("btn-disconnect-ask").addEventListener("click", () => {
    byId("disconnect-confirm-box").classList.remove("hidden");
  });
  byId("btn-disconnect-cancel").addEventListener("click", () => {
    byId("disconnect-confirm-box").classList.add("hidden");
  });
  byId("btn-disconnect-confirm").addEventListener("click", () => {
    byId("disconnect-confirm-box").classList.add("hidden");
    void runAction(() => api.disconnectAndUnlink());
  });

  byId("btn-save-sync-settings").addEventListener("click", () => {
    const mode = byId<HTMLInputElement>("radio-sync-backfill").checked ? "backfill" : "live";
    const backfillDays = Number(byId<HTMLSelectElement>("select-backfill-days").value);
    void runAction(() => api.setSyncSettings({ mode, backfillDays }));
  });

  byId("btn-start-qr").addEventListener("click", () => {
    void runAction(() => api.startPairing({ pairingCodeMode: false }));
  });
  byId("btn-relink-pairing").addEventListener("click", () => {
    void runAction(() => api.relinkWhatsApp());
  });
  byId("btn-request-pairing-code").addEventListener("click", () => {
    const phone = byId<HTMLInputElement>("input-pairing-phone").value.trim();
    void runAction(async () => {
      const res = await api.requestPairingCode(phone);
      return res.state;
    });
  });

  byId("input-chat-search").addEventListener("input", () => {
    if (currentState) renderChats(currentState);
  });
  byId("select-local-filter-mode").addEventListener("change", () => {
    const val = byId<HTMLSelectElement>("select-local-filter-mode").value as "opt_out" | "opt_in";
    void runAction(() => api.setLocalFilterMode(val));
  });
  byId("btn-refresh-policy").addEventListener("click", () => {
    void runAction(() => api.refreshPolicy());
  });
  byId("btn-open-web-settings").addEventListener("click", () => {
    void api.openWebChannelSettings();
  });

  byId("btn-check-updates").addEventListener("click", () => {
    void runAction(() => api.checkForUpdates());
  });
  byId("btn-download-update").addEventListener("click", () => {
    void runAction(() => api.downloadAndInstallUpdate());
  });
  byId("btn-quit-install-update").addEventListener("click", () => {
    void api.quitAndInstallUpdate();
  });

  byId("btn-export-diagnostics").addEventListener("click", () => {
    void (async () => {
      try {
        const res = await api.exportDiagnostics();
        lastDiagnosticsJson = JSON.stringify(res.snapshot, null, 2);
        byId("diagnostics-file-path").textContent = `Saved to: ${res.filePath}`;
        byId("diagnostics-preview").textContent = lastDiagnosticsJson;
        byId<HTMLButtonElement>("btn-copy-diagnostics").disabled = false;
      } catch (err) {
        const errBanner = byId("error-banner");
        errBanner.textContent = err instanceof Error ? err.message : String(err);
        errBanner.classList.remove("hidden");
      }
    })();
  });
  byId("btn-copy-diagnostics").addEventListener("click", () => {
    if (!lastDiagnosticsJson) return;
    void navigator.clipboard.writeText(lastDiagnosticsJson);
  });

  api.onStateChanged((state) => {
    renderState(state);
  });
  api.onNavigateTab((tab) => {
    showTab(tab);
  });
}

wireEvents();
showTab(activeTab);
void api.getState().then(renderState);

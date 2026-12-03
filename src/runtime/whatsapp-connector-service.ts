import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import QRCode from "qrcode";
import {
  INGESTION_API_BASE_URL,
  type ConversationUpsertedEvent,
  type IngestEvent,
  type InstallationPolicyResponse,
} from "@mnevie/ingestion-protocol";
import {
  DEFAULT_AUTH_BASE_URL,
  OAuthPkceTokenProvider,
  PersonalTokenProvider,
  type TokenProvider,
} from "@mnevie/connector-kit/auth";
import {
  sanitizeErrorCode,
  type SanitizedDiagnosticsSnapshot,
} from "@mnevie/connector-kit/diagnostics";
import {
  ElectronAutoUpdaterAdapter,
  createElectronPlatformAdapters,
  getPlatformInfo,
  getPlatformKind,
  isElectronRuntime,
  whenElectronReady,
  type ElectronUpdaterLike,
  type PlatformAdapters,
  type SecretStore,
  type TrayMenuItem,
  type UpdaterStatusEvent,
} from "@mnevie/connector-kit/platform";
import { ConnectorLifecycleRuntime } from "@mnevie/connector-kit/runtime";
import {
  createConnectorShell,
  type ConnectorShell,
  type ConnectorShellStatus,
} from "@mnevie/connector-kit/shell";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import { isJidStatusBroadcast, jidNormalizedUser } from "@whiskeysockets/baileys";
import {
  WhatsAppToIngestMapper,
  createBackfillSyncWindow,
  createLiveSyncWindow,
  extractDownloadableMediaFromWAMessage,
  extractDownloadableMediaFromWAMessageUpdate,
  resolveWhatsAppConversationType,
  type DownloadableMediaDescriptor,
  type SyncWindowConfig,
} from "../mapper/wa-to-ingest.js";
import { resolveEventAttachments } from "../media/wa-attachment-uploader.js";
import {
  ConnectorPrefsStore,
  OFFLINE_NUDGE_THRESHOLD_MS,
  type ChatCatalogEntry,
} from "../store/connector-prefs.js";
import {
  EncryptedSignalStore,
  type LidPnMappingRecord,
} from "../store/signal-store.js";
import type {
  ChatListItemView,
  ControlWindowTab,
  ExportDiagnosticsResult,
  WhatsAppControlUiState,
} from "../ui/ipc-types.js";
import type { WorkerTransport } from "../worker/ipc-protocol.js";
import {
  BaileysWorkerBridge,
  createElectronUtilityProcessTransport,
} from "../worker/electron-worker-host.js";

export const WHATSAPP_CONNECTOR_APP_NAME = "Mnevie WhatsApp Connector" as const;
export const WHATSAPP_CONNECTOR_APP_ID = "com.mnevie.whatsapp-connector" as const;
export const WHATSAPP_CONNECTOR_CLIENT_ID = "mnevie-whatsapp-connector" as const;
export const WHATSAPP_CONNECTOR_VERSION = "0.1.0" as const;
export const DEFAULT_UPDATE_FEED_URL =
  "https://github.com/mnevie/whatsapp-connector/releases/latest/download" as const;
export const WEB_CHANNEL_SETTINGS_URL =
  "https://mnevie.com/settings/whatsapp-channels" as const;

export interface WhatsAppConnectorServiceOptions {
  appName?: string;
  appId?: string;
  clientId?: string;
  clientVersion?: string;
  baseUrl?: string;
  authBaseUrl?: string;
  deviceKey?: string;
  userDataDir?: string;
  personalToken?: string;
  trayIconPath?: string;
  updateFeedUrl?: string;
  expectedUpdatePublishers?: readonly string[];
  expectedUpdateTeamIds?: readonly string[];
  webChannelSettingsUrl?: string;
  adapters?: PlatformAdapters;
  secretStore?: SecretStore;
  fetchImpl?: typeof fetch;
  now?: () => number;
  syncWindow?: SyncWindowConfig;
  createWorkerTransport?: () => WorkerTransport;
  autoStartWorker?: boolean;
  policyPollIntervalMs?: number;
  drainIntervalMs?: number;
  heartbeatIntervalMs?: number;
  commandPollIntervalMs?: number;
  mediaDownloadTimeoutMs?: number;
  onQr?: (qr: string) => void;
  onRequiresReconnect?: (reason: string) => void;
  onWiped?: (params: { reason: string; takeover: boolean }) => void;
  onError?: (err: unknown) => void;
  onOpenControlWindow?: (tab?: ControlWindowTab) => Promise<void> | void;
}

export interface WhatsAppConnectorServiceHandle {
  readonly acquired: boolean;
  readonly store: EncryptedConnectorStore | null;
  readonly signalStore: EncryptedSignalStore | null;
  readonly prefsStore: ConnectorPrefsStore | null;
  readonly runtime: ConnectorLifecycleRuntime | null;
  readonly bridge: BaileysWorkerBridge | null;
  readonly mapper: WhatsAppToIngestMapper | null;
  readonly shell: ConnectorShell | null;
  readonly tokenProvider: TokenProvider | null;
  readonly adapters: PlatformAdapters | null;
  startBaileys(options?: { pairingCodeMode?: boolean }): Promise<void>;
  requestPairingCode(phoneNumber: string): Promise<string>;
  relinkWhatsApp(options?: { pairingCodeMode?: boolean }): Promise<void>;
  acceptRiskDisclosure(): Promise<WhatsAppControlUiState>;
  signInMnevie(): Promise<WhatsAppControlUiState>;
  setSyncSettings(input: {
    mode: "live" | "backfill";
    backfillDays?: number;
  }): Promise<WhatsAppControlUiState>;
  setLocalFilterMode(filterMode: "opt_out" | "opt_in"): Promise<WhatsAppControlUiState>;
  toggleChatExcluded(externalId: string, excluded: boolean): Promise<WhatsAppControlUiState>;
  toggleChatAttachments(externalId: string, enabled: boolean): Promise<WhatsAppControlUiState>;
  isConversationAttachmentsEnabled(remoteJid: string): boolean;
  pauseCapture(): Promise<WhatsAppControlUiState>;
  resumeCapture(): Promise<WhatsAppControlUiState>;
  disconnectAndUnlink(): Promise<WhatsAppControlUiState>;
  takeOverHere(): Promise<WhatsAppControlUiState>;
  refreshPolicy(): Promise<WhatsAppControlUiState>;
  checkForUpdates(): Promise<WhatsAppControlUiState>;
  downloadAndInstallUpdate(): Promise<WhatsAppControlUiState>;
  quitAndInstallUpdate(): void;
  exportDiagnostics(): Promise<ExportDiagnosticsResult>;
  openWebChannelSettings(): Promise<void>;
  getUiState(): WhatsAppControlUiState;
  onStateChanged(listener: (state: WhatsAppControlUiState) => void): () => void;
  setWindowOpener(opener: (tab?: ControlWindowTab) => Promise<void> | void): void;
  stop(): Promise<void>;
}

function resolveDefaultTrayIconPath(): string | undefined {
  const fileName = getPlatformKind() === "macos" ? "trayTemplate.png" : "tray.png";
  const candidates = [
    fileURLToPath(new URL(`../assets/${fileName}`, import.meta.url)),
    fileURLToPath(new URL(`../../assets/${fileName}`, import.meta.url)),
  ];
  return candidates.find((candidate) => fs.existsSync(candidate));
}

function resolveUpdateFeedUrl(explicit?: string): string {
  const raw = explicit ?? (process.env.MNEVIE_UPDATE_FEED_URL?.trim() || DEFAULT_UPDATE_FEED_URL);
  const parsed = new URL(raw);
  if (parsed.protocol !== "https:") {
    throw new Error(`Update feed URL must use https: (got ${parsed.protocol}).`);
  }
  return parsed.toString();
}

export async function loadElectronAutoUpdater(
  importer: () => Promise<unknown> = () => import("electron-updater"),
): Promise<ElectronUpdaterLike> {
  const mod = (await importer()) as {
    autoUpdater?: ElectronUpdaterLike;
    default?: { autoUpdater?: ElectronUpdaterLike };
  };
  const updater = mod.autoUpdater ?? mod.default?.autoUpdater;
  if (!updater) {
    throw new Error("electron-updater module did not expose autoUpdater.");
  }
  return updater;
}

export function createWhatsAppAutoUpdaterAdapter(options: {
  currentVersion: string;
  feedUrl?: string;
  expectedPublishers?: readonly string[];
  expectedTeamIds?: readonly string[];
  updaterLoader?: () => Promise<ElectronUpdaterLike>;
}): ElectronAutoUpdaterAdapter {
  return new ElectronAutoUpdaterAdapter({
    currentVersion: options.currentVersion,
    feedUrl: options.feedUrl,
    expectedPublishers: options.expectedPublishers,
    expectedTeamIds: options.expectedTeamIds,
    updaterLoader: options.updaterLoader ?? loadElectronAutoUpdater,
  });
}

function decodeNumericTimestampIso(rawTs: unknown, fallbackIso: string): string {
  let num: number | undefined;
  if (typeof rawTs === "number" && Number.isFinite(rawTs)) {
    num = rawTs;
  } else if (typeof rawTs === "bigint") {
    num = Number(rawTs);
  } else if (
    typeof rawTs === "object" &&
    rawTs !== null &&
    "toNumber" in rawTs &&
    typeof (rawTs as { toNumber?: unknown }).toNumber === "function"
  ) {
    num = (rawTs as { toNumber(): number }).toNumber();
  }
  if (num === undefined || !Number.isFinite(num) || num <= 0) {
    return fallbackIso;
  }
  const ms = num > 1_000_000_000_000 ? num : num * 1000;
  return new Date(ms).toISOString();
}

export async function startWhatsAppConnectorService(
  options: WhatsAppConnectorServiceOptions = {},
): Promise<WhatsAppConnectorServiceHandle> {
  const appName = options.appName ?? WHATSAPP_CONNECTOR_APP_NAME;
  const appId = options.appId ?? WHATSAPP_CONNECTOR_APP_ID;
  const clientId = options.clientId ?? WHATSAPP_CONNECTOR_CLIENT_ID;
  const clientVersion = options.clientVersion ?? WHATSAPP_CONNECTOR_VERSION;
  const baseUrl = options.baseUrl ?? INGESTION_API_BASE_URL;
  const authBaseUrl = options.authBaseUrl ?? DEFAULT_AUTH_BASE_URL;
  const deviceKey = options.deviceKey ?? "wa-desktop-1";
  const webChannelSettingsUrl = options.webChannelSettingsUrl ?? WEB_CHANNEL_SETTINGS_URL;
  const now = options.now ?? (() => Date.now());

  const electronActive = isElectronRuntime();
  if (electronActive && !options.adapters) {
    await whenElectronReady();
  }

  const resolvedTrayIconPath = options.trayIconPath ?? resolveDefaultTrayIconPath();
  const resolvedUpdateFeedUrl = resolveUpdateFeedUrl(options.updateFeedUrl);

  const adapters: PlatformAdapters = options.adapters ?? {
    ...createElectronPlatformAdapters({
      appSubdir: "whatsapp-connector",
      userDataDir: options.userDataDir,
      clientVersion,
      trayIconPath: resolvedTrayIconPath,
      trayTooltip: appName,
    }),
    updater: createWhatsAppAutoUpdaterAdapter({
      currentVersion: clientVersion,
      feedUrl: resolvedUpdateFeedUrl,
      expectedPublishers: options.expectedUpdatePublishers,
      expectedTeamIds: options.expectedUpdateTeamIds,
    }),
  };
  const secretStore = options.secretStore ?? adapters.secretStore;

  let store: EncryptedConnectorStore | null = null;
  let signalStore: EncryptedSignalStore | null = null;
  let prefsStore: ConnectorPrefsStore | null = null;
  let runtime: ConnectorLifecycleRuntime | null = null;
  let bridge: BaileysWorkerBridge | null = null;
  let mapper: WhatsAppToIngestMapper | null = null;
  let tokenProvider: TokenProvider | null = null;

  let localCapturePaused = false;
  let serverCapturePaused = false;
  let stopped = false;
  let wiped = false;
  let baileysRunning = false;
  let baileysConnected = false;
  let currentPairingCodeMode = false;
  let pairingState: WhatsAppControlUiState["pairingState"] = "idle";
  let qrDataUrl: string | null = null;
  let pairingCode: string | null = null;
  let takeoverDisplaced = false;
  let lastError: string | null = null;
  let lastPolicySyncAtIso: string | null = null;
  let updaterStatus: UpdaterStatusEvent = { state: "idle" };
  let windowOpener = options.onOpenControlWindow;
  let sessionEpoch = 0;
  let ingestChain: Promise<void> = Promise.resolve();
  const uiListeners = new Set<(state: WhatsAppControlUiState) => void>();
  const resolvedGroups = new Set<string>();
  const resolvedNewsletters = new Set<string>();

  const isEffectiveCapturePaused = (): boolean => localCapturePaused || serverCapturePaused;

  const writeDiagnosticsFile = (snapshot: SanitizedDiagnosticsSnapshot): string => {
    fs.mkdirSync(adapters.paths.diagnosticsDir, { recursive: true, mode: 0o700 });
    const stamp = snapshot.generatedAt.replace(/[:.]/g, "-");
    const filePath = path.join(adapters.paths.diagnosticsDir, `diagnostics-${stamp}.json`);
    fs.writeFileSync(filePath, JSON.stringify(snapshot, null, 2), { mode: 0o600 });
    return filePath;
  };

  const evaluateOfflineNudge = (): {
    lastSeenAtIso: string | null;
    offlineSinceIso: string | null;
    offlineDurationSec: number;
    offlineNudgeActive: boolean;
  } => {
    if (!prefsStore || !store || store.isClosed()) {
      return {
        lastSeenAtIso: null,
        offlineSinceIso: null,
        offlineDurationSec: 0,
        offlineNudgeActive: false,
      };
    }
    const activity = prefsStore.getRuntimeActivity();
    const effectiveOfflineSince =
      !baileysConnected && (activity.offlineSinceIso || activity.lastSeenAtIso)
        ? (activity.offlineSinceIso ?? activity.lastSeenAtIso)
        : null;
    if (!effectiveOfflineSince) {
      return {
        lastSeenAtIso: activity.lastSeenAtIso,
        offlineSinceIso: null,
        offlineDurationSec: 0,
        offlineNudgeActive: false,
      };
    }
    const sinceMs = Date.parse(effectiveOfflineSince);
    const offlineMs = Number.isFinite(sinceMs) ? Math.max(0, now() - sinceMs) : 0;
    const offlineDurationSec = Math.floor(offlineMs / 1000);
    const offlineNudgeActive = offlineMs >= OFFLINE_NUDGE_THRESHOLD_MS;
    if (
      offlineNudgeActive &&
      activity.offlineNudgeNotifiedForSinceIso !== effectiveOfflineSince
    ) {
      prefsStore.markOfflineNudgeNotified(effectiveOfflineSince);
      if (adapters.notifications.isSupported()) {
        adapters.notifications.show({
          title: `${appName} Offline`,
          body: "WhatsApp has been disconnected for over 24 hours. Open Mnevie WhatsApp Connector to reconnect.",
          onClick: () => {
            void windowOpener?.("overview");
          },
        });
      }
    }
    return {
      lastSeenAtIso: activity.lastSeenAtIso,
      offlineSinceIso: effectiveOfflineSince,
      offlineDurationSec,
      offlineNudgeActive,
    };
  };

  const buildUiState = (): WhatsAppControlUiState => {
    const shellState = shell.getState();
    const storeOpen = Boolean(store && !store.isClosed() && !wiped);
    const isWiped = wiped || Boolean(runtime?.isWiped()) || !storeOpen;
    const meta = storeOpen ? store!.getInstallationMetadata() : null;
    const cachedPolicyRecord = storeOpen ? store!.getPolicyCache() : null;
    const serverPolicy = cachedPolicyRecord?.policy ?? null;
    const riskDisclosure =
      storeOpen && prefsStore
        ? prefsStore.getRiskDisclosure()
        : { accepted: false, version: "2026-12-01", acceptedAtIso: null };
    const syncSettings =
      storeOpen && prefsStore
        ? prefsStore.getSyncSettings()
        : { mode: "live" as const, backfillDays: 7, localCapturePaused };
    const localPolicy =
      storeOpen && prefsStore
        ? prefsStore.getLocalFilterPolicy()
        : {
            filterMode: "opt_out" as const,
            excludedIds: [],
            includedIds: [],
            attachmentsEnabledIds: [],
            attachmentsDisabledIds: [],
          };

    const serverExcludedSet = new Set(
      (serverPolicy?.excludedConversationIds ?? []).map((id) => jidNormalizedUser(id)),
    );
    const localExcludedSet = new Set(localPolicy.excludedIds);
    const localIncludedSet = new Set(localPolicy.includedIds);
    const serverAttachSet = new Set(
      (serverPolicy?.attachmentsEnabledConversationIds ?? []).map((id) => jidNormalizedUser(id)),
    );
    const localAttachOnSet = new Set(localPolicy.attachmentsEnabledIds);
    const localAttachOffSet = new Set(localPolicy.attachmentsDisabledIds);

    const catalog: ChatCatalogEntry[] =
      storeOpen && prefsStore ? prefsStore.listChatCatalog() : [];
    const chats: ChatListItemView[] = catalog.map((entry) => {
      const serverExcluded = serverExcludedSet.has(entry.externalId);
      const localExcluded =
        localExcludedSet.has(entry.externalId) ||
        (localPolicy.filterMode === "opt_in" && !localIncludedSet.has(entry.externalId));
      const effectiveExcluded = serverExcluded || localExcluded;
      const serverAttachmentsEnabled = serverAttachSet.has(entry.externalId);
      const localAttachmentsEnabled = localAttachOnSet.has(entry.externalId);
      const localAttachmentsDisabled = localAttachOffSet.has(entry.externalId);
      const effectiveAttachmentsEnabled =
        !effectiveExcluded &&
        !localAttachmentsDisabled &&
        (localAttachmentsEnabled || serverAttachmentsEnabled);

      return {
        externalId: entry.externalId,
        type: entry.type,
        title: entry.title,
        lastActivityIso: entry.lastActivityIso,
        localExcluded,
        serverExcluded,
        effectiveExcluded,
        localAttachmentsEnabled,
        localAttachmentsDisabled,
        serverAttachmentsEnabled,
        effectiveAttachmentsEnabled,
      };
    });

    const offline = evaluateOfflineNudge();
    const updateGateState = runtime?.updateGate.getState();

    return {
      clientVersion,
      shellStatus: shellState.status,
      statusDetail: shellState.statusDetail ?? null,
      accountLabel: shellState.accountLabel ?? null,
      authState: takeoverDisplaced
        ? "takeover_displaced"
        : (meta?.authState ?? "signed_out"),
      installationId: meta?.installationId ?? serverPolicy?.installationId ?? null,
      generation: meta?.generation ?? serverPolicy?.generation ?? 1,
      queuedEvents: shellState.queuedEvents,
      queueAgeSec: shellState.queueAgeSec,
      riskDisclosure,
      syncSettings: {
        ...syncSettings,
        localCapturePaused: localCapturePaused || syncSettings.localCapturePaused,
      },
      localFilterMode: localPolicy.filterMode,
      serverFilterMode: serverPolicy?.filterMode ?? null,
      pairingState,
      qrDataUrl,
      pairingCode,
      lastSeenAtIso: offline.lastSeenAtIso,
      offlineSinceIso: offline.offlineSinceIso,
      offlineDurationSec: offline.offlineDurationSec,
      offlineNudgeActive: offline.offlineNudgeActive,
      wiped: isWiped,
      takeoverDisplaced,
      updateRequiredMinVersion:
        updateGateState?.requiredMinClientVersion ?? shellState.requiredMinClientVersion ?? null,
      updaterStatus,
      lastPolicySyncAtIso,
      chats,
      lastError,
      webChannelSettingsUrl,
    };
  };

  const emitUiState = (): void => {
    if (uiListeners.size === 0) return;
    const snapshot = buildUiState();
    for (const listener of uiListeners) {
      try {
        listener(snapshot);
      } catch {
        // Ignore listener errors.
      }
    }
  };

  const syncPolicyContext = (policy: InstallationPolicyResponse | null): void => {
    if (!mapper || wiped || !store || store.isClosed()) return;
    const localPolicy = prefsStore?.getLocalFilterPolicy();
    const excluded = new Set<string>();
    for (const id of policy?.excludedConversationIds ?? []) {
      excluded.add(jidNormalizedUser(id));
    }
    for (const id of localPolicy?.excludedIds ?? []) {
      excluded.add(jidNormalizedUser(id));
    }

    const attachmentsEnabled = new Set<string>();
    const localDisabled = new Set(localPolicy?.attachmentsDisabledIds ?? []);
    for (const id of policy?.attachmentsEnabledConversationIds ?? []) {
      const normalized = jidNormalizedUser(id);
      if (!excluded.has(normalized) && !localDisabled.has(normalized)) {
        attachmentsEnabled.add(normalized);
      }
    }
    for (const id of localPolicy?.attachmentsEnabledIds ?? []) {
      const normalized = jidNormalizedUser(id);
      if (!excluded.has(normalized) && !localDisabled.has(normalized)) {
        attachmentsEnabled.add(normalized);
      }
    }

    // Do NOT forward serverPolicy.filterMode === "opt_in" without an allowlist,
    // because InstallationPolicyResponse omits includedConversationIds; otherwise
    // local chat discovery would be dropped before reaching the server.
    const effectiveLocalMode = localPolicy?.filterMode ?? "opt_out";
    mapper.setPolicy({
      excludedConversationIds: excluded,
      filterMode: effectiveLocalMode,
      ...(effectiveLocalMode === "opt_in"
        ? { includedConversationIds: localPolicy?.includedIds ?? [] }
        : {}),
      attachmentsEnabledConversationIds: attachmentsEnabled,
      syncFrom: policy?.syncFrom ?? null,
      lateArrivalThresholdSec: policy?.lateArrivalThresholdSec,
    });

    if (!wiped && signalStore && !signalStore.isClosed() && !runtime?.isWiped()) {
      if (excluded.size > 0) {
        signalStore.purgeExcludedConversationsFromSpool(excluded);
      }
      if (effectiveLocalMode === "opt_in") {
        signalStore.purgeNonIncludedConversationsFromSpool(localPolicy?.includedIds ?? []);
      }
    }
  };

  const applySyncWindowFromPrefs = (): void => {
    if (!mapper || !prefsStore || options.syncWindow) {
      return;
    }
    const settings = prefsStore.getSyncSettings();
    const anchor = new Date(now());
    if (settings.mode === "backfill") {
      mapper.setSyncWindow(createBackfillSyncWindow(settings.backfillDays, { now: anchor }));
    } else {
      mapper.setSyncWindow(createLiveSyncWindow(anchor));
    }
  };

  const enqueueEventsInOrder = (events: readonly IngestEvent[]): void => {
    if (
      !runtime ||
      isEffectiveCapturePaused() ||
      stopped ||
      wiped ||
      runtime.isWiped() ||
      store?.isClosed()
    ) {
      return;
    }
    for (const evt of events) {
      runtime.enqueueEvent(evt);
    }
    emitUiState();
  };

  const enqueueOrderedTask = (
    task: (targetEpoch: number) => Promise<void> | void,
  ): Promise<void> => {
    const targetEpoch = sessionEpoch;
    const run = async (): Promise<void> => {
      if (
        stopped ||
        wiped ||
        targetEpoch !== sessionEpoch ||
        !runtime ||
        runtime.isWiped() ||
        store?.isClosed()
      ) {
        return;
      }
      await task(targetEpoch);
    };
    const next = ingestChain.then(run, run).catch((err) => {
      if (stopped || wiped || targetEpoch !== sessionEpoch) {
        return;
      }
      lastError = sanitizeErrorCode(err);
      options.onError?.(err);
      emitUiState();
    });
    ingestChain = next;
    return next;
  };

  const resolveAndEnqueueBatch = async (
    events: readonly IngestEvent[],
    descriptors: readonly DownloadableMediaDescriptor[],
    targetEpoch: number,
  ): Promise<void> => {
    if (
      stopped ||
      wiped ||
      targetEpoch !== sessionEpoch ||
      !runtime ||
      runtime.isWiped() ||
      store?.isClosed() ||
      events.length === 0
    ) {
      return;
    }
    if (descriptors.length === 0) {
      enqueueEventsInOrder(events);
      return;
    }
    const activeBridge = bridge;
    const activeRuntime = runtime;
    const activeMapper = mapper;
    if (!activeBridge || !activeMapper) {
      enqueueEventsInOrder(events);
      return;
    }

    const result = await resolveEventAttachments(events, descriptors, {
      isMapperAttachmentsEnabled: (convId) => activeMapper.isConversationAttachmentsEnabled(convId),
      getCachedPolicy: () => activeRuntime.policySync.getCachedPolicy(),
      shouldAllowDownloads: () =>
        !stopped &&
        !wiped &&
        targetEpoch === sessionEpoch &&
        !isEffectiveCapturePaused() &&
        !activeRuntime.isWiped() &&
        !activeRuntime.isAuthPaused() &&
        !activeRuntime.updateGate.isIngestionPaused() &&
        !store?.isClosed(),
      isRuntimeHalted: () =>
        stopped ||
        wiped ||
        targetEpoch !== sessionEpoch ||
        activeRuntime.isWiped() ||
        Boolean(store?.isClosed()),
      downloadMedia: (message, dlOpts) => activeBridge.downloadMedia(message, dlOpts),
      client: activeRuntime.client,
      handleApiError: (err) => activeRuntime.errorHandler.handleError(err),
      onAttachmentError: (code) => {
        if (stopped || wiped || targetEpoch !== sessionEpoch) return;
        lastError = code;
        options.onError?.(Object.assign(new Error(code), { code }));
        emitUiState();
      },
      fetchImpl: options.fetchImpl,
      now,
      downloadTimeoutMs: options.mediaDownloadTimeoutMs,
    });

    if (result.aborted || targetEpoch !== sessionEpoch) {
      return;
    }
    enqueueEventsInOrder(result.events);
  };

  const recordDiscoveredChats = (
    entries: ReadonlyArray<{
      externalId: string;
      type: "direct" | "group" | "broadcast";
      title?: string | null;
      lastActivityIso?: string;
    }>,
  ): void => {
    if (!prefsStore || !store || store.isClosed()) return;
    prefsStore.upsertChatCatalogEntries(entries);
    emitUiState();
  };

  const ensureConversationMetadataEnriched = async (jid: string): Promise<void> => {
    if (!bridge || !mapper || isEffectiveCapturePaused() || stopped) return;
    const normalized = jidNormalizedUser(jid);
    if (normalized.endsWith("@g.us") && !resolvedGroups.has(normalized)) {
      resolvedGroups.add(normalized);
      try {
        const meta = await bridge.getGroupMetadata(normalized);
        if (meta) {
          recordDiscoveredChats([
            {
              externalId: meta.jid,
              type: "group",
              title: meta.subject ?? undefined,
            },
          ]);
          const events = mapper.mapGroups([
            {
              id: meta.jid,
              subject: meta.subject ?? undefined,
              participants: meta.participantJids.map((id) => ({ id, admin: null })),
            },
          ]);
          await enqueueOrderedTask(() => {
            enqueueEventsInOrder(events);
          });
        }
      } catch {
        resolvedGroups.delete(normalized);
      }
    } else if (normalized.endsWith("@newsletter") && !resolvedNewsletters.has(normalized)) {
      resolvedNewsletters.add(normalized);
      try {
        const meta = await bridge.getNewsletterMetadata(normalized);
        if (meta?.name) {
          recordDiscoveredChats([
            {
              externalId: meta.jid,
              type: "broadcast",
              title: meta.name,
            },
          ]);
          const events = mapper.mapChats([{ id: meta.jid, name: meta.name }]);
          await enqueueOrderedTask(() => {
            enqueueEventsInOrder(events);
          });
        }
      } catch {
        resolvedNewsletters.delete(normalized);
      }
    }
  };

  const getCustomMenuItems = (): readonly TrayMenuItem[] => {
    const items: TrayMenuItem[] = [
      {
        id: "toggle-pause",
        label: localCapturePaused ? "Resume Sync" : "Pause Sync",
        enabled: Boolean(runtime && !runtime.isWiped()),
        click: async () => {
          if (localCapturePaused) {
            await resumeCapture();
          } else {
            await pauseCapture();
          }
        },
      },
      {
        id: "manage-filters",
        label: "Manage Chat Filters...",
        click: async () => {
          await windowOpener?.("chats");
        },
      },
      {
        id: "relink-whatsapp",
        label: "Relink WhatsApp...",
        enabled: Boolean(runtime && !runtime.isWiped()),
        click: async () => {
          await windowOpener?.("pairing");
        },
      },
    ];
    return items;
  };

  const disconnectAndUnlinkInternal = async (): Promise<WhatsAppControlUiState> => {
    if (runtime && !runtime.isWiped() && !store?.isClosed()) {
      try {
        await runtime.heartbeatLoop.sendHeartbeatNow("disconnected", "user_unlink");
      } catch {
        // Best-effort disconnected heartbeat prior to local wipe.
      }
      await runtime.executeWipe({ reason: "user_unlink", takeover: false });
    }
    emitUiState();
    return buildUiState();
  };

  const shell: ConnectorShell = createConnectorShell({
    appName,
    clientVersion,
    platformInfo: adapters.info ?? getPlatformInfo(),
    tray: adapters.tray,
    loginItem: adapters.loginItem,
    permissions: adapters.permissions,
    updater: adapters.updater,
    quitOnDuplicateInstance: electronActive && !options.adapters,
    acquireSingleInstanceLock: adapters.acquireSingleInstanceLock,
    hooks: {
      getCustomMenuItems,
      onOpenSetup: async () => {
        await windowOpener?.("overview");
      },
      getDiagnosticsSnapshot: () => {
        if (!runtime) {
          throw new Error("Runtime not initialized.");
        }
        return runtime.getDiagnosticsSnapshot(deviceKey);
      },
      onExportDiagnostics: async (snapshot) => {
        writeDiagnosticsFile(snapshot);
        await windowOpener?.("diagnostics");
      },
      onUnlink: async () => {
        await disconnectAndUnlinkInternal();
      },
    },
  });

  adapters.updater.onStatus((evt) => {
    updaterStatus = evt;
    emitUiState();
  });

  const lockResult = await shell.start();
  if (!lockResult.singleInstanceAcquired) {
    shell.dispose();
    const emptyUiState = buildUiState();
    return {
      acquired: false,
      store: null,
      signalStore: null,
      prefsStore: null,
      runtime: null,
      bridge: null,
      mapper: null,
      shell: null,
      tokenProvider: null,
      adapters: null,
      startBaileys: async () => {},
      requestPairingCode: async () => {
        throw new Error("Duplicate instance");
      },
      relinkWhatsApp: async () => {},
      acceptRiskDisclosure: async () => emptyUiState,
      signInMnevie: async () => emptyUiState,
      setSyncSettings: async () => emptyUiState,
      setLocalFilterMode: async () => emptyUiState,
      toggleChatExcluded: async () => emptyUiState,
      toggleChatAttachments: async () => emptyUiState,
      isConversationAttachmentsEnabled: () => false,
      pauseCapture: async () => emptyUiState,
      resumeCapture: async () => emptyUiState,
      disconnectAndUnlink: async () => emptyUiState,
      takeOverHere: async () => emptyUiState,
      refreshPolicy: async () => emptyUiState,
      checkForUpdates: async () => emptyUiState,
      downloadAndInstallUpdate: async () => emptyUiState,
      quitAndInstallUpdate: () => {},
      exportDiagnostics: async () => {
        throw new Error("Duplicate instance");
      },
      openWebChannelSettings: async () => {},
      getUiState: () => emptyUiState,
      onStateChanged: () => () => {},
      setWindowOpener: () => {},
      stop: async () => {},
    };
  }

  const createBridgeInstance = (): BaileysWorkerBridge => {
    const transportFactory =
      options.createWorkerTransport ?? (() => createElectronUtilityProcessTransport());

    return new BaileysWorkerBridge({
      transport: transportFactory(),
      handlers: {
        onKeysGet: (category, ids) => {
          if (!signalStore || signalStore.isClosed()) return {};
          return signalStore.getKeysJson(category, ids);
        },
        onKeysSet: (entries) => {
          if (!signalStore || signalStore.isClosed()) return;
          signalStore.setKeysJsonBatched(entries);
        },
        onCredsUpdate: (credsJson) => {
          if (!signalStore || signalStore.isClosed()) return;
          signalStore.saveCredsJson(credsJson);
        },
        onQr: (qr) => {
          pairingState = "qr_ready";
          pairingCode = null;
          lastError = null;
          void QRCode.toDataURL(qr, { width: 240, margin: 1 })
            .then((url) => {
              qrDataUrl = url;
              emitUiState();
            })
            .catch(() => {
              emitUiState();
            });
          options.onQr?.(qr);
          emitUiState();
        },
        onPairingReady: () => {
          if (currentPairingCodeMode) {
            pairingState = "code_ready";
            qrDataUrl = null;
            lastError = null;
            emitUiState();
          }
        },
        onPairingApproved: () => {
          qrDataUrl = null;
          pairingCode = null;
          pairingState = "paired";
          lastError = null;
          emitUiState();
        },
        onConnection: async (conn) => {
          if (stopped) return;
          if (conn.state === "open") {
            baileysConnected = true;
            pairingState = "paired";
            qrDataUrl = null;
            pairingCode = null;
            lastError = null;
            const connectedAt = conn.connectedAtIso ? new Date(conn.connectedAtIso) : new Date(now());
            prefsStore?.markConnected(connectedAt.toISOString());

            if (!options.syncWindow) {
              applySyncWindowFromPrefs();
              if (prefsStore?.getSyncSettings().mode === "live") {
                mapper?.setSyncWindow(createLiveSyncWindow(connectedAt));
              }
            }
            if (signalStore && !signalStore.isClosed()) {
              const existingSyncMeta = signalStore.getSyncMeta();
              if (!existingSyncMeta) {
                const currentWindow = mapper?.getSyncWindow();
                signalStore.setSyncMeta({
                  connectedAtIso: connectedAt.toISOString(),
                  syncWindowMode: currentWindow?.mode ?? "live",
                  ...(currentWindow?.mode === "backfill"
                    ? { backfillDays: prefsStore?.getSyncSettings().backfillDays }
                    : {}),
                });
              }
            }
            if (conn.own) {
              if (conn.own.lid && signalStore && !signalStore.isClosed()) {
                signalStore.upsertLidPnMappings([{ pn: conn.own.id, lid: conn.own.lid }]);
              }
              const ownIdentity = conn.own;
              await enqueueOrderedTask(() => {
                const profileEvents = mapper?.mapAccountProfile(ownIdentity, connectedAt) ?? [];
                enqueueEventsInOrder(profileEvents);
              });
            }
            await shell.setState({
              status: isEffectiveCapturePaused() ? "paused" : "connected",
              ...(isEffectiveCapturePaused()
                ? { statusDetail: localCapturePaused ? "user_paused" : "capture_disabled" }
                : { statusDetail: undefined }),
              accountLabel: conn.own?.name ?? conn.own?.id,
            });
            emitUiState();
            return;
          }

          if (conn.state === "reconnecting") {
            baileysConnected = false;
            prefsStore?.markOfflineIfUnset(new Date(now()).toISOString());
            if (!isEffectiveCapturePaused()) {
              await shell.setState({ status: "reconnecting" });
            }
            emitUiState();
            return;
          }

          if (conn.loggedOut) {
            baileysConnected = false;
            baileysRunning = false;
            pairingState = "requires_reconnect";
            qrDataUrl = null;
            pairingCode = null;
            prefsStore?.markOfflineIfUnset(new Date(now()).toISOString());
            // Preserve offline spool while resetting WhatsApp auth state for clean re-pair.
            if (signalStore && !signalStore.isClosed()) {
              signalStore.clearWhatsAppAuthState();
            }
            if (store && !store.isClosed()) {
              const meta = store.getInstallationMetadata();
              if (meta) {
                store.upsertInstallationMetadata({
                  ...meta,
                  authState: "requires_reconnect",
                });
              }
            }
            await shell.setState({
              status: "requires_reconnect",
              statusDetail: "whatsapp_logged_out",
            });
            options.onRequiresReconnect?.("whatsapp_logged_out");
            emitUiState();
            return;
          }

          if (conn.state === "closed") {
            baileysConnected = false;
            if (!conn.restartRequired && typeof conn.statusCode === "number") {
              lastError = sanitizeErrorCode(`wa_connection_closed_${conn.statusCode}`);
            }
            prefsStore?.markOfflineIfUnset(new Date(now()).toISOString());
            emitUiState();
          }
        },
        onHistorySet: async (hist) => {
          if (!mapper) return;
          const fallbackIso = new Date(now()).toISOString();
          const discovered: Array<{
            externalId: string;
            type: "direct" | "group" | "broadcast";
            title?: string | null;
            lastActivityIso?: string;
          }> = [];
          for (const chat of hist.chats) {
            if (!chat.id || isJidStatusBroadcast(chat.id)) continue;
            const id = jidNormalizedUser(chat.id);
            const title =
              (chat as { name?: string | null; subject?: string | null }).name ??
              (chat as { subject?: string | null }).subject ??
              null;
            discovered.push({
              externalId: id,
              type: resolveWhatsAppConversationType(id),
              title,
              lastActivityIso: decodeNumericTimestampIso(chat.conversationTimestamp, fallbackIso),
            });
          }
          for (const contact of hist.contacts) {
            if (!contact.id || isJidStatusBroadcast(contact.id)) continue;
            const id = jidNormalizedUser(contact.id);
            if (resolveWhatsAppConversationType(id) !== "direct") continue;
            const title = contact.name ?? contact.notify ?? null;
            if (!title) continue;
            discovered.push({
              externalId: id,
              type: "direct",
              title,
              lastActivityIso: fallbackIso,
            });
          }
          for (const msg of hist.messages) {
            const remote = msg.key?.remoteJid;
            if (!remote || isJidStatusBroadcast(remote)) continue;
            const id = jidNormalizedUser(remote);
            discovered.push({
              externalId: id,
              type: resolveWhatsAppConversationType(id),
              lastActivityIso: decodeNumericTimestampIso(msg.messageTimestamp, fallbackIso),
            });
          }
          recordDiscoveredChats(discovered);

          await enqueueOrderedTask(async (targetEpoch) => {
            if (!mapper) return;
            const events = mapper.mapHistorySet(hist);
            const descriptors = hist.messages.flatMap((msg) =>
              extractDownloadableMediaFromWAMessage(msg),
            );
            await resolveAndEnqueueBatch(events, descriptors, targetEpoch);
          });
        },
        onMessagesUpsert: async (upsert) => {
          if (!mapper) return;
          const fallbackIso = new Date(now()).toISOString();
          const discovered: Array<{
            externalId: string;
            type: "direct" | "group" | "broadcast";
            title?: string | null;
            lastActivityIso?: string;
          }> = [];
          for (const msg of upsert.messages) {
            const remoteJid = msg.key?.remoteJid;
            if (remoteJid && !isJidStatusBroadcast(remoteJid)) {
              const normalized = jidNormalizedUser(remoteJid);
              discovered.push({
                externalId: normalized,
                type: resolveWhatsAppConversationType(normalized),
                lastActivityIso: decodeNumericTimestampIso(msg.messageTimestamp, fallbackIso),
              });
              if (normalized.endsWith("@g.us") || normalized.endsWith("@newsletter")) {
                void ensureConversationMetadataEnriched(normalized);
              }
            }
          }
          recordDiscoveredChats(discovered);
          prefsStore?.recordLastSeen(fallbackIso);

          await enqueueOrderedTask(async (targetEpoch) => {
            if (!mapper) return;
            const events: IngestEvent[] = [];
            const descriptors: DownloadableMediaDescriptor[] = [];
            for (const msg of upsert.messages) {
              events.push(...mapper.mapWAMessage(msg));
              descriptors.push(...extractDownloadableMediaFromWAMessage(msg));
            }
            await resolveAndEnqueueBatch(events, descriptors, targetEpoch);
          });
        },
        onMessagesUpdate: async (updates) => {
          if (!mapper) return;
          await enqueueOrderedTask(async (targetEpoch) => {
            if (!mapper) return;
            const events = mapper.mapMessagesUpdate(updates);
            const descriptors = updates.flatMap((u) =>
              extractDownloadableMediaFromWAMessageUpdate(u),
            );
            await resolveAndEnqueueBatch(events, descriptors, targetEpoch);
          });
        },
        onMessagesDelete: async (deletion) => {
          if (!mapper) return;
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            enqueueEventsInOrder(mapper.mapMessagesDelete(deletion));
          });
        },
        onMessagesReaction: async (reactions) => {
          if (!mapper) return;
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            enqueueEventsInOrder(mapper.mapMessagesReaction(reactions));
          });
        },
        onChatsUpsert: async (chats) => {
          if (!mapper) return;
          const fallbackIso = new Date(now()).toISOString();
          recordDiscoveredChats(
            chats
              .filter((c) => Boolean(c.id) && !isJidStatusBroadcast(c.id!))
              .map((c) => {
                const id = jidNormalizedUser(c.id!);
                const title =
                  (c as { name?: string | null; subject?: string | null }).name ??
                  (c as { subject?: string | null }).subject ??
                  null;
                return {
                  externalId: id,
                  type: resolveWhatsAppConversationType(id),
                  title,
                  lastActivityIso: decodeNumericTimestampIso(c.conversationTimestamp, fallbackIso),
                };
              }),
          );
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            enqueueEventsInOrder(mapper.mapChats(chats));
          });
        },
        onChatsUpdate: async (chats) => {
          if (!mapper) return;
          const fallbackIso = new Date(now()).toISOString();
          recordDiscoveredChats(
            chats
              .filter((c) => Boolean(c.id) && !isJidStatusBroadcast(c.id!))
              .map((c) => {
                const id = jidNormalizedUser(c.id!);
                const title =
                  (c as { name?: string | null; subject?: string | null }).name ??
                  (c as { subject?: string | null }).subject ??
                  null;
                return {
                  externalId: id,
                  type: resolveWhatsAppConversationType(id),
                  title,
                  lastActivityIso: decodeNumericTimestampIso(c.conversationTimestamp, fallbackIso),
                };
              }),
          );
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            enqueueEventsInOrder(mapper.mapChats(chats));
          });
        },
        onContactsUpsert: async (contacts) => {
          if (!mapper) return;
          const fallbackIso = new Date(now()).toISOString();
          recordDiscoveredChats(
            contacts
              .filter((c) => Boolean(c.id) && !isJidStatusBroadcast(c.id!))
              .map((c) => {
                const id = jidNormalizedUser(c.id!);
                return {
                  externalId: id,
                  type: resolveWhatsAppConversationType(id),
                  title: c.name ?? c.notify ?? null,
                  lastActivityIso: fallbackIso,
                };
              }),
          );
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            enqueueEventsInOrder(mapper.mapContacts(contacts));
          });
        },
        onContactsUpdate: async (contacts) => {
          if (!mapper) return;
          const fallbackIso = new Date(now()).toISOString();
          recordDiscoveredChats(
            contacts
              .filter((c) => Boolean(c.id) && !isJidStatusBroadcast(c.id!))
              .map((c) => {
                const id = jidNormalizedUser(c.id!);
                return {
                  externalId: id,
                  type: resolveWhatsAppConversationType(id),
                  title: c.name ?? c.notify ?? null,
                  lastActivityIso: fallbackIso,
                };
              }),
          );
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            enqueueEventsInOrder(mapper.mapContacts(contacts));
          });
        },
        onGroupsUpsert: async (groups) => {
          if (!mapper) return;
          const fallbackIso = new Date(now()).toISOString();
          recordDiscoveredChats(
            groups
              .filter((g) => Boolean(g.id) && !isJidStatusBroadcast(g.id))
              .map((g) => ({
                externalId: jidNormalizedUser(g.id),
                type: "group" as const,
                title: g.subject ?? null,
                lastActivityIso: fallbackIso,
              })),
          );
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            enqueueEventsInOrder(mapper.mapGroups(groups));
          });
        },
        onGroupsUpdate: async (groups) => {
          if (!mapper) return;
          const fallbackIso = new Date(now()).toISOString();
          recordDiscoveredChats(
            groups
              .filter((g) => Boolean(g.id) && !isJidStatusBroadcast(g.id!))
              .map((g) => ({
                externalId: jidNormalizedUser(g.id!),
                type: "group" as const,
                title: g.subject ?? null,
                lastActivityIso: fallbackIso,
              })),
          );
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            enqueueEventsInOrder(mapper.mapGroups(groups));
          });
        },
        onGroupParticipantsUpdate: async (update) => {
          if (!mapper) return;
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            const evt = mapper.mapGroupParticipantsUpdate(update);
            if (evt) {
              enqueueEventsInOrder([evt]);
            }
          });
        },
        onLidMappingUpdate: async (mapping: LidPnMappingRecord) => {
          if (!mapper) return;
          await enqueueOrderedTask(() => {
            if (!mapper) return;
            enqueueEventsInOrder(mapper.mapLidMappings([mapping]));
          });
        },
        onError: (errorCode) => {
          lastError = sanitizeErrorCode(errorCode);
          options.onError?.(new Error(errorCode));
          emitUiState();
        },
      },
    });
  };

  const initializeSessionStoresAndRuntime = async (): Promise<void> => {
    sessionEpoch += 1;
    ingestChain = Promise.resolve();
    wiped = false;
    fs.mkdirSync(path.dirname(adapters.paths.dbPath), { recursive: true, mode: 0o700 });
    store = await EncryptedConnectorStore.open({
      dbPath: adapters.paths.dbPath,
      secretStore,
      now,
    });
    const openedStore = store;
    const originalSetPolicyCache = openedStore.setPolicyCache.bind(openedStore);
    openedStore.setPolicyCache = (etag, policy) => {
      originalSetPolicyCache(etag, policy);
      if (!wiped && !stopped && !openedStore.isClosed()) {
        lastPolicySyncAtIso = new Date(now()).toISOString();
        syncPolicyContext(policy);
        emitUiState();
      }
    };

    signalStore = await EncryptedSignalStore.open({
      store,
      secretStore,
      now,
    });

    prefsStore = new ConnectorPrefsStore({ store, now });
    const syncPrefs = prefsStore.getSyncSettings();
    localCapturePaused = syncPrefs.localCapturePaused;
    serverCapturePaused = false;
    baileysRunning = false;
    baileysConnected = false;
    pairingState = "idle";
    qrDataUrl = null;
    pairingCode = null;
    lastError = null;
    resolvedGroups.clear();
    resolvedNewsletters.clear();

    tokenProvider = options.personalToken
      ? new PersonalTokenProvider({
          token: options.personalToken,
          secretStore,
          requireMneviePrefix: false,
        })
      : new OAuthPkceTokenProvider({
          clientId,
          clientVersion,
          deviceKey,
          deviceName: adapters.info.deviceName,
          authBaseUrl,
          resourceUrl: baseUrl,
          secretStore,
          fetchImpl: options.fetchImpl,
          openBrowser: async (authorizeUrl) => {
            await adapters.openExternalUrl(authorizeUrl);
          },
        });

    const existingMeta = store.getInstallationMetadata();
    if (!existingMeta) {
      store.upsertInstallationMetadata({
        installationId: null,
        generation: 1,
        deviceKey,
        clientId,
        authState: options.personalToken ? "authenticated" : "signed_out",
      });
    }

    const initialWindow =
      options.syncWindow ??
      (syncPrefs.mode === "backfill"
        ? createBackfillSyncWindow(syncPrefs.backfillDays, { now: new Date(now()) })
        : createLiveSyncWindow(new Date(now())));

    mapper = new WhatsAppToIngestMapper({
      now,
      syncWindow: initialWindow,
      initialLidPnMappings: signalStore.getAllLidPnMappings(),
      onLidPnLearned: (learned) => {
        if (signalStore && !signalStore.isClosed()) {
          signalStore.upsertLidPnMappings(learned);
        }
      },
    });
    syncPolicyContext(store.getPolicyCache()?.policy ?? null);

    const runtimeShell: ConnectorShell = {
      start: () => shell.start(),
      getState: () => shell.getState(),
      showStatusPopover: () => shell.showStatusPopover(),
      hideStatusPopover: () => shell.hideStatusPopover(),
      refreshMenu: () => shell.refreshMenu(),
      dispose: () => shell.dispose(),
      setState: async (partial) => {
        if (isEffectiveCapturePaused() && partial.status === "connected") {
          return await shell.setState({
            ...partial,
            status: "paused",
            statusDetail: serverCapturePaused ? "capture_disabled" : "user_paused",
          });
        }
        return await shell.setState(partial);
      },
    };

    runtime = new ConnectorLifecycleRuntime({
      appId,
      clientVersion,
      baseUrl,
      store,
      tokenProvider,
      updater: adapters.updater,
      shell: runtimeShell,
      fetchImpl: options.fetchImpl,
      now,
      policyPollIntervalMs: options.policyPollIntervalMs,
      drainIntervalMs: options.drainIntervalMs,
      heartbeatIntervalMs: options.heartbeatIntervalMs,
      commandPollIntervalMs: options.commandPollIntervalMs,
      onPauseCapture: async () => {
        serverCapturePaused = true;
        emitUiState();
      },
      onResumeCapture: async () => {
        serverCapturePaused = false;
        if (localCapturePaused) {
          await shell.setState({ status: "paused", statusDetail: "user_paused" });
        } else if (
          !wiped &&
          !runtime?.isWiped() &&
          !runtime?.isAuthPaused() &&
          !runtime?.updateGate.isIngestionPaused()
        ) {
          const nextStatus: ConnectorShellStatus = baileysConnected
            ? "connected"
            : baileysRunning
              ? "reconnecting"
              : store?.getInstallationMetadata()?.authState === "requires_reconnect"
                ? "requires_reconnect"
                : "connected";
          await shell.setState({ status: nextStatus, statusDetail: undefined });
        }
        emitUiState();
      },
      onConfigChanged: async (policy) => {
        if (wiped || !store || store.isClosed()) return;
        lastPolicySyncAtIso = new Date(now()).toISOString();
        syncPolicyContext(policy);
        emitUiState();
      },
      onRequiresReconnect: async ({ errorCode, reason }) => {
        lastError = errorCode;
        prefsStore?.markOfflineIfUnset(new Date(now()).toISOString());
        options.onRequiresReconnect?.(reason);
        emitUiState();
      },
      onProviderUnlink: async (reason) => {
        const revoke = reason === "user_unlink" || reason === "disconnect" || reason === "purge";
        sessionEpoch += 1;
        ingestChain = Promise.resolve();
        baileysConnected = false;
        baileysRunning = false;
        if (bridge) {
          try {
            await bridge.stop(revoke);
          } catch {
            // Best-effort worker shutdown during wipe.
          }
          bridge.dispose();
          bridge = null;
        }
        if (signalStore && !signalStore.isClosed()) {
          signalStore.close();
        }
      },
      onWiped: async (params) => {
        wiped = true;
        localCapturePaused = false;
        serverCapturePaused = false;
        takeoverDisplaced = params.takeover;
        qrDataUrl = null;
        pairingCode = null;
        pairingState = "idle";
        lastError = params.takeover
          ? "Active on another computer"
          : params.reason === "user_unlink"
            ? null
            : params.reason;
        options.onWiped?.(params);
        emitUiState();
      },
      onError: (err) => {
        lastError = sanitizeErrorCode(err);
        options.onError?.(err);
        emitUiState();
      },
    });

    bridge = createBridgeInstance();

    if (options.personalToken || (await tokenProvider.getStatus()) === "authenticated") {
      await runtime.start();
      if (!wiped && !runtime.isWiped() && !store.isClosed()) {
        lastPolicySyncAtIso = new Date(now()).toISOString();
        syncPolicyContext(store.getPolicyCache()?.policy ?? null);
        if (isEffectiveCapturePaused()) {
          await shell.setState({
            status: "paused",
            statusDetail: serverCapturePaused ? "capture_disabled" : "user_paused",
          });
        }
      }
    }
  };

  await initializeSessionStoresAndRuntime();

  const ensureRiskDisclosureAccepted = (): void => {
    if (!prefsStore || !prefsStore.isRiskDisclosureAccepted()) {
      throw new Error(
        "WhatsApp unofficial-protocol account risk disclosure must be accepted before pairing.",
      );
    }
  };

  const startBaileys = async (startOpts?: { pairingCodeMode?: boolean }): Promise<void> => {
    ensureRiskDisclosureAccepted();
    if (
      stopped ||
      wiped ||
      !bridge ||
      !store ||
      store.isClosed() ||
      !signalStore ||
      signalStore.isClosed() ||
      runtime?.isWiped()
    ) {
      throw new Error("WhatsApp connector service is stopped or wiped.");
    }
    currentPairingCodeMode = startOpts?.pairingCodeMode ?? false;
    qrDataUrl = null;
    pairingCode = null;
    pairingState = "idle";
    lastError = null;
    await bridge.waitUntilReady();
    const credsJson = signalStore.loadCredsJson();
    await bridge.start(credsJson, { pairingCodeMode: currentPairingCodeMode });
    baileysRunning = true;
    emitUiState();
  };

  const requestPairingCode = async (phoneNumber: string): Promise<string> => {
    ensureRiskDisclosureAccepted();
    if (
      stopped ||
      wiped ||
      !bridge ||
      !store ||
      store.isClosed() ||
      !signalStore ||
      signalStore.isClosed() ||
      runtime?.isWiped()
    ) {
      throw new Error("Baileys worker bridge is not initialized.");
    }
    const digits = phoneNumber.replace(/\D/g, "");
    if (digits.length < 7 || digits.length > 15) {
      throw new Error("Phone number must contain 7 to 15 digits (E.164 format).");
    }
    if (!baileysRunning || !currentPairingCodeMode) {
      if (baileysRunning) {
        await bridge.stop(false).catch(() => {});
        baileysRunning = false;
      }
      await startBaileys({ pairingCodeMode: true });
    }
    const code = await bridge.requestPairingCode(digits);
    pairingCode = code;
    pairingState = "code_ready";
    qrDataUrl = null;
    emitUiState();
    return code;
  };

  const relinkWhatsApp = async (relinkOpts?: { pairingCodeMode?: boolean }): Promise<void> => {
    ensureRiskDisclosureAccepted();
    if (
      stopped ||
      wiped ||
      !bridge ||
      !signalStore ||
      signalStore.isClosed() ||
      !store ||
      store.isClosed() ||
      runtime?.isWiped()
    ) {
      throw new Error("WhatsApp connector service is stopped or wiped.");
    }
    if (baileysRunning) {
      await bridge.stop(false).catch(() => {});
      baileysRunning = false;
    }
    baileysConnected = false;
    signalStore.clearWhatsAppAuthState();
    applySyncWindowFromPrefs();
    const meta = store.getInstallationMetadata();
    if (meta) {
      store.upsertInstallationMetadata({
        ...meta,
        authState:
          (await tokenProvider?.getStatus()) === "authenticated" ? "authenticated" : meta.authState,
      });
    }
    await startBaileys(relinkOpts);
  };

  const acceptRiskDisclosure = async (): Promise<WhatsAppControlUiState> => {
    if (stopped) {
      throw new Error("WhatsApp connector service is stopped.");
    }
    if (takeoverDisplaced) {
      throw new Error("Installation is active on another computer. Take over here first.");
    }
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      await initializeSessionStoresAndRuntime();
    }
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      throw new Error("Preferences store is unavailable.");
    }
    prefsStore.acceptRiskDisclosure();
    emitUiState();
    return buildUiState();
  };

  const signInMnevie = async (): Promise<WhatsAppControlUiState> => {
    if (wiped || !runtime || runtime.isWiped() || !store || store.isClosed()) {
      return await takeOverHere();
    }
    if (tokenProvider instanceof OAuthPkceTokenProvider) {
      await tokenProvider.signIn();
    }
    const meta = store.getInstallationMetadata();
    if (meta) {
      store.upsertInstallationMetadata({
        ...meta,
        authState: "authenticated",
      });
    }
    if (runtime.isAuthPaused()) {
      await runtime.resumeAfterReconnect();
    } else {
      await runtime.start();
    }
    if (!wiped && !runtime.isWiped() && !store.isClosed()) {
      lastPolicySyncAtIso = new Date(now()).toISOString();
      syncPolicyContext(store.getPolicyCache()?.policy ?? null);
      if (isEffectiveCapturePaused()) {
        await shell.setState({
          status: "paused",
          statusDetail: serverCapturePaused ? "capture_disabled" : "user_paused",
        });
      }
    }
    emitUiState();
    return buildUiState();
  };

  const takeOverHere = async (): Promise<WhatsAppControlUiState> => {
    if (!wiped && runtime && !runtime.isWiped() && !store?.isClosed()) {
      return await signInMnevie();
    }
    wiped = false;
    takeoverDisplaced = false;
    await initializeSessionStoresAndRuntime();
    if (tokenProvider instanceof OAuthPkceTokenProvider) {
      await tokenProvider.signIn();
    }
    if (!wiped && store && !store.isClosed()) {
      const meta = store.getInstallationMetadata();
      if (meta) {
        store.upsertInstallationMetadata({
          ...meta,
          authState: "authenticated",
        });
      }
    }
    if (!wiped && runtime && !runtime.isWiped()) {
      await runtime.start();
      if (!wiped && !runtime.isWiped() && store && !store.isClosed()) {
        lastPolicySyncAtIso = new Date(now()).toISOString();
        syncPolicyContext(store.getPolicyCache()?.policy ?? null);
      }
    }
    emitUiState();
    return buildUiState();
  };

  const setSyncSettings = async (input: {
    mode: "live" | "backfill";
    backfillDays?: number;
  }): Promise<WhatsAppControlUiState> => {
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      throw new Error("Preferences store is unavailable.");
    }
    prefsStore.setSyncSettings({
      mode: input.mode,
      ...(input.backfillDays !== undefined ? { backfillDays: input.backfillDays } : {}),
    });
    applySyncWindowFromPrefs();
    emitUiState();
    return buildUiState();
  };

  const setLocalFilterMode = async (
    filterMode: "opt_out" | "opt_in",
  ): Promise<WhatsAppControlUiState> => {
    if (
      wiped ||
      !prefsStore ||
      !store ||
      store.isClosed() ||
      !signalStore ||
      signalStore.isClosed() ||
      runtime?.isWiped()
    ) {
      throw new Error("Preferences store is unavailable.");
    }
    prefsStore.setLocalFilterMode(filterMode);
    syncPolicyContext(store.getPolicyCache()?.policy ?? null);
    emitUiState();
    return buildUiState();
  };

  const toggleChatExcluded = async (
    externalId: string,
    excluded: boolean,
  ): Promise<WhatsAppControlUiState> => {
    if (
      wiped ||
      !prefsStore ||
      !store ||
      store.isClosed() ||
      !signalStore ||
      signalStore.isClosed() ||
      runtime?.isWiped()
    ) {
      throw new Error("Store is unavailable.");
    }
    const normalizedId = jidNormalizedUser(externalId);
    prefsStore.setChatExcluded(normalizedId, excluded);
    syncPolicyContext(store.getPolicyCache()?.policy ?? null);

    if (excluded) {
      signalStore.purgeExcludedConversationFromSpool(normalizedId);
      const catalogEntry = prefsStore
        .listChatCatalog()
        .find((entry) => entry.externalId === normalizedId);
      const convType = catalogEntry?.type ?? resolveWhatsAppConversationType(normalizedId);
      const title = catalogEntry?.title ?? mapper?.getChatTitle(normalizedId);
      const excludedEvent: ConversationUpsertedEvent = {
        sourceEventId: `wa_conv_excl:${normalizedId}:${title ?? ""}:${now()}`,
        kind: "conversation.upserted",
        occurredAt: new Date(now()).toISOString(),
        mode: "live",
        conversation: {
          externalId: normalizedId,
          type: convType,
          ...(title ? { title } : {}),
        },
        excluded: true,
      };
      if (runtime && !stopped && !wiped && !runtime.isWiped() && !store.isClosed()) {
        runtime.enqueueEvent(excludedEvent);
      }
    } else if (mapper) {
      const catalogEntry = prefsStore
        .listChatCatalog()
        .find((entry) => entry.externalId === normalizedId);
      const title = catalogEntry?.title ?? mapper.getChatTitle(normalizedId);
      const includeEvents = mapper.mapChats([{ id: normalizedId, name: title ?? undefined }]);
      enqueueEventsInOrder(includeEvents);
    }

    emitUiState();
    return buildUiState();
  };

  const toggleChatAttachments = async (
    externalId: string,
    enabled: boolean,
  ): Promise<WhatsAppControlUiState> => {
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      throw new Error("Store is unavailable.");
    }
    const normalizedId = jidNormalizedUser(externalId);
    if (enabled && mapper?.isConversationExcluded(normalizedId)) {
      throw new Error("Cannot enable attachments for an excluded chat.");
    }
    prefsStore.setChatAttachmentsEnabled(normalizedId, enabled);
    syncPolicyContext(store.getPolicyCache()?.policy ?? null);
    emitUiState();
    return buildUiState();
  };

  const pauseCapture = async (): Promise<WhatsAppControlUiState> => {
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      throw new Error("Store is unavailable.");
    }
    localCapturePaused = true;
    prefsStore.setSyncSettings({ localCapturePaused: true });
    await shell.setState({
      status: "paused",
      statusDetail: serverCapturePaused ? "capture_disabled" : "user_paused",
    });
    if (runtime && !wiped && !runtime.isWiped()) {
      await runtime.heartbeatLoop.sendHeartbeatNow("paused", "user_paused").catch(() => {});
    }
    emitUiState();
    return buildUiState();
  };

  const resumeCapture = async (): Promise<WhatsAppControlUiState> => {
    if (wiped || !prefsStore || !store || store.isClosed() || runtime?.isWiped()) {
      throw new Error("Store is unavailable.");
    }
    localCapturePaused = false;
    prefsStore.setSyncSettings({ localCapturePaused: false });
    const baseStatus: ConnectorShellStatus = baileysConnected
      ? "connected"
      : baileysRunning
        ? "reconnecting"
        : store.getInstallationMetadata()?.authState === "requires_reconnect"
          ? "requires_reconnect"
          : "connected";
    const updateBlocked = Boolean(runtime?.updateGate.isIngestionPaused());
    const nextStatus: ConnectorShellStatus = updateBlocked
      ? "update_required"
      : isEffectiveCapturePaused()
        ? "paused"
        : baseStatus;
    const nextStatusDetail =
      nextStatus === "update_required"
        ? "connector_too_old"
        : nextStatus === "paused" && serverCapturePaused
          ? "capture_disabled"
          : undefined;
    await shell.setState({ status: nextStatus, statusDetail: nextStatusDetail });
    if (runtime && !wiped && !runtime.isWiped() && !store.isClosed()) {
      if (!isEffectiveCapturePaused() && !updateBlocked) {
        await runtime.drainNow().catch(() => {});
      }
      if (!wiped && !runtime.isWiped() && !store.isClosed()) {
        await runtime.heartbeatLoop
          .sendHeartbeatNow(
            nextStatus === "update_required" || nextStatus === "paused"
              ? "paused"
              : nextStatus === "requires_reconnect"
                ? "requires_reconnect"
                : "connected",
            nextStatus === "paused" && serverCapturePaused ? "capture_disabled" : undefined,
          )
          .catch(() => {});
      }
    }
    emitUiState();
    return buildUiState();
  };

  const refreshPolicy = async (): Promise<WhatsAppControlUiState> => {
    if (wiped || !runtime || runtime.isWiped() || !store || store.isClosed()) {
      return buildUiState();
    }
    const res = await runtime.syncPolicyNow();
    if (res.halted || wiped || runtime.isWiped() || !store || store.isClosed()) {
      return buildUiState();
    }
    lastPolicySyncAtIso = new Date(now()).toISOString();
    syncPolicyContext(res.policy ?? store.getPolicyCache()?.policy ?? null);
    emitUiState();
    return buildUiState();
  };

  const checkForUpdates = async (): Promise<WhatsAppControlUiState> => {
    await adapters.updater.checkForUpdates();
    emitUiState();
    return buildUiState();
  };

  const downloadAndInstallUpdate = async (): Promise<WhatsAppControlUiState> => {
    if (adapters.updater.downloadAndInstall) {
      await adapters.updater.downloadAndInstall();
    }
    emitUiState();
    return buildUiState();
  };

  const quitAndInstallUpdate = (): void => {
    adapters.updater.quitAndInstall();
  };

  const exportDiagnostics = async (): Promise<ExportDiagnosticsResult> => {
    if (!runtime) {
      throw new Error("Runtime not initialized.");
    }
    const snapshot = runtime.getDiagnosticsSnapshot(deviceKey);
    const filePath = writeDiagnosticsFile(snapshot);
    return { snapshot, filePath };
  };

  if (options.autoStartWorker) {
    await startBaileys();
  }

  return {
    acquired: true,
    get store() {
      return store;
    },
    get signalStore() {
      return signalStore;
    },
    get prefsStore() {
      return prefsStore;
    },
    get runtime() {
      return runtime;
    },
    get bridge() {
      return bridge;
    },
    get mapper() {
      return mapper;
    },
    get shell() {
      return shell;
    },
    get tokenProvider() {
      return tokenProvider;
    },
    get adapters() {
      return adapters;
    },
    startBaileys,
    requestPairingCode,
    relinkWhatsApp,
    acceptRiskDisclosure,
    signInMnevie,
    setSyncSettings,
    setLocalFilterMode,
    toggleChatExcluded,
    toggleChatAttachments,
    isConversationAttachmentsEnabled: (remoteJid: string) =>
      mapper ? mapper.isConversationAttachmentsEnabled(remoteJid) : false,
    pauseCapture,
    resumeCapture,
    disconnectAndUnlink: disconnectAndUnlinkInternal,
    takeOverHere,
    refreshPolicy,
    checkForUpdates,
    downloadAndInstallUpdate,
    quitAndInstallUpdate,
    exportDiagnostics,
    openWebChannelSettings: async () => {
      await adapters.openExternalUrl(webChannelSettingsUrl);
    },
    getUiState: buildUiState,
    onStateChanged: (listener) => {
      uiListeners.add(listener);
      return () => {
        uiListeners.delete(listener);
      };
    },
    setWindowOpener: (opener) => {
      windowOpener = opener;
    },
    stop: async () => {
      if (stopped) return;
      stopped = true;
      sessionEpoch += 1;
      ingestChain = Promise.resolve();
      baileysConnected = false;
      baileysRunning = false;
      uiListeners.clear();
      if (bridge) {
        try {
          await bridge.stop(false);
        } catch {
          // Ignore shutdown errors.
        }
        bridge.dispose();
        bridge = null;
      }
      runtime?.stop();
      if (signalStore && !signalStore.isClosed()) {
        signalStore.close();
      }
      if (store && !store.isClosed()) {
        store.close();
      }
      shell.dispose();
    },
  };
}

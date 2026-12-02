import fs from "node:fs";
import path from "node:path";
import { INGESTION_API_BASE_URL, type IngestEvent, type InstallationPolicyResponse } from "@mnevie/ingestion-protocol";
import {
  DEFAULT_AUTH_BASE_URL,
  OAuthPkceTokenProvider,
  PersonalTokenProvider,
  type TokenProvider,
} from "@mnevie/connector-kit/auth";
import {
  createElectronPlatformAdapters,
  getPlatformInfo,
  isElectronRuntime,
  whenElectronReady,
  type PlatformAdapters,
  type SecretStore,
} from "@mnevie/connector-kit/platform";
import { ConnectorLifecycleRuntime } from "@mnevie/connector-kit/runtime";
import { createConnectorShell, type ConnectorShell } from "@mnevie/connector-kit/shell";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import { jidNormalizedUser } from "@whiskeysockets/baileys";
import {
  WhatsAppToIngestMapper,
  createLiveSyncWindow,
  type SyncWindowConfig,
} from "../mapper/wa-to-ingest.js";
import {
  EncryptedSignalStore,
  type LidPnMappingRecord,
} from "../store/signal-store.js";
import type { WorkerTransport } from "../worker/ipc-protocol.js";
import {
  BaileysWorkerBridge,
  createElectronUtilityProcessTransport,
} from "../worker/electron-worker-host.js";

export const WHATSAPP_CONNECTOR_APP_NAME = "Mnevie WhatsApp Connector" as const;
export const WHATSAPP_CONNECTOR_APP_ID = "com.mnevie.whatsapp-connector" as const;
export const WHATSAPP_CONNECTOR_CLIENT_ID = "mnevie-whatsapp-connector" as const;
export const WHATSAPP_CONNECTOR_VERSION = "0.1.0" as const;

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
  onQr?: (qr: string) => void;
  onRequiresReconnect?: (reason: string) => void;
  onWiped?: (params: { reason: string; takeover: boolean }) => void;
  onError?: (err: unknown) => void;
}

export interface WhatsAppConnectorServiceHandle {
  acquired: boolean;
  store: EncryptedConnectorStore | null;
  signalStore: EncryptedSignalStore | null;
  runtime: ConnectorLifecycleRuntime | null;
  bridge: BaileysWorkerBridge | null;
  mapper: WhatsAppToIngestMapper | null;
  shell: ConnectorShell | null;
  tokenProvider: TokenProvider | null;
  startBaileys(): Promise<void>;
  requestPairingCode(phoneNumber: string): Promise<string>;
  stop(): Promise<void>;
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
  const now = options.now ?? (() => Date.now());

  const electronActive = isElectronRuntime();
  if (electronActive && !options.adapters) {
    await whenElectronReady();
  }

  const adapters =
    options.adapters ??
    createElectronPlatformAdapters({
      appSubdir: "whatsapp-connector",
      userDataDir: options.userDataDir,
      clientVersion,
    });
  const secretStore = options.secretStore ?? adapters.secretStore;

  let store: EncryptedConnectorStore | null = null;
  let signalStore: EncryptedSignalStore | null = null;
  let runtime: ConnectorLifecycleRuntime | null = null;
  let bridge: BaileysWorkerBridge | null = null;
  let mapper: WhatsAppToIngestMapper | null = null;
  let capturePaused = false;
  let stopped = false;

  const shell = createConnectorShell({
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
      getDiagnosticsSnapshot: () => {
        if (!runtime) {
          throw new Error("Runtime not initialized.");
        }
        return runtime.getDiagnosticsSnapshot(deviceKey);
      },
      onUnlink: async () => {
        if (runtime) {
          await runtime.executeWipe({ reason: "user_unlink", takeover: false });
        }
      },
    },
  });

  const lockResult = await shell.start();
  if (!lockResult.singleInstanceAcquired) {
    shell.dispose();
    return {
      acquired: false,
      store: null,
      signalStore: null,
      runtime: null,
      bridge: null,
      mapper: null,
      shell: null,
      tokenProvider: null,
      startBaileys: async () => {},
      requestPairingCode: async () => {
        throw new Error("Duplicate instance");
      },
      stop: async () => {},
    };
  }

  fs.mkdirSync(path.dirname(adapters.paths.dbPath), { recursive: true, mode: 0o700 });
  store = await EncryptedConnectorStore.open({
    dbPath: adapters.paths.dbPath,
    secretStore,
    now,
  });

  signalStore = await EncryptedSignalStore.open({
    store,
    secretStore,
    now,
  });

  const tokenProvider: TokenProvider = options.personalToken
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

  const syncPolicyContext = (policy: InstallationPolicyResponse | null): void => {
    if (!mapper) return;
    if (!policy) {
      mapper.setPolicy({});
      return;
    }
    mapper.setPolicy({
      excludedConversationIds: policy.excludedConversationIds,
      filterMode: policy.filterMode,
      syncFrom: policy.syncFrom,
      lateArrivalThresholdSec: policy.lateArrivalThresholdSec,
    });
  };

  mapper = new WhatsAppToIngestMapper({
    now,
    syncWindow: options.syncWindow ?? createLiveSyncWindow(new Date(now())),
    initialLidPnMappings: signalStore.getAllLidPnMappings(),
    onLidPnLearned: (learned) => {
      if (signalStore && !signalStore.isClosed()) {
        signalStore.upsertLidPnMappings(learned);
      }
    },
  });
  syncPolicyContext(store.getPolicyCache()?.policy ?? null);

  const enqueueEventsInOrder = (events: readonly IngestEvent[]): void => {
    if (!runtime || capturePaused || stopped || runtime.isWiped() || store?.isClosed()) {
      return;
    }
    for (const evt of events) {
      runtime.enqueueEvent(evt);
    }
  };

  const resolvedGroups = new Set<string>();
  const resolvedNewsletters = new Set<string>();

  const ensureConversationMetadataEnriched = async (jid: string): Promise<void> => {
    if (!bridge || !mapper || capturePaused || stopped) return;
    const normalized = jidNormalizedUser(jid);
    if (normalized.endsWith("@g.us") && !resolvedGroups.has(normalized)) {
      resolvedGroups.add(normalized);
      try {
        const meta = await bridge.getGroupMetadata(normalized);
        if (meta) {
          const events = mapper.mapGroups([
            {
              id: meta.jid,
              subject: meta.subject ?? undefined,
              participants: meta.participantJids.map((id) => ({ id, admin: null })),
            },
          ]);
          enqueueEventsInOrder(events);
        }
      } catch {
        resolvedGroups.delete(normalized);
      }
    } else if (normalized.endsWith("@newsletter") && !resolvedNewsletters.has(normalized)) {
      resolvedNewsletters.add(normalized);
      try {
        const meta = await bridge.getNewsletterMetadata(normalized);
        if (meta?.name) {
          const events = mapper.mapChats([{ id: meta.jid, name: meta.name }]);
          enqueueEventsInOrder(events);
        }
      } catch {
        resolvedNewsletters.delete(normalized);
      }
    }
  };

  runtime = new ConnectorLifecycleRuntime({
    appId,
    clientVersion,
    baseUrl,
    store,
    tokenProvider,
    updater: adapters.updater,
    shell,
    fetchImpl: options.fetchImpl,
    now,
    policyPollIntervalMs: options.policyPollIntervalMs,
    drainIntervalMs: options.drainIntervalMs,
    heartbeatIntervalMs: options.heartbeatIntervalMs,
    commandPollIntervalMs: options.commandPollIntervalMs,
    onPauseCapture: async () => {
      capturePaused = true;
    },
    onResumeCapture: async () => {
      capturePaused = false;
    },
    onConfigChanged: async (policy) => {
      syncPolicyContext(policy);
    },
    onRequiresReconnect: async ({ reason }) => {
      options.onRequiresReconnect?.(reason);
    },
    onProviderUnlink: async (reason) => {
      const revoke = reason === "user_unlink" || reason === "disconnect" || reason === "purge";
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
      options.onWiped?.(params);
    },
    onError: options.onError,
  });

  const transportFactory =
    options.createWorkerTransport ?? (() => createElectronUtilityProcessTransport());

  bridge = new BaileysWorkerBridge({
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
        options.onQr?.(qr);
      },
      onConnection: async (conn) => {
        if (stopped) return;
        if (conn.state === "open") {
          const connectedAt = conn.connectedAtIso ? new Date(conn.connectedAtIso) : new Date(now());
          if (!options.syncWindow) {
            mapper?.setSyncWindow(createLiveSyncWindow(connectedAt));
          }
          if (signalStore && !signalStore.isClosed()) {
            const existingSyncMeta = signalStore.getSyncMeta();
            if (!existingSyncMeta) {
              const currentWindow = mapper?.getSyncWindow();
              signalStore.setSyncMeta({
                connectedAtIso: connectedAt.toISOString(),
                syncWindowMode: currentWindow?.mode ?? "live",
              });
            }
          }
          if (conn.own) {
            if (conn.own.lid && signalStore && !signalStore.isClosed()) {
              signalStore.upsertLidPnMappings([{ pn: conn.own.id, lid: conn.own.lid }]);
            }
            const profileEvents = mapper?.mapAccountProfile(conn.own, connectedAt) ?? [];
            enqueueEventsInOrder(profileEvents);
          }
          await shell.setState({
            status: "connected",
            accountLabel: conn.own?.name ?? conn.own?.id,
          });
          return;
        }

        if (conn.state === "reconnecting") {
          await shell.setState({ status: "reconnecting" });
          return;
        }

        if (conn.loggedOut) {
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
        }
      },
      onHistorySet: async (hist) => {
        if (!mapper) return;
        const events = mapper.mapHistorySet(hist);
        enqueueEventsInOrder(events);
      },
      onMessagesUpsert: async (upsert) => {
        if (!mapper) return;
        const events: IngestEvent[] = [];
        for (const msg of upsert.messages) {
          const remoteJid = msg.key?.remoteJid;
          if (remoteJid && (remoteJid.endsWith("@g.us") || remoteJid.endsWith("@newsletter"))) {
            void ensureConversationMetadataEnriched(remoteJid);
          }
          events.push(...mapper.mapWAMessage(msg));
        }
        enqueueEventsInOrder(events);
      },
      onMessagesUpdate: async (updates) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapMessagesUpdate(updates));
      },
      onMessagesDelete: async (deletion) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapMessagesDelete(deletion));
      },
      onMessagesReaction: async (reactions) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapMessagesReaction(reactions));
      },
      onChatsUpsert: async (chats) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapChats(chats));
      },
      onChatsUpdate: async (chats) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapChats(chats));
      },
      onContactsUpsert: async (contacts) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapContacts(contacts));
      },
      onContactsUpdate: async (contacts) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapContacts(contacts));
      },
      onGroupsUpsert: async (groups) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapGroups(groups));
      },
      onGroupsUpdate: async (groups) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapGroups(groups));
      },
      onGroupParticipantsUpdate: async (update) => {
        if (!mapper) return;
        const evt = mapper.mapGroupParticipantsUpdate(update);
        if (evt) {
          enqueueEventsInOrder([evt]);
        }
      },
      onLidMappingUpdate: async (mapping: LidPnMappingRecord) => {
        if (!mapper) return;
        enqueueEventsInOrder(mapper.mapLidMappings([mapping]));
      },
      onError: (errorCode) => {
        options.onError?.(new Error(errorCode));
      },
    },
  });

  if (options.personalToken || (await tokenProvider.getStatus()) === "authenticated") {
    await runtime.start();
  }

  const startBaileys = async (): Promise<void> => {
    if (!bridge || !signalStore || signalStore.isClosed()) {
      throw new Error("WhatsApp connector service is stopped or wiped.");
    }
    await bridge.waitUntilReady();
    const credsJson = signalStore.loadCredsJson();
    await bridge.start(credsJson);
  };

  if (options.autoStartWorker) {
    await startBaileys();
  }

  return {
    acquired: true,
    store,
    signalStore,
    runtime,
    bridge,
    mapper,
    shell,
    tokenProvider,
    startBaileys,
    requestPairingCode: async (phoneNumber: string) => {
      if (!bridge) {
        throw new Error("Baileys worker bridge is not initialized.");
      }
      return await bridge.requestPairingCode(phoneNumber);
    },
    stop: async () => {
      if (stopped) return;
      stopped = true;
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

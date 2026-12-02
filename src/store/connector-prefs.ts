import { z } from "zod";
import { isJidStatusBroadcast, jidNormalizedUser } from "@whiskeysockets/baileys";
import type { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import {
  MAX_BACKFILL_DAYS,
  MIN_BACKFILL_DAYS,
  type WhatsAppConversationType,
} from "../mapper/wa-to-ingest.js";
import type { RiskDisclosureState, SyncSettingsState } from "../ui/ipc-types.js";

export const WA_APP_PREFS_NAMESPACE = "wa_app_prefs" as const;
export const WA_CHAT_CATALOG_NAMESPACE = "wa_chat_catalog" as const;

export const RISK_DISCLOSURE_KEY = "risk_disclosure" as const;
export const SYNC_SETTINGS_KEY = "sync_settings" as const;
export const LOCAL_FILTER_POLICY_KEY = "local_filter_policy" as const;
export const RUNTIME_ACTIVITY_KEY = "runtime_activity" as const;
export const CHAT_CATALOG_KEY = "chats_v1" as const;

export const RISK_DISCLOSURE_VERSION = "2026-12-01" as const;
export const MAX_CHAT_CATALOG_ENTRIES = 2_000;
export const OFFLINE_NUDGE_THRESHOLD_MS = 24 * 60 * 60 * 1000;

export const RiskDisclosureStateSchema: z.ZodType<RiskDisclosureState> = z.object({
  accepted: z.boolean(),
  version: z.string().min(1),
  acceptedAtIso: z.string().nullable(),
});

export const SyncSettingsStateSchema: z.ZodType<SyncSettingsState> = z.object({
  mode: z.enum(["live", "backfill"]),
  backfillDays: z.number().int().min(MIN_BACKFILL_DAYS).max(MAX_BACKFILL_DAYS),
  localCapturePaused: z.boolean(),
});

export const LocalFilterPolicyStateSchema = z.object({
  filterMode: z.enum(["opt_out", "opt_in"]),
  excludedIds: z.array(z.string()),
  includedIds: z.array(z.string()),
  attachmentsEnabledIds: z.array(z.string()),
  attachmentsDisabledIds: z.array(z.string()).default([]),
});
export type LocalFilterPolicyState = z.infer<typeof LocalFilterPolicyStateSchema>;

export const RuntimeActivityStateSchema = z.object({
  lastSeenAtIso: z.string().nullable(),
  offlineSinceIso: z.string().nullable(),
  offlineNudgeNotifiedForSinceIso: z.string().nullable(),
});
export type RuntimeActivityState = z.infer<typeof RuntimeActivityStateSchema>;

export const ChatCatalogEntrySchema = z.object({
  externalId: z.string().min(1),
  type: z.enum(["direct", "group", "broadcast"]),
  title: z.string().nullable(),
  lastActivityIso: z.string().min(1),
});
export type ChatCatalogEntry = z.infer<typeof ChatCatalogEntrySchema>;

const ChatCatalogListSchema = z.array(ChatCatalogEntrySchema);

function normalizeJidList(ids: readonly string[]): string[] {
  const unique = new Set<string>();
  for (const id of ids) {
    const trimmed = id.trim();
    if (!trimmed) continue;
    const normalized = jidNormalizedUser(trimmed);
    if (!normalized || isJidStatusBroadcast(normalized)) continue;
    unique.add(normalized);
  }
  return [...unique].sort();
}

function defaultRiskDisclosure(): RiskDisclosureState {
  return {
    accepted: false,
    version: RISK_DISCLOSURE_VERSION,
    acceptedAtIso: null,
  };
}

function defaultSyncSettings(): SyncSettingsState {
  return {
    mode: "live",
    backfillDays: MAX_BACKFILL_DAYS,
    localCapturePaused: false,
  };
}

function defaultLocalFilterPolicy(): LocalFilterPolicyState {
  return {
    filterMode: "opt_out",
    excludedIds: [],
    includedIds: [],
    attachmentsEnabledIds: [],
    attachmentsDisabledIds: [],
  };
}

function defaultRuntimeActivity(): RuntimeActivityState {
  return {
    lastSeenAtIso: null,
    offlineSinceIso: null,
    offlineNudgeNotifiedForSinceIso: null,
  };
}

export class ConnectorPrefsStore {
  private readonly store: EncryptedConnectorStore;
  private readonly now: () => number;

  constructor(options: { store: EncryptedConnectorStore; now?: () => number }) {
    this.store = options.store;
    this.now = options.now ?? (() => Date.now());
  }

  private readJson<T>(namespace: string, key: string, schema: z.ZodType<T>, fallback: () => T): T {
    if (this.store.isClosed()) {
      return fallback();
    }
    const raw = this.store.getProviderState(namespace, key);
    if (!raw) {
      return fallback();
    }
    try {
      const parsed = schema.safeParse(JSON.parse(raw));
      return parsed.success ? parsed.data : fallback();
    } catch {
      return fallback();
    }
  }

  private writeJson(namespace: string, key: string, value: unknown): void {
    this.store.setProviderState(namespace, key, JSON.stringify(value), this.now());
  }

  getRiskDisclosure(): RiskDisclosureState {
    return this.readJson(
      WA_APP_PREFS_NAMESPACE,
      RISK_DISCLOSURE_KEY,
      RiskDisclosureStateSchema,
      defaultRiskDisclosure,
    );
  }

  isRiskDisclosureAccepted(): boolean {
    const state = this.getRiskDisclosure();
    return state.accepted && Boolean(state.acceptedAtIso);
  }

  acceptRiskDisclosure(version = RISK_DISCLOSURE_VERSION): RiskDisclosureState {
    const next: RiskDisclosureState = {
      accepted: true,
      version,
      acceptedAtIso: new Date(this.now()).toISOString(),
    };
    this.writeJson(WA_APP_PREFS_NAMESPACE, RISK_DISCLOSURE_KEY, next);
    return next;
  }

  getSyncSettings(): SyncSettingsState {
    return this.readJson(
      WA_APP_PREFS_NAMESPACE,
      SYNC_SETTINGS_KEY,
      SyncSettingsStateSchema,
      defaultSyncSettings,
    );
  }

  setSyncSettings(partial: Partial<SyncSettingsState>): SyncSettingsState {
    const current = this.getSyncSettings();
    const rawDays = partial.backfillDays ?? current.backfillDays;
    if (
      !Number.isInteger(rawDays) ||
      rawDays < MIN_BACKFILL_DAYS ||
      rawDays > MAX_BACKFILL_DAYS
    ) {
      throw new Error(
        `backfillDays must be an integer between ${MIN_BACKFILL_DAYS} and ${MAX_BACKFILL_DAYS}.`,
      );
    }
    const next: SyncSettingsState = {
      mode: partial.mode ?? current.mode,
      backfillDays: rawDays,
      localCapturePaused: partial.localCapturePaused ?? current.localCapturePaused,
    };
    this.writeJson(WA_APP_PREFS_NAMESPACE, SYNC_SETTINGS_KEY, next);
    return next;
  }

  getLocalFilterPolicy(): LocalFilterPolicyState {
    const raw = this.readJson(
      WA_APP_PREFS_NAMESPACE,
      LOCAL_FILTER_POLICY_KEY,
      LocalFilterPolicyStateSchema,
      defaultLocalFilterPolicy,
    );
    return {
      filterMode: raw.filterMode,
      excludedIds: normalizeJidList(raw.excludedIds),
      includedIds: normalizeJidList(raw.includedIds),
      attachmentsEnabledIds: normalizeJidList(raw.attachmentsEnabledIds),
      attachmentsDisabledIds: normalizeJidList(raw.attachmentsDisabledIds ?? []),
    };
  }

  setLocalFilterMode(filterMode: "opt_out" | "opt_in"): LocalFilterPolicyState {
    const current = this.getLocalFilterPolicy();
    const next: LocalFilterPolicyState = {
      ...current,
      filterMode,
    };
    this.writeJson(WA_APP_PREFS_NAMESPACE, LOCAL_FILTER_POLICY_KEY, next);
    return next;
  }

  setChatExcluded(remoteJid: string, excluded: boolean): LocalFilterPolicyState {
    const normalized = jidNormalizedUser(remoteJid);
    if (!normalized || isJidStatusBroadcast(normalized)) {
      throw new Error("Invalid WhatsApp chat JID.");
    }
    const current = this.getLocalFilterPolicy();
    const excludedSet = new Set(current.excludedIds);
    const includedSet = new Set(current.includedIds);
    const attachmentsSet = new Set(current.attachmentsEnabledIds);

    if (excluded) {
      excludedSet.add(normalized);
      includedSet.delete(normalized);
      attachmentsSet.delete(normalized);
    } else {
      excludedSet.delete(normalized);
      if (current.filterMode === "opt_in") {
        includedSet.add(normalized);
      }
    }

    const next: LocalFilterPolicyState = {
      filterMode: current.filterMode,
      excludedIds: [...excludedSet].sort(),
      includedIds: [...includedSet].sort(),
      attachmentsEnabledIds: [...attachmentsSet].sort(),
      attachmentsDisabledIds: current.attachmentsDisabledIds,
    };
    this.writeJson(WA_APP_PREFS_NAMESPACE, LOCAL_FILTER_POLICY_KEY, next);
    return next;
  }

  setChatIncluded(remoteJid: string, included: boolean): LocalFilterPolicyState {
    return this.setChatExcluded(remoteJid, !included);
  }

  setChatAttachmentsEnabled(remoteJid: string, enabled: boolean): LocalFilterPolicyState {
    const normalized = jidNormalizedUser(remoteJid);
    if (!normalized || isJidStatusBroadcast(normalized)) {
      throw new Error("Invalid WhatsApp chat JID.");
    }
    const current = this.getLocalFilterPolicy();
    const attachmentsSet = new Set(current.attachmentsEnabledIds);
    const disabledSet = new Set(current.attachmentsDisabledIds);
    if (enabled) {
      attachmentsSet.add(normalized);
      disabledSet.delete(normalized);
    } else {
      attachmentsSet.delete(normalized);
      disabledSet.add(normalized);
    }
    const next: LocalFilterPolicyState = {
      ...current,
      attachmentsEnabledIds: [...attachmentsSet].sort(),
      attachmentsDisabledIds: [...disabledSet].sort(),
    };
    this.writeJson(WA_APP_PREFS_NAMESPACE, LOCAL_FILTER_POLICY_KEY, next);
    return next;
  }

  getRuntimeActivity(): RuntimeActivityState {
    return this.readJson(
      WA_APP_PREFS_NAMESPACE,
      RUNTIME_ACTIVITY_KEY,
      RuntimeActivityStateSchema,
      defaultRuntimeActivity,
    );
  }

  recordLastSeen(atIso = new Date(this.now()).toISOString()): RuntimeActivityState {
    const current = this.getRuntimeActivity();
    const next: RuntimeActivityState = {
      ...current,
      lastSeenAtIso: atIso,
    };
    this.writeJson(WA_APP_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  markConnected(atIso = new Date(this.now()).toISOString()): RuntimeActivityState {
    const next: RuntimeActivityState = {
      lastSeenAtIso: atIso,
      offlineSinceIso: null,
      offlineNudgeNotifiedForSinceIso: null,
    };
    this.writeJson(WA_APP_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  markOfflineIfUnset(atIso = new Date(this.now()).toISOString()): RuntimeActivityState {
    const current = this.getRuntimeActivity();
    if (current.offlineSinceIso) {
      return current;
    }
    const next: RuntimeActivityState = {
      ...current,
      offlineSinceIso: atIso,
    };
    this.writeJson(WA_APP_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  markOfflineNudgeNotified(sinceIso: string): RuntimeActivityState {
    const current = this.getRuntimeActivity();
    const next: RuntimeActivityState = {
      ...current,
      offlineNudgeNotifiedForSinceIso: sinceIso,
    };
    this.writeJson(WA_APP_PREFS_NAMESPACE, RUNTIME_ACTIVITY_KEY, next);
    return next;
  }

  listChatCatalog(): ChatCatalogEntry[] {
    const entries = this.readJson(
      WA_CHAT_CATALOG_NAMESPACE,
      CHAT_CATALOG_KEY,
      ChatCatalogListSchema,
      () => [],
    );
    return [...entries].sort((a, b) => Date.parse(b.lastActivityIso) - Date.parse(a.lastActivityIso));
  }

  upsertChatCatalogEntries(
    incoming: ReadonlyArray<{
      externalId: string;
      type: WhatsAppConversationType;
      title?: string | null;
      lastActivityIso?: string;
    }>,
  ): ChatCatalogEntry[] {
    if (incoming.length === 0 || this.store.isClosed()) {
      return this.listChatCatalog();
    }

    const byId = new Map<string, ChatCatalogEntry>();
    for (const existing of this.listChatCatalog()) {
      byId.set(existing.externalId, existing);
    }

    const fallbackIso = new Date(this.now()).toISOString();
    let changed = false;

    for (const item of incoming) {
      if (!item.externalId || isJidStatusBroadcast(item.externalId)) continue;
      const normalizedId = jidNormalizedUser(item.externalId);
      if (!normalizedId || isJidStatusBroadcast(normalizedId)) continue;

      const cleanTitle =
        typeof item.title === "string" && item.title.trim().length > 0
          ? item.title.trim().slice(0, 512)
          : null;
      const activityIso = item.lastActivityIso ?? fallbackIso;
      const prev = byId.get(normalizedId);
      if (!prev) {
        byId.set(normalizedId, {
          externalId: normalizedId,
          type: item.type,
          title: cleanTitle,
          lastActivityIso: activityIso,
        });
        changed = true;
      } else {
        const nextTitle = cleanTitle ?? prev.title;
        const prevMs = Date.parse(prev.lastActivityIso);
        const nextMs = Date.parse(activityIso);
        const nextActivityIso =
          Number.isFinite(nextMs) && (!Number.isFinite(prevMs) || nextMs > prevMs)
            ? activityIso
            : prev.lastActivityIso;
        if (
          nextTitle !== prev.title ||
          nextActivityIso !== prev.lastActivityIso ||
          item.type !== prev.type
        ) {
          byId.set(normalizedId, {
            externalId: normalizedId,
            type: item.type,
            title: nextTitle,
            lastActivityIso: nextActivityIso,
          });
          changed = true;
        }
      }
    }

    if (!changed) {
      return this.listChatCatalog();
    }

    const sorted = [...byId.values()]
      .sort((a, b) => Date.parse(b.lastActivityIso) - Date.parse(a.lastActivityIso))
      .slice(0, MAX_CHAT_CATALOG_ENTRIES);
    this.writeJson(WA_CHAT_CATALOG_NAMESPACE, CHAT_CATALOG_KEY, sorted);
    return sorted;
  }
}

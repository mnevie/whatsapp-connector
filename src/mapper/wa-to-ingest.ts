import {
  WAMessageStubType,
  getUrlFromDirectPath,
  isJidGroup,
  isJidNewsletter,
  isJidStatusBroadcast,
  jidNormalizedUser,
  normalizeMessageContent,
  type BaileysEventMap,
  type Chat,
  type ChatUpdate,
  type Contact,
  type GroupMetadata,
  type LIDMapping,
  type WAMessage,
  type WAMessageKey,
  type WAMessageUpdate,
} from "@whiskeysockets/baileys";
import { normalizeMediaMimeType } from "@mnevie/connector-kit/media";
import {
  LATE_ARRIVAL_THRESHOLD_SEC,
  type AccountProfileEvent,
  type ActorParticipant,
  type AttachmentKind,
  type ConversationRef,
  type ConversationUpsertedEvent,
  type DeliveryMode,
  type HistoryCompletedEvent,
  type HistoryStartedEvent,
  type IdentityObservedEvent,
  type IdentitySource,
  type IngestEvent,
  type MessageAttachment,
  type MessageContentType,
  type MessageCreatedEvent,
  type MessageDeletedEvent,
  type MessageEditedEvent,
  type ReactionSetEvent,
  type TypedIdentifier,
} from "@mnevie/ingestion-protocol";
import type { OwnIdentityInfo } from "../worker/ipc-protocol.js";

export const IGNORED_MESSAGE_KEYS = new Set([
  "messageContextInfo",
  "senderKeyDistributionMessage",
]);

export const MIN_BACKFILL_DAYS = 1;
export const MAX_BACKFILL_DAYS = 7;

export type SyncWindowConfig =
  | {
      mode: "live";
      connectedAt: Date;
    }
  | {
      mode: "backfill";
      fromAt: Date;
      toAt: Date;
      reason?: "initial_catchup" | "migration_backfill" | "reconnect_resync";
    };

export function createLiveSyncWindow(connectedAt = new Date()): SyncWindowConfig {
  return {
    mode: "live",
    connectedAt,
  };
}

export function createBackfillSyncWindow(
  days: number,
  options: {
    now?: Date;
    reason?: "initial_catchup" | "migration_backfill" | "reconnect_resync";
  } = {},
): SyncWindowConfig {
  if (!Number.isFinite(days) || days < MIN_BACKFILL_DAYS || days > MAX_BACKFILL_DAYS) {
    throw new Error(
      `Backfill window must be between ${MIN_BACKFILL_DAYS} and ${MAX_BACKFILL_DAYS} days (received ${String(days)}).`,
    );
  }
  const toAt = options.now ?? new Date();
  const fromAt = new Date(toAt.getTime() - Math.round(days * 86_400 * 1000));
  return {
    mode: "backfill",
    fromAt,
    toAt,
    reason: options.reason ?? "initial_catchup",
  };
}

export interface WhatsAppMapperPolicyContext {
  excludedConversationIds?: ReadonlySet<string> | readonly string[];
  /** Optional explicit allowlist when using opt-in mode. */
  includedConversationIds?: ReadonlySet<string> | readonly string[];
  /** Per-conversation attachment upload opt-in IDs (D15; default OFF for all chats). */
  attachmentsEnabledConversationIds?: ReadonlySet<string> | readonly string[];
  filterMode?: "opt_out" | "opt_in";
  syncFrom?: string | null;
  lateArrivalThresholdSec?: number;
}

export interface WhatsAppMapperOptions {
  now?: () => number;
  syncWindow?: SyncWindowConfig;
  policy?: WhatsAppMapperPolicyContext;
  initialLidPnMappings?: ReadonlyArray<{ pn: string; lid: string }>;
  onLidPnLearned?: (mappings: Array<{ pn: string; lid: string }>) => void;
}

const E164_PHONE_REGEX = /^\+[1-9]\d{1,14}$/;

type WAMessageContent = NonNullable<WAMessage["message"]>;

function toNonEmptyString(value: unknown, maxLen: number): string | undefined {
  if (typeof value !== "string") return undefined;
  const trimmed = value.trim();
  if (!trimmed) return undefined;
  return trimmed.length > maxLen ? trimmed.slice(0, maxLen) : trimmed;
}

function decodeNumericLike(value: unknown): number | undefined {
  if (value === null || value === undefined) return undefined;
  if (typeof value === "number") {
    return Number.isFinite(value) ? value : undefined;
  }
  if (typeof value === "bigint") {
    const num = Number(value);
    return Number.isFinite(num) ? num : undefined;
  }
  if (typeof value === "string") {
    const trimmed = value.trim();
    if (!trimmed) return undefined;
    const num = Number(trimmed);
    return Number.isFinite(num) ? num : undefined;
  }
  if (typeof value === "object") {
    const maybeToNumber = (value as { toNumber?: unknown }).toNumber;
    if (typeof maybeToNumber === "function") {
      const num = (value as { toNumber(): number }).toNumber();
      return typeof num === "number" && Number.isFinite(num) ? num : undefined;
    }
    if ("low" in value && "high" in value) {
      const { low, high, unsigned } = value as {
        low: unknown;
        high: unknown;
        unsigned?: unknown;
      };
      if (
        typeof low === "number" &&
        Number.isFinite(low) &&
        typeof high === "number" &&
        Number.isFinite(high)
      ) {
        const hi = unsigned ? high >>> 0 : high | 0;
        const lo = low >>> 0;
        const num = hi * 4_294_967_296 + lo;
        return Number.isFinite(num) ? num : undefined;
      }
    }
  }
  return undefined;
}

function toNonNegativeInt(value: unknown): number | undefined {
  const num = decodeNumericLike(value);
  if (num === undefined || !Number.isFinite(num) || num < 0) return undefined;
  return Math.trunc(num);
}

function resolveOccurredAtDate(
  messageTimestamp:
    | WAMessage["messageTimestamp"]
    | number
    | bigint
    | string
    | { toNumber(): number }
    | { low: number; high: number; unsigned?: boolean }
    | null
    | undefined,
  fallbackNowMs: number,
): Date {
  const raw = decodeNumericLike(messageTimestamp);
  if (raw === undefined || !Number.isFinite(raw) || raw <= 0) {
    return new Date(fallbackNowMs);
  }
  // WhatsApp timestamps are Unix seconds; guard if milliseconds (> 10^12) ever arrive.
  const ms = raw > 1_000_000_000_000 ? raw : raw * 1000;
  return new Date(ms);
}

function extractUserPart(jid: string): string {
  const normalized = jidNormalizedUser(jid);
  const local = normalized.split("@")[0] ?? normalized;
  return (local.split(":")[0] ?? local).trim();
}

export function extractPhoneE164FromJid(jid: string): string | null {
  const normalized = jidNormalizedUser(jid);
  if (!normalized.endsWith("@s.whatsapp.net")) {
    return null;
  }
  const digits = extractUserPart(normalized).replace(/\D/g, "");
  if (digits.length < 5) {
    return null;
  }
  const candidate = `+${digits}`;
  return E164_PHONE_REGEX.test(candidate) ? candidate : null;
}

export type WhatsAppConversationType = "direct" | "group" | "broadcast";

export function resolveWhatsAppConversationType(remoteJid: string): WhatsAppConversationType {
  if (isJidNewsletter(remoteJid)) return "broadcast";
  if (isJidGroup(remoteJid)) return "group";
  return "direct";
}

function unwrapOuterWrappersExceptEdit(
  content: WAMessageContent | null | undefined,
): WAMessageContent | undefined {
  let current = content ?? undefined;
  for (let i = 0; i < 5 && current; i += 1) {
    if (current.editedMessage || current.protocolMessage) {
      return current;
    }
    const wrapper =
      current.ephemeralMessage ??
      current.viewOnceMessage ??
      current.viewOnceMessageV2 ??
      current.viewOnceMessageV2Extension ??
      current.documentWithCaptionMessage ??
      current.associatedChildMessage ??
      current.groupStatusMessage ??
      current.groupStatusMessageV2;
    if (!wrapper?.message) {
      break;
    }
    current = wrapper.message as WAMessageContent;
  }
  return current;
}

function getPrimaryMessageType(content: WAMessageContent | null | undefined): string | null {
  if (!content) return null;
  const key = Object.keys(content).find((candidate) => !IGNORED_MESSAGE_KEYS.has(candidate));
  return key ?? null;
}

function extractReplyToSourceEventId(content: WAMessageContent): string | null {
  if (content.reactionMessage?.key?.id) {
    return content.reactionMessage.key.id;
  }
  const contextInfos = [
    content.extendedTextMessage?.contextInfo,
    content.imageMessage?.contextInfo,
    content.videoMessage?.contextInfo,
    content.documentMessage?.contextInfo,
    content.audioMessage?.contextInfo,
    content.stickerMessage?.contextInfo,
    content.contactMessage?.contextInfo,
    content.contactsArrayMessage?.contextInfo,
    content.locationMessage?.contextInfo,
    content.liveLocationMessage?.contextInfo,
  ];
  for (const ctx of contextInfos) {
    if (ctx?.stanzaId) {
      return ctx.stanzaId;
    }
  }
  return null;
}

interface ExtractedBody {
  contentType: MessageContentType;
  text?: string;
  attachments?: MessageAttachment[];
}

function buildPlaceholderAttachment(params: {
  kind: AttachmentKind;
  mimeType?: unknown;
  fileName?: unknown;
  sizeBytes?: unknown;
}): MessageAttachment {
  const mimeType = toNonEmptyString(params.mimeType, 128);
  const fileName = toNonEmptyString(params.fileName, 256);
  const sizeBytes = toNonNegativeInt(params.sizeBytes);
  return {
    kind: params.kind,
    uploaded: false,
    ...(mimeType ? { mimeType } : {}),
    ...(fileName ? { fileName } : {}),
    ...(sizeBytes !== undefined ? { sizeBytes } : {}),
  };
}

function extractMessageBodyContent(content: WAMessageContent): ExtractedBody | null {
  const primaryType = getPrimaryMessageType(content);
  if (!primaryType) return null;

  switch (primaryType) {
    case "conversation": {
      const text = toNonEmptyString(content.conversation, 100_000);
      if (!text) return null;
      return { contentType: "text", text };
    }
    case "extendedTextMessage": {
      const text = toNonEmptyString(content.extendedTextMessage?.text, 100_000);
      if (!text) return null;
      return { contentType: "text", text };
    }
    case "imageMessage": {
      const img = content.imageMessage;
      const text = toNonEmptyString(img?.caption, 100_000);
      return {
        contentType: "image",
        ...(text ? { text } : {}),
        attachments: [
          buildPlaceholderAttachment({
            kind: "image",
            mimeType: img?.mimetype,
            sizeBytes: img?.fileLength,
          }),
        ],
      };
    }
    case "videoMessage": {
      const vid = content.videoMessage;
      const text = toNonEmptyString(vid?.caption, 100_000);
      return {
        contentType: "video",
        ...(text ? { text } : {}),
        attachments: [
          buildPlaceholderAttachment({
            kind: "video",
            mimeType: vid?.mimetype,
            sizeBytes: vid?.fileLength,
          }),
        ],
      };
    }
    case "audioMessage": {
      const aud = content.audioMessage;
      return {
        contentType: "audio",
        attachments: [
          buildPlaceholderAttachment({
            kind: "audio",
            mimeType: aud?.mimetype,
            sizeBytes: aud?.fileLength,
          }),
        ],
      };
    }
    case "documentMessage": {
      const doc = content.documentMessage;
      const text = toNonEmptyString(doc?.caption, 100_000);
      return {
        contentType: "document",
        ...(text ? { text } : {}),
        attachments: [
          buildPlaceholderAttachment({
            kind: "document",
            mimeType: doc?.mimetype,
            fileName: doc?.fileName ?? doc?.title,
            sizeBytes: doc?.fileLength,
          }),
        ],
      };
    }
    case "stickerMessage": {
      const stk = content.stickerMessage;
      return {
        contentType: "image",
        attachments: [
          buildPlaceholderAttachment({
            kind: "sticker",
            mimeType: stk?.mimetype,
            sizeBytes: stk?.fileLength,
          }),
        ],
      };
    }
    case "contactMessage": {
      const contact = content.contactMessage;
      const name = toNonEmptyString(contact?.displayName, 256);
      return {
        contentType: "contact",
        ...(name ? { text: `Shared contact: ${name}` } : {}),
        attachments: [
          buildPlaceholderAttachment({
            kind: "contact",
            mimeType: "text/vcard",
            fileName: name ? `${name}.vcf` : "contact.vcf",
          }),
        ],
      };
    }
    case "contactsArrayMessage": {
      const arr = content.contactsArrayMessage;
      const items = (arr?.contacts ?? []).slice(0, 50);
      if (items.length === 0) return null;
      return {
        contentType: "contact",
        ...(toNonEmptyString(arr?.displayName, 256)
          ? { text: `Shared contacts: ${toNonEmptyString(arr?.displayName, 256)}` }
          : {}),
        attachments: items.map((c) => {
          const name = toNonEmptyString(c.displayName, 240);
          return buildPlaceholderAttachment({
            kind: "contact",
            mimeType: "text/vcard",
            fileName: name ? `${name}.vcf` : "contact.vcf",
          });
        }),
      };
    }
    case "locationMessage": {
      const loc = content.locationMessage;
      const parts = [
        toNonEmptyString(loc?.name, 500),
        toNonEmptyString(loc?.address, 500),
      ].filter((p): p is string => Boolean(p));
      const coords =
        typeof loc?.degreesLatitude === "number" && typeof loc?.degreesLongitude === "number"
          ? `${loc.degreesLatitude.toFixed(6)}, ${loc.degreesLongitude.toFixed(6)}`
          : null;
      const summary = parts.length > 0 ? parts.join(" — ") : coords ? `Location (${coords})` : "Location shared";
      return {
        contentType: "location",
        text: coords && parts.length > 0 ? `${summary} (${coords})` : summary,
      };
    }
    case "liveLocationMessage": {
      const loc = content.liveLocationMessage;
      const caption = toNonEmptyString(loc?.caption, 1000);
      const coords =
        typeof loc?.degreesLatitude === "number" && typeof loc?.degreesLongitude === "number"
          ? `${loc.degreesLatitude.toFixed(6)}, ${loc.degreesLongitude.toFixed(6)}`
          : null;
      const text = caption
        ? coords
          ? `${caption} (${coords})`
          : caption
        : coords
          ? `Live location (${coords})`
          : "Live location shared";
      return {
        contentType: "location",
        text,
      };
    }
    case "pollCreationMessage":
    case "pollCreationMessageV2":
    case "pollCreationMessageV3": {
      const poll =
        content.pollCreationMessage ??
        content.pollCreationMessageV2 ??
        content.pollCreationMessageV3;
      const name = toNonEmptyString(poll?.name, 1000);
      if (!name) return null;
      const options = (poll?.options ?? [])
        .map((o) => toNonEmptyString(o.optionName, 200))
        .filter((o): o is string => Boolean(o));
      return {
        contentType: "system",
        text: options.length > 0 ? `Poll: ${name} (${options.join(", ")})` : `Poll: ${name}`,
      };
    }
    default:
      return null;
  }
}

export class WhatsAppToIngestMapper {
  private readonly now: () => number;
  private syncWindow: SyncWindowConfig;
  private policy: WhatsAppMapperPolicyContext;
  private ownIdentity: OwnIdentityInfo | null = null;

  private readonly lidToPn = new Map<string, string>();
  private readonly pnToLid = new Map<string, string>();
  private readonly chatTitles = new Map<string, string>();
  private historyChunkSeq = 0;

  constructor(options: WhatsAppMapperOptions = {}) {
    this.now = options.now ?? (() => Date.now());
    this.syncWindow = options.syncWindow ?? createLiveSyncWindow(new Date(this.now()));
    this.policy = options.policy ?? {};
    if (options.initialLidPnMappings) {
      this.recordLidPnMappings(options.initialLidPnMappings, false, options.onLidPnLearned);
    }
    this.onLidPnLearned = options.onLidPnLearned;
  }

  private readonly onLidPnLearned?: (mappings: Array<{ pn: string; lid: string }>) => void;

  setSyncWindow(syncWindow: SyncWindowConfig): void {
    this.syncWindow = syncWindow;
  }

  getSyncWindow(): SyncWindowConfig {
    return this.syncWindow;
  }

  setPolicy(policy: WhatsAppMapperPolicyContext): void {
    this.policy = policy;
  }

  getPolicy(): WhatsAppMapperPolicyContext {
    return this.policy;
  }

  setOwnIdentity(own: OwnIdentityInfo | null): void {
    this.ownIdentity = own;
    if (own?.id && own.lid) {
      this.recordLidPnMappings([{ pn: own.id, lid: own.lid }], true);
    }
  }

  setChatTitle(jid: string, title: string | null | undefined): void {
    const clean = toNonEmptyString(title, 512);
    if (clean) {
      this.chatTitles.set(jidNormalizedUser(jid), clean);
    }
  }

  getChatTitle(jid: string): string | undefined {
    return this.chatTitles.get(jidNormalizedUser(jid));
  }

  recordLidPnMappings(
    mappings: ReadonlyArray<{ pn: string; lid: string }>,
    notify = true,
    callbackOverride?: (mappings: Array<{ pn: string; lid: string }>) => void,
  ): Array<{ pn: string; lid: string }> {
    const newlyLearned: Array<{ pn: string; lid: string }> = [];
    for (const m of mappings) {
      if (!m.pn || !m.lid) continue;
      const pn = jidNormalizedUser(m.pn);
      const lid = jidNormalizedUser(m.lid);
      if (!pn || !lid) continue;
      const prevPn = this.lidToPn.get(lid);
      const prevLid = this.pnToLid.get(pn);
      this.lidToPn.set(lid, pn);
      this.pnToLid.set(pn, lid);
      if (prevPn !== pn || prevLid !== lid) {
        newlyLearned.push({ pn, lid });
      }
    }
    if (notify && newlyLearned.length > 0) {
      (callbackOverride ?? this.onLidPnLearned)?.(newlyLearned);
    }
    return newlyLearned;
  }

  isConversationExcluded(remoteJid: string): boolean {
    const normalized = jidNormalizedUser(remoteJid);
    const excluded = this.policy.excludedConversationIds;
    if (excluded) {
      if (Array.isArray(excluded) ? excluded.includes(normalized) : (excluded as ReadonlySet<string>).has(normalized)) {
        return true;
      }
    }
    if (this.policy.filterMode === "opt_in" && this.policy.includedConversationIds !== undefined) {
      const included = this.policy.includedConversationIds;
      return !(Array.isArray(included) ? included.includes(normalized) : (included as ReadonlySet<string>).has(normalized));
    }
    return false;
  }

  isConversationAttachmentsEnabled(remoteJid: string): boolean {
    const normalized = jidNormalizedUser(remoteJid);
    if (this.isConversationExcluded(normalized)) {
      return false;
    }
    const enabled = this.policy.attachmentsEnabledConversationIds;
    if (!enabled) {
      return false;
    }
    return Array.isArray(enabled)
      ? enabled.includes(normalized)
      : (enabled as ReadonlySet<string>).has(normalized);
  }

  private buildIdentifiersForJid(jid: string): TypedIdentifier[] {
    const normalized = jidNormalizedUser(jid);
    const identifiers: TypedIdentifier[] = [];
    const seen = new Set<string>();

    const pushUnique = (id: TypedIdentifier): void => {
      const key = `${id.type}:${id.value}`;
      if (!seen.has(key)) {
        seen.add(key);
        identifiers.push(id);
      }
    };

    const phone = extractPhoneE164FromJid(normalized);
    if (phone) {
      pushUnique({ type: "phone_e164", value: phone });
      const mappedLid = this.pnToLid.get(normalized);
      if (mappedLid) {
        pushUnique({
          type: "provider_user_id",
          value: `whatsapp_lid:${extractUserPart(mappedLid)}`,
        });
      }
      return identifiers;
    }

    if (normalized.endsWith("@lid")) {
      pushUnique({
        type: "provider_user_id",
        value: `whatsapp_lid:${extractUserPart(normalized)}`,
      });
      const mappedPn = this.lidToPn.get(normalized);
      if (mappedPn) {
        const mappedPhone = extractPhoneE164FromJid(mappedPn);
        if (mappedPhone) {
          pushUnique({ type: "phone_e164", value: mappedPhone });
        }
      }
      return identifiers;
    }

    pushUnique({
      type: "provider_user_id",
      value: `whatsapp_jid:${normalized}`,
    });
    return identifiers;
  }

  private buildActorParticipant(params: {
    jid: string;
    displayName?: string | null;
    isSelf?: boolean;
  }): ActorParticipant {
    const normalized = jidNormalizedUser(params.jid);
    const displayName = toNonEmptyString(params.displayName, 256);
    return {
      externalId: normalized,
      ...(displayName ? { displayName } : {}),
      ...(params.isSelf !== undefined ? { isSelf: params.isSelf } : {}),
      identifiers: this.buildIdentifiersForJid(normalized),
    };
  }

  private buildConversationRef(remoteJid: string, titleOverride?: string | null): ConversationRef {
    const externalId = jidNormalizedUser(remoteJid);
    const type = resolveWhatsAppConversationType(externalId);
    const title = toNonEmptyString(titleOverride ?? this.chatTitles.get(externalId), 512);
    return {
      externalId,
      type,
      ...(title ? { title } : {}),
    };
  }

  private resolveDeliveryMode(occurredAt: Date, contextMode?: DeliveryMode): DeliveryMode {
    if (contextMode === "backfill") {
      return "backfill";
    }
    const thresholdSec = this.policy.lateArrivalThresholdSec ?? LATE_ARRIVAL_THRESHOLD_SEC;
    const ageMs = this.now() - occurredAt.getTime();
    if (ageMs > thresholdSec * 1000) {
      return "backfill";
    }
    return "live";
  }

  private isTimestampAllowedBySyncWindow(occurredAt: Date, fromHistorySync: boolean): boolean {
    const ms = occurredAt.getTime();
    if (this.policy.syncFrom) {
      const syncFromMs = Date.parse(this.policy.syncFrom);
      if (Number.isFinite(syncFromMs) && ms < syncFromMs) {
        return false;
      }
    }
    if (this.syncWindow.mode === "live") {
      // D12: live-only default drops historical messages older than connectedAt.
      if (fromHistorySync && ms < this.syncWindow.connectedAt.getTime()) {
        return false;
      }
      if (!fromHistorySync && ms < this.syncWindow.connectedAt.getTime() - 60_000 && this.syncWindow.connectedAt.getTime() > 0) {
        // Note: allow live messages slightly older than connectedAt (e.g. sent seconds before socket open)
        // unless they come from history sync; late-arriving messages during runtime pass through with T08 backfill tag.
        return true;
      }
      return true;
    }
    // Backfill window: allow events within [fromAt, toAt] or newer live events after toAt.
    if (fromHistorySync) {
      return ms >= this.syncWindow.fromAt.getTime() && ms <= this.syncWindow.toAt.getTime();
    }
    return ms >= this.syncWindow.fromAt.getTime();
  }

  mapAccountProfile(own: OwnIdentityInfo, occurredAt = new Date(this.now())): IngestEvent[] {
    this.setOwnIdentity(own);
    const normalizedId = jidNormalizedUser(own.id);
    const displayName = toNonEmptyString(own.name, 256);
    const identifiers = this.buildIdentifiersForJid(normalizedId);
    if (own.lid) {
      const lidVal = `whatsapp_lid:${extractUserPart(own.lid)}`;
      if (!identifiers.some((id) => id.value === lidVal)) {
        identifiers.push({ type: "provider_user_id", value: lidVal });
      }
    }

    const occurredAtIso = occurredAt.toISOString();
    const events: IngestEvent[] = [
      {
        sourceEventId: `wa_acct:${normalizedId}:${occurredAtIso}`,
        kind: "account.profile",
        occurredAt: occurredAtIso,
        mode: "live",
        transport: "whatsapp",
        account: {
          externalId: normalizedId,
          ...(displayName ? { displayName } : {}),
          identifiers,
        },
      } satisfies AccountProfileEvent,
    ];

    if (own.lid) {
      const normalizedLid = jidNormalizedUser(own.lid);
      const lidIdentifiers = this.buildIdentifiersForJid(normalizedLid);
      events.push({
        sourceEventId: `wa_id_self:${normalizedLid}:${normalizedId}`,
        kind: "identity.observed",
        occurredAt: occurredAtIso,
        mode: "live",
        transport: "whatsapp",
        source: "provider_map",
        subject: {
          externalId: normalizedLid,
          ...(displayName ? { displayName } : {}),
          identifiers: lidIdentifiers,
        },
      } satisfies IdentityObservedEvent);
    }

    return events;
  }

  mapLidMappings(
    mappings: readonly LIDMapping[],
    mode: DeliveryMode = "live",
    occurredAt = new Date(this.now()),
  ): IdentityObservedEvent[] {
    this.recordLidPnMappings(mappings, true);
    const occurredAtIso = occurredAt.toISOString();
    const events: IdentityObservedEvent[] = [];

    for (const mapping of mappings) {
      if (!mapping.pn || !mapping.lid) continue;
      const pn = jidNormalizedUser(mapping.pn);
      const lid = jidNormalizedUser(mapping.lid);
      const identifiers = this.buildIdentifiersForJid(lid);
      events.push({
        sourceEventId: `wa_lidmap:${lid}:${pn}`,
        kind: "identity.observed",
        occurredAt: occurredAtIso,
        mode,
        transport: "whatsapp",
        source: "provider_map",
        subject: {
          externalId: lid,
          identifiers,
        },
      });
    }
    return events;
  }

  mapContacts(
    contacts: ReadonlyArray<Partial<Contact>>,
    mode: DeliveryMode = "live",
    occurredAt = new Date(this.now()),
  ): IdentityObservedEvent[] {
    const occurredAtIso = occurredAt.toISOString();
    const events: IdentityObservedEvent[] = [];

    for (const contact of contacts) {
      if (!contact.id || isJidStatusBroadcast(contact.id)) continue;
      const normalizedId = jidNormalizedUser(contact.id);
      if (contact.lid && contact.phoneNumber) {
        this.recordLidPnMappings([{ pn: contact.phoneNumber, lid: contact.lid }], true);
      } else if (contact.lid && normalizedId.endsWith("@s.whatsapp.net")) {
        this.recordLidPnMappings([{ pn: normalizedId, lid: contact.lid }], true);
      }

      const savedName = toNonEmptyString(contact.name, 256);
      const notifyName = toNonEmptyString(contact.notify, 256);
      const displayName = savedName ?? notifyName;
      if (!displayName) continue;

      const source: IdentitySource = savedName ? "address_book" : "push_name";
      const identifiers = this.buildIdentifiersForJid(normalizedId);
      if (contact.lid) {
        const lidVal = `whatsapp_lid:${extractUserPart(contact.lid)}`;
        if (!identifiers.some((id) => id.value === lidVal)) {
          identifiers.push({ type: "provider_user_id", value: lidVal });
        }
      }

      if (resolveWhatsAppConversationType(normalizedId) === "direct") {
        this.setChatTitle(normalizedId, displayName);
      }

      events.push({
        sourceEventId: `wa_contact:${source}:${normalizedId}:${displayName}`,
        kind: "identity.observed",
        occurredAt: occurredAtIso,
        mode,
        transport: "whatsapp",
        source,
        subject: {
          externalId: normalizedId,
          displayName,
          identifiers,
        },
      });
    }

    return events;
  }

  mapChats(
    chats: ReadonlyArray<Partial<Chat> | ChatUpdate>,
    mode: DeliveryMode = "live",
    occurredAt = new Date(this.now()),
  ): ConversationUpsertedEvent[] {
    const occurredAtIso = occurredAt.toISOString();
    const events: ConversationUpsertedEvent[] = [];

    for (const chat of chats) {
      if (!chat.id || isJidStatusBroadcast(chat.id)) continue;
      const normalizedId = jidNormalizedUser(chat.id);
      const rawTitle = (chat as { name?: string | null; subject?: string | null }).name ??
        (chat as { subject?: string | null }).subject;
      if (rawTitle) {
        this.setChatTitle(normalizedId, rawTitle);
      }

      const conversation = this.buildConversationRef(normalizedId, rawTitle);
      const excluded = this.isConversationExcluded(normalizedId);

      if (excluded) {
        events.push({
          sourceEventId: `wa_conv_excl:${normalizedId}:${conversation.title ?? ""}`,
          kind: "conversation.upserted",
          occurredAt: occurredAtIso,
          mode,
          conversation,
          excluded: true,
        });
        continue;
      }

      const isDirect = conversation.type === "direct";
      const members = isDirect
        ? [
            this.buildActorParticipant({
              jid: normalizedId,
              displayName: conversation.title,
              isSelf: false,
            }),
          ]
        : undefined;

      events.push({
        sourceEventId: `wa_conv:${normalizedId}:${conversation.title ?? ""}`,
        kind: "conversation.upserted",
        occurredAt: occurredAtIso,
        mode,
        conversation,
        excluded: false,
        rosterComplete: isDirect ? true : false,
        ...(members ? { members } : {}),
      });
    }

    return events;
  }

  mapGroups(
    groups: ReadonlyArray<Partial<GroupMetadata>>,
    mode: DeliveryMode = "live",
    occurredAt = new Date(this.now()),
  ): ConversationUpsertedEvent[] {
    const occurredAtIso = occurredAt.toISOString();
    const events: ConversationUpsertedEvent[] = [];

    for (const group of groups) {
      if (!group.id || isJidStatusBroadcast(group.id)) continue;
      const normalizedId = jidNormalizedUser(group.id);
      if (group.subject) {
        this.setChatTitle(normalizedId, group.subject);
      }

      const conversation = this.buildConversationRef(normalizedId, group.subject);
      const excluded = this.isConversationExcluded(normalizedId);
      if (excluded) {
        events.push({
          sourceEventId: `wa_conv_excl:${normalizedId}:${conversation.title ?? ""}`,
          kind: "conversation.upserted",
          occurredAt: occurredAtIso,
          mode,
          conversation,
          excluded: true,
        });
        continue;
      }

      const hasParticipants = Array.isArray(group.participants);
      const members = hasParticipants
        ? group.participants!
            .filter((p) => Boolean(p.id))
            .map((p) => {
              if (p.id && p.phoneNumber && p.id.endsWith("@lid")) {
                this.recordLidPnMappings([{ pn: p.phoneNumber, lid: p.id }], true);
              }
              return this.buildActorParticipant({
                jid: p.id,
                isSelf:
                  this.ownIdentity !== null &&
                  (jidNormalizedUser(p.id) === this.ownIdentity.id ||
                    (this.ownIdentity.lid !== undefined &&
                      jidNormalizedUser(p.id) === this.ownIdentity.lid)),
              });
            })
        : undefined;

      events.push({
        sourceEventId: `wa_group:${normalizedId}:${occurredAtIso}`,
        kind: "conversation.upserted",
        occurredAt: occurredAtIso,
        mode,
        conversation,
        excluded: false,
        rosterComplete: hasParticipants,
        ...(members ? { members } : {}),
      });
    }

    return events;
  }

  mapGroupParticipantsUpdate(
    update: { id: string; action: string; participants: string[] },
    occurredAt = new Date(this.now()),
  ): ConversationUpsertedEvent | null {
    if (!update.id || isJidStatusBroadcast(update.id)) return null;
    const normalizedId = jidNormalizedUser(update.id);
    const conversation = this.buildConversationRef(normalizedId);
    const excluded = this.isConversationExcluded(normalizedId);
    const occurredAtIso = occurredAt.toISOString();

    if (excluded) {
      return {
        sourceEventId: `wa_conv_excl:${normalizedId}:${conversation.title ?? ""}`,
        kind: "conversation.upserted",
        occurredAt: occurredAtIso,
        mode: "live",
        conversation,
        excluded: true,
      };
    }

    const validParticipants = update.participants
      .filter((p) => Boolean(p))
      .map((p) => jidNormalizedUser(p));

    if (update.action === "add") {
      return {
        sourceEventId: `wa_gpart_add:${normalizedId}:${occurredAtIso}:${validParticipants.join(",")}`,
        kind: "conversation.upserted",
        occurredAt: occurredAtIso,
        mode: "live",
        conversation,
        excluded: false,
        rosterComplete: false,
        membersAdded: validParticipants.map((jid) => this.buildActorParticipant({ jid })),
      };
    }

    if (update.action === "remove" || update.action === "leave") {
      return {
        sourceEventId: `wa_gpart_rem:${normalizedId}:${occurredAtIso}:${validParticipants.join(",")}`,
        kind: "conversation.upserted",
        occurredAt: occurredAtIso,
        mode: "live",
        conversation,
        excluded: false,
        rosterComplete: false,
        membersRemoved: validParticipants,
      };
    }

    return null;
  }

  mapWAMessage(
    waMessage: WAMessage,
    options: { fromHistorySync?: boolean; mode?: DeliveryMode } = {},
  ): IngestEvent[] {
    const remoteJid = waMessage.key?.remoteJid;
    const messageId = waMessage.key?.id;
    if (!remoteJid || !messageId || isJidStatusBroadcast(remoteJid)) {
      return [];
    }

    const normalizedRemote = jidNormalizedUser(remoteJid);
    if (this.isConversationExcluded(normalizedRemote)) {
      return [];
    }

    const occurredAt = resolveOccurredAtDate(waMessage.messageTimestamp, this.now());
    const fromHistorySync = options.fromHistorySync ?? false;
    if (!this.isTimestampAllowedBySyncWindow(occurredAt, fromHistorySync)) {
      return [];
    }

    const mode = this.resolveDeliveryMode(
      occurredAt,
      options.mode ?? (this.syncWindow.mode === "backfill" && fromHistorySync ? "backfill" : undefined),
    );
    const occurredAtIso = occurredAt.toISOString();
    const conversation = this.buildConversationRef(normalizedRemote);

    const events: IngestEvent[] = [];
    const direction = waMessage.key.fromMe ? "outbound" : "inbound";
    const ownJid = this.ownIdentity?.id ?? normalizedRemote;
    const rawActorJid =
      direction === "outbound"
        ? ownJid
        : waMessage.key.participant || normalizedRemote;

    // If Baileys folded reactions onto the WAMessage (event-buffer.js:467-478), emit them too.
    if (Array.isArray(waMessage.reactions) && waMessage.reactions.length > 0) {
      for (const reaction of waMessage.reactions) {
        const reactorJid =
          reaction.key?.fromMe && this.ownIdentity?.id
            ? this.ownIdentity.id
            : reaction.key?.participant || reaction.key?.remoteJid || normalizedRemote;
        const rawReactionTs = decodeNumericLike(reaction.senderTimestampMs);
        const reactionTs = resolveOccurredAtDate(
          rawReactionTs && rawReactionTs > 0 ? rawReactionTs : occurredAt.getTime(),
          occurredAt.getTime(),
        );
        const reactionIso = reactionTs.toISOString();
        const emoji = (reaction.text ?? "").trim();
        events.push({
          sourceEventId: `wa_react:${messageId}:${jidNormalizedUser(reactorJid)}:${reactionIso}:${emoji || "remove"}`,
          kind: "reaction.set",
          occurredAt: reactionIso,
          mode,
          conversation,
          targetSourceEventId: messageId,
          transport: "whatsapp",
          actor: this.buildActorParticipant({
            jid: reactorJid,
            isSelf: Boolean(reaction.key?.fromMe),
          }),
          emoji,
          action: emoji.length > 0 ? "add" : "remove",
        } satisfies ReactionSetEvent);
      }
    }

    const isRevokeStub =
      waMessage.messageStubType === WAMessageStubType.REVOKE ||
      (waMessage.messageStubType !== undefined &&
        waMessage.messageStubType !== null &&
        decodeNumericLike(waMessage.messageStubType) === WAMessageStubType.REVOKE);

    if (!waMessage.message) {
      if (isRevokeStub) {
        events.push({
          sourceEventId: `wa_del:${messageId}:for_everyone`,
          targetSourceEventId: messageId,
          kind: "message.deleted",
          occurredAt: occurredAtIso,
          mode,
          conversation,
          transport: "whatsapp",
          deletedAt: occurredAtIso,
          deletionScope: "for_everyone",
        } satisfies MessageDeletedEvent);
      }
      return events;
    }

    // Handle unwrapped or ephemeral/viewOnce-wrapped editedMessage folded by event-buffer.js or nested protocolMessage.MESSAGE_EDIT.
    const rawMsg = waMessage.message;
    const maybeEditWrapper = unwrapOuterWrappersExceptEdit(rawMsg);
    if (maybeEditWrapper?.editedMessage?.message) {
      const inner = normalizeMessageContent(maybeEditWrapper.editedMessage.message);
      const nestedProto = inner?.protocolMessage;
      if (nestedProto) {
        const targetId = nestedProto.key?.id || messageId;
        const editedTs = nestedProto.timestampMs
          ? resolveOccurredAtDate(nestedProto.timestampMs, occurredAt.getTime())
          : occurredAt;
        const editedAtIso = editedTs.toISOString();
        const editMode = this.resolveDeliveryMode(
          editedTs,
          options.mode ?? (this.syncWindow.mode === "backfill" && fromHistorySync ? "backfill" : undefined),
        );
        if (nestedProto.editedMessage) {
          const unwrappedEdit = normalizeMessageContent(nestedProto.editedMessage);
          const body = extractMessageBodyContent(unwrappedEdit as WAMessageContent);
          if (body) {
            events.push({
              sourceEventId: `wa_edit:${targetId}:${editedAtIso}`,
              targetSourceEventId: targetId,
              kind: "message.edited",
              occurredAt: editedAtIso,
              mode: editMode,
              conversation,
              editedAt: editedAtIso,
              revision: editedAtIso,
              message: {
                transport: "whatsapp",
                contentType: body.contentType,
                ...(body.text ? { text: body.text } : {}),
                ...(body.attachments ? { attachments: body.attachments } : {}),
              },
            } satisfies MessageEditedEvent);
          }
          return events;
        }
        if (nestedProto.type === 0) {
          events.push({
            sourceEventId: `wa_del:${targetId}:for_everyone`,
            targetSourceEventId: targetId,
            kind: "message.deleted",
            occurredAt: editedAtIso,
            mode: editMode,
            conversation,
            transport: "whatsapp",
            deletedAt: editedAtIso,
            deletionScope: "for_everyone",
          } satisfies MessageDeletedEvent);
          return events;
        }
      }
      const body = extractMessageBodyContent(inner as WAMessageContent);
      if (body) {
        const editedAtIso = occurredAtIso;
        events.push({
          sourceEventId: `wa_edit:${messageId}:${editedAtIso}`,
          targetSourceEventId: messageId,
          kind: "message.edited",
          occurredAt: editedAtIso,
          mode,
          conversation,
          editedAt: editedAtIso,
          revision: editedAtIso,
          message: {
            transport: "whatsapp",
            contentType: body.contentType,
            ...(body.text ? { text: body.text } : {}),
            ...(body.attachments ? { attachments: body.attachments } : {}),
          },
        } satisfies MessageEditedEvent);
      }
      return events;
    }

    const unwrapped = normalizeMessageContent(rawMsg);
    if (!unwrapped) {
      return events;
    }

    // Inline reactionMessage inside messages.upsert / history.set
    if (unwrapped.reactionMessage) {
      const rx = unwrapped.reactionMessage;
      const targetId = rx.key?.id;
      if (!targetId) {
        return events;
      }
      const emoji = (rx.text ?? "").trim();
      events.push({
        sourceEventId: `wa_react:${targetId}:${jidNormalizedUser(rawActorJid)}:${occurredAtIso}:${emoji || "remove"}`,
        kind: "reaction.set",
        occurredAt: occurredAtIso,
        mode,
        conversation,
        targetSourceEventId: targetId,
        transport: "whatsapp",
        actor: this.buildActorParticipant({
          jid: rawActorJid,
          displayName: direction === "inbound" ? waMessage.pushName : this.ownIdentity?.name,
          isSelf: direction === "outbound",
        }),
        emoji,
        action: emoji.length > 0 ? "add" : "remove",
      } satisfies ReactionSetEvent);
      return events;
    }

    // Inline protocolMessage revoke/edit if ever emitted un-transformed (including ephemeral-wrapped)
    if (unwrapped.protocolMessage) {
      const protoMsg = unwrapped.protocolMessage;
      const targetId = protoMsg.key?.id || messageId;
      const editedTs = protoMsg.timestampMs
        ? resolveOccurredAtDate(protoMsg.timestampMs, occurredAt.getTime())
        : occurredAt;
      const editedAtIso = editedTs.toISOString();
      const editMode = this.resolveDeliveryMode(
        editedTs,
        options.mode ?? (this.syncWindow.mode === "backfill" && fromHistorySync ? "backfill" : undefined),
      );
      if (targetId && protoMsg.editedMessage) {
        const inner = normalizeMessageContent(protoMsg.editedMessage);
        const body = extractMessageBodyContent(inner as WAMessageContent);
        if (body) {
          events.push({
            sourceEventId: `wa_edit:${targetId}:${editedAtIso}`,
            targetSourceEventId: targetId,
            kind: "message.edited",
            occurredAt: editedAtIso,
            mode: editMode,
            conversation,
            editedAt: editedAtIso,
            revision: editedAtIso,
            message: {
              transport: "whatsapp",
              contentType: body.contentType,
              ...(body.text ? { text: body.text } : {}),
              ...(body.attachments ? { attachments: body.attachments } : {}),
            },
          } satisfies MessageEditedEvent);
        }
        return events;
      }
      if (targetId && protoMsg.type === 0) {
        // ProtocolMessage.Type.REVOKE === 0
        events.push({
          sourceEventId: `wa_del:${targetId}:for_everyone`,
          targetSourceEventId: targetId,
          kind: "message.deleted",
          occurredAt: editedAtIso,
          mode: editMode,
          conversation,
          transport: "whatsapp",
          deletedAt: editedAtIso,
          deletionScope: "for_everyone",
        } satisfies MessageDeletedEvent);
        return events;
      }
    }

    const body = extractMessageBodyContent(unwrapped as WAMessageContent);
    if (!body) {
      return events;
    }

    const replyTo = extractReplyToSourceEventId(unwrapped as WAMessageContent);
    const sender = this.buildActorParticipant({
      jid: rawActorJid,
      displayName: direction === "inbound" ? waMessage.pushName : this.ownIdentity?.name,
      isSelf: direction === "outbound",
    });

    events.push({
      sourceEventId: messageId,
      kind: "message.created",
      occurredAt: occurredAtIso,
      mode,
      conversation,
      direction,
      sender,
      message: {
        transport: "whatsapp",
        contentType: body.contentType,
        ...(body.text ? { text: body.text } : {}),
        ...(replyTo ? { replyToSourceEventId: replyTo } : {}),
        ...(body.attachments ? { attachments: body.attachments } : {}),
      },
    } satisfies MessageCreatedEvent);

    return events;
  }

  mapMessagesUpdate(updates: readonly WAMessageUpdate[]): IngestEvent[] {
    const events: IngestEvent[] = [];

    for (const item of updates) {
      const remoteJid = item.key?.remoteJid;
      const targetId = item.key?.id;
      if (!remoteJid || !targetId || isJidStatusBroadcast(remoteJid)) continue;
      const normalizedRemote = jidNormalizedUser(remoteJid);
      if (this.isConversationExcluded(normalizedRemote)) continue;

      const occurredAt = resolveOccurredAtDate(item.update?.messageTimestamp, this.now());
      const occurredAtIso = occurredAt.toISOString();
      const mode = this.resolveDeliveryMode(occurredAt);
      const conversation = this.buildConversationRef(normalizedRemote);

      // 1. Live edit/revoke via messages.update (Baileys process-message.js:364-381, including ephemeral/viewOnce wrappers)
      const maybeEdit = unwrapOuterWrappersExceptEdit(
        item.update?.message as WAMessageContent | null | undefined,
      );
      const editedInner = maybeEdit?.editedMessage?.message;
      if (editedInner) {
        const inner = normalizeMessageContent(editedInner);
        const nestedProto = inner?.protocolMessage;
        const editedTs = nestedProto?.timestampMs
          ? resolveOccurredAtDate(nestedProto.timestampMs, occurredAt.getTime())
          : occurredAt;
        const editedAtIso = editedTs.toISOString();
        const editMode = this.resolveDeliveryMode(editedTs);
        const effectiveTargetId = nestedProto?.key?.id || targetId;
        if (nestedProto?.type === 0) {
          events.push({
            sourceEventId: `wa_del:${effectiveTargetId}:for_everyone`,
            targetSourceEventId: effectiveTargetId,
            kind: "message.deleted",
            occurredAt: editedAtIso,
            mode: editMode,
            conversation,
            transport: "whatsapp",
            deletedAt: editedAtIso,
            deletionScope: "for_everyone",
          } satisfies MessageDeletedEvent);
          continue;
        }
        const unwrapped = nestedProto?.editedMessage
          ? normalizeMessageContent(nestedProto.editedMessage)
          : inner;
        const body = extractMessageBodyContent(unwrapped as WAMessageContent);
        if (body) {
          events.push({
            sourceEventId: `wa_edit:${effectiveTargetId}:${editedAtIso}`,
            targetSourceEventId: effectiveTargetId,
            kind: "message.edited",
            occurredAt: editedAtIso,
            mode: editMode,
            conversation,
            editedAt: editedAtIso,
            revision: editedAtIso,
            message: {
              transport: "whatsapp",
              contentType: body.contentType,
              ...(body.text ? { text: body.text } : {}),
              ...(body.attachments ? { attachments: body.attachments } : {}),
            },
          } satisfies MessageEditedEvent);
        }
        continue;
      }

      if (maybeEdit?.protocolMessage) {
        const protoMsg = maybeEdit.protocolMessage;
        const editedTs = protoMsg.timestampMs
          ? resolveOccurredAtDate(protoMsg.timestampMs, occurredAt.getTime())
          : occurredAt;
        const editedAtIso = editedTs.toISOString();
        const editMode = this.resolveDeliveryMode(editedTs);
        const effectiveTargetId = protoMsg.key?.id || targetId;
        if (protoMsg.editedMessage) {
          const inner = normalizeMessageContent(protoMsg.editedMessage);
          const body = extractMessageBodyContent(inner as WAMessageContent);
          if (body) {
            events.push({
              sourceEventId: `wa_edit:${effectiveTargetId}:${editedAtIso}`,
              targetSourceEventId: effectiveTargetId,
              kind: "message.edited",
              occurredAt: editedAtIso,
              mode: editMode,
              conversation,
              editedAt: editedAtIso,
              revision: editedAtIso,
              message: {
                transport: "whatsapp",
                contentType: body.contentType,
                ...(body.text ? { text: body.text } : {}),
                ...(body.attachments ? { attachments: body.attachments } : {}),
              },
            } satisfies MessageEditedEvent);
          }
          continue;
        }
        if (protoMsg.type === 0) {
          events.push({
            sourceEventId: `wa_del:${effectiveTargetId}:for_everyone`,
            targetSourceEventId: effectiveTargetId,
            kind: "message.deleted",
            occurredAt: editedAtIso,
            mode: editMode,
            conversation,
            transport: "whatsapp",
            deletedAt: editedAtIso,
            deletionScope: "for_everyone",
          } satisfies MessageDeletedEvent);
          continue;
        }
      }

      // 2. Live revoke via messages.update (Baileys process-message.js:298-308)
      if (
        item.update?.messageStubType === WAMessageStubType.REVOKE ||
        (item.update?.message === null &&
          item.update?.messageStubType !== undefined &&
          item.update?.messageStubType !== null &&
          decodeNumericLike(item.update.messageStubType) === WAMessageStubType.REVOKE)
      ) {
        events.push({
          sourceEventId: `wa_del:${targetId}:for_everyone`,
          targetSourceEventId: targetId,
          kind: "message.deleted",
          occurredAt: occurredAtIso,
          mode,
          conversation,
          transport: "whatsapp",
          deletedAt: occurredAtIso,
          deletionScope: "for_everyone",
        } satisfies MessageDeletedEvent);
      }
    }

    return events;
  }

  mapMessagesDelete(deletion: BaileysEventMap["messages.delete"]): MessageDeletedEvent[] {
    if (!("keys" in deletion) || !Array.isArray(deletion.keys)) {
      return [];
    }

    const occurredAtIso = new Date(this.now()).toISOString();
    const events: MessageDeletedEvent[] = [];

    for (const key of deletion.keys as WAMessageKey[]) {
      const remoteJid = key.remoteJid;
      const targetId = key.id;
      if (!remoteJid || !targetId || isJidStatusBroadcast(remoteJid)) continue;
      const normalizedRemote = jidNormalizedUser(remoteJid);
      if (this.isConversationExcluded(normalizedRemote)) continue;

      events.push({
        sourceEventId: `wa_del:${targetId}:for_self`,
        targetSourceEventId: targetId,
        kind: "message.deleted",
        occurredAt: occurredAtIso,
        mode: "live",
        conversation: this.buildConversationRef(normalizedRemote),
        transport: "whatsapp",
        deletedAt: occurredAtIso,
        deletionScope: "for_self",
      });
    }

    return events;
  }

  mapMessagesReaction(reactions: BaileysEventMap["messages.reaction"]): ReactionSetEvent[] {
    const events: ReactionSetEvent[] = [];

    for (const entry of reactions) {
      const remoteJid = entry.key?.remoteJid;
      const targetId = entry.key?.id;
      if (!remoteJid || !targetId || isJidStatusBroadcast(remoteJid)) continue;
      const normalizedRemote = jidNormalizedUser(remoteJid);
      if (this.isConversationExcluded(normalizedRemote)) continue;

      const reactorKey = entry.reaction?.key;
      const isSelf = Boolean(reactorKey?.fromMe);
      const rawActorJid =
        isSelf && this.ownIdentity?.id
          ? this.ownIdentity.id
          : reactorKey?.participant || reactorKey?.remoteJid || normalizedRemote;

      const occurredAt = resolveOccurredAtDate(
        entry.reaction?.senderTimestampMs,
        this.now(),
      );
      if (!this.isTimestampAllowedBySyncWindow(occurredAt, false)) {
        continue;
      }

      const occurredAtIso = occurredAt.toISOString();
      const emoji = (entry.reaction?.text ?? "").trim();
      const mode = this.resolveDeliveryMode(occurredAt);

      events.push({
        sourceEventId: `wa_react:${targetId}:${jidNormalizedUser(rawActorJid)}:${occurredAtIso}:${emoji || "remove"}`,
        kind: "reaction.set",
        occurredAt: occurredAtIso,
        mode,
        conversation: this.buildConversationRef(normalizedRemote),
        targetSourceEventId: targetId,
        transport: "whatsapp",
        actor: this.buildActorParticipant({
          jid: rawActorJid,
          displayName: isSelf ? this.ownIdentity?.name : undefined,
          isSelf,
        }),
        emoji,
        action: emoji.length > 0 ? "add" : "remove",
      });
    }

    return events;
  }

  mapHistorySet(event: {
    chats: Chat[];
    contacts: Contact[];
    messages: WAMessage[];
    lidPnMappings?: LIDMapping[];
    syncType?: number | null;
    progress?: number | null;
    chunkOrder?: number | null;
    isLatest?: boolean;
  }): IngestEvent[] {
    const mode: DeliveryMode = this.syncWindow.mode === "backfill" ? "backfill" : "live";
    const batchNow = new Date(this.now());

    // 1. Record and emit identity observations first (LID<->PN + address book/push names).
    const lidEvents = event.lidPnMappings?.length
      ? this.mapLidMappings(event.lidPnMappings, mode, batchNow)
      : [];
    const contactEvents = event.contacts.length
      ? this.mapContacts(event.contacts, mode, batchNow)
      : [];

    // 2. Emit conversation metadata / excluded metadata-only shells before messages.
    const chatEvents = event.chats.length
      ? this.mapChats(event.chats, mode, batchNow)
      : [];

    // 3. Map messages filtered by D12 syncWindow, sorted chronologically for causal order.
    const messageEvents: IngestEvent[] = [];
    const sortedMessages = [...event.messages].sort((a, b) => {
      const ta = resolveOccurredAtDate(a.messageTimestamp, 0).getTime();
      const tb = resolveOccurredAtDate(b.messageTimestamp, 0).getTime();
      return ta - tb;
    });
    for (const msg of sortedMessages) {
      messageEvents.push(
        ...this.mapWAMessage(msg, {
          fromHistorySync: true,
          mode: this.syncWindow.mode === "backfill" ? "backfill" : undefined,
        }),
      );
    }

    if (this.syncWindow.mode === "backfill") {
      this.historyChunkSeq += 1;
      const chunkParts: string[] = [];
      if (event.chunkOrder !== null && event.chunkOrder !== undefined) {
        chunkParts.push(`c${event.chunkOrder}`);
      }
      if (event.progress !== null && event.progress !== undefined) {
        chunkParts.push(`p${event.progress}`);
      }
      chunkParts.push(`s${this.historyChunkSeq}`);
      const chunkSuffix = chunkParts.join("_");

      const fromAt = this.syncWindow.fromAt.toISOString();
      const toAt = this.syncWindow.toAt.toISOString();
      const startIso = new Date(this.now()).toISOString();
      const started: HistoryStartedEvent = {
        sourceEventId: `wa_hist_start:${fromAt}:${toAt}:${event.syncType ?? "sync"}:${chunkSuffix}`,
        kind: "history.started",
        occurredAt: startIso,
        mode: "backfill",
        transport: "whatsapp",
        syncWindow: {
          fromAt,
          toAt,
          reason: this.syncWindow.reason ?? "initial_catchup",
        },
      };
      const payloadEvents: IngestEvent[] = [
        ...lidEvents,
        ...contactEvents,
        ...chatEvents,
        ...messageEvents,
      ];
      const completed: HistoryCompletedEvent = {
        sourceEventId: `wa_hist_done:${fromAt}:${toAt}:${event.syncType ?? "sync"}:${chunkSuffix}`,
        kind: "history.completed",
        occurredAt: new Date(this.now()).toISOString(),
        mode: "backfill",
        transport: "whatsapp",
        syncWindow: {
          fromAt,
          toAt,
          eventsEmitted: payloadEvents.length,
          unrecoverableGap: false,
        },
      };
      return [started, ...payloadEvents, completed];
    }

    return [...lidEvents, ...contactEvents, ...chatEvents, ...messageEvents];
  }
}

const ATTACHMENT_MIME_EXTENSION_MAP: Record<string, string> = {
  "application/pdf": ".pdf",
  "image/png": ".png",
  "image/jpeg": ".jpg",
  "image/webp": ".webp",
  "image/heic": ".heic",
  "text/calendar": ".ics",
};

export interface DownloadableMediaDescriptor {
  conversationExternalId: string;
  targetSourceEventId: string;
  eventKind: "message.created" | "message.edited";
  attachmentIndex: number;
  kind: AttachmentKind;
  mimeType?: string;
  fileName?: string;
  sizeBytes?: number;
  hasMediaKeys: boolean;
  downloadableMessage?: WAMessage;
}

export function synthesizeAttachmentFileName(params: {
  kind: AttachmentKind;
  mimeType: string;
  messageId: string;
  rawFileName?: string;
}): string {
  const cleanedRaw = toNonEmptyString(params.rawFileName, 256);
  if (cleanedRaw) {
    return cleanedRaw;
  }
  const normalizedMime = normalizeMediaMimeType(params.mimeType);
  const ext = ATTACHMENT_MIME_EXTENSION_MAP[normalizedMime] ?? ".bin";
  const cleanId = params.messageId.replace(/[^A-Za-z0-9_-]/g, "").slice(0, 64) || "msg";
  const base = `${params.kind}-${cleanId}`;
  const maxBaseLen = Math.max(1, 256 - ext.length);
  return `${base.slice(0, maxBaseLen)}${ext}`;
}

function extractMediaDescriptorFromUnwrapped(params: {
  conversationExternalId: string;
  targetSourceEventId: string;
  eventKind: "message.created" | "message.edited";
  key: WAMessageKey;
  content: WAMessageContent | null | undefined;
}): DownloadableMediaDescriptor[] {
  if (!params.content) return [];
  const primaryType = getPrimaryMessageType(params.content);
  if (!primaryType) return [];

  let kind: AttachmentKind | null = null;
  let mediaField:
    | "imageMessage"
    | "videoMessage"
    | "audioMessage"
    | "documentMessage"
    | "stickerMessage"
    | null = null;
  let rawFileName: unknown;

  switch (primaryType) {
    case "imageMessage":
      kind = "image";
      mediaField = "imageMessage";
      break;
    case "videoMessage":
      kind = "video";
      mediaField = "videoMessage";
      break;
    case "audioMessage":
      kind = "audio";
      mediaField = "audioMessage";
      break;
    case "documentMessage":
      kind = "document";
      mediaField = "documentMessage";
      rawFileName =
        params.content.documentMessage?.fileName ?? params.content.documentMessage?.title;
      break;
    case "stickerMessage":
      kind = "sticker";
      mediaField = "stickerMessage";
      break;
    default:
      // Explicitly exclude contactMessage / contactsArrayMessage and non-media types.
      return [];
  }

  const rawMedia = params.content[mediaField] as
    | {
        url?: string | null;
        directPath?: string | null;
        mediaKey?: Uint8Array | null;
        mimetype?: string | null;
        fileLength?: unknown;
      }
    | null
    | undefined;
  if (!rawMedia) return [];

  const mimeType = toNonEmptyString(rawMedia.mimetype, 128);
  const fileName = toNonEmptyString(rawFileName, 256);
  const sizeBytes = toNonNegativeInt(rawMedia.fileLength);
  const directPath = toNonEmptyString(rawMedia.directPath, 2048);
  const existingUrl = toNonEmptyString(rawMedia.url, 4096);
  const hasMediaKey = Boolean(
    rawMedia.mediaKey &&
      (rawMedia.mediaKey instanceof Uint8Array
        ? rawMedia.mediaKey.byteLength > 0
        : String(rawMedia.mediaKey).length > 0),
  );
  const hasLocation = Boolean(existingUrl || directPath);
  const hasMediaKeys = hasMediaKey && hasLocation;

  let downloadableMessage: WAMessage | undefined;
  if (hasMediaKeys) {
    const clonedMedia: Record<string, unknown> = { ...rawMedia };
    if (!("url" in clonedMedia) || !clonedMedia.url) {
      if (directPath) {
        clonedMedia.url = getUrlFromDirectPath(directPath);
      }
    }
    downloadableMessage = {
      key: {
        ...params.key,
        remoteJid: params.conversationExternalId,
        id: params.targetSourceEventId,
      },
      message: {
        [mediaField]: clonedMedia,
      } as WAMessageContent,
    };
  }

  return [
    {
      conversationExternalId: params.conversationExternalId,
      targetSourceEventId: params.targetSourceEventId,
      eventKind: params.eventKind,
      attachmentIndex: 0,
      kind,
      ...(mimeType ? { mimeType } : {}),
      ...(fileName ? { fileName } : {}),
      ...(sizeBytes !== undefined ? { sizeBytes } : {}),
      hasMediaKeys,
      ...(downloadableMessage ? { downloadableMessage } : {}),
    },
  ];
}

export function extractDownloadableMediaFromWAMessage(
  waMessage: WAMessage,
): DownloadableMediaDescriptor[] {
  const remoteJid = waMessage.key?.remoteJid;
  const messageId = waMessage.key?.id;
  if (!remoteJid || !messageId || isJidStatusBroadcast(remoteJid) || !waMessage.message) {
    return [];
  }

  const normalizedRemote = jidNormalizedUser(remoteJid);
  const rawMsg = waMessage.message;
  const maybeEditWrapper = unwrapOuterWrappersExceptEdit(rawMsg);
  if (maybeEditWrapper?.editedMessage?.message) {
    const inner = normalizeMessageContent(maybeEditWrapper.editedMessage.message);
    const nestedProto = inner?.protocolMessage;
    if (nestedProto) {
      if (nestedProto.type === 0 || !nestedProto.editedMessage) {
        return [];
      }
      const targetId = nestedProto.key?.id || messageId;
      const unwrappedEdit = normalizeMessageContent(nestedProto.editedMessage);
      return extractMediaDescriptorFromUnwrapped({
        conversationExternalId: normalizedRemote,
        targetSourceEventId: targetId,
        eventKind: "message.edited",
        key: waMessage.key,
        content: unwrappedEdit as WAMessageContent,
      });
    }
    return extractMediaDescriptorFromUnwrapped({
      conversationExternalId: normalizedRemote,
      targetSourceEventId: messageId,
      eventKind: "message.edited",
      key: waMessage.key,
      content: inner as WAMessageContent,
    });
  }

  const unwrapped = normalizeMessageContent(rawMsg);
  if (!unwrapped || unwrapped.reactionMessage) {
    return [];
  }

  if (unwrapped.protocolMessage) {
    const protoMsg = unwrapped.protocolMessage;
    const targetId = protoMsg.key?.id || messageId;
    if (targetId && protoMsg.editedMessage) {
      const inner = normalizeMessageContent(protoMsg.editedMessage);
      return extractMediaDescriptorFromUnwrapped({
        conversationExternalId: normalizedRemote,
        targetSourceEventId: targetId,
        eventKind: "message.edited",
        key: waMessage.key,
        content: inner as WAMessageContent,
      });
    }
    return [];
  }

  return extractMediaDescriptorFromUnwrapped({
    conversationExternalId: normalizedRemote,
    targetSourceEventId: messageId,
    eventKind: "message.created",
    key: waMessage.key,
    content: unwrapped as WAMessageContent,
  });
}

export function extractDownloadableMediaFromWAMessageUpdate(
  item: WAMessageUpdate,
): DownloadableMediaDescriptor[] {
  const remoteJid = item.key?.remoteJid;
  const targetId = item.key?.id;
  if (!remoteJid || !targetId || isJidStatusBroadcast(remoteJid)) {
    return [];
  }
  const normalizedRemote = jidNormalizedUser(remoteJid);

  const maybeEdit = unwrapOuterWrappersExceptEdit(
    item.update?.message as WAMessageContent | null | undefined,
  );
  const editedInner = maybeEdit?.editedMessage?.message;
  if (editedInner) {
    const inner = normalizeMessageContent(editedInner);
    const nestedProto = inner?.protocolMessage;
    if (nestedProto?.type === 0) {
      return [];
    }
    const effectiveTargetId = nestedProto?.key?.id || targetId;
    const unwrapped = nestedProto?.editedMessage
      ? normalizeMessageContent(nestedProto.editedMessage)
      : inner;
    return extractMediaDescriptorFromUnwrapped({
      conversationExternalId: normalizedRemote,
      targetSourceEventId: effectiveTargetId,
      eventKind: "message.edited",
      key: item.key,
      content: unwrapped as WAMessageContent,
    });
  }

  if (maybeEdit?.protocolMessage) {
    const protoMsg = maybeEdit.protocolMessage;
    const effectiveTargetId = protoMsg.key?.id || targetId;
    if (protoMsg.editedMessage) {
      const inner = normalizeMessageContent(protoMsg.editedMessage);
      return extractMediaDescriptorFromUnwrapped({
        conversationExternalId: normalizedRemote,
        targetSourceEventId: effectiveTargetId,
        eventKind: "message.edited",
        key: item.key,
        content: inner as WAMessageContent,
      });
    }
  }

  return [];
}

import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3-multiple-ciphers";
import {
  BufferJSON,
  initAuthCreds,
  jidNormalizedUser,
  proto,
  type AuthenticationCreds,
  type AuthenticationState,
  type SignalDataSet,
  type SignalDataTypeMap,
} from "@whiskeysockets/baileys";
import type { SecretStore } from "@mnevie/connector-kit/platform";
import {
  EncryptedDatabaseError,
  SQLITE_DEK_SECRET_KEY,
  type EncryptedConnectorStore,
} from "@mnevie/connector-kit/storage";

export const WA_CREDS_NAMESPACE = "wa_creds";
export const WA_CREDS_KEY = "creds";
export const WA_SIGNAL_NAMESPACE_PREFIX = "wa_signal:";
export const WA_LID_PN_NAMESPACE = "wa_lid_pn";
export const WA_SYNC_META_NAMESPACE = "wa_sync_meta";
export const WA_SYNC_META_KEY = "state";

const HEX_256_REGEX = /^[0-9a-f]{64}$/i;
const SQLITE_IN_CHUNK_SIZE = 400;

export interface SignalKeyBatchEntry {
  category: keyof SignalDataTypeMap;
  id: string;
  valueJson: string | null;
}

export interface SignalBatchWriteResult {
  written: number;
  deleted: number;
  transactions: number;
}

export interface LidPnMappingRecord {
  pn: string;
  lid: string;
}

export interface WhatsAppSyncMeta {
  connectedAtIso: string;
  syncWindowMode: "live" | "backfill";
  backfillDays?: number;
  lastSyncedAtIso?: string;
}

export interface OpenEncryptedSignalStoreOptions {
  store: EncryptedConnectorStore;
  secretStore: SecretStore;
  dekSecretKey?: string;
  now?: () => number;
}

export function sanitizeSignalKeyId(id: string): string {
  // SQLite TEXT primary keys store '/' and ':' natively; keep IDs injective/lossless.
  return id;
}

export function signalNamespaceFor(category: keyof SignalDataTypeMap): string {
  return `${WA_SIGNAL_NAMESPACE_PREFIX}${category}`;
}

export function serializeWithBufferJson(value: unknown): string {
  return JSON.stringify(value, BufferJSON.replacer);
}

export function deserializeWithBufferJson<T>(rawJson: string): T {
  return JSON.parse(rawJson, BufferJSON.reviver) as T;
}

export function deserializeCredsJson(rawJson: string | null): AuthenticationCreds {
  if (!rawJson) {
    return initAuthCreds();
  }
  return deserializeWithBufferJson<AuthenticationCreds>(rawJson);
}

export function deserializeSignalValue<T extends keyof SignalDataTypeMap>(
  category: T,
  rawJson: string,
): SignalDataTypeMap[T] | null {
  const parsed = deserializeWithBufferJson<SignalDataTypeMap[T] | null>(rawJson);
  if (!parsed) {
    return null;
  }
  if (category === "app-state-sync-key") {
    return proto.Message.AppStateSyncKeyData.fromObject(
      parsed as unknown as Record<string, unknown>,
    ) as unknown as SignalDataTypeMap[T];
  }
  return parsed;
}

function extractSqliteCode(err: unknown): string | undefined {
  if (typeof err === "object" && err !== null && "code" in err) {
    const code = (err as { code?: unknown }).code;
    return typeof code === "string" ? code : undefined;
  }
  return undefined;
}

export class EncryptedSignalStore {
  readonly dbPath: string;
  private db: Database.Database | null;
  private readonly now: () => number;

  private constructor(options: {
    dbPath: string;
    db: Database.Database;
    now: () => number;
  }) {
    this.dbPath = options.dbPath;
    this.db = options.db;
    this.now = options.now;
  }

  static async open(options: OpenEncryptedSignalStoreOptions): Promise<EncryptedSignalStore> {
    if (options.store.isClosed()) {
      throw new EncryptedDatabaseError(
        "database_closed",
        "Cannot open EncryptedSignalStore when parent EncryptedConnectorStore is closed.",
      );
    }

    const dbPath = path.resolve(options.store.dbPath);
    const dekSecretKey = options.dekSecretKey ?? SQLITE_DEK_SECRET_KEY;
    const now = options.now ?? (() => Date.now());

    if (!fs.existsSync(dbPath)) {
      throw new EncryptedDatabaseError(
        "wrong_key_or_corrupt",
        "Encrypted SQLite database file does not exist.",
      );
    }

    const dekHex = await options.secretStore.getSecret(dekSecretKey);
    if (!dekHex) {
      throw new EncryptedDatabaseError(
        "missing_dek",
        "Encrypted local database exists on disk but its encryption key is missing from OS SecretStore.",
      );
    }

    const normalizedDek = dekHex.trim().toLowerCase();
    if (!HEX_256_REGEX.test(normalizedDek)) {
      throw new EncryptedDatabaseError(
        "invalid_dek",
        "Database encryption key in SecretStore must be a 256-bit (64-hex) key.",
      );
    }

    let db: Database.Database;
    try {
      db = new Database(dbPath);
    } catch (err) {
      throw new EncryptedDatabaseError(
        "wrong_key_or_corrupt",
        `Failed to open encrypted signal database: ${err instanceof Error ? err.message : String(err)}`,
        { sqliteCode: extractSqliteCode(err), cause: err },
      );
    }

    try {
      db.pragma("cipher = 'chacha20'");
      db.pragma(`key = "x'${normalizedDek}'"`);
      db.prepare("SELECT count(*) AS cnt FROM sqlite_master").get();
      const quickCheckRows = db.pragma("quick_check(1)", { simple: true }) as string;
      if (quickCheckRows !== "ok") {
        throw new EncryptedDatabaseError(
          "wrong_key_or_corrupt",
          `Signal database integrity check failed: ${String(quickCheckRows)}`,
        );
      }
      db.pragma("temp_store = MEMORY");
      db.pragma("journal_mode = WAL");
      db.pragma("synchronous = FULL");
      db.pragma("foreign_keys = ON");
      db.pragma("busy_timeout = 5000");

      const tableExists = db
        .prepare(
          "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'provider_state_kv'",
        )
        .get() as { name?: string } | undefined;
      if (!tableExists?.name) {
        throw new EncryptedDatabaseError(
          "wrong_key_or_corrupt",
          "Encrypted database is missing provider_state_kv table.",
        );
      }
    } catch (err) {
      try {
        db.close();
      } catch {
        // Ignore close failure during fail-closed teardown.
      }
      if (err instanceof EncryptedDatabaseError) {
        throw err;
      }
      throw new EncryptedDatabaseError(
        "wrong_key_or_corrupt",
        `Encrypted signal database verification failed: ${err instanceof Error ? err.message : String(err)}`,
        { sqliteCode: extractSqliteCode(err), cause: err },
      );
    }

    return new EncryptedSignalStore({ dbPath, db, now });
  }

  isClosed(): boolean {
    return !this.db || !this.db.open;
  }

  private requireDb(): Database.Database {
    if (!this.db || !this.db.open) {
      throw new EncryptedDatabaseError("database_closed", "EncryptedSignalStore is closed.");
    }
    return this.db;
  }

  loadCredsJson(): string | null {
    const db = this.requireDb();
    const row = db
      .prepare("SELECT value_json FROM provider_state_kv WHERE namespace = ? AND key = ?")
      .get(WA_CREDS_NAMESPACE, WA_CREDS_KEY) as { value_json: string } | undefined;
    return row?.value_json ?? null;
  }

  saveCredsJson(credsJson: string): void {
    const db = this.requireDb();
    const updatedAtMs = this.now();
    db.prepare(
      `INSERT INTO provider_state_kv (namespace, key, value_json, updated_at_ms)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(namespace, key) DO UPDATE SET
         value_json = excluded.value_json,
         updated_at_ms = excluded.updated_at_ms`,
    ).run(WA_CREDS_NAMESPACE, WA_CREDS_KEY, credsJson, updatedAtMs);
  }

  getKeysJson(category: keyof SignalDataTypeMap, ids: readonly string[]): Record<string, string> {
    const db = this.requireDb();
    const out: Record<string, string> = {};
    if (ids.length === 0) {
      return out;
    }

    const namespace = signalNamespaceFor(category);
    const sanitizedToIds = new Map<string, string[]>();
    for (const id of ids) {
      const sanitized = sanitizeSignalKeyId(id);
      const list = sanitizedToIds.get(sanitized);
      if (list) {
        list.push(id);
      } else {
        sanitizedToIds.set(sanitized, [id]);
      }
    }

    const uniqueKeys = [...sanitizedToIds.keys()];
    const readTx = db.transaction(() => {
      for (let i = 0; i < uniqueKeys.length; i += SQLITE_IN_CHUNK_SIZE) {
        const chunk = uniqueKeys.slice(i, i + SQLITE_IN_CHUNK_SIZE);
        const placeholders = chunk.map(() => "?").join(", ");
        const rows = db
          .prepare(
            `SELECT key, value_json FROM provider_state_kv WHERE namespace = ? AND key IN (${placeholders})`,
          )
          .all(namespace, ...chunk) as Array<{ key: string; value_json: string }>;

        for (const row of rows) {
          const originalIds = sanitizedToIds.get(row.key);
          if (!originalIds) continue;
          for (const originalId of originalIds) {
            out[originalId] = row.value_json;
          }
        }
      }
    });

    readTx();
    return out;
  }

  setKeysJsonBatched(entries: readonly SignalKeyBatchEntry[]): SignalBatchWriteResult {
    const db = this.requireDb();
    if (entries.length === 0) {
      return { written: 0, deleted: 0, transactions: 0 };
    }

    const updatedAtMs = this.now();
    const upsertStmt = db.prepare(
      `INSERT INTO provider_state_kv (namespace, key, value_json, updated_at_ms)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(namespace, key) DO UPDATE SET
         value_json = excluded.value_json,
         updated_at_ms = excluded.updated_at_ms`,
    );
    const deleteStmt = db.prepare(
      "DELETE FROM provider_state_kv WHERE namespace = ? AND key = ?",
    );

    let written = 0;
    let deleted = 0;

    const writeAllInSingleTx = db.transaction((batch: readonly SignalKeyBatchEntry[]) => {
      for (const entry of batch) {
        const namespace = signalNamespaceFor(entry.category);
        const key = sanitizeSignalKeyId(entry.id);
        if (entry.valueJson === null || entry.valueJson === "null") {
          const result = deleteStmt.run(namespace, key);
          deleted += result.changes;
        } else {
          upsertStmt.run(namespace, key, entry.valueJson, updatedAtMs);
          written += 1;
        }
      }
    });

    writeAllInSingleTx(entries);
    return { written, deleted, transactions: 1 };
  }

  upsertLidPnMappings(mappings: readonly LidPnMappingRecord[]): number {
    const db = this.requireDb();
    const valid = mappings
      .filter((m) => m.pn && m.lid)
      .map((m) => ({
        pn: jidNormalizedUser(m.pn),
        lid: jidNormalizedUser(m.lid),
      }));
    if (valid.length === 0) {
      return 0;
    }

    const updatedAtMs = this.now();
    const upsertStmt = db.prepare(
      `INSERT INTO provider_state_kv (namespace, key, value_json, updated_at_ms)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(namespace, key) DO UPDATE SET
         value_json = excluded.value_json,
         updated_at_ms = excluded.updated_at_ms`,
    );

    const writeTx = db.transaction((items: readonly LidPnMappingRecord[]) => {
      for (const item of items) {
        const payload = JSON.stringify({ pn: item.pn, lid: item.lid });
        upsertStmt.run(WA_LID_PN_NAMESPACE, `lid:${item.lid}`, payload, updatedAtMs);
        upsertStmt.run(WA_LID_PN_NAMESPACE, `pn:${item.pn}`, payload, updatedAtMs);
      }
    });

    writeTx(valid);
    return valid.length;
  }

  getPnForLid(lid: string): string | null {
    const db = this.requireDb();
    const normalized = jidNormalizedUser(lid);
    const row = db
      .prepare("SELECT value_json FROM provider_state_kv WHERE namespace = ? AND key = ?")
      .get(WA_LID_PN_NAMESPACE, `lid:${normalized}`) as { value_json: string } | undefined;
    if (!row) return null;
    try {
      const parsed = JSON.parse(row.value_json) as { pn?: unknown };
      return typeof parsed.pn === "string" && parsed.pn ? parsed.pn : null;
    } catch {
      return null;
    }
  }

  getLidForPn(pn: string): string | null {
    const db = this.requireDb();
    const normalized = jidNormalizedUser(pn);
    const row = db
      .prepare("SELECT value_json FROM provider_state_kv WHERE namespace = ? AND key = ?")
      .get(WA_LID_PN_NAMESPACE, `pn:${normalized}`) as { value_json: string } | undefined;
    if (!row) return null;
    try {
      const parsed = JSON.parse(row.value_json) as { lid?: unknown };
      return typeof parsed.lid === "string" && parsed.lid ? parsed.lid : null;
    } catch {
      return null;
    }
  }

  getAllLidPnMappings(): LidPnMappingRecord[] {
    const db = this.requireDb();
    const rows = db
      .prepare("SELECT value_json FROM provider_state_kv WHERE namespace = ? AND key LIKE 'lid:%'")
      .all(WA_LID_PN_NAMESPACE) as Array<{ value_json: string }>;
    const results: LidPnMappingRecord[] = [];
    for (const row of rows) {
      try {
        const parsed = JSON.parse(row.value_json) as { pn?: unknown; lid?: unknown };
        if (typeof parsed.pn === "string" && typeof parsed.lid === "string") {
          results.push({ pn: parsed.pn, lid: parsed.lid });
        }
      } catch {
        // Ignore malformed cache row.
      }
    }
    return results;
  }

  getSyncMeta(): WhatsAppSyncMeta | null {
    const db = this.requireDb();
    const row = db
      .prepare("SELECT value_json FROM provider_state_kv WHERE namespace = ? AND key = ?")
      .get(WA_SYNC_META_NAMESPACE, WA_SYNC_META_KEY) as { value_json: string } | undefined;
    if (!row) return null;
    try {
      return JSON.parse(row.value_json) as WhatsAppSyncMeta;
    } catch {
      return null;
    }
  }

  setSyncMeta(meta: WhatsAppSyncMeta): void {
    const db = this.requireDb();
    db.prepare(
      `INSERT INTO provider_state_kv (namespace, key, value_json, updated_at_ms)
       VALUES (?, ?, ?, ?)
       ON CONFLICT(namespace, key) DO UPDATE SET
         value_json = excluded.value_json,
         updated_at_ms = excluded.updated_at_ms`,
    ).run(WA_SYNC_META_NAMESPACE, WA_SYNC_META_KEY, JSON.stringify(meta), this.now());
  }

  /**
   * Clears WhatsApp session creds and Signal pre-keys/sessions/app-state keys
   * while preserving `outbound_spool`, `installation_metadata`, `policy_cache`,
   * and `sync_cursors` (used on DisconnectReason.loggedOut -> requires_reconnect).
   */
  clearWhatsAppAuthState(): { deletedRows: number } {
    const db = this.requireDb();
    const tx = db.transaction(() => {
      const credsDel = db
        .prepare("DELETE FROM provider_state_kv WHERE namespace = ?")
        .run(WA_CREDS_NAMESPACE);
      const signalDel = db
        .prepare("DELETE FROM provider_state_kv WHERE namespace LIKE ?")
        .run(`${WA_SIGNAL_NAMESPACE_PREFIX}%`);
      const syncMetaDel = db
        .prepare("DELETE FROM provider_state_kv WHERE namespace = ?")
        .run(WA_SYNC_META_NAMESPACE);
      return credsDel.changes + signalDel.changes + syncMetaDel.changes;
    });
    return { deletedRows: tx() };
  }

  /**
   * Atomically purges unsent message.* / reaction.set events for an excluded conversation
   * from `outbound_spool` and strips `members`/`membersAdded`/`membersRemoved`/`rosterComplete`
   * from any unsent `conversation.upserted` row for that conversation (D13 / T09).
   */
  purgeExcludedConversationFromSpool(conversationExternalId: string): {
    deletedEvents: number;
    scrubbedConversations: number;
  } {
    return this.purgeExcludedConversationsFromSpool([conversationExternalId]);
  }

  /**
   * Atomically purges unsent message.* / reaction.set events for all listed excluded
   * conversations and scrubs any queued `conversation.upserted` rows to metadata-only
   * `{ externalId, type, title?, excluded: true }` inside a single SQLite transaction.
   */
  purgeExcludedConversationsFromSpool(conversationExternalIds: Iterable<string>): {
    deletedEvents: number;
    scrubbedConversations: number;
  } {
    const excludedSet = new Set<string>();
    for (const id of conversationExternalIds) {
      const trimmed = id.trim();
      if (!trimmed) continue;
      const normalized = jidNormalizedUser(trimmed);
      if (normalized) {
        excludedSet.add(normalized);
      }
    }
    if (excludedSet.size === 0) {
      return { deletedEvents: 0, scrubbedConversations: 0 };
    }
    return this.purgeSpoolWhere((convId) => excludedSet.has(convId));
  }

  /**
   * Atomically purges unsent message.* / reaction.set events for any conversation NOT in
   * `includedConversationIds` (used when switching to or modifying local `opt_in` mode)
   * and scrubs their queued `conversation.upserted` rows to metadata-only.
   */
  purgeNonIncludedConversationsFromSpool(includedConversationIds: Iterable<string>): {
    deletedEvents: number;
    scrubbedConversations: number;
  } {
    const includedSet = new Set<string>();
    for (const id of includedConversationIds) {
      const trimmed = id.trim();
      if (!trimmed) continue;
      const normalized = jidNormalizedUser(trimmed);
      if (normalized) {
        includedSet.add(normalized);
      }
    }
    return this.purgeSpoolWhere((convId) => !includedSet.has(convId));
  }

  private purgeSpoolWhere(shouldPurge: (normalizedConvId: string) => boolean): {
    deletedEvents: number;
    scrubbedConversations: number;
  } {
    const db = this.requireDb();
    const tx = db.transaction(() => {
      const rows = db
        .prepare("SELECT seq, kind, payload_json FROM outbound_spool ORDER BY seq ASC")
        .all() as Array<{ seq: number; kind: string; payload_json: string }>;

      const deleteStmt = db.prepare("DELETE FROM outbound_spool WHERE seq = ?");
      const updateStmt = db.prepare(
        "UPDATE outbound_spool SET payload_json = ?, byte_size = ? WHERE seq = ?",
      );

      let deletedEvents = 0;
      let scrubbedConversations = 0;

      for (const row of rows) {
        let parsed: Record<string, unknown>;
        try {
          parsed = JSON.parse(row.payload_json) as Record<string, unknown>;
        } catch {
          continue;
        }
        const conv = parsed.conversation as Record<string, unknown> | undefined;
        const convId = typeof conv?.externalId === "string" ? jidNormalizedUser(conv.externalId) : null;
        if (!convId || !shouldPurge(convId)) {
          continue;
        }

        if (row.kind === "conversation.upserted") {
          const alreadyScrubbed =
            parsed.excluded === true &&
            !("members" in parsed) &&
            !("membersAdded" in parsed) &&
            !("membersRemoved" in parsed) &&
            !("rosterComplete" in parsed);
          if (alreadyScrubbed) {
            continue;
          }
          const title = typeof conv?.title === "string" && conv.title.trim() ? conv.title : undefined;
          const scrubbed = {
            sourceEventId: parsed.sourceEventId,
            kind: "conversation.upserted",
            occurredAt: parsed.occurredAt,
            mode: parsed.mode,
            conversation: {
              externalId: convId,
              type: conv?.type,
              ...(title ? { title } : {}),
            },
            excluded: true,
          };
          const nextJson = JSON.stringify(scrubbed);
          updateStmt.run(nextJson, Buffer.byteLength(nextJson, "utf8"), row.seq);
          scrubbedConversations += 1;
        } else if (
          row.kind === "message.created" ||
          row.kind === "message.edited" ||
          row.kind === "message.deleted" ||
          row.kind === "reaction.set"
        ) {
          const res = deleteStmt.run(row.seq);
          deletedEvents += res.changes;
        }
      }

      return { deletedEvents, scrubbedConversations };
    });

    return tx();
  }

  countSignalKeys(category?: keyof SignalDataTypeMap): number {
    const db = this.requireDb();
    if (category) {
      const row = db
        .prepare("SELECT count(*) AS cnt FROM provider_state_kv WHERE namespace = ?")
        .get(signalNamespaceFor(category)) as { cnt: number };
      return row.cnt;
    }
    const row = db
      .prepare("SELECT count(*) AS cnt FROM provider_state_kv WHERE namespace LIKE ?")
      .get(`${WA_SIGNAL_NAMESPACE_PREFIX}%`) as { cnt: number };
    return row.cnt;
  }

  createAuthenticationState(): {
    state: AuthenticationState;
    saveCreds: () => Promise<void>;
  } {
    const creds = deserializeCredsJson(this.loadCredsJson());

    const state: AuthenticationState = {
      creds,
      keys: {
        get: async <T extends keyof SignalDataTypeMap>(
          type: T,
          ids: string[],
        ): Promise<{ [id: string]: SignalDataTypeMap[T] }> => {
          const rawById = this.getKeysJson(type, ids);
          const data: { [id: string]: SignalDataTypeMap[T] } = {};
          for (const id of ids) {
            const rawJson = rawById[id];
            if (!rawJson) continue;
            const decoded = deserializeSignalValue(type, rawJson);
            if (decoded) {
              data[id] = decoded;
            }
          }
          return data;
        },
        set: async (data: SignalDataSet): Promise<void> => {
          const entries: SignalKeyBatchEntry[] = [];
          for (const category of Object.keys(data) as Array<keyof SignalDataTypeMap>) {
            const categoryData = data[category];
            if (!categoryData) continue;
            for (const [id, value] of Object.entries(categoryData)) {
              entries.push({
                category,
                id,
                valueJson: value === null || value === undefined ? null : serializeWithBufferJson(value),
              });
            }
          }
          this.setKeysJsonBatched(entries);
        },
      },
    };

    return {
      state,
      saveCreds: async () => {
        this.saveCredsJson(serializeWithBufferJson(creds));
      },
    };
  }

  close(): void {
    if (this.db && this.db.open) {
      this.db.close();
    }
    this.db = null;
  }
}

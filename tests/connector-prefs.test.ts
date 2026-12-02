import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { createInMemorySecretStore } from "@mnevie/connector-kit/platform";
import { EncryptedConnectorStore } from "@mnevie/connector-kit/storage";
import { ConnectorPrefsStore } from "../src/store/connector-prefs.js";
import { EncryptedSignalStore } from "../src/store/signal-store.js";

const tempDirs: string[] = [];

afterEach(() => {
  while (tempDirs.length > 0) {
    fs.rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

describe("ConnectorPrefsStore & EncryptedSignalStore spool purge", () => {
  it("persists risk disclosure, sync settings, and chat catalog across reopen and clearWhatsAppAuthState, and wipes on wipeLocalState", async () => {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-prefs-"));
    tempDirs.push(dir);
    const dbPath = path.join(dir, "connector.db");
    const secretStore = createInMemorySecretStore();
    const fixedNow = Date.parse("2026-12-01T14:00:00.000Z");

    const store = await EncryptedConnectorStore.open({
      dbPath,
      secretStore,
      now: () => fixedNow,
    });
    const signalStore = await EncryptedSignalStore.open({
      store,
      secretStore,
      now: () => fixedNow,
    });
    const prefs = new ConnectorPrefsStore({ store, now: () => fixedNow });

    expect(prefs.isRiskDisclosureAccepted()).toBe(false);
    const accepted = prefs.acceptRiskDisclosure();
    expect(accepted.accepted).toBe(true);
    expect(accepted.acceptedAtIso).toBe("2026-12-01T14:00:00.000Z");

    expect(() => prefs.setSyncSettings({ mode: "backfill", backfillDays: 0 })).toThrow();
    expect(() => prefs.setSyncSettings({ mode: "backfill", backfillDays: 8 })).toThrow();
    const sync = prefs.setSyncSettings({ mode: "backfill", backfillDays: 5 });
    expect(sync).toEqual({ mode: "backfill", backfillDays: 5, localCapturePaused: false });

    prefs.setChatExcluded("120363099999999999@g.us", true);
    prefs.setChatAttachmentsEnabled("15551234567@s.whatsapp.net", true);
    prefs.upsertChatCatalogEntries([
      {
        externalId: "15551234567:1@s.whatsapp.net",
        type: "direct",
        title: "Alex",
        lastActivityIso: "2026-12-01T14:00:00.000Z",
      },
      {
        externalId: "status@broadcast",
        type: "broadcast",
        title: "Status",
        lastActivityIso: "2026-12-01T14:01:00.000Z",
      },
    ]);

    // Clearing WA auth state on loggedOut / relink MUST preserve wa_app_prefs and wa_chat_catalog.
    signalStore.saveCredsJson('{"registered":true}');
    signalStore.clearWhatsAppAuthState();
    expect(signalStore.loadCredsJson()).toBeNull();
    expect(prefs.isRiskDisclosureAccepted()).toBe(true);
    expect(prefs.getSyncSettings().backfillDays).toBe(5);
    expect(prefs.listChatCatalog()).toHaveLength(1);
    expect(prefs.listChatCatalog()[0]?.externalId).toBe("15551234567@s.whatsapp.net");

    signalStore.close();
    store.close();

    // Reopening store preserves all preferences.
    const reopened = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const reopenedPrefs = new ConnectorPrefsStore({ store: reopened });
    expect(reopenedPrefs.isRiskDisclosureAccepted()).toBe(true);
    expect(reopenedPrefs.getLocalFilterPolicy()).toEqual({
      filterMode: "opt_out",
      excludedIds: ["120363099999999999@g.us"],
      includedIds: [],
      attachmentsEnabledIds: ["15551234567@s.whatsapp.net"],
      attachmentsDisabledIds: [],
    });

    // wipeLocalState deletes everything cleanly.
    await reopened.wipeLocalState();
    expect(fs.existsSync(dbPath)).toBe(false);
  });

  it("purges excluded chat message/reaction rows and scrubs queued conversation.upserted in a single transaction", async () => {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-purge-"));
    tempDirs.push(dir);
    const dbPath = path.join(dir, "connector.db");
    const secretStore = createInMemorySecretStore();

    const store = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const signalStore = await EncryptedSignalStore.open({ store, secretStore });

    store.enqueueSpoolEvent({
      sourceEventId: "conv_excl_target",
      kind: "conversation.upserted",
      payloadJson: JSON.stringify({
        sourceEventId: "conv_excl_target",
        kind: "conversation.upserted",
        occurredAt: "2026-12-01T14:00:00.000Z",
        mode: "live",
        conversation: {
          externalId: "120363099999999999@g.us",
          type: "group",
          title: "Private Group",
        },
        excluded: false,
        rosterComplete: true,
        members: [{ externalId: "15551234567@s.whatsapp.net", identifiers: [] }],
      }),
    });
    store.enqueueSpoolEvent({
      sourceEventId: "msg_excl_1",
      kind: "message.created",
      payloadJson: JSON.stringify({
        sourceEventId: "msg_excl_1",
        kind: "message.created",
        conversation: { externalId: "120363099999999999@g.us", type: "group" },
      }),
    });
    store.enqueueSpoolEvent({
      sourceEventId: "rx_excl_1",
      kind: "reaction.set",
      payloadJson: JSON.stringify({
        sourceEventId: "rx_excl_1",
        kind: "reaction.set",
        conversation: { externalId: "120363099999999999@g.us", type: "group" },
      }),
    });
    store.enqueueSpoolEvent({
      sourceEventId: "msg_keep_1",
      kind: "message.created",
      payloadJson: JSON.stringify({
        sourceEventId: "msg_keep_1",
        kind: "message.created",
        conversation: { externalId: "15551234567@s.whatsapp.net", type: "direct" },
      }),
    });

    const result = signalStore.purgeExcludedConversationFromSpool("120363099999999999@g.us");
    expect(result).toEqual({ deletedEvents: 2, scrubbedConversations: 1 });

    const remaining = store.peekHeadSpoolEvents(10);
    expect(remaining).toHaveLength(2);
    expect(remaining.map((r) => r.sourceEventId)).toEqual(["conv_excl_target", "msg_keep_1"]);

    const scrubbed = JSON.parse(remaining[0]!.payloadJson) as Record<string, unknown>;
    expect(scrubbed).toEqual({
      sourceEventId: "conv_excl_target",
      kind: "conversation.upserted",
      occurredAt: "2026-12-01T14:00:00.000Z",
      mode: "live",
      conversation: {
        externalId: "120363099999999999@g.us",
        type: "group",
        title: "Private Group",
      },
      excluded: true,
    });
    expect("members" in scrubbed).toBe(false);
    expect("rosterComplete" in scrubbed).toBe(false);

    signalStore.close();
    store.close();
  });

  it("purges non-included conversations in opt_in mode and multiple excluded conversations in single transactions", async () => {
    const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-optin-purge-"));
    tempDirs.push(dir);
    const dbPath = path.join(dir, "connector.db");
    const secretStore = createInMemorySecretStore();

    const store = await EncryptedConnectorStore.open({ dbPath, secretStore });
    const signalStore = await EncryptedSignalStore.open({ store, secretStore });

    store.enqueueSpoolEvent({
      sourceEventId: "conv_keep",
      kind: "conversation.upserted",
      payloadJson: JSON.stringify({
        sourceEventId: "conv_keep",
        kind: "conversation.upserted",
        occurredAt: "2026-12-01T14:00:00.000Z",
        mode: "live",
        conversation: {
          externalId: "15551234567@s.whatsapp.net",
          type: "direct",
          title: "Allowed Chat",
        },
        excluded: false,
      }),
    });
    store.enqueueSpoolEvent({
      sourceEventId: "msg_keep",
      kind: "message.created",
      payloadJson: JSON.stringify({
        sourceEventId: "msg_keep",
        kind: "message.created",
        conversation: { externalId: "15551234567@s.whatsapp.net", type: "direct" },
      }),
    });
    store.enqueueSpoolEvent({
      sourceEventId: "conv_drop",
      kind: "conversation.upserted",
      payloadJson: JSON.stringify({
        sourceEventId: "conv_drop",
        kind: "conversation.upserted",
        occurredAt: "2026-12-01T14:00:00.000Z",
        mode: "live",
        conversation: {
          externalId: "120363044444444444@g.us",
          type: "group",
          title: "Not Opted In Group",
        },
        excluded: false,
        rosterComplete: true,
        members: [{ externalId: "15559998888@s.whatsapp.net", identifiers: [] }],
      }),
    });
    store.enqueueSpoolEvent({
      sourceEventId: "msg_drop",
      kind: "message.created",
      payloadJson: JSON.stringify({
        sourceEventId: "msg_drop",
        kind: "message.created",
        conversation: { externalId: "120363044444444444@g.us", type: "group" },
      }),
    });
    store.enqueueSpoolEvent({
      sourceEventId: "rx_drop",
      kind: "reaction.set",
      payloadJson: JSON.stringify({
        sourceEventId: "rx_drop",
        kind: "reaction.set",
        conversation: { externalId: "120363044444444444@g.us", type: "group" },
      }),
    });

    const optInPurge = signalStore.purgeNonIncludedConversationsFromSpool([
      "15551234567@s.whatsapp.net",
    ]);
    expect(optInPurge).toEqual({ deletedEvents: 2, scrubbedConversations: 1 });

    // Re-running on already-scrubbed rows is idempotent.
    expect(
      signalStore.purgeNonIncludedConversationsFromSpool(["15551234567@s.whatsapp.net"]),
    ).toEqual({ deletedEvents: 0, scrubbedConversations: 0 });

    const remaining = store.peekHeadSpoolEvents(10);
    expect(remaining.map((r) => r.sourceEventId)).toEqual(["conv_keep", "msg_keep", "conv_drop"]);
    const scrubbedDrop = JSON.parse(remaining[2]!.payloadJson) as Record<string, unknown>;
    expect(scrubbedDrop.excluded).toBe(true);
    expect("members" in scrubbedDrop).toBe(false);
    expect("rosterComplete" in scrubbedDrop).toBe(false);

    // Multi-ID excluded purge also purges allowed chat when excluded.
    const multiPurge = signalStore.purgeExcludedConversationsFromSpool([
      "15551234567@s.whatsapp.net",
      "120363044444444444@g.us",
    ]);
    expect(multiPurge).toEqual({ deletedEvents: 1, scrubbedConversations: 1 });
    expect(store.peekHeadSpoolEvents(10).map((r) => r.sourceEventId)).toEqual([
      "conv_keep",
      "conv_drop",
    ]);

    signalStore.close();
    store.close();
  });
});

import { describe, expect, it } from "vitest";
import { WAMessageStubType, type WAMessage } from "@whiskeysockets/baileys";
import {
  INGESTION_SCHEMA_VERSION,
  INGESTION_SCOPES,
  IngestEventsBatchRequestSchema,
  type IngestEvent,
} from "@mnevie/ingestion-protocol";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import { createWhatsAppIngestionClient } from "../src/index.js";
import {
  WhatsAppToIngestMapper,
  createBackfillSyncWindow,
  createLiveSyncWindow,
} from "../src/mapper/wa-to-ingest.js";

describe("WhatsAppToIngestMapper (schemaVersion 2.0)", () => {
  const fixedNowMs = Date.parse("2026-12-01T12:00:00.000Z");

  it("maps account.profile, LID<->PN identity.observed, groups (rosterComplete true/false), excluded metadata-only, and newsletters", () => {
    const mapper = new WhatsAppToIngestMapper({
      now: () => fixedNowMs,
      syncWindow: createLiveSyncWindow(new Date(fixedNowMs)),
      policy: {
        excludedConversationIds: ["120363099999999999@g.us"],
      },
    });

    const acctEvents = mapper.mapAccountProfile({
      id: "15550001111@s.whatsapp.net",
      lid: "11223344@lid",
      name: "Pat",
    });
    expect(acctEvents).toHaveLength(2);
    expect(acctEvents[0]).toMatchObject({
      kind: "account.profile",
      transport: "whatsapp",
      account: {
        externalId: "15550001111@s.whatsapp.net",
        displayName: "Pat",
        identifiers: [
          { type: "phone_e164", value: "+15550001111" },
          { type: "provider_user_id", value: "whatsapp_lid:11223344" },
        ],
      },
    });
    expect(acctEvents[1]).toMatchObject({
      kind: "identity.observed",
      source: "provider_map",
      subject: {
        externalId: "11223344@lid",
      },
    });

    const lidEvents = mapper.mapLidMappings([
      { pn: "15551234567@s.whatsapp.net", lid: "99887766@lid" },
    ]);
    expect(lidEvents[0]).toMatchObject({
      kind: "identity.observed",
      source: "provider_map",
      subject: {
        externalId: "99887766@lid",
        identifiers: [
          { type: "provider_user_id", value: "whatsapp_lid:99887766" },
          { type: "phone_e164", value: "+15551234567" },
        ],
      },
    });

    const contactEvents = mapper.mapContacts([
      { id: "15551234567@s.whatsapp.net", name: "Alex Saved" },
      { id: "15559998888@s.whatsapp.net", notify: "Sam Push" },
    ]);
    expect(contactEvents[0]).toMatchObject({
      source: "address_book",
      subject: { displayName: "Alex Saved" },
    });
    expect(contactEvents[1]).toMatchObject({
      source: "push_name",
      subject: { displayName: "Sam Push" },
    });

    // Excluded chat emits ONLY metadata (zero members, zero rosterComplete).
    const chatEvents = mapper.mapChats([
      { id: "120363099999999999@g.us", name: "Private Medical" },
      { id: "120363041234567890@g.us", name: "Soccer Parents" },
      { id: "120363213688640216@newsletter", name: "School News" },
      { id: "status@broadcast", name: "Status" },
    ]);
    expect(chatEvents).toHaveLength(3);
    expect(chatEvents[0]).toEqual({
      sourceEventId: expect.any(String),
      kind: "conversation.upserted",
      occurredAt: "2026-12-01T12:00:00.000Z",
      mode: "live",
      conversation: {
        externalId: "120363099999999999@g.us",
        type: "group",
        title: "Private Medical",
      },
      excluded: true,
    });
    expect(chatEvents[1]).toMatchObject({
      conversation: { externalId: "120363041234567890@g.us", type: "group" },
      excluded: false,
      rosterComplete: false,
    });
    expect(chatEvents[2]).toMatchObject({
      conversation: { externalId: "120363213688640216@newsletter", type: "broadcast" },
      excluded: false,
    });

    // Full group metadata marks rosterComplete: true.
    const groupEvents = mapper.mapGroups([
      {
        id: "120363041234567890@g.us",
        subject: "Soccer Parents",
        participants: [
          { id: "99887766@lid", admin: null },
          { id: "15550001111@s.whatsapp.net", admin: "admin" },
        ],
      },
    ]);
    expect(groupEvents[0]).toMatchObject({
      rosterComplete: true,
      excluded: false,
    });
    expect(groupEvents[0]?.members?.[0]?.identifiers).toEqual([
      { type: "provider_user_id", value: "whatsapp_lid:99887766" },
      { type: "phone_e164", value: "+15551234567" },
    ]);

    const parsed = IngestEventsBatchRequestSchema.parse({
      schemaVersion: INGESTION_SCHEMA_VERSION,
      events: [...acctEvents, ...lidEvents, ...contactEvents, ...chatEvents, ...groupEvents],
    });
    expect(parsed.events.length).toBe(9);
  });

  it("enforces D12 live-only default vs 24h-7d backfill window and T08 late-arrival coercion", () => {
    expect(() => createBackfillSyncWindow(0)).toThrow();
    expect(() => createBackfillSyncWindow(8)).toThrow();

    const connectedAt = new Date("2026-12-01T12:00:00.000Z");
    const liveMapper = new WhatsAppToIngestMapper({
      now: () => connectedAt.getTime(),
      syncWindow: createLiveSyncWindow(connectedAt),
    });

    const oldTsSec = Math.floor(Date.parse("2026-11-30T10:00:00.000Z") / 1000);
    const newTsSec = Math.floor(Date.parse("2026-12-01T12:00:05.000Z") / 1000);

    const liveHist = liveMapper.mapHistorySet({
      chats: [{ id: "15551234567@s.whatsapp.net", name: "Alex" }],
      contacts: [{ id: "15551234567@s.whatsapp.net", name: "Alex" }],
      lidPnMappings: [{ pn: "15551234567@s.whatsapp.net", lid: "99887766@lid" }],
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "HIST_OLD", fromMe: false },
          messageTimestamp: oldTsSec,
          message: { conversation: "Old message skipped in live mode" },
        },
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "HIST_NEW", fromMe: false },
          messageTimestamp: newTsSec,
          message: { conversation: "Fresh message kept" },
        },
      ] as unknown as WAMessage[],
    });

    // Live mode keeps contacts/chats/lidMappings + only messages >= connectedAt.
    expect(liveHist.some((e) => e.kind === "history.started")).toBe(false);
    expect(liveHist.some((e) => e.sourceEventId === "HIST_OLD")).toBe(false);
    expect(liveHist.some((e) => e.sourceEventId === "HIST_NEW")).toBe(true);

    // 7-day backfill emits history.started -> events (mode=backfill) -> history.completed.
    const backfillMapper = new WhatsAppToIngestMapper({
      now: () => connectedAt.getTime(),
      syncWindow: createBackfillSyncWindow(7, { now: connectedAt }),
    });
    const backfillHist = backfillMapper.mapHistorySet({
      chats: [{ id: "15551234567@s.whatsapp.net", name: "Alex" }],
      contacts: [],
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "HIST_OLD", fromMe: false },
          messageTimestamp: oldTsSec,
          message: { conversation: "Included in 7d backfill" },
        },
      ] as unknown as WAMessage[],
    });

    expect(backfillHist[0]?.kind).toBe("history.started");
    expect(backfillHist[backfillHist.length - 1]?.kind).toBe("history.completed");
    const msgEvt = backfillHist.find((e) => e.kind === "message.created");
    expect(msgEvt?.mode).toBe("backfill");

    // T08: live message >6h old is coerced to mode: "backfill".
    const eightHoursAgoSec = Math.floor((connectedAt.getTime() - 8 * 3600 * 1000) / 1000);
    const lateLive = liveMapper.mapWAMessage({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "LATE_LIVE", fromMe: false },
      messageTimestamp: eightHoursAgoSec,
      message: { conversation: "Delayed offline message" },
    } as unknown as WAMessage);
    expect(lateLive[0]?.mode).toBe("backfill");
  });

  it("maps IGNORED_MESSAGE_KEYS, normalizeMessageContent, D15 media placeholders, edits (both paths), deletes, reactions, and submits to InMemoryIngestionMockServer", async () => {
    const mapper = new WhatsAppToIngestMapper({
      now: () => fixedNowMs,
      syncWindow: createLiveSyncWindow(new Date(fixedNowMs - 60_000)),
      policy: {
        excludedConversationIds: ["120363099999999999@g.us"],
      },
    });
    mapper.setOwnIdentity({ id: "15550001111@s.whatsapp.net", name: "Pat" });

    const tsSec = Math.floor(fixedNowMs / 1000);
    const allEvents: IngestEvent[] = [];

    // 1. senderKeyDistributionMessage + messageContextInfo placed before conversation must not shadow text.
    allEvents.push(
      ...mapper.mapWAMessage({
        key: {
          remoteJid: "120363041234567890@g.us",
          participant: "15551234567@s.whatsapp.net",
          id: "MSG_GROUP_TEXT",
          fromMe: false,
        },
        pushName: "Alex",
        messageTimestamp: tsSec,
        message: {
          senderKeyDistributionMessage: { groupId: "120363041234567890@g.us" },
          messageContextInfo: {},
          ephemeralMessage: {
            message: {
              extendedTextMessage: {
                text: "Practice at 5pm",
                contextInfo: { stanzaId: "MSG_PREV_1" },
              },
            },
          },
        },
      } as unknown as WAMessage),
    );

    // 2. Excluded chat message is dropped locally.
    expect(
      mapper.mapWAMessage({
        key: { remoteJid: "120363099999999999@g.us", id: "MSG_EXCL", fromMe: false },
        messageTimestamp: tsSec,
        message: { conversation: "Should be dropped" },
      } as unknown as WAMessage),
    ).toEqual([]);

    // 3. status@broadcast is skipped.
    expect(
      mapper.mapWAMessage({
        key: { remoteJid: "status@broadcast", id: "MSG_STATUS", fromMe: false },
        messageTimestamp: tsSec,
        message: { conversation: "Story" },
      } as unknown as WAMessage),
    ).toEqual([]);

    // 4. Media-only imageMessage without caption satisfies schema via D15 placeholder { uploaded: false }.
    allEvents.push(
      ...mapper.mapWAMessage({
        key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_IMG_ONLY", fromMe: false },
        messageTimestamp: tsSec + 1,
        message: {
          viewOnceMessageV2: {
            message: {
              imageMessage: { mimetype: "image/jpeg", fileLength: 42000 },
            },
          },
        },
      } as unknown as WAMessage),
    );

    // 5. Edit via messages.update AND edit via messages.upsert produce identical sourceEventId.
    const editFromUpdate = mapper.mapMessagesUpdate([
      {
        key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_GROUP_TEXT", fromMe: false },
        update: {
          messageTimestamp: tsSec + 2,
          message: {
            editedMessage: {
              message: { conversation: "Practice at 5:30pm" },
            },
          },
        },
      },
    ]);
    const editFromUpsert = mapper.mapWAMessage({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_GROUP_TEXT", fromMe: false },
      messageTimestamp: tsSec + 2,
      message: {
        editedMessage: {
          message: { conversation: "Practice at 5:30pm" },
        },
      },
    } as unknown as WAMessage);
    expect(editFromUpdate).toEqual(editFromUpsert);
    allEvents.push(...editFromUpdate);

    // 6. Sparse deletes: REVOKE (for_everyone) and messages.delete (for_self).
    allEvents.push(
      ...mapper.mapMessagesUpdate([
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_IMG_ONLY", fromMe: false },
          update: { message: null, messageStubType: WAMessageStubType.REVOKE },
        },
      ]),
      ...mapper.mapMessagesDelete({
        keys: [{ remoteJid: "15551234567@s.whatsapp.net", id: "MSG_SELF_DEL", fromMe: true }],
      }),
    );

    // 7. Reactions: add ("👍") and remove ("").
    allEvents.push(
      ...mapper.mapMessagesReaction([
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_GROUP_TEXT" },
          reaction: {
            key: { remoteJid: "15551234567@s.whatsapp.net", id: "RX_1", fromMe: true },
            text: "👍",
            senderTimestampMs: (tsSec + 3) * 1000,
          },
        },
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_GROUP_TEXT" },
          reaction: {
            key: { remoteJid: "15551234567@s.whatsapp.net", id: "RX_2", fromMe: true },
            text: "",
            senderTimestampMs: (tsSec + 4) * 1000,
          },
        },
      ]),
    );

    const validatedBatch = IngestEventsBatchRequestSchema.parse({
      schemaVersion: INGESTION_SCHEMA_VERSION,
      events: allEvents,
    });

    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_map_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: ["120363099999999999@g.us"],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "wa", "map", "token1"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_map_1",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const client = createWhatsAppIngestionClient({
      baseUrl: "https://ingest.mnevie.test/v1",
      clientVersion: "0.1.0",
      getAccessToken: () => bearer,
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });

    const res = await client.ingestEvents(validatedBatch.events);
    expect(res.receipts).toHaveLength(allEvents.length);
    expect(res.receipts.every((r) => r.status === "accepted")).toBe(true);
  });
});

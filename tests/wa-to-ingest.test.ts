import v8 from "node:v8";
import { describe, expect, it } from "vitest";
import { proto, WAMessageStubType, type WAMessage } from "@whiskeysockets/baileys";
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
  extractDownloadableMediaFromWAMessage,
  extractDownloadableMediaFromWAMessageUpdate,
  synthesizeAttachmentFileName,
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

  it("decodes structured-cloned protobufjs Long fields (messageTimestamp, D12, T08, fileLength, high!==0 senderTimestampMs, history sort)", () => {
    const connectedAtMs = Date.parse("2026-12-01T12:00:00.000Z");
    const connectedAtSec = Math.floor(connectedAtMs / 1000);
    const oldHistorySec = connectedAtSec - 86_400; // 24h before connectedAt (dropped in D12 live)
    const lateLiveSec = connectedAtSec - 8 * 3600; // 8h before connectedAt (T08 -> backfill)
    const freshLiveSec = connectedAtSec + 10;
    const newerLiveSec = connectedAtSec + 20;
    const reactionMs = connectedAtMs + 15_000; // > 2^32 so high !== 0

    const cloneDecoded = (msgObj: Parameters<typeof proto.WebMessageInfo.encode>[0]): WAMessage => {
      const encoded = proto.WebMessageInfo.encode(msgObj).finish();
      const decoded = proto.WebMessageInfo.decode(encoded);
      return v8.deserialize(v8.serialize(decoded)) as WAMessage;
    };

    const imgWithReaction = structuredClone(
      proto.WebMessageInfo.decode(
        proto.WebMessageInfo.encode({
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "LONG_IMG_1", fromMe: false },
          messageTimestamp: freshLiveSec,
          message: {
            imageMessage: {
              mimetype: "image/jpeg",
              fileLength: 42_000,
              caption: "Photo",
            },
          },
          reactions: [
            {
              key: { remoteJid: "15551234567@s.whatsapp.net", id: "LONG_RX_1", fromMe: true },
              text: "❤️",
              senderTimestampMs: reactionMs,
            },
          ],
        }).finish(),
      ),
    ) as WAMessage;

    // Verify prototype was indeed stripped by structured clone.
    expect(typeof (imgWithReaction.messageTimestamp as unknown as { toNumber?: unknown }).toNumber).toBe("undefined");
    expect((imgWithReaction.reactions?.[0]?.senderTimestampMs as unknown as { high: number }).high).not.toBe(0);

    const mapper = new WhatsAppToIngestMapper({
      now: () => connectedAtMs + 60_000,
      syncWindow: createLiveSyncWindow(new Date(connectedAtMs)),
    });
    mapper.setOwnIdentity({ id: "15550001111@s.whatsapp.net", name: "Pat" });

    // 1. Live message: occurredAt, sizeBytes, and 64-bit high!==0 reaction senderTimestampMs.
    const mappedImg = mapper.mapWAMessage(imgWithReaction);
    expect(mappedImg).toHaveLength(2);
    expect(mappedImg[0]).toMatchObject({
      kind: "reaction.set",
      targetSourceEventId: "LONG_IMG_1",
      occurredAt: new Date(reactionMs).toISOString(),
      emoji: "❤️",
      action: "add",
    });
    expect(mappedImg[1]).toMatchObject({
      kind: "message.created",
      sourceEventId: "LONG_IMG_1",
      occurredAt: new Date(freshLiveSec * 1000).toISOString(),
      mode: "live",
      message: {
        contentType: "image",
        text: "Photo",
        attachments: [{ kind: "image", uploaded: false, sizeBytes: 42_000 }],
      },
    });

    // 2. T08: >6h old live structured-cloned Long message is coerced to backfill with real occurredAt.
    const lateCloned = cloneDecoded({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "LONG_LATE", fromMe: false },
      messageTimestamp: lateLiveSec,
      message: { conversation: "Delayed offline message" },
    });
    const mappedLate = mapper.mapWAMessage(lateCloned);
    expect(mappedLate).toHaveLength(1);
    expect(mappedLate[0]).toMatchObject({
      sourceEventId: "LONG_LATE",
      occurredAt: new Date(lateLiveSec * 1000).toISOString(),
      mode: "backfill",
    });

    // 3. D12 live-only filtering + chronological sort of structured-cloned Long history messages.
    const histOld = cloneDecoded({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "LONG_HIST_OLD", fromMe: false },
      messageTimestamp: oldHistorySec,
      message: { conversation: "Old history" },
    });
    const histNew2 = cloneDecoded({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "LONG_HIST_2", fromMe: false },
      messageTimestamp: newerLiveSec,
      message: { conversation: "Second" },
    });
    const histNew1 = cloneDecoded({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "LONG_HIST_1", fromMe: false },
      messageTimestamp: freshLiveSec,
      message: { conversation: "First" },
    });

    const histEvents = mapper.mapHistorySet({
      chats: [],
      contacts: [],
      messages: [histNew2, histOld, histNew1],
    });
    expect(histEvents.map((e) => e.sourceEventId)).toEqual(["LONG_HIST_1", "LONG_HIST_2"]);
  });

  it("disambiguates sequential chunked backfill mapHistorySet batches without 409 event_conflict", async () => {
    let clockMs = Date.parse("2026-12-01T12:00:00.000Z");
    const mapper = new WhatsAppToIngestMapper({
      now: () => clockMs,
      syncWindow: createBackfillSyncWindow(3, { now: new Date(clockMs) }),
    });

    const chunk1Ts = Math.floor(Date.parse("2026-11-30T10:00:00.000Z") / 1000);
    const chunk2Ts = Math.floor(Date.parse("2026-11-30T11:00:00.000Z") / 1000);

    const chunk1 = mapper.mapHistorySet({
      chats: [],
      contacts: [],
      syncType: 3,
      progress: 50,
      isLatest: false,
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "CHUNK1_MSG", fromMe: false },
          messageTimestamp: chunk1Ts,
          message: { conversation: "Chunk 1" },
        } as unknown as WAMessage,
      ],
    });

    clockMs += 5_000;
    const chunk2 = mapper.mapHistorySet({
      chats: [],
      contacts: [],
      syncType: 3,
      progress: 100,
      isLatest: true,
      messages: [
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "CHUNK2_MSG_A", fromMe: false },
          messageTimestamp: chunk2Ts,
          message: { conversation: "Chunk 2a" },
        } as unknown as WAMessage,
        {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "CHUNK2_MSG_B", fromMe: false },
          messageTimestamp: chunk2Ts + 1,
          message: { conversation: "Chunk 2b" },
        } as unknown as WAMessage,
      ],
    });

    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_chunk_1",
      provider: "whatsapp",
      captureEnabled: true,
      generation: 1,
      minClientVersion: "0.1.0",
      revoked: false,
      tenantDeleted: false,
      filterMode: "opt_out",
      excludedConversationIds: [],
      attachmentsEnabledConversationIds: [],
      status: "connected",
    });
    const bearer = ["test", "wa", "chunk", "tok1"].join("_");
    server.seedToken({
      token: bearer,
      installationId: "inst_wa_chunk_1",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const client = createWhatsAppIngestionClient({
      baseUrl: "https://ingest.mnevie.test/v1",
      clientVersion: "0.1.0",
      getAccessToken: () => bearer,
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });

    const res1 = await client.ingestEvents(chunk1);
    const res2 = await client.ingestEvents(chunk2);
    expect(res1.receipts.every((r) => r.status === "accepted")).toBe(true);
    expect(res2.receipts.every((r) => r.status === "accepted")).toBe(true);
    expect(chunk1[0]?.sourceEventId).not.toBe(chunk2[0]?.sourceEventId);
    expect(chunk1[chunk1.length - 1]?.sourceEventId).not.toBe(chunk2[chunk2.length - 1]?.sourceEventId);
  });

  it("maps null-body WAMessageStubType.REVOKE and nested editedMessage.message.protocolMessage in mapWAMessage", () => {
    const mapper = new WhatsAppToIngestMapper({
      now: () => fixedNowMs,
      syncWindow: createLiveSyncWindow(new Date(fixedNowMs - 60_000)),
    });
    const tsSec = Math.floor(fixedNowMs / 1000);

    const revoked = mapper.mapWAMessage({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_FOLDED_REVOKE", fromMe: false },
      messageTimestamp: tsSec,
      message: null,
      messageStubType: WAMessageStubType.REVOKE,
    } as unknown as WAMessage);

    expect(revoked).toEqual([
      {
        sourceEventId: "wa_del:MSG_FOLDED_REVOKE:for_everyone",
        targetSourceEventId: "MSG_FOLDED_REVOKE",
        kind: "message.deleted",
        occurredAt: new Date(tsSec * 1000).toISOString(),
        mode: "live",
        conversation: { externalId: "15551234567@s.whatsapp.net", type: "direct" },
        transport: "whatsapp",
        deletedAt: new Date(tsSec * 1000).toISOString(),
        deletionScope: "for_everyone",
      },
    ]);

    const nestedEdited = mapper.mapWAMessage({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "WRAPPER_MSG_ID", fromMe: false },
      messageTimestamp: tsSec,
      message: {
        editedMessage: {
          message: {
            protocolMessage: {
              key: { remoteJid: "15551234567@s.whatsapp.net", id: "TARGET_EDIT_ID", fromMe: false },
              type: proto.Message.ProtocolMessage.Type.MESSAGE_EDIT,
              editedMessage: {
                conversation: "Updated nested edit text",
              },
              timestampMs: (tsSec + 5) * 1000,
            },
          },
        },
      },
    } as unknown as WAMessage);

    expect(nestedEdited).toEqual([
      {
        sourceEventId: `wa_edit:TARGET_EDIT_ID:${new Date((tsSec + 5) * 1000).toISOString()}`,
        targetSourceEventId: "TARGET_EDIT_ID",
        kind: "message.edited",
        occurredAt: new Date((tsSec + 5) * 1000).toISOString(),
        mode: "live",
        conversation: { externalId: "15551234567@s.whatsapp.net", type: "direct" },
        editedAt: new Date((tsSec + 5) * 1000).toISOString(),
        revision: new Date((tsSec + 5) * 1000).toISOString(),
        message: {
          transport: "whatsapp",
          contentType: "text",
          text: "Updated nested edit text",
        },
      },
    ]);
  });

  it("handles ephemeralMessage wrapping editedMessage and protocolMessage.timestampMs in mapWAMessage and mapMessagesUpdate", () => {
    const mapper = new WhatsAppToIngestMapper({
      now: () => fixedNowMs,
      syncWindow: createLiveSyncWindow(new Date(fixedNowMs - 60_000)),
    });
    const tsSec = Math.floor(fixedNowMs / 1000);
    const nineHoursAgoMs = fixedNowMs - 9 * 3600 * 1000;

    // 1. ephemeralMessage wrapping editedMessage.message.{conversation} emits message.edited (not message.created).
    const ephemeralWrappedEdit = mapper.mapWAMessage({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "MSG_EPHEM_EDIT_1", fromMe: false },
      messageTimestamp: tsSec + 10,
      message: {
        ephemeralMessage: {
          message: {
            editedMessage: {
              message: {
                conversation: "Edited inside ephemeral wrapper",
              },
            },
          },
        },
      },
    } as unknown as WAMessage);
    expect(ephemeralWrappedEdit).toHaveLength(1);
    expect(ephemeralWrappedEdit[0]).toMatchObject({
      kind: "message.edited",
      targetSourceEventId: "MSG_EPHEM_EDIT_1",
      message: { text: "Edited inside ephemeral wrapper" },
    });

    // 2. ephemeralMessage wrapping editedMessage.message.protocolMessage uses protoMsg.timestampMs + T08 backfill mode.
    const ephemeralProtoEdit = mapper.mapWAMessage({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "WRAPPER_EPHEM_2", fromMe: false },
      messageTimestamp: tsSec,
      message: {
        ephemeralMessage: {
          message: {
            editedMessage: {
              message: {
                protocolMessage: {
                  key: { remoteJid: "15551234567@s.whatsapp.net", id: "TARGET_EPHEM_2", fromMe: false },
                  type: proto.Message.ProtocolMessage.Type.MESSAGE_EDIT,
                  editedMessage: { conversation: "Backfill proto edit" },
                  timestampMs: nineHoursAgoMs,
                },
              },
            },
          },
        },
      },
    } as unknown as WAMessage);
    expect(ephemeralProtoEdit).toMatchObject([
      {
        sourceEventId: `wa_edit:TARGET_EPHEM_2:${new Date(nineHoursAgoMs).toISOString()}`,
        targetSourceEventId: "TARGET_EPHEM_2",
        kind: "message.edited",
        occurredAt: new Date(nineHoursAgoMs).toISOString(),
        mode: "backfill",
        editedAt: new Date(nineHoursAgoMs).toISOString(),
      },
    ]);

    // 3. ephemeralMessage wrapping inline protocolMessage REVOKE uses protoMsg.timestampMs.
    const ephemeralRevoke = mapper.mapWAMessage({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "WRAPPER_REV_3", fromMe: false },
      messageTimestamp: tsSec,
      message: {
        ephemeralMessage: {
          message: {
            protocolMessage: {
              key: { remoteJid: "15551234567@s.whatsapp.net", id: "TARGET_REV_3", fromMe: false },
              type: proto.Message.ProtocolMessage.Type.REVOKE,
              timestampMs: nineHoursAgoMs,
            },
          },
        },
      },
    } as unknown as WAMessage);
    expect(ephemeralRevoke).toMatchObject([
      {
        sourceEventId: "wa_del:TARGET_REV_3:for_everyone",
        targetSourceEventId: "TARGET_REV_3",
        kind: "message.deleted",
        occurredAt: new Date(nineHoursAgoMs).toISOString(),
        deletedAt: new Date(nineHoursAgoMs).toISOString(),
        mode: "backfill",
      },
    ]);

    // 4. mapMessagesUpdate nested protocolMessage.timestampMs inside ephemeralMessage.
    const updateProtoEdit = mapper.mapMessagesUpdate([
      {
        key: { remoteJid: "15551234567@s.whatsapp.net", id: "UPD_TARGET_1", fromMe: false },
        update: {
          messageTimestamp: tsSec,
          message: {
            ephemeralMessage: {
              message: {
                editedMessage: {
                  message: {
                    protocolMessage: {
                      key: { remoteJid: "15551234567@s.whatsapp.net", id: "UPD_TARGET_1", fromMe: false },
                      type: proto.Message.ProtocolMessage.Type.MESSAGE_EDIT,
                      editedMessage: { conversation: "Updated via nested proto timestamp" },
                      timestampMs: (tsSec + 42) * 1000,
                    },
                  },
                },
              },
            },
          },
        },
      },
    ]);
    expect(updateProtoEdit).toMatchObject([
      {
        sourceEventId: `wa_edit:UPD_TARGET_1:${new Date((tsSec + 42) * 1000).toISOString()}`,
        targetSourceEventId: "UPD_TARGET_1",
        kind: "message.edited",
        occurredAt: new Date((tsSec + 42) * 1000).toISOString(),
      },
    ]);
  });

  it("guards opt_in without includedConversationIds, enforces local opt_in allowlist, and checks attachment opt-in", () => {
    const serverOptInMapper = new WhatsAppToIngestMapper({
      now: () => fixedNowMs,
      syncWindow: createLiveSyncWindow(new Date(fixedNowMs - 60_000)),
      policy: {
        filterMode: "opt_in",
        // InstallationPolicyResponse omits includedConversationIds
        excludedConversationIds: ["120363099999999999@g.us"],
      },
    });
    expect(serverOptInMapper.isConversationExcluded("15551234567@s.whatsapp.net")).toBe(false);
    expect(serverOptInMapper.isConversationExcluded("120363099999999999@g.us")).toBe(true);

    const localOptInMapper = new WhatsAppToIngestMapper({
      now: () => fixedNowMs,
      syncWindow: createLiveSyncWindow(new Date(fixedNowMs - 60_000)),
      policy: {
        filterMode: "opt_in",
        includedConversationIds: ["15551234567@s.whatsapp.net"],
        attachmentsEnabledConversationIds: [
          "15551234567@s.whatsapp.net",
          "120363099999999999@g.us",
        ],
        excludedConversationIds: ["120363099999999999@g.us"],
      },
    });
    expect(localOptInMapper.isConversationExcluded("15551234567@s.whatsapp.net")).toBe(false);
    expect(localOptInMapper.isConversationExcluded("15559998888@s.whatsapp.net")).toBe(true);
    expect(localOptInMapper.isConversationAttachmentsEnabled("15551234567@s.whatsapp.net")).toBe(true);
    expect(localOptInMapper.isConversationAttachmentsEnabled("15559998888@s.whatsapp.net")).toBe(false);
    expect(localOptInMapper.isConversationAttachmentsEnabled("120363099999999999@g.us")).toBe(false);
  });

  it("extracts downloadable media descriptors across wrappers/edits, populates directPath url, excludes contacts, and synthesizes fileNames", () => {
    expect(
      synthesizeAttachmentFileName({
        kind: "image",
        mimeType: "image/heif; charset=utf-8",
        messageId: "MSG:1/2",
      }),
    ).toBe("image-MSG12.heic");
    expect(
      synthesizeAttachmentFileName({
        kind: "document",
        mimeType: "application/pdf",
        messageId: "MSG_DOC",
        rawFileName: "  Statement 2026.pdf  ",
      }),
    ).toBe("Statement 2026.pdf");
    expect(
      synthesizeAttachmentFileName({
        kind: "document",
        mimeType: "text/calendar",
        messageId: "MSG_ICS",
      }),
    ).toBe("document-MSG_ICS.ics");

    const directPathOnlyMsg = {
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "WRAP_IMG_1", fromMe: false },
      message: {
        ephemeralMessage: {
          message: {
            viewOnceMessageV2: {
              message: {
                imageMessage: {
                  directPath: "/v/t62.7118-24/12345_enc",
                  mediaKey: Buffer.alloc(32, 9),
                  mimetype: "image/png",
                  fileLength: 1024,
                },
              },
            },
          },
        },
      },
    };
    const imgDescriptors = extractDownloadableMediaFromWAMessage(directPathOnlyMsg);
    expect(imgDescriptors).toHaveLength(1);
    expect(imgDescriptors[0]).toMatchObject({
      conversationExternalId: "15551234567@s.whatsapp.net",
      targetSourceEventId: "WRAP_IMG_1",
      eventKind: "message.created",
      kind: "image",
      mimeType: "image/png",
      sizeBytes: 1024,
      hasMediaKeys: true,
    });
    expect(imgDescriptors[0]!.downloadableMessage?.message?.imageMessage?.url).toBe(
      "https://mmg.whatsapp.net/v/t62.7118-24/12345_enc",
    );

    const docWithCaptionEdit = extractDownloadableMediaFromWAMessage({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "WRAP_EDIT_1", fromMe: false },
      message: {
        protocolMessage: {
          key: { remoteJid: "15551234567@s.whatsapp.net", id: "ORIG_DOC_1", fromMe: false },
          type: proto.Message.ProtocolMessage.Type.MESSAGE_EDIT,
          editedMessage: {
            documentWithCaptionMessage: {
              message: {
                documentMessage: {
                  url: "https://mmg.whatsapp.net/doc",
                  mediaKey: Buffer.alloc(32, 3),
                  mimetype: "application/pdf",
                  fileName: "edited.pdf",
                  fileLength: 2048,
                },
              },
            },
          },
        },
      },
    });
    expect(docWithCaptionEdit).toHaveLength(1);
    expect(docWithCaptionEdit[0]).toMatchObject({
      targetSourceEventId: "ORIG_DOC_1",
      eventKind: "message.edited",
      kind: "document",
      fileName: "edited.pdf",
      mimeType: "application/pdf",
      sizeBytes: 2048,
      hasMediaKeys: true,
    });

    const updateEdit = extractDownloadableMediaFromWAMessageUpdate({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "UPD_DOC_1", fromMe: false },
      update: {
        message: {
          editedMessage: {
            message: {
              protocolMessage: {
                key: { remoteJid: "15551234567@s.whatsapp.net", id: "UPD_DOC_1", fromMe: false },
                type: proto.Message.ProtocolMessage.Type.MESSAGE_EDIT,
                editedMessage: {
                  imageMessage: {
                    url: "https://mmg.whatsapp.net/edited-img",
                    mediaKey: Buffer.alloc(32, 4),
                    mimetype: "image/jpeg",
                    fileLength: 512,
                  },
                },
              },
            },
          },
        },
      },
    });
    expect(updateEdit).toHaveLength(1);
    expect(updateEdit[0]).toMatchObject({
      targetSourceEventId: "UPD_DOC_1",
      eventKind: "message.edited",
      kind: "image",
      mimeType: "image/jpeg",
      sizeBytes: 512,
      hasMediaKeys: true,
    });

    const contactOnly = extractDownloadableMediaFromWAMessage({
      key: { remoteJid: "15551234567@s.whatsapp.net", id: "CONTACT_1", fromMe: false },
      message: {
        contactMessage: {
          displayName: "Pat",
          vcard: "BEGIN:VCARD\nEND:VCARD",
        },
      },
    });
    expect(contactOnly).toEqual([]);
  });
});

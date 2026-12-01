import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { ESLint } from "eslint";
import { describe, expect, it } from "vitest";
import {
  GOLDEN_WHATSAPP_GROUP_MESSAGE,
  INGESTION_SCHEMA_VERSION,
  INGESTION_SCOPES,
} from "@mnevie/ingestion-protocol";
import { InMemoryIngestionMockServer } from "@mnevie/ingestion-client/testing";
import {
  APP_NAME,
  createWhatsAppIngestionClient,
  validateWhatsAppBatch,
} from "../src/index.js";

describe("mnevie-whatsapp-connector M4.1 smoke", () => {
  it("submits WhatsApp golden batch via vendored @mnevie/ingestion-client", async () => {
    expect(APP_NAME).toBe("mnevie-whatsapp-connector");
    expect(INGESTION_SCHEMA_VERSION).toBe("2.0");

    const parsedBatch = validateWhatsAppBatch(GOLDEN_WHATSAPP_GROUP_MESSAGE);
    const server = new InMemoryIngestionMockServer();
    server.seedInstallation({
      installationId: "inst_wa_smoke_001",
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
    const testBearer = ["test", "wa", "token", "001"].join("_");
    server.seedToken({
      token: testBearer,
      installationId: "inst_wa_smoke_001",
      generation: 1,
      scopes: [...INGESTION_SCOPES],
    });

    const client = createWhatsAppIngestionClient({
      baseUrl: "https://ingest.mnevie.test/v1",
      clientVersion: "0.1.0",
      getAccessToken: () => testBearer,
      fetchImpl: (input, init) => server.handleRequest(new Request(input, init)),
    });

    const res = await client.ingestEvents(parsedBatch.events);
    expect(res.receipts.length).toBe(parsedBatch.events.length);
    expect(res.receipts.every((r) => r.status === "accepted")).toBe(true);
  });

  it("forbids process.platform across all source directories", async () => {
    const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), "mnevie-wa-eslint-"));
    try {
      const eslint = new ESLint({
        overrideConfigFile: path.resolve("eslint.config.mjs"),
        cwd: tempDir,
      });
      const dotAccess = ["process", "platform"].join(".");
      const results = await eslint.lintText(`export const p = ${dotAccess};\n`, {
        filePath: path.join(tempDir, "src", "platform", "disallowed.ts"),
      });
      expect(results.reduce((sum, r) => sum + r.errorCount, 0)).toBeGreaterThan(0);
    } finally {
      fs.rmSync(tempDir, { recursive: true, force: true });
    }
  });
});

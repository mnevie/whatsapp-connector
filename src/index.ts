import {
  INGESTION_API_BASE_URL,
  INGESTION_SCHEMA_VERSION,
  IngestEventsBatchRequestSchema,
  type IngestEventsBatchRequest,
} from "@mnevie/ingestion-protocol";
import { IngestionClient, type IngestionClientConfig } from "@mnevie/ingestion-client";

export const APP_NAME = "mnevie-whatsapp-connector" as const;

export function createWhatsAppIngestionClient(
  config: IngestionClientConfig,
): IngestionClient {
  return new IngestionClient({
    ...config,
    baseUrl: config.baseUrl ?? INGESTION_API_BASE_URL,
  });
}

export function validateWhatsAppBatch(payload: unknown): IngestEventsBatchRequest {
  return IngestEventsBatchRequestSchema.parse(payload);
}

export { INGESTION_SCHEMA_VERSION };

export * from "./store/signal-store.js";
export * from "./store/connector-prefs.js";
export * from "./worker/ipc-protocol.js";
export * from "./worker/baileys-session.js";
export * from "./worker/baileys-worker.js";
export * from "./worker/electron-worker-host.js";
export * from "./mapper/wa-to-ingest.js";
export * from "./media/wa-attachment-uploader.js";
export * from "./runtime/whatsapp-connector-service.js";
export * from "./ui/ipc-types.js";
export * from "./ui/control-window.js";

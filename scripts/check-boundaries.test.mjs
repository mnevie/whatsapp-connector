import assert from "node:assert/strict";
import fs from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { checkBoundaries, ROOT } from "./check-boundaries.mjs";

function makeTempRepo() {
  const dir = fs.mkdtempSync(path.join(tmpdir(), "mnevie-wa-boundary-"));
  fs.mkdirSync(path.join(dir, "src"), { recursive: true });
  fs.writeFileSync(
    path.join(dir, "package.json"),
    JSON.stringify(
      {
        name: "mnevie-whatsapp-connector",
        version: "0.1.0",
        private: true,
        type: "module",
        dependencies: {
          "@mnevie/ingestion-protocol": "0.2.0",
          "@mnevie/ingestion-client": "0.2.0",
        },
      },
      null,
      2,
    ),
  );
  fs.writeFileSync(
    path.join(dir, "src/index.ts"),
    'import { INGESTION_SCHEMA_VERSION } from "@mnevie/ingestion-protocol";\nexport const v = INGESTION_SCHEMA_VERSION;\n',
  );
  return dir;
}

test("clean repository passes boundary checks", () => {
  const result = checkBoundaries(ROOT);
  assert.ok(result.packageFilesChecked >= 1);
  assert.ok(result.sourceFilesChecked >= 1);
});

test("allows Baileys in whatsapp-connector while still blocking private @mnevie packages", (t) => {
  const dir = makeTempRepo();
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));

  const baileysPkg = ["@whiskeysockets", "baileys"].join("/");
  fs.writeFileSync(
    path.join(dir, "package.json"),
    JSON.stringify(
      {
        name: "mnevie-whatsapp-connector",
        version: "0.1.0",
        dependencies: { [baileysPkg]: "7.0.0-rc14" },
      },
      null,
      2,
    ),
  );
  fs.writeFileSync(
    path.join(dir, "src/wa.ts"),
    ["import makeWASocket from \"", baileysPkg, "\";\nexport const s = makeWASocket;\n"].join(""),
  );
  assert.doesNotThrow(() => checkBoundaries(dir));

  const privatePkg = ["@mnevie", "db"].join("/");
  fs.writeFileSync(
    path.join(dir, "src/private.ts"),
    `import { db } from "${privatePkg}";\nexport const x = db;\n`,
  );
  assert.throws(() => checkBoundaries(dir), /Forbidden private @mnevie package/);
  fs.unlinkSync(path.join(dir, "src/private.ts"));

  const appPkg = ["pipeline", "worker"].join("-");
  fs.writeFileSync(path.join(dir, "src/app-ref.ts"), `import "${appPkg}";\n`);
  assert.throws(() => checkBoundaries(dir), /Forbidden internal mnevie\/app reference/);
});

test("rejects internal URLs, GCP project IDs, secrets, and personal PII", (t) => {
  const dir = makeTempRepo();
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));

  fs.writeFileSync(
    path.join(dir, "src/cluster.ts"),
    `export const url = "http://service.default.${["svc", "cluster", "local"].join(".")}:3006";\n`,
  );
  assert.throws(() => checkBoundaries(dir), /internal cluster domain/);
  fs.unlinkSync(path.join(dir, "src/cluster.ts"));

  fs.writeFileSync(
    path.join(dir, "src/gcp.ts"),
    `export const proj = "${["mnevie-prod", "d9e7"].join("-")}";\n`,
  );
  assert.throws(() => checkBoundaries(dir), /hardcoded GCP project ID/);
  fs.unlinkSync(path.join(dir, "src/gcp.ts"));

  fs.writeFileSync(
    path.join(dir, "src/secret.ts"),
    `export const tok = "${["mnevie", "ing"].join("_")}_secretValue123456";\n`,
  );
  assert.throws(() => checkBoundaries(dir), /Mnevie ingestion token literal/);
  fs.unlinkSync(path.join(dir, "src/secret.ts"));

  fs.writeFileSync(
    path.join(dir, "src/pii.ts"),
    `export const email = "alice@${["gmail", "com"].join(".")}";\n`,
  );
  assert.throws(() => checkBoundaries(dir), /personal email PII/);
  fs.unlinkSync(path.join(dir, "src/pii.ts"));

  fs.writeFileSync(
    path.join(dir, "src/phone.ts"),
    `export const phone = "${["+1", "4155550199"].join("")}";\n`,
  );
  assert.throws(() => checkBoundaries(dir), /non-synthetic E\.164 phone PII/);
});

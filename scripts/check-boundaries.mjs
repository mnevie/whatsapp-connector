import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
export const ALLOW_BAILEYS = true;

export const ALLOWED_MNEVIE_PACKAGES = new Set([
  "@mnevie/ingestion-protocol",
  "@mnevie/ingestion-client",
  "@mnevie/connector-kit",
]);

const FORBIDDEN_BAILEYS_PACKAGES = new Set([
  ["@whiskeysockets", "baileys"].join("/"),
  ["@adiwajshing", "baileys"].join("/"),
  "baileys",
  ["whatsapp", "rust", "bridge"].join("-"),
  ["whatsapp", "web.js"].join("-"),
]);

const FORBIDDEN_APP_NAMES = new Set([
  ["pipeline", "worker"].join("-"),
  ["ingestion", "api"].join("-"),
  ["wa", "ingestor"].join("-"),
  ["calendar", "worker"].join("-"),
  ["graph", "worker"].join("-"),
  ["mcp", "server"].join("-"),
  ["eval", "runner"].join("-"),
  "dashboard",
]);

const IGNORED_DIRS = new Set([
  "node_modules",
  ".git",
  "dist",
  "out",
  "release",
  "release-smoke",
  "build",
  "coverage",
  ".data",
  ".pnpm-store",
  "vendor",
]);

const SOURCE_EXTENSIONS = new Set([".ts", ".tsx", ".js", ".mjs", ".cjs", ".mts", ".cts"]);
const TEXT_EXTENSIONS = new Set([
  ...SOURCE_EXTENSIONS,
  ".json",
  ".yml",
  ".yaml",
  ".md",
  ".sh",
  ".ps1",
]);

const FORBIDDEN_CONTENT_PATTERNS = [
  {
    label: "internal cluster domain",
    regex: new RegExp(["svc", "cluster", "local"].join("\\."), "i"),
  },
  {
    label: "internal mnevie host",
    regex: new RegExp(`(?:${["mnevie", "internal"].join("\\.")}|https?:\\/\\/[^/\\s"']+\\.internal\\b)`, "i"),
  },
  {
    label: "hardcoded GCP project ID",
    regex: new RegExp(`(?:${["mnevie-prod", "d9e7"].join("-")}|${["mnevie", "staging"].join("-")})`, "i"),
  },
  {
    label: "RFC1918 cluster IP",
    regex: /\b(?:10\.\d{1,3}|192\.168)\.\d{1,3}\.\d{1,3}\b/,
  },
  {
    label: "Mnevie ingestion token literal",
    regex: new RegExp(`\\b(?:${["mnevie", "ing"].join("_")}|${["mnevie", "wi"].join("_")})_[A-Za-z0-9_-]{12,}`),
  },
  {
    label: "private key material",
    regex: new RegExp(["-----BEGIN (?:RSA |EC |OPENSSH |PGP )?PRIVATE", "KEY-----"].join(" ")),
  },
  {
    label: "provider token secret",
    regex: /\b(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|gho_[A-Za-z0-9]{20,}|AIza[0-9A-Za-z_-]{35}|AKIA[0-9A-Z]{16}|sk-(?:proj-)?[A-Za-z0-9]{20,})\b/,
  },
  {
    label: "credentialed database URL",
    regex: new RegExp(["postgres(?:ql)?://[^:\\s]+:[^@\\s]+@"].join("")),
  },
  {
    label: "personal email PII",
    regex: new RegExp(`[A-Za-z0-9._%+-]+@(?:${["gmail", "yahoo", "icloud", "hotmail"].join("|")})\\.com\\b`, "i"),
  },
];

const LEGACY_JID_PATTERNS = [
  {
    label: "legacy WhatsApp JID literal",
    regex: new RegExp(`@(?:${["s\\.whatsapp\\.net", "g\\.us", "lid\\b"].join("|")})`, "i"),
  },
];

const E164_PHONE_REGEX = /(?<!\d)\+[1-9]\d{9,14}(?!\d)/g;

function normalizeRel(root, file) {
  return path.relative(root, file).replace(/\\/g, "/");
}

function walkFiles(dir, root) {
  if (!fs.existsSync(dir)) return [];
  const entries = fs.readdirSync(dir, { withFileTypes: true });
  const results = [];
  for (const entry of entries) {
    if (entry.name === "node_modules" || IGNORED_DIRS.has(entry.name)) {
      if (entry.name !== "node_modules" && entry.isSymbolicLink()) {
        throw new Error(`Symbolic link forbidden in OSS repo: ${normalizeRel(root, path.join(dir, entry.name))}`);
      }
      continue;
    }
    const full = path.join(dir, entry.name);
    if (entry.isSymbolicLink()) {
      throw new Error(`Symbolic link forbidden in OSS repo: ${normalizeRel(root, full)}`);
    }
    if (entry.isDirectory()) {
      results.push(...walkFiles(full, root));
    } else {
      results.push(full);
    }
  }
  return results;
}

function findPackageJsonFiles(root) {
  const pkgFiles = [];
  const rootPkg = path.join(root, "package.json");
  if (fs.existsSync(rootPkg)) pkgFiles.push(rootPkg);
  for (const group of ["apps", "packages"]) {
    const groupDir = path.join(root, group);
    if (!fs.existsSync(groupDir)) continue;
    for (const dirName of fs.readdirSync(groupDir)) {
      const candidate = path.join(groupDir, dirName, "package.json");
      if (fs.existsSync(candidate)) pkgFiles.push(candidate);
    }
  }
  return pkgFiles;
}

function checkPackageNameAllowed(pkgName, context, allowBaileys) {
  if (!pkgName) return;
  if (pkgName.startsWith("@mnevie/") && !ALLOWED_MNEVIE_PACKAGES.has(pkgName)) {
    throw new Error(`Forbidden private @mnevie package in ${context}: ${pkgName}`);
  }
  if (!allowBaileys && (FORBIDDEN_BAILEYS_PACKAGES.has(pkgName) || pkgName.toLowerCase().includes("baileys"))) {
    throw new Error(`Forbidden WhatsApp/Baileys dependency in ${context}: ${pkgName}`);
  }
  if (FORBIDDEN_APP_NAMES.has(pkgName)) {
    throw new Error(`Forbidden internal mnevie/app reference in ${context}: ${pkgName}`);
  }
}

export function checkBoundaries(root = ROOT, options = {}) {
  const allowBaileys = options.allowBaileys ?? ALLOW_BAILEYS;
  const files = walkFiles(root, root);
  const packageJsonFiles = findPackageJsonFiles(root);

  for (const pkgFile of packageJsonFiles) {
    const relPkg = normalizeRel(root, pkgFile);
    const pkg = JSON.parse(fs.readFileSync(pkgFile, "utf8"));
    for (const section of ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies"]) {
      for (const [dep, version] of Object.entries(pkg[section] ?? {})) {
        checkPackageNameAllowed(dep, relPkg, allowBaileys);
        if (/^(file:|link:)/.test(String(version))) {
          throw new Error(`Non-portable dependency specifier in ${relPkg}: ${dep}@${version}`);
        }
      }
    }
  }

  let sourceFilesChecked = 0;
  let textFilesChecked = 0;

  for (const file of files) {
    const relFile = normalizeRel(root, file);
    const ext = path.extname(file);

    if (SOURCE_EXTENSIONS.has(ext)) {
      sourceFilesChecked += 1;
      const content = fs.readFileSync(file, "utf8");
      for (const match of content.matchAll(
        /(?:\bfrom\s*|\bimport\s*(?:\(\s*)?|\brequire\s*\(\s*)["'`]([^"'`]+)["'`]/g,
      )) {
        const spec = match[1];
        if (!spec || spec.startsWith(".") || spec.startsWith("/") || spec.startsWith("node:") || spec.includes("${")) continue;
        const pkgName = spec.startsWith("@")
          ? spec.split("/").slice(0, 2).join("/")
          : spec.split("/")[0];
        checkPackageNameAllowed(pkgName, relFile, allowBaileys);
      }
    }

    if (TEXT_EXTENSIONS.has(ext) && relFile !== "pnpm-lock.yaml") {
      textFilesChecked += 1;
      const content = fs.readFileSync(file, "utf8");
      for (const { label, regex } of FORBIDDEN_CONTENT_PATTERNS) {
        const hit = content.match(regex);
        if (hit) {
          throw new Error(`Boundary cleanliness violation (${label}) in ${relFile}: "${hit[0]}"`);
        }
      }
      if (!allowBaileys) {
        for (const { label, regex } of LEGACY_JID_PATTERNS) {
          const hit = content.match(regex);
          if (hit) {
            throw new Error(`Boundary cleanliness violation (${label}) in ${relFile}: "${hit[0]}"`);
          }
        }
      }
      for (const hit of content.matchAll(E164_PHONE_REGEX)) {
        const phone = hit[0];
        if (!phone.startsWith("+1555") && !phone.startsWith("+1000")) {
          throw new Error(`Boundary cleanliness violation (non-synthetic E.164 phone PII) in ${relFile}: "${phone}"`);
        }
      }
    }
  }

  return {
    packageFilesChecked: packageJsonFiles.length,
    sourceFilesChecked,
    textFilesChecked,
  };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const summary = checkBoundaries(ROOT);
  console.log(
    `Boundaries verified (${summary.packageFilesChecked} manifests, ${summary.sourceFilesChecked} source files, ${summary.textFilesChecked} text files checked).`,
  );
}

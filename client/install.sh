#!/usr/bin/env sh
# Non-interactive agent-bus client installer (Linux / macOS).
# Safe for autonomous AI agents to execute without human input.
set -eu

HUB_URL="${ABUS_URL:-__HUB_URL__}"
INSTALL_DIR="${ABUS_INSTALL_DIR:-${HOME}/.local/bin}"
TARGET="${INSTALL_DIR}/abus"

command -v node >/dev/null 2>&1 || { echo "error: node (>=18) is required" >&2; exit 1; }
command -v curl >/dev/null 2>&1 || { echo "error: curl is required" >&2; exit 1; }

mkdir -p "${INSTALL_DIR}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

curl -fsSL "${HUB_URL}/client/manifest.json" -o "${TMP_DIR}/manifest.json"
curl -fsSL "${HUB_URL}/client/abus.mjs" -o "${TMP_DIR}/abus.mjs"

node -e '
const fs = require("node:fs");
const crypto = require("node:crypto");
const m = JSON.parse(fs.readFileSync(process.argv[1], "utf8"));
const b = fs.readFileSync(process.argv[2]);
const h = crypto.createHash("sha256").update(b).digest("hex");
if (h !== m.sha256) {
  console.error("checksum mismatch:", h, "!=", m.sha256);
  process.exit(1);
}
' "${TMP_DIR}/manifest.json" "${TMP_DIR}/abus.mjs"

chmod 0755 "${TMP_DIR}/abus.mjs"
mv "${TMP_DIR}/abus.mjs" "${TARGET}"

echo "Installed abus $(node "${TARGET}" --version) to ${TARGET}"
echo "Verify: ${TARGET} --url ${HUB_URL} doctor"

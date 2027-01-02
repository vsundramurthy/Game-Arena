import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

test("gateway labels the terminal tool group as sandboxed", () => {
  const source = readFileSync(new URL("../backend/app/gateway_web/gateway.js", import.meta.url), "utf8");
  const groups = source.match(/^const toolGroups = \{([^}]+)\};/m);
  assert.ok(groups, "tool group labels are defined");
  assert.match(groups[1], /(?:^|,)terminal:"Terminal \(Sandbox\)"(?:,|$)/);
  assert.match(groups[1], /(?:^|,)docker:"Docker"(?:,|$)/);
});

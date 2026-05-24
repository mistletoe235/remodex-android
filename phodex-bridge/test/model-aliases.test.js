// FILE: model-aliases.test.js
// Purpose: Verifies local Codex model alias resolution for custom provider deployments.
// Layer: Unit test
// Exports: node:test suite
// Depends on: node:test, node:assert/strict, ../src/model-aliases

const test = require("node:test");
const assert = require("node:assert/strict");
const path = require("node:path");
const {
  applyModelAliasesToCodexRequest,
  decodeModelAliasSource,
  parseCodexConfiguredModel,
  resolveModelAliases,
} = require("../src/model-aliases");

test("parseCodexConfiguredModel reads the top-level model without reading secrets", () => {
  const model = parseCodexConfiguredModel(`
model = "gpt-5.5-1"
model_provider = "azure"

[model_providers.azure]
env_key = "AZURE_OPENAI_API_KEY"
`);

  assert.equal(model, "gpt-5.5-1");
});

test("parseCodexConfiguredModel lets the selected profile override the top-level model", () => {
  const model = parseCodexConfiguredModel(`
model = "gpt-5.5"
profile = "azure"

[profiles.azure]
model = "gpt-5.5-1" # Azure deployment name
model_provider = "azure"
`);

  assert.equal(model, "gpt-5.5-1");
});

test("resolveModelAliases maps the phone default to the local Codex configured model", () => {
  const configPath = path.join("/tmp/codex-home", "config.toml");
  const config = `
model = "gpt-5.5-1"
model_provider = "azure"
`;
  const aliases = resolveModelAliases({
    env: {
      CODEX_HOME: "/tmp/codex-home",
    },
    fsImpl: {
      existsSync(targetPath) {
        return targetPath === configPath;
      },
      readFileSync(targetPath) {
        assert.equal(targetPath, configPath);
        return config;
      },
    },
  });

  assert.deepEqual(aliases, {
    "gpt-5.5": "gpt-5.5-1",
  });
});

test("resolveModelAliases gives explicit REMODEX_MODEL_ALIAS values priority", () => {
  const aliases = resolveModelAliases({
    env: {
      CODEX_HOME: "/tmp/codex-home",
      REMODEX_MODEL_ALIAS_GPT_5_5: "manual-deployment",
    },
    fsImpl: {
      existsSync() {
        return true;
      },
      readFileSync() {
        return 'model = "gpt-5.5-1"';
      },
    },
  });

  assert.deepEqual(aliases, {
    "gpt-5.5": "manual-deployment",
  });
});

test("resolveModelAliases does not alias when Codex already uses the phone default", () => {
  const aliases = resolveModelAliases({
    env: {
      CODEX_HOME: "/tmp/codex-home",
    },
    fsImpl: {
      existsSync() {
        return true;
      },
      readFileSync() {
        return 'model = "gpt-5.5"';
      },
    },
  });

  assert.deepEqual(aliases, {});
});

test("applyModelAliasesToCodexRequest rewrites thread and turn model fields", () => {
  const threadStart = JSON.stringify({
    id: "req-thread-start",
    method: "thread/start",
    params: {
      model: "gpt-5.5",
      input: [{ type: "text", text: "Start" }],
    },
  });
  const turnStart = JSON.stringify({
    id: "req-turn-start",
    method: "turn/start",
    params: {
      threadId: "thread-1",
      model: "GPT-5.5",
      collaborationMode: {
        mode: "plan",
        settings: {
          model: "gpt-5.5",
          reasoning_effort: "medium",
        },
      },
      collaboration_mode: {
        mode: "plan",
        settings: {
          model: "gpt-5.5",
          reasoning_effort: "medium",
        },
      },
    },
  });

  const aliases = { "gpt-5.5": "gpt-5.5-1" };
  const normalizedThreadStart = JSON.parse(applyModelAliasesToCodexRequest(threadStart, aliases));
  const normalizedTurnStart = JSON.parse(applyModelAliasesToCodexRequest(turnStart, aliases));

  assert.equal(normalizedThreadStart.params.model, "gpt-5.5-1");
  assert.equal(normalizedTurnStart.params.model, "gpt-5.5-1");
  assert.equal(normalizedTurnStart.params.collaborationMode.settings.model, "gpt-5.5-1");
  assert.equal(normalizedTurnStart.params.collaboration_mode.settings.model, "gpt-5.5-1");
});

test("decodeModelAliasSource converts env suffixes to model identifiers", () => {
  assert.equal(decodeModelAliasSource("GPT_5_5"), "gpt-5.5");
  assert.equal(decodeModelAliasSource("GPT_5_4_MINI"), "gpt-5.4-mini");
});

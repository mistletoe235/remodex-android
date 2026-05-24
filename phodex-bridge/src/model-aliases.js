// FILE: model-aliases.js
// Purpose: Resolves local model aliasing for phone-selected Codex models.
// Layer: CLI helper
// Exports: resolveModelAliases
// Depends on: fs, os, path

const fs = require("fs");
const os = require("os");
const path = require("path");

const PHONE_DEFAULT_MODEL_ID = "gpt-5.5";
const ENV_ALIAS_PREFIX = "REMODEX_MODEL_ALIAS_";

function resolveModelAliases({
  env = process.env,
  fsImpl = fs,
  osImpl = os,
  pathImpl = path,
} = {}) {
  return {
    ...buildAutomaticModelAliases(readCodexConfiguredModel({
      env,
      fsImpl,
      osImpl,
      pathImpl,
    })),
    ...readModelAliasesFromEnv(env),
  };
}

function applyModelAliasesToCodexRequest(rawMessage, modelAliases = {}) {
  const aliases = normalizeModelAliases(modelAliases);
  if (Object.keys(aliases).length === 0) {
    return rawMessage;
  }

  const parsed = parseJSON(rawMessage);
  if (!parsed || (parsed.method !== "thread/start" && parsed.method !== "turn/start")) {
    return rawMessage;
  }

  const params = parsed.params && typeof parsed.params === "object" && !Array.isArray(parsed.params)
    ? parsed.params
    : null;
  if (!params) {
    return rawMessage;
  }

  const rewrittenParams = rewriteModelFields(params, aliases);
  if (rewrittenParams === params) {
    return rawMessage;
  }

  return JSON.stringify({
    ...parsed,
    params: rewrittenParams,
  });
}

function rewriteModelFields(params, aliases) {
  let didChange = false;
  const nextParams = { ...params };

  const mappedTopLevelModel = mapModelAlias(nextParams.model, aliases);
  if (mappedTopLevelModel !== nextParams.model) {
    nextParams.model = mappedTopLevelModel;
    didChange = true;
  }

  for (const key of ["collaborationMode", "collaboration_mode"]) {
    const nextCollaborationMode = rewriteCollaborationModeModel(nextParams[key], aliases);
    if (nextCollaborationMode !== nextParams[key]) {
      nextParams[key] = nextCollaborationMode;
      didChange = true;
    }
  }

  return didChange ? nextParams : params;
}

function rewriteCollaborationModeModel(collaborationMode, aliases) {
  if (!collaborationMode || typeof collaborationMode !== "object" || Array.isArray(collaborationMode)) {
    return collaborationMode;
  }

  const settings = collaborationMode.settings;
  if (!settings || typeof settings !== "object" || Array.isArray(settings)) {
    return collaborationMode;
  }

  const mappedModel = mapModelAlias(settings.model, aliases);
  if (mappedModel === settings.model) {
    return collaborationMode;
  }

  return {
    ...collaborationMode,
    settings: {
      ...settings,
      model: mappedModel,
    },
  };
}

function normalizeModelAliases(modelAliases = {}) {
  const aliases = {};
  if (!modelAliases || typeof modelAliases !== "object" || Array.isArray(modelAliases)) {
    return aliases;
  }

  for (const [sourceModel, targetModel] of Object.entries(modelAliases)) {
    const source = readString(sourceModel).toLowerCase();
    const target = readString(targetModel);
    if (source && target) {
      aliases[source] = target;
    }
  }
  return aliases;
}

function mapModelAlias(model, aliases) {
  const normalizedModel = readString(model);
  if (!normalizedModel) {
    return model;
  }
  return aliases[normalizedModel.toLowerCase()] || model;
}

function buildAutomaticModelAliases(configuredModel) {
  const model = readString(configuredModel);
  if (!model || model.toLowerCase() === PHONE_DEFAULT_MODEL_ID) {
    return {};
  }
  return {
    [PHONE_DEFAULT_MODEL_ID]: model,
  };
}

function readCodexConfiguredModel({
  env = process.env,
  fsImpl = fs,
  osImpl = os,
  pathImpl = path,
} = {}) {
  const configPath = resolveCodexConfigPath({ env, osImpl, pathImpl });
  if (!configPath || !fsImpl.existsSync(configPath)) {
    return "";
  }

  try {
    return parseCodexConfiguredModel(fsImpl.readFileSync(configPath, "utf8"));
  } catch {
    return "";
  }
}

function resolveCodexConfigPath({
  env = process.env,
  osImpl = os,
  pathImpl = path,
} = {}) {
  const codexHome = readString(env?.CODEX_HOME)
    || pathImpl.join(osImpl.homedir(), ".codex");
  return pathImpl.join(codexHome, "config.toml");
}

function parseCodexConfiguredModel(toml) {
  const parsed = parseSimpleTomlConfig(toml);
  const profileName = readString(parsed.root.profile);
  const profileModel = profileName
    ? readString(parsed.profiles[profileName]?.model)
    : "";
  return profileModel || readString(parsed.root.model);
}

function parseSimpleTomlConfig(toml) {
  const root = {};
  const profiles = {};
  let section = root;

  for (const rawLine of String(toml || "").split(/\r?\n/)) {
    const line = stripTomlComment(rawLine).trim();
    if (!line) {
      continue;
    }

    const header = line.match(/^\[([^\]]+)\]$/);
    if (header) {
      const profileName = parseProfileSectionName(header[1]);
      section = profileName ? (profiles[profileName] ||= {}) : {};
      continue;
    }

    const assignment = line.match(/^([A-Za-z0-9_-]+)\s*=\s*(.+)$/);
    if (!assignment) {
      continue;
    }

    const value = parseTomlStringValue(assignment[2]);
    if (value !== null) {
      section[assignment[1]] = value;
    }
  }

  return { root, profiles };
}

function parseProfileSectionName(sectionName) {
  const normalized = String(sectionName || "").trim();
  const match = normalized.match(/^profiles?\.([A-Za-z0-9_-]+)$/);
  return match ? match[1] : "";
}

function parseTomlStringValue(rawValue) {
  const value = String(rawValue || "").trim();
  if (!value) {
    return "";
  }

  if ((value.startsWith("\"") && value.endsWith("\""))
    || (value.startsWith("'") && value.endsWith("'"))) {
    return value.slice(1, -1);
  }

  const bare = value.match(/^([A-Za-z0-9_.:/-]+)$/);
  return bare ? bare[1] : null;
}

function stripTomlComment(line) {
  let quote = "";
  let escaped = false;
  for (let index = 0; index < line.length; index += 1) {
    const char = line[index];
    if (escaped) {
      escaped = false;
      continue;
    }
    if (quote === "\"" && char === "\\") {
      escaped = true;
      continue;
    }
    if ((char === "\"" || char === "'") && !quote) {
      quote = char;
      continue;
    }
    if (char === quote) {
      quote = "";
      continue;
    }
    if (char === "#" && !quote) {
      return line.slice(0, index);
    }
  }
  return line;
}

function readModelAliasesFromEnv(env = process.env) {
  const aliases = {};
  for (const [key, value] of Object.entries(env || {})) {
    if (!key.startsWith(ENV_ALIAS_PREFIX)) {
      continue;
    }
    const sourceModel = decodeModelAliasSource(key.slice(ENV_ALIAS_PREFIX.length));
    const targetModel = readString(value);
    if (sourceModel && targetModel) {
      aliases[sourceModel] = targetModel;
    }
  }
  return aliases;
}

function decodeModelAliasSource(suffix) {
  const parts = String(suffix || "")
    .trim()
    .toLowerCase()
    .split("_")
    .filter(Boolean);
  if (parts.length === 0) {
    return "";
  }

  const provider = parts.shift();
  const versionParts = [];
  while (parts.length > 0 && /^\d+$/.test(parts[0])) {
    versionParts.push(parts.shift());
  }
  if (!provider || versionParts.length === 0) {
    return "";
  }

  const base = `${provider}-${versionParts.join(".")}`;
  return parts.length > 0 ? `${base}-${parts.join("-")}` : base;
}

function readString(value) {
  return typeof value === "string" && value.trim() ? value.trim() : "";
}

function parseJSON(value) {
  try {
    return JSON.parse(value);
  } catch {
    return null;
  }
}

module.exports = {
  applyModelAliasesToCodexRequest,
  buildAutomaticModelAliases,
  decodeModelAliasSource,
  parseCodexConfiguredModel,
  readCodexConfiguredModel,
  readModelAliasesFromEnv,
  resolveModelAliases,
};

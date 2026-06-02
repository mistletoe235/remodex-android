// FILE: bridge.js
// Purpose: Runs Codex locally, bridges relay traffic, and coordinates desktop refreshes for Codex.app.
// Layer: CLI service
// Exports: startBridge
// Depends on: ws, crypto, os, path, ./codex-home, ./qr, ./codex-desktop-refresher, ./codex-transport, ./rollout-watch, ./voice-handler, ./ios-app-compatibility

const WebSocket = require("ws");
const fs = require("fs");
const { randomBytes } = require("crypto");
const { execFile } = require("child_process");
const os = require("os");
const path = require("path");
const { promisify } = require("util");
const { resolveCodexGeneratedImagesRoot } = require("./codex-home");
const {
  CodexDesktopRefresher,
  readBridgeConfig,
} = require("./codex-desktop-refresher");
const { createCodexTransport } = require("./codex-transport");
const { createThreadRolloutActivityWatcher } = require("./rollout-watch");
const { createShortPairingCode, SHORT_PAIRING_CODE_LENGTH, printQR } = require("./qr");
const { rememberActiveThread } = require("./session-state");
const { handleDesktopRequest } = require("./desktop-handler");
const { handleGitRequest } = require("./git-handler");
const { handleThreadContextRequest } = require("./thread-context-handler");
const { handleWorkspaceRequest } = require("./workspace-handler");
const { handleProjectRequest } = require("./project-handler");
const { createNotificationsHandler } = require("./notifications-handler");
const {
  createVoiceHandler,
  readLocalChatGPTAuthTokenFromDisk,
  resolveVoiceAuth,
} = require("./voice-handler");
const {
  applyLocalAuthFallbackToSettledAuthStatus,
  composeSanitizedAuthStatusFromSettledResults,
} = require("./account-status");
const { createBridgePackageVersionStatusReader } = require("./package-version-status");
const { createPushNotificationServiceClient } = require("./push-notification-service-client");
const { createPushNotificationTracker } = require("./push-notification-tracker");
const { applyModelAliasesToCodexRequest } = require("./model-aliases");
const {
  loadOrCreateBridgeDeviceState,
  rememberLastSeenPhoneAppVersion,
  resolveBridgeRelaySession,
} = require("./secure-device-state");
const { createBridgeSecureTransport } = require("./secure-transport");
const { createRolloutLiveMirrorController } = require("./rollout-live-mirror");
const { version: bridgePackageVersion = "" } = require("../package.json");
const {
  MINIMUM_SUPPORTED_IOS_APP_VERSION,
  buildCachedIOSAppCompatibilityWarning,
  buildIOSAppCompatibilitySnapshot,
  normalizeVersionString,
} = require("./ios-app-compatibility");

const execFileAsync = promisify(execFile);
const RELAY_WATCHDOG_PING_INTERVAL_MS = 10_000;
// Keep the watchdog above the relay heartbeat cadence so quiet healthy sockets survive idle gaps.
const RELAY_WATCHDOG_STALE_AFTER_MS = 70_000;
const BRIDGE_STATUS_HEARTBEAT_INTERVAL_MS = 5_000;
const STALE_RELAY_STATUS_MESSAGE = "Relay heartbeat stalled; reconnect pending.";
const RELAY_HISTORY_IMAGE_REFERENCE_URL = "remodex://history-image-elided";
const RELAY_THREAD_PAYLOAD_SOFT_LIMIT_BYTES = 4 * 1024 * 1024;
const RELAY_INLINE_IMAGE_PREVIEW_MAX_BYTES = readPositiveIntegerEnv(
  "REMODEX_INLINE_IMAGE_PREVIEW_MAX_BYTES",
  10 * 1024 * 1024
);
const RELAY_HISTORY_TEXT_TAIL_LIMIT_CHARS = 24_000;
const RELAY_HISTORY_RECENT_TURN_TARGET = 40;
const RELAY_TURNS_LIST_TARGET_BUDGET_MS = 5_500;
const RELAY_TURNS_LIST_BUDGET_RESERVE_MS = 1_000;
const RELAY_TURNS_LIST_RESULT_KEYS = ["data", "items", "turns"];
const RELAY_TURNS_LIST_PAGINATION_RESULT_KEYS = [
  "nextCursor",
  "next_cursor",
  "cursor",
  "hasNextCursor",
  "has_next_cursor",
  "hasNextPage",
  "has_next_page",
];
const TRAFFIC_REQUEST_METHOD_TTL_MS = 2 * 60_000;
const TRAFFIC_TOP_LABEL_LIMIT = 8;
const LOCAL_RUNTIME_ID = "local";
const RUNTIME_THREAD_ID_PREFIX = "remodex-runtime:";
function startBridge({
  config: explicitConfig = null,
  printPairingQr = true,
  onPairingPayload = null,
  onPairingSession = null,
  onBridgeStatus = null,
} = {}) {
  const config = explicitConfig || readBridgeConfig();
  const relayBaseUrl = config.relayUrl.replace(/\/+$/, "");
  if (!relayBaseUrl) {
    console.error("[remodex] No relay URL configured.");
    console.error("[remodex] In a source checkout, run ./run-local-remodex.sh or set REMODEX_RELAY.");
    process.exit(1);
  }

  let deviceState;
  try {
    deviceState = loadOrCreateBridgeDeviceState();
  } catch (error) {
    console.error(`[remodex] ${(error && error.message) || "Failed to load the saved bridge pairing state."}`);
    process.exit(1);
  }
  const relaySession = resolveBridgeRelaySession(deviceState);
  deviceState = relaySession.deviceState;
  let lastIOSAppCompatibilityWarning = "";
  const cachedIOSAppCompatibilityWarning = buildCachedIOSAppCompatibilityWarning({
    bridgeVersion: bridgePackageVersion,
    iosAppVersion: deviceState.lastSeenPhoneAppVersion,
  });
  logIOSAppCompatibilityWarning(cachedIOSAppCompatibilityWarning);
  const sessionId = relaySession.sessionId;
  const relaySessionUrl = `${relayBaseUrl}/${sessionId}`;
  const runtimeDescriptors = buildRuntimeDescriptors(config);
  const runtimeConnection = buildRuntimeConnectionStatus(runtimeDescriptors);
  const notificationSecret = randomBytes(24).toString("hex");
  const desktopRefresher = new CodexDesktopRefresher({
    enabled: config.refreshEnabled,
    debounceMs: config.refreshDebounceMs,
    refreshCommand: config.refreshCommand,
    bundleId: config.codexBundleId,
    appPath: config.codexAppPath,
  });
  const pushServiceClient = createPushNotificationServiceClient({
    baseUrl: config.pushServiceUrl,
    sessionId,
    notificationSecret,
  });
  const notificationsHandler = createNotificationsHandler({
    pushServiceClient,
  });
  const pushNotificationTracker = createPushNotificationTracker({
    sessionId,
    pushServiceClient,
    previewMaxChars: config.pushPreviewMaxChars,
  });
  const readBridgePackageVersionStatus = createBridgePackageVersionStatusReader();

  // Keep the local Codex runtime alive across transient relay disconnects.
  let socket = null;
  let isShuttingDown = false;
  let reconnectAttempt = 0;
  let reconnectTimer = null;
  let relayWatchdogTimer = null;
  let statusHeartbeatTimer = null;
  let lastRelayActivityAt = 0;
  let lastPublishedBridgeStatus = null;
  let lastConnectionStatus = null;
  let codexHandshakeState = config.codexEndpoint ? "warm" : "cold";
  let lastInitializeParams = null;
  const forwardedInitializeRequestIds = new Set();
  const initializedRuntimeIds = new Set(config.codexEndpoint ? runtimeDescriptors.map((runtime) => runtime.id) : []);
  const runtimeInitializePromises = new Map();
  const bridgeManagedCodexRequestWaiters = new Map();
  const forwardedRequestMethodsById = new Map();
  const relaySanitizedResponseMethodsById = new Map();
  const applicationTrafficRequestMethodsById = new Map();
  const bridgeTrafficStats = createBridgeTrafficStats();
  const trackedForwardedRequestMethods = new Set([
    "account/login/start",
    "account/login/cancel",
    "account/logout",
  ]);
  const relaySanitizedRequestMethods = new Set([
    "thread/read",
    "thread/resume",
    "thread/turns/list",
  ]);
  const forwardedRequestMethodTTLms = 2 * 60_000;
  const pendingAuthLogin = {
    loginId: null,
    authUrl: null,
    requestId: null,
    startedAt: 0,
  };
  const secureTransport = createBridgeSecureTransport({
    sessionId,
    relayUrl: relayBaseUrl,
    deviceState,
    onTrustedPhoneUpdate(nextDeviceState) {
      deviceState = nextDeviceState;
      sendRelayRegistrationUpdate(nextDeviceState);
    },
  });
  // Keeps one stable sender identity across reconnects so buffered replay state
  // reflects what actually made it onto the current relay socket.
  function sendRelayWireMessage(wireMessage) {
    if (socket?.readyState !== WebSocket.OPEN) {
      return false;
    }

    bridgeTrafficStats.record("relayOutboundWire", wireMessage, {
      label: classifyBridgeTrafficMessageLabel(wireMessage),
    });
    socket.send(wireMessage);
    return true;
  }
  // Only the spawned local runtime needs rollout mirroring; a real endpoint
  // already provides the authoritative live stream for resumed threads.
  const rolloutLiveMirror = !config.codexEndpoint
    ? createRolloutLiveMirrorController({
      sendApplicationResponse,
    })
    : null;
  let contextUsageWatcher = null;
  let watchedContextUsageKey = null;

  const runtimeTransports = new Map(runtimeDescriptors.map((runtime) => [
    runtime.id,
    {
      runtime,
      transport: createCodexTransport({
        endpoint: runtime.endpoint,
        remoteHost: runtime.remoteHost,
        env: process.env,
        logPrefix: "[remodex]",
      }),
    },
  ]));
  const unavailableRuntimeIds = new Set();
  const primaryRuntime = runtimeDescriptors[0];
  const codex = runtimeTransports.get(primaryRuntime.id).transport;
  const voiceHandler = createVoiceHandler({
    sendCodexRequest,
    logPrefix: "[remodex]",
  });
  startBridgeStatusHeartbeat();
  publishBridgeStatus({
    state: "starting",
    connectionStatus: "starting",
    pid: process.pid,
    lastError: "",
  });

  for (const { runtime, transport } of runtimeTransports.values()) {
    transport.onError((error) => {
      handleRuntimeError(runtime, transport, error);
    });
  }

  function handleRuntimeError(runtime, transport, error) {
    if (runtime.id !== primaryRuntime.id) {
      unavailableRuntimeIds.add(runtime.id);
      console.warn(`[remodex] Failed to connect to Codex runtime ${runtime.displayName}: ${error.message}`);
      console.warn(`[remodex] Launch command: ${transport.describe()}`);
      return;
    }
    publishBridgeStatus({
      state: "error",
      connectionStatus: "error",
      pid: process.pid,
      lastError: error.message,
    });
    if (config.codexEndpoint) {
      console.error(`[remodex] Failed to connect to Codex endpoint: ${config.codexEndpoint}`);
    } else if (runtime.remoteHost) {
      console.error(`[remodex] Failed to connect to Codex remote host: ${runtime.remoteHost}`);
      console.error(`[remodex] Launch command: ${transport.describe()}`);
    } else {
      console.error("[remodex] Failed to start `codex app-server`.");
      console.error(`[remodex] Launch command: ${transport.describe()}`);
      console.error("[remodex] Make sure the Codex CLI is installed and that the launcher works on this OS.");
    }
    console.error(error.message);
    process.exit(1);
  }

  function clearReconnectTimer() {
    if (!reconnectTimer) {
      return;
    }

    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }

  // Periodically rewrites the latest bridge snapshot so CLI status does not stay frozen.
  function startBridgeStatusHeartbeat() {
    if (statusHeartbeatTimer) {
      return;
    }

    statusHeartbeatTimer = setInterval(() => {
      if (!lastPublishedBridgeStatus || isShuttingDown) {
        return;
      }

      lastPublishedBridgeStatus = buildPublishedBridgeStatus(
        lastPublishedBridgeStatus,
        bridgeTrafficStats.snapshot(),
        {
          lastActivityAt: lastRelayActivityAt,
          runtimeConnection,
        }
      );
      onBridgeStatus?.(lastPublishedBridgeStatus);
    }, BRIDGE_STATUS_HEARTBEAT_INTERVAL_MS);
    statusHeartbeatTimer.unref?.();
  }

  function clearBridgeStatusHeartbeat() {
    if (!statusHeartbeatTimer) {
      return;
    }

    clearInterval(statusHeartbeatTimer);
    statusHeartbeatTimer = null;
  }

  // Tracks relay liveness locally so sleep/wake zombie sockets can be force-reconnected.
  function markRelayActivity() {
    lastRelayActivityAt = Date.now();
  }

  function clearRelayWatchdog() {
    if (!relayWatchdogTimer) {
      return;
    }

    clearInterval(relayWatchdogTimer);
    relayWatchdogTimer = null;
  }

  function startRelayWatchdog(trackedSocket) {
    clearRelayWatchdog();
    markRelayActivity();

    relayWatchdogTimer = setInterval(() => {
      if (isShuttingDown || socket !== trackedSocket) {
        clearRelayWatchdog();
        return;
      }

      if (trackedSocket.readyState !== WebSocket.OPEN) {
        return;
      }

      if (hasRelayConnectionGoneStale(lastRelayActivityAt)) {
        console.warn("[remodex] relay heartbeat stalled; forcing reconnect");
        logConnectionStatus("disconnected");
        trackedSocket.terminate();
        return;
      }

      try {
        trackedSocket.ping();
      } catch {
        trackedSocket.terminate();
      }
    }, RELAY_WATCHDOG_PING_INTERVAL_MS);
    relayWatchdogTimer.unref?.();
  }

  // Keeps npm start output compact by emitting only high-signal connection states.
  function logConnectionStatus(status) {
    if (lastConnectionStatus === status) {
      return;
    }

    lastConnectionStatus = status;
    publishBridgeStatus({
      state: "running",
      connectionStatus: status,
      pid: process.pid,
      lastError: "",
    });
    console.log(`[remodex] ${status}`);
  }

  // Retries the relay socket while preserving the active Codex process and session id.
  function scheduleRelayReconnect(closeCode) {
    if (isShuttingDown) {
      return;
    }

    if (closeCode === 4000 || closeCode === 4001) {
      logConnectionStatus("disconnected");
      shutdownAllRuntimes(() => {
        isShuttingDown = true;
        clearReconnectTimer();
        clearRelayWatchdog();
        clearBridgeStatusHeartbeat();
      });
      return;
    }

    if (reconnectTimer) {
      return;
    }

    reconnectAttempt += 1;
    const delayMs = Math.min(1_000 * reconnectAttempt, 5_000);
    logConnectionStatus("connecting");
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      connectRelay();
    }, delayMs);
  }

  function connectRelay() {
    if (isShuttingDown) {
      return;
    }

    logConnectionStatus("connecting");
    const nextSocket = new WebSocket(relaySessionUrl, {
      // The relay uses this per-session secret to authenticate the first push registration.
      headers: {
        "x-role": "mac",
        "x-notification-secret": notificationSecret,
        ...buildMacRegistrationHeaders(deviceState, pairingSession),
      },
    });
    socket = nextSocket;

    nextSocket.on("open", () => {
      markRelayActivity();
      clearReconnectTimer();
      reconnectAttempt = 0;
      startRelayWatchdog(nextSocket);
      logConnectionStatus("connected");
      secureTransport.bindLiveSendWireMessage(sendRelayWireMessage);
      sendRelayRegistrationUpdate(deviceState);
    });

    nextSocket.on("message", (data) => {
      markRelayActivity();
      const message = typeof data === "string" ? data : data.toString("utf8");
      bridgeTrafficStats.record("relayInboundWire", message, {
        label: classifyBridgeTrafficMessageLabel(message),
      });
      if (secureTransport.handleIncomingWireMessage(message, {
        sendControlMessage(controlMessage) {
          sendRelayWireMessage(JSON.stringify(controlMessage));
        },
        onApplicationMessage(plaintextMessage) {
          handleApplicationMessage(plaintextMessage);
        },
      })) {
        return;
      }
    });

    nextSocket.on("ping", () => {
      markRelayActivity();
    });

    nextSocket.on("pong", () => {
      markRelayActivity();
    });

    nextSocket.on("close", (code) => {
      if (socket === nextSocket) {
        clearRelayWatchdog();
      }
      logConnectionStatus("disconnected");
      if (socket === nextSocket) {
        socket = null;
      }
      stopContextUsageWatcher();
      rolloutLiveMirror?.stopAll();
      desktopRefresher.handleTransportReset();
      scheduleRelayReconnect(code);
    });

    nextSocket.on("error", () => {
      if (socket === nextSocket) {
        clearRelayWatchdog();
      }
      logConnectionStatus("disconnected");
    });
  }

  const pairingPayload = secureTransport.createPairingPayload();
  const pairingSession = {
    pairingPayload,
    pairingCode: createShortPairingCode({ length: SHORT_PAIRING_CODE_LENGTH }),
  };
  onPairingPayload?.(pairingPayload);
  onPairingSession?.(pairingSession);
  if (printPairingQr) {
    printQR(pairingSession);
  }
  pushServiceClient.logUnavailable();
  connectRelay();

  for (const { runtime, transport } of runtimeTransports.values()) {
    transport.onMessage((message) => {
      handleRuntimeMessage(runtime, message);
    });
  }

  function handleRuntimeMessage(runtime, message) {
    pruneExpiredTrafficRequestMethods(applicationTrafficRequestMethodsById);
    bridgeTrafficStats.record("codexInbound", message, {
      label: classifyBridgeTrafficMessageLabel(message, {
        applicationRequestMethodsById: applicationTrafficRequestMethodsById,
        bridgeManagedCodexRequestWaiters,
      }),
    });
    if (handleBridgeManagedCodexResponse(message)) {
      return;
    }
    updatePendingAuthLoginFromCodexMessage(message);
    if (runtime.id === primaryRuntime.id) {
      trackCodexHandshakeState(message);
    }
    desktopRefresher.handleOutbound(message);
    pushNotificationTracker.handleOutbound(message);
    rememberThreadFromMessage("codex", message);
    const relayBoundMessage = sanitizeRelayBoundCodexMessage(namespaceRuntimeMessageForRelay(message, runtime));
    bridgeTrafficStats.record("relayOutboundApplication", relayBoundMessage, {
      label: classifyBridgeTrafficMessageLabel(relayBoundMessage, {
        applicationRequestMethodsById: applicationTrafficRequestMethodsById,
      }),
    });
    secureTransport.queueOutboundApplicationMessage(relayBoundMessage, sendRelayWireMessage);
  }

  for (const { runtime, transport } of runtimeTransports.values()) {
    transport.onClose(() => {
      handleRuntimeClose(runtime);
    });
  }

  function handleRuntimeClose(runtime) {
    if (runtime.id !== primaryRuntime.id) {
      unavailableRuntimeIds.add(runtime.id);
      initializedRuntimeIds.delete(runtime.id);
      console.warn(`[remodex] Codex runtime closed: ${runtime.displayName}`);
      return;
    }
    clearRelayWatchdog();
    clearBridgeStatusHeartbeat();
    logConnectionStatus("disconnected");
    publishBridgeStatus({
      state: "stopped",
      connectionStatus: "disconnected",
      pid: process.pid,
      lastError: "",
    });
    isShuttingDown = true;
    clearReconnectTimer();
    stopContextUsageWatcher();
    rolloutLiveMirror?.stopAll();
    desktopRefresher.handleTransportReset();
    failBridgeManagedCodexRequests(new Error("Codex transport closed before the bridge request completed."));
    forwardedRequestMethodsById.clear();
    if (socket?.readyState === WebSocket.OPEN || socket?.readyState === WebSocket.CONNECTING) {
      socket.close();
    }
  }

  process.on("SIGINT", () => shutdownAllRuntimes(() => {
    isShuttingDown = true;
    clearReconnectTimer();
    clearRelayWatchdog();
    clearBridgeStatusHeartbeat();
  }));
  process.on("SIGTERM", () => shutdownAllRuntimes(() => {
    isShuttingDown = true;
    clearReconnectTimer();
    clearRelayWatchdog();
    clearBridgeStatusHeartbeat();
  }));

  function shutdownAllRuntimes(beforeExit = () => {}) {
    shutdown(codex, () => socket, beforeExit);
    for (const { runtime, transport } of runtimeTransports.values()) {
      if (runtime.id !== primaryRuntime.id) {
        transport.shutdown();
      }
    }
  }

  // Routes decrypted app payloads through the same bridge handlers as before.
  function handleApplicationMessage(rawMessage) {
    pruneExpiredTrafficRequestMethods(applicationTrafficRequestMethodsById);
    rememberTrafficRequestMethod(applicationTrafficRequestMethodsById, rawMessage);
    bridgeTrafficStats.record("relayInboundApplication", rawMessage, {
      label: classifyBridgeTrafficMessageLabel(rawMessage, {
        applicationRequestMethodsById: applicationTrafficRequestMethodsById,
      }),
    });
    if (handleBridgeManagedHandshakeMessage(rawMessage)) {
      return;
    }
    if (handleBridgeManagedAccountRequest(rawMessage, sendApplicationResponse)) {
      return;
    }
    if (voiceHandler.handleVoiceRequest(rawMessage, sendApplicationResponse)) {
      return;
    }
    if (handleThreadContextRequest(rawMessage, sendApplicationResponse)) {
      return;
    }
    if (handleWorkspaceRequest(rawMessage, sendApplicationResponse)) {
      return;
    }
    if (handleProjectRequest(rawMessage, sendApplicationResponse)) {
      return;
    }
    if (notificationsHandler.handleNotificationsRequest(rawMessage, sendApplicationResponse)) {
      return;
    }
    if (handleDesktopRequest(rawMessage, sendApplicationResponse, {
      bundleId: config.codexBundleId,
      appPath: config.codexAppPath,
    })) {
      return;
    }
    if (handleGitRequest(rawMessage, sendApplicationResponse)) {
      return;
    }
    desktopRefresher.handleInbound(rawMessage);
    rolloutLiveMirror?.observeInbound(rawMessage);
    if (handleBridgeManagedThreadTurnsListRequest(rawMessage)) {
      return;
    }
    if (handleBridgeManagedThreadListRequest(rawMessage, sendApplicationResponse)) {
      return;
    }
    const codexRequest = applyModelAliasesToCodexRequest(rawMessage, config.modelAliases);
    rememberForwardedRequestMethod(rawMessage);
    rememberThreadFromMessage("phone", codexRequest);
    const routedRequest = routeRuntimeRequest(codexRequest);
    bridgeTrafficStats.record("codexOutbound", codexRequest, {
      label: classifyBridgeTrafficMessageLabel(rawMessage, {
        applicationRequestMethodsById: applicationTrafficRequestMethodsById,
      }),
    });
    routedRequest.runtimeEntry.transport.send(routedRequest.message);
  }

  // Encrypts bridge-generated responses instead of letting the relay see plaintext.
  function sendApplicationResponse(rawMessage) {
    pruneExpiredTrafficRequestMethods(applicationTrafficRequestMethodsById);
    bridgeTrafficStats.record("relayOutboundApplication", rawMessage, {
      label: classifyBridgeTrafficMessageLabel(rawMessage, {
        applicationRequestMethodsById: applicationTrafficRequestMethodsById,
      }),
    });
    secureTransport.queueOutboundApplicationMessage(rawMessage, sendRelayWireMessage);
  }

  // ─── Bridge-owned auth snapshot ─────────────────────────────

  // Handles the bridge-owned auth status wrappers without exposing tokens to the phone.
  // This dispatcher stays synchronous so non-account messages can continue down the normal routing chain.
  function handleBridgeManagedAccountRequest(rawMessage, sendResponse) {
    let parsed = null;
    try {
      parsed = JSON.parse(rawMessage);
    } catch {
      return false;
    }

    const method = typeof parsed?.method === "string" ? parsed.method.trim() : "";
    if (method !== "account/status/read"
      && method !== "getAuthStatus"
      && method !== "account/login/openOnMac"
      && method !== "voice/resolveAuth") {
      return false;
    }

    const requestId = parsed.id;
    const shouldRespond = requestId != null;
    readBridgeManagedAccountResult(method, parsed.params || {})
      .then((result) => {
        if (shouldRespond) {
          sendResponse(JSON.stringify({ id: requestId, result }));
        }
      })
      .catch((error) => {
        if (shouldRespond) {
          sendResponse(createJsonRpcErrorResponse(requestId, error, "auth_status_failed"));
        }
      });

    return true;
  }

  // Resolves bridge-owned account helpers like status reads and Mac-side browser opening.
  async function readBridgeManagedAccountResult(method, params) {
    switch (method) {
      case "account/status/read":
      case "getAuthStatus":
        return readSanitizedAuthStatus();
      case "account/login/openOnMac":
        return openPendingAuthLoginOnMac(params);
      case "voice/resolveAuth":
        return resolveVoiceAuth(sendCodexRequest, params);
      default:
        throw new Error(`Unsupported bridge-managed account method: ${method}`);
    }
  }

  // Combines account/read + getAuthStatus into one safe snapshot for the phone UI.
  // The two RPCs are settled independently so one transient failure does not hide the other.
  async function readSanitizedAuthStatus() {
    const [accountReadResult, authStatusResult, bridgeVersionInfoResult, localAuthResult] = await Promise.allSettled([
      sendCodexRequest("account/read", {
        refreshToken: false,
      }),
      sendCodexRequest("getAuthStatus", {
        includeToken: true,
        refreshToken: false,
      }),
      readBridgePackageVersionStatus(),
      readLocalChatGPTAuthTokenFromDisk(),
    ]);

    return composeSanitizedAuthStatusFromSettledResults({
      accountReadResult: accountReadResult.status === "fulfilled"
        ? {
          status: "fulfilled",
          value: normalizeAccountRead(accountReadResult.value),
        }
        : accountReadResult,
      authStatusResult: applyLocalAuthFallbackToSettledAuthStatus(authStatusResult, localAuthResult),
      loginInFlight: Boolean(pendingAuthLogin.loginId),
      bridgeVersionInfo: bridgeVersionInfoResult.status === "fulfilled"
        ? bridgeVersionInfoResult.value
        : null,
      transportMode: codex.mode,
    });
  }

  function handleBridgeManagedThreadListRequest(rawMessage, sendResponse) {
    const parsed = safeParseJSON(rawMessage);
    if (!parsed || parsed.method !== "thread/list" || parsed.id == null) {
      return false;
    }

    rememberThreadFromMessage("phone", rawMessage);
    (async () => {
      const availableRuntimes = runtimeDescriptors.filter((runtime) => !unavailableRuntimeIds.has(runtime.id));
      const results = await Promise.allSettled(availableRuntimes.map(async (runtime) => {
        const result = await sendCodexRequestToRuntime(runtime.id, "thread/list", parsed.params || {});
        return { runtime, result };
      }));
      sendResponse(JSON.stringify({
        id: parsed.id,
        result: mergeThreadListRuntimeResults(results),
      }));
    })().catch((error) => {
      sendResponse(createJsonRpcErrorResponse(parsed.id, error, "thread_list_failed"));
    });

    return true;
  }

  // Opens the ChatGPT sign-in URL in the default browser on the bridge Mac.
  async function openPendingAuthLoginOnMac(params) {
    if (process.platform !== "darwin") {
      const error = new Error("Opening ChatGPT sign-in on the bridge is only supported on macOS.");
      error.errorCode = "unsupported_platform";
      throw error;
    }

    const authUrl = readString(params?.authUrl) || pendingAuthLogin.authUrl;
    if (!authUrl) {
      const error = new Error("No pending ChatGPT sign-in URL is available on this bridge.");
      error.errorCode = "missing_auth_url";
      throw error;
    }

    await execFileAsync("open", [authUrl], { timeout: 15_000 });
    return {
      success: true,
      openedOnMac: true,
    };
  }

  function normalizeAccountRead(payload) {
    if (!payload || typeof payload !== "object") {
      return {
        account: null,
        requiresOpenaiAuth: true,
      };
    }

    return {
      account: payload.account && typeof payload.account === "object" ? payload.account : null,
      requiresOpenaiAuth: Boolean(payload.requiresOpenaiAuth),
    };
  }

  function handleBridgeManagedThreadTurnsListRequest(rawMessage) {
    const request = parseAdaptiveThreadTurnsListRequest(rawMessage);
    if (!request) {
      return false;
    }

    rememberThreadFromMessage("phone", rawMessage);
    (async () => {
      try {
        const runtimeThread = findRuntimeThreadIdInValue(request.params);
        const runtimeId = runtimeThread?.runtimeId || primaryRuntime.id;
        const response = await fetchAdaptiveThreadTurnsListForRelay(request, {
          fetchPage: (params) => sendCodexRequestToRuntime(
            runtimeId,
            "thread/turns/list",
            stripRuntimeThreadIdsFromValue(params)
          ),
        });
        const runtime = runtimeTransports.get(runtimeId)?.runtime || primaryRuntime;
        const runtimeResponse = namespaceRuntimeThreadIdsInValue(response, runtime);
        relaySanitizedResponseMethodsById.set(String(request.id), {
          method: "thread/turns/list",
          createdAt: Date.now(),
        });
        sendApplicationResponse(sanitizeThreadHistoryImagesForRelay(
          JSON.stringify(runtimeResponse),
          "thread/turns/list"
        ));
      } catch (error) {
        sendApplicationResponse(createJsonRpcErrorResponse(
          request.id,
          error,
          "thread_turns_list_failed"
        ));
      }
    })();

    return true;
  }

  function createJsonRpcErrorResponse(requestId, error, defaultErrorCode) {
    return JSON.stringify({
      id: requestId,
      error: {
        code: -32000,
        message: error?.userMessage || error?.message || "Bridge request failed.",
        data: {
          errorCode: error?.errorCode || defaultErrorCode,
        },
      },
    });
  }

  function rememberForwardedRequestMethod(rawMessage) {
    const parsed = safeParseJSON(rawMessage);
    const method = typeof parsed?.method === "string" ? parsed.method.trim() : "";
    const requestId = parsed?.id;
    if (!method || requestId == null) {
      return;
    }

    pruneExpiredForwardedRequestMethods();
    if (trackedForwardedRequestMethods.has(method)) {
      forwardedRequestMethodsById.set(String(requestId), {
        method,
        createdAt: Date.now(),
      });
    }
    if (relaySanitizedRequestMethods.has(method)) {
      relaySanitizedResponseMethodsById.set(String(requestId), {
        method,
        params: parsed?.params && typeof parsed.params === "object" ? parsed.params : null,
        createdAt: Date.now(),
      });
    }
  }

  // Replaces huge inline desktop-history images with lightweight references before relay encryption.
  function sanitizeRelayBoundCodexMessage(rawMessage) {
    pruneExpiredForwardedRequestMethods();
    const parsed = safeParseJSON(rawMessage);
  const responseId = parsed?.id;
  if (responseId == null) {
      return sanitizeLiveGeneratedImageMessageForRelay(rawMessage);
  }

    const trackedRequest = relaySanitizedResponseMethodsById.get(String(responseId));
    if (!trackedRequest) {
      return rawMessage;
    }
    relaySanitizedResponseMethodsById.delete(String(responseId));

    return sanitizeThreadHistoryImagesForRelay(rawMessage, trackedRequest.method, trackedRequest.params);
  }

  function updatePendingAuthLoginFromCodexMessage(rawMessage) {
    pruneExpiredForwardedRequestMethods();
    const parsed = safeParseJSON(rawMessage);
    const responseId = parsed?.id;
    if (responseId != null) {
      const trackedRequest = forwardedRequestMethodsById.get(String(responseId));
      if (trackedRequest) {
        forwardedRequestMethodsById.delete(String(responseId));
        const requestMethod = trackedRequest.method;

        if (requestMethod === "account/login/start") {
          const loginId = readString(parsed?.result?.loginId);
          const authUrl = readString(parsed?.result?.authUrl);
          if (!loginId || !authUrl) {
            clearPendingAuthLogin();
            return;
          }
          pendingAuthLogin.loginId = loginId || null;
          pendingAuthLogin.authUrl = authUrl || null;
          pendingAuthLogin.requestId = String(responseId);
          pendingAuthLogin.startedAt = Date.now();
          return;
        }

        if (requestMethod === "account/login/cancel" || requestMethod === "account/logout") {
          clearPendingAuthLogin();
          return;
        }
      }
    }

    const method = typeof parsed?.method === "string" ? parsed.method.trim() : "";
    if (method === "account/login/completed") {
      clearPendingAuthLogin();
      return;
    }

    if (method === "account/updated") {
      clearPendingAuthLogin();
    }
  }

  function clearPendingAuthLogin() {
    pendingAuthLogin.loginId = null;
    pendingAuthLogin.authUrl = null;
    pendingAuthLogin.requestId = null;
    pendingAuthLogin.startedAt = 0;
  }

  function pruneExpiredForwardedRequestMethods(now = Date.now()) {
    for (const [requestId, trackedRequest] of forwardedRequestMethodsById.entries()) {
      if (!trackedRequest || (now - trackedRequest.createdAt) >= forwardedRequestMethodTTLms) {
        forwardedRequestMethodsById.delete(requestId);
      }
    }
    for (const [requestId, trackedRequest] of relaySanitizedResponseMethodsById.entries()) {
      if (!trackedRequest || (now - trackedRequest.createdAt) >= forwardedRequestMethodTTLms) {
        relaySanitizedResponseMethodsById.delete(requestId);
      }
    }
  }

  function safeParseJSON(value) {
    try {
      return JSON.parse(value);
    } catch {
      return null;
    }
  }

  function rememberThreadFromMessage(source, rawMessage) {
    const context = extractBridgeMessageContext(rawMessage);
    if (!context.threadId) {
      return;
    }

    rememberActiveThread(context.threadId, source);
    if (shouldStartContextUsageWatcher(context)) {
      ensureContextUsageWatcher(context);
    }
  }

  // Mirrors CodexMonitor's persisted token_count fallback so the phone keeps
  // receiving context-window usage even when the runtime omits live thread usage.
  function ensureContextUsageWatcher({ threadId, turnId }) {
    const normalizedThreadId = readString(threadId);
    const normalizedTurnId = readString(turnId);
    if (!normalizedThreadId) {
      return;
    }

    const nextWatcherKey = `${normalizedThreadId}|${normalizedTurnId || "pending-turn"}`;
    if (watchedContextUsageKey === nextWatcherKey && contextUsageWatcher) {
      return;
    }

    stopContextUsageWatcher();
    watchedContextUsageKey = nextWatcherKey;
    contextUsageWatcher = createThreadRolloutActivityWatcher({
      threadId: normalizedThreadId,
      turnId: normalizedTurnId,
      onUsage: ({ threadId: usageThreadId, usage }) => {
        sendContextUsageNotification(usageThreadId, usage);
      },
      onIdle: () => {
        if (watchedContextUsageKey === nextWatcherKey) {
          stopContextUsageWatcher();
        }
      },
      onTimeout: () => {
        if (watchedContextUsageKey === nextWatcherKey) {
          stopContextUsageWatcher();
        }
      },
      onError: () => {
        if (watchedContextUsageKey === nextWatcherKey) {
          stopContextUsageWatcher();
        }
      },
    });
  }

  function stopContextUsageWatcher() {
    if (contextUsageWatcher) {
      contextUsageWatcher.stop();
    }

    contextUsageWatcher = null;
    watchedContextUsageKey = null;
  }

  function sendContextUsageNotification(threadId, usage) {
    if (!threadId || !usage) {
      return;
    }

    sendApplicationResponse(JSON.stringify({
      method: "thread/tokenUsage/updated",
      params: {
        threadId,
        usage,
      },
    }));
  }

  function routeRuntimeRequest(rawMessage) {
    const parsed = safeParseJSON(rawMessage);
    const runtimeThread = findRuntimeThreadIdInValue(parsed?.params);
    if (!runtimeThread) {
      return {
        runtimeEntry: runtimeTransports.get(primaryRuntime.id),
        message: rawMessage,
      };
    }

    const runtimeEntry = runtimeTransports.get(runtimeThread.runtimeId) || runtimeTransports.get(primaryRuntime.id);
    if (!runtimeEntry || unavailableRuntimeIds.has(runtimeEntry.runtime.id)) {
      return {
        runtimeEntry: runtimeTransports.get(primaryRuntime.id),
        message: rawMessage,
      };
    }

    return {
      runtimeEntry,
      message: JSON.stringify(stripRuntimeThreadIdsFromValue(parsed)),
    };
  }

  // The spawned/shared Codex app-server stays warm across phone reconnects.
  // When iPhone reconnects it sends initialize again, but forwarding that to the
  // already-initialized Codex transport only produces "Already initialized".
  function handleBridgeManagedHandshakeMessage(rawMessage) {
    let parsed = null;
    try {
      parsed = JSON.parse(rawMessage);
    } catch {
      return false;
    }

    const method = typeof parsed?.method === "string" ? parsed.method.trim() : "";
    if (!method) {
      return false;
    }

    if (method === "initialize" && parsed.id != null) {
      lastInitializeParams = normalizeInitializeParamsForRuntime(parsed.params);
      const compatibilityError = bridgeManagedInitializeCompatibilityError(parsed.params || {});
      if (compatibilityError) {
        sendApplicationResponse(JSON.stringify({
          id: parsed.id,
          error: compatibilityError,
        }));
        return true;
      }

      if (codexHandshakeState !== "warm") {
        forwardedInitializeRequestIds.add(String(parsed.id));
        initializeSecondaryRuntimes(lastInitializeParams);
        return false;
      }

      initializedRuntimeIds.add(primaryRuntime.id);
      initializeSecondaryRuntimes(lastInitializeParams);
      sendApplicationResponse(JSON.stringify({
        id: parsed.id,
        result: {
          bridgeManaged: true,
        },
      }));
      return true;
    }

    if (method === "initialized") {
      return codexHandshakeState === "warm";
    }

    return false;
  }

  // Blocks bridge/app version skew before the phone starts calling newer bridge APIs.
  function bridgeManagedInitializeCompatibilityError(params) {
    const clientInfo = params && typeof params === "object" ? params.clientInfo : null;
    const clientName = normalizeNonEmptyString(clientInfo?.name);
    if (clientName !== "codexmobile_ios") {
      return null;
    }

    const clientVersion = normalizeVersionString(clientInfo?.version);
    if (clientVersion) {
      deviceState = rememberLastSeenPhoneAppVersion(deviceState, clientVersion);
    }

    const compatibility = buildIOSAppCompatibilitySnapshot({
      bridgeVersion: bridgePackageVersion,
      iosAppVersion: clientVersion,
    });
    if (!compatibility.requiresAppUpdate) {
      return null;
    }

    logIOSAppCompatibilityWarning(buildCachedIOSAppCompatibilityWarning({
      bridgeVersion: bridgePackageVersion,
      iosAppVersion: clientVersion,
    }));

    return {
      code: -32001,
      message: compatibility.message,
      data: {
        errorCode: "ios_app_update_required",
        minimumSupportedAppVersion: MINIMUM_SUPPORTED_IOS_APP_VERSION,
        bridgeVersion: normalizeVersionString(bridgePackageVersion) || null,
        clientVersion,
        compatibleBridgeVersion: compatibility.legacyBridgeVersion,
        downgradeCommand: compatibility.downgradeCommand,
      },
    };
  }

  function logIOSAppCompatibilityWarning(warning) {
    const normalizedWarning = typeof warning === "string" ? warning.trim() : "";
    if (!normalizedWarning || normalizedWarning === lastIOSAppCompatibilityWarning) {
      return;
    }

    lastIOSAppCompatibilityWarning = normalizedWarning;
    console.warn(normalizedWarning);
  }

  // Learns whether the underlying Codex transport has already completed its own MCP handshake.
  function trackCodexHandshakeState(rawMessage) {
    let parsed = null;
    try {
      parsed = JSON.parse(rawMessage);
    } catch {
      return;
    }

    const responseId = parsed?.id;
    if (responseId == null) {
      return;
    }

    const responseKey = String(responseId);
    if (!forwardedInitializeRequestIds.has(responseKey)) {
      return;
    }

    forwardedInitializeRequestIds.delete(responseKey);

    if (parsed?.result != null) {
      codexHandshakeState = "warm";
      initializedRuntimeIds.add(primaryRuntime.id);
      return;
    }

    const errorMessage = typeof parsed?.error?.message === "string"
      ? parsed.error.message.toLowerCase()
      : "";
    if (errorMessage.includes("already initialized")) {
      codexHandshakeState = "warm";
      initializedRuntimeIds.add(primaryRuntime.id);
    }
  }

  // Runs bridge-private JSON-RPC calls against the local app-server so token-bearing responses
  // can power bridge features like transcription without ever reaching the phone.
  function sendCodexRequest(method, params) {
    return sendCodexRequestToRuntime(primaryRuntime.id, method, params);
  }

  async function sendCodexRequestToRuntime(runtimeId, method, params) {
    const runtimeEntry = runtimeTransports.get(runtimeId) || runtimeTransports.get(primaryRuntime.id);
    if (!runtimeEntry || unavailableRuntimeIds.has(runtimeEntry.runtime.id)) {
      throw new Error(`Codex runtime is unavailable: ${runtimeId || primaryRuntime.id}`);
    }
    if (method !== "initialize") {
      await ensureRuntimeInitialized(runtimeEntry);
    }
    return sendCodexRequestToInitializedRuntime(runtimeEntry, method, params);
  }

  function initializeSecondaryRuntimes(params = {}) {
    for (const runtimeEntry of runtimeTransports.values()) {
      if (runtimeEntry.runtime.id === primaryRuntime.id) {
        continue;
      }
      ensureRuntimeInitialized(runtimeEntry, params).catch((error) => {
        unavailableRuntimeIds.add(runtimeEntry.runtime.id);
        console.warn(`[remodex] Failed to initialize Codex runtime ${runtimeEntry.runtime.displayName}: ${error.message}`);
      });
    }
  }

  function ensureRuntimeInitialized(runtimeEntry, params = lastInitializeParams || {}) {
    if (!runtimeEntry || initializedRuntimeIds.has(runtimeEntry.runtime.id)) {
      return Promise.resolve();
    }
    if (runtimeEntry.runtime.id === primaryRuntime.id && codexHandshakeState === "warm") {
      initializedRuntimeIds.add(runtimeEntry.runtime.id);
      return Promise.resolve();
    }
    const existingPromise = runtimeInitializePromises.get(runtimeEntry.runtime.id);
    if (existingPromise) {
      return existingPromise;
    }
    const initializePromise = sendCodexRequestToInitializedRuntime(
      runtimeEntry,
      "initialize",
      normalizeInitializeParamsForRuntime(params)
    )
      .then(() => {
        initializedRuntimeIds.add(runtimeEntry.runtime.id);
      })
      .catch((error) => {
        const message = String(error?.message || "").toLowerCase();
        if (message.includes("already initialized")) {
          initializedRuntimeIds.add(runtimeEntry.runtime.id);
          return;
        }
        throw error;
      })
      .finally(() => {
        runtimeInitializePromises.delete(runtimeEntry.runtime.id);
      });
    runtimeInitializePromises.set(runtimeEntry.runtime.id, initializePromise);
    return initializePromise;
  }

  function sendCodexRequestToInitializedRuntime(runtimeEntry, method, params) {
    const requestId = `bridge-managed-${randomBytes(12).toString("hex")}`;
    const payload = JSON.stringify({
      id: requestId,
      method,
      params,
    });

    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        bridgeManagedCodexRequestWaiters.delete(requestId);
        reject(new Error(`Codex request timed out: ${method}`));
      }, 20_000);

      bridgeManagedCodexRequestWaiters.set(requestId, {
        method,
        runtimeId: runtimeEntry.runtime.id,
        resolve,
        reject,
        timeout,
      });

      try {
        bridgeTrafficStats.record("codexOutbound", payload, {
          label: classifyBridgeTrafficMessageLabel(payload),
        });
        runtimeEntry.transport.send(payload);
      } catch (error) {
        clearTimeout(timeout);
        bridgeManagedCodexRequestWaiters.delete(requestId);
        reject(error);
      }
    });
  }

  // Intercepts responses for bridge-private requests so only user-visible app-server traffic
  // is forwarded back through secure transport.
  function handleBridgeManagedCodexResponse(rawMessage) {
    let parsed = null;
    try {
      parsed = JSON.parse(rawMessage);
    } catch {
      return false;
    }

    const responseId = typeof parsed?.id === "string" ? parsed.id : null;
    if (!responseId) {
      return false;
    }

    const waiter = bridgeManagedCodexRequestWaiters.get(responseId);
    if (!waiter) {
      return false;
    }

    bridgeManagedCodexRequestWaiters.delete(responseId);
    clearTimeout(waiter.timeout);

    if (parsed.error) {
      const error = new Error(parsed.error.message || `Codex request failed: ${waiter.method}`);
      error.code = parsed.error.code;
      error.data = parsed.error.data;
      waiter.reject(error);
      return true;
    }

    waiter.resolve(parsed.result ?? null);
    return true;
  }

  function failBridgeManagedCodexRequests(error) {
    for (const waiter of bridgeManagedCodexRequestWaiters.values()) {
      clearTimeout(waiter.timeout);
      waiter.reject(error);
    }
    bridgeManagedCodexRequestWaiters.clear();
  }

  function publishBridgeStatus(status) {
    lastPublishedBridgeStatus = buildPublishedBridgeStatus(status, bridgeTrafficStats.snapshot(), {
      runtimeConnection,
    });
    onBridgeStatus?.(lastPublishedBridgeStatus);
  }

  // Refreshes the relay's trusted-mac index after the QR bootstrap locks in a phone identity.
  function sendRelayRegistrationUpdate(nextDeviceState) {
    deviceState = nextDeviceState;
    if (socket?.readyState !== WebSocket.OPEN) {
      return;
    }

    sendRelayWireMessage(JSON.stringify({
      kind: "relayMacRegistration",
      registration: buildMacRegistration(nextDeviceState, pairingSession),
    }));
  }
}

// Registers the canonical Mac identity and trusted phones allowed for auto-resolve.
function buildMacRegistrationHeaders(deviceState, pairingSession) {
  const registration = buildMacRegistration(deviceState, pairingSession);
  const headers = {
    "x-mac-device-id": registration.macDeviceId,
    "x-mac-identity-public-key": registration.macIdentityPublicKey,
    "x-machine-name": registration.displayName,
    "x-pairing-code": registration.pairingCode,
    "x-pairing-version": registration.pairingVersion ? String(registration.pairingVersion) : "",
    "x-pairing-expires-at": registration.pairingExpiresAt ? String(registration.pairingExpiresAt) : "",
  };
  if (registration.trustedPhoneDeviceId && registration.trustedPhonePublicKey) {
    headers["x-trusted-phone-device-id"] = registration.trustedPhoneDeviceId;
    headers["x-trusted-phone-public-key"] = registration.trustedPhonePublicKey;
  }
  if (Object.keys(registration.trustedPhones || {}).length > 0) {
    headers["x-trusted-phones"] = JSON.stringify(registration.trustedPhones);
  }
  return headers;
}

function buildMacRegistration(deviceState, pairingSession) {
  const trustedPhoneEntry = Object.entries(deviceState?.trustedPhones || {})[0] || null;
  const trustedPhones = Object.fromEntries(
    Object.entries(deviceState?.trustedPhones || {})
      .map(([phoneDeviceId, phonePublicKey]) => [
        normalizeNonEmptyString(phoneDeviceId),
        normalizeNonEmptyString(phonePublicKey),
      ])
      .filter(([phoneDeviceId, phonePublicKey]) => phoneDeviceId && phonePublicKey)
  );
  return {
    macDeviceId: normalizeNonEmptyString(deviceState?.macDeviceId),
    macIdentityPublicKey: normalizeNonEmptyString(deviceState?.macIdentityPublicKey),
    displayName: normalizeNonEmptyString(os.hostname()),
    trustedPhones,
    trustedPhoneDeviceId: normalizeNonEmptyString(trustedPhoneEntry?.[0]),
    trustedPhonePublicKey: normalizeNonEmptyString(trustedPhoneEntry?.[1]),
    pairingCode: normalizeNonEmptyString(pairingSession?.pairingCode),
    pairingVersion: Number.isInteger(pairingSession?.pairingPayload?.v) ? pairingSession.pairingPayload.v : 0,
    pairingExpiresAt: Number.isFinite(pairingSession?.pairingPayload?.expiresAt)
      ? pairingSession.pairingPayload.expiresAt
      : 0,
  };
}

function shutdown(codex, getSocket, beforeExit = () => {}) {
  beforeExit();

  const socket = getSocket();
  if (socket?.readyState === WebSocket.OPEN || socket?.readyState === WebSocket.CONNECTING) {
    socket.close();
  }

  codex.shutdown();

  setTimeout(() => process.exit(0), 100);
}

function extractBridgeMessageContext(rawMessage) {
  let parsed = null;
  try {
    parsed = JSON.parse(rawMessage);
  } catch {
    return { method: "", threadId: null, turnId: null };
  }

  const method = parsed?.method;
  const params = parsed?.params;
  const threadId = extractThreadId(method, params);
  const turnId = extractTurnId(method, params);

  return {
    method: typeof method === "string" ? method : "",
    threadId,
    turnId,
  };
}

function shouldStartContextUsageWatcher(context) {
  if (!context?.threadId) {
    return false;
  }

  return context.method === "turn/start"
    || context.method === "turn/started";
}

function extractThreadId(method, params) {
  if (method === "turn/start" || method === "turn/started") {
    return (
      readString(params?.threadId)
      || readString(params?.thread_id)
      || readString(params?.turn?.threadId)
      || readString(params?.turn?.thread_id)
    );
  }

  if (method === "thread/start" || method === "thread/started") {
    return (
      readString(params?.threadId)
      || readString(params?.thread_id)
      || readString(params?.thread?.id)
      || readString(params?.thread?.threadId)
      || readString(params?.thread?.thread_id)
    );
  }

  if (method === "turn/completed") {
    return (
      readString(params?.threadId)
      || readString(params?.thread_id)
      || readString(params?.turn?.threadId)
      || readString(params?.turn?.thread_id)
    );
  }

  return null;
}

function extractTurnId(method, params) {
  if (method === "turn/started" || method === "turn/completed") {
    return (
      readString(params?.turnId)
      || readString(params?.turn_id)
      || readString(params?.id)
      || readString(params?.turn?.id)
      || readString(params?.turn?.turnId)
      || readString(params?.turn?.turn_id)
    );
  }

  return null;
}

function readString(value) {
  return typeof value === "string" && value ? value : null;
}

function normalizeNonEmptyString(value) {
  return typeof value === "string" && value.trim() ? value.trim() : "";
}

function readPositiveIntegerEnv(name, fallback) {
  const value = Number(process.env[name]);
  return Number.isFinite(value) && value > 0 ? Math.floor(value) : fallback;
}

function parseAdaptiveThreadTurnsListRequest(rawMessage) {
  const parsed = parseBridgeJSON(rawMessage);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    return null;
  }

  if (parsed.method !== "thread/turns/list" || parsed.id == null) {
    return null;
  }

  const params = parsed.params;
  if (!params || typeof params !== "object" || Array.isArray(params)) {
    return null;
  }

  if (!Number.isInteger(params.limit) || params.limit <= 0) {
    return null;
  }

  return parsed;
}

async function fetchAdaptiveThreadTurnsListForRelay(request, {
  fetchPage,
  now = Date.now,
  targetBudgetMs = RELAY_TURNS_LIST_TARGET_BUDGET_MS,
  budgetReserveMs = RELAY_TURNS_LIST_BUDGET_RESERVE_MS,
  rawPageSoftLimitBytes = RELAY_THREAD_PAYLOAD_SOFT_LIMIT_BYTES,
  payloadSoftLimitBytes = RELAY_THREAD_PAYLOAD_SOFT_LIMIT_BYTES,
  sanitizeForRelay = sanitizeThreadHistoryImagesForRelay,
} = {}) {
  if (typeof fetchPage !== "function") {
    throw new Error("fetchPage is required for adaptive turns-list pagination.");
  }

  const params = request?.params;
  const requestedLimit = Number.isInteger(params?.limit) && params.limit > 0 ? params.limit : 1;
  const startedAt = now();
  let nextCursor = params?.cursor;
  let turnsKey = null;
  let firstResult = null;
  let lastResult = null;
  let combinedTurns = [];
  let response = null;

  while (combinedTurns.length < requestedLimit) {
    const remaining = requestedLimit - combinedTurns.length;
    const pageLimit = selectAdaptiveTurnsListBatchLimit(combinedTurns.length, remaining);
    const pageParams = buildAdaptiveTurnsListPageParams(params, pageLimit, nextCursor);
    let page;

    try {
      page = await fetchMeasuredAdaptiveTurnsListPage(fetchPage, pageParams, now);
    } catch (error) {
      if (response) {
        return response;
      }
      throw error;
    }

    const pageResult = page.result;
    const pageTurnsKey = findTurnsListResultKey(pageResult);
    if (!pageTurnsKey) {
      return response ?? {
        id: request.id,
        result: pageResult ?? null,
      };
    }

    turnsKey = turnsKey || pageTurnsKey;
    firstResult = firstResult || pageResult;
    lastResult = pageResult;
    combinedTurns = combinedTurns.concat(pageResult[pageTurnsKey]);
    response = {
      id: request.id,
      result: buildAdaptiveTurnsListResult(firstResult, lastResult, turnsKey, combinedTurns),
    };

    nextCursor = readTurnsListNextCursor(pageResult);
    if (combinedTurns.length >= requestedLimit || !hasRelayCursor(nextCursor) || pageResult[pageTurnsKey].length === 0) {
      break;
    }

    const rawPageBytes = jsonByteLength(pageResult);
    const sanitizedResponseBytes = measureSanitizedTurnsListResponseBytes(response, sanitizeForRelay);
    const elapsedMs = Math.max(0, now() - startedAt);
    const remainingBudgetMs = Math.max(0, targetBudgetMs - elapsedMs);
    if (
      rawPageBytes >= rawPageSoftLimitBytes ||
      sanitizedResponseBytes >= payloadSoftLimitBytes ||
      page.elapsedMs >= Math.max(0, targetBudgetMs - budgetReserveMs) ||
      remainingBudgetMs <= budgetReserveMs
    ) {
      break;
    }
  }

  return response ?? {
    id: request.id,
    result: { data: [] },
  };
}

async function fetchMeasuredAdaptiveTurnsListPage(fetchPage, params, now) {
  const startedAt = now();
  const result = await fetchPage(params);
  return {
    result,
    elapsedMs: Math.max(0, now() - startedAt),
  };
}

function selectAdaptiveTurnsListBatchLimit(fetchedTurnCount, remainingTurnCount) {
  if (fetchedTurnCount <= 0) {
    return Math.min(1, remainingTurnCount);
  }
  if (fetchedTurnCount <= 1) {
    return Math.min(4, remainingTurnCount);
  }
  return remainingTurnCount;
}

function buildAdaptiveTurnsListPageParams(baseParams, limit, cursor) {
  const params = { ...baseParams, limit };
  if (hasRelayCursor(cursor)) {
    params.cursor = cursor;
  } else {
    delete params.cursor;
  }
  return params;
}

function findTurnsListResultKey(result) {
  if (!result || typeof result !== "object" || Array.isArray(result)) {
    return null;
  }
  return RELAY_TURNS_LIST_RESULT_KEYS.find((key) => Array.isArray(result[key])) || null;
}

function buildAdaptiveTurnsListResult(firstResult, lastResult, turnsKey, turns) {
  const result = { ...firstResult };
  for (const key of RELAY_TURNS_LIST_RESULT_KEYS) {
    delete result[key];
  }
  result[turnsKey] = turns;

  for (const key of RELAY_TURNS_LIST_PAGINATION_RESULT_KEYS) {
    if (Object.prototype.hasOwnProperty.call(lastResult, key)) {
      result[key] = lastResult[key];
    } else {
      delete result[key];
    }
  }

  return result;
}

function readTurnsListNextCursor(result) {
  if (!result || typeof result !== "object") {
    return undefined;
  }
  if (hasRelayCursor(result.nextCursor)) {
    return result.nextCursor;
  }
  if (hasRelayCursor(result.next_cursor)) {
    return result.next_cursor;
  }
  return undefined;
}

function hasRelayCursor(cursor) {
  return cursor !== undefined && cursor !== null && cursor !== "";
}

function jsonByteLength(value) {
  try {
    return Buffer.byteLength(JSON.stringify(value), "utf8");
  } catch {
    return Number.POSITIVE_INFINITY;
  }
}

function measureSanitizedTurnsListResponseBytes(response, sanitizeForRelay) {
  try {
    const rawResponse = JSON.stringify(response);
    const sanitizedResponse = sanitizeForRelay(rawResponse, "thread/turns/list");
    return Buffer.byteLength(sanitizedResponse, "utf8");
  } catch {
    return Number.POSITIVE_INFINITY;
  }
}

// Shrinks `thread/read` and `thread/resume` snapshots by eliding bulky history payloads
// that the iPhone does not render directly (inline images, compaction replacement history).
function sanitizeThreadHistoryImagesForRelay(rawMessage, requestMethod, requestParams = null) {
  if (requestMethod === "thread/turns/list") {
    return sanitizeThreadTurnsListForRelay(rawMessage);
  }

  if (requestMethod !== "thread/read" && requestMethod !== "thread/resume") {
    return rawMessage;
  }

  const parsed = parseBridgeJSON(rawMessage);
  const thread = parsed?.result?.thread;
  if (!thread || typeof thread !== "object" || !Array.isArray(thread.turns)) {
    return rawMessage;
  }

  if (isTitleSeedOnlyThreadRead(requestParams)) {
    const titleSeedPayload = buildTitleSeedThreadPayloadForRelay(parsed, thread);
    if (titleSeedPayload != null) {
      return titleSeedPayload;
    }
  }

  let didSanitize = false;
  const sanitizedTurns = thread.turns.map((turn) => {
    if (!turn || typeof turn !== "object" || !Array.isArray(turn.items)) {
      return turn;
    }

    let turnDidChange = false;
    const turnThreadId = normalizeNonEmptyString(turn.threadId)
      || normalizeNonEmptyString(turn.thread_id)
      || normalizeNonEmptyString(thread.id);
    const sanitizedItems = turn.items.map((item) => {
      const sanitizedItem = sanitizeRelayHistoryItem(item, turnThreadId);
      if (sanitizedItem !== item) {
        turnDidChange = true;
      }
      return sanitizedItem;
    });

    if (!turnDidChange) {
      return turn;
    }

    didSanitize = true;
    return {
      ...turn,
      items: sanitizedItems,
    };
  });

  if (!didSanitize) {
    const trimmedPayload = trimThreadPayloadForRelay(parsed, thread);
    return trimmedPayload == null ? rawMessage : trimmedPayload;
  }

  const sanitizedPayload = JSON.stringify({
    ...parsed,
    result: {
      ...parsed.result,
      thread: {
        ...thread,
        turns: sanitizedTurns,
      },
    },
  });

  return trimThreadPayloadForRelay(parseBridgeJSON(sanitizedPayload), null) ?? sanitizedPayload;
}

function sanitizeThreadTurnsListForRelay(rawMessage) {
  const parsed = parseBridgeJSON(rawMessage);
  const result = parsed?.result;
  if (!result || typeof result !== "object" || Array.isArray(result)) {
    return rawMessage;
  }

  const turnsKey = RELAY_TURNS_LIST_RESULT_KEYS.find((key) => Array.isArray(result[key]));
  if (!turnsKey) {
    return rawMessage;
  }

  let didSanitize = false;
  const sanitizedTurns = result[turnsKey].map((turn) => {
    const sanitizedTurn = sanitizeRelayHistoryTurn(turn);
    if (sanitizedTurn !== turn) {
      didSanitize = true;
    }
    return sanitizedTurn;
  });

  const sanitizedParsed = didSanitize
    ? {
      ...parsed,
      result: {
        ...result,
        [turnsKey]: sanitizedTurns,
      },
    }
    : parsed;

  return trimTurnsListPayloadForRelay(sanitizedParsed, turnsKey, didSanitize ? null : rawMessage);
}

function sanitizeRelayHistoryTurn(turn) {
  if (!turn || typeof turn !== "object" || !Array.isArray(turn.items)) {
    return turn;
  }

  let turnDidChange = false;
  const turnThreadId = normalizeNonEmptyString(turn.threadId)
    || normalizeNonEmptyString(turn.thread_id);
  const sanitizedItems = turn.items.map((item) => {
    const sanitizedItem = sanitizeRelayHistoryItem(item, turnThreadId);
    if (sanitizedItem !== item) {
      turnDidChange = true;
    }
    return sanitizedItem;
  });

  return turnDidChange
    ? {
      ...turn,
      items: sanitizedItems,
    }
    : turn;
}

function sanitizeRelayHistoryItem(item, threadId = "") {
  if (!item || typeof item !== "object") {
    return item;
  }

  let itemDidChange = false;
  let sanitizedItem = annotateLocalImagePreviewHistoryItem(item, threadId);
  if (sanitizedItem !== item) {
    itemDidChange = true;
  }

  if (Array.isArray(item.content)) {
    const sanitizedContent = item.content.map((contentItem) => {
      const sanitizedEntry = sanitizeInlineHistoryImageContentItem(contentItem);
      if (sanitizedEntry !== contentItem) {
        itemDidChange = true;
      }
      return sanitizedEntry;
    });

    if (itemDidChange) {
      sanitizedItem = {
        ...sanitizedItem,
        content: sanitizedContent,
      };
    }
  }

  const sanitizedCompactionItem = sanitizeCompactionHistoryItem(sanitizedItem);
  if (sanitizedCompactionItem !== sanitizedItem) {
    sanitizedItem = sanitizedCompactionItem;
    itemDidChange = true;
  }

  return itemDidChange ? sanitizedItem : item;
}

function isTitleSeedOnlyThreadRead(params) {
  return params && typeof params === "object" && (
    params.remodexTitleSeedOnly === true ||
    params.remodex_title_seed_only === true
  );
}

function buildTitleSeedThreadPayloadForRelay(parsed, thread) {
  for (const turn of thread.turns) {
    if (!turn || typeof turn !== "object" || !Array.isArray(turn.items)) {
      continue;
    }
    const userItem = turn.items.find(isRelayUserMessageItem);
    if (!userItem) {
      continue;
    }
    return JSON.stringify({
      ...parsed,
      result: {
        ...parsed.result,
        thread: {
          ...thread,
          turns: [
            {
              ...turn,
              items: [userItem],
            },
          ],
          remodexTitleSeedOnly: true,
          remodexKeptTurnCount: 1,
        },
      },
    });
  }

  return JSON.stringify({
    ...parsed,
    result: {
      ...parsed.result,
      thread: {
        ...thread,
        turns: [],
        remodexTitleSeedOnly: true,
        remodexKeptTurnCount: 0,
      },
    },
  });
}

function isRelayUserMessageItem(item) {
  if (!item || typeof item !== "object") {
    return false;
  }
  const normalizedType = normalizeRelayHistoryContentType(item.type);
  if (normalizedType === "usermessage") {
    return true;
  }
  if (normalizedType !== "message") {
    return false;
  }
  return typeof item.role === "string" && item.role.toLowerCase().includes("user");
}

// Annotates live image-generation notifications so the phone can render a local-file
// preview and does not receive the bulky inline base64 result over the relay.
function sanitizeLiveGeneratedImageMessageForRelay(rawMessage) {
  const parsed = parseBridgeJSON(rawMessage);
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
    return rawMessage;
  }

  const params = parsed.params;
  if (!params || typeof params !== "object" || Array.isArray(params)) {
    return rawMessage;
  }

  const sanitizedParams = sanitizeLiveGeneratedImageParams(params);
  if (sanitizedParams === params) {
    return rawMessage;
  }

  return JSON.stringify({
    ...parsed,
    params: sanitizedParams,
  });
}

function sanitizeLiveGeneratedImageParams(params) {
  const threadId = liveGeneratedImageThreadId(params);
  let nextParams = params;
  let didChange = false;

  const item = params.item;
  if (item && typeof item === "object" && !Array.isArray(item)) {
    const sanitizedItem = annotateImageGenerationPayload(item, threadId);
    if (sanitizedItem !== item) {
      nextParams = { ...nextParams, item: sanitizedItem };
      didChange = true;
    }
  }

  const event = params.event;
  if (event && typeof event === "object" && !Array.isArray(event)) {
    const sanitizedEvent = sanitizeNestedGeneratedImagePayloads(event, threadId);
    if (sanitizedEvent !== event) {
      nextParams = { ...nextParams, event: sanitizedEvent };
      didChange = true;
    }
  }

  const sanitizedDirectParams = annotateImageGenerationPayload(nextParams, threadId);
  if (sanitizedDirectParams !== nextParams) {
    nextParams = sanitizedDirectParams;
    didChange = true;
  }

  return didChange ? nextParams : params;
}

function sanitizeNestedGeneratedImagePayloads(value, threadId) {
  let nextValue = annotateImageGenerationPayload(value, threadId);
  let didChange = nextValue !== value;

  for (const key of ["item", "payload", "data"]) {
    const nested = nextValue?.[key];
    if (!nested || typeof nested !== "object" || Array.isArray(nested)) {
      continue;
    }
    const sanitizedNested = sanitizeNestedGeneratedImagePayloads(nested, threadId);
    if (sanitizedNested !== nested) {
      if (!didChange) {
        nextValue = { ...nextValue };
        didChange = true;
      }
      nextValue[key] = sanitizedNested;
    }
  }

  return didChange ? nextValue : value;
}

// Drops huge replacement-history blobs from compaction items because the phone only needs
// the compacted marker itself, not the entire pre-compaction transcript snapshot.
function sanitizeCompactionHistoryItem(item) {
  if (!item || typeof item !== "object" || Array.isArray(item)) {
    return item;
  }

  let sanitizedItem = omitCompactionReplacementHistory(item);
  const payload = sanitizedItem.payload;
  if (payload && typeof payload === "object" && !Array.isArray(payload)) {
    const sanitizedPayload = omitCompactionReplacementHistory(payload);
    if (sanitizedPayload !== payload) {
      sanitizedItem = {
        ...sanitizedItem,
        payload: sanitizedPayload,
      };
    }
  }

  return sanitizedItem;
}

function omitCompactionReplacementHistory(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return value;
  }

  let nextValue = value;
  let didChange = false;
  for (const key of ["replacement_history", "replacementHistory"]) {
    if (Object.prototype.hasOwnProperty.call(nextValue, key)) {
      if (!didChange) {
        nextValue = { ...nextValue };
        didChange = true;
      }
      delete nextValue[key];
    }
  }

  return didChange ? nextValue : value;
}

function annotateImageGenerationHistoryItem(item, threadId = "") {
  if (!item || typeof item !== "object") {
    return item;
  }

  const normalizedType = normalizeRelayHistoryContentType(item.type);
  if (!isGeneratedImageRelayType(normalizedType)) {
    return item;
  }

  return annotateImageGenerationPayload(item, threadId);
}

function annotateLocalImagePreviewHistoryItem(item, threadId = "") {
  const annotatedGeneratedItem = annotateImageGenerationHistoryItem(item, threadId);
  if (!annotatedGeneratedItem || typeof annotatedGeneratedItem !== "object" || Array.isArray(annotatedGeneratedItem)) {
    return annotatedGeneratedItem;
  }

  const normalizedType = normalizeRelayHistoryContentType(annotatedGeneratedItem.type);
  if (!isRelayHistoryLocalImageItemType(normalizedType)) {
    return annotatedGeneratedItem;
  }

  const existingPreviewDataUrl = normalizeNonEmptyString(annotatedGeneratedItem.preview_data_url)
    || normalizeNonEmptyString(annotatedGeneratedItem.previewDataUrl);
  if (existingPreviewDataUrl) {
    return annotatedGeneratedItem;
  }

  const imagePath = normalizeNonEmptyString(annotatedGeneratedItem.path)
    || normalizeNonEmptyString(annotatedGeneratedItem.file_path)
    || normalizeNonEmptyString(annotatedGeneratedItem.saved_path)
    || normalizeNonEmptyString(annotatedGeneratedItem.savedPath)
    || normalizeNonEmptyString(annotatedGeneratedItem.url);
  const previewDataUrl = inlineImageDataUrlForRelay(imagePath)
    || localImagePreviewDataUrlForRelay(imagePath);
  if (!previewDataUrl) {
    return annotatedGeneratedItem;
  }

  return {
    ...annotatedGeneratedItem,
    preview_data_url: previewDataUrl,
  };
}

function annotateImageGenerationPayload(item, threadId) {
  if (!item || typeof item !== "object" || Array.isArray(item)) {
    return item;
  }

  const normalizedType = normalizeRelayHistoryContentType(item.type);
  if (!isGeneratedImageRelayType(normalizedType)) {
    return item;
  }

  let nextItem = item;
  let didChange = false;
  const existingPath = normalizeNonEmptyString(item.saved_path)
    || normalizeNonEmptyString(item.savedPath)
    || normalizeNonEmptyString(item.path)
    || normalizeNonEmptyString(item.file_path);
  const generatedPath = existingPath || generatedImagePathForHistoryItem(item, threadId);
  if (generatedPath && !existingPath) {
    nextItem = {
      ...nextItem,
      saved_path: generatedPath,
    };
    didChange = true;
  }

  const existingPreviewDataUrl = normalizeNonEmptyString(item.preview_data_url)
    || normalizeNonEmptyString(item.previewDataUrl);
  const previewDataUrl = existingPreviewDataUrl
    || inlineImageDataUrlForRelay(item.result)
    || localImagePreviewDataUrlForRelay(generatedPath);
  if (previewDataUrl && !existingPreviewDataUrl) {
    nextItem = {
      ...nextItem,
      preview_data_url: previewDataUrl,
    };
    didChange = true;
  }

  if (typeof nextItem.result === "string" && nextItem.result.length > 0) {
    const {
      result: _result,
      ...withoutInlineResult
    } = nextItem;
    nextItem = {
      ...withoutInlineResult,
      result_elided_for_relay: true,
    };
    didChange = true;
  }

  return didChange ? nextItem : item;
}

function generatedImagePathForHistoryItem(item, threadId) {
  const resolvedThreadId = normalizeNonEmptyString(threadId);
  const normalizedType = normalizeRelayHistoryContentType(item.type);
  const callId = normalizedType === "imagegenerationend"
    ? normalizeNonEmptyString(item.call_id)
      || normalizeNonEmptyString(item.callId)
      || normalizeNonEmptyString(item.itemId)
      || normalizeNonEmptyString(item.item_id)
      || normalizeNonEmptyString(item.id)
    : normalizeNonEmptyString(item.id)
      || normalizeNonEmptyString(item.call_id)
      || normalizeNonEmptyString(item.callId)
      || normalizeNonEmptyString(item.itemId)
      || normalizeNonEmptyString(item.item_id);
  if (!resolvedThreadId || !callId) {
    return "";
  }

  return path.join(resolveCodexGeneratedImagesRoot(), resolvedThreadId, `${callId}.png`);
}

function isGeneratedImageRelayType(normalizedType) {
  return normalizedType === "imagegeneration"
    || normalizedType === "imagegenerationcall"
    || normalizedType === "imagegenerationend"
    || normalizedType === "imageview";
}

function isRelayHistoryLocalImageItemType(normalizedType) {
  return normalizedType === "imageview"
    || normalizedType === "viewedimage"
    || normalizedType === "image"
    || normalizedType === "localimage"
    || normalizedType === "inputimage"
    || normalizedType === "outputimage";
}

function liveGeneratedImageThreadId(params) {
  const event = params?.event && typeof params.event === "object" && !Array.isArray(params.event)
    ? params.event
    : null;
  const item = params?.item && typeof params.item === "object" && !Array.isArray(params.item)
    ? params.item
    : null;

  return normalizeNonEmptyString(params?.threadId)
    || normalizeNonEmptyString(params?.thread_id)
    || normalizeNonEmptyString(params?.conversationId)
    || normalizeNonEmptyString(params?.conversation_id)
    || normalizeNonEmptyString(event?.threadId)
    || normalizeNonEmptyString(event?.thread_id)
    || normalizeNonEmptyString(event?.conversationId)
    || normalizeNonEmptyString(event?.conversation_id)
    || normalizeNonEmptyString(item?.threadId)
    || normalizeNonEmptyString(item?.thread_id)
    || "";
}

// Converts `data:image/...` history content into a tiny placeholder the iPhone can render safely.
function sanitizeInlineHistoryImageContentItem(contentItem) {
  if (!contentItem || typeof contentItem !== "object") {
    return contentItem;
  }

  const normalizedType = normalizeRelayHistoryContentType(contentItem.type);
  if (!isRelayHistoryImageContentType(normalizedType)) {
    return contentItem;
  }

  const inlineDataUrl = findInlineHistoryImageDataURL(contentItem.url)
    || findInlineHistoryImageDataURL(contentItem.image_url)
    || findInlineHistoryImageDataURL(contentItem.path);
  if (!inlineDataUrl) {
    const existingPreviewDataUrl = normalizeNonEmptyString(contentItem.preview_data_url)
      || normalizeNonEmptyString(contentItem.previewDataUrl);
    if (existingPreviewDataUrl) {
      return contentItem;
    }

    const imagePath = normalizeNonEmptyString(contentItem.url)
      || normalizeNonEmptyString(contentItem.image_url)
      || normalizeNonEmptyString(contentItem.path);
    const previewDataUrl = localImagePreviewDataUrlForRelay(imagePath);
    return previewDataUrl
      ? {
        ...contentItem,
        preview_data_url: previewDataUrl,
      }
      : contentItem;
  }

  const {
    url: _url,
    image_url: _imageUrl,
    path: _path,
    ...rest
  } = contentItem;

  return {
    ...rest,
    url: RELAY_HISTORY_IMAGE_REFERENCE_URL,
    ...(
      inlineImageDataUrlForRelay(inlineDataUrl)
        ? { preview_data_url: inlineImageDataUrlForRelay(inlineDataUrl) }
        : {}
    ),
  };
}

function normalizeRelayHistoryContentType(value) {
  return typeof value === "string"
    ? value.toLowerCase().replace(/[\s_-]+/g, "")
    : "";
}

function inlineImageDataUrlForRelay(value) {
  const normalized = normalizeNonEmptyString(value);
  if (!normalized.toLowerCase().startsWith("data:image")) {
    return "";
  }
  const byteLength = inlineImageDataUrlByteLength(normalized);
  if (!Number.isFinite(byteLength) || byteLength <= 0 || byteLength > RELAY_INLINE_IMAGE_PREVIEW_MAX_BYTES) {
    return "";
  }
  return normalized;
}

function inlineImageDataUrlByteLength(dataUrl) {
  const commaIndex = dataUrl.indexOf(",");
  if (commaIndex < 0) {
    return 0;
  }
  const metadata = dataUrl.slice(0, commaIndex).toLowerCase();
  if (!metadata.startsWith("data:image") || !metadata.includes(";base64")) {
    return 0;
  }
  try {
    return Buffer.from(dataUrl.slice(commaIndex + 1).trim(), "base64").length;
  } catch {
    return 0;
  }
}

function localImagePreviewDataUrlForRelay(rawPath) {
  const localPath = normalizeLocalImagePath(rawPath);
  if (!localPath) {
    return "";
  }

  try {
    const stats = fs.statSync(localPath);
    if (!stats.isFile() || stats.size <= 0 || stats.size > RELAY_INLINE_IMAGE_PREVIEW_MAX_BYTES) {
      return "";
    }
    const bytes = fs.readFileSync(localPath);
    const mimeType = detectImageMimeType(bytes);
    if (!mimeType) {
      return "";
    }
    return `data:${mimeType};base64,${bytes.toString("base64")}`;
  } catch {
    return "";
  }
}

function normalizeLocalImagePath(rawPath) {
  const normalized = normalizeNonEmptyString(rawPath);
  if (!normalized || normalized.includes("\0")) {
    return "";
  }
  if (normalized.startsWith("file://")) {
    try {
      return decodeURIComponent(new URL(normalized).pathname);
    } catch {
      return "";
    }
  }
  return path.isAbsolute(normalized) ? normalized : "";
}

function detectImageMimeType(bytes) {
  if (!Buffer.isBuffer(bytes) || bytes.length < 12) {
    return "";
  }
  if (
    bytes[0] === 0x89 &&
    bytes[1] === 0x50 &&
    bytes[2] === 0x4e &&
    bytes[3] === 0x47
  ) {
    return "image/png";
  }
  if (bytes[0] === 0xff && bytes[1] === 0xd8 && bytes[2] === 0xff) {
    return "image/jpeg";
  }
  if (bytes.slice(0, 4).toString("ascii") === "GIF8") {
    return "image/gif";
  }
  if (
    bytes.slice(0, 4).toString("ascii") === "RIFF" &&
    bytes.slice(8, 12).toString("ascii") === "WEBP"
  ) {
    return "image/webp";
  }
  return "";
}

// Covers Codex history variants such as image, local_image, and input_image.
function isRelayHistoryImageContentType(normalizedType) {
  return normalizedType === "image"
    || normalizedType === "localimage"
    || normalizedType === "inputimage"
    || normalizedType === "outputimage";
}

function hasInlineHistoryImageDataURL(value) {
  return Boolean(findInlineHistoryImageDataURL(value));
}

function findInlineHistoryImageDataURL(value) {
  if (typeof value === "string") {
    return value.trim().toLowerCase().startsWith("data:image") ? value.trim() : "";
  }

  if (Array.isArray(value)) {
    for (const entry of value) {
      const inlineDataUrl = findInlineHistoryImageDataURL(entry);
      if (inlineDataUrl) {
        return inlineDataUrl;
      }
    }
    return "";
  }

  if (value && typeof value === "object") {
    for (const entry of Object.values(value)) {
      const inlineDataUrl = findInlineHistoryImageDataURL(entry);
      if (inlineDataUrl) {
        return inlineDataUrl;
      }
    }
  }

  return "";
}

function parseBridgeJSON(value) {
  try {
    return JSON.parse(value);
  } catch {
    return null;
  }
}

function trimThreadPayloadForRelay(parsed, explicitThread = undefined) {
  const thread = explicitThread ?? parsed?.result?.thread;
  if (!parsed || !thread || typeof thread !== "object" || !Array.isArray(thread.turns)) {
    return null;
  }

  let workingThread = thread;
  let encoded = encodeRelayThreadPayload(parsed, workingThread);
  if (encoded == null) {
    return null;
  }

  if (Buffer.byteLength(encoded, "utf8") <= RELAY_THREAD_PAYLOAD_SOFT_LIMIT_BYTES) {
    return explicitThread === undefined ? null : encoded;
  }

  const turns = thread.turns;
  let trimmedTurns = turns.length > RELAY_HISTORY_RECENT_TURN_TARGET
    ? turns.slice(-RELAY_HISTORY_RECENT_TURN_TARGET)
    : turns.slice();
  while (trimmedTurns.length > 1) {
    if (trimmedTurns.length === turns.length) {
      trimmedTurns = trimmedTurns.slice(1);
    }
    const candidateThread = buildRelayHistoryCompactedThread(
      thread,
      buildRelayCompactedHistoryTurns(turns, trimmedTurns),
      Math.max(0, turns.length - trimmedTurns.length),
      trimmedTurns.length
    );
    encoded = encodeRelayThreadPayload(parsed, candidateThread);
    if (encoded != null && Buffer.byteLength(encoded, "utf8") <= RELAY_THREAD_PAYLOAD_SOFT_LIMIT_BYTES) {
      return encoded;
    }
    workingThread = candidateThread;
    trimmedTurns = trimmedTurns.slice(1);
  }

  const newestTurn = trimmedTurns[0];
  if (!newestTurn || typeof newestTurn !== "object" || !Array.isArray(newestTurn.items)) {
    return encodeRelayThreadPayload(parsed, workingThread);
  }

  let trimmedItems = newestTurn.items.slice();
  while (trimmedItems.length > 1) {
    trimmedItems = trimmedItems.slice(1);
    const compactedTurnPrefix = buildRelayHistoryCompactionTurn(
      Math.max(0, turns.length - 1),
      1,
      thread
    );
    const candidateThread = buildRelayHistoryCompactedThread(
      thread,
      compactedTurnPrefix ? [compactedTurnPrefix, {
        ...newestTurn,
        items: trimmedItems,
      }] : [{
        ...newestTurn,
        items: trimmedItems,
      }],
      Math.max(0, turns.length - 1),
      1
    );
    encoded = encodeRelayThreadPayload(parsed, candidateThread);
    if (encoded != null && Buffer.byteLength(encoded, "utf8") <= RELAY_THREAD_PAYLOAD_SOFT_LIMIT_BYTES) {
      return encoded;
    }
    workingThread = candidateThread;
  }

  const mostRecentItem = trimmedItems[0];
  if (!mostRecentItem || typeof mostRecentItem !== "object") {
    return encodeRelayThreadPayload(parsed, workingThread);
  }

  const truncatedItem = truncateHistoryItemTextForRelay(
    mostRecentItem,
    RELAY_HISTORY_TEXT_TAIL_LIMIT_CHARS
  );
  let candidateThread = buildRelayHistoryCompactedThread(
    thread,
    [
      ...buildRelayCompactedHistoryTurns(turns, [newestTurn]).slice(0, -1),
      {
        ...newestTurn,
        items: [truncatedItem],
      },
    ],
    Math.max(0, turns.length - 1),
    1
  );
  encoded = encodeRelayThreadPayload(parsed, candidateThread);
  if (encoded != null && Buffer.byteLength(encoded, "utf8") <= RELAY_THREAD_PAYLOAD_SOFT_LIMIT_BYTES) {
    return encoded;
  }

  candidateThread = buildRelayHistoryCompactedThread(
    thread,
    [
      ...buildRelayCompactedHistoryTurns(turns, [newestTurn]).slice(0, -1),
      {
        ...newestTurn,
        items: [compactHistoryItemForRelay(mostRecentItem, RELAY_HISTORY_TEXT_TAIL_LIMIT_CHARS)],
      },
    ],
    Math.max(0, turns.length - 1),
    1
  );
  return encodeRelayThreadPayload(parsed, candidateThread);
}

function trimTurnsListPayloadForRelay(parsed, turnsKey, originalRawMessage = null) {
  const result = parsed?.result;
  const turns = result?.[turnsKey];
  if (!parsed || !result || !Array.isArray(turns)) {
    return originalRawMessage ?? JSON.stringify(parsed);
  }

  const encoded = JSON.stringify(parsed);
  if (Buffer.byteLength(encoded, "utf8") <= RELAY_THREAD_PAYLOAD_SOFT_LIMIT_BYTES) {
    return originalRawMessage ?? encoded;
  }

  let fallbackCompactedPayload = null;
  for (const maxChars of [
    RELAY_HISTORY_TEXT_TAIL_LIMIT_CHARS,
    Math.floor(RELAY_HISTORY_TEXT_TAIL_LIMIT_CHARS / 4),
    1_000,
    0,
  ]) {
    const compactedTurns = turns.map((turn) => compactTurnsListTurnForRelay(turn, maxChars));
    const compactedPayload = JSON.stringify({
      ...parsed,
      result: {
        ...result,
        [turnsKey]: compactedTurns,
        remodexPageCompactedForRelay: true,
      },
    });
    fallbackCompactedPayload = compactedPayload;
    if (Buffer.byteLength(compactedPayload, "utf8") <= RELAY_THREAD_PAYLOAD_SOFT_LIMIT_BYTES) {
      return compactedPayload;
    }
  }

  return fallbackCompactedPayload ?? (originalRawMessage ?? encoded);
}

function compactTurnsListTurnForRelay(turn, maxChars) {
  if (!turn || typeof turn !== "object" || !Array.isArray(turn.items)) {
    return turn;
  }

  return {
    ...turn,
    items: turn.items.map((item) => compactHistoryItemForRelay(item, maxChars)),
    remodexPageCompactedForRelay: true,
  };
}

function buildRelayHistoryCompactedThread(thread, turns, omittedTurnCount, keptTurnCount) {
  return {
    ...thread,
    turns,
    historyTailTruncatedForRelay: true,
    remodexHistoryCompacted: omittedTurnCount > 0,
    remodexOmittedTurnCount: omittedTurnCount,
    remodexKeptTurnCount: keptTurnCount,
  };
}

function buildRelayCompactedHistoryTurns(allTurns, keptTurns) {
  const omittedTurnCount = Math.max(0, allTurns.length - keptTurns.length);
  const compactionTurn = buildRelayHistoryCompactionTurn(
    omittedTurnCount,
    keptTurns.length,
    allTurns[0]
  );
  return compactionTurn ? [compactionTurn, ...keptTurns] : keptTurns;
}

function buildRelayHistoryCompactionTurn(omittedTurnCount, keptTurnCount, idSource = {}) {
  if (omittedTurnCount <= 0) {
    return null;
  }

  const baseId = normalizeNonEmptyString(idSource?.id)
    || normalizeNonEmptyString(idSource?.turnId)
    || normalizeNonEmptyString(idSource?.turn_id)
    || "history";
  const text = [
    "Earlier conversation compacted for mobile loading.",
    "",
    `Older turns omitted: ${omittedTurnCount}`,
    `Recent turns kept: ${keptTurnCount}`,
    "Full history remains available on the Mac runtime.",
  ].join("\n");

  return {
    id: `remodex-history-compacted-${baseId}`,
    remodexSynthetic: true,
    remodexHistoryCompacted: true,
    remodexOmittedTurnCount: omittedTurnCount,
    remodexKeptTurnCount: keptTurnCount,
    items: [
      {
        id: `remodex-history-compacted-item-${baseId}`,
        type: "assistant_message",
        role: "assistant",
        text,
        remodexSynthetic: true,
        remodexHistoryCompacted: true,
      },
    ],
  };
}

function encodeRelayThreadPayload(parsed, thread) {
  try {
    return JSON.stringify({
      ...parsed,
      result: {
        ...parsed.result,
        thread,
      },
    });
  } catch {
    return null;
  }
}

function truncateHistoryItemTextForRelay(item, maxChars) {
  if (!item || typeof item !== "object" || Array.isArray(item)) {
    return item;
  }

  let didChange = false;
  let nextItem = item;
  const textKeys = ["text", "message", "summary", "output", "outputText", "output_text"];

  for (const key of textKeys) {
    if (typeof item[key] === "string" && item[key].length > maxChars) {
      nextItem = {
        ...nextItem,
        [key]: truncateRelayTextTail(item[key], maxChars),
      };
      didChange = true;
    }
  }

  if (Array.isArray(item.content)) {
    const nextContent = item.content.map((entry) => {
      if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
        return entry;
      }

      const truncatedEntry = truncateHistoryItemTextForRelay(entry, maxChars);
      if (truncatedEntry !== entry) {
        didChange = true;
      }
      return truncatedEntry;
    });

    if (didChange) {
      nextItem = {
        ...nextItem,
        content: nextContent,
      };
    }
  }

  return didChange
    ? {
      ...nextItem,
      relayTextTailTruncated: true,
    }
    : item;
}

function compactHistoryItemForRelay(item, maxChars) {
  const compactItem = {
    id: typeof item?.id === "string" ? item.id : undefined,
    type: typeof item?.type === "string" ? item.type : "relay_truncated_item",
    role: typeof item?.role === "string" ? item.role : undefined,
    itemId: typeof item?.itemId === "string" ? item.itemId : undefined,
    relayPayloadTruncated: true,
  };
  const tailText = maxChars > 0 ? firstRelayTextTail(item, maxChars) : "";
  if (tailText) {
    compactItem.text = tailText;
  }

  return Object.fromEntries(
    Object.entries(compactItem).filter(([, value]) => value !== undefined)
  );
}

function firstRelayTextTail(value, maxChars) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    return "";
  }

  for (const key of ["text", "message", "summary", "output", "outputText", "output_text"]) {
    if (typeof value[key] === "string" && value[key].trim()) {
      return truncateRelayTextTail(value[key], maxChars);
    }
  }

  if (Array.isArray(value.content)) {
    for (const entry of value.content) {
      const tail = firstRelayTextTail(entry, maxChars);
      if (tail) {
        return tail;
      }
    }
  }

  return "";
}

function truncateRelayTextTail(value, maxChars) {
  if (typeof value !== "string" || value.length <= maxChars) {
    return value;
  }

  const tail = value.slice(-maxChars).trimStart();
  return `…\n${tail}`;
}

// Treats silent relay sockets as stale so the daemon can self-heal after sleep/wake.
function hasRelayConnectionGoneStale(
  lastActivityAt,
  {
    now = Date.now(),
    staleAfterMs = RELAY_WATCHDOG_STALE_AFTER_MS,
  } = {}
) {
  return Number.isFinite(lastActivityAt)
    && Number.isFinite(now)
    && now - lastActivityAt >= staleAfterMs;
}

// Keeps persisted daemon status honest by downgrading stale "connected" snapshots.
function buildHeartbeatBridgeStatus(
  status,
  lastActivityAt,
  {
    now = Date.now(),
    staleAfterMs = RELAY_WATCHDOG_STALE_AFTER_MS,
    staleMessage = STALE_RELAY_STATUS_MESSAGE,
  } = {}
) {
  if (!status || typeof status !== "object") {
    return status;
  }

  if (status.connectionStatus !== "connected") {
    return status;
  }

  if (!hasRelayConnectionGoneStale(lastActivityAt, { now, staleAfterMs })) {
    return status;
  }

  return {
    ...status,
    connectionStatus: "disconnected",
    lastError: staleMessage,
  };
}

function buildPublishedBridgeStatus(
  status,
  trafficSnapshot,
  {
    lastActivityAt = null,
    heartbeatOptions = {},
    runtimeConnection = null,
  } = {}
) {
  const baseStatus = lastActivityAt == null
    ? status
    : buildHeartbeatBridgeStatus(status, lastActivityAt, heartbeatOptions);
  if (!baseStatus || typeof baseStatus !== "object") {
    return baseStatus;
  }

  return {
    ...baseStatus,
    ...(runtimeConnection ? { runtimeConnection } : {}),
    traffic: trafficSnapshot,
  };
}

function buildRuntimeDescriptors(config = {}) {
  const remoteHosts = Array.isArray(config.codexRemoteHosts)
    ? config.codexRemoteHosts
    : [];
  const normalizedRemoteHosts = remoteHosts
    .map((host) => normalizeNonEmptyString(host))
    .filter(Boolean)
    .filter((host, index, list) => list.indexOf(host) === index);
  return [
    {
      id: LOCAL_RUNTIME_ID,
      transport: "local",
      endpoint: config.codexEndpoint || "",
      remoteHost: "",
      displayName: "Local Mac",
    },
    ...normalizedRemoteHosts.map((host) => ({
      id: `remote:${host}`,
      transport: "remote",
      endpoint: "",
      remoteHost: host,
      displayName: host,
    })),
  ];
}

function buildRuntimeConnectionStatus(runtimeDescriptors = []) {
  if (!Array.isArray(runtimeDescriptors) || runtimeDescriptors.length <= 1) {
    return {
      transport: "local",
      displayName: "Local Mac",
    };
  }
  return {
    transport: "multi",
    displayName: "Local Mac + remotes",
    runtimes: runtimeDescriptors.map(runtimeDescriptorToConnectionStatus),
  };
}

function runtimeDescriptorToConnectionStatus(runtime) {
  return {
    id: runtime.id,
    transport: runtime.transport,
    remoteHost: runtime.remoteHost || undefined,
    displayName: runtime.displayName,
    isRemote: runtime.transport === "remote",
  };
}

function normalizeInitializeParamsForRuntime(params = {}) {
  const normalizedParams = params && typeof params === "object" && !Array.isArray(params)
    ? { ...params }
    : {};
  const clientInfo = normalizedParams.clientInfo && typeof normalizedParams.clientInfo === "object" && !Array.isArray(normalizedParams.clientInfo)
    ? normalizedParams.clientInfo
    : null;
  if (!clientInfo) {
    normalizedParams.clientInfo = {
      name: "remodex_bridge",
      title: "Remodex Bridge",
      version: bridgePackageVersion || "0.0.0",
    };
  }
  return normalizedParams;
}

function mergeThreadListRuntimeResults(settledResults) {
  const fulfilled = settledResults
    .filter((result) => result.status === "fulfilled")
    .map((result) => result.value);
  const firstResult = fulfilled[0]?.result && typeof fulfilled[0].result === "object"
    ? fulfilled[0].result
    : {};
  const merged = { ...firstResult };
  for (const key of ["data", "items", "threads"]) {
    delete merged[key];
  }
  const preferredKey = ["data", "items", "threads"].find((key) => Array.isArray(firstResult[key])) || "data";
  merged[preferredKey] = fulfilled.flatMap(({ runtime, result }) => {
    const threads = ["data", "items", "threads"]
      .map((key) => Array.isArray(result?.[key]) ? result[key] : null)
      .find(Boolean) || [];
    return threads.map((thread) => namespaceRuntimeThreadObject(thread, runtime));
  });
  merged.remodexRuntimes = fulfilled.map(({ runtime }) => runtimeDescriptorToConnectionStatus(runtime));
  return merged;
}

function namespaceRuntimeMessageForRelay(rawMessage, runtime) {
  const parsed = safeParseJsonForRuntime(rawMessage);
  if (!parsed) {
    return rawMessage;
  }
  const next = { ...parsed };
  if (next.params != null) {
    next.params = namespaceRuntimeThreadIdsInValue(next.params, runtime);
  }
  if (next.result != null) {
    next.result = looksLikeThreadObject(next.result)
      ? namespaceRuntimeThreadObject(next.result, runtime)
      : namespaceRuntimeThreadIdsInValue(next.result, runtime);
  }
  return JSON.stringify(next);
}

function namespaceRuntimeThreadObject(thread, runtime) {
  if (!thread || typeof thread !== "object" || Array.isArray(thread)) {
    return thread;
  }
  const next = namespaceRuntimeThreadIdsInValue(thread, runtime);
  if (typeof thread.id === "string") {
    next.id = namespaceRuntimeThreadId(thread.id, runtime);
  }
  next.remodexRuntime = runtimeDescriptorToConnectionStatus(runtime);
  next.runtimeConnection = runtimeDescriptorToConnectionStatus(runtime);
  return next;
}

function namespaceRuntimeThreadIdsInValue(value, runtime) {
  if (Array.isArray(value)) {
    return value.map((item) => namespaceRuntimeThreadIdsInValue(item, runtime));
  }
  if (!value || typeof value !== "object") {
    return value;
  }
  const next = {};
  for (const [key, itemValue] of Object.entries(value)) {
    if (isThreadIdFieldName(key) && typeof itemValue === "string") {
      next[key] = namespaceRuntimeThreadId(itemValue, runtime);
    } else if (key === "thread" && itemValue && typeof itemValue === "object" && !Array.isArray(itemValue)) {
      next[key] = namespaceRuntimeThreadObject(itemValue, runtime);
    } else {
      next[key] = namespaceRuntimeThreadIdsInValue(itemValue, runtime);
    }
  }
  return next;
}

function namespaceRuntimeThreadId(threadId, runtime) {
  if (runtime?.id === LOCAL_RUNTIME_ID) {
    return threadId;
  }
  if (parseRuntimeThreadId(threadId)) {
    return threadId;
  }
  return `${RUNTIME_THREAD_ID_PREFIX}${encodeURIComponent(runtime.id)}:${threadId}`;
}

function stripRuntimeThreadIdsFromValue(value) {
  if (Array.isArray(value)) {
    return value.map(stripRuntimeThreadIdsFromValue);
  }
  if (!value || typeof value !== "object") {
    return value;
  }
  const next = {};
  for (const [key, itemValue] of Object.entries(value)) {
    if (isThreadIdFieldName(key) && typeof itemValue === "string") {
      next[key] = parseRuntimeThreadId(itemValue)?.threadId || itemValue;
    } else {
      next[key] = stripRuntimeThreadIdsFromValue(itemValue);
    }
  }
  return next;
}

function findRuntimeThreadIdInValue(value) {
  if (Array.isArray(value)) {
    for (const item of value) {
      const found = findRuntimeThreadIdInValue(item);
      if (found) {
        return found;
      }
    }
    return null;
  }
  if (!value || typeof value !== "object") {
    return null;
  }
  for (const [key, itemValue] of Object.entries(value)) {
    if (isThreadIdFieldName(key) && typeof itemValue === "string") {
      const parsed = parseRuntimeThreadId(itemValue);
      if (parsed) {
        return parsed;
      }
    }
    const found = findRuntimeThreadIdInValue(itemValue);
    if (found) {
      return found;
    }
  }
  return null;
}

function parseRuntimeThreadId(value) {
  if (typeof value !== "string" || !value.startsWith(RUNTIME_THREAD_ID_PREFIX)) {
    return null;
  }
  const rest = value.slice(RUNTIME_THREAD_ID_PREFIX.length);
  const separatorIndex = rest.indexOf(":");
  if (separatorIndex < 0) {
    return null;
  }
  const runtimeId = decodeURIComponent(rest.slice(0, separatorIndex));
  const threadId = rest.slice(separatorIndex + 1);
  if (!runtimeId || !threadId) {
    return null;
  }
  return { runtimeId, threadId };
}

function isThreadIdFieldName(key) {
  return key === "threadId" ||
    key === "thread_id" ||
    key === "parentThreadId" ||
    key === "parent_thread_id";
}

function looksLikeThreadObject(value) {
  if (!value || typeof value !== "object" || Array.isArray(value) || typeof value.id !== "string") {
    return false;
  }
  return typeof value.cwd === "string" ||
    typeof value.current_working_directory === "string" ||
    typeof value.working_directory === "string" ||
    typeof value.title === "string" ||
    typeof value.preview === "string" ||
    value.createdAt != null ||
    value.created_at != null ||
    value.updatedAt != null ||
    value.updated_at != null ||
    Array.isArray(value.turns);
}

function safeParseJsonForRuntime(rawMessage) {
  try {
    return JSON.parse(rawMessage);
  } catch {
    return null;
  }
}

function createBridgeTrafficStats({
  now = () => Date.now(),
  topLabelLimit = TRAFFIC_TOP_LABEL_LIMIT,
} = {}) {
  const startedAt = now();
  let updatedAt = startedAt;
  const channels = new Map();

  return {
    record(channel, rawMessage, { label = "unknown" } = {}) {
      const normalizedChannel = normalizeNonEmptyString(channel);
      const bytes = byteLengthOfTrafficMessage(rawMessage);
      if (!normalizedChannel || bytes <= 0) {
        return;
      }

      updatedAt = now();
      const channelEntry = ensureTrafficChannel(channels, normalizedChannel);
      channelEntry.messages += 1;
      channelEntry.bytes += bytes;

      const normalizedLabel = normalizeNonEmptyString(label) || "unknown";
      const labelEntry = channelEntry.labels.get(normalizedLabel) || { messages: 0, bytes: 0 };
      labelEntry.messages += 1;
      labelEntry.bytes += bytes;
      channelEntry.labels.set(normalizedLabel, labelEntry);
    },
    snapshot() {
      const normalizedChannels = {};
      for (const [channelName, channelEntry] of channels.entries()) {
        normalizedChannels[channelName] = {
          messages: channelEntry.messages,
          bytes: channelEntry.bytes,
          topLabels: [...channelEntry.labels.entries()]
            .map(([label, entry]) => ({
              label,
              messages: entry.messages,
              bytes: entry.bytes,
            }))
            .sort(compareTrafficEntries)
            .slice(0, topLabelLimit),
        };
      }

      return {
        startedAt: new Date(startedAt).toISOString(),
        updatedAt: new Date(updatedAt).toISOString(),
        channels: normalizedChannels,
      };
    },
  };
}

function classifyBridgeTrafficMessageLabel(
  rawMessage,
  {
    applicationRequestMethodsById = null,
    bridgeManagedCodexRequestWaiters = null,
  } = {}
) {
  const parsed = parseBridgeJSON(rawMessage);
  if (!parsed || typeof parsed !== "object") {
    return "non_json";
  }

  const kind = normalizeNonEmptyString(parsed.kind);
  if (kind) {
    return `kind:${kind}`;
  }

  const method = normalizeNonEmptyString(parsed.method);
  if (method) {
    return method;
  }

  const responseId = parsed?.id;
  if (responseId == null) {
    return "json";
  }

  const matchedMethod = resolveTrafficRequestMethod(responseId, {
    applicationRequestMethodsById,
    bridgeManagedCodexRequestWaiters,
  });
  if (parsed.error) {
    return `${matchedMethod || "unknown"}:error`;
  }

  return `${matchedMethod || "unknown"}:response`;
}

function rememberTrafficRequestMethod(requestMethodsById, rawMessage, { now = Date.now() } = {}) {
  const parsed = parseBridgeJSON(rawMessage);
  const method = normalizeNonEmptyString(parsed?.method);
  const requestId = parsed?.id;
  if (!method || requestId == null || !(requestMethodsById instanceof Map)) {
    return;
  }

  pruneExpiredTrafficRequestMethods(requestMethodsById, { now });
  requestMethodsById.set(String(requestId), {
    method,
    createdAt: now,
  });
}

function pruneExpiredTrafficRequestMethods(requestMethodsById, { now = Date.now() } = {}) {
  if (!(requestMethodsById instanceof Map)) {
    return;
  }

  for (const [requestId, trackedRequest] of requestMethodsById.entries()) {
    if (!trackedRequest || (now - trackedRequest.createdAt) >= TRAFFIC_REQUEST_METHOD_TTL_MS) {
      requestMethodsById.delete(requestId);
    }
  }
}

function resolveTrafficRequestMethod(
  responseId,
  {
    applicationRequestMethodsById = null,
    bridgeManagedCodexRequestWaiters = null,
  } = {}
) {
  const normalizedResponseId = String(responseId);
  const applicationTrackedRequest = applicationRequestMethodsById?.get(normalizedResponseId);
  if (applicationTrackedRequest?.method) {
    return applicationTrackedRequest.method;
  }

  const bridgeManagedWaiter = bridgeManagedCodexRequestWaiters?.get(normalizedResponseId);
  if (bridgeManagedWaiter?.method) {
    return `bridge/${bridgeManagedWaiter.method}`;
  }

  return "";
}

function ensureTrafficChannel(channels, channelName) {
  const existing = channels.get(channelName);
  if (existing) {
    return existing;
  }

  const channel = {
    messages: 0,
    bytes: 0,
    labels: new Map(),
  };
  channels.set(channelName, channel);
  return channel;
}

function byteLengthOfTrafficMessage(value) {
  if (typeof value === "string") {
    return Buffer.byteLength(value, "utf8");
  }

  if (Buffer.isBuffer(value)) {
    return value.length;
  }

  if (value == null) {
    return 0;
  }

  try {
    return Buffer.byteLength(JSON.stringify(value), "utf8");
  } catch {
    return 0;
  }
}

function compareTrafficEntries(left, right) {
  return right.bytes - left.bytes
    || right.messages - left.messages
    || left.label.localeCompare(right.label);
}

module.exports = {
  buildPublishedBridgeStatus,
  classifyBridgeTrafficMessageLabel,
  createBridgeTrafficStats,
  fetchAdaptiveThreadTurnsListForRelay,
  buildHeartbeatBridgeStatus,
  hasRelayConnectionGoneStale,
  rememberTrafficRequestMethod,
  sanitizeLiveGeneratedImageMessageForRelay,
  sanitizeThreadHistoryImagesForRelay,
  startBridge,
};

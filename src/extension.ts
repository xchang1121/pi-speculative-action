import type { AgentMessage, AgentTool } from "@earendil-works/pi-agent-core";
import type { Api, AssistantMessage, Model } from "@earendil-works/pi-ai";
import {
	convertToLlm,
	getAgentDir,
	getShellConfig,
	VERSION,
	SettingsManager,
	type ExtensionAPI,
	type ExtensionCommandContext,
	type ExtensionContext,
	type ExtensionFactory,
	type ExtensionUIContext,
} from "@earendil-works/pi-coding-agent";
import { AsyncLocalStorage } from "node:async_hooks";
import { createHash } from "node:crypto";
import { mkdir, realpath } from "node:fs/promises";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { PI_ACTION_SEMANTICS } from "./action-semantics.ts";
import { createResourceSnapshotExecutionWorld, type AgentExecutionWorld } from "./agent-execution-world.ts";
import {
	attachSdkTools,
	createSpeculativeActionHost,
	currentSdkTurn,
	executeSdkTool,
	isStockSdkTool,
	normalizeSpeculativeAgentSettings,
	sdkCallbackTool,
	sdkToolInvocation,
	type CreateSpeculativeActionHostOptions,
} from "./agent-integration.ts";
import {
	positiveInteger,
	resolveSpeculativeConfig,
	SpeculativeActionSettingsStore,
	SpeculativeConfiguration,
	withSpeculativeConfig,
	type SpeculativeActionPackageSettings,
} from "./config-schema.ts";
import { DrafterTaskBudget } from "./drafter-plan-source.ts";
import { emptyWorldReuseMetrics, type ExecutionWorldDiagnosticSnapshot, type WorldReuseMetrics } from "./execution-world.ts";
import { LinuxProcessReuseBackend } from "./linux-process-backend.ts";
import {
	adaptProcessToolOperations,
	createControlledBashOperations,
	createRestorableProcessExecutionWorld,
	definedProcessEnvironment,
	ProcessExecutionCoordinator,
	type ProcessRouteSnapshot,
} from "./linux-process-world.ts";
import {
	createClosedSearchProfile,
	createPiToolDefinitions,
	PI_CLOSED_SEARCH_TOOLS,
	resolvePiToolInvocation,
} from "./pi-tool-invocation.ts";
import { ensureSpecdPackage, observerSetupCommand, restartManagedSpecd } from "./thinkfs/specd-package.ts";
import { createSpecdActorTool, createSpecdExecutionWorld, specdSemantics, SpecdWorkspace, SPECD_WORLD_ID } from "./thinkfs/specd-world.ts";
import { asRecord, errorMessage } from "./primitives.ts";
import { RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import {
	originOf,
	SelfSpeculationCoordinator,
	type SelfSpeculationCoordinatorSnapshot,
} from "./self-speculation.ts";
import { ActorStreamPreviewTracker } from "./settlement.ts";
import {
	emptySpeculativeTraceSummary,
	reduceSpeculativeTrace,
	toolSpeedup,
	type SpeculativeTraceSummary,
} from "./task-timing.ts";
import { WorkspaceSandboxService } from "./workspace-sandbox.ts";

const STATUS_KEY = "speculative-action";
const ACTOR_REQUEST_ID_HEADER = "x-speculation-actor-id";
const BRANCH_COUNT_HEADER = "x-speculation-branches";
const BRANCH_GROUP_HEADER = "x-speculation-branch-group";
const BRANCH_INDEX_HEADER = "x-speculation-branch-index";
export type EffectiveSpeculativeActionSettings = ReturnType<typeof normalizeSpeculativeActionSettings>;
export type SpeculativeActionMetrics = SpeculativeTraceSummary & {
	/** Reuse on the authoritative Actor path, excluding reuse internal to speculative branches. */
	readonly actorProcessReuse: WorldReuseMetrics;
	/** Latest daemon counters and timings for the current workspace. */
	readonly specd?: SpecdWorkspace["metrics"];
	readonly degraded?: string;
	readonly selfSpeculation?: SelfSpeculationCoordinatorSnapshot;
};
export type ExecutionRoutesSnapshot = {
	readonly worlds: readonly ExecutionWorldDiagnosticSnapshot[];
	readonly actorProcessReplay?: ProcessRouteSnapshot;
	readonly primaryIDs: ReadonlySet<string>;
};
export type SpeculativeSettingsStore = Pick<
	SpeculativeActionSettingsStore,
	"scope" | "load" | "effective" | "editable" | "setEffective" | "clear" | "flush"
>;
type SpeculativeActionController = Readonly<Awaited<ReturnType<typeof installController>>>;
export interface SpeculativeActionExtensionDependencies {
	readonly createExecutionWorlds?: (
		context: SpeculativeActionExecutionWorldContext,
	) => readonly AgentExecutionWorld[];
	readonly createHost?: typeof createSpeculativeActionHost;
	readonly createSettingsStore?: (cwd: string) => SpeculativeSettingsStore;
	readonly createWorkspaceSandboxService?: () => WorkspaceSandboxService;
	readonly selfSpeculationFetch?: typeof globalThis.fetch;
	/** Observes every Drafter response, including Actor probes, without receiving credentials. */
	readonly onDrafterResponse?: (
		message: AssistantMessage,
		requestSessionID?: string,
		request?: {
			readonly toolChoice?: unknown;
			readonly toolNames: readonly string[];
		},
	) => void;
	readonly onMetrics?: (metrics: SpeculativeActionMetrics, routes: ExecutionRoutesSnapshot) => void;
}
export interface SpeculativeActionExecutionWorldContext {
	readonly cwd: string;
	readonly autoResizeImages: boolean;
	readonly settings: () => EffectiveSpeculativeActionSettings;
}
export function normalizeSpeculativeActionSettings(input: SpeculativeActionPackageSettings | undefined) {
	const config = resolveSpeculativeConfig(input?.config);
	const agent = withSpeculativeConfig(config, () => normalizeSpeculativeAgentSettings(input));
	const model = typeof input?.draftModel === "string" ? input.draftModel.trim() : undefined;
	const { maxCertificates, maxBytes } = config.storage;
	return {
		...agent,
		...(input?.config ? { config: input.config } : {}),
		...(model ? { draftModel: model } : {}),
		...(input?.executionBackend === "native" || input?.executionBackend === "specd"
			? { executionBackend: input.executionBackend }
			: {}),
		searchExecution: input?.searchExecution === "native" ? "native" : "captured",
		executionStoreMaxEntries: positiveInteger(input?.executionStoreMaxEntries, maxCertificates),
		executionStoreMaxBytes: positiveInteger(input?.executionStoreMaxBytes, maxBytes),
		executionRouting: {
			primary: input?.executionRouting?.primary !== false,
			nativeFallback: input?.executionRouting?.nativeFallback !== false,
		},
	} as const;
}
export function createSpeculativeActionExtension(
	dependencies: SpeculativeActionExtensionDependencies = {},
): ExtensionFactory {
	return (pi) => {
		let controller: SpeculativeActionController | undefined;
		const sessions = new RuntimeLifecycleLane();
		const actorStream = new ActorStreamPreviewTracker();
		const providerRequest = new AsyncLocalStorage<"drafter">();
		pi.on("before_provider_request", (event) =>
			providerRequest.getStore() === "drafter"
				? event.payload
				: controller?.decorateActorPayload(event.payload),
		);
		for (const definition of createPiToolDefinitions(process.cwd()).values()) {
			pi.registerTool({
				...(definition as import("@earendil-works/pi-coding-agent").ToolDefinition),
				execute: (callID, input, signal, onUpdate, context) => {
					const fallback: AgentTool = {
						...definition,
						execute: (id, args, abort, update) =>
							definition.execute(id, args as never, abort, update as never, context),
					};
					return executeSdkTool(context, fallback, [callID, input, signal, onUpdate as never]);
				},
			});
		}
		pi.on("session_start", (_event, ctx) =>
			sessions.run(async () => {
				await controller?.dispose();
				controller = await installController(ctx, pi, dependencies, providerRequest);
			}),
		);
		pi.on("context", async (event, ctx) => {
			actorStream.clear();
			await controller?.startTurn(event.messages, ctx);
		});
		pi.on("message_update", (event, ctx) => {
			const update = event.assistantMessageEvent;
			controller?.observeActorOutput(update);
			for (const preview of actorStream.observe(update)) {
				controller?.previewActorCall(
					preview.call.name,
					preview.call.id,
					preview.call.arguments,
					ctx.signal,
				);
			}
		});
		pi.on("message_end", (event) => {
			if (event.message.role === "assistant") {
				const content = (event.message as { content?: unknown }).content;
				const toolCalls = Array.isArray(content)
					? content
							.filter(
								(part): part is { type: "toolCall"; name: string; arguments: unknown } =>
									Boolean(part) &&
									typeof part === "object" &&
									(part as { type?: unknown }).type === "toolCall" &&
									typeof (part as { name?: unknown }).name === "string",
							)
							.map((part) => ({ tool: part.name, args: part.arguments }))
					: [];
				return controller?.finishActorOutput(toolCalls);
			}
		});
		pi.on("turn_end", () => controller?.finishTurn(false));
		pi.on("agent_settled", () => controller?.finishTurn(true));
		pi.on("session_shutdown", (_event, ctx) =>
			sessions.run(async () => {
				ctx.ui.setStatus(STATUS_KEY, undefined);
				const current = controller;
				controller = undefined;
				await current?.dispose().catch(() => undefined);
			}),
		);
		pi.registerCommand("speculative-action", {
			description: "Configure speculative action pre-execution",
			handler: (args: string, ctx: ExtensionCommandContext) => runCommand(args, ctx, controller),
		});
	};
}
export default createSpeculativeActionExtension();
async function installController(
	context: ExtensionContext,
	pi: ExtensionAPI,
	dependencies: SpeculativeActionExtensionDependencies,
	providerRequest: AsyncLocalStorage<"drafter">,
) {
	let ui: ExtensionUIContext | undefined;
	let latestContext = context;
	let currentTurnID: string | undefined;
	let unavailableDraftModel: string | undefined;
	const sessionID = context.sessionManager.getSessionId();
	let lastTurnID: string | undefined;
	let turnSequence = 0;
	let turnTools: readonly AgentTool[] = [];
	let actorDispatched: PromiseWithResolvers<void> | undefined;
	const releaseActorDispatched = () => {
		actorDispatched?.resolve();
		actorDispatched = undefined;
	};
	const settingsStore =
		dependencies.createSettingsStore?.(context.cwd) ?? new SpeculativeActionSettingsStore(context.cwd);
	await settingsStore.load(context.isProjectTrusted());
	const initial = settingsStore.effective();
	const configuration = new SpeculativeConfiguration(initial?.config);
	let currentSettings = normalizeSpeculativeActionSettings(initial);
	let currentMetrics: SpeculativeTraceSummary = emptySpeculativeTraceSummary({
		cacheCapacity: currentSettings.resourceCacheMaxEntries,
		cacheByteCapacity: currentSettings.resourceCacheMaxBytes,
	});
	const settings = () => currentSettings;
	const drafterBudget = new DrafterTaskBudget();
	const lifecycle = new RuntimeLifecycleLane();
	type SearchProfile = Awaited<ReturnType<typeof createClosedSearchProfile>>;
	type SearchRoute = { ready: Promise<SearchProfile | undefined>; profile?: SearchProfile };
	let search: SearchRoute | undefined;
	const closedSearchEnabled = () => !lifecycle.sealed && currentSettings.searchExecution !== "native";
	const prepareSearch = (): Promise<SearchProfile | undefined> => {
		if (search) return search.ready;
		const entry: SearchRoute = {
			ready: createClosedSearchProfile(context.cwd).then(
				(profile) => (entry.profile = profile),
				() => undefined,
			),
		};
		search = entry;
		return entry.ready;
	};
	const resetSearch = async () => {
		const previous = search;
		search = undefined;
		await previous?.ready.then((profile) => profile?.dispose());
	};
	let lastActorOrigin: string | undefined;
	// Registry completion takes raw per-API options; Drafter options are simple (reasoning levels) like the Actor's.
	const completeDraft: CreateSpeculativeActionHostOptions["complete"] = (model, llmContext, options) =>
		providerRequest.run("drafter", async () => {
			const pendingDispatch = options?.continuation ? undefined : actorDispatched?.promise;
			if (pendingDispatch) {
				await waitForCompletion(pendingDispatch, options?.signal);
				options?.signal?.throwIfAborted();
			}
			const registry = latestContext.modelRegistry;
			const provider = registry.getProvider(model.provider);
			const auth = await registry.getApiKeyAndHeaders(model);
			if (!provider || !auth.ok)
				throw new Error(auth.ok ? `Unknown provider: ${model.provider}` : auth.error);
			const { onToolCall, continuation, branchCount, branchGroup, branchIndex, ...streamOptions } = options ?? {};
			const effectiveBaseUrl = auth.baseUrl ?? model.baseUrl;
			const effectiveOrigin = originOf(effectiveBaseUrl);
			const currentActor = selfSpeculation.activeActorRequest();
			const currentActorOrigin = currentActor ? originOf(currentActor.baseUrl) : undefined;
			if (currentActorOrigin) lastActorOrigin = currentActorOrigin;
			const activeActor = !continuation ? currentActor : undefined;
			const sameGateway = Boolean(effectiveOrigin && (effectiveOrigin === currentActorOrigin || effectiveOrigin === lastActorOrigin));
			const actorRequestHeader = {
				...(activeActor && currentActorOrigin && currentActorOrigin === effectiveOrigin
					? { [ACTOR_REQUEST_ID_HEADER]: activeActor.requestID }
					: {}),
				...(branchCount !== undefined && sameGateway
					? { [BRANCH_COUNT_HEADER]: String(branchCount) }
					: {}),
				...(branchGroup !== undefined && sameGateway
					? { [BRANCH_GROUP_HEADER]: branchGroup }
					: {}),
				...(branchIndex !== undefined && sameGateway
					? { [BRANCH_INDEX_HEADER]: String(branchIndex) }
					: {}),
			};
			let request: Parameters<NonNullable<SpeculativeActionExtensionDependencies["onDrafterResponse"]>>[2];
			const stream = provider.streamSimple({ ...model, baseUrl: effectiveBaseUrl }, llmContext, {
				...streamOptions,
				apiKey: streamOptions.apiKey ?? auth.apiKey,
				onPayload: dependencies.onDrafterResponse
					? async (payload, model) => {
							const next = await streamOptions.onPayload?.(payload, model);
							try {
								const selected = asRecord(next === undefined ? payload : next);
								request = {
									...(selected?.tool_choice === undefined ? {} : { toolChoice: selected.tool_choice }),
									toolNames: Array.isArray(selected?.tools)
										? selected.tools.flatMap((tool) => {
												const definition = asRecord(tool);
												const name = asRecord(definition?.function)?.name ?? definition?.name;
												return typeof name === "string" ? [name] : [];
											})
										: [],
								};
							} catch {
								/* Diagnostics cannot change the provider payload. */
							}
							return next;
						}
					: streamOptions.onPayload,
				headers: { ...auth.headers, ...actorRequestHeader, ...streamOptions.headers },
				env: { ...auth.env, ...streamOptions.env },
			});
			if (onToolCall) {
				const tracker = new ActorStreamPreviewTracker();
				for await (const update of stream) {
					for (const preview of tracker.observe(update)) {
						try {
							onToolCall({ type: "toolCall", ...preview.call });
						} catch {
							/* Streaming emission cannot abort the underlying drafter completion. */
						}
					}
				}
			}
			const message = await stream.result();
			try {
				dependencies.onDrafterResponse?.(message, streamOptions.sessionId, request);
			} catch {
				/* Reporting cannot change inference. */
			}
			return message;
		});
	const draftModelFor = (actorModel: Model<Api>) => {
		const reference = settings().draftModel;
		const model = reference
			? findExactModelReferenceMatch(reference, latestContext.modelRegistry.getAvailable())
			: actorModel;
		if (!model && reference !== unavailableDraftModel)
			ui?.notify(`Drafter model ${reference} is unavailable; drafting with the active model.`, "warning");
		unavailableDraftModel = model ? undefined : reference;
		return model ?? actorModel;
	};
	const selfSpeculation = new SelfSpeculationCoordinator({
		settings: () => {
			const configured = settings().selfSpeculation;
			return settings().enabled ? configured : { ...configured, enabled: false };
		},
		fetch: dependencies.selfSpeculationFetch,
	});
	const piToolSettings = loadPiToolSettings(context);
	const specdMode = useSpecdBackend(currentSettings);
	const injected = configuration.run(() => dependencies.createExecutionWorlds?.({
		cwd: context.cwd, autoResizeImages: piToolSettings.autoResizeImages, settings,
	}));
	const specdTools = {
		autoResizeImages: piToolSettings.autoResizeImages,
		shellPath: piToolSettings.shellPath,
		commandPrefix: piToolSettings.shellCommandPrefix,
		context: () => latestContext,
	};
	const hash = createHash("sha256").update(context.cwd).digest("hex").slice(0, 16);
	const shell = piToolSettings.shellPath && getShellConfig(piToolSettings.shellPath);
	const specd = specdMode && !injected ? new SpecdWorkspace({
		cwd: context.cwd,
		shell: shell ? [shell.shell, ...shell.args] : undefined,
		eventsFile: path.join(getAgentDir(), "speculative-action", "thinkfs", hash + ".events.jsonl"),
	}) : undefined;
	let storeRoot =
		configuration.current.storage.root ?? path.join(getAgentDir(), "speculative-action", "process-reuse");
	let native:
		| {
				readonly processBackend: LinuxProcessReuseBackend;
				readonly processCoordinator: ProcessExecutionCoordinator;
				readonly workspaceSandbox: WorkspaceSandboxService;
				readonly processWorld: ReturnType<typeof createRestorableProcessExecutionWorld>;
		  }
		| undefined;
	let executionWorlds: readonly AgentExecutionWorld[];
	let primaryExecutionWorldIDs: ReadonlySet<string>;
	if (specdMode) {
		executionWorlds = injected ?? [createSpecdExecutionWorld(specd!, specdTools)];
		primaryExecutionWorldIDs = new Set(executionWorlds.map((world) => world.id));
		void specd?.prepare();
	} else {
		try {
			await mkdir(storeRoot, { recursive: true, mode: 0o700 });
			storeRoot = await realpath(storeRoot);
		} catch {
			/* An unavailable cache cannot prevent the original tools from running. */
		}
		configuration.update({
			...configuration.current,
			storage: { ...configuration.current.storage, root: storeRoot },
		});
		const store = { reservedRoot: true } as const;
		const rawProcessExecutor = adaptProcessToolOperations(
			createControlledBashOperations({
				shellPath: getShellConfig(piToolSettings.shellPath).shell,
			}),
		);
		const processBackend = configuration.run(() => new LinuxProcessReuseBackend({ storeRoot, store }));
		const processCoordinator = new ProcessExecutionCoordinator(
			processBackend.completedReplayExecutor(rawProcessExecutor, {
				sourceRoot: context.cwd,
				invocation: (request) =>
					resolvePiToolInvocation(
						"bash",
						{ command: request.command, timeout: request.timeout },
						{
							cwd: request.cwd,
							shellPath: piToolSettings.shellPath,
							environment: definedProcessEnvironment(request.environment),
						},
					)?.process,
			}),
		);
		const workspaceSandbox = configuration.run(
			() => dependencies.createWorkspaceSandboxService?.() ?? new WorkspaceSandboxService(),
		);
		workspaceSandbox.useContentStore(processBackend.store);
		processBackend.useWorkspaceSandbox(workspaceSandbox);
		const processWorld = configuration.run(() =>
			createRestorableProcessExecutionWorld({
				backend: processBackend,
				workspaceSandbox,
				coordinator: processCoordinator,
				tools: ["bash"],
				storeRoot,
			}),
		);
		const resourceWorld = createResourceSnapshotExecutionWorld(PI_ACTION_SEMANTICS, {
			maxBytes: () => currentSettings.resourceCacheMaxBytes,
			persistentInputs: { store: processBackend.store, internalCache: true },
		});
		const primaryExecutionWorlds = injected ?? [];
		executionWorlds = [
			...new Set([
				...primaryExecutionWorlds,
				processWorld,
				workspaceSandbox.createExecutionWorld(),
				{ ...resourceWorld, storage: processWorld.storage },
			]),
		];
		primaryExecutionWorldIDs = new Set(primaryExecutionWorlds.map((world) => world.id));
		native = { processBackend, processCoordinator, workspaceSandbox, processWorld };
	}
	const speculativeExecutionWorldEnabled = (backend: string): boolean =>
		specdMode
			? currentSettings.executionRouting.primary && (!specd || (currentSettings.enabled && currentSettings.reuseEnabled !== false))
			: primaryExecutionWorldIDs.has(backend)
				? currentSettings.executionRouting.primary
				: currentSettings.executionRouting.nativeFallback;
	const controls = new Set(executionWorlds.flatMap((world) => (world.storage ? [world.storage] : [])));
	const configureExecutionStorage = () => {
		for (const control of controls)
			control.configure({
				maxEntries: currentSettings.executionStoreMaxEntries,
				maxBytes: currentSettings.executionStoreMaxBytes,
			});
	};
	configureExecutionStorage();
	let executionDiagnostics: readonly ExecutionWorldDiagnosticSnapshot[] = [];
	const executionRoutes = (): ExecutionRoutesSnapshot => ({
		worlds: executionDiagnostics.map((world) =>
			specd && world.id === SPECD_WORLD_ID ? { ...world, ...specd.diagnostics() } : world,
		),
		...(native
			? {
					actorProcessReplay: native.processWorld.nativeDiagnostics(
						currentSettings.reuseEnabled && currentSettings.executionRouting.nativeFallback,
					),
				}
			: {}),
		primaryIDs: primaryExecutionWorldIDs,
	});
	const agentTools = new Map(
		[
			...createPiToolDefinitions(context.cwd, {
				read: { autoResizeImages: piToolSettings.autoResizeImages },
				bash: {
					...(native ? { operations: native.processCoordinator.operations } : {}),
					shellPath: piToolSettings.shellPath,
					commandPrefix: piToolSettings.shellCommandPrefix,
				},
			}),
		].map(([name, definition]): [string, AgentTool] => [
			name,
			{
				...definition,
				execute: specd
					? createSpecdActorTool(specd, specdTools, name)
					: (callID, input, signal, onUpdate) =>
							definition.execute(callID, input as never, signal, onUpdate as never, latestContext),
			},
		]),
	);
	const selectTool = (tool: AgentTool) =>
		(isStockSdkTool(tool) && agentTools.get(tool.name)) || sdkCallbackTool(tool);
	const visibleMetrics = (): SpeculativeActionMetrics => ({
		...currentMetrics,
		actorProcessReuse: native ? native.processWorld.actorMetrics() : emptyWorldReuseMetrics(),
		...(specd?.metrics && { specd: specd.metrics }),
		...(specd?.degraded && { degraded: specd.degraded }),
		selfSpeculation: selfSpeculation.snapshot(),
	});
	function renderFooter(): void {
		if (!ui) return;
		const m = visibleMetrics();
		const sp = m.tasks > 0 ? toolSpeedup(m) : null;
		const routes = executionRoutes();
		const ready = routes.worlds.filter((w) => w.state === "ready" || w.observation?.state === "ready").length;
		const backend = m.degraded ? "specd unavailable" : m.specd
			? `specd served ${m.specd.served}, subprocesses ${m.specd.reused}`
			: `worlds ${ready}/${routes.worlds.length}`;
		ui.setStatus(STATUS_KEY, [
			`spec:${settings().enabled ? "on" : "off"}`, sp === null ? "n/a" : `${sp.toFixed(2)}x`,
			`reused ${m.speculativeHits}/${m.actorActions}`, backend,
		].join(" · "));
	}
	const host = (dependencies.createHost ?? createSpeculativeActionHost)(sessionID, {
		cwd: context.cwd,
		configuration,
		getSettings: settings,
		complete: completeDraft,
		drafterBudget,
		draftModel: draftModelFor,
		preflight: ({ toolName }) => latestContext.isProjectTrusted() && pi.getActiveTools().includes(toolName),
		resolveInvocation: async (tool, input, definition) => {
			if (!definition || agentTools.get(tool) !== definition) {
				if (!definition) return;
				const invocation = sdkToolInvocation(definition, latestContext.cwd);
				return specd ? { ...invocation, authoritativeOnly: true } : invocation;
			}
			if (native && closedSearchEnabled() && PI_CLOSED_SEARCH_TOOLS.includes(tool)) {
				const invocation = (await prepareSearch())?.invocations.get(tool);
				if (invocation) return invocation; // Qualification precedes identity binding; never switch an admitted call.
			}
			if (specd) return {
				executor: "specd.pi", identity: { executor: "specd.pi", cwd: context.cwd, version: VERSION },
				semantics: specdSemantics(tool),
			};
			return resolvePiToolInvocation(tool, input, {
				cwd: latestContext.cwd,
				environment: native
					? piShellEnvironment(latestContext)
					: Object.fromEntries(Object.entries(process.env).filter((pair): pair is [string, string] => pair[1] !== undefined)),
				autoResizeImages: piToolSettings.autoResizeImages,
				modelSupportsImages: latestContext.model?.input.includes("image") ?? true,
				shellPath: piToolSettings.shellPath,
				shellCommandPrefix: piToolSettings.shellCommandPrefix,
			});
		},
		executionWorlds,
		...(specdMode ? { exclusiveExecutionWorlds: true } : { provenanceStore: native!.processBackend.store }),
		speculativeExecutionWorldEnabled,
		actorForkPlanSource: selfSpeculation.actorForkPlanSource,
		onEvent: (event) => {
			currentMetrics = reduceSpeculativeTrace(currentMetrics, event);
			renderFooter();
		},
	});
	const disconnectProbe = host.runtime.subscribe({
		turn_started: ({ startInput, decisionSequence }) =>
			selfSpeculation.startTurn(
				startInput.turnID,
				startInput.actorModel,
				startInput.context,
				decisionSequence,
			),
		candidate_materialized: (candidate) => selfSpeculation.addCandidate(candidate),
		actor_materialized: ({ action }) => selfSpeculation.observeActorAction(action),
		actor_settled: ({ settlement }) => selfSpeculation.observeActorSettlement(settlement),
	});
	const refreshExecutionDiagnostics = (refresh = false): Promise<void> =>
		lifecycle.admit(async () => {
			if (refresh && native) await resetSearch();
			if (native && currentSettings.enabled && currentSettings.executionRouting.nativeFallback) {
				native.processBackend.prewarm();
				native.workspaceSandbox.prewarm(context.cwd);
			}
			if (currentSettings.enabled && currentSettings.selfSpeculation.enabled) selfSpeculation.prewarm();
			const preparations = [
				native && closedSearchEnabled() ? prepareSearch() : undefined,
				Promise.resolve().then(() => host.executionWorldDiagnostics(refresh)),
			] as const;
			// A failed provider cannot detach preparation from refresh or shutdown ownership.
			const [, diagnostics] = await Promise.all(preparations).finally(() => Promise.allSettled(preparations));
			executionDiagnostics = diagnostics;
			if (native && currentSettings.enabled && currentSettings.executionRouting.nativeFallback) host.prewarm?.();
			await recoverSpeculation(() => host.runtime.settingsChanged());
			renderFooter();
		});
	const controller = {
		settings,
		editableSettings: () => normalizeSpeculativeActionSettings(settingsStore.editable()),
		refreshExecutionDiagnostics,
		executionRoutes,
		manageSpecd: (action: "setup" | "restart") => lifecycle.serialize(async () => {
			if (!specd) throw new Error(specdMode
				? "This session uses a custom execution backend."
				: "specd backend is not enabled for this session (set executionBackend: \"specd\" or PI_SPEC_BACKEND=specd).");
			await specd.prepare();
			try {
				if (action === "restart") {
					await specd.reconnect(() => restartManagedSpecd());
					if (specd.degraded) throw new Error(specd.degraded);
					return "Managed specd restarted and workspace reconnected.";
				}
				const pkg = await ensureSpecdPackage();
				if (specd.degraded) await specd.reconnect();
				await specd.refreshPackage(pkg);
				const observer = pkg.observer ? "Observer ready." : pkg.observerCandidate
					? `To enable the read-set observer, run: ${observerSetupCommand(pkg.observerCandidate)}\nThen use /speculative-action restart.`
					: "Observer not installed.";
				return [
					`specd ${pkg.manifest?.version ?? pkg.binary} ${specd.degraded ? "unavailable (" + specd.degraded + ")" : "ready"}.`,
					`Config: ${pkg.config ?? "daemon defaults"}`, observer,
				].join("\n");
			} finally {
				await refreshExecutionDiagnostics(true);
			}
		}),
		maintainExecutionStorage: async (operation: "gc" | "clear") => {
			if (!controls.size) return { text: "Storage is managed by the execution backend.", failed: false };
			let entries = 0;
			let artifacts = 0;
			let failed = 0;
			for (const control of controls) {
				try {
					const result = await control.maintain(operation);
					entries += result.removedEntries;
					artifacts += result.removedArtifacts;
				} catch {
					failed++;
				}
			}
			await recoverSpeculation(() => refreshExecutionDiagnostics(true));
			return {
				text: `Reusable command history ${operation === "gc" ? "reclaimed" : "cleared"}: ${entries} entries, ${artifacts} artifacts${failed ? `; ${failed} execution worlds failed` : ""}.`,
				failed: failed > 0,
			};
		},
		setSettings: async (value: SpeculativeActionPackageSettings | undefined) => {
			const previous = currentSettings;
			if (value)
				settingsStore.setEffective(
					value,
					normalizeSpeculativeActionSettings(
						settingsStore.scope === "project" ? settingsStore.editable("global") : undefined,
					),
				);
			else settingsStore.clear();
			const effective = settingsStore.effective();
			const updatedConfig = effective?.config;
			configuration.update(native ? { ...updatedConfig, storage: { ...updatedConfig?.storage, root: storeRoot } } : (updatedConfig ?? {}));
			currentSettings = normalizeSpeculativeActionSettings(effective);
			configureExecutionStorage();
			if (!currentSettings.enabled || !currentSettings.selfSpeculation.enabled) selfSpeculation.reset();
			await recoverSpeculation(() =>
				refreshExecutionDiagnostics(
					previous.searchExecution !== currentSettings.searchExecution ||
						!isDeepStrictEqual(previous.executionRouting, currentSettings.executionRouting) ||
						!isDeepStrictEqual(previous.config, currentSettings.config),
				),
			);
			await settingsStore.flush(); // Applied for this session either way; callers report whether it was saved.
		},
		startTurn: async (messages: AgentMessage[], nextContext: ExtensionContext) => {
			latestContext = nextContext;
			const model = nextContext.model;
			const turn = currentSdkTurn(nextContext);
			if (!model || !turn) return;
			try {
				if (currentTurnID) await host.finishTurn(currentTurnID);
				const turnID = (currentTurnID = `turn_${++turnSequence}`);
				const tools = (turnTools = turn.tools.map(selectTool));
				turn.execute = (tool, args) => {
					const [callID, input, signal] = args;
					const selected = selectTool(tool);
					return host.execute(
						{
							turnID,
							id: callID,
							tool: tool.name,
							args: input,
							tools: tools.map((current) => (current.name === tool.name ? selected : current)),
						},
						signal,
						async (operation) => {
							const invoke = async () => {
								if (!operation.invocation?.authoritative) return selected.execute(...args);
								const settlement = await operation.invocation.authoritative({
									callID, args: operation.input, signal: signal ?? new AbortController().signal,
								});
								return settlement.result;
							};
							return specd && !isStockSdkTool(selected) ? specd.callback(invoke) : invoke();
						},
					);
				};
				const actorContext = {
					systemPrompt: nextContext.getSystemPrompt(),
					messages: convertToLlm(messages),
					tools: [...turnTools],
				};
				releaseActorDispatched();
				actorDispatched = Promise.withResolvers<void>();
				await host.startTurn(
					{
						turnID: currentTurnID,
						actorModel: model,
						context: actorContext,
						actorOptions: nextContext.signal ? { signal: nextContext.signal } : undefined,
						tools: turnTools,
					},
					nextContext.signal,
				);
				if (native && currentSettings.enabled && currentSettings.executionRouting.nativeFallback) {
					const prewarmCwd = nextContext.cwd;
					setImmediate(() => {
						if (lifecycle.sealed) return;
						native.processBackend.prewarm();
						native.workspaceSandbox.prewarm(prewarmCwd);
					});
				}
			} catch {
				releaseActorDispatched();
				// Speculation is optional; the actor request remains authoritative.
			}
		},
		previewActorCall: (
			tool: string,
			callID: string,
			input: unknown,
			signal?: AbortSignal,
		) => {
			const turnID = currentTurnID;
			if (!turnID || signal?.aborted) return;
			void recoverSpeculation(() =>
				host.previewActorCall({ turnID, id: callID, tool, args: input, tools: turnTools }, signal),
			);
		},
		decorateActorPayload: (payload: unknown) => {
			const decorated = selfSpeculation.decorateActorPayload(payload);
			const pendingDispatch = actorDispatched;
			if (pendingDispatch)
				setImmediate(() => {
					if (actorDispatched === pendingDispatch) releaseActorDispatched();
				});
			return decorated;
		},
		observeActorOutput: (event: Parameters<SelfSpeculationCoordinator["observeActorOutput"]>[0]) => {
			releaseActorDispatched();
			selfSpeculation.observeActorOutput(event);
		},
		finishActorOutput: (toolCalls?: readonly { readonly tool: string; readonly args: unknown }[]) => {
			releaseActorDispatched();
			selfSpeculation.finishActorOutput();
			const turnID = currentTurnID;
			const reconcile = host.reconcileActorOutput;
			if (turnID && toolCalls !== undefined && reconcile)
				return recoverSpeculation(() => reconcile(turnID, toolCalls, turnTools)).then(() => undefined);
		},
		finishTurn: async (terminal = false) => {
			releaseActorDispatched();
			const turnID = currentTurnID ?? (terminal ? lastTurnID : undefined);
			if (!turnID) return;
			if (currentTurnID) {
				currentTurnID = undefined;
				lastTurnID = turnID;
			}
			await recoverSpeculation(() => host.finishTurn(turnID, terminal));
			if (terminal && specd) {
				try {
					const { lost } = await specd.flush();
					if (lost) ui?.notify(lost, "warning");
				} catch (error) {
					ui?.notify(`specd could not publish the workspace. ${errorMessage(error)}`, "error");
				}
				await specd.statistics();
				specd.event("task", { metrics: currentMetrics, stats: specd.stats, specd: specd.metrics, degraded: specd.degraded });
				renderFooter();
			}
			if (terminal) selfSpeculation.reset();
			else selfSpeculation.endTurn();
			if (terminal) lastTurnID = undefined;
		},
		statusText: () => {
			const s = settings();
			const m = visibleMetrics();
			const sp = m.tasks > 0 ? toolSpeedup(m) : null;
			const ss = selfSpeculation.snapshot();
			return [
				`spec=${s.enabled ? "on" : "off"} reuse=${s.reuseEnabled ? "on" : "off"} drafter=${s.drafterEnabled ? "on" : "off"} pattern=${s.patternAware.enabled ? "on" : "off"} selfSpec=${s.selfSpeculation.enabled ? "on" : "off"}`,
				`reused=${m.speculativeHits}/${m.actorActions} (${m.exactReuseHits} exact, ${m.inputReuseHits} inputs) speedup=${sp === null ? "n/a" : `${sp.toFixed(2)}x`} hidden=${Math.round(m.hiddenComputeMs)}ms/${Math.round(m.toolComputeMs ?? 0)}ms`,
				`drafter=${host.drafterBudgetSnapshot().budget.requests} reqs selfSpec=${ss.forkCompletions}/${ss.forkRequests} forks D3=${ss.verifiedAcceptedDraftTokens}/${ss.verifiedDraftTokens}`,
				...executionRoutes().worlds.map((w) => `${w.id}: ${w.state} (${w.detail})`),
			].join("\n");
		},
		dispose: () => {
			releaseActorDispatched();
			sdk.dispose();
			ui?.setStatus(STATUS_KEY, undefined);
			ui = undefined;
			return lifecycle.dispose(async () => {
				if (executionDiagnostics.some((world) => world.state === "registered")) {
					const updated = await recoverSpeculation(() => host.executionWorldDiagnostics(false));
					if (updated) executionDiagnostics = updated;
				}
				const routes = native ? executionRoutes() : undefined;
				return Promise.resolve()
					.then(() => settingsStore.flush())
					.finally(() => host.dispose())
					.finally(disconnectProbe)
					.finally(() => native?.workspaceSandbox.dispose())
					.finally(() => specd?.close())
					.finally(() => selfSpeculation.dispose())
					.finally(resetSearch)
					.finally(() => {
						try {
							dependencies.onMetrics?.(visibleMetrics(), routes ?? executionRoutes());
						} catch {
							/* Reporting cannot change cleanup. */
						}
					});
			});
		},
	} as const;
	const sdk = attachSdkTools(context, [...agentTools.values()], () => pi.getActiveTools());
	await recoverSpeculation(() => refreshExecutionDiagnostics());
	ui = context.ui;
	renderFooter();
	return configuration.bind(controller);
}
function useSpecdBackend(settings: EffectiveSpeculativeActionSettings): boolean {
	const envBackend = process.env.PI_SPEC_BACKEND;
	if (envBackend === "native") return false;
	if (envBackend === "specd") return true;
	const configured = "executionBackend" in settings ? settings.executionBackend : undefined;
	if (configured === "native") return false;
	if (configured === "specd") return true;
	return Boolean(process.env.PI_SPEC_SPECD);
}
function piShellEnvironment(context: ExtensionContext): Readonly<Record<string, string>> {
	const environment: NodeJS.ProcessEnv = { ...process.env };
	const pathKey = Object.keys(environment).find((key) => key.toLowerCase() === "path") ?? "PATH";
	const binDirectory = path.join(getAgentDir(), "bin");
	const currentPath = environment[pathKey] ?? "";
	if (!currentPath.split(path.delimiter).includes(binDirectory)) {
		environment[pathKey] = [binDirectory, currentPath].filter(Boolean).join(path.delimiter);
	}
	delete environment.PI_SESSION_ID;
	delete environment.PI_SESSION_FILE;
	delete environment.PI_PROVIDER;
	delete environment.PI_MODEL;
	delete environment.PI_REASONING_LEVEL;
	environment.PI_SESSION_ID = context.sessionManager.getSessionId();
	const sessionFile = context.sessionManager.getSessionFile();
	if (sessionFile) environment.PI_SESSION_FILE = sessionFile;
	if (context.model) {
		environment.PI_PROVIDER = context.model.provider;
		environment.PI_MODEL = context.model.id;
	}
	if (context.thinkingLevel) environment.PI_REASONING_LEVEL = context.thinkingLevel;
	return definedProcessEnvironment(environment);
}
async function recoverSpeculation<T>(operation: () => Promise<T>): Promise<T | undefined> {
	try {
		return await operation();
	} catch {
		return undefined;
	}
}
function loadPiToolSettings(context: ExtensionContext) {
	const settings = SettingsManager.create(context.cwd, getAgentDir(), {
		projectTrusted: context.isProjectTrusted(),
	});
	return {
		shellPath: settings.getShellPath(),
		shellCommandPrefix: settings.getShellCommandPrefix(),
		autoResizeImages: settings.getImageAutoResize(),
	};
}
async function runCommand(args: string, ctx: ExtensionContext, controller: SpeculativeActionController | undefined): Promise<void> {
	if (!controller) return void ctx.ui.notify("Speculative action runtime is unavailable.", "error");
	const cmd = args.trim().toLowerCase();
	if (cmd === "on" || cmd === "off") {
		const saved = await controller.setSettings({ ...controller.editableSettings(), enabled: cmd === "on" }).then(() => "", (e: unknown) => ` (not saved: ${errorMessage(e)})`);
		const s = controller.settings();
		ctx.ui.notify(`Speculation ${s.enabled ? "on" : "off"}, reuse ${s.reuseEnabled ? "on" : "off"}${saved}.`, saved ? "warning" : "info");
	} else if (cmd === "reset") {
		await controller.setSettings(undefined);
		ctx.ui.notify("Speculative action settings reset.", "info");
	} else if (cmd === "status" || !cmd) {
		await recoverSpeculation(() => controller.refreshExecutionDiagnostics(true));
		ctx.ui.notify(controller.statusText(), "info");
	} else if (cmd === "setup" || cmd === "restart") {
		try { ctx.ui.notify(await controller.manageSpecd(cmd), "info"); }
		catch (error) { ctx.ui.notify(`specd ${cmd} failed. ${errorMessage(error)}`, "error"); }
	} else if (cmd === "gc" || cmd === "clear") {
		const report = await recoverSpeculation(() => controller.maintainExecutionStorage(cmd));
		ctx.ui.notify(report?.text ?? "Maintenance failed.", report && !report.failed ? "info" : "warning");
	} else {
		ctx.ui.notify("Usage: /speculative-action [on|off|status|setup|restart|reset|gc|clear]", "warning");
	}
}
function findExactModelReferenceMatch(reference: string, models: readonly Model<Api>[]): Model<Api> | undefined {
	const normalized = reference.trim().toLowerCase();
	if (!normalized) return undefined;
	const canonical = models.filter((m) => `${m.provider}/${m.id}`.toLowerCase() === normalized);
	if (canonical.length === 1) return canonical[0];
	if (canonical.length > 1 || normalized.includes("/")) return undefined;
	const byID = models.filter((m) => m.id.toLowerCase() === normalized);
	return byID.length === 1 ? byID[0] : undefined;
}

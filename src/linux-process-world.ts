import { getShellConfig, type BashOperations } from "@earendil-works/pi-coding-agent";
import { AsyncLocalStorage } from "node:async_hooks";
import path from "node:path";
import type { ActionKey } from "./action-semantics.ts";
import type { SpeculativeAgentExecutionWorld } from "./agent-execution-world.ts";
import { projectProcessEnvironment, speculativeConfig } from "./config-schema.ts";
import type { ExecutionScope, ToolInvocation, ToolSettlement, WorldCheckpoint } from "./execution-world.ts";
import {
	currentExecutionScope,
	registerExecutionWorld,
	snapshotExecutionScope,
	toolErrorSettlement,
	UNRESTRICTED_PROCESS_EFFECTS,
} from "./execution-world.ts";
import type { LinuxProcessBackendOptions, ProcessDelivery } from "./linux-process-backend.ts";
import { LinuxProcessReuseBackend } from "./linux-process-backend.ts";
import { isRecord } from "./primitives.ts";
import { spawnControlled } from "./process-startup.mjs";
import { controlledRuntimeEnvironment } from "./subcompute.ts";
import { LeaseScope } from "./runtime-lifecycle.ts";
import type { WorkspaceExecutionSnapshot, WorkspaceSandboxOptions } from "./workspace-sandbox.ts";
import { WorkspaceSandboxService } from "./workspace-sandbox.ts";
let cachedProcessHelpers: Promise<[any, any]> | undefined;
const loadProcessHelpers = () =>
	(cachedProcessHelpers ??= Promise.all([
		import(new URL("./utils/shell.js", import.meta.resolve("@earendil-works/pi-coding-agent")).href),
		import(new URL("./utils/child-process.js", import.meta.resolve("@earendil-works/pi-coding-agent")).href),
	]));
/** Public BashOperations outlet with explicit process interception. */
export function createControlledBashOperations(options: { readonly shellPath?: string } = {}): BashOperations {
	return {
		exec: async (command, cwd, { onData, signal, timeout, env }) => {
			signal?.throwIfAborted();
			if (timeout !== undefined && (!Number.isFinite(timeout) || timeout <= 0 || timeout * 1000 > 0x7fffffff))
				throw new Error("Invalid timeout");
			const shell = getShellConfig(options.shellPath);
			const [shellHelpers, childHelpers] = await loadProcessHelpers();
			const fromStdin = shell.commandTransport === "stdin";
			const environment = env ?? shellHelpers.getShellEnv();
			const transport = await controlledRuntimeEnvironment(environment);
			const child = spawnControlled(shell.shell, fromStdin ? shell.args : [...shell.args, command], {
				cwd,
				detached: process.platform !== "win32",
				env: {
					...(speculativeConfig().processReuse.environmentMode === "isolated"
						? projectProcessEnvironment(environment)
						: environment),
					...transport,
				},
				stdio: [fromStdin ? "pipe" : "ignore", "pipe", "pipe"],
				windowsHide: true,
			});
			const completion: Promise<number | null> = childHelpers.waitForChildProcess(child);
			if (fromStdin) {
				child.stdin?.on("error", () => {});
				child.stdin?.end(command);
			}
			child.stdout?.on("data", onData);
			child.stderr?.on("data", onData);
			if (child.pid) shellHelpers.trackDetachedChildPid(child.pid);
			const abort = () => { if (child.pid) shellHelpers.killProcessTree(child.pid); };
			let timedOut = false;
			const timer = timeout === undefined ? undefined : setTimeout(() => { timedOut = true; abort(); }, timeout * 1000);
			signal?.addEventListener("abort", abort, { once: true });
			if (signal?.aborted) abort();
			try {
				const exitCode = await completion;
				signal?.throwIfAborted();
				if (timedOut) throw new Error(`timeout:${timeout}`);
				return { exitCode };
			} finally {
				clearTimeout(timer);
				signal?.removeEventListener("abort", abort);
				if (child.pid) shellHelpers.untrackDetachedChildPid(child.pid);
			}
		},
	};
}
export interface ProcessExecutionRequest {
	readonly command: string;
	readonly cwd: string;
	readonly environment: Readonly<Record<string, string | undefined>>;
	readonly timeout?: number;
	readonly signal?: AbortSignal;
	readonly scope?: ExecutionScope;
	readonly onData: (data: Buffer) => void;
}
export type ProcessExecutionResult = Awaited<ReturnType<BashOperations["exec"]>>;
export interface ProcessExecutor {
	readonly execute: (request: ProcessExecutionRequest) => Promise<ProcessExecutionResult>;
}
export type ProcessRouteState = "disabled" | "idle" | "probing" | "ready" | "unavailable";
export interface ProcessRouteSnapshot {
	readonly state: ProcessRouteState;
	readonly detail: string;
}
export type ProcessToolOperations = BashOperations;
/** One process outlet; execution worlds replace only its dynamic async scope. */
export class ProcessExecutionCoordinator implements ProcessExecutor {
	private readonly scope = new AsyncLocalStorage<ProcessExecutor | undefined>();
	private readonly host: ProcessExecutor;
	readonly operations: ProcessToolOperations;
	constructor(host: ProcessExecutor) {
		this.host = host;
		this.operations = Object.freeze({
			exec: (command: string, cwd: string, options: Parameters<ProcessToolOperations["exec"]>[2]) =>
				this.execute({
					command,
					cwd,
					environment: options.env ?? process.env,
					onData: options.onData,
					...(options.signal ? { signal: options.signal } : {}),
					...(options.timeout !== undefined ? { timeout: options.timeout } : {}),
				}),
		});
	}
	async execute(request: ProcessExecutionRequest): Promise<ProcessExecutionResult> {
		if (speculativeConfig().processReuse.environmentMode === "isolated")
			request = {
				...request,
				environment: projectProcessEnvironment(definedProcessEnvironment(request.environment)),
			};
		request = { ...request, environment: { ...request.environment, ...await controlledRuntimeEnvironment(request.environment) } };
		const scope = snapshotExecutionScope(currentExecutionScope() ?? request.scope);
		if (scope) request = { ...request, scope };
		return (this.scope.getStore() ?? this.host).execute(request);
	}
	/** Bind an executor to exactly one tool execution and every async child it creates. */
	runWith<Value>(executor: ProcessExecutor, operation: () => Promise<Value>): Promise<Value> {
		return this.scope.run(executor, operation);
	}
}
export function adaptProcessToolOperations(operations: ProcessToolOperations): ProcessExecutor {
	return {
		execute: ({ command, cwd, onData, signal, timeout, environment }) =>
			operations.exec(command, cwd, { onData, signal, timeout, env: definedProcessEnvironment(environment) }),
	};
}
export function definedProcessEnvironment(environment: Readonly<Record<string, string | undefined>>): Record<string, string> {
	return Object.fromEntries(Object.entries(environment).filter((entry): entry is [string, string] => entry[1] !== undefined));
}
type HostProcessWorldOptions = Pick<
	LinuxProcessExecutionWorldOptions,
	| "coordinator"
	| "backend"
	| "workspaceSandbox"
	| "tools"
	| "storeRoot"
	| "store"
	| "heldExecBinary"
	| "deniedPaths"
	| "driver"
	| "overlayfsBinary"
	| "fusermountBinary"
	| "thinkfsBinary"
	| "thinkfsStoreDir"
>;
/** Public Host route for finished, validated branches; it cannot observe or restore Actor processes. */
export const createCompletedProcessExecutionWorld = (options: HostProcessWorldOptions): SpeculativeAgentExecutionWorld =>
	createLinuxProcessExecutionWorld({ ...options, completedOnly: true });
/** Native operations are admitted only through owned bindings and revalidated effects, inputs and handles. */
export const createRestorableProcessExecutionWorld = (options: HostProcessWorldOptions) =>
	createLinuxProcessExecutionWorld({ ...options, completedOnly: false });
export interface LinuxProcessExecutionWorldOptions
	extends LinuxProcessBackendOptions, WorkspaceSandboxOptions {
	readonly coordinator: ProcessExecutionCoordinator;
	readonly completedOnly?: boolean;
	/** Tools whose complete process outlet is bound by this host, not all process-shaped effect contracts. */
	readonly tools: readonly string[];
	readonly backend?: LinuxProcessReuseBackend;
	/** Shared explicitly with sibling execution worlds when they belong to one host lifecycle. */
	readonly workspaceSandbox?: WorkspaceSandboxService;
}
/** Generic process world; eligibility follows action semantics and a structured process invocation. */
export function createLinuxProcessExecutionWorld(options: LinuxProcessExecutionWorldOptions) {
	options = Object.freeze({
		...options,
		tools: Object.freeze([...options.tools]),
		deniedPaths: options.deniedPaths && Object.freeze([...options.deniedPaths]),
	});
	const {
		coordinator,
		backend: suppliedBackend,
		workspaceSandbox: suppliedWorkspace,
		...configuration
	} = options;
	const backend = suppliedBackend ?? new LinuxProcessReuseBackend(configuration);
	const workspaceSandbox = suppliedWorkspace ?? new WorkspaceSandboxService();
	const ownsWorkspaceSandbox = suppliedWorkspace === undefined;
	workspaceSandbox.useContentStore(backend.store);
	backend.useWorkspaceSandbox(workspaceSandbox);
	const { driver, overlayfsBinary, fusermountBinary, thinkfsBinary, thinkfsStoreDir } = options;
	// Processes observe their inputs' times and inodes: an overlay over the workspace itself shows the Actor's own.
	const workspaceOptions = {
		driver,
		overlayfsBinary,
		fusermountBinary,
		thinkfsBinary,
		thinkfsStoreDir,
		liveLower: true,
	};
	const qualifiedDrivers = new Map<string, Awaited<ReturnType<WorkspaceSandboxService["qualify"]>>>();
	let backendChecked = false;
	const qualify = async (sourceRoot: string) => {
		const root = path.resolve(sourceRoot);
		const selected = await workspaceSandbox.qualify(workspaceOptions);
		qualifiedDrivers.set(root, selected);
		return selected;
	};
	const sealBranch = (
		sourceRoot: string, action: ActionKey, parentCheckpoint: WorldCheckpoint | undefined,
		snapshot: WorkspaceExecutionSnapshot, session: ProcessDelivery, adoptable: boolean,
	) => {
		const valid = !session.unadoptable?.();
		const branch = workspaceSandbox.branch(
			{
				cwd: sourceRoot, action, parentCheckpoint,
				validate: () => session.validate(),
				verifyUnderLocks: session.verifyContinuity ? () => session.verifyContinuity!() : undefined,
			},
			adoptable && valid ? { ...snapshot, commitBase: "live" } : snapshot,
		);
		const deliver = (commit: () => Promise<ToolSettlement>) => () => session.lease.claimCommit(commit);
		const dispose = branch.dispose?.bind(branch);
		const executionMetrics = {
			...branch.executionMetrics,
			get reuse() { return session.metrics(); },
		};
		return Object.assign(branch, {
			executionMetrics,
			effectFree: branch.effectFree === true && valid,
			capturedBytes: branch.capturedBytes + (session.evidenceBytes?.() ?? 0),
			computationDependencies: session.computationDependencies(),
			commit: deliver(branch.commit.bind(branch)),
			...(branch.commitValidated ? { commitValidated: deliver(branch.commitValidated.bind(branch)) } : {}),
			dispose: async () => {
				try {
					await dispose?.();
				} finally {
					await session.dispose?.();
				}
			},
		});
	};
	return registerExecutionWorld(
		{
			id: options.completedOnly ? "linux_completed_process" : "linux_process_reuse",
			scope: "runtime",
			isolation: "runtime_sandbox",
			storage: backend.storage,
			nativeDiagnostics: (enabled?: boolean) => backend.nativeDiagnostics(enabled),
			actorMetrics: () => backend.actorMetrics(),
			observeOperations: options.completedOnly
				? undefined
				: ({ action, scope, inputs, cwd, signal, enabled, reuseEnabled, lease }, execute, observe) =>
						backend.observeBindings(
							scope,
							() =>
								enabled &&
								cwd &&
								!(
									action &&
									options.tools.includes(action.tool) &&
									speculativeConfig().processReuse.actorObservationMode === "provenance"
								)
									? backend.observeNative(cwd, scope, signal, execute)
									: execute(),
							observe,
							inputs, reuseEnabled, lease,
						),
			speculation: {
				reserveOnMiss: true,
				separateAuthoritative: (request) => {
					const cwd = processInvocation(request.action?.executionContext ?? request.executionContext)?.cwd;
					return Boolean(cwd && qualifiedDrivers.get(path.resolve(cwd))?.driver === "thinkfs");
				},
				tools: options.completedOnly ? options.tools : undefined,
				capabilities: UNRESTRICTED_PROCESS_EFFECTS.capabilities,
				acceptsCheckpoint: (checkpoint, cwd) => workspaceSandbox.acceptsCheckpoint(checkpoint, cwd),
				adoptable: () => backend.canAdoptProcess(),
				fingerprint: async (request) => {
					backendChecked = true;
					const { action } = request;
					const tool = action?.tool ?? request.tool;
					const invocation = action && processInvocation(action.executionContext);
					const cwd = invocation?.cwd;
					if (action && !invocation)
						throw new Error("execution action has no process invocation");
					if (tool && !options.tools.includes(tool))
						throw new Error("Complete host process outlet is not bound");
					const [processFingerprint, workspaceFingerprint] = await Promise.all([
						backend.fingerprint(),
						cwd
							? qualify(cwd).then((selected) => selected.fingerprint)
							: workspaceSandbox.fingerprint(workspaceOptions),
					]);
					return `${processFingerprint}:${workspaceFingerprint}`;
				},
				diagnostics: async ({ cwd, refresh }) => {
					if (!refresh && !backendChecked)
						return {
							state: "registered" as const,
							detail: "Checked on first process fork",
						};
					backendChecked = true;
					const [status, store] = await Promise.all([
						backend.check(refresh, cwd),
						backend.store.stats(refresh),
					]);
					const storage = {
						entries: store.certificates,
						maxEntries: backend.store.limits.maxCertificates,
						bytes: store.totalBytes,
						maxBytes: backend.store.limits.maxBytes,
						orphanArtifacts: store.orphanArtifacts,
						overBudget: store.overBudget,
					};
					if (status.state !== "ready")
						return {
							state: "unavailable" as const,
							detail: status.detail,
							storage,
						};
					const selected = qualifiedDrivers.get(path.resolve(cwd));
					return {
						state: "ready" as const,
						detail: selected
							? `${status.detail}; ${selected.driver} workspace driver selected`
							: `${status.detail}; workspace route not prepared yet`,
						storage,
					};
				},
				prepare: async ({ cwd, signal }) => {
					backendChecked = true;
					const status = await backend.check(false, cwd);
					if (status.state !== "ready") throw new Error(status.detail);
					backend.prewarm();
					const selected = await workspaceSandbox.prepareRoute(cwd, { ...workspaceOptions, signal });
					qualifiedDrivers.set(path.resolve(cwd), selected);
				},
				refresh: (cwd, writtenPaths) => {
					if (writtenPaths?.length) {
						workspaceSandbox.recordKnownWrites(cwd, writtenPaths);
						backend.notifyWorkspaceWrites(cwd);
					} else {
						workspaceSandbox.prewarm(cwd);
					}
				},
				execute: async (context) => {
					const invocation = processInvocation(context.action.executionContext);
					if (!invocation) throw new Error("execution action has no process invocation");
					const sourceRoot = path.resolve(context.cwd);
					const selected = qualifiedDrivers.get(sourceRoot) ?? await workspaceSandbox.qualify(workspaceOptions);
					const parent = workspaceSandbox.checkpoint(context.parentCheckpoint, sourceRoot);
					await using version = parent && new LeaseScope();
					version?.defer(parent?.retain());
					const inherited = parent && workspaceSandbox.inMemoryAncestorOverlay(parent);
					let materialize = !!parent && !inherited;
					const repeat = new Error("multiple process launches require a shared workspace");
					for (;;) {
						const adoptable = backend.canAdoptProcess();
						const onUnadoptable: typeof context.onUnadoptable = options.completedOnly
							? (reason, state) => context.onUnadoptable?.(reason, { transient: state?.transient })
							: context.onUnadoptable;
						const input = { ...context, sourceRoot, adoptable, invocation, scope: context.executionScope, onUnadoptable };
						let admission: ProcessDelivery | undefined;
						try {
							const snapshot = await backend.withProducer(async (): Promise<WorkspaceExecutionSnapshot> => {
								const first = Promise.withResolvers<ProcessExecutionRequest>();
								const outlet = Promise.withResolvers<ProcessExecutor>();
								let launches = 0;
								let exitCode: number | null | undefined;
								const tool = (async (): Promise<ToolSettlement> => {
									try {
										const result = await coordinator.runWith({
											execute: async (request) => {
												launches++;
												first.resolve(request);
												return ({ exitCode } = await (await outlet.promise).execute(request));
											},
										}, () => context.tool.execute(context.callID, context.args as never, context.signal));
										return { result, isError: false };
									} catch (error) {
										if (launches !== 1 || typeof exitCode !== "number" || exitCode === 0) throw error;
										return { ...toolErrorSettlement(error), exitCode };
									}
								})();
								const request = await Promise.race([first.promise, tool.then(() => {
									throw new Error("process-backed tool bypassed the process execution outlet");
								})]);
								let prepared: Extract<Awaited<ReturnType<typeof backend.prepareProcess>>, { kind: "work" }> | undefined;
								let inputs: ReturnType<typeof backend.fileInputs>;
								try {
									if (!materialize) {
										const ready = await backend.prepareProcess(input, request, inherited);
										if (ready?.kind === "hit") {
											if (context.lease && !context.lease.claimLaunch("speculative"))
												throw context.lease.speculativeSignal.reason;
											admission = ready.admission;
											outlet.resolve({ execute: async (current) => {
												if (current !== request || launches !== 1) throw repeat;
												for (const event of ready.output) current.onData(event.data);
												return { exitCode: ready.exit.kind === "code" ? ready.exit.code : null };
											} });
											const output = await tool;
											if (launches > 1) throw repeat;
											context.signal.throwIfAborted();
											return { output, changes: ready.changes, executionMetrics: { reuse: admission.metrics() } };
										}
										prepared = ready;
									}
									if (!prepared) await context.acquireExecution?.();
									inputs = backend.fileInputs(sourceRoot, context.signal, context.inputs);
									const work = prepared;
									return await workspaceSandbox.capture({
										...workspaceOptions, inputs, tracksChanges: true,
										cwd: sourceRoot, driver: selected.driver, signal: context.signal,
										executionMetrics: () => ({ reuse: admission?.metrics() }),
										validate: () => admission!.validate(),
										execute: async (workspace) => {
											const baselineId = workspace.baselineId;
											const session = await backend.open({
												...input, inputs, workspace,
												takeInputs: () => {
													const owned = inputs;
													inputs = undefined;
													return owned;
												},
												onStaleMetadata:
													baselineId !== undefined
														? (target) => {
																const rel = path.relative(sourceRoot, path.resolve(target));
																if (rel && !rel.startsWith("..") && !path.isAbsolute(rel))
																	workspaceSandbox.refreshSourceMetadataProjection(sourceRoot, rel, baselineId);
															}
														: undefined,
											}, work);
											admission = session.delivery;
											try {
												outlet.resolve(session.executor);
												const output = await tool;
												return { output, changes: await session.seal() };
											} finally {
												await session.close();
											}
										},
									}, parent);
								} catch (error) {
									outlet.reject(error);
									await tool.catch(() => undefined);
									throw error;
								} finally {
									prepared?.release();
									await inputs?.[Symbol.asyncDispose]();
								}
							});
							return sealBranch(sourceRoot, context.action, context.parentCheckpoint, snapshot, admission!, adoptable);
						} catch (error) {
							await (admission as ProcessDelivery | undefined)?.dispose?.();
							context.signal.throwIfAborted();
							materialize = true;
							if (error === repeat) continue;
							throw error;
						}
					}
				},
			},
			dispose: async () => {
				qualifiedDrivers.clear();
				try {
					await backend.dispose();
				} finally {
					if (ownsWorkspaceSandbox) await workspaceSandbox.dispose();
				}
			},
		} satisfies SpeculativeAgentExecutionWorld & {
			nativeDiagnostics: (enabled?: boolean) => ReturnType<LinuxProcessReuseBackend["nativeDiagnostics"]>;
			actorMetrics: () => ReturnType<LinuxProcessReuseBackend["actorMetrics"]>;
		},
		{
			operations: options.completedOnly ? ["speculation"] : ["speculation", "observeOperations"],
			verify: async ({ cwd, refresh }) => {
				backendChecked = true;
				const status = await backend.check(refresh, cwd);
				if (status.state !== "ready") throw new Error(status.detail);
				return {
					fingerprint: status.fingerprint!,
					externalEffects: "excluded",
				};
			},
		},
	);
}
function processInvocation(value: unknown): ToolInvocation["process"] | undefined {
	if (!isRecord(value)) return undefined;
	const processValue = value.process as ToolInvocation["process"];
	if (
		!processValue ||
		typeof processValue.command !== "string" ||
		typeof processValue.cwd !== "string" ||
		typeof processValue.shell !== "string" ||
		!Array.isArray(processValue.shellArgs) ||
		(processValue.commandTransport !== "argv" && processValue.commandTransport !== "stdin")
	) {
		return undefined;
	}
	return processValue;
}

import { AsyncLocalStorage } from "node:async_hooks";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { on, once } from "node:events";
import type { BigIntStats } from "node:fs";
import { lstatSync, readdirSync, readFileSync, readlinkSync, realpathSync, statSync } from "node:fs";
import {
	chmod,
	copyFile,
	link,
	lstat,
	mkdir,
	mkdtemp,
	open,
	readdir,
	readFile,
	readlink,
	rm,
	stat,
	writeFile,
} from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { finished } from "node:stream/promises";
import { type BorrowedFileDigest, ResourceObjectInputs } from "./agent-execution-world.ts";
import {
	currentSpeculativeConfiguration,
	projectProcessEnvironment,
	speculativeConfig,
} from "./config-schema.ts";
import { controlledRuntimeEnvironment, controlledSubcomputeChannel, withSubcomputeScope } from "./subcompute.ts";
import {
	captureFileContent,
	contentDigest,
	publishContent,
} from "./content-chunks.ts";
import type {
	ExecutionResourceContext,
	ExecutionScope,
	ExecutionWorldStorageControl,
	ToolProcessInvocation,
	UnadoptableScope,
	WorldReuseMetrics,
} from "./execution-world.ts";
import {
	EffectCommitFailure,
	emptyWorldReuseMetrics,
	isPoisonedEffectCommit,
	snapshotExecutionScope,
} from "./execution-world.ts";
import {
	assertNoSymlinkPath,
	cachedCapture,
	captureFileDigest,
	captureFilesystemEntry,
	captureStableFile,
	FILESYSTEM_METADATA_FIELDS,
	FILESYSTEM_OBSERVATION_FIELDS,
	NON_ATIME_OBSERVATION_FIELDS,
	fileIdentity,
	FilesystemCaptureChangedError,
	filesystemMetadataDigest,
	mountTopologyChanged,
	filesystemObservationDigest,
	FilesystemReadView,
	hashExecutableFile,
	mapFilesystem,
	nativeListXattrSize,
	rememberCapture,
	settledFilesystemStat,
	withFilesystemReadView,
	withRetainedFilesystemReadView,
	sameFilesystemIdentity,
	sharedWalk,
} from "./filesystem-evidence.ts";
import type {
	HeldExecClock,
	HeldExecDecision,
	HeldExecProcess,
	HeldExecSnapshot,
	HeldExecTiming,
} from "./linux-held-exec.ts";
import {
	executionDomainCollector,
	executionDomainProof,
	inheritedTracer,
	inspectHeldExecProcess,
	inspectHeldExecProcessSync,
	LinuxHeldExecBoundary,
	readHeldExecArgv,
	resolveLinuxExecHelper,
	writeProcessChannel,
} from "./linux-held-exec.ts";
import {
	captureContentAddressedDependency,
	captureHostObjectDependency,
	classifyObservedSpecialPath,
	createSymlinkPrefixCollector,
	directoryState,
	hostRoot,
	imageInterpreter,
	loadOutputEvents,
	mergeDynamicDependency,
	privateBranch,
	privateReplay,
	replayFilesystemEffects,
	sandboxPolicyArguments,
	sensitivePaths,
	type BufferedOutput,
} from "./linux-process-effects.ts";
import type {
	ProcessExecutionRequest,
	ProcessExecutor,
	ProcessRouteSnapshot,
} from "./linux-process-world.ts";
import { definedProcessEnvironment } from "./linux-process-world.ts";
import type { Sha256Digest } from "./primitives.ts";
import {
	BoundedRecencyMap,
	capturePromotablePriority,
	containsAnyFilesystemPath,
	estimateStructuredBytes,
	releaseOnce,
	ignoreMissing,
	isNormalizedAbsolutePosix,
	digestObject,
	errorMessage,
	execHostText,
	isMissing as missing,
	containsFilesystemPath as pathContains,
	relativeFilesystemPath,
	resolveHostExecutable,
	sha256Digest,
	slash,
	speculativeTempDir,
	hasForegroundWork,
	registerBackgroundSuspension,
	stableEqual,
	withForegroundPriority,
	withPromotableContext,
} from "./primitives.ts";
import type {
	ProcessExecutionContext,
	ProcessLaunchOptions,
	ProcessSchedulingContext,
} from "./process-context.mjs";
import {
	byteStreamContextKey,
	captureProcessContext,
	captureProcessContextSync,
	captureProcessScheduling,
	checkReplayableDescriptors,
	exactStdoutSilentStderrContextKey,
	forkedProcessScheduling,
	hasDistinctObservedStderr,
	hasObservedOutputStreams,
	OUTPUT_STATUS_FLAGS,
	processLaunchOptions,
	routedProcessIdentity,
	silentStderrContextKey,
	validProcessContext,
} from "./process-context.mjs";
import type { ProcessExecutionBinding, ProcessHandoff, ProcessReusePlan, SharedValidationCache } from "./process-reuse.ts";
import {
	captureAbsenceDependency,
	captureDirectoryDependency,
	captureMetadataDependency,
	createSharedValidationCache,
	withDependencyValidationScope,
	ProcessHandoffOwnership,
	ProcessHandoffRegistry,
	ProcessReusePlanner,
	sameScope,
	validateDynamicDependencyCertificate,
} from "./process-reuse.ts";
import {
	configureNativeFilesystem,
	nativeFilesystem,
	nativeProcessLibrary,
	spawnControlled,
} from "./process-startup.mjs";
import type {
	DependencyRole,
	DynamicDependency,
	DynamicDependencyCertificate,
	ExecPrototype,
	ExitOutcome,
	OrderedEffectEvent,
	ProcessProducerProof,
	ProcessProvenanceCertificate,
	ProcessResultRecord,
	ProvenanceTaint,
	WorkspaceEffectState,
} from "./provenance-certificate.ts";
import {
	byteStreamPrototype,
	certificateReplayable,
	createExecPrototype,
	dynamicDependencyIdentity,
	exactStdoutSilentStderrPrototype,
	processCommandKey,
	processWeakKey,
	referencedArtifacts,
	sealProcessCertificate,
	silentStderrPrototype,
} from "./provenance-certificate.ts";
import type { ProvenanceStoreOptions, VerifiedArtifactClosure } from "./reuse-store.ts";
import { ProvenanceCertificateStore } from "./reuse-store.ts";
import { withPriorityIO } from "./resource-version.ts";
import { LeaseScope, PendingTasks, RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import { cause, zeroValidationMetrics, type ResourceValidation } from "./settlement.ts";
import type { ExecutionObservation, TracedWrite, TraceTail } from "./execution-observer.ts";
import {
	executionRecords,
	findEphemeralSubtreeWrites,
	installedImageStart,
	observeExecution,
	traceTail,
	UTSNAME_BYTES,
	writesWithin,
} from "./execution-observer.ts";
import type { TimelineDependency } from "./task-timing.ts";
import { TimelineInterval } from "./task-timing.ts";
import type {
	SandboxWorkspaceChange,
	SandboxWorkspaceContext,
	WorkspaceStructureSnapshot,
	WorkspaceRegularDelta,
	WorkspaceTransactionCapture,
	WorkspaceTransactionDelta,
	WorkspaceTransactionDiff,
	WorkspaceTransactionOwnership,
} from "./workspace-sandbox.ts";
import {
	diffWorkspaceStructures,
	captureWorkspaceStructureEntry,
	ExecutionPathProjection,
	projectFileMutation,
	removeOwnedTree,
	sandboxWorkspaceChanges,
	snapshotDependency,
	workspaceInputDigest,
	workspaceInputVersion,
	WorkspaceSandboxService,
	WorkspaceStructureCapture,
} from "./workspace-sandbox.ts";

export {
	imageInterpreter,
	privateReplay,
};
// Certificates are meaningful only under the implementation that collected and authorized their proof.
const OBSERVER_FINGERPRINT = digestObject(
	[
		"linux-process-backend",
		"linux-process-effects",
		"execution-observer",
		"process-reuse",
		"reuse-store",
		"provenance-certificate",
		"filesystem-evidence",
		"primitives",
		"workspace-sandbox",
	]
		.map((name) =>
			sha256Digest(
				readFileSync(new URL(`./${name}.${import.meta.url.endsWith(".ts") ? "ts" : "js"}`, import.meta.url)),
			),
		)
		.concat(
			sha256Digest(readFileSync(new URL("./process-context.mjs", import.meta.url))),
			["c", "h"].map((extension) =>
				sha256Digest(readFileSync(new URL(`../src/linux-execution-domain.${extension}`, import.meta.url))),
			),
		),
);
const POLICY_ID = "sandlock-virtual-root-transparent-exec-creation-mode";
const LEAF_POLICY_ID = "sandlock-virtual-workspace-leaf-creation-mode";
/** The consumer launcher places a dependency inside its existing traced parent; metadata owns neither one. */
const processDependencyPIDs = new WeakMap<TimelineDependency, number>();
/** Native inputs consumed by this exact one-shot execution; they still prohibit any later replay. */
const acceptedReplayTaints = () => speculativeConfig().processReuse.replayAcceptedTaints;
const canReplayObservedProcess = () => {
	const accepted = acceptedReplayTaints();
	return accepted.includes("clock") && accepted.includes("random");
};
export interface LinuxProcessBackendOptions {
	readonly storeRoot: string;
	readonly store?: ProvenanceStoreOptions;
	readonly sandlockBinary?: string;
	readonly heldExecBinary?: string;
	readonly heldExecObserverBinary?: string;
	/** Additional host paths that speculative processes must never read. */
	readonly deniedPaths?: readonly string[];
}
export interface CompletedProcessReplayOptions {
	readonly sourceRoot: string;
	readonly invocation: (request: ProcessExecutionRequest) => ToolProcessInvocation | undefined;
}
export interface LinuxProcessBackendStatus {
	readonly state: "ready" | "unavailable";
	readonly detail: string;
	readonly fingerprint?: string;
	readonly sandlockBinary?: string;
}
export type LinuxProcessReuseMetrics = WorldReuseMetrics;
type CountedReuseMetric = Exclude<keyof WorldReuseMetrics, "lastError">;
type MutableLinuxProcessReuseMetrics = {
	-readonly [Key in CountedReuseMetric]: number;
} & {
	lastError?: string;
};
export interface LinuxProcessSession {
	readonly executor: ProcessExecutor;
	readonly computationDependencies: () => readonly TimelineDependency[];
	/** Captured exec units in dispatcher arrival order, still speculative until the enclosing branch is adopted. */
	readonly executionBindings: () => readonly ProcessExecutionBinding[];
	/** Execute one retained exec unit in this fresh sandbox; its output is not the enclosing tool's result. */
	readonly executeBinding: (binding: ProcessExecutionBinding) => Promise<{
		readonly output: readonly BufferedOutput[];
		readonly exit: ExitOutcome;
	}>;
	readonly ownership: ProcessHandoffOwnership;
	readonly metrics: () => LinuxProcessReuseMetrics;
	/** True once the session already recorded an irrecoverable whole-branch provenance failure. */
	readonly unadoptable?: () => boolean;
	/** Approximate in-memory size of retained top-level admission evidence for cache-budget accounting. */
	readonly evidenceBytes?: () => number;
	/** Seal the session's owned workspace interval before validation. */
	readonly seal: (changes?: readonly SandboxWorkspaceChange[]) => Promise<readonly SandboxWorkspaceChange[]>;
	/** Revalidate every observed input immediately before Actor adoption. */
	readonly validate: () => Promise<ResourceValidation>;
	readonly close: () => Promise<void>;
	/** Release retained session evidence after its ownership is no longer needed. */
	readonly dispose?: () => Promise<void>;
}
type ReadyBackend = Awaited<ReturnType<LinuxProcessReuseBackend["probe"]>>;
interface ProcessArguments extends ProcessLaunchOptions {
	readonly argv0: string;
	readonly args: readonly string[];
	readonly cwd: string;
	readonly environment: Readonly<Record<string, string>>;
	readonly invocation?: readonly [path: string, comm: string];
	readonly imageSource?: string;
	readonly streams?: true; // inherited pipes the launcher holds and settles
	readonly directContext?: ProcessExecutionContext;
}
function boundEnvironment(environment: ProcessArguments["environment"]) {
	const channel = controlledSubcomputeChannel(environment);
	if (!channel) return { environment };
	const { PI_SUBCOMPUTE_SOCKET: _socket, PI_SUBCOMPUTE_CONTEXT: _token, ...variables } = environment;
	return { environment: variables, stepIdentity: channel.identity };
}
type BoundProcessInvocation = ProcessArguments & {
	readonly stepIdentity?: string;
	readonly sourceRoot: string;
	readonly executable: string;
	readonly producer?: ProcessProducerProof;
};
export type NativeProcessInvocation = BoundProcessInvocation;
interface DispatcherResponse {
	readonly held?: HeldExecDecision;
	readonly kind: "hit" | "executed" | "bypass";
	readonly output?: readonly BufferedOutput[];
	readonly exit?: ExitOutcome;
	/** Present only after a sealed result was registered; independent of optional disk publication. */
	readonly reusable?: boolean;
}
type WriterTraceState =
	| { readonly kind: "traced"; readonly tail: TraceTail }
	| { readonly kind: "settled"; readonly writes: readonly TracedWrite[]; readonly unsafe?: boolean };
let sessionWriterSequence = 0;
/** A brokered run writing into a session's workspace: its launcher's pid and, once known, what it and the runs brokered from its tree wrote. */
interface SessionWriter {
	readonly channel?: ReturnType<typeof controlledSubcomputeChannel>;
	readonly id: string;
	readonly owner: string;
	readonly order: number;
	readonly startedAt: number;
	readonly replayed?: true;
	readonly outputEndpoints?: readonly string[];
	endedAt?: number;
	trace: WriterTraceState;
	readonly pid?: number;
	pids?: readonly number[];
	closedPids?: readonly number[];
	written?: readonly string[];
	external?: readonly string[];
	descendants?: readonly SessionWriter[];
	observed?: ReadonlyMap<string, number>;
	evidence?: DynamicDependencyCertificate;
	observation?: ExecutionObservation;
	ownershipReady?: Promise<void>;
}
async function readWriterTrace(
	writer: SessionWriter,
): Promise<{ readonly writes: readonly TracedWrite[]; readonly unsafe?: boolean }> {
	const state = writer.trace;
	if (state.kind === "settled") return state;
	try {
		return await state.tail.read();
	} catch (error) {
		if (writer.trace.kind === "settled") return writer.trace;
		throw error;
	}
}
interface DomainExecution {
	readonly channel?: ReturnType<typeof controlledSubcomputeChannel>;
	readonly pid: number;
	readonly ancestors: readonly number[];
	readonly parentTrace: TraceTail;
	readonly trace: TraceTail;
	readonly endpoints: readonly [string, string];
	readonly scheduling: ProcessSchedulingContext;
	readonly resume: () => void;
	readonly exit: Promise<number>;
}
interface UnadoptableNotice {
	readonly reason: string;
	readonly scope: UnadoptableScope;
}
interface LiveRequestWatcher {
	readonly pid?: number;
	readonly ancestors: readonly number[];
	readonly probe: () => Promise<UnadoptableNotice | undefined>;
}
interface DescendantUnadoptable {
	readonly ancestors: readonly number[];
	readonly notice: UnadoptableNotice;
}
function isDescendantWatcher(child: { readonly ancestors: readonly number[] }, ancestor: { readonly pid?: number }): boolean {
	return ancestor.pid === undefined || child.ancestors.includes(ancestor.pid);
}
const workspaceWriters = new WeakMap<SandboxWorkspaceContext["transactions"], Set<SessionWriter>>();
type SessionAdmissionState =
	| { readonly kind: "unverified" }
	| {
			readonly kind: "verified";
			readonly proof: ReturnType<typeof executionDomainProof>;
			readonly valid: () => boolean;
			readonly result: ResourceValidation;
	  }
	| { readonly kind: "disposed" };
type ActiveSession = Awaited<ReturnType<LinuxProcessReuseBackend["allocateSession"]>>["session"];
type PrivatePrestate = Awaited<ReturnType<typeof privateBranch>> & {
	readonly startedAt: number;
	versions?: Awaited<ReturnType<WorkspaceStructureCapture["captureVersions"]>>;
};
const privateEntry = (before: PrivatePrestate | undefined, target: string) =>
	before?.versions?.entries.get(target.slice(1));
const privateFile = (before: PrivatePrestate | undefined, target: string) =>
	before?.versions?.snapshot.complete ? before.versions.files.get(target.slice(1)) : undefined;
interface SpawnOutcome {
	readonly code: number | null;
	readonly signal: NodeJS.Signals | null;
	readonly output: readonly BufferedOutput[];
	readonly captureComplete?: boolean;
}
type ReadyProcessPlan = Exclude<
	ProcessReusePlan,
	{
		kind: "miss";
	}
> & {
	readonly validate: () => boolean;
};
type ActorImageRecorder = (
	pid: number,
	prototype: ExecPrototype | (() => Promise<ExecPrototype | undefined>),
	image: Awaited<ReturnType<typeof inspectHeldExecProcess>>,
	installed: { dev: bigint; ino: bigint },
	clock: HeldExecClock,
) => void | Promise<void>;
interface PreparedActorProcess {
	readonly prototype: ExecPrototype;
	readonly observation: ExecutionObservation;
	readonly exit: ExitOutcome;
	readonly computation: TimelineInterval;
	readonly dependencies: readonly DynamicDependency[];
	readonly taints: readonly ProvenanceTaint[];
	readonly validate: () => boolean;
	readonly whole: boolean;
}
const MAX_PROCESS_ANCESTOR_DEPTH = 32;
interface ObservedProcessLineage {
	readonly pid: number;
	readonly ancestors: readonly number[];
	readonly exitOrder: number;
}
function readProcessAncestors(pid: number): readonly number[] {
	const ancestors: number[] = [];
	const seen = new Set<number>([pid]);
	let current = pid;
	for (let depth = 0; depth < MAX_PROCESS_ANCESTOR_DEPTH; depth++) {
		let statText: string;
		try {
			statText = readFileSync(`/proc/${current}/stat`, "utf8");
		} catch {
			break;
		}
		const end = statText.lastIndexOf(")");
		if (end < 0) break;
		const ppid = Number.parseInt(statText.slice(end + 2).split(" ", 2)[1] ?? "", 10);
		if (!Number.isSafeInteger(ppid) || ppid <= 1 || seen.has(ppid)) break;
		seen.add(ppid);
		ancestors.push(ppid);
		current = ppid;
	}
	return ancestors;
}
/** Drop learned child launches whose enclosing ancestor process is already retained in the same native observation. */
function dominantBindings(
	bindings: ReadonlyMap<number, ProcessExecutionBinding>,
	lineage: ReadonlyMap<number, ObservedProcessLineage>,
): readonly ProcessExecutionBinding[] {
	const activeByPid = new Map<number, Array<{ readonly startOrder: number; readonly exitOrder: number }>>();
	for (const order of bindings.keys()) {
		const info = lineage.get(order);
		if (!info) continue;
		const spans = activeByPid.get(info.pid) ?? [];
		spans.push({ startOrder: order, exitOrder: info.exitOrder });
		activeByPid.set(info.pid, spans);
	}
	const filtered = new Map<number, ProcessExecutionBinding>();
	for (const [order, binding] of bindings) {
		const info = lineage.get(order);
		const subsumed = info?.ancestors.some((ancestorPid) =>
			activeByPid
				.get(ancestorPid)
				?.some((span) => span.startOrder < order && order <= span.exitOrder),
		);
		if (subsumed) continue;
		filtered.set(order, binding);
	}
	return orderedBindings(filtered);
}
const orderedBindings = (bindings: ReadonlyMap<number, ProcessExecutionBinding>) =>
	Object.freeze([...bindings].sort(([left], [right]) => left - right).map(([, binding]) => binding));
interface NativeObservation {
	readonly scope?: ExecutionScope;
	ordering: Int32Array;
	closed: boolean;
	readonly learn: boolean;
	discovered: number;
	pending: number;
	readonly reuseEnabled: boolean;
	readonly learned: Map<string, number>;
	readonly inputs?: ExecutionResourceContext["inputs"];
	readonly bindings: Map<number, ProcessExecutionBinding>;
	readonly bindingLineage: Map<number, ObservedProcessLineage>;
	readonly computations: TimelineDependency[];
	readonly heldClock: ActorHeldClock;
	readonly metrics: MutableLinuxProcessReuseMetrics;
	syncIntercept?: () => void;
	claims?: Int32Array;
	effects?: Pick<WorkspaceSandboxService, "commitDelta">;
}
const ABORT_REAP_POLL_MS = 50;
const OUTPUT_CAPTURE_INCOMPLETE_REASONS: ReadonlySet<string> = new Set([
	"output_bytes_unproven",
	"concurrent_output_order_unproven",
	"output_status_changed_outside_execution",
	"output_status_changed_during_execution",
	"output_seek_unproven",
]);
interface ReplayedActorChild {
	readonly outputEndpoints: readonly [string, string];
	readonly hasWorkspaceEffects: boolean;
	readonly dependencies: readonly DynamicDependency[];
	readonly taints: readonly ProvenanceTaint[];
}
/** Linux-only process substrate. Unavailable dependencies remove the route instead of weakening it. */
export class LinuxProcessReuseBackend {
	readonly configuration = currentSpeculativeConfiguration();
	private readonly observations = new AsyncLocalStorage<NativeObservation>();
	canAdoptProcess(): boolean {
		return canReplayObservedProcess();
	}
	/** Keep actual completed launches and acknowledged adoptions in their enclosing native call's order. */
	async observeBindings<Value>(
		scope: ExecutionScope,
		execute: () => Promise<Value>,
		observe: (
			bindings: readonly ProcessExecutionBinding[],
			computations: readonly TimelineDependency[],
		) => void,
		learn = false,
		inputs?: ExecutionResourceContext["inputs"],
		reuseEnabled = true,
	): Promise<Value> {
		const observation: NativeObservation = {
			scope: snapshotExecutionScope(scope),
			ordering: new Int32Array(new SharedArrayBuffer(4)),
			closed: false,
			learn,
			reuseEnabled,
			discovered: 0,
			pending: 0,
			learned: new Map(),
			inputs: reuseEnabled ? inputs : undefined,
			bindings: new Map<number, ProcessExecutionBinding>(),
			bindingLineage: new Map<number, ObservedProcessLineage>(),
			computations: [] as TimelineDependency[],
			heldClock: new ActorHeldClock(),
			metrics: emptyWorldReuseMetrics(),
		};
		try {
			return await this.observations.run(observation, execute);
		} finally {
			observation.closed = true;
			try {
				observe(
					dominantBindings(observation.bindings, observation.bindingLineage),
					Object.freeze([...observation.computations, ...observation.heldClock.dependencies()]),
				);
			} catch {
				/* Learning cannot replace the native result or error. */
			}
		}
	}
	readonly store: ProvenanceCertificateStore;
	readonly planner: ProcessReusePlanner;
	readonly storage: ExecutionWorldStorageControl;
	private readonly options: LinuxProcessBackendOptions;
	private ready?: Promise<ReadyBackend>;
	private platformFingerprint?: Promise<Sha256Digest>;
	private resolvedPlatformFingerprint?: Sha256Digest;
	private heldExec?: {
		readonly controller: AbortController;
		readonly ready: Promise<LinuxHeldExecBoundary>;
		status: ProcessRouteSnapshot;
	};
	private heldExecBoundary?: LinuxHeldExecBoundary;
	private interceptAllRefs = 0;
	private nativeRetirement?: Promise<void>;
	private readonly handoffs: ProcessHandoffRegistry<NativeProcessInvocation>;
	private readonly actorPublications = new PendingTasks();
	private readonly pendingActorPublicationGates = new Set<{
		prioritized: boolean;
		readonly prioritize: PromiseWithResolvers<void>;
	}>();
	private readonly actorPublicationController = new AbortController();
	private readonly unadoptableWeakKeys: BoundedRecencyMap<string, string>;
	private readonly observedOutcomeByEvidence: BoundedRecencyMap<string, Sha256Digest>;
	private readonly unstableEvidence: BoundedRecencyMap<string, true>;
	private readonly counters: MutableLinuxProcessReuseMetrics = emptyWorldReuseMetrics();
	private readonly actorCounters: MutableLinuxProcessReuseMetrics = emptyWorldReuseMetrics();
	private readonly replayWorkspace: WorkspaceSandboxService;
	private disposal?: Promise<void>;
	private producers = 0;
	constructor(options: LinuxProcessBackendOptions) {
		this.configuration.bind(this);
		this.options = {
			sandlockBinary: process.env.PI_SPEC_SANDLOCK,
			heldExecBinary: process.env.PI_SPEC_HELD_EXEC,
			heldExecObserverBinary: process.env.PI_SPEC_HELD_EXEC_OBSERVER,
			...options,
		};
		configureNativeFilesystem(this.options.heldExecBinary);
		this.store = new ProvenanceCertificateStore(options.storeRoot, options.store);
		this.replayWorkspace = new WorkspaceSandboxService(this.store);
		this.planner = new ProcessReusePlanner({ store: this.store });
		this.handoffs = new ProcessHandoffRegistry(
			this.store,
			Math.min(speculativeConfig().processReuse.maxCaptureBytes, this.store.limits.maxBytes),
		);
		this.unadoptableWeakKeys = new BoundedRecencyMap(speculativeConfig().storage.maxCertificates);
		this.observedOutcomeByEvidence = new BoundedRecencyMap(speculativeConfig().storage.maxCertificates);
		this.unstableEvidence = new BoundedRecencyMap(speculativeConfig().storage.maxCertificates);
		this.configureHandoffs();
		this.storage = this.configuration.bind({
			configure: ({ maxEntries, maxBytes }) => {
				this.store.configure({ maxCertificates: maxEntries, maxBytes });
				this.configureHandoffs();
			},
			maintain: async (operation) => {
				this.handoffs.clearCompleted();
				this.unadoptableWeakKeys.clear();
				if (operation === "clear") {
					this.observedOutcomeByEvidence.clear();
					this.unstableEvidence.clear();
				}
				const result = await (operation === "gc" ? this.store.gc() : this.store.clear());
				this.syncHeldExecFilter();
				return {
					removedEntries: result.removedCertificates + result.removedInputVersions,
					removedArtifacts: result.removedArtifacts,
					removedBytes: result.removedBytes,
				};
			},
		});
	}
	clearUnadoptable(): void {
		this.unadoptableWeakKeys.clear();
	}
	private evidenceStabilityKey(certificate: ProcessProvenanceCertificate): Sha256Digest {
		return sha256Digest(`${certificate.weakKey}\0${digestObject(certificate.dependencyCertificate)}`);
	}
	private visibleOutcomeDigest(certificate: ProcessProvenanceCertificate): Sha256Digest {
		return digestObject({
			exit: certificate.result.exit,
			outputStatusFlags: certificate.result.outputStatusFlags,
			journal: certificate.result.journal,
		});
	}
	private recordObservedStability(
		certificate: ProcessProvenanceCertificate,
		projections: readonly (ProcessProvenanceCertificate | undefined)[] = [],
	): boolean {
		const stabilityKey = this.evidenceStabilityKey(certificate);
		if (this.unstableEvidence.has(stabilityKey)) return false;
		const outcomeDigest = this.visibleOutcomeDigest(certificate);
		const previous = this.observedOutcomeByEvidence.get(stabilityKey);
		if (previous === undefined) {
			this.observedOutcomeByEvidence.set(stabilityKey, outcomeDigest);
			return true;
		}
		if (previous !== outcomeDigest) {
			this.unstableEvidence.set(stabilityKey, true);
			for (const projected of projections) {
				if (projected) this.unstableEvidence.set(this.evidenceStabilityKey(projected), true);
			}
			return false;
		}
		return true;
	}
	private recordUnadoptableTaint(
		weakKey: string,
		taints: readonly ProvenanceTaint[],
		unsupportedSyscalls?: readonly string[],
	): void {
		const accepted = acceptedReplayTaints();
		const blocking = taints.filter(
			(taint) =>
				(taint === "unsupported_syscall" || taint === "network" || taint === "ipc") &&
				!accepted.includes(taint),
		);
		if (!blocking.length) return;
		const unique = [...new Set(blocking)];
		const suffix =
			unique.includes("unsupported_syscall") && unsupportedSyscalls?.length
				? `(${unsupportedSyscalls.join(",")})`
				: "";
		this.unadoptableWeakKeys.set(weakKey, `taint:${unique.join(",")}${suffix}`);
	}
	private configureHandoffs() {
		this.handoffs.configure(
			Math.min(speculativeConfig().runtime.completedProcesses, this.store.limits.maxCertificates),
			Math.min(speculativeConfig().processReuse.maxCaptureBytes, this.store.limits.maxBytes),
		);
	}
	private async topLevelPrototype(
		invocation: ToolProcessInvocation,
		request: ProcessExecutionRequest,
		projection: ExecutionPathProjection,
		environment = definedProcessEnvironment(request.environment),
		scheduling?: ProcessSchedulingContext,
	) {
		return topLevelProcessPrototype(
			invocation,
			request,
			environment,
			projection,
			await this.resolvePlatformFingerprint(),
			scheduling ?? forkedProcessScheduling(await captureProcessScheduling(process.pid)),
		);
	}
	private async appendOutputJournal(journal: OrderedEffectEvent[], events: readonly BufferedOutput[]) {
		for (const event of events)
			journal.push({
				sequence: journal.length,
				kind: "output",
				fd: event.fd,
				data: await this.store.artifacts.put(event.data),
			});
	}
	private projectedCertificate(
		input: import("./provenance-certificate.ts").ProcessCertificateInput,
		kind: "byteStream" | "silentStderr" | "exactStdoutSilentStderr",
		allowByteStream = true,
	) {
		if (!allowByteStream) return undefined;
		if (kind === "exactStdoutSilentStderr") {
			if (
				input.result.stderrMetadataObserved !== false ||
				input.result.outputStatusFlags !== undefined ||
				input.prototype.distinctObservedStderr !== true
			)
				return undefined;
			const hasOutput = input.result.journal.some((event) => event.kind === "output");
			const hasWorkspace = input.result.journal.some((event) => event.kind === "workspace");
			const eligible =
				!(hasWorkspace && hasOutput) &&
				input.result.journal.every((event) => event.kind !== "output" || event.fd === 1);
			const projected = eligible && exactStdoutSilentStderrPrototype(input.prototype);
			return projected ? sealProcessCertificate({ ...input, prototype: projected }) : undefined;
		}
		if (input.result.streamMetadataObserved !== false) return undefined;
		const silentAll =
			input.prototype.observedOutputStreams === true &&
			input.result.journal.every((event) => event.kind !== "output");
		const eligible =
			silentAll ||
			(kind === "byteStream"
				? input.result.journal.every((event) => event.kind === "output")
				: input.prototype.distinctObservedStderr === true &&
					input.result.journal.every((event) => event.kind === "output" && event.fd === 1));
		const projected =
			eligible && (kind === "byteStream" ? byteStreamPrototype : silentStderrPrototype)(input.prototype);
		return projected ? sealProcessCertificate({ ...input, prototype: projected }) : undefined;
	}
	private refreshingFilter?: Promise<void>;
	private syncHeldExecFilter(boundary = this.heldExecBoundary): void {
		if (!boundary) return;
		const storeFilter = this.store.knownFilterFast();
		if (storeFilter === undefined && !this.disposal && !this.refreshingFilter) {
			const refresh = this.store
				.refreshCertificateIndex()
				.catch(() => false)
				.then((ok) => {
					if (this.refreshingFilter === refresh) this.refreshingFilter = undefined;
					if (ok && !this.disposal) this.syncHeldExecFilter();
				});
			this.refreshingFilter = refresh;
		}
		const interceptAll = this.interceptAllRefs > 0 || storeFilter === undefined;
		if (interceptAll) {
			boundary.updateFilter(true);
			return;
		}
		const handoffFilter = this.handoffs.completedFilter();
		const commands =
			storeFilter.commands && handoffFilter.commands
				? [...storeFilter.commands, ...handoffFilter.commands]
				: undefined;
		boundary.updateFilter(
			false,
			[...storeFilter.executables, ...handoffFilter.executables],
			commands,
		);
	}
	async check(refresh = false, sourceRoot?: string): Promise<LinuxProcessBackendStatus> {
		if (process.platform !== "linux") return { state: "unavailable", detail: "Linux host required" };
		if (refresh) this.ready = undefined;
		try {
			const ready = await this.resolveReady();
			ready.collector.check(sourceRoot);
			return {
				state: "ready",
				detail: "Completed process provenance and result replay ready",
				fingerprint: ready.fingerprint,
				sandlockBinary: ready.sandlock,
			};
		} catch (error) {
			return { state: "unavailable", detail: errorMessage(error) };
		}
	}
	async fingerprint(): Promise<string> {
		return (await this.resolveReady()).fingerprint;
	}
	/** Aggregate backend counters retained for qualification and low-level diagnostics. */
	metrics(): LinuxProcessReuseMetrics {
		const metrics = { ...this.counters };
		for (const key of Object.keys(metrics) as (keyof WorldReuseMetrics)[])
			if (key !== "lastError") metrics[key] += this.actorCounters[key];
		metrics.lastError ??= this.actorCounters.lastError;
		return Object.freeze(metrics);
	}
	producerMetrics(): LinuxProcessReuseMetrics {
		return { ...this.counters };
	}
	/** Actor-path counters, excluding child reuse performed inside speculative worlds. */
	actorMetrics(): LinuxProcessReuseMetrics {
		return Object.freeze({ ...this.actorCounters });
	}
	/** Wait for any off-critical-path Actor provenance publications to settle. */
	async flushActorPublications(signal?: AbortSignal): Promise<void> {
		for (const gate of this.pendingActorPublicationGates) {
			gate.prioritized = true;
			gate.prioritize.resolve();
		}
		await waitForCompletion(this.actorPublications.drain(), signal);
	}
	/** The issued operation owns its launch context independently of the enclosing tool's implementation. */
	bindingAvailable(binding: ProcessExecutionBinding): boolean {
		return binding.available && !this.unadoptableWeakKeys.has(binding.key);
	}
	bindingWorkspace(binding: ProcessExecutionBinding): string {
		return this.boundInvocation(binding, binding.scope).sourceRoot;
	}
	/** Path-seeding hints for partial workspace preparation of a remembered operation on oversized repos. */
	bindingPreparationHints(binding: ProcessExecutionBinding): { readonly cwd: string; readonly args: readonly string[] } {
		const invocation = this.boundInvocation(binding, binding.scope);
		return { cwd: invocation.cwd, args: invocation.args };
	}
	private boundInvocation(
		binding: ProcessExecutionBinding,
		scope: ExecutionScope | undefined,
	): BoundProcessInvocation {
		const invocation = this.handoffs.resolveBinding(binding, scope);
		if (!invocation) throw new Error("process execution binding is unavailable in this scope");
		return invocation;
	}
	executionBindings(scope: ExecutionScope): readonly ProcessExecutionBinding[] {
		return this.handoffs.bindings(scope);
	}
	/** Whether a run of a learned launch would redo work: no result of it, this session's or stored, holds on the workspace now. */
	async bindingStale(binding: ProcessExecutionBinding): Promise<boolean> {
		const invocation = this.handoffs.resolveBinding(binding, binding.scope);
		if (!invocation) return true;
		const stale = await this.store
			.read(async (signal) => {
				const projection = new ExecutionPathProjection({
					sourceRoot: invocation.sourceRoot,
					workspaceRoot: invocation.sourceRoot,
				});
				const { output } = await TimelineInterval.collect(() =>
					this.boundRequest(binding, invocation, projection, signal),
				);
				const lookupKeys = [
					...new Set(
						[
							output.prototype,
							byteStreamPrototype(output.prototype),
							silentStderrPrototype(output.prototype),
							exactStdoutSilentStderrPrototype(output.prototype),
						]
							.filter((item): item is ExecPrototype => Boolean(item))
							.map(processWeakKey),
					),
				];
				const checked = new Set<Sha256Digest>();
				return withDependencyValidationScope({ signal }, async (validate) => {
					for (const lookupKey of lookupKeys) {
						for (const candidates of [
							this.handoffs.results(lookupKey, binding.scope),
							this.store.candidatesByWeakKey(lookupKey, invocation.executable, checked, signal),
						])
							for await (const certificate of candidates) {
								if (checked.has(certificate.id)) continue;
								checked.add(certificate.id);
								const result = await TimelineInterval.collect(() =>
									// A recorded run suppresses repeated preparation while its inputs hold, including after failure.
									validate(certificate.dependencyCertificate, {
										acceptedTaints: certificate.dependencyCertificate.taints,
										signal,
										failFast: true,
									}),
								).then(
									(r) => r.output,
									() => undefined,
								);
								if (result?.status === "valid") return false;
							}
					}
					return true;
				});
			})
			.catch((error) => {
				const message = errorMessage(error);
				if (
					message === "bound process execution context changed" ||
					message === "bound process paths are unmapped" ||
					(error as NodeJS.ErrnoException)?.code === "ENOENT"
				) {
					this.handoffs.invalidateBinding(binding);
					return false;
				}
				return true;
			});
		return stale;
	}
	/** Keep possible publication visible through preparation, execution, and final evidence capture. */
	async withProducer<Value>(run: () => Promise<Value>): Promise<Value> {
		this.producers++;
		try {
			return await run();
		} finally {
			this.producers--;
		}
	}
	get hasReusableWork(): boolean {
		return this.producers > 0 || this.handoffs.hasResults;
	}
	private heldBoundary(): Promise<LinuxHeldExecBoundary> {
		if (this.disposal || this.nativeRetirement)
			return Promise.reject(new Error("native process observation is retiring"));
		if (!this.heldExec) {
			const controller = new AbortController();
			const entry: NonNullable<LinuxProcessReuseBackend["heldExec"]> = {
				controller,
				status: { state: "probing", detail: "Checking native process startup" },
				ready: this.resolveReady()
					.then(() =>
						LinuxHeldExecBoundary.open({
							storeRoot: this.options.storeRoot,
							reservedRoot: this.options.store?.reservedRoot,
							binary: this.options.heldExecBinary,
							observerBinary: this.options.heldExecObserverBinary,
							signal: AbortSignal.any([this.store.signal, controller.signal]),
						}),
					)
					.then(
						(boundary) => {
							if (this.heldExec === entry) {
								this.heldExecBoundary = boundary;
								this.syncHeldExecFilter(boundary);
							}
							entry.status = {
								state: "ready",
								detail: "Native child startup and validated result reuse",
							};
							return boundary;
						},
						(error) => {
							entry.status = {
								state: "unavailable",
								detail: errorMessage(error),
							};
							throw error;
						},
					),
			};
			this.heldExec = entry;
		}
		return this.heldExec.ready;
	}
	nativeDiagnostics(enabled = true): ProcessRouteSnapshot {
		if (this.disposal || process.platform !== "linux")
			return {
				state: "unavailable",
				detail: this.disposal ? "Native route disposed" : "Linux or WSL 2 required",
			};
		if (!enabled) return { state: "disabled", detail: "Native process reuse is disabled" };
		return this.nativeRetirement
			? { state: "probing", detail: "Draining native observations" }
			: (this.heldExec?.status ?? {
					state: "idle",
					detail: "Checked when native work is learned or reusable evidence exists",
				});
	}
	async refreshNativeObservation(enabled = true): Promise<void> {
		await this.resetNativeObservation();
		if (enabled && !this.disposal && process.platform === "linux")
			await this.heldBoundary().catch(() => undefined);
	}
	/** Eagerly warm sandbox probes and held-exec boundary in parallel with early LLM work. */
	prewarm(): void {
		if (this.disposal || this.nativeRetirement || process.platform !== "linux") return;
		if (!this.ready) void this.resolveReady().catch(() => undefined);
		if (!this.heldExec) void this.heldBoundary().catch(() => undefined);
	}
	private nativeObservation(sourceRoot: string, scope?: ExecutionScope, signal?: AbortSignal) {
		return {
			sourceRoot,
			scope: snapshotExecutionScope(scope),
			signal,
			descriptors: !!this.observations.getStore()?.learn || this.hasReusableWork,
			probe: (process: HeldExecProcess) =>
				this.decideHeldExec(process, process.scope, undefined, undefined, undefined, undefined, true),
			decide: (process: HeldExecProcess) => this.decideHeldExec(process, process.scope),
		};
	}
	/** Observe the native launches of the actual callback, independently of its tool name or process adapter. */
	async observeNative<Value>(
		sourceRoot: string,
		scope: ExecutionScope | undefined,
		signal: AbortSignal | undefined,
		execute: () => Promise<Value>,
	): Promise<Value> {
		let boundary: LinuxHeldExecBoundary | undefined;
		const owner = snapshotExecutionScope(scope);
		const observation = this.observations.getStore();
		try {
			if (
				!this.disposal &&
				process.platform === "linux" &&
				((observation?.learn && !observation.closed && sameScope(observation.scope, owner)) ||
					this.hasReusableWork ||
					(await this.store.mayHaveCertificates(undefined, signal)) ||
					this.hasReusableWork)
			) {
				const ready = await waitForCompletion(this.heldBoundary(), signal);
				if (ready.status === "completed") boundary = ready.value;
			}
		} catch {
			/* Optional native observation leaves the actual callback authoritative. */
		}
		const options = this.nativeObservation(path.resolve(sourceRoot), owner, signal);
		if (!boundary) return execute();
		if (this.store.knownFilterFast(signal) === undefined)
			await this.store.mayHaveCertificates(undefined, signal).catch(() => false);
		return this.withDynamicInterceptAll(
			boundary,
			observation,
			owner,
			() => this.isLearningHeldExec(observation, owner),
			() => boundary.observe({ ...options, useFilter: true }, execute),
		);
	}
	private async withDynamicInterceptAll<Value>(
		boundary: LinuxHeldExecBoundary,
		observation: NativeObservation | undefined,
		scope: ExecutionScope | undefined,
		needsAll: () => boolean,
		run: (sync: () => void) => Promise<Value>,
	): Promise<Value> {
		let active = false;
		const sync = (forceSync = false) => {
			const need = needsAll();
			if (need !== active) {
				active = need;
				this.interceptAllRefs += need ? 1 : -1;
				this.syncHeldExecFilter(boundary);
			} else if (forceSync) {
				this.syncHeldExecFilter(boundary);
			}
		};
		const attach = Boolean(observation && !observation.closed && sameScope(observation.scope, scope));
		const prev = attach ? observation!.syncIntercept : undefined;
		if (attach) {
			observation!.syncIntercept = () => {
				sync();
				prev?.();
			};
		}
		sync(true);
		try {
			return await run(() => sync());
		} finally {
			if (attach) observation!.syncIntercept = prev;
			if (active) {
				active = false;
				this.interceptAllRefs--;
				this.syncHeldExecFilter(boundary);
			}
		}
	}
	resetNativeObservation(): Promise<void> {
		if (this.nativeRetirement) return this.nativeRetirement;
		const heldExec = this.heldExec;
		this.heldExec = undefined;
		this.heldExecBoundary = undefined;
		heldExec?.controller.abort(new Error("held-exec initialization retired"));
		return (this.nativeRetirement = Promise.resolve(heldExec?.ready)
			.then(
				(boundary) => boundary?.close(),
				() => undefined,
			)
			.finally(() => {
				this.nativeRetirement = undefined;
			}));
	}
	/** Replay completed results and optionally record the Actor's actual execution. */
	completedReplayExecutor(host: ProcessExecutor, options: CompletedProcessReplayOptions): ProcessExecutor {
		const sourceRoot = path.resolve(options.sourceRoot);
		const execute = (request: ProcessExecutionRequest) =>
			LinuxHeldExecBoundary.command(() => host.execute(request));
		const acceptProducer = (producer: ProcessProducerProof) =>
			actorReplayProducer(producer, sensitivePaths(this.options.storeRoot, this.options.deniedPaths));
		return this.configuration.bind({
			execute: async (request) => {
				if (
					this.disposal ||
					this.observations.getStore()?.reuseEnabled === false ||
					process.platform !== "linux" ||
					!pathContains(sourceRoot, request.cwd)
				)
					return execute(request);
				this.add(undefined, "wholeCommandRequests");
				return withRetainedFilesystemReadView(async () => {
					let reusableTopLevel:
						| { readonly prototype: ExecPrototype; readonly scheduling: ProcessSchedulingContext }
						| undefined;
					const result = await TimelineInterval.outside(async () => {
						let committed = false;
						let settle: ((consumed: boolean, forward?: boolean) => void) | undefined;
						try {
							request.signal?.throwIfAborted();
							const invocation = options.invocation(request);
							if (
								!invocation ||
								(!this.handoffs.mayHaveExecutable(invocation.shell, true) &&
									!(await this.store.mayHaveCertificates(invocation.shell, request.signal)))
							)
								return;
							assertInvocationMatches(invocation, request);
							const projection = new ExecutionPathProjection({
								sourceRoot,
								workspaceRoot: sourceRoot,
							});
							const scheduling = forkedProcessScheduling(await captureProcessScheduling(process.pid));
							const prototype = (
								await TimelineInterval.collect(() =>
									this.topLevelPrototype(invocation, request, projection, undefined, scheduling),
								)
							).output;
							reusableTopLevel = { prototype, scheduling };
							const exactKey = processWeakKey(prototype);
							const bytesOnly = byteStreamPrototype(prototype);
							const aliasKey = bytesOnly ? processWeakKey(bytesOnly) : undefined;
							const silent = silentStderrPrototype(prototype);
							const silentStderrKey = silent ? processWeakKey(silent) : undefined;
							const exactStdoutSilent = exactStdoutSilentStderrPrototype(prototype);
							const exactStdoutSilentStderrKey = exactStdoutSilent ? processWeakKey(exactStdoutSilent) : undefined;
							const weakKeys = [
								exactKey,
								...(aliasKey ? [aliasKey] : []),
								...(silentStderrKey ? [silentStderrKey] : []),
								...(exactStdoutSilentStderrKey ? [exactStdoutSilentStderrKey] : []),
							];
							const acquired = await this.handoffs.acquire({
								key: exactKey,
								aliasKey,
								silentStderrKey,
								exactStdoutSilentStderrKey,
								scope: this.observations.getStore()?.scope ?? request.scope,
								join: false,
								signal: request.signal,
								lookup: (live, excludedCertificates, artifacts, includeStore) =>
									this.plan(weakKeys, prototype.executablePath, projection, acceptProducer, {
										live,
										artifacts,
										excludedCertificates,
										includeStore,
										signal: request.signal,
										skipInitialValidate: true,
									}),
							});
							if (acquired.kind !== "hit") return;
							settle = acquired.settle;
							const { plan } = acquired;
							if (this.disposal || !plan.certificate.result.exit) return;
							request.signal?.throwIfAborted();
							const replay = this.prepareReplay(plan, projection, { acquired });
							if (!replay.validate()) return;
							const hasWorkspaceEffects = plan.certificate.result.journal.some((item) => item.kind === "workspace");
							if (
								hasWorkspaceEffects &&
								acquired.producer &&
								plan.certificate.producer.execution.authority === "speculative" &&
								!acquired.producer.ownership.wholeClaimed
							) {
								await acquired.producer.ownership.commit(() => replay.commitEffects());
							} else {
								await replay.commitEffects();
							}
							committed = true;
							for (const event of replay.output) request.onData(event.data);
							TimelineInterval.use(replay.computation.computation);
							this.add(undefined, "wholeCommandReusedProcessMs", replay.observedMs);
							this.add(undefined, "wholeCommandHits");
							return { exitCode: replay.exit.kind === "code" ? replay.exit.code : null };
						} catch (error) {
							this.setError(undefined, `actor_replay:${errorMessage(error)}`);
							if (committed || isPoisonedEffectCommit(error)) throw error;
						} finally {
							settle?.(committed);
						}
					});
					if (result) return result;
					this.add(undefined, "wholeCommandMisses");
					if (speculativeConfig().processReuse.actorObservationMode === "provenance") {
						const observed = await this.captureActorExecution(request, options, reusableTopLevel);
						if (observed) return observed;
					}
					return execute(request);
				});
			},
		});
	}
	private async captureActorExecution(
		request: ProcessExecutionRequest,
		options: CompletedProcessReplayOptions,
		prepared?: { readonly prototype: ExecPrototype; readonly scheduling: ProcessSchedulingContext },
	): Promise<
		| {
				exitCode: number | null;
		  }
		| undefined
	> {
		const invocation = options.invocation(request);
		if (!invocation) return;
		return withRetainedFilesystemReadView(async () => {
		const channel = controlledSubcomputeChannel(request.environment);
		const nativeObs = this.observations.getStore();
		const learning = Boolean(nativeObs?.learn);
		const publishSignal = AbortSignal.any([this.store.signal, this.actorPublicationController.signal]);
		let recording: ReturnType<ReadyBackend["collector"]["open"]> | undefined;
		let proof: ReturnType<typeof executionDomainProof> | undefined;
		let trace: TraceTail | undefined;
		let files: ResourceObjectInputs | undefined;
		let output: SpawnOutcome | undefined;
		let started = false;
		let handedOff = false;
		let actorDepCache: ActorDependencyCaptureCache | undefined;
		const actorWorkspaceFiles = new Map<string, BorrowedFileDigest>();
		const withActorReadView = async <T>(
			work: (view: FilesystemReadView, cache: ActorDependencyCaptureCache) => Promise<T>,
		): Promise<T> =>
			withFilesystemReadView(undefined, async (view) => {
				if (!actorDepCache || actorDepCache.view !== view) {
					actorDepCache = {
						view,
						deniedPaths: sensitivePaths(this.options.storeRoot, this.options.deniedPaths),
						entries: new Map(),
					};
				}
				return work(view, actorDepCache);
			});
		files = this.fileInputs(
			options.sourceRoot,
			publishSignal,
			this.observations.getStore()?.inputs,
		);
		try {
			assertInvocationMatches(invocation, request);
			const ready = await this.resolveReady();
			const canAdopt = canReplayObservedProcess();
			const projection = new ExecutionPathProjection({
				sourceRoot: options.sourceRoot,
				workspaceRoot: options.sourceRoot,
			});
			const scheduling = canAdopt
				? (prepared?.scheduling ?? forkedProcessScheduling(await captureProcessScheduling(process.pid)))
				: undefined;
			const prototype = canAdopt
				? (prepared?.prototype ??
					(await this.topLevelPrototype(invocation, request, projection, undefined, scheduling)))
				: undefined;
			// Watch from before execution; post-exit hashes alone cannot establish what the process read.
			proof = executionDomainProof(ready.collector, options.sourceRoot);
			if (proof.reason) throw new Error(proof.reason);
			const validationCache = createSharedValidationCache();
			recording = ready.collector.open();
			trace = traceTail(executionRecords(recording.trace()), request.cwd);
			const command = recording.launch([invocation.shell, ...shellArguments(invocation, request.command)]);
			const began = performance.now();
			let outputEndpoints: readonly [string, string] | undefined;
			const replayed = new Map<number, ReplayedActorChild>();
			let finalTraceSource: TraceTail = trace;
			const actorScope = nativeObs?.scope ?? request.scope;
			const canPublishCompleted = Boolean(actorScope) || speculativeConfig().processReuse.persistCompletedCertificates;
			const mayIntercept =
				canAdopt ||
				learning ||
				this.hasReusableWork ||
				(await this.store.mayHaveCertificates(undefined, request.signal));
			let ended = began;
			const maxRecordedChildren = speculativeConfig().processReuse.learnedLaunches;
			let recordedPending = 0;
			let recordedAttempts = 0;
			const recordedChildren: Array<{
				readonly pid: number;
				readonly prototype: ExecPrototype | (() => Promise<ExecPrototype | undefined>);
				readonly image: Awaited<ReturnType<typeof inspectHeldExecProcess>>;
				readonly installed: { dev: bigint; ino: bigint };
				readonly clock: HeldExecClock;
			}> = [];
			if (mayIntercept) {
				const boundary = await this.heldBoundary();
				if (this.store.knownFilterFast(request.signal) === undefined)
					await this.store.mayHaveCertificates(undefined, request.signal).catch(() => false);
				const nativeScope = actorScope;
				const native = this.nativeObservation(
					options.sourceRoot,
					nativeScope,
					request.signal,
				);
				const safeRealpath = (target: string) => {
					try { return realpathSync(target); } catch { return target; }
				};
				const dispatcherExecutable = safeRealpath(ready.dispatcher);
				const collectorExecutable = safeRealpath(command[0]!);
				const shellExecutable = safeRealpath(invocation.shell);
				let rootPid: number | undefined;
				let rootShellContinued = false;
				const isPublishableOutputEndpoints = (endpoints: readonly string[]): boolean =>
					endpoints.every((name) => name === "/dev/null" || /^(socket|pipe):\[\d+\]$/.test(name) || /^file:\d+:\d+$/.test(name));
				// Defer child BPF/file analysis until the command exits so held-exec decisions never stall concurrent children.
				const record: ActorImageRecorder | undefined = canAdopt
					? (pid, child, image, installed, clock) => {
							if (
								(pid === rootPid && image.executable === shellExecutable) ||
								replayed.has(pid) ||
								!isPublishableOutputEndpoints(image.context.outputEndpoints)
							)
								return;
							const entry = { pid, prototype: child, image, installed, clock };
							if (recordedChildren.length < maxRecordedChildren) {
								recordedChildren.push(entry);
								return;
							}
							const durationMs = clock.completedAt - clock.startedAt;
							let shortestIndex = -1;
							let shortestDuration = durationMs;
							for (let i = 0; i < recordedChildren.length; i++) {
								const d = recordedChildren[i]!.clock.completedAt - recordedChildren[i]!.clock.startedAt;
								if (d < shortestDuration) {
									shortestDuration = d;
									shortestIndex = i;
								}
							}
							if (shortestIndex >= 0) recordedChildren[shortestIndex] = entry;
						}
					: undefined;
				let syncLocalIntercept = () => {};
				const skipRootHelper = (pid: number): boolean => {
					rootPid ??= pid;
					if (pid !== rootPid || rootShellContinued) return false;
					let exe: string | undefined;
					try {
						exe = readlinkSync(`/proc/${pid}/exe`);
					} catch {
						exe = undefined;
					}
					if (exe === dispatcherExecutable || exe === collectorExecutable) return true;
					if (exe === shellExecutable) {
						rootShellContinued = true;
						return true;
					}
					return false;
				};
				const wrapRecorded = async <Value extends HeldExecDecision | undefined>(
					run: (activeRecord: ActorImageRecorder | undefined) => Value | Promise<Value>,
				): Promise<Value> => {
					const canRecord = Boolean(record) && recordedAttempts + recordedPending < maxRecordedChildren;
					if (canRecord) {
						recordedPending++;
						syncLocalIntercept();
					}
					let holdRecordedSlot = false;
					let countedAttempt = false;
					try {
						const decision = await run(canRecord ? record : undefined);
						if (decision && decision.kind === "continue" && canRecord) {
							if (decision.observeCompletion) {
								holdRecordedSlot = true;
								const done = decision.observeCompletion;
								return {
									...decision,
									observeCompletion: async (...args) => {
										try {
											await done(...args);
										} finally {
											recordedPending--;
											recordedAttempts++;
											syncLocalIntercept();
										}
									},
								} as Value;
							}
							countedAttempt = true;
						}
						return decision;
					} finally {
						if (canRecord && !holdRecordedSlot) {
							recordedPending--;
							if (countedAttempt) recordedAttempts++;
						}
						syncLocalIntercept();
					}
				};
				const runHeldDecision = (held: HeldExecProcess, preBarrier: boolean): Promise<HeldExecDecision> => {
					if (skipRootHelper(held.pid)) return Promise.resolve({ kind: "continue" as const });
					let replayedInfo: ReplayedActorChild | undefined;
					return wrapRecorded(async (activeRecord) => {
						const decision = await this.decideHeldExec(
							held,
							held.scope,
							activeRecord,
							channel?.identity,
							(info) => {
								replayedInfo = info;
							},
							record,
							preBarrier,
							proof,
							validationCache,
						);
						if (decision.kind !== "replay") return decision;
						return {
							...decision,
							adopted: () => {
								const out = decision.adopted?.();
								if (replayedInfo) replayed.set(held.pid, replayedInfo);
								return out;
							},
						};
					});
				};
				output = await this.withDynamicInterceptAll(
					boundary,
					nativeObs,
					nativeScope,
					() =>
						this.isLearningHeldExec(nativeObs, nativeScope) ||
						(Boolean(record) && recordedAttempts + recordedPending < maxRecordedChildren),
					(sync) => {
						syncLocalIntercept = sync;
						return boundary.trace(
							{
								...native,
								descriptors: true,
								useFilter: true,
								probe: (held) => runHeldDecision(held, true),
								decide: (held) => runHeldDecision(held, false),
							},
							() => {
								started = true;
								return runSpawn([ready.dispatcher, "--output-channel=3", ...command], {
									...request,
									held: true,
									streamBeyondCaptureLimit: true,
									onOutputEndpoints: (endpoints) => {
										outputEndpoints = endpoints;
									},
									...(invocation.commandTransport === "stdin" ? { stdin: Buffer.from(request.command) } : {}),
								});
							},
						);
					},
				);
				ended = performance.now();
			} else {
				output = await LinuxHeldExecBoundary.command(() => {
					started = true;
					return runSpawn([ready.dispatcher, "--output-channel=3", ...command], {
						...request,
						held: false,
						streamBeyondCaptureLimit: true,
						onOutputEndpoints: (endpoints) => {
							outputEndpoints = endpoints;
						},
						...(invocation.commandTransport === "stdin" ? { stdin: Buffer.from(request.command) } : {}),
					});
				});
				ended = performance.now();
			}
			const activeTrace = trace;
			const pubGate = { prioritized: false, prioritize: Promise.withResolvers<void>() };
			const yieldToForeground = async () => {
				if (pubGate.prioritized || !hasForegroundWork()) return;
				await new Promise<void>((resolve) => setImmediate(resolve));
			};
			const finishObservation = async () => {
			await yieldToForeground();
			const platformFingerprint = prototype?.platformFingerprint ?? (await this.resolvePlatformFingerprint());
			const snapshotTrace = (recordedChildren.length || canAdopt) && !publishSignal.aborted ? await activeTrace.read() : undefined;
			if (snapshotTrace) finalTraceSource = { ...activeTrace, read: () => Promise.resolve(snapshotTrace) };
			const readsWorkspace = (obs: ExecutionObservation) =>
				Boolean(files) && obs.paths.some((input) => input.role !== "metadata" && !input.lookupFailure && pathContains(options.sourceRoot, input.path));
			const verifyEphemeralPaths = async (
				candidates: Set<string> | undefined,
				readView?: FilesystemReadView,
			): Promise<Set<string> | undefined> => {
				if (!candidates) return undefined;
				if (!candidates.size) return candidates;
				if (!readView) return undefined;
				for (const target of candidates) {
					if (candidates.has(path.posix.dirname(target))) continue;
					try {
						await readView.stat(target, false);
						return undefined;
					} catch (error) {
						if (!missing(error)) return undefined;
					}
				}
				return candidates;
			};
			const commitView = async (view?: FilesystemReadView, cache?: ActorDependencyCaptureCache) => {
				const writesByPid = new Map<number, number>();
				const stableDevices = speculativeConfig().processReuse.stableDevices;
				if (snapshotTrace) {
					for (const write of snapshotTrace.writes) {
						if (write.pid === undefined) continue;
						const realWrite =
							Boolean(write.paths?.length) &&
							write.paths!.some(
								(target) =>
									!stableDevices.includes(target) &&
									!/^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target),
							);
						if (realWrite) writesByPid.set(write.pid, Math.max(writesByPid.get(write.pid) ?? -Infinity, write.at));
					}
				}
				await yieldToForeground();
				const wholeEphemeral =
					canAdopt && output!.captureComplete !== false && writesByPid.size > 0 && snapshotTrace
						? await verifyEphemeralPaths(await findEphemeralSubtreeWrites(snapshotTrace, stableDevices, undefined, publishSignal), view)
						: undefined;
				const captureWholeOutput =
					canAdopt && output!.captureComplete !== false && (writesByPid.size === 0 || Boolean(wholeEphemeral));
				const wholeObservationPromise = (async () => {
					let obs = await observeExecution(finalTraceSource, invocation.shell, request.cwd, {
						platformFingerprint,
						scheduling,
						...(captureWholeOutput ? { captureOutput: true as const } : {}),
						...(wholeEphemeral?.size ? { ephemeralPaths: wholeEphemeral } : {}),
						outputEndpoints,
						controlledSocket: channel?.socket,
						guardFilesystemSemanticsWithin: [options.sourceRoot],
					});
					if (captureWholeOutput) obs = verifyProcessOutput(obs, output!.output);
					return channel && obs.controlledSocketUsed ? channel.observe(obs) : obs;
				})();
				const collectSafeReplayed = (
					pids: Iterable<number>,
					selfPid: number | undefined,
					parentEndpoints: readonly [string, string] | undefined,
					ephemeralPaths?: ReadonlySet<string>,
				): ReplayedActorChild[] | undefined => {
					const items: ReplayedActorChild[] = [];
					for (const pid of pids) {
						const info = replayed.get(pid);
						if (!info) continue;
						if (
							pid === selfPid ||
							info.hasWorkspaceEffects ||
							(parentEndpoints &&
								info.outputEndpoints.some((ep) => ep !== "/dev/null" && parentEndpoints.includes(ep))) ||
							(ephemeralPaths?.size && info.dependencies.some((dep) => ephemeralPaths.has(dep.path)))
						)
							return undefined;
						items.push(info);
					}
					return items;
				};
				const preparedCertificates: PreparedActorProcess[] = [];
				if (snapshotTrace && recordedChildren.length && !publishSignal.aborted) {
					const subtreeHasWrites = (
						rootPid: number,
						start: number,
						rootEvents: readonly { readonly child?: number; readonly at: number }[],
					): boolean => {
						const startAt = rootEvents[start]?.at ?? -Infinity;
						const rootWrite = writesByPid.get(rootPid);
						if (rootWrite !== undefined && rootWrite >= startAt) return true;
						const stack: number[] = [];
						for (let i = start; i < rootEvents.length; i++) {
							const child = rootEvents[i]!.child;
							if (child !== undefined) stack.push(child);
						}
						const seen = new Set<number>([rootPid]);
						while (stack.length) {
							const pid = stack.pop()!;
							if (seen.has(pid)) continue;
							seen.add(pid);
							if (writesByPid.has(pid)) return true;
							for (const rec of snapshotTrace.journal(pid) ?? [])
								if (rec.child !== undefined) stack.push(rec.child);
						}
						return false;
					};
					const preparedChildren = await mapFilesystem(
						recordedChildren,
						async (entry): Promise<PreparedActorProcess | undefined> => {
							if (publishSignal.aborted || replayed.has(entry.pid)) return undefined;
							await yieldToForeground();
							if (publishSignal.aborted || replayed.has(entry.pid)) return undefined;
							try {
								const events = snapshotTrace.journal(entry.pid);
								const endpoints = entry.image.context.outputEndpoints;
								if (
									!events ||
									!endpoints.every(
										(name) => name === "/dev/null" || /^(socket|pipe):\[\d+\]$/.test(name) || /^file:\d+:\d+$/.test(name),
									)
								)
									return undefined;
								const start = installedImageStart(events, entry.installed);
								const terminal = events.at(-1);
								if (
									start < 0 ||
									terminal?.name !== "terminated" ||
									terminal.result === undefined ||
									(terminal.result & 127) !== 0 ||
									events.slice(0, start).some((event) => event.name === "terminated")
								)
									return undefined;
								const hasWrites = subtreeHasWrites(entry.pid, start, events);
								let childEphemeral: Set<string> | undefined;
								if (hasWrites) {
									childEphemeral = await verifyEphemeralPaths(
										await findEphemeralSubtreeWrites(snapshotTrace, stableDevices, { pid: entry.pid, start }, publishSignal, endpoints),
										view,
									);
									if (!childEphemeral) {
										if (canPublishCompleted)
											this.setError(undefined, "actor_child_unpublished:unsealed_writes", "tainted");
										return undefined;
									}
								}
								let observed = await observeExecution(finalTraceSource, entry.image.executable, entry.image.cwd, {
									execution: { pid: entry.pid, start },
									captureOutput: true,
									...(childEphemeral?.size ? { ephemeralPaths: childEphemeral } : {}),
									outputEndpoints: endpoints,
									outputFlags: entry.image.outputFlags ?? [0, 0],
									platformFingerprint,
									scheduling: entry.image.context.scheduling,
									controlledSocket: channel?.socket,
									guardFilesystemSemanticsWithin: [options.sourceRoot],
								});
								const safeReplayed = collectSafeReplayed(observed.pids ?? [], entry.pid, endpoints, childEphemeral);
								if (!safeReplayed) return undefined;
								if (channel && observed.controlledSocketUsed) observed = await channel.observe(observed);
								if (!canPublishActorObservation(observed)) {
									if (canPublishCompleted)
										this.setError(undefined, `actor_child_unpublished:${actorUnpublishedReasons(observed).join(",")}`, "tainted");
									if (observed.taints.some((t) => t === "unsupported_syscall" || t === "network" || t === "ipc")) {
										const child = typeof entry.prototype === "function" ? await entry.prototype() : entry.prototype;
										if (child) this.recordUnadoptableTaint(processWeakKey(child), observed.taints, observed.unsupportedSyscalls);
									}
									return undefined;
								}
								if (!canPublishCompleted) return undefined;
								const child = typeof entry.prototype === "function" ? await entry.prototype() : entry.prototype;
								if (!child) return undefined;
								const childFiles = readsWorkspace(observed)
									? await this.captureActorFiles(observed, options.sourceRoot, files!, proof!, true, view, actorWorkspaceFiles)
									: undefined;
								return await this.prepareActorProcess(
									child, observed, { kind: "code", code: terminal.result >> 8 },
									new TimelineInterval(entry.clock.startedAt, entry.clock.completedAt),
									proof!, publishSignal, childFiles, false, view, cache, childEphemeral, safeReplayed,
								);
							} catch (error) {
								this.setError(undefined, `actor_child:${errorMessage(error)}`);
								return undefined;
							}
						},
						publishSignal,
					);
					for (const item of preparedChildren) if (item) preparedCertificates.push(item);
				}
				const observation = await wholeObservationPromise;
				const wholeReplayed = collectSafeReplayed(observation.pids ?? [], undefined, outputEndpoints, wholeEphemeral);
				const willAttemptPublish =
					canAdopt && canPublishCompleted && Boolean(prototype) && output!.captureComplete !== false && wholeReplayed !== undefined;
				const hasWorkspaceInputs = Boolean(files) && (actorWorkspaceFiles.size > 0 || readsWorkspace(observation));
				await yieldToForeground();
				const workspaceFiles = hasWorkspaceInputs
					? await this.captureActorFiles(
							observation, options.sourceRoot, files!, proof!,
							willAttemptPublish && canPublishActorObservation(observation), view, actorWorkspaceFiles,
						).catch((error) => {
							this.setError(undefined, `actor_whole:${errorMessage(error)}`);
							return undefined;
						})
					: undefined;
				if (willAttemptPublish && (!hasWorkspaceInputs || workspaceFiles !== undefined)) {
					try {
						const preparedWhole = await this.prepareActorProcess(
							prototype!, observation, exitOutcome(output!), new TimelineInterval(began, ended),
							proof!, publishSignal, workspaceFiles, true, view, cache, wholeEphemeral, wholeReplayed,
						);
						if (preparedWhole) preparedCertificates.push(preparedWhole);
					} catch (error) {
						this.setError(undefined, `actor_whole:${errorMessage(error)}`);
					}
				}
				if (preparedCertificates.length || (hasWorkspaceInputs && files)) {
					await yieldToForeground();
					let publishedAny = false;
					const persistCompleted = speculativeConfig().processReuse.persistCompletedCertificates;
					await this.store.withPublication(async () => {
						if (hasWorkspaceInputs && files) await this.publishFileInputs(files, undefined, view);
						for (const item of preparedCertificates) {
							const journal: OrderedEffectEvent[] = [];
							await this.appendOutputJournal(journal, item.observation.output ?? []);
							if (channel && item.observation.controlledSocketUsed) await channel.validate();
							if (!item.validate()) continue;
							const certInput: import("./provenance-certificate.ts").ProcessCertificateInput = {
								prototype: item.prototype,
								producer: {
									observer: { provider: "execution_domain", fingerprint: OBSERVER_FINGERPRINT },
									execution: { authority: "actor" },
								},
								dependencyCertificate: { complete: true, dependencies: item.dependencies, taints: item.taints },
								result: {
									replayProfile: "buffered_noninteractive",
									journal,
									exit: item.exit,
									streamMetadataObserved: item.observation.streamMetadataObserved,
									stderrMetadataObserved: item.observation.stderrMetadataObserved,
									...(item.observation.outputStatusFlags ? { outputStatusFlags: item.observation.outputStatusFlags } : {}),
									observedProcessMs: item.computation.completedAt - item.computation.startedAt,
									computation: TimelineInterval.serialize(item.computation),
								},
							};
							const allowByteStream = !item.whole;
							const sealed = sealProcessCertificate(certInput);
							const byteStreamSealed = this.projectedCertificate(certInput, "byteStream", allowByteStream);
							const silentStderrSealed =
								this.projectedCertificate(certInput, "silentStderr", allowByteStream) ??
								this.projectedCertificate(certInput, "exactStdoutSilentStderr", allowByteStream);
							if (!this.recordObservedStability(sealed, [byteStreamSealed, silentStderrSealed])) continue;
							let admittedLive = false;
							if (actorScope) {
								admittedLive = await this.handoffs.admitCompleted({
									key: sealed.weakKey,
									executablePath: item.prototype.executablePath,
									scope: actorScope,
									input: certInput,
									computation: item.computation,
									commandKey: processCommandKey(item.prototype.executablePath, item.prototype.argvDigest),
									aliasKey: byteStreamSealed?.weakKey,
									silentStderrKey: silentStderrSealed?.weakKey,
									signal: publishSignal,
									sealed,
									byteStreamCandidate: byteStreamSealed,
									silentStderrCandidate: silentStderrSealed,
								});
							}
							let persisted = false;
							if (persistCompleted) {
								const toPersist = silentStderrSealed ?? byteStreamSealed ?? sealed;
								persisted = await this.planner.publishCompleted(toPersist, acceptedReplayTaints());
							}
							if (admittedLive || persisted) {
								publishedAny = true;
								this.add(undefined, item.whole ? "wholeCommandPublished" : "published");
							}
						}
					});
					if (publishedAny) this.syncHeldExecFilter();
				}
			};
			if (recordedChildren.length || canAdopt || Boolean(files)) {
				await withActorReadView((view, cache) => commitView(view, cache));
			} else {
				await commitView();
			}
			};
			if (output && !request.signal?.aborted && !this.disposal) {
				handedOff = true;
				const releaseChannel = channel?.retain();
				const ownedProof = proof;
				const ownedRecording = recording;
				const ownedTrace = trace;
				const ownedFiles = files;
				this.pendingActorPublicationGates.add(pubGate);
				const pubTask = withRetainedFilesystemReadView(() => finishObservation())
					.catch((error) => {
						this.setError(undefined, `actor_observation:${errorMessage(error)}`);
					})
					.finally(async () => {
						actorDepCache = undefined;
						releaseChannel?.();
						ownedProof?.close();
						ownedRecording?.close();
						await Promise.resolve(ownedTrace?.[Symbol.asyncDispose]()).catch(() => undefined);
						await Promise.resolve(ownedFiles?.[Symbol.asyncDispose]()).catch(() => undefined);
						this.pendingActorPublicationGates.delete(pubGate);
					});
				void this.actorPublications.track(pubTask);
			} else {
				pubGate.prioritized = true;
				pubGate.prioritize.resolve();
				await finishObservation();
			}
		} catch (error) {
			this.setError(undefined, `actor_observation:${errorMessage(error)}`);
			if (started && !output) throw error;
		} finally {
			if (!handedOff) {
				actorDepCache = undefined;
				proof?.close();
				recording?.close();
				await Promise.resolve(trace?.[Symbol.asyncDispose]()).catch(() => undefined);
				await Promise.resolve(files?.[Symbol.asyncDispose]()).catch(() => undefined);
			}
		}
		return output ? { exitCode: output.code } : undefined;
		});
	}
	private async prepareActorProcess(
		prototype: ExecPrototype,
		observation: ExecutionObservation,
		exit: ExitOutcome,
		computation: TimelineInterval,
		proof: ReturnType<typeof executionDomainProof>,
		signal: AbortSignal | undefined,
		files?: ReadonlyMap<string, BorrowedFileDigest>,
		whole = false,
		readView?: FilesystemReadView,
		depCache?: ActorDependencyCaptureCache,
		ephemeralPaths?: ReadonlySet<string>,
		extraReplayed?: readonly ReplayedActorChild[],
	): Promise<PreparedActorProcess | undefined> {
		const reasons = actorUnpublishedReasons(observation);
		if (!observation.complete || reasons.length) {
			this.recordUnadoptableTaint(processWeakKey(prototype), observation.taints);
			this.setError(undefined, `actor_${whole ? "command" : "child"}_unpublished:${reasons.join(",")}`, "tainted");
			return undefined;
		}
		if (observation.paths.length > speculativeConfig().processReuse.maxObservedInputs) {
			this.setError(undefined, `actor_${whole ? "command" : "child"}_unpublished:observed_inputs_limit`, "tainted");
			return undefined;
		}
		const captured = await captureActorDependencies(
			observation,
			sensitivePaths(this.options.storeRoot, this.options.deniedPaths),
			signal,
			files,
			readView,
			depCache,
		);
		let dependencies = captured.dependencies;
		let taints = captured.taints;
		if (extraReplayed?.length) {
			const merged = new Map<string, DynamicDependency>(
				dependencies.map((dep) => [dynamicDependencyIdentity(dep), dep]),
			);
			const extraDeps = new Map<string, DynamicDependency>();
			const mergedTaints = new Set<ProvenanceTaint>(taints);
			for (const child of extraReplayed) {
				for (const taint of child.taints) mergedTaints.add(taint);
				for (const dep of child.dependencies) {
					const key = dynamicDependencyIdentity(dep);
					const next = mergeDynamicDependency(merged.get(key), dep);
					if (next === "conflict") return undefined;
					merged.set(key, next);
					extraDeps.set(key, next);
				}
			}
			const recheck = await validateDynamicDependencyCertificate(
				{ complete: true, dependencies: [...extraDeps.values()], taints: [] },
				{ signal, readView, failFast: true },
			);
			if (recheck.status !== "valid") return undefined;
			dependencies = [...merged.values()];
			taints = [...mergedTaints];
		}
		const lateTaints = taints.filter((taint) => !acceptedReplayTaints().includes(taint));
		if (lateTaints.length) {
			this.setError(undefined, `actor_${whole ? "command" : "child"}_unpublished:${lateTaints.join(",")}`, "tainted");
			return undefined;
		}
		const validate = proof.seal(dependencies, (target) => target, ephemeralPaths);
		if (!validate()) return undefined;
		return { prototype, observation, exit, computation, dependencies, taints, validate, whole };
	}
	private async captureActorFiles(
		observation: ExecutionObservation,
		root: string,
		files: ResourceObjectInputs,
		proof: ReturnType<typeof executionDomainProof>,
		sealDependencies = true,
		readView?: FilesystemReadView,
		existing?: Map<string, BorrowedFileDigest>,
	) {
		const captured = new Map<string, BorrowedFileDigest>();
		const denied = sensitivePaths(this.options.storeRoot, this.options.deniedPaths);
		const inputs = observation.paths.filter((input) => input.role !== "metadata" && !input.lookupFailure && pathContains(root, input.path));
		if (!sealDependencies && inputs.length > speculativeConfig().processReuse.maxObservedInputs) return captured;
		return withFilesystemReadView(readView, async (view) => {
			if (inputs.length) {
				const named = await mapFilesystem(inputs, async (input) => {
					try {
						const { stat, resolvedPath } = await view.statWithPath(input.path, true);
						const target = resolvedPath ?? (await view.realpath(input.path));
						if (!pathContains(root, target) || denied.some((dir) => pathContains(dir, target))) return;
						if (stat.isFile() && stat.size <= BigInt(speculativeConfig().filesystem.maxReadBytes))
							return { target, stat, role: input.role as DependencyRole };
					} catch { this.store.signal.throwIfAborted(); }
				}, this.store.signal);
				const seen = new Set<string>();
				const unique = named.filter((item): item is NonNullable<typeof item> => {
					if (!item || seen.has(item.target)) return false;
					seen.add(item.target);
					return true;
				});
				let budget = files.remainingBytes;
				let entryBudget = files.remainingEntries;
				const values = await mapFilesystem(unique, async ({ target, stat, role }) => {
					try {
						const prior = existing?.get(target);
						let file: BorrowedFileDigest | undefined =
							prior && sameFilesystemIdentity(stat, prior.stat)
								? prior
								: await files.borrowDigest(target, stat, files.contents, view);
						if (!file) {
							if (!sealDependencies && entryBudget <= 0) return;
							const bytes = Number(stat.size);
							if (bytes > budget) return;
							budget -= bytes;
							if (!sealDependencies) entryBudget--;
							file = await captureFileContent(target, bytes, files.contents, { stat, realPath: target, view });
						}
						const digest = file.content ? contentDigest(file.content) : (`sha256:${file.hash}` as Sha256Digest);
						const dependency = { kind: "file", path: target, role, contentDigest: digest } as const;
						return { target, file, dependency };
					} catch { this.store.signal.throwIfAborted(); }
				}, this.store.signal);
				const candidates = values.filter((item): item is NonNullable<typeof item> => item !== undefined);
				for (const { target, file } of candidates) {
					files.remember(target, file);
					existing?.set(target, file);
				}
				if (sealDependencies) {
					// Isolate changes without repeating every pathname walk for a single racing file.
					const admit = (group: typeof candidates) => {
						if (!group.length) return;
						if (proof.seal(group.map((item) => item.dependency), (name) => name)()) {
							for (const { target, file } of group) captured.set(target, file);
						} else if (group.length > 1) {
							const middle = Math.ceil(group.length / 2);
							admit(group.slice(0, middle));
							admit(group.slice(middle));
						}
					};
					admit(candidates);
				}
			}
			return captured;
		});
	}
	private async publishFileInputs(
		files: ResourceObjectInputs,
		session?: ActiveSession,
		readView?: FilesystemReadView,
	) {
		this.add(session, "fileInputHits", files.hits);
		this.add(session, "fileInputsPublished", await TimelineInterval.outside(() => files.publish(readView).catch(() => 0)));
	}
	fileInputs(workspace: string, signal: AbortSignal, lookup?: ExecutionResourceContext["inputs"]) {
		const limits = this.configuration.current.runtime;
		return limits.resourceCacheMaxEntries && limits.resourceCacheMaxBytes
			? new ResourceObjectInputs(workspace, this.store, signal, lookup, limits.resourceCacheMaxEntries)
			: undefined;
	}
	async open(
		input: Pick<
			ExecutionResourceContext,
			"onOperationAdopted" | "acceptOperationScope" | "onUnadoptable" | "onActorWait"
		> & {
			readonly adoptable?: boolean;
			readonly inputs?: ResourceObjectInputs;
			readonly takeInputs?: () => ResourceObjectInputs | undefined;
			readonly sourceRoot: string;
			readonly workspace: SandboxWorkspaceContext;
			readonly invocation: ToolProcessInvocation | ProcessExecutionBinding;
			readonly scope?: ExecutionScope;
			readonly signal?: AbortSignal;
		},
	): Promise<LinuxProcessSession> {
		return this.withProducer(async (): Promise<LinuxProcessSession> => {
			const { session, ready, readyAt, controller } = await this.allocateSession(input);
			type SessionPhase =
				| { readonly kind: "idle" }
				| { readonly kind: "active"; readonly boundary: "tool" | "operation"; dispatch?: Promise<void> }
				| {
						readonly kind: "sealing";
						readonly dispatch?: Promise<void>;
						readonly promise: Promise<readonly SandboxWorkspaceChange[]>;
				  };
			let phase: SessionPhase = { kind: "idle" };
			this.producers++;
			const setAdmission = (next: SessionAdmissionState) => {
				const previous = session.sealing.admission;
				if (previous.kind === "verified" && (next.kind !== "verified" || next.proof !== previous.proof))
					previous.proof.close();
				session.sealing.admission = next;
			};
			const execute = <Value>(
				kind: "tool" | "operation",
				operation: () => Promise<Value>,
			): Promise<Value> => {
				if (
					session.lifecycle.sealed ||
					phase.kind === "sealing" ||
					(phase.kind === "active" && (phase.boundary === "operation" || phase.boundary !== kind))
				)
					return Promise.reject(new Error("process session execution boundary is already consumed"));
				if (phase.kind === "idle") phase = { kind: "active", boundary: kind };
				const activePhase = phase;
				return session.lifecycle.admit(() =>
					measureProcess(session, async () => {
						session.signal?.throwIfAborted();
						const dispatchStartedAt = performance.now();
						// Bound operations can launch reusable children too; interception excludes their own image below.
						await (activePhase.dispatch ??= this.createProcessInterposition(session, ready).then(
							async (interposition) => {
								session.signal?.throwIfAborted();
								session.interposition = interposition;
								const dispatch = new TimelineInterval(dispatchStartedAt, performance.now());
								const computation = new TimelineInterval(
									creation.startedAt,
									dispatch.completedAt,
									[ownedDependency(creation), ownedDependency(dispatch)],
									[],
								);
								TimelineInterval.group(computation, session);
								// Only recorded preparation cuts its caller's clock; work between creation and dispatch belongs to that caller.
								session.preparation = { computation, shared: [creation, dispatch] };
								session.computations.push({ ...session.preparation, owned: true });
							},
						));
						session.sealing.privateSince ??= Date.now();
						await (session.sealing.transaction ??= session.workspace.transactions.begin({ enclosing: true }));
						return operation();
					}),
				);
			};
			const creation = new TimelineInterval(readyAt, performance.now());
			const validateController = new AbortController();
			let validating: Promise<ResourceValidation> | undefined;
			const currentAdmission = () => session.sealing.admission;
			const admissionFailure = (
				status: "stale" | "indeterminate",
				code: string,
				detail?: string,
				metrics = zeroValidationMetrics(),
			): ResourceValidation => ({
				status,
				cause: detail === undefined ? cause("freshness", code) : { stage: "freshness", code, detail },
				metrics,
			});
			const inspectAdmission = async (): Promise<ResourceValidation> => {
				const initial = currentAdmission();
				if (initial.kind === "disposed") return admissionFailure("indeterminate", "process_session_disposed");
				try {
					ready.collector.check();
				} catch (error) {
					return admissionFailure("indeterminate", "execution_domain_unavailable", errorMessage(error));
				}
				if (initial.kind === "verified") {
					if (initial.valid()) return { ...initial.result, metrics: zeroValidationMetrics() };
					setAdmission({ kind: "unverified" });
				}
				const evidence = session.sealing.topLevelEvidence;
				const paths =
					evidence?.dependencies.flatMap((dependency) =>
						"path" in dependency
							? [
									dependency.path,
									...(dependency.kind === "file"
										? (dependency.aliases ?? [])
										: dependency.kind === "symlink"
											? [path.resolve(path.dirname(dependency.path), dependency.target)]
											: []),
								]
							: [],
					) ?? [];
				const proof = executionDomainProof(ready.collector, session.sourceRoot);
				try {
					const currentMounts = readFileSync("/proc/self/mountinfo", "utf8");
					if (
						mountTopologyChanged(session.sourceMounts, currentMounts, [session.sourceRoot], true) ||
						mountTopologyChanged(session.sourceMounts, currentMounts, paths)
					)
						return admissionFailure("stale", "source_mount_policy_changed");
					const result = await validateTransferredProcessEvidence(
						evidence,
						session.incompleteReasons,
						await session.hostReads,
						validateController.signal,
					).catch((error: unknown) => {
						if (validateController.signal.aborted || currentAdmission().kind === "disposed")
							return admissionFailure("indeterminate", "process_session_disposed");
						throw error;
					});
					if (result.status !== "valid") return result;
					if (currentAdmission().kind === "disposed")
						return admissionFailure("indeterminate", "process_session_disposed");
					const valid = proof.seal(evidence!.dependencies, (target) => target);
					if (!valid())
						return admissionFailure("stale", "process_inputs_changed_during_admission", proof.reason, result.metrics);
					// The session owns both this proof and the prepared result; its final commit
					// rechecks continuity instead of repeating the same dependency reads.
					setAdmission({ kind: "verified", proof, valid, result });
					return result;
				} finally {
					const settled = currentAdmission();
					if (settled.kind !== "verified" || settled.proof !== proof) proof.close();
				}
			};
			const validate = () =>
				(validating ??= inspectAdmission().finally(() => {
					validating = undefined;
				}));
			const clearExecutionState = () => {
				// Release execution-time trace journals, workspace snapshots, and walk caches once execution ends;
				// post-seal validation only reads topLevelEvidence, incompleteReasons, sourceMounts, and hostReads.
				session.metadata.clear();
				session.sealing.capture = undefined;
				session.sealing.transaction = undefined;
				session.hostFileCache.clear();
				session.inputProofs = undefined;
				session.inputs = undefined;
				session.pendingCertificates.clear();
				session.liveAdoptability.clear();
				session.descendantUnadoptable.length = 0;
				session.outputs.nested.clear();
				for (const writer of [...session.writers]) {
					if (writer.owner === session.token) session.writers.delete(writer);
				}
			};
			const publishBackgroundInputs = (files: ResourceObjectInputs): boolean => {
				const owned = input.takeInputs?.();
				if (!owned) return false;
				this.add(session, "fileInputHits", files.hits);
				const publishSignal = this.actorPublicationController.signal;
				void this.actorPublications.track(
					Promise.resolve()
						.then(() => TimelineInterval.outside(() => owned.publish(undefined, publishSignal).catch(() => 0)))
						.then((count) => {
							if (count > 0) this.add(session, "fileInputsPublished", count);
						})
						.catch(() => undefined)
						.finally(() => owned[Symbol.asyncDispose]()),
				);
				return true;
			};
			const publishPendingCertificates = () => {
				if (this.disposal || !session.pendingCertificates.size) return;
				const certs = [...session.pendingCertificates.values()];
				session.pendingCertificates.clear();
				const accepted = acceptedReplayTaints();
				const publishSignal = this.actorPublicationController.signal;
				void this.actorPublications.track(
					Promise.resolve()
						.then(async () => {
							let publishedAny = false;
							await this.store.withPublication(async () => {
								for (const cert of certs) {
									if (publishSignal.aborted) break;
									if (await this.planner.publishCompleted(cert, accepted).catch(() => false))
										publishedAny = true;
								}
							});
							if (publishedAny) this.syncHeldExecFilter();
						})
						.catch(() => undefined),
				);
			};
			const seal = (_changes: readonly SandboxWorkspaceChange[] = []) => {
				if (phase.kind !== "sealing") {
					const dispatch = phase.kind === "active" ? phase.dispatch : undefined;
					phase = {
						kind: "sealing",
						dispatch,
						promise: this.withProducer(() =>
							withRetainedFilesystemReadView(async () => {
								await session.lifecycle.drain();
								try {
									publishPendingCertificates();
									const external = await privateCommits(
										session,
										session.sealing.privateSince ?? 0,
										sessionWriters(session),
									);
									if (external.proof.kind === "incomplete")
										throw new Error(`unrepresentable writes outside the workspace: ${external.proof.reason}`);
									return [...(await sealSessionEvidence(session, external)), ...external.changes];
								} finally {
									try {
										if (session.inputs && !input.signal?.aborted) {
											if (!publishBackgroundInputs(session.inputs))
												await this.publishFileInputs(session.inputs, session);
										}
									} finally {
										clearExecutionState();
									}
								}
							}),
						),
					};
				}
				return phase.promise;
			};
			const result: LinuxProcessSession = {
				ownership: session.ownership,
				computationDependencies: () => Object.freeze([...session.computations]),
				executionBindings: () => orderedBindings(session.executionBindings),
				unadoptable: () => session.incompleteReasons.size > 0,
				evidenceBytes: () =>
					session.sealing.topLevelEvidence ? estimateStructuredBytes(session.sealing.topLevelEvidence) : 0,
				executor: {
					execute: (request) =>
						execute("tool", async () => {
							const { invocation } = session;
							if (!invocation) throw new Error("process session has no whole-tool invocation");
							if (session.lifecycle.sealed) throw new Error("Linux process session is closed");
							assertInvocationMatches(invocation, request);
							const physicalCwd = session.projection.toPhysical(path.resolve(request.cwd));
							if (
								!pathContains(session.sourceRoot, path.resolve(request.cwd)) ||
								!physicalCwd ||
								!pathContains(session.workspace.sandboxRoot, physicalCwd)
							)
								throw new Error("process cwd is unmapped");
							const environment = definedProcessEnvironment(request.environment);
							const { output: prototype, computation: preparation } = await TimelineInterval.outside(() =>
								TimelineInterval.measure(() =>
									this.topLevelPrototype(invocation, request, session.projection, environment, session.scheduling),
								),
							);
							this.add(session, "wholeCommandRequests");
							const result = await this.executeRequest(
								session,
								{
									argv0: invocation.shell,
									args: shellArguments(invocation, request.command),
									cwd: physicalCwd,
									environment,
									outputRoute: [1, 2],
								},
								invocation.shell,
								-session.metrics.wholeCommandRequests,
								{ prototype, preparation, outlet: request },
							);
							if (result.kind === "hit") for (const event of result.output ?? []) request.onData(event.data);
							return {
								exitCode: result.exit?.kind === "code" ? result.exit.code : null,
							};
						}),
				},
				executeBinding: (binding) =>
					withSubcomputeScope(() => execute("operation", async () => {
						const invocation = this.boundInvocation(binding, session.scope);
						if (
							invocation.sourceRoot !== session.sourceRoot ||
							(invocation.producer && !stableEqual(session.nestedProducer, invocation.producer))
						)
							throw new Error("process execution binding is unavailable in this scope");
						const {
							output: { request, executable, prototype },
							computation: preparation,
						} = await TimelineInterval.outside(() =>
							TimelineInterval.measure(() =>
								this.boundRequest(binding, invocation, session.projection, session.signal, true),
							),
						);
						const resultsBefore = session.preparedResults;
						this.add(session, "requests");
						const result = await this.executeRequest(
							session,
							request,
							executable,
							session.metrics.requests,
							{ prototype, preparation },
						);
						session.signal.throwIfAborted();
						if (
							!invocation.producer &&
							result.kind === "executed" &&
							result.reusable === false &&
							session.preparedResults === resultsBefore
						) {
							throw new Error(
								`bound process preparation produced no reusable result${session.metrics.lastError ? `: ${session.metrics.lastError}` : ""}`,
							);
						}
						return {
							output: result.output ?? [],
							exit: result.exit!,
						};
					})),
				metrics: () => Object.freeze({ ...session.metrics }),
				seal,
				validate,
				close: () =>
					session.lifecycle.close(async () => {
						const aborted = Boolean(input.signal?.aborted || controller.signal.aborted);
						controller.abort(new Error("Linux process session closed"));
						try {
							const activeDispatch = phase.kind === "idle" ? undefined : phase.dispatch;
							await activeDispatch?.catch(() => undefined);
							if (!aborted && phase.kind === "active") {
								await seal([]).catch(() => undefined);
							} else if (phase.kind !== "sealing") {
								await session.lifecycle.drain();
								if (!this.disposal) {
									publishPendingCertificates();
									if (session.inputs) publishBackgroundInputs(session.inputs);
								}
								const tx = await session.sealing.transaction?.catch(() => undefined);
								await tx?.abort(true).catch(() => undefined);
								clearExecutionState();
							}
						} finally {
							try {
								await session.resources.dispose();
							} finally {
								this.producers--;
							}
						}
					}),
				dispose: async () => {
					setAdmission({ kind: "disposed" });
					validateController.abort();
					try {
						await result.close();
					} finally {
						await validating?.catch(() => undefined);
						await session.hostReads?.then(
							(view) => view.close(),
							() => undefined,
						);
					}
				},
			};
			return result;
		});
	}
	private async allocateSession(input: Parameters<LinuxProcessReuseBackend["open"]>[0]) {
		if (this.disposal) throw new Error("Linux process backend is disposed");
		const ready = await TimelineInterval.outside(
			async () => (await TimelineInterval.collect(() => this.resolveReady())).output,
		);
		const readyAt = performance.now();
		input.signal?.throwIfAborted();
		const sourceRoot = path.resolve(input.sourceRoot);
		const sourceMounts = readFileSync("/proc/self/mountinfo", "utf8");
		if (
			input.workspace.metadataMounts !== undefined &&
			mountTopologyChanged(input.workspace.metadataMounts, sourceMounts, [sourceRoot], true)
		)
			throw new Error("source mount policy changed during workspace capture");
		const projection = new ExecutionPathProjection({
			sourceRoot,
			workspaceRoot: input.workspace.sandboxRoot,
		});
		const invocation = "environment" in input.invocation ? input.invocation : undefined;
		const bound =
			"environment" in input.invocation ? undefined : this.boundInvocation(input.invocation, input.scope);
		if (bound && bound.sourceRoot !== sourceRoot) throw new Error("bound process workspace changed");
		const token = randomBytes(32).toString("hex");
		const scheduling = forkedProcessScheduling(await captureProcessScheduling(process.pid));
		const processRoot = await mkdtemp(path.join(input.workspace.processRoot, "session-"));
		await using allocation = new LeaseScope();
		let committed = false;
		allocation.defer(() =>
			committed ? undefined : removeOwnedTree(processRoot).catch(() => undefined),
		);
		const boundary = await this.heldBoundary();
		const deniedPaths = sensitivePaths(this.options.storeRoot, this.options.deniedPaths).filter(
			(target) =>
				!pathContains(input.workspace.sandboxRoot, target) &&
				!pathContains(input.workspace.processRoot, target),
		);
		const producer = speculativeProducerProof(ready, deniedPaths, POLICY_ID);
		const nestedProducer = speculativeProducerProof(ready, deniedPaths, LEAF_POLICY_ID);
		const controller = new AbortController();
		const gitDirectory = await lstat(path.join(sourceRoot, ".git")).then(
			(info) => (info.isDirectory() ? path.join(sourceRoot, ".git") : undefined),
			() => undefined,
		);
		const domain = allocation.adopt(ready.collector.open(), (item) => item.close());
		const sessionSignal = AbortSignal.any([controller.signal, ...(input.signal ? [input.signal] : [])]);
		const releaseSuspension = registerBackgroundSuspension((paused) => {
			domain.freeze(paused);
		});
		if (sessionSignal.aborted) releaseSuspension();
		else sessionSignal.addEventListener("abort", releaseSuspension, { once: true });
		allocation.defer(() => {
			sessionSignal.removeEventListener("abort", releaseSuspension);
			releaseSuspension();
		});
		const upper = path.join(processRoot, "private", "writes", "upper");
		const metadata = executionRecords(domain.trace(ready.sandlock), upper);
		const workspaceDomain = input.workspace.structure.retain
			? allocation.adopt(ready.collector.open(), (item) => item.close())
			: undefined;
		const hostRoot = await lstat("/", { bigint: true });
		await mkdir(upper, { recursive: true });
		// Match host root's permission bits so sandlock's COW layer serves host / directly
		// unless the process explicitly chmods /, avoiding synthetic nlink/mtime drift on external writes.
		await chmod(upper, Number(hostRoot.mode & 0o7777n));
		domain.watch([path.join(processRoot, "private")]);
		if (workspaceDomain) allocation.defer(input.workspace.structure.retain!(workspaceDomain));
		const inputsRoot = path.join(processRoot, "private", "writes", "inputs");
		const knownInputInodes = new Map<string, string>();
		const privateStructure = allocation.adopt(
			new WorkspaceStructureCapture(
				upper,
				{
					exclude: [],
					internalLinks: async () => {
						const keys = await readdir(inputsRoot).catch(() => [] as string[]);
						const counts = new Map<string, number>();
						if (!keys.length) return counts;
						await mapFilesystem(keys, async (key) => {
							let object = knownInputInodes.get(key);
							if (object === undefined) {
								const info = await lstat(path.join(inputsRoot, key, "working"), { bigint: true }).catch(
									() => undefined,
								);
								if (!info?.isFile()) return;
								object = `${info.dev}:${info.ino}`;
								knownInputInodes.set(key, object);
							}
							counts.set(object, (counts.get(object) ?? 0) + 1);
						});
						return counts;
					},
					content: {
						pool: input.workspace.contents,
						maxFileBytes: speculativeConfig().processReuse.privateFileBytes,
						maxBytes: speculativeConfig().processReuse.privateTreeBytes,
					},
				},
				domain,
			),
			(item) => item.clear(),
		);
		const hostProof = allocation.adopt(executionDomainProof(ready.collector, sourceRoot), (proof) => proof.close());
		committed = true;
		const resources = allocation.move();
		const session = {
			token,
			promoted: capturePromotablePriority(),
			processRoot,
			sourceRoot,
			sourceMounts,
			projection,
			deniedPaths,
			producer,
			nestedProducer,
			boundary,
			scheduling,
			// The workspace's own repository stays read-only instead of exposing the snapshot's repository.
			...(gitDirectory ? { gitDirectory } : {}),
			adoptable: input.adoptable !== false,
			workspace: input.workspace,
			inputs: input.inputs,
			invocation,
			scope: snapshotExecutionScope(input.scope),
			interposition: undefined as string | undefined,
			restoredExecs: new RestoredExecReader(),
			controller,
			signal: sessionSignal,
			lifecycle: new RuntimeLifecycleLane(),
			ownership: new ProcessHandoffOwnership(input.onOperationAdopted, input.acceptOperationScope),
			// Completed reusable children and retained live frontiers produced by this preparation.
			preparedResults: 0,
			executionBindings: new Map<number, ProcessExecutionBinding>(),
			computations: [] as TimelineDependency[],
			// One physical session setup, shared by every result that depended on it.
			preparation: undefined as TimelineDependency | undefined,
			incompleteReasons: new Set<string>(),
			onUnadoptable: input.onUnadoptable,
			liveAdoptability: new Set<LiveRequestWatcher>(),
			descendantUnadoptable: [] as DescendantUnadoptable[],
			// Concurrent writers retain their live trace or settled writes for ownership attribution.
			writers: workspaceWriterRecords(input.workspace),
			fileEvidence: new WeakMap<object, SessionWriter>(),
			metrics: emptyWorldReuseMetrics() as MutableLinuxProcessReuseMetrics,
			// Children write into their parent's captured output sockets.
			outputs: {
				topLevel: undefined as readonly [string, string] | undefined,
				nested: new Set<readonly [string, string]>(),
			},
			sealing: {
				admission: { kind: "unverified" } as SessionAdmissionState,
				transaction: undefined as Promise<WorkspaceTransactionCapture> | undefined,
				capture: undefined as Promise<WorkspaceTransactionDelta> | undefined,
				topLevelEvidence: undefined as DynamicDependencyCertificate | undefined,
				privateSince: undefined as number | undefined,
				hostStartVersion: undefined as bigint | undefined,
			},
			hostProof,
			hostReads: undefined as Promise<FilesystemReadView> | undefined,
			hostFileCache: new Map<
				string,
				{
					readonly dependency: Extract<DynamicDependency, { kind: "file" }>;
					readonly dev: bigint;
					readonly ino: bigint;
					readonly observedVersion: bigint;
				}
			>(),
			pendingCertificates: new Map<Sha256Digest, ProcessProvenanceCertificate>(),
			inputProofs: sharedWalk((key: string) =>
				captureInputProof(path.join(processRoot, "private", "writes", "inputs", key)),
			) as ((key: string) => Promise<Awaited<ReturnType<typeof captureInputProof>>>) | undefined,
			domain,
			metadata,
			workspaceDomain,
			resources,
			privateStructure,
		};
		input.onActorWait?.((waitSignal) => {
			const stallMs = speculativeConfig().processReuse.joinStallMs;
			let lastActivity: { cpuUsec: bigint; processCount: number; sinceMs: number } | undefined;
			return watchLiveAdoptability(
				() => !waitSignal.aborted && !session.signal.aborted && session.incompleteReasons.size === 0,
				async () => {
					for (const watcher of [...session.liveAdoptability]) {
						const notice = await watcher.probe();
						if (notice) return markSessionUnadoptable(session, notice.reason, notice.scope), true;
					}
					if (stallMs > 0) {
						const current = session.domain.activity();
						if (!current || current.processCount <= 0) {
							lastActivity = undefined;
						} else {
							const now = performance.now();
							if (
								!lastActivity ||
								lastActivity.cpuUsec !== current.cpuUsec ||
								lastActivity.processCount !== current.processCount
							) {
								lastActivity = {
									cpuUsec: current.cpuUsec,
									processCount: current.processCount,
									sinceMs: now,
								};
							} else if (now - lastActivity.sinceMs >= stallMs) {
								markSessionUnadoptable(session, "process_stalled", "terminate");
								return true;
							}
						}
					}
					return false;
				},
				waitSignal,
			);
		});
		return { session, ready, readyAt, controller };
	}
	dispose(): Promise<void> {
		return (this.disposal ??= Promise.resolve().then(() => {
			this.actorPublicationController.abort();
			const handoffs = this.handoffs.dispose();
			return this.resetNativeObservation()
				.finally(() => this.actorPublications.drain())
				.finally(() =>
					Promise.all([this.replayWorkspace.dispose(), this.store.dispose(), handoffs]),
				);
		}));
	}
	private async resolveReady(): Promise<ReadyBackend> {
		if (this.disposal) throw new Error("Linux process backend is disposed");
		this.ready ??= TimelineInterval.collect(() => this.probe()).then((result) => result.output);
		return this.ready;
	}
	private resolvePlatformFingerprint(): Promise<Sha256Digest> {
		return (this.platformFingerprint ??= (async () => {
			const native =
				nativeFilesystem ?? nativeProcessLibrary(await resolveLinuxExecHelper(this.options.heldExecBinary));
			const uts = Buffer.alloc(UTSNAME_BYTES);
			if (native(-16, uts) !== 0) throw new Error("cannot read the kernel UTS identity");
			return (this.resolvedPlatformFingerprint = sha256Digest(uts));
		})().catch((error) => {
			this.platformFingerprint = undefined;
			throw error;
		}));
	}
	private async probe() {
		if (process.platform !== "linux") throw new Error("Linux host required");
		if (!this.options.store?.reservedRoot)
			await mkdir(this.options.storeRoot, { recursive: true, mode: 0o700 });
		await chmod(this.options.storeRoot, 0o700);
		const [sandlock, dispatcher] = await Promise.all([
			resolveHostExecutable(this.options.sandlockBinary, "pi-speculative-sandlock", [
				path.join(os.homedir(), ".local", "bin", "pi-speculative-sandlock"),
			]),
			resolveLinuxExecHelper(this.options.heldExecBinary),
		]);
		// The exact confinement and tracer builds, not their versions: a patched fix changes what their certificates mean.
		nativeProcessLibrary(dispatcher);
		const [sandlockCheck, sandlockBuild, platformFingerprint, collector] = await Promise.all([
			execHostText(sandlock, ["check"]),
			hashExecutableFile(sandlock),
			this.resolvePlatformFingerprint(),
			executionDomainCollector(dispatcher),
		]);
		if (!sandlockCheck.includes("Status:         OK"))
			throw new Error("Sandlock kernel protections are unavailable");
		const mountProbe = await mkdtemp(path.join(speculativeTempDir(), "pi-process-view-probe-"));
		let executionContext: ProcessExecutionContext | undefined;
		try {
			const logicalRoot = path.join(mountProbe, "logical");
			const physicalRoot = path.join(mountProbe, "physical");
			await Promise.all([mkdir(logicalRoot), mkdir(physicalRoot)]);
			const routing = path.join(mountProbe, "routing");
			const launcher = path.join(routing, "dispatcher");
			await mkdir(routing);
			await copyFile(dispatcher, launcher);
			await chmod(launcher, 0o755);
			await writeFile(path.join(physicalRoot, "script-position"), "#!/bin/sh\nexit 42\n", { mode: 0o700 });
			const metadataImage = path.join(physicalRoot, "metadata.json");
			const metadataStat = await lstat(path.join(physicalRoot, "script-position"), { bigint: true });
			const metadataRow = FILESYSTEM_METADATA_FIELDS.map((field) => String(metadataStat[field]));
			await writeFile(metadataImage, JSON.stringify([[metadataRow, metadataRow, 0]]), { mode: 0o600 });
			const command: [string, ...string[]] = [
				sandlock,
				...sandboxPolicyArguments(
					logicalRoot,
					[],
					[physicalRoot],
					[
						{
							virtualPath: logicalRoot,
							hostPath: physicalRoot,
							readOnly: false,
						},
						{ virtualPath: routing, hostPath: routing, readOnly: true },
					],
					[
						{ virtualPath: "/", hostPath: launcher },
						{ virtualPath: launcher, hostPath: launcher },
					],
					path.join(physicalRoot, "private"),
				),
				"--metadata-image",
				metadataImage,
				"--preserve-fd",
				"3",
				"--",
				launcher,
				"--probe-context",
				logicalRoot,
				path.join(logicalRoot, "script-position"),
			];
			const outcome = await runSpawn(command, {
				cwd: physicalRoot,
				environment: definedProcessEnvironment(process.env),
				onControl: (channel) => {
					const capture = (async () => {
						let bytes = Buffer.alloc(0);
						for await (const [chunk] of on(channel, "data", {
							close: ["end", "close"],
						})) {
							bytes = Buffer.concat([bytes, chunk]);
							if (bytes.length > 4) throw new Error("invalid context probe pid");
							if (bytes.length < 4) continue;
							const pid = bytes.readInt32LE();
							executionContext = await captureProcessContext(
								pid,
								(await readdir(`/proc/${pid}/fd`)).filter((name) => /^[012]$/.test(name)),
							);
							await writeProcessChannel(channel, Buffer.from("R"));
							channel.end();
							return;
						}
						throw new Error("context probe closed before capture");
					})();
					void capture.catch(() => channel.destroy());
					return () => capture;
				},
			});
			if (outcome.signal || outcome.code !== 0)
				throw new Error("process execution context probe did not finish");
			if (!validProcessContext(executionContext))
				throw new Error("process execution context probe returned invalid data");
		} catch (cause) {
			throw new Error(
				`process execution/metadata policy probe failed; rebuild with npm run setup:linux${await inheritedTracer()}`,
				{ cause },
			);
		} finally {
			await rm(mountProbe, { recursive: true, force: true });
		}
		const observerFingerprint = OBSERVER_FINGERPRINT;
		const fingerprint = digestObject({
			observerFingerprint,
			kernel: collector.fingerprint,
			policy: POLICY_ID,
			sandlock: sandlockBuild,
			platformFingerprint,
			executionContext: sha256Digest(executionContext.key),
			arch: process.arch,
			deniedPaths: sensitivePaths(this.options.storeRoot, this.options.deniedPaths),
		});
		return {
			sandlock,
			fingerprint,
			observerFingerprint,
			executionContext,
			dispatcher,
			collector,
		};
	}
	private async dispatchHeld(
		session: ActiveSession,
		owner: SessionWriter,
		held: HeldExecProcess,
	): Promise<HeldExecDecision> {
		const native = { kind: "continue" } as const;
		if (session.signal.aborted) return native;
		if (owner.trace.kind !== "traced" || !session.interposition || session.lifecycle.sealed) return native;
		const source = owner.trace.tail;
		const receipt = await readFile(session.interposition + ".route." + held.pid, "utf8").catch(ignoreMissing);
		if (!receipt) return native;
		const route = receipt.split("\0");
		if (route[0] === "R" || route[0] === "r") {
			return native;
		}
		if (route[0] !== "B") return native;
		const target = route[1];
		if (
			route.length !== 6 ||
			route.at(-1) !== "" ||
			!target?.startsWith("/") ||
			!route.at(-2)?.startsWith("/")
		)
			throw new Error("invalid exec route");
		const image = await open(`/proc/${held.pid}/exe`, "r");
		try {
			const imageSource = `/proc/${process.pid}/fd/${image.fd}`;
			const actual = await readlink(imageSource);
			const upper = privateUpper(session);
			if (
				session.projection.toLogical(actual.startsWith(`${upper}/`) ? actual.slice(upper.length) : actual) !==
				target
			)
				throw new Error("exec route image changed");
			const executable = session.projection.toPhysical(
				(await image.stat()).nlink ? target : target.replace(/ \(deleted\)$/, ""),
			)!;
			const snapshot = await inspectHeldExecProcess(held.pid, executable);
			const cwd = session.projection.toPhysical(route.at(-2)!);
			if (
				!cwd ||
				snapshot.invocation[0] !== route[2] ||
				snapshot.invocation[1] !== Buffer.from(route[3]!).subarray(0, 15).toString()
			)
				throw new Error("exec context changed");
			const { context, environment, invocation, argv } = snapshot;
			const args = argv.slice(1);
			this.add(session, "requests");
			const requestID = session.metrics.requests;
			const ready = await this.resolveReady();
			const eligibility = eligibleRequest(session, context, cwd, args, ready.executionContext, session.scheduling);
			if (typeof eligibility === "string") {
				this.setError(session, `process_bypass:${eligibility}`, "bypasses");
				return native;
			}
			const resumed = Promise.withResolvers<void>();
			const exited = Promise.withResolvers<number>();
			const start = (await source.read()).journal(held.pid)?.length;
			if (start === undefined) return native;
			const domain = {
				channel: owner.channel,
				pid: held.pid,
				ancestors: readProcessAncestors(held.pid),
				parentTrace: source,
				trace: traceTail(source, session.projection.toLogical(cwd), {
					execution: { pid: held.pid, start },
					outputEndpoints: context.outputEndpoints,
					outputFlags: ("outputFlags" in eligibility && eligibility.outputFlags) || ([0, 0] as const),
					guardFilesystemSemanticsWithin: [session.workspace.sandboxRoot, session.sourceRoot],
				}),
				endpoints: context.outputEndpoints,
				scheduling: context.scheduling,
				resume: resumed.resolve,
				exit: exited.promise,
			};
			const completed = this.executeRequest(
				session,
				{ argv0: argv[0]!, args, cwd, environment, invocation, imageSource, ...eligibility },
				executable,
				requestID,
				{ domain },
			);
			const running = session.lifecycle.track(completed);
			return await Promise.race([
				running.then((result) => result.held ?? native),
				resumed.promise.then(
					(): HeldExecDecision => ({
						kind: "continue",
						observeCompletion: async (_, clock) => {
							try {
								const events = (await source.read()).journal(held.pid);
								const status = events?.findLast((event) => event.name === "terminated")?.result;
								if (!clock || status === undefined) throw new Error("process_exit_unproven");
								exited.resolve(status);
							} catch (error) {
								exited.reject(error);
							}
							await running;
						},
					}),
				),
			]);
		} finally {
			await image.close();
		}
	}
	private async executeRequest(
		session: ActiveSession,
		request: ProcessArguments,
		executable: string,
		requestID: number,
		options: { domain: DomainExecution } | {
			prototype: ExecPrototype;
			preparation: TimelineInterval;
			outlet?: ProcessExecutionRequest;
		},
	): Promise<DispatcherResponse> {
		const domain = "domain" in options ? options.domain : undefined;
		const outlet = "outlet" in options ? options.outlet : undefined;
		return measureProcess(
			session,
			async () => {
				const { outputRoute } = request;
				const channel = controlledSubcomputeChannel(request.environment) ?? domain?.channel;
				const signal = AbortSignal.any([session.signal, ...(outlet?.signal ? [outlet.signal] : [])]);
				signal.throwIfAborted();
				const captured = "prototype" in options
					? { output: options.prototype, computation: options.preparation }
					: await TimelineInterval.outside(() =>
							TimelineInterval.measure(() =>
								this.prototype(
									session.projection,
									request,
									executable,
									channel?.identity,
									domain?.scheduling ?? session.scheduling,
								),
							),
						);
				const { computation: preparation, output: observedPrototype } = captured;
				const weakKey = processWeakKey(observedPrototype);
				const bytesPrototype = byteStreamPrototype(observedPrototype);
				const aliasKey = bytesPrototype ? processWeakKey(bytesPrototype) : undefined;
				const silentPrototype = silentStderrPrototype(observedPrototype);
				const silentStderrKey = silentPrototype ? processWeakKey(silentPrototype) : undefined;
				const exactStdoutSilentPrototype = exactStdoutSilentStderrPrototype(observedPrototype);
				const exactStdoutSilentStderrKey = exactStdoutSilentPrototype
					? processWeakKey(exactStdoutSilentPrototype)
					: undefined;
				const executablePath = observedPrototype.executablePath;
				const commandKey = processCommandKey(executablePath, observedPrototype.argvDigest);
				const actorDeniedPaths = sensitivePaths(this.options.storeRoot, this.options.deniedPaths);
				const acceptSpeculativeProducer = (candidate: ProcessProducerProof) =>
					stableEqual(outlet ? session.producer : session.nestedProducer, candidate) ||
					stableEqual(outlet ? session.nestedProducer : session.producer, candidate) ||
					(stableEqual(session.deniedPaths, actorDeniedPaths) &&
						candidate.execution.authority === "actor" &&
						actorReplayProducer(candidate, actorDeniedPaths));
				const acquired = await TimelineInterval.outside(() =>
					this.handoffs.acquire({
						key: weakKey,
						aliasKey,
						silentStderrKey,
						exactStdoutSilentStderrKey,
						signal,
						scope: session.scope,
						join: true,
						producer: {
							ownership: session.ownership,
							executablePath,
							commandKey,
						},
						lookup: (live, excludedCertificates, artifacts, includeStore) =>
							this.planPrototype(observedPrototype, session.projection, acceptSpeculativeProducer, {
								session,
								live,
								excludedCertificates,
								artifacts,
								includeStore,
								signal,
							}),
					}),
				);
				if (acquired.kind === "hit") {
					const plan = acquired.plan;
					const binding = acquired.producer?.binding;
					return TimelineInterval.outside(async (): Promise<DispatcherResponse> => {
						const { certificate } = plan;
						const replay = this.prepareReplay(plan, session.projection, {
							workspace: this.replayWorkspace,
							privateStorage: path.join(session.processRoot, "private"),
							acquired,
						});
						const { output, computation } = replay;
						const paths = certificate.result.journal.flatMap((event) =>
							event.kind === "workspace" ? [event.path] : [],
						);
						const startedAt = Date.now();
						const writer: SessionWriter = {
							id: `${session.token}:${requestID}`,
							owner: session.token,
							order: ++sessionWriterSequence,
							startedAt,
							replayed: true,
							outputEndpoints:
								output.some((item) => item.data.length > 0) || Boolean(certificate.result.outputStatusFlags)
									? domain?.endpoints
									: [],
							pid: domain?.pid,
							evidence: certificate.dependencyCertificate,
							external: paths.filter((target) => !pathContains(session.sourceRoot, target)),
							written: paths
								.filter((target) => pathContains(session.sourceRoot, target))
								.map((target) => slash(path.relative(session.sourceRoot, target))),
							trace: {
								kind: "settled",
								writes: [
									{
										at: startedAt,
										opened: true,
										paths: paths.flatMap((target) => [target, session.projection.toPhysical(target)!]),
									},
								],
							},
							observed: new Map(
								certificate.dependencyCertificate.dependencies.flatMap((dependency) =>
									"path" in dependency && pathContains(session.sourceRoot, dependency.path)
										? [[slash(path.relative(session.sourceRoot, dependency.path)), startedAt] as const]
										: [],
								),
							),
						};
						const commit = async () => {
							session.writers.add(writer);
							await replay
								.commitEffects()
								.then(
									() => acquired.settle?.(true, true),
									(error) => {
										writer.observed = undefined;
										acquired.settle?.(
											!(error instanceof EffectCommitFailure && error.disposition === "recoverable"),
										);
										throw error;
									},
								)
								.finally(() => {
									writer.endedAt = Date.now();
								});
							if (outlet) this.add(session, "wholeCommandHits");
							else this.recordHit(acquired.producer?.scope, acquired.joined, session);
							recordProcessDependency(session, computation, domain?.pid);
							if (certificate.result.observedProcessMs !== undefined)
								this.add(session, outlet ? "wholeCommandReusedProcessMs" : "reusedProcessMs", replay.observedMs);
							if (!outlet && binding && this.handoffs.resolveBinding(binding, session.scope))
								session.executionBindings.set(requestID, binding);
						};
						if (domain && replay.exit.kind === "code")
							return {
								kind: "hit",
								held: {
									kind: "replay",
									validate: replay.validate,
									output,
									exitCode: replay.exit.code,
									...(replay.outputStatusFlags ? { outputStatusFlags: replay.outputStatusFlags } : {}),
									commit,
									settle: (consumed) => acquired.settle?.(consumed),
								},
							};
						try {
							if (domain || !replay.validate()) return { kind: "bypass" };
							await commit();
							return { kind: "hit", output, exit: replay.exit };
						} finally {
							acquired.settle?.(false);
						}
					}).catch((error) => {
						acquired.settle?.(false);
						throw error;
					});
				}
				if (acquired.kind !== "work") throw new Error("process work reservation failed");
				this.add(session, outlet ? "wholeCommandMisses" : "misses");
				const priorUnadoptable = this.unadoptableWeakKeys.get(weakKey);
				if (priorUnadoptable && session.invocation) markSessionUnadoptable(session, priorUnadoptable, "whole_only");
				try {
					TimelineInterval.group(preparation, session);
					recordProcessDependency(session, ownedDependency(preparation), domain?.pid);
					const work = acquired.work;
					const ready = await this.resolveReady();
					const started = performance.now();
					const transaction = await session.workspace.transactions.begin();
					let outcome: SpawnOutcome | undefined;
					let reusable: boolean | undefined;
					let transactionFinishing = false;
					let releaseRunning: (() => void) | undefined;
					let inputCheck: Promise<boolean> | undefined;
					let stage = "capture";
					let dependencyCertificate: DynamicDependencyCertificate | undefined;
					let certificateID: Sha256Digest | undefined;
					let unattributed: ExecutionObservation | undefined;
					let writer: SessionWriter | undefined;
					let resolveOwnership: (() => void) | undefined;
					const failureDetail = (error: unknown) =>
						`${errorMessage(error)}; process=${JSON.stringify({
							stage,
							requestID,
							weakKey,
							scope: session.scope,
							workspace: session.workspace.sandboxRoot,
							executable: observedPrototype.executablePath,
							certificateID,
							complete: dependencyCertificate?.complete,
							taints: dependencyCertificate?.taints,
						})}`;
					try {
						const hostStartVersion = session.hostProof.version();
						session.sealing.hostStartVersion ??= hostStartVersion;
						const privateBefore: PrivatePrestate = {
							startedAt: Date.now(),
							...(await privateBranch(path.join(session.processRoot, "private"))),
						};
						privateBefore.versions = await capturePrivateVersions(session);
						const image = session.projection.toLogical(executable);
						const dispatcher = session.interposition!;
						const launchPath = request.imageSource ?? image;
						const logicalCwd = session.projection.toLogical(request.cwd);
						let rootPid: number | undefined;
						const tail =
							domain?.trace ??
							traceTail(session.metadata, logicalCwd, {
								rootPid: () => rootPid,
								launchPath,
								guardFilesystemSemanticsWithin: [session.workspace.sandboxRoot, session.sourceRoot],
							});
						const changedInput = async () => {
							const changes = session.workspace.sourceChanges?.();
							if (changes?.uncertain) return true;
							if (!changes?.paths.length || !transaction.readBefore) return false;
							let inputs: Set<string> | undefined;
							for (const changed of changes.paths) {
								const relative = relativeFilesystemPath(session.sourceRoot, changed);
								if (
									relative === undefined ||
									containsAnyFilesystemPath(session.deniedPaths, changed)
								)
									continue;
								inputs ??= new Set(
									(
										await observeExecution(tail, image, logicalCwd, {
											platformFingerprint: observedPrototype.platformFingerprint,
											controlledSocket: channel?.socket,
											launchPath,
											previewBytes: speculativeConfig().processReuse.tracePreviewBytes,
											dispatcherSocket: session.boundary.endpoint,
										})
									).paths
										.filter((observed) => observed.role === "input")
										.map((observed) => path.resolve(observed.path)),
								);
								if (!inputs.has(changed)) continue;
								const before = await transaction.readBefore(
									slash(relative),
									speculativeConfig().processReuse.maxRequestBytes,
								);
								if (!before) continue;
								// Only observed inputs need comparison; the transaction prestate includes predecessor effects.
								await assertNoSymlinkPath(session.sourceRoot, changed);
								const current = await captureStableFile(
									changed,
									speculativeConfig().processReuse.maxRequestBytes,
								);
								this.add(undefined, "validationFilesRead", current.shared ? 0 : 1);
								this.add(undefined, "validationBytesRead", current.shared ? 0 : current.bytesRead);
								if (sha256Digest(before) === `sha256:${current.hash}`) continue;
								this.setError(undefined, `actor_running_input_changed:${changed}`);
								return true;
							}
							return false;
						};
						let stopLiveHandoffWatch: (() => void) | undefined;
						let probeStopped = false;
						let checkedWriteIndex = 0;
						const checkedReads = new Set<string>();
						const checkedListings = new Set<string>();
						const checkedMetadata = new Set<string>();
						const selfAncestors = domain?.ancestors ?? [];
						const probeSelfUnadoptable = async (): Promise<UnadoptableNotice | undefined> => {
							if (probeStopped || session.signal.aborted || work.signal.aborted) return undefined;
							try {
								const snap = await tail.read();
								if (probeStopped || session.signal.aborted || work.signal.aborted) return undefined;
								const accepted = acceptedReplayTaints();
								const blocking = [...(snap.blockingTaints ?? [])].filter((t) => !accepted.includes(t));
								if (blocking.length) {
									const structuralIncomplete = [...(snap.incompleteReasons ?? [])].filter(
										(reason) => !OUTPUT_CAPTURE_INCOMPLETE_REASONS.has(reason),
									);
									// For a nested child, output-stream replay incompleteness only disqualifies that
									// child's L2 handoff/certificate and must never terminate the enclosing command.
									if (
										domain &&
										blocking.length === 1 &&
										blocking[0] === "trace_incomplete" &&
										(snap.incompleteReasons?.size ?? 0) > 0 &&
										structuralIncomplete.length === 0
									) {
										this.handoffs.complete(weakKey, work);
									} else {
										const details: string[] = [];
										if (blocking.includes("unsupported_syscall") && snap.unsupportedSyscalls?.size)
											details.push([...snap.unsupportedSyscalls].join(","));
										if (blocking.includes("trace_incomplete") && snap.incompleteReasons?.size)
											details.push([...snap.incompleteReasons].join(","));
										const suffix = details.length ? `(${details.join(";")})` : "";
										return {
											reason: `taint:${blocking.join(",")}${suffix}`,
											scope: blocking.includes("trace_incomplete") ? "terminate" : "whole_only",
										};
									}
								}
								const processCfg = speculativeConfig().processReuse;
								const stableDevices = processCfg.stableDevices;
								const since = session.sealing.privateSince ?? 0;
								const fsExcludes = speculativeConfig().filesystem.excludes;
								const excludedWorkspacePath = (target: string): boolean => {
									for (const root of [session.sourceRoot, session.workspace.sandboxRoot]) {
										if (!pathContains(root, target)) continue;
										const rel = path.posix.relative(root, target);
										if (rel && rel.split("/").some((segment) => fsExcludes.includes(segment))) return true;
									}
									return false;
								};
								while (checkedWriteIndex < snap.writes.length) {
									const write = snap.writes[checkedWriteIndex++]!;
									if (!write.paths?.length) return { reason: "taint:unresolved_write", scope: "whole_only" };
									for (const rawTarget of write.paths) {
										const target = path.posix.resolve(rawTarget);
										if (excludedWorkspacePath(target)) {
											const hostExcluded = pathContains(session.workspace.sandboxRoot, target)
												? path.join(session.sourceRoot, path.posix.relative(session.workspace.sandboxRoot, target))
												: target;
											try {
												lstatSync(hostExcluded, { bigint: true });
												return { reason: `top_evidence:mutable:${target}`, scope: "whole_only" };
											} catch {
												continue;
											}
										}
										if (
											stableDevices.includes(target) ||
											/^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target) ||
											pathContains(session.sourceRoot, target) ||
											pathContains(session.workspace.sandboxRoot, target) ||
											pathContains(session.processRoot, target)
										)
											continue;
										try {
											const hostStat = lstatSync(target, { bigint: true });
											if (!hostStat.isFile() && !hostStat.isDirectory() && !hostStat.isSymbolicLink())
												return { reason: `external_write:${target}`, scope: "whole_only" };
											if ((hostStat.isFile() || hostStat.isSymbolicLink()) && since > 0 && Number(hostStat.ctimeMs) > since) {
												let matchesOwn = false;
												try {
													const ownPath = path.join(privateUpper(session), target.slice(1));
													const ownStat = lstatSync(ownPath, { bigint: true });
													matchesOwn = hostStat.isSymbolicLink()
														? ownStat.isSymbolicLink() && readlinkSync(ownPath) === readlinkSync(target)
														: ownStat.isFile() && ownStat.size === hostStat.size && ownStat.mode === hostStat.mode;
												} catch {
													/* Not yet materialized in private upper; verify conservatively. */
												}
												if (!matchesOwn) return { reason: `external_write:${target}`, scope: "whole_only" };
											}
										} catch {
											/* Missing or unreadable external path is verified at seal time. */
										}
									}
								}
								if (!processCfg.contentAddressedPaths.length && processCfg.volatilePaths.length) {
									let inputsRead = false;
									const checkVolatile = (rawPath: string, listed: boolean): UnadoptableNotice | undefined => {
										const target = path.posix.resolve(rawPath);
										if (
											!containsAnyFilesystemPath(processCfg.volatilePaths, target) ||
											snap.writtenPaths?.has(target) ||
											stableDevices.includes(target) ||
											classifyObservedSpecialPath(target, processCfg, true) ||
											pathContains(session.sourceRoot, target) ||
											pathContains(session.workspace.sandboxRoot, target) ||
											pathContains(session.processRoot, target)
										)
											return undefined;
										if (!inputsRead) {
											session.metadata.read();
											inputsRead = true;
										}
										if (session.metadata.inputs.get(target)?.image) return undefined;
										try {
											const hostStat = lstatSync(target, { bigint: true });
											if (
												(hostStat.isFile() || (listed && hostStat.isDirectory())) &&
												!isHostProofAdmissiblePath(target, hostStat, session.hostProof.version() !== undefined)
											)
												return { reason: `top_evidence:mutable:${target}`, scope: "whole_only" };
										} catch {
											/* Absent or private volatile path is verified at seal time. */
										}
										return undefined;
									};
									for (const rawRead of snap.readPaths ?? []) {
										if (checkedReads.has(rawRead)) continue;
										checkedReads.add(rawRead);
										const notice = checkVolatile(rawRead, Boolean(snap.listedPaths?.has(rawRead)));
										if (notice) return notice;
									}
									for (const rawListed of snap.listedPaths ?? []) {
										if (checkedListings.has(rawListed)) continue;
										checkedListings.add(rawListed);
										const notice = checkVolatile(rawListed, true);
										if (notice) return notice;
									}
								}
								for (const rawChanged of snap.metadataChangedPaths ?? []) {
									if (checkedMetadata.has(rawChanged)) continue;
									checkedMetadata.add(rawChanged);
									const target = path.posix.resolve(rawChanged);
									if (
										classifyObservedSpecialPath(target) ||
										pathContains(session.sourceRoot, target) ||
										pathContains(session.workspace.sandboxRoot, target) ||
										pathContains(session.processRoot, target)
									)
										continue;
									try {
										lstatSync(target, { bigint: true });
										return { reason: `metadata_changed:${target}`, scope: "terminate" };
									} catch {
										/* Vanished private object or unreadable path is verified at seal time. */
									}
								}
								return undefined;
							} catch (error) {
								if (
									probeStopped ||
									session.signal.aborted ||
									work.signal.aborted ||
									errorMessage(error) === "execution trace closed"
								)
									return undefined;
								return { reason: `trace:${errorMessage(error)}`, scope: "terminate" };
							}
						};
						let watcher!: LiveRequestWatcher;
						const recordHostUnadoptable = (reason: string, scope: UnadoptableScope) => {
							if (domain) session.descendantUnadoptable.push({ ancestors: selfAncestors, notice: { reason, scope } });
						};
						const failRunningHandoff = (notice: UnadoptableNotice) => {
							stopLiveHandoffWatch?.();
							stopLiveHandoffWatch = undefined;
							if (session.invocation) markSessionUnadoptable(session, notice.reason, notice.scope);
							this.handoffs.complete(weakKey, work);
							if (!domain && notice.scope === "terminate") session.controller.abort();
						};
						const probeLiveUnadoptable = async (): Promise<UnadoptableNotice | undefined> => {
							const ownNotice = await probeSelfUnadoptable();
							if (ownNotice) return ownNotice;
							for (const prior of session.descendantUnadoptable) {
								if (isDescendantWatcher(prior, watcher)) return prior.notice;
							}
							for (const candidate of [...session.liveAdoptability]) {
								if (candidate !== watcher && isDescendantWatcher(candidate, watcher)) {
									const childNotice = await candidate.probe();
									if (childNotice) return childNotice;
								}
							}
							return undefined;
						};
						watcher = {
							pid: domain?.pid,
							ancestors: selfAncestors,
							probe: probeSelfUnadoptable,
						};
						session.liveAdoptability.add(watcher);
						const advancing = (advance = async () => true) =>
							this.handoffs.observeRunning(weakKey, work, async () => {
								const notice = await probeLiveUnadoptable();
								if (notice) return failRunningHandoff(notice), false;
								const stale = await (inputCheck ??= changedInput().catch(() => true).finally(() => { inputCheck = undefined; }));
								if (stale) return failRunningHandoff({ reason: "input_changed", scope: "terminate" }), false;
								stopLiveHandoffWatch ??= watchLiveAdoptability(
									() => !session.signal.aborted && !work.signal.aborted,
									async () => {
										const liveNotice = await probeLiveUnadoptable();
										if (liveNotice) return failRunningHandoff(liveNotice), true;
										const hostDelta = session.workspace.sourceChanges?.();
										if (hostDelta && (hostDelta.uncertain || hostDelta.paths.length > 0)) {
											const becameStale = await (inputCheck ??= changedInput().catch(() => true).finally(() => { inputCheck = undefined; }));
											if (becameStale) return failRunningHandoff({ reason: "input_changed", scope: "terminate" }), true;
										}
										return false;
									},
								);
								return advance();
							});
						const releaseAdvance = advancing();
						releaseRunning = () => {
							probeStopped = true;
							stopLiveHandoffWatch?.();
							stopLiveHandoffWatch = undefined;
							session.liveAdoptability.delete(watcher);
							releaseAdvance();
						};
						const command: [string, ...string[]] = [
							ready.sandlock,
							// A nested child's own children are brokered as the top level's are: a build tool's compilers run in its trace otherwise.
							...sandboxPolicyArguments(
								logicalCwd,
								session.deniedPaths,
								[session.workspace.sandboxRoot, ...(channel ? [channel.socket] : [])],
								[
									{
										virtualPath: session.sourceRoot,
										hostPath: session.workspace.sandboxRoot,
										readOnly: false,
									},
									{
										virtualPath: path.dirname(dispatcher),
										hostPath: path.dirname(dispatcher),
										readOnly: true,
									},
									...(channel?.readOnlyDirectories ?? []).map((dir) => ({ virtualPath: dir, hostPath: dir, readOnly: true })),
									...(session.gitDirectory
										? [
												{
													virtualPath: session.gitDirectory,
													hostPath: session.gitDirectory,
													readOnly: true,
												},
											]
										: []),
								],
								[
									{ virtualPath: "/", hostPath: dispatcher },
									{ virtualPath: dispatcher, hostPath: dispatcher },
									...(request.imageSource ? [{ virtualPath: launchPath, hostPath: launchPath }] : []),
								],
								path.join(session.processRoot, "private"),
							),
							...(session.workspace.metadataImage
								? ["--metadata-image", session.workspace.metadataImage]
								: []),
							...(outlet?.timeout !== undefined
								? ["--timeout", String(Math.max(1, Math.ceil(outlet.timeout)))]
								: []),
							"--",
							dispatcher,
							request.closeStdin ? "--exec-closed-input" : "--exec",
							outputRoute.join("") +
								(request.stackLimit !== undefined ? `:${request.stackLimit}` : "") +
								(request.outputFlags ? `,${request.outputFlags.join(",")}` : ""),
							request.argv0,
							launchPath,
							...request.args,
						];
						const processStarted = performance.now();
						const ownershipSettled = Promise.withResolvers<void>();
						resolveOwnership = ownershipSettled.resolve;
						session.writers.add(
							(writer = {
								channel,
								id: `${session.token}:${requestID}`,
								owner: session.token,
								order: ++sessionWriterSequence,
								startedAt: Date.now(),
								trace: { kind: "traced", tail },
								ownershipReady: ownershipSettled.promise,
								...(domain ? { pid: domain.pid } : {}),
							}),
						);
						stage = "execution";
						let outputEndpoints = domain?.endpoints;
						let completedObservation: ExecutionObservation | undefined;
						const proofOwners = new Set<SessionWriter>();
						const observe = () =>
							completedObservation
								? Promise.resolve(completedObservation)
								: (async () => {
										const traceSnap = await tail.read();
										let gitEphemeral: Set<string> | undefined;
										if (session.gitDirectory) {
											const gitRel = path.posix.relative(session.sourceRoot, session.gitDirectory);
											const sandboxGitDir =
												gitRel && !gitRel.startsWith("..")
													? path.posix.join(session.workspace.sandboxRoot, gitRel)
													: undefined;
											const isGitPath = (target: string) =>
												pathContains(session.gitDirectory!, target) ||
												Boolean(sandboxGitDir && pathContains(sandboxGitDir, target));
											if (traceSnap.writes.some((w) => w.paths?.some(isGitPath))) {
												const candidates = await findEphemeralSubtreeWrites(
													traceSnap,
													speculativeConfig().processReuse.stableDevices,
													domain ? { pid: domain.pid, start: 0 } : undefined,
													session.signal,
													outputEndpoints,
													isGitPath,
												);
												if (candidates?.size) {
													let allAbsent = true;
													for (const target of candidates) {
														if (candidates.has(path.posix.dirname(target))) continue;
														const counterpart =
															sandboxGitDir && pathContains(sandboxGitDir, target)
																? path.posix.join(session.sourceRoot, path.posix.relative(session.workspace.sandboxRoot, target))
																: pathContains(session.sourceRoot, target)
																	? path.posix.join(session.workspace.sandboxRoot, path.posix.relative(session.sourceRoot, target))
																	: undefined;
														for (const checkPath of counterpart ? [target, counterpart] : [target]) {
															try {
																lstatSync(checkPath, { bigint: true });
																allAbsent = false;
																break;
															} catch (error) {
																if (!missing(error)) {
																	allAbsent = false;
																	break;
																}
															}
														}
														if (!allAbsent) break;
													}
													if (allAbsent) gitEphemeral = candidates;
												}
											}
										}
										const restoredExecs = await session.restoredExecs.read(
											session.interposition,
											traceSnap.projectedExecIds,
										);
										const enclosingCreatedDirs = domain
											? (await domain.parentTrace.read()).createdDirs
											: undefined;
										return observeExecution(tail, image, logicalCwd, {
											platformFingerprint: observedPrototype.platformFingerprint,
											scheduling: domain ? domain.scheduling : session.scheduling,
											controlledSocket: channel?.socket,
											launchPath,
											brokeredWrites: (pid) => brokeredWrites(session, pid, writer),
											privateUpper: privateUpper(session),
											dispatcherSocket: session.boundary.endpoint,
											...(gitEphemeral?.size ? { ephemeralPaths: gitEphemeral } : {}),
											...(restoredExecs.size ? { restoredExecs } : {}),
											...(enclosingCreatedDirs?.size ? { enclosingCreatedDirs } : {}),
											fileEvidence: (line) => {
												const owner = session.fileEvidence.get(line);
												if (!owner || owner === writer) return false;
												proofOwners.add(owner);
												return true;
											},
											...(domain
												? {
														execution: { pid: domain.pid, start: 0 },
														captureOutput: true as const,
														outputFlags: request.outputFlags ?? ([0, 0] as const),
													}
												: {}),
											...(outputEndpoints ? { outputEndpoints, captureOutput: true as const } : {}),
											guardFilesystemSemanticsWithin: [session.workspace.sandboxRoot, session.sourceRoot],
										});
									})();
						if (domain) {
							domain.resume();
							const exited = await waitForCompletion(domain.exit, session.signal);
							session.signal.throwIfAborted();
							if (exited.status !== "completed") throw new Error("execution domain closed");
							writer.endedAt = Date.now();
							completedObservation = await observe();
							const signal = exited.value & 127;
							outcome = {
								code: signal ? null : exited.value >> 8,
								signal: signal
									? ((Object.entries(os.constants.signals).find(
											([, number]) => number === signal,
										)?.[0] as NodeJS.Signals) ?? "SIGKILL")
									: null,
								output: completedObservation.output ?? [],
							};
						} else {
							outcome = await session.boundary
								.trace(
									{
										sourceRoot: session.sourceRoot,
										scope: session.scope,
										signal,
										descriptors: false,
										execRoutePrefix: `${dispatcher}.route.`,
										decide: (held) => withPromotableContext(session.promoted, () => this.dispatchHeld(session, writer!, held)),
									},
									() =>
										runSpawn([ready.dispatcher, "--output-channel=3", ...session.domain.launch(command)], {
											held: true,
											onSpawn: (child) => {
												rootPid = child.pid;
											},
											onOutputEndpoints: (endpoints) => {
												session.outputs.nested.add((outputEndpoints = endpoints));
												session.outputs.topLevel = endpoints;
											},
											cwd: request.cwd,
											environment: request.environment,
											signal: AbortSignal.any([
												session.signal,
												work.signal,
												...(outlet?.signal ? [outlet.signal] : []),
											]),
											onData: outlet?.onData,
											timeout: outlet?.timeout,
											...(outlet && session.invocation?.commandTransport === "stdin"
												? { stdin: Buffer.from(outlet.command, "utf8") }
												: {}),
										}),
								)
								.finally(() => {
									writer!.endedAt = Date.now();
								});
						}
						if (!domain && outputEndpoints) {
							session.outputs.nested.delete(outputEndpoints);
							completedObservation = verifyProcessOutput(await observe(), outcome.output, outcome.captureComplete !== false);
							if (completedObservation.complete && completedObservation.output)
								outcome = { ...outcome, output: completedObservation.output };
						}
						// Replays write each event to the target's own descriptor, whichever outlet this route gave it.
						if (!domain)
							outcome = {
								...outcome,
								output: outcome.output.map((event) => ({
									...event,
									fd: outputRoute[0] === event.fd ? 1 : 2,
								})),
							};
						const observedProcessMs = Math.max(0, performance.now() - processStarted);
						releaseRunning();
						session.signal.throwIfAborted();
						try {
							transactionFinishing = true;
							const observing = observe();
							const roots = [session.workspace.sandboxRoot, session.sourceRoot];
							const own = writer!;
							const named = (target: string) =>
								roots.flatMap((root) =>
									pathContains(root, target) ? [slash(path.relative(root, target))] : [],
								)[0];
							const ownership = () =>
								observing.then(async (observation) => {
									own.pids = observation.pids;
									own.closedPids =
										observation.complete &&
										!observation.taints.some((taint) =>
											["network", "ipc", "unsupported_syscall"].includes(taint),
										)
											? observation.pids
											: undefined;
									// When it last looked at each workspace name; one the trace cannot place counts as seen at its end.
									const looked = new Map<string, number>();
									for (const [target, at] of (await tail.read()).seen) {
										const name = named(target);
										if (name !== undefined) looked.set(name, Math.max(looked.get(name) ?? 0, at));
									}
									// A run brokered from its own tree, which its trace holds as a launcher, wrote on its behalf.
									// Strictly order by writer creation sequence so an exec-replaced child (e.g. rustup -> cargo sharing one PID)
									// never mistakes its own pre-exec launcher for a descendant.
									const traced = new Set(observation.pids);
									const isDescendant = (other: SessionWriter) =>
										other.order > own.order && other.pid !== undefined && traced.has(other.pid);
									const awaited = new Set<SessionWriter>([own]);
									for (;;) {
										const pendingChildren = sessionWriters(session).filter(
											(other) => !awaited.has(other) && isDescendant(other) && other.ownershipReady !== undefined,
										);
										if (!pendingChildren.length) break;
										for (const child of pendingChildren) awaited.add(child);
										await Promise.allSettled(pendingChildren.map((child) => child.ownershipReady));
									}
									const children = sessionWriters(session).filter(isDescendant);
									const descendants = (own.descendants = [
										...new Set(children.flatMap((child) => [child, ...(child.descendants ?? [])])),
									]);
									own.written = observation.written ?? [];
									own.observed = new Map(
										observation.paths
											.flatMap(({ path: target }) => named(target) ?? [])
											.map((name) => [name, looked.get(name) ?? own.endedAt!] as const),
									);
									ownershipSettled.resolve();
									return writerOwnership(session, [own, ...descendants]);
								});
							const captures = [transaction.finish(ownership), observing] as const;
							const [delta, observation] = await Promise.all(captures).catch(async (error: unknown) => {
								// Both captures own live workspace/trace resources until they settle.
								stage = (await Promise.allSettled(captures))
									.flatMap((result, index) =>
										result.status === "rejected"
											? [index === 0 ? "transaction_capture" : "trace_capture"]
											: [],
									)
									.join("+");
								throw error;
							});
							own.written ??= observation.written ?? [];
							own.observed ??= new Map(
								observation.paths
									.flatMap(({ path: target }) => named(target) ?? [])
									.map((name) => [name, own.endedAt!] as const),
							);
							own.external = observation.external ?? [];
							ownershipSettled.resolve();
							const structuralIncomplete = observation.incompleteReasons.filter(
								(reason) => !OUTPUT_CAPTURE_INCOMPLETE_REASONS.has(reason),
							);
							const outputOnlyIncomplete =
								observation.incompleteReasons.length > 0 && structuralIncomplete.length === 0;
							if (observation.incompleteReasons.length) {
								this.setError(session, `trace:${observation.incompleteReasons.join(",")}`);
								for (const reason of structuralIncomplete) {
									markSessionUnadoptable(session, `nested_trace:${reason}`, "terminate");
									recordHostUnadoptable(`nested_trace:${reason}`, "terminate");
								}
							}
							const structuralObservation: ExecutionObservation = outputOnlyIncomplete
								? {
										...observation,
										complete: true,
										incompleteReasons: [],
										taints: observation.taints.filter((taint) => taint !== "trace_incomplete"),
									}
								: observation;
							if (!delta.complete) {
								stage = "transaction_capture";
								unattributed = structuralObservation;
								throw new Error(`workspace transaction is incomplete: ${delta.reason}`);
							}
							const { before, after } = delta;
							stage = "workspace_effects";
							const effects = diffWorkspaceStructures(before, after, delta.changes, session.projection);
							if (!effects.complete) unattributed = structuralObservation;
							stage = "dependencies";
							const sources = evidenceSources([...(own.descendants ?? []), ...proofOwners]);
							const ownObservation =
								channel && structuralObservation.controlledSocketUsed
									? await channel.observe(structuralObservation)
									: structuralObservation;
							// If a nested child's individual certificate capture races with concurrent sibling writers
							// (e.g. file_changed_during_capture / unsealed input image), fall back to folding its
							// complete observation into the enclosing session's unified seal once all children exit.
							if (!outlet && ownObservation.complete && !ownObservation.incompleteReasons.length)
								unattributed = ownObservation;
							const rawObserved = [
								ownObservation,
								...sources.flatMap((child) => child.observation ?? []),
							];
							const external = await privateCommits(
								session,
								own.startedAt,
								[own, ...(own.descendants ?? [])],
								privateBefore,
							);
							const observed = verifyDeferredXattrWrites(session, rawObserved, effects, external);
							const accepted = acceptedReplayTaints();
							const earlyBlockingTaints = [
								...new Set(
									observed
										.flatMap((part) => part.taints)
										.filter((taint) => !accepted.includes(taint)),
								),
							];
							if (earlyBlockingTaints.length > 0) {
								const earlySyscalls = [...new Set(observed.flatMap((part) => part.unsupportedSyscalls ?? []))];
								const earlyIncomplete = [...new Set(observed.flatMap((part) => part.incompleteReasons))];
								this.recordUnadoptableTaint(weakKey, earlyBlockingTaints, earlySyscalls);
								const details: string[] = [];
								if (earlyBlockingTaints.includes("unsupported_syscall") && earlySyscalls.length)
									details.push(earlySyscalls.join(","));
								if (earlyBlockingTaints.includes("trace_incomplete") && earlyIncomplete.length)
									details.push(earlyIncomplete.slice(0, speculativeConfig().processReuse.diagnosticReasons).join(","));
								const reason = `taint:${earlyBlockingTaints.join(",")}${details.length ? `(${details.join(";")})` : ""}`;
								const scope: UnadoptableScope = earlyBlockingTaints.includes("trace_incomplete")
									? "terminate"
									: "whole_only";
								if (session.invocation) markSessionUnadoptable(session, reason, scope);
								// Wake any Actor waiting on this child handoff immediately rather than after dependency capture.
								this.handoffs.complete(weakKey, work);
								recordHostUnadoptable(reason, scope);
							}
							if (!outlet && earlyBlockingTaints.length > 0) {
								if (observed[0]!.complete) own.observation = observed[0]!;
								if (effects.effects.length || external.changes.length)
									session.workspace.processCoverage?.observeWrite();
								this.add(session, "tainted");
								if (!session.metrics.lastError)
									this.setError(session, `tainted:${earlyBlockingTaints.join(",")}`);
								reusable = false;
							} else if (
								outlet &&
								!session.adoptable &&
								(!observation.complete || earlyBlockingTaints.length > 0)
							) {
								const coverage = session.workspace.processCoverage;
								if (coverage) {
									for (const part of observed) {
										for (const input of part.paths) {
											for (const candidate of [input.path, path.posix.normalize(input.path)]) {
												const logical = session.projection.toLogical(candidate);
												if (session.gitDirectory && pathContains(session.gitDirectory, logical)) continue;
												const name = relativeFilesystemPath(session.sourceRoot, logical);
												if (name !== undefined) coverage.covers(name, "listed" in input && !!input.listed);
											}
										}
										for (const lock of part.locks ?? []) {
											const logical = session.projection.toLogical(lock.path);
											const name = relativeFilesystemPath(session.sourceRoot, logical);
											if (name !== undefined) coverage.covers(name, false);
										}
										if (part.written?.length) coverage.observeWrite();
									}
									for (const run of sources.flatMap((child) => child.evidence ?? []))
										for (const input of run.dependencies) {
											const name = relativeFilesystemPath(session.sourceRoot, input.path);
											if (name !== undefined)
												coverage.covers(name, input.kind === "directory" && !!input.entriesDigest);
										}
									if (effects.effects.length || external.changes.length) coverage.observeWrite();
								}
								if (session.inputs && session.inputs.remainingEntries > 0 && session.inputs.remainingBytes > 0) {
									const writtenSet = new Set(effects.effects.map((effect) => effect.logicalPath));
									const liveCandidates: { readonly logical: string; readonly physical: string }[] = [];
									const seenLive = new Set<string>();
									for (const input of observed.flatMap((part) => part.paths)) {
										if (input.role === "metadata" || input.lookupFailure) continue;
										const logical = session.projection.toLogical(path.posix.normalize(input.path));
										if (
											!pathContains(session.sourceRoot, logical) ||
											(session.gitDirectory && pathContains(session.gitDirectory, logical))
										)
											continue;
										if (session.inputs.hasSeen(logical)) continue;
										const relative = relativeFilesystemPath(session.sourceRoot, logical);
										const original = relative ? session.workspace.baselineFile?.(relative) : undefined;
										const physical = session.projection.toPhysical(logical);
										if (original) {
											const snapshotRelative = physical && relativeFilesystemPath(before.root, physical);
											const current =
												snapshotRelative !== undefined
													? await workspaceInputVersion(before, snapshotRelative)
													: undefined;
											if (
												current &&
												(original.content === current ||
													contentDigest(original.content) === contentDigest(current))
											) {
												session.inputs.remember(logical, original);
											}
										} else if (
											physical &&
											session.workspace.liveSourceIdentity &&
											!writtenSet.has(logical) &&
											!seenLive.has(logical)
										) {
											seenLive.add(logical);
											liveCandidates.push({ logical, physical });
										}
									}
									if (liveCandidates.length)
										await rememberLiveWorkspaceFiles(
											session,
											liveCandidates,
											signal,
											session.hostReads ? await session.hostReads : undefined,
										);
								}
								const computation = TimelineInterval.current(work.startedAt, performance.now(), [
									...(preparation ? [ownedDependency(preparation)] : []),
									...(session.preparation ? [session.preparation] : []),
									...session.computations.filter((input) => {
										const pid = processDependencyPIDs.get(input);
										return pid !== undefined && observation.pids?.includes(pid);
									}),
								]);
								TimelineInterval.group(computation, session);
								recordProcessDependency(session, ownedDependency(computation), domain?.pid);
								if (!session.metrics.lastError && earlyBlockingTaints.length)
									this.setError(session, `tainted:${earlyBlockingTaints.join(",")}`);
							} else {
							session.signal.throwIfAborted();
							const evidence = await captureDependencies(
								session,
								before,
								observed,
								effects,
								external,
								sources.flatMap((child) => child.evidence ?? []),
								privateBefore,
								hostStartVersion,
							);
							if (evidence.incompleteReasons.length) {
								this.setError(session, `evidence:${evidence.incompleteReasons.join(",")}`);
								for (const reason of evidence.incompleteReasons) {
									if (
										reason.startsWith("mutable:") ||
										reason.startsWith("denied:") ||
										reason.startsWith("external_write:")
									) {
										if (outlet) markSessionUnadoptable(session, `top_evidence:${reason}`, "whole_only");
										else if (reason.startsWith("denied:")) {
											recordHostUnadoptable(`top_evidence:${reason}`, "whole_only");
										} else if (reason.startsWith("external_write:")) {
											const hostTarget = reason.slice("external_write:".length);
											const since = session.sealing.privateSince ?? 0;
											try {
												const hostStat = lstatSync(hostTarget, { bigint: true });
												if (
													(since > 0 && Number(hostStat.ctimeMs) > since) ||
													(!hostStat.isFile() && !hostStat.isDirectory())
												) {
													recordHostUnadoptable(`top_evidence:${reason}`, "whole_only");
												}
											} catch {
												/* Private-only overlay path absent on host; enclosing outlet verifies surviving external writes. */
											}
										} else if (reason.startsWith("mutable:")) {
											const hostTarget = reason.slice("mutable:".length);
											if (!containsAnyFilesystemPath(speculativeConfig().processReuse.volatilePaths, hostTarget)) {
												let inPrivateUpper = false;
												try {
													lstatSync(path.join(privateUpper(session), hostTarget.slice(1)), { bigint: true });
													inPrivateUpper = true;
												} catch {
													/* Not shadowed in private/upper; enclosing seal cannot prove this host path. */
												}
												if (!inPrivateUpper) {
													recordHostUnadoptable(`top_evidence:${reason}`, "whole_only");
													if (session.invocation) markSessionUnadoptable(session, `top_evidence:${reason}`, "whole_only");
												}
											}
										}
									}
								}
							}
							const taints = new Set<ProvenanceTaint>(evidence.taints);
							dependencyCertificate = {
								complete: evidence.complete,
								dependencies: evidence.dependencies,
								taints: [...taints],
							};
							stage = "artifacts";
							session.signal.throwIfAborted();
							let publishedHandoff = false;
							await this.store.withPublication(async () => {
								const journal: OrderedEffectEvent[] = [];
								for (const { logicalPath, change } of [
									...effects.effects,
									...external.changes.map((change) => ({
										logicalPath: slash(change.target),
										change,
									})),
								]) {
									const state = async (side: "before" | "after"): Promise<WorkspaceEffectState> => {
										if (change.kind === "directory")
											return change[side]
												? {
														kind: "directory",
														...directoryState(change[side]!),
													}
												: { kind: "absent" };
										if (change.kind === "symlink")
											return change[side] !== undefined
												? { kind: "symlink", target: change[side]! }
												: { kind: "absent" };
										const content = change[side];
										const mode = change[side === "before" ? "beforeMode" : "afterMode"];
										if (content === undefined) return { kind: "absent" };
										if (mode === undefined) throw new Error("transaction file mode is unavailable");
										return {
											kind: "file",
											data: await publishContent(content, this.store),
											mode,
											...(side === "after" && change.afterModified ? { modified: change.afterModified } : {}),
										};
									};
									journal.push({
										sequence: journal.length,
										kind: "workspace",
										path: logicalPath,
										before: await state("before"),
										after: await state("after"),
										...(change.kind !== "directory" && change.kind !== "symlink"
											? projectFileMutation(change)
											: {}),
									});
								}
								await this.appendOutputJournal(journal, outcome!.output);
								const computation = TimelineInterval.current(work.startedAt, performance.now(), [
									...(preparation ? [ownedDependency(preparation)] : []),
									...(session.preparation ? [session.preparation] : []),
									...session.computations.filter((input) => {
										const pid = processDependencyPIDs.get(input);
										return pid !== undefined && observation.pids?.includes(pid);
									}),
								]);
								TimelineInterval.group(computation, session);
								recordProcessDependency(session, ownedDependency(computation), domain?.pid);
								const result: ProcessResultRecord = {
									replayProfile: "buffered_noninteractive",
									streamMetadataObserved: observation.streamMetadataObserved,
									stderrMetadataObserved: observation.stderrMetadataObserved,
									...(observation.outputStatusFlags ? { outputStatusFlags: observation.outputStatusFlags } : {}),
									observedProcessMs,
									journal,
									exit: exitOutcome(outcome!),
									computation: TimelineInterval.serialize(computation),
								};
								stage = "certificate";
								let input: import("./provenance-certificate.ts").ProcessCertificateInput = {
									prototype: observedPrototype,
									producer: outlet ? session.producer : session.nestedProducer,
									dependencyCertificate: dependencyCertificate!,
									result,
								};
								const transferable = !outputOnlyIncomplete && certificateReplayable(input, acceptedReplayTaints());
								// A child can read an earlier child's private output, write ephemeral intermediates concurrently with
								// siblings, or transiently exceed snapshot_limit before its parent cleans them up. Its parent and the
								// session seal prove the combined observations and surviving external effects together.
								if (
									!evidence.sourceComplete &&
									structuralObservation.complete &&
									(!outlet || external.proof.kind === "complete")
								)
									own.observation = structuralObservation;
								else {
									own.evidence = dependencyCertificate;
									const journals = tail.index ? tail.index.byPid.values() : tail.records.map((file) => file.lines);
									for (const lines of journals)
										for (const line of lines)
											if (!session.fileEvidence.has(line)) session.fileEvidence.set(line, own);
								}
								if (taints.size) {
									if (!outlet) this.add(session, "tainted");
									// Transferable input categories must not hide existing failures. Diagnostics never change sealed evidence.
									const reasons = (stage: string, values: readonly string[]) =>
										values
											.slice(0, speculativeConfig().processReuse.diagnosticReasons)
											.map((value) => `${stage}:${value}`)
											.concat(
												values.length > speculativeConfig().processReuse.diagnosticReasons
													? [`${stage}:more_reasons`]
													: [],
											);
									const detail = [
										`tainted:${[...taints].join(",")}`,
										...(observation.unsupportedSyscalls?.length
											? [
													`syscalls:${observation.unsupportedSyscalls.join(",")}${observation.unsupportedSyscallsTruncated ? ",…" : ""}`,
												]
											: []),
										...reasons("trace", observation.incompleteReasons),
										...reasons("dependency", evidence.incompleteReasons),
									].join("; ");
									if (!session.metrics.lastError || (!outlet && !transferable))
										this.setError(session, detail);
								}
								stage = "certificate_publication";
								if (channel && observation.controlledSocketUsed) await channel.validate();
								// A nested domain process's traced output omits stdout/stderr only when a replayed descendant wrote to its shared output endpoints.
								const replayedDescendant =
									Boolean(domain) &&
									(own.descendants?.some(
										(child) =>
											child.replayed &&
											(child.outputEndpoints === undefined ||
												child.outputEndpoints.some((ep) => ep !== "/dev/null" && domain!.endpoints.includes(ep))),
									) ?? false);
								if (!replayedDescendant && transferable) {
									this.unadoptableWeakKeys.delete(weakKey);
									const sealed = sealProcessCertificate(input);
									const byteStreamSealed = this.projectedCertificate(sealed, "byteStream", true);
									const silentStderrSealed =
										this.projectedCertificate(sealed, "silentStderr", true) ??
										this.projectedCertificate(sealed, "exactStdoutSilentStderr", true);
									if (this.recordObservedStability(sealed, [byteStreamSealed, silentStderrSealed])) {
										stage = "handoff_registration";
										if (await this.handoffs.publish(weakKey, work, input, computation, undefined, undefined, sealed, byteStreamSealed, silentStderrSealed)) {
											this.add(session, outlet ? "wholeCommandPublished" : "published");
											publishedHandoff = true;
										}
										if (speculativeConfig().processReuse.persistCompletedCertificates) {
											const persisted = silentStderrSealed ?? byteStreamSealed ?? sealed;
											await this.store.artifacts.materialize(referencedArtifacts(persisted));
											session.pendingCertificates.set(persisted.id, persisted);
										}
									} else {
										this.handoffs.complete(weakKey, work);
									}
								} else {
									this.handoffs.complete(weakKey, work);
								}
								const { streams: _streams, imageSource: _imageSource, directContext: _directContext, ...invocation } = request;
								const binding =
									!outlet &&
									!request.directContext &&
									this.handoffs.bind(weakKey, work, {
										...invocation,
										...boundEnvironment(invocation.environment),
										cwd: logicalCwd,
										executable: image,
										sourceRoot: session.sourceRoot,
										outputRoute,
										producer: session.nestedProducer,
									});
								if (binding) session.executionBindings.set(requestID, binding);
								if (!outlet) {
									// A sealed frontier or input seed remains useful even when its result cannot enter history.
									reusable = transferable;
									if (reusable) session.preparedResults++;
								}
							}, true);
							if (publishedHandoff) this.syncHeldExecFilter();
							}
						} catch (error) {
							// The process already ran. Certificate failure must never cause dispatcher fallback/re-execution.
							const detail = failureDetail(error);
							if (!outlet || !session.incompleteReasons.size)
								this.setError(session, `post_execution_capture:${detail}`);
							// Its command captures the effects whole: what it observed joins the command's evidence, measured from the command's start.
							if (unattributed?.complete && !unattributed.incompleteReasons.length)
								writer!.observation = unattributed;
							else markSessionUnadoptable(session, `nested_capture:${detail}`, "terminate");
						}
						const exit = exitOutcome(outcome);
						return {
							kind: "executed",
							output: outcome.output,
							exit,
							...(reusable !== undefined ? { reusable } : {}),
						};
					} catch (error) {
						if (stage !== "capture" || !domain || session.signal.aborted || work.signal.aborted)
							throw error;
						this.setError(session, failureDetail(error), "bypasses");
						return { kind: "bypass" };
					} finally {
						resolveOwnership?.();
						releaseRunning?.();
						await inputCheck;
						const durationMs = Math.max(0, performance.now() - started);
						if (!outlet) this.add(session, "executionMs", durationMs);
						if (!transactionFinishing)
							await transaction.abort(stage === "capture" ? true : undefined).catch(() => undefined);
						if (writer) {
							writer.endedAt ??= Date.now();
							if (writer.trace.kind === "traced") {
								const activeTail = writer.trace.tail;
								if (session.signal.aborted) {
									// Aborted sessions are discarded and never sealed; avoid parsing large BPF trace tails
									// synchronously on the JS event loop while the Actor is waiting to run.
									writer.trace = {
										kind: "settled",
										writes: [{ at: writer!.startedAt, opened: true }],
									};
								} else {
									writer.trace = await activeTail.read().then(
										(snapshot): WriterTraceState => ({
											kind: "settled",
											writes: snapshot.writes,
											unsafe: snapshot.unsafe,
										}),
										(): WriterTraceState => ({
											kind: "settled",
											writes: [{ at: writer!.startedAt, opened: true }],
										}),
									);
								}
								await activeTail[Symbol.asyncDispose]();
							}
						}
					}
				} finally {
					this.handoffs.complete(weakKey, acquired.work);
				}
			},
			domain?.pid,
		);
	}
	private prepareReplay(
		plan: ReadyProcessPlan,
		projection: ExecutionPathProjection,
		options: {
			workspace?: Pick<WorkspaceSandboxService, "commitDelta">;
			privateStorage?: string;
			acquired?: {
				readonly producer?: ProcessHandoff;
				readonly waiting?: readonly TimelineInterval[];
			};
		} = {},
	) {
		const { artifacts, certificate, validate } = plan;
		return {
			validate,
			exit: certificate.result.exit,
			outputStatusFlags: certificate.result.outputStatusFlags,
			observedMs: certificate.result.observedProcessMs ?? 0,
			output: loadOutputEvents(artifacts, certificate.result.journal),
			computation: reusedComputation(certificate, options.acquired),
			commitEffects: () =>
				replayFilesystemEffects(
					options.workspace ?? this.replayWorkspace,
					this.store,
					artifacts,
					certificate.result.journal,
					projection,
					options.privateStorage,
				),
		};
	}
	private async planPrototype(
		prototype: ExecPrototype,
		projection: ExecutionPathProjection,
		accept: (producer: ProcessProducerProof) => boolean,
		options: Parameters<LinuxProcessReuseBackend["plan"]>[4],
	) {
		const exactKey = processWeakKey(prototype);
		const bytesOnly = byteStreamPrototype(prototype);
		const bytesKey = bytesOnly ? processWeakKey(bytesOnly) : undefined;
		const silent = silentStderrPrototype(prototype);
		const silentKey = silent ? processWeakKey(silent) : undefined;
		const exactStdoutSilent = exactStdoutSilentStderrPrototype(prototype);
		const exactStdoutSilentKey = exactStdoutSilent ? processWeakKey(exactStdoutSilent) : undefined;
		const keys = [
			exactKey,
			...(bytesKey ? [bytesKey] : []),
			...(silentKey ? [silentKey] : []),
			...(exactStdoutSilentKey ? [exactStdoutSilentKey] : []),
		];
		return this.plan(keys, prototype.executablePath, projection, accept, options);
	}
	private async plan(
		weakKeys: readonly Sha256Digest[],
		executablePath: string,
		projection: ExecutionPathProjection,
		acceptProducer: (producer: ProcessProducerProof) => boolean,
		{
			session,
			live,
			artifacts,
			excludedCertificates,
			includeStore,
			signal = session?.signal,
			skipInitialValidate = false,
			parentProof,
			validationCache,
		}: {
			session?: ActiveSession;
			live?: readonly ProcessProvenanceCertificate[];
			artifacts?: ReadonlyMap<Sha256Digest, VerifiedArtifactClosure>;
			excludedCertificates?: ReadonlySet<Sha256Digest>;
			includeStore?: boolean;
			signal?: AbortSignal;
			skipInitialValidate?: boolean;
			parentProof?: ReturnType<typeof executionDomainProof>;
			validationCache?: SharedValidationCache;
		} = {},
	): Promise<ReadyProcessPlan | undefined> {
		if (!weakKeys.length) return;
		if (!live?.length && !(await this.store.hasAnyWeakKey(weakKeys, executablePath, signal))) return;
		await using privateReads = session ? FilesystemReadView.ambient() : undefined;
		let proof = session
			? undefined
			: parentProof && !parentProof.reason && parentProof.root === projection.sourceRoot
				? parentProof.snapshot()
				: executionDomainProof((await this.resolveReady()).collector, projection.sourceRoot);
		try {
			// Proof reads belong to the caller's excluded lookup interval, even when file capture emits owned receipts.
			const plan = (
				await TimelineInterval.collect(() =>
					this.planner.plan({
						weakKey: weakKeys[0]!,
						weakKeys,
						executablePath,
						acceptProducer,
						excludedCertificates,
						signal,
						contract: {
							sink: "buffered",
							orderedJournal: true,
							transactionalEffects: true,
						},
						validation: {
							resolvePath: (logicalPath) => projection.toPhysical(logicalPath),
							acceptedTaints: acceptedReplayTaints(),
							...(!session && validationCache && parentProof && !parentProof.reason
								? {
										sharedCache: validationCache,
										cacheVersion: () => parentProof.version(),
									}
								: {}),
							...(session
								? {
										readView: (physical: string) =>
											projection.isWorkspacePhysical(physical) ? privateReads : undefined,
										...(session.workspace.projectMetadata
											? {
													projectMetadata: (physical: string, stat: BigIntStats) =>
														projection.isWorkspacePhysical(physical)
															? session.workspace.projectMetadata!(stat)
															: stat,
												}
											: {}),
										...(session.workspace.liveSourceIdentity
											? {
													liveSourceIdentity: (physical: string, stat: BigIntStats) =>
														projection.isWorkspacePhysical(physical)
															? session.workspace.liveSourceIdentity!(stat)
															: undefined,
												}
											: {}),
									}
								: {}),
						},
						...(live
							? {
									live: {
										certificate: live,
										artifacts,
										acceptedTaints: acceptedReplayTaints(),
									},
								}
							: {}),
						...(includeStore !== undefined ? { includeStore } : {}),
					}),
				)
			).output;
			for (const [metric, value] of [
				["validationCandidates", plan.lookup.candidateCertificates],
				["validationPathsets", plan.lookup.pathsetsValidated],
				["validationFilesRead", plan.lookup.filesRead],
				["validationBytesRead", plan.lookup.bytesRead],
				["validationArtifactsLoaded", plan.lookup.artifactsLoaded],
				["validationArtifactBytesRead", plan.lookup.artifactBytesRead],
			] as const) {
				this.add(session, metric, value);
			}
			if (plan.kind === "miss" && plan.lookup.candidateCertificates > 0) {
				const detail = `reuse_miss:${plan.reasons.join(",")}${plan.indeterminateReasons?.length ? `(${plan.indeterminateReasons.join(",")})` : ""}${plan.changedDependencies?.length ? `:${plan.changedDependencies.join(",")}` : ""}`;
				if (session) this.setError(session, detail);
				else this.setError(undefined, `actor_${detail}`);
			}
			if (plan.kind === "miss") return;
			if (this.unstableEvidence.has(this.evidenceStabilityKey(plan.certificate))) {
				await plan.artifacts.dispose();
				return;
			}
			const validate =
				proof?.seal(plan.certificate.dependencyCertificate.dependencies, (target) =>
					projection.toPhysical(target),
				) ?? (() => true);
			if (!skipInitialValidate && !validate()) {
				this.setError(session, `input_admission:${proof?.reason}`);
				await plan.artifacts.dispose();
				return;
			}
			if (proof) {
				// This closure belongs to this lookup alone; its existing artifact lifetime also owns the proof.
				const dispose = plan.artifacts.dispose.bind(plan.artifacts);
				const { close } = proof;
				Object.defineProperty(plan.artifacts, "dispose", {
					value: () => dispose().finally(close),
				});
				proof = undefined;
			}
			return { ...plan, validate };
		} finally {
			proof?.close();
		}
	}
	private isLearningHeldExec(observation: ReturnType<LinuxProcessReuseBackend["observations"]["getStore"]>, scope?: ExecutionScope): boolean {
		const limit = speculativeConfig().processReuse.learnedLaunches;
		return Boolean(observation?.learn) && !observation!.closed && sameScope(observation!.scope, scope) &&
			observation!.discovered < limit && observation!.pending < limit;
	}
	private inspectHeldExecTarget(process: HeldExecProcess, reuseEnabled: boolean, awaitStore: false):
		| { readonly kind: "bypass" }
		| { readonly kind: "async" }
		| { readonly kind: "resolved"; readonly sourceRoot: string; readonly cwd: string; readonly argv?: readonly string[]; readonly installed: string; readonly executable: string; readonly installedStat?: BigIntStats; readonly projection: ExecutionPathProjection; readonly executablePath: string; readonly available: boolean };
	private inspectHeldExecTarget(process: HeldExecProcess, reuseEnabled: boolean, awaitStore: true): Promise<
		| { readonly kind: "bypass" }
		| { readonly kind: "resolved"; readonly sourceRoot: string; readonly cwd: string; readonly argv?: readonly string[]; readonly installed: string; readonly executable: string; readonly installedStat?: BigIntStats; readonly projection: ExecutionPathProjection; readonly executablePath: string; readonly available: boolean }
	>;
	private inspectHeldExecTarget(process: HeldExecProcess, reuseEnabled: boolean, awaitStore: boolean): unknown {
		const sourceRoot = path.resolve(process.sourceRoot);
		const cwd = readlinkSync(`/proc/${process.pid}/cwd`);
		if (!pathContains(sourceRoot, cwd))
			return awaitStore ? Promise.resolve({ kind: "bypass" as const }) : { kind: "bypass" as const };
		const installed = `/proc/${process.pid}/exe`;
		const name = readlinkSync(installed);
		let installedStat: BigIntStats | undefined;
		const executable = name.endsWith(" (deleted)")
			? ((installedStat = statSync(installed, { bigint: true })).nlink ? name : name.slice(0, -10))
			: name;
		const projection = new ExecutionPathProjection({ sourceRoot, workspaceRoot: sourceRoot });
		const executablePath = projection.toLogical(executable);
		let commandKeyLoaded = false;
		let cachedArgv: string[] | undefined;
		let cachedCommandKey: string | undefined;
		const getCommandKey = (): string | undefined => {
			if (!commandKeyLoaded) {
				commandKeyLoaded = true;
				cachedArgv = readHeldExecArgv(process.pid);
				cachedCommandKey = cachedArgv ? processCommandKey(executablePath, cachedArgv) : undefined;
			}
			return cachedCommandKey;
		};
		const resolved = (available: boolean) => ({
			kind: "resolved" as const,
			sourceRoot,
			cwd,
			...(cachedArgv ? { argv: cachedArgv } : {}),
			installed,
			executable,
			installedStat,
			projection,
			executablePath,
			available,
		});
		const handoffAvailable = (): boolean => {
			if (!this.handoffs.mayHaveExecutable(executablePath, true)) return false;
			const commandKey = getCommandKey();
			return commandKey === undefined || this.handoffs.mayHaveCommand(commandKey, executablePath, true);
		};
		if (!reuseEnabled) return awaitStore ? Promise.resolve(resolved(false)) : resolved(false);
		if (handoffAvailable()) return awaitStore ? Promise.resolve(resolved(true)) : resolved(true);
		const storeFast = this.store.inspectAvailabilityFast(executablePath, getCommandKey, process.signal);
		if (storeFast !== undefined) {
			const res = resolved(storeFast || handoffAvailable());
			return awaitStore ? Promise.resolve(res) : res;
		}
		if (!awaitStore) return { kind: "async" as const };
		return this.store
			.inspectAvailability(executablePath, getCommandKey, process.signal)
			.then((found) => resolved(found === undefined ? true : found || handoffAvailable()));
	}
	private decideHeldExec(
		process: HeldExecProcess,
		scope?: ExecutionScope,
		record?: ActorImageRecorder,
		parentSteps?: string,
		onReplay?: (info: ReplayedActorChild) => void,
		passiveRecord?: ActorImageRecorder,
		preBarrier = false,
		parentProof?: ReturnType<typeof executionDomainProof>,
		validationCache?: SharedValidationCache,
	): Promise<HeldExecDecision> {
		return withForegroundPriority(
			() =>
				withPriorityIO(() =>
					this.decideHeldExecInner(
						process,
						scope,
						record,
						parentSteps,
						onReplay,
						passiveRecord,
						preBarrier,
						parentProof,
						validationCache,
					),
				),
			false,
		);
	}
	private async decideHeldExecInner(
		process: HeldExecProcess,
		scope?: ExecutionScope,
		record?: ActorImageRecorder,
		parentSteps?: string,
		onReplay?: (info: ReplayedActorChild) => void,
		passiveRecord?: ActorImageRecorder,
		preBarrier = false,
		parentProof?: ReturnType<typeof executionDomainProof>,
		validationCache?: SharedValidationCache,
	): Promise<HeldExecDecision> {
		const observation = this.observations.getStore();
		let releaseLearning: (() => void) | undefined;
		const measured = (decision: HeldExecDecision): HeldExecDecision => {
			if (decision.kind === "replay" && observation?.claims) {
				const settle = decision.settle;
				const claims = observation.claims;
				Atomics.add(claims, 0, 1);
				decision = {
					...decision,
					settle: releaseOnce((consumed: boolean) => {
						if (!consumed) Atomics.sub(claims, 0, 1);
						return settle?.(consumed);
					}),
				};
			}
			if (releaseLearning && decision.kind === "continue" && decision.observeCompletion) {
				const complete = decision.observeCompletion;
				const release = releaseLearning;
				releaseLearning = undefined;
				decision = {
					...decision,
					observeCompletion: async (...args) => {
						try {
							await complete(...args);
						} finally {
							release();
						}
					},
				};
			}
			decision =
				decision.kind === "continue"
					? { ...decision, observeCompletion: decision.observeCompletion && AsyncLocalStorage.bind(decision.observeCompletion) }
					: {
							...decision,
							...(decision.verifyAfterBarrier
								? { verifyAfterBarrier: AsyncLocalStorage.bind(decision.verifyAfterBarrier) }
								: {}),
							validate: AsyncLocalStorage.bind(decision.validate),
							commit: AsyncLocalStorage.bind(decision.commit),
							adopted: decision.adopted && AsyncLocalStorage.bind(decision.adopted),
							settle: decision.settle && AsyncLocalStorage.bind(decision.settle),
						};
			return !observation || observation.closed || !sameScope(observation.scope, scope)
				? decision
				: { ...decision, observeTiming: (timing) => { if (!observation.closed) observation.heldClock.record(timing); } };
		};
		const learning = this.isLearningHeldExec(observation, scope);
		const order = observation ? Atomics.add(observation.ordering, 0, 1) + 1 : 0;
		let settle: ((consumed: boolean) => void | Promise<void>) | undefined;
		this.add(undefined, "requests");
		try {
			process.signal?.throwIfAborted();
			const reuseEnabled = observation?.reuseEnabled !== false;
			if (!learning && !record && !reuseEnabled) {
				this.add(undefined, "misses");
				return measured({ kind: "continue" });
			}
			const fastTarget = this.inspectHeldExecTarget(process, reuseEnabled, false);
			const target =
				fastTarget.kind === "async"
					? await this.inspectHeldExecTarget(process, reuseEnabled, true)
					: fastTarget;
			if (target.kind === "bypass") {
				this.setError(undefined, "actor_bypass:cwd_outside_workspace", "bypasses");
				return measured({ kind: "continue" });
			}
			const { sourceRoot, cwd, argv: prefetchedArgv, installed, executable, projection, executablePath, available } = target;
			let { installedStat } = target;
			if (!learning && !available && !record) {
				this.add(undefined, "misses");
				return measured({ kind: "continue" });
			}
			const completionRecorder = record ?? passiveRecord;
			const descriptorNames = checkReplayableDescriptors(process.pid);
			installedStat ??= statSync(installed, { bigint: true });
			if (learning) {
				const learnLimit = speculativeConfig().processReuse.learnedLaunches;
				observation!.discovered++;
				observation!.pending++;
				if (observation!.discovered >= learnLimit || observation!.pending >= learnLimit)
					observation!.syncIntercept?.();
				releaseLearning = releaseOnce(() => {
					observation!.pending--;
					if (observation!.discovered < learnLimit && observation!.pending < learnLimit)
						observation!.syncIntercept?.();
				});
			}
			const prefetched = { cwd, argv: prefetchedArgv, statusText: process.statusText };
			const snapshot =
				inspectHeldExecProcessSync(process.pid, executable, true, descriptorNames, prefetched) ??
				(await inspectHeldExecProcess(process.pid, executable, true, descriptorNames, prefetched));
			if (!validProcessContext(snapshot.context)) throw new Error("held process descriptors are not replayable");
			if (!pathContains(sourceRoot, snapshot.cwd)) {
				this.setError(undefined, "actor_bypass:cwd_outside_workspace", "bypasses");
				return measured({ kind: "continue" });
			}
			const platformFingerprint = this.resolvedPlatformFingerprint ?? (await this.resolvePlatformFingerprint());
			const stepContext = controlledSubcomputeChannel(snapshot.environment)?.identity ?? parentSteps;
			const lineage: Omit<ObservedProcessLineage, "exitOrder"> | undefined =
				learning && observation && !observation.closed
					? { pid: process.pid, ancestors: readProcessAncestors(process.pid) }
					: undefined;
			const recordLearnedBinding = (prototype: ExecPrototype, durationMs: number) => {
				if (!learning || observation!.closed || !snapshot.outputRoute) return;
				const weakKey = processWeakKey(prototype);
				if (this.unadoptableWeakKeys.has(weakKey)) return;
				const bytesPrototype = byteStreamPrototype(prototype);
				const aliasKey = bytesPrototype ? processWeakKey(bytesPrototype) : undefined;
				const { argv, context: _context, ...invocation } = snapshot;
				const binding = this.handoffs.observe(weakKey, executablePath, scope!, {
					...invocation, ...boundEnvironment(invocation.environment), argv0: argv[0]!, args: argv.slice(1),
					cwd: projection.toLogical(snapshot.cwd), executable: executablePath, sourceRoot,
					outputRoute: snapshot.outputRoute,
				}, durationMs, aliasKey);
				if (!binding) return;
				const limit = Math.min(this.store.limits.maxCertificates, speculativeConfig().processReuse.learnedLaunches);
				const victim = observation!.learned.has(weakKey) ? weakKey :
					observation!.bindings.size >= limit ? observation!.learned.keys().next().value : undefined;
				if (victim !== undefined) {
					const victimOrder = observation!.learned.get(victim)!;
					observation!.bindings.delete(victimOrder);
					observation!.bindingLineage.delete(victimOrder);
					observation!.learned.delete(victim);
				}
				if (observation!.bindings.size < limit) {
					observation!.bindings.set(order, binding);
					if (lineage)
						observation!.bindingLineage.set(order, {
							...lineage,
							exitOrder: Atomics.load(observation!.ordering, 0),
						});
					observation!.learned.set(weakKey, order);
				}
			};
			if (!available) {
				this.add(undefined, "misses");
				const cachedExe = installedStat.nlink ? cachedCapture(installedStat, executable) : undefined;
				let deferredPrototype: Promise<ExecPrototype | undefined> | undefined;
				const buildDeferredPrototype = (): Promise<ExecPrototype | undefined> =>
					(deferredPrototype ??= (async () => {
						let digest: `sha256:${string}`;
						if (cachedExe) {
							digest = `sha256:${cachedExe.hash}`;
						} else {
							if (!installedStat.nlink) return undefined;
							const currentStat = await stat(executable, { bigint: true }).catch(() => undefined);
							if (!currentStat || !sameFilesystemIdentity(installedStat, currentStat)) return undefined;
							digest = (await TimelineInterval.collect(() => hashExecutableFile(executable, process.signal))).output;
						}
						return bufferedProcessPrototype(snapshot, projection, digest, platformFingerprint, stepContext);
					})());
				return measured({
					kind: "continue",
					observeCompletion:
						learning || completionRecorder
							? async (durationMs, clock) => {
									if (durationMs === undefined || process.signal?.aborted) return;
									if (learning && !observation!.closed && snapshot.outputRoute) {
										const built = await buildDeferredPrototype();
										if (built) recordLearnedBinding(built, durationMs);
									}
									if (clock)
										await completionRecorder?.(process.pid, buildDeferredPrototype, snapshot, installedStat, clock);
								}
							: undefined,
				});
			}
			const cachedExe = installedStat.nlink ? cachedCapture(installedStat, executable) : undefined;
			const digest: `sha256:${string}` = cachedExe
				? `sha256:${cachedExe.hash}`
				: (
						await TimelineInterval.collect(async () => {
							const takenAt = Date.now();
							const captured = await withPriorityIO(() =>
								captureFileDigest(installed, Infinity, process.signal, false, undefined, installedStat),
							);
							if (installedStat.nlink && sameFilesystemIdentity(installedStat, captured.stat))
								rememberCapture(captured, takenAt);
							return `sha256:${captured.hash}` as const;
						})
					).output;
			const prototype = bufferedProcessPrototype(
				snapshot,
				projection,
				digest,
				platformFingerprint,
				stepContext,
			);
			const weakKey = processWeakKey(prototype);
			const bytesPrototype = byteStreamPrototype(prototype);
			const aliasKey = bytesPrototype ? processWeakKey(bytesPrototype) : undefined;
			const silentPrototype = silentStderrPrototype(prototype);
			const silentStderrKey = silentPrototype ? processWeakKey(silentPrototype) : undefined;
			const exactStdoutSilentPrototype = exactStdoutSilentStderrPrototype(prototype);
			const exactStdoutSilentStderrKey = exactStdoutSilentPrototype
				? processWeakKey(exactStdoutSilentPrototype)
				: undefined;
			const weakKeys = [
				weakKey,
				...(aliasKey ? [aliasKey] : []),
				...(silentStderrKey ? [silentStderrKey] : []),
				...(exactStdoutSilentStderrKey ? [exactStdoutSilentStderrKey] : []),
			];
			const continued = () => measured({
				kind: "continue",
				observeCompletion: (learning || completionRecorder) ? async (durationMs, clock) => {
					if (durationMs === undefined || process.signal?.aborted) return;
					recordLearnedBinding(prototype, durationMs);
					if (clock) await completionRecorder?.(process.pid, prototype, snapshot, installedStat, clock);
				} : undefined,
			});
			if (
				!this.handoffs.mayHaveAnyKey(weakKeys) &&
				this.store.hasAnyWeakKeyFast(weakKeys, prototype.executablePath, process.signal) === false
			) {
				this.add(undefined, "misses");
				return continued();
			}
			const accepted = (producer: ProcessProducerProof) =>
				actorReplayProducer(producer, sensitivePaths(this.options.storeRoot, this.options.deniedPaths));
			const result = await this.handoffs.acquire({
				key: weakKey,
				aliasKey,
				silentStderrKey,
				exactStdoutSilentStderrKey,
				scope,
				join: false,
				signal: process.signal,
				lookup: (live, excludedCertificates, artifacts, includeStore) =>
					this.plan(weakKeys, prototype.executablePath, projection, accepted, {
						live,
						artifacts,
						excludedCertificates,
						includeStore,
						signal: process.signal,
						skipInitialValidate: true,
						parentProof,
						validationCache,
					}),
			});
			const acquired = result.kind === "hit" ? result : undefined;
			settle = acquired?.settle;
			const { plan } = acquired ?? {};
			if (!acquired || !plan || plan.certificate.result.exit.kind !== "code") {
				this.add(undefined, "misses");
				return continued();
			}
			const replay = this.prepareReplay(plan, projection, {
				workspace: observation?.effects ?? this.replayWorkspace,
				acquired,
			});
			const { output, computation } = replay;
			const hasWorkspaceEffects = plan.certificate.result.journal.some((item) => item.kind === "workspace");
			const decision = measured({
				kind: "replay",
				exitCode: (replay.exit as { kind: "code"; code: number }).code,
				...(replay.outputStatusFlags ? { outputStatusFlags: replay.outputStatusFlags } : {}),
				...(preBarrier
					? {
							verifyAfterBarrier: () => {
								try {
									const afterDescriptors = checkReplayableDescriptors(process.pid);
									const afterContext = captureProcessContextSync(process.pid, afterDescriptors, false);
									return (
										afterContext.key === snapshot.context.key &&
										afterContext.umask === snapshot.context.umask &&
										readlinkSync(`/proc/${process.pid}/cwd`) === snapshot.cwd
									);
								} catch {
									return false;
								}
							},
						}
					: {}),
				validate: replay.validate,
				settle,
				output,
				commit: async () => {
					if (!hasWorkspaceEffects) return;
					try {
						process.signal?.throwIfAborted();
						await replay.commitEffects();
					} catch (error) {
						this.setError(undefined, `actor_child_commit:${errorMessage(error)}`);
						throw error;
					}
				},
				adopted: () => {
					const binding = acquired.producer?.binding;
					if (observation && !observation.closed && sameScope(observation.scope, scope)) {
						if (
							binding &&
							this.handoffs.resolveBinding(binding, scope) &&
							observation.bindings.size < this.store.limits.maxCertificates
						) {
							observation.bindings.set(order, binding);
							if (lineage)
								observation.bindingLineage.set(order, {
									...lineage,
									exitOrder: Atomics.load(observation.ordering, 0),
								});
						}
						// Native acknowledgement consumes borrowed inputs; lookup alone is validation.
						observation.computations.push(computation);
					}
					this.recordHit(acquired.producer?.scope, acquired.joined, undefined, scope);
					this.add(undefined, "reusedProcessMs", replay.observedMs);
					onReplay?.({
						outputEndpoints: snapshot.context.outputEndpoints,
						hasWorkspaceEffects,
						dependencies: plan.certificate.dependencyCertificate.dependencies,
						taints: plan.certificate.dependencyCertificate.taints,
					});
					if (scope)
						acquired.producer?.ownership.adopted({
							scope,
							id: process.id,
							sequence: order,
							backend: "linux_process_reuse",
							operationIdentity: weakKey,
							executionMs: replay.observedMs,
							computation,
						});
				},
			});
			settle = undefined;
			return decision;
		} catch (error) {
			this.setError(undefined, `actor_child:${errorMessage(error)}`, "bypasses");
			return measured({ kind: "continue" });
		} finally {
			try {
				await settle?.(false);
			} finally {
				releaseLearning?.();
			}
		}
	}
	private add(session: ActiveSession | undefined, metric: CountedReuseMetric, value = 1): void {
		if (session) this.counters[metric] += value;
		(session?.metrics ?? this.actorCounters)[metric] += value;
		const observation = !session && this.observations.getStore();
		if (observation && !observation.closed) observation.metrics[metric] += value;
	}
	private recordHit(
		producer: ExecutionScope | undefined,
		joined: boolean,
		session?: ActiveSession,
		scope: ExecutionScope | undefined = session?.scope,
	): void {
		for (const metric of [
			"hits",
			...(joined ? (["joinedHits"] as const) : []),
			producer && scope
				? sameScope(producer, scope)
					? "sameTurnHits"
					: "crossTurnHits"
				: "unattributedHits",
		] as const)
			this.add(session, metric);
	}
	private setError(session: ActiveSession | undefined, detail: string, countedAs?: CountedReuseMetric): void {
		if (countedAs) this.add(session, countedAs);
		const limit = speculativeConfig().processReuse.diagnosticCharacters;
		detail = detail.length > limit ? `${detail.slice(0, Math.max(0, limit - 1))}…` : detail;
		this.counters.lastError = detail;
		(session?.metrics ?? this.actorCounters).lastError = detail;
		const observation = !session && this.observations.getStore();
		if (observation && !observation.closed) observation.metrics.lastError = detail;
	}
	private async createProcessInterposition(session: ActiveSession, ready: ReadyBackend) {
		const dispatcher = path.join(session.processRoot, "routing", "dispatcher");
		session.signal?.throwIfAborted();
		await mkdir(path.dirname(dispatcher));
		try {
			await link(ready.dispatcher, dispatcher);
		} catch {
			await copyFile(ready.dispatcher, dispatcher);
			await chmod(dispatcher, 0o755);
		}
		return dispatcher;
	}
	/** Retain the learned launch authority and the input evidence used for local preparation. */
	private async boundRequest(
		binding: ProcessExecutionBinding,
		invocation: BoundProcessInvocation,
		projection: ExecutionPathProjection,
		signal: AbortSignal,
		launch = false,
	) {
		const cwd = projection.toPhysical(invocation.cwd);
		const executable = projection.toPhysical(invocation.executable);
		if (!cwd || !executable) throw new Error("bound process paths are unmapped");
		const environment = launch && invocation.stepIdentity
			? { ...invocation.environment, ...await controlledRuntimeEnvironment(invocation.environment, false) }
			: invocation.environment;
		const request = { ...invocation, cwd, environment };
		const identity = launch ? controlledSubcomputeChannel(environment)?.identity : invocation.stepIdentity;
		const prototype = await this.prototype(projection, request, executable, identity);
		if (processWeakKey(prototype) !== binding.key) throw new Error("bound process execution context changed");
		signal.throwIfAborted();
		return { request, executable, prototype };
	}
	private async prototype(
		projection: ExecutionPathProjection,
		request: ProcessArguments,
		executable: string,
		stepIdentity = controlledSubcomputeChannel(request.environment)?.identity,
		scheduling?: ProcessSchedulingContext,
	): Promise<ExecPrototype> {
		const [digest, ready, effectiveScheduling] = await Promise.all([
			hashExecutableFile(request.imageSource ?? executable),
			this.resolveReady(),
			scheduling ? Promise.resolve(scheduling) : captureProcessScheduling(process.pid).then(forkedProcessScheduling),
		]);
		return bufferedProcessPrototype(
			{
				...request,
				executable,
				argv: [request.argv0, ...request.args],
				context: request.directContext ?? routedProcessIdentity(ready.executionContext, request, effectiveScheduling),
			},
			projection,
			digest,
			await this.resolvePlatformFingerprint(),
			stepIdentity,
		);
	}
}
function bufferedProcessPrototype(
	snapshot: HeldExecSnapshot,
	projection: ExecutionPathProjection,
	executableDigest: Sha256Digest,
	platformFingerprint: string,
	stepIdentity?: string,
) {
	const { context } = snapshot;
	const contextDigest = (key: string) => stepIdentity ? digestObject([key, stepIdentity]) : sha256Digest(key);
	const streamKey = byteStreamContextKey(context);
	const silentStderrKey = silentStderrContextKey(context);
	const exactStdoutSilentStderrKey = exactStdoutSilentStderrContextKey(context);
	const distinctStderr = hasDistinctObservedStderr(context);
	const observedOutputs = hasObservedOutputStreams(context);
	return createExecPrototype({
		executablePath: projection.toLogical(snapshot.executable),
		invocation: snapshot.invocation,
		executableDigest,
		argv: snapshot.argv,
		logicalCwd: projection.toLogical(snapshot.cwd),
		environment: snapshot.environment,
		umask: context.umask,
		processContextDigest: contextDigest(context.key),
		...(streamKey ? { byteStreamContextDigest: contextDigest(streamKey) } : {}),
		...(silentStderrKey ? { silentStderrContextDigest: contextDigest(silentStderrKey) } : {}),
		...(exactStdoutSilentStderrKey
			? { exactStdoutSilentStderrContextDigest: contextDigest(exactStdoutSilentStderrKey) }
			: {}),
		...(distinctStderr ? { distinctObservedStderr: true as const } : {}),
		...(observedOutputs ? { observedOutputStreams: true as const } : {}),
		stdin: { type: "closed", eof: true },
		fileDescriptorTableComplete: true,
		inheritedFDs: context.descriptorTypes.map((type, fd) => ({
			fd,
			type,
			flagsDigest: sha256Digest(`${context.key}\0${fd}`),
			...(fd === 0 ? { eof: true } : {}),
		})),
		platformFingerprint,
	});
}
const ownedDependency = (computation: TimelineInterval): TimelineDependency => ({
	computation,
	owned: true,
	shared: [computation],
});
function recordProcessDependency(session: ActiveSession, dependency: TimelineDependency, pid?: number) {
	if (pid !== undefined) processDependencyPIDs.set(dependency, pid);
	session.computations.push(dependency);
}
async function measureProcess<T>(session: ActiveSession, execute: () => Promise<T>, pid?: number) {
	const first = session.computations.length;
	const result = await TimelineInterval.measure(execute, () =>
		session.computations.slice(first).filter((input) => processDependencyPIDs.get(input) === pid),
	);
	recordProcessDependency(session, ownedDependency(result.computation), pid);
	return result.output;
}
/** Optimistic execution boundaries: control wins over sibling overlap; original producers keep their own clocks. */
class ActorHeldClock {
	private readonly spans: HeldExecClock[][] = [[], []];
	record(timing: HeldExecTiming): void {
		for (const [index, clock] of [
			{ startedAt: timing.requestedAt, completedAt: timing.completedAt },
			timing.native,
		].entries()) {
			if (!clock || clock.completedAt <= clock.startedAt) continue;
			const spans = this.spans[index]!;
			let start = clock.startedAt;
			let end = clock.completedAt;
			let left = 0;
			let right = spans.length;
			while (left < right) {
				const middle = (left + right) >>> 1;
				if (spans[middle]!.completedAt < start) left = middle + 1;
				else right = middle;
			}
			while (right < spans.length && spans[right]!.startedAt <= end) {
				start = Math.min(start, spans[right]!.startedAt);
				end = Math.max(end, spans[right++]!.completedAt);
			}
			spans.splice(left, right - left, { startedAt: start, completedAt: end });
		}
	}
	dependencies(): TimelineDependency[] {
		const result: TimelineDependency[] = [];
		for (const [index, spans] of this.spans.entries())
			if (spans.length) {
				const computation = new TimelineInterval(
					spans[0]!.startedAt,
					spans.at(-1)!.completedAt,
					index ? result : [],
					index ? spans : undefined,
				);
				result.push({
					computation,
					...(index ? { owned: true } : { overhead: true }),
					shared: spans,
				});
			}
		return result;
	}
}
function reusedComputation(
	certificate: ProcessProvenanceCertificate,
	acquired?: {
		readonly producer?: ProcessHandoff;
		readonly waiting?: readonly TimelineInterval[];
	},
): TimelineDependency {
	const computation =
		acquired?.producer?.computation ??
		TimelineInterval.restore(certificate.result.computation) ??
		TimelineInterval.unknownReuse(`${certificate.id}:${certificate.createdAt}`);
	return { computation, shared: acquired?.waiting, reused: true };
}
function markSessionUnadoptable(session: ActiveSession, reason: string, scope: UnadoptableScope): void {
	session.incompleteReasons.add(reason);
	if (session.adoptable) {
		session.onUnadoptable?.(reason, scope);
	}
}
function watchLiveAdoptability(
	active: () => boolean,
	probe: () => Promise<boolean>,
	signal?: AbortSignal,
): () => void {
	let stopped = !active();
	let checking = false;
	const tick = () => {
		if (stopped || checking || !active()) return;
		checking = true;
		void probe().then((hit) => { if (hit) stop(); }).finally(() => { checking = false; });
	};
	const timer = stopped ? undefined : setInterval(tick, speculativeConfig().nativeBuild.domainPollMs);
	timer?.unref?.();
	const stop = () => {
		stopped = true;
		if (timer) clearInterval(timer);
	};
	if (!stopped) {
		tick();
		signal?.addEventListener("abort", stop, { once: true });
	}
	return stop;
}
async function sealSessionEvidence(
	session: ActiveSession,
	external: Awaited<ReturnType<typeof privateCommits>>,
) {
	const capture = await captureSessionInterval(session);
	session.sealing.topLevelEvidence = {
		complete: false,
		dependencies: [],
		taints: ["trace_incomplete"],
	};
	if (!capture.complete) {
		markSessionUnadoptable(session, `top_capture:${capture.reason}`, "terminate");
		return [];
	}
	const effects = diffWorkspaceStructures(capture.before, capture.after, capture.changes, session.projection);
	if (!effects.complete) {
		markSessionUnadoptable(session, `top_effects:${effects.reason ?? "incomplete"}`, "terminate");
		throw new Error(`top-level workspace effects are incomplete: ${effects.reason ?? "unknown"}`);
	}
	const committedChanges = sandboxWorkspaceChanges(session.sourceRoot, effects);
	if (!session.adoptable || session.incompleteReasons.size > 0) {
		if (committedChanges.length || external.changes.length) session.workspace.processCoverage?.observeWrite();
		return committedChanges;
	}
	try {
		const writers = evidenceSources(sessionWriters(session));
		const evidence = await captureDependencies(
			session,
			capture.before,
			writers.flatMap((writer) => writer.observation ?? []),
			effects,
			external,
			writers.flatMap((writer) => writer.evidence ?? []),
			undefined,
			session.sealing.hostStartVersion,
		);
		const retryableCoverage = Boolean(session.workspace.processCoverage?.plan());
		for (const reason of evidence.incompleteReasons) {
			if (
				retryableCoverage &&
				(reason === "workspace_directory_not_materialized" || reason === "partial_workspace_write")
			) {
				session.incompleteReasons.add(`top_evidence:${reason}`);
			} else {
				markSessionUnadoptable(session, `top_evidence:${reason}`, "whole_only");
			}
		}
		session.sealing.topLevelEvidence = {
			...evidence,
			complete: evidence.complete && session.incompleteReasons.size === 0,
		};
	} catch (error) {
		markSessionUnadoptable(session, `top_seal:${errorMessage(error)}`, "terminate");
	}
	return committedChanges;
}
async function rememberLiveWorkspaceFiles(
	session: ActiveSession,
	candidates: readonly {
		readonly logical: string;
		readonly physical: string;
		readonly expectedDigest?: Sha256Digest;
		readonly hostStat?: BigIntStats;
	}[],
	signal?: AbortSignal,
	view?: FilesystemReadView,
): Promise<void> {
	const files = session.inputs;
	const sourceIdentity = session.workspace.liveSourceIdentity;
	if (!files || !sourceIdentity || !candidates.length || files.remainingEntries <= 0 || files.remainingBytes <= 0)
		return;
	const maxReadBytes = speculativeConfig().filesystem.maxReadBytes;
	await mapFilesystem(
		candidates,
		async ({ logical, physical, expectedDigest, hostStat: knownHostStat }) => {
			if (files.hasSeen(logical) || files.remainingEntries <= 0 || files.remainingBytes <= 0) return;
			try {
				const hostStat = knownHostStat ?? sourceIdentity(await lstat(physical, { bigint: true }));
				if (!hostStat) return;
				const bytes = Number(hostStat.size);
				if (bytes > maxReadBytes || bytes > files.remainingBytes) return;
				const borrowed = await files.borrowDigest(logical, hostStat, files.contents, view);
				if (borrowed) {
					if (!expectedDigest || `sha256:${borrowed.hash}` === expectedDigest) files.remember(logical, borrowed);
					return;
				}
				if (files.remainingEntries <= 0 || bytes > files.remainingBytes) return;
				const takenAtMs = Date.now();
				const captured = await captureFileContent(
					logical,
					bytes,
					files.contents,
					{ stat: hostStat, realPath: logical, view },
					signal,
				);
				if (!sameFilesystemIdentity(captured.stat, hostStat)) return;
				if (expectedDigest && contentDigest(captured.content) !== expectedDigest) return;
				if (settledFilesystemStat(captured.stat, takenAtMs, logical))
					rememberCapture({ identity: fileIdentity(captured.stat), hash: captured.hash }, takenAtMs);
				files.remember(logical, captured);
			} catch {
				signal?.throwIfAborted();
			}
		},
		signal,
	);
}
const PSEUDO_VOLATILE_PATHS = ["/proc", "/sys", "/dev"] as const;
const POSIX_STICKY_BIT = 0o1000n;
const POSIX_GROUP_OTHER_WRITE_BITS = 0o022n;
function isPseudoVolatilePath(target: string): boolean {
	return containsAnyFilesystemPath(PSEUDO_VOLATILE_PATHS, target);
}
function isStickyTempDirectory(target: string, info: BigIntStats): boolean {
	return (
		info.isDirectory() &&
		!isPseudoVolatilePath(target) &&
		(info.mode & POSIX_STICKY_BIT) !== 0n &&
		(info.uid === 0n || info.uid === BigInt(process.getuid?.() ?? -1))
	);
}
/** Real (non-pseudo) host objects owned by root or the current user can be proven by eBPF host continuity even when group/world-writable. */
function isHostProofAdmissiblePath(target: string, info: BigIntStats, hostProofActive: boolean): boolean {
	if (!hostProofActive || isPseudoVolatilePath(target)) return false;
	const selfUid = BigInt(process.getuid?.() ?? -1);
	if (info.uid !== 0n && info.uid !== selfUid) return false;
	for (let current = path.dirname(target); ; current = path.dirname(current)) {
		try {
			const ancestor = lstatSync(current, { bigint: true });
			if (!ancestor.isDirectory() || (ancestor.uid !== 0n && ancestor.uid !== selfUid)) return false;
		} catch {
			return false;
		}
		if (current === path.dirname(current)) return true;
	}
}
async function captureDependencies(
	session: ActiveSession,
	snapshot: WorkspaceStructureSnapshot,
	observations: readonly ExecutionObservation[],
	effects: WorkspaceTransactionDiff,
	external: Awaited<ReturnType<typeof privateCommits>>,
	runs: readonly DynamicDependencyCertificate[] = [],
	privateBefore?: PrivatePrestate,
	hostStartVersion?: bigint,
) {
	if (!effects.complete) throw new Error(`workspace effects are incomplete: ${effects.reason}`);
	await using privateReads = FilesystemReadView.ambient();
	const hostReads = await (session.hostReads ??= FilesystemReadView.open());
	const processReuseCfg = speculativeConfig().processReuse;
	const volatilePaths = processReuseCfg.volatilePaths;
	const hasContentAddressed = processReuseCfg.contentAddressedPaths.length > 0;
	// Dynamic path/symlink walks stay scoped to a single captureDependencies pass.
	// Cross-execution host file digests may only be borrowed when hostProof continuity covers
	// [min(observedVersion, hostStartVersion), seal].
	const captureStartVersion = session.hostProof.version();
	const hostEntry = sharedWalk((target: string) => captureFilesystemEntry(target, undefined, hostReads));
	const ignoreMissingOrDenied = (error: unknown) => {
		if (missing(error)) return undefined;
		const code = (error as NodeJS.ErrnoException | undefined)?.code;
		if (code === "EACCES" || code === "EPERM") return "denied" as const;
		throw error;
	};
	// The pathname walk resolves links once per capture. Qualified prefixes are shared within this cut.
	// When eBPF hostProof is active, real (non-pseudo) root/self-owned paths that are volatile or group/other-writable
	// are admitted with needsContinuity=true and verified over [hostStartVersion, seal] via hostProof.verifySince.
	const hostInput = sharedWalk(
		async (
			target: string,
		): Promise<
			{ readonly captured: Awaited<ReturnType<typeof hostEntry>>; readonly needsContinuity: boolean } | undefined
		> => {
			const isVolatile = containsAnyFilesystemPath(volatilePaths, target);
			if (isVolatile && (hostStartVersion === undefined || isPseudoVolatilePath(target))) return;
			const captured = await hostEntry(target).catch(ignoreMissingOrDenied);
			if (
				!captured ||
				captured === "denied" ||
				(captured.info.uid !== 0n && captured.info.uid !== BigInt(process.getuid?.() ?? -1)) ||
				captured.link !== undefined ||
				(!captured.info.isFile() && !captured.info.isDirectory())
			)
				return;
			const writableByOthers = (captured.info.mode & POSIX_GROUP_OTHER_WRITE_BITS) !== 0n;
			if (writableByOthers && (hostStartVersion === undefined || isPseudoVolatilePath(target))) return;
			const parent = target === path.dirname(target) ? undefined : await hostInput(path.dirname(target));
			if (target !== path.dirname(target) && !parent) return;
			return {
				captured,
				needsContinuity: isVolatile || writableByOthers || parent?.needsContinuity === true,
			};
		},
	);
	const hostAbsenceAncestor = sharedWalk(
		async (target: string): Promise<{ readonly needsContinuity: boolean } | undefined> => {
			if (containsAnyFilesystemPath(volatilePaths, target) && (hostStartVersion === undefined || isPseudoVolatilePath(target)))
				return;
			for (let current = path.dirname(target); ; current = path.dirname(current)) {
				const statResult = await hostEntry(current).catch((error) => {
					if (missing(error)) return undefined;
					const code = (error as NodeJS.ErrnoException | undefined)?.code;
					if (code === "ENOTDIR") return undefined;
					if (code === "EACCES" || code === "EPERM") return "denied" as const;
					throw error;
				});
				if (statResult === "denied") return;
				if (statResult) {
					if (!statResult.info.isDirectory()) return;
					const checked = await hostInput(current);
					if (!checked) return;
					return {
						needsContinuity: checked.needsContinuity || containsAnyFilesystemPath(volatilePaths, target),
					};
				}
				const parent = path.dirname(current);
				if (parent === current) return;
			}
		},
	);
	type CapturedHostObject = {
		readonly dependency: DynamicDependency | undefined;
		readonly borrowedFrom?: bigint;
		readonly info?: BigIntStats;
		readonly needsContinuity?: boolean;
	};
	const hostObject = sharedWalk(
		async ([physical, role, listed, absent, safe, deniedAbsent]: readonly [string, DependencyRole, boolean, boolean, boolean, boolean]): Promise<CapturedHostObject> => {
			if (!safe) return { dependency: undefined };
			if (!absent) {
				const resolved = await hostInput(physical);
				const captured = resolved?.captured;
				const needsContinuity = resolved?.needsContinuity === true;
				if (captured?.info.isFile() && hostStartVersion !== undefined && !needsContinuity) {
					const cached = session.hostFileCache.get(physical);
					if (cached && cached.dev === captured.info.dev && cached.ino === captured.info.ino) {
						const dependency = cached.dependency.role === role ? cached.dependency : { ...cached.dependency, role };
						return { dependency, borrowedFrom: cached.observedVersion, info: captured.info, needsContinuity };
					}
				}
				if (captured) {
					const dependency = await captureHostObjectDependency(physical, slash(physical), role, listed, captured.info, hostReads);
					return { dependency, info: captured.info, needsContinuity };
				}
				if (!deniedAbsent) return { dependency: undefined };
				const missingOnHost = await hostEntry(physical).then(() => false, (error) => missing(error));
				if (!missingOnHost) return { dependency: undefined };
			}
			const ancestor = await hostAbsenceAncestor(physical);
			if (!ancestor) return { dependency: undefined };
			const dependency = await captureHostObjectDependency(physical, slash(physical), role, false, undefined, hostReads);
			return { dependency, needsContinuity: ancestor.needsContinuity };
		},
		([physical, role, listed, absent, safe, deniedAbsent]) =>
			`${role}\0${listed ? 1 : 0}\0${absent ? 1 : 0}\0${safe ? 1 : 0}\0${deniedAbsent ? 1 : 0}\0${physical}`,
	);
	const observed = observations.flatMap((part) => part.paths);
	const locks = observations.flatMap((part) => part.locks ?? []);
	const written = observations.flatMap((part) => part.written ?? []);
	// Original versions belong to the transaction; a later pathname is never its input source.
	const captureBefore = sharedWalk(async (relative: string) => {
		const structure = snapshot.entries.get(relative);
		if (!structure || structure.kind !== "file") return structure;
		const digest = await workspaceInputDigest(snapshot, relative, hostReads);
		if (!digest) throw new Error(`transaction input version is unavailable: ${relative}`);
		return { ...structure, digest };
	});
	const before = (physicalPath: string) => {
		const relative = relativeFilesystemPath(snapshot.root, physicalPath);
		return relative === undefined
			? Promise.reject(new Error(`workspace dependency escapes snapshot: ${physicalPath}`))
			: captureBefore(relative);
	};
	// A name it created itself depends only on having been free, not on everything else its directory held.
	const isPosix = path.sep === "/";
	const resolveFast = (target: string) =>
		isPosix && isNormalizedAbsolutePosix(target) ? target : path.resolve(target);
	const resolvedSandboxRoot = resolveFast(session.workspace.sandboxRoot);
	const created = new Set(written.map((name) => path.resolve(resolvedSandboxRoot, name)));
	const parentWrites = new Set([...created].map((name) => path.dirname(name)));
	const exclusions = (target: string) =>
		resolveFast(target) === resolvedSandboxRoot ? session.workspace.observationExcludes : undefined;
	const workspaceDependency = async (
		physical: string,
		logical: string,
		role: DependencyRole,
		listed = true,
	) => {
		const resolvedPhysical = resolveFast(physical);
		const parentPath = path.dirname(resolvedPhysical);
		const skipParent = resolvedPhysical === resolvedSandboxRoot || created.has(resolvedPhysical);
		let entry: Awaited<ReturnType<typeof before>>;
		let parent: Awaited<ReturnType<typeof before>>;
		if (skipParent) {
			entry = await before(resolvedPhysical);
		} else {
			const parentRel = relativeFilesystemPath(snapshot.root, parentPath);
			const parentStruct = parentRel !== undefined ? snapshot.entries.get(parentRel) : undefined;
			if (parentRel !== undefined && parentStruct?.kind !== "file") {
				entry = await before(resolvedPhysical);
				parent = parentStruct;
			} else {
				[entry, parent] = await Promise.all([before(resolvedPhysical), before(parentPath)]);
			}
		}
		return snapshotDependency(
			logical,
			entry?.kind === "file" && entry.aliases
				? {
						...entry,
						aliases: entry.aliases.map((name) => session.projection.toLogical(name)).sort(),
					}
				: entry,
			parent,
			role,
			{
				excludedEntries: exclusions(resolvedPhysical),
				parentExcludedEntries: exclusions(parentPath),
				listed,
			},
		);
	};
	const dependencies = new Map<string, DynamicDependency | undefined>();
	const taints = new Set<ProvenanceTaint>([...observations, ...runs].flatMap((part) => part.taints));
	const incompleteReasons = new Set(observations.flatMap((part) => part.incompleteReasons));
	const coverage = session.workspace.processCoverage;
	const cover = (target: string, listed: boolean) => {
		if (!coverage) return;
		const logical = session.projection.toLogical(target);
		if (session.gitDirectory && pathContains(session.gitDirectory, logical)) return;
		const name = relativeFilesystemPath(session.sourceRoot, logical);
		if (name !== undefined && !coverage.covers(name, listed)) incompleteReasons.add("workspace_directory_not_materialized");
	};
	if (coverage) {
		for (const observation of observations) {
			for (const input of observation.paths) cover(input.path, "listed" in input && !!input.listed);
			for (const lock of observation.locks ?? []) cover(lock.path, false);
			if (observation.written?.length) coverage.observeWrite();
		}
		for (const run of runs)
			for (const input of run.dependencies) cover(input.path, input.kind === "directory" && !!input.entriesDigest);
		if (effects.effects.length || external.changes.length) coverage.observeWrite();
		if (coverage.plan()?.kind === "full") incompleteReasons.add("partial_workspace_write");
	}
	if (external.proof.kind === "incomplete") incompleteReasons.add(external.proof.reason);
	let complete = observations.every((part) => part.complete);
	if (!complete) taints.add("trace_incomplete");
	const add = (dependency: DynamicDependency | undefined, reason = "dependency_unavailable") => {
		if (!dependency) {
			incompleteReasons.add(reason);
			return;
		}
		const identity = dynamicDependencyIdentity(dependency);
		const merged = mergeDynamicDependency(dependencies.get(identity), dependency);
		if (merged === "conflict") incompleteReasons.add(`dependency_changed_during_execution:${identity}`);
		else dependencies.set(identity, merged);
	};
	// Rebase owned inputs; metadata survives unless its private object vanished within this transaction.
	const selfOpenedOrListed = new Set<string>();
	for (const observation of observations) {
		for (const input of observation.paths) {
			if (input.role === "metadata") continue;
			const normalized = resolveFast(input.path);
			selfOpenedOrListed.add(
				session.projection.isWorkspacePhysical(normalized)
					? session.projection.toLogical(normalized)
					: normalized,
			);
		}
	}
	const changed = new Set(effects.effects.map((effect) => effect.logicalPath));
	const checkpointWritten = new Set<string>();
	for (const rel of session.workspace.checkpointModified?.() ?? []) {
		const target = path.resolve(session.sourceRoot, rel);
		checkpointWritten.add(target);
		const parentDir = path.dirname(target);
		if (pathContains(session.sourceRoot, parentDir)) checkpointWritten.add(parentDir);
	}
	const retainedExternal = new Set(
		external.changes.filter((change) => change.after).map((change) => change.target),
	);
	let privateWrites: Promise<readonly TracedWrite[] | undefined> | undefined;
	const privateObjectUnmoved = async (target: string) => {
		// A rename/link of this name or an ancestor can retain its object elsewhere.
		// Unrelated multi-path writes do not extend the lifetime of this private object.
		const writes = await (privateWrites ??= Promise.all(sessionWriters(session).map(readWriterTrace)).then((traces) =>
			traces.some((trace) => trace.unsafe) ? undefined : traces.flatMap((trace) => trace.writes),
		));
		return (
			writes !== undefined &&
			!writes.some(
				(write) =>
					!write.paths ||
					(write.paths.length > 1 &&
						write.paths.some(
							(name) =>
								pathContains(name, target) || pathContains(name, path.join(privateUpper(session), target)),
						)),
			)
		);
	};
	const vanishedPrivateObject = async (target: string) =>
		external.before.get(target)?.kind === "absence" &&
		!retainedExternal.has(target) &&
		(await privateObjectUnmoved(target));
	for (const target of observations.flatMap((part) => part.metadataChanges ?? [])) {
		const special = classifyObservedSpecialPath(path.resolve(target));
		if (special) {
			if (special !== "ignored") taints.add(special);
			continue;
		}
		if (!(await vanishedPrivateObject(target))) {
			taints.add("mutable_input");
			incompleteReasons.add(`metadata_changed:${target}`);
		}
	}
	const atStart = sharedWalk(async (dependency: DynamicDependency) => {
		if (dependency.kind !== "lock" && external.before.has(dependency.path)) {
			const initial = external.before.get(dependency.path);
			// Only a private object created AND removed by this run can discard its metadata.
			// A retained output's identity must still agree with the object the Actor will see,
			// unless replay accepts both clock and confinement_observation taints (matching parent afterWrite).
			if (dependency.kind !== "metadata" || (await vanishedPrivateObject(dependency.path))) return initial;
			const accepted = acceptedReplayTaints();
			if (
				initial !== undefined &&
				accepted.includes("clock") &&
				accepted.includes("confinement_observation")
			) {
				taints.add("clock");
				taints.add("confinement_observation");
				return initial;
			}
		}
		const physical = session.projection.toPhysical(dependency.path);
		const relative = physical && relativeFilesystemPath(snapshot.root, physical);
		if (
			!physical ||
			relative === undefined ||
			session.workspace.observationExcludes.includes(relative.split(path.sep)[0]!)
		)
			return dependency;
		const entry = snapshot.entries.get(relative);
		const up = relativeFilesystemPath(snapshot.root, path.dirname(physical));
		const parent = up === undefined ? undefined : snapshot.entries.get(up);
		if (
			dependency.kind === "metadata" &&
			parentWrites.has(physical) &&
			entry?.kind === "directory" &&
			entry.observed
		)
			return {
				...dependency,
				digest: filesystemObservationDigest(
					session.workspace.projectMetadata?.(entry.observed) ?? entry.observed,
					dependency.fields,
				),
			};
		switch (dependency.kind) {
			case "metadata":
				if (changed.has(dependency.path) || checkpointWritten?.has(dependency.path)) {
					const accepted = acceptedReplayTaints();
					if (accepted.includes("clock") && accepted.includes("confinement_observation")) {
						taints.add("clock");
						taints.add("confinement_observation");
						return workspaceDependency(physical, dependency.path, "input");
					}
					return dependency;
				}
				if (entry && "observed" in entry && entry.observed && selfOpenedOrListed.has(dependency.path)) {
					const fields = dependency.fields ?? FILESYSTEM_OBSERVATION_FIELDS;
					if (fields.includes("atimeNs")) {
						const projected = session.workspace.projectMetadata?.(entry.observed) ?? entry.observed;
						if (
							(projected.atimeNs <= projected.mtimeNs || projected.atimeNs <= projected.ctimeNs) &&
							filesystemObservationDigest(projected, dependency.fields) === dependency.digest
						) {
							taints.add("clock");
							const nonAtimeFields =
								fields === FILESYSTEM_OBSERVATION_FIELDS
									? NON_ATIME_OBSERVATION_FIELDS
									: fields.filter((field) => field !== "atimeNs");
							return {
								...dependency,
								fields: nonAtimeFields,
								digest: filesystemObservationDigest(projected, nonAtimeFields),
							};
						}
					}
				}
				if (entry || !created.has(physical)) return dependency;
				break;
			case "absence":
				if (
					!entry &&
					(dependency.parentEntriesDigest === undefined ||
						(parent?.kind === "directory" && parent.entriesDigest === dependency.parentEntriesDigest))
				)
					return dependency;
				break;
			case "directory":
				if (
					entry?.kind === "directory" &&
					entry.metadataDigest === dependency.metadataDigest &&
					(dependency.entriesDigest ?? entry.entriesDigest) === entry.entriesDigest
				)
					return dependency;
				break;
			case "symlink":
				if (entry?.kind === "symlink" && entry.target === dependency.target) return dependency;
				break;
			case "lock":
				if (entry?.kind === "file") return dependency;
				break;
			default:
				if (
					!changed.has(dependency.path) &&
					entry?.kind === "file" &&
					entry.metadataDigest === dependency.metadataDigest
				)
					return dependency;
		}
		return workspaceDependency(
			physical,
			dependency.path,
			dependency.kind === "file" ? dependency.role : "input",
			dependency.kind === "directory" && !!dependency.entriesDigest,
		);
	}, JSON.stringify);
	// Kernel pathname walk over the baseline: links are recorded and expanded in place and `..` leaves the directory
	// actually reached. Sandlock collapses `..` first, so another result means the sandbox read another object.
	type WalkLink = { readonly dep: DynamicDependency; readonly needsContinuity: boolean };
	type WalkResult = {
		readonly path: string;
		readonly links: readonly WalkLink[];
		readonly hostComplete: boolean;
		readonly blocked?: true;
		readonly lastKind?: "file" | "directory" | "symlink" | "unsupported";
	};
	const EMPTY_WALK_LINKS: readonly WalkLink[] = [];
	const normalizedSourceRoot = isPosix && isNormalizedAbsolutePosix(session.sourceRoot) ? session.sourceRoot : undefined;
	const sourceRootPrefix = normalizedSourceRoot ? `${normalizedSourceRoot}/` : undefined;
	const normalizedGitDir =
		isPosix && session.gitDirectory && isNormalizedAbsolutePosix(session.gitDirectory) ? session.gitDirectory : undefined;
	const gitDirPrefix = normalizedGitDir ? `${normalizedGitDir}/` : undefined;
	const normalizedSandboxRoot = isPosix && isNormalizedAbsolutePosix(resolvedSandboxRoot) ? resolvedSandboxRoot : undefined;
	const sandboxRootPrefix = normalizedSandboxRoot ? `${normalizedSandboxRoot}/` : undefined;
	const sameSnapshotRoot = Boolean(normalizedSandboxRoot && snapshot.root === normalizedSandboxRoot);
	const walkFrom = async (
		startPath: string,
		pending: string[],
		initialLinks: readonly WalkLink[],
		initialHostComplete: boolean,
		follow: boolean,
		absent: boolean,
	): Promise<WalkResult | undefined> => {
		let links: WalkLink[] | undefined;
		let current = startPath;
		let hostComplete = initialHostComplete;
		let lastKind: "file" | "directory" | "symlink" | "unsupported" | undefined;
		for (let segment = pending.shift(); segment !== undefined; segment = pending.shift()) {
			if (segment === "..") {
				current = path.posix.dirname(current);
				lastKind = undefined;
				continue;
			}
			let next = current === "/" ? `/${segment}` : `${current}/${segment}`;
			if (coverage) cover(next, false);
			// The repository is the workspace's own, mounted read-only (also when reached through the overlay): the host walk captures it.
			const isWsPhysical = sandboxRootPrefix
				? next === normalizedSandboxRoot || next.startsWith(sandboxRootPrefix)
				: session.projection.isWorkspacePhysical(next);
			const repository = isWsPhysical ? session.projection.toLogical(next) : next;
			const inRepository = gitDirPrefix
				? repository === normalizedGitDir || repository.startsWith(gitDirPrefix)
				: Boolean(session.gitDirectory && pathContains(session.gitDirectory, repository));
			if (inRepository) next = repository;
			let physical: string | undefined;
			let snapshotRel: string | undefined;
			if (!inRepository) {
				if (sourceRootPrefix && sameSnapshotRoot) {
					if (next === normalizedSourceRoot) {
						snapshotRel = "";
						physical = normalizedSandboxRoot;
					} else if (next.startsWith(sourceRootPrefix)) {
						snapshotRel = next.slice(sourceRootPrefix.length);
						physical = `${normalizedSandboxRoot}/${snapshotRel}`;
					}
				} else if (pathContains(session.sourceRoot, next)) {
					physical = session.projection.toPhysical(next);
					snapshotRel = physical ? relativeFilesystemPath(snapshot.root, physical) : undefined;
				}
			}
			const captured =
				!physical &&
				(!containsAnyFilesystemPath(volatilePaths, next) ||
					(hostStartVersion !== undefined && !isPseudoVolatilePath(next)))
					? await hostEntry(next).catch((error: unknown) => {
							if (missing(error)) return undefined;
							const code = (error as NodeJS.ErrnoException | undefined)?.code;
							if (code === "EACCES" || code === "EPERM") return "denied" as const;
							throw error;
						})
					: undefined;
			if (captured === "denied") return undefined;
			const entry = physical
				? snapshot.entries.get(snapshotRel!)
				: captured?.link !== undefined
					? { kind: "symlink" as const, target: captured.link }
					: captured?.info.isDirectory()
						? { kind: "directory" as const }
						: captured?.info.isFile()
							? { kind: "file" as const }
							: undefined;
			if (captured?.info.isDirectory()) hostComplete &&= !!(await hostInput(next));
			if (entry?.kind === "file" && pending.length)
				return { path: next, links: links ?? initialLinks, hostComplete, blocked: true as const, lastKind: "file" };
			// A failed lookup needs both its original prefixes and the normalized target to retain their observed states.
			if (absent && pending.includes("..") && entry?.kind !== "symlink") {
				const prefix = physical
					? await workspaceDependency(physical, next, "input", false)
					: await captureDirectoryDependency(next, next, false, [], false, undefined, hostReads).catch(
							(error) =>
								missing(error)
									? captureAbsenceDependency(
											path.join(privateUpper(session), next),
											next,
											false,
											[],
											undefined,
											privateReads,
										)
									: undefined,
						);
				if (
					prefix?.kind !== "directory" &&
					(prefix?.kind !== "absence" || created.has(physical ?? next) || own.has(next))
				)
					return;
				add(prefix);
			}
			if (entry?.kind !== "symlink" || (!pending.length && !follow)) {
				current = next;
				lastKind = entry?.kind;
				continue;
			}
			let linkNeedsContinuity = false;
			if (captured) {
				const parentCheck = await hostInput(path.dirname(next));
				hostComplete &&=
					(captured.info.uid === 0n || captured.info.uid === BigInt(process.getuid?.() ?? -1)) &&
					!!parentCheck;
				linkNeedsContinuity =
					parentCheck?.needsContinuity === true || containsAnyFilesystemPath(volatilePaths, next);
			}
			const target = entry.target!;
			links ??= [...initialLinks];
			if (
				links.push({
					dep: {
						kind: "symlink",
						path: next,
						target,
						targetDigest: sha256Digest(target),
					},
					needsContinuity: linkNeedsContinuity,
				}) > speculativeConfig().filesystem.maxSymlinkDepth
			)
				return undefined;
			pending.unshift(...target.split("/").filter(Boolean));
			if (target.startsWith("/")) current = "/";
			lastKind = undefined;
		}
		return { path: current, links: links ?? initialLinks, hostComplete, lastKind };
	};
	const walkDirResolved = new Map<string, WalkResult | undefined>([
		["/", { path: "/", links: EMPTY_WALK_LINKS, hostComplete: true, lastKind: "directory" }],
	]);
	const walkDir = sharedWalk(async (dir: string): Promise<WalkResult | undefined> => {
		if (walkDirResolved.has(dir)) return walkDirResolved.get(dir);
		const lastSlash = dir.lastIndexOf("/");
		const parentDir = lastSlash === 0 ? "/" : dir.slice(0, lastSlash);
		const leaf = dir.slice(lastSlash + 1);
		const parent = walkDirResolved.has(parentDir) ? walkDirResolved.get(parentDir) : await walkDir(parentDir);
		if (!parent) {
			walkDirResolved.set(dir, undefined);
			return undefined;
		}
		if (parent.blocked) {
			walkDirResolved.set(dir, parent);
			return parent;
		}
		if (parent.lastKind === "file") {
			const blocked = { path: parent.path, links: parent.links, hostComplete: parent.hostComplete, blocked: true as const, lastKind: "file" as const };
			walkDirResolved.set(dir, blocked);
			return blocked;
		}
		const result = await walkFrom(parent.path, [leaf], parent.links, parent.hostComplete, true, false);
		walkDirResolved.set(dir, result);
		return result;
	});
	const walk = sharedWalk(async ([logical, follow, absent = false]: readonly [string, boolean, boolean?]) => {
		if (!absent && isPosix && isNormalizedAbsolutePosix(logical)) {
			const lastSlash = logical.lastIndexOf("/");
			const parentDir = lastSlash === 0 ? "/" : logical.slice(0, lastSlash);
			const leaf = logical.slice(lastSlash + 1);
			const parent = walkDirResolved.has(parentDir) ? walkDirResolved.get(parentDir) : await walkDir(parentDir);
			if (!parent) return undefined;
			if (parent.blocked) return parent;
			if (parent.lastKind === "file")
				return { path: parent.path, links: parent.links, hostComplete: parent.hostComplete, blocked: true as const };
			return walkFrom(parent.path, [leaf], parent.links, parent.hostComplete, follow, false);
		}
		return walkFrom("/", logical.split("/").filter(Boolean), EMPTY_WALK_LINKS, true, follow, absent);
	}, JSON.stringify);
	const own = new Set([...external.before.keys()].flatMap((target) => [target, path.dirname(target)]));
	// A lock on a file it made itself no one else could have held; on one that was there, another holder would have refused it.
	for (const lock of locks)
		if (
			await (session.projection.isWorkspacePhysical(lock.path)
				? before(lock.path)
				: lstat(lock.path).catch(() => undefined))
		) {
			add({
				kind: "lock",
				path: session.projection.isWorkspacePhysical(lock.path)
					? session.projection.toLogical(lock.path)
					: slash(lock.path),
				exclusive: lock.exclusive,
			});
		}
	const pending = [...observed];
	const seenImages = new Set<string>();
	const hostPaths = new Map<
		string,
		{
			physical: string;
			role: DependencyRole;
			listed: boolean;
			absent: boolean;
			safe: boolean;
			deniedAbsent: boolean;
		}
	>();
	const walkLinksForContinuity: DynamicDependency[] = [];
	const afterWriteMetadataTargets = new Map<string, string>();
	const liveInputCandidates: {
		readonly logical: string;
		readonly physical: string;
		readonly expectedDigest: Sha256Digest;
		readonly hostStat?: BigIntStats;
	}[] = [];
	const seenLiveInputs = new Set<string>();
	while (pending.length) {
		const rawWave = pending.splice(0, pending.length);
		const wave: typeof rawWave = [];
		for (const item of rawWave) {
			if (item.role !== "metadata" || coverage || hasContentAddressed || item.path.includes("..")) {
				wave.push(item);
				continue;
			}
			const observedPath = resolveFast(item.path);
			if (containsAnyFilesystemPath(session.deniedPaths, observedPath)) {
				taints.add("escaped_sandbox");
				incompleteReasons.add(`denied:${observedPath}`);
				continue;
			}
			const physical =
				pathContains(session.sourceRoot, observedPath) &&
				!(session.gitDirectory && pathContains(session.gitDirectory, observedPath))
					? (session.projection.toPhysical(observedPath) ?? observedPath)
					: observedPath;
			if (own.has(physical) && !external.before.has(physical)) continue;
			const special = classifyObservedSpecialPath(observedPath, processReuseCfg, false);
			if (special) {
				if (special !== "ignored") taints.add(special);
				continue;
			}
			const { role, path: _path, afterWrite, ...metadata } = item;
			const depPath = session.projection.isWorkspacePhysical(physical)
				? session.projection.toLogical(physical)
				: slash(physical);
			if (external.before.has(depPath)) {
				wave.push(item);
				continue;
			}
			const depPhysical = session.projection.toPhysical(depPath);
			const rel = depPhysical && relativeFilesystemPath(snapshot.root, depPhysical);
			const inWorkspace =
				Boolean(depPhysical) &&
				rel !== undefined &&
				!session.workspace.observationExcludes.includes(rel.split(path.sep)[0]!);
			let resolvedDep: DynamicDependency = { ...metadata, kind: role, path: depPath };
			if (inWorkspace) {
				if (changed.has(depPath) || checkpointWritten.has(depPath)) {
					wave.push(item);
					continue;
				}
				const entry = snapshot.entries.get(rel!);
				if (!entry && created.has(depPhysical!)) {
					wave.push(item);
					continue;
				}
				if (parentWrites.has(depPhysical!) && entry?.kind === "directory" && entry.observed) {
					resolvedDep = {
						...resolvedDep,
						digest: filesystemObservationDigest(
							session.workspace.projectMetadata?.(entry.observed) ?? entry.observed,
							resolvedDep.fields,
						),
					};
				} else if (entry && "observed" in entry && entry.observed && selfOpenedOrListed.has(depPath)) {
					const fields = resolvedDep.fields ?? FILESYSTEM_OBSERVATION_FIELDS;
					if (fields.includes("atimeNs")) {
						const projected = session.workspace.projectMetadata?.(entry.observed) ?? entry.observed;
						if (
							(projected.atimeNs <= projected.mtimeNs || projected.atimeNs <= projected.ctimeNs) &&
							filesystemObservationDigest(projected, resolvedDep.fields) === resolvedDep.digest
						) {
							taints.add("clock");
							const nonAtimeFields =
								fields === FILESYSTEM_OBSERVATION_FIELDS
									? NON_ATIME_OBSERVATION_FIELDS
									: fields.filter((field) => field !== "atimeNs");
							resolvedDep = {
								...resolvedDep,
								fields: nonAtimeFields,
								digest: filesystemObservationDigest(projected, nonAtimeFields),
							};
						}
					}
				}
			}
			const identity = dynamicDependencyIdentity(resolvedDep);
			if (afterWrite) {
				if (!dependencies.has(identity)) {
					dependencies.set(identity, undefined);
					afterWriteMetadataTargets.set(identity, depPath);
				}
			} else add(resolvedDep);
		}
		if (!wave.length) continue;
		const walkedWave = await mapFilesystem(wave, async (item) => {
			const absent = item.role !== "metadata" && item.lookupFailure === "ENOENT";
			const follow = item.role !== "metadata" || item.followSymlinks;
			const parents = item.path.split("/").includes("..");
			// Metadata already contains the returned ABI fields; only `..` needs a normalized-lookup comparison.
			const walked =
				item.role === "metadata" && !parents && !coverage
					? {
							path: path.posix.normalize(item.path),
							links: [] as Array<{ readonly dep: DynamicDependency; readonly needsContinuity: boolean }>,
							hostComplete: true,
							blocked: undefined,
						}
					: await walk([item.path, follow, absent]);
			// A blocking file must reproduce the observed ENOTDIR; every other walk must reach the same object after normalization.
			const normalized =
				!walked?.blocked && parents ? await walk([path.posix.normalize(item.path), follow]) : walked;
			return { item, absent, walked, normalized };
		});
		const capturedWave = await mapFilesystem(walkedWave, async (entry) => {
			const { item, walked, normalized } = entry;
			if (
				!walked ||
				(walked.blocked && (item.role === "metadata" || item.lookupFailure !== "ENOTDIR")) ||
				(normalized?.blocked && !walked.blocked) ||
				walked.path !== normalized?.path
			)
				return { ...entry, status: "walk_failed" as const };
			const observedPath = item.role === "metadata" ? path.resolve(item.path) : walked.path;
			if (containsAnyFilesystemPath(session.deniedPaths, observedPath))
				return { ...entry, status: "denied" as const, observedPath };
			const physical =
				pathContains(session.sourceRoot, observedPath) &&
				!(session.gitDirectory && pathContains(session.gitDirectory, observedPath))
					? (session.projection.toPhysical(observedPath) ?? observedPath)
					: observedPath;
			const contentAddressed = hasContentAddressed
				? await captureContentAddressedDependency(physical, item.role, hostReads)
				: undefined;
			if (contentAddressed) return { ...entry, status: "content_addressed" as const, contentAddressed };
			// What it wrote outside the workspace, and the directories holding those names, rest on its effects' baselines.
			if (
				own.has(physical) &&
				(!("listed" in item && item.listed) || external.before.has(physical)) &&
				(item.role !== "metadata" || !external.before.has(physical))
			)
				return { ...entry, status: "skip" as const };
			const special = classifyObservedSpecialPath(observedPath, processReuseCfg, item.role !== "metadata");
			if (special) return { ...entry, status: "special" as const, special };
			if (item.role === "metadata") {
				const { role, path: _path, afterWrite, ...metadata } = item;
				const dependency = {
					...metadata,
					kind: role,
					path: session.projection.isWorkspacePhysical(physical)
						? session.projection.toLogical(physical)
						: slash(physical),
				};
				const input = await atStart(dependency);
				return { ...entry, status: "metadata" as const, dependency, input, afterWrite };
			}
			const wsDep = session.projection.isWorkspacePhysical(physical)
				? await workspaceDependency(physical, session.projection.toLogical(physical), item.role, !!item.listed)
				: undefined;
			return { ...entry, status: "input" as const, role: item.role, listed: !!item.listed, physical, wsDep };
		});
		const newExecutables: string[] = [];
		for (const res of capturedWave) {
			const { item, absent, walked } = res;
			if (res.status === "walk_failed") {
				add(undefined, `pathname_walk:${item.path}`);
				continue;
			}
			if (coverage) cover(walked!.path, "listed" in item && !!item.listed);
			for (const link of item.role === "metadata" ? [] : walked!.links) {
				if (link.needsContinuity) walkLinksForContinuity.push(link.dep);
				else add(link.dep);
			}
			if (res.status === "denied") {
				taints.add("escaped_sandbox");
				incompleteReasons.add(`denied:${res.observedPath}`);
				continue;
			}
			if (res.status === "content_addressed") {
				add(res.contentAddressed);
				continue;
			}
			if (res.status === "skip") continue;
			if (res.status === "special") {
				if (res.special !== "ignored") taints.add(res.special);
				continue;
			}
			if (res.status === "metadata") {
				const identity = dynamicDependencyIdentity(res.dependency);
				// A missing slot needs these fields bound before the write, possibly by a brokered child.
				if (res.afterWrite && res.input?.kind === "metadata") {
					if (!dependencies.has(identity)) {
						dependencies.set(identity, undefined);
						afterWriteMetadataTargets.set(identity, res.dependency.path);
					}
				} else add(res.input);
				continue;
			}
			// The kernel itself opens a script's interpreter and an ELF's loader, which no traced syscall names.
			const { physical, role, listed } = res;
			if (
				role === "executable" &&
				seenImages.size < speculativeConfig().processReuse.interpreterImages &&
				!seenImages.has(physical)
			) {
				seenImages.add(physical);
				newExecutables.push(physical);
			}
			if (session.projection.isWorkspacePhysical(physical)) {
				const logical = session.projection.toLogical(physical);
				add(res.wsDep);
				if (res.wsDep?.kind === "file" && session.inputs && !session.inputs.hasSeen(logical)) {
					const rel = relativeFilesystemPath(session.sourceRoot, logical);
					const original = rel !== undefined ? session.workspace.baselineFile?.(rel) : undefined;
					if (original && contentDigest(original.content) === res.wsDep.contentDigest) {
						session.inputs.remember(logical, original);
					} else if (
						!original &&
						session.workspace.liveSourceIdentity &&
						session.inputs.remainingEntries > 0 &&
						session.inputs.remainingBytes > 0 &&
						!changed.has(logical) &&
						!seenLiveInputs.has(logical)
					) {
						seenLiveInputs.add(logical);
						const hostStat =
							rel !== undefined && !checkpointWritten.has(logical)
								? session.workspace.liveOriginalFile?.(rel)
								: undefined;
						liveInputCandidates.push({
							logical,
							physical,
							expectedDigest: res.wsDep.contentDigest,
							...(hostStat ? { hostStat } : {}),
						});
					}
				}
				continue;
			}
			const key = `${role}\0${physical}`;
			const previous = hostPaths.get(key);
			const deniedAbsent = item.role !== "metadata" && item.lookupFailure === "EACCES";
			hostPaths.set(key, {
				physical,
				role,
				listed: listed || !!previous?.listed,
				absent: absent && previous?.absent !== false,
				safe: previous?.safe !== false && walked!.hostComplete,
				deniedAbsent: deniedAbsent && previous?.deniedAbsent !== false,
			});
		}
		if (newExecutables.length) {
			const interpreters = await mapFilesystem(newExecutables, (physical) => imageInterpreter(physical));
			for (const interpreter of interpreters)
				if (interpreter?.startsWith("/")) pending.push({ path: interpreter, role: "executable" });
		}
	}
	if (liveInputCandidates.length) await rememberLiveWorkspaceFiles(session, liveInputCandidates, undefined, hostReads);
	// Capture independent external inputs concurrently, preserving trace order.
	{
		const images = await privateInputImages(
			session,
			new Set([...hostPaths.values()].map((item) => item.physical)),
			privateBefore,
		);
		const directHostEntries: Array<{
			readonly physical: string;
			readonly role: DependencyRole;
			readonly listed: boolean;
			readonly absent: boolean;
			readonly safe: boolean;
			readonly deniedAbsent: boolean;
			dependency: DynamicDependency;
			borrowedFrom?: bigint;
			info?: BigIntStats;
			needsContinuity?: boolean;
		}> = [];
		const directHostNonFileDeps: DynamicDependency[] = [...walkLinksForContinuity];
		for (const captured of await mapFilesystem(
			[...hostPaths.values()],
			async (item) => {
				const { physical, role, listed, absent, safe, deniedAbsent } = item;
				try {
					if (images.has(physical))
						return {
							item,
							fromImage: true as const,
							value: images
								.get(physical)
								?.map((dependency) => (dependency.kind === "file" ? { ...dependency, role } : dependency)),
						};
					const resolved = await hostObject([physical, role, listed, absent, safe, deniedAbsent]);
					return { item, fromImage: false as const, resolved };
				} catch (error) {
					return { item, fromImage: false as const, error };
				}
			},
		)) {
			if ("error" in captured) {
				taints.add("trace_incomplete");
				add(undefined, `capture:${captured.item.physical}:${errorMessage(captured.error)}`);
			} else if (captured.fromImage) {
				if (captured.value) {
					for (const dependency of captured.value) add(dependency);
				} else {
					taints.add("mutable_input");
					add(undefined, `mutable:${captured.item.physical}`);
				}
			} else if (captured.resolved.dependency) {
				const dependency = captured.resolved.dependency;
				if (dependency.kind === "file") {
					directHostEntries.push({
						...captured.item,
						dependency,
						borrowedFrom: captured.resolved.borrowedFrom,
						info: captured.resolved.info,
						needsContinuity: captured.resolved.needsContinuity,
					});
				} else {
					const requiresHostContinuity =
						captured.resolved.needsContinuity === true ||
						containsAnyFilesystemPath(volatilePaths, captured.item.physical) ||
						(dependency.kind === "directory" && dependency.entriesDigest !== undefined);
					if (requiresHostContinuity) directHostNonFileDeps.push(dependency);
					else add(dependency);
				}
			} else {
				taints.add("mutable_input");
				add(undefined, `mutable:${captured.item.physical}`);
			}
		}
		if (directHostEntries.length > 0 || directHostNonFileDeps.length > 0) {
			if (hostStartVersion === undefined) {
				taints.add("mutable_input");
				incompleteReasons.add("host_input_continuity:missing_start_version");
				for (const item of directHostEntries) add(item.dependency);
				for (const dep of directHostNonFileDeps) add(dep);
			} else {
				const borrowed = directHostEntries.filter((item) => item.borrowedFrom !== undefined);
				let fresh = directHostEntries.filter((item) => item.borrowedFrom === undefined);
				let valid = true;
				if (borrowed.length > 0) {
					let minSince = hostStartVersion;
					for (const item of borrowed) {
						if (item.borrowedFrom! < minSince) minSince = item.borrowedFrom!;
					}
					const borrowedCheck = session.hostProof.verifySince(
						minSince,
						borrowed.map((item) => item.dependency),
						(target) => target,
					);
					if (!borrowedCheck.valid) {
						// Drop stale cached digests and re-capture from disk; the subsequent check against
						// hostStartVersion still fails closed if any change occurred during this execution.
						for (const item of borrowed) session.hostFileCache.delete(item.physical);
						const recaptured = await mapFilesystem(borrowed, async (item) => {
							try {
								const info = await captureFilesystemEntry(item.physical, undefined, hostReads);
								if (!info.info.isFile()) return { item, dependency: undefined as DynamicDependency | undefined };
								const dependency = await captureHostObjectDependency(
									item.physical,
									slash(item.physical),
									item.role,
									item.listed,
									info.info,
									hostReads,
								);
								return { item, dependency, info: info.info };
							} catch (error) {
								return { item, error };
							}
						});
						const allToVerify: typeof directHostEntries = [...fresh];
						for (const rec of recaptured) {
							if ("error" in rec) {
								valid = false;
								taints.add("trace_incomplete");
								add(undefined, `capture:${rec.item.physical}:${errorMessage(rec.error)}`);
							} else if (rec.dependency?.kind === "file") {
								rec.item.dependency = rec.dependency;
								rec.item.borrowedFrom = undefined;
								rec.item.info = rec.info;
								allToVerify.push(rec.item);
							} else {
								valid = false;
								taints.add("mutable_input");
								add(undefined, `mutable:${rec.item.physical}`);
							}
						}
						fresh = allToVerify;
					}
				}
				const toVerify = [...fresh.map((item) => item.dependency), ...directHostNonFileDeps];
				if (valid && toVerify.length > 0) {
					const continuity = session.hostProof.verifySince(
						hostStartVersion,
						toVerify,
						(target) => target,
					);
					if (!continuity.valid) {
						valid = false;
						taints.add("mutable_input");
						incompleteReasons.add(`host_input_continuity:${continuity.reason ?? "changed"}`);
					}
				}
				for (const item of directHostEntries) {
					add(item.dependency);
					if (
						valid &&
						item.borrowedFrom === undefined &&
						item.dependency.kind === "file" &&
						item.info &&
						captureStartVersion !== undefined &&
						!item.needsContinuity &&
						!containsAnyFilesystemPath(volatilePaths, item.physical)
					) {
						session.hostFileCache.set(item.physical, {
							dependency: item.dependency,
							dev: item.info.dev,
							ino: item.info.ino,
							observedVersion: captureStartVersion,
						});
					}
				}
				for (const dep of directHostNonFileDeps) add(dep);
			}
		}
	}
	for (const effect of effects.effects) {
		const physical = session.projection.toPhysical(effect.logicalPath);
		if (!physical) {
			add(undefined, `effect_unmapped:${effect.logicalPath}`);
			continue;
		}
		add(await workspaceDependency(physical, effect.logicalPath, "input"));
	}
	for (const [target, dependency] of external.before) add(dependency, `external_write:${target}`);
	const rebased = (
		await mapFilesystem([...new Set(runs.flatMap((run) => run.dependencies))], atStart)
	).flatMap((dependency) => dependency ?? (add(undefined, "start_state_unavailable"), []));
	for (const [identity, dependency] of dependencies)
		if (!dependency && !rebased.some((dependency) => dynamicDependencyIdentity(dependency) === identity)) {
			const target = afterWriteMetadataTargets.get(identity);
			const accepted = acceptedReplayTaints();
			if (
				target &&
				accepted.includes("clock") &&
				accepted.includes("confinement_observation") &&
				(changed.has(target) || external.before.get(target) !== undefined)
			) {
				// Self-written outputs already have their prestate bound by effects/external.before;
				// stat() after write only observes clock timestamps and sandbox device/inode identity.
				taints.add("clock");
				taints.add("confinement_observation");
			} else add(undefined, `metadata_after_write:${identity}`);
		}
	const sourceComplete = complete && incompleteReasons.size === 0;
	complete &&= runs.every((run) => run.complete);
	for (const dependency of rebased) add(dependency);
	await hostReads.verify();
	return {
		complete: complete && incompleteReasons.size === 0,
		sourceComplete,
		dependencies: Object.freeze([...dependencies.values()].flatMap((value) => value ?? [])),
		taints: Object.freeze([...taints]),
		incompleteReasons: [...incompleteReasons],
	};
}
/** What the brokered run a traced launcher `pid` started wrote, with its own descendants; a run never answers for itself or its ancestors. */
function brokeredWrites(session: ActiveSession, pid: number, self?: SessionWriter) {
	const writers = sessionWriters(session).filter(
		(writer) => writer !== self && writer.pid === pid && (!self || writer.order > self.order),
	);
	return writers.length && writers.every((writer) => writer.written)
		? [
				...new Set(
					writers.flatMap((writer) =>
						[writer, ...(writer.descendants ?? [])].flatMap((child) => [
							...(child.written ?? []),
							...(child.external ?? []),
						]),
					),
				),
			]
		: undefined;
}
const sessionWriters = (session: ActiveSession) =>
	[...session.writers].filter((writer) => writer.owner === session.token);
function evidenceSources(records: readonly SessionWriter[]): SessionWriter[] {
	const included = new Set(records.flatMap((record) => (record.evidence ? (record.descendants ?? []) : [])));
	return [...new Set(records)].filter((record) => !included.has(record));
}
function workspaceWriterRecords(workspace: SandboxWorkspaceContext) {
	const writers = workspaceWriters.get(workspace.transactions) ?? new Set<SessionWriter>();
	workspaceWriters.set(workspace.transactions, writers);
	return writers;
}
type WorkspaceWriteInquiry = {
	readonly exclude: readonly string[];
	readonly targets: ReadonlySet<string>;
	readonly from: number;
	readonly until: number;
	readonly owner?: string;
	readonly processes?: ReadonlySet<number>;
};
/** The workspace owner can inspect caller-owned native traces even while that caller is blocked. */
export async function observeWorkspaceWrites(
	workspace: SandboxWorkspaceContext,
	input: WorkspaceWriteInquiry,
): Promise<boolean> {
	const writers = workspaceWriterRecords(workspace);
	const completed = new Map<string, SessionWriter[]>();
	for (const writer of writers)
		if (writer.endedAt !== undefined && writer.endedAt < input.from)
			for (const pid of writer.closedPids ?? []) {
				const key = `${writer.owner}:${pid}`;
				const records = completed.get(key) ?? [];
				records.push(writer);
				completed.set(key, records);
			}
	for (const other of writers)
		if (
			!input.exclude.includes(other.id) &&
			other.startedAt <= input.until &&
			(other.endedAt ?? Infinity) >= input.from
		) {
			const { writes: tail } = await readWriterTrace(other);
			// Shared parent traces retain the child's original opens after its complete tree has exited.
			if (
				(other.endedAt ?? Infinity) >= input.from &&
				writesWithin(
					tail.filter(
						(write) =>
							(other.owner !== input.owner || !input.processes?.has(write.pid!)) &&
							!completed
								.get(`${other.owner}:${write.pid}`)
								?.some((record) => write.at >= record.startedAt && write.at <= record.endedAt!),
					),
					input.targets,
					input.from,
					input.until,
				)
			)
				return true;
		}
	return false;
}
function writerOwnership(
	session: ActiveSession,
	writers: readonly SessionWriter[],
): WorkspaceTransactionOwnership | undefined {
	if (writers.some((writer) => !writer.written || !writer.observed || writer.endedAt === undefined)) return;
	const observed = new Map<string, number>();
	const startedAt = Math.min(...writers.map((writer) => writer.startedAt));
	for (const writer of writers)
		for (const [name, at] of writer.observed!) observed.set(name, Math.max(observed.get(name) ?? 0, at));
	return {
		written: new Set(writers.flatMap((writer) => writer.written!)),
		observed,
		endedAt: Math.max(0, ...writers.map((writer) => writer.endedAt!)),
		interfered: (paths, until) => {
			const inquiry = {
				exclude: writers.map((writer) => writer.id),
				owner: session.token,
				processes: new Set(writers.flatMap((writer) => writer.pids ?? [])),
				from: startedAt,
				until,
				targets: new Set(
					[...paths].flatMap((name) =>
						[session.workspace.sandboxRoot, session.sourceRoot].map((root) => path.posix.join(root, name)),
					),
				),
			};
			return observeWorkspaceWrites(session.workspace, inquiry);
		},
	};
}
function captureSessionInterval(session: ActiveSession): Promise<WorkspaceTransactionDelta> {
	return (session.sealing.capture ??= Promise.resolve(session.sealing.transaction)
		.then((capture) =>
			capture
				? capture.finish(async () => writerOwnership(session, sessionWriters(session)))
				: { complete: false as const, changes: [], reason: "not_run" },
		)
		.catch((error) => ({
			complete: false,
			changes: [],
			reason: errorMessage(error),
		})));
}
const privateUpper = (session: ActiveSession) => path.join(session.processRoot, "private", "writes", "upper");
async function capturePrivateVersions(session: ActiveSession) {
	const attempts = speculativeConfig().filesystem.stabilityAttempts;
	for (let attempt = 1; ; attempt++) {
		try {
			return await session.privateStructure.captureVersions();
		} catch (error) {
			if (attempt >= attempts || !(error instanceof FilesystemCaptureChangedError)) throw error;
		}
	}
}
type RestoredExecEntry = { readonly pid: number; readonly previous: number; readonly conflict?: boolean };
class RestoredExecReader {
	private filePath?: string;
	private identity?: { readonly dev: bigint; readonly ino: bigint };
	private offset = 0;
	private pending = "";
	private readonly records = new Map<bigint, RestoredExecEntry>();
	private revoked = false;
	private tail: Promise<void> = Promise.resolve();
	read(
		interposition: string | undefined,
		execIds?: ReadonlySet<bigint>,
	): Promise<Map<bigint, RestoredExecEntry>> {
		if (!interposition) return Promise.resolve(new Map());
		const filePath = `${interposition}.route.restored`;
		const next = this.tail.then(() => this.advance(filePath, execIds));
		this.tail = next.then(
			() => undefined,
			() => undefined,
		);
		return next;
	}
	private revoke(): Map<bigint, RestoredExecEntry> {
		this.revoked = true;
		this.records.clear();
		this.pending = "";
		return new Map();
	}
	private async advance(
		filePath: string,
		execIds?: ReadonlySet<bigint>,
	): Promise<Map<bigint, RestoredExecEntry>> {
		if (this.filePath && this.filePath !== filePath) return this.revoke();
		this.filePath = filePath;
		if (this.revoked) return new Map();
		let handle: Awaited<ReturnType<typeof open>> | undefined;
		try {
			handle = await open(filePath, "r");
		} catch (error) {
			if (missing(error) && !this.identity) return new Map();
			return this.revoke();
		}
		try {
			const info = await handle.stat({ bigint: true });
			const size = Number(info.size);
			if (!Number.isSafeInteger(size) || size < this.offset) return this.revoke();
			if (this.identity) {
				if (this.identity.dev !== info.dev || this.identity.ino !== info.ino) return this.revoke();
			} else {
				this.identity = { dev: info.dev, ino: info.ino };
			}
			if (size > this.offset) {
				const delta = size - this.offset;
				const buf = Buffer.allocUnsafe(delta);
				let readTotal = 0;
				while (readTotal < delta) {
					const { bytesRead } = await handle.read(buf, readTotal, delta - readTotal, this.offset + readTotal);
					if (bytesRead <= 0) return this.revoke();
					readTotal += bytesRead;
				}
				this.offset += readTotal;
				const chunk = this.pending + buf.subarray(0, readTotal).toString("utf8");
				const lines = chunk.split("\n");
				this.pending = lines.pop() ?? "";
				for (const line of lines) {
					if (!line) continue;
					const match = /^([0-9a-f]{16}) (\d+) (\d+)$/.exec(line);
					if (!match) continue;
					const execId = BigInt(`0x${match[1]}`);
					const pid = Number(match[2]);
					const previous = Number(match[3]);
					const existing = this.records.get(execId);
					if (existing) {
						if (existing.pid !== pid || existing.previous !== previous)
							this.records.set(execId, { pid: existing.pid, previous: existing.previous, conflict: true });
					} else {
						this.records.set(execId, { pid, previous });
					}
				}
			}
			if (execIds) {
				const subset = new Map<bigint, RestoredExecEntry>();
				for (const execId of execIds) {
					const entry = this.records.get(execId);
					if (entry) subset.set(execId, entry);
				}
				return subset;
			}
			return new Map(this.records);
		} catch {
			return this.revoke();
		} finally {
			await handle.close().catch(() => {});
		}
	}
}
/** The execution domain owns each original input proof; working versions are checked separately at each boundary. */
async function captureInputProof(directory: string) {
	const fields = FILESYSTEM_METADATA_FIELDS;
	const decode = (values: unknown) => {
		if (
			!Array.isArray(values) ||
			values.length !== fields.length ||
			values.some((value) => typeof value !== "string" || !/^-?\d{1,40}$/.test(value))
		)
			throw new Error("invalid input image identity");
		return Object.fromEntries(fields.map((field, index) => [field, BigInt(values[index])])) as Record<
			(typeof fields)[number],
			bigint
		>;
	};
	const row = JSON.parse(await readFile(path.join(directory, "proof.json"), "utf8")) as {
		path: string;
		physical: unknown;
		original: unknown;
	};
	const original = decode(row.original);
	const physical = decode(row.physical);
	if (
		!path.isAbsolute(row.path) ||
		(original.mode & 61440n) !== 32768n ||
		original.nlink !== 1n ||
		original.size < 0n ||
		original.size > BigInt(speculativeConfig().processReuse.privateFileBytes)
	)
		throw new Error("invalid input image proof");
	const baseline = await captureFileDigest(path.join(directory, "baseline"), Number(original.size));
	if (baseline.stat.size !== original.size) throw new Error("input image owner changed");
	return { path: row.path, original, physical, hash: baseline.hash };
}
/** Native images prove first reads; retained preimages prove earlier writes, with traced interference excluded. */
async function privateInputImages(
	session: ActiveSession,
	needed: ReadonlySet<string>,
	before?: PrivatePrestate,
	effects = false,
) {
	const root = path.join(session.processRoot, "private", "writes", "inputs");
	const upper = privateUpper(session);
	const predecessors = new Set<string>();
	const file = (
		target: string,
		hash: string,
		metadata: Pick<BigIntStats, "mode" | "uid" | "gid" | "size" | "nlink">,
	): DynamicDependency => {
		if (privateFile(before, target)) predecessors.add(target);
		return {
			kind: "file",
			path: slash(target),
			role: "input",
			contentDigest: `sha256:${hash}`,
			metadataDigest: filesystemMetadataDigest(metadata),
		};
	};
	const capture = sharedWalk(async (key: string) => {
		const row = await session.inputProofs!(key);
		const { original, physical } = row;
		const previous = privateFile(before, row.path);
		if (previous)
			return previous.stat.dev === physical.dev && previous.stat.ino === physical.ino
				? file(row.path, previous.hash, {
						...previous.stat,
						nlink: original.nlink + previous.stat.nlink - physical.nlink,
					})
				: undefined;
		const working = await captureFileDigest(
			path.join(root, key, "working"),
			speculativeConfig().processReuse.privateFileBytes,
		);
		if (working.stat.dev !== physical.dev || working.stat.ino !== physical.ino)
			throw new Error("input image owner changed");
		return !privateEntry(before, row.path) &&
			working.hash === row.hash &&
			sameFilesystemIdentity(working.stat, physical)
			? file(row.path, row.hash, original)
			: undefined;
	});
	const images = new Map<string, DynamicDependency[] | undefined>();
	await session.metadata.readAsync();
	const indices = session.metadata.inputs;
	await mapFilesystem([...needed], async (target) => {
		const index = indices.get(target);
		if (!index) return;
		if (!index.image || !index.sealed) throw new Error("unsealed input image");
		const input = await capture(index.image);
		images.set(
			target,
			input
				? [
						...index.links.map(
							([path, target]): DynamicDependency => ({
								kind: "symlink",
								path,
								target,
								targetDigest: sha256Digest(target),
							}),
						),
						input,
					]
				: undefined,
		);
	});
	await mapFilesystem(
		[...needed].filter((target) => !images.has(target)),
		async (target) => {
			if (
				privateEntry(before, target)?.captured.info.isFile() ||
				(await lstat(path.join(upper, target)).then(
					(info) => info.isFile(),
					(error) => {
						if (!missing(error)) throw error;
						return false;
					},
				))
			) {
				const previous =
					privateEntry(before, target)?.captured.info.nlink === 1n && privateFile(before, target);
				images.set(target, previous ? [file(target, previous.hash, previous.stat)] : undefined);
			}
		},
	);
	if (!effects && predecessors.size && (await privateInterference(session, predecessors, before!.startedAt)))
		for (const [target, dependencies] of images)
			if (dependencies?.some((dependency) => dependency.kind === "file" && predecessors.has(dependency.path)))
				images.set(target, undefined);
	return images;
}
/** Rebase every owned writer, including children retained as certificates, onto this run's private or host prestate. */
async function privateCommits(
	session: ActiveSession,
	since: number,
	owned: readonly SessionWriter[],
	prestate?: PrivatePrestate,
) {
	const stableDevices = speculativeConfig().processReuse.stableDevices;
	const targets = new Set(
		owned
			.flatMap((writer) => writer.external ?? [])
			.map((name) => path.posix.resolve(name))
			.filter((target) => !stableDevices.includes(target)),
	);
	if (!targets.size) {
		return {
			changes: [] as SandboxWorkspaceChange[],
			before: new Map<string, DynamicDependency | undefined>(),
			proof: { kind: "complete" as const },
		};
	}
	const { upper, deleted } = await privateBranch(path.join(session.processRoot, "private"));
	const after = await capturePrivateVersions(session);
	const entries = new Map(after.snapshot.entries);
	const deltas: WorkspaceRegularDelta[] = [];
	const before = new Map<string, DynamicDependency | undefined>();
	const observedExternalPaths = new Set(
		owned.flatMap((writer) => (writer.observation?.paths ?? []).map((entry) => path.posix.resolve(entry.path))),
	);
	for (const target of targets) {
		const relative = target.slice(1);
		const own = after.entries.get(relative);
		const prior = privateEntry(prestate, target);
		const initial =
			prior?.captured ??
			(prestate?.deleted(target)
				? undefined
				: await captureFilesystemEntry(target, "directory").catch(ignoreMissing));
		if (
			!prior &&
			own?.entry.kind === "directory" &&
			initial?.info.isDirectory() &&
			!deleted(target) &&
			((own.captured.info.mode === initial.info.mode &&
				own.captured.info.uid === initial.info.uid &&
				own.captured.info.gid === initial.info.gid) ||
				(isStickyTempDirectory(target, initial.info) &&
					initial.info.uid === 0n &&
					BigInt(process.getuid?.() ?? -1) !== 0n))
		)
			continue;
		before.set(target, undefined);
		if (
			[own?.captured, initial].some(
				(entry) => entry && !entry.info.isFile() && !entry.info.isDirectory() && !entry.info.isSymbolicLink(),
			)
		)
			continue;
		const concurrentHostWrite = !prior && Boolean(initial) && Number(initial!.info.ctimeMs) > since;
		if (
			concurrentHostWrite &&
			(observedExternalPaths.has(target) ||
				!(
					(own?.captured.info.isFile() && initial?.info.isFile() && own.captured.info.mode === initial.info.mode) ||
					(own?.entry.kind === "symlink" && initial?.info.isSymbolicLink() && own.entry.target === initial.link)
				))
		)
			continue;
		const beforeEntry = prior?.entry ?? (initial && captureWorkspaceStructureEntry(initial));
		const beforeFile =
			privateFile(prestate, target) ??
			(!prior && initial?.info.isFile()
				? await captureFileContent(
						target,
						speculativeConfig().processReuse.maxCaptureBytes,
						session.workspace.contents,
						{ stat: initial.info },
					)
				: undefined);
		const afterFile = after.files.get(relative);
		if ((initial?.info.isFile() && !beforeFile) || (own?.captured.info.isFile() && !afterFile)) continue;
		if (concurrentHostWrite) {
			if (beforeEntry?.kind === "symlink" && own?.entry.kind === "symlink" && own.entry.target === beforeEntry.target) {
				before.set(target, snapshotDependency(target, beforeEntry, undefined));
				continue;
			}
			if (!afterFile || !beforeFile || afterFile.hash !== beforeFile.hash || beforeEntry?.kind !== "file") continue;
			before.set(
				target,
				snapshotDependency(target, { ...beforeEntry, digest: `sha256:${beforeFile.hash}` }, undefined),
			);
			continue;
		}
		before.set(
			target,
			snapshotDependency(
				target,
				beforeEntry?.kind === "file" ? { ...beforeEntry, digest: `sha256:${beforeFile!.hash}` } : beforeEntry,
				undefined,
			),
		);
		if (
			(!own && !deleted(target)) ||
			(own?.entry.kind === "directory" && beforeEntry?.kind === "directory") ||
			(own?.entry.kind === "symlink" && beforeEntry?.kind === "symlink" && own.entry.target === beforeEntry.target) ||
			(afterFile &&
				beforeFile &&
				afterFile.hash === beforeFile.hash &&
				own!.captured.info.mode === initial!.info.mode &&
				own!.captured.info.mtimeNs === initial!.info.mtimeNs)
		)
			continue;
		if (beforeEntry) entries.set(relative, beforeEntry);
		else entries.delete(relative);
		if (
			own?.entry.kind !== "directory" &&
			beforeEntry?.kind !== "directory" &&
			own?.entry.kind !== "symlink" &&
			beforeEntry?.kind !== "symlink"
		)
			deltas.push({
				relativePath: relative,
				before: beforeFile?.content,
				beforeMode: beforeEntry?.kind === "file" ? beforeEntry.mode : undefined,
				after: afterFile?.content,
				afterMode: own?.entry.kind === "file" ? own.entry.mode : undefined,
			});
	}
	const diff = diffWorkspaceStructures(
		{ ...after.snapshot, entries },
		after.snapshot,
		deltas,
		new ExecutionPathProjection({ sourceRoot: "/", workspaceRoot: upper }),
	);
	const changes = diff.complete
		? await Promise.all(
				sandboxWorkspaceChanges("/", diff).map(async (change): Promise<SandboxWorkspaceChange> => {
					const root = await hostRoot(change.target);
					const address = { root, resource: slash(path.relative(root, change.target)) };
					if (change.kind === "directory" && change.after)
						return { ...change, ...address, operation: "mkdir" };
					return { ...change, ...address };
				}),
			)
		: [];

	if (prestate)
		for (const [target, dependencies] of await privateInputImages(
			session,
			new Set([...before.keys()].filter((target) => privateFile(prestate, target))),
			prestate,
			true,
		)) {
			before.set(
				target,
				dependencies?.find((dependency) => dependency.kind === "file" && dependency.path === target),
			);
		}
	if (
		prestate &&
		before.size &&
		(await privateInterference(session, new Set(before.keys()), prestate.startedAt, owned))
	)
		for (const target of before.keys()) before.set(target, undefined);
	const unproven = [...before].find(([, dependency]) => !dependency);
	const proof = unproven
		? { kind: "incomplete" as const, reason: `external_write:${unproven[0]}` }
		: diff.complete
			? { kind: "complete" as const }
			: { kind: "incomplete" as const, reason: `external_effects:${diff.reason ?? "incomplete"}` };
	return { changes, before, proof };
}
/** The entry is flushed before a syscall runs; a partial entry seen at capture start stays unsafe after completion. */
async function privateInterference(
	session: ActiveSession,
	paths: ReadonlySet<string>,
	since: number,
	owned: readonly SessionWriter[] = [],
) {
	const targets = new Set<string>();
	const until = Date.now();
	const processes = new Set(owned.flatMap((writer) => writer.pids ?? []));
	for (const target of paths)
		for (let name = target; ; name = path.dirname(name)) {
			targets.add(name);
			targets.add(path.join(privateUpper(session), name));
			if (name === "/") break;
		}
	for (const writer of sessionWriters(session))
		if (!owned.includes(writer) && (writer.endedAt ?? Infinity) >= since) {
			const tail = await readWriterTrace(writer);
			if (
				tail.unsafe ||
				writesWithin(
					tail.writes.filter(
						(write) => !processes.has(write.pid!) && (!write.paths || write.at >= since || write.mapped),
					),
					targets,
					since,
					until,
				)
			)
				return true;
		}
	return false;
}
function speculativeProducerProof(ready: ReadyBackend, deniedPaths: readonly string[], policy = POLICY_ID) {
	return Object.freeze({
		observer: { provider: "execution_domain", fingerprint: ready.observerFingerprint },
		execution: {
			authority: "speculative",
			confinement: {
				provider: "sandlock",
				fingerprint: digestObject({ policy, deniedPaths }),
			},
		},
	} satisfies ProcessProducerProof);
}
/** Compare the kernel journal with each actual pipe before publishing its cross-stream order. */
function verifyProcessOutput(
	observation: ExecutionObservation,
	delivered: readonly BufferedOutput[],
	captureComplete = true,
): ExecutionObservation {
	const digests = (events: readonly BufferedOutput[]) => {
		const hashes = [createHash("sha256"), createHash("sha256")];
		for (const { fd, data } of events) hashes[fd - 1]!.update(data);
		return hashes.map((hash) => hash.digest("hex"));
	};
	if (observation.output && stableEqual(digests(observation.output), digests(delivered))) return observation;
	// A complete, non-concurrent capture on at most one stream has no cross-stream interleaving ambiguity.
	const activeStreams = new Set<1 | 2>();
	let deliveredBytes = 0;
	for (const event of delivered) {
		if (event.data.length > 0) {
			activeStreams.add(event.fd);
			deliveredBytes += event.data.length;
		}
	}
	const limits = speculativeConfig().processReuse;
	if (
		captureComplete &&
		activeStreams.size <= 1 &&
		delivered.length <= limits.maxOutputEvents &&
		deliveredBytes <= limits.maxCapturedOutputBytes &&
		!observation.incompleteReasons.includes("concurrent_output_order_unproven")
	) {
		const remainingIncomplete = observation.incompleteReasons.filter((reason) => reason !== "output_bytes_unproven");
		const complete = remainingIncomplete.length === 0;
		return {
			...observation,
			complete,
			output: delivered,
			incompleteReasons: remainingIncomplete,
			taints: complete ? observation.taints.filter((taint) => taint !== "trace_incomplete") : observation.taints,
		};
	}
	return {
		...observation,
		complete: false,
		taints: [...new Set([...observation.taints, "trace_incomplete" as const])],
		incompleteReasons: [...observation.incompleteReasons, "output_bytes_unproven"],
	};
}
function readProcessGroup(pid: number): number | undefined {
	try {
		const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
		const end = stat.lastIndexOf(")");
		if (end < 0) return undefined;
		const fields = stat.slice(end + 2).split(" ");
		const pgid = Number(fields[2]);
		return Number.isSafeInteger(pgid) && pgid > 1 ? pgid : undefined;
	} catch {
		return undefined;
	}
}
function collectDescendantPids(rootPid: number): number[] {
	const visited = new Set<number>([rootPid]);
	const queue = [rootPid];
	const descendants: number[] = [];
	while (queue.length && visited.size < 4096) {
		const pid = queue.shift()!;
		let tasks: string[];
		try {
			tasks = readdirSync(`/proc/${pid}/task`);
		} catch {
			continue;
		}
		for (const tid of tasks) {
			let raw: string;
			try {
				raw = readFileSync(`/proc/${pid}/task/${tid}/children`, "utf8");
			} catch {
				continue;
			}
			for (const token of raw.trim().split(/\s+/)) {
				const childPid = Number(token);
				if (!Number.isSafeInteger(childPid) || childPid <= 1 || visited.has(childPid)) continue;
				visited.add(childPid);
				descendants.push(childPid);
				queue.push(childPid);
			}
		}
	}
	return descendants;
}
function killProcessTree(rootPid: number): void {
	const tryKill = (pid: number) => {
		try {
			process.kill(pid, "SIGKILL");
		} catch {
			/* Process or group may already have exited. */
		}
	};
	const hostPgid = process.platform === "linux" ? readProcessGroup(process.pid) : undefined;
	const killDescendants = () => {
		if (process.platform !== "linux") return;
		const descendants = collectDescendantPids(rootPid);
		const pgids = new Set<number>();
		if (hostPgid !== undefined) {
			for (const pid of descendants) {
				const pgid = readProcessGroup(pid);
				if (pgid && pgid !== rootPid && pgid !== hostPgid && pgid !== process.pid) pgids.add(pgid);
			}
		}
		// Kill distinct descendant process groups and individual descendants before root so
		// confined child trees cannot survive SIGKILL.
		for (const pgid of pgids) tryKill(-pgid);
		for (let i = descendants.length - 1; i >= 0; i--) tryKill(descendants[i]!);
	};
	killDescendants();
	killDescendants();
	if (rootPid > 1 && rootPid !== hostPgid && rootPid !== process.pid) tryKill(-rootPid);
	tryKill(rootPid);
}
async function runSpawn(
	[executable, ...args]: readonly [string, ...string[]],
	options: Pick<ProcessExecutionRequest, "cwd" | "environment" | "signal" | "timeout"> & {
		readonly stdin?: Buffer;
		readonly streamBeyondCaptureLimit?: boolean;
		readonly held?: boolean;
		readonly onData?: (data: Buffer) => void;
		readonly onSpawn?: (child: ChildProcess) => void;
		readonly onOutputEndpoints?: (endpoints: readonly [string, string]) => void;
		readonly onControl?: (
			channel: import("node:stream").Duplex,
			wake: () => boolean,
		) => () => void | Promise<void>;
	},
): Promise<SpawnOutcome> {
	options.signal?.throwIfAborted();
	const child = (options.held ? spawnControlled : spawn)(executable, args, {
		cwd: options.cwd,
		env: options.environment,
		detached: true,
		stdio: [
			options.stdin ? "pipe" : "ignore",
			"pipe",
			"pipe",
			...(options.onControl ? ["pipe" as const] : []),
			...(options.onOutputEndpoints ? ["pipe" as const] : []),
		],
	});
	options.onSpawn?.(child);
	const output: BufferedOutput[] = [];
	const limits = speculativeConfig().processReuse;
	let capturedBytes = 0;
	let captureComplete = true;
	const append = (fd: 1 | 2, value: Buffer) => {
		options.onData?.(value);
		if (!captureComplete) return;
		capturedBytes += value.length;
		const previous = output.at(-1);
		const coalesce =
			previous?.fd === fd && previous.data.byteLength + value.byteLength <= limits.outputChunkBytes;
		if (
			capturedBytes > limits.maxCapturedOutputBytes ||
			(!coalesce && output.length >= limits.maxOutputEvents)
		) {
			captureComplete = false;
			output.length = 0;
			if (!options.streamBeyondCaptureLimit) terminate();
			return;
		}
		if (coalesce) {
			output[output.length - 1] = {
				fd,
				data: Buffer.concat([previous.data, value]),
			};
		} else output.push({ fd, data: Buffer.from(value) });
	};
	const endpoints = options.onOutputEndpoints
		? (async () => {
				const channel = child.stdio.at(-1) as import("node:stream").Duplex;
				let bytes = Buffer.alloc(0);
				for await (const chunk of channel) {
					bytes = Buffer.concat([bytes, chunk]);
					if (bytes.length > 16) throw new Error("invalid output endpoint record");
					if (bytes.length === 16) {
						options.onOutputEndpoints!([
							`socket:[${bytes.readBigUInt64LE(0)}]`,
							`socket:[${bytes.readBigUInt64LE(8)}]`,
						]);
						channel.end("R");
					}
				}
				if (bytes.length !== 16) throw new Error("output endpoints are unavailable");
			})()
		: Promise.resolve();
	const drained = Promise.all([
		endpoints,
		...[child.stdout!, child.stderr!].map((source, index) => {
			source.on("data", (value: Buffer) => append(index === 0 ? 1 : 2, value));
			return finished(source, {
				readable: true,
				writable: false,
				cleanup: true,
			});
		}),
	]);
	void drained.catch(() => undefined);
	if (options.stdin) child.stdin?.end(options.stdin);
	let terminated = false;
	let reapTimer: ReturnType<typeof setInterval> | undefined;
	const stopReap = () => {
		if (!reapTimer) return;
		clearInterval(reapTimer);
		reapTimer = undefined;
	};
	const destroyStreams = () => {
		for (const stream of child.stdio) {
			if (stream && typeof (stream as { destroy?: () => void }).destroy === "function")
				(stream as { destroy: () => void }).destroy();
		}
	};
	const terminate = () => {
		if (terminated) return;
		terminated = true;
		const pid = child.pid;
		if (!pid) return;
		killProcessTree(pid);
		if (child.exitCode !== null || child.signalCode !== null) destroyStreams();
		else reapTimer = setInterval(() => killProcessTree(pid), ABORT_REAP_POLL_MS).unref();
	};
	child.once("exit", () => {
		stopReap();
		if (terminated) destroyStreams();
	});
	options.signal?.addEventListener("abort", terminate, { once: true });
	let timedOut = false;
	const timeout =
		options.timeout === undefined
			? undefined
			: setTimeout(
					() => {
						timedOut = true;
						terminate();
					},
					Math.max(1, options.timeout * 1000),
				);
	const completed: Promise<Pick<SpawnOutcome, "code" | "signal">> = once(child, "close").then(
		([code, signal]) => ({ code, signal }),
	);
	let releaseControl: (() => void | Promise<void>) | undefined;
	try {
		if (options.onControl)
			releaseControl = options.onControl(child.stdio[3] as import("node:stream").Duplex, () =>
				child.kill("SIGUSR2"),
			);
		const [result] = await Promise.all([completed, drained]);
		if (options.signal?.aborted) throw new Error("aborted");
		if (timedOut) throw new Error(`timeout:${options.timeout}`);
		if (!captureComplete && !options.streamBeyondCaptureLimit)
			throw new Error("process_output_budget_exceeded");
		return { ...result, output, captureComplete };
	} catch (error) {
		terminate();
		await completed.catch(() => undefined);
		if (options.signal?.aborted) throw new Error("aborted");
		if (timedOut) throw new Error(`timeout:${options.timeout}`);
		if (!captureComplete && !options.streamBeyondCaptureLimit)
			throw new Error("process_output_budget_exceeded");
		throw error;
	} finally {
		stopReap();
		clearTimeout(timeout);
		options.signal?.removeEventListener("abort", terminate);
		await releaseControl?.();
	}
}
function eligibleRequest(
	session: ActiveSession,
	context: ProcessExecutionContext,
	cwd: string,
	args: readonly string[],
	expectedContext: ProcessExecutionContext,
	scheduling: ProcessSchedulingContext,
) {
	if (!validProcessContext(context)) return "process_context_unsupported";
	if (!pathContains(session.workspace.sandboxRoot, cwd)) return "cwd_outside_workspace";
	if (args.length > speculativeConfig().processReuse.maxArguments) return "argument_count_limit";
	if (
		args.reduce((sum, value) => sum + Buffer.byteLength(value), 0) >
		speculativeConfig().processReuse.maxArgumentBytes
	)
		return "argument_bytes_limit";
	if (!session.outputs.topLevel) return "output_endpoint_capture_missing";
	if (context.outputEndpoints.some((endpoint) => !endpoint)) return "request_output_endpoint_missing";
	// The launch key below still checks a discarded descriptor's type and flags. Both outlets belong to one captured process.
	const endpoints =
		[session.outputs.topLevel, ...session.outputs.nested].find((pair) =>
			context.outputEndpoints.every(
				(endpoint) => pair.includes(endpoint) || endpoint === "/dev/null",
			),
		) ?? session.outputs.topLevel;
	if (
		context.descriptorTypes[0] === "pipe" ||
		context.descriptorTypes[1] === "regular" ||
		context.descriptorTypes[2] === "regular"
	) {
		if (context.umask !== expectedContext.umask) return "umask_mismatch";
		const semantic = JSON.parse(context.key) as { descriptors: readonly { flags: number }[] };
		const outputFlags: readonly [number, number] = [
			(semantic.descriptors[1]?.flags ?? 0) & OUTPUT_STATUS_FLAGS,
			(semantic.descriptors[2]?.flags ?? 0) & OUTPUT_STATUS_FLAGS,
		];
		return {
			outputRoute: [1, 2] as const,
			closeStdin: context.descriptorTypes[0] === "closed",
			...(outputFlags.some(Boolean) ? { outputFlags } : {}),
			directContext: context,
		};
	}
	const launch = processLaunchOptions(context, endpoints);
	if (!launch) return "output_endpoint_mismatch";
	const routed = routedProcessIdentity(expectedContext, launch, scheduling);
	if (context.launchKey !== routed.launchKey) return "launch_key_mismatch";
	if (context.umask !== routed.umask) return "umask_mismatch";
	return launch;
}
function shellArguments(invocation: ToolProcessInvocation, command: string) {
	return invocation.commandTransport === "argv"
		? [...invocation.shellArgs, command]
		: [...invocation.shellArgs];
}
async function topLevelProcessPrototype(
	invocation: ToolProcessInvocation,
	request: ProcessExecutionRequest,
	environment: Readonly<Record<string, string>>,
	projection: ExecutionPathProjection,
	platformFingerprint: Sha256Digest,
	scheduling: ProcessSchedulingContext,
) {
	request.signal?.throwIfAborted();
	return createExecPrototype({
		executablePath: invocation.shell,
		executableDigest: await hashExecutableFile(invocation.shell, request.signal),
		argv: [invocation.shell, ...shellArguments(invocation, request.command)],
		logicalCwd: projection.toLogical(projection.toPhysical(request.cwd) ?? request.cwd),
		environment,
		umask: process.umask(),
		processContextDigest: digestObject({
			subcomputations: controlledSubcomputeChannel(request.environment)?.identity,
			limits: sha256Digest(readFileSync("/proc/self/limits")),
			credentials: {
				uid: process.getuid?.(),
				euid: process.geteuid?.(),
				gid: process.getgid?.(),
				egid: process.getegid?.(),
				groups: process.getgroups?.(),
			},
			scheduler: {
				...scheduling,
				cpuCount: os.availableParallelism(),
				timeout: request.timeout ?? null,
			},
			signals: "node-default",
		}),
		stdin:
			invocation.commandTransport === "stdin"
				? { type: "bytes", digest: sha256Digest(request.command), eof: true }
				: { type: "closed", eof: true },
		fileDescriptorTableComplete: true,
		inheritedFDs: [
			{
				fd: 0,
				type: invocation.commandTransport === "stdin" ? "pipe" : "device",
				flagsDigest: digestObject({ mode: "read" }),
				eof: true,
			},
			...[1, 2].map((fd) => ({
				fd,
				type: "pipe" as const,
				flagsDigest: digestObject({ mode: "write", sink: "buffered" }),
			})),
		],
		platformFingerprint,
	});
}
function actorUnpublishedReasons(observation: ExecutionObservation): string[] {
	return [
		...observation.incompleteReasons,
		...observation.taints.filter((taint) => !acceptedReplayTaints().includes(taint)),
		...(observation.deferredXattrWrites?.length ? ["unsupported_syscall"] : []),
		...(observation.written?.length || observation.external?.length ? ["unsealed_writes"] : []),
		...(observation.locks?.length ? ["unsealed_locks"] : []),
		...(observation.metadataChanges?.length ? ["metadata_changed"] : []),
	];
}
function verifyDeferredXattrWrites(
	session: ActiveSession,
	observed: readonly ExecutionObservation[],
	effects: WorkspaceTransactionDiff,
	external: { readonly changes: readonly SandboxWorkspaceChange[] },
): readonly ExecutionObservation[] {
	if (!observed.some((part) => part.deferredXattrWrites?.length)) return observed;
	const upper = privateUpper(session);
	const resolvePhysical = (logical: string): string | undefined =>
		pathContains(session.sourceRoot, logical)
			? session.projection.toPhysical(logical)
			: path.posix.isAbsolute(logical)
				? path.join(upper, logical.slice(1))
				: undefined;
	const baseTargets: Array<{ readonly path: string; readonly follow: boolean; readonly allowMissing: boolean }> = [];
	const baseSeen = new Set<string>();
	const collect = (
		list: typeof baseTargets,
		seen: Set<string>,
		physical: string | undefined,
		follow: boolean,
		allowMissing: boolean,
	) => {
		if (!physical) return false;
		const key = `${follow ? 1 : 0}\0${physical}`;
		if (seen.has(key)) return true;
		seen.add(key);
		list.push({ path: physical, follow, allowMissing });
		return true;
	};
	for (const { logicalPath, change } of effects.effects) {
		if (change.after !== undefined) collect(baseTargets, baseSeen, session.projection.toPhysical(logicalPath), false, false);
	}
	for (const change of external.changes) {
		if (change.after !== undefined) collect(baseTargets, baseSeen, resolvePhysical(change.target), false, false);
	}
	const resultCache = new Map<string, number | undefined>();
	const checkEmpty = (item: { readonly path: string; readonly follow: boolean; readonly allowMissing: boolean }): boolean => {
		const key = `${item.follow ? 1 : 0}\0${item.path}`;
		let size = resultCache.get(key);
		if (size === undefined && !resultCache.has(key)) {
			size = nativeListXattrSize(item.path, item.follow);
			resultCache.set(key, size);
		}
		return size === 0 || (item.allowMissing && size === -2);
	};
	return observed.map((part) => {
		if (!part.deferredXattrWrites?.length) return part;
		const targets = baseTargets.slice();
		const seen = new Set(baseSeen);
		let verified = true;
		for (const write of part.deferredXattrWrites) {
			if (!collect(targets, seen, resolvePhysical(write.target), write.follow, true)) {
				verified = false;
				break;
			}
		}
		if (verified) verified = targets.every(checkEmpty);
		if (verified) return part;
		return {
			...part,
			taints: [...new Set([...part.taints, "unsupported_syscall" as const])].sort(),
			unsupportedSyscalls: [
				...new Set([...(part.unsupportedSyscalls ?? []), ...part.deferredXattrWrites.map((w) => w.name)]),
			].sort(),
		};
	});
}
function canPublishActorObservation(observation: ExecutionObservation): boolean {
	return observation.complete && actorUnpublishedReasons(observation).length === 0;
}
interface ActorDependencyCaptureCache {
	readonly view: FilesystemReadView;
	readonly deniedPaths: readonly string[];
	symlinkCollector?: ReturnType<typeof createSymlinkPrefixCollector>;
	readonly entries: Map<string, Promise<readonly DynamicDependency[]>>;
}
async function captureActorDependencies(
	observation: ExecutionObservation,
	deniedPaths: readonly string[],
	signal?: AbortSignal,
	files?: ReadonlyMap<string, BorrowedFileDigest>,
	readView?: FilesystemReadView,
	depCache?: ActorDependencyCaptureCache,
): Promise<{ dependencies: DynamicDependency[]; taints: ProvenanceTaint[] }> {
	const dependencies = new Map<string, DynamicDependency>();
	const taints = new Set<ProvenanceTaint>(observation.taints);
	const settings = speculativeConfig().processReuse;
	return withFilesystemReadView(readView, async (view) => {
		const add = (dependency: DynamicDependency) => {
			const key = dynamicDependencyIdentity(dependency);
			const merged = mergeDynamicDependency(dependencies.get(key), dependency);
			if (merged === "conflict") throw new Error(`actor_dependency_conflict:${key}`);
			dependencies.set(key, merged);
		};
		const sharedCache = depCache && depCache.view === view ? depCache : undefined;
		const collectSymlinkPrefixes =
			sharedCache
				? (sharedCache.symlinkCollector ??= createSymlinkPrefixCollector(view, sharedCache.deniedPaths))
				: createSymlinkPrefixCollector(view, deniedPaths);
		const relevant: Array<{ input: ExecutionObservation["paths"][number]; dedupKey: string; observedPath: string }> = [];
		const seenInputs = new Set<string>();
		const selfOpenedOrListed = new Set<string>();
		for (const input of observation.paths) {
			signal?.throwIfAborted();
			const observedPath = path.resolve(input.path);
			if (containsAnyFilesystemPath(deniedPaths, observedPath))
				throw new Error(`actor_denied_input:${observedPath}`);
			// These links are resolved in the tracee's filesystem context, which ends at exit.
			if (/^\/proc\/(?:self|thread-self|\d+)\/(?:task\/\d+\/)?(?:cwd|root|fd|map_files)\//.test(input.path) ||
				/^\/dev\/fd\/\d+\//.test(input.path))
				throw new Error(`actor_unresolved_process_path:${input.path}`);
			const special = classifyObservedSpecialPath(observedPath, settings);
			if (special) {
				if (special !== "ignored") taints.add(special);
				continue;
			}
			if (input.role !== "metadata") selfOpenedOrListed.add(observedPath);
			const dedupKey =
				input.role === "metadata"
					? `m\0${input.path}\0${input.followSymlinks}\0${input.fields?.join(",") ?? ""}\0${input.digest}`
					: `p\0${input.path}\0${input.role}\0${Boolean(input.listed)}`;
			if (seenInputs.has(dedupKey)) continue;
			seenInputs.add(dedupKey);
			relevant.push({ input, dedupKey, observedPath });
		}
		const captureOne = async (
			input: ExecutionObservation["paths"][number],
			observedPath: string,
		): Promise<{ items: DynamicDependency[]; sharedComputation?: TimelineInterval }> => {
			signal?.throwIfAborted();
			const inspected = await collectSymlinkPrefixes.inspect(input.path);
			const items = [...inspected.links];
			let sharedComputation: TimelineInterval | undefined;
			const contentAddressed = await captureContentAddressedDependency(observedPath, input.role, view, settings);
			if (contentAddressed) {
				items.push(contentAddressed);
				return { items, sharedComputation };
			}
			const follow = input.role === "metadata" ? input.followSymlinks : true;
			const leaf = inspected.leaf;
			let info: BigIntStats | undefined;
			let resolvedPath: string | undefined;
			let leafConfirmedMissing = false;
			if (leaf && leaf.stat === null && input.path === observedPath) {
				// lstat on the exact canonical path already returned ENOENT/ENOTDIR (not a dangling symlink).
				info = undefined;
				leafConfirmedMissing = true;
			} else if (leaf?.stat && !leaf.stat.isSymbolicLink() && (input.path === observedPath || !follow)) {
				info = leaf.stat;
				resolvedPath = leaf.resolvedPath;
			} else {
				const statResult = await view.statWithPath(input.path, follow).catch(ignoreMissing);
				info = statResult?.stat;
				resolvedPath = statResult?.resolvedPath;
			}
			if (!info) {
				const absence = leafConfirmedMissing
					? ({ kind: "absence", path: input.path } as const)
					: await captureHostObjectDependency(input.path, input.path, "input", false, undefined, view);
				if (!absence) throw new Error(`actor_absence_changed:${input.path}`);
				items.push(absence);
			} else if (input.role === "metadata") {
				const item = await captureMetadataDependency(
					input.path,
					input.path,
					input.followSymlinks,
					input.fields,
					view,
					info,
				);
				if (item.digest !== input.digest) {
					const fields = input.fields ?? FILESYSTEM_OBSERVATION_FIELDS;
					const nonAtimeFields = fields.includes("atimeNs") ? fields.filter((field) => field !== "atimeNs") : undefined;
					if (
						nonAtimeFields &&
						selfOpenedOrListed.has(observedPath) &&
						input.relatimeArmed &&
						input.atimeNs !== undefined &&
						info.atimeNs > input.atimeNs &&
						input.nonAtimeDigest === filesystemObservationDigest(info, nonAtimeFields)
					) {
						taints.add("clock");
						items.push({ ...item, fields: nonAtimeFields, digest: input.nonAtimeDigest });
					} else {
						throw new Error(`actor_metadata_changed:${input.path}`);
					}
				} else {
					items.push(item);
				}
			} else if (info.isDirectory())
				items.push(
					(await captureHostObjectDependency(input.path, input.path, input.role, !!input.listed, info, view, {}))!,
				);
			else if (info.isFile()) {
				const target = resolvedPath ?? (await view.realpath(input.path));
				if (containsAnyFilesystemPath(deniedPaths, target))
					throw new Error(`actor_denied_input:${target}`);
				const file = files?.get(target);
				if (file && sameFilesystemIdentity(info, file.stat)) {
					items.push({
						kind: "file",
						path: target,
						role: input.role,
						contentDigest: file.content ? contentDigest(file.content) : (`sha256:${file.hash}` as Sha256Digest),
						metadataDigest: filesystemMetadataDigest(info),
					});
					if (file.shared) sharedComputation = file.computation;
				} else {
					items.push(
						(await captureHostObjectDependency(target, target, input.role, false, info, view, {
							signal,
							maxFileBytes: settings.maxCaptureBytes,
						}))!,
					);
				}
			} else throw new Error(`actor_special_input:${input.path}`);
			return { items, sharedComputation };
		};
		const captured = await mapFilesystem(
			relevant,
			async ({ input, dedupKey, observedPath }) => {
				if (sharedCache && !files?.size) {
					let pending = sharedCache.entries.get(dedupKey);
					if (!pending) {
						pending = captureOne(input, observedPath)
							.then((res) => res.items)
							.catch((error) => {
								if (sharedCache.entries.get(dedupKey) === pending) sharedCache.entries.delete(dedupKey);
								throw error;
							});
						sharedCache.entries.set(dedupKey, pending);
					}
					return { items: await pending, sharedComputation: undefined };
				}
				if (sharedCache) {
					const cached = sharedCache.entries.get(dedupKey);
					if (cached && !files?.has(observedPath)) {
						try {
							const items = await cached;
							if (!items.some((dep) => dep.kind === "file" && files?.has(dep.path)))
								return { items, sharedComputation: undefined };
						} catch {
							// Re-evaluate directly on failure
						}
					}
				}
				return captureOne(input, observedPath);
			},
			signal,
		);
		for (const { items } of captured) {
			for (const item of items) add(item);
		}
		return { dependencies: [...dependencies.values()], taints: [...taints].sort() };
	});
}
function actorReplayProducer(producer: ProcessProducerProof, deniedPaths: readonly string[]) {
	if (
		producer.observer.provider !== "execution_domain" ||
		producer.observer.fingerprint !== OBSERVER_FINGERPRINT
	)
		return false;
	const confinement = producer.execution.authority === "actor" ? undefined : producer.execution.confinement;
	return (
		!confinement ||
		(confinement.provider === "sandlock" &&
			[POLICY_ID, LEAF_POLICY_ID].some(
				(policy) => confinement.fingerprint === digestObject({ policy, deniedPaths }),
			))
	);
}
function exitOutcome(outcome: SpawnOutcome): ExitOutcome {
	if (!outcome.signal) return { kind: "code", code: outcome.code ?? 125 };
	return {
		kind: "signal",
		signal: os.constants.signals[outcome.signal] ?? 9,
		coreDumped: false,
	};
}
function assertInvocationMatches(invocation: ToolProcessInvocation, request: ProcessExecutionRequest) {
	const channel = controlledSubcomputeChannel(request.environment);
	const matches = {
		command: request.command === invocation.command,
		cwd: path.resolve(request.cwd) === path.resolve(invocation.cwd),
		timeout: request.timeout === invocation.timeout,
		environment: stableEqual(
			projectProcessEnvironment(definedProcessEnvironment(request.environment)),
			projectProcessEnvironment({ ...invocation.environment, ...channel?.environment(invocation.environment) }),
		),
	};
	for (const [field, valid] of Object.entries(matches))
		if (!valid) throw new Error(`process ${field} differs from the action execution context`);
}
export async function validateTransferredProcessEvidence(
	evidence: DynamicDependencyCertificate | undefined,
	incompleteReasons: Iterable<string> = [],
	readView?: FilesystemReadView,
	signal?: AbortSignal,
): Promise<ResourceValidation> {
	if (!evidence) {
		return {
			status: "indeterminate",
			cause: cause("freshness", "process_evidence_missing"),
			metrics: zeroValidationMetrics(),
		};
	}
	const blockingTaints = evidence.taints.filter((taint) => !acceptedReplayTaints().includes(taint));
	const validation = await validateDynamicDependencyCertificate(
		{ ...evidence, taints: blockingTaints },
		{ maxFileBytes: speculativeConfig().filesystem.maxLogicalBytes, readView, signal, failFast: true },
	);
	const metrics = {
		bytesRead: validation.bytesRead,
		filesRead: validation.filesRead,
		mode: "exact" as const,
	};
	if (validation.status === "valid") return { status: "valid", metrics };
	if (validation.status === "stale")
		return {
			status: "stale",
			cause: {
				stage: "freshness",
				code: "process_dependency_changed",
				detail: validation.changed.join(","),
			},
			metrics,
		};
	return {
		status: "indeterminate",
		cause: {
			stage: "freshness",
			code: "process_provenance_indeterminate",
			detail: [validation.reason, ...incompleteReasons].join(","),
		},
		metrics,
	};
}

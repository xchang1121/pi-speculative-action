import { AsyncLocalStorage } from "node:async_hooks";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { on, once } from "node:events";
import type { BigIntStats } from "node:fs";
import { closeSync, constants as fsConstants, openSync, lstatSync, readdirSync, readFileSync, readlinkSync, realpathSync, statSync } from "node:fs";
import {
	chmod,
	copyFile,
	lstat,
	mkdir,
	mkdtemp,
	open,
	readdir,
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
	WorldReuseMetrics,
} from "./execution-world.ts";
import {
	EffectCommitFailure,
	ExecutionRetired,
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
	FILESYSTEM_OBSERVATION_FIELDS,
	type FilesystemObservationEvidence,
	type FilesystemObservationField,
	fileIdentity,
	filesystemMetadataDigest,
	mountTopologyChanged,
	filesystemObservationDigest,
	mountInfoEntries,
	decodeMountInfoPath,
	FilesystemReadView,
	hashExecutableFile,
	mapFilesystem,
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
	bindExecutionDomainProof,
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
	directoryState,
	hostRootResolver,
	imageInterpreter,
	loadOutputEvents,
	mergeDynamicDependency,
	replayChanges,
	replayFilesystemEffects,
	sensitivePaths,
	type BufferedOutput,
} from "./linux-process-effects.ts";
import type {
	ProcessExecutionRequest,
	ProcessExecutor,
	ProcessRouteSnapshot,
} from "./linux-process-world.ts";
import { definedProcessEnvironment } from "./linux-process-world.ts";
import type { FilesystemPathIndex, Sha256Digest } from "./primitives.ts";
import {
	BoundedRecencyMap,
	containsAnyFilesystemPath,
	createEventLoopSlice,
	estimateStructuredBytes,
	filesystemPathIndex,
	ignoreMissing,
	digestObject,
	errorMessage,
	hasErrorCode,
	isMissing as missing,
	isNormalizedAbsolutePosix,
	containsFilesystemPath as pathContains,
	relativeFilesystemPath,
	sha256Digest,
	slash,
	speculativeTempDir,
	isForegroundPriority,
	runDetachedBackground,
	stableEqual,
	waitForForegroundDrain,
	waitForForegroundIdle,
	withForegroundPriority,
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
	forkedProcessScheduling,
	hasDistinctObservedStderr,
	hasObservedOutputStreams,
	processLaunchOptions,
	routedProcessIdentity,
	silentStderrContextKey,
	validProcessContext,
} from "./process-context.mjs";
import type {
	ProcessExecutionBinding,
	ProcessHandoff,
	ProcessReusePlan,
	SharedValidationCache,
	ValidatedPathProof,
} from "./process-reuse.ts";
import {
	captureAbsenceDependency,
	captureDirectoryDependency,
	captureMetadataDependency,
	createSharedValidationCache,
	describeStaleDependency,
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
	DependencyContinuityStrength,
	DependencyRole,
	DynamicDependency,
	DynamicDependencyCertificate,
	ExecPrototype,
	ExitOutcome,
	OrderedEffectEvent,
	ProcessProducerProof,
	ProcessProvenanceCertificate,
	ProcessCertificateInput,
	ProvenanceTaint,
	WorkspaceEffectState,
} from "./provenance-certificate.ts";
import {
	byteStreamPrototype,
	certificateReplayable,
	createExecPrototype,
	dynamicDependencyIdentity,
	processCommandKey,
	processWeakKey,
	referencedArtifacts,
	sealProcessCertificate,
	silentStderrPrototype,
} from "./provenance-certificate.ts";
import type { ProvenanceStoreOptions, VerifiedArtifactClosure } from "./reuse-store.ts";
import { ArtifactReadView, ProvenanceCertificateStore } from "./reuse-store.ts";
import { withPriorityIO } from "./resource-version.ts";
import { LeaseScope, RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import { ContentChunkPool } from "./content-chunks.ts";
import { cause, zeroValidationMetrics, type ResourceValidation } from "./settlement.ts";
import type {
	ExecutionObservation,
	ExecutionSubtreeSelection,
	TracedWrite,
	TraceTail,
	WorkspaceWriteRecord,
} from "./execution-observer.ts";
import {
	executionRecords,
	findEphemeralSubtreeWrites,
	installedImageStart,
	isSelfRelatimeAdvance,
	mergeObservedResolution,
	observeExecution,
	selectExecutionSubtree,
	watchExecutionInputs,
	traceTail,
	UTSNAME_BYTES,
	workspaceOperand,
	workspaceWriteRecordKey,
	writesWithin,
} from "./execution-observer.ts";
import type { TimelineDependency } from "./task-timing.ts";
import { TimelineInterval } from "./task-timing.ts";
import type {
	SandboxWorkspaceChange,
	SandboxWorkspaceContext,
	WorkspaceObservedAccess,
	WorkspaceResolvedTarget,
	WorkspaceStructureEntry,
	WorkspaceRegularDelta,
	WorkspaceTransactionCapture,
	WorkspaceTransactionDelta,
	WorkspaceTransactionDiff,
	WorkspaceTransactionOwnership,
	WorkspaceVersionView,
} from "./workspace-sandbox.ts";
import {
	fdMountId,
	diffWorkspaceStructures,
	workspaceStructureSnapshot,
	captureWorkspaceStructureEntry,
	ExecutionPathProjection,
	PosixPathCursor,
	projectFileMutation,
	removeOwnedTree,
	sandboxWorkspaceChanges,
	snapshotDependency,
	WorkspaceSandboxService,
	WorkspaceStructureCapture,
} from "./workspace-sandbox.ts";

export { imageInterpreter };
// Certificates are meaningful only under the implementation that collected and authorized their proof.
const OBSERVER_FINGERPRINT = digestObject(
	[
		"linux-process-backend",
		"linux-process-effects",
		"linux-held-exec",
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
const POLICY_ID = "kernel-mount-ns-landlock-ebpf-projection";
const LEAF_POLICY_ID = "kernel-mount-ns-leaf-landlock-ebpf-projection";
const ACTOR_PRODUCER: ProcessProducerProof = {
	observer: { provider: "execution_domain", fingerprint: OBSERVER_FINGERPRINT },
	execution: { authority: "actor" },
};

interface NamespaceSpecInput {
	readonly sourceRoot: string;
	readonly sandboxRoot: string;
	readonly gitDirectory?: string;
	readonly metadataImage?: string;
	readonly privateUpper: string;
	readonly privateWork: string;
	readonly tmpStage: string;
	readonly homeDir?: string;
	readonly maxProcesses: number;
	readonly sockets: readonly string[];
	readonly deniedPaths: readonly string[];
	readonly cwd: string;
	readonly mounts?: SessionMountLayer[];
}

async function writeNamespaceSpecFile(specPath: string, spec: NamespaceSpecInput): Promise<void> {
	const encodeStrings = (items: readonly string[]) => Buffer.from(items.map((item) => `${item}\0`).join(""), "utf8");
	const payload = encodeStrings([
		spec.sourceRoot,
		spec.sandboxRoot,
		spec.gitDirectory ?? "",
		spec.metadataImage ?? "",
		spec.privateUpper,
		spec.privateWork,
		spec.tmpStage,
		spec.homeDir ?? "",
		String(spec.maxProcesses),
		String(spec.sockets.length),
		...spec.sockets,
		String(spec.deniedPaths.length),
		...spec.deniedPaths,
	]);
	// The staged overlays already have dedicated upper directories. The rest
	// of the writable mounts share one private tree, with the same logical names.
	const roots = [...(spec.homeDir ? [spec.homeDir] : []), "/tmp", "/var/tmp"];
	if (spec.mounts) {
		for (const mountPath of roots) {
			if (!resolveSessionMount(spec.mounts, mountPath))
				spec.mounts.push({ kind: "tree", mountPath, upperDir: path.join(spec.privateUpper, mountPath) });
		}
	}
	const writables = new Set([spec.sourceRoot, ...roots, ...speculativeConfig().processReuse.stableDevices, ...spec.sockets]);
	const tail = encodeStrings([spec.cwd, String(writables.size), ...writables]);
	const header = Buffer.allocUnsafe(4);
	header.writeUInt32LE(payload.length, 0);
	await writeFile(specPath, Buffer.concat([header, payload, tail]), { mode: 0o600 });
}

interface LivePrivateOverlay {
	readonly kind: "private";
	readonly mountPath: string;
	readonly upperDir: string;
	readonly structure: WorkspaceStructureCapture;
	initialUpperStat?: BigIntStats;
}
function sameDirRootMetadata(left: BigIntStats, right: BigIntStats): boolean {
	return (
		left.dev === right.dev &&
		left.ino === right.ino &&
		left.mode === right.mode &&
		left.nlink === right.nlink &&
		left.uid === right.uid &&
		left.gid === right.gid &&
		left.size === right.size &&
		left.mtimeNs === right.mtimeNs &&
		left.ctimeNs === right.ctimeNs
	);
}

type SessionMountLayer =
	| { readonly kind: "workspace"; readonly mountPath: string }
	| { readonly kind: "tree"; readonly mountPath: string; readonly upperDir: string }
	| LivePrivateOverlay;

function resolveSessionMount(
	mounts: readonly SessionMountLayer[] | undefined,
	target: string,
): SessionMountLayer | undefined {
	if (!mounts?.length) return undefined;
	for (const layer of mounts) {
		if (pathContains(layer.mountPath, target)) return layer;
	}
	return undefined;
}

function resolvePrivateOverlay(
	mounts: readonly SessionMountLayer[] | undefined,
	target: string,
): { readonly overlay: LivePrivateOverlay; readonly relative: string } | undefined {
	const layer = resolveSessionMount(mounts, target);
	if (!layer || layer.kind !== "private" || target === layer.mountPath) return undefined;
	return { overlay: layer, relative: slash(path.posix.relative(layer.mountPath, target)) };
}

function resolveUserHomeDir(environment: Readonly<Record<string, string>>): string | undefined {
	const candidate = environment.HOME || os.homedir();
	if (!candidate || !path.isAbsolute(candidate)) return undefined;
	try {
		const resolved = realpathSync(candidate);
		const info = lstatSync(resolved, { bigint: true });
		const uid = process.getuid?.();
		if (info.isDirectory() && (uid === undefined || Number(info.uid) === uid)) return resolved;
	} catch {
		return undefined;
	}
	return undefined;
}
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
	readonly heldExecBinary?: string;
}
export type LinuxProcessReuseMetrics = WorldReuseMetrics;
type CountedReuseMetric = Exclude<keyof WorldReuseMetrics, "lastError">;
type MutableLinuxProcessReuseMetrics = {
	-readonly [Key in CountedReuseMetric]: number;
} & {
	lastError?: string;
};
export interface ProcessDelivery {
	readonly computationDependencies: () => readonly TimelineDependency[];
	/** Captured exec units in dispatcher arrival order, still speculative until the enclosing branch is adopted. */
	readonly executionBindings: () => readonly ProcessExecutionBinding[];
	readonly ownership: ProcessHandoffOwnership;
	readonly metrics: () => LinuxProcessReuseMetrics;
	/** True once the session already recorded an irrecoverable whole-branch provenance failure. */
	readonly unadoptable?: () => boolean;
	/** Approximate in-memory size of retained top-level admission evidence for cache-budget accounting. */
	readonly evidenceBytes?: () => number;
	/** Revalidate every observed input immediately before Actor adoption. */
	readonly validate: () => Promise<ResourceValidation>;
	/** Continuity check against the already-sealed admission proof inside commit locks; returns a failure reason when broken. */
	readonly verifyContinuity?: () => string | undefined;
	/** Release retained session evidence after its ownership is no longer needed. */
	readonly dispose?: () => Promise<void>;
}
export interface LinuxProcessSession extends ProcessDelivery {
	readonly executor: ProcessExecutor;
	/** Execute one retained exec unit in this fresh sandbox; its output is not the enclosing tool's result. */
	readonly executeBinding: (binding: ProcessExecutionBinding) => Promise<{
		readonly output: readonly BufferedOutput[];
		readonly exit: ExitOutcome;
	}>;
	/** Seal the session's owned workspace interval before validation. */
	readonly seal: (changes?: readonly SandboxWorkspaceChange[]) => Promise<readonly SandboxWorkspaceChange[]>;
	readonly close: () => Promise<void>;
}
type ReadyBackend = Awaited<ReturnType<LinuxProcessReuseBackend["probe"]>>;
interface ProcessArguments extends Omit<ProcessLaunchOptions, "outputRoute"> {
	readonly outputRoute?: ProcessLaunchOptions["outputRoute"];
	readonly domainContext?: ProcessExecutionContext;
	readonly argv0: string;
	readonly args: readonly string[];
	readonly cwd: string;
	readonly environment: Readonly<Record<string, string>>;
	readonly invocation?: readonly [path: string, comm: string];
	readonly imageSource?: string;
	readonly streams?: true; // inherited pipes the launcher holds and settles
}
function boundEnvironment(environment: ProcessArguments["environment"]) {
	const channel = controlledSubcomputeChannel(environment);
	if (!channel) return { environment };
	const { PI_SUBCOMPUTE_SOCKET: _socket, PI_SUBCOMPUTE_CONTEXT: _token, ...variables } = environment;
	return { environment: variables, stepIdentity: channel.identity };
}
type BoundProcessInvocation = ProcessArguments & {
	readonly outputRoute: ProcessLaunchOptions["outputRoute"];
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
	trace?: WriterTraceState;
	readonly pid?: number;
	pids?: readonly number[];
	closedPids?: readonly number[];
	written?: readonly string[];
	workspaceWrites?: readonly WorkspaceWriteRecord[];
	external?: readonly string[];
	descendants?: readonly SessionWriter[];
	observed?: ReadonlyMap<string, WorkspaceObservedAccess>;
	evidence?: DynamicDependencyCertificate;
	evidenceOrigins?: ReadonlyMap<string, string>;
	observation?: ExecutionObservation;
	ownershipReady?: Promise<void>;
}
function mergeObservedAccess(
	target: Map<string, WorkspaceObservedAccess>,
	name: string,
	update: WorkspaceObservedAccess,
): void {
	const prev = target.get(name);
	if (!prev) return void target.set(name, update);
	const access = { ...prev, ...update };
	for (const field of ["followAt", "noFollowAt", "dirFollowAt", "dirNoFollowAt"] as const) {
		const first = prev[field], next = update[field];
		if (first !== undefined && next !== undefined) access[field] = Math.max(first, next);
	}
	for (const field of ["followResolution", "noFollowResolution"] as const) {
		const resolution = mergeObservedResolution(prev[field], update[field]);
		if (resolution) access[field] = resolution;
	}
	target.set(name, access);
}
async function readWriterTrace(
	writer: SessionWriter,
): Promise<{ readonly writes: readonly TracedWrite[]; readonly unsafe?: boolean }> {
	const state = writer.trace!;
	if (state.kind === "settled") return state;
	try {
		return await state.tail.read();
	} catch (error) {
		if (writer.trace?.kind === "settled") return writer.trace;
		throw error;
	}
}
interface DomainExecution {
	readonly channel?: ReturnType<typeof controlledSubcomputeChannel>;
	readonly pid: number;
	readonly ancestors: readonly number[];
	readonly rootTrace: TraceTail;
	readonly execution: { readonly pid: number; readonly start: number };
	readonly endpoints: readonly [string, string];
	readonly scheduling: ProcessSchedulingContext;
	readonly resume: () => Promise<HeldExecClock | undefined>;
}
interface LiveAdoptabilityResult {
	readonly reason: string;
	readonly transient?: boolean;
}
type CommittedReplayedMeta = {
	readonly pid: number;
	readonly ancestors?: readonly number[];
};
function registerSessionWriter(session: ActiveSession, writer: SessionWriter): void {
	session.writers.add(writer);
	session.ownWriters.push(writer);
	if (writer.pid !== undefined) {
		let list = session.writersByPid.get(writer.pid);
		if (!list) session.writersByPid.set(writer.pid, (list = []));
		list.push(writer);
	}
}
function resolveGitExternalRoot(sourceRoot: string): string | undefined {
	const candidate = path.join(sourceRoot, ".git");
	try {
		return lstatSync(candidate).isDirectory() ? candidate : undefined;
	} catch {
		return undefined;
	}
}
function isPrivateOverlayDirty(
	session: Pick<ActiveSession, "mounts">,
	logicalPath: string,
): boolean {
	const matched = resolveSessionMount(session.mounts, logicalPath);
	if (!matched || matched.kind === "workspace") return false;
	const rel = relativeFilesystemPath(matched.mountPath, logicalPath);
	if (rel === undefined) return false;
	if (rel === "") {
		try {
			return readdirSync(matched.upperDir).length > 0;
		} catch {
			return true;
		}
	}
	let cursor = matched.upperDir;
	const segments = rel.split("/");
	for (let i = 0; i < segments.length; i++) {
		cursor = path.join(cursor, segments[i]!);
		try {
			const st = lstatSync(cursor, { bigint: true });
			if (i === segments.length - 1 || !st.isDirectory()) return true;
		} catch (error) {
			return !missing(error);
		}
	}
	return false;
}
function hasExcludedSegment(relativePath: string, excludes: readonly string[]): boolean {
	return firstExcludedPrefix(relativePath, excludes) !== undefined;
}
function firstExcludedPrefix(relativePath: string, excludes: readonly string[]): string | undefined {
	if (!relativePath || !excludes.length) return undefined;
	const segments = relativePath.split("/");
	const index = segments.findIndex((segment) => excludes.includes(segment));
	return index >= 0 ? segments.slice(0, index + 1).join("/") : undefined;
}
function isExactEnoent(target: string): boolean {
	try {
		lstatSync(target);
		return false;
	} catch (error) {
		return (error as NodeJS.ErrnoException | undefined)?.code === "ENOENT";
	}
}
function resolveWorkspaceMountView(
	session: Pick<ActiveSession, "sourceRoot" | "gitDirectory" | "projection" | "workspace">,
	logicalPath: string,
):
	| { readonly kind: "host"; readonly path: string }
	| { readonly kind: "workspace"; readonly path: string }
	| { readonly kind: "excluded_absent"; readonly hostPrefix: string }
	| { readonly kind: "opaque" } {
	if (session.gitDirectory && pathContains(session.gitDirectory, logicalPath))
		return { kind: "host", path: logicalPath };
	const physical = session.projection.toPhysical(logicalPath);
	if (!physical || !session.projection.isWorkspacePhysical(physical))
		return { kind: "host", path: physical ?? logicalPath };
	const rel = relativeFilesystemPath(session.workspace.sandboxRoot, physical);
	const excludedPrefix = rel ? firstExcludedPrefix(rel, session.workspace.observationExcludes) : undefined;
	if (!excludedPrefix) return { kind: "workspace", path: physical };
	const hostPrefix = path.posix.join(session.sourceRoot, excludedPrefix);
	const sandboxPrefix = path.posix.join(session.workspace.sandboxRoot, excludedPrefix);
	return isExactEnoent(hostPrefix) && isExactEnoent(sandboxPrefix)
		? { kind: "excluded_absent", hostPrefix }
		: { kind: "opaque" };
}
function relativeUnderNormalizedRoot(root: string, prefix: string, rawPath: string): string | undefined {
	if (rawPath === root) return "";
	if (
		rawPath.startsWith(prefix) &&
		rawPath.charCodeAt(rawPath.length - 1) !== 47 &&
		rawPath.indexOf("//") === -1 &&
		rawPath.indexOf("/.") === -1
	)
		return rawPath.slice(prefix.length);
	const resolved = path.posix.resolve(rawPath);
	if (resolved === root) return "";
	return resolved.startsWith(prefix) ? resolved.slice(prefix.length) : undefined;
}
const workspaceWriters = new WeakMap<SandboxWorkspaceContext["transactions"], Set<SessionWriter>>();
type SessionAdmissionState =
	| { readonly kind: "unverified" }
	| {
			readonly kind: "verified";
			readonly proof: ReturnType<typeof executionDomainProof>;
			readonly valid: () => boolean;
	  }
	| { readonly kind: "disposed" };
interface PreparedProcess {
	readonly computation: ProcessComputation;
	readonly reservation: { kind: "work"; readonly key: Sha256Digest; readonly work: ProcessHandoff; readonly joined: boolean };
}
interface ProcessComputationInput extends Omit<ExecutionResourceContext, "inputs" | "onInputSource"> {
	readonly adoptable?: boolean;
	readonly sourceRoot: string;
	readonly invocation: ToolProcessInvocation | ProcessExecutionBinding;
	readonly scope?: ExecutionScope;
	readonly signal?: AbortSignal;
}
interface ProcessSessionInput extends ProcessComputationInput {
	readonly inputs?: ResourceObjectInputs;
	readonly takeInputs?: () => ResourceObjectInputs | undefined;
	readonly workspace: SandboxWorkspaceContext;
	readonly onStaleMetadata?: (target: string) => void;
}
// The reservation, admission and demand belong to a computation, even if it never needs a process tree.
function processComputation(input: ProcessComputationInput, publication: AbortSignal) {
	const notify = input.onConsumerRefs;
	const onConsumerRefsHandler = (count: number, waiting: number, boosted: number) => {
		if (waiting > 0) session.demand?.abort();
		else if (session.demand?.signal.aborted) session.demand = new AbortController();
		const priority = boosted > 0;
		if (session.domainBoosted !== priority) {
			session.domainBoosted = priority;
			session.setPriority?.(priority);
		}
		notify?.(count);
	};
	const session = {
		sourceRoot: path.resolve(input.sourceRoot),
		sourceMounts: readFileSync("/proc/self/mountinfo", "utf8"),
		publication,
		ownership: new ProcessHandoffOwnership(input.onOperationAdopted, input.acceptOperationScope, undefined, onConsumerRefsHandler),
		onConsumerRefsHandler: onConsumerRefsHandler as typeof onConsumerRefsHandler | undefined,
		release: undefined as (() => Promise<void>) | undefined,
		setPriority: undefined as ((priority: boolean) => void) | undefined,
		adoptable: input.adoptable !== false,
		scope: snapshotExecutionScope(input.scope),
		executionBindings: new Map<number, ProcessExecutionBinding>(),
		computations: [] as TimelineDependency[],
		incompleteReasons: new Set<string>(),
		onUnadoptable: input.onUnadoptable,
		demand: new AbortController() as AbortController | undefined,
		domainBoosted: false,
		metrics: emptyWorldReuseMetrics() as MutableLinuxProcessReuseMetrics,
		admission: { kind: "unverified" } as SessionAdmissionState,
		topLevelEvidence: undefined as DynamicDependencyCertificate | undefined,
		dependencyOrigins: undefined as ReadonlyMap<string, string> | undefined,
		hostReads: undefined as Promise<FilesystemReadView> | undefined,
		replayedCommands: new Set<string>(),
		invalidateReplayedCommand: undefined as ((reason: string) => void) | undefined,
	};
	return session;
}
type ProcessComputation = ReturnType<typeof processComputation>;
function mountsChanged(session: ProcessComputation) {
	const paths: string[] = [];
	for (const dep of session.topLevelEvidence?.dependencies ?? []) {
		if (!("path" in dep)) continue;
		paths.push(dep.path);
		if (dep.kind === "file") for (const alias of dep.aliases ?? []) paths.push(alias);
		if (dep.kind === "symlink") paths.push(path.resolve(path.dirname(dep.path), dep.target));
	}
	const currentMounts = readFileSync("/proc/self/mountinfo", "utf8");
	return mountTopologyChanged(session.sourceMounts, currentMounts, [session.sourceRoot], true) ||
		mountTopologyChanged(session.sourceMounts, currentMounts, paths);
}
type ActiveSession = Awaited<ReturnType<LinuxProcessReuseBackend["allocateSession"]>>["session"];
/** Preimages and final effects use the same mount-relative versions, even after process exit. */
async function capturePrivateState(session: ActiveSession, targets?: ReadonlySet<string>) {
	const { mounts } = session;
	const startedAt = Date.now();
	const overlays = new Set<LivePrivateOverlay>();
	if (targets) {
		for (const target of targets) {
			const live = resolvePrivateOverlay(mounts, target);
			if (live) overlays.add(live.overlay);
		}
	} else {
		for (const layer of mounts) if (layer.kind === "private") overlays.add(layer);
	}
	const versions = await session.privateStructure.captureVersions();
	const overlayVersions = new Map(await Promise.all(
		[...overlays].map(async (overlay) => [overlay, await overlay.structure.captureVersions()] as const),
	));
	return { startedAt, mounts, versions, overlayVersions };
}
type PrivateView = Awaited<ReturnType<typeof capturePrivateState>>;
const isOverlayWhiteout = (entry: { readonly captured: { readonly info: BigIntStats } } | undefined) =>
	Boolean(entry?.captured.info.isCharacterDevice() && entry.captured.info.rdev === 0n);
const privateSource = (before: PrivateView | undefined, target: string) => {
	const live = resolvePrivateOverlay(before?.mounts, target);
	if (live) return { captured: before!.overlayVersions.get(live.overlay), relative: live.relative };
	return { captured: before?.versions, relative: target.slice(1) };
};
const privateEntry = (before: PrivateView | undefined, target: string) => {
	const { captured, relative } = privateSource(before, target);
	const entry = captured?.entries.get(relative);
	return isOverlayWhiteout(entry) ? undefined : entry;
};
const privateFile = (before: PrivateView | undefined, target: string) => {
	const { captured, relative } = privateSource(before, target);
	return captured?.snapshot.complete ? captured.files.get(relative) : undefined;
};
const privateDeleted = (before: PrivateView | undefined, target: string) => {
	if (!before) return false;
	const { captured, relative } = privateSource(before, target);
	for (let key = relative; key && key !== "."; key = path.dirname(key)) {
		const entry = captured?.entries.get(key);
		if (entry) return isOverlayWhiteout(entry);
	}
	return false;
};
interface SpawnOutcome {
	readonly code: number | null;
	readonly signal: NodeJS.Signals | null;
	readonly output: readonly BufferedOutput[];
	readonly captureComplete?: boolean;
}
/** The bootstrap images and first entry belong to one launch, even in a multi-call session. */
function launchImages(executable: string, bootstrap: readonly string[], entered?: () => void) {
	const resolved = (target: string) => {
		try { return realpathSync(target); } catch { return target; }
	};
	const helpers = new Set(bootstrap.map(resolved));
	let pending = true;
	return {
		pid: undefined as number | undefined,
		executable: resolved(executable),
		skip(pid: number, image?: string) {
			this.pid ??= pid;
			if (!pending || pid !== this.pid) return false;
			try { image ??= readlinkSync(`/proc/${pid}/exe`); } catch { return false; }
			if (helpers.has(image)) return true;
			if (image !== this.executable) return false;
			pending = false;
			entered?.();
			return true;
		},
	};
}
/** Bind the entire mutation, including aliases, to the consumer's owned mount before granting an effect. */
function replayDestinations(
	session: ActiveSession,
	pid: number,
	journal: readonly OrderedEffectEvent[],
	lease: DisposableStack,
) {
	const { mounts } = session;
	const targets = new Map<string, ExecutionPathProjection>();
	const routes = new Map<SessionMountLayer, { projection: ExecutionPathProjection; nested: ReturnType<typeof mountInfoEntries> }>();
	const root = lease.adopt(openSync(`/proc/${pid}/root`, fsConstants.O_DIRECTORY), closeSync);
	const table = mountInfoEntries(readFileSync(`/proc/${pid}/mountinfo`, "utf8"));
	for (const event of journal) {
		if (event.kind !== "workspace") continue;
		const layer = resolveSessionMount(mounts, event.path);
		if (!layer) return;
		const names = [event.path, ...(event.aliases ?? []), ...(event.afterAliases ?? [])];
		if (event.object) names.push(event.object.path);
		if (names.some((name) => name === layer.mountPath || resolveSessionMount(mounts, name) !== layer)) return;
		if (layer.kind === "workspace") continue;
		let route = routes.get(layer);
		if (!route) {
			const workspaceRoot = path.join(`/proc/self/fd/${root}`, layer.mountPath);
			const fd = openSync(workspaceRoot, fsConstants.O_DIRECTORY | fsConstants.O_NOFOLLOW);
			try {
				const id = fdMountId(fd);
				const record = id && table.find((row) => row.id === String(id));
				if (!record || record.point !== layer.mountPath || record.type !== "overlay" ||
					!record.options?.split(",").some((arg) => decodeMountInfoPath(arg) === `upperdir=${layer.upperDir}`)) return;
			} finally {
				closeSync(fd);
			}
			const nested = table.filter(({ point }) => point !== layer.mountPath && pathContains(layer.mountPath, point));
			route = { projection: new ExecutionPathProjection({ sourceRoot: layer.mountPath, workspaceRoot }), nested };
			routes.set(layer, route);
		}
		if (route.nested.some(({ point }) => names.some((name) => pathContains(point, name) || pathContains(name, point)))) return;
		targets.set(event.path, route.projection);
	}
	return targets;
}
function snapshotPrivateRoots(mounts: readonly SessionMountLayer[]) {
	for (const layer of mounts) {
		if (layer.kind !== "private") continue;
		try {
			layer.initialUpperStat = lstatSync(layer.upperDir, { bigint: true });
		} catch {}
	}
}
type ReadyProcessPlan = Exclude<ProcessReusePlan, { kind: "miss" }> & {
	readonly validate: () => boolean;
	proof?: ReturnType<typeof executionDomainProof>;
};
interface ProcessConsumer {
	readonly projection: ExecutionPathProjection;
	readonly scope?: ExecutionScope;
	readonly signal?: AbortSignal;
	readonly session?: ActiveSession;
	readonly computation?: ProcessComputation;
	readonly parentProof?: ReturnType<typeof executionDomainProof>;
	readonly validationCache?: SharedValidationCache;
	readonly delivery: "ready" | { boostedWait: () => boolean; onRetryAfterDelivery?: () => void };
	readonly producer?: Pick<ProcessHandoff, "ownership" | "advance">;
}
interface ObservedImage {
	readonly pid: number;
	readonly image: Awaited<ReturnType<typeof inspectHeldExecProcess>>;
	readonly installed: { dev: bigint; ino: bigint };
	readonly executablePath: string;
	readonly commandKey: string;
	readonly current: () => ExecPrototype | undefined;
	readonly resolve: () => Promise<ExecPrototype | undefined>;
}
type ActorImageRecorder = (image: ObservedImage) => ((clock?: HeldExecClock, learned?: ExecPrototype) => ProcessReservation | undefined) | undefined;
interface ObservedProcessResult {
	readonly prototype: ExecPrototype;
	readonly observation: ExecutionObservation;
	readonly exit: ExitOutcome;
	readonly observedProcessMs: number;
}
interface ProcessReservation {
	readonly aliasKey?: Sha256Digest;
	readonly weakKey: Sha256Digest;
	readonly work: ProcessHandoff;
	readonly commandKey: string;
	readonly onStage?: (stage: string) => void;
}
interface ReservedProcess extends ObservedProcessResult, ProcessReservation {
	readonly output: readonly { readonly fd: 1 | 2; readonly data: Buffer }[];
}
type IntervalEffectsProof =
	| { readonly kind: "proven"; readonly workspace: WorkspaceTransactionDiff; readonly external: Awaited<ReturnType<typeof privateCommits>> }
	| { readonly kind: "empty" }
	| { readonly kind: "unproven"; readonly reason: string };
interface ProcessPublication {
	readonly input: ProcessCertificateInput;
	readonly whole: boolean;
	readonly effects: Exclude<IntervalEffectsProof, { kind: "unproven" }>;
	readonly output: readonly BufferedOutput[];
	readonly computation: TimelineInterval | ((observedAt: number) => TimelineInterval);
	readonly controlledSocket?: ReturnType<typeof controlledSubcomputeChannel>;
	readonly validate?: () => boolean;
	readonly reservation?: ProcessReservation;
	readonly task?: ProcessComputation;
	readonly scope?: ExecutionScope;
	readonly signal: AbortSignal;
}
/** The live registry and history must query the same projections, including after a wake. */
function processLookupKeys(prototype: ExecPrototype) {
	const weakKey = processWeakKey(prototype);
	const bytes = byteStreamPrototype(prototype);
	const silent = silentStderrPrototype(prototype);
	const aliasKey = bytes && processWeakKey(bytes);
	const silentStderrKey = silent && processWeakKey(silent);
	const weakKeys = [weakKey];
	if (aliasKey) weakKeys.push(aliasKey);
	if (silentStderrKey) weakKeys.push(silentStderrKey);
	const { executablePath, argvDigest } = prototype;
	return { weakKey, aliasKey, silentStderrKey, weakKeys, executablePath, commandKey: processCommandKey(executablePath, argvDigest) };
}
interface ObservedProcessLineage {
	readonly pid: number;
	readonly ancestors: readonly number[];
	readonly exitOrder: number;
}
function readProcessAncestors(pid: number): readonly number[] {
	const ancestors: number[] = [];
	const seen = new Set<number>([pid]);
	let current = pid;
	const maxDepth = speculativeConfig().nativeBuild.domainParentDepth;
	for (let depth = 0; depth < maxDepth; depth++) {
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
interface ObservedBinding {
	readonly binding: ProcessExecutionBinding;
	readonly lineage?: ObservedProcessLineage;
}
function retainBinding(
	observation: NativeObservation,
	order: number,
	binding: ProcessExecutionBinding,
	lineage: Omit<ObservedProcessLineage, "exitOrder"> | undefined,
	limit: number,
	learnedKey?: string,
): void {
	const { bindings, learned } = observation;
	if (learnedKey !== undefined) {
		limit = Math.min(limit, speculativeConfig().processReuse.learnedLaunches);
		const victim = learned.has(learnedKey) ? learnedKey : bindings.size >= limit ? learned.keys().next().value : undefined;
		if (victim !== undefined) {
			bindings.delete(learned.get(victim)!);
			learned.delete(victim);
		}
	}
	if (bindings.size >= limit) return;
	bindings.set(order, { binding, ...(lineage && { lineage: { ...lineage, exitOrder: observation.ordering } }) });
	if (learnedKey !== undefined) learned.set(learnedKey, order);
}
/** Drop learned child launches whose enclosing ancestor process is already retained in the same native observation. */
function dominantBindings(bindings: ReadonlyMap<number, ObservedBinding>): readonly ProcessExecutionBinding[] {
	const activeByPid = new Map<number, Array<{ readonly startOrder: number; readonly exitOrder: number }>>();
	for (const [order, { lineage: info }] of bindings) {
		if (!info) continue;
		const spans = activeByPid.get(info.pid) ?? [];
		spans.push({ startOrder: order, exitOrder: info.exitOrder });
		activeByPid.set(info.pid, spans);
	}
	const filtered = new Map<number, ProcessExecutionBinding>();
	for (const [order, { binding, lineage: info }] of bindings) {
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
interface NativeObservation extends Pick<ExecutionResourceContext, "inputs" | "acceptOperationScope"> {
	readonly scope?: ExecutionScope;
	ordering: number;
	closed: boolean;
	readonly learn: boolean;
	discovered: number;
	readonly reuseEnabled: boolean;
	readonly learned: Map<string, number>;
	readonly bindings: Map<number, ObservedBinding>;
	readonly computations: TimelineDependency[];
	readonly heldClock: ActorHeldClock;
	readonly metrics: MutableLinuxProcessReuseMetrics;
	syncIntercept?: () => void;
	effects?: Pick<WorkspaceSandboxService, "commitDelta">;
}
const OUTPUT_CAPTURE_INCOMPLETE_REASONS: ReadonlySet<string> = new Set([
	"output_bytes_unproven",
	"concurrent_output_order_unproven",
	"output_status_changed_outside_execution",
	"output_status_changed_during_execution",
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
		acceptOperationScope?: ExecutionResourceContext["acceptOperationScope"],
	): Promise<Value> {
		const observation: NativeObservation = {
			scope: snapshotExecutionScope(scope),
			ordering: 0,
			closed: false,
			learn,
			reuseEnabled,
			discovered: 0,
			learned: new Map(),
			inputs: reuseEnabled ? inputs : undefined,
			acceptOperationScope,
			bindings: new Map(),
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
					dominantBindings(observation.bindings),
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
	private readonly publications = new RuntimeLifecycleLane();
	private publicationDemand = new AbortController();
	private flushDemands = 0;
	private publicationController = new AbortController();
	private pendingCertificates?: ReturnType<LinuxProcessReuseBackend["certificateBuffer"]>;
	private readonly observedExitByInput: BoundedRecencyMap<string, string>;
	private readonly unstableCommands: BoundedRecencyMap<string, true>;
	private readonly replayedCommandConsumers = new Map<string, Set<ProcessComputation>>();
	private readonly counters: MutableLinuxProcessReuseMetrics = emptyWorldReuseMetrics();
	private readonly actorCounters: MutableLinuxProcessReuseMetrics = emptyWorldReuseMetrics();
	private readonly replayWorkspace: WorkspaceSandboxService;
	private disposal?: Promise<void>;
	private producers = 0;
	constructor(options: LinuxProcessBackendOptions) {
		this.configuration.bind(this);
		this.options = {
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
		this.observedExitByInput = new BoundedRecencyMap(speculativeConfig().storage.maxCertificates);
		this.unstableCommands = new BoundedRecencyMap(speculativeConfig().storage.maxCertificates);
		this.configureHandoffs();
		this.storage = this.configuration.bind({
			configure: ({ maxEntries, maxBytes }) => {
				this.store.configure({ maxCertificates: maxEntries, maxBytes });
				this.configureHandoffs();
			},
			maintain: async (operation) => {
				this.handoffs.clearCompleted();
				if (operation === "clear") {
					this.pendingCertificates = undefined;
					this.publicationController.abort();
					if (!this.disposal) this.publicationController = new AbortController();
					this.observedExitByInput.clear();
					this.unstableCommands.clear();
				}
				const result = await (operation === "gc" ? this.store.gc() : this.publications.serialize(() => this.store.clear()));
				this.syncHeldExecFilter();
				return {
					removedEntries: result.removedCertificates + result.removedInputVersions,
					removedArtifacts: result.removedArtifacts,
					removedBytes: result.removedBytes,
				};
			},
		});
	}
	private recordObservedStability(commandKey: string, certificate: ProcessProvenanceCertificate): boolean {
		if (this.unstableCommands.has(commandKey)) return false;
		const stabilityKey = sha256Digest(
			`${certificate.weakKey}\0${digestObject(certificate.dependencyCertificate)}`,
		);
		const exitKey =
			certificate.result.exit.kind === "code"
				? `code:${certificate.result.exit.code}`
				: `signal:${certificate.result.exit.signal}`;
		const previous = this.observedExitByInput.get(stabilityKey);
		if (previous === undefined) {
			this.observedExitByInput.set(stabilityKey, exitKey);
			return true;
		}
		if (previous !== exitKey) {
			this.unstableCommands.set(commandKey, true);
			this.handoffs.retireCommand(commandKey);
			const buffer = this.pendingCertificates;
			if (buffer) for (const group of buffer.groups) for (const [id, item] of group.entries) {
				if (item.commandKey === commandKey && group.entries.delete(id) && group !== buffer.group) buffer.count--;
			}
			const consumers = this.replayedCommandConsumers.get(commandKey);
			if (consumers) {
				this.replayedCommandConsumers.delete(commandKey);
				for (const consumer of consumers) {
					consumer.replayedCommands.delete(commandKey);
					consumer.invalidateReplayedCommand?.("replayed_command_unstable");
				}
			}
			this.syncHeldExecFilter();
			const { weakKeys } = processLookupKeys(certificate.prototype);
			void this.publications.track(
				this.store
					.deleteByWeakKeys(certificate.prototype.executablePath, weakKeys)
					.then(
						(removed) => {
							if (removed > 0 && !this.disposal) this.syncHeldExecFilter();
						},
						(error) => {
							this.setError(undefined, `unstable_revoke:${errorMessage(error)}`);
						},
					),
			);
			return false;
		}
		return true;
	}
	/** A single bounded write buffer spans producer lifetimes. The store consumes immutable groups in order. */
	private certificateBuffer() {
		const signal = this.publicationController.signal;
		const ready = Promise.withResolvers<void>();
		const open = () => ({
			entries: new Map<Sha256Digest, { commandKey: string; certificate: ProcessProvenanceCertificate; confirm?: () => void }>(),
			artifacts: new ArtifactReadView(this.store.artifacts, { maxStoredBytes: this.store.limits.maxBytes, maxOpenChunks: 0 }),
		});
		const group = open();
		const groups = new Set([group]);
		const buffer = { groups, group, open, bytes: 0, count: 0, release: ready.resolve };
		const flush = async () => {
			try {
				if (!this.flushDemands) await waitForCompletion(ready.promise, signal);
				await waitForForegroundIdle(signal, this.publicationDemand.signal).catch(() => undefined);
				if (this.pendingCertificates === buffer) this.pendingCertificates = undefined;
				const accepted = acceptedReplayTaints();
				for (const chunk of groups) {
					const { entries, artifacts } = chunk;
					if (signal.aborted) break;
					if (!entries.size) continue;
					await this.store.withPublication(() => this.store.artifacts.runWithCapture(artifacts, async () => {
						for (const [id, { certificate, commandKey }] of entries) {
							if (signal.aborted) break;
							if (this.unstableCommands.has(commandKey) || !(await this.planner.publishCompleted(certificate, accepted).catch(() => false)))
								entries.delete(id);
						}
					}));
					if (!signal.aborted && entries.size) {
						for (const { commandKey, confirm } of entries.values())
							if (!this.unstableCommands.has(commandKey)) confirm?.();
						this.syncHeldExecFilter();
					}
					await artifacts.dispose();
					groups.delete(chunk);
				}
			} finally {
				await Promise.all([...groups].map(group => group.artifacts.dispose()));
			}
		};
		// A producer's temporary capture would cause withPublication to skip its SQLite transaction.
		void this.publications.serialize(() => this.store.artifacts.runWithCapture(undefined, () =>
			runDetachedBackground(() => TimelineInterval.outside(flush)),
		)).catch(error => this.setError(undefined, `history:${errorMessage(error)}`));
		return buffer;
	}
	private retainCertificate(commandKey: string, certificate: ProcessProvenanceCertificate, confirm?: () => void) {
		const refs = referencedArtifacts(certificate);
		const buffer = this.pendingCertificates ??= this.certificateBuffer();
		let group = buffer.group;
		const projected = () => refs.reduce((bytes, ref) => bytes + (group.artifacts.has(ref) ? 0 : ref.size), group.artifacts.bytes);
		let bytes = projected();
		if (group.entries.has(certificate.id)) return;
		if ((group.entries.size || group.artifacts.bytes) &&
			(bytes > this.store.limits.maxBytes || !this.handoffs.fits(group.entries.size + 1, bytes))) {
			buffer.count += group.entries.size;
			buffer.bytes += group.artifacts.bytes;
			group = buffer.group = buffer.open();
			buffer.groups.add(group);
			bytes = projected();
		}
		// Evict oldest queued history under storage pressure. Never block an admitted result on the foreground.
		const { maxBytes, maxCertificates } = this.store.limits;
		if (bytes > maxBytes || !maxCertificates) return;
		for (const old of buffer.groups) {
			if (old === group || (buffer.bytes + bytes <= maxBytes && buffer.count + group.entries.size < maxCertificates)) break;
			buffer.bytes -= old.artifacts.bytes;
			buffer.count -= old.entries.size;
			buffer.groups.delete(old);
			void old.artifacts.dispose();
			buffer.release();
		}
		group.artifacts.retainCaptured(refs, this.store.artifacts.currentCapture()!);
		group.entries.set(certificate.id, { commandKey, certificate, confirm });
		if (!this.handoffs.fits(group.entries.size + 1, bytes)) buffer.release();
	}
	private trackReplayedCommandConsumer(commandKey: string, session: ProcessComputation): void {
		if (this.unstableCommands.has(commandKey)) {
			session.invalidateReplayedCommand?.("replayed_command_unstable");
			return;
		}
		if (session.replayedCommands.has(commandKey)) return;
		session.replayedCommands.add(commandKey);
		let consumers = this.replayedCommandConsumers.get(commandKey);
		if (!consumers) {
			consumers = new Set();
			this.replayedCommandConsumers.set(commandKey, consumers);
		}
		consumers.add(session);
	}
	private untrackReplayedCommandConsumer(session: ProcessComputation): void {
		for (const commandKey of session.replayedCommands) {
			const consumers = this.replayedCommandConsumers.get(commandKey);
			if (!consumers) continue;
			consumers.delete(session);
			if (!consumers.size) this.replayedCommandConsumers.delete(commandKey);
		}
		session.replayedCommands.clear();
	}
	private isTransientIpcOnly(observations: readonly ExecutionObservation[]): boolean {
		const accepted = acceptedReplayTaints();
		const blocking = [
			...new Set(
				observations
					.flatMap((part) => part.taints)
					.filter(
						(taint) =>
							(taint === "unsupported_syscall" || taint === "network" || taint === "ipc") &&
							!accepted.includes(taint),
					),
			),
		];
		return (
			blocking.length === 1 &&
			blocking[0] === "ipc" &&
			observations.some((part) => part.transientIpcOnly) &&
			observations.every((part) => !part.taints.includes("ipc") || part.transientIpcOnly)
		);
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
	private async processJournal(effects: ProcessPublication["effects"], events: readonly BufferedOutput[]) {
		const journal: OrderedEffectEvent[] = [];
		if (effects.kind === "proven") {
			for (const { logicalPath, change } of [
				...effects.workspace.effects,
				...effects.external.changes.map((change) => ({ logicalPath: slash(change.target), change })),
			]) {
				const state = async (side: "before" | "after"): Promise<WorkspaceEffectState> => {
					if (change.kind === "directory")
						return change[side] ? { kind: "directory", ...directoryState(change[side]!) } : { kind: "absent" };
					if (change.kind === "symlink")
						return change[side]
							? { kind: "symlink", target: change[side]!.target, targetDigest: change[side]!.targetDigest }
							: { kind: "absent" };
					const content = change[side];
					const mode = change[side === "before" ? "beforeMode" : "afterMode"];
					if (content === undefined) return { kind: "absent" };
					if (mode === undefined) throw new Error("transaction file mode is unavailable");
					return {
						kind: "file", data: await publishContent(content, this.store), mode,
						...(side === "after" && change.afterModified ? { modified: change.afterModified } : {}),
					};
				};
				journal.push({
					sequence: journal.length, kind: "workspace", path: logicalPath,
					before: await state("before"), after: await state("after"),
					...(change.kind !== "directory" && change.kind !== "symlink" ? projectFileMutation(change) : {}),
				});
			}
		}
		for (const event of events)
			journal.push({
				sequence: journal.length,
				kind: "output",
				fd: event.fd,
				data: await this.store.artifacts.put(event.data),
			});
		return journal;
	}
	private projectedCertificate(
		input: ProcessCertificateInput,
		kind: "byteStream" | "silentStderr",
		allowByteStream = true,
	) {
		if (!allowByteStream || input.result.streamMetadataObserved !== false) return undefined;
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
				? [...storeFilter.commands, ...handoffFilter.commands].filter((cmd) => !this.unstableCommands.has(cmd))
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
				heldExecBinary: ready.dispatcher,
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
	/** Explicit delivery demand spans work that arrives while the cache is draining. */
	async flushActorPublications(signal?: AbortSignal): Promise<void> {
		this.flushDemands++;
		this.publicationDemand.abort();
		this.pendingCertificates?.release();
		try {
			await waitForCompletion(this.publications.drain(), signal);
		} finally {
			if (--this.flushDemands === 0) this.publicationDemand = new AbortController();
		}
	}
	/** The issued operation owns its launch context independently of the enclosing tool's implementation. */
	bindingAvailable(binding: ProcessExecutionBinding): boolean {
		if (!binding.available) return false;
		const invocation = this.handoffs.resolveBinding(binding, binding.scope);
		if (!invocation) return false;
		try {
			return statSync(invocation.cwd).isDirectory();
		} catch {
			return false;
		}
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
	async bindingStale(binding: ProcessExecutionBinding, abortSignal?: AbortSignal): Promise<boolean> {
		if (this.disposal || abortSignal?.aborted) return false;
		const invocation = this.handoffs.resolveBinding(binding, binding.scope);
		if (!invocation) return false;
		const stale = await this.store
			.read(async (signal) => {
				const projection = new ExecutionPathProjection({
					sourceRoot: invocation.sourceRoot,
					workspaceRoot: invocation.sourceRoot,
				});
				const { output } = await TimelineInterval.collect(() =>
					this.boundRequest(binding, invocation, projection, signal),
				);
				if (this.disposal || signal.aborted) return false;
				const lookupKeys = new Set(processLookupKeys(output.prototype).weakKeys);
				const checked = new Set<Sha256Digest>();
				let sawIndeterminate = false;
				return withDependencyValidationScope({ signal }, async (validate) => {
					for (const lookupKey of lookupKeys) {
						for (const candidates of [
							this.handoffs.results(lookupKey, binding.scope),
							this.store.candidatesByWeakKey(lookupKey, invocation.executable, checked, signal),
						])
							for await (const certificate of candidates) {
								if (signal.aborted) return false;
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
									(error) => {
										if (signal.aborted) throw error;
										return undefined;
									},
								);
								if (signal.aborted) return false;
								if (result?.status === "valid") return false;
								if (!result || result.status === "indeterminate") sawIndeterminate = true;
							}
					}
					return !signal.aborted && !sawIndeterminate;
				});
			}, abortSignal)
			.catch(() => false);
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
					const result = await this.captureActorExecution(request, options);
					return result ?? execute(request);
				});
			},
		});
	}
	private async captureActorExecution(request: ProcessExecutionRequest, options: CompletedProcessReplayOptions) {
		const nativeObs = this.observations.getStore();
		const actorScope = nativeObs?.scope ?? request.scope;
		const observe = speculativeConfig().processReuse.actorObservationMode === "provenance";
		const canAdopt = observe && canReplayObservedProcess();
		const publishSignal = AbortSignal.any([this.store.signal, this.publicationController.signal]);
		await using lifetime = new LeaseScope();
		let output: SpawnOutcome | undefined;
		let started = false;
		let committed = false;
		try {
			request.signal?.throwIfAborted();
			const invocation = options.invocation(request);
			if (!invocation) return;
			assertInvocationMatches(invocation, request);
			const sourceRoot = path.resolve(options.sourceRoot);
			const projection = new ExecutionPathProjection({ sourceRoot, workspaceRoot: sourceRoot });
			const cached = await TimelineInterval.outside(async () => this.handoffs.mayHaveExecutable(invocation.shell, true) ||
				this.store.mayHaveCertificates(invocation.shell, request.signal));
			const prepare = async () => {
				const scheduling = forkedProcessScheduling(await captureProcessScheduling(process.pid));
				const prototype = await this.topLevelPrototype(invocation, request, projection, undefined, scheduling);
				return { prototype, scheduling };
			};
			// Only an existing lookup owns preparation time. The native cold path keeps its original clock.
			const identity = cached ? (await TimelineInterval.outside(() => TimelineInterval.collect(prepare))).output
				: canAdopt ? await prepare() : undefined;
			const prototype = canAdopt ? identity?.prototype : undefined;
			const scheduling = canAdopt ? identity?.scheduling : undefined;
			const pending = new Set<ProcessHandoff>();
			const withdraw = (work?: ProcessHandoff) => {
				if (work && pending.delete(work)) this.handoffs.withdraw(work);
				return undefined;
			};
			const release = () => { for (const work of pending) withdraw(work); };
			lifetime.defer(release);
			const pubGate = new AbortController();
			const ownership = new ProcessHandoffOwnership(undefined, nativeObs?.acceptOperationScope);
			const advance = async () => {
				// Delivery demand can arrive while the completed trace is queued for publication.
				pubGate.abort();
				return true;
			};
			let top: ProcessHandoff | undefined;
			if (identity) {
				const keys = processLookupKeys(identity.prototype);
				const result = await TimelineInterval.outside(async () => {
					let settle: ((consumed: boolean, forward?: boolean) => void) | undefined;
					try {
						if (this.unstableCommands.has(keys.commandKey)) return;
						const acquired = await this.acquireProcess(keys, {
							projection, scope: actorScope, signal: request.signal, delivery: "ready",
							producer: prototype && actorScope && !publishSignal.aborted ? { ownership, advance } : undefined,
						});
						if (acquired.kind === "work") {
							top = acquired.work;
							pending.add(top);
							return;
						}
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
						this.recordHit(undefined, acquired, replay.observedMs, true);
						return { exitCode: replay.exit.kind === "code" ? replay.exit.code : null };
					} catch (error) {
						this.setError(undefined, `actor_replay:${errorMessage(error)}`);
						if (committed || isPoisonedEffectCommit(error)) throw error;
					} finally {
						settle?.(committed);
					}
				});
				if (result) return result;
			}
			if (!observe) return;
			request.signal?.throwIfAborted();
			const ready = await this.resolveReady();
			const channel = controlledSubcomputeChannel(request.environment);
			const learning = Boolean(nativeObs?.learn);
			const files = this.fileInputs(options.sourceRoot, publishSignal, nativeObs?.inputs);
			lifetime.defer(() => Promise.resolve(files?.[Symbol.asyncDispose]()).catch(() => undefined));
			// Watch from before execution; post-exit hashes alone cannot establish what the process read.
			const proof = lifetime.adopt(executionDomainProof(ready.collector, options.sourceRoot), p => p.close());
			if (proof.reason) throw new Error(proof.reason);
			const validationCache = createSharedValidationCache();
			const recording = lifetime.adopt(ready.collector.open(), recorder => recorder.close());
			const trace = lifetime.adopt(traceTail(executionRecords(recording.trace()), request.cwd), tail => Promise.resolve(tail[Symbol.asyncDispose]()).catch(() => undefined));
			const command = recording.launch([invocation.shell, ...shellArguments(invocation, request.command)]);
			const began = performance.now();
			let outputEndpoints: readonly [string, string] | undefined;
			const replayed = new Map<number, ReplayedActorChild>();
			const canPublishCompleted = Boolean(actorScope) || speculativeConfig().processReuse.persistCompletedCertificates;
			const register = (image: ExecPrototype | ObservedImage, notify = advance) => {
				if (!actorScope || publishSignal.aborted || request.signal?.aborted) return;
				const commandKey = "current" in image ? image.commandKey : processCommandKey(image.executablePath, image.argvDigest);
				if (this.unstableCommands.has(commandKey)) return;
				// Only offer output projections which this interval can actually publish.
				const identify = () => {
					const current = "current" in image && image.current();
					if (!current) return;
					const { weakKey: key, aliasKey, silentStderrKey } = processLookupKeys(current);
					return { key, aliasKey, silentStderrKey };
				};
				const work = this.handoffs.begin(
					"current" in image ? { commandKey, scope: actorScope, identify } : { key: processWeakKey(image), scope: actorScope },
					{ executablePath: image.executablePath, ownership, commandKey, advance: notify },
				);
				pending.add(work);
				return work;
			};
			top ??= prototype && register(prototype);
			const mayIntercept =
				canAdopt ||
				learning ||
				this.hasReusableWork ||
				(await this.store.mayHaveCertificates(undefined, request.signal));
			let ended = began;
			const maxRecordedChildren = speculativeConfig().processReuse.learnedLaunches;
			let recordings = 0;
			type Child = { source: ObservedImage; clock: HeldExecClock; work?: ProcessHandoff };
			const recordedChildren = new BoundedRecencyMap<ObservedImage, Child>(maxRecordedChildren, entry => withdraw(entry.work));
			const sealing = new RuntimeLifecycleLane();
			lifetime.defer(() => sealing.dispose());
			const since = proof.version();
			const seal = async (children: readonly Child[], output?: SpawnOutcome) => {
				const evidenceProof = proof.at(since);
				const demand = AbortSignal.any([pubGate.signal, this.publicationDemand.signal]);
				const yieldToForeground = () => waitForForegroundIdle(publishSignal, demand);
				await yieldToForeground();
				if (publishSignal.aborted || (!children.length && !canAdopt && !files)) return;
				const platformFingerprint = prototype?.platformFingerprint ?? (await this.resolvePlatformFingerprint());
				const snapshotTrace = await trace.read();
				return withFilesystemReadView(undefined, async (view) => {
					const stableDevices = speculativeConfig().processReuse.stableDevices;
					const nativeObserveEnv = {
						snapshot: snapshotTrace,
						guardFilesystemSemanticsWithin: [options.sourceRoot],
						hasEffectPreimage: false,
						isEphemeralCandidate: (target: string) =>
							!stableDevices.includes(target) && !/^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target),
						checkEphemeralAbsent: async (target: string) =>
							view.stat(target, false).then(() => false, (error) => missing(error)),
					};
					await yieldToForeground();
					const wholeObservedPromise = output && observeExecutionInterval(
						trace,
						{
							image: invocation.shell, cwd: request.cwd, outputEndpoints,
							captureOutput: canAdopt && output.captureComplete !== false,
							hostOutput: { output: output.output }, platformFingerprint, scheduling,
							controlledSocket: channel, signal: publishSignal,
						},
						nativeObserveEnv,
					);
					const collectSafeReplayed = (
						pids: Iterable<number>, selfPid: number | undefined,
						parentEndpoints: readonly [string, string] | undefined, ephemeralPaths?: ReadonlySet<string>,
					): ReplayedActorChild[] | undefined => {
						const items: ReplayedActorChild[] = [];
						for (const pid of pids) {
							const info = replayed.get(pid);
							if (!info) continue;
							if (
								pid === selfPid || info.hasWorkspaceEffects ||
								(parentEndpoints && info.outputEndpoints.some((ep) => ep !== "/dev/null" && parentEndpoints.includes(ep))) ||
								(ephemeralPaths?.size && info.dependencies.some((dep) => ephemeralPaths.has(dep.path)))
							)
								return undefined;
							items.push(info);
						}
						return items;
					};
					type Interval = {
						prototype: ExecPrototype; observation: ExecutionObservation; exit: ExitOutcome;
						computation: TimelineInterval; effects: IntervalEffectsProof; whole: boolean; work?: ProcessHandoff;
						ephemeralPaths?: ReadonlySet<string>; replayed: readonly ReplayedActorChild[];
					};
					const intervals: Interval[] = [];
					type Eligible = Interval & { effects: ProcessPublication["effects"] };
					const admissible = (item: Interval): item is Eligible => {
						const { work, observation, effects, whole } = item;
						const fail = (reason: string) => {
							this.setError(undefined, `actor_${whole ? "command" : "child"}_unpublished:${reason}`, "tainted");
							withdraw(work);
							return false;
						};
						if (effects.kind === "unproven") return fail(effects.reason);
						const blockingTaints = observation.taints.filter((t) => !acceptedReplayTaints().includes(t));
						if (!observation.complete || observation.incompleteReasons.length || blockingTaints.length)
							return fail([...observation.incompleteReasons, ...blockingTaints].join(","));
						if (observation.paths.length > speculativeConfig().processReuse.maxObservedInputs)
							return fail("observed_inputs_limit");
						return true;
					};
					const prepare = async <T>(work: ProcessHandoff | undefined, tag: string, produce: () => Promise<T | undefined>) => {
						await yieldToForeground();
						try {
							return (await produce()) ?? withdraw(work);
						} catch (error) {
							this.setError(undefined, `actor_${tag}:${errorMessage(error)}`);
							return withdraw(work);
						}
					};
					const sealNative = async ({
						prototype, observation, exit, computation, effects, whole, ephemeralPaths, replayed: extraReplayed, work,
					}: Eligible): Promise<ProcessPublication | undefined> => {
						const evidence = await captureDependencies(
							{ kind: "native", hostFacts, proof: evidenceProof, ephemeralPaths, signal: publishSignal },
							[observation],
							extraReplayed.map((child) => ({
								complete: true, dependencies: child.dependencies, taints: child.taints,
							})),
						);
						const input = replayableInput(ACTOR_PRODUCER, prototype, evidence, observation, computation.completedAt - computation.startedAt, exit);
						if (!evidence.validateProof || !input) {
							const tag = whole ? "command" : "child";
							const late = [...evidence.taints.filter((t) => !acceptedReplayTaints().includes(t)), ...evidence.incompleteReasons];
							if (late.length) this.setError(undefined, `actor_${tag}_unpublished:${late.join(",")}`, "tainted");
							return undefined;
						}
						return {
							input, whole, effects, output: observation.output ?? [], computation, signal: publishSignal, scope: actorScope,
							reservation: work && this.handoffs.identify(work), validate: evidence.validateProof,
							controlledSocket: observation.controlledSocketUsed ? channel : undefined,
						};
					};
					if (children.length && !publishSignal.aborted) {
						const preparedChildren = await mapFilesystem(
							children,
							(entry) =>
								prepare<Interval | "pending">(entry.work, "child", async () => {
									const { source } = entry;
									if (publishSignal.aborted || replayed.has(source.pid)) return;
									const events = snapshotTrace.byPid.get(source.pid);
									const terminal = events?.at(-1);
									if (!events || terminal?.name !== "terminated" || terminal.result === undefined)
										return output ? undefined : "pending";
									const start = installedImageStart(events, source.installed);
									if (start < 0 || (terminal.result & 127) !== 0 || events.slice(0, start).some(event => event.name === "terminated"))
										return;
									const endpoints = source.image.context.outputEndpoints;
									const observedInterval = await observeExecutionInterval(
										trace,
										{
											image: source.image.executable, cwd: source.image.cwd, execution: { pid: source.pid, start },
											outputEndpoints: endpoints, outputFlags: source.image.outputFlags ?? [0, 0],
											captureOutput: true, platformFingerprint, scheduling: source.image.context.scheduling,
											controlledSocket: channel, signal: publishSignal,
										},
										{ ...nativeObserveEnv, requireEphemeralWrites: true },
									);
									if (!output && (!observedInterval.subtree || observedInterval.subtree.incompleteProcesses.length ||
										observedInterval.subtree.unsafe || observedInterval.ephemeralPaths?.size)) return "pending";
									if (observedInterval.unsealedWrites || !observedInterval.observation) {
										if (canPublishCompleted) this.setError(undefined, "actor_child_unpublished:unsealed_writes", "tainted");
										return undefined;
									}
									const observed = observedInterval.observation;
									const safeReplayed = collectSafeReplayed(observed.pids ?? [], source.pid, endpoints, observedInterval.ephemeralPaths);
									if (!safeReplayed || !canPublishCompleted) return undefined;
									const effects = nativeIntervalEffects(observed, false);
									if (effects.kind === "unproven") {
										this.setError(undefined, `actor_child_unpublished:${effects.reason}`, "tainted");
										return undefined;
									}
									const child = await source.resolve();
									if (!child) return undefined;
									return {
										prototype: child, observation: observed, exit: { kind: "code", code: terminal.result >> 8 },
										computation: new TimelineInterval(entry.clock.startedAt, entry.clock.completedAt),
										work: entry.work, effects, whole: false, ephemeralPaths: observedInterval.ephemeralPaths, replayed: safeReplayed,
									};
								}),
							publishSignal,
						);
						for (const [i, item] of preparedChildren.entries()) {
							if (item === "pending") return children[i];
							if (item) intervals.push(item);
						}
					}
					const wholeObserved = await wholeObservedPromise;
					if (wholeObserved && output) {
						const observation = wholeObserved.observation!;
						const wholeReplayed = collectSafeReplayed(observation.pids ?? [], undefined, outputEndpoints, wholeObserved.ephemeralPaths);
						const effects = nativeIntervalEffects(observation, wholeObserved.unsealedWrites);
						if (canAdopt && canPublishCompleted && prototype && output.captureComplete !== false && wholeReplayed) {
							intervals.push({
								prototype, observation, exit: exitOutcome(output), computation: new TimelineInterval(began, ended),
								work: top, effects, whole: true, ephemeralPaths: wholeObserved.ephemeralPaths, replayed: wholeReplayed,
							});
						} else {
							withdraw(top);
						}
					}
					const eligible = intervals.filter(admissible);
					await yieldToForeground();
					// All intervals share one read-only host-fact cache; each seals its own continuity proof.
					const hostFacts = new HostFactCache({
						view, sourceRoot: options.sourceRoot,
						deniedPaths: sensitivePaths(this.options.storeRoot, this.options.deniedPaths),
						files, signal: publishSignal,
					});
					const entries = await mapFilesystem(eligible, item =>
						prepare(item.work, item.whole ? "whole" : "child", () => sealNative(item)), publishSignal);
					// Deliver or release every process before publishing unrelated file inputs.
					try {
						await yieldToForeground();
						await this.publishIntervalCertificates(entries.filter(item => item !== undefined));
					} finally {
						this.pendingCertificates?.release();
						if (output) {
							release();
							if (files) {
								const fallback = eligible.filter((_, i) => !entries[i]).map((item) => item.observation);
								if (wholeObserved && !eligible.some((item) => item.whole)) fallback.push(wholeObserved.observation!);
								if (fallback.length && !publishSignal.aborted) await hostFacts.rememberObservedFiles(fallback);
								await yieldToForeground();
								await this.publishFileInputs(files, undefined, view);
							}
						}
					}
				});
			};
			// A request transfers the closed image to the same lane as final publication. Once closed,
			// the lane owns every remaining image, including any returned by an earlier partial read.
			const deliver = AsyncLocalStorage.bind((source: ObservedImage, entry = recordedChildren.get(source)) => {
				if (!entry || sealing.sealed) return;
				recordedChildren.delete(source);
				void sealing.serialize(async () => {
					try {
						const pending = await runDetachedBackground(() => withRetainedFilesystemReadView(() => seal([entry])));
						if (pending) return void recordedChildren.set(source, pending);
					} catch (error) {
						this.setError(undefined, "actor_child:" + errorMessage(error));
					}
					withdraw(entry.work);
				});
			});
			const spawn = (held: boolean) => {
				started = true;
				return runSpawn([ready.dispatcher, "--output-channel=3", ...command], {
					...request, held, streamBeyondCaptureLimit: true,
					onSpawn: child => { if (top) child.once("spawn", () => this.handoffs.launched(top!)); },
					onOutputEndpoints: (endpoints) => { outputEndpoints = endpoints; },
					...(invocation.commandTransport === "stdin" ? { stdin: Buffer.from(request.command) } : {}),
				});
			};
			if (mayIntercept) {
				const boundary = await this.heldBoundary();
				if (this.store.knownFilterFast(request.signal) === undefined)
					await this.store.mayHaveCertificates(undefined, request.signal).catch(() => false);
				const native = this.nativeObservation(options.sourceRoot, actorScope, request.signal);
				const root = launchImages(invocation.shell, [ready.dispatcher, command[0]!]);
				const isPublishableOutputEndpoints = (endpoints: readonly string[]): boolean =>
					endpoints.every((name) => name === "/dev/null" || /^(socket|pipe):\[\d+\]$/.test(name));
				// A child with a consumer can seal before the enclosing command. The launch never waits for evidence.
				const record: ActorImageRecorder | undefined = canAdopt ? (child) => {
					const { pid, image } = child;
					if ((pid === root.pid && image.executable === root.executable) || replayed.has(pid) ||
						!isPublishableOutputEndpoints(image.context.outputEndpoints)) return;
					let requested = false;
					const work = register(child, async () => {
						requested = true;
						deliver(child);
						return advance();
					});
					return (clock, learned) => {
						if (!clock || replayed.has(pid)) return withdraw(work);
						const entry = { source: child, clock, work };
						if (requested) deliver(child, entry);
						else recordedChildren.set(child, entry);
						return learned && work ? this.handoffs.identify(work) : undefined;
					};
				} : undefined;
				let syncLocalIntercept = () => {};
				const runHeldDecision = async (held: HeldExecProcess, preBarrier: boolean): Promise<HeldExecDecision> => {
					if (root.skip(held.pid)) return { kind: "continue" };
					let replayedInfo: ReplayedActorChild | undefined;
					const activeRecord = recordings < maxRecordedChildren ? record : undefined;
					if (activeRecord) {
						recordings++;
						syncLocalIntercept();
					}
					let continued = false;
					try {
						const decision = await this.decideHeldExec(
							held, held.scope, activeRecord, channel?.identity, info => { replayedInfo = info; },
							record, preBarrier, proof, validationCache,
						);
						if (decision.kind === "continue") {
							continued = true;
							return decision;
						}
						return {
							...decision,
							adopted: () => {
								const out = decision.adopted?.();
								if (replayedInfo) replayed.set(held.pid, replayedInfo);
								return out;
							},
						};
					} finally {
						if (activeRecord && !continued) {
							recordings--;
							syncLocalIntercept();
						}
					}
				};
				output = await this.withDynamicInterceptAll(
					boundary, nativeObs, actorScope,
					() => this.isLearningHeldExec(nativeObs, actorScope) || (Boolean(record) && recordings < maxRecordedChildren),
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
							() => spawn(true),
						);
					},
				);
			} else {
				output = await LinuxHeldExecBoundary.command(() => spawn(false));
			}
			ended = performance.now();
			const finishObservation = () => sealing.close(async () => {
				const children = [...recordedChildren.values()];
				recordedChildren.clear();
				await seal(children, output);
			});
			if (output && !request.signal?.aborted && !this.disposal) {
				if (top && output.code !== null && !output.signal) this.handoffs.delivered(top);
				lifetime.defer(channel?.retain());
				const publication = lifetime.move();
				void this.publications.track(
					runDetachedBackground(() => withRetainedFilesystemReadView(finishObservation))
						.finally(() => publication.dispose())
						.catch(error => this.setError(undefined, `actor_observation:${errorMessage(error)}`)),
				);
			} else {
				pubGate.abort();
				await finishObservation();
			}
		} catch (error) {
			this.setError(undefined, `actor_observation:${errorMessage(error)}`);
			if (committed || isPoisonedEffectCommit(error) || (started && !output)) throw error;
		} finally {
			if (!committed) this.add(undefined, "wholeCommandMisses");
		}
		return output ? { exitCode: output.code } : undefined;
	}
	private async publishFileInputs(
		files: ResourceObjectInputs,
		session?: ActiveSession,
		readView?: FilesystemReadView,
		take?: () => ResourceObjectInputs | undefined,
	) {
		const owned = take?.();
		if (!owned && session?.signal.aborted) return;
		this.add(session?.task, "fileInputHits", files.hits);
		const publish = async (signal?: AbortSignal) => {
			const count = await TimelineInterval.outside(() => (owned ?? files).publish(readView, signal).catch(() => 0));
			this.add(session?.task, "fileInputsPublished", count);
		};
		if (!owned) return publish();
		const signal = this.publicationController.signal;
		void this.publications.track(runDetachedBackground(() =>
			waitForForegroundIdle(signal, this.publicationDemand.signal)
				.then(() => publish(signal))
				.catch(() => undefined)
				.finally(() => owned[Symbol.asyncDispose]()),
		));
	}
	fileInputs(workspace: string, signal: AbortSignal, lookup?: ExecutionResourceContext["inputs"]) {
		const limits = this.configuration.current.runtime;
		return limits.resourceCacheMaxEntries && limits.resourceCacheMaxBytes
			? new ResourceObjectInputs(workspace, this.store, signal, lookup, limits.resourceCacheMaxEntries)
			: undefined;
	}
	/** Resolve the actual outlet on the current version. A parent delta requires its own projected view. */
	async prepareProcess(input: ProcessComputationInput, request?: ProcessExecutionRequest) {
		if (this.disposal) throw new Error("Linux process backend is disposed");
		const signal = request?.signal && input.signal ? AbortSignal.any([request.signal, input.signal])
			: request?.signal ?? input.signal ?? this.store.signal;
		signal.throwIfAborted();
		const session = processComputation(input, this.publicationController.signal);
		const { sourceRoot, scope } = session;
		const projection = new ExecutionPathProjection({ sourceRoot, workspaceRoot: sourceRoot });
		const { invocation } = input;
		const ready = await this.resolveReady();
		const prototype = await TimelineInterval.outside(async () => {
			if ("environment" in invocation) {
				if (!request || !pathContains(sourceRoot, path.resolve(request.cwd))) throw new Error("process cwd is unmapped");
				assertInvocationMatches(invocation, request);
				return this.topLevelPrototype(invocation, request, projection);
			}
			const bound = this.boundInvocation(invocation, scope);
			if (bound.sourceRoot !== sourceRoot ||
				(bound.producer && !stableEqual(bound.producer,
					speculativeProducerProof(ready, sensitivePaths(this.options.storeRoot, this.options.deniedPaths), LEAF_POLICY_ID))))
				throw new Error("process execution binding is unavailable in this scope");
			return (await this.boundRequest(invocation, bound, projection, signal, true)).prototype;
		});
		const keys = processLookupKeys(prototype);
		const reserved = await TimelineInterval.outside(() => this.acquireProcess(keys, {
			projection, scope, signal, computation: session,
			delivery: { onRetryAfterDelivery: request && input.onRetryAfterDelivery, boostedWait: () => session.domainBoosted || isForegroundPriority() },
		}));
		if (reserved.kind === "work") return {
			kind: "work" as const,
			computation: session, reservation: { ...reserved, key: keys.weakKey }, release: () => this.handoffs.withdraw(reserved.work),
		};
		if (reserved.kind !== "hit") throw new Error("process work reservation failed");
		return TimelineInterval.outside(async () => {
			const { plan } = reserved;
			const admission = this.delivery(session, ready);
			let accepted = false;
			try {
				this.trackReplayedCommandConsumer(keys.commandKey, session);
				const replay = this.prepareReplay(plan, projection, { acquired: reserved });
				let changes: SandboxWorkspaceChange[] = [];
				if (replay.hasEffects) {
					const contents = new ContentChunkPool(this.store);
					session.release = contents.retain();
					changes = await replay.changes(contents);
				}
				signal.throwIfAborted();
				session.topLevelEvidence = plan.certificate.dependencyCertificate;
				const { proof, validate } = plan;
				const valid = () => session.incompleteReasons.size === 0 && validate();
				if (!proof || mountsChanged(session) || !valid()) return;
				plan.proof = undefined;
				session.admission = { kind: "verified", proof, valid };
				recordProcessDependency(session, replay.computation);
				this.add(session, request ? "wholeCommandRequests" : "requests");
				this.recordHit(session, reserved, replay.observedMs, !!request);
				accepted = true;
				return { kind: "hit" as const, admission, changes, output: replay.output, exit: replay.exit };
			} finally {
				reserved.settle?.(accepted);
				if (!accepted) await admission.dispose?.();
			}
		});
	}
	async open(input: ProcessSessionInput, prepared?: PreparedProcess) {
		return this.withProducer(async () => this.createSession(await this.allocateSession(input, prepared), input.signal, input.takeInputs, input.onStaleMetadata));
	}
	private delivery(
		session: ProcessComputation,
		ready: ReadyBackend,
		onStaleMetadata?: (target: string) => void,
	): ProcessDelivery {
		const setAdmission = (next: SessionAdmissionState) => {
			const previous = session.admission;
			if (previous.kind === "verified" && (next.kind !== "verified" || next.proof !== previous.proof))
				previous.proof.close();
			session.admission = next;
		};
		session.invalidateReplayedCommand = (reason: string) => {
			markSessionUnadoptable(session, reason, { transient: true });
			if (session.topLevelEvidence)
				session.topLevelEvidence = { ...session.topLevelEvidence, complete: false };
			if (currentAdmission().kind === "verified") setAdmission({ kind: "unverified" });
		};
		const validateController = new AbortController();
		let validating: Promise<ResourceValidation> | undefined;
		const currentAdmission = () => session.admission;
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
				if (initial.valid()) return { status: "valid", metrics: zeroValidationMetrics() };
				setAdmission({ kind: "unverified" });
			}
			const evidence = session.topLevelEvidence;
			const proof = executionDomainProof(ready.collector, session.sourceRoot);
			try {
				if (mountsChanged(session))
					return admissionFailure("stale", "source_mount_policy_changed");
				const result = await validateTransferredProcessEvidence(
					evidence,
					session.incompleteReasons,
					await session.hostReads,
					validateController.signal,
					session.dependencyOrigins,
					true,
				).catch((error: unknown) => {
					if (validateController.signal.aborted || currentAdmission().kind === "disposed")
						return admissionFailure("indeterminate", "process_session_disposed");
					throw error;
				});
				if (result.status !== "valid") {
					if (result.status === "stale" && "staleDependency" in result && result.staleDependency?.kind === "metadata") {
						onStaleMetadata?.(result.staleDependency.path);
					}
					return { status: result.status, cause: result.cause, metrics: result.metrics };
				}
				if (currentAdmission().kind === "disposed")
					return admissionFailure("indeterminate", "process_session_disposed");
				if (session.incompleteReasons.size > 0)
					return admissionFailure(
						"indeterminate",
						"process_provenance_indeterminate",
						[...session.incompleteReasons].join(","),
						result.metrics,
					);
				const sealedValid = proof.seal(
					evidence!.dependencies,
					(target) => target,
					undefined,
					"proofs" in result ? result.proofs : undefined,
					true,
					{ trustCapturedChains: true },
				);
				const valid = () => session.incompleteReasons.size === 0 && sealedValid();
				if (!valid())
					return admissionFailure(
						session.incompleteReasons.size > 0 ? "indeterminate" : "stale",
						session.incompleteReasons.size > 0
							? "process_provenance_indeterminate"
							: "process_inputs_changed_during_admission",
						session.incompleteReasons.size > 0 ? [...session.incompleteReasons].join(",") : proof.reason,
						result.metrics,
					);
				// The session owns both this proof and the prepared result; its final commit
				// rechecks continuity instead of repeating the same dependency reads.
				setAdmission({ kind: "verified", proof, valid });
				return { status: "valid", metrics: result.metrics };
			} finally {
				const settled = currentAdmission();
				if (settled.kind !== "verified" || settled.proof !== proof) proof.close();
			}
		};
		const validate = () =>
			(validating ??= inspectAdmission().finally(() => {
				validating = undefined;
			}));
		return {
			ownership: session.ownership,
			computationDependencies: () => Object.freeze([...session.computations]),
			executionBindings: () => orderedBindings(session.executionBindings),
			unadoptable: () => session.incompleteReasons.size > 0,
			evidenceBytes: () =>
				(session.topLevelEvidence ? estimateStructuredBytes(session.topLevelEvidence) : 0) +
				(session.dependencyOrigins?.size ? estimateStructuredBytes(session.dependencyOrigins) : 0),
			metrics: () => Object.freeze({ ...session.metrics }),
			validate,
			verifyContinuity: () => {
				const admission = currentAdmission();
				if (admission.kind !== "verified") return `admission_${admission.kind}`;
				if (admission.valid()) return undefined;
				return session.incompleteReasons.size > 0
					? `incomplete:${[...session.incompleteReasons].join(",")}`
					: admission.proof.reason || "continuity_lost";
			},
			dispose: async () => {
				this.untrackReplayedCommandConsumer(session);
				session.invalidateReplayedCommand = undefined;
				session.onUnadoptable = undefined;
				setAdmission({ kind: "disposed" });
				validateController.abort();
				try {
					await session.release?.();
				} finally {
					await validating?.catch(() => undefined);
					await session.hostReads?.then(
						(view) => view.close(),
						() => undefined,
					);
				}
			},
		};
	}
	private createSession(
		allocated: Awaited<ReturnType<LinuxProcessReuseBackend["allocateSession"]>>,
		externalSignal: AbortSignal | undefined,
		takeInputs: (() => ResourceObjectInputs | undefined) | undefined,
		onStaleMetadata?: (target: string) => void,
	) {
		const { session, ready, readyAt, controller } = allocated;
			let boundary: "tool" | "operation" | undefined;
			let sealing: Promise<readonly SandboxWorkspaceChange[]> | undefined;
			this.producers++;
			const execute = <Value>(
				kind: "tool" | "operation",
				operation: () => Promise<Value>,
			): Promise<Value> => {
				if (session.lifecycle.sealed || sealing || (boundary && (kind !== "tool" || boundary !== kind)))
					return Promise.reject(new Error("process session execution boundary is already consumed"));
				boundary = kind;
				session.sealing.executions++;
				releasePendingOutlet();
				return session.lifecycle.admit(() =>
					measureProcess(session, async () => {
						session.signal?.throwIfAborted();
						if (!session.preparation) {
							TimelineInterval.group(creation, session);
							session.preparation = { computation: creation, shared: [creation] };
							session.task.computations.push({ ...session.preparation, owned: true });
						}
						session.sealing.privateSince ??= Date.now();
						session.sealing.hostSince ??= session.hostProof.version();
						await (session.sealing.transaction ??= session.workspace.transactions.begin({
							enclosing: true,
							owner: session.token,
						}));
						return operation();
					}),
				);
			};
			const creation = new TimelineInterval(readyAt, performance.now());
			const releasePendingOutlet = () => {
				const pending = session.sealing.pendingOutlet;
				session.sealing.pendingOutlet = undefined;
				if (pending) this.handoffs.complete(pending.weakKey, pending.work);
			};
			const clearExecutionState = () => {
				// Only evidence and the read view transfer to delivery.
				const files = session.inputs, take = takeInputs;
				takeInputs = undefined;
				releasePendingOutlet();
				session.metadata?.clear();
				if (session.sealing.capture)
					void session.sealing.capture.then((d) => {
						if (d.complete) d.release?.();
					});
				session.inputs = undefined;
				session.probes.clear();
				for (const writer of session.ownWriters) session.writers?.delete(writer);
				this.pendingCertificates?.release();
				if (files && !this.disposal) return this.publishFileInputs(files, session, undefined, take);
			};
			const drain = () => {
				session.task.demand?.abort();
				session.task.demand = undefined;
				return session.lifecycle.drain();
			};
			const seal = () => sealing ??= this.withProducer(() =>
				withRetainedFilesystemReadView(async () => {
					await drain();
					try {
						session.signal.throwIfAborted();
						return await this.sealSessionEvidence(session);
					} finally {
						await clearExecutionState();
					}
				}),
			);
			const delivery = this.delivery(session.task, ready, onStaleMetadata);
			const result: LinuxProcessSession & { readonly delivery: ProcessDelivery } = {
				...delivery, delivery,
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
							this.add(session.task, "wholeCommandRequests");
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
								-session.task.metrics.wholeCommandRequests,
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
						const invocation = this.boundInvocation(binding, session.task.scope);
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
						this.add(session.task, "requests");
						const result = await this.executeRequest(
							session,
							request,
							executable,
							session.task.metrics.requests,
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
								`bound process preparation produced no reusable result${session.task.metrics.lastError ? `: ${session.task.metrics.lastError}` : ""}`,
							);
						}
						return {
							output: result.output ?? [],
							exit: result.exit!,
						};
					})),
				seal: () => session.lifecycle.sealed ? Promise.reject(new Error("Linux process session is closed")) : seal(),
				close: () =>
					session.lifecycle.close(async () => {
						const aborted = Boolean(externalSignal?.aborted || controller.signal.aborted);
						controller.abort(new Error("Linux process session closed"));
						if (aborted) session.domain.kill();
						try {
							if (sealing || (!aborted && boundary)) await seal().catch(() => undefined);
							else {
								await drain();
								const tx = await session.sealing.transaction?.catch(() => undefined);
								await tx?.abort(true).catch(() => undefined);
								await clearExecutionState();
							}
						} finally {
							session.task.onConsumerRefsHandler = session.task.setPriority = undefined;
							try {
								await session.resources.dispose();
							} finally {
								session.task.release = undefined;
								session.resolveExternalReleased();
								this.producers--;
							}
						}
					}),
			};
			session.task.release = result.close;
			return result;
	}
	private async allocateSession(input: ProcessSessionInput, prepared?: PreparedProcess) {
		if (this.disposal) throw new Error("Linux process backend is disposed");
		const ready = await TimelineInterval.outside(
			async () => (await TimelineInterval.collect(() => this.resolveReady())).output,
		);
		const readyAt = performance.now();
		input.signal?.throwIfAborted();
		const computation = prepared?.computation ?? processComputation(input, this.publicationController.signal);
		const { sourceRoot, sourceMounts } = computation;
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
		const [srcGit, sbGit] = await Promise.all([
			lstat(path.join(sourceRoot, ".git"), { bigint: true }).catch(() => undefined),
			lstat(path.join(input.workspace.sandboxRoot, ".git"), { bigint: true }).catch(() => undefined),
		]);
		const gitDirectory = srcGit?.isDirectory() && sbGit?.isDirectory() ? path.join(sourceRoot, ".git") : undefined;
		const privateRoot = path.join(processRoot, "private");
		await mkdir(privateRoot, { recursive: true, mode: 0o700 });
		await chmod(privateRoot, 0o700);
		const privateWork = path.join(privateRoot, "work");
		await mkdir(privateWork, { recursive: true, mode: 0o700 });
		const gitUpper = gitDirectory ? path.join(privateWork, "git-upper") : undefined;
		let gitInitialUpperStat: BigIntStats | undefined;
		if (gitUpper && srcGit) {
			await mkdir(gitUpper, { recursive: true });
			await chmod(gitUpper, Number(srcGit.mode & 0o7777n));
			gitInitialUpperStat = await lstat(gitUpper, { bigint: true }).catch(() => undefined);
		}
		const tmpStage = await mkdtemp(path.join("/var/tmp", "pi-spec-ns-"));
		await chmod(tmpStage, 0o700);
		allocation.defer(() => removeOwnedTree(tmpStage).catch(() => undefined));
		const tmpUpper = path.join(tmpStage, "upper");
		await mkdir(tmpUpper, { recursive: true });
		const hostTmp = await lstat("/tmp", { bigint: true }).catch(() => undefined);
		if (hostTmp) await chmod(tmpUpper, Number(hostTmp.mode & 0o7777n));
		const tmpInitialUpperStat = await lstat(tmpUpper, { bigint: true }).catch(() => undefined);
		const mounts: SessionMountLayer[] = [];
		const domain = allocation.adopt(ready.collector.open(), (item) => item.close());
		const upper = path.join(processRoot, "private", "writes", "upper");
		const metadata = executionRecords(domain.trace(true), upper);
		const workspaceDomain = input.workspace.structure.retain
			? allocation.adopt(ready.collector.open(), (item) => item.close())
			: undefined;
		const hostRoot = await lstat("/", { bigint: true });
		await mkdir(upper, { recursive: true });
		// Match host root's permission bits on the private upper staging root to avoid permission drift.
		await chmod(upper, Number(hostRoot.mode & 0o7777n));
		const domainWatchReason = domain.watch([privateRoot, tmpStage]) ?? "";
		const hostProof = bindExecutionDomainProof(domain, sourceRoot, domainWatchReason, { owned: false });
		if (workspaceDomain) allocation.defer(input.workspace.structure.retain!(workspaceDomain));
		const privateContentOptions = {
			pool: input.workspace.contents,
			...(input.workspace.contents ? { memory: true as const } : {}),
			maxFileBytes: input.workspace.contents
				? Math.min(
						speculativeConfig().processReuse.maxCaptureBytes,
						input.workspace.contents.limits.maxLogicalBytes,
					)
				: speculativeConfig().processReuse.privateFileBytes,
			maxBytes: speculativeConfig().processReuse.privateTreeBytes,
		};
		const privateStructure = allocation.adopt(
			new WorkspaceStructureCapture(
				upper,
				{
					exclude: [],
					content: privateContentOptions,
				},
				domain,
			),
			(item) => item.clear(),
		);
		const tmpStructure = allocation.adopt(
			new WorkspaceStructureCapture(tmpUpper, { exclude: [], content: privateContentOptions }, domain),
			(item) => item.clear(),
		);
		const gitStructure = gitUpper
			? allocation.adopt(
					new WorkspaceStructureCapture(gitUpper, { exclude: [], content: privateContentOptions }, domain),
					(item) => item.clear(),
				)
			: undefined;
		// Deepest covering mount root first (including workspace) so nested mounts (e.g. /tmp/repo/src vs /tmp/repo/.git) dispatch unambiguously.
		mounts.push(
			...(
				[
					{ kind: "workspace", mountPath: sourceRoot },
					{
						kind: "private",
						mountPath: "/tmp",
						upperDir: tmpUpper,
						structure: tmpStructure,
						initialUpperStat: tmpInitialUpperStat,
					},
					...(gitDirectory && gitUpper && gitStructure
						? [
								{
									kind: "private" as const,
									mountPath: gitDirectory,
									upperDir: gitUpper,
									structure: gitStructure,
									initialUpperStat: gitInitialUpperStat,
								},
							]
						: []),
				] as SessionMountLayer[]
			).sort((a, b) => b.mountPath.length - a.mountPath.length),
		);
		let resolveExternalReleased!: () => void;
		const externalReleased = new Promise<void>((resolve) => {
			resolveExternalReleased = resolve;
		});
		let externalReleaseStarted = false;
		let externalReleaseTimer: ReturnType<typeof setTimeout> | undefined;
		const stopExternalReleaseTimer = () => {
			if (externalReleaseTimer !== undefined) {
				clearTimeout(externalReleaseTimer);
				externalReleaseTimer = undefined;
			}
		};
		const startExternalReleaseMonitor = () => {
			if (externalReleaseStarted) return;
			externalReleaseStarted = true;
			// Retiring the entry stops its execution. Only cancellation revokes completed child intervals too.
			if (!(input.signal?.reason instanceof ExecutionRetired)) controller.abort(input.signal?.reason);
			const poll = () => {
				externalReleaseTimer = undefined;
				const killed = domain.kill();
				if (!killed.ok) return; // Fail closed: release resolves in close() finally.
				if (killed.populated === 0) {
					resolveExternalReleased();
					return;
				}
				externalReleaseTimer = setTimeout(poll, speculativeConfig().filesystem.overlayPollMs);
				externalReleaseTimer.unref?.();
			};
			poll();
		};
		allocation.defer(stopExternalReleaseTimer);
		if (input.signal) {
			if (input.signal.aborted) startExternalReleaseMonitor();
			else {
				input.signal.addEventListener("abort", startExternalReleaseMonitor, { once: true });
				allocation.defer(() => input.signal!.removeEventListener("abort", startExternalReleaseMonitor));
			}
		}
		committed = true;
		const resources = allocation.move();
		const session = {
			task: computation, sourceRoot,
			sealing: {
				transaction: undefined as Promise<WorkspaceTransactionCapture> | undefined,
				executions: 0,
				pendingOutlet: undefined as (ReservedProcess & { readonly computation: TimelineInterval }) | undefined,
				capture: undefined as Promise<WorkspaceTransactionDelta> | undefined,
				privateSince: undefined as number | undefined,
				hostSince: undefined as bigint | undefined,
			},
			onRetryAfterDelivery: input.onRetryAfterDelivery,
			onProcessTransfer: input.onProcessTransfer,
			onProcessTiming: input.onProcessTiming,
			reserved: prepared?.reservation,
			token,
			processRoot,
			projection,
			deniedPaths,
			producer,
			nestedProducer,
			boundary,
			scheduling,
			// The workspace's own repository stays read-only instead of exposing the snapshot's repository.
			...(gitDirectory ? { gitDirectory } : {}),
			workspace: input.workspace,
			inputs: input.inputs,
			invocation,
			controller,
			signal: input.signal ? AbortSignal.any([controller.signal, input.signal]) : controller.signal,
			sealSignal: AbortSignal.any([controller.signal, computation.publication, ...(input.lifetimeSignal ? [input.lifetimeSignal] : [])]),
			lifecycle: new RuntimeLifecycleLane(),
			// Completed reusable children and retained live frontiers produced by this preparation.
			preparedResults: 0,
			// One physical session setup, shared by every result that depended on it.
			preparation: undefined as TimelineDependency | undefined,
			probes: new SessionProbes(),
			onActorWait: input.onActorWait,
			resolveExternalReleased,
			// Concurrent writers retain their live trace or settled writes for ownership attribution.
			writers: workspaceWriterRecords(input.workspace),
			ownWriters: [] as SessionWriter[],
			writersByPid: new Map<number, SessionWriter[]>(),
			committedReplayedMetaByPath: new Map<string, CommittedReplayedMeta[]>(),
			fileEvidence: new WeakMap<object, SessionWriter>(),
			// Children write into their parent's captured output sockets.
			outputs: {
				topLevel: undefined as readonly [string, string] | undefined,
				nested: new Set<readonly [string, string]>(),
			},
			hostProof,
			hostWalk: undefined as SessionHostWalkCache | undefined,
			domain,
			metadata,
			mounts, privateWork, tmpStage,
			workspaceDomain,
			validationCache: createSharedValidationCache(),
			resources,
			privateStructure,
			privateUpper: upper,
		};
		computation.setPriority = (priority) => {
			if (!domain.closed) domain.priority?.(priority);
		};
		if (computation.domainBoosted) computation.setPriority(true);
		session.signal.addEventListener("abort", () => session.probes.clear(), { once: true });
		input.onExternalReleased?.(externalReleased);
		return { session, ready, readyAt, controller };
	}
	dispose(): Promise<void> {
		return (this.disposal ??= Promise.resolve().then(() => {
			this.replayedCommandConsumers.clear();
			this.pendingCertificates = undefined;
			this.publicationController.abort();
			const handoffs = this.handoffs.dispose();
			return this.resetNativeObservation()
				.finally(() => this.publications.drain())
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
		const dispatcher = await resolveLinuxExecHelper(this.options.heldExecBinary);
		// The exact confinement and tracer builds, not their versions: a patched fix changes what their certificates mean.
		nativeProcessLibrary(dispatcher);
		const [platformFingerprint, collector] = await Promise.all([
			this.resolvePlatformFingerprint(),
			executionDomainCollector(dispatcher),
		]);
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
			const probeContextControl = (channel: import("node:stream").Duplex) => {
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
			};
			const nsProbeStage = await mkdtemp(path.join("/var/tmp", "pi-spec-ns-probe-"));
			const probeDomain = collector.open();
			try {
				const privateUpper = path.join(physicalRoot, "private", "writes", "upper");
				const privateWork = path.join(physicalRoot, "private", "work");
				await Promise.all([
					mkdir(privateUpper, { recursive: true }),
					mkdir(privateWork, { recursive: true }),
				]);
				probeDomain.trace(true);
				const specPath = path.join(mountProbe, "ns-probe.bin");
				const probeEnv = definedProcessEnvironment(process.env);
				const homeDir = resolveUserHomeDir(probeEnv);
				const sockets = [collector.socket];
				await writeNamespaceSpecFile(specPath, {
					sourceRoot: logicalRoot,
					sandboxRoot: physicalRoot,
					privateUpper,
					privateWork,
					tmpStage: nsProbeStage,
					homeDir,
					maxProcesses: speculativeConfig().processReuse.maxProcesses,
					sockets,
					deniedPaths: [],
					cwd: logicalRoot,
				});
				const nsOutcome = await runSpawn(
					probeDomain.launchNamespace(specPath, [
						launcher,
						"--probe-context",
						logicalRoot,
						path.join(logicalRoot, "script-position"),
					]),
					{
						cwd: physicalRoot,
						environment: probeEnv,
						onControl: probeContextControl,
					},
				);
				if (nsOutcome.signal || nsOutcome.code !== 0)
					throw new Error("process execution context probe did not finish");
				if (!validProcessContext(executionContext))
					throw new Error("process execution context probe returned invalid data");
			} finally {
				probeDomain.close();
				await rm(nsProbeStage, { recursive: true, force: true }).catch(() => undefined);
			}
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
			confinement: "kernel_mount_ns",
			platformFingerprint,
			executionContext: sha256Digest(executionContext!.key),
			arch: process.arch,
			deniedPaths: sensitivePaths(this.options.storeRoot, this.options.deniedPaths),
		});
		return {
			fingerprint,
			observerFingerprint,
			executionContext: executionContext!,
			dispatcher,
			collector,
		};
	}
	private async dispatchHeld(
		session: ActiveSession,
		owner: SessionWriter,
		held: HeldExecProcess,
		root: ReturnType<typeof launchImages>,
		ready: ReadyBackend,
	): Promise<HeldExecDecision> {
		const native = { kind: "continue" } as const;
		if (owner.trace?.kind !== "traced" || session.lifecycle.sealed) return native;
		const source = owner.trace.tail;
		let target: string;
		let logicalCwd: string;
		try {
			target = await readlink(`/proc/${held.pid}/exe`);
		} catch {
			return native;
		}
		if (root.skip(held.pid, target)) return native;
		try {
			logicalCwd = await readlink(`/proc/${held.pid}/cwd`);
		} catch {
			return native;
		}
		if (!target.startsWith("/") || !logicalCwd.startsWith("/")) return native;
		let image;
		try {
			image = await open(`/proc/${held.pid}/exe`, "r");
		} catch {
			return native;
		}
		try {
			const imageSource = `/proc/${process.pid}/fd/${image.fd}`;
			const executable = session.projection.toPhysical(
				(await image.stat()).nlink ? target : target.replace(/ \(deleted\)$/, ""),
			);
			const cwd = session.projection.toPhysical(logicalCwd);
			if (!executable || !cwd) return native;
			// Transient newly compiled binaries or private overlay cwds run natively inside the mount namespace.
			const [exeExists, cwdExists] = await Promise.all([
				lstat(executable).then(
					() => true,
					() => false,
				),
				lstat(cwd).then(
					(info) => info.isDirectory(),
					() => false,
				),
			]);
			if (!exeExists || !cwdExists) return native;
			const snapshot = await inspectHeldExecProcess(held.pid, executable);
			const { context, environment, invocation, argv } = snapshot;
			const args = argv.slice(1);
			this.add(session.task, "requests");
			const requestID = session.task.metrics.requests;
			const eligibility = eligibleRequest(session, context, cwd, args, ready.executionContext, session.scheduling);
			if (typeof eligibility === "string") {
				this.setError(session.task, `process_bypass:${eligibility}`, "bypasses");
				return native;
			}
			const resumed = Promise.withResolvers<void>();
			const exited = Promise.withResolvers<HeldExecClock | undefined>();
			const start = (await source.read()).byPid.get(held.pid)?.length;
			if (start === undefined) return native;
			const domain: DomainExecution = {
				channel: owner.channel,
				pid: held.pid,
				ancestors: readProcessAncestors(held.pid),
				rootTrace: source,
				execution: { pid: held.pid, start },
				endpoints: context.outputEndpoints,
				scheduling: context.scheduling,
				resume: () => {
					session.signal.throwIfAborted();
					// A terminal receipt transfers this interval from live execution to independent sealing.
					const retire = () => exited.resolve(undefined);
					session.signal.addEventListener("abort", retire, { once: true });
					resumed.resolve();
					return exited.promise.finally(() => session.signal.removeEventListener("abort", retire));
				},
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
							exited.resolve(clock);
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
				const keys = processLookupKeys(observedPrototype);
				const { weakKey, commandKey } = keys;
				const image = session.projection.toLogical(executable);
				const launchPath = request.imageSource ?? image;
				const logicalCwd = session.projection.toLogical(request.cwd);
				let launchArgv: readonly [string, ...string[]] | undefined;
				const acquire = () => TimelineInterval.outside(() =>
					this.acquireProcess(keys, {
						projection: session.projection, scope: session.task.scope, session, signal,
						delivery: {
							onRetryAfterDelivery: outlet ? session.onRetryAfterDelivery : undefined,
							boostedWait: () => session.task.domainBoosted || isForegroundPriority(),
						},
					}),
				);
				const reserved = domain ? undefined : session.reserved;
				if (reserved) {
					session.reserved = undefined;
					if (reserved.key !== weakKey) this.handoffs.withdraw(reserved.work);
				}
				let lookup: Awaited<ReturnType<typeof acquire>> = reserved?.key === weakKey ? reserved : await acquire();
				let started: number | undefined;
				const namespace = async (command: readonly [string, ...string[]]) => {
					const ready = await this.resolveReady();
					const specPath = path.join(session.processRoot, `ns-spec-${requestID}.bin`);
					const homeDir = resolveUserHomeDir(request.environment);
					const sockets = [
						...new Set([
							ready.collector.socket,
							session.boundary.endpoint,
							...(channel ? [channel.socket] : []),
						]),
					];
					await writeNamespaceSpecFile(specPath, {
						sourceRoot: session.sourceRoot,
						sandboxRoot: session.workspace.sandboxRoot,
						gitDirectory: session.gitDirectory,
						metadataImage: session.workspace.metadataImage,
						privateUpper: session.privateUpper,
						privateWork: session.privateWork,
						tmpStage: session.tmpStage,
						homeDir,
						maxProcesses: speculativeConfig().processReuse.maxProcesses,
						sockets,
						deniedPaths: session.deniedPaths,
						cwd: logicalCwd,
						mounts: session.mounts,
					});
					signal.throwIfAborted();
					return session.domain.launchNamespace(specPath, command);
				};
				const prepareLaunch = async (): Promise<readonly [string, ...string[]]> => {
					const ready = await this.resolveReady();
					started = performance.now();
					if (!outputRoute) throw new Error("process_output_route_missing");
					const execStdioRoute =
						outputRoute.join("") +
						(request.stackLimit !== undefined ? `:${request.stackLimit}` : "") +
						(request.outputFlags ? `,${request.outputFlags.join(",")}` : "");
					const execArgs: [string, ...string[]] = [
						request.closeStdin ? "--exec-closed-input" : "--exec",
						execStdioRoute,
						request.argv0,
						launchPath,
						...request.args,
					];
					return [ready.dispatcher, "--output-channel=3", ...await namespace(execArgs)];
				};
				if (lookup.kind === "work" && !domain) {
					const work = lookup.work;
					try {
						launchArgv = await prepareLaunch();
						work.signal.throwIfAborted();
						if (this.handoffs.yieldToSuccessor(work)) lookup = await acquire();
					} catch (error) {
						this.handoffs.withdraw(work);
						throw error;
					}
				}
				if (lookup.kind === "hit") {
					const acquired = lookup;
					const { plan } = acquired;
					const binding = acquired.producer?.binding;
					const response = await TimelineInterval.outside(async (): Promise<DispatcherResponse | undefined> => {
						const { certificate } = plan;
						const replay = this.prepareReplay(plan, session.projection, {
							externalRoots: session.gitDirectory ? [session.gitDirectory] : undefined,
							acquired,
						});
						const { output, computation } = replay;
						const commit = async (destinations: ReadonlyMap<string, ExecutionPathProjection>) => {
							const startedAt = Date.now();
							const external: string[] = [], written: string[] = [], plain: string[] = [];
							const workspaceWrites: WorkspaceWriteRecord[] = [], writes: TracedWrite[] = [];
							const trace = (paths: string[], naming?: "symlink") =>
								writes.push({ at: startedAt, endAt: Infinity, opened: false, naming, paths, followFinal: paths.map(() => false) });
							for (const event of certificate.result.journal) {
								if (event.kind !== "workspace") continue;
								const target = event.path;
								const paths = [target];
								const symlink = event.before.kind === "symlink" || event.after.kind === "symlink";
								if (pathContains(session.sourceRoot, target) && !(session.gitDirectory && pathContains(session.gitDirectory, target))) {
									const physical = session.projection.toPhysical(target);
									if (physical && physical !== target) paths.push(physical);
									const relative = slash(path.relative(session.sourceRoot, target));
									written.push(relative);
									workspaceWrites.push({ operands: [{ path: relative, followFinal: false }], ...(symlink ? { naming: "symlink" } : {}) });
								} else external.push(target);
								if (symlink) trace(paths, "symlink");
								else plain.push(...paths);
							}
							if (plain.length) trace(plain);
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
								external, written, workspaceWrites, trace: { kind: "settled", writes },
							};
							this.trackReplayedCommandConsumer(commandKey, session.task);
							registerSessionWriter(session, writer);
							await replay
								.commitEffects(destinations)
								.then(
									() => {
										if (domain) {
											for (const dep of certificate.dependencyCertificate.dependencies) {
												if (dep.kind !== "metadata") continue;
												const entry: CommittedReplayedMeta = { pid: domain.pid, ancestors: domain.ancestors };
												let list = session.committedReplayedMetaByPath.get(dep.path);
												if (!list) session.committedReplayedMetaByPath.set(dep.path, (list = []));
												list.push(entry);
											}
										}
										acquired.settle?.(true, true);
									},
									(error) => {
										writer.evidence = undefined;
										acquired.settle?.(
											!(error instanceof EffectCommitFailure && error.disposition === "recoverable"),
										);
										throw error;
									},
								)
								.finally(() => {
									const endedAt = Date.now();
									writer.endedAt = endedAt;
									writer.trace = { kind: "settled", writes: writes.map((write) => ({ ...write, endAt: endedAt })) };
									if (writer.evidence) {
										const replayedObserved = new Map<string, WorkspaceObservedAccess>();
										for (const dependency of writer.evidence.dependencies) {
											if (!("path" in dependency) || !pathContains(session.sourceRoot, dependency.path)) continue;
											const rel = slash(path.relative(session.sourceRoot, dependency.path));
											const noFollow =
												dependency.kind === "symlink" ||
												(dependency.kind === "metadata" && !dependency.followSymlinks);
											const isDir =
												(dependency.kind === "directory" && dependency.entriesDigest !== undefined) ||
												dependency.kind === "metadata";
											mergeObservedAccess(replayedObserved, rel, {
												...(noFollow
													? { noFollowAt: endedAt, noFollowResolution: { unresolved: true } }
													: { followAt: endedAt, followResolution: { unresolved: true } }),
												...(isDir ? (noFollow ? { dirNoFollowAt: endedAt } : { dirFollowAt: endedAt }) : {}),
											});
										}
										writer.observed = replayedObserved;
									}
								});
							this.recordHit(session.task, acquired, replay.observedMs, !!outlet);
							recordProcessDependency(session.task, computation, domain?.pid);
							if (!outlet && binding && this.handoffs.resolveBinding(binding, session.task.scope))
								session.task.executionBindings.set(requestID, binding);
						};
						const mounted = certificate.result.journal.some((event) =>
							event.kind === "workspace" && resolveSessionMount(session.mounts, event.path)?.kind !== "workspace");
						let committed = false;
						const decision = (pid: number, code: number): HeldExecDecision => {
							const lease = new DisposableStack();
							let destinations = new Map<string, ExecutionPathProjection>();
							return {
								kind: "replay",
								validate: () => {
									if (!replay.validate()) return false;
									if (mounted) {
										const bound = replayDestinations(session, pid, certificate.result.journal, lease);
										if (!bound) return false;
										destinations = bound;
									}
									return true;
								},
								output: domain ? output : [],
								exitCode: code,
								...(domain && replay.outputStatusFlags ? { outputStatusFlags: replay.outputStatusFlags } : {}),
								commit: async () => {
									try {
										await commit(destinations);
										committed = true;
									} finally {
										lease.dispose();
									}
								},
								settle: (consumed) => {
									lease.dispose();
									acquired.settle?.(consumed);
								},
							};
						};
						if (domain && replay.exit.kind === "code")
							return { kind: "hit", held: decision(domain.pid, replay.exit.code) };
						try {
							if (domain) return { kind: "bypass" };
							if (!replay.validate()) return;
							if (mounted) {
								// Hold only the new filesystem view. The outlet already owns the result and output.
								const { dispatcher } = await this.resolveReady();
								const argv = await namespace([dispatcher, "--probe-clean-fds"]);
								await session.boundary.trace({
									sourceRoot: session.sourceRoot, scope: session.task.scope, signal, descriptors: false,
									decide: async ({ pid }) => {
										snapshotPrivateRoots(session.mounts);
										return decision(pid, 0);
									},
								}, () => runSpawn(argv, {
									held: true, cwd: request.cwd, environment: request.environment, signal,
									onAbort: () => session.domain.kill(), timeout: outlet?.timeout,
								}));
								if (!committed) return;
							} else await commit(new Map());
							return { kind: "hit", output, exit: replay.exit };
						} finally {
							acquired.settle?.(false);
						}
					}).catch((error) => {
						acquired.settle?.(false);
						throw error;
					});
					if (response) return response;
					signal.throwIfAborted();
					const work = this.handoffs.begin({ ...keys, key: weakKey, scope: session.task.scope }, {
						ownership: session.task.ownership, executablePath: keys.executablePath, commandKey,
					});
					lookup = { kind: "work", work, joined: lookup.joined };
				}
				const acquired = lookup;
				if (acquired.kind !== "work") throw new Error("process work reservation failed");
				this.add(session.task, outlet ? "wholeCommandMisses" : "misses");
				let handoffOwned = true;
				try {
					TimelineInterval.group(preparation, session);
					recordProcessDependency(session.task, ownedDependency(preparation), domain?.pid);
					const work = acquired.work;
					if (!domain) launchArgv ??= await prepareLaunch();
					started ??= performance.now();
					// A reservation may predate workspace allocation. Only charge the execution interval.
					const executionStart = reserved?.work === work ? started : work.startedAt;
					// Top-level outlet shares the session's enclosing transaction read-only; session.seal() owns finishing it.
					const transaction = outlet
						? await session.sealing.transaction!
						: await session.workspace.transactions.begin({ owner: session.token });
					let outcome: SpawnOutcome | undefined;
					let reusable: boolean | undefined;
					let transactionFinishing = false;
					let releaseRunning: (() => void) | undefined;
					let activeProbe: Promise<LiveAdoptabilityResult | undefined> | undefined;
					let stage = "capture";
					let dependencyCertificate: DynamicDependencyCertificate | undefined;
					let certificateID: Sha256Digest | undefined;
					let unattributed: ExecutionObservation | undefined;
					let writer: SessionWriter | undefined;
					let observedSubtree: ExecutionSubtreeSelection | undefined;
					let resolveOwnership: (() => void) | undefined;
					const failureDetail = (error: unknown) =>
						`${errorMessage(error)}; process=${JSON.stringify({
							stage,
							requestID,
							weakKey,
							scope: session.task.scope,
							workspace: session.workspace.sandboxRoot,
							executable: observedPrototype.executablePath,
							certificateID,
							complete: dependencyCertificate?.complete,
							taints: dependencyCertificate?.taints,
						})}`;
					try {
						const runHostSince = outlet
							? (session.sealing.hostSince ?? session.hostProof.version())
							: session.hostProof.version();
						const privateBefore = outlet ? undefined : await capturePrivateState(session);
						let rootPid: number | undefined;
						const tail =
							domain?.rootTrace ??
							traceTail(session.metadata, logicalCwd, {
								rootPid: () => rootPid,
								launchPath,
								guardFilesystemSemanticsWithin: [session.workspace.sandboxRoot, session.sourceRoot],
								hermeticNetwork: true,
							});
						let stopHandoff: (() => void) | undefined;
						let probeStopped = false;
						let stickyVerdict: LiveAdoptabilityResult | undefined;
						let lastHostChangeEpoch = -1;
						const changedWorkspacePaths = new Set<string>();
						let observeInputs: ReturnType<typeof watchExecutionInputs> | undefined;
						const runProbeBody: (prefetchedSnap?: TraceTail) => Promise<LiveAdoptabilityResult | undefined> = domain
							? async (prefetchedSnap?: TraceTail) => {
									const snap = prefetchedSnap === tail ? prefetchedSnap : await tail.read();
									if (probeStopped || session.signal.aborted || work.signal.aborted) return undefined;
									observeInputs ??= watchExecutionInputs(domain.execution, acceptedReplayTaints());
									const { blockingReason, readPaths } = observeInputs(snap);
									if (blockingReason) return (stickyVerdict = { reason: blockingReason });
									const changes = session.workspace.sourceChanges?.({
										includeExcluded: true,
										...(lastHostChangeEpoch >= 0 ? { afterEpoch: lastHostChangeEpoch } : {}),
									});
									if (changes && !changes.uncertain) {
										if (changes.epoch !== undefined && changes.epoch >= 0) lastHostChangeEpoch = changes.epoch;
										for (const changed of changes.paths)
											if (!containsAnyFilesystemPath(session.deniedPaths, changed)) changedWorkspacePaths.add(changed);
										for (const changed of changedWorkspacePaths) {
											const phys = session.projection.toPhysical(changed);
											if (
												readPaths.has(changed) ||
												(phys && readPaths.has(phys)) ||
												session.committedReplayedMetaByPath
													.get(changed)
													?.some((e) => e.pid === domain.pid || e.ancestors?.includes(domain.pid))
											) {
												this.setError(undefined, `actor_running_input_changed:${changed}`);
												return (stickyVerdict = { reason: `input_changed:${changed}`, transient: true });
											}
										}
									}
									return undefined;
								}
							: (() => {
						let lastTailVersion = -1;
						let lastHostCheckTailVersion = -1;
						let checkedWriteIndex = 0;
						const checkedReads = new Set<string>();
						const checkedListings = new Set<string>();
						const checkedMetadata = new Set<string>();
						const checkedHostFileStamps = new Map<string, string>();
						const changedWorkspaceFiles = new Set<string>();
						const isExcludedExternalInput = (
							target: string,
							processCfg: ReturnType<typeof speculativeConfig>["processReuse"],
						) =>
							pathContains(session.sourceRoot, target) ||
							pathContains(session.workspace.sandboxRoot, target) ||
							pathContains(session.processRoot, target) ||
							containsAnyFilesystemPath(processCfg.contentAddressedPaths, target) ||
							Boolean(classifyObservedSpecialPath(target, processCfg, true)) ||
							processCfg.stableDevices.includes(target) ||
							Boolean(session.gitDirectory && pathContains(session.gitDirectory, target));
						const isPrivateShadowedHostTarget = (target: string): boolean => {
							try {
								lstatSync(privateBackingPath(session, target), { bigint: true });
								return true;
							} catch (error) {
								return !missing(error);
							}
						};
						const checkHostInputStale = async (
							snap: TraceTail,
						): Promise<LiveAdoptabilityResult | undefined> => {
							const sameTail = snap.version === lastHostCheckTailVersion;
							const changes = session.workspace.sourceChanges?.({
								includeExcluded: true,
								...(lastHostChangeEpoch >= 0 ? { afterEpoch: lastHostChangeEpoch } : {}),
							});
							if (!changes || changes.uncertain) return undefined;
							const hostEpoch = changes.epoch ?? -1;
							if (hostEpoch >= 0) lastHostChangeEpoch = hostEpoch;
							lastHostCheckTailVersion = snap.version;
							const newlyChangedFiles: string[] = [];
							for (const changed of changes.paths) {
								if (containsAnyFilesystemPath(session.deniedPaths, changed)) continue;
								changedWorkspaceFiles.add(changed);
								newlyChangedFiles.push(changed);
							}
							const fsExcludes = speculativeConfig().filesystem.excludes;
							const maxBytes = speculativeConfig().processReuse.maxRequestBytes;
							if (transaction.readBefore) {
								for (const changed of sameTail ? newlyChangedFiles : changedWorkspaceFiles) {
									const relative = relativeFilesystemPath(session.sourceRoot, changed);
									if (relative === undefined || hasExcludedSegment(relative, fsExcludes)) continue;
									const phys = session.projection.toPhysical(changed);
									const obsTargets = phys && phys !== changed ? [changed, phys] : [changed];
									if (!obsTargets.some((t) => snap.readPaths?.has(t))) continue;
									let hostStat: BigIntStats;
									try {
										hostStat = lstatSync(changed, { bigint: true });
									} catch (error) {
										if (missing(error)) {
											const before = await transaction.readBefore(slash(relative), maxBytes).catch(() => undefined);
											if (before) {
												this.setError(undefined, `actor_running_input_changed:${changed}`);
												return { reason: `input_changed:${changed}`, transient: true };
											}
										}
										continue;
									}
									const stamp = `${hostStat.dev}:${hostStat.ino}:${hostStat.size}:${hostStat.mtimeNs}:${hostStat.ctimeNs}`;
									if (checkedHostFileStamps.get(changed) === stamp) continue;
									const before = await transaction.readBefore(slash(relative), maxBytes).catch(() => undefined);
									if (!before) continue;
									try {
										await assertNoSymlinkPath(session.sourceRoot, changed);
										const current = await captureStableFile(changed, maxBytes);
										this.add(undefined, "validationFilesRead", current.shared ? 0 : 1);
										this.add(undefined, "validationBytesRead", current.shared ? 0 : current.bytesRead);
										if (sha256Digest(before) !== `sha256:${current.hash}`) {
											this.setError(undefined, `actor_running_input_changed:${changed}`);
											return { reason: `input_changed:${changed}`, transient: true };
										}
										checkedHostFileStamps.set(changed, stamp);
									} catch {
										return { reason: `input_changed:${changed}`, transient: true };
									}
								}
							}
							return undefined;
						};
						return async (prefetchedSnap?: TraceTail): Promise<LiveAdoptabilityResult | undefined> => {
							const recordVerdict = (verdict: LiveAdoptabilityResult) => (stickyVerdict = verdict);
							const snap = prefetchedSnap === tail ? prefetchedSnap : await tail.read();
							if (probeStopped || session.signal.aborted || work.signal.aborted) return undefined;
								if (snap.version !== lastTailVersion) {
								lastTailVersion = snap.version;
								const accepted = acceptedReplayTaints();
								const blocking = [...(snap.blockingTaints ?? [])].filter((t) => !accepted.includes(t));
								if (blocking.length) {
									const detail = blocking.map((t) =>
										t === "unsupported_syscall" && snap.blockingUnsupportedSyscall
											? `${t}:${snap.blockingUnsupportedSyscall}`
											: t === "ipc" && snap.blockingIpcDetail
												? `${t}:${snap.blockingIpcDetail}`
												: t === "trace_incomplete" && snap.blockingIncompleteDetail
													? `${t}:probe:${snap.blockingIncompleteDetail}`
													: t,
									);
									return recordVerdict({ reason: `taint:${detail.join(",")}` });
								}
								if (snap.lockConflicts?.size && !accepted.includes("ipc")) {
									const first = snap.lockConflicts.values().next().value!;
									return recordVerdict({
										reason: `taint:ipc:${first.syscall}:${first.result}:${first.path}`,
										transient: true,
									});
								}
								const processCfg = speculativeConfig().processReuse;
								const stableDevices = processCfg.stableDevices;
								const since = session.sealing.privateSince ?? 0;
								const fsExcludes = speculativeConfig().filesystem.excludes;
								const sourcePrefix = session.sourceRoot === "/" ? "/" : `${session.sourceRoot}/`;
								const sandboxPrefix =
									session.workspace.sandboxRoot === "/" ? "/" : `${session.workspace.sandboxRoot}/`;
								while (checkedWriteIndex < snap.writes.length) {
									const write = snap.writes[checkedWriteIndex++]!;
									// Broker open confirmations and pipe/socket endpoints reconcile at seal time in observeExecution.
									if (!write.paths?.length) continue;
									for (const rawTarget of write.paths) {
										const resolvedRaw = path.posix.resolve(rawTarget);
										const isGitOverlayTarget = Boolean(
											session.gitDirectory && pathContains(session.gitDirectory, resolvedRaw),
										);
										const relExcluded = isGitOverlayTarget
											? undefined
											: (relativeUnderNormalizedRoot(session.workspace.sandboxRoot, sandboxPrefix, rawTarget) ??
												relativeUnderNormalizedRoot(session.sourceRoot, sourcePrefix, rawTarget));
										if (relExcluded !== undefined) {
											if (hasExcludedSegment(relExcluded, fsExcludes)) {
												const hostExcluded = path.posix.join(session.sourceRoot, relExcluded);
												if (write.irrevocable)
													return recordVerdict({ reason: `top_evidence:mutable:excluded_write:probe:${hostExcluded}` });
												try {
													lstatSync(hostExcluded, { bigint: true });
													return recordVerdict({ reason: `top_evidence:mutable:excluded_write:probe:${hostExcluded}` });
												} catch (error) {
													if (!missing(error))
														return recordVerdict({ reason: `top_evidence:mutable:excluded_write:probe:${hostExcluded}` });
													continue;
												}
											}
											continue;
										}
										const target = resolvedRaw;
										if (
											stableDevices.includes(target) ||
											/^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target) ||
											pathContains(session.processRoot, target)
										)
											continue;
										try {
											const hostStat = lstatSync(target, { bigint: true });
											if (
												(!hostStat.isDirectory() && since > 0 && Number(hostStat.ctimeMs) > since) ||
												(!hostStat.isFile() && !hostStat.isDirectory())
											)
												return recordVerdict({ reason: `external_write:${target}` });
										} catch {
											/* Missing or unreadable external path is verified at seal time. */
										}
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
										return recordVerdict({ reason: `metadata_changed:${target}` });
									} catch {
										/* Vanished private object or unreadable path is verified at seal time. */
									}
								}
								if (processCfg.volatilePaths.length) {
									const checkVolatile = (rawPath: string, listed: boolean): string | undefined => {
										if (rawPath.split("/").includes("..")) return undefined;
										const target = path.posix.resolve(rawPath);
										if (
											!containsAnyFilesystemPath(processCfg.volatilePaths, target) ||
											snap.writtenPaths?.has(target) ||
											isExcludedExternalInput(target, processCfg) ||
											isPrivateShadowedHostTarget(target)
										)
											return undefined;
										try {
											const hostStat = lstatSync(target, { bigint: true });
											if (!hostStat.isSymbolicLink() && (hostStat.isFile() || (listed && hostStat.isDirectory())))
												return `top_evidence:mutable:volatile:probe:${target}`;
										} catch {
											/* Absent or private volatile path is verified at seal time. */
										}
										return undefined;
									};
									for (const rawRead of snap.readPaths ?? []) {
										if (checkedReads.has(rawRead)) continue;
										checkedReads.add(rawRead);
										const reason = checkVolatile(rawRead, Boolean(snap.listedPaths?.has(rawRead)));
										if (reason) return recordVerdict({ reason });
									}
									for (const rawListed of snap.listedPaths ?? []) {
										if (checkedListings.has(rawListed)) continue;
										checkedListings.add(rawListed);
										const reason = checkVolatile(rawListed, true);
										if (reason) return recordVerdict({ reason });
									}
								}
								}
								const stale = await checkHostInputStale(snap);
								return stale ? recordVerdict(stale) : undefined;
						};
						})();
						const probeSelfUnadoptable = (prefetchedSnap?: TraceTail): Promise<LiveAdoptabilityResult | undefined> => {
							if (stickyVerdict) return Promise.resolve(stickyVerdict);
							if (probeStopped || session.signal.aborted || work.signal.aborted) return Promise.resolve(undefined);
							if (activeProbe) return activeProbe;
							const pending = runProbeBody(prefetchedSnap)
								.catch((error) => {
									if (probeStopped || session.signal.aborted || work.signal.aborted || errorMessage(error) === "execution trace closed")
										return undefined;
									return (stickyVerdict = { reason: `trace:${errorMessage(error)}` });
								})
								.finally(() => {
									if (activeProbe === pending) activeProbe = undefined;
								});
							return (activeProbe = pending);
						};
						const failRunningHandoff = (hit: LiveAdoptabilityResult) => {
							stopHandoff?.();
							if (!domain && session.invocation)
								markSessionUnadoptable(session.task, hit.reason, { transient: hit.transient });
							this.handoffs.complete(weakKey, work);
							if (
								!domain &&
								(hit.reason.startsWith("trace:") ||
									hit.reason === "input_changed" ||
									hit.reason.startsWith("input_changed:"))
							)
								session.controller.abort();
						};
						let stopRoot: (() => void) | undefined;
						if (!domain && session.onActorWait) {
							const probe: LiveProbe = async (snap) => {
								if (probeStopped || session.task.incompleteReasons.size || session.signal.aborted) return true;
								const hit = await probeSelfUnadoptable(snap);
								if (hit && !probeStopped) markSessionUnadoptable(session.task, hit.reason, { transient: hit.transient });
								return !!hit;
							};
							stopRoot = () => session.probes.remove(probe);
							session.onActorWait((signal) => {
								if (!probeStopped && !session.signal.aborted) return session.probes.watch(tail, probe, signal);
							});
						}
						const releaseAdvance = this.handoffs.observeRunning(weakKey, work, async () => {
							const check: LiveProbe = async (prefetchedSnap) => {
								if (probeStopped || session.signal.aborted || work.signal.aborted) return true;
								const hit = await probeSelfUnadoptable(prefetchedSnap);
								if (hit) {
									failRunningHandoff(hit);
									return true;
								}
								if (session.workspace.sourceChanges?.()?.uncertain) {
									failRunningHandoff({ reason: "input_changed" });
									return true;
								}
								return false;
							};
							if (await check()) return false;
							if (!probeStopped) stopHandoff ??= session.probes.watch(tail, check);
							return true;
						});
						releaseRunning = () => {
							probeStopped = true;
							stopHandoff?.();
							stopRoot?.();
							releaseAdvance();
						};
						const processStarted = performance.now();
						const ownershipSettled = Promise.withResolvers<void>();
						resolveOwnership = ownershipSettled.resolve;
						writer = {
							channel,
							id: `${session.token}:${requestID}`,
							owner: session.token,
							order: ++sessionWriterSequence,
							startedAt: Date.now(),
							ownershipReady: ownershipSettled.promise,
							...(domain ? { pid: domain.pid } : { trace: { kind: "traced", tail } }),
						};
						registerSessionWriter(session, writer);
						stage = "execution";
						let outputEndpoints = domain?.endpoints;
						let completedObservation: ExecutionObservation | undefined;
						const proofOwners = new Set<SessionWriter>();
						const observe = () =>
							completedObservation
								? Promise.resolve(completedObservation)
								: (async () => {
										const fsExcludes = speculativeConfig().filesystem.excludes;
										const sourcePrefix = session.sourceRoot === "/" ? "/" : `${session.sourceRoot}/`;
										const sandboxPrefix = session.workspace.sandboxRoot === "/" ? "/" : `${session.workspace.sandboxRoot}/`;
										const upperRoot = session.privateUpper;
										const isEphemeralCandidate = (raw: string): boolean => {
											const relSandbox = relativeUnderNormalizedRoot(session.workspace.sandboxRoot, sandboxPrefix, raw);
											if (relSandbox !== undefined) return hasExcludedSegment(relSandbox, fsExcludes);
											const relSource = relativeUnderNormalizedRoot(session.sourceRoot, sourcePrefix, raw);
											if (relSource !== undefined) return hasExcludedSegment(relSource, fsExcludes);
											return true;
										};
										const checkEphemeralAbsent = (target: string): boolean => {
											const checkPaths: string[] = [target];
											const liveOverlay = resolvePrivateOverlay(session.mounts, target);
											if (liveOverlay) {
												const relFromRoot = target.replace(/^\/+/, "");
												if (relFromRoot) checkPaths.push(path.join(upperRoot, relFromRoot));
												checkPaths.push(path.join(liveOverlay.overlay.upperDir, liveOverlay.relative));
											} else if (pathContains(session.workspace.sandboxRoot, target)) {
												checkPaths.push(path.join(session.sourceRoot, path.posix.relative(session.workspace.sandboxRoot, target)));
											} else if (pathContains(session.sourceRoot, target)) {
												checkPaths.push(path.join(session.workspace.sandboxRoot, path.posix.relative(session.sourceRoot, target)));
											} else {
												const relFromRoot = target.replace(/^\/+/, "");
												if (relFromRoot) checkPaths.push(path.join(upperRoot, relFromRoot));
											}
											for (const checkPath of checkPaths) {
												try {
													const st = lstatSync(checkPath, { bigint: true });
													if (st.isCharacterDevice() && st.rdev === 0n) continue;
													return false;
												} catch (error) {
													if (!missing(error)) return false;
												}
											}
											return true;
										};
										const res = await observeExecutionInterval(
											tail,
											{
												image, cwd: logicalCwd, execution: domain?.execution, outputEndpoints,
												outputFlags: domain?.execution ? (request.outputFlags ?? ([0, 0] as const)) : undefined,
												captureOutput: Boolean(domain?.execution || outputEndpoints),
												platformFingerprint: observedPrototype.platformFingerprint,
												scheduling: domain ? domain.scheduling : session.scheduling, signal: sealSignal,
											},
											{
												guardFilesystemSemanticsWithin: [session.workspace.sandboxRoot, session.sourceRoot],
												hasEffectPreimage: true,
												isEphemeralCandidate, ephemeralFilter: isEphemeralCandidate, checkEphemeralAbsent,
												observeOptions: {
													controlledSocket: channel?.socket, launchPath,
													brokeredWrites: (pid) => brokeredWrites(session, pid, writer),
													privateUpper: upperRoot, dispatcherSocket: session.boundary.endpoint,
													fileEvidence: (line) => {
														const owner = session.fileEvidence.get(line);
														if (!owner || owner === writer) return false;
														proofOwners.add(owner);
														return true;
													},
													...(session.gitDirectory ? { externalRoots: [session.gitDirectory] } : {}),
													hermeticNetwork: true,
												},
											},
										);
										if (res.subtree) observedSubtree = res.subtree;
										return res.observation!;
									})();
						const sealSignal = AbortSignal.any([outlet ? session.signal : session.sealSignal, work.signal]);
						const yieldSeal = async () => {
							sealSignal.throwIfAborted();
							await waitForForegroundDrain(sealSignal);
							if (session.task.demand) await waitForForegroundIdle(sealSignal, session.task.demand.signal);
							sealSignal.throwIfAborted();
						};
						if (domain) {
							const clock = await domain.resume();
							if (!clock) throw session.signal.reason ?? new Error("process_exit_unproven");
							sealSignal.throwIfAborted();
							const events = (await domain.rootTrace.read()).byPid.get(domain.pid);
							const status = events?.findLast((event) => event.name === "terminated")?.result;
							if (status === undefined) throw new Error("process_exit_unproven");
							writer.endedAt = Date.now();
							const signal = status & 127;
							outcome = {
								code: signal ? null : status >> 8,
								signal: signal
									? ((Object.entries(os.constants.signals).find(
											([, number]) => number === signal,
										)?.[0] as NodeJS.Signals) ?? "SIGKILL")
									: null,
								output: [],
							};
						} else {
							const ready = await this.resolveReady();
							const root = launchImages(launchPath, [ready.dispatcher], () => snapshotPrivateRoots(session.mounts));
							outcome = await session.boundary
								.trace(
									{
										sourceRoot: session.sourceRoot,
										scope: session.task.scope,
										signal,
										descriptors: false,
										decide: (held) => this.dispatchHeld(session, writer!, held, root, ready),
									},
									() =>
										runSpawn(launchArgv!, {
											held: true,
											onSpawn: (child) => {
												if (outlet) child.once("spawn", () => this.handoffs.launched(work, session.onProcessTransfer));
												root.pid = rootPid = child.pid;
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
											onAbort: () => session.domain.kill(),
											onData: outlet?.onData,
											...(outlet && session.onProcessTiming ? { onProcessTiming: session.onProcessTiming } : {}),
											timeout: outlet?.timeout,
											...(outlet && session.invocation?.commandTransport === "stdin"
												? { stdin: Buffer.from(outlet.command, "utf8") }
												: {}),
										}),
								)
								.finally(() => {
									writer!.endedAt = Date.now();
								});
							session.signal.throwIfAborted();
							sealSignal.throwIfAborted();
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
									fd: outputRoute![0] === event.fd ? 1 : 2,
								})),
							};
						const observedProcessMs = Math.max(0, performance.now() - processStarted);
						releaseRunning();
						await yieldSeal();
						try {
							transactionFinishing = true;
							const observing = observe();
							// Notify waiters immediately once trace parsing detects blocking taints, before transaction.finish / privateCommits.
							void observing.then(
								(obs) => {
									const acceptedNow = acceptedReplayTaints();
									const earlyStructuralIncomplete = obs.incompleteReasons.filter(
										(reason) => !OUTPUT_CAPTURE_INCOMPLETE_REASONS.has(reason),
									);
									const earlyOutputOnly =
										obs.incompleteReasons.length > 0 && earlyStructuralIncomplete.length === 0;
									const obsBlocking = obs.taints.filter(
										(t) => !(earlyOutputOnly && t === "trace_incomplete") && !acceptedNow.includes(t),
									);
									if (obsBlocking.length > 0) {
										this.handoffs.complete(weakKey, work);
										if (outlet) {
											const transientLockOnly = this.isTransientIpcOnly([obs]);
											const detail = [...new Set(obsBlocking)]
												.map((t) =>
													t === "ipc" && obs.ipcDetail
														? `${t}:${obs.ipcDetail}`
														: t === "trace_incomplete" && earlyStructuralIncomplete[0]
															? `${t}:observe:${earlyStructuralIncomplete[0]}`
															: t,
												)
												.join(",");
											const reason = `taint:${detail}`;
											if (session.invocation)
												markSessionUnadoptable(session.task, reason, { transient: transientLockOnly });
										}
									}
								},
								() => undefined,
							);
							const own = writer!;
							const named = workspaceOperand([session.workspace.sandboxRoot, session.sourceRoot]);
							const closedWriterPids = (obs: ExecutionObservation) =>
								obs.complete &&
								!obs.taints.some((taint) =>
									["network", "ipc", "unsupported_syscall"].includes(taint),
								)
									? obs.pids
									: undefined;
							const buildObservedMap = (observation: ExecutionObservation) => {
								const observedMap = new Map<string, WorkspaceObservedAccess>();
								for (const item of observation.paths) {
									const name = named(item.path);
									if (name === undefined) continue;
									const isListed = "listed" in item && Boolean(item.listed);
									const follow =
										item.role === "metadata" ? item.followSymlinks : item.followSymlinks !== false;
									// Opened or listed descriptors can keep reading until exit; missing/unbounded records fall back to endedAt.
									const rawAt = observation.observedAt?.get(name);
									const at = isListed || rawAt === undefined || !Number.isFinite(rawAt) ? own.endedAt! : rawAt;
									const entrySensitiveDirMeta =
										item.role === "metadata" &&
										(!item.fields ||
											item.fields.some(
												(field) =>
													field === "mtimeNs" ||
													field === "ctimeNs" ||
													field === "nlink" ||
													field === "size" ||
													field === "blocks",
											));
									const isDir = isListed || entrySensitiveDirMeta;
									const resolution = observation.observedResolved?.get(`${follow ? 1 : 0}\0${name}`) ?? {
										unresolved: true as const,
									};
									mergeObservedAccess(observedMap, name, {
										...(follow
											? { followAt: at, followResolution: resolution }
											: { noFollowAt: at, noFollowResolution: resolution }),
										...(isDir ? (isListed || follow ? { dirFollowAt: at } : { dirNoFollowAt: at }) : {}),
									});
								}
								return observedMap;
							};
							const ownership = () =>
								observing.then(async (observation) => {
									own.pids = observation.pids;
									own.closedPids = closedWriterPids(observation);
									// Direct PID-indexed lookup avoids scanning all historical writers on every leaf settlement.
									const collectDescendants = () => {
										const found: SessionWriter[] = [];
										for (const pid of observation.pids ?? []) {
											const entries = session.writersByPid.get(pid);
											if (!entries) continue;
											for (const other of entries) if (other.order > own.order) found.push(other);
										}
										return found;
									};
									const awaited = new Set<SessionWriter>([own]);
									for (;;) {
										const pendingChildren = collectDescendants().filter(
											(other) => !awaited.has(other) && other.ownershipReady !== undefined,
										);
										if (!pendingChildren.length) break;
										for (const child of pendingChildren) awaited.add(child);
										await Promise.allSettled(pendingChildren.map((child) => child.ownershipReady));
									}
									const children = collectDescendants();
									const descendants = (own.descendants = [
										...new Set(children.flatMap((child) => [child, ...(child.descendants ?? [])])),
									]);
									own.written = observation.written ?? [];
									own.workspaceWrites = observation.workspaceWrites ?? [];
									own.observed = buildObservedMap(observation);
									ownershipSettled.resolve();
									const acceptedNow = acceptedReplayTaints();
									const { outputOnly: ownOutputOnly } = classifyObservationIncomplete(observation);
									const ownBlocking = observation.taints.filter(
										(taint) => !(ownOutputOnly && taint === "trace_incomplete") && !acceptedNow.includes(taint),
									);
									let excludedWorkspaceWrite: string | undefined;
									const fsExcludes = speculativeConfig().filesystem.excludes;
									if (fsExcludes.length) {
										for (const name of [...own.written, ...descendants.flatMap((d) => d.written ?? [])]) {
											if (hasExcludedSegment(name, fsExcludes)) {
												excludedWorkspaceWrite = path.join(session.sourceRoot, name);
												break;
											}
										}
										if (outlet && excludedWorkspaceWrite && session.invocation)
											markSessionUnadoptable(session.task, `top_evidence:mutable:excluded_write:ownership:${excludedWorkspaceWrite}`);
									}
									const skipContent = ownBlocking.length > 0 || Boolean(excludedWorkspaceWrite);
									const owned = writerOwnership(session, [own, ...descendants]);
									return owned && skipContent ? { ...owned, skipContent: true } : owned;
								});
							let delta: WorkspaceTransactionDelta | undefined;
							let observation: ExecutionObservation;
							if (outlet) {
								await ownership();
								observation = await observing;
							} else {
								const captures = [transaction.finish(ownership, sealSignal), observing] as const;
								[delta, observation] = await Promise.all(captures).catch(async (error: unknown) => {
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
							}
							try {
							if (domain && observation.output) outcome = { ...outcome, output: observation.output };
							own.pids ??= observation.pids;
							own.closedPids ??= closedWriterPids(observation);
							own.written ??= observation.written ?? [];
							own.workspaceWrites ??= observation.workspaceWrites ?? [];
							own.observed ??= buildObservedMap(observation);
							own.external = observation.external ?? [];
							ownershipSettled.resolve();
							const { structural: structuralIncomplete, outputOnly: outputOnlyIncomplete } =
								classifyObservationIncomplete(observation);
							if (observation.incompleteReasons.length) {
								this.setError(session.task, `trace:${observation.incompleteReasons.join(",")}`);
								if (outlet) {
									for (const reason of structuralIncomplete)
										markSessionUnadoptable(session.task, `nested_trace:${reason}`);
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
							const ownObservation =
								channel && structuralObservation.controlledSocketUsed
									? await channel.observe(structuralObservation)
									: structuralObservation;
							const ownTracedPids = new Set(own.pids ?? []);
							const sources = evidenceSources([...(own.descendants ?? []), ...proofOwners]).filter(
								(child) =>
									child.evidence !== undefined ||
									child.replayed ||
									child.pid === undefined ||
									!ownTracedPids.has(child.pid) ||
									(child.channel !== undefined && child.channel !== own.channel),
							);
							const observed = [
								ownObservation,
								...sources.flatMap((child) => child.observation ?? []),
							];
							const accepted = acceptedReplayTaints();
							const earlyBlockingTaints = [
								...new Set(
									observed
										.flatMap((part) => part.taints)
										.filter((taint) => !accepted.includes(taint)),
								),
							];
							if (outlet) {
								own.observation = ownObservation;
								if (earlyBlockingTaints.length > 0) {
									const transientLockOnly = this.isTransientIpcOnly(observed);
									const ipcPart = observed.find((part) => part.ipcDetail);
									const ipcDetail = ipcPart?.ipcDetail
										? `${ipcPart === ownObservation ? "root:" : "child:"}${ipcPart.ipcDetail}`
										: undefined;
									const incompletePart = observed.find((part) => part.incompleteReasons.length > 0);
									const incompleteDetail = incompletePart?.incompleteReasons[0]
										? `${incompletePart === ownObservation ? "root:" : "child:"}${incompletePart.incompleteReasons[0]}`
										: undefined;
									const detail = earlyBlockingTaints
										.map((t) =>
											t === "ipc" && ipcDetail
												? `${t}:${ipcDetail}`
												: t === "trace_incomplete" && incompleteDetail
													? `${t}:merged:${incompleteDetail}`
													: t,
										)
										.join(",");
									if (session.invocation) markSessionUnadoptable(session.task, `taint:${detail}`, { transient: transientLockOnly });
									if (!session.task.metrics.lastError) this.setError(session.task, `taint:${detail}`);
								}
								const computation = recordExecutionComputation(
									session,
									executionStart,
									preparation,
									observation.pids,
									domain?.pid,
								);
								if (
									!outputOnlyIncomplete &&
									!earlyBlockingTaints.length &&
									session.sealing.executions === 1 &&
									!session.signal.aborted
								) {
									if (channel && observation.controlledSocketUsed) await channel.validate();
									if (session.sealing.executions === 1 && !session.signal.aborted) {
										handoffOwned = false;
										session.sealing.pendingOutlet = {
											weakKey,
											work,
											commandKey,
											prototype: observedPrototype,
											output: outcome!.output,
											exit: exitOutcome(outcome!),
											observation: ownObservation,
											observedProcessMs,
											computation,
										};
									}
								}
							} else {
							if (ownObservation.complete && !ownObservation.incompleteReasons.length)
								unattributed = ownObservation;
							if (!delta!.complete) {
								stage = "transaction_capture";
								throw new Error(`workspace transaction is incomplete: ${delta!.reason}`);
							}
							const { before, effects } = delta!;
							stage = "dependencies";
							sealSignal.throwIfAborted();
							const external = await privateCommits(
								session,
								own.startedAt,
								[own, ...(own.descendants ?? [])],
								privateBefore,
							);
							if (earlyBlockingTaints.length > 0) {
								// Wake any Actor waiting on this child handoff immediately rather than after dependency capture.
								this.handoffs.complete(weakKey, work);
							}
							if (earlyBlockingTaints.length > 0 || delta!.observationOnly) {
								if ((effects && effects.effects.length) || (delta!.observationOnly && delta!.hasWrites) || external.changes.length)
									session.workspace.processCoverage?.observeWrite();
								if (earlyBlockingTaints.length > 0) {
									this.add(session.task, "tainted");
									if (!session.task.metrics.lastError)
										this.setError(session.task, `tainted:${earlyBlockingTaints.join(",")}`);
								}
								reusable = false;
							} else {
							await yieldSeal();
							const evidence = await captureDependencies(
								{
									kind: "sandbox", session, beforeView: before, effects: effects!, external, privateBefore,
									resolvedTargets: delta!.resolvedTargets, childOrigins: collectWriterDependencyOrigins(sources),
									continuity: { hostSince: runHostSince, allowLocalHostRecapture: true },
								},
								observed,
								sources.flatMap((child) => child.evidence ?? []),
							);
							if (evidence.incompleteReasons.length) {
								this.setError(session.task, `evidence:${evidence.incompleteReasons.join(",")}`);
							}
							const taints = new Set<ProvenanceTaint>(evidence.taints);
							dependencyCertificate = {
								complete: evidence.complete,
								dependencies: evidence.dependencies,
								taints: [...taints],
							};
							const exit = exitOutcome(outcome!);
							// A nested domain process's traced output omits stdout/stderr only when a replayed descendant wrote to its shared output endpoints.
							const replayedDescendant =
								Boolean(domain) &&
								(own.descendants?.some(
									(child) =>
										child.replayed &&
										(child.outputEndpoints === undefined ||
											child.outputEndpoints.some((ep) => ep !== "/dev/null" && domain!.endpoints.includes(ep))),
								) ?? false);
							const input = outputOnlyIncomplete ? undefined :
								replayableInput(session.nestedProducer, observedPrototype, dependencyCertificate, observation, observedProcessMs, exit);
							const transferable = !!input;
							const publishable = transferable && !replayedDescendant;
							const ownsProof = () => !sealSignal.aborted && (!session.signal.aborted || publishable);
							if (!ownsProof()) throw new Error("aborted");
							const account = (observedAt: number) => {
								const computation = recordExecutionComputation(
									session,
									executionStart,
									preparation,
									observation.pids,
									domain?.pid, observedAt,
								);
								if (session.signal.aborted) return computation;
								stage = "certificate";
								// A child can read or race with an outer private file. Its enclosing command can still prove the combined
								// transaction from its own prestate even when this child, considered alone, could not.
								if (!evidence.sourceComplete && ownObservation.complete)
									own.observation = ownObservation;
								else if (transferable) {
									own.evidence = dependencyCertificate;
									own.evidenceOrigins = evidence.dependencyOrigins;
									if (observedSubtree) {
										for (const line of observedSubtree.ordered)
											if (!session.fileEvidence.has(line)) session.fileEvidence.set(line, own);
									} else {
										const journals = tail.byPid.values();
										for (const lines of journals)
											for (const line of lines)
												if (!session.fileEvidence.has(line)) session.fileEvidence.set(line, own);
									}
								}
								if (taints.size) {
									this.add(session.task, "tainted");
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
									if (!session.task.metrics.lastError || !transferable)
										this.setError(session.task, detail);
								}
								stage = "certificate_publication";
								return computation;
							};
							if (publishable) {
								stage = "artifacts";
								await this.publishIntervalCertificates([{
									input, whole: false, output: outcome.output, computation: account,
									effects: { kind: "proven", workspace: effects!, external },
									task: session.task, signal: session.task.publication, validate: ownsProof,
									controlledSocket: observation.controlledSocketUsed ? channel : undefined,
									reservation: { weakKey, work, commandKey, onStage: (next) => { stage = next; } },
								}]);
							} else {
								account(performance.now());
								if (channel && observation.controlledSocketUsed) await channel.validate();
								this.handoffs.complete(weakKey, work);
							}
							if (!session.signal.aborted) {
								const { streams: _streams, imageSource: _imageSource, domainContext: _domainContext, ...invocation } = request;
								const binding =
									outputRoute &&
									this.handoffs.bind(weakKey, work, {
										...invocation,
										...boundEnvironment(invocation.environment),
										cwd: logicalCwd,
										executable: image,
										sourceRoot: session.sourceRoot,
										outputRoute,
										producer: session.nestedProducer,
									});
								if (binding) session.task.executionBindings.set(requestID, binding);
								// A sealed frontier or input seed remains useful even when its result cannot enter history.
								reusable = transferable;
								if (reusable) session.preparedResults++;
							}
							}
							}
							} finally {
								if (delta?.complete) delta.release?.();
							}
						} catch (error) {
							// The process already ran. Certificate failure must never cause dispatcher fallback/re-execution.
							const detail = failureDetail(error);
							if (!outlet || !session.task.incompleteReasons.size)
								this.setError(session.task, `post_execution_capture:${detail}`);
							// Its command captures the effects whole: what it observed joins the command's evidence, measured from the command's start.
							if (unattributed?.complete && !unattributed.incompleteReasons.length)
								writer!.observation = unattributed;
							else markSessionUnadoptable(session.task, `nested_capture:${detail}`);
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
						this.setError(session.task, failureDetail(error), "bypasses");
						return { kind: "bypass" };
					} finally {
						resolveOwnership?.();
						releaseRunning?.();
						await activeProbe;
						const durationMs = Math.max(0, performance.now() - started);
						if (!outlet) this.add(session.task, "executionMs", durationMs);
						if (!outlet && !transactionFinishing) {
							// A traced child relinquishes only its attribution. The enclosing trace still witnesses its writes.
							const coverage = stage === "capture" ? true : domain && await session.sealing.transaction;
							await transaction.abort(coverage).catch(() => undefined);
						}
						if (writer) {
							writer.endedAt ??= Date.now();
							if (writer.trace?.kind === "traced") {
								const { tail: activeTail } = writer.trace;
								const fallback: WriterTraceState = {
									kind: "settled",
									writes: [{ at: writer.startedAt, opened: true }],
								};
								writer.trace =
									session.signal.aborted || (outlet && work.signal.aborted)
										? fallback
										: await activeTail.read().then(
												(snapshot): WriterTraceState => ({
													kind: "settled",
													writes: snapshot.writes,
													unsafe: snapshot.unsafe,
												}),
												() => fallback,
											);
								await activeTail[Symbol.asyncDispose]();
							}
						}
					}
				} finally {
					if (handoffOwned) this.handoffs.complete(weakKey, acquired.work);
				}
			},
			domain?.pid,
		);
	}
	private async publishIntervalCertificates(entries: readonly ProcessPublication[]) {
		let published = false;
		for (const entry of entries) {
			const { reservation, signal, input, task, whole } = entry;
			const decline = () => { if (reservation) this.handoffs.complete(reservation.weakKey, reservation.work); };
			if (signal.aborted) {
				decline();
				continue;
			}
			// Capture exactly one interval at a time. A large sibling cannot exhaust a shared capture.
			await this.store.withPublication(async () => {
				const journal = await this.processJournal(entry.effects, entry.output);
				const observedAt = performance.now();
				if (entry.controlledSocket) await entry.controlledSocket.validate();
				if (signal.aborted || (entry.validate && !entry.validate())) return decline();
				const computation = typeof entry.computation === "function" ? entry.computation(observedAt) : entry.computation;
				const { prototype } = input;
				const commandKey = reservation?.commandKey ?? processCommandKey(prototype.executablePath, prototype.argvDigest);
				const sealed = sealProcessCertificate({
					...input, result: { ...input.result, journal, computation: TimelineInterval.serialize(computation) },
				});
				if (!this.recordObservedStability(commandKey, sealed)) return decline();
					const project = Boolean(task) || !whole;
					const bytes = this.projectedCertificate(sealed, "byteStream", project);
					const silent = this.projectedCertificate(sealed, "silentStderr", project);
					reservation?.onStage?.("handoff_registration");
					const admitted = await this.handoffs.admitCompleted({
						key: reservation?.weakKey ?? sealed.weakKey,
						handoff: reservation?.work,
						executablePath: prototype.executablePath,
						scope: entry.scope, signal,
						input: sealed, sealed, computation, commandKey,
						aliasKey: bytes?.weakKey, silentStderrKey: silent?.weakKey,
						byteStreamCandidate: bytes, silentStderrCandidate: silent,
					});
					if (signal.aborted) return;
					if (this.unstableCommands.has(commandKey)) return this.handoffs.retireCommand(commandKey);
					const metric = whole ? "wholeCommandPublished" : "published";
					if (admitted) {
						this.add(task, metric);
						published = true;
					}
					if (speculativeConfig().processReuse.persistCompletedCertificates) {
						// Count a disk-only result on acknowledgement, without retaining the execution.
						const confirm = admitted ? undefined : this.add.bind(this, task && { metrics: task.metrics }, metric, 1, this.sharedMetrics(task));
						this.retainCertificate(commandKey, silent ?? bytes ?? sealed, confirm);
					}
				}, true);
		}
		if (published) this.syncHeldExecFilter();
	}
	private async sealSessionEvidence(session: ActiveSession): Promise<SandboxWorkspaceChange[]> {
		const pendingOutlet = session.sealing.pendingOutlet;
		session.sealing.pendingOutlet = undefined;
		try {
			await waitForForegroundDrain(session.signal);
			session.task.topLevelEvidence = {
				complete: false,
				dependencies: [],
				taints: ["trace_incomplete"],
			};
			const external = await privateCommits(session, session.sealing.privateSince ?? 0, sessionWriters(session));
			if (external.proof.kind === "incomplete")
				throw new Error(`unrepresentable writes outside the workspace: ${external.proof.reason}`);
			const capture = await captureSessionInterval(session);
			if (!capture.complete || capture.observationOnly) {
				markSessionUnadoptable(session.task, `top_capture:${capture.complete ? "observation_only" : capture.reason}`);
				return [...external.changes];
			}
			const effects = capture.effects;
			if (!effects.complete) {
				markSessionUnadoptable(session.task, `top_effects:${effects.reason ?? "incomplete"}`);
				throw new Error(`top-level workspace effects are incomplete: ${effects.reason ?? "unknown"}`);
			}
			const committedChanges = sandboxWorkspaceChanges(session.sourceRoot, effects);
			const writers = evidenceSources(sessionWriters(session));
			const observations = writers.flatMap((writer) => writer.observation ?? []);
			if (!session.task.adoptable || session.task.incompleteReasons.size > 0) {
				if (session.inputs && capture.before.materialized) {
					const relative = workspaceOperand([capture.before.root, session.sourceRoot]);
					for (const part of observations) for (const input of part.paths) {
						if (input.role === "metadata" || input.lookupFailure) continue;
						const name = relative(path.posix.normalize(input.path));
						const file = name && capture.before.materialized(name);
						if (!file) continue;
						const target = path.resolve(session.sourceRoot, name);
						if (!session.gitDirectory || !pathContains(session.gitDirectory, target)) await session.inputs.remember(target, file);
					}
				}
				if (committedChanges.length || external.changes.length) session.workspace.processCoverage?.observeWrite();
				return [...committedChanges, ...external.changes];
			}
			try {
				const evidence = await captureDependencies(
					{
						kind: "sandbox", session, beforeView: capture.before, effects, external,
						resolvedTargets: capture.resolvedTargets, childOrigins: collectWriterDependencyOrigins(writers),
						continuity: { hostSince: session.sealing.hostSince, allowLocalHostRecapture: false, sessionSeal: true },
					},
					observations,
					writers.flatMap((writer) => writer.evidence ?? []),
				);
				if (evidence.incompleteReasons.length) {
					this.setError(session.task, `evidence:${evidence.incompleteReasons.join(",")}`);
				}
				const firstSealIncomplete = evidence.incompleteReasons[0];
				if (!evidence.complete && session.task.incompleteReasons.size === 0 && firstSealIncomplete) {
					forwardRootEvidenceReason(
						session,
						firstSealIncomplete,
						Boolean(session.workspace.processCoverage?.plan()),
					);
				}
				const dependencyCertificate: DynamicDependencyCertificate = {
					complete: evidence.complete && session.task.incompleteReasons.size === 0,
					dependencies: evidence.dependencies,
					taints: evidence.taints,
				};
				session.task.topLevelEvidence = dependencyCertificate;
				session.task.dependencyOrigins = evidence.dependencyOrigins;
				if (pendingOutlet && session.sealing.executions === 1) {
					const input = replayableInput(session.producer, pendingOutlet.prototype, dependencyCertificate,
						pendingOutlet.observation, pendingOutlet.observedProcessMs, pendingOutlet.exit);
					if (evidence.taints.length && !session.task.metrics.lastError)
						this.setError(session.task, "tainted:" + evidence.taints.join(","));
					if (input) await this.publishIntervalCertificates([{
						input, whole: true, output: pendingOutlet.output, computation: pendingOutlet.computation,
						effects: { kind: "proven", workspace: effects, external },
						task: session.task, signal: session.task.publication, reservation: pendingOutlet,
					}]);
				}
			} catch (error) {
				markSessionUnadoptable(session.task, `top_seal:${errorMessage(error)}`);
			}
			return [...committedChanges, ...external.changes];
		} finally {
			if (pendingOutlet) this.handoffs.complete(pendingOutlet.weakKey, pendingOutlet.work);
		}
	}
	private prepareReplay(
		plan: ReadyProcessPlan,
		projection: ExecutionPathProjection,
		options: {
			workspace?: Pick<WorkspaceSandboxService, "commitDelta">;
			externalRoots?: readonly string[];
			acquired?: {
				readonly producer?: ProcessHandoff;
				readonly waiting?: readonly TimelineInterval[];
			};
		} = {},
	) {
		const { artifacts, certificate, validate } = plan;
		const actorGitRoot = options.externalRoots ? undefined : resolveGitExternalRoot(projection.sourceRoot);
		const externalRoots = options.externalRoots ?? (actorGitRoot ? [actorGitRoot] : undefined);
		return {
			validate,
			exit: certificate.result.exit,
			outputStatusFlags: certificate.result.outputStatusFlags,
			observedMs: certificate.result.observedProcessMs ?? 0,
			output: loadOutputEvents(artifacts, certificate.result.journal),
			hasEffects: certificate.result.journal.some((event) => event.kind !== "output"),
			computation: reusedComputation(certificate, options.acquired),
			commitEffects: (destinations?: ReadonlyMap<string, ExecutionPathProjection>) =>
				replayFilesystemEffects(
					options.workspace ?? this.replayWorkspace,
					this.store,
					artifacts,
					certificate.result.journal,
					projection,
					{
						externalRoots, destinations,
						verifyUnderLocks: () => (validate() ? undefined : "replay_inputs_changed"),
					},
				),
		changes: (contents: ContentChunkPool) => replayChanges(contents, artifacts, certificate.result.journal, projection, externalRoots ?? []),
		};
	}
	private acquireProcess(keys: ReturnType<typeof processLookupKeys>, consumer: ProcessConsumer) {
		const { weakKey: key, aliasKey, silentStderrKey, executablePath, commandKey } = keys;
		const { scope, signal, session, delivery } = consumer;
		const owner = consumer.computation ?? session?.task;
		return this.handoffs.acquire({
			key, aliasKey, silentStderrKey, commandKey, scope, signal,
			...(delivery === "ready" ? { join: false } : { ...delivery, join: () => !this.unstableCommands.has(commandKey) }),
			producer: consumer.producer
				? { ...consumer.producer, executablePath, commandKey, projectOutputs: false }
				: owner && { ownership: owner.ownership, executablePath, commandKey },
			lookup: (...entries) => this.plan(keys, consumer, ...entries),
		});
	}
	private async plan(
		{ weakKeys, executablePath, commandKey }: ReturnType<typeof processLookupKeys>,
		{ projection, session, computation = session?.task, signal, parentProof, validationCache }: ProcessConsumer,
		live?: readonly ProcessProvenanceCertificate[],
		excludedCertificates?: ReadonlySet<Sha256Digest>,
		artifacts?: ReadonlyMap<Sha256Digest, VerifiedArtifactClosure>,
		includeStore?: boolean,
	): Promise<ReadyProcessPlan | undefined> {
		const isStable = () => !this.unstableCommands.has(commandKey);
		if (!isStable()) return;
		if (!live?.length && !(await this.store.hasAnyWeakKey(weakKeys, executablePath, signal))) return;
		const denied = sensitivePaths(this.options.storeRoot, this.options.deniedPaths);
		const acceptProducer = (candidate: ProcessProducerProof) =>
			!session ? actorReplayProducer(candidate, denied) :
			stableEqual(session.producer, candidate) || stableEqual(session.nestedProducer, candidate) ||
			(candidate.execution.authority === "actor" && stableEqual(session.deniedPaths, denied) &&
				actorReplayProducer(candidate, denied));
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
							collectProofs: Boolean(proof),
							maxFileBytes: computation && !session ? speculativeConfig().filesystem.maxLogicalBytes : undefined,
							resolvePath: (logicalPath) => {
								if (!session) return projection.toPhysical(logicalPath);
								if (isPrivateOverlayDirty(session, logicalPath)) return undefined;
								const view = resolveWorkspaceMountView(session, logicalPath);
								if (view.kind === "opaque") return undefined;
								return view.kind === "excluded_absent" ? view.hostPrefix : view.path;
							},
							acceptedTaints: acceptedReplayTaints(),
							...(session
								? {
										sharedCache: session.validationCache,
										cacheVersion: () => (session.domain.closed ? undefined : session.domain.version()),
										cacheChanges: (since, inputs) =>
											session.domain.closed ? undefined : session.domain.changes(since, inputs),
									}
								: validationCache && parentProof && !parentProof.reason
									? {
											sharedCache: validationCache,
											cacheVersion: () => parentProof.version(),
											cacheChanges: (since, inputs) => parentProof.changes(since, inputs),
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
															? session.workspace.projectMetadata!(stat, physical)
															: stat,
												}
											: {}),
										...(session.workspace.liveSourceIdentity
											? {
													liveSourceIdentity: (physical: string, stat: BigIntStats) =>
														projection.isWorkspacePhysical(physical)
															? session.workspace.liveSourceIdentity!(stat)
															: undefined,
													borrowHostDigest: !session.workspace.hasFrozenBaseline,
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
				this.add(computation, metric, value);
			}
			if (plan.kind === "miss" && plan.lookup.candidateCertificates > 0) {
				const detail = `reuse_miss:${plan.reasons.join(",")}${plan.indeterminateReasons?.length ? `(${plan.indeterminateReasons.join(",")})` : ""}${plan.changedDependencies?.length ? `:${plan.changedDependencies.join(",")}` : ""}`;
				if (computation) this.setError(computation, detail);
				else this.setError(undefined, `actor_${detail}`);
			}
			if (plan.kind === "miss") return;
			if (!isStable()) {
				await plan.artifacts.dispose();
				return;
			}
			const validateProof =
				proof?.seal(
					plan.certificate.dependencyCertificate.dependencies,
					(target) => projection.toPhysical(target),
					undefined,
					plan.validation.proofs,
					true,
				) ?? (() => true);
			const validate = () => isStable() && validateProof();
			const result = { ...plan, validate, proof };
			proof = undefined;
			return result;
		} finally {
			proof?.close();
		}
	}
	private isLearningHeldExec(observation: ReturnType<LinuxProcessReuseBackend["observations"]["getStore"]>, scope?: ExecutionScope): boolean {
		return !!observation?.learn && !observation.closed && sameScope(observation.scope, scope) &&
			observation.discovered < speculativeConfig().processReuse.learnedLaunches;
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
		const isUnstable = (): boolean => {
			if (!this.unstableCommands.size) return false;
			const commandKey = getCommandKey();
			return Boolean(commandKey && this.unstableCommands.has(commandKey));
		};
		const handoffAvailable = (): boolean => {
			if (!this.handoffs.mayHaveExecutable(executablePath, true)) return false;
			const commandKey = getCommandKey();
			if (commandKey && this.unstableCommands.has(commandKey)) return false;
			return commandKey === undefined || this.handoffs.mayHaveCommand(commandKey, executablePath, true);
		};
		if (!reuseEnabled) return awaitStore ? Promise.resolve(resolved(false)) : resolved(false);
		if (handoffAvailable()) return awaitStore ? Promise.resolve(resolved(true)) : resolved(true);
		const storeFast = this.store.inspectAvailabilityFast(executablePath, getCommandKey, process.signal);
		if (storeFast !== undefined) {
			const res = resolved((storeFast && !isUnstable()) || handoffAvailable());
			return awaitStore ? Promise.resolve(res) : res;
		}
		if (!awaitStore) return { kind: "async" as const };
		return this.store
			.inspectAvailability(executablePath, getCommandKey, process.signal)
			.then((found) => resolved(found === undefined ? !isUnstable() : (found && !isUnstable()) || handoffAvailable()));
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
		return withForegroundPriority(() =>
			this.decideHeldExecInner(process, scope, record, parentSteps, onReplay, passiveRecord, preBarrier, parentProof, validationCache),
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
		const measured = (decision: HeldExecDecision): HeldExecDecision => {
			decision =
				decision.kind === "continue"
					? { ...decision, observeCompletion: decision.observeCompletion && AsyncLocalStorage.bind(decision.observeCompletion) }
					: {
							...decision,
							...(decision.verifyAfterBarrier
								? { verifyAfterBarrier: AsyncLocalStorage.bind(decision.verifyAfterBarrier) }
								: {}),
							validate: AsyncLocalStorage.bind(decision.validate),
							...(decision.commit ? { commit: AsyncLocalStorage.bind(decision.commit) } : {}),
							adopted: decision.adopted && AsyncLocalStorage.bind(decision.adopted),
							settle: decision.settle && AsyncLocalStorage.bind(decision.settle),
						};
			return !observation || observation.closed || !sameScope(observation.scope, scope)
				? decision
				: { ...decision, observeTiming: (timing) => { if (!observation.closed) observation.heldClock.record(timing); } };
		};
		const learning = this.isLearningHeldExec(observation, scope);
		const order = observation ? ++observation.ordering : 0;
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
			if (learning && observation) {
				observation.discovered++;
				if (observation.discovered >= speculativeConfig().processReuse.learnedLaunches) observation.syncIntercept?.();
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
			const recordLearnedBinding = (prototype: ExecPrototype, durationMs: number, reservation?: ProcessReservation) => {
				const dtypes = snapshot.context.descriptorTypes;
				if (
					!learning ||
					observation!.closed ||
					!snapshot.outputRoute ||
					(dtypes[0] !== "device" && dtypes[0] !== "closed") ||
					dtypes[1] === "regular" ||
					dtypes[2] === "regular"
				)
					return;
				const weakKey = reservation?.weakKey ?? processWeakKey(prototype);
				const bytesPrototype = !reservation && byteStreamPrototype(prototype);
				const aliasKey = reservation?.aliasKey ?? (bytesPrototype ? processWeakKey(bytesPrototype) : undefined);
				const { argv, context: _context, ...invocation } = snapshot;
				const binding = this.handoffs.observe(weakKey, executablePath, scope!, {
					...invocation, ...boundEnvironment(invocation.environment), argv0: argv[0]!, args: argv.slice(1),
					cwd: projection.toLogical(snapshot.cwd), executable: executablePath, sourceRoot,
					outputRoute: snapshot.outputRoute,
				}, durationMs, aliasKey, reservation?.work);
				if (binding) retainBinding(observation!, order, binding, lineage, this.store.limits.maxCertificates, weakKey);
			};
			const cachedExe = installedStat.nlink ? cachedCapture(installedStat, executable) : undefined;
			let identity: ExecPrototype | undefined;
			const describe = (digest: Sha256Digest) =>
				identity ??= bufferedProcessPrototype(snapshot, projection, digest, platformFingerprint, stepContext);
			const continued = () => {
				const configuration = currentSpeculativeConfiguration();
				const current = () => {
					if (identity) return identity;
					const image = cachedExe ?? (installedStat.nlink ? cachedCapture(installedStat, executable) : undefined);
					return image && configuration.run(() => describe(`sha256:${image.hash}`));
				};
				// A later digest can identify a producer, never certify the launched image.
				const resolveImage = async () => {
					if (available || cachedExe || !installedStat.nlink) return current();
					const after = await stat(executable, { bigint: true }).catch(() => undefined);
					if (!after || !sameFilesystemIdentity(installedStat, after)) return;
					const { output } = await TimelineInterval.collect(() =>
						captureFileDigest(executable, Infinity, process.signal, false, undefined, after));
					const digest = `sha256:${output.hash}` as const;
					if (!sameFilesystemIdentity(installedStat, output.stat) || (identity && identity.executableDigest !== digest)) return;
					return describe(digest);
				};
				let verified: ReturnType<typeof resolveImage> | undefined;
				const resolve = () => verified ??= resolveImage();
				const finish = completionRecorder?.({
					pid: process.pid, image: snapshot, installed: installedStat, executablePath, current, resolve,
					commandKey: processCommandKey(executablePath, identity?.argvDigest ?? snapshot.argv),
				});
				return measured({
					kind: "continue",
					observeCompletion: learning || completionRecorder ? async (durationMs, clock) => {
						if (durationMs === undefined || process.signal?.aborted) return void finish?.();
						if (learning && !observation!.closed && snapshot.outputRoute) {
							const built = await resolve();
							if (built) return recordLearnedBinding(built, durationMs, finish?.(clock, built));
						}
						finish?.(clock);
					} : undefined,
				});
			};
			if (!available) {
				this.add(undefined, "misses");
				return continued();
			}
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
			const prototype = describe(digest);
			const keys = processLookupKeys(prototype);
			const { weakKey, weakKeys, commandKey } = keys;
			if (
				this.unstableCommands.has(commandKey) ||
				(!this.handoffs.mayHaveAnyKey(weakKeys, true) &&
					this.store.hasAnyWeakKeyFast(weakKeys, prototype.executablePath, process.signal) === false)
			) {
				this.add(undefined, "misses");
				return continued();
			}
			const result = await this.acquireProcess(keys, {
				projection, scope, signal: process.signal, parentProof, validationCache, delivery: "ready",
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
				...(replay.hasEffects
					? {
							commit: async () => {
								try {
									process.signal?.throwIfAborted();
									await replay.commitEffects();
								} catch (error) {
									this.setError(undefined, `actor_child_commit:${errorMessage(error)}`);
									throw error;
								}
							},
						}
					: {}),
				adopted: () => {
					const binding = acquired.producer?.binding;
					if (observation && !observation.closed && sameScope(observation.scope, scope)) {
						if (binding && this.handoffs.resolveBinding(binding, scope))
							retainBinding(observation, order, binding, lineage, this.store.limits.maxCertificates);
						// Native acknowledgement consumes borrowed inputs; lookup alone is validation.
						observation.computations.push(computation);
					}
					this.recordHit(undefined, acquired, replay.observedMs, false, scope);
					onReplay?.({
						outputEndpoints: snapshot.context.outputEndpoints,
						hasWorkspaceEffects: plan.certificate.result.journal.some((item) => item.kind === "workspace"),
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
			await settle?.(false);
		}
	}
	private sharedMetrics(session?: Pick<ProcessComputation, "metrics">) {
		if (session) return this.counters;
		const observation = this.observations.getStore();
		return observation && !observation.closed ? observation.metrics : null;
	}
	private add(session: Pick<ProcessComputation, "metrics"> | undefined, metric: CountedReuseMetric, value = 1, shared = this.sharedMetrics(session)): void {
		(session?.metrics ?? this.actorCounters)[metric] += value;
		if (shared) shared[metric] += value;
	}
	private recordHit(
		session: ProcessComputation | undefined,
		{ producer, joined }: { readonly producer?: ProcessHandoff; readonly joined: boolean },
		observedMs: number,
		whole: boolean,
		scope = session?.scope,
	): void {
		this.add(session, whole ? "wholeCommandReusedProcessMs" : "reusedProcessMs", observedMs);
		if (whole) return this.add(session, "wholeCommandHits");
		for (const metric of [
			"hits",
			...(joined ? (["joinedHits"] as const) : []),
			producer?.scope && scope ? (sameScope(producer.scope, scope) ? "sameTurnHits" : "crossTurnHits") : "unattributedHits",
		] as const)
			this.add(session, metric);
	}
	private setError(session: ProcessComputation | undefined, detail: string, countedAs?: CountedReuseMetric): void {
		if (countedAs) this.add(session, countedAs);
		const limit = speculativeConfig().processReuse.diagnosticCharacters;
		detail = detail.length > limit ? `${detail.slice(0, Math.max(0, limit - 1))}…` : detail;
		this.counters.lastError = detail;
		(session?.metrics ?? this.actorCounters).lastError = detail;
		const observation = !session && this.observations.getStore();
		if (observation && !observation.closed) observation.metrics.lastError = detail;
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
		if (launch) {
			try {
				if (!statSync(cwd).isDirectory()) throw new Error(`bound process cwd is not a directory: ${invocation.cwd}`);
			} catch (error) {
				if (error instanceof Error && error.message.startsWith("bound process cwd")) throw error;
				throw new Error(`bound process cwd is unavailable: ${invocation.cwd}`);
			}
		}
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
				context:
					request.domainContext ??
					routedProcessIdentity(
						ready.executionContext,
						{ ...request, outputRoute: request.outputRoute! },
						effectiveScheduling,
					),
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
function recordProcessDependency(session: ProcessComputation, dependency: TimelineDependency, pid?: number) {
	if (pid !== undefined) processDependencyPIDs.set(dependency, pid);
	session.computations.push(dependency);
}
async function measureProcess<T>(session: ActiveSession, execute: () => Promise<T>, pid?: number) {
	const first = session.task.computations.length;
	const result = await TimelineInterval.measure(execute, () =>
		session.task.computations
			.slice(first)
			.filter((input) => pid === undefined || processDependencyPIDs.get(input) === pid),
	);
	recordProcessDependency(session.task, ownedDependency(result.computation), pid);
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
const COVERAGE_INCOMPLETE_REASONS = new Set([
	"workspace_directory_not_materialized",
	"partial_workspace_write",
]);
function forwardRootEvidenceReason(
	session: ActiveSession,
	reason: string,
	retryableCoverage = false,
): void {
	const transient = reason.startsWith("mutable:host_discontinuity:");
	if (retryableCoverage && COVERAGE_INCOMPLETE_REASONS.has(reason)) {
		session.task.incompleteReasons.add(`top_evidence:${reason}`);
	} else {
		markSessionUnadoptable(session.task, `top_evidence:${reason}@session_seal`, { transient });
	}
}
function markSessionUnadoptable(
	session: ProcessComputation,
	reason: string,
	options?: { readonly transient?: boolean },
): void {
	session.incompleteReasons.add(reason);
	if (session.adoptable) {
		session.onUnadoptable?.(reason, {
			continuePartial:
				reason.startsWith("external_write:") ||
				reason.startsWith("top_evidence:external_write:") ||
				reason.startsWith("top_evidence:mutable:") ||
				reason.startsWith("metadata_changed:") ||
				reason.startsWith("top_evidence:metadata_changed:"),
			...(options?.transient ? { transient: true } : {}),
		});
	}
}
type LiveProbe = (snap?: TraceTail) => Promise<boolean>;

// One read per distinct trace, one verdict per probe, independent consumer lifetimes.
class SessionProbes {
	private readonly probes = new Map<LiveProbe, { tail: TraceTail; releases: Set<() => void> }>();
	private timer?: ReturnType<typeof setInterval>;
	private checking = false;

	watch(tail: TraceTail, probe: LiveProbe, signal?: AbortSignal): () => void {
		const group = this.probes.get(probe) ?? { tail, releases: new Set<() => void>() };
		const release = () => {
			signal?.removeEventListener("abort", release);
			if (!group.releases.delete(release) || group.releases.size) return;
			this.probes.delete(probe);
			if (!this.probes.size) {
				clearInterval(this.timer);
				this.timer = undefined;
			}
		};
		if (signal?.aborted) return release;
		group.releases.add(release);
		this.probes.set(probe, group);
		signal?.addEventListener("abort", release, { once: true });
		if (!this.timer) {
			this.timer = setInterval(() => void this.tick(), speculativeConfig().nativeBuild.domainPollMs);
			this.timer.unref();
			void this.tick();
		}
		return release;
	}

	remove(probe: LiveProbe): void {
		this.probes.get(probe)?.releases.forEach((release) => release());
	}

	clear(): void {
		for (const probe of this.probes.keys()) this.remove(probe);
	}

	private async tick(): Promise<void> {
		if (this.checking) return;
		this.checking = true;
		try {
			const reads = new Map<TraceTail, TraceTail | undefined>();
			for (const [probe, group] of [...this.probes]) {
				if (!group.releases.size) continue;
				const { tail } = group;
				if (!reads.has(tail)) reads.set(tail, await tail.read().catch(() => undefined));
				if (group.releases.size && await probe(reads.get(tail)) && group.releases.size) this.remove(probe);
			}
		} finally {
			this.checking = false;
		}
	}
}
function collectWriterDependencyOrigins(writers: readonly SessionWriter[]): Map<string, string> | undefined {
	let merged: Map<string, string> | undefined;
	const put = (id: string, tag: string) => {
		merged ??= new Map<string, string>();
		const prev = merged.get(id);
		if (!prev) merged.set(id, tag);
		else if (!prev.split("+").includes(tag)) merged.set(id, `${prev}+${tag}`);
	};
	for (const writer of writers) {
		if (!writer.evidence || !writer.evidenceOrigins?.size) continue;
		for (const [id, base] of writer.evidenceOrigins) {
			put(id, base.startsWith("child:") ? base : `child:${base}`);
		}
	}
	return merged;
}
type WalkLink = { readonly dep: DynamicDependency; readonly host: boolean };
interface ObservedWalkFrame {
	readonly kind: "directory" | "missing";
	readonly path: string;
	readonly physical?: string;
	readonly repository: string;
	readonly info?: BigIntStats;
}
type ObservedWalkProbe =
	| { readonly kind: "directory" | "file" | "special"; readonly path: string; readonly physical?: string; readonly repository: string; readonly info?: BigIntStats; readonly hostComplete?: boolean }
	| { readonly kind: "symlink"; readonly path: string; readonly physical?: string; readonly repository: string; readonly target: string; readonly logicalLink?: string; readonly info?: BigIntStats; readonly hostComplete?: boolean }
	| { readonly kind: "missing"; readonly path: string; readonly physical?: string; readonly repository: string; readonly hostComplete?: boolean }
	| { readonly kind: "denied"; readonly target: string }
	| { readonly kind: "enotdir" }
	| { readonly kind: "opaque" };
interface ObservedWalkResult {
	readonly path: string;
	readonly missingPath?: string;
	readonly links: WalkLink[];
	readonly stack: readonly ObservedWalkFrame[];
	readonly hops: number;
	readonly hostComplete: boolean;
	readonly blocked?: true;
	readonly enotdir?: true;
	readonly denied?: string;
	readonly isFile?: boolean;
	readonly leafInfo?: BigIntStats;
	readonly leafMissing?: true;
	readonly leafSymlink?: DynamicDependency;
	readonly leafSymlinkHost?: boolean;
}
function createObservedPathWalker(options: {
	readonly memoizeNormalized?: boolean;
	readonly shortCircuitMissing?: boolean;
	readonly probeUnvisitedLeaf?: boolean;
	readonly probeSegment: (
		next: string,
		ctx: { readonly ancestor: boolean; readonly hasPending: boolean },
	) => Promise<ObservedWalkProbe>;
	readonly onAscendDirectory: (popped: ObservedWalkFrame) => Promise<WalkLink | undefined> | WalkLink | undefined;
	readonly onAscendMissing?: (popped: ObservedWalkFrame, absent: boolean) => Promise<WalkLink | undefined> | WalkLink | undefined;
	readonly onMissingPath?: (missingPath: string) => string | undefined;
}): (input: readonly [string, boolean, boolean?, boolean?]) => Promise<ObservedWalkResult | undefined> {
	const maxSymlinkDepth = speculativeConfig().filesystem.maxSymlinkDepth;
	const run = async ([logical, follow, absent = false, ancestor = false]: readonly [
		string, boolean, boolean?, boolean?,
	]): Promise<ObservedWalkResult | undefined> => {
		let cursor: PosixPathCursor<ObservedWalkFrame>;
		let links: WalkLink[] = [];
		let hostComplete = true;
		let leafIsFile = false;
		let leafInfo: BigIntStats | undefined;
		let leafPath: string | undefined;
		if (options.memoizeNormalized && isNormalizedAbsolutePosix(logical)) {
			const sep = logical.lastIndexOf("/");
			if (sep > 0) {
				const parent = await walk([logical.slice(0, sep), true, false, true]);
				if (!parent) return undefined;
				if (parent.blocked || parent.isFile)
					return { path: parent.path, links: parent.links, stack: parent.stack, hops: parent.hops, hostComplete: parent.hostComplete, blocked: true, leafInfo: parent.leafInfo };
				cursor = new PosixPathCursor<ObservedWalkFrame>(logical.slice(sep + 1), parent.path, parent.stack, parent.hops);
				if (parent.links.length) links = [...parent.links];
				hostComplete = parent.hostComplete;
			} else {
				cursor = new PosixPathCursor<ObservedWalkFrame>(logical.slice(1), "/");
			}
		} else {
			cursor = new PosixPathCursor<ObservedWalkFrame>(logical.startsWith("/") ? logical : path.resolve(logical), "/");
		}
		const base = (p: string) => ({ path: p, links, stack: cursor.stack, hops: cursor.hops, hostComplete });
		for (let segment = cursor.next(); segment !== undefined; segment = cursor.next()) {
			if (segment === "..") {
				const { popped, atRoot } = cursor.ascend();
				leafIsFile = false;
				leafInfo = undefined;
				if (atRoot) continue;
				if (!popped) return undefined;
				const link = popped.kind === "directory" ? await options.onAscendDirectory(popped) : await options.onAscendMissing?.(popped, absent);
				if (!link) return undefined;
				links.push(link);
				continue;
			}
			const rawNext = cursor.current === "/" ? `/${segment}` : `${cursor.current}/${segment}`;
			const probed = await options.probeSegment(rawNext, { ancestor, hasPending: cursor.pending.length > 0 });
			if (probed.kind === "opaque") return undefined;
			if (probed.kind === "denied") return { ...base(rawNext), denied: probed.target };
			if (probed.kind === "enotdir") return { ...base(rawNext), enotdir: true };
			if (probed.hostComplete === false) hostComplete = false;
			const next = probed.path;
			if ((probed.kind === "file" || probed.kind === "special") && (cursor.pending.length > 0 || cursor.requireDir))
				return { ...base(next), blocked: true, leafInfo: probed.info };
			if (probed.kind === "symlink") {
				if (!cursor.shouldFollowLeaf(follow)) {
					return {
						...base(next), leafInfo: probed.info, leafSymlinkHost: !probed.physical,
						leafSymlink: { kind: "symlink", path: probed.logicalLink ?? next, target: probed.target, targetDigest: sha256Digest(probed.target) },
					};
				}
				if (!cursor.follow(probed.target, maxSymlinkDepth)) return undefined;
				links.push({
					dep: { kind: "symlink", path: probed.physical ? probed.repository : next, target: probed.target, targetDigest: sha256Digest(probed.target) },
					host: !probed.physical,
				});
				leafIsFile = false;
				leafInfo = undefined;
				leafPath = undefined;
				continue;
			}
			if (probed.kind === "directory") {
				cursor.enter(next, { kind: "directory", path: next, physical: probed.physical, repository: probed.repository, info: probed.info });
				leafIsFile = false;
				leafInfo = probed.info;
				leafPath = next;
			} else if (probed.kind === "file" || probed.kind === "special") {
				cursor.current = next;
				leafIsFile = probed.kind === "file";
				leafInfo = probed.info;
				leafPath = next;
			} else if (options.shortCircuitMissing) {
				const missingPath = cursor.pending.length && !cursor.pending.includes("..") ? path.posix.join(next, ...cursor.pending) : next;
				const denied = options.onMissingPath?.(missingPath);
				return denied ? { ...base(next), denied } : { ...base(next), missingPath, leafMissing: true };
			} else {
				cursor.enter(next, { kind: "missing", path: next, physical: probed.physical, repository: probed.repository });
				leafIsFile = false;
				leafInfo = undefined;
				leafPath = next;
			}
		}
		if (options.probeUnvisitedLeaf && leafPath !== cursor.current) {
			const probed = await options.probeSegment(cursor.current, { ancestor: false, hasPending: false });
			if (probed.kind === "opaque") return undefined;
			if (probed.kind === "denied") return { ...base(cursor.current), denied: probed.target };
			if (probed.kind === "enotdir") return { ...base(cursor.current), enotdir: true };
			if (probed.kind === "missing") return { ...base(cursor.current), missingPath: cursor.current, leafMissing: true };
			if (probed.kind === "symlink") {
				return {
					...base(cursor.current), leafInfo: probed.info, leafSymlinkHost: !probed.physical,
					leafSymlink: { kind: "symlink", path: probed.logicalLink ?? cursor.current, target: probed.target, targetDigest: sha256Digest(probed.target) },
				};
			}
			if (cursor.requireDir && probed.kind !== "directory") return { ...base(cursor.current), blocked: true, leafInfo: probed.info };
			leafInfo = probed.info;
			leafIsFile = probed.kind === "file";
		}
		return { ...base(cursor.current), isFile: leafIsFile, leafInfo };
	};
	const walk = options.memoizeNormalized
		? sharedWalk(run, ([logical, follow, absent, ancestor]) => `${follow ? 1 : 0}${absent ? 1 : 0}${ancestor ? 1 : 0}:${logical}`)
		: run;
	return walk;
}
async function observeExecutionInterval(
	tail: TraceTail,
	spec: {
		readonly image: string;
		readonly cwd: string;
		readonly execution?: { readonly pid: number; readonly start: number };
		readonly outputEndpoints?: readonly [string, string];
		readonly outputFlags?: readonly [number, number];
		readonly captureOutput: boolean;
		readonly hostOutput?: { readonly output: readonly BufferedOutput[]; readonly complete?: boolean };
		readonly platformFingerprint: string;
		readonly scheduling?: ProcessSchedulingContext;
		readonly controlledSocket?: ReturnType<typeof controlledSubcomputeChannel>;
		readonly signal?: AbortSignal;
	},
	env: {
		readonly snapshot?: TraceTail;
		readonly guardFilesystemSemanticsWithin: readonly string[];
		readonly hasEffectPreimage: boolean;
		readonly isEphemeralCandidate: (raw: string) => boolean;
		readonly ephemeralFilter?: (raw: string) => boolean;
		readonly checkEphemeralAbsent: (target: string) => Promise<boolean> | boolean;
		readonly requireEphemeralWrites?: boolean;
		readonly observeOptions?: Partial<Parameters<typeof observeExecution>[3]>;
	},
): Promise<{
	readonly observation?: ExecutionObservation;
	readonly subtree?: ExecutionSubtreeSelection;
	readonly ephemeralPaths?: Set<string>;
	readonly unsealedWrites: boolean;
}> {
	const snap = env.snapshot ?? (await tail.read());
	const traceSource = env.snapshot ? { read: async () => snap } : tail;
	const subtree = spec.execution ? await selectExecutionSubtree(snap, spec.execution, spec.signal) : undefined;
	const closedSubtree = subtree && subtree.incompleteProcesses.length === 0 ? subtree : undefined;
	const intervalWrites = closedSubtree ? closedSubtree.writes : snap.writes;
	let ephemeralPaths: Set<string> | undefined;
	let unsealedWrites = false;
	if ((!spec.execution || Boolean(closedSubtree)) && intervalWrites.some((w) => Boolean(w.paths?.some(env.isEphemeralCandidate)))) {
		const candidates = await findEphemeralSubtreeWrites(
			snap, speculativeConfig().processReuse.stableDevices, spec.execution, spec.signal, env.ephemeralFilter, closedSubtree,
		);
		if (candidates) {
			let allAbsent = true;
			for (const target of candidates) {
				if (candidates.has(path.posix.dirname(target))) continue;
				if (!(await env.checkEphemeralAbsent(target))) {
					allAbsent = false;
					break;
				}
			}
			if (allAbsent) ephemeralPaths = candidates;
		}
		if (!ephemeralPaths) {
			unsealedWrites = true;
			if (env.requireEphemeralWrites) return { subtree, unsealedWrites: true };
		}
	}
	const captureOutput = spec.captureOutput && (env.hasEffectPreimage || !unsealedWrites);
	let obs = await observeExecution(traceSource, spec.image, spec.cwd, {
		...env.observeOptions,
		platformFingerprint: spec.platformFingerprint,
		scheduling: spec.scheduling,
		...(spec.controlledSocket ? { controlledSocket: spec.controlledSocket.socket } : {}),
		...(ephemeralPaths?.size ? { ephemeralPaths } : {}),
		...(subtree ? { subtree } : {}),
		...(spec.execution ? { execution: spec.execution } : {}),
		...(spec.outputEndpoints ? { outputEndpoints: spec.outputEndpoints } : {}),
		...(spec.outputFlags ? { outputFlags: spec.outputFlags } : {}),
		...(captureOutput ? { captureOutput: true as const } : {}),
		guardFilesystemSemanticsWithin: env.guardFilesystemSemanticsWithin,
	});
	if (spec.hostOutput && captureOutput) obs = verifyProcessOutput(obs, spec.hostOutput.output, spec.hostOutput.complete);
	if (spec.controlledSocket && obs.controlledSocketUsed) obs = await spec.controlledSocket.observe(obs);
	return { observation: obs, subtree, ephemeralPaths, unsealedWrites };
}
function nativeIntervalEffects(observation: ExecutionObservation, unsealedWrites: boolean): IntervalEffectsProof {
	if (unsealedWrites || observation.written?.length || observation.external?.length)
		return { kind: "unproven", reason: "unsealed_writes" };
	const relatime = new Set(observation.relatimeMetadataChanges ?? []);
	if ((observation.metadataChanges ?? []).some((target) => !relatime.has(target) && !classifyObservedSpecialPath(path.resolve(target))))
		return { kind: "unproven", reason: "metadata_changed" };
	return { kind: "empty" };
}
async function checkObservedMetadataChanges(
	observations: readonly ExecutionObservation[],
	taints: Set<ProvenanceTaint>,
	recordIncomplete: (reason: string) => void,
	options?: {
		readonly projection?: ExecutionPathProjection;
		readonly allowRelatimeTarget?: (resolvedTarget: string) => Promise<boolean>;
		readonly allowVanishedTarget?: (target: string) => Promise<boolean>;
	},
): Promise<(target: string) => boolean> {
	const changes = new Map<string, boolean>();
	let opened: Set<string> | undefined;
	const selfAccess = (target: string) => {
		if (!opened) {
			opened = new Set();
			const project = (name: string) => options?.projection?.toLogical(name) ?? path.resolve(name);
			for (const part of observations) {
				for (const path of part.opened ?? []) opened.add(project(path));
				for (const input of part.paths)
					if (input.role !== "metadata" && input.listed) opened.add(project(input.path));
			}
		}
		return opened.has(target);
	};
	for (const part of observations) {
		const rt = new Set(part.relatimeMetadataChanges);
		for (const name of part.metadataChanges ?? []) changes.set(name, rt.has(name) && changes.get(name) !== false);
	}
	const allowed = new Set<string>();
	for (const [target, relatime] of changes) {
		const resolvedTarget = path.resolve(target);
		const special = classifyObservedSpecialPath(resolvedTarget);
		if (special) {
			if (special !== "ignored") taints.add(special);
			continue;
		}
		if (
			relatime &&
			(selfAccess(target) || selfAccess(resolvedTarget) || Boolean(await options?.allowRelatimeTarget?.(resolvedTarget)))
		) {
			taints.add("clock");
			allowed.add(target);
			allowed.add(resolvedTarget);
			continue;
		}
		if (!(await options?.allowVanishedTarget?.(target))) {
			taints.add("mutable_input");
			recordIncomplete(`metadata_changed:${target}`);
		}
	}
	return (target) => allowed.has(target) || selfAccess(target);
}
type DependencyCaptureEnv =
	| {
			readonly kind: "sandbox";
			readonly session: ActiveSession;
			readonly beforeView: WorkspaceVersionView;
			readonly effects: WorkspaceTransactionDiff;
			readonly external: Awaited<ReturnType<typeof privateCommits>>;
			readonly privateBefore?: PrivateView;
			readonly resolvedTargets?: ReadonlyMap<string, WorkspaceResolvedTarget>;
			readonly childOrigins?: ReadonlyMap<string, string>;
			readonly continuity: {
				readonly hostSince: bigint | undefined;
				readonly allowLocalHostRecapture?: boolean;
				readonly sessionSeal?: boolean;
			};
	  }
	| {
			readonly kind: "native";
			readonly proof: ReturnType<typeof executionDomainProof>;
			readonly hostFacts: HostFactCache;
			readonly ephemeralPaths?: ReadonlySet<string>;
			readonly signal?: AbortSignal;
	  };
type HostBindingNode = { readonly dev: bigint; readonly ino: bigint };
type SessionHostWalkCache = Map<
	string,
	Promise<{ readonly value: DynamicDependency; readonly info: BigIntStats; readonly chain: readonly HostBindingNode[]; readonly since: bigint } | undefined>
>;
type HostEntryResult = Awaited<ReturnType<typeof captureFilesystemEntry>>;
type QualifiedHostInput = { readonly entry: HostEntryResult; readonly chain: readonly HostBindingNode[] };
type ObservedHostPathRequest = { readonly physical: string; readonly role: DependencyRole; readonly listed: boolean; readonly absent: boolean; readonly safe: boolean };
type ObservedPathItem = ExecutionObservation["paths"][number];
const ignoreMissingOrDenied = (error: unknown) => {
	if (missing(error)) return undefined;
	const code = (error as NodeJS.ErrnoException | undefined)?.code;
	if (code === "EACCES" || code === "EPERM") return "denied" as const;
	throw error;
};
const sameBindingChain = (a: readonly HostBindingNode[], b: readonly HostBindingNode[]) =>
	a.length === b.length && a.every((node, i) => node.dev === b[i]!.dev && node.ino === b[i]!.ino);
const isQualifiedHostInputStat = (info: BigIntStats, selfUid: bigint) =>
	(info.uid === 0n || info.uid === selfUid) &&
	((info.mode & 18n) === 0n || (info.isDirectory() && (info.mode & 0o1000n) !== 0n)) &&
	(info.isFile() || info.isDirectory());
/** Checks Linux relatime advancement with explicit sample order (`pre` baseline vs `post` execution stat). */
function matchesRelatimeDelta(
	reference: FilesystemObservationEvidence,
	dep: Pick<Extract<DynamicDependency, { kind: "metadata" }>, "fields" | "digest">,
	nonAtimeFields: readonly FilesystemObservationField[],
	observedAtimeNs: bigint | undefined,
	observedNonAtimeDigest: Sha256Digest | undefined,
	sampleOrder: "pre" | "post",
): boolean {
	if (filesystemObservationDigest(reference, dep.fields) === dep.digest)
		return reference.atimeNs <= reference.mtimeNs || reference.atimeNs <= reference.ctimeNs;
	const current = { atimeNs: reference.atimeNs, nonAtimeDigest: filesystemObservationDigest(reference, nonAtimeFields) };
	const observed = { atimeNs: observedAtimeNs, nonAtimeDigest: observedNonAtimeDigest };
	const before = sampleOrder === "pre" ? current : observed;
	const after = sampleOrder === "pre" ? observed : current;
	return before.atimeNs !== undefined && isSelfRelatimeAdvance(
		before, after, before.atimeNs <= reference.mtimeNs || before.atimeNs <= reference.ctimeNs,
	);
}
const isUnresolvedProcessPath = (observedPath: string) =>
	/^\/proc\/(?:self|thread-self|\d+)\/(?:task\/\d+\/)?(?:cwd|root|fd|map_files)\//.test(observedPath) ||
	/^\/dev\/fd\/\d+\//.test(observedPath);
const observedPathDedupKey = (item: ObservedPathItem) =>
	item.role === "metadata"
		? `m\0${item.path}\0${item.followSymlinks}\0${item.fields?.join(",") ?? ""}\0${item.digest}\0${item.afterWrite ? 1 : 0}\0${item.relatimeArmed ? 1 : 0}`
		: `p\0${item.path}\0${item.role}\0${item.followSymlinks !== false ? 1 : 0}\0${Boolean(item.listed)}\0${item.lookupFailure ?? ""}`;
type HostFileFact = { readonly stat: BigIntStats; readonly contentDigest: Sha256Digest; readonly metadataDigest: Sha256Digest };
interface HostCaptureOptions {
	readonly view: FilesystemReadView;
	readonly deniedPaths: readonly string[];
	readonly sourceRoot?: string;
	readonly files?: ResourceObjectInputs;
	readonly volatilePaths?: readonly string[];
	readonly signal?: AbortSignal;
}
/** Interval-scoped read-only host fact cache: single-pass file reads, pathname probes, and chain memos. */
class HostFactCache {
	readonly options: HostCaptureOptions;
	readonly selfUid = BigInt(process.getuid?.() ?? -1);
	readonly capturedChains = new Map<string, ValidatedPathProof>();
	readonly entry: (target: string) => Promise<HostEntryResult>;
	readonly walkQualifiedChain: (target: string) => Promise<QualifiedHostInput | undefined>;
	private readonly fileFacts = new Map<string, Promise<HostFileFact | undefined>>();
	private readonly inputSlots = { bytes: 0, entries: 0 };

	constructor(options: HostCaptureOptions) {
		this.options = options;
		const { view, volatilePaths = [] } = options;
		this.entry = sharedWalk((target: string) => captureFilesystemEntry(target, undefined, view));
		this.walkQualifiedChain = sharedWalk(async (target: string): Promise<QualifiedHostInput | undefined> => {
			if (containsAnyFilesystemPath(volatilePaths, target)) return;
			const captured = await this.entry(target).catch(ignoreMissingOrDenied);
			if (!captured || captured === "denied" || captured.link !== undefined || !isQualifiedHostInputStat(captured.info, this.selfUid)) return;
			const node: HostBindingNode = { dev: captured.info.dev, ino: captured.info.ino };
			const parent = target === path.dirname(target) ? undefined : await this.walkQualifiedChain(path.dirname(target));
			if (target !== path.dirname(target) && !parent) return;
			const qualified: QualifiedHostInput = { entry: captured, chain: parent ? [node, ...parent.chain] : [node] };
			this.capturedChains.set(path.resolve(target), { kind: "object", chain: qualified.chain });
			return qualified;
		});
	}

	async hostInput(target: string): Promise<HostEntryResult | undefined> {
		return (await this.walkQualifiedChain(target))?.entry;
	}

	async probeSegment(next: string): Promise<ObservedWalkProbe> {
		if (containsAnyFilesystemPath(this.options.deniedPaths, next)) return { kind: "denied", target: next };
		let captured: HostEntryResult;
		try {
			captured = await this.entry(next);
		} catch (error) {
			if (hasErrorCode(error, "ENOENT")) return { kind: "missing", path: next, repository: next };
			if (hasErrorCode(error, "ENOTDIR")) return { kind: "enotdir" };
			throw error;
		}
		if (captured.link !== undefined)
			return { kind: "symlink", path: next, repository: next, target: captured.link, info: captured.info };
		const kind = captured.info.isDirectory() ? "directory" : captured.info.isFile() ? "file" : "special";
		return { kind, path: next, repository: next, info: captured.info };
	}

	async captureFile(
		target: string,
		statInfo: BigIntStats,
		role: DependencyRole,
		options?: { readonly maxFileBytes?: number; readonly persistInputOnly?: boolean },
	): Promise<Extract<DynamicDependency, { kind: "file" }> | undefined> {
		const readFact = async () => {
			const { files, sourceRoot, view, deniedPaths, signal } = this.options;
			if (files && sourceRoot && pathContains(sourceRoot, target) && !containsAnyFilesystemPath(deniedPaths, target)) {
				let file: BorrowedFileDigest | undefined = await files.borrowDigest(target, statInfo, files.contents, view);
				let reservedBytes = 0;
				let reservedEntry = false;
				try {
					const bytes = Number(statInfo.size);
					if (
						!file &&
						statInfo.size <= BigInt(speculativeConfig().filesystem.maxReadBytes) &&
						bytes <= files.remainingBytes - this.inputSlots.bytes &&
						files.remainingEntries - this.inputSlots.entries > 0
					) {
						reservedBytes = bytes;
						reservedEntry = true;
						this.inputSlots.bytes += bytes;
						this.inputSlots.entries++;
						file = await captureFileContent(target, bytes, files.contents, { stat: statInfo, realPath: target, view });
					}
					if (file) await files.remember(target, file);
				} finally {
					this.inputSlots.bytes -= reservedBytes;
					if (reservedEntry) this.inputSlots.entries--;
				}
				if (file) {
					const digest = file.content ? contentDigest(file.content) : (`sha256:${file.hash}` as Sha256Digest);
					return { stat: file.stat, contentDigest: digest, metadataDigest: filesystemMetadataDigest(file.stat) };
				}
			}
			if (options?.persistInputOnly) return undefined;
			const dep = await captureHostObjectDependency(target, target, role, false, statInfo, view, {
				signal, maxFileBytes: options?.maxFileBytes,
			});
			return dep?.kind === "file"
				? { stat: statInfo, contentDigest: dep.contentDigest, metadataDigest: dep.metadataDigest ?? filesystemMetadataDigest(statInfo) }
				: undefined;
		};
		let fact: HostFileFact | undefined;
		const prior = this.fileFacts.get(target);
		if (prior) {
			const existing = await prior;
			if (existing && sameFilesystemIdentity(statInfo, existing.stat)) fact = existing;
		}
		if (!fact) {
			const next = readFact().catch((error) => {
				if (this.fileFacts.get(target) === next) this.fileFacts.delete(target);
				throw error;
			});
			if (!prior) this.fileFacts.set(target, next);
			fact = await next;
			if (fact && !sameFilesystemIdentity(statInfo, fact.stat)) return undefined;
		}
		return fact ? { kind: "file", path: target, role, contentDigest: fact.contentDigest, metadataDigest: fact.metadataDigest } : undefined;
	}

	async rememberObservedFiles(observations: readonly ExecutionObservation[]): Promise<void> {
		const { files, sourceRoot, view, deniedPaths, signal } = this.options;
		if (!files || !sourceRoot || signal?.aborted) return;
		const names = new Map<string, DependencyRole>();
		const { maxObservedInputs } = speculativeConfig().processReuse;
		const maxReadBytes = BigInt(speculativeConfig().filesystem.maxReadBytes);
		for (const observation of observations) {
			for (const input of observation.paths) {
				if (input.role === "metadata" || input.lookupFailure || !pathContains(sourceRoot, input.path)) continue;
				if (names.size >= maxObservedInputs) break;
				names.set(input.path, input.role);
			}
			if (names.size >= maxObservedInputs) break;
		}
		if (!names.size) return;
		const seen = new Set<string>();
		const resolved = await mapFilesystem([...names], async ([name, role]) => {
			try {
				const { stat, resolvedPath } = await view.statWithPath(name, true);
				const target = resolvedPath ?? (await view.realpath(name));
				if (!pathContains(sourceRoot, target) || containsAnyFilesystemPath(deniedPaths, target) || !stat.isFile() || stat.size > maxReadBytes)
					return;
				return { target, stat, role };
			} catch {
				return undefined;
			}
		}, signal);
		const unique = resolved.filter((item): item is NonNullable<typeof item> =>
			Boolean(item && !seen.has(item.target) && !this.fileFacts.has(item.target) && seen.add(item.target)),
		);
		await mapFilesystem(unique, async ({ target, stat, role }) => {
			try {
				await this.captureFile(target, stat, role, { persistInputOnly: true });
			} catch {
				/* Ignore transient errors on independent best-effort file inputs. */
			}
		}, signal);
	}
}
/** Cross-interval session host continuity lookup and adjudication, isolated from interval fact capture. */
async function resolveSessionHostInputs(
	hostFacts: HostFactCache,
	remainingHostPaths: readonly ObservedHostPathRequest[],
	options: {
		readonly session: ActiveSession;
		readonly objectCache: SessionHostWalkCache;
		readonly privateBefore?: PrivateView;
		readonly captureSince: bigint | undefined;
		readonly allowLocalHostRecapture?: boolean;
		readonly isPrivateShadowed: (target: string) => boolean;
		readonly taints: Set<ProvenanceTaint>;
		readonly add: (dependency: DynamicDependency | undefined, reason?: string) => void;
		readonly addHost: (dependency: DynamicDependency | undefined, reason?: string) => void;
	},
): Promise<void> {
	const { session, objectCache, privateBefore, captureSince, allowLocalHostRecapture, isPrivateShadowed, taints, add, addHost } = options;
	const images = await privateInputImages(session, new Set(remainingHostPaths.map((item) => item.physical)), privateBefore);
	const qualified = await mapFilesystem(remainingHostPaths, async (item) => {
		try {
			if (images.has(item.physical))
				return { item, kind: "private" as const, value: images.get(item.physical)?.map((dep) => (dep.kind === "file" ? { ...dep, role: item.role } : dep)) };
			if (item.absent || !item.safe) {
				const dep = item.absent ? await captureHostObjectDependency(item.physical, slash(item.physical), item.role, item.listed, undefined, hostFacts.options.view) : undefined;
				return { item, kind: "direct" as const, value: dep && [dep] };
			}
			const current = await hostFacts.walkQualifiedChain(item.physical);
			if (!current) return { item, kind: "direct" as const, value: undefined };
			const leafStrength: DependencyContinuityStrength = !item.listed && current.entry.info.isDirectory() ? "binding" : "non_atime";
			const cacheKey = `${item.role}\0${item.listed ? 1 : 0}\0${item.physical}`;
			const cached = await objectCache.get(cacheKey);
			if (cached) {
				const chainMatch = sameBindingChain(cached.chain, current.chain);
				const leafMatch = leafStrength === "binding"
					? cached.info.isDirectory() && filesystemMetadataDigest(cached.info) === filesystemMetadataDigest(current.entry.info)
					: sameFilesystemIdentity(cached.info, current.entry.info);
				return { item, kind: "cached_candidate" as const, cacheKey, current, cached, leafStrength, chainMatch, leafMatch };
			}
			return { item, kind: "miss" as const, cacheKey, current };
		} catch (error) {
			return { item, kind: "error" as const, error };
		}
	});
	const changedBySince = new Map<bigint, ReadonlySet<string> | "unavailable">();
	const pendingChecks = new Map<bigint, Map<string, { readonly dev: bigint; readonly ino: bigint; contents: boolean; atime: boolean }>>();
	const checkSinceOf = (cachedSince: bigint) =>
		!allowLocalHostRecapture && captureSince !== undefined && captureSince <= cachedSince ? captureSince : cachedSince;
	for (const entry of qualified) {
		if (entry.kind !== "cached_candidate" || !entry.chainMatch || !entry.leafMatch) continue;
		const sinceKey = checkSinceOf(entry.cached.since);
		const bucket = pendingChecks.get(sinceKey) ?? pendingChecks.set(sinceKey, new Map()).get(sinceKey)!;
		for (let i = 0; i < entry.cached.chain.length; i++) {
			const node = entry.cached.chain[i]!;
			const key = `${node.dev}:${node.ino}`;
			bucket.set(key, { dev: node.dev, ino: node.ino, contents: bucket.get(key)?.contents || (i === 0 && entry.leafStrength !== "binding"), atime: false });
		}
	}
	for (const [sinceKey, bucket] of pendingChecks) {
		const res = session.domain.closed ? undefined : session.domain.changes(sinceKey, [...bucket.values()]);
		changedBySince.set(sinceKey, res ? res.objects : "unavailable");
	}
	const captureHost = (item: Pick<ObservedHostPathRequest, "physical" | "role" | "listed">, info: BigIntStats | undefined) =>
		info?.isFile()
			? hostFacts.captureFile(slash(item.physical), info, item.role)
			: captureHostObjectDependency(item.physical, slash(item.physical), item.role, item.listed, info, hostFacts.options.view);
	const resolvedHost = await mapFilesystem(qualified, async (entry) => {
		if (entry.kind === "error") return { physical: entry.item.physical, error: entry.error };
		if (entry.kind === "private") return { physical: entry.item.physical, fromPrivate: true as const, value: entry.value };
		if (entry.kind === "direct") return { physical: entry.item.physical, fromPrivate: false as const, value: entry.value };
		if (entry.kind === "cached_candidate") {
			const okMatch = entry.chainMatch && entry.leafMatch;
			const check = okMatch ? changedBySince.get(checkSinceOf(entry.cached.since)) : "unavailable";
			if (okMatch && check !== undefined && check !== "unavailable" && !entry.cached.chain.some((node) => check.has(`${node.dev}:${node.ino}`)))
				return { physical: entry.item.physical, fromPrivate: false as const, value: [entry.cached.value] };
			if (!allowLocalHostRecapture) {
				const stage = !entry.chainMatch ? "chain_rebinding"
					: !entry.leafMatch ? (entry.leafStrength === "binding" ? "dir_metadata_changed" : entry.item.listed ? "listed_dir_changed" : "file_identity_changed")
					: check === undefined || check === "unavailable" ? "changes_unavailable" : "object_changed";
				return { physical: entry.item.physical, discontinuity: `input_changed:host_cache:${stage}:${entry.item.physical}` };
			}
		}
		try {
			if (entry.kind === "miss" && captureSince !== undefined && !objectCache.has(entry.cacheKey)) {
				const created = captureHost(entry.item, entry.current.entry.info).then((dep) =>
					dep ? { value: dep, info: entry.current.entry.info, chain: entry.current.chain, since: captureSince } : undefined,
				);
				objectCache.set(entry.cacheKey, created);
				const res = await created;
				return { physical: entry.item.physical, fromPrivate: false as const, value: res && [res.value] };
			}
			const dep = await captureHost(entry.item, entry.current.entry.info);
			return { physical: entry.item.physical, fromPrivate: false as const, value: dep && [dep] };
		} catch (error) {
			return { physical: entry.item.physical, error };
		}
	});
	for (const captured of resolvedHost) {
		if ("error" in captured) {
			taints.add("trace_incomplete");
			add(undefined, `capture:${captured.physical}:${errorMessage(captured.error)}`);
		} else if ("discontinuity" in captured) {
			taints.add("mutable_input");
			add(undefined, `mutable:host_discontinuity:${captured.discontinuity}`);
		} else if (captured.value) {
			for (const dep of captured.value) (captured.fromPrivate ? add : addHost)(dep);
		} else {
			taints.add("mutable_input");
			add(undefined, `mutable:${captured.fromPrivate || isPrivateShadowed(captured.physical) ? "private_preimage" : "external_input"}:${captured.physical}`);
		}
	}
}
async function backfillSessionHostChains(
	capturedChains: Map<string, ValidatedPathProof>,
	hostDeps: readonly DynamicDependency[],
	objectCache: SessionHostWalkCache,
	captureSince: bigint | undefined,
): Promise<void> {
	if (!objectCache.size || captureSince === undefined) return;
	for (const dep of hostDeps) {
		const resolved = path.resolve(dep.path);
		if ((dep.kind !== "file" && dep.kind !== "directory") || capturedChains.has(resolved)) continue;
		const key = dep.kind === "file" ? `${dep.role}\0${0}\0${dep.path}` : `input\0${dep.entriesDigest !== undefined ? 1 : 0}\0${dep.path}`;
		const cached = await objectCache.get(key);
		if (cached && captureSince <= cached.since && stableEqual(cached.value, dep))
			capturedChains.set(resolved, { kind: "object", chain: cached.chain });
	}
}
function createDependencyAccumulator(
	observations: readonly ExecutionObservation[],
	runs: readonly DynamicDependencyCertificate[],
	onIncomplete?: (reason: string) => void,
) {
	const dependencies = new Map<string, DynamicDependency | undefined>();
	const taints = new Set<ProvenanceTaint>([...observations, ...runs].flatMap((part) => part.taints));
	const incompleteReasons = new Set<string>();
	const recordIncomplete = (reason: string) => {
		if (incompleteReasons.has(reason)) return;
		incompleteReasons.add(reason);
		onIncomplete?.(reason);
	};
	for (const part of observations) for (const reason of part.incompleteReasons) recordIncomplete(reason);
	const add = (dependency: DynamicDependency | undefined, reason = "dependency_unavailable") => {
		if (!dependency) return recordIncomplete(reason);
		const identity = dynamicDependencyIdentity(dependency);
		const merged = mergeDynamicDependency(dependencies.get(identity), dependency);
		if (merged === "conflict") recordIncomplete(`dependency_changed_during_execution:${identity}`);
		else dependencies.set(identity, merged);
	};
	for (const port of new Set(observations.flatMap((part) => part.hermeticFixedPorts ?? [])))
		add({ kind: "free_port", path: `/proc/net/port/${port}`, port });
	return { dependencies, taints, incompleteReasons, recordIncomplete, add };
}
type ObservedWaveOutcome<M, L> =
	| { readonly status: "walk_failed"; readonly reason?: string }
	| { readonly status: "denied"; readonly target: string }
	| { readonly status: "content_addressed"; readonly dep: DynamicDependency; readonly host: boolean }
	| { readonly status: "skip" }
	| { readonly status: "special"; readonly taint: ProvenanceTaint | "ignored" }
	| { readonly status: "metadata"; readonly value: M }
	| { readonly status: "leaf"; readonly value: L; readonly executable?: string }
	| { readonly status: "error"; readonly reason: string };
async function runObservedPathWave<M, L>(
	initial: readonly ObservedPathItem[],
	options: {
		readonly signal?: AbortSignal;
		readonly deniedPaths: readonly string[];
		readonly contentAddressedView?: FilesystemReadView;
		readonly includeStableDevices: (item: ObservedPathItem) => boolean;
		readonly taints: Set<ProvenanceTaint>;
		readonly recordIncomplete: (reason: string) => void;
		readonly addDep: (dep: DynamicDependency, host: boolean) => void;
		readonly precheck?: (item: ObservedPathItem) => Extract<ObservedWaveOutcome<M, L>, { status: "denied" | "special" }> | undefined;
		readonly walkItem: (item: ObservedPathItem) => Promise<{ readonly walked?: ObservedWalkResult; readonly failedReason?: string }>;
		readonly resolveTarget: (item: ObservedPathItem, walked: ObservedWalkResult) => {
			readonly observedPath: string; readonly physical: string; readonly isWorkspace: boolean; readonly caRole?: ObservedPathItem["role"];
		};
		readonly shouldSkip?: (item: ObservedPathItem, physical: string, walked: ObservedWalkResult) => boolean;
		readonly captureMetadata: (item: Extract<ObservedPathItem, { role: "metadata" }>, walked: ObservedWalkResult, physical: string) => Promise<ObservedWaveOutcome<M, L>>;
		readonly captureLeaf: (item: Exclude<ObservedPathItem, { role: "metadata" }>, walked: ObservedWalkResult, physical: string, isWorkspace: boolean) => Promise<ObservedWaveOutcome<M, L>>;
		readonly onWalked?: (item: ObservedPathItem, walked: ObservedWalkResult) => void;
		readonly applyMetadata: (value: M) => void;
		readonly applyLeaf: (item: Exclude<ObservedPathItem, { role: "metadata" }>, walked: ObservedWalkResult, value: L) => void;
	},
): Promise<void> {
	const settings = speculativeConfig().processReuse;
	const pending = [...initial];
	const seenInputs = new Set<string>();
	const seenImages = new Set<string>();
	while (pending.length) {
		const wave: ObservedPathItem[] = [];
		for (const item of pending.splice(0, pending.length)) {
			options.signal?.throwIfAborted();
			if (isUnresolvedProcessPath(item.path)) {
				options.recordIncomplete(`unresolved_process_path:${item.path}`);
				continue;
			}
			const key = observedPathDedupKey(item);
			if (seenInputs.has(key)) continue;
			seenInputs.add(key);
			wave.push(item);
		}
		if (!wave.length) continue;
		const resolved = await mapFilesystem(wave, async (item): Promise<{ item: ObservedPathItem; walked?: ObservedWalkResult; outcome: ObservedWaveOutcome<M, L> }> => {
			options.signal?.throwIfAborted();
			const pre = options.precheck?.(item);
			if (pre) return { item, outcome: pre };
			const { walked, failedReason } = await options.walkItem(item);
			if (!walked) return { item, outcome: { status: "walk_failed", reason: failedReason } };
			if (walked.denied) return { item, walked, outcome: { status: "denied", target: walked.denied } };
			const { observedPath, physical, isWorkspace, caRole } = options.resolveTarget(item, walked);
			if (containsAnyFilesystemPath(options.deniedPaths, observedPath))
				return { item, walked, outcome: { status: "denied", target: observedPath } };
			if (options.contentAddressedView && settings.contentAddressedPaths.length > 0) {
				const ca = await captureContentAddressedDependency(physical, caRole ?? item.role, options.contentAddressedView, settings);
				if (ca) return { item, walked, outcome: { status: "content_addressed", dep: ca, host: !isWorkspace } };
			}
			if (options.shouldSkip?.(item, physical, walked)) return { item, walked, outcome: { status: "skip" } };
			const special = classifyObservedSpecialPath(observedPath, settings, options.includeStableDevices(item));
			if (special) return { item, walked, outcome: { status: "special", taint: special } };
			const outcome = item.role === "metadata"
				? await options.captureMetadata(item, walked, physical)
				: await options.captureLeaf(item, walked, physical, isWorkspace);
			return { item, walked, outcome };
		}, options.signal);
		const executables: string[] = [];
		for (const { item, walked, outcome } of resolved) {
			if (outcome.status === "walk_failed") {
				options.recordIncomplete(outcome.reason ?? `pathname_walk:${item.path}`);
				continue;
			}
			if (walked && !walked.denied) {
				options.onWalked?.(item, walked);
				for (const link of walked.links) options.addDep(link.dep, link.host);
			}
			if (outcome.status === "denied") {
				options.taints.add("escaped_sandbox");
				options.recordIncomplete(`denied:${outcome.target}`);
			} else if (outcome.status === "error") {
				options.recordIncomplete(outcome.reason);
			} else if (outcome.status === "content_addressed") {
				options.addDep(outcome.dep, outcome.host);
			} else if (outcome.status === "special") {
				if (outcome.taint !== "ignored") options.taints.add(outcome.taint);
			} else if (outcome.status === "metadata") {
				options.applyMetadata(outcome.value);
			} else if (outcome.status === "leaf") {
				options.applyLeaf(item as Exclude<ObservedPathItem, { role: "metadata" }>, walked!, outcome.value);
				if (outcome.executable) executables.push(outcome.executable);
			}
		}
		const newExecutables = executables.filter((p) => seenImages.size < settings.interpreterImages && !seenImages.has(p) && Boolean(seenImages.add(p)));
		if (newExecutables.length) {
			for (const interpreter of await mapFilesystem(newExecutables, (physical) => imageInterpreter(physical), options.signal))
				if (interpreter?.startsWith("/")) pending.push({ path: interpreter, role: "executable" });
		}
	}
}
async function walkObservedLocks(
	observations: readonly ExecutionObservation[],
	options: {
		readonly walk: (input: readonly [string, boolean, boolean?, boolean?]) => Promise<ObservedWalkResult | undefined>;
		readonly deniedPaths: readonly string[];
		readonly signal?: AbortSignal;
		readonly onLink: (link: WalkLink) => void;
		readonly onDenied: (target: string) => void;
		readonly onWalkFailed: (lockPath: string) => void;
		readonly onTarget: (walked: ObservedWalkResult, lock: NonNullable<ExecutionObservation["locks"]>[number]) => Promise<void>;
	},
): Promise<void> {
	for (const lock of observations.flatMap((part) => part.locks ?? [])) {
		options.signal?.throwIfAborted();
		const target = path.resolve(lock.path);
		if (containsAnyFilesystemPath(options.deniedPaths, target)) { options.onDenied(target); continue; }
		const walked = await options.walk([lock.path, true, false]);
		if (!walked || walked.blocked || walked.enotdir) { options.onWalkFailed(lock.path); continue; }
		if (walked.denied) { options.onDenied(walked.denied); continue; }
		for (const link of walked.links) options.onLink(link);
		if (containsAnyFilesystemPath(options.deniedPaths, walked.path)) { options.onDenied(walked.path); continue; }
		await options.onTarget(walked, lock);
	}
}
async function captureNativeDependencies(
	env: Extract<DependencyCaptureEnv, { kind: "native" }>,
	observations: readonly ExecutionObservation[],
	runs: readonly DynamicDependencyCertificate[] = [],
) {
	const { signal, hostFacts, ephemeralPaths, proof } = env;
	const { view, deniedPaths } = hostFacts.options;
	const settings = speculativeConfig().processReuse;
	const { dependencies, taints, incompleteReasons, recordIncomplete, add } = createDependencyAccumulator(observations, runs);
	const walk = createObservedPathWalker({
		shortCircuitMissing: true,
		probeUnvisitedLeaf: true,
		onAscendDirectory: (popped) =>
			popped.info ? { dep: { kind: "directory", path: popped.path, metadataDigest: filesystemMetadataDigest(popped.info) }, host: true } : undefined,
		onMissingPath: (missingPath) => (containsAnyFilesystemPath(deniedPaths, missingPath) ? missingPath : undefined),
		probeSegment: (next) => hostFacts.probeSegment(next),
	});
	await checkObservedMetadataChanges(observations, taints, recordIncomplete);
	await runObservedPathWave<{ readonly dep: DynamicDependency; readonly clock?: true }, DynamicDependency>(
		observations.flatMap((part) => part.paths),
		{
			signal, deniedPaths, contentAddressedView: view, includeStableDevices: () => true,
			taints, recordIncomplete, addDep: (dep) => add(dep),
			precheck: (item) => {
				const raw = path.resolve(item.path);
				if (containsAnyFilesystemPath(deniedPaths, raw)) return { status: "denied", target: raw };
				const special = classifyObservedSpecialPath(raw, settings);
				return special ? { status: "special", taint: special } : undefined;
			},
			walkItem: async (item) => {
				const follow = item.role === "metadata" ? item.followSymlinks : item.followSymlinks !== false;
				const walked = await walk([item.path, follow, item.role !== "metadata" && item.lookupFailure === "ENOENT"]);
				if (!walked) return { failedReason: `pathname_walk:${item.path}` };
				if (walked.enotdir || (walked.blocked && (item.role === "metadata" || item.lookupFailure !== "ENOTDIR" || !walked.leafInfo)))
					return { failedReason: `path_blocked:${item.path}` };
				return { walked };
			},
			resolveTarget: (item, walked) => {
				const resolved = walked.path || path.resolve(item.path);
				return { observedPath: resolved, physical: resolved, isWorkspace: false, caRole: walked.blocked ? "input" : item.role };
			},
			captureMetadata: async (item, walked, physical) => {
				if (walked.leafMissing || !walked.leafInfo) return { status: "error", reason: `metadata_changed:${item.path}` };
				const metaPath = (item.path.length > 1 && item.path.endsWith("/")) || item.path.split("/").includes("..") ? physical : item.path;
				const dep = await captureMetadataDependency(metaPath, metaPath, item.followSymlinks, item.fields, view, walked.leafInfo);
				if (dep.digest === item.digest) return { status: "metadata", value: { dep } };
				const fields = item.fields ?? FILESYSTEM_OBSERVATION_FIELDS;
				const nonAtime = fields.includes("atimeNs") ? fields.filter((f) => f !== "atimeNs") : undefined;
				if (nonAtime && item.nonAtimeDigest !== undefined && matchesRelatimeDelta(walked.leafInfo, item, nonAtime, item.atimeNs, item.nonAtimeDigest, "post"))
					return { status: "metadata", value: { dep: { ...dep, fields: nonAtime, digest: item.nonAtimeDigest }, clock: true } };
				return { status: "error", reason: `metadata_changed:${item.path}` };
			},
			captureLeaf: async (item, walked, physical) => {
				if (walked.blocked) {
					if (!walked.leafInfo?.isFile()) return { status: "error", reason: `special_input:${physical}` };
					const dep = await hostFacts.captureFile(physical, walked.leafInfo, "input", { maxFileBytes: settings.maxCaptureBytes });
					return dep ? { status: "leaf", value: dep } : { status: "error", reason: `file_changed:${physical}` };
				}
				if (walked.leafMissing || !walked.leafInfo)
					return { status: "leaf", value: { kind: "absence", path: walked.missingPath ?? item.path } };
				if (walked.leafSymlink) return { status: "leaf", value: walked.leafSymlink };
				if (walked.leafInfo.isDirectory()) {
					const dep = await captureHostObjectDependency(physical, physical, item.role, !!item.listed, walked.leafInfo, view, {});
					return dep ? { status: "leaf", value: dep } : { status: "error", reason: `directory_unavailable:${physical}` };
				}
				if (walked.leafInfo.isFile()) {
					const dep = await hostFacts.captureFile(physical, walked.leafInfo, item.role, { maxFileBytes: settings.maxCaptureBytes });
					return dep
						? { status: "leaf", value: dep, executable: item.role === "executable" ? physical : undefined }
						: { status: "error", reason: `file_changed:${physical}` };
				}
				return { status: "error", reason: `special_input:${item.path}` };
			},
			applyMetadata: ({ dep, clock }) => { if (clock) taints.add("clock"); add(dep); },
			applyLeaf: (_, __, dep) => add(dep),
		},
	);
	await walkObservedLocks(observations, {
		walk, deniedPaths, signal,
		onLink: (link) => add(link.dep),
		onDenied: (target) => { taints.add("escaped_sandbox"); recordIncomplete(`denied:${target}`); },
		onWalkFailed: (lockPath) => recordIncomplete(`pathname_walk:${lockPath}`),
		onTarget: async (walked, lock) => {
			const target = walked.path || path.resolve(lock.path);
			if (walked.leafMissing || !walked.leafInfo?.isFile()) recordIncomplete(`lock_target_changed:${target}`);
			else add({ kind: "lock", path: target, exclusive: lock.exclusive });
		},
	});
	if (runs.length) {
		const extraDeps = new Map<string, DynamicDependency>();
		for (const run of runs) for (const dep of run.dependencies) {
			const key = dynamicDependencyIdentity(dep);
			add(dep);
			const merged = dependencies.get(key);
			if (merged) extraDeps.set(key, merged);
		}
		if (!incompleteReasons.size && extraDeps.size) {
			const recheck = await validateDynamicDependencyCertificate(
				{ complete: true, dependencies: [...extraDeps.values()], taints: [] },
				{ signal, readView: view, failFast: true },
			);
			if (recheck.status !== "valid") recordIncomplete("replayed_dependency_stale");
		}
	}
	const finalDependencies = Object.freeze([...dependencies.values()].flatMap((value) => value ?? []));
	const complete = observations.every((p) => p.complete) && runs.every((r) => r.complete) && incompleteReasons.size === 0;
	const validateProof = complete ? proof.seal(finalDependencies, (target) => target, ephemeralPaths) : undefined;
	if (validateProof && !validateProof()) recordIncomplete("host_discontinuity");
	const finalComplete = complete && incompleteReasons.size === 0;
	return {
		complete: finalComplete, sourceComplete: finalComplete, dependencies: finalDependencies,
		taints: Object.freeze([...taints].sort()), incompleteReasons: [...incompleteReasons],
		validateProof: finalComplete ? validateProof : undefined,
	};
}
async function captureDependencies(
	env: DependencyCaptureEnv,
	observations: readonly ExecutionObservation[],
	runs: readonly DynamicDependencyCertificate[] = [],
): Promise<{
	readonly complete: boolean;
	readonly sourceComplete: boolean;
	readonly dependencies: readonly DynamicDependency[];
	readonly taints: readonly ProvenanceTaint[];
	readonly incompleteReasons: string[];
	readonly dependencyOrigins?: ReadonlyMap<string, string>;
	readonly validateProof?: () => boolean;
}> {
	if (env.kind === "native") return captureNativeDependencies(env, observations, runs);
	const { session, beforeView, effects, external, privateBefore, resolvedTargets, childOrigins, continuity } = env;
	if (!effects.complete) throw new Error(`workspace effects are incomplete: ${effects.reason}`);
	await using privateReads = FilesystemReadView.ambient();
	const hostReads = await (session.task.hostReads ??= FilesystemReadView.open());
	const processReuseCfg = speculativeConfig().processReuse;
	const volatilePaths = processReuseCfg.volatilePaths;
	const hasContentAddressed = processReuseCfg.contentAddressedPaths.length > 0;
	const objectCache: SessionHostWalkCache = (session.hostWalk ??= new Map());
	const captureSince = continuity.hostSince;
	const hostFacts = new HostFactCache({ view: hostReads, deniedPaths: session.deniedPaths, volatilePaths });
	const hostEntry = hostFacts.entry;
	const selfUid = hostFacts.selfUid;
	const hostInput = (target: string, _ancestor?: boolean) => hostFacts.hostInput(target);
	const observed = observations.flatMap((part) => part.paths);
	// Original versions belong to the transaction; a later pathname is never its input source.
	const captureBefore = sharedWalk(
		async ([relative, listed]: readonly [string, boolean]) => {
			const structure = await beforeView.entry(relative, { listed });
			if (!structure || structure.kind !== "file") return structure;
			const digest = await beforeView.digest(relative);
			if (!digest) throw new Error(`transaction input version is unavailable: ${relative}`);
			return { ...structure, digest };
		},
		([relative, listed]) => `${listed ? 1 : 0}:${relative}`,
	);
	const before = (physicalPath: string, listed = false) => {
		const relative = relativeFilesystemPath(beforeView.root, physicalPath);
		return relative === undefined
			? Promise.reject(new Error(`workspace dependency escapes snapshot: ${physicalPath}`))
			: captureBefore([relative, listed]);
	};
	// A name it created itself depends only on having been free, not on everything else its directory held.
	const created = new Set<string>();
	const parentWrites = new Set<string>();
	for (const part of observations) {
		for (const name of part.written ?? []) {
			const raw = session.workspace.sandboxRoot + "/" + name;
			const target = isNormalizedAbsolutePosix(raw) ? raw : path.resolve(session.workspace.sandboxRoot, name);
			created.add(target);
			parentWrites.add(path.dirname(target));
		}
	}
	const exclusions = (target: string) =>
		path.resolve(target) === path.resolve(session.workspace.sandboxRoot)
			? session.workspace.observationExcludes
			: undefined;
	const workspaceDependency = async (
		physical: string,
		logical: string,
		role: DependencyRole,
		listed = true,
		absent = false,
	) => {
		const view = resolveWorkspaceMountView(session, logical);
		if (view.kind === "opaque") return undefined;
		if (view.kind === "excluded_absent") {
			if (!absent) return undefined;
			const dep = await captureAbsenceDependency(view.hostPrefix, slash(view.hostPrefix), false, [], undefined, hostReads);
			if (dep) hostBacked.add(dynamicDependencyIdentity(dep));
			return dep;
		}
		const entry = await before(physical, listed);
		return snapshotDependency(
			logical,
			entry?.kind === "file" && entry.aliases
				? {
						...entry,
						aliases: entry.aliases.map((name) => session.projection.toLogical(name)).sort(),
					}
				: entry,
			undefined,
			role,
			{
				excludedEntries: exclusions(physical),
				listed,
			},
		);
	};
	const { dependencies, taints, incompleteReasons, recordIncomplete, add } = createDependencyAccumulator(
		observations,
		runs,
		continuity.sessionSeal
			? (reason) => {
					if (!COVERAGE_INCOMPLETE_REASONS.has(reason)) forwardRootEvidenceReason(session, reason);
				}
			: undefined,
	);
	const hostBacked = new Set<string>();
	const dependencyOrigins = new Map<string, string>();
	const noteOrigin = (dependency: DynamicDependency | undefined, origin: string) => {
		if (!dependency) return;
		const id = dynamicDependencyIdentity(dependency);
		const prev = dependencyOrigins.get(id);
		if (!prev) dependencyOrigins.set(id, origin);
		else if (!prev.split("+").includes(origin)) dependencyOrigins.set(id, `${prev}+${origin}`);
	};
	const coverage = session.workspace.processCoverage;
	const cover = (target: string, listed: boolean) => {
		if (!coverage) return;
		const logical = session.projection.toLogical(target);
		if (session.gitDirectory && pathContains(session.gitDirectory, logical)) return;
		const name = relativeFilesystemPath(session.sourceRoot, logical);
		if (name !== undefined && !coverage.covers(name, listed)) recordIncomplete("workspace_directory_not_materialized");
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
		if (coverage.plan()?.kind === "full") recordIncomplete("partial_workspace_write");
	}
	if (external.proof.kind === "incomplete") recordIncomplete(external.proof.reason);
	let complete = observations.every((part) => part.complete);
	if (!complete) taints.add("trace_incomplete");
	const addHost = (dependency: DynamicDependency | undefined, reason = "dependency_unavailable") => {
		add(dependency, reason);
		if (dependency) hostBacked.add(dynamicDependencyIdentity(dependency));
	};
	const changed = new Set(effects.effects.map((effect) => effect.logicalPath));
	const changedParents = new Set<string>();
	for (const target of changed) {
		const parentDir = path.dirname(target);
		if (pathContains(session.sourceRoot, parentDir)) changedParents.add(parentDir);
	}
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
	let privateMovedPaths: Promise<FilesystemPathIndex | undefined> | undefined;
	const privateObjectUnmoved = async (target: string) => {
		// A rename/link of this name or an ancestor can retain its object elsewhere.
		// Unrelated multi-path writes do not extend the lifetime of this private object.
		const index = await (privateMovedPaths ??= Promise.all(
			sessionWriters(session)
				.filter((writer) => writer.trace)
				.map(readWriterTrace),
		).then(
			(traces) => {
				const moved = new Set<string>();
				for (const trace of traces) {
					if (trace.unsafe) return undefined;
					for (const write of trace.writes) {
						if (!write.paths) return undefined;
						if (write.paths.length > 1) {
							for (const name of write.paths) moved.add(name);
						}
					}
				}
				return filesystemPathIndex([...moved]);
			},
		));
		return (
			index !== undefined &&
			!index.hasAncestorOrSelf(target) &&
			!index.hasAncestorOrSelf(privateBackingPath(session, target))
		);
	};
	const vanishedPrivateObject = async (target: string) =>
		external.before.get(target)?.kind === "absence" &&
		!retainedExternal.has(target) &&
		(await privateObjectUnmoved(target));
	const selfAccess = await checkObservedMetadataChanges(observations, taints, recordIncomplete, {
		projection: session.projection,
		allowRelatimeTarget: async (resolvedTarget) =>
			!pathContains(session.sourceRoot, resolvedTarget) && (await hostInput(resolvedTarget)) !== undefined,
		allowVanishedTarget: vanishedPrivateObject,
	});
	const stripRelatimeWithBaseline = (
		dep: Extract<DynamicDependency, { kind: "metadata" }>,
		baseline: FilesystemObservationEvidence | undefined,
		sampleOrder: "pre" | "post",
		observedAtimeNs?: bigint,
		observedNonAtimeDigest?: Sha256Digest,
		observedRelatimeArmed?: boolean,
	): Extract<DynamicDependency, { kind: "metadata" }> => {
		if (!selfAccess(dep.path)) return dep;
		const fields = dep.fields ?? FILESYSTEM_OBSERVATION_FIELDS;
		if (!fields.includes("atimeNs")) return dep;
		const nonAtimeFields = fields.filter((field) => field !== "atimeNs");
		const stripWith = (digest: Sha256Digest) => {
			taints.add("clock");
			const stripped = { ...dep, fields: nonAtimeFields, digest };
			noteOrigin(stripped, "relatime_stripped");
			return stripped;
		};
		if (observedRelatimeArmed && observedNonAtimeDigest) return stripWith(observedNonAtimeDigest);
		return baseline && matchesRelatimeDelta(baseline, dep, nonAtimeFields, observedAtimeNs, observedNonAtimeDigest, sampleOrder)
			? stripWith(filesystemObservationDigest(baseline, nonAtimeFields))
			: dep;
	};
	const workspaceMetadataBaseline = (entry: WorkspaceStructureEntry | undefined, relative: string) =>
		entry && "observed" in entry && entry.observed
			? (session.workspace.projectMetadata?.(entry.observed) ?? entry.observed)
			: session.workspace.hasFrozenBaseline
				? undefined
				: session.workspace.liveOriginal?.get(relative);
	const stripExternalAtime = async (
		dep: Extract<DynamicDependency, { kind: "metadata" }>,
		observedAtimeNs?: bigint,
		observedNonAtimeDigest?: Sha256Digest,
		observedRelatimeArmed?: boolean,
	) => {
		if (!selfAccess(dep.path) || !(dep.fields ?? FILESYSTEM_OBSERVATION_FIELDS).includes("atimeNs")) return dep;
		const baseline = observedRelatimeArmed && observedNonAtimeDigest ? undefined : (await hostInput(dep.path))?.info;
		return stripRelatimeWithBaseline(dep, baseline, "post", observedAtimeNs, observedNonAtimeDigest, observedRelatimeArmed);
	};
	const stripWorkspaceAtime = (
		dep: Extract<DynamicDependency, { kind: "metadata" }>,
		entry: WorkspaceStructureEntry | undefined,
		relative: string,
		observedAtimeNs?: bigint,
		observedNonAtimeDigest?: Sha256Digest,
		observedRelatimeArmed?: boolean,
	) => stripRelatimeWithBaseline(dep, workspaceMetadataBaseline(entry, relative), "pre", observedAtimeNs, observedNonAtimeDigest, observedRelatimeArmed);
	const externalParentWrites = new Set(observations.flatMap((part) => part.externalWrittenParents ?? []));
	const externalMutatedEntryDirs = new Set<string>();
	for (const [target, dep] of external.before) {
		if (dep?.kind === "absence") externalMutatedEntryDirs.add(path.dirname(target));
	}
	for (const change of external.changes) {
		if (!change.before || !change.after) externalMutatedEntryDirs.add(path.dirname(change.target));
	}
	const bindParentMetadataPrestate = async (
		meta: Extract<DynamicDependency, { kind: "metadata" }>,
		externalParentWritten: boolean,
	): Promise<DynamicDependency | "private_preimage" | undefined> => {
		if (externalParentWritten) {
			const mount = resolveSessionMount(privateBefore?.mounts, meta.path);
			const isPrivateMountRoot = mount?.kind === "private" && meta.path === mount.mountPath;
			// Private mount roots project host lower metadata at NS_SETUP, so lower continuity must span from session projection start.
			const since = isPrivateMountRoot
				? session.sealing.privateSince
				: (privateBefore?.startedAt ?? session.sealing.privateSince);
			if (!since) return undefined;
			if (privateBefore) {
				if (privateDeleted(privateBefore, meta.path)) return "private_preimage";
				if (isPrivateMountRoot) {
					const overlayCaptured = privateBefore.overlayVersions.get(mount);
					const rootEntry = overlayCaptured?.entries.get("");
					if (
						!overlayCaptured?.snapshot.complete ||
						overlayCaptured.entries.size !== 1 ||
						!rootEntry ||
						!mount.initialUpperStat ||
						!sameDirRootMetadata(rootEntry.captured.info, mount.initialUpperStat)
					)
						return "private_preimage";
				}
				const preSource = privateSource(privateBefore, meta.path);
				if (!preSource.captured?.snapshot.complete) return "private_preimage";
				const prefix = preSource.relative ? `${preSource.relative}/` : "";
				if (preSource.captured.entries.has(preSource.relative) ||
					[...preSource.captured.entries.keys()].some((entry) => prefix ? entry.startsWith(prefix) : entry.length > 0))
					return "private_preimage";
			}
			const hostDir = await hostInput(meta.path, true);
			if (!hostDir?.info.isDirectory() || !settledFilesystemStat(hostDir.info, since, meta.path))
				return undefined;
			const rebound = await stripExternalAtime({
				...meta,
				digest: filesystemObservationDigest(hostDir.info, meta.fields),
			});
			noteOrigin(rebound, "private_parent_rebind");
			return rebound;
		}
		const physical = session.projection.toPhysical(meta.path);
		const relative = physical && relativeFilesystemPath(beforeView.root, physical);
		if (!physical || relative === undefined) return undefined;
		const entry = await beforeView.entry(relative, { listed: false });
		if (!entry) return workspaceDependency(physical, meta.path, "input", false);
		if (entry.kind === "directory" && entry.observed) {
			const projected = session.workspace.projectMetadata?.(entry.observed) ?? entry.observed;
			const rebound = stripWorkspaceAtime(
				{
					...meta,
					digest: filesystemObservationDigest(projected, meta.fields),
				},
				entry,
				relative,
			);
			noteOrigin(rebound, "workspace_parent_rebind");
			return rebound;
		}
		if (entry.kind === "file") {
			const live = workspaceMetadataBaseline(entry, relative);
			if (live) {
				const rebound = stripWorkspaceAtime(
					{
						...meta,
						digest: filesystemObservationDigest(live, meta.fields),
					},
					entry,
					relative,
				);
				noteOrigin(rebound, "workspace_parent_rebind");
				return rebound;
			}
		}
		return undefined;
	};
	const isPrivateShadowed = (target: string) =>
		Boolean(privateEntry(privateBefore, target) || privateDeleted(privateBefore, target));
	const atStart = sharedWalk(
		async (
			dependency: DynamicDependency,
		): Promise<{ readonly dep: DynamicDependency | undefined; readonly host: boolean }> => {
			if (dependency.kind === "free_port") return { dep: dependency, host: false };
			if (dependency.kind !== "lock" && external.before.has(dependency.path)) {
				const initial = external.before.get(dependency.path);
				const host = external.hostBefore.has(dependency.path);
				// Only a private object created AND removed by this run can discard its metadata.
				// A retained output's identity must still agree with the object the Actor will see,
				// unless replay accepts both clock and confinement_observation taints (matching parent afterWrite).
				if (dependency.kind !== "metadata" || (await vanishedPrivateObject(dependency.path))) {
					noteOrigin(initial, "private_before_rebind");
					return { dep: initial, host };
				}
				const accepted = acceptedReplayTaints();
				if (
					initial !== undefined &&
					accepted.includes("clock") &&
					accepted.includes("confinement_observation")
				) {
					taints.add("clock");
					taints.add("confinement_observation");
					noteOrigin(initial, "private_before_rebind");
					return { dep: initial, host };
				}
			}
			if (
				dependency.kind === "metadata" &&
				externalParentWrites.has(dependency.path) &&
				externalMutatedEntryDirs.has(dependency.path) &&
				(!pathContains(session.sourceRoot, dependency.path) ||
					Boolean(session.gitDirectory && pathContains(session.gitDirectory, dependency.path)))
			) {
				const accepted = acceptedReplayTaints();
				if (accepted.includes("clock") && accepted.includes("confinement_observation")) {
					const bound = await bindParentMetadataPrestate(dependency, true);
					if (bound && bound !== "private_preimage") {
						taints.add("clock");
						taints.add("confinement_observation");
						return { dep: bound, host: true };
					}
				}
			}
			const physical = session.projection.toPhysical(dependency.path);
			const relative = physical && relativeFilesystemPath(beforeView.root, physical);
			if (
				!physical ||
				relative === undefined ||
				hasExcludedSegment(relative, session.workspace.observationExcludes)
			) {
				const result = dependency.kind === "metadata" ? await stripExternalAtime(dependency) : dependency;
				return { dep: result, host: !isPrivateShadowed(dependency.path) };
			}
			if (dependency.kind === "metadata") {
				const dirty =
					changed.has(dependency.path) || checkpointWritten?.has(dependency.path) || created.has(physical);
				if (!dirty && !parentWrites.has(physical)) {
					const fields = dependency.fields ?? FILESYSTEM_OBSERVATION_FIELDS;
					if (
						!fields.includes("atimeNs") ||
						!selfAccess(dependency.path)
					) {
						noteOrigin(dependency, !fields.includes("atimeNs") ? "observer_non_atime" : "traced");
						return { dep: dependency, host: false };
					}
				}
			}
			const entry = await beforeView.entry(relative, {
				listed: dependency.kind === "directory" && dependency.entriesDigest !== undefined,
			});
			if (
				dependency.kind === "metadata" &&
				parentWrites.has(physical) &&
				entry?.kind === "directory" &&
				entry.observed
			) {
				const rebound = {
					...dependency,
					digest: filesystemObservationDigest(
						session.workspace.projectMetadata?.(entry.observed) ?? entry.observed,
						dependency.fields,
					),
				};
				noteOrigin(rebound, "workspace_parent_rebind");
				return { dep: rebound, host: false };
			}
			switch (dependency.kind) {
				case "metadata":
					if (
						changed.has(dependency.path) ||
						checkpointWritten?.has(dependency.path) ||
						(entry && created.has(physical))
					) {
						const accepted = acceptedReplayTaints();
						if (accepted.includes("clock") && accepted.includes("confinement_observation")) {
							taints.add("clock");
							taints.add("confinement_observation");
							return { dep: await workspaceDependency(physical, dependency.path, "input"), host: false };
						}
						return { dep: dependency, host: false };
					}
					if (entry || !created.has(physical))
						return { dep: stripWorkspaceAtime(dependency, entry, relative), host: false };
					break;
				case "absence": {
					if (!entry) {
						if (dependency.parentEntriesDigest === undefined) return { dep: dependency, host: false };
						const up = relativeFilesystemPath(beforeView.root, path.dirname(physical));
						const parent =
							up === undefined ? undefined : await beforeView.entry(up, { listed: true });
						if (parent?.kind === "directory" && parent.entriesDigest === dependency.parentEntriesDigest)
							return { dep: dependency, host: false };
					}
					break;
				}
				case "directory":
					if (
						entry?.kind === "directory" &&
						entry.metadataDigest === dependency.metadataDigest &&
						(dependency.entriesDigest ?? entry.entriesDigest) === entry.entriesDigest
					)
						return { dep: dependency, host: false };
					break;
				case "symlink":
					if (entry?.kind === "symlink" && entry.target === dependency.target)
						return { dep: dependency, host: false };
					break;
				case "lock":
					if (entry?.kind === "file") return { dep: dependency, host: false };
					break;
				default:
					if (
						!changed.has(dependency.path) &&
						entry?.kind === "file" &&
						entry.metadataDigest === dependency.metadataDigest
					)
						return { dep: dependency, host: false };
			}
			return {
				dep: await workspaceDependency(
					physical,
					dependency.path,
					dependency.kind === "file" ? dependency.role : "input",
					dependency.kind === "directory" && !!dependency.entriesDigest,
				),
				host: false,
			};
		},
		JSON.stringify,
	);
	// Kernel pathname walk over the baseline: links are recorded and expanded in place and `..` leaves the directory
	// actually reached, verifying that the sandbox resolved the exact same object.
	const walk = createObservedPathWalker({
		memoizeNormalized: true,
		onAscendDirectory: async (popped) => {
			const dep = popped.physical
				? await workspaceDependency(popped.physical, popped.repository, "input", false, false)
				: popped.info
					? ({ kind: "directory", path: popped.path, metadataDigest: filesystemMetadataDigest(popped.info) } as const)
					: undefined;
			return dep?.kind === "directory" ? { dep, host: !popped.physical } : undefined;
		},
		onAscendMissing: async (popped, absent) => {
			if (!absent) return undefined;
			const dep = popped.physical
				? await workspaceDependency(popped.physical, popped.repository, "input", false, true)
				: await captureDirectoryDependency(popped.path, popped.path, false, [], false, undefined, hostReads).catch(
						(error) =>
							missing(error)
								? captureAbsenceDependency(privateBackingPath(session, popped.path), popped.path, false, [], undefined, privateReads)
								: undefined,
					);
			if (dep?.kind !== "directory" && (dep?.kind !== "absence" || created.has(popped.physical ?? popped.path) || own.has(popped.path)))
				return undefined;
			return { dep, host: !popped.physical };
		},
		probeSegment: async (rawNext, { ancestor, hasPending }) => {
			let next = rawNext;
			if (coverage) cover(next, false);
			// The repository is the workspace's own, mounted read-only (also when reached through the overlay): the host walk captures it.
			const repository = session.projection.isWorkspacePhysical(next) ? session.projection.toLogical(next) : next;
			const mountView = pathContains(session.sourceRoot, repository) ? resolveWorkspaceMountView(session, repository) : undefined;
			if (mountView?.kind === "opaque") return { kind: "opaque" };
			if (mountView?.kind === "host" || mountView?.kind === "excluded_absent") next = repository;
			const physical = mountView?.kind === "workspace" ? mountView.path : undefined;
			const captured = !physical && !containsAnyFilesystemPath(volatilePaths, next) ? await hostEntry(next).catch(ignoreMissingOrDenied) : undefined;
			if (captured === "denied") return { kind: "opaque" };
			const entry = physical
				? await beforeView.entry(relativeFilesystemPath(beforeView.root, physical)!, { listed: false })
				: captured?.link !== undefined
					? { kind: "symlink" as const, target: captured.link }
					: captured?.info.isDirectory()
						? { kind: "directory" as const }
						: captured?.info.isFile()
							? { kind: "file" as const }
							: undefined;
			if (entry?.kind === "symlink") {
				const hostComplete = captured
					? (captured.info.uid === 0n || captured.info.uid === selfUid) && Boolean(await hostInput(path.dirname(next), true))
					: true;
				return {
					kind: "symlink", path: next, physical, repository, target: entry.target!,
					logicalLink: session.projection.isWorkspacePhysical(next) ? session.projection.toLogical(next) : next,
					info: captured?.info, hostComplete,
				};
			}
			if (entry?.kind === "directory") {
				const hostComplete = captured?.info.isDirectory() ? Boolean(await hostInput(next, ancestor || hasPending)) : true;
				return { kind: "directory", path: next, physical, repository, info: captured?.info, hostComplete };
			}
			if (entry?.kind === "file") return { kind: "file", path: next, physical, repository, info: captured?.info };
			return { kind: "missing", path: next, physical, repository };
		},
	});
	const own = new Set(external.before.keys());
	// A lock on a file it made itself no one else could have held; resolve through the same mount view as all other inputs.
	await walkObservedLocks(observations, {
		walk, deniedPaths: session.deniedPaths,
		onLink: (link) => (link.host ? addHost(link.dep) : add(link.dep)),
		onDenied: (target) => {
			taints.add("escaped_sandbox");
			recordIncomplete(`denied:${target}`);
		},
		onWalkFailed: (lockPath) => add(undefined, `pathname_walk:${lockPath}`),
		onTarget: async (walked, lock) => {
			const repository = session.projection.isWorkspacePhysical(walked.path)
				? session.projection.toLogical(walked.path)
				: walked.path;
			const mountView = resolveWorkspaceMountView(session, repository);
			if (mountView.kind === "opaque") {
				add(undefined, `pathname_walk:${lock.path}`);
				return;
			}
			if (mountView.kind === "workspace") {
				if (await before(mountView.path)) add({ kind: "lock", path: repository, exclusive: lock.exclusive });
				return;
			}
			const target = slash(repository);
			const dep: DynamicDependency = { kind: "lock", path: target, exclusive: lock.exclusive };
			if (own.has(target)) {
				const pre = external.before.get(target);
				if (pre === undefined) add(undefined, `mutable:lock:${target}`);
				else if (pre.kind !== "absence") {
					if (external.hostBefore.has(target)) addHost(dep);
					else add(dep);
				}
				return;
			}
			if (isPrivateShadowed(target)) {
				if (privateEntry(privateBefore, target)) add(dep);
				return;
			}
			try {
				const host = await hostEntry(target).catch(ignoreMissingOrDenied);
				if (host === "denied") {
					taints.add("escaped_sandbox");
					recordIncomplete(`denied:${target}`);
				} else if (host) {
					addHost(dep);
				}
			} catch (error) {
				taints.add("trace_incomplete");
				add(undefined, `capture:lock:${target}:${errorMessage(error)}`);
			}
		},
	});
	const pending = [...observed];
	if (resolvedTargets?.size) {
		const rawRelOf = workspaceOperand([session.workspace.sandboxRoot, session.sourceRoot]);
		const toLogical = (rel: string) => (rel ? path.posix.join(session.sourceRoot, rel) : session.sourceRoot);
		const seenLookups = new Set<string>();
		const matchedRaw = new Set<string>();
		for (const resolved of resolvedTargets.values()) {
			for (const lookup of resolved.baselineLookups) {
				if (seenLookups.has(lookup)) continue;
				seenLookups.add(lookup);
				const lookupPath = toLogical(lookup);
				if (coverage) cover(lookupPath, false);
				pending.push({ path: lookupPath, role: "input" as const, followSymlinks: false as const });
			}
		}
		for (const item of observed) {
			const follow = item.role === "metadata" ? item.followSymlinks : item.followSymlinks !== false;
			const rawRel = rawRelOf(item.path);
			const key = rawRel !== undefined ? `${follow ? 1 : 0}\0${rawRel}` : undefined;
			const resolved = key !== undefined ? resolvedTargets.get(key) : undefined;
			if (!resolved) continue;
			matchedRaw.add(key!);
			const targetPath = toLogical(resolved.target);
			if (coverage) cover(targetPath, item.role !== "metadata" && Boolean(item.listed));
			pending.push({ ...item, path: targetPath, followSymlinks: false as const });
		}
		for (const [key, resolved] of resolvedTargets) {
			if (matchedRaw.has(key)) continue;
			const targetPath = toLogical(resolved.target);
			if (coverage) cover(targetPath, false);
			pending.push({ path: targetPath, role: "input" as const, followSymlinks: false as const });
		}
	}
	const hostPaths = new Map<string, ObservedHostPathRequest>();
	const afterWriteMetadataTargets = new Map<string, Extract<DynamicDependency, { kind: "metadata" }>>();
	type SandboxMetaOutcome = { readonly dependency: Extract<DynamicDependency, { kind: "metadata" }>; readonly input: DynamicDependency | undefined; readonly inputHost: boolean; readonly afterWrite?: boolean };
	type SandboxLeafOutcome = { readonly isWorkspace: true; readonly wsDep: DynamicDependency | undefined } | { readonly isWorkspace: false; readonly physical: string };
	await runObservedPathWave<SandboxMetaOutcome, SandboxLeafOutcome>(pending, {
		deniedPaths: session.deniedPaths,
		contentAddressedView: hasContentAddressed ? hostReads : undefined,
		includeStableDevices: (item) => item.role !== "metadata",
		taints, recordIncomplete,
		addDep: (dep, host) => (host ? addHost(dep) : add(dep)),
		onWalked: coverage ? (item, walked) => cover(walked.path, "listed" in item && !!item.listed) : undefined,
		walkItem: async (item) => {
			const absent = item.role !== "metadata" && item.lookupFailure === "ENOENT";
			const follow = item.role === "metadata" ? item.followSymlinks : item.followSymlinks !== false;
			const parents = item.path.split("/").includes("..");
			const walked: ObservedWalkResult | undefined =
				item.role === "metadata" && !parents && !coverage
					? { path: path.posix.normalize(item.path), links: [], stack: [], hops: 0, hostComplete: true }
					: await walk([item.path, follow, absent]);
			const normalized = !walked?.blocked && parents ? await walk([path.posix.normalize(item.path), follow]) : walked;
			if (!walked || (walked.blocked && (item.role === "metadata" || item.lookupFailure !== "ENOTDIR")) || (normalized?.blocked && !walked.blocked) || walked.path !== normalized?.path)
				return {};
			return { walked };
		},
		resolveTarget: (item, walked) => {
			const observedPath = item.role === "metadata" ? path.resolve(item.path) : walked.path;
			const physical = pathContains(session.sourceRoot, observedPath) && !(session.gitDirectory && pathContains(session.gitDirectory, observedPath))
				? (session.projection.toPhysical(observedPath) ?? observedPath)
				: observedPath;
			return { observedPath, physical, isWorkspace: session.projection.isWorkspacePhysical(physical) };
		},
		shouldSkip: (item, physical) => own.has(physical) && item.role !== "metadata",
		captureMetadata: async (item, _, physical) => {
			const { role, path: _path, afterWrite, atimeNs, nonAtimeDigest, relatimeArmed, ...metadata } = item;
			const dependency = { ...metadata, kind: role, path: session.projection.isWorkspacePhysical(physical) ? session.projection.toLogical(physical) : slash(physical) };
			const started = await atStart(dependency);
			let input = started.dep;
			if (input?.kind === "metadata" && input.digest === dependency.digest && atimeNs !== undefined && nonAtimeDigest !== undefined && selfAccess(input.path)) {
				const depPhysical = session.projection.toPhysical(input.path);
				const rel = depPhysical && relativeFilesystemPath(beforeView.root, depPhysical);
				if (depPhysical && rel !== undefined && !hasExcludedSegment(rel, session.workspace.observationExcludes)) {
					const relEntry = relatimeArmed ? undefined : await beforeView.entry(rel, { listed: false });
					input = stripWorkspaceAtime(input, relEntry, rel, atimeNs, nonAtimeDigest, relatimeArmed);
				} else {
					input = await stripExternalAtime(input, atimeNs, nonAtimeDigest, relatimeArmed);
				}
			}
			return { status: "metadata", value: { dependency, input, inputHost: started.host, afterWrite } };
		},
		captureLeaf: async (item, walked, physical, isWorkspace) => {
			const executable = item.role === "executable" && !walked.blocked ? physical : undefined;
			if (isWorkspace) {
				const wsDep = await workspaceDependency(physical, session.projection.toLogical(physical), item.role, !!item.listed, item.lookupFailure === "ENOENT");
				return { status: "leaf", value: { isWorkspace: true, wsDep }, executable };
			}
			return { status: "leaf", value: { isWorkspace: false, physical }, executable };
		},
		applyMetadata: ({ dependency, input, inputHost, afterWrite }) => {
			const identity = dynamicDependencyIdentity(dependency);
			if (afterWrite && input?.kind === "metadata") {
				if (!dependencies.has(identity)) {
					dependencies.set(identity, undefined);
					afterWriteMetadataTargets.set(identity, dependency);
				}
			} else (inputHost ? addHost : add)(input);
		},
		applyLeaf: (item, walked, value) => {
			if (value.isWorkspace) return add(value.wsDep);
			const { physical } = value;
			if (walked.leafSymlink) {
				if (walked.hostComplete) (walked.leafSymlinkHost ? addHost : add)(walked.leafSymlink);
				else add(undefined, `mutable:link:${physical}`);
				return;
			}
			const listed = !!item.listed;
			if (!listed && containsAnyFilesystemPath(volatilePaths, physical)) {
				let isHostRegularFile = false;
				try { isHostRegularFile = lstatSync(physical, { bigint: true }).isFile(); } catch { isHostRegularFile = false; }
				if (!isHostRegularFile) return;
			}
			const key = `${item.role}\0${physical}`;
			const previous = hostPaths.get(key);
			hostPaths.set(key, {
				physical, role: item.role,
				listed: listed || !!previous?.listed,
				absent: item.lookupFailure === "ENOENT" && previous?.absent !== false,
				safe: previous?.safe !== false && walked.hostComplete,
			});
		},
	});
	// Capture independent external inputs concurrently, preserving trace order.
	await resolveSessionHostInputs(hostFacts, [...hostPaths.values()], {
		session, objectCache, privateBefore, captureSince,
		allowLocalHostRecapture: continuity.allowLocalHostRecapture,
		isPrivateShadowed, taints, add, addHost,
	});
	const effectDeps = await mapFilesystem(effects.effects, async (effect) => {
		const physical = session.projection.toPhysical(effect.logicalPath);
		if (!physical) return { logicalPath: effect.logicalPath, unmapped: true as const };
		return {
			logicalPath: effect.logicalPath,
			dep: await workspaceDependency(physical, effect.logicalPath, "input"),
		};
	});
	for (const item of effectDeps) {
		if ("unmapped" in item) add(undefined, `effect_unmapped:${item.logicalPath}`);
		else add(item.dep);
	}
	for (const [target, dependency] of external.before) {
		if (external.hostBefore.has(target)) addHost(dependency, `external_write:${target}`);
		else add(dependency, `external_write:${target}`);
	}
	const rebased = (
		await mapFilesystem(
			[...new Set(runs.flatMap((run) => run.dependencies))],
			async (dep) => {
				const inherited = childOrigins?.get(dynamicDependencyIdentity(dep));
				const result = await atStart(dep);
				if (result.dep) noteOrigin(result.dep, inherited ? `replayed:${inherited}` : "replayed");
				return result;
			},
		)
	).flatMap((entry) => (entry.dep ? [entry as { readonly dep: DynamicDependency; readonly host: boolean }] : (add(undefined, "start_state_unavailable"), [])));
	const rebasedIdentities = new Set(rebased.map((entry) => dynamicDependencyIdentity(entry.dep)));
	const accepted = acceptedReplayTaints();
	const acceptsClockAndConfinement =
		accepted.includes("clock") && accepted.includes("confinement_observation");
	for (const [identity, meta] of afterWriteMetadataTargets) {
		if (dependencies.get(identity) || rebasedIdentities.has(identity)) continue;
		const target = meta.path;
		const targetPhysical = session.projection.toPhysical(target);
		const selfWritten = Boolean(targetPhysical && (created.has(targetPhysical) || parentWrites.has(targetPhysical)));
		const externalParentWritten = Boolean(
			(!pathContains(session.sourceRoot, target) ||
				Boolean(session.gitDirectory && pathContains(session.gitDirectory, target))) &&
				externalParentWrites.has(target),
		);
		if (
			acceptsClockAndConfinement &&
			(changed.has(target) ||
				changedParents.has(target) ||
				selfWritten ||
				externalParentWritten ||
				external.before.get(target) !== undefined)
		) {
			if (!changed.has(target) && (changedParents.has(target) || selfWritten)) {
				const bound = await bindParentMetadataPrestate(meta, false);
				if (bound && bound !== "private_preimage") {
					add(bound);
					taints.add("clock");
					taints.add("confinement_observation");
				} else add(undefined, `metadata_after_write:${identity}`);
			} else if (externalParentWritten && external.before.get(target) === undefined) {
				const bound = await bindParentMetadataPrestate(meta, true);
				if (bound && bound !== "private_preimage") {
					addHost(bound);
					taints.add("clock");
					taints.add("confinement_observation");
				} else add(undefined, `mutable:${bound === "private_preimage" ? "private_preimage" : "external_parent"}:${target}`);
			} else {
				// Self-written outputs have their prestate bound by effects/external.before;
				// stat() after write only observes clock timestamps and sandbox device/inode identity.
				taints.add("clock");
				taints.add("confinement_observation");
			}
		} else add(undefined, `metadata_after_write:${identity}`);
	}
	let sourceComplete = complete && incompleteReasons.size === 0;
	complete &&= runs.every((run) => run.complete);
	for (const entry of rebased) {
		if (entry.host) addHost(entry.dep);
		else add(entry.dep);
	}
	await hostReads.verify();
	const hostDeps = [...hostBacked]
		.map((id) => dependencies.get(id))
		.filter((dep): dep is DynamicDependency => dep !== undefined);
	if (hostDeps.length) {
		if (!continuity.allowLocalHostRecapture) await backfillSessionHostChains(hostFacts.capturedChains, hostDeps, objectCache, captureSince);
		const hostProofView = session.hostProof.at(captureSince);
		if (!hostProofView.seal(hostDeps, (target) => target, undefined, hostFacts.capturedChains, false)()) {
			taints.add("mutable_input");
			add(undefined, `mutable:host_discontinuity:${hostProofView.reason || "observer_discontinuity"}`);
			sourceComplete = false;
		}
	}
	if (continuity.sessionSeal) {
		const retryableCoverage = Boolean(session.workspace.processCoverage?.plan());
		for (const reason of COVERAGE_INCOMPLETE_REASONS) {
			if (incompleteReasons.has(reason)) {
				forwardRootEvidenceReason(session, reason, retryableCoverage);
			}
		}
	}
	const finalDependencies = Object.freeze([...dependencies.values()].flatMap((value) => value ?? []));
	return {
		complete: complete && incompleteReasons.size === 0,
		sourceComplete,
		dependencies: finalDependencies,
		taints: Object.freeze([...taints]),
		incompleteReasons: [...incompleteReasons],
		dependencyOrigins: dependencyOrigins.size ? dependencyOrigins : undefined,
	};
}
/** What the brokered run a traced launcher `pid` started wrote, with its own descendants; a run never answers for itself or its ancestors. */
function brokeredWrites(session: ActiveSession, pid: number, self?: SessionWriter) {
	const writers = (session.writersByPid.get(pid) ?? []).filter(
		(writer) => writer !== self && (!self || writer.order > self.order),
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
const sessionWriters = (session: ActiveSession) => session.ownWriters;
function evidenceSources(records: readonly SessionWriter[]): SessionWriter[] {
	const included = new Set<SessionWriter>();
	for (const record of records) {
		if (record.evidence) {
			for (const descendant of record.descendants ?? []) included.add(descendant);
		} else if (record.observation) {
			const tracedPids = new Set(record.pids ?? []);
			for (const descendant of record.descendants ?? []) {
				if (
					!descendant.evidence &&
					!descendant.replayed &&
					descendant.pid !== undefined &&
					tracedPids.has(descendant.pid) &&
					(!descendant.channel || descendant.channel === record.channel)
				) {
					included.add(descendant);
				}
			}
		}
	}
	return [...new Set(records)].filter((record) => !included.has(record));
}
function workspaceWriterRecords(workspace: SandboxWorkspaceContext) {
	const writers = workspaceWriters.get(workspace.transactions) ?? new Set<SessionWriter>();
	workspaceWriters.set(workspace.transactions, writers);
	return writers;
}
type WorkspaceWriteInquiry = {
	readonly exclude: readonly string[];
	readonly from: number;
	readonly until: number;
	readonly resolveWorkspaceWrites: (
		writes: readonly (WorkspaceWriteRecord & { readonly at: number })[],
	) => boolean;
	readonly owner?: string;
	readonly processes?: ReadonlySet<number>;
};
function completedClosedPids(
	writers: Iterable<SessionWriter>,
	fromBound: number,
): Map<string, SessionWriter[]> {
	const completed = new Map<string, SessionWriter[]>();
	for (const writer of writers)
		if (writer.endedAt !== undefined && writer.endedAt < fromBound)
			for (const pid of writer.closedPids ?? []) {
				const key = `${writer.owner}:${pid}`;
				const records = completed.get(key) ?? [];
				records.push(writer);
				completed.set(key, records);
			}
	return completed;
}
function isCompletedClosedWrite(
	completed: ReadonlyMap<string, readonly SessionWriter[]>,
	owner: string,
	write: TracedWrite,
): boolean {
	if (write.pid === undefined) return false;
	const records = completed.get(`${owner}:${write.pid}`);
	if (!records) return false;
	const writeEnd = Math.max(write.at, write.endAt ?? write.at);
	return records.some((record) => write.at >= record.startedAt - 1 && writeEnd <= record.endedAt! + 1);
}
/** The workspace owner can inspect caller-owned native traces even while that caller is blocked. */
export async function observeWorkspaceWrites(
	workspace: SandboxWorkspaceContext,
	input: WorkspaceWriteInquiry,
): Promise<boolean> {
	const writers = workspaceWriterRecords(workspace);
	// Both Date.now() and epoch+hrtime trace timestamps are floored to 1 ms quantization against wall time.
	const fromBound = input.from - 1;
	const untilBound = input.until + 1;
	const operand = workspaceOperand([workspace.sandboxRoot, workspace.sourceRoot]);
	const toWorkspaceRelative = (raw: string) => operand(raw.length > 1 && raw.endsWith("/") ? raw.slice(0, -1) : raw);
	const completed = completedClosedPids(writers, fromBound);
	const workspaceWrites: (WorkspaceWriteRecord & { readonly at: number })[] = [];
	for (const other of writers) {
		if (
			!other.trace ||
			input.exclude.includes(other.id) ||
			other.startedAt > untilBound ||
			(other.endedAt ?? Infinity) < fromBound
		)
			continue;
		const { writes: tail, unsafe } = await readWriterTrace(other);
		// Shared parent traces retain the child's original opens after its complete tree has exited.
		if ((other.endedAt ?? Infinity) < fromBound) continue;
		if (unsafe) return true;
		for (const write of tail) {
			if (other.owner === input.owner && input.processes?.has(write.pid!)) continue;
			if (isCompletedClosedWrite(completed, other.owner, write)) continue;
			const writeEnd = Math.max(write.at, write.endAt ?? write.at);
			// Non-open write intervals [at, endAt] intersect [from, until]; open handles stay live past `at`.
			if (!write.opened && writeEnd < fromBound) continue;
			if (write.at > untilBound) continue;
			if (!write.paths) return true;
			const operands: { readonly path: string; readonly followFinal: boolean }[] = [];
			let sawExternal = false;
			for (let slot = 0; slot < write.paths.length; slot++) {
				const rawTarget = write.paths[slot];
				if (!rawTarget) continue;
				const rawRel = toWorkspaceRelative(rawTarget);
				if (rawRel === undefined) {
					sawExternal = true;
					continue;
				}
				operands.push({ path: rawRel, followFinal: write.followFinal?.[slot] ?? true });
			}
			if (!operands.length) continue;
			workspaceWrites.push({
				at: write.at,
				operands,
				...(write.naming ? { naming: write.naming } : {}),
				...(write.naming && sawExternal ? { externalPeer: true as const } : {}),
			});
		}
	}
	return input.resolveWorkspaceWrites(workspaceWrites);
}
function writerOwnership(
	session: ActiveSession,
	writers: readonly SessionWriter[],
): WorkspaceTransactionOwnership | undefined {
	if (writers.some((writer) => !writer.written || !writer.observed || writer.endedAt === undefined)) return;
	const observed = new Map<string, WorkspaceObservedAccess>();
	const writesMap = new Map<string, WorkspaceWriteRecord>();
	const startedAt = Math.min(...writers.map((writer) => writer.startedAt));
	for (const writer of writers) {
		for (const [name, access] of writer.observed!) mergeObservedAccess(observed, name, access);
		const writerOps =
			writer.workspaceWrites ??
			writer.written!.map((p): WorkspaceWriteRecord => ({ operands: [{ path: p, followFinal: true }] }));
		for (const op of writerOps) {
			const key = workspaceWriteRecordKey(op);
			if (!writesMap.has(key)) writesMap.set(key, op);
		}
	}
	const writerIds = writers.map((writer) => writer.id);
	const excludeSet = new Set(writerIds);
	return {
		writes: [...writesMap.values()],
		observed,
		endedAt: Math.max(0, ...writers.map((writer) => writer.endedAt!)),
		hasForeignWriters: (from, until) => {
			const fromBound = from - 1;
			const untilBound = until + 1;
			for (const other of workspaceWriterRecords(session.workspace)) {
				if (excludeSet.has(other.id)) continue;
				if (other.endedAt === undefined || (other.endedAt >= fromBound && other.startedAt <= untilBound))
					return true;
			}
			return false;
		},
		interfered: (check) => {
			const pathDeadlines = check.pathDeadlines ?? new Map<string, number>();
			const directoryDeadlines = check.directoryDeadlines;
			let until = -Infinity;
			for (const deadline of pathDeadlines.values()) if (deadline > until) until = deadline;
			if (directoryDeadlines) {
				for (const deadline of directoryDeadlines.values()) if (deadline > until) until = deadline;
			}
			if (until === -Infinity) return Promise.resolve(false);
			if (!check.resolveWorkspaceWrites) return Promise.resolve(true);
			return observeWorkspaceWrites(session.workspace, {
				exclude: writerIds,
				owner: session.token,
				processes: new Set(writers.flatMap((writer) => writer.pids ?? [])),
				from: Math.min(startedAt, check.from),
				until,
				resolveWorkspaceWrites: check.resolveWorkspaceWrites,
			});
		},
	};
}
function classifyObservationIncomplete(observation: ExecutionObservation) {
	const structural = observation.incompleteReasons.filter((reason) => !OUTPUT_CAPTURE_INCOMPLETE_REASONS.has(reason));
	return { structural, outputOnly: observation.incompleteReasons.length > 0 && structural.length === 0 };
}
function recordExecutionComputation(
	session: ActiveSession,
	startedAt: number,
	preparation: TimelineInterval | undefined,
	pids: readonly number[] | undefined,
	pid: number | undefined,
	observedAt = performance.now(),
): TimelineInterval {
	const computation = TimelineInterval.current(startedAt, observedAt, [
		...(preparation ? [ownedDependency(preparation)] : []),
		...(session.preparation ? [session.preparation] : []),
		...session.task.computations.filter((input) => {
			const inputPid = processDependencyPIDs.get(input);
			return inputPid !== undefined && pids?.includes(inputPid);
		}),
	]);
	TimelineInterval.group(computation, session);
	recordProcessDependency(session.task, ownedDependency(computation), pid);
	return computation;
}
function replayableInput(
	producer: ProcessProducerProof,
	prototype: ExecPrototype,
	{ complete, dependencies, taints }: DynamicDependencyCertificate,
	observation: ExecutionObservation,
	observedProcessMs: number,
	exit: ExitOutcome,
): ProcessCertificateInput | undefined {
	const input: ProcessCertificateInput = {
		producer, prototype, dependencyCertificate: { complete, dependencies, taints },
		result: {
			replayProfile: "buffered_noninteractive", streamMetadataObserved: observation.streamMetadataObserved,
			...(observation.outputStatusFlags ? { outputStatusFlags: observation.outputStatusFlags } : {}),
			observedProcessMs, journal: [], exit,
		},
	};
	return certificateReplayable(input, acceptedReplayTaints()) ? input : undefined;
}
function captureSessionInterval(session: ActiveSession): Promise<WorkspaceTransactionDelta> {
	return (session.sealing.capture ??= Promise.resolve(session.sealing.transaction)
		.then((capture) =>
			capture
				? capture.finish(async () => writerOwnership(session, sessionWriters(session)))
				: { complete: false as const, reason: "not_run" },
		)
		.catch((error) => ({
			complete: false,
			reason: errorMessage(error),
		})));
}
const privateBackingPath = (session: ActiveSession, target: string) => {
	const live = resolvePrivateOverlay(session.mounts, target);
	return live ? path.join(live.overlay.upperDir, live.relative) : path.join(session.privateUpper, target);
};
function privateRegularFileDependency(
	before: PrivateView | undefined,
	target: string,
): DynamicDependency | undefined {
	const entry = privateEntry(before, target);
	const previous =
		entry?.captured.info.isFile() && entry.captured.info.nlink === 1n ? privateFile(before, target) : undefined;
	return previous
		? {
				kind: "file",
				path: slash(target),
				role: "input",
				contentDigest: `sha256:${previous.hash}`,
				metadataDigest: filesystemMetadataDigest(previous.stat),
			}
		: undefined;
}
/** Retained private-overlay preimages prove earlier writes, with traced interference excluded. */
async function privateInputImages(
	session: ActiveSession,
	needed: ReadonlySet<string>,
	before?: PrivateView,
) {
	const predecessors = new Set<string>();
	const images = new Map<string, DynamicDependency[] | undefined>();
	const slice = createEventLoopSlice();
	for (const target of needed) {
		const yieldPromise = slice();
		if (yieldPromise) await yieldPromise;
		let present = Boolean(privateEntry(before, target)?.captured.info.isFile());
		if (!present) {
			try {
				present = lstatSync(privateBackingPath(session, target)).isFile();
			} catch (error) {
				if (!missing(error)) throw error;
			}
		}
		if (present) {
			const dep = privateRegularFileDependency(before, target);
			if (dep) predecessors.add(dep.path);
			images.set(target, dep ? [dep] : undefined);
		}
	}
	if (predecessors.size && (await privateInterference(session, predecessors, before!.startedAt)))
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
	prestate?: PrivateView,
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
			hostBefore: new Set<string>(),
			proof: { kind: "complete" as const },
		};
	}
	const after = await capturePrivateState(session, targets);
	const { snapshot } = after.versions;
	// Project only owned names. The original private layers remain authoritative through disposal.
	const entries = new Map<string, WorkspaceStructureEntry>();
	const root = snapshot.entries.get("");
	if (root) entries.set("", root);
	const afterEntries = new Map(entries);
	const deltas: WorkspaceRegularDelta[] = [];
	const before = new Map<string, DynamicDependency | undefined>();
	const hostBefore = new Set<string>();
	for (const target of targets) {
		const relative = target.slice(1);
		const { captured: afterSource, relative: sourceRel } = privateSource(after, target);
		if (!afterSource || !afterSource.snapshot.complete) {
			before.set(target, undefined);
			continue;
		}
		if (prestate) {
			const preSource = privateSource(prestate, target);
			if (preSource.captured && !preSource.captured.snapshot.complete) {
				before.set(target, undefined);
				continue;
			}
		}
		const rawOwn = afterSource.entries.get(sourceRel);
		const ownWhiteout = isOverlayWhiteout(rawOwn);
		const own = ownWhiteout ? undefined : rawOwn;
		const targetDeleted = !own && privateDeleted(after, target);
		const prior = privateEntry(prestate, target);
		const initial =
			prior?.captured ??
			(privateDeleted(prestate, target)
				? undefined
				: await captureFilesystemEntry(target, "directory").catch(ignoreMissing));
		if (
			!prior &&
			own?.entry.kind === "directory" &&
			initial?.info.isDirectory() &&
			own.captured.info.mode === initial.info.mode &&
			own.captured.info.uid === initial.info.uid &&
			own.captured.info.gid === initial.info.gid
		)
			continue;
		before.set(target, undefined);
		if (
			(!prior && initial && Number(initial.info.ctimeMs) > since) ||
			[own?.captured, initial].some((entry) => entry && !entry.info.isFile() && !entry.info.isDirectory())
		)
			continue;
		const beforeEntry = prior?.entry ?? (initial && captureWorkspaceStructureEntry(initial));
		// An absent upper entry alone cannot prove a deletion of an existing lower object.
		if (!own && !targetDeleted && beforeEntry) {
			if (!prior) continue;
			const hostLowerExists =
				!privateDeleted(prestate, target) &&
				(await lstat(target).then(
					() => true,
					(error) => (missing(error) ? false : true),
				));
			if (hostLowerExists) continue;
		}
		const beforeTakenAtMs = Date.now();
		const hostBeforeFile =
			!privateFile(prestate, target) && !prior && initial?.info.isFile()
				? await captureFileContent(
						target,
						speculativeConfig().processReuse.maxCaptureBytes,
						session.workspace.contents,
						{ stat: initial.info },
					)
				: undefined;
		const privateBeforeFile = privateFile(prestate, target);
		const beforeFile = privateBeforeFile ?? hostBeforeFile;
		const afterFile = own ? afterSource.files.get(sourceRel) : undefined;
		if ((initial?.info.isFile() && !beforeFile) || (own?.captured.info.isFile() && !afterFile)) continue;
		before.set(
			target,
			privateBeforeFile
				? privateRegularFileDependency(prestate, target)
				: snapshotDependency(
						target,
						beforeEntry?.kind === "file" ? { ...beforeEntry, digest: `sha256:${beforeFile!.hash}` } : beforeEntry,
						undefined,
					),
		);
		if (!prior && !privateDeleted(prestate, target)) hostBefore.add(target);
		if (
			(!own && !targetDeleted && !beforeEntry) ||
			(own?.entry.kind === "directory" && beforeEntry?.kind === "directory") ||
			(afterFile &&
				beforeFile &&
				afterFile.hash === beforeFile.hash &&
				own!.captured.info.mode === initial!.info.mode &&
				own!.captured.info.nlink === 1n && initial!.info.nlink === 1n &&
				own!.captured.info.mtimeNs === initial!.info.mtimeNs)
		)
			continue;
		if (own) afterEntries.set(relative, own.entry);
		if (beforeEntry) entries.set(relative, beforeEntry);
		const beforeIdentity =
			hostBeforeFile && settledFilesystemStat(hostBeforeFile.stat, beforeTakenAtMs, target)
				? fileIdentity(hostBeforeFile.stat)
				: undefined;
		if (own?.entry.kind === "file" || beforeEntry?.kind === "file")
			deltas.push({
				relativePath: relative,
				before: beforeFile?.content,
				beforeMode: beforeEntry?.kind === "file" ? beforeEntry.mode : undefined,
				...(beforeIdentity ? { beforeIdentity } : {}),
				after: afterFile?.content,
				afterMode: own?.entry.kind === "file" ? own.entry.mode : undefined,
			});
	}
	// Only the writer's names participate. A missing alias makes this projected snapshot incomplete.
	const layers = [after.versions, ...after.overlayVersions.values()];
	const { filesystem, processReuse } = speculativeConfig();
	const complete = layers.every((v) => v.snapshot.complete) &&
		layers.reduce((n, v) => n + v.entries.size - 1, 0) <= filesystem.maxTreeEntries &&
		layers.reduce((n, v) => n + (v.capturedBytes ?? 0), 0) <= processReuse.privateTreeBytes;
	const diff = diffWorkspaceStructures(
		workspaceStructureSnapshot("/", entries, complete),
		workspaceStructureSnapshot("/", afterEntries, complete),
		deltas,
		new ExecutionPathProjection({ sourceRoot: "/", workspaceRoot: "/" }),
	);
	const projected = diff.complete ? sandboxWorkspaceChanges("/", diff) : [];
	const hostRoot = hostRootResolver(projected.flatMap((change) =>
		change.kind === "directory" && !change.after ? [change.target] : [],
	));
	const changes = await Promise.all(
		projected.map(async (change): Promise<SandboxWorkspaceChange> => {
			const authorizedMountRoot = session.gitDirectory && pathContains(session.gitDirectory, change.target)
				&& change.target !== session.gitDirectory ? session.gitDirectory : undefined;
			const root = authorizedMountRoot ?? (await hostRoot(change.target));
			const address = {
				root,
				resource: slash(path.relative(root, change.target)),
				...(authorizedMountRoot ? { authorizedMountRoot } : {}),
			};
			return change.kind === "directory" && change.after
				? { ...change, ...address, operation: "mkdir" }
				: { ...change, ...address };
		}),
	);

	if (
		prestate &&
		before.size &&
		(await privateInterference(session, new Set(before.keys()), prestate.startedAt, owned))
	)
		for (const target of before.keys()) before.set(target, undefined);
	const unproven = [...before].find(([, dependency]) => !dependency);
	const proof = !diff.complete
		? { kind: "incomplete" as const, reason: `external_effects:${diff.reason ?? "incomplete"}` }
		: unproven
			? { kind: "incomplete" as const, reason: `external_write:${unproven[0]}` }
			: { kind: "complete" as const };
	return { changes, before, hostBefore, proof };
}
/** Reuse `writesWithin`'s open-handle and finite-interval semantics with exited-tree exclusion via `closedPids`. */
async function privateInterference(
	session: ActiveSession,
	paths: ReadonlySet<string>,
	since: number,
	owned: readonly SessionWriter[] = [],
) {
	const targets = new Set<string>();
	// Both Date.now() and epoch+hrtime trace timestamps are floored to 1 ms quantization against wall time.
	const fromBound = since - 1;
	const untilBound = Date.now() + 1;
	const processes = new Set(owned.flatMap((writer) => writer.pids ?? []));
	for (const target of paths)
		for (let name = target; ; name = path.dirname(name)) {
			targets.add(name);
			targets.add(path.join(session.privateUpper, name));
			const liveOverlay = resolvePrivateOverlay(session.mounts, name);
			if (liveOverlay)
				targets.add(path.join(liveOverlay.overlay.upperDir, liveOverlay.relative));
			if (name === "/") break;
		}
	const writers = sessionWriters(session);
	const completed = completedClosedPids(writers, fromBound);
	for (const writer of writers)
		if (writer.trace && !owned.includes(writer) && (writer.endedAt ?? Infinity) >= fromBound) {
			const tail = await readWriterTrace(writer);
			// Shared parent traces retain an exited child's opens after its complete tree has exited.
			if ((writer.endedAt ?? Infinity) < fromBound) continue;
			if (
				tail.unsafe ||
				writesWithin(
					tail.writes.filter(
						(write) => !processes.has(write.pid!) && !isCompletedClosedWrite(completed, writer.owner, write),
					),
					targets,
					fromBound,
					untilBound,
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
				provider: "kernel_mount_ns",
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
		readonly onProcessTiming?: (event: "started" | "exited", timestampMs: number) => void;
		readonly onAbort?: () => void;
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
			previous?.fd === fd && previous.data.byteLength + value.byteLength <= speculativeConfig().filesystem.chunkBytes;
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
	const destroyStreams = () => {
		for (const stream of child.stdio) {
			if (stream && typeof (stream as { destroy?: () => void }).destroy === "function")
				(stream as { destroy: () => void }).destroy();
		}
	};
	const terminate = () => {
		if (terminated) return;
		terminated = true;
		options.onAbort?.();
		const pid = child.pid;
		if (!pid) return;
		killProcessTree(pid);
		if (child.exitCode !== null || child.signalCode !== null) destroyStreams();
	};
	child.once("exit", () => {
		if (terminated) destroyStreams();
	});
	options.signal?.addEventListener("abort", terminate, { once: true });
	let timedOut = false;
	options.onProcessTiming?.("started", performance.now());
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
		clearTimeout(timeout);
		options.onProcessTiming?.("exited", performance.now());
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
	const launch = processLaunchOptions(context, endpoints);
	const canRunInPlace =
		context.descriptorTypes[0] === "pipe" ||
		context.descriptorTypes[0] === "socket" ||
		context.descriptorTypes[1] === "regular" ||
		context.descriptorTypes[2] === "regular";
	if (!launch) return canRunInPlace ? { domainContext: context } : "output_endpoint_mismatch";
	const routed = routedProcessIdentity(expectedContext, launch, scheduling);
	if (context.launchKey !== routed.launchKey)
		return canRunInPlace ? { domainContext: context } : "launch_key_mismatch";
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
function actorReplayProducer(producer: ProcessProducerProof, deniedPaths: readonly string[]) {
	if (
		producer.observer.provider !== "execution_domain" ||
		producer.observer.fingerprint !== OBSERVER_FINGERPRINT
	)
		return false;
	const confinement = producer.execution.authority === "actor" ? undefined : producer.execution.confinement;
	return (
		!confinement ||
		(confinement.provider === "kernel_mount_ns" &&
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
	dependencyOrigins?: ReadonlyMap<string, string>,
	collectProofs = false,
): Promise<
	ResourceValidation & {
		readonly proofs?: ReadonlyMap<string, ValidatedPathProof>;
		readonly staleDependency?: DynamicDependency;
	}
> {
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
		{
			maxFileBytes: speculativeConfig().filesystem.maxLogicalBytes,
			readView,
			signal,
			failFast: true,
			collectProofs,
		},
	);
	const metrics = {
		bytesRead: validation.bytesRead,
		filesRead: validation.filesRead,
		mode: "exact" as const,
	};
	if (validation.status === "valid")
		return { status: "valid", metrics, ...(validation.proofs ? { proofs: validation.proofs } : {}) };
	if (validation.status === "stale") {
		const primary = validation.staleDependency
			? describeStaleDependency(
					validation.staleDependency,
					validation.staleObserved,
					validation.staleStage,
					dependencyOrigins?.get(dynamicDependencyIdentity(validation.staleDependency)),
				)
			: undefined;
		const extras = validation.staleDependency
			? validation.changed.filter((p) => p !== validation.staleDependency!.path)
			: validation.changed;
		return {
			status: "stale",
			cause: {
				stage: "freshness",
				code: "process_dependency_changed",
				detail: [primary, ...extras].filter(Boolean).join(","),
			},
			metrics,
			...(validation.staleDependency ? { staleDependency: validation.staleDependency } : {}),
		};
	}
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

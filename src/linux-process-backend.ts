import { AsyncLocalStorage } from "node:async_hooks";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { on, once } from "node:events";
import type { BigIntStats } from "node:fs";
import { lstatSync, readdirSync, readFileSync, readlinkSync, realpathSync, statSync } from "node:fs";
import {
	appendFile,
	chmod,
	copyFile,
	lstat,
	mkdir,
	mkdtemp,
	open,
	readdir,
	readlink,
	rename,
	rm,
	stat,
	unlink,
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
	FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS,
	FILESYSTEM_OBSERVATION_FIELDS,
	type FilesystemObservationEvidence,
	type FilesystemObservationField,
	fileIdentity,
	filesystemMetadataDigest,
	mountTopologyChanged,
	filesystemObservationDigest,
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
	createSymlinkPrefixCollector,
	directoryState,
	hostRoot,
	imageInterpreter,
	loadOutputEvents,
	mergeDynamicDependency,
	privateBranch,
	privateReplay,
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
import type { Sha256Digest } from "./primitives.ts";
import {
	BoundedRecencyMap,
	containsAnyFilesystemPath,
	estimateStructuredBytes,
	releaseOnce,
	ignoreMissing,
	digestObject,
	errorMessage,
	isMissing as missing,
	isNormalizedAbsolutePosix,
	containsFilesystemPath as pathContains,
	relativeFilesystemPath,
	sha256Digest,
	slash,
	speculativeTempDir,
	hasForegroundWork,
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
	captureSymlinkDependency,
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
	ProcessResultRecord,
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
import { LeaseScope, PendingTasks, RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import { cause, zeroValidationMetrics, type ResourceValidation } from "./settlement.ts";
import type { ExecutionObservation, TracedWrite, TraceTail, WorkspaceWriteRecord } from "./execution-observer.ts";
import {
	executionRecords,
	findEphemeralSubtreeWrites,
	installedImageStart,
	mergeObservedResolution,
	observeExecution,
	traceTail,
	UTSNAME_BYTES,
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
	PosixPathCursor,
	projectFileMutation,
	removeOwnedTree,
	sandboxWorkspaceChanges,
	snapshotDependency,
	workspaceInputDigest,
	workspaceInputEntry,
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
	readonly writables: readonly string[];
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
	const tail = encodeStrings([spec.cwd, String(spec.writables.length), ...spec.writables]);
	const header = Buffer.allocUnsafe(4);
	header.writeUInt32LE(payload.length, 0);
	await writeFile(specPath, Buffer.concat([header, payload, tail]), { mode: 0o600 });
}

function escapeDeletedLogEntry(relativePath: string): string {
	return relativePath.replace(/[\\\n\r]/g, (char) => ({ "\n": "\\n", "\r": "\\r", "\\": "\\\\" })[char]!);
}

async function reconcileOverlayDir(
	srcDir: string,
	dstDir: string | undefined,
	relPrefix: string,
	deleted: string[],
): Promise<void> {
	const entries = await readdir(srcDir, { withFileTypes: true }).catch((error) => {
		if (missing(error)) return [];
		throw error;
	});
	if (!entries.length) return;
	if (dstDir) await mkdir(dstDir, { recursive: true });
	for (const entry of entries) {
		const src = path.join(srcDir, entry.name);
		const dst = dstDir ? path.join(dstDir, entry.name) : undefined;
		const rel = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
		if (entry.isCharacterDevice()) {
			const info = await lstat(src, { bigint: true }).catch(() => undefined);
			if (info?.isCharacterDevice() && info.rdev === 0n) {
				deleted.push(escapeDeletedLogEntry(rel));
				await unlink(src).catch(() => undefined);
				continue;
			}
		}
		if (entry.isDirectory()) {
			if (dst) {
				const info = await lstat(src, { bigint: true }).catch(() => undefined);
				await mkdir(dst, { recursive: true });
				if (info) await chmod(dst, Number(info.mode & 0o7777n)).catch(() => undefined);
			}
			await reconcileOverlayDir(src, dst, rel, deleted);
			if (dst) await rm(src, { recursive: true, force: true }).catch(() => undefined);
		} else if (dst) {
			await rm(dst, { force: true }).catch(() => undefined);
			try {
				await rename(src, dst);
			} catch (error) {
				if ((error as NodeJS.ErrnoException)?.code === "EXDEV") {
					await copyFile(src, dst);
					await unlink(src);
				} else {
					throw error;
				}
			}
		}
	}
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

async function reconcileNamespacePrivateWrites(
	processRoot: string,
	mounts: readonly SessionMountLayer[],
): Promise<void> {
	const upper = path.join(processRoot, "private", "writes", "upper");
	const deleted: string[] = [];
	const shallowFirst = mounts
		.filter((layer): layer is LivePrivateOverlay => layer.kind === "private")
		.sort((a, b) => a.mountPath.length - b.mountPath.length);
	for (const overlay of shallowFirst) {
		const rel = overlay.mountPath.replace(/^\/+/, "");
		await reconcileOverlayDir(overlay.upperDir, path.join(upper, rel), rel, deleted);
	}
	await reconcileOverlayDir(upper, undefined, "", deleted);
	if (deleted.length) {
		const logPath = path.join(processRoot, "private", "writes", "deleted.log");
		await appendFile(logPath, `${deleted.join("\n")}\n`, "utf8");
	}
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
	/** Continuity check against the already-sealed admission proof inside commit locks; returns a failure reason when broken. */
	readonly verifyContinuity?: () => string | undefined;
	readonly close: () => Promise<void>;
	/** Release retained session evidence after its ownership is no longer needed. */
	readonly dispose?: () => Promise<void>;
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
	trace: WriterTraceState;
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
	incompleteReason?: string;
	observation?: ExecutionObservation;
	ownershipReady?: Promise<void>;
}
function mergeObservedAccess(
	target: Map<string, WorkspaceObservedAccess>,
	name: string,
	update: WorkspaceObservedAccess,
): void {
	const prev = target.get(name);
	if (!prev) {
		target.set(name, update);
		return;
	}
	const followResolution = mergeObservedResolution(prev.followResolution, update.followResolution);
	const noFollowResolution = mergeObservedResolution(prev.noFollowResolution, update.noFollowResolution);
	target.set(name, {
		...(prev.followAt !== undefined || update.followAt !== undefined
			? { followAt: Math.max(prev.followAt ?? -Infinity, update.followAt ?? -Infinity) }
			: {}),
		...(prev.noFollowAt !== undefined || update.noFollowAt !== undefined
			? { noFollowAt: Math.max(prev.noFollowAt ?? -Infinity, update.noFollowAt ?? -Infinity) }
			: {}),
		...(prev.dirFollowAt !== undefined || update.dirFollowAt !== undefined
			? { dirFollowAt: Math.max(prev.dirFollowAt ?? -Infinity, update.dirFollowAt ?? -Infinity) }
			: {}),
		...(prev.dirNoFollowAt !== undefined || update.dirNoFollowAt !== undefined
			? { dirNoFollowAt: Math.max(prev.dirNoFollowAt ?? -Infinity, update.dirNoFollowAt ?? -Infinity) }
			: {}),
		...(followResolution ? { followResolution } : {}),
		...(noFollowResolution ? { noFollowResolution } : {}),
	});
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
	readonly trace: TraceTail;
	readonly endpoints: readonly [string, string];
	readonly scheduling: ProcessSchedulingContext;
	readonly resume: () => void;
	readonly exit: Promise<number>;
}
interface LiveAdoptabilityResult {
	readonly reason: string;
	readonly transient?: boolean;
	readonly waitOnly?: boolean;
}
type CommittedReplayedMeta = {
	readonly dep: Extract<DynamicDependency, { kind: "metadata" }>;
	readonly pid?: number;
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
	session: Pick<ActiveSession, "kernelMountNs">,
	logicalPath: string,
): boolean {
	const matched = resolveSessionMount(session.kernelMountNs.mounts, logicalPath);
	if (!matched || matched.kind !== "private") return false;
	if (session.kernelMountNs.reconciled) return true;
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
			readonly result: ResourceValidation;
	  }
	| { readonly kind: "disposed" };
type ActiveSession = Awaited<ReturnType<LinuxProcessReuseBackend["allocateSession"]>>["session"];
type CapturedOverlayVersions = Awaited<ReturnType<WorkspaceStructureCapture["captureVersions"]>>;
type PrivatePrestate = Awaited<ReturnType<typeof privateBranch>> & {
	readonly startedAt: number;
	readonly mounts?: readonly SessionMountLayer[];
	versions?: CapturedOverlayVersions;
	overlayVersions?: Map<LivePrivateOverlay, CapturedOverlayVersions>;
};
const isOverlayWhiteout = (entry: { readonly captured: { readonly info: BigIntStats } } | undefined) =>
	Boolean(entry?.captured.info.isCharacterDevice() && entry.captured.info.rdev === 0n);
const privatePrestateSource = (before: PrivatePrestate | undefined, target: string) => {
	const live = before?.overlayVersions ? resolvePrivateOverlay(before.mounts, target) : undefined;
	if (live) return { captured: before!.overlayVersions!.get(live.overlay), relative: live.relative };
	return { captured: before?.versions, relative: target.slice(1) };
};
const privateEntry = (before: PrivatePrestate | undefined, target: string) => {
	const { captured, relative } = privatePrestateSource(before, target);
	const entry = captured?.entries.get(relative);
	return isOverlayWhiteout(entry) ? undefined : entry;
};
const privateFile = (before: PrivatePrestate | undefined, target: string) => {
	const { captured, relative } = privatePrestateSource(before, target);
	return captured?.snapshot.complete ? captured.files.get(relative) : undefined;
};
const privateDeleted = (before: PrivatePrestate | undefined, target: string) => {
	const { captured, relative } = privatePrestateSource(before, target);
	return Boolean(isOverlayWhiteout(captured?.entries.get(relative)) || before?.deleted(target));
};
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
	private readonly observedExitByInput: BoundedRecencyMap<string, string>;
	private readonly unstableCommands: BoundedRecencyMap<string, true>;
	private readonly replayedCommandConsumers = new Map<string, Set<ActiveSession>>();
	private readonly counters: MutableLinuxProcessReuseMetrics = emptyWorldReuseMetrics();
	private readonly actorCounters: MutableLinuxProcessReuseMetrics = emptyWorldReuseMetrics();
	private readonly replayWorkspace: WorkspaceSandboxService;
	private disposal?: Promise<void>;
	private producers = 0;
	private readonly boostedSessions = new Set<object>();
	private readonly backgroundTurnWaiters = new Set<() => void>();
	private wakeBackgroundTurns(): void {
		for (const wake of [...this.backgroundTurnWaiters]) wake();
	}
	private async waitForBackgroundTurn(
		session: {
			readonly boostRefs: number;
			readonly activeHandoffWaiters: number;
			readonly draining: boolean;
		},
		signal?: AbortSignal,
	): Promise<void> {
		while (
			!signal?.aborted &&
			!session.draining &&
			!isForegroundPriority() &&
			session.boostRefs === 0 &&
			session.activeHandoffWaiters === 0 &&
			(this.boostedSessions.size > 0 || hasForegroundWork())
		) {
			const raceCtrl = new AbortController();
			const onSignalAbort = () => raceCtrl.abort(signal?.reason);
			signal?.addEventListener("abort", onSignalAbort, { once: true });
			let wakeDone: (() => void) | undefined;
			try {
				const turnWake = new Promise<void>((resolve) => {
					wakeDone = () => {
						this.backgroundTurnWaiters.delete(wakeDone!);
						resolve();
					};
					this.backgroundTurnWaiters.add(wakeDone);
				});
				const otherWake =
					this.boostedSessions.size === 0 && hasForegroundWork()
						? waitForForegroundIdle(raceCtrl.signal).catch(() => undefined)
						: new Promise<void>((resolve) => {
								if (raceCtrl.signal.aborted) resolve();
								else raceCtrl.signal.addEventListener("abort", () => resolve(), { once: true });
							});
				await Promise.race([turnWake, otherWake]);
			} finally {
				raceCtrl.abort();
				if (wakeDone) this.backgroundTurnWaiters.delete(wakeDone);
				signal?.removeEventListener("abort", onSignalAbort);
			}
		}
	}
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
					this.observedExitByInput.clear();
					this.unstableCommands.clear();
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
			const consumers = this.replayedCommandConsumers.get(commandKey);
			if (consumers) {
				this.replayedCommandConsumers.delete(commandKey);
				for (const consumer of consumers) {
					consumer.replayedCommands.delete(commandKey);
					consumer.invalidateReplayedCommand?.("replayed_command_unstable");
				}
			}
			this.syncHeldExecFilter();
			const bytesOnly = byteStreamPrototype(certificate.prototype);
			const silent = silentStderrPrototype(certificate.prototype);
			const weakKeys = [
				certificate.weakKey,
				...(bytesOnly ? [processWeakKey(bytesOnly)] : []),
				...(silent ? [processWeakKey(silent)] : []),
			];
			void this.actorPublications.track(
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
	private trackReplayedCommandConsumer(commandKey: string, session: ActiveSession): void {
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
	private untrackReplayedCommandConsumer(session: ActiveSession): void {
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
	private async waitForActorPublicationTurn(signal: AbortSignal): Promise<void> {
		const gate = { prioritized: false, prioritize: Promise.withResolvers<void>() };
		this.pendingActorPublicationGates.add(gate);
		try {
			if (!gate.prioritized) await Promise.race([waitForForegroundIdle(signal), gate.prioritize.promise]);
		} finally {
			this.pendingActorPublicationGates.delete(gate);
		}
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
				const lookupKeys = [
					...new Set(
						[output.prototype, byteStreamPrototype(output.prototype), silentStderrPrototype(output.prototype)]
							.filter((item): item is ExecPrototype => Boolean(item))
							.map(processWeakKey),
					),
				];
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
							const commandKey = processCommandKey(prototype.executablePath, prototype.argvDigest);
							if (this.unstableCommands.has(commandKey)) return;
							const exactKey = processWeakKey(prototype);
							const bytesOnly = byteStreamPrototype(prototype);
							const aliasKey = bytesOnly ? processWeakKey(bytesOnly) : undefined;
							const silent = silentStderrPrototype(prototype);
							const silentStderrKey = silent ? processWeakKey(silent) : undefined;
							const weakKeys = [exactKey, ...(aliasKey ? [aliasKey] : []), ...(silentStderrKey ? [silentStderrKey] : [])];
							const acquired = await this.handoffs.acquire({
								key: exactKey,
								aliasKey,
								silentStderrKey,
								scope: this.observations.getStore()?.scope ?? request.scope,
								join: false,
								signal: request.signal,
								lookup: (live, excludedCertificates, artifacts, includeStore) =>
									this.plan(weakKeys, prototype.executablePath, projection, acceptProducer, {
										commandKey,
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
					endpoints.every((name) => name === "/dev/null" || /^(socket|pipe):\[\d+\]$/.test(name));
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
				if (pubGate.prioritized) return;
				await Promise.race([waitForForegroundIdle(publishSignal), pubGate.prioritize.promise]);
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
								if (!events || !endpoints.every((name) => name === "/dev/null" || /^(socket|pipe):\[\d+\]$/.test(name)))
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
										await findEphemeralSubtreeWrites(snapshotTrace, stableDevices, { pid: entry.pid, start }, publishSignal),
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
				if (hasWorkspaceInputs && files) {
					await yieldToForeground();
					await this.publishFileInputs(files, undefined, view);
				}
				if (preparedCertificates.length) {
					await yieldToForeground();
					let publishedAny = false;
					const persistCompleted = speculativeConfig().processReuse.persistCompletedCertificates;
					await this.store.withPublication(async () => {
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
									...(item.observation.outputStatusFlags ? { outputStatusFlags: item.observation.outputStatusFlags } : {}),
									observedProcessMs: item.computation.completedAt - item.computation.startedAt,
									computation: TimelineInterval.serialize(item.computation),
								},
							};
							const allowByteStream = !item.whole;
							const sealed = sealProcessCertificate(certInput);
							const itemCommandKey = processCommandKey(item.prototype.executablePath, item.prototype.argvDigest);
							if (!this.recordObservedStability(itemCommandKey, sealed)) continue;
							const byteStreamSealed = this.projectedCertificate(sealed, "byteStream", allowByteStream);
							const silentStderrSealed = this.projectedCertificate(sealed, "silentStderr", allowByteStream);
							let admittedLive = false;
							if (actorScope) {
								admittedLive = await this.handoffs.admitCompleted({
									key: sealed.weakKey,
									executablePath: item.prototype.executablePath,
									scope: actorScope,
									input: certInput,
									computation: item.computation,
									commandKey: itemCommandKey,
									aliasKey: byteStreamSealed?.weakKey,
									silentStderrKey: silentStderrSealed?.weakKey,
									signal: publishSignal,
									sealed,
									byteStreamCandidate: byteStreamSealed,
									silentStderrCandidate: silentStderrSealed,
								});
								if (this.unstableCommands.has(itemCommandKey)) {
									this.handoffs.retireCommand(itemCommandKey);
									admittedLive = false;
								}
							}
							let persisted = false;
							if (persistCompleted && !this.unstableCommands.has(itemCommandKey)) {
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
				const pubTask = runDetachedBackground(() => withRetainedFilesystemReadView(() => finishObservation()))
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
			"onOperationAdopted" | "acceptOperationScope" | "onUnadoptable" | "onActorWait" | "onExternalReleased" | "onConsumerRefs" | "onProcessTiming"
		> & {
			readonly adoptable?: boolean;
			readonly inputs?: ResourceObjectInputs;
			readonly takeInputs?: () => ResourceObjectInputs | undefined;
			readonly sourceRoot: string;
			readonly workspace: SandboxWorkspaceContext;
			readonly invocation: ToolProcessInvocation | ProcessExecutionBinding;
			readonly scope?: ExecutionScope;
			readonly signal?: AbortSignal;
			readonly onStaleMetadata?: (target: string) => void;
		},
	): Promise<LinuxProcessSession> {
		return this.withProducer(async (): Promise<LinuxProcessSession> => {
			const externalSignal = input.signal;
			const takeInputs = input.takeInputs;
			const onStaleMetadata = input.onStaleMetadata;
			const allocated = await this.allocateSession(input);
			return this.createSession(allocated, externalSignal, takeInputs, onStaleMetadata);
		});
	}
	private createSession(
		allocated: Awaited<ReturnType<LinuxProcessReuseBackend["allocateSession"]>>,
		externalSignal: AbortSignal | undefined,
		takeInputs: (() => ResourceObjectInputs | undefined) | undefined,
		onStaleMetadata?: (target: string) => void,
	): LinuxProcessSession {
		const { session, ready, readyAt, controller } = allocated;
			type SessionPhase =
				| { readonly kind: "idle" }
				| { readonly kind: "active"; readonly boundary: "tool" | "operation" }
				| {
						readonly kind: "sealing";
						readonly promise: Promise<readonly SandboxWorkspaceChange[]>;
				  }
				| { readonly kind: "closed" };
			let phase: SessionPhase = { kind: "idle" };
			this.producers++;
			const setAdmission = (next: SessionAdmissionState) => {
				const previous = session.sealing.admission;
				if (previous.kind === "verified" && (next.kind !== "verified" || next.proof !== previous.proof))
					previous.proof.close();
				session.sealing.admission = next;
			};
			session.invalidateReplayedCommand = (reason: string) => {
				markSessionUnadoptable(session, reason, { transient: true });
				if (session.sealing.topLevelEvidence)
					session.sealing.topLevelEvidence = { ...session.sealing.topLevelEvidence, complete: false };
				if (currentAdmission().kind === "verified") setAdmission({ kind: "unverified" });
			};
			const execute = <Value>(
				kind: "tool" | "operation",
				operation: () => Promise<Value>,
			): Promise<Value> => {
				if (
					session.lifecycle.sealed ||
					phase.kind === "sealing" ||
					phase.kind === "closed" ||
					(phase.kind === "active" && (phase.boundary === "operation" || phase.boundary !== kind))
				)
					return Promise.reject(new Error("process session execution boundary is already consumed"));
				if (phase.kind === "idle") phase = { kind: "active", boundary: kind };
				return session.lifecycle.admit(() =>
					measureProcess(session, async () => {
						session.signal?.throwIfAborted();
						if (!session.preparation) {
							TimelineInterval.group(creation, session);
							session.preparation = { computation: creation, shared: [creation] };
							session.computations.push({ ...session.preparation, owned: true });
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
						session.sealing.dependencyOrigins,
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
					const validationResult: ResourceValidation = { status: "valid", metrics: result.metrics };
					setAdmission({ kind: "verified", proof, valid, result: validationResult });
					return validationResult;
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
				takeInputs = undefined;
				session.metadata?.clear();
				if (session.sealing.capture)
					void session.sealing.capture.then((d) => {
						if (d.complete) d.release?.();
					});
				session.sealing.capture = undefined;
				session.sealing.transaction = undefined;
				session.hostWalk = undefined;
				session.inputs = undefined;
				session.pendingCertificates.clear();
				const stalePendingArtifacts = session.pendingArtifacts;
				session.pendingArtifacts = undefined;
				if (stalePendingArtifacts) void stalePendingArtifacts.dispose().catch(() => undefined);
				session.rootProbe = undefined;
				session.outputs.nested.clear();
				for (const writer of session.ownWriters) session.writers?.delete(writer);
				session.ownWriters.length = 0;
				session.writersByPid.clear();
				session.committedReplayedMeta.length = 0;
				session.committedReplayedMetaByPath.clear();
			};
			const publishBackgroundInputs = (files: ResourceObjectInputs): boolean => {
				const owned = takeInputs?.();
				if (!owned) return false;
				this.add(session, "fileInputHits", files.hits);
				const publishSignal = this.actorPublicationController.signal;
				void this.actorPublications.track(
					runDetachedBackground(() =>
						this.waitForActorPublicationTurn(publishSignal)
							.then(() => TimelineInterval.outside(() => owned.publish(undefined, publishSignal).catch(() => 0)))
							.then((count) => {
								if (count > 0) this.add(session, "fileInputsPublished", count);
							})
							.catch(() => undefined)
							.finally(() => owned[Symbol.asyncDispose]()),
					),
				);
				return true;
			};
			const publishPendingCertificates = () => {
				const artifacts = session.pendingArtifacts;
				session.pendingArtifacts = undefined;
				if (this.disposal || !session.pendingCertificates.size) {
					session.pendingCertificates.clear();
					if (artifacts) void artifacts.dispose().catch(() => undefined);
					return;
				}
				const pending = [...session.pendingCertificates.values()];
				session.pendingCertificates.clear();
				const accepted = acceptedReplayTaints();
				const publishSignal = this.actorPublicationController.signal;
				void this.actorPublications.track(
					runDetachedBackground(() =>
						this.waitForActorPublicationTurn(publishSignal)
							.then(async () => {
								let publishedAny = false;
								await this.store.withPublication(async () => {
									const publishBatch = async () => {
										for (const { commandKey, certificate } of pending) {
											if (publishSignal.aborted) break;
											if (this.unstableCommands.has(commandKey)) continue;
											if (await this.planner.publishCompleted(certificate, accepted).catch(() => false))
												publishedAny = true;
										}
									};
									if (artifacts) await this.store.artifacts.runWithCapture(artifacts, publishBatch);
									else await publishBatch();
								});
								if (publishedAny) this.syncHeldExecFilter();
							})
							.catch(() => undefined)
							.finally(() => artifacts?.dispose().catch(() => undefined)),
					),
				);
			};
			const seal = (_changes: readonly SandboxWorkspaceChange[] = []) => {
				if (phase.kind === "closed") return Promise.reject(new Error("Linux process session is closed"));
				if (phase.kind !== "sealing") {
					phase = {
						kind: "sealing",
						promise: this.withProducer(() =>
							withRetainedFilesystemReadView(async () => {
								session.draining = true;
								this.wakeBackgroundTurns();
								await session.lifecycle.drain();
								try {
									publishPendingCertificates();
									session.signal.throwIfAborted();
									if (!session.kernelMountNs.reconciled) {
										await reconcileNamespacePrivateWrites(session.processRoot, session.kernelMountNs.mounts);
										session.kernelMountNs.reconciled = true;
									}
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
										if (session.inputs && !session.signal.aborted) {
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
					(session.sealing.topLevelEvidence ? estimateStructuredBytes(session.sealing.topLevelEvidence) : 0) +
					(session.sealing.dependencyOrigins?.size ? estimateStructuredBytes(session.sealing.dependencyOrigins) : 0),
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
				verifyContinuity: () => {
					const admission = currentAdmission();
					if (admission.kind !== "verified") return `admission_${admission.kind}`;
					if (admission.valid()) return undefined;
					return session.incompleteReasons.size > 0
						? `incomplete:${[...session.incompleteReasons].join(",")}`
						: admission.proof.reason || "continuity_lost";
				},
				close: () =>
					session.lifecycle.close(async () => {
						const aborted = Boolean(externalSignal?.aborted || controller.signal.aborted);
						controller.abort(new Error("Linux process session closed"));
						if (aborted) session.domain.kill();
						try {
							if (!aborted && phase.kind === "active") {
								await seal([]).catch(() => undefined);
							} else if (phase.kind === "sealing") {
								await phase.promise.catch(() => undefined);
							} else {
								session.draining = true;
								this.wakeBackgroundTurns();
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
							phase = { kind: "closed" };
							session.stopLiveWatch?.();
							session.stopLiveWatch = undefined;
							session.onConsumerRefsHandler = undefined;
							session.domainBoosted = false;
							if (this.boostedSessions.delete(session)) this.wakeBackgroundTurns();
							try {
								await session.resources.dispose();
							} finally {
								// Detach disposed execution-time objects so settled cached branches retain only delivery proofs.
								const resolveExternal = session.resolveExternalReleased;
								const mutable = session as Record<string, unknown>;
								mutable.workspace = undefined;
								mutable.metadata = undefined;
								mutable.domain = undefined;
								mutable.resources = undefined;
								mutable.writers = undefined;
								mutable.projection = undefined;
								mutable.kernelMountNs = undefined;
								mutable.invocation = undefined;
								mutable.nestedProducer = undefined;
								mutable.privateStructure = undefined;
								mutable.workspaceDomain = undefined;
								mutable.validationCache = undefined;
								mutable.hostProof = undefined;
								mutable.resolveExternalReleased = undefined;
								resolveExternal?.();
								this.producers--;
							}
						}
					}),
				dispose: async () => {
					this.untrackReplayedCommandConsumer(session);
					session.invalidateReplayedCommand = undefined;
					session.onUnadoptable = undefined;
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
		const kernelMountNs: {
			readonly privateWork: string;
			readonly tmpStage: string;
			readonly mounts: SessionMountLayer[];
			rootPid?: number;
			rootLaunchPath?: string;
			rootShellContinued: boolean;
			reconciled: boolean;
		} = { privateWork, tmpStage, mounts: [], rootShellContinued: false, reconciled: false };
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
		kernelMountNs.mounts.push(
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
			if (!controller.signal.aborted) controller.abort(new Error("Linux process session aborted"));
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
			token,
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
			controller,
			signal: AbortSignal.any([controller.signal, ...(input.signal ? [input.signal] : [])]),
			lifecycle: new RuntimeLifecycleLane(),
			ownership: undefined as unknown as ProcessHandoffOwnership,
			// Completed reusable children and retained live frontiers produced by this preparation.
			preparedResults: 0,
			executionBindings: new Map<number, ProcessExecutionBinding>(),
			computations: [] as TimelineDependency[],
			// One physical session setup, shared by every result that depended on it.
			preparation: undefined as TimelineDependency | undefined,
			incompleteReasons: new Set<string>(),
			onUnadoptable: input.onUnadoptable,
			onProcessTiming: input.onProcessTiming,
			rootProbe: undefined as ((advanceParent?: boolean) => Promise<LiveAdoptabilityResult | undefined>) | undefined,
			liveWatchRefs: 0,
			boostRefs: 0,
			waitStaleListeners: new Set<(reason: string) => void>(),
			handoffConsumerRefs: 0,
			activeHandoffWaiters: 0,
			boostedHandoffWaiters: 0,
			domainBoosted: false,
			draining: false,
			onConsumerRefsHandler: undefined as ((count: number, activeWaiters: number, boostedWaiters: number) => void) | undefined,
			stopLiveWatch: undefined as (() => void) | undefined,
			resolveExternalReleased,
			// Concurrent writers retain their live trace or settled writes for ownership attribution.
			writers: workspaceWriterRecords(input.workspace),
			ownWriters: [] as SessionWriter[],
			writersByPid: new Map<number, SessionWriter[]>(),
			committedReplayedMeta: [] as CommittedReplayedMeta[],
			committedReplayedMetaByPath: new Map<string, CommittedReplayedMeta[]>(),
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
				dependencyOrigins: undefined as ReadonlyMap<string, string> | undefined,
				privateSince: undefined as number | undefined,
				hostSince: undefined as bigint | undefined,
			},
			hostReads: undefined as Promise<FilesystemReadView> | undefined,
			hostProof,
			hostWalk: undefined as SessionHostWalkCache | undefined,
			pendingCertificates: new Map<
				Sha256Digest,
				{ readonly commandKey: string; readonly certificate: ProcessProvenanceCertificate }
			>(),
			pendingArtifacts: undefined as ArtifactReadView | undefined,
			replayedCommands: new Set<string>(),
			invalidateReplayedCommand: undefined as ((reason: string) => void) | undefined,
			domain,
			metadata,
			kernelMountNs,
			workspaceDomain,
			validationCache: createSharedValidationCache(),
			resources,
			privateStructure,
		};
		this.wireSessionCallbacks(
			session,
			{
				onOperationAdopted: input.onOperationAdopted,
				acceptOperationScope: input.acceptOperationScope,
				onConsumerRefs: input.onConsumerRefs,
				onExternalReleased: input.onExternalReleased,
				onActorWait: input.onActorWait,
			},
			externalReleased,
		);
		return { session, ready, readyAt, controller };
	}
	private wireSessionCallbacks(
		session: ActiveSession,
		callbacks: Pick<
			ExecutionResourceContext,
			"onOperationAdopted" | "acceptOperationScope" | "onConsumerRefs" | "onExternalReleased" | "onActorWait"
		>,
		externalReleased: Promise<void>,
	): void {
		const syncDomainPriority = () => {
			const shouldBoost = session.boostRefs > 0 || session.boostedHandoffWaiters > 0;
			if (shouldBoost === session.domainBoosted) return;
			session.domainBoosted = shouldBoost;
			if (session.domain && !session.domain.closed) session.domain.priority?.(shouldBoost);
			if (shouldBoost) this.boostedSessions.add(session);
			else this.boostedSessions.delete(session);
			this.wakeBackgroundTurns();
		};
		const onConsumerRefs = callbacks.onConsumerRefs;
		const onConsumerRefsHandler = (count: number, activeWaiters: number, boostedWaiters: number) => {
			session.handoffConsumerRefs = count;
			session.activeHandoffWaiters = activeWaiters;
			session.boostedHandoffWaiters = boostedWaiters;
			syncDomainPriority();
			if (activeWaiters > 0 || boostedWaiters > 0) this.wakeBackgroundTurns();
			onConsumerRefs?.(count);
		};
		session.onConsumerRefsHandler = onConsumerRefsHandler;
		session.ownership = new ProcessHandoffOwnership(
			callbacks.onOperationAdopted,
			callbacks.acceptOperationScope,
			undefined,
			onConsumerRefsHandler,
		);
		callbacks.onExternalReleased?.(externalReleased);
		const syncSessionLiveWatch = () => {
			const active = session.liveWatchRefs > 0 && !session.signal.aborted && session.incompleteReasons.size === 0;
			if (active && !session.stopLiveWatch) {
				session.stopLiveWatch = watchLiveAdoptability(
					() => session.liveWatchRefs > 0 && !session.signal.aborted && session.incompleteReasons.size === 0,
					async () => {
						// Single-stream tree probe: root's traceTail observes every descendant PID with complete parent creation history.
						const probe = session.rootProbe;
						if (!probe) return false;
						const hit = await probe(true);
						if (hit) {
							if (hit.waitOnly) {
								for (const notify of [...session.waitStaleListeners]) notify(hit.reason);
								return false;
							}
							markSessionUnadoptable(session, hit.reason, { transient: hit.transient });
							return true;
						}
						return false;
					},
					session.signal,
					{ ignoreForeground: true },
				);
			} else if (!active && session.stopLiveWatch) {
				const stop = session.stopLiveWatch;
				session.stopLiveWatch = undefined;
				stop();
			}
		};
		callbacks.onActorWait?.((waitSignal, waitOptions) => {
			if (session.signal.aborted) return () => {};
			const boost = waitOptions?.boost === true;
			const onWaitStale = waitOptions?.onWaitStale;
			let released = false;
			session.liveWatchRefs++;
			if (onWaitStale) session.waitStaleListeners.add(onWaitStale);
			if (boost && ++session.boostRefs === 1) syncDomainPriority();
			syncSessionLiveWatch();
			const stop = () => {
				if (released) return;
				released = true;
				waitSignal.removeEventListener("abort", stop);
				session.signal.removeEventListener("abort", stop);
				if (onWaitStale) session.waitStaleListeners.delete(onWaitStale);
				session.liveWatchRefs = Math.max(0, session.liveWatchRefs - 1);
				if (boost && session.boostRefs > 0 && --session.boostRefs === 0) syncDomainPriority();
				syncSessionLiveWatch();
			};
			if (waitSignal.aborted || session.signal.aborted) stop();
			else {
				waitSignal.addEventListener("abort", stop, { once: true });
				session.signal.addEventListener("abort", stop, { once: true });
			}
			return stop;
		});
	}
	dispose(): Promise<void> {
		return (this.disposal ??= Promise.resolve().then(() => {
			this.replayedCommandConsumers.clear();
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
				const writables = [
					...new Set([
						logicalRoot,
						...(homeDir ? [homeDir] : []),
						"/tmp",
						"/var/tmp",
						...speculativeConfig().processReuse.stableDevices,
						...sockets,
					]),
				];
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
					writables,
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
	): Promise<HeldExecDecision> {
		const native = { kind: "continue" } as const;
		if (owner.trace.kind !== "traced" || session.lifecycle.sealed) return native;
		const source = owner.trace.tail;
		const ns = session.kernelMountNs;
		ns.rootPid ??= held.pid;
		const ready = await this.resolveReady();
		let target: string;
		let logicalCwd: string;
		try {
			target = await readlink(`/proc/${held.pid}/exe`);
		} catch {
			return native;
		}
		const safeReal = (p: string) => {
			try {
				return realpathSync(p);
			} catch {
				return p;
			}
		};
		if (held.pid === ns.rootPid && !ns.rootShellContinued) {
			if (target === ready.dispatcher || target === safeReal(ready.dispatcher)) return native;
			if (ns.rootLaunchPath && (target === ns.rootLaunchPath || target === safeReal(ns.rootLaunchPath))) {
				ns.rootShellContinued = true;
				for (const layer of ns.mounts) {
					if (layer.kind !== "private") continue;
					try {
						layer.initialUpperStat = lstatSync(layer.upperDir, { bigint: true });
					} catch {}
				}
				return native;
			}
		}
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
			this.add(session, "requests");
			const requestID = session.metrics.requests;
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
				trace: traceTail(source, session.projection.toLogical(cwd), {
					execution: { pid: held.pid, start },
					guardFilesystemSemanticsWithin: [session.workspace.sandboxRoot, session.sourceRoot],
					hermeticNetwork: true,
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
				const executablePath = observedPrototype.executablePath;
				const actorDeniedPaths = sensitivePaths(this.options.storeRoot, this.options.deniedPaths);
				const acceptSpeculativeProducer = (candidate: ProcessProducerProof) =>
					stableEqual(outlet ? session.producer : session.nestedProducer, candidate) ||
					stableEqual(outlet ? session.nestedProducer : session.producer, candidate) ||
					(stableEqual(session.deniedPaths, actorDeniedPaths) &&
						candidate.execution.authority === "actor" &&
						actorReplayProducer(candidate, actorDeniedPaths));
				const commandKey = processCommandKey(executablePath, observedPrototype.argvDigest);
				const isStable = () => !this.unstableCommands.has(commandKey);
				const acquired = await TimelineInterval.outside(() =>
					this.handoffs.acquire({
						key: weakKey,
						aliasKey,
						silentStderrKey,
						signal,
						scope: session.scope,
						join: isStable,
						boostedWait: () => session.boostRefs > 0 || session.boostedHandoffWaiters > 0 || isForegroundPriority(),
						producer: {
							ownership: session.ownership,
							executablePath,
							commandKey,
						},
						lookup: (live, excludedCertificates, artifacts, includeStore) =>
							isStable()
								? this.planPrototype(observedPrototype, session.projection, acceptSpeculativeProducer, {
										commandKey,
										session,
										live,
										excludedCertificates,
										artifacts,
										includeStore,
										signal,
									})
								: Promise.resolve(undefined),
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
							externalRoots: session.gitDirectory ? [session.gitDirectory] : undefined,
							acquired,
						});
						const { output, computation } = replay;
						const workspaceEvents = certificate.result.journal.filter(
							(event): event is Extract<(typeof certificate.result.journal)[number], { kind: "workspace" }> =>
								event.kind === "workspace",
						);
						const isWorkspaceEvent = (event: (typeof workspaceEvents)[number]) =>
							pathContains(session.sourceRoot, event.path) &&
							!(session.gitDirectory && pathContains(session.gitDirectory, event.path));
						const replayedWsEvents = workspaceEvents.filter(isWorkspaceEvent);
						const tracePathsForEvent = (event: (typeof workspaceEvents)[number]): string[] => {
							const physical = isWorkspaceEvent(event) ? session.projection.toPhysical(event.path) : undefined;
							return physical && physical !== event.path ? [event.path, physical] : [event.path];
						};
						const commit = async () => {
							const startedAt = Date.now();
							const replayedObserved = new Map<string, WorkspaceObservedAccess>();
							for (const dependency of certificate.dependencyCertificate.dependencies) {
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
										? { noFollowAt: startedAt, noFollowResolution: { unresolved: true } }
										: { followAt: startedAt, followResolution: { unresolved: true } }),
									...(isDir ? (noFollow ? { dirNoFollowAt: startedAt } : { dirFollowAt: startedAt }) : {}),
								});
							}
							const replayedPlainPaths = workspaceEvents
								.filter((event) => event.before.kind !== "symlink" && event.after.kind !== "symlink")
								.flatMap(tracePathsForEvent);
							const replayedSymlinkWrites: TracedWrite[] = workspaceEvents
								.filter((event) => event.before.kind === "symlink" || event.after.kind === "symlink")
								.map((event) => {
									const eventPaths = tracePathsForEvent(event);
									return {
										at: startedAt,
										endAt: Infinity,
										opened: false,
										naming: "symlink" as const,
										followFinal: eventPaths.map(() => false),
										paths: eventPaths,
									};
								});
							const replayedWrites: TracedWrite[] = [
								...(replayedPlainPaths.length
									? [
											{
												at: startedAt,
												endAt: Infinity,
												opened: false,
												followFinal: replayedPlainPaths.map(() => false),
												paths: replayedPlainPaths,
											},
										]
									: []),
								...replayedSymlinkWrites,
							];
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
								external: workspaceEvents.filter((event) => !isWorkspaceEvent(event)).map((event) => event.path),
								written: replayedWsEvents.map((event) => slash(path.relative(session.sourceRoot, event.path))),
								workspaceWrites: replayedWsEvents.map((event) => ({
									operands: [{ path: slash(path.relative(session.sourceRoot, event.path)), followFinal: false }],
									...(event.before.kind === "symlink" || event.after.kind === "symlink"
										? { naming: "symlink" as const }
										: {}),
								})),
								trace: {
									kind: "settled",
									writes: replayedWrites,
								},
								observed: replayedObserved,
							};
							this.trackReplayedCommandConsumer(commandKey, session);
							registerSessionWriter(session, writer);
							await replay
								.commitEffects()
								.then(
									() => {
										for (const dep of certificate.dependencyCertificate.dependencies) {
											if (dep.kind !== "metadata") continue;
											const entry: CommittedReplayedMeta = {
												dep,
												...(domain ? { pid: domain.pid, ancestors: domain.ancestors } : {}),
											};
											session.committedReplayedMeta.push(entry);
											let list = session.committedReplayedMetaByPath.get(dep.path);
											if (!list) session.committedReplayedMetaByPath.set(dep.path, (list = []));
											list.push(entry);
										}
										acquired.settle?.(true, true);
									},
									(error) => {
										writer.observed = undefined;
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
									writer.trace = {
										kind: "settled",
										writes: replayedWrites.map((write) => ({ ...write, endAt: endedAt })),
									};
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
				try {
					TimelineInterval.group(preparation, session);
					recordProcessDependency(session, ownedDependency(preparation), domain?.pid);
					const work = acquired.work;
					const ready = await this.resolveReady();
					const started = performance.now();
					const transaction = await session.workspace.transactions.begin({ owner: session.token });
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
						const runHostSince = outlet
							? (session.sealing.hostSince ?? session.hostProof.version())
							: session.hostProof.version();
						const privateBefore: PrivatePrestate = {
							startedAt: Date.now(),
							...(!session.kernelMountNs.reconciled ? { mounts: session.kernelMountNs.mounts } : {}),
							...(await privateBranch(path.join(session.processRoot, "private"))),
						};
						privateBefore.versions = await session.privateStructure.captureVersions();
						if (!session.kernelMountNs.reconciled) {
							privateBefore.overlayVersions = new Map(
								await Promise.all(
									session.kernelMountNs.mounts
										.filter((layer): layer is LivePrivateOverlay => layer.kind === "private")
										.map(async (overlay) => [overlay, await overlay.structure.captureVersions()] as const),
								),
							);
						}
						const image = session.projection.toLogical(executable);
						const launchPath = request.imageSource ?? image;
						const logicalCwd = session.projection.toLogical(request.cwd);
						let rootPid: number | undefined;
						const tail =
							domain?.trace ??
							traceTail(session.metadata, logicalCwd, {
								rootPid: () => rootPid,
								launchPath,
								guardFilesystemSemanticsWithin: [session.workspace.sandboxRoot, session.sourceRoot],
								hermeticNetwork: true,
							});
						let stopLiveHandoffWatch: (() => void) | undefined;
						let probeStopped = false;
						let lastTailVersion = -1;
						let lastHostChangeEpoch = -1;
						let lastHostCheckTailVersion = -1;
						let stickyVerdict: LiveAdoptabilityResult | undefined;
						let checkedWriteIndex = 0;
						let checkedCommittedMetaIndex = 0;
						let lastExternalCheckTailVersion = -1;
						const checkedReads = new Set<string>();
						const checkedListings = new Set<string>();
						const checkedMetadata = new Set<string>();
						const checkedHostFileStamps = new Map<string, string>();
						const checkedExternalWaitKeys = new Map<string, Sha256Digest | null>();
						const watchedHostBindings = new Map<
							string,
							{
								readonly dev: bigint;
								readonly ino: bigint;
								readonly path: string;
								readonly isPrivateMountRoot: boolean;
								readonly follow: boolean;
								strictAtime: boolean;
								obsAtimeNs?: bigint;
							}
						>();
						let lastCheckedHostProofVersion: bigint | undefined;
						let hostBindingsDirty = false;
						const recordWatchedHostBinding = (
							stat: BigIntStats,
							targetPath: string,
							isPrivateMountRoot: boolean,
							follow: boolean,
							strictAtime: boolean,
							obsAtimeNs?: bigint,
						) => {
							if (domain || runHostSince === undefined) return;
							const key = `${stat.dev}:${stat.ino}`;
							const prev = watchedHostBindings.get(key);
							if (!prev) {
								watchedHostBindings.set(key, {
									dev: stat.dev,
									ino: stat.ino,
									path: targetPath,
									isPrivateMountRoot,
									follow,
									strictAtime: strictAtime && obsAtimeNs !== undefined,
									obsAtimeNs: strictAtime ? obsAtimeNs : undefined,
								});
								hostBindingsDirty = true;
							} else if (strictAtime && obsAtimeNs !== undefined && !prev.strictAtime) {
								prev.strictAtime = true;
								prev.obsAtimeNs = obsAtimeNs;
								hostBindingsDirty = true;
							}
						};
						const changedWorkspacePaths = new Set<string>();
						const changedWorkspaceFiles = new Set<string>();
						let canonicalSourceRoot: string | undefined;
						let checkpointModifiedSet: ReadonlySet<string> | undefined;
						const ownsReplayedMeta = (entry: CommittedReplayedMeta) =>
							!domain || entry.pid === domain.pid || Boolean(entry.ancestors?.includes(domain.pid));
						const matchesRelOrDirectChild = (norm: string, candidate: string, includeChild: boolean) =>
							candidate === norm ||
							(includeChild && (norm ? candidate.startsWith(`${norm}/`) && !candidate.includes("/", norm.length + 1) : !candidate.includes("/")));
						const ownWriterTouched = (norm: string, includeChild: boolean): boolean =>
							session.ownWriters.some(
								(w) => (!w.replayed || w.evidence !== undefined) && w.written?.some((p) => matchesRelOrDirectChild(norm, p, includeChild)),
							);
						const isExcludedExternalTarget = (
							target: string,
							processCfg: ReturnType<typeof speculativeConfig>["processReuse"],
							forInput: boolean,
						) =>
							pathContains(session.sourceRoot, target) ||
							pathContains(session.workspace.sandboxRoot, target) ||
							pathContains(session.processRoot, target) ||
							containsAnyFilesystemPath(processCfg.contentAddressedPaths, target) ||
							Boolean(classifyObservedSpecialPath(target, processCfg, forInput)) ||
							(forInput
								? processCfg.stableDevices.includes(target) || Boolean(session.gitDirectory && pathContains(session.gitDirectory, target))
								: containsAnyFilesystemPath(session.deniedPaths, target));
						const isPrivateShadowedHostTarget = (target: string): boolean => {
							try {
								lstatSync(privateBackingPath(session, target), { bigint: true });
								return true;
							} catch (error) {
								return !missing(error);
							}
						};
						// Unified consumer-scoped stat verdict for workspace (first-observation vs frozen projection and host deltas)
						// and external metadata; stats live host only on external targets, host change, or proven projection mismatch.
						const verifyObservedStat = (
							snap: TraceTail,
							rawPath: string,
							follow: boolean,
							fields: readonly FilesystemObservationField[] | undefined,
							digest: Sha256Digest,
							nonAtimeDigest: Sha256Digest | undefined,
							sourceTag: "live_stat" | "replayed_child",
							hostChanged = false,
							observedAtimeNs?: bigint,
							observedRelatimeArmed?: boolean,
						): LiveAdoptabilityResult | undefined => {
							if (rawPath.split("/").includes("..")) return undefined;
							const all = fields ?? FILESYSTEM_OBSERVATION_FIELDS;
							const hasAtime = all.includes("atimeNs");
							const expected = hasAtime ? nonAtimeDigest : digest;
							if (!expected) return undefined;
							const compareFields =
								all === FILESYSTEM_OBSERVATION_FIELDS || all === FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS
									? FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS
									: hasAtime
										? all.filter((f) => f !== "atimeNs")
										: all;
							if (!compareFields.length) return undefined;
							const resolved = path.posix.resolve(rawPath);
							const logical = session.projection.toLogical(resolved);
							const rel = relativeFilesystemPath(session.sourceRoot, logical);
							const statHostWithCanonical = (targetPath: string) => {
								const stat = follow ? statSync(targetPath, { bigint: true }) : lstatSync(targetPath, { bigint: true });
								const canonical = follow
									? realpathSync.native(targetPath)
									: path.posix.join(realpathSync.native(path.posix.dirname(targetPath)), path.posix.basename(targetPath));
								return { stat, canonical };
							};
							if (rel !== undefined) {
								const changed = hostChanged || changedWorkspacePaths.has(logical);
								if (
									!changed &&
									(!session.workspace.frozenProjectedSourceStat ||
										hasExcludedSegment(rel, speculativeConfig().filesystem.excludes) ||
										(session.gitDirectory && pathContains(session.gitDirectory, logical)) ||
										containsAnyFilesystemPath(session.deniedPaths, logical))
								)
									return undefined;
								const phys = session.projection.toPhysical(logical);
								if (snap.writtenPaths?.has(logical) || (phys && snap.writtenPaths?.has(phys))) return undefined;
								const normRel = slash(rel);
								checkpointModifiedSet ??= new Set(session.workspace.checkpointModified?.() ?? []);
								if (checkpointModifiedSet.has(normRel)) return undefined;
								const frozenSource = !changed ? session.workspace.frozenProjectedSourceStat!(rel, follow) : undefined;
								if (!changed && (!frozenSource || filesystemObservationDigest(frozenSource, compareFields) === expected))
									return undefined;
								const isDir = frozenSource?.isDirectory() ?? true;
								if (ownWriterTouched(normRel, isDir)) return undefined;
								if (isDir) {
									for (const mod of checkpointModifiedSet) if (matchesRelOrDirectChild(normRel, mod, true)) return undefined;
									if (snap.writtenPaths?.size)
										for (const w of snap.writtenPaths)
											if (path.posix.dirname(session.projection.toLogical(path.posix.resolve(w))) === logical) return undefined;
								}
								const mode = follow ? "stat" : "lstat";
								const waitOnly = !domain ? { waitOnly: true as const } : {};
								let hostStat: BigIntStats;
								try {
									const live = statHostWithCanonical(logical);
									hostStat = live.stat;
									if (!changed) {
										const canonRoot = (canonicalSourceRoot ??= realpathSync.native(session.sourceRoot));
										if (live.canonical !== (rel ? path.posix.join(canonRoot, rel) : canonRoot)) return undefined;
									}
								} catch (error) {
									if (!missing(error)) return undefined;
									this.setError(undefined, `actor_running_input_changed:${logical}`);
									return { reason: `input_changed:${logical} [src=${sourceTag} mode=${mode} host=missing]`, transient: true, ...waitOnly };
								}
								if (filesystemObservationDigest(hostStat, compareFields) === expected) return undefined;
								const detail = frozenSource
									? (() => {
											const diff = compareFields.filter((f) => frozenSource[f] !== hostStat[f]);
											return diff.length === 0 ? "proj=host_eq" : `proj_vs_host=${diff.join("+")}`;
										})()
									: "host_changed";
								this.setError(undefined, `actor_running_input_changed:${logical}`);
								return { reason: `input_changed:${logical} [src=${sourceTag} mode=${mode} ${detail}]`, transient: true, ...waitOnly };
							}
							if (hostChanged) return undefined;
							const processCfg = speculativeConfig().processReuse;
							const classifyMount = (candidate: string): "skip" | "host" | "private_root" => {
								if (isExcludedExternalTarget(candidate, processCfg, false)) return "skip";
								const mount = resolveSessionMount(session.kernelMountNs.mounts, candidate);
								if (mount?.kind !== "private") return "host";
								return candidate === mount.mountPath && compareFields.includes("ctimeNs") ? "private_root" : "skip";
							};
							const targetKind = classifyMount(resolved);
							if (targetKind === "skip") return undefined;
							let isPrivateMountRoot = targetKind === "private_root";
							let live: { readonly stat: BigIntStats; readonly canonical: string };
							try {
								live = statHostWithCanonical(resolved);
							} catch (error) {
								if (!missing(error)) return undefined;
								this.setError(undefined, `actor_running_input_changed:${resolved}`);
								return { reason: `input_changed:${resolved}`, transient: true, waitOnly: true };
							}
							if (live.canonical !== resolved) {
								const canonKind = classifyMount(live.canonical);
								if (canonKind === "skip") return undefined;
								if (canonKind === "private_root") isPrivateMountRoot = true;
							}
							if (filesystemObservationDigest(live.stat, compareFields) !== expected) {
								const since = session.sealing.privateSince;
								if (isPrivateMountRoot && since !== undefined && settledFilesystemStat(live.stat, since, resolved))
									return undefined;
								this.setError(undefined, `actor_running_input_changed:${resolved}`);
								return { reason: `input_changed:${resolved}`, transient: true, waitOnly: true };
							}
							if (
								!domain &&
								!snap.writtenPaths?.has(resolved) &&
								!containsAnyFilesystemPath(processCfg.volatilePaths, resolved) &&
								!containsAnyFilesystemPath(processCfg.volatilePaths, live.canonical) &&
								(isPrivateMountRoot || !isPrivateShadowedHostTarget(resolved))
							) {
								recordWatchedHostBinding(
									live.stat,
									resolved,
									isPrivateMountRoot,
									follow,
									hasAtime && observedAtimeNs !== undefined && observedRelatimeArmed === false,
									observedAtimeNs,
								);
							}
							return undefined;
						};
						// Check live non-revoked workspace/external metadata and committed replayed deps once at consumer wait
						// entry and once per newly observed entry during the wait; final admission remains authoritative.
						const checkConsumerWaitExternalInputs = (snap: TraceTail): LiveAdoptabilityResult | undefined => {
							if (session.boostRefs <= 0) {
								if (lastExternalCheckTailVersion !== -1 || watchedHostBindings.size > 0) {
									lastExternalCheckTailVersion = -1;
									checkedExternalWaitKeys.clear();
									checkedCommittedMetaIndex = 0;
									watchedHostBindings.clear();
									lastCheckedHostProofVersion = undefined;
									hostBindingsDirty = false;
								}
								return undefined;
							}
							if (snap.version !== lastExternalCheckTailVersion) {
								if (snap.liveStats) {
									for (const [statKey, obs] of snap.liveStats) {
										const obsDigest = obs.nonAtimeDigest ?? obs.digest;
										if (checkedExternalWaitKeys.get(statKey) === obsDigest) continue;
										const sep = statKey.indexOf("\0");
										const target = sep > 0 ? statKey.slice(0, sep) : "";
										if (!target || snap.writtenPaths?.has(target)) {
											checkedExternalWaitKeys.set(statKey, obsDigest);
											continue;
										}
										const hit = verifyObservedStat(
											snap,
											target,
											statKey.charCodeAt(sep + 1) === 49,
											obs.fields,
											obs.digest,
											obs.nonAtimeDigest,
											"live_stat",
											false,
											obs.atimeNs,
											obs.relatimeArmed,
										);
										if (hit) return hit;
										checkedExternalWaitKeys.set(statKey, obsDigest);
									}
								}
								const processCfg = speculativeConfig().processReuse;
								const selfUid = BigInt(process.getuid?.() ?? -1);
								let hostStatCache: Map<string, BigIntStats | null> | undefined;
								const lstatHostCached = (targetPath: string): BigIntStats | null => {
									hostStatCache ??= new Map();
									const cached = hostStatCache.get(targetPath);
									if (cached !== undefined) return cached;
									try {
										const stat = lstatSync(targetPath, { bigint: true });
										hostStatCache.set(targetPath, stat);
										return stat;
									} catch {
										hostStatCache.set(targetPath, null);
										return null;
									}
								};
								const checkUnqualifiedHostRead = (rawPath: string, listed: boolean): LiveAdoptabilityResult | undefined => {
									if (rawPath.split("/").includes("..")) return undefined;
									const target = path.posix.resolve(rawPath);
									if (
										snap.writtenPaths?.has(target) ||
										containsAnyFilesystemPath(processCfg.volatilePaths, target) ||
										isExcludedExternalTarget(target, processCfg, true) ||
										isPrivateShadowedHostTarget(target)
									)
										return undefined;
									const hostStat = lstatHostCached(target);
									if (
										!hostStat ||
										hostStat.isSymbolicLink() ||
										(!hostStat.isFile() && !(listed && hostStat.isDirectory()))
									)
										return undefined;
									let unqualified = false;
									let cur = target;
									let info: BigIntStats = hostStat;
									for (;;) {
										if (info.isSymbolicLink()) return undefined;
										if (!isQualifiedHostInputStat(info, selfUid)) unqualified = true;
										const parent = path.posix.dirname(cur);
										if (parent === cur) break;
										cur = parent;
										const parentStat = lstatHostCached(cur);
										if (!parentStat) return undefined;
										info = parentStat;
									}
									if (unqualified)
										return { reason: `top_evidence:mutable:external_input:probe:${target}`, waitOnly: true };
									if (
										!containsAnyFilesystemPath(session.deniedPaths, target) &&
										resolveSessionMount(session.kernelMountNs.mounts, target)?.kind !== "private"
									) {
										recordWatchedHostBinding(hostStat, target, false, false, false);
									}
									return undefined;
								};
								for (const rawRead of snap.readPaths ?? []) {
									const key = `r_in\0${rawRead}`;
									if (checkedExternalWaitKeys.has(key)) continue;
									const hit = checkUnqualifiedHostRead(rawRead, Boolean(snap.listedPaths?.has(rawRead)));
									if (hit) return hit;
									checkedExternalWaitKeys.set(key, null);
								}
								for (const rawListed of snap.listedPaths ?? []) {
									const key = `l_in\0${rawListed}`;
									if (checkedExternalWaitKeys.has(key)) continue;
									const hit = checkUnqualifiedHostRead(rawListed, true);
									if (hit) return hit;
									checkedExternalWaitKeys.set(key, null);
								}
								lastExternalCheckTailVersion = snap.version;
							}
							while (checkedCommittedMetaIndex < session.committedReplayedMeta.length) {
								const entry = session.committedReplayedMeta[checkedCommittedMetaIndex]!;
								if (ownsReplayedMeta(entry)) {
									const dep = entry.dep;
									const key = `r\0${dep.path}\0${dep.followSymlinks ? "1" : "0"}\0${dep.fields?.join(",") ?? ""}`;
									if (checkedExternalWaitKeys.get(key) !== dep.digest) {
										const hit = verifyObservedStat(snap, dep.path, dep.followSymlinks, dep.fields, dep.digest, undefined, "replayed_child");
										if (hit) return hit;
										checkedExternalWaitKeys.set(key, dep.digest);
									}
								}
								checkedCommittedMetaIndex++;
							}
							// Query session.hostProof (same authority as hostProofView.seal) when host version advances or bindings grow.
							if (watchedHostBindings.size > 0 && runHostSince !== undefined) {
								const hostVersion = session.hostProof.version();
								if (hostVersion === undefined) {
									return {
										reason: "top_evidence:mutable:host_discontinuity:observer_history_incomplete",
										transient: true,
										waitOnly: true,
									};
								}
								if (hostVersion !== lastCheckedHostProofVersion || hostBindingsDirty) {
									lastCheckedHostProofVersion = hostVersion;
									hostBindingsDirty = false;
									const bindings = [...watchedHostBindings.values()];
									const isUnshadowed = (b: (typeof bindings)[number]) =>
										!snap.writtenPaths?.has(b.path) &&
										(b.isPrivateMountRoot || !isPrivateShadowedHostTarget(b.path));
									const nonAtime = session.hostProof.changes(
										runHostSince,
										bindings.map((b) => ({ dev: b.dev, ino: b.ino, contents: true, atime: false })),
									);
									if (!nonAtime)
										return { reason: "top_evidence:mutable:host_discontinuity:observer_discontinuity", transient: true, waitOnly: true };
									for (const key of nonAtime.objects) {
										const b = watchedHostBindings.get(key);
										if (b && isUnshadowed(b))
											return { reason: `top_evidence:mutable:host_discontinuity:live_host:${b.path}`, transient: true, waitOnly: true };
									}
									const strictAtime = bindings.filter((b) => b.strictAtime && b.obsAtimeNs !== undefined);
									if (strictAtime.length > 0) {
										const atimeChanges = session.hostProof.changes(
											runHostSince,
											strictAtime.map((b) => ({ dev: b.dev, ino: b.ino, contents: true, atime: true })),
										);
										if (!atimeChanges)
											return { reason: "top_evidence:mutable:host_discontinuity:observer_discontinuity", transient: true, waitOnly: true };
										for (const key of atimeChanges.objects) {
											const b = watchedHostBindings.get(key);
											if (!b || !b.strictAtime || b.obsAtimeNs === undefined || !isUnshadowed(b)) continue;
											try {
												const live = b.follow ? statSync(b.path, { bigint: true }) : lstatSync(b.path, { bigint: true });
												const diff = live.atimeNs > b.obsAtimeNs ? live.atimeNs - b.obsAtimeNs : b.obsAtimeNs - live.atimeNs;
												if (live.atimeNs !== b.obsAtimeNs && diff < 86_400_000_000_000n)
													return { reason: `top_evidence:mutable:host_discontinuity:live_host:atime:${b.path}`, transient: true, waitOnly: true };
											} catch {
												return { reason: `top_evidence:mutable:host_discontinuity:live_host:${b.path}`, transient: true, waitOnly: true };
											}
										}
									}
								}
							}
							return undefined;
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
							const newlyChangedTargets = new Set<string>();
							for (const changed of changes.paths) {
								if (containsAnyFilesystemPath(session.deniedPaths, changed)) continue;
								changedWorkspaceFiles.add(changed);
								changedWorkspacePaths.add(changed);
								newlyChangedFiles.push(changed);
								newlyChangedTargets.add(changed);
								const parentDir = path.posix.dirname(changed);
								if (parentDir !== changed && pathContains(session.sourceRoot, parentDir)) {
									changedWorkspacePaths.add(parentDir);
									newlyChangedTargets.add(parentDir);
								}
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
							if (domain || session.boostRefs > 0) {
								const metaTargets = domain && !sameTail ? changedWorkspacePaths : newlyChangedTargets;
								for (const target of metaTargets) {
									const phys = session.projection.toPhysical(target);
									for (const obsTarget of phys && phys !== target ? [target, phys] : [target]) {
										for (const statKey of snap.liveStatsByPath?.get(obsTarget) ?? []) {
											const obs = snap.liveStats?.get(statKey);
											if (!obs) continue;
											const hit = verifyObservedStat(snap, target, statKey.split("\0")[1] === "1", obs.fields, obs.digest, obs.nonAtimeDigest, "live_stat", true);
											if (hit) return hit;
										}
									}
									for (const entry of session.committedReplayedMetaByPath.get(target) ?? []) {
										if (!ownsReplayedMeta(entry)) continue;
										const { path: depPath, followSymlinks, fields, digest } = entry.dep;
										const hit = verifyObservedStat(snap, depPath, followSymlinks, fields, digest, undefined, "replayed_child", true);
										if (hit) return hit;
									}
								}
								if (domain && changedWorkspacePaths.size) {
									while (checkedCommittedMetaIndex < session.committedReplayedMeta.length) {
										const entry = session.committedReplayedMeta[checkedCommittedMetaIndex]!;
										if (ownsReplayedMeta(entry) && changedWorkspacePaths.has(entry.dep.path)) {
											const { path: depPath, followSymlinks, fields, digest } = entry.dep;
											const hit = verifyObservedStat(snap, depPath, followSymlinks, fields, digest, undefined, "replayed_child", true);
											if (hit) return hit;
										}
										checkedCommittedMetaIndex++;
									}
								}
							}
							return undefined;
						};
						const probeSelfUnadoptable = (
							advanceParent = true,
						): Promise<LiveAdoptabilityResult | undefined> => {
							if (stickyVerdict) return Promise.resolve(stickyVerdict);
							if (probeStopped || session.signal.aborted || work.signal.aborted) return Promise.resolve(undefined);
							if (activeProbe) return activeProbe;
							const recordVerdict = (verdict: LiveAdoptabilityResult) => (stickyVerdict = verdict);
							const run = (async (): Promise<LiveAdoptabilityResult | undefined> => {
							try {
								const snap = await tail.read({ advanceParent });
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
											isExcludedExternalTarget(target, processCfg, true) ||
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
								if (stale) return stale.waitOnly ? stale : recordVerdict(stale);
								const externalStale = !domain ? checkConsumerWaitExternalInputs(snap) : undefined;
								if (externalStale) return externalStale;
								return undefined;
							} catch (error) {
								if (
									probeStopped ||
									session.signal.aborted ||
									work.signal.aborted ||
									errorMessage(error) === "execution trace closed"
								)
									return undefined;
								return recordVerdict({ reason: `trace:${errorMessage(error)}` });
							}
							})();
							const pending = run.finally(() => {
								if (activeProbe === pending) activeProbe = undefined;
							});
							activeProbe = pending;
							return pending;
						};
						const failRunningHandoff = (hit: LiveAdoptabilityResult) => {
							if (hit.waitOnly) {
								for (const notify of [...session.waitStaleListeners]) notify(hit.reason);
								return;
							}
							stopLiveHandoffWatch?.();
							stopLiveHandoffWatch = undefined;
							if (!domain && session.invocation)
								markSessionUnadoptable(session, hit.reason, { transient: hit.transient });
							this.handoffs.complete(weakKey, work);
							if (
								!domain &&
								(hit.reason.startsWith("trace:") ||
									hit.reason === "input_changed" ||
									hit.reason.startsWith("input_changed:"))
							)
								session.controller.abort();
						};
						if (!domain) session.rootProbe = probeSelfUnadoptable;
						const advancing = (advance = async () => true) =>
							this.handoffs.observeRunning(weakKey, work, async () => {
								const hit = await probeSelfUnadoptable(true);
								if (hit) {
									failRunningHandoff(hit);
									if (!hit.waitOnly) return false;
								}
								if (session.workspace.sourceChanges?.()?.uncertain)
									return failRunningHandoff({ reason: "input_changed" }), false;
								stopLiveHandoffWatch ??= watchLiveAdoptability(
									() => !session.signal.aborted && !work.signal.aborted,
									async () => {
										const liveHit = await probeSelfUnadoptable(true);
										if (liveHit) return failRunningHandoff(liveHit), !liveHit.waitOnly;
										if (session.workspace.sourceChanges?.()?.uncertain)
											return failRunningHandoff({ reason: "input_changed" }), true;
										return false;
									},
									undefined,
									{ ignoreForeground: true },
								);
								return advance();
							});
						const releaseAdvance = advancing();
						releaseRunning = () => {
							probeStopped = true;
							stopLiveHandoffWatch?.();
							stopLiveHandoffWatch = undefined;
							if (session.rootProbe === probeSelfUnadoptable) session.rootProbe = undefined;
							releaseAdvance();
						};
						let launchArgv: readonly [string, ...string[]] | undefined;
						if (!domain) {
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
							const specPath = path.join(session.processRoot, `ns-spec-${requestID}.bin`);
							const homeDir = resolveUserHomeDir(request.environment);
							const sockets = [
								...new Set([
									ready.collector.socket,
									session.boundary.endpoint,
									...(channel ? [channel.socket] : []),
								]),
							];
							const writables = [
								...new Set([
									session.sourceRoot,
									...(homeDir ? [homeDir] : []),
									"/tmp",
									"/var/tmp",
									...speculativeConfig().processReuse.stableDevices,
									...sockets,
								]),
							];
							await writeNamespaceSpecFile(specPath, {
								sourceRoot: session.sourceRoot,
								sandboxRoot: session.workspace.sandboxRoot,
								gitDirectory: session.gitDirectory,
								metadataImage: session.workspace.metadataImage,
								privateUpper: privateUpper(session),
								privateWork: session.kernelMountNs.privateWork,
								tmpStage: session.kernelMountNs.tmpStage,
								homeDir,
								maxProcesses: speculativeConfig().processReuse.maxProcesses,
								sockets,
								deniedPaths: session.deniedPaths,
								cwd: logicalCwd,
								writables,
							});
							launchArgv = [
								ready.dispatcher,
								"--output-channel=3",
								...session.domain.launchNamespace(specPath, execArgs),
							];
						}
						const processStarted = performance.now();
						const ownershipSettled = Promise.withResolvers<void>();
						resolveOwnership = ownershipSettled.resolve;
						writer = {
							channel,
							id: `${session.token}:${requestID}`,
							owner: session.token,
							order: ++sessionWriterSequence,
							startedAt: Date.now(),
							trace: { kind: "traced", tail },
							ownershipReady: ownershipSettled.promise,
							...(domain ? { pid: domain.pid } : {}),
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
										let ephemeralPaths: Set<string> | undefined;
										const fsExcludes = speculativeConfig().filesystem.excludes;
										const sourcePrefix = session.sourceRoot === "/" ? "/" : `${session.sourceRoot}/`;
										const sandboxPrefix =
											session.workspace.sandboxRoot === "/" ? "/" : `${session.workspace.sandboxRoot}/`;
										const isEphemeralCandidate = (raw: string): boolean => {
											const relSandbox = relativeUnderNormalizedRoot(session.workspace.sandboxRoot, sandboxPrefix, raw);
											if (relSandbox !== undefined) return hasExcludedSegment(relSandbox, fsExcludes);
											const relSource = relativeUnderNormalizedRoot(session.sourceRoot, sourcePrefix, raw);
											if (relSource !== undefined) return hasExcludedSegment(relSource, fsExcludes);
											return true;
										};
										const snap = await tail.read();
										if (snap.writes.some((w) => w.paths?.some(isEphemeralCandidate))) {
											const candidates = await findEphemeralSubtreeWrites(
												snap,
												speculativeConfig().processReuse.stableDevices,
												domain ? { pid: domain.pid, start: 0 } : undefined,
												session.signal,
												isEphemeralCandidate,
											);
											if (candidates?.size) {
												const upperRoot = privateUpper(session);
												let allAbsent = true;
												for (const target of candidates) {
													if (candidates.has(path.posix.dirname(target))) continue;
													const checkPaths: string[] = [target];
													const liveOverlay = !session.kernelMountNs.reconciled
														? resolvePrivateOverlay(session.kernelMountNs.mounts, target)
														: undefined;
													if (liveOverlay) {
														const relFromRoot = target.replace(/^\/+/, "");
														if (relFromRoot) checkPaths.push(path.join(upperRoot, relFromRoot));
														checkPaths.push(path.join(liveOverlay.overlay.upperDir, liveOverlay.relative));
													} else if (pathContains(session.workspace.sandboxRoot, target)) {
														checkPaths.push(
															path.join(session.sourceRoot, path.posix.relative(session.workspace.sandboxRoot, target)),
														);
													} else if (pathContains(session.sourceRoot, target)) {
														checkPaths.push(
															path.join(session.workspace.sandboxRoot, path.posix.relative(session.sourceRoot, target)),
														);
													} else {
														const relFromRoot = target.replace(/^\/+/, "");
														if (relFromRoot) checkPaths.push(path.join(upperRoot, relFromRoot));
													}
													for (const checkPath of checkPaths) {
														try {
															const st = lstatSync(checkPath, { bigint: true });
															if (st.isCharacterDevice() && st.rdev === 0n) continue;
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
												if (allAbsent) ephemeralPaths = candidates;
											}
										}
										return observeExecution(tail, image, logicalCwd, {
											platformFingerprint: observedPrototype.platformFingerprint,
											scheduling: domain ? domain.scheduling : session.scheduling,
											controlledSocket: channel?.socket,
											launchPath,
											brokeredWrites: (pid) => brokeredWrites(session, pid, writer),
											privateUpper: privateUpper(session),
											dispatcherSocket: session.boundary.endpoint,
											...(ephemeralPaths?.size ? { ephemeralPaths } : {}),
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
											...(session.gitDirectory ? { externalRoots: [session.gitDirectory] } : {}),
											hermeticNetwork: true,
										});
									})();
						const checkAborted = () => {
							if (session.signal.aborted || (outlet && work.signal.aborted)) throw new Error("aborted");
						};
						const drainSignal = AbortSignal.any([session.signal, work.signal]);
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
										decide: (held) => this.dispatchHeld(session, writer!, held),
									},
									() =>
										runSpawn(launchArgv!, {
											held: true,
											onSpawn: (child) => {
												rootPid = child.pid;
												session.kernelMountNs.rootPid = child.pid;
												session.kernelMountNs.rootLaunchPath = launchPath;
												session.kernelMountNs.rootShellContinued = false;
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
							checkAborted();
						}
						if (!domain && outputEndpoints) {
							session.outputs.nested.delete(outputEndpoints);
							checkAborted();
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
						checkAborted();
						await waitForForegroundDrain(drainSignal);
						await this.waitForBackgroundTurn(session, drainSignal);
						checkAborted();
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
												markSessionUnadoptable(session, reason, { transient: transientLockOnly });
										}
									}
								},
								() => undefined,
							);
							const rootPrefixes = [session.workspace.sandboxRoot, session.sourceRoot].map((root) =>
								root.length > 1 && root.endsWith("/") ? root.slice(0, -1) : root,
							);
							const own = writer!;
							// Keep raw workspace-relative segments intact so symlink expansion precedes `..` resolution.
							const named = (target: string): string | undefined => {
								for (const root of rootPrefixes) {
									if (target === root) return "";
									if (target.startsWith(`${root}/`)) return target.slice(root.length + 1);
								}
								return undefined;
							};
							const closedWriterPids = (obs: ExecutionObservation) =>
								obs.complete &&
								!obs.taints.some((taint) =>
									["network", "ipc", "unsupported_syscall"].includes(taint),
								)
									? obs.pids
									: undefined;
							const buildObservedMap = (observation: ExecutionObservation) => {
								const openedNames = new Set((observation.opened ?? []).flatMap((target) => named(target) ?? []));
								const observedMap = new Map<string, WorkspaceObservedAccess>();
								for (const item of observation.paths) {
									const name = named(item.path);
									if (name === undefined) continue;
									const isListed = "listed" in item && Boolean(item.listed);
									const follow =
										item.role === "metadata" ? item.followSymlinks : item.followSymlinks !== false;
									// Opened or listed descriptors can keep reading until exit; missing/unbounded records fall back to endedAt.
									const rawAt = observation.observedAt?.get(name);
									const at =
										openedNames.has(name) || isListed || rawAt === undefined || !Number.isFinite(rawAt)
											? own.endedAt!
											: rawAt;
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
									const ownStructuralIncomplete = observation.incompleteReasons.filter(
										(reason) => !OUTPUT_CAPTURE_INCOMPLETE_REASONS.has(reason),
									);
									const ownOutputOnly =
										observation.incompleteReasons.length > 0 && ownStructuralIncomplete.length === 0;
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
											markSessionUnadoptable(session, `top_evidence:mutable:excluded_write:ownership:${excludedWorkspaceWrite}`);
									}
									const skipContent =
										ownBlocking.length > 0 ||
										Boolean(excludedWorkspaceWrite) ||
										(outlet && !session.adoptable);
									const owned = writerOwnership(session, [own, ...descendants]);
									return owned && skipContent ? { ...owned, skipContent: true } : owned;
								});
							const captures = [transaction.finish(ownership, drainSignal), observing] as const;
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
							try {
							own.pids ??= observation.pids;
							own.closedPids ??= closedWriterPids(observation);
							own.written ??= observation.written ?? [];
							own.workspaceWrites ??= observation.workspaceWrites ?? [];
							own.observed ??= buildObservedMap(observation);
							own.external = observation.external ?? [];
							ownershipSettled.resolve();
							const structuralIncomplete = observation.incompleteReasons.filter(
								(reason) => !OUTPUT_CAPTURE_INCOMPLETE_REASONS.has(reason),
							);
							const outputOnlyIncomplete =
								observation.incompleteReasons.length > 0 && structuralIncomplete.length === 0;
							if (observation.incompleteReasons.length) {
								this.setError(session, `trace:${observation.incompleteReasons.join(",")}`);
								if (outlet) {
									for (const reason of structuralIncomplete) {
										markSessionUnadoptable(session, `nested_trace:${reason}`);
									}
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
							if (!outlet && ownObservation.complete && !ownObservation.incompleteReasons.length)
								unattributed = ownObservation;
							if (!delta.complete) {
								stage = "transaction_capture";
								throw new Error(`workspace transaction is incomplete: ${delta.reason}`);
							}
							const { before, after } = delta;
							stage = "workspace_effects";
							const effects = delta.observationOnly
								? undefined
								: diffWorkspaceStructures(before, after, delta.changes, session.projection, delta.structureChanges);
							stage = "dependencies";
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
							checkAborted();
							const external = await privateCommits(
								session,
								own.startedAt,
								[own, ...(own.descendants ?? [])],
								privateBefore,
							);
							const accepted = acceptedReplayTaints();
							const earlyBlockingTaints = [
								...new Set(
									observed
										.flatMap((part) => part.taints)
										.filter((taint) => !accepted.includes(taint)),
								),
							];
							if (earlyBlockingTaints.length > 0) {
								// Wake any Actor waiting on this child handoff immediately rather than after dependency capture.
								this.handoffs.complete(weakKey, work);
								if (outlet) {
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
									const reason = `taint:${detail}`;
									if (session.invocation) markSessionUnadoptable(session, reason, { transient: transientLockOnly });
								}
							}
							if ((!outlet && earlyBlockingTaints.length > 0) || delta.observationOnly) {
								if ((effects && effects.effects.length) || (delta.observationOnly && delta.hasWrites) || external.changes.length)
									session.workspace.processCoverage?.observeWrite();
								if (!outlet && earlyBlockingTaints.length > 0) {
									this.add(session, "tainted");
									if (!session.metrics.lastError)
										this.setError(session, `tainted:${earlyBlockingTaints.join(",")}`);
								}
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
									if (effects!.effects.length || external.changes.length) coverage.observeWrite();
								}
								if (session.inputs) {
									const writtenSet = new Set(effects!.effects.map((effect) => effect.logicalPath));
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
									if (liveCandidates.length) await rememberLiveWorkspaceFiles(session, liveCandidates, signal);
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
							checkAborted();
							await waitForForegroundDrain(work.signal);
							await this.waitForBackgroundTurn(session, work.signal);
							checkAborted();
							const evidence = await captureDependencies(
								session,
								before,
								observed,
								effects!,
								external,
								sources.flatMap((child) => child.evidence ?? []),
								privateBefore,
								delta.resolvedTargets,
								collectWriterDependencyOrigins(sources),
								{ hostSince: runHostSince, allowLocalHostRecapture: !outlet, rootOwner: outlet ? "outlet" : undefined },
							);
							if (evidence.incompleteReasons.length) {
								this.setError(session, `evidence:${evidence.incompleteReasons.join(",")}`);
							}
							const taints = new Set<ProvenanceTaint>(evidence.taints);
							dependencyCertificate = {
								complete: evidence.complete,
								dependencies: evidence.dependencies,
								taints: [...taints],
							};
							checkAborted();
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
							const transferable =
								!outputOnlyIncomplete &&
								certificateReplayable(
									{
										prototype: observedPrototype,
										dependencyCertificate: dependencyCertificate!,
										result: {
											replayProfile: "buffered_noninteractive",
											streamMetadataObserved: observation.streamMetadataObserved,
											...(observation.outputStatusFlags ? { outputStatusFlags: observation.outputStatusFlags } : {}),
											observedProcessMs,
											journal: [],
											exit,
										},
									},
									acceptedReplayTaints(),
								);
							const finalizeExecution = async (
								publish?: (computation: ReturnType<typeof TimelineInterval.current>) => Promise<void>,
							) => {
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
								stage = "certificate";
								// A child can read or race with an outer private file. Its enclosing command can still prove the combined
								// transaction from its own prestate even when this child, considered alone, could not.
								if (!outlet && !evidence.sourceComplete && ownObservation.complete)
									own.observation = ownObservation;
								else if (outlet || transferable) {
									own.evidence = dependencyCertificate;
									own.evidenceOrigins = evidence.dependencyOrigins;
									if (!evidence.complete) {
										own.incompleteReason =
											evidence.incompleteReasons[0] ??
											sources.find((child) => child.incompleteReason)?.incompleteReason ??
											(evidence.taints.includes("trace_incomplete") ? "trace_incomplete" : undefined);
									}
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
								if (publish) await publish(computation);
								else this.handoffs.complete(weakKey, work);
								const { streams: _streams, imageSource: _imageSource, domainContext: _domainContext, ...invocation } = request;
								const binding =
									!outlet &&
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
								if (binding) session.executionBindings.set(requestID, binding);
								if (!outlet) {
									// A sealed frontier or input seed remains useful even when its result cannot enter history.
									reusable = transferable;
									if (reusable) session.preparedResults++;
								}
							};
							if (!replayedDescendant && transferable) {
								stage = "artifacts";
								await this.store.withPublication(async () => {
									const journal: OrderedEffectEvent[] = [];
									for (const { logicalPath, change } of [
										...effects!.effects,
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
												return change[side]
													? {
															kind: "symlink",
															target: change[side]!.target,
															targetDigest: change[side]!.targetDigest,
														}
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
											...(change.kind !== "directory" && change.kind !== "symlink" ? projectFileMutation(change) : {}),
										});
									}
									await this.appendOutputJournal(journal, outcome!.output);
									await finalizeExecution(async (computation) => {
										const result: ProcessResultRecord = {
											replayProfile: "buffered_noninteractive",
											streamMetadataObserved: observation.streamMetadataObserved,
											...(observation.outputStatusFlags ? { outputStatusFlags: observation.outputStatusFlags } : {}),
											observedProcessMs,
											journal,
											exit,
											computation: TimelineInterval.serialize(computation),
										};
										const input: import("./provenance-certificate.ts").ProcessCertificateInput = {
											prototype: observedPrototype,
											producer: outlet ? session.producer : session.nestedProducer,
											dependencyCertificate: dependencyCertificate!,
											result,
										};
										const sealed = sealProcessCertificate(input);
										if (this.recordObservedStability(commandKey, sealed)) {
											const byteStreamSealed = this.projectedCertificate(sealed, "byteStream", true);
											const silentStderrSealed = this.projectedCertificate(sealed, "silentStderr", true);
											stage = "handoff_registration";
											const publishedLive = await this.handoffs.publish(
												weakKey,
												work,
												input,
												computation,
												undefined,
												undefined,
												sealed,
												byteStreamSealed,
												silentStderrSealed,
											);
											if (this.unstableCommands.has(commandKey)) {
												this.handoffs.retireCommand(commandKey);
											} else {
												if (publishedLive) {
													this.add(session, outlet ? "wholeCommandPublished" : "published");
													this.syncHeldExecFilter();
												}
												if (speculativeConfig().processReuse.persistCompletedCertificates) {
													const persisted = silentStderrSealed ?? byteStreamSealed ?? sealed;
													const refs = referencedArtifacts(persisted);
													let retained = refs.length === 0;
													const currentCapture = this.store.artifacts.currentCapture();
													if (!retained && currentCapture) {
														const pendingArtifacts = (session.pendingArtifacts ??= new ArtifactReadView(
															this.store.artifacts,
															{ maxStoredBytes: this.store.limits.maxBytes, maxOpenChunks: 0 },
														));
														retained = await pendingArtifacts
															.restore(refs, currentCapture, session.signal)
															.catch(() => false);
													}
													if (retained && !this.unstableCommands.has(commandKey))
														session.pendingCertificates.set(persisted.id, { commandKey, certificate: persisted });
												}
											}
										} else {
											this.handoffs.complete(weakKey, work);
										}
									});
								}, true);
							} else {
								await finalizeExecution();
							}
							}
							} finally {
								if (delta.complete) delta.release?.();
							}
						} catch (error) {
							// The process already ran. Certificate failure must never cause dispatcher fallback/re-execution.
							const detail = failureDetail(error);
							if (!outlet || !session.incompleteReasons.size)
								this.setError(session, `post_execution_capture:${detail}`);
							// Its command captures the effects whole: what it observed joins the command's evidence, measured from the command's start.
							if (unattributed?.complete && !unattributed.incompleteReasons.length)
								writer!.observation = unattributed;
							else markSessionUnadoptable(session, `nested_capture:${detail}`);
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
						await activeProbe;
						const durationMs = Math.max(0, performance.now() - started);
						if (!outlet) this.add(session, "executionMs", durationMs);
						if (!transactionFinishing)
							await transaction.abort(stage === "capture" ? true : undefined).catch(() => undefined);
						if (writer) {
							writer.endedAt ??= Date.now();
							if (writer.trace.kind === "traced") {
								const activeTail = writer.trace.tail;
								if (session.signal.aborted || (outlet && work.signal.aborted)) {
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
			commitEffects: () =>
				replayFilesystemEffects(
					options.workspace ?? this.replayWorkspace,
					this.store,
					artifacts,
					certificate.result.journal,
					projection,
					options.privateStorage,
					{
						externalRoots,
						verifyUnderLocks: () => (validate() ? undefined : "replay_inputs_changed"),
					},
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
		const keys = [exactKey, ...(bytesKey ? [bytesKey] : []), ...(silentKey ? [silentKey] : [])];
		const commandKey = options?.commandKey ?? processCommandKey(prototype.executablePath, prototype.argvDigest);
		return this.plan(keys, prototype.executablePath, projection, accept, { ...options, commandKey });
	}
	private async plan(
		weakKeys: readonly Sha256Digest[],
		executablePath: string,
		projection: ExecutionPathProjection,
		acceptProducer: (producer: ProcessProducerProof) => boolean,
		{
			commandKey,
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
			commandKey?: string;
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
		if (!weakKeys.length || (commandKey && this.unstableCommands.has(commandKey))) return;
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
							collectProofs: Boolean(proof),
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
				this.add(session, metric, value);
			}
			if (plan.kind === "miss" && plan.lookup.candidateCertificates > 0) {
				const detail = `reuse_miss:${plan.reasons.join(",")}${plan.indeterminateReasons?.length ? `(${plan.indeterminateReasons.join(",")})` : ""}${plan.changedDependencies?.length ? `:${plan.changedDependencies.join(",")}` : ""}`;
				if (session) this.setError(session, detail);
				else this.setError(undefined, `actor_${detail}`);
			}
			if (plan.kind === "miss") return;
			if (
				session &&
				!session.kernelMountNs.reconciled &&
				plan.certificate.result.journal.some(
					(event) =>
						event.kind === "workspace" &&
						resolvePrivateOverlay(session.kernelMountNs.mounts, event.path) !== undefined,
				)
			) {
				await plan.artifacts.dispose();
				return;
			}
			const isStable = () => !commandKey || !this.unstableCommands.has(commandKey);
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
			if (!skipInitialValidate && !validate()) {
				this.setError(session, isStable() ? `input_admission:${proof?.reason}` : "unstable_command");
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
							...(decision.commit ? { commit: AsyncLocalStorage.bind(decision.commit) } : {}),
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
				const weakKey = processWeakKey(prototype);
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
			const weakKeys = [weakKey, ...(aliasKey ? [aliasKey] : []), ...(silentStderrKey ? [silentStderrKey] : [])];
			const continued = () => measured({
				kind: "continue",
				observeCompletion: (learning || completionRecorder) ? async (durationMs, clock) => {
					if (durationMs === undefined || process.signal?.aborted) return;
					recordLearnedBinding(prototype, durationMs);
					if (clock) await completionRecorder?.(process.pid, prototype, snapshot, installedStat, clock);
				} : undefined,
			});
			const commandKey = processCommandKey(prototype.executablePath, prototype.argvDigest);
			if (
				this.unstableCommands.has(commandKey) ||
				(!this.handoffs.mayHaveAnyKey(weakKeys) &&
					this.store.hasAnyWeakKeyFast(weakKeys, prototype.executablePath, process.signal) === false)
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
				scope,
				join: false,
				signal: process.signal,
				lookup: (live, excludedCertificates, artifacts, includeStore) =>
					this.plan(weakKeys, prototype.executablePath, projection, accepted, {
						commandKey,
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
function recordProcessDependency(session: ActiveSession, dependency: TimelineDependency, pid?: number) {
	if (pid !== undefined) processDependencyPIDs.set(dependency, pid);
	session.computations.push(dependency);
}
async function measureProcess<T>(session: ActiveSession, execute: () => Promise<T>, pid?: number) {
	const first = session.computations.length;
	const result = await TimelineInterval.measure(execute, () =>
		session.computations
			.slice(first)
			.filter((input) => pid === undefined || processDependencyPIDs.get(input) === pid),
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
const COVERAGE_INCOMPLETE_REASONS = new Set([
	"workspace_directory_not_materialized",
	"partial_workspace_write",
]);
function forwardRootEvidenceReason(
	session: ActiveSession,
	reason: string,
	owner: "outlet" | "session_seal",
	retryableCoverage = false,
): void {
	const transient = reason.startsWith("mutable:host_discontinuity:");
	if (owner === "outlet") {
		if (
			reason.startsWith("mutable:") ||
			reason.startsWith("denied:") ||
			reason.startsWith("external_write:")
		) {
			markSessionUnadoptable(session, `top_evidence:${reason}@outlet`, { transient });
		}
		return;
	}
	if (retryableCoverage && COVERAGE_INCOMPLETE_REASONS.has(reason)) {
		session.incompleteReasons.add(`top_evidence:${reason}`);
	} else {
		markSessionUnadoptable(session, `top_evidence:${reason}@session_seal`, { transient });
	}
}
function markSessionUnadoptable(
	session: ActiveSession,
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
function watchLiveAdoptability(
	active: () => boolean,
	probe: () => Promise<boolean>,
	signal?: AbortSignal,
	options?: { readonly ignoreForeground?: boolean },
): () => void {
	let stopped = !active();
	let checking = false;
	const tick = () => {
		if (stopped || checking || (!options?.ignoreForeground && hasForegroundWork()) || !active()) return;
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
	await waitForForegroundDrain(session.signal);
	const capture = await captureSessionInterval(session);
	session.sealing.topLevelEvidence = {
		complete: false,
		dependencies: [],
		taints: ["trace_incomplete"],
	};
	if (!capture.complete) {
		markSessionUnadoptable(session, `top_capture:${capture.reason}`);
		return [];
	}
	const effects = diffWorkspaceStructures(
		capture.before,
		capture.after,
		capture.changes,
		session.projection,
		capture.structureChanges,
	);
	if (!effects.complete) {
		markSessionUnadoptable(session, `top_effects:${effects.reason ?? "incomplete"}`);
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
			capture.resolvedTargets,
			collectWriterDependencyOrigins(writers),
			{ hostSince: session.sealing.hostSince, allowLocalHostRecapture: false, rootOwner: "session_seal" },
		);
		const firstSealIncomplete =
			evidence.incompleteReasons[0] ??
			writers.find((writer) => writer.evidence && !writer.evidence.complete && writer.incompleteReason)?.incompleteReason;
		if (!evidence.complete && session.incompleteReasons.size === 0 && firstSealIncomplete) {
			forwardRootEvidenceReason(
				session,
				firstSealIncomplete,
				"session_seal",
				Boolean(session.workspace.processCoverage?.plan()),
			);
		}
		session.sealing.topLevelEvidence = {
			complete: evidence.complete && session.incompleteReasons.size === 0,
			dependencies: evidence.dependencies,
			taints: evidence.taints,
		};
		session.sealing.dependencyOrigins = evidence.dependencyOrigins;
	} catch (error) {
		markSessionUnadoptable(session, `top_seal:${errorMessage(error)}`);
	}
	return committedChanges;
}
async function rememberLiveWorkspaceFiles(
	session: ActiveSession,
	candidates: readonly { readonly logical: string; readonly physical: string; readonly expectedDigest?: Sha256Digest }[],
	signal?: AbortSignal,
): Promise<void> {
	const files = session.inputs;
	const sourceIdentity = session.workspace.liveSourceIdentity;
	if (!files || !sourceIdentity || !candidates.length) return;
	const maxReadBytes = speculativeConfig().filesystem.maxReadBytes;
	await mapFilesystem(
		candidates,
		async ({ logical, physical, expectedDigest }) => {
			if (files.hasSeen(logical) || files.remainingEntries <= 0 || files.remainingBytes <= 0) return;
			try {
				const ovlStat = await lstat(physical, { bigint: true });
				const hostStat = sourceIdentity(ovlStat);
				if (!hostStat) return;
				const bytes = Number(hostStat.size);
				if (bytes > maxReadBytes || bytes > files.remainingBytes) return;
				const borrowed = await files.borrowDigest(logical, hostStat, files.contents);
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
					{ stat: hostStat, realPath: logical },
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
type HostBindingNode = { readonly dev: bigint; readonly ino: bigint };
type SessionHostWalkCache = Map<
	string,
	Promise<
		| {
				readonly value: DynamicDependency;
				readonly info: BigIntStats;
				readonly chain: readonly HostBindingNode[];
				readonly since: bigint;
		  }
		| undefined
	>
>;
function sameBindingChain(a: readonly HostBindingNode[], b: readonly HostBindingNode[]): boolean {
	if (a.length !== b.length) return false;
	for (let i = 0; i < a.length; i++) {
		if (a[i]!.dev !== b[i]!.dev || a[i]!.ino !== b[i]!.ino) return false;
	}
	return true;
}
function isQualifiedHostInputStat(info: BigIntStats, selfUid: bigint): boolean {
	return (
		(info.uid === 0n || info.uid === selfUid) &&
		((info.mode & 18n) === 0n || (info.isDirectory() && (info.mode & 0o1000n) !== 0n)) &&
		(info.isFile() || info.isDirectory())
	);
}
async function captureDependencies(
	session: ActiveSession,
	snapshot: WorkspaceStructureSnapshot,
	observations: readonly ExecutionObservation[],
	effects: WorkspaceTransactionDiff,
	external: Awaited<ReturnType<typeof privateCommits>>,
	runs: readonly DynamicDependencyCertificate[] = [],
	privateBefore?: PrivatePrestate,
	resolvedTargets?: ReadonlyMap<string, WorkspaceResolvedTarget>,
	childOrigins?: ReadonlyMap<string, string>,
	continuity: {
		readonly hostSince: bigint | undefined;
		readonly allowLocalHostRecapture?: boolean;
		readonly rootOwner?: "outlet" | "session_seal";
	} = { hostSince: session.sealing.hostSince, allowLocalHostRecapture: false },
) {
	if (!effects.complete) throw new Error(`workspace effects are incomplete: ${effects.reason}`);
	await using privateReads = FilesystemReadView.ambient();
	const hostReads = await (session.hostReads ??= FilesystemReadView.open());
	const processReuseCfg = speculativeConfig().processReuse;
	const volatilePaths = processReuseCfg.volatilePaths;
	const hasContentAddressed = processReuseCfg.contentAddressedPaths.length > 0;
	const objectCache: SessionHostWalkCache = (session.hostWalk ??= new Map());
	const captureSince = continuity.hostSince;
	const ignoreMissingOrDenied = (error: unknown) => {
		if (missing(error)) return undefined;
		const code = (error as NodeJS.ErrnoException | undefined)?.code;
		if (code === "EACCES" || code === "EPERM") return "denied" as const;
		throw error;
	};
	const hostEntry = sharedWalk((target: string) => captureFilesystemEntry(target, undefined, hostReads));
	// Per-call pathname qualification records current (dev, ino) bindings up to `/` without cross-call stale permissions.
	type QualifiedHostInput = {
		readonly entry: Awaited<ReturnType<typeof hostEntry>>;
		readonly chain: readonly HostBindingNode[];
	};
	const selfUid = BigInt(process.getuid?.() ?? -1);
	const capturedHostChains = new Map<string, ValidatedPathProof>();
	const walkInputWithChain: (target: string) => Promise<QualifiedHostInput | undefined> = sharedWalk(
		async (target: string): Promise<QualifiedHostInput | undefined> => {
			if (containsAnyFilesystemPath(volatilePaths, target)) return;
			const captured = await hostEntry(target).catch(ignoreMissingOrDenied);
			if (
				!captured ||
				captured === "denied" ||
				captured.link !== undefined ||
				!isQualifiedHostInputStat(captured.info, selfUid)
			)
				return;
			const node: HostBindingNode = { dev: captured.info.dev, ino: captured.info.ino };
			let qualified: QualifiedHostInput | undefined;
			if (target === path.dirname(target)) qualified = { entry: captured, chain: [node] };
			else {
				const parent = await walkInputWithChain(path.dirname(target));
				if (parent) qualified = { entry: captured, chain: [node, ...parent.chain] };
			}
			if (qualified) capturedHostChains.set(path.resolve(target), { kind: "object", chain: qualified.chain });
			return qualified;
		},
	);
	const hostInput = async (target: string, _ancestor?: boolean) => (await walkInputWithChain(target))?.entry;
	const observed = observations.flatMap((part) => part.paths);
	const locks = observations.flatMap((part) => part.locks ?? []);
	const written = observations.flatMap((part) => part.written ?? []);
	// Original versions belong to the transaction; a later pathname is never its input source.
	const captureBefore = sharedWalk(
		async ([relative, listed]: readonly [string, boolean]) => {
			const structure = await workspaceInputEntry(snapshot, relative, { listed });
			if (!structure || structure.kind !== "file") return structure;
			const digest = await workspaceInputDigest(snapshot, relative);
			if (!digest) throw new Error(`transaction input version is unavailable: ${relative}`);
			return { ...structure, digest };
		},
		([relative, listed]) => `${listed ? 1 : 0}:${relative}`,
	);
	const before = (physicalPath: string, listed = false) => {
		const relative = relativeFilesystemPath(snapshot.root, physicalPath);
		return relative === undefined
			? Promise.reject(new Error(`workspace dependency escapes snapshot: ${physicalPath}`))
			: captureBefore([relative, listed]);
	};
	// A name it created itself depends only on having been free, not on everything else its directory held.
	const created = new Set(written.map((name) => path.resolve(session.workspace.sandboxRoot, name)));
	const parentWrites = new Set([...created].map((name) => path.dirname(name)));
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
	const dependencies = new Map<string, DynamicDependency | undefined>();
	const hostBacked = new Set<string>();
	const dependencyOrigins = new Map<string, string>();
	const noteOrigin = (dependency: DynamicDependency | undefined, origin: string) => {
		if (!dependency) return;
		const id = dynamicDependencyIdentity(dependency);
		const prev = dependencyOrigins.get(id);
		if (!prev) dependencyOrigins.set(id, origin);
		else if (!prev.split("+").includes(origin)) dependencyOrigins.set(id, `${prev}+${origin}`);
	};
	const taints = new Set<ProvenanceTaint>([...observations, ...runs].flatMap((part) => part.taints));
	const incompleteReasons = new Set<string>();
	const recordIncomplete = (reason: string) => {
		if (incompleteReasons.has(reason)) return;
		incompleteReasons.add(reason);
		if (continuity.rootOwner && !COVERAGE_INCOMPLETE_REASONS.has(reason)) {
			forwardRootEvidenceReason(session, reason, continuity.rootOwner);
		}
	};
	for (const part of observations) {
		for (const reason of part.incompleteReasons) recordIncomplete(reason);
	}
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
	const add = (dependency: DynamicDependency | undefined, reason = "dependency_unavailable") => {
		if (!dependency) {
			recordIncomplete(reason);
			return;
		}
		const identity = dynamicDependencyIdentity(dependency);
		const merged = mergeDynamicDependency(dependencies.get(identity), dependency);
		if (merged === "conflict") recordIncomplete(`dependency_changed_during_execution:${identity}`);
		else dependencies.set(identity, merged);
	};
	const addHost = (dependency: DynamicDependency | undefined, reason = "dependency_unavailable") => {
		add(dependency, reason);
		if (dependency) hostBacked.add(dynamicDependencyIdentity(dependency));
	};
	// Rebase owned inputs; metadata survives unless its private object vanished within this transaction.
	const selfOpenedOrListed = new Set<string>();
	const recordSelfOpened = (raw: string) => {
		const normalized = path.resolve(raw);
		selfOpenedOrListed.add(
			session.projection.isWorkspacePhysical(normalized)
				? session.projection.toLogical(normalized)
				: normalized,
		);
	};
	for (const observation of observations) {
		for (const target of observation.opened ?? []) recordSelfOpened(target);
		for (const input of observation.paths) {
			if (input.role !== "metadata" && input.listed) recordSelfOpened(input.path);
		}
	}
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
								pathContains(name, target) || pathContains(name, privateBackingPath(session, target)),
						)),
			)
		);
	};
	const vanishedPrivateObject = async (target: string) =>
		external.before.get(target)?.kind === "absence" &&
		!retainedExternal.has(target) &&
		(await privateObjectUnmoved(target));
	const sessionRelatimeMetaChanges = new Set(observations.flatMap((part) => part.relatimeMetadataChanges ?? []));
	const sessionNonRelatimeMetaChanges = new Set(
		observations.flatMap((part) => {
			const rt = new Set(part.relatimeMetadataChanges ?? []);
			return (part.metadataChanges ?? []).filter((name) => !rt.has(name));
		}),
	);
	const relatimeOnlyTargets = new Set<string>();
	for (const target of observations.flatMap((part) => part.metadataChanges ?? [])) {
		const special = classifyObservedSpecialPath(path.resolve(target));
		if (special) {
			if (special !== "ignored") taints.add(special);
			continue;
		}
		const resolvedTarget = path.resolve(target);
		if (
			sessionRelatimeMetaChanges.has(target) &&
			!sessionNonRelatimeMetaChanges.has(target) &&
			(selfOpenedOrListed.has(target) ||
				selfOpenedOrListed.has(resolvedTarget) ||
				(!pathContains(session.sourceRoot, resolvedTarget) && (await hostInput(resolvedTarget)) !== undefined))
		) {
			taints.add("clock");
			relatimeOnlyTargets.add(target);
			relatimeOnlyTargets.add(resolvedTarget);
			continue;
		}
		if (!(await vanishedPrivateObject(target))) {
			taints.add("mutable_input");
			recordIncomplete(`metadata_changed:${target}`);
		}
	}
	const matchesPreOrPostRelatime = (
		baseline: FilesystemObservationEvidence,
		dep: Extract<DynamicDependency, { kind: "metadata" }>,
		nonAtimeFields: readonly FilesystemObservationField[],
		observedAtimeNs?: bigint,
		observedNonAtimeDigest?: Sha256Digest,
	): boolean => {
		if (filesystemObservationDigest(baseline, dep.fields) === dep.digest) {
			return baseline.atimeNs <= baseline.mtimeNs || baseline.atimeNs <= baseline.ctimeNs;
		}
		if (
			observedAtimeNs === undefined ||
			observedAtimeNs === baseline.atimeNs ||
			observedNonAtimeDigest !== filesystemObservationDigest(baseline, nonAtimeFields)
		)
			return false;
		const earlier = observedAtimeNs < baseline.atimeNs ? observedAtimeNs : baseline.atimeNs;
		const later = observedAtimeNs > baseline.atimeNs ? observedAtimeNs : baseline.atimeNs;
		return (
			earlier <= baseline.mtimeNs ||
			earlier <= baseline.ctimeNs ||
			later - earlier >= 86_400_000_000_000n
		);
	};
	const stripRelatimeWithBaseline = (
		dep: Extract<DynamicDependency, { kind: "metadata" }>,
		baseline: FilesystemObservationEvidence | undefined,
		observedAtimeNs?: bigint,
		observedNonAtimeDigest?: Sha256Digest,
		observedRelatimeArmed?: boolean,
	): Extract<DynamicDependency, { kind: "metadata" }> => {
		if (!selfOpenedOrListed.has(dep.path) && !relatimeOnlyTargets.has(dep.path)) return dep;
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
		return baseline && matchesPreOrPostRelatime(baseline, dep, nonAtimeFields, observedAtimeNs, observedNonAtimeDigest)
			? stripWith(filesystemObservationDigest(baseline, nonAtimeFields))
			: dep;
	};
	const workspaceMetadataBaseline = (entry: ReturnType<typeof snapshot.entries.get>, relative: string) =>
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
		if (
			(!selfOpenedOrListed.has(dep.path) && !relatimeOnlyTargets.has(dep.path)) ||
			!(dep.fields ?? FILESYSTEM_OBSERVATION_FIELDS).includes("atimeNs")
		)
			return dep;
		const baseline = observedRelatimeArmed && observedNonAtimeDigest ? undefined : (await hostInput(dep.path))?.info;
		return stripRelatimeWithBaseline(dep, baseline, observedAtimeNs, observedNonAtimeDigest, observedRelatimeArmed);
	};
	const stripWorkspaceAtime = (
		dep: Extract<DynamicDependency, { kind: "metadata" }>,
		entry: ReturnType<typeof snapshot.entries.get>,
		relative: string,
		observedAtimeNs?: bigint,
		observedNonAtimeDigest?: Sha256Digest,
		observedRelatimeArmed?: boolean,
	) =>
		stripRelatimeWithBaseline(
			dep,
			workspaceMetadataBaseline(entry, relative),
			observedAtimeNs,
			observedNonAtimeDigest,
			observedRelatimeArmed,
		);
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
			const mount = privateBefore?.overlayVersions
				? resolveSessionMount(privateBefore.mounts, meta.path)
				: undefined;
			const isPrivateMountRoot = mount?.kind === "private" && meta.path === mount.mountPath;
			// Private mount roots project host lower metadata at NS_SETUP, so lower continuity must span from session projection start.
			const since = isPrivateMountRoot
				? session.sealing.privateSince
				: (privateBefore?.startedAt ?? session.sealing.privateSince);
			if (!since) return undefined;
			if (privateBefore) {
				if (privateBefore.deletedAtOrUnder(meta.path)) return "private_preimage";
				if (isPrivateMountRoot) {
					const overlayCaptured = privateBefore.overlayVersions!.get(mount);
					const rootEntry = overlayCaptured?.entries.get("");
					if (
						!overlayCaptured?.snapshot.complete ||
						overlayCaptured.entries.size !== 1 ||
						!rootEntry ||
						!mount.initialUpperStat ||
						!sameDirRootMetadata(rootEntry.captured.info, mount.initialUpperStat)
					)
						return "private_preimage";
					if (privateBefore.versions) {
						if (!privateBefore.versions.snapshot.complete) return "private_preimage";
						const genericRel = meta.path.slice(1);
						const genericPrefix = genericRel ? `${genericRel}/` : "";
						if (
							privateBefore.versions.entries.has(genericRel) ||
							[...privateBefore.versions.entries.keys()].some((entry) =>
								genericPrefix ? entry.startsWith(genericPrefix) : entry.length > 0,
							)
						)
							return "private_preimage";
					}
				} else {
					const preSource = privatePrestateSource(privateBefore, meta.path);
					if (!preSource.captured?.snapshot.complete) return "private_preimage";
					const prefix = preSource.relative ? `${preSource.relative}/` : "";
					if (
						preSource.captured.entries.has(preSource.relative) ||
						[...preSource.captured.entries.keys()].some((entry) =>
							prefix ? entry.startsWith(prefix) : entry.length > 0,
						)
					)
						return "private_preimage";
				}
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
		const relative = physical && relativeFilesystemPath(snapshot.root, physical);
		if (!physical || relative === undefined) return undefined;
		const entry = await workspaceInputEntry(snapshot, relative, { listed: false });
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
			const relative = physical && relativeFilesystemPath(snapshot.root, physical);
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
						(!selfOpenedOrListed.has(dependency.path) && !relatimeOnlyTargets.has(dependency.path))
					) {
						noteOrigin(dependency, !fields.includes("atimeNs") ? "observer_non_atime" : "traced");
						return { dep: dependency, host: false };
					}
				}
			}
			const entry = await workspaceInputEntry(snapshot, relative, {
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
						const up = relativeFilesystemPath(snapshot.root, path.dirname(physical));
						const parent =
							up === undefined ? undefined : await workspaceInputEntry(snapshot, up, { listed: true });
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
	type WalkLink = { readonly dep: DynamicDependency; readonly host: boolean };
	type WalkDirFrame =
		| {
				readonly kind: "directory";
				readonly path: string;
				readonly physical?: string;
				readonly repository: string;
				readonly capturedInfo?: BigIntStats;
		  }
		| {
				readonly kind: "missing";
				readonly path: string;
				readonly physical?: string;
				readonly repository: string;
		  };
	type WalkResult = {
		readonly path: string;
		readonly links: WalkLink[];
		readonly stack: readonly WalkDirFrame[];
		readonly hops: number;
		readonly hostComplete: boolean;
		readonly blocked?: true;
		readonly isFile?: boolean;
		readonly leafSymlink?: DynamicDependency;
		readonly leafSymlinkHost?: boolean;
	};
	const maxSymlinkDepth = speculativeConfig().filesystem.maxSymlinkDepth;
	const walk: (
		input: readonly [string, boolean, boolean?, boolean?],
	) => Promise<WalkResult | undefined> = sharedWalk(
		async ([logical, follow, absent = false, ancestor = false]: readonly [string, boolean, boolean?, boolean?]): Promise<
			WalkResult | undefined
		> => {
			let cursor: PosixPathCursor<WalkDirFrame>;
			let links: WalkLink[];
			let hostComplete: boolean;
			let leafIsFile = false;
			if (isNormalizedAbsolutePosix(logical)) {
				const sep = logical.lastIndexOf("/");
				if (sep > 0) {
					const parent = await walk([logical.slice(0, sep), true, false, true]);
					if (!parent) return undefined;
					if (parent.blocked || parent.isFile)
						return {
							path: parent.path,
							links: parent.links,
							stack: parent.stack,
							hops: parent.hops,
							hostComplete: parent.hostComplete,
							blocked: true as const,
						};
					cursor = new PosixPathCursor<WalkDirFrame>(logical.slice(sep + 1), parent.path, parent.stack, parent.hops);
					links = parent.links.length ? [...parent.links] : [];
					hostComplete = parent.hostComplete;
				} else {
					cursor = new PosixPathCursor<WalkDirFrame>(logical.slice(1), "/");
					links = [];
					hostComplete = true;
				}
			} else {
				cursor = new PosixPathCursor<WalkDirFrame>(logical, "/");
				links = [];
				hostComplete = true;
			}
			for (let segment = cursor.next(); segment !== undefined; segment = cursor.next()) {
				if (segment === "..") {
					const { popped, atRoot } = cursor.ascend();
					leafIsFile = false;
					if (atRoot) continue;
					if (!popped) return undefined;
					if (popped.kind === "directory") {
						const dep = popped.physical
							? await workspaceDependency(popped.physical, popped.repository, "input", false, false)
							: popped.capturedInfo
								? ({
										kind: "directory",
										path: popped.path,
										metadataDigest: filesystemMetadataDigest(popped.capturedInfo),
									} as const)
								: undefined;
						if (dep?.kind !== "directory") return undefined;
						links.push({ dep, host: !popped.physical });
					} else {
						if (!absent) return undefined;
						const dep = popped.physical
							? await workspaceDependency(popped.physical, popped.repository, "input", false, true)
							: await captureDirectoryDependency(popped.path, popped.path, false, [], false, undefined, hostReads).catch(
									(error) =>
										missing(error)
											? captureAbsenceDependency(
													privateBackingPath(session, popped.path),
													popped.path,
													false,
													[],
													undefined,
													privateReads,
												)
											: undefined,
								);
						if (
							dep?.kind !== "directory" &&
							(dep?.kind !== "absence" || created.has(popped.physical ?? popped.path) || own.has(popped.path))
						)
							return undefined;
						links.push({ dep, host: !popped.physical });
					}
					continue;
				}
				let next = cursor.current === "/" ? `/${segment}` : `${cursor.current}/${segment}`;
				if (coverage) cover(next, false);
				// The repository is the workspace's own, mounted read-only (also when reached through the overlay): the host walk captures it.
				const repository = session.projection.isWorkspacePhysical(next)
					? session.projection.toLogical(next)
					: next;
				const mountView = pathContains(session.sourceRoot, repository)
					? resolveWorkspaceMountView(session, repository)
					: undefined;
				if (mountView?.kind === "opaque") return undefined;
				if (mountView?.kind === "host" || mountView?.kind === "excluded_absent") next = repository;
				const physical = mountView?.kind === "workspace" ? mountView.path : undefined;
				const captured =
					!physical && !containsAnyFilesystemPath(volatilePaths, next)
						? await hostEntry(next).catch((error: unknown) => {
								if (missing(error)) return undefined;
								const code = (error as NodeJS.ErrnoException | undefined)?.code;
								if (code === "EACCES" || code === "EPERM") return "denied" as const;
								throw error;
							})
						: undefined;
				if (captured === "denied") return undefined;
				const entry = physical
					? await workspaceInputEntry(snapshot, relativeFilesystemPath(snapshot.root, physical)!, { listed: false })
					: captured?.link !== undefined
						? { kind: "symlink", target: captured.link }
						: captured?.info.isDirectory()
							? { kind: "directory" }
							: captured?.info.isFile()
								? { kind: "file" }
								: undefined;
				if (captured?.info.isDirectory())
					hostComplete &&= !!(await hostInput(next, ancestor || cursor.pending.length > 0));
				if (entry?.kind === "file" && (cursor.pending.length > 0 || cursor.requireDir))
					return { path: next, links, stack: cursor.stack, hops: cursor.hops, hostComplete, blocked: true as const };
				if (entry?.kind !== "symlink" || !cursor.shouldFollowLeaf(follow)) {
					if (entry?.kind === "symlink" && !cursor.shouldFollowLeaf(follow)) {
						if (captured)
							hostComplete &&=
								(captured.info.uid === 0n || captured.info.uid === BigInt(process.getuid?.() ?? -1)) &&
								!!(await hostInput(path.dirname(next), true));
						const logicalLink = session.projection.isWorkspacePhysical(next)
							? session.projection.toLogical(next)
							: next;
						return {
							path: next,
							links,
							stack: cursor.stack,
							hops: cursor.hops,
							hostComplete,
							leafSymlink: {
								kind: "symlink",
								path: logicalLink,
								target: entry.target!,
								targetDigest: sha256Digest(entry.target!),
							},
							leafSymlinkHost: !physical,
						};
					}
					if (entry?.kind === "directory") {
						cursor.enter(next, {
							kind: "directory",
							path: next,
							physical,
							repository,
							capturedInfo: captured?.info,
						});
						leafIsFile = false;
					} else if (entry?.kind === "file") {
						cursor.current = next;
						leafIsFile = true;
					} else {
						cursor.enter(next, { kind: "missing", path: next, physical, repository });
						leafIsFile = false;
					}
					continue;
				}
				if (captured)
					hostComplete &&=
						(captured.info.uid === 0n || captured.info.uid === BigInt(process.getuid?.() ?? -1)) &&
						!!(await hostInput(path.dirname(next), true));
				const target = entry.target!;
				if (!cursor.follow(target, maxSymlinkDepth)) return undefined;
				links.push({
					dep: {
						kind: "symlink",
						path: physical ? repository : next,
						target,
						targetDigest: sha256Digest(target),
					},
					host: !physical,
				});
				leafIsFile = false;
			}
			return { path: cursor.current, links, stack: cursor.stack, hops: cursor.hops, hostComplete, isFile: leafIsFile };
		},
		([logical, follow, absent, ancestor]) => `${follow ? 1 : 0}${absent ? 1 : 0}${ancestor ? 1 : 0}:${logical}`,
	);
	const own = new Set(external.before.keys());
	// A lock on a file it made itself no one else could have held; resolve through the same mount view as all other inputs.
	for (const lock of locks) {
		const walked = await walk([lock.path, true, false]);
		if (!walked || walked.blocked) {
			add(undefined, `pathname_walk:${lock.path}`);
			continue;
		}
		for (const link of walked.links) {
			if (link.host) addHost(link.dep);
			else add(link.dep);
		}
		if (containsAnyFilesystemPath(session.deniedPaths, walked.path)) {
			taints.add("escaped_sandbox");
			recordIncomplete(`denied:${walked.path}`);
			continue;
		}
		const repository = session.projection.isWorkspacePhysical(walked.path)
			? session.projection.toLogical(walked.path)
			: walked.path;
		const mountView = resolveWorkspaceMountView(session, repository);
		if (mountView.kind === "opaque") {
			add(undefined, `pathname_walk:${lock.path}`);
			continue;
		}
		if (mountView.kind === "workspace") {
			if (await before(mountView.path)) add({ kind: "lock", path: repository, exclusive: lock.exclusive });
			continue;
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
			continue;
		}
		if (isPrivateShadowed(target)) {
			if (privateEntry(privateBefore, target)) add(dep);
			continue;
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
	}
	for (const port of new Set(observations.flatMap((part) => part.hermeticFixedPorts ?? []))) {
		add({ kind: "free_port", path: `/proc/net/port/${port}`, port });
	}
	const pending = [...observed];
	if (resolvedTargets?.size) {
		const rootPrefixes = [session.workspace.sandboxRoot, session.sourceRoot].map((root) =>
			root.length > 1 && root.endsWith("/") ? root.slice(0, -1) : root,
		);
		const rawRelOf = (target: string): string | undefined => {
			for (const root of rootPrefixes) {
				if (target === root) return "";
				if (target.startsWith(`${root}/`)) return target.slice(root.length + 1);
			}
			return undefined;
		};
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
	const seenImages = new Set<string>();
	const hostPaths = new Map<
		string,
		{
			physical: string;
			role: DependencyRole;
			listed: boolean;
			absent: boolean;
			safe: boolean;
		}
	>();
	const afterWriteMetadataTargets = new Map<string, Extract<DynamicDependency, { kind: "metadata" }>>();
	const liveInputCandidates: { readonly logical: string; readonly physical: string; readonly expectedDigest: Sha256Digest }[] = [];
	const seenLiveInputs = new Set<string>();
	while (pending.length) {
		const wave = pending.splice(0, pending.length);
		const walkedWave = await mapFilesystem(wave, async (item) => {
			const absent = item.role !== "metadata" && item.lookupFailure === "ENOENT";
			const follow = item.role === "metadata" ? item.followSymlinks : item.followSymlinks !== false;
			const parents = item.path.split("/").includes("..");
			// Metadata already contains the returned ABI fields; only `..` needs a normalized-lookup comparison.
			const walked: WalkResult | undefined =
				item.role === "metadata" && !parents && !coverage
					? {
							path: path.posix.normalize(item.path),
							links: [] as WalkLink[],
							stack: [] as WalkDirFrame[],
							hops: 0,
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
			if (contentAddressed)
				return {
					...entry,
					status: "content_addressed" as const,
					contentAddressed,
					host: !session.projection.isWorkspacePhysical(physical),
				};
			// What it wrote outside the workspace rests on its effects' baselines in `external.before`.
			if (own.has(physical) && item.role !== "metadata") return { ...entry, status: "skip" as const };
			const special = classifyObservedSpecialPath(observedPath, processReuseCfg, item.role !== "metadata");
			if (special) return { ...entry, status: "special" as const, special };
			if (item.role === "metadata") {
				const { role, path: _path, afterWrite, atimeNs, nonAtimeDigest, relatimeArmed, ...metadata } = item;
				const dependency = {
					...metadata,
					kind: role,
					path: session.projection.isWorkspacePhysical(physical)
						? session.projection.toLogical(physical)
						: slash(physical),
				};
				const started = await atStart(dependency);
				let input = started.dep;
				if (input?.kind === "metadata" && input.digest === dependency.digest && atimeNs !== undefined && nonAtimeDigest !== undefined) {
					const depPhysical = session.projection.toPhysical(input.path);
					const rel = depPhysical && relativeFilesystemPath(snapshot.root, depPhysical);
					if (
						depPhysical &&
						rel !== undefined &&
						!hasExcludedSegment(rel, session.workspace.observationExcludes)
					) {
						const relEntry = relatimeArmed ? undefined : await workspaceInputEntry(snapshot, rel, { listed: false });
						input = stripWorkspaceAtime(input, relEntry, rel, atimeNs, nonAtimeDigest, relatimeArmed);
					} else {
						input = await stripExternalAtime(input, atimeNs, nonAtimeDigest, relatimeArmed);
					}
				}
				return { ...entry, status: "metadata" as const, dependency, input, inputHost: started.host, afterWrite };
			}
			const wsDep = session.projection.isWorkspacePhysical(physical)
				? await workspaceDependency(physical, session.projection.toLogical(physical), item.role, !!item.listed, entry.absent)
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
			for (const link of walked!.links) {
				if (link.host) addHost(link.dep);
				else add(link.dep);
			}
			if (res.status === "denied") {
				taints.add("escaped_sandbox");
				recordIncomplete(`denied:${res.observedPath}`);
				continue;
			}
			if (res.status === "content_addressed") {
				if (res.host) addHost(res.contentAddressed);
				else add(res.contentAddressed);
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
						afterWriteMetadataTargets.set(identity, res.dependency);
					}
				} else if (res.inputHost) addHost(res.input);
				else add(res.input);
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
				if (res.wsDep?.kind === "file" && session.inputs) {
					const original = session.workspace.baselineFile?.(path.relative(session.sourceRoot, logical));
					if (original && contentDigest(original.content) === res.wsDep.contentDigest) {
						session.inputs.remember(logical, original);
					} else if (
						!original &&
						session.workspace.liveSourceIdentity &&
						!changed.has(logical) &&
						!seenLiveInputs.has(logical)
					) {
						seenLiveInputs.add(logical);
						liveInputCandidates.push({ logical, physical, expectedDigest: res.wsDep.contentDigest });
					}
				}
				continue;
			}
			if (walked!.leafSymlink) {
				if (walked!.hostComplete) {
					if (walked!.leafSymlinkHost) addHost(walked!.leafSymlink);
					else add(walked!.leafSymlink);
				} else add(undefined, `mutable:link:${physical}`);
				continue;
			}
			if (!listed && containsAnyFilesystemPath(volatilePaths, physical)) {
				let isHostRegularFile = false;
				try {
					isHostRegularFile = lstatSync(physical, { bigint: true }).isFile();
				} catch {
					isHostRegularFile = false;
				}
				if (!isHostRegularFile) continue;
			}
			const key = `${role}\0${physical}`;
			const previous = hostPaths.get(key);
			hostPaths.set(key, {
				physical,
				role,
				listed: listed || !!previous?.listed,
				absent: absent && previous?.absent !== false,
				safe: previous?.safe !== false && walked!.hostComplete,
			});
		}
		if (newExecutables.length) {
			const interpreters = await mapFilesystem(newExecutables, (physical) => imageInterpreter(physical));
			for (const interpreter of interpreters)
				if (interpreter?.startsWith("/")) pending.push({ path: interpreter, role: "executable" });
		}
	}
	if (liveInputCandidates.length) await rememberLiveWorkspaceFiles(session, liveInputCandidates);
	// Capture independent external inputs concurrently, preserving trace order.
	{
		const remainingHostPaths = [...hostPaths.values()];
		const images = await privateInputImages(
			session,
			new Set(remainingHostPaths.map((item) => item.physical)),
			privateBefore,
		);
		const qualified = await mapFilesystem(
			remainingHostPaths,
			async (item) => {
				try {
					if (images.has(item.physical)) {
						return {
							item,
							kind: "private" as const,
							value: images
								.get(item.physical)
								?.map((dependency) => (dependency.kind === "file" ? { ...dependency, role: item.role } : dependency)),
						};
					}
					if (item.absent || !item.safe) {
						const dep = item.absent
							? await captureHostObjectDependency(item.physical, slash(item.physical), item.role, item.listed, undefined, hostReads)
							: undefined;
						return { item, kind: "direct" as const, value: dep && [dep] };
					}
					const current = await walkInputWithChain(item.physical);
					if (!current) return { item, kind: "direct" as const, value: undefined };
					const leafStrength: DependencyContinuityStrength =
						!item.listed && current.entry.info.isDirectory() ? "binding" : "non_atime";
					const cacheKey = `${item.role}\0${item.listed ? 1 : 0}\0${item.physical}`;
					const existing = objectCache.get(cacheKey);
					if (existing) {
						const cached = await existing;
						if (cached) {
							const chainMatch = sameBindingChain(cached.chain, current.chain);
							const leafMatch =
								leafStrength === "binding"
									? cached.info.isDirectory() &&
										filesystemMetadataDigest(cached.info) === filesystemMetadataDigest(current.entry.info)
									: sameFilesystemIdentity(cached.info, current.entry.info);
							return {
								item,
								kind: "cached_candidate" as const,
								cacheKey,
								current,
								cached,
								leafStrength,
								chainMatch,
								leafMatch,
							};
						}
					}
					return { item, kind: "miss" as const, cacheKey, current };
				} catch (error) {
					return { item, kind: "error" as const, error };
				}
			},
		);
		// Batch-verify original leaf + ancestor bindings of cached hostWalk entries before reusing digests.
		const changedBySince = new Map<bigint, ReadonlySet<string> | "unavailable">();
		const pendingChecks = new Map<
			bigint,
			Map<string, { readonly dev: bigint; readonly ino: bigint; contents: boolean; atime: boolean }>
		>();
		const checkSinceOf = (cachedSince: bigint): bigint =>
			!continuity.allowLocalHostRecapture && captureSince !== undefined && captureSince <= cachedSince
				? captureSince
				: cachedSince;
		for (const entry of qualified) {
			if (entry.kind !== "cached_candidate" || !entry.chainMatch || !entry.leafMatch) continue;
			const sinceKey = checkSinceOf(entry.cached.since);
			let bucket = pendingChecks.get(sinceKey);
			if (!bucket) pendingChecks.set(sinceKey, (bucket = new Map()));
			for (let i = 0; i < entry.cached.chain.length; i++) {
				const node = entry.cached.chain[i]!;
				const key = `${node.dev}:${node.ino}`;
				const prev = bucket.get(key);
				bucket.set(key, {
					dev: node.dev,
					ino: node.ino,
					contents: prev?.contents || (i === 0 && entry.leafStrength !== "binding"),
					atime: false,
				});
			}
		}
		for (const [sinceKey, bucket] of pendingChecks) {
			const res = session.domain.closed ? undefined : session.domain.changes(sinceKey, [...bucket.values()]);
			changedBySince.set(sinceKey, res ? res.objects : "unavailable");
		}
		const preparedHost = qualified.map((entry) => {
			if (entry.kind !== "cached_candidate") return entry;
			const okMatch = entry.chainMatch && entry.leafMatch;
			const check = okMatch ? changedBySince.get(checkSinceOf(entry.cached.since)) : "unavailable";
			if (
				okMatch &&
				check !== undefined &&
				check !== "unavailable" &&
				!entry.cached.chain.some((node) => check.has(`${node.dev}:${node.ino}`))
			) {
				return { kind: "cached_hit" as const, item: entry.item, value: [entry.cached.value] };
			}
			const stage = !entry.chainMatch
				? "chain_rebinding"
				: !entry.leafMatch
					? entry.leafStrength === "binding"
						? "dir_metadata_changed"
						: entry.item.listed
							? "listed_dir_changed"
							: "file_identity_changed"
					: check === undefined || check === "unavailable"
						? "changes_unavailable"
						: "object_changed";
			return {
				kind: "cached_miss" as const,
				item: entry.item,
				current: entry.current,
				discontinuity: `input_changed:host_cache:${stage}:${entry.item.physical}`,
			};
		});
		if (!continuity.allowLocalHostRecapture) {
			for (const entry of preparedHost) {
				if (entry.kind === "cached_miss") {
					taints.add("mutable_input");
					add(undefined, `mutable:host_discontinuity:${entry.discontinuity}`);
				} else if (entry.kind === "error") {
					taints.add("trace_incomplete");
					add(undefined, `capture:${entry.item.physical}:${errorMessage(entry.error)}`);
				} else if (entry.kind === "direct" && !entry.value) {
					taints.add("mutable_input");
					add(
						undefined,
						`mutable:${isPrivateShadowed(entry.item.physical) ? "private_preimage" : "external_input"}:${entry.item.physical}`,
					);
				}
			}
		}
		const captureHost = (
			item: { readonly physical: string; readonly role: DependencyRole; readonly listed: boolean },
			info: BigIntStats | undefined,
		) => captureHostObjectDependency(item.physical, slash(item.physical), item.role, item.listed, info, hostReads);
		const resolvedHost = await mapFilesystem(preparedHost, async (entry) => {
			if (entry.kind === "error") return { physical: entry.item.physical, error: entry.error };
			if (entry.kind === "private")
				return { physical: entry.item.physical, fromPrivate: true as const, value: entry.value };
			if (entry.kind === "direct" || entry.kind === "cached_hit")
				return { physical: entry.item.physical, fromPrivate: false as const, value: entry.value };
			if (entry.kind === "cached_miss" && !continuity.allowLocalHostRecapture)
				return { physical: entry.item.physical, discontinuity: entry.discontinuity };
			try {
				if (entry.kind === "miss" && captureSince !== undefined && !objectCache.has(entry.cacheKey)) {
					const created = captureHost(entry.item, entry.current.entry.info).then((dep) =>
						dep
							? { value: dep, info: entry.current.entry.info, chain: entry.current.chain, since: captureSince }
							: undefined,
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
				for (const dependency of captured.value) {
					if (captured.fromPrivate) add(dependency);
					else addHost(dependency);
				}
			} else {
				taints.add("mutable_input");
				const shadowedByPrivate = captured.fromPrivate || isPrivateShadowed(captured.physical);
				add(undefined, `mutable:${shadowedByPrivate ? "private_preimage" : "external_input"}:${captured.physical}`);
			}
		}
	}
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
		if (!continuity.allowLocalHostRecapture && objectCache.size) {
			for (const dep of hostDeps) {
				const resolvedDepPath = path.resolve(dep.path);
				if ((dep.kind !== "file" && dep.kind !== "directory") || capturedHostChains.has(resolvedDepPath)) continue;
				const key =
					dep.kind === "file"
						? `${dep.role}\0${0}\0${dep.path}`
						: `input\0${dep.entriesDigest !== undefined ? 1 : 0}\0${dep.path}`;
				const cached = await objectCache.get(key);
				if (cached) capturedHostChains.set(resolvedDepPath, { kind: "object", chain: cached.chain });
			}
		}
		const hostProofView = session.hostProof.at(captureSince);
		if (!hostProofView.seal(hostDeps, (target) => target, undefined, capturedHostChains, false)()) {
			taints.add("mutable_input");
			add(undefined, `mutable:host_discontinuity:${hostProofView.reason || "observer_discontinuity"}`);
			sourceComplete = false;
		}
	}
	if (continuity.rootOwner === "session_seal") {
		const retryableCoverage = Boolean(session.workspace.processCoverage?.plan());
		for (const reason of COVERAGE_INCOMPLETE_REASONS) {
			if (incompleteReasons.has(reason)) {
				forwardRootEvidenceReason(session, reason, "session_seal", retryableCoverage);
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
	const rootPrefixes = [workspace.sandboxRoot, workspace.sourceRoot].map((root) =>
		root.length > 1 && root.endsWith("/") ? root.slice(0, -1) : root,
	);
	const toWorkspaceRelative = (rawTarget: string): string | undefined => {
		const trimmed = rawTarget.length > 1 && rawTarget.endsWith("/") ? rawTarget.slice(0, -1) : rawTarget;
		for (const root of rootPrefixes) {
			if (trimmed === root) return "";
			if (trimmed.startsWith(`${root}/`)) return trimmed.slice(root.length + 1);
		}
		return undefined;
	};
	const completed = completedClosedPids(writers, fromBound);
	const workspaceWrites: (WorkspaceWriteRecord & { readonly at: number })[] = [];
	for (const other of writers) {
		if (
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
		for (const [name, access] of writer.observed!) {
			if (writer.replayed) {
				const endAt = writer.endedAt!;
				mergeObservedAccess(observed, name, {
					...(access.followAt !== undefined ? { followAt: endAt } : {}),
					...(access.noFollowAt !== undefined ? { noFollowAt: endAt } : {}),
					...(access.dirFollowAt !== undefined ? { dirFollowAt: endAt } : {}),
					...(access.dirNoFollowAt !== undefined ? { dirNoFollowAt: endAt } : {}),
					...(access.followResolution ? { followResolution: access.followResolution } : {}),
					...(access.noFollowResolution ? { noFollowResolution: access.noFollowResolution } : {}),
				});
			} else {
				mergeObservedAccess(observed, name, access);
			}
		}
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
const privateBackingPath = (session: ActiveSession, target: string) => {
	const live = !session.kernelMountNs.reconciled
		? resolvePrivateOverlay(session.kernelMountNs.mounts, target)
		: undefined;
	return live ? path.join(live.overlay.upperDir, live.relative) : path.join(privateUpper(session), target);
};
/** Retained private-overlay preimages prove earlier writes, with traced interference excluded. */
async function privateInputImages(
	session: ActiveSession,
	needed: ReadonlySet<string>,
	before?: PrivatePrestate,
	effects = false,
) {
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
	const images = new Map<string, DynamicDependency[] | undefined>();
	await session.metadata.readAsync();
	await mapFilesystem([...needed], async (target) => {
		if (
			privateEntry(before, target)?.captured.info.isFile() ||
			(await lstat(privateBackingPath(session, target)).then(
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
	});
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
			hostBefore: new Set<string>(),
			proof: { kind: "complete" as const },
		};
	}
	const { upper, deleted } = await privateBranch(path.join(session.processRoot, "private"));
	const after = await session.privateStructure.captureVersions();
	const liveOverlaysNeeded = new Set<LivePrivateOverlay>();
	if (!session.kernelMountNs.reconciled) {
		for (const target of targets) {
			const matched = resolvePrivateOverlay(session.kernelMountNs.mounts, target);
			if (matched) liveOverlaysNeeded.add(matched.overlay);
		}
	}
	const overlayAfter = new Map<LivePrivateOverlay, CapturedOverlayVersions>(
		await Promise.all(
			[...liveOverlaysNeeded].map(async (overlay) => [overlay, await overlay.structure.captureVersions()] as const),
		),
	);
	const afterEntries = new Map(after.snapshot.entries);
	const entries = new Map(after.snapshot.entries);
	const deltas: WorkspaceRegularDelta[] = [];
	const before = new Map<string, DynamicDependency | undefined>();
	const hostBefore = new Set<string>();
	for (const target of targets) {
		const relative = target.slice(1);
		const live = !session.kernelMountNs.reconciled
			? resolvePrivateOverlay(session.kernelMountNs.mounts, target)
			: undefined;
		const afterSource = live ? overlayAfter.get(live.overlay) : after;
		const sourceRel = live ? live.relative : relative;
		if (!afterSource || !afterSource.snapshot.complete) {
			before.set(target, undefined);
			continue;
		}
		if (prestate) {
			const preSource = privatePrestateSource(prestate, target);
			if (preSource.captured && !preSource.captured.snapshot.complete) {
				before.set(target, undefined);
				continue;
			}
		}
		const rawOwn = afterSource.entries.get(sourceRel);
		const ownWhiteout = isOverlayWhiteout(rawOwn);
		const own = ownWhiteout ? undefined : rawOwn;
		const targetDeleted = ownWhiteout || deleted(target);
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
		// An upper absence without a whiteout/deleted-log entry is never a proven deletion of a host lower object.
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
		const beforeFile = privateFile(prestate, target) ?? hostBeforeFile;
		const afterFile = own ? afterSource.files.get(sourceRel) : undefined;
		if ((initial?.info.isFile() && !beforeFile) || (own?.captured.info.isFile() && !afterFile)) continue;
		before.set(
			target,
			snapshotDependency(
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
				own!.captured.info.mtimeNs === initial!.info.mtimeNs)
		)
			continue;
		if (own) afterEntries.set(relative, own.entry);
		else afterEntries.delete(relative);
		if (beforeEntry) entries.set(relative, beforeEntry);
		else entries.delete(relative);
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
	const diff = diffWorkspaceStructures(
		{ ...after.snapshot, entries },
		{ ...after.snapshot, entries: afterEntries },
		deltas,
		new ExecutionPathProjection({ sourceRoot: "/", workspaceRoot: upper }),
	);
	const changes = diff.complete
		? await Promise.all(
				sandboxWorkspaceChanges("/", diff).map(async (change): Promise<SandboxWorkspaceChange> => {
					const authorizedMountRoot =
						session.gitDirectory && pathContains(session.gitDirectory, change.target) && change.target !== session.gitDirectory
							? session.gitDirectory
							: undefined;
					const root = authorizedMountRoot ?? (await hostRoot(change.target));
					const address = {
						root,
						resource: slash(path.relative(root, change.target)),
						...(authorizedMountRoot ? { authorizedMountRoot } : {}),
					};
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
			targets.add(path.join(privateUpper(session), name));
			const liveOverlay = !session.kernelMountNs.reconciled
				? resolvePrivateOverlay(session.kernelMountNs.mounts, name)
				: undefined;
			if (liveOverlay)
				targets.add(path.join(liveOverlay.overlay.upperDir, liveOverlay.relative));
			if (name === "/") break;
		}
	const writers = sessionWriters(session);
	const completed = completedClosedPids(writers, fromBound);
	for (const writer of writers)
		if (!owned.includes(writer) && (writer.endedAt ?? Infinity) >= fromBound) {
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
function actorUnpublishedReasons(observation: ExecutionObservation): string[] {
	return [
		...observation.incompleteReasons,
		...observation.taints.filter((taint) => !acceptedReplayTaints().includes(taint)),
		...(observation.written?.length || observation.external?.length ? ["unsealed_writes"] : []),
		...(observation.metadataChanges?.length ? ["metadata_changed"] : []),
	];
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
					: `p\0${input.path}\0${input.role}\0${input.followSymlinks !== false ? 1 : 0}\0${Boolean(input.listed)}\0${input.lookupFailure ?? ""}`;
			if (seenInputs.has(dedupKey)) continue;
			seenInputs.add(dedupKey);
			relevant.push({ input, dedupKey, observedPath });
		}
		const captureOne = async (
			input: ExecutionObservation["paths"][number],
			observedPath: string,
		): Promise<{ items: DynamicDependency[]; sharedComputation?: TimelineInterval }> => {
			signal?.throwIfAborted();
			const follow = input.role === "metadata" ? input.followSymlinks : input.followSymlinks !== false;
			const inspected = await collectSymlinkPrefixes.inspect(input.path, follow);
			const items = [...inspected.dependencies];
			let sharedComputation: TimelineInterval | undefined;
			const appendRegularFile = async (target: string, statInfo: BigIntStats, role: DependencyRole) => {
				if (containsAnyFilesystemPath(deniedPaths, target))
					throw new Error(`actor_denied_input:${target}`);
				const file = files?.get(target);
				if (file && sameFilesystemIdentity(statInfo, file.stat)) {
					items.push({
						kind: "file",
						path: target,
						role,
						contentDigest: file.content ? contentDigest(file.content) : (`sha256:${file.hash}` as Sha256Digest),
						metadataDigest: filesystemMetadataDigest(statInfo),
					});
					if (file.shared) sharedComputation = file.computation;
				} else {
					items.push(
						(await captureHostObjectDependency(target, target, role, false, statInfo, view, {
							signal,
							maxFileBytes: settings.maxCaptureBytes,
						}))!,
					);
				}
			};
			if (inspected.blockedBy || inspected.enotdir) {
				if (input.role === "metadata" || input.lookupFailure !== "ENOTDIR" || !inspected.blockedBy)
					throw new Error(`actor_path_blocked:${input.path}`);
				const blocked = inspected.blockedBy;
				if (!blocked.stat.isFile()) throw new Error(`actor_special_input:${blocked.path}`);
				const target = blocked.resolvedPath ?? blocked.path;
				const contentAddressed = await captureContentAddressedDependency(target, "input", view, settings);
				if (contentAddressed) items.push(contentAddressed);
				else await appendRegularFile(target, blocked.stat, "input");
				return { items, sharedComputation };
			}
			const resolvedPath = inspected.resolvedPath ?? observedPath;
			const contentAddressed = await captureContentAddressedDependency(resolvedPath, input.role, view, settings);
			if (contentAddressed) {
				items.push(contentAddressed);
				return { items, sharedComputation };
			}
			const info = inspected.leaf?.stat ?? undefined;
			if (!info) {
				if (input.role === "metadata") throw new Error(`actor_metadata_changed:${input.path}`);
				items.push({ kind: "absence", path: inspected.missingPath ?? input.path });
			} else if (input.role === "metadata") {
				const metaPath =
					(input.path.length > 1 && input.path.endsWith("/")) || input.path.split("/").includes("..")
						? resolvedPath
						: input.path;
				const item = await captureMetadataDependency(
					metaPath,
					metaPath,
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
			} else if (info.isDirectory()) {
				if (containsAnyFilesystemPath(deniedPaths, resolvedPath))
					throw new Error(`actor_denied_input:${resolvedPath}`);
				items.push(
					(await captureHostObjectDependency(resolvedPath, resolvedPath, input.role, !!input.listed, info, view, {}))!,
				);
			} else if (info.isFile()) {
				await appendRegularFile(resolvedPath, info, input.role);
			} else if (!follow && info.isSymbolicLink()) {
				items.push(inspected.leaf?.link ?? (await captureSymlinkDependency(input.path, resolvedPath, view)));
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
		for (const lock of observation.locks ?? []) {
			signal?.throwIfAborted();
			const lockPath = path.resolve(lock.path);
			if (containsAnyFilesystemPath(deniedPaths, lockPath))
				throw new Error(`actor_denied_input:${lockPath}`);
			const inspected = await collectSymlinkPrefixes.inspect(lock.path, true);
			for (const dep of inspected.dependencies) add(dep);
			const target = inspected.resolvedPath ?? lockPath;
			if (containsAnyFilesystemPath(deniedPaths, target))
				throw new Error(`actor_denied_input:${target}`);
			if (!inspected.leaf?.stat?.isFile()) throw new Error(`actor_lock_target_changed:${target}`);
			add({ kind: "lock", path: target, exclusive: lock.exclusive });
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

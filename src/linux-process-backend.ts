import { AsyncLocalStorage } from "node:async_hooks";
import { spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { on, once } from "node:events";
import type { BigIntStats } from "node:fs";
import { closeSync, constants as fsConstants, fstatSync, openSync, lstatSync, readdirSync, readFileSync, readlinkSync, realpathSync, statSync } from "node:fs";
import {
	chmod,
	copyFile,
	lstat,
	mkdir,
	mkdtemp,
	readdir,
	rm,
	stat,
	writeFile,
} from "node:fs/promises";
import { Socket } from "node:net";
import os from "node:os";
import path from "node:path";
import { finished } from "node:stream/promises";
import { type BorrowedFileDigest, ResourceObjectInputs } from "./agent-execution-world.ts";
import {
	currentSpeculativeConfiguration,
	projectProcessEnvironment,
	speculativeConfig,
} from "./config-schema.ts";
import { controlledSubcomputeChannel } from "./subcompute.ts";
import {
	captureFileContent,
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
	ComputationLease,
	EffectCommitFailure,
	ExecutionRetired,
	emptyWorldReuseMetrics,
	isPoisonedEffectCommit,
	snapshotExecutionScope,
} from "./execution-world.ts";
import {
	assertNoSymlinkPath,
	cachedCapture,
	cachedDirectoryEntries,
	captureFileDigest,
	captureFilesystemEntry,
	captureStableFile,
	FILESYSTEM_OBSERVATION_FIELDS,
	type FilesystemObservationEvidence,
	fileIdentity,
	fileObjectKey,
	identifiesFileObject,
	filesystemMetadataDigest,
	changedMountPoints,
	mountTopologyChanged,
	filesystemObservationDigest,
	mountInfoEntries,
	decodeMountInfoPath,
	FilesystemReadView,
	hashExecutableFile,
	mapFilesystem,
	PosixPathCursor,
	rememberCapture,
	settledFilesystemStat,
	withFilesystemReadView,
	sameFilesystemIdentity,
	sharedWalk,
} from "./filesystem-evidence.ts";
import type {
	HeldExecDecision,
	HeldExecProcess,
	HeldExecSnapshot,
	HeldExecTiming,
} from "./linux-held-exec.ts";
import {
	bindExecutionDomainProof,
	captureDeferredProcSync,
	executionDomainCollector,
	executionDomainProof,
	inheritedTracer,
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
	filesystemPathIndex,
	ignoreMissing,
	digestObject,
	errorMessage,
	hasErrorCode,
	isMissing as missing,
	isNormalizedAbsolutePosix,
	LayeredMap,
	monotonicMs,
	normalizeIndexKey,
	containsFilesystemPath as pathContains,
	relativeFilesystemPath,
	releaseOnce,
	runDetachedBackground,
	sha256Digest,
	slash,
	speculativeTempDir,
	stableEqual,
	waitForForegroundIdle,
	withForegroundPriority,
	withPromotablePriority,
} from "./primitives.ts";
import type {
	ProcessExecutionContext,
	ProcessLaunchOptions,
	ProcessSchedulingContext,
} from "./process-context.mjs";
import {
	captureHostProcessIdentitySync,
	captureProcessContextSync,
	captureProcessSchedulingSync,
	checkReplayableDescriptors,
	forkedProcessScheduling,
	validProcessContext,
} from "./process-context.mjs";
import type {
	ProcessHandoff,
	ProcessWait,
	ProcessReusePlan,
	SharedValidationCache,
	ValidatedPathProof,
} from "./process-reuse.ts";
import {
	buildDirectoryDependency,
	captureAbsenceDependency,
	captureDirectoryDependency,
	createSharedValidationCache,
	describeStaleDependency,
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
	EvidenceNode,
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
	anyEvidenceLeaf,
	byteStreamPrototype,
	certificateReplayable,
	collectEvidenceNodes,
	createEvidenceTree,
	createExecPrototype,
	dirContains,
	dirOverlaps,
	dynamicDependencyIdentity,
	EvidenceFlags,
	evidenceTreeHasIdentity,
	evidenceTreeHasLeaf,
	iterateEvidenceLeaves,
	mergeEvidenceTrees,
	partitionEvidenceTree,
	pathToTreeDir,
	processCommandKey,
	processWeakKey,
	sealProcessCertificate,
	silentStderrPrototype,
} from "./provenance-certificate.ts";
import type { ProvenanceStoreOptions, VerifiedArtifactClosure } from "./reuse-store.ts";
import { ProvenanceCertificateStore } from "./reuse-store.ts";
import { withPriorityIO } from "./resource-version.ts";
import { LeaseScope, RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import { ContentChunkPool } from "./content-chunks.ts";
import { cause, zeroValidationMetrics, type ResourceValidation } from "./settlement.ts";
import type {
	ExecutionObservation,
	ExecutionSubtreeSelection,
	LiveProbeView,
	LiveStatObservation,
	SealedChildInterval,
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
} from "./execution-observer.ts";
import type { TimelineDependency } from "./task-timing.ts";
import { runDetachedPublication, TimelineInterval } from "./task-timing.ts";
import type {
	InMemoryFileOverlay,
	IntervalNamingState,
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
	WorkspaceWriteCheck,
} from "./workspace-sandbox.ts";
import {
	fdMountId,
	diffWorkspaceStructures,
	isDigestFileMutation,
	workspaceAncestors,
	workspaceStructureSnapshot,
	captureWorkspaceStructureEntry,
	ExecutionPathProjection,
	projectFileMutation,
	removeOwnedTree,
	sandboxWorkspaceChanges,
	snapshotDependency,
	WorkspaceSandboxService,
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

interface HostShmMounts {
	readonly canonical: string;
	readonly mountPaths: readonly string[];
	readonly aliases: readonly string[];
	readonly mode: number;
}
function resolveHostShmMounts(): HostShmMounts | undefined {
	try {
		const canonical = realpathSync("/dev/shm");
		const st = lstatSync(canonical, { bigint: true });
		if (!st.isDirectory() || pathContains("/tmp", canonical) || pathContains("/var/tmp", canonical)) return undefined;
		const mountPaths = [canonical];
		if (canonical !== "/run/shm") {
			try {
				const alias = lstatSync("/run/shm", { bigint: true });
				if (alias.isDirectory() && alias.dev === st.dev && alias.ino === st.ino) mountPaths.push("/run/shm");
			} catch { /* Optional alias mount. */ }
		}
		return {
			canonical,
			mountPaths,
			aliases: canonical === "/dev/shm" ? [] : ["/dev/shm"],
			mode: Number(st.mode & 0o7777n),
		};
	} catch {
		return undefined;
	}
}
function isVolatileObservedPath(
	target: string,
	volatilePaths: readonly string[],
	managedPaths: readonly string[] = [],
	ancestor = false,
): boolean {
	if (!volatilePaths.length) return false;
	if (managedPaths.some((root) => pathContains(root, target))) return false;
	if (ancestor && managedPaths.some((root) => pathContains(target, root))) return false;
	return containsAnyFilesystemPath(volatilePaths, target);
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
	const homeMount =
		spec.homeDir &&
		spec.homeDir !== "/" &&
		!pathContains("/tmp", spec.homeDir) &&
		!pathContains("/var/tmp", spec.homeDir) &&
		!pathContains(spec.homeDir, spec.privateUpper) &&
		!pathContains(spec.homeDir, spec.privateWork)
			? spec.homeDir
			: undefined;
	const roots = [...(homeMount ? [homeMount] : []), "/tmp", "/var/tmp"];
	if (spec.mounts) {
		let added = false;
		for (const mountPath of roots) {
			if (!resolveSessionMount(spec.mounts, mountPath)) {
				spec.mounts.push({ kind: "tree", mountPath, upperDir: path.join(spec.privateUpper, mountPath) });
				added = true;
			}
		}
		if (added) spec.mounts.sort((a, b) => b.mountPath.length - a.mountPath.length);
	}
	const privateWritables = (spec.mounts ?? [])
		.filter((layer) => layer.kind === "private" && !pathContains(spec.sourceRoot, layer.mountPath))
		.map((layer) => layer.mountPath);
	const writables = new Set([
		spec.sourceRoot,
		...roots,
		...privateWritables,
		...speculativeConfig().processReuse.stableDevices,
		...spec.sockets,
	]);
	const tail = encodeStrings([spec.cwd, String(writables.size), ...writables]);
	const header = Buffer.allocUnsafe(4);
	header.writeUInt32LE(payload.length, 0);
	await writeFile(specPath, Buffer.concat([header, payload, tail]), { mode: 0o600 });
}

interface LivePrivateOverlay {
	readonly kind: "private";
	readonly mountPath: string;
	readonly upperDir: string;
	readonly aliases?: readonly string[];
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
function isWorkspaceMountPath(mounts: readonly SessionMountLayer[], target: string): boolean {
	return resolveSessionMount(mounts, target)?.kind === "workspace";
}
function sessionManagedPaths(mounts: readonly SessionMountLayer[]): readonly string[] {
	const paths = new Set<string>();
	for (const layer of mounts) {
		if (layer.kind === "workspace") continue;
		paths.add(layer.mountPath);
		if (layer.kind === "private" && layer.aliases) for (const alias of layer.aliases) paths.add(alias);
	}
	return [...paths];
}
function sessionExternalRoots(session: Pick<ActiveSession, "sourceRoot" | "mounts">): readonly string[] | undefined {
	const roots = session.mounts
		.filter((layer) => layer.kind === "private" && pathContains(session.sourceRoot, layer.mountPath))
		.map((layer) => layer.mountPath);
	return roots.length ? roots : undefined;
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
	readonly workspaceSandbox?: WorkspaceSandboxService;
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
type LinuxProcessReuseMetrics = WorldReuseMetrics;
type CountedReuseMetric = Exclude<keyof WorldReuseMetrics, "lastError">;
type MutableLinuxProcessReuseMetrics = {
	-readonly [Key in CountedReuseMetric]: number;
} & {
	lastError?: string;
};
export interface ProcessDelivery {
	readonly computationDependencies: () => readonly TimelineDependency[];
	readonly lease: ComputationLease;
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
	/** Seal the session's owned workspace interval before validation. */
	readonly seal: () => Promise<readonly SandboxWorkspaceChange[]>;
	readonly close: () => Promise<void>;
}
type ReadyBackend = Awaited<ReturnType<LinuxProcessReuseBackend["probe"]>>;
interface ProcessArguments extends Omit<ProcessLaunchOptions, "outputRoute"> {
	readonly outputRoute?: ProcessLaunchOptions["outputRoute"];
	readonly argv0: string;
	readonly args: readonly string[];
	readonly cwd: string;
	readonly environment: Readonly<Record<string, string>>;
	readonly imageSource?: string;
	readonly executableDigest?: Sha256Digest;
}
interface DispatcherResponse {
	readonly held?: HeldExecDecision;
	readonly kind: "hit" | "executed" | "bypass";
	readonly output?: readonly BufferedOutput[];
	readonly exit?: ExitOutcome;
}
let sessionWriterSequence = 0;
interface SealedChildSummary {
	readonly start: number;
	readonly startOrder: number;
	readonly pids: readonly number[];
	readonly effectFree: boolean;
	readonly outputBytes: number;
	readonly outputEndpoints: readonly string[];
}
function buildSealedChildren(
	candidates: Iterable<{ readonly pid?: number; readonly sealed?: SealedChildSummary }>,
	parentCaptureOutput: boolean,
	parentOutputEndpoints?: readonly string[],
): Map<number, SealedChildInterval> | undefined {
	let map: Map<number, SealedChildInterval> | undefined;
	for (const child of candidates) {
		if (child.pid === undefined || !child.sealed) continue;
		const s = child.sealed;
		const overlapsOutput =
			parentCaptureOutput &&
			s.outputBytes > 0 &&
			(!parentOutputEndpoints ||
				s.outputEndpoints.some((ep) => ep !== "/dev/null" && parentOutputEndpoints.includes(ep)));
		const skipAll = s.effectFree && !overlapsOutput;
		const prev = map?.get(child.pid);
		if (!prev || s.start < prev.start) {
			(map ??= new Map()).set(child.pid, { start: s.start, startOrder: s.startOrder, pids: s.pids, skipAll });
		}
	}
	return map;
}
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
	tail?: TraceTail;
	exitWatcher?: ReturnType<typeof createExitWatcher>;
	traceSettled?: boolean;
	readonly pid?: number;
	pids?: readonly number[];
	written?: readonly string[];
	workspaceWrites?: readonly WorkspaceWriteRecord[];
	external?: readonly string[];
	descendants?: readonly SessionWriter[];
	observed?: ReadonlyMap<string, WorkspaceObservedAccess>;
	evidence?: DynamicDependencyCertificate;
	sealed?: SealedChildSummary;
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
interface WriteSpan {
	readonly rec: IndexedWriterRecord; readonly gen: number; readonly at: number;
	endAt: number; upperEnd: number; readonly pid: number | undefined;
	openRefs?: Array<{ readonly bucket: WriteBucket<any>; readonly entry: { readonly span: WriteSpan } }>;
	wsNodes?: WsNode[];
}
interface WsEntry {
	readonly span: WriteSpan; readonly record: WorkspaceWriteRecord & { readonly at: number };
	readonly slot: number; readonly followFinal: boolean;
}
interface WriteBucket<E extends { readonly span: WriteSpan }> { readonly open: Set<E>; readonly closed: E[]; maxSpan: number; }
interface WsNode {
	readonly path: string; readonly parent?: WsNode; kids?: Map<string, WsNode>; nonLeaf?: WsNode[];
	subOpen: number; subMax: number;
	exact?: WriteBucket<WsEntry>; childWrites?: WriteBucket<WsEntry>;
}
interface IndexedWriterRecord {
	readonly writer: SessionWriter; ingested: number; gen: number; dropped: boolean;
	settled: boolean; settledUnsafe: boolean; hasUntracked: boolean; readonly movedPaths: Set<string>;
	readonly replacedPaths: Set<string>; readonly createdSymlinks: Set<string>;
	readonly contentPaths: Set<string>; readonly rawContentPaths: Set<string>;
	sawRename: boolean; unprovenContent: boolean; openSpans?: Set<WriteSpan>;
}
const snapSymlinks = new WeakMap<ReadonlyMap<string, WorkspaceStructureEntry>, ReadonlySet<string>>();
function getSnapSymlinks(entries: ReadonlyMap<string, WorkspaceStructureEntry>, base?: ReadonlyMap<string, WorkspaceStructureEntry>): ReadonlySet<string> {
	const hit = snapSymlinks.get(entries);
	if (hit) return hit;
	const diff = base && base !== entries ? LayeredMap.diffKeys(base, entries) : undefined;
	if (diff && base) {
		const b = getSnapSymlinks(base);
		let syms: Set<string> | undefined;
		for (const rel of diff) {
			if (!rel) continue;
			const prev = base.get(rel)?.kind === "symlink", next = entries.get(rel)?.kind === "symlink";
			if (prev !== next) {
				syms ??= new Set(b);
				if (next) syms.add(rel);
				else syms.delete(rel);
			}
		}
		const out = syms ?? b;
		snapSymlinks.set(entries, out);
		return out;
	}
	const syms = new Set<string>();
	for (const [rel, e] of entries) if (rel && e.kind === "symlink") syms.add(rel);
	snapSymlinks.set(entries, syms);
	return syms;
}
const parentPosixIndexKey = (key: string): string | undefined => (key === "/" ? undefined : key.lastIndexOf("/") <= 0 ? "/" : key.slice(0, key.lastIndexOf("/")));
const makeBucket = <E extends { readonly span: WriteSpan }>(): WriteBucket<E> => ({ open: new Set(), closed: [], maxSpan: 0 });
const isCleanRel = (p: string): boolean =>
	p === "" || (p.charCodeAt(0) !== 47 && p.charCodeAt(p.length - 1) !== 47 && !p.includes("//") &&
		p !== "." && p !== ".." && !p.startsWith("./") && !p.startsWith("../") && !p.endsWith("/.") && !p.endsWith("/..") && !p.includes("/./") && !p.includes("/../"));
function lowerBoundUpper<E extends { readonly span: WriteSpan }>(list: readonly E[], bound: number): number {
	let lo = 0, hi = list.length;
	while (lo < hi) { const mid = (lo + hi) >>> 1; if (list[mid]!.span.upperEnd < bound) lo = mid + 1; else hi = mid; }
	return lo;
}
function insertClosed<E extends { readonly span: WriteSpan }>(bucket: WriteBucket<E>, entry: E): void {
	const s = entry.span, spanLen = s.upperEnd - s.at;
	if (spanLen > bucket.maxSpan) bucket.maxSpan = spanLen;
	const list = bucket.closed;
	if (!list.length || s.upperEnd >= list[list.length - 1]!.span.upperEnd) list.push(entry);
	else list.splice(lowerBoundUpper(list, s.upperEnd), 0, entry);
}
function addBucket<E extends { readonly span: WriteSpan }>(bucket: WriteBucket<E>, entry: E, trackOpen: boolean): void {
	if (entry.span.endAt === Infinity) {
		bucket.open.add(entry);
		if (trackOpen) (entry.span.openRefs ??= []).push({ bucket, entry });
	} else insertClosed(bucket, entry);
}
function scanBucket<E extends { readonly span: WriteSpan }>(
	bucket: WriteBucket<E> | undefined, fromBound: number, untilBound: number, accept: (s: WriteSpan) => boolean, visit: (e: E) => boolean,
): boolean {
	if (!bucket) return false;
	for (const e of bucket.open) {
		const s = e.span;
		if (s.rec.dropped || s.gen !== s.rec.gen) { bucket.open.delete(e); continue; }
		if (s.at <= untilBound && accept(s) && visit(e)) return true;
	}
	const closed = bucket.closed;
	for (let i = lowerBoundUpper(closed, fromBound); i < closed.length; i++) {
		const e = closed[i]!, s = e.span;
		if (s.upperEnd - bucket.maxSpan > untilBound) break;
		if (s.endAt >= fromBound && s.at <= untilBound && accept(s) && visit(e)) return true;
	}
	return false;
}
export class SessionWriteIndex {
	readonly writers = new Set<SessionWriter>();
	private readonly records = new Map<SessionWriter, IndexedWriterRecord>();
	private readonly liveWriters = new Set<IndexedWriterRecord>();
	private readonly unsafeWriters = new Set<IndexedWriterRecord>();
	private readonly untrackedWrites = makeBucket<{ readonly span: WriteSpan }>();
	private readonly privateByPath = new Map<string, WriteBucket<{ readonly span: WriteSpan }>>();
	private readonly privateDescByDir = new Map<string, WriteBucket<{ readonly span: WriteSpan }>>();
	private readonly wsTrie: WsNode = { path: "", subOpen: 0, subMax: -Infinity };
	private readonly specialWs = makeBucket<WsEntry>();
	private readonly allNaming = makeBucket<WsEntry>();
	private readonly closedAt = new WeakMap<TracedWrite, number>();
	private readonly byRawOpen = new WeakMap<TracedWrite, WriteSpan[]>();
	private readonly wsOperand: (name: string) => string | undefined;
	private readonly baseEntries?: ReadonlyMap<string, WorkspaceStructureEntry>;
	private readonly excludedSegments = speculativeConfig().filesystem.excludes;
	constructor(workspace: Pick<SandboxWorkspaceContext, "sandboxRoot" | "sourceRoot"> & { readonly initialStructure?: { readonly entries: ReadonlyMap<string, WorkspaceStructureEntry> } }) {
		this.wsOperand = workspaceOperand([workspace.sandboxRoot, workspace.sourceRoot]);
		this.baseEntries = workspace.initialStructure?.entries;
	}
	private isForeign(allowed: ReadonlySet<SessionWriter>, excludeSet: ReadonlySet<string>, owner: string, ownedPids: ReadonlySet<number>) {
		return (s: WriteSpan): boolean =>
			!s.rec.dropped && s.gen === s.rec.gen && allowed.has(s.rec.writer) && !excludeSet.has(s.rec.writer.id) &&
			!(s.rec.writer.owner === owner && s.pid !== undefined && ownedPids.has(s.pid));
	}
	private closeSpan(span: WriteSpan, endedAt: number, drop: boolean): void {
		if (!drop && endedAt < span.endAt) span.endAt = endedAt;
		if (span.openRefs) {
			if (!drop) span.upperEnd = endedAt;
			for (const ref of span.openRefs) {
				if (ref.bucket.open.delete(ref.entry) && !drop) insertClosed(ref.bucket, ref.entry);
			}
			span.openRefs = undefined;
		}
		if (span.wsNodes) {
			for (const node of span.wsNodes) {
				for (let u: WsNode | undefined = node; u; u = u.parent) {
					u.subOpen--;
					if (!drop && endedAt > u.subMax) u.subMax = endedAt;
				}
			}
			span.wsNodes = undefined;
		}
		span.rec.openSpans?.delete(span);
	}
	private dropOpenSpans(rec: IndexedWriterRecord): void {
		if (!rec.openSpans) return;
		for (const span of [...rec.openSpans]) this.closeSpan(span, 0, true);
		rec.openSpans.clear();
	}
	register(writer: SessionWriter, initialWrites?: readonly TracedWrite[]): void {
		this.writers.add(writer);
		if (!writer.tail && initialWrites === undefined) return;
		const rec: IndexedWriterRecord = {
			writer, ingested: 0, gen: 0, dropped: false, settled: !writer.tail, settledUnsafe: false, hasUntracked: false,
			movedPaths: new Set(), replacedPaths: new Set(), createdSymlinks: new Set(), contentPaths: new Set(), rawContentPaths: new Set(),
			sawRename: false, unprovenContent: false,
		};
		this.records.set(writer, rec);
		if (!rec.settled) this.liveWriters.add(rec);
		if (initialWrites?.length) this.ingest(rec, initialWrites);
	}
	unregister(writer: SessionWriter, dropRecord = true): void {
		this.writers.delete(writer);
		const rec = dropRecord ? this.records.get(writer) : undefined;
		if (rec) {
			rec.dropped = true;
			this.dropOpenSpans(rec);
			this.liveWriters.delete(rec); this.unsafeWriters.delete(rec); this.records.delete(writer);
		}
	}
	settleWrites(writer: SessionWriter, writes: readonly TracedWrite[]): void {
		const rec = this.records.get(writer);
		if (!rec) return;
		this.dropOpenSpans(rec);
		rec.gen++; rec.ingested = 0; rec.settled = true; rec.settledUnsafe = false; rec.hasUntracked = false;
		rec.movedPaths.clear(); rec.replacedPaths.clear(); rec.createdSymlinks.clear(); rec.contentPaths.clear(); rec.rawContentPaths.clear();
		rec.sawRename = false; rec.unprovenContent = false;
		this.liveWriters.delete(rec); this.unsafeWriters.delete(rec);
		this.ingest(rec, writes);
		writer.traceSettled = true;
	}
	async settleWriter(writer: SessionWriter, tail: TraceTail, aborted: boolean): Promise<void> {
		const rec = this.records.get(writer);
		if (!rec || rec.settled) { writer.traceSettled = true; return; }
		if (!aborted) {
			try {
				const snapshot = await tail.read();
				this.ingest(rec, snapshot.writes);
				if ((rec.settledUnsafe = snapshot.unsafe)) this.unsafeWriters.add(rec);
				rec.settled = true; this.liveWriters.delete(rec); writer.traceSettled = true;
				return;
			} catch { /* Fall through to fallback write. */ }
		}
		rec.hasUntracked = true;
		const span: WriteSpan = { rec, gen: rec.gen, at: writer.startedAt, endAt: Infinity, upperEnd: Infinity, pid: undefined };
		addBucket(this.untrackedWrites, { span }, true);
		(rec.openSpans ??= new Set()).add(span);
		rec.settled = true; this.liveWriters.delete(rec); writer.traceSettled = true;
	}
	closeOpenedWrites(writes: readonly TracedWrite[], startedAt: number, endedAt: number): void {
		for (const write of writes) {
			if (!write.opened || write.pid === undefined || write.at < startedAt || Math.max(write.at, write.endAt ?? write.at) > endedAt) continue;
			const prev = this.closedAt.get(write);
			if (prev !== undefined && endedAt >= prev) continue;
			this.closedAt.set(write, endedAt);
			for (const span of this.byRawOpen.get(write) ?? []) {
				if (span.rec.dropped || span.gen !== span.rec.gen) continue;
				this.closeSpan(span, endedAt, false);
			}
		}
	}
	private ensureNode(rel: string): { readonly node: WsNode; readonly parent?: WsNode } {
		let cur = this.wsTrie, parent: WsNode | undefined, grand: WsNode | undefined;
		for (let start = 0; rel && start < rel.length; ) {
			const next = rel.indexOf("/", start), seg = next < 0 ? rel.slice(start) : rel.slice(start, next);
			if (!cur.kids) { cur.kids = new Map(); if (grand) (grand.nonLeaf ??= []).push(cur); }
			let child = cur.kids.get(seg);
			if (!child) cur.kids.set(seg, (child = { path: cur.path ? `${cur.path}/${seg}` : seg, parent: cur, subOpen: 0, subMax: -Infinity }));
			grand = cur; parent = cur; cur = child;
			if (next < 0) break;
			start = next + 1;
		}
		return { node: cur, parent };
	}
	private findNode(rel: string): WsNode | undefined {
		let cur: WsNode | undefined = this.wsTrie;
		for (let start = 0; rel && start < rel.length; ) {
			const next = rel.indexOf("/", start);
			cur = cur.kids?.get(next < 0 ? rel.slice(start) : rel.slice(start, next));
			if (!cur || next < 0) return cur;
			start = next + 1;
		}
		return cur;
	}
	private ingest(rec: IndexedWriterRecord, writes: readonly TracedWrite[]): void {
		const gen = rec.gen;
		for (let i = rec.ingested; i < writes.length; i++) {
			const write = writes[i]!;
			const endAt = write.opened ? (this.closedAt.get(write) ?? Infinity) : Math.max(write.at, write.endAt ?? write.at);
			const isOpen = endAt === Infinity;
			const span: WriteSpan = { rec, gen, at: write.at, endAt, upperEnd: endAt, pid: write.pid };
			if (!write.paths) {
				rec.hasUntracked = true;
				addBucket(this.untrackedWrites, { span }, isOpen);
			} else {
				const operands: { readonly path: string; readonly followFinal: boolean }[] = [];
				let sawExternal = false, sawExcluded = false, sawIncluded = false;
				const addPrivateDesc = (rawPath: string) => {
					for (let dir = parentPosixIndexKey(normalizeIndexKey(rawPath)); dir !== undefined; dir = parentPosixIndexKey(dir)) {
						let dirBucket = this.privateDescByDir.get(dir);
						if (!dirBucket) this.privateDescByDir.set(dir, (dirBucket = makeBucket()));
						addBucket(dirBucket, { span }, isOpen);
					}
				};
				for (let slot = 0; slot < write.paths.length; slot++) {
					const rawTarget = write.paths[slot];
					if (!rawTarget) continue;
					const key = normalizeIndexKey(rawTarget);
					let bucket = this.privateByPath.get(key);
					if (!bucket) this.privateByPath.set(key, (bucket = makeBucket()));
					addBucket(bucket, { span }, isOpen);
					if (write.paths.length > 1) rec.movedPaths.add(rawTarget);
					if (write.replacesEntry) rec.replacedPaths.add(rawTarget);
					if (write.naming === "symlink") rec.createdSymlinks.add(rawTarget);
					const rawRel = this.wsOperand(rawTarget);
					if (rawRel === undefined) {
						sawExternal = true;
						addPrivateDesc(rawTarget);
					} else {
						operands.push({ path: rawRel, followFinal: write.followFinal?.[slot] ?? true });
						if (isCleanRel(rawRel) && hasExcludedSegment(rawRel, this.excludedSegments)) sawExcluded = true;
						else sawIncluded = true;
					}
				}
				if (write.naming === "rename") rec.sawRename = true;
				if (!write.metadataOnly) {
					if (write.unprovenContentPath) rec.unprovenContent = true;
					if (write.resolvedPaths?.length) {
						for (const p of write.resolvedPaths) {
							rec.contentPaths.add(p);
							if (this.wsOperand(p) === undefined) addPrivateDesc(p);
						}
					} else for (const p of write.paths) if (p) rec.rawContentPaths.add(p);
				}
				if (write.naming && sawExcluded && sawIncluded) sawExternal = true;
				if (operands.length) {
					const record: WorkspaceWriteRecord & { readonly at: number } = {
						at: write.at, operands, ...(write.naming ? { naming: write.naming } : {}), ...(write.naming && sawExternal ? { externalPeer: true as const } : {}),
					};
					if (!operands.every((op) => isCleanRel(op.path))) {
						addBucket(this.specialWs, { span, record, slot: 0, followFinal: operands[0]!.followFinal }, isOpen);
					} else {
						if (record.naming !== undefined)
							addBucket(this.allNaming, { span, record, slot: 0, followFinal: operands[0]!.followFinal }, isOpen);
						for (let slot = 0; slot < operands.length; slot++) {
							const op = operands[slot]!, { node, parent } = this.ensureNode(op.path);
							const wsEntry: WsEntry = { span, record, slot, followFinal: op.followFinal };
							addBucket((node.exact ??= makeBucket()), wsEntry, isOpen);
							if (parent) addBucket((parent.childWrites ??= makeBucket()), wsEntry, isOpen);
							if (isOpen) {
								(span.wsNodes ??= []).push(node);
								for (let u: WsNode | undefined = node; u; u = u.parent) u.subOpen++;
							} else {
								for (let u: WsNode | undefined = node; u; u = u.parent) {
									if (endAt > u.subMax) u.subMax = endAt;
									else break;
								}
							}
						}
					}
				}
			}
			if (isOpen && (span.openRefs || span.wsNodes)) (rec.openSpans ??= new Set()).add(span);
			if (write.opened) {
				let list = this.byRawOpen.get(write);
				if (!list) this.byRawOpen.set(write, (list = []));
				list.push(span);
			}
		}
		rec.ingested = writes.length;
	}
	private async syncRecord(rec: IndexedWriterRecord): Promise<boolean> {
		if (rec.settled || !rec.writer.tail) return rec.settledUnsafe;
		try {
			const snapshot = await rec.writer.tail.read();
			if (rec.settled) return rec.settledUnsafe;
			this.ingest(rec, snapshot.writes);
			return snapshot.unsafe;
		} catch (error) {
			if (rec.settled) return rec.settledUnsafe;
			throw error;
		}
	}
	private async syncUnsafe(excludeSet: ReadonlySet<string>, fromBound: number, untilBound: number, allowed = this.writers): Promise<boolean> {
		const relevant = (rec: IndexedWriterRecord) => !rec.dropped && allowed.has(rec.writer) && !excludeSet.has(rec.writer.id) && rec.writer.startedAt <= untilBound && (rec.writer.endedAt ?? Infinity) >= fromBound;
		for (const rec of this.unsafeWriters) if (relevant(rec)) return true;
		for (const rec of [...this.liveWriters]) if (relevant(rec) && (await this.syncRecord(rec)) && (rec.writer.endedAt ?? Infinity) >= fromBound) return true;
		return false;
	}
	hasForeignWriters(excludeSet: ReadonlySet<string>, from: number, until: number): boolean {
		for (const other of this.writers) {
			if (excludeSet.has(other.id)) continue;
			if (other.endedAt !== undefined && other.written !== undefined && other.written.length === 0 && !other.workspaceWrites?.length && (other.replayed || other.observation?.complete === true)) continue;
			if (other.endedAt === undefined || (other.endedAt >= from && other.startedAt <= until)) return true;
		}
		return false;
	}
	async hasWorkspaceInterference(excludeSet: ReadonlySet<string>, owner: string, ownedPids: ReadonlySet<number>, startedAt: number, check: WorkspaceWriteCheck): Promise<boolean> {
		if (!check.pathDeadlines?.size && !check.directoryDeadlines?.size) return false;
		const fromBound = Math.min(startedAt, check.from), maxBound = check.maxDeadline;
		if (await this.syncUnsafe(excludeSet, fromBound, maxBound)) return true;
		const isForeign = this.isForeign(this.writers, excludeSet, owner, ownedPids);
		if (scanBucket(this.untrackedWrites, fromBound, maxBound, isForeign, () => true)) return true;
		const candidates = new Map<WorkspaceWriteRecord, WsEntry>(), namingSeeds = new Set<WorkspaceWriteRecord>();
		const addCandidate = (e: WsEntry): boolean => {
			if (!candidates.has(e.record)) candidates.set(e.record, e);
			if (e.record.naming !== undefined) namingSeeds.add(e.record);
			return false;
		};
		scanBucket(this.specialWs, fromBound, maxBound, isForeign, addCandidate);
		const subActive = (n: WsNode): boolean => n.subOpen > 0 || n.subMax >= fromBound;
		if (candidates.size === 0 && !subActive(this.wsTrie)) {
			if (check.ownWrites.some((w) => w.naming !== undefined) && check.collectIntervalNamingMutations(check.ownWrites, check.ownWrites).unprovable) return true;
			return false;
		}
		const beforeSyms = getSnapSymlinks(check.before.entries, this.baseEntries), afterSyms = getSnapSymlinks(check.after.entries, this.baseEntries);
		const staticSymlinks = new Set<string>([...check.changedSymlinks, ...beforeSyms, ...afterSyms]);
		let activeNamingByPath: Map<string, WsEntry[]> | undefined;
		scanBucket(this.allNaming, fromBound, maxBound, isForeign, (e) => {
			const r = e.record;
			if (
				r.naming === "symlink" ||
				r.externalPeer ||
				r.operands.length < 2 ||
				r.operands.some((op) => op.path === "" || check.before.entries.get(op.path)?.kind === "directory")
			) {
				addCandidate(e);
				return false;
			}
			activeNamingByPath ??= new Map();
			for (const op of r.operands) {
				let list = activeNamingByPath.get(op.path);
				if (!list) activeNamingByPath.set(op.path, (list = []));
				list.push(e);
			}
			return false;
		});
		const pulledSub = new Set<string>(), pulledAnc = new Set<string>();
		const pullSubtree = (rel: string): void => {
			if (pulledSub.has(rel)) return;
			pulledSub.add(rel);
			const root = this.findNode(rel);
			if (!root || !subActive(root)) return;
			for (const stack = [root]; stack.length; ) {
				const n = stack.pop()!;
				scanBucket(n.exact, fromBound, maxBound, isForeign, addCandidate);
				if (n.kids) for (const c of n.kids.values()) if (subActive(c)) stack.push(c);
			}
		};
		const pullAncNaming = (rel: string): void => {
			if (!activeNamingByPath) return;
			for (const anc of workspaceAncestors(rel)) {
				if (pulledAnc.has(anc)) continue;
				pulledAnc.add(anc);
				const list = activeNamingByPath.get(anc);
				if (list) for (const e of list) addCandidate(e);
			}
		};
		const isFileInInterval = (rel: string) => check.before.entries.get(rel)?.kind === "file" || check.after.entries.get(rel)?.kind === "file";
		for (const s of staticSymlinks) { pullSubtree(s); pullAncNaming(s); }
		for (const d of check.changedDirs ?? []) if (isFileInInterval(d)) pullSubtree(d);
		let state: Exclude<IntervalNamingState, { readonly unprovable: true }> = check.ownNamingState;
		if (namingSeeds.size > 0 || check.ownWrites.some((w) => w.naming !== undefined)) {
			const seenSyms = new Set<string>(staticSymlinks);
			for (;;) {
				const prevCount = namingSeeds.size;
				const next = check.collectIntervalNamingMutations([...check.ownWrites, ...namingSeeds], check.ownWrites);
				if (next.unprovable) return true;
				state = next;
				for (const sym of state.symlinkMutated) if (!seenSyms.has(sym)) { seenSyms.add(sym); pullSubtree(sym); pullAncNaming(sym); }
				for (const dir of state.dirRenamed) pullSubtree(dir);
				if (namingSeeds.size === prevCount) break;
			}
		}
		const hasDescWrite = (node: WsNode, bound: number): boolean => {
			if (!subActive(node) || !node.kids) return false;
			const stack: WsNode[] = [];
			for (const c of node.kids.values()) if (subActive(c)) stack.push(c);
			while (stack.length) {
				const cur = stack.pop()!;
				if (scanBucket(cur.exact, fromBound, bound, isForeign, () => true)) return true;
				if (cur.kids) for (const c of cur.kids.values()) if (subActive(c)) stack.push(c);
			}
			return false;
		};
		for (const [rel, deadline] of check.pathDeadlines ?? []) {
			const node = this.findNode(rel);
			if (!node || !subActive(node)) continue;
			if (!staticSymlinks.has(rel) && !state.symlinkMutated.has(rel) && scanBucket(node.exact, fromBound, deadline, isForeign, () => true)) return true;
			if (node.kids && isFileInInterval(rel) && hasDescWrite(node, deadline)) return true;
		}
		for (const [dir, deadline] of check.directoryDeadlines ?? []) {
			const node = this.findNode(dir);
			if (!node || !subActive(node)) continue;
			if (scanBucket(node.childWrites, fromBound, deadline, isForeign, (e) => {
				const p = e.record.operands[e.slot]!.path;
				return !(e.followFinal && (staticSymlinks.has(p) || state.symlinkMutated.has(p)));
			})) return true;
			for (const child of node.nonLeaf ?? []) if (subActive(child) && isFileInInterval(child.path) && hasDescWrite(child, deadline)) return true;
		}
		for (const [write, entry] of candidates) {
			for (const op of write.operands) {
				const walked = check.walkBothEndpoints(op.path, op.followFinal, state);
				if (walked.unprovable) return true;
				for (const rel of walked.resolved) {
					const pd = check.pathDeadlines?.get(rel);
					if (pd !== undefined && entry.span.at <= pd) return true;
					if (check.directoryDeadlines?.size && rel !== "") {
						const sep = rel.lastIndexOf("/"), dd = check.directoryDeadlines.get(sep < 0 ? "" : rel.slice(0, sep));
						if (dd !== undefined && entry.span.at <= dd) return true;
					}
				}
			}
		}
		return false;
	}
	async snapshotForeignPrivate(
		session: Pick<ActiveSession, "mounts" | "privateUpper" | "token">, writers: readonly SessionWriter[], since: number, until: number, owned: readonly SessionWriter[],
	): Promise<"unsafe" | ((target: string, includeDescendants?: boolean) => boolean) | undefined> {
		const fromBound = since, untilBound = until, excludeSet = new Set(owned.map((w) => w.id));
		const ownedPids = new Set(owned.flatMap((w) => w.pids ?? [])), writerSet = new Set(writers);
		if (await this.syncUnsafe(excludeSet, fromBound, untilBound, writerSet)) return "unsafe";
		const isForeignPriv = this.isForeign(writerSet, excludeSet, session.token, ownedPids);
		if (scanBucket(this.untrackedWrites, fromBound, untilBound, isForeignPriv, () => true)) return "unsafe";
		let foreignCreatedSymlink = false;
		for (const writer of writers) {
			if (excludeSet.has(writer.id)) continue;
			const rec = this.records.get(writer);
			if (rec?.createdSymlinks.size && !rec.dropped) { foreignCreatedSymlink = true; break; }
		}
		if (!this.privateByPath.size && !foreignCreatedSymlink) return undefined;
		const overlapsPath = (candidate: string, includeDescendants = false): boolean => {
			const norm = normalizeIndexKey(candidate);
			if (includeDescendants) {
				if (foreignCreatedSymlink) return true;
				if (scanBucket(this.privateDescByDir.get(norm), fromBound, untilBound, isForeignPriv, () => true)) return true;
			}
			for (let cur: string | undefined = norm; cur !== undefined; cur = parentPosixIndexKey(cur))
				if (scanBucket(this.privateByPath.get(cur), fromBound, untilBound, isForeignPriv, () => true)) return true;
			return false;
		};
		return (target: string, includeDescendants = false): boolean => {
			const loc = privateLayerLocation(session, target);
			return (
				overlapsPath(target, includeDescendants) ||
				overlapsPath(path.join(session.privateUpper, target), includeDescendants) ||
				Boolean(loc.live && overlapsPath(loc.backingPath, includeDescendants))
			);
		};
	}
	async collectMovedPrivatePaths(writers: readonly SessionWriter[]): Promise<FilesystemPathIndex | undefined> {
		const moved = new Set<string>();
		for (const writer of writers) {
			const rec = this.records.get(writer);
			if (!rec) continue;
			if ((await this.syncRecord(rec)) || rec.hasUntracked) return undefined;
			for (const p of rec.movedPaths) moved.add(p);
		}
		return filesystemPathIndex([...moved]);
	}
	async collectPrivateInPlaceProof(writers: readonly SessionWriter[]): Promise<
		| {
				readonly replacedIndex: FilesystemPathIndex;
				readonly contentMutatedIndex?: FilesystemPathIndex;
				readonly isCanonicalHostDir: (dir: string) => boolean;
		  }
		| undefined
	> {
		const replaced = new Set<string>(), createdSyms = new Set<string>(), content = new Set<string>(), rawContent = new Set<string>();
		let sawRename = false, unprovenContent = false, hasLiveRecord = false;
		for (const writer of writers) {
			const rec = this.records.get(writer);
			if (!rec) {
				if (
					writer.replayed &&
					!(
						writer.endedAt !== undefined &&
						writer.written !== undefined &&
						writer.written.length === 0 &&
						!writer.external?.length &&
						!writer.workspaceWrites?.length
					)
				)
					return undefined;
				continue;
			}
			if (!writer.replayed) hasLiveRecord = true;
			if ((await this.syncRecord(rec)) || rec.hasUntracked) return undefined;
			if (rec.sawRename) sawRename = true;
			if (rec.unprovenContent) unprovenContent = true;
			for (const p of rec.replacedPaths) replaced.add(p);
			for (const p of rec.createdSymlinks) createdSyms.add(p);
			for (const p of rec.contentPaths) content.add(p);
			for (const p of rec.rawContentPaths) rawContent.add(p);
		}
		if (!hasLiveRecord && writers.some((w) => !w.replayed)) return undefined;
		if (createdSyms.size > 0 && sawRename) return undefined;
		const symIdx = createdSyms.size > 0 ? filesystemPathIndex([...createdSyms]) : undefined;
		const hasDotDot = (p: string) => p === "/.." || p.endsWith("/..") || p.includes("/../");
		const realDirCache = new Map<string, string | null>();
		const realHostDir = (d: string): string | null => {
			let hit = realDirCache.get(d);
			if (hit !== undefined) return hit;
			try { hit = realpathSync.native(d); } catch { hit = null; }
			realDirCache.set(d, hit);
			return hit;
		};
		const prefixCache = new Map<string, string | null>();
		const resolveHostPrefix = (d: string): string | null => {
			const hit = prefixCache.get(d);
			if (hit !== undefined) return hit;
			const tail: string[] = [];
			for (let cur = d; ; ) {
				const real = realHostDir(cur);
				if (real !== null) {
					const out = tail.length ? path.posix.join(real, ...tail.reverse()) : real;
					prefixCache.set(d, out);
					return out;
				}
				const parent = path.posix.dirname(cur);
				if (parent === cur) { prefixCache.set(d, null); return null; }
				tail.push(path.posix.basename(cur));
				cur = parent;
			}
		};
		const replacedCanonical = new Set<string>();
		for (const p of replaced) {
			if (hasDotDot(p)) return undefined;
			const dir = path.posix.dirname(p);
			if (symIdx?.hasAncestorOrSelf(dir)) return undefined;
			const realParent = resolveHostPrefix(dir);
			if (realParent === null) return undefined;
			replacedCanonical.add(p);
			replacedCanonical.add(path.posix.join(realParent, path.posix.basename(p)));
		}
		let contentMutatedIndex: FilesystemPathIndex | undefined;
		if (!unprovenContent && createdSyms.size === 0) {
			let ok = true;
			const allContent = new Set<string>(content);
			for (const p of rawContent) {
				if (hasDotDot(p)) { ok = false; break; }
				const realParent = resolveHostPrefix(path.posix.dirname(p));
				if (realParent === null) { ok = false; break; }
				allContent.add(p);
				allContent.add(path.posix.join(realParent, path.posix.basename(p)));
				const realSelf = realHostDir(p);
				if (realSelf !== null) allContent.add(realSelf);
			}
			if (ok) contentMutatedIndex = filesystemPathIndex([...allContent]);
		}
		return {
			replacedIndex: filesystemPathIndex([...replacedCanonical]),
			...(contentMutatedIndex ? { contentMutatedIndex } : {}),
			isCanonicalHostDir: (dir: string) => realHostDir(dir) === dir,
		};
	}
}
const workspaceWriteIndexes = new WeakMap<SandboxWorkspaceContext["transactions"], SessionWriteIndex>();
function workspaceWriteIndex(workspace: SandboxWorkspaceContext): SessionWriteIndex {
	let index = workspaceWriteIndexes.get(workspace.transactions);
	if (!index) workspaceWriteIndexes.set(workspace.transactions, (index = new SessionWriteIndex(workspace)));
	return index;
}
interface DomainExecution {
	readonly channel?: ReturnType<typeof controlledSubcomputeChannel>;
	readonly pid: number;
	readonly rootTrace: TraceTail;
	readonly context: ProcessExecutionContext;
	readonly lease: ComputationLease;
	readonly onStage1Settled: () => void;
	readonly resume: () => Promise<boolean>;
}
function waitForIdleOrBoost(
	lease: ComputationLease | undefined,
	signal?: AbortSignal,
	wake?: AbortSignal,
	includeDemand = false,
): Promise<void> {
	if (signal?.aborted) return Promise.reject(signal.reason);
	if (wake?.aborted || (lease && (lease.isBoosted || (includeDemand && lease.activeConsumers > 0)))) return Promise.resolve();
	if (!lease) return waitForForegroundIdle(signal, wake);
	const demand = new AbortController();
	const stopDemand = includeDemand ? lease.onDemand(() => demand.abort()) : undefined;
	const stopBoost = lease.onBoost((boosted) => { if (boosted) demand.abort(); });
	const combined = wake ? AbortSignal.any([wake, demand.signal]) : demand.signal;
	return waitForForegroundIdle(signal, combined).finally(() => { stopDemand?.(); stopBoost(); });
}
/** Single kernel-trace-driven child exit notifier replacing kept-open held-exec sockets. */
function createExitWatcher(
	domain: Pick<ReturnType<ReadyBackend["collector"]["open"]>, "onTrace" | "onPopulatedZero">,
	trace: TraceTail,
	lazy = false,
	signal?: AbortSignal,
	lease?: ComputationLease,
) {
	const waiting = new Map<number, Set<(exited: boolean) => void>>();
	const closeCtrl = new AbortController(), flushCtrl = new AbortController();
	let drainPromise: Promise<void> | undefined, needDrain = false, closed = false, live = false;
	let stopTrace: (() => void) | undefined, stopZero: (() => void) | undefined;
	const deliver = (pid: number, exited: boolean) => {
		const cbs = waiting.get(pid);
		if (!cbs) return;
		waiting.delete(pid);
		for (const cb of cbs) cb(exited);
	};
	const failAll = () => { for (const pid of [...waiting.keys()]) deliver(pid, false); };
	const close = () => {
		if (closed) return;
		closed = true;
		signal?.removeEventListener("abort", close);
		stopTrace?.();
		stopZero?.();
		closeCtrl.abort();
		failAll();
	};
	if (signal?.aborted) close();
	else signal?.addEventListener("abort", close, { once: true });
	const runDrain = async () => {
		try {
			while (!closed && waiting.size) {
				if (!lazy) await waitForIdleOrBoost(lease, closeCtrl.signal, flushCtrl.signal).catch(() => undefined);
				if (closed || !waiting.size) break;
				needDrain = false;
				let snap: TraceTail;
				try { snap = await trace.read(); }
				catch (error) {
					if (hasErrorCode(error, "EAGAIN") || (error instanceof Error && error.message === "execution_domain_unavailable:EAGAIN")) return;
					return failAll();
				}
				for (const pid of [...waiting.keys()])
					if (snap.byPid.get(pid)?.at(-1)?.name === "terminated") deliver(pid, true);
				if (!needDrain) break;
			}
		} finally { drainPromise = undefined; }
	};
	const trigger = () => {
		if (closed || !waiting.size) return;
		needDrain = true;
		drainPromise ??= runDrain();
	};
	const activate = () => {
		if (live || closed) return;
		live = true;
		stopTrace = domain.onTrace(trigger);
		stopZero = domain.onPopulatedZero(trigger);
		trigger();
	};
	if (!lazy) activate();
	return {
		activate,
		close,
		watch(pid: number, onExit: (exited: boolean) => void, watchSignal?: AbortSignal): void {
			if (closed || watchSignal?.aborted) { onExit(false); return; }
			let set = waiting.get(pid);
			if (!set) waiting.set(pid, (set = new Set()));
			const finish = (exited: boolean) => {
				watchSignal?.removeEventListener("abort", onAbort);
				if (!set!.delete(finish)) return;
				if (!set!.size && waiting.get(pid) === set) waiting.delete(pid);
				onExit(exited);
			};
			const onAbort = () => finish(false);
			watchSignal?.addEventListener("abort", onAbort, { once: true });
			set.add(finish);
			if (live) trigger();
		},
		async flush() {
			flushCtrl.abort();
			stopTrace?.();
			stopZero?.();
			if (drainPromise) await drainPromise;
			if (!closed && waiting.size) { trigger(); await drainPromise; }
			close();
		},
	};
}
interface LiveAdoptabilityResult {
	readonly reason: string;
	readonly transient?: boolean;
}
function registerSessionWriter(
	session: ActiveSession,
	writer: SessionWriter,
	initialWrites?: readonly TracedWrite[],
): void {
	session.writeIndex.register(writer, initialWrites);
	session.task.ownWriters.push(writer);
	if (writer.pid !== undefined) {
		let list = session.writersByPid.get(writer.pid);
		if (!list) session.writersByPid.set(writer.pid, (list = []));
		list.push(writer);
	}
}
function unregisterSessionWriter(session: ActiveSession, writer: SessionWriter): void {
	session.writeIndex.unregister(writer, true);
	const ownIdx = session.task.ownWriters.lastIndexOf(writer);
	if (ownIdx >= 0) session.task.ownWriters.splice(ownIdx, 1);
	if (writer.pid !== undefined) {
		const list = session.writersByPid.get(writer.pid);
		if (list) {
			const idx = list.lastIndexOf(writer);
			if (idx >= 0) list.splice(idx, 1);
			if (!list.length) session.writersByPid.delete(writer.pid);
		}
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
const isWhiteoutStat = (stat: BigIntStats): boolean => stat.isCharacterDevice() && stat.rdev === 0n;
function privateLayerLocation(session: Pick<ActiveSession, "mounts" | "privateUpper">, target: string) {
	const live = resolvePrivateOverlay(session.mounts, target);
	const upperDir = live ? live.overlay.upperDir : session.privateUpper;
	const relative = live ? live.relative : target.replace(/^\/+/, "");
	return { live: live?.overlay, upperDir, relative, backingPath: relative ? path.join(upperDir, relative) : upperDir };
}
type PrivateUpperSnapshot = ReadonlyMap<Exclude<SessionMountLayer, { readonly kind: "workspace" }>, { readonly stat: BigIntStats; readonly entries: ReadonlySet<string> }>;
/** Only an owned regular file can replace an opaque private name in a validation. */
function versionedInput(
	session: ActiveSession, target: string,
	use: (physical: string, stat: BigIntStats) => string | undefined,
	upperSnapshots: PrivateUpperSnapshot,
) {
	const layer = resolveSessionMount(session.mounts, target);
	if (!layer || layer.kind === "workspace") {
		const view = resolveWorkspaceMountView(session, target);
		return view.kind === "opaque" ? undefined : view.kind === "excluded_absent" ? view.hostPrefix : view.path;
	}
	const rel = relativeFilesystemPath(layer.mountPath, target);
	const snap = upperSnapshots.get(layer);
	if (rel === undefined || !snap) return;
	if (!rel) return snap.entries.size ? undefined : target;
	const slashAt = rel.indexOf("/");
	if (!snap.entries.has(slashAt >= 0 ? rel.slice(0, slashAt) : rel)) return target;
	let untouched = true;
	try {
		let cursor = layer.upperDir;
		const segments = rel.split("/");
		for (const [i, name] of segments.entries()) {
			cursor = path.join(cursor, name);
			const stat = lstatSync(cursor, { bigint: true });
			untouched = false;
			if (i + 1 === segments.length) return stat.isFile() && stat.nlink === 1n ? use(cursor, stat) : undefined;
			if (!stat.isDirectory()) return;
		}
	} catch (error) {
		if (untouched && missing(error)) return target;
	}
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
	session: Pick<ActiveSession, "sourceRoot" | "mounts" | "projection" | "workspace">,
	logicalPath: string,
	excludedAbsentInSandbox?: ReadonlySet<string>,
):
	| { readonly kind: "host"; readonly path: string }
	| { readonly kind: "workspace"; readonly path: string }
	| { readonly kind: "excluded_absent"; readonly hostPrefix: string }
	| { readonly kind: "opaque" } {
	if (resolveSessionMount(session.mounts, logicalPath)?.kind === "private")
		return { kind: "host", path: logicalPath };
	const physical = session.projection.toPhysical(logicalPath);
	if (!physical || !session.projection.isWorkspacePhysical(physical))
		return { kind: "host", path: physical ?? logicalPath };
	const rel = relativeFilesystemPath(session.workspace.sandboxRoot, physical);
	const excludedPrefix = rel ? firstExcludedPrefix(rel, session.workspace.observationExcludes) : undefined;
	if (!excludedPrefix) return { kind: "workspace", path: physical };
	const hostPrefix = path.posix.join(session.sourceRoot, excludedPrefix);
	const sandboxAbsent = excludedAbsentInSandbox
		? excludedAbsentInSandbox.has(excludedPrefix)
		: isExactEnoent(path.posix.join(session.workspace.sandboxRoot, excludedPrefix));
	return isExactEnoent(hostPrefix) && sandboxAbsent
		? { kind: "excluded_absent", hostPrefix }
		: { kind: "opaque" };
}
const isProcessFdPath = (target: string) => /^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target);
function createSessionPathBoundary(session: ActiveSession) {
	const fsExcludes = speculativeConfig().filesystem.excludes;
	const sourcePrefix = session.sourceRoot === "/" ? "/" : `${session.sourceRoot}/`;
	const sandboxPrefix = session.workspace.sandboxRoot === "/" ? "/" : `${session.workspace.sandboxRoot}/`;
	const classify = (rawPath: string) => {
		const target = path.posix.resolve(rawPath);
		if (resolveSessionMount(session.mounts, target)?.kind === "private")
			return { kind: "private" as const, target };
		const relative =
			relativeUnderNormalizedRoot(session.workspace.sandboxRoot, sandboxPrefix, rawPath) ??
			relativeUnderNormalizedRoot(session.sourceRoot, sourcePrefix, rawPath);
		if (relative !== undefined)
			return {
				kind: "workspace" as const,
				target,
				excluded: hasExcludedSegment(relative, fsExcludes),
				hostPath: path.posix.join(session.sourceRoot, relative),
			};
		return { kind: pathContains(session.processRoot, target) ? ("process_root" as const) : ("external" as const), target };
	};
	const isPrivateShadowedHostTarget = (target: string): boolean => {
		try {
			lstatSync(privateLayerLocation(session, target).backingPath, { bigint: true });
			return true;
		} catch (error) {
			return !missing(error);
		}
	};
	const isEphemeralCandidate = (rawPath: string): boolean => {
		const info = classify(rawPath);
		return info.kind === "workspace" ? info.excluded : true;
	};
	const checkEphemeralAbsent = (target: string): boolean => {
		const checkPaths = [target];
		const loc = privateLayerLocation(session, target);
		if (loc.live) checkPaths.push(loc.backingPath);
		if (!loc.live && pathContains(session.workspace.sandboxRoot, target)) {
			checkPaths.push(session.projection.toLogical(target));
		} else if (!loc.live && pathContains(session.sourceRoot, target)) {
			const physical = session.projection.toPhysical(target);
			if (physical) checkPaths.push(physical);
		} else {
			const relFromRoot = target.replace(/^\/+/, "");
			if (relFromRoot) checkPaths.push(path.join(session.privateUpper, relFromRoot));
		}
		for (const checkPath of checkPaths) {
			try {
				if (isWhiteoutStat(lstatSync(checkPath, { bigint: true }))) continue;
				return false;
			} catch (error) {
				if (!missing(error)) return false;
			}
		}
		return true;
	};
	return { classify, isPrivateShadowedHostTarget, isEphemeralCandidate, checkEphemeralAbsent };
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
function buildSealedChildSummary(
	start: number, startOrder: number | undefined, observation: ExecutionObservation,
	output: readonly BufferedOutput[] | undefined, outputEndpoints: readonly [string, string],
	ephemeralPaths?: ReadonlySet<string>, hasWrites = false,
) {
	if (startOrder === undefined || !observation.pids?.length) return undefined;
	return {
		start, startOrder, pids: observation.pids, outputEndpoints,
		effectFree: Boolean(
			!hasWrites && !ephemeralPaths?.size && !observation.metadataChanges?.length &&
			!observation.streamMetadataObserved && !observation.controlledSocketUsed && !observation.outputStatusFlags,
		),
		outputBytes: (output ?? []).reduce((sum, part) => sum + part.data.length, 0),
	};
}
interface PreparedProcess {
	readonly computation: ProcessComputation;
	readonly request: ProcessExecutionRequest;
	readonly prototype: ExecPrototype;
	readonly scheduling: ProcessSchedulingContext;
	readonly hostIdentityDigest: Sha256Digest;
	readonly reservation: { kind: "work"; readonly key: Sha256Digest; readonly work: ProcessHandoff; readonly joined: boolean };
	readonly takeReservation: () => PreparedProcess["reservation"];
	readonly release: () => void;
}
interface ProcessComputationInput extends Omit<ExecutionResourceContext, "inputs" | "onInputSource"> {
	readonly adoptable?: boolean;
	readonly sourceRoot: string;
	readonly invocation: ToolProcessInvocation;
	readonly scope?: ExecutionScope;
	readonly signal?: AbortSignal;
}
interface ProcessSessionInput extends ProcessComputationInput {
	readonly inputs?: ResourceObjectInputs;
	readonly takeInputs?: () => ResourceObjectInputs | undefined;
	readonly workspace: SandboxWorkspaceContext;
	readonly onStaleMetadata?: (target: string) => void;
}
// The reservation belongs to a computation, even if it never needs a process tree.
function processComputation(input: ProcessComputationInput, publication: AbortSignal, registry: ProcessHandoffRegistry) {
	const lease = input.lease ?? new ComputationLease();
	const session = {
		sourceRoot: path.resolve(input.sourceRoot),
		sourceMounts: readFileSync("/proc/self/mountinfo", "utf8"),
		hasInvocation: Boolean(input.invocation),
		publication,
		lease,
		release: undefined as (() => Promise<void>) | undefined,
		adoptable: input.adoptable !== false,
		scope: snapshotExecutionScope(input.scope),
		ownWriters: [] as SessionWriter[],
		retire: (): Promise<void>[] => registry.withdrawOwner(lease, "independent"),
		computations: [] as TimelineDependency[],
		incompleteReasons: new Set<string>(),
		onUnadoptable: input.onUnadoptable,
		metrics: emptyWorldReuseMetrics() as MutableLinuxProcessReuseMetrics,
		topLevelEvidence: undefined as DynamicDependencyCertificate | undefined,
		hostIdentityDigest: undefined as Sha256Digest | undefined,
		sealedProof: undefined as SealedSessionProof | undefined,
		replayedCommands: new Set<string>(),
		invalidateReplayedCommand: undefined as ((reason: string) => void) | undefined,
	};
	return session;
}
interface SealedProofSegment {
	readonly proof: ReturnType<typeof executionDomainProof>;
	readonly validate: () => boolean;
	readonly tree: EvidenceNode;
	nodeIds?: ReadonlySet<Sha256Digest>;
}
interface SealedSessionProof {
	readonly segments: readonly SealedProofSegment[];
	readonly residualTree?: EvidenceNode;
}
type ProcessComputation = ReturnType<typeof processComputation>;
function mountsChanged(session: ProcessComputation): boolean {
	const changed = changedMountPoints(session.sourceMounts, readFileSync("/proc/self/mountinfo", "utf8"));
	if (!changed.length) return false;
	const root = path.resolve(session.sourceRoot);
	if (changed.some((mount) => pathContains(mount, root) || pathContains(root, mount))) return true;
	const changedDirs = changed.map(pathToTreeDir);
	return anyEvidenceLeaf(
		session.topLevelEvidence?.tree,
		(dep) =>
			"path" in dep &&
			changed.some(
				(mount) =>
					pathContains(mount, dep.path) ||
					(dep.kind === "file" && Boolean(dep.aliases?.some((a) => pathContains(mount, a)))) ||
					(dep.kind === "symlink" && pathContains(mount, path.resolve(path.dirname(dep.path), dep.target))),
			),
		(node) =>
			(node.flags & (EvidenceFlags.HAS_ALIASES | EvidenceFlags.HAS_SYMLINK)) === 0 &&
			!changedDirs.some((mDir) => dirOverlaps(node.dir, mDir)),
	);
}
type ActiveSession = Awaited<ReturnType<LinuxProcessReuseBackend["allocateSession"]>>["session"];
/** Preimages and final effects use the same mount-relative versions, even after process exit. */
function processInputView(session: ActiveSession, trace: TraceTail) {
	const { sourceRoot, baselineFrontier, baselineVersion, hostBaseline } = session.workspace;
	return {
		root: session.projection.workspaceRoot,
		baseline: baselineVersion,
		hostBaseline,
		modified: (path: string) => {
			if (trace.writtenPaths?.has(path)) return true;
			if (!baselineFrontier?.size) return false;
			const rel = relativeFilesystemPath(sourceRoot, path);
			return rel !== undefined && baselineFrontier.has(slash(rel));
		},
	};
}
/** Session-level private overlay interval reference: replaces per-child directory-walk pre-snapshots. */
interface PrivateInterval {
	readonly until?: number;
	readonly owned: readonly SessionWriter[];
}
type PrivateUpperEntryKind = "file" | "dir_empty" | "dir_nonempty" | "whiteout" | "other" | "unknown";
/** Immutable Stage-1 snapshot of session-private/sandbox state so Stage-2 sealing survives sandbox disposal. */
interface PrivateExitSnapshot {
	readonly excludedAbsentInSandbox: ReadonlySet<string>;
	readonly checkpointModified: ReadonlySet<string>;
	readonly hasParentNamingWrite: boolean;
	readonly namedWorkspacePaths: ReadonlySet<string>;
	readonly privateComplete: boolean;
	readonly privateShadowedPaths: readonly string[];
	readonly movedPrivatePaths?: FilesystemPathIndex | null;
	readonly allUppersEmpty: boolean;
	readonly nonEmptyUppers?: ReadonlyMap<string, ReadonlySet<string>>;
	readonly entryKind?: (upperDir: string, relative: string) => PrivateUpperEntryKind | undefined;
	readonly changedMountRoots: ReadonlySet<string>;
	readonly hasForeignExternal: boolean;
	readonly foreignPrivateWrites?: "unsafe" | ((target: string, includeDescendants?: boolean) => boolean);
}
function inspectUpperEntry(upperDir: string, relative: string): PrivateUpperEntryKind | undefined {
	const full = path.join(upperDir, relative);
	let st: BigIntStats;
	try { st = lstatSync(full, { bigint: true }); }
	catch (error) { return missing(error) || hasErrorCode(error, "ENOTDIR") ? undefined : "other"; }
	if (isWhiteoutStat(st)) return "whiteout";
	if (st.isFile()) return "file";
	if (!st.isDirectory()) return "other";
	try { return readdirSync(full).length ? "dir_nonempty" : "dir_empty"; }
	catch { return "dir_nonempty"; }
}
function isPrivateShadowedInSnapshot(
	session: Pick<ActiveSession, "mounts" | "privateUpper">,
	snap: PrivateExitSnapshot,
	target: string,
	checkDirContent: boolean,
): boolean {
	if (snap.allUppersEmpty) return false;
	const loc = privateLayerLocation(session, target);
	if (!snap.nonEmptyUppers?.has(loc.upperDir)) return false;
	if (!loc.relative) return checkDirContent;
	for (let key = loc.relative; key && key !== "."; key = path.dirname(key)) {
		const kind = snap.entryKind?.(loc.upperDir, key);
		if (!kind) continue;
		if (kind === "whiteout" || (kind !== "dir_empty" && kind !== "dir_nonempty")) return true;
		if (key === loc.relative && checkDirContent && kind === "dir_nonempty") return true;
	}
	return false;
}
function hasPrivateBackingInSnapshot(
	session: Pick<ActiveSession, "mounts" | "privateUpper">,
	snap: PrivateExitSnapshot,
	target: string,
	regularOnly = false,
): boolean {
	if (snap.allUppersEmpty) return false;
	const loc = privateLayerLocation(session, target);
	if (!snap.nonEmptyUppers?.has(loc.upperDir)) return false;
	if (!loc.relative) return !regularOnly;
	const kind = snap.entryKind?.(loc.upperDir, loc.relative);
	return regularOnly ? kind === "file" || kind === "unknown" : kind !== undefined;
}
function hasPrivateInterferenceInSnapshot(snap: PrivateExitSnapshot, target: string, includeDescendants = false): boolean {
	const writes = snap.foreignPrivateWrites;
	return Boolean(writes && (writes === "unsafe" || writes(target, includeDescendants)));
}
function collectNamingWrites(
	writes: readonly WorkspaceWriteRecord[] | undefined,
	namedWorkspacePaths: Set<string>,
): boolean {
	let hasParent = false;
	for (const op of writes ?? []) {
		if (!op.naming) continue;
		for (const operand of op.operands) {
			if (operand.path.split("/").includes("..")) hasParent = true;
			else namedWorkspacePaths.add(slash(path.posix.normalize(operand.path)));
		}
	}
	return hasParent;
}
async function snapshotPrivateExit(
	session: ActiveSession,
	observations: readonly ExecutionObservation[],
	effects: WorkspaceTransactionDiff,
	external: Awaited<ReturnType<typeof privateCommits>>,
	interval: PrivateInterval,
	live = false,
	inheritedRuns?: readonly DynamicDependencyCertificate[],
): Promise<PrivateExitSnapshot> {
	const excludes = session.workspace.observationExcludes;
	const excludedPrefixes = new Set<string>(excludes);
	const checkExcluded = (raw: string) => {
		const physical = session.projection.isWorkspacePhysical(raw) ? raw : session.projection.toPhysical(raw);
		const rel = physical && relativeFilesystemPath(session.workspace.sandboxRoot, physical);
		const prefix = rel ? firstExcludedPrefix(rel, excludes) : undefined;
		if (prefix) excludedPrefixes.add(prefix);
	};
	for (const part of observations) {
		for (const item of part.paths) checkExcluded(item.path);
		for (const lock of part.locks ?? []) checkExcluded(lock.path);
	}
	for (const eff of effects.effects) checkExcluded(eff.logicalPath);
	const excludedAbsentInSandbox = new Set<string>();
	for (const prefix of excludedPrefixes) {
		if (isExactEnoent(path.posix.join(session.workspace.sandboxRoot, prefix))) excludedAbsentInSandbox.add(prefix);
	}
	const checkpointModified = new Set<string>(session.workspace.checkpointModified?.() ?? []);
	let hasParentNamingWrite = false;
	const namedWorkspacePaths = new Set<string>();
	for (const writer of session.task.ownWriters) {
		if (collectNamingWrites(writer.workspaceWrites, namedWorkspacePaths)) hasParentNamingWrite = true;
	}
	const ownedSet = new Set(interval.owned);
	let privateComplete = true;
	let hasForeignExternal = false;
	let hasOtherWriters = false;
	const privateShadowedPaths: string[] = [];
	for (const writer of session.task.ownWriters) {
		if (ownedSet.has(writer)) continue;
		hasOtherWriters = true;
		if (writer.endedAt === undefined || Boolean(writer.external?.length)) hasForeignExternal = true;
		if (writer.endedAt === undefined || !writer.external) {
			privateComplete = false;
		} else {
			for (const ext of writer.external) privateShadowedPaths.push(path.posix.resolve(ext));
		}
	}
	const topEntriesByUpper = new Map<string, ReadonlySet<string>>();
	const changedMountRoots = new Set<string>();
	const inspectUpper = (upperDir: string) => {
		if (topEntriesByUpper.has(upperDir)) return;
		let topEntries: string[];
		try { topEntries = readdirSync(upperDir); } catch { return; }
		if (!topEntries.length) return;
		topEntriesByUpper.set(upperDir, new Set(topEntries));
	};
	inspectUpper(session.privateUpper);
	for (const mount of session.mounts) {
		if (mount.kind !== "private") continue;
		inspectUpper(mount.upperDir);
		try {
			const curUpper = lstatSync(mount.upperDir, { bigint: true });
			if (!mount.initialUpperStat || !sameDirRootMetadata(curUpper, mount.initialUpperStat))
				changedMountRoots.add(mount.mountPath);
		} catch {
			changedMountRoots.add(mount.mountPath);
		}
	}
	const allUppersEmpty = topEntriesByUpper.size === 0;
	let entryKind: PrivateExitSnapshot["entryKind"];
	if (!allUppersEmpty) {
		const cache = new Map<string, PrivateUpperEntryKind | null>();
		const hasTopSegment = (upperDir: string, rel: string): boolean => {
			const tops = topEntriesByUpper.get(upperDir);
			if (!tops) return false;
			const slashAt = rel.indexOf("/");
			return tops.has(slashAt >= 0 ? rel.slice(0, slashAt) : rel);
		};
		if (live) {
			entryKind = (upperDir, rel) => {
				if (!hasTopSegment(upperDir, rel)) return undefined;
				const key = `${upperDir}\0${rel}`;
				let hit = cache.get(key);
				if (hit === undefined) {
					hit = inspectUpperEntry(upperDir, rel) ?? null;
					cache.set(key, hit);
				}
				return hit ?? undefined;
			};
		} else {
			const prewarmTarget = (raw: string) => {
				if (!raw.startsWith("/")) return;
				const target = isNormalizedAbsolutePosix(raw) ? raw : path.resolve(raw);
				const loc = privateLayerLocation(session, target);
				if (!loc.relative || !hasTopSegment(loc.upperDir, loc.relative)) return;
				for (let rel = loc.relative; rel && rel !== "."; rel = path.dirname(rel)) {
					const key = `${loc.upperDir}\0${rel}`;
					if (cache.has(key)) break;
					cache.set(key, inspectUpperEntry(loc.upperDir, rel) ?? null);
				}
			};
			for (const part of observations) {
				for (const item of part.paths) prewarmTarget(item.path);
				for (const lock of part.locks ?? []) prewarmTarget(lock.path);
				for (const p of part.externalWrittenParents ?? []) prewarmTarget(p);
			}
			for (const p of external.before.keys()) prewarmTarget(p);
			if (inheritedRuns?.length) {
				const privateMountDirs = session.mounts
					.filter((m) => m.kind === "private" && topEntriesByUpper.has(m.upperDir))
					.map((m) => pathToTreeDir(m.mountPath));
				const hasRootUpper = topEntriesByUpper.has(session.privateUpper);
				for (const run of inheritedRuns) {
					anyEvidenceLeaf(
						run.tree,
						(dep) => {
							if ("path" in dep) {
								prewarmTarget(dep.path);
								if (dep.kind === "file" && dep.aliases) for (const a of dep.aliases) prewarmTarget(a);
							}
							return false;
						},
						(node) => !hasRootUpper && !privateMountDirs.some((mDir) => dirOverlaps(node.dir, mDir)),
					);
				}
			}
			entryKind = (upperDir, rel) => {
				if (!hasTopSegment(upperDir, rel)) return undefined;
				const hit = cache.get(`${upperDir}\0${rel}`);
				return hit === undefined ? "unknown" : (hit ?? undefined);
			};
		}
	}
	const foreignPrivateWrites =
		hasOtherWriters &&
		(!allUppersEmpty || hasForeignExternal || external.before.size > 0 || observations.some((p) => p.externalWrittenParents?.length))
			? await session.writeIndex.snapshotForeignPrivate(session, session.task.ownWriters, session.sealing.privateTraceSince ?? 0, interval.until ?? monotonicMs(), interval.owned)
			: undefined;
	const movedPrivatePaths: FilesystemPathIndex | null | undefined =
		[...external.before.values()].some((dep) => dep?.kind === "absence")
			? ((await session.writeIndex.collectMovedPrivatePaths(session.task.ownWriters)) ?? null)
			: undefined;
	return {
		excludedAbsentInSandbox, checkpointModified, hasParentNamingWrite, namedWorkspacePaths,
		privateComplete, privateShadowedPaths, movedPrivatePaths, allUppersEmpty,
		...(allUppersEmpty ? {} : { nonEmptyUppers: topEntriesByUpper, entryKind }), changedMountRoots, hasForeignExternal, foreignPrivateWrites,
	};
}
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
function effectNames(event: Extract<OrderedEffectEvent, { kind: "workspace" }>) {
	const names = [event.path, ...(event.aliases ?? []), ...(event.afterAliases ?? [])];
	if (event.object) names.push(event.object.path);
	return names;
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
		const names = effectNames(event);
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
/** The live proof covers every resolved input. Every effect name must also have a witnessed preimage. */
async function independentOfEdits(plan: ReadyProcessPlan, edits: InMemoryFileOverlay, signal: AbortSignal) {
	try {
		const { prototype } = plan.certificate;
		const program = await captureFileDigest(prototype.executablePath, Infinity, signal, false);
		const objects = new Set<string>();
		for (const [name, change] of edits) {
			const stat = lstatSync(name, { bigint: true });
			if (!stat.isFile() || stat.nlink !== 1n || realpathSync.native(name) !== name || !identifiesFileObject(change.beforeIdentity, stat)) return false;
			objects.add(fileObjectKey(stat));
		}
		const overlaps = (node: Pick<BigIntStats, "dev" | "ino">) => objects.has(fileObjectKey(node));
		if (overlaps(program.stat) || prototype.executableDigest !== `sha256:${program.hash}`) return false;
		const proofs = plan.validation.proofs;
		if (!proofs) return false;
		for (const [name, proof] of proofs)
			if (edits.has(name) || (proof.resolvedPath && edits.has(proof.resolvedPath)) ||
				(proof.kind === "absence" && (edits.has(proof.existingPrefix) || edits.has(proof.firstMissing))) ||
				proof.chain.some(overlaps) || proof.resolvedChain?.some(overlaps)) return false;
		for (const effect of plan.certificate.result.journal)
			if (effect.kind === "workspace" && effectNames(effect).some(target => !proofs.has(target))) return false;
		return true;
	} catch { signal.throwIfAborted(); return false; }
}
interface ProcessConsumer {
	readonly projection: ExecutionPathProjection;
	readonly scope?: ExecutionScope;
	readonly signal?: AbortSignal;
	readonly session?: ActiveSession;
	readonly inputs?: ProcessWait["inputs"];
	readonly computation?: ProcessComputation;
	readonly watch?: RootWatchState;
	readonly delivery: "ready" | "delivered" | {
		onRetryAfterDelivery?: () => void;
		acquireExecution?: ExecutionResourceContext["acquireExecution"];
	};
	readonly producer?: Pick<ProcessHandoff, "lease" | "advance"> & { readonly projectOutputs?: boolean };
	readonly waiterLease?: ComputationLease;
}
interface ObservedImage {
	readonly pid: number;
	readonly executable: string;
	readonly outputEndpoints: readonly [string, string];
	readonly getImage: () => ReturnType<typeof inspectHeldExecProcessSync>;
	readonly installed: { dev: bigint; ino: bigint };
	readonly prototype?: ExecPrototype;
	readonly resolve: () => Promise<ExecPrototype | undefined>;
}
type ActorImageRecorder = (image: ObservedImage) => void;
interface ObservedProcessResult {
	readonly prototype: ExecPrototype;
	readonly observation: ExecutionObservation;
	readonly exit: ExitOutcome;
	readonly observedProcessMs: number;
}
interface ProcessReservation {
	readonly weakKey: Sha256Digest;
	readonly work: ProcessHandoff;
	readonly commandKey: string;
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
	readonly computation: TimelineInterval;
	readonly controlledSockets?: readonly NonNullable<ReturnType<typeof controlledSubcomputeChannel>>[];
	readonly validate?: () => boolean;
	readonly reservation?: ProcessReservation;
	readonly task?: ProcessComputation;
	readonly lease?: ComputationLease;
	readonly scope?: ExecutionScope;
	readonly signal: AbortSignal;
}
/** A literal " (deleted)" in the installed name is valid while the image still has links. */
function installedImage(name: string, source: string) {
	const deletedSuffix = " (deleted)";
	const installedStat = name.endsWith(deletedSuffix) ? statSync(source, { bigint: true }) : undefined;
	return { executable: installedStat?.nlink === 0n ? name.slice(0, -deletedSuffix.length) : name, installedStat };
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
interface NativeObservation extends Pick<ExecutionResourceContext, "inputs" | "lease"> {
	readonly scope?: ExecutionScope;
	closed: boolean;
	readonly reuseEnabled: boolean;
	readonly computations: TimelineDependency[];
	readonly heldClock: ActorHeldClock;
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
	readonly tree?: EvidenceNode;
	readonly taints: readonly ProvenanceTaint[];
}
/** Linux-only process substrate. Unavailable dependencies remove the route instead of weakening it. */
export class LinuxProcessReuseBackend {
	readonly configuration = currentSpeculativeConfiguration();
	private readonly observations = new AsyncLocalStorage<NativeObservation>();
	useWorkspaceSandbox(workspace: WorkspaceSandboxService): void {
		this.sharedWorkspace = workspace;
	}
	private get replayWorkspace(): WorkspaceSandboxService {
		return this.sharedWorkspace ?? (this.ownedWorkspace ??= new WorkspaceSandboxService(this.store));
	}
	canAdoptProcess(): boolean {
		return canReplayObservedProcess();
	}
	/** Observe acknowledged child adoptions and held-exec timings inside one native Actor call. */
	async observeBindings<Value>(
		scope: ExecutionScope,
		execute: () => Promise<Value>,
		observe: (computations: readonly TimelineDependency[]) => void,
		inputs?: ExecutionResourceContext["inputs"],
		reuseEnabled = true,
		lease?: ComputationLease,
	): Promise<Value> {
		const observation: NativeObservation = {
			scope: snapshotExecutionScope(scope),
			closed: false,
			reuseEnabled,
			inputs: reuseEnabled ? inputs : undefined,
			lease,
			computations: [] as TimelineDependency[],
			heldClock: new ActorHeldClock(),
		};
		try {
			return await this.observations.run(observation, execute);
		} finally {
			observation.closed = true;
			try {
				observe(Object.freeze([...observation.computations, ...observation.heldClock.dependencies()]));
			} catch {
				/* Observation accounting cannot replace the native result or error. */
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
	private nativeRetirement?: Promise<void>;
	private readonly handoffs: ProcessHandoffRegistry;
	private readonly publications = new RuntimeLifecycleLane();
	private publicationController = new AbortController();
	private activeIntervalPublications = 0;
	private dirtyFlushPending = false;
	private dirtyFlushRunning = false;
	private readonly observedExitByInput: BoundedRecencyMap<string, string>;
	private readonly unstableCommands: BoundedRecencyMap<string, true>;
	private readonly replayedCommandConsumers = new Map<string, Set<ProcessComputation>>();
	private readonly counters: MutableLinuxProcessReuseMetrics = emptyWorldReuseMetrics();
	private readonly actorCounters: MutableLinuxProcessReuseMetrics = emptyWorldReuseMetrics();
	private readonly rootWatchers = new Map<string, RootWatchState>();
	private readonly activeSessionProbes = new Set<{ readonly root: string; readonly probes: SessionProbes }>();
	private sharedWorkspace?: WorkspaceSandboxService;
	private ownedWorkspace?: WorkspaceSandboxService;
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
		this.sharedWorkspace = options.workspaceSandbox;
		this.handoffs = new ProcessHandoffRegistry(
			this.store,
			Math.min(speculativeConfig().processReuse.maxCaptureBytes, this.store.limits.maxBytes),
		);
		this.planner = new ProcessReusePlanner({
			store: this.store,
			residentArtifacts: this.handoffs.residentArtifacts,
		});
		this.handoffs.onDirtyPressure = () => this.scheduleDirtyFlush(true);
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
					this.dirtyFlushPending = false;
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
	notifyWorkspaceWrites(sourceRoot: string): void {
		const root = path.resolve(sourceRoot);
		for (const active of this.activeSessionProbes) {
			if (active.root === root) active.probes.trigger();
		}
	}
	private recordObservedStability(commandKey: string, prototype: ExecPrototype, weakKey: Sha256Digest, certificate: ProcessProvenanceCertificate): boolean {
		if (this.unstableCommands.has(commandKey)) return false;
		const stabilityKey = weakKey === certificate.weakKey
			? certificate.strongKey
			: sha256Digest(`${weakKey}\0${certificate.strongKey}`);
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
			const { weakKeys } = processLookupKeys(prototype);
			void this.publications.track(
				this.store
					.deleteByWeakKeys(prototype.executablePath, weakKeys)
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
	private watchRoot(collector: ReadyBackend["collector"], sourceRoot: string): RootWatchState {
		const root = path.resolve(sourceRoot);
		const existing = this.rootWatchers.get(root);
		if (existing && !existing.domain.closed && existing.proof.version() !== undefined) return existing;
		if (existing) {
			existing.domain.close();
			this.rootWatchers.delete(root);
		}
		const domain = collector.open();
		const watchReason = domain.watch([root]) ?? "";
		const proof = bindExecutionDomainProof(domain, root, watchReason, { owned: false });
		const state: RootWatchState = {
			root,
			domain,
			proof,
			validationCache: createSharedValidationCache(),
			facts: createDomainFactBacking(root),
		};
		this.rootWatchers.set(root, state);
		return state;
	}
	private closeRootWatchers(): void {
		for (const state of this.rootWatchers.values()) state.domain.close();
		this.rootWatchers.clear();
	}
	private markDelivered(work: ProcessHandoff): void {
		this.handoffs.delivered(work);
		this.syncHeldExecFilter();
	}
	private runPromotablePublication<T>(lease: ComputationLease | undefined, run: () => Promise<T>): Promise<T> {
		if (!lease) return runDetachedPublication(run);
		return runDetachedPublication(() =>
			withPromotablePriority((setBoosted) => {
				const stop = lease.onBoost(setBoosted);
				return run().finally(stop);
			}),
		);
	}
	private schedulePromotablePublication(lease: ComputationLease | undefined, run: () => Promise<void>): Promise<void> {
		return this.publications.track(this.runPromotablePublication(lease, run));
	}
	private yieldPublication(lease: ComputationLease | undefined, signal: AbortSignal): Promise<void> {
		return waitForIdleOrBoost(lease, signal, undefined, true);
	}
	private scheduleDirtyFlush(immediate = false): void {
		if (this.disposal || this.publicationController.signal.aborted) return;
		this.dirtyFlushPending = true;
		if (this.dirtyFlushRunning) return;
		if (!immediate && this.activeIntervalPublications > 0) return;
		this.dirtyFlushPending = false;
		this.dirtyFlushRunning = true;
		const signal = this.publicationController.signal;
		const flush = async () => {
			try {
				await waitForForegroundIdle(signal).catch(() => undefined);
				const written = await this.handoffs.flushDirty(
					(entries, flushSignal) => this.store.putBatch(entries, flushSignal),
					(key) => !this.unstableCommands.has(key),
					signal,
				);
				if (written > 0 && !signal.aborted) this.syncHeldExecFilter();
			} finally {
				this.dirtyFlushRunning = false;
				if ((this.dirtyFlushPending || this.handoffs.hasDirty) && !signal.aborted && !this.disposal) {
					this.dirtyFlushPending = false;
					this.scheduleDirtyFlush();
				}
			}
		};
		void this.publications
			.serialize(() => this.store.artifacts.runWithCapture(undefined, () => runDetachedPublication(flush)))
			.catch((error) => this.setError(undefined, `history:${errorMessage(error)}`));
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
		invocation: ToolProcessInvocation, request: ProcessExecutionRequest, projection: ExecutionPathProjection,
		environment = definedProcessEnvironment(request.environment), scheduling?: ProcessSchedulingContext,
		preCapturedDynamic?: ReturnType<typeof captureHostProcessIdentitySync>,
	) {
		const platform = this.resolvedPlatformFingerprint ?? (await this.resolvePlatformFingerprint());
		const resolved = preCapturedDynamic?.scheduling ?? scheduling ?? forkedProcessScheduling(captureProcessSchedulingSync(process.pid));
		const dynamic = preCapturedDynamic ?? captureHostProcessIdentitySync(resolved);
		return {
			prototype: await topLevelProcessPrototype(invocation, request, environment, projection, platform, dynamic),
			scheduling: resolved,
			hostIdentityDigest: digestObject(dynamic),
		};
	}
	private async processJournal(effects: ProcessPublication["effects"], events: readonly BufferedOutput[]): Promise<OrderedEffectEvent[]> {
		const items = effects.kind === "proven" ? [...effects.workspace.effects, ...effects.external.changes.map((change) => ({ logicalPath: slash(change.target), change }))] : [];
		const effectState = async (change: (typeof items)[number]["change"], side: "before" | "after"): Promise<WorkspaceEffectState> => {
			if (change.kind === "directory") return change[side] ? { kind: "directory", ...directoryState(change[side]!) } : { kind: "absent" };
			if (change.kind === "symlink") return change[side] ? { kind: "symlink", target: change[side]!.target, targetDigest: change[side]!.targetDigest } : { kind: "absent" };
			if (isDigestFileMutation(change.operation)) {
				const mode = change[side === "before" ? "beforeMode" : "afterMode"];
				const modified = side === "before" ? change.beforeModified : change.afterModified;
				if (mode === undefined || !change.contentDigest || change.contentSize === undefined)
					throw new Error("transaction metadata effect state is unavailable");
				return { kind: "file_metadata", contentDigest: change.contentDigest, size: change.contentSize, mode, ...(modified ? { modified } : {}) };
			}
			const content = change[side];
			const mode = change[side === "before" ? "beforeMode" : "afterMode"];
			if (content === undefined) return { kind: "absent" };
			if (mode === undefined) throw new Error("transaction file mode is unavailable");
			return { kind: "file", data: await publishContent(content, this.store), mode, ...(side === "after" && change.afterModified ? { modified: change.afterModified } : {}) };
		};
		const workspaceJournal = items.length
			? await mapFilesystem(items, async ({ logicalPath, change }): Promise<OrderedEffectEvent> => {
					const [before, after] = await Promise.all([effectState(change, "before"), effectState(change, "after")]);
					return { sequence: 0, kind: "workspace", path: logicalPath, before, after, ...(change.kind !== "directory" && change.kind !== "symlink" ? projectFileMutation(change) : {}) };
				})
			: [];
		const outputJournal = events.length
			? await mapFilesystem(events, async (event): Promise<OrderedEffectEvent> => ({ sequence: 0, kind: "output", fd: event.fd, data: await this.store.artifacts.put(event.data) }))
			: [];
		return [...workspaceJournal, ...outputJournal].map((entry, sequence) => ({ ...entry, sequence }));
	}
	/** The consumer probes exact, byte-stream and silent-stderr keys. Publish one proven form. */
	private replayPrototype(prototype: ExecPrototype, result: ProcessCertificateInput["result"]) {
		if (result.streamMetadataObserved !== false) return prototype;
		const silent = prototype.observedOutputStreams && result.journal.every(event => event.kind !== "output");
		if (silent || (prototype.distinctObservedStderr && result.journal.every(event => event.kind === "output" && event.fd === 1))) {
			const projected = silentStderrPrototype(prototype);
			if (projected) return projected;
		}
		return silent || result.journal.every(event => event.kind === "output")
			? byteStreamPrototype(prototype) ?? prototype : prototype;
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
		if (storeFilter === undefined) {
			boundary.updateFilter();
			return;
		}
		const handoffFilter = this.handoffs.completedFilter();
		const commands =
			storeFilter.commands && handoffFilter.commands
				? [...storeFilter.commands, ...handoffFilter.commands].filter((cmd) => !this.unstableCommands.has(cmd))
				: undefined;
		boundary.updateFilter(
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
	/** Actor-path counters, excluding child reuse performed inside speculative worlds. */
	actorMetrics(): LinuxProcessReuseMetrics {
		return Object.freeze({ ...this.actorCounters });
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
	/** Eagerly warm sandbox probes and held-exec boundary in parallel with early LLM work. */
	prewarm(): void {
		if (this.disposal || this.nativeRetirement || process.platform !== "linux") return;
		if (!this.ready) void this.resolveReady().catch(() => undefined);
		if (!this.heldExec) void this.heldBoundary().catch(() => undefined);
	}
	private async primeHeldExecFilter(boundary: LinuxHeldExecBoundary, signal?: AbortSignal): Promise<void> {
		if (this.store.knownFilterFast(signal) === undefined)
			await this.store.mayHaveCertificates(undefined, signal).catch(() => false);
		this.syncHeldExecFilter(boundary);
	}
	/** Observe the native launches of the actual callback, independently of its tool name or process adapter. */
	async observeNative<Value>(
		sourceRoot: string,
		scope: ExecutionScope | undefined,
		signal: AbortSignal | undefined,
		execute: () => Promise<Value>,
	): Promise<Value> {
		let boundary: LinuxHeldExecBoundary | undefined;
		try {
			if (
				!this.disposal &&
				process.platform === "linux" &&
				(this.hasReusableWork || (await this.store.mayHaveCertificates(undefined, signal)))
			) {
				const ready = await waitForCompletion(this.heldBoundary(), signal);
				if (ready.status === "completed") boundary = ready.value;
			}
		} catch {
			/* Optional native observation leaves the actual callback authoritative. */
		}
		if (!boundary) return execute();
		await this.primeHeldExecFilter(boundary, signal);
		return boundary.observe(
			{
				sourceRoot: path.resolve(sourceRoot),
				scope: snapshotExecutionScope(scope),
				signal,
				descriptors: this.hasReusableWork,
				useFilter: true,
				probe: (process: HeldExecProcess) =>
					this.decideHeldExec(process, process.scope, undefined, undefined, undefined, true),
				decide: (process: HeldExecProcess) => this.decideHeldExec(process, process.scope),
			},
			execute,
		);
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
				const result = await this.captureActorExecution(request, options);
				return result ?? execute(request);
			},
		});
	}
	private reserveHandoff(
		prototype: ExecPrototype,
		scope: ExecutionScope | undefined,
		lease: ComputationLease,
		signal?: AbortSignal,
		demand?: ComputationLease,
	): ProcessReservation | undefined {
		if (!scope || signal?.aborted) return undefined;
		const commandKey = processCommandKey(prototype.executablePath, prototype.argvDigest);
		if (this.unstableCommands.has(commandKey)) return undefined;
		const weakKey = processWeakKey(prototype);
		return {
			weakKey,
			commandKey,
			work: this.handoffs.begin(
				{ key: weakKey, scope },
				{ executablePath: prototype.executablePath, lease, ...(demand ? { demand } : {}), commandKey },
			),
		};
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
			const channel = controlledSubcomputeChannel(request.environment);
			const topCommandKey = processCommandKey(invocation.shell, [invocation.shell, ...shellArguments(invocation, request.command)]);
			const cached =
				this.handoffs.mayHaveCommand(topCommandKey, invocation.shell, true) ||
				(this.store.inspectAvailabilityFast(invocation.shell, () => topCommandKey, request.signal) ??
					(await TimelineInterval.outside(() => this.store.mayHaveCertificates(invocation.shell, request.signal))));
			const capturedDynamic = !cached && canAdopt ? captureHostProcessIdentitySync() : undefined;
			const prepare = () => this.topLevelPrototype(invocation, request, projection);
			// Only an existing lookup owns preparation time. The native cold path keeps its original clock.
			const identity = cached ? (await TimelineInterval.outside(() => TimelineInterval.collect(prepare))).output : undefined;
			const prototype: ExecPrototype | (() => Promise<ExecPrototype | undefined>) | undefined = canAdopt
				? (identity?.prototype ??
					(() =>
						this.topLevelPrototype(
							invocation,
							{ ...request, signal: publishSignal },
							projection,
							undefined,
							capturedDynamic?.scheduling,
							capturedDynamic,
						).then((r) => r.prototype)))
				: undefined;
			const scheduling = canAdopt ? (identity?.scheduling ?? capturedDynamic?.scheduling) : undefined;
			const lease = nativeObs?.lease ?? new ComputationLease();
			const release = () => this.handoffs.withdrawOwner(lease);
			lifetime.defer(release);
			let top: ProcessHandoff | undefined;
			const keys = identity && processLookupKeys(identity.prototype);
			if (keys) {
				const result = await TimelineInterval.outside(async () => {
					let settle: ((consumed: boolean) => void) | undefined;
					try {
						if (this.unstableCommands.has(keys.commandKey)) return;
						const acquired = await this.acquireProcess(keys, {
							projection, scope: actorScope, signal: request.signal, waiterLease: lease, delivery: "delivered",
							producer: prototype && actorScope && !publishSignal.aborted ? { lease, projectOutputs: false } : undefined,
						});
						if (acquired.kind === "work") {
							top = acquired.work;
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
							!acquired.producer.lease.wholeClaimed
						) {
							await acquired.producer.lease.claimCommit(() => replay.commitEffects());
						} else {
							await replay.commitEffects();
						}
						committed = true;
						for (const event of replay.output) request.onData(event.data);
						TimelineInterval.use(replay.computation.computation);
						this.recordHit(undefined, acquired, replay.observedMs, true, actorScope);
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
			const files = this.fileInputs(options.sourceRoot, publishSignal, nativeObs?.inputs);
			const disposeFiles = releaseOnce(() => files?.[Symbol.asyncDispose]());
			// Watch from before execution; post-exit hashes alone cannot establish what the process read.
			const rootWatch = this.watchRoot(ready.collector, options.sourceRoot);
			const proof = rootWatch.proof;
			if (proof.reason) {
				await Promise.resolve(disposeFiles()).catch(() => undefined);
				throw new Error(proof.reason);
			}
			const recording = ready.collector.open();
			let trace: ReturnType<typeof traceTail>;
			try {
				trace = traceTail(executionRecords(recording.trace()), request.cwd, { liveProbe: false });
			} catch (error) {
				recording.close();
				await Promise.resolve(disposeFiles()).catch(() => undefined);
				throw error;
			}
			const closeTrace = releaseOnce(() => {
				void Promise.resolve(trace[Symbol.asyncDispose]()).catch(() => undefined).finally(() => recording.close());
			});
			const childStage2: Array<{ readonly promise: Promise<void>; readonly demand: ComputationLease }> = [];
			lifetime.defer(() => {
				const releaseAll = () => { closeTrace(); void Promise.resolve(disposeFiles()).catch(() => undefined); };
				if (childStage2.length)
					void this.publications.track(Promise.allSettled(childStage2.map((c) => c.promise)).finally(releaseAll));
				else releaseAll();
			});
			const command = recording.launch([invocation.shell, ...shellArguments(invocation, request.command)]);
			const began = performance.now();
			let outputEndpoints: readonly [string, string] | undefined;
			const replayed = new Map<number, ReplayedActorChild>();
			const canPublishCompleted = Boolean(actorScope) || speculativeConfig().processReuse.persistCompletedCertificates;
			const topReservation: ProcessReservation | undefined =
				top && keys ? { weakKey: keys.weakKey, commandKey: keys.commandKey, work: top }
				: typeof prototype === "object" && !request.signal?.aborted ? this.reserveHandoff(prototype, actorScope, lease, publishSignal) : undefined;
			const rootSlot: { reservation?: ProcessReservation; canReserve: boolean } = {
				reservation: topReservation,
				canReserve: !topReservation && typeof prototype === "function",
			};
			top ??= topReservation?.work;
			const mayIntercept =
				canAdopt ||
				this.hasReusableWork ||
				(await this.store.mayHaveCertificates(undefined, request.signal));
			let ended = began;
			const coldInspectBudget = speculativeConfig().processReuse.maxActorColdInspections;
			const monoToPerf = performance.now() - monotonicMs();
			const rootSince = proof.version();
			const stableDevices = speculativeConfig().processReuse.stableDevices;
			const deniedPaths = sensitivePaths(this.options.storeRoot, this.options.deniedPaths);
			const sealedNativeChildren: Array<{ readonly pid: number; readonly sealed: SealedChildSummary; readonly evidence: DynamicDependencyCertificate }> = [];
			const fallbackObservations: ExecutionObservation[] = [];
			const withNativeFacts = <T>(run: (view: FilesystemReadView, hostFacts: HostFactCache) => Promise<T>) =>
				withFilesystemReadView(undefined, async (view) => {
					syncDomainFacts(rootWatch);
					return run(view, new HostFactCache({
						view, sourceRoot: options.sourceRoot, deniedPaths, files, signal: publishSignal, backing: rootWatch.facts,
					}));
				});
			const observeAndSealNative = async (
				view: FilesystemReadView,
				hostFacts: HostFactCache,
				spec: Omit<Parameters<typeof observeExecutionInterval>[1], "platformFingerprint" | "controlledSocket"> & {
					readonly tag: "command" | "child"; readonly snap: TraceTail; readonly since: bigint | undefined;
					readonly sealedChildren?: ReturnType<typeof buildSealedChildren>; readonly requireEphemeralWrites?: boolean;
					readonly selfPid?: number; readonly canPublish: boolean;
					readonly prototype?: ExecPrototype | (() => Promise<ExecPrototype | undefined>);
					readonly computation: TimelineInterval; readonly exit: ExitOutcome; readonly cleanExit: boolean;
					readonly whole: boolean; readonly lease: ComputationLease; readonly reservation?: ProcessReservation;
					readonly signal: AbortSignal; readonly onObserved?: () => void;
					readonly resolveTrustedRuns?: (obs: ExecutionObservation) => readonly DynamicDependencyCertificate[];
					readonly onBeforeSeal?: () => ProcessReservation | undefined;
					readonly onChildSealed?: (depCert: DynamicDependencyCertificate, obs: ExecutionObservation, ephemeral?: ReadonlySet<string>) => void;
				},
			) => {
				const platformFingerprint =
					(typeof prototype === "object" ? prototype.platformFingerprint : undefined) ??
					(await this.resolvePlatformFingerprint());
				const observed = await observeExecutionInterval(
					spec.snap,
					{ ...spec, platformFingerprint, controlledSocket: channel },
					{
						guardFilesystemSemanticsWithin: [options.sourceRoot],
						hasEffectPreimage: false,
						isEphemeralCandidate: (target: string) => !stableDevices.includes(target) && !isProcessFdPath(target),
						checkEphemeralAbsent: (target: string) => {
							try { const res = view.statIfExistsSync(target, false); if (res !== undefined) return !res.stat; }
							catch (error) { return missing(error); }
							return view.stat(target, false).then(() => false, (error) => missing(error));
						},
						...(spec.requireEphemeralWrites ? { requireEphemeralWrites: true } : {}),
						...(spec.sealedChildren ? { observeOptions: { sealedChildren: spec.sealedChildren } } : {}),
					},
				);
				spec.onObserved?.();
				if ((spec.requireEphemeralWrites && observed.unsealedWrites) || !observed.observation) {
					if (spec.canPublish && spec.tag === "child") this.setError(undefined, "actor_child_unpublished:unsealed_writes", "tainted");
					return false;
				}
				const observation = observed.observation;
				const safeReplayed: ReplayedActorChild[] = [];
				let replayedOk = true;
				for (const pid of observation.pids ?? []) {
					const info = replayed.get(pid);
					if (!info) continue;
					if (
						pid === spec.selfPid || info.hasWorkspaceEffects ||
						(spec.outputEndpoints && info.outputEndpoints.some((ep) => ep !== "/dev/null" && spec.outputEndpoints!.includes(ep))) ||
						(observed.ephemeralPaths?.size && anyEvidenceLeaf(info.tree, (dep) => observed.ephemeralPaths!.has(dep.path)))
					) { replayedOk = false; break; }
					safeReplayed.push(info);
				}
				if (!spec.canPublish || !spec.prototype || !replayedOk) {
					this.handoffs.withdraw(spec.reservation?.work);
					fallbackObservations.push(observation);
					return false;
				}
				const effects = nativeIntervalEffects(observation, spec.requireEphemeralWrites ? false : observed.unsealedWrites);
				if (spec.tag === "child" && effects.kind !== "empty") {
					if (effects.kind === "unproven") this.setError(undefined, `actor_child_unpublished:${effects.reason}`, "tainted");
					fallbackObservations.push(observation);
					return false;
				}
				const activeReservation = spec.onBeforeSeal ? spec.onBeforeSeal() : spec.reservation;
				if (activeReservation && effects.kind !== "unproven" && spec.cleanExit) this.markDelivered(activeReservation.work);
				const trustedRuns = spec.resolveTrustedRuns?.(observation);
				await this.sealDetachedInterval({
					tag: spec.tag,
					env: {
						kind: "native", hostFacts, proof: proof.at(spec.since), ephemeralPaths: observed.ephemeralPaths,
						signal: spec.signal, validationCache: rootWatch.validationCache, ...(trustedRuns ? { trustedRuns } : {}),
					},
					observations: [observation],
					runs: safeReplayed.map((c) => ({ complete: true, ...(c.tree ? { tree: c.tree } : {}), taints: c.taints })),
					producer: ACTOR_PRODUCER, prototype: spec.prototype, observation,
					observedProcessMs: spec.computation.completedAt - spec.computation.startedAt,
					computation: spec.computation, exit: spec.exit, output: observation.output ?? [], effects,
					whole: spec.whole, lease: spec.lease, reservation: activeReservation, scope: actorScope, signal: spec.signal,
					controlledSocket: observation.controlledSocketUsed ? channel : undefined, requireValidateProof: true,
					onEvidenceSealed: spec.onChildSealed
						? (depCert, _evidence, transferable) => { if (transferable && depCert.complete) spec.onChildSealed!(depCert, observation, observed.ephemeralPaths); }
						: undefined,
					onUnpublished: (obs) => fallbackObservations.push(obs),
				});
				return true;
			};
			const spawn = (held: boolean) => {
				started = true;
				return runSpawn([ready.dispatcher, "--output-channel=3", ...command], {
					...request, held, streamBeyondCaptureLimit: true,
					onOutputEndpoints: (endpoints) => { outputEndpoints = endpoints; },
					onProcessTiming: (event, at) => lease.markProcess(event, at, "authoritative"),
					...(invocation.commandTransport === "stdin" ? { stdin: Buffer.from(request.command) } : {}),
				});
			};
			const childLeases: ComputationLease[] = [];
			const promoteCleanChildren: (() => void)[] = [];
			const deliverReservation = (
				slot: { reservation?: ProcessReservation; canReserve: boolean },
				resolveProto: () => Promise<ExecPrototype | undefined>,
				resLease: ComputationLease,
				resDemand: ComputationLease,
			) => {
				if (slot.reservation) { this.markDelivered(slot.reservation.work); return; }
				if (!slot.canReserve || !actorScope) return;
				void resolveProto().then((resolved) => {
					if (!resolved || !slot.canReserve || publishSignal.aborted) return;
					const res = this.reserveHandoff(resolved, actorScope, resLease, publishSignal, resDemand);
					if (res) { slot.reservation = res; this.markDelivered(res.work); }
				}).catch(() => undefined);
			};
			let exitWatcher: ReturnType<typeof createExitWatcher> | undefined;
			lifetime.defer(() => exitWatcher?.close());
			try {
			if (mayIntercept) {
				const boundary = await this.heldBoundary();
				await this.primeHeldExecFilter(boundary, request.signal);
				const root = launchImages(invocation.shell, [ready.dispatcher, command[0]!]);
				const isPublishableOutputEndpoints = (endpoints: readonly string[]): boolean =>
					endpoints.every((name) => name === "/dev/null" || /^(socket|pipe):\[\d+\]$/.test(name));
				const record: ActorImageRecorder | undefined = canAdopt ? (child) => {
					const { pid, executable, outputEndpoints } = child;
					if (
						(pid === root.pid && executable === root.executable) || replayed.has(pid) ||
						!isPublishableOutputEndpoints(outputEndpoints)
					)
						return;
					const childLease = lease.derive({ attachOwner: true });
					childLeases.push(childLease);
					const childDemand = new ComputationLease();
					const since = proof.version();
					const startedAt = performance.now();
					const slot: { reservation?: ProcessReservation; canReserve: boolean } = {
						reservation: child.prototype ? this.reserveHandoff(child.prototype, actorScope, childLease, publishSignal, childDemand) : undefined,
						canReserve: true,
					};
					const watcher = (exitWatcher ??= createExitWatcher(recording, trace, true));
					const stopBoost = childDemand.onBoost((active) => { if (active) watcher.activate(); });
					if (canPublishCompleted && actorScope) {
						promoteCleanChildren.push(() => {
							if (slot.canReserve && !publishSignal.aborted && !replayed.has(pid) && !hasNonAtimeWorkspaceMutation(rootWatch, since))
								deliverReservation(slot, () => child.resolve(), childLease, childDemand);
						});
					}
					watcher.watch(pid, (exited) => {
						stopBoost?.();
						if (!exited || publishSignal.aborted || replayed.has(pid)) {
							slot.canReserve = false;
							this.handoffs.withdraw(slot.reservation?.work);
							return;
						}
						const releaseChannelRef = channel?.retain();
						const currentChildSignal = () =>
							slot.reservation ? AbortSignal.any([publishSignal, slot.reservation.work.signal]) : publishSignal;
						childStage2.push({
							demand: childDemand,
							promise: this.schedulePromotablePublication(childDemand, async () => {
								let handedOff = false;
								try {
									await this.yieldPublication(childDemand, currentChildSignal());
									const childSignal = currentChildSignal();
									if (childSignal.aborted || replayed.has(pid)) return;
									let image;
									try { image = child.getImage(); } catch { return; }
									if (!validProcessContext(image.context)) return;
									const snap = await trace.read();
									const events = snap.byPid.get(pid);
									const terminal = events?.at(-1);
									const exitResult = terminal?.name === "terminated" ? terminal.result : undefined;
									if (!events || exitResult === undefined) return;
									const start = installedImageStart(events, child.installed);
									if (start < 0 || (exitResult & 127) !== 0 || events.slice(0, start).some((e) => e.name === "terminated")) return;
									const endpoints = image.context.outputEndpoints;
									const startOrder = events[start]?.order;
									await withNativeFacts((view, hostFacts) =>
										observeAndSealNative(view, hostFacts, {
											tag: "child", snap, since, image: image.executable, cwd: image.cwd,
											execution: { pid, start }, outputEndpoints: endpoints, outputFlags: image.outputFlags ?? [0, 0],
											captureOutput: true, scheduling: image.context.scheduling,
											requireEphemeralWrites: true, selfPid: pid, canPublish: canPublishCompleted,
											prototype: child.prototype ?? (() => child.resolve()),
											computation: new TimelineInterval(startedAt, Math.max(startedAt, events.at(-1)!.start + monoToPerf)),
											exit: { kind: "code", code: exitResult >> 8 }, cleanExit: true,
											whole: false, lease: childLease, signal: childSignal,
											onBeforeSeal: () => { slot.canReserve = false; handedOff = true; return slot.reservation; },
											onChildSealed: (depCert, childObservation, childEphemeral) => {
												const sealed = buildSealedChildSummary(
													start, startOrder, childObservation, childObservation.output, endpoints, childEphemeral,
												);
												if (sealed) sealedNativeChildren.push({ pid, sealed, evidence: depCert });
											},
										}),
									);
								} catch (error) {
									if (!currentChildSignal().aborted) this.setError(undefined, `actor_child:${errorMessage(error)}`);
								} finally {
									slot.canReserve = false;
									releaseChannelRef?.();
									if (!handedOff) this.handoffs.withdraw(slot.reservation?.work);
								}
							}),
						});
					}, publishSignal);
				} : undefined;
				const runHeldDecision = async (held: HeldExecProcess, preBarrier: boolean): Promise<HeldExecDecision> => {
					if (root.skip(held.pid)) return { kind: "continue" };
					let replayedInfo: ReplayedActorChild | undefined;
					const decision = await this.decideHeldExec(
						held, held.scope, record, channel?.identity, info => { replayedInfo = info; },
						preBarrier, rootWatch, lease,
					);
					if (decision.kind === "continue") return decision;
					return {
						...decision,
						adopted: () => {
							const out = decision.adopted?.();
							if (replayedInfo) replayed.set(held.pid, replayedInfo);
							return out;
						},
					};
				};
				output = await boundary.trace(
					{
						sourceRoot: options.sourceRoot,
						scope: snapshotExecutionScope(actorScope),
						signal: request.signal,
						descriptors: true,
						useFilter: true,
						coldLimit: canAdopt ? coldInspectBudget : 0,
						probe: (held) => runHeldDecision(held, true),
						decide: (held) => runHeldDecision(held, false),
					},
					() => spawn(true),
				);
			} else {
				output = await LinuxHeldExecBoundary.command(() => spawn(false));
			}
			} finally {
				for (const cl of childLeases) cl.detachOwner();
			}
			ended = performance.now();
			const rootInterval = output
				? { shell: invocation.shell, cwd: request.cwd, output, outputEndpoints, prototype, scheduling, computation: new TimelineInterval(began, ended), reservation: topReservation }
				: undefined;
			const rootDemand = rootSlot.reservation?.work.demand ?? new ComputationLease();
			const finishActorCommand = async () => {
				await this.yieldPublication(rootDemand, publishSignal);
				if (publishSignal.aborted || (!canAdopt && !files)) {
					exitWatcher?.close();
					rootSlot.canReserve = false;
					this.handoffs.withdraw(rootSlot.reservation?.work);
					return;
				}
				await exitWatcher?.flush();
				if (childStage2.length) {
					const releaseChildWaits = childStage2.map((child) => rootDemand.waitOn(child.demand, { boosted: rootDemand.isBoosted, signal: publishSignal }));
					try { await Promise.allSettled(childStage2.map((c) => c.promise)); }
					finally { for (const stop of releaseChildWaits) stop(); }
				}
				const snapshotTrace = await trace.read();
				await withNativeFacts(async (view, hostFacts) => {
					try {
						if (rootInterval && !publishSignal.aborted) {
							const rootCaptureOutput = canAdopt && rootInterval.output.captureComplete !== false;
							await observeAndSealNative(view, hostFacts, {
								tag: "command", snap: snapshotTrace, since: rootSince,
								image: rootInterval.shell, cwd: rootInterval.cwd,
								outputEndpoints: rootInterval.outputEndpoints, captureOutput: rootCaptureOutput,
								hostOutput: { output: rootInterval.output.output }, scheduling: rootInterval.scheduling,
								sealedChildren: buildSealedChildren(sealedNativeChildren, rootCaptureOutput, rootInterval.outputEndpoints),
								onObserved: () => closeTrace(),
								resolveTrustedRuns: (observation) => {
									const rootPidSet = new Set(observation.pids ?? []);
									const matchedSealed = sealedNativeChildren.filter((child) => rootPidSet.has(child.pid));
									const coveredPids = new Set<number>();
									for (const child of matchedSealed) for (const p of child.sealed.pids) if (p !== child.pid) coveredPids.add(p);
									return matchedSealed.filter((child) => !coveredPids.has(child.pid)).map((child) => child.evidence);
								},
								canPublish: canAdopt && canPublishCompleted && rootInterval.output.captureComplete !== false,
								prototype: rootInterval.prototype,
								computation: rootInterval.computation, exit: exitOutcome(rootInterval.output),
								cleanExit: rootInterval.output.code !== null && !rootInterval.output.signal,
								whole: true, lease, signal: publishSignal,
								onBeforeSeal: () => { rootSlot.canReserve = false; return rootSlot.reservation; },
							});
						}
					} finally {
						if (files && !publishSignal.aborted) {
							if (fallbackObservations.length) {
								await this.yieldPublication(undefined, publishSignal);
								await hostFacts.persistWorkspaceInputs(fallbackObservations);
							}
							await this.yieldPublication(undefined, publishSignal);
							await this.publishFileInputs(files, undefined, view).catch(() => undefined);
						}
						await Promise.resolve(disposeFiles()).catch(() => undefined);
					}
				});
			};
			if (rootInterval && !request.signal?.aborted && !this.disposal) {
				for (const promote of promoteCleanChildren) promote();
				if (
					canAdopt && canPublishCompleted && rootInterval.prototype &&
					rootInterval.output.captureComplete !== false && rootInterval.output.code !== null &&
					!rootInterval.output.signal && !hasNonAtimeWorkspaceMutation(rootWatch, rootSince)
				) {
					deliverReservation(
						rootSlot,
						() => (typeof rootInterval.prototype === "function" ? rootInterval.prototype() : Promise.resolve(undefined)),
						lease, rootDemand,
					);
				}
				lifetime.defer(channel?.retain());
				const publication = lifetime.move();
				void this.schedulePromotablePublication(rootDemand, () =>
					finishActorCommand()
						.finally(() => publication.dispose())
						.catch((error) => this.setError(undefined, `actor_observation:${errorMessage(error)}`)),
				);
			} else {
				rootSlot.canReserve = false;
				this.handoffs.withdraw(rootSlot.reservation?.work);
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
		void this.publications.track(runDetachedPublication(() =>
			waitForForegroundIdle(signal)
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
	/** A derived version may consume a proven live hit. It cannot wait for or reserve work on the live version. */
	async prepareProcess(input: ProcessComputationInput, request?: ProcessExecutionRequest, inherited?: InMemoryFileOverlay) {
		if (this.disposal) throw new Error("Linux process backend is disposed");
		const signal = request?.signal && input.signal ? AbortSignal.any([request.signal, input.signal])
			: request?.signal ?? input.signal ?? this.store.signal;
		signal.throwIfAborted();
		const session = processComputation(input, this.publicationController.signal, this.handoffs);
		const { sourceRoot, scope } = session;
		const projection = new ExecutionPathProjection({ sourceRoot, workspaceRoot: sourceRoot });
		const { invocation } = input;
		const ready = await this.resolveReady();
		const { prototype, scheduling, hostIdentityDigest } = await TimelineInterval.outside(() => {
			if (!request || !pathContains(sourceRoot, path.resolve(request.cwd))) throw new Error("process cwd is unmapped");
			assertInvocationMatches(invocation, request);
			return this.topLevelPrototype(invocation, request, projection);
		});
		session.hostIdentityDigest = hostIdentityDigest;
		const keys = processLookupKeys(prototype);
		const reserved = await TimelineInterval.outside(() => this.acquireProcess(keys, {
			projection, scope, signal, computation: session, waiterLease: session.lease,
			producer: inherited ? undefined : { lease: session.lease },
			delivery: inherited ? "ready" : {
				acquireExecution: input.acquireExecution, onRetryAfterDelivery: request && input.onRetryAfterDelivery,
			},
		}));
		if (reserved.kind === "work") {
			const reservation = { ...reserved, key: keys.weakKey };
			let transferred = false;
			return {
				kind: "work" as const,
				computation: session, request: request!, prototype, scheduling, hostIdentityDigest, reservation,
				takeReservation: () => { transferred = true; return reservation; },
				release: () => { if (!transferred) this.handoffs.withdraw(reserved.work); },
			};
		}
		if (reserved.kind !== "hit") {
			signal.throwIfAborted();
			if (inherited) return;
			throw new Error("process work reservation failed");
		}
		return TimelineInterval.outside(async () => {
			const { plan } = reserved;
			const admission = this.delivery(session, ready, undefined, plan);
			let accepted = false;
			try {
				if (inherited?.size && !await independentOfEdits(plan, inherited, signal)) return;
				this.trackReplayedCommandConsumer(keys.commandKey, session);
				const replay = this.prepareReplay(plan, projection, { acquired: reserved });
				let changes: SandboxWorkspaceChange[] = [];
				if (replay.hasEffects) {
					const contents = new ContentChunkPool(this.store);
					session.release = contents.retain();
					changes = await replay.changes(contents);
				}
				signal.throwIfAborted();
				if (mountsChanged(session) || admission.verifyContinuity()) return;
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
		replay?: ReadyProcessPlan,
	) {
		const controller = new AbortController();
		const { signal } = controller;
		// Only the delivery owns the live proof. Replaying an existing version transfers
		// that proof without keeping its plan or its artifact leases alive.
		let admission = replay?.proof ? { proof: replay.proof, validate: replay.validate } : undefined;
		if (replay) {
			session.topLevelEvidence = replay.certificate.dependencyCertificate;
			replay.proof = undefined;
		}
		const withdraw = () => {
			admission?.proof.close();
			admission = undefined;
		};
		const continuityReason = (proof: ReturnType<typeof executionDomainProof>) =>
			session.sealedProof?.segments.find((seg) => seg.proof.reason)?.proof.reason || proof.reason;
		const checkDynamicIdentity = (current: ReturnType<typeof captureHostProcessIdentitySync>) =>
			!session.hostIdentityDigest
				? (session.hasInvocation ? "process_identity_missing" : undefined)
				: digestObject(current) !== session.hostIdentityDigest ? "process_execution_identity_changed" : undefined;
		const verifyContinuity = () => {
			if (!admission) return signal.aborted ? "admission_disposed" : "admission_unverified";
			if (session.incompleteReasons.size) return `incomplete:${[...session.incompleteReasons].join(",")}`;
			const identityReason = checkDynamicIdentity(captureHostProcessIdentitySync());
			if (identityReason) return identityReason;
			if (!admission.validate()) return continuityReason(admission.proof) || "continuity_lost";
		};
		session.invalidateReplayedCommand = (reason: string) => {
			markSessionUnadoptable(session, reason, { transient: true });
			if (session.topLevelEvidence)
				session.topLevelEvidence = { ...session.topLevelEvidence, complete: false };
			withdraw();
		};
		let validating: Promise<ResourceValidation> | undefined;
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
		const disposed = () => admissionFailure("indeterminate", "process_session_disposed");
		const inspectAdmission = async (): Promise<ResourceValidation> => {
			if (signal.aborted) return disposed();
			try {
				ready.collector.check();
			} catch (error) {
				return admissionFailure("indeterminate", "execution_domain_unavailable", errorMessage(error));
			}
			if (session.hasInvocation && !session.hostIdentityDigest)
				return admissionFailure("indeterminate", "process_identity_missing");
			if (session.hostIdentityDigest) {
				let current: ReturnType<typeof captureHostProcessIdentitySync>;
				try { current = captureHostProcessIdentitySync(); }
				catch (error) {
					return admissionFailure("indeterminate", "process_execution_identity_unavailable", errorMessage(error));
				}
				if (checkDynamicIdentity(current)) { withdraw(); return admissionFailure("stale", "process_execution_identity_changed"); }
			}
			if (!verifyContinuity()) return { status: "valid", metrics: zeroValidationMetrics() };
			withdraw();
			const evidence = session.topLevelEvidence;
			if (!evidence) return admissionFailure("indeterminate", "process_evidence_missing");
			if (mountsChanged(session)) return admissionFailure("stale", "source_mount_policy_changed");
			const sealed = session.sealedProof;
			const activeSealed = (sealed?.segments ?? []).filter((seg) => !seg.proof.reason && seg.validate());
			const allSealedValid = sealed !== undefined && activeSealed.length === sealed.segments.length;
			const targetTree = allSealedValid
				? sealed.residualTree
				: activeSealed.length
					? partitionEvidenceTree(evidence.tree, {
							classifySubtree: (node) =>
								activeSealed.some((seg) => (seg.nodeIds ??= new Set(collectEvidenceNodes(seg.tree).map((n) => n.id))).has(node.id))
									? "drop"
									: undefined,
							classifyLeaf: (dep) => (activeSealed.some((seg) => evidenceTreeHasLeaf(seg.tree, dep)) ? "rest" : "left"),
						}).left
					: evidence.tree;
			session.sealedProof = activeSealed.length ? { segments: activeSealed, ...(targetTree ? { residualTree: targetTree } : {}) } : undefined;
			const targetCert: DynamicDependencyCertificate = activeSealed.length
				? { complete: evidence.complete, ...(targetTree ? { tree: targetTree } : {}), taints: evidence.taints }
				: evidence;
			const rootWatch = this.watchRoot(ready.collector, session.sourceRoot);
			const { proof, validation } = rootValidation(rootWatch);
			try {
				const result = await validateDynamicDependencyCertificate(targetCert, {
					acceptedTaints: acceptedReplayTaints(),
					maxFileBytes: speculativeConfig().filesystem.maxLogicalBytes,
					...validation,
					signal, failFast: true, collectProofs: true,
				});
				if (signal.aborted) return disposed();
				const metrics = { mode: "exact" as const, filesRead: result.filesRead, bytesRead: result.bytesRead };
				if (result.status === "stale") {
					const { staleDependency: dep, staleObserved, staleStage, changed } = result;
					if (dep?.kind === "metadata") onStaleMetadata?.(dep.path);
					const detail = dep ? [
						describeStaleDependency(dep, staleObserved, staleStage),
						...changed.filter(p => p !== dep.path),
					] : changed;
					return admissionFailure("stale", "process_dependency_changed", detail.filter(Boolean).join(","), metrics);
				}
				if (result.status === "indeterminate" || session.incompleteReasons.size) {
					const reasons = [...session.incompleteReasons];
					if (result.status === "indeterminate") reasons.unshift(result.reason);
					return admissionFailure("indeterminate", "process_provenance_indeterminate", reasons.join(","), metrics);
				}
				const residualValidate = targetCert.tree
					? proof.seal(iterateEvidenceLeaves(targetCert.tree), (target) => target, undefined, result.proofs, true, {
							trustCapturedChains: true,
						})
					: () => !proof.reason;
				const validate = activeSealed.length
					? () => activeSealed.every((seg) => seg.validate()) && residualValidate()
					: residualValidate;
				if (!validate())
					return admissionFailure(
						"stale",
						"process_inputs_changed_during_admission",
						continuityReason(proof),
						metrics,
					);
				admission = { proof, validate };
				return { status: "valid", metrics };
			} catch (error) {
				if (signal.aborted) return disposed();
				throw error;
			} finally {
				if (admission?.proof !== proof) proof.close();
			}
		};
		const validate = () =>
			(validating ??= inspectAdmission().finally(() => {
				validating = undefined;
			}));
		return {
			lease: session.lease,
			computationDependencies: () => Object.freeze([...session.computations]),
			unadoptable: () => session.incompleteReasons.size > 0,
			evidenceBytes: () =>
				session.topLevelEvidence?.tree
					? collectEvidenceNodes(session.topLevelEvidence.tree).reduce((sum, node) => sum + node.ownBytes, 0)
					: 0,
			metrics: () => Object.freeze({ ...session.metrics }),
			validate,
			verifyContinuity,
			dispose: async () => {
				this.untrackReplayedCommandConsumer(session);
				session.invalidateReplayedCommand = undefined;
				session.onUnadoptable = undefined;
				session.sealedProof = undefined;
				controller.abort();
				withdraw();
				try {
					await session.release?.();
				} finally {
					await validating?.catch(() => undefined);
				}
			},
		} satisfies ProcessDelivery;
	}
	private createSession(
		allocated: Awaited<ReturnType<LinuxProcessReuseBackend["allocateSession"]>>,
		externalSignal: AbortSignal | undefined,
		takeInputs: (() => ResourceObjectInputs | undefined) | undefined,
		onStaleMetadata?: (target: string) => void,
	) {
		const { session, ready, readyAt, controller } = allocated;
			let sealing: Promise<readonly SandboxWorkspaceChange[]> | undefined;
			this.producers++;
			const execute = <Value>(
				operation: () => Promise<Value>,
			): Promise<Value> => {
				if (session.lifecycle.sealed || sealing)
					return Promise.reject(new Error("process session execution boundary is already consumed"));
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
						session.sealing.privateTraceSince ??= monotonicMs();
						session.sealing.hostSince ??= session.rootWatch.proof.version();
						await (session.sealing.transaction ??= session.workspace.transactions.begin());
						return operation();
					}),
				);
			};
			const creation = new TimelineInterval(readyAt, performance.now());
			const releasePendingOutlet = () => {
				this.handoffs.withdraw(session.sealing.pendingOutlet?.work);
				session.sealing.pendingOutlet = undefined;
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
				for (const writer of session.task.ownWriters) session.writeIndex.unregister(writer, false);
				session.task.ownWriters.length = 0;
				if (files && !this.disposal) return this.publishFileInputs(files, session, undefined, take);
			};
			const seal = () => sealing ??= this.withProducer(async () => {
				await session.lifecycle.drain();
				try {
					session.sealSignal.throwIfAborted();
					return await this.sealSessionEvidence(session);
				} finally {
					await clearExecutionState();
				}
			});
			const delivery = this.delivery(session.task, ready, onStaleMetadata);
			const result: LinuxProcessSession & { readonly delivery: ProcessDelivery } = {
				...delivery, delivery,
				executor: {
					execute: (request) =>
						execute(async () => {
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
							const prior = session.prepared;
							session.prepared = undefined;
							const reused = prior?.request === request ? prior : undefined;
							if (prior && !reused) prior.release();
							const reusableIdentity =
								reused && digestObject(captureHostProcessIdentitySync()) === reused.hostIdentityDigest ? reused : undefined;
							const nowPrep = performance.now();
							const { output: { prototype, scheduling, hostIdentityDigest }, computation: preparation } = reusableIdentity
								? {
										output: {
											prototype: reusableIdentity.prototype,
											scheduling: reusableIdentity.scheduling,
											hostIdentityDigest: reusableIdentity.hostIdentityDigest,
										},
										computation: new TimelineInterval(nowPrep, nowPrep),
									}
								: await TimelineInterval.outside(() =>
										TimelineInterval.measure(() =>
											this.topLevelPrototype(invocation, request, session.projection, environment),
										),
									);
							session.scheduling = scheduling;
							session.task.hostIdentityDigest = hostIdentityDigest;
							this.add(session.task, "wholeCommandRequests");
							const result = await this.executeRequest(
								session,
								{ argv0: invocation.shell, args: shellArguments(invocation, request.command), cwd: physicalCwd, environment, outputRoute: [1, 2] },
								invocation.shell,
								-session.task.metrics.wholeCommandRequests,
								{ prototype, preparation, outlet: request, reserved: reused?.takeReservation() },
							);
							if (result.kind === "hit") for (const event of result.output ?? []) request.onData(event.data);
							return {
								exitCode: result.exit?.kind === "code" ? result.exit.code : null,
							};
						}),
				},
				seal: () => session.lifecycle.sealed ? Promise.reject(new Error("Linux process session is closed")) : seal(),
				close: () =>
					session.lifecycle.close(async () => {
						const aborted = Boolean(externalSignal?.aborted || controller.signal.aborted);
						// Retirement stops execution immediately but lets completed intervals finish publication.
						const retiring = externalSignal?.reason instanceof ExecutionRetired;
						if (!retiring) controller.abort(new Error("Linux process session closed"));
						if (aborted) session.domain.kill();
						try {
							if (sealing || (!aborted && session.sealing.executions > 0) || (retiring && session.sealing.pendingOutlet)) await seal().catch(() => undefined);
							else {
								await session.lifecycle.drain();
								const tx = await session.sealing.transaction?.catch(() => undefined);
								await tx?.abort().catch(() => undefined);
								await clearExecutionState();
							}
						} finally {
							if (retiring) controller.abort(new Error("Linux process session closed"));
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
		const computation = prepared?.computation ?? processComputation(input, this.publicationController.signal, this.handoffs);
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
		const invocation = input.invocation;
		const token = randomBytes(32).toString("hex");
		const scheduling = forkedProcessScheduling(captureProcessSchedulingSync(process.pid));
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
		const tmpStage = await mkdtemp(path.join("/var/tmp", "pi-spec-ns-"));
		await chmod(tmpStage, 0o700);
		allocation.defer(() => {
			void this.publications.track(runDetachedBackground(() => removeOwnedTree(tmpStage).catch(() => undefined)));
		});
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
		const rootWatch = this.watchRoot(ready.collector, sourceRoot);
		if (workspaceDomain) allocation.defer(input.workspace.structure.retain!(workspaceDomain));
		const mounts: SessionMountLayer[] = [{ kind: "workspace", mountPath: sourceRoot }];
		const stagePrivateOverlay = async (
			mountPaths: readonly string[],
			upperDir: string,
			mode?: number,
			aliases?: readonly string[],
		) => {
			await mkdir(upperDir, { recursive: true });
			if (mode !== undefined) await chmod(upperDir, mode);
			const initialUpperStat = await lstat(upperDir, { bigint: true }).catch(() => undefined);
			for (const mountPath of mountPaths) {
				mounts.push({
					kind: "private", mountPath, upperDir, initialUpperStat,
					...(aliases?.length ? { aliases } : {}),
				});
			}
		};
		const hostTmp = await lstat("/tmp", { bigint: true }).catch(() => undefined);
		await stagePrivateOverlay(["/tmp"], path.join(tmpStage, "upper"), hostTmp ? Number(hostTmp.mode & 0o7777n) : undefined);
		if (gitDirectory && srcGit)
			await stagePrivateOverlay([gitDirectory], path.join(privateWork, "git-upper"), Number(srcGit.mode & 0o7777n));
		const hostShm = resolveHostShmMounts();
		if (hostShm && !pathContains(hostShm.canonical, privateWork) && !pathContains(privateWork, hostShm.canonical))
			await stagePrivateOverlay(hostShm.mountPaths, path.join(privateWork, "shm-upper"), hostShm.mode, hostShm.aliases);
		// Bind nested names to the most specific mount.
		mounts.sort((a, b) => b.mountPath.length - a.mountPath.length);
		let resolveExternalReleased!: () => void;
		const externalReleased = new Promise<void>((resolve) => {
			resolveExternalReleased = resolve;
		});
		let externalReleaseStarted = false;
		const startExternalReleaseMonitor = () => {
			if (externalReleaseStarted) return;
			externalReleaseStarted = true;
			// Retirement releases the execution slot. Completed intervals retain their proof until publication.
			if (!(input.signal?.reason instanceof ExecutionRetired)) controller.abort(input.signal?.reason);
			domain.onPopulatedZero(resolveExternalReleased);
			const killed = domain.kill();
			if (!killed.ok) return; // Fail closed: release resolves in close() finally.
			if (killed.populated === 0) resolveExternalReleased();
		};
		if (input.signal) {
			if (input.signal.aborted) startExternalReleaseMonitor();
			else {
				input.signal.addEventListener("abort", startExternalReleaseMonitor, { once: true });
				allocation.defer(() => input.signal!.removeEventListener("abort", startExternalReleaseMonitor));
			}
		}
		allocation.defer(computation.lease.onBoost((priority) => {
			if (!domain.closed) domain.priority?.(priority);
		}));
		const probes = new SessionProbes();
		allocation.defer(domain.onTrace(() => probes.trigger()));
		const probeEntry = { root: sourceRoot, probes };
		this.activeSessionProbes.add(probeEntry);
		allocation.defer(() => this.activeSessionProbes.delete(probeEntry));
		committed = true;
		const resources = allocation.move();
		const writeIndex = workspaceWriteIndex(input.workspace);
		const session = {
			task: computation, sourceRoot,
			sealing: {
				transaction: undefined as Promise<WorkspaceTransactionCapture> | undefined,
				executions: 0,
				pendingOutlet: undefined as (ReservedProcess & { readonly computation: TimelineInterval; readonly writer: SessionWriter }) | undefined,
				capture: undefined as Promise<WorkspaceTransactionDelta> | undefined,
				privateSince: undefined as number | undefined,
				privateTraceSince: undefined as number | undefined,
				hostSince: undefined as bigint | undefined,
			},
			onRetryAfterDelivery: input.onRetryAfterDelivery,
			prepared,
			token,
			processRoot,
			projection,
			deniedPaths,
			producer,
			nestedProducer,
			boundary,
			scheduling,
			workspace: input.workspace,
			inputs: input.inputs,
			invocation,
			controller,
			signal: input.signal ? AbortSignal.any([controller.signal, input.signal]) : controller.signal,
			sealSignal: AbortSignal.any([controller.signal, computation.publication, ...(input.lifetimeSignal ? [input.lifetimeSignal] : [])]),
			detachedSealSignal: input.lifetimeSignal ? AbortSignal.any([computation.publication, input.lifetimeSignal]) : computation.publication,
			lifecycle: new RuntimeLifecycleLane(),
			// One physical session setup, shared by every result that depended on it.
			preparation: undefined as TimelineDependency | undefined,
			probes,
			resolveExternalReleased,
			// Concurrent writers retain their live trace or settled writes for ownership attribution.
			writeIndex,
			writers: writeIndex.writers,
			writersByPid: new Map<number, SessionWriter[]>(),
			rootWatch,
			domain,
			metadata,
			mounts, privateWork, tmpStage,
			upperSnapshots: new Map<Exclude<SessionMountLayer, { readonly kind: "workspace" }>, { readonly stat: BigIntStats; readonly entries: ReadonlySet<string> }>(),
			workspaceDomain,
			retainedChannels: new Set<NonNullable<ReturnType<typeof controlledSubcomputeChannel>>>(),
			resources,
			privateUpper: upper,
		};
		session.signal.addEventListener("abort", () => session.probes.clear(), { once: true });
		input.onExternalReleased?.(externalReleased);
		return { session, ready, readyAt, controller };
	}
	dispose(): Promise<void> {
		return (this.disposal ??= Promise.resolve().then(() => {
			this.replayedCommandConsumers.clear();
			this.dirtyFlushPending = false;
			this.publicationController.abort();
			const handoffs = this.handoffs.dispose();
			return this.resetNativeObservation()
				.finally(() => this.publications.drain())
				.finally(() =>
					Promise.all([this.ownedWorkspace?.dispose(), this.store.dispose(), handoffs]),
				)
				.finally(() => this.closeRootWatchers());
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
						executionContext = captureProcessContextSync(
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
		outlets: ProcessExecutionContext["outputEndpoints"] | undefined,
	): Promise<HeldExecDecision> {
		const native = { kind: "continue" } as const;
		if (!owner.tail || owner.traceSettled || session.lifecycle.sealed) return native;
		if (!session.task.lease.isBoosted) {
			try { await waitForIdleOrBoost(session.task.lease, held.signal); }
			catch { if (held.signal?.aborted) return native; }
			if (owner.traceSettled || session.lifecycle.sealed) return native;
		}
		const inspected = await this.inspectHeldProc(held.pid, held.statusText, session.projection, {
			actorAuthority: false, signal: held.signal, pinFd: true,
			skipExe: (target) => root.skip(held.pid, target),
			probeAvailability: session.task.lease.isBoosted,
			fastProbeOnly: true,
		});
		if (inspected.kind !== "ready") return native;
		try {
			const { snapshot, executable, cwd, imageSource, cachedExe, available } = inspected;
			if (available === false) return native;
			const { context, argv, ...request } = snapshot;
			const args = argv.slice(1);
			this.add(session.task, "requests");
			const requestID = session.task.metrics.requests;
			const reason = heldRequestIssue(session, context, cwd, args, outlets);
			if (reason) {
				this.setError(session.task, `process_bypass:${reason}`, "bypasses");
				return native;
			}
			const childLease = session.task.lease.derive({ attachOwner: true });
			const stage1 = Promise.withResolvers<void>();
			const settleStage1 = () => stage1.resolve();
			const resumed = Promise.withResolvers<void>();
			const domain: DomainExecution = {
				channel: owner.channel,
				pid: held.pid,
				rootTrace: owner.tail,
				context,
				lease: childLease,
				onStage1Settled: settleStage1,
				resume: () => {
					const stop = held.signal ?? session.signal;
					stop.throwIfAborted();
					const watcher = (owner.exitWatcher ??= createExitWatcher(session.domain, owner.tail!, false, session.signal, session.task.lease));
					const done = new Promise<boolean>((resolve) => { watcher.watch(held.pid, resolve, stop); });
					resumed.resolve();
					return done;
				},
			};
			const completed = this.executeRequest(
				session,
				{
					...request, argv0: argv[0]!, args, cwd, imageSource,
					...(cachedExe ? { executableDigest: `sha256:${cachedExe.hash}` as const } : {}),
				},
				executable,
				requestID,
				{ domain },
			);
			const running = completed.finally(() => {
				childLease.detachOwner();
				settleStage1();
			});
			session.lifecycle.track(stage1.promise);
			return await Promise.race([
				running.then((result) => result.held ?? native),
				resumed.promise.then((): HeldExecDecision => native),
			]);
		} finally {
			if (inspected.fd !== undefined) closeSync(inspected.fd);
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
			reserved?: PreparedProcess["reservation"];
		},
	): Promise<DispatcherResponse> {
		const domain = "domain" in options ? options.domain : undefined;
		const outlet = "outlet" in options ? options.outlet : undefined;
		const { outputRoute } = request;
				const channel = controlledSubcomputeChannel(request.environment) ?? domain?.channel;
				if (channel && !session.retainedChannels.has(channel)) {
					session.retainedChannels.add(channel);
					session.resources.defer(channel.retain());
				}
				const signal = AbortSignal.any([session.signal, ...(outlet?.signal ? [outlet.signal] : [])]);
				signal.throwIfAborted();
				const captured = "prototype" in options
					? { output: options.prototype, computation: options.preparation }
					: await TimelineInterval.outside(() =>
							TimelineInterval.measure(async () => bufferedProcessPrototype(
								{ ...request, executable, argv: [request.argv0, ...request.args], context: options.domain.context },
								session.projection,
								request.executableDigest ?? (await hashExecutableFile(request.imageSource ?? executable)),
								this.resolvedPlatformFingerprint ?? (await this.resolvePlatformFingerprint()),
								channel?.identity,
							)),
						);
				const { computation: preparation, output: observedPrototype } = captured;
				const keys = processLookupKeys(observedPrototype);
				const { weakKey, commandKey } = keys;
				const image = session.projection.toLogical(executable);
				const launchPath = request.imageSource ?? image;
				const logicalCwd = session.projection.toLogical(request.cwd);
				const derivedBranch = !domain && Boolean(session.workspace.baselineFrontier?.size);
				const version = domain && processInputView(session, domain.rootTrace);
				let launchArgv: readonly [string, ...string[]] | undefined;
				const producerLease = domain?.lease ?? session.task.lease;
				const acquire = () => TimelineInterval.outside(() =>
					this.acquireProcess(keys, {
						inputs: version,
						projection: session.projection, scope: session.task.scope, session, signal,
						waiterLease: session.task.lease,
						producer: { lease: producerLease, ...(derivedBranch ? { isolatedVersion: true } : {}) },
						// A live stream or a derived-version root command cannot wait on an incompatible live-version producer.
						delivery: liveInput(domain?.context) || derivedBranch ? "ready" : {
							onRetryAfterDelivery: outlet ? session.onRetryAfterDelivery : undefined,
						},
					}),
				);
				const reserved = "reserved" in options ? options.reserved : undefined;
				if (reserved && reserved.key !== weakKey) this.handoffs.withdraw(reserved.work);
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
						gitDirectory: sessionExternalRoots(session)?.[0],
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
						if (!derivedBranch && this.handoffs.yieldToSuccessor(work)) lookup = await acquire();
					} catch (error) {
						this.handoffs.withdraw(work);
						throw error;
					}
				}
				if (lookup.kind === "hit") {
					const acquired = lookup;
					const { plan } = acquired;
					const response = await TimelineInterval.outside(async (): Promise<DispatcherResponse | undefined> => {
						const { certificate } = plan;
						const replay = this.prepareReplay(plan, session.projection, {
							externalRoots: sessionExternalRoots(session),
							acquired,
						});
						const { output, computation } = replay;
						const makeReplayedWriter = (
							startedAt: number, endedAt: number | undefined, ownershipReady: Promise<void>,
							external: string[], written: string[], workspaceWrites: WorkspaceWriteRecord[],
						): SessionWriter => {
							let cachedObserved: Map<string, WorkspaceObservedAccess> | undefined;
							const writer: SessionWriter = {
								id: `${session.token}:${requestID}`,
								owner: session.token,
								order: ++sessionWriterSequence,
								startedAt,
								...(endedAt !== undefined ? { endedAt } : {}),
								ownershipReady,
								replayed: true,
								outputEndpoints:
									output.some((item) => item.data.length > 0) || Boolean(certificate.result.outputStatusFlags)
										? domain?.context.outputEndpoints
										: [],
								pid: domain?.pid,
								evidence: certificate.dependencyCertificate,
								external, written, workspaceWrites, traceSettled: true,
								get observed() {
									if (!writer.evidence) return undefined;
									if (cachedObserved) return cachedObserved;
									const map = new Map<string, WorkspaceObservedAccess>();
									if (writer.evidence.tree) {
										const sourceRootDir = pathToTreeDir(session.sourceRoot);
										const at = writer.endedAt ?? startedAt;
										anyEvidenceLeaf(
											writer.evidence.tree,
											(dep) => {
												if ("path" in dep && pathContains(session.sourceRoot, dep.path)) {
													const noFollow = dep.kind === "symlink" || (dep.kind === "metadata" && !dep.followSymlinks);
													const isDir = (dep.kind === "directory" && dep.entriesDigest !== undefined) || dep.kind === "metadata";
													recordWorkspaceAccess(map, slash(path.relative(session.sourceRoot, dep.path)), !noFollow, isDir, at);
												}
												return false;
											},
											(node) => !dirOverlaps(node.dir, sourceRootDir),
										);
									}
									return (cachedObserved = map);
								},
							};
							return writer;
						};
						const recordAdoptedHit = () => {
							this.trackReplayedCommandConsumer(commandKey, session.task);
							this.recordHit(session.task, acquired, replay.observedMs, !!outlet);
							recordProcessDependency(session.task, computation, domain?.pid);
						};
						const commit = async (destinations: ReadonlyMap<string, ExecutionPathProjection>) => {
							const startedAt = monotonicMs();
							const external: string[] = [], written: string[] = [];
							const workspaceWrites: WorkspaceWriteRecord[] = [], writes: TracedWrite[] = [];
							for (const event of certificate.result.journal) {
								if (event.kind !== "workspace") continue;
								const target = event.path;
								const paths = [target];
								const symlink = event.before.kind === "symlink" || event.after.kind === "symlink";
								if (isWorkspaceMountPath(session.mounts, target)) {
									const physical = session.projection.toPhysical(target);
									if (physical && physical !== target) paths.push(physical);
									const relative = slash(path.relative(session.sourceRoot, target));
									written.push(relative);
									workspaceWrites.push({ operands: [{ path: relative, followFinal: false }], ...(symlink ? { naming: "symlink" } : {}) });
								} else external.push(target);
								const isSetMeta = !symlink && event.operation === "set_metadata";
								writes.push({
									at: startedAt, endAt: Infinity, opened: false,
									...(symlink ? { naming: "symlink" as const } : {}),
									...(isSetMeta ? { metadataOnly: true as const } : { replacesEntry: true as const }),
									paths, resolvedPaths: paths, followFinal: paths.map(() => false),
								});
							}
							const ownershipSettled = Promise.withResolvers<void>();
							const writer = makeReplayedWriter(startedAt, undefined, ownershipSettled.promise, external, written, workspaceWrites);
							registerSessionWriter(session, writer, writes);
							await replay
								.commitEffects(destinations)
								.then(
									() => acquired.settle?.(true),
									(error) => {
										writer.evidence = undefined;
										const recoverable = error instanceof EffectCommitFailure && error.disposition === "recoverable";
										if (recoverable) unregisterSessionWriter(session, writer);
										acquired.settle?.(!recoverable);
										throw error;
									},
								)
								.finally(() => {
									const endedAt = monotonicMs();
									writer.endedAt = endedAt;
									session.writeIndex.settleWrites(writer, writes.map((write) => ({ ...write, endAt: endedAt })));
									ownershipSettled.resolve();
								});
							recordAdoptedHit();
						};
						const mounted = certificate.result.journal.some((event) =>
							event.kind === "workspace" && resolveSessionMount(session.mounts, event.path)?.kind !== "workspace");
						let committed = false;
						const decision = (pid: number, code: number): HeldExecDecision => {
							if (domain && !replay.hasEffects && !mounted) {
								return buildHeldReplayDecision(replay, code, {
									adopted: () => {
										const now = monotonicMs();
										registerSessionWriter(session, makeReplayedWriter(now, now, Promise.resolve(), [], [], []));
										recordAdoptedHit();
									},
									settle: (consumed) => acquired.settle?.(consumed),
								});
							}
							const lease = new DisposableStack();
							let destinations = new Map<string, ExecutionPathProjection>();
							return buildHeldReplayDecision(replay, code, {
								suppressOutput: !domain,
								validate: () => {
									if (!replay.validate()) return false;
									if (mounted) {
										const bound = replayDestinations(session, pid, certificate.result.journal, lease);
										if (!bound) return false;
										destinations = bound;
									}
									return true;
								},
								commit: async () => { try { await commit(destinations); committed = true; } finally { lease.dispose(); } },
								settle: (consumed) => { lease.dispose(); acquired.settle?.(consumed); },
							});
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
						lease: producerLease, executablePath: keys.executablePath, commandKey,
					});
					lookup = { kind: "work", work, joined: lookup.joined };
				}
				const acquired = lookup;
				if (acquired.kind !== "work") throw new Error("process work reservation failed");
				this.add(session.task, outlet ? "wholeCommandMisses" : "misses");
				let detachedToPublication = false;
				try {
					TimelineInterval.group(preparation, session);
					const work = acquired.work;
					const domainStart = domain ? (await domain.rootTrace.read()).byPid.get(domain.pid)?.length : undefined;
					if (domain && domainStart === undefined) return { kind: "bypass" };
					const domainExecution = domain ? { pid: domain.pid, start: domainStart! } : undefined;
					if (!domain) launchArgv ??= await prepareLaunch();
					started ??= performance.now();
					// A reservation may predate workspace allocation. Only charge the execution interval.
					const executionStart = reserved?.work === work ? started : work.startedAt;
					// One session transaction spans the execution tree; child intervals borrow checkpoints in O(1).
					const sessionTransaction = await session.sealing.transaction!;
					const childCheckpoint = domain ? sessionTransaction.checkpoint?.() : undefined;
					const beforeLookup = childCheckpoint?.before ?? sessionTransaction.before;
					let outcome: SpawnOutcome | undefined;
					let releaseRunning: (() => void) | undefined;
					let activeProbe: Promise<boolean> | undefined;
					let stage = "capture";
					let writer: SessionWriter | undefined;
					let exitTrace: TraceTail | undefined;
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
						})}`;
					try {
						const runHostSince = domain ? session.rootWatch.proof.version() : session.sealing.hostSince;
						let rootPid: number | undefined;
						const tail =
							domain?.rootTrace ??
							traceTail(session.metadata, logicalCwd, {
								rootPid: () => rootPid,
								launchPath,
								guardFilesystemSemanticsWithin: [session.workspace.sandboxRoot, session.sourceRoot],
								hermeticNetwork: true,
								overlayAncestors: true,
							});
						let probeStopped = false;
						let waiting: Map<ProcessWait, number> | undefined;
						const stopped = () => probeStopped || session.signal.aborted || work.signal.aborted;
						let observeInputs: ReturnType<typeof watchExecutionInputs> | undefined;
						// A conflict ends only this wait. A matching preimage never authorizes replay.
						const compare = async (logical: string, root: string, stamps?: Map<string, string>, existenceOnly = false) => {
							const relative = relativeFilesystemPath(session.sourceRoot, logical);
							if (!beforeLookup || !relative || hasExcludedSegment(relative, speculativeConfig().filesystem.excludes) ||
								containsAnyFilesystemPath(session.deniedPaths, logical)) return;
							const rel = slash(relative);
							const target = path.join(root, relative);
							let stat: BigIntStats;
							try {
								stat = lstatSync(target, { bigint: true });
							} catch (error) {
								if (!missing(error)) return;
								return (await beforeLookup.entry(rel).catch(() => undefined)) !== undefined;
							}
							const stamp = fileIdentity(stat);
							if (!existenceOnly && stamps?.get(logical) === stamp) return;
							const beforeEntry = await beforeLookup.entry(rel).catch(() => undefined);
							if (stat.isFile()) {
								if (!beforeEntry || beforeEntry.kind !== "file") return true;
								if (!existenceOnly) {
									if (beforeEntry.size !== Number(stat.size)) return true;
									const beforeDigest = await beforeLookup.digest(rel).catch(() => undefined);
									if (!beforeDigest) return true;
									await assertNoSymlinkPath(root, target);
									const current = await captureStableFile(target, speculativeConfig().processReuse.maxCaptureBytes);
									this.add(undefined, "validationFilesRead", current.shared ? 0 : 1);
									this.add(undefined, "validationBytesRead", current.shared ? 0 : current.bytesRead);
									if (beforeDigest !== `sha256:${current.hash}`) return true;
								}
							} else if (stat.isSymbolicLink()) {
								if (!beforeEntry || beforeEntry.kind !== "symlink" || (!existenceOnly && readlinkSync(target) !== beforeEntry.target)) return true;
							} else if (stat.isDirectory()) {
								if (!beforeEntry || beforeEntry.kind !== "directory") return true;
							} else return;
							if (!existenceOnly) stamps?.set(logical, stamp);
							return false;
						};
						const boundary = createSessionPathBoundary(session);
						const inspect = (() => {
						let lastHostChangeEpoch = -1;
						let lastTailVersion = -1;
						let lastHostCheckTailVersion = -1;
						let checkedWriteIndex = 0;
						const seenReadTargets = new Set<string>();
						const seenListedTargets = new Set<string>();
						const checkedMutatedStats = new Set<string>();
						const checkedHostFileStamps = new Map<string, string>();
						const waiterFileStamps = new WeakMap<ProcessWait, Map<string, string>>();
						const changedWorkspaceFiles = new Set<string>();
						const seenExternalMissing = new Set<string>();
						const seenExternalStats = new Map<string, LiveStatObservation>();
						const hostTracker = runHostSince !== undefined ? session.rootWatch.proof.createTracker(runHostSince) : undefined;
						const isTrackableExternal = (rawPath: string, snap: LiveProbeView): string | undefined => {
							if (snap.writtenPaths?.has(rawPath)) return undefined;
							const info = boundary.classify(rawPath);
							if (
								info.kind !== "external" ||
								snap.writtenPaths?.has(info.target) ||
								classifyObservedSpecialPath(info.target) ||
								boundary.isPrivateShadowedHostTarget(info.target)
							)
								return undefined;
							return info.target;
						};
						const checkHostContinuity = async (
							snap: LiveProbeView,
						): Promise<LiveAdoptabilityResult | undefined> => {
							if (!hostTracker || (!waiting?.size && !session.task.lease.isBoosted)) return undefined;
							if (snap.missingPaths) {
								for (const rawPath of snap.missingPaths) {
									if (seenExternalMissing.has(rawPath)) continue;
									seenExternalMissing.add(rawPath);
									const target = isTrackableExternal(rawPath, snap);
									if (target) hostTracker.trackAbsence(target);
								}
							}
							if (snap.liveStats) {
								for (const [statKey, obs] of snap.liveStats) {
									if (seenExternalStats.get(statKey) === obs) continue;
									seenExternalStats.set(statKey, obs);
									if (snap.selfRelatimeKeys?.has(statKey)) continue;
									const target = isTrackableExternal(obs.target, snap);
									if (!target) continue;
									const fields = obs.fields ?? FILESYSTEM_OBSERVATION_FIELDS;
									hostTracker.trackStat(target, obs.follow, fields.includes("atimeNs"), statKey);
								}
							}
							const check = hostTracker.checkChanges();
							if (check.kind === "discontinuity") return { reason: check.reason, transient: true };
							if (check.kind === "clean" || !check.objects.size) return undefined;
							let freshSnap: LiveProbeView | undefined;
							const errorTarget = domain ? session.task : undefined;
							for (const changedKey of check.objects) {
								const tracked = check.tracked.get(changedKey);
								if (!tracked) continue;
								const rejectInput = (label: string): LiveAdoptabilityResult => {
									this.setError(errorTarget, `actor_running_input_changed:${label}`);
									return { reason: `input_changed:${label}`, transient: true };
								};
								if (tracked.entryTarget && !snap.writtenPaths?.has(tracked.entryTarget))
									return rejectInput(`absence:${tracked.entryTarget}`);
								if (tracked.bindingTarget && check.bindingChanged.has(changedKey) && !snap.writtenPaths?.has(tracked.bindingTarget))
									return rejectInput(`absence:${tracked.bindingTarget}`);
								if (tracked.readTarget && !check.pureAtime.has(changedKey) && !snap.writtenPaths?.has(tracked.readTarget))
									return rejectInput(tracked.readTarget);
								for (const statKey of tracked.statKeys ?? []) {
									const obs = snap.liveStats?.get(statKey);
									if (!obs || snap.writtenPaths?.has(obs.target) || snap.selfRelatimeKeys?.has(statKey)) continue;
									let hostStat: BigIntStats;
									try {
										hostStat = obs.follow
											? statSync(obs.target, { bigint: true })
											: lstatSync(obs.target, { bigint: true });
									} catch {
										continue;
									}
									const fields = obs.fields ?? FILESYSTEM_OBSERVATION_FIELDS;
									if (filesystemObservationDigest(hostStat, fields) === obs.digest) continue;
									const atimeOnly =
										fields.includes("atimeNs") &&
										isSelfRelatimeAdvance(
											{ atimeNs: obs.atimeNs, nonAtimeDigest: obs.nonAtimeDigest },
											{ atimeNs: hostStat.atimeNs, nonAtimeDigest: filesystemObservationDigest(hostStat, fields.filter((f) => f !== "atimeNs")) },
											true,
										);
									if (atimeOnly) {
										if (check.pureAtime.has(changedKey)) continue;
										const selfTouched = (view: LiveProbeView) =>
											Boolean(view.readPaths?.has(obs.target) || view.listedPaths?.has(obs.target));
										if (selfTouched(snap)) continue;
										freshSnap ??= await tail.read().then((s) => (observeInputs ? observeInputs(s) : s), () => snap);
										if (stopped()) return undefined;
										if (freshSnap.writtenPaths?.has(obs.target) || selfTouched(freshSnap)) continue;
									}
									return rejectInput(`metadata:${obs.target}`);
								}
							}
							return undefined;
						};
						const checkHostInputStale = async (
							snap: LiveProbeView,
						): Promise<LiveAdoptabilityResult | undefined> => {
							const sameTail = snap.version === lastHostCheckTailVersion;
							const changes = session.workspace.sourceChanges?.({
								includeExcluded: true,
								...(lastHostChangeEpoch >= 0 ? { afterEpoch: lastHostChangeEpoch } : {}),
							});
							if (changes && !changes.uncertain) {
								const hostEpoch = changes.epoch ?? -1;
								if (hostEpoch >= 0) lastHostChangeEpoch = hostEpoch;
								lastHostCheckTailVersion = snap.version;
								const newlyChangedFiles: string[] = [];
								for (const changed of changes.paths) {
									if (containsAnyFilesystemPath(session.deniedPaths, changed)) continue;
									changedWorkspaceFiles.add(changed);
									newlyChangedFiles.push(changed);
								}
								const observedIn = (p: string) =>
									Boolean(snap.readPaths?.has(p) || snap.missingPaths?.has(p) || snap.liveStatsByPath?.has(p) || snap.writtenPaths?.has(p));
								const listedIn = (p: string) => Boolean(snap.listedPaths?.has(path.posix.dirname(p)));
								for (const changed of sameTail ? newlyChangedFiles : changedWorkspaceFiles) {
									const phys = session.projection.toPhysical(changed);
									const direct = observedIn(changed) || Boolean(phys && observedIn(phys));
									if (!direct && !listedIn(changed) && !(phys && listedIn(phys))) continue;
									if (await compare(changed, session.sourceRoot, checkedHostFileStamps, !direct).catch(() => true)) {
										this.setError(undefined, `actor_running_input_changed:${changed}`);
										return { reason: `input_changed:${changed}`, transient: true };
									}
								}
							}
							return checkHostContinuity(snap);
						};
						return async (rawSnap: TraceTail): Promise<LiveAdoptabilityResult | undefined> => {
							const watched = domainExecution ? (observeInputs ??= watchExecutionInputs(domainExecution, acceptedReplayTaints(), true))(rawSnap) : undefined;
							const snap: LiveProbeView = watched ?? rawSnap;
							if (snap.version !== lastTailVersion) {
								lastTailVersion = snap.version;
								const accepted = acceptedReplayTaints();
								const blocking = [...(snap.blockingTaints ?? [])].filter(([t]) => !accepted.includes(t));
								if (blocking.length) return { reason: `taint:${blocking.map(([, detail]) => detail).join(",")}` };
								if (snap.lockConflicts?.size && !accepted.includes("ipc")) {
									const first = snap.lockConflicts.values().next().value!;
									return {
										reason: `taint:ipc:${first.syscall}:${first.result}:${first.path}`,
										transient: true,
									};
								}
								const processCfg = speculativeConfig().processReuse;
								const stableDevices = processCfg.stableDevices;
								const since = session.sealing.privateSince ?? 0;
								while (checkedWriteIndex < snap.writes.length) {
									const write = snap.writes[checkedWriteIndex++]!;
									// Broker open confirmations and pipe/socket endpoints reconcile at seal time in observeExecution.
									if (!write.paths?.length) continue;
									for (const rawTarget of write.paths) {
										const info = boundary.classify(rawTarget);
										if (info.kind === "workspace") {
											if (!info.excluded) continue;
											const excludedReason = { reason: `top_evidence:mutable:excluded_write:probe:${info.hostPath}` };
											if (write.irrevocable) return excludedReason;
											try { lstatSync(info.hostPath, { bigint: true }); return excludedReason; }
											catch (error) { if (!missing(error)) return excludedReason; continue; }
										}
										if (
											info.kind === "process_root" ||
											stableDevices.includes(info.target) ||
											isProcessFdPath(info.target) ||
											(domain && boundary.isPrivateShadowedHostTarget(info.target))
										)
											continue;
										try {
											const hostStat = lstatSync(info.target, { bigint: true });
											if (
												(!hostStat.isDirectory() && since > 0 && Number(hostStat.ctimeMs) > since) ||
												(!hostStat.isFile() && !hostStat.isDirectory())
											)
												return { reason: `external_write:${info.target}` };
										} catch {
											/* Missing or unreadable external path is verified at seal time. */
										}
									}
								}
								if (snap.liveStats) {
									for (const [statKey, obs] of snap.liveStats) {
										if (!obs.mutated || checkedMutatedStats.has(statKey)) continue;
										checkedMutatedStats.add(statKey);
										const info = boundary.classify(obs.target);
										if (
											info.kind === "workspace" ||
											info.kind === "process_root" ||
											classifyObservedSpecialPath(info.target) ||
											boundary.isPrivateShadowedHostTarget(info.target)
										)
											continue;
										try {
											lstatSync(info.target, { bigint: true });
											return { reason: `metadata_changed:${info.target}` };
										} catch {
											/* Vanished private object or unreadable path is verified at seal time. */
										}
									}
								}
								const managedPaths = processCfg.volatilePaths.length ? sessionManagedPaths(session.mounts) : undefined;
								const scanReadAccess = (
									paths: Iterable<string> | undefined,
									seen: Set<string>,
									alwaysListed: boolean,
								): string | undefined => {
									if (!paths) return undefined;
									for (const rawPath of paths) {
										if (seen.has(rawPath)) continue;
										seen.add(rawPath);
										if (rawPath.split("/").includes("..")) continue;
										const info = boundary.classify(rawPath);
										if (
											info.kind === "workspace" ||
											info.kind === "process_root" ||
											snap.writtenPaths?.has(rawPath) ||
											snap.writtenPaths?.has(info.target) ||
											boundary.isPrivateShadowedHostTarget(info.target)
										)
											continue;
										if (
											managedPaths &&
											isVolatileObservedPath(info.target, processCfg.volatilePaths, managedPaths) &&
											!containsAnyFilesystemPath(processCfg.contentAddressedPaths, info.target) &&
											!classifyObservedSpecialPath(info.target, processCfg, true) &&
											!stableDevices.includes(info.target)
										) {
											try {
												const hostStat = lstatSync(info.target, { bigint: true });
												if (
													!hostStat.isSymbolicLink() &&
													(hostStat.isFile() || ((alwaysListed || Boolean(snap.listedPaths?.has(rawPath))) && hostStat.isDirectory()))
												)
													return `top_evidence:mutable:volatile:probe:${info.target}`;
											} catch {
												/* Absent or private volatile path is verified at seal time. */
											}
											continue;
										}
										if (hostTracker && info.kind === "external" && !classifyObservedSpecialPath(info.target))
											hostTracker.trackRead(info.target);
									}
									return undefined;
								};
								const volatileReason =
									scanReadAccess(snap.readPaths, seenReadTargets, false) ??
									scanReadAccess(snap.listedPaths, seenListedTargets, true);
								if (volatileReason) return { reason: volatileReason };
							}
							if (watched && version && waiting?.size) {
								for (const [wait, cursor] of waiting) {
									if (!wait.inputs) continue;
									const sameBaseline = version.baseline !== undefined && version.baseline === wait.inputs.baseline;
									let stamps = waiterFileStamps.get(wait);
									if (!stamps) waiterFileStamps.set(wait, (stamps = new Map()));
									const sameUnmodified = (logical: string) => {
										if (version.modified(logical) || wait.inputs!.modified(logical)) return false;
										if (sameBaseline) return true;
										const left = version.hostBaseline, right = wait.inputs!.hostBaseline;
										if (!left || !right) return false;
										const rel = relativeFilesystemPath(session.sourceRoot, logical);
										if (rel === undefined) return false;
										const key = slash(rel);
										const a = left.stats.get(key);
										const b = right.stats.get(key);
										if (!a || !b) return a === b;
										return (a.isDirectory() && b.isDirectory()) ||
											(sameFilesystemIdentity(a, b) && left.settled(a) && right.settled(b));
									};
									for (let i = cursor; i < watched.observed.length; i++) {
										if (wait.signal.aborted || stopped()) break;
										const target = session.projection.toLogical(watched.observed[i]!);
										if (sameUnmodified(target)) continue;
										if (await compare(target, wait.inputs.root, stamps).catch(() => true)) {
											wait.decline();
											break;
										}
									}
									if (!wait.signal.aborted) waiting.set(wait, watched.observed.length);
								}
							}
							return outlet ? checkHostInputStale(snap) : checkHostContinuity(snap);
						};
						})();
						// Root delivery and process consumers observe the same running interval.
						const check = async (snap?: TraceTail) => {
							let hit: LiveAdoptabilityResult | undefined;
							try {
								snap ??= await tail.read();
								if (stopped()) return false;
								hit = await inspect(snap);
								if (!hit && waiting?.size && outlet && session.workspace.sourceChanges?.()?.uncertain)
									hit = { reason: "input_changed", transient: true };
							} catch (error) {
								if (stopped() || errorMessage(error) === "execution trace closed") return false;
								hit = { reason: `trace:${errorMessage(error)}` };
							}
							if (!hit || stopped()) return false;
							probeStopped = true;
							if (!domain || outlet) markSessionUnadoptable(session.task, hit.reason, { transient: hit.transient });
							this.handoffs.withdraw(work);
							if (!domain && hit.reason.startsWith("trace:")) session.controller.abort();
							return true;
						};
						const probe: LiveProbe = (snap) => {
							if (stopped() || (!waiting?.size && session.task.incompleteReasons.size)) return Promise.resolve(true);
							return activeProbe ??= check(snap).finally(() => { activeProbe = undefined; });
						};
						const releaseAdvance = derivedBranch ? () => {} : this.handoffs.observeRunning(weakKey, work, async (wait) => {
							if (!wait || wait.signal.aborted) return false;
							const observers = waiting ??= new Map();
							observers.set(wait, 0);
							wait.signal.addEventListener("abort", () => {
								observers.delete(wait);
								if (domain && !observers.size) session.probes.remove(probe);
							}, { once: true });
							if (await probe()) return false;
							if (!wait.signal.aborted && !stopped()) session.probes.watch(tail, probe);
							return true;
						}, domain ? "independent" : "enclosing");
						let releaseWaitProbe: (() => void) | undefined;
						if (!domain) {
							session.probes.watch(tail, probe);
							releaseWaitProbe = session.task.lease.onBoost((boosted) => {
								if (!stopped() && boosted) void probe();
							});
						}
						releaseRunning = () => {
							probeStopped = true;
							releaseWaitProbe?.();
							releaseWaitProbe = undefined;
							session.probes.remove(probe);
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
							startedAt: monotonicMs(),
							ownershipReady: ownershipSettled.promise,
							...(domain ? { pid: domain.pid } : { tail, traceSettled: false }),
						};
						registerSessionWriter(session, writer);
						stage = "execution";
						let outputEndpoints = domain?.context.outputEndpoints;
						let completedObservation: ExecutionObservation | undefined;
						let observedEphemeralPaths: ReadonlySet<string> | undefined;
						const observe = () =>
							completedObservation
								? Promise.resolve(completedObservation)
								: (async () => {
										const captureOutput = Boolean(domainExecution || outputEndpoints);
										const sealedChildren = buildSealedChildren(
											session.task.ownWriters.filter((candidate) => candidate !== writer && (!writer || candidate.order > writer.order)),
											captureOutput,
											outputEndpoints,
										);
										const res = await observeExecutionInterval(
											exitTrace ?? (await tail.read()),
											{
												image, cwd: logicalCwd, execution: domainExecution, outputEndpoints,
												outputFlags: domainExecution ? (request.outputFlags ?? ([0, 0] as const)) : undefined,
												captureOutput,
												...(!domain && outputEndpoints && outcome
													? { hostOutput: { output: outcome.output, complete: outcome.captureComplete !== false } }
													: {}),
												controlledSocket: channel,
												platformFingerprint: observedPrototype.platformFingerprint,
												scheduling: domain?.context.scheduling ?? session.scheduling, signal: sealSignal,
											},
											{
												guardFilesystemSemanticsWithin: [session.workspace.sandboxRoot, session.sourceRoot],
												hasEffectPreimage: true,
												isEphemeralCandidate: boundary.isEphemeralCandidate,
												ephemeralFilter: boundary.isEphemeralCandidate,
												checkEphemeralAbsent: boundary.checkEphemeralAbsent,
												observeOptions: {
													launchPath: domain ? undefined : launchPath,
													brokeredWrites: (pid) => brokeredWrites(session, pid, writer),
													privateUpper: session.privateUpper, dispatcherSocket: session.boundary.endpoint,
													...(sealedChildren ? { sealedChildren } : {}),
													...(sessionExternalRoots(session) ? { externalRoots: sessionExternalRoots(session) } : {}),
													hermeticNetwork: true,
												},
											},
										);
										if (res.subtree) observedSubtree = res.subtree;
										observedEphemeralPaths = res.ephemeralPaths;
										return res.observation!;
									})();
						const sealSignal = domain
							? AbortSignal.any([this.store.signal, this.publicationController.signal, work.signal])
							: AbortSignal.any([session.sealSignal, work.signal]);
						let terminatedPerfEnd: number | undefined;
						if (domain) {
							const clock = await domain.resume();
							domain.lease.detachOwner();
							if (!clock) throw session.signal.reason ?? new Error("process_exit_unproven");
							sealSignal.throwIfAborted();
							exitTrace = await domain.rootTrace.read();
							const events = exitTrace.byPid.get(domain.pid);
							const terminated = events?.findLast((event) => event.name === "terminated");
							const status = terminated?.result;
							if (status === undefined) throw new Error("process_exit_unproven");
							const monoToPerf = performance.now() - monotonicMs();
							writer.endedAt = monotonicMs();
							terminatedPerfEnd = Math.max(processStarted, Math.min(performance.now(), terminated!.start + monoToPerf));
							const sig = status & 127;
							outcome = {
								code: sig ? null : status >> 8,
								signal: sig
									? ((Object.entries(os.constants.signals).find(
											([, number]) => number === sig,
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
										useFilter: true,
										coldLimit: speculativeConfig().processReuse.maxActorColdInspections,
										decide: (held) => this.dispatchHeld(session, writer!, held, root, outputEndpoints),
									},
									() => {
										if (!domain && !session.task.lease.claimLaunch("speculative"))
											throw session.task.lease.speculativeSignal.reason;
										return runSpawn(launchArgv!, {
											held: true,
											outputPipes: request.outputPipes,
											onSpawn: (child) => { root.pid = rootPid = child.pid; },
											onOutputEndpoints: (endpoints) => { outputEndpoints = endpoints; },
											cwd: request.cwd,
											environment: request.environment,
											signal: AbortSignal.any([
												session.signal,
												work.signal,
												...(outlet?.signal ? [outlet.signal] : []),
											]),
											onAbort: () => session.domain.kill(),
											onData: outlet?.onData,
											onProcessTiming: (event, at) => session.task.lease.markProcess(event, at),
											timeout: outlet?.timeout,
											...(outlet && session.invocation?.commandTransport === "stdin"
												? { stdin: Buffer.from(outlet.command, "utf8") }
												: {}),
										});
									},
								)
								.finally(async () => {
									writer!.endedAt = monotonicMs();
									if (session.signal.aborted || sealSignal.aborted) writer!.exitWatcher?.close();
									else await writer!.exitWatcher?.flush();
								});
						}
						// A retired execution can finish a normal exit, never a termination caused by reclamation.
						if (outcome.code === null) session.signal.throwIfAborted();
						sealSignal.throwIfAborted();
						if (!domain && outputEndpoints) {
							completedObservation = await observe();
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
						const processEnded = terminatedPerfEnd ?? performance.now();
						const observedProcessMs = !domain
							? (session.task.lease.processDurationMs ?? Math.max(0, processEnded - processStarted))
							: Math.max(0, processEnded - processStarted);
						releaseRunning();
						if (!domain) await this.yieldPublication(session.task.lease, sealSignal);
						try {
							stage = "trace_capture";
							const observation = await observe();
							const accepted = acceptedReplayTaints();
							const { structural: structuralIncomplete, outputOnly: outputOnlyIncomplete } =
								classifyObservationIncomplete(observation);
							const structuralObservation: ExecutionObservation = outputOnlyIncomplete
								? {
									...observation,
									complete: true,
									incompleteReasons: [],
									taints: observation.taints.filter((taint) => taint !== "trace_incomplete"),
								}
								: observation;
							if (structuralObservation.taints.some((taint) => !accepted.includes(taint)))
								this.handoffs.withdraw(work);
							const own = writer!;
							const named = workspaceOperand([session.workspace.sandboxRoot, session.sourceRoot]);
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
									const resolution = observation.observedResolved?.get(`${follow ? 1 : 0}\0${name}`);
									recordWorkspaceAccess(observedMap, name, follow, isDir, at, resolution, isListed || follow);
								}
								return observedMap;
							};
							own.pids = observation.pids;
							if (observedSubtree && own.endedAt !== undefined && observation.complete &&
								!observation.taints.some(t => t === "network" || t === "ipc" || t === "unsupported_syscall")) {
								// Close only the opens witnessed in this execution interval, never an earlier image of the same PID.
								session.writeIndex.closeOpenedWrites(observedSubtree.writes, own.startedAt, own.endedAt);
							}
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
							own.external = observation.external ?? [];
							ownershipSettled.resolve();
							let excludedWorkspaceWrite: string | undefined;
							const fsExcludes = speculativeConfig().filesystem.excludes;
							if (fsExcludes.length) {
								for (const name of [...own.written, ...descendants.flatMap((d) => d.written ?? [])]) {
									if (hasExcludedSegment(name, fsExcludes)) {
										excludedWorkspaceWrite = path.join(session.sourceRoot, name);
										break;
									}
								}
								if (!domain && excludedWorkspaceWrite)
									markSessionUnadoptable(session.task, `top_evidence:mutable:excluded_write:ownership:${excludedWorkspaceWrite}`);
							}
							if (domain && observation.output) outcome = { ...outcome!, output: observation.output };
							if (observation.incompleteReasons.length) {
								this.setError(session.task, `trace:${observation.incompleteReasons.join(",")}`);
								if (!domain) {
									for (const reason of structuralIncomplete)
										markSessionUnadoptable(session.task, `nested_trace:${reason}`);
								}
							}
							// Keep the complete trace, including failures, until a proven child receipt replaces it.
							const ownObservation = structuralObservation;
							own.observation = ownObservation;
							const ownTracedPids = new Set(own.pids ?? []);
							const sources = evidenceSources(descendants).filter(
								(child) => child.evidence !== undefined || !isTracedByAncestor(own, child, ownTracedPids),
							);
							const observed = [
								ownObservation,
								...sources.flatMap((child) => child.observation ?? []),
							];
							const earlyBlockingTaints = [
								...new Set(
									observed
										.flatMap((part) => part.taints)
										.filter((taint) => !accepted.includes(taint)),
								),
							];
							if (!domain) {
								if (earlyBlockingTaints.length > 0) {
									const transientLockOnly = this.isTransientIpcOnly(observed);
									const tagOrigin = (part: ExecutionObservation | undefined, value: string | undefined) =>
										value ? `${part === ownObservation ? "root:" : "child:"}${value}` : undefined;
									const ipcPart = observed.find((part) => part.ipcDetail);
									const ipcDetail = tagOrigin(ipcPart, ipcPart?.ipcDetail);
									const incPart = observed.find((part) => part.incompleteReasons.length > 0);
									const incompleteDetail = tagOrigin(incPart, incPart?.incompleteReasons[0]);
									const detail = earlyBlockingTaints
										.map((t) =>
											t === "ipc" && ipcDetail ? `${t}:${ipcDetail}` : t === "trace_incomplete" && incompleteDetail ? `${t}:merged:${incompleteDetail}` : t,
										)
										.join(",");
									if (session.invocation) markSessionUnadoptable(session.task, `taint:${detail}`, { transient: transientLockOnly });
									if (!session.task.metrics.lastError) this.setError(session.task, `taint:${detail}`);
								}
								const computation = recordExecutionComputation(session, executionStart, preparation, observation.pids, undefined, processEnded);
								if (
									!outputOnlyIncomplete &&
									!earlyBlockingTaints.length &&
									session.sealing.executions === 1
								) {
									if (channel && observation.controlledSocketUsed) await channel.validate();
									if (session.sealing.executions === 1 && !sealSignal.aborted) {
										session.sealing.pendingOutlet = {
											writer: own,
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
							} else if (earlyBlockingTaints.length || excludedWorkspaceWrite) {
								// Only the enclosing transaction can attest this interval. Its trace retains all reads and writes.
								this.handoffs.withdraw(work);
								if (earlyBlockingTaints.length > 0) {
									this.add(session.task, "tainted");
									if (!session.task.metrics.lastError)
										this.setError(session.task, `tainted:${earlyBlockingTaints.join(",")}`);
								}
							} else {
								// Stage 1: immediately transfer provable workspace, private-overlay, and channel ownership on exit.
								stage = "transaction_capture";
								const ownedWriters = [own, ...descendants];
								const ownedWriterSet = new Set(ownedWriters);
								const hasOtherActiveWriters = () => {
									for (const candidate of session.writers)
										if (candidate.endedAt === undefined && !ownedWriterSet.has(candidate)) return true;
									return false;
								};
								const delta = childCheckpoint && sessionTransaction.extractInterval
									? await sessionTransaction.extractInterval(
											childCheckpoint,
											async () => writerOwnership(session, ownedWriters),
											sealSignal,
											hasOtherActiveWriters,
										)
									: { complete: false as const, reason: "workspace_transaction_unavailable" };
								if (!delta.complete) throw new Error(`workspace transaction is incomplete: ${delta.reason}`);
								let stage2Scheduled = false;
								try {
									const { before, effects } = delta;
									stage = "dependencies";
									sealSignal.throwIfAborted();
									const privateInterval: PrivateInterval = { until: own.endedAt, owned: ownedWriters };
									const external = await privateCommits(
										session,
										session.sealing.privateSince ?? 0,
										ownedWriters,
										privateInterval,
										sealSignal,
									);
									if (external.proof.kind === "incomplete") {
										this.handoffs.withdraw(work);
										recordExecutionComputation(session, executionStart, preparation, observation.pids, domain.pid, processEnded);
										if (channel && observation.controlledSocketUsed) await channel.validate();
										this.add(session.task, "tainted");
										this.setError(session.task, `tainted:mutable_input; dependency:${external.proof.reason}`);
									} else {
										const childRuns = sources.flatMap((child) => child.evidence ?? []);
										const privateExit = await snapshotPrivateExit(session, observed, effects, external, privateInterval, false, childRuns);
										const exit = exitOutcome(outcome!);
										const replayedDescendant = own.descendants?.some(
											(child) =>
												child.replayed &&
												(child.outputEndpoints === undefined ||
													child.outputEndpoints.some((ep) => ep !== "/dev/null" && domain.context.outputEndpoints.includes(ep))),
										) ?? false;
										const startOrder = observedSubtree?.snap.byPid.get(domain.pid)?.[domainExecution!.start]?.order;
										const childOutput = outcome!.output;
										const childEphemeral = observedEphemeralPaths;
										const childHasWrites = Boolean(own.written?.length || own.external?.length || own.workspaceWrites?.length);
										const releaseChannel = observation.controlledSocketUsed ? channel?.retain() : undefined;
										const reservation: ProcessReservation = { weakKey, work, commandKey };
										const childComputation = recordExecutionComputation(session, executionStart, preparation, observation.pids, domain.pid, processEnded);
										// Stage 2: detached sealing & publication, independent of parent session survival or priority.
										if (outcome!.code !== null && !outcome!.signal) this.markDelivered(work);
										detachedToPublication = true;
										stage2Scheduled = true;
										void this.schedulePromotablePublication(work.demand, () =>
											this.sealDetachedInterval({
													tag: "child",
													demand: work.demand,
													env: {
														kind: "sandbox",
														session,
														beforeView: before,
														effects,
														external,
														privateExit,
														resolvedTargets: delta.resolvedTargets,
														continuity: { hostSince: runHostSince },
													},
													observations: observed,
													runs: childRuns,
													producer: session.nestedProducer,
													prototype: observedPrototype,
													observation,
													outputOnlyIncomplete,
													observedProcessMs,
													exit,
													output: childOutput,
													effects: { kind: "proven", workspace: effects, external },
													whole: false,
													lease: domain.lease,
													reservation,
													scope: session.task.scope,
													signal: sealSignal,
													task: session.task,
													controlledSocket: observation.controlledSocketUsed ? channel : undefined,
													replayedDescendant,
													computation: childComputation,
													onEvidenceSealed: (depCert, evidence, transferable) => {
														if (transferable && evidence.sourceComplete) {
															// Write evidence and sealed summary atomically in the same synchronous turn.
															own.evidence = depCert;
															own.observation = undefined;
															own.sealed = buildSealedChildSummary(
																domainExecution!.start,
																startOrder,
																observation,
																childOutput,
																domain.context.outputEndpoints,
																childEphemeral,
																childHasWrites,
															);
														}
													},
													releaseResources: async () => {
														await delta.release?.();
														releaseChannel?.();
													},
												}),
										);
									}
								} finally {
									if (!stage2Scheduled) delta.release?.();
								}
							}
						} catch (error) {
							// The process already ran. Certificate failure must never cause dispatcher fallback/re-execution.
							const detail = failureDetail(error);
							if (!outlet || !session.task.incompleteReasons.size)
								this.setError(session.task, `post_execution_capture:${detail}`);
							// Only an intact child trace can fall back to the enclosing transaction.
							if (!domain || !writer?.observation?.complete || writer.observation.incompleteReasons.length)
								markSessionUnadoptable(session.task, `nested_capture:${detail}`);
						}
						const exit = exitOutcome(outcome);
						return {
							kind: "executed",
							output: outcome.output,
							exit,
						};
					} catch (error) {
						if (stage !== "capture" || !domain || session.signal.aborted || work.signal.aborted)
							throw error;
						this.setError(session.task, failureDetail(error), "bypasses");
						return { kind: "bypass" };
					} finally {
						domain?.lease.detachOwner();
						if (writer) writer.endedAt ??= monotonicMs();
						resolveOwnership?.();
						releaseRunning?.();
						await activeProbe;
						const durationMs = Math.max(0, performance.now() - started);
						if (!outlet) this.add(session.task, "executionMs", durationMs);
						if (writer && writer.tail && !writer.traceSettled) {
							const activeTail = writer.tail;
							const aborted = Boolean((session.signal.aborted && outcome?.code == null) || session.sealSignal.aborted || (outlet && work.signal.aborted));
							await session.writeIndex.settleWriter(writer, activeTail, aborted);
							await activeTail[Symbol.asyncDispose]();
						}
						domain?.onStage1Settled();
					}
				} finally {
					if (!detachedToPublication && session.sealing.pendingOutlet?.work !== acquired.work)
						this.handoffs.withdraw(acquired.work);
				}
	}
	private async runTrackedIntervalPublication(
		run: () => Promise<boolean>,
		cleanup: { readonly reservation?: ProcessReservation; readonly onError?: (error: unknown) => void; readonly releaseResources?: () => void | Promise<void> },
	): Promise<void> {
		this.activeIntervalPublications++;
		let published = false;
		try {
			published = await run();
		} catch (error) {
			cleanup.onError?.(error);
		} finally {
			if (!published) this.handoffs.withdraw(cleanup.reservation?.work);
			try { await cleanup.releaseResources?.(); }
			finally { if (--this.activeIntervalPublications === 0 && this.dirtyFlushPending) this.scheduleDirtyFlush(true); }
		}
	}
	/** Unified Stage-2 detached interval sealing and publication shared by Actor and speculative intervals. */
	private async sealDetachedInterval(spec: {
		readonly tag: "command" | "child";
		readonly demand?: ComputationLease;
		readonly env: DependencyCaptureEnv;
		readonly observations: readonly ExecutionObservation[];
		readonly runs: readonly DynamicDependencyCertificate[];
		readonly producer: ProcessProducerProof;
		readonly prototype: ExecPrototype | (() => Promise<ExecPrototype | undefined>);
		readonly observation: ExecutionObservation;
		readonly outputOnlyIncomplete?: boolean;
		readonly observedProcessMs: number;
		readonly exit: ExitOutcome;
		readonly output: readonly BufferedOutput[];
		readonly effects: IntervalEffectsProof;
		readonly whole: boolean;
		readonly lease: ComputationLease;
		readonly reservation?: ProcessReservation;
		readonly scope?: ExecutionScope;
		readonly signal: AbortSignal;
		readonly task?: ProcessComputation;
		readonly controlledSocket?: ReturnType<typeof controlledSubcomputeChannel>;
		readonly replayedDescendant?: boolean;
		readonly requireValidateProof?: boolean;
		readonly computation: TimelineInterval;
		readonly onEvidenceSealed?: (
			certificate: DynamicDependencyCertificate,
			evidence: Awaited<ReturnType<typeof captureDependencies>>,
			transferable: boolean,
		) => void;
		readonly onUnpublished?: (observation: ExecutionObservation) => void;
		readonly releaseResources?: () => void | Promise<void>;
	}): Promise<void> {
		const fail = (reason: string) => {
			this.setError(spec.task, `${spec.task ? "child" : `actor_${spec.tag}`}_unpublished:${reason}`, "tainted");
			this.handoffs.withdraw(spec.reservation?.work);
			spec.onUnpublished?.(spec.observation);
			return false;
		};
		return this.runTrackedIntervalPublication(async () => {
			if (spec.signal.aborted) return false;
			if (spec.effects.kind === "unproven") return fail([...spec.observation.incompleteReasons, spec.effects.reason].join(","));
			const provenEffects = spec.effects;
			const accepted = acceptedReplayTaints();
			const blockingTaints = spec.observation.taints.filter((t) => !accepted.includes(t));
			if (!spec.task && (!spec.observation.complete || spec.observation.incompleteReasons.length || blockingTaints.length))
				return fail([...spec.observation.incompleteReasons, ...blockingTaints].join(","));
			if (!spec.task && spec.observation.paths.length > speculativeConfig().processReuse.maxObservedInputs)
				return fail("observed_inputs_limit");
			if (spec.demand) await this.yieldPublication(spec.demand, spec.signal);
			if (spec.signal.aborted) return false;
			const resolvedPrototype = typeof spec.prototype === "function" ? await spec.prototype() : spec.prototype;
			if (!resolvedPrototype || spec.signal.aborted) {
				spec.onUnpublished?.(spec.observation);
				return false;
			}
			let published = false;
			const evidence = await captureDependencies(spec.env, spec.observations, spec.runs);
			if (spec.task && evidence.incompleteReasons.length) this.setError(spec.task, `evidence:${evidence.incompleteReasons.join(",")}`);
			const depCert = buildCapturedDependencyCertificate(evidence);
			const input = spec.outputOnlyIncomplete
				? undefined
				: replayableInput(spec.producer, resolvedPrototype, depCert, spec.observation, spec.observedProcessMs, spec.exit);
			if (spec.controlledSocket) await spec.controlledSocket.validate();
			const proofOk = !spec.requireValidateProof || Boolean(evidence.validateProof?.());
			const transferable = Boolean(input && proofOk);
			const publishable = transferable && !spec.replayedDescendant;
			spec.signal.throwIfAborted();
			const taints = new Set<ProvenanceTaint>(evidence.taints);
			if (spec.task && taints.size) {
				this.add(spec.task, "tainted");
				const limit = speculativeConfig().processReuse.diagnosticReasons;
				const reasons = (label: string, values: readonly string[]) =>
					values.slice(0, limit).map((v) => `${label}:${v}`).concat(values.length > limit ? [`${label}:more_reasons`] : []);
				const detail = [
					`tainted:${[...taints].join(",")}`,
					...(spec.observation.unsupportedSyscalls?.length
						? [`syscalls:${spec.observation.unsupportedSyscalls.join(",")}${spec.observation.unsupportedSyscallsTruncated ? ",…" : ""}`]
						: []),
					...reasons("trace", spec.observation.incompleteReasons),
					...reasons("dependency", evidence.incompleteReasons),
				].join("; ");
				if (!spec.task.metrics.lastError || !transferable) this.setError(spec.task, detail);
			} else if (!spec.task && !transferable) {
				const late = [...evidence.taints.filter((t) => !accepted.includes(t)), ...evidence.incompleteReasons];
				if (late.length) this.setError(undefined, `actor_${spec.tag}_unpublished:${late.join(",")}`, "tainted");
			}
			spec.onEvidenceSealed?.(depCert, evidence, transferable);
			if (publishable) {
				published = await this.publishIntervalCertificate({
					input: input!, whole: spec.whole, effects: provenEffects, output: spec.output, computation: spec.computation,
					task: spec.task, lease: spec.lease, scope: spec.scope, signal: spec.signal,
					validate: evidence.validateProof,
					...(spec.controlledSocket ? { controlledSockets: [spec.controlledSocket] } : {}),
					reservation: spec.reservation,
				});
				if (!published) spec.onUnpublished?.(spec.observation);
			} else {
				spec.onUnpublished?.(spec.observation);
			}
			return published;
		}, {
			reservation: spec.reservation,
			releaseResources: spec.releaseResources,
			onError: (error) => {
				if (!spec.signal.aborted) this.setError(spec.task, `${spec.task ? "detached_child" : `actor_${spec.tag}`}:${errorMessage(error)}`);
				spec.onUnpublished?.(spec.observation);
			},
		});
	}
	private async publishIntervalCertificate(entry: ProcessPublication) {
		const { reservation, signal, input, task, whole } = entry;
		const decline = () => this.handoffs.withdraw(reservation?.work);
		if (signal.aborted) {
			decline();
			return false;
		}
		let published = false;
		// Capture exactly one interval at a time. A large sibling cannot exhaust a shared capture.
		await this.store.withPublication(async () => {
			const journal = await this.processJournal(entry.effects, entry.output);
			if (entry.controlledSockets) for (const channel of entry.controlledSockets) await channel.validate();
			if (signal.aborted || (entry.validate && !entry.validate())) return decline();
			const computation = entry.computation;
			const { prototype } = input;
			const commandKey = reservation?.commandKey ?? processCommandKey(prototype.executablePath, prototype.argvDigest);
			const result = { ...input.result, journal, computation: TimelineInterval.serialize(computation) };
			const replay = task || !whole ? this.replayPrototype(prototype, result) : prototype;
			const sealed = sealProcessCertificate({ ...input, prototype: replay, result });
			const exact = replay === prototype ? sealed.weakKey : processWeakKey(prototype);
			if (!this.recordObservedStability(commandKey, prototype, exact, sealed)) return decline();
			const metric = whole ? "wholeCommandPublished" : "published";
			const persist = speculativeConfig().processReuse.persistCompletedCertificates;
			const hasScope = Boolean(reservation ? reservation.work.scope : entry.scope);
			const admitted = await this.handoffs.admitCompleted({
				key: reservation?.weakKey ?? exact,
				handoff: reservation?.work,
				executablePath: prototype.executablePath,
				lease: entry.lease ?? task?.lease,
				scope: entry.scope, signal,
				input: sealed, sealed, computation, commandKey,
				persist,
				onPersisted: !hasScope ? () => this.add(task, metric) : undefined,
			});
			if (signal.aborted) return;
			if (this.unstableCommands.has(commandKey)) return this.handoffs.retireCommand(commandKey);
			if (admitted) {
				if (hasScope) this.add(task, metric);
				published = true;
				if (persist) this.scheduleDirtyFlush();
			}
		}, true, this.handoffs.residentArtifacts);
		if (published) this.syncHeldExecFilter();
		return published;
	}
	private async sealSessionEvidence(session: ActiveSession): Promise<SandboxWorkspaceChange[]> {
		const pendingOutlet = session.sealing.pendingOutlet;
		session.sealing.pendingOutlet = undefined;
		let detachedRoot = false;
		try {
			await this.yieldPublication(session.task.lease, session.sealSignal);
			session.task.topLevelEvidence = { complete: false, taints: ["trace_incomplete"] };
			const [external, capture] = await Promise.all([
				privateCommits(session, session.sealing.privateSince ?? 0, session.task.ownWriters),
				captureSessionInterval(session),
			]);
			if (external.proof.kind === "incomplete")
				throw new Error(`unrepresentable writes outside the workspace: ${external.proof.reason}`);
			if (!capture.complete) {
				markSessionUnadoptable(session.task, `top_capture:${capture.reason}`);
				return [...external.changes];
			}
			const effects = capture.effects;
			if (!effects.complete) {
				markSessionUnadoptable(session.task, `top_effects:${effects.reason ?? "incomplete"}`);
				throw new Error(`top-level workspace effects are incomplete: ${effects.reason ?? "unknown"}`);
			}
			const committedChanges = sandboxWorkspaceChanges(session.sourceRoot, effects);
			const writers = evidenceSources(session.task.ownWriters);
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
						if (isWorkspaceMountPath(session.mounts, target)) await session.inputs.remember(target, file);
					}
				}
				return [...committedChanges, ...external.changes];
			}
			const usedChannels = [
				...new Set([
					...writers.flatMap((writer) => (writer.observation?.controlledSocketUsed && writer.channel ? [writer.channel] : [])),
					...(pendingOutlet?.observation.controlledSocketUsed && pendingOutlet.writer.channel ? [pendingOutlet.writer.channel] : []),
				]),
			];
			try {
				for (const channel of usedChannels) await channel.validate();
				const privateExit = await snapshotPrivateExit(session, observations, effects, external, {
					until: monotonicMs(), owned: session.task.ownWriters,
				}, true);
				const evidence = await captureDependencies(
					{
						kind: "sandbox", session, beforeView: capture.before, effects, external, privateExit,
						resolvedTargets: capture.resolvedTargets,
						continuity: { hostSince: session.sealing.hostSince, sessionSeal: true },
					},
					observations,
					writers.flatMap((writer) => writer.evidence ?? []),
				);
				if (evidence.incompleteReasons.length) this.setError(session.task, `evidence:${evidence.incompleteReasons.join(",")}`);
				const firstSealIncomplete = evidence.incompleteReasons[0];
				if (!evidence.complete && session.task.incompleteReasons.size === 0 && firstSealIncomplete)
					forwardRootEvidenceReason(session, firstSealIncomplete);
				const dependencyCertificate = buildCapturedDependencyCertificate(
					evidence, evidence.complete && session.task.incompleteReasons.size === 0,
				);
				session.task.topLevelEvidence = dependencyCertificate;
				session.task.sealedProof = dependencyCertificate.complete ? evidence.sealedProof : undefined;
				if (pendingOutlet && session.sealing.executions === 1) {
					const input = replayableInput(session.producer, pendingOutlet.prototype, dependencyCertificate,
						pendingOutlet.observation, pendingOutlet.observedProcessMs, pendingOutlet.exit);
					if (evidence.taints.length && !session.task.metrics.lastError)
						this.setError(session.task, "tainted:" + evidence.taints.join(","));
					if (input && !session.detachedSealSignal.aborted) {
						const publishSignal = AbortSignal.any([session.detachedSealSignal, pendingOutlet.work.signal]);
						const poolLease = session.workspace.contents?.retain();
						const channelLeases = usedChannels.map((channel) => channel.retain());
						this.markDelivered(pendingOutlet.work);
						detachedRoot = true;
						const rootDemand = pendingOutlet.work.demand;
						void this.schedulePromotablePublication(rootDemand, () =>
							this.runTrackedIntervalPublication(async () => {
								await this.yieldPublication(rootDemand, publishSignal);
								return !publishSignal.aborted && this.publishIntervalCertificate({
									input, whole: true, output: pendingOutlet.output, computation: pendingOutlet.computation,
									effects: { kind: "proven", workspace: effects, external },
									...(usedChannels.length ? { controlledSockets: usedChannels } : {}),
									task: session.task, signal: publishSignal, reservation: pendingOutlet,
								});
							}, {
								reservation: pendingOutlet,
								releaseResources: () => {
									for (const release of channelLeases) release();
									return poolLease?.();
								},
								onError: (error) => { if (!publishSignal.aborted) this.setError(session.task, `detached_root:${errorMessage(error)}`); },
							}),
						);
					}
				}
			} catch (error) {
				markSessionUnadoptable(session.task, `top_seal:${errorMessage(error)}`);
			}
			return [...committedChanges, ...external.changes];
		} finally {
			if (!detachedRoot) this.handoffs.withdraw(pendingOutlet?.work);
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
		const hasEffects = certificate.result.journal.some((event) => event.kind !== "output");
		let resolvedExternalRoots = options.externalRoots;
		const getExternalRoots = () => {
			if (resolvedExternalRoots !== undefined) return resolvedExternalRoots;
			const actorGitRoot = resolveGitExternalRoot(projection.sourceRoot);
			return (resolvedExternalRoots = actorGitRoot ? [actorGitRoot] : []);
		};
		return {
			validate,
			exit: certificate.result.exit,
			outputStatusFlags: certificate.result.outputStatusFlags,
			observedMs: certificate.result.observedProcessMs ?? 0,
			output: loadOutputEvents(artifacts, certificate.result.journal),
			hasEffects,
			computation: reusedComputation(certificate, options.acquired),
			commitEffects: (destinations?: ReadonlyMap<string, ExecutionPathProjection>) => {
				const roots = getExternalRoots();
				return replayFilesystemEffects(
					options.workspace ?? this.replayWorkspace,
					this.store,
					artifacts,
					certificate.result.journal,
					projection,
					{
						externalRoots: roots.length ? roots : undefined,
						destinations,
						verifyUnderLocks: () => (validate() ? undefined : "replay_inputs_changed"),
					},
				);
			},
			changes: (contents: ContentChunkPool) => replayChanges(contents, artifacts, certificate.result.journal, projection, getExternalRoots()),
		};
	}
	private acquireProcess(keys: ReturnType<typeof processLookupKeys>, consumer: ProcessConsumer) {
		const { weakKey: key, aliasKey, silentStderrKey, executablePath, commandKey } = keys;
		const { scope, signal, delivery } = consumer;
		return this.handoffs.acquire({
			key, aliasKey, silentStderrKey, commandKey, scope, signal, inputs: consumer.inputs,
			waiterLease: consumer.waiterLease,
			...(delivery === "ready"
				? { join: false }
				: delivery === "delivered"
					? { join: () => (this.unstableCommands.has(commandKey) ? false : "delivered") }
					: { ...delivery, join: () => !this.unstableCommands.has(commandKey) && !consumer.waiterLease?.isBoosted }),
			producer: consumer.producer && { ...consumer.producer, executablePath, commandKey },
			lookup: (...entries) => this.plan(keys, consumer, ...entries),
		});
	}
	private async plan(
		{ weakKeys, executablePath, commandKey }: ReturnType<typeof processLookupKeys>,
		{ projection, session, computation = session?.task, signal, watch }: ProcessConsumer,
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
		const activeWatch = session
			? session.rootWatch
			: watch && !watch.proof.reason && watch.root === projection.sourceRoot
				? watch
				: this.watchRoot((await this.resolveReady()).collector, projection.sourceRoot);
		await using privateReads = session ? FilesystemReadView.ambient() : undefined;
		await using wsReads = session && privateReads ? session.workspace.openReadView(privateReads) : undefined;
		const host = session ? undefined : rootValidation(activeWatch);
		let proof = host?.proof;
		const privateUpperSnapshots = session
			? new Map(
					session.mounts.flatMap((layer) => {
						if (layer.kind === "workspace") return [];
						try {
							const stat = statSync(layer.upperDir, { bigint: true });
							const cached = session.upperSnapshots.get(layer);
							if (cached && sameFilesystemIdentity(cached.stat, stat)) return [[layer, cached] as const];
							const entry = { stat, entries: new Set(readdirSync(layer.upperDir)) };
							session.upperSnapshots.set(layer, entry);
							return [[layer, entry] as const];
						} catch {
							session.upperSnapshots.delete(layer);
							return [];
						}
					}),
				)
			: undefined;
		const privateUpperStable = () => {
			if (!privateUpperSnapshots?.size) return true;
			for (const [layer, before] of privateUpperSnapshots) {
				try {
					if (!sameFilesystemIdentity(before.stat, statSync(layer.upperDir, { bigint: true }))) return false;
				} catch {
					return false;
				}
			}
			return true;
		};
		const isUnshadowedSessionHost = (logical: string): boolean => {
			if (!session || !path.isAbsolute(logical)) return false;
			const layer = resolveSessionMount(session.mounts, logical);
			if (!layer || layer.kind === "workspace") {
				const view = resolveWorkspaceMountView(session, logical);
				return view.kind === "host" && view.path === path.resolve(logical);
			}
			const snap = privateUpperSnapshots?.get(layer);
			if (!snap) return false;
			const rel = relativeFilesystemPath(layer.mountPath, logical);
			if (rel === undefined) return false;
			if (!rel) return snap.entries.size === 0 && logical === path.resolve(logical);
			const slashAt = rel.indexOf("/");
			const first = slashAt >= 0 ? rel.slice(0, slashAt) : rel;
			return !snap.entries.has(first) && logical === path.resolve(logical);
		};
		try {
			// Borrow only the settled names actually read. Seal their backing objects with
			// the same domain proof used at commit, starting before the first validation.
			let privateInputs: Map<string, string> | undefined;
			let privateSince = 0;
			const directHostPlan = !session && projection.sourceRoot === projection.workspaceRoot;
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
							collectProofs: directHostPlan && proof ? "compiled" : Boolean(proof),
							maxFileBytes: computation && !session ? speculativeConfig().filesystem.maxLogicalBytes : undefined,
							...(session ? { isDirectHostPath: isUnshadowedSessionHost } : {}),
							...(!session && projection.sourceRoot === projection.workspaceRoot
								? {}
								: {
										resolvePath: (logical: string, expected?: DynamicDependency) => {
											if (!session) return projection.toPhysical(logical);
											if (isUnshadowedSessionHost(logical)) return logical;
											return versionedInput(session, logical, (physical, stat) => {
												if (expected?.kind !== "file" || expected.aliases || expected.role !== "input" ||
													expected.path !== logical || path.resolve(logical) !== logical) return;
												if (!session.task.ownWriters.some(w => w.owner === session.token && w.endedAt !== undefined && w.traceSettled === true &&
													w.evidence?.complete && w.external?.includes(logical))) return;
												if (!proof) {
													privateSince = monotonicMs();
													proof = session.rootWatch.proof.snapshot();
												}
												if (proof.reason || realpathSync.native(physical) !== physical ||
													!sameFilesystemIdentity(stat, lstatSync(physical, { bigint: true }))) return;
												(privateInputs ??= new Map()).set(logical, physical);
												return physical;
											}, privateUpperSnapshots!);
										},
									}),
							acceptedTaints: acceptedReplayTaints(),
							...(session ? sharedCacheValidation(session.rootWatch.validationCache, session.rootWatch.proof) : host?.validation),
							...(wsReads ? { readView: (p: string) => (projection.isWorkspacePhysical(p) ? wsReads : undefined) } : {}),
						},
						...(live ? { live: { certificate: live, artifacts, acceptedTaints: acceptedReplayTaints() } } : {}),
						...(includeStore !== undefined ? { includeStore } : {}),
					}),
				)
			).output;
			const lk = plan.lookup;
			for (const [m, v] of [
				["validationCandidates", lk.candidateCertificates], ["validationPathsets", lk.pathsetsValidated],
				["validationFilesRead", lk.filesRead], ["validationBytesRead", lk.bytesRead],
				["validationArtifactsLoaded", lk.artifactsLoaded], ["validationArtifactBytesRead", lk.artifactBytesRead],
			] as const) this.add(computation, m, v);
			if (plan.kind === "miss" && plan.lookup.candidateCertificates > 0) {
				const detail = `reuse_miss:${plan.reasons.join(",")}${plan.indeterminateReasons?.length ? `(${plan.indeterminateReasons.join(",")})` : ""}${plan.changedDependencies?.length ? `:${plan.changedDependencies.join(",")}` : ""}`;
				if (computation) this.setError(computation, detail);
				else this.setError(undefined, `actor_${detail}`);
			}
			if (plan.kind === "miss") return;
			let adopted = false;
			try {
				const evidenceTree = plan.certificate.dependencyCertificate.tree;
				const used: Iterable<DynamicDependency> = privateInputs
					? [...iterateEvidenceLeaves(evidenceTree)].filter((dep) => dep.kind === "file" && privateInputs!.has(dep.path))
					: iterateEvidenceLeaves(evidenceTree);
				if (
					!isStable() ||
					!privateUpperStable() ||
					(session && privateInputs && (used as DynamicDependency[]).length &&
						await privateInterference(session, new Set(privateInputs.keys()), privateSince).catch(() => true))
				)
					return;
				const validateProof =
					directHostPlan && !privateInputs && proof && plan.validation.compiledSeal
						? proof.sealCompiled(plan.validation.compiledSeal)
						: (proof?.seal(
								used,
								(target) => session ? privateInputs?.get(target) : projection.toPhysical(target),
								undefined,
								plan.validation.proofs,
								!session,
								!session
									? {
											trustCapturedChains: true,
											...(directHostPlan && !privateInputs && evidenceTree && (evidenceTree.flags & EvidenceFlags.EPOCH_CACHEABLE) !== 0
												? {
														onCompiled: (compiled) => {
															const node = plan.validation.validatedNode;
															if (node && activeWatch.validationCache.validatedNodes.get(evidenceTree.id) === node)
																node.compiledSeal = compiled;
														},
													}
												: {}),
										}
									: undefined,
							) ?? (() => true));
				const validate = () => isStable() && validateProof();
				const result = { ...plan, validate, proof };
				proof = undefined;
				adopted = true;
				return result;
			} finally {
				if (!adopted) await plan.artifacts.dispose();
			}
		} finally {
			proof?.close();
		}
	}
	private probeHeldExecAvailability(
		pid: number, executablePath: string, actorAuthority: boolean, fastOnly: boolean, signal?: AbortSignal,
	): { readonly available: boolean | Promise<boolean>; readonly getArgv: () => string[] | undefined } {
		let loaded = false, cachedArgv: string[] | undefined, cachedKey: string | undefined;
		const getCommandKey = (): string | undefined => {
			if (!loaded) {
				loaded = true;
				cachedArgv = readHeldExecArgv(pid);
				cachedKey = cachedArgv ? processCommandKey(executablePath, cachedArgv) : undefined;
			}
			return cachedKey;
		};
		const isUnstable = () => Boolean(this.unstableCommands.size && getCommandKey() && this.unstableCommands.has(cachedKey!));
		const handoffAvailable = () => {
			if (!this.handoffs.mayHaveExecutable(executablePath, actorAuthority)) return false;
			const ck = getCommandKey();
			return !(ck && this.unstableCommands.has(ck)) && (ck === undefined || this.handoffs.mayHaveCommand(ck, executablePath, actorAuthority));
		};
		let available: boolean | Promise<boolean> = true;
		if (!handoffAvailable()) {
			const fast = this.store.inspectAvailabilityFast(executablePath, getCommandKey, signal);
			available = fast !== undefined
				? (fast && !isUnstable()) || handoffAvailable()
				: fastOnly ? true : this.store.refreshCertificateIndex(signal).then((loaded) => {
					const refreshed = loaded ? this.store.inspectAvailabilityFast(executablePath, getCommandKey, signal) : undefined;
					if (refreshed !== undefined) return (refreshed && !isUnstable()) || handoffAvailable();
					return this.store.knownFilterFast(signal)?.executables.size === 0 ? handoffAvailable() : !isUnstable();
				});
		}
		return { available, getArgv: () => cachedArgv };
	}
	private async inspectHeldProc(
		pid: number,
		statusText: string | undefined,
		projection: ExecutionPathProjection,
		options: {
			readonly actorAuthority: boolean;
			readonly signal?: AbortSignal;
			readonly pinFd?: boolean;
			readonly skipExe?: (target: string) => boolean;
			readonly requireCwdWithin?: string;
			readonly probeAvailability: boolean;
			readonly fastProbeOnly: boolean;
			readonly requireAvailable?: boolean;
			readonly checkDescriptors?: boolean;
			readonly deferWhenUnavailable?: boolean;
		},
	) {
		const installed = `/proc/${pid}/exe`;
		let logicalCwd: string, target: string;
		if (options.pinFd) {
			try { target = readlinkSync(installed); } catch { return { kind: "skip" as const }; }
			if (options.skipExe?.(target)) return { kind: "skip" as const };
			try { logicalCwd = readlinkSync(`/proc/${pid}/cwd`); } catch { return { kind: "skip" as const }; }
			if (!target.startsWith("/") || !logicalCwd.startsWith("/")) return { kind: "skip" as const };
		} else {
			logicalCwd = readlinkSync(`/proc/${pid}/cwd`);
			if (options.requireCwdWithin && !pathContains(options.requireCwdWithin, logicalCwd)) return { kind: "cwd_outside" as const };
			target = readlinkSync(installed);
		}
		let fd: number | undefined;
		let transferred = false;
		if (options.pinFd) {
			try { fd = openSync(installed, "r"); } catch { return { kind: "skip" as const }; }
		}
		try {
			const imageSource = fd !== undefined ? `/proc/${process.pid}/fd/${fd}` : installed;
			const image = installedImage(target, imageSource);
			const executable = options.pinFd ? projection.toPhysical(image.executable) : image.executable;
			const cwd = options.pinFd ? projection.toPhysical(logicalCwd) : logicalCwd;
			if (!executable || !cwd) return { kind: "skip" as const };
			let installedStat = image.installedStat;
			if (fd !== undefined) {
				try {
					lstatSync(executable);
					if (!lstatSync(cwd).isDirectory()) return { kind: "skip" as const };
					installedStat = fstatSync(fd, { bigint: true });
				} catch { return { kind: "skip" as const }; }
			}
			const probe = options.probeAvailability
				? this.probeHeldExecAvailability(pid, projection.toLogical(executable), options.actorAuthority, options.fastProbeOnly, options.signal)
				: undefined;
			const available = probe
				? (typeof probe.available === "boolean" ? probe.available : await probe.available)
				: (options.actorAuthority ? false : undefined);
			if (options.requireAvailable && !available) return { kind: "miss" as const };
			const descriptorNames = options.checkDescriptors ? checkReplayableDescriptors(pid) : undefined;
			installedStat ??= statSync(installed, { bigint: true });
			const cachedExe = installedStat.nlink ? cachedCapture(installedStat, executable) : undefined;
			if (options.deferWhenUnavailable && !available && descriptorNames?._checked) {
				const checked = descriptorNames._checked;
				const argv = probe?.getArgv();
				const raw = captureDeferredProcSync(pid, descriptorNames, statusText, Boolean(argv));
				let built: ReturnType<typeof inspectHeldExecProcessSync> | undefined;
				const getSnapshot = () => (built ??= inspectHeldExecProcessSync(pid, executable, false, descriptorNames, {
					cwd: logicalCwd, argv, statusText, raw,
				}));
				transferred = true;
				return {
					kind: "deferred" as const, fd, installed, imageSource, executable, cwd, installedStat, cachedExe,
					available: false as const, outputEndpoints: [checked[1]![1], checked[2]![1]] as readonly [string, string], getSnapshot,
				};
			}
			const snapshot = inspectHeldExecProcessSync(pid, executable, options.actorAuthority, descriptorNames, {
				cwd: logicalCwd, argv: probe?.getArgv(), statusText,
			});
			transferred = true;
			return { kind: "ready" as const, fd, installed, imageSource, executable, cwd, installedStat, cachedExe, available, snapshot };
		} finally {
			if (fd !== undefined && !transferred) closeSync(fd);
		}
	}
	private decideHeldExec(
		process: HeldExecProcess,
		scope?: ExecutionScope,
		record?: ActorImageRecorder,
		parentSteps?: string,
		onReplay?: (info: ReplayedActorChild) => void,
		preBarrier = false,
		watch?: RootWatchState,
		waiterLease?: ComputationLease,
	): Promise<HeldExecDecision> {
		return withForegroundPriority(async () => {
		const observation = this.observations.getStore();
		const measured = (decision: HeldExecDecision): HeldExecDecision => {
			if (decision.kind === "replay") {
				decision = {
					...decision,
					...(decision.verifyAfterBarrier
						? { verifyAfterBarrier: AsyncLocalStorage.bind(decision.verifyAfterBarrier) }
						: {}),
					validate: AsyncLocalStorage.bind(decision.validate),
					...(decision.commit ? { commit: AsyncLocalStorage.bind(decision.commit) } : {}),
					adopted: decision.adopted && AsyncLocalStorage.bind(decision.adopted),
					settle: decision.settle && AsyncLocalStorage.bind(decision.settle),
				};
			}
			return !observation || observation.closed || !sameScope(observation.scope, scope)
				? decision
				: { ...decision, observeTiming: (timing) => { if (!observation.closed) observation.heldClock.record(timing); } };
		};
		let settle: ((consumed: boolean) => void | Promise<void>) | undefined;
		this.add(undefined, "requests");
		try {
			process.signal?.throwIfAborted();
			const reuseEnabled = observation?.reuseEnabled !== false;
			if (!record && !reuseEnabled) {
				this.add(undefined, "misses");
				return measured({ kind: "continue" });
			}
			const sourceRoot = path.resolve(process.sourceRoot);
			const projection = new ExecutionPathProjection({ sourceRoot, workspaceRoot: sourceRoot });
			const inspected = await this.inspectHeldProc(process.pid, process.statusText, projection, {
				actorAuthority: true, signal: process.signal, requireCwdWithin: sourceRoot,
				probeAvailability: reuseEnabled, fastProbeOnly: false, requireAvailable: !record, checkDescriptors: true,
				deferWhenUnavailable: Boolean(record),
			});
			if (inspected.kind === "cwd_outside") {
				this.setError(undefined, "actor_bypass:cwd_outside_workspace", "bypasses");
				return measured({ kind: "continue" });
			}
			if (inspected.kind !== "ready" && inspected.kind !== "deferred") {
				this.add(undefined, "misses");
				return measured({ kind: "continue" });
			}
			const { installed, executable, installedStat, cachedExe, available } = inspected;
			const getSnapshot = inspected.kind === "deferred" ? inspected.getSnapshot : () => inspected.snapshot;
			const outputEndpoints = inspected.kind === "deferred" ? inspected.outputEndpoints : inspected.snapshot.context.outputEndpoints;
			if (inspected.kind === "ready" && !validProcessContext(inspected.snapshot.context))
				throw new Error("held process descriptors are not replayable");
			let identity: ExecPrototype | undefined;
			const captureVerifiedExeDigest = async (
				sourcePath: string,
				expectedStat: BigIntStats,
				signal: AbortSignal | undefined,
				priority: boolean,
			): Promise<Sha256Digest | undefined> => {
				const takenAt = Date.now();
				const { output } = await TimelineInterval.collect(() => {
					const run = () => captureFileDigest(sourcePath, Infinity, signal, false, undefined, expectedStat);
					return priority ? withPriorityIO(run) : run();
				});
				if (!sameFilesystemIdentity(installedStat, output.stat)) return priority ? `sha256:${output.hash}` : undefined;
				if (installedStat.nlink) rememberCapture(output, takenAt);
				return `sha256:${output.hash}`;
			};
			const continued = () => {
				const configuration = currentSpeculativeConfiguration();
				const resolveImage = async () => {
					if (identity) return identity;
					let snap: ReturnType<typeof inspectHeldExecProcessSync>;
					try { snap = getSnapshot(); } catch { return; }
					if (!validProcessContext(snap.context)) return;
					const platformFingerprint = this.resolvedPlatformFingerprint ?? (await this.resolvePlatformFingerprint());
					const stepContext = controlledSubcomputeChannel(snap.environment)?.identity ?? parentSteps;
					const build = (digest: Sha256Digest) =>
						(identity ??= bufferedProcessPrototype(snap, projection, digest, platformFingerprint, stepContext));
					const image = cachedExe ?? (installedStat.nlink ? cachedCapture(installedStat, executable) : undefined);
					if (image) return configuration.run(() => build(`sha256:${image.hash}`));
					if (available || !installedStat.nlink) return;
					const after = await stat(executable, { bigint: true }).catch(() => undefined);
					if (!after || !sameFilesystemIdentity(installedStat, after)) return;
					const digest = await captureVerifiedExeDigest(executable, after, this.publicationController.signal, false);
					return digest ? build(digest) : undefined;
				};
				let verified: ReturnType<typeof resolveImage> | undefined;
				const resolve = () => verified ??= resolveImage();
				record?.({
					pid: process.pid,
					executable,
					outputEndpoints,
					getImage: getSnapshot,
					installed: installedStat,
					...(identity ? { prototype: identity } : {}),
					resolve,
				});
				return measured({ kind: "continue" });
			};
			if (!available) {
				this.add(undefined, "misses");
				return continued();
			}
			const { snapshot } = inspected;
			const platformFingerprint = this.resolvedPlatformFingerprint ?? (await this.resolvePlatformFingerprint());
			const stepContext = controlledSubcomputeChannel(snapshot.environment)?.identity ?? parentSteps;
			const digest: Sha256Digest = cachedExe
				? `sha256:${cachedExe.hash}`
				: (await captureVerifiedExeDigest(installed, installedStat, process.signal, true))!;
			const prototype = (identity = bufferedProcessPrototype(snapshot, projection, digest, platformFingerprint, stepContext));
			const keys = processLookupKeys(prototype);
			const result = await this.acquireProcess(keys, {
				projection, scope, signal: process.signal, watch, waiterLease, delivery: "delivered",
			});
			const acquired = result.kind === "hit" ? result : undefined;
			settle = acquired?.settle;
			const { plan } = acquired ?? {};
			if (!acquired || !plan || plan.certificate.result.exit.kind !== "code") {
				this.add(undefined, "misses");
				return continued();
			}
			const replay = this.prepareReplay(plan, projection, { workspace: this.replayWorkspace, acquired });
			const { computation } = replay;
			const decision = measured(buildHeldReplayDecision(replay, (replay.exit as { kind: "code"; code: number }).code, {
				...(preBarrier
					? {
							verifyAfterBarrier: () => {
								try {
									const afterContext = captureProcessContextSync(process.pid, checkReplayableDescriptors(process.pid), false);
									return (
										afterContext.key === snapshot.context.key &&
										afterContext.umask === snapshot.context.umask &&
										readlinkSync(`/proc/${process.pid}/cwd`) === snapshot.cwd
									);
								} catch { return false; }
							},
						}
					: {}),
				settle,
				...(replay.hasEffects
					? {
							commit: async () => {
								try { process.signal?.throwIfAborted(); await replay.commitEffects(); }
								catch (error) { this.setError(undefined, `actor_child_commit:${errorMessage(error)}`); throw error; }
							},
						}
					: {}),
				adopted: () => {
					if (observation && !observation.closed && sameScope(observation.scope, scope))
						observation.computations.push(computation);
					this.recordHit(undefined, acquired, replay.observedMs, false, scope);
					onReplay?.({
						outputEndpoints: snapshot.context.outputEndpoints,
						hasWorkspaceEffects: plan.certificate.result.journal.some((item) => item.kind === "workspace"),
						tree: plan.certificate.dependencyCertificate.tree,
						taints: plan.certificate.dependencyCertificate.taints,
					});
				},
			}));
			settle = undefined;
			return decision;
		} catch (error) {
			this.setError(undefined, `actor_child:${errorMessage(error)}`, "bypasses");
			return measured({ kind: "continue" });
		} finally {
			await settle?.(false);
		}
		});
	}
	private add(session: Pick<ProcessComputation, "metrics"> | undefined, metric: CountedReuseMetric, value = 1): void {
		(session?.metrics ?? this.actorCounters)[metric] += value;
		if (session) this.counters[metric] += value;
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
	}
}
function buildHeldReplayDecision(
	replay: { readonly output: readonly BufferedOutput[]; readonly outputStatusFlags?: readonly [number, number]; readonly validate: () => boolean },
	exitCode: number,
	hooks: {
		readonly suppressOutput?: boolean;
		readonly verifyAfterBarrier?: () => boolean;
		readonly validate?: () => boolean;
		readonly commit?: () => Promise<void>;
		readonly adopted?: () => void;
		readonly settle?: (consumed: boolean) => void | Promise<void>;
	},
): HeldExecDecision {
	return {
		kind: "replay",
		exitCode,
		output: hooks.suppressOutput ? [] : replay.output,
		...(!hooks.suppressOutput && replay.outputStatusFlags ? { outputStatusFlags: replay.outputStatusFlags } : {}),
		validate: hooks.validate ?? replay.validate,
		...(hooks.verifyAfterBarrier ? { verifyAfterBarrier: hooks.verifyAfterBarrier } : {}),
		...(hooks.commit ? { commit: hooks.commit } : {}),
		...(hooks.adopted ? { adopted: hooks.adopted } : {}),
		...(hooks.settle ? { settle: hooks.settle } : {}),
	};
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
	const { byteStreamKey: streamKey, silentStderrKey, distinctStderr, observedOutputs } = context;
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
	private readonly spans: { readonly startedAt: number; readonly completedAt: number }[] = [];
	record(timing: HeldExecTiming): void {
		let start = timing.requestedAt;
		let end = timing.completedAt;
		if (end <= start) return;
		let left = 0;
		let right = this.spans.length;
		while (left < right) {
			const middle = (left + right) >>> 1;
			if (this.spans[middle]!.completedAt < start) left = middle + 1;
			else right = middle;
		}
		while (right < this.spans.length && this.spans[right]!.startedAt <= end) {
			start = Math.min(start, this.spans[right]!.startedAt);
			end = Math.max(end, this.spans[right++]!.completedAt);
		}
		this.spans.splice(left, right - left, { startedAt: start, completedAt: end });
	}
	dependencies(): TimelineDependency[] {
		if (!this.spans.length) return [];
		return [{
			computation: new TimelineInterval(this.spans[0]!.startedAt, this.spans.at(-1)!.completedAt, []),
			overhead: true,
			shared: this.spans,
		}];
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
function forwardRootEvidenceReason(
	session: ActiveSession,
	reason: string,
): void {
	const transient = reason.startsWith("mutable:host_discontinuity:");
	markSessionUnadoptable(session.task, `top_evidence:${reason}@session_seal`, { transient });
}
function markSessionUnadoptable(
	session: ProcessComputation,
	reason: string,
	options?: { readonly transient?: boolean },
): void {
	session.incompleteReasons.add(reason);
	if (session.adoptable) {
		const pendingOutputs = session.retire();
		session.onUnadoptable?.(reason, { pendingOutputs, ...options });
	}
}
type LiveProbe = (snap?: TraceTail) => Promise<boolean>;

function createEventDriver(run: () => Promise<void>) {
	let scheduled: ReturnType<typeof setImmediate> | undefined;
	let active = false, pending = false;
	const trigger = () => {
		if (active) { pending = true; return; }
		if (scheduled) return;
		scheduled = setImmediate(() => {
			scheduled = undefined;
			active = true;
			pending = false;
			void run().finally(() => {
				active = false;
				if (pending) { pending = false; trigger(); }
			});
		});
		scheduled.unref?.();
	};
	const clear = () => {
		pending = false;
		if (scheduled) { clearImmediate(scheduled); scheduled = undefined; }
	};
	return { trigger, clear };
}

// The running interval owns its subscription. Probes advance only on kernel trace, write, or waiter events.
class SessionProbes {
	private readonly probes = new Map<LiveProbe, TraceTail>();
	private readonly driver = createEventDriver(async () => {
		if (!this.probes.size) return;
		const reads = new Map<TraceTail, TraceTail | undefined>();
		for (const [probe, tail] of [...this.probes]) {
			if (!this.probes.has(probe)) continue;
			if (!reads.has(tail)) reads.set(tail, await tail.read().catch(() => undefined));
			if (this.probes.has(probe) && await probe(reads.get(tail))) this.remove(probe);
		}
	});
	watch(tail: TraceTail, probe: LiveProbe): void {
		this.probes.set(probe, tail);
		this.driver.trigger();
	}
	trigger(): void { if (this.probes.size) this.driver.trigger(); }
	remove(probe: LiveProbe): void { if (this.probes.delete(probe) && !this.probes.size) this.clear(); }
	clear(): void { this.probes.clear(); this.driver.clear(); }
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
	) => Promise<ObservedWalkProbe> | ObservedWalkProbe;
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
				if (parent.denied || parent.enotdir) return parent;
				if (parent.leafMissing) {
					const missingPath = path.posix.join(parent.missingPath ?? parent.path, logical.slice(sep + 1));
					const denied = options.onMissingPath?.(missingPath);
					return denied ? { ...parent, denied } : { ...parent, missingPath, leafMissing: true };
				}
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
			const rawProbed = options.probeSegment(rawNext, { ancestor, hasPending: cursor.pending.length > 0 });
			const probed = rawProbed instanceof Promise ? await rawProbed : rawProbed;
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
			const rawLeaf = options.probeSegment(cursor.current, { ancestor: false, hasPending: false });
			const probed = rawLeaf instanceof Promise ? await rawLeaf : rawLeaf;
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
	snap: TraceTail,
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
	const subtree = spec.execution
		? await selectExecutionSubtree(snap, spec.execution, spec.signal, env.observeOptions?.sealedChildren)
		: undefined;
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
	let obs = await observeExecution({ read: async () => snap }, spec.image, spec.cwd, {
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
		readonly allowCopiedUpTarget?: (resolvedTarget: string) => boolean;
		readonly allowVanishedTarget?: (target: string) => boolean;
	},
): Promise<((target: string) => boolean) & { overlaps(dir: string): boolean }> {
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
		if (options?.allowCopiedUpTarget?.(resolvedTarget)) {
			taints.add("clock");
			taints.add("confinement_observation");
			allowed.add(target);
			allowed.add(resolvedTarget);
			continue;
		}
		if (!options?.allowVanishedTarget?.(target)) {
			taints.add("mutable_input");
			recordIncomplete(`metadata_changed:${target}`);
		}
	}
	let selfAccessIndex: FilesystemPathIndex | null | undefined;
	const check = Object.assign((target: string) => allowed.has(target) || selfAccess(target), {
		overlaps(dir: string): boolean {
			if (selfAccessIndex === undefined) {
				if (!opened) selfAccess("");
				const paths = [...allowed, ...(opened ?? [])];
				selfAccessIndex = paths.length ? filesystemPathIndex(paths) : null;
			}
			return Boolean(selfAccessIndex?.overlaps(dir));
		},
	});
	return check;
}
type DependencyCaptureEnv =
	| {
			readonly kind: "sandbox";
			readonly session: ActiveSession;
			readonly beforeView: WorkspaceVersionView;
			readonly effects: WorkspaceTransactionDiff;
			readonly external: Awaited<ReturnType<typeof privateCommits>>;
			readonly privateExit: PrivateExitSnapshot;
			readonly resolvedTargets?: ReadonlyMap<string, WorkspaceResolvedTarget>;
			readonly continuity: {
				readonly hostSince: bigint | undefined;
				readonly sessionSeal?: boolean;
			};
	  }
	| {
			readonly kind: "native";
			readonly proof: ReturnType<typeof executionDomainProof>;
			readonly hostFacts: HostFactCache;
			readonly ephemeralPaths?: ReadonlySet<string>;
			readonly validationCache?: SharedValidationCache;
			readonly trustedRuns?: readonly DynamicDependencyCertificate[];
			readonly signal?: AbortSignal;
	  };
type DirectBindingNode = ValidatedPathProof["chain"][number];
const directStatNode = (info: BigIntStats): DirectBindingNode => ({
	dev: info.dev, ino: info.ino, isSymlink: false, blocks: info.blocks, blksize: info.blksize,
});
type HostEntryResult = Awaited<ReturnType<typeof captureFilesystemEntry>>;
type QualifiedHostInput = { readonly entry: HostEntryResult; readonly chain: readonly DirectBindingNode[] };
type ObservedPathItem = ExecutionObservation["paths"][number];
const ignoreMissingOrDenied = (error: unknown) => {
	if (missing(error)) return undefined;
	const code = (error as NodeJS.ErrnoException | undefined)?.code;
	if (code === "EACCES" || code === "EPERM") return "denied" as const;
	throw error;
};
interface DomainPathFacts {
	entry?: Promise<HostEntryResult>;
	entryVersion?: bigint;
	resolvedEntry?: HostEntryResult;
	absent?: boolean;
	chain?: Promise<QualifiedHostInput | undefined>;
	chainVersion?: bigint;
	resolvedChain?: QualifiedHostInput;
	capturedChain?: ValidatedPathProof;
}
export interface DomainFactBacking {
	readonly sourceRoot: string;
	version: bigint | undefined;
	generation: number;
	readonly paths: Map<string, DomainPathFacts>;
	readonly entryInodes: Map<string, { readonly dev: bigint; readonly ino: bigint; readonly isDir: boolean; readonly paths: Set<string> }>;
}
interface RootWatchState {
	readonly root: string;
	readonly domain: ReturnType<ReadyBackend["collector"]["open"]>;
	readonly proof: ReturnType<typeof executionDomainProof>;
	readonly validationCache: SharedValidationCache;
	readonly facts: DomainFactBacking;
}
export const createDomainFactBacking = (sourceRoot: string): DomainFactBacking => ({
	sourceRoot, version: undefined, generation: 0,
	paths: new Map(), entryInodes: new Map(),
});
function clearVolatileDomainFacts(facts: DomainFactBacking): void {
	facts.generation++;
	facts.paths.clear();
	facts.entryInodes.clear();
}
function ensureDomainPathFacts(facts: DomainFactBacking, p: string): DomainPathFacts {
	let rec = facts.paths.get(p);
	if (!rec) facts.paths.set(p, (rec = {}));
	return rec;
}
function syncDomainFacts(watch: RootWatchState): void {
	const { facts, domain, proof } = watch;
	const ver = domain.closed ? undefined : proof.version();
	if (ver === undefined) {
		clearVolatileDomainFacts(facts);
		facts.version = undefined;
		return;
	}
	if (facts.version === ver) return;
	if (facts.version !== undefined && facts.entryInodes.size) {
		const res = domain.changes(
			facts.version,
			[...facts.entryInodes.values()].map((v) => ({ dev: v.dev, ino: v.ino, contents: true, atime: true })),
		);
		if (!res) clearVolatileDomainFacts(facts);
		else if (res.objects.size || res.unstable.size) {
			const dirty = res.unstable.size ? new Set([...res.objects, ...res.unstable]) : res.objects;
			let rootChanged = false;
			const changedDirs: string[] = [];
			for (const key of dirty) {
				const rec = facts.entryInodes.get(key);
				if (!rec) continue;
				if (rec.isDir) {
					for (const dir of rec.paths) {
						if (dir === "/") { rootChanged = true; break; }
						changedDirs.push(dir);
					}
					if (rootChanged) break;
				}
				for (const p of rec.paths) facts.paths.delete(p);
				facts.entryInodes.delete(key);
			}
			if (rootChanged) clearVolatileDomainFacts(facts);
			else if (changedDirs.length) {
				facts.generation++;
				const changedIndex = filesystemPathIndex(changedDirs);
				const underChangedDir = (p: string) => changedIndex.hasAncestorOrSelf(p);
				for (const p of facts.paths.keys()) if (underChangedDir(p)) facts.paths.delete(p);
				for (const [inodeKey, rec] of facts.entryInodes) {
					for (const p of rec.paths) if (underChangedDir(p)) rec.paths.delete(p);
					if (!rec.paths.size) facts.entryInodes.delete(inodeKey);
				}
			}
		}
	}
	facts.version = ver;
}
const isQualifiedHostInputStat = (info: BigIntStats, selfUid: bigint) =>
	(info.uid === 0n || info.uid === selfUid) &&
	((info.mode & 18n) === 0n || (info.isDirectory() && (info.mode & 0o1000n) !== 0n)) &&
	(info.isFile() || info.isDirectory());
/** Strips `atimeNs` when either observed relatime advancement or eBPF S_ATIME continuity proves pure atime change. */
function stripRelatimeMetadata(
	dep: Extract<DynamicDependency, { kind: "metadata" }>,
	observed: Pick<Extract<DynamicDependency, { kind: "metadata" }>, "fields" | "digest">,
	options: {
		readonly baseline?: FilesystemObservationEvidence;
		readonly sampleOrder: "pre" | "post";
		readonly allowObserved?: boolean;
		readonly observedAtimeNs?: bigint;
		readonly observedNonAtimeDigest?: Sha256Digest | (() => Sha256Digest | undefined);
		readonly observedRelatimeArmed?: boolean;
		readonly kernelBaseline?: BigIntStats;
		readonly trustedIntervalSample?: boolean;
		readonly isPureAtime?: (dev: bigint, ino: bigint) => boolean;
	},
): Extract<DynamicDependency, { kind: "metadata" }> | undefined {
	const fields = observed.fields ?? FILESYSTEM_OBSERVATION_FIELDS;
	if (!fields.includes("atimeNs")) return undefined;
	const nonAtime = fields.filter((field) => field !== "atimeNs");
	const { baseline, sampleOrder, observedAtimeNs, observedNonAtimeDigest, observedRelatimeArmed, kernelBaseline, trustedIntervalSample, isPureAtime } = options;
	let resolvedObsNonAtime: Sha256Digest | undefined;
	let hasResolvedObsNonAtime = false;
	const getObsNonAtime = () => {
		if (!hasResolvedObsNonAtime) {
			hasResolvedObsNonAtime = true;
			resolvedObsNonAtime = typeof observedNonAtimeDigest === "function" ? observedNonAtimeDigest() : observedNonAtimeDigest;
		}
		return resolvedObsNonAtime;
	};
	if (options.allowObserved !== false) {
		if (observedRelatimeArmed) {
			const obsDigest = getObsNonAtime();
			if (obsDigest) return { ...dep, fields: nonAtime, digest: obsDigest };
		}
		if (baseline) {
			const digestSame = filesystemObservationDigest(baseline, observed.fields) === observed.digest;
			const nonAtimeDigest = digestSame ? undefined : filesystemObservationDigest(baseline, nonAtime);
			const matched = digestSame
				? baseline.atimeNs <= baseline.mtimeNs || baseline.atimeNs <= baseline.ctimeNs
				: (() => {
						const obsDigest = getObsNonAtime();
						const cur = { atimeNs: baseline.atimeNs, nonAtimeDigest };
						const obs = { atimeNs: observedAtimeNs, nonAtimeDigest: obsDigest };
						const before = sampleOrder === "pre" ? cur : obs;
						const after = sampleOrder === "pre" ? obs : cur;
						return before.atimeNs !== undefined && isSelfRelatimeAdvance(before, after, before.atimeNs <= baseline.mtimeNs || before.atimeNs <= baseline.ctimeNs);
					})();
			if (matched) return { ...dep, fields: nonAtime, digest: nonAtimeDigest ?? filesystemObservationDigest(baseline, nonAtime) };
		}
	}
	if (!kernelBaseline || !isPureAtime || !isPureAtime(kernelBaseline.dev, kernelBaseline.ino)) return undefined;
	const nonAtimeDigest = filesystemObservationDigest(kernelBaseline, nonAtime);
	const kernelMatches =
		trustedIntervalSample ||
		filesystemObservationDigest(kernelBaseline, fields) === observed.digest ||
		(() => {
			const obsDigest = getObsNonAtime();
			return obsDigest !== undefined && nonAtimeDigest === obsDigest;
		})();
	return kernelMatches ? { ...dep, fields: nonAtime, digest: nonAtimeDigest } : undefined;
}
const isUnresolvedProcessPath = (observedPath: string) =>
	/^\/proc\/(?:self|thread-self|\d+)\/(?:task\/\d+\/)?(?:cwd|root|fd|map_files)\//.test(observedPath) ||
	/^\/dev\/fd\/\d+\//.test(observedPath);
const observedPathDedupKey = (item: ObservedPathItem) =>
	item.role === "metadata"
		? `m\0${item.path}\0${item.followSymlinks}\0${item.fields?.join(",") ?? ""}\0${item.digest}\0${item.afterWrite ? 1 : 0}\0${item.relatimeArmed ? 1 : 0}`
		: `p\0${item.path}\0${item.role}\0${item.followSymlinks !== false ? 1 : 0}\0${Boolean(item.listed)}\0${item.lookupFailure ?? ""}`;
interface HostCaptureOptions {
	readonly view: FilesystemReadView;
	readonly deniedPaths: readonly string[];
	readonly sourceRoot?: string;
	readonly files?: ResourceObjectInputs;
	readonly volatilePaths?: readonly string[];
	readonly managedPaths?: readonly string[];
	readonly backing?: DomainFactBacking;
	readonly signal?: AbortSignal;
}
/** eBPF-versioned host fact cache: single-pass file/dir reads, pathname probes, and chain memos. */
export class HostFactCache {
	readonly options: HostCaptureOptions;
	readonly selfUid = BigInt(process.getuid?.() ?? -1);
	readonly capturedChains = new Map<string, ValidatedPathProof>();
	readonly entry: (target: string) => Promise<HostEntryResult>;
	readonly walkQualifiedChain: (target: string) => Promise<QualifiedHostInput | undefined>;
	private readonly backingGeneration: number | undefined;
	private readonly backingVersion: bigint | undefined;
	private readonly canShare: (target: string) => boolean;
	private readonly dirChains = new Map<string, readonly DirectBindingNode[]>();
	private rootNode?: DirectBindingNode;
	private readonly deferredWorkspaceInputs = new Map<string, BigIntStats>();
	private readonly inputSlots = { bytes: 0, entries: 0 };

	constructor(options: HostCaptureOptions) {
		this.options = options;
		const { view, volatilePaths = [], managedPaths = [], backing } = options;
		const gen = backing?.generation;
		const ver = backing?.version;
		this.backingGeneration = gen;
		this.backingVersion = ver;
		const canShare = (target: string) =>
			Boolean(backing && backing.version !== undefined && backing.generation === gen && !pathContains(backing.sourceRoot, target));
		this.canShare = canShare;
		const shareDomainFact = <T>(
			target: string,
			pendingKey: "entry" | "chain",
			versionKey: "entryVersion" | "chainVersion",
			readResolved: (slot: DomainPathFacts) => T | undefined,
			compute: () => Promise<T>,
			onResolved: (slot: DomainPathFacts, value: T) => boolean,
		): Promise<T> => {
			if (!canShare(target)) return compute();
			const existing = backing!.paths.get(target);
			const ready = existing && readResolved(existing);
			if (ready !== undefined) return Promise.resolve(ready);
			if (existing?.[pendingKey] && existing[versionKey] === ver) return existing[pendingKey] as Promise<T>;
			const slot = this.canWriteShared(target) ? (existing ?? ensureDomainPathFacts(backing!, target)) : undefined;
			const clearPending = (wrapped: Promise<T>) => {
				if (slot && backing!.paths.get(target) === slot && slot[pendingKey] === wrapped) {
					slot[pendingKey] = undefined;
					slot[versionKey] = undefined;
				}
			};
			const wrapped = compute().then(
				(res) => {
					if (!slot || !this.canWriteShared(target, slot) || slot[pendingKey] !== wrapped || !onResolved(slot, res))
						clearPending(wrapped);
					return res;
				},
				(err) => { clearPending(wrapped); throw err; },
			);
			if (slot) {
				(slot as Record<"entry" | "chain", Promise<unknown> | undefined>)[pendingKey] = wrapped;
				slot[versionKey] = ver;
			}
			return wrapped;
		};
		this.entry = sharedWalk((target: string) =>
			shareDomainFact(
				target, "entry", "entryVersion", (s) => s.resolvedEntry,
				() => captureFilesystemEntry(target, undefined, view),
				(slot, result) => {
					slot.resolvedEntry = result;
					const key = fileObjectKey(result.info);
					let rec = backing!.entryInodes.get(key);
					if (!rec) backing!.entryInodes.set(key, (rec = { dev: result.info.dev, ino: result.info.ino, isDir: result.info.isDirectory(), paths: new Set() }));
					rec.paths.add(target);
					return true;
				},
			),
		);
		const walkChain = sharedWalk(
			async ([target, ancestor]: readonly [string, boolean]): Promise<QualifiedHostInput | undefined> => {
				if (isVolatileObservedPath(target, volatilePaths, managedPaths, ancestor)) return;
				const qualified = await shareDomainFact(
					target, "chain", "chainVersion", (s) => s.resolvedChain,
					async (): Promise<QualifiedHostInput | undefined> => {
						// Resolve ancestors first so this.entry(target) only caches paths with symlink-free prefixes.
						const parent = target === path.dirname(target) ? undefined : await walkChain([path.dirname(target), true]);
						if (target !== path.dirname(target) && !parent) return;
						const captured = await this.entry(target).catch(ignoreMissingOrDenied);
						if (!captured || captured === "denied" || captured.link !== undefined || !isQualifiedHostInputStat(captured.info, this.selfUid)) return;
						const node = directStatNode(captured.info);
						return { entry: captured, chain: parent ? [node, ...parent.chain] : [node] };
					},
					(slot, res) => {
						if (!res) return false;
						slot.resolvedChain = res;
						slot.capturedChain = { kind: "object", chain: res.chain };
						return true;
					},
				);
				if (qualified) this.recordCapturedChain(path.resolve(target), { kind: "object", chain: qualified.chain });
				return qualified;
			},
			([target, ancestor]) => `${ancestor ? 1 : 0}\0${target}`,
		);
		this.walkQualifiedChain = (target: string) => walkChain([target, false]);
	}

	private canWriteShared(target: string, slot?: DomainPathFacts): boolean {
		const backing = this.options.backing;
		return Boolean(
			backing &&
			backing.version !== undefined &&
			backing.version === this.backingVersion &&
			backing.generation === this.backingGeneration &&
			!pathContains(backing.sourceRoot, target) &&
			(!slot || backing.paths.get(target) === slot),
		);
	}
	private writeShared(target: string, write: (slot: DomainPathFacts) => void, slot?: DomainPathFacts): boolean {
		if (!this.canWriteShared(target, slot)) return false;
		write(slot ?? ensureDomainPathFacts(this.options.backing!, target));
		return true;
	}

	private sharedSlot(target: string): DomainPathFacts | undefined {
		return this.canShare(target) ? this.options.backing!.paths.get(target) : undefined;
	}
	resolvedEntrySync(target: string): HostEntryResult | undefined { return this.sharedSlot(target)?.resolvedEntry; }
	resolvedChainSync(target: string): QualifiedHostInput | undefined { return this.sharedSlot(target)?.resolvedChain; }

	resolvedLeafSync(
		logical: string, info: BigIntStats, role: DependencyRole, listed: boolean, maxFileBytes?: number,
	): Extract<DynamicDependency, { kind: "file" | "directory" }> | undefined {
		if (info.isDirectory()) {
			const entries = listed ? cachedDirectoryEntries(info, logical) : undefined;
			return listed && !entries ? undefined : buildDirectoryDependency(logical, info, entries, true);
		}
		if (!info.isFile()) return undefined;
		const { files, sourceRoot, deniedPaths } = this.options;
		const limit = maxFileBytes ?? speculativeConfig().filesystem.maxLogicalBytes;
		if (info.size > BigInt(limit) ||
			(files && sourceRoot && pathContains(sourceRoot, logical) && !containsAnyFilesystemPath(deniedPaths, logical))) return undefined;
		const cached = cachedCapture(info, logical);
		return cached
			? { kind: "file", path: logical, role, contentDigest: `sha256:${cached.hash}`, metadataDigest: filesystemMetadataDigest(info) }
			: undefined;
	}

	captureLeaf(
		logical: string, info: BigIntStats, role: DependencyRole, listed: boolean,
		options?: { readonly maxFileBytes?: number; readonly fallbackHostObject?: boolean },
	): Promise<DynamicDependency | undefined> {
		if (info.isFile()) return this.captureFile(logical, info, role, options);
		if (info.isDirectory()) return this.captureDirectory(logical, info, listed);
		return options?.fallbackHostObject
			? captureHostObjectDependency(logical, logical, role, listed, info, this.options.view)
			: Promise.resolve(undefined);
	}

	private recordCapturedChain(target: string, proof: ValidatedPathProof): void {
		this.capturedChains.set(target, proof);
		this.writeShared(target, (slot) => { slot.capturedChain = proof; });
	}

	get capturedProofs(): Pick<ReadonlyMap<string, ValidatedPathProof>, "get" | "size"> {
		const backing = this.options.backing;
		if (
			!backing ||
			backing.version === undefined ||
			backing.generation !== this.backingGeneration ||
			!backing.paths.size
		)
			return this.capturedChains;
		const local = this.capturedChains;
		const shared = backing.paths;
		return {
			get size() {
				return local.size + shared.size;
			},
			get(key: string) {
				return local.get(key) ?? shared.get(key)?.capturedChain;
			},
		};
	}

	async initRootNode(): Promise<void> {
		if (this.rootNode) return;
		const rootEntry = await this.entry("/").catch(() => undefined);
		if (rootEntry && rootEntry.link === undefined && rootEntry.info.isDirectory()) {
			this.rootNode = directStatNode(rootEntry.info);
			this.dirChains.set("/", [this.rootNode]);
		}
	}

	private buildDirChain(dirPath: string, stack: readonly ObservedWalkFrame[]): readonly DirectBindingNode[] | undefined {
		const cached = this.dirChains.get(dirPath);
		if (cached || !this.rootNode) return cached;
		let depth = 0;
		for (let i = 0; i < dirPath.length; i++) if (dirPath.charCodeAt(i) === 47) depth++;
		if (stack.length !== depth || stack.at(-1)?.path !== dirPath) return undefined;
		const chain: DirectBindingNode[] = [];
		for (let i = stack.length - 1; i >= 0; i--) {
			const info = stack[i]!.kind === "directory" ? stack[i]!.info : undefined;
			if (!info) return undefined;
			chain.push(directStatNode(info));
		}
		chain.push(this.rootNode);
		this.dirChains.set(dirPath, chain);
		return chain;
	}

	recordDirectProof(walked: ObservedWalkResult, dep: DynamicDependency): void {
		if (!this.rootNode || walked.hops !== 0 || walked.links.length !== 0 || walked.denied || walked.enotdir || walked.blocked || walked.leafSymlink) return;
		const target = path.resolve(dep.path);
		if (this.capturedChains.has(target) || !isNormalizedAbsolutePosix(target)) return;
		if (dep.kind === "absence") {
			let firstMissing: string | undefined;
			let dirStack = walked.stack;
			if (walked.leafMissing && isNormalizedAbsolutePosix(walked.path)) {
				firstMissing = walked.path;
			} else {
				const idx = walked.stack.findIndex((frame) => frame.kind === "missing");
				if (idx >= 0 && isNormalizedAbsolutePosix(walked.stack[idx]!.path)) {
					firstMissing = walked.stack[idx]!.path;
					dirStack = walked.stack.slice(0, idx);
				}
			}
			if (!firstMissing) return;
			const existingPrefix = path.posix.dirname(firstMissing);
			const chain = this.buildDirChain(existingPrefix, dirStack);
			if (chain) this.recordCapturedChain(target, { kind: "absence", firstMissing, existingPrefix, chain });
		} else if (dep.kind !== "symlink" && !walked.leafMissing && walked.leafInfo && walked.path === target) {
			const chain = walked.leafInfo.isDirectory()
				? this.buildDirChain(target, walked.stack)
				: this.buildDirChain(path.posix.dirname(target), walked.stack);
			if (chain)
				this.recordCapturedChain(target, {
					kind: "object",
					chain: walked.leafInfo.isDirectory() ? chain : [directStatNode(walked.leafInfo), ...chain],
				});
		}
	}

	async hostInput(target: string): Promise<HostEntryResult | undefined> { return (await this.walkQualifiedChain(target))?.entry; }
	async captureDirectory(target: string, statInfo: BigIntStats, listed: boolean): Promise<Extract<DynamicDependency, { kind: "directory" }> | undefined> {
		const dep = await captureHostObjectDependency(target, target, "input", listed, statInfo, this.options.view);
		return dep?.kind === "directory" ? dep : undefined;
	}
	isAbsent(target: string): boolean { return Boolean(this.sharedSlot(target)?.absent); }
	recordAbsent(target: string): void {
		if (!isNormalizedAbsolutePosix(target) || !this.canWriteShared(target)) return;
		const parent = this.options.backing!.paths.get(path.posix.dirname(target));
		if (parent?.resolvedEntry || parent?.absent) this.writeShared(target, (slot) => { slot.absent = true; });
	}

	probeSegment(
		next: string,
		sandbox?: { readonly repository: string; readonly ancestor: boolean },
	): ObservedWalkProbe | Promise<ObservedWalkProbe> {
		const repository = sandbox?.repository ?? next;
		if (!sandbox && containsAnyFilesystemPath(this.options.deniedPaths, next)) return { kind: "denied", target: next };
		if (sandbox && isVolatileObservedPath(next, this.options.volatilePaths ?? [], this.options.managedPaths ?? [], sandbox.ancestor))
			return { kind: "missing", path: next, repository };
		if (this.isAbsent(next)) return { kind: "missing", path: next, repository };
		const cached = this.resolvedEntrySync(next);
		if (cached) {
			if (!sandbox) {
				return cached.link !== undefined
					? { kind: "symlink", path: next, repository, target: cached.link, info: cached.info }
					: { kind: cached.info.isDirectory() ? "directory" : cached.info.isFile() ? "file" : "special", path: next, repository, info: cached.info };
			}
			if (cached.link === undefined) {
				if (cached.info.isFile()) return { kind: "file", path: next, repository, info: cached.info };
				if (cached.info.isDirectory() && this.resolvedChainSync(next))
					return { kind: "directory", path: next, repository, info: cached.info, hostComplete: true };
			}
		}
		return (async (): Promise<ObservedWalkProbe> => {
			let captured: HostEntryResult | "denied" | undefined;
			try {
				captured = await this.entry(next);
			} catch (error) {
				if (hasErrorCode(error, "ENOENT")) { this.recordAbsent(next); return { kind: "missing", path: next, repository }; }
				if (!sandbox) { if (hasErrorCode(error, "ENOTDIR")) return { kind: "enotdir" }; throw error; }
				captured = ignoreMissingOrDenied(error);
			}
			if (captured === "denied") return { kind: "opaque" };
			if (!captured) return { kind: "missing", path: next, repository };
			if (captured.link !== undefined) {
				const hostComplete = sandbox
					? (captured.info.uid === 0n || captured.info.uid === this.selfUid) && Boolean(await this.hostInput(path.dirname(next)))
					: undefined;
				return { kind: "symlink", path: next, repository, target: captured.link, info: captured.info, ...(sandbox ? { logicalLink: next, hostComplete } : {}) };
			}
			if (captured.info.isDirectory())
				return { kind: "directory", path: next, repository, info: captured.info, ...(sandbox ? { hostComplete: Boolean(await this.hostInput(next)) } : {}) };
			if (captured.info.isFile()) return { kind: "file", path: next, repository, info: captured.info };
			return sandbox ? { kind: "missing", path: next, repository } : { kind: "special", path: next, repository, info: captured.info };
		})();
	}

	async captureFile(
		target: string,
		statInfo: BigIntStats,
		role: DependencyRole,
		options?: { readonly maxFileBytes?: number },
	): Promise<Extract<DynamicDependency, { kind: "file" }> | undefined> {
		const { files, sourceRoot, view, deniedPaths, signal } = this.options;
		if (files && sourceRoot && pathContains(sourceRoot, target) && !containsAnyFilesystemPath(deniedPaths, target))
			this.deferredWorkspaceInputs.set(target, statInfo);
		const dep = await captureHostObjectDependency(target, target, role, false, statInfo, view, {
			signal, maxFileBytes: options?.maxFileBytes,
		});
		return dep?.kind === "file" ? dep : undefined;
	}

	async persistWorkspaceInputs(observations: readonly ExecutionObservation[]): Promise<void> {
		const { files, sourceRoot, view, deniedPaths, signal } = this.options;
		if (!files || !sourceRoot || signal?.aborted) return;
		const maxReadBytes = BigInt(speculativeConfig().filesystem.maxReadBytes);
		const queue = new Map<string, BigIntStats>();
		for (const [target, st] of this.deferredWorkspaceInputs) if (st.isFile() && st.size <= maxReadBytes) queue.set(target, st);
		this.deferredWorkspaceInputs.clear();
		const names = new Set<string>();
		const { maxObservedInputs } = speculativeConfig().processReuse;
		for (const obs of observations) for (const input of obs.paths) {
			if (names.size >= maxObservedInputs) break;
			if (input.role !== "metadata" && !input.lookupFailure && pathContains(sourceRoot, input.path)) names.add(input.path);
		}
		if (names.size) {
			const resolved = await mapFilesystem([...names], async (name) => {
				try {
					const { stat, resolvedPath } = await view.statWithPath(name, true);
					const target = resolvedPath ?? (await view.realpath(name));
					return pathContains(sourceRoot, target) && !containsAnyFilesystemPath(deniedPaths, target) && stat.isFile() && stat.size <= maxReadBytes
						? { target, stat } : undefined;
				} catch { return undefined; }
			}, signal);
			for (const item of resolved) if (item && !queue.has(item.target)) queue.set(item.target, item.stat);
		}
		if (!queue.size) return;
		await mapFilesystem([...queue], async ([target, statInfo]) => {
			let reservedBytes = 0, reservedEntry = false;
			try {
				let file: BorrowedFileDigest | undefined = await files.borrowDigest(target, statInfo, files.contents, view);
				const bytes = Number(statInfo.size);
				if (!file && bytes <= files.remainingBytes - this.inputSlots.bytes && files.remainingEntries - this.inputSlots.entries > 0) {
					reservedBytes = bytes; reservedEntry = true; this.inputSlots.bytes += bytes; this.inputSlots.entries++;
					file = await captureFileContent(target, bytes, files.contents, { stat: statInfo, realPath: target, view });
				}
				if (file) await files.remember(target, file);
			} catch { /* Ignore transient errors on independent best-effort file inputs. */ } finally {
				this.inputSlots.bytes -= reservedBytes;
				if (reservedEntry) this.inputSlots.entries--;
			}
		}, signal);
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
type ObservedWaveOutcome =
	| { readonly status: "walk_failed"; readonly reason?: string }
	| { readonly status: "denied"; readonly target: string }
	| { readonly status: "content_addressed"; readonly dep: DynamicDependency; readonly host: boolean }
	| { readonly status: "skip" }
	| { readonly status: "special"; readonly taint: ProvenanceTaint | "ignored" }
	| { readonly status: "apply"; readonly run: () => void; readonly executable?: string }
	| { readonly status: "error"; readonly reason: string };
async function runObservedPathWave(
	initial: readonly ObservedPathItem[],
	options: {
		readonly signal?: AbortSignal;
		readonly deniedPaths: readonly string[];
		readonly contentAddressedView?: FilesystemReadView;
		readonly includeStableDevices: (item: ObservedPathItem) => boolean;
		readonly taints: Set<ProvenanceTaint>;
		readonly recordIncomplete: (reason: string) => void;
		readonly addDep: (dep: DynamicDependency, host: boolean) => void;
		readonly precheck?: (item: ObservedPathItem) => Extract<ObservedWaveOutcome, { status: "denied" | "special" }> | undefined;
		readonly walkItem: (item: ObservedPathItem) => Promise<{ readonly walked?: ObservedWalkResult; readonly failedReason?: string }>;
		readonly resolveTarget: (item: ObservedPathItem, walked: ObservedWalkResult) => {
			readonly observedPath: string; readonly physical: string; readonly isWorkspace: boolean; readonly caRole?: ObservedPathItem["role"];
		};
		readonly shouldSkip?: (item: ObservedPathItem, physical: string, walked: ObservedWalkResult) => boolean;
		readonly capture: (item: ObservedPathItem, walked: ObservedWalkResult, physical: string, isWorkspace: boolean) => Promise<ObservedWaveOutcome>;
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
			if (isUnresolvedProcessPath(item.path)) { options.recordIncomplete(`unresolved_process_path:${item.path}`); continue; }
			const key = observedPathDedupKey(item);
			if (seenInputs.has(key)) continue;
			seenInputs.add(key);
			wave.push(item);
		}
		if (!wave.length) continue;
		const resolved = await mapFilesystem(wave, async (item): Promise<{ item: ObservedPathItem; walked?: ObservedWalkResult; outcome: ObservedWaveOutcome }> => {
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
			return { item, walked, outcome: await options.capture(item, walked, physical, isWorkspace) };
		}, options.signal);
		const executables: string[] = [];
		for (const { item, walked, outcome } of resolved) {
			if (outcome.status === "walk_failed") { options.recordIncomplete(outcome.reason ?? `pathname_walk:${item.path}`); continue; }
			if (walked && !walked.denied) for (const link of walked.links) options.addDep(link.dep, link.host);
			if (outcome.status === "denied") { options.taints.add("escaped_sandbox"); options.recordIncomplete(`denied:${outcome.target}`); }
			else if (outcome.status === "error") options.recordIncomplete(outcome.reason);
			else if (outcome.status === "content_addressed") options.addDep(outcome.dep, outcome.host);
			else if (outcome.status === "special") { if (outcome.taint !== "ignored") options.taints.add(outcome.taint); }
			else if (outcome.status === "apply") { outcome.run(); if (outcome.executable) executables.push(outcome.executable); }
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
		readonly taints: Set<ProvenanceTaint>;
		readonly recordIncomplete: (reason: string) => void;
		readonly onLink: (link: WalkLink) => void;
		readonly onTarget: (walked: ObservedWalkResult, lock: NonNullable<ExecutionObservation["locks"]>[number]) => Promise<void>;
	},
): Promise<void> {
	const onDenied = (target: string) => {
		options.taints.add("escaped_sandbox");
		options.recordIncomplete(`denied:${target}`);
	};
	for (const lock of observations.flatMap((part) => part.locks ?? [])) {
		options.signal?.throwIfAborted();
		const target = path.resolve(lock.path);
		if (containsAnyFilesystemPath(options.deniedPaths, target)) { onDenied(target); continue; }
		const walked = await options.walk([lock.path, true, false]);
		if (!walked || walked.blocked || walked.enotdir) { options.recordIncomplete(`pathname_walk:${lock.path}`); continue; }
		if (walked.denied) { onDenied(walked.denied); continue; }
		for (const link of walked.links) options.onLink(link);
		if (containsAnyFilesystemPath(options.deniedPaths, walked.path)) { onDenied(walked.path); continue; }
		await options.onTarget(walked, lock);
	}
}
function buildCapturedDependencyCertificate(
	evidence: Pick<Awaited<ReturnType<typeof captureDependencies>>, "complete" | "tree" | "taints">,
	complete = evidence.complete,
): DynamicDependencyCertificate {
	return Object.freeze({ complete, ...(evidence.tree ? { tree: evidence.tree } : {}), taints: evidence.taints });
}
function finalizeCapturedDependencies(
	tree: EvidenceNode | undefined,
	taints: ReadonlySet<ProvenanceTaint>,
	incompleteReasons: ReadonlySet<string>,
	complete: boolean,
	sourceComplete: boolean,
	extra?: {
		readonly sortTaints?: boolean;
		readonly validateProof?: () => boolean;
		readonly sealedProof?: SealedSessionProof;
	},
) {
	const finalComplete = complete && incompleteReasons.size === 0;
	const taintList = extra?.sortTaints ? [...taints].sort() : [...taints];
	return {
		complete: finalComplete, sourceComplete, ...(tree ? { tree } : {}),
		taints: Object.freeze(taintList), incompleteReasons: [...incompleteReasons],
		...(finalComplete && extra?.validateProof ? { validateProof: extra.validateProof } : {}),
		...(extra?.sealedProof ? { sealedProof: extra.sealedProof } : {}),
	};
}
async function captureDependencies(
	env: DependencyCaptureEnv,
	observations: readonly ExecutionObservation[],
	runs: readonly DynamicDependencyCertificate[] = [],
): Promise<{
	readonly complete: boolean;
	readonly sourceComplete: boolean;
	readonly tree?: EvidenceNode;
	readonly taints: readonly ProvenanceTaint[];
	readonly incompleteReasons: string[];
	readonly validateProof?: () => boolean;
	readonly sealedProof?: SealedSessionProof;
}> {
	if (env.kind === "sandbox" && !env.effects.complete) throw new Error(`workspace effects are incomplete: ${env.effects.reason}`);
	const processReuseCfg = speculativeConfig().processReuse;
	const runInHostView = <T>(body: (hostReads: FilesystemReadView, hostFacts: HostFactCache) => Promise<T>): Promise<T> => {
		if (env.kind === "native") return body(env.hostFacts.options.view, env.hostFacts);
		return withFilesystemReadView(undefined, (hostReads) => {
			syncDomainFacts(env.session.rootWatch);
			return body(hostReads, new HostFactCache({
				view: hostReads, deniedPaths: env.session.deniedPaths,
				volatilePaths: processReuseCfg.volatilePaths, managedPaths: sessionManagedPaths(env.session.mounts),
				backing: env.session.rootWatch.facts,
			}));
		});
	};
	return runInHostView(async (hostReads, hostFacts) => {
	await hostFacts.initRootNode();
	const sandbox = env.kind === "sandbox" ? env : undefined;
	const native = env.kind === "native" ? env : undefined;
	const deniedPaths = sandbox ? sandbox.session.deniedPaths : hostFacts.options.deniedPaths;
	const { dependencies, taints, incompleteReasons, recordIncomplete, add } = createDependencyAccumulator(
		observations,
		native?.trustedRuns?.length ? [...runs, ...native.trustedRuns] : runs,
		sandbox?.continuity.sessionSeal ? (reason) => forwardRootEvidenceReason(sandbox.session, reason) : undefined,
	);
	const hostBacked = sandbox ? new Set<string>() : undefined;
	const addHost = (dependency: DynamicDependency | undefined, reason = "dependency_unavailable") => {
		add(dependency, reason);
		if (dependency && hostBacked) hostBacked.add(dynamicDependencyIdentity(dependency));
	};
	const ephemeralAbsences = sandbox
		? new Set(observations.flatMap((part) => part.ephemeralAbsences ?? []))
		: native!.ephemeralPaths;
	const observed = observations.flatMap((part) => part.paths);
	const hostEntry = hostFacts.entry;
	const hostInput = (target: string) => hostFacts.hostInput(target);
	let complete = observations.every((part) => part.complete);
	const applyRelatime = (
		dep: Extract<DynamicDependency, { kind: "metadata" }>,
		observed: Pick<Extract<DynamicDependency, { kind: "metadata" }>, "fields" | "digest">,
		opts: Parameters<typeof stripRelatimeMetadata>[2],
	): Extract<DynamicDependency, { kind: "metadata" }> | undefined => {
		const stripped = stripRelatimeMetadata(dep, observed, opts);
		if (stripped) taints.add("clock");
		return stripped;
	};
	let cachedPureAtime: ReturnType<ReturnType<typeof executionDomainProof>["pureAtime"]> | undefined;
	const getPureAtime = () => (cachedPureAtime ??= (native ? native.proof.pureAtime() : sandbox!.session.rootWatch.proof.pureAtime(sandbox!.continuity.hostSince)));
	let selfAccess!: Awaited<ReturnType<typeof checkObservedMetadataChanges>>;
	const sb = sandbox ? (() => {
		const { session, beforeView, effects, external, privateExit, resolvedTargets, continuity } = sandbox;
		if (external.proof.kind === "incomplete") recordIncomplete(external.proof.reason);
		if (!complete) taints.add("trace_incomplete");
		const volatilePaths = processReuseCfg.volatilePaths;
		const managedPaths = sessionManagedPaths(session.mounts);
		const captureSince = continuity.hostSince;
		const captureBefore = sharedWalk(async (relative: string) => {
			const structure = await beforeView.entry(relative);
			if (!structure || structure.kind !== "file") return structure;
			const digest = await beforeView.digest(relative);
			if (!digest) throw new Error(`transaction input version is unavailable: ${relative}`);
			return { ...structure, digest };
		});
		const before = (physicalPath: string) => {
			const relative = relativeFilesystemPath(beforeView.root, physicalPath);
			return relative === undefined
				? Promise.reject(new Error(`workspace dependency escapes snapshot: ${physicalPath}`))
				: captureBefore(relative);
		};
		const created = new Set<string>(), parentWrites = new Set<string>();
		for (const part of observations) {
			for (const name of part.written ?? []) {
				const raw = session.workspace.sandboxRoot + "/" + name;
				const target = isNormalizedAbsolutePosix(raw) ? raw : path.resolve(session.workspace.sandboxRoot, name);
				created.add(target);
				parentWrites.add(path.dirname(target));
			}
		}
		const exclusions = (target: string) =>
			path.resolve(target) === path.resolve(session.workspace.sandboxRoot) ? session.workspace.observationExcludes : undefined;
		const workspaceDependency = async (physical: string, logical: string, role: DependencyRole, listed = true, absent = false) => {
			const view = resolveWorkspaceMountView(session, logical, privateExit.excludedAbsentInSandbox);
			if (view.kind === "opaque") return undefined;
			if (view.kind === "excluded_absent") {
				if (!absent) return undefined;
				const dep = await captureAbsenceDependency(view.hostPrefix, slash(view.hostPrefix), false, [], undefined, hostReads);
				if (dep) hostBacked!.add(dynamicDependencyIdentity(dep));
				return dep;
			}
			const entry = await before(physical);
			return snapshotDependency(
				logical,
				entry?.kind === "file" && entry.aliases ? { ...entry, aliases: entry.aliases.map((n) => session.projection.toLogical(n)).sort() } : entry,
				undefined, role, { excludedEntries: exclusions(physical), listed },
			);
		};
		const changed = new Set(effects.effects.map((effect) => effect.logicalPath));
		const addIfInRoot = (set: Set<string>, dir: string) => { if (pathContains(session.sourceRoot, dir)) set.add(dir); };
		const changedParents = new Set<string>();
		for (const target of changed) addIfInRoot(changedParents, path.dirname(target));
		const checkpointWritten = new Set<string>();
		for (const rel of privateExit.checkpointModified) {
			const target = path.resolve(session.sourceRoot, rel);
			checkpointWritten.add(target);
			addIfInRoot(checkpointWritten, path.dirname(target));
		}
		const retainedExternal = new Set(
			external.changes
				.filter((change) => change.after || (change.kind !== "directory" && change.kind !== "symlink" && isDigestFileMutation(change.operation)))
				.map((change) => change.target),
		);
		const vanishedPrivateObject = (target: string) => {
			const index = privateExit.movedPrivatePaths;
			return external.before.get(target)?.kind === "absence" && !retainedExternal.has(target) &&
				Boolean(index && !index.hasAncestorOrSelf(target) && !index.hasAncestorOrSelf(privateLayerLocation(session, target).backingPath));
		};
		const externalParentWrites = new Set(observations.flatMap((part) => part.externalWrittenParents ?? []));
		const externalMutatedEntryDirs = new Set<string>();
		const addExternalMutatedAncestors = (target: string) => {
			const mount = resolveSessionMount(session.mounts, target);
			const stopRoot = mount?.kind === "private" ? mount.mountPath : "/";
			for (let dir = path.dirname(target); dir && dir !== "/"; dir = path.dirname(dir)) {
				if (isWorkspaceMountPath(session.mounts, dir) || externalMutatedEntryDirs.has(dir)) break;
				externalMutatedEntryDirs.add(dir);
				if (dir === stopRoot) break;
			}
		};
		for (const [target, dep] of external.before) if (dep) addExternalMutatedAncestors(target);
		for (const change of external.changes)
			if ((change.kind === "directory" || change.kind === "symlink" || !isDigestFileMutation(change.operation)) && (!change.before || !change.after))
				addExternalMutatedAncestors(change.target);
		for (const target of ephemeralAbsences ?? []) addExternalMutatedAncestors(target);
		for (const dir of externalParentWrites) {
			if (!isWorkspaceMountPath(session.mounts, dir)) externalMutatedEntryDirs.add(dir);
			addExternalMutatedAncestors(dir);
		}
		const accepted = acceptedReplayTaints();
		const acceptsClockAndConfinement = accepted.includes("clock") && accepted.includes("confinement_observation");
		let hasParentNamingWrite = privateExit.hasParentNamingWrite;
		const namedWorkspacePaths = new Set<string>(privateExit.namedWorkspacePaths);
		for (const part of observations) if (collectNamingWrites(part.workspaceWrites, namedWorkspacePaths)) hasParentNamingWrite = true;
		for (const effect of effects.effects) if (effect.change.kind === "symlink") namedWorkspacePaths.add(slash(effect.relativePath));
		const own = new Set(external.before.keys());
		const hasPriorPrivate = !continuity.sessionSeal;
		const isPrivateShadowed = (target: string) => hasPriorPrivate && isPrivateShadowedInSnapshot(session, privateExit, target, true);
		const isProvenNonSymlinkWorkspaceDir = (popped: ObservedWalkFrame): boolean => {
			if (!complete || !popped.physical || hasParentNamingWrite) return false;
			const rel = relativeFilesystemPath(beforeView.root, popped.physical);
			if (!rel) return false;
			for (let cur = slash(rel); cur && cur !== "."; cur = path.posix.dirname(cur)) if (namedWorkspacePaths.has(cur)) return false;
			return created.has(popped.physical) || Boolean(ephemeralAbsences?.has(popped.physical)) || Boolean(ephemeralAbsences?.has(popped.repository));
		};
		const workspaceMetadataBaseline = (entry: WorkspaceStructureEntry | undefined, relative: string) =>
			entry && "observed" in entry && entry.observed
				? (session.workspace.projectMetadata?.(entry.observed) ?? entry.observed)
				: session.workspace.hostBaseline?.stats.get(relative);
		const cachedHostInfo = (target: string, follow: boolean) =>
			!follow || hostFacts.resolvedChainSync(target) ? hostFacts.resolvedEntrySync(target)?.info : undefined;
		const prefetchPureAtime = async (targets: Iterable<{ readonly path: string; readonly follow: boolean }>) => {
			if (captureSince === undefined) return;
			const pure = getPureAtime();
			if (!pure.needsPrefetch) return;
			const missingStats: Array<{ readonly path: string; readonly follow: boolean }> = [];
			const stats: BigIntStats[] = [];
			const seen = new Set<string>();
			for (const item of targets) {
				const key = `${item.follow ? 1 : 0}\0${item.path}`;
				if (seen.has(key)) continue;
				seen.add(key);
				const cached = cachedHostInfo(item.path, item.follow);
				if (cached) stats.push(cached);
				else missingStats.push(item);
			}
			if (missingStats.length)
				for (const info of await mapFilesystem(missingStats, (item) => hostReads.stat(item.path, item.follow).catch(() => undefined)))
					if (info) stats.push(info);
			if (stats.length) pure.prefetch(stats);
		};
		const stripExternalAtime = async (
			dep: Extract<DynamicDependency, { kind: "metadata" }>,
			observedAtimeNs?: bigint,
			observedNonAtimeDigest?: Sha256Digest | (() => Sha256Digest | undefined),
			observedRelatimeArmed?: boolean,
			trustedIntervalSample?: boolean,
		) => {
			if (!(dep.fields ?? FILESYSTEM_OBSERVATION_FIELDS).includes("atimeNs")) return dep;
			const self = selfAccess(dep.path);
			const pure = captureSince !== undefined ? getPureAtime() : undefined;
			if (!self && (!pure || pure.empty)) return dep;
			const cachedInfo = cachedHostInfo(dep.path, dep.followSymlinks);
			if (!self && cachedInfo && !pure!.has(cachedInfo.dev, cachedInfo.ino)) return dep;
			const resolvedObsDigest =
				self && observedRelatimeArmed && observedNonAtimeDigest
					? (typeof observedNonAtimeDigest === "function" ? observedNonAtimeDigest() : observedNonAtimeDigest)
					: undefined;
			const baseline = resolvedObsDigest ? undefined : cachedInfo ?? (await hostReads.stat(dep.path, dep.followSymlinks).catch(() => undefined));
			if (!self && (!baseline || !pure!.has(baseline.dev, baseline.ino))) return dep;
			return applyRelatime(dep, dep, {
				baseline, sampleOrder: "post", allowObserved: self, observedAtimeNs,
				observedNonAtimeDigest: resolvedObsDigest ?? observedNonAtimeDigest,
				observedRelatimeArmed, kernelBaseline: pure && !pure.empty ? baseline : undefined,
				trustedIntervalSample, isPureAtime: pure?.has,
			}) ?? dep;
		};
		const stripWorkspaceAtime = (
			dep: Extract<DynamicDependency, { kind: "metadata" }>,
			entry: WorkspaceStructureEntry | undefined,
			relative: string,
			observedAtimeNs?: bigint,
			observedNonAtimeDigest?: Sha256Digest | (() => Sha256Digest | undefined),
			observedRelatimeArmed?: boolean,
		) =>
			(selfAccess(dep.path)
				? applyRelatime(dep, dep, { baseline: workspaceMetadataBaseline(entry, relative), sampleOrder: "pre", observedAtimeNs, observedNonAtimeDigest, observedRelatimeArmed })
				: undefined) ?? dep;
		const bindParentMetadataPrestate = async (
			meta: Extract<DynamicDependency, { kind: "metadata" }>,
			externalParentWritten: boolean,
		): Promise<DynamicDependency | "private_preimage" | undefined> => {
			if (externalParentWritten) {
				const mount = resolveSessionMount(session.mounts, meta.path);
				const since = session.sealing.privateSince;
				if (!since) return undefined;
				if (hasPriorPrivate) {
					if (mount?.kind === "private" && mount.aliases?.length) return "private_preimage";
					if (isPrivateShadowedInSnapshot(session, privateExit, meta.path, false)) return "private_preimage";
					if (hasPrivateInterferenceInSnapshot(privateExit, meta.path, true)) return "private_preimage";
					try { if (realpathSync.native(meta.path) !== meta.path) return "private_preimage"; }
					catch { return "private_preimage"; }
				}
				const hostDir = await hostInput(meta.path);
				if (!hostDir?.info.isDirectory() || !settledFilesystemStat(hostDir.info, since, meta.path)) return undefined;
				return await stripExternalAtime({ ...meta, digest: filesystemObservationDigest(hostDir.info, meta.fields) });
			}
			const physical = session.projection.toPhysical(meta.path);
			const relative = physical && relativeFilesystemPath(beforeView.root, physical);
			if (!physical || relative === undefined) return undefined;
			const entry = await beforeView.entry(relative);
			if (!entry) return workspaceDependency(physical, meta.path, "input", false);
			const baseline = entry.kind === "file" || (entry.kind === "directory" && entry.observed) ? workspaceMetadataBaseline(entry, relative) : undefined;
			return baseline ? stripWorkspaceAtime({ ...meta, digest: filesystemObservationDigest(baseline, meta.fields) }, entry, relative) : undefined;
		};
		const markClockConfinement = () => { taints.add("clock"); taints.add("confinement_observation"); };
		const atStart = sharedWalk(
			async (dependency: DynamicDependency): Promise<{ readonly dep: DynamicDependency | undefined; readonly host: boolean }> => {
				if (dependency.kind === "free_port") return { dep: dependency, host: false };
				if (dependency.kind !== "lock" && external.before.has(dependency.path)) {
					const initial = external.before.get(dependency.path);
					const host = external.hostBefore.has(dependency.path);
					if (dependency.kind !== "metadata" || vanishedPrivateObject(dependency.path)) return { dep: initial, host };
					if (initial !== undefined && acceptsClockAndConfinement) { markClockConfinement(); return { dep: initial, host }; }
				}
				if (dependency.kind === "metadata" && externalMutatedEntryDirs.has(dependency.path) && !isWorkspaceMountPath(session.mounts, dependency.path) && acceptsClockAndConfinement) {
					const bound = await bindParentMetadataPrestate(dependency, true);
					if (bound && bound !== "private_preimage") { markClockConfinement(); return { dep: bound, host: true }; }
				}
				const physical = session.projection.toPhysical(dependency.path);
				const relative = physical && relativeFilesystemPath(beforeView.root, physical);
				if (!physical || relative === undefined || hasExcludedSegment(relative, session.workspace.observationExcludes))
					return { dep: dependency, host: !isPrivateShadowed(dependency.path) };
				if (dependency.kind === "metadata") {
					const dirty = changed.has(dependency.path) || checkpointWritten?.has(dependency.path) || created.has(physical);
					if (!dirty && !parentWrites.has(physical) && (!(dependency.fields ?? FILESYSTEM_OBSERVATION_FIELDS).includes("atimeNs") || !selfAccess(dependency.path)))
						return { dep: dependency, host: false };
				}
				const entry = await beforeView.entry(relative);
				if (dependency.kind === "metadata" && parentWrites.has(physical) && entry?.kind === "directory" && entry.observed) {
					return {
						dep: { ...dependency, digest: filesystemObservationDigest(session.workspace.projectMetadata?.(entry.observed) ?? entry.observed, dependency.fields) },
						host: false,
					};
				}
				switch (dependency.kind) {
					case "metadata":
						if (changed.has(dependency.path) || checkpointWritten?.has(dependency.path) || (entry && created.has(physical))) {
							if (acceptsClockAndConfinement) { markClockConfinement(); return { dep: await workspaceDependency(physical, dependency.path, "input"), host: false }; }
							return { dep: dependency, host: false };
						}
						if (entry || !created.has(physical)) return { dep: stripWorkspaceAtime(dependency, entry, relative), host: false };
						break;
					case "absence":
						if (!entry) {
							if (dependency.parentEntriesDigest === undefined) return { dep: dependency, host: false };
							const up = relativeFilesystemPath(beforeView.root, path.dirname(physical));
							const parent = up === undefined ? undefined : await beforeView.entry(up);
							if (parent?.kind === "directory" && parent.entriesDigest === dependency.parentEntriesDigest) return { dep: dependency, host: false };
						}
						break;
					case "directory":
						if (entry?.kind === "directory" && entry.metadataDigest === dependency.metadataDigest && (dependency.entriesDigest ?? entry.entriesDigest) === entry.entriesDigest)
							return { dep: dependency, host: false };
						break;
					case "symlink":
						if (entry?.kind === "symlink" && entry.target === dependency.target) return { dep: dependency, host: false };
						break;
					case "lock":
						if (entry?.kind === "file") return { dep: dependency, host: false };
						break;
					default:
						if (!changed.has(dependency.path) && entry?.kind === "file" && entry.metadataDigest === dependency.metadataDigest)
							return { dep: dependency, host: false };
				}
				return {
					dep: await workspaceDependency(physical, dependency.path, dependency.kind === "file" ? dependency.role : "input", dependency.kind === "directory" && !!dependency.entriesDigest),
					host: false,
				};
			},
			(dep) => {
				const id = dynamicDependencyIdentity(dep);
				switch (dep.kind) {
					case "file": return `${id}\0${dep.contentDigest}\0${dep.metadataDigest ?? ""}\0${dep.aliases?.join("\x01") ?? ""}`;
					case "directory": return `${id}\0${dep.metadataDigest ?? ""}\0${dep.entriesDigest ?? ""}\0${dep.excludedEntries?.join("\x01") ?? ""}`;
					case "absence": return `${id}\0${dep.parentEntriesDigest ?? ""}\0${dep.ephemeral ? 1 : 0}`;
					case "symlink": return `${id}\0${dep.target}`;
					case "metadata": return `${id}\0${dep.digest}`;
					case "lock": return `${id}\0${dep.exclusive ? 1 : 0}`;
					case "free_port": return id;
				}
			},
		);
		return {
			session, beforeView, effects, external, privateExit, resolvedTargets, continuity, volatilePaths, managedPaths, captureSince,
			before, created, parentWrites, workspaceDependency, changed, changedParents, checkpointWritten, vanishedPrivateObject,
			externalParentWrites, externalMutatedEntryDirs, acceptsClockAndConfinement, own, hasPriorPrivate, isPrivateShadowed,
			isProvenNonSymlinkWorkspaceDir, prefetchPureAtime, stripExternalAtime, stripWorkspaceAtime, bindParentMetadataPrestate, markClockConfinement, atStart,
		};
	})() : undefined;
	selfAccess = await checkObservedMetadataChanges(
		observations,
		taints,
		recordIncomplete,
		sb ? {
			projection: sb.session.projection,
			allowRelatimeTarget: async (resolvedTarget) => !pathContains(sb.session.sourceRoot, resolvedTarget) && (await hostInput(resolvedTarget)) !== undefined,
			allowCopiedUpTarget: (resolvedTarget) =>
				sb.acceptsClockAndConfinement && sb.externalMutatedEntryDirs.has(resolvedTarget) && !isWorkspaceMountPath(sb.session.mounts, resolvedTarget),
			allowVanishedTarget: sb.vanishedPrivateObject,
		} : undefined,
	);
	const walk = createObservedPathWalker({
		memoizeNormalized: true,
		shortCircuitMissing: !sb,
		probeUnvisitedLeaf: !sb,
		onMissingPath: !sb ? (missingPath) => (containsAnyFilesystemPath(deniedPaths, missingPath) ? missingPath : undefined) : undefined,
		onAscendDirectory: (popped) =>
			popped.physical && sb
				? sb.workspaceDependency(popped.physical, popped.repository, "input", false, false).then((dep) =>
						dep?.kind === "directory" ? { dep, host: false } : undefined,
					)
				: popped.info
					? { dep: { kind: "directory", path: popped.path, metadataDigest: filesystemMetadataDigest(popped.info) }, host: true }
					: undefined,
		onAscendMissing: sb ? async (popped, absent) => {
			const selfCreatedDir = sb.isProvenNonSymlinkWorkspaceDir(popped);
			if (!absent && !selfCreatedDir) return undefined;
			const dep = popped.physical
				? await sb.workspaceDependency(popped.physical, popped.repository, "input", false, true)
				: await captureDirectoryDependency(popped.path, popped.path, false, [], false, undefined, hostReads).catch((error) =>
						missing(error)
							? hasPrivateBackingInSnapshot(sb.session, sb.privateExit, popped.path) ? undefined : ({ kind: "absence", path: popped.path } as const)
							: undefined,
					);
			if (dep?.kind !== "directory" && (dep?.kind !== "absence" || (!selfCreatedDir && (sb.created.has(popped.physical ?? popped.path) || sb.own.has(popped.path)))))
				return undefined;
			return { dep, host: !popped.physical };
		} : undefined,
		probeSegment: !sb ? (next) => hostFacts.probeSegment(next) : (rawNext, { ancestor, hasPending }): ObservedWalkProbe | Promise<ObservedWalkProbe> => {
			let next = rawNext;
			const repository = sb.session.projection.isWorkspacePhysical(next) ? sb.session.projection.toLogical(next) : next;
			const mountView = pathContains(sb.session.sourceRoot, repository)
				? resolveWorkspaceMountView(sb.session, repository, sb.privateExit.excludedAbsentInSandbox)
				: undefined;
			if (mountView?.kind === "opaque") return { kind: "opaque" };
			if (mountView?.kind === "host" || mountView?.kind === "excluded_absent") next = repository;
			const physical = mountView?.kind === "workspace" ? mountView.path : undefined;
			if (!physical) return hostFacts.probeSegment(next, { repository, ancestor: ancestor || hasPending });
			return sb.beforeView.entry(relativeFilesystemPath(sb.beforeView.root, physical)!).then((entry): ObservedWalkProbe =>
				entry?.kind === "symlink" ? { kind: "symlink", path: next, physical, repository, target: entry.target!, logicalLink: repository, hostComplete: true }
				: entry?.kind === "directory" ? { kind: "directory", path: next, physical, repository, hostComplete: true }
				: entry?.kind === "file" ? { kind: "file", path: next, physical, repository }
				: { kind: "missing", path: next, physical, repository },
			);
		},
	});
	await walkObservedLocks(observations, {
		walk, deniedPaths, signal: native?.signal, taints, recordIncomplete,
		onLink: (link) => (link.host ? addHost(link.dep) : add(link.dep)),
		onTarget: async (walked, lock) => {
			if (!sb) {
				const target = walked.path || path.resolve(lock.path);
				if (walked.leafMissing || !walked.leafInfo?.isFile()) recordIncomplete(`lock_target_changed:${target}`);
				else add({ kind: "lock", path: target, exclusive: lock.exclusive });
				return;
			}
			const repository = sb.session.projection.isWorkspacePhysical(walked.path) ? sb.session.projection.toLogical(walked.path) : walked.path;
			const mountView = resolveWorkspaceMountView(sb.session, repository, sb.privateExit.excludedAbsentInSandbox);
			if (mountView.kind === "opaque") { add(undefined, `pathname_walk:${lock.path}`); return; }
			if (mountView.kind === "workspace") { if (await sb.before(mountView.path)) add({ kind: "lock", path: repository, exclusive: lock.exclusive }); return; }
			const target = slash(repository);
			const dep: DynamicDependency = { kind: "lock", path: target, exclusive: lock.exclusive };
			if (sb.own.has(target)) {
				const pre = sb.external.before.get(target);
				if (pre === undefined) add(undefined, `mutable:lock:${target}`);
				else if (pre.kind !== "absence") (sb.external.hostBefore.has(target) ? addHost : add)(dep);
				return;
			}
			if (sb.isPrivateShadowed(target)) { add(undefined, `mutable:lock:${target}`); return; }
			try {
				const host = await hostEntry(target).catch(ignoreMissingOrDenied);
				if (host === "denied") { taints.add("escaped_sandbox"); recordIncomplete(`denied:${target}`); }
				else if (host) addHost(dep);
			} catch (error) { taints.add("trace_incomplete"); add(undefined, `capture:lock:${target}:${errorMessage(error)}`); }
		},
	});
	const pending = [...observed];
	if (sb?.resolvedTargets?.size) {
		const rawRelOf = workspaceOperand([sb.session.workspace.sandboxRoot, sb.session.sourceRoot]);
		const toLogical = (rel: string) => (rel ? path.posix.join(sb.session.sourceRoot, rel) : sb.session.sourceRoot);
		const seenLookups = new Set<string>(), matchedRaw = new Set<string>();
		for (const item of observed) {
			const follow = item.role === "metadata" ? item.followSymlinks : item.followSymlinks !== false;
			const rawRel = rawRelOf(item.path);
			const key = rawRel !== undefined ? `${follow ? 1 : 0}\0${rawRel}` : undefined;
			const resolved = key !== undefined ? sb.resolvedTargets.get(key) : undefined;
			if (!resolved) continue;
			matchedRaw.add(key!);
			pending.push({ ...item, path: toLogical(resolved.target), followSymlinks: false as const });
		}
		for (const [key, resolved] of sb.resolvedTargets) {
			for (const lookup of resolved.baselineLookups) {
				if (seenLookups.has(lookup)) continue;
				seenLookups.add(lookup);
				pending.push({ path: toLogical(lookup), role: "input" as const, followSymlinks: false as const });
			}
			if (!matchedRaw.has(key)) pending.push({ path: toLogical(resolved.target), role: "input" as const, followSymlinks: false as const });
		}
	}
	const afterWriteMetadataTargets = sb ? new Map<string, Extract<DynamicDependency, { kind: "metadata" }>>() : undefined;
	const pendingExternalAtime: Array<{
		readonly dep: Extract<DynamicDependency, { kind: "metadata" }>; readonly host: boolean;
		readonly atimeNs?: bigint; readonly nonAtimeDigest?: Sha256Digest | (() => Sha256Digest | undefined); readonly relatimeArmed?: boolean;
	}> = [];
	await runObservedPathWave(pending, {
		signal: native?.signal, deniedPaths, contentAddressedView: hostReads,
		includeStableDevices: (item) => !sb || item.role !== "metadata",
		taints, recordIncomplete, addDep: (dep, host) => (host ? addHost(dep) : add(dep)),
		precheck: !sb ? (item) => {
			const raw = path.resolve(item.path);
			if (containsAnyFilesystemPath(deniedPaths, raw)) return { status: "denied", target: raw };
			const special = classifyObservedSpecialPath(raw, processReuseCfg);
			return special ? { status: "special", taint: special } : undefined;
		} : undefined,
		walkItem: async (item) => {
			const absent = item.role !== "metadata" && item.lookupFailure === "ENOENT";
			const follow = item.role === "metadata" ? item.followSymlinks : item.followSymlinks !== false;
			const parents = Boolean(sb) && item.path.split("/").includes("..");
			const walked: ObservedWalkResult | undefined =
				sb && item.role === "metadata" && !parents
					? { path: path.posix.normalize(item.path), links: [], stack: [], hops: 0, hostComplete: true }
					: await walk([item.path, follow, absent]);
			if (!sb) {
				if (!walked) return { failedReason: `pathname_walk:${item.path}` };
				if (walked.enotdir || (walked.blocked && (item.role === "metadata" || item.lookupFailure !== "ENOTDIR" || !walked.leafInfo)))
					return { failedReason: `path_blocked:${item.path}` };
				return { walked };
			}
			const normalized = !walked?.blocked && parents ? await walk([path.posix.normalize(item.path), follow]) : walked;
			return !walked || (walked.blocked && (item.role === "metadata" || item.lookupFailure !== "ENOTDIR")) || (normalized?.blocked && !walked.blocked) || walked.path !== normalized?.path
				? {}
				: { walked };
		},
		resolveTarget: (item, walked) => {
			if (!sb) {
				const resolved = walked.path || path.resolve(item.path);
				return { observedPath: resolved, physical: resolved, isWorkspace: false, caRole: walked.blocked ? "input" : item.role };
			}
			const observedPath = item.role === "metadata" ? path.resolve(item.path) : walked.path;
			const physical = isWorkspaceMountPath(sb.session.mounts, observedPath)
				? (sb.session.projection.toPhysical(observedPath) ?? observedPath)
				: observedPath;
			return { observedPath, physical, isWorkspace: sb.session.projection.isWorkspacePhysical(physical) };
		},
		shouldSkip: sb ? (item, physical) => sb.own.has(physical) && item.role !== "metadata" : undefined,
		capture: async (item, walked, physical, isWorkspace) => {
			if (item.role === "metadata") {
				if (!sb) {
					if (walked.leafMissing || !walked.leafInfo) return { status: "error", reason: `metadata_changed:${item.path}` };
					const metaPath = (item.path.length > 1 && item.path.endsWith("/")) || item.path.split("/").includes("..") ? physical : item.path;
					const dep: Extract<DynamicDependency, { kind: "metadata" }> = {
						kind: "metadata", path: metaPath, followSymlinks: item.followSymlinks,
						digest: filesystemObservationDigest(walked.leafInfo, item.fields), ...(item.fields ? { fields: item.fields } : {}),
					};
					const exact = dep.digest === item.digest;
					const { sourceRoot } = hostFacts.options;
					const stripped = applyRelatime(dep, item, {
						baseline: walked.leafInfo, sampleOrder: "post", allowObserved: !exact && item.atimeNs !== undefined,
						observedAtimeNs: item.atimeNs, observedNonAtimeDigest: () => item.nonAtimeDigest,
						kernelBaseline: selfAccess(metaPath) || (sourceRoot !== undefined && !pathContains(sourceRoot, metaPath)) ? walked.leafInfo : undefined,
						isPureAtime: (dev, ino) => getPureAtime().has(dev, ino),
					});
					if (!exact && !stripped) return { status: "error", reason: `metadata_changed:${item.path}` };
					const selected = stripped ?? dep;
					hostFacts.recordDirectProof(walked, selected);
					return { status: "apply", run: () => add(selected) };
				}
				const dependency: Extract<DynamicDependency, { kind: "metadata" }> = {
					kind: "metadata",
					path: sb.session.projection.isWorkspacePhysical(physical) ? sb.session.projection.toLogical(physical) : slash(physical),
					followSymlinks: item.followSymlinks, digest: item.digest, ...(item.fields ? { fields: item.fields } : {}),
				};
				const getNonAtimeDigest = () => item.nonAtimeDigest;
				const started = await sb.atStart(dependency);
				let input = started.dep, deferExternalAtime = false;
				if (input?.kind === "metadata" && input.digest === dependency.digest) {
					const depPhysical = sb.session.projection.toPhysical(input.path);
					const rel = depPhysical && relativeFilesystemPath(sb.beforeView.root, depPhysical);
					if (depPhysical && rel !== undefined && !hasExcludedSegment(rel, sb.session.workspace.observationExcludes)) {
						if (item.atimeNs !== undefined && selfAccess(input.path))
							input = sb.stripWorkspaceAtime(input, item.relatimeArmed ? undefined : await sb.beforeView.entry(rel), rel, item.atimeNs, getNonAtimeDigest, item.relatimeArmed);
					} else if (!item.afterWrite && (input.fields ?? FILESYSTEM_OBSERVATION_FIELDS).includes("atimeNs")) {
						deferExternalAtime = true;
					}
				}
				return {
					status: "apply",
					run: () => {
						const identity = dynamicDependencyIdentity(dependency);
						if (deferExternalAtime && input?.kind === "metadata")
							pendingExternalAtime.push({ dep: input, host: started.host, atimeNs: item.atimeNs, nonAtimeDigest: getNonAtimeDigest, relatimeArmed: item.relatimeArmed });
						else if (item.afterWrite && input?.kind === "metadata") {
							if (!dependencies.has(identity)) { dependencies.set(identity, undefined); afterWriteMetadataTargets!.set(identity, dependency); }
						} else (started.host ? addHost : add)(input);
					},
				};
			}
			const executable = item.role === "executable" && !walked.blocked ? physical : undefined;
			if (sb && isWorkspace) {
				const wsDep = await sb.workspaceDependency(physical, sb.session.projection.toLogical(physical), item.role, !!item.listed, item.lookupFailure === "ENOENT");
				return { status: "apply", executable, run: () => add(wsDep) };
			}
			if (!sb && walked.blocked) {
				if (!walked.leafInfo?.isFile()) return { status: "error", reason: `special_input:${physical}` };
				const dep = hostFacts.resolvedLeafSync(physical, walked.leafInfo, "input", false, processReuseCfg.maxCaptureBytes)
					?? await hostFacts.captureFile(physical, walked.leafInfo, "input", { maxFileBytes: processReuseCfg.maxCaptureBytes });
				return dep ? { status: "apply", run: () => add(dep) } : { status: "error", reason: `file_changed:${physical}` };
			}
			if (walked.leafSymlink) {
				return {
					status: "apply", executable: sb ? executable : undefined,
					run: () => { if (walked.hostComplete) (walked.leafSymlinkHost ? addHost : add)(walked.leafSymlink!); else add(undefined, `mutable:link:${physical}`); },
				};
			}
			const listed = !!item.listed;
			const resolveHostLeaf = (logical: string, info: BigIntStats, maxFileBytes?: number, fallbackHostObject?: boolean) =>
				hostFacts.resolvedLeafSync(logical, info, item.role, listed, maxFileBytes)
				?? hostFacts.captureLeaf(logical, info, item.role, listed, { maxFileBytes, fallbackHostObject });
			const recordAbsence = (target: string, ephemeral: boolean): DynamicDependency => {
				const dep: DynamicDependency = { kind: "absence", path: target, ...(ephemeral ? { ephemeral: true } : {}) };
				hostFacts.recordDirectProof(walked, dep);
				return dep;
			};
			if (!sb) {
				if (walked.leafMissing || !walked.leafInfo) {
					const target = walked.missingPath ?? item.path;
					const dep = recordAbsence(target, target === item.path && Boolean(ephemeralAbsences?.has(target)));
					return { status: "apply", run: () => add(dep) };
				}
				const info = walked.leafInfo;
				if (!info.isDirectory() && !info.isFile()) return { status: "error", reason: `special_input:${item.path}` };
				const dep = await resolveHostLeaf(physical, info, processReuseCfg.maxCaptureBytes);
				if (!dep) return { status: "error", reason: `${info.isDirectory() ? "directory_unavailable" : "file_changed"}:${physical}` };
				hostFacts.recordDirectProof(walked, dep);
				return { status: "apply", run: () => add(dep), executable: info.isFile() && item.role === "executable" ? physical : undefined };
			}
			if (!listed && isVolatileObservedPath(physical, sb.volatilePaths, sb.managedPaths)) {
				try { if (!lstatSync(physical, { bigint: true }).isFile()) return { status: "skip" }; } catch { return { status: "skip" }; }
			}
			const privateShadow = sb.hasPriorPrivate
				? (!sb.privateExit.allUppersEmpty || sb.privateExit.hasForeignExternal) &&
					(isPrivateShadowedInSnapshot(sb.session, sb.privateExit, physical, listed) || sb.privateExit.hasForeignExternal) &&
					hasPrivateInterferenceInSnapshot(sb.privateExit, physical)
				: hasPrivateBackingInSnapshot(sb.session, sb.privateExit, physical, true);
			if (privateShadow)
				return { status: "apply", executable, run: () => { taints.add("mutable_input"); add(undefined, `mutable:private_preimage:${physical}`); } };
			const absent = item.lookupFailure === "ENOENT", safe = walked.hostComplete;
			const ephemeral = !listed && absent && physical === item.path && Boolean(ephemeralAbsences?.has(physical));
			const logicalPhysical = slash(physical);
			if (absent && !listed && safe && !walked.blocked && !walked.enotdir && !walked.denied && !walked.leafInfo &&
				(walked.leafMissing || walked.stack.some((frame) => frame.kind === "missing"))) {
				const dep = recordAbsence(logicalPhysical, ephemeral);
				return { status: "apply", executable, run: () => addHost(dep) };
			}
			const qualifiedInfo = !absent && safe
				? (hostFacts.resolvedChainSync(physical)?.entry.info ??
					(walked.leafInfo && walked.path === physical && walked.stack.every((frame) => !frame.physical) &&
						!isVolatileObservedPath(physical, sb.volatilePaths, sb.managedPaths, false) &&
						isQualifiedHostInputStat(walked.leafInfo, hostFacts.selfUid)
						? walked.leafInfo : undefined))
				: undefined;
			try {
				let dep: DynamicDependency | undefined;
				if (qualifiedInfo) {
					dep = await resolveHostLeaf(logicalPhysical, qualifiedInfo, undefined, true);
					if (dep) hostFacts.recordDirectProof(walked, dep);
				} else if (absent) {
					dep = await captureHostObjectDependency(physical, logicalPhysical, item.role, listed, undefined, hostReads);
					if (dep?.kind === "absence") dep = dep.parentEntriesDigest === undefined ? recordAbsence(dep.path, ephemeral) : (hostFacts.recordDirectProof(walked, dep), dep);
				} else if (safe) {
					const qualified = await hostFacts.walkQualifiedChain(physical);
					if (qualified) dep = await resolveHostLeaf(logicalPhysical, qualified.entry.info, undefined, true);
				}
				return {
					status: "apply", executable,
					run: () => {
						if (dep) addHost(dep);
						else { taints.add("mutable_input"); add(undefined, `mutable:${sb.isPrivateShadowed(physical) ? "private_preimage" : "external_input"}:${physical}`); }
					},
				};
			} catch (error) {
				return { status: "apply", executable, run: () => { taints.add("trace_incomplete"); add(undefined, `capture:${physical}:${errorMessage(error)}`); } };
			}
		},
	});
	if (native) {
		const { signal, proof, validationCache, trustedRuns } = native;
		let mergedTree = createEvidenceTree([...dependencies.values()].flatMap((value) => value ?? []));
		for (const run of trustedRuns ?? []) mergedTree = mergeEvidenceInto(mergedTree, run.tree, "dependency_changed_during_execution:tree", recordIncomplete);
		let extraTree: EvidenceNode | undefined;
		for (const run of runs) {
			if (!run.tree) continue;
			mergedTree = mergeEvidenceInto(mergedTree, run.tree, "dependency_changed_during_execution:tree", recordIncomplete);
			extraTree = mergeEvidenceInto(extraTree, run.tree, "dependency_changed_during_execution:replayed_tree", recordIncomplete);
		}
		if (!incompleteReasons.size && extraTree) {
			const recheck = await validateDynamicDependencyCertificate(
				{ complete: true, tree: extraTree, taints: [] },
				{ signal, readView: hostReads, failFast: true, ...(validationCache && !proof.reason ? sharedCacheValidation(validationCache, proof) : {}) },
			);
			if (recheck.status !== "valid") recordIncomplete("replayed_dependency_stale");
		}
		const nativeComplete = complete && runs.every((r) => r.complete) && (!trustedRuns || trustedRuns.every((r) => r.complete)) && incompleteReasons.size === 0;
		const validateProof = nativeComplete
			? proof.seal(iterateEvidenceLeaves(mergedTree), (target) => target, ephemeralAbsences, hostFacts.capturedProofs, false, { trustCapturedChains: true })
			: undefined;
		if (validateProof && !validateProof()) recordIncomplete("host_discontinuity");
		return finalizeCapturedDependencies(mergedTree, taints, incompleteReasons, nativeComplete, nativeComplete && incompleteReasons.size === 0, { sortTaints: true, validateProof });
	}
	const { session, beforeView, effects, external, privateExit, continuity, captureSince, created, parentWrites, workspaceDependency, changed, changedParents, checkpointWritten, externalParentWrites, externalMutatedEntryDirs, acceptsClockAndConfinement, isPrivateShadowed, prefetchPureAtime, stripExternalAtime, bindParentMetadataPrestate, markClockConfinement, atStart } = sb!;
	const effectDeps = await mapFilesystem(effects.effects, async (effect) => {
		const physical = session.projection.toPhysical(effect.logicalPath);
		return physical
			? { logicalPath: effect.logicalPath, dep: await workspaceDependency(physical, effect.logicalPath, "input") }
			: { logicalPath: effect.logicalPath, unmapped: true as const };
	});
	for (const item of effectDeps) "unmapped" in item ? add(undefined, `effect_unmapped:${item.logicalPath}`) : add(item.dep);
	for (const [target, dependency] of external.before) (external.hostBefore.has(target) ? addHost : add)(dependency, `external_write:${target}`);
	const { privateComplete, privateShadowedPaths } = privateExit;
	const privateShadowedIndex = privateShadowedPaths.length ? filesystemPathIndex(privateShadowedPaths) : undefined;
	const dirToLogical = (dir: string) => (dir ? `/${dir}` : "/");
	// Refresh pureAtime after all host file and directory reads so self-triggered relatime advances are covered.
	cachedPureAtime = undefined;
	const pureAtimeForInherit = runs.length && captureSince !== undefined ? getPureAtime() : undefined;
	const noPureAtimeChanges = !pureAtimeForInherit || pureAtimeForInherit.empty;
	const canInheritWorkspace = continuity.sessionSeal === true && session.sealing.executions === 1 && checkpointWritten.size === 0;
	let touchedWorkspaceIndex: FilesystemPathIndex | undefined;
	if (canInheritWorkspace) {
		const touched: string[] = [];
		const markTouched = (logical: string) => { if (pathContains(session.sourceRoot, logical)) touched.push(logical); };
		for (const target of [...changed, ...changedParents]) markTouched(target);
		for (const target of [...created, ...parentWrites]) markTouched(session.projection.toLogical(target));
		for (const writer of session.task.ownWriters) {
			for (const name of writer.written ?? []) markTouched(path.resolve(session.sourceRoot, name));
			for (const record of writer.workspaceWrites ?? [])
				for (const operand of record.operands) {
					markTouched(path.resolve(session.sourceRoot, operand.path));
					if (operand.resolvedPath) markTouched(path.resolve(session.sourceRoot, operand.resolvedPath));
				}
		}
		if (touched.length) touchedWorkspaceIndex = filesystemPathIndex(touched);
	}
	const isUntouchedWorkspacePath = (logical: string) => !touchedWorkspaceIndex?.overlaps(logical);
	const sourceRootDir = pathToTreeDir(session.sourceRoot), sandboxRootDir = pathToTreeDir(session.workspace.sandboxRoot);
	const externalBlockedPaths = [...external.before.keys(), ...externalMutatedEntryDirs].flatMap((p) => [p, path.dirname(p)]);
	const externalBlockedIndex = externalBlockedPaths.length ? filesystemPathIndex(externalBlockedPaths) : undefined;
	const excludedSegments = session.workspace.observationExcludes;
	const dirHasExcluded = (dir: string) =>
		Boolean(excludedSegments.length && dirContains(sourceRootDir, dir) && dir.length > sourceRootDir.length && hasExcludedSegment(dir.slice(sourceRootDir.length + 1), excludedSegments));
	const toRebase = new Set<DynamicDependency>();
	let inheritedHostTree: EvidenceNode | undefined, inheritedWorkspaceTree: EvidenceNode | undefined;
	const mergeInto = (current: EvidenceNode | undefined, incoming: EvidenceNode | undefined, reason: string) =>
		mergeEvidenceInto(current, incoming, reason, recordIncomplete);
	const canKeepWholeHostSubtree = (node: EvidenceNode) =>
		(node.flags & EvidenceFlags.HAS_FREE_PORT) === 0 &&
		((node.flags & EvidenceFlags.HAS_ATIME_META) === 0 || (noPureAtimeChanges && !selfAccess.overlaps(dirToLogical(node.dir)))) &&
		!dirOverlaps(node.dir, sourceRootDir) && !dirOverlaps(node.dir, sandboxRootDir) &&
		!externalBlockedIndex?.overlaps(dirToLogical(node.dir)) &&
		privateComplete && !privateShadowedIndex?.overlaps(dirToLogical(node.dir));
	const canKeepWholeWorkspaceSubtree = (node: EvidenceNode) =>
		canInheritWorkspace &&
		(node.flags & (EvidenceFlags.HAS_FREE_PORT | EvidenceFlags.HAS_ATIME_META | EvidenceFlags.HAS_ALIASES | EvidenceFlags.HAS_UNSETTLED_META)) === 0 &&
		dirContains(sourceRootDir, node.dir) && !externalBlockedIndex?.overlaps(dirToLogical(node.dir)) &&
		!touchedWorkspaceIndex?.overlaps(dirToLogical(node.dir)) && !dirHasExcluded(node.dir);
	const hasSelfAtime = (dep: DynamicDependency) =>
		dep.kind === "metadata" && (!dep.fields || dep.fields.includes("atimeNs")) && selfAccess(dep.path);
	const hasHostAtime = (dep: DynamicDependency) => {
		if (dep.kind !== "metadata" || (dep.fields && !dep.fields.includes("atimeNs"))) return false;
		if (selfAccess(dep.path)) return true;
		if (noPureAtimeChanges) return false;
		if (pureAtimeForInherit!.needsPrefetch) return true;
		let info = !dep.followSymlinks || hostFacts.resolvedChainSync(dep.path) ? hostFacts.resolvedEntrySync(dep.path)?.info : undefined;
		if (!info) {
			try { info = dep.followSymlinks ? statSync(dep.path, { bigint: true, throwIfNoEntry: false }) : lstatSync(dep.path, { bigint: true, throwIfNoEntry: false }); }
			catch { return true; }
		}
		return !info || pureAtimeForInherit!.has(info.dev, info.ino);
	};
	const isHostLeaf = (dep: DynamicDependency) =>
		dep.kind !== "free_port" && !hasHostAtime(dep) &&
		!external.before.has(dep.path) && !externalMutatedEntryDirs.has(dep.path) &&
		!pathContains(session.sourceRoot, dep.path) && !pathContains(session.workspace.sandboxRoot, dep.path) &&
		!isPrivateShadowed(dep.path);
	const isWsLeaf = (dep: DynamicDependency) => {
		if (
			!canInheritWorkspace || dep.kind === "free_port" || hasSelfAtime(dep) ||
			external.before.has(dep.path) || !pathContains(session.sourceRoot, dep.path) ||
			!isUntouchedWorkspacePath(dep.path) ||
			(dep.kind === "file" && (dep.metadataDigest === undefined || dep.aliases?.some((alias) => !isUntouchedWorkspacePath(alias)))) ||
			(dep.kind === "directory" && dep.metadataDigest === undefined)
		)
			return false;
		const physical = session.projection.toPhysical(dep.path);
		const rel = physical && relativeFilesystemPath(beforeView.root, physical);
		return Boolean(physical && rel !== undefined && !hasExcludedSegment(rel, excludedSegments));
	};
	const seenChildTrees = new Set<Sha256Digest>();
	for (const run of runs) {
		const root = run.tree;
		if (!root || seenChildTrees.has(root.id)) continue;
		seenChildTrees.add(root.id);
		const part = partitionEvidenceTree(root, {
			classifySubtree: (node) =>
				canKeepWholeHostSubtree(node) ? "left" : canKeepWholeWorkspaceSubtree(node) ? "right" : undefined,
			classifyLeaf: (dep) => (isHostLeaf(dep) ? "left" : isWsLeaf(dep) ? "right" : "rest"),
			onRest: (dep) => toRebase.add(dep),
		});
		inheritedHostTree = mergeInto(inheritedHostTree, part.left, "dependency_changed_during_execution:inherited_host");
		inheritedWorkspaceTree = mergeInto(inheritedWorkspaceTree, part.right, "dependency_changed_during_execution:inherited_ws");
	}
	await prefetchPureAtime([
		...pendingExternalAtime.map((item) => ({ path: item.dep.path, follow: item.dep.followSymlinks })),
		...[...toRebase]
			.filter(
				(dep): dep is Extract<DynamicDependency, { kind: "metadata" }> =>
					dep.kind === "metadata" &&
					(!dep.fields || dep.fields.includes("atimeNs")) &&
					!pathContains(session.sourceRoot, dep.path) &&
					!pathContains(session.workspace.sandboxRoot, dep.path),
			)
			.map((dep) => ({ path: dep.path, follow: dep.followSymlinks })),
	]);
	if (pendingExternalAtime.length) {
		const strippedPending = await mapFilesystem(pendingExternalAtime, async (item) => ({
			host: item.host,
			dep: await stripExternalAtime(item.dep, item.atimeNs, item.nonAtimeDigest, item.relatimeArmed),
		}));
		for (const item of strippedPending) (item.host ? addHost : add)(item.dep);
	}
	const rebased = (
		await mapFilesystem([...toRebase], async (dep) => {
			const entry = await atStart(dep);
			if (entry.host && entry.dep?.kind === "metadata") {
				const stripped = await stripExternalAtime(entry.dep, undefined, undefined, undefined, true);
				if (stripped !== entry.dep) return { ...entry, dep: stripped };
			}
			return entry;
		})
	).flatMap((entry) => (entry.dep ? [entry as { readonly dep: DynamicDependency; readonly host: boolean }] : (add(undefined, "start_state_unavailable"), [])));
	const rebasedIdentities = new Set(rebased.map((entry) => dynamicDependencyIdentity(entry.dep)));
	for (const [identity, meta] of afterWriteMetadataTargets!) {
		if (
			dependencies.get(identity) || rebasedIdentities.has(identity) ||
			evidenceTreeHasIdentity(inheritedHostTree, meta.path, identity) ||
			evidenceTreeHasIdentity(inheritedWorkspaceTree, meta.path, identity)
		)
			continue;
		const target = meta.path;
		const targetPhysical = session.projection.toPhysical(target);
		const selfWritten = Boolean(targetPhysical && (created.has(targetPhysical) || parentWrites.has(targetPhysical)));
		const externalParentWritten = !isWorkspaceMountPath(session.mounts, target) && (externalParentWrites.has(target) || externalMutatedEntryDirs.has(target));
		if (!acceptsClockAndConfinement || !(changed.has(target) || changedParents.has(target) || selfWritten || externalParentWritten || external.before.get(target) !== undefined)) {
			add(undefined, `metadata_after_write:${identity}`);
			continue;
		}
		const bindWorkspace = !changed.has(target) && (changedParents.has(target) || selfWritten);
		const bindExternal = !bindWorkspace && externalParentWritten && external.before.get(target) === undefined;
		if (!bindWorkspace && !bindExternal) {
			// Self-written outputs have their prestate bound by effects/external.before;
			// stat() after write only observes clock timestamps and sandbox device/inode identity.
			markClockConfinement();
			continue;
		}
		const bound = await bindParentMetadataPrestate(meta, bindExternal);
		if (bound && bound !== "private_preimage") { (bindExternal ? addHost : add)(bound); markClockConfinement(); }
		else add(undefined, bindExternal ? `mutable:${bound === "private_preimage" ? "private_preimage" : "external_parent"}:${target}` : `metadata_after_write:${identity}`);
	}
	let sourceComplete = complete && incompleteReasons.size === 0;
	complete &&= runs.every((run) => run.complete);
	for (const entry of rebased) {
		if (entry.host) addHost(entry.dep);
		else add(entry.dep);
	}
	const localAllDeps: DynamicDependency[] = [];
	const localHostDeps: DynamicDependency[] = [];
	const localWorkspaceDeps: DynamicDependency[] = [];
	for (const [id, dep] of dependencies) {
		if (!dep) continue;
		localAllDeps.push(dep);
		if (hostBacked!.has(id)) localHostDeps.push(dep);
		else localWorkspaceDeps.push(dep);
	}
	let finalTree = createEvidenceTree(localAllDeps);
	finalTree = mergeInto(finalTree, inheritedHostTree, "dependency_changed_during_execution:host");
	finalTree = mergeInto(finalTree, inheritedWorkspaceTree, "dependency_changed_during_execution:workspace");
	const sealedHostTree = mergeInto(createEvidenceTree(localHostDeps), inheritedHostTree, "dependency_changed_during_execution:host_proof");
	const sealedSegments: SealedProofSegment[] = [];
	let hostSealed = false;
	if (sealedHostTree) {
		const hostProofView = session.rootWatch.proof.at(captureSince);
		const hostValidate = hostProofView.seal(iterateEvidenceLeaves(sealedHostTree), (target) => target, undefined, hostFacts.capturedProofs, false, {
			trustCapturedChains: true,
			statLookup: (target) => hostFacts.resolvedEntrySync(target)?.info ?? lstatSync(target, { bigint: true, throwIfNoEntry: false }),
		});
		if (!hostValidate()) {
			taints.add("mutable_input");
			add(undefined, `mutable:host_discontinuity:${hostProofView.reason || "observer_discontinuity"}`);
			sourceComplete = false;
		} else if (continuity.sessionSeal) {
			sealedSegments.push({ proof: hostProofView, validate: hostValidate, tree: sealedHostTree });
			hostSealed = true;
		}
	}
	let wsSealed = false;
	let residualWsTree: EvidenceNode | undefined;
	const { hostBaseline } = session.workspace;
	if (
		continuity.sessionSeal === true &&
		session.sealing.executions === 1 &&
		sourceComplete &&
		hostBaseline &&
		(localWorkspaceDeps.length > 0 || inheritedWorkspaceTree)
	) {
		const liveOriginal = hostBaseline.stats;
		const expectedRoot = liveOriginal.get("");
		const resolvedRoot = path.resolve(session.sourceRoot);
		const liveStats = new Map<string, BigIntStats | null>();
		const readLiveStat = (rel: string, absPath: string): BigIntStats | undefined => {
			if (liveStats.has(rel)) return liveStats.get(rel) ?? undefined;
			const st = lstatSync(absPath, { bigint: true, throwIfNoEntry: false });
			liveStats.set(rel, st ?? null);
			return st;
		};
		const sameDirStat = (live: BigIntStats | undefined, expected: BigIntStats | undefined) =>
			Boolean(
				live && !live.isSymbolicLink() && live.isDirectory() &&
				(!expected || (live.dev === expected.dev && live.ino === expected.ino && live.mode === expected.mode && live.uid === expected.uid && live.gid === expected.gid)),
			);
		let rootLive: BigIntStats | undefined;
		try { rootLive = readLiveStat("", resolvedRoot); } catch { rootLive = undefined; }
		if (sameDirStat(rootLive, expectedRoot)) {
			const checkpointIndex = checkpointWritten.size ? filesystemPathIndex([...checkpointWritten]) : undefined;
			const dirValid = new Map<string, boolean>([["", true]]);
			const dirOk = (rel: string): boolean => {
				const cached = dirValid.get(rel);
				if (cached !== undefined) return cached;
				const st = liveOriginal.get(rel);
				const live = st ? readLiveStat(rel, path.resolve(session.sourceRoot, rel)) : undefined;
				const parentRel = path.dirname(rel);
				const ok = Boolean(st && sameDirStat(live, st) && dirOk(parentRel === "." ? "" : parentRel));
				dirValid.set(rel, ok);
				return ok;
			};
			const statLookup = (target: string): BigIntStats | undefined => {
				const rel = relativeFilesystemPath(resolvedRoot, target);
				if (rel !== undefined) return readLiveStat(rel, target);
				return lstatSync(target, { bigint: true, throwIfNoEntry: false });
			};
			const sealWorkspaceDep = (dep: DynamicDependency): boolean => {
				try {
					if (dep.kind === "free_port" || dep.kind === "lock" || dep.kind === "symlink" || !pathContains(session.sourceRoot, dep.path)) return false;
					const rel = relativeFilesystemPath(session.sourceRoot, dep.path);
					if (rel === undefined || (rel && hasExcludedSegment(rel, excludedSegments))) return false;
					const normPath = path.resolve(dep.path);
					if (checkpointIndex?.hasAncestorOrSelf(normPath)) return false;
					if (dep.kind === "absence") {
						if (dep.parentEntriesDigest !== undefined || liveOriginal.has(rel)) return false;
						let existingRel = "", firstMissingRel = "";
						for (const part of rel.split(path.sep)) {
							const nextRel = existingRel ? path.join(existingRel, part) : part;
							if (!liveOriginal.has(nextRel)) { firstMissingRel = nextRel; break; }
							existingRel = nextRel;
						}
						if (!firstMissingRel || hasExcludedSegment(firstMissingRel, excludedSegments)) return false;
						const firstMissing = path.resolve(session.sourceRoot, firstMissingRel);
						return !checkpointIndex?.hasChildOrSelf(existingRel ? path.resolve(session.sourceRoot, existingRel) : session.sourceRoot) &&
							!checkpointWritten.has(firstMissing) && dirOk(existingRel) && !readLiveStat(firstMissingRel, firstMissing);
					}
					const st = liveOriginal.get(rel), live = st ? readLiveStat(rel, normPath) : undefined;
					if (!st || !live || live.isSymbolicLink()) return false;
					const ok = dep.kind === "file"
						? live.isFile() && live.nlink === 1n && !(dep.aliases && dep.aliases.length > 1) && sameFilesystemIdentity(st, live) && hostBaseline.settled(st) && (dep.metadataDigest === undefined || filesystemMetadataDigest(live) === dep.metadataDigest)
						: dep.kind === "directory"
							? live.isDirectory() && (dep.entriesDigest !== undefined ? !checkpointIndex?.hasChildOrSelf(normPath) && sameFilesystemIdentity(st, live) && hostBaseline.settled(st) : live.dev === st.dev && live.ino === st.ino) && (dep.metadataDigest === undefined || filesystemMetadataDigest(live) === dep.metadataDigest)
							: live.dev === st.dev && live.ino === st.ino && (!live.isFile() || live.nlink === 1n) && filesystemObservationDigest(live, dep.fields) === dep.digest;
					if (!ok) return false;
					const parentRel = !rel ? "" : live.isDirectory() ? rel : path.dirname(rel);
					return dirOk(parentRel === "." ? "" : parentRel);
				} catch {
					return false;
				}
			};
			const sealableLocalWs: DynamicDependency[] = [], unsealedLocalWs: DynamicDependency[] = [];
			for (const dep of localWorkspaceDeps) (sealWorkspaceDep(dep) ? sealableLocalWs : unsealedLocalWs).push(dep);
			const inheritedPart = inheritedWorkspaceTree
				? partitionEvidenceTree(inheritedWorkspaceTree, { classifySubtree: () => undefined, classifyLeaf: (dep) => (sealWorkspaceDep(dep) ? "left" : "right") })
				: undefined;
			let wsConflict = false;
			const sealedWorkspaceTree = mergeEvidenceInto(createEvidenceTree(sealableLocalWs), inheritedPart?.left, "dependency_changed_during_execution:ws_proof", () => { wsConflict = true; });
			if (sealedWorkspaceTree && !wsConflict) {
				const wsProofView = session.rootWatch.proof.at(captureSince);
				const wsValidate = wsProofView.seal(iterateEvidenceLeaves(sealedWorkspaceTree), (t) => t, undefined, undefined, false, { statLookup });
				if (wsValidate()) {
					let residualConflict = false;
					residualWsTree = mergeEvidenceInto(createEvidenceTree(unsealedLocalWs), inheritedPart?.right, "dependency_changed_during_execution:ws_residual", () => { residualConflict = true; });
					if (!residualConflict) {
						sealedSegments.push({ proof: wsProofView, validate: wsValidate, tree: sealedWorkspaceTree });
						wsSealed = true;
					}
				}
			}
		}
	}
	let residualTree: EvidenceNode | undefined;
	let residualOk = true;
	if (sealedSegments.length) {
		const onResidualConflict = () => { residualOk = false; };
		const unsealedWs = wsSealed ? residualWsTree : localWorkspaceDeps.length || inheritedWorkspaceTree
			? mergeEvidenceInto(createEvidenceTree(localWorkspaceDeps), inheritedWorkspaceTree, "dependency_changed_during_execution:ws_residual", onResidualConflict)
			: undefined;
		residualTree = mergeEvidenceInto(!hostSealed ? sealedHostTree : undefined, unsealedWs, "dependency_changed_during_execution:residual", onResidualConflict);
	}
	const sealedProof: SealedSessionProof | undefined =
		sealedSegments.length && residualOk
			? { segments: sealedSegments, ...(residualTree ? { residualTree } : {}) }
			: undefined;
	return finalizeCapturedDependencies(finalTree, taints, incompleteReasons, complete, sourceComplete, { sealedProof });
	});
}
function hasNonAtimeWorkspaceMutation(watch: RootWatchState | undefined, since: bigint | undefined): boolean {
	if (!watch || watch.domain.closed || watch.proof.reason || since === undefined) return true;
	const cur = watch.domain.version();
	if (cur === undefined) return true;
	if (cur === since) return false;
	const delta = watch.domain.delta(since);
	if (!delta) return true;
	if (!delta.objects.size) return false;
	const checked = watch.domain.changes(
		since,
		[...delta.objects.values()].map(([dev, ino]) => ({ dev, ino, contents: true, atime: false })),
	);
	return !checked || checked.objects.size > 0 || checked.unstable.size > 0;
}
/** Bind the lookup and its continuity proof to one version of the same watch. */
function rootValidation(watch: RootWatchState) {
	const since = watch.proof.version();
	const proof = watch.proof.at(since);
	return { proof, validation: proof.reason ? {} : sharedCacheValidation(watch.validationCache, proof, () => since) };
}
function sharedCacheValidation(
	sharedCache: SharedValidationCache,
	proof: ReturnType<typeof executionDomainProof>,
	cacheVersion = () => proof.version(),
) {
	return {
		sharedCache, cacheVersion,
		cacheChanges: (since: bigint, inputs: Parameters<typeof proof.changes>[1]) => proof.changes(since, inputs),
		cacheDelta: (since: bigint) => proof.delta(since),
	};
}
function mergeEvidenceInto(
	current: EvidenceNode | undefined,
	incoming: EvidenceNode | undefined,
	reason: string,
	recordIncomplete: (reason: string) => void,
): EvidenceNode | undefined {
	if (!incoming) return current;
	const next = mergeEvidenceTrees(current, incoming, mergeDynamicDependency);
	if (next === "conflict") {
		recordIncomplete(reason);
		return current;
	}
	return next;
}
function recordWorkspaceAccess(
	map: Map<string, WorkspaceObservedAccess>,
	rel: string,
	follow: boolean,
	isDir: boolean,
	at: number,
	resolution: WorkspaceObservedAccess["followResolution"] = { unresolved: true },
	dirFollow = follow,
): void {
	mergeObservedAccess(map, rel, {
		...(follow ? { followAt: at, followResolution: resolution } : { noFollowAt: at, noFollowResolution: resolution }),
		...(isDir ? (dirFollow ? { dirFollowAt: at } : { dirNoFollowAt: at }) : {}),
	});
}
/** What the brokered run a traced launcher `pid` started wrote, with its own descendants; a run never answers for itself or its ancestors. */
function brokeredWrites(session: ActiveSession, pid: number, self?: SessionWriter) {
	const writers = (session.writersByPid.get(pid) ?? []).filter(
		(writer) => writer !== self && (!self || writer.order > self.order) && Boolean(writer.replayed || writer.channel || writer.sealed),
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
function isTracedByAncestor(
	ancestor: SessionWriter,
	child: SessionWriter,
	ancestorPids?: ReadonlySet<number>,
): boolean {
	return (
		!child.replayed &&
		child.pid !== undefined &&
		(!child.channel || child.channel === ancestor.channel) &&
		Boolean(ancestorPids ? ancestorPids.has(child.pid) : ancestor.pids?.includes(child.pid))
	);
}
function evidenceSources(records: readonly SessionWriter[]): SessionWriter[] {
	const included = new Set<SessionWriter>();
	for (const record of records) {
		if (record.evidence) {
			for (const descendant of record.descendants ?? []) included.add(descendant);
		} else if (record.observation) {
			const tracedPids = new Set(record.pids ?? []);
			for (const descendant of record.descendants ?? []) {
				if (!descendant.evidence && isTracedByAncestor(record, descendant, tracedPids)) included.add(descendant);
			}
		}
	}
	return [...new Set(records)].filter((record) => !included.has(record));
}
function writerOwnership(
	session: ActiveSession,
	writers: readonly SessionWriter[],
): WorkspaceTransactionOwnership | undefined {
	const hasObserved = (writer: SessionWriter) =>
		writer.replayed ? writer.evidence !== undefined : writer.observed !== undefined;
	const isCoveredByTracedAncestor = (descendant: SessionWriter) =>
		descendant.endedAt !== undefined &&
		!descendant.sealed &&
		writers.some(
			(ancestor) =>
				ancestor.order < descendant.order &&
				Boolean(ancestor.written && hasObserved(ancestor) && ancestor.endedAt !== undefined) &&
				isTracedByAncestor(ancestor, descendant),
		);
	if (writers.some((writer) => writer.endedAt === undefined || ((!writer.written || !hasObserved(writer)) && !isCoveredByTracedAncestor(writer))))
		return;
	const writesMap = new Map<string, WorkspaceWriteRecord>();
	const startedAt = Math.min(...writers.map((writer) => writer.startedAt));
	for (const writer of writers) {
		if (!writer.written || !hasObserved(writer)) continue;
		const writerOps =
			writer.workspaceWrites ??
			writer.written.map((p): WorkspaceWriteRecord => ({ operands: [{ path: p, followFinal: true }] }));
		for (const op of writerOps) {
			const key = workspaceWriteRecordKey(op);
			if (!writesMap.has(key)) writesMap.set(key, op);
		}
	}
	let cachedObserved: Map<string, WorkspaceObservedAccess> | undefined;
	const excludeSet = new Set(writers.map((writer) => writer.id));
	const ownedPids = new Set(writers.flatMap((writer) => writer.pids ?? []));
	const writeIndex = session.writeIndex;
	return {
		writes: [...writesMap.values()],
		get observed() {
			if (cachedObserved) return cachedObserved;
			const map = new Map<string, WorkspaceObservedAccess>();
			for (const writer of writers) {
				if (!writer.written || !writer.observed) continue;
				for (const [name, access] of writer.observed) mergeObservedAccess(map, name, access);
			}
			return (cachedObserved = map);
		},
		startedAt,
		endedAt: Math.max(0, ...writers.map((writer) => writer.endedAt!)),
		hasForeignWriters: (from, until) => writeIndex.hasForeignWriters(excludeSet, from, until),
		interfered: (check) => writeIndex.hasWorkspaceInterference(excludeSet, session.token, ownedPids, startedAt, check),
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
			if (!input.reused && input.owned) return false;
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
	dependencyCertificate: DynamicDependencyCertificate,
	observation: ExecutionObservation,
	observedProcessMs: number,
	exit: ExitOutcome,
): ProcessCertificateInput | undefined {
	const input: ProcessCertificateInput = {
		producer, prototype, dependencyCertificate,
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
		.then((capture) => {
			if (!capture) return { complete: false as const, reason: "not_run" };
			const quiescent = ![...session.writers].some((writer) => writer.endedAt === undefined);
			return capture.finish(async () => writerOwnership(session, session.task.ownWriters), undefined, {
				quiescent,
				terminal: true,
			});
		})
		.catch((error) => ({
			complete: false,
			reason: errorMessage(error),
		})));
}
/** Rebase every owned writer, including children retained as certificates, onto the session's host prestate. */
async function privateCommits(
	session: ActiveSession,
	since: number,
	owned: readonly SessionWriter[],
	interval?: PrivateInterval,
	signal?: AbortSignal,
) {
	const { filesystem, processReuse } = speculativeConfig();
	const stableDevices = processReuse.stableDevices;
	const subsumed = (w: SessionWriter) =>
		owned.some((a) => a !== w && a.external !== undefined && a.order < w.order && isTracedByAncestor(a, w));
	const targets = new Set(
		owned.filter((w) => !subsumed(w)).flatMap((w) => w.external ?? [])
			.map((name) => path.posix.resolve(name)).filter((target) => !stableDevices.includes(target)),
	);
	const before = new Map<string, DynamicDependency | undefined>();
	const hostBefore = new Set<string>();
	const emptyResult = (proof: { readonly kind: "complete" } | { readonly kind: "incomplete"; readonly reason: string }) =>
		({ changes: [] as SandboxWorkspaceChange[], before, hostBefore, proof });
	if (!targets.size) return emptyResult({ kind: "complete" });
	if (targets.size > filesystem.maxTreeEntries)
		return emptyResult({ kind: "incomplete", reason: "external_effects:snapshot_limit" });
	if (interval && (await privateInterference(session, targets, session.sealing.privateTraceSince ?? 0, owned))) {
		return emptyResult({ kind: "incomplete", reason: `external_write:${targets.values().next().value}` });
	}
	const maxPrivateFileBytes = session.workspace.contents
		? Math.min(processReuse.maxCaptureBytes, session.workspace.contents.limits.maxLogicalBytes)
		: processReuse.privateFileBytes;
	let capturedBytes = 0;
	let overBudget = false;
	const rootCaptured = await captureFilesystemEntry(session.privateUpper, "directory").catch(ignoreMissing);
	// Project only owned names directly from their private backing paths without scanning unrelated sibling files.
	const entries = new Map<string, WorkspaceStructureEntry>();
	if (rootCaptured) entries.set("", captureWorkspaceStructureEntry(rootCaptured));
	const afterEntries = new Map(entries);
	const deltas: WorkspaceRegularDelta[] = [];
	const inspected = await mapFilesystem(
		[...targets],
		async (target) => {
			if (overBudget) return { kind: "limit" as const, target };
			const loc = privateLayerLocation(session, target);
			let own: { readonly captured: Awaited<ReturnType<typeof captureFilesystemEntry>>; readonly entry: WorkspaceStructureEntry; readonly leafPath: string } | undefined;
			let targetDeleted = false;
			let walkStatus: "ok" | "missing" | "failed" = "ok";
			const segments = loc.relative ? loc.relative.split("/").filter(Boolean) : [];
			let cursor = loc.upperDir;
			for (let i = 0; i < segments.length - 1; i++) {
				cursor = path.join(cursor, segments[i]!);
				try {
					const st = await lstat(cursor, { bigint: true });
					if (isWhiteoutStat(st)) { targetDeleted = true; break; }
					if (!st.isDirectory()) { walkStatus = "failed"; break; }
				} catch (error) {
					walkStatus = missing(error) || hasErrorCode(error, "ENOTDIR") ? "missing" : "failed";
					break;
				}
			}
			if (!targetDeleted && walkStatus === "ok") {
				try {
					const leafPath = segments.length ? loc.backingPath : loc.upperDir;
					const captured = await captureFilesystemEntry(leafPath, "directory");
					if (isWhiteoutStat(captured.info)) targetDeleted = true;
					else own = { captured, entry: captureWorkspaceStructureEntry(captured), leafPath };
				} catch (error) {
					if (!missing(error) && !hasErrorCode(error, "ENOTDIR")) walkStatus = "failed";
				}
			}
			if (walkStatus === "failed") return { kind: "unproven" as const, target };
			const initial = await captureFilesystemEntry(target, "directory").catch(ignoreMissing);
			if (
				own?.entry.kind === "directory" &&
				initial?.info.isDirectory() &&
				own.captured.info.mode === initial.info.mode &&
				own.captured.info.uid === initial.info.uid &&
				own.captured.info.gid === initial.info.gid
			)
				return { kind: "skip" as const, target };
			if (
				(initial && Number(initial.info.ctimeMs) > since) ||
				[own?.captured, initial].some((entry) => entry && !entry.info.isFile() && !entry.info.isDirectory())
			)
				return { kind: "unproven" as const, target };
			const beforeEntry = initial && captureWorkspaceStructureEntry(initial);
			// An absent upper entry alone cannot prove a deletion of an existing lower object.
			if (!own && !targetDeleted && beforeEntry) return { kind: "unproven" as const, target };
			return { kind: "ready" as const, target, loc, own, targetDeleted, initial, beforeEntry };
		},
		signal,
	);
	const readyItems: Extract<(typeof inspected)[number], { kind: "ready" }>[] = [];
	let earlyUnproven: string | undefined;
	for (const item of inspected) {
		if (item.kind === "skip") continue;
		before.set(item.target, undefined);
		if (item.kind === "ready") readyItems.push(item);
		else earlyUnproven ??= item.target;
	}
	if (earlyUnproven)
		return emptyResult({ kind: "incomplete", reason: `external_write:${earlyUnproven}` });
	// Causal sandwich: sync trace after `inspected` lstat'd `own.captured.info` and before `captured` re-verifies it.
	const allOwnedComplete = owned.filter((w) => !subsumed(w)).every((w) =>
		w.replayed
			? Boolean(w.evidence)
			: Boolean(w.observation?.complete && !w.observation.taints.some((t) => t === "unsupported_syscall" || t === "trace_incomplete")),
	);
	const inPlaceProof = allOwnedComplete
		? await session.writeIndex.collectPrivateInPlaceProof(session.task.ownWriters)
		: undefined;
	const captured = await mapFilesystem(
		readyItems,
		async (item) => {
			if (overBudget) return { kind: "limit" as const, item };
			const { target, loc, own, initial, beforeEntry } = item;
			const beforeTakenAtMs = Date.now();
			const sameMetaCandidate = Boolean(
				own?.entry.kind === "file" &&
				beforeEntry?.kind === "file" &&
				initial?.info.isFile() &&
				initial.info.nlink === 1n &&
				own.captured.info.nlink === 1n &&
				initial.info.size === own.captured.info.size &&
				beforeEntry.ownership === own.entry.ownership &&
				Number(initial.info.size) <= Math.min(maxPrivateFileBytes, processReuse.maxCaptureBytes),
			);
			if (sameMetaCandidate) {
				const provenInPlace = Boolean(
					inPlaceProof &&
					!loc.live?.aliases?.length &&
					inPlaceProof.isCanonicalHostDir(path.posix.dirname(target)) &&
					!inPlaceProof.replacedIndex.hasAncestorOrSelf(target),
				);
				const beforeDigest =
					cachedCapture(initial!.info, target) ??
					(await captureFileDigest(target, processReuse.maxCaptureBytes, signal, true, undefined, initial!.info).catch(() => undefined));
				const skipUpperHash = Boolean(
					provenInPlace &&
					inPlaceProof!.contentMutatedIndex &&
					!inPlaceProof!.contentMutatedIndex.hasAncestorOrSelf(target) &&
					beforeDigest &&
					sameFilesystemIdentity(beforeDigest.stat, initial!.info) &&
					settledFilesystemStat(initial!.info, since, target),
				);
				const afterDigest =
					beforeDigest && sameFilesystemIdentity(beforeDigest.stat, initial!.info)
						? skipUpperHash
							? await lstat(own!.leafPath, { bigint: true }).then((st) => ({ hash: beforeDigest.hash, stat: st }), () => undefined)
							: await captureFileDigest(own!.leafPath, maxPrivateFileBytes, signal, false, undefined, own!.captured.info).catch(() => undefined)
						: undefined;
				if (
					beforeDigest &&
					afterDigest &&
					sameFilesystemIdentity(afterDigest.stat, own!.captured.info) &&
					beforeDigest.hash === afterDigest.hash
				) {
					return { kind: "metadata_same" as const, item, beforeTakenAtMs, hash: beforeDigest.hash, beforeStat: beforeDigest.stat, provenInPlace };
				}
			}
			let afterFile: Awaited<ReturnType<typeof captureFileContent>> | undefined;
			if (own?.captured.info.isFile()) {
				const size = Number(own.captured.info.size);
				if (size > maxPrivateFileBytes || capturedBytes + size > processReuse.privateTreeBytes) {
					overBudget = true;
					return { kind: "limit" as const, item };
				}
				afterFile = await captureFileContent(
					own.leafPath, maxPrivateFileBytes, session.workspace.contents, { stat: own.captured.info, verifyPath: false }, signal,
				);
				if ((capturedBytes += afterFile.bytesRead) > processReuse.privateTreeBytes) {
					overBudget = true;
					return { kind: "limit" as const, item };
				}
			}
			const hostBeforeFile = initial?.info.isFile()
				? await captureFileContent(target, processReuse.maxCaptureBytes, session.workspace.contents, { stat: initial.info })
				: undefined;
			return { kind: "content" as const, item, beforeTakenAtMs, afterFile, hostBeforeFile };
		},
		signal,
	);
	if (overBudget || captured.some((entry) => entry.kind === "limit"))
		return emptyResult({ kind: "incomplete", reason: "external_effects:snapshot_limit" });
	for (const entry of captured) {
		if (entry.kind === "limit") continue;
		const { target, own, targetDeleted, initial, beforeEntry } = entry.item;
		const relative = target.slice(1);
		if (entry.kind === "metadata_same") {
			const prevFile = beforeEntry as Extract<WorkspaceStructureEntry, { readonly kind: "file" }>;
			const afterFileEntry = own!.entry as Extract<WorkspaceStructureEntry, { readonly kind: "file" }>;
			const digest = `sha256:${entry.hash}` as Sha256Digest;
			before.set(target, snapshotDependency(target, { ...prevFile, digest }, undefined));
			hostBefore.add(target);
			if (entry.provenInPlace && afterFileEntry.mode === prevFile.mode && afterFileEntry.modified === prevFile.modified) continue;
			afterEntries.set(relative, entry.provenInPlace ? { ...afterFileEntry, object: prevFile.object } : afterFileEntry);
			entries.set(relative, prevFile);
			const beforeIdentity = settledFilesystemStat(entry.beforeStat, entry.beforeTakenAtMs, target)
				? fileIdentity(entry.beforeStat)
				: undefined;
			deltas.push({
				relativePath: relative,
				operation: entry.provenInPlace ? "set_metadata" : "replace_metadata",
				contentDigest: digest,
				contentSize: prevFile.size,
				beforeMode: prevFile.mode,
				beforeModified: prevFile.modified,
				...(beforeIdentity ? { beforeIdentity } : {}),
				afterMode: afterFileEntry.mode,
				afterModified: afterFileEntry.modified,
			});
			continue;
		}
		const { beforeTakenAtMs, afterFile, hostBeforeFile } = entry;
		if ((initial?.info.isFile() && !hostBeforeFile) || (own?.captured.info.isFile() && !afterFile)) continue;
		before.set(
			target,
			snapshotDependency(
				target,
				beforeEntry?.kind === "file" ? { ...beforeEntry, digest: `sha256:${hostBeforeFile!.hash}` } : beforeEntry,
				undefined,
			),
		);
		hostBefore.add(target);
		if (
			(!own && !targetDeleted && !beforeEntry) ||
			(own?.entry.kind === "directory" && beforeEntry?.kind === "directory")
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
				before: hostBeforeFile?.content,
				beforeMode: beforeEntry?.kind === "file" ? beforeEntry.mode : undefined,
				...(beforeIdentity ? { beforeIdentity } : {}),
				after: afterFile?.content,
				afterMode: own?.entry.kind === "file" ? own.entry.mode : undefined,
			});
	}
	const diff = diffWorkspaceStructures(
		workspaceStructureSnapshot("/", entries, true),
		workspaceStructureSnapshot("/", afterEntries, true),
		deltas,
		new ExecutionPathProjection({ sourceRoot: "/", workspaceRoot: "/" }),
	);
	const projected = diff.complete ? sandboxWorkspaceChanges("/", diff) : [];
	const hostRoot = hostRootResolver(projected.flatMap((change) =>
		change.kind === "directory" && !change.after ? [change.target] : [],
	));
	const changes = await Promise.all(
		projected.map(async (change): Promise<SandboxWorkspaceChange> => {
			const nestedPrivate = resolvePrivateOverlay(session.mounts, change.target);
			const authorizedMountRoot =
				nestedPrivate && pathContains(session.sourceRoot, nestedPrivate.overlay.mountPath)
					? nestedPrivate.overlay.mountPath
					: undefined;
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
		interval &&
		before.size &&
		(await privateInterference(session, new Set(before.keys()), session.sealing.privateTraceSince ?? 0, owned))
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
async function privateInterference(
	session: ActiveSession,
	paths: ReadonlySet<string>,
	since: number,
	owned: readonly SessionWriter[] = [],
	until = monotonicMs(),
) {
	const check = await session.writeIndex.snapshotForeignPrivate(session, session.task.ownWriters, since, until, owned);
	if (!check) return false;
	if (check === "unsafe") return true;
	for (const target of paths) if (check(target)) return true;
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
function processGroup(pid: number): number | undefined {
	try {
		const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
		const end = stat.lastIndexOf(")");
		if (end < 0) return undefined;
		const pgid = Number(stat.slice(end + 2).split(" ")[2]);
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
	const hostPgid = process.platform === "linux" ? processGroup(process.pid) : undefined;
	const killDescendants = () => {
		if (process.platform !== "linux") return;
		const descendants = collectDescendantPids(rootPid);
		const pgids = new Set<number>();
		if (hostPgid !== undefined) {
			for (const pid of descendants) {
				const pgid = processGroup(pid);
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
const CREATE_OUTPUT_PIPE = -25;
function capturePipe(readers: DisposableStack, writers: DisposableStack) {
	const pair = Buffer.alloc(2 * Int32Array.BYTES_PER_ELEMENT);
	if (nativeFilesystem?.(CREATE_OUTPUT_PIPE, pair) !== 0)
		throw new Error("POSIX output pipe unavailable; rebuild the Linux backend");
	const read = pair.readInt32LE(0);
	const fd = writers.adopt(pair.readInt32LE(Int32Array.BYTES_PER_ELEMENT), closeSync);
	try {
		const source = readers.adopt(new Socket({ fd: read, readable: true, writable: false }), stream => stream.destroy());
		return { fd, source };
	} catch (error) {
		closeSync(read);
		throw error;
	}
}
async function runSpawn(
	[executable, ...args]: readonly [string, ...string[]],
	options: Pick<ProcessExecutionRequest, "cwd" | "environment" | "signal" | "timeout"> & {
		readonly stdin?: Buffer;
		readonly streamBeyondCaptureLimit?: boolean;
		readonly held?: boolean;
		readonly outputPipes?: ProcessLaunchOptions["outputPipes"];
		readonly onData?: (data: Buffer) => void;
		readonly onSpawn?: (child: ChildProcess) => void;
		readonly onProcessTiming?: (event: "started" | "exited", timestampMs: number) => void;
		readonly onAbort?: () => void;
		readonly onOutputEndpoints?: (endpoints: readonly [string, string]) => void;
		readonly onControl?: (channel: import("node:stream").Duplex) => () => void | Promise<void>;
	},
): Promise<SpawnOutcome> {
	options.signal?.throwIfAborted();
	// Node normally exposes a socket pair. A learned pipe must remain a pipe to the target.
	using readers = options.outputPipes && new DisposableStack();
	using writers = options.outputPipes && new DisposableStack();
	const pipes = options.outputPipes?.map(enabled => enabled ? capturePipe(readers!, writers!) : undefined);
	const child = (options.held ? spawnControlled : spawn)(executable, args, {
		cwd: options.cwd,
		env: options.environment,
		detached: true,
		stdio: [
			options.stdin ? "pipe" : "ignore",
			pipes?.[0]?.fd ?? "pipe",
			pipes?.[1]?.fd ?? "pipe",
			...(options.onControl ? ["pipe" as const] : []),
			...(options.onOutputEndpoints ? ["pipe" as const] : []),
		],
	});
	writers?.dispose();
	const outputs = [pipes?.[0]?.source ?? child.stdout!, pipes?.[1]?.source ?? child.stderr!];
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
						const endpoint = (i: number) => `${options.outputPipes?.[i] ? "pipe" : "socket"}:[${bytes.readBigUInt64LE(i * 8)}]`;
						options.onOutputEndpoints!([endpoint(0), endpoint(1)]);
						channel.end("R");
					}
				}
				if (bytes.length !== 16) throw new Error("output endpoints are unavailable");
			})()
		: Promise.resolve();
	const drained = Promise.all([
		endpoints,
		...outputs.map((source, index) => {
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
		readers?.dispose();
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
	const throwIfInterrupted = () => {
		if (options.signal?.aborted) throw new Error("aborted");
		if (timedOut) throw new Error(`timeout:${options.timeout}`);
		if (!captureComplete && !options.streamBeyondCaptureLimit) throw new Error("process_output_budget_exceeded");
	};
	let releaseControl: (() => void | Promise<void>) | undefined;
	try {
		if (options.onControl) releaseControl = options.onControl(child.stdio[3] as import("node:stream").Duplex);
		const [result] = await Promise.all([completed, drained]);
		throwIfInterrupted();
		return { ...result, output, captureComplete };
	} catch (error) {
		terminate();
		await completed.catch(() => undefined);
		throwIfInterrupted();
		throw error;
	} finally {
		clearTimeout(timeout);
		options.onProcessTiming?.("exited", performance.now());
		options.signal?.removeEventListener("abort", terminate);
		await releaseControl?.();
	}
}
function liveInput(context?: Pick<ProcessExecutionContext, "descriptorTypes">) {
	const stdin = context?.descriptorTypes[0];
	return stdin === "pipe" || stdin === "socket";
}
function heldRequestIssue(
	session: ActiveSession,
	context: ProcessExecutionContext,
	cwd: string,
	args: readonly string[],
	outlets: ProcessExecutionContext["outputEndpoints"] | undefined,
) {
	if (!validProcessContext(context)) return "process_context_unsupported";
	if (!pathContains(session.workspace.sandboxRoot, cwd)) return "cwd_outside_workspace";
	if (args.length > speculativeConfig().processReuse.maxArguments) return "argument_count_limit";
	if (
		args.reduce((sum, value) => sum + Buffer.byteLength(value), 0) >
		speculativeConfig().processReuse.maxArgumentBytes
	)
		return "argument_bytes_limit";
	if (!outlets) return "output_endpoint_capture_missing";
	if (context.outputEndpoints.some((endpoint) => !endpoint)) return "request_output_endpoint_missing";
	if (context.outputEndpoints.some((endpoint, i) => context.descriptorTypes[i + 1] === "socket" && !outlets.includes(endpoint)))
		return "output_endpoint_mismatch";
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
	dynamic: ReturnType<typeof captureHostProcessIdentitySync>,
) {
	request.signal?.throwIfAborted();
	return createExecPrototype({
		executablePath: invocation.shell,
		executableDigest: await hashExecutableFile(invocation.shell, request.signal),
		argv: [invocation.shell, ...shellArguments(invocation, request.command)],
		logicalCwd: projection.toLogical(projection.toPhysical(request.cwd) ?? request.cwd),
		environment,
		umask: dynamic.umask,
		processContextDigest: digestObject({
			subcomputations: controlledSubcomputeChannel(request.environment)?.identity,
			limits: dynamic.limits,
			credentials: dynamic.credentials,
			scheduler: {
				...dynamic.scheduling,
				cpuCount: dynamic.cpuCount,
				timeout: request.timeout ?? null,
			},
			signals: dynamic.signals,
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

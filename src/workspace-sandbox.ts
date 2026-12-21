import { randomUUID } from "node:crypto";
import type { BigIntStats, Stats } from "node:fs";
import {
	chmodSync,
	closeSync,
	constants as fsConstants,
	fchmodSync,
	fstatSync,
	fsyncSync,
	futimesSync,
	lstatSync,
	lutimesSync,
	mkdirSync,
	mkdtempSync,
	openSync,
	readFileSync,
	readlinkSync,
	renameSync,
	unlinkSync,
	utimesSync,
	writeSync,
} from "node:fs";
import type { FileHandle } from "node:fs/promises";
import {
	access,
	chmod,
	link,
	lstat,
	mkdir,
	mkdtemp,
	open,
	readdir,
	realpath,
	rename,
	rm,
	rmdir,
	symlink,
	unlink,
	utimes,
	writeFile,
} from "node:fs/promises";
import path from "node:path";
import { getSystemErrorName } from "node:util";
import { PI_ACTION_SEMANTICS } from "./action-semantics.ts";
import type {
	ResourceObjectInputs,
	SpeculativeAgentExecutionWorld,
	SpeculativeToolExecutionContext,
} from "./agent-execution-world.ts";
import {
	createCommittedResourceInputs,
	evaluateResourceQuery,
	resourceSnapshotBranch,
} from "./agent-execution-world.ts";
import { currentSpeculativeConfiguration, speculativeConfig } from "./config-schema.ts";
import type { ContentChunkLimits, ContentVersion, FileContentVersion } from "./content-chunks.ts";
import {
	captureContent,
	captureFileContent,
	ChunkedContent,
	contentDigest,
	ContentChunkPool,
	contentMemory,
	ownContent,
	readContent,
	sameContent,
	writeContent,
} from "./content-chunks.ts";
import type {
	ToolInvocation,
	ToolSettlement,
	WorldBranch,
	WorldCheckpoint,
	WorldExecutionMetrics,
} from "./execution-world.ts";
import {
	EffectCommit,
	EffectCommitFailure,
	effectCommitFailure,
	isPoisonedEffectCommit,
	WORKSPACE_PATH_MUTATION_EFFECTS,
} from "./execution-world.ts";
import type {
	FilesystemObservationEvidence,
	FilesystemTypeEvidence,
	StableFilesystemCapture,
} from "./filesystem-evidence.ts";
import type { ObservedResolution, WorkspaceWriteRecord } from "./execution-observer.ts";
import {
	adoptFilesystemDescriptor,
	advanceFilesystemClock,
	assertNoSymlinkPath,
	cachedCapture,
	captureFileDigest,
	captureFilesystemEntry,
	fileIdentity,
	FILESYSTEM_OBSERVATION_FIELDS,
	FilesystemCaptureChangedError,
	filesystemEntryType,
	filesystemModeType,
	filesystemMetadataDigest,
	FilesystemReadView,
	mapFilesystem,
	openAnonymousFilesystemFile,
	openFilesystemReadView,
	pinFilesystemObject,
	pinFilesystemObjectSync,
	readFilesystemDirectory,
	sameFilesystemIdentity,
	settledFilesystemStat,
	settleFilesystem,
	sharedWalk,
	withFilesystemReadView,
	withRetainedFilesystemReadView,
} from "./filesystem-evidence.ts";
import type { LinuxOverlayfsMount, LinuxOverlayfsOptions } from "./linux-overlayfs.ts";
import { LinuxOverlayfsCapabilityRegistry, mountLinuxOverlayfs } from "./linux-overlayfs.ts";
import {
	ThinkfsCapabilityRegistry,
	ThinkfsStoreManager,
	type ThinkfsBaselineGeneration,
	type ThinkfsCapabilityOptions,
	type ThinkfsDeltaTracker,
	type ThinkfsJournalBaselineIndex,
	type ThinkfsMount,
} from "./thinkfs-fuse.ts";
type MountedLiveOverlay = LinuxOverlayfsMount | ThinkfsMount;
interface LiveOverlayMountOptions extends LinuxOverlayfsOptions, ThinkfsCapabilityOptions {
	readonly driver?: "overlayfs" | "thinkfs";
}
import type { PromotableTask, Sha256Digest } from "./primitives.ts";
import {
	createEventLoopSlice,
	createPromotableTask,
	ignoreMissing,
	LayeredMap,
	containsFilesystemPath,
	digestObject,
	errorMessage,
	estimateStructuredBytes,
	execHostFile,
	filesystemPathKey,
	hasErrorCode,
	isForegroundPriority,
	isMissing,
	isNormalizedAbsolutePosix,
	isSafeCount,
	relativeFilesystemPath,
	sha256Digest,
	slash,
	speculativeTempDir,
	waitForForegroundDrain,
	withoutForegroundPriority,
} from "./primitives.ts";
import { nativeFilesystem } from "./process-startup.mjs";
import type { DynamicDependency } from "./provenance-certificate.ts";
import type { ResourceChangeSet, ResourceInput } from "./resource-version.ts";
import {
	computeStepInView,
	ResourceInputSession,
	ResourceVersionManager,
	type ResourceVersionToken,
	type ToolFilesystemOperations,
} from "./resource-version.ts";
import { ProvenanceCertificateStore } from "./reuse-store.ts";
import { LeaseScope, RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import type { ResourceValidation } from "./settlement.ts";
interface WorkspaceEntryChange {
	readonly changeDigest: string;
	readonly changeTimeMs: number;
}
export interface WorkspaceDirectoryState {
	readonly entriesDigest: Sha256Digest;
	readonly mode: number;
	readonly uid: number;
	readonly gid: number;
}
export type WorkspaceTreeEntry = WorkspaceEntryChange &
	(
		| {
				readonly kind: "file";
				/** Owned byte source when an immutable lower entry is carried into a layered view. */
				readonly contentPath?: string;
				/** Kernel prestate observed from an immutable frozen baseline view. */
				readonly observed?: FilesystemObservationEvidence;
				readonly digest: Sha256Digest;
				readonly metadataDigest: Sha256Digest;
				readonly mode: number;
				readonly size: number;
				readonly links: number;
				/** Snapshot-local object identity and its closed set of names. */
				readonly object?: string;
				readonly aliases?: readonly string[];
				readonly modified?: string;
				readonly ownership?: string;
		  }
		| ({
				readonly kind: "directory";
				/** Kernel prestate for observations made after this operation changed the directory's entries. */
				readonly observed?: FilesystemObservationEvidence;
				readonly metadataDigest: Sha256Digest;
		  } & WorkspaceDirectoryState)
		| {
				readonly kind: "symlink";
				readonly target: string;
				readonly targetDigest: Sha256Digest;
		  }
		| {
				readonly kind: "unsupported";
				readonly type: string;
		  }
	);
export type WorkspaceStructureEntry =
	| Omit<
			Extract<
				WorkspaceTreeEntry,
				{
					readonly kind: "file";
				}
			>,
			"digest"
	  >
	| Exclude<
			WorkspaceTreeEntry,
			{
				readonly kind: "file";
			}
	  >;
export interface WorkspaceStructureSnapshot {
	readonly root: string;
	readonly entries: ReadonlyMap<string, WorkspaceStructureEntry>;
	readonly complete: boolean;
}
const aliasIdentities = new WeakMap<readonly string[], Sha256Digest>();
/** A captured alias group is shared by its names; compare its immutable namespace once. */
export function workspaceAliasIdentity(aliases: readonly string[] | undefined): Sha256Digest | undefined {
	if (!aliases) return;
	const identity = aliasIdentities.get(aliases) ?? digestObject(aliases);
	if (Object.isFrozen(aliases)) aliasIdentities.set(aliases, identity);
	return identity;
}
/** A name refers to an object from either endpoint of the same workspace transaction. */
export interface WorkspaceFileMutation {
	readonly operation?: "write_contents";
	readonly object?: {
		readonly path: string;
		readonly before: boolean;
	};
	readonly aliases?: readonly string[];
	/** Closed names of the resulting object, independent of its predecessor's names. */
	readonly afterAliases?: readonly string[];
}
export function projectFileMutation(
	{ operation, object, aliases, afterAliases }: WorkspaceFileMutation,
	project = (name: string) => name,
): WorkspaceFileMutation {
	return Object.fromEntries(
		Object.entries({
			operation,
			object: object && { ...object, path: project(object.path) },
			aliases: aliases?.map(project),
			afterAliases: afterAliases?.map(project),
		}).filter(([, value]) => value !== undefined),
	);
}
/** Apply removals child first and creations parent first, preserving each caller's path order. */
export function orderWorkspaceChanges<Value>(
	values: readonly Value[],
	order: (value: Value) => {
		readonly change: {
			readonly kind?: "file" | "directory" | "symlink";
			readonly after?: unknown;
		};
		readonly depth: number;
		readonly key: string;
	},
): Value[] {
	if (values.length < 2) return [...values];
	return values
		.map((value) => {
			const { change, depth, key } = order(value);
			const removed = change.after === undefined;
			return {
				value,
				key,
				depth: removed ? -depth : depth,
				phase: change.kind === "directory" ? (removed ? 1 : 2) : removed ? 0 : 3,
			};
		})
		.sort(
			(left, right) =>
				left.phase - right.phase || left.depth - right.depth || left.key.localeCompare(right.key),
		)
		.map(({ value }) => value);
}
/** Exact regular-file transition captured around one workspace operation. */
export interface WorkspaceRegularDelta extends WorkspaceFileMutation {
	readonly relativePath: string;
	readonly before?: ContentVersion;
	readonly after?: ContentVersion;
	readonly beforeMode?: number;
	readonly afterMode?: number;
	readonly afterModified?: string;
	/** The identity that stands for the before bytes (see `settledIdentity`): an unchanged file proves its baseline by it. */
	readonly beforeIdentity?: string;
}
/** Proven canonical target and intermediate baseline lookups (symlinks + `..`-crossed dirs) for a mutated-symlink walk. */
export interface WorkspaceResolvedTarget {
	readonly target: string;
	readonly baselineLookups: readonly string[];
}
/** Opaque read-only reference to a transaction's starting workspace version. */
export interface WorkspaceVersionView {
	readonly root: string;
	readonly entry: (
		relative: string,
		options?: { readonly listed?: boolean },
	) => Promise<WorkspaceStructureEntry | undefined>;
	readonly digest: (relative: string) => Promise<Sha256Digest | undefined>;
	readonly version: (relative: string) => Promise<ContentVersion | undefined>;
}
export type WorkspaceTransactionDelta =
	| {
			readonly complete: true;
			readonly observationOnly?: false;
			readonly before: WorkspaceVersionView;
			readonly effects: WorkspaceTransactionDiff;
			/** Raw workspace-relative paths resolved through single-assignment created symlinks, with intermediate baseline symlinks. */
			readonly resolvedTargets?: ReadonlyMap<string, WorkspaceResolvedTarget>;
			/** Release retained immutable pre-image references once sealing/dependency capture completes. */
			readonly release?: () => void;
	  }
	| {
			readonly complete: true;
			readonly observationOnly: true;
			readonly hasWrites: boolean;
			readonly before: WorkspaceVersionView;
			readonly effects?: undefined;
			readonly resolvedTargets?: ReadonlyMap<string, WorkspaceResolvedTarget>;
			readonly release?: () => void;
	  }
	| {
			readonly complete: false;
			readonly reason: string;
			readonly before?: WorkspaceVersionView;
	  };
/**
 * One mutation interval in a workspace. A driver may reject attribution when another interval
 * overlaps, but it must never alter or re-execute the operation itself.
 */
export interface WorkspaceTransactionCapture {
	/** Borrow a bounded copy of an active interval's original regular-file bytes. */
	readonly readBefore?: (relativePath: string, maxBytes: number) => Promise<Uint8Array | undefined>;
	/** An overlapped interval is attributed only by its writer's own account; without one it fails closed. */
	readonly finish: (
		ownership?: () => Promise<WorkspaceTransactionOwnership | undefined>,
		signal?: AbortSignal,
	) => Promise<WorkspaceTransactionDelta>;
	/** `unchanged` is valid only when the operation never started mutating this workspace. */
	readonly abort: (unchanged?: true) => Promise<void>;
}
/** Per-path observation deadlines (wall-clock ms) across final-symlink follow and directory-entry sensitivity modes. */
export interface WorkspaceObservedAccess {
	readonly followAt?: number;
	readonly noFollowAt?: number;
	readonly dirFollowAt?: number;
	readonly dirNoFollowAt?: number;
	/** Kernel operation-time resolved target summary for `followFinal = true` accesses. */
	readonly followResolution?: ObservedResolution;
	/** Kernel operation-time resolved target summary for `followFinal = false` accesses. */
	readonly noFollowResolution?: ObservedResolution;
}
/** Interval interference query in workspace-relative paths starting at a transaction's valid checkpoint. */
export interface WorkspaceWriteCheck {
	readonly from: number;
	readonly pathDeadlines?: ReadonlyMap<string, number>;
	readonly directoryDeadlines?: ReadonlyMap<string, number>;
	/** Check overlapping foreign workspace writes against `[before, after]` and interval naming mutations. */
	readonly resolveWorkspaceWrites?: (
		writes: readonly (WorkspaceWriteRecord & { readonly at: number })[],
	) => boolean;
}
/** What one interval's writer did, from its own trace, in workspace-relative paths. */
export interface WorkspaceTransactionOwnership {
	/** Per-call workspace write operations preserving multi-operand association, follow semantics, and naming role. */
	readonly writes: readonly WorkspaceWriteRecord[];
	/** Raw workspace-relative paths observed during the interval, mapped to observation deadlines by access mode. */
	readonly observed: ReadonlyMap<string, WorkspaceObservedAccess>;
	/** Wall-clock milliseconds by which all its processes had exited. */
	readonly endedAt: number;
	/** Whether another writer could have touched any checked path (or direct child of a checked directory) in `[from, deadline]`. */
	readonly interfered: (check: WorkspaceWriteCheck) => Promise<boolean>;
	/** True when any writer outside this ownership set was alive or overlapped `[from, until]` (fail closed). */
	readonly hasForeignWriters?: (from: number, until: number) => boolean;
	/** Caller already proved this interval's effects cannot be published or adopted; skip regular-file byte capture. */
	readonly skipContent?: boolean;
}
/** Generic mutation journal installed by the concrete workspace implementation. */
export interface WorkspaceTransactionDriver {
	readonly begin: (options?: { readonly enclosing?: boolean; readonly owner?: string }) => Promise<WorkspaceTransactionCapture>;
	/** Release driver-owned journal handles before the enclosing workspace is removed. */
	readonly dispose: () => Promise<void>;
}
/** Content-free structure view supplied by the concrete workspace storage driver. */
export interface WorkspaceStructureDriver {
	readonly capture: () => Promise<WorkspaceStructureSnapshot>;
	readonly retain?: (versions: FilesystemVersionSource) => () => void;
}
export interface ExecutionPathProjectionOptions {
	readonly sourceRoot: string;
	readonly workspaceRoot: string;
}
/** Stable logical paths keep certificates independent of disposable worktree names. */
export class ExecutionPathProjection {
	readonly sourceRoot: string;
	readonly workspaceRoot: string;
	private readonly posixRoots: boolean;
	private readonly sourcePrefix: string;
	private readonly workspacePrefix: string;
	constructor(options: ExecutionPathProjectionOptions) {
		this.sourceRoot = path.resolve(options.sourceRoot);
		this.workspaceRoot = path.resolve(options.workspaceRoot);
		this.posixRoots =
			path.sep === "/" &&
			isNormalizedAbsolutePosix(this.sourceRoot) &&
			isNormalizedAbsolutePosix(this.workspaceRoot);
		this.sourcePrefix = `${this.sourceRoot}/`;
		this.workspacePrefix = `${this.workspaceRoot}/`;
	}
	toLogical(physicalPath: string): string {
		if (this.posixRoots && isNormalizedAbsolutePosix(physicalPath)) {
			if (physicalPath === this.workspaceRoot) return this.sourceRoot;
			if (physicalPath.startsWith(this.workspacePrefix))
				return `${this.sourcePrefix}${physicalPath.slice(this.workspacePrefix.length)}`;
			return physicalPath;
		}
		const physical = path.resolve(physicalPath);
		const relative = relativeFilesystemPath(this.workspaceRoot, physical);
		return relative === undefined ? slash(physical) : slash(path.join(this.sourceRoot, relative));
	}
	toPhysical(logicalPath: string): string | undefined {
		if (this.posixRoots && isNormalizedAbsolutePosix(logicalPath)) {
			if (logicalPath === this.sourceRoot) return this.workspaceRoot;
			if (logicalPath.startsWith(this.sourcePrefix))
				return `${this.workspacePrefix}${logicalPath.slice(this.sourcePrefix.length)}`;
			return logicalPath;
		}
		const logical = path.resolve(logicalPath);
		const relative = relativeFilesystemPath(this.sourceRoot, logical);
		if (relative === undefined) return logical;
		const physical = path.resolve(this.workspaceRoot, relative);
		return containsFilesystemPath(this.workspaceRoot, physical) ? physical : undefined;
	}
	isWorkspacePhysical(physicalPath: string): boolean {
		if (this.posixRoots && isNormalizedAbsolutePosix(physicalPath))
			return physicalPath === this.workspaceRoot || physicalPath.startsWith(this.workspacePrefix);
		return containsFilesystemPath(this.workspaceRoot, physicalPath);
	}
}
type DirectoryDepth = "entries" | "subtree" | "bounded";
export type WorkspaceDirectoryReads = ReadonlyMap<string, DirectoryDepth>;
export interface WorkspaceSettledFileCache {
	readonly pool: ContentChunkPool;
	readonly maxFileBytes: number;
	get(
		target: string,
		stat: BigIntStats,
		resolvedPath: string | undefined,
		maxBytes: number,
	): FileContentVersion | undefined;
	set(target: string, file: FileContentVersion, takenAtMs: number): void;
}
export interface WorkspaceStructureCaptureOptions {
	readonly maxFiles?: number;
	readonly exclude?: readonly string[];
	readonly observeStat?: (relative: string, stat: BigIntStats, unchanged?: boolean) => void | Promise<void>;
	readonly visitEntry?: (relative: string, entry: FilesystemTypeEvidence) => boolean | Promise<boolean>;
	readonly directories?: ReadonlyMap<string, DirectoryDepth>;
	readonly view?: FilesystemReadView;
	readonly signal?: AbortSignal;
	readonly layered?: true;
	readonly failOnIncomplete?: boolean;
	/** Live overlays preserve host nlink on untouched external hardlinks; mutations still fail `unproven_aliases`. */
	readonly allowExternalLinks?: boolean;
	/** Proven internal hard-link counts per `dev:ino` object held by the sandbox substrate outside `root`. */
	readonly internalLinks?: () => Promise<ReadonlyMap<string, number>> | ReadonlyMap<string, number>;
	readonly content?: {
		readonly pool?: ContentChunkPool;
		readonly settledCache?: WorkspaceSettledFileCache;
		readonly memory?: true;
		readonly maxFileBytes: number;
		readonly maxBytes: number;
		readonly required?: true;
	};
}
interface WorkspaceCapturedVersion {
	readonly captured: Awaited<ReturnType<typeof captureFilesystemEntry>>;
	readonly entry: WorkspaceStructureEntry;
}
export interface WorkspaceContentSnapshot {
	readonly snapshot: WorkspaceStructureSnapshot;
	readonly files: ReadonlyMap<string, FileContentVersion | undefined>;
	readonly entries?: ReadonlyMap<string, { readonly captured: { readonly info: BigIntStats } }>;
	readonly unresolvedCount?: number;
	readonly capturedBytes?: number;
}
interface WorkspaceCapturedVersions extends WorkspaceContentSnapshot {
	readonly entries: ReadonlyMap<string, WorkspaceCapturedVersion>;
}
/** A boundary retains original file versions; unchanged names share them across all later intervals. */
export async function captureWorkspaceContent(
	snapshot: WorkspaceStructureSnapshot,
	previous: WorkspaceContentSnapshot | undefined,
	read: (
		relative: string,
		entry: Extract<
			WorkspaceStructureEntry,
			{
				kind: "file";
			}
		>,
	) => Promise<FileContentVersion | undefined>,
	options: {
		readonly maxBytes: number;
		readonly memory?: true;
		readonly required?: true;
		readonly lazy?: boolean;
		readonly baseline?: WorkspaceStructureSnapshot;
		readonly baselineMemory?: (relative: string) => number;
		readonly reuse?: (
			relative: string,
			entry: Extract<WorkspaceStructureEntry, { kind: "file" }>,
		) => FileContentVersion | undefined;
		readonly maxFileBytes?: number;
		readonly signal?: AbortSignal;
	},
): Promise<WorkspaceContentSnapshot> {
	options.signal?.throwIfAborted();
	const lazy = options.lazy === true;
	const prevUnresolved =
		previous?.unresolvedCount ??
		(previous ? [...previous.files.values()].reduce((count, v) => count + (v ? 0 : 1), 0) : 0);
	if (previous?.snapshot.entries === snapshot.entries && (lazy || !options.required || prevUnresolved === 0))
		return previous;
	const diffKeys =
		previous && previous.capturedBytes !== undefined
			? LayeredMap.diffKeys(previous.snapshot.entries, snapshot.entries)
			: undefined;
	if (diffKeys !== undefined && previous) {
		const files = LayeredMap.fork(previous.files);
		let unresolvedCount = prevUnresolved;
		const touched = new Set<string>(diffKeys);
		if (!lazy && unresolvedCount > 0) {
			for (const [key, value] of previous.files) if (!value) touched.add(key);
		}
		let capturedBytes = previous.capturedBytes!;
		const accountSize = (relative: string, entry: WorkspaceStructureEntry | undefined, content: FileContentVersion | undefined, wasBaseline: boolean): number => {
			if (!entry || entry.kind !== "file") return 0;
			if (wasBaseline) return options.baselineMemory?.(relative) ?? 0;
			if (options.memory) return content ? contentMemory(content.content) : 0;
			return content ? entry.size : 0;
		};
		const setFile = (relative: string, value: FileContentVersion | undefined | "delete", prevWasUnresolved: boolean) => {
			if (value === "delete") {
				files.delete(relative);
				if (prevWasUnresolved) unresolvedCount--;
			} else if (value) {
				files.set(relative, value);
				if (prevWasUnresolved) unresolvedCount--;
			} else {
				files.set(relative, undefined);
				if (!prevWasUnresolved) unresolvedCount++;
			}
		};
		const toRead: {
			readonly relative: string;
			readonly entry: Extract<WorkspaceStructureEntry, { kind: "file" }>;
			readonly prevBytes: number;
			readonly prevWasUnresolved: boolean;
		}[] = [];
		for (const relative of touched) {
			options.signal?.throwIfAborted();
			const prevEntry = previous.snapshot.entries.get(relative);
			const prevHadKey = previous.files.has(relative);
			const prevContent = previous.files.get(relative);
			const prevWasUnresolved = prevHadKey && !prevContent;
			const prevBytes = accountSize(relative, prevEntry, prevContent, Boolean(prevEntry?.kind === "file" && !prevHadKey));
			const entry = snapshot.entries.get(relative);
			if (!entry || entry.kind !== "file") {
				capturedBytes -= prevBytes;
				setFile(relative, "delete", prevWasUnresolved);
				continue;
			}
			if (
				!prevHadKey &&
				options.baseline &&
				sameStructureEntry(entry, options.baseline.entries.get(relative), "change")
			) {
				const nextBytes = options.baselineMemory?.(relative) ?? 0;
				capturedBytes += nextBytes - prevBytes;
				if (capturedBytes > options.maxBytes) throw new Error("workspace transaction after-state exceeds capture limit");
				setFile(relative, "delete", prevWasUnresolved);
				continue;
			}
			const prior = options.reuse?.(relative, entry);
			if (
				prior &&
				statChangeDigest(prior.stat) === entry.changeDigest &&
				entry.size <= (options.maxFileBytes ?? Infinity)
			) {
				const nextBytes = options.memory ? contentMemory(prior.content) : entry.size;
				if (capturedBytes - prevBytes + nextBytes > options.maxBytes) {
					if (options.required) throw new Error("workspace transaction after-state exceeds capture limit");
					capturedBytes -= prevBytes;
					setFile(relative, undefined, prevWasUnresolved);
					continue;
				}
				capturedBytes += nextBytes - prevBytes;
				setFile(relative, prior, prevWasUnresolved);
				continue;
			}
			if (lazy) {
				capturedBytes -= prevBytes;
				setFile(relative, undefined, prevWasUnresolved);
				continue;
			}
			if (entry.size > (options.maxFileBytes ?? Infinity) || (!options.memory && capturedBytes - prevBytes + entry.size > options.maxBytes)) {
				if (options.required) throw new Error("workspace transaction after-state exceeds capture limit");
				capturedBytes -= prevBytes;
				setFile(relative, undefined, prevWasUnresolved);
				continue;
			}
			toRead.push({ relative, entry, prevBytes, prevWasUnresolved });
		}
		if (toRead.length > 0) {
			await mapFilesystem(
				toRead,
				async ({ relative, entry, prevBytes, prevWasUnresolved }) => {
					options.signal?.throwIfAborted();
					let content: FileContentVersion | undefined;
					try {
						content = await read(relative, entry);
					} catch (error) {
						if (options.required || !(isMissing(error) || error instanceof FilesystemCaptureChangedError)) throw error;
					}
					if (content && statChangeDigest(content.stat) !== entry.changeDigest) {
						if (options.required) throw new Error(`workspace file version changed: ${relative}`);
						content = undefined;
					}
					const nextBytes = options.memory ? (content ? contentMemory(content.content) : 0) : content ? entry.size : 0;
					if (capturedBytes - prevBytes + nextBytes > options.maxBytes) {
						if (options.required) throw new Error("workspace transaction after-state exceeds capture limit");
						content = undefined;
						capturedBytes -= prevBytes;
					} else {
						capturedBytes += nextBytes - prevBytes;
					}
					setFile(relative, content, prevWasUnresolved);
				},
				options.signal,
			);
		}
		return { snapshot, files: files.compact(), unresolvedCount, capturedBytes: Math.max(0, capturedBytes) };
	}
	const files = new Map<string, FileContentVersion | undefined>();
	let unresolvedCount = 0;
	let capturedBytes = 0;
	let remaining = options.maxBytes;
	await mapFilesystem(
		[...snapshot.entries],
		async ([relative, entry]) => {
			options.signal?.throwIfAborted();
			if (entry.kind !== "file") return;
			if (
				!previous?.files.has(relative) &&
				options.baseline &&
				sameStructureEntry(entry, options.baseline.entries.get(relative), "change")
			) {
				const bBytes = options.baselineMemory?.(relative) ?? 0;
				remaining -= bBytes;
				capturedBytes += bBytes;
				if (remaining < 0) throw new Error("workspace transaction after-state exceeds capture limit");
				return;
			}
			const prior = options.reuse?.(relative, entry);
			if (lazy && !prior) {
				files.set(relative, undefined);
				unresolvedCount++;
				return;
			}
			if (entry.size > (options.maxFileBytes ?? Infinity) || (!options.memory && entry.size > remaining)) {
				if (options.required) throw new Error("workspace transaction after-state exceeds capture limit");
				files.set(relative, undefined);
				unresolvedCount++;
				return;
			}
			if (!options.memory) {
				remaining -= entry.size;
				capturedBytes += entry.size;
			}
			let content: FileContentVersion | undefined;
			try {
				content = prior ?? (await read(relative, entry));
			} catch (error) {
				if (options.required || !(isMissing(error) || error instanceof FilesystemCaptureChangedError)) throw error;
			}
			if (content && statChangeDigest(content.stat) !== entry.changeDigest) {
				if (options.required) throw new Error(`workspace file version changed: ${relative}`);
				content = undefined;
			}
			if (options.memory && content) {
				const cBytes = contentMemory(content.content);
				remaining -= cBytes;
				capturedBytes += cBytes;
				if (remaining < 0) {
					if (options.required) throw new Error("workspace transaction after-state exceeds capture limit");
					content = undefined;
					capturedBytes -= cBytes;
				}
			}
			files.set(relative, content);
			if (!content) unresolvedCount++;
		},
		options.signal,
	);
	return { snapshot, files, unresolvedCount, capturedBytes };
}
export interface FilesystemVersionSource {
	readonly watch: (roots: readonly string[]) => void;
	readonly admit?: (
		objects: readonly {
			readonly dev: bigint;
			readonly ino: bigint;
			readonly path: string;
		}[],
	) => boolean;
	readonly version: () => bigint | undefined;
	readonly changes: (
		since: bigint,
		inputs: readonly {
			readonly dev: bigint;
			readonly ino: bigint;
			readonly atime?: boolean;
		}[],
	) =>
		| {
				readonly version: bigint;
				readonly objects: ReadonlySet<string>;
				readonly unstable: ReadonlySet<string>;
		  }
		| undefined;
	readonly dirChanges?: (
		since: bigint,
		dir: {
			readonly dev: bigint;
			readonly ino: bigint;
		},
	) =>
		| {
				readonly version: bigint;
				readonly objects: ReadonlySet<string>;
		  }
		| undefined;
}
/** Capture inode and directory semantics without reading regular-file contents. */
export async function captureWorkspaceStructure(
	root: string,
	options: WorkspaceStructureCaptureOptions = {},
): Promise<WorkspaceStructureSnapshot> {
	return new WorkspaceStructureCapture(root, options).capture();
}
export type WorkspaceRetryPlan =
	| { readonly kind: "unrecoverable" }
	| { readonly kind: "full" }
	| { readonly kind: "directories"; readonly directories: WorkspaceDirectoryReads };
export class UnprovenWorkspaceRead extends Error {
	readonly plan: WorkspaceRetryPlan;
	constructor(message: string, plan: WorkspaceRetryPlan = { kind: "unrecoverable" }) {
		super(message);
		this.plan = plan;
	}
}

class WorkspaceSizeLimit extends Error {
	readonly paths: string[] = [];
	constructor(entries?: ReadonlyMap<string, WorkspaceCapturedVersion>, maxBytes = 0) {
		super("workspace snapshot exceeds configured limits");
		if (!entries) return;
		const seen = new Set<string>();
		let remaining = BigInt(maxBytes);
		const files = [...entries].filter(([, { captured }]) => captured.info.isFile())
			.sort((a, b) => Number(b[1].captured.info.size - a[1].captured.info.size));
		for (const [name, { captured: { info } }] of files) {
			const id = `${info.dev}:${info.ino}`;
			if (seen.has(id)) continue;
			seen.add(id);
			this.paths.push(name);
			if ((remaining -= info.size) < 0n) return;
		}
		this.paths.length = 0;
	}

	async exceeds(root: string, maxBytes: number, excludes: readonly string[]) {
		if (!this.paths.length || this.paths.some((file) => file.split(path.sep).some((part) => excludes.includes(part)))) return false;
		const names = new Set(this.paths);
		for (const name of this.paths) for (const parent of workspaceAncestors(name)) names.add(parent);
		return withFilesystemReadView(undefined, async (view) => {
			const sample = () => mapFilesystem([...names], (name) => view.stat(path.join(root, name), false));
			const first = await sample();
			const second = await sample();
			const files = new Set(this.paths);
			const objects = new Set<string>();
			let size = 0n;
			let i = 0;
			for (const name of names) {
				const stat = first[i]!;
				if (!sameFilesystemIdentity(stat, second[i++]!)) return false;
				if (!files.has(name)) {
					if (!stat.isDirectory()) return false;
					continue;
				}
				if (!stat.isFile()) return false;
				const id = `${stat.dev}:${stat.ino}`;
				if (!objects.has(id)) size += stat.size;
				objects.add(id);
			}
			return size > BigInt(maxBytes);
		}).catch(() => false);
	}
}

/** Original observations survive only while the kernel proves their objects and names unchanged. */
export class WorkspaceStructureCapture {
	private retained?: WorkspaceCapturedVersions & {
		readonly version: bigint;
		readonly objects: readonly {
			readonly dev: bigint;
			readonly ino: bigint;
		}[];
	};
	private readonly root: string;
	private readonly options: WorkspaceStructureCaptureOptions;
	private readonly versions?: FilesystemVersionSource;
	private readonly captureLane = new RuntimeLifecycleLane();
	private readonly settledFiles = new Map<string, { readonly changeDigest: string; readonly file: FileContentVersion }>();
	private readonly ebpfFiles = new Map<
		string,
		{
			readonly dev: bigint;
			readonly ino: bigint;
			readonly changeDigest: string;
			version: bigint;
			readonly file: FileContentVersion;
		}
	>();
	constructor(
		root: string,
		options: WorkspaceStructureCaptureOptions = {},
		versions?: FilesystemVersionSource,
	) {
		this.root = root;
		this.options = options;
		this.versions = versions;
	}
	clear(): void {
		this.retained = undefined;
		this.settledFiles.clear();
		this.ebpfFiles.clear();
	}
	async capture(
		observeStat?: WorkspaceStructureCaptureOptions["observeStat"],
	): Promise<WorkspaceStructureSnapshot> {
		return (await this.captureVersions(observeStat)).snapshot;
	}
	/** Each boundary borrows the original entries and content versions; a later capture replaces only changed entries. */
	captureVersions(
		observeStat?: WorkspaceStructureCaptureOptions["observeStat"],
		inputs?: ResourceObjectInputs,
	): Promise<WorkspaceCapturedVersions> {
		return this.captureLane.serialize(() => this.captureVersionsSerialized(observeStat, inputs));
	}
	private async captureVersionsSerialized(
		observeStat?: WorkspaceStructureCaptureOptions["observeStat"],
		inputs?: ResourceObjectInputs,
	): Promise<WorkspaceCapturedVersions> {
		const options = this.options;
		const absoluteRoot = path.resolve(this.root);
		const retained = this.retained;
		const since = retained?.version ?? this.versions?.version();
		const changes = since === undefined ? undefined : this.versions?.changes(since, retained?.objects ?? []);
		const version = changes?.version;
		const objects = changes?.objects;
		const previous = changes ? retained?.entries : undefined;
		if (retained && objects && !objects.size) {
			this.retained = { ...retained, version: changes!.version };
			if (observeStat)
				await mapFilesystem([...retained.entries], async ([relative, { captured }]) =>
					observeStat(relative, captured.info, true),
				);
			return retained;
		}
		return withFilesystemReadView(options.view, async (view) => {
		const capturedEntries = new Map<string, WorkspaceCapturedVersion>();
		const admission: {
			dev: bigint;
			ino: bigint;
			path: string;
		}[] = [];
		const entries = new Map<string, WorkspaceStructureEntry>();
		const excludes = new Set(options.exclude ?? speculativeConfig().filesystem.excludes);
		const maxFiles = options.maxFiles ?? speculativeConfig().filesystem.maxTreeEntries;
		const required = options.content?.required && options.content;
		let remainingBytes = required ? required.maxBytes : 0;
		const seenFileInodes = required ? new Set<string>() : undefined;
		const pending = [{ relative: "", replaced: false, subtree: false }];
		let files = 0;
		let complete = !this.versions || changes !== undefined;
		for (let cursor = 0; cursor < pending.length;) {
			options.signal?.throwIfAborted();
			const batch = pending.slice(cursor, cursor + speculativeConfig().filesystem.concurrency);
			cursor += batch.length;
			const captured = await mapFilesystem(
				batch,
				async ({ relative, replaced, subtree }) => {
					options.signal?.throwIfAborted();
					subtree ||= options.directories?.get(relative) === "subtree";
					const prior = previous?.get(relative);
					const reused =
						prior && !replaced && !objects!.has(`${prior.captured.info.dev}:${prior.captured.info.ino}`);
					let captured: Awaited<ReturnType<typeof captureFilesystemEntry>>;
					if (reused) {
						captured = prior.captured;
					} else {
						try {
							captured = await captureFilesystemEntry(
								path.join(absoluteRoot, relative),
								!options.directories || subtree || options.directories.has(relative) ? "directory" : "identity",
								view,
							);
						} catch (error) {
							if (!required && relative !== "" && isMissing(error)) {
								complete = false;
								return undefined;
							}
							throw error;
						}
					}
					if (!reused)
						admission.push({
							dev: captured.info.dev,
							ino: captured.info.ino,
							path: path.join(absoluteRoot, relative),
						});
					if (!relative && !captured.info.isDirectory())
						throw Object.assign(new Error("workspace root is not a directory"), { code: "ENOTDIR" });
					await (observeStat ?? (!reused ? options.observeStat : undefined))?.(
						relative,
						captured.info,
						previous ? !!reused : undefined,
					);
					const children = captured.entries ?? [];
					const entry = reused ? prior.entry : captureWorkspaceStructureEntry(
						options.directories && captured.info.isDirectory() && !captured.entries ? { ...captured, entries: [] } : captured,
						[...excludes],
					);
					capturedEntries.set(relative, reused ? prior : { captured, entry });
					const moved =
						replaced ||
						(!!prior &&
							(captured.info.dev !== prior.captured.info.dev ||
								captured.info.ino !== prior.captured.info.ino)) ||
						(captured.info.isDirectory() &&
							!!changes?.unstable?.has(`${captured.info.dev}:${captured.info.ino}`));
					return { relative, entry, children, replaced: moved, subtree };
				},
				options.signal,
			);
			for (const item of captured) {
				if (!item) continue;
				const { relative, entry, children, replaced, subtree } = item;
				if (required && entry.kind === "file") {
					const uniqueInode = !entry.object || !seenFileInodes!.has(entry.object);
					if (entry.object) seenFileInodes!.add(entry.object);
					if (entry.size > required.maxFileBytes || (uniqueInode && (remainingBytes -= entry.size) < 0))
						throw new WorkspaceSizeLimit(capturedEntries, required.maxBytes);
				}
				entries.set(relative, entry);
				for (const child of children.sort((left, right) => left.name.localeCompare(right.name))) {
					if (excludes.has(child.name)) continue;
					if (files + 1 > maxFiles) {
						if (required) throw new WorkspaceSizeLimit();
						complete = false;
						if (options.failOnIncomplete) {
							pending.length = 0;
							break;
						}
						continue;
					}
					files++;
					if (options.visitEntry && !(await options.visitEntry(path.join(relative, child.name), child)))
						continue;
					pending.push({ relative: path.join(relative, child.name), replaced, subtree });
				}
			}
		}
		const admitted = this.versions?.admit?.(admission) !== false;
		complete &&= admitted;
		const internalLinks = !options.layered && options.internalLinks ? await options.internalLinks() : undefined;
		const snapshot = options.layered
			? { root: absoluteRoot, entries, complete }
			: workspaceStructureSnapshot(absoluteRoot, entries, complete, internalLinks, options.allowExternalLinks);
		if (required && !snapshot.complete) throw new Error("workspace snapshot exceeds configured limits");
		if (options.content && !required) {
			if (this.settledFiles.size > 0) {
				for (const relative of this.settledFiles.keys()) {
					if (entries.get(relative)?.kind !== "file") this.settledFiles.delete(relative);
				}
			}
			if (this.versions && this.ebpfFiles.size > 0) {
				let minCachedVersion: bigint | undefined;
				const cachedInputs: Array<{ readonly dev: bigint; readonly ino: bigint; readonly atime: boolean }> = [];
				const seenCached = new Set<string>();
				for (const [relative, entry] of this.ebpfFiles) {
					if (entries.get(relative)?.kind !== "file") {
						this.ebpfFiles.delete(relative);
						continue;
					}
					if (minCachedVersion === undefined || entry.version < minCachedVersion) minCachedVersion = entry.version;
					const key = `${entry.dev}:${entry.ino}`;
					if (!seenCached.has(key)) {
						seenCached.add(key);
						cachedInputs.push({ dev: entry.dev, ino: entry.ino, atime: false });
					}
				}
				if (this.ebpfFiles.size > 0) {
					const verified =
						minCachedVersion !== undefined ? this.versions.changes(minCachedVersion, cachedInputs) : undefined;
					if (!verified) {
						this.ebpfFiles.clear();
					} else {
						for (const [relative, entry] of this.ebpfFiles) {
							const key = `${entry.dev}:${entry.ino}`;
							if (verified.objects.has(key) || verified.unstable?.has(key)) this.ebpfFiles.delete(relative);
							else entry.version = verified.version;
						}
					}
				}
			}
		}
		const content = options.content
			? await captureWorkspaceContent(
					snapshot,
					undefined,
					async (relative, entry) => {
						options.signal?.throwIfAborted();
						const capturedInfo = capturedEntries.get(relative)!.captured;
						const takenAtMs = Date.now();
						const target = path.join(absoluteRoot, relative);
						const file = (
							await captureWorkspaceFile(
								target,
								capturedInfo,
								entry.size,
								view,
								options.content!.pool,
								options.content!.settledCache,
								inputs,
								options.signal,
							)
						).file;
						if (!required) {
							if (statChangeDigest(file.stat) !== entry.changeDigest) {
								this.settledFiles.delete(relative);
								this.ebpfFiles.delete(relative);
							} else if (settledFilesystemStat(file.stat, takenAtMs, target)) {
								this.ebpfFiles.delete(relative);
								if (this.settledFiles.has(relative) || this.settledFiles.size < maxFiles)
									this.settledFiles.set(relative, { changeDigest: entry.changeDigest, file });
							} else {
								this.settledFiles.delete(relative);
								if (
									admitted &&
									version !== undefined &&
									(this.ebpfFiles.has(relative) || this.ebpfFiles.size < maxFiles)
								)
									this.ebpfFiles.set(relative, {
										dev: file.stat.dev,
										ino: file.stat.ino,
										changeDigest: entry.changeDigest,
										version,
										file,
									});
							}
						}
						return file;
					},
					{
						...options.content,
						signal: options.signal,
						reuse: (relative, entry) => {
							const prior = previous?.get(relative);
							if (prior && capturedEntries.get(relative) === prior) {
								const prevFile = retained?.files.get(relative);
								if (prevFile && sameStructureEntry(entry, retained!.snapshot.entries.get(relative), "change"))
									return prevFile;
							}
							if (required) return undefined;
							const cached = this.settledFiles.get(relative);
							if (cached && cached.changeDigest === entry.changeDigest) return cached.file;
							const capturedInfo = capturedEntries.get(relative)!.captured;
							const ebpfCached = this.ebpfFiles.get(relative);
							if (
								ebpfCached &&
								ebpfCached.dev === capturedInfo.info.dev &&
								ebpfCached.ino === capturedInfo.info.ino &&
								ebpfCached.changeDigest === entry.changeDigest
							)
								return ebpfCached.file;
							return undefined;
						},
					},
				)
			: { snapshot, files: new Map<string, FileContentVersion | undefined>() };
		// Keep the starting epoch: writes during this walk are visited again on the next capture.
		// A temporarily busy writer cannot revoke the older observations of unrelated objects.
		if (!options.directories && snapshot.complete && version !== undefined)
			this.retained = {
				version,
				...content,
				entries: capturedEntries,
				objects: [
					...new Map(
						[...capturedEntries.values()].map(({ captured: { info } }) => [
							`${info.dev}:${info.ino}`,
							{ dev: info.dev, ino: info.ino },
						]),
					).values(),
				],
			};
		const partial = options.directories && [...capturedEntries.values()].some(
			({ captured }) => captured.info.isDirectory() && !captured.entries,
		);
		return { ...content, snapshot: partial ? { ...snapshot, complete: false } : snapshot, entries: capturedEntries };
		});
	}
}
/** Resolve namespace aliases in the same captured structure, including layered mutation frontiers. */
export function workspaceStructureSnapshot(
	root: string,
	entries: ReadonlyMap<string, WorkspaceStructureEntry>,
	complete: boolean,
	internalLinks?: ReadonlyMap<string, number>,
	allowExternalLinks = false,
	onUpdated?: (name: string) => void,
): WorkspaceStructureSnapshot {
	let mutableEntries: LayeredMap<string, WorkspaceStructureEntry> | undefined;
	const objects = new Map<string, [string, Extract<WorkspaceStructureEntry, { readonly kind: "file" }>][]>();
	for (const [name, entry] of entries) {
		if (entry.kind !== "file" || !entry.object) continue;
		const group = objects.get(entry.object);
		if (group) group.push([name, entry]);
		else objects.set(entry.object, [[name, entry]]);
	}
	for (const [object, group] of objects) {
		// A FUSE overlay reports each name's own link count: one below the names found sharing its object is stale, not a hidden name.
		let links = 0;
		for (const [, entry] of group) if (entry.links > links) links = entry.links;
		const internal = internalLinks?.get(object) ?? 0;
		const effectiveLinks = links - internal;
		if (effectiveLinks < 1) {
			complete = false;
			continue;
		}
		if (effectiveLinks < 2 && internal === 0) continue;
		const closedAliases = effectiveLinks === group.length;
		if (!closedAliases && (!allowExternalLinks || effectiveLinks < group.length)) complete = false;
		const aliases =
			effectiveLinks > 1 && closedAliases
				? Object.freeze(group.map(([name]) => path.join(root, name)).sort())
				: undefined;
		for (const [name, entry] of group) {
			const nextLinks = internal > 0 ? effectiveLinks : entry.links;
			const nextAliases = aliases ?? entry.aliases;
			if (
				nextLinks === entry.links &&
				(nextAliases === entry.aliases ||
					(nextAliases !== undefined &&
						entry.aliases !== undefined &&
						nextAliases.length === entry.aliases.length &&
						nextAliases.every((alias, idx) => alias === entry.aliases![idx])))
			)
				continue;
			(mutableEntries ??= LayeredMap.fork(entries)).set(name, {
				...entry,
				...(internal > 0 ? { links: effectiveLinks } : {}),
				...(aliases ? { aliases } : {}),
			});
			onUpdated?.(name);
		}
	}
	return Object.freeze({ root, entries: mutableEntries ? mutableEntries.compact() : entries, complete });
}
export function captureWorkspaceStructureEntry(
	{ info: stat, link: linkTarget, entries: children }: Awaited<ReturnType<typeof captureFilesystemEntry>>,
	excludeEntries: readonly string[] = [],
): WorkspaceStructureEntry {
	const change = {
		changeDigest: statChangeDigest(stat),
		changeTimeMs: statMilliseconds(stat, "ctime"),
	};
	if (stat.isSymbolicLink()) {
		return {
			kind: "symlink",
			target: linkTarget!,
			targetDigest: sha256Digest(linkTarget!),
			...change,
		};
	}
	if (stat.isDirectory()) {
		const excluded = new Set(excludeEntries);
		const entries = children!.filter((entry) => !excluded.has(entry.name));
		return {
			kind: "directory",
			observed: Object.fromEntries(
				FILESYSTEM_OBSERVATION_FIELDS.map((field) => [field, stat[field]]),
			) as FilesystemObservationEvidence,
			entriesDigest: directoryEntriesDigest(entries),
			metadataDigest: filesystemMetadataDigest(stat),
			...change,
			mode: Number(stat.mode & 511n),
			uid: Number(stat.uid),
			gid: Number(stat.gid),
		};
	}
	if (stat.isFile()) {
		return {
			kind: "file",
			metadataDigest: filesystemMetadataDigest(stat),
			...change,
			mode: process.platform === "win32" ? 0 : Number(stat.mode & 511n),
			size: Number(stat.size),
			links: Number(stat.nlink),
			object: `${stat.dev}:${stat.ino}`,
			modified: String(stat.mtimeNs),
			ownership: `${stat.uid}:${stat.gid}:${stat.mode & 3584n}`,
		};
	}
	return { kind: "unsupported", type: filesystemEntryType(stat), ...change };
}
/** Validated transaction changes, ordered for replay without copying or hashing their bytes. */
interface WorkspaceTransactionEffect {
	readonly logicalPath: string;
	readonly relativePath: string;
	readonly change:
		| (WorkspaceRegularDelta & {
				readonly kind?: "file";
		  })
		| {
				readonly kind: "directory";
				readonly before?: Extract<
					WorkspaceStructureEntry,
					{
						readonly kind: "directory";
					}
				>;
				readonly after?: Extract<
					WorkspaceStructureEntry,
					{
						readonly kind: "directory";
					}
				>;
		  }
		| {
				readonly kind: "symlink";
				readonly before?: Extract<
					WorkspaceStructureEntry,
					{
						readonly kind: "symlink";
					}
				>;
				readonly after?: Extract<
					WorkspaceStructureEntry,
					{
						readonly kind: "symlink";
					}
				>;
		  };
}
export interface WorkspaceTransactionDiff {
	readonly effects: readonly WorkspaceTransactionEffect[];
	readonly complete: boolean;
	readonly reason?: string;
}
/**
 * Join a content-addressed transaction delta with content-free inode snapshots. The delta is the
 * authority for regular-file bytes; the snapshots prove that no unsupported inode or metadata
 * transition was hidden by a content-only change detector.
 */
export function diffWorkspaceStructures(
	before: WorkspaceStructureSnapshot,
	after: WorkspaceStructureSnapshot,
	deltas: readonly WorkspaceRegularDelta[],
	projection: ExecutionPathProjection,
	knownChanges?: readonly string[],
): WorkspaceTransactionDiff {
	if (!before.complete || !after.complete) return { effects: [], complete: false, reason: "snapshot_limit" };
	if (before === after && deltas.length === 0) return { effects: Object.freeze([]), complete: true };
	const rootReason = changedRootMetadata(before.entries.get(""), after.entries.get(""));
	if (rootReason) return { effects: [], complete: false, reason: rootReason };
	const byPath = new Map<string, WorkspaceRegularDelta>();
	const neededObjects = new Set<string>();
	for (const delta of deltas) {
		const relativePath = path.normalize(delta.relativePath);
		if (
			!relativePath ||
			path.isAbsolute(relativePath) ||
			relativeFilesystemPath(".", relativePath) === undefined
		) {
			return {
				effects: [],
				complete: false,
				reason: `invalid_delta:${delta.relativePath}`,
			};
		}
		if (byPath.has(relativePath))
			return {
				effects: [],
				complete: false,
				reason: `duplicate_delta:${delta.relativePath}`,
			};
		byPath.set(relativePath, delta);
		const current = after.entries.get(relativePath);
		if (current?.kind === "file" && current.object) neededObjects.add(current.object);
	}
	const effects: WorkspaceTransactionEffect[] = [];
	const changedNames = new Set<string>(byPath.keys());
	if (knownChanges !== undefined) {
		for (const name of knownChanges) {
			if (name && before.entries.get(name) !== after.entries.get(name)) changedNames.add(name);
		}
	} else {
		forEachStructureDiff(before.entries, after.entries, (name) => {
			if (name) changedNames.add(name);
		});
	}
	if (changedNames.size === 0) return { effects: Object.freeze([]), complete: true };
	const names = [...changedNames].sort();
	const buildAnchors = (snapshot: WorkspaceStructureSnapshot) => {
		const result = new Map<string, string>();
		for (const [name, entry] of snapshot.entries) {
			if (!name || entry.kind !== "file" || !entry.object || !neededObjects.has(entry.object)) continue;
			const prev = result.get(entry.object);
			if (prev === undefined || name < prev) result.set(entry.object, name);
		}
		return result;
	};
	let originals: Map<string, string> | undefined;
	let results: Map<string, string> | undefined;
	for (const relativePath of names) {
		if (!relativePath) continue;
		const previous = before.entries.get(relativePath);
		const current = after.entries.get(relativePath);
		const delta = byPath.get(relativePath);
		if (delta) {
			const reason = regularDeltaFailure(relativePath, previous, current, delta);
			if (reason) return { effects: [], complete: false, reason };
			let change: WorkspaceRegularDelta =
				current?.kind === "file"
					? {
							...delta,
							afterModified: current.modified,
							afterAliases: (current.aliases ?? [path.join(after.root, relativePath)])
								.map((name) => projection.toLogical(name))
								.sort(),
						}
					: delta;
			if (previous?.kind === "file")
				change = {
					...change,
					aliases: (previous.aliases ?? [path.join(before.root, relativePath)])
						.map((name) => projection.toLogical(name))
						.sort(),
				};
			if (current?.kind === "file" && current.object) {
				originals ??= buildAnchors(before);
				results ??= buildAnchors(after);
				const original = originals.get(current.object);
				const anchor = original ?? results.get(current.object)!;
				if (original !== undefined || anchor !== relativePath) {
					if (!byPath.has(anchor))
						return {
							effects: [],
							complete: false,
							reason: `object_anchor_missing:${anchor}`,
						};
					change = {
						...change,
						object: {
							path: projection.toLogical(path.join(after.root, anchor)),
							before: original !== undefined,
						},
					};
				}
				const source = original === undefined ? undefined : before.entries.get(original);
				if (
					source?.kind === "file" &&
					(source.modified !== current.modified || !sameContent(byPath.get(anchor)!.before, delta.after))
				) {
					change = { ...change, operation: "write_contents" };
				}
			}
			effects.push({
				logicalPath: projection.toLogical(path.join(after.root, relativePath)),
				relativePath,
				change,
			});
			continue;
		}
		if (sameStructureEntry(previous, current)) continue;
		if (previous?.kind === "directory" || current?.kind === "directory") {
			if (previous?.kind === "directory" && current?.kind === "directory") {
				if (previous.metadataDigest !== current.metadataDigest) {
					return {
						effects: [],
						complete: false,
						reason: `unsupported_directory_metadata:${relativePath}`,
					};
				}
				continue;
			}
			const logicalPath = projection.toLogical(path.join(after.root, relativePath));
			if (previous === undefined && current?.kind === "directory") {
				effects.push({
					logicalPath,
					relativePath,
					change: { kind: "directory", after: current },
				});
				continue;
			}
			if (previous?.kind === "directory" && current === undefined) {
				effects.push({
					logicalPath,
					relativePath,
					change: { kind: "directory", before: previous },
				});
				continue;
			}
			return {
				effects: [],
				complete: false,
				reason: `unsupported_directory_type_change:${relativePath}`,
			};
		}
		if (previous?.kind === "symlink" || current?.kind === "symlink") {
			if (
				(previous !== undefined && previous.kind !== "symlink") ||
				(current !== undefined && current.kind !== "symlink")
			) {
				return {
					effects: [],
					complete: false,
					reason: `unsupported_symlink_type_change:${relativePath}`,
				};
			}
			effects.push({
				logicalPath: projection.toLogical(path.join(after.root, relativePath)),
				relativePath,
				change: {
					kind: "symlink",
					...(previous ? { before: previous } : {}),
					...(current ? { after: current } : {}),
				},
			});
			continue;
		}
		return {
			effects: [],
			complete: false,
			reason: `untracked_inode_transition:${relativePath}`,
		};
	}
	return {
		effects: Object.freeze(
			orderWorkspaceChanges(effects, (effect) => ({
				change: effect.change,
				depth: effect.relativePath.split(path.sep).filter(Boolean).length,
				key: effect.relativePath,
			})),
		),
		complete: true,
	};
}
function regularDeltaFailure(
	relativePath: string,
	previous: WorkspaceStructureEntry | undefined,
	current: WorkspaceStructureEntry | undefined,
	delta: WorkspaceRegularDelta,
): string | undefined {
	if (delta.before === undefined) {
		if (previous !== undefined) return `delta_before_missing:${relativePath}`;
	} else {
		if (previous?.kind !== "file") return `delta_before_type:${relativePath}`;
		if (previous.links > 1 && previous.aliases?.length !== previous.links)
			return `unproven_aliases:${relativePath}`;
		if (delta.beforeMode !== undefined && delta.beforeMode !== previous.mode)
			return `delta_before_mode:${relativePath}`;
		if (delta.before.byteLength !== previous.size) return `delta_before_size:${relativePath}`;
	}
	if (delta.after === undefined)
		return delta.before === undefined || current !== undefined
			? `delta_delete_shape:${relativePath}`
			: undefined;
	if (current?.kind !== "file") return `delta_after_type:${relativePath}`;
	if (previous?.kind === "file" && previous.ownership !== current.ownership)
		return `unsupported_file_ownership:${relativePath}`;
	if (current.links > 1 && current.aliases?.length !== current.links)
		return `unproven_aliases:${relativePath}`;
	if (delta.afterMode !== undefined && delta.afterMode !== current.mode)
		return `delta_after_mode:${relativePath}`;
	if (delta.after.byteLength !== current.size) return `delta_after_size:${relativePath}`;
}
export function snapshotDependency(
	logicalPath: string,
	entry: WorkspaceTreeEntry | undefined,
	parent: WorkspaceTreeEntry | undefined,
	role: Extract<
		DynamicDependency,
		{
			kind: "file";
		}
	>["role"] = "input",
	options: {
		readonly excludedEntries?: readonly string[];
		readonly parentExcludedEntries?: readonly string[];
		readonly listed?: boolean;
	} = {},
): DynamicDependency | undefined {
	if (!entry) {
		return {
			kind: "absence",
			path: logicalPath,
			...(parent?.kind === "directory" ? { parentEntriesDigest: parent.entriesDigest } : {}),
			...(parent?.kind === "directory" && options.parentExcludedEntries?.length
				? {
						parentExcludedEntries: Object.freeze([...options.parentExcludedEntries].sort()),
					}
				: {}),
		};
	}
	switch (entry.kind) {
		case "file":
			return {
				kind: "file",
				path: logicalPath,
				role,
				contentDigest: entry.digest,
				metadataDigest: entry.metadataDigest,
				...(entry.aliases ? { aliases: entry.aliases } : {}),
			};
		case "directory":
			if (options.listed === false)
				return {
					kind: "directory",
					path: logicalPath,
					metadataDigest: entry.metadataDigest,
				};
			return {
				kind: "directory",
				path: logicalPath,
				entriesDigest: entry.entriesDigest,
				metadataDigest: entry.metadataDigest,
				...(options.excludedEntries?.length
					? {
							excludedEntries: Object.freeze([...options.excludedEntries].sort()),
						}
					: {}),
			};
		case "symlink":
			return {
				kind: "symlink",
				path: logicalPath,
				target: entry.target,
				targetDigest: entry.targetDigest,
			};
		case "unsupported":
			return undefined;
	}
}
const STRUCTURE_IDENTITY_FIELDS = {
	file: ["size", "metadataDigest", "object"],
	directory: ["entriesDigest", "metadataDigest"],
	symlink: ["targetDigest"],
	unsupported: ["type"],
} satisfies {
	[Kind in WorkspaceStructureEntry["kind"]]: readonly (keyof Extract<
		WorkspaceStructureEntry,
		{
			kind: Kind;
		}
	>)[];
};
export function sameStructureEntry(
	left: WorkspaceStructureEntry | undefined,
	right: WorkspaceStructureEntry | undefined,
	identity: "semantic" | "change" = "semantic",
): boolean {
	if (left === right) return true;
	if (!left || !right || left.kind !== right.kind) return false;
	return (
		(identity === "change"
			? left.changeDigest === right.changeDigest
			: STRUCTURE_IDENTITY_FIELDS[left.kind].every(
					(field) => Reflect.get(left, field) === Reflect.get(right, field),
				)) &&
		(left.kind !== "file" ||
			workspaceAliasIdentity(left.aliases) === workspaceAliasIdentity((right as typeof left).aliases))
	);
}
function changedRootMetadata(
	before: WorkspaceStructureEntry | undefined,
	after: WorkspaceStructureEntry | undefined,
): string | undefined {
	if (before?.kind !== "directory" || after?.kind !== "directory")
		return "unsupported_workspace_root_transition";
	return before.metadataDigest === after.metadataDigest ? undefined : "unsupported_workspace_root_metadata";
}
export function directoryEntriesDigest(
	entries: readonly (FilesystemTypeEvidence & {
		readonly name: string;
	})[],
): Sha256Digest {
	return digestObject(entries.map((entry) => `${filesystemEntryType(entry)}\0${entry.name}`).sort());
}
/** Kernel-maintained identity/change fields detect writes without making timestamps replay semantics. */
function statMilliseconds(stat: Stats | BigIntStats, field: "ctime" | "mtime"): number {
	const ns = (stat as BigIntStats)[`${field}Ns`];
	if (ns === undefined) return Number(stat[`${field}Ms`]);
	const remainder = ((ns % 1000000000n) + 1000000000n) % 1000000000n;
	return Number((ns - remainder) / 1000000000n) * 1000 + Number(remainder) / 1000000;
}
function statChangeDigestSuffix(
	stat: Stats | BigIntStats,
	overrides?: { readonly ino?: bigint | number; readonly nlink?: bigint | number },
): string {
	const ctime = "ctimeNs" in stat ? stat.ctimeNs : statMilliseconds(stat, "ctime");
	const mtime = "mtimeNs" in stat ? stat.mtimeNs : statMilliseconds(stat, "mtime");
	return `:${overrides?.ino ?? stat.ino}:${ctime}:${mtime}:${stat.mode}:${stat.size}:${overrides?.nlink ?? stat.nlink}:${filesystemModeType(stat.mode)}`;
}
export function statChangeDigest(
	stat: Stats | BigIntStats,
	overrides?: { readonly dev?: bigint | number; readonly ino?: bigint | number; readonly nlink?: bigint | number },
): string {
	return `${overrides?.dev ?? stat.dev}${statChangeDigestSuffix(stat, overrides)}`;
}
interface SandboxChangeTarget {
	readonly root: string;
	readonly target: string;
	readonly resource: string;
	/** Explicit isolated mount root authorizing commit under a path excluded from workspace snapshots. */
	readonly authorizedMountRoot?: string;
	/** Validate captured file bytes or directory existence in the same lock, without writing. */
	readonly validationOnly?: true;
	/** Successful access checks on existing inputs must still hold at adoption. */
	readonly accessMode?: number;
}
export interface SandboxFileChange extends SandboxChangeTarget, Omit<WorkspaceRegularDelta, "relativePath"> {
	readonly kind?: "file";
}
export type SandboxDirectoryState = import("./workspace-sandbox.ts").WorkspaceDirectoryState;
export interface SandboxDirectoryChange extends SandboxChangeTarget {
	readonly kind: "directory";
	/** A native mkdir inherits the caller's policy. A private copy-up reproduces the recorded mode. */
	readonly operation?: "mkdir" | "copy_up";
	readonly before?: SandboxDirectoryState;
	readonly after?: SandboxDirectoryState;
}
export interface SandboxSymlinkState {
	readonly target: string;
	readonly targetDigest: Sha256Digest;
}
export interface SandboxSymlinkChange extends SandboxChangeTarget {
	readonly kind: "symlink";
	readonly before?: SandboxSymlinkState;
	readonly after?: SandboxSymlinkState;
}
export type SandboxWorkspaceChange = SandboxFileChange | SandboxDirectoryChange | SandboxSymlinkChange;
function isSandboxFileChange(change: SandboxWorkspaceChange): change is SandboxFileChange {
	return change.kind !== "directory" && change.kind !== "symlink";
}
interface RegularFileState {
	readonly content: ContentVersion;
	readonly mode: number;
	readonly identity?: BigIntStats;
	readonly settled?: string;
}
export interface SandboxExecutionDelta {
	readonly output: ToolSettlement;
	readonly changes: readonly SandboxWorkspaceChange[];
}
export interface WorkspaceExecutionSnapshot extends SandboxExecutionDelta {
	readonly readInputs?: WorldBranch<ToolSettlement> & {
		readonly inputsOnly: true;
	};
	readonly executionMetrics: WorldExecutionMetrics;
	readonly dispose?: () => Promise<void>;
}
export type WorkspaceSandboxDriver = "auto" | "thinkfs" | "overlayfs" | "in_memory";
export interface WorkspaceSandboxOptions extends LinuxOverlayfsOptions, ThinkfsCapabilityOptions {
	readonly inputs?: ResourceObjectInputs;
	/** Whether the captured branch can pass Actor adoption under current policy. */
	readonly adoptable?: boolean;
	/** Auto uses an immutable CAS snapshot unless a trace-guarded runtime explicitly qualifies a COW driver. */
	readonly driver?: WorkspaceSandboxDriver;
	/** Root edits and writes run in memory over the workspace itself (default); false always allocates a private workspace. */
	readonly inPlaceMutations?: boolean;
	/** OverlayFS layers over the workspace itself rather than a snapshot, so its files keep their own times and inodes. */
	readonly liveLower?: boolean;
	/** Preserve lower hardlink copy-up sharing upfront (slower mount on workspaces containing hardlinks). */
	readonly preserveHardlinks?: boolean;
	/** Optional cancellation signal propagated through snapshot capture, materialization, and metadata setup. */
	readonly signal?: AbortSignal;
}
export interface SandboxWorkspaceContext {
	readonly contents?: ContentChunkPool;
	readonly sourceRoot: string;
	readonly sandboxRoot: string;
	readonly processRoot: string;
	readonly baselineFile?: (relative: string) => FileContentVersion | undefined;
	readonly checkpointModified?: () => Iterable<string>;
	/** A traced private read may discover a directory needed by a fresh isolated attempt. */
	readonly processCoverage?: {
		readonly covers: (relative: string, listed: boolean) => boolean;
		readonly observeWrite: () => void;
		readonly plan: () => Exclude<WorkspaceRetryPlan, { readonly kind: "unrecoverable" }> | undefined;
	};
	/** Native metadata for pinned snapshot objects; shared by every process in this private workspace. */
	readonly metadataImage?: string;
	/** Mount policy used to project source access times; adoption must revalidate it. */
	readonly metadataMounts?: string;
	readonly projectMetadata?: (stat: FilesystemObservationEvidence, physicalPath?: string) => FilesystemObservationEvidence;
	/** Return this branch's frozen projected source stat for a workspace-relative path (never mutable shared liveOriginal). */
	readonly frozenProjectedSourceStat?: (relative: string, follow: boolean) => BigIntStats | undefined;
	/** Map an unmodified live-overlay regular-file stat back to its host lower-inode stat. */
	readonly liveSourceIdentity?: (stat: BigIntStats) => BigIntStats | undefined;
	/** True when this workspace reads an immutable frozen baseline (ThinkFS) rather than live host lower files. */
	readonly hasFrozenBaseline?: boolean;
	/** Host baseline stats captured when mounting a live lower view, keyed by normalized relative path. */
	readonly liveOriginal?: ReadonlyMap<string, BigIntStats>;
	/** Root entry names owned by the isolation substrate and invisible to effect observation. */
	readonly observationExcludes: readonly string[];
	/** Driver-native content-free structure view shared by outer and nested process observers. */
	readonly structure: WorkspaceStructureDriver;
	/** Content-addressed mutation intervals, independent of any process or tool implementation. */
	readonly transactions: WorkspaceTransactionDriver;
	/** Capture named object/namespace transitions omitted by a content-only change index. */
	readonly captureChanges?: (frontier: readonly string[]) => Promise<readonly SandboxFileChange[]>;
	/** Monotonic source-baseline generation ID used to scope metadata projection refreshes to the same generation. */
	readonly baselineId?: number;
	/** Source notifications since this fork's baseline; lookup hints, never freshness authority. */
	readonly sourceChanges?: (options?: { readonly includeExcluded?: boolean; readonly afterEpoch?: number }) => ResourceChangeSet;
}
/** Storage remains pinned by its allocator; only the observation owner reconstructs its journal. */
export interface SandboxWorkspaceObservation {
	readonly id: string;
	readonly sourceRoot: string;
	readonly sandboxRoot: string;
	readonly processRoot: string;
	readonly baseline: WorkspaceContentSnapshot;
	readonly baselineFrontier: Map<string, RegularFileState | undefined>;
	readonly sourceDevice: bigint;
	readonly initialStructure: WorkspaceStructureSnapshot;
	readonly liveLower?: boolean;
	readonly liveOriginal?: ReadonlyMap<string, BigIntStats>;
	readonly thinkfsBaseline?: {
		readonly generation: ThinkfsBaselineGeneration;
		readonly cache: ThinkfsBaselineProofCache;
	};
	readonly metadata?: Awaited<ReturnType<typeof preserveSnapshotMetadata>> | Awaited<ReturnType<typeof preserveLiveOverlayMetadata>>;
	readonly modes?: ReadonlyMap<string, number>;
	readonly liveBase?: WorkspaceStructureSnapshot;
	readonly overlay?: {
		readonly upperRoot: string;
		readonly device: string;
		readonly baseline: WorkspaceStructureSnapshot;
		readonly preserveHardlinks?: boolean;
		readonly createDeltaTracker?: () => ThinkfsDeltaTracker;
	};
	readonly clock: {
		readonly path: string;
		readonly links: 0 | 1;
		readonly roots: readonly string[];
	};
	readonly hints: ResourceChangeSet;
}
interface WorkspaceObservation extends SandboxWorkspaceContext, SandboxWorkspaceObservation {
	readonly readBase: (resource: string, maxBytes?: number) => Promise<RegularFileState | undefined>;
}

interface ThinkfsBaselineProofCache {
	readonly original: ReadonlyMap<string, BigIntStats>;
	readonly baselineSnapshot: WorkspaceStructureSnapshot;
	readonly unlistedEntries: Map<string, Promise<WorkspaceStructureEntry | undefined>>;
	readonly listedEntries: Map<string, Promise<WorkspaceStructureEntry | undefined>>;
	readonly fileDigests: Map<string, Promise<Sha256Digest | undefined>>;
}

function createThinkfsBaselineProofCache(
	original: ReadonlyMap<string, BigIntStats>,
	baselineSnapshot: WorkspaceStructureSnapshot,
): ThinkfsBaselineProofCache {
	return {
		original,
		baselineSnapshot,
		unlistedEntries: new Map(),
		listedEntries: new Map(),
		fileDigests: new Map(),
	};
}

const thinkfsSnapshotTouched = new WeakMap<
	ReadonlyMap<string, WorkspaceStructureEntry>,
	{ readonly firstTouchedEpoch: ReadonlyMap<string, number>; readonly epoch: number }
>();

function isThinkfsSnapshotTouched(snapshot: WorkspaceStructureSnapshot, resource: string): boolean {
	const state = thinkfsSnapshotTouched.get(snapshot.entries);
	if (!state) return false;
	const touchedAt = state.firstTouchedEpoch.get(resource);
	return touchedAt !== undefined && touchedAt <= state.epoch;
}

function sameNonInodeFileMetadata(left: BigIntStats, right: BigIntStats): boolean {
	return (
		left.isFile() &&
		right.isFile() &&
		left.mode === right.mode &&
		left.uid === right.uid &&
		left.gid === right.gid &&
		left.size === right.size &&
		left.mtimeNs === right.mtimeNs &&
		left.ctimeNs === right.ctimeNs
	);
}

function normalizeFrozenBaselinePath(resource: string): string {
	const normalized = resource ? slash(resource) : "";
	if (normalized.startsWith("/") || normalized.split("/").includes("..")) {
		throw new Error(`workspace baseline path escapes frozen root: ${resource}`);
	}
	return normalized === "." ? "" : normalized;
}

function proveThinkfsBaselineEntry(
	generation: ThinkfsBaselineGeneration,
	cache: ThinkfsBaselineProofCache,
	resource: string,
	listed: boolean,
): Promise<WorkspaceStructureEntry | undefined> {
	const norm = normalizeFrozenBaselinePath(resource);
	const existing = listed
		? cache.listedEntries.get(norm)
		: (cache.listedEntries.get(norm) ?? cache.unlistedEntries.get(norm));
	if (existing) return existing;
	const map = listed ? cache.listedEntries : cache.unlistedEntries;
	const pending = (async (): Promise<WorkspaceStructureEntry | undefined> => {
		if (listed) {
			const priorUnlisted = cache.unlistedEntries.get(norm);
			if (priorUnlisted) {
				const resolved = await priorUnlisted;
				if (!resolved || resolved.kind !== "directory") return resolved;
			}
		}
		if (norm) {
			const sep = norm.lastIndexOf("/");
			const parent = sep >= 0 ? norm.slice(0, sep) : "";
			const parentEntry = await proveThinkfsBaselineEntry(generation, cache, parent, false);
			if (!parentEntry) return undefined;
			if (parentEntry.kind === "symlink") {
				throw new Error(`workspace baseline path traverses symlink: ${resource}`);
			}
			if (parentEntry.kind !== "directory") return undefined;
		}
		return generation.withFrozenRoot(async (frozen) => {
			const target = norm ? path.join(frozen.root, norm) : frozen.root;
			let captured: Awaited<ReturnType<typeof captureFilesystemEntry>>;
			try {
				captured = await captureFilesystemEntry(target, listed ? "directory" : undefined);
			} catch (error) {
				if (isMissing(error) || hasErrorCode(error, "ENOTDIR")) return undefined;
				throw error;
			}
			if (captured.info.dev !== frozen.dev) {
				throw new Error(`ThinkFS frozen baseline mount mismatch: ${resource}`);
			}
			const stat = captured.info;
			if (stat.isDirectory()) {
				const excludes = norm ? [] : speculativeConfig().filesystem.excludes;
				return listed
					? captureWorkspaceStructureEntry(captured, excludes)
					: {
							kind: "directory",
							observed: Object.fromEntries(
								FILESYSTEM_OBSERVATION_FIELDS.map((field) => [field, stat[field]]),
							) as FilesystemObservationEvidence,
							entriesDigest: "" as Sha256Digest,
							metadataDigest: filesystemMetadataDigest(stat),
							changeDigest: statChangeDigest(stat),
							changeTimeMs: statMilliseconds(stat, "ctime"),
							mode: Number(stat.mode & 511n),
							uid: Number(stat.uid),
							gid: Number(stat.gid),
						};
			}
			if (stat.isFile()) {
				const base = captureWorkspaceStructureEntry(captured) as Extract<WorkspaceStructureEntry, { kind: "file" }>;
				const observed = Object.fromEntries(
					FILESYSTEM_OBSERVATION_FIELDS.map((field) => [field, stat[field]]),
				) as FilesystemObservationEvidence;
				let entry: Extract<WorkspaceStructureEntry, { kind: "file" }> = { ...base, observed };
				const hostStat = cache.original.get(norm);
				const synth = cache.baselineSnapshot.entries.get(norm);
				if (
					stat.nlink === 1n &&
					hostStat &&
					hostStat.nlink > 1n &&
					stat.ino !== hostStat.ino &&
					sameNonInodeFileMetadata(stat, hostStat) &&
					synth?.kind === "file" &&
					synth.links === Number(hostStat.nlink) &&
					synth.aliases?.length === synth.links
				) {
					let allSiblingsMatch = true;
					for (const alias of synth.aliases) {
						const relAlias = relativeFilesystemPath(cache.baselineSnapshot.root, alias);
						if (!relAlias) {
							allSiblingsMatch = false;
							break;
						}
						const normAlias = normalizeFrozenBaselinePath(relAlias);
						const aliasSep = normAlias.lastIndexOf("/");
						const aliasParent = aliasSep >= 0 ? normAlias.slice(0, aliasSep) : "";
						const aliasParentEntry = await proveThinkfsBaselineEntry(generation, cache, aliasParent, false);
						if (aliasParentEntry?.kind !== "directory") {
							allSiblingsMatch = false;
							break;
						}
						try {
							const sib = lstatSync(path.join(frozen.root, normAlias), { bigint: true });
							if (sib.dev !== frozen.dev) {
								throw new Error(`ThinkFS frozen baseline mount mismatch: ${relAlias}`);
							}
							if (!sameNonInodeFileMetadata(sib, hostStat)) {
								allSiblingsMatch = false;
								break;
							}
						} catch (error) {
							if (!isMissing(error) && !hasErrorCode(error, "ENOTDIR")) throw error;
							allSiblingsMatch = false;
							break;
						}
					}
					if (allSiblingsMatch) {
						entry = {
							...entry,
							links: synth.links,
							aliases: synth.aliases,
							metadataDigest: synth.metadataDigest,
						};
					}
				}
				return entry;
			}
			return captureWorkspaceStructureEntry(captured);
		});
	})().catch((error) => {
		if (map.get(norm) === pending) map.delete(norm);
		throw error;
	});
	map.set(norm, pending);
	return pending;
}

function proveThinkfsBaselineDigest(
	generation: ThinkfsBaselineGeneration,
	cache: ThinkfsBaselineProofCache,
	resource: string,
): Promise<Sha256Digest | undefined> {
	const norm = normalizeFrozenBaselinePath(resource);
	const existing = cache.fileDigests.get(norm);
	if (existing) return existing;
	const pending = (async (): Promise<Sha256Digest | undefined> => {
		const entry = await proveThinkfsBaselineEntry(generation, cache, norm, false);
		if (!entry || entry.kind !== "file") return undefined;
		return generation.withFrozenRoot(async (frozen) => {
			const captured = await captureFileDigest(
				path.join(frozen.root, norm),
				speculativeConfig().filesystem.maxTreeBytes,
				undefined,
				true,
			);
			if (captured.stat.dev !== frozen.dev) {
				throw new Error(`ThinkFS frozen baseline mount mismatch: ${resource}`);
			}
			return `sha256:${captured.hash}` as Sha256Digest;
		});
	})().catch((error) => {
		if (cache.fileDigests.get(norm) === pending) cache.fileDigests.delete(norm);
		throw error;
	});
	cache.fileDigests.set(norm, pending);
	return pending;
}

async function readThinkfsBaselineFile(
	generation: ThinkfsBaselineGeneration,
	cache: ThinkfsBaselineProofCache,
	resource: string,
	maxBytes: number,
	contents?: ContentChunkPool,
): Promise<RegularFileState | undefined> {
	const norm = normalizeFrozenBaselinePath(resource);
	const entry = await proveThinkfsBaselineEntry(generation, cache, norm, false);
	if (!entry || entry.kind !== "file") return undefined;
	if (entry.size > maxBytes) throw new Error("workspace input exceeds capture limit");
	return generation.withFrozenRoot(async (frozen) => {
		const state = await readRegularState(path.join(frozen.root, norm), maxBytes, undefined, contents);
		if (state && state.identity?.dev !== frozen.dev) {
			throw new Error(`ThinkFS frozen baseline mount mismatch: ${resource}`);
		}
		// Only authorize a host beforeIdentity when that exact host inode already has a settled digest matching these bytes.
		const hostStat = cache.original.get(norm);
		const cachedHost =
			state?.content && hostStat
				? cachedCapture(hostStat, path.join(generation.sourceRoot, norm))
				: undefined;
		const digest =
			state?.content && (!cache.fileDigests.has(norm) || cachedHost)
				? contentDigest(state.content)
				: undefined;
		if (digest && !cache.fileDigests.has(norm)) {
			cache.fileDigests.set(norm, Promise.resolve(digest));
		}
		const settled =
			cachedHost &&
			cachedHost.bytesRead === state!.content.byteLength &&
			`sha256:${cachedHost.hash}` === digest
				? fileIdentity(hostStat!)
				: undefined;
		return state && settled ? { ...state, settled } : state;
	});
}
function createWorkspaceObservation(
	data: SandboxWorkspaceObservation,
	sourceChanges: (options?: { readonly includeExcluded?: boolean; readonly afterEpoch?: number }) => ResourceChangeSet,
	contents?: ContentChunkPool,
): WorkspaceObservation {
	let workspace!: WorkspaceObservation;
	const readBase = async (resource: string, maxBytes: number) => {
		if (data.thinkfsBaseline) {
			return readThinkfsBaselineFile(
				data.thinkfsBaseline.generation,
				data.thinkfsBaseline.cache,
				resource,
				maxBytes,
				contents,
			);
		}
		const file = data.baseline.files.get(resource);
		if (file) {
			if (file.content.byteLength > maxBytes) throw new Error("workspace input exceeds capture limit");
			return {
				content: file.content,
				mode: process.platform === "win32" ? 0 : Number(file.stat.mode & 511n),
				identity: file.stat,
			};
		}
		if (!data.liveLower || !data.liveOriginal) return undefined;
		const expected = data.liveOriginal.get(resource);
		if (!expected || !expected.isFile()) return undefined;
		if (expected.size > BigInt(maxBytes)) throw new Error("workspace input exceeds capture limit");
		const hostPath = path.join(data.sourceRoot, resource);
		const takenAtMs = Date.now();
		const state = await readRegularState(hostPath, maxBytes, undefined, contents);
		if (
			!state?.identity ||
			state.identity.dev !== expected.dev ||
			state.identity.ino !== expected.ino ||
			state.identity.size !== expected.size ||
			state.identity.mtimeNs !== expected.mtimeNs ||
			state.identity.ctimeNs !== expected.ctimeNs
		)
			throw new Error("workspace baseline changed during execution");
		const settled = settledFilesystemStat(state.identity, takenAtMs, hostPath)
			? fileIdentity(state.identity)
			: undefined;
		return settled ? { ...state, settled } : state;
	};
	const versions =
		contents && sharedWalk((resource: string) => readBase(resource, contents.limits.maxLogicalBytes));
	let retainedStructure: (() => Promise<WorkspaceStructureSnapshot>) | undefined;
	const structure: WorkspaceStructureDriver = {
		capture: () => retainedStructure?.() ?? captureSandboxStructure(data),
		retain: (versions) => {
			versions.watch(data.overlay ? data.clock.roots : [data.sandboxRoot]);
			const retained = new WorkspaceStructureCapture(
				data.sandboxRoot,
				{
					maxFiles: speculativeConfig().filesystem.maxTreeEntries,
					exclude: speculativeConfig().filesystem.excludes,
				},
				versions,
			);
			let baselineIndexCache: ThinkfsJournalBaselineIndex | null | undefined;
			const getBaselineIndex = (): ThinkfsJournalBaselineIndex | undefined => {
				if (baselineIndexCache !== undefined) return baselineIndexCache ?? undefined;
				baselineIndexCache = null;
				const { liveOriginal, metadata } = data;
				const pins = metadata?.pinnedByResource;
				const binding = metadata && "journalBinding" in metadata ? metadata.journalBinding : undefined;
				if (!liveOriginal || (!pins && !binding)) return undefined;
				const byHostIno = new Map<bigint, { paths: string[]; isDir: boolean; sourceIno: bigint }>();
				for (const [rel, st] of liveOriginal) {
					const ino = pins
						? pins.get(rel)?.ino
						: rel ? binding?.rows.get(rel)?.physical.ino ?? st.ino : binding?.rootIno;
					if (ino === undefined) return undefined;
					const existing = byHostIno.get(ino);
					if (!existing) byHostIno.set(ino, { paths: [slash(rel)], isDir: st.isDirectory(), sourceIno: st.ino });
					else if (existing.sourceIno === st.ino && existing.isDir === st.isDirectory()) existing.paths.push(slash(rel));
					else return undefined;
				}
				return (baselineIndexCache = { byHostIno });
			};
			const overlay =
				data.overlay &&
				(data.overlay.createDeltaTracker
					? createThinkfsStructureCapture(
							data.sandboxRoot,
							data.overlay,
							data.overlay.createDeltaTracker,
							versions,
							getBaselineIndex,
							Boolean(data.liveLower),
						)
					: createOverlayStructureCapture(data.sandboxRoot, data.overlay, versions, Boolean(data.liveLower)));
			const capture = overlay ?? (() => retained.capture());
			retainedStructure = capture;
			return () => {
				retained.clear();
				if (retainedStructure === capture) retainedStructure = undefined;
			};
		},
	};
	let transactionDriver: Promise<WorkspaceTransactionDriver> | undefined;
	let disposal: Promise<void> | undefined;
	const excludedHostStats = data.overlay?.createDeltaTracker ? new Map<string, BigIntStats | null>() : undefined;
	const overlayDevId = data.overlay ? BigInt(data.overlay.device) : undefined;
	const resolveExcludedRow = (
		stat: FilesystemObservationEvidence,
		physicalPath: string | undefined,
	): [BigIntStats, BigIntStats, number] | undefined => {
		if (!excludedHostStats || !physicalPath || stat.dev !== overlayDevId) return undefined;
		const rel = relativeFilesystemPath(data.sandboxRoot, physicalPath);
		if (rel === undefined) return undefined;
		let hostStat = excludedHostStats.get(rel);
		if (hostStat === undefined) {
			try {
				hostStat = lstatSync(path.join(data.sourceRoot, rel), { bigint: true });
			} catch {
				hostStat = null;
			}
			excludedHostStats.set(rel, hostStat);
		}
		if (!hostStat) return undefined;
		if (
			hostStat.ino !== stat.ino ||
			hostStat.mtimeNs !== stat.mtimeNs ||
			hostStat.ctimeNs !== stat.ctimeNs ||
			filesystemModeType(hostStat.mode) !== filesystemModeType(stat.mode) ||
			(hostStat.isFile() && hostStat.size !== stat.size)
		)
			return undefined;
		const physical = overlayPhysicalStats(hostStat, hostStat.isFile() ? 1n : hostStat.nlink, true);
		return [{ ...physical, dev: overlayDevId! } as BigIntStats, hostStat, 0];
	};
	workspace = {
		...data,
		contents,
		structure,
		baselineFile: (relative) => data.baseline.files.get(relative),
		checkpointModified: () => data.baselineFrontier.keys(),
		transactions: {
			begin: async (options) => {
				if (!disposal) {
					const driver = await (transactionDriver ??= createWorkspaceTransactionDriver(workspace));
					if (!disposal) return driver.begin(options);
				}
				await disposal;
				throw new Error("workspace transaction driver is disposed");
			},
			dispose: () => {
				if (!disposal) {
					const pending = transactionDriver;
					transactionDriver = undefined;
					disposal = pending ? pending.then((driver) => driver.dispose()) : Promise.resolve();
				}
				return disposal;
			},
		},
		sourceChanges,
		observationExcludes: speculativeConfig().filesystem.excludes,
		metadataImage: data.metadata?.image,
		metadataMounts: data.metadata?.mounts,
		projectMetadata: (stat: FilesystemObservationEvidence, physicalPath?: string): FilesystemObservationEvidence => {
			const row =
				(data.metadata && "lookupMapping" in data.metadata
					? data.metadata.lookupMapping(stat)
					: data.metadata?.mappings.get(`${stat.dev}:${stat.ino}`)) ??
				resolveExcludedRow(stat, physicalPath);
			if (!row) return { ...stat, dev: data.sourceDevice };
			const [physical, source, atimePolicy] = row;
			const links = source.nlink + stat.nlink - physical.nlink;
			const unchanged =
				stat.size === physical.size && stat.mtimeNs === physical.mtimeNs && stat.ctimeNs === physical.ctimeNs;
			// Copying gives an object a new ctime, which can spuriously trigger relatime on its first read.
			const copiedAccess =
				unchanged &&
				stat.atimeNs > physical.atimeNs &&
				(atimePolicy === 1 ||
					(atimePolicy === 2 &&
						source.atimeNs > source.mtimeNs &&
						source.atimeNs > source.ctimeNs &&
						stat.atimeNs / NS_PER_SECOND_BIGINT - source.atimeNs / NS_PER_SECOND_BIGINT < RELATIME_DAY_SECONDS));
			return {
				dev: data.sourceDevice,
				ino: source.ino,
				mode: stat.mode === physical.mode ? source.mode : stat.mode,
				nlink: links < 0n ? 0n : links,
				uid: stat.uid === physical.uid ? source.uid : stat.uid,
				gid: stat.gid === physical.gid ? source.gid : stat.gid,
				rdev: stat.rdev === physical.rdev ? source.rdev : stat.rdev,
				size: stat.size === physical.size ? source.size : stat.size,
				blksize: stat.blksize === physical.blksize ? source.blksize : stat.blksize,
				blocks: stat.blocks === physical.blocks && unchanged ? source.blocks : stat.blocks,
				atimeNs:
					stat.atimeNs === physical.atimeNs ||
					copiedAccess ||
					(unchanged && stat.atimeNs < physical.atimeNs)
						? source.atimeNs
						: stat.atimeNs,
				mtimeNs: stat.mtimeNs === physical.mtimeNs ? source.mtimeNs : stat.mtimeNs,
				ctimeNs: stat.ctimeNs === physical.ctimeNs ? source.ctimeNs : stat.ctimeNs,
			};
		},
		frozenProjectedSourceStat: data.metadata
			? (relative: string, follow: boolean): BigIntStats | undefined => {
					const baselineInfo = data.baseline.entries?.get(relative)?.captured.info;
					if (!baselineInfo || (follow && baselineInfo.isSymbolicLink())) return undefined;
					if ("frozenSourceByIno" in data.metadata!) {
						return data.metadata!.frozenSourceByIno(baselineInfo.ino, relative === "");
					}
					return data.metadata!.frozenSources?.get(relative);
				}
			: undefined,
		liveSourceIdentity: data.liveLower
			? (stat: BigIntStats): BigIntStats | undefined => {
					if (!stat.isFile()) return undefined;
					const row =
						data.metadata && "lookupMapping" in data.metadata
							? data.metadata.lookupMapping(stat)
							: data.metadata?.mappings.get(`${stat.dev}:${stat.ino}`);
					if (!row) return undefined;
					const [physical, source] = row;
					return stat.size === physical.size &&
						stat.mtimeNs === physical.mtimeNs &&
						stat.ctimeNs === physical.ctimeNs &&
						source.isFile()
						? source
						: undefined;
				}
			: undefined,
		hasFrozenBaseline: Boolean(data.thinkfsBaseline),
		captureChanges: (frontier: readonly string[]) => collectSandboxChanges(workspace, frontier),
		readBase: async (
			resource: string,
			maxBytes = contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes,
		) => {
			const state = await (versions ? versions(resource) : readBase(resource, maxBytes));
			if (state && state.content.byteLength > maxBytes)
				throw new Error("workspace input exceeds capture limit");
			const mode = data.liveBase
				? undefined
				: (data.metadata?.modes.get(slash(resource)) ?? data.modes?.get(slash(resource)));
			return state && mode !== undefined ? { ...state, mode } : state;
		},
	};
	return workspace;
}
async function captureSandboxStructure(
	data: Pick<SandboxWorkspaceObservation, "sandboxRoot" | "overlay" | "clock" | "liveLower">,
	fence = false,
	signal?: AbortSignal,
	view?: FilesystemReadView,
): Promise<WorkspaceStructureSnapshot> {
	signal?.throwIfAborted();
	const snapshot = await (data.overlay
		? data.overlay.createDeltaTracker
			? createThinkfsStructureCapture(
					data.sandboxRoot,
					data.overlay,
					data.overlay.createDeltaTracker,
					undefined,
					undefined,
					Boolean(data.liveLower),
				)()
			: createOverlayStructureCapture(data.sandboxRoot, data.overlay, undefined, Boolean(data.liveLower))()
		: captureWorkspaceStructure(data.sandboxRoot, {
				maxFiles: speculativeConfig().filesystem.maxTreeEntries,
				exclude: speculativeConfig().filesystem.excludes,
				allowExternalLinks: Boolean(data.liveLower),
				signal,
				view,
			}));
	signal?.throwIfAborted();
	if (fence) {
		const clock = await openWorkspaceChangeClock(data);
		try {
			await advanceWorkspaceChangeClock(clock, snapshot);
		} finally {
			await clock.handle.close();
		}
	}
	return snapshot;
}
async function openWorkspaceChangeClock({
	sandboxRoot,
	clock,
}: Pick<SandboxWorkspaceObservation, "sandboxRoot" | "clock">) {
	const handle = await (clock.links === 0
		? openAnonymousFilesystemFile(clock.path)
		: open(clock.path, fsConstants.O_WRONLY | fsConstants.O_CREAT | (fsConstants.O_NOFOLLOW ?? 0), 0o600));
	try {
		const [workspaceInfo, clockInfo, ...rootInfo] = await Promise.all([
			lstat(sandboxRoot),
			handle.stat(),
			...clock.roots.map((root) => lstat(root)),
		]);
		if (
			!workspaceInfo.isDirectory() ||
			!clockInfo.isFile() ||
			clockInfo.nlink !== clock.links ||
			rootInfo.length === 0 ||
			rootInfo.some((root) => !root.isDirectory() || root.dev !== clockInfo.dev)
		) {
			throw new Error("workspace transaction clock is not private or its backing timestamp domain changed");
		}
		return { handle, identity: clockInfo };
	} catch (error) {
		await handle.close();
		throw error;
	}
}
async function advanceWorkspaceChangeClock(
	clock: Awaited<ReturnType<typeof openWorkspaceChangeClock>> | undefined,
	snapshot: WorkspaceStructureSnapshot,
	knownBoundary?: number,
): Promise<void> {
	let boundary = knownBoundary ?? Number.NEGATIVE_INFINITY;
	if (knownBoundary === undefined) {
		for (const entry of snapshot.entries.values()) boundary = Math.max(boundary, entry.changeTimeMs);
	}
	if (!Number.isFinite(boundary)) throw new Error("workspace change clock boundary is unavailable");
	if (!clock) throw new Error("workspace transaction clock is unavailable");
	await advanceFilesystemClock(clock.handle, boundary, clock.identity);
}
export interface SandboxWorkspaceBranchOptions extends WorkspaceSandboxOptions {
	readonly cwd: string;
	readonly action: SpeculativeToolExecutionContext["action"];
	readonly parentCheckpoint?: WorldCheckpoint;
	/** An operation boundary may supply its complete input/effect delta, avoiding a second tree scan. */
	readonly execute: (workspace: SandboxWorkspaceContext) => Promise<ToolSettlement | SandboxExecutionDelta>;
	/** When true, `execute` manages its own workspace transaction fence and must return `{ output, changes }`. */
	readonly tracksChanges?: boolean;
	/** Optional backend metrics collected during execute/capture and sealed into the branch. */
	readonly executionMetrics?: () => WorldExecutionMetrics;
	/** Optional exact freshness proof captured by the operation-specific execution substrate. */
	readonly validate?: () => Promise<ResourceValidation>;
	/** Optional continuity check re-verified inside commit locks before the first host side effect; returns a failure reason when broken. */
	readonly verifyUnderLocks?: () => string | undefined;
}
export interface PrepareSandboxWorkspaceOptions extends WorkspaceSandboxOptions {
	readonly signal?: AbortSignal;
}
type PrivateSandboxWorkspace = Awaited<ReturnType<WorkspaceSandboxService["createPrivateSandboxWorkspace"]>>;
interface StructureTransitions {
	readonly paths: readonly string[];
	readonly directories: ReadonlySet<string>;
	readonly symlinks: ReadonlySet<string>;
	readonly changed: readonly string[];
}
const EMPTY_STRING_SET: ReadonlySet<string> = new Set();
function forEachStructureDiff(
	before: ReadonlyMap<string, WorkspaceStructureEntry>,
	after: ReadonlyMap<string, WorkspaceStructureEntry>,
	visit: (
		relativePath: string,
		previous: WorkspaceStructureEntry | undefined,
		current: WorkspaceStructureEntry | undefined,
	) => boolean | void,
	skipRightOnly = false,
): boolean {
	if (before === after) return true;
	const candidateKeys = LayeredMap.diffKeys(before, after);
	if (candidateKeys) {
		for (const relativePath of candidateKeys) {
			const previous = before.get(relativePath);
			const current = after.get(relativePath);
			if (previous !== current && visit(relativePath, previous, current) === false) return false;
		}
		return true;
	}
	for (const [relativePath, previous] of before) {
		const current = after.get(relativePath);
		if (previous !== current && visit(relativePath, previous, current) === false) return false;
	}
	if (!skipRightOnly) {
		for (const [relativePath, current] of after) {
			if (!before.has(relativePath) && visit(relativePath, undefined, current) === false) return false;
		}
	}
	return true;
}
function collectStructureTransitions(
	before: WorkspaceStructureSnapshot,
	after: WorkspaceStructureSnapshot,
): StructureTransitions {
	if (!before.complete || !after.complete) throw new Error("workspace_structure_limit");
	if (before.entries === after.entries)
		return { paths: [], directories: EMPTY_STRING_SET, symlinks: EMPTY_STRING_SET, changed: [] };
	const paths: string[] = [];
	const changed: string[] = [];
	const directories = new Set<string>();
	const symlinks = new Set<string>();
	let unsupported: string | undefined;
	forEachStructureDiff(before.entries, after.entries, (relativePath, previous, current) => {
		if (relativePath) changed.push(relativePath);
		if (sameStructureEntry(previous, current, "change")) return;
		if (!relativePath) {
			directories.add("");
			return;
		}
		const kind = previous?.kind ?? current?.kind;
		if (
			(previous && current && previous.kind !== current.kind) ||
			(kind !== "file" && kind !== "directory" && kind !== "symlink")
		) {
			if (unsupported === undefined || relativePath < unsupported) unsupported = relativePath;
			return;
		}
		if (kind === "file") paths.push(relativePath);
		else if (kind === "directory") directories.add(relativePath);
		else symlinks.add(relativePath);
	});
	if (unsupported !== undefined) throw new Error(`unsupported_workspace_transition:${unsupported}`);
	paths.sort();
	return { paths: Object.freeze(paths), directories, symlinks, changed: Object.freeze(changed) };
}
/** Advance a component-by-component POSIX path walk across one symlink target without normalizing `..` first. */
export function expandPosixSymlink(pending: string[], target: string, current: string): string {
	const segments = target.split("/").filter((segment) => segment.length > 0 && segment !== ".");
	if (segments.length) pending.unshift(...segments);
	return target.startsWith("/") ? "/" : current;
}
/** Shared component-by-component POSIX path-resolution cursor tracking entered directory frames across symlink expansions and `..` ascents. */
export class PosixPathCursor<Frame> {
	readonly pending: string[];
	readonly stack: Frame[];
	current: string;
	requireDir: boolean;
	hops = 0;

	constructor(rawPath: string, startCurrent = "/", initialStack: readonly Frame[] = [], initialHops = 0) {
		this.pending = rawPath.split("/").filter((segment) => segment.length > 0 && segment !== ".");
		this.current = startCurrent;
		this.stack = initialStack.length ? [...initialStack] : [];
		this.requireDir = rawPath.length > 1 && rawPath.endsWith("/");
		this.hops = initialHops;
	}

	next(): string | undefined {
		for (;;) {
			const segment = this.pending.shift();
			if (segment !== ".") return segment;
		}
	}

	shouldFollowLeaf(followFinal: boolean): boolean {
		return this.pending.length > 0 || followFinal || this.requireDir;
	}

	enter(nextPath: string, frame: Frame): void {
		if (path.posix.dirname(nextPath) !== this.current) this.stack.length = 0;
		this.current = nextPath;
		this.stack.push(frame);
	}

	ascend(): { readonly popped?: Frame; readonly atRoot: boolean } {
		if (this.current === "/") return { atRoot: true };
		const popped = this.stack.pop();
		this.current = path.posix.dirname(this.current);
		return { popped, atRoot: false };
	}

	follow(target: string, maxDepth: number): boolean {
		if (++this.hops > maxDepth) return false;
		if (!this.pending.length && target.length > 1 && target.endsWith("/")) {
			this.requireDir = true;
		}
		this.current = expandPosixSymlink(this.pending, target, this.current);
		if (target.startsWith("/")) this.stack.length = 0;
		return true;
	}
}
function walkWorkspaceSnapshotPath(
	snapshot: WorkspaceStructureSnapshot,
	rawPath: string,
	followFinal: boolean,
	sandboxNorm: string,
	sourceNorm: string,
	maxDepth: number,
): {
	readonly visited: readonly string[];
	/** Every traversed component whose symlink binding affects resolution (all non-final components, plus final when followed). */
	readonly traversed: readonly string[];
	/** Every non-final directory component traversed during resolution. */
	readonly traversedNonFinal: readonly string[];
	readonly resolved?: string;
	readonly unprovable?: true;
} {
	const toRel = (abs: string): string | undefined => {
		if (abs === sandboxNorm || abs === sourceNorm) return "";
		if (abs.startsWith(`${sandboxNorm}/`)) return abs.slice(sandboxNorm.length + 1);
		if (abs.startsWith(`${sourceNorm}/`)) return abs.slice(sourceNorm.length + 1);
		return undefined;
	};
	const isWorkspacePrefix = (abs: string) =>
		abs === "/" || sandboxNorm.startsWith(`${abs}/`) || sourceNorm.startsWith(`${abs}/`);
	const cursor = new PosixPathCursor<string | undefined>(rawPath, sandboxNorm);
	if (!cursor.pending.length) return { visited: [""], traversed: [], traversedNonFinal: [], resolved: "" };
	const visited: string[] = [];
	const traversed: string[] = [];
	const traversedNonFinal: string[] = [];
	for (let segment = cursor.next(); segment !== undefined; segment = cursor.next()) {
		if (segment === "..") {
			const { popped, atRoot } = cursor.ascend();
			if (atRoot) continue;
			if (popped === undefined || popped === "")
				return { visited, traversed, traversedNonFinal, unprovable: true };
			visited.push(popped);
			continue;
		}
		const next = cursor.current === "/" ? `/${segment}` : `${cursor.current}/${segment}`;
		const rel = toRel(next);
		if (rel === undefined) {
			if (isWorkspacePrefix(next)) {
				cursor.enter(next, undefined);
				continue;
			}
			return { visited, traversed, traversedNonFinal, unprovable: true };
		}
		if (cursor.pending.length > 0 || cursor.requireDir) {
			traversedNonFinal.push(rel);
			traversed.push(rel);
		} else if (followFinal) {
			traversed.push(rel);
		}
		const entry = snapshot.entries.get(rel);
		if (entry?.kind === "file" && (cursor.pending.length > 0 || cursor.requireDir)) {
			visited.push(rel);
			return { visited, traversed, traversedNonFinal, resolved: rel };
		}
		if (entry?.kind !== "symlink" || !cursor.shouldFollowLeaf(followFinal)) {
			cursor.enter(next, rel);
			if (!cursor.pending.length) visited.push(rel);
			continue;
		}
		visited.push(rel);
		if (!cursor.follow(entry.target, maxDepth))
			return { visited, traversed, traversedNonFinal, unprovable: true };
	}
	const finalRel = toRel(cursor.current);
	if (finalRel === undefined) return { visited, traversed, traversedNonFinal, unprovable: true };
	if (visited[visited.length - 1] !== finalRel) visited.push(finalRel);
	return { visited, traversed, traversedNonFinal, resolved: finalRel };
}
function workspaceAncestors(resource: string): string[] {
	let normalized = path.normalize(resource);
	if (normalized.length > 1 && normalized.endsWith(path.sep)) normalized = normalized.slice(0, -1);
	if (
		normalized.startsWith("/") ||
		normalized.startsWith("\\") ||
		normalized === ".." ||
		normalized.startsWith(`..${path.sep}`) ||
		(process.platform === "win32" && /^[a-zA-Z]:/.test(normalized))
	)
		throw new Error("workspace ownership path escapes workspace");
	if (normalized === ".") return [""];
	const names: string[] = [];
	let end = normalized.length;
	for (;;) {
		names.push(normalized.slice(0, end));
		const slashIdx = normalized.lastIndexOf(path.sep, end - 1);
		if (slashIdx < 0) {
			names.push("");
			return names;
		}
		end = slashIdx;
	}
}
function sameWorkspaceChangeSnapshot(
	left: WorkspaceStructureSnapshot,
	right: WorkspaceStructureSnapshot,
): boolean {
	if (!left.complete || !right.complete || left.entries.size !== right.entries.size) return false;
	return forEachStructureDiff(
		left.entries,
		right.entries,
		(_relativePath, entry, other) => sameStructureEntry(entry, other, "change"),
		true,
	);
}
const MOUNT_ATIME_STRICT = 0;
const MOUNT_ATIME_NONE = 1;
const MOUNT_ATIME_RELATIME = 2;
const NS_PER_SECOND_BIGINT = 1_000_000_000n;
const RELATIME_DAY_SECONDS = 86_400n;
const RELATIME_SAFETY_MARGIN_SECONDS = 60n;
function isRelatimeDisarmed(stat: BigIntStats, policy: number, nowSec: bigint): boolean {
	return (
		policy === MOUNT_ATIME_NONE ||
		(policy === MOUNT_ATIME_RELATIME &&
			stat.atimeNs > stat.mtimeNs &&
			stat.atimeNs > stat.ctimeNs &&
			nowSec - stat.atimeNs / NS_PER_SECOND_BIGINT < RELATIME_DAY_SECONDS - RELATIME_SAFETY_MARGIN_SECONDS)
	);
}
// Internal staging files are excluded from the captured workspace.
const SANDBOX_STAGING_FILE_PREFIX = ".pi-speculative-";
const SANDBOX_MAX_BASELINES = 4;
const SANDBOX_MAX_CHAIN_DEPTH = 4;
const sandboxMemoryBudgetBytes = () => Math.max(speculativeConfig().filesystem.chunkBytes, Math.floor(speculativeConfig().filesystem.maxTreeBytes / 4));
const SHIELD_ATIME_DISARM_LEAD_SECONDS = 2;
interface ShieldedOverlayEntry {
	readonly shieldStat: BigIntStats;
	readonly shieldPath: string;
	readonly isDir: boolean;
	readonly sourceIno: bigint;
	readonly expectedNlink: bigint;
	readonly physBin: Buffer;
	readonly observedBase?: FilesystemObservationEvidence;
	readonly digestSuffix: string;
	readonly changeTimeMs: number;
}
interface LiveOverlayAtimeShield {
	readonly roots: readonly string[];
	readonly paths: ReadonlySet<string>;
	readonly entries: ReadonlyMap<string, ShieldedOverlayEntry>;
	readonly bySourceIno: ReadonlyMap<bigint, ShieldedOverlayEntry>;
	readonly byShieldIno: ReadonlyMap<bigint, ShieldedOverlayEntry>;
	readonly dirPaths: readonly string[];
}
interface SharedLiveOverlayAtimeShield extends LiveOverlayAtimeShield {
	retain(): (() => Promise<void>) | undefined;
	claimExclusive(): (() => Promise<void>) | undefined;
	releaseOwner(): Promise<void>;
}
interface SourceBaselineEntry {
	readonly id: number;
	readonly capturedAtMs: number;
	readonly maxTreeBytes: number;
	readonly excludesKey: string;
	readonly hasContent: boolean;
	readonly captured: WorkspaceCapturedVersions;
	readonly original: ReadonlyMap<string, BigIntStats>;
	liveOverlayCache?: LiveOverlayBaselineCache;
	atimeShield?: PromotableTask<SharedLiveOverlayAtimeShield | undefined>;
	resolvedAtimeShield?: SharedLiveOverlayAtimeShield;
	baselineCursor?: ResourceVersionToken;
	readonly pendingWrites: Set<string>;
	readonly thinkfsGeneration?: ThinkfsBaselineGeneration;
	readonly thinkfsProofCache?: ThinkfsBaselineProofCache;
	readonly pools: readonly ContentChunkPool[];
	readonly release: () => Promise<void>;
}
interface StagedLiveOverlay {
	readonly driver: "overlayfs" | "thinkfs";
	readonly baseline: SourceBaselineEntry;
	readonly versions: ResourceVersionManager;
	readonly cursor: ResourceVersionToken;
	readonly root: string;
	readonly processRoot: string;
	readonly overlay: MountedLiveOverlay;
	readonly overlayRootStat: BigIntStats;
	readonly atimeShield: LiveOverlayAtimeShield | undefined;
	readonly pinObject: (target: string) => Promise<BigIntStats>;
	readonly pinObjectSync: (target: string) => BigIntStats;
	readonly primedDirs: Set<string>;
	readonly finalized?: NonNullable<Awaited<ReturnType<WorkspaceSandboxService["finalizeLiveOverlay"]>>>;
	readonly finalizedNative?: boolean;
	readonly finalizedAtSec?: bigint;
	readonly finalizedRootAtimeNs?: bigint;
	readonly finalizedArmedSrc?: Map<string, bigint>;
	readonly finalizedArmedShield?: ReadonlyMap<string, readonly [string, bigint]>;
	readonly leases: LeaseScope;
	readonly close: () => Promise<void>;
}
const LINUX_O_NOATIME =
	(fsConstants as Record<string, number | undefined>).O_NOATIME ??
	(process.platform === "linux" &&
	["x64", "arm64", "ia32", "arm", "riscv64", "ppc64", "s390x"].includes(process.arch)
		? 0o1000000
		: 0);
const POSIX_FILE_TYPE_MASK = 0o170000n;
const POSIX_MODE_MASK = 0o7777n;
const POSIX_PERMISSION_MASK = 0o777n;
const NS_PER_SECOND = 1e9;
type InMemoryFileOverlay = ReadonlyMap<string, { readonly content: ContentVersion; readonly mode: number }>;
export interface WorkspaceCheckpoint {
	readonly token: WorldCheckpoint;
	readonly sourceRoot: string;
	parent?: WorkspaceCheckpoint;
	readonly changes: readonly SandboxWorkspaceChange[];
	readonly pools: readonly ContentChunkPool[];
	committed: boolean;
}
// A handed-out checkpoint outlives its branch. Service disposal also closes every pool.
const retiredWorkspaceCheckpoints = new FinalizationRegistry<() => Promise<void>>((release) => {
	void release().catch(() => {});
});
export interface QualifiedWorkspaceSandboxDriver {
	readonly driver: Extract<WorkspaceSandboxDriver, "in_memory" | "overlayfs" | "thinkfs">;
	readonly fingerprint: string;
}
/** Bound filesystem operations validate all captured inputs and effects in the commit transaction. */
/** Owns workspace repositories and commit serialization for one extension/runtime lifecycle. */
export class WorkspaceSandboxService {
	readonly configuration = currentSpeculativeConfiguration();
	private store?: ProvenanceCertificateStore;
	private storage?: Promise<{
		readonly store: ProvenanceCertificateStore;
		readonly ownedRoot?: string;
	}>;
	private readonly contents = new Set<ContentChunkPool>();
	private readonly watchers = new Map<string, ResourceVersionManager>();
	private readonly sourceBaselines = new Map<string, SourceBaselineEntry>();
	private nextBaselineId = 0;
	private knownWriteSeq = 0;
	private readonly baselineWarmups = new Map<string, PromotableTask<SourceBaselineEntry | undefined>>();
	private readonly stagedOverlays = new Map<string, StagedLiveOverlay[]>();
	private readonly stagedClaimGate = new Map<string, Promise<void>>();
	private readonly stagingInFlight = new Map<string, number>();
	private readonly activeStaging = new Map<string, Set<Promise<void>>>();
	private readonly stagingControllers = new Map<string, AbortController>();
	private readonly stagingTasks = new Set<Promise<void>>();
	private readonly liveOverlayOptions = new Map<string, LiveOverlayMountOptions>();
	private baseline?: {
		readonly pool: ContentChunkPool;
		readonly release: () => Promise<void>;
		readonly files: Map<
			string,
			{
				readonly takenAtMs: number;
				readonly file: FileContentVersion;
				readonly target: string;
			}
		>;
		bytes: number;
	};
	private oversize?: {
		readonly root: string;
		readonly witness?: WorkspaceSizeLimit;
		readonly entryLimit?: {
			readonly versions: ResourceVersionManager;
			readonly cursor: ResourceVersionToken;
			readonly maxTreeEntries: number;
			readonly excludesKey: string;
		};
	};
	private setOversize(next: WorkspaceSandboxService["oversize"]): void {
		const prev = this.oversize;
		this.oversize = next;
		if (prev?.entryLimit && prev.entryLimit !== next?.entryLimit)
			void Promise.resolve(prev.entryLimit.cursor.release()).catch(() => {});
	}
	private async checkOversize(
		entry: WorkspaceSandboxService["oversize"],
		sourceRoot: string,
		maxTreeBytes: number,
		maxTreeEntries: number,
		excludes: readonly string[],
	): Promise<Error | undefined> {
		if (!entry || entry.root !== sourceRoot) return undefined;
		if (entry.witness && (await entry.witness.exceeds(sourceRoot, maxTreeBytes, excludes))) return entry.witness;
		if (entry.entryLimit) {
			const { versions, cursor, maxTreeEntries: limit, excludesKey } = entry.entryLimit;
			if (limit === maxTreeEntries && excludesKey === excludes.join("\0") && cursor.watching) {
				const delta = versions.changesSince(cursor);
				if (!delta.uncertain && delta.paths.length === 0)
					return new Error("workspace snapshot exceeds configured limits");
			}
		}
		return undefined;
	}
	/** Checkpoints belong to this service, including its sibling execution worlds. */
	private readonly checkpoints = new WeakMap<WorldCheckpoint, WorkspaceCheckpoint>();
	private readonly lifetime = new RuntimeLifecycleLane();
	private readonly overlayfsCapabilities = new LinuxOverlayfsCapabilityRegistry();
	private readonly thinkfsCapabilities = new ThinkfsCapabilityRegistry();
	private readonly thinkfsManager = new ThinkfsStoreManager(this.thinkfsCapabilities);
	private readonly atimeShieldPool = new AtimeShieldRecyclePool();
	constructor(store?: ProvenanceCertificateStore) {
		this.store = store;
		this.configuration.bind(this);
	}
	useContentStore(store: ProvenanceCertificateStore): void {
		if (!this.storage) this.store = store;
	}
	private getWatcher(sourceRoot: string, replace = false): ResourceVersionManager {
		const watchKey = filesystemPathKey(sourceRoot);
		const existing = this.watchers.get(watchKey);
		if (existing && !replace) return existing;
		if (existing) {
			existing.retire();
			this.watchers.delete(watchKey);
		}
		const shared = new ResourceVersionManager(sourceRoot);
		this.watchers.set(watchKey, shared);
		if (this.watchers.size > SANDBOX_MAX_BASELINES * 2) {
			const oldestKey = this.watchers.keys().next().value!;
			this.watchers.get(oldestKey)?.retire();
			this.watchers.delete(oldestKey);
		}
		return shared;
	}
	/** Record exact workspace mutation paths synchronously on the active baseline generation so staged mounts invalidate and advance cleanly. */
	recordKnownWrites(cwd: string, paths: readonly string[]): void {
		if (process.platform !== "linux" || this.lifetime.sealed || !paths.length) return;
		const sourceRoot = path.resolve(cwd);
		const watchKey = filesystemPathKey(sourceRoot);
		const cached = this.sourceBaselines.get(watchKey);
		if (!cached && !this.liveOverlayOptions.has(watchKey) && !this.baselineWarmups.has(watchKey)) return;
		const excludes = speculativeConfig().filesystem.excludes;
		let recorded = false;
		for (const target of paths) {
			const resolved = path.resolve(sourceRoot, target);
			const rel = relativeFilesystemPath(sourceRoot, resolved);
			if (rel === undefined || (rel && rel.split(path.sep).some((seg) => excludes.includes(seg)))) continue;
			cached?.pendingWrites.add(resolved);
			recorded = true;
		}
		if (recorded) {
			this.knownWriteSeq++;
			this.invalidateStagedOverlays(watchKey);
		}
	}
	/** Warm the reusable Linux directory watcher and any configured live overlay pool ahead of capture. */
	prewarm(cwd: string): void {
		if (process.platform !== "linux" || this.lifetime.sealed) return;
		const sourceRoot = path.resolve(cwd);
		const watchKey = filesystemPathKey(sourceRoot);
		if (!this.watchers.has(watchKey)) {
			const shared = this.getWatcher(sourceRoot);
			void shared
				.observeChanges()
				.then((cursor) => cursor.release())
				.catch(() => {
					if (this.watchers.get(watchKey) === shared) {
						shared.retire();
						this.watchers.delete(watchKey);
					}
				});
		}
		if (this.liveOverlayOptions.has(watchKey)) {
			if (this.sourceBaselines.has(watchKey)) this.scheduleStageLiveOverlay(sourceRoot, watchKey);
			else
				this.trackBackground(
					this.warmLiveOverlayBaseline(sourceRoot).promise.then(() => this.scheduleStageLiveOverlay(sourceRoot, watchKey)),
				);
		}
	}
	async fingerprint(options: WorkspaceSandboxOptions = {}): Promise<string> {
		this.assertOpen();
		return (await this.resolveDriver(options)).fingerprint;
	}
	async qualify(
		options: WorkspaceSandboxOptions,
		_sourceRoot?: string,
	): Promise<QualifiedWorkspaceSandboxDriver> {
		this.assertOpen();
		return await this.resolveDriver(options);
	}
	branch(
		options: Pick<SandboxWorkspaceBranchOptions, "cwd" | "action" | "parentCheckpoint" | "validate" | "verifyUnderLocks">,
		snapshot: WorkspaceExecutionSnapshot,
	): WorldBranch<ToolSettlement> {
		this.assertOpen();
		const owned = immutableSandboxChanges.has(snapshot.changes)
			? snapshot
			: { ...snapshot, changes: ownSandboxChanges(snapshot.changes) };
		return this.createBranch(
			owned,
			path.resolve(options.cwd),
			options.action,
			this.checkpoint(options.parentCheckpoint, options.cwd),
			options.validate,
			options.verifyUnderLocks,
		);
	}
	async withWorkspace<T>(
		cwd: string,
		run: (workspace: SandboxWorkspaceContext) => Promise<T>,
		options: Pick<WorkspaceSandboxOptions, "liveLower"> | string = {},
	): Promise<T> {
		this.assertOpen();
		return this.withPrivateWorkspace(
			cwd,
			"in_memory",
			typeof options === "string" ? {} : { liveLower: options.liveLower },
			run,
		);
	}
	async commitDelta(
		delta: SandboxExecutionDelta,
		privateView?: FilesystemReadView,
		verifyUnderLocks?: () => string | undefined,
	): Promise<ToolSettlement> {
		this.assertOpen();
		const changes = ownSandboxChanges(delta.changes);
		const release = retainPools(collectChangePools(changes));
		try {
			return await this.commit({ output: delta.output, changes }, undefined, privateView, verifyUnderLocks);
		} finally {
			await release();
		}
	}
	dispose(): Promise<void> {
		return this.lifetime.dispose(async () => {
			for (const controller of this.stagingControllers.values()) controller.abort();
			this.stagingControllers.clear();
			const staged: StagedLiveOverlay[] = [];
			for (const list of this.stagedOverlays.values()) staged.push(...list);
			this.stagedOverlays.clear();
			this.liveOverlayOptions.clear();
			await Promise.allSettled([
				...staged.map((item) => item.close()),
				...this.stagingTasks,
			]);
			const trailing: StagedLiveOverlay[] = [];
			for (const list of this.stagedOverlays.values()) trailing.push(...list);
			this.stagedOverlays.clear();
			if (trailing.length) await Promise.allSettled(trailing.map((item) => item.close()));
			const sourceBaselines = [...this.sourceBaselines.values()];
			this.sourceBaselines.clear();
			this.baselineWarmups.clear();
			await Promise.allSettled(sourceBaselines.map((entry) => entry.release()));
			await this.atimeShieldPool.dispose();
			this.setOversize(undefined);
			for (const watcher of this.watchers.values()) watcher.close();
			this.watchers.clear();
			const baseline = this.baseline;
			this.baseline = undefined;
			baseline?.files.clear();
			await baseline?.release().catch(() => {});
			await this.thinkfsManager.dispose().catch(() => {});
			this.thinkfsCapabilities.dispose();
			this.overlayfsCapabilities.dispose();
			await Promise.allSettled([...this.contents].map((pool) => pool.dispose()));
			this.contents.clear();
			const storage = await this.storage;
			if (storage?.ownedRoot) {
				await storage.store.dispose();
				await removeOwnedTree(storage.ownedRoot);
			}
		});
	}
	acceptsCheckpoint(checkpoint: WorldCheckpoint, cwd: string): boolean {
		const owned = this.checkpoints.get(checkpoint);
		if (
			this.lifetime.sealed ||
			!owned ||
			filesystemPathKey(owned.sourceRoot) !== filesystemPathKey(path.resolve(cwd))
		)
			return false;
		// Uncommitted external or private-mount changes live in a sibling process private branch that another world cannot see.
		for (let current: WorkspaceCheckpoint | undefined = owned; current && !current.committed; current = current.parent) {
			if (
				current.changes.some(
					(change) =>
						change.authorizedMountRoot !== undefined ||
						relativeFilesystemPath(current!.sourceRoot, change.target) === undefined,
				)
			)
				return false;
		}
		return true;
	}
	checkpoint(checkpoint: WorldCheckpoint | undefined, cwd: string): WorkspaceCheckpoint | undefined {
		if (checkpoint === undefined) return undefined;
		const owned = this.checkpoints.get(checkpoint);
		if (!owned) throw new Error("Execution world checkpoint belongs to another backend.");
		if (filesystemPathKey(owned.sourceRoot) !== filesystemPathKey(path.resolve(cwd)))
			throw new Error("Execution world checkpoint belongs to another workspace.");
		return owned;
	}
	private async createContentPool(limits?: Partial<ContentChunkLimits>): Promise<ContentChunkPool | undefined> {
		this.assertOpen();
		for (const pool of this.contents) if (pool.closed) this.contents.delete(pool);
		const { store } = await (this.storage ??= this.store
			? Promise.resolve({ store: this.store })
			: mkdtemp(path.join(speculativeTempDir(), "pi-workspace-content-")).then((ownedRoot) => ({
					store: new ProvenanceCertificateStore(ownedRoot),
					ownedRoot,
				})));
		const pool = new ContentChunkPool(store, limits);
		this.contents.add(pool);
		return pool;
	}
	private async retainSettledBaseline(maxBytes: number): Promise<
		| {
				readonly cache: WorkspaceSettledFileCache;
				readonly release: () => Promise<void>;
		  }
		| undefined
	> {
		const fsCfg = speculativeConfig().filesystem;
		const maxBaselineBytes = Math.min(maxBytes, sandboxMemoryBudgetBytes());
		const maxFileBytes = Math.min(maxBaselineBytes, fsCfg.maxReadBytes);
		const maxEntries = fsCfg.maxTreeEntries;
		if (
			!this.baseline ||
			this.baseline.pool.closed ||
			this.baseline.bytes > maxBaselineBytes ||
			this.baseline.files.size > maxEntries
		) {
			const prior = this.baseline;
			this.baseline = undefined;
			prior?.files.clear();
			void prior?.release().catch(() => {});
			const pool = await this.createContentPool({ maxOpenChunks: 0 });
			if (!pool) return undefined;
			this.baseline = { pool, release: pool.retain(), files: new Map(), bytes: 0 };
		}
		const active = this.baseline;
		const release = active.pool.retain();
		const cache: WorkspaceSettledFileCache = {
			pool: active.pool,
			maxFileBytes,
			get(target, stat, resolvedPath, limit) {
				if (active.pool.closed || !stat.isFile() || Number(stat.size) > limit) return undefined;
				const key = `${fileIdentity(stat)}\0${filesystemPathKey(target)}`;
				const cached = active.files.get(key);
				if (!cached) return undefined;
				if (
					cached.target !== target ||
					cached.file.bytesRead !== Number(stat.size) ||
					cached.file.content.byteLength !== Number(stat.size) ||
					!sameFilesystemIdentity(stat, cached.file.stat) ||
					(resolvedPath !== undefined && cached.file.realPath !== resolvedPath) ||
					!settledFilesystemStat(stat, cached.takenAtMs, cached.file.realPath)
				)
					return undefined;
				return { ...cached.file, stat };
			},
			set(target, file, takenAtMs) {
				if (
					active.pool.closed ||
					!file.stat.isFile() ||
					file.bytesRead > maxFileBytes ||
					active.bytes + file.bytesRead > maxBaselineBytes ||
					active.files.size >= maxEntries ||
					!settledFilesystemStat(file.stat, takenAtMs, file.realPath)
				)
					return;
				const key = `${fileIdentity(file.stat)}\0${filesystemPathKey(target)}`;
				if (active.files.has(key)) return;
				active.files.set(key, { takenAtMs, file, target });
				active.bytes += file.bytesRead;
			},
		};
		return { cache, release };
	}
	private async resolveDriver(options: WorkspaceSandboxOptions): Promise<QualifiedWorkspaceSandboxDriver> {
		const requested = options.driver ?? speculativeConfig().filesystem.sandboxDriver;
		if (requested === "in_memory")
			return { driver: "in_memory", fingerprint: "immutable-cas-workspace" };
		if (requested === "thinkfs" || requested === "auto") {
			const thinkfs = await this.thinkfsCapabilities.capability(options);
			if (thinkfs.available) {
				return {
					driver: "thinkfs",
					fingerprint: `immutable-cas-thinkfs:${thinkfs.fingerprint}`,
				};
			}
			const overlay = await this.overlayfsCapabilities.capability(options);
			if (overlay.available) {
				return {
					driver: "overlayfs",
					fingerprint: `immutable-cas-overlayfs:${overlay.fingerprint}`,
				};
			}
			return { driver: "in_memory", fingerprint: "immutable-cas-workspace" };
		}
		const capability = await this.overlayfsCapabilities.capability(options);
		if (!capability.available) throw new Error(capability.detail);
		return {
			driver: "overlayfs",
			fingerprint: `immutable-cas-overlayfs:${capability.fingerprint}`,
		};
	}
	createExecutionWorld(options: WorkspaceSandboxOptions = {}): SpeculativeAgentExecutionWorld {
		this.assertOpen();
		// Generic mutations retain an immutable workspace. Process routes
		// qualify a live lower from their invocation cwd to preserve native metadata.
		const resolvedOptions: WorkspaceSandboxOptions =
			options.driver === undefined ||
			options.driver === "overlayfs" ||
			options.driver === "thinkfs" ||
			options.driver === "auto"
				? options
				: { ...options, driver: "in_memory" };
		return {
			id: "workspace_branch",
			scope: "fallback",
			isolation: "workspace_branch",
			speculation: {
				capabilities: [...WORKSPACE_PATH_MUTATION_EFFECTS.capabilities, "validation.resource_snapshot"],
				acceptsCheckpoint: (checkpoint, cwd) => this.acceptsCheckpoint(checkpoint, cwd),
				fingerprint: async ({ action, effect, parentCheckpoint }) => {
					this.assertOpen();
					if (effect === "observation" && !parentCheckpoint)
						throw new Error("Reads use captured inputs unless based on a private checkpoint");
					if (action && !(action.executionContext as ToolInvocation | undefined)?.filesystem)
						throw new Error("Workspace execution requires an explicitly bound filesystem operation");
					return (await this.resolveDriver(resolvedOptions)).fingerprint;
				},
				prepare: async ({ cwd, signal }) => {
					this.assertOpen();
					throwIfAborted(signal);
					if (resolvedOptions.inPlaceMutations !== false) return;
					await this.prepare(cwd, { ...resolvedOptions, signal });
				},
				execute: async (context) => {
					this.assertOpen();
					return this.executeMutation(context, resolvedOptions);
				},
			},
		};
	}
	private createBranch(
		snapshot: WorkspaceExecutionSnapshot,
		sourceRoot: string,
		action: SpeculativeToolExecutionContext["action"],
		parent?: WorkspaceCheckpoint,
		validate?: () => Promise<ResourceValidation>,
		verifyUnderLocks?: () => string | undefined,
	): WorldBranch<ToolSettlement> {
		const validateParent = validate;
		let validatedOnce = false;
		if (snapshot.readInputs) {
			validate = async () => {
				validatedOnce = false;
				const inputs = await snapshot.readInputs?.validate?.();
				if (inputs && inputs.status !== "valid") return inputs;
				const settled = (await validateParent?.()) ?? inputs!;
				if (settled.status === "valid") validatedOnce = true;
				return settled;
			};
		} else if (validateParent) {
			validate = async () => {
				validatedOnce = false;
				const settled = await validateParent();
				if (settled.status === "valid") validatedOnce = true;
				return settled;
			};
		}
		const { changes } = snapshot;
		const { executionFingerprint } = action;
		const backend = "workspace_branch";
		const id = randomUUID();
		const checkpoint = Object.freeze({
			backend,
			id,
			lineage: parent?.token.lineage ?? id,
			depth: (parent?.token.depth ?? -1) + 1,
		});
		const pools = [...collectChangePools(changes)];
		const retained: WorkspaceCheckpoint = {
			token: checkpoint,
			sourceRoot,
			parent,
			changes,
			pools,
			committed: false,
		};
		retiredWorkspaceCheckpoints.register(checkpoint, retainPools(pools));
		this.checkpoints.set(checkpoint, retained);
		const commit = new EffectCommit<ToolSettlement>();
		const lifetime = new RuntimeLifecycleLane();
		let inputs: Map<string, ResourceInput> | undefined = new Map();
		const release = snapshot.dispose ?? retainPools(pools);
		let reads: "available" | "claimed" | "transferred" = "available";
		const runCommit = (consumeValidated: boolean) =>
			lifetime.track(
				commit.run(async () => {
					if (lifetime.sealed)
						throw effectCommitFailure(new Error("workspace branch is disposed"), "recoverable");
					const alreadyValidated = consumeValidated && validatedOnce && Boolean(verifyUnderLocks) && !snapshot.readInputs;
					validatedOnce = false;
					if (!alreadyValidated) {
						const current = await validate?.();
						if (current && current.status !== "valid")
							throw effectCommitFailure(
								new Error("workspace inputs changed before commit"),
								"recoverable",
								undefined,
								current.cause,
							);
					}
					return this.commit(snapshot, inputs, undefined, verifyUnderLocks, sourceRoot).then((output) => {
						// A proven commit anchors future forks in the live workspace, independently of unadopted ancestors.
						retained.committed = true;
						retained.parent = undefined;
						if (lifetime.sealed) inputs?.clear();
						return output;
					});
				}),
			);
		return {
			backend,
			effectFree: !changes.some((change) => !change.validationOnly),
			checkpoint,
			output: snapshot.output,
			validate,
			resources: Object.freeze([
				...new Set(changes.filter((change) => !change.validationOnly).map((change) => change.resource)),
			]),
			capturedBytes: changes.reduce((total, change) => total + sandboxChangeBytes(change), 0),
			executionMetrics: Object.freeze({ ...snapshot.executionMetrics }),
			compatibility: Object.freeze({
				status: "compatible" as const,
				backend,
				executionFingerprint,
			}),
			commit: () => runCommit(false),
			...(verifyUnderLocks && !snapshot.readInputs ? { commitValidated: () => runCommit(true) } : {}),
			takeReadInputs: (maxBytes) => {
				if (reads !== "available" || lifetime.sealed || commit.result) return Promise.resolve(undefined);
				reads = "claimed";
				return lifetime.admit(async () => {
					if (snapshot.readInputs && snapshot.readInputs.capturedBytes <= maxBytes) {
						const validity = await snapshot.readInputs.validate?.();
						if (!lifetime.sealed && validity?.status === "valid") {
							reads = "transferred";
							return snapshot.readInputs;
						}
					}
					// Every file this branch read keeps its pre-image until commit; each serves reads while it stays unchanged.
					const preimages = new Map<string, ResourceInput>();
					for (const change of changes)
						if (isSandboxFileChange(change) && change.before) preimages.set(change.target, change.before);
					if (!preimages.size || lifetime.sealed) return undefined;
					const inputs = await createCommittedResourceInputs(action, sourceRoot, preimages, maxBytes).catch(
						() => undefined,
					);
					// Supplied pre-images use the same exact proof as every other retained input.
					const current = await inputs?.validate?.();
					if (inputs && !lifetime.sealed && current?.status === "valid") return inputs;
					await inputs?.dispose();
					return undefined;
				});
			},
			takeCommittedInputs: async (maxBytes) => {
				if (lifetime.sealed || !retained.committed || !inputs?.size) return undefined;
				const committed = inputs;
				inputs = undefined;
				return lifetime.admit(async () => {
					const branch = await createCommittedResourceInputs(action, sourceRoot, committed, maxBytes);
					if (!lifetime.sealed) return branch;
					await branch.dispose();
					return undefined;
				});
			},
			dispose() {
				inputs?.clear();
				return lifetime.dispose(async () => {
					if (reads !== "transferred") await snapshot.readInputs?.dispose();
					await release();
				});
			},
		};
	}
	private async commit(
		execution: SandboxExecutionDelta,
		inputs?: Map<string, ResourceInput>,
		privateView?: FilesystemReadView,
		verifyUnderLocks?: () => string | undefined,
		inputRoot?: string,
		writtenIdentities?: Map<SandboxFileChange, BigIntStats>,
	): Promise<ToolSettlement> {
		this.assertOpen();
		const { changes } = execution;
		let release: (() => Promise<void>) | undefined;
		let releaseChanges: (() => Promise<void>) | undefined;
		const commit = (async () => {
			try {
				releaseChanges = retainPools(collectChangePools(changes));
			} catch (error) {
				throw effectCommitFailure(error, "recoverable");
			}
			const contents = await this.createContentPool().catch((error) => {
				throw effectCommitFailure(error, "recoverable");
			});
			release = contents?.retain();
			const readonlySource = !privateView && process.platform === "linux";
			let enteredCommit = false;
			return await withFilesystemReadView(privateView, async (view) =>
				withCommitLocks(
					changes,
					async () => {
						enteredCommit = true;
						const continuityFailure = verifyUnderLocks?.();
					if (continuityFailure !== undefined)
						throw effectCommitFailure(
							new Error(`inputs changed while acquiring commit locks: ${continuityFailure}`),
							"recoverable",
						);
					const syncBarriers = new Map<bigint, number>();
					const rootBindings = new Map<string, CommitRootBinding>();
					const descriptors = new Map<SandboxFileChange, FileHandle>();
					const baselines = new Map<
						SandboxWorkspaceChange,
						RegularFileState | SandboxDirectoryState | SandboxSymlinkState | undefined
					>();
					const applied: SandboxWorkspaceChange[] = [];
					const createdDirectories: BoundRelativeEntry[] = [];
					const objects = new Map<
						string,
						{
							source: SandboxFileChange;
							write?: SandboxFileChange;
							handle?: FileHandle;
							mode?: number;
						}
					>();
					const openDescriptors = (phase: readonly SandboxWorkspaceChange[]) =>
						mapFilesystem(phase, async (change) => {
							const group = objects.get("1:" + change.target);
							const writing =
								isSandboxFileChange(change) && !change.validationOnly && change.operation && !change.object;
							if (writing && change.after === undefined)
								throw new Error("A content write cannot delete a file");
							if (isSandboxFileChange(change) && (group || (writing && change.before !== undefined))) {
								if (!(await view.stat(change.target)).isFile())
									throw new Error("file object predecessor is not regular");
								const writable = Boolean(writing || group?.write);
								const descriptor = await open(
									change.target,
									(writable ? fsConstants.O_RDWR : fsConstants.O_RDONLY) |
										(fsConstants.O_NOFOLLOW ?? 0) |
										(fsConstants.O_NONBLOCK ?? 0),
								);
								// Settle lazy FUSE copy-up attributes on writable private handles before baseline reads.
								if (writable && !readonlySource) await descriptor.read(Buffer.allocUnsafe(1), 0, 1, 0);
								descriptors.set(change, descriptor);
								if (group) group.handle = descriptor;
							}
						});
					const verifyDescriptor = async (change: SandboxWorkspaceChange) => {
						const descriptor = isSandboxFileChange(change) && descriptors.get(change);
						if (descriptor) {
							const before = baselines.get(change) as RegularFileState | undefined;
							const identity = await descriptor.stat({ bigint: true });
							if (
								!before?.identity ||
								identity.nlink !== BigInt(change.aliases?.length ?? 1) ||
								!sameFilesystemIdentity(before.identity, identity)
							)
								throw new Error("file object predecessor changed: " + change.resource);
						}
					};
					let nativeStarted = false;
					let hadStaged = false;
					let committed = false;
					let rootBindingBroken = false;
					let pendingFailure:
						| { readonly cause: unknown; readonly disposition: "recoverable" | "poisoned"; readonly message?: string }
						| undefined;
					const hasTransactionSideEffects = () =>
						nativeStarted || applied.length > 0 || createdDirectories.length > 0 || hadStaged;
					const findBrokenRootBinding = (): string | undefined => {
						for (const [resolvedRoot, binding] of rootBindings) {
							try {
								const live = lstatSync(resolvedRoot, { bigint: true });
								if (!live.isDirectory() || live.dev !== binding.dev || live.ino !== binding.ino)
									return resolvedRoot;
							} catch {
								return resolvedRoot;
							}
						}
						return undefined;
					};
					const checkRootBroken = (): boolean => {
						if (!rootBindingBroken && rootBindings.size > 0 && findBrokenRootBinding() !== undefined)
							rootBindingBroken = true;
						return rootBindingBroken;
					};
					const assertRootBindings = () => {
						if (!rootBindings.size) return;
						const moved = findBrokenRootBinding();
						if (moved !== undefined) {
							rootBindingBroken = true;
							throw new RootBindingLostError(`sandbox commit root binding changed: ${moved}`);
						}
					};
					const assertRollbackRootBound = () => {
						if (checkRootBroken())
							throw new RootBindingLostError("sandbox commit root binding changed during rollback");
					};
					const staging = new RootStagingLedger(rootBindings, checkRootBroken);
					let useRootPublish = process.platform === "linux" && Boolean(nativeFilesystem);
					try {
						// Bind each mutated root once under commit locks before observing any baseline preimage.
						if (useRootPublish) {
							if (changes.some((change) => !change.validationOnly) && !supportsNativeRootPublish()) {
								throw effectCommitFailure(
									new Error("native root-bound commit protocol unavailable; rebuild the Linux backend"),
									"recoverable",
								);
							}
							for (const change of changes) {
								if (change.validationOnly) continue;
								const resolvedRoot = path.resolve(change.root);
								if (rootBindings.has(resolvedRoot)) continue;
								let viewStat: BigIntStats;
								try {
									viewStat = await view.stat(resolvedRoot);
								} catch {
									useRootPublish = false;
									break;
								}
								if (!viewStat.isDirectory()) {
									useRootPublish = false;
									break;
								}
								let rfd: number;
								try {
									rfd = openSync(resolvedRoot, 0x200000 | fsConstants.O_DIRECTORY | fsConstants.O_NOFOLLOW);
								} catch (openError) {
									if (
										hasErrorCode(openError, "EINVAL") ||
										hasErrorCode(openError, "ENOSYS") ||
										hasErrorCode(openError, "EOPNOTSUPP")
									) {
										useRootPublish = false;
										break;
									}
									rootBindingBroken = true;
									throw effectCommitFailure(
										new Error(`sandbox commit root binding changed: ${resolvedRoot}`, { cause: openError }),
										"recoverable",
									);
								}
								let liveStat: BigIntStats;
								try {
									liveStat = fstatSync(rfd, { bigint: true });
								} catch (statError) {
									try {
										closeSync(rfd);
									} catch {}
									rootBindingBroken = true;
									throw effectCommitFailure(
										new Error(`sandbox commit root binding changed: ${resolvedRoot}`, { cause: statError }),
										"recoverable",
									);
								}
								if (!liveStat.isDirectory() || liveStat.dev !== viewStat.dev || liveStat.ino !== viewStat.ino) {
									try {
										closeSync(rfd);
									} catch {}
									rootBindingBroken = true;
									throw effectCommitFailure(
										new Error(`sandbox commit root binding changed: ${resolvedRoot}`),
										"recoverable",
									);
								}
								rootBindings.set(resolvedRoot, { fd: rfd, dev: liveStat.dev, ino: liveStat.ino });
							}
							if (!useRootPublish) {
								for (const { fd } of rootBindings.values()) {
									try {
										closeSync(fd);
									} catch {}
								}
								rootBindings.clear();
							}
						}
						// Nothing has moved yet: every target is checked at this one moment, over one walk of the directories they share.
						const capture = sharedWalk((target) => captureFilesystemEntry(target, undefined, view));
						await mapFilesystem(changes, (change) => assertCommitTarget(change, capture));
						let changesByTarget: Map<string, SandboxWorkspaceChange> | undefined;
						for (const change of changes)
							if (isSandboxFileChange(change) && change.object) {
								const reference = change.object;
								const key = `${Number(reference.before)}:${reference.path}`;
								if (!changesByTarget) {
									changesByTarget = new Map();
									for (const candidate of changes)
										if (!changesByTarget.has(candidate.target)) changesByTarget.set(candidate.target, candidate);
								}
								const source = changesByTarget.get(reference.path);
								if (
									!source ||
									!isSandboxFileChange(source) ||
									change.after === undefined ||
									(reference.before
										? source.before === undefined
										: source.after === undefined || source.object)
								)
									throw new Error("file object anchor is unavailable");
								const group = objects.get(key) ?? { source };
								if (reference.before) {
									if (change.operation) {
										if (
											group.write &&
											(!sameContent(group.write.after, change.after) ||
												group.write.afterMode !== change.afterMode)
										)
											throw new Error("inconsistent object contents");
										group.write = change;
									} else if (!sameContent(source.before, change.after))
										throw new Error("object change lacks a write");
									if (source.beforeMode !== change.afterMode) {
										if (group.mode !== undefined && group.mode !== change.afterMode)
											throw new Error("inconsistent object permissions");
										group.mode = change.afterMode;
									}
								} else if (!sameContent(source.after, change.after) || source.afterMode !== change.afterMode)
									throw new Error("inconsistent linked contents");
								objects.set(key, group);
							}
						// Capture directories before writable file handles trigger OverlayFS copy-up and change their times.
						for (const directories of [true, false]) {
							const phase = changes.filter((change) => (change.kind === "directory") === directories);
							// Ambient adapters settle copy-up or read metadata with their handles held; qualified source views need no such preparation.
							if (!directories && !readonlySource) await openDescriptors(phase);
							await mapFilesystem(phase, async (change) => {
								// A missing baseline needs only a single no-follow ENOENT proof in the locked view.
								const missing =
									change.before === undefined && view.isNativeFastStat
										? view.statIfExistsSync(change.target, false)
										: undefined;
								// A file whose identity still stands for the bytes this change replaces needs no rereading to prove them.
								const unchanged =
									!missing && isSandboxFileChange(change) && change.beforeIdentity && change.before
										? await view.stat(change.target).then(
												(info) => (info.isFile() && fileIdentity(info) === change.beforeIdentity ? info : undefined),
												() => undefined,
											)
										: undefined;
								let current: RegularFileState | SandboxDirectoryState | SandboxSymlinkState | undefined;
								if (missing && !missing.stat) {
									current = undefined;
								} else if (unchanged) {
									current = {
										content: (change as SandboxFileChange).before!,
										mode: process.platform === "win32" ? 0 : Number(unchanged.mode & 511n),
										identity: unchanged,
									};
								} else if (change.kind === "directory") {
									current = await readSandboxDirectoryState(change.target, undefined, view);
								} else if (change.kind === "symlink") {
									current = await readSandboxSymlinkState(change.target, view);
								} else if (change.before !== undefined) {
									// Verify locked host size, digest, and live stat without sealing a duplicate chunk copy;
									// borrow the already-retained immutable `change.before` image for rollback upon exact match.
									const limit = contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes;
									let verified: StableFilesystemCapture | undefined | null;
									try {
										const stat = await view.stat(change.target);
										if (!stat.isFile()) {
											verified = await captureFileDigest(change.target, limit, undefined, true, view, stat);
										} else if (stat.size > BigInt(limit)) {
											throw new Error(`file_too_large:${stat.size}`);
										} else if (stat.size !== BigInt(change.before.byteLength)) {
											verified = null;
										} else {
											verified = await captureFileDigest(change.target, limit, undefined, true, view, stat);
										}
									} catch (error) {
										if (isMissing(error)) verified = undefined;
										else throw error;
									}
									if (
										verified === null ||
										(verified &&
											(verified.bytesRead !== change.before.byteLength ||
												`sha256:${verified.hash}` !== contentDigest(change.before)))
									) {
										throw new Error(`resource changed before commit: ${change.resource}`);
									}
									current = verified
										? {
												content: change.before,
												mode: process.platform === "win32" ? 0 : Number(verified.stat.mode & 511n),
												identity: verified.stat,
											}
										: undefined;
								} else {
									current = await readRegularState(change.target, undefined, view, contents);
								}
								baselines.set(change, current);
								if (!matchesSandboxBaseline(change, current))
									throw new Error(`resource changed before commit: ${change.resource}`);
								if (process.platform !== "win32" && isSandboxFileChange(change)) {
									const currentFile = current as RegularFileState | undefined;
									if (
										objects.has("1:" + change.target) &&
										change.beforeMode !== undefined &&
										currentFile?.mode !== change.beforeMode
									)
										throw new Error(`resource changed before commit: ${change.resource}`);
								}
								if (change.accessMode) await access(await view.realpath(change.target), change.accessMode);
								if (isSandboxFileChange(change) && change.aliases)
									await assertFileAliases(
										change.root,
										change.target,
										change.aliases,
										(current as RegularFileState | undefined)?.identity,
										view,
									);
								await verifyDescriptor(change);
							});
						}
						await view.verify();
						assertRootBindings();
						// Read-only source proofs finish before opening writable objects; every adapter validates before staging names.
						if (readonlySource) {
							await openDescriptors(changes.filter((change) => isSandboxFileChange(change)));
							await mapFilesystem(changes, verifyDescriptor);
						}
						const isSameExistingObject = (change: SandboxFileChange): boolean => {
							const reference = change.object;
							if (!reference?.before) return false;
							const group = objects.get(`1:${reference.path}`)!;
							const prior = baselines.get(change) as RegularFileState | undefined;
							const sourceState = baselines.get(group.source) as RegularFileState | undefined;
							return Boolean(
								prior?.identity &&
									sourceState?.identity &&
									prior.identity.dev === sourceState.identity.dev &&
									prior.identity.ino === sourceState.identity.ino,
							);
						};
						if (process.platform !== "win32") {
							for (const change of changes) {
								if (
									!isSandboxFileChange(change) ||
									change.validationOnly ||
									change.after === undefined ||
									change.afterMode === undefined
								)
									continue;
								const isCrossObjectLink =
									(!change.object && objects.has("0:" + change.target)) ||
									Boolean(change.object && !change.object.before) ||
									(Boolean(change.object?.before) && !isSameExistingObject(change));
								if (
									isCrossObjectLink &&
									resolveCommitMode(baselines.get(change) as RegularFileState | undefined, change) !==
										change.afterMode
								) {
									throw new Error("inconsistent linked permissions");
								}
							}
						}
						const toStage: {
							readonly change: SandboxFileChange;
							readonly stagingDir: string;
							readonly stageMode: number | undefined;
						}[] = [];
						for (const change of changes) {
							if (
								!change.validationOnly &&
								isSandboxFileChange(change) &&
								!change.operation &&
								!change.object &&
								change.after !== undefined
							) {
								const stagingDir = change.before !== undefined ? path.dirname(change.target) : change.root;
								const stageMode = objects.has("0:" + change.target)
									? (change.afterMode ?? 0o644)
									: resolveCommitMode(baselines.get(change) as RegularFileState | undefined, change);
								toStage.push({ change, stagingDir, stageMode });
							}
						}
						// Qualify batch syncfs by verified mount identity and open per-mount errseq_t cursors before any staged write begins.
						if (toStage.length > 1 && process.platform === "linux" && nativeFilesystem) {
							const seenDirs = new Set<string>();
							try {
								for (const { stagingDir } of toStage) {
									if (seenDirs.has(stagingDir)) continue;
									seenDirs.add(stagingDir);
									const bfd = openSync(stagingDir, fsConstants.O_RDONLY | fsConstants.O_DIRECTORY);
									let kept = false;
									let unsupportedAbi = false;
									try {
										nativeBarrierRequest.writeInt32LE(bfd, 0);
										nativeBarrierRequest.writeUInt32LE(0, 4);
										const qualified = nativeFilesystem(-20, nativeBarrierRequest);
										if (qualified === undefined) {
											unsupportedAbi = true;
										} else if (qualified === 1) {
											const mntId = nativeBarrierRequest.readBigUInt64LE(8);
											if (!syncBarriers.has(mntId)) {
												syncBarriers.set(mntId, bfd);
												kept = true;
											}
										}
									} finally {
										if (!kept) closeSync(bfd);
									}
									if (unsupportedAbi) break;
								}
							} catch {
								for (const bfd of syncBarriers.values()) {
									try {
										closeSync(bfd);
									} catch {}
								}
								syncBarriers.clear();
							}
						}
						let asyncStage: typeof toStage;
						const mtimePending: [string, bigint | string | undefined][] = [];
						if (process.platform === "linux" && syncBarriers.size > 0) {
							asyncStage = [];
							const fsCfg = speculativeConfig().filesystem;
							const stageScratch = Buffer.allocUnsafe(Math.max(1, fsCfg.chunkBytes));
							const stageSlice = createEventLoopSlice();
							for (const item of toStage) {
								const yieldStage = stageSlice();
								if (yieldStage) {
									await yieldStage;
									assertRootBindings();
								}
								const { change, stagingDir, stageMode } = item;
								if (canWriteContentDirectSync(change.after!, stageScratch.length)) {
									hadStaged = true;
									const temporary = path.join(stagingDir, `${SANDBOX_STAGING_FILE_PREFIX}${randomUUID()}.tmp`);
									const resolvedRoot = path.resolve(change.root);
									const mtimeApplied = writeExclusiveDirectSync(
										temporary,
										stageMode,
										change.after!,
										stageScratch,
										{
											onCreated: (bound) => staging.register(change.root, temporary, bound, change),
											chmod: true,
											syncBarriers,
											modified: change.afterModified,
											rootBinding: useRootPublish ? rootBindings.get(resolvedRoot) : undefined,
											root: resolvedRoot,
											checkRootBroken,
										},
									);
									if (!mtimeApplied && change.afterModified !== undefined) {
										mtimePending.push([temporary, change.afterModified]);
									}
									continue;
								}
								asyncStage.push(item);
							}
						} else {
							asyncStage = toStage;
						}
						if (asyncStage.length) {
							hadStaged = true;
							await mapFilesystem(asyncStage, async ({ change, stagingDir, stageMode }) => {
								const resolvedRoot = path.resolve(change.root);
								const { target: temporary, mtimeApplied } = await stageAtomicWrite(
									change.after!,
									stageMode,
									stagingDir,
									syncBarriers,
									(createdPath, bound) => staging.register(change.root, createdPath, bound, change),
									{
										modified: change.afterModified,
										rootBinding: useRootPublish ? rootBindings.get(resolvedRoot) : undefined,
										root: resolvedRoot,
										checkRootBroken,
									},
								);
								if (!mtimeApplied && change.afterModified !== undefined) {
									mtimePending.push([temporary, change.afterModified]);
								}
							});
						}
						assertRootBindings();
						if (mtimePending.length) await restoreModifiedTimes(mtimePending);
						if (syncBarriers.size > 0) {
							for (const barrierFd of syncBarriers.values()) {
								nativeBarrierRequest.writeInt32LE(barrierFd, 0);
								nativeBarrierRequest.writeUInt32LE(1, 4);
								const rc = nativeFilesystem!(-20, nativeBarrierRequest);
								if (rc !== 0) throw new Error(`sandbox commit durability barrier failed (${String(rc)})`);
							}
						}
						// Pin every source name before any destination is removed or replaced; cycles use the same transaction.
						for (const change of changes)
							if (isSandboxFileChange(change) && change.object) {
								const reference = change.object;
								const group = objects.get(`${Number(reference.before)}:${reference.path}`)!;
								const sourceState = baselines.get(group.source) as RegularFileState | undefined;
								if (isSameExistingObject(change)) continue;
								const source = reference.before ? reference.path : staging.get(group.source)!.target;
								const linkDir = change.before !== undefined ? path.dirname(change.target) : change.root;
								const temporary = path.join(linkDir, `${SANDBOX_STAGING_FILE_PREFIX}${randomUUID()}.tmp`);
								hadStaged = true;
								if (reference.before) nativeStarted = true;
								const resolvedRoot = path.resolve(change.root);
								const binding = useRootPublish ? rootBindings.get(resolvedRoot) : undefined;
								const relSrc = binding ? relativeFilesystemPath(resolvedRoot, source) : undefined;
								const relDst = binding ? relativeFilesystemPath(resolvedRoot, temporary) : undefined;
								const dstSplit = relDst ? splitRelativePublishPath(relDst) : undefined;
								const normSrc = relSrc ? path.posix.normalize(slash(relSrc)) : undefined;
								let linkedAtRoot = false;
								if (
									binding &&
									dstSplit &&
									normSrc &&
									!normSrc.startsWith("/") &&
									!normSrc.split("/").includes("..")
								) {
									const res = nativePublishAtRoot(binding.fd, 6, 0, dstSplit.parent, dstSplit.base, normSrc);
									if (!res) {
										throw new Error(`sandbox staging link unavailable: ${temporary}`);
									}
									if (res.rc === 0) {
										linkedAtRoot = true;
									} else {
										const code = getSystemErrorName(res.rc);
										if (code === "ELOOP") {
											throw new Error(`sandbox path contains symlink: ${slash(relDst!)}`);
										}
										if (code === "EXDEV") {
											throw new Error(`sandbox commit path escapes workspace: ${relDst!}`);
										}
										throw Object.assign(new Error(`sandbox staging link failed: ${temporary}: ${code}`), { code });
									}
								}
								if (!linkedAtRoot) {
									assertRootBindings();
									await link(source, temporary);
									assertRootBindings();
								}
								staging.register(change.root, temporary, linkedAtRoot, change);
								if (reference.before) {
									assertRootBindings();
									const linked = await view.stat(temporary);
									assertRootBindings();
									if (linked.dev !== sourceState!.identity!.dev || linked.ino !== sourceState!.identity!.ino)
										throw new Error("file object changed while linking");
								}
							}
						const writtenDescriptors: [SandboxFileChange, FileHandle][] = [];
						for (const group of objects.values())
							if (group.write || group.mode !== undefined) {
								nativeStarted = true;
								if (group.write) {
									await writeContent(group.handle!, group.write.after!, group.source.before);
									if (writtenIdentities && !group.write.validationOnly) {
										writtenDescriptors.push([group.write, group.handle!]);
									}
								}
								if (group.mode !== undefined && process.platform !== "win32")
									await group.handle!.chmod(group.mode);
							}
						if (useRootPublish) assertRootBindings();
						let needsRootRecheck = false;
						const tryRootPublish = (
							change: SandboxWorkspaceChange,
							op: 0 | 1 | 2 | 3,
							mode: number,
							src: string,
						): "done" | "fallback" => {
							if (!useRootPublish) return "fallback";
							if (needsRootRecheck) {
								needsRootRecheck = false;
								assertRootBindings();
							}
							const resolvedRoot = path.resolve(change.root);
							const binding = rootBindings.get(resolvedRoot);
							if (!binding) return "fallback";
							const split = splitRelativePublishPath(change.resource);
							if (!split) return "fallback";
							let payloadSrc = src;
							if (op === 0 || op === 1) {
								const relSrc = relativeFilesystemPath(resolvedRoot, src);
								if (!relSrc) return "fallback";
								const normSrc = path.posix.normalize(slash(relSrc));
								if (!normSrc || normSrc.startsWith("/") || normSrc.split("/").includes("..")) return "fallback";
								payloadSrc = normSrc;
							}
							const res = nativePublishAtRoot(binding.fd, op, mode, split.parent, split.base, payloadSrc);
							if (!res) {
								if (!hasTransactionSideEffects()) {
									useRootPublish = false;
									return "fallback";
								}
								throw new Error(`sandbox commit target unavailable: ${change.target}`);
							}
							if (res.rc === 0) return "done";
							const code = getSystemErrorName(res.rc);
							if (op === 2 && res.created) {
								applied.push(change);
								throw Object.assign(
									new Error(`sandbox commit directory mode failed after creation: ${change.target}: ${code}`),
									{ code },
								);
							}
							if (code === "ENOENT" && !res.parentResolved) {
								assertRootBindings();
								return "fallback";
							}
							if (op === 0 && code === "EINVAL") {
								assertRootBindings();
								return "fallback";
							}
							if ((code === "ENOSYS" || code === "EBADF") && !hasTransactionSideEffects()) {
								assertRootBindings();
								useRootPublish = false;
								return "fallback";
							}
							if (code === "ELOOP")
								throw new Error(`sandbox path contains symlink: ${slash(change.resource)}`);
							if (code === "EXDEV")
								throw new Error(`sandbox commit path escapes workspace: ${change.resource}`);
							throw Object.assign(
								new Error(`sandbox commit target failed: ${change.target}: ${code}`),
								{ code },
							);
						};
						const applySlice = createEventLoopSlice();
						for (const change of orderWorkspaceChanges(
							changes.filter((change) => !change.validationOnly),
							(change) => ({
								change,
								depth: slash(change.resource).split("/").filter(Boolean).length,
								key: filesystemPathKey(change.target),
							}),
						)) {
							const yieldApply = applySlice();
							if (yieldApply) {
								await yieldApply;
								assertRootBindings();
							}
							if (useRootPublish) {
								const entry: BoundRelativeEntry = {
									root: path.resolve(change.root),
									relative: change.resource,
									target: change.target,
								};
								if (change.kind === "directory") {
									if (!change.after) {
										await removeAtBoundRoot(rootBindings, entry, {
											isDir: true,
											requireRegular: false,
											allowMissing: false,
											checkRootBroken,
											fallbackRemove: () => rmdir(change.target),
											label: "sandbox commit rmdir failed",
										});
										applied.push(change);
										continue;
									}
									if (!change.before) {
										const mode = change.operation === "mkdir" ? 0o777 : (change.after.mode & 0o777) | 0x10000;
										if (tryRootPublish(change, 2, mode, "") === "done") {
											applied.push(change);
											continue;
										}
									}
								} else if (change.kind === "symlink") {
									if (!change.after) {
										const removed = await removeAtBoundRoot(rootBindings, entry, {
											isDir: false,
											requireRegular: false,
											allowMissing: true,
											checkRootBroken,
											fallbackRemove: () => unlink(change.target),
											label: "sandbox commit symlink unlink failed",
										});
										if (removed === "removed" && change.before !== undefined) applied.push(change);
										continue;
									}
									if (!change.before && tryRootPublish(change, 3, 0, change.after.target) === "done") {
										applied.push(change);
										continue;
									}
								} else if (isSandboxFileChange(change) && !change.operation) {
									if (change.object && !staging.has(change)) continue;
									const stagedEntry = staging.get(change);
									if (stagedEntry) {
										const op: 0 | 1 = change.before === undefined ? 0 : 1;
										if (tryRootPublish(change, op, 0, stagedEntry.target) === "done") {
											staging.markPublished(stagedEntry, change);
											applied.push(change);
											continue;
										}
									} else {
										await removeAtBoundRoot(rootBindings, entry, {
											isDir: false,
											requireRegular: true,
											allowMissing: true,
											checkRootBroken,
											fallbackRemove: () => rm(change.target, { force: true }),
											label: "sandbox commit file delete failed",
										});
										if (change.before !== undefined) applied.push(change);
										continue;
									}
								}
							}
							if (rootBindings.size > 0) assertRootBindings();
							needsRootRecheck = true;
							const firstMissing = await assertCommitTarget(change, undefined, view);
							const ensureParents = async () => {
								if (
									firstMissing === undefined ||
									(change.kind !== "symlink" && firstMissing === path.resolve(change.target))
								)
									return;
								const added: string[] = [];
								try {
									await createParentDirectories(change.root, change.target, view, added, firstMissing);
								} finally {
									const resolvedRoot = path.resolve(change.root);
									for (const dir of added)
										createdDirectories.push({
											root: resolvedRoot,
											relative: relativeFilesystemPath(resolvedRoot, dir) ?? "",
											target: dir,
										});
								}
							};
							if (change.kind === "directory") {
								if (!change.after) {
									await rmdir(change.target);
									applied.push(change);
								} else if (!change.before) {
									await ensureParents();
									const mode = change.operation === "mkdir" ? undefined : change.after.mode;
									await mkdir(change.target, { mode });
									applied.push(change);
									if (mode !== undefined && process.platform !== "win32") await chmod(change.target, mode);
								} else if (process.platform !== "win32" && change.before.mode !== change.after.mode) {
									await chmod(change.target, change.after.mode);
									applied.push(change);
								}
								continue;
							}
							if (change.kind === "symlink") {
								if (!change.after) {
									try {
										await unlink(change.target);
										if (change.before !== undefined) applied.push(change);
									} catch (error) {
										if (!isMissing(error)) throw error;
									}
								} else {
									await ensureParents();
									if (!change.before) {
										await symlink(change.after.target, change.target);
									} else {
										await replaceSymlink(change.after.target, change.target);
									}
									applied.push(change);
								}
								continue;
							}
							if (change.object && !staging.has(change)) continue;
							if (change.operation && !change.object) {
								// Native writes are authoritative from their first file effect; created parents still roll back.
								await ensureParents();
								let descriptor = descriptors.get(change);
								if (descriptor) {
									applied.push(change);
								} else {
									// Exclusive creation already gives an empty file; only existing files need truncation.
									descriptor = await open(change.target, "wx", 0o666);
									descriptors.set(change, descriptor);
									applied.push(change);
								}
								await writeContent(descriptor, change.after!, change.before);
								if (writtenIdentities) writtenDescriptors.push([change, descriptor]);
								continue;
							}
							const stagedEntry = staging.get(change);
							if (stagedEntry) {
								const temporary = stagedEntry.target;
								await ensureParents();
								if (change.before === undefined) {
									await publishNewFile(temporary, change.target, () => {
										applied.push(change);
									});
									staging.markPublished(stagedEntry, change);
								} else {
									try {
										await replaceFile(temporary, change.target);
									} catch (error) {
										if (
											process.platform !== "win32" ||
											!(change.object || change.aliases) ||
											!hasErrorCode(error, "EPERM")
										)
											throw error;
										// NTFS can deny replacement of an open name while allowing its unlink. Retained handles stay on the old object.
										nativeStarted = true;
										await unlink(change.target);
										await replaceFile(temporary, change.target);
									}
									staging.markPublished(stagedEntry, change);
									applied.push(change);
								}
							} else {
								await rm(change.target, { force: true });
								if (change.before !== undefined) applied.push(change);
							}
						}
						assertRootBindings();
						await restoreModifiedTimes(
							changes.flatMap((change) =>
								isSandboxFileChange(change) && change.operation
									? [[change.target, change.afterModified] as const]
									: [],
							),
						);
						let directoryBytes = 0;
						const createdEntries = new Map(
							(inputs ? changes : [])
								.filter((change) => change.kind === "directory" && change.operation && change.after)
								.map((change) => [change.target, [] as string[]]),
						);
						if (inputs)
							for (const change of changes)
								if (!change.validationOnly && change.after)
									createdEntries.get(path.dirname(change.target))?.push(path.basename(change.target));
						// Directories are read at once; what their listings retain is decided in order.
						const listed = await mapFilesystem(
							changes.filter(
								(change): change is SandboxDirectoryChange =>
									!change.validationOnly && change.kind === "directory" && !!change.after,
							),
							async (change) => ({
								change,
								names: await verifySandboxDirectoryAfter(change, view),
							}),
						);
						for (const { change, names: observed } of listed) {
							if (!inputs || (inputRoot !== undefined && path.resolve(change.root) !== inputRoot)) continue;
							const names = observed ?? createdEntries.get(change.target);
							const bytes = names ? estimateStructuredBytes(names) : 0;
							const retain = directoryBytes + bytes <= speculativeConfig().filesystem.maxTreeBytes;
							if (retain) directoryBytes += bytes;
							inputs.set(change.target, { names: retain ? names : undefined });
						}
						try {
							await view.verify();
							assertRootBindings();
						} catch (error) {
							throw effectCommitFailure(error, hasTransactionSideEffects() ? "poisoned" : "recoverable");
						}
						if (writtenIdentities && writtenDescriptors.length) {
							await mapFilesystem(writtenDescriptors, async ([change, descriptor]) => {
								writtenIdentities.set(change, await descriptor.stat({ bigint: true }));
							});
						}
						committed = true;
					} catch (error) {
						inputs?.clear();
						checkRootBroken();
						if (
							nativeStarted ||
							(rootBindingBroken && hasTransactionSideEffects()) ||
							isPoisonedEffectCommit(error) ||
							applied.some((change) => isSandboxFileChange(change) && (change.operation || change.aliases))
						) {
							pendingFailure = {
								cause: error,
								disposition: "poisoned",
								message: rootBindingBroken
									? "sandbox commit root binding changed after writes began; effects cannot be safely rolled back"
									: "native file write began; its effects cannot be safely replayed or rolled back",
							};
						} else if (applied.length === 0 && createdDirectories.length === 0) {
							pendingFailure = { cause: error, disposition: "recoverable" };
						} else {
							try {
								await restoreChanges(applied, baselines, view, contents, {
									bindings: rootBindings,
									staging,
									assertBound: assertRollbackRootBound,
									checkBroken: checkRootBroken,
								});
								const seenDirs = new Set<string>();
								for (const entry of [...createdDirectories].sort(
									(left, right) => right.target.length - left.target.length,
								)) {
									if (seenDirs.has(entry.target)) continue;
									seenDirs.add(entry.target);
									assertRollbackRootBound();
									await removeAtBoundRoot(rootBindings, entry, {
										isDir: true,
										requireRegular: false,
										allowMissing: true,
										checkRootBroken,
										fallbackRemove: () => rmdir(entry.target),
										label: "sandbox rollback rmdir failed",
									});
								}
								assertRollbackRootBound();
								pendingFailure = { cause: error, disposition: "recoverable" };
							} catch (rollbackError) {
								pendingFailure = {
									cause: new AggregateError([error, rollbackError], "sandbox commit and rollback both failed", {
										cause: error,
									}),
									disposition: "poisoned",
									message: "sandbox commit failed and the original workspace could not be fully restored",
								};
							}
						}
					} finally {
						for (const barrierFd of syncBarriers.values()) {
							try {
								closeSync(barrierFd);
							} catch {}
						}
						syncBarriers.clear();
						const closed = await Promise.allSettled(
							[...descriptors.values()].map((descriptor) => descriptor.close()),
						);
						checkRootBroken();
						let stagingCleanupError: unknown;
						if (staging.size > 0) {
							try {
								await staging.cleanupAll("sandbox staging cleanup failed");
							} catch (cleanupError) {
								stagingCleanupError = cleanupError;
							}
						}
						checkRootBroken();
						for (const { fd } of rootBindings.values()) {
							try {
								closeSync(fd);
							} catch {}
						}
						rootBindings.clear();
						const closeFailure = closed.find((result) => result.status === "rejected");
						if (stagingCleanupError !== undefined)
							throw new EffectCommitFailure(
								"poisoned",
								"sandbox staging cleanup failed; temporary workspace files may remain",
								pendingFailure !== undefined
									? new AggregateError(
											[pendingFailure.cause, stagingCleanupError],
											"sandbox commit and staging cleanup both failed",
											{ cause: pendingFailure.cause },
										)
									: stagingCleanupError,
							);
						if (!committed && rootBindingBroken && hasTransactionSideEffects())
							throw new EffectCommitFailure(
								"poisoned",
								pendingFailure?.disposition === "poisoned" && pendingFailure.message
									? pendingFailure.message
									: "sandbox commit root binding changed during transaction teardown; effects cannot be safely retried",
								pendingFailure?.cause ??
									new Error("sandbox commit root binding changed before transaction finalization"),
							);
						if (closeFailure)
							throw new EffectCommitFailure(
								"poisoned",
								"native file descriptor cleanup failed; completion is unknown",
								pendingFailure !== undefined
									? new AggregateError(
											[pendingFailure.cause, closeFailure.reason],
											"sandbox commit and descriptor cleanup both failed",
											{ cause: pendingFailure.cause },
										)
									: closeFailure.reason,
							);
						if (pendingFailure !== undefined) {
							if (pendingFailure.disposition === "poisoned")
								throw isPoisonedEffectCommit(pendingFailure.cause)
									? pendingFailure.cause
									: new EffectCommitFailure(
											"poisoned",
											pendingFailure.message ?? errorMessage(pendingFailure.cause),
											pendingFailure.cause,
										);
							throw effectCommitFailure(pendingFailure.cause, "recoverable", pendingFailure.message);
						}
					}
					if (inputs)
						for (const change of changes)
							if (
								!change.validationOnly &&
								(inputRoot === undefined || path.resolve(change.root) === inputRoot) &&
								(isSandboxFileChange(change) || !change.after)
							)
								inputs.set(
									change.target,
									change.kind === "directory" || change.kind === "symlink" ? null : (change.after ?? null),
								);
					const mutatedByRoot = new Map<string, string[]>();
					for (const change of changes) {
						if (change.validationOnly) continue;
						let list = mutatedByRoot.get(change.root);
						if (!list) mutatedByRoot.set(change.root, (list = []));
						list.push(change.target);
					}
					if (mutatedByRoot.size && process.platform === "linux" && !this.lifetime.sealed) {
						for (const [root, targets] of mutatedByRoot) this.recordKnownWrites(root, targets);
						setImmediate(() => {
							for (const root of mutatedByRoot.keys()) this.prewarm(root);
						});
					}
					return execution.output;
				},
				view,
			),
			).catch((error) => {
				throw enteredCommit ? error : effectCommitFailure(error, "recoverable");
			});
		})()
			.catch((error) => {
				throw effectCommitFailure(error, "poisoned");
			})
			.finally(async () => {
				await Promise.allSettled([release?.(), releaseChanges?.()]);
			});
		return this.lifetime.track(commit);
	}
	async fork(options: SandboxWorkspaceBranchOptions): Promise<WorldBranch<ToolSettlement>> {
		this.assertOpen();
		const sourceRoot = path.resolve(options.cwd);
		const parent = this.checkpoint(options.parentCheckpoint, sourceRoot);
		return this.createBranch(
			await this.capture(options, parent),
			sourceRoot,
			options.action,
			parent,
			options.validate,
			options.verifyUnderLocks,
		);
	}
	async capture(
		options: Omit<SandboxWorkspaceBranchOptions, "action" | "parentCheckpoint">,
		parent?: WorkspaceCheckpoint,
		processDirectories?: WorkspaceDirectoryReads,
	): Promise<WorkspaceExecutionSnapshot> {
		this.assertOpen();
		const sourceRoot = path.resolve(options.cwd);
		const parentPools = collectCheckpointPools(parent);
		const releaseParent = retainPools(parentPools);
		let capturedSnapshot: WorkspaceExecutionSnapshot | undefined;
		try {
			const resolvedDriver = await this.resolveDriver(
				options.driver === "auto" || options.driver === undefined
					? { ...options, driver: "in_memory" }
					: options,
			);
			return await this.withPrivateWorkspace(
				sourceRoot,
				resolvedDriver.driver,
				options,
				async (workspace) => {
					options.signal?.throwIfAborted();
					const capturePre = () => captureSandboxStructure(workspace, true, options.signal);
					const before = options.tracksChanges
						? undefined
						: parent
							? resolvedDriver.driver === "in_memory"
								? await withRetainedFilesystemReadView(capturePre)
								: await capturePre()
							: workspace.initialStructure;
					options.signal?.throwIfAborted();
					const result = await options.execute(workspace);
					options.signal?.throwIfAborted();
					const finalizeCapture = async () => {
						if (options.tracksChanges && !("output" in result)) {
							throw new Error("self-tracked workspace execution omitted captured changes");
						}
						const captured =
							"output" in result
								? result
								: {
										output: result,
										changes: await captureWorkspaceChanges(workspace, before!),
									};
						const changes = ownSandboxChanges(captured.changes);
						if (workspace.processCoverage) {
							if (changes.some((change) => !change.validationOnly)) workspace.processCoverage.observeWrite();
							const plan = workspace.processCoverage.plan();
							if (plan)
								throw new UnprovenWorkspaceRead("workspace observation requires another private capture", plan);
							if (!parent && options.adoptable !== false) {
								const valid = await options.validate?.();
								if (valid?.status !== "valid")
									throw new UnprovenWorkspaceRead(
										valid?.cause?.detail ?? valid?.cause?.code ?? "private execution is unproven",
									);
							}
						}
						return (capturedSnapshot = {
							output: captured.output,
							changes,
							executionMetrics: { ...options.executionMetrics?.() },
							dispose: retainPools(new Set([...collectChangePools(changes), ...parentPools])),
						});
					};
					return resolvedDriver.driver === "in_memory"
						? withRetainedFilesystemReadView(finalizeCapture)
						: finalizeCapture();
				},
				parent,
				processDirectories,
			);
		} catch (error) {
			await capturedSnapshot?.dispose?.();
			throw error;
		} finally {
			await releaseParent();
		}
	}
	private trackBackground(task: Promise<unknown>): void {
		const tracked = task.then(() => undefined, () => undefined);
		this.stagingTasks.add(tracked);
		void tracked.finally(() => {
			this.stagingTasks.delete(tracked);
		});
	}
	private invalidateStagedOverlays(watchKey: string): Promise<void> {
		const controller = this.stagingControllers.get(watchKey);
		if (controller) {
			this.stagingControllers.delete(watchKey);
			controller.abort();
		}
		const pending: Promise<unknown>[] = [...(this.activeStaging.get(watchKey) ?? [])];
		const staged = this.stagedOverlays.get(watchKey);
		if (staged?.length) {
			this.stagedOverlays.delete(watchKey);
			for (const item of staged) {
				const closing = item.close();
				this.trackBackground(closing);
				pending.push(closing);
			}
		}
		return pending.length ? Promise.allSettled(pending).then(() => undefined) : Promise.resolve();
	}
	private sharedAtimeShield(
		sourceRoot: string,
		baseline: SourceBaselineEntry,
		signal?: AbortSignal,
	): Promise<SharedLiveOverlayAtimeShield | undefined> {
		if (!baseline.atimeShield) {
			baseline.atimeShield = createPromotableTask(async () => {
				if (!LINUX_O_NOATIME) return undefined;
				const shieldRoot = await mkdtemp(path.join(speculativeTempDir(), "pi-workspace-shield-"));
				try {
					const built = await prepareLiveOverlayAtimeShield(
						sourceRoot,
						shieldRoot,
						baseline.original,
						baseline.captured.files,
						undefined,
						undefined,
						undefined,
						(rel, liveStat) => refreshLiveOverlayAtime(baseline.original, baseline.liveOverlayCache, rel, liveStat, baseline.captured.snapshot),
						this.atimeShieldPool,
					);
					if (!built) {
						await removeOwnedTree(shieldRoot).catch(() => {});
						return undefined;
					}
					const shared = createSharedAtimeShield(built, async () => {
						this.atimeShieldPool.recycle(built, baseline.original);
						await removeOwnedTree(shieldRoot).catch(() => {});
					});
					baseline.resolvedAtimeShield = shared;
					return shared;
				} catch {
					await removeOwnedTree(shieldRoot).catch(() => {});
					return undefined;
				}
			});
		}
		return baseline.atimeShield.join(signal);
	}
	private async mountLiveOverlayBase(
		sourceRoot: string,
		input: {
			readonly captured: WorkspaceCapturedVersions;
			readonly original: ReadonlyMap<string, BigIntStats>;
			readonly liveOverlayCache?: LiveOverlayBaselineCache;
			readonly baseline?: SourceBaselineEntry;
			readonly thinkfsGeneration?: ThinkfsBaselineGeneration;
		},
		overlayOpts: LiveOverlayMountOptions,
		leases: LeaseScope,
		signal?: AbortSignal,
	) {
		const driver = overlayOpts.driver ?? "overlayfs";
		const root = leases.adopt(await mkdtemp(path.join(speculativeTempDir(), "pi-workspace-")), (dir) => removeOwnedTree(dir));
		const processRoot = path.join(root, "process");
		await mkdir(processRoot);
		let overlay: MountedLiveOverlay;
		let atimeShield: LiveOverlayAtimeShield | undefined;
		if (driver === "thinkfs") {
			signal?.throwIfAborted();
			overlay = leases.adopt(
				await this.thinkfsManager.mountBranch({
					sourceRoot,
					privateRoot: root,
					needsInit: false,
					baselineGeneration: input.thinkfsGeneration ?? input.baseline?.thinkfsGeneration,
					options: overlayOpts,
					signal,
				}),
				(mount) => {
					this.trackBackground(mount.close());
				},
			);
		} else {
			const overlayCapability = await this.overlayfsCapabilities.capability(overlayOpts);
			const preservesLowerAtime = Boolean(overlayCapability.available && overlayCapability.preservesLowerAtime);
			const preservesHardlinks = Boolean(overlayCapability.available && overlayCapability.preservesHardlinks);
			if (!preservesLowerAtime && input.baseline) {
				const shared = await this.sharedAtimeShield(sourceRoot, input.baseline, signal);
				const releaseShield = shared?.retain();
				if (shared && releaseShield) {
					leases.defer(releaseShield);
					atimeShield = shared;
				}
			}
			if (!preservesLowerAtime && !atimeShield) {
				const built = await prepareLiveOverlayAtimeShield(
					sourceRoot,
					path.join(root, "shield"),
					input.original,
					input.captured.files,
					signal,
					undefined,
					undefined,
					(rel, liveStat) => refreshLiveOverlayAtime(input.original, input.liveOverlayCache ?? input.baseline?.liveOverlayCache, rel, liveStat, input.captured.snapshot),
					this.atimeShieldPool,
				);
				if (built) {
					leases.defer(() => this.atimeShieldPool.recycle(built, input.original));
					atimeShield = built;
				}
			}
			signal?.throwIfAborted();
			overlay = leases.adopt(
				await mountLinuxOverlayfs({
					lowerRoot: sourceRoot,
					extraLowerDirs: atimeShield ? atimeShield.roots : undefined,
					privateRoot: root,
					preserveHardlinks: preservesHardlinks,
					options: overlayOpts,
					capabilityRegistry: this.overlayfsCapabilities,
				}),
				(mount) => mount.close(),
			);
		}
		const pins: Awaited<ReturnType<typeof pinFilesystemObject>>[] = [];
		leases.defer(() => settleFilesystem(pins, (handle) => handle.close()));
		const pinObject = async (target: string) => {
			const handle = await pinFilesystemObject(target);
			pins.push(handle);
			return handle.stat;
		};
		const pinObjectSync = (target: string) => {
			const handle = pinFilesystemObjectSync(target);
			pins.push(handle);
			return handle.stat;
		};
		const overlayRootStat = await lstat(overlay.root, { bigint: true });
		if (
			!(await canSynthesizeLiveOverlay(
				overlay.root,
				input.original,
				overlayRootStat,
				atimeShield?.paths,
				driver === "thinkfs" && !overlay.preservesHardlinks,
				driver === "thinkfs" ? (input.liveOverlayCache ?? input.baseline?.liveOverlayCache)?.bindings : undefined,
			))
		)
			return undefined;
		return { driver, root, processRoot, overlay, overlayRootStat, atimeShield, pinObject, pinObjectSync, primedDirs: new Set<string>() };
	}
	private async finalizeLiveOverlay(
		sourceRoot: string,
		base: NonNullable<Awaited<ReturnType<WorkspaceSandboxService["mountLiveOverlayBase"]>>>,
		input: {
			readonly captured: WorkspaceCapturedVersions;
			readonly original: ReadonlyMap<string, BigIntStats>;
			readonly liveOverlayCache: LiveOverlayBaselineCache;
			readonly baseline?: SourceBaselineEntry;
		},
		native: boolean,
		signal?: AbortSignal,
		cursorClean = false,
		knownSourceStats?: ReadonlyMap<string, BigIntStats>,
		observedAtimes?: Map<string, BigIntStats>,
	) {
		const thinkfsPhysical = base.overlay.driver === "thinkfs";
		const liveOverlayCache =
			Boolean(input.liveOverlayCache.preservesHardlinks) === base.overlay.preservesHardlinks &&
			Boolean(input.liveOverlayCache.thinkfsPhysical) === thinkfsPhysical
				? input.liveOverlayCache
				: buildLiveOverlayCache(
						input.original,
						base.overlay.preservesHardlinks,
						thinkfsPhysical,
					);
		if (input.baseline && input.baseline.liveOverlayCache !== liveOverlayCache) {
			input.baseline.liveOverlayCache = liveOverlayCache;
		}
		const extraPhysicalRows = thinkfsPhysical
			? await resolveThinkfsBindings(base.overlay.root, base.overlayRootStat, input.original, liveOverlayCache, signal)
			: undefined;
		if (thinkfsPhysical && !extraPhysicalRows) return undefined;
		const preseeded = await collectPreseededOverlayStats(
			sourceRoot,
			base.overlay.root,
			base.overlay.upperRoot,
			base.overlayRootStat,
			input.original,
			signal,
			base.atimeShield,
			(rel, liveStat) => {
				refreshLiveOverlayAtime(input.original, liveOverlayCache, rel, liveStat, input.captured.snapshot);
				observedAtimes?.set(rel, liveStat);
			},
			cursorClean,
			base.primedDirs,
			knownSourceStats,
		);
		if (signal?.aborted) return undefined;
		const metadata = await preserveLiveOverlayMetadata(
			sourceRoot,
			base.overlay.root,
			base.overlay.upperRoot,
			base.processRoot,
			native,
			input.original,
			base.overlayRootStat,
			liveOverlayCache,
			preseeded?.stats,
			preseeded?.sources,
			preseeded?.synthesizedShield,
			base.pinObject,
			base.pinObjectSync,
			signal,
			extraPhysicalRows,
		);
		let initialStructure = await synthesizeLiveOverlayStructure(
			base.overlay.root,
			input.captured.snapshot,
			input.original,
			base.overlayRootStat,
			liveOverlayCache,
			preseeded?.stats,
			preseeded?.synthesizedShield,
			signal,
			extraPhysicalRows,
		);
		if (preseeded?.hasUpper && base.overlay.driver !== "thinkfs") {
			initialStructure = await createOverlayStructureCapture(
				base.overlay.root,
				{
					baseline: initialStructure,
					device: String(base.overlayRootStat.dev),
					upperRoot: base.overlay.upperRoot,
					preserveHardlinks: base.overlay.preservesHardlinks,
				},
				undefined,
				true,
			)();
		}
		const clock =
			base.overlay.driver === "thinkfs"
				? { path: base.overlay.sharedDir, links: 0 as const, roots: [base.overlay.sharedDir, path.join(base.overlay.sharedDir, "data")] }
				: { path: base.overlay.upperRoot, links: 0 as const, roots: [base.overlay.upperRoot, base.overlay.workRoot] };
		const clockHandle = await openWorkspaceChangeClock({ sandboxRoot: base.overlay.root, clock });
		try {
			await advanceWorkspaceChangeClock(clockHandle, initialStructure);
		} finally {
			await clockHandle.handle.close();
		}
		return {
			root: base.root,
			processRoot: base.processRoot,
			overlay: base.overlay,
			overlayRootStat: base.overlayRootStat,
			metadata,
			initialStructure,
		};
	}
	private async mountFastLiveOverlay(
		sourceRoot: string,
		input: {
			readonly captured: WorkspaceCapturedVersions;
			readonly original: ReadonlyMap<string, BigIntStats>;
			readonly liveOverlayCache: LiveOverlayBaselineCache;
			readonly baseline?: SourceBaselineEntry;
			readonly thinkfsGeneration?: ThinkfsBaselineGeneration;
		},
		overlayOpts: LiveOverlayMountOptions,
		leases: LeaseScope,
		native: boolean,
		signal?: AbortSignal,
		cursorClean = false,
		verifyFresh?: () => boolean,
	) {
		const base = await this.mountLiveOverlayBase(sourceRoot, input, overlayOpts, leases, signal);
		if (!base || signal?.aborted) return undefined;
		const finalized = await this.finalizeLiveOverlay(sourceRoot, base, input, native, signal, cursorClean);
		if (!finalized || (verifyFresh && !verifyFresh()) || !finalized.metadata.freeze()) return undefined;
		return finalized;
	}
	private isStagedRootFinalizedFresh(
		staged: StagedLiveOverlay,
		nowSec: bigint,
		rootAtimeNs: bigint | undefined,
		native = true,
	): boolean {
		return Boolean(
			staged.finalized &&
				staged.finalizedNative === native &&
				staged.finalizedAtSec !== undefined &&
				nowSec - staged.finalizedAtSec < RELATIME_SAFETY_MARGIN_SECONDS &&
				rootAtimeNs !== undefined &&
				rootAtimeNs === staged.finalizedRootAtimeNs,
		);
	}
	private async isStagedFinalizedFresh(
		sourceRoot: string,
		staged: StagedLiveOverlay,
		native: boolean,
		signal?: AbortSignal,
	): Promise<boolean> {
		const nowSec = BigInt(Math.floor(Date.now() / 1000));
		let rootAtimeNs: bigint | undefined;
		try {
			rootAtimeNs = lstatSync(sourceRoot, { bigint: true }).atimeNs;
		} catch {
			return false;
		}
		if (!this.isStagedRootFinalizedFresh(staged, nowSec, rootAtimeNs, native)) return false;
		if (staged.finalizedArmedSrc?.size) {
			const rootPrefix = sourceRoot.endsWith(path.sep) ? sourceRoot : `${sourceRoot}${path.sep}`;
			const slice = createEventLoopSlice(signal);
			for (const [rel, expectedAtime] of staged.finalizedArmedSrc) {
				const yieldPromise = slice();
				if (yieldPromise) await yieldPromise;
				let curSrc: BigIntStats;
				try {
					curSrc = lstatSync(rootPrefix + rel, { bigint: true });
				} catch {
					return false;
				}
				const orig = staged.baseline.original.get(rel);
				if (curSrc.atimeNs !== expectedAtime || (orig && !sameObservedNonAtimeStat(orig, curSrc))) {
					if (!orig || !sameFilesystemIdentity(orig, curSrc) || !staged.finalized) return false;
					refreshLiveOverlayAtime(
						staged.baseline.original,
						staged.baseline.liveOverlayCache,
						rel,
						curSrc,
						staged.baseline.captured.snapshot,
					);
				}
			}
		}
		if (staged.finalizedArmedShield?.size) {
			const slice = createEventLoopSlice(signal);
			for (const [, [shieldPath, expectedAtime]] of staged.finalizedArmedShield) {
				const yieldPromise = slice();
				if (yieldPromise) await yieldPromise;
				if (lstatSync(shieldPath, { bigint: true }).atimeNs !== expectedAtime) return false;
			}
		}
		return true;
	}
	private async prefinalizeStagedOverlay(
		sourceRoot: string,
		watchKey: string,
		cachedBaseline: SourceBaselineEntry,
		versions: ResourceVersionManager,
		cursor: ResourceVersionToken,
		mounted: NonNullable<Awaited<ReturnType<WorkspaceSandboxService["mountLiveOverlayBase"]>>>,
		signal?: AbortSignal,
	): Promise<
		| {
				readonly finalized?: NonNullable<Awaited<ReturnType<WorkspaceSandboxService["finalizeLiveOverlay"]>>>;
				readonly finalizedNative?: boolean;
				readonly finalizedAtSec?: bigint;
				readonly finalizedRootAtimeNs?: bigint;
				readonly finalizedArmedSrc?: Map<string, bigint>;
				readonly finalizedArmedShield?: ReadonlyMap<string, readonly [string, bigint]>;
		  }
		| undefined
	> {
		const beforeRootAtimeNs = lstatSync(sourceRoot, { bigint: true }).atimeNs;
		const policies = readOverlayAtimePolicies(sourceRoot, mounted.atimeShield?.roots[0]);
		const beforeSec = BigInt(Math.floor(Date.now() / 1000));
		const beforeSrcStats = new Map<string, BigIntStats>();
		const finalizedArmedSrc = new Map<string, bigint>();
		let finalizedArmedShield: Map<string, readonly [string, bigint]> | undefined;
		await refreshArmedSourceAtimes(
			sourceRoot,
			cachedBaseline.original,
			policies,
			beforeSec,
			signal,
			undefined,
			(rel, curSrc) => refreshLiveOverlayAtime(cachedBaseline.original, cachedBaseline.liveOverlayCache, rel, curSrc, cachedBaseline.captured.snapshot),
			undefined,
			finalizedArmedSrc,
			beforeSrcStats,
		);
		if (mounted.atimeShield?.entries.size) {
			finalizedArmedShield = new Map();
			for (const [rel, entry] of mounted.atimeShield.entries) {
				const shieldPolicy = entry.isDir ? policies.shieldDir : policies.shieldFile;
				if (entry.shieldPath && !isRelatimeDisarmed(entry.shieldStat, shieldPolicy, beforeSec))
					finalizedArmedShield.set(rel, [entry.shieldPath, entry.shieldStat.atimeNs]);
			}
		}
		const observedAtimes = new Map<string, BigIntStats>();
		const finalized = await this.finalizeLiveOverlay(
			sourceRoot,
			mounted,
			{
				captured: cachedBaseline.captured,
				original: cachedBaseline.original,
				liveOverlayCache: cachedBaseline.liveOverlayCache!,
				baseline: cachedBaseline,
			},
			true,
			signal,
			true,
			beforeSrcStats,
			observedAtimes,
		);
		const postDelta = versions.changesSince(cursor);
		const baselineDelta = cachedBaseline.baselineCursor ? versions.changesSince(cachedBaseline.baselineCursor) : undefined;
		if (
			!finalized ||
			signal?.aborted ||
			this.lifetime.sealed ||
			this.sourceBaselines.get(watchKey) !== cachedBaseline ||
			cachedBaseline.pendingWrites.size > 0 ||
			postDelta.uncertain ||
			postDelta.paths.length > 0 ||
			baselineDelta?.uncertain ||
			(baselineDelta && baselineDelta.paths.length > 0)
		)
			return undefined;
		const finalizedRootAtimeNs = lstatSync(sourceRoot, { bigint: true }).atimeNs;
		if (finalizedRootAtimeNs !== beforeRootAtimeNs) return {};
		if (finalizedArmedSrc?.size && observedAtimes.size)
			updateArmedAtimes(finalizedArmedSrc, observedAtimes, policies, BigInt(Math.floor(Date.now() / 1000)));
		return {
			finalized,
			finalizedNative: true,
			finalizedAtSec: beforeSec,
			finalizedRootAtimeNs,
			finalizedArmedSrc,
			finalizedArmedShield,
		};
	}
	private isLiveBaselineClean(
		watchKey: string,
		baseline: SourceBaselineEntry,
		versions: ResourceVersionManager | undefined,
	): boolean {
		if (
			!versions ||
			this.sourceBaselines.get(watchKey) !== baseline ||
			!baseline.baselineCursor?.watching ||
			baseline.baselineCursor.manager !== versions ||
			baseline.pendingWrites.size > 0
		)
			return false;
		const delta = versions.changesSince(baseline.baselineCursor);
		return !delta.uncertain && delta.paths.length === 0;
	}
	private scheduleStageLiveOverlay(sourceRoot: string, watchKey: string): void {
		if (process.platform !== "linux" || this.lifetime.sealed) return;
		const cachedBaseline = this.sourceBaselines.get(watchKey);
		const overlayOpts = this.liveOverlayOptions.get(watchKey);
		if (
			!cachedBaseline ||
			!overlayOpts ||
			!cachedBaseline.liveOverlayCache ||
			!cachedBaseline.captured.snapshot.complete ||
			!cachedBaseline.baselineCursor?.watching
		)
			return;
		const refreshIfStale = (versions: ResourceVersionManager | undefined): boolean => {
			if (!versions || cachedBaseline.baselineCursor?.manager !== versions) return false;
			if (this.isLiveBaselineClean(watchKey, cachedBaseline, versions)) return false;
			this.invalidateStagedOverlays(watchKey);
			if (!this.baselineWarmups.has(watchKey))
				this.trackBackground(
					this.warmLiveOverlayBaseline(sourceRoot, true).promise.then(() => {
						if (this.sourceBaselines.get(watchKey) !== cachedBaseline && !this.lifetime.sealed)
							setImmediate(() => this.scheduleStageLiveOverlay(sourceRoot, watchKey));
					}),
				);
			return true;
		};
		const watched = this.watchers.get(watchKey);
		if (refreshIfStale(watched)) return;
		const existingPool = this.stagedOverlays.get(watchKey);
		if (existingPool?.length) {
			const nowSec = BigInt(Math.floor(Date.now() / 1000));
			let curRootAtimeNs: bigint | undefined;
			try {
				curRootAtimeNs = lstatSync(sourceRoot, { bigint: true }).atimeNs;
			} catch {
				curRootAtimeNs = undefined;
			}
			const kept: StagedLiveOverlay[] = [];
			const baselineClean = this.isLiveBaselineClean(watchKey, cachedBaseline, watched);
			for (const staged of existingPool) {
				const delta = staged.cursor.watching ? staged.versions.changesSince(staged.cursor) : undefined;
				const clean =
					baselineClean &&
					staged.baseline === cachedBaseline &&
					staged.versions === watched &&
					staged.driver === (overlayOpts.driver ?? "overlayfs") &&
					delta !== undefined &&
					!delta.uncertain &&
					delta.paths.length === 0 &&
					this.isStagedRootFinalizedFresh(staged, nowSec, curRootAtimeNs);
				if (clean) kept.push(staged);
				else this.trackBackground(staged.close());
			}
			if (kept.length !== existingPool.length) {
				if (kept.length) this.stagedOverlays.set(watchKey, kept);
				else this.stagedOverlays.delete(watchKey);
			}
		}
		const maxStaged = overlayOpts.driver === "thinkfs" ? 1 : SANDBOX_MAX_BASELINES;
		const maxStagers = Math.min(2, maxStaged);
		const ready = this.stagedOverlays.get(watchKey)?.length ?? 0;
		let active = this.stagingInFlight.get(watchKey) ?? 0;
		if (active >= maxStagers || ready + active >= maxStaged) return;
		let controller = this.stagingControllers.get(watchKey);
		if (!controller || controller.signal.aborted) {
			controller = new AbortController();
			this.stagingControllers.set(watchKey, controller);
		}
		const signal = controller.signal;
		const launchStager = () => {
			this.stagingInFlight.set(watchKey, (this.stagingInFlight.get(watchKey) ?? 0) + 1);
			const task = (async () => {
			const stagedLeases = new LeaseScope();
			let stored = false;
			try {
				if (signal.aborted || this.lifetime.sealed || this.sourceBaselines.get(watchKey) !== cachedBaseline) return;
				const versions = this.getWatcher(sourceRoot);
				if (cachedBaseline.baselineCursor?.manager !== versions || refreshIfStale(versions)) return;
				const cursor = await versions.observeChanges();
				stagedLeases.adopt(cursor, (item) => item.release());
				if (!cursor.watching || signal.aborted || this.lifetime.sealed) return;
				const stagedGen = cachedBaseline.thinkfsGeneration?.retain();
				if (stagedGen) stagedLeases.defer(() => stagedGen.release());
				const mounted = await this.mountLiveOverlayBase(
					sourceRoot,
					{
						captured: cachedBaseline.captured,
						original: cachedBaseline.original,
						baseline: cachedBaseline,
						thinkfsGeneration: stagedGen,
					},
					overlayOpts,
					stagedLeases,
					signal,
				);
				if (!mounted || signal.aborted || this.lifetime.sealed || this.sourceBaselines.get(watchKey) !== cachedBaseline)
					return;
				const pre = await this.prefinalizeStagedOverlay(
					sourceRoot,
					watchKey,
					cachedBaseline,
					versions,
					cursor,
					mounted,
					signal,
				);
				if (!pre) return;
				let pool = this.stagedOverlays.get(watchKey);
				if (!pool) this.stagedOverlays.set(watchKey, (pool = []));
				if (pool.length >= maxStaged) return;
				pool.push({
					baseline: cachedBaseline,
					versions,
					cursor,
					...mounted,
					...pre,
					leases: stagedLeases,
					close: () => stagedLeases.dispose(),
				});
				stored = true;
			} catch {
				// Best-effort background warmup; normal on-demand capture remains authoritative.
			} finally {
				if (!stored) await stagedLeases.dispose().catch(() => {});
				const current = (this.stagingInFlight.get(watchKey) ?? 1) - 1;
				if (current <= 0) this.stagingInFlight.delete(watchKey);
				else this.stagingInFlight.set(watchKey, current);
				if (
					stored &&
					!signal.aborted &&
					!this.lifetime.sealed &&
					(this.stagedOverlays.get(watchKey)?.length ?? 0) < maxStaged
				)
					setImmediate(() => this.scheduleStageLiveOverlay(sourceRoot, watchKey));
			}
		})();
			const tracked = task.finally(() => {
				const group = this.activeStaging.get(watchKey);
				if (group) {
					group.delete(tracked);
					if (!group.size) this.activeStaging.delete(watchKey);
				}
			});
			let group = this.activeStaging.get(watchKey);
			if (!group) this.activeStaging.set(watchKey, (group = new Set()));
			group.add(tracked);
			this.trackBackground(tracked);
		};
		while (active < maxStagers && ready + active < maxStaged) {
			launchStager();
			active++;
		}
	}
	private async claimStagedLiveOverlay(
		sourceRoot: string,
		watchKey: string,
		versions: ResourceVersionManager,
		cachedBaseline: SourceBaselineEntry,
		native: boolean,
		driver: "overlayfs" | "thinkfs",
		signal?: AbortSignal,
	): Promise<
		| {
				readonly kind: "claimed";
				readonly claimed: Awaited<ReturnType<WorkspaceSandboxService["finalizeLiveOverlay"]>> & {
					readonly cursor: ResourceVersionToken;
					readonly leases: LeaseScope;
				};
		  }
		| { readonly kind: "baseline_changed" }
		| undefined
	> {
		if (!this.stagedOverlays.get(watchKey)?.length) return undefined;
		setImmediate(() => this.scheduleStageLiveOverlay(sourceRoot, watchKey));
		// Serialize pool-claim freshness checks per watchKey so concurrent launches reconcile cleanly at freeze().
		const prevGate = this.stagedClaimGate.get(watchKey);
		let releaseGate!: () => void;
		const myGate = new Promise<void>((resolve) => {
			releaseGate = resolve;
		});
		const tail = (prevGate ? prevGate.then(() => myGate) : myGate).finally(() => {
			if (this.stagedClaimGate.get(watchKey) === tail) this.stagedClaimGate.delete(watchKey);
		});
		this.stagedClaimGate.set(watchKey, tail);
		let needsFallback: StagedLiveOverlay | undefined;
		let baselineChanged = false;
		const isClaimClean = (stagedCursor: ResourceVersionToken) => {
			if (!this.isLiveBaselineClean(watchKey, cachedBaseline, versions)) return false;
			const delta = versions.changesSince(stagedCursor);
			return !delta.uncertain && delta.paths.length === 0;
		};
		try {
			if (prevGate) await prevGate;
			if (signal?.aborted) return undefined;
			const pool = this.stagedOverlays.get(watchKey);
			while (pool?.length) {
				const staged = pool.shift()!;
				if (!pool.length) this.stagedOverlays.delete(watchKey);
				let usable = false;
				try {
					if (
						staged.driver === driver &&
						staged.baseline === cachedBaseline &&
						staged.versions === versions &&
						staged.cursor.watching
					) {
						if (!isClaimClean(staged.cursor)) {
							baselineChanged = true;
						} else {
							const curOvl = await lstat(staged.overlay.root, { bigint: true });
							usable = curOvl.dev === staged.overlayRootStat.dev && curOvl.ino === staged.overlayRootStat.ino;
						}
					}
				} catch {
					usable = false;
				}
				if (usable) {
					try {
						const fresh = await this.isStagedFinalizedFresh(sourceRoot, staged, native, signal);
						if (!isClaimClean(staged.cursor)) {
							baselineChanged = true;
						} else if (fresh && staged.finalized?.metadata.freeze()) {
							return {
								kind: "claimed",
								claimed: { ...staged.finalized, cursor: staged.cursor, leases: staged.leases },
							};
						} else {
							needsFallback = staged;
							break;
						}
					} catch {
						// Fall through to release this staged mount and try the next one or mount fresh.
					}
				}
				this.trackBackground(staged.close());
			}
		} finally {
			releaseGate();
		}
		if (!needsFallback) return baselineChanged ? { kind: "baseline_changed" } : undefined;
		if (!isClaimClean(needsFallback.cursor)) {
			this.trackBackground(needsFallback.close());
			return { kind: "baseline_changed" };
		}
		try {
			const finalized = await this.finalizeLiveOverlay(
				sourceRoot,
				needsFallback,
				{
					captured: cachedBaseline.captured,
					original: cachedBaseline.original,
					liveOverlayCache: cachedBaseline.liveOverlayCache!,
					baseline: cachedBaseline,
				},
				native,
				signal,
				true,
			);
			if (!isClaimClean(needsFallback.cursor)) {
				this.trackBackground(needsFallback.close());
				return { kind: "baseline_changed" };
			}
			if (finalized && finalized.metadata.freeze()) {
				return {
					kind: "claimed",
					claimed: { ...finalized, cursor: needsFallback.cursor, leases: needsFallback.leases },
				};
			}
		} catch {
			// Fall through to release and let caller mount fresh.
		}
		this.trackBackground(needsFallback.close());
		return undefined;
	}
	private storeSourceBaseline(
		watchKey: string,
		entry: {
			readonly capturedAtMs: number;
			readonly maxTreeBytes: number;
			readonly excludesKey: string;
			readonly hasContent: boolean;
			readonly captured: WorkspaceCapturedVersions;
			readonly original: ReadonlyMap<string, BigIntStats>;
			readonly liveOverlayCache?: LiveOverlayBaselineCache;
			readonly baselineCursor?: ResourceVersionToken;
			readonly thinkfsGeneration?: ThinkfsBaselineGeneration;
			readonly thinkfsProofCache?: ThinkfsBaselineProofCache;
			readonly pools: readonly ContentChunkPool[];
			readonly atimeShield?: SharedLiveOverlayAtimeShield;
		},
	): SourceBaselineEntry | undefined {
		if (this.lifetime.sealed) {
			if (entry.baselineCursor) void Promise.resolve(entry.baselineCursor.release()).catch(() => {});
			if (entry.atimeShield) void entry.atimeShield.releaseOwner().catch(() => {});
			entry.thinkfsGeneration?.release();
			return undefined;
		}
		this.invalidateStagedOverlays(watchKey);
		const releases = entry.pools.map((pool) => pool.retain());
		const priorCached = this.sourceBaselines.get(watchKey);
		if (priorCached) void priorCached.release().catch(() => {});
		const { atimeShield: initialShield, thinkfsProofCache: explicitProofCache, ...rest } = entry;
		const thinkfsProofCache =
			explicitProofCache ??
			(entry.thinkfsGeneration ? createThinkfsBaselineProofCache(entry.original, entry.captured.snapshot) : undefined);
		const stored: SourceBaselineEntry = {
			id: ++this.nextBaselineId,
			...rest,
			pendingWrites: new Set(),
			...(thinkfsProofCache ? { thinkfsProofCache } : {}),
			...(initialShield
				? {
						atimeShield: {
							promise: Promise.resolve(initialShield),
							join: () => Promise.resolve(initialShield),
						},
						resolvedAtimeShield: initialShield,
					}
				: {}),
			release: async () => {
				const shield = await stored.atimeShield?.promise.catch(() => undefined);
				entry.thinkfsGeneration?.release();
				const cursorToRelease = stored.baselineCursor;
				stored.baselineCursor = undefined;
				await Promise.allSettled([
					...releases.map((fn) => fn()),
					...(cursorToRelease ? [Promise.resolve(cursorToRelease.release())] : []),
					...(shield ? [shield.releaseOwner()] : []),
				]);
			},
		};
		this.sourceBaselines.set(watchKey, stored);
		if (this.sourceBaselines.size > SANDBOX_MAX_BASELINES) {
			const oldestKey = this.sourceBaselines.keys().next().value!;
			this.invalidateStagedOverlays(oldestKey);
			const evicted = this.sourceBaselines.get(oldestKey);
			this.sourceBaselines.delete(oldestKey);
			void evicted?.release().catch(() => {});
		}
		return stored;
	}
	private classifyWatchedBaselineDelta(
		sourceRoot: string,
		cachedBaseline: SourceBaselineEntry,
		versions: ResourceVersionManager,
		excludes: readonly string[],
	): SourceBaselineScan | undefined {
		if (!cachedBaseline.baselineCursor?.watching || cachedBaseline.baselineCursor.manager !== versions)
			return undefined;
		const watched = versions.changesSince(cachedBaseline.baselineCursor);
		if (watched.uncertain) return undefined;
		const extraPaths = cachedBaseline.pendingWrites;
		if (watched.paths.length === 0 && !extraPaths.size) return "unchanged";
		const dirtyDirSet = new Set<string>();
		const dirtyFileSet = new Set<string>();
		const classifyPath = (changedPath: string): boolean => {
			const rel = relativeFilesystemPath(sourceRoot, changedPath);
			if (rel === undefined) return true;
			if (rel && rel.split(path.sep).some((seg) => excludes.includes(seg))) return true;
			const prior = cachedBaseline.captured.entries.get(rel);
			if (!prior) {
				let ancestor = rel;
				for (;;) {
					const parentRel = ancestor ? path.dirname(ancestor) : "";
					ancestor = parentRel === "." ? "" : parentRel;
					const ancestorPrior = cachedBaseline.captured.entries.get(ancestor);
					if (ancestorPrior) {
						if (ancestorPrior.entry.kind === "directory") dirtyDirSet.add(ancestor);
						else return false;
						break;
					}
					if (!ancestor) return false;
				}
			} else if (prior.entry.kind === "symlink" || prior.entry.kind === "unsupported") {
				return false;
			} else if (prior.entry.kind === "directory") {
				dirtyDirSet.add(rel);
			} else {
				dirtyFileSet.add(rel);
			}
			return true;
		};
		for (const changedPath of watched.paths) if (!classifyPath(changedPath)) return undefined;
		if (extraPaths.size) {
			for (const changedPath of extraPaths) if (!classifyPath(changedPath)) return undefined;
		}
		if (dirtyDirSet.size + dirtyFileSet.size >= cachedBaseline.captured.entries.size)
			return undefined;
		return dirtyDirSet.size || dirtyFileSet.size
			? { dirtyDirs: [...dirtyDirSet], dirtyFiles: [...dirtyFileSet] }
			: "unchanged";
	}
	/** Single serialized live-overlay baseline advancement shared by background prewarm and foreground launch. */
	private startLiveOverlayBaselineTask(
		sourceRoot: string,
		watchKey: string,
		driver: "overlayfs" | "thinkfs",
		overlayOpts: LiveOverlayMountOptions,
		refreshStale: boolean,
	): PromotableTask<SourceBaselineEntry | undefined> {
		const existing = this.baselineWarmups.get(watchKey);
		if (existing) return existing;
		const configured = speculativeConfig().filesystem;
		const excludesKey = configured.excludes.join("\0");
		const cached = this.sourceBaselines.get(watchKey);
		const matchesHost = Boolean(
			cached &&
				cached.maxTreeBytes === configured.maxTreeBytes &&
				cached.excludesKey === excludesKey &&
				cached.pools.every((pool) => !pool.closed),
		);
		const matchesDriver = matchesHost && (driver !== "thinkfs" || Boolean(cached!.thinkfsGeneration && cached!.thinkfsProofCache));
		if (matchesDriver && !refreshStale)
			return { promise: Promise.resolve(cached), join: () => Promise.resolve(cached) };
		const versions = process.platform === "linux" ? this.getWatcher(sourceRoot) : undefined;
		if (matchesDriver && this.isLiveBaselineClean(watchKey, cached!, versions))
			return { promise: Promise.resolve(cached), join: () => Promise.resolve(cached) };
		const task = createPromotableTask(() =>
			(async (): Promise<SourceBaselineEntry | undefined> => {
				const maxAttempts = Math.max(1, configured.stabilityAttempts);
				for (let attempt = 1; attempt <= maxAttempts; attempt++) {
					if (this.lifetime.sealed) return undefined;
					if (
						await this.checkOversize(
							this.oversize,
							sourceRoot,
							configured.maxTreeBytes,
							configured.maxTreeEntries,
							configured.excludes,
						)
					)
						return undefined;
					const currentCached = this.sourceBaselines.get(watchKey);
					const canReuseHost = Boolean(
						currentCached &&
							currentCached.maxTreeBytes === configured.maxTreeBytes &&
							currentCached.excludesKey === excludesKey &&
							currentCached.pools.every((pool) => !pool.closed),
					);
					const canReuseDriver =
						canReuseHost && (driver !== "thinkfs" || Boolean(currentCached!.thinkfsGeneration && currentCached!.thinkfsProofCache));
					const startWriteSeq = this.knownWriteSeq;
					let baselineCursor: ResourceVersionToken | undefined;
					let thinkfsGeneration: ThinkfsBaselineGeneration | undefined;
					let extendedShield: SharedLiveOverlayAtimeShield | undefined;
					const intervalChanged = (): boolean => {
						if (this.knownWriteSeq !== startWriteSeq) return true;
						if (!baselineCursor?.watching || !versions) return false;
						const delta = versions.changesSince(baselineCursor);
						return delta.uncertain || delta.paths.length > 0;
					};
					try {
						if (!versions) return undefined;
						const token = await versions.observeChanges().catch(() => undefined);
						if (!token?.watching) {
							if (token) await Promise.resolve(token.release()).catch(() => {});
							return undefined;
						}
						baselineCursor = token;
						if (canReuseDriver && this.isLiveBaselineClean(watchKey, currentCached!, versions)) {
							return currentCached;
						}
						// Sync ThinkFS before closing the host delta so relatime updates and concurrent writes are covered.
						if (driver === "thinkfs") {
							thinkfsGeneration = await this.thinkfsManager.syncBaseline(sourceRoot, overlayOpts);
						}
						if (intervalChanged()) {
							if (attempt < maxAttempts) continue;
							return undefined;
						}
						let scan: SourceBaselineScan = "full";
						if (canReuseHost && currentCached) {
							const settledScan = versions
								? this.classifyWatchedBaselineDelta(sourceRoot, currentCached, versions, configured.excludes)
								: undefined;
							scan =
								settledScan ??
								(await scanSourceBaselineChanges(sourceRoot, currentCached.captured, currentCached.capturedAtMs));
							if (scan === "unchanged" && canReuseDriver) {
								if (intervalChanged() || this.sourceBaselines.get(watchKey) !== currentCached) {
									if (attempt < maxAttempts) continue;
									return undefined;
								}
								// Full re-verify closed cleanly with a watching cursor: restore incremental watchability on this generation.
								if (baselineCursor?.watching) {
									const oldCursor = currentCached.baselineCursor;
									currentCached.baselineCursor = baselineCursor;
									baselineCursor = undefined;
									currentCached.pendingWrites.clear();
									if (oldCursor) void Promise.resolve(oldCursor.release()).catch(() => {});
								}
								return currentCached;
							}
						}
						let captured: WorkspaceCapturedVersions | undefined;
						let original: ReadonlyMap<string, BigIntStats> | undefined;
						let liveOverlayCache: LiveOverlayBaselineCache | undefined;
						let capturedAtMs = Date.now();
						if (canReuseHost && currentCached && typeof scan === "object") {
							const refreshed = await withFilesystemReadView(undefined, (view) =>
								refreshSourceBaseline(
									sourceRoot,
									currentCached.captured,
									scan,
									configured.excludes,
									configured.maxTreeEntries,
									configured.maxTreeBytes,
									view,
									undefined,
									undefined,
									undefined,
									undefined,
									false,
								),
							).catch(() => undefined);
							if (refreshed) {
								captured = refreshed.captured;
								capturedAtMs = refreshed.capturedAtMs;
								const patched = patchLiveOverlayCache(
									currentCached.original,
									currentCached.liveOverlayCache,
									refreshed.captured,
									refreshed.changed,
									refreshed.removed,
								);
								original = patched.original;
								liveOverlayCache = patched.cache;
								if (currentCached.resolvedAtimeShield) {
									const drained = this.invalidateStagedOverlays(watchKey);
									if (refreshed.removed.size) await withoutForegroundPriority(() => waitForCompletion(drained));
									extendedShield = await extendSharedAtimeShield(
										sourceRoot,
										currentCached.resolvedAtimeShield,
										refreshed.captured,
										patched.original,
										refreshed.changed,
										refreshed.removed,
										undefined,
										this.atimeShieldPool,
									).catch(() => undefined);
								}
							}
						} else if (canReuseHost && currentCached && scan === "unchanged") {
							captured = currentCached.captured;
							capturedAtMs = currentCached.capturedAtMs;
							original = currentCached.original;
							if (Boolean(currentCached.liveOverlayCache?.thinkfsPhysical) === (driver === "thinkfs")) {
								liveOverlayCache = currentCached.liveOverlayCache;
							}
						}
						if (!captured) {
							capturedAtMs = Date.now();
							captured = await new WorkspaceStructureCapture(sourceRoot, {
								failOnIncomplete: true,
								allowExternalLinks: true,
							}).captureVersions().catch((error: unknown) => {
								if (error instanceof WorkspaceSizeLimit && error.paths.length)
									this.setOversize({ root: sourceRoot, witness: error });
								throw error;
							});
						}
						if (!captured.snapshot.complete || this.lifetime.sealed) {
							if (!captured.snapshot.complete && !this.lifetime.sealed && versions && baselineCursor?.watching) {
								this.setOversize({
									root: sourceRoot,
									entryLimit: { versions, cursor: baselineCursor, maxTreeEntries: configured.maxTreeEntries, excludesKey },
								});
								baselineCursor = undefined;
							}
							return undefined;
						}
						// Verify ownership and closed interval after the final await before committing this generation.
						if (intervalChanged() || this.sourceBaselines.get(watchKey) !== currentCached) {
							if (attempt < maxAttempts) continue;
							return undefined;
						}
						original ??= LayeredMap.fork(new Map([...captured.entries].map(([name, item]) => [name, item.captured.info])));
						liveOverlayCache ??= buildLiveOverlayCache(
							original, false, driver === "thinkfs",
							thinkfsGeneration?.isInitialStoreBaseline ? new Set() : "all",
						);
						const stored = this.storeSourceBaseline(watchKey, {
							capturedAtMs,
							maxTreeBytes: configured.maxTreeBytes,
							excludesKey,
							hasContent: false,
							captured,
							original,
							liveOverlayCache,
							baselineCursor,
							thinkfsGeneration,
							pools: [],
							atimeShield: extendedShield,
						});
						baselineCursor = undefined;
						thinkfsGeneration = undefined;
						extendedShield = undefined;
						return stored;
					} finally {
						thinkfsGeneration?.release();
						if (baselineCursor) await Promise.resolve(baselineCursor.release()).catch(() => {});
						if (extendedShield) await extendedShield.releaseOwner().catch(() => {});
					}
				}
				return undefined;
			})().finally(() => {
				if (this.baselineWarmups.get(watchKey) === task) this.baselineWarmups.delete(watchKey);
			}),
		);
		this.baselineWarmups.set(watchKey, task);
		return task;
	}
	private async ensureLiveOverlayBaseline(
		sourceRoot: string,
		watchKey: string,
		driver: "overlayfs" | "thinkfs",
		overlayOpts: LiveOverlayMountOptions,
		signal?: AbortSignal,
	): Promise<SourceBaselineEntry | undefined> {
		for (;;) {
			signal?.throwIfAborted();
			const existing = this.baselineWarmups.get(watchKey);
			if (existing) {
				await existing.join(signal).catch(() => undefined);
				signal?.throwIfAborted();
				continue;
			}
			const task = this.startLiveOverlayBaselineTask(sourceRoot, watchKey, driver, overlayOpts, true);
			return task.join(signal);
		}
	}
	private warmLiveOverlayBaseline(sourceRoot: string, refreshStale = false): PromotableTask<void> {
		const watchKey = filesystemPathKey(sourceRoot);
		const overlayOpts = this.liveOverlayOptions.get(watchKey) ?? {};
		const driver = overlayOpts.driver === "thinkfs" ? "thinkfs" : "overlayfs";
		const task = this.startLiveOverlayBaselineTask(sourceRoot, watchKey, driver, overlayOpts, refreshStale);
		return {
			promise: task.promise.then(() => undefined, () => undefined),
			join: (signal) => task.join(signal).then(() => undefined, () => undefined),
		};
	}
	/** Refresh one unfrozen baseline projection entry and its aliases after proving same-generation, same-object metadata drift. */
	refreshSourceMetadataProjection(sourceRoot: string, relativePath: string, expectedBaselineId?: number): boolean {
		if (this.lifetime.sealed || !relativePath || expectedBaselineId === undefined) return false;
		const resolvedRoot = path.resolve(sourceRoot);
		const watchKey = filesystemPathKey(resolvedRoot);
		const cached = this.sourceBaselines.get(watchKey);
		if (!cached || cached.id !== expectedBaselineId) return false;
		const orig = cached.original.get(relativePath);
		if (!orig) return false;
		let liveStat: BigIntStats;
		try {
			liveStat = lstatSync(path.join(resolvedRoot, relativePath), { bigint: true });
		} catch {
			return false;
		}
		if (
			!sameFilesystemIdentity(orig, liveStat) ||
			(sameObservedNonAtimeStat(orig, liveStat) && orig.atimeNs === liveStat.atimeNs)
		)
			return false;
		refreshLiveOverlayAtime(
			cached.original,
			cached.liveOverlayCache,
			relativePath,
			liveStat,
			cached.captured.snapshot,
		);
		return true;
	}
	async prepare(
		cwd: string,
		options: PrepareSandboxWorkspaceOptions = {},
	): Promise<QualifiedWorkspaceSandboxDriver> {
		this.assertOpen();
		options.signal?.throwIfAborted();
		const qualified = await this.resolveDriver(options);
		const sourceRoot = path.resolve(cwd);
		if (!(await lstat(sourceRoot)).isDirectory()) throw new Error("workspace root is not a directory");
		options.signal?.throwIfAborted();
		if ((qualified.driver === "overlayfs" || qualified.driver === "thinkfs") && options.liveLower) {
			const watchKey = filesystemPathKey(sourceRoot);
			this.liveOverlayOptions.set(watchKey, {
				driver: qualified.driver,
				overlayfsBinary: options.overlayfsBinary,
				fusermountBinary: options.fusermountBinary,
				thinkfsBinary: options.thinkfsBinary,
				thinkfsStoreDir: options.thinkfsStoreDir,
			});
			await this.warmLiveOverlayBaseline(sourceRoot).join(options.signal);
			this.scheduleStageLiveOverlay(sourceRoot, watchKey);
		}
		return Object.freeze(qualified);
	}
	private inMemoryAncestorOverlay(parent: WorkspaceCheckpoint): {
		readonly overlay: Map<string, { readonly content: ContentVersion; readonly mode: number }>;
		readonly ancestors: readonly SandboxWorkspaceChange[];
	} | undefined {
		const lineage: WorkspaceCheckpoint[] = [];
		for (let current: WorkspaceCheckpoint | undefined = parent; current; current = current.parent) {
			if (current.committed) break;
			lineage.push(current);
		}
		const overlay = new Map<string, { readonly content: ContentVersion; readonly mode: number }>();
		const ancestors: SandboxWorkspaceChange[] = [];
		for (const ancestor of lineage.reverse()) {
			for (const change of ancestor.changes) {
				if (change.validationOnly) continue;
				// Only pure in-place regular-file content updates keep directory listings, symlinks, modes, and existence intact.
				if (
					!isSandboxFileChange(change) ||
					change.operation !== "write_contents" ||
					change.before === undefined ||
					change.after === undefined ||
					change.beforeMode === undefined ||
					change.object !== undefined ||
					change.aliases !== undefined ||
					change.afterMode !== undefined ||
					change.afterModified !== undefined
				)
					return undefined;
				ancestors.push(change);
				overlay.set(filesystemPathKey(change.target), { content: change.after, mode: change.beforeMode });
			}
		}
		return { overlay, ancestors };
	}
	private async executeMutation(
		context: SpeculativeToolExecutionContext,
		options: WorkspaceSandboxOptions,
	): Promise<WorldBranch<ToolSettlement>> {
		const execute = (context.action.executionContext as ToolInvocation | undefined)?.filesystem;
		if (!execute) throw new Error("Workspace execution requires an explicitly bound filesystem operation");
		const sourceRoot = path.resolve(context.cwd);
		const parent = this.checkpoint(context.parentCheckpoint, sourceRoot);
		// Root and pure in-place chained mutations keep writes in memory; hard links and structural ancestors need a private workspace.
		if (options.inPlaceMutations !== false) {
			const inherited = parent ? this.inMemoryAncestorOverlay(parent) : { overlay: undefined, ancestors: undefined };
			if (inherited) {
				const parentPools = collectCheckpointPools(parent);
				const releaseAncestors = parentPools.size ? retainPools(parentPools) : undefined;
				try {
					return this.createBranch(
						await this.executeFilesystemMutation(context, execute, undefined, inherited.overlay, inherited.ancestors, parentPools),
						sourceRoot,
						context.action,
						parent,
					);
				} catch (error) {
					if (error !== LINKED_INPUT) throw error;
				} finally {
					await releaseAncestors?.();
				}
			}
		}
		return this.fork({
			cwd: sourceRoot,
			action: context.action,
			parentCheckpoint: context.parentCheckpoint,
			...options,
			preserveHardlinks: true,
			execute: (workspace) => this.executeFilesystemMutation(context, execute, workspace),
		});
	}
	/** Both substrates capture the same operation delta; only a private workspace performs speculative writes. */
	private async executeFilesystemMutation(
		context: SpeculativeToolExecutionContext,
		execute: NonNullable<ToolInvocation["filesystem"]>,
		workspace?: SandboxWorkspaceContext,
		overlay?: InMemoryFileOverlay,
		ancestors?: readonly SandboxWorkspaceChange[],
		parentPools?: ReadonlySet<ContentChunkPool>,
	): Promise<WorkspaceExecutionSnapshot> {
		const contents = workspace?.contents ?? (await this.createContentPool());
		const release = contents?.retain();
		let readVersions: ResourceVersionToken[] = [];
		const store = (await this.storage)?.store;
		const session = store
			? new ResourceInputSession({ store, internalCache: true }, speculativeConfig().runtime.resourceCacheMaxBytes)
			: undefined;
		return withFilesystemReadView(undefined, async (source) => {
			const sourceRoot = path.resolve(context.cwd);
			await using privateReads = workspace ? FilesystemReadView.ambient() : undefined;
			const view = privateReads ?? source;
			const changes = new Map<string, SandboxWorkspaceChange>();
			const lifetime = new RuntimeLifecycleLane();
			let bytes = 0;
			let failure:
				| {
						error: unknown;
				  }
				| undefined;
			let namespace: Promise<WorkspaceStructureSnapshot> | undefined;
			// A request the tool swallowed still fails the run; requests after it returns are refused.
			const track = <T>(run: () => Promise<T>): Promise<T> =>
				lifetime.admit(async () => {
					try {
						context.signal.throwIfAborted();
						return await run();
					} catch (error) {
						failure ??= { error };
						throw error;
					}
				});
			const record = (key: string, change: SandboxWorkspaceChange) => {
				const retained = bytes - sandboxChangeBytes(changes.get(key)) + sandboxChangeBytes(change);
				if (
					retained > speculativeConfig().filesystem.maxTreeBytes ||
					(!changes.has(key) && changes.size >= speculativeConfig().filesystem.maxTreeEntries)
				)
					throw new Error("Workspace operation exceeds its capture budget");
				changes.set(key, change);
				bytes = retained;
			};
			const located = async (logical: string) => {
				const relative = relativeFilesystemPath(sourceRoot, logical);
				if (relative === undefined || isSnapshotExcluded(slash(relative)))
					throw new Error("Filesystem operation is outside the workspace view");
				const target = path.resolve(sourceRoot, relative);
				const file = path.resolve(workspace?.sandboxRoot ?? sourceRoot, relative);
				await assertNoSymlinkPath(sourceRoot, target, (target, read) =>
					captureFilesystemEntry(target, read, source),
				);
				if (workspace)
					await assertNoSymlinkPath(workspace.sandboxRoot, file, (target, read) =>
						captureFilesystemEntry(target, read, view),
					);
				context.signal.throwIfAborted();
				return {
					file,
					key: filesystemPathKey(target),
					root: sourceRoot,
					target,
					resource: slash(relative),
				};
			};
			const fileInput = async (logical: string) => {
				const { file, key, ...identity } = await located(logical);
				const previous = changes.get(key);
				if (previous && !isSandboxFileChange(previous)) throw new Error("Workspace file input changed type");
				// Reuse the preimage until a private write requires reading the new physical state.
				const inherited = !previous && !workspace ? overlay?.get(key) : undefined;
				if (inherited) {
					const disk = await view.stat(file).catch(ignoreMissing);
					if (!disk?.isFile() || disk.nlink > 1n) throw LINKED_INPUT;
				}
				const takenAtMs = Date.now();
				const before =
					previous && (!workspace || previous.validationOnly)
						? previous.before === undefined
							? undefined
							: { content: previous.before, mode: previous.beforeMode! }
						: inherited
							? { content: inherited.content, mode: inherited.mode }
							: await readRegularState(file, undefined, view, contents);
				let aliases: readonly string[] | undefined;
				if (!previous && before && "identity" in before && before.identity && before.identity.nlink > 1n) {
					if (!workspace) throw LINKED_INPUT;
					const snapshot = await (namespace ??= workspace.structure.capture());
					const entry = snapshot.entries.get(path.relative(workspace.sandboxRoot, file));
					if (
						!snapshot.complete ||
						entry?.kind !== "file" ||
						entry.aliases?.length !== Number(before.identity.nlink)
					)
						throw new Error("workspace file alias namespace is not closed");
					aliases = entry.aliases.map((name) =>
						path.resolve(sourceRoot, path.relative(workspace.sandboxRoot, name)),
					);
				}
				const beforeIdentity =
					!previous &&
					!workspace &&
					before &&
					"identity" in before &&
					before.identity &&
					settledFilesystemStat(before.identity, takenAtMs, file)
						? fileIdentity(before.identity)
						: undefined;
				const captured: SandboxFileChange = previous ?? {
					...identity,
					validationOnly: true,
					before: before?.content,
					beforeMode: before?.mode,
					...(beforeIdentity ? { beforeIdentity } : {}),
					...(aliases ? { aliases } : {}),
				};
				record(key, captured);
				return {
					file,
					key,
					captured,
					content: !workspace && !captured.validationOnly ? captured.after : before?.content,
				};
			};
			const directoryInput = async (logical: string) => {
				const { file, key, ...identity } = await located(logical);
				const previous = changes.get(key);
				if (previous && previous.kind !== "directory")
					throw new Error("Workspace directory input changed type");
				const before =
					previous && !workspace
						? (previous.before ?? previous.after)
						: await readSandboxDirectoryState(file, undefined, view);
				// An in-memory mkdir needs only existence; a private mkdir captures its actual final directory state below.
				if (!previous)
					record(key, {
						...identity,
						kind: "directory",
						before,
						...(before
							? { validationOnly: true }
							: {
									operation: "mkdir",
									...(!workspace
										? {
												after: {
													entriesDigest: directoryEntriesDigest([]),
													mode: 0o755,
													uid: 0,
													gid: 0,
												},
											}
										: {}),
								}),
					});
				return { file, key, before };
			};
			const input = async (logical: string) => {
				const { file, key } = await located(logical);
				const known = changes.get(key);
				const directory =
					!workspace && known
						? known.kind === "directory"
						: (await view.stat(file).catch(ignoreMissing))?.isDirectory();
				const exists = directory
					? (await directoryInput(logical)).before !== undefined
					: (await fileInput(logical)).content !== undefined;
				return { file, key, exists };
			};
			let output: ToolSettlement;
			const operations: ToolFilesystemOperations = {
				readFile: (logical, limit) =>
					track(async () => {
						const { content } = await fileInput(logical);
						if (content === undefined) throw new Error("Workspace input does not exist");
						return readContent(content, 0, Math.min(content.byteLength, limit ?? content.byteLength));
					}),
				access: (logical, writable) =>
					track(async () => {
						const { file, key } = await input(logical);
						const mode = fsConstants.R_OK | (writable ? fsConstants.W_OK : 0);
						const captured = changes.get(key)!;
						assertExistingInputPolicy(captured);
						await access(await view.realpath(file), mode);
						if (captured.before !== undefined)
							record(key, {
								...captured,
								accessMode: (captured.accessMode ?? 0) | mode,
							});
					}),
				exists: (logical) => track(async () => (await input(logical)).exists),
				writeFile: (logical, content) =>
					track(async () => {
						const { file, key, captured } = await fileInput(logical);
						// Even an equal-content native write performs permission checks and touches the inode.
						record(key, {
							...captured,
							accessMode: changes.get(key)?.accessMode,
							validationOnly: undefined,
							after: contents ? await captureContent(contents, content) : Buffer.from(content),
							operation: "write_contents",
						});
						if (workspace) await writeFile(file, content, "utf8");
					}),
				mkdir: (logical) =>
					track(async () => {
						for (let directory = path.resolve(logical); ; directory = path.dirname(directory)) {
							if ((await directoryInput(directory)).before || directory === sourceRoot) break;
						}
						if (workspace) await mkdir((await located(logical)).file, { recursive: true });
					}),
				stat: (logical, fields, includeSize = true) =>
					track(async () => {
						const { file, key, exists } = await input(logical);
						if (!exists)
							throw Object.assign(new Error("Workspace input does not exist"), {
								code: "ENOENT",
							});
						const known = changes.get(key)!;
						if (!workspace && isSandboxFileChange(known) && (!known.validationOnly || overlay?.has(key)))
							return {
								isDirectory: () => false,
								type: "file",
								size: includeSize ? (!known.validationOnly ? known.after?.byteLength : known.before?.byteLength) : undefined,
								realPath: logical,
							};
						const info = await view.stat(file, fields !== "entry");
						const kind = filesystemModeType(info.mode);
						const type = kind === "other" ? "special" : kind;
						return {
							isDirectory: () => info.isDirectory(),
							type,
							size: includeSize ? Number(info.size) : undefined,
							...(type === "symlink" ? { link: await view.readlink(file) } : { realPath: logical }),
						};
					}),
				readdir: (logical) =>
					track(async () => {
						const { file } = await directoryInput(logical);
						const names = new Set(
							await readFilesystemDirectory(file, view)
								.then((entries) => entries.map((entry) => entry.name))
								.catch((error) => {
									if (isMissing(error) && !workspace) return [];
									throw error;
								}),
						);
						if (!workspace)
							for (const change of changes.values())
								if (!change.validationOnly && path.dirname(change.target) === path.resolve(logical))
									names.add(path.basename(change.target));
						return [...names].sort();
					}),
				prepare: async (binding, key, build, consume, hint, signal = context.signal) => {
					const written = (logical: string, scope: string) => {
						if (scope === "binding" || scope === "resolution") return false;
						const target = path.resolve(sourceRoot, logical);
						const key = filesystemPathKey(target);
						const known = changes.get(key);
						if ((known && !known.validationOnly) || overlay?.has(key)) return true;
						const descendants = ["names", "entries", "tree_entries", "tree_content"].includes(scope);
						const overlaps = (change: SandboxWorkspaceChange) =>
							!change.validationOnly &&
							(filesystemPathKey(change.target) === key ||
								(change.kind === "directory"
									? containsFilesystemPath(change.target, target)
									: isSandboxFileChange(change) &&
										change.aliases?.some((alias) => filesystemPathKey(alias) === key)) ||
								(descendants && containsFilesystemPath(target, change.target)));
						for (const change of changes.values()) if (overlaps(change)) return true;
						if (ancestors?.some(overlaps)) return true;
						for (
							let parent = this.checkpoint(context.parentCheckpoint, sourceRoot);
							parent;
							parent = parent.parent
						)
							if (!parent.committed && parent.changes.some(overlaps)) return true;
						return false;
					};
					const transactionView = (
						captured: ToolFilesystemOperations,
						dirty = () => {},
					): ToolFilesystemOperations => {
						const select = (logical: string, scope: string) => {
							if (!written(logical, scope)) return captured;
							dirty();
							return operations;
						};
						const overlay: ToolFilesystemOperations = {
							readFile: (target, limit) => select(target, "content").readFile(target, limit),
							access: (target, writable) => select(target, "entry").access(target, writable),
							exists: (target) => select(target, "exists").exists!(target),
							stat: (target, fields, size) => select(target, fields ?? "stat").stat!(target, fields, size),
							readdir: (target) => select(target, "names").readdir!(target),
							prepare: (binding, key, build, use, hint, signal) =>
								captured.prepare!(
									binding,
									key,
									async (view, signal) => {
										let stepBaseline = true;
										const result = await build(
											transactionView(view, () => {
												stepBaseline = false;
												dirty();
											}),
											signal,
										);
										return { ...result, cacheable: stepBaseline && result.cacheable !== false };
									},
									use,
									hint,
									signal,
								),
							computeStep: (request, calculate, signal) =>
								computeStepInView(overlay, request, calculate, signal),
						};
						return overlay;
					};
					const prepareRoot =
						(context.action.executionContext as ToolInvocation | undefined)?.filesystemRoot ?? sourceRoot;
					const run = () =>
						evaluateResourceQuery(
							undefined,
							{ ...context, signal },
							prepareRoot,
							(captured) =>
								transactionView(captured).prepare!(binding, key, build, async (value) => value, hint, signal),
							PI_ACTION_SEMANTICS,
							speculativeConfig().runtime.resourceCacheMaxBytes,
							true,
							"output",
							(versions) => {
								readVersions.push(...versions);
								return true;
							},
							session,
							(observation) => !written(observation.path, observation.scope),
						);
					const query = await (session ? session.run(run) : run());
					if (!query) throw new Error("workspace_preparation_budget_exceeded");
					return consume(query.output);
				},
				computeStep: (request, calculate, signal) =>
					computeStepInView(operations, request, calculate, signal ?? context.signal),
			};
			try {
				output = await execute(operations, context);
			} finally {
				await lifetime.close(() => {});
				if (failure) throw failure.error;
				context.signal.throwIfAborted();
			}
			if (workspace)
				for (const [key, change] of changes) {
					if (change.kind === "directory" && !change.validationOnly)
						record(key, {
							...change,
							after: await readSandboxDirectoryState((await located(change.target)).file, undefined, view),
						});
					else if (
						isSandboxFileChange(change) &&
						!change.validationOnly &&
						!sameContent(
							(await readRegularState((await located(change.target)).file, undefined, view, contents))
								?.content,
							change.after,
						)
					) {
						throw new Error("Workspace writes did not settle to their declared bytes");
					}
				}
			const captured = [...changes.values()];
			const readInputs = readVersions.some((token) => token.view?.hasPreparedInputs)
				? resourceSnapshotBranch(
						{ inputsOnly: true as const },
						readVersions,
						context.action,
						PI_ACTION_SEMANTICS,
						undefined,
						session?.configuration,
					)
				: undefined;
			const snapshot = {
				output,
				changes: workspace ? captured : ownSandboxChanges(captured),
				readInputs,
				executionMetrics: {},
				dispose: workspace ? undefined : retainPools(new Set([...collectChangePools(captured), ...(parentPools ?? [])])),
			};
			if (readInputs) readVersions = [];
			return snapshot;
		}).finally(async () => {
			await Promise.allSettled(readVersions.map((token) => token.release()));
			await session?.dispose();
			await release?.();
		});
	}
	private async createPrivateSandboxWorkspace(
		cwd: string,
		driver: QualifiedWorkspaceSandboxDriver["driver"],
		options: WorkspaceSandboxOptions,
		processDirectories?: WorkspaceDirectoryReads,
	) {
		const sourceRoot = path.resolve(cwd);
		options.signal?.throwIfAborted();
		const configured = speculativeConfig().filesystem;
		const prior = this.oversize;
		const priorOversize = !processDirectories
			? await this.checkOversize(
					prior,
					sourceRoot,
					configured.maxTreeBytes,
					configured.maxTreeEntries,
					configured.excludes,
				)
			: undefined;
		if (priorOversize) throw priorOversize;
		const leases = new LeaseScope();
		const pins: Awaited<ReturnType<typeof pinFilesystemObject>>[] = [];
		const pinObject = async (target: string) => {
			const handle = await pinFilesystemObject(target);
			pins.push(handle);
			return handle.stat;
		};
		const pinObjectSync =
			process.platform === "linux"
				? (target: string) => {
						const handle = pinFilesystemObjectSync(target);
						pins.push(handle);
						return handle.stat;
					}
				: undefined;
		const dispose = () =>
			leases.dispose().catch((error) => {
				throw effectCommitFailure(error, "poisoned");
			});
		try {
			const reuseWatcher = process.platform === "linux";
			let versions: ResourceVersionManager;
			let cursor: ResourceVersionToken;
			if (reuseWatcher) {
				versions = this.getWatcher(sourceRoot);
				cursor = await versions.observeChanges().catch(() => {
					versions = this.getWatcher(sourceRoot, true);
					return versions.observeChanges();
				});
				leases.adopt(cursor, (item) => item.release());
			} else {
				versions = leases.adopt(new ResourceVersionManager(sourceRoot), (item) => item.close());
				cursor = leases.adopt(await versions.observeChanges(), (item) => item.release());
			}
			const contents = await this.createContentPool();
			leases.defer(contents?.retain());
			const nextDirectories = processDirectories && new Map(processDirectories);
			const live = (driver === "overlayfs" || driver === "thinkfs") && Boolean(options.liveLower);
			const watchKey = filesystemPathKey(sourceRoot);
			const excludesKey = configured.excludes.join("\0");
			const preserveHardlinks = Boolean(options.preserveHardlinks) || !live;
			let captured: WorkspaceCapturedVersions | undefined;
			let original: ReadonlyMap<string, BigIntStats> | undefined;
			let sharedView: FilesystemReadView | undefined;
			let thinkfsGeneration: ThinkfsBaselineGeneration | undefined;
			let thinkfsProofCache: ThinkfsBaselineProofCache | undefined;
			let activeBaseline: SourceBaselineEntry | undefined;
			let branchCursor: ResourceVersionToken | undefined;
			let readyLive: Awaited<ReturnType<WorkspaceSandboxService["finalizeLiveOverlay"]>> | undefined;
			leases.defer(() => thinkfsGeneration?.release());
			leases.defer(() => (branchCursor ? Promise.resolve(branchCursor.release()).catch(() => {}) : undefined));
			const sharedLive = !nextDirectories && reuseWatcher && live;
			if (sharedLive) {
				const liveDriver: "thinkfs" | "overlayfs" = driver === "thinkfs" ? "thinkfs" : "overlayfs";
				const liveOpts: LiveOverlayMountOptions = {
					driver: liveDriver,
					overlayfsBinary: options.overlayfsBinary,
					fusermountBinary: options.fusermountBinary,
					thinkfsBinary: options.thinkfsBinary,
					thinkfsStoreDir: options.thinkfsStoreDir,
				};
				this.liveOverlayOptions.set(watchKey, liveOpts);
				const candidateBaseline = await this.ensureLiveOverlayBaseline(
					sourceRoot,
					watchKey,
					liveDriver,
					liveOpts,
					options.signal,
				);
				options.signal?.throwIfAborted();
				if (this.oversize !== prior) {
					const postWarmupOversize = await this.checkOversize(
						this.oversize,
						sourceRoot,
						configured.maxTreeBytes,
						configured.maxTreeEntries,
						configured.excludes,
					);
					if (postWarmupOversize) throw postWarmupOversize;
				}
				if (candidateBaseline && this.isLiveBaselineClean(watchKey, candidateBaseline, versions)) {
					const gen = candidateBaseline.thinkfsGeneration?.retain();
					const clonedCursor = candidateBaseline.baselineCursor
						? versions.cloneObservationCursor(candidateBaseline.baselineCursor)
						: undefined;
					const candidateCache = (candidateBaseline.liveOverlayCache ??= buildLiveOverlayCache(
						candidateBaseline.original,
						false,
						liveDriver === "thinkfs",
						candidateBaseline.thinkfsGeneration?.isInitialStoreBaseline ? new Set() : "all",
					));
					const stillFresh = () => this.isLiveBaselineClean(watchKey, candidateBaseline, versions);
					let handoffValid = false;
					try {
						let baselineInvalidated = false;
						if (!preserveHardlinks) {
							const claimResult = await this.claimStagedLiveOverlay(
								sourceRoot,
								watchKey,
								versions,
								candidateBaseline,
								process.platform === "linux" && !!options.liveLower,
								liveDriver,
								options.signal,
							);
							if (claimResult?.kind === "claimed") {
								const ownedLeases = claimResult.claimed.leases.move();
								leases.defer(() => ownedLeases.dispose());
								readyLive = claimResult.claimed;
								handoffValid = true;
							} else if (claimResult?.kind === "baseline_changed") {
								baselineInvalidated = true;
							} else if (stillFresh()) {
								const fastLeases = new LeaseScope();
								try {
									const fastMounted = await this.mountFastLiveOverlay(
										sourceRoot,
										{
											captured: candidateBaseline.captured,
											original: candidateBaseline.original,
											liveOverlayCache: candidateCache,
											baseline: candidateBaseline,
											thinkfsGeneration: gen,
										},
										{ ...options, driver: liveDriver },
										fastLeases,
										process.platform === "linux" && !!options.liveLower,
										options.signal,
										true,
										stillFresh,
									);
									if (fastMounted) {
										const ownedFast = fastLeases.move();
										leases.defer(() => ownedFast.dispose());
										readyLive = fastMounted;
										handoffValid = true;
									}
								} finally {
									if (!readyLive) await fastLeases.dispose().catch(() => {});
								}
							}
						}
						// Fast-mount unavailability alone does not invalidate a clean baseline; reuse it directly into fallback mount.
						if (!handoffValid && !baselineInvalidated) handoffValid = stillFresh();
						if (handoffValid) {
							activeBaseline = candidateBaseline;
							captured = candidateBaseline.captured;
							original = candidateBaseline.original;
							thinkfsGeneration = gen;
							thinkfsProofCache = candidateBaseline.thinkfsProofCache;
							branchCursor = clonedCursor;
						}
					} finally {
						if (!handoffValid) {
							gen?.release();
							if (clonedCursor) void Promise.resolve(clonedCursor.release()).catch(() => {});
						}
					}
				}
				if (!captured) {
					// Single-publisher rule: never mutate or delete shared `sourceBaselines` from fallback; take one private capture.
					if (liveDriver === "thinkfs") {
						thinkfsGeneration = await this.thinkfsManager.syncBaseline(sourceRoot, options, options.signal);
						options.signal?.throwIfAborted();
					}
					captured = await new WorkspaceStructureCapture(sourceRoot, {
						signal: options.signal,
						failOnIncomplete: true,
						allowExternalLinks: true,
					}).captureVersions(undefined, options.inputs).catch((error: unknown) => {
						options.signal?.throwIfAborted();
						if (error instanceof WorkspaceSizeLimit && error.paths.length)
							this.setOversize({ root: sourceRoot, witness: error });
						throw error;
					});
					options.signal?.throwIfAborted();
					if (this.oversize === prior) this.setOversize(undefined);
					if (!captured.snapshot.complete) throw new Error("workspace snapshot exceeds configured limits");
					original = LayeredMap.fork(new Map([...captured.entries].map(([name, entry]) => [name, entry.captured.info])));
					if (thinkfsGeneration) thinkfsProofCache = createThinkfsBaselineProofCache(original, captured.snapshot);
				}
			} else {
				const captureContent = !live && driver !== "thinkfs";
				const cachedBaseline = !nextDirectories && reuseWatcher ? this.sourceBaselines.get(watchKey) : undefined;
				const isLiveOwned = () => {
					if (this.liveOverlayOptions.has(watchKey) || this.baselineWarmups.has(watchKey)) return true;
					const existing = this.sourceBaselines.get(watchKey);
					return Boolean(existing && !existing.hasContent);
				};
				let baselinePools: ContentChunkPool[] | undefined;
				let baselineCapturedAtMs: number | undefined;
				const baselineUsable =
					cachedBaseline &&
					(!captureContent || cachedBaseline.hasContent) &&
					(driver !== "thinkfs" || Boolean(cachedBaseline.thinkfsGeneration && cachedBaseline.thinkfsProofCache)) &&
					cachedBaseline.maxTreeBytes === configured.maxTreeBytes &&
					cachedBaseline.excludesKey === excludesKey &&
					cachedBaseline.pools.every((pool) => !pool.closed);
				let nextBaselineCursor: ResourceVersionToken | undefined;
				leases.defer(() => (nextBaselineCursor ? Promise.resolve(nextBaselineCursor.release()).catch(() => {}) : undefined));
				let baselineScan: SourceBaselineScan = "full";
				const unchangedQuick =
					baselineUsable &&
					this.classifyWatchedBaselineDelta(sourceRoot, cachedBaseline, versions, configured.excludes) === "unchanged";
				if (unchangedQuick) {
					baselineScan = "unchanged";
				} else if (reuseWatcher && !nextDirectories && captureContent && !isLiveOwned()) {
					const token = await versions.observeChanges().catch(() => undefined);
					if (token?.watching) nextBaselineCursor = token;
					else if (token) await Promise.resolve(token.release()).catch(() => {});
				}
				if (driver === "thinkfs") {
					if (unchangedQuick) {
						thinkfsGeneration = cachedBaseline.thinkfsGeneration!.retain();
						thinkfsProofCache = cachedBaseline.thinkfsProofCache!;
					} else {
						thinkfsGeneration = await this.thinkfsManager.syncBaseline(sourceRoot, options, options.signal);
						options.signal?.throwIfAborted();
					}
				}
				if (baselineUsable && !unchangedQuick) {
					const settledScan = this.classifyWatchedBaselineDelta(sourceRoot, cachedBaseline, versions, configured.excludes);
					baselineScan =
						settledScan ??
						(await scanSourceBaselineChanges(sourceRoot, cachedBaseline.captured, cachedBaseline.capturedAtMs, options.signal));
				}
				if (baselineUsable && baselineScan === "unchanged") {
					for (const pool of cachedBaseline.pools) leases.defer(pool.retain());
					captured = cachedBaseline.captured;
					original = cachedBaseline.original;
					activeBaseline = cachedBaseline;
				} else if (
					baselineUsable &&
					typeof baselineScan === "object" &&
					cachedBaseline.pools.length < SANDBOX_MAX_CHAIN_DEPTH
				) {
					const settledBaseline = captureContent ? await this.retainSettledBaseline(configured.maxTreeBytes) : undefined;
					leases.defer(settledBaseline?.release);
					if (captureContent) {
						sharedView = await openFilesystemReadView();
						leases.defer(() => sharedView?.close());
					}
					const refreshed = await withFilesystemReadView(sharedView, (view) =>
						refreshSourceBaseline(
							sourceRoot,
							cachedBaseline.captured,
							baselineScan,
							configured.excludes,
							configured.maxTreeEntries,
							configured.maxTreeBytes,
							view,
							captureContent ? contents : undefined,
							settledBaseline?.cache,
							options.inputs,
							options.signal,
							captureContent,
						),
					).catch(() => undefined);
					options.signal?.throwIfAborted();
					if (refreshed) {
						captured = refreshed.captured;
						baselineCapturedAtMs = refreshed.capturedAtMs;
						original = patchLiveOverlayCache(
							cachedBaseline.original,
							undefined,
							refreshed.captured,
							refreshed.changed,
							refreshed.removed,
						).original;
						const retainedSet = new Set<ContentChunkPool>(cachedBaseline.pools);
						if (refreshed.usedContents && contents && !contents.closed) retainedSet.add(contents);
						if (settledBaseline && !settledBaseline.cache.pool.closed) retainedSet.add(settledBaseline.cache.pool);
						baselinePools = captureContent ? [...retainedSet] : [];
						if (captureContent) for (const pool of cachedBaseline.pools) leases.defer(pool.retain());
					}
				}
				if (!captured) {
					if (cachedBaseline && captureContent && !isLiveOwned() && this.sourceBaselines.get(watchKey) === cachedBaseline) {
						this.sourceBaselines.delete(watchKey);
						void cachedBaseline.release().catch(() => {});
					}
					const settledBaseline = captureContent ? await this.retainSettledBaseline(configured.maxTreeBytes) : undefined;
					leases.defer(settledBaseline?.release);
					if (!sharedView && captureContent) {
						sharedView = await openFilesystemReadView();
						leases.defer(() => sharedView?.close());
					}
					const capturedAtMs = Date.now();
					const capture = () => new WorkspaceStructureCapture(sourceRoot, {
						directories: nextDirectories,
						signal: options.signal,
						view: sharedView,
						failOnIncomplete: !nextDirectories,
						allowExternalLinks: live,
						...(captureContent
							? {
									content: {
										pool: contents,
										settledCache: settledBaseline?.cache,
										maxBytes: configured.maxTreeBytes,
										maxFileBytes: configured.maxTreeBytes,
										required: true,
									},
								}
							: {}),
					}).captureVersions(undefined, options.inputs);
					captured = await capture().catch((error: unknown) => {
						options.signal?.throwIfAborted();
						if (nextDirectories && (error instanceof WorkspaceSizeLimit || isMissing(error) ||
							hasErrorCode(error, "EACCES") || hasErrorCode(error, "EPERM"))) {
							// An enumerated subtree can exceed the private image budget. Its exact listings still fit independently.
							const subtrees = [...nextDirectories].filter(([, depth]) => depth === "subtree");
							if (subtrees.length) {
								for (const [name] of subtrees) nextDirectories.set(name, "bounded");
								return capture();
							}
						}
						if (!nextDirectories && error instanceof WorkspaceSizeLimit && error.paths.length)
							this.setOversize({ root: sourceRoot, witness: error });
						throw error;
					});
					await sharedView?.verify();
					options.signal?.throwIfAborted();
					if (!nextDirectories && this.oversize === prior) this.setOversize(undefined);
					if ((!nextDirectories && !captured.snapshot.complete) || (captureContent && [...captured.files.values()].some((file) => !file))) {
						if (!nextDirectories && !captured.snapshot.complete && reuseWatcher && nextBaselineCursor?.watching && !this.lifetime.sealed) {
							this.setOversize({
								root: sourceRoot,
								entryLimit: {
									versions,
									cursor: nextBaselineCursor,
									maxTreeEntries: configured.maxTreeEntries,
									excludesKey,
								},
							});
							nextBaselineCursor = undefined;
						}
						throw new Error("workspace snapshot exceeds configured limits");
					}
					baselineCapturedAtMs = capturedAtMs;
					baselinePools = [];
					if (captureContent) {
						if (contents && !contents.closed) baselinePools.push(contents);
						if (settledBaseline && !settledBaseline.cache.pool.closed && settledBaseline.cache.pool !== contents)
							baselinePools.push(settledBaseline.cache.pool);
					}
				}
				original ??= LayeredMap.fork(new Map([...captured.entries].map(([name, entry]) => [name, entry.captured.info])));
				if (thinkfsGeneration && !thinkfsProofCache) {
					thinkfsProofCache = createThinkfsBaselineProofCache(original, captured.snapshot);
				}
				const currentShared = this.sourceBaselines.get(watchKey);
				if (
					captureContent &&
					!isLiveOwned() &&
					(!currentShared || currentShared === cachedBaseline) &&
					baselinePools &&
					baselineCapturedAtMs !== undefined &&
					!nextDirectories &&
					reuseWatcher &&
					captured.snapshot.complete &&
					!this.lifetime.sealed
				) {
					const baselineCursor = nextBaselineCursor;
					nextBaselineCursor = undefined;
					activeBaseline = this.storeSourceBaseline(watchKey, {
						capturedAtMs: baselineCapturedAtMs,
						maxTreeBytes: configured.maxTreeBytes,
						excludesKey,
						hasContent: true,
						captured,
						original,
						baselineCursor,
						pools: baselinePools,
					});
				}
				if (nextBaselineCursor) {
					const orphan = nextBaselineCursor;
					nextBaselineCursor = undefined;
					void Promise.resolve(orphan.release()).catch(() => {});
				}
				if (activeBaseline?.baselineCursor) {
					branchCursor = versions.cloneObservationCursor(activeBaseline.baselineCursor);
				}
			}
			if (!captured) throw new Error("workspace snapshot exceeds configured limits");
			original ??= LayeredMap.fork(new Map([...captured.entries].map(([name, entry]) => [name, entry.captured.info])));
			options.signal?.throwIfAborted();
			let processRoot: string;
			let sandboxRoot: string;
			let overlay: MountedLiveOverlay | undefined;
			let overlayRootStat: BigIntStats | undefined;
			let metadata: Awaited<ReturnType<typeof preserveLiveOverlayMetadata>> | Awaited<ReturnType<typeof preserveSnapshotMetadata>>;
			let initialStructure: WorkspaceStructureSnapshot | undefined;
			let clock: { readonly path: string; readonly links: 0 | 1; readonly roots: string[] };
			let sourceChanges: (options?: { readonly includeExcluded?: boolean; readonly afterEpoch?: number }) => ResourceChangeSet;
			if (readyLive) {
				processRoot = readyLive.processRoot;
				overlay = readyLive.overlay;
				sandboxRoot = overlay.root;
				overlayRootStat = readyLive.overlayRootStat;
				metadata = readyLive.metadata;
				initialStructure = readyLive.initialStructure;
				clock =
					overlay.driver === "thinkfs"
						? { path: overlay.sharedDir, links: 0 as const, roots: [overlay.sharedDir, path.join(overlay.sharedDir, "data")] }
						: { path: overlay.upperRoot, links: 0 as const, roots: [overlay.upperRoot, overlay.workRoot] };
				sourceChanges = (opts) => versions.changesSince(branchCursor ?? cursor, opts);
				if (!nextDirectories && reuseWatcher && activeBaseline)
					setImmediate(() => this.scheduleStageLiveOverlay(sourceRoot, watchKey));
			} else {
				const root = leases.adopt(await mkdtemp(path.join(speculativeTempDir(), "pi-workspace-")), (dir) =>
					removeOwnedTree(dir),
				);
				processRoot = path.join(root, "process");
				const lowerRoot = path.join(root, "tree");
				await mkdir(processRoot);
				if (!live && driver !== "thinkfs") await materializeWorkspaceTree(captured, lowerRoot, options.signal);
				options.signal?.throwIfAborted();
				sandboxRoot = lowerRoot;
				overlay =
					driver === "thinkfs"
						? leases.adopt(
								await this.thinkfsManager.mountBranch({
									sourceRoot,
									privateRoot: root,
									needsInit: false,
									baselineGeneration: thinkfsGeneration,
									options,
									signal: options.signal,
								}),
								(mount) => {
									this.trackBackground(mount.close());
								},
							)
						: driver === "overlayfs"
						? leases.adopt(
								await mountLinuxOverlayfs({
									lowerRoot: live ? sourceRoot : lowerRoot,
									privateRoot: root,
									preserveHardlinks,
									options,
									capabilityRegistry: this.overlayfsCapabilities,
								}),
								(mount) => mount.close(),
							)
						: undefined;
				if (overlay) sandboxRoot = overlay.root;
				leases.defer(() => settleFilesystem(pins, (handle) => handle.close()));
				overlayRootStat = live ? await lstat(sandboxRoot, { bigint: true }) : undefined;
				const thinkfsFallback = overlay?.driver === "thinkfs";
				metadata = await preserveSnapshotMetadata(
					sourceRoot,
					live && !thinkfsFallback ? overlay!.upperRoot : sandboxRoot,
					processRoot,
					process.platform === "linux" && !!options.liveLower,
					original,
					pinObject,
					live && !thinkfsFallback ? sandboxRoot : undefined,
					options.signal,
					pinObjectSync,
					!live || thinkfsFallback,
				);
				options.signal?.throwIfAborted();
				clock = overlay
					? overlay.driver === "thinkfs"
						? { path: overlay.sharedDir, links: 0 as const, roots: [overlay.sharedDir, path.join(overlay.sharedDir, "data")] }
						: {
								path: overlay.upperRoot,
								links: 0 as const,
								roots: [overlay.upperRoot, overlay.workRoot],
							}
					: {
							path: path.join(processRoot, "workspace-transaction.clock"),
							links: 1 as const,
							roots: [sandboxRoot, processRoot],
						};
				const storage = { sandboxRoot, clock, liveLower: live };
				sourceChanges = (opts) => versions.changesSince(branchCursor ?? cursor, opts);
				if (
					!live &&
					process.platform === "linux" &&
					!!options.liveLower &&
					captured.snapshot.complete &&
					metadata.pinnedByResource
				) {
					initialStructure = synthesizeInitialSandboxStructure(
						sandboxRoot,
						captured.snapshot,
						metadata.pinnedByResource,
					);
				}
				if (initialStructure) {
					const clockHandle = await openWorkspaceChangeClock(storage);
					try {
						await advanceWorkspaceChangeClock(clockHandle, initialStructure);
					} finally {
						await clockHandle.handle.close();
					}
				}
				if (!initialStructure) {
					initialStructure = await captureSandboxStructure(storage, true, options.signal, sharedView);
					await sharedView?.verify();
				}
				if (sharedView) {
					await sharedView.close().catch(() => {});
					sharedView = undefined;
				}
			}
			const storage = { sandboxRoot, clock };
			const data: SandboxWorkspaceObservation = {
				...storage,
				id: randomUUID(),
				sourceRoot,
				processRoot,
				baseline: captured,
				baselineFrontier: new Map(),
				metadata,
				initialStructure,
				liveLower: !!live,
				...(live ? { liveOriginal: original } : {}),
				...(overlay?.driver === "thinkfs" && thinkfsGeneration && thinkfsProofCache
					? { thinkfsBaseline: { generation: thinkfsGeneration, cache: thinkfsProofCache } }
					: {}),
				...(overlay
					? {
							overlay: {
								baseline: initialStructure,
								device: String((overlayRootStat ?? (await lstat(sandboxRoot, { bigint: true }))).dev),
								upperRoot: overlay.upperRoot,
								preserveHardlinks:
									overlay.driver === "thinkfs"
										? Boolean(overlay.preservesHardlinks)
										: preserveHardlinks || Boolean(overlay.preservesHardlinks),
								...(overlay.driver === "thinkfs" ? { createDeltaTracker: overlay.createDeltaTracker } : {}),
							},
						}
					: {}),
				sourceDevice: original.get("")!.dev,
				hints: sourceChanges(),
			};
			const workspace = leases.adopt(createWorkspaceObservation(data, sourceChanges, contents), (obs) =>
				obs.transactions.dispose(),
			);
			let state: { kind: "covered" | "directories" | "full" } = { kind: "covered" };
			const covers = (relative: string, listed: boolean) => {
				// Only complete directory listings can establish a child name or its absence.
				const parents = workspaceAncestors(listed ? relative : path.dirname(relative)).reverse();
				const first = parents.findIndex((name) => {
					const directory = captured.entries.get(name)?.captured;
					return directory?.info.isDirectory() && !directory.entries;
				});
				if (first < 0) return true;
				for (const name of parents.slice(first)) {
					if (nextDirectories!.size >= configured.maxTreeEntries) { state = { kind: "full" }; break; }
					if (!nextDirectories!.has(name)) nextDirectories!.set(name, "entries");
				}
				if (listed && state.kind !== "full" && !parents.some((name) => nextDirectories!.get(name) === "bounded"))
					nextDirectories!.set(parents[first]!, "subtree");
				if (state.kind === "covered") state = { kind: "directories" };
				return false;
			};
			const processCoverage = nextDirectories && !captured.snapshot.complete ? {
				covers,
				observeWrite: () => {
					if (options.adoptable !== false) state = { kind: "full" };
				},
				plan: () => {
					if (state.kind === "covered") return undefined;
					const changed = [...nextDirectories].some(([name, depth]) => processDirectories!.get(name) !== depth);
					return state.kind === "full" || !changed
						? ({ kind: "full" } as const)
						: ({ kind: "directories", directories: new Map(nextDirectories) } as const);
				},
			} : undefined;
			return {
				...workspace,
				...(activeBaseline ? { baselineId: activeBaseline.id } : {}),
				dispose,
				pinObject,
				processCoverage,
			};
		} catch (error) {
			await dispose();
			throw error;
		}
	}
	private assertOpen(): void {
		if (this.lifetime.sealed) throw new Error("Workspace sandbox service is disposed");
	}
	private async withPrivateWorkspace<T>(
		cwd: string,
		driver: QualifiedWorkspaceSandboxDriver["driver"],
		overlayOptions: WorkspaceSandboxOptions,
		run: (workspace: PrivateSandboxWorkspace) => Promise<T>,
		checkpoint?: WorkspaceCheckpoint,
		processDirectories?: WorkspaceDirectoryReads,
	): Promise<T> {
		const workspace = await this.createPrivateSandboxWorkspace(cwd, driver, overlayOptions, processDirectories);
		try {
			if (checkpoint) await this.materializeCheckpoint(workspace, checkpoint);
			return await run(workspace);
		} finally {
			await workspace.dispose();
		}
	}
	private async materializeCheckpoint(
		workspace: PrivateSandboxWorkspace,
		checkpoint: WorkspaceCheckpoint,
	): Promise<void> {
		await using view = FilesystemReadView.ambient();
		const lineage: WorkspaceCheckpoint[] = [];
		for (let current: WorkspaceCheckpoint | undefined = checkpoint; current; current = current.parent) {
			lineage.push(current);
		}
		for (const ancestor of lineage.reverse()) {
			const workspaceChanges = ancestor.changes.filter((change) => {
				const relative = relativeFilesystemPath(ancestor.sourceRoot, change.target);
				if (relative === undefined) {
					if (!ancestor.committed) throw new Error("checkpoint object escapes workspace");
					return false;
				}
				return true;
			});
			const changes = ownSandboxChanges(workspaceChanges, (name) =>
				path.resolve(workspace.sandboxRoot, relativeFilesystemPath(ancestor.sourceRoot, name)!),
			);
			// Allocation may precede commit: prove the resulting bytes, namespace, times and initialStructure
			// before skipping an adopted root, and still record verified file states in baselineFrontier.
			const verifiedCommitted = new Map<string, { readonly target: string; readonly hasAfter: boolean; readonly state: RegularFileState | undefined }>();
			if (
				ancestor.committed &&
				(
					await mapFilesystem(
						changes.filter((change) => !change.validationOnly),
						async (change) => {
							await assertCommitTarget(change);
							if (change.kind === "directory") {
								await verifySandboxDirectoryAfter(change);
								return true;
							}
							if (change.kind === "symlink") {
								const current = await readSandboxSymlinkState(change.target, view);
								const normalized = path.normalize(change.resource);
								const initialEntry = workspace.initialStructure.entries.get(normalized);
								const initialMatches =
									change.after === undefined
										? initialEntry === undefined
										: initialEntry?.kind === "symlink" &&
											initialEntry.target === change.after.target &&
											initialEntry.targetDigest === change.after.targetDigest;
								return initialMatches && sameSandboxState(current, change.after);
							}
							let current: RegularFileState | undefined;
							if (change.after === undefined) {
								const exists = await view.stat(change.target).then(() => true, (error) => {
									if (isMissing(error)) return false;
									throw error;
								});
								if (exists) return false;
							} else {
								const limit = workspace.contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes;
								const stat = await view.stat(change.target).catch((error) => {
									if (isMissing(error)) return undefined;
									throw error;
								});
								if (!stat?.isFile() || stat.size !== BigInt(change.after.byteLength) || stat.size > BigInt(limit))
									return false;
								const verified = await captureFileDigest(change.target, limit, undefined, true, view, stat);
								if (
									verified.bytesRead !== change.after.byteLength ||
									`sha256:${verified.hash}` !== contentDigest(change.after)
								)
									return false;
								await assertFileAliases(
									change.root,
									change.target,
									change.afterAliases ?? (change.operation ? change.aliases : undefined) ?? [change.target],
									verified.stat,
								);
								current = {
									content: change.after,
									mode: process.platform === "win32" ? 0 : Number(verified.stat.mode & 511n),
									identity: verified.stat,
								};
							}
							const normalized = path.normalize(change.resource);
							const initialEntry = workspace.initialStructure.entries.get(normalized);
							const initialMatches =
								change.after === undefined
									? initialEntry === undefined
									: initialEntry?.kind === "file" &&
										current !== undefined &&
										initialEntry.size === current.content.byteLength &&
										(!current.identity || initialEntry.changeDigest === statChangeDigest(current.identity));
							const expectedMode = change.afterMode ?? change.beforeMode ?? 0;
							if (
								!initialMatches ||
								(current !== undefined && expectedMode !== 0 && !sameExecutableMode(current.mode, expectedMode)) ||
								(process.platform === "linux" &&
									change.afterModified !== undefined &&
									String(current?.identity?.mtimeNs) !== change.afterModified)
							)
								return false;
							verifiedCommitted.set(normalized, {
								target: change.target,
								hasAfter: change.after !== undefined,
								state: current,
							});
							return true;
						},
					).catch(() => [false])
				).every(Boolean)
			) {
				await mapFilesystem([...verifiedCommitted], async ([normalized, item]) => {
					if (item.hasAfter) await workspace.pinObject(item.target);
					workspace.baselineFrontier.set(normalized, item.state);
				});
				continue;
			}
			const writtenIdentities = new Map<SandboxFileChange, BigIntStats>();
			await this.commit(
				{
					output: { result: { content: [], details: {} }, isError: false },
					changes,
				},
				undefined,
				view,
				undefined,
				undefined,
				writtenIdentities,
			);
			const fileChanges = changes.filter(
				(change): change is SandboxFileChange => !change.validationOnly && isSandboxFileChange(change),
			);
			const maxBytes = workspace.contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes;
			await mapFilesystem(fileChanges, async (change) => {
				const normalized = path.normalize(change.resource);
				if (change.after === undefined) {
					workspace.baselineFrontier.set(normalized, undefined);
					return;
				}
				const pinned = await workspace.pinObject(change.target);
				const written = writtenIdentities.get(change);
				let identity = pinned;
				if (!written || !sameFilesystemIdentity(written, pinned)) {
					const verified = await captureFileDigest(change.target, maxBytes, undefined, true, view, pinned);
					if (
						verified.bytesRead !== change.after.byteLength ||
						`sha256:${verified.hash}` !== contentDigest(change.after)
					) {
						throw new Error(`materialized checkpoint file changed: ${change.resource}`);
					}
					identity = verified.stat;
				}
				workspace.baselineFrontier.set(normalized, {
					content: change.after,
					mode: process.platform === "win32" ? 0 : Number(identity.mode & 511n),
					identity,
				});
			});
		}
	}
}
function collectChangePools(changes: readonly SandboxWorkspaceChange[]): Set<ContentChunkPool> {
	const pools = new Set<ContentChunkPool>();
	for (const change of changes) {
		if (!isSandboxFileChange(change)) continue;
		if (change.before instanceof ChunkedContent) pools.add(change.before.pool);
		if (change.after instanceof ChunkedContent) pools.add(change.after.pool);
	}
	return pools;
}
function collectCheckpointPools(parent: WorkspaceCheckpoint | undefined): Set<ContentChunkPool> {
	const pools = new Set<ContentChunkPool>();
	for (let current = parent; current; current = current.parent) {
		for (const pool of current.pools) pools.add(pool);
	}
	return pools;
}
function retainPools(pools: Iterable<ContentChunkPool>): () => Promise<void> {
	const releases: (() => Promise<void>)[] = [];
	for (const pool of pools) releases.push(pool.retain());
	return async () => {
		if (releases.length) await Promise.all(releases.map((release) => release()));
	};
}
async function captureWorkspaceChanges(
	workspace: WorkspaceObservation,
	before: WorkspaceStructureSnapshot,
): Promise<readonly SandboxWorkspaceChange[]> {
	const after = await workspace.structure.capture();
	const transitions = collectStructureTransitions(before, after);
	const deltas = (await collectSandboxChanges(workspace, transitions.paths)).map(
		({ resource: relativePath, ...change }) => ({ ...change, relativePath }),
	);
	const effects = diffWorkspaceStructures(
		before,
		after,
		deltas,
		new ExecutionPathProjection({
			sourceRoot: workspace.sourceRoot,
			workspaceRoot: workspace.sandboxRoot,
		}),
		transitions.changed,
	);
	if (!sameWorkspaceChangeSnapshot(after, await workspace.structure.capture()))
		throw new Error("workspace changed while capturing effects");
	return sandboxWorkspaceChanges(workspace.sourceRoot, effects);
}
/** Both raw operations and native traces commit the same proven object transitions. */
export function sandboxWorkspaceChanges(
	root: string,
	effects: WorkspaceTransactionDiff,
): SandboxWorkspaceChange[] {
	if (!effects.complete) throw new Error(`workspace effects are incomplete: ${effects.reason ?? "unknown"}`);
	const directory = ({ entriesDigest, mode, uid, gid }: SandboxDirectoryState) => ({
		entriesDigest,
		mode,
		uid,
		gid,
	});
	return effects.effects.map(({ logicalPath: target, relativePath, change }): SandboxWorkspaceChange => {
		const address = { root, target, resource: slash(relativePath) };
		if (change.kind === "directory") {
			return {
				kind: "directory",
				...address,
				before: change.before && directory(change.before),
				after: change.after && directory(change.after),
			};
		}
		if (change.kind === "symlink") {
			return {
				kind: "symlink",
				...address,
				...(change.before ? { before: { target: change.before.target, targetDigest: change.before.targetDigest } } : {}),
				...(change.after ? { after: { target: change.after.target, targetDigest: change.after.targetDigest } } : {}),
			};
		}
		return { ...change, ...address };
	});
}
const LINKED_INPUT = new Error("linked workspace input");
/** The structure snapshot owns file names, empty directories and object metadata.
 * Pin every translated object until disposal: unlink/recreate must never reuse a saved inode mapping. */
async function captureSnapshotMetadata(sourceRoot: string, copiedRoot = sourceRoot) {
	return withFilesystemReadView(undefined, async (view) => {
		const original = new Map<string, BigIntStats>();
		if (
			!(
				await captureWorkspaceStructure(copiedRoot, {
					maxFiles: speculativeConfig().filesystem.maxTreeEntries,
					exclude: speculativeConfig().filesystem.excludes,
					view,
					observeStat: async (resource, stat) => {
						original.set(
							resource,
							copiedRoot === sourceRoot ? stat : await view.stat(path.join(sourceRoot, resource)),
						);
					},
				})
			).complete
		)
			throw new Error("snapshot metadata namespace is incomplete");
		return original;
	});
}
const METADATA_BINARY_MAGIC = Buffer.from([0x50, 0x49, 0x4d, 0x44, 0x01, 0x00, 0x00, 0x00]);
const METADATA_BINARY_HEADER_BYTES = 32;
const METADATA_BINARY_STAT_BYTES = 144;
const METADATA_BINARY_ROW_BYTES = METADATA_BINARY_STAT_BYTES * 2 + 1;
const METADATA_TAG_OVERLAY_FILE = 0x80;
const METADATA_TAG_OVERLAY_DIR = 0x81;
const METADATA_INO_BYTE_OFFSET = 8;

function writeMetadataStat(
	buf: Buffer,
	offset: number,
	stat: BigIntStats,
	nlinkOverride?: bigint,
): void {
	buf.writeBigUInt64LE(stat.dev, offset);
	buf.writeBigUInt64LE(stat.ino, offset + METADATA_INO_BYTE_OFFSET);
	buf.writeBigUInt64LE(stat.mode, offset + 16);
	buf.writeBigUInt64LE(nlinkOverride ?? stat.nlink, offset + 24);
	buf.writeBigUInt64LE(stat.uid, offset + 32);
	buf.writeBigUInt64LE(stat.gid, offset + 40);
	buf.writeBigUInt64LE(stat.rdev, offset + 48);
	buf.writeBigUInt64LE(stat.size, offset + 56);
	buf.writeBigUInt64LE(stat.blksize, offset + 64);
	buf.writeBigUInt64LE(stat.blocks, offset + 72);
	buf.writeBigUInt64LE(BigInt.asUintN(64, stat.atimeNs), offset + 80);
	buf.writeBigInt64LE(BigInt.asIntN(64, stat.atimeNs >> 64n), offset + 88);
	buf.writeBigUInt64LE(BigInt.asUintN(64, stat.mtimeNs), offset + 96);
	buf.writeBigInt64LE(BigInt.asIntN(64, stat.mtimeNs >> 64n), offset + 104);
	buf.writeBigUInt64LE(BigInt.asUintN(64, stat.ctimeNs), offset + 112);
	buf.writeBigInt64LE(BigInt.asIntN(64, stat.ctimeNs >> 64n), offset + 120);
	buf.writeBigUInt64LE(BigInt.asUintN(64, stat.birthtimeNs), offset + 128);
	buf.writeBigInt64LE(BigInt.asIntN(64, stat.birthtimeNs >> 64n), offset + 136);
}

function writeMetadataBinaryHeader(
	buf: Buffer,
	count: number,
	defaultFilePolicy: number,
	defaultDirPolicy: number,
	defaultDev: bigint,
	defaultBlksize: bigint,
): void {
	METADATA_BINARY_MAGIC.copy(buf, 0);
	buf.writeUInt32LE(count, 8);
	buf[12] = defaultFilePolicy;
	buf[13] = defaultDirPolicy;
	buf.writeUInt16LE(0, 14);
	buf.writeBigUInt64LE(defaultDev, 16);
	buf.writeBigUInt64LE(defaultBlksize, 24);
}

function writeBufferSyncFull(fd: number, buf: Buffer, length: number): void {
	let written = 0;
	while (written < length) {
		written += writeSync(fd, buf, written, length - written);
	}
}

function buildShieldedEntry(
	shieldStat: BigIntStats,
	isDir: boolean,
	sourceIno: bigint,
	expectedNlink: bigint = shieldStat.nlink,
	shieldPath = "",
): ShieldedOverlayEntry {
	const physBin = Buffer.allocUnsafe(METADATA_BINARY_STAT_BYTES);
	writeMetadataStat(physBin, 0, shieldStat, expectedNlink);
	const ctimeMs = statMilliseconds(shieldStat, "ctime");
	const observedBase = isDir
		? (Object.fromEntries(
				FILESYSTEM_OBSERVATION_FIELDS.map((field) => [
					field,
					field === "nlink" ? expectedNlink : shieldStat[field],
				]),
			) as FilesystemObservationEvidence)
		: undefined;
	return {
		shieldStat, shieldPath, isDir, sourceIno, expectedNlink,
		physBin,
		...(observedBase ? { observedBase } : {}),
		digestSuffix: statChangeDigestSuffix(shieldStat, { nlink: expectedNlink }),
		changeTimeMs: ctimeMs,
	};
}
function createSharedAtimeShield(shield: LiveOverlayAtimeShield, cleanup: () => Promise<void>): SharedLiveOverlayAtimeShield {
	let refs = 1, ownerReleased = false, exclusiveClaimed = false;
	const drop = async () => { if (--refs === 0) await cleanup(); };
	const makeRelease = () => {
		refs++;
		let released = false;
		return async () => { if (!released) { released = true; await drop(); } };
	};
	return {
		...shield,
		retain: () => (refs <= 0 || exclusiveClaimed ? undefined : makeRelease()),
		claimExclusive: () => (refs !== 1 || ownerReleased || exclusiveClaimed ? undefined : ((exclusiveClaimed = true), makeRelease())),
		releaseOwner: async () => { if (!ownerReleased) { ownerReleased = true; await drop(); } },
	};
}
class AtimeShieldRecyclePool {
	private root?: string;
	private seq = 0;
	private bytes = 0;
	private readonly entries = new Map<string, { readonly path: string; readonly bytes: number }>();
	private closed = false;
	static keyFor(stat: BigIntStats): string {
		return `${stat.dev}:${stat.ino}:${stat.size}:${stat.mtimeNs}:${stat.ctimeNs}:${stat.mode & POSIX_MODE_MASK}`;
	}
	has(stat: BigIntStats): boolean {
		return !this.closed && this.entries.has(AtimeShieldRecyclePool.keyFor(stat));
	}
	take(stat: BigIntStats, destPath: string): BigIntStats | undefined {
		if (this.closed) return undefined;
		const key = AtimeShieldRecyclePool.keyFor(stat);
		const entry = this.entries.get(key);
		if (!entry) return undefined;
		this.entries.delete(key);
		this.bytes = Math.max(0, this.bytes - entry.bytes);
		try {
			renameSync(entry.path, destPath);
			const disarmedAtimeSec =
				Math.max(Date.now() / 1000, Number(stat.mtimeNs) / NS_PER_SECOND) + SHIELD_ATIME_DISARM_LEAD_SECONDS;
			utimesSync(destPath, disarmedAtimeSec, Number(stat.mtimeNs) / NS_PER_SECOND);
			return lstatSync(destPath, { bigint: true });
		} catch {
			try { unlinkSync(entry.path); } catch {}
			return undefined;
		}
	}
	recycle(shield: LiveOverlayAtimeShield, original: ReadonlyMap<string, BigIntStats>): void {
		if (this.closed) return;
		const limit = sandboxMemoryBudgetBytes();
		for (const [rel, entry] of shield.entries) {
			if (entry.isDir || !entry.shieldPath) continue;
			const src = original.get(rel);
			if (!src || !src.isFile()) continue;
			const size = Number(entry.shieldStat.size);
			if (size > limit) continue;
			const key = AtimeShieldRecyclePool.keyFor(src);
			if (this.entries.has(key)) continue;
			while (this.bytes + size > limit && this.entries.size > 0) {
				const oldestKey = this.entries.keys().next().value!;
				const oldest = this.entries.get(oldestKey)!;
				this.entries.delete(oldestKey);
				this.bytes = Math.max(0, this.bytes - oldest.bytes);
				try { unlinkSync(oldest.path); } catch {}
			}
			if (this.bytes + size > limit) continue;
			if (!this.root) this.root = mkdtempSync(path.join(speculativeTempDir(), "pi-workspace-shield-pool-"));
			const pooledPath = path.join(this.root, String(++this.seq));
			try {
				renameSync(entry.shieldPath, pooledPath);
				this.entries.set(key, { path: pooledPath, bytes: size });
				this.bytes += size;
			} catch {
				/* Entry already removed or unlinked. */
			}
		}
	}
	async dispose(): Promise<void> {
		this.closed = true;
		this.entries.clear();
		this.bytes = 0;
		const root = this.root;
		this.root = undefined;
		if (root) await removeOwnedTree(root).catch(() => {});
	}
}
async function extendSharedAtimeShield(
	sourceRoot: string,
	prior: SharedLiveOverlayAtimeShield,
	captured: WorkspaceCapturedVersions,
	original: ReadonlyMap<string, BigIntStats>,
	changed: Iterable<string>,
	removed: Iterable<string>,
	signal?: AbortSignal,
	pool?: AtimeShieldRecyclePool,
): Promise<SharedLiveOverlayAtimeShield | undefined> {
	if (!LINUX_O_NOATIME || prior.roots.length >= SANDBOX_MAX_CHAIN_DEPTH) return undefined;
	const removedFiles: string[] = [];
	for (const rel of removed) {
		if (!prior.paths.has(rel)) continue;
		const prev = prior.entries.get(rel);
		if (!prev || prev.isDir) return undefined;
		removedFiles.push(rel);
	}
	const maxFileBytes = BigInt(speculativeConfig().filesystem.chunkBytes);
	const subset = new Set<string>();
	const forcePaths = new Set<string>();
	const updatedDirs: [string, ShieldedOverlayEntry][] = [];
	for (const rel of changed) {
		if (!rel) continue;
		const src = original.get(rel);
		if (prior.paths.has(rel)) {
			const prev = prior.entries.get(rel);
			if (!src || !prev) return undefined;
			if (prev.isDir) {
				if (!src.isDirectory() || src.mode !== prev.shieldStat.mode) return undefined;
				if (src.nlink !== prev.expectedNlink || src.ino !== prev.sourceIno)
					updatedDirs.push([rel, buildShieldedEntry(prev.shieldStat, true, src.ino, src.nlink, prev.shieldPath)]);
				continue;
			}
			if (!src.isFile() || src.nlink !== 1n || src.size > maxFileBytes) return undefined;
			subset.add(rel);
			forcePaths.add(rel);
		} else if (
			src &&
			src.isFile() &&
			src.nlink === 1n &&
			src.size <= maxFileBytes &&
			!(src.atimeNs > src.mtimeNs && src.atimeNs > src.ctimeNs)
		) {
			subset.add(rel);
		}
	}
	const releaseParent = removedFiles.length ? prior.claimExclusive() : prior.retain();
	if (!releaseParent) return undefined;
	const mergeShield = (built?: LiveOverlayAtimeShield): LiveOverlayAtimeShield => {
		if (!removedFiles.length && !updatedDirs.length && !built) return prior;
		const mergedPaths = new Set<string>(prior.paths);
		const mergedEntries = new Map<string, ShieldedOverlayEntry>(prior.entries);
		const bySourceIno = new Map<bigint, ShieldedOverlayEntry>(prior.bySourceIno);
		const byShieldIno = new Map<bigint, ShieldedOverlayEntry>(prior.byShieldIno);
		const dropOld = (rel: string) => {
			const old = mergedEntries.get(rel);
			if (!old) return;
			if (bySourceIno.get(old.sourceIno) === old) bySourceIno.delete(old.sourceIno);
			if (byShieldIno.get(old.shieldStat.ino) === old) byShieldIno.delete(old.shieldStat.ino);
		};
		for (const rel of removedFiles) {
			dropOld(rel);
			mergedPaths.delete(rel);
			mergedEntries.delete(rel);
			for (const root of prior.roots) {
				try {
					unlinkSync(path.join(root, rel));
				} catch {
					/* File may only exist in a subset of shield layers. */
				}
			}
		}
		for (const [rel, entry] of updatedDirs) {
			dropOld(rel);
			mergedEntries.set(rel, entry);
			bySourceIno.set(entry.sourceIno, entry);
			byShieldIno.set(entry.shieldStat.ino, entry);
		}
		let dirPaths = prior.dirPaths;
		if (built) {
			const extraDirs: string[] = [];
			for (const p of built.paths) mergedPaths.add(p);
			for (const [k, v] of built.entries) {
				if (v.isDir && !prior.entries.has(k)) extraDirs.push(k);
				dropOld(k);
				mergedEntries.set(k, v);
				bySourceIno.set(v.sourceIno, v);
				byShieldIno.set(v.shieldStat.ino, v);
			}
			if (extraDirs.length) dirPaths = [...prior.dirPaths, ...extraDirs];
		}
		return {
			roots: built ? [...built.roots, ...prior.roots] : prior.roots,
			paths: mergedPaths,
			entries: mergedEntries,
			bySourceIno,
			byShieldIno,
			dirPaths,
		};
	};
	if (!subset.size) {
		return createSharedAtimeShield(mergeShield(), releaseParent);
	}
	const deltaRoot = await mkdtemp(path.join(speculativeTempDir(), "pi-workspace-shield-"));
	try {
		const built = await prepareLiveOverlayAtimeShield(
			sourceRoot,
			deltaRoot,
			original,
			captured.files,
			signal,
			subset,
			forcePaths,
			undefined,
			pool,
		);
		if (!built) {
			await removeOwnedTree(deltaRoot).catch(() => {});
			if (forcePaths.size) {
				await releaseParent().catch(() => {});
				return undefined;
			}
			return createSharedAtimeShield(mergeShield(), releaseParent);
		}
		for (const rel of forcePaths) {
			if (!built.paths.has(rel)) {
				pool?.recycle(built, original);
				await removeOwnedTree(deltaRoot).catch(() => {});
				await releaseParent().catch(() => {});
				return undefined;
			}
		}
		return createSharedAtimeShield(mergeShield(built), async () => {
			pool?.recycle(built, original);
			await Promise.allSettled([removeOwnedTree(deltaRoot), releaseParent()]);
		});
	} catch {
		await removeOwnedTree(deltaRoot).catch(() => {});
		await releaseParent().catch(() => {});
		return undefined;
	}
}
async function prepareLiveOverlayAtimeShield(
	sourceRoot: string,
	shieldRoot: string,
	original: ReadonlyMap<string, BigIntStats>,
	capturedFiles: ReadonlyMap<string, FileContentVersion | undefined>,
	signal?: AbortSignal,
	subset?: ReadonlySet<string>,
	forcePaths?: ReadonlySet<string>,
	onLiveAtime?: (resource: string, stat: BigIntStats) => void,
	pool?: AtimeShieldRecyclePool,
): Promise<LiveOverlayAtimeShield | undefined> {
	if (!LINUX_O_NOATIME) return undefined;
	const candidates: [string, BigIntStats][] = [];
	const maxFileBytes = BigInt(speculativeConfig().filesystem.chunkBytes);
	const maxShieldBytes = sandboxMemoryBudgetBytes();
	const consider = (resource: string, stat: BigIntStats) => {
		const forced = forcePaths?.has(resource) === true;
		if (
			!resource ||
			!stat.isFile() ||
			stat.nlink !== 1n ||
			stat.size > maxFileBytes ||
			(!forced && stat.atimeNs > stat.mtimeNs && stat.atimeNs > stat.ctimeNs)
		)
			return;
		candidates.push([resource, stat]);
	};
	if (subset) {
		for (const resource of subset) {
			const stat = original.get(resource);
			if (stat) consider(resource, stat);
		}
	} else {
		for (const [resource, stat] of original) consider(resource, stat);
	}
	if (!candidates.length) return undefined;
	candidates.sort(([, l], [, r]) =>
		l.mtimeNs !== r.mtimeNs ? (r.mtimeNs > l.mtimeNs ? 1 : -1)
			: l.ctimeNs !== r.ctimeNs ? (r.ctimeNs > l.ctimeNs ? 1 : -1)
				: l.size < r.size ? -1 : l.size > r.size ? 1 : 0,
	);
	const selected: [string, BigIntStats][] = [];
	let totalBytes = 0;
	for (const entry of candidates) {
		const size = Number(entry[1].size);
		if (totalBytes + size > maxShieldBytes) continue;
		selected.push(entry);
		totalBytes += size;
	}
	if (!selected.length) return undefined;
	const createdDirs = new Set<string>(), shieldedPaths = new Set<string>();
	const shieldedEntries = new Map<string, ShieldedOverlayEntry>();
	const bySourceIno = new Map<bigint, ShieldedOverlayEntry>(), byShieldIno = new Map<bigint, ShieldedOverlayEntry>();
	const srcPrefix = sourceRoot.endsWith(path.sep) ? sourceRoot : `${sourceRoot}${path.sep}`;
	const shieldPrefix = shieldRoot.endsWith(path.sep) ? shieldRoot : `${shieldRoot}${path.sep}`;
	let rootCreated = false;
	const ensureDirSync = (relDir: string) => {
		if (!rootCreated) { mkdirSync(shieldRoot, { recursive: true }); rootCreated = true; }
		if (!relDir || createdDirs.has(relDir)) return;
		for (const ancestor of workspaceAncestors(relDir))
			if (ancestor && !createdDirs.has(ancestor)) { mkdirSync(shieldPrefix + ancestor, { recursive: true }); createdDirs.add(ancestor); }
	};
	const shieldSlice = createEventLoopSlice(signal);
	for (const [resource, stat] of selected) {
		const yieldPromise = shieldSlice();
		if (yieldPromise) await yieldPromise;
		const forced = forcePaths?.has(resource) === true;
		let bytes: Uint8Array | undefined, effectiveStat = stat;
		let reusedStat: BigIntStats | undefined;
		const shieldFile = shieldPrefix + resource;
		if (pool?.has(stat)) {
			try {
				const liveStat = lstatSync(srcPrefix + resource, { bigint: true });
				if (sameFilesystemIdentity(stat, liveStat)) {
					if (liveStat.atimeNs !== stat.atimeNs) onLiveAtime?.(resource, liveStat);
					if (!forced && liveStat.atimeNs > liveStat.mtimeNs && liveStat.atimeNs > liveStat.ctimeNs) continue;
					if (pool.has(liveStat)) {
						const parent = path.dirname(resource);
						ensureDirSync(parent === "." ? "" : parent);
						reusedStat = pool.take(liveStat, shieldFile);
						if (reusedStat) effectiveStat = liveStat;
					}
				}
			} catch {}
		}
		if (reusedStat) {
			const entry = buildShieldedEntry(reusedStat, false, effectiveStat.ino, undefined, shieldFile);
			shieldedPaths.add(resource);
			shieldedEntries.set(resource, entry);
			bySourceIno.set(effectiveStat.ino, entry);
			byShieldIno.set(entry.shieldStat.ino, entry);
			continue;
		}
		const cached = capturedFiles.get(resource);
		if (cached) {
			try {
				const liveStat = lstatSync(srcPrefix + resource, { bigint: true });
				if (sameFilesystemIdentity(stat, liveStat)) {
					if (liveStat.atimeNs !== stat.atimeNs) onLiveAtime?.(resource, liveStat);
					if (!forced && liveStat.atimeNs > liveStat.mtimeNs && liveStat.atimeNs > liveStat.ctimeNs) continue;
					effectiveStat = liveStat;
				}
			} catch {}
			bytes = await readContent(cached.content).catch(() => undefined);
		} else {
			let inFd = -1;
			try {
				inFd = openSync(srcPrefix + resource, fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW | LINUX_O_NOATIME);
				const openedStat = fstatSync(inFd, { bigint: true });
				if (sameFilesystemIdentity(stat, openedStat)) {
					if (openedStat.atimeNs !== stat.atimeNs) onLiveAtime?.(resource, openedStat);
					if (!forced && openedStat.atimeNs > openedStat.mtimeNs && openedStat.atimeNs > openedStat.ctimeNs) continue;
					effectiveStat = openedStat;
					bytes = readFileSync(inFd);
				}
			} catch {} finally { if (inFd >= 0) closeSync(inFd); }
		}
		if (!bytes) continue;
		const parent = path.dirname(resource);
		ensureDirSync(parent === "." ? "" : parent);
		const mode = Number(effectiveStat.mode & POSIX_MODE_MASK);
		let outFd = -1;
		try {
			outFd = openSync(shieldFile, fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL, mode);
			if (bytes.byteLength > 0) writeSync(outFd, bytes);
			fchmodSync(outFd, mode);
			const disarmedAtimeSec =
				Math.max(Date.now() / 1000, Number(effectiveStat.mtimeNs) / NS_PER_SECOND) + SHIELD_ATIME_DISARM_LEAD_SECONDS;
			futimesSync(outFd, disarmedAtimeSec, Number(effectiveStat.mtimeNs) / NS_PER_SECOND);
			const entry = buildShieldedEntry(fstatSync(outFd, { bigint: true }), false, effectiveStat.ino, undefined, shieldFile);
			shieldedPaths.add(resource);
			shieldedEntries.set(resource, entry);
			bySourceIno.set(effectiveStat.ino, entry);
			byShieldIno.set(entry.shieldStat.ino, entry);
		} finally { if (outFd >= 0) closeSync(outFd); }
	}
	if (!shieldedPaths.size) {
		if (rootCreated) await rm(shieldRoot, { recursive: true, force: true }).catch(() => undefined);
		return undefined;
	}
	const sortedDirs = [...createdDirs].sort((left, right) => right.length - left.length);
	const dirPaths: string[] = [];
	const dirSlice = createEventLoopSlice(signal);
	for (const relDir of sortedDirs) {
		const yieldPromise = dirSlice();
		if (yieldPromise) await yieldPromise;
		shieldedPaths.add(relDir);
		const dirStat = original.get(relDir);
		if (!dirStat) continue;
		let effectiveDir = dirStat;
		try {
			const liveDirStat = lstatSync(srcPrefix + relDir, { bigint: true });
			if (sameFilesystemIdentity(dirStat, liveDirStat)) effectiveDir = liveDirStat;
		} catch {}
		const target = shieldPrefix + relDir;
		chmodSync(target, Number(effectiveDir.mode & POSIX_MODE_MASK));
		const disarmedDirAtimeSec =
			Math.max(Date.now() / 1000, Number(effectiveDir.mtimeNs) / NS_PER_SECOND) + SHIELD_ATIME_DISARM_LEAD_SECONDS;
		utimesSync(target, disarmedDirAtimeSec, Number(effectiveDir.mtimeNs) / NS_PER_SECOND);
		const entry = buildShieldedEntry(lstatSync(target, { bigint: true }), true, effectiveDir.ino, effectiveDir.nlink, target);
		shieldedEntries.set(relDir, entry);
		bySourceIno.set(effectiveDir.ino, entry);
		byShieldIno.set(entry.shieldStat.ino, entry);
		dirPaths.push(relDir);
	}
	return { roots: [shieldRoot], paths: shieldedPaths, entries: shieldedEntries, bySourceIno, byShieldIno, dirPaths };
}
async function canSynthesizeLiveOverlay(
	sandboxRoot: string,
	original: ReadonlyMap<string, BigIntStats>,
	overlayRootStat: BigIntStats,
	shieldedPaths?: ReadonlySet<string>,
	skipHardlinks = false,
	bindings?: ThinkfsBindings,
): Promise<boolean> {
	const rootStat = original.get("");
	if (!rootStat) return false;
	if (bindings?.rows === null) return false;
	const exceptions = bindings?.rows ?? bindings?.paths;
	let sample: [string, BigIntStats] | undefined;
	for (const [resource, stat] of original) {
		if (stat.dev !== rootStat.dev) return false;
		if (
			!sample &&
			resource &&
			!shieldedPaths?.has(resource) &&
			exceptions !== "all" && !exceptions?.has(resource) &&
			(stat.isDirectory() || (stat.isFile() && (!skipHardlinks || stat.nlink === 1n)))
		)
			sample = [resource, stat];
	}
	if (!sample) return true;
	const probed = await lstat(path.join(sandboxRoot, sample[0]), { bigint: true }).catch(() => undefined);
	return (
		probed !== undefined &&
		probed.dev === overlayRootStat.dev &&
		probed.ino === sample[1].ino &&
		probed.ctimeNs === sample[1].ctimeNs &&
		probed.mtimeNs === sample[1].mtimeNs
	);
}
type ThinkfsRows = ReadonlyMap<string, { readonly physical: BigIntStats; readonly source: BigIntStats }>;
interface ThinkfsBindings {
	readonly paths: "all" | ReadonlySet<string>;
	// Only a proven incompatible generation is negative. An unreadable mount proves nothing.
	rows?: ReadonlyMap<string, BigIntStats> | null;
	loading?: PromotableTask<boolean>;
}

// The imported generation owns the exceptional physical identities. A successor
// inherits only names to recheck, never inode numbers from the previous import.
async function resolveThinkfsBindings(
	root: string,
	rootStat: BigIntStats,
	original: ReadonlyMap<string, BigIntStats>,
	cache: LiveOverlayBaselineCache,
	signal?: AbortSignal,
): Promise<ThinkfsRows | undefined> {
	const bindings = cache.bindings;
	if (!bindings || cache.rowsByIno.has(rootStat.ino)) return undefined;
	const capture = async () => {
		const rows = new Map<string, BigIntStats>();
		const owners = new Set<bigint>();
		const slice = createEventLoopSlice(signal);
		for (const rel of bindings.paths === "all" ? original.keys() : bindings.paths) {
			if (!rel) continue;
			const pause = slice();
			if (pause) await pause;
			const source = original.get(rel);
			if (!source) return undefined;
			const expected = cache.rowsByIno.get(source.ino)?.physical;
			if (!expected) return undefined;
			let stat: BigIntStats;
			try {
				stat = lstatSync(path.join(root, rel), { bigint: true });
			} catch {
				return undefined;
			}
			if (stat.dev !== rootStat.dev || stat.ino === rootStat.ino) return undefined;
			if (!matchesThinkfsExpectedShape(stat, expected)) return null;
			const split = !source.isDirectory() && source.nlink > 1n && !cache.preservesHardlinks;
			if (!split && stat.ino === source.ino && stat.mtimeNs === source.mtimeNs && stat.ctimeNs === source.ctimeNs) continue;
			// An occupied destination needs a full pinning proof of every alias.
			if (owners.has(stat.ino) || (stat.ino !== source.ino && cache.rowsByIno.has(stat.ino))) return null;
			owners.add(stat.ino);
			rows.set(rel, stat);
		}
		return rows;
	};
	// Joiners can leave independently. The owner holds its mount through the last read.
	while (bindings.rows === undefined) {
		signal?.throwIfAborted();
		if (bindings.loading) {
			if (await bindings.loading.join(signal)) break;
			continue;
		}
		bindings.loading = createPromotableTask(async () => {
			try {
				bindings.rows = await capture();
				return true;
			} catch (error) {
				if (!signal?.aborted) throw error;
				return false;
			} finally {
				bindings.loading = undefined;
			}
		});
		await bindings.loading.join();
		signal?.throwIfAborted();
		break;
	}
	if (!bindings.rows || signal?.aborted) return undefined;
	const rows = new Map<string, { physical: BigIntStats; source: BigIntStats }>();
	for (const [rel, stat] of bindings.rows) {
		const source = original.get(rel);
		if (!source || stat.ino === rootStat.ino) return undefined;
		const physical = Object.assign(Object.create(Object.getPrototypeOf(stat)), stat, { dev: rootStat.dev, blksize: rootStat.blksize });
		rows.set(rel, { physical, source });
	}
	return rows;
}
function matchesThinkfsExpectedShape(actual: BigIntStats, expected: BigIntStats): boolean {
	return (
		actual.mode === expected.mode &&
		actual.nlink === expected.nlink &&
		actual.uid === expected.uid &&
		actual.gid === expected.gid &&
		actual.rdev === expected.rdev &&
		actual.size === expected.size &&
		actual.blocks === expected.blocks
	);
}
function readOverlayAtimePolicies(sourceRoot: string, shieldRoot?: string) {
	const mountPolicy = parseMountAtimePolicy(readFileSync("/proc/self/mountinfo", "utf8"));
	return {
		srcFile: mountPolicy(sourceRoot, false),
		srcDir: mountPolicy(sourceRoot, true),
		shieldFile: shieldRoot ? mountPolicy(shieldRoot, false) : 0,
		shieldDir: shieldRoot ? mountPolicy(shieldRoot, true) : 0,
	};
}
function updateArmedAtimes(
	armed: Map<string, bigint>,
	updates: Iterable<readonly [string, BigIntStats]>,
	policies: { readonly srcFile: number; readonly srcDir: number },
	nowSec: bigint,
): void {
	for (const [rel, curSrc] of updates) {
		if (!armed.has(rel)) continue;
		const policy = curSrc.isDirectory() ? policies.srcDir : policies.srcFile;
		if (isRelatimeDisarmed(curSrc, policy, nowSec)) armed.delete(rel);
		else armed.set(rel, curSrc.atimeNs);
	}
}
export function parseMountAtimePolicy(mounts: string | undefined) {
	const policies = mounts
		? mounts
				.trim()
				.split("\n")
				.map((line) => {
					const fields = line.split(" ");
					return {
						root: fields[4]!.replace(/\\([0-7]{3})/g, (_, octal: string) =>
							String.fromCharCode(Number.parseInt(octal, 8)),
						),
						flags: fields[5]!.split(","),
					};
				})
				.sort((a, b) => b.root.length - a.root.length)
		: [];
	return (target: string, directory: boolean) => {
		const flags = policies.find((mount) => containsFilesystemPath(mount.root, target))?.flags ?? [];
		return flags.includes("noatime") || flags.includes("ro") || (directory && flags.includes("nodiratime"))
			? MOUNT_ATIME_NONE
			: flags.includes("relatime")
				? MOUNT_ATIME_RELATIME
				: MOUNT_ATIME_STRICT;
	};
}
interface LiveOverlayMetaTemplate {
	readonly ino: bigint;
	readonly physical: BigIntStats;
	readonly source: BigIntStats;
	readonly isDir: boolean;
	readonly binRow: Buffer;
	readonly suffix: string;
	readonly changeTimeMs: number;
}
interface LiveOverlayMetaBodyCache {
	readonly shield: LiveOverlayAtimeShield | undefined;
	readonly buf: Buffer;
	readonly length: number;
	readonly count: number;
	readonly rowOffsetsByIno: ReadonlyMap<bigint, readonly number[]>;
}
interface LiveOverlayBaselineCache {
	readonly modes: ReadonlyMap<string, number>;
	readonly rowsByIno: LayeredMap<bigint, LiveOverlayMetaTemplate>;
	readonly preservesHardlinks?: boolean;
	readonly thinkfsPhysical?: boolean;
	readonly bindings?: ThinkfsBindings;
	atimeVersion: number;
	metaBody?: LiveOverlayMetaBodyCache;
}
function overlayPhysicalStats(
	source: BigIntStats,
	physicalNlink: bigint,
	thinkfsPhysical: boolean,
): BigIntStats {
	if (!thinkfsPhysical) return physicalNlink === source.nlink ? source : { ...source, nlink: physicalNlink };
	const isDir = source.isDirectory();
	const size = isDir ? 0n : source.size;
	const blocks = isDir || size === 0n ? 0n : (size + 511n) / 512n;
	return { ...source, nlink: physicalNlink, size, blocks };
}
function withLiveOverlayRowSource(row: LiveOverlayMetaTemplate, source: BigIntStats): LiveOverlayMetaTemplate {
	const binRow = Buffer.from(row.binRow);
	writeMetadataStat(binRow, METADATA_BINARY_STAT_BYTES, source);
	return { ...row, source, binRow };
}
function refreshLiveOverlayAtime(
	original: ReadonlyMap<string, BigIntStats>,
	cache: LiveOverlayBaselineCache | undefined,
	resource: string,
	liveStat: BigIntStats,
	snapshot?: WorkspaceStructureSnapshot,
): void {
	const mutable = original as Map<string, BigIntStats>;
	mutable.set(resource, liveStat);
	const entry = snapshot?.entries.get(resource);
	if (entry?.kind === "file" && entry.aliases?.length) {
		for (const aliasAbs of entry.aliases) {
			const aliasRel = relativeFilesystemPath(snapshot!.root, aliasAbs);
			if (aliasRel && aliasRel !== resource && mutable.get(aliasRel)?.ino === liveStat.ino) {
				mutable.set(aliasRel, liveStat);
			}
		}
	}
	if (cache && resource !== "") {
		const prev = cache.rowsByIno.get(liveStat.ino);
		const nextRow = prev
			? withLiveOverlayRowSource(prev, liveStat)
			: liveOverlayMetaTemplate(
					liveStat,
					cache.preservesHardlinks || !liveStat.isFile() ? liveStat.nlink : 1n,
					Boolean(cache.thinkfsPhysical),
				);
		cache.rowsByIno.set(liveStat.ino, nextRow);
		cache.atimeVersion++;
		if (!prev) cache.metaBody = undefined;
		const offsets = cache.metaBody?.rowOffsetsByIno.get(liveStat.ino);
		if (offsets && cache.metaBody) {
			for (const fileOffset of offsets) {
				writeMetadataStat(cache.metaBody.buf, fileOffset - METADATA_BINARY_HEADER_BYTES, liveStat);
			}
		}
	}
}
function liveOverlayMetaTemplate(
	source: BigIntStats,
	physicalNlink: bigint = source.nlink,
	thinkfsPhysical = false,
): LiveOverlayMetaTemplate {
	const isDir = source.isDirectory();
	const physical = overlayPhysicalStats(source, physicalNlink, thinkfsPhysical);
	const binRow = Buffer.allocUnsafe(METADATA_BINARY_ROW_BYTES);
	writeMetadataStat(binRow, 0, physical);
	writeMetadataStat(binRow, METADATA_BINARY_STAT_BYTES, source);
	binRow[METADATA_BINARY_ROW_BYTES - 1] = isDir ? METADATA_TAG_OVERLAY_DIR : METADATA_TAG_OVERLAY_FILE;
	return {
		ino: source.ino,
		physical,
		source,
		isDir,
		binRow,
		suffix: statChangeDigestSuffix(thinkfsPhysical ? physical : source),
		changeTimeMs: statMilliseconds(source, "ctime"),
	};
}
function buildLiveOverlayCache(
	original: ReadonlyMap<string, BigIntStats>,
	preservesHardlinks = false,
	thinkfsPhysical = false,
	paths: "all" | Set<string> = "all",
): LiveOverlayBaselineCache {
	const modes = new Map<string, number>();
	const rowsByIno = new Map<bigint, LiveOverlayMetaTemplate>();
	for (const [resource, source] of original) {
		modes.set(slash(resource), process.platform === "win32" ? 0 : Number(source.mode & POSIX_PERMISSION_MASK));
		if (thinkfsPhysical && paths !== "all" && !preservesHardlinks && !source.isDirectory() && source.nlink > 1n)
			paths.add(resource);
		if (resource === "" || rowsByIno.has(source.ino)) continue;
		// Live fuse-overlayfs omits preserve_hardlinks (nlink = 1); kernel overlayfs preserves real source.nlink.
		rowsByIno.set(
			source.ino,
			liveOverlayMetaTemplate(source, preservesHardlinks || !source.isFile() ? source.nlink : 1n, thinkfsPhysical),
		);
	}
	return {
		modes: LayeredMap.fork(modes),
		rowsByIno: LayeredMap.fork(rowsByIno),
		preservesHardlinks,
		thinkfsPhysical,
		bindings: thinkfsPhysical ? { paths } : undefined,
		atimeVersion: 0,
	};
}
function patchLiveOverlayCache(
	priorOriginal: ReadonlyMap<string, BigIntStats>,
	priorCache: LiveOverlayBaselineCache | undefined,
	captured: WorkspaceCapturedVersions,
	changed: ReadonlySet<string>,
	removed: ReadonlySet<string>,
): { readonly original: ReadonlyMap<string, BigIntStats>; readonly cache?: LiveOverlayBaselineCache } {
	const original = LayeredMap.fork(priorOriginal);
	for (const rel of removed) original.delete(rel);
	for (const rel of changed) {
		const entry = captured.entries.get(rel);
		if (entry) original.set(rel, entry.captured.info);
		else original.delete(rel);
	}
	if (!priorCache) return { original };
	const preservesHardlinks = Boolean(priorCache.preservesHardlinks);
	const thinkfsPhysical = Boolean(priorCache.thinkfsPhysical);
	const inherited = priorCache.bindings?.rows?.keys() ?? priorCache.bindings?.paths;
	let paths: "all" | Set<string> = "all";
	if (inherited && inherited !== "all") {
		paths = new Set();
		for (const rel of inherited) if (original.has(rel)) paths.add(rel);
		for (const rel of changed) if (original.has(rel)) paths.add(rel);
	}
	for (const rel of removed) {
		const prev = rel ? priorOriginal.get(rel) : undefined;
		if (prev && !prev.isDirectory() && prev.nlink > 1n)
			return { original, cache: buildLiveOverlayCache(original, preservesHardlinks, thinkfsPhysical, paths) };
	}
	for (const rel of changed) {
		const prev = rel ? priorOriginal.get(rel) : undefined;
		const next = rel ? captured.entries.get(rel)?.captured.info : undefined;
		if ((prev && !prev.isDirectory() && prev.nlink > 1n) || (next && !next.isDirectory() && next.nlink > 1n))
			return { original, cache: buildLiveOverlayCache(original, preservesHardlinks, thinkfsPhysical, paths) };
	}
	const modes = LayeredMap.fork(priorCache.modes);
	const rowsByIno = LayeredMap.fork(priorCache.rowsByIno);
	for (const rel of removed) {
		modes.delete(slash(rel));
		const prev = rel ? priorOriginal.get(rel) : undefined;
		if (prev) rowsByIno.delete(prev.ino);
	}
	for (const rel of changed) {
		const prev = rel ? priorOriginal.get(rel) : undefined;
		const next = captured.entries.get(rel)?.captured.info;
		if (prev && (!next || prev.ino !== next.ino)) rowsByIno.delete(prev.ino);
	}
	for (const rel of changed) {
		const source = captured.entries.get(rel)?.captured.info;
		if (!source) {
			modes.delete(slash(rel));
			continue;
		}
		modes.set(slash(rel), process.platform === "win32" ? 0 : Number(source.mode & POSIX_PERMISSION_MASK));
		if (rel !== "") {
			rowsByIno.set(
				source.ino,
				liveOverlayMetaTemplate(source, preservesHardlinks || !source.isFile() ? source.nlink : 1n, thinkfsPhysical),
			);
		}
	}
	return {
		original,
		cache: {
			modes: modes.compact(),
			rowsByIno: LayeredMap.fork(rowsByIno.compact()),
			preservesHardlinks,
			thinkfsPhysical,
			bindings: thinkfsPhysical ? { paths } : undefined,
			atimeVersion: 0,
		},
	};
}
async function canSynthesizeShieldOverlay(
	sourceRoot: string,
	sandboxRoot: string,
	overlayRootStat: BigIntStats,
	original: ReadonlyMap<string, BigIntStats>,
	entries: ReadonlyMap<string, ShieldedOverlayEntry>,
): Promise<boolean> {
	let sampleFile: [string, ShieldedOverlayEntry] | undefined;
	let sampleDir: [string, ShieldedOverlayEntry] | undefined;
	for (const [rel, entry] of entries) {
		if (!original.has(rel)) continue;
		if (!entry.isDir && !sampleFile) sampleFile = [rel, entry];
		else if (entry.isDir && !sampleDir) sampleDir = [rel, entry];
		if (sampleFile && sampleDir) break;
	}
	const matches = (probed: BigIntStats | undefined, s: BigIntStats, expectedNlink: bigint) =>
		probed !== undefined &&
		probed.dev === overlayRootStat.dev &&
		probed.ino === s.ino &&
		probed.mode === s.mode &&
		probed.nlink === expectedNlink &&
		probed.size === s.size &&
		probed.ctimeNs === s.ctimeNs &&
		probed.mtimeNs === s.mtimeNs;
	if (sampleFile) {
		const probed = await lstat(path.join(sandboxRoot, sampleFile[0]), { bigint: true }).catch(() => undefined);
		if (!matches(probed, sampleFile[1].shieldStat, sampleFile[1].shieldStat.nlink)) return false;
	}
	if (sampleDir) {
		const [probed, liveSrc] = await Promise.all([
			lstat(path.join(sandboxRoot, sampleDir[0]), { bigint: true }).catch(() => undefined),
			lstat(path.join(sourceRoot, sampleDir[0]), { bigint: true }).catch(() => undefined),
		]);
		const src = liveSrc ?? original.get(sampleDir[0]);
		if (!src || !matches(probed, sampleDir[1].shieldStat, src.nlink)) return false;
	}
	return true;
}
async function refreshArmedSourceAtimes(
	sourceRoot: string,
	original: ReadonlyMap<string, BigIntStats>,
	policies: { readonly srcFile: number; readonly srcDir: number },
	nowSec: bigint,
	signal?: AbortSignal,
	knownSourceStats?: ReadonlyMap<string, BigIntStats>,
	onLiveAtime?: (resource: string, stat: BigIntStats) => void,
	liveSourcesByIno?: Map<bigint, BigIntStats>,
	armedOut?: Map<string, bigint>,
	beforeOut?: Map<string, BigIntStats>,
): Promise<void> {
	const rootPrefix = sourceRoot.endsWith(path.sep) ? sourceRoot : `${sourceRoot}${path.sep}`;
	const slice = createEventLoopSlice(signal);
	for (const [rel, cachedSrc] of original) {
		if (!rel) continue;
		const srcPolicy = cachedSrc.isDirectory() ? policies.srcDir : policies.srcFile;
		if (isRelatimeDisarmed(cachedSrc, srcPolicy, nowSec)) continue;
		const yieldPromise = slice();
		if (yieldPromise) await yieldPromise;
		let curSrc = knownSourceStats?.get(rel);
		if (!curSrc) {
			try {
				curSrc = lstatSync(rootPrefix + rel, { bigint: true });
			} catch {
				continue;
			}
		}
		beforeOut?.set(rel, curSrc);
		if (
			(!sameObservedNonAtimeStat(cachedSrc, curSrc) || curSrc.atimeNs !== cachedSrc.atimeNs) &&
			sameFilesystemIdentity(cachedSrc, curSrc)
		) {
			liveSourcesByIno?.set(cachedSrc.ino, curSrc);
			onLiveAtime?.(rel, curSrc);
		}
		if (!isRelatimeDisarmed(curSrc, srcPolicy, nowSec)) armedOut?.set(rel, curSrc.atimeNs);
	}
}
async function collectPreseededOverlayStats(
	sourceRoot: string,
	sandboxRoot: string,
	upperRoot: string,
	overlayRootStat: BigIntStats,
	original: ReadonlyMap<string, BigIntStats>,
	signal?: AbortSignal,
	shield?: LiveOverlayAtimeShield,
	onLiveAtime?: (resource: string, stat: BigIntStats) => void,
	cursorClean = false,
	primedDirs?: Set<string>,
	knownSourceStats?: ReadonlyMap<string, BigIntStats>,
): Promise<
	| {
			readonly stats: ReadonlyMap<bigint, BigIntStats>;
			readonly sources: ReadonlyMap<bigint, BigIntStats>;
			readonly hasUpper: boolean;
			readonly synthesizedShield?: LiveOverlayAtimeShield;
	  }
	| undefined
> {
	const topUpper = await readdir(upperRoot);
	const hasShield = Boolean(shield && shield.entries.size > 0);
	const bySourceIno = new Map<bigint, BigIntStats>();
	const liveSourcesByIno = new Map<bigint, BigIntStats>();
	if (!hasShield) {
		const policies = readOverlayAtimePolicies(sourceRoot);
		await refreshArmedSourceAtimes(
			sourceRoot,
			original,
			policies,
			BigInt(Math.floor(Date.now() / 1000)),
			signal,
			knownSourceStats,
			onLiveAtime,
			liveSourcesByIno,
		);
		if (!topUpper.length && !liveSourcesByIno.size) return undefined;
	}
	const collectRoot = async (layerRoot: string, initial: readonly string[]) => {
		const queue = initial.slice();
		while (queue.length) {
			signal?.throwIfAborted();
			const rel = queue.pop()!;
			const layerPath = path.join(layerRoot, rel);
			const info = await lstat(layerPath, { bigint: true }).catch(() => undefined);
			if (!info) continue;
			const src = original.get(rel);
			if (src && !bySourceIno.has(src.ino)) {
				if (info.isDirectory()) await readdir(path.join(sandboxRoot, rel)).catch(() => undefined);
				const [ovl, curSrc] = await Promise.all([
					lstat(path.join(sandboxRoot, rel), { bigint: true }).catch(() => undefined),
					lstat(path.join(sourceRoot, rel), { bigint: true }).catch(() => undefined),
				]);
				if (ovl) {
					bySourceIno.set(src.ino, ovl);
					if (curSrc && sameFilesystemIdentity(src, curSrc)) {
						liveSourcesByIno.set(src.ino, curSrc);
						if (curSrc.atimeNs !== src.atimeNs) onLiveAtime?.(rel, curSrc);
					}
				}
			}
			if (info.isDirectory()) {
				for (const child of await readdir(layerPath).catch(() => [] as string[]))
					queue.push(path.join(rel, child));
			}
		}
	};
	if (topUpper.length) await collectRoot(upperRoot, topUpper);
	let synthesizedShield: LiveOverlayAtimeShield | undefined;
	if (shield && hasShield) {
		const canSynth =
			process.platform === "linux" &&
			(await canSynthesizeShieldOverlay(sourceRoot, sandboxRoot, overlayRootStat, original, shield.entries));
		if (canSynth) {
			synthesizedShield = shield;
			const srcPrefix = sourceRoot.endsWith(path.sep) ? sourceRoot : `${sourceRoot}${path.sep}`;
			const ovlPrefix = sandboxRoot.endsWith(path.sep) ? sandboxRoot : `${sandboxRoot}${path.sep}`;
			const dirsToPrime: string[] = [];
			const localLstat = (target: string): BigIntStats | undefined => {
				try {
					return lstatSync(target, { bigint: true });
				} catch {
					return undefined;
				}
			};
			const policies = readOverlayAtimePolicies(sourceRoot, shield.roots[0]);
			const nowSec = BigInt(Math.floor(Date.now() / 1000));
			const synthSlice = createEventLoopSlice(signal);
			for (const rel of shield.dirPaths) {
				if (primedDirs?.has(rel)) continue;
				const src = original.get(rel);
				if (!src || bySourceIno.has(src.ino)) continue;
				if (cursorClean && isRelatimeDisarmed(src, policies.srcDir, nowSec)) continue;
				const known = knownSourceStats?.get(rel);
				if (known) {
					if (!(known.atimeNs > known.mtimeNs && known.atimeNs > known.ctimeNs)) dirsToPrime.push(rel);
					continue;
				}
				const yieldPromise = synthSlice();
				if (yieldPromise) await yieldPromise;
				const curSrc = localLstat(srcPrefix + rel);
				if (curSrc && !(curSrc.atimeNs > curSrc.mtimeNs && curSrc.atimeNs > curSrc.ctimeNs))
					dirsToPrime.push(rel);
			}
			let primedStats: Map<string, BigIntStats> | undefined;
			if (dirsToPrime.length) {
				primedStats = new Map();
				await mapFilesystem(
					dirsToPrime,
					async (rel) => {
						await readdir(ovlPrefix + rel).catch(() => undefined);
						primedDirs?.add(rel);
						const fresh = localLstat(srcPrefix + rel);
						if (fresh) primedStats!.set(rel, fresh);
					},
					signal,
				);
			}
			const entrySlice = createEventLoopSlice(signal);
			let shieldEntries: LayeredMap<string, ShieldedOverlayEntry> | undefined;
			let shieldBySourceIno: LayeredMap<bigint, ShieldedOverlayEntry> | undefined;
			let shieldByShieldIno: LayeredMap<bigint, ShieldedOverlayEntry> | undefined;
			for (const [rel, initialEntry] of shield.entries) {
				let entry = initialEntry;
				const src = original.get(rel);
				if (!src || bySourceIno.has(src.ino)) continue;
				const srcDisarmed = cursorClean && isRelatimeDisarmed(src, entry.isDir ? policies.srcDir : policies.srcFile, nowSec);
				const shieldDisarmed =
					!entry.shieldPath ||
					isRelatimeDisarmed(entry.shieldStat, entry.isDir ? policies.shieldDir : policies.shieldFile, nowSec);
				if (srcDisarmed && shieldDisarmed) continue;
				const yieldPromise = entrySlice();
				if (yieldPromise) await yieldPromise;
				let curSrc: BigIntStats | undefined = src;
				if (!srcDisarmed) {
					curSrc = primedStats?.get(rel) ?? knownSourceStats?.get(rel) ?? localLstat(srcPrefix + rel);
					if (!curSrc || !sameFilesystemIdentity(src, curSrc)) continue;
					if (curSrc.atimeNs !== src.atimeNs) {
						liveSourcesByIno.set(src.ino, curSrc);
						onLiveAtime?.(rel, curSrc);
					}
				}
				// Refresh shield atime via CoW fork so already-claimed branches keep their frozen physical projection.
				if (!shieldDisarmed && entry.shieldPath) {
					const curShield = localLstat(entry.shieldPath);
					if (curShield && curShield.ino === entry.shieldStat.ino && curShield.atimeNs !== entry.shieldStat.atimeNs) {
						const refreshed = buildShieldedEntry(curShield, entry.isDir, entry.sourceIno, entry.expectedNlink, entry.shieldPath);
						(shieldEntries ??= LayeredMap.fork(shield.entries)).set(rel, refreshed);
						(shieldBySourceIno ??= LayeredMap.fork(shield.bySourceIno)).set(entry.sourceIno, refreshed);
						(shieldByShieldIno ??= LayeredMap.fork(shield.byShieldIno)).set(entry.shieldStat.ino, refreshed);
						entry = refreshed;
					}
				}
				if (entry.isDir && curSrc.nlink !== entry.expectedNlink) {
					liveSourcesByIno.set(src.ino, curSrc);
					bySourceIno.set(
						src.ino,
						Object.assign(Object.create(Object.getPrototypeOf(entry.shieldStat)), entry.shieldStat, {
							dev: overlayRootStat.dev,
							blksize: overlayRootStat.blksize,
							nlink: curSrc.nlink,
						}) as BigIntStats,
					);
				}
			}
			if (shieldEntries) {
				synthesizedShield = {
					...shield,
					entries: shieldEntries,
					bySourceIno: shieldBySourceIno!,
					byShieldIno: shieldByShieldIno!,
				};
			}
		} else {
			for (const shieldRoot of shield.roots) {
				const topShield = await readdir(shieldRoot).catch(() => [] as string[]);
				if (topShield.length) await collectRoot(shieldRoot, topShield);
			}
		}
	}
	return { stats: bySourceIno, sources: liveSourcesByIno, hasUpper: topUpper.length > 0, synthesizedShield };
}
function sameObservedNonAtimeStat(left: BigIntStats, right: BigIntStats): boolean {
	return sameFilesystemIdentity(left, right) && left.blocks === right.blocks && left.blksize === right.blksize;
}
async function preserveLiveOverlayMetadata(
	sourceRoot: string,
	overlayRoot: string,
	upperRoot: string,
	processRoot: string,
	native: boolean,
	original: ReadonlyMap<string, BigIntStats>,
	overlayRootStat: BigIntStats,
	cache: LiveOverlayBaselineCache,
	preseededBySourceIno?: ReadonlyMap<bigint, BigIntStats>,
	liveSourcesByIno?: ReadonlyMap<bigint, BigIntStats>,
	synthesizedShield?: LiveOverlayAtimeShield,
	pin?: (target: string) => Promise<BigIntStats>,
	pinSync?: (target: string) => BigIntStats,
	signal?: AbortSignal,
	extraPhysicalRows?: ThinkfsRows,
) {
	signal?.throwIfAborted();
	const mounts = native ? readFileSync("/proc/self/mountinfo", "utf8") : undefined;
	const atimePolicy = parseMountAtimePolicy(mounts);
	const overlayDev = overlayRootStat.dev;
	const overlayBlksize = overlayRootStat.blksize;
	const fileAtimePolicy = atimePolicy(sourceRoot, false);
	const dirAtimePolicy = atimePolicy(sourceRoot, true);
	const cachedRootSource = original.get("")!;
	let currentRootSource = await lstat(sourceRoot, { bigint: true }).catch(() => undefined);
	// Disarm relatime on the workspace root before execution starts so a sandbox readdir does not self-invalidate the run.
	if (
		native &&
		dirAtimePolicy === MOUNT_ATIME_RELATIME &&
		currentRootSource &&
		!isRelatimeDisarmed(currentRootSource, dirAtimePolicy, BigInt(Math.floor(Date.now() / 1000)))
	) {
		await readdir(sourceRoot).catch(() => undefined);
		currentRootSource = await lstat(sourceRoot, { bigint: true }).catch(() => undefined);
	}
	// Refresh relatime-only atime advances on the host root so metadata projection does not replay stale checkout atime.
	const rootSource =
		currentRootSource && sameFilesystemIdentity(cachedRootSource, currentRootSource)
			? currentRootSource
			: cachedRootSource;
	if (rootSource.atimeNs !== cachedRootSource.atimeNs) refreshLiveOverlayAtime(original, cache, "", rootSource);
	const currentOverlayRootStat = await lstat(overlayRoot, { bigint: true }).catch(() => undefined);
	const effectiveOverlayRootStat =
		currentOverlayRootStat &&
		currentOverlayRootStat.dev === overlayDev &&
		currentOverlayRootStat.ino === overlayRootStat.ino
			? currentOverlayRootStat
			: overlayRootStat;
	const rootPhysKey = `${overlayDev}:${effectiveOverlayRootStat.ino}`;
	const extraMappings = new Map<string, [BigIntStats, BigIntStats, number]>();
	const extraKeysBySourceIno = new Map<bigint, Set<string>>();
	let unpatchableInos: Set<bigint> | undefined;
	const recordExtraKey = (sourceIno: bigint, physKey: string) => {
		let keys = extraKeysBySourceIno.get(sourceIno);
		if (!keys) extraKeysBySourceIno.set(sourceIno, (keys = new Set()));
		keys.add(physKey);
	};
	const markUnpatchable = (ino: bigint) => (unpatchableInos ??= new Set()).add(ino);
	if (native) extraMappings.set(rootPhysKey, [effectiveOverlayRootStat, rootSource, dirAtimePolicy]);
	const image = native ? path.join(processRoot, "metadata.json") : undefined;
	const tempImage = image ? `${image}.tmp.${randomUUID()}` : undefined;
	const trailerStatic =
		image && tempImage
			? {
					upperStat: pinSync ? pinSync(upperRoot) : await pin!(upperRoot),
					parentPhysical: pinSync ? pinSync(path.dirname(overlayRoot)) : await pin!(path.dirname(overlayRoot)),
					parentSource: await withFilesystemReadView(undefined, (view) => view.stat(path.dirname(sourceRoot))),
					parentPolicy: atimePolicy(path.dirname(sourceRoot), true),
				}
			: undefined;
	// The base body is shared only within this generation. Project each exceptional
	// identity exactly once via the existing per-mount trailer, including split aliases.
	const replaced = new Set<bigint>();
	if (extraPhysicalRows) for (const { source } of extraPhysicalRows.values()) replaced.add(source.ino);
	const isRowSourceCurrent = (cur: BigIntStats | undefined, stat: BigIntStats): boolean =>
		cur !== undefined && (cur === stat || (sameObservedNonAtimeStat(cur, stat) && cur.atimeNs >= stat.atimeNs));
	const canUseSharedBody = Boolean(
		native &&
			image &&
			trailerStatic &&
			!preseededBySourceIno?.size &&
			!cache.rowsByIno.has(overlayRootStat.ino) &&
			!synthesizedShield?.byShieldIno.has(overlayRootStat.ino) &&
			(!liveSourcesByIno?.size ||
				[...liveSourcesByIno].every(([ino, stat]) => isRowSourceCurrent(cache.rowsByIno.get(ino)?.source, stat))),
	);
	let branchRows!: LayeredMap<bigint, LiveOverlayMetaTemplate>;
	let baseRowsSnapshot: LayeredMap<bigint, LiveOverlayMetaTemplate> | undefined;
	let syncedVersion = 0;
	let branchLocalInos: Set<bigint> | undefined;
	let rowOffsetsByIno: ReadonlyMap<bigint, readonly number[]> = new Map();
	const extraOffsetsByIno = new Map<bigint, number[]>();
	let metaFd = -1;
	try {
		const writeShieldOrBaseRow = (
			buf: Buffer,
			offset: number,
			fileBaseOffset: number,
			row: LiveOverlayMetaTemplate,
			shielded: ShieldedOverlayEntry | undefined,
			skipIno: bigint | undefined,
			recordOffset: (ino: bigint, sourceFileOffset: number) => void,
		): { offset: number; count: number } => {
			let written = 0;
			const copySource = (at: number) => {
				row.binRow.copy(buf, at, METADATA_BINARY_STAT_BYTES, METADATA_BINARY_STAT_BYTES * 2);
				recordOffset(row.ino, fileBaseOffset + at);
			};
			if (shielded) {
				const tag = row.isDir ? METADATA_TAG_OVERLAY_DIR : METADATA_TAG_OVERLAY_FILE;
				if (shielded.shieldStat.ino !== skipIno) {
					shielded.physBin.copy(buf, offset);
					copySource(offset + METADATA_BINARY_STAT_BYTES);
					buf[offset + METADATA_BINARY_ROW_BYTES - 1] = tag;
					offset += METADATA_BINARY_ROW_BYTES;
					written++;
				} else {
					markUnpatchable(row.ino);
				}
				// fuse-overlayfs can expose a shielded lower entry under its underlying source inode after readdir;
				// map both (overlayDev, shieldIno) and (overlayDev, sourceIno) to the same shield physical metadata.
				if (row.ino !== shielded.shieldStat.ino) {
					if (row.ino !== skipIno) {
						shielded.physBin.copy(buf, offset);
						buf.writeBigUInt64LE(row.ino, offset + METADATA_INO_BYTE_OFFSET);
						copySource(offset + METADATA_BINARY_STAT_BYTES);
						buf[offset + METADATA_BINARY_ROW_BYTES - 1] = tag;
						offset += METADATA_BINARY_ROW_BYTES;
						written++;
					} else {
						markUnpatchable(row.ino);
					}
				}
				return { offset, count: written };
			}
			if (row.ino === skipIno) {
				markUnpatchable(row.ino);
				return { offset, count: 0 };
			}
			row.binRow.copy(buf, offset);
			recordOffset(row.ino, fileBaseOffset + offset + METADATA_BINARY_STAT_BYTES);
			return { offset: offset + METADATA_BINARY_ROW_BYTES, count: 1 };
		};
		const appendTrailerRowsSync = (
			appendRow: (physical: BigIntStats, source: BigIntStats, policy: number, sourceIno?: bigint) => void,
			rows: ReadonlyMap<bigint, LiveOverlayMetaTemplate>,
			staticTrailer: NonNullable<typeof trailerStatic>,
		) => {
			if (extraPhysicalRows?.size) {
				for (const { physical, source } of extraPhysicalRows.values()) {
					const effectiveSource = rows.get(source.ino)?.source ?? liveSourcesByIno?.get(source.ino) ?? source;
					const physKey = `${physical.dev}:${physical.ino}`;
					if (physKey === rootPhysKey) {
						markUnpatchable(source.ino);
						continue;
					}
					const policy = source.isDirectory() ? dirAtimePolicy : fileAtimePolicy;
					extraMappings.set(physKey, [physical, effectiveSource, policy]);
					recordExtraKey(source.ino, physKey);
					appendRow(physical, effectiveSource, policy, source.ino);
				}
			}
			if (staticTrailer.upperStat.dev !== overlayDev || staticTrailer.upperStat.ino !== overlayRootStat.ino) {
				const upperKey = `${staticTrailer.upperStat.dev}:${staticTrailer.upperStat.ino}`;
				extraMappings.set(upperKey, [staticTrailer.upperStat, rootSource, dirAtimePolicy]);
				appendRow(staticTrailer.upperStat, rootSource, dirAtimePolicy);
			}
			extraMappings.set(`${staticTrailer.parentPhysical.dev}:${staticTrailer.parentPhysical.ino}`, [
				staticTrailer.parentPhysical,
				staticTrailer.parentSource,
				staticTrailer.parentPolicy,
			]);
			appendRow(staticTrailer.parentPhysical, staticTrailer.parentSource, staticTrailer.parentPolicy);
		};
		if (canUseSharedBody && image && tempImage && trailerStatic) {
			let body = cache.metaBody?.shield === synthesizedShield ? cache.metaBody : undefined;
			if (!body) {
				const buildRows = LayeredMap.fork(cache.rowsByIno);
				const startVersion = cache.atimeVersion;
				const maxBodyRows = buildRows.size + (synthesizedShield ? synthesizedShield.bySourceIno.size : 0);
				const bodyBuf = Buffer.allocUnsafe(maxBodyRows * METADATA_BINARY_ROW_BYTES);
				const bodyOffsets = new Map<bigint, number[]>();
				const recordBodyOffset = (ino: bigint, sourceFileOffset: number) => {
					let offsets = bodyOffsets.get(ino);
					if (!offsets) bodyOffsets.set(ino, (offsets = []));
					offsets.push(sourceFileOffset);
				};
				let bodyOffset = 0;
				let bodyCount = 0;
				const metaSlice = createEventLoopSlice(signal);
				for (const row of buildRows.values()) {
					const yieldPromise = metaSlice();
					if (yieldPromise) await yieldPromise;
					if (replaced.has(row.ino)) continue;
					const step = writeShieldOrBaseRow(
						bodyBuf, bodyOffset, METADATA_BINARY_HEADER_BYTES, row,
						synthesizedShield?.bySourceIno.get(row.ino), undefined, recordBodyOffset,
					);
					bodyOffset = step.offset;
					bodyCount += step.count;
				}
				if (cache.atimeVersion !== startVersion) {
					const changed = LayeredMap.diffKeys(buildRows, cache.rowsByIno);
					if (changed) {
						for (const ino of changed) {
							const cur = cache.rowsByIno.get(ino);
							const offsets = cur && bodyOffsets.get(ino);
							if (offsets) {
								for (const fileOffset of offsets) {
									writeMetadataStat(bodyBuf, fileOffset - METADATA_BINARY_HEADER_BYTES, cur.source);
								}
							}
						}
					}
				}
				body = cache.metaBody = {
					shield: synthesizedShield,
					buf: bodyBuf,
					length: bodyOffset,
					count: bodyCount,
					rowOffsetsByIno: bodyOffsets,
				};
			}
			// Snapshot branchRows and commit body + trailer synchronously so TS lookupMapping matches image bytes.
			branchRows = LayeredMap.fork(cache.rowsByIno);
			baseRowsSnapshot = LayeredMap.fork(cache.rowsByIno);
			syncedVersion = cache.atimeVersion;
			rowOffsetsByIno = body.rowOffsetsByIno;
			const headerBuf = Buffer.allocUnsafe(METADATA_BINARY_HEADER_BYTES);
			const trailerBaseOffset = METADATA_BINARY_HEADER_BYTES + body.length;
			const trailerBuf = Buffer.allocUnsafe((3 + (extraPhysicalRows?.size ?? 0)) * METADATA_BINARY_ROW_BYTES);
			let trailerOffset = 0;
			let trailerCount = 0;
			const appendTrailer = (physical: BigIntStats, source: BigIntStats, policy: number, sourceIno?: bigint) => {
				writeMetadataStat(trailerBuf, trailerOffset, physical);
				writeMetadataStat(trailerBuf, trailerOffset + METADATA_BINARY_STAT_BYTES, source);
				if (sourceIno !== undefined) {
					let list = extraOffsetsByIno.get(sourceIno);
					if (!list) extraOffsetsByIno.set(sourceIno, (list = []));
					list.push(trailerBaseOffset + trailerOffset + METADATA_BINARY_STAT_BYTES);
				}
				trailerBuf[trailerOffset + METADATA_BINARY_ROW_BYTES - 1] = policy;
				trailerOffset += METADATA_BINARY_ROW_BYTES;
				trailerCount++;
			};
			appendTrailer(effectiveOverlayRootStat, rootSource, dirAtimePolicy);
			appendTrailerRowsSync(appendTrailer, branchRows, trailerStatic);
			writeMetadataBinaryHeader(headerBuf, body.count + trailerCount, fileAtimePolicy, dirAtimePolicy, overlayDev, overlayBlksize);
			metaFd = openSync(tempImage, fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL, 0o600);
			writeBufferSyncFull(metaFd, headerBuf, METADATA_BINARY_HEADER_BYTES);
			if (body.length > 0) writeBufferSyncFull(metaFd, body.buf, body.length);
			writeBufferSyncFull(metaFd, trailerBuf, trailerOffset);
			closeSync(metaFd);
			metaFd = -1;
			renameSync(tempImage, image);
		} else {
			branchRows = LayeredMap.fork(cache.rowsByIno);
			baseRowsSnapshot = LayeredMap.fork(cache.rowsByIno);
			syncedVersion = cache.atimeVersion;
			if (liveSourcesByIno?.size) {
				for (const [ino, stat] of liveSourcesByIno) {
					const existing = branchRows.get(ino);
					if (existing && !isRowSourceCurrent(existing.source, stat)) {
						branchRows.set(ino, withLiveOverlayRowSource(existing, stat));
						(branchLocalInos ??= new Set()).add(ino);
					}
				}
			}
			const maxRows = 3 + (extraPhysicalRows?.size ?? 0) + branchRows.size + (synthesizedShield ? synthesizedShield.bySourceIno.size : 0);
			const metaBuf = image ? Buffer.allocUnsafe(METADATA_BINARY_HEADER_BYTES + maxRows * METADATA_BINARY_ROW_BYTES) : undefined;
			let metaOffset = METADATA_BINARY_HEADER_BYTES;
			let metaCount = 0;
			const localOffsets = new Map<bigint, number[]>();
			rowOffsetsByIno = localOffsets;
			const recordSourceStatOffset = (ino: bigint, sourceStatOffset: number) => {
				let offsets = localOffsets.get(ino);
				if (!offsets) localOffsets.set(ino, (offsets = []));
				offsets.push(sourceStatOffset);
			};
			const appendExplicitRow = (physical: BigIntStats, source: BigIntStats, policy: number, sourceIno?: bigint) => {
				if (!metaBuf) return;
				writeMetadataStat(metaBuf, metaOffset, physical);
				writeMetadataStat(metaBuf, metaOffset + METADATA_BINARY_STAT_BYTES, source);
				if (sourceIno !== undefined) recordSourceStatOffset(sourceIno, metaOffset + METADATA_BINARY_STAT_BYTES);
				metaBuf[metaOffset + METADATA_BINARY_ROW_BYTES - 1] = policy;
				metaOffset += METADATA_BINARY_ROW_BYTES;
				metaCount++;
			};
			if (native) appendExplicitRow(effectiveOverlayRootStat, rootSource, dirAtimePolicy);
			const metaSlice = createEventLoopSlice(signal);
			for (const row of branchRows.values()) {
				const yieldPromise = metaSlice();
				if (yieldPromise) await yieldPromise;
				if (replaced.has(row.ino)) continue;
				const preseeded = preseededBySourceIno?.get(row.ino);
				if (preseeded) {
					const physKey = `${preseeded.dev}:${preseeded.ino}`;
					if (physKey === rootPhysKey) {
						markUnpatchable(row.ino);
						continue;
					}
					if (native) {
						const policy = row.isDir ? dirAtimePolicy : fileAtimePolicy;
						extraMappings.set(physKey, [preseeded, row.source, policy]);
						recordExtraKey(row.ino, physKey);
						appendExplicitRow(preseeded, row.source, policy, row.ino);
					}
					continue;
				}
				if (metaBuf) {
					const step = writeShieldOrBaseRow(
						metaBuf, metaOffset, 0, row,
						synthesizedShield?.bySourceIno.get(row.ino),
						overlayRootStat.ino, recordSourceStatOffset,
					);
					metaOffset = step.offset;
					metaCount += step.count;
				}
			}
			if (image && tempImage && metaBuf && trailerStatic) {
				appendTrailerRowsSync(appendExplicitRow, branchRows, trailerStatic);
				writeMetadataBinaryHeader(metaBuf, metaCount, fileAtimePolicy, dirAtimePolicy, overlayDev, overlayBlksize);
				metaFd = openSync(tempImage, fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL, 0o600);
				writeBufferSyncFull(metaFd, metaBuf, metaOffset);
				closeSync(metaFd);
				metaFd = -1;
				renameSync(tempImage, image);
			}
		}
	} catch (error) {
		if (metaFd >= 0) {
			try { closeSync(metaFd); } catch {}
			metaFd = -1;
			if (tempImage) try { unlinkSync(tempImage); } catch {}
		}
		throw error;
	}
	const lookupMapping = (stat: FilesystemObservationEvidence): [BigIntStats, BigIntStats, number] | undefined => {
		const exact = extraMappings.get(`${stat.dev}:${stat.ino}`);
		if (exact) return exact;
		if (!native || stat.dev !== overlayDev) return undefined;
		const shielded = synthesizedShield?.byShieldIno.get(stat.ino) ?? synthesizedShield?.bySourceIno.get(stat.ino);
		if (shielded) {
			const hit = branchRows.get(shielded.sourceIno);
			if (!hit) return undefined;
			return [
				{
					...shielded.shieldStat,
					dev: overlayDev,
					ino: stat.ino,
					blksize: overlayBlksize,
					...(shielded.isDir ? { nlink: shielded.expectedNlink } : {}),
				} as BigIntStats,
				hit.source,
				shielded.isDir ? dirAtimePolicy : fileAtimePolicy,
			];
		}
		if (replaced.has(stat.ino)) return undefined;
		const hit = branchRows.get(stat.ino);
		if (!hit) return undefined;
		return [
			{ ...hit.physical, dev: overlayDev, blksize: overlayBlksize } as BigIntStats,
			hit.source,
			hit.isDir ? dirAtimePolicy : fileAtimePolicy,
		];
	};
	let frozen = false;
	let freezeSucceeded = false;
	const patchSourceAtimes = (updates: ReadonlyMap<bigint, BigIntStats>): boolean => {
		if (!updates.size) return true;
		if (frozen) return false;
		for (const ino of updates.keys()) {
			if (unpatchableInos?.has(ino) || !branchRows.has(ino)) return false;
			const extraKeys = extraKeysBySourceIno.get(ino);
			if (extraKeys) {
				for (const physKey of extraKeys) if (!extraMappings.has(physKey)) return false;
			}
			if (image) {
				const writtenOffsets = (rowOffsetsByIno.get(ino)?.length ?? 0) + (extraOffsetsByIno.get(ino)?.length ?? 0);
				const shielded = synthesizedShield?.bySourceIno.get(ino);
				const baseRequired =
					replaced.has(ino) || preseededBySourceIno?.has(ino) ? 0 : shielded && shielded.shieldStat.ino !== ino ? 2 : 1;
				if (writtenOffsets < Math.max(1, baseRequired + (extraKeys?.size ?? 0))) return false;
			}
		}
		if (image) {
			let fd = -1;
			try {
				fd = openSync(image, fsConstants.O_RDWR);
				const statBuf = Buffer.allocUnsafe(METADATA_BINARY_STAT_BYTES);
				for (const [ino, stat] of updates) {
					writeMetadataStat(statBuf, 0, stat);
					for (const list of [rowOffsetsByIno.get(ino), extraOffsetsByIno.get(ino)]) {
						if (!list) continue;
						for (const offset of list) {
							let pos = 0;
							while (pos < METADATA_BINARY_STAT_BYTES) {
								pos += writeSync(fd, statBuf, pos, METADATA_BINARY_STAT_BYTES - pos, offset + pos);
							}
						}
					}
				}
			} catch {
				frozen = true;
				return false;
			} finally {
				if (fd >= 0) try { closeSync(fd); } catch {}
			}
		}
		for (const [ino, stat] of updates) {
			const hit = branchRows.get(ino)!;
			if (hit.source !== stat) branchRows.set(ino, { ...hit, source: stat });
			const extraKeys = extraKeysBySourceIno.get(ino);
			if (extraKeys) {
				for (const physKey of extraKeys) {
					const prev = extraMappings.get(physKey)!;
					extraMappings.set(physKey, [prev[0], stat, prev[2]]);
				}
			}
		}
		return true;
	};
	// Reconcile same-generation cache.rowsByIno drifts incrementally once at freeze() handoff; fail closed to rebuild if unprovable.
	const freeze = (): boolean => {
		if (frozen) return freezeSucceeded;
		if (cache.atimeVersion !== syncedVersion) {
			const diff = baseRowsSnapshot ? LayeredMap.diffKeys(baseRowsSnapshot, cache.rowsByIno) : undefined;
			if (!diff) {
				frozen = true;
				return false;
			}
			const updates = new Map<bigint, BigIntStats>();
			for (const ino of diff) {
				const base = baseRowsSnapshot!.get(ino);
				const cur = cache.rowsByIno.get(ino);
				if (base === cur || (base && cur && base.source === cur.source)) continue;
				const existing = branchRows.get(ino);
				if (!cur || !existing) {
					frozen = true;
					return false;
				}
				if (existing.source === cur.source) continue;
				if (branchLocalInos?.has(ino)) {
					if (isRowSourceCurrent(existing.source, cur.source)) continue;
					if (!isRowSourceCurrent(cur.source, existing.source)) {
						frozen = true;
						return false;
					}
				} else if (!sameFilesystemIdentity(existing.source, cur.source)) {
					frozen = true;
					return false;
				}
				updates.set(ino, cur.source);
			}
			if (updates.size && !patchSourceAtimes(updates)) {
				frozen = true;
				return false;
			}
		}
		frozen = true;
		freezeSucceeded = true;
		return true;
	};
	const frozenSourceByIno = (ino: bigint, isRoot: boolean): BigIntStats | undefined => {
		if (!native || !freezeSucceeded) return undefined;
		if (isRoot) return rootSource;
		if (unpatchableInos?.has(ino)) return undefined;
		return branchRows.get(ino)?.source;
	};
	const journalBinding = extraPhysicalRows && { rootIno: effectiveOverlayRootStat.ino, rows: extraPhysicalRows };
	return { image, mounts, mappings: extraMappings, lookupMapping, freeze, frozenSourceByIno, pinnedByResource: undefined, journalBinding, modes: cache.modes };
}
function projectOverlayEntry(baseEntry: WorkspaceStructureEntry, stat: BigIntStats): WorkspaceStructureEntry {
	const change = { changeDigest: statChangeDigest(stat), changeTimeMs: statMilliseconds(stat, "ctime") };
	if (baseEntry.kind === "file") return { ...baseEntry, ...change, object: `${stat.dev}:${stat.ino}` };
	if (baseEntry.kind === "directory") {
		return {
			...baseEntry,
			...change,
			...(baseEntry.observed
				? {
						observed: Object.fromEntries(
							FILESYSTEM_OBSERVATION_FIELDS.map((field) => [field, stat[field]]),
						) as FilesystemObservationEvidence,
					}
				: {}),
		};
	}
	return { ...baseEntry, ...change };
}
async function synthesizeLiveOverlayStructure(
	sandboxRoot: string,
	baseline: WorkspaceStructureSnapshot,
	original: ReadonlyMap<string, BigIntStats>,
	overlayRootStat: BigIntStats,
	cache: LiveOverlayBaselineCache,
	preseededBySourceIno?: ReadonlyMap<bigint, BigIntStats>,
	synthesizedShield?: LiveOverlayAtimeShield,
	signal?: AbortSignal,
	extraPhysicalRows?: ThinkfsRows,
): Promise<WorkspaceStructureSnapshot> {
	const overlayDev = overlayRootStat.dev;
	const overlayDevStr = String(overlayDev);
	const overlayBlksize = overlayRootStat.blksize;
	const entries = new Map<string, WorkspaceStructureEntry>();
	const structSlice = createEventLoopSlice(signal);
	for (const [relative, baseEntry] of baseline.entries) {
		const yieldPromise = structSlice();
		if (yieldPromise) await yieldPromise;
		if (relative === "") {
			entries.set(relative, projectOverlayEntry(baseEntry, overlayRootStat));
			continue;
		}
		const source = original.get(relative);
		const tpl = source && cache.rowsByIno.get(source.ino);
		if (!source || !tpl) return baseline;
		const bound = extraPhysicalRows?.get(relative)?.physical ?? preseededBySourceIno?.get(source.ino);
		if (bound) {
			const projected = projectOverlayEntry(baseEntry, bound);
			entries.set(
				relative,
				projected.kind === "file" && projected.aliases
					? { ...projected, aliases: Object.freeze(projected.aliases.map((p) => path.join(sandboxRoot, path.relative(baseline.root, p)))) }
					: projected,
			);
			continue;
		}
		const shielded = synthesizedShield?.bySourceIno.get(source.ino);
		const suffix = shielded ? shielded.digestSuffix : tpl.suffix;
		const changeTimeMs = shielded ? shielded.changeTimeMs : tpl.changeTimeMs;
		const ino = shielded ? shielded.shieldStat.ino : source.ino;
		const change = { changeDigest: `${overlayDevStr}${suffix}`, changeTimeMs };
		entries.set(
			relative,
			baseEntry.kind === "file"
				? {
						...baseEntry,
						...change,
						object: `${overlayDevStr}:${ino}`,
						...(baseEntry.aliases
							? { aliases: Object.freeze(baseEntry.aliases.map((p) => path.join(sandboxRoot, path.relative(baseline.root, p)))) }
							: {}),
					}
				: baseEntry.kind === "directory"
					? {
							...baseEntry,
							...change,
							...(baseEntry.observed
								? {
										observed: shielded?.observedBase
											? ({
													...shielded.observedBase,
													dev: overlayDev,
													blksize: overlayBlksize,
												} as FilesystemObservationEvidence)
											: {
													...baseEntry.observed,
													dev: overlayDev,
													blksize: overlayBlksize,
													size: tpl.physical.size,
													blocks: tpl.physical.blocks,
												},
									}
								: {}),
						}
					: { ...baseEntry, ...change },
		);
	}
	return Object.freeze({ root: sandboxRoot, entries, complete: baseline.complete });
}
async function preserveSnapshotMetadata(
	sourceRoot: string,
	sandboxRoot: string,
	processRoot: string,
	native: boolean,
	captured?: ReadonlyMap<string, BigIntStats>,
	pin?: (target: string) => Promise<BigIntStats>,
	mergedRoot?: string,
	signal?: AbortSignal,
	pinSync?: (target: string) => BigIntStats,
	directoriesPreCreated = false,
) {
	signal?.throwIfAborted();
	const original = captured ?? (await captureSnapshotMetadata(sourceRoot));
	const names = [...original.keys()].sort((a, b) => a.length - b.length);
	const mounts = native ? readFileSync("/proc/self/mountinfo", "utf8") : undefined;
	const atimePolicy = parseMountAtimePolicy(mounts);
	// Check each parent before populating its children: a stale checkout may contain a symlink in its place.
	const resourceDepth = (resource: string) => (resource ? slash(resource).split("/").length : 0);
	const directoryLevels = new Map<number, string[]>();
	for (const resource of names)
		if (original.get(resource)!.isDirectory()) {
			const depth = resourceDepth(resource);
			const group = directoryLevels.get(depth);
			if (group) group.push(resource);
			else directoryLevels.set(depth, [resource]);
		}
	const linuxSync = process.platform === "linux";
	const lstatIfPresentSync = (target: string): BigIntStats | undefined => {
		try { return lstatSync(target, { bigint: true }); } catch (error) { if (isMissing(error)) return undefined; throw error; }
	};
	const runItems = async <T>(items: readonly T[], syncFn: (item: T) => void, asyncFn: (item: T) => Promise<void>) => {
		if (!linuxSync) return mapFilesystem(items, asyncFn, signal);
		const slice = createEventLoopSlice(signal);
		for (const item of items) {
			const yieldPromise = slice();
			if (yieldPromise) await yieldPromise;
			syncFn(item);
		}
	};
	if (!(linuxSync && directoriesPreCreated)) {
		for (const [, level] of [...directoryLevels].sort(([a], [b]) => a - b)) {
			signal?.throwIfAborted();
			await runItems(
				level,
				(r) => {
					const t = path.join(sandboxRoot, r), c = lstatIfPresentSync(t);
					if (!c) mkdirSync(t); else if (!c.isDirectory()) throw new Error(`snapshot directory type changed: ${r}`);
				},
				async (r) => {
					const t = path.join(sandboxRoot, r), c = await lstat(t).catch((e) => (isMissing(e) ? undefined : Promise.reject(e)));
					if (!c) await mkdir(t); else if (!c.isDirectory()) throw new Error(`snapshot directory type changed: ${r}`);
				},
			);
		}
	}
	signal?.throwIfAborted();
	const translated: [string, BigIntStats][] = [];
	const seenObjects = new Map<string, BigIntStats>();
	const frozenSources = native ? new Map<string, BigIntStats>() : undefined;
	const reversed = [...names].reverse();
	const currentStats: (BigIntStats | undefined)[] = linuxSync
		? new Array(reversed.length)
		: await mapFilesystem(reversed, (r) => lstat(path.join(sandboxRoot, r), { bigint: true }).catch((e) => (isMissing(e) ? undefined : Promise.reject(e))), signal);
	if (linuxSync) {
		const statSlice = createEventLoopSlice(signal);
		for (let i = 0; i < reversed.length; i++) {
			const yieldPromise = statSlice();
			if (yieldPromise) await yieldPromise;
			currentStats[i] = lstatIfPresentSync(path.join(sandboxRoot, reversed[i]!));
		}
	}
	const nonDirectories: [string, BigIntStats, BigIntStats][] = [];
	const directoryModes = new Map<number, [string, BigIntStats, BigIntStats][]>();
	for (const [index, resource] of reversed.entries()) {
		const current = currentStats[index];
		if (!current) continue; // A warmup can predate this name; exact input validation still decides adoption.
		const objKey = `${current.dev}:${current.ino}`;
		const existingSource = seenObjects.get(objKey);
		if (existingSource) {
			frozenSources?.set(resource, existingSource);
			continue;
		}
		const source = original.get(resource)!;
		if ((source.mode & POSIX_FILE_TYPE_MASK) !== (current.mode & POSIX_FILE_TYPE_MASK)) throw new Error(`snapshot object type changed: ${resource}`);
		if (source.uid !== current.uid || source.gid !== current.gid) throw new Error(`snapshot object ownership differs: ${resource}`);
		seenObjects.set(objKey, source);
		frozenSources?.set(resource, source);
		const target = path.join(sandboxRoot, resource);
		translated.push([target, source]);
		if (source.isDirectory()) {
			const depth = resourceDepth(resource);
			const group = directoryModes.get(depth);
			if (group) group.push([target, source, current]);
			else directoryModes.set(depth, [[target, source, current]]);
		} else nonDirectories.push([target, source, current]);
	}
	const dirtyTimes: [string, bigint][] = [];
	const needsMode = (s: BigIntStats, c: BigIntStats) => !s.isSymbolicLink() && (c.mode & POSIX_MODE_MASK) !== (s.mode & POSIX_MODE_MASK);
	const needsTimes = (s: BigIntStats, c: BigIntStats) => c.atimeNs !== s.atimeNs || c.mtimeNs !== s.mtimeNs;
	const applyMetaSync = ([t, s, c]: [string, BigIntStats, BigIntStats]) => {
		if (needsMode(s, c)) chmodSync(t, Number(s.mode & POSIX_MODE_MASK));
		if (needsTimes(s, c)) {
			(s.isSymbolicLink() ? lutimesSync : utimesSync)(t, Number(s.atimeNs) / NS_PER_SECOND, Number(s.mtimeNs) / NS_PER_SECOND);
			dirtyTimes.push([t, s.mtimeNs]);
		}
	};
	const applyMetaAsync = async ([t, s, c]: [string, BigIntStats, BigIntStats]) => {
		if (needsMode(s, c)) await chmod(t, Number(s.mode & POSIX_MODE_MASK));
		if (needsTimes(s, c)) {
			if (!s.isSymbolicLink()) await utimes(t, Number(s.atimeNs) / NS_PER_SECOND, Number(s.mtimeNs) / NS_PER_SECOND);
			dirtyTimes.push([t, s.mtimeNs]);
		}
	};
	await runItems(nonDirectories, applyMetaSync, applyMetaAsync);
	// Set parent modes last so a read-only directory cannot prevent its own snapshot from being populated.
	for (const [, level] of [...directoryModes].sort(([a], [b]) => b - a)) {
		signal?.throwIfAborted();
		await runItems(level, applyMetaSync, applyMetaAsync);
	}
	signal?.throwIfAborted();
	if (dirtyTimes.length) await restoreModifiedTimes(dirtyTimes);
	signal?.throwIfAborted();
	let rows: [BigIntStats, BigIntStats, number][];
	let pinnedByResource: Map<string, BigIntStats> | undefined;
	if (linuxSync && pinSync && !mergedRoot) {
		rows = [];
		const pinnedByPhysicalObj = new Map<string, BigIntStats>();
		const pinSlice = createEventLoopSlice(signal);
		for (const [target, source] of translated) {
			const yieldPromise = pinSlice();
			if (yieldPromise) await yieldPromise;
			if (!native && !source.isFile()) continue;
			const physical = pinSync(target);
			pinnedByPhysicalObj.set(`${physical.dev}:${physical.ino}`, physical);
			if (native) rows.push([physical, source, atimePolicy(path.join(sourceRoot, path.relative(sandboxRoot, target)), source.isDirectory())]);
		}
		if (native) {
			pinnedByResource = new Map<string, BigIntStats>();
			for (let i = 0; i < reversed.length; i++) {
				const current = currentStats[i];
				const physical = current && pinnedByPhysicalObj.get(`${current.dev}:${current.ino}`);
				if (physical) pinnedByResource.set(reversed[i]!, physical);
			}
		}
	} else {
		rows = (await mapFilesystem(
			translated.filter(([, source]) => native || Boolean(pin && source.isFile())),
			async ([target, source]): Promise<[BigIntStats, BigIntStats, number][]> => {
				const physical = await pin!(target);
				if (!native) return [];
				const relative = path.relative(sandboxRoot, target);
				const policy = atimePolicy(path.join(sourceRoot, relative), source.isDirectory());
				const entries: [BigIntStats, BigIntStats, number][] = [[physical, source, policy]];
				if (mergedRoot) {
					const merged = await pin!(path.join(mergedRoot, relative));
					if (merged.dev !== physical.dev || merged.ino !== physical.ino) entries.push([merged, source, policy]);
				}
				return entries;
			},
			signal,
		)).flat();
	}
	const image = native ? path.join(processRoot, "metadata.json") : undefined;
	if (image) {
		rows.push([
			pinSync ? pinSync(path.dirname(sandboxRoot)) : await pin!(path.dirname(sandboxRoot)),
			await withFilesystemReadView(undefined, (view) => view.stat(path.dirname(sourceRoot))),
			atimePolicy(path.dirname(sourceRoot), true),
		]);
		const buf = Buffer.allocUnsafe(METADATA_BINARY_HEADER_BYTES + rows.length * METADATA_BINARY_ROW_BYTES);
		writeMetadataBinaryHeader(buf, rows.length, 0, 0, 0n, 0n);
		let off = METADATA_BINARY_HEADER_BYTES;
		for (const [physical, source, policy] of rows) {
			writeMetadataStat(buf, off, physical);
			writeMetadataStat(buf, off + METADATA_BINARY_STAT_BYTES, source);
			buf[off + METADATA_BINARY_ROW_BYTES - 1] = policy;
			off += METADATA_BINARY_ROW_BYTES;
		}
		await writeFile(image, buf, { flag: "wx", mode: 0o600 });
	}
	return {
		image, mounts, mappings: new Map(rows.map((row) => [`${row[0].dev}:${row[0].ino}`, row])), pinnedByResource,
		...(frozenSources ? { frozenSources } : {}),
		modes: new Map([...original].map(([name, stat]) => [slash(name), process.platform === "win32" ? 0 : Number(stat.mode & POSIX_PERMISSION_MASK)])),
	};
}
type SourceBaselineScan = "unchanged" | "full" | { readonly dirtyDirs: readonly string[]; readonly dirtyFiles: readonly string[] };

async function scanSourceBaselineChanges(
	sourceRoot: string,
	captured: WorkspaceCapturedVersions,
	capturedAtMs: number,
	signal?: AbortSignal,
): Promise<SourceBaselineScan> {
	const dirtyDirs: string[] = [];
	const dirtyFiles: string[] = [];
	const scanSlice = createEventLoopSlice(signal);
	for (const [relative, { captured: prior, entry }] of captured.entries) {
		const yieldPromise = scanSlice();
		if (yieldPromise) await yieldPromise;
		const fullPath = relative ? path.join(sourceRoot, relative) : sourceRoot;
		let current: BigIntStats | undefined;
		try { current = lstatSync(fullPath, { bigint: true }); } catch {}
		if (current && sameFilesystemIdentity(prior.info, current)) {
			if (current.isSymbolicLink()) {
				try { if (readlinkSync(fullPath) === prior.link) continue; } catch {}
			} else if (prior.info.atimeNs === current.atimeNs && settledFilesystemStat(current, capturedAtMs, fullPath)) continue;
		}
		if ((!relative && (!current || !current.isDirectory())) || entry.kind === "symlink" || entry.kind === "unsupported")
			return "full";
		(entry.kind === "directory" ? dirtyDirs : dirtyFiles).push(relative);
		if (dirtyDirs.length + dirtyFiles.length >= captured.entries.size) return "full";
	}
	return dirtyDirs.length || dirtyFiles.length ? { dirtyDirs, dirtyFiles } : "unchanged";
}

async function captureWorkspaceFile(
	target: string,
	capturedEntry: Awaited<ReturnType<typeof captureFilesystemEntry>>,
	size: number,
	view: FilesystemReadView,
	pool: ContentChunkPool | undefined,
	settled: WorkspaceSettledFileCache | undefined,
	inputs: ResourceObjectInputs | undefined,
	signal?: AbortSignal,
): Promise<{ readonly file: FileContentVersion; readonly usedPool: boolean }> {
	const stat = capturedEntry.info;
	const borrowed = pool && (await inputs?.borrow(target, stat, pool, view));
	if (borrowed) return { file: borrowed, usedPool: true };
	const cached = settled?.get(target, stat, capturedEntry.resolvedPath, size);
	if (cached) return { file: cached, usedPool: false };
	const capturePool = settled && size <= settled.maxFileBytes ? settled.pool : pool;
	const takenAtMs = Date.now();
	const file = await captureFileContent(
		target, size, capturePool,
		{ stat, view, ...(capturedEntry.resolvedPath ? { realPath: capturedEntry.resolvedPath } : {}) },
		signal,
	);
	if (settled && capturePool === settled.pool) settled.set(target, file, takenAtMs);
	return { file, usedPool: !!pool && capturePool === pool };
}

/** Incrementally refresh only changed directories/files from a settled baseline, failing closed to full capture. */
async function refreshSourceBaseline(
	sourceRoot: string,
	prior: WorkspaceCapturedVersions,
	scan: { readonly dirtyDirs: readonly string[]; readonly dirtyFiles: readonly string[] },
	excludes: readonly string[],
	maxFiles: number,
	maxTreeBytes: number,
	view: FilesystemReadView,
	contents: ContentChunkPool | undefined,
	settledCache: WorkspaceSettledFileCache | undefined,
	inputs: ResourceObjectInputs | undefined,
	signal?: AbortSignal,
	captureContent = true,
): Promise<
	| {
			readonly captured: WorkspaceCapturedVersions;
			readonly capturedAtMs: number;
			readonly usedContents: boolean;
			readonly changed: ReadonlySet<string>;
			readonly removed: ReadonlySet<string>;
	  }
	| undefined
> {
	const capturedAtMs = Date.now();
	const nextEntries = LayeredMap.fork(prior.entries);
	const nextFiles = LayeredMap.fork(captureContent ? prior.files : new Map());
	const excludeSet = new Set(excludes);
	const removed = new Set<string>();
	const changed = new Set<string>();
	const bfsQueue: string[] = [];
	let usedContents = false;
	const removeSubtree = (prefix: string) => {
		const isDir = nextEntries.get(prefix)?.entry.kind === "directory";
		nextEntries.delete(prefix);
		nextFiles.delete(prefix);
		if (!isDir) return;
		const childPrefix = prefix + path.sep;
		for (const key of nextEntries.keys())
			if (key.startsWith(childPrefix)) { nextEntries.delete(key); nextFiles.delete(key); removed.add(key); }
	};
	const readFile = async (relative: string, capturedEntry: Awaited<ReturnType<typeof captureFilesystemEntry>>) => {
		const size = Number(capturedEntry.info.size);
		if (size > maxTreeBytes) return undefined;
		const res = await captureWorkspaceFile(path.join(sourceRoot, relative), capturedEntry, size, view, contents, settledCache, inputs, signal);
		if (res.usedPool) usedContents = true;
		return res.file;
	};
	for (const dir of [...scan.dirtyDirs].sort((a, b) => a.length - b.length)) {
		signal?.throwIfAborted();
		if (!nextEntries.has(dir)) continue;
		const priorDir = prior.entries.get(dir)!;
		const capturedDir = await captureFilesystemEntry(dir ? path.join(sourceRoot, dir) : sourceRoot, "directory", view).catch(() => undefined);
		if (!capturedDir?.info.isDirectory() || capturedDir.info.dev !== priorDir.captured.info.dev || capturedDir.info.ino !== priorDir.captured.info.ino)
			return undefined;
		nextEntries.set(dir, { captured: capturedDir, entry: captureWorkspaceStructureEntry(capturedDir, excludes) });
		changed.add(dir);
		const newChildren = new Set((capturedDir.entries ?? []).filter((c) => !excludeSet.has(c.name)).map((c) => c.name));
		for (const oldChild of priorDir.captured.entries ?? []) {
			if (excludeSet.has(oldChild.name) || newChildren.has(oldChild.name)) continue;
			const rel = dir ? path.join(dir, oldChild.name) : oldChild.name;
			removed.add(rel);
			removeSubtree(rel);
		}
		for (const name of newChildren) {
			const rel = dir ? path.join(dir, name) : name;
			if (!prior.entries.has(rel)) bfsQueue.push(rel);
		}
	}
	for (let cursor = 0; cursor < bfsQueue.length; cursor++) {
		signal?.throwIfAborted();
		const rel = bfsQueue[cursor]!;
		const capturedEntry = await captureFilesystemEntry(path.join(sourceRoot, rel), "directory", view).catch(() => undefined);
		if (!capturedEntry) return undefined;
		const entry = captureWorkspaceStructureEntry(capturedEntry, excludes);
		if (entry.kind === "unsupported") return undefined;
		nextEntries.set(rel, { captured: capturedEntry, entry });
		removed.delete(rel);
		changed.add(rel);
		if (nextEntries.size - 1 > maxFiles) return undefined;
		if (entry.kind === "file" && captureContent) {
			const file = await readFile(rel, capturedEntry);
			if (!file || statChangeDigest(file.stat) !== entry.changeDigest) return undefined;
			nextFiles.set(rel, file);
		} else if (entry.kind === "directory") {
			for (const child of capturedEntry.entries ?? []) if (!excludeSet.has(child.name)) bfsQueue.push(path.join(rel, child.name));
		}
	}
	for (const rel of scan.dirtyFiles) {
		signal?.throwIfAborted();
		if (removed.has(rel) || !nextEntries.has(rel)) continue;
		const capturedEntry = await captureFilesystemEntry(path.join(sourceRoot, rel), "directory", view).catch(() => undefined);
		if (!capturedEntry?.info.isFile()) return undefined;
		const entry = captureWorkspaceStructureEntry(capturedEntry, excludes);
		if (captureContent) {
			const file = await readFile(rel, capturedEntry);
			if (!file || statChangeDigest(file.stat) !== entry.changeDigest) return undefined;
			nextFiles.set(rel, file);
		}
		nextEntries.set(rel, { captured: capturedEntry, entry });
		changed.add(rel);
	}
	if (nextEntries.size - 1 > maxFiles) return undefined;
	let structureEntries: ReadonlyMap<string, WorkspaceStructureEntry>;
	let needAliasResolve = captureContent;
	if (captureContent) {
		let totalBytes = 0;
		const seenInodes = new Set<string>();
		const patchedStructure = LayeredMap.fork(prior.snapshot.entries);
		for (const rel of removed) patchedStructure.delete(rel);
		for (const rel of changed) {
			const item = nextEntries.get(rel);
			if (item) patchedStructure.set(rel, item.entry);
			else patchedStructure.delete(rel);
		}
		for (const [rel, { entry }] of nextEntries) {
			if (entry.kind === "file") {
				const uniqueInode = !entry.object || !seenInodes.has(entry.object);
				if (entry.object) seenInodes.add(entry.object);
				if (!nextFiles.get(rel) || (uniqueInode && (totalBytes += entry.size) > maxTreeBytes)) return undefined;
			}
		}
		structureEntries = patchedStructure.compact();
	} else {
		const patchedStructure = LayeredMap.fork(prior.snapshot.entries);
		for (const rel of removed) {
			const prev = prior.snapshot.entries.get(rel);
			if (prev?.kind === "file" && (prev.links !== 1 || prev.aliases)) needAliasResolve = true;
			patchedStructure.delete(rel);
		}
		for (const rel of changed) {
			const prev = prior.snapshot.entries.get(rel);
			if (prev?.kind === "file" && (prev.links !== 1 || prev.aliases)) needAliasResolve = true;
			const item = nextEntries.get(rel);
			if (item) {
				if (item.entry.kind === "file" && item.entry.links !== 1) needAliasResolve = true;
				patchedStructure.set(rel, item.entry);
			} else patchedStructure.delete(rel);
		}
		structureEntries = patchedStructure.compact();
	}
	await view.verify();
	const snapshot = needAliasResolve
		? workspaceStructureSnapshot(sourceRoot, structureEntries, true, undefined, !captureContent)
		: Object.freeze({ root: sourceRoot, entries: structureEntries, complete: true });
	return snapshot.complete
		? {
				captured: { snapshot, files: nextFiles.compact(), entries: nextEntries.compact() },
				capturedAtMs,
				usedContents,
				changed,
				removed,
			}
		: undefined;
}
function synthesizeInitialSandboxStructure(
	sandboxRoot: string,
	baseline: WorkspaceStructureSnapshot,
	pinnedStats: ReadonlyMap<string, BigIntStats>,
): WorkspaceStructureSnapshot | undefined {
	if (pinnedStats.size !== baseline.entries.size) return undefined;
	const entries = new Map<string, WorkspaceStructureEntry>();
	for (const [relative, baseEntry] of baseline.entries) {
		const stat = pinnedStats.get(relative);
		if (!stat) return undefined;
		const change = {
			changeDigest: statChangeDigest(stat),
			changeTimeMs: statMilliseconds(stat, "ctime"),
		};
		if (baseEntry.kind === "symlink") {
			if (!stat.isSymbolicLink()) return undefined;
			entries.set(relative, { ...baseEntry, ...change });
		} else if (baseEntry.kind === "directory") {
			if (!stat.isDirectory()) return undefined;
			entries.set(relative, {
				...baseEntry,
				observed: Object.fromEntries(
					FILESYSTEM_OBSERVATION_FIELDS.map((field) => [field, stat[field]]),
				) as FilesystemObservationEvidence,
				metadataDigest: filesystemMetadataDigest(stat),
				...change,
				mode: Number(stat.mode & 511n),
				uid: Number(stat.uid),
				gid: Number(stat.gid),
			});
		} else if (baseEntry.kind === "file") {
			if (!stat.isFile()) return undefined;
			entries.set(relative, {
				kind: "file",
				metadataDigest: filesystemMetadataDigest(stat),
				...change,
				mode: process.platform === "win32" ? 0 : Number(stat.mode & 511n),
				size: Number(stat.size),
				links: Number(stat.nlink),
				object: `${stat.dev}:${stat.ino}`,
				modified: String(stat.mtimeNs),
				ownership: `${stat.uid}:${stat.gid}:${stat.mode & 3584n}`,
			});
		} else {
			return undefined;
		}
	}
	return workspaceStructureSnapshot(sandboxRoot, entries, baseline.complete);
}
async function createWorkspaceTransactionDriver(
	workspace: ReturnType<typeof createWorkspaceObservation>,
): Promise<WorkspaceTransactionDriver> {
	// Each interval borrows the domain's original versions. Its writer later attributes overlapping changes.
	type VerifiedFileCapture = Awaited<ReturnType<typeof captureFileContent>>;
	type VerifiedVersionEntry = { readonly file: VerifiedFileCapture; readonly bytes: number };
	type BoundaryResult = { readonly versions: WorkspaceContentSnapshot; readonly racing: readonly string[]; readonly startedAt: number; readonly fenced: boolean };
	type SettledFinish =
		| { readonly reason: string; readonly before?: WorkspaceStructureSnapshot }
		| {
				readonly reason?: undefined;
				readonly after: WorkspaceStructureSnapshot;
				readonly versions: WorkspaceContentSnapshot;
				readonly fenced: boolean;
				readonly finishStartedAt: number;
				readonly capturedAt: number;
				readonly transitions: StructureTransitions;
		  };
	interface Capture {
		status: "exclusive" | "overlapping" | "contaminated";
		readonly enclosing: boolean;
		readonly owner?: string;
		foreignOverlap: boolean;
		before?: WorkspaceStructureSnapshot;
		beforeView?: WorkspaceVersionView;
		versions?: WorkspaceContentSnapshot;
		racing: readonly string[];
		startedAt: number;
		fenced: boolean;
		readonly retainedVersions: Map<string, VerifiedVersionEntry>;
	}
	const { sandboxRoot } = workspace;
	const projection = new ExecutionPathProjection({ sourceRoot: workspace.sourceRoot, workspaceRoot: sandboxRoot });
	// Single branch-scoped record table keyed by verified object version (changeDigest):
	// one record owns cached bytes, digest, and fenced in-flight read/digest promises for each object version.
	interface ObjectVersionRecord {
		file?: VerifiedFileCapture;
		bytes: number;
		digest?: Sha256Digest;
		pendingRead?: Promise<{ readonly file: VerifiedFileCapture; readonly cached?: VerifiedVersionEntry } | undefined>;
		pendingDigest?: Promise<Sha256Digest | undefined>;
	}
	const rawDigests = new WeakMap<Uint8Array, Sha256Digest>();
	const records = new Map<string, ObjectVersionRecord>();
	const contentLru = new Set<string>();
	const digestLru = new Set<string>();
	let versionBytes = 0;
	const knownDigestOf = (content: ContentVersion): Sha256Digest | undefined =>
		content instanceof ChunkedContent ? content.manifest.digest : rawDigests.get(content);
	const digestOf = (content: ContentVersion): Sha256Digest => {
		const known = knownDigestOf(content);
		if (known) return known;
		const computed = contentDigest(content);
		rawDigests.set(content as Uint8Array, computed);
		return computed;
	};
	const touchLru = (lru: Set<string>, key: string): void => {
		lru.delete(key);
		lru.add(key);
	};
	const ensureRecord = (key: string): ObjectVersionRecord => {
		let rec = records.get(key);
		if (!rec) records.set(key, (rec = { bytes: 0 }));
		return rec;
	};
	const pruneRecord = (key: string, rec: ObjectVersionRecord): void => {
		if (!rec.file && !rec.digest && !rec.pendingRead && !rec.pendingDigest) records.delete(key);
	};
	const trimDigestOnly = (): void => {
		const limit = Math.max(0, speculativeConfig().filesystem.maxDigestEntries);
		while (digestLru.size > limit) {
			const oldest = digestLru.values().next().value!;
			digestLru.delete(oldest);
			const rec = records.get(oldest);
			if (rec) {
				rec.digest = undefined;
				pruneRecord(oldest, rec);
			}
		}
	};
	const putDigest = (key: string, digest: Sha256Digest): void => {
		if (speculativeConfig().filesystem.maxDigestEntries <= 0 && !records.get(key)?.file) {
			trimDigestOnly();
			return;
		}
		const rec = ensureRecord(key);
		rec.digest = digest;
		if (!rec.file) touchLru(digestLru, key);
		trimDigestOnly();
	};
	const getVersion = (key: string, retainIn?: Map<string, VerifiedVersionEntry>): VerifiedVersionEntry | undefined => {
		const retained = retainIn?.get(key);
		if (retained) return retained;
		const rec = records.get(key);
		if (!rec?.file) return undefined;
		touchLru(contentLru, key);
		const hit: VerifiedVersionEntry = { file: rec.file, bytes: rec.bytes };
		retainIn?.set(key, hit);
		return hit;
	};
	const getDigest = (key: string): Sha256Digest | undefined => {
		const rec = records.get(key);
		if (!rec?.digest) return undefined;
		touchLru(rec.file ? contentLru : digestLru, key);
		return rec.digest;
	};
	const putVersion = (key: string, file: VerifiedFileCapture): VerifiedVersionEntry | undefined => {
		const budget = speculativeConfig().filesystem.maxTreeBytes;
		const bytes = contentMemory(file.content);
		const digest = knownDigestOf(file.content);
		const existing = records.get(key);
		if (existing?.file) {
			versionBytes -= existing.bytes;
			existing.file = undefined;
			existing.bytes = 0;
			contentLru.delete(key);
		}
		if (bytes > budget) {
			if (digest) putDigest(key, digest);
			else if (existing) {
				if (existing.digest) {
					touchLru(digestLru, key);
					trimDigestOnly();
				} else {
					pruneRecord(key, existing);
				}
			}
			return undefined;
		}
		while (versionBytes + bytes > budget && contentLru.size > 0) {
			const oldest = contentLru.values().next().value!;
			contentLru.delete(oldest);
			const other = records.get(oldest);
			if (!other?.file) continue;
			versionBytes -= other.bytes;
			other.digest ??= knownDigestOf(other.file.content);
			other.file = undefined;
			other.bytes = 0;
			if (other.digest) touchLru(digestLru, oldest);
			else pruneRecord(oldest, other);
		}
		const rec = ensureRecord(key);
		digestLru.delete(key);
		rec.file = file;
		rec.bytes = bytes;
		if (digest) rec.digest = digest;
		versionBytes += bytes;
		touchLru(contentLru, key);
		trimDigestOnly();
		return { file, bytes };
	};
	const captureVerifiedFile = (
		resource: string,
		entry: Extract<WorkspaceStructureEntry, { kind: "file" }>,
		fenced = false,
	): Promise<{ readonly file: VerifiedFileCapture; readonly cached?: VerifiedVersionEntry } | undefined> => {
		const key = entry.changeDigest;
		const cached = getVersion(key);
		if (cached) return Promise.resolve({ file: cached.file, cached });
		const target = path.resolve(sandboxRoot, resource);
		const readOnce = () => {
			const takenAtMs = Date.now();
			return captureFileContent(
				target,
				Math.min(entry.size, workspace.contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes),
				workspace.contents,
				{ digest: false },
			).then((captured) => {
				if (!captured) return undefined;
				const cacheable =
					statChangeDigest(captured.stat) === key &&
					(fenced || settledFilesystemStat(captured.stat, takenAtMs, target));
				const stored = cacheable ? (putVersion(key, captured) ?? { file: captured, bytes: contentMemory(captured.content) }) : undefined;
				return { file: captured, cached: stored };
			});
		};
		if (!fenced) return readOnce();
		const rec = ensureRecord(key);
		if (!rec.pendingRead) {
			const pending = readOnce().finally(() => {
				if (rec.pendingRead === pending) {
					rec.pendingRead = undefined;
					pruneRecord(key, rec);
				}
			});
			rec.pendingRead = pending;
		}
		return rec.pendingRead;
	};
	const captureDeferredDigest = async (
		resource: string,
		entry: Extract<WorkspaceStructureEntry, { kind: "file" }>,
		fenced: boolean,
		retainIn?: Map<string, VerifiedVersionEntry>,
	): Promise<Sha256Digest | undefined> => {
		const key = entry.changeDigest;
		const cachedVersion = getVersion(key, retainIn);
		if (cachedVersion && cachedVersion.file.content.byteLength === entry.size) return digestOf(cachedVersion.file.content);
		const existing = records.get(key);
		if (existing?.digest) {
			touchLru(existing.file ? contentLru : digestLru, key);
			return existing.digest;
		}
		if (fenced && existing?.pendingRead) {
			const readResult = await existing.pendingRead.catch(() => undefined);
			if (readResult && statChangeDigest(readResult.file.stat) === key && readResult.file.content.byteLength === entry.size) {
				if (readResult.cached) retainIn?.set(key, readResult.cached);
				return digestOf(readResult.file.content);
			}
		}
		const hashOnce = async (): Promise<Sha256Digest | undefined> => {
			const target = path.resolve(sandboxRoot, resource);
			const maxBytes = Math.min(entry.size, workspace.contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes);
			const takenAtMs = Date.now();
			try {
				const captured = await captureFileDigest(target, maxBytes, undefined, true);
				if (statChangeDigest(captured.stat) !== key || captured.bytesRead !== entry.size) return undefined;
				const digest = `sha256:${captured.hash}` as Sha256Digest;
				if (fenced || settledFilesystemStat(captured.stat, takenAtMs, target)) putDigest(key, digest);
				return digest;
			} catch (error) {
				if (isMissing(error) || error instanceof FilesystemCaptureChangedError) return undefined;
				throw error;
			}
		};
		if (!fenced) return hashOnce();
		const rec = ensureRecord(key);
		if (!rec.pendingDigest) {
			const pending = hashOnce().finally(() => {
				if (rec.pendingDigest === pending) {
					rec.pendingDigest = undefined;
					pruneRecord(key, rec);
				}
			});
			rec.pendingDigest = pending;
		}
		return rec.pendingDigest;
	};
	// Discard the entire unaccepted snapshot if a name disappears or an observed object changes during capture.
	const captureStructure = async (attempt = 1): Promise<WorkspaceStructureSnapshot> => {
		const last = attempt >= speculativeConfig().filesystem.stabilityAttempts;
		const snapshot = await workspace.structure.capture().catch((error: unknown) => {
			if (last || !(isMissing(error) || error instanceof FilesystemCaptureChangedError)) throw error;
		});
		return snapshot && (snapshot.complete || last) ? snapshot : captureStructure(attempt + 1);
	};
	let boundarySnapshot: WorkspaceStructureSnapshot | undefined;
	let boundaryMaxChangeTimeMs = Number.NEGATIVE_INFINITY;
	const snapshotMaxChangeTimeMs = (snapshot: WorkspaceStructureSnapshot): number => {
		if (boundarySnapshot && snapshot.entries === boundarySnapshot.entries) return boundaryMaxChangeTimeMs;
		const diffKeys =
			boundarySnapshot && Number.isFinite(boundaryMaxChangeTimeMs)
				? LayeredMap.diffKeys(boundarySnapshot.entries, snapshot.entries)
				: undefined;
		if (diffKeys !== undefined && boundarySnapshot) {
			let nextMax = boundaryMaxChangeTimeMs;
			let invalidated = false;
			for (const key of diffKeys) {
				const prev = boundarySnapshot.entries.get(key);
				const cur = snapshot.entries.get(key);
				if (cur && cur.changeTimeMs > nextMax) nextMax = cur.changeTimeMs;
				if (prev && prev.changeTimeMs >= boundaryMaxChangeTimeMs && (!cur || cur.changeTimeMs < prev.changeTimeMs))
					invalidated = true;
			}
			if (!invalidated || nextMax > boundaryMaxChangeTimeMs) {
				boundarySnapshot = snapshot;
				return (boundaryMaxChangeTimeMs = nextMax);
			}
		}
		let max = Number.NEGATIVE_INFINITY;
		for (const entry of snapshot.entries.values()) if (entry.changeTimeMs > max) max = entry.changeTimeMs;
		boundarySnapshot = snapshot;
		return (boundaryMaxChangeTimeMs = max);
	};
	let initialBaselineBytes = 0;
	for (const [resource, state] of workspace.baselineFrontier) {
		if (workspace.initialStructure.entries.get(resource)?.kind === "file") {
			initialBaselineBytes += contentMemory(state?.content);
		}
	}
	let versions: WorkspaceContentSnapshot = {
		snapshot: workspace.initialStructure,
		files: new Map(),
		unresolvedCount: 0,
		capturedBytes: initialBaselineBytes,
	};
	let fencedMode: "none" | "lazy" | "eager" = versions.snapshot.complete && !workspace.liveLower ? "eager" : "none";
	const active = new Set<Capture>();
	const lock = new RuntimeLifecycleLane();
	let poisonReason = versions.snapshot.complete ? undefined : "workspace_structure_limit";
	let clock: Awaited<ReturnType<typeof openWorkspaceChangeClock>> | undefined;
	const retain = (snapshot: WorkspaceStructureSnapshot, capture = true) =>
		captureWorkspaceContent(
			snapshot,
			versions,
			async (resource, entry) => (capture ? (await captureVerifiedFile(resource, entry, true))?.file : undefined),
			{
				maxBytes: speculativeConfig().filesystem.maxTreeBytes,
				memory: workspace.contents ? true : undefined,
				required: true,
				lazy: !capture,
				baseline: workspace.initialStructure,
				baselineMemory: (resource) => contentMemory(workspace.baselineFrontier.get(resource)?.content),
				reuse: (resource, entry) => {
					const prev = versions.files.get(resource);
					return prev && sameStructureEntry(entry, versions.snapshot.entries.get(resource), "change")
						? prev
						: undefined;
				},
			},
		);
	const readVersion = async (
		original: WorkspaceContentSnapshot,
		resource: string,
		current = false,
		retainIn?: Map<string, VerifiedVersionEntry>,
		fenced = false,
	): Promise<RegularFileState | undefined> => {
		if (
			!current &&
			workspace.thinkfsBaseline &&
			!original.files.has(resource) &&
			!workspace.baselineFrontier.has(resource) &&
			!isThinkfsSnapshotTouched(original.snapshot, resource)
		)
			return workspace.readBase(resource);
		const entry = original.snapshot.entries.get(resource);
		if (entry?.kind !== "file") return;
		if (!original.files.has(resource))
			return workspace.baselineFrontier.has(resource)
				? workspace.baselineFrontier.get(resource)
				: workspace.readBase(resource);
		const file = original.files.get(resource);
		const toState = (captured: FileContentVersion): RegularFileState => ({
			content: captured.content,
			identity: captured.stat,
			mode: process.platform === "win32" ? 0 : Number(captured.stat.mode & 511n),
		});
		if (file) return toState(file);
		const cached = getVersion(entry.changeDigest, retainIn);
		if (cached) return toState(cached.file);
		try {
			const captured = await captureVerifiedFile(resource, entry, fenced);
			if (captured && statChangeDigest(captured.file.stat) === entry.changeDigest) {
				if (captured.cached) retainIn?.set(entry.changeDigest, captured.cached);
				return toState(captured.file);
			}
			if (current) return undefined;
		} catch (error) {
			if (current && isMissing(error)) return undefined;
			if (!isMissing(error) && !(error instanceof FilesystemCaptureChangedError)) throw error;
		}
		if (current) return undefined;
		throw new Error("workspace transaction input is unavailable");
	};
	if (!poisonReason) {
		try {
			clock = await openWorkspaceChangeClock(workspace);
		} catch (error) {
			poisonReason = `workspace_transaction_clock:${errorMessage(error)}`;
		}
	}
	let disposed = false;
	const overlayDev = workspace.overlay ? BigInt(workspace.overlay.device) : undefined;
	const createCaptureHandle = (capture: Capture, start: BoundaryResult | undefined, beginAt: number): WorkspaceTransactionCapture => {
		capture.before = start && { ...start.versions.snapshot };
		capture.versions = start?.versions;
		capture.racing = start?.racing ?? [];
		capture.startedAt = start?.startedAt ?? beginAt;
		capture.fenced = start?.fenced ?? false;
		const assertAvailable = () => {
			if (capture.status === "contaminated" || !capture.before || !capture.versions)
				throw new Error("workspace transaction input is unavailable");
		};
		const resolveTransactionFile = (resource: string) => {
			assertAvailable();
			const entry = capture.before!.entries.get(resource);
			if (entry?.kind !== "file") return undefined;
			if (!capture.versions!.files.has(resource)) return { kind: "baseline" as const, entry };
			const file = capture.versions!.files.get(resource);
			if (file) return { kind: "captured" as const, entry, file };
			if (capture.racing.includes(resource)) throw new Error("workspace transaction input is unavailable");
			return { kind: "deferred" as const, entry };
		};
		const isUntouchedThinkfsBaseline = (resource: string): boolean =>
			Boolean(
				workspace.thinkfsBaseline &&
					capture.before &&
					!workspace.baselineFrontier.has(resource) &&
					!isThinkfsSnapshotTouched(capture.before, resource),
			);
		const input = async (resource: string, maxBytes = Infinity) => {
			assertAvailable();
			if (isUntouchedThinkfsBaseline(resource)) return (await workspace.readBase(resource, maxBytes))?.content;
			const ref = resolveTransactionFile(resource);
			if (!ref) return undefined;
			if (ref.entry.size > maxBytes) throw new Error("workspace transaction input exceeds capture limit");
			return (await readVersion(capture.versions!, resource, false, capture.retainedVersions, capture.fenced))?.content;
		};
		const inputEntry = async (resource: string, options?: { readonly listed?: boolean }): Promise<WorkspaceStructureEntry | undefined> => {
			assertAvailable();
			if (isUntouchedThinkfsBaseline(resource)) {
				const proven = await proveThinkfsBaselineEntry(
					workspace.thinkfsBaseline!.generation,
					workspace.thinkfsBaseline!.cache,
					resource,
					Boolean(options?.listed),
				);
				return proven && overlayDev !== undefined && "observed" in proven && proven.observed
					? { ...proven, observed: { ...proven.observed, dev: overlayDev } }
					: proven;
			}
			return capture.before!.entries.get(resource);
		};
		const inputDigest = async (resource: string): Promise<Sha256Digest | undefined> => {
			assertAvailable();
			if (isUntouchedThinkfsBaseline(resource)) {
				return proveThinkfsBaselineDigest(workspace.thinkfsBaseline!.generation, workspace.thinkfsBaseline!.cache, resource);
			}
			const ref = resolveTransactionFile(resource);
			if (!ref) return undefined;
			const { entry } = ref;
			if (ref.kind === "captured" && ref.file.content.byteLength === entry.size) return digestOf(ref.file.content);
			if (ref.kind === "deferred") return captureDeferredDigest(resource, entry, capture.fenced, capture.retainedVersions);
			const cachedVersion = getVersion(entry.changeDigest, capture.retainedVersions);
			if (cachedVersion && cachedVersion.file.content.byteLength === entry.size) return digestOf(cachedVersion.file.content);
			const cachedDigest = getDigest(entry.changeDigest);
			if (cachedDigest) return cachedDigest;
			const expected = workspace.liveLower && !workspace.baselineFrontier.has(resource) ? workspace.liveOriginal?.get(resource) : undefined;
			if (expected?.isFile() && Number(expected.size) === entry.size) {
				const cached = cachedCapture(expected, path.join(workspace.sourceRoot, resource));
				if (cached) return `sha256:${cached.hash}`;
			}
			const content = (await readVersion(capture.versions!, resource, false, capture.retainedVersions, capture.fenced))?.content;
			return content && content.byteLength === entry.size ? digestOf(content) : undefined;
		};
		if (capture.before) {
			capture.beforeView = { root: capture.before.root, entry: inputEntry, digest: inputDigest, version: input };
		}
		return {
			readBefore: (resource, maxBytes) =>
				serializeExclusive(async () => {
					if (!active.has(capture)) throw new Error("workspace transaction input is unavailable");
					if (!isSafeCount(maxBytes)) throw new Error("workspace transaction input budget is invalid");
					const content = await input(resource, maxBytes);
					if (content && content.byteLength > maxBytes) throw new Error("workspace transaction input exceeds capture limit");
					return content && readContent(content, 0, content.byteLength);
				}),
			finish: (ownership, finishSignal) => finish(capture, ownership, finishSignal),
			abort: (unchanged) => abort(capture, unchanged),
		};
	};
	const admitBeginIntoActive = (enclosing: boolean, owner: string | undefined): Capture => {
		const overlapped = active.size > 0;
		let foreignOverlap = owner === undefined;
		// Nested transactions inside an enclosing session still overlap each other,
		// but never degrade or contaminate the session-enclosing capture that owns the whole sandbox.
		for (const other of active) {
			if (other.status === "exclusive" && (enclosing || !other.enclosing)) other.status = "overlapping";
			if (owner === undefined || other.owner !== owner) {
				other.foreignOverlap = true;
				foreignOverlap = true;
			}
		}
		const capture: Capture = {
			status: overlapped ? "overlapping" : "exclusive",
			enclosing,
			owner,
			foreignOverlap,
			racing: [],
			startedAt: 0,
			fenced: false,
			retainedVersions: new Map(),
		};
		active.add(capture);
		return capture;
	};
	type WaveItem =
		| { readonly kind: "begin"; readonly enclosing: boolean; readonly owner?: string; readonly resolve: (v: WorkspaceTransactionCapture) => void; readonly reject: (e: unknown) => void }
		| { readonly kind: "finish"; readonly capture: Capture; readonly hasOwnership: boolean; readonly resolve: (v: SettledFinish) => void };
	let pendingWave: WaveItem[] | undefined;
	const flushGroup = async (
		finishes: Extract<WaveItem, { kind: "finish" }>[],
		begins: { readonly item: Extract<WaveItem, { kind: "begin" }>; readonly capture: Capture }[],
		overlapped: boolean,
		eager: boolean,
	): Promise<void> => {
		if (!finishes.length && !begins.length) return;
		const startedAt = Date.now();
		let boundary: BoundaryResult | undefined;
		let boundaryError: unknown;
		try {
			boundary = await captureBefore(overlapped, eager);
		} catch (error) {
			boundaryError = error;
		}
		const capturedAt = Date.now();
		if (boundary) {
			const after = boundary.versions.snapshot;
			for (const fin of finishes) {
				try {
					fin.resolve({
						after,
						versions: boundary.versions,
						fenced: boundary.fenced,
						finishStartedAt: startedAt,
						capturedAt,
						transitions: collectStructureTransitions(fin.capture.before!, after),
					});
				} catch (error) {
					fin.resolve({ reason: `workspace_transaction_capture:${errorMessage(error)}`, before: fin.capture.before });
				}
			}
			for (const beg of begins) beg.item.resolve(createCaptureHandle(beg.capture, boundary, startedAt));
			return;
		}
		for (const fin of finishes) {
			fin.resolve({ reason: `workspace_transaction_capture:${errorMessage(boundaryError)}`, before: fin.capture.before });
		}
		if (begins.length > 0) {
			poisonReason ??= `workspace_transaction_sync:${errorMessage(boundaryError)}`;
			for (const beg of begins) beg.item.resolve(createCaptureHandle(beg.capture, undefined, startedAt));
		}
	};
	const runWave = async (wave: WaveItem[]): Promise<void> => {
		// Seal synchronously upon entering `lock` so later arrivals cannot borrow this wave's snapshot.
		if (pendingWave === wave) pendingWave = undefined;
		let groupFinishes: Extract<WaveItem, { kind: "finish" }>[] = [];
		let groupBegins: { readonly item: Extract<WaveItem, { kind: "begin" }>; readonly capture: Capture }[] = [];
		const flushPending = async () => {
			if (!groupFinishes.length && !groupBegins.length) return;
			const f = groupFinishes;
			const b = groupBegins;
			groupFinishes = [];
			groupBegins = [];
			await flushGroup(f, b, true, false);
		};
		for (const item of wave) {
			if (item.kind === "begin") {
				if (disposed) {
					await flushPending();
					item.reject(new Error("workspace transaction driver is disposed"));
					continue;
				}
				const overlapped = active.size > 0;
				const shareable = !item.enclosing && overlapped && !poisonReason;
				if (!shareable) await flushPending();
				const capture = admitBeginIntoActive(item.enclosing, item.owner);
				if (poisonReason) item.resolve(createCaptureHandle(capture, undefined, Date.now()));
				else if (shareable) groupBegins.push({ item, capture });
				else await flushGroup([], [{ item, capture }], overlapped, !overlapped);
				continue;
			}
			const { capture } = item;
			if (!active.has(capture)) {
				item.resolve({ reason: "transaction_already_settled" });
				continue;
			}
			const shareable = !capture.enclosing && item.hasOwnership && capture.status === "overlapping" && capture.before !== undefined;
			if (!shareable) await flushPending();
			active.delete(capture);
			if (capture.enclosing && active.size > 0 && capture.status === "exclusive") capture.status = "overlapping";
			if (capture.status === "contaminated" || (capture.status === "overlapping" && !item.hasOwnership)) {
				item.resolve({ reason: "overlapping_workspace_transaction" });
			} else if (!capture.before) {
				item.resolve({ reason: poisonReason ?? "workspace_transaction_unavailable" });
			} else if (shareable) {
				groupFinishes.push(item);
			} else {
				await flushGroup([item], [], capture.status === "overlapping", false);
			}
		}
		await flushPending();
	};
	const enqueueWave = (item: WaveItem): void => {
		if (pendingWave) {
			pendingWave.push(item);
			return;
		}
		const wave: WaveItem[] = [item];
		pendingWave = wave;
		void lock.serialize(() => runWave(wave));
	};
	const serializeExclusive = <T>(operation: () => T | Promise<T>): Promise<T> => {
		pendingWave = undefined;
		return lock.serialize(operation);
	};
	const begin = (options?: { readonly enclosing?: boolean; readonly owner?: string }): Promise<WorkspaceTransactionCapture> =>
		new Promise<WorkspaceTransactionCapture>((resolve, reject) => {
			enqueueWave({ kind: "begin", enclosing: options?.enclosing === true, owner: options?.owner, resolve, reject });
		});
	/**
	 * Attribute an overlapped interval by its writer's trace: its changes are the paths it wrote, other changes are foreign and
	 * must not reach what it observed, and nothing may touch its own paths after it ended or while it ran.
	 */
	async function finish(
		capture: Capture,
		ownership?: () => Promise<WorkspaceTransactionOwnership | undefined>,
		signal?: AbortSignal,
	): Promise<WorkspaceTransactionDelta> {
		const settled = await new Promise<SettledFinish>((resolve) => {
			enqueueWave({ kind: "finish", capture, hasOwnership: Boolean(ownership), resolve });
		});
		if (settled.reason !== undefined)
			return {
				complete: false,
				reason: settled.reason,
				...(capture.beforeView ? { before: capture.beforeView } : {}),
			};
		const { after, capturedAt } = settled;
		const { paths, directories: changedDirs, symlinks: changedSymlinks, changed: structureChanges } =
			settled.transitions;
		const before = capture.before!;
		const beforeView = capture.beforeView!;
		const incomplete = (reason: string): WorkspaceTransactionDelta => ({
			complete: false,
			reason,
			before: beforeView,
		});
		const racing = new Set(capture.racing);
		const captureRegularDeltas = async (
			filePaths: readonly string[],
		): Promise<readonly WorkspaceRegularDelta[] | string> => {
			if (!filePaths.length) return [];
			const maxTreeBytes = speculativeConfig().filesystem.maxTreeBytes;
			let beforeEstimate = 0;
			let afterEstimate = 0;
			for (const relativePath of filePaths) {
				const beforeEntry = before.entries.get(relativePath);
				const afterEntry = after.entries.get(relativePath);
				if (beforeEntry?.kind === "file") beforeEstimate += beforeEntry.size;
				if (afterEntry?.kind === "file") afterEstimate += afterEntry.size;
				if (Math.max(beforeEstimate, afterEstimate) > maxTreeBytes)
					return "workspace transaction exceeds memory budget";
			}
			try {
				let beforeBytes = 0;
				let afterBytes = 0;
				let firstFailure: string | undefined;
				// Own regular-file endpoints are independent reads; stop on first failure or abort signal.
				const captured = await mapFilesystem(
					filePaths,
					async (relativePath): Promise<string | WorkspaceRegularDelta> => {
						if (firstFailure !== undefined) return firstFailure;
						signal?.throwIfAborted();
						const beforeEntry = before.entries.get(relativePath);
						if (
							capture.versions!.files.has(relativePath) &&
							!capture.versions!.files.get(relativePath) &&
							beforeEntry?.kind === "file" &&
							(racing.has(relativePath) || !getVersion(beforeEntry.changeDigest, capture.retainedVersions))
						)
							return (firstFailure = `overlapping_workspace_before:${relativePath}`);
						const previous = await readVersion(capture.versions!, relativePath, false, capture.retainedVersions, capture.fenced);
						signal?.throwIfAborted();
						const entry = after.entries.get(relativePath);
						const current = await readVersion(settled.versions, relativePath, true, undefined, settled.fenced);
						beforeBytes += contentMemory(previous?.content);
						afterBytes += contentMemory(current?.content);
						if (Math.max(beforeBytes, afterBytes) > maxTreeBytes)
							return (firstFailure = "workspace transaction exceeds memory budget");
						if (
							entry?.kind === "file" &&
							(!current?.identity || statChangeDigest(current.identity) !== entry.changeDigest)
						)
							return (firstFailure = `overlapping_workspace_write:after:${relativePath}`);
						return {
							relativePath,
							...(previous
								? {
										before: previous.content,
										beforeMode: previous.mode,
										...(previous.settled ? { beforeIdentity: previous.settled } : {}),
									}
								: {}),
							...(current ? { after: current.content, afterMode: current.mode } : {}),
						};
					},
					signal,
				);
				return firstFailure ?? captured.find((change): change is string => typeof change === "string") ?? (captured as WorkspaceRegularDelta[]);
			} catch (error) {
				return `workspace_transaction_capture:${errorMessage(error)}`;
			}
		};
		const resolvedTargets = new Map<string, WorkspaceResolvedTarget>();
		const resolvedTargetField = () => (resolvedTargets.size ? { resolvedTargets } : {});
		const completeDelta = (
			changes: readonly WorkspaceRegularDelta[],
			resultAfter: WorkspaceStructureSnapshot,
			changesList: readonly string[],
		): WorkspaceTransactionDelta => ({
			complete: true,
			before: beforeView,
			effects: diffWorkspaceStructures(before, resultAfter, changes, projection, changesList),
			...resolvedTargetField(),
			release: () => capture.retainedVersions.clear(),
		});
		const observationOnlyDelta = (): WorkspaceTransactionDelta => ({
			complete: true,
			observationOnly: true,
			hasWrites: true,
			before: beforeView,
			...resolvedTargetField(),
			release: () => capture.retainedVersions.clear(),
		});
		// An exclusive (or proven zero-foreign-writer) interval owns the full `after` snapshot directly.
		const finishExclusive = async (skipContent: boolean): Promise<WorkspaceTransactionDelta> => {
			if (!paths.length && !changedDirs.size && !changedSymlinks.size)
				return completeDelta([], after, structureChanges);
			if (skipContent) return observationOnlyDelta();
			const captured = await captureRegularDeltas(paths);
			return typeof captured === "string" ? incomplete(captured) : completeDelta(captured, after, structureChanges);
		};
		if (capture.status === "exclusive") {
			const hasChanges = paths.length > 0 || changedDirs.size > 0 || changedSymlinks.size > 0;
			const exclusiveOwnership = hasChanges && ownership ? await ownership().catch(() => undefined) : undefined;
			return finishExclusive(Boolean(exclusiveOwnership?.skipContent));
		}
		const owned = await ownership!().catch(() => undefined);
		if (!owned) return incomplete("overlapping_workspace_transaction");
		const trimRoot = (root: string) => (root.length > 1 && root.endsWith("/") ? root.slice(0, -1) : root);
		const sandboxNorm = trimRoot(slash(workspace.sandboxRoot));
		const sourceNorm = trimRoot(slash(workspace.sourceRoot));
		const maxSymlinkDepth = speculativeConfig().filesystem.maxSymlinkDepth;
		const walkEndpoint = (snapshot: WorkspaceStructureSnapshot, raw: string, followFinal: boolean) =>
			walkWorkspaceSnapshotPath(snapshot, raw, followFinal, sandboxNorm, sourceNorm, maxSymlinkDepth);
		const recordDeadline = (map: Map<string, number>, key: string, deadline: number) => {
			const prev = map.get(key);
			if (prev === undefined || deadline > prev) map.set(key, deadline);
		};
		const expandTargetWithAliases = (
			resource: string,
			deadline: number,
			targetDeadlines: Map<string, number>,
		): boolean => {
			const addAncestors = (name: string) => {
				for (const ancestor of workspaceAncestors(name)) recordDeadline(targetDeadlines, ancestor, deadline);
			};
			addAncestors(resource);
			for (const snapshot of [before, after]) {
				const entry = snapshot.entries.get(resource);
				if (entry?.kind === "file" && entry.links > 1) {
					if (!entry.aliases?.length) return false;
					for (const alias of entry.aliases) {
						const rel = relativeFilesystemPath(snapshot.root, alias);
						if (rel === undefined) return false;
						addAncestors(slash(rel));
					}
				}
			}
			return true;
		};
		type IntervalNamingState =
			| { readonly unprovable: true }
			| {
					readonly unprovable?: false;
					readonly symlinkMutated: ReadonlySet<string>;
					readonly dirRenamed: ReadonlySet<string>;
			  };
		const emptyNames: ReadonlySet<string> = new Set();
		const hitsNamingState = (
			walk: ReturnType<typeof walkWorkspaceSnapshotPath>,
			state: Exclude<IntervalNamingState, { readonly unprovable: true }>,
		): boolean =>
			walk.traversed.some((comp) => changedSymlinks.has(comp) || state.symlinkMutated.has(comp)) ||
			(state.dirRenamed.size > 0 && walk.traversedNonFinal.some((comp) => state.dirRenamed.has(comp)));
		const collectIntervalNamingMutations = (
			writes: readonly WorkspaceWriteRecord[],
			ownWritesForForeignDirCheck?: readonly WorkspaceWriteRecord[],
		): IntervalNamingState => {
			if (!writes.some((write) => write.naming !== undefined))
				return { symlinkMutated: emptyNames, dirRenamed: emptyNames };
			const symlinkMutated = new Set<string>();
			const dirRenamed = new Set<string>();
			const ownSet = ownWritesForForeignDirCheck ? new Set(ownWritesForForeignDirCheck) : undefined;
			const renames: [readonly string[], readonly string[]][] = [];
			const links: [readonly string[], readonly string[]][] = [];
			const namingWalks: ReturnType<typeof walkWorkspaceSnapshotPath>[] = [];
			const isEndpointSymlink = (name: string) =>
				before.entries.get(name)?.kind === "symlink" || after.entries.get(name)?.kind === "symlink";
			const isBeforeDir = (name: string) => before.entries.get(name)?.kind === "directory";
			const isAfterDir = (name: string) => after.entries.get(name)?.kind === "directory";
			for (const write of writes) {
				if (!write.naming) continue;
				const resolvedSlots: string[][] = [];
				for (const op of write.operands) {
					const wBefore = walkEndpoint(before, op.path, op.followFinal);
					const wAfter = walkEndpoint(after, op.path, op.followFinal);
					if (
						wBefore.unprovable ||
						wAfter.unprovable ||
						wBefore.traversed.some((comp) => changedSymlinks.has(comp)) ||
						wAfter.traversed.some((comp) => changedSymlinks.has(comp))
					)
						return { unprovable: true };
					namingWalks.push(wBefore, wAfter);
					const slotNames: string[] = [];
					if (wBefore.resolved !== undefined) slotNames.push(wBefore.resolved);
					if (wAfter.resolved !== undefined && wAfter.resolved !== wBefore.resolved)
						slotNames.push(wAfter.resolved);
					resolvedSlots.push(slotNames);
				}
				if (write.naming === "symlink") {
					for (const names of resolvedSlots) for (const name of names) symlinkMutated.add(name);
				} else if (write.naming === "rename") {
					if (write.externalPeer || resolvedSlots.length < 2) {
						for (const names of resolvedSlots)
							for (const name of names) {
								symlinkMutated.add(name);
								dirRenamed.add(name);
							}
					} else {
						const [srcNames, dstNames] = resolvedSlots as [string[], string[]];
						const allNames = [...srcNames, ...dstNames];
						if (allNames.some(isEndpointSymlink))
							for (const name of allNames) symlinkMutated.add(name);
						if (allNames.some(isBeforeDir) || (ownSet?.has(write) && allNames.some(isAfterDir)))
							for (const name of allNames) dirRenamed.add(name);
						renames.push([srcNames, dstNames]);
					}
				} else if (write.naming === "link") {
					if (write.externalPeer || resolvedSlots.length < 2) {
						for (const names of resolvedSlots) for (const name of names) symlinkMutated.add(name);
					} else if (!write.operands[0]!.followFinal) {
						const [srcNames, dstNames] = resolvedSlots as [string[], string[]];
						if (srcNames.some(isEndpointSymlink)) for (const name of dstNames) symlinkMutated.add(name);
						links.push([srcNames, dstNames]);
					}
				}
			}
			// Propagate strictly over finite observed event endpoints (never synthesize new strings).
			if ((symlinkMutated.size > 0 || dirRenamed.size > 0) && (renames.length > 0 || links.length > 0)) {
				let grew = true;
				while (grew) {
					grew = false;
					for (const [srcNames, dstNames] of renames) {
						const allEndpoints = [...srcNames, ...dstNames];
						if (allEndpoints.some((name) => symlinkMutated.has(name))) {
							for (const name of allEndpoints) {
								if (!symlinkMutated.has(name)) {
									symlinkMutated.add(name);
									grew = true;
								}
							}
						}
						const touchesDirOrNestedSymlink =
							allEndpoints.some((name) => dirRenamed.has(name)) ||
							allEndpoints.some((name) => {
								const prefix = name ? `${name}/` : "";
								for (const sym of symlinkMutated) {
									if (prefix ? sym.startsWith(prefix) : sym.length > 0) return true;
								}
								return false;
							});
						if (touchesDirOrNestedSymlink) {
							for (const name of allEndpoints) {
								if (!dirRenamed.has(name)) {
									dirRenamed.add(name);
									grew = true;
								}
							}
						}
					}
					for (const [srcNames, dstNames] of links) {
						if (srcNames.some((src) => symlinkMutated.has(src))) {
							for (const dst of dstNames) {
								if (!symlinkMutated.has(dst)) {
									symlinkMutated.add(dst);
									grew = true;
								}
							}
						}
					}
				}
			}
			const state = { symlinkMutated, dirRenamed };
			for (const walk of namingWalks) {
				if (hitsNamingState(walk, state)) return { unprovable: true };
			}
			return state;
		};
		const ownNamingState = collectIntervalNamingMutations(owned.writes);
		if (ownNamingState.unprovable) return incomplete("overlapping_workspace_write");
		// Track all unlinked/renamed paths so single-assignment symlink & surviving-object proofs stay fail-closed.
		let unlinkComplete = true;
		const unlinkedPaths = new Set<string>();
		for (const write of owned.writes) {
			if (!write.unlinked && write.naming !== "rename") continue;
			for (const op of write.operands) {
				const wB = walkEndpoint(before, op.path, op.followFinal);
				const wA = walkEndpoint(after, op.path, op.followFinal);
				if (
					wB.unprovable ||
					wA.unprovable ||
					hitsNamingState(wB, ownNamingState) ||
					hitsNamingState(wA, ownNamingState)
				) {
					unlinkComplete = false;
					break;
				}
				if (wB.resolved !== undefined) unlinkedPaths.add(wB.resolved);
				if (wA.resolved !== undefined) unlinkedPaths.add(wA.resolved);
			}
			if (!unlinkComplete) break;
		}
		const entryObjectId = (entry: WorkspaceStructureEntry | undefined): string | undefined =>
			entry?.kind === "file"
				? entry.object
				: entry?.kind === "directory" && entry.observed
					? `${entry.observed.dev}:${entry.observed.ino}`
					: undefined;
		const isUnlinked = (rel: string) => workspaceAncestors(rel).some((anc) => unlinkedPaths.has(anc));
		// Prove both intermediate lookup chain (single-assignment created symlinks + captured baseline lookups)
		// and kernel operation-time endpoint (`resolution.path` and/or surviving `resolution.object`) in O(path depth).
		const proveMutatedPath = (
			raw: string,
			followFinal: boolean,
			resolution: ObservedResolution | undefined,
			state: Exclude<IntervalNamingState, { readonly unprovable: true }>,
			knownAfter?: ReturnType<typeof walkWorkspaceSnapshotPath>,
		): WorkspaceResolvedTarget | undefined => {
			if (
				!unlinkComplete ||
				!resolution ||
				resolution.unresolved ||
				(resolution.path === undefined && resolution.object === undefined)
			)
				return undefined;
			const wA = knownAfter ?? walkEndpoint(after, raw, followFinal);
			if (wA.unprovable || wA.resolved === undefined) return undefined;
			if (state.dirRenamed.size > 0 && wA.traversedNonFinal.some((d) => state.dirRenamed.has(d))) return undefined;
			const baselineLookups = new Set<string>();
			for (const comp of wA.traversed) {
				if (changedSymlinks.has(comp) || state.symlinkMutated.has(comp)) {
					if (
						!state.symlinkMutated.has(comp) ||
						before.entries.get(comp) !== undefined ||
						after.entries.get(comp)?.kind !== "symlink" ||
						isUnlinked(comp)
					)
						return undefined;
				}
			}
			const target = wA.resolved;
			for (const visited of wA.visited) {
				if (visited !== target && before.entries.get(visited) !== undefined) baselineLookups.add(visited);
			}
			if (
				changedSymlinks.has(target) ||
				state.symlinkMutated.has(target) ||
				(followFinal &&
					(before.entries.get(target)?.kind === "symlink" || after.entries.get(target)?.kind === "symlink"))
			)
				return undefined;
			const wTB = walkEndpoint(before, target, false);
			const wTA = walkEndpoint(after, target, false);
			if (
				wTB.unprovable ||
				wTA.unprovable ||
				wTB.resolved !== target ||
				wTA.resolved !== target ||
				hitsNamingState(wTB, state) ||
				hitsNamingState(wTA, state)
			)
				return undefined;
			if (resolution.path !== undefined && resolution.path !== target) return undefined;
			if (resolution.object !== undefined) {
				if (isUnlinked(target)) return undefined;
				const bEntry = before.entries.get(target);
				const aEntry = after.entries.get(target);
				const bObj = entryObjectId(bEntry);
				const aObj = entryObjectId(aEntry);
				if (!bObj || bObj !== aObj || resolution.object !== bObj) return undefined;
				if (bEntry?.kind === "file" && bEntry.links > 1 && !bEntry.aliases?.length) return undefined;
			}
			const proven: WorkspaceResolvedTarget = { target, baselineLookups: [...baselineLookups] };
			const key = `${followFinal ? 1 : 0}\0${raw}`;
			if (!resolvedTargets.has(key)) resolvedTargets.set(key, proven);
			return proven;
		};
		// Zero foreign writers proves output ownership; inputs traversing mutated symlinks require both intermediate & endpoint proof.
		if (
			!capture.foreignOverlap &&
			capture.fenced &&
			settled.fenced &&
			capture.racing.length === 0 &&
			owned.endedAt < settled.finishStartedAt &&
			owned.hasForeignWriters &&
			!owned.hasForeignWriters(capture.startedAt, capturedAt)
		) {
			let inputsSafe = true;
			if (ownNamingState.symlinkMutated.size > 0 || ownNamingState.dirRenamed.size > 0 || changedSymlinks.size > 0) {
				const verifyObserved = (raw: string, followFinal: boolean, resolution: ObservedResolution | undefined) => {
					const wBefore = walkEndpoint(before, raw, followFinal);
					const wAfter = walkEndpoint(after, raw, followFinal);
					if (
						!wBefore.unprovable &&
						!wAfter.unprovable &&
						!hitsNamingState(wBefore, ownNamingState) &&
						!hitsNamingState(wAfter, ownNamingState)
					)
						return true;
					return Boolean(proveMutatedPath(raw, followFinal, resolution, ownNamingState, wAfter));
				};
				for (const [raw, access] of owned.observed) {
					if (
						(access.noFollowAt !== undefined || access.dirNoFollowAt !== undefined) &&
						!verifyObserved(raw, false, access.noFollowResolution)
					) {
						inputsSafe = false;
						break;
					}
					if (
						(access.followAt !== undefined || access.dirFollowAt !== undefined) &&
						!verifyObserved(raw, true, access.followResolution)
					) {
						inputsSafe = false;
						break;
					}
				}
			}
			if (inputsSafe) return finishExclusive(Boolean(owned.skipContent));
		}
		const hasOwnedWrites = owned.writes.length > 0;
		const canonicalWritten = new Set<string>();
		const ownWriteTraversed = new Set<string>();
		if (hasOwnedWrites) {
			for (const write of owned.writes) {
				for (const op of write.operands) {
					const { path: raw, followFinal } = op;
					const wBefore = walkEndpoint(before, raw, followFinal);
					const wAfter = walkEndpoint(after, raw, followFinal);
					if (
						wBefore.unprovable ||
						wAfter.unprovable ||
						hitsNamingState(wBefore, ownNamingState) ||
						hitsNamingState(wAfter, ownNamingState)
					) {
						const proven = !write.naming
							? proveMutatedPath(
									raw,
									followFinal,
									{
										...(op.resolvedPath !== undefined ? { path: op.resolvedPath } : {}),
										...(op.targetObject !== undefined ? { object: op.targetObject } : {}),
									},
									ownNamingState,
									wAfter,
								)
							: undefined;
						if (!proven) return incomplete(`overlapping_workspace_write:naming:${raw}`);
						canonicalWritten.add(proven.target);
						for (const anc of workspaceAncestors(proven.target)) ownWriteTraversed.add(anc);
						for (const comp of wBefore.traversed) ownWriteTraversed.add(comp);
						for (const comp of wAfter.traversed) ownWriteTraversed.add(comp);
						continue;
					}
					if (wBefore.resolved !== undefined) canonicalWritten.add(wBefore.resolved);
					if (wAfter.resolved !== undefined) canonicalWritten.add(wAfter.resolved);
					for (const comp of wBefore.traversed) ownWriteTraversed.add(comp);
					for (const comp of wAfter.traversed) ownWriteTraversed.add(comp);
				}
			}
		}
		// A writer owns the canonical entries it wrote at either endpoint, including every alias and moved descendant.
		const named = hasOwnedWrites
			? (resource: string) =>
					workspaceAncestors(resource).some((name) => canonicalWritten.has(name) || canonicalWritten.has(slash(name)))
			: () => false;
		const objects = new Set<string>();
		if (hasOwnedWrites) {
			let hasDirectoryWrite = false;
			for (const target of canonicalWritten) {
				const normalized = slash(target);
				for (const snapshot of [before, after]) {
					const entry = snapshot.entries.get(target) ?? (normalized !== target ? snapshot.entries.get(normalized) : undefined);
					if (entry?.kind === "directory") hasDirectoryWrite = true;
					else if (entry?.kind === "file" && entry.object) objects.add(entry.object);
				}
			}
			if (hasDirectoryWrite) {
				for (const snapshot of [before, after])
					for (const [name, entry] of snapshot.entries)
						if (entry.kind === "file" && entry.object && named(name)) objects.add(entry.object);
			}
		}
		const mine = hasOwnedWrites
			? (resource: string) =>
					named(resource) ||
					[before, after].some((snapshot) => {
						const entry = snapshot.entries.get(resource);
						return entry?.kind === "file" && !!entry.object && objects.has(entry.object);
					})
			: () => false;
		// Compute the exact owned structural projection once so `late`, interference checks, and `nextAfter` agree identically.
		const ownFiles = hasOwnedWrites ? paths.filter(mine) : [];
		const ownSymlinks = hasOwnedWrites ? [...changedSymlinks].filter(mine) : [];
		const ownDirs = hasOwnedWrites
			? [...changedDirs].filter((dir) => (dir ? mine(dir) : canonicalWritten.has("")))
			: [];
		const ownFileNames = new Set(ownFiles);
		const projectedNames = new Set<string>([...ownFiles, ...ownSymlinks, ...ownDirs]);
		if (hasOwnedWrites && !owned.skipContent) {
			for (const resource of projectedNames) {
				if (Math.floor(after.entries.get(resource)?.changeTimeMs ?? -Infinity) > owned.endedAt)
					return incomplete(`overlapping_workspace_write:late:${resource}`);
			}
		}
		const pathDeadlines = new Map<string, number>();
		const directoryDeadlines = new Map<string, number>();
		let checkedInputs = false;
		if (owned.observed.size > 0) {
			const foreignFiles = new Set([...racing, ...paths.filter((resource) => !ownFileNames.has(resource))]);
			const foreignSymlinks = new Set<string>();
			for (const sym of changedSymlinks) if (!mine(sym)) foreignSymlinks.add(sym);
			if (!capture.fenced || foreignFiles.size > 0 || foreignSymlinks.size > 0 || changedDirs.size > 0) {
				const observedMap = new Map<string, number>();
				const observedDirMap = new Map<string, number>();
				const recordObservedWalk = (
					raw: string,
					followFinal: boolean,
					access: WorkspaceObservedAccess,
					pathAt?: number,
					dirAt?: number,
				): boolean => {
					const walked = walkEndpoint(before, raw, followFinal);
					if (walked.unprovable || hitsNamingState(walked, ownNamingState)) {
						const wAfter = walkEndpoint(after, raw, followFinal);
						const proven = proveMutatedPath(
							raw,
							followFinal,
							followFinal ? access.followResolution : access.noFollowResolution,
							ownNamingState,
							wAfter,
						);
						if (!proven) return false;
						for (const visited of [...walked.visited, ...wAfter.visited, ...workspaceAncestors(proven.target)]) {
							if (pathAt !== undefined) recordDeadline(observedMap, visited, pathAt);
							if (dirAt !== undefined) recordDeadline(observedMap, visited, dirAt);
						}
						if (dirAt !== undefined) recordDeadline(observedDirMap, proven.target, dirAt);
						return true;
					}
					if (pathAt !== undefined)
						for (const visited of walked.visited) recordDeadline(observedMap, visited, pathAt);
					if (dirAt !== undefined) {
						for (const visited of walked.visited) recordDeadline(observedMap, visited, dirAt);
						if (walked.resolved !== undefined) recordDeadline(observedDirMap, walked.resolved, dirAt);
					}
					return true;
				};
				for (const [raw, access] of owned.observed) {
					if (
						(access.followAt !== undefined || access.dirFollowAt !== undefined) &&
						!recordObservedWalk(raw, true, access, access.followAt, access.dirFollowAt)
					)
						return incomplete(`overlapping_workspace_input:${raw}`);
					if (
						(access.noFollowAt !== undefined || access.dirNoFollowAt !== undefined) &&
						!recordObservedWalk(raw, false, access, access.noFollowAt, access.dirNoFollowAt)
					)
						return incomplete(`overlapping_workspace_input:${raw}`);
				}
				const seen = (resource: string) =>
					Math.max(
						observedMap.get(resource) ?? -Infinity,
						observedDirMap.get(path.dirname(resource).replace(/^\.$/, "")) ?? -Infinity,
					);
				// Do not trust final ctime > seen: verify by interval write evidence from the valid checkpoint.
				for (const foreign of new Set([...foreignFiles, ...foreignSymlinks])) {
					const obsAt = seen(foreign);
					if (obsAt <= -Infinity) continue;
					if (racing.has(foreign) || !expandTargetWithAliases(foreign, obsAt, pathDeadlines))
						return incomplete(`overlapping_workspace_input:${foreign}`);
					checkedInputs = true;
				}
				for (const [obs, obsAt] of observedMap) {
					if (!capture.fenced) {
						if (!expandTargetWithAliases(obs, obsAt, pathDeadlines))
							return incomplete(`overlapping_workspace_input:${obs}`);
						checkedInputs = true;
						continue;
					}
					const ancestors = workspaceAncestors(obs);
					for (const anc of ancestors) {
						if (racing.has(anc)) return incomplete(`overlapping_workspace_input:${anc}`);
						if (foreignSymlinks.has(anc)) {
							if (!expandTargetWithAliases(anc, obsAt, pathDeadlines))
								return incomplete(`overlapping_workspace_input:${anc}`);
							checkedInputs = true;
						}
					}
					if (!mine(obs) && ancestors.slice(1).some((anc) => changedDirs.has(anc))) {
						if (!expandTargetWithAliases(obs, obsAt, pathDeadlines))
							return incomplete(`overlapping_workspace_input:${obs}`);
						checkedInputs = true;
					}
				}
				for (const [dir, dirAt] of observedDirMap) {
					if (!capture.fenced || changedDirs.has(dir)) {
						if (
							!capture.fenced &&
							before.entries.get(dir)?.kind !== "directory" &&
							after.entries.get(dir)?.kind !== "directory"
						)
							continue;
						if (!expandTargetWithAliases(dir, dirAt, pathDeadlines))
							return incomplete(`overlapping_workspace_input:${dir}`);
						recordDeadline(directoryDeadlines, dir, dirAt);
						checkedInputs = true;
					}
				}
			}
		}
		if (hasOwnedWrites && !owned.skipContent) {
			for (const target of new Set([...canonicalWritten, ...projectedNames, ...ownWriteTraversed])) {
				if (!expandTargetWithAliases(target, capturedAt, pathDeadlines))
					return incomplete(`overlapping_workspace_write:alias:${target}`);
			}
			for (const dir of ownDirs) recordDeadline(directoryDeadlines, dir, capturedAt);
		}
		if (pathDeadlines.size > 0 || directoryDeadlines.size > 0) {
			const parentRel = (rel: string) => {
				const slashIdx = rel.lastIndexOf("/");
				return slashIdx < 0 ? "" : rel.slice(0, slashIdx);
			};
			const resolveWorkspaceWrites = (
				foreignWrites: readonly (WorkspaceWriteRecord & { readonly at: number })[],
			): boolean => {
				if (!foreignWrites.length) return false;
				const combinedNamingState =
					foreignWrites.some((write) => write.naming !== undefined) ||
					owned.writes.some((write) => write.naming === "rename")
						? collectIntervalNamingMutations([...owned.writes, ...foreignWrites], owned.writes)
						: ownNamingState;
				if (combinedNamingState.unprovable) return true;
				for (const write of foreignWrites) {
					for (const op of write.operands) {
						const wBefore = walkEndpoint(before, op.path, op.followFinal);
						const wAfter = walkEndpoint(after, op.path, op.followFinal);
						if (
							wBefore.unprovable ||
							wAfter.unprovable ||
							hitsNamingState(wBefore, combinedNamingState) ||
							hitsNamingState(wAfter, combinedNamingState)
						)
							return true;
						const resolvedTargets =
							wBefore.resolved !== undefined && wAfter.resolved !== undefined && wBefore.resolved !== wAfter.resolved
								? [wBefore.resolved, wAfter.resolved]
								: wBefore.resolved !== undefined
									? [wBefore.resolved]
									: wAfter.resolved !== undefined
										? [wAfter.resolved]
										: [];
						for (const rel of resolvedTargets) {
							const pathDeadline = pathDeadlines.get(rel);
							if (pathDeadline !== undefined && write.at <= pathDeadline + 1) return true;
							if (directoryDeadlines.size && rel !== "") {
								const dirDeadline = directoryDeadlines.get(parentRel(rel));
								if (dirDeadline !== undefined && write.at <= dirDeadline + 1) return true;
							}
						}
					}
				}
				return false;
			};
			if (
				await owned.interfered({
					from: capture.startedAt,
					pathDeadlines,
					directoryDeadlines,
					resolveWorkspaceWrites,
				})
			)
				return incomplete(
					hasOwnedWrites && !owned.skipContent
						? checkedInputs
							? "overlapping_workspace_interference"
							: "overlapping_workspace_write"
						: "overlapping_workspace_input",
				);
		}
		if (!hasOwnedWrites) return completeDelta([], before, []);
		if (owned.skipContent) return observationOnlyDelta();
		const captured = await captureRegularDeltas(ownFiles);
		if (typeof captured === "string") return incomplete(captured);
		const entries = LayeredMap.fork(before.entries);
		let aliasesTouched = false;
		const touchAlias = (item: WorkspaceStructureEntry | undefined) => {
			if (item?.kind === "file" && (item.links > 1 || Boolean(item.aliases?.length))) aliasesTouched = true;
		};
		const projectedChanges = new Set<string>();
		// Project the exact same owned structural set proved above; everything else stays at `before`.
		for (const name of projectedNames) {
			const previous = before.entries.get(name);
			const entry = after.entries.get(name);
			if (previous === entry) continue;
			if (name) projectedChanges.add(name);
			touchAlias(previous);
			touchAlias(entry);
			if (entry) entries.set(name, entry);
			else entries.delete(name);
		}
		const compacted = entries.compact();
		const nextAfter = aliasesTouched
			? workspaceStructureSnapshot(after.root, compacted, after.complete, undefined, Boolean(workspace.liveLower), (name) => {
					if (name) projectedChanges.add(name);
				})
			: Object.freeze({ root: after.root, entries: compacted, complete: after.complete });
		return completeDelta(captured, nextAfter, [...projectedChanges]);
	}
	async function captureBefore(overlapped = false, eager = !overlapped): Promise<BoundaryResult> {
		const settleOverlapped = async (
			earlier: WorkspaceStructureSnapshot,
			later: WorkspaceStructureSnapshot,
			startedAt: number,
		) => {
			const racing = collectStructureTransitions(earlier, later).paths;
			collectStructureTransitions(versions.snapshot, later);
			fencedMode = "none";
			versions = await retain(later, false);
			return { versions, racing, startedAt, fenced: false };
		};
		try {
			for (let attempt = 0; attempt < speculativeConfig().filesystem.stabilityAttempts; attempt++) {
				const currentAt = Date.now();
				const current = await captureStructure();
				const fencedSatisfied = eager ? fencedMode === "eager" : fencedMode !== "none";
				if (fencedSatisfied && sameWorkspaceChangeSnapshot(current, versions.snapshot))
					return { versions, racing: [], startedAt: currentAt, fenced: true };
				await advanceWorkspaceChangeClock(clock, current, snapshotMaxChangeTimeMs(current));
				const checkpointAt = Date.now();
				const checkpoint = await captureStructure();
				if (!sameWorkspaceChangeSnapshot(current, checkpoint)) {
					if (overlapped) return await settleOverlapped(current, checkpoint, currentAt);
					continue;
				}
				collectStructureTransitions(versions.snapshot, checkpoint);
				fencedMode = "none";
				versions = await retain(checkpoint, eager);
				if (eager) {
					const verified = await captureStructure();
					if (!sameWorkspaceChangeSnapshot(checkpoint, verified)) {
						if (overlapped) return await settleOverlapped(checkpoint, verified, checkpointAt);
						continue;
					}
				}
				fencedMode = eager ? "eager" : "lazy";
				return { versions, racing: [], startedAt: checkpointAt, fenced: true };
			}
			throw new Error("workspace did not stabilize before transaction execution");
		} catch (error) {
			if (!overlapped) throw error;
			// A still-moving start keeps its racing names unread until their writers can prove ownership.
			const fallbackAt = Date.now();
			const current = await captureStructure();
			await advanceWorkspaceChangeClock(clock, current, snapshotMaxChangeTimeMs(current));
			return await settleOverlapped(current, await captureStructure(), fallbackAt);
		}
	}
	const abort = (capture: Capture, unchanged?: true): Promise<void> =>
		serializeExclusive(async () => {
			capture.retainedVersions.clear();
			if (active.delete(capture) && !unchanged)
				for (const other of active) if (capture.enclosing || !other.enclosing) other.status = "contaminated";
		});
	const dispose = (): Promise<void> =>
		serializeExclusive(async () => {
			disposed = true;
			for (const capture of active) {
				capture.status = "contaminated";
				capture.retainedVersions.clear();
			}
			active.clear();
			records.clear();
			contentLru.clear();
			digestLru.clear();
			versionBytes = 0;
			boundarySnapshot = undefined;
			boundaryMaxChangeTimeMs = Number.NEGATIVE_INFINITY;
			versions = {
				snapshot: Object.freeze({ root: sandboxRoot, entries: new Map(), complete: false }),
				files: new Map(),
				unresolvedCount: 0,
			};
			const closingClock = clock;
			clock = undefined;
			await closingClock?.handle.close();
		});
	return { begin, dispose };
}
/** Remove a tree this process owns, whatever modes a command left in it: a directory without owner write or search keeps its entries. */
export const removeOwnedTree = async (target: string): Promise<void> => {
	if (!isForegroundPriority()) await waitForForegroundDrain();
	await rm(target, { recursive: true, force: true }).catch(async (error: unknown) => {
		if (!hasErrorCode(error, "EACCES") && !hasErrorCode(error, "EPERM")) throw error;
		const grant = async (directory: string): Promise<void> => {
			if (!(await lstat(directory).catch(() => undefined))?.isDirectory()) return;
			await chmod(directory, 0o700).catch(() => {});
			for (const entry of await readFilesystemDirectory(directory).catch(() => []))
				if (entry.isDirectory()) await grant(path.join(directory, entry.name));
		};
		await grant(target);
		await rm(target, { recursive: true, force: true });
	});
};
function throwIfAborted(signal?: AbortSignal): void {
	if (!signal?.aborted) return;
	throw signal.reason instanceof Error ? signal.reason : new Error("sandbox preparation aborted");
}
/** Case-insensitive volumes, and win32 trailing dots and spaces, spell the same excluded entry differently. */
const snapshotSegment =
	process.platform === "win32"
		? (segment: string) => segment.replace(/[. ]+$/u, "").toLowerCase()
		: process.platform === "darwin"
			? (segment: string) => segment.toLowerCase()
			: (segment: string) => segment;
function isSnapshotExcluded(relative: string): boolean {
	return relative
		.split("/")
		.map(snapshotSegment)
		.some(
			(segment) =>
				(speculativeConfig().filesystem.excludes as readonly string[]).includes(segment) ||
				(segment.startsWith(SANDBOX_STAGING_FILE_PREFIX) &&
					(segment.endsWith(".tmp") || segment.endsWith(".lnk"))),
		);
}
async function collectSandboxChanges(
	workspace: ReturnType<typeof createWorkspaceObservation>,
	frontier: readonly string[],
): Promise<readonly SandboxFileChange[]> {
	return withFilesystemReadView(undefined, async (view) => {
		const resources = [...new Set(frontier)]
			.filter((resource) => !isSnapshotExcluded(slash(resource)))
			.sort();
		// Changed files share their directories: each is walked once, and the files are read concurrently.
		const capture = sharedWalk(captureFilesystemEntry);
		// Changed files share their directories: each is walked once, and the files are read concurrently.
		const source = sharedWalk((target) => captureFilesystemEntry(target, undefined, view));
		return mapFilesystem(resources, async (resource): Promise<SandboxFileChange> => {
			if (!resource || path.isAbsolute(resource) || resource.split("/").includes(".."))
				throw new Error(`invalid sandbox change path: ${resource}`);
			const target = path.resolve(workspace.sourceRoot, resource);
			const sandboxTarget = path.resolve(workspace.sandboxRoot, resource);
			if (
				!containsFilesystemPath(workspace.sourceRoot, target) ||
				!containsFilesystemPath(workspace.sandboxRoot, sandboxTarget)
			)
				throw new Error(`sandbox change escapes workspace: ${resource}`);
			await assertNoSymlinkPath(workspace.sourceRoot, target, source);
			await assertNoSymlinkPath(workspace.sandboxRoot, sandboxTarget, capture);
			const before = workspace.baselineFrontier.has(resource)
				? workspace.baselineFrontier.get(resource)
				: await workspace.readBase(resource);
			const after = await readRegularState(sandboxTarget, undefined, undefined, workspace.contents);
			return {
				root: workspace.sourceRoot,
				target,
				resource,
				before: before?.content,
				after: after?.content,
				beforeMode: before?.mode,
				afterMode: after?.mode,
				afterModified: after?.identity && String(after.identity.mtimeNs),
				...(before?.settled ? { beforeIdentity: before.settled } : {}),
			};
		});
	});
}
function createProjectedStructureBase(
	sandboxRoot: string,
	baseline: WorkspaceStructureSnapshot,
	device: string,
	allowExternalLinks: boolean,
) {
	const devicePrefix = `${device}:`;
	const baselineSameDevice =
		baseline.root === sandboxRoot &&
		(() => {
			for (const entry of baseline.entries.values()) {
				if (entry.kind === "file" && entry.object) return entry.object.startsWith(devicePrefix);
			}
			return true;
		})();
	let projectedBase:
		| {
				readonly entries: ReadonlyMap<string, WorkspaceStructureEntry>;
				readonly complete: boolean;
		  }
		| undefined;
	const getProjectedBase = () => {
		if (projectedBase) return projectedBase;
		if (baselineSameDevice) return (projectedBase = { entries: baseline.entries, complete: baseline.complete });
		const projected = new Map<string, WorkspaceStructureEntry>();
		for (const [name, entry] of baseline.entries) {
			projected.set(
				name,
				entry.kind === "file" && entry.object
					? { ...entry, object: `${device}:${entry.object.split(":")[1]}` }
					: entry,
			);
		}
		const snap = workspaceStructureSnapshot(sandboxRoot, projected, baseline.complete, undefined, allowExternalLinks);
		return (projectedBase = { entries: snap.entries, complete: snap.complete });
	};
	return { baselineSameDevice, getProjectedBase };
}
async function refreshTouchedSiblingAliases(
	sandboxRoot: string,
	entries: LayeredMap<string, WorkspaceStructureEntry>,
	refresh: ReadonlySet<string>,
	touchedObjects: ReadonlySet<string>,
	onTouched?: (resource: string) => void,
): Promise<void> {
	if (touchedObjects.size === 0) return;
	// POSIX link()/unlink() updates st_nlink/st_ctime on all hardlink aliases sharing dev:ino even when diff only names one path.
	const siblingAliases: string[] = [];
	for (const [name, item] of entries) {
		if (!refresh.has(name) && item.kind === "file" && item.object && touchedObjects.has(item.object))
			siblingAliases.push(name);
	}
	if (siblingAliases.length === 0) return;
	await mapFilesystem(siblingAliases, async (resource) => {
		const captured = await captureFilesystemEntry(path.join(sandboxRoot, resource), "directory").catch((error) => {
			if (!isMissing(error)) throw error;
		});
		const entry = captured
			? captureWorkspaceStructureEntry(captured, resource ? [] : speculativeConfig().filesystem.excludes)
			: undefined;
		onTouched?.(resource);
		if (entry) entries.set(resource, entry);
		else entries.delete(resource);
	});
}
function assertLowerHardlinkPreserved(
	preserveHardlinks: boolean,
	resource: string,
	entry: WorkspaceStructureEntry | undefined,
): void {
	if (
		!preserveHardlinks &&
		resource &&
		entry?.kind === "file" &&
		entry.links > 1 &&
		entry.aliases?.length === entry.links
	)
		throw new Error(`lower_hardlink_mutation:${resource}`);
}
/** Changed upper objects select the merged paths to read; actual directory names
 * decide visibility without a second implementation of OverlayFS whiteouts. */
function createOverlayStructureCapture(
	sandboxRoot: string,
	{ baseline, device, upperRoot, preserveHardlinks = true }: NonNullable<SandboxWorkspaceObservation["overlay"]>,
	versions?: FilesystemVersionSource,
	allowExternalLinks = false,
) {
	const capture = new WorkspaceStructureCapture(
		upperRoot,
		{
			maxFiles: speculativeConfig().filesystem.maxTreeEntries,
			layered: true,
			visitEntry: (relative) => !isSnapshotExcluded(slash(relative)),
			observeStat: (relative, stat) => {
				if (!stat.isDirectory() && !stat.isFile() && !(stat.isCharacterDevice() && stat.rdev === 0n))
					throw new Error(`unsupported OverlayFS upper inode: ${relative}`);
			},
		},
		versions,
	);
	let previous:
		| {
				readonly upper: WorkspaceStructureSnapshot;
				readonly merged: WorkspaceStructureSnapshot;
				readonly listings: ReadonlyMap<string, ReadonlySet<string>>;
				readonly hasDeletions: boolean;
		  }
		| undefined;
	const { baselineSameDevice, getProjectedBase } = createProjectedStructureBase(
		sandboxRoot,
		baseline,
		device,
		allowExternalLinks,
	);
	const sameObserved = (
		left: FilesystemObservationEvidence | undefined,
		right: FilesystemObservationEvidence | undefined,
	) =>
		left === right ||
		(left !== undefined &&
			right !== undefined &&
			FILESYSTEM_OBSERVATION_FIELDS.every((field) => left[field] === right[field]));
	const hasAliasImpact = (entry: WorkspaceStructureEntry | undefined) =>
		entry?.kind === "file" && (entry.links > 1 || Boolean(entry.aliases?.length));
	return async (): Promise<WorkspaceStructureSnapshot> => {
		const retained = previous;
		const upper = await capture.capture();
		if (retained?.upper === upper) return retained.merged;
		if (!upper.complete) throw new Error("OverlayFS structure frontier is incomplete");
		if (baselineSameDevice && upper.entries.size === 1 && upper.entries.has("")) {
			const captured = await captureFilesystemEntry(sandboxRoot, "directory").catch((error) => {
				if (!isMissing(error)) throw error;
			});
			const rootEntry = captured
				? captureWorkspaceStructureEntry(captured, speculativeConfig().filesystem.excludes)
				: undefined;
			const baseRoot = baseline.entries.get("");
			if (
				rootEntry &&
				baseRoot &&
				sameStructureEntry(rootEntry, baseRoot, "change") &&
				sameStructureEntry(rootEntry, baseRoot, "semantic") &&
				sameObserved(
					rootEntry.kind === "directory" ? rootEntry.observed : undefined,
					baseRoot.kind === "directory" ? baseRoot.observed : undefined,
				)
			) {
				const listings = new Map<string, ReadonlySet<string>>([
					["", new Set(captured?.entries?.map((child) => child.name))],
				]);
				previous = { upper, merged: baseline, listings, hasDeletions: false };
				return baseline;
			}
		}
		const base = getProjectedBase();
		const entries = LayeredMap.fork(base.entries);
		const refresh = new Set<string>();
		const dirty = new Set<string>();
		const listings = new Map<string, ReadonlySet<string>>();
		for (const [resource, entry] of upper.entries) {
			assertLowerHardlinkPreserved(preserveHardlinks, resource, baseline.entries.get(resource));
			for (const name of workspaceAncestors(resource)) {
				refresh.add(name);
				if (retained?.upper.entries.get(resource) !== entry) dirty.add(name);
			}
		}
		let dirListingsChanged = Boolean(retained?.hasDeletions);
		let aliasesAffected = false;
		const touchedObjects = new Set<string>();
		const recordAliasImpact = (item: WorkspaceStructureEntry | undefined) => {
			if (hasAliasImpact(item)) {
				aliasesAffected = true;
				if (item?.kind === "file" && item.object) touchedObjects.add(item.object);
			}
		};
		await mapFilesystem([...refresh], async (resource) => {
			const prior = entries.get(resource);
			let entry: WorkspaceStructureEntry | undefined;
			let curListing: ReadonlySet<string> | undefined;
			if (retained && !dirty.has(resource)) {
				entry = retained.merged.entries.get(resource);
				curListing = retained.listings.get(resource);
				if (curListing) listings.set(resource, curListing);
			} else {
				const captured = await captureFilesystemEntry(path.join(sandboxRoot, resource), "directory").catch(
					(error) => {
						if (!isMissing(error)) throw error;
					},
				);
				entry = captured
					? captureWorkspaceStructureEntry(captured, resource ? [] : speculativeConfig().filesystem.excludes)
					: undefined;
				curListing = new Set(captured?.entries?.map((child) => child.name));
				listings.set(resource, curListing);
			}
			recordAliasImpact(prior);
			recordAliasImpact(entry);
			if (
				!dirListingsChanged &&
				(!entry ||
					(prior?.kind === "directory" &&
						(entry.kind !== "directory" ||
							(prior.entriesDigest !== entry.entriesDigest &&
								(() => {
									const prevListing = retained?.listings.get(resource);
									if (!prevListing || !curListing) return true;
									for (const prevName of prevListing) if (!curListing.has(prevName)) return true;
									return false;
								})()))))
			)
				dirListingsChanged = true;
			if (entry) entries.set(resource, entry);
			else entries.delete(resource);
		});
		let hasDeletions = false;
		if (dirListingsChanged) {
			for (const name of entries.keys())
				for (let current = name; current; current = path.dirname(current).replace(/^\.$/, "")) {
					const names = listings.get(path.dirname(current).replace(/^\.$/, ""));
					if (names && !names.has(path.basename(current))) {
						assertLowerHardlinkPreserved(preserveHardlinks, name, baseline.entries.get(name));
						recordAliasImpact(entries.get(name));
						entries.delete(name);
						hasDeletions = true;
						break;
					}
				}
		}
		await refreshTouchedSiblingAliases(sandboxRoot, entries, refresh, touchedObjects);
		const compacted = entries.compact();
		const complete = base.complete && compacted.size - 1 <= speculativeConfig().filesystem.maxTreeEntries;
		const merged = aliasesAffected
			? workspaceStructureSnapshot(sandboxRoot, compacted, complete, undefined, allowExternalLinks)
			: Object.freeze({ root: sandboxRoot, entries: compacted, complete });
		previous = { upper, merged, listings, hasDeletions };
		return merged;
	};
}
/** Capture only incremental ThinkFS-journaled changes on a mounted FUSE worktree without rescanning unmodified directories. */
function createThinkfsStructureCapture(
	sandboxRoot: string,
	{ baseline, device, preserveHardlinks = false }: NonNullable<SandboxWorkspaceObservation["overlay"]>,
	createDeltaTracker: () => ThinkfsDeltaTracker,
	versions?: FilesystemVersionSource,
	getBaselineIndex?: () => ThinkfsJournalBaselineIndex | undefined,
	allowExternalLinks = false,
) {
	const { baselineSameDevice, getProjectedBase } = createProjectedStructureBase(
		sandboxRoot,
		baseline,
		device,
		allowExternalLinks,
	);
	const tracker = createDeltaTracker();
	let epoch = 0;
	const firstTouchedEpoch = new Map<string, number>();
	let previous:
		| {
				readonly snapshot: WorkspaceStructureSnapshot;
				readonly listings: ReadonlyMap<string, ReadonlySet<string>>;
		  }
		| undefined;
	const capture = async (): Promise<WorkspaceStructureSnapshot> => {
		const batch = await tracker.poll(getBaselineIndex?.(), versions);
		const { delta } = batch;
		if (delta.kind === "unchanged") {
			if (previous) {
				batch.commit();
				return previous.snapshot;
			}
			tracker.reset();
			return capture();
		}
		const base = getProjectedBase();
		const isFull = delta.kind === "full";
		const rawPaths = isFull ? delta.changes.map((item) => item.path) : delta.paths;
		const filteredPaths = rawPaths.filter((item) => !item || !isSnapshotExcluded(slash(item)));
		if (!isFull && filteredPaths.length === 0 && !delta.hasDeletions && previous) {
			batch.commit();
			return previous.snapshot;
		}
		if (isFull && filteredPaths.length === 0) {
			const snapshot = baselineSameDevice
				? baseline
				: Object.freeze({ root: sandboxRoot, entries: base.entries, complete: base.complete });
			previous = { snapshot, listings: new Map() };
			batch.commit();
			return snapshot;
		}
		const entries = LayeredMap.fork(!isFull && previous ? previous.snapshot.entries : base.entries);
		const listings = LayeredMap.fork(!isFull && previous ? previous.listings : new Map<string, ReadonlySet<string>>());
		const refresh = new Set<string>();
		let aliasesAffected = false;
		const fullPrune = isFull;
		const removedDirs = new Set<string>();
		const touchedObjects = new Set<string>();
		const newlyTouched = new Set<string>();
		const recordAliasImpact = (item: WorkspaceStructureEntry | undefined) => {
			if (item?.kind === "file" && (item.links > 1 || Boolean(item.aliases?.length))) {
				aliasesAffected = true;
				if (item.object) touchedObjects.add(item.object);
			}
		};
		try {
			for (const item of filteredPaths) {
				const rel = item ? path.normalize(item) : "";
				assertLowerHardlinkPreserved(preserveHardlinks, rel, baseline.entries.get(rel));
				for (const name of workspaceAncestors(rel)) refresh.add(name);
			}
			await mapFilesystem([...refresh], async (resource) => {
				newlyTouched.add(resource);
				const prior = entries.get(resource);
				const prevListing = listings.get(resource);
				const captured = await captureFilesystemEntry(path.join(sandboxRoot, resource), "directory").catch((error) => {
					if (!isMissing(error)) throw error;
				});
				const entry = captured
					? captureWorkspaceStructureEntry(captured, resource ? [] : speculativeConfig().filesystem.excludes)
					: undefined;
				if (entry?.kind === "directory") {
					const curListing = new Set(captured?.entries?.map((child) => child.name));
					listings.set(resource, curListing);
					if (!fullPrune && prior?.kind === "directory" && prior.entriesDigest !== entry.entriesDigest) {
						if (prevListing) {
							for (const prevName of prevListing) {
								if (!curListing.has(prevName)) {
									const childPath = resource ? path.join(resource, prevName) : prevName;
									assertLowerHardlinkPreserved(preserveHardlinks, childPath, baseline.entries.get(childPath));
									newlyTouched.add(childPath);
									const childEntry = entries.get(childPath);
									if (childEntry?.kind === "directory") removedDirs.add(childPath);
									else if (childEntry) {
										recordAliasImpact(childEntry);
										entries.delete(childPath);
										listings.delete(childPath);
									}
								}
							}
						} else if (!isFull && delta.hasDeletions) {
							removedDirs.add(resource);
						}
					}
				} else {
					listings.delete(resource);
					if (prior?.kind === "directory") removedDirs.add(resource);
				}
				recordAliasImpact(prior);
				recordAliasImpact(entry);
				if (entry) entries.set(resource, entry);
				else entries.delete(resource);
			});
			if (fullPrune || removedDirs.size > 0) {
				const prefixes = [...removedDirs].map((dir) => (dir ? `${dir}${path.sep}` : ""));
				for (const name of entries.keys()) {
					if (!fullPrune && prefixes.length > 0 && !prefixes.some((p) => !p || name.startsWith(p))) continue;
					for (let current = name; current; current = path.dirname(current).replace(/^\.$/, "")) {
						const listing = listings.get(path.dirname(current).replace(/^\.$/, ""));
						if (listing && !listing.has(path.basename(current))) {
							assertLowerHardlinkPreserved(preserveHardlinks, name, baseline.entries.get(name));
							newlyTouched.add(name);
							recordAliasImpact(entries.get(name));
							entries.delete(name);
							listings.delete(name);
							break;
						}
					}
				}
			}
			await refreshTouchedSiblingAliases(sandboxRoot, entries, refresh, touchedObjects, (name) => newlyTouched.add(name));
			const compacted = entries.compact();
			const complete = base.complete && compacted.size - 1 <= speculativeConfig().filesystem.maxTreeEntries;
			const snapshot = aliasesAffected
				? workspaceStructureSnapshot(sandboxRoot, compacted, complete, undefined, allowExternalLinks)
				: Object.freeze({ root: sandboxRoot, entries: compacted, complete });
			const nextEpoch = ++epoch;
			for (const name of newlyTouched) {
				if (!firstTouchedEpoch.has(name)) firstTouchedEpoch.set(name, nextEpoch);
			}
			thinkfsSnapshotTouched.set(snapshot.entries, { firstTouchedEpoch, epoch: nextEpoch });
			previous = { snapshot, listings: listings.compact() };
			batch.commit();
			return snapshot;
		} catch (error) {
			tracker.reset();
			previous = undefined;
			throw error;
		}
	};
	return capture;
}
async function assertCommitTarget(
	change: SandboxWorkspaceChange,
	capture?: typeof captureFilesystemEntry,
	view?: FilesystemReadView,
): Promise<string | undefined> {
	const root = path.resolve(change.root);
	const target = path.resolve(change.target);
	const authorizedMount = change.authorizedMountRoot ? path.resolve(change.authorizedMountRoot) : undefined;
	const excludedDisallowed = authorizedMount
		? root !== authorizedMount || isSnapshotExcluded(slash(change.resource))
		: isSnapshotExcluded(slash(change.resource)) || isSnapshotExcluded(slash(target));
	if (
		!containsFilesystemPath(root, target) ||
		(target === root && !change.validationOnly) ||
		target !== path.resolve(root, change.resource) ||
		excludedDisallowed
	) {
		throw new Error(`sandbox commit path escapes workspace: ${change.resource}`);
	}
	if (
		change.kind === "directory" &&
		change.operation &&
		(!change.after || (change.operation === "mkdir" && change.before))
	) {
		throw new Error("Native directory creation requires an absent baseline and a sealed result");
	}
	if (isSandboxFileChange(change))
		for (const name of [
			...(change.aliases ?? []),
			...(change.afterAliases ?? []),
			...(change.object ? [change.object.path] : []),
		]) {
			if (!path.isAbsolute(name) || !containsFilesystemPath(root, name) || path.resolve(name) === root)
				throw new Error("file object name escapes workspace");
		}
	return assertNoSymlinkPath(root, change.kind === "symlink" ? path.dirname(target) : target, capture, view);
}
export async function readRegularState(
	target: string,
	maxBytes?: number,
	view?: FilesystemReadView,
	contents?: ContentChunkPool,
): Promise<RegularFileState | undefined> {
	try {
		const limit = Math.min(
			maxBytes ?? Infinity,
			contents?.limits.maxLogicalBytes ?? speculativeConfig().filesystem.maxTreeBytes,
		);
		const captured = await captureFileContent(target, limit, contents, {
			digest: false,
			view,
		});
		return {
			content: captured.content,
			mode: process.platform === "win32" ? 0 : Number(captured.stat.mode & 511n),
			identity: captured.stat,
		};
	} catch (error) {
		if (isMissing(error)) return undefined;
		throw error;
	}
}
export async function assertFileAliases(
	root: string,
	target: string,
	aliases: readonly string[],
	identity?: BigIntStats,
	view = FilesystemReadView.ambient(),
): Promise<void> {
	if (!identity || identity.nlink !== BigInt(aliases.length) || !aliases.includes(target))
		throw new Error("file alias set changed");
	for (const alias of aliases) {
		await assertNoSymlinkPath(root, alias, (target, read) => captureFilesystemEntry(target, read, view));
		if (!sameFilesystemIdentity(identity, await view.stat(alias)))
			throw new Error("file alias identity changed");
	}
}
/** Capture a directory without following links and reject concurrent namespace changes. */
export async function readSandboxDirectoryState(
	target: string,
	captureNames?: (names: readonly string[]) => void,
	view?: FilesystemReadView,
): Promise<SandboxDirectoryState | undefined> {
	try {
		const { info, entries } = await captureFilesystemEntry(target, "directory", view);
		if (!entries) throw new Error(`sandbox resource is not a real directory: ${target}`);
		captureNames?.(entries.map((entry) => entry.name));
		return {
			entriesDigest: directoryEntriesDigest(entries),
			mode: Number(info.mode & 511n),
			uid: Number(info.uid),
			gid: Number(info.gid),
		};
	} catch (error) {
		if (isMissing(error)) return undefined;
		throw error;
	}
}
export async function readSandboxSymlinkState(
	target: string,
	view?: FilesystemReadView,
): Promise<SandboxSymlinkState | undefined> {
	try {
		const { info, link: linkTarget } = await captureFilesystemEntry(target, undefined, view);
		if (!info.isSymbolicLink() || linkTarget === undefined)
			throw new Error(`sandbox resource is not a symlink: ${target}`);
		return {
			target: linkTarget,
			targetDigest: sha256Digest(linkTarget),
		};
	} catch (error) {
		if (isMissing(error)) return undefined;
		throw error;
	}
}
export function matchesSandboxBaseline(
	change: SandboxWorkspaceChange,
	state: RegularFileState | SandboxDirectoryState | SandboxSymlinkState | undefined,
): boolean {
	if (change.kind === "directory")
		return change.validationOnly ? !!state === !!change.before : sameSandboxState(state, change.before);
	if (change.kind === "symlink")
		return change.validationOnly ? !!state === !!change.before : sameSandboxState(state, change.before);
	return sameSandboxState(state, change.before && { content: change.before, mode: change.beforeMode ?? 0 });
}
export function sameSandboxState(
	left: RegularFileState | SandboxDirectoryState | SandboxSymlinkState | undefined,
	right: RegularFileState | SandboxDirectoryState | SandboxSymlinkState | undefined,
): boolean {
	if (!left || !right) return left === right;
	if ("target" in left || "target" in right)
		return (
			"target" in left &&
			"target" in right &&
			left.target === right.target &&
			left.targetDigest === right.targetDigest
		);
	if ("content" in left || "content" in right)
		return (
			"content" in left &&
			"content" in right &&
			sameContent(left.content, right.content) &&
			(right.mode === 0 || sameExecutableMode(left.mode, right.mode))
		);
	return (
		left.entriesDigest === right.entriesDigest &&
		left.mode === right.mode &&
		left.uid === right.uid &&
		left.gid === right.gid
	);
}
async function verifySandboxDirectoryAfter(
	change: SandboxDirectoryChange,
	view = FilesystemReadView.ambient(),
): Promise<readonly string[] | undefined> {
	// Native mkdir observes existence; subsequent new-entry reads/access need their own proof.
	let names: readonly string[] | undefined;
	if (change.operation === "copy_up") {
		const actual = await view.stat(change.target);
		if (
			!actual.isDirectory() ||
			Number(actual.mode & 0o777n) !== change.after?.mode ||
			Number(actual.uid) !== change.after.uid ||
			Number(actual.gid) !== change.after.gid
		)
			throw new Error(`private directory permissions changed while committing: ${change.resource}`);
		return;
	}
	const same = change.operation
		? (await view.stat(change.target)).isDirectory()
		: sameSandboxState(
				await readSandboxDirectoryState(
					change.target,
					(captured) => {
						names = captured;
					},
					view,
				),
				change.after,
			);
	if (!same) throw new Error(`directory changed while committing: ${change.resource}`);
	return names;
}
function assertExistingInputPolicy(change: SandboxWorkspaceChange): void {
	// Default ACLs and other inherited creation policy are not observable through this binding.
	if (!change.validationOnly && change.before === undefined)
		throw new Error("Created input permissions require authoritative execution");
}
function sandboxChangeBytes(change: SandboxWorkspaceChange | undefined): number {
	return !change || !isSandboxFileChange(change)
		? 0
		: contentMemory(change.before) + contentMemory(change.after);
}
const immutableSandboxChanges = new WeakSet<readonly SandboxWorkspaceChange[]>();
/** Take ownership once, before cleanup or commit locks can yield to a retained caller reference. */
function ownSandboxChanges(
	changes: readonly SandboxWorkspaceChange[],
	project = (name: string) => path.resolve(name),
): readonly SandboxWorkspaceChange[] {
	const result = new Map<string, SandboxWorkspaceChange>();
	for (const change of changes) {
		const key = filesystemPathKey(change.target);
		const previous = result.get(key);
		if (!previous) {
			result.set(key, change);
			continue;
		}
		if (
			filesystemPathKey(previous.root) !== filesystemPathKey(change.root) ||
			(previous.kind ?? "file") !== (change.kind ?? "file") ||
			previous.validationOnly !== change.validationOnly ||
			(previous.kind === "symlink" ? undefined : previous.operation) !==
				(change.kind === "symlink" ? undefined : change.operation) ||
			(isSandboxFileChange(previous) &&
				isSandboxFileChange(change) &&
				JSON.stringify(projectFileMutation(previous)) !== JSON.stringify(projectFileMutation(change)))
		) {
			throw new Error(`inconsistent sandbox baseline: ${change.resource}`);
		}
		const same =
			previous.kind === "directory" && change.kind === "directory"
				? sameSandboxState(previous.before, change.before)
				: previous.kind === "symlink" && change.kind === "symlink"
					? sameSandboxState(previous.before, change.before)
					: isSandboxFileChange(previous) &&
						isSandboxFileChange(change) &&
						sameContent(previous.before, change.before) &&
						(previous.beforeMode === undefined ||
							change.beforeMode === undefined ||
							sameExecutableMode(previous.beforeMode, change.beforeMode));
		if (!same) throw new Error(`inconsistent sandbox baseline: ${change.resource}`);
		const baseline =
			previous.kind === "directory" || previous.kind === "symlink"
				? { before: previous.before }
				: {
						before: previous.before,
						beforeMode: previous.beforeMode,
						beforeIdentity: previous.beforeIdentity,
					};
		result.set(key, {
			...change,
			...baseline,
			accessMode: (previous.accessMode ?? 0) | (change.accessMode ?? 0),
		} as SandboxWorkspaceChange);
	}
	let hasMutableBytes = false;
	const owned = Object.freeze(
		[...result.values()]
			.map((change): SandboxWorkspaceChange => {
				const target = {
					root: project(change.root),
					target: project(change.target),
				};
				if (change.kind === "directory") {
					return Object.freeze({
						...change,
						...target,
						before: change.before && Object.freeze({ ...change.before }),
						after: change.after && Object.freeze({ ...change.after }),
					});
				}
				if (change.kind === "symlink") {
					return Object.freeze({
						...change,
						...target,
						before: change.before && Object.freeze({ ...change.before }),
						after: change.after && Object.freeze({ ...change.after }),
					});
				}
				const mutation = projectFileMutation(change, project);
				if (mutation.object) Object.freeze(mutation.object);
				if (mutation.aliases) Object.freeze(mutation.aliases);
				if (mutation.afterAliases) Object.freeze(mutation.afterAliases);
				const before = ownContent(change.before);
				const after = ownContent(change.after);
				if (before instanceof Uint8Array || after instanceof Uint8Array) hasMutableBytes = true;
				return Object.freeze({
					...change,
					...target,
					...mutation,
					before,
					after,
				});
			})
			.sort((left, right) => filesystemPathKey(left.target).localeCompare(filesystemPathKey(right.target))),
	);
	if (!hasMutableBytes) immutableSandboxChanges.add(owned);
	return owned;
}
async function replaceSymlink(linkTarget: string, target: string): Promise<void> {
	const temporary = path.join(path.dirname(target), `${SANDBOX_STAGING_FILE_PREFIX}${randomUUID()}.lnk`);
	await symlink(linkTarget, temporary);
	try {
		await rename(temporary, target);
	} catch (error) {
		await unlink(temporary).catch(() => undefined);
		throw error;
	}
}
interface CommitRootBinding {
	readonly fd: number;
	readonly dev: bigint;
	readonly ino: bigint;
}
interface BoundRelativeEntry {
	readonly root: string;
	readonly relative: string;
	readonly target: string;
}
interface StagedFileEntry extends BoundRelativeEntry {
	readonly bound: boolean;
}
class RootStagingLedger {
	private readonly entries = new Set<StagedFileEntry>();
	private readonly byChange = new Map<SandboxFileChange, StagedFileEntry>();
	private readonly rootBindings: ReadonlyMap<string, CommitRootBinding>;
	private readonly checkRootBroken: () => boolean;
	constructor(
		rootBindings: ReadonlyMap<string, CommitRootBinding>,
		checkRootBroken: () => boolean,
	) {
		this.rootBindings = rootBindings;
		this.checkRootBroken = checkRootBroken;
	}
	get size(): number {
		return this.entries.size;
	}
	get(change: SandboxFileChange): StagedFileEntry | undefined {
		return this.byChange.get(change);
	}
	has(change: SandboxFileChange): boolean {
		return this.byChange.has(change);
	}
	register(root: string, target: string, bound: boolean, change?: SandboxFileChange): StagedFileEntry {
		const resolvedRoot = path.resolve(root);
		const entry: StagedFileEntry = {
			root: resolvedRoot,
			relative: relativeFilesystemPath(resolvedRoot, target) ?? "",
			target,
			bound,
		};
		this.entries.add(entry);
		if (change) this.byChange.set(change, entry);
		return entry;
	}
	markPublished(entry: StagedFileEntry, change?: SandboxFileChange): void {
		this.entries.delete(entry);
		if (change) this.byChange.delete(change);
	}
	async cleanupAll(label = "sandbox staging cleanup failed"): Promise<void> {
		if (!this.entries.size) return;
		await settleFilesystem([...this.entries], async (entry) => {
			await removeAtBoundRoot(entry.bound ? this.rootBindings : new Map(), entry, {
				isDir: false,
				requireRegular: true,
				allowMissing: true,
				checkRootBroken: this.checkRootBroken,
				fallbackRemove: () => rm(entry.target, { force: true }),
				label,
			});
			this.entries.delete(entry);
			for (const [key, value] of this.byChange) {
				if (value === entry) this.byChange.delete(key);
			}
		});
	}
}
interface RollbackRootGuard {
	readonly bindings: ReadonlyMap<string, CommitRootBinding>;
	readonly staging: RootStagingLedger;
	readonly assertBound: () => void;
	readonly checkBroken: () => boolean;
}
class RootBindingLostError extends Error {}
async function removeAtBoundRoot(
	bindings: ReadonlyMap<string, CommitRootBinding>,
	entry: BoundRelativeEntry,
	options: {
		readonly isDir: boolean;
		readonly requireRegular: boolean;
		readonly allowMissing: boolean;
		readonly checkRootBroken: () => boolean;
		readonly fallbackRemove: () => Promise<void>;
		readonly label: string;
	},
): Promise<"removed" | "missing"> {
	const binding = bindings.get(entry.root);
	const split = binding ? splitRelativePublishPath(entry.relative) : undefined;
	if (binding && split) {
		const res = nativePublishAtRoot(
			binding.fd,
			options.isDir ? 5 : 4,
			options.requireRegular ? 1 : 0,
			split.parent,
			split.base,
			"",
		);
		if (res && res.rc === 0) return "removed";
		if (res) {
			const code = getSystemErrorName(res.rc);
			if (code === "ENOENT" && options.allowMissing && !options.checkRootBroken()) return "missing";
			if (code === "ELOOP")
				throw new Error(`sandbox path contains symlink: ${slash(entry.relative)}`);
			if (code === "EXDEV")
				throw new Error(`sandbox commit path escapes workspace: ${entry.relative}`);
			throw Object.assign(new Error(`${options.label}: ${entry.target}: ${code}`), { code });
		}
	}
	if (options.checkRootBroken())
		throw new RootBindingLostError(`${options.label}: root binding changed before path removal`);
	try {
		await options.fallbackRemove();
	} catch (error) {
		if (options.allowMissing && isMissing(error)) {
			if (options.checkRootBroken())
				throw new RootBindingLostError(`${options.label}: root binding changed during removal`);
			return "missing";
		}
		throw error;
	}
	if (options.checkRootBroken())
		throw new RootBindingLostError(`${options.label}: root binding changed during removal`);
	return "removed";
}
async function restoreChanges(
	changes: readonly SandboxWorkspaceChange[],
	baselines: ReadonlyMap<SandboxWorkspaceChange, RegularFileState | SandboxDirectoryState | SandboxSymlinkState | undefined>,
	view: FilesystemReadView,
	contents?: ContentChunkPool,
	rootGuard?: RollbackRootGuard,
): Promise<void> {
	const checkRoot = () => rootGuard?.assertBound();
	const checkBroken = () => rootGuard?.checkBroken() ?? false;
	const removeChangeTarget = async (change: SandboxWorkspaceChange, isDir: boolean, requireRegular: boolean) => {
		checkRoot();
		await removeAtBoundRoot(
			rootGuard?.bindings ?? new Map(),
			{ root: path.resolve(change.root), relative: change.resource, target: change.target },
			{
				isDir,
				requireRegular,
				allowMissing: false,
				checkRootBroken: checkBroken,
				fallbackRemove: () => (isDir ? rmdir(change.target) : unlink(change.target)),
				label: `sandbox rollback ${isDir ? "rmdir" : "unlink"} failed`,
			},
		);
		checkRoot();
	};
	const errors: unknown[] = [];
	for (const change of [...changes].reverse()) {
		checkRoot();
		try {
			await assertCommitTarget(change, (target, read) => captureFilesystemEntry(target, read, view));
			checkRoot();
			const baseline = baselines.get(change);
			if (change.kind === "directory") {
				const directory = baseline as SandboxDirectoryState | undefined;
				if (!directory) {
					await removeChangeTarget(change, true, false);
				} else if (!change.after) {
					await createParentDirectories(change.root, change.target, view);
					checkRoot();
					await mkdir(change.target, { mode: directory.mode });
					if (process.platform !== "win32") await chmod(change.target, directory.mode);
					checkRoot();
				} else {
					const current = await readSandboxDirectoryState(change.target, undefined, view);
					checkRoot();
					if (!current || (process.platform !== "win32" && current.mode !== change.after.mode))
						throw new Error(`sandbox rollback target changed: ${change.resource}`);
					if (process.platform !== "win32") await chmod(change.target, directory.mode);
					checkRoot();
				}
				continue;
			}
			if (change.kind === "symlink") {
				const linkState = baseline as SandboxSymlinkState | undefined;
				if (!linkState) {
					const current = await readSandboxSymlinkState(change.target, view);
					checkRoot();
					if (!current || current.target !== change.after?.target)
						throw new Error(`sandbox rollback target changed: ${change.resource}`);
					await removeChangeTarget(change, false, false);
				} else {
					await createParentDirectories(change.root, change.target, view);
					checkRoot();
					if (!change.after) {
						await symlink(linkState.target, change.target);
					} else {
						const current = await readSandboxSymlinkState(change.target, view);
						checkRoot();
						if (!current || current.target !== change.after.target)
							throw new Error(`sandbox rollback target changed: ${change.resource}`);
						await replaceSymlink(linkState.target, change.target);
					}
					checkRoot();
				}
				continue;
			}
			const file = baseline as RegularFileState | undefined;
			if (!file) {
				const current = await readRegularState(change.target, undefined, view, contents);
				checkRoot();
				if (!current || !sameContent(current.content, change.after))
					throw new Error(`sandbox rollback target changed: ${change.resource}`);
				await removeChangeTarget(change, false, true);
			} else {
				const resolvedRoot = path.resolve(change.root);
				let rollbackStaged: StagedFileEntry | undefined;
				const { target: temporary } = await stageAtomicWrite(
					file.content,
					file.mode,
					change.root,
					undefined,
					(createdPath, bound) => {
						rollbackStaged = rootGuard?.staging.register(change.root, createdPath, bound);
					},
					{
						rootBinding: rootGuard?.bindings.get(resolvedRoot),
						root: resolvedRoot,
						checkRootBroken: checkBroken,
					},
				);
				checkRoot();
				await createParentDirectories(change.root, change.target, view);
				checkRoot();
				if (change.after === undefined) {
					await publishNewFile(temporary, change.target, () => {});
				} else {
					// Under the commit-lock boundary, verify immediately before sync rename without adding success-path cost.
					const current = await readRegularState(change.target, undefined, view, contents);
					checkRoot();
					if (!current || !sameContent(current.content, change.after))
						throw new Error(`sandbox rollback target changed: ${change.resource}`);
					await replaceFile(temporary, change.target, file.mode);
				}
				if (rollbackStaged) rootGuard?.staging.markPublished(rollbackStaged);
				checkRoot();
			}
		} catch (error) {
			if (error instanceof RootBindingLostError || checkBroken()) throw error;
			errors.push(error);
		}
	}
	for (const change of changes) {
		checkRoot();
		try {
			const baseline = baselines.get(change);
			const current =
				change.kind === "directory"
					? await readSandboxDirectoryState(change.target, undefined, view)
					: change.kind === "symlink"
						? await readSandboxSymlinkState(change.target, view)
						: await readRegularState(change.target, undefined, view, contents);
			checkRoot();
			if (!sameSandboxState(current, baseline))
				throw new Error(`sandbox rollback did not restore: ${change.resource}`);
		} catch (error) {
			if (error instanceof RootBindingLostError || checkBroken()) throw error;
			errors.push(error);
		}
	}
	if (errors.length > 0) throw new AggregateError(errors, "failed to restore sandbox commit changes");
}
function resolveCommitMode(
	current: RegularFileState | undefined,
	change: SandboxFileChange,
): number | undefined {
	if (process.platform === "win32") return undefined;
	if (change.afterMode === undefined) return current?.mode ?? 0o644;
	if (!current || change.beforeMode === undefined) return change.afterMode;
	if (sameExecutableMode(change.beforeMode, change.afterMode)) return current.mode;
	return isExecutableMode(change.afterMode)
		? current.mode | (change.afterMode & 0o111)
		: current.mode & ~0o111;
}
function sameExecutableMode(left: number, right: number): boolean {
	return isExecutableMode(left) === isExecutableMode(right);
}
function isExecutableMode(mode: number): boolean {
	return (mode & 0o111) !== 0;
}
const nativeBarrierRequest = Buffer.allocUnsafe(16);
const nativeFdTimeRequest = Buffer.allocUnsafe(24);
const nativeRenameBuffer = Buffer.allocUnsafe(8192);
function parseModifiedTimeNs(modified: bigint | string | undefined): { readonly sec: bigint; readonly nsec: bigint } | undefined {
	if (typeof modified === "bigint") {
		if (modified < 0n) return undefined;
		return { sec: modified / 1_000_000_000n, nsec: modified % 1_000_000_000n };
	}
	if (modified && /^\d+$/.test(modified)) {
		const ns = BigInt(modified);
		return { sec: ns / 1_000_000_000n, nsec: ns % 1_000_000_000n };
	}
	return undefined;
}
function nativeSetFdModifiedTime(
	fd: number,
	modified: bigint | string | undefined,
	target: string,
): boolean {
	const parsed = parseModifiedTimeNs(modified);
	if (!parsed) return true;
	if (!nativeFilesystem) return false;
	nativeFdTimeRequest.writeInt32LE(fd, 0);
	nativeFdTimeRequest.writeUInt32LE(0, 4);
	nativeFdTimeRequest.writeBigInt64LE(parsed.sec, 8);
	nativeFdTimeRequest.writeBigInt64LE(parsed.nsec, 16);
	const rc = nativeFilesystem(-24, nativeFdTimeRequest);
	if (rc === 0) return true;
	if (rc === undefined) return false;
	if (rc < 0) {
		const code = getSystemErrorName(rc);
		if (code === "ENOSYS" || code === "EBADF") return false;
	}
	throw new Error(`could not restore modification time: ${target}`);
}
let nativeRootPublishSupportedCache: boolean | undefined;
function supportsNativeRootPublish(): boolean {
	if (nativeRootPublishSupportedCache !== undefined) return nativeRootPublishSupportedCache;
	if (process.platform !== "linux" || !nativeFilesystem) return (nativeRootPublishSupportedCache = false);
	const probePublish = Buffer.alloc(29);
	probePublish.writeInt32LE(-1, 0);
	probePublish.writeUInt32LE(2, 4);
	probePublish.writeUInt32LE(0o700, 8);
	probePublish.writeUInt32LE(0, 12);
	probePublish.writeUInt32LE(1, 16);
	probePublish.writeUInt32LE(0, 20);
	probePublish[25] = 0x61; // "a\0"
	const probeStaging = Buffer.alloc(20);
	probeStaging.writeInt32LE(-1, 0);
	probeStaging.writeUInt32LE(0o600, 4);
	probeStaging.writeUInt32LE(1, 8);
	probeStaging.writeUInt32LE(1, 12);
	probeStaging[16] = 0x61;
	probeStaging[18] = 0x62;
	const probeFutimens = Buffer.alloc(24);
	probeFutimens.writeInt32LE(-1, 0);
	return (nativeRootPublishSupportedCache =
		nativeFilesystem(-22, probePublish) === -9 &&
		probePublish.readUInt32LE(0) === 0 &&
		nativeFilesystem(-23, probeStaging, () => 1) === -9 &&
		nativeFilesystem(-24, probeFutimens) === -9);
}
function nativeWithStagingFdAtRoot<T>(
	rootFd: number,
	mode: number,
	relParent: string,
	base: string,
	target: string,
	run: (fd: number) => T,
): T {
	if (!nativeFilesystem) throw new Error(`sandbox root-bound staging unavailable: ${target}`);
	const relBytes = Buffer.byteLength(relParent);
	const baseBytes = Buffer.byteLength(base);
	const total = 16 + relBytes + 1 + baseBytes + 1;
	const record =
		total <= nativeRenameBuffer.length ? nativeRenameBuffer.subarray(0, total) : Buffer.allocUnsafe(total);
	record.writeInt32LE(rootFd, 0);
	record.writeUInt32LE(mode >>> 0, 4);
	record.writeUInt32LE(relBytes, 8);
	record.writeUInt32LE(baseBytes, 12);
	let offset = 16;
	if (relBytes > 0) record.write(relParent, offset, relBytes, "utf8");
	record[offset + relBytes] = 0;
	offset += relBytes + 1;
	record.write(base, offset, baseBytes, "utf8");
	record[offset + baseBytes] = 0;
	let called = false;
	let value!: T;
	const rc = nativeFilesystem(-23, record, (fd) => {
		called = true;
		value = run(fd);
		return 1;
	});
	if (called) {
		if (rc === 1) return value;
		const detail = typeof rc === "number" && rc < 0 ? getSystemErrorName(rc) : String(rc);
		throw Object.assign(
			new Error(`sandbox staging close failed: ${target}: ${detail}`),
			typeof rc === "number" && rc < 0 ? { code: detail } : undefined,
		);
	}
	if (rc !== undefined && rc < 0) {
		const code = getSystemErrorName(rc);
		if (code === "ELOOP") throw new Error(`sandbox path contains symlink: ${target}`);
		if (code === "EXDEV") throw new Error(`sandbox commit path escapes workspace: ${target}`);
		throw Object.assign(new Error(`sandbox staging open failed: ${target}: ${code}`), { code });
	}
	throw new Error(`sandbox staging open failed: ${target}`);
}
function fdMountId(fd: number): bigint | undefined {
	if (!nativeFilesystem) return undefined;
	nativeBarrierRequest.writeInt32LE(fd, 0);
	nativeBarrierRequest.writeUInt32LE(2, 4);
	return nativeFilesystem(-20, nativeBarrierRequest) === 1 ? nativeBarrierRequest.readBigUInt64LE(8) : undefined;
}
function splitRelativePublishPath(resource: string): { readonly parent: string; readonly base: string } | undefined {
	const rel = path.posix.normalize(slash(resource));
	if (!rel || rel === "." || rel === ".." || rel.startsWith("/") || rel.split("/").includes("..")) return undefined;
	const sep = rel.lastIndexOf("/");
	const base = sep >= 0 ? rel.slice(sep + 1) : rel;
	if (!base || base === "." || base === "..") return undefined;
	return { parent: sep >= 0 ? rel.slice(0, sep) : "", base };
}
function nativePublishAtRoot(
	rootFd: number,
	op: 0 | 1 | 2 | 3 | 4 | 5 | 6,
	mode: number,
	relParent: string,
	base: string,
	src: string,
): { readonly rc: number; readonly created: boolean; readonly parentResolved: boolean } | undefined {
	if (!nativeFilesystem) return undefined;
	const relBytes = Buffer.byteLength(relParent);
	const baseBytes = Buffer.byteLength(base);
	const srcBytes = Buffer.byteLength(src);
	const total = 24 + relBytes + 1 + baseBytes + 1 + srcBytes + 1;
	const record =
		total <= nativeRenameBuffer.length ? nativeRenameBuffer.subarray(0, total) : Buffer.allocUnsafe(total);
	record.writeInt32LE(rootFd, 0);
	record.writeUInt32LE(op, 4);
	record.writeUInt32LE(mode >>> 0, 8);
	record.writeUInt32LE(relBytes, 12);
	record.writeUInt32LE(baseBytes, 16);
	record.writeUInt32LE(srcBytes, 20);
	let offset = 24;
	if (relBytes > 0) record.write(relParent, offset, relBytes, "utf8");
	record[offset + relBytes] = 0;
	offset += relBytes + 1;
	record.write(base, offset, baseBytes, "utf8");
	record[offset + baseBytes] = 0;
	offset += baseBytes + 1;
	if (srcBytes > 0) record.write(src, offset, srcBytes, "utf8");
	record[offset + srcBytes] = 0;
	const rc = nativeFilesystem(-22, record);
	if (rc === undefined) return undefined;
	const flags = record.readUInt32LE(0);
	return { rc, created: (flags & 1) !== 0, parentResolved: (flags & 2) !== 0 };
}
function nativeRenameNoReplace(source: string, target: string): number | undefined {
	if (!nativeFilesystem) return undefined;
	const srcBytes = Buffer.byteLength(source);
	const dstBytes = Buffer.byteLength(target);
	const total = 6 + srcBytes + dstBytes;
	const record =
		total <= nativeRenameBuffer.length ? nativeRenameBuffer.subarray(0, total) : Buffer.allocUnsafe(total);
	record.writeUInt32LE(srcBytes, 0);
	record.write(source, 4, srcBytes, "utf8");
	record[4 + srcBytes] = 0;
	record.write(target, 5 + srcBytes, dstBytes, "utf8");
	record[5 + srcBytes + dstBytes] = 0;
	return nativeFilesystem(-21, record);
}
async function publishNewFile(temporary: string, target: string, onPublished: () => void): Promise<void> {
	if (process.platform === "linux" && nativeFilesystem) {
		const rc = nativeRenameNoReplace(temporary, target);
		if (rc === 0) {
			onPublished();
			return;
		}
		if (rc !== undefined && rc < 0) {
			const code = getSystemErrorName(rc);
			if (code !== "EBADF" && code !== "ENOSYS" && code !== "EINVAL") {
				throw Object.assign(new Error(`sandbox commit target could not be created: ${target}: ${code}`), { code });
			}
		}
	}
	await link(temporary, target);
	onPublished();
	await unlink(temporary);
}
function canWriteContentDirectSync(content: ContentVersion, scratchBytes: number): boolean {
	if (content.byteLength === 0 || content instanceof Uint8Array) return true;
	return content.pool.canWriteDirectSync(content.manifest, scratchBytes);
}
function writeBufferAllSync(fd: number, data: Uint8Array): void {
	for (let written = 0; written < data.length; ) {
		const count = writeSync(fd, data, written, data.length - written);
		if (!count) throw new Error("content write made no progress");
		written += count;
	}
}
function writeExclusiveDirectSync(
	target: string,
	mode: number | undefined,
	content: ContentVersion,
	scratch: Buffer,
	options?: {
		readonly onCreated?: (bound: boolean) => void;
		readonly chmod?: boolean;
		readonly syncBarriers?: ReadonlyMap<bigint, number>;
		readonly modified?: bigint | string;
		readonly rootBinding?: CommitRootBinding;
		readonly root?: string;
		readonly checkRootBroken?: () => boolean;
	},
): boolean {
	const writeToFd = (fd: number, bound: boolean): boolean => {
		options?.onCreated?.(bound);
		if (content.byteLength > 0) {
			if (content instanceof Uint8Array) {
				writeBufferAllSync(fd, content);
			} else {
				content.pool.writeDirectSync(content.manifest, (chunk) => writeBufferAllSync(fd, chunk), scratch);
			}
		}
		if (options?.chmod && mode !== undefined) fchmodSync(fd, mode);
		const mtimeApplied = nativeSetFdModifiedTime(fd, options?.modified, target);
		if (options?.syncBarriers) {
			const mntId = options.syncBarriers.size > 0 ? fdMountId(fd) : undefined;
			if (mntId === undefined || !options.syncBarriers.has(mntId)) fsyncSync(fd);
		}
		return mtimeApplied;
	};
	if (options?.rootBinding && options.root) {
		const rel = relativeFilesystemPath(options.root, target);
		const split = rel ? splitRelativePublishPath(rel) : undefined;
		if (!split) throw new Error(`sandbox commit path escapes workspace: ${target}`);
		return nativeWithStagingFdAtRoot(
			options.rootBinding.fd,
			mode ?? 0o600,
			split.parent,
			split.base,
			target,
			(fd) => writeToFd(fd, true),
		);
	}
	if (options?.checkRootBroken?.())
		throw new RootBindingLostError(`sandbox staging root binding changed: ${target}`);
	const fd = openSync(target, fsConstants.O_WRONLY | fsConstants.O_CREAT | fsConstants.O_EXCL, mode ?? 0o600);
	let closed = false;
	try {
		const mtimeApplied = writeToFd(fd, false);
		closed = true;
		closeSync(fd);
		return mtimeApplied;
	} catch (error) {
		if (!closed) {
			try {
				closeSync(fd);
			} catch {}
		}
		throw error;
	}
}
async function stageAtomicWrite(
	content: ContentVersion,
	mode: number | undefined,
	stagingDirectory: string,
	syncBarriers: ReadonlyMap<bigint, number> | undefined,
	onCreated: (temporary: string, bound: boolean) => void,
	options?: {
		readonly modified?: bigint | string;
		readonly rootBinding?: CommitRootBinding;
		readonly root?: string;
		readonly checkRootBroken?: () => boolean;
	},
): Promise<{ readonly target: string; readonly mtimeApplied: boolean }> {
	const temporary = path.join(stagingDirectory, `${SANDBOX_STAGING_FILE_PREFIX}${randomUUID()}.tmp`);
	const fileMode = process.platform === "win32" ? undefined : mode;
	let handle: FileHandle | undefined;
	try {
		if (options?.rootBinding && options.root && process.platform === "linux") {
			const rel = relativeFilesystemPath(options.root, temporary);
			const split = rel ? splitRelativePublishPath(rel) : undefined;
			if (!split) throw new Error(`sandbox commit path escapes workspace: ${temporary}`);
			const adopted = nativeWithStagingFdAtRoot(
				options.rootBinding.fd,
				0o600,
				split.parent,
				split.base,
				temporary,
				(fd) => {
					onCreated(temporary, true);
					return adoptFilesystemDescriptor(fd, fsConstants.O_WRONLY);
				},
			);
			try {
				handle = await open(`/proc/self/fd/${adopted}`, fsConstants.O_WRONLY);
			} finally {
				closeSync(adopted);
			}
		} else {
			if (options?.checkRootBroken?.())
				throw new RootBindingLostError(`sandbox staging root binding changed: ${temporary}`);
			handle = await open(temporary, "wx", fileMode ?? 0o600);
			onCreated(temporary, false);
		}
		await writeContent(handle, content);
		if (fileMode !== undefined) await handle.chmod(fileMode);
		const mtimeApplied = nativeSetFdModifiedTime(handle.fd, options?.modified, temporary);
		const mntId = syncBarriers?.size ? fdMountId(handle.fd) : undefined;
		if (mntId === undefined || !syncBarriers?.has(mntId)) await handle.sync();
		const closing = handle;
		handle = undefined;
		await closing.close();
		return { target: temporary, mtimeApplied };
	} catch (error) {
		if (handle) await handle.close().catch(() => undefined);
		throw error;
	}
}
export async function createParentDirectories(
	sourceRoot: string,
	target: string,
	view: FilesystemReadView,
	created?: string[],
	startAt?: string,
): Promise<void> {
	const root = path.resolve(sourceRoot);
	const parent = path.dirname(path.resolve(target));
	const relative = relativeFilesystemPath(root, parent);
	if (relative === undefined) throw new Error(`sandbox commit path escapes workspace: ${target}`);
	const start = startAt !== undefined ? path.resolve(startAt) : undefined;
	if (start !== undefined && !containsFilesystemPath(root, start))
		throw new Error(`sandbox commit path escapes workspace: ${startAt}`);
	let current = root;
	let creating = start === undefined;
	for (const segment of relative.split(path.sep).filter(Boolean)) {
		current = path.join(current, segment);
		if (!creating) {
			if (current !== start) continue;
			creating = true;
		}
		try {
			await mkdir(current);
			created?.push(current);
		} catch (error) {
			if (!hasErrorCode(error, "EEXIST")) throw error;
			const info = await view.stat(current);
			if (info.isSymbolicLink() || !info.isDirectory()) {
				throw new Error(`sandbox commit parent is not a real directory: ${current}`, { cause: error });
			}
		}
	}
}
/** Give files back the modification times their producers left, which later readers may have observed. Node sets only
 * microseconds, so Linux uses the shared native binding or coreutils; elsewhere a file keeps its commit's time. */
const nativeRestoreTimeBuffer = Buffer.allocUnsafe(8192);
export async function restoreModifiedTimes(
	files: readonly (readonly [target: string, modified: bigint | string | undefined])[],
): Promise<void> {
	const pairs: string[] = [];
	for (const [target, modified] of files) {
		const parsed = parseModifiedTimeNs(modified);
		if (!parsed) continue;
		const { sec, nsec } = parsed;
		if (nativeFilesystem) {
			const pathBytes = Buffer.byteLength(target);
			const total = 17 + pathBytes;
			const record =
				total <= nativeRestoreTimeBuffer.length
					? nativeRestoreTimeBuffer.subarray(0, total)
					: Buffer.allocUnsafe(total);
			record.writeBigInt64LE(sec, 0);
			record.writeBigInt64LE(nsec, 8);
			record.write(target, 16, pathBytes, "utf8");
			record[16 + pathBytes] = 0;
			if (nativeFilesystem(-3, record) !== 0) throw new Error(`could not restore modification time: ${target}`);
		} else {
			pairs.push(`@${sec}.${String(nsec).padStart(9, "0")}`, target);
		}
	}
	for (
		let start = 0;
		process.platform === "linux" && start < pairs.length;
		start += speculativeConfig().filesystem.timestampRestoreBatch
	)
		await execHostFile("sh", [
			"-c",
			'while [ $# -gt 0 ]; do touch -chm -d "$1" -- "$2" || exit; shift 2; done',
			"sh",
			...pairs.slice(start, start + speculativeConfig().filesystem.timestampRestoreBatch),
		]);
}
async function replaceFile(temporary: string, target: string, mode?: number): Promise<void> {
	if (process.platform === "linux") {
		renameSync(temporary, target);
		if (mode !== undefined) chmodSync(target, mode);
		return;
	}
	await rename(temporary, target);
	if (mode !== undefined && process.platform !== "win32") await chmod(target, mode);
}
let cachedCodingAgent: Promise<typeof import("@earendil-works/pi-coding-agent")> | undefined;
/** Root and every proven file name share the native queue; resolved keys give all transactions one strict order. */
async function withCommitLocks<T>(
	changes: readonly SandboxWorkspaceChange[],
	run: () => Promise<T>,
	view: FilesystemReadView,
): Promise<T> {
	if (!changes.length) return run();
	const symlinkTargets = new Set(
		changes.filter((change) => change.kind === "symlink").map((change) => path.resolve(change.target)),
	);
	const names = [
		...new Set(
			changes
				.flatMap((change) => [
					change.root,
					change.target,
					...(isSandboxFileChange(change)
						? [...(change.aliases ?? []), ...(change.object ? [change.object.path] : [])]
						: []),
				])
				.map((name) => path.resolve(name)),
		),
	];
	const resolveQueueKey = (target: string): string | Promise<string> => {
		const fast = view.realpathOrSelfSync(target);
		if (fast !== undefined) return fast;
		return view.realpath(target).catch((error) => {
			if (isMissing(error) || hasErrorCode(error, "ENOTDIR")) return target;
			throw error;
		});
	};
	const resolve = async (): Promise<{ readonly leaf: string; readonly queue: string }[]> => {
		if (view.isNativeFastStat) {
			const out = new Array<{ readonly leaf: string; readonly queue: string }>(names.length);
			const resolveSlice = createEventLoopSlice();
			for (let index = 0; index < names.length; index++) {
				const yieldResolve = resolveSlice();
				if (yieldResolve) await yieldResolve;
				const name = names[index]!;
				if (symlinkTargets.has(name)) {
					const parentDir = path.dirname(name);
					const fastDir = view.realpathOrSelfSync(parentDir);
					const leaf =
						fastDir !== undefined
							? fastDir === parentDir
								? name
								: path.join(fastDir, path.basename(name))
							: await view.realpath(parentDir).then(
									(dir) => path.join(dir, path.basename(name)),
									(error) => {
										if (isMissing(error) || hasErrorCode(error, "ENOTDIR")) return name;
										throw error;
									},
								);
					const queue = resolveQueueKey(leaf);
					out[index] = { leaf, queue: typeof queue === "string" ? queue : await queue };
					continue;
				}
				const resolved = resolveQueueKey(name);
				const queue = typeof resolved === "string" ? resolved : await resolved;
				out[index] = { leaf: queue, queue };
			}
			return out;
		}
		return mapFilesystem(names, async (name) => {
			if (symlinkTargets.has(name)) {
				const leaf = await view.realpath(path.dirname(name)).then(
					(dir) => path.join(dir, path.basename(name)),
					(error) => {
						if (isMissing(error) || hasErrorCode(error, "ENOTDIR")) return name;
						throw error;
					},
				);
				return { leaf, queue: await resolveQueueKey(leaf) };
			}
			const resolved = await resolveQueueKey(name);
			return { leaf: resolved, queue: resolved };
		});
	};
	const initial = await resolve();
	const sortedKeys = [...new Set(initial.map((pair) => pair.queue))].sort();
	const verifyUnchanged = async () => {
		const current = await resolve();
		if (
			current.some(
				(pair, index) => pair.leaf !== initial[index]!.leaf || pair.queue !== initial[index]!.queue,
			)
		)
			throw new Error("commit file names changed while waiting");
	};
	const { withFileMutationQueue } = await (cachedCodingAgent ??= import("@earendil-works/pi-coding-agent"));
	const apply = async () => {
		await verifyUnchanged();
		return run();
	};
	return await sortedKeys.reduceRight<() => Promise<T>>(
		(next, key, index) => () => {
			if (index > 0) {
				const resolved = resolveQueueKey(key);
				if (typeof resolved === "string") {
					if (resolved !== key) return Promise.reject(new Error("commit file names changed while waiting"));
					return withFileMutationQueue(key, next);
				}
				return resolved.then((actual) => {
					if (actual !== key) throw new Error("commit file names changed while waiting");
					return withFileMutationQueue(key, next);
				});
			}
			return withFileMutationQueue(key, next);
		},
		apply,
	)();
}
/** Materialize the same immutable content records used by reads and transaction deltas. */
async function materializeWorkspaceTree(
	tree: WorkspaceContentSnapshot,
	root: string,
	signal?: AbortSignal,
): Promise<void> {
	signal?.throwIfAborted();
	await mkdir(root);
	const absRoot = path.resolve(root);
	const rootPrefix = absRoot.endsWith(path.sep) ? absRoot : absRoot + path.sep;
	const directories = new Map<number, string[]>();
	const objects = new Map<string, string>();
	const primaryFiles: { target: string; mode: number; content: FileContentVersion["content"] }[] = [];
	const linkedFiles: { source: string; target: string }[] = [];
	const symlinks: { relative: string; linkTarget: string; target: string }[] = [];
	for (const [relative, entry] of tree.snapshot.entries) {
		if (!relative) continue;
		const target =
			!path.isAbsolute(relative) && !relative.includes("..")
				? path.join(absRoot, relative)
				: path.resolve(absRoot, relative);
		if (!target.startsWith(rootPrefix) || (relative.includes("..") && !containsFilesystemPath(absRoot, target)))
			throw new Error("snapshot entry escapes workspace");
		if (entry.kind === "directory") {
			let depth = 1;
			for (let i = 0; i < relative.length; i++) {
				const ch = relative.charCodeAt(i);
				if (ch === 47 || ch === 92) depth++;
			}
			const group = directories.get(depth);
			if (group) group.push(target);
			else directories.set(depth, [target]);
		} else if (entry.kind === "file") {
			const captured = tree.files.get(relative);
			if (!captured) throw new Error(`snapshot file unavailable: ${relative}`);
			if (entry.links > 1 && entry.aliases?.length !== entry.links)
				throw new Error("workspace hardlink namespace is not closed");
			const existing = entry.object && objects.get(entry.object);
			if (existing) linkedFiles.push({ source: existing, target });
			else {
				primaryFiles.push({ target, mode: entry.mode, content: captured.content });
				if (entry.object) objects.set(entry.object, target);
			}
		} else if (entry.kind === "symlink") {
			const resolved = path.resolve(path.dirname(path.join(tree.snapshot.root, relative)), entry.target);
			if (path.isAbsolute(entry.target) || !containsFilesystemPath(tree.snapshot.root, resolved))
				throw new Error("snapshot symlink escapes workspace");
			symlinks.push({ relative, linkTarget: entry.target, target });
		} else throw new Error(`unsupported snapshot entry: ${relative}`);
	}
	for (const [, level] of [...directories].sort(([a], [b]) => a - b)) {
		signal?.throwIfAborted();
		if (process.platform === "linux") {
			const mkdirSlice = createEventLoopSlice(signal);
			for (const target of level) {
				const yieldPromise = mkdirSlice();
				if (yieldPromise) await yieldPromise;
				mkdirSync(target, { recursive: true });
			}
		} else {
			await mapFilesystem(level, (target) => mkdir(target, { recursive: true }), signal);
		}
	}
	signal?.throwIfAborted();
	const asyncPrimaryFiles: typeof primaryFiles = [];
	if (process.platform === "linux") {
		const fsCfg = speculativeConfig().filesystem;
		const matScratch = Buffer.allocUnsafe(Math.max(1, fsCfg.chunkBytes));
		const fileSlice = createEventLoopSlice(signal);
		for (const item of primaryFiles) {
			const yieldPromise = fileSlice();
			if (yieldPromise) await yieldPromise;
			const { target, mode, content } = item;
			if (canWriteContentDirectSync(content, matScratch.length)) {
				writeExclusiveDirectSync(target, mode, content, matScratch);
				continue;
			}
			asyncPrimaryFiles.push(item);
		}
	} else {
		asyncPrimaryFiles.push(...primaryFiles);
	}
	if (asyncPrimaryFiles.length) {
		await mapFilesystem(
			asyncPrimaryFiles,
			async ({ target, mode, content }) => {
				signal?.throwIfAborted();
				await using handle = await open(target, "wx", mode);
				await writeContent(handle, content);
			},
			signal,
		);
	}
	signal?.throwIfAborted();
	await mapFilesystem(linkedFiles, ({ source, target }) => link(source, target), signal);
	signal?.throwIfAborted();
	await mapFilesystem(
		symlinks,
		async ({ relative, linkTarget, target }) => {
			const resolved = path.resolve(path.dirname(path.join(tree.snapshot.root, relative)), linkTarget);
			const destination = await realpath(path.join(tree.snapshot.root, relative)).catch((error) => {
				if (isMissing(error)) return resolved;
				throw error;
			});
			if (!containsFilesystemPath(tree.snapshot.root, destination))
				throw new Error("snapshot symlink escapes workspace");
			await symlink(linkTarget, target);
		},
		signal,
	);
}

import { lstatSync, realpathSync, type BigIntStats } from "node:fs";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { speculativeConfig } from "./config-schema.ts";
import type { ExecutionOperationAdoption, ExecutionScope } from "./execution-world.ts";
import { EffectCommitFailure, effectCommitFailure, snapshotExecutionScope } from "./execution-world.ts";
import type { CapturedBindingNode as ValidatedBindingNode, CapturedPathProof as ValidatedPathProof } from "./linux-held-exec.ts";
import type { FilesystemObservationEvidence, FilesystemObservationField } from "./filesystem-evidence.ts";
import {
	cachedCapture,
	cachedDirectoryEntries,
	captureFileDigest,
	captureFilesystemEntry,
	FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS,
	filesystemMetadataDigest,
	filesystemObservationDigest,
	FilesystemReadView,
	mapFilesystem,
	sameFilesystemIdentity,
	sharedWalk,
	withFilesystemReadView,
} from "./filesystem-evidence.ts";
import type { Sha256Digest } from "./primitives.ts";
import {
	errorMessage,
	releaseOnce,
	immutableSnapshot,
	isImmutableSnapshot,
	isSha256Digest,
	isMissing as missing,
	sha256Digest,
	stableEqual,
} from "./primitives.ts";
import type {
	DependencyContinuityStrength,
	DependencyRole,
	DynamicDependency,
	DynamicDependencyCertificate,
	ProcessCertificateInput,
	ProcessProducerProof,
	ProcessProvenanceCertificate,
	ProvenanceTaint,
} from "./provenance-certificate.ts";
import {
	certificateReplayable,
	dependencyContinuityStrength,
	isNormalizedCertificate,
	isNormalizedDependencyCertificate,
	processStrongKey,
	referencedArtifacts,
	sealProcessCertificate,
} from "./provenance-certificate.ts";
import type { ArtifactSource, VerifiedArtifactClosure } from "./reuse-store.ts";
import { ArtifactReadView, ProvenanceCertificateStore } from "./reuse-store.ts";
import { LeaseScope, RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import { TimelineInterval } from "./task-timing.ts";
import { directoryEntriesDigest } from "./workspace-sandbox.ts";
export interface ProvenanceValidationContext {
	readonly signal?: AbortSignal;
	/** Map a stable logical path from the certificate into the current physical execution world. */
	readonly resolvePath?: (logicalPath: string, expected?: DynamicDependency) => string | undefined;
	readonly maxFileBytes?: number;
	/** Borrow only a view owned by the current execution world; other paths use this validation's source view. */
	readonly readView?: FilesystemReadView | ((physicalPath: string) => FilesystemReadView | undefined);
	/** Stop on the first stale dependency when the caller only needs validity, not full current evidence. */
	readonly failFast?: boolean;
	/** Project sandbox stat evidence to match what the execution domain metadata image presents inside the sandbox. */
	readonly projectMetadata?: (physicalPath: string, stat: BigIntStats) => FilesystemObservationEvidence;
	/** Map an unmodified live-overlay stat back to its host lower-inode stat for logical identity/alias projection. */
	readonly liveSourceIdentity?: (physicalPath: string, stat: BigIntStats) => BigIntStats | undefined;
	/** Whether liveSourceIdentity also shares live host file bytes (true on OverlayFS; false on frozen ThinkFS branches). */
	readonly borrowHostDigest?: boolean;
	/** Taints whose semantics the consumer proves equivalent in its execution domain. */
	readonly acceptedTaints?: readonly ProvenanceTaint[];
	/** Optional eBPF-version-gated validation cache shared across lookups in one execution domain. */
	readonly sharedCache?: SharedValidationCache;
	readonly cacheVersion?: () => bigint | undefined;
	readonly cacheChanges?: (
		since: bigint,
		inputs: readonly { readonly dev: bigint; readonly ino: bigint; readonly contents?: boolean; readonly atime?: boolean }[],
	) =>
		| {
				readonly version: bigint;
				readonly objects: ReadonlySet<string>;
				readonly unstable?: ReadonlySet<string>;
		  }
		| undefined;
	/** When true, return per-certificate lookup, resolved-endpoint, and absence-prefix proofs on valid results. */
	readonly collectProofs?: boolean;
}
export type { ValidatedBindingNode, ValidatedPathProof };
export interface CachedObservedDependency {
	readonly value: DynamicDependency | string | undefined;
	readonly physicalPath?: string;
	readonly proof?: ValidatedPathProof;
}
export interface CachedSyncStat {
	readonly stat: BigIntStats;
	readonly resolvedPath?: string;
	readonly proof?: ValidatedPathProof;
}
export interface SharedValidationCache {
	version?: bigint;
	syncStats: Map<string, CachedSyncStat | null>;
	observed: Map<string, CachedObservedDependency>;
	listSource?: FilesystemReadView;
	list?: ReturnType<typeof sharedWalk<Promise<Awaited<ReturnType<typeof captureFilesystemEntry>>>, string>>;
	inodes: Map<string, { readonly dev: bigint; readonly ino: bigint; contents: boolean; atime: boolean }>;
	depsByInode: Map<string, { readonly stats: Set<string>; readonly observed: Set<string> }>;
	ephemeralStats: Set<string>;
	ephemeralObserved: Set<string>;
	ancestorCache: Map<string, { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean }>;
}
export function createSharedValidationCache(): SharedValidationCache {
	return {
		syncStats: new Map(),
		observed: new Map(),
		inodes: new Map(),
		depsByInode: new Map(),
		ephemeralStats: new Set(),
		ephemeralObserved: new Set(),
		ancestorCache: new Map(),
	};
}
function resetSharedValidationCache(cache: SharedValidationCache, version: bigint | undefined): void {
	cache.version = version;
	cache.syncStats = new Map();
	cache.observed = new Map();
	cache.listSource = undefined;
	cache.list = undefined;
	cache.inodes.clear();
	cache.depsByInode.clear();
	cache.ephemeralStats.clear();
	cache.ephemeralObserved.clear();
}
function resolveAncestorChain(
	startPath: string,
	cache: Map<string, { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean }>,
	statNode: (targetPath: string) => { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean } | undefined,
): readonly ValidatedBindingNode[] | undefined {
	let cur = path.resolve(startPath);
	const nodes: ValidatedBindingNode[] = [];
	const visited: Array<{ path: string; node: { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean } }> = [];
	for (;;) {
		const cached = cache.get(cur);
		if (cached) {
			nodes.push(cached);
		} else {
			const node = statNode(cur);
			if (!node) return undefined;
			nodes.push(node);
			visited.push({ path: cur, node });
		}
		const parent = path.dirname(cur);
		if (parent === cur) break;
		cur = parent;
	}
	for (const item of visited) cache.set(item.path, item.node);
	return nodes;
}
function lstatBindingNode(targetPath: string): { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean } | undefined {
	try {
		const info = lstatSync(targetPath, { bigint: true });
		return { dev: info.dev, ino: info.ino, isSymlink: info.isSymbolicLink() };
	} catch {
		return undefined;
	}
}
function mergeValidatedChain(
	a: readonly ValidatedBindingNode[] | undefined,
	b: readonly ValidatedBindingNode[] | undefined,
): readonly ValidatedBindingNode[] | undefined {
	if (a === b) return a;
	if (!a || !b || a.length !== b.length) return undefined;
	let merged: ValidatedBindingNode[] | undefined;
	for (let i = 0; i < a.length; i++) {
		const left = a[i]!;
		const right = b[i]!;
		if (
			left.dev !== right.dev ||
			left.ino !== right.ino ||
			Boolean(left.isSymlink) !== Boolean(right.isSymlink) ||
			(left.blocks !== undefined && right.blocks !== undefined && left.blocks !== right.blocks) ||
			(left.blksize !== undefined && right.blksize !== undefined && left.blksize !== right.blksize)
		)
			return undefined;
		if (
			(left.blocks === undefined && right.blocks !== undefined) ||
			(left.blksize === undefined && right.blksize !== undefined)
		) {
			merged ??= [...a];
			merged[i] = {
				...left,
				...(right.blocks !== undefined ? { blocks: right.blocks } : {}),
				...(right.blksize !== undefined ? { blksize: right.blksize } : {}),
			};
		}
	}
	return merged ?? a;
}
function mergePathProof(
	existing: ValidatedPathProof | undefined,
	incoming: ValidatedPathProof,
): ValidatedPathProof | undefined {
	if (!existing) return incoming;
	if (existing.kind !== incoming.kind) return undefined;
	const chain = mergeValidatedChain(existing.chain, incoming.chain);
	if (!chain) return undefined;
	if (existing.kind === "absence" && incoming.kind === "absence") {
		if (existing.existingPrefix !== incoming.existingPrefix || existing.firstMissing !== incoming.firstMissing)
			return undefined;
		if (existing.resolvedPath !== incoming.resolvedPath) return undefined;
		const resolvedChain = mergeValidatedChain(existing.resolvedChain, incoming.resolvedChain);
		if (existing.resolvedPath && !resolvedChain) return undefined;
		return chain === existing.chain && resolvedChain === existing.resolvedChain
			? existing
			: { ...existing, chain, ...(resolvedChain ? { resolvedChain } : {}) };
	}
	if (existing.kind !== "object" || incoming.kind !== "object") return undefined;
	if (!incoming.resolvedPath) return chain === existing.chain ? existing : { ...existing, chain };
	if (!existing.resolvedPath) return chain === incoming.chain ? incoming : { ...incoming, chain };
	if (existing.resolvedMode === "parent" && incoming.resolvedMode !== "parent")
		return chain === incoming.chain ? incoming : { ...incoming, chain };
	if (incoming.resolvedMode === "parent" && existing.resolvedMode !== "parent")
		return chain === existing.chain ? existing : { ...existing, chain };
	if (existing.resolvedPath !== incoming.resolvedPath) return undefined;
	const resolvedChain = mergeValidatedChain(existing.resolvedChain, incoming.resolvedChain);
	if (!resolvedChain) return undefined;
	return chain === existing.chain && resolvedChain === existing.resolvedChain
		? existing
		: { ...existing, chain, resolvedChain };
}
function bindSharedCachePath(
	cache: SharedValidationCache,
	physicalPath: string,
	logicalPath: string,
	follow: boolean,
	strength: DependencyContinuityStrength,
	kind: "stat" | "observed",
	entryKey: string,
	proof?: ValidatedPathProof,
): boolean {
	const leafContents = strength !== "binding";
	const leafAtime = strength === "version";
	const markEphemeral = () => {
		if (kind === "stat") cache.ephemeralStats.add(entryKey);
		else cache.ephemeralObserved.add(entryKey);
		return false;
	};
	const recordInode = (dev: bigint, ino: bigint, contents: boolean, atime: boolean) => {
		const key = `${dev}:${ino}`;
		const existing = cache.inodes.get(key);
		if (existing) {
			if (contents) existing.contents = true;
			if (atime) existing.atime = true;
		} else {
			cache.inodes.set(key, { dev, ino, contents, atime });
		}
		let deps = cache.depsByInode.get(key);
		if (!deps) cache.depsByInode.set(key, (deps = { stats: new Set(), observed: new Set() }));
		if (kind === "stat") deps.stats.add(entryKey);
		else deps.observed.add(entryKey);
	};
	const recordChain = (chain: readonly ValidatedBindingNode[], trackLeafContents: boolean, trackLeafAtime: boolean) => {
		for (let i = 0; i < chain.length; i++) {
			const node = chain[i]!;
			recordInode(node.dev, node.ino, i === 0 && trackLeafContents, i === 0 && trackLeafAtime);
		}
	};
	const bindOne = (targetPath: string): boolean => {
		const chain = resolveAncestorChain(targetPath, cache.ancestorCache, lstatBindingNode);
		if (!chain || !chain.length) return false;
		recordChain(chain, leafContents, leafAtime);
		const leafSymlink = Boolean(chain[0]!.isSymlink);
		const ancestorSymlink = chain.slice(1).some((node) => node.isSymlink);
		const needsResolved =
			ancestorSymlink || (follow && leafSymlink) || targetPath.includes("/.") || targetPath.includes("//");
		if (needsResolved) {
			try {
				const resolved = follow
					? realpathSync.native(targetPath)
					: path.join(realpathSync.native(path.dirname(targetPath)), path.basename(targetPath));
				if (resolved !== targetPath) {
					const resolvedChain = resolveAncestorChain(resolved, cache.ancestorCache, lstatBindingNode);
					if (!resolvedChain || !resolvedChain.length) return false;
					recordChain(resolvedChain, leafContents, leafAtime);
				}
			} catch {
				return false;
			}
		}
		return true;
	};
	if (proof?.kind === "object") {
		recordChain(proof.chain, leafContents, leafAtime);
		if (proof.resolvedChain) recordChain(proof.resolvedChain, leafContents, leafAtime);
	} else if (!bindOne(physicalPath)) {
		return markEphemeral();
	}
	// Live-overlay workspace paths project over host lower files; bind both so host writes also invalidate.
	if (logicalPath !== physicalPath && (!path.isAbsolute(logicalPath) || !bindOne(logicalPath))) return markEphemeral();
	return true;
}
export type DynamicDependencyValidation = (
	| {
			readonly status: "valid";
			readonly dependencies: readonly DynamicDependency[];
			readonly proofs?: ReadonlyMap<string, ValidatedPathProof>;
	  }
	| {
			readonly status: "stale";
			readonly changed: readonly string[];
			/** First mismatched expectation, when known, avoiding path-only rescans. */
			readonly staleDependency?: DynamicDependency;
			/** Actual host observation that mismatched `staleDependency`, when present. */
			readonly staleObserved?: DynamicDependency;
			/** Validation proof stage that detected the mismatch. */
			readonly staleStage?: "shared_cache" | "sync_fast" | "async_capture";
			/** Current evidence, when the original observation shape could still be captured. */
			readonly dependencies: readonly DynamicDependency[];
	  }
	| {
			readonly status: "indeterminate";
			readonly reason: string;
	  }
) & {
	readonly filesRead: number;
	readonly bytesRead: number;
};
type ValidatedProcessInputs = Extract<DynamicDependencyValidation, { status: "valid" }> & {
	readonly strongKey: Sha256Digest;
};
/** One lookup, one projection: share per-dependency observations across candidate certificates, never across lookups. */
export async function withDependencyValidationScope<T>(
	context: Pick<ProvenanceValidationContext, "readView" | "signal" | "sharedCache" | "cacheVersion" | "cacheChanges">,
	run: (
		validate: (
			certificate: DynamicDependencyCertificate,
			options?: ProvenanceValidationContext,
		) => Promise<DynamicDependencyValidation>,
	) => Promise<T>,
	discard?: (result: T) => Promise<unknown>,
): Promise<T> {
	const borrowed = typeof context.readView === "function" ? undefined : context.readView;
	return withFilesystemReadView(
		borrowed,
		async (source) => {
			const readView = (target: string) =>
				(typeof context.readView === "function" ? context.readView(target) : borrowed) ?? source;
			let syncStats: Map<string, CachedSyncStat | null> | undefined;
			let observed: Map<string, CachedObservedDependency> | undefined;
			let list: DependencyValidationScope["list"] | undefined;
			let sharedCache: SharedValidationCache | undefined;
			let cacheVersion: bigint | undefined;
			if (context.sharedCache && context.cacheVersion) {
				const currentVersion = context.cacheVersion();
				if (currentVersion !== undefined) {
					const cache = context.sharedCache;
					if (cache.version !== currentVersion) {
						// A lookup can visit ancestors before it registers any inode. They belong to this epoch.
						cache.ancestorCache = new Map();
						if (cache.version !== undefined && context.cacheChanges && cache.inodes.size > 0) {
							const delta = context.cacheChanges(cache.version, [...cache.inodes.values()]);
							if (!delta) {
								resetSharedValidationCache(cache, currentVersion);
							} else {
								for (const key of cache.ephemeralStats) cache.syncStats.delete(key);
								for (const key of cache.ephemeralObserved) cache.observed.delete(key);
								cache.ephemeralStats.clear();
								cache.ephemeralObserved.clear();
								cache.listSource = undefined;
								cache.list = undefined;
								const dirty = delta.unstable?.size
									? new Set([...delta.objects, ...delta.unstable])
									: delta.objects;
								for (const inodeKey of dirty) {
									const deps = cache.depsByInode.get(inodeKey);
									if (deps) {
										for (const statKey of deps.stats) cache.syncStats.delete(statKey);
										for (const obsKey of deps.observed) cache.observed.delete(obsKey);
										cache.depsByInode.delete(inodeKey);
									}
									cache.inodes.delete(inodeKey);
								}
								cache.version = delta.version;
							}
						} else {
							resetSharedValidationCache(cache, currentVersion);
						}
					}
					sharedCache = cache;
					cacheVersion = cache.version;
					syncStats = cache.syncStats;
					observed = cache.observed;
					if (typeof context.readView !== "function") {
						if (cache.listSource === source && cache.list) {
							list = cache.list;
						} else {
							list = sharedWalk((target) => captureFilesystemEntry(target, "directory", readView(target)));
							cache.listSource = source;
							cache.list = list;
						}
					}
				}
			}
			const scope: DependencyValidationScope = {
				source,
				syncStats: syncStats ?? new Map(),
				list: list ?? sharedWalk((target) => captureFilesystemEntry(target, "directory", readView(target))),
				observed: observed ?? new Map(),
				sharedCache,
				cacheVersion,
			};
			const result = await run((certificate, options) => {
				const merged: ProvenanceValidationContext = { ...context, ...options };
				if (!certificate.complete)
					return Promise.resolve({ status: "indeterminate", reason: "trace_incomplete", filesRead: 0, bytesRead: 0 });
				const accepted = new Set(merged.acceptedTaints ?? []);
				const blocking = certificate.taints.filter((taint) => !accepted.has(taint));
				if (blocking.length)
					return Promise.resolve({ status: "indeterminate", reason: `tainted:${blocking.join(",")}`, filesRead: 0, bytesRead: 0 });
				return validateDependenciesInView(certificate, merged, source, scope);
			});
			await borrowed?.verify();
			return result;
		},
		discard,
	);
}
type DependencyField = {
	[Kind in DynamicDependency["kind"]]: keyof DependencyOf<Kind>;
}[DynamicDependency["kind"]];
const OBSERVATION_FIELDS = [
	"contentDigest",
	"metadataDigest",
	"aliases",
	"entriesDigest",
	"parentEntriesDigest",
	"targetDigest",
	"target",
	"digest",
	"exclusive",
] satisfies readonly DependencyField[];
interface DependencyValidationScope {
	readonly source: FilesystemReadView;
	readonly syncStats: Map<string, CachedSyncStat | null>;
	readonly list: ReturnType<typeof sharedWalk<Promise<Awaited<ReturnType<typeof captureFilesystemEntry>>>, string>>;
	readonly observed: Map<string, CachedObservedDependency>;
	readonly sharedCache?: SharedValidationCache;
	readonly cacheVersion?: bigint;
}
function dependencyObservationKey(expected: DynamicDependency): string {
	switch (expected.kind) {
		case "file":
			return `file\0${expected.path}\0${expected.role}\0${expected.metadataDigest !== undefined ? 1 : 0}\0${expected.aliases ? expected.aliases.join("\x1f") : ""}`;
		case "directory":
			return `directory\0${expected.path}\0${expected.entriesDigest !== undefined ? 1 : 0}\0${expected.metadataDigest !== undefined ? 1 : 0}\0${expected.excludedEntries ? expected.excludedEntries.join("\x1f") : ""}`;
		case "absence":
			return `absence\0${expected.path}\0${expected.parentEntriesDigest !== undefined ? 1 : 0}\0${expected.parentExcludedEntries ? expected.parentExcludedEntries.join("\x1f") : ""}`;
		case "symlink":
			return `symlink\0${expected.path}`;
		case "metadata":
			return `metadata\0${expected.path}\0${expected.followSymlinks ? 1 : 0}\0${expected.fields ? expected.fields.join(",") : ""}`;
		case "lock":
			return `lock\0${expected.path}\0${expected.exclusive ? 1 : 0}`;
		case "free_port":
			return `free_port\0${expected.port}`;
	}
}
/** Validate reusable dynamic evidence without requiring a persisted process result. */
export async function validateDynamicDependencyCertificate(
	certificate: DynamicDependencyCertificate,
	context: ProvenanceValidationContext = {},
): Promise<DynamicDependencyValidation> {
	context.signal?.throwIfAborted();
	const indeterminate = (reason: string): DynamicDependencyValidation => ({
		status: "indeterminate",
		reason,
		filesRead: 0,
		bytesRead: 0,
	});
	if (!certificate.complete) return indeterminate("trace_incomplete");
	const acceptedTaints = new Set(context.acceptedTaints ?? []);
	const blockingTaints = certificate.taints.filter((taint) => !acceptedTaints.has(taint));
	if (blockingTaints.length) return indeterminate(`tainted:${blockingTaints.join(",")}`);
	const borrowed = typeof context.readView === "function" ? undefined : context.readView;
	return withFilesystemReadView(
		certificate.dependencies.length ? borrowed : FilesystemReadView.ambient(),
		(source) => validateDependenciesInView(certificate, context, source),
	).catch((error) => {
		context.signal?.throwIfAborted();
		return indeterminate(`validation_error:filesystem_view:${errorMessage(error)}`);
	});
}
async function validateDependenciesInView(
	certificate: DynamicDependencyCertificate,
	context: ProvenanceValidationContext,
	source: FilesystemReadView,
	scope?: DependencyValidationScope,
): Promise<DynamicDependencyValidation> {
	let filesRead = 0;
	let bytesRead = 0;
	const metrics = () => ({ filesRead, bytesRead });
	const borrowed = typeof context.readView === "function" ? undefined : context.readView;
	const current: DynamicDependency[] = [];
	const changed: string[] = [];
	// Independent observations: checked concurrently, settled in certificate order (the strong key hashes that order).
	const expectations = isNormalizedDependencyCertificate(certificate)
		? certificate.dependencies
		: structuredClone(certificate.dependencies);
	// Names missing from one directory, or its own entries, share one listing of it within a validation.
	const readView = (target: string) =>
		(typeof context.readView === "function" ? context.readView(target) : borrowed) ?? source;
	const list = scope?.list ?? sharedWalk((target) => captureFilesystemEntry(target, "directory", readView(target)));
	const checks = new Array<DynamicDependency | string | undefined>(expectations.length);
	const checked = scope ? new Uint8Array(expectations.length) : undefined;
	const obsKeys = scope ? expectations.map(dependencyObservationKey) : undefined;
	const fallbackIndices: number[] = [];
	const maxBytesLimit = context.maxFileBytes ?? Infinity;
	const maxBytes = Number.isFinite(maxBytesLimit) ? Math.max(0, maxBytesLimit) : Infinity;
	const sharedCacheConsistent = () =>
		!scope?.sharedCache ||
		(scope.sharedCache.version === scope.cacheVersion &&
			scope.sharedCache.observed === scope.observed &&
			scope.sharedCache.syncStats === scope.syncStats);
	const syncStats = sharedCacheConsistent()
		? (scope?.syncStats ?? new Map<string, CachedSyncStat | null>())
		: new Map<string, CachedSyncStat | null>();
	const validatedProofs = context.collectProofs ? new Map<string, ValidatedPathProof>() : undefined;
	let proofConflictReason: string | undefined;
	const needProof = Boolean(validatedProofs || scope?.sharedCache);
	const ancestorNodes =
		sharedCacheConsistent() && scope?.sharedCache
			? scope.sharedCache.ancestorCache
			: new Map<string, { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean }>();
	const statBindingNode = (
		targetPath: string,
	): { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean } | undefined => {
		try {
			const view = readView(targetPath);
			const st = view.statWithPathSync(targetPath, false)?.stat ?? lstatSync(targetPath, { bigint: true });
			return { dev: st.dev, ino: st.ino, isSymlink: st.isSymbolicLink() };
		} catch {
			return undefined;
		}
	};
	const resolveParentChain = (leafPath: string, leafNode: ValidatedBindingNode): readonly ValidatedBindingNode[] | undefined => {
		const parent = path.dirname(leafPath);
		if (parent === leafPath) return [leafNode];
		const parentChain = resolveAncestorChain(parent, ancestorNodes, statBindingNode);
		return parentChain ? [leafNode, ...parentChain] : undefined;
	};
	const buildObjectProof = (
		targetPath: string,
		leafStat: BigIntStats,
		follow = false,
		resolvedPath?: string,
	): ValidatedPathProof | undefined => {
		const normalized = path.resolve(targetPath);
		const leafNode: ValidatedBindingNode = {
			dev: leafStat.dev,
			ino: leafStat.ino,
			isSymlink: leafStat.isSymbolicLink(),
			blocks: leafStat.blocks,
			blksize: leafStat.blksize,
		};
		if (!follow) {
			if (!scope?.sharedCache && !leafNode.isSymlink && leafStat.isDirectory() && !ancestorNodes.has(normalized)) {
				ancestorNodes.set(normalized, { dev: leafNode.dev, ino: leafNode.ino, isSymlink: false });
			}
			const chain = resolveParentChain(normalized, leafNode);
			if (!chain) return undefined;
			const resolvedMode: "follow" | "parent" = leafNode.isSymlink ? "parent" : "follow";
			let resolvedNorm = resolvedPath ? path.resolve(resolvedPath) : undefined;
			if (!resolvedNorm && chain.slice(1).some((node) => node.isSymlink)) {
				try {
					resolvedNorm = path.resolve(
						resolvedMode === "parent"
							? path.join(realpathSync.native(path.dirname(normalized)), path.basename(normalized))
							: realpathSync.native(normalized),
					);
				} catch {
					return undefined;
				}
			}
			if (resolvedNorm && resolvedNorm !== normalized) {
				const resolvedChain = resolveParentChain(resolvedNorm, leafNode);
				if (!resolvedChain) return undefined;
				return { kind: "object", chain, resolvedPath: resolvedNorm, resolvedChain, resolvedMode };
			}
			return { kind: "object", chain };
		}
		// For followSymlinks, bind the lookup pathname's lstat chain AND the followed target's exact stat.
		// When resolvedPath === normalized, the lookup path is canonical and non-symlink, avoiding an extra leaf lstat.
		let resolvedNorm = resolvedPath ? path.resolve(resolvedPath) : undefined;
		if (resolvedNorm === normalized) {
			const chain = resolveParentChain(normalized, leafNode);
			return chain ? { kind: "object", chain } : undefined;
		}
		const lookupChain = resolveAncestorChain(normalized, ancestorNodes, statBindingNode);
		if (!lookupChain || !lookupChain.length) return undefined;
		const hasSymlink = lookupChain.some((node) => node.isSymlink);
		if (!resolvedNorm && hasSymlink) {
			try {
				resolvedNorm = path.resolve(realpathSync.native(normalized));
			} catch {
				return undefined;
			}
		}
		if (resolvedNorm && resolvedNorm !== normalized) {
			const resolvedChain = resolveParentChain(resolvedNorm, leafNode);
			if (!resolvedChain) return undefined;
			return { kind: "object", chain: lookupChain, resolvedPath: resolvedNorm, resolvedChain, resolvedMode: "follow" };
		}
		// No symlink along lookup: preserve the exact validated stat on the leaf rather than a separate lstat.
		return { kind: "object", chain: [leafNode, ...lookupChain.slice(1)] };
	};
	// A missing name and its ancestors are facts of this one validation view only.
	type Absence = Extract<ValidatedPathProof, { kind: "absence" }>;
	const absenceParents = new Map<string, Absence>();
	const buildAbsenceProof = (physicalPath: string): ValidatedPathProof | undefined => {
		const normalized = path.resolve(physicalPath);
		const directory = path.dirname(normalized);
		let firstMissing = normalized;
		let cur = directory;
		for (;;) {
			const known = absenceParents.get(cur);
			if (known) {
				const proof = known.existingPrefix === cur ? { ...known, firstMissing } : known;
				if (cur !== directory) absenceParents.set(directory, proof);
				return proof;
			}
			try {
				const view = readView(cur);
				const observed = view.statIfExistsSync(cur);
				const st = observed ? observed.stat : view.statWithPathSync(cur, false)?.stat ?? lstatSync(cur, { bigint: true });
				if (st) {
					const chain = resolveParentChain(cur, { dev: st.dev, ino: st.ino, isSymlink: st.isSymbolicLink() });
					if (!chain) return undefined;
					let resolved = cur;
					if (chain.some(n => n.isSymlink)) {
						try { resolved = path.resolve(realpathSync.native(cur)); }
						catch { return undefined; }
					}
					const resolvedChain = resolved !== cur ? resolveAncestorChain(resolved, ancestorNodes, statBindingNode) : undefined;
					if (resolved !== cur && !resolvedChain) return undefined;
					const proof: Absence = {
						kind: "absence", existingPrefix: cur, firstMissing, chain,
						...(resolvedChain ? { resolvedPath: resolved, resolvedChain } : {}),
					};
					absenceParents.set(cur, proof);
					if (directory !== cur) absenceParents.set(directory, proof);
					return proof;
				}
			} catch (error) {
				if (!missing(error)) return undefined;
			}
			const parent = path.dirname(cur);
			if (parent === cur) return undefined;
			firstMissing = cur;
			cur = parent;
		}
	};
	const recordValidatedProof = (targetPath: string, proof: ValidatedPathProof | undefined): void => {
		if (!validatedProofs || !proof) return;
		const key = path.resolve(targetPath);
		const merged = mergePathProof(validatedProofs.get(key), proof);
		if (!merged) {
			proofConflictReason ??= `validation_proof_conflict:${key}`;
			return;
		}
		validatedProofs.set(key, merged);
	};
	const resolvePhysical = (logicalPath: string, expected?: DynamicDependency) =>
		context.resolvePath
			? context.resolvePath(logicalPath, expected)
			: path.isAbsolute(logicalPath)
				? path.resolve(logicalPath)
				: undefined;
	const matchesExpected = (observed: DynamicDependency | undefined, expected: DynamicDependency) =>
		Boolean(observed) &&
		!OBSERVATION_FIELDS.some((field) =>
			field === "aliases"
				? !stableEqual(Reflect.get(observed!, field), Reflect.get(expected, field))
				: Reflect.get(observed!, field) !== Reflect.get(expected, field),
		);
	const recordObserved = (
		obsKey: string,
		expected: DynamicDependency,
		value: DynamicDependency | string | undefined,
		physicalPath: string | undefined,
		proof?: ValidatedPathProof,
	) => {
		if (!scope || !sharedCacheConsistent()) return;
		scope.observed.set(obsKey, { value, physicalPath, ...(proof ? { proof } : {}) });
		const cache = scope.sharedCache;
		if (!cache) return;
		if (
			!physicalPath ||
			typeof value === "string" ||
			value === undefined ||
			expected.kind === "absence" ||
			expected.kind === "lock" ||
			expected.kind === "free_port" ||
			(expected.kind === "file" && Boolean(expected.aliases?.length))
		) {
			cache.ephemeralObserved.add(obsKey);
			return;
		}
		const follow = expected.kind === "metadata" ? expected.followSymlinks : false;
		bindSharedCachePath(cache, physicalPath, expected.path, follow, dependencyContinuityStrength(expected), "observed", obsKey, proof);
	};
	const readStatSync = (
		view: FilesystemReadView,
		physicalPath: string,
		expected: DynamicDependency,
		follow: boolean,
	) => {
		const logicalPath = expected.path;
		const atime = expected.kind === "metadata" && (!expected.fields || expected.fields.includes("atimeNs"));
		const statKey = scope?.sharedCache
			? `${follow ? 1 : 0}\0${atime ? 1 : 0}\0${physicalPath}`
			: `${follow ? 1 : 0}\0${physicalPath}`;
		const cached = syncStats.get(statKey);
		if (cached !== undefined)
			return cached
				? { ok: true as const, stat: cached.stat, resolvedPath: cached.resolvedPath, proof: cached.proof }
				: { ok: false as const, value: undefined };
		try {
			if (expected.kind === "absence") {
				const lookup = view.statIfExistsSync(physicalPath);
				if (lookup) return lookup.stat
					? { ok: true as const, stat: lookup.stat, proof: undefined, resolvedPath: undefined }
					: { ok: false as const, value: undefined };
			}
			const observed = view.statWithPathSync(physicalPath, follow);
			if (!observed) return undefined;
			const proof = needProof ? buildObjectProof(physicalPath, observed.stat, follow, observed.resolvedPath) : undefined;
			if (sharedCacheConsistent()) {
				syncStats.set(statKey, {
					stat: observed.stat,
					...(observed.resolvedPath ? { resolvedPath: observed.resolvedPath } : {}),
					...(proof ? { proof } : {}),
				});
				if (scope?.sharedCache)
					bindSharedCachePath(scope.sharedCache, physicalPath, logicalPath, follow, atime ? "version" : "non_atime", "stat", statKey, proof);
			}
			return { ok: true as const, stat: observed.stat, resolvedPath: observed.resolvedPath, proof };
		} catch (error) {
			context.signal?.throwIfAborted();
			if (missing(error)) {
				if (sharedCacheConsistent()) {
					syncStats.set(statKey, null);
					scope?.sharedCache?.ephemeralStats.add(statKey);
				}
				return { ok: false as const, value: undefined };
			}
			return {
				ok: false as const,
				value: `validation_error:${logicalPath}:${errorMessage(error)}`,
			};
		}
	};
	const trySyncExpected = (
		expected: DynamicDependency,
	):
		| {
				readonly value: DynamicDependency | string | undefined;
				readonly physicalPath?: string;
				readonly proof?: ValidatedPathProof;
		  }
		| undefined => {
		if (expected.kind === "symlink" || expected.kind === "lock" || expected.kind === "free_port") return undefined;
		const physicalPath = resolvePhysical(expected.path, expected);
		if (!physicalPath) return { value: `path_unmapped:${expected.path}` };
		const view = readView(physicalPath);
		if (!view.isNativeFastStat && process.platform !== "linux") return undefined;
		if (expected.kind === "absence" && expected.parentEntriesDigest !== undefined) return undefined;
		if (expected.kind === "file" && expected.aliases) return undefined;
		const follow = expected.kind === "metadata" ? expected.followSymlinks : false;
		const st = readStatSync(view, physicalPath, expected, follow);
		if (!st) return undefined;
		if (!st.ok) {
			const proof =
				expected.kind === "absence" && st.value === undefined && needProof
					? buildAbsenceProof(physicalPath)
					: undefined;
			recordValidatedProof(physicalPath, proof);
			return {
				physicalPath,
				proof,
				value: expected.kind === "absence" && st.value === undefined
					? { kind: "absence", path: expected.path }
					: st.value,
			};
		}
		const withSyncProof = (followLeaf: boolean) => {
			const proof = needProof ? (st.proof ?? buildObjectProof(physicalPath, st.stat, followLeaf, st.resolvedPath)) : undefined;
			recordValidatedProof(physicalPath, proof);
			return proof;
		};
		if (expected.kind === "metadata") {
			const proof = withSyncProof(follow);
			const projected = context.projectMetadata ? context.projectMetadata(physicalPath, st.stat) : st.stat;
			return {
				physicalPath,
				proof,
				value: {
					kind: "metadata",
					path: expected.path,
					followSymlinks: expected.followSymlinks,
					digest: filesystemObservationDigest(projected, expected.fields),
					...(expected.fields ? { fields: expected.fields } : {}),
				},
			};
		}
		if (expected.kind === "absence") return { physicalPath, value: undefined };
		if (expected.kind === "file") {
			if (!st.stat.isFile() || Number(st.stat.size) > maxBytes) return undefined;
			const sourceIdentity = context.liveSourceIdentity?.(physicalPath, st.stat);
			const cached =
				cachedCapture(st.stat, physicalPath) ??
				(context.borrowHostDigest !== false && sourceIdentity && Number(sourceIdentity.size) === Number(st.stat.size)
					? cachedCapture(sourceIdentity, expected.path)
					: undefined);
			if (!cached) return undefined;
			const proof = withSyncProof(false);
			const identityStat = sourceIdentity ?? st.stat;
			return {
				physicalPath,
				proof,
				value: {
					kind: "file",
					path: expected.path,
					role: expected.role,
					contentDigest: `sha256:${cached.hash}`,
					...(expected.metadataDigest !== undefined ? { metadataDigest: filesystemMetadataDigest(identityStat) } : {}),
				},
			};
		}
		if (!st.stat.isDirectory()) return undefined;
		const listed = expected.entriesDigest !== undefined;
		const entries = listed ? cachedDirectoryEntries(st.stat, physicalPath) : undefined;
		if (listed && !entries) return undefined;
		const proof = withSyncProof(false);
		const excluded = expected.excludedEntries?.length ? new Set(expected.excludedEntries) : undefined;
		return {
			physicalPath,
			proof,
			value: {
				kind: "directory",
				path: expected.path,
				...(listed
					? { entriesDigest: directoryEntriesDigest(excluded ? entries!.filter((e) => !excluded.has(e.name)) : entries!) }
					: {}),
				...(expected.metadataDigest !== undefined || !listed ? { metadataDigest: filesystemMetadataDigest(st.stat) } : {}),
				...(listed && excluded ? { excludedEntries: Object.freeze([...excluded].sort()) } : {}),
			},
		};
	};
	const staleResult = (
		expected: DynamicDependency,
		observed: DynamicDependency | undefined,
		staleStage: "shared_cache" | "sync_fast" | "async_capture",
	): DynamicDependencyValidation => ({
		status: "stale",
		changed: Object.freeze([expected.path]),
		staleDependency: expected,
		...(observed ? { staleObserved: observed } : {}),
		staleStage,
		dependencies: Object.freeze([]),
		...metrics(),
	});
	const settleFast = (
		index: number,
		expected: DynamicDependency,
		value: DynamicDependency | string | undefined,
		stage: "shared_cache" | "sync_fast",
	): DynamicDependencyValidation | undefined => {
		checks[index] = value;
		if (context.failFast && typeof value !== "string" && !matchesExpected(value, expected))
			return staleResult(expected, value, stage);
	};
	if (scope && sharedCacheConsistent() && scope.observed.size) {
		for (let i = 0; i < expectations.length; i++) {
			const expected = expectations[i]!;
			const entry = scope.observed.get(obsKeys![i]!);
			if (!entry) continue;
			const physicalPath = expected.kind === "free_port" ? expected.path : resolvePhysical(expected.path, expected);
			if (!physicalPath) {
				checks[i] = `path_unmapped:${expected.path}`;
				checked![i] = 1;
				continue;
			}
			if (entry.physicalPath !== physicalPath) continue;
			if (expected.kind === "file" && expected.aliases?.some((alias) => !resolvePhysical(alias))) continue;
			if (validatedProofs && expected.kind !== "free_port") {
				const wantKind = expected.kind === "absence" ? "absence" : "object";
				if (!entry.proof || entry.proof.kind !== wantKind || (expected.kind === "file" && Boolean(expected.aliases?.length)))
					continue;
				recordValidatedProof(physicalPath, entry.proof);
			}
			checked![i] = 1;
			const stale = settleFast(i, expected, entry.value, "shared_cache");
			if (stale) return stale;
		}
	}
	for (let i = 0; i < expectations.length; i++) {
		if (checked?.[i]) continue;
		const expected = expectations[i]!;
		const fast = trySyncExpected(expected);
		if (!fast) {
			fallbackIndices.push(i);
			continue;
		}
		if (scope) recordObserved(obsKeys![i]!, expected, fast.value, fast.physicalPath, fast.proof);
		const stale = settleFast(i, expected, fast.value, "sync_fast");
		if (stale) {
			if (!scope) await borrowed?.verify();
			return stale;
		}
	}
	let fastStale:
		| {
				readonly expected: DynamicDependency;
				readonly observed?: DynamicDependency;
		  }
		| undefined;
	let occupiedPorts: Promise<ReadonlySet<number>> | undefined;
	if (fallbackIndices.length) {
		await mapFilesystem(
			fallbackIndices,
			async (index): Promise<void> => {
				if (fastStale !== undefined) return;
				const expected = expectations[index]!;
				let result: DynamicDependency | string | undefined;
				let capturedProof: ValidatedPathProof | undefined;
				const physicalPath = expected.kind === "free_port" ? expected.path : resolvePhysical(expected.path, expected);
				try {
					if (!physicalPath) result = `path_unmapped:${expected.path}`;
					else {
						const view = readView(physicalPath);
						const normalizedPhysical = path.resolve(physicalPath);
						const onStat = needProof
							? (target: string, stat: BigIntStats, follow = false, resolvedPath?: string) => {
									const built = buildObjectProof(target, stat, follow, resolvedPath);
									if (!built) return;
									recordValidatedProof(target, built);
									if (path.resolve(target) === normalizedPhysical) {
										const merged = mergePathProof(capturedProof, built);
										capturedProof = merged;
										if (!merged) proofConflictReason ??= `validation_proof_conflict:${normalizedPhysical}`;
									}
								}
							: undefined;
						switch (expected.kind) {
							case "file": {
								const captured = await captureFileDependency(physicalPath, expected.path, expected.role, {
									includeMetadata: expected.metadataDigest !== undefined,
									maxFileBytes: context.maxFileBytes,
									aliases: expected.aliases,
									resolvePath: context.resolvePath,
									liveSourceIdentity: context.liveSourceIdentity,
									borrowHostDigest: context.borrowHostDigest,
									signal: context.signal,
									view,
									onStat,
								});
								filesRead += captured.filesRead;
								bytesRead += captured.bytesRead;
								result = captured.dependency;
								break;
							}
							case "directory":
								result = await captureDirectoryDependency(
									physicalPath, expected.path, expected.metadataDigest !== undefined,
									expected.excludedEntries, expected.entriesDigest !== undefined, list, view, undefined, onStat,
								);
								break;
							case "absence":
								result = await captureAbsenceDependency(
									physicalPath, expected.path, expected.parentEntriesDigest !== undefined,
									expected.parentExcludedEntries, list, view,
								);
								if (result && needProof) {
									capturedProof = buildAbsenceProof(physicalPath);
									recordValidatedProof(physicalPath, capturedProof);
								}
								break;
							case "symlink":
								result = await captureSymlinkDependency(physicalPath, expected.path, view, onStat);
								break;
							case "metadata":
								result = await captureMetadataDependency(
									physicalPath, expected.path, expected.followSymlinks,
									expected.fields, view, undefined, context.projectMetadata, onStat,
								);
								break;
							case "lock":
								result = await probeLock(physicalPath, expected.path, expected.exclusive, view, onStat);
								break;
							case "free_port":
								result = await probeFreePort(expected.path, expected.port, () => (occupiedPorts ??= readOccupiedHostPorts()));
								break;
						}
					}
				} catch (error) {
					context.signal?.throwIfAborted();
					result =
						missing(error) ||
						(expected.kind === "directory" && error instanceof Error && error.message === "not_directory")
							? undefined
							: `validation_error:${expected.path}:${errorMessage(error)}`;
				}
				if (scope && !context.signal?.aborted) recordObserved(obsKeys![index]!, expected, result, physicalPath, capturedProof);
				checks[index] = result;
				if (context.failFast && typeof result !== "string" && !matchesExpected(result, expected)) {
					fastStale ??= { expected, observed: result };
				}
			},
			context.signal,
		);
	}
	if (fastStale !== undefined) {
		if (!scope) await borrowed?.verify();
		return staleResult(fastStale.expected, fastStale.observed, "async_capture");
	}
	let firstStale:
		| {
				readonly expected: DynamicDependency;
				readonly observed?: DynamicDependency;
		  }
		| undefined;
	for (const [index, observed] of checks.entries()) {
		if (typeof observed === "string") return { status: "indeterminate", reason: observed, ...metrics() };
		const expected = expectations[index]!;
		if (observed) current.push(observed);
		if (!matchesExpected(observed, expected)) {
			firstStale ??= { expected, observed };
			changed.push(expected.path);
		}
	}
	if (!scope) await borrowed?.verify();
	if (!changed.length && proofConflictReason) {
		return { status: "indeterminate", reason: proofConflictReason, ...metrics() };
	}
	return {
		...(changed.length
			? {
					status: "stale",
					changed: Object.freeze([...new Set(changed)]),
					...(firstStale
						? {
								staleDependency: firstStale.expected,
								...(firstStale.observed ? { staleObserved: firstStale.observed } : {}),
								staleStage: "async_capture" as const,
							}
						: {}),
				}
			: { status: "valid", ...(validatedProofs ? { proofs: validatedProofs } : {}) }),
		dependencies: Object.freeze(current),
		...metrics(),
	};
}
export function describeStaleDependency(
	expected: DynamicDependency,
	observed?: DynamicDependency,
	stage?: string,
	origin?: string,
): string {
	let mode: string;
	let fields = "";
	let mismatch = "mismatch";
	switch (expected.kind) {
		case "directory":
			mode = expected.entriesDigest !== undefined ? "listing" : "lookup";
			if (observed)
				mismatch =
					observed.kind !== "directory"
						? `kind:${observed.kind}`
						: expected.entriesDigest !== observed.entriesDigest
							? "entries"
							: expected.metadataDigest !== observed.metadataDigest
								? "metadata"
								: "mismatch";
			break;
		case "absence":
			mode = expected.parentEntriesDigest !== undefined ? "parent_listing" : "lookup";
			if (observed) mismatch = observed.kind === "absence" ? "parent_entries" : `present:${observed.kind}`;
			break;
		case "metadata": {
			mode = expected.followSymlinks ? "stat" : "lstat";
			const label = !expected.fields
				? "all"
				: expected.fields.length === FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS.length &&
					  !expected.fields.includes("atimeNs")
					? "non_atime"
					: expected.fields.join("+");
			fields = ` fields=${label}`;
			if (observed) mismatch = observed.kind !== "metadata" ? `kind:${observed.kind}` : "digest";
			break;
		}
		case "file":
			mode = expected.role;
			if (observed)
				mismatch =
					observed.kind !== "file"
						? `kind:${observed.kind}`
						: expected.contentDigest !== observed.contentDigest
							? "content"
							: expected.metadataDigest !== observed.metadataDigest
								? "metadata"
								: "aliases";
			break;
		case "symlink":
			mode = "symlink";
			if (observed) mismatch = observed.kind !== "symlink" ? `kind:${observed.kind}` : "target";
			break;
		case "lock":
			mode = expected.exclusive ? "exclusive" : "shared";
			break;
		case "free_port":
			mode = `port:${expected.port}`;
			break;
	}
	return `${expected.path} [kind=${expected.kind} mode=${mode}${fields}${origin ? ` origin=${origin}` : ""}${stage ? ` stage=${stage}` : ""} mismatch=${mismatch}]`;
}
/** A lock still holds as a dependency while no one holds one it would conflict with: /proc/locks lists every flock, record and
 * open-file lock by device and inode. A missing file is gone, not made. */
type DependencyOf<Kind extends DynamicDependency["kind"]> = Extract<DynamicDependency, { kind: Kind }>;
async function probeLock(
	physicalPath: string,
	logicalPath: string,
	exclusive: boolean,
	view: FilesystemReadView,
	onStat?: (physicalPath: string, stat: BigIntStats, follow?: boolean, resolvedPath?: string) => void,
): Promise<DependencyOf<"lock"> | undefined> {
	const info = await view.stat(physicalPath);
	onStat?.(physicalPath, info, false);
	const { dev } = info;
	const hex = (value: bigint) => value.toString(16).padStart(2, "0");
	const object = `${hex(((dev >> 8n) & 0xfffn) | ((dev >> 32n) & ~0xfffn))}:${hex((dev & 0xffn) | ((dev >> 12n) & ~0xffn))}:${info.ino}`;
	const held = (await readFile("/proc/locks", "utf8")).split("\n").some((line) => {
		const [, access, locked] = /^\d+:\s+\w+\s+\w+\s+(READ|WRITE)\s+\S+\s+(\S+)\s/.exec(line) ?? [];
		return locked === object && (exclusive || access === "WRITE");
	});
	return info.isFile() && !held ? { kind: "lock", path: logicalPath, exclusive } : undefined;
}
async function readOccupiedHostPorts(): Promise<ReadonlySet<number>> {
	const occupied = new Set<number>();
	for (const table of ["/proc/net/tcp", "/proc/net/tcp6", "/proc/net/udp", "/proc/net/udp6"]) {
		const content = await readFile(table, "utf8").catch(() => "");
		const lines = content.split("\n");
		for (let i = 1; i < lines.length; i++) {
			const fields = lines[i]!.trim().split(/\s+/);
			const local = fields[1];
			if (!local) continue;
			const colon = local.lastIndexOf(":");
			if (colon < 0) continue;
			const port = Number.parseInt(local.slice(colon + 1), 16);
			if (port > 0 && port <= 65535) occupied.add(port);
		}
	}
	return occupied;
}
async function probeFreePort(
	logicalPath: string,
	port: number,
	loadOccupied: () => Promise<ReadonlySet<number>>,
): Promise<DependencyOf<"free_port"> | undefined> {
	const occupied = await loadOccupied();
	return occupied.has(port) ? undefined : { kind: "free_port", path: logicalPath, port };
}
export async function captureMetadataDependency(
	physicalPath: string,
	logicalPath: string,
	followSymlinks: boolean,
	fields?: readonly FilesystemObservationField[],
	view?: FilesystemReadView,
	knownStat?: BigIntStats,
	projectMetadata?: (physicalPath: string, stat: BigIntStats) => FilesystemObservationEvidence,
	onStat?: (physicalPath: string, stat: BigIntStats, follow?: boolean, resolvedPath?: string) => void,
): Promise<DependencyOf<"metadata">> {
	if (knownStat) {
		onStat?.(physicalPath, knownStat, followSymlinks);
		const projected = projectMetadata ? projectMetadata(physicalPath, knownStat) : knownStat;
		return {
			kind: "metadata",
			path: logicalPath,
			followSymlinks,
			digest: filesystemObservationDigest(projected, fields),
			...(fields ? { fields } : {}),
		};
	}
	return withFilesystemReadView(view, async (view) => {
		const { stat: observed, resolvedPath } = await view.statWithPath(physicalPath, followSymlinks);
		onStat?.(physicalPath, observed, followSymlinks, resolvedPath);
		const projected = projectMetadata ? projectMetadata(physicalPath, observed) : observed;
		return {
			kind: "metadata",
			path: logicalPath,
			followSymlinks,
			digest: filesystemObservationDigest(projected, fields),
			...(fields ? { fields } : {}),
		};
	});
}
export async function captureFileDependency(
	physicalPath: string,
	logicalPath: string,
	role: DependencyRole = "input",
	options: {
		readonly includeMetadata?: boolean;
		readonly maxFileBytes?: number;
		readonly aliases?: readonly string[];
		readonly signal?: AbortSignal;
		readonly resolvePath?: ProvenanceValidationContext["resolvePath"];
		readonly liveSourceIdentity?: ProvenanceValidationContext["liveSourceIdentity"];
		readonly borrowHostDigest?: boolean;
		readonly view?: FilesystemReadView;
		readonly knownStat?: BigIntStats;
		readonly onStat?: (physicalPath: string, stat: BigIntStats, follow?: boolean, resolvedPath?: string) => void;
	} = {},
): Promise<{
	readonly dependency: DependencyOf<"file">;
	readonly bytesRead: number;
	readonly filesRead: number;
}> {
	return withFilesystemReadView(options.view, async (view) => {
		const limit = options.maxFileBytes ?? Infinity;
		const maxBytes = Number.isFinite(limit) ? Math.max(0, limit) : Infinity;
		const stat = options.knownStat ?? (await view.stat(physicalPath, false));
		const sourceIdentity = options.liveSourceIdentity?.(physicalPath, stat);
		const content = await captureFileDigest(
			physicalPath,
			maxBytes,
			options.signal,
			true,
			view,
			stat,
			options.borrowHostDigest !== false && sourceIdentity ? { stat: sourceIdentity, path: logicalPath } : undefined,
		);
		options.onStat?.(physicalPath, content.stat, false);
		const identityStat = options.liveSourceIdentity?.(physicalPath, content.stat) ?? content.stat;
		let aliases = options.aliases;
		if (aliases) {
			const states = await mapFilesystem(
				aliases,
				async (logical) => {
					const physical = options.resolvePath ? options.resolvePath(logical) : path.resolve(logical);
					if (!physical) throw new Error(`alias_unmapped:${logical}`);
					const raw = await view.stat(physical);
					options.onStat?.(physical, raw, false);
					return options.liveSourceIdentity?.(physical, raw) ?? raw;
				},
				options.signal,
			);
			if (
				identityStat.nlink !== BigInt(aliases.length) ||
				states.some((state) => !state.isFile() || !sameFilesystemIdentity(identityStat, state))
			)
				aliases = undefined; // Changed topology: a plain file entry.
		}
		return {
			dependency: {
				kind: "file",
				path: logicalPath,
				role,
				contentDigest: `sha256:${content.hash}`,
				...(options.includeMetadata ? { metadataDigest: filesystemMetadataDigest(identityStat) } : {}),
				...(aliases ? { aliases } : {}),
			},
			bytesRead: content.shared ? 0 : content.bytesRead,
			filesRead: content.shared ? 0 : 1,
		};
	});
}
export async function captureDirectoryDependency(
	physicalPath: string,
	logicalPath: string,
	includeMetadata = false,
	excludedEntries: readonly string[] = [],
	listed = true,
	list?: (target: string) => ReturnType<typeof captureFilesystemEntry>,
	view?: FilesystemReadView,
	knownStat?: BigIntStats,
	onStat?: (physicalPath: string, stat: BigIntStats, follow?: boolean, resolvedPath?: string) => void,
): Promise<DependencyOf<"directory">> {
	if (!listed && knownStat) {
		if (!knownStat.isDirectory()) throw new Error("not_directory");
		onStat?.(physicalPath, knownStat, false);
		return {
			kind: "directory",
			path: logicalPath,
			metadataDigest: filesystemMetadataDigest(knownStat),
		};
	}
	return withFilesystemReadView(view, async (view) => {
		const { info, entries } = await (listed && list
			? list(physicalPath)
			: captureFilesystemEntry(physicalPath, listed ? "directory" : undefined, view));
		if (!info.isDirectory() || (listed && !entries)) throw new Error("not_directory");
		onStat?.(physicalPath, info, false);
		const excluded = new Set(excludedEntries);
		return {
			kind: "directory",
			path: logicalPath,
			...(listed
				? {
						entriesDigest: directoryEntriesDigest(entries!.filter((entry) => !excluded.has(entry.name))),
					}
				: {}),
			...(includeMetadata || !listed ? { metadataDigest: filesystemMetadataDigest(info) } : {}),
			...(listed && excluded.size ? { excludedEntries: Object.freeze([...excluded].sort()) } : {}),
		};
	});
}
export async function captureAbsenceDependency(
	physicalPath: string,
	logicalPath: string,
	captureParent = true,
	parentExcludedEntries: readonly string[] = [],
	list?: Parameters<typeof captureDirectoryDependency>[5],
	view?: FilesystemReadView,
	onStat?: (physicalPath: string, stat: BigIntStats, follow?: boolean, resolvedPath?: string) => void,
): Promise<DependencyOf<"absence"> | undefined> {
	return withFilesystemReadView(view, async (view) => {
		try {
			await view.stat(physicalPath);
			return undefined;
		} catch (error) {
			if (!missing(error)) throw error;
		}
		const parent = captureParent
			? await captureDirectoryDependency(
					path.dirname(physicalPath),
					path.posix.dirname(logicalPath.replaceAll("\\", "/")),
					false,
					parentExcludedEntries,
					true,
					list,
					view,
					undefined,
					onStat,
				)
			: undefined;
		return {
			kind: "absence",
			path: logicalPath,
			...(parent
				? {
						parentEntriesDigest: parent.entriesDigest,
						...(parent.excludedEntries ? { parentExcludedEntries: parent.excludedEntries } : {}),
					}
				: {}),
		};
	});
}
export async function captureSymlinkDependency(
	physicalPath: string,
	logicalPath: string,
	view?: FilesystemReadView,
	onStat?: (physicalPath: string, stat: BigIntStats, follow?: boolean, resolvedPath?: string) => void,
): Promise<DependencyOf<"symlink">> {
	return withFilesystemReadView(view, async (view) => {
		const { info, link: target } = await captureFilesystemEntry(physicalPath, undefined, view);
		if (target === undefined) throw new Error("not_symlink");
		onStat?.(physicalPath, info, false);
		return {
			kind: "symlink",
			path: logicalPath,
			target,
			targetDigest: sha256Digest(target),
		};
	});
}
export interface ReplayObservationContract {
	readonly sink: "buffered" | "pipe" | "tty" | "interactive";
	readonly orderedJournal: boolean;
	readonly transactionalEffects: boolean;
}
export interface ProcessReuseRequest {
	readonly signal?: AbortSignal;
	/** Static exec identity already derived from the caller's bound invocation; not replay authority. */
	readonly weakKey: Sha256Digest;
	/** Ordered equivalent weak keys (e.g. exact, byte-stream, silent-stderr) sharing one lookup snapshot. */
	readonly weakKeys?: readonly Sha256Digest[];
	/** Coarse index partition; the full weak key and current evidence still authorize reuse. */
	readonly executablePath: string;
	readonly contract: ReplayObservationContract;
	readonly validation?: ProvenanceValidationContext;
	/** Optional host policy for accepting proof produced under a different execution authority. */
	readonly acceptProducer?: (proof: ProcessProducerProof) => boolean;
	/** Already attempted certificate identities; skipping them grants no replay authority. */
	readonly excludedCertificates?: ReadonlySet<Sha256Digest>;
	/** Sealed handoff candidates; accepting tainted inputs requires a same-scope transfer. */
	readonly live?: {
		readonly certificate: ProcessProvenanceCertificate | readonly ProcessProvenanceCertificate[];
		readonly acceptedTaints: readonly ProvenanceTaint[];
		readonly artifacts?: ReadonlyMap<Sha256Digest, VerifiedArtifactClosure>;
	};
	/** When true, fall through to L2 store inside the same validation scope after live candidates miss. */
	readonly includeStore?: boolean;
}
export type ProcessReuseMissReason =
	| "no_candidate_pathset"
	| "certificate_tainted"
	| "producer_guarantee_incompatible"
	| "dependency_changed"
	| "validation_indeterminate"
	| "artifact_missing"
	| "artifact_unreadable"
	| "observation_contract_incompatible";
export interface ProcessReuseLookupMetrics {
	readonly candidateCertificates: number;
	readonly eligibleCertificates: number;
	readonly pathsetsValidated: number;
	readonly filesRead: number;
	readonly bytesRead: number;
	readonly artifactsLoaded: number;
	readonly artifactBytesRead: number;
}
interface CompletedProcessPlan {
	readonly kind: "completed_replay";
	readonly source: "live" | "l2";
	readonly weakKey: Sha256Digest;
	readonly certificate: ProcessProvenanceCertificate;
	readonly validation: ValidatedProcessInputs;
	readonly artifacts: VerifiedArtifactClosure;
	readonly lookup: ProcessReuseLookupMetrics;
}
export type ProcessReusePlan =
	| CompletedProcessPlan
	| {
			readonly kind: "miss";
			readonly weakKey: Sha256Digest;
			readonly reasons: readonly ProcessReuseMissReason[];
			readonly changedDependencies?: readonly string[];
			readonly indeterminateReasons?: readonly string[];
			readonly lookup: ProcessReuseLookupMetrics;
	  };
/** BuildXL-style weak pathset lookup followed by eager current-world strong validation. */
export class ProcessReusePlanner {
	private readonly store: ProvenanceCertificateStore;
	/** Watched failing dependency per certificate: checked first for O(1) stale rejection before decode. */
	private readonly staleWitnesses = new Map<
		Sha256Digest,
		{ readonly witness: DynamicDependency; readonly taints: readonly ProvenanceTaint[] }
	>();
	constructor(options: { readonly store: ProvenanceCertificateStore }) {
		this.store = options.store;
	}
	plan(request: ProcessReuseRequest): Promise<ProcessReusePlan> {
		return this.store.read((signal) => this.lookup(request, signal), request.signal);
	}
	private async lookup(request: ProcessReuseRequest, signal: AbortSignal): Promise<ProcessReusePlan> {
		const metrics = {
			candidateCertificates: 0,
			eligibleCertificates: 0,
			pathsetsValidated: 0,
			filesRead: 0,
			bytesRead: 0,
			artifactsLoaded: 0,
			artifactBytesRead: 0,
		};
		const lookup = (): ProcessReuseLookupMetrics => Object.freeze({ ...metrics });
		const weakKey = request.weakKey;
		const weakKeys = request.weakKeys?.length ? [...new Set(request.weakKeys)] : [weakKey];
		for (const key of weakKeys) if (!isSha256Digest(key)) throw new Error("invalid process weak key");
		const weakKeySet = new Set(weakKeys);
		const live = request.live
			? [request.live.certificate]
					.flat()
					.filter((candidate) => weakKeySet.has(candidate.weakKey))
					.sort((left, right) => weakKeys.indexOf(left.weakKey) - weakKeys.indexOf(right.weakKey))
			: [];
		const storeAcceptedTaints = [...new Set(request.validation?.acceptedTaints ?? [])];
		const liveAcceptedTaints = [
			...new Set([
				...storeAcceptedTaints,
				...(live.length ? request.live!.acceptedTaints : []),
			]),
		];
		const store = this.store;
		const reasons = new Set<ProcessReuseMissReason>();
		const changedDependencies = new Set<string>();
		const indeterminateReasons = new Set<string>();
		const borrowed = typeof request.validation?.readView === "function" ? undefined : request.validation?.readView;
		const validateAndLoad = async (
			certificate: ProcessProvenanceCertificate,
			validate: (
				evidence: DynamicDependencyCertificate,
				options?: ProvenanceValidationContext,
			) => Promise<DynamicDependencyValidation>,
			fromLive: boolean,
		): Promise<CompletedProcessPlan | undefined> => {
			signal.throwIfAborted();
			const acceptedTaints = fromLive ? liveAcceptedTaints : storeAcceptedTaints;
			metrics.candidateCertificates++;
			if (request.acceptProducer && !request.acceptProducer(certificate.producer)) {
				reasons.add("producer_guarantee_incompatible");
				return;
			}
			if (!certificateReplayable(certificate, acceptedTaints)) {
				reasons.add("certificate_tainted");
				return;
			}
			if (!contractCompatible(request.contract, certificate)) {
				reasons.add("observation_contract_incompatible");
				return;
			}
			metrics.eligibleCertificates++;
			const evidence = certificate.dependencyCertificate;
			if (!evidence.complete) {
				reasons.add("validation_indeterminate");
				indeterminateReasons.add("trace_incomplete");
				return;
			}
			let observation: DynamicDependencyValidation;
			if (!evidence.dependencies.length) {
				metrics.pathsetsValidated++;
				observation = {
					status: "valid",
					dependencies: Object.freeze([]),
					...(request.validation?.collectProofs ? { proofs: new Map<string, ValidatedPathProof>() } : {}),
					filesRead: 0,
					bytesRead: 0,
				};
			} else {
				metrics.pathsetsValidated++;
				const entry = this.staleWitnesses.get(certificate.id);
				observation = entry
					? await validate(
							{ complete: true, dependencies: [entry.witness], taints: evidence.taints },
							{ ...request.validation, collectProofs: false, acceptedTaints, signal, failFast: true },
						)
					: await validate(evidence, { ...request.validation, acceptedTaints, signal, failFast: true });
				metrics.filesRead += observation.filesRead;
				metrics.bytesRead += observation.bytesRead;
				if (entry && observation.status !== "stale") {
					this.staleWitnesses.delete(certificate.id);
					observation = await validate(evidence, { ...request.validation, acceptedTaints, signal, failFast: true });
					metrics.filesRead += observation.filesRead;
					metrics.bytesRead += observation.bytesRead;
				}
			}
			if (observation.status === "indeterminate") {
				reasons.add("validation_indeterminate");
				indeterminateReasons.add(observation.reason);
				return;
			}
			if (observation.status === "stale") {
				const failed = observation.staleDependency;
				if (failed) {
					this.staleWitnesses.delete(certificate.id);
					this.staleWitnesses.set(certificate.id, { witness: failed, taints: evidence.taints });
					while (this.staleWitnesses.size > this.store.limits.maxCertificates)
						this.staleWitnesses.delete(this.staleWitnesses.keys().next().value!);
				}
				for (const changed of observation.changed) changedDependencies.add(changed);
				reasons.add("dependency_changed");
				return;
			}
			const strongKey =
				isNormalizedCertificate(certificate) &&
				isNormalizedDependencyCertificate(evidence) &&
				weakKeySet.has(certificate.weakKey)
					? certificate.strongKey
					: processStrongKey(certificate.weakKey, {
							complete: true,
							dependencies: observation.dependencies,
							taints: [],
						});
			if (certificate.strongKey !== strongKey) {
				reasons.add("dependency_changed");
				return;
			}
			const validation: ValidatedProcessInputs = {
				status: "valid",
				strongKey,
				dependencies: observation.dependencies,
				...(observation.proofs ? { proofs: observation.proofs } : {}),
				filesRead: observation.filesRead,
				bytesRead: observation.bytesRead,
			};
			let artifacts: VerifiedArtifactClosure | undefined;
			try {
				artifacts = await this.store.loadArtifacts(
					certificate,
					signal,
					fromLive ? request.live?.artifacts?.get(certificate.id) : undefined,
				);
			} catch {
				reasons.add("artifact_unreadable");
				return;
			}
			if (signal.aborted) {
				await artifacts?.dispose();
				signal.throwIfAborted();
			}
			if (!artifacts) {
				reasons.add("artifact_missing");
				return;
			}
			metrics.artifactsLoaded += artifacts.artifacts;
			metrics.artifactBytesRead += artifacts.bytes;
			return {
				kind: "completed_replay",
				source: fromLive ? "live" : "l2",
				weakKey: certificate.weakKey,
				certificate,
				validation,
				artifacts,
				lookup: lookup(),
			};
		};
		const matched = await withDependencyValidationScope(
			{
				readView: request.validation?.readView,
				signal,
				sharedCache: request.validation?.sharedCache,
				cacheVersion: request.validation?.cacheVersion,
				cacheChanges: request.validation?.cacheChanges,
			},
			async (validate): Promise<CompletedProcessPlan | undefined> => {
				const checkedIds = new Set<Sha256Digest>(request.excludedCertificates);
				for (const cert of live) {
					if (checkedIds.has(cert.id)) continue;
					checkedIds.add(cert.id);
					const plan = await validateAndLoad(cert, validate, true);
					if (plan) {
						if (!cert.dependencyCertificate.dependencies.length) await borrowed?.verify();
						return plan;
					}
				}
				if (live.length && request.includeStore !== true) return undefined;
				const skipStaleId = async (id: Sha256Digest): Promise<boolean> => {
					const entry = this.staleWitnesses.get(id);
					if (!entry) return false;
					const obs = await validate(
						{ complete: true, dependencies: [entry.witness], taints: entry.taints },
						{ ...request.validation, collectProofs: false, acceptedTaints: storeAcceptedTaints, signal, failFast: true },
					);
					if (obs.status === "stale") {
						metrics.candidateCertificates++;
						metrics.eligibleCertificates++;
						metrics.pathsetsValidated++;
						metrics.filesRead += obs.filesRead;
						metrics.bytesRead += obs.bytesRead;
						for (const changed of obs.changed) changedDependencies.add(changed);
						reasons.add("dependency_changed");
						return true;
					}
					this.staleWitnesses.delete(id);
					return false;
				};
				for (const key of weakKeys) {
					if (!(await store.hasWeakKey(key, request.executablePath, signal))) continue;
					for await (const cert of store.candidatesByWeakKey(
						key,
						request.executablePath,
						checkedIds,
						signal,
						skipStaleId,
					)) {
						checkedIds.add(cert.id);
						const plan = await validateAndLoad(cert, validate, false);
						if (plan) {
							if (!cert.dependencyCertificate.dependencies.length) await borrowed?.verify();
							return plan;
						}
					}
				}
				return undefined;
			},
			async (plan) => {
				await plan?.artifacts.dispose();
			},
		).catch((error) => {
			signal.throwIfAborted();
			reasons.add("validation_indeterminate");
			indeterminateReasons.add(`validation_error:filesystem_view:${errorMessage(error)}`);
			return undefined;
		});
		if (matched) return matched;
		signal.throwIfAborted();
		return {
			kind: "miss",
			weakKey,
			reasons: Object.freeze(reasons.size ? [...reasons] : ["no_candidate_pathset"]),
			...(changedDependencies.size
				? {
						changedDependencies: Object.freeze([...changedDependencies].sort()),
					}
				: {}),
			...(indeterminateReasons.size
				? {
						indeterminateReasons: Object.freeze([...indeterminateReasons].sort()),
					}
				: {}),
			lookup: lookup(),
		};
	}
	/** Publish unmatched replayable executions so useful work survives branch discard. */
	async publishCompleted(
		certificate: ProcessProvenanceCertificate,
		acceptedTaints: readonly ProvenanceTaint[] = [],
	): Promise<boolean> {
		return certificateReplayable(certificate, acceptedTaints) && this.store.put(certificate);
	}
}
function contractCompatible(
	contract: ReplayObservationContract,
	certificate: ProcessProvenanceCertificate,
): boolean {
	return (
		contract.orderedJournal &&
		contract.transactionalEffects &&
		contract.sink === "buffered" &&
		certificate.result.replayProfile === "buffered_noninteractive"
	);
}
type OwnershipState =
	| { readonly kind: "unclaimed" }
	| { readonly kind: "children"; count: number; consumed: boolean }
	| {
			readonly kind: "whole";
			readonly apply: WeakRef<() => Promise<unknown>>;
			readonly result: Promise<unknown>;
			pending: boolean;
	  };
/** One-shot children and their enclosing branch share adoption authority. */
export class ProcessHandoffOwnership {
	private state: OwnershipState = { kind: "unclaimed" };
	private readonly observer?: WeakRef<(adoption: ExecutionOperationAdoption) => void>;
	private readonly scopeOwner?: WeakRef<(scope: ExecutionScope, salvage?: boolean) => boolean>;
	private readonly consumerObserver?: WeakRef<(count: number, activeWaiters: number, boostedWaiters: number) => void>;
	private readonly consumer?: ExecutionScope;
	private consumerCount = 0;
	private activeWaiters = 0;
	private boostedWaiters = 0;
	constructor(
		observer?: (adoption: ExecutionOperationAdoption) => void,
		acceptScope?: (scope: ExecutionScope, salvage?: boolean) => boolean,
		consumer?: ExecutionScope,
		onConsumerRefs?: (count: number, activeWaiters: number, boostedWaiters: number) => void,
	) {
		this.consumer = snapshotExecutionScope(consumer);
		if (observer) this.observer = new WeakRef(observer);
		if (acceptScope) this.scopeOwner = new WeakRef(acceptScope);
		if (onConsumerRefs) this.consumerObserver = new WeakRef(onConsumerRefs);
	}
	retainConsumer(options?: { readonly activeWait?: boolean; readonly boosted?: boolean }): () => void {
		const activeWait = options?.activeWait === true;
		const boosted = activeWait && options?.boosted === true;
		this.consumerCount++;
		if (activeWait) this.activeWaiters++;
		if (boosted) this.boostedWaiters++;
		this.consumerObserver?.deref()?.(this.consumerCount, this.activeWaiters, this.boostedWaiters);
		return releaseOnce(() => {
			this.consumerCount = Math.max(0, this.consumerCount - 1);
			if (activeWait) this.activeWaiters = Math.max(0, this.activeWaiters - 1);
			if (boosted) this.boostedWaiters = Math.max(0, this.boostedWaiters - 1);
			this.consumerObserver?.deref()?.(this.consumerCount, this.activeWaiters, this.boostedWaiters);
		});
	}
	/** A live owner may transfer this computation beyond its production turn; age grants no reuse authority. */
	acceptsScope(
		producer: ExecutionScope | undefined,
		consumer: ExecutionScope | undefined,
		salvage = false,
	): boolean {
		if (!producer || !consumer || producer.sessionID !== consumer.sessionID) return false;
		if (this.consumer) return sameScope(this.consumer, consumer) && this.consumer.callID === consumer.callID;
		return this.scopeOwner
			? this.scopeOwner.deref()?.(consumer, salvage) === true
			: sameScope(producer, consumer);
	}
	/** Observational only; a retained certificate must not keep an expired runtime alive. */
	adopted(adoption: ExecutionOperationAdoption): void {
		this.observer?.deref()?.(adoption);
	}
	get wholeClaimed(): boolean {
		return this.state.kind === "whole";
	}
	get pendingWhole(): Promise<unknown> | undefined {
		return this.state.kind === "whole" && this.state.pending ? this.state.result : undefined;
	}
	claimChild(): ((consumed: boolean) => void) | undefined {
		if (this.state.kind === "whole") return;
		const active =
			this.state.kind === "children"
				? this.state
				: (this.state = { kind: "children", count: 0, consumed: false });
		active.count++;
		const releaseConsumer = this.retainConsumer();
		return releaseOnce((consumed: boolean) => {
			active.count--;
			if (consumed) active.consumed = true;
			else if (active.count === 0 && !active.consumed && this.state === active)
				this.state = { kind: "unclaimed" };
			releaseConsumer();
		});
	}
	async commit<T>(apply: () => Promise<T>): Promise<T> {
		const previous = this.state;
		if (previous.kind === "whole" && previous.apply.deref() === apply)
			return previous.result as Promise<T>;
		if (previous.kind !== "unclaimed")
			throw effectCommitFailure(
				new Error(
					previous.kind === "children" && previous.consumed
						? "process execution was partially consumed"
						: "process execution was already claimed",
				),
				"recoverable",
			);
		const state: Extract<OwnershipState, { kind: "whole" }> = {
			kind: "whole",
			apply: new WeakRef(apply),
			pending: true,
			result: Promise.resolve()
				.then(apply)
				.catch((error) => {
					if (error instanceof EffectCommitFailure && error.disposition === "recoverable" && this.state === state)
						this.state = { kind: "unclaimed" };
					throw error;
				})
				.finally(() => {
					state.pending = false;
				}),
		};
		this.state = state;
		return state.result as Promise<T>;
	}
}
interface ProcessInputView {
	readonly root: string;
	readonly modified: (target: string) => boolean;
}
export interface ProcessWait {
	readonly inputs?: ProcessInputView;
	readonly signal: AbortSignal;
	/** Decline this consumer only. The producer and its eventual result stay available. */
	readonly decline: () => void;
}
export interface ProcessHandoff {
	/** The registry owns production; disposal revokes work as well as its lookup capability. */
	readonly signal: AbortSignal;
	readonly ownership: ProcessHandoffOwnership;
	readonly binding?: ProcessExecutionBinding;
	readonly computation?: TimelineInterval;
	readonly completion: Promise<void>;
	readonly scope: ExecutionScope | undefined;
	readonly startedAt: number;
	/** Advance owned work toward a result. False declines this join; true still needs a sealed, validated result. */
	readonly advance?: (wait?: ProcessWait) => Promise<boolean>;
}
/** In-memory capability for another isolated execution, never a proof of result equivalence. */
export interface ProcessExecutionBinding {
	readonly key: Sha256Digest;
	/** Latest completed native observation, or the owned result's execution time. */
	readonly executionMs: number;
	readonly scope: ExecutionScope;
	readonly outputs?: () => readonly { readonly path: string }[] | undefined;
	readonly available: boolean;
}
type HandoffResult = {
	readonly artifacts: VerifiedArtifactClosure;
	readonly candidate: ProcessProvenanceCertificate;
	readonly byteStreamCandidate?: ProcessProvenanceCertificate;
	readonly silentStderrCandidate?: ProcessProvenanceCertificate;
	readonly complete: boolean;
	readonly executionMs: number;
	readonly bytes: number;
	readonly computation: TimelineInterval;
};
type HandoffState =
	| { readonly status: "running"; interval?: "enclosing" | "independent"; advance?: ProcessHandoff["advance"] }
	| { readonly status: "completed"; readonly result: HandoffResult }
	| { readonly status: "closed" };
type HandoffRecord = ReturnType<ProcessHandoffRegistry["reserve"]>;
/** One capacity lease. A learned invocation can outlive its execution, never its session. */
interface ProcessResident {
	readonly executablePath: string;
	borrowers: number;
	binding?: ProcessExecutionBinding;
	work?: HandoffRecord;
}
function residentCertificate(resident?: ProcessResident) {
	const state = resident?.work?.state;
	return state?.status === "completed" ? state.result.candidate : undefined;
}
export type ProcessHandoffAcquisition<Plan> =
	| {
			readonly kind: "hit";
			readonly plan: Plan;
			readonly joined: boolean;
			readonly producer?: ProcessHandoff;
			readonly waiting?: readonly TimelineInterval[];
			readonly settle?: (consumed: boolean, forward?: boolean) => void;
	  }
	| {
			readonly kind: "work";
			readonly work: ProcessHandoff;
			readonly joined: boolean;
	  }
	| {
			readonly kind: "miss";
			readonly joined: boolean;
	  };
export type ProcessHandoffLookup<Plan> = (
	candidates?: readonly ProcessProvenanceCertificate[],
	excludedCertificates?: ReadonlySet<Sha256Digest>,
	artifacts?: ReadonlyMap<Sha256Digest, VerifiedArtifactClosure>,
	includeStore?: boolean,
) => Promise<Plan | undefined>;
interface HandoffKeys {
	readonly key: Sha256Digest;
	readonly aliasKey?: Sha256Digest;
	readonly silentStderrKey?: Sha256Digest;
	readonly scope?: ExecutionScope;
}
function lookupKeys({ key, aliasKey, silentStderrKey }: HandoffKeys) {
	return [...new Set([key, aliasKey, silentStderrKey].filter((k): k is Sha256Digest => Boolean(k)))];
}
interface PendingImage {
	readonly scope: ExecutionScope;
	readonly commandKey: string;
	readonly identify: () => HandoffKeys | undefined;
}
interface ProcessProducer {
	readonly ownership: ProcessHandoffOwnership;
	readonly executablePath: string;
	readonly commandKey?: string;
	readonly projectOutputs?: boolean;
	readonly advance?: ProcessHandoff["advance"];
}
interface AcquireOptions<Plan> extends HandoffKeys {
	readonly commandKey?: string;
	readonly signal?: AbortSignal;
	readonly lookup: ProcessHandoffLookup<Plan>;
	readonly join?: boolean | "exited" | (() => boolean | "exited");
	readonly boostedWait?: boolean | (() => boolean);
	readonly inputs?: ProcessInputView;
	readonly excludeHandoff?: (handoff: ProcessHandoff) => boolean;
	readonly onRetryAfterDelivery?: () => void;
	/** A negative lookup may request capacity. Only a producer that owns execution may become joinable. */
	readonly acquireExecution?: (changed: AbortSignal) => Promise<void>;
	readonly producer?: ProcessProducer;
}
/** Owns completed process evidence and pending producers. */
export class ProcessHandoffRegistry<Invocation = never> {
	private readonly residents = new Map<ProcessHandoff | ProcessResident, ProcessResident>();
	private readonly active = new WeakMap<ProcessHandoffOwnership, Set<HandoffRecord>>();
	private readonly byKey = new Map<Sha256Digest, Set<HandoffRecord>>();
	private readonly waiters = new Map<Sha256Digest, Set<() => void>>();
	private readonly byCommand = new Map<string, Set<(scope?: ExecutionScope, exitedOnly?: boolean) => void>>();
	private readonly invocations = new WeakMap<
		ProcessExecutionBinding,
		{
			readonly resident: ProcessResident;
			readonly value: Invocation;
			readonly bytes: number;
			executionMs: number;
		}
	>();
	private readonly store: ProvenanceCertificateStore;
	private maxCompleted: number;
	private maxRetainedBytes: number;
	readonly residentArtifacts = ArtifactReadView.residentPool();
	private retainedBytes = 0;
	private storedBytes = 0;
	private completedCount = 0;
	private readonly lifetime = new RuntimeLifecycleLane();
	constructor(store: ProvenanceCertificateStore, maxRetainedBytes: number) {
		this.store = store;
		this.maxCompleted = store.limits.maxCertificates;
		this.maxRetainedBytes = maxRetainedBytes;
	}
	configure(maxCompleted: number, maxRetainedBytes = this.maxRetainedBytes): void {
		this.maxCompleted = maxCompleted;
		this.maxRetainedBytes = maxRetainedBytes;
		this.trim();
	}
	/** Keep secrets only with their existing handoff owner; the returned capability contains no raw arguments. */
	bind(
		key: Sha256Digest,
		handoff: ProcessHandoff,
		invocation: Invocation,
	): ProcessExecutionBinding | undefined {
		const record = this.record(key, handoff);
		if (!record || record.state.status !== "completed" || !record.state.result.complete) return;
		if (!record.scope || record.binding || this.maxRetainedBytes <= 0) return;
		return this.retainBinding(key, record.resident, record.scope, immutableSnapshot(invocation), record.state.result.executionMs);
	}
	/** A completed native launch teaches preparation only; it has no result or adoption authority. */
	observe(
		key: Sha256Digest,
		executablePath: string,
		scope: ExecutionScope,
		invocation: Invocation,
		executionMs: number,
		_aliasKey?: Sha256Digest,
		handoff?: ProcessHandoff,
	): ProcessExecutionBinding | undefined {
		if (this.lifetime.sealed || !Number.isFinite(executionMs) || executionMs < 0 || this.maxRetainedBytes <= 0) return;
		const snapshot = immutableSnapshot(invocation);
		if (!isImmutableSnapshot(snapshot)) return;
		// A launched producer owns its version even when another version has identical arguments.
		const launched = handoff && this.record(key, handoff);
		if (launched?.state.status === "running" && !launched.binding && sameScope(launched.scope, scope) &&
			launched.executablePath === executablePath)
			return this.retainBinding(key, launched.resident, launched.scope!, snapshot, executionMs);
		for (const previous of this.residents.values())
			if (
				previous.binding?.key === key &&
				previous.binding.scope.sessionID === scope.sessionID &&
				!previous.work &&
				previous.executablePath === executablePath &&
				stableEqual(this.invocations.get(previous.binding)?.value, snapshot)
			) {
				this.invocations.get(previous.binding)!.executionMs = executionMs;
				return previous.binding;
			}
		const owner = snapshotExecutionScope(scope);
		return owner && this.retainBinding(key, { executablePath, borrowers: 0 }, owner, snapshot, executionMs);
	}
	private retainBinding(
		key: Sha256Digest,
		resident: ProcessResident,
		scope: ExecutionScope,
		value: Invocation,
		executionMs: number,
	): ProcessExecutionBinding | undefined {
		if (!isImmutableSnapshot(value)) return;
		const bytes = Buffer.byteLength(JSON.stringify(value));
		if (bytes > this.maxRetainedBytes) return;
		const owner = new WeakRef(this.invocations);
		const version = (): ProcessProvenanceCertificate | undefined => residentCertificate(owner.deref()?.get(binding)?.resident);
		const outputs = () => version()?.result.journal.filter(event => event.kind === "workspace");
		const binding: ProcessExecutionBinding = Object.freeze({
			key,
			get outputs() {
				return version()?.result.journal.some(event => event.kind === "workspace") ? outputs : undefined;
			},
			scope,
			get executionMs(): number {
				return owner.deref()?.get(this)?.executionMs ?? 0;
			},
			get available(): boolean {
				return owner.deref()?.has(this) ?? false;
			},
		});
		this.invocations.set(binding, { resident, value, bytes, executionMs });
		resident.binding = binding;
		this.retainedBytes += bytes;
		if (!resident.work) this.retain(resident);
		else this.trim();
		return this.invocations.has(binding) ? binding : undefined;
	}
	private projection(record: HandoffRecord, key: Sha256Digest, alias?: Sha256Digest, silent?: Sha256Digest) {
		if (record.state.status !== "completed") return;
		const { candidate, byteStreamCandidate, silentStderrCandidate } = record.state.result;
		if (record.key === key || candidate.weakKey === alias || candidate.weakKey === silent) return candidate;
		if (alias && byteStreamCandidate?.weakKey === alias) return byteStreamCandidate;
		if (silentStderrCandidate?.weakKey === silent) return silentStderrCandidate;
	}
	/** Results of `key` this session produced, newest first: what a run of it could still reuse, never an adoption. */
	results(key: Sha256Digest, scope: ExecutionScope): readonly ProcessProvenanceCertificate[] {
		return [...this.candidates(key)]
			.reverse()
			.flatMap((record) => {
				if (record.scope?.sessionID !== scope.sessionID) return [];
				const match = this.projection(record, key, key, key);
				return match ? [match] : [];
			});
	}
	bindings(scope: ExecutionScope): readonly ProcessExecutionBinding[] {
		return Object.freeze(
			[...this.residents.values()].flatMap((record) =>
				record.binding?.scope.sessionID === scope.sessionID ? [record.binding] : [],
			),
		);
	}
	/** Refresh evidence belongs to the issued version, never a later occupant of the same key. */
	bindingResult(binding: ProcessExecutionBinding, scope: ExecutionScope) {
		return scope.sessionID === binding.scope.sessionID ? residentCertificate(this.invocations.get(binding)?.resident) : undefined;
	}
	/** Copying a digest/descriptor cannot mint a capability. Revocation affects subsequent admissions. */
	resolveBinding(
		binding: ProcessExecutionBinding,
		scope: ExecutionScope | undefined,
	): Invocation | undefined {
		return binding.available && scope?.sessionID === binding.scope.sessionID
			? this.invocations.get(binding)?.value
			: undefined;
	}
	/** Conservative availability hint; scope, ownership and evidence still decide acquisition. */
	get hasResults(): boolean {
		for (const { work } of this.residents.values()) if (work) return true;
		return false;
	}
	/** Exact executable and command sets currently holding completed or exited-sealing in-memory entries. */
	completedFilter(): { readonly executables: ReadonlySet<string>; readonly commands?: ReadonlySet<string> } {
		const executables = new Set<string>();
		const commands = new Set<string>();
		let commandsComplete = true;
		for (const { work: record } of this.residents.values()) {
			if (!record || (record.state.status !== "completed" && !record.exited)) continue;
			executables.add(record.executablePath);
			if (commandsComplete) {
				if (record.commandKey) commands.add(record.commandKey);
				else commandsComplete = false;
			}
		}
		return { executables, ...(commandsComplete ? { commands } : {}) };
	}
	private matchesFilter(record: HandoffRecord | undefined, filter: boolean | "sealing"): boolean {
		if (!record) return false;
		if (!filter) return true;
		return record.state.status === "completed" || (filter === "sealing" && record.exited);
	}
	/** Retrieval hint for live records; `true` restricts to completed, `"sealing"` also includes exited sealing work. */
	mayHaveExecutable(executablePath: string, filter: boolean | "sealing" = false): boolean {
		return this.mayHaveCommand(undefined, executablePath, filter);
	}
	mayHaveAnyKey(keys: readonly Sha256Digest[], filter: boolean | "sealing" = false): boolean {
		for (const key of keys)
			for (const record of this.byKey.get(key) ?? [])
				if (this.matchesFilter(record, filter)) return true;
		return false;
	}
	mayHaveCommand(commandKey: string | undefined, executablePath: string, filter: boolean | "sealing" = false): boolean {
		for (const { work: record } of this.residents.values()) {
			if (record?.executablePath !== executablePath || !this.matchesFilter(record, filter)) continue;
			if (commandKey === undefined || !record.commandKey || record.commandKey === commandKey) return true;
		}
		return false;
	}
	/** Mark an in-flight handoff's OS process as exited so foreground consumers may promote its sealing without waiting on live execution. */
	markExited(work?: ProcessHandoff): void {
		const record = work && this.residents.get(work)?.work;
		if (!record || record.state.status !== "running" || record.exited) return;
		record.exited = true;
		this.wakeRecord(record);
	}
	/** The command index can only locate producers. Waiting requires their resolved process keys. */
	identify(work: ProcessHandoff) {
		const record = this.residents.get(work)?.work;
		if (!record || record.state.status !== "running") return;
		if (record.pending) {
			const keys = record.pending.identify();
			if (!keys || record.state.status !== "running") return;
			record.pending.remove();
			record.pending = undefined;
			this.index(record, keys);
		}
		if (record.key && record.commandKey)
			return { weakKey: record.key, aliasKey: record.aliasKey, commandKey: record.commandKey, work };
	}
	withdraw(work?: ProcessHandoff): undefined {
		const record = work && this.residents.get(work)?.work;
		if (record?.state.status === "running") this.remove(record.resident, !this.lifetime.sealed);
	}
	/** A lost receipt can leave independently started intervals. Never include the root in its own drain. */
	withdrawOwner(owner: ProcessHandoffOwnership, retain?: "independent") {
		const outputs: Promise<void>[] = [];
		for (const work of this.active.get(owner) ?? []) {
			if (work.state.status !== "running") continue;
			if (!retain || work.state.interval === "enclosing") this.withdraw(work);
			else if (work.state.interval === "independent") outputs.push(work.completion);
		}
		return outputs;
	}
	/** Pre-launch only. A newer, compatible producer may have appeared while this request prepared its execution. */
	yieldToSuccessor(work: ProcessHandoff): boolean {
		const record = this.residents.get(work)?.work;
		if (!record?.key || record.state.status !== "running") return false;
		let newer = false;
		for (const other of this.byKey.get(record.key) ?? []) {
			if (other === record) newer = true;
			else if (newer && other.key === record.key && other.ownership !== record.ownership &&
				other.ownership.acceptsScope(other.scope, record.scope, true)) {
				this.withdraw(record);
				return true;
			}
		}
		return false;
	}
	/** Defer a cold image until demand. The command can only request a full identity, never license a wait. */
	offer(command: string, resolve: (scope?: ExecutionScope, exitedOnly?: boolean) => boolean): () => void {
		if (this.lifetime.sealed) return () => {};
		const pending = this.byCommand.get(command) ?? new Set<(scope?: ExecutionScope, exitedOnly?: boolean) => void>();
		const withdraw = () => {
			if (pending.delete(probe) && !pending.size) this.byCommand.delete(command);
		};
		const probe = (scope?: ExecutionScope, exitedOnly?: boolean) => {
			try { if (resolve(scope, exitedOnly)) withdraw(); }
			catch { withdraw(); }
		};
		pending.add(probe);
		this.byCommand.set(command, pending);
		return withdraw;
	}
	/** Running capabilities are observable state; completion or withdrawal revokes even a borrowed callback. */
	observeRunning(
		key: Sha256Digest | undefined,
		handoff: ProcessHandoff,
		invoke: NonNullable<ProcessHandoff["advance"]>,
		interval?: Extract<HandoffState, { status: "running" }>["interval"],
	): () => void {
		const record = this.residents.get(handoff)?.work;
		const state = record?.state;
		if (!record || record.key !== key || state?.status !== "running") return () => {};
		const owned = (wait?: ProcessWait) =>
			record.state === state && state.advance === owned ? invoke(wait) : Promise.resolve(false);
		state.interval = interval;
		state.advance = owned;
		this.wakeRecord(record);
		return () => {
			if (state.advance === owned) {
				state.advance = undefined;
				this.wakeRecord(record);
			}
		};
	}
	/** Registration publishes lookup keys only. Joining and replay still require the consumer's contract and proof. */
	begin(request: HandoffKeys | PendingImage, producer: ProcessProducer): ProcessHandoff {
		const work = this.reserve(request, producer);
		if (producer.advance) this.observeRunning(work.key, work, producer.advance);
		return work;
	}
	async acquire<
		Plan extends {
			readonly certificate: ProcessProvenanceCertificate;
			readonly artifacts?: VerifiedArtifactClosure;
			readonly proof?: { close(): void };
			readonly source?: "live" | "l2";
		},
	>({ scope, producer, ...request }: AcquireOptions<Plan>): Promise<ProcessHandoffAcquisition<Plan>> {
		scope = snapshotExecutionScope(scope);
		const waits: {
			readonly handoff: HandoffRecord;
			readonly interval: TimelineInterval;
		}[] = [];
		const consideredIds = new Set<Sha256Digest>();
		let declined: Set<ProcessHandoff> | undefined;
		let changed = new AbortController();
		let historyChecked = false;
		let acquireExecution = request.acquireExecution;
		const wake = () => changed.abort();
		const watchKeys = lookupKeys(request);
		for (const watchKey of watchKeys) {
			const waiters = this.waiters.get(watchKey) ?? new Set<() => void>();
			waiters.add(wake);
			this.waiters.set(watchKey, waiters);
		}
		try {
			const command = request.commandKey ?? producer?.commandKey;
			while (!this.lifetime.sealed && !request.signal?.aborted) {
				// One subscription spans the lookup; a change invalidates only this pass's negative evidence.
				if (changed.signal.aborted) {
					changed = new AbortController();
					historyChecked = false;
					consideredIds.clear();
				}
				const stop = request.signal ? AbortSignal.any([changed.signal, request.signal]) : changed.signal;
				// A producer can start while a history lookup is suspended. Resolve on the miss pass, before reserving.
				const joinMode = !historyChecked ? false : typeof request.join === "function" ? request.join() : (request.join ?? true);
				if (joinMode && command)
					for (const resolve of this.byCommand.get(command) ?? []) resolve(scope, joinMode === "exited");
				const rawRecords =
					watchKeys.length === 1
						? this.candidates(request.key)
						: [...new Set(watchKeys.flatMap((k) => this.candidates(k)))];
				const records = rawRecords.filter((record) => !request.excludeHandoff?.(record));
				await using attempt = new LeaseScope();
				const priorExcluded = new Set(consideredIds);
				const liveBatch: ProcessProvenanceCertificate[] = [];
				const artifactsMap = new Map<Sha256Digest, VerifiedArtifactClosure>();
				const byCertId = new Map<
					Sha256Digest,
					{
						readonly record: HandoffRecord;
						readonly state: HandoffRecord["state"];
						readonly releaseClaim: () => void;
					}
				>();
				for (let idx = records.length - 1; idx >= 0; idx--) {
					const record = records[idx]!;
					const candidate = this.projection(record, request.key, request.aliasKey, request.silentStderrKey);
					if (!candidate || record.state.status !== "completed" || consideredIds.has(candidate.id)) continue;
					const releaseClaim = this.claim(record.resident);
					consideredIds.add(candidate.id);
					liveBatch.push(candidate);
					artifactsMap.set(candidate.id, record.state.result.artifacts);
					byCertId.set(candidate.id, { record, state: record.state, releaseClaim });
				}
				const releaseUnusedClaims = (keepId?: Sha256Digest) => {
					for (const [id, item] of byCertId) {
						if (id !== keepId) item.releaseClaim();
					}
				};
				attempt.defer(() => releaseUnusedClaims());
				if (liveBatch.length > 0 || !historyChecked) {
					const includeStore = !historyChecked;
					historyChecked = true;
					const plan = await request.lookup(
						liveBatch.length ? liveBatch : undefined,
						priorExcluded.size ? priorExcluded : undefined,
						liveBatch.length ? artifactsMap : undefined,
						includeStore,
					);
					if (!plan) continue;
					// A delivery may take ownership of the continuity proof before settling the artifact lease.
					const release = () => {
						plan.proof?.close();
						return plan.artifacts?.dispose();
					};
					attempt.defer(release);
					if (this.lifetime.sealed || request.signal?.aborted) break;
					const matched = plan.source === "l2" ? undefined : byCertId.get(plan.certificate.id);
					if (plan.source === "live" && !matched) continue;
					if (matched && (matched.record.state !== matched.state || !this.residents.has(matched.record)))
						continue;
					releaseUnusedClaims(matched?.record ? plan.certificate.id : undefined);
					const keepClaim = matched?.releaseClaim;
					attempt.move();
					return {
						kind: "hit",
						plan,
						joined: waits.length > 0,
						...(matched
							? {
									producer: matched.record,
									waiting: waits.filter((wait) => wait.handoff === matched.record).map((wait) => wait.interval),
								}
							: {}),
						settle: releaseOnce((consumed: boolean) => {
							if (consumed && matched) this.touch(matched.record.resident);
							void this.lifetime.track(
								Promise.resolve()
									.then(release)
									.catch(() => undefined)
									.finally(() => keepClaim?.()),
							);
						}),
					};
				}
				// Each producer advances independently; join any compatible in-flight producer bounded only by caller signal.
				const eligible = !joinMode
					? []
					: records.filter((record) => {
							if (declined?.has(record) || record.ownership === producer?.ownership) return false;
							if (!record.ownership.acceptsScope(record.scope, scope, true)) return false;
							if (joinMode === "exited") return record.state.status === "running" && record.exited;
							return record.state.status === "running" || (!producer && Boolean(record.ownership.pendingWhole));
						});
				if (!eligible.length) {
					if (!producer) break;
					if (request.onRetryAfterDelivery && waits.some(({ handoff }) =>
						handoff.delivered && handoff.key === request.key && sameScope(handoff.scope, scope),
					)) {
						request.onRetryAfterDelivery();
						request.signal?.throwIfAborted();
					}
					if (acquireExecution) {
						await acquireExecution(stop);
						if (!stop.aborted) acquireExecution = undefined;
						// Even a new running peer (with no result yet) can have appeared while awaiting admission.
						continue;
					}
					return {
						kind: "work",
						work: this.begin(producer.projectOutputs === false ? { key: request.key, scope } : { ...request, scope }, producer),
						joined: waits.length > 0,
					};
				}
				const boostedWait = typeof request.boostedWait === "function" ? request.boostedWait() : request.boostedWait === true;
				await Promise.allSettled(
					eligible.map(async (record) => {
						const releaseConsumer = record.ownership.retainConsumer({ activeWait: true, boosted: boostedWait });
						try {
							const running = record.state.status === "running";
							const startedAt = performance.now();
							const decline = () => {
								if (stop.aborted) return;
								(declined ??= new Set()).add(record);
								wake();
							};
							const ready = running
								? (record.advance?.({ inputs: request.inputs, signal: stop, decline }) ?? Promise.resolve(true)).then(
										(advanced) => advanced && record.completion.then(() => true),
									)
								: (record.ownership.pendingWhole?.then(
										() => true,
										() => true,
									) ?? new Promise<never>(() => {}));
							const advanced = await waitForCompletion(ready, stop);
							if (advanced.status === "completed" && !advanced.value) return decline();
							waits.push({
								handoff: record,
								interval: new TimelineInterval(startedAt, performance.now()),
							});
							changed.abort();
						} finally {
							releaseConsumer();
						}
					}),
				);
				if (!stop.aborted) break;
			}
			return { kind: "miss", joined: waits.length > 0 };
		} finally {
			for (const watchKey of watchKeys) {
				const waiters = this.waiters.get(watchKey);
				waiters?.delete(wake);
				if (waiters && !waiters.size) this.waiters.delete(watchKey);
			}
			changed.abort();
		}
	}
	/** A running refresh holds the same lease as a consumer of a sealed result. */
	borrowBinding(binding: ProcessExecutionBinding, scope?: ExecutionScope) {
		if (!this.resolveBinding(binding, scope)) throw new Error("process execution binding is unavailable in this scope");
		return { binding, [Symbol.dispose]: this.claim(this.invocations.get(binding)!.resident) };
	}
	private retain(resident: ProcessResident) {
		this.residents.set(resident, resident);
		this.completedCount++;
		this.trim();
	}
	private touch(resident: ProcessResident): void {
		const key = resident.work ?? resident;
		if (this.residents.delete(key)) this.residents.set(key, resident);
	}
	private claim(resident: ProcessResident) {
		resident.borrowers++;
		return releaseOnce(() => {
			resident.borrowers--;
			this.trim();
		});
	}
	/** Register the producer's retained versions; extending their lifetime into history is an explicit store operation. */
	async publish(
		key: Sha256Digest,
		handoff: ProcessHandoff,
		input: ProcessCertificateInput,
		computation?: TimelineInterval,
		source?: ArtifactSource,
		signal = handoff.signal,
		sealed?: ProcessProvenanceCertificate,
		byteStreamCandidate?: ProcessProvenanceCertificate,
		silentStderrCandidate?: ProcessProvenanceCertificate,
	): Promise<boolean> {
		return this.admitCompleted({
			key,
			handoff,
			executablePath: input.prototype.executablePath,
			input,
			computation: computation ?? new TimelineInterval(handoff.startedAt, performance.now()),
			source,
			signal,
			sealed,
			byteStreamCandidate,
			silentStderrCandidate,
		});
	}
	/** Complete a reservation or retain an independently proven result under its actual scope. */
	async admitCompleted(options: {
		readonly key: Sha256Digest;
		readonly handoff?: ProcessHandoff;
		readonly executablePath: string;
		readonly scope?: ExecutionScope;
		readonly input: ProcessCertificateInput;
		readonly computation: TimelineInterval;
		readonly commandKey?: string;
		readonly aliasKey?: Sha256Digest;
		readonly silentStderrKey?: Sha256Digest;
		readonly source?: ArtifactSource;
		readonly signal?: AbortSignal;
		readonly sealed?: ProcessProvenanceCertificate;
		readonly byteStreamCandidate?: ProcessProvenanceCertificate;
		readonly silentStderrCandidate?: ProcessProvenanceCertificate;
	}): Promise<boolean> {
		const { key, handoff, input, computation, scope, source } = options;
		if (handoff) {
			if (this.record(key, handoff)?.state.status !== "running")
				throw new Error("process handoff is no longer running");
		} else if (this.lifetime.sealed || options.signal?.aborted || !scope) return false;
		const signal = handoff && options.signal && options.signal !== handoff.signal
			? AbortSignal.any([handoff.signal, options.signal])
			: handoff?.signal ?? options.signal;
		const decline = () => {
			if (handoff) this.complete(key, handoff);
			return false;
		};
		if (!certificateReplayable(input, speculativeConfig().processReuse.replayAcceptedTaints)) return decline();
		const candidate = options.sealed ?? sealProcessCertificate({
			...input,
			result: {
				...input.result,
				computation: input.result.computation ?? TimelineInterval.serialize(computation),
			},
		});
		const metadata = Buffer.byteLength(JSON.stringify(candidate));
		if (metadata > this.maxRetainedBytes) return decline();
		const artifacts = await this.store.loadArtifacts(referencedArtifacts(candidate), signal, source, this.residentArtifacts);
		if (!artifacts) return decline();
		const bytes = metadata + artifacts.memoryBytes;
		if (bytes > this.maxRetainedBytes || this.lifetime.sealed || signal?.aborted) {
			await artifacts.dispose();
			return decline();
		}
		const record = handoff ?? this.begin(options, {
			executablePath: options.executablePath, ownership: new ProcessHandoffOwnership(), commandKey: options.commandKey,
		});
		if (this.complete(key, record, {
			artifacts,
			bytes,
			computation,
			candidate,
			byteStreamCandidate: options.byteStreamCandidate,
			silentStderrCandidate: options.silentStderrCandidate,
			complete: candidate.dependencyCertificate.complete,
			executionMs: candidate.result.observedProcessMs ?? 0,
		})) return true;
		await artifacts.dispose();
		if (handoff) throw new Error("process handoff has no complete owned result");
		return false;
	}
	/** Delivery closes a demand, never grants replay authority. */
	delivered(handoff: ProcessHandoff): void {
		const record = this.residents.get(handoff)?.work;
		if (record) record.delivered = true;
	}
	complete(key: Sha256Digest, handoff: ProcessHandoff, result?: HandoffResult): boolean {
		const record = this.record(key, handoff);
		if (!record || record.state.status !== "running") return false;
		if (!record.scope || !result) {
			this.remove(record.resident, !this.lifetime.sealed);
			if (result) void this.lifetime.release(result.artifacts);
			return true;
		}
		this.account(result, 1);
		record.state = { status: "completed", result };
		// Replace provisional output aliases with the keys justified by the sealed result.
		this.index(record, {
			key,
			aliasKey: result.byteStreamCandidate?.weakKey ?? result.candidate.weakKey,
			silentStderrKey: result.silentStderrCandidate?.weakKey,
		});
		// A long producer first becomes evictable at completion, not when it was reserved.
		this.touch(record.resident);
		this.completedCount++;
		record.settle();
		this.wakeRecord(record);
		this.trim();
		return true;
	}
	clearCompleted(): void {
		for (const slot of this.residents.values()) if (slot.work?.state.status !== "running") this.remove(slot);
	}
	retireCommand(commandKey: string): void {
		for (const slot of this.residents.values()) {
			const record = slot.work;
			if (record?.commandKey !== commandKey) continue;
			if (record.state.status === "completed" && !slot.borrowers) this.remove(slot);
			else this.wakeRecord(record);
		}
	}
	dispose(): Promise<void> {
		if (this.lifetime.sealed) return this.lifetime.dispose();
		const closing = this.lifetime.dispose();
		this.byCommand.clear();
		for (const key of this.waiters.keys()) this.wake(key);
		for (const slot of this.residents.values()) {
			if (slot.work?.state.status === "running") slot.work.controller.abort(new Error("process handoff disposed"));
			this.remove(slot);
		}
		return closing;
	}
	private reserve(request: HandoffKeys | PendingImage, producer: ProcessProducer) {
		if (this.lifetime.sealed) throw new Error("process handoff registry is disposed");
		const { promise: completion, resolve: settle } = Promise.withResolvers<void>();
		const controller: AbortController = new AbortController();
		const resident: ProcessResident = { borrowers: 0, executablePath: producer.executablePath };
		const active = this.active.get(producer.ownership) ?? new Set<HandoffRecord>();
		this.active.set(producer.ownership, active);
		const record = {
			key: undefined as Sha256Digest | undefined,
			aliasKey: undefined as Sha256Digest | undefined,
			keys: [] as Sha256Digest[],
			pending: undefined as { identify: PendingImage["identify"]; remove: () => void } | undefined,
			completion,
			executablePath: producer.executablePath,
			commandKey: "identify" in request ? request.commandKey : producer.commandKey,
			scope: snapshotExecutionScope(request.scope),
			ownership: producer.ownership,
			settle: () => { active.delete(record); settle(); },
			startedAt: performance.now(),
			state: { status: "running" } as HandoffState,
			controller,
			signal: controller.signal as AbortSignal,
			delivered: false,
			exited: false,
			resident,
			get binding() { return resident.binding; },
			get advance(): ProcessHandoff["advance"] {
				return record.state.status === "running" ? record.state.advance : undefined;
			},
			get computation(): TimelineInterval | undefined {
				return record.state.status === "completed" ? record.state.result.computation : undefined;
			},
		};
		active.add(record);
		resident.work = record;
		this.residents.set(record, resident);
		if ("identify" in request) {
			const remove = this.offer(request.commandKey, (scope, exitedOnly) =>
				(!exitedOnly || record.exited) && record.ownership.acceptsScope(record.scope, scope, true) && !!this.identify(record));
			record.pending = { identify: request.identify, remove };
		} else this.index(record, request);
		return record;
	}
	private index(record: HandoffRecord, keys: HandoffKeys) {
		const previous = record.keys;
		record.key = keys.key;
		record.aliasKey = keys.aliasKey !== keys.key ? keys.aliasKey : undefined;
		record.keys = lookupKeys(keys);
		for (const key of previous) if (!record.keys.includes(key)) {
			this.unindexKey(key, record);
			this.wake(key);
		}
		for (const key of record.keys) this.indexKey(key, record);
	}
	private indexKey(key: Sha256Digest, record: HandoffRecord): void {
		let set = this.byKey.get(key);
		if (!set) this.byKey.set(key, (set = new Set()));
		set.add(record);
	}
	private unindexKey(key: Sha256Digest, record: HandoffRecord): void {
		const set = this.byKey.get(key);
		if (!set) return;
		set.delete(record);
		if (!set.size) this.byKey.delete(key);
	}
	private record(key: Sha256Digest, handoff: ProcessHandoff): HandoffRecord | undefined {
		const record = this.residents.get(handoff)?.work;
		return record?.key === key ? record : undefined;
	}
	/** Queries index existing executions; publication and release never create another lifetime. */
	private candidates(key: Sha256Digest): readonly HandoffRecord[] {
		const records = this.byKey.get(key);
		return records ? [...records] : [];
	}
	private wake(key: Sha256Digest): void {
		for (const waiter of this.waiters.get(key) ?? []) waiter();
	}
	private wakeRecord(record: HandoffRecord): void {
		for (const key of record.keys) this.wake(key);
	}
	private account(result: HandoffResult, change: 1 | -1) {
		const shared = this.residentArtifacts.shared(result.artifacts, change);
		this.retainedBytes += change * (result.bytes - shared.memory);
		this.storedBytes += change * (result.artifacts.bytes - shared.storage);
	}
	private remove(slot: ProcessResident, keepBinding = false): void {
		const record = slot.work;
		if (!this.residents.delete(record ?? slot)) return;
		if (record?.state.status !== "running") this.completedCount--;
		if (record) {
			const { state } = record;
			record.state = { status: "closed" };
			if (state.status === "running") record.settle();
			if (state.status === "completed") {
				this.account(state.result, -1);
				void this.lifetime.release(state.result.artifacts);
			}
			record.pending?.remove();
			record.pending = undefined;
			for (const key of record.keys) this.unindexKey(key, record);
			this.wakeRecord(record);
			slot.work = undefined;
		}
		if (!slot.binding) return;
		if (keepBinding) return this.retain(slot);
		this.retainedBytes -= this.invocations.get(slot.binding)!.bytes;
		this.invocations.delete(slot.binding);
		slot.binding = undefined;
	}
	fits(entries: number, bytes: number) {
		return entries <= this.maxCompleted && bytes <= this.maxRetainedBytes;
	}
	private trim(): void {
		for (const slot of this.residents.values()) {
			if (this.fits(this.completedCount, this.retainedBytes) && this.storedBytes <= this.store.limits.maxBytes) break;
			if (!slot.borrowers && slot.work?.state.status !== "running") this.remove(slot);
		}
	}
}
export function sameScope(left: ExecutionScope | undefined, right: ExecutionScope | undefined): boolean {
	return Boolean(left && right && left.sessionID === right.sessionID && left.turnID === right.turnID);
}
/** Provenance, planning, and content-addressed storage without any Pi host dependency. */
export {
	certificateReplayable,
	createExecPrototype,
	dependencyPathsetKey,
	parseProcessCertificate,
	processStrongKey,
	processWeakKey,
	referencedArtifacts,
	sealProcessCertificate,
	type ArtifactReference,
	type DependencyRole,
	type DynamicDependency,
	type DynamicDependencyCertificate,
	type ExecPrototype,
	type ExitOutcome,
	type InheritedFileDescriptor,
	type OrderedEffectEvent,
	type ProcessProducerProof,
	type ProcessPrototypeInput,
	type ProcessProvenanceCertificate,
	type ProcessResultRecord,
	type ProvenanceTaint,
	type SemanticEnvironmentEntry,
	type WorkspaceEffectState,
} from "./provenance-certificate.ts";
export { digestObject, isSha256Digest, sha256Digest, type Sha256Digest } from "./primitives.ts";
export * from "./reuse-store.ts";

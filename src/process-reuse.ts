import { lstatSync, realpathSync, type BigIntStats } from "node:fs";
import path from "node:path";
import { speculativeConfig } from "./config-schema.ts";
import type { ComputationLease, ExecutionScope } from "./execution-world.ts";
import { EffectCommitFailure, effectCommitFailure, snapshotExecutionScope } from "./execution-world.ts";
import {
	isFileLockHeldSync,
	readOccupiedHostPortsSync,
	type CapturedBindingNode as ValidatedBindingNode,
	type CapturedPathProof as ValidatedPathProof,
} from "./linux-held-exec.ts";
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
	isForegroundPriority,
	releaseOnce,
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
	collectDependencyBundleNodes,
	dependencyContinuityStrength,
	dynamicDependencyIdentity,
	hostBundleOf,
	isNormalizedCertificate,
	isNormalizedDependencyCertificate,
	processStrongKey,
	referencedArtifacts,
	sealProcessCertificate,
	serializedCompactCertificateJson,
	type DependencyBundle,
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
	/** Return a proven SHA-256 content digest for an unmodified baseline file (symmetric across ThinkFS and OverlayFS). */
	readonly baselineDigest?: (physicalPath: string, stat: BigIntStats, logicalPath: string) => Sha256Digest | undefined;
	/** Record a verified SHA-256 content digest for an unmodified baseline file into its generation cache. */
	readonly rememberBaselineDigest?: (physicalPath: string, stat: BigIntStats, digest: Sha256Digest) => void;
	/** Return true when a logical path resolves directly to the unshadowed host filesystem with no sandbox projection. */
	readonly isDirectHostPath?: (logicalPath: string) => boolean;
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
export interface CachedValidatedBundle {
	readonly ownProofs: ReadonlyMap<string, ValidatedPathProof>;
	readonly inodeKeys: readonly string[];
	readonly children: readonly Sha256Digest[];
}
export interface SharedValidationCache {
	version?: bigint;
	syncStats: Map<string, CachedSyncStat | null>;
	observed: Map<string, CachedObservedDependency>;
	listSource?: FilesystemReadView;
	list?: ReturnType<typeof sharedWalk<Promise<Awaited<ReturnType<typeof captureFilesystemEntry>>>, string>>;
	inodes: Map<string, { readonly dev: bigint; readonly ino: bigint; contents: boolean; atime: boolean }>;
	depsByInode: Map<string, { readonly stats: Set<string>; readonly observed: Set<string> }>;
	validatedBundles: Map<Sha256Digest, CachedValidatedBundle>;
	bundlesByInode: Map<string, Set<Sha256Digest>>;
	parentBundlesByChild: Map<Sha256Digest, Set<Sha256Digest>>;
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
		validatedBundles: new Map(),
		bundlesByInode: new Map(),
		parentBundlesByChild: new Map(),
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
	cache.validatedBundles.clear();
	cache.bundlesByInode.clear();
	cache.parentBundlesByChild.clear();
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
									const affectedBundles = cache.bundlesByInode.get(inodeKey);
									if (affectedBundles) {
										const queue = [...affectedBundles];
										cache.bundlesByInode.delete(inodeKey);
										for (let qi = 0; qi < queue.length; qi++) {
											const bundleId = queue[qi]!;
											const removed = cache.validatedBundles.get(bundleId);
											if (!removed) continue;
											cache.validatedBundles.delete(bundleId);
											for (const other of removed.inodeKeys)
												if (other !== inodeKey) cache.bundlesByInode.get(other)?.delete(bundleId);
											for (const childId of removed.children) {
												const parents = cache.parentBundlesByChild.get(childId);
												if (parents) {
													parents.delete(bundleId);
													if (!parents.size) cache.parentBundlesByChild.delete(childId);
												}
											}
											const parents = cache.parentBundlesByChild.get(bundleId);
											if (parents) {
												for (const parentId of parents) queue.push(parentId);
												cache.parentBundlesByChild.delete(bundleId);
											}
										}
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
	if (context.sharedCache) {
		return withDependencyValidationScope(context, (check) => check(certificate, context)).catch((error) => {
			context.signal?.throwIfAborted();
			return indeterminate(`validation_error:filesystem_view:${errorMessage(error)}`);
		});
	}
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
	const changed: string[] = [];
	const expectations = certificate.dependencies;
	// Names missing from one directory, or its own entries, share one listing of it within a validation.
	const readView = (target: string) =>
		(typeof context.readView === "function" ? context.readView(target) : borrowed) ?? source;
	const list = scope?.list ?? sharedWalk((target) => captureFilesystemEntry(target, "directory", readView(target)));
	const checks = new Array<DynamicDependency | string | undefined>(expectations.length);
	const checked = scope ? new Uint8Array(expectations.length) : undefined;
	const obsKeys = scope ? new Array<string | undefined>(expectations.length) : undefined;
	const obsKeyAt = (i: number) => (obsKeys![i] ??= dependencyObservationKey(expectations[i]!));
	const fallbackIndices: number[] = [];
	const maxBytesLimit = context.maxFileBytes ?? Infinity;
	const maxBytes = Number.isFinite(maxBytesLimit) ? Math.max(0, maxBytesLimit) : Infinity;
	const sharedCacheConsistent = () =>
		!scope?.sharedCache ||
		(scope.sharedCache.version === scope.cacheVersion &&
			scope.sharedCache.observed === scope.observed &&
			scope.sharedCache.syncStats === scope.syncStats);
	const directHost = context.isDirectHostPath;
	const isDirectHostTarget = (logicalPath: string, physicalPath: string) =>
		!directHost || (directHost(logicalPath) && physicalPath === path.resolve(logicalPath));
	const bundle = hostBundleOf(certificate);
	const canUseBundleCache = Boolean(
		bundle?.size &&
		scope?.sharedCache &&
		sharedCacheConsistent() &&
		!Number.isFinite(maxBytes) &&
		(directHost
			? true
			: !context.resolvePath &&
				!context.projectMetadata &&
				!context.liveSourceIdentity &&
				typeof context.readView !== "function"),
	);
	const nodeDirectHostMemo = new Map<Sha256Digest, boolean>();
	const nodeAllDirectHost = (node: DependencyBundle): boolean => {
		if (!directHost) return true;
		const cached = nodeDirectHostMemo.get(node.id);
		if (cached !== undefined) return cached;
		const ok =
			node.ownDependencies.every((dep) => directHost(dep.path)) &&
			node.children.every((child) => nodeAllDirectHost(child));
		nodeDirectHostMemo.set(node.id, ok);
		return ok;
	};
	const syncStats = sharedCacheConsistent()
		? (scope?.syncStats ?? new Map<string, CachedSyncStat | null>())
		: new Map<string, CachedSyncStat | null>();
	const validatedProofs = context.collectProofs ? new Map<string, ValidatedPathProof>() : undefined;
	let proofConflictReason: string | undefined;
	const needProofFor = (shareable: boolean) => Boolean(validatedProofs || (scope?.sharedCache && shareable));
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
		if (directHost && (!physicalPath || !isDirectHostTarget(expected.path, physicalPath))) return;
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
		shareable: boolean,
	) => {
		const logicalPath = expected.path;
		const atime = expected.kind === "metadata" && (!expected.fields || expected.fields.includes("atimeNs"));
		const statKey = scope?.sharedCache
			? `${follow ? 1 : 0}\0${atime ? 1 : 0}\0${physicalPath}`
			: `${follow ? 1 : 0}\0${physicalPath}`;
		const cached = shareable ? syncStats.get(statKey) : undefined;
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
			const proof = needProofFor(shareable)
				? buildObjectProof(physicalPath, observed.stat, follow, observed.resolvedPath)
				: undefined;
			if (shareable && sharedCacheConsistent()) {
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
				if (shareable && sharedCacheConsistent()) {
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
		const shareable = isDirectHostTarget(expected.path, physicalPath);
		const needProof = needProofFor(shareable);
		const follow = expected.kind === "metadata" ? expected.followSymlinks : false;
		const st = readStatSync(view, physicalPath, expected, follow, shareable);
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
			const cached = cachedCapture(st.stat, physicalPath);
			const contentDigest = cached
				? (`sha256:${cached.hash}` as Sha256Digest)
				: context.baselineDigest?.(physicalPath, st.stat, expected.path);
			if (!contentDigest) return undefined;
			const proof = withSyncProof(false);
			const identityStat = sourceIdentity ?? st.stat;
			return {
				physicalPath,
				proof,
				value: {
					kind: "file",
					path: expected.path,
					role: expected.role,
					contentDigest,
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
	if (canUseBundleCache) {
		const cache = scope!.sharedCache!;
		const hitIdentities = new Set<string>();
		const recordSubtreeHit = (node: DependencyBundle) => {
			if (validatedProofs) {
				const entry = cache.validatedBundles.get(node.id);
				if (entry) for (const [targetPath, proof] of entry.ownProofs) recordValidatedProof(targetPath, proof);
			}
			for (const id of node.ownIdentities) hitIdentities.add(id);
			for (const child of node.children) recordSubtreeHit(child);
		};
		const visitHit = (node: DependencyBundle) => {
			if (cache.validatedBundles.has(node.id) && nodeAllDirectHost(node)) {
				recordSubtreeHit(node);
				return;
			}
			for (const child of node.children) visitHit(child);
		};
		visitHit(bundle!);
		if (hitIdentities.size) {
			for (let i = 0; i < expectations.length; i++) {
				const expected = expectations[i]!;
				if (hitIdentities.has(dynamicDependencyIdentity(expected))) {
					checked![i] = 1;
					checks[i] = expected;
				}
			}
		}
	}
	if (scope && sharedCacheConsistent() && scope.observed.size) {
		for (let i = 0; i < expectations.length; i++) {
			if (checked![i]) continue;
			const expected = expectations[i]!;
			if (directHost && expected.kind !== "free_port" && !directHost(expected.path)) continue;
			const entry = scope.observed.get(obsKeyAt(i));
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
		if (scope) recordObserved(obsKeyAt(i), expected, fast.value, fast.physicalPath, fast.proof);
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
						const shareable = expected.kind !== "free_port" && isDirectHostTarget(expected.path, physicalPath);
						const needProof = needProofFor(shareable);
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
									baselineDigest: context.baselineDigest,
									rememberBaselineDigest: context.rememberBaselineDigest,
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
				if (scope && !context.signal?.aborted) recordObserved(obsKeyAt(index), expected, result, physicalPath, capturedProof);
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
		if (!matchesExpected(observed, expected)) {
			firstStale ??= { expected, observed };
			changed.push(expected.path);
		}
	}
	if (!scope) await borrowed?.verify();
	if (!changed.length && proofConflictReason) {
		return { status: "indeterminate", reason: proofConflictReason, ...metrics() };
	}
	if (!changed.length && canUseBundleCache && sharedCacheConsistent()) {
		const cache = scope!.sharedCache!;
		const populateNode = (node: DependencyBundle): boolean => {
			if (cache.validatedBundles.has(node.id)) return true;
			let childrenOk = true;
			for (const child of node.children) {
				if (!populateNode(child)) childrenOk = false;
			}
			if (!childrenOk || (directHost && !node.ownDependencies.every((dep) => directHost(dep.path)))) return false;
			const ownProofs = new Map<string, ValidatedPathProof>();
			const inodeSet = new Set<string>();
			for (const dep of node.ownDependencies) {
				const obsKey = dependencyObservationKey(dep);
				if (cache.ephemeralObserved.has(obsKey)) return false;
				const entry = scope!.observed.get(obsKey);
				if (!entry?.physicalPath || entry.proof?.kind !== "object") return false;
				const norm = path.resolve(entry.physicalPath);
				const merged = mergePathProof(ownProofs.get(norm), entry.proof);
				if (!merged) return false;
				ownProofs.set(norm, merged);
				for (const chain of [entry.proof.chain, entry.proof.resolvedChain]) {
					if (!chain) continue;
					for (const bindNode of chain) {
						const inodeKey = `${bindNode.dev}:${bindNode.ino}`;
						if (!cache.inodes.has(inodeKey)) return false;
						inodeSet.add(inodeKey);
					}
				}
			}
			if (!inodeSet.size && !node.children.length) return false;
			const inodeKeys = [...inodeSet];
			const childIds = node.children.map((child) => child.id);
			cache.validatedBundles.set(node.id, { ownProofs, inodeKeys, children: childIds });
			for (const inodeKey of inodeKeys) {
				let set = cache.bundlesByInode.get(inodeKey);
				if (!set) cache.bundlesByInode.set(inodeKey, (set = new Set()));
				set.add(node.id);
			}
			for (const childId of childIds) {
				let parents = cache.parentBundlesByChild.get(childId);
				if (!parents) cache.parentBundlesByChild.set(childId, (parents = new Set()));
				parents.add(node.id);
			}
			return true;
		};
		populateNode(bundle!);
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
		...metrics(),
	};
}
export function describeStaleDependency(
	expected: DynamicDependency,
	observed?: DynamicDependency,
	stage?: string,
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
	return `${expected.path} [kind=${expected.kind} mode=${mode}${fields}${stage ? ` stage=${stage}` : ""} mismatch=${mismatch}]`;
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
	return info.isFile() && !isFileLockHeldSync(info, exclusive) ? { kind: "lock", path: logicalPath, exclusive } : undefined;
}
async function readOccupiedHostPorts(): Promise<ReadonlySet<number>> {
	return readOccupiedHostPortsSync();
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
		readonly baselineDigest?: ProvenanceValidationContext["baselineDigest"];
		readonly rememberBaselineDigest?: ProvenanceValidationContext["rememberBaselineDigest"];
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
		const borrowedDigest =
			stat.isFile() && Number(stat.size) <= maxBytes
				? options.baselineDigest?.(physicalPath, stat, logicalPath)
				: undefined;
		let contentStat: BigIntStats;
		let contentDigest: Sha256Digest;
		let bytesRead = 0;
		let filesRead = 0;
		if (borrowedDigest) {
			contentStat = stat;
			contentDigest = borrowedDigest;
		} else {
			const content = await captureFileDigest(
				physicalPath,
				maxBytes,
				options.signal,
				true,
				view,
				stat,
			);
			contentStat = content.stat;
			contentDigest = `sha256:${content.hash}`;
			bytesRead = content.shared ? 0 : content.bytesRead;
			filesRead = content.shared ? 0 : 1;
			options.rememberBaselineDigest?.(physicalPath, contentStat, contentDigest);
		}
		options.onStat?.(physicalPath, contentStat, false);
		const identityStat = options.liveSourceIdentity?.(physicalPath, contentStat) ?? contentStat;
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
				contentDigest,
				...(options.includeMetadata ? { metadataDigest: filesystemMetadataDigest(identityStat) } : {}),
				...(aliases ? { aliases } : {}),
			},
			bytesRead,
			filesRead,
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
		const checkStaleWitness = async (
			id: Sha256Digest,
			acceptedTaints: readonly ProvenanceTaint[],
			validate: (
				evidence: DynamicDependencyCertificate,
				options?: ProvenanceValidationContext,
			) => Promise<DynamicDependencyValidation>,
			taintsOverride?: readonly ProvenanceTaint[],
		): Promise<boolean> => {
			const entry = this.staleWitnesses.get(id);
			if (!entry) return false;
			const obs = await validate(
				{ complete: true, dependencies: [entry.witness], taints: taintsOverride ?? entry.taints },
				{ ...request.validation, collectProofs: false, acceptedTaints, signal, failFast: true },
			);
			metrics.filesRead += obs.filesRead;
			metrics.bytesRead += obs.bytesRead;
			if (obs.status === "stale") {
				for (const changed of obs.changed) changedDependencies.add(changed);
				reasons.add("dependency_changed");
				return true;
			}
			this.staleWitnesses.delete(id);
			return false;
		};
		const contractOk =
			request.contract.orderedJournal &&
			request.contract.transactionalEffects &&
			request.contract.sink === "buffered";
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
			if (!contractOk || certificate.result.replayProfile !== "buffered_noninteractive") {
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
					...(request.validation?.collectProofs ? { proofs: new Map<string, ValidatedPathProof>() } : {}),
					filesRead: 0,
					bytesRead: 0,
				};
			} else {
				metrics.pathsetsValidated++;
				if (await checkStaleWitness(certificate.id, acceptedTaints, validate, evidence.taints)) return;
				observation = await validate(evidence, { ...request.validation, acceptedTaints, signal, failFast: true });
				metrics.filesRead += observation.filesRead;
				metrics.bytesRead += observation.bytesRead;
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
			if (
				!(isNormalizedCertificate(certificate) && isNormalizedDependencyCertificate(evidence)) &&
				certificate.strongKey !== processStrongKey(certificate.weakKey, evidence)
			) {
				reasons.add("dependency_changed");
				return;
			}
			const validation: ValidatedProcessInputs = {
				status: "valid",
				strongKey: certificate.strongKey,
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
					if (!(await checkStaleWitness(id, storeAcceptedTaints, validate))) return false;
					metrics.candidateCertificates++;
					metrics.eligibleCertificates++;
					metrics.pathsetsValidated++;
					return true;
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
type OwnershipState =
	| { readonly kind: "unclaimed" }
	| {
			readonly kind: "whole";
			readonly apply: WeakRef<() => Promise<unknown>>;
			readonly result: Promise<unknown>;
	  };
/** One-shot children and their enclosing branch share adoption authority. */
export class ProcessHandoffOwnership {
	private state: OwnershipState = { kind: "unclaimed" };
	private readonly scopeOwner?: WeakRef<(scope: ExecutionScope, salvage?: boolean) => boolean>;
	private readonly lease?: WeakRef<ComputationLease>;
	constructor(
		acceptScope?: (scope: ExecutionScope, salvage?: boolean) => boolean,
		lease?: ComputationLease,
	) {
		if (acceptScope) this.scopeOwner = new WeakRef(acceptScope);
		if (lease) this.lease = new WeakRef(lease);
	}
	retainConsumer(options?: { readonly boosted?: boolean; readonly signal?: AbortSignal }): () => void {
		return this.lease?.deref()?.retain(options) ?? (() => {});
	}
	onBoost(fn: (boosted: boolean) => void): () => void {
		return this.lease?.deref()?.onBoost(fn) ?? (() => {});
	}
	/** A live owner may transfer this computation beyond its production turn; age grants no reuse authority. */
	acceptsScope(
		producer: ExecutionScope | undefined,
		consumer: ExecutionScope | undefined,
		salvage = false,
	): boolean {
		if (!producer || !consumer || producer.sessionID !== consumer.sessionID) return false;
		return this.scopeOwner
			? this.scopeOwner.deref()?.(consumer, salvage) === true
			: sameScope(producer, consumer);
	}
	get wholeClaimed(): boolean {
		return this.state.kind === "whole";
	}
	async commit<T>(apply: () => Promise<T>): Promise<T> {
		const previous = this.state;
		if (previous.kind === "whole" && previous.apply.deref() === apply)
			return previous.result as Promise<T>;
		if (previous.kind !== "unclaimed")
			throw effectCommitFailure(new Error("process execution was already claimed"), "recoverable");
		const state: Extract<OwnershipState, { kind: "whole" }> = {
			kind: "whole",
			apply: new WeakRef(apply),
			result: Promise.resolve()
				.then(apply)
				.catch((error) => {
					if (error instanceof EffectCommitFailure && error.disposition === "recoverable" && this.state === state)
						this.state = { kind: "unclaimed" };
					throw error;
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
	readonly computation?: TimelineInterval;
	readonly completion: Promise<void>;
	readonly scope: ExecutionScope | undefined;
	readonly startedAt: number;
	/** Advance owned work toward a result. False declines this join; true still needs a sealed, validated result. */
	readonly advance?: (wait?: ProcessWait) => Promise<boolean>;
}
type HandoffResult = {
	readonly artifacts: VerifiedArtifactClosure;
	readonly candidate: ProcessProvenanceCertificate;
	readonly bytes: number;
	readonly computation: TimelineInterval;
};
type HandoffState =
	| { readonly status: "running"; interval?: "enclosing" | "independent"; advance?: ProcessHandoff["advance"] }
	| { readonly status: "completed"; readonly result: HandoffResult }
	| { readonly status: "closed" };
type HandoffRecord = ReturnType<ProcessHandoffRegistry["reserve"]>;
export type ProcessHandoffAcquisition<Plan> =
	| {
			readonly kind: "hit";
			readonly plan: Plan;
			readonly joined: boolean;
			readonly producer?: ProcessHandoff;
			readonly waiting?: readonly TimelineInterval[];
			readonly settle?: (consumed: boolean) => void;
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
	readonly join?: boolean | (() => boolean);
	readonly inputs?: ProcessInputView;
	readonly waiterOwnership?: ProcessHandoffOwnership;
	readonly excludeHandoff?: (handoff: ProcessHandoff) => boolean;
	readonly onRetryAfterDelivery?: () => void;
	/** A negative lookup may request capacity. Only a producer that owns execution may become joinable. */
	readonly acquireExecution?: (changed: AbortSignal) => Promise<void>;
	readonly producer?: ProcessProducer;
}
/** Owns completed process evidence and pending producers. */
export class ProcessHandoffRegistry {
	private readonly residents = new Map<ProcessHandoff, HandoffRecord>();
	private readonly active = new WeakMap<ProcessHandoffOwnership, Set<HandoffRecord>>();
	private readonly byKey = new Map<Sha256Digest, Set<HandoffRecord>>();
	private readonly waiters = new Map<Sha256Digest, Set<(invalidateHistory?: boolean) => void>>();
	private readonly waitingOn = new Map<ProcessHandoffOwnership, Map<ProcessHandoffOwnership, number>>();
	private readonly retainedBundleNodes = new Map<Sha256Digest, { readonly bytes: number; refs: number }>();
	private readonly store: ProvenanceCertificateStore;
	private maxCompleted: number;
	private maxRetainedBytes: number;
	readonly residentArtifacts = ArtifactReadView.residentPool();
	private retainedBytes = 0;
	private storedBytes = 0;
	private completedCount = 0;
	private readonly lifetime = new RuntimeLifecycleLane();
	onDirtyPressure?: () => void;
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
	private projection(record: HandoffRecord, key: Sha256Digest, alias?: Sha256Digest, silent?: Sha256Digest) {
		if (record.state.status !== "completed") return;
		const { candidate } = record.state.result;
		if (record.key === key || candidate.weakKey === alias || candidate.weakKey === silent) return candidate;
	}
	/** Conservative availability hint; scope, ownership and evidence still decide acquisition. */
	get hasResults(): boolean {
		return this.residents.size > 0;
	}
	/** Exact executable and command sets currently holding completed in-memory entries. */
	completedFilter(): { readonly executables: ReadonlySet<string>; readonly commands?: ReadonlySet<string> } {
		const executables = new Set<string>();
		const commands = new Set<string>();
		let commandsComplete = true;
		for (const record of this.residents.values()) {
			if (record.state.status !== "completed") continue;
			executables.add(record.executablePath);
			if (commandsComplete) {
				if (record.commandKey) commands.add(record.commandKey);
				else commandsComplete = false;
			}
		}
		return { executables, ...(commandsComplete ? { commands } : {}) };
	}
	/** Retrieval hint for live records; `completedOnly` restricts to already-published entries. */
	mayHaveExecutable(executablePath: string, completedOnly = false): boolean {
		return this.mayHaveCommand(undefined, executablePath, completedOnly);
	}
	mayHaveAnyKey(keys: readonly Sha256Digest[], completedOnly = false): boolean {
		for (const key of keys)
			for (const record of this.byKey.get(key) ?? [])
				if (!completedOnly || record.state.status === "completed") return true;
		return false;
	}
	mayHaveCommand(commandKey: string | undefined, executablePath: string, completedOnly = false): boolean {
		for (const record of this.residents.values()) {
			if (record.executablePath !== executablePath || (completedOnly && record.state.status !== "completed")) continue;
			if (commandKey === undefined || !record.commandKey || record.commandKey === commandKey) return true;
		}
		return false;
	}
	withdraw(work?: ProcessHandoff): undefined {
		const record = work && this.residents.get(work);
		if (record?.state.status === "running") this.remove(record);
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
		const record = this.residents.get(work);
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
	/** Running capabilities are observable state; completion or withdrawal revokes even a borrowed callback. */
	observeRunning(
		key: Sha256Digest | undefined,
		handoff: ProcessHandoff,
		invoke: NonNullable<ProcessHandoff["advance"]>,
		interval?: Extract<HandoffState, { status: "running" }>["interval"],
	): () => void {
		const record = this.residents.get(handoff);
		const state = record?.state;
		if (!record || record.key !== key || state?.status !== "running") return () => {};
		const owned = (wait?: ProcessWait) =>
			record.state === state && state.advance === owned ? invoke(wait) : Promise.resolve(false);
		state.interval = interval;
		state.advance = owned;
		this.wakeRecord(record, false);
		return () => {
			if (state.advance === owned) {
				state.advance = undefined;
				this.wakeRecord(record, false);
			}
		};
	}
	/** Registration publishes lookup keys only. Joining and replay still require the consumer's contract and proof. */
	begin(request: HandoffKeys, producer: ProcessProducer): ProcessHandoff {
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
		let historyInvalidated = false;
		let historyChecked = false;
		let acquireExecution = request.acquireExecution;
		const wake = (invalidateHistory = true) => {
			if (invalidateHistory) historyInvalidated = true;
			changed.abort();
		};
		const watchKeys = lookupKeys(request);
		for (const watchKey of watchKeys) {
			const waiters = this.waiters.get(watchKey) ?? new Set<(invalidateHistory?: boolean) => void>();
			waiters.add(wake);
			this.waiters.set(watchKey, waiters);
		}
		try {
			const waiterOwner = request.waiterOwnership ?? producer?.ownership;
			while (!this.lifetime.sealed && !request.signal?.aborted) {
				// One subscription spans the lookup; a change invalidates only this pass's negative evidence.
				if (changed.signal.aborted) {
					changed = new AbortController();
					if (historyInvalidated) {
						historyInvalidated = false;
						historyChecked = false;
						consideredIds.clear();
					}
				}
				const stop = request.signal ? AbortSignal.any([changed.signal, request.signal]) : changed.signal;
				const joinMode = !historyChecked ? false : typeof request.join === "function" ? request.join() : (request.join ?? true);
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
					const releaseClaim = this.claim(record);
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
							if (consumed && matched) this.touch(matched.record);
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
							if (declined?.has(record)) return false;
							if (waiterOwner && (record.ownership === waiterOwner || this.reachesOwner(record.ownership, waiterOwner)))
								return false;
							if (!record.ownership.acceptsScope(record.scope, scope, true)) return false;
							return record.state.status === "running";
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
				const foreground = isForegroundPriority();
				await Promise.allSettled(
					eligible.map(async (record) => {
						const releaseEdge = waiterOwner ? this.trackWaitEdge(waiterOwner, record.ownership) : undefined;
						const releaseConsumer = record.ownership.retainConsumer({ boosted: foreground, signal: stop });
						let releaseBoost: (() => void) | undefined;
						const syncBoost = (active: boolean) => {
							if (active) {
								if (!releaseBoost && !stop.aborted)
									releaseBoost = record.ownership.retainConsumer({ boosted: true, signal: stop });
							} else {
								const release = releaseBoost;
								releaseBoost = undefined;
								release?.();
							}
						};
						const stopBoost = !foreground && waiterOwner ? waiterOwner.onBoost(syncBoost) : undefined;
						try {
							const startedAt = performance.now();
							const decline = () => {
								if (stop.aborted) return;
								(declined ??= new Set()).add(record);
								wake();
							};
							const ready = (record.advance?.({ inputs: request.inputs, signal: stop, decline }) ?? Promise.resolve(true)).then(
								(advanced) => advanced && record.completion.then(() => true),
							);
							const advanced = await waitForCompletion(ready, stop);
							if (advanced.status === "completed" && !advanced.value) return decline();
							waits.push({
								handoff: record,
								interval: new TimelineInterval(startedAt, performance.now()),
							});
							wake(true);
						} finally {
							stopBoost?.();
							syncBoost(false);
							releaseConsumer();
							releaseEdge?.();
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
	private touch(record: HandoffRecord): void {
		if (this.residents.delete(record)) this.residents.set(record, record);
	}
	private claim(record: HandoffRecord) {
		record.borrowers++;
		return releaseOnce(() => {
			record.borrowers--;
			this.trim();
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
		readonly persist?: boolean;
		readonly onPersisted?: () => void;
	}): Promise<boolean> {
		const { key, handoff, input, computation, scope, source, persist } = options;
		if (handoff) {
			if (this.record(key, handoff)?.state.status !== "running")
				throw new Error("process handoff is no longer running");
		} else if (this.lifetime.sealed || options.signal?.aborted || (!scope && !persist)) return false;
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
		const maxAllowedBytes = persist ? Math.max(this.maxRetainedBytes, this.store.limits.maxBytes) : this.maxRetainedBytes;
		const { encoded, bundle } = serializedCompactCertificateJson(candidate);
		const compactBytes = Buffer.byteLength(encoded);
		const addedNodeBytes = bundle
			? collectDependencyBundleNodes(bundle).reduce(
					(total, node) => total + (this.retainedBundleNodes.has(node.id) ? 0 : node.ownBytes),
					0,
				)
			: 0;
		if (compactBytes + addedNodeBytes > maxAllowedBytes) return decline();
		const artifacts = await this.store.loadArtifacts(referencedArtifacts(candidate), signal, source, this.residentArtifacts);
		if (!artifacts) return decline();
		const bytes = compactBytes + artifacts.memoryBytes;
		if (bytes + addedNodeBytes > maxAllowedBytes || this.lifetime.sealed || signal?.aborted) {
			await artifacts.dispose();
			return decline();
		}
		const record = handoff ?? this.begin(options, {
			executablePath: options.executablePath, ownership: new ProcessHandoffOwnership(), commandKey: options.commandKey,
		});
		const entry = this.residents.get(record);
		if (entry && persist) {
			entry.dirty = true;
			entry.onPersisted = options.onPersisted;
		}
		if (this.complete(key, record, {
			artifacts,
			bytes,
			computation,
			candidate,
		})) return true;
		await artifacts.dispose();
		if (handoff) throw new Error("process handoff has no complete owned result");
		return false;
	}
	/** Delivery closes a demand, never grants replay authority. */
	delivered(handoff: ProcessHandoff): void {
		const record = this.residents.get(handoff);
		if (record) record.delivered = true;
	}
	complete(key: Sha256Digest, handoff: ProcessHandoff, result?: HandoffResult): boolean {
		const record = this.record(key, handoff);
		if (!record || record.state.status !== "running") return false;
		if ((!record.scope && !record.dirty) || !result) {
			this.remove(record);
			if (result) void this.lifetime.release(result.artifacts);
			return true;
		}
		this.account(result, 1);
		record.state = { status: "completed", result };
		// Replace provisional output aliases with the keys justified by the sealed result.
		this.index(record, {
			key,
			aliasKey: result.candidate.weakKey,
		});
		// A long producer first becomes evictable at completion, not when it was reserved.
		this.touch(record);
		this.completedCount++;
		record.settle();
		this.wakeRecord(record);
		this.trim();
		return true;
	}
	get hasDirty(): boolean {
		for (const record of this.residents.values()) if (record.dirty) return true;
		return false;
	}
	/** Persist pinned dirty L1 entries in one store batch while keeping them live and readable. */
	async flushDirty(
		persist: (
			entries: readonly {
				readonly certificate: ProcessProvenanceCertificate;
				readonly artifacts: VerifiedArtifactClosure;
			}[],
			signal?: AbortSignal,
		) => Promise<readonly Sha256Digest[]>,
		stable: (commandKey: string) => boolean,
		signal?: AbortSignal,
	): Promise<number> {
		if (this.lifetime.sealed || signal?.aborted) return 0;
		const batch: Array<{
			readonly record: HandoffRecord;
			readonly certificate: ProcessProvenanceCertificate;
			readonly artifacts: VerifiedArtifactClosure;
			readonly release: () => void;
		}> = [];
		for (const record of [...this.residents.values()]) {
			if (!record.dirty || record.state.status !== "completed") continue;
			if (record.commandKey && !stable(record.commandKey)) {
				record.dirty = false;
				record.onPersisted = undefined;
				if (!record.borrowers) this.remove(record);
				continue;
			}
			batch.push({
				record,
				certificate: record.state.result.candidate,
				artifacts: record.state.result.artifacts,
				release: this.claim(record),
			});
		}
		if (!batch.length) return 0;
		try {
			const persisted = new Set(await persist(batch, signal));
			for (const item of batch) {
				if (!signal?.aborted || persisted.has(item.certificate.id)) item.record.dirty = false;
				const confirm = item.record.onPersisted;
				if (!item.record.dirty) item.record.onPersisted = undefined;
				if (persisted.has(item.certificate.id) && (!item.record.commandKey || stable(item.record.commandKey)))
					confirm?.();
			}
			return persisted.size;
		} finally {
			for (const item of batch) item.release();
			for (const item of batch) {
				if (!item.record.scope && !item.record.dirty && !item.record.borrowers && item.record.state.status === "completed")
					this.remove(item.record);
			}
			this.trim();
		}
	}
	clearCompleted(): void {
		for (const record of this.residents.values()) {
			if (record.state.status === "running") continue;
			record.dirty = false;
			record.onPersisted = undefined;
			this.remove(record);
		}
	}
	retireCommand(commandKey: string): void {
		for (const record of this.residents.values()) {
			if (record.commandKey !== commandKey) continue;
			record.dirty = false;
			record.onPersisted = undefined;
			if (record.state.status === "completed" && !record.borrowers) this.remove(record);
			else this.wakeRecord(record);
		}
	}
	dispose(): Promise<void> {
		if (this.lifetime.sealed) return this.lifetime.dispose();
		const closing = this.lifetime.dispose();
		for (const key of this.waiters.keys()) this.wake(key);
		for (const record of this.residents.values()) {
			if (record.state.status === "running") record.controller.abort(new Error("process handoff disposed"));
			this.remove(record);
		}
		return closing;
	}
	private reserve(request: HandoffKeys, producer: ProcessProducer) {
		if (this.lifetime.sealed) throw new Error("process handoff registry is disposed");
		const { promise: completion, resolve: settle } = Promise.withResolvers<void>();
		const controller: AbortController = new AbortController();
		const active = this.active.get(producer.ownership) ?? new Set<HandoffRecord>();
		this.active.set(producer.ownership, active);
		const record = {
			key: undefined as Sha256Digest | undefined,
			keys: [] as Sha256Digest[],
			completion,
			executablePath: producer.executablePath,
			commandKey: producer.commandKey,
			scope: snapshotExecutionScope(request.scope),
			ownership: producer.ownership,
			settle: () => { active.delete(record); settle(); },
			startedAt: performance.now(),
			state: { status: "running" } as HandoffState,
			controller,
			signal: controller.signal as AbortSignal,
			delivered: false,
			dirty: false,
			onPersisted: undefined as (() => void) | undefined,
			borrowers: 0,
			get advance(): ProcessHandoff["advance"] {
				return record.state.status === "running" ? record.state.advance : undefined;
			},
			get computation(): TimelineInterval | undefined {
				return record.state.status === "completed" ? record.state.result.computation : undefined;
			},
		};
		active.add(record);
		this.residents.set(record, record);
		this.index(record, request);
		return record;
	}
	private reachesOwner(from: ProcessHandoffOwnership, target: ProcessHandoffOwnership): boolean {
		if (from === target) return true;
		const first = this.waitingOn.get(from);
		if (!first?.size) return false;
		const visited = new Set<ProcessHandoffOwnership>([from]);
		const queue = [...first.keys()];
		for (let i = 0; i < queue.length; i++) {
			const cur = queue[i]!;
			if (cur === target) return true;
			if (visited.has(cur)) continue;
			visited.add(cur);
			const next = this.waitingOn.get(cur);
			if (next) for (const peer of next.keys()) if (!visited.has(peer)) queue.push(peer);
		}
		return false;
	}
	private trackWaitEdge(from: ProcessHandoffOwnership, to: ProcessHandoffOwnership): () => void {
		let edges = this.waitingOn.get(from);
		if (!edges) this.waitingOn.set(from, (edges = new Map()));
		edges.set(to, (edges.get(to) ?? 0) + 1);
		return releaseOnce(() => {
			const count = (edges!.get(to) ?? 1) - 1;
			if (count > 0) edges!.set(to, count);
			else {
				edges!.delete(to);
				if (!edges!.size) this.waitingOn.delete(from);
			}
		});
	}
	private index(record: HandoffRecord, keys: HandoffKeys) {
		const previous = record.keys;
		record.key = keys.key;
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
		const record = this.residents.get(handoff);
		return record?.key === key ? record : undefined;
	}
	/** Queries index existing executions; publication and release never create another lifetime. */
	private candidates(key: Sha256Digest): readonly HandoffRecord[] {
		const records = this.byKey.get(key);
		return records ? [...records] : [];
	}
	private wake(key: Sha256Digest, invalidateHistory = true): void {
		for (const waiter of this.waiters.get(key) ?? []) waiter(invalidateHistory);
	}
	private wakeRecord(record: HandoffRecord, invalidateHistory = true): void {
		for (const key of record.keys) this.wake(key, invalidateHistory);
	}
	private account(result: HandoffResult, change: 1 | -1) {
		const shared = this.residentArtifacts.shared(result.artifacts, change);
		let nodeDelta = 0;
		const bundle = hostBundleOf(result.candidate.dependencyCertificate);
		if (bundle) {
			for (const node of collectDependencyBundleNodes(bundle)) {
				const existing = this.retainedBundleNodes.get(node.id);
				if (change === 1) {
					if (existing) existing.refs++;
					else {
						this.retainedBundleNodes.set(node.id, { bytes: node.ownBytes, refs: 1 });
						nodeDelta += node.ownBytes;
					}
				} else if (existing) {
					if (--existing.refs <= 0) {
						this.retainedBundleNodes.delete(node.id);
						nodeDelta -= existing.bytes;
					}
				}
			}
		}
		this.retainedBytes += change * (result.bytes - shared.memory) + nodeDelta;
		this.storedBytes += change * (result.artifacts.bytes - shared.storage);
	}
	private remove(record: HandoffRecord): void {
		if (!this.residents.delete(record)) return;
		if (record.state.status !== "running") this.completedCount--;
		const { state } = record;
		record.state = { status: "closed" };
		if (state.status === "running") record.settle();
		if (state.status === "completed") {
			this.account(state.result, -1);
			void this.lifetime.release(state.result.artifacts);
		}
		for (const key of record.keys) this.unindexKey(key, record);
		this.wakeRecord(record);
	}
	fits(entries: number, bytes: number) {
		return entries <= this.maxCompleted && bytes <= this.maxRetainedBytes;
	}
	private trim(): void {
		let dirtyPinned = false;
		for (const record of this.residents.values()) {
			if (this.fits(this.completedCount, this.retainedBytes) && this.storedBytes <= this.store.limits.maxBytes) return;
			if (record.state.status === "running" || record.borrowers) continue;
			if (record.dirty) {
				dirtyPinned = true;
				continue;
			}
			this.remove(record);
		}
		if (dirtyPinned) this.onDirtyPressure?.();
	}
}
export function sameScope(left: ExecutionScope | undefined, right: ExecutionScope | undefined): boolean {
	return Boolean(left && right && left.sessionID === right.sessionID && left.turnID === right.turnID);
}
/** Provenance, planning, and content-addressed storage without any Pi host dependency. */
export {
	certificateReplayable,
	createExecPrototype,
	parseProcessCertificate,
	processStrongKey,
	processWeakKey,
	referencedArtifacts,
	sealProcessCertificate,
	serializedCertificateJson,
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

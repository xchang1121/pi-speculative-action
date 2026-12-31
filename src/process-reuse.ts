import { lstatSync, realpathSync, type BigIntStats } from "node:fs";
import path from "node:path";
import { speculativeConfig } from "./config-schema.ts";
import type { ExecutionScope } from "./execution-world.ts";
import { ComputationLease, snapshotExecutionScope } from "./execution-world.ts";
import {
	isFileLockHeldSync,
	readOccupiedHostPortsSync,
	type CapturedBindingNode as ValidatedBindingNode,
	type CapturedPathProof as ValidatedPathProof,
	type CompiledSealPlan,
} from "./linux-held-exec.ts";
import type { FilesystemObservationEvidence, FilesystemObservationField, FilesystemTypeEvidence } from "./filesystem-evidence.ts";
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
	BoundedRecencyMap,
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
	DynamicDependencyCertificateInput,
	EvidenceNode,
	ProcessCertificateInput,
	ProcessProducerProof,
	ProcessProvenanceCertificate,
	ProvenanceTaint,
} from "./provenance-certificate.ts";
import {
	certificateReplayable,
	collectEvidenceNodes,
	createEvidenceTree,
	dependencyContinuityStrength,
	EvidenceFlags,
	isNormalizedCertificate,
	isNormalizedDependencyCertificate,
	normalizeDependencyCertificate,
	processStrongKey,
	referencedArtifacts,
	sealProcessCertificate,
	serializedCertificateJson,
} from "./provenance-certificate.ts";
import type { ResidentArtifactPool, VerifiedArtifactClosure } from "./reuse-store.ts";
import { ArtifactReadView, ProvenanceCertificateStore } from "./reuse-store.ts";
import { LeaseScope, RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import { TimelineInterval } from "./task-timing.ts";
import { directoryEntriesDigest, type WorkspaceHostBaseline } from "./workspace-sandbox.ts";
export interface ProvenanceValidationContext {
	readonly signal?: AbortSignal;
	/** Map a stable logical path from the certificate into the current physical execution world. */
	readonly resolvePath?: (logicalPath: string, expected?: DynamicDependency) => string | undefined;
	readonly maxFileBytes?: number;
	/** Borrow only a view owned by the current execution world; other paths use this validation's source view. */
	readonly readView?: FilesystemReadView | ((physicalPath: string) => FilesystemReadView | undefined);
	/** Stop on the first stale dependency when the caller only needs validity, not full current evidence. */
	readonly failFast?: boolean;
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
	readonly cacheDelta?: (
		since: bigint,
	) =>
		| {
				readonly version: bigint;
				readonly objects: ReadonlyMap<string, readonly [bigint, bigint]>;
				readonly memfdDev?: bigint;
		  }
		| undefined;
	/** When true, return per-certificate lookup, resolved-endpoint, and absence-prefix proofs; "compiled" allows cached seal plans. */
	readonly collectProofs?: boolean | "compiled";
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
export interface CachedValidatedNode {
	readonly ownProofs: ReadonlyMap<string, ValidatedPathProof>;
	readonly inodeKeys: readonly string[];
	readonly children: readonly Sha256Digest[];
	compiledSeal?: CompiledSealPlan;
}
export interface SharedValidationCache {
	version?: bigint;
	syncStats: Map<string, CachedSyncStat | null>;
	observed: Map<string, CachedObservedDependency>;
	listSource?: FilesystemReadView;
	list?: ReturnType<typeof sharedWalk<Promise<Awaited<ReturnType<typeof captureFilesystemEntry>>>, string>>;
	inodes: Map<string, { readonly dev: bigint; readonly ino: bigint; contents: boolean; atime: boolean }>;
	unverifiedInodes: Set<string>;
	inodeDevs: Set<bigint>;
	depsByInode: Map<string, Set<string>>;
	validatedNodes: Map<Sha256Digest, CachedValidatedNode>;
	nodesByInode: Map<string, Set<Sha256Digest>>;
	parentNodesByChild: Map<Sha256Digest, Set<Sha256Digest>>;
	ephemeralKeys: Set<string>;
	ancestorCache: Map<string, { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean }>;
}
function addSetMap<K, V>(map: Map<K, Set<V>>, key: K, value: V): void {
	let set = map.get(key);
	if (!set) map.set(key, (set = new Set()));
	set.add(value);
}
function deleteSetMap<K, V>(map: Map<K, Set<V>>, key: K, value: V): void {
	const set = map.get(key);
	if (!set) return;
	set.delete(value);
	if (!set.size) map.delete(key);
}
function evictSharedKey(cache: SharedValidationCache, key: string): void {
	if (key.charCodeAt(1) === 0) cache.syncStats.delete(key);
	else cache.observed.delete(key);
}
export function createSharedValidationCache(): SharedValidationCache {
	return {
		syncStats: new Map(),
		observed: new Map(),
		inodes: new Map(),
		unverifiedInodes: new Set(),
		inodeDevs: new Set(),
		depsByInode: new Map(),
		validatedNodes: new Map(),
		nodesByInode: new Map(),
		parentNodesByChild: new Map(),
		ephemeralKeys: new Set(),
		ancestorCache: new Map(),
	};
}
function evictSharedCacheInodes(cache: SharedValidationCache, dirty: Iterable<string>): void {
	for (const inodeKey of dirty) {
		const deps = cache.depsByInode.get(inodeKey);
		if (deps) {
			for (const key of deps) evictSharedKey(cache, key);
			cache.depsByInode.delete(inodeKey);
		}
		const affectedNodes = cache.nodesByInode.get(inodeKey);
		if (affectedNodes) {
			const queue = [...affectedNodes];
			cache.nodesByInode.delete(inodeKey);
			for (let qi = 0; qi < queue.length; qi++) {
				const nodeId = queue[qi]!;
				const removed = cache.validatedNodes.get(nodeId);
				if (!removed) continue;
				cache.validatedNodes.delete(nodeId);
				for (const other of removed.inodeKeys)
					if (other !== inodeKey) cache.nodesByInode.get(other)?.delete(nodeId);
				for (const childId of removed.children) deleteSetMap(cache.parentNodesByChild, childId, nodeId);
				const parents = cache.parentNodesByChild.get(nodeId);
				if (parents) {
					for (const parentId of parents) queue.push(parentId);
					cache.parentNodesByChild.delete(nodeId);
				}
			}
		}
		cache.inodes.delete(inodeKey);
	}
}
function resetSharedValidationCache(cache: SharedValidationCache, version: bigint | undefined): void {
	cache.version = version;
	cache.syncStats = new Map();
	cache.observed = new Map();
	cache.listSource = undefined;
	cache.list = undefined;
	for (const store of [
		cache.inodes, cache.unverifiedInodes, cache.inodeDevs, cache.depsByInode,
		cache.validatedNodes, cache.nodesByInode, cache.parentNodesByChild, cache.ephemeralKeys, cache.ancestorCache,
	]) store.clear();
}
export function resolveAncestorChain<Node extends ValidatedBindingNode = ValidatedBindingNode>(
	startPath: string,
	cache: Map<string, Node> | undefined,
	statNode: (targetPath: string) => Node | undefined,
	cachedParentChain?: readonly Node[],
): readonly Node[] | undefined {
	let cur = path.resolve(startPath);
	const nodes: Node[] = [];
	const visited: Array<{ path: string; node: Node }> = [];
	for (;;) {
		const cached = cache?.get(cur);
		if (cached) {
			nodes.push(cached);
		} else {
			const node = statNode(cur);
			if (!node) return undefined;
			nodes.push(node);
			if (cache) visited.push({ path: cur, node });
		}
		const parent = path.dirname(cur);
		if (parent === cur) break;
		if (nodes.length === 1 && cachedParentChain) {
			nodes.push(...cachedParentChain);
			break;
		}
		cur = parent;
	}
	if (cache) for (const item of visited) cache.set(item.path, item.node);
	return nodes;
}
function statBindingNode(
	targetPath: string,
	view?: FilesystemReadView,
): { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean } | undefined {
	try {
		const info = view?.statWithPathSync(targetPath, false)?.stat ?? lstatSync(targetPath, { bigint: true });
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
function resolveCanonicalTargetPath(targetPath: string, follow: boolean): string | undefined {
	try {
		return path.resolve(
			follow ? realpathSync.native(targetPath) : path.join(realpathSync.native(path.dirname(targetPath)), path.basename(targetPath)),
		);
	} catch {
		return undefined;
	}
}
function buildCanonicalObjectProof(
	targetPath: string,
	follow: boolean,
	ancestorNodes: Map<string, { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean }>,
	readBindingNode: (targetPath: string) => { readonly dev: bigint; readonly ino: bigint; readonly isSymlink: boolean } | undefined,
	leafStat?: BigIntStats,
	resolvedPath?: string,
	cacheDir = false,
): Extract<ValidatedPathProof, { readonly kind: "object" }> | undefined {
	const parentChain = (leafPath: string, leafNode: ValidatedBindingNode) => {
		const parent = path.dirname(leafPath);
		if (parent === leafPath) return [leafNode];
		const chain = resolveAncestorChain(parent, ancestorNodes, readBindingNode);
		return chain ? [leafNode, ...chain] : undefined;
	};
	const attach = (
		basePath: string,
		chain: readonly ValidatedBindingNode[],
		leafNode: ValidatedBindingNode,
		resolvedMode: "follow" | "parent",
		hasSymlink: boolean,
	): Extract<ValidatedPathProof, { readonly kind: "object" }> | undefined => {
		let resolvedNorm = resolvedPath ? path.resolve(resolvedPath) : undefined;
		if (!resolvedNorm && hasSymlink) {
			resolvedNorm = resolveCanonicalTargetPath(basePath, resolvedMode !== "parent");
			if (!resolvedNorm) return undefined;
		}
		if (resolvedNorm && resolvedNorm !== basePath) {
			const resolvedChain = leafStat
				? parentChain(resolvedNorm, leafNode)
				: resolveAncestorChain(resolvedNorm, ancestorNodes, readBindingNode);
			if (!resolvedChain?.length) return undefined;
			return { kind: "object", chain, resolvedPath: resolvedNorm, resolvedChain, resolvedMode };
		}
		return { kind: "object", chain: leafStat && resolvedMode === "follow" ? [leafNode, ...chain.slice(1)] : chain };
	};
	if (!leafStat) {
		const chain = resolveAncestorChain(targetPath, ancestorNodes, readBindingNode);
		if (!chain?.length) return undefined;
		const hasSymlink =
			chain.slice(1).some((n) => n.isSymlink) ||
			(follow && Boolean(chain[0]!.isSymlink)) ||
			targetPath.includes("/.") ||
			targetPath.includes("//");
		return attach(targetPath, chain, chain[0]!, follow ? "follow" : "parent", hasSymlink);
	}
	const normalized = path.resolve(targetPath);
	const leafNode: ValidatedBindingNode = {
		dev: leafStat.dev, ino: leafStat.ino, isSymlink: leafStat.isSymbolicLink(), blocks: leafStat.blocks, blksize: leafStat.blksize,
	};
	if (!follow) {
		if (cacheDir && !leafNode.isSymlink && leafStat.isDirectory() && !ancestorNodes.has(normalized))
			ancestorNodes.set(normalized, { dev: leafNode.dev, ino: leafNode.ino, isSymlink: false });
		const chain = parentChain(normalized, leafNode);
		if (!chain) return undefined;
		return attach(normalized, chain, leafNode, leafNode.isSymlink ? "parent" : "follow", chain.slice(1).some((n) => n.isSymlink));
	}
	if (resolvedPath && path.resolve(resolvedPath) === normalized) {
		const chain = parentChain(normalized, leafNode);
		return chain ? { kind: "object", chain } : undefined;
	}
	const lookupChain = resolveAncestorChain(normalized, ancestorNodes, readBindingNode);
	if (!lookupChain?.length) return undefined;
	return attach(normalized, lookupChain, leafNode, "follow", lookupChain.some((n) => n.isSymlink));
}
function bindSharedCachePath(
	cache: SharedValidationCache,
	physicalPath: string,
	logicalPath: string,
	follow: boolean,
	strength: DependencyContinuityStrength,
	entryKey: string,
	proof?: ValidatedPathProof,
): boolean {
	const leafContents = strength !== "binding";
	const leafAtime = strength === "version";
	const markEphemeral = () => {
		cache.ephemeralKeys.add(entryKey);
		return false;
	};
	const recordChain = (chain: readonly ValidatedBindingNode[]) => {
		for (let i = 0; i < chain.length; i++) {
			const node = chain[i]!;
			const key = `${node.dev}:${node.ino}`;
			const existing = cache.inodes.get(key);
			const contents = i === 0 && leafContents;
			const atime = i === 0 && leafAtime;
			if (existing) {
				if (contents && !existing.contents) { existing.contents = true; cache.unverifiedInodes.add(key); }
				if (atime && !existing.atime) { existing.atime = true; cache.unverifiedInodes.add(key); }
			} else {
				cache.inodes.set(key, { dev: node.dev, ino: node.ino, contents, atime });
				cache.unverifiedInodes.add(key);
				cache.inodeDevs.add(node.dev);
			}
			addSetMap(cache.depsByInode, key, entryKey);
		}
	};
	const recordProof = (built: ValidatedPathProof | undefined): boolean => {
		if (!built) return false;
		recordChain(built.chain);
		if (built.resolvedChain) recordChain(built.resolvedChain);
		return true;
	};
	if (proof?.kind === "absence") {
		return logicalPath === physicalPath && recordProof(proof) ? true : markEphemeral();
	}
	if (!recordProof(proof?.kind === "object" ? proof : buildCanonicalObjectProof(physicalPath, follow, cache.ancestorCache, statBindingNode)))
		return markEphemeral();
	// Live-overlay workspace paths project over host lower files; bind both so host writes also invalidate.
	if (logicalPath !== physicalPath && (!path.isAbsolute(logicalPath) || !recordProof(buildCanonicalObjectProof(logicalPath, follow, cache.ancestorCache, statBindingNode))))
		return markEphemeral();
	return true;
}
export type DynamicDependencyValidation = (
	| {
			readonly status: "valid";
			readonly proofs?: ReadonlyMap<string, ValidatedPathProof>;
			readonly compiledSeal?: CompiledSealPlan;
			readonly validatedNode?: CachedValidatedNode;
			readonly usedViews?: ReadonlySet<FilesystemReadView>;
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
	context: Pick<ProvenanceValidationContext, "readView" | "signal" | "sharedCache" | "cacheVersion" | "cacheChanges" | "cacheDelta">,
	run: (
		validate: (
			certificate: DynamicDependencyCertificate,
			options?: ProvenanceValidationContext,
		) => Promise<DynamicDependencyValidation>,
	) => Promise<T>,
	discard?: (result: T) => Promise<unknown>,
): Promise<T> {
	const borrowed = typeof context.readView === "function" ? undefined : context.readView;
	let sharedCache: SharedValidationCache | undefined;
	let cacheVersion: bigint | undefined;
	if (context.sharedCache && context.cacheVersion) {
		const cache = context.sharedCache;
		const advanceCache = (nextVersion: bigint, dirty: Iterable<string>) => {
			cache.ancestorCache = new Map();
			for (const key of cache.ephemeralKeys) evictSharedKey(cache, key);
			cache.ephemeralKeys.clear();
			cache.listSource = undefined;
			cache.list = undefined;
			evictSharedCacheInodes(cache, dirty);
			cache.version = nextVersion;
		};
		const fastDelta =
			cache.version !== undefined && cache.unverifiedInodes.size === 0 && context.cacheDelta
				? context.cacheDelta(cache.version)
				: undefined;
		if (fastDelta && (!fastDelta.memfdDev || !cache.inodeDevs.has(fastDelta.memfdDev))) {
			if (fastDelta.version !== cache.version)
				advanceCache(fastDelta.version, [...fastDelta.objects.keys()].filter((k) => cache.inodes.has(k)));
			sharedCache = cache;
			cacheVersion = cache.version;
		} else {
			const currentVersion = context.cacheVersion();
			if (currentVersion !== undefined) {
				if (cache.version !== currentVersion) {
					const delta =
						cache.version !== undefined && context.cacheChanges && cache.inodes.size > 0
							? context.cacheChanges(cache.version, [...cache.inodes.values()])
							: undefined;
					if (!delta) {
						resetSharedValidationCache(cache, currentVersion);
					} else {
						cache.unverifiedInodes.clear();
						advanceCache(delta.version, delta.unstable?.size ? new Set([...delta.objects, ...delta.unstable]) : delta.objects);
					}
				}
				sharedCache = cache;
				cacheVersion = cache.version;
			}
		}
	}
	const tryCachedTree = (
		checked: DynamicDependencyCertificate,
		merged: ProvenanceValidationContext,
	): DynamicDependencyValidation | undefined => {
		if (
			!sharedCache ||
			cacheVersion === undefined ||
			sharedCache.version !== cacheVersion ||
			Number.isFinite(merged.maxFileBytes ?? Infinity) ||
			merged.resolvePath ||
			merged.isDirectHostPath ||
			typeof merged.readView === "function"
		)
			return undefined;
		const root = checked.tree;
		if (!root) return { status: "valid", filesRead: 0, bytesRead: 0, ...(merged.collectProofs ? { proofs: new Map() } : {}) };
		const rootEntry = (root.flags & EvidenceFlags.EPOCH_CACHEABLE) !== 0 ? sharedCache.validatedNodes.get(root.id) : undefined;
		if (!rootEntry) return undefined;
		if (!merged.collectProofs) return { status: "valid", filesRead: 0, bytesRead: 0 };
		if (merged.collectProofs === "compiled" && rootEntry.compiledSeal)
			return { status: "valid", compiledSeal: rootEntry.compiledSeal, filesRead: 0, bytesRead: 0 };
		const proofs = new Map<string, ValidatedPathProof>();
		let conflict = false;
		const collect = (node: EvidenceNode) => {
			if (conflict) return;
			const entry = sharedCache!.validatedNodes.get(node.id);
			if (!entry) { conflict = true; return; }
			for (const [targetPath, proof] of entry.ownProofs) {
				const mergedProof = mergePathProof(proofs.get(targetPath), proof);
				if (!mergedProof) { conflict = true; return; }
				proofs.set(targetPath, mergedProof);
			}
			for (const child of node.children) collect(child);
		};
		collect(root);
		return conflict ? undefined : { status: "valid", proofs, validatedNode: rootEntry, filesRead: 0, bytesRead: 0 };
	};
	const validateOne = (
		rawCertificate: DynamicDependencyCertificateInput,
		options: Partial<ProvenanceValidationContext> | undefined,
		runInView: (checked: DynamicDependencyCertificate, merged: ProvenanceValidationContext) => Promise<DynamicDependencyValidation>,
	) => {
		const merged: ProvenanceValidationContext = { ...context, ...options };
		const checked = checkCertificateEligibility(rawCertificate, merged.acceptedTaints);
		return "status" in checked ? Promise.resolve(checked) : runInView(checked, merged);
	};
	if (sharedCache && !borrowed && typeof context.readView !== "function") {
		return run((raw, options) => validateOne(raw, options, (checked, merged) => {
			const fastHit = tryCachedTree(checked, merged);
			return fastHit
				? Promise.resolve(fastHit)
				: withFilesystemReadView(undefined, (source) =>
						validateDependenciesInView(checked, merged, source, createValidationScope(source, context, borrowed, sharedCache, cacheVersion)),
					);
		}));
	}
	return withFilesystemReadView(borrowed, async (source) => {
		const scope = createValidationScope(source, context, borrowed, sharedCache, cacheVersion);
		let lastValidViews: ReadonlySet<FilesystemReadView> | undefined;
		const result = await run((raw, options) =>
			validateOne(raw, options, async (checked, merged) => {
				const validation = await validateDependenciesInView(checked, merged, source, scope);
				if (validation.status === "valid") lastValidViews = validation.usedViews;
				return validation;
			}),
		);
		const usedViews = extractUsedViews(result) ?? (result ? lastValidViews : undefined);
		if (usedViews?.size) {
			try {
				for (const view of usedViews) await view.verify();
			} catch (error) {
				try {
					await discard?.(result);
				} finally {
					throw error;
				}
			}
		}
		return result;
	}, discard);
}
function extractUsedViews(value: unknown): ReadonlySet<FilesystemReadView> | undefined {
	if (!value || typeof value !== "object") return undefined;
	if ("usedViews" in value && value.usedViews instanceof Set) return value.usedViews as ReadonlySet<FilesystemReadView>;
	if (
		"validation" in value &&
		value.validation &&
		typeof value.validation === "object" &&
		"usedViews" in value.validation &&
		value.validation.usedViews instanceof Set
	)
		return value.validation.usedViews as ReadonlySet<FilesystemReadView>;
	return undefined;
}
function createValidationScope(
	source: FilesystemReadView, context: ProvenanceValidationContext,
	borrowed: FilesystemReadView | undefined, sharedCache?: SharedValidationCache, cacheVersion?: bigint,
): DependencyValidationScope {
	const readView = (target: string) => (typeof context.readView === "function" ? context.readView(target) : borrowed) ?? source;
	const canCacheList = Boolean(sharedCache && typeof context.readView !== "function");
	const list = canCacheList && sharedCache!.listSource === source && sharedCache!.list
		? sharedCache!.list
		: (() => {
				const built = sharedWalk((target) => captureFilesystemEntry(target, "directory", readView(target)));
				if (canCacheList) { sharedCache!.listSource = source; sharedCache!.list = built; }
				return built;
			})();
	return {
		source, ownedSource: borrowed ? undefined : source, syncStats: sharedCache?.syncStats ?? new Map(), list, observed: sharedCache?.observed ?? new Map(),
		readView, sharedCache, cacheVersion,
	};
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
	readonly ownedSource: FilesystemReadView | undefined;
	readonly syncStats: Map<string, CachedSyncStat | null>;
	readonly list: ReturnType<typeof sharedWalk<Promise<Awaited<ReturnType<typeof captureFilesystemEntry>>>, string>>;
	readonly observed: Map<string, CachedObservedDependency>;
	readonly readView: (target: string) => FilesystemReadView;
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
function checkCertificateEligibility(
	rawCertificate: DynamicDependencyCertificateInput,
	acceptedTaints?: readonly ProvenanceTaint[],
): DynamicDependencyCertificate | DynamicDependencyValidation {
	const certificate = normalizeDependencyCertificate(rawCertificate);
	if (!certificate.complete) return { status: "indeterminate", reason: "trace_incomplete", filesRead: 0, bytesRead: 0 };
	const accepted = new Set(acceptedTaints ?? []);
	const blocking = certificate.taints.filter((taint) => !accepted.has(taint));
	return blocking.length
		? { status: "indeterminate", reason: `tainted:${blocking.join(",")}`, filesRead: 0, bytesRead: 0 }
		: certificate;
}
/** Validate reusable dynamic evidence without requiring a persisted process result. */
export async function validateDynamicDependencyCertificate(
	rawCertificate: DynamicDependencyCertificateInput,
	context: ProvenanceValidationContext = {},
): Promise<DynamicDependencyValidation> {
	context.signal?.throwIfAborted();
	const checked = checkCertificateEligibility(rawCertificate, context.acceptedTaints);
	if ("status" in checked) return checked;
	const onError = (error: unknown): DynamicDependencyValidation => {
		context.signal?.throwIfAborted();
		return { status: "indeterminate", reason: `validation_error:filesystem_view:${errorMessage(error)}`, filesRead: 0, bytesRead: 0 };
	};
	if (context.sharedCache)
		return withDependencyValidationScope(context, (check) => check(checked, context)).catch(onError);
	const borrowed = typeof context.readView === "function" ? undefined : context.readView;
	return withFilesystemReadView(
		checked.tree ? borrowed : FilesystemReadView.ambient(),
		(source) => validateDependenciesInView(checked, context, source),
	).catch(onError);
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
	const root = certificate.tree;
	if (!root) {
		return {
			status: "valid",
			...(borrowed ? { usedViews: new Set([borrowed]) } : {}),
			...(context.collectProofs ? { proofs: new Map<string, ValidatedPathProof>() } : {}),
			...metrics(),
		};
	}
	const changed: string[] = [];
	const localScope = scope ?? createValidationScope(source, context, borrowed);
	const certViews = new Set<FilesystemReadView>();
	const readView = (target: string) => {
		const view = localScope.readView(target);
		if (view !== localScope.ownedSource) certViews.add(view);
		return view;
	};
	const verifyCertViews = async (): Promise<string | undefined> => {
		if (!certViews.size) return undefined;
		try {
			for (const view of certViews) await view.verify();
			return undefined;
		} catch (error) {
			context.signal?.throwIfAborted();
			return `validation_error:filesystem_view:${errorMessage(error)}`;
		}
	};
	const { list } = localScope;
	const pendingAsync: DynamicDependency[] = [];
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
	const canUseNodeCache = Boolean(
		scope?.sharedCache &&
		sharedCacheConsistent() &&
		!Number.isFinite(maxBytes) &&
		(directHost ? true : !context.resolvePath && typeof context.readView !== "function"),
	);
	const nodeDirectHostMemo = new Map<Sha256Digest, boolean>();
	const nodeAllDirectHost = (node: EvidenceNode): boolean => {
		if (!directHost) return true;
		const cached = nodeDirectHostMemo.get(node.id);
		if (cached !== undefined) return cached;
		const ok = node.own.every((dep) => directHost(dep.path)) && node.children.every((child) => nodeAllDirectHost(child));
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
	const readBindingNode = (targetPath: string) => statBindingNode(targetPath, readView(targetPath));
	const resolveParentChain = (leafPath: string, leafNode: ValidatedBindingNode): readonly ValidatedBindingNode[] | undefined => {
		const parent = path.dirname(leafPath);
		if (parent === leafPath) return [leafNode];
		const parentChain = resolveAncestorChain(parent, ancestorNodes, readBindingNode);
		return parentChain ? [leafNode, ...parentChain] : undefined;
	};
	const buildObjectProof = (
		targetPath: string,
		leafStat: BigIntStats,
		follow = false,
		resolvedPath?: string,
	): ValidatedPathProof | undefined =>
		buildCanonicalObjectProof(targetPath, follow, ancestorNodes, readBindingNode, leafStat, resolvedPath, !scope?.sharedCache);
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
					const resolvedChain = resolved !== cur ? resolveAncestorChain(resolved, ancestorNodes, readBindingNode) : undefined;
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
			(expected.kind === "absence" && (Boolean(expected.ephemeral) || proof?.kind !== "absence")) ||
			expected.kind === "lock" ||
			expected.kind === "free_port" ||
			(expected.kind === "file" && Boolean(expected.aliases?.length))
		) {
			cache.ephemeralKeys.add(obsKey);
			return;
		}
		const follow = expected.kind === "metadata" ? expected.followSymlinks : false;
		bindSharedCachePath(cache, physicalPath, expected.path, follow, dependencyContinuityStrength(expected), obsKey, proof);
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
					bindSharedCachePath(scope.sharedCache, physicalPath, logicalPath, follow, atime ? "version" : "non_atime", statKey, proof);
			}
			return { ok: true as const, stat: observed.stat, resolvedPath: observed.resolvedPath, proof };
		} catch (error) {
			context.signal?.throwIfAborted();
			if (missing(error)) {
				if (shareable && sharedCacheConsistent()) {
					syncStats.set(statKey, null);
					scope?.sharedCache?.ephemeralKeys.add(statKey);
				}
				return { ok: false as const, value: undefined };
			}
			return {
				ok: false as const,
				value: `validation_error:${logicalPath}:${errorMessage(error)}`,
			};
		}
	};
	let occupiedPorts: ReadonlySet<number> | undefined;
	const makeSymlinkDep = (pathStr: string, target: string): DynamicDependency =>
		({ kind: "symlink", path: pathStr, target, targetDigest: sha256Digest(target) });
	const makeLockDep = (pathStr: string, stat: BigIntStats, exclusive: boolean): DynamicDependency | undefined =>
		stat.isFile() && !isFileLockHeldSync(stat, exclusive) ? { kind: "lock", path: pathStr, exclusive } : undefined;
	const classifyLeafError = (expected: DynamicDependency, error: unknown): string | undefined =>
		missing(error) ||
		(error instanceof Error &&
			((expected.kind === "directory" && error.message === "not_directory") ||
				(expected.kind === "file" && error.message === "not_regular_file") ||
				(expected.kind === "symlink" && error.message === "not_symlink")))
			? undefined
			: `validation_error:${expected.path}:${errorMessage(error)}`;
	const trySyncExpected = (
		expected: DynamicDependency,
	): { readonly value: DynamicDependency | string | undefined; readonly physicalPath?: string; readonly proof?: ValidatedPathProof } | undefined => {
		if (expected.kind === "free_port") {
			return {
				physicalPath: expected.path,
				value: (occupiedPorts ??= readOccupiedHostPortsSync()).has(expected.port)
					? undefined
					: { kind: "free_port", path: expected.path, port: expected.port },
			};
		}
		const physicalPath = resolvePhysical(expected.path, expected);
		if (!physicalPath) return { value: `path_unmapped:${expected.path}` };
		const view = readView(physicalPath);
		if (!view.isNativeFastStat && process.platform !== "linux") return undefined;
		if ((expected.kind === "absence" && expected.parentEntriesDigest !== undefined) || (expected.kind === "file" && expected.aliases))
			return undefined;
		const shareable = isDirectHostTarget(expected.path, physicalPath);
		const needProof = needProofFor(shareable);
		const follow = expected.kind === "metadata" ? expected.followSymlinks : false;
		const st = readStatSync(view, physicalPath, expected, follow, shareable);
		if (!st) return undefined;
		if (!st.ok) {
			const absentOk = expected.kind === "absence" && st.value === undefined;
			const proof = absentOk && needProof ? buildAbsenceProof(physicalPath) : undefined;
			recordValidatedProof(physicalPath, proof);
			return { physicalPath, proof, value: absentOk ? { kind: "absence", path: expected.path } : st.value };
		}
		const finish = (value: DynamicDependency | undefined, followLeaf = false) => {
			const proof = needProof ? (st.proof ?? buildObjectProof(physicalPath, st.stat, followLeaf, st.resolvedPath)) : undefined;
			recordValidatedProof(physicalPath, proof);
			return { physicalPath, proof, value };
		};
		switch (expected.kind) {
			case "symlink": {
				if (!st.stat.isSymbolicLink()) return { physicalPath, value: undefined };
				let target: string | undefined;
				try { target = view.readlinkSync(physicalPath); }
				catch (error) { return { physicalPath, value: classifyLeafError(expected, error) }; }
				return target === undefined ? undefined : finish(makeSymlinkDep(expected.path, target));
			}
			case "lock":
				return finish(makeLockDep(expected.path, st.stat, expected.exclusive));
			case "metadata":
				return finish(buildMetadataDependency(expected.path, expected.followSymlinks, st.stat, expected.fields), follow);
			case "absence":
				return { physicalPath, value: undefined };
			case "file": {
				if (!st.stat.isFile() || Number(st.stat.size) > maxBytes) return undefined;
				const cached = cachedCapture(st.stat, physicalPath);
				return cached ? finish(buildFileDependency(expected.path, expected.role, `sha256:${cached.hash}`, st.stat, expected.metadataDigest !== undefined)) : undefined;
			}
			case "directory": {
				if (!st.stat.isDirectory()) return undefined;
				const listed = expected.entriesDigest !== undefined;
				const entries = listed ? (cachedDirectoryEntries(st.stat, physicalPath) ?? view.directoryEntriesSync(physicalPath)) : undefined;
				return listed && !entries ? undefined : finish(buildDirectoryDependency(expected.path, st.stat, entries, expected.metadataDigest !== undefined, expected.excludedEntries));
			}
		}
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
	let indeterminateReason: string | undefined;
	let earlyStale: DynamicDependencyValidation | undefined;
	let firstStale:
		| {
				readonly expected: DynamicDependency;
				readonly observed?: DynamicDependency;
		  }
		| undefined;
	const recordLeafOutcome = (
		expected: DynamicDependency,
		observed: DynamicDependency | string | undefined,
		stage: "shared_cache" | "sync_fast" | "async_capture",
	): boolean => {
		if (typeof observed === "string") {
			indeterminateReason ??= observed;
			return true;
		}
		if (!matchesExpected(observed, expected)) {
			if (context.failFast) {
				earlyStale ??= staleResult(expected, observed, stage);
				return true;
			}
			firstStale ??= { expected, observed };
			changed.push(expected.path);
		}
		return false;
	};
	const collectCachedProofs = (node: EvidenceNode) => {
		const cache = scope!.sharedCache!;
		const entry = cache.validatedNodes.get(node.id);
		if (entry) for (const [targetPath, proof] of entry.ownProofs) recordValidatedProof(targetPath, proof);
		for (const child of node.children) collectCachedProofs(child);
	};
	const checkObserved = Boolean(scope && sharedCacheConsistent() && scope.observed.size);
	const trySharedObserved = (expected: DynamicDependency): { readonly hit: true; readonly value: DynamicDependency | string | undefined } | undefined => {
		if (!checkObserved) return undefined;
		if (directHost && expected.kind !== "free_port" && !directHost(expected.path)) return undefined;
		const entry = scope!.observed.get(dependencyObservationKey(expected));
		if (!entry) return undefined;
		const physicalPath = expected.kind === "free_port" ? expected.path : resolvePhysical(expected.path, expected);
		if (!physicalPath) return { hit: true, value: `path_unmapped:${expected.path}` };
		if (entry.physicalPath !== physicalPath) return undefined;
		if (expected.kind === "file" && expected.aliases?.some((alias) => !resolvePhysical(alias))) return undefined;
		if (expected.kind !== "free_port") readView(physicalPath);
		if (validatedProofs && expected.kind !== "free_port") {
			const wantKind = expected.kind === "absence" ? "absence" : "object";
			if (!entry.proof || entry.proof.kind !== wantKind || (expected.kind === "file" && Boolean(expected.aliases?.length)))
				return undefined;
			recordValidatedProof(physicalPath, entry.proof);
		}
		return { hit: true, value: entry.value };
	};
	const walkTreeSync = (node: EvidenceNode): void => {
		if (earlyStale || indeterminateReason) return;
		if (
			canUseNodeCache &&
			(node.flags & EvidenceFlags.EPOCH_CACHEABLE) !== 0 &&
			scope!.sharedCache!.validatedNodes.has(node.id) &&
			nodeAllDirectHost(node)
		) {
			if (borrowed) certViews.add(borrowed);
			if (validatedProofs) collectCachedProofs(node);
			return;
		}
		for (const expected of node.own) {
			const obsHit = trySharedObserved(expected);
			if (obsHit) {
				if (recordLeafOutcome(expected, obsHit.value, "shared_cache")) return;
				continue;
			}
			const fast = trySyncExpected(expected);
			if (fast) {
				if (scope) recordObserved(dependencyObservationKey(expected), expected, fast.value, fast.physicalPath, fast.proof);
				if (recordLeafOutcome(expected, fast.value, "sync_fast")) return;
				continue;
			}
			pendingAsync.push(expected);
		}
		for (const child of node.children) {
			walkTreeSync(child);
			if (earlyStale || indeterminateReason) return;
		}
	};
	const finishEarly = async (): Promise<DynamicDependencyValidation | undefined> => {
		if (!earlyStale && !indeterminateReason) return undefined;
		if (earlyStale || !scope) {
			const viewError = await verifyCertViews();
			if (viewError) return { status: "indeterminate", reason: viewError, ...metrics() };
		}
		return earlyStale ?? { status: "indeterminate", reason: indeterminateReason!, ...metrics() };
	};
	walkTreeSync(root);
	const syncEarly = await finishEarly();
	if (syncEarly) return syncEarly;
	if (pendingAsync.length) {
		await mapFilesystem(
			pendingAsync,
			async (expected): Promise<void> => {
				if (earlyStale || indeterminateReason) return;
				let result: DynamicDependency | string | undefined;
				let capturedProof: ValidatedPathProof | undefined;
				const physicalPath = resolvePhysical(expected.path, expected);
				try {
					if (!physicalPath) result = `path_unmapped:${expected.path}`;
					else {
						const view = readView(physicalPath);
						const normalizedPhysical = path.resolve(physicalPath);
						const needProof = needProofFor(isDirectHostTarget(expected.path, physicalPath));
						const onStat = needProof
							? (target: string, stat: BigIntStats, follow = false, resolvedPath?: string) => {
									const built = buildObjectProof(target, stat, follow, resolvedPath);
									if (!built) return;
									recordValidatedProof(target, built);
									if (path.resolve(target) === normalizedPhysical) {
										capturedProof = mergePathProof(capturedProof, built);
										if (!capturedProof) proofConflictReason ??= `validation_proof_conflict:${normalizedPhysical}`;
									}
								}
							: undefined;
						switch (expected.kind) {
							case "file": {
								const captured = await captureFileDependency(physicalPath, expected.path, expected.role, {
									includeMetadata: expected.metadataDigest !== undefined, maxFileBytes: context.maxFileBytes,
									aliases: expected.aliases, resolvePath: context.resolvePath, signal: context.signal, view, onStat,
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
								if (result && needProof) recordValidatedProof(physicalPath, (capturedProof = buildAbsenceProof(physicalPath)));
								break;
							case "symlink": {
								const { info, link: target } = await captureFilesystemEntry(physicalPath, undefined, view);
								if (target === undefined) throw new Error("not_symlink");
								onStat?.(physicalPath, info, false);
								result = makeSymlinkDep(expected.path, target);
								break;
							}
							case "metadata": {
								const { stat, resolvedPath } = await view.statWithPath(physicalPath, expected.followSymlinks);
								onStat?.(physicalPath, stat, expected.followSymlinks, resolvedPath);
								result = buildMetadataDependency(expected.path, expected.followSymlinks, stat, expected.fields);
								break;
							}
							case "lock": {
								const info = await view.stat(physicalPath);
								onStat?.(physicalPath, info, false);
								result = makeLockDep(expected.path, info, expected.exclusive);
								break;
							}
						}
					}
				} catch (error) {
					context.signal?.throwIfAborted();
					result = classifyLeafError(expected, error);
				}
				if (scope && !context.signal?.aborted) recordObserved(dependencyObservationKey(expected), expected, result, physicalPath, capturedProof);
				recordLeafOutcome(expected, result, "async_capture");
			},
			context.signal,
		);
	}
	const asyncEarly = await finishEarly();
	if (asyncEarly) return asyncEarly;
	if (changed.length) {
		const viewError = await verifyCertViews();
		if (viewError) return { status: "indeterminate", reason: viewError, ...metrics() };
	} else if (!scope) {
		for (const view of certViews) await view.verify();
	}
	if (!changed.length && proofConflictReason) {
		return { status: "indeterminate", reason: proofConflictReason, ...metrics() };
	}
	if (!changed.length && canUseNodeCache && sharedCacheConsistent()) {
		const cache = scope!.sharedCache!;
		const populateNode = (node: EvidenceNode): boolean => {
			if ((node.flags & EvidenceFlags.EPOCH_CACHEABLE) === 0) {
				for (const child of node.children) populateNode(child);
				return false;
			}
			if (cache.validatedNodes.has(node.id)) return true;
			let childrenOk = true;
			for (const child of node.children) {
				if (!populateNode(child)) childrenOk = false;
			}
			if (!childrenOk || (directHost && !node.own.every((dep) => directHost(dep.path)))) return false;
			const ownProofs = new Map<string, ValidatedPathProof>();
			const inodeSet = new Set<string>();
			for (const dep of node.own) {
				const obsKey = dependencyObservationKey(dep);
				if (cache.ephemeralKeys.has(obsKey)) return false;
				const entry = scope!.observed.get(obsKey);
				const wantProofKind = dep.kind === "absence" ? "absence" : "object";
				if (!entry?.physicalPath || entry.proof?.kind !== wantProofKind) return false;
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
			cache.validatedNodes.set(node.id, { ownProofs, inodeKeys, children: childIds });
			for (const inodeKey of inodeKeys) addSetMap(cache.nodesByInode, inodeKey, node.id);
			for (const childId of childIds) addSetMap(cache.parentNodesByChild, childId, node.id);
			return true;
		};
		populateNode(root);
	}
	const validatedNode =
		!changed.length &&
		canUseNodeCache &&
		sharedCacheConsistent() &&
		(root.flags & EvidenceFlags.EPOCH_CACHEABLE) !== 0
			? scope!.sharedCache!.validatedNodes.get(root.id)
			: undefined;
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
			: {
					status: "valid",
					...(validatedProofs ? { proofs: validatedProofs } : {}),
					...(validatedNode ? { validatedNode } : {}),
					...(certViews.size ? { usedViews: certViews } : {}),
				}),
		...metrics(),
	};
}
export function describeStaleDependency(expected: DynamicDependency, observed?: DynamicDependency, stage?: string): string {
	let mode: string, fields = "", mismatch = "mismatch";
	const kindDiff = observed && observed.kind !== expected.kind ? `kind:${observed.kind}` : undefined;
	switch (expected.kind) {
		case "directory":
			mode = expected.entriesDigest !== undefined ? "listing" : "lookup";
			if (observed) mismatch = kindDiff ?? (expected.entriesDigest !== (observed as DependencyOf<"directory">).entriesDigest ? "entries" : expected.metadataDigest !== (observed as DependencyOf<"directory">).metadataDigest ? "metadata" : "mismatch");
			break;
		case "absence":
			mode = expected.parentEntriesDigest !== undefined ? "parent_listing" : "lookup";
			if (observed) mismatch = observed.kind === "absence" ? "parent_entries" : `present:${observed.kind}`;
			break;
		case "metadata": {
			mode = expected.followSymlinks ? "stat" : "lstat";
			const label = !expected.fields ? "all" : expected.fields.length === FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS.length && !expected.fields.includes("atimeNs") ? "non_atime" : expected.fields.join("+");
			fields = ` fields=${label}`;
			if (observed) mismatch = kindDiff ?? "digest";
			break;
		}
		case "file":
			mode = expected.role;
			if (observed) mismatch = kindDiff ?? (expected.contentDigest !== (observed as DependencyOf<"file">).contentDigest ? "content" : expected.metadataDigest !== (observed as DependencyOf<"file">).metadataDigest ? "metadata" : "aliases");
			break;
		case "symlink":
			mode = "symlink";
			if (observed) mismatch = kindDiff ?? "target";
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
type DependencyOf<Kind extends DynamicDependency["kind"]> = Extract<DynamicDependency, { kind: Kind }>;
function buildMetadataDependency(
	logicalPath: string,
	followSymlinks: boolean,
	projected: FilesystemObservationEvidence,
	fields?: readonly FilesystemObservationField[],
): DependencyOf<"metadata"> {
	return {
		kind: "metadata",
		path: logicalPath,
		followSymlinks,
		digest: filesystemObservationDigest(projected, fields),
		...(fields ? { fields } : {}),
	};
}
function buildFileDependency(
	logicalPath: string,
	role: DependencyRole,
	contentDigest: Sha256Digest,
	identityStat: BigIntStats,
	includeMetadata: boolean,
	aliases?: readonly string[],
): DependencyOf<"file"> {
	return {
		kind: "file",
		path: logicalPath,
		role,
		contentDigest,
		...(includeMetadata ? { metadataDigest: filesystemMetadataDigest(identityStat) } : {}),
		...(aliases ? { aliases } : {}),
	};
}
export function buildDirectoryDependency(
	logicalPath: string,
	stat: BigIntStats,
	entries: readonly (FilesystemTypeEvidence & { readonly name: string })[] | undefined,
	includeMetadata: boolean,
	excludedEntries?: readonly string[],
): DependencyOf<"directory"> {
	const excluded = excludedEntries?.length ? new Set(excludedEntries) : undefined;
	return {
		kind: "directory",
		path: logicalPath,
		...(entries ? { entriesDigest: directoryEntriesDigest(excluded ? entries.filter((e) => !excluded.has(e.name)) : entries) } : {}),
		...(includeMetadata || !entries ? { metadataDigest: filesystemMetadataDigest(stat) } : {}),
		...(entries && excluded ? { excludedEntries: Object.freeze([...excluded].sort()) } : {}),
	};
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
		const content = await captureFileDigest(physicalPath, maxBytes, options.signal, true, view, stat);
		const contentStat = content.stat;
		const contentDigest: Sha256Digest = `sha256:${content.hash}`;
		const bytesRead = content.shared ? 0 : content.bytesRead;
		const filesRead = content.shared ? 0 : 1;
		options.onStat?.(physicalPath, contentStat, false);
		let aliases = options.aliases;
		if (aliases) {
			const states = await mapFilesystem(
				aliases,
				async (logical) => {
					const physical = options.resolvePath ? options.resolvePath(logical) : path.resolve(logical);
					if (!physical) throw new Error(`alias_unmapped:${logical}`);
					const raw = await view.stat(physical);
					options.onStat?.(physical, raw, false);
					return raw;
				},
				options.signal,
			);
			if (
				contentStat.nlink !== BigInt(aliases.length) ||
				states.some((state) => !state.isFile() || !sameFilesystemIdentity(contentStat, state))
			)
				aliases = undefined; // Changed topology: a plain file entry.
		}
		return {
			dependency: buildFileDependency(logicalPath, role, contentDigest, contentStat, Boolean(options.includeMetadata), aliases),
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
		return buildDirectoryDependency(logicalPath, knownStat, undefined, true);
	}
	return withFilesystemReadView(view, async (view) => {
		const { info, entries } = await (listed && list
			? list(physicalPath)
			: captureFilesystemEntry(physicalPath, listed ? "directory" : undefined, view));
		if (!info.isDirectory() || (listed && !entries)) throw new Error("not_directory");
		onStat?.(physicalPath, info, false);
		return buildDirectoryDependency(logicalPath, info, listed ? entries : undefined, includeMetadata, excludedEntries);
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
	private readonly residentArtifacts?: ResidentArtifactPool;
	/** Watched failing dependency per certificate: pre-normalized single-leaf tree for O(1) stale rejection before decode. */
	private readonly staleWitnesses: BoundedRecencyMap<Sha256Digest, DynamicDependencyCertificate>;
	constructor(options: { readonly store: ProvenanceCertificateStore; readonly residentArtifacts?: ResidentArtifactPool }) {
		this.store = options.store;
		this.residentArtifacts = options.residentArtifacts;
		this.staleWitnesses = new BoundedRecencyMap(() => this.store.limits.maxCertificates);
	}
	plan(request: ProcessReuseRequest): Promise<ProcessReusePlan> {
		return this.store.read((signal) => this.lookup(request, signal), request.signal);
	}
	private async lookup(request: ProcessReuseRequest, signal: AbortSignal): Promise<ProcessReusePlan> {
		const metrics = {
			candidateCertificates: 0,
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
			const cert = taintsOverride && taintsOverride !== entry.taints ? { ...entry, taints: taintsOverride } : entry;
			const obs = await validate(cert, { ...request.validation, collectProofs: false, acceptedTaints, signal, failFast: true });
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
		const miss = (reason: ProcessReuseMissReason, indeterminate?: string): undefined => {
			reasons.add(reason);
			if (indeterminate) indeterminateReasons.add(indeterminate);
			return undefined;
		};
		const validateAndLoad = async (
			certificate: ProcessProvenanceCertificate,
			validate: (evidence: DynamicDependencyCertificate, options?: ProvenanceValidationContext) => Promise<DynamicDependencyValidation>,
			fromLive: boolean,
		): Promise<CompletedProcessPlan | undefined> => {
			signal.throwIfAborted();
			const acceptedTaints = fromLive ? liveAcceptedTaints : storeAcceptedTaints;
			metrics.candidateCertificates++;
			if (request.acceptProducer && !request.acceptProducer(certificate.producer)) return miss("producer_guarantee_incompatible");
			if (!certificateReplayable(certificate, acceptedTaints)) return miss("certificate_tainted");
			if (!contractOk || certificate.result.replayProfile !== "buffered_noninteractive") return miss("observation_contract_incompatible");
			const evidence = certificate.dependencyCertificate;
			if (!evidence.complete) return miss("validation_indeterminate", "trace_incomplete");
			let observation: DynamicDependencyValidation;
			metrics.pathsetsValidated++;
			if (!evidence.tree) {
				observation = { status: "valid", ...(request.validation?.collectProofs ? { proofs: new Map<string, ValidatedPathProof>() } : {}), filesRead: 0, bytesRead: 0 };
			} else {
				if (await checkStaleWitness(certificate.id, acceptedTaints, validate, evidence.taints)) return;
				observation = await validate(evidence, { ...request.validation, acceptedTaints, signal, failFast: true });
				metrics.filesRead += observation.filesRead;
				metrics.bytesRead += observation.bytesRead;
			}
			if (observation.status === "indeterminate") return miss("validation_indeterminate", observation.reason);
			if (observation.status === "stale") {
				if (observation.staleDependency)
					this.staleWitnesses.set(certificate.id, { complete: true, tree: createEvidenceTree([observation.staleDependency]), taints: evidence.taints });
				for (const changed of observation.changed) changedDependencies.add(changed);
				return miss("dependency_changed");
			}
			if (!(isNormalizedCertificate(certificate) && isNormalizedDependencyCertificate(evidence)) &&
				certificate.strongKey !== processStrongKey(certificate.weakKey, evidence))
				return miss("dependency_changed");
			const validation: ValidatedProcessInputs = {
				status: "valid",
				strongKey: certificate.strongKey,
				...(observation.proofs ? { proofs: observation.proofs } : {}),
				...(observation.compiledSeal ? { compiledSeal: observation.compiledSeal } : {}),
				...(observation.validatedNode ? { validatedNode: observation.validatedNode } : {}),
				...(observation.usedViews ? { usedViews: observation.usedViews } : {}),
				filesRead: observation.filesRead,
				bytesRead: observation.bytesRead,
			};
			let artifacts: VerifiedArtifactClosure | undefined;
			try {
				artifacts = await this.store.loadArtifacts(
					certificate,
					signal,
					fromLive ? request.live?.artifacts?.get(certificate.id) : undefined,
					this.residentArtifacts,
				);
			} catch { return miss("artifact_unreadable"); }
			if (signal.aborted) { await artifacts?.dispose(); signal.throwIfAborted(); }
			if (!artifacts) return miss("artifact_missing");
			metrics.artifactsLoaded += artifacts.artifacts;
			metrics.artifactBytesRead += artifacts.bytes;
			return { kind: "completed_replay", source: fromLive ? "live" : "l2", weakKey: certificate.weakKey, certificate, validation, artifacts, lookup: lookup() };
		};
		const matched = await withDependencyValidationScope(
			{
				readView: request.validation?.readView,
				signal,
				sharedCache: request.validation?.sharedCache,
				cacheVersion: request.validation?.cacheVersion,
				cacheChanges: request.validation?.cacheChanges,
				cacheDelta: request.validation?.cacheDelta,
			},
			async (validate): Promise<CompletedProcessPlan | undefined> => {
				const checkedIds = new Set<Sha256Digest>(request.excludedCertificates);
				for (const cert of live) {
					if (checkedIds.has(cert.id)) continue;
					checkedIds.add(cert.id);
					const plan = await validateAndLoad(cert, validate, true);
					if (plan) return plan;
				}
				if (live.length && request.includeStore !== true) return undefined;
				const skipStaleId = async (id: Sha256Digest): Promise<boolean> => {
					if (!(await checkStaleWitness(id, storeAcceptedTaints, validate))) return false;
					metrics.candidateCertificates++;
					metrics.pathsetsValidated++;
					return true;
				};
				for (const key of weakKeys) {
					if (!(await store.hasAnyWeakKey([key], request.executablePath, signal))) continue;
					for await (const cert of store.candidatesByWeakKey(
						key,
						request.executablePath,
						checkedIds,
						signal,
						skipStaleId,
					)) {
						checkedIds.add(cert.id);
						const plan = await validateAndLoad(cert, validate, false);
						if (plan) return plan;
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
}
interface ProcessInputView {
	readonly root: string;
	readonly baseline?: object;
	readonly hostBaseline?: WorkspaceHostBaseline;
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
	readonly lease: ComputationLease;
	/** Consumer demand attached specifically to this joinable cache handoff (separate from branch adoption). */
	readonly demand: ComputationLease;
	readonly computation?: TimelineInterval;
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
	readonly lease: ComputationLease;
	readonly demand?: ComputationLease;
	readonly executablePath: string;
	readonly commandKey?: string;
	readonly projectOutputs?: boolean;
	readonly isolatedVersion?: boolean;
	readonly advance?: ProcessHandoff["advance"];
}
type HandoffJoinMode = boolean | "delivered";
interface AcquireOptions<Plan> extends HandoffKeys {
	readonly commandKey?: string;
	readonly signal?: AbortSignal;
	readonly lookup: ProcessHandoffLookup<Plan>;
	readonly join?: HandoffJoinMode | (() => HandoffJoinMode);
	readonly inputs?: ProcessInputView;
	readonly waiterLease?: ComputationLease;
	readonly onRetryAfterDelivery?: () => void;
	/** A negative lookup may request capacity. Only a producer that owns execution may become joinable. */
	readonly acquireExecution?: (changed: AbortSignal) => Promise<void>;
	readonly producer?: ProcessProducer;
}
/** Owns completed process evidence and pending producers. */
export class ProcessHandoffRegistry {
	private readonly residents = new Map<ProcessHandoff, HandoffRecord>();
	private readonly active = new WeakMap<ComputationLease, Set<HandoffRecord>>();
	private readonly byKey = new Map<Sha256Digest, Set<HandoffRecord>>();
	private readonly byExecutable = new Map<string, Set<HandoffRecord>>();
	private readonly waiters = new Map<Sha256Digest, Set<(invalidateHistory?: boolean) => void>>();
	private readonly retainedEvidenceNodes = new Map<Sha256Digest, { readonly bytes: number; refs: number }>();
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
			if (record.state.status !== "completed" && !record.delivered) continue;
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
	mayHaveCommand(commandKey: string | undefined, executablePath: string, completedOnly = false): boolean {
		for (const record of this.byExecutable.get(executablePath) ?? []) {
			if (completedOnly && record.state.status !== "completed" && !record.delivered) continue;
			if (commandKey === undefined || !record.commandKey || record.commandKey === commandKey) return true;
		}
		return false;
	}
	withdraw(work?: ProcessHandoff): undefined {
		const record = work && this.residents.get(work);
		if (record?.state.status === "running") this.remove(record);
	}
	/** A lost receipt can leave independently started intervals. Never include the root in its own drain. */
	withdrawOwner(owner: ComputationLease, retain?: "independent") {
		const outputs: Promise<void>[] = [];
		for (const work of this.active.get(owner) ?? []) {
			if (work.state.status !== "running") continue;
			if (retain === "independent" && work.state.interval === "independent") outputs.push(work.completion);
			else this.withdraw(work);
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
			else if (newer && other.key === record.key && !other.isolatedVersion && other.lease !== record.lease &&
				other.lease.acceptsScope(other.scope, record.scope, true)) {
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
		for (const watchKey of watchKeys) addSetMap(this.waiters, watchKey, wake);
		const waiterLease = request.waiterLease ?? producer?.lease;
		const stopBoost = typeof request.join === "function"
			? waiterLease?.onBoost((boosted) => {
					if (boosted && !(request.join as () => HandoffJoinMode)()) wake(false);
				})
			: undefined;
		try {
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
				const records =
					watchKeys.length === 1
						? this.candidates(request.key)
						: [...new Set(watchKeys.flatMap((k) => this.candidates(k)))];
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
							if (record.state.status !== "running") return false;
							if (declined?.has(record) || record.isolatedVersion) return false;
							if (waiterLease && (record.lease === waiterLease || record.lease.reaches(waiterLease)))
								return false;
							if (joinMode === "delivered") return record.delivered;
							if (record.delivered) return true;
							return record.lease.acceptsScope(record.scope, scope, true);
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
						const releaseWait = waiterLease
							? waiterLease.waitOn(record.lease, { boosted: foreground, signal: stop })
							: record.lease.retain({ boosted: foreground, signal: stop });
						const releaseDemand = waiterLease
							? waiterLease.waitOn(record.demand, { boosted: foreground, signal: stop })
							: record.demand.retain({ boosted: foreground, signal: stop });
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
							releaseDemand();
							releaseWait();
						}
					}),
				);
				if (!stop.aborted) break;
			}
			return { kind: "miss", joined: waits.length > 0 };
		} finally {
			stopBoost?.();
			for (const watchKey of watchKeys) deleteSetMap(this.waiters, watchKey, wake);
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
		readonly lease?: ComputationLease;
		readonly scope?: ExecutionScope;
		readonly input: ProcessCertificateInput;
		readonly computation: TimelineInterval;
		readonly commandKey?: string;
		readonly signal?: AbortSignal;
		readonly sealed?: ProcessProvenanceCertificate;
		readonly persist?: boolean;
		readonly onPersisted?: () => void;
	}): Promise<boolean> {
		const { key, handoff, input, computation, scope, persist } = options;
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
		const compactBytes = Buffer.byteLength(serializedCertificateJson(candidate));
		const tree = candidate.dependencyCertificate.tree;
		const addedNodeBytes = tree
			? collectEvidenceNodes(tree).reduce(
					(total, node) => total + (this.retainedEvidenceNodes.has(node.id) ? 0 : node.ownBytes),
					0,
				)
			: 0;
		if (compactBytes + addedNodeBytes > maxAllowedBytes) return decline();
		const artifacts = await this.store.loadArtifacts(referencedArtifacts(candidate), signal, undefined, this.residentArtifacts);
		if (!artifacts) return decline();
		const bytes = compactBytes + artifacts.memoryBytes;
		if (bytes + addedNodeBytes > maxAllowedBytes || this.lifetime.sealed || signal?.aborted) {
			await artifacts.dispose();
			return decline();
		}
		const record = handoff ?? this.begin(options, {
			executablePath: options.executablePath, lease: options.lease ?? new ComputationLease(), commandKey: options.commandKey,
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
		if (!record || record.delivered) return;
		record.delivered = true;
		this.wakeRecord(record, false);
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
		const active = this.active.get(producer.lease) ?? new Set<HandoffRecord>();
		this.active.set(producer.lease, active);
		const record = {
			key: undefined as Sha256Digest | undefined,
			keys: [] as Sha256Digest[],
			completion,
			executablePath: producer.executablePath,
			commandKey: producer.commandKey,
			isolatedVersion: Boolean(producer.isolatedVersion),
			scope: snapshotExecutionScope(request.scope),
			lease: producer.lease,
			demand: producer.demand ?? new ComputationLease(),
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
		addSetMap(this.byExecutable, producer.executablePath, record);
		this.index(record, request);
		return record;
	}
	private index(record: HandoffRecord, keys: HandoffKeys) {
		const previous = record.keys;
		record.key = keys.key;
		record.keys = lookupKeys(keys);
		for (const key of previous) if (!record.keys.includes(key)) {
			deleteSetMap(this.byKey, key, record);
			this.wake(key);
		}
		for (const key of record.keys) addSetMap(this.byKey, key, record);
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
		const tree = result.candidate.dependencyCertificate.tree;
		if (tree) {
			for (const node of collectEvidenceNodes(tree)) {
				const existing = this.retainedEvidenceNodes.get(node.id);
				if (change === 1) {
					if (existing) existing.refs++;
					else {
						this.retainedEvidenceNodes.set(node.id, { bytes: node.ownBytes, refs: 1 });
						nodeDelta += node.ownBytes;
					}
				} else if (existing) {
					if (--existing.refs <= 0) {
						this.retainedEvidenceNodes.delete(node.id);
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
		for (const key of record.keys) deleteSetMap(this.byKey, key, record);
		deleteSetMap(this.byExecutable, record.executablePath, record);
		this.wakeRecord(record);
	}
	private trim(): void {
		let dirtyPinned = false;
		for (const record of this.residents.values()) {
			if (
				this.completedCount <= this.maxCompleted &&
				this.retainedBytes <= this.maxRetainedBytes &&
				this.storedBytes <= this.store.limits.maxBytes
			)
				return;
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
	createEvidenceTree,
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
	type EvidenceNode,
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

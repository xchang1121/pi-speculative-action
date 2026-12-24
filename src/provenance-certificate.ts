import { deepFreeze } from "./primitives.ts";
import { projectProcessEnvironment, speculativeConfig } from "./config-schema.ts";
import {
	type ArtifactReference,
	type ChunkedContentManifest,
	parseContentManifest,
	validateArtifact,
} from "./content-chunks.ts";
import { FILESYSTEM_OBSERVATION_FIELDS, type FilesystemObservationField } from "./filesystem-evidence.ts";
import {
	cloneSharedData,
	digestObject,
	nonNegativeCount as finiteTimestamp,
	isRecord,
	isSafeCount,
	isSha256Digest,
	type Sha256Digest,
	sha256Digest,
	stableEqual,
	stableStringify,
} from "./primitives.ts";
import { normalizeTimelineComputation, type SerializedTimelineComputation } from "./task-timing.ts";
import type { WorkspaceDirectoryState, WorkspaceFileMutation } from "./workspace-sandbox.ts";
export { validateArtifact, type ArtifactReference } from "./content-chunks.ts";
export interface SemanticEnvironmentEntry {
	readonly name: string;
	readonly present: boolean;
	readonly valueDigest?: Sha256Digest;
}
export interface InheritedFileDescriptor {
	readonly fd: number;
	readonly type:
		"closed" | "regular" | "null" | "directory" | "pipe" | "socket" | "eventfd" | "tty" | "device" | "other";
	readonly flagsDigest: Sha256Digest;
	readonly endpointDigest?: Sha256Digest;
	readonly contentDigest?: Sha256Digest;
	readonly eof?: boolean;
}
/** Static identity known immediately before one actual exec, independent of its parent shell. */
export interface ExecPrototype {
	readonly executablePath: string;
	/** Kernel invocation path and task name, distinct from the canonical image and argv[0]. */
	readonly invocation?: readonly [path: string, comm: string];
	readonly executableDigest: Sha256Digest;
	/** Digest of exact argv bytes; raw arguments are deliberately not persisted. */
	readonly argvDigest: Sha256Digest;
	readonly logicalCwd: string;
	/** Complete semantic environment; values are stored only as digests. */
	readonly environment: readonly SemanticEnvironmentEntry[];
	readonly environmentComplete: true;
	readonly umask: number;
	readonly processContextDigest: Sha256Digest;
	readonly byteStreamContextDigest?: Sha256Digest;
	readonly silentStderrContextDigest?: Sha256Digest;
	readonly distinctObservedStderr?: true;
	readonly observedOutputStreams?: true;
	readonly silentStderr?: true;
	readonly streamMetadataObserved?: boolean;
	readonly environmentContract?: {
		readonly mode: "exact" | "allowlist" | "denylist" | "isolated";
		readonly keys: readonly string[];
	};
	readonly stdin: {
		readonly type: "closed" | "bytes";
		readonly digest?: Sha256Digest;
		readonly eof: boolean;
	};
	readonly fileDescriptorTableComplete: true;
	readonly inheritedFDs: readonly InheritedFileDescriptor[];
	readonly platformFingerprint: string;
}
/** How the producer established evidence; deliberately excluded from semantic process identity. */
export interface ProcessProducerProof {
	readonly observer: {
		readonly provider: string;
		readonly fingerprint: Sha256Digest;
	};
	readonly execution:
		| {
				readonly authority: "actor";
		  }
		| {
				readonly authority: "speculative";
				readonly confinement: {
					readonly provider: string;
					readonly fingerprint: Sha256Digest;
				};
		  };
}
export type DependencyRole = "input" | "executable" | "shared_object";
export type DynamicDependency =
	/** A non-blocking lock it took: another holder would have refused it. */
	| {
			readonly kind: "lock";
			readonly path: string;
			readonly exclusive: boolean;
	  }
	/** A fixed loopback/wildcard port bound inside a hermetic CLONE_NEWNET: must be free on host. */
	| {
			readonly kind: "free_port";
			readonly path: string;
			readonly port: number;
	  }
	| {
			readonly kind: "file";
			readonly path: string;
			readonly role: DependencyRole;
			readonly contentDigest: Sha256Digest;
			readonly metadataDigest?: Sha256Digest;
			readonly aliases?: readonly string[];
	  }
	| {
			readonly kind: "directory";
			readonly path: string;
			/** Absent when the run only reached it (a lookup through it, chdir, realpath's readlink): its metadata alone. */
			readonly entriesDigest?: Sha256Digest;
			readonly metadataDigest?: Sha256Digest;
			/** Backend-private names omitted from both capture and validation. */
			readonly excludedEntries?: readonly string[];
	  }
	| {
			readonly kind: "absence";
			readonly path: string;
			/** Optional parent enumeration observed at lookup time. */
			readonly parentEntriesDigest?: Sha256Digest;
			readonly parentExcludedEntries?: readonly string[];
			/** True only when proven exclusively created and removed by this run with no prior observation. */
			readonly ephemeral?: true;
	  }
	| {
			readonly kind: "symlink";
			readonly path: string;
			readonly target: string;
			readonly targetDigest: Sha256Digest;
	  }
	| {
			/** Exact successful stat(2) result; content equality alone cannot prove this observation. */
			readonly kind: "metadata";
			readonly path: string;
			readonly followSymlinks: boolean;
			readonly digest: Sha256Digest;
			/** The fields a partial statx reported, in declaration order; absent means all of them. */
			readonly fields?: readonly FilesystemObservationField[];
	  };
export type DependencyContinuityStrength = "binding" | "non_atime" | "version";
/** Minimum continuity proof required by a recorded dependency: binding < non_atime < version. */
export function dependencyContinuityStrength(
	dependency: DynamicDependency,
	ephemeralAbsence = false,
): DependencyContinuityStrength {
	if (dependency.kind === "metadata")
		return !dependency.fields || dependency.fields.includes("atimeNs") ? "version" : "non_atime";
	if (dependency.kind === "directory" && dependency.entriesDigest === undefined) return "binding";
	if (dependency.kind === "absence" && (ephemeralAbsence || dependency.ephemeral === true)) return "binding";
	return "non_atime";
}
export type ProvenanceTaint = (typeof import("./config-schema.ts").PROVENANCE_TAINTS)[number];
export interface DynamicDependencyCertificate {
	readonly complete: boolean;
	readonly dependencies: readonly DynamicDependency[];
	readonly taints: readonly ProvenanceTaint[];
}
/** Content-addressed, path-compressed Merkle node of pure read-only dependencies shared across certificates. */
export interface DependencyBundle {
	readonly id: Sha256Digest;
	readonly ownDependencies: readonly DynamicDependency[];
	readonly children: readonly DependencyBundle[];
	readonly json: string;
	readonly ownBytes: number;
	readonly size: number;
	readonly ownIdentities: ReadonlySet<string>;
	readonly identities: ReadonlySet<string>;
	readonly dependencies: readonly DynamicDependency[];
}
export function isBundleEligible(dependency: DynamicDependency): boolean {
	return dependency.kind === "file"
		? !dependency.aliases?.length
		: dependency.kind === "directory" || dependency.kind === "symlink" || dependency.kind === "metadata";
}
/** Exact state on one side of a replayable workspace transition. */
export type WorkspaceEffectState =
	| {
			readonly kind: "absent";
	  }
	/** `modified` is the file's modification time in nanoseconds, which a replay restores. */
	| {
			readonly kind: "file";
			readonly data: ArtifactReference | ChunkedContentManifest;
			readonly mode: number;
			readonly modified?: string;
	  }
	| ({
			readonly kind: "directory";
	  } & WorkspaceDirectoryState)
	| {
			readonly kind: "symlink";
			readonly target: string;
			readonly targetDigest: Sha256Digest;
	  };
export type OrderedEffectEvent =
	| {
			readonly sequence: number;
			readonly kind: "output";
			readonly fd: 1 | 2;
			readonly data: ArtifactReference;
	  }
	| ({
			readonly sequence: number;
			readonly kind: "workspace";
			readonly path: string;
			readonly before: WorkspaceEffectState;
			readonly after: WorkspaceEffectState;
	  } & WorkspaceFileMutation);
export type ExitOutcome =
	| {
			readonly kind: "code";
			readonly code: number;
	  }
	| {
			readonly kind: "signal";
			readonly signal: number;
			readonly coreDumped: boolean;
	  };
export const OUTPUT_STATUS_FLAG_MASK = 0o2000 | 0o4000;
export interface ProcessResultRecord {
	readonly exit: ExitOutcome;
	readonly replayProfile: "buffered_noninteractive";
	readonly streamMetadataObserved?: boolean;
	/** Final O_APPEND | O_NONBLOCK status flags applied to [stdout, stderr] when altered by execution. */
	readonly outputStatusFlags?: readonly [number, number];
	/** Producer process wall time; observational only and never used to authorize replay. */
	readonly observedProcessMs?: number;
	/** Original calculation graph; optional accounting metadata, never replay authority. */
	readonly computation?: SerializedTimelineComputation;
	/** Globally ordered output and filesystem effects. */
	readonly journal: readonly OrderedEffectEvent[];
}
/** Immutable completed-execution evidence indexed by WeakKey and validated into StrongKey. */
export interface ProcessProvenanceCertificate {
	readonly id: Sha256Digest;
	readonly weakKey: Sha256Digest;
	readonly strongKey: Sha256Digest;
	readonly prototype: ExecPrototype;
	readonly producer: ProcessProducerProof;
	readonly dependencyCertificate: DynamicDependencyCertificate;
	readonly result: ProcessResultRecord;
	readonly createdAt: number;
}
export interface ProcessPrototypeInput extends Omit<
	ExecPrototype,
	"argvDigest" | "environment" | "environmentComplete"
> {
	readonly argv: readonly string[] | Uint8Array;
	readonly environment: Readonly<Record<string, string | undefined>>;
}
export function createExecPrototype(input: ProcessPrototypeInput): ExecPrototype {
	const { argv, ...identity } = input;
	const argvDigest = sha256Digest(argv instanceof Uint8Array ? argv : stableStringify(argv));
	const policy = speculativeConfig().processReuse;
	const contract = input.environmentContract ?? {
		mode: policy.environmentMode,
		keys: policy.environmentKeys,
	};
	return normalizePrototype({
		...identity,
		argvDigest,
		environmentComplete: true,
		environmentContract: {
			mode: contract.mode,
			keys: [...contract.keys].sort(),
		},
		environment: Object.entries(
			projectProcessEnvironment(
				Object.fromEntries(
					Object.entries(input.environment).filter(
						(entry): entry is [string, string] => entry[1] !== undefined,
					),
				),
				{
					environmentMode: contract.mode,
					environmentKeys: contract.keys,
					isolatedEnvironment: policy.isolatedEnvironment,
				},
			),
		).map(([name, value]): SemanticEnvironmentEntry =>
			value === undefined
				? { name, present: false }
				: { name, present: true, valueDigest: sha256Digest(value) },
		),
	});
}
/** Project byte-only output, optionally requiring distinct observed stderr with no emitted bytes. */
function streamPrototype(prototype: ExecPrototype, silentStderr: boolean): ExecPrototype | undefined {
	const context = silentStderr ? prototype.silentStderrContextDigest : prototype.byteStreamContextDigest;
	if (
		!context ||
		prototype.inheritedFDs.some(
			(descriptor) =>
				descriptor.fd > 2 || (descriptor.fd > 0 && !["pipe", "socket", "regular", "device"].includes(descriptor.type)),
		)
	)
		return;
	return normalizePrototype({
		...prototype,
		processContextDigest: context,
		byteStreamContextDigest: silentStderr ? undefined : context,
		silentStderrContextDigest: silentStderr ? context : undefined,
		distinctObservedStderr: undefined,
		observedOutputStreams: undefined,
		streamMetadataObserved: false,
		silentStderr: silentStderr ? true : undefined,
		// All descriptor digests include the context. Retain stdin and unrelated device identities.
		inheritedFDs: prototype.inheritedFDs.map((descriptor) => ({
			...(silentStderr && descriptor.fd === 2
				? { fd: 2, type: "null" as const }
				: descriptor.fd === 0 || descriptor.type === "device"
					? descriptor
					: { fd: descriptor.fd, type: "pipe" as const }),
			flagsDigest: sha256Digest(context + "\0" + descriptor.fd),
		})),
	});
}
export function byteStreamPrototype(prototype: ExecPrototype): ExecPrototype | undefined {
	return streamPrototype(prototype, false);
}
export function silentStderrPrototype(prototype: ExecPrototype): ExecPrototype | undefined {
	return streamPrototype(prototype, true);
}
export function processWeakKey(prototype: ExecPrototype): Sha256Digest {
	return digestObject({ prototype: normalizePrototype(prototype) });
}
/** Necessary exact match key on canonical executable path and argv digest for fast non-matching pre-filters. */
export function processCommandKey(executablePath: string, argvOrDigest: readonly string[] | Sha256Digest): string {
	const digest = typeof argvOrDigest === "string" ? argvOrDigest : sha256Digest(stableStringify(argvOrDigest));
	return `${executablePath}\0${digest}`;
}
export function processStrongKey(
	weakKey: Sha256Digest,
	certificate: DynamicDependencyCertificate,
): Sha256Digest {
	return digestObject({
		weakKey,
		dependencies: normalizeDependencies(certificate.dependencies),
	});
}
export type ProcessCertificateInput = Pick<
	ProcessProvenanceCertificate,
	"prototype" | "producer" | "dependencyCertificate" | "result"
> & {
	readonly createdAt?: number;
};
export function normalizeDependencyCertificate(evidence: DynamicDependencyCertificate): DynamicDependencyCertificate {
	if (normalizedDependencyCertificates.has(evidence)) return evidence;
	const { list: dependencies, byIdentity } = normalizeDependenciesIndexed(evidence.dependencies);
	const dependencyCertificate = deepFreeze({
		complete: evidence.complete === true,
		dependencies,
		taints: [...new Set(evidence.taints)].sort(),
	});
	normalizedDependencyCertificates.add(dependencyCertificate);
	const bundle = attachedHostBundles.get(evidence);
	if (
		bundle &&
		bundle.size <= dependencies.length &&
		collectDependencyBundleNodes(bundle).every((node) =>
			node.ownDependencies.every((dep) => {
				const existing = byIdentity.get(dynamicDependencyIdentity(dep));
				return existing === dep || (existing !== undefined && stableEqual(existing, dep));
			}),
		)
	)
		attachedHostBundles.set(dependencyCertificate, bundle);
	return dependencyCertificate;
}
export function sealProcessCertificate(input: ProcessCertificateInput): ProcessProvenanceCertificate {
	if (normalizedCertificates.has(input)) return input as ProcessProvenanceCertificate;
	const prototype = normalizePrototype(input.prototype);
	const producer = normalizeProducerProof(input.producer);
	normalizedProducers.add(producer);
	const dependencyCertificate = normalizeDependencyCertificate(input.dependencyCertificate);
	const result = normalizedResults.has(input.result) ? input.result : normalizeResult(input.result, prototype);
	normalizedResults.add(result);
	// These records are already captured and validated; public key functions still normalize raw callers.
	const weakKey = digestObject({ prototype });
	const strongKey = sha256Digest(
		`{"dependencies":${serializedDependenciesJson(dependencyCertificate.dependencies)},"weakKey":${JSON.stringify(weakKey)}}`,
	);
	const createdAt = finiteTimestamp(input.createdAt ?? Date.now());
	const body = {
		weakKey,
		strongKey,
		prototype,
		producer,
		dependencyCertificate,
		result,
		createdAt,
	};
	const sealed = deepFreeze({ ...body, id: certificateContentKey(body) });
	normalizedCertificates.add(sealed);
	return sealed;
}
export function parseProcessCertificate(value: unknown): ProcessProvenanceCertificate | undefined {
	if (!isRecord(value)) return undefined;
	if (normalizedCertificates.has(value)) return value as unknown as ProcessProvenanceCertificate;
	const candidate = value as Partial<ProcessProvenanceCertificate>;
	if (
		!isSha256Digest(candidate.id) ||
		!candidate.prototype ||
		!candidate.producer ||
		!candidate.dependencyCertificate ||
		!candidate.result
	)
		return undefined;
	try {
		const sealed = sealProcessCertificate(candidate as ProcessProvenanceCertificate);
		if (
			sealed.id !== candidate.id ||
			sealed.weakKey !== candidate.weakKey ||
			sealed.strongKey !== candidate.strongKey
		)
			return undefined;
		return sealed;
	} catch {
		return undefined;
	}
}
function certificateContentKey(certificate: Omit<ProcessProvenanceCertificate, "id">): Sha256Digest {
	const { createdAt: _createdAt, dependencyCertificate, producer, prototype, result, strongKey, weakKey } = certificate;
	// Observational timing must not split otherwise identical reusable results.
	const { observedProcessMs: _observedProcessMs, computation: _computation, ...semanticResult } = result;
	const dcJson = `{"complete":${dependencyCertificate.complete},"dependencies":${serializedDependenciesJson(dependencyCertificate.dependencies)},"taints":${JSON.stringify(dependencyCertificate.taints)}}`;
	return sha256Digest(
		`{"dependencyCertificate":${dcJson},"producer":${stableStringify(producer)},"prototype":${stableStringify(prototype)},"result":${stableStringify(semanticResult)},"strongKey":${JSON.stringify(strongKey)},"weakKey":${JSON.stringify(weakKey)}}`,
	);
}
export function referencedArtifacts(
	certificate: Pick<ProcessCertificateInput, "result">,
): readonly ArtifactReference[] {
	const unique = new Map<Sha256Digest, ArtifactReference>();
	for (const event of certificate.result.journal) {
		if (event.kind === "output") unique.set(event.data.digest, event.data);
		else
			for (const state of [event.before, event.after]) {
				if (state.kind === "file")
					for (const reference of "chunks" in state.data ? state.data.chunks : [state.data])
						if (reference) unique.set(reference.digest, reference);
			}
	}
	return [...unique.values()];
}
export function certificateReplayable(
	certificate: Pick<ProcessCertificateInput, "prototype" | "dependencyCertificate" | "result">,
	acceptedTaints: readonly ProvenanceTaint[] = [],
): boolean {
	const stdinReplayable =
		certificate.prototype.stdin.type === "closed" ||
		(isSha256Digest(certificate.prototype.stdin.digest) && certificate.prototype.stdin.eof);
	const accepted = new Set(acceptedTaints);
	return (
		completedResult(certificate.result) &&
		certificate.prototype.inheritedFDs.every((descriptor) => descriptor.fd <= 2) &&
		certificate.dependencyCertificate.complete &&
		certificate.dependencyCertificate.taints.every((taint) => accepted.has(taint)) &&
		certificate.prototype.environmentComplete &&
		certificate.prototype.fileDescriptorTableComplete &&
		stdinReplayable
	);
}
// Only this module's owned, validated records may skip capture, never arbitrary frozen inputs.
const normalizedCertificates = new WeakSet<object>();
const normalizedDependencyCertificates = new WeakSet<DynamicDependencyCertificate>();
const normalizedDeps = new WeakSet<DynamicDependency>();
const attachedHostBundles = new WeakMap<DynamicDependencyCertificate, DependencyBundle>();
const cachedDependenciesJson = new WeakMap<readonly DynamicDependency[], string>();
const cachedCertificatesJson = new WeakMap<ProcessProvenanceCertificate, string>();
const cachedCompactCertificatesJson = new WeakMap<
	ProcessProvenanceCertificate,
	{ readonly encoded: string; readonly bundle?: DependencyBundle }
>();
const internedBundles = new Map<Sha256Digest, WeakRef<DependencyBundle>>();
const bundleCleanup = new FinalizationRegistry<Sha256Digest>((id) => {
	const ref = internedBundles.get(id);
	if (ref && !ref.deref()) internedBundles.delete(id);
});
const normalizedPrototypes = new WeakSet<ExecPrototype>();
const normalizedProducers = new WeakSet<ProcessProducerProof>();
const normalizedResults = new WeakSet<ProcessResultRecord>();
export function internedDependencyBundle(id: Sha256Digest): DependencyBundle | undefined {
	return internedBundles.get(id)?.deref();
}
export function collectDependencyBundleNodes(root: DependencyBundle | undefined): readonly DependencyBundle[] {
	if (!root) return [];
	if (!root.children.length) return [root];
	const visited = new Set<Sha256Digest>();
	const ordered: DependencyBundle[] = [];
	const visit = (node: DependencyBundle) => {
		if (visited.has(node.id)) return;
		visited.add(node.id);
		for (const child of node.children) visit(child);
		ordered.push(node);
	};
	visit(root);
	return ordered;
}
export function createDependencyTreeNode(
	ownDependencies: readonly DynamicDependency[],
	children: readonly DependencyBundle[] = [],
): DependencyBundle | undefined {
	const own = ownDependencies.length ? Object.freeze(normalizeDependencies(ownDependencies)) : EMPTY_DEPS;
	const uniqueChildren = new Map<Sha256Digest, DependencyBundle>();
	for (const child of children) if (child.size > 0 && !uniqueChildren.has(child.id)) uniqueChildren.set(child.id, child);
	const sortedChildren = uniqueChildren.size
		? Object.freeze([...uniqueChildren.values()].sort((a, b) => a.id.localeCompare(b.id)))
		: EMPTY_BUNDLE_CHILDREN;
	if (!own.length && !sortedChildren.length) return undefined;
	if (!own.length && sortedChildren.length === 1) return sortedChildren[0]!;
	const json = !sortedChildren.length
		? serializedDependenciesJson(own)
		: `{"c":${JSON.stringify(sortedChildren.map((child) => child.id))},"d":${serializedDependenciesJson(own)}}`;
	const id = sha256Digest(json);
	const existing = internedBundles.get(id)?.deref();
	if (existing) return existing;
	const ownBytes = Buffer.byteLength(json);
	const size = own.length + sortedChildren.reduce((total, child) => total + child.size, 0);
	const ownIdentities = new Set(own.map(dynamicDependencyIdentity));
	let allDependencies: readonly DynamicDependency[] | undefined = !sortedChildren.length ? own : undefined;
	let allIdentities: ReadonlySet<string> | undefined = !sortedChildren.length ? ownIdentities : undefined;
	const bundle: DependencyBundle = Object.freeze({
		id,
		ownDependencies: own,
		children: sortedChildren,
		json,
		ownBytes,
		size,
		ownIdentities,
		get dependencies(): readonly DynamicDependency[] {
			if (!allDependencies) {
				const flat: DynamicDependency[] = [];
				for (const node of collectDependencyBundleNodes(bundle)) {
					for (const dep of node.ownDependencies) flat.push(dep);
				}
				allDependencies = Object.freeze(flat);
			}
			return allDependencies;
		},
		get identities(): ReadonlySet<string> {
			if (!allIdentities) {
				const set = new Set<string>();
				for (const node of collectDependencyBundleNodes(bundle)) {
					for (const key of node.ownIdentities) set.add(key);
				}
				allIdentities = set;
			}
			return allIdentities;
		},
	});
	internedBundles.set(id, new WeakRef(bundle));
	bundleCleanup.register(bundle, id);
	return bundle;
}
const EMPTY_DEPS: readonly DynamicDependency[] = Object.freeze([]);
const EMPTY_BUNDLE_CHILDREN: readonly DependencyBundle[] = Object.freeze([]);
interface DependencyTrieNode {
	readonly own: DynamicDependency[];
	readonly children: Map<string, DependencyTrieNode>;
}
export function createDependencyBundle(dependencies: readonly DynamicDependency[]): DependencyBundle | undefined {
	if (!dependencies.length) return undefined;
	const root: DependencyTrieNode = { own: [], children: new Map() };
	for (const dep of dependencies) {
		const rawPath = "path" in dep ? dep.path : "";
		const slashIdx = rawPath.lastIndexOf("/");
		const dir = slashIdx > 0 ? rawPath.slice(0, slashIdx) : "";
		let cursor = root;
		if (dir) {
			let start = dir.charCodeAt(0) === 47 ? 1 : 0;
			while (start < dir.length) {
				const nextSlash = dir.indexOf("/", start);
				const end = nextSlash < 0 ? dir.length : nextSlash;
				if (end > start) {
					const seg = dir.slice(start, end);
					let child = cursor.children.get(seg);
					if (!child) cursor.children.set(seg, (child = { own: [], children: new Map() }));
					cursor = child;
				}
				start = end + 1;
			}
		}
		cursor.own.push(dep);
	}
	const build = (node: DependencyTrieNode): DependencyBundle | undefined => {
		const childBundles: DependencyBundle[] = [];
		for (const child of node.children.values()) {
			const built = build(child);
			if (built) childBundles.push(built);
		}
		return createDependencyTreeNode(node.own, childBundles);
	};
	return build(root);
}
export function attachHostBundle<T extends DynamicDependencyCertificate>(
	certificate: T,
	bundle: DependencyBundle | undefined,
): T {
	if (bundle?.size) attachedHostBundles.set(certificate, bundle);
	return certificate;
}
export function hostBundleOf(certificate: DynamicDependencyCertificate): DependencyBundle | undefined {
	return attachedHostBundles.get(certificate);
}
function serializedDependenciesJson(dependencies: readonly DynamicDependency[]): string {
	let json = cachedDependenciesJson.get(dependencies);
	if (json === undefined) {
		json = stableStringify(dependencies);
		cachedDependenciesJson.set(dependencies, json);
	}
	return json;
}
function formatCertificateJson(certificate: ProcessProvenanceCertificate, dcJson: string): string {
	const { createdAt, id, producer, prototype, result, strongKey, weakKey } = certificate;
	return `{"createdAt":${stableStringify(createdAt)},"dependencyCertificate":${dcJson},"id":${JSON.stringify(id)},"producer":${stableStringify(producer)},"prototype":${stableStringify(prototype)},"result":${stableStringify(result)},"strongKey":${JSON.stringify(strongKey)},"weakKey":${JSON.stringify(weakKey)}}`;
}
export function serializedCertificateJson(certificate: ProcessProvenanceCertificate): string {
	let json = cachedCertificatesJson.get(certificate);
	if (json === undefined) {
		const { complete, dependencies, taints } = certificate.dependencyCertificate;
		json = formatCertificateJson(
			certificate,
			`{"complete":${complete},"dependencies":${serializedDependenciesJson(dependencies)},"taints":${JSON.stringify(taints)}}`,
		);
		cachedCertificatesJson.set(certificate, json);
	}
	return json;
}
export function serializedCompactCertificateJson(certificate: ProcessProvenanceCertificate): {
	readonly encoded: string;
	readonly bundle?: DependencyBundle;
} {
	const cached = cachedCompactCertificatesJson.get(certificate);
	if (cached) return cached;
	const bundle = attachedHostBundles.get(certificate.dependencyCertificate);
	const compact = !bundle?.size
		? { encoded: serializedCertificateJson(certificate) }
		: (() => {
				const { complete, dependencies, taints } = certificate.dependencyCertificate;
				const covered = bundle.identities;
				const inline = dependencies.filter((dep) => !covered.has(dynamicDependencyIdentity(dep)));
				const dcJson = `{"complete":${complete},"dependencies":${stableStringify(inline)},"hostBundle":${JSON.stringify(bundle.id)},"taints":${JSON.stringify(taints)}}`;
				return { encoded: formatCertificateJson(certificate, dcJson), bundle };
			})();
	cachedCompactCertificatesJson.set(certificate, compact);
	return compact;
}
export function isNormalizedCertificate(value: unknown): value is ProcessProvenanceCertificate {
	return typeof value === "object" && value !== null && normalizedCertificates.has(value);
}
export function isNormalizedDependencyCertificate(value: DynamicDependencyCertificate): boolean {
	return normalizedDependencyCertificates.has(value);
}
const standardDescriptorFields = new Set<string>([
	"fd", "type", "flagsDigest", "endpointDigest", "contentDigest", "eof",
] satisfies (keyof InheritedFileDescriptor)[]);
function normalizePrototype(input: ExecPrototype): ExecPrototype {
	if (normalizedPrototypes.has(input)) return input;
	const {
		executablePath,
		executableDigest,
		argvDigest,
		logicalCwd,
		platformFingerprint,
		umask,
		processContextDigest,
		environmentComplete,
		fileDescriptorTableComplete,
		environment: rawEnvironment,
		inheritedFDs: rawDescriptors,
		stdin: rawStdin,
	} = input;
	const invocation = input.invocation ?? [
		executablePath,
		Buffer.from(executablePath.split("/").at(-1)!).subarray(0, 15).toString(),
	];
	if (
		!Array.isArray(invocation) ||
		invocation.length !== 2 ||
		invocation.some((value) => typeof value !== "string" || !value || value.includes("\0"))
	)
		throw new Error("invalid process invocation context");
	const stdin = cloneSharedData({ ...rawStdin });
	if (!environmentComplete) throw new Error("process prototype requires a complete environment");
	if (!fileDescriptorTableComplete) throw new Error("process prototype requires a complete descriptor table");
	if (
		!validLogicalPath(executablePath) ||
		!validLogicalPath(logicalCwd) ||
		typeof platformFingerprint !== "string" ||
		!platformFingerprint
	) {
		throw new Error("process prototype identity is incomplete");
	}
	if (!isSafeCount(umask, 0, 0o777)) throw new Error("process prototype umask is invalid");
	for (const digest of [executableDigest, argvDigest, processContextDigest]) {
		if (!isSha256Digest(digest)) throw new Error("process prototype contains an invalid digest");
	}
	const environmentNames = new Set<string>();
	const environment = [...rawEnvironment]
		.map((entry) => {
			const { name, present } = entry;
			const valueDigest = present ? entry.valueDigest : undefined;
			if (!name || name.includes("=") || name.includes("\0") || (present && !isSha256Digest(valueDigest))) {
				throw new Error("process prototype environment is incomplete");
			}
			if (environmentNames.has(name)) throw new Error(`duplicate semantic environment entry ${name}`);
			environmentNames.add(name);
			return present
				? { name, present: true as const, valueDigest: valueDigest! }
				: { name, present: false as const };
		})
		.sort((left, right) => (left.name < right.name ? -1 : left.name > right.name ? 1 : 0));
	const descriptors = new Set<number>();
	const inheritedFDs = rawDescriptors
		.map((source) => {
			if (
				!isSafeCount(source.fd, 0, 2) ||
				descriptors.has(source.fd) ||
				!Object.keys(source).every((field) => standardDescriptorFields.has(field))
			)
				throw new Error("inherited descriptor state is unsupported");
			for (const digest of [source.flagsDigest, source.endpointDigest, source.contentDigest])
				if (digest !== undefined && !isSha256Digest(digest)) throw new Error("invalid descriptor digest");
			if (!isSha256Digest(source.flagsDigest)) throw new Error("descriptor flags are missing");
			descriptors.add(source.fd);
			return cloneSharedData({ ...source });
		})
		.sort((left, right) => left.fd - right.fd);
	if (
		!rawStdin ||
		typeof stdin.eof !== "boolean" ||
		(stdin.type === "bytes" && !isSha256Digest(stdin.digest)) ||
		(stdin.digest !== undefined && !isSha256Digest(stdin.digest))
	) {
		throw new Error("process stdin identity is invalid");
	}
	if (input.byteStreamContextDigest !== undefined && !isSha256Digest(input.byteStreamContextDigest))
		throw new Error("invalid stream context");
	if (input.silentStderrContextDigest !== undefined && !isSha256Digest(input.silentStderrContextDigest))
		throw new Error("invalid silent-stderr context");
	if (input.distinctObservedStderr !== undefined && input.distinctObservedStderr !== true)
		throw new Error("invalid distinct stderr flag");
	if (input.observedOutputStreams !== undefined && input.observedOutputStreams !== true)
		throw new Error("invalid observed output streams flag");
	if (input.silentStderr !== undefined && input.silentStderr !== true)
		throw new Error("invalid silent-stderr flag");
	if (input.streamMetadataObserved !== undefined && typeof input.streamMetadataObserved !== "boolean")
		throw new Error("invalid stream observation");
	if (
		input.environmentContract &&
		(!["exact", "allowlist", "denylist", "isolated"].includes(input.environmentContract.mode) ||
			!Array.isArray(input.environmentContract.keys) ||
			input.environmentContract.keys.some((key) => typeof key !== "string"))
	)
		throw new Error("invalid environment contract");
	const prototype: ExecPrototype = deepFreeze({
		executablePath,
		invocation: [...invocation] as [string, string],
		executableDigest,
		argvDigest,
		logicalCwd,
		environment,
		environmentComplete: true,
		umask,
		processContextDigest,
		...(input.byteStreamContextDigest ? { byteStreamContextDigest: input.byteStreamContextDigest } : {}),
		...(input.silentStderrContextDigest ? { silentStderrContextDigest: input.silentStderrContextDigest } : {}),
		...(input.distinctObservedStderr === true ? { distinctObservedStderr: true as const } : {}),
		...(input.observedOutputStreams === true ? { observedOutputStreams: true as const } : {}),
		...(input.silentStderr === true ? { silentStderr: true as const } : {}),
		...(input.streamMetadataObserved === false ? { streamMetadataObserved: false } : {}),
		...(input.environmentContract
			? {
					environmentContract: {
						mode: input.environmentContract.mode,
						keys: [...input.environmentContract.keys],
					},
				}
			: {}),
		stdin,
		fileDescriptorTableComplete: true,
		inheritedFDs,
		platformFingerprint,
	});
	normalizedPrototypes.add(prototype);
	return prototype;
}
function normalizeProducerProof(proof: ProcessProducerProof): ProcessProducerProof {
	if (normalizedProducers.has(proof)) return proof;
	if (
		!proof ||
		!validProvider(proof.observer?.provider) ||
		!isSha256Digest(proof.observer?.fingerprint) ||
		(proof.execution?.authority !== "actor" && proof.execution?.authority !== "speculative")
	) {
		throw new Error("process producer proof is incomplete");
	}
	if (proof.execution.authority === "actor")
		return deepFreeze({
			observer: { ...proof.observer },
			execution: { authority: "actor" },
		});
	if (
		!validProvider(proof.execution.confinement?.provider) ||
		!isSha256Digest(proof.execution.confinement?.fingerprint)
	) {
		throw new Error("speculative process producer requires confinement proof");
	}
	return deepFreeze({
		observer: { ...proof.observer },
		execution: {
			authority: "speculative",
			confinement: { ...proof.execution.confinement },
		},
	});
}
function validProvider(value: unknown): value is string {
	return typeof value === "string" && value.length > 0 && !value.includes("\0");
}
function normalizeDependenciesIndexed(dependencies: readonly DynamicDependency[]): {
	readonly list: DynamicDependency[];
	readonly byIdentity: Map<string, DynamicDependency>;
} {
	const seen = new Map<string, DynamicDependency>();
	for (const source of dependencies) {
		let dependency: DynamicDependency;
		if (normalizedDeps.has(source)) {
			dependency = source;
		} else {
			const cloned = { ...source };
			if (cloned.kind === "directory" && Array.isArray(cloned.excludedEntries)) {
				cloned.excludedEntries = Object.freeze([...new Set(cloned.excludedEntries)].sort());
			}
			if (cloned.kind === "absence" && Array.isArray(cloned.parentExcludedEntries)) {
				cloned.parentExcludedEntries = Object.freeze([...new Set(cloned.parentExcludedEntries)].sort());
			}
			validateDependency(cloned);
			dependency = deepFreeze(cloned);
			normalizedDeps.add(dependency);
		}
		const identity = dynamicDependencyIdentity(dependency);
		const existing = seen.get(identity);
		if (existing !== undefined && existing !== dependency && !stableEqual(existing, dependency))
			throw new Error(`conflicting dependency evidence for ${identity}`);
		seen.set(identity, dependency);
	}
	return { list: [...seen.keys()].sort().map((identity) => seen.get(identity)!), byIdentity: seen };
}
function normalizeDependencies(dependencies: readonly DynamicDependency[]): DynamicDependency[] {
	return normalizeDependenciesIndexed(dependencies).list;
}
export function dynamicDependencyIdentity(dependency: DynamicDependency): string {
	return dependency.kind === "metadata"
		? `${dependency.kind}:${dependency.followSymlinks ? "follow" : "nofollow"}:${dependency.fields ? `${dependency.fields.join(",")}:` : ""}${dependency.path}`
		: `${dependency.kind}:${dependency.path}`;
}
function validateDependency(dependency: DynamicDependency): void {
	if (!dependency || typeof dependency !== "object") throw new Error("invalid dynamic dependency");
	if (!validLogicalPath(dependency.path)) throw new Error("invalid dependency path");
	if (!validDependencyFields(dependency)) {
		const kind = dependency.kind === "absence" ? "negative" : dependency.kind;
		throw new Error(`invalid ${kind} dependency`);
	}
}
function validDependencyFields(dependency: DynamicDependency): boolean {
	switch (dependency.kind) {
		case "file":
			return (
				["input", "executable", "shared_object"].includes(dependency.role) &&
				isSha256Digest(dependency.contentDigest) &&
				optionalDigest(dependency.metadataDigest) &&
				(dependency.aliases === undefined || validAliases(dependency.aliases, dependency.path))
			);
		case "directory":
			return (
				(dependency.entriesDigest === undefined
					? dependency.metadataDigest !== undefined
					: isSha256Digest(dependency.entriesDigest)) &&
				optionalDigest(dependency.metadataDigest) &&
				validExcludedEntries(dependency.excludedEntries)
			);
		case "absence":
			return (
				optionalDigest(dependency.parentEntriesDigest) &&
				validExcludedEntries(dependency.parentExcludedEntries) &&
				(dependency.ephemeral === undefined || dependency.ephemeral === true)
			);
		case "lock":
			return typeof dependency.exclusive === "boolean";
		case "free_port":
			return isSafeCount(dependency.port, 1, 65535);
		case "symlink":
			return (
				!!dependency.target && !dependency.target.includes("\0") && isSha256Digest(dependency.targetDigest)
			);
		case "metadata":
			return (
				typeof dependency.followSymlinks === "boolean" &&
				isSha256Digest(dependency.digest) &&
				(dependency.fields === undefined ||
					(Array.isArray(dependency.fields) &&
						dependency.fields.length > 0 &&
						dependency.fields.join() ===
							FILESYSTEM_OBSERVATION_FIELDS.filter((field) => dependency.fields!.includes(field)).join()))
			);
		default:
			throw new Error("invalid dynamic dependency kind");
	}
}
function optionalDigest(value: Sha256Digest | undefined): boolean {
	return value === undefined || isSha256Digest(value);
}
function validExcludedEntries(entries: readonly string[] | undefined): boolean {
	return (
		entries === undefined ||
		(Array.isArray(entries) &&
			entries.every(
				(entry) =>
					typeof entry === "string" &&
					entry.length > 0 &&
					entry !== "." &&
					entry !== ".." &&
					!entry.includes("/") &&
					!entry.includes("\0"),
			))
	);
}
const resultFields = new Set<string>([
	"exit", "replayProfile", "streamMetadataObserved", "outputStatusFlags", "observedProcessMs", "computation", "journal",
] satisfies (keyof ProcessResultRecord)[]);
function completedResult(result: ProcessResultRecord): boolean {
	return !!result.exit && Object.keys(result).every((field) => resultFields.has(field));
}
function normalizeResult(result: ProcessResultRecord, prototype: ExecPrototype): ProcessResultRecord {
	const computation = normalizeTimelineComputation(result.computation);
	if (result.replayProfile !== "buffered_noninteractive") throw new Error("unsupported replay profile");
	if (!completedResult(result)) throw new Error("invalid completed process result");
	if (
		result.exit.kind === "code"
			? !isSafeCount(result.exit.code, 0, 255)
			: result.exit.kind !== "signal" ||
				!isSafeCount(result.exit.signal, 1, 64) ||
				typeof result.exit.coreDumped !== "boolean"
	)
		throw new Error("invalid process exit outcome");
	if (
		result.observedProcessMs !== undefined &&
		(!Number.isFinite(result.observedProcessMs) || result.observedProcessMs < 0)
	) {
		throw new Error("invalid observed process duration");
	}
	const journal = [...result.journal]
		.map((event) => ({ ...event }))
		.sort((left, right) => left.sequence - right.sequence);
	if (prototype.streamMetadataObserved === false && result.streamMetadataObserved !== false)
		throw new Error("stream projection lacks observed evidence");
	if (
		result.outputStatusFlags !== undefined &&
		(result.streamMetadataObserved === false ||
			!Array.isArray(result.outputStatusFlags) ||
			result.outputStatusFlags.length !== 2 ||
			result.outputStatusFlags.some(
				(flags) => !isSafeCount(flags, 0, OUTPUT_STATUS_FLAG_MASK) || (flags & ~OUTPUT_STATUS_FLAG_MASK) !== 0,
			))
	)
		throw new Error("invalid output status flags");
	if (prototype.silentStderr === true) {
		const hasOutput = journal.some((event) => event.kind === "output");
		const hasWorkspace = journal.some((event) => event.kind === "workspace");
		if (
			result.streamMetadataObserved !== false ||
			journal.some((event) => event.kind === "output" && event.fd === 2) ||
			(hasWorkspace && hasOutput)
		)
			throw new Error("silent-stderr projection lacks observed evidence");
	}
	const artifactSizes = new Map<Sha256Digest, number>();
	for (let index = 0; index < journal.length; index++) {
		const event = journal[index]!;
		if (!isSafeCount(event.sequence)) throw new Error("invalid effect sequence");
		if (index > 0 && event.sequence === journal[index - 1]!.sequence)
			throw new Error("duplicate effect sequence");
		if (event.kind === "output") validateArtifact(event.data, artifactSizes);
		else {
			if (!validLogicalPath(event.path)) throw new Error("invalid effect path");
			const before = normalizeWorkspaceEffectState(event.before, artifactSizes);
			const after = normalizeWorkspaceEffectState(event.after, artifactSizes);
			const anchor =
				event.object &&
				journal.find((candidate) => candidate.kind === "workspace" && candidate.path === event.object!.path);
			if (
				event.object &&
				(!validLogicalPath(event.object.path) ||
					typeof event.object.before !== "boolean" ||
					anchor?.kind !== "workspace" ||
					after.kind !== "file" ||
					anchor[event.object.before ? "before" : "after"].kind !== "file" ||
					(!event.object.before && anchor.object))
			)
				throw new Error("invalid file object anchor");
			const predecessor = event.object?.before && anchor?.kind === "workspace" ? anchor.before : before;
			if (
				event.operation !== undefined &&
				(event.operation !== "write_contents" ||
					predecessor.kind !== "file" ||
					after.kind !== "file" ||
					(!event.object && predecessor.mode !== after.mode))
			)
				throw new Error("invalid in-place file effect");
			for (const [aliases, state] of [
				[event.aliases, before],
				[event.afterAliases, after],
			] as const)
				if (aliases !== undefined && (state.kind !== "file" || !validAliases(aliases, event.path)))
					throw new Error("invalid effect alias set");
			if (!event.operation && !event.object && before.kind === after.kind && stableEqual(before, after))
				throw new Error("workspace effect does not change state");
			journal[index] = { ...event, before, after };
		}
	}
	return deepFreeze({
		replayProfile: result.replayProfile,
		...(typeof result.streamMetadataObserved === "boolean"
			? { streamMetadataObserved: result.streamMetadataObserved }
			: {}),
		...(result.outputStatusFlags
			? { outputStatusFlags: [result.outputStatusFlags[0], result.outputStatusFlags[1]] as const }
			: {}),
		...(result.observedProcessMs !== undefined ? { observedProcessMs: result.observedProcessMs } : {}),
		...(computation ? { computation } : {}),
		journal,
		exit: { ...result.exit },
	});
}
function normalizeWorkspaceEffectState(
	state: WorkspaceEffectState,
	artifactSizes: Map<Sha256Digest, number>,
): WorkspaceEffectState {
	if (state.kind === "absent") return { kind: "absent" };
	if (state.kind === "symlink") {
		if (
			typeof state.target !== "string" ||
			state.target.length === 0 ||
			state.target.includes("\0") ||
			state.targetDigest !== sha256Digest(state.target)
		)
			throw new Error("invalid symlink effect state");
		return { kind: "symlink", target: state.target, targetDigest: state.targetDigest };
	}
	if (!isSafeCount(state.mode, 0, 0o777)) throw new Error("invalid workspace effect mode");
	if (state.kind === "file" && state.modified !== undefined && !/^(?:0|[1-9]\d{0,19})$/.test(state.modified))
		throw new Error("invalid workspace effect time");
	if (state.kind === "file") {
		if (state.data && "chunks" in state.data) {
			const data = parseContentManifest(state.data);
			for (const reference of data.chunks) if (reference) validateArtifact(reference, artifactSizes);
			return { ...state, data };
		}
		validateArtifact(state.data, artifactSizes);
		return { ...state, data: { ...state.data } };
	}
	if (!isSha256Digest(state.entriesDigest) || !isSafeCount(state.uid) || !isSafeCount(state.gid)) {
		throw new Error("invalid directory effect state");
	}
	return { ...state };
}
function validLogicalPath(value: string): boolean {
	return typeof value === "string" && value.startsWith("/") && !value.includes("\0");
}
function validAliases(aliases: readonly string[], target: string): boolean {
	return (
		Array.isArray(aliases) &&
		aliases.includes(target) &&
		aliases.every((name, index) => validLogicalPath(name) && (index === 0 || name > aliases[index - 1]!))
	);
}

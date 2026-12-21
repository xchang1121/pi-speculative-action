import path from "node:path";
import {
	actionKeyMatch,
	type ActionEffect,
	type ActionKey,
	type ActionKeyMatch,
} from "./action-semantics.ts";
import { speculativeConfig } from "./config-schema.ts";
import type {
	ExecutionResourceContext,
	SpeculativeExecutionRoute,
	WorldBranch,
	WorldCompatibilityEvidence,
} from "./execution-world.ts";
import { effectCommitFailure, isPoisonedEffectCommit, validateWorldBranch } from "./execution-world.ts";
import { withRetainedFilesystemReadView } from "./filesystem-evidence.ts";
import { withPriorityIO } from "./resource-version.ts";
import type {
	ExecutionCall,
	ExecutionSession,
	ExecuteResult,
	RunCompletion,
	SpeculativeRun,
} from "./execution-session.ts";
import {
	cloneSharedData,
	errorDetail,
	estimateStructuredBytes,
	hasErrorCode,
	filesystemPathKey,
	nonNegativeFinite as finiteValue,
	positiveCount,
	withForegroundPriority,
	withPromotablePriority,
} from "./primitives.ts";
import { RuntimeLifecycleLane, waitForCompletion } from "./runtime-lifecycle.ts";
import {
	CandidateExecution,
	cause,
	type AuthoritativeResultCapture,
	type CandidatePreflight,
	type CandidateRejection,
	type ResolutionCause,
	type SpeculativeActionSettings,
	type SpeculativeCacheSnapshot,
} from "./settlement.ts";
import { TimelineInterval, type TimelineDependency } from "./task-timing.ts";
interface CandidateStoreEntry {
	readonly id: string;
	readonly key?: ActionKey;
	readonly estimatedBytes: number;
	readonly phase: EntryPhase;
}
interface IndexedEntry<Entry> {
	readonly entry: Entry;
	readonly memberships: Set<string>;
	parentID?: string;
	inputs?: boolean;
	recency: number;
	cached?: boolean;
}
interface ResultCacheLimits {
	readonly maxEntries: number;
	readonly maxBytes: number;
}
const inputPartition = (resource: string, descendants = false) =>
	`inputs:${descendants ? "tree" : "path"}:` + filesystemPathKey(resource);

/** Exact calls, reusable inputs and already reconstructed results share one session-local index. */
class CandidateStore<Entry extends CandidateStoreEntry> {
	private readonly entries = new Map<string, IndexedEntry<Entry>>();
	private readonly cachedOrder = new Map<string, IndexedEntry<Entry>>();
	private readonly partitions = new Map<string, Set<IndexedEntry<Entry>>>();
	private readonly children = new Map<string, Set<Entry>>();
	private recency = 0;
	private totalCachedBytes = 0;
	private record(entry: Entry) {
		const indexed = this.entries.get(entry.id);
		return indexed?.entry === entry ? indexed : undefined;
	}
	has(entry: Entry) {
		return !!this.record(entry);
	}
	isCached(entry: Entry) {
		return Boolean(this.record(entry)?.cached);
	}
	values() {
		return [...this.entries.values()].map(({ entry }) => entry);
	}
	cached() {
		return [...this.cachedOrder.values()].map(({ entry }) => entry);
	}
	childrenOf(entry: Entry): Entry[] {
		return [...(this.children.get(entry.id) ?? [])];
	}
	private linkChild(entry: Entry, parentID?: string) {
		if (!parentID) return;
		let set = this.children.get(parentID);
		if (!set) this.children.set(parentID, (set = new Set()));
		set.add(entry);
	}
	private unlinkChild(entry: Entry, parentID?: string) {
		if (!parentID) return;
		const set = this.children.get(parentID);
		if (!set) return;
		set.delete(entry);
		if (!set.size) this.children.delete(parentID);
	}
	private index(row: IndexedEntry<Entry>, name: string) {
		if (row.memberships.has(name)) return;
		let members = this.partitions.get(name);
		if (!members) this.partitions.set(name, (members = new Set()));
		members.add(row);
		row.memberships.add(name);
	}
	private unindex(row: IndexedEntry<Entry>, name: string) {
		if (!row.memberships.delete(name)) return;
		const members = this.partitions.get(name)!;
		members.delete(row);
		if (!members.size) this.partitions.delete(name);
	}
	insert(entry: Entry, parentID?: string) {
		let row = this.entries.get(entry.id);
		if (!row) {
			row = { entry, memberships: new Set(), parentID, recency: ++this.recency };
			this.entries.set(entry.id, row);
			if (entry.key) this.index(row, `exact:${entry.key.key}`);
			this.linkChild(entry, parentID);
		}
		return row;
	}
	reparentChildren(entry: Entry, newParentID?: string) {
		const kids = this.children.get(entry.id);
		if (!kids) return;
		this.children.delete(entry.id);
		for (const child of kids) {
			const row = this.record(child);
			if (!row) continue;
			row.parentID = newParentID;
			this.linkChild(child, newParentID);
		}
	}
	delete(entry: Entry) {
		const row = this.record(entry);
		if (!row) return;
		this.entries.delete(entry.id);
		if (row.cached) {
			row.cached = false;
			this.cachedOrder.delete(entry.id);
			this.totalCachedBytes = Math.max(0, this.totalCachedBytes - finiteValue(entry.estimatedBytes));
		}
		this.unlinkChild(entry, row.parentID);
		this.children.delete(entry.id);
		for (const name of row.memberships) this.unindex(row, name);
	}
	settle(entry: Entry, branch: WorldBranch<unknown>, shared: boolean, parentID?: string) {
		const row = this.insert(entry, parentID);
		if (!row.cached) {
			row.cached = true;
			this.totalCachedBytes += finiteValue(entry.estimatedBytes);
		}
		row.recency = ++this.recency;
		this.cachedOrder.delete(entry.id);
		this.cachedOrder.set(entry.id, row);
		if (shared && (branch.inputSource || branch.reconstruct)) {
			row.inputs = true;
			if (!branch.inputResources) this.index(row, "inputs:unindexed");
			for (const input of branch.inputResources ?? [])
				this.index(row, inputPartition(input.path, input.descendants));
		}
	}
	updateBytes(entry: Entry, delta: number) {
		const row = this.record(entry);
		if (row?.cached) this.totalCachedBytes = Math.max(0, this.totalCachedBytes + delta);
	}
	indexView(entry: Entry, key: string, retained: boolean) {
		const row = this.record(entry);
		if (!row) return;
		if (retained) this.index(row, `view:${key}`);
		else this.unindex(row, `view:${key}`);
	}
	invalidateInputs(entry: Entry, paths: readonly string[]) {
		const row = this.record(entry);
		if (!row) return;
		for (const path of paths) {
			this.unindex(row, inputPartition(path));
			this.unindex(row, inputPartition(path, true));
		}
	}
	private inputRecords(resources?: readonly string[]) {
		const distances = new Map<IndexedEntry<Entry>, number>();
		const range = speculativeConfig().runtime.inputDistanceRange;
		if (!resources?.length) {
			for (const row of this.entries.values()) if (row.inputs) distances.set(row, range);
			return distances;
		}
		for (const row of this.partitions.get("inputs:unindexed") ?? []) distances.set(row, range);
		for (const resource of resources ?? []) {
			let current = path.resolve(resource);
			for (let depth = 0; ; depth++) {
				const keys = depth
					? [inputPartition(current, true)]
					: [inputPartition(current), inputPartition(current, true)];
				for (const key of keys)
					for (const row of this.partitions.get(key) ?? [])
						distances.set(row, Math.min(distances.get(row) ?? range, depth));
				const parent = path.dirname(current);
				if (parent === current) break;
				current = parent;
			}
		}
		return distances;
	}
	lookupInputs(resources?: readonly string[]) {
		return [...this.inputRecords(resources)]
			.sort(([a, x], [b, y]) => x - y || b.recency - a.recency)
			.map(([{ entry }]) => entry);
	}
	lookup(action: ActionKey, includeInputs = true) {
		const paths = action.resources.flatMap((resource) =>
			action.resourceRoot !== undefined || path.isAbsolute(resource)
				? [path.resolve(action.resourceRoot ?? "", resource)]
				: [],
		);
		const inputs = includeInputs ? this.inputRecords(paths) : new Map<IndexedEntry<Entry>, number>();
		const views = this.partitions.get(`view:${action.key}`);
		const candidates = new Set([
			...(this.partitions.get(`exact:${action.key}`) ?? []),
			...(views ?? []),
			...inputs.keys(),
		]);
		const result: { entry: Entry; match: ActionKeyMatch; tier: number; recency: number }[] = [];
		for (const row of candidates) {
			const semantic = row.entry.key && actionKeyMatch(row.entry.key, action);
			if (semantic) {
				result.push({ entry: row.entry, match: semantic, tier: 0, recency: row.recency });
			} else if (views?.has(row)) {
				result.push({ entry: row.entry, match: { kind: "inputs", distance: 0 }, tier: 1, recency: row.recency });
			} else if (inputs.has(row)) {
				result.push({
					entry: row.entry,
					match: { kind: "inputs", distance: inputs.get(row) ?? 0 },
					tier: 2,
					recency: row.recency,
				});
			}
		}
		return result.sort(
			(a, b) =>
				a.tier - b.tier ||
				a.match.distance - b.match.distance ||
				(a.entry.phase === "settled" ? 0 : 1) - (b.entry.phase === "settled" ? 0 : 1) ||
				b.recency - a.recency,
		);
	}
	recordHit(entry: Entry) {
		const row = this.record(entry);
		if (!row?.cached) return;
		row.recency = ++this.recency;
		this.cachedOrder.delete(entry.id);
		this.cachedOrder.set(entry.id, row);
	}
	trim(
		limits: ResultCacheLimits,
		canEvict: (entry: Entry) => boolean,
		onEvict: (entry: Entry) => void,
		extraBytes: () => number,
	) {
		if (this.cachedOrder.size <= limits.maxEntries && this.totalCachedBytes + extraBytes() <= limits.maxBytes) return;
		for (const row of [...this.cachedOrder.values()]) {
			if (this.cachedOrder.size <= limits.maxEntries && this.totalCachedBytes + extraBytes() <= limits.maxBytes) break;
			if (!this.cachedOrder.has(row.entry.id) || !canEvict(row.entry)) continue;
			onEvict(row.entry);
		}
	}
}
function inputIndexBytes(branch: WorldBranch<unknown>): number {
	return estimateStructuredBytes(branch.inputResources ?? []);
}
interface ViewResource {
	readonly dispose: () => void | Promise<void>;
	references: number;
}
type ResultView<Output> =
	| {
			readonly ok: true;
			readonly output: Output;
			readonly execution?: TimelineInterval;
			readonly reused?: true;
			readonly compatibility?: WorldBranch<Output>["compatibility"];
			readonly validate?: WorldBranch<Output>["validate"];
			readonly capturedBytes?: number;
			readonly requiresQueryValidation?: true;
			readonly resource?: ViewResource;
	  }
	| {
			readonly ok: false;
			readonly cause: ResolutionCause;
			readonly snapshotScoped?: true;
	  };
type RetainedResultView<Output> = Omit<
	Extract<
		ResultView<Output>,
		{
			ok: true;
		}
	>,
	"ok" | "execution" | "reused"
> & {
	readonly bytes: number;
	readonly execution: TimelineInterval;
};

type EntryPhase = "running" | "settled" | "adopted" | "removed";

interface Entry<Output> extends CandidateStoreEntry {
	call: ExecutionCall;
	route: SpeculativeExecutionRoute;
	work: CandidateExecution<WorldBranch<Output>>;
	parent?: Entry<Output>;
	handles: Set<string>;
	pins: number;
	childPins: number;
	externalRefs: number;
	phase: EntryPhase;
	processStartedAt?: number;
	processExitedAt?: number;
	processTimingListeners?: Set<(event: "started" | "exited", at: number) => void>;
	partialOnly?: boolean;
	cacheCharged?: boolean;
	borrowedBytes?: number;
	unadoptable?: string;
	join?: <U>(promise: Promise<U>, signal?: AbortSignal) => Promise<U>;
	actorWaitWatch?: (
		signal: AbortSignal,
		options?: { readonly boost?: boolean; readonly onWaitStale?: (reason: string) => void },
	) => (() => void) | void;
	actorWaitAborts?: Map<AbortController, (reason: string) => void>;
	lateBoostCleanups?: Set<() => void>;
	liveWatch?: () => void;
	disposed?: boolean;
	inputSource?: object;
	estimatedBytes: number;
	resultViews?: Map<string, RetainedResultView<Output>>;
}
function candidateBranch<Output>(entry: Entry<Output>) {
	const execution = entry.work.execution;
	return execution.status === "succeeded" ? execution.output : undefined;
}
function compatible(evidence: WorldCompatibilityEvidence, key: ActionKey) {
	return evidence.status === "compatible" && evidence.executionFingerprint === key.executionFingerprint;
}
async function resolveResultView<Output>(
	candidate: Entry<Output>,
	actor: ActionKey,
	match: ActionKeyMatch,
	request: Parameters<NonNullable<WorldBranch<Output>["reconstruct"]>>[0],
	mode: "cached" | "output" | "inputs" = "cached",
): Promise<ResultView<Output>> {
	const branch = candidateBranch(candidate)!;
	if (branch.inputsOnly && match.kind !== "inputs" && mode !== "inputs")
		return { ok: false, cause: cause("reconstruction", "input_only_branch") };
	const retained = mode === "cached" && candidate.resultViews?.get(actor.key);
	// A view kept without its proof is served only by a branch that can still commit and validate as a whole.
	if (retained && (retained.validate || !branch.inputsOnly)) {
		const output = cloneSharedData(retained.output);
		if (retained.resource) retained.resource.references++;
		return { ok: true, ...retained, output, reused: true };
	}
	if (!branch.inputsOnly && match.kind === "exact" && mode !== "inputs")
		return { ok: true, output: branch.output };
	let rebuilt: Awaited<ReturnType<NonNullable<typeof branch.reconstruct>>>;
	try {
		const { computation: execution } = await TimelineInterval.measure(async () => {
			rebuilt = await branch.reconstruct?.(request);
		});
		if ((rebuilt?.requiresQueryValidation || mode === "inputs") && !rebuilt?.validate)
			return { ok: false, cause: cause("reconstruction", "query_proof_missing") };
		if (rebuilt?.output === undefined)
			return { ok: false, cause: cause("reconstruction", "view_not_covered") };
		const resource = rebuilt.dispose ? { dispose: rebuilt.dispose.bind(rebuilt), references: 1 } : undefined;
		const result: ResultView<Output> = {
			ok: true,
			output: rebuilt.output,
			execution,
			compatibility: rebuilt.compatibility,
			validate: rebuilt.validate,
			capturedBytes: rebuilt.capturedBytes,
			requiresQueryValidation: rebuilt.requiresQueryValidation,
			resource,
		};
		rebuilt = undefined;
		return result;
	} catch (error) {
		const snapshotScoped =
			(error !== null && typeof error === "object" && "snapshotScoped" in error && error.snapshotScoped === true) ||
			hasErrorCode(error, "ERR_ARTIFACT_LEASE_BUDGET");
		const budgetExhausted = snapshotScoped || hasErrorCode(error, "ERR_RESOURCE_BUDGET");
		return {
			ok: false,
			...(snapshotScoped ? { snapshotScoped: true as const } : {}),
			cause: cause(
				"reconstruction",
				budgetExhausted ? "input_budget_exhausted" : "reconstruction_failed",
				errorDetail(error),
			),
		};
	} finally {
		if (rebuilt?.dispose)
			try {
				await rebuilt.dispose();
			} catch {
				/* A discarded reconstruction cannot change the selected result. */
			}
	}
}

export interface LocalExecutionHooks<Output> {
	settings(): Pick<
		SpeculativeActionSettings,
		"maxConcurrentActions" | "resourceCacheMaxEntries" | "resourceCacheMaxBytes" | "reuseEnabled"
	>;
	/** Return the backend that serves the authoritative outlet directly. */
	servesActor?(call: ExecutionCall): string | undefined;
	servedActor?(backend: string, callID: string): boolean;
	effect?(key: ActionKey): ActionEffect | undefined;
	adoptable?(call: ExecutionCall, key: ActionKey): boolean;
	cacheable?(call: ExecutionCall, key: ActionKey): boolean;
	key(call: ExecutionCall, actor: boolean): Promise<ActionKey | undefined>;
	route(
		call: ExecutionCall,
		key: ActionKey,
		signal: AbortSignal,
		parent?: WorldBranch<Output>,
	): Promise<SpeculativeExecutionRoute | undefined>;
	authorize(
		call: ExecutionCall,
		key: ActionKey,
		route: SpeculativeExecutionRoute,
		signal: AbortSignal,
		recheck: boolean,
	): Promise<CandidatePreflight>;
	fork(
		call: ExecutionCall,
		key: ActionKey,
		route: SpeculativeExecutionRoute,
		runID: string,
		signal: AbortSignal,
		resources: ExecutionResourceContext,
		parent?: WorldBranch<Output>,
	): Promise<WorldBranch<Output>>;
	capture(
		call: ExecutionCall,
		key: ActionKey | undefined,
		signal: AbortSignal,
	): Promise<AuthoritativeResultCapture<Output> | undefined>;
	native(
		call: ExecutionCall,
		key: ActionKey | undefined,
		signal: AbortSignal,
		resources: ExecutionResourceContext,
		dependencies: TimelineDependency[],
	): Promise<Output>;
	reject?(output: Output): boolean;
	writes?(paths: readonly string[]): void;
	observeNativeWorkspace?(
		call: ExecutionCall,
		key: ActionKey | undefined,
	): {
		finish(): {
			readonly mutated: boolean;
			readonly paths?: readonly string[];
			readonly uncertain?: boolean;
		};
	} | undefined;
	observed?(call: ExecutionCall, key: ActionKey, branch?: WorldBranch<Output>): Promise<void>;
	event?(
		call: ExecutionCall,
		id: string,
		route: SpeculativeExecutionRoute,
		state: "running" | "succeeded" | "failed" | "cancelled",
		ms: number,
		branch?: WorldBranch<Output>,
		failure?: ResolutionCause,
	): void;
	rejection?(call: ExecutionCall, rejection: CandidateRejection): void;
}
interface Handle<Output> {
	id: string;
	controller: AbortController;
	parentUsers: number;
	parentID?: string;
	released: boolean;
	detached?: boolean;
	settled?: boolean;
	entry?: Entry<Output>;
	completion: Promise<RunCompletion<Output>>;
	detach?: () => void;
}
/** Transparent computation cache serving authoritative and speculative callers with unified lifecycle ownership. */
export class LocalExecutionSession<Output> implements ExecutionSession<Output> {
	private readonly pool = new CandidateStore<Entry<Output>>();
	private readonly lifetime = new RuntimeLifecycleLane();
	private readonly controller = new AbortController();
	private readonly handles = new Map<string, Handle<Output>>();
	private readonly captures = new Set<object>();
	private readonly capturing = new Map<string, Promise<void>>();
	private readonly admitting = new Map<
		string,
		Set<{
			readonly promise: Promise<void>;
			readonly abortOnActor?: () => void;
			readonly abortCapacityWait?: () => void;
		}>
	>();
	private readonly capacityWaiters = new Set<() => void>();
	private readonly running = new Set<Entry<Output>>();
	private readonly actorPending = new Map<string, number>();
	private readonly actorExecuting = new Map<string, number>();
	private readonly adoptedHandles = new Set<string>();
	private readonly unadoptableKeys = new Map<string, { readonly id: string; readonly reason: string }>();
	private readonly failedKeys = new Map<string, { readonly id: string; readonly reason: string }>();
	private borrowedBytes = 0;
	private sequence = 0;
	private readonly hooks: LocalExecutionHooks<Output>;
	constructor(hooks: LocalExecutionHooks<Output>) {
		this.hooks = hooks;
	}
	private limits() {
		const settings = this.hooks.settings();
		return {
			maxEntries: settings.reuseEnabled === false ? 0 : positiveCount(settings.resourceCacheMaxEntries),
			maxBytes: settings.resourceCacheMaxBytes ?? speculativeConfig().runtime.resourceCacheMaxBytes,
		};
	}
	private notifyCapacity() {
		for (const wake of [...this.capacityWaiters]) wake();
	}
	private finishRunning(entry: Entry<Output>) {
		if (this.running.delete(entry)) this.notifyCapacity();
	}
	private atCapacity() {
		return (
			this.running.size >=
			(this.hooks.settings().maxConcurrentActions ?? speculativeConfig().runtime.maxConcurrentActions)
		);
	}
	private isActorActive(key: string, includePending: boolean) {
		return (this.actorExecuting.get(key) ?? 0) > 0 || (includePending && (this.actorPending.get(key) ?? 0) > 0);
	}
	private nextID() {
		return "run-" + ++this.sequence;
	}
	private disposeBranch(entry: Entry<Output>) {
		if (entry.disposed) return Promise.resolve();
		entry.disposed = true;
		if (entry.borrowedBytes) {
			this.borrowedBytes = Math.max(0, this.borrowedBytes - entry.borrowedBytes);
			entry.borrowedBytes = 0;
		}
		return this.lifetime.release(candidateBranch(entry));
	}
	private isCacheRetained(entry: Entry<Output>) {
		for (let cur: Entry<Output> | undefined = entry; cur; cur = cur.parent)
			if (!this.pool.isCached(cur)) return false;
		return true;
	}
	private collectDescendants(root: Entry<Output>): Set<Entry<Output>> {
		const descendants = new Set<Entry<Output>>([root]);
		for (const entry of descendants) {
			for (const child of this.pool.childrenOf(entry)) descendants.add(child);
			for (const active of this.running) if (active.parent === entry) descendants.add(active);
		}
		return descendants;
	}
	private dropFromPool(entry: Entry<Output>) {
		for (const key of entry.resultViews?.keys() ?? []) this.setView(entry, key);
		const children = this.pool.childrenOf(entry);
		const wasCached = this.pool.isCached(entry);
		if (entry.phase === "adopted") {
			const nextParent = entry.parent;
			for (const child of children) child.parent = nextParent;
			for (const active of this.running) if (active.parent === entry) active.parent = nextParent;
			this.pool.reparentChildren(entry, nextParent?.id);
		}
		this.pool.delete(entry);
		if (wasCached && entry.cacheCharged && !entry.disposed && !entry.borrowedBytes) {
			entry.borrowedBytes = finiteValue(entry.estimatedBytes);
			this.borrowedBytes += entry.borrowedBytes;
		}
		if (entry.phase !== "adopted") {
			for (const child of children)
				if (this.pool.isCached(child) && !this.isCacheRetained(child)) this.evictFromPool(child);
		}
	}
	private remove(entry: Entry<Output>) {
		if (entry.phase === "removed") return;
		entry.phase = "removed";
		this.syncLiveWatch(entry);
		this.dropFromPool(entry);
		for (const id of entry.handles) {
			const handle = this.handles.get(id);
			handle?.detach?.();
			this.handles.delete(id);
		}
		entry.handles.clear();
		void this.disposeBranch(entry);
	}
	private hasActiveLeases(entry: Entry<Output>) {
		return (
			entry.pins > 0 ||
			entry.externalRefs > 0 ||
			this.hasParentUsers(entry) ||
			[...entry.handles].some((id) => !this.handles.get(id)?.detached)
		);
	}
	private abortIfIdle(entry: Entry<Output>) {
		if (
			entry.phase === "running" &&
			!entry.pins &&
			!entry.externalRefs &&
			!this.hasParentUsers(entry) &&
			this.running.has(entry)
		) {
			this.syncLiveWatch(entry);
			entry.work.controller.abort();
		}
	}
	private releaseUnreferenced(entry: Entry<Output>) {
		if (entry.phase === "running" && entry.unadoptable && !entry.partialOnly) {
			this.abortIfIdle(entry);
			return;
		}
		if (this.hasActiveLeases(entry)) return;
		if (entry.phase === "running") {
			if (this.canKeepDetached(entry)) return;
			this.abortIfIdle(entry);
			return;
		}
		if (entry.phase === "settled" && !this.isCacheRetained(entry)) {
			this.remove(entry);
		}
	}
	private evictFromPool(entry: Entry<Output>) {
		this.dropFromPool(entry);
		this.releaseUnreferenced(entry);
	}
	private hasParentUsers(entry: Entry<Output>) {
		return (
			entry.childPins > 0 || [...entry.handles].some((id) => (this.handles.get(id)?.parentUsers ?? 0) > 0)
		);
	}
	private trim() {
		this.pool.trim(
			this.limits(),
			(entry) => !entry.pins && entry.phase !== "running",
			(entry) => this.evictFromPool(entry),
			() => this.borrowedBytes,
		);
	}
	private releaseView(resource?: ViewResource) {
		if (resource && --resource.references === 0) void this.lifetime.release(resource);
	}
	private setView(entry: Entry<Output>, key: string, view?: RetainedResultView<Output>) {
		const prior = entry.resultViews?.get(key);
		if (view?.resource) view.resource.references++;
		if (view) (entry.resultViews ??= new Map()).set(key, view);
		else entry.resultViews?.delete(key);
		const delta = (view?.bytes ?? 0) - (prior?.bytes ?? 0);
		entry.estimatedBytes += delta;
		this.pool.updateBytes(entry, delta);
		this.pool.indexView(entry, key, !!view);
		this.releaseView(prior?.resource);
	}
	private retainView(entry: Entry<Output>, key: ActionKey, view: Extract<ResultView<Output>, { ok: true }>) {
		if (!view.execution || view.reused) return;
		const limits = this.limits();
		if (!limits.maxEntries) return;
		const output = cloneSharedData(view.output);
		const bytes = estimateStructuredBytes(output) + Buffer.byteLength(key.key) + finiteValue(view.capturedBytes);
		let existingViewsBytes = 0;
		for (const item of entry.resultViews?.values() ?? []) existingViewsBytes += item.bytes;
		const baseBytes = entry.estimatedBytes - existingViewsBytes;
		if (baseBytes + bytes > limits.maxBytes) return;
		this.setView(entry, key.key);
		while (
			entry.resultViews?.size &&
			(entry.resultViews.size >= limits.maxEntries || entry.estimatedBytes + bytes > limits.maxBytes)
		)
			this.setView(entry, entry.resultViews.keys().next().value!);
		this.setView(entry, key.key, { ...view, execution: view.execution, output, bytes });
	}
	private borrow(exclude?: Entry<Output>) {
		const leases = new Set<Entry<Output>>();
		const session = this;
		let released = false;
		return {
			lookup: function* (path?: string): Iterable<object> {
				if (released || !session.limits().maxEntries) return;
				for (const entry of [...session.pool.lookupInputs(path ? [path] : undefined), ...session.running]) {
					if (
						entry === exclude ||
						entry.parent ||
						entry.route.reuse !== "shared_result" ||
						entry.work.controller.signal.aborted
					)
						continue;
					const source = candidateBranch(entry)?.inputSource ?? entry.inputSource;
					if (!source) continue;
					if (!leases.has(entry)) {
						entry.pins++;
						leases.add(entry);
					}
					yield source;
				}
				yield* session.captures;
			},
			release: () => {
				released = true;
				for (const entry of leases) {
					entry.pins--;
					this.releaseUnreferenced(entry);
				}
				leases.clear();
				this.trim();
			},
		};
	}
	private async view(
		entry: Entry<Output>,
		call: ExecutionCall,
		key: ActionKey,
		match: ActionKeyMatch,
		signal: AbortSignal,
	) {
		const branch = candidateBranch(entry)!;
		const inputs = this.borrow(entry);
		try {
			let mode: "cached" | "output" | "inputs" =
				branch.inputsOnly && match.kind === "exact" ? "inputs" : "cached";
			while (!signal.aborted) {
				const result = await resolveResultView(
					entry,
					key,
					mode === "inputs" ? { kind: "inputs", distance: match.distance } : match,
					{
						action: key,
						args: call.input,
						callID: call.id ?? key.hash,
						signal,
						inputs: inputs.lookup,
					},
					mode,
				);
				if (!result.ok) return result;
				const evidence =
					match.kind === "inputs" && branch.reconstructionScope === "current_action"
						? (result.compatibility ?? branch.compatibility)
						: branch.compatibility;
				if (!compatible(evidence, key)) {
					this.releaseView(result.resource);
					return { ok: false as const, cause: cause("compatibility", "execution_fingerprint_changed") };
				}
				const proof = await validateWorldBranch(
					result.validate ? { validate: result.validate } : branch,
					entry.route.reuse,
				);
				if (proof.status === "valid") return result;
				this.releaseView(result.resource);
				if (proof.status === "stale" && result.reused) {
					this.setView(entry, key.key);
					mode = "output";
				} else if (
					proof.status === "stale" &&
					mode !== "inputs" &&
					branch.reconstructionScope === "current_action" &&
					entry.route.reuse === "shared_result" &&
					(this.hooks.effect?.(key) ?? key.semantics?.effect) === "observation"
				)
					mode = "inputs";
				else return { ok: false as const, cause: proof.cause };
			}
			return { ok: false as const, cause: cause("control", "aborted") };
		} finally {
			inputs.release();
		}
	}
	private hasPartialOutputs(entry: Entry<Output>) {
		return entry.route.partialOutputs === true;
	}
	private canKeepDetached(entry: Entry<Output>) {
		return (
			entry.phase === "running" &&
			!entry.parent &&
			this.limits().maxEntries > 0 &&
			(!entry.unadoptable || entry.partialOnly === true)
		);
	}
	private syncLiveWatch(entry: Entry<Output>) {
		const shouldWatch =
			entry.phase === "running" &&
			entry.route.reuse === "exclusive_branch" &&
			!entry.unadoptable &&
			!entry.partialOnly &&
			Boolean(entry.actorWaitWatch);
		if (shouldWatch) {
			if (!entry.liveWatch) entry.liveWatch = entry.actorWaitWatch!(entry.work.controller.signal) ?? undefined;
		} else if (entry.liveWatch) {
			const stop = entry.liveWatch;
			entry.liveWatch = undefined;
			stop();
		}
		if (entry.phase !== "running") entry.actorWaitWatch = undefined;
	}
	private syncAllLiveWatches() {
		for (const entry of this.running) this.syncLiveWatch(entry);
	}
	private attach(handle: Handle<Output>, entry: Entry<Output>) {
		handle.entry = entry;
		entry.handles.add(handle.id);
		this.syncLiveWatch(entry);
	}
	private makeEntry(
		call: ExecutionCall,
		key: ActionKey | undefined,
		route: SpeculativeExecutionRoute,
		id = this.nextID(),
	): Entry<Output> {
		return {
			call,
			id,
			key,
			route,
			work: new CandidateExecution(route.reuse === "exclusive_branch" ? "exclusive" : "shared"),
			handles: new Set(),
			pins: 0,
			childPins: 0,
			externalRefs: 0,
			estimatedBytes: 0,
			phase: "running",
		};
	}
	private retain(entry: Entry<Output>, branch: WorldBranch<Output>, execution: TimelineInterval) {
		const limits = this.limits();
		entry.estimatedBytes = estimateStructuredBytes(branch.output) + inputIndexBytes(branch) + branch.capturedBytes;
		entry.phase = "settled";
		this.syncLiveWatch(entry);
		entry.work.succeed(branch, execution, execution.completedAt - execution.startedAt);
		if (
			limits.maxEntries <= 0 ||
			entry.estimatedBytes > limits.maxBytes ||
			(entry.key && this.hooks.cacheable?.(entry.call, entry.key) === false) ||
			(entry.route.reuse === "exclusive_branch" && entry.route.adoptable?.() === false)
		) {
			this.evictFromPool(entry);
			return;
		}
		entry.cacheCharged = true;
		this.pool.settle(entry, branch, entry.route.reuse === "shared_result", entry.parent?.id);
		this.trim();
	}
	private async keepInputs(
		entry: Entry<Output>,
		branch: WorldBranch<Output>,
		timing: TimelineInterval,
		committed: boolean,
	) {
		const limits = this.limits();
		if (!limits.maxEntries || !limits.maxBytes || entry.parent) return;
		const inputs = await (
			committed ? branch.takeCommittedInputs?.(limits.maxBytes) : branch.takeReadInputs?.(limits.maxBytes)
		)?.catch(() => undefined);
		if (!inputs) return;
		const owner = this.makeEntry(entry.call, undefined, {
			...entry.route,
			backend: inputs.backend,
			isolation: "resource_snapshot",
			reuse: "shared_result",
		});
		owner.work.start(timing.startedAt);
		this.retain(owner, inputs, timing);
	}
	private rememberEpochKey(
		map: Map<string, { readonly id: string; readonly reason: string }>,
		key: string,
		id: string,
		reason: string,
	) {
		const max = this.limits().maxEntries;
		if (!max) return;
		map.delete(key);
		map.set(key, { id, reason });
		while (map.size > max) map.delete(map.keys().next().value!);
	}
	invalidateWorkspace(
		options: {
			key?: ActionKey;
			branch?: WorldBranch<Output>;
			writtenPaths?: readonly string[];
			abortExclusive?: boolean;
			abortAll?: boolean;
			protectedEntries?: ReadonlySet<Entry<Output>>;
		} = {},
	): void {
		const { key, branch, writtenPaths, abortExclusive, abortAll, protectedEntries } = options;
		if (key && ((this.hooks.effect?.(key) ?? key.semantics?.effect) === "observation" || branch?.effectFree)) return;
		this.unadoptableKeys.clear();
		this.failedKeys.clear();
		if (key || writtenPaths?.length || abortExclusive || abortAll) {
			this.adoptedHandles.clear();
			const paths =
				writtenPaths ??
				(key
					? (branch?.resources ?? key.resources).flatMap((value) =>
							key.resourceRoot || path.isAbsolute(value) ? [path.resolve(key.resourceRoot ?? "", value)] : [],
						)
					: []);
			if (paths.length) {
				this.hooks.writes?.(paths);
				for (const entry of this.pool.cached()) {
					if (protectedEntries?.has(entry)) continue;
					const revoked = candidateBranch(entry)?.invalidateInputs?.(paths);
					if (revoked?.length) this.pool.invalidateInputs(entry, revoked);
				}
			}
		}
		if (abortAll) {
			for (const entry of [...this.running]) {
				if (protectedEntries?.has(entry) || entry.pins) continue;
				this.syncLiveWatch(entry);
				entry.work.controller.abort();
			}
		} else if (abortExclusive) {
			for (const entry of [...this.running]) {
				if (
					protectedEntries?.has(entry) ||
					entry.parent ||
					entry.route.reuse !== "exclusive_branch" ||
					this.hasActiveLeases(entry)
				)
					continue;
				this.syncLiveWatch(entry);
				entry.work.controller.abort();
			}
		}
	}
	private run(entry: Entry<Output>, parent?: WorldBranch<Output>): Promise<void> {
		return withPromotablePriority(async (join) => {
			entry.join = join;
			const { call, key, route, id, work } = entry;
			const started = performance.now();
			const inputs = this.borrow(entry);
			let branch: WorldBranch<Output> | undefined;
			try {
				work.start(started);
				this.hooks.event?.(call, id, route, "running", 0);
				const evaluation = await TimelineInterval.measure(
					() =>
						this.hooks.fork(
							call,
							key!,
							route,
							id,
							work.controller.signal,
							{
								inputs: !parent ? inputs.lookup : undefined,
								onInputSource: (source) => {
									entry.inputSource = source;
								},
								onUnadoptable: (reason, options) => {
									if (entry.work.controller.signal.aborted) return;
									const alreadyNonPartial = entry.unadoptable !== undefined && !entry.partialOnly;
									entry.unadoptable ??= reason;
									if (entry.actorWaitAborts) {
										for (const waitAbort of [...entry.actorWaitAborts.keys()]) waitAbort.abort();
									}
									this.dropFromPool(entry);
									if (!alreadyNonPartial && options?.continuePartial && this.hasPartialOutputs(entry)) {
										entry.partialOnly = true;
										this.syncLiveWatch(entry);
										return;
									}
									entry.partialOnly = false;
									this.syncLiveWatch(entry);
									if (!options?.transient && !entry.parent && entry.key && entry.route.reuse === "exclusive_branch")
										this.rememberEpochKey(this.unadoptableKeys, entry.key.key, entry.id, reason);
									this.releaseUnreferenced(entry);
								},
								onActorWait: (watch) => {
									entry.actorWaitWatch = watch;
									this.syncLiveWatch(entry);
									if (entry.actorWaitAborts?.size) {
										for (const [waitAbort, onWaitStale] of entry.actorWaitAborts) {
											if (waitAbort.signal.aborted) continue;
											const stop = watch(waitAbort.signal, { boost: true, onWaitStale });
											if (stop) (entry.lateBoostCleanups ??= new Set()).add(stop);
										}
									}
								},
								onExternalReleased: (released) => {
									void released.then(() => {
										if (entry.work.controller.signal.aborted) this.finishRunning(entry);
									});
								},
								onConsumerRefs: (count) => {
									entry.externalRefs = count;
									if (count === 0) this.releaseUnreferenced(entry);
								},
								onProcessTiming: (event, at) => {
									if (event === "started") entry.processStartedAt = at;
									else entry.processExitedAt = at;
									if (entry.processTimingListeners) {
										for (const listener of [...entry.processTimingListeners]) listener(event, at);
									}
								},
							},
							parent,
						),
					(b) => b.computationDependencies ?? [],
					{ id, source: "speculation" },
				);
				branch = evaluation.output;
				work.controller.signal.throwIfAborted();
				if (branch.inputsOnly || entry.unadoptable || (!branch.servedTo && this.hooks.reject?.(branch.output))) {
					await this.keepInputs(entry, branch, evaluation.computation, false);
					throw new Error("output_rejected");
				}
				if (route.reuse === "exclusive_branch") {
					await this.keepInputs(entry, branch, evaluation.computation, false);
					work.controller.signal.throwIfAborted();
				}
				this.finishRunning(entry);
				this.retain(entry, branch, evaluation.computation);
				this.hooks.event?.(call, id, route, "succeeded", performance.now() - started, branch);
			} catch (error) {
				this.finishRunning(entry);
				const failure = entry.unadoptable
					? cause("freshness", "process_provenance_indeterminate", entry.unadoptable)
					: cause("execution", "candidate_failed", errorDetail(error));
				if (
					!work.controller.signal.aborted &&
					!entry.unadoptable &&
					entry.key &&
					!(error instanceof Error && error.message === "output_rejected") &&
					!(error && typeof error === "object" && "code" in error && error.code === "ERR_RESOURCE_BUDGET")
				) {
					this.rememberEpochKey(this.failedKeys, `${entry.parent?.id ?? ""}\0${entry.key.key}`, entry.id, failure.code);
				}
				work.fail(failure, performance.now() - started);
				this.hooks.event?.(
					call,
					id,
					route,
					work.controller.signal.aborted ? "cancelled" : "failed",
					performance.now() - started,
					undefined,
					failure,
				);
				if (branch && !candidateBranch(entry)) await this.lifetime.release(branch);
				this.remove(entry);
			} finally {
				this.finishRunning(entry);
				this.syncLiveWatch(entry);
				if (entry.lateBoostCleanups) {
					for (const stop of entry.lateBoostCleanups) stop();
					entry.lateBoostCleanups.clear();
				}
				entry.inputSource = undefined;
				inputs.release();
			}
		});
	}
	private async select(
		call: ExecutionCall,
		key: ActionKey,
		signal: AbortSignal,
		actor: boolean,
		parent?: Entry<Output>,
		handle?: Handle<Output>,
		exhausted?: Set<Entry<Output> | string>,
		skipped?: Set<Entry<Output>>,
		includeInputs = actor,
	) {
		if (!this.limits().maxEntries) return;
		const effect = this.hooks.effect?.(key) ?? key.semantics?.effect;
		const rawMatches = [...this.pool.lookup(key, includeInputs)];
		const orderedMatches = actor
			? [
					...rawMatches.filter((m) => m.entry.work.execution.status !== "running"),
					...rawMatches.filter((m) => m.entry.work.execution.status === "running"),
			  ]
			: rawMatches;
		for (const { entry, match } of orderedMatches) {
			if (signal.aborted) return;
			if (skipped?.has(entry) || (actor && candidateBranch(entry)?.servedTo)) continue;
			if (entry.phase === "running" && entry.work.controller.signal.aborted) continue;
			if (entry.phase === "adopted" && entry.route.reuse === "exclusive_branch") continue;
			if (entry.parent !== parent || (parent && match.kind === "inputs")) continue;
			if (match.kind === "inputs" && effect !== undefined && effect !== "observation") continue;
			const rebuild = match.kind === "inputs" && candidateBranch(entry)?.reconstructionScope === "current_action" &&
				!entry.resultViews?.has(key.key);
			if (rebuild && (exhausted?.has(entry) || exhausted?.has(entry.route.fingerprint))) continue;
			entry.pins++;
			if (actor) this.syncLiveWatch(entry);
			let lease: ReturnType<typeof entry.work.acquire>;
			let resultView: Extract<ResultView<Output>, { ok: true }> | undefined;
			let retire = false;
			try {
				const authorization = await this.hooks.authorize(call, key, entry.route, signal, true);
				if (
					signal.aborted ||
					!authorization.ok ||
					!this.limits().maxEntries ||
					entry.phase === "removed" ||
					(entry.phase === "adopted" && entry.route.reuse === "exclusive_branch")
				) {
					if (!authorization.ok)
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: cause("authorization", authorization.reason),
						});
					continue;
				}
				if (actor) {
					if (entry.route.reuse === "exclusive_branch" && entry.route.adoptable?.() === false) {
						if (entry.phase === "running") {
							this.dropFromPool(entry);
							retire = true;
						} else if (entry.phase === "settled") this.evictFromPool(entry);
						skipped?.add(entry);
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: cause("freshness", "process_taints_unaccepted"),
						});
						continue;
					}
					const runningExclusive =
						entry.work.execution.status === "running" && entry.route.reuse === "exclusive_branch";
					if (
						(runningExclusive && (entry.unadoptable !== undefined || match.kind !== "exact")) ||
						(entry.work.execution.status === "running" && actor && entry.route.separateAuthoritative === true)
					) {
						if (
							(entry.unadoptable !== undefined && !entry.partialOnly) ||
							(!this.hasPartialOutputs(entry) && match.kind === "exact")
						)
							retire = true;
						skipped?.add(entry);
						if (entry.unadoptable) {
							this.hooks.rejection?.(call, {
								candidateID: entry.id,
								match,
								cause: cause("freshness", "process_provenance_indeterminate", entry.unadoptable),
							});
						}
						continue;
					}
					lease = entry.work.acquire(this.nextID());
					if (!lease) continue;
				}
				const actorBudgetMs =
					actor &&
					call.tool === "bash" &&
					typeof call.input.timeout === "number" &&
					Number.isFinite(call.input.timeout) &&
					call.input.timeout > 0
						? call.input.timeout * 1000
						: undefined;
				let waitAbort: AbortController | undefined;
				let stopBoostWatch: (() => void) | undefined;
				let consumerTimedOut = false;
				let budgetTimer: ReturnType<typeof setTimeout> | undefined;
				let timingListener: ((event: "started" | "exited", at: number) => void) | undefined;
				if (actor && actorBudgetMs !== undefined && entry.work.execution.status === "running") {
					if (entry.processStartedAt !== undefined) {
						const endRef = entry.processExitedAt ?? performance.now();
						if (Math.max(0, endRef - entry.processStartedAt) >= actorBudgetMs) {
							skipped?.add(entry);
							this.hooks.rejection?.(call, {
								candidateID: entry.id,
								match,
								cause: cause("compatibility", "timeout_budget_exceeded"),
							});
							continue;
						}
					}
				}
				let waitStaleReason: string | undefined;
				const waitSignal = (() => {
					if (!actor || entry.work.execution.status !== "running") return signal;
					waitAbort = new AbortController();
					const releaseWaitStale = (reason: string) => {
						if (waitStaleReason !== undefined) return;
						waitStaleReason = reason;
						waitAbort!.abort();
					};
					(entry.actorWaitAborts ??= new Map()).set(waitAbort, releaseWaitStale);
					stopBoostWatch =
						entry.actorWaitWatch?.(waitAbort.signal, {
							boost: true,
							onWaitStale: releaseWaitStale,
						}) ?? undefined;
					if (actorBudgetMs !== undefined && entry.processExitedAt === undefined) {
						const armBudget = (fromMs: number) => {
							if (budgetTimer !== undefined) clearTimeout(budgetTimer);
							const remainingMs = actorBudgetMs - Math.max(0, performance.now() - fromMs);
							if (remainingMs <= 0) {
								consumerTimedOut = true;
								waitAbort!.abort();
								return;
							}
							budgetTimer = setTimeout(() => {
								budgetTimer = undefined;
								if (entry.processExitedAt !== undefined) return;
								consumerTimedOut = true;
								waitAbort!.abort();
							}, remainingMs);
							budgetTimer.unref?.();
						};
						if (entry.processStartedAt !== undefined) armBudget(entry.processStartedAt);
						timingListener = (event, at) => {
							if (event === "started") {
								armBudget(at);
								return;
							}
							if (budgetTimer !== undefined) {
								clearTimeout(budgetTimer);
								budgetTimer = undefined;
							}
							if (entry.processStartedAt !== undefined && Math.max(0, at - entry.processStartedAt) >= actorBudgetMs) {
								consumerTimedOut = true;
								waitAbort!.abort();
							}
						};
						(entry.processTimingListeners ??= new Set()).add(timingListener);
					}
					return AbortSignal.any([signal, waitAbort.signal]);
				})();
				const waiting = await (async () => {
					try {
						return await waitForCompletion(
							entry.join ? entry.join(entry.work.completion, waitSignal) : entry.work.completion,
							waitSignal,
						);
					} finally {
						if (budgetTimer !== undefined) clearTimeout(budgetTimer);
						if (timingListener) entry.processTimingListeners?.delete(timingListener);
						if (waitAbort) entry.actorWaitAborts?.delete(waitAbort);
						stopBoostWatch?.();
					}
				})();
				if (consumerTimedOut && !signal.aborted) {
					skipped?.add(entry);
					this.hooks.rejection?.(call, {
						candidateID: entry.id,
						match,
						cause: cause("compatibility", "timeout_budget_exceeded"),
					});
					continue;
				}
				const waitAbortReason = waitStaleReason ?? entry.unadoptable;
				if (waitAbort?.signal.aborted && !signal.aborted && waitAbortReason) {
					skipped?.add(entry);
					this.hooks.rejection?.(call, {
						candidateID: entry.id,
						match,
						cause: cause(
							"freshness",
							waitStaleReason && !waitStaleReason.startsWith("top_evidence:")
								? "process_dependency_changed"
								: "process_provenance_indeterminate",
							waitAbortReason,
						),
					});
					continue;
				}
				if (waiting.status !== "completed" || waiting.value.status !== "succeeded" || signal.aborted) {
					skipped?.add(entry);
					if (
						!signal.aborted &&
						waiting.status === "completed" &&
						waiting.value.status !== "succeeded" &&
						(actor || match.kind === "exact")
					) {
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: waiting.value.cause,
						});
					}
					continue;
				}
				const execution = waiting.value;
				// Timeout is a non-functional execution ceiling: a completed speculative run is soundly reusable
				// across differing timeout budgets only if its process finished strictly within the actor's ceiling.
				if (actorBudgetMs !== undefined) {
					const elapsedMs =
						entry.processExitedAt !== undefined && entry.processStartedAt !== undefined
							? Math.max(0, entry.processExitedAt - entry.processStartedAt)
							: Math.max(0, execution.toolExecution.completedAt - execution.toolExecution.startedAt);
					if (elapsedMs >= actorBudgetMs) {
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: cause("compatibility", "timeout_budget_exceeded"),
						});
						continue;
					}
				}
				const adoptMatched = async () => {
					const view = await this.view(entry, call, key, match, signal);
					if (!view.ok) {
						if (rebuild && view.cause.code === "input_budget_exhausted")
							exhausted?.add(view.snapshotScoped ? entry : entry.route.fingerprint);
						if (actor && match.kind === "exact" && entry.route.reuse === "exclusive_branch")
							this.evictFromPool(entry);
						if (actor || match.kind === "exact")
							this.hooks.rejection?.(call, { candidateID: entry.id, match, cause: view.cause });
						return undefined;
					}
					resultView = view;
					signal.throwIfAborted();
					let output = view.output;
					if (actor && entry.route.reuse === "exclusive_branch") {
						if (!view.validate) {
							try {
								const committed = await execution.output.commit();
								if (match.kind === "exact") output = committed;
							} catch (error) {
								this.evictFromPool(entry);
								const failure = effectCommitFailure(error, "poisoned");
								if (isPoisonedEffectCommit(failure)) throw error;
								this.hooks.rejection?.(call, {
									candidateID: entry.id,
									match,
									cause: failure.resolutionCause ?? cause("commit", "effect_commit_failed", failure.message),
								});
								return undefined;
							}
						}
						lease!.adopt();
						const protectedEntries = this.collectDescendants(entry);
						entry.phase = "adopted";
						this.dropFromPool(entry);
						this.invalidateWorkspace({
							key,
							branch: execution.output,
							protectedEntries,
							abortExclusive:
								effect === "workspace_mutation" ||
								(execution.output.resources.length > 0 && execution.output.effectFree !== true),
						});
						if (!entry.parent) {
							this.adoptedHandles.add(entry.id);
							for (const handleID of entry.handles) this.adoptedHandles.add(handleID);
						}
						await this.keepInputs(entry, execution.output, execution.toolExecution, true);
					} else {
						if (actor && !view.validate) {
							try {
								const committed = await execution.output.commit();
								if (match.kind === "exact") output = committed;
							} catch (error) {
								const failure = effectCommitFailure(error, "poisoned");
								if (isPoisonedEffectCommit(failure)) throw error;
								this.hooks.rejection?.(call, {
									candidateID: entry.id,
									match,
									cause: failure.resolutionCause ?? cause("commit", "effect_commit_failed", failure.message),
								});
								return undefined;
							}
						}
						if (handle) this.attach(handle, entry);
						if (this.pool.isCached(entry)) {
							try {
								this.retainView(entry, key, view);
							} catch {
								/* An opaque result cannot be retained. */
							}
							if (actor || match.kind === "inputs") this.pool.recordHit(entry);
						}
					}
					return { output, view };
				};
				const adopted = actor ? await withRetainedFilesystemReadView(adoptMatched) : await adoptMatched();
				if (!adopted) continue;
				const { output, view } = adopted;
				if (actor) await this.hooks.observed?.(call, key, execution.output).catch(() => {});
				return {
					output,
					served: true,
					reuseKind: view.execution ? ("inputs" as const) : match.kind,
					producerRunID: entry.id,
					toolExecution: view.execution ?? execution.toolExecution,
					reusedInterval: !view.execution || !!view.reused,
					effectFree: entry.route.reuse === "shared_result" || execution.output.effectFree === true,
				};
			} finally {
				this.releaseView(resultView?.resource);
				lease?.release();
				entry.pins--;
				if (entry.phase === "adopted" && !this.pool.has(entry) && !entry.pins)
					void this.disposeBranch(entry);
				else if (retire) {
					this.abortIfIdle(entry);
					this.syncLiveWatch(entry);
				} else {
					this.syncLiveWatch(entry);
					this.releaseUnreferenced(entry);
				}
				this.trim();
			}
		}
	}

	speculate(
		call: ExecutionCall,
		options: { after?: string; signal?: AbortSignal; admitSignal?: AbortSignal; detached?: boolean } = {},
	): SpeculativeRun<Output> {
		const id = this.nextID();
		const controller = new AbortController();
		const rawParent = options.after ? this.handles.get(options.after) : undefined;
		const adoptedLiveParent = Boolean(
			options.after && (!rawParent || rawParent.released) && this.adoptedHandles.has(options.after),
		);
		const parent = adoptedLiveParent ? undefined : rawParent;
		const handle: Handle<Output> = {
			id,
			controller,
			parentUsers: 0,
			parentID: parent ? options.after : undefined,
			released: false,
			...(options.detached ? { detached: true } : {}),
			completion: Promise.resolve({ status: "cancelled", reason: "closed" }),
		};
		if (
			this.lifetime.sealed ||
			this.controller.signal.aborted ||
			options.signal?.aborted ||
			options.admitSignal?.aborted ||
			(options.after && !adoptedLiveParent && (!parent || parent.released))
		)
			return {
				runID: id,
				completion: Promise.resolve({
					status: "rejected",
					reason: options.after ? "parent_unavailable" : "cancelled",
				}),
			};
		this.handles.set(id, handle);
		if (parent) parent.parentUsers++;
		const abort = () => this.release(id);
		options.signal?.addEventListener("abort", abort, { once: true });
		handle.detach = () => options.signal?.removeEventListener("abort", abort);
		const signal = AbortSignal.any([controller.signal, this.controller.signal]);
		const admission = Promise.withResolvers<void>();
		let waitingKey: string | undefined;
		const capacityController = new AbortController();
		let admissionRecord:
			| {
					readonly promise: Promise<void>;
					readonly abortOnActor?: () => void;
					readonly abortCapacityWait?: () => void;
			  }
			| undefined;
		let pinned: Entry<Output> | undefined;
		const admitted = () => {
			admission.resolve();
			if (waitingKey === undefined || !admissionRecord) return;
			const waiters = this.admitting.get(waitingKey);
			waiters?.delete(admissionRecord);
			if (!waiters?.size) this.admitting.delete(waitingKey);
			waitingKey = undefined;
		};
		const releasePinned = async () => {
			if (!pinned) return;
			const prior = pinned;
			pinned = undefined;
			prior.childPins--;
			if (--prior.pins === 0 && prior.phase === "adopted" && !this.pool.has(prior))
				await this.disposeBranch(prior);
			else this.releaseUnreferenced(prior);
		};
		handle.completion = this.lifetime.track(
			(async (): Promise<RunCompletion<Output>> => {
				try {
					const key = await this.hooks.key(call, false);
					signal.throwIfAborted();
					if (!key) return { status: "rejected", reason: "action_not_keyable" };
					let base: Entry<Output> | undefined;
					if (parent) {
						if (!parent.settled && this.atCapacity())
							return { status: "rejected", reason: "concurrency_limit" };
						const ready = await waitForCompletion(parent.completion, signal);
						if (ready.status !== "completed" || ready.value.status !== "completed" || !parent.entry)
							return { status: "rejected", reason: "parent_unavailable" };
						base = parent.entry;
					}
					const specEffect = this.hooks.effect?.(key) ?? key.semantics?.effect;
					let entry: Entry<Output> | undefined;
					let coalesced = false;
					for (;;) {
						while (
							base &&
							(base.route.reuse === "shared_result" ||
								base.phase === "adopted" ||
								candidateBranch(base)?.effectFree === true)
						)
							base = base.parent;
						if (base && base.phase !== "settled")
							return { status: "rejected", reason: "parent_unavailable" };
						if (pinned !== base) {
							await releasePinned();
							if (base) {
								pinned = base;
								pinned.pins++;
								pinned.childPins++;
								this.pool.recordHit(base);
							}
						}
						if (!base) {
							const opening = this.capturing.get(key.key);
							if (opening) await waitForCompletion(opening, signal);
							const inAdmission = this.admitting.get(key.key);
							if (inAdmission?.size) {
								const admitWait = options.admitSignal ? AbortSignal.any([signal, options.admitSignal]) : signal;
								await waitForCompletion(Promise.all([...inAdmission].map((item) => item.promise)), admitWait);
								if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
							}
						}
						// Join any already-pooled candidate (including settled observation inputs) BEFORE registering
						// in `admitting`, so previews/predictions reuse cached snapshots without redundant forks or
						// stealing adoption credit from the original producer.
						const includeInputs = !base && specEffect === "observation";
						const seen = new Set(this.pool.lookup(key, includeInputs).map(({ entry: item }) => item));
						if (seen.size) {
							const joined = await this.select(
								call, key, signal, false, base, handle, new Set(), undefined, includeInputs,
							);
							if (joined) return { status: "completed", ...joined };
							signal.throwIfAborted();
							if (base && base.phase !== "settled") {
								if (base.phase === "adopted") continue;
								return { status: "rejected", reason: "parent_unavailable" };
							}
							const failedExact = [...seen].find(
								(item) =>
									item.parent === base &&
									item.key?.key === key.key &&
									item.work.execution.status === "failed",
							);
							if (failedExact && failedExact.work.execution.status === "failed")
								return { status: "rejected", reason: failedExact.work.execution.cause.code };
						}
						if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
						if (!base && waitingKey === undefined) {
							waitingKey = key.key;
							admissionRecord = {
								promise: admission.promise,
								abortCapacityWait: () => capacityController.abort(),
								...(specEffect === "unbounded" || this.hooks.adoptable?.(call, key) === false
									? {
											abortOnActor: () => {
												if (!handle.parentUsers) controller.abort();
											},
										}
									: {}),
							};
							const waiting = this.admitting.get(key.key) ?? new Set();
							waiting.add(admissionRecord);
							this.admitting.set(key.key, waiting);
						}
						// A serving backend can finish admission already under way when its Actor
						// arrived. New speculative work still yields to pending and executing Actors.
						const precededActor = !this.isActorActive(key.key, true);
						const branch = base ? candidateBranch(base) : undefined;
						if (base && !branch) return { status: "rejected", reason: "parent_unavailable" };
						const route = await this.hooks.route(call, key, signal, branch);
						signal.throwIfAborted();
						if (base && base.phase !== "settled") {
							if (base.phase === "adopted") continue;
							return { status: "rejected", reason: "parent_unavailable" };
						}
						if (!route || (base && (!branch?.checkpoint || route.reuse === "shared_result")))
							return { status: "rejected", reason: "execution_route_missing" };
						const checkPending = specEffect !== "workspace_mutation" &&
							(!precededActor || this.hooks.servesActor?.(call) !== route.backend);
						if (!base && route.reuse === "exclusive_branch" && this.isActorActive(key.key, checkPending))
							return { status: "rejected", reason: "actor_executing" };
						if (!base && !route.partialOutputs && route.reuse === "exclusive_branch" && this.unadoptableKeys.has(key.key))
							return { status: "rejected", reason: "process_provenance_indeterminate" };
						const knownFailed = this.failedKeys.get(`${base?.id ?? ""}\0${key.key}`);
						if (knownFailed) return { status: "rejected", reason: knownFailed.reason };
						const permission = await this.hooks.authorize(call, key, route, signal, false);
						signal.throwIfAborted();
						if (!permission.ok) return { status: "rejected", reason: permission.reason };
						if (base && base.phase !== "settled") {
							if (base.phase === "adopted") continue;
							return { status: "rejected", reason: "parent_unavailable" };
						}
						const findRunning = () =>
							this.pool
								.lookup(key, false)
								.find(
									({ entry: candidate }) =>
										candidate.parent === base &&
										candidate.work.execution.status === "running" &&
										!candidate.work.controller.signal.aborted &&
										!candidate.partialOnly &&
										candidate.route.fingerprint === route.fingerprint,
								)?.entry;
						let rebind = false;
						// An authorized duplicate may have finished during route preparation. Validate its sealed result.
						while (true) {
							const fresh = this.pool
								.lookup(key, false)
								.filter(
									({ entry: item }) =>
										item.parent === base && !seen.has(item) && item.work.execution.status === "succeeded",
								);
							if (!fresh.length) break;
							for (const { entry: item } of fresh) seen.add(item);
							const hit = await this.select(call, key, signal, false, base, handle);
							if (hit) return { status: "completed", ...hit };
							signal.throwIfAborted();
							if (base && base.phase !== "settled") {
								if (base.phase === "adopted") {
									rebind = true;
									break;
								}
								return { status: "rejected", reason: "parent_unavailable" };
							}
						}
						if (rebind) continue;
						entry = findRunning();
						if (entry) {
							coalesced = true;
							this.attach(handle, entry);
							admitted();
							break;
						}
						if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
						if (!base && route.reuse === "exclusive_branch" && this.isActorActive(key.key, checkPending))
							return { status: "rejected", reason: "actor_executing" };
						while (this.atCapacity()) {
							if (capacityController.signal.aborted)
								return { status: "rejected", reason: "concurrency_limit" };
							const maxConcurrent =
								this.hooks.settings().maxConcurrentActions ??
								speculativeConfig().runtime.maxConcurrentActions;
							const needed = Math.max(1, this.running.size - maxConcurrent + 1);
							const ranked: Entry<Output>[] = [];
							const collect = (pred: (other: Entry<Output>) => boolean) => {
								for (const other of this.running) {
									if (!this.hasActiveLeases(other) && !ranked.includes(other) && pred(other)) {
										ranked.push(other);
									}
								}
							};
							collect((o) => o.work.controller.signal.aborted);
							collect((o) => Boolean(o.unadoptable));
							if (!options.detached) collect(() => true);
							const victims = ranked.slice(0, needed);
							if (!victims.length) return { status: "rejected", reason: "concurrency_limit" };
							for (const victim of victims) {
								if (!victim.work.controller.signal.aborted) victim.work.controller.abort();
							}
							let wake: (() => void) | undefined;
							const slotWait = new Promise<void>((resolve) => {
								wake = () => {
									if (wake) this.capacityWaiters.delete(wake);
									resolve();
								};
								this.capacityWaiters.add(wake);
								if (!this.atCapacity()) wake();
							});
							const drainSignal = options.admitSignal
								? AbortSignal.any([signal, options.admitSignal, capacityController.signal])
								: AbortSignal.any([signal, capacityController.signal]);
							try {
								await waitForCompletion(slotWait, drainSignal);
							} finally {
								if (wake) this.capacityWaiters.delete(wake);
							}
							signal.throwIfAborted();
							if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
							if (capacityController.signal.aborted)
								return { status: "rejected", reason: "concurrency_limit" };
							if (base && base.phase !== "settled") {
								if (base.phase === "adopted") {
									rebind = true;
									break;
								}
								return { status: "rejected", reason: "parent_unavailable" };
							}
							if (!base && route.reuse === "exclusive_branch" && this.isActorActive(key.key, checkPending))
								return { status: "rejected", reason: "actor_executing" };
							// Re-check in-flight coalescing atomically after waiting for capacity.
							entry = findRunning();
							if (entry) {
								coalesced = true;
								break;
							}
						}
						if (rebind) continue;
						if (!entry) {
							if (this.atCapacity()) return { status: "rejected", reason: "concurrency_limit" };
							entry = this.makeEntry(call, key, route, id);
							entry.parent = base;
							this.pool.insert(entry, base?.id);
							this.running.add(entry);
							this.attach(handle, entry);
							admitted();
							this.lifetime.track(this.run(entry, branch));
						} else {
							this.attach(handle, entry);
							admitted();
						}
						break;
					}
					const ready = await waitForCompletion(entry.work.completion, signal);
					if (ready.status !== "completed") return { status: "cancelled", reason: "released" };
					const done = ready.value;
					signal.throwIfAborted();
					if (done.status !== "succeeded") return { status: "rejected", reason: done.cause.code };
					if (done.output.inputsOnly) return { status: "rejected", reason: "inputs_only" };
					return {
						status: "completed",
						output: done.output.output,
						toolExecution: done.toolExecution,
						served: coalesced,
						reuseKind: coalesced ? "exact" : undefined,
						producerRunID: entry.id,
						effectFree: entry.route.reuse === "shared_result" || done.output.effectFree === true,
					};
				} catch (error) {
					return {
						status: signal.aborted ? "cancelled" : "rejected",
						reason: signal.aborted ? "released" : errorDetail(error),
					};
				} finally {
					admitted();
					await releasePinned();
					handle.settled = true;
					if (!handle.entry || handle.released) this.release(id);
					if (parent && --parent.parentUsers === 0 && parent.released) this.release(parent.id);
				}
			})(),
		);
		return { runID: id, completion: handle.completion };
	}
	/** Execute is authoritative. Only wait for the matching Speculate stream if Execute reported a hit. */
	private async backendHit(backend: string, callID: string, entries: Entry<Output>[], signal: AbortSignal) {
		if (!this.hooks.servedActor?.(backend, callID)) return;
		for (;;) {
			const matches = entries.filter(entry => candidateBranch(entry)?.servedTo?.(callID));
			const first = matches[0]?.work.execution;
			if (first?.status === "succeeded") {
				// Reparent descendants just as a local commit would. Keep read-only results available for
				// repeated serves. Only the backend can authorize another use, even on an exact match.
				if (matches.some(entry => candidateBranch(entry)!.resources.length)) this.adoptedHandles.clear();
				for (const entry of matches) {
					const branch = candidateBranch(entry)!;
					if (entry.route.reuse === "exclusive_branch" && branch.resources.length) {
						entry.phase = "adopted";
						this.dropFromPool(entry);
						this.adoptedHandles.add(entry.id);
						for (const id of entry.handles) this.adoptedHandles.add(id);
					} else this.pool.recordHit(entry);
				}
				return {
					served: true, reuseKind: "exact" as const, producerRunID: matches[0].id,
					servedRunIDs: matches.map(entry => entry.id), toolExecution: first.toolExecution,
				};
			}
			const running = entries.filter(entry => entry.work.execution.status === "running");
			if (!running.length) return;
			const done = await waitForCompletion(Promise.race(running.map(entry => entry.work.completion)), signal);
			if (done.status !== "completed") return;
		}
	}

	execute(
		call: ExecutionCall,
		options: { signal?: AbortSignal; writtenPaths?: () => readonly string[] | undefined } = {},
	): Promise<ExecuteResult<Output>> {
		return this.lifetime.admit(() =>
			withPriorityIO(async () => {
				const signal = options.signal
					? AbortSignal.any([options.signal, this.controller.signal])
					: this.controller.signal;
			signal.throwIfAborted();
			const key = await this.hooks.key(call, true);
			const actorEffect = key && (this.hooks.effect?.(key) ?? key.semantics?.effect);
			if (key) this.actorPending.set(key.key, (this.actorPending.get(key.key) ?? 0) + 1);
			try {
			const backend = key && this.hooks.servesActor?.(call);
			// Give already-admitted predictions a chance to submit their request. Do not wait for
			// completion, cancel an exact match, or commit anything on the Actor's behalf.
			if (backend && key) {
				const waiting = this.admitting.get(key.key);
				if (waiting?.size) {
					for (const item of [...waiting]) item.abortCapacityWait?.();
					await waitForCompletion(Promise.all([...waiting].map(item => item.promise)), signal);
				}
			}
			const needsInputs = actorEffect === undefined || actorEffect === "observation";
			const actorRoute =
				!backend && key && this.limits().maxEntries && needsInputs
					? await this.hooks.route(call, key, signal).catch(() => undefined)
					: undefined;
			const includeInputs = needsInputs && actorRoute?.separateAuthoritative !== true;
			const exhausted = new Set<Entry<Output> | string>();
			const skipped = new Set<Entry<Output>>();
			while (!backend && key && this.limits().maxEntries) {
				signal.throwIfAborted();
				const seen = new Set(this.pool.lookup(key, false).map(({ entry }) => entry));
				const selected = await withForegroundPriority(() =>
					this.select(call, key, signal, true, undefined, undefined, exhausted, skipped, includeInputs),
				);
				if (selected) return selected;
				const opening = this.capturing.get(key.key);
				const admissions: Promise<void>[] = [];
				for (const item of [...(this.admitting.get(key.key) ?? [])]) {
					item.abortCapacityWait?.();
					if (item.abortOnActor) item.abortOnActor();
					else admissions.push(item.promise);
				}
				if (opening) admissions.push(opening);
				if (admissions.length) {
					await waitForCompletion(Promise.all(admissions), signal);
					continue;
				}
				if (!this.pool.lookup(key, false).some(({ entry }) => !seen.has(entry) && !skipped.has(entry))) break;
			}
			const knownUnadoptable = key && !skipped.size ? this.unadoptableKeys.get(key.key) : undefined;
			if (knownUnadoptable) {
				this.hooks.rejection?.(call, {
					candidateID: knownUnadoptable.id,
					match: { kind: "exact", distance: 0 },
					cause: cause("freshness", "process_provenance_indeterminate", knownUnadoptable.reason),
				});
			}
			signal.throwIfAborted();
			const nativeEffect = key && (this.hooks.effect?.(key) ?? key.semantics?.effect);
			const wasExecuting = this.actorExecuting.size > 0;
			if (key) this.actorExecuting.set(key.key, (this.actorExecuting.get(key.key) ?? 0) + 1);
			if (!wasExecuting && this.actorExecuting.size > 0) this.syncAllLiveWatches();
			const id = this.nextID();
			const started = performance.now();
			const pinned = backend && key ? this.pool.lookup(key, false)
				.filter(({ entry, match }) => entry.route.backend === backend && match.kind === "exact")
				.map(({ entry }) => entry) : [];
			for (const entry of pinned) entry.pins++;
			const ready = Promise.withResolvers<void>();
			if (key) this.capturing.set(key.key, ready.promise);
			let capture: AuthoritativeResultCapture<Output> | undefined;
			let pending: Entry<Output> | undefined;
			try {
				try {
					if (!backend && this.limits().maxEntries) {
						const candidate = await this.hooks.capture(call, key, signal).catch(() => undefined);
						if (candidate && exhausted.has(candidate.route.fingerprint)) {
							await Promise.resolve(candidate.dispose()).catch(() => {});
						} else {
							capture = candidate;
						}
					}
					if (key && capture && !capture.inputsOnly && capture.route.reuse === "shared_result") {
						pending = this.makeEntry(call, key, capture.route, id);
						pending.work.start(started);
						this.pool.insert(pending);
					}
				} finally {
					ready.resolve();
					if (key && this.capturing.get(key.key) === ready.promise) this.capturing.delete(key.key);
				}
				const inputs = this.borrow();
				if (capture?.inputSource) this.captures.add(capture.inputSource);
				const dependencies: TimelineDependency[] = [];
				const nativeObserved = !backend ? this.hooks.observeNativeWorkspace?.(call, key) : undefined;
				let finalizedInvalidation = false;
				const finalizeNativeInvalidation = (completed: boolean) => {
					if (finalizedInvalidation || backend) return;
					finalizedInvalidation = true;
					const summary = nativeObserved?.finish();
					const needsAbort = nativeEffect === "workspace_mutation" || Boolean(summary?.mutated || summary?.uncertain);
					if (completed ? Boolean(key || needsAbort || summary?.paths?.length) : Boolean(needsAbort)) {
						this.invalidateWorkspace({
							key,
							writtenPaths: summary ? (!summary.uncertain ? summary.paths : undefined) : options.writtenPaths?.(),
							abortExclusive: needsAbort,
						});
					}
				};
				try {
					const { output, computation } = await TimelineInterval.measure(
						() => withForegroundPriority(() => this.hooks.native(call, key, signal, { inputs: inputs.lookup }, dependencies)),
						() => [...dependencies, ...(capture?.computationDependencies ?? [])],
						{ id, source: "actor_result" },
					);
					if (backend && call.id) {
						const hit = await this.backendHit(backend, call.id, pinned, signal);
						if (hit) return { output, ...hit };
					}
					if (backend && nativeEffect !== "observation") this.adoptedHandles.clear();
					finalizeNativeInvalidation(true);
					if (
						capture &&
						this.limits().maxEntries &&
						(capture.inputsOnly || capture.inputSource || !this.hooks.reject?.(output))
					) {
						try {
							const branch = await capture.seal(this.hooks.reject?.(output) ? undefined : output);
							const entry = pending ?? this.makeEntry(call, key, capture.route, id);
							if (entry.route.reuse === "exclusive_branch") {
								// The native call has already applied these effects.
								try {
									await this.keepInputs(entry, branch, computation, true);
								} finally {
									void this.lifetime.release(branch);
								}
							} else {
								entry.work.start(computation.startedAt);
								this.retain(entry, branch, computation);
							}
							pending = undefined;
						} catch {
							/* Optional capture cannot change the authoritative result. */
						}
					}
					if (key) await this.hooks.observed?.(call, key).catch(() => {});
					return { output, served: false, toolExecution: computation, producerRunID: id };
				} finally {
					finalizeNativeInvalidation(false);
					if (pending) {
						pending.work.fail(cause("execution", "actor_result_unavailable"), performance.now() - started);
						this.remove(pending);
					}
					if (capture?.inputSource) this.captures.delete(capture.inputSource);
					await this.lifetime.release(capture);
					inputs.release();
				}
			} finally {
				for (const entry of pinned) {
					entry.pins--;
					if (entry.phase === "adopted" && !entry.pins) void this.disposeBranch(entry);
					else this.releaseUnreferenced(entry);
				}
				if (pinned.length) this.trim();
				if (key) {
					const remaining = (this.actorExecuting.get(key.key) ?? 1) - 1;
					if (remaining > 0) this.actorExecuting.set(key.key, remaining);
					else this.actorExecuting.delete(key.key);
					if (this.actorExecuting.size === 0) this.syncAllLiveWatches();
				}
			}
			} finally {
				if (key) {
					const remaining = (this.actorPending.get(key.key) ?? 1) - 1;
					if (remaining > 0) this.actorPending.set(key.key, remaining);
					else this.actorPending.delete(key.key);
				}
			}
		}));
	}
	/** Withdraw caller interest; unadmitted requests cancel, while running root fills remain managed by the cache. */
	release(id: string): void {
		const handle = this.handles.get(id);
		if (!handle) return;
		handle.released = true;
		handle.detach?.();
		if (handle.parentUsers) return;
		const entry = handle.entry;
		this.handles.delete(id);
		handle.controller.abort();
		if (!entry) return;
		entry.handles.delete(id);
		this.releaseUnreferenced(entry);
	}
	snapshot(): SpeculativeCacheSnapshot {
		const entries = this.pool.cached();
		const exclusive = entries.filter((entry) => entry.route.reuse === "exclusive_branch");
		return {
			cacheCapacity: this.limits().maxEntries,
			cacheByteCapacity: this.limits().maxBytes,
			cacheEntries: entries.length,
			inFlightJobs: this.running.size,
			resultEntries: entries.length - exclusive.length,
			resultBytes: entries
				.filter((entry) => entry.route.reuse === "shared_result")
				.reduce((sum, entry) => sum + entry.estimatedBytes, 0),
			branchEntries: exclusive.length,
			branchBytes: exclusive.reduce((sum, entry) => sum + entry.estimatedBytes, 0),
			exclusiveCandidates: exclusive.length,
			sharedCandidates: entries.length - exclusive.length,
		};
	}
	async flush() {
		await this.lifetime.drain();
	}
	close() {
		this.controller.abort();
		this.unadoptableKeys.clear();
		this.failedKeys.clear();
		for (const handle of [...this.handles.values()]) this.release(handle.id);
		for (const entry of this.running) entry.work.controller.abort();
		return this.lifetime.close(async () => {
			await this.lifetime.drain();
			for (const handle of [...this.handles.values()]) if (handle.entry) this.remove(handle.entry);
			for (const entry of this.pool.values()) this.remove(entry);
			this.handles.clear();
		});
	}
}

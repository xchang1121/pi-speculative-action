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
	UnadoptableScope,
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
}
interface IndexedEntry<Entry> {
	readonly entry: Entry;
	readonly memberships: Set<string>;
	parentID?: string;
	inputs?: boolean;
	inputPayloads?: boolean;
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
			row.inputPayloads = branch.inputPayloads !== false;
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
			let current =
				path.isAbsolute(resource) && !resource.includes("/.") && !resource.includes("//")
					? resource
					: path.resolve(resource);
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
			.sort(([a, x], [b, y]) => x - y || Number(!!b.inputPayloads) - Number(!!a.inputPayloads) || b.recency - a.recency)
			.map(([{ entry }]) => entry);
	}
	lookup(action: ActionKey, mode: "direct" | "inputs" = "direct") {
		const exact = this.partitions.get(`exact:${action.key}`);
		const views = this.partitions.get(`view:${action.key}`);
		const range = speculativeConfig().runtime.inputDistanceRange;
		const result: { entry: Entry; match: ActionKeyMatch; inputPayloads: boolean; recency: number }[] = [];
		if (mode === "direct") {
			const candidates = new Set([...(exact ?? []), ...(views ?? [])]);
			for (const row of candidates) {
				const match =
					(row.entry.key && actionKeyMatch(row.entry.key, action)) ??
					(views?.has(row) ? { kind: "inputs" as const, distance: Number.MAX_SAFE_INTEGER - range - 1 } : undefined);
				if (match)
					result.push({
						entry: row.entry,
						match,
						inputPayloads: Boolean(row.inputPayloads),
						recency: row.recency,
					});
			}
		} else {
			const paths = action.resources.flatMap((resource) =>
				action.resourceRoot !== undefined || path.isAbsolute(resource)
					? [path.resolve(action.resourceRoot ?? "", resource)]
					: [],
			);
			for (const [row, depth] of this.inputRecords(paths)) {
				if (exact?.has(row) || views?.has(row)) continue;
				result.push({
					entry: row.entry,
					match: { kind: "inputs" as const, distance: Number.MAX_SAFE_INTEGER - range + depth },
					inputPayloads: Boolean(row.inputPayloads),
					recency: row.recency,
				});
			}
		}
		return result.sort(
			(a, b) =>
				a.match.distance - b.match.distance ||
				Number(b.inputPayloads) - Number(a.inputPayloads) ||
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
	get cachedBytes(): number {
		return this.totalCachedBytes;
	}
	trim(
		limits: ResultCacheLimits,
		canEvictForEntries: (entry: Entry) => boolean,
		canEvictForBytes: (entry: Entry) => boolean,
		onDropViews: (entry: Entry) => void,
		onEvict: (entry: Entry) => void,
		extraBytes: () => number,
		reserveBytes = 0,
		viewBytesOf?: (entry: Entry) => number,
	) {
		if (this.cachedOrder.size > limits.maxEntries) {
			for (const row of [...this.cachedOrder.values()]) {
				if (this.cachedOrder.size <= limits.maxEntries) break;
				if (!this.cachedOrder.has(row.entry.id) || !canEvictForEntries(row.entry)) continue;
				onEvict(row.entry);
			}
		}
		const deficit = this.totalCachedBytes + extraBytes() + reserveBytes - limits.maxBytes;
		if (deficit <= 0) return;
		if (reserveBytes > 0) {
			let reclaimable = 0;
			for (const row of this.cachedOrder.values()) {
				if (canEvictForBytes(row.entry)) reclaimable += finiteValue(row.entry.estimatedBytes);
				else if (viewBytesOf) reclaimable += viewBytesOf(row.entry);
			}
			if (reclaimable < deficit) return;
		}
		for (const row of [...this.cachedOrder.values()]) {
			if (this.totalCachedBytes + extraBytes() + reserveBytes <= limits.maxBytes) break;
			if (this.cachedOrder.has(row.entry.id)) onDropViews(row.entry);
		}
		if (this.totalCachedBytes + extraBytes() + reserveBytes > limits.maxBytes) {
			for (const row of [...this.cachedOrder.values()]) {
				if (this.totalCachedBytes + extraBytes() + reserveBytes <= limits.maxBytes) break;
				if (!this.cachedOrder.has(row.entry.id) || !canEvictForBytes(row.entry)) continue;
				onEvict(row.entry);
			}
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
	phase: EntryPhase;
	version: number;
	startedAt?: number;
	wholeUsable: boolean;
	terminateReason?: string;
	borrowedBytes?: number;
	unadoptable?: string;
	unadoptableAbort?: AbortController;
	releaseWaiters?: Set<() => void>;
	join?: <U>(promise: Promise<U>, signal?: AbortSignal, foreground?: boolean) => Promise<U>;
	actorWaitWatch?: (signal: AbortSignal) => (() => void) | void;
	liveWatch?: () => void;
	disposed?: boolean;
	inputSource?: object;
	estimatedBytes: number;
	resultViews?: Map<string, RetainedResultView<Output>>;
}
interface CandidateHit<Output> {
	readonly entry: Entry<Output>;
	readonly match: ActionKeyMatch;
}
interface QueryContext<Output> {
	readonly exhausted: Set<Entry<Output> | string>;
	readonly skippedReady: Map<Entry<Output>, Partial<Record<ActionKeyMatch["kind"], number>>>;
	readonly skippedRunning: Set<Entry<Output>>;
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
	startedAt: number;
	released: boolean;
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
			readonly abortOnActor: () => void;
		}>
	>();
	private readonly running = new Set<Entry<Output>>();
	private readonly slotWaiters = new Set<() => void>();
	private readonly actorExecuting = new Map<string, number>();
	private readonly adoptedHandles = new Set<string>();
	private readonly unadoptableKeys = new Map<string, { readonly id: string; readonly reason: string }>();
	private borrowedBytes = 0;
	private poolVersion = 0;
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
	private atCapacity() {
		return (
			this.running.size >=
			(this.hooks.settings().maxConcurrentActions ?? speculativeConfig().runtime.maxConcurrentActions)
		);
	}
	private removeRunning(entry: Entry<Output>): void {
		if (this.running.delete(entry) && !this.atCapacity() && this.slotWaiters.size) {
			for (const wake of [...this.slotWaiters]) wake();
		}
	}
	private abortRunning(predicate: (entry: Entry<Output>) => boolean) {
		for (const entry of [...this.running]) {
			if (!entry.pins && predicate(entry)) {
				this.syncLiveWatch(entry);
				entry.work.controller.abort();
			}
		}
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
	private effectiveParent(entry: Entry<Output>) {
		let base = entry.parent;
		while (base?.phase === "adopted") base = base.parent;
		return base;
	}
	private isDescendant(entry: Entry<Output>, ancestor: Entry<Output>): boolean {
		for (let cur = entry.parent; cur; cur = cur.parent) if (cur === ancestor) return true;
		return false;
	}
	private isCacheRetained(entry: Entry<Output>) {
		for (let cur: Entry<Output> | undefined = entry; cur; cur = this.effectiveParent(cur))
			if (!this.pool.isCached(cur)) return false;
		return true;
	}
	private chargeBorrowed(entry: Entry<Output>) {
		if (
			entry.phase === "settled" &&
			!entry.disposed &&
			!entry.borrowedBytes &&
			entry.estimatedBytes > 0 &&
			!this.pool.isCached(entry) &&
			this.hasLiveConsumer(entry)
		) {
			entry.borrowedBytes = finiteValue(entry.estimatedBytes);
			this.borrowedBytes += entry.borrowedBytes;
		}
	}
	private dropFromPool(entry: Entry<Output>) {
		const wasCached = this.pool.isCached(entry);
		for (const key of entry.resultViews?.keys() ?? []) this.setView(entry, key);
		const children = this.pool.childrenOf(entry);
		if (entry.phase === "adopted") {
			if (children.length) {
				this.pool.reparentChildren(entry, this.effectiveParent(entry)?.id);
				for (const child of children) child.version++;
				this.poolVersion++;
			}
		}
		this.pool.delete(entry);
		if (wasCached) this.chargeBorrowed(entry);
		if (entry.phase !== "adopted") {
			for (const child of children)
				if (this.pool.isCached(child) && !this.isCacheRetained(child)) this.evictFromPool(child);
		}
	}
	private wakeReleaseWaiters(entry: Entry<Output>) {
		const waiters = entry.releaseWaiters;
		if (!waiters?.size) return;
		entry.releaseWaiters = undefined;
		for (const wake of waiters) wake();
	}
	private onExclusiveReleased(entry: Entry<Output>) {
		if (this.pool.has(entry)) this.poolVersion++;
		this.wakeReleaseWaiters(entry);
	}
	private executionStatus(entry: Entry<Output>) {
		return entry.work.execution.status;
	}
	private isExclusiveBusy(entry: Entry<Output>): boolean {
		return (
			entry.route.reuse === "exclusive_branch" &&
			entry.phase === "settled" &&
			entry.work.reservation.kind === "exclusive" &&
			entry.work.reservation.status === "reserved"
		);
	}
	private async waitForExclusiveRelease(entry: Entry<Output>, signal: AbortSignal): Promise<void> {
		if (!this.isExclusiveBusy(entry)) return;
		let wake!: () => void;
		const released = new Promise<void>((resolve) => {
			wake = resolve;
		});
		const waiters = entry.releaseWaiters ?? (entry.releaseWaiters = new Set());
		waiters.add(wake);
		try {
			if (this.isExclusiveBusy(entry)) await waitForCompletion(released, signal);
		} finally {
			waiters.delete(wake);
			if (!waiters.size && entry.releaseWaiters === waiters) entry.releaseWaiters = undefined;
		}
		signal.throwIfAborted();
	}
	private remove(entry: Entry<Output>) {
		if (entry.phase === "removed") return;
		entry.phase = "removed";
		entry.version++;
		this.wakeReleaseWaiters(entry);
		this.dropFromPool(entry);
		for (const id of entry.handles) {
			const handle = this.handles.get(id);
			handle?.detach?.();
			this.handles.delete(id);
		}
		entry.handles.clear();
		void this.disposeBranch(entry);
	}
	private hasLiveConsumer(entry: Entry<Output>) {
		return entry.pins > 0 || entry.handles.size > 0 || this.hasParentUsers(entry);
	}
	private cacheOwnsFill(entry: Entry<Output>) {
		return (
			entry.phase === "running" &&
			!entry.terminateReason &&
			!this.effectiveParent(entry) &&
			this.limits().maxEntries > 0 &&
			(entry.wholeUsable || this.hasPartialOutputs(entry)) &&
			(entry.route.reuse !== "exclusive_branch" || entry.route.adoptable?.() !== false)
		);
	}
	/** Single convergence point for release, unpin, evidence revocation, workspace mutation, and eviction. */
	private reconcile(entry: Entry<Output>) {
		if (!entry.wholeUsable) {
			if (this.pool.has(entry)) this.dropFromPool(entry);
			entry.unadoptableAbort?.abort();
		}
		this.syncLiveWatch(entry);
		if (entry.phase === "running") {
			if (entry.terminateReason) {
				if (!entry.pins && !this.hasParentUsers(entry) && this.running.has(entry))
					entry.work.controller.abort();
				return;
			}
			if (!this.hasLiveConsumer(entry) && !this.cacheOwnsFill(entry) && this.running.has(entry))
				entry.work.controller.abort();
			return;
		}
		if (entry.phase === "adopted") {
			if (!this.pool.has(entry) && !entry.pins) void this.disposeBranch(entry);
			return;
		}
		if (entry.phase === "settled" && !this.hasLiveConsumer(entry) && !this.isCacheRetained(entry)) {
			this.remove(entry);
		}
	}
	private revokeBranchFamily(entry: Entry<Output>, reason: string) {
		const affected: Entry<Output>[] = [entry];
		for (const candidate of [...this.running, ...this.pool.values()]) {
			if (candidate !== entry && this.isDescendant(candidate, entry)) affected.push(candidate);
		}
		for (const target of affected) {
			target.unadoptable ??= reason;
			target.wholeUsable = false;
			target.terminateReason ??= reason;
			this.reconcile(target);
		}
	}
	private revokeEntry(entry: Entry<Output>) {
		entry.wholeUsable = false;
		this.reconcile(entry);
	}
	private evictFromPool(entry: Entry<Output>) {
		if (this.pool.has(entry)) this.dropFromPool(entry);
		this.reconcile(entry);
	}
	private hasParentUsers(entry: Entry<Output>) {
		return (
			entry.childPins > 0 || [...entry.handles].some((id) => (this.handles.get(id)?.parentUsers ?? 0) > 0)
		);
	}
	private trim(reserveBytes = 0) {
		this.pool.trim(
			this.limits(),
			(entry) => !entry.pins && entry.phase !== "running",
			(entry) => !entry.pins && entry.phase !== "running" && entry.handles.size === 0 && !this.hasParentUsers(entry),
			(entry) => {
				for (const key of entry.resultViews?.keys() ?? []) this.setView(entry, key);
			},
			(entry) => this.evictFromPool(entry),
			() => this.borrowedBytes,
			reserveBytes,
			(entry) => {
				let bytes = 0;
				for (const view of entry.resultViews?.values() ?? []) bytes += view.bytes;
				return bytes;
			},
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
		entry.version++;
		if (view) this.poolVersion++;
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
				const seen = new Set<Entry<Output>>();
				function* emit(entries: Iterable<Entry<Output>>) {
					for (const entry of entries) {
						if (
							seen.has(entry) ||
							entry === exclude ||
							entry.parent ||
							entry.route.reuse !== "shared_result" ||
							entry.work.controller.signal.aborted
						)
							continue;
						seen.add(entry);
						const source = candidateBranch(entry)?.inputSource ?? entry.inputSource;
						if (!source) continue;
						if (!leases.has(entry)) {
							entry.pins++;
							leases.add(entry);
						}
						yield source;
					}
				}
				yield* emit(session.pool.lookupInputs(path ? [path] : undefined));
				yield* emit(session.running);
				yield* session.captures;
			},
			release: () => {
				released = true;
				for (const entry of leases) {
					entry.pins--;
					this.reconcile(entry);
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
	private syncLiveWatch(entry: Entry<Output>) {
		const shouldWatch =
			entry.phase === "running" &&
			entry.route.reuse === "exclusive_branch" &&
			entry.wholeUsable &&
			!entry.unadoptable &&
			!entry.terminateReason &&
			Boolean(entry.actorWaitWatch) &&
			(entry.pins > 0 || this.actorExecuting.size === 0);
		if (shouldWatch) {
			if (!entry.liveWatch) entry.liveWatch = entry.actorWaitWatch!(entry.work.controller.signal) ?? undefined;
		} else if (entry.liveWatch) {
			const stop = entry.liveWatch;
			entry.liveWatch = undefined;
			stop();
		}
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
		const entry: Entry<Output> = {
			call,
			id,
			key,
			route,
			work: new CandidateExecution(
				route.reuse === "exclusive_branch" ? "exclusive" : "shared",
				undefined,
				() => this.onExclusiveReleased(entry),
			),
			handles: new Set(),
			pins: 0,
			childPins: 0,
			estimatedBytes: 0,
			phase: "running",
			version: 0,
			wholeUsable: true,
			startedAt: performance.now(),
		};
		return entry;
	}
	private retain(entry: Entry<Output>, branch: WorldBranch<Output>, execution: TimelineInterval) {
		const limits = this.limits();
		entry.estimatedBytes = estimateStructuredBytes(branch.output) + inputIndexBytes(branch) + branch.capturedBytes;
		entry.phase = "settled";
		entry.version++;
		entry.work.succeed(branch, execution, execution.completedAt - execution.startedAt);
		if (entry.route.reuse === "exclusive_branch" && entry.route.adoptable?.() === false) {
			this.revokeEntry(entry);
			return;
		}
		if (
			limits.maxEntries <= 0 ||
			entry.estimatedBytes > limits.maxBytes ||
			(entry.key && this.hooks.cacheable?.(entry.call, entry.key) === false)
		) {
			this.evictFromPool(entry);
			return;
		}
		const wasCached = this.pool.isCached(entry);
		const incomingBytes = wasCached ? 0 : finiteValue(entry.estimatedBytes);
		this.trim(incomingBytes);
		if (
			!wasCached &&
			this.pool.cachedBytes + this.borrowedBytes + incomingBytes > limits.maxBytes
		) {
			this.evictFromPool(entry);
			return;
		}
		this.pool.settle(entry, branch, entry.route.reuse === "shared_result", this.effectiveParent(entry)?.id);
		this.poolVersion++;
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
	private rememberUnadoptable(key: string, id: string, reason: string) {
		const max = this.limits().maxEntries;
		if (!max) return;
		this.unadoptableKeys.delete(key);
		this.unadoptableKeys.set(key, { id, reason });
		while (this.unadoptableKeys.size > max) this.unadoptableKeys.delete(this.unadoptableKeys.keys().next().value!);
	}
	invalidateWorkspace(
		options: {
			key?: ActionKey;
			branch?: WorldBranch<Output>;
			writtenPaths?: readonly string[];
			beforeMs?: number;
			abortExclusive?: boolean;
			abortAll?: boolean;
			softPartial?: boolean;
			exclude?: Entry<Output>;
		} = {},
	): void {
		const { key, branch, writtenPaths, beforeMs, abortExclusive, abortAll, softPartial, exclude } = options;
		this.unadoptableKeys.clear();
		if (key) {
			if ((this.hooks.effect?.(key) ?? key.semantics?.effect) === "observation" || branch?.effectFree) return;
			this.adoptedHandles.clear();
			const paths =
				writtenPaths ??
				(branch?.resources ?? key.resources).flatMap((value) =>
					key.resourceRoot || path.isAbsolute(value) ? [path.resolve(key.resourceRoot ?? "", value)] : [],
				);
			if (paths.length) {
				this.hooks.writes?.(paths);
				for (const entry of this.pool.cached()) {
					if (entry === exclude || (exclude && this.isDescendant(entry, exclude))) continue;
					const revoked = candidateBranch(entry)?.invalidateInputs?.(paths);
					if (revoked?.length) this.pool.invalidateInputs(entry, revoked);
				}
			}
		}
		if (abortAll) {
			this.abortRunning((entry) => entry !== exclude && !(exclude && this.isDescendant(entry, exclude)) && (entry.startedAt ?? Infinity) < (beforeMs ?? Infinity));
		} else if (abortExclusive || beforeMs !== undefined) {
			const cutoff = beforeMs ?? Infinity;
			for (const entry of [...this.running]) {
				if (
					entry === exclude ||
					(exclude && this.isDescendant(entry, exclude)) ||
					(softPartial && !entry.wholeUsable) ||
					this.effectiveParent(entry) ||
					entry.route.reuse !== "exclusive_branch" ||
					(entry.startedAt ?? Infinity) >= cutoff
				)
					continue;
				entry.wholeUsable = false;
				if (!softPartial || !this.hasPartialOutputs(entry)) entry.terminateReason ??= "workspace_invalidated";
				this.reconcile(entry);
			}
		}
	}
	private run(entry: Entry<Output>, parent?: WorldBranch<Output>): Promise<void> {
		return withPromotablePriority(async (join) => {
			entry.join = join;
			const { call, key, route, id, work } = entry;
			const started = performance.now();
			entry.startedAt = started;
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
								onUnadoptable: (reason, scope: UnadoptableScope = "terminate") => {
									if (entry.work.controller.signal.aborted) return;
									entry.unadoptable ??= reason;
									entry.wholeUsable = false;
									if (scope === "branch_family") {
										this.revokeBranchFamily(entry, reason);
										return;
									}
									if (scope === "terminate" || !this.hasPartialOutputs(entry)) {
										entry.terminateReason ??= reason;
									}
									if (!entry.parent && entry.key && entry.route.reuse === "exclusive_branch" && reason !== "process_stalled")
										this.rememberUnadoptable(entry.key.key, entry.id, reason);
									this.reconcile(entry);
								},
								onActorWait: (watch) => {
									entry.actorWaitWatch = watch;
									this.syncLiveWatch(entry);
								},
							},
							parent,
						),
					(b) => b.computationDependencies ?? [],
					{ id, source: "speculation" },
				);
				branch = evaluation.output;
				work.controller.signal.throwIfAborted();
				if (branch.inputsOnly || entry.unadoptable || !entry.wholeUsable || this.hooks.reject?.(branch.output)) {
					await this.keepInputs(entry, branch, evaluation.computation, false);
					throw new Error("output_rejected");
				}
				if (route.reuse === "exclusive_branch") {
					await this.keepInputs(entry, branch, evaluation.computation, false);
					work.controller.signal.throwIfAborted();
					if (entry.unadoptable || !entry.wholeUsable) throw new Error("output_rejected");
				}
				this.removeRunning(entry);
				this.retain(entry, branch, evaluation.computation);
				this.hooks.event?.(call, id, route, "succeeded", performance.now() - started, branch);
			} catch (error) {
				this.removeRunning(entry);
				const failure = entry.unadoptable
					? cause("freshness", "process_provenance_indeterminate", entry.unadoptable)
					: cause("execution", "candidate_failed", errorDetail(error));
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
				this.removeRunning(entry);
				this.syncLiveWatch(entry);
				entry.inputSource = undefined;
				inputs.release();
			}
		});
	}
	private createQueryContext(): QueryContext<Output> {
		return {
			exhausted: new Set(),
			skippedReady: new Map(),
			skippedRunning: new Set(),
		};
	}
	private isReadySkipped(ctx: QueryContext<Output>, entry: Entry<Output>, kind: ActionKeyMatch["kind"]): boolean {
		return ctx.skippedReady.get(entry)?.[kind] === entry.version;
	}
	private markReadySkipped(ctx: QueryContext<Output>, entry: Entry<Output>, kind: ActionKeyMatch["kind"]): void {
		let record = ctx.skippedReady.get(entry);
		if (!record) ctx.skippedReady.set(entry, (record = {}));
		record[kind] = entry.version;
	}
	private scanCandidates(
		call: ExecutionCall,
		key: ActionKey,
		mode: "direct" | "inputs",
		parent: Entry<Output> | undefined,
		ctx: QueryContext<Output>,
		actor: boolean,
	): {
		readonly poolVersion: number;
		readonly ready: CandidateHit<Output>[];
		readonly running: CandidateHit<Output>[];
	} {
		const poolVersion = this.poolVersion;
		if (!this.limits().maxEntries) return { poolVersion, ready: [], running: [] };
		const effect = this.hooks.effect?.(key) ?? key.semantics?.effect;
		if (mode === "inputs" && (parent || (effect !== undefined && effect !== "observation")))
			return { poolVersion, ready: [], running: [] };
		const ready: CandidateHit<Output>[] = [];
		const running: CandidateHit<Output>[] = [];
		for (const { entry, match } of this.pool.lookup(key, mode)) {
			const status = entry.work.execution.status;
			if (status === "succeeded") {
				if (entry.phase === "adopted" && entry.route.reuse === "exclusive_branch") continue;
				const base = parent ? entry.parent : this.effectiveParent(entry);
				if (base !== parent || (parent && match.kind === "inputs")) continue;
				if (match.kind === "inputs" && effect !== undefined && effect !== "observation") continue;
				if (this.isReadySkipped(ctx, entry, match.kind)) continue;
				const branch = candidateBranch(entry);
				if (
					match.kind === "inputs" &&
					!entry.resultViews?.has(key.key) &&
					branch?.canReconstruct?.({ action: key, args: call.input }) === false
				)
					continue;
				const rebuild =
					match.kind === "inputs" &&
					branch?.reconstructionScope === "current_action" &&
					!entry.resultViews?.has(key.key);
				if (rebuild && (ctx.exhausted.has(entry) || ctx.exhausted.has(entry.route.fingerprint))) continue;
				ready.push({ entry, match });
			} else if (status === "running" && !entry.work.controller.signal.aborted && match.kind !== "inputs") {
				if (actor) {
					if (!ctx.skippedRunning.has(entry) && this.effectiveParent(entry) === undefined)
						running.push({ entry, match });
				} else if (entry.parent === parent && entry.wholeUsable) {
					running.push({ entry, match });
				}
			}
		}
		return { poolVersion, ready, running };
	}
	private async adoptReadyEntry(
		entry: Entry<Output>,
		match: ActionKeyMatch,
		call: ExecutionCall,
		key: ActionKey,
		signal: AbortSignal,
		actor: boolean,
		handle: Handle<Output> | undefined,
		ctx: QueryContext<Output>,
		preAuthorized = false,
	): Promise<
		| { readonly status: "hit"; readonly result: ExecuteResult<Output> }
		| { readonly status: "busy" }
		| { readonly status: "miss" }
	> {
		const rebuild =
			match.kind === "inputs" &&
			candidateBranch(entry)?.reconstructionScope === "current_action" &&
			!entry.resultViews?.has(key.key);
		if (rebuild && (ctx.exhausted.has(entry) || ctx.exhausted.has(entry.route.fingerprint))) return { status: "miss" };
		entry.pins++;
		let lease: ReturnType<typeof entry.work.acquire>;
		let resultView: Extract<ResultView<Output>, { ok: true }> | undefined;
		try {
			if (!preAuthorized) {
				const authorization = await this.hooks.authorize(call, key, entry.route, signal, true);
				if (signal.aborted || !authorization.ok) {
					if (!authorization.ok) {
						this.markReadySkipped(ctx, entry, match.kind);
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: cause("authorization", authorization.reason),
						});
					}
					return { status: "miss" };
				}
			}
			if (
				signal.aborted ||
				!this.limits().maxEntries ||
				!entry.wholeUsable ||
				entry.phase === "removed" ||
				(entry.phase === "adopted" && entry.route.reuse === "exclusive_branch")
			)
				return { status: "miss" };
			if (actor && entry.route.reuse === "exclusive_branch" && entry.route.adoptable?.() === false) {
				this.revokeEntry(entry);
				this.markReadySkipped(ctx, entry, match.kind);
				this.hooks.rejection?.(call, {
					candidateID: entry.id,
					match,
					cause: cause("freshness", "process_taints_unaccepted"),
				});
				return { status: "miss" };
			}
			const execution = entry.work.execution;
			if (execution.status !== "succeeded") return { status: "miss" };
			// Timeout is a non-functional execution ceiling: a completed speculative run is soundly reusable
			// across differing timeout budgets only if it finished strictly within the actor's timeout ceiling.
			if (actor && call.tool === "bash") {
				const actorTimeoutSec = call.input.timeout;
				if (typeof actorTimeoutSec === "number" && Number.isFinite(actorTimeoutSec) && actorTimeoutSec > 0) {
					const elapsedMs = Math.max(0, execution.toolExecution.completedAt - execution.toolExecution.startedAt);
					if (elapsedMs >= actorTimeoutSec * 1000) {
						this.markReadySkipped(ctx, entry, match.kind);
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: cause("compatibility", "timeout_budget_exceeded"),
						});
						return { status: "miss" };
					}
				}
			}
			if (actor) {
				lease = entry.work.acquire(this.nextID());
				if (!lease) {
					if (this.isExclusiveBusy(entry)) return { status: "busy" };
					this.markReadySkipped(ctx, entry, match.kind);
					return { status: "miss" };
				}
			}
			const adoptMatched = async () => {
				const view = await this.view(entry, call, key, match, signal);
				if (!view.ok) {
					if (rebuild && view.cause.code === "input_budget_exhausted")
						ctx.exhausted.add(view.snapshotScoped ? entry : entry.route.fingerprint);
					if (actor && match.kind === "exact" && entry.route.reuse === "exclusive_branch")
						this.revokeEntry(entry);
					this.markReadySkipped(ctx, entry, match.kind);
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
							this.revokeEntry(entry);
							this.markReadySkipped(ctx, entry, match.kind);
							if (isPoisonedEffectCommit(effectCommitFailure(error, "poisoned"))) throw error;
							return undefined;
						}
					}
					lease!.adopt();
					entry.phase = "adopted";
					entry.version++;
					entry.wholeUsable = false;
					this.dropFromPool(entry);
					const effect = this.hooks.effect?.(key) ?? key.semantics?.effect;
					this.invalidateWorkspace({
						key,
						branch: execution.output,
						exclude: entry,
						abortExclusive: effect === "workspace_mutation",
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
							this.markReadySkipped(ctx, entry, match.kind);
							if (isPoisonedEffectCommit(effectCommitFailure(error, "poisoned"))) throw error;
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
			const adopted = actor
				? await withForegroundPriority(() => withRetainedFilesystemReadView(adoptMatched))
				: await adoptMatched();
			if (!adopted) return { status: "miss" };
			const { output, view } = adopted;
			if (actor) await this.hooks.observed?.(call, key, execution.output).catch(() => {});
			return {
				status: "hit",
				result: {
					output,
					served: true,
					reuseKind: view.execution ? ("inputs" as const) : match.kind,
					producerRunID: entry.id,
					toolExecution: view.execution ?? execution.toolExecution,
					reusedInterval: !view.execution || !!view.reused,
					effectFree: entry.route.reuse === "shared_result" || execution.output.effectFree === true,
				},
			};
		} finally {
			this.releaseView(resultView?.resource);
			lease?.release();
			entry.pins--;
			this.reconcile(entry);
			this.trim();
		}
	}
	private async consumeReady(
		candidates: readonly CandidateHit<Output>[],
		call: ExecutionCall,
		key: ActionKey,
		signal: AbortSignal,
		actor: boolean,
		handle: Handle<Output> | undefined,
		ctx: QueryContext<Output>,
	): Promise<
		| { readonly status: "hit"; readonly result: ExecuteResult<Output> }
		| { readonly status: "miss"; readonly busyExclusive?: Entry<Output> }
	> {
		let busyExclusive: Entry<Output> | undefined;
		for (const { entry, match } of candidates) {
			if (signal.aborted) break;
			if (this.isReadySkipped(ctx, entry, match.kind)) continue;
			if (actor && this.isExclusiveBusy(entry)) {
				busyExclusive ??= entry;
				continue;
			}
			const adopted = await this.adoptReadyEntry(entry, match, call, key, signal, actor, handle, ctx, false);
			if (adopted.status === "hit") return adopted;
			if (adopted.status === "busy") busyExclusive ??= entry;
		}
		return { status: "miss", busyExclusive };
	}
	private rejectUnadoptableRunning(
		entry: Entry<Output>,
		match: ActionKeyMatch,
		call: ExecutionCall,
		ctx: QueryContext<Output>,
	) {
		if (this.pool.has(entry)) this.dropFromPool(entry);
		if (!this.hasParentUsers(entry)) {
			entry.wholeUsable = false;
			entry.terminateReason ??= "process_taints_unaccepted";
			this.reconcile(entry);
		}
		ctx.skippedRunning.add(entry);
		this.hooks.rejection?.(call, {
			candidateID: entry.id,
			match,
			cause: cause("freshness", "process_taints_unaccepted"),
		});
	}
	private checkRunningEligibility(
		entry: Entry<Output>,
		match: ActionKeyMatch,
		call: ExecutionCall,
		effect: ActionEffect | undefined,
		ctx: QueryContext<Output>,
		unadoptableAbort?: AbortController,
	): boolean {
		if (entry.route.reuse === "exclusive_branch") {
			if (entry.route.adoptable?.() === false) {
				this.rejectUnadoptableRunning(entry, match, call, ctx);
				return false;
			}
			if (
				!entry.wholeUsable ||
				entry.unadoptable ||
				unadoptableAbort?.signal.aborted ||
				(effect !== "workspace_mutation" && match.kind !== "exact")
			) {
				ctx.skippedRunning.add(entry);
				if (entry.unadoptable) {
					this.hooks.rejection?.(call, {
						candidateID: entry.id,
						match,
						cause: cause("freshness", "process_provenance_indeterminate", entry.unadoptable),
					});
				}
				return false;
			}
		} else if (!entry.wholeUsable) {
			ctx.skippedRunning.add(entry);
			return false;
		}
		return true;
	}
	/** Wait for one eligible in-flight entry without holding an exclusive lease, adopting it while pinned if it succeeds. */
	private async waitForRunningCandidate(
		candidates: readonly CandidateHit<Output>[],
		call: ExecutionCall,
		key: ActionKey,
		signal: AbortSignal,
		ctx: QueryContext<Output>,
	): Promise<
		| { readonly status: "hit"; readonly result: ExecuteResult<Output> }
		| { readonly status: "waited" }
		| { readonly status: "miss"; readonly busyExclusive?: Entry<Output> }
	> {
		if (!this.limits().maxEntries) return { status: "miss" };
		const effect = this.hooks.effect?.(key) ?? key.semantics?.effect;
		let busyExclusive: Entry<Output> | undefined;
		for (const { entry, match } of candidates) {
			if (signal.aborted) return { status: "miss", busyExclusive };
			if (ctx.skippedRunning.has(entry)) continue;
			if (entry.work.execution.status !== "running" || entry.work.controller.signal.aborted) continue;
			if (!this.checkRunningEligibility(entry, match, call, effect, ctx)) continue;
			// Subscribe to live revocation before awaiting dynamic authorization so in-flight revocations are never missed.
			const unadoptableAbort =
				entry.route.reuse === "exclusive_branch" ? (entry.unadoptableAbort ??= new AbortController()) : undefined;
			entry.pins++;
			this.syncLiveWatch(entry);
			try {
				const authorization = await this.hooks.authorize(call, key, entry.route, signal, true);
				if (signal.aborted || !authorization.ok || !this.limits().maxEntries || entry.phase === "removed") {
					if (!authorization.ok) {
						ctx.skippedRunning.add(entry);
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: cause("authorization", authorization.reason),
						});
					}
					continue;
				}
				if (entry.phase === "adopted" && entry.route.reuse === "exclusive_branch") {
					ctx.skippedRunning.add(entry);
					continue;
				}
				const deliverSettled = async (): Promise<
					| { readonly status: "hit"; readonly result: ExecuteResult<Output> }
					| { readonly status: "busy" }
					| { readonly status: "waited" }
				> => {
					if (!entry.wholeUsable || (entry.phase === "adopted" && entry.route.reuse === "exclusive_branch"))
						return { status: "waited" };
					if (this.isExclusiveBusy(entry)) return { status: "busy" };
					const adopted = await this.adoptReadyEntry(entry, match, call, key, signal, true, undefined, ctx, true);
					if (adopted.status === "hit" || adopted.status === "busy") return adopted;
					return { status: "waited" };
				};
				// Re-check execution state and usability after awaiting authorization.
				const statusAfterAuth = this.executionStatus(entry);
				if (statusAfterAuth === "succeeded") {
					ctx.skippedRunning.add(entry);
					const delivered = await deliverSettled();
					if (delivered.status === "hit") return delivered;
					if (delivered.status === "busy") {
						busyExclusive ??= entry;
						continue;
					}
					return { status: "waited" };
				}
				if (statusAfterAuth !== "running" || entry.work.controller.signal.aborted) {
					ctx.skippedRunning.add(entry);
					continue;
				}
				if (!this.checkRunningEligibility(entry, match, call, effect, ctx, unadoptableAbort)) continue;
				const actorTimeoutMs =
					call.tool === "bash" && typeof call.input.timeout === "number" && Number.isFinite(call.input.timeout) && call.input.timeout > 0
						? call.input.timeout * 1000
						: undefined;
				let deadlineAbort: AbortController | undefined;
				let deadlineTimer: ReturnType<typeof setTimeout> | undefined;
				if (actorTimeoutMs !== undefined && entry.startedAt !== undefined) {
					const remainingMs = actorTimeoutMs - (performance.now() - entry.startedAt);
					if (remainingMs <= 0) {
						ctx.skippedRunning.add(entry);
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: cause("compatibility", "timeout_budget_exceeded"),
						});
						continue;
					}
					deadlineAbort = new AbortController();
					deadlineTimer = setTimeout(() => deadlineAbort?.abort(), remainingMs);
					deadlineTimer.unref?.();
				}
				const waitSignals = [
					signal,
					...(unadoptableAbort ? [unadoptableAbort.signal] : []),
					...(deadlineAbort ? [deadlineAbort.signal] : []),
				];
				const waitSignal = waitSignals.length > 1 ? AbortSignal.any(waitSignals) : signal;
				const waitCandidate = () =>
					waitForCompletion(
						entry.join ? entry.join(entry.work.completion, waitSignal, true) : entry.work.completion,
						waitSignal,
					);
				ctx.skippedRunning.add(entry);
				let waiting: Awaited<ReturnType<typeof waitCandidate>>;
				try {
					waiting = !entry.join ? await withForegroundPriority(waitCandidate) : await waitCandidate();
				} finally {
					if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
				}
				if (!signal.aborted && deadlineAbort?.signal.aborted) {
					this.hooks.rejection?.(call, {
						candidateID: entry.id,
						match,
						cause: cause("compatibility", "timeout_budget_exceeded"),
					});
					return { status: "waited" };
				}
				if (!signal.aborted && unadoptableAbort?.signal.aborted) {
					if (entry.unadoptable) {
						this.hooks.rejection?.(call, {
							candidateID: entry.id,
							match,
							cause: cause("freshness", "process_provenance_indeterminate", entry.unadoptable),
						});
					}
					return { status: "waited" };
				}
				if (waiting.status !== "completed" || waiting.value.status !== "succeeded") {
					return { status: "waited" };
				}
				// Adopt via the same delivery path while still holding entry.pins so valid oversize entries are delivered.
				const delivered = await deliverSettled();
				if (delivered.status === "hit") return delivered;
				if (delivered.status === "busy") {
					busyExclusive ??= entry;
					continue;
				}
				return { status: "waited" };
			} finally {
				entry.pins--;
				this.reconcile(entry);
				this.trim();
			}
		}
		return { status: "miss", busyExclusive };
	}

	speculate(
		call: ExecutionCall,
		options: { after?: string; signal?: AbortSignal; admitSignal?: AbortSignal } = {},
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
			startedAt: performance.now(),
			released: false,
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
		let admissionRecord:
			| {
					readonly promise: Promise<void>;
					readonly abortOnActor: () => void;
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
						while (
							base &&
							(base.route.reuse === "shared_result" ||
								base.phase === "adopted" ||
								candidateBranch(base)?.effectFree === true)
						)
							base = base.parent;
						if (base) {
							pinned = base;
							pinned.pins++;
							pinned.childPins++;
							this.pool.recordHit(base);
						}
					}
					// Wait for any concurrent admission/capture and check completed cache hits using one query context.
					const specEffect = this.hooks.effect?.(key) ?? key.semantics?.effect;
					const includeInputs = !base && specEffect === "observation";
					const ctx = this.createQueryContext();
					while (true) {
						if (!base) {
							const opening = this.capturing.get(key.key);
							if (opening) {
								await waitForCompletion(opening, signal);
								signal.throwIfAborted();
								continue;
							}
							const inAdmission = this.admitting.get(key.key);
							if (inAdmission?.size) {
								const admitWait = options.admitSignal ? AbortSignal.any([signal, options.admitSignal]) : signal;
								await waitForCompletion(Promise.all([...inAdmission].map((item) => item.promise)), admitWait);
								signal.throwIfAborted();
								if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
								continue;
							}
						}
						const direct = this.scanCandidates(call, key, "direct", base, ctx, false);
						if (direct.ready.length) {
							const readyBefore = await this.consumeReady(direct.ready, call, key, signal, false, handle, ctx);
							if (readyBefore.status === "hit") return { status: "completed", ...readyBefore.result };
							signal.throwIfAborted();
							if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
							if (
								this.poolVersion !== direct.poolVersion ||
								(!base && (this.capturing.has(key.key) || this.admitting.get(key.key)?.size))
							)
								continue;
						}
						if (includeInputs) {
							const inputs = this.scanCandidates(call, key, "inputs", base, ctx, false);
							if (inputs.ready.length) {
								const inputBefore = await this.consumeReady(inputs.ready, call, key, signal, false, handle, ctx);
								if (inputBefore.status === "hit") return { status: "completed", ...inputBefore.result };
								signal.throwIfAborted();
								if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
								if (
									this.poolVersion !== inputs.poolVersion ||
									(!base && (this.capturing.has(key.key) || this.admitting.get(key.key)?.size))
								)
									continue;
							}
						}
						break;
					}
					if (!base) {
						waitingKey = key.key;
						admissionRecord = {
							promise: admission.promise,
							abortOnActor: () => {
								if (!handle.parentUsers) controller.abort();
							},
						};
						const waiting = this.admitting.get(key.key) ?? new Set();
						waiting.add(admissionRecord);
						this.admitting.set(key.key, waiting);
					}
					const branch = base && candidateBranch(base);
					const route = await this.hooks.route(call, key, signal, branch);
					signal.throwIfAborted();
					if (!route || (base && (!branch?.checkpoint || route.reuse === "shared_result")))
						return { status: "rejected", reason: "execution_route_missing" };
					if (!base && route.reuse === "exclusive_branch" && (this.actorExecuting.get(key.key) ?? 0) > 0)
						return { status: "rejected", reason: "actor_executing" };
					if (!base && !route.partialOutputs && route.reuse === "exclusive_branch" && this.unadoptableKeys.has(key.key))
						return { status: "rejected", reason: "process_provenance_indeterminate" };
					const permission = await this.hooks.authorize(call, key, route, signal, false);
					signal.throwIfAborted();
					if (!permission.ok) return { status: "rejected", reason: permission.reason };
					signal.throwIfAborted();
					// Single producer lookup/attach path with zero awaits between the final attach check and pool insert.
					let entry: Entry<Output> | undefined;
					let coalesced = false;
					while (true) {
						const direct = this.scanCandidates(call, key, "direct", base, ctx, false);
						if (direct.ready.length) {
							const readyHit = await this.consumeReady(direct.ready, call, key, signal, false, handle, ctx);
							if (readyHit.status === "hit") return { status: "completed", ...readyHit.result };
							signal.throwIfAborted();
							if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
							if (this.poolVersion !== direct.poolVersion) continue;
						}
						if (includeInputs) {
							const inputs = this.scanCandidates(call, key, "inputs", base, ctx, false);
							if (inputs.ready.length) {
								const inputHit = await this.consumeReady(inputs.ready, call, key, signal, false, handle, ctx);
								if (inputHit.status === "hit") return { status: "completed", ...inputHit.result };
								signal.throwIfAborted();
								if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
								if (this.poolVersion !== inputs.poolVersion) continue;
							}
						}
						entry = direct.running.find(({ entry: candidate }) => candidate.route.fingerprint === route.fingerprint)?.entry;
						if (entry) {
							coalesced = true;
							break;
						}
						if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
						if (!this.atCapacity()) break;
						// Under physical concurrency pressure, wait for an already-aborting slot first; else evict one unreferenced detached fill.
						let victim: Entry<Output> | undefined;
						let abortingVictim: Entry<Output> | undefined;
						for (const other of this.running) {
							if (other.work.controller.signal.aborted) {
								abortingVictim ??= other;
								continue;
							}
							if (this.hasLiveConsumer(other)) continue;
							if (!other.wholeUsable || other.unadoptable) {
								victim = other;
								break;
							}
							victim ??= other;
						}
						const waitTarget = abortingVictim ?? victim;
						if (!waitTarget) return { status: "rejected", reason: "concurrency_limit" };
						if (!abortingVictim && victim) {
							victim.wholeUsable = false;
							victim.terminateReason ??= "concurrency_evicted";
							this.reconcile(victim);
						}
						let wakeSlot!: () => void;
						const slotOpened = new Promise<void>((resolve) => {
							wakeSlot = resolve;
						});
						this.slotWaiters.add(wakeSlot);
						try {
							if (this.atCapacity())
								await waitForCompletion(Promise.race([waitTarget.work.completion, slotOpened]), signal);
						} finally {
							this.slotWaiters.delete(wakeSlot);
						}
						signal.throwIfAborted();
						if (options.admitSignal?.aborted) return { status: "cancelled", reason: "released" };
						if (!base && route.reuse === "exclusive_branch" && (this.actorExecuting.get(key.key) ?? 0) > 0)
							return { status: "rejected", reason: "actor_executing" };
					}
					if (!entry) {
						entry = this.makeEntry(call, key, route, id);
						entry.parent = base;
						this.pool.insert(entry, this.effectiveParent(entry)?.id);
						this.poolVersion++;
						this.running.add(entry);
						this.attach(handle, entry);
						admitted();
						this.lifetime.track(this.run(entry, branch));
					} else {
						this.attach(handle, entry);
						admitted();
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
					if (pinned) {
						pinned.childPins--;
						pinned.pins--;
						this.reconcile(pinned);
					}
					handle.settled = true;
					if (!handle.entry || handle.released) this.release(id);
					if (parent && --parent.parentUsers === 0 && parent.released) this.release(parent.id);
				}
			})(),
		);
		return { runID: id, completion: handle.completion };
	}
	execute(
		call: ExecutionCall,
		options: { signal?: AbortSignal; writtenPaths?: () => readonly string[] | undefined; mutated?: () => boolean } = {},
	): Promise<ExecuteResult<Output>> {
		return this.lifetime.admit(() =>
			withPriorityIO(async () => {
				const signal = options.signal
					? AbortSignal.any([options.signal, this.controller.signal])
					: this.controller.signal;
			signal.throwIfAborted();
			const key = await this.hooks.key(call, true);
			const ctx = this.createQueryContext();
			while (key && this.limits().maxEntries) {
				signal.throwIfAborted();
				const direct = this.scanCandidates(call, key, "direct", undefined, ctx, true);
				let busyExclusive: Entry<Output> | undefined;
				if (direct.ready.length) {
					const readyOutcome = await this.consumeReady(direct.ready, call, key, signal, true, undefined, ctx);
					if (readyOutcome.status === "hit") return readyOutcome.result;
					busyExclusive = readyOutcome.busyExclusive;
					if (this.poolVersion !== direct.poolVersion) continue;
				}
				const inputs = this.scanCandidates(call, key, "inputs", undefined, ctx, true);
				if (inputs.ready.length) {
					const inputOutcome = await this.consumeReady(inputs.ready, call, key, signal, true, undefined, ctx);
					if (inputOutcome.status === "hit") return inputOutcome.result;
					busyExclusive ??= inputOutcome.busyExclusive;
					if (this.poolVersion !== inputs.poolVersion) continue;
				}
				if (direct.running.length) {
					const runOutcome = await this.waitForRunningCandidate(direct.running, call, key, signal, ctx);
					if (runOutcome.status === "hit") return runOutcome.result;
					if (runOutcome.status === "waited") continue;
					busyExclusive ??= runOutcome.busyExclusive;
				}
				if (busyExclusive && this.isExclusiveBusy(busyExclusive)) {
					await this.waitForExclusiveRelease(busyExclusive, signal);
					continue;
				}
				for (const item of [...(this.admitting.get(key.key) ?? [])]) item.abortOnActor();
				const opening = this.capturing.get(key.key);
				if (opening) {
					await waitForCompletion(opening, signal);
					continue;
				}
				if (this.poolVersion !== direct.poolVersion) continue;
				break;
			}
			const knownUnadoptable =
				key && !ctx.skippedReady.size && !ctx.skippedRunning.size ? this.unadoptableKeys.get(key.key) : undefined;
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
			const ready = Promise.withResolvers<void>();
			if (key) this.capturing.set(key.key, ready.promise);
			let capture: AuthoritativeResultCapture<Output> | undefined;
			let pending: Entry<Output> | undefined;
			try {
				try {
					if (this.limits().maxEntries) {
						const candidate = await this.hooks.capture(call, key, signal).catch(() => undefined);
						if (candidate && ctx.exhausted.has(candidate.route.fingerprint)) {
							await Promise.resolve(candidate.dispose()).catch(() => {});
						} else {
							capture = candidate;
						}
					}
					if (key && capture && !capture.inputsOnly && capture.route.reuse === "shared_result") {
						pending = this.makeEntry(call, key, capture.route, id);
						pending.work.start(started);
						this.pool.insert(pending);
						this.poolVersion++;
					}
				} finally {
					ready.resolve();
					if (key && this.capturing.get(key.key) === ready.promise) this.capturing.delete(key.key);
				}
				const inputs = this.borrow();
				if (capture?.inputSource) this.captures.add(capture.inputSource);
				const dependencies: TimelineDependency[] = [];
				try {
					const { output, computation } = await TimelineInterval.measure(
						() =>
							withForegroundPriority(() =>
								this.hooks.native(call, key, signal, { inputs: inputs.lookup }, dependencies),
							),
						() => [...dependencies, ...(capture?.computationDependencies ?? [])],
						{ id, source: "actor_result" },
					);
					if (key) {
						this.invalidateWorkspace({
							key,
							writtenPaths: options.writtenPaths?.(),
							abortExclusive: nativeEffect === "workspace_mutation" || options.mutated?.() === true,
						});
					}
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
					if (pending) {
						pending.work.fail(cause("execution", "actor_result_unavailable"), performance.now() - started);
						this.remove(pending);
					}
					if (capture?.inputSource) this.captures.delete(capture.inputSource);
					await this.lifetime.release(capture);
					inputs.release();
				}
			} finally {
				if (key) {
					const remaining = (this.actorExecuting.get(key.key) ?? 1) - 1;
					if (remaining > 0) this.actorExecuting.set(key.key, remaining);
					else this.actorExecuting.delete(key.key);
					if (this.actorExecuting.size === 0) this.syncAllLiveWatches();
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
		this.reconcile(entry);
	}
	hasRunningExclusive(): boolean {
		for (const entry of this.running)
			if (!entry.work.controller.signal.aborted && !this.effectiveParent(entry) && entry.route.reuse === "exclusive_branch")
				return true;
		return false;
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
			borrowedBytes: this.borrowedBytes,
			exclusiveCandidates: exclusive.length,
			sharedCandidates: entries.length - exclusive.length,
		};
	}
	async flush() {
		await this.lifetime.drain();
	}
	close() {
		this.controller.abort();
		for (const wake of [...this.slotWaiters]) wake();
		this.slotWaiters.clear();
		this.unadoptableKeys.clear();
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

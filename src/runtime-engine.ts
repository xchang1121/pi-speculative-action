import path from "node:path";
import {
	actionExecutionLimitMs,
	actionKeyMatch,
	type ActionEffect,
	type ActionKey,
	type ActionKeyMatch,
} from "./action-semantics.ts";
import { speculativeConfig } from "./config-schema.ts";
import type {
	ExecutionResourceContext,
	ExecutionScope,
	SpeculativeExecutionRoute,
	WorldBranch,
	WorldCompatibilityEvidence,
} from "./execution-world.ts";
import {
	ComputationLease,
	effectCommitFailure,
	ExecutionRetired,
	isPoisonedEffectCommit,
	validateWorldBranch,
} from "./execution-world.ts";
import { withPriorityIO } from "./resource-version.ts";
import type {
	ExecutionCall,
	ExecutionSession,
	ExecuteResult,
	RunCompletion,
	SpeculativeRun,
} from "./execution-session.ts";
import {
	BoundedRecencyMap,
	cloneSharedData,
	createPromotableTask,
	type PromotableTask,
	errorDetail,
	estimateStructuredBytes,
	hasErrorCode,
	filesystemPathIndex,
	filesystemPathKey,
	isForegroundPriority,
	nonNegativeFinite as finiteValue,
	positiveCount,
	runDetachedBackground,
	waitForForegroundDrain,
	withForegroundPriority,
	withPromotablePriority,
} from "./primitives.ts";
import { RuntimeLifecycleLane, SharedAbortScope, waitForCompletion } from "./runtime-lifecycle.ts";
import {
	type CandidateExecutionSettlement,
	cause,
	type AuthoritativeResultCapture,
	type CandidatePreflight,
	type CandidateRejection,
	type ResolutionCause,
	type SpeculativeActionSettings,
	type SpeculativeCacheSnapshot,
} from "./settlement.ts";
import { TimelineInterval, type TimelineDependency } from "./task-timing.ts";
interface ResultCacheLimits {
	readonly maxEntries: number;
	readonly maxBytes: number;
}
const inputPartition = (resource: string, descendants = false) =>
	`inputs:${descendants ? "tree" : "path"}:` + filesystemPathKey(resource);
/** An opening ends at publication of the in-flight entry, never at result delivery. */
interface Opening {
	readonly ready: Promise<void>;
	readonly submission?: { readonly capacity: AbortController; readonly canDeliver: boolean };
}
/** Exact calls, reusable inputs and already reconstructed results share one session-local index. */
const resolveActionResources = <Output>(targetKey: ActionKey | undefined, targetBranch?: WorldBranch<Output>) =>
	targetKey
		? (targetBranch?.resources ?? targetKey.resources).flatMap((value) =>
				targetKey.resourceRoot !== undefined || path.isAbsolute(value) ? [path.resolve(targetKey.resourceRoot ?? "", value)] : [],
			)
		: [];
class CandidateStore<Output> {
	readonly cached = new Set<Entry<Output>>();
	private readonly partitions = new Map<string, Set<Entry<Output>>>();
	private readonly openings = new Map<string, Set<Opening>>();
	private recency = 0;
	// An evicted entry is still charged until its last borrower releases the branch.
	private residentBytes = 0;
	open(key: string, submission?: Opening["submission"]) {
		let records = this.openings.get(key);
		if (!records) this.openings.set(key, records = new Set());
		const { promise: ready, resolve } = Promise.withResolvers<void>();
		const opening = { ready, submission };
		records.add(opening);
		return () => {
			if (!records.delete(opening)) return;
			if (!records.size) this.openings.delete(key);
			resolve();
		};
	}
	pending(key: string, waitFor?: "submission" | "result") {
		const pending: Promise<void>[] = [];
		for (const opening of this.openings.get(key) ?? []) {
			// A foreground delivery may release a capacity wait, never another producer's execution.
			if (waitFor) opening.submission?.capacity.abort();
			if (waitFor === "submission" && !opening.submission) continue;
			if (waitFor === "result" && opening.submission?.canDeliver === false) continue;
			pending.push(opening.ready);
		}
		return pending;
	}
	private index(entry: Entry<Output>, name: string) {
		if (entry.memberships.has(name)) return;
		let members = this.partitions.get(name);
		if (!members) this.partitions.set(name, (members = new Set()));
		members.add(entry);
		entry.memberships.add(name);
	}
	private unindex(entry: Entry<Output>, name: string) {
		if (!entry.memberships.delete(name)) return;
		const members = this.partitions.get(name)!;
		members.delete(entry);
		if (!members.size) this.partitions.delete(name);
	}
	insert(entry: Entry<Output>) {
		entry.recency = ++this.recency;
		if (entry.key) this.index(entry, `exact:${entry.key.key}`);
	}
	delete(entry: Entry<Output>) {
		this.cached.delete(entry);
		for (const name of entry.memberships) this.unindex(entry, name);
	}
	settle(entry: Entry<Output>, branch: WorldBranch<Output>, bytes: number) {
		this.insert(entry);
		this.cached.add(entry);
		this.charge(entry, bytes);
		if (entry.route.reuse === "shared_result" && (branch.inputSource || branch.reconstruct)) {
			entry.inputs = true;
			if (!branch.inputResources) this.index(entry, "inputs:unindexed");
			for (const input of branch.inputResources ?? [])
				this.index(entry, inputPartition(input.path, input.descendants));
		}
	}
	charge(entry: Entry<Output>, delta: number) {
		entry.estimatedBytes += delta;
		this.residentBytes += delta;
	}
	indexView(entry: Entry<Output>, key: string, retained: boolean) {
		if (retained) this.index(entry, `view:${key}`);
		else this.unindex(entry, `view:${key}`);
	}
	invalidateInputs(entry: Entry<Output>, paths: readonly string[]) {
		for (const path of paths) {
			this.unindex(entry, inputPartition(path));
			this.unindex(entry, inputPartition(path, true));
		}
	}
	private inputRecords(resources?: readonly string[]) {
		const distances = new Map<Entry<Output>, number>();
		const range = speculativeConfig().runtime.inputDistanceRange;
		if (!resources?.length) {
			for (const row of this.cached) if (row.inputs) distances.set(row, range);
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
			.map(([entry]) => entry);
	}
	lookup(action: ActionKey, includeInputs = true) {
		const inputs = includeInputs ? this.inputRecords(resolveActionResources(action)) : undefined;
		const views = this.partitions.get(`view:${action.key}`);
		const candidates = new Set([
			...(this.partitions.get(`exact:${action.key}`) ?? []),
			...(views ?? []),
			...(inputs?.keys() ?? []),
		]);
		const result: { entry: Entry<Output>; match: ActionKeyMatch; rebuild: boolean }[] = [];
		for (const entry of candidates) {
			if (entry.outcome?.status !== "succeeded" && entry.controller.signal.aborted) continue;
			const exact = entry.key && actionKeyMatch(entry.key, action);
			const ready = views?.has(entry);
			if (exact && !candidateBranch(entry)?.inputsOnly) result.push({ entry, match: exact, rebuild: false });
			else if (ready || (inputs && (exact || inputs.has(entry))))
				result.push({ entry, match: { kind: "inputs", distance: ready || exact ? 0 : inputs!.get(entry)! }, rebuild: !ready });
		}
		return result.sort(
			(a, b) =>
				Number(!a.entry.outcome) - Number(!b.entry.outcome) ||
				Number(a.rebuild) - Number(b.rebuild) ||
				Number(b.match.kind === "exact") - Number(a.match.kind === "exact") ||
				a.match.distance - b.match.distance ||
				b.entry.workspaceGeneration - a.entry.workspaceGeneration ||
				b.entry.recency - a.entry.recency,
		);
	}
	recordHit(entry: Entry<Output>) {
		if (!this.cached.delete(entry)) return;
		entry.recency = ++this.recency;
		this.cached.add(entry);
	}
	trim(limits: ResultCacheLimits, evict: (entry: Entry<Output>) => void) {
		if (this.cached.size <= limits.maxEntries && this.residentBytes <= limits.maxBytes) return;
		for (const entry of [...this.cached]) {
			if (this.cached.size <= limits.maxEntries && this.residentBytes <= limits.maxBytes) break;
			if (entry.lease.activeConsumers === 0 && this.cached.has(entry)) evict(entry);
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
type QueryFailure = { readonly ok: false; readonly cause: ResolutionCause; readonly snapshotScoped?: true };
type ResultView<Output> = ({ readonly ok: true } & QueryOutput<Output>) | QueryFailure;
interface QueryOutput<Output> {
	readonly output: Output;
	readonly execution?: TimelineInterval;
	readonly reused?: true;
	readonly compatibility?: WorldBranch<Output>["compatibility"];
	readonly validate?: WorldBranch<Output>["validate"];
	readonly capturedBytes?: number;
	readonly resource?: ViewResource;
}
interface RetainedResultView<Output> extends QueryOutput<Output> {
	readonly bytes: number;
	readonly execution: TimelineInterval;
}
interface PendingResultView<Output> {
	readonly scope: SharedAbortScope;
	readonly task: PromotableTask<ResultView<Output>>;
}

type Outcome<Output> = CandidateExecutionSettlement<WorldBranch<Output>>;
const rejectedOutput = new Error("output_rejected");
const noCapacity = new Error("concurrency_limit");
interface Entry<Output> {
	readonly id: string;
	readonly key?: ActionKey;
	readonly memberships: Set<string>;
	recency: number;
	inputs?: boolean;
	call: ExecutionCall;
	route: SpeculativeExecutionRoute;
	readonly controller: AbortController;
	readonly completion: PromiseWithResolvers<Outcome<Output>>;
	readonly lease: ComputationLease;
	outcome?: Outcome<Output>;
	readonly workspaceGeneration: number;
	transientFailure?: boolean;
	retired?: "adopted" | "removed";
	startedAt?: number;
	pendingOutputs?: boolean;
	forkRetirement?: "pending" | "retired";
	committing?: boolean;
	parent?: Entry<Output>;
	children?: Set<Entry<Output>>;
	readonly handles: Set<Handle<Output>>;
	disposed?: boolean;
	inputSource?: object;
	estimatedBytes: number;
	resultViews?: Map<string, RetainedResultView<Output> | PendingResultView<Output>>;
}
function phase<Output>(entry: Entry<Output>) {
	return entry.retired ?? (entry.outcome ? "settled" : "running");
}
function candidateBranch<Output>(entry: Entry<Output>) {
	return entry.outcome?.status === "succeeded" ? entry.outcome.output : undefined;
}
/** Every producer resolves the same immutable receipt. Pins protect it independently of eviction. */
function settle<Output>(entry: Entry<Output>, outcome: Outcome<Output>) {
	if (entry.outcome) return;
	entry.outcome = Object.freeze(outcome);
	entry.completion.resolve(entry.outcome);
}
function compatible(evidence: WorldCompatibilityEvidence, key: ActionKey) {
	return evidence.status === "compatible" && evidence.executionFingerprint === key.executionFingerprint;
}
async function reconstruct<Output>(
	branch: WorldBranch<Output>,
	request: Parameters<NonNullable<WorldBranch<Output>["reconstruct"]>>[0],
): Promise<ResultView<Output>> {
	let rebuilt: Awaited<ReturnType<NonNullable<typeof branch.reconstruct>>>;
	try {
		const { computation: execution } = await TimelineInterval.measure(async () => {
			rebuilt = await branch.reconstruct?.(request);
		});
		if ((branch.inputsOnly || rebuilt?.requiresQueryValidation) && !rebuilt?.validate)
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
	acceptOperationScope?(scope: ExecutionScope, salvage?: boolean): boolean;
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
	writes?(paths: readonly string[], alreadyNotified?: ReadonlySet<string>): void;
	observeNativeWorkspace?(
		call: ExecutionCall,
		key: ActionKey | undefined,
	): {
		finish(): {
			readonly mutated: boolean;
			readonly paths?: readonly string[];
			readonly alreadyNotified?: ReadonlySet<string>;
			readonly uncertain?: boolean;
		};
	} | undefined;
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
	released: boolean;
	detached?: boolean;
	settled?: boolean;
	requestKey?: string;
	entry?: Entry<Output>;
	completion: Promise<RunCompletion<Output>>;
	detach?: () => void;
}
/** Transparent computation cache serving authoritative and speculative callers with unified lifecycle ownership. */
export class LocalExecutionSession<Output> implements ExecutionSession<Output> {
	private readonly pool = new CandidateStore<Output>();
	private readonly lifetime = new RuntimeLifecycleLane();
	private readonly controller = new AbortController();
	private readonly handles = new Map<string, Handle<Output>>();
	private readonly capacityWaiters = new Map<Entry<Output>, () => void>();
	// A takeover transfers the existing slot. Draining the old producer cannot release the new owner.
	private readonly executing = new Map<ComputationLease, Entry<Output> | "delivery">();
	private readonly running = new Set<Entry<Output>>();
	private readonly adoptedHandles = new Set<string>();
	private readonly unadoptableKeys = new BoundedRecencyMap<string, { readonly id: string; readonly reason: string; readonly deniedRoute?: string }>(
		() => this.limits().maxEntries,
	);
	private sequence = 0;
	private workspaceGeneration = 0;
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
	private releaseExecution(lease: ComputationLease, owner: Entry<Output> | "delivery") {
		if (this.executing.get(lease) !== owner) return;
		this.executing.delete(lease);
		for (const wake of this.capacityWaiters.values()) wake();
	}
	private finishRunning(entry: Entry<Output>) {
		this.running.delete(entry);
		entry.inputSource = undefined;
		this.releaseExecution(entry.lease, entry);
	}
	private adoptedHandleIDs(...entries: readonly Entry<Output>[]) {
		return new Set(entries.flatMap((entry) => [entry.id, ...Array.from(entry.handles, (h) => h.id)]));
	}
	private failEntry(
		entry: Entry<Output>,
		started: number,
		failure: ResolutionCause,
		emitEvent: boolean,
		cancelled = entry.controller.signal.aborted,
	) {
		this.finishRunning(entry);
		const elapsed = finiteValue(performance.now() - started);
		settle(entry, { status: "failed", cause: Object.freeze(failure), executionMs: elapsed });
		if (emitEvent) this.hooks.event?.(entry.call, entry.id, entry.route, cancelled ? "cancelled" : "failed", elapsed, undefined, failure);
		this.remove(entry);
	}
	private capacityLimit() {
		return this.hooks.settings().maxConcurrentActions ?? speculativeConfig().runtime.maxConcurrentActions;
	}
	private hasForegroundDemand(scope: "delivery" | "launch" = "delivery") {
		for (const [lease, owner] of this.executing) {
			if (owner === "delivery" && (scope === "delivery" || lease.launchOwner === "authoritative")) return true;
		}
		for (const { controller, lease, route } of this.running) {
			if (controller.signal.aborted || !lease.isBoosted) continue;
			// Delivery alone holds no process. A launch claim stays with the entry across takeover.
			if (scope === "delivery" || (route.reuse === "exclusive_branch" && lease.launchOwner !== undefined && lease.processExitedAt === undefined)) return true;
		}
		return false;
	}
	/** Foreground work already owns its slot. A tentative request must fit before it can displace anything. */
	private reclaim({ detached, abort = true, foreground = false }: { readonly detached?: boolean; readonly abort?: boolean; readonly foreground?: boolean } = {}) {
		if (foreground) {
			const competing = this.hasForegroundDemand("launch");
			for (const entry of [...this.running]) {
				if (entry.controller.signal.aborted || entry.lease.processExitedAt !== undefined) continue;
				const staleBranch = entry.route.reuse === "exclusive_branch" && entry.workspaceGeneration !== this.workspaceGeneration;
				if (this.hasActiveLeases(entry, staleBranch)) continue;
				if (entry.pendingOutputs || entry.outcome?.status === "failed" || staleBranch || (entry.route.reuse === "exclusive_branch" && competing))
					this.reconcile(entry, { drop: "always", retire: true });
			}
		}
		let need = this.executing.size + this.capacityWaiters.size + (foreground ? 0 : 1) - this.capacityLimit();
		if (need <= 0 || detached) return need <= 0;
		const rejected: Entry<Output>[] = [], idle: Entry<Output>[] = [];
		for (const entry of this.executing.values()) {
			if (entry === "delivery") continue;
			if (entry.controller.signal.aborted) {
				if (--need === 0) return true;
			} else if (!this.hasActiveLeases(entry)) {
				(entry.outcome?.status === "failed" ? rejected : idle).push(entry);
			}
		}
		const fits = need <= rejected.length + idle.length;
		if (abort && (foreground || fits))
			for (const victim of [...rejected, ...idle].slice(0, need))
				this.reconcile(victim, { drop: "always", retire: true });
		return fits;
	}
	private async acquireExecution(entry: Entry<Output>, detached: boolean, capacity: AbortSignal, changed?: AbortSignal) {
		const { signal } = entry.controller;
		signal.throwIfAborted();
		if (this.executing.has(entry.lease) || entry.lease.processExitedAt !== undefined) return;
		while (!entry.lease.isBoosted && this.executing.size + (detached ? this.capacityWaiters.size : 0) >= this.capacityLimit()) {
			if (changed?.aborted) return;
			if (capacity.aborted || !this.reclaim({ detached })) throw noCapacity;
			const slot = Promise.withResolvers<void>();
			this.capacityWaiters.set(entry, slot.resolve);
			const stopBoost = entry.lease.onBoost((boosted) => { if (boosted) slot.resolve(); });
			try {
				await waitForCompletion(slot.promise, AbortSignal.any(changed ? [signal, capacity, changed] : [signal, capacity]));
			} finally {
				stopBoost();
				this.capacityWaiters.delete(entry);
			}
			signal.throwIfAborted();
		}
		if (!changed?.aborted && !entry.lease.speculativeSignal.aborted && entry.lease.processExitedAt === undefined) {
			if (!entry.lease.isBoosted && entry.route.reuse === "exclusive_branch" && !this.hasActiveLeases(entry) && this.hasForegroundDemand("launch")) {
				this.reconcile(entry, { drop: "always", retire: true });
				signal.throwIfAborted();
			}
			this.executing.set(entry.lease, entry);
			if (entry.lease.isBoosted) this.reclaim({ foreground: true });
		}
	}
	private nextID() {
		return "run-" + ++this.sequence;
	}
	private disposeBranch(entry: Entry<Output>) {
		if (entry.disposed) return Promise.resolve();
		entry.disposed = true;
		this.retireCheckpoint(entry);
		this.pool.charge(entry, -entry.estimatedBytes);
		return this.lifetime.release(candidateBranch(entry));
	}
	private isCacheRetained(entry: Entry<Output>): boolean {
		if (!this.limits().maxEntries || !entry.memberships.size) return false;
		if (entry.parent && !this.isCacheRetained(entry.parent)) return false;
		return this.running.has(entry) ? !entry.outcome : this.pool.cached.has(entry);
	}
	private canFork(entry: Entry<Output>) {
		return phase(entry) === "settled" && !entry.forkRetirement;
	}
	private retireCheckpoint(entry: Entry<Output>) {
		if (entry.forkRetirement === "retired") return;
		const branch = candidateBranch(entry);
		entry.forkRetirement = entry.lease.activeConsumers > 0 || !branch ? "pending" : "retired";
		if (entry.forkRetirement === "retired") branch?.retireCheckpoint?.();
	}
	private link(entry: Entry<Output>, parent?: Entry<Output>) {
		entry.parent?.children?.delete(entry);
		entry.parent = parent;
		if (parent) (parent.children ??= new Set()).add(entry);
	}
	private dropFromPool(entry: Entry<Output>) {
		for (const key of entry.resultViews?.keys() ?? []) this.setView(entry, key);
		this.pool.delete(entry);
		if (phase(entry) === "adopted") return;
		const queue = [...(entry.children ?? [])];
		for (const child of queue) {
			this.retireCheckpoint(child);
			const branch = candidateBranch(child);
			if (!branch) {
				this.pool.delete(child);
				if (this.running.has(child)) this.reconcile(child);
			} else if (branch.commitBase !== "live") {
				this.link(child, undefined);
				if (this.pool.cached.has(child)) {
					this.reconcile(child, { drop: "always" });
					continue;
				}
			} else if (child.parent === entry) this.link(child, undefined);
			queue.push(...(child.children ?? []));
		}
	}
	/** A commit makes the version live. Its successors inherit the remaining parent in one step. */
	private adopt(entry: Entry<Output>) {
		entry.retired = "adopted";
		this.dropFromPool(entry);
		for (const child of entry.children ?? []) this.link(child, entry.parent);
		entry.parent?.children?.delete(entry);
	}
	private rememberAdopted(entry: Entry<Output>) {
		this.adoptedHandles.add(entry.id);
		for (const handle of entry.handles) this.adoptedHandles.add(handle.id);
	}
	private remove(entry: Entry<Output>) {
		if (phase(entry) === "removed") return;
		entry.retired = "removed";
		this.dropFromPool(entry);
		this.link(entry, undefined);
		for (const handle of entry.handles) {
			handle.detach?.();
			this.handles.delete(handle.id);
		}
		entry.handles.clear();
		void this.disposeBranch(entry);
	}
	private hasActiveLeases(entry: Entry<Output>, consumersOnly = false) {
		if (entry.committing || entry.lease.activeConsumers > 0) return true;
		if (entry.outcome?.status === "failed") return false;
		for (const handle of entry.handles)
			if (handle.parentUsers || (!consumersOnly && !handle.detached)) return true;
		return false;
	}
	private unpin(entry: Entry<Output>, release: () => void, retire = false) {
		release();
		if (retire) this.reconcile(entry, { retire: true });
	}
	/** A root owns admission before lookup, then a lease on the selected version. */
	fulfill(id: string, key: ActionKey) {
		const handle = this.handles.get(id);
		const entry = handle?.entry;
		if (!handle || handle.released || entry?.outcome || entry?.committing || entry?.parent ||
			(entry ? entry.key?.key : handle.requestKey) !== key.key) return false;
		this.release(id);
		if (entry) this.reconcile(entry, { drop: "idle" });
		return true;
	}
	/** Single lifecycle transition deciding pool membership, retention, and retirement from leases and cache references. */
	private reconcile(entry: Entry<Output>, options: { readonly drop?: "always" | "idle"; readonly retire?: boolean } = {}) {
		if (options.drop === "always" || (options.drop === "idle" && (entry.outcome?.status === "failed" || !this.hasActiveLeases(entry))))
			this.dropFromPool(entry);
		if (this.hasActiveLeases(entry, options.retire)) return;
		const retained = this.isCacheRetained(entry);
		const shieldOutputs = entry.pendingOutputs && !this.hasForegroundDemand();
		if (!retained && !shieldOutputs && entry.memberships.size) this.dropFromPool(entry);
		if (this.running.has(entry)) {
			const sandboxContended = entry.lease.processExitedAt === undefined && entry.route.reuse === "exclusive_branch" && this.hasForegroundDemand("launch");
			if (sandboxContended) this.dropFromPool(entry);
			if (options.retire || sandboxContended || (!retained && !shieldOutputs && (entry.lease.processExitedAt === undefined || !entry.outcome)))
				entry.controller.abort(new ExecutionRetired());
		} else if (candidateBranch(entry) && phase(entry) === "settled" && !retained)
			this.remove(entry);
	}
	private trim() {
		this.pool.trim(this.limits(), (entry) => this.reconcile(entry, { drop: "always" }));
	}
	private releaseView(resource?: ViewResource) {
		if (resource && --resource.references === 0) void this.lifetime.release(resource);
	}
	private setView(entry: Entry<Output>, key: string, view?: RetainedResultView<Output>) {
		const slot = entry.resultViews?.get(key);
		const prior = slot && "bytes" in slot ? slot : undefined;
		if (view?.resource) view.resource.references++;
		if (view) (entry.resultViews ??= new Map()).set(key, view);
		else entry.resultViews?.delete(key);
		const delta = (view?.bytes ?? 0) - (prior?.bytes ?? 0);
		this.pool.charge(entry, delta);
		this.pool.indexView(entry, key, !!view);
		this.releaseView(prior?.resource);
	}
	private retainView(entry: Entry<Output>, key: ActionKey, view: QueryOutput<Output>) {
		if (!view.execution) return;
		const limits = this.limits();
		if (!limits.maxEntries) return;
		const output = cloneSharedData(view.output);
		const bytes = estimateStructuredBytes(output) + Buffer.byteLength(key.key) + finiteValue(view.capturedBytes);
		const retained: string[] = [];
		let baseBytes = entry.estimatedBytes;
		for (const [name, item] of entry.resultViews ?? []) {
			if (!("bytes" in item)) continue;
			baseBytes -= item.bytes;
			if (name !== key.key) retained.push(name);
		}
		if (baseBytes + bytes > limits.maxBytes) return;
		this.setView(entry, key.key);
		for (const [i, name] of retained.entries()) {
			if (retained.length - i < limits.maxEntries && entry.estimatedBytes + bytes <= limits.maxBytes) break;
			this.setView(entry, name);
		}
		this.setView(entry, key.key, { ...view, execution: view.execution, output, bytes });
	}
	private borrow(exclude?: Entry<Output>) {
		const leases = new Map<Entry<Output>, () => void>();
		const session = this;
		let released = false;
		return {
			lookup: function* (path?: string): Iterable<object> {
				if (released || !session.limits().maxEntries) return;
				for (const entry of [...session.pool.lookupInputs(path ? [path] : undefined), ...session.running]) {
					if (
						entry === exclude ||
						entry.parent ||
						(entry.route.reuse !== "shared_result" && !entry.inputSource) ||
						entry.outcome?.status === "failed" ||
						entry.controller.signal.aborted
					)
						continue;
					const source = candidateBranch(entry)?.inputSource ?? entry.inputSource;
					if (!source) continue;
					if (!leases.has(entry)) leases.set(entry, entry.lease.retain());
					yield source;
				}
			},
			release: () => {
				released = true;
				for (const [entry, release] of leases) session.unpin(entry, release);
				leases.clear();
				this.trim();
			},
		};
	}
	/** A single owner lends its input leases to the query until it finishes, including cancellation drain. */
	private rebuild(entry: Entry<Output>, call: ExecutionCall, key: ActionKey) {
		const scope = new SharedAbortScope();
		const inputs = this.borrow(entry);
		const releasePin = entry.lease.retain();
		const task = createPromotableTask(() => reconstruct(candidateBranch(entry)!, {
			action: key, args: call.input, callID: call.id ?? key.hash, signal: scope.signal, inputs: inputs.lookup,
		}));
		const slot = { scope, task };
		(entry.resultViews ??= new Map()).set(key.key, slot);
		scope.signal.addEventListener("abort", () => {
			if (entry.resultViews?.get(key.key) === slot) entry.resultViews.delete(key.key);
			void this.lifetime.track(task.promise.then((view) => {
				if (view.ok) this.releaseView(view.resource);
			}).finally(() => {
				inputs.release();
				this.unpin(entry, releasePin);
				this.trim();
			}));
		}, { once: true });
		return slot;
	}
	private async view(
		entry: Entry<Output>, call: ExecutionCall, key: ActionKey, match: ActionKeyMatch, signal: AbortSignal, allowRebuild: boolean,
	): Promise<QueryFailure | { ok: true; view: QueryOutput<Output>; release?: () => void; retain: () => void }> {
		const branch = candidateBranch(entry)!;
		let requireProof = false;
		while (!signal.aborted) {
			let slot = entry.resultViews?.get(key.key);
			const cached = slot && "bytes" in slot ? slot : undefined;
			let release: (() => void) | undefined;
			try {
				let result: ResultView<Output>;
				if (cached) {
					result = { ok: true, ...cached, output: cloneSharedData(cached.output), reused: true };
					if (cached.resource) cached.resource.references++;
					release = () => this.releaseView(cached.resource);
				} else if (!branch.inputsOnly && match.kind === "exact" && !requireProof) {
					result = { ok: true, output: branch.output };
				} else {
					if (!allowRebuild) return { ok: false, cause: cause("reconstruction", "view_not_covered") };
					const pending = slot && "task" in slot ? slot : undefined;
					const work = pending ?? this.rebuild(entry, call, key);
					slot = work;
					release = work.scope.acquire();
					const view = await work.task.join(signal);
					if (!view.ok) return view;
					signal.throwIfAborted();
					result = pending ? { ...view, output: cloneSharedData(view.output), reused: true } : view;
				}
				if (requireProof && !result.validate) return { ok: false, cause: cause("reconstruction", "query_proof_missing") };
				const evidence = match.kind === "inputs" && branch.reconstructionScope === "current_action"
					? (result.compatibility ?? branch.compatibility) : branch.compatibility;
				if (!compatible(evidence, key))
					return { ok: false, cause: cause("compatibility", "execution_fingerprint_changed") };
				const proof = await validateWorldBranch(result.validate ? { validate: result.validate } : branch, entry.route.reuse);
				if (proof.status === "valid") {
					const lease = { ok: true as const, view: result, release, retain: () => {
						if (slot && !cached && entry.resultViews?.get(key.key) === slot)
							this.retainView(entry, key, result);
					} };
					release = undefined;
					return lease;
				}
				if (proof.status !== "stale") return { ok: false, cause: proof.cause };
				if (slot && entry.resultViews?.get(key.key) === slot) this.setView(entry, key.key);
				if (!allowRebuild) return { ok: false, cause: proof.cause };
				if (cached) continue;
				if (!requireProof && branch.reconstructionScope === "current_action" &&
					(this.hooks.effect?.(key) ?? key.semantics?.effect) === "observation") requireProof = true;
				else return { ok: false, cause: proof.cause };
			} finally {
				release?.();
			}
		}
		return { ok: false, cause: cause("control", "aborted") };
	}
	private attach(handle: Handle<Output>, entry: Entry<Output>) {
		handle.entry = entry;
		entry.handles.add(handle);
	}
	private makeEntry(call: ExecutionCall, key: ActionKey | undefined, route: SpeculativeExecutionRoute, id = this.nextID()): Entry<Output> {
		const lease = new ComputationLease(this.hooks.acceptOperationScope);
		const entry: Entry<Output> = {
			call, id, key, route, controller: new AbortController(), completion: Promise.withResolvers<Outcome<Output>>(),
			workspaceGeneration: this.workspaceGeneration, lease, handles: new Set(), memberships: new Set(), recency: 0, estimatedBytes: 0,
		};
		lease.onIdle(() => {
			if (entry.forkRetirement) this.retireCheckpoint(entry);
			if (phase(entry) === "adopted") { void this.disposeBranch(entry); return; }
			this.reconcile(entry);
		});
		lease.onProcessTiming((ev) => {
			if (ev === "exited") this.releaseExecution(entry.lease, entry);
			else if (lease.isBoosted) this.reclaim({ foreground: true });
		});
		return entry;
	}
	private retain(entry: Entry<Output>, branch: WorldBranch<Output>, execution: TimelineInterval) {
		const limits = this.limits();
		const bytes = estimateStructuredBytes(branch.output) + inputIndexBytes(branch) + branch.capturedBytes;
		settle(entry, {
			status: "succeeded",
			output: branch,
			toolExecution: TimelineInterval.from(execution),
			executionMs: finiteValue(execution.completedAt - execution.startedAt),
		});
		const orphaned = Boolean(entry.parent && !this.pool.cached.has(entry.parent));
		if (entry.forkRetirement || (orphaned && branch.commitBase === "live")) {
			if (branch.commitBase !== "live" || orphaned) this.link(entry, undefined);
			this.retireCheckpoint(entry);
		}
		if (
			limits.maxEntries <= 0 ||
			bytes > limits.maxBytes ||
			(entry.route.reuse === "exclusive_branch" && entry.route.adoptable?.() === false) ||
			(entry.forkRetirement && branch.commitBase !== "live")
		) {
			this.reconcile(entry, { drop: "always" });
			return;
		}
		this.pool.settle(entry, branch, finiteValue(bytes));
		this.trim();
	}
	private async retainBranchInputs(
		entry: Entry<Output>,
		pending: Promise<WorldBranch<Output> | undefined> | undefined,
		timing: TimelineInterval,
		gen?: number,
	) {
		const inputs = await pending?.catch(() => undefined);
		if (!inputs) return;
		if (gen !== undefined && this.workspaceGeneration !== gen) {
			await this.lifetime.release(inputs);
			return;
		}
		const owner = this.makeEntry(entry.call, undefined, {
			...entry.route,
			backend: inputs.backend,
			isolation: "resource_snapshot",
			reuse: "shared_result",
		});
		this.retain(owner, inputs, timing);
	}
	private keepInputs(entry: Entry<Output>, branch: WorldBranch<Output>, timing: TimelineInterval) {
		const limits = this.limits();
		if (!limits.maxEntries || !limits.maxBytes) return Promise.resolve();
		return this.retainBranchInputs(entry, branch.takeReadInputs?.(limits.maxBytes), timing);
	}
	private detachCommittedInputs(entry: Entry<Output>, branch: WorldBranch<Output>, timing: TimelineInterval) {
		const limits = this.limits();
		const pending = limits.maxEntries && limits.maxBytes ? branch.takeCommittedInputs?.(limits.maxBytes) : undefined;
		if (!pending) return;
		const gen = this.workspaceGeneration;
		const releasePin = entry.lease.retain();
		void this.lifetime.track(
			runDetachedBackground(() =>
				this.retainBranchInputs(entry, pending, timing, gen).finally(() => {
					this.unpin(entry, releasePin);
					this.trim();
				}),
			),
		);
	}
	private rememberRejection(key: string, id: string, reason: string, deniedRoute?: string) {
		if (this.limits().maxEntries > 0) this.unadoptableKeys.set(key, { id, reason, deniedRoute });
	}
	invalidateWorkspace(
		options: {
			key?: ActionKey;
			branch?: WorldBranch<Output>;
			writtenPaths?: readonly string[];
			alreadyNotified?: ReadonlySet<string>;
			abortAll?: boolean;
			protectedEntries?: ReadonlySet<Entry<Output>>;
		} = {},
	): void {
		const { key, branch, writtenPaths, alreadyNotified, abortAll, protectedEntries } = options;
		if (key && ((this.hooks.effect?.(key) ?? key.semantics?.effect) === "observation" || branch?.effectFree)) return;
		this.unadoptableKeys.clear();
		if (key || writtenPaths?.length || abortAll) {
			this.workspaceGeneration++;
			this.adoptedHandles.clear();
			const paths = writtenPaths ?? resolveActionResources(key, branch);
			if (paths.length) {
				this.hooks.writes?.(paths, alreadyNotified);
				const written = filesystemPathIndex(paths);
				for (const entry of [...this.pool.cached]) {
					if (protectedEntries?.has(entry)) continue;
					const cached = candidateBranch(entry);
					if (entry.route.reuse === "exclusive_branch") {
						if (resolveActionResources(entry.key, cached).some((target) => written.overlaps(target)))
							this.reconcile(entry, { drop: "always" });
						continue;
					}
					const revoked = cached?.invalidateInputs?.(paths);
					if (revoked?.length) this.pool.invalidateInputs(entry, revoked);
				}
			}
			for (const entry of [...this.running]) {
				if (
					protectedEntries?.has(entry) ||
					entry.controller.signal.aborted ||
					entry.lease.processExitedAt !== undefined ||
					entry.route.reuse !== "exclusive_branch" ||
					entry.workspaceGeneration === this.workspaceGeneration ||
					this.hasActiveLeases(entry, true)
				)
					continue;
				this.reconcile(entry, { drop: "always", retire: true });
			}
		}
		if (abortAll) {
			for (const entry of [...this.running]) {
				if (protectedEntries?.has(entry) || entry.lease.activeConsumers > 0) continue;
				entry.controller.abort();
			}
		}
	}
	private startEntry(entry: Entry<Output>) {
		if (entry.startedAt !== undefined) return entry.startedAt;
		entry.startedAt = performance.now();
		this.hooks.event?.(entry.call, entry.id, entry.route, "running", 0);
		return entry.startedAt;
	}
	private run(
		entry: Entry<Output>,
		parent: { readonly entry: Entry<Output>; readonly release: () => void } | undefined,
		detached: boolean,
		capacity: AbortSignal,
	): Promise<void> {
		return withPromotablePriority(async (setBoosted) => {
			const stopBoost = entry.lease.onBoost(setBoosted);
			const { call, key, route, id, controller } = entry;
			const forkSignal = AbortSignal.any([controller.signal, entry.lease.speculativeSignal]);
			const capacitySignal = AbortSignal.any([capacity, entry.lease.speculativeSignal]);
			let started = entry.startedAt ?? performance.now();
			const inputs = this.borrow(entry);
			let branch: WorldBranch<Output> | undefined;
			try {
				const acquireExecution = (changed?: AbortSignal) => this.acquireExecution(entry, detached, capacitySignal, changed);
				if (!route.reserveOnMiss) await acquireExecution();
				forkSignal.throwIfAborted();
				started = this.startEntry(entry);
				const evaluation = await TimelineInterval.measure(
					() =>
						this.hooks.fork(
							call,
							key!,
							route,
							id,
							forkSignal,
							{
								acquireExecution,
								lifetimeSignal: this.controller.signal,
								lease: entry.lease,
								inputs: !parent ? inputs.lookup : undefined,
								onInputSource: (source) => {
									if (!forkSignal.aborted) entry.inputSource = source;
								},
								onUnadoptable: (reason, options) => {
									if (forkSignal.aborted) return;
									if (entry.outcome?.status === "succeeded") return this.reconcile(entry, { drop: "always" });
									if (entry.outcome) return;
									// Only producers already registered when this version fails can finish their outputs.
									const outputs = options?.pendingOutputs;
									const staleGeneration = entry.workspaceGeneration !== this.workspaceGeneration;
									if (options?.transient) entry.transientFailure = true;
									if (outputs?.length && !options?.transient && !staleGeneration && !this.hasForegroundDemand()) {
										entry.pendingOutputs = true;
										void Promise.allSettled(outputs).then(() => {
											entry.pendingOutputs = false;
											this.reconcile(entry, { drop: "idle" });
										});
									} else {
										this.dropFromPool(entry);
									}
									settle(entry, {
										status: "failed",
										cause: Object.freeze(cause("freshness", "process_provenance_indeterminate", reason)),
										executionMs: finiteValue(performance.now() - started),
									});
									if (!options?.transient && !staleGeneration && !entry.parent && key && route.reuse === "exclusive_branch")
										this.rememberRejection(key.key, id, reason, outputs ? undefined : route.fingerprint);
									this.reconcile(entry);
								},
								onExternalReleased: (released) => {
									void released.then(() => {
										if (entry.controller.signal.aborted && entry.lease.launchOwner !== "authoritative")
											this.finishRunning(entry);
									});
								},
								onRetryAfterDelivery: parent ? undefined : () => { if (!forkSignal.aborted) this.reconcile(entry, { drop: "idle" }); },
							},
							parent && candidateBranch(parent.entry),
						),
					(b) => b.computationDependencies ?? [],
					{ id, source: "speculation" },
				);
				branch = evaluation.output;
				forkSignal.throwIfAborted();
				const rejected = branch.inputsOnly || entry.outcome || (!branch.servedTo && this.hooks.reject?.(branch.output));
				const deferBoostedInputs = !rejected && route.reuse === "exclusive_branch" && entry.lease.isBoosted;
				if (!deferBoostedInputs && (rejected || route.reuse === "exclusive_branch"))
					await this.keepInputs(entry, branch, evaluation.computation);
				forkSignal.throwIfAborted();
				if (rejected || entry.outcome) throw rejectedOutput;
				this.finishRunning(entry);
				this.retain(entry, branch, evaluation.computation);
				this.hooks.event?.(call, id, route, "succeeded", performance.now() - started, branch);
				if (deferBoostedInputs) {
					const settledBranch = branch;
					void this.lifetime.track(
						runDetachedBackground(async () => {
							await waitForForegroundDrain();
							if (entry.disposed || entry.committing || phase(entry) !== "settled" || candidateBranch(entry) !== settledBranch) return;
							const releasePin = entry.lease.retain();
							try {
								await this.keepInputs(entry, settledBranch, evaluation.computation);
							} finally {
								this.unpin(entry, releasePin);
								this.trim();
							}
						}),
					);
				}
			} catch (error) {
				if (branch && !candidateBranch(entry)) await this.lifetime.release(branch);
				if (entry.lease.launchOwner === "authoritative") return;
				const failure = entry.outcome?.status === "failed"
					? entry.outcome.cause
					: error === noCapacity ? cause("admission", noCapacity.message) : cause("execution", "candidate_failed", errorDetail(error));
				this.failEntry(entry, started, failure, error !== noCapacity || Boolean(route.reserveOnMiss));
			} finally {
				stopBoost();
				if (entry.lease.launchOwner !== "authoritative") this.finishRunning(entry);
				inputs.release();
				// Admission transfers this specific version. Adoption may already have relinked entry.parent.
				if (parent) {
					this.unpin(parent.entry, parent.release);
					this.trim();
				}
			}
		});
	}
	private async select(
		call: ExecutionCall,
		key: ActionKey,
		signal: AbortSignal,
		{ parent, handle, delivery, includeInputs = false }: {
			parent?: Entry<Output>;
			handle?: Handle<Output>;
			delivery?: { exhausted: Set<Entry<Output> | string>; skipped: Set<Entry<Output>> };
			includeInputs?: boolean;
		},
	) {
		if (!this.limits().maxEntries) return;
		const effect = this.hooks.effect?.(key) ?? key.semantics?.effect;
		const { exhausted, skipped } = delivery ?? {};
		const ceiling = actionExecutionLimitMs(key);
		for (const { entry, match, rebuild: missing } of this.pool.lookup(key, includeInputs)) {
			if (signal.aborted) return;
			if (skipped?.has(entry) || (delivery && candidateBranch(entry)?.servedTo)) continue;
			if (entry.outcome?.status === "failed") continue;
			if (phase(entry) === "adopted" && entry.route.reuse === "exclusive_branch") continue;
			if (!delivery && !parent && !entry.outcome && entry.route.reuse === "exclusive_branch" && entry.workspaceGeneration !== this.workspaceGeneration) continue;
			// Forking consumes the full checkpoint. A direct exact delivery needs only its own proved delta.
			const inherited = entry.parent !== parent;
			if (inherited && (!delivery || parent || match.kind !== "exact" || entry.route.reuse !== "exclusive_branch")) continue;
			if (parent && match.kind === "inputs") continue;
			if (match.kind === "inputs" && effect !== undefined && effect !== "observation") continue;
			const rebuild = missing && candidateBranch(entry)?.reconstructionScope === "current_action";
			if (rebuild && (exhausted?.has(entry) || exhausted?.has(entry.route.fingerprint))) continue;
			const releasePin = entry.lease.retain();
			const attached = Boolean(handle && match.kind === "exact" && !entry.handles.has(handle));
			if (attached) this.attach(handle!, entry);
			let claimed = false;
			let handedOff = false;
			let succeeded = false;
			let releaseView: (() => void) | undefined;
			let retire = false;
			const reject = (rejectionCause: ResolutionCause) =>
				this.hooks.rejection?.(call, { candidateID: entry.id, match, cause: rejectionCause });
			try {
				const authorization = await this.hooks.authorize(call, key, entry.route, signal, true);
				if (
					signal.aborted ||
					!authorization.ok ||
					!this.limits().maxEntries ||
					phase(entry) === "removed" ||
					(phase(entry) === "adopted" && entry.route.reuse === "exclusive_branch")
				) {
					if (!authorization.ok) reject(cause("authorization", authorization.reason));
					continue;
				}
				const timedOut = (elapsed: number | undefined) => {
					if (ceiling === undefined || elapsed === undefined || elapsed < ceiling) return false;
					reject(cause("compatibility", "timeout_budget_exceeded"));
					return true;
				};
				if (delivery) {
					if (entry.route.reuse === "exclusive_branch" && entry.route.adoptable?.() === false) {
						if (phase(entry) === "running") {
							this.dropFromPool(entry);
							retire = true;
						} else if (phase(entry) === "settled") this.reconcile(entry, { drop: "always" });
						skipped?.add(entry);
						reject(cause("freshness", "process_taints_unaccepted"));
						continue;
					}
					// Unify launch ownership: adopt completed branches, take over unstarted ones, and never lock foreground onto separate-authoritative sandboxes.
					const exclusive = !entry.outcome && entry.route.reuse === "exclusive_branch";
					const skipCause = exclusive
						? match.kind !== "exact"
							? undefined
							: entry.forkRetirement
								? cause("freshness", "version_superseded")
								: inherited && effect !== "workspace_mutation"
									? cause("freshness", "parent_uncommitted")
									: undefined
						: !entry.outcome && entry.route.separateAuthoritative === true
							? cause("admission", "separate_authoritative")
							: undefined;
					if (skipCause || (exclusive && match.kind !== "exact")) {
						if (skipCause && match.kind === "exact") reject(skipCause);
						skipped?.add(entry);
						continue;
					}
					// Readers already hold a lease. Only a live-workspace commit needs an exclusive claim.
					if (entry.route.reuse === "exclusive_branch") {
						if (entry.committing || entry.lease.wholeClaimed) {
							if (match.kind === "exact") reject(cause("admission", "ownership_claimed"));
							continue;
						}
						if (exclusive && effect !== "workspace_mutation" && entry.lease.claimLaunch("authoritative")) {
							entry.committing = true;
							entry.inputSource = undefined;
							claimed = true;
							handedOff = true;
							const releaseBoost = entry.lease.retain({ boosted: true, signal });
							return {
								kind: "takeover" as const,
								takeover: entry,
								release: () => {
									entry.committing = false;
									releaseBoost();
									this.unpin(entry, releasePin);
									this.trim();
								},
							};
						}
						if (exclusive && entry.route.separateAuthoritative === true) {
							this.dropFromPool(entry);
							retire = true;
							skipped?.add(entry);
							reject(cause("admission", "separate_authoritative"));
							continue;
						}
						if (exclusive && timedOut(entry.lease.liveProcessElapsedMs())) {
							skipped?.add(entry);
							continue;
						}
						entry.committing = true;
						claimed = true;
					}
				}
				const waitAbort = delivery && !entry.outcome ? new AbortController() : undefined;
				const waitSignal = waitAbort ? AbortSignal.any([signal, waitAbort.signal]) : signal;
				let consumerTimedOut = false;
				let budgetTimer: ReturnType<typeof setTimeout> | undefined;
				const clearBudget = () => { if (budgetTimer !== undefined) { clearTimeout(budgetTimer); budgetTimer = undefined; } };
				const armBudget = (startedAt: number) => {
					if (!waitAbort || ceiling === undefined) return;
					clearBudget();
					const expire = () => { budgetTimer = undefined; consumerTimedOut = true; waitAbort.abort(); };
					const remainingMs = ceiling - Math.max(0, performance.now() - startedAt);
					if (remainingMs <= 0) return expire();
					(budgetTimer = setTimeout(expire, remainingMs)).unref?.();
				};
				let waiting;
				const unsubTiming =
					waitAbort && ceiling !== undefined
						? entry.lease.onProcessTiming((ev, at) => { if (ev === "started") armBudget(at); })
						: undefined;
				if (waitAbort && entry.lease.processStartedAt !== undefined) armBudget(entry.lease.processStartedAt);
				const boostWait = Boolean(waitAbort) || (!entry.outcome && isForegroundPriority());
				const releaseWait = boostWait ? entry.lease.retain({ boosted: true, signal: waitSignal }) : undefined;
				if (boostWait) this.reclaim({ foreground: true });
				try {
					waiting = await waitForCompletion(entry.completion.promise, waitSignal);
				} finally {
					unsubTiming?.();
					clearBudget();
					releaseWait?.();
				}
				if (consumerTimedOut && !signal.aborted) {
					skipped?.add(entry);
					timedOut(ceiling);
					continue;
				}
				if (waiting.status !== "completed" || waiting.value.status !== "succeeded" || signal.aborted) {
					skipped?.add(entry);
					if (!signal.aborted && waiting.status === "completed" && waiting.value.status !== "succeeded" && (delivery || match.kind === "exact"))
						reject(waiting.value.cause);
					continue;
				}
				const execution = waiting.value;
				if (inherited && execution.output.commitBase !== "live" && (entry.parent || entry.forkRetirement)) continue;
				if (ceiling !== undefined && timedOut(entry.lease.processDurationMs ??
					Math.max(execution.output.executionMetrics?.reuse?.wholeCommandReusedProcessMs ?? 0,
						execution.toolExecution.completedAt - execution.toolExecution.startedAt))) continue;
				const adoptMatched = async () => {
					const lease = await this.view(entry, call, key, match, signal,
						includeInputs && entry.route.reuse === "shared_result");
					if (!lease.ok) {
						if (rebuild && lease.cause.code === "input_budget_exhausted")
							exhausted?.add(lease.snapshotScoped ? entry : entry.route.fingerprint);
						if (delivery && match.kind === "exact" && entry.route.reuse === "exclusive_branch") {
							if (entry.parent) skipped?.add(entry);
							else this.reconcile(entry, { drop: "always" });
						}
						if (delivery || match.kind === "exact") reject(lease.cause);
						return undefined;
					}
					const { view } = lease;
					releaseView = lease.release;
					signal.throwIfAborted();
					let output = view.output;
					if (delivery && !view.validate) {
						try {
							const committed = await (execution.output.commitValidated ?? execution.output.commit)();
							if (match.kind === "exact") output = committed;
						} catch (error) {
							const failure = effectCommitFailure(error, "poisoned");
							if (entry.route.reuse === "exclusive_branch") {
								if (entry.parent && !isPoisonedEffectCommit(failure)) skipped?.add(entry);
								else this.reconcile(entry, { drop: "always" });
							}
							if (isPoisonedEffectCommit(failure)) throw error;
							reject(failure.resolutionCause ?? cause("commit", "effect_commit_failed", failure.message));
							return undefined;
						}
					}
					if (claimed) {
						const protectedEntries = new Set([entry]);
						for (const current of protectedEntries)
							for (const child of current.children ?? []) protectedEntries.add(child);
						this.adopt(entry);
						this.invalidateWorkspace({ key, branch: execution.output, protectedEntries });
						if (!entry.parent) this.rememberAdopted(entry);
						this.detachCommittedInputs(entry, execution.output, execution.toolExecution);
					} else {
						if (handle) this.attach(handle, entry);
						if (this.pool.cached.has(entry)) {
							try {
								lease.retain();
							} catch {
								/* An opaque result cannot be retained. */
							}
							this.pool.recordHit(entry);
						}
					}
					return { output, view };
				};
				const adopted = await adoptMatched();
				if (!adopted) continue;
				const { output, view } = adopted;
				succeeded = true;
				const adoptedHandleIDs = delivery ? this.adoptedHandleIDs(entry) : undefined;
				return {
					kind: "hit" as const,
					output,
					served: true,
					reuseKind: match.kind === "exact" ? ("exact" as const) : view.execution ? ("inputs" as const) : match.kind,
					producerRunID: entry.id,
					...(adoptedHandleIDs ? { adoptedHandleIDs } : {}),
					toolExecution: view.execution ?? execution.toolExecution,
					reusedInterval: !view.execution || !!view.reused,
					effectFree: entry.route.reuse === "shared_result" || execution.output.effectFree === true,
				};
			} finally {
				if (!handedOff) {
					releaseView?.();
					if (claimed) entry.committing = false;
					if (attached && !succeeded) {
						entry.handles.delete(handle!);
						if (handle!.entry === entry) handle!.entry = undefined;
					}
					this.unpin(entry, releasePin, retire);
					this.trim();
				}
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
			released: false,
			...(options.detached ? { detached: true } : {}),
			completion: Promise.resolve({ status: "cancelled", reason: "closed" }),
		};
		if (
			this.lifetime.sealed ||
			this.controller.signal.aborted ||
			options.signal?.aborted ||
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
		// Admission can be withdrawn by the request owner. After insertion only the consumer and session remain.
		const admission = options.admitSignal ? AbortSignal.any([signal, options.admitSignal]) : signal;
		let admitted: (() => void) | undefined;
		const capacity = new AbortController();
		let pinned: { readonly entry: Entry<Output>; readonly release: () => void } | undefined;
		const releasePinned = () => {
			if (!pinned) return;
			const prior = pinned;
			pinned = undefined;
			this.unpin(prior.entry, prior.release);
		};
		handle.completion = this.lifetime.track(
			(async (): Promise<RunCompletion<Output>> => {
				try {
					admission.throwIfAborted();
					const key = await this.hooks.key(call, false);
					admission.throwIfAborted();
					if (!key) return { status: "rejected", reason: "action_not_keyable" };
					if (!parent) handle.requestKey = key.key;
					let base: Entry<Output> | undefined;
					if (parent) {
						if (!parent.settled && !this.reclaim({ detached: options.detached, abort: false }))
							return { status: "rejected", reason: "concurrency_limit" };
						const ready = await waitForCompletion(parent.completion, admission);
						admission.throwIfAborted();
						if (ready.status !== "completed" || ready.value.status !== "completed" || !parent.entry)
							return { status: "rejected", reason: "parent_unavailable" };
						base = parent.entry;
					}
					const specEffect = this.hooks.effect?.(key) ?? key.semantics?.effect;
					let entry: Entry<Output> | undefined;
					prepare: for (;;) {
						// Retirement revokes derivation even if an effect-free result can still be delivered.
						while (base) {
							if (phase(base) !== "adopted") {
								if (!this.canFork(base)) return { status: "rejected", reason: "parent_unavailable" };
								if (base.route.reuse !== "shared_result" && !candidateBranch(base)?.effectFree) break;
							}
							base = base.parent;
						}
						if (pinned?.entry !== base) {
							releasePinned();
							if (base) {
								if (!this.canFork(base)) continue;
								pinned = { entry: base, release: base.lease.retain() };
								this.pool.recordHit(base);
							}
						}
						if (!base) {
							const opening = this.pool.pending(key.key);
							if (opening.length) {
								await waitForCompletion(Promise.all(opening), admission);
								admission.throwIfAborted();
							}
						}
						// Reuse a cached result before reserving another producer.
						const includeInputs = !base && specEffect === "observation";
						const seen = new Set(this.pool.lookup(key, includeInputs).map(({ entry: item }) => item));
						if (seen.size) {
							const joined = await this.select(call, key, admission, { parent: base, handle, includeInputs });
							if (joined && joined.kind === "hit") {
								const { kind: _kind, ...result } = joined;
								return { status: "completed", ...result };
							}
							admission.throwIfAborted();
							if (base && !this.canFork(base)) continue;
							const failedExact = [...seen].find(
								(item) =>
									item.parent === base &&
									item.key?.key === key.key &&
									item.outcome?.status === "failed" &&
									item.workspaceGeneration === this.workspaceGeneration &&
									!item.transientFailure &&
									!item.controller.signal.aborted,
							);
							if (failedExact?.outcome?.status === "failed")
								return { status: "rejected", reason: failedExact.outcome.cause.code };
							if (!base && this.pool.pending(key.key).length) continue prepare;
						}
						admission.throwIfAborted();
						if (!base)
							admitted = this.pool.open(key.key, {
								capacity, canDeliver: specEffect !== "unbounded" && this.hooks.adoptable?.(call, key) !== false,
							});
						const branch = base ? candidateBranch(base) : undefined;
						if (base && !branch) return { status: "rejected", reason: "parent_unavailable" };
						const route = await this.hooks.route(call, key, admission, branch);
						admission.throwIfAborted();
						if (base && !this.canFork(base)) continue;
						if (!route || (base && (!branch?.checkpoint || route.reuse === "shared_result")))
							return { status: "rejected", reason: "execution_route_missing" };
						if (!base && this.unadoptableKeys.get(key.key)?.deniedRoute === route.fingerprint)
							return { status: "rejected", reason: "process_provenance_indeterminate" };
						const permission = await this.hooks.authorize(call, key, route, admission, false);
						admission.throwIfAborted();
						if (!permission.ok) return { status: "rejected", reason: permission.reason };
						// Publish the reservation atomically. Cache readers never need an execution permit.
						if (base && !this.canFork(base)) continue prepare;
						if (this.pool.lookup(key, false).some(({ entry: item }) =>
							item.parent === base && !seen.has(item) &&
							(item.outcome?.status === "succeeded" || item.route.fingerprint === route.fingerprint),
						)) {
							admitted?.();
							admitted = undefined;
							continue prepare;
						}
						entry = this.makeEntry(call, key, route, id);
						this.link(entry, base);
						this.pool.insert(entry);
						this.running.add(entry);
						this.attach(handle, entry);
						admitted?.();
						this.lifetime.track(this.run(entry, pinned, !!options.detached, capacity.signal));
						pinned = undefined;
						break;
					}
					const ready = await waitForCompletion(entry.completion.promise, signal);
					if (ready.status !== "completed") return { status: "cancelled", reason: "released" };
					const done = ready.value;
					signal.throwIfAborted();
					if (done.status !== "succeeded") return { status: "rejected", reason: done.cause.code };
					if (done.output.inputsOnly) return { status: "rejected", reason: "inputs_only" };
					return {
						status: "completed",
						output: done.output.output,
						toolExecution: done.toolExecution,
						served: false,
						producerRunID: entry.id,
						effectFree: entry.route.reuse === "shared_result" || done.output.effectFree === true,
					};
				} catch (error) {
					if (!handle.entry && !signal.aborted && options.admitSignal?.aborted)
						return { status: "cancelled", reason: "admission_withdrawn" };
					return signal.aborted
						? { status: "cancelled", reason: "released" }
						: { status: "rejected", reason: errorDetail(error) };
				} finally {
					admitted?.();
					releasePinned();
					handle.settled = true;
					if (!handle.entry || handle.released || handle.detached) this.release(id);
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
			const first = matches[0]?.outcome;
			if (first?.status === "succeeded") {
				// Reparent descendants just as a local commit would. Keep read-only results available for
				// repeated serves. Only the backend can authorize another use, even on an exact match.
				if (matches.some(entry => candidateBranch(entry)!.resources.length)) this.adoptedHandles.clear();
				for (const entry of matches) {
					const branch = candidateBranch(entry)!;
					if (entry.route.reuse === "exclusive_branch" && branch.resources.length) {
						this.adopt(entry);
						this.rememberAdopted(entry);
					} else this.pool.recordHit(entry);
				}
				return {
					served: true, reuseKind: "exact" as const, producerRunID: matches[0].id,
					servedRunIDs: matches.map(entry => entry.id),
					adoptedHandleIDs: this.adoptedHandleIDs(...matches),
					toolExecution: first.toolExecution,
				};
			}
			const running = entries.filter(entry => !entry.outcome);
			if (!running.length) return;
			const done = await waitForCompletion(Promise.race(running.map(entry => entry.completion.promise)), signal);
			if (done.status !== "completed") return;
		}
	}

	execute(call: ExecutionCall, options: { signal?: AbortSignal } = {}): Promise<ExecuteResult<Output>> {
		return this.lifetime.admit(() =>
			withPriorityIO(async () => {
				const signal = options.signal
					? AbortSignal.any([options.signal, this.controller.signal])
					: this.controller.signal;
			signal.throwIfAborted();
			const key = await this.hooks.key(call, true);
			const effect = key && (this.hooks.effect?.(key) ?? key.semantics?.effect);
			const backend = key && this.hooks.servesActor?.(call);
			// Give already-admitted predictions a chance to submit their request. Do not wait for
			// completion, cancel an exact match, or commit anything on the Actor's behalf.
			if (backend && key) {
				const waiting = this.pool.pending(key.key, "submission");
				if (waiting.length) await waitForCompletion(Promise.all(waiting), signal);
			}
			const needsInputs = effect === undefined || effect === "observation";
			const route =
				!backend && key && this.limits().maxEntries && needsInputs
					? await this.hooks.route(call, key, signal).catch(() => undefined)
					: undefined;
			const includeInputs = needsInputs && route?.separateAuthoritative !== true;
			const exhausted = new Set<Entry<Output> | string>();
			const skipped = new Set<Entry<Output>>();
			let taken: { readonly takeover: Entry<Output>; readonly release: () => void } | undefined;
			while (!backend && key && this.limits().maxEntries) {
				signal.throwIfAborted();
				const seen = new Set(this.pool.lookup(key, false).map(({ entry }) => entry));
				const selected = await withForegroundPriority(() =>
					this.select(call, key, signal, { delivery: { exhausted, skipped }, includeInputs }),
				);
				if (selected) {
					if (selected.kind === "takeover") {
						taken = selected;
						break;
					}
					const { kind: _kind, ...result } = selected;
					return result;
				}
				const admissions = this.pool.pending(key.key, "result");
				if (admissions.length) {
					await waitForCompletion(Promise.all(admissions), signal);
					continue;
				}
				if (!this.pool.lookup(key, false).some(({ entry }) => !seen.has(entry) && !skipped.has(entry))) break;
			}
			const knownUnadoptable = !taken && key && !skipped.size ? this.unadoptableKeys.get(key.key) : undefined;
			if (knownUnadoptable) {
				this.hooks.rejection?.(call, {
					candidateID: knownUnadoptable.id,
					match: { kind: "exact", distance: 0 },
					cause: cause("freshness", "process_provenance_indeterminate", knownUnadoptable.reason),
				});
			}
			const pinned = backend && key ? this.pool.lookup(key, false)
				.filter(({ entry, match }) => entry.route.backend === backend && match.kind === "exact")
				.map(({ entry }) => ({ entry, release: entry.lease.retain() })) : [];
			const id = taken ? taken.takeover.id : this.nextID();
			const started = taken ? this.startEntry(taken.takeover) : performance.now();
			let capture: AuthoritativeResultCapture<Output> | undefined;
			let actorEntry: Entry<Output> | undefined;
			try {
				signal.throwIfAborted();
				const opened = !taken && key ? this.pool.open(key.key) : undefined;
				try {
					if (!backend && this.limits().maxEntries) {
						const candidate = await this.hooks.capture(call, key, signal).catch(() => undefined);
						if (candidate && exhausted.has(candidate.route.fingerprint)) {
							await Promise.resolve(candidate.dispose()).catch(() => {});
						} else {
							capture = candidate;
						}
					}
					if (capture) {
						actorEntry = this.makeEntry(call, key, capture.route, taken ? this.nextID() : id);
						if (key && !capture.inputsOnly && capture.route.reuse === "shared_result")
							this.pool.insert(actorEntry);
						if (capture.inputSource) {
							actorEntry.inputSource = capture.inputSource;
							this.running.add(actorEntry);
						}
					}
				} finally {
					opened?.();
				}
				const actorLease = taken ? taken.takeover.lease : (actorEntry?.lease ?? new ComputationLease(this.hooks.acceptOperationScope));
				const releaseActorLease = taken ? undefined : actorLease.retain({ boosted: true, signal });
				const inputs = this.borrow(actorEntry ?? taken?.takeover);
				const dependencies: TimelineDependency[] = [];
				const nativeObserved = !backend ? this.hooks.observeNativeWorkspace?.(call, key) : undefined;
				let finalizedInvalidation = false;
				const finalizeNativeInvalidation = (completed: boolean) => {
					if (finalizedInvalidation || backend) return;
					finalizedInvalidation = true;
					const summary = nativeObserved?.finish();
					const mutated = effect === "workspace_mutation" || Boolean(summary?.mutated || summary?.uncertain);
					if (completed ? (summary ? mutated : Boolean(key)) : mutated) {
						this.invalidateWorkspace({
							key,
							writtenPaths: summary && !summary.uncertain ? summary.paths : undefined,
							alreadyNotified: summary?.alreadyNotified,
						});
					}
				};
				if (!taken && effect === "unbounded") actorLease.claimLaunch("authoritative");
				this.executing.set(actorLease, "delivery");
				try {
					this.reclaim({ foreground: true });
					const { output, computation } = await TimelineInterval.measure(
						() => withForegroundPriority(() => this.hooks.native(call, key, signal, { inputs: inputs.lookup, lease: actorLease }, dependencies)),
						() => [...dependencies, ...(capture?.computationDependencies ?? [])],
						{ id, source: "actor_result" },
					);
					if (backend && call.id) {
						const hit = await this.backendHit(backend, call.id, pinned.map((p) => p.entry), signal);
						if (hit) return { output, ...hit };
					}
					if (backend && effect !== "observation") this.adoptedHandles.clear();
					finalizeNativeInvalidation(true);
					if (
						capture &&
						this.limits().maxEntries &&
						(capture.inputsOnly || capture.inputSource || !this.hooks.reject?.(output))
					) {
						const rejected = Boolean(this.hooks.reject?.(output));
						const entry = actorEntry!;
						if (entry.route.reuse === "exclusive_branch") {
							const sealedCapture = capture;
							capture = undefined;
							this.running.delete(entry);
							entry.inputSource = undefined;
							const gen = this.workspaceGeneration;
							void this.lifetime.track(
								runDetachedBackground(async () => {
									try {
										const branch = await sealedCapture.seal(rejected ? undefined : output);
										try {
											const limits = this.limits();
											if (limits.maxEntries && limits.maxBytes)
												await this.retainBranchInputs(entry, branch.takeCommittedInputs?.(limits.maxBytes), computation, gen);
										} finally {
											await this.lifetime.release(branch);
										}
									} catch {
										/* Optional capture cannot change the authoritative result. */
									} finally {
										await this.lifetime.release(sealedCapture);
									}
								}),
							);
						} else {
							try {
								const branch = await capture.seal(rejected ? undefined : output);
								this.running.delete(entry);
								entry.inputSource = undefined;
								this.retain(entry, branch, computation);
								actorEntry = undefined;
							} catch {
								/* Optional capture cannot change the authoritative result. */
							}
						}
					}
					if (taken && !this.hooks.reject?.(output)) {
						const entry = taken.takeover;
						const adoptedBranch: WorldBranch<Output> = {
							backend: entry.route.backend, output, resources: [], capturedBytes: 0, executionMetrics: {},
							compatibility: { status: "compatible", backend: entry.route.backend, executionFingerprint: entry.route.fingerprint },
							commit: async () => output, dispose: () => {},
						};
						const adoptedHandleIDs = this.adoptedHandleIDs(entry);
						this.finishRunning(entry);
						this.adopt(entry);
						this.rememberAdopted(entry);
						const elapsed = finiteValue(performance.now() - started);
						settle(entry, { status: "succeeded", output: adoptedBranch, toolExecution: TimelineInterval.from(computation), executionMs: elapsed });
						this.hooks.event?.(entry.call, entry.id, entry.route, "succeeded", elapsed, adoptedBranch);
						return {
							output, served: true, reuseKind: "exact" as const, producerRunID: entry.id,
							adoptedHandleIDs, toolExecution: computation, reusedInterval: false,
						};
					}
					return { output, served: false, toolExecution: computation };
				} finally {
					this.releaseExecution(actorLease, "delivery");
					finalizeNativeInvalidation(false);
					releaseActorLease?.();
					if (actorEntry) this.failEntry(actorEntry, started, cause("execution", "actor_result_unavailable"), false);
					if (capture) await this.lifetime.release(capture);
					inputs.release();
				}
			} finally {
				if (taken && !taken.takeover.outcome) {
					const entry = taken.takeover;
					const failure = cause("execution", signal.aborted ? "aborted" : "candidate_failed");
					if (!signal.aborted) this.hooks.rejection?.(call, { candidateID: entry.id, match: { kind: "exact", distance: 0 }, cause: failure });
					this.failEntry(entry, started, failure, true, signal.aborted);
				}
				taken?.release();
				for (const item of pinned) this.unpin(item.entry, item.release);
				if (pinned.length) this.trim();
			}
		}));
	}
	/** Withdraw caller interest without deciding the underlying computation's cache lifetime. */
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
		entry.handles.delete(handle);
		this.reconcile(entry);
	}
	snapshot(): SpeculativeCacheSnapshot {
		let branchEntries = 0, branchBytes = 0, resultBytes = 0;
		for (const entry of this.pool.cached) {
			if (entry.route.reuse === "exclusive_branch") { branchEntries++; branchBytes += entry.estimatedBytes; }
			else if (entry.route.reuse === "shared_result") resultBytes += entry.estimatedBytes;
		}
		const cacheEntries = this.pool.cached.size;
		const resultEntries = cacheEntries - branchEntries;
		return {
			cacheCapacity: this.limits().maxEntries, cacheByteCapacity: this.limits().maxBytes,
			cacheEntries, inFlightJobs: this.running.size, resultEntries, resultBytes,
			branchEntries, branchBytes, exclusiveCandidates: branchEntries, sharedCandidates: resultEntries,
		};
	}
	async flush() {
		await this.lifetime.drain();
	}
	close() {
		this.controller.abort();
		this.unadoptableKeys.clear();
		for (const handle of [...this.handles.values()]) this.release(handle.id);
		for (const entry of this.running) entry.controller.abort();
		return this.lifetime.close(async () => {
			await this.lifetime.drain();
			for (const entry of [...this.pool.cached]) this.remove(entry);
			this.handles.clear();
		});
	}
}

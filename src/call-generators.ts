import type { ActionEffect, ActionKey } from "./action-semantics.ts";
import type { AgentStartInput, AgentStateData } from "./agent-integration.ts";
import type { SpeculativeRun } from "./execution-session.ts";
import { canonicalToolObservation, type ToolSettlement } from "./execution-world.ts";
import { stableStringify, stableValueHash } from "./primitives.ts";
import { waitForCompletion } from "./runtime-lifecycle.ts";
import type {
	MaterializedSpeculativeCandidate,
	RuntimeTurnContext,
	SourceRequestKind,
} from "./settlement.ts";

type Observation = { observation: ReturnType<typeof canonicalToolObservation>; output: ToolSettlement };

/** Only the owner of a concrete invocation can supply its live observation before admission. */
export function callOccurrence(id: string) {
	return { id, runID: undefined as string | undefined, admit: new AbortController(), observed: Promise.withResolvers<(Observation & { key: string }) | undefined>() };
}
export interface GeneratedCall {
	readonly key: ActionKey;
	readonly input?: Readonly<Record<string, unknown>>;
	readonly occurrence?: ReturnType<typeof callOccurrence>;
	readonly effect: ActionEffect;
	readonly run: SpeculativeRun<ToolSettlement>;
	readonly refuted?: AbortSignal;
}
export interface CompletedCall extends GeneratedCall, Observation {
	readonly effectFree?: boolean;
	readonly after?: string;
}
export interface CompletedBatch {
	readonly key: string;
	readonly calls: readonly CompletedCall[];
	readonly after?: string;
	readonly depth: number;
	/** Admission closes when the next decision is known. Already issued work follows refuted. */
	readonly signal: AbortSignal;
	readonly refuted: AbortSignal;
}
type BatchMember = GeneratedCall | undefined | Promise<GeneratedCall | undefined>;
interface BatchOptions {
	readonly signal?: AbortSignal;
	readonly parent?: CompletedBatch;
	readonly consume?: (batch: CompletedBatch) => void | Promise<void>;
}

/** All sources that observed the same ordered outputs may support the next decision. */
export class ContinuationWindow {
	readonly requests = new AbortController();
	private readonly observations = new WeakMap<GeneratedCall, Promise<CompletedCall | undefined>>();
	private actual?: string | null;
	private readonly leases = new Map<string, { key: string; validity: AbortController; refs: number }>();

	confirm(actual?: string) {
		this.actual = actual ?? null;
		for (const lease of this.leases.values()) if (lease.key !== actual) lease.validity.abort();
	}

	private async observe(member: BatchMember) {
		const call = await member;
		if (!call || call.refuted?.aborted || this.requests.signal.aborted) return;
		let observed = this.observations.get(call);
		if (!observed) {
			observed = call.run.completion.then(async (done) => {
				if (call.refuted?.aborted || this.requests.signal.aborted) return;
				if (done.status !== "completed") {
					if (done.status !== "cancelled" || !call.occurrence?.admit.signal.aborted) return;
					const live = await call.occurrence.observed.promise;
					if (live?.key === call.key.key) return { ...call, output: live.output, observation: live.observation };
					return;
				}
				const after = call.effect !== "observation" && !done.effectFree ? call.run.runID : undefined;
				return { ...call, after, output: done.output, effectFree: done.effectFree, observation: canonicalToolObservation(done.output, call.key) };
			});
			this.observations.set(call, observed);
		}
		return observed;
	}

	async complete(members: readonly BatchMember[], { signal, parent }: BatchOptions): Promise<CompletedBatch | undefined> {
		if (!members.length) return;
		const active = AbortSignal.any([this.requests.signal, signal, parent?.refuted].filter((s) => s !== undefined));
		if (active.aborted) return;
		const ready = await waitForCompletion(Promise.all(members.map((m) => this.observe(m))), active);
		if (ready.status !== "completed" || active.aborted) return;
		const calls = ready.value;
		if (!calls.every((call) => call !== undefined)) return;
		const key = stableValueHash(calls.map((c) => [c.key.key, c.observation.key]));
		if (this.actual !== undefined && this.actual !== key) return;
		const writer = calls.findLast((c) => c.after);
		const after = writer?.after ?? parent?.after;
		const id = parent || after ? stableValueHash([parent?.key, key, after]) : key;
		const support = AbortSignal.any([signal, parent?.refuted, ...calls.map((c) => c.refuted)].filter((s) => s !== undefined));
		if (support.aborted) return;
		const lease = this.leases.get(id) ?? { key, validity: new AbortController(), refs: 0 };
		this.leases.set(id, lease);
		lease.refs++;
		support.addEventListener("abort", () => {
			if (--lease.refs || this.actual === key) return;
			this.leases.delete(id);
			lease.validity.abort();
		}, { once: true, signal: this.requests.signal });
		const refuted = lease.validity.signal;
		const window = this;
		return {
			key: id, calls, depth: (parent?.depth ?? 0) + 1, refuted,
			get after() { return window.actual === key ? undefined : writer?.after ?? parent?.after; },
			signal: AbortSignal.any([this.requests.signal, refuted]),
		};
	}
}
export interface Prediction
	extends Pick<
		MaterializedSpeculativeCandidate<string>,
		"tool" | "input" | "depth" | "horizon"
	> {
	readonly source: string;
	readonly group: string;
	readonly id: string;
	readonly latestHorizon?: number;
	readonly mode?: string;
	readonly feedback?: unknown;
	onIssued?(): void;
}
interface IssueOptions {
	readonly signal?: AbortSignal;
	readonly occurrence?: ReturnType<typeof callOccurrence>;
}
export interface ProposalBranch {
	readonly signal?: AbortSignal;
	issue(prediction: Prediction, options?: IssueOptions): Promise<GeneratedCall | undefined>;
	fork(options?: { readonly signal?: AbortSignal }): ProposalBranch;
}
/** A final batch reuses only the ordered prefix actually issued on this branch. */
export function proposalStream(
	root: ProposalBranch,
	issue: (branch: ProposalBranch, call: Prediction) => Promise<GeneratedCall | undefined> =
		(branch, call) => branch.issue(call).catch(() => undefined),
) {
	const prefix: { key: string; task: Promise<GeneratedCall | undefined>; after: ProposalBranch }[] = [];
	const signature = (call: Prediction) => stableStringify([call.tool, call.input]);
	return {
		get length() { return prefix.length; },
		append(call: Prediction) {
			const after = (prefix.at(-1)?.after ?? root).fork();
			prefix.push({ key: signature(call), task: issue(after, call), after });
		},
		finish(calls?: readonly Prediction[]) {
			if (!calls) return prefix.map((entry) => entry.task);
			let suffix: ProposalBranch | undefined;
			return calls.map((call, index) => {
				const prior = prefix[index];
				if (!suffix && prior?.key === signature(call)) return prior.task;
				suffix ??= (prefix[index - 1]?.after ?? root).fork();
				return issue(suffix, call);
			});
		},
	};
}
/** Private to the generators and their learning/telemetry; only concrete calls cross the session. */
export interface GeneratorTurn extends RuntimeTurnContext<AgentStartInput, AgentStateData> {
	readonly signal: AbortSignal;
	/** Stays active through the next turn so validated depth>=1 continuations are not aborted at turn_end. */
	readonly continuationSignal?: AbortSignal;
	issue(
		prediction: Prediction,
		options?: IssueOptions & { after?: string; previousWrite?: string },
	): Promise<GeneratedCall | undefined>;
	branch(options?: {
		readonly after?: string;
		readonly chainReads?: boolean;
		readonly writeMode?: "non_observation" | "mutation";
		readonly signal?: AbortSignal;
	}): ProposalBranch;
	batch(source: string, calls: readonly BatchMember[], options?: BatchOptions): void;
	request(
		source: string,
		kind: SourceRequestKind,
		signal: AbortSignal,
		produce: (signal: AbortSignal, report: (tokens: number) => void) => Promise<number>,
	): Promise<void>;
}
export interface CallGenerator {
	start(turn: GeneratorTurn): void | Promise<void>;
	peers?(turn: GeneratorTurn, source: string, batch: CompletedBatch): void | Promise<void>;
}

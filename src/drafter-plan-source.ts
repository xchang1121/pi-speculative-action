import type { AgentToolCall } from "@earendil-works/pi-agent-core";
import { calculateContextTokens } from "@earendil-works/pi-agent-core";
import type {
	Api,
	AssistantMessage,
	Context,
	Model,
	SimpleStreamOptions,
	ToolResultMessage,
} from "@earendil-works/pi-ai";
import { clampThinkingLevel, fauxAssistantMessage } from "@earendil-works/pi-ai";
import type { ActionKey } from "./action-semantics.ts";
import type { DrafterCompleteOptions, DrafterModelOptions } from "./agent-integration.ts";
import type { CallGenerator, CompletedCall, GeneratedCall, GeneratorTurn } from "./call-generators.ts";
import type { DrafterRequestSettings } from "./config-schema.ts";
import {
	clampCandidateLimit,
	DEFAULTS,
	drafterRequestTemperature,
	normalizeDrafterRequestSettings,
} from "./config-schema.ts";
import type { ToolSettlement } from "./execution-world.ts";
import { canonicalToolObservation } from "./execution-world.ts";
import { immutableSnapshot, stableValueHash } from "./primitives.ts";
import { waitForCompletion } from "./runtime-lifecycle.ts";
export interface DrafterBudgetSnapshot {
	readonly requests: number;
	readonly reportedTokens: number;
	readonly unreportedRequests: number;
}
/** Shared usage accounting; request limits belong to the host and provider. */
export class DrafterTaskBudget {
	private latest = this.empty();
	private active: typeof this.latest | undefined = this.latest;
	async run(input: {
		readonly model: Model<Api>;
		readonly context: Context;
		readonly options?: DrafterCompleteOptions;
		readonly complete: (
			model: Model<Api>,
			context: Context,
			options?: DrafterCompleteOptions,
		) => Promise<AssistantMessage>;
	}): Promise<AssistantMessage> {
		input.options?.signal?.throwIfAborted();
		const state = (this.active ??= this.latest = this.empty());
		state.requests++;
		state.unreportedRequests++;
		const message = await input.complete(input.model, input.context, input.options);
		const tokens = calculateContextTokens(message.usage);
		if (
			Number.isFinite(tokens) &&
			tokens >= 0 &&
			(tokens > 0 || !["error", "aborted"].includes(message.stopReason))
		) {
			state.reportedTokens += tokens;
			state.unreportedRequests--;
		}
		return message;
	}
	finishTask(): void {
		this.active = undefined;
	}
	snapshot(): DrafterBudgetSnapshot {
		return { ...this.latest };
	}
	private empty() {
		return { requests: 0, reportedTokens: 0, unreportedRequests: 0 };
	}
}
interface DrafterBatch {
	readonly model: Model<Api>;
	readonly context: Context;
	readonly options: SimpleStreamOptions;
	readonly budgetPolicy: DrafterRequestSettings;
}
interface DrafterObservation {
	readonly message: ToolResultMessage;
	readonly key: string;
}
interface DrafterCall {
	readonly call: AgentToolCall;
	action?: ActionKey;
	result?: DrafterObservation;
}
export interface DrafterPlanSnapshot {
	readonly budget: DrafterBudgetSnapshot;
}
interface ContinuationSlot {
	readonly token: symbol;
	status: "pending" | "completed";
}
interface ContinuedRecord {
	readonly context: Context;
	readonly slots: Map<number, ContinuationSlot>;
	treeBatchID?: string;
}
export function createDrafterPlanSource(
	input: DrafterModelOptions & {
		readonly sessionID: string;
	},
) {
	const batches = new WeakMap<GeneratorTurn, Promise<DrafterBatch | undefined>>();
	const turnState = new WeakMap<GeneratorTurn, Map<string, ContinuedRecord>>();
	const continuedFor = (turn: GeneratorTurn) => {
		let continued = turnState.get(turn);
		if (!continued) turnState.set(turn, (continued = new Map()));
		return continued;
	};
	const budget = input.drafterBudget ?? new DrafterTaskBudget();
	const completeRequest = async (
		batch: DrafterBatch, context: Context, signal: AbortSignal,
		report: ((tokens: number) => void) | undefined, force?: true | string,
		onToolCall?: (call: AgentToolCall) => void,
		continuation?: boolean,
		branchCount?: number,
		branchGroup?: string,
		branchIndex?: number,
	) => {
		signal.throwIfAborted();
		const maxOutput = batch.budgetPolicy.drafterMaxOutputTokens;
		const options: DrafterCompleteOptions = {
			...batch.options,
			maxTokens: Math.min(batch.options.maxTokens ?? maxOutput, maxOutput),
			deferred: false,
			sessionId: batch.options.sessionId ?? input.sessionID,
			cacheRetention: batch.options.cacheRetention ?? ("short" as const),
			...(onToolCall ? { onToolCall } : {}),
			...(continuation ? { continuation: true } : {}),
			...(branchCount !== undefined ? { branchCount } : {}),
			...(branchGroup !== undefined ? { branchGroup } : {}),
			...(branchIndex !== undefined ? { branchIndex } : {}),
		};
		const forced = !options.reasoning && force
			? { onPayload: forceToolChoice(options.onPayload, force === true ? undefined : force) }
			: {};
		const response = await waitForCompletion(
			budget.run({ model: batch.model, context, options: { ...options, ...forced, signal }, complete: input.complete })
				.then((message) => {
					if (!message) return undefined;
					report?.(calculateContextTokens(message.usage));
					if (message.stopReason === "error" || message.stopReason === "aborted")
						throw new Error(message.errorMessage ?? `Drafter stopped with ${message.stopReason}`);
					return message;
				}),
			signal,
		);
		if (response.status !== "completed") return;
		return response.value;
	};
	const prepare = (turn: GeneratorTurn) => {
		const existing = batches.get(turn);
		if (existing) return existing;
		const { startInput, settings, signal } = turn;
		const drafter = normalizeDrafterRequestSettings(settings.sourceConfig);
		const ready = (async () => {
			const { draftModel, getDraftOptions } = input;
			const { actorModel, actorOptions } = startInput;
			const context: Context = settings.tools
				? {
						...startInput.context,
						tools: startInput.context.tools?.filter((tool) => settings.tools!.includes(tool.name)),
					}
				: startInput.context;
			const model = (typeof draftModel === "function" ? await draftModel(actorModel) : draftModel) ?? actorModel;
			if (signal.aborted) return undefined;
			const configuredDraftOptions = getDraftOptions
				? await getDraftOptions({ actorModel, draftModel: model, actorOptions, signal })
				: actorOptions;
			if (signal.aborted) return undefined;
			const { reasoning: requestedReasoning, ...requestOptions } = configuredDraftOptions ?? {};
			const reasoning = clampThinkingLevel(model, getDraftOptions ? (requestedReasoning ?? "off") : "off");
			return {
				model, context, budgetPolicy: drafter,
				options: { ...requestOptions, reasoning: reasoning === "off" ? undefined : reasoning },
			};
		})();
		batches.set(turn, ready);
		return ready;
	};
	const draft = async (
		turn: GeneratorTurn,
		batch: DrafterBatch,
		signal: AbortSignal | undefined,
		group: string,
		depth = 0,
		after?: string,
		allowCascade = true,
		llmSignal?: AbortSignal,
		branchCount = 1,
		branchGroup?: string,
		branchIndex?: number,
	): Promise<number> => {
		const requestSignal =
			signal && llmSignal ? AbortSignal.any([signal, llmSignal]) : (llmSignal ?? signal ?? turn.signal);
		let issuedCount = 0;
		await turn.request("drafter", depth ? "continuation" : "proposal", requestSignal, async (reqSignal, report) => {
			const runSignal = llmSignal ? signal : reqSignal;
			const members: (DrafterCall & {
				issued?: GeneratedCall;
				started: number;
			})[] = [];
			let previousWrite: string | undefined;
			const streamedIDs = new Set<string>();
			let duplicateStreamedID = false;
			let issueChain: Promise<void> = Promise.resolve();
			const enqueueCall = (call: AgentToolCall) => {
				if (streamedIDs.has(call.id)) {
					duplicateStreamedID = true;
					return;
				}
				const index = streamedIDs.size;
				streamedIDs.add(call.id);
				issueChain = issueChain.then(async () => {
					if (runSignal?.aborted) return;
					const member: (typeof members)[number] = { call, started: performance.now() };
					const issued = await turn.issue(
						{
							group,
							id: String(index),
							source: "drafter",
							tool: call.name,
							input: call.arguments,
							depth,
							horizon: depth,
							latestHorizon: depth,
						},
						{ after, previousWrite, ...(runSignal ? { signal: runSignal } : {}) },
					);
					member.action = issued?.key;
					member.issued = issued;
					members.push(member);
					if (issued && issued.effect !== "observation") previousWrite = issued.run.runID;
				});
			};
			const message = await completeRequest(
				batch,
				batch.context,
				reqSignal,
				report,
				true,
				enqueueCall,
				depth > 0,
				branchCount,
				branchGroup,
				branchIndex,
			);
			if (!message) {
				await issueChain;
				issuedCount = members.filter((m) => m.issued).length;
				return issuedCount;
			}
			const calls = message.content.filter((item): item is AgentToolCall => item.type === "toolCall");
			const uniqueIDs = new Set(calls.map((call) => call.id)).size === calls.length;
			if (!duplicateStreamedID && uniqueIDs) {
				for (const call of calls) {
					if (!streamedIDs.has(call.id)) enqueueCall(call);
				}
			}
			await issueChain;
			if (!calls.length || !uniqueIDs || duplicateStreamedID) return 0;
			if (runSignal?.aborted) return 0;
			issuedCount = members.filter((m) => m.issued).length;
			const results = members.map(async (member): Promise<CompletedCall | undefined> => {
				if (!member.issued) return;
				const result = await member.issued.run.completion;
				if (result.status !== "completed") return;
				member.result = privateObservation(member.call, result.output, member.action);
				return {
					...member.issued,
					output: result.output,
					...(result.effectFree !== undefined ? { effectFree: result.effectFree } : {}),
				};
			});
			const continued = continuedFor(turn);
			if (
				allowCascade &&
				depth < batch.budgetPolicy.drafterMaxDepth &&
				members.length > 0 &&
				members.every((m) => Boolean(m.issued))
			) {
				const continueAfterActual = async () => {
					const refutedSignals = members.map((m) => m.issued?.refuted).filter((s): s is AbortSignal => !!s);
					const baseLlmSignal = depth === 0 && turn.continuationSignal ? turn.continuationSignal : (llmSignal ?? signal);
					const refuted = refutedSignals.length ? AbortSignal.any(refutedSignals) : undefined;
					const settled = await Promise.all(results);
					if (baseLlmSignal?.aborted || refuted?.aborted || settled.some((v) => !v)) return;
					const contKey = stableValueHash(
						members.map((m) => [m.action?.key ?? m.call.name, m.result?.key ?? ""]),
					);
					const scopedContSignal = turn.continuationSignalFor?.(contKey);
					const nextLlmSignal =
						scopedContSignal && baseLlmSignal
							? AbortSignal.any([baseLlmSignal, scopedContSignal])
							: (scopedContSignal ?? baseLlmSignal);
					if (nextLlmSignal?.aborted || refuted?.aborted) return;
					let record = continued.get(contKey);
					if (record?.slots.has(0)) return;
					if (!record) {
						const context = continuationContext(
							batch.context,
							message,
							members.map((m) => m.result!.message),
						);
						record = { context, slots: new Map() };
						continued.set(contKey, record);
					}
					const nextAfter =
						settled
							.filter((item): item is CompletedCall => Boolean(item && item.effect !== "observation" && !item.effectFree))
							.at(-1)?.run.runID ?? after;
					await runContinuationSlot(
						turn,
						continued,
						contKey,
						record,
						0,
						{ ...batch, context: record.context },
						group + "/" + calls.map((c) => c.id).join(",") + "/" + depth,
						depth + 1,
						nextAfter,
						allowCascade,
						nextLlmSignal,
						refuted,
						1,
						undefined,
						undefined,
					);
				};
				void continueAfterActual().catch(() => {});
			}
			return issuedCount;
		});
		return issuedCount;
	};
	const runContinuationSlot = async (
		turn: GeneratorTurn,
		continued: Map<string, ContinuedRecord>,
		contKey: string,
		record: ContinuedRecord,
		slotIndex: number,
		batch: DrafterBatch,
		group: string,
		depth: number,
		after: string | undefined,
		allowCascade: boolean,
		llmSignal: AbortSignal | undefined,
		refuted: AbortSignal | undefined,
		branchCount: number,
		branchGroup: string | undefined,
		branchIndex: number | undefined,
	): Promise<void> => {
		if (record.slots.has(slotIndex)) return;
		const slot: ContinuationSlot = { token: Symbol(), status: "pending" };
		record.slots.set(slotIndex, slot);
		let succeeded = false;
		try {
			const produced = await draft(
				turn,
				batch,
				refuted,
				group,
				depth,
				after,
				allowCascade,
				llmSignal,
				branchCount,
				branchGroup,
				branchIndex,
			);
			succeeded = produced > 0 && !llmSignal?.aborted && !refuted?.aborted;
		} finally {
			const current = record.slots.get(slotIndex);
			if (current?.token === slot.token) {
				if (succeeded) {
					current.status = "completed";
				} else {
					record.slots.delete(slotIndex);
					if (slotIndex === 0 && record.treeBatchID && record.treeBatchID === branchGroup) {
						record.treeBatchID = undefined;
					}
					if (record.slots.size === 0 && continued.get(contKey) === record) {
						continued.delete(contKey);
					}
				}
			}
		}
	};
	const enabled = (turn: GeneratorTurn) =>
		turn.settings.enabled &&
		(turn.settings.drafterEnabled ?? DEFAULTS.drafterEnabled) &&
		turn.settings.tools?.length !== 0;
	const continueFrom = async (
		turn: GeneratorTurn,
		calls: readonly AgentToolCall[],
		results: readonly ToolResultMessage[],
		contKey: string,
		group: string,
		after?: string,
		temperature?: number,
		llmSignal?: AbortSignal,
		refutedSignals?: readonly AbortSignal[],
		branchCount = 1,
	) => {
		const basePeerSignal = turn.continuationSignalFor?.(contKey) ?? turn.continuationSignal ?? turn.signal;
		const effectiveLlmSignal = llmSignal ? AbortSignal.any([basePeerSignal, llmSignal]) : basePeerSignal;
		const refuted = refutedSignals?.length ? AbortSignal.any([...refutedSignals]) : undefined;
		const batch = await prepare(turn);
		if (!batch || effectiveLlmSignal.aborted || refuted?.aborted || batch.budgetPolicy.drafterMaxDepth < 1) return;
		const branches = Math.max(1, branchCount);
		const continued = continuedFor(turn);
		let record = continued.get(contKey);
		if (!record) {
			const context = continuationContext(
				batch.context,
				{
					...fauxAssistantMessage([...calls], { stopReason: "toolUse" }),
					api: batch.model.api,
					provider: batch.model.provider,
					model: batch.model.id,
				},
				[...results],
			);
			record = { context, slots: new Map() };
			continued.set(contKey, record);
		}
		const missingSlots = Array.from({ length: branches }, (_, index) => index).filter(
			(index) => !record.slots.has(index),
		);
		if (!missingSlots.length) return;
		const createsTree = branches > 1 && missingSlots.includes(0);
		if (createsTree) record.treeBatchID = `${turn.startInput.turnID}:${group}:${contKey}`;
		const sharedTreeBatchID = branches > 1 ? record.treeBatchID : undefined;
		const useTree = Boolean(sharedTreeBatchID);
		await Promise.all(
			missingSlots.map(async (index) => {
				if (useTree && index > 0) await new Promise<void>((resolve) => setImmediate(resolve));
				if (effectiveLlmSignal.aborted || refuted?.aborted) return;
				const temp =
					temperature !== undefined
						? temperature
						: branches > 1
							? drafterRequestTemperature(index, branches, batch.budgetPolicy)
							: batch.options.temperature;
				const options = temp === undefined ? batch.options : { ...batch.options, temperature: temp };
				const branchGroup = branches > 1 ? `${group}:${index}` : group;
				// If slot 0 previously ran as a standalone single without creating a branch tree,
				// additional slots must run independently rather than waiting on a non-existent slot 0.
				return runContinuationSlot(
					turn,
					continued,
					contKey,
					record,
					index,
					{ ...batch, context: record.context, options },
					branchGroup,
					1,
					after,
					false,
					effectiveLlmSignal,
					refuted,
					useTree ? branches : 1,
					useTree ? sharedTreeBatchID : undefined,
					useTree ? index : undefined,
				);
			}),
		);
	};
	const source: CallGenerator = {
		async start(turn) {
			if (!enabled(turn)) return;
			const batch = await prepare(turn);
			if (!batch || turn.signal.aborted) return;
			const count = clampCandidateLimit(turn.settings.candidateLimit ?? DEFAULTS.candidateLimit);
			const rootBatchID = `${input.sessionID}:root:${turn.startInput.turnID}`;
			await Promise.all(
				Array.from({ length: count }, async (_, index) => {
					if (count > 1 && index > 0) await new Promise<void>((resolve) => setImmediate(resolve));
					if (turn.signal.aborted) return 0;
					return draft(
						turn,
						{ ...batch, options: { ...batch.options, temperature: drafterRequestTemperature(index, count, batch.budgetPolicy) } },
						turn.signal,
						"drafter:" + turn.startInput.turnID + ":" + index,
						0, undefined,
						true,
						undefined,
						count,
						count > 1 ? rootBatchID : undefined,
						count > 1 ? index : undefined,
					);
				}),
			);
		},
		async peers(turn, source, peers) {
			if ((source !== "actor_preview" && source !== "self-speculation") || !enabled(turn) || !peers.length) return;
			const refutedSignals = peers.map((p) => p.refuted).filter((s): s is AbortSignal => !!s);
			if (refutedSignals.some((s) => s.aborted)) return;
			const writers = peers.filter((p) => p.effect !== "observation" && !p.effectFree);
			const calls = peers.map(({ key, input, callID }, index) => ({
				type: "toolCall" as const, id: callID ?? ("peer:" + index), name: key.tool, arguments: { ...(input ?? key.input) },
			}));
			const obs = peers.map((p, i) => privateObservation(calls[i]!, p.output, p.key));
			const maxBranches = clampCandidateLimit(turn.settings.candidateLimit ?? DEFAULTS.candidateLimit);
			const count = source === "actor_preview" ? maxBranches : 1;
			await continueFrom(
				turn,
				calls,
				obs.map((o) => o.message),
				stableValueHash(peers.map((p, i) => [p.key.key, obs[i]!.key])),
				"drafter:peer:" + peers.map((p) => p.run.runID).join(","),
				writers.at(-1)?.run.runID,
				undefined,
				undefined,
				refutedSignals,
				count,
			);
		},
	};
	return {
		source,
		finish: () => budget.finishTask(),
		snapshot: (): DrafterPlanSnapshot => ({ budget: budget.snapshot() }),
	};
}
/** Simple streams drop toolChoice for most APIs; spell a forced call on the final payload where the API has one. */
export function forceToolChoice(
	inherited: SimpleStreamOptions["onPayload"],
	tool?: string,
): SimpleStreamOptions["onPayload"] {
	return async (payload, model) => {
		const next = (await inherited?.(payload, model)) ?? payload;
		const forced = !tool
			? FORCED_TOOL_CHOICE[model.api]
			: model.api === "anthropic-messages"
				? { type: "tool", name: tool }
				: model.api === "openai-completions"
					? { type: "function", function: { name: tool } }
					: FORCED_TOOL_CHOICE[model.api]
						? { type: "function", name: tool }
						: undefined;
		if (!forced || !next || typeof next !== "object" || !("tools" in next)) return next;
		return { ...next, tool_choice: forced };
	};
}
const FORCED_TOOL_CHOICE: Readonly<Record<string, unknown>> = {
	"anthropic-messages": { type: "any" },
	"openai-completions": "required",
	"openai-responses": "required",
	"azure-openai-responses": "required",
	"openai-codex-responses": "required",
};
function privateObservation(
	call: AgentToolCall,
	output: ToolSettlement,
	action?: ActionKey,
): DrafterObservation {
	const { key, content } = canonicalToolObservation(output, action);
	return {
		key,
		message: {
			role: "toolResult",
			toolCallId: call.id,
			toolName: call.name,
			content: immutableSnapshot(content),
			isError: output.isError,
			timestamp: Date.now(),
		},
	};
}
function continuationContext(
	context: Context,
	message: AssistantMessage,
	results: ToolResultMessage[],
): Context {
	return { ...context, messages: [...context.messages, message, ...results] };
}

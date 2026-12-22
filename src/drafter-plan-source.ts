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
import type { DrafterCompleteOptions, DrafterModelOptions } from "./agent-integration.ts";
import { proposalStream, type CallGenerator, type CompletedBatch, type CompletedCall, type GeneratorTurn } from "./call-generators.ts";
import type { DrafterRequestSettings } from "./config-schema.ts";
import {
	clampCandidateLimit,
	DEFAULTS,
	drafterRequestTemperature,
	normalizeDrafterRequestSettings,
} from "./config-schema.ts";
import { immutableSnapshot } from "./primitives.ts";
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
export interface DrafterPlanSnapshot {
	readonly budget: DrafterBudgetSnapshot;
}
export function createDrafterPlanSource(
	input: DrafterModelOptions & {
		readonly sessionID: string;
	},
) {
	const batches = new WeakMap<GeneratorTurn, Promise<DrafterBatch | undefined>>();
	const continued = new WeakMap<AbortSignal, { branches: number; context: Context }>();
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
		group: string,
		parent?: CompletedBatch,
		allowCascade = true,
		branchCount = 1,
		branchGroup?: string,
		branchIndex?: number,
	): Promise<void> => {
		const depth = parent?.depth ?? 0;
		await turn.request("drafter", depth ? "continuation" : "proposal", parent?.signal ?? turn.signal, async (reqSignal, report) => {
			const branch = turn.branch({ get after() { return parent?.after; }, signal: parent?.refuted ?? reqSignal });
			const stream = proposalStream(branch);
			const prediction = (call: AgentToolCall, index: number) => ({
				group, id: String(index), source: "drafter", tool: call.name, input: call.arguments,
				depth, horizon: depth, latestHorizon: depth,
			});
			const emitted = new Set<string>();
			const enqueueCall = (call: AgentToolCall) => {
				if (emitted.has(call.id)) return;
				emitted.add(call.id);
				stream.append(prediction(call, stream.length));
			};
			const message = await completeRequest(
				batch, batch.context, reqSignal, report, true, enqueueCall, depth > 0, branchCount, branchGroup, branchIndex,
			);
			const calls = message?.content.filter((item): item is AgentToolCall => item.type === "toolCall") ?? [];
			if (new Set(calls.map((c) => c.id)).size !== calls.length || branch.signal?.aborted) return 0;
			const members = stream.finish(message ? calls.map(prediction) : undefined);
			const count = (await Promise.all(members)).filter(Boolean).length;
			if (message && calls.length && allowCascade && depth < batch.budgetPolicy.drafterMaxDepth && count === calls.length) {
				turn.batch("drafter", members, {
					parent,
					consume: (completed) => continueFrom(
						turn, batch, completed, calls, message, group + "/" + calls.map((c) => c.id).join(",") + "/" + depth, true,
					),
				});
			}
			return count;
		});
	};
	const enabled = (turn: GeneratorTurn) =>
		turn.settings.enabled &&
		(turn.settings.drafterEnabled ?? DEFAULTS.drafterEnabled) &&
		turn.settings.tools?.length !== 0;
	const continueFrom = async (
		turn: GeneratorTurn,
		batch: DrafterBatch,
		completed: CompletedBatch,
		calls: readonly AgentToolCall[],
		message: AssistantMessage,
		group: string,
		allowCascade: boolean,
		branches = 1,
	): Promise<void> => {
		const { signal, refuted, key } = completed;
		if (signal.aborted || batch.budgetPolicy.drafterMaxDepth < completed.depth) return;
		const prior = continued.get(refuted);
		const startIndex = prior?.branches ?? 0;
		if (startIndex >= branches) return;
		const context = prior?.context ?? continuationContext(
			batch.context, message, calls.map((call, i) => privateObservation(call, completed.calls[i]!)),
		);
		continued.set(refuted, { branches, context });
		const batchGroupID = `${turn.startInput.turnID}:${group}:${key}`;
		await Promise.all(
			Array.from({ length: branches - startIndex }, async (_, offset) => {
				const index = startIndex + offset;
				if (branches > 1 && index > 0) await new Promise<void>((resolve) => setImmediate(resolve));
				if (signal.aborted) return;
				const options = branches > 1
					? { ...batch.options, temperature: drafterRequestTemperature(index, branches, batch.budgetPolicy) }
					: batch.options;
				return draft(
					turn,
					{ ...batch, context, options },
					branches > 1 ? `${group}:${index}` : group,
					completed,
					allowCascade,
					branches,
					branches > 1 ? batchGroupID : undefined,
					branches > 1 ? index : undefined,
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
					if (turn.signal.aborted) return;
					return draft(
						turn,
						{ ...batch, options: { ...batch.options, temperature: drafterRequestTemperature(index, count, batch.budgetPolicy) } },
						"drafter:" + turn.startInput.turnID + ":" + index,
						undefined,
						true,
						count,
						count > 1 ? rootBatchID : undefined,
						count > 1 ? index : undefined,
					);
				}),
			);
		},
		async peers(turn, source, completed) {
			if (!enabled(turn) || completed.signal.aborted) return;
			const batch = await prepare(turn);
			if (!batch) return;
			const peers = completed.calls;
			const calls = peers.map(({ key, input, occurrence }, index) => ({
				type: "toolCall" as const, id: occurrence?.id ?? ("peer:" + index), name: key.tool, arguments: { ...(input ?? key.input) },
			}));
			const message = {
				...fauxAssistantMessage(calls, { stopReason: "toolUse" }),
				api: batch.model.api,
				provider: batch.model.provider,
				model: batch.model.id,
			};
			const count = source === "actor_preview" ? clampCandidateLimit(turn.settings.candidateLimit ?? DEFAULTS.candidateLimit) : 1;
			await continueFrom(
				turn, batch, completed, calls, message, "drafter:peer:" + peers.map((p) => p.run.runID).join(","), false, count,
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
function privateObservation(call: AgentToolCall, { output, observation }: CompletedCall): ToolResultMessage {
	return {
		role: "toolResult",
		toolCallId: call.id,
		toolName: call.name,
		content: immutableSnapshot(observation.content),
		isError: output.isError,
		timestamp: Date.now(),
	};
}
function continuationContext(
	context: Context,
	message: AssistantMessage,
	results: ToolResultMessage[],
): Context {
	return { ...context, messages: [...context.messages, message, ...results] };
}

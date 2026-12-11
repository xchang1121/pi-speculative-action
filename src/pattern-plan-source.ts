import { statSync } from "node:fs";
import path from "node:path";
import type { ActionSemanticsRegistry } from "./action-semantics.ts";
import type { AgentRuntime, AgentRuntimeEvents, AgentStartInput } from "./agent-integration.ts";
import type { CallGenerator, CompletedCall, GeneratorTurn } from "./call-generators.ts";
import type { ToolSettlement } from "./execution-world.ts";
import {
	extractOutputRegularFiles,
	patternAwareActionSemantics,
	patternAwareSettings,
	PatternAwareStore,
	type PatternAwareCandidate,
	type PatternAwareEventInput,
	type PatternAwareSettings,
} from "./pattern-aware.ts";
import { stableValueHash } from "./primitives.ts";
import { SourceRequestSuppressed, type SpeculativeActionSettings } from "./settlement.ts";

const PATTERN_ID_HASH_LENGTH = 16;

export interface PatternPlanSourceController {
	readonly source: CallGenerator;
	readonly connect: (runtime: AgentRuntime) => () => void;
	readonly dispose: () => Promise<void>;
}

export function createPatternPlanSource({
	sessionID,
	cwd,
	actionSemantics,
	store: providedStore,
}: {
	readonly sessionID: string;
	readonly cwd: string;
	readonly actionSemantics: ActionSemanticsRegistry;
	readonly store?: PatternAwareStore | Promise<PatternAwareStore>;
}): PatternPlanSourceController {
	cwd = path.resolve(cwd);
	const semantics = patternAwareActionSemantics(
		actionSemantics,
		cwd,
		(target) => statSync(path.resolve(cwd, target), { throwIfNoEntry: false })?.isFile() === true,
	);
	const defaultStore = providedStore ? undefined : new PatternAwareStore(patternAwareSettings(undefined), semantics);
	const resolveStore = (): Promise<PatternAwareStore> => Promise.resolve(providedStore ?? defaultStore!);
	const turns = new Map<string, Map<number, PatternAwareEventInput>>();
	const generators = new WeakMap<AgentStartInput, GeneratorTurn>();
	const emittedByTurn = new WeakMap<GeneratorTurn, Set<string>>();
	const peerSignaturesByTurn = new WeakMap<GeneratorTurn, Set<string>>();
	const sourceSettings = (settings: SpeculativeActionSettings): PatternAwareSettings =>
		patternAwareSettings(settings.sourceConfig?.patternAware);

	const eventData = (
		tool: string,
		input: Readonly<Record<string, unknown>>,
		output: ToolSettlement | undefined,
		patternIdentity?: string,
	) => {
		const outputPaths = extractOutputRegularFiles(output?.result, input, cwd);
		return {
			tool,
			...(patternIdentity ? { patternIdentity } : {}),
			input: structuredClone(input),
			...(outputPaths ? { outputPaths } : {}),
			outcome: output?.isError ? ("failure" as const) : ("success" as const),
		};
	};

	const emit = async (
		turn: GeneratorTurn,
		store: PatternAwareStore,
		candidates: readonly PatternAwareCandidate[],
		group: string,
	) => {
		let emitted = emittedByTurn.get(turn);
		if (!emitted) emittedByTurn.set(turn, (emitted = new Set()));
		const fresh = candidates.filter((c) => {
			if (emitted.has(c.actionIdentity)) return false;
			emitted.add(c.actionIdentity);
			return true;
		});
		if (!fresh.length) return;
		await Promise.all(
			fresh.map((c) =>
				turn.issue({
					...c,
					group,
					id: patternPredictionID(c.actionIdentity, group),
					source: "pattern_aware",
					onFeedback: (settlement, served) => {
						for (const support of c.supportingPatternIDs) store.settled(support, settlement, served);
					},
				}),
			),
		);
	};

	const source: CallGenerator = {
		async start(turn) {
			generators.set(turn.startInput, turn);
			const policy = sourceSettings(turn.settings);
			if (!turn.settings.enabled || !policy.enabled) return;
			await turn.request("pattern_aware", "proposal", turn.signal, async () => {
				const store = await resolveStore();
				if (turn.signal.aborted) return 0;
				const candidates = store.predict(sessionID, turn.data.schemaHashes, policy, turn.data.patternIdentities);
				if (!candidates.length)
					throw new SourceRequestSuppressed({
						stage: "source",
						code: store.patternCount ? "no_foreground_match" : "pattern_pool_empty",
					});
				await emit(turn, store, candidates, "pattern:" + turn.startInput.turnID);
				return candidates.length;
			});
		},
		async peers(turn, peerSource, calls: readonly CompletedCall[]) {
			const policy = sourceSettings(turn.settings);
			if (
				(peerSource !== "actor_preview" && peerSource !== "self-speculation") ||
				!policy.enabled ||
				!turn.settings.enabled ||
				!calls.length ||
				calls.some((p) => p.effect !== "observation" || p.refuted?.aborted)
			)
				return;
			const contSignal = turn.continuationSignal ?? turn.signal;
			if (contSignal.aborted) return;
			const store = await resolveStore();
			if (contSignal.aborted) return;
			let peerSeen = peerSignaturesByTurn.get(turn);
			if (!peerSeen) peerSignaturesByTurn.set(turn, (peerSeen = new Set()));
			const events = calls.map((p): PatternAwareEventInput => ({
				sessionID: turn.startInput.sessionID,
				turnID: turn.startInput.turnID,
				...eventData(
					p.key.tool,
					p.key.input,
					p.output,
					turn.data.patternIdentities && Object.hasOwn(turn.data.patternIdentities, p.key.tool)
						? turn.data.patternIdentities[p.key.tool]
						: p.key.semantics?.patternIdentity,
				),
				schemaHash: p.key.schemaHash,
				learnTarget: false,
			}));
			const sig = stableValueHash(events.map((e, i) => [e.tool, e.outcome, e.outputPaths, calls[i]!.key.resources]));
			if (peerSeen.has(sig)) return;
			peerSeen.add(sig);
			const next = store.predictAfterBatch(
				sessionID,
				events,
				turn.data.schemaHashes,
				policy,
				calls.map((p) => p.key.key),
				turn.data.patternIdentities,
			);
			await emit(turn, store, next, "pattern:peer:" + calls.map((p) => p.run.runID).join(","));
		},
	};

	const observe = async (event: AgentRuntimeEvents["actor_observed"]) => {
		const { settings, data, consumeInput, action, tool, concrete, output, order } = event;
		const schemaHash = action?.schemaHash ?? data.schemaHashes[tool];
		const key = consumeInput.turnID;
		let batch = turns.get(key);
		if (!batch) turns.set(key, (batch = new Map()));
		batch.set(order, {
			sessionID: consumeInput.sessionID,
			turnID: consumeInput.turnID,
			...eventData(
				tool,
				concrete,
				output,
				data.patternIdentities?.[tool] ?? action?.semantics?.patternIdentity,
			),
			schemaHash,
			learnTarget: data.tools.has(tool),
		});
		const turn = generators.get(event.startInput);
		const store = await resolveStore();
		if (actionSemantics.definition(tool)?.effect === "workspace_mutation") {
			if (turn) emittedByTurn.delete(turn);
			store.invalidateFiles(sessionID);
		}
		const policy = sourceSettings(settings);
		const contSignal = turn ? (turn.continuationSignal ?? turn.signal) : undefined;
		if (!turn || contSignal?.aborted || !settings.enabled || !policy.enabled) return;
		const ordered = [...batch.entries()].sort(([a], [b]) => a - b).map(([, v]) => v);
		const next = store.predictAfterBatch(
			sessionID,
			ordered,
			data.schemaHashes,
			policy,
			undefined,
			data.patternIdentities,
		);
		await emit(turn, store, next, "pattern:" + consumeInput.turnID + ":after");
	};

	const commitTurn = async (startInput: AgentStartInput, terminal?: boolean) => {
		const key = startInput.turnID;
		const batch = turns.get(key);
		turns.delete(key);
		if (terminal === undefined) return;
		const store = await resolveStore();
		if (batch?.size) {
			const ordered = [...batch.entries()].sort(([a], [b]) => a - b).map(([, v]) => v);
			store.observeBatch(ordered);
		}
		if (terminal) store.finishSession(startInput.sessionID);
	};

	return {
		source,
		connect: (runtime) =>
			runtime.subscribe({
				actor_observed: observe,
				turn_started: ({ startInput }) => {
					turns.delete(startInput.turnID);
				},
				turn_finished: ({ startInput, terminal }) => commitTurn(startInput, terminal),
				session_closed: async () => {
					(await resolveStore()).finishSession(sessionID);
				},
			}),
		dispose: async () => {
			turns.clear();
			(await resolveStore()).finishSession(sessionID);
		},
	};
}

function patternPredictionID(actionIdentity: string, parentActionID = "root"): string {
	return `pattern:${stableValueHash({ actionIdentity, parentActionID }).slice(0, PATTERN_ID_HASH_LENGTH)}`;
}

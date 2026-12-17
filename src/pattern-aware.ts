import { closeSync, openSync, readSync, statSync } from "node:fs";
import path from "node:path";
import type { ActionKey, ActionSemanticsRegistry } from "./action-semantics.ts";
import type { AgentRuntime, AgentRuntimeEvents, AgentStartInput } from "./agent-integration.ts";
import type { CallGenerator, CompletedCall, GeneratorTurn } from "./call-generators.ts";
import { DEFAULT_SPECULATIVE_CONFIG, settingsParser, speculativeConfig } from "./config-schema.ts";
import type { ToolSettlement } from "./execution-world.ts";
import { asRecord, BoundedRecencyMap, relativeFilesystemPath, slash, stableStringify, stableValueHash } from "./primitives.ts";
import { SourceRequestSuppressed, type SpeculativeActionSettings } from "./settlement.ts";

const PATTERN_ID_HASH_LENGTH = 16;

function isLikelyTextFile(target: string): boolean {
	if (!statSync(target, { throwIfNoEntry: false })?.isFile()) return false;
	const probeBytes = speculativeConfig().search.imageSniffBytes;
	let fd: number | undefined;
	try {
		fd = openSync(target, "r");
		const probe = Buffer.allocUnsafe(probeBytes);
		const bytes = readSync(fd, probe, 0, probeBytes, 0);
		return !probe.subarray(0, bytes).includes(0);
	} catch {
		return false;
	} finally {
		if (fd !== undefined) {
			try { closeSync(fd); } catch {}
		}
	}
}
const { defaults: patternAwareDefaults, parse: parsePatternSettings } = settingsParser(DEFAULT_SPECULATIVE_CONFIG.pattern);

export type PatternAwareSettings = Readonly<typeof patternAwareDefaults>;
export const PATTERN_AWARE_DEFAULTS: PatternAwareSettings = patternAwareDefaults;
export const patternAwareSettings = (value: unknown): PatternAwareSettings =>
	parsePatternSettings(asRecord(value), speculativeConfig().pattern);

export type PatternAwareEventInput = {
	readonly patternIdentity?: string;
	readonly sessionID: string;
	readonly turnID: string;
	readonly tool: string;
	readonly input: Record<string, unknown>;
	readonly outcome: "success" | "failure";
	readonly outputPaths?: ReadonlyArray<string>;
	readonly schemaHash?: string;
	readonly learnTarget?: boolean;
};
export type PatternAwareActionSemantics = {
	readonly actionKey: (tool: string, input: Readonly<Record<string, unknown>>, schemaHash?: string) => ActionKey | undefined;
	readonly coversInputs?: (speculative: ActionKey, actor: ActionKey) => boolean;
	readonly isObservation?: (tool: string) => boolean;
	readonly isMutation?: (tool: string) => boolean;
	readonly isFile?: (target: string) => boolean;
	readonly normalizePath?: (target: string) => string;
};
export type PatternAwareCandidate = {
	readonly type: "tool_call";
	readonly source: "pattern_aware";
	readonly tool: string;
	readonly input: Record<string, unknown>;
	readonly actionIdentity: string;
	readonly horizon: number;
	readonly latestHorizon: number;
	readonly inputCoverage?: boolean;
	readonly depth: 1;
};

export function patternAwareActionSemantics(
	registry: ActionSemanticsRegistry,
	cwd: string,
	isFile?: (target: string) => boolean,
): PatternAwareActionSemantics {
	cwd = path.resolve(cwd);
	return Object.freeze({
		actionKey: (tool, input, schemaHash) => registry.buildKey(tool, input, cwd, schemaHash),
		coversInputs: (speculative, actor) => {
			if (
				speculative.tool !== actor.tool ||
				speculative.semanticsEpoch !== actor.semanticsEpoch ||
				speculative.schemaHash !== actor.schemaHash ||
				speculative.executionFingerprint !== actor.executionFingerprint
			)
				return false;
			const def = registry.definition(speculative);
			return (
				def?.effect === "observation" &&
				(def.resourceScope === "content" || def.resourceScope === "entries") &&
				actor.resources.length > 0 &&
				actor.resources.every((resource) => speculative.resources.includes(resource))
			);
		},
		isObservation: (tool) => registry.definition(tool)?.effect === "observation",
		isMutation: (tool) => registry.definition(tool)?.effect === "workspace_mutation",
		...(isFile ? { isFile } : {}),
		normalizePath: (target) => slash(relativeFilesystemPath(cwd, path.resolve(cwd, target)) || target),
	});
}

type FileConsumer = { readonly key: string; readonly tool: string; readonly patternIdentity?: string; readonly schemaHash?: string; inputCoverage: boolean };
type SessionState = { lastOutputPaths: readonly string[]; readonly readFiles: Set<string> };

/** In-memory regular-file observation cache preheater: never launches mutations, shell commands, or recursive cascades. */
export class PatternAwareStore {
	private readonly consumers = new Map<string, FileConsumer>();
	private readonly sessions: BoundedRecencyMap<string, SessionState>;
	private readonly settings: PatternAwareSettings;
	private readonly actionSemantics?: PatternAwareActionSemantics;

	constructor(settings: PatternAwareSettings = PATTERN_AWARE_DEFAULTS, actionSemantics?: PatternAwareActionSemantics) {
		this.settings = settings;
		this.actionSemantics = actionSemantics && { ...actionSemantics };
		this.sessions = new BoundedRecencyMap(Math.max(1, speculativeConfig().prediction.sessions));
	}

	get patternCount(): number {
		return this.consumers.size;
	}
	observe(input: PatternAwareEventInput): void {
		this.observeBatch([input]);
	}
	observeBatch(inputs: readonly PatternAwareEventInput[]): void {
		if (!inputs.length) return;
		const sessionID = inputs[0]!.sessionID;
		let state = this.sessions.get(sessionID);
		if (!state) this.sessions.set(sessionID, (state = { lastOutputPaths: [], readFiles: new Set() }));
		const prevPaths = new Set(state.lastOutputPaths);
		const batchPaths = new Set<string>();
		for (const event of inputs) {
			if (this.actionSemantics?.isMutation?.(event.tool)) state.readFiles.clear();
			const rawPath = typeof event.input.path === "string" ? event.input.path : undefined;
			const targetPath = rawPath ? (this.actionSemantics?.normalizePath?.(rawPath) ?? slash(rawPath)) : undefined;
			const isObs = !this.actionSemantics?.isObservation || this.actionSemantics.isObservation(event.tool);
			if (targetPath && isObs) state.readFiles.add(targetPath);
			if (event.learnTarget !== false && targetPath && isObs && (prevPaths.has(targetPath) || batchPaths.has(targetPath))) {
				const hasExtra = Object.keys(event.input).some((k) => k !== "path");
				const bareCoverage = Boolean(this.actionSemantics?.coversInputs && (() => {
					const bare = this.actionSemantics!.actionKey(event.tool, { path: targetPath }, event.schemaHash);
					const full = this.actionSemantics!.actionKey(event.tool, event.input, event.schemaHash);
					return bare && full && this.actionSemantics!.coversInputs!(bare, full);
				})());
				if (!hasExtra || bareCoverage) {
					const key = event.patternIdentity ?? event.tool;
					const existing = this.consumers.get(key);
					if (existing) {
						if (bareCoverage) existing.inputCoverage = true;
					} else {
						this.consumers.set(key, {
							key, tool: event.tool, inputCoverage: bareCoverage,
							...(event.patternIdentity ? { patternIdentity: event.patternIdentity } : {}),
							...(event.schemaHash ? { schemaHash: event.schemaHash } : {}),
						});
					}
				}
			}
			for (const p of event.outputPaths ?? []) batchPaths.add(p);
		}
		state.lastOutputPaths = [...batchPaths];
	}
	invalidateFiles(sessionID: string): void {
		this.sessions.get(sessionID)?.readFiles.clear();
	}
	finishSession(sessionID: string): void {
		this.sessions.delete(sessionID);
	}
	predict(
		sessionID: string,
		schemas?: Readonly<Record<string, string>>,
		settings: PatternAwareSettings = this.settings,
		identities?: Readonly<Record<string, string>>,
	): PatternAwareCandidate[] {
		const state = this.sessions.get(sessionID);
		return state?.lastOutputPaths.length ? this.predictFiles(state.lastOutputPaths, state.readFiles, 0, schemas, settings, identities) : [];
	}
	predictAfterBatch(
		sessionID: string,
		events: readonly PatternAwareEventInput[],
		schemas?: Readonly<Record<string, string>>,
		settings: PatternAwareSettings = this.settings,
		visitedActions?: readonly string[],
		identities?: Readonly<Record<string, string>>,
	): PatternAwareCandidate[] {
		const paths = [...new Set(events.flatMap((event) => event.outputPaths ?? []))];
		return paths.length ? this.predictFiles(paths, this.sessions.get(sessionID)?.readFiles, 1, schemas, settings, identities, visitedActions) : [];
	}
	private predictFiles(
		outputPaths: readonly string[],
		readFiles: ReadonlySet<string> | undefined,
		horizon: number,
		schemas?: Readonly<Record<string, string>>,
		settings: PatternAwareSettings = this.settings,
		identities?: Readonly<Record<string, string>>,
		visitedActions?: readonly string[],
	): PatternAwareCandidate[] {
		if (!outputPaths.length || !this.consumers.size) return [];
		const limit = Math.max(1, settings.maxCandidates);
		const files = outputPaths.filter((p) => !readFiles?.has(p) && (!this.actionSemantics?.isFile || this.actionSemantics.isFile(p))).slice(0, limit);
		if (!files.length) return [];
		const visited = new Set(visitedActions);
		const byAction = new Map<string, PatternAwareCandidate>();
		for (const consumer of this.consumers.values()) {
			if (schemas && consumer.schemaHash && schemas[consumer.tool] && schemas[consumer.tool] !== consumer.schemaHash) continue;
			if (identities && consumer.patternIdentity && identities[consumer.tool] && identities[consumer.tool] !== consumer.patternIdentity) continue;
			for (const file of files) {
				const input = { path: file };
				const actionIdentity = this.actionSemantics?.actionKey(consumer.tool, input, schemas?.[consumer.tool])?.key ?? stableStringify({ tool: consumer.tool, input });
				if (visited.has(actionIdentity) || byAction.has(actionIdentity)) continue;
				byAction.set(actionIdentity, {
					type: "tool_call", source: "pattern_aware", tool: consumer.tool, input, actionIdentity,
					horizon, latestHorizon: horizon, depth: 1,
					...(consumer.inputCoverage ? { inputCoverage: true } : {}),
				});
				if (byAction.size >= limit) return [...byAction.values()];
			}
		}
		return [...byAction.values()];
	}
}

/** Extract bounded workspace-relative regular file paths cited in a tool's text output. */
export function extractOutputRegularFiles(output: unknown, input: Readonly<Record<string, unknown>>, resourceRoot: string): readonly string[] | undefined {
	const blocks = Array.isArray(asRecord(output)?.content) ? (asRecord(output)!.content as unknown[]) : undefined;
	if (!blocks) return undefined;
	const { maxValueCharacters, maxValueItems } = speculativeConfig().prediction;
	const root = path.resolve(resourceRoot);
	const base = path.resolve(root, typeof input.path === "string" ? input.path : ".");
	const baseIsFile = statSync(base, { throwIfNoEntry: false })?.isFile() ?? false;
	const baseDir = baseIsFile ? path.dirname(base) : base;
	const files = new Set<string>();
	const checked = new Set<string>();
	let remaining = maxValueCharacters;
	for (const block of blocks.slice(0, maxValueItems)) {
		const rec = asRecord(block);
		if (rec?.type !== "text" || typeof rec.text !== "string") continue;
		const text = rec.text.slice(0, remaining);
		remaining -= text.length;
		for (const raw of text.split(/\r?\n/)) {
			for (const token of raw.trim().split(/\s+/)) {
				const name = token.replace(/^["'`([{<]+|["'`)\]}>,;:]+$/g, "").split(":")[0];
				if (!name || name.length > maxValueCharacters || /[\x00-\x1f\x7f]/.test(name)) continue;
				if (/^(?:~|\\\\|\/\/)/.test(name) || (path.sep === "/" && name.includes("\\"))) continue;
				const target = baseIsFile && name === path.basename(base) ? base : path.resolve(baseDir, name);
				if (baseIsFile && target === base) continue;
				const relative = relativeFilesystemPath(root, target);
				if (!relative || checked.has(relative)) continue;
				checked.add(relative);
				if (isLikelyTextFile(target)) {
					files.add(slash(relative));
					if (files.size >= maxValueItems) return [...files];
				}
				if (checked.size >= maxValueItems) return files.size ? [...files] : undefined;
			}
		}
	}
	return files.size ? [...files] : undefined;
}

export interface PatternPlanSourceController {
	readonly source: CallGenerator;
	readonly connect: (runtime: AgentRuntime) => () => void;
	readonly dispose: () => Promise<void>;
}

export function createPatternPlanSource({
	sessionID, cwd, actionSemantics, store: providedStore,
}: {
	readonly sessionID: string;
	readonly cwd: string;
	readonly actionSemantics: ActionSemanticsRegistry;
	readonly store?: PatternAwareStore | Promise<PatternAwareStore>;
}): PatternPlanSourceController {
	cwd = path.resolve(cwd);
	const semantics = patternAwareActionSemantics(actionSemantics, cwd, (target) => statSync(path.resolve(cwd, target), { throwIfNoEntry: false })?.isFile() === true);
	const defaultStore = providedStore ? undefined : new PatternAwareStore(patternAwareSettings(undefined), semantics);
	const resolveStore = (): Promise<PatternAwareStore> => Promise.resolve(providedStore ?? defaultStore!);
	const turns = new Map<string, Map<number, PatternAwareEventInput>>();
	const generators = new WeakMap<AgentStartInput, GeneratorTurn>();
	const emittedByTurn = new WeakMap<GeneratorTurn, Set<string>>();
	const peerSignaturesByTurn = new WeakMap<GeneratorTurn, Set<string>>();
	const policyFor = (settings: SpeculativeActionSettings) => patternAwareSettings(settings.sourceConfig?.patternAware);
	const orderedBatch = (batch: Map<number, PatternAwareEventInput>) => [...batch.entries()].sort(([a], [b]) => a - b).map(([, v]) => v);
	const makeEvent = (
		turnID: string, tool: string, input: Readonly<Record<string, unknown>>, output: ToolSettlement | undefined,
		patternIdentity: string | undefined, schemaHash: string | undefined, learnTarget: boolean,
	): PatternAwareEventInput => {
		const outputPaths = extractOutputRegularFiles(output?.result, input, cwd);
		return {
			sessionID, turnID, tool, input: structuredClone(input), outcome: output?.isError ? "failure" : "success",
			...(patternIdentity ? { patternIdentity } : {}), ...(outputPaths ? { outputPaths } : {}), schemaHash, learnTarget,
		};
	};
	const emit = async (turn: GeneratorTurn, candidates: readonly PatternAwareCandidate[], group: string) => {
		let emitted = emittedByTurn.get(turn);
		if (!emitted) emittedByTurn.set(turn, (emitted = new Set()));
		const fresh = candidates.filter((c) => !emitted!.has(c.actionIdentity) && (emitted!.add(c.actionIdentity), true));
		if (!fresh.length) return;
		await Promise.all(fresh.map((c) => turn.issue({
			...c, group, source: "pattern_aware",
			id: `pattern:${stableValueHash({ actionIdentity: c.actionIdentity, parentActionID: group }).slice(0, PATTERN_ID_HASH_LENGTH)}`,
		})));
	};
	const source: CallGenerator = {
		async start(turn) {
			generators.set(turn.startInput, turn);
			const policy = policyFor(turn.settings);
			if (!turn.settings.enabled || !policy.enabled) return;
			await turn.request("pattern_aware", "proposal", turn.signal, async () => {
				const store = await resolveStore();
				if (turn.signal.aborted) return 0;
				const candidates = store.predict(sessionID, turn.data.schemaHashes, policy, turn.data.patternIdentities);
				if (!candidates.length)
					throw new SourceRequestSuppressed({ stage: "source", code: store.patternCount ? "no_foreground_match" : "pattern_pool_empty" });
				await emit(turn, candidates, "pattern:" + turn.startInput.turnID);
				return candidates.length;
			});
		},
		async peers(turn, peerSource, calls: readonly CompletedCall[]) {
			const policy = policyFor(turn.settings);
			if (
				(peerSource !== "actor_preview" && peerSource !== "self-speculation") ||
				!policy.enabled || !turn.settings.enabled || !calls.length ||
				calls.some((p) => (p.effect !== "observation" && !p.effectFree) || p.refuted?.aborted)
			)
				return;
			const contSignal = turn.continuationSignal ?? turn.signal;
			if (contSignal.aborted) return;
			const store = await resolveStore();
			if (contSignal.aborted || !store.patternCount) return;
			let peerSeen = peerSignaturesByTurn.get(turn);
			if (!peerSeen) peerSignaturesByTurn.set(turn, (peerSeen = new Set()));
			const events = calls.map((p) => makeEvent(
				turn.startInput.turnID, p.key.tool, p.key.input, p.output,
				turn.data.patternIdentities?.[p.key.tool] ?? p.key.semantics?.patternIdentity, p.key.schemaHash, false,
			));
			const sig = stableValueHash(events.map((e, i) => [e.tool, e.outcome, e.outputPaths, calls[i]!.key.resources]));
			if (peerSeen.has(sig)) return;
			peerSeen.add(sig);
			const next = store.predictAfterBatch(sessionID, events, turn.data.schemaHashes, policy, calls.map((p) => p.key.key), turn.data.patternIdentities);
			await emit(turn, next, "pattern:peer:" + calls.map((p) => p.run.runID).join(","));
		},
	};
	return {
		source,
		connect: (runtime) => runtime.subscribe({
			actor_observed: async (event: AgentRuntimeEvents["actor_observed"]) => {
				const { settings, data, consumeInput, action, tool, concrete, output, order } = event;
				const policy = policyFor(settings);
				const turn = generators.get(event.startInput);
				const isMutation = actionSemantics.definition(tool)?.effect === "workspace_mutation";
				if (!settings.enabled || !policy.enabled) {
					if (isMutation) {
						if (turn) emittedByTurn.delete(turn);
						(await resolveStore()).invalidateFiles(sessionID);
					}
					return;
				}
				let batch = turns.get(consumeInput.turnID);
				if (!batch) turns.set(consumeInput.turnID, (batch = new Map()));
				batch.set(order, makeEvent(
					consumeInput.turnID, tool, concrete, output,
					data.patternIdentities?.[tool] ?? action?.semantics?.patternIdentity,
					action?.schemaHash ?? data.schemaHashes[tool], data.tools.has(tool),
				));
				const store = await resolveStore();
				if (isMutation) {
					if (turn) emittedByTurn.delete(turn);
					store.invalidateFiles(sessionID);
				}
				const contSignal = turn ? (turn.continuationSignal ?? turn.signal) : undefined;
				if (!turn || contSignal?.aborted) return;
				await emit(turn, store.predictAfterBatch(sessionID, orderedBatch(batch), data.schemaHashes, policy, undefined, data.patternIdentities), "pattern:" + consumeInput.turnID + ":after");
			},
			turn_started: ({ startInput }) => { turns.delete(startInput.turnID); },
			turn_finished: async ({ startInput, terminal }) => {
				const batch = turns.get(startInput.turnID);
				turns.delete(startInput.turnID);
				if (terminal === undefined) return;
				const store = await resolveStore();
				if (batch?.size) store.observeBatch(orderedBatch(batch));
				if (terminal) store.finishSession(startInput.sessionID);
			},
			session_closed: async () => { (await resolveStore()).finishSession(sessionID); },
		}),
		dispose: async () => { turns.clear(); (await resolveStore()).finishSession(sessionID); },
	};
}

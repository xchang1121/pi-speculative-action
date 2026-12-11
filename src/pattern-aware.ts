import { statSync } from "node:fs";
import path from "node:path";
import type { ActionKey, ActionSemanticsRegistry } from "./action-semantics.ts";
import { DEFAULT_SPECULATIVE_CONFIG, settingsParser, speculativeConfig } from "./config-schema.ts";
import {
	asRecord,
	BoundedRecencyMap,
	relativeFilesystemPath,
	sha256Digest,
	slash,
	stableStringify,
} from "./primitives.ts";
import type { PredictionSettlement } from "./settlement.ts";

const RULE_ID_HASH_RANGE = Object.freeze({ start: 7, end: 23 });

const { defaults: patternAwareDefaults, parse: parsePatternSettings } = settingsParser(
	DEFAULT_SPECULATIVE_CONFIG.pattern,
);

export type PatternAwareSettings = Readonly<typeof patternAwareDefaults>;
export const PATTERN_AWARE_DEFAULTS: PatternAwareSettings = patternAwareDefaults;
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
	readonly patternID: string;
	readonly actionIdentity: string;
	readonly supportingPatternIDs: ReadonlyArray<string>;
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
		normalizePath: (target) => normalizeResourcePath(target, cwd),
	});
}

export const patternAwareSettings = (value: unknown): PatternAwareSettings =>
	parsePatternSettings(asRecord(value), speculativeConfig().pattern);

const eventSignature = (e: Pick<PatternAwareEventInput, "tool" | "patternIdentity" | "outcome">): string =>
	stableStringify({ t: e.patternIdentity ?? e.tool, o: e.outcome });

const ruleKey = (sourceSig: string, consumerKey: string): string =>
	`path:${sha256Digest(`${sourceSig}\0${consumerKey}`).slice(RULE_ID_HASH_RANGE.start, RULE_ID_HASH_RANGE.end)}`;

type FileConsumer = {
	readonly key: string;
	readonly tool: string;
	readonly patternIdentity?: string;
	readonly schemaHash?: string;
	inputCoverage: boolean;
};

type SessionState = {
	lastEvent?: PatternAwareEventInput;
	readonly readFiles: Set<string>;
};

/**
 * In-memory regular-file observation cache preheater.
 * Learns observation tools that consume output-cited regular files into shared input cache;
 * never launches mutations, shell commands, or multi-step recursive cascades.
 */
export class PatternAwareStore {
	private readonly consumers = new Map<string, FileConsumer>();
	private readonly feedback = new Map<string, { hits: number; misses: number }>();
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
		if (!state) this.sessions.set(sessionID, (state = { readFiles: new Set() }));

		for (const event of inputs) {
			if (this.actionSemantics?.isMutation?.(event.tool)) state.readFiles.clear();
			const rawPath = typeof event.input.path === "string" ? event.input.path : undefined;
			const targetPath = rawPath ? (this.actionSemantics?.normalizePath?.(rawPath) ?? slash(rawPath)) : undefined;
			const isObs = !this.actionSemantics?.isObservation || this.actionSemantics.isObservation(event.tool);
			if (targetPath && isObs) state.readFiles.add(targetPath);

			const prev = state.lastEvent;
			if (event.learnTarget !== false && prev && targetPath && isObs && prev.outputPaths?.includes(targetPath)) {
				const hasExtra = Object.keys(event.input).some((k) => k !== "path");
				const bareCoverage =
					hasExtra &&
					Boolean(
						this.actionSemantics?.coversInputs &&
							(() => {
								const bare = this.actionSemantics!.actionKey(event.tool, { path: targetPath }, event.schemaHash);
								const full = this.actionSemantics!.actionKey(event.tool, event.input, event.schemaHash);
								return bare && full && this.actionSemantics!.coversInputs!(bare, full);
							})(),
					);
				if (!hasExtra || bareCoverage) {
					const key = event.patternIdentity ?? event.tool;
					const existing = this.consumers.get(key);
					if (existing) {
						if (bareCoverage) existing.inputCoverage = true;
					} else {
						this.consumers.set(key, {
							key,
							tool: event.tool,
							...(event.patternIdentity ? { patternIdentity: event.patternIdentity } : {}),
							...(event.schemaHash ? { schemaHash: event.schemaHash } : {}),
							inputCoverage: bareCoverage,
						});
					}
					const id = ruleKey(eventSignature(prev), key);
					const stat = this.feedback.get(id);
					if (stat && stat.hits === 0 && stat.misses > 0) stat.misses = 0;
				}
			}
			state.lastEvent = event;
		}
	}

	invalidateFiles(sessionID: string): void {
		this.sessions.get(sessionID)?.readFiles.clear();
	}

	finishSession(sessionID: string): void {
		this.sessions.delete(sessionID);
	}

	settled(patternID: string, settlement: PredictionSettlement, served?: boolean): void {
		if (settlement.observation !== "observed") return;
		let stat = this.feedback.get(patternID);
		if (!stat) this.feedback.set(patternID, (stat = { hits: 0, misses: 0 }));
		if (served === true || settlement.match.matched) stat.hits++;
		else stat.misses++;
	}

	predict(
		sessionID: string,
		schemas?: Readonly<Record<string, string>>,
		settings: PatternAwareSettings = this.settings,
		identities?: Readonly<Record<string, string>>,
	): PatternAwareCandidate[] {
		const state = this.sessions.get(sessionID);
		return state?.lastEvent
			? this.predictAfter(state.lastEvent, state.readFiles, 0, schemas, settings, identities)
			: [];
	}

	predictAfterBatch(
		sessionID: string,
		events: readonly PatternAwareEventInput[],
		schemas?: Readonly<Record<string, string>>,
		settings: PatternAwareSettings = this.settings,
		visitedActions?: readonly string[],
		identities?: Readonly<Record<string, string>>,
	): PatternAwareCandidate[] {
		const last = events.at(-1);
		return last
			? this.predictAfter(last, this.sessions.get(sessionID)?.readFiles, 1, schemas, settings, identities, visitedActions)
			: [];
	}

	private predictAfter(
		last: PatternAwareEventInput,
		readFiles: ReadonlySet<string> | undefined,
		horizon: number,
		schemas?: Readonly<Record<string, string>>,
		settings: PatternAwareSettings = this.settings,
		identities?: Readonly<Record<string, string>>,
		visitedActions?: readonly string[],
	): PatternAwareCandidate[] {
		if (!last.outputPaths?.length || !this.consumers.size) return [];
		const limit = Math.max(1, settings.maxCandidates);
		const files = last.outputPaths
			.filter((p) => !readFiles?.has(p) && (!this.actionSemantics?.isFile || this.actionSemantics.isFile(p)))
			.slice(0, limit);
		if (!files.length) return [];

		const sourceSig = eventSignature(last);
		const visited = new Set(visitedActions);
		const byAction = new Map<string, PatternAwareCandidate>();
		for (const consumer of this.consumers.values()) {
			if (schemas && consumer.schemaHash && schemas[consumer.tool] && schemas[consumer.tool] !== consumer.schemaHash)
				continue;
			if (
				identities &&
				consumer.patternIdentity &&
				identities[consumer.tool] &&
				identities[consumer.tool] !== consumer.patternIdentity
			)
				continue;
			const id = ruleKey(sourceSig, consumer.key);
			const stat = this.feedback.get(id);
			if (stat && stat.hits === 0 && stat.misses > 0) continue;
			for (const file of files) {
				const input = { path: file };
				const actionIdentity =
					this.actionSemantics?.actionKey(consumer.tool, input, schemas?.[consumer.tool])?.key ??
					stableStringify({ tool: consumer.tool, input });
				if (visited.has(actionIdentity) || byAction.has(actionIdentity)) continue;
				byAction.set(actionIdentity, {
					type: "tool_call",
					source: "pattern_aware",
					tool: consumer.tool,
					input,
					patternID: id,
					actionIdentity,
					supportingPatternIDs: [id],
					horizon,
					latestHorizon: horizon,
					...(consumer.inputCoverage ? { inputCoverage: true } : {}),
					depth: 1,
				});
				if (byAction.size >= limit) return [...byAction.values()];
			}
		}
		return [...byAction.values()];
	}
}

/** Extract bounded workspace-relative regular file paths cited in a tool's text output. */
export function extractOutputRegularFiles(
	output: unknown,
	input: Readonly<Record<string, unknown>>,
	resourceRoot: string,
): readonly string[] | undefined {
	const record = asRecord(output);
	const blocks = Array.isArray(record?.content) ? record.content : undefined;
	if (!blocks) return undefined;
	const { maxValueCharacters, maxValueItems } = speculativeConfig().prediction;
	const root = path.resolve(resourceRoot);
	const base = path.resolve(root, typeof input.path === "string" ? input.path : ".");
	const baseIsFile = statSync(base, { throwIfNoEntry: false })?.isFile() ?? false;
	const baseDir = baseIsFile ? path.dirname(base) : base;
	const files = new Set<string>();
	let remaining = maxValueCharacters;

	for (const block of blocks.slice(0, maxValueItems)) {
		if (block?.type !== "text" || typeof block.text !== "string") continue;
		const text = block.text.slice(0, remaining);
		remaining -= text.length;
		for (const raw of text.split(/\r?\n/)) {
			for (const token of raw.trim().split(/\s+/)) {
				const cleaned = token.replace(/^["'`([{<]+|["'`)\]}>,;:]+$/g, "");
				const name = cleaned.split(":")[0];
				if (!name || name.length > maxValueCharacters || /[\x00-\x1f\x7f]/.test(name)) continue;
				if (/^(?:~|\\\\|\/\/)/.test(name) || (path.sep === "/" && name.includes("\\"))) continue;
				const target = baseIsFile && name === path.basename(base) ? base : path.resolve(baseDir, name);
				if (baseIsFile && target === base) continue;
				const relative = relativeFilesystemPath(root, target);
				if (!relative || !statSync(target, { throwIfNoEntry: false })?.isFile()) continue;
				files.add(slash(relative));
				if (files.size >= maxValueItems) return [...files];
			}
		}
	}
	return files.size ? [...files] : undefined;
}

function normalizeResourcePath(value: string, resourceRoot?: string): string {
	if (!resourceRoot) return slash(value);
	const relative = relativeFilesystemPath(path.resolve(resourceRoot), path.resolve(resourceRoot, value));
	return slash(relative || value);
}

import type { ActionEffect, ActionKey } from "./action-semantics.ts";
import type { AgentStartInput, AgentStateData } from "./agent-integration.ts";
import type { ExecutionSession, SpeculativeRun } from "./execution-session.ts";
import type { ToolSettlement } from "./execution-world.ts";
import type {
	MaterializedSpeculativeCandidate,
	RuntimeTurnContext,
	SourceRequestKind,
} from "./settlement.ts";

export interface GeneratedCall {
	readonly key: ActionKey;
	readonly input?: Readonly<Record<string, unknown>>;
	readonly callID?: string;
	readonly effect: ActionEffect;
	readonly run: SpeculativeRun<ToolSettlement>;
	readonly refuted?: AbortSignal;
}
export interface CompletedCall extends GeneratedCall {
	readonly output: ToolSettlement;
	readonly effectFree?: boolean;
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
export interface ProposalBranch {
	issue(
		prediction: Prediction,
		options?: {
			readonly signal?: AbortSignal;
			readonly reuse?: (
				after: string | undefined,
				current: Promise<GeneratedCall | undefined>,
			) => Promise<GeneratedCall | undefined> | undefined;
		},
	): Promise<GeneratedCall | undefined>;
}
/** Private to the generators and their learning/telemetry; only concrete calls cross the session. */
export interface GeneratorTurn extends RuntimeTurnContext<AgentStartInput, AgentStateData> {
	readonly signal: AbortSignal;
	/** Stays active through the next turn so validated depth>=1 continuations are not aborted at turn_end. */
	readonly continuationSignal?: AbortSignal;
	/** Per-continuation signal aborted immediately when this turn finishes with a different executed batch. */
	continuationSignalFor?(contKey: string): AbortSignal;
	readonly session: ExecutionSession<ToolSettlement>;
	issue(
		prediction: Prediction,
		options?: { after?: string; previousWrite?: string; signal?: AbortSignal },
	): Promise<GeneratedCall | undefined>;
	branch(options?: {
		readonly after?: string;
		readonly chainReads?: boolean;
		readonly writeMode?: "non_observation" | "mutation";
		readonly signal?: AbortSignal;
	}): ProposalBranch;
	peers(source: string, calls: readonly CompletedCall[]): void;
	request(
		source: string,
		kind: SourceRequestKind,
		signal: AbortSignal,
		produce: (signal: AbortSignal, report: (tokens: number) => void) => Promise<number>,
	): Promise<void>;
}
export interface CallGenerator {
	start(turn: GeneratorTurn): void | Promise<void>;
	peers?(turn: GeneratorTurn, source: string, calls: readonly CompletedCall[]): void | Promise<void>;
}

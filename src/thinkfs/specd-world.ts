import { appendFileSync, lstatSync, mkdirSync, realpathSync } from "node:fs";
import path from "node:path";
import type { AgentToolResult, AgentToolUpdateCallback } from "@earendil-works/pi-agent-core";
import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import type { SpeculativeAgentExecutionWorld } from "../agent-execution-world.ts";
import { effectCommitFailure, registerExecutionWorld, type ToolSettlement, type WorldBranch, type WorldCheckpoint } from "../execution-world.ts";
import { canonicalGrepGlob, PI_ACTION_SEMANTICS, resolvePiToolPath, type ActionSemanticsDefinition } from "../action-semantics.ts";
import { speculativeConfig } from "../config-schema.ts";
import { waitForCompletion } from "../runtime-lifecycle.ts";
import { relativeFilesystemPath } from "../primitives.ts";
import { observerSetupCommand, resolveSpecdPackage, resolveSpecdSocket, specdDataDirectory, type SpecdPackage } from "./specd-package.ts";
import { createPiToolDefinitions, piToolErrorSettlement } from "../pi-tool-invocation.ts";
import { cause, type ResourceValidation, zeroValidationMetrics } from "../settlement.ts";
import { type OnDiverged, SpecdClient, type SpecdCommand, SpecdError, type SpecdRunId, type SpecdRunResult, type SpecdStatistics, type SpecdTool } from "./specd-client.ts";
import { toolchainMounts } from "./toolchain.ts";

export const SPECD_WORLD_ID = "specd";

/** Only specd restores the Actor's original spelling after a canonical mutation. Other tools
 * still need the spelling in their action key, because their cached receipts quote it. */
export function specdSemantics(tool: string): ActionSemanticsDefinition | undefined {
	const definition = PI_ACTION_SEMANTICS.definition(tool);
	if (!definition || !WRITING_TOOLS.has(tool)) return;
	return {
		...definition, epoch: `specd.${tool}`,
		canonicalize(input, cwd) {
			const action = definition.canonicalize(input, cwd);
			return action && { ...action, input: { ...action.input, path: action.resources[0] } };
		},
	};
}

/** specd speculates commands and Pi's file tools, and serves the Actor's call of either from a speculation (Execute). */
export const SPECD_SPECULATION_TOOLS: readonly string[] = ["bash", "read", "grep", "find", "ls", "write", "edit"];
/** File tools specd runs itself (see nativeTool). */
const NATIVE_TOOLS = new Set(["read", "ls", "grep", "find", "write", "edit"]);
/** File tools that write: one specd leaves to Pi needs the session detached while it runs (see SpecdWorkspace.outside). */
const WRITING_TOOLS = new Set(["write", "edit"]);
/** Tools whose path defaults to the working directory (Pi's `path || "."`). */
const SEARCH_TOOLS = new Set(["ls", "grep", "find"]);
/** The tools that run ripgrep and fd. */
const SEARCHES = new Set(["grep", "find"]);
/** Names above the workspace that make specd refuse every grep and find (they change what ripgrep and fd skip). */
const SEARCH_CONTROLS = [".git", ".gitignore", ".ignore", ".rgignore", ".fdignore"];
/** specd's refusals of a grep or find that hold for every such call in the session. */
const SESSION_REFUSALS = /is not installed|above the workspace|runs on a mounted tree|shared view/;

/** The directories above `dir`, nearest first. */
function above(dir: string): string[] {
	const result: string[] = [];
	for (let current = dir, parent = path.dirname(current); parent !== current; current = parent, parent = path.dirname(current)) result.push(parent);
	return result;
}
/** While specd is unreachable, how often an Actor call tries to reconnect. */
const RECONNECT_MS = 10_000;
/** How long Execute waits for started speculations to reach specd. */
const ANNOUNCE_WAIT_MS = 1_000;
const SHELL_ENV = [
	"PATH", "LANG", "LC_ALL", "TERM",
	"CARGO_HOME", "RUSTUP_HOME", "CARGO_NET_OFFLINE",
	"GOPATH", "GOMODCACHE", "GOTOOLCHAIN", "GOPROXY",
	"VIRTUAL_ENV", "CONDA_PREFIX", "npm_config_offline", "COREPACK_ENABLE_DOWNLOAD_PROMPT",
	"PYTHONDONTWRITEBYTECODE", "SSL_CERT_FILE", "SSL_CERT_DIR",
];
/** specd refuses timeouts over a day, which Pi accepts (drafters predict milliseconds as seconds): cap them alike for speculation and Actor. */
const MAX_TIMEOUT_MS = 86_400_000;

export interface SpecdToolSettings {
	readonly autoResizeImages: boolean;
	readonly shellPath?: string;
	readonly commandPrefix?: string;
	readonly context: () => ExtensionContext;
}

export interface SpecdWorkspaceOptions {
	/** Pin an endpoint for an explicitly managed workspace. Otherwise use package discovery. */
	readonly socket?: string;
	readonly shell?: readonly string[];
	readonly cwd: string;
	/** JSONL diagnostics. */
	readonly eventsFile: string;
	/** A detached session with unpublished work whose workspace changed since: publish it by default. */
	readonly onDiverged?: OnDiverged;
	readonly env?: NodeJS.ProcessEnv;
	/** While specd is unreachable, how often to try it again (default RECONNECT_MS). */
	readonly reconnectMs?: number;
}

/** A speculation: specd numbers runs afresh in each Open of the session, so a run is its Open and its number. */
export interface SpecdRun { readonly open: number; readonly id: SpecdRunId; }
const runKey = (run: SpecdRun) => `${run.open}:${run.id}`;

type ExecOptions = { readonly onData: (data: Buffer) => void; readonly signal?: AbortSignal; readonly timeout?: number; readonly env?: NodeJS.ProcessEnv };

/**
 * The Pi session's specd session (thinkspec.v2; specd's docs/interface.md). Predicted calls are speculated; the
 * Actor's Bash and file tools go through Execute, which specd serves from a speculation whose result holds, else runs
 * on the session's state. Which speculation serves, adoption and how long results are kept are specd's. The real
 * directory changes only on flush(), or around a file tool specd leaves to Pi (see outside).
 *
 * Losing specd: closing a connection makes specd publish and detach the session, so after a lost connection the next
 * call reconnects and reattaches. While specd cannot be reached at all the workspace is degraded: the Actor's tools
 * run directly in the real directory, nothing is speculated, and every Actor call after RECONNECT_MS tries specd
 * again. The call that was in flight when the connection broke fails; an Actor command's outcome is then unknown and
 * it is never rerun.
 */
export class SpecdWorkspace {
	readonly cwd: string;
	readonly stats = { forks: 0, switches: 0, rejected: 0, actorCalls: 0, flushes: 0, outside: 0 };
	private client!: SpecdClient;
	private closing?: Promise<void>;
	private openConflict?: SpecdError;
	private readonly socket?: string;
	private readonly shell?: readonly string[];
	private latest?: SpecdStatistics;
	private replay = false;
	private localPackage?: SpecdPackage;
	private discovery?: Promise<SpecdPackage | undefined>;
	private readonly timing = { forkUs: 0, execUs: 0, sealUs: 0, diffUs: 0 };
	private readonly serve = { waitUs: 0, decideUs: 0, replayUs: 0 };
	private computeMs = 0;
	private opening = false;
	private readonly eventsFile: string;
	private readonly onDiverged: OnDiverged;
	private readonly env: NodeJS.ProcessEnv;
	private readonly reconnectMs: number;
	private ready?: Promise<void>;
	private closed = false;
	private session = "";
	/** Opens of the session so far (see SpecdRun). */
	private opens = 0;
	/** Whether specd may run grep and find (see searches). */
	private searchable?: boolean;
	/** Speculations started but not yet sent to specd, which Execute could not see yet. */
	private readonly unannounced = new Set<Promise<void>>();
	/**
	 * The speculations Execute served to each recent Actor call (the runtime asks when the call settles): every one the
	 * result counts for (served_run_ids), since equivalent speculations merge into one execution.
	 */
	private readonly servedCalls = new Map<string, ReadonlySet<string>>();
	/** A result specd handed out but could not apply (LOST), reported where the Actor could not be told: the next Actor call or flush reports it. */
	private lost?: string;
	/** An Actor call may have changed the session since the last flush. */
	private dirty = false;
	/**
	 * Every change of the session's state this client caused, in order: the speculations whose result an Actor call
	 * took (see SpecdRun), or undefined for any other change (an Actor call specd ran, a write specd left to Pi, a
	 * reopen). See holds.
	 */
	private readonly changes: (ReadonlySet<string> | undefined)[] = [];
	/** Actor calls on the session (Execute, or Pi's on the published workspace); see alone. */
	private readonly running = new Set<Promise<unknown>>();
	/** A file tool specd leaves to Pi is writing the real directory with the session detached (see outside). */
	private exclusive?: Promise<void>;
	private callbacks?: { users: number; ready: Promise<void>; finish: () => void; reopened: Promise<void> };
	private readonly releases = new Set<Promise<void>>();
	private unavailable?: string;
	private retryAt = 0;

	constructor(options: SpecdWorkspaceOptions) {
		this.cwd = realpathSync(options.cwd);
		this.socket = options.socket;
		this.shell = options.shell;
		this.eventsFile = options.eventsFile;
		this.env = options.env ?? process.env;
		const policy = this.env.PI_SPEC_SPECD_ON_DIVERGED;
		this.onDiverged = options.onDiverged ?? (policy === "refuse" || policy === "discard" ? policy : "publish");
		this.reconnectMs = options.reconnectMs ?? RECONNECT_MS;
	}

	/**
	 * Whether specd runs grep and find for this session. It refuses them all when ripgrep or fd would read an ignore
	 * file or repository above the workspace, or cannot run: those calls stay Pi's and are not speculated.
	 */
	get searches(): boolean {
		this.searchable ??= !above(this.cwd).some(dir => SEARCH_CONTROLS.some(name => lstatSync(path.join(dir, name), { throwIfNoEntry: false })));
		return this.searchable;
	}

	/** The call specd runs itself, if any (see nativeTool). */
	native(tool: string, args: unknown): SpecdTool | undefined {
		if (SEARCHES.has(tool) && !this.searches) return undefined;
		return nativeTool(tool, args, this.cwd);
	}

	/** Whether specd serves the Actor's call of `tool` with `args` (bash and native file tools, while specd is reachable). */
	serves(tool: string, args: unknown): boolean {
		return !this.closed && !this.unavailable && (tool === "bash" || this.native(tool, args) !== undefined);
	}

	/** Note specd's refusal of a native call: one that would refuse every grep and find stops asking for them. */
	refused(tool: string, error: unknown): void {
		if (!SEARCHES.has(tool) || !SESSION_REFUSALS.test((error as Error).message)) return;
		this.searchable = false;
		this.event("searches_refused", { tool, message: (error as Error).message });
	}

	/** Why specd cannot be used right now (the Actor then works in the real directory), or undefined. */
	get degraded(): string | undefined { return this.unavailable; }

	/** Open once, including concurrent preparation, and back off after an unavailable daemon. */
	prepare(): Promise<void> {
		if (this.closed) return Promise.resolve();
		if (this.ready && !this.opening && (this.unavailable ? Date.now() >= this.retryAt : this.client?.failure)) {
			this.event("reconnect", { reason: this.unavailable ?? this.client.failure?.message });
			this.ready = undefined;
		}
		return this.ready ??= this.open(true);
	}

	/** Discovery is optional for an already running daemon. Never hold up Open on hashing or getcap. */
	async refreshPackage(pkg?: SpecdPackage): Promise<void> {
		const discovery = pkg ? Promise.resolve(pkg) : resolveSpecdPackage({ env: this.env }).catch(() => undefined);
		this.discovery = discovery;
		const result = await discovery;
		if (this.discovery === discovery) this.localPackage = result;
	}

	/** Drain and detach before restarting the shared daemon. Reconnect even if the restart was refused. */
	async reconnect(restart?: () => Promise<unknown>): Promise<void> {
		await this.ready;
		await this.alone(async () => {
			if (this.closed) throw new Error("specd workspace closed");
			if (this.session && !this.unavailable && !this.client.failure) {
				await Promise.all(this.releases);
				await this.publish();
				const lost = await this.client.close(this.session, false);
				if (lost) this.lost ??= lost;
			}
			// A concurrent prepare, statistics or shutdown must wait for the new Open.
			const ready = Promise.withResolvers<void>();
			this.ready = ready.promise;
			this.opening = true;
			try {
				await this.client?.dispose();
				this.session = "";
				this.latest = undefined;
				this.replay = false;
				this.servedCalls.clear();
				this.unavailable = undefined;
				this.openConflict = undefined;
				this.retryAt = 0;
				await restart?.();
			} finally {
				await this.open(true).finally(ready.resolve);
			}
		});
	}

	private async open(connect = false): Promise<void> {
		this.opening = true;
		const started = performance.now();
		try {
			if (connect) {
				try { mkdirSync(path.dirname(this.eventsFile), { recursive: true, mode: 0o700 }); } catch { /* Optional diagnostics. */ }
				this.client?.reset();
				this.client = new SpecdClient(this.socket ?? await resolveSpecdSocket(this.env));
				void this.refreshPackage();
			}
			const env = Object.fromEntries(SHELL_ENV.flatMap(name => this.env[name] ? [[name, this.env[name]!]] : []));
			const info = await this.client.open({
				workspace: this.cwd, mounts: toolchainMounts(this.env.PATH ?? "", [this.cwd, specdDataDirectory(this.env)], this.env.HOME, this.env),
				env, shell: this.shell, network: this.env.PI_SPEC_SPECD_NETWORK !== "0", onDiverged: this.onDiverged,
			});
			this.session = info.session;
			this.replay = info.replay;
			this.opens++;
			this.changes.push(undefined);
			this.unavailable = undefined;
			this.openConflict = undefined;
			this.event("prepared", { ms: performance.now() - started, reattached: info.reattached, replay: info.replay });
		} catch (error) {
			this.client?.reset();
			// A live owner or unresolved divergence must not be bypassed by writing the real tree.
			this.openConflict = error instanceof SpecdError && (error.code === "busy" || error.code === "diverged") ? error : undefined;
			this.unavailable = error instanceof Error ? error.message : String(error);
			this.retryAt = Date.now() + this.reconnectMs;
			this.event("degraded", { ms: performance.now() - started, reason: this.unavailable });
		} finally { this.opening = false; }
	}

	/** Speculation needs specd; the Actor can do without it. */
	async available(): Promise<void> {
		await this.prepare();
		while (this.exclusive) await this.exclusive;
		if (this.closed) throw new Error("specd workspace closed");
		if (this.unavailable) throw new Error(`specd is unavailable: ${this.unavailable}`);
	}

	/** An Actor tool call. Reports an unreported LOST instead. */
	async actor<Value>(execute: (waitMs: number) => Promise<Value>): Promise<Value> {
		await this.prepare();
		this.stats.actorCalls++;
		const queued = performance.now();
		while (this.exclusive) await this.exclusive;
		if (this.closed) throw new Error("specd workspace closed");
		if (this.openConflict) throw this.openConflict;
		this.report();
		return execute(performance.now() - queued);
	}

	/** The Actor's call through Execute: specd hands it a speculation's result when one holds, else runs it. */
	async actorExecute(command: string | SpecdTool, cwd: string, options: ExecOptions, callID: string): Promise<{ exitCode: number | null }> {
		// A speculation the runtime started for this call reaches specd moments later: let Execute find it.
		this.servedCalls.delete(callID);
		const announcing = performance.now();
		if (this.unannounced.size) await waitForCompletion(Promise.all(this.unannounced), options.signal, ANNOUNCE_WAIT_MS);
		while (this.exclusive) await this.exclusive;
		const announceMs = performance.now() - announcing, open = this.opens;
		const run = await this.track(this.run("execute", command, cwd, options));
		const served = run.served ? new Set(run.servedRunIds.map(id => runKey({ open, id }))) : undefined;
		if (served) {
			this.servedCalls.set(callID, served);
			if (this.servedCalls.size > 64) this.servedCalls.delete(this.servedCalls.keys().next().value!);
			if (run.writes.length) this.stats.switches++;
			this.event("served", { call: callID, run: run.runId, ...(run.producerRunId !== run.runId ? { producer: run.producerRunId } : {}),
				...(run.servedRunIds.length > 1 ? { counts: run.servedRunIds } : {}), reuse: run.reuse, announceMs, serve: run.serve, ...(run.rejected ? { rejected: run.rejected } : {}) });
		} else this.event("unserved", { call: callID, run: run.runId, announceMs, ...(run.rejected ? { rejected: run.rejected } : {}) });
		if (run.rejected) this.stats.rejected += run.rejected.length;
		if (run.writes.length) { this.dirty = true; this.changes.push(served); }
		return { exitCode: exitCode(run) };
	}

	/**
	 * The Actor's file tool `tool`, which specd runs natively through Execute (serving a matching speculation). Throws
	 * SpecdError "unsupported" when specd leaves the call to the caller; nothing ran then.
	 */
	async actorTool(tool: SpecdTool, callID: string, signal: AbortSignal | undefined, given?: string): Promise<ToolSettlement> {
		const stdout: Buffer[] = [];
		await this.actorExecute(tool, ".", { onData: data => stdout.push(data), ...(signal ? { signal } : {}) }, callID);
		return nativeSettlement(tool, stdout, given);
	}

	/**
	 * A file tool call specd leaves to Pi (docs/interface.md, UNSUPPORTED), run by `execute` on the real directory.
	 * One that reads the workspace runs after a flush, so it sees the session's state. One that writes into it runs
	 * with the session detached: flush, close without removing the session, run, and open again (specd then starts
	 * from the real directory; the speculations running are lost). It runs alone: no Actor call or speculation is on
	 * the session meanwhile. A call whose target is outside the workspace just runs.
	 */
	async outside<Value>(tool: string, args: unknown, execute: () => Promise<Value>): Promise<Value> {
		this.stats.outside++;
		if (!targetsWorkspace(tool, args, this.cwd)) return execute();
		if (!WRITING_TOOLS.has(tool)) return this.track((async () => { await this.publish(); this.report(); return execute(); })());
		return this.detached(execute);
	}

	/** Opaque SDK callbacks can write anywhere. Detach once for the entire parallel batch:
	 * one callback can depend on another, so they must be allowed to run together. */
	async callback<Value>(execute: () => Promise<Value>): Promise<Value> {
		await this.prepare();
		if (this.closed) throw new Error("specd workspace closed");
		if (this.openConflict) throw this.openConflict;
		if (this.unavailable) return execute();
		if (!this.callbacks) {
			const ready = Promise.withResolvers<void>(), drained = Promise.withResolvers<void>();
			const reopened = this.detached(() => {
				ready.resolve();
				return drained.promise;
			});
			void reopened.catch(ready.reject);
			this.callbacks = { users: 0, ready: ready.promise, finish: drained.resolve, reopened };
		}
		const batch = this.callbacks;
		batch.users++;
		try {
			await batch.ready;
			return await execute();
		} finally {
			if (--batch.users === 0) {
				this.callbacks = undefined;
				batch.finish();
				await batch.reopened;
			}
		}
	}

	private detached<Value>(execute: () => Promise<Value>): Promise<Value> {
		return this.alone(async () => {
			await this.publish();
			this.report();
			const lost = await this.client.close(this.session, false);
			try {
				if (lost) { this.lost ??= lost; this.report(); }
				return await execute();
			} finally { await this.open(); }
		});
	}

	/** Where the session's changes are now; see holds. */
	get changed(): number { return this.changes.length; }

	/**
	 * Whether a speculation that started when the session's changes were at `since` (see changed) can still be
	 * expected to serve: nothing changed the session since, except Actor calls served by the runs it follows
	 * (`after`, its chain). specd decides at Execute; this tells the runtime when a new prediction of the same call
	 * should run afresh instead of joining a result that likely no longer holds.
	 */
	holds(since: number, after: ReadonlySet<string>): boolean {
		return this.changes.slice(since).every(change => change !== undefined && [...change].some(run => after.has(run)));
	}

	/** A speculation starts: call the result once specd has its request (or it failed). */
	announcing(): () => void {
		const { promise: announced, resolve: announce } = Promise.withResolvers<void>();
		this.unannounced.add(announced);
		return () => { announce(); this.unannounced.delete(announced); };
	}

	/** The speculations Execute served to Actor call `callID`, if any. */
	served(callID: string): ReadonlySet<string> | undefined { return this.servedCalls.get(callID); }

	/** One speculative call, on the session's state or on the result of speculation `after`. */
	async speculate(command: string | SpecdTool, cwd: string, after: SpecdRun | undefined, options: ExecOptions, announced = this.announcing()): Promise<{ exitCode: number | null; run: SpecdRunResult; ref: SpecdRun }> {
		let open: number;
		try {
			await this.available();
			open = this.opens;
			if (after && after.open !== open) throw new Error("the parent speculation belongs to an earlier specd session");
		} catch (error) { announced(); throw error; }
		const run = await this.run("speculate", command, cwd, options, after?.id, announced);
		this.stats.forks++;
		return { exitCode: exitCode(run), run, ref: { open, id: run.runId } };
	}

	/** A speculation will not be needed: a hint, specd keeps or drops results itself. */
	release(run: SpecdRun): void {
		if (this.closed || this.unavailable || this.opening || run.open !== this.opens || this.exclusive) return;
		const release = this.client.release(this.session, run.id).then(() => this.event("released", { run: run.id }), (error: unknown) => {
			if (!(error instanceof SpecdError && error.code === "not_found")) this.event("release_failed", { run: run.id, error: String(error) });
		});
		this.releases.add(release);
		void release.then(() => this.releases.delete(release));
	}

	/** The latest daemon snapshot plus run timings accumulated by this Pi workspace. */
	get metrics() {
		return this.latest && { ...this.latest, replay: this.replay, computeMs: this.computeMs,
			timing: { ...this.timing }, serve: { ...this.serve } };
	}

	async statistics(): Promise<SpecdStatistics | undefined> {
		if (!this.ready || this.closed) return;
		await this.ready;
		if (this.unavailable || this.client.failure) return;
		const result = await this.client.stats(this.session).catch(() => undefined);
		if (result) this.latest = result;
		return result;
	}

	diagnostics() {
		if (this.degraded) return { state: "unavailable" as const,
			detail: `specd unavailable (${this.degraded}). ${this.openConflict ? "Workspace access paused." : "Pi runs tools directly."}` };
		const metrics = this.metrics;
		const version = this.localPackage?.manifest?.version;
		const observer = this.localPackage?.observerCandidate;
		const hint = this.session && !this.replay && observer && !this.localPackage?.observer
			? ` Read-set observer inactive; run: ${observerSetupCommand(observer)} (or npm run setup:specd) then /speculative-action restart.` : "";
		const mode = `specd${version ? " " + version : ""} ${this.session ? "connected" : "connecting"}, ` +
			`${metrics ? "priority=" + metrics.priority + ", " : ""}replay=${this.replay ? "on" : "off"}.`;
		return {
			state: this.session ? "ready" as const : "registered" as const,
			metrics,
			detail: mode + (metrics
				? ` ${metrics.speculations} speculations, ${metrics.merged} merged, ${metrics.served} served (${metrics.nearServed} near), ${metrics.actorRuns} Actor runs, ${metrics.stale} stale. ` +
					`Subprocess reuse in Actor runs ${metrics.reused} (${metrics.reusedMs} ms), in speculations ${metrics.reusedInSpeculations} (${metrics.reusedInSpeculationsMs} ms). ` +
					`Compute ${metrics.computeMs} ms. Phases in µs, fork ${metrics.timing.forkUs}, exec ${metrics.timing.execUs}, seal ${metrics.timing.sealUs}, diff ${metrics.timing.diffUs}. ` +
					`Serve time in µs, wait ${metrics.serve.waitUs}, decide ${metrics.serve.decideUs}, replay ${metrics.serve.replayUs}.`
				: "") + hint,
		};
	}

	/**
	 * Task end: publish the session's state to the real directory. An unreported LOST does not stop it; `lost` reports
	 * it instead, and counts as reported.
	 */
	async flush(): Promise<{ readonly merged: boolean; readonly ms: number; readonly lost?: string }> {
		if (!this.ready || this.closed) return { merged: false, ms: 0 };
		await this.ready;
		if (!this.unavailable && this.client.failure) await this.prepare();
		if (this.unavailable || this.client.failure) {
			if (this.dirty) throw new Error("specd disconnected before publication could be confirmed");
			return { merged: false, ms: 0 };
		}
		return this.alone(async () => {
			const started = performance.now(), merged = this.dirty;
			await this.publish();
			const ms = performance.now() - started, lost = this.take();
			if (merged) this.event("flush", { ms, stats: this.stats });
			if (lost) this.event("flush_lost", { error: lost });
			return { merged, ms, ...(lost ? { lost } : {}) };
		});
	}

	/** Publish, then detach: the session's state stays, so the next Pi session in this directory reattaches fast. */
	close(): Promise<void> {
		return this.closing ??= this.shutdown();
	}

	private async shutdown(): Promise<void> {
		if (!this.ready) { this.closed = true; return; }
		const releases = [...this.releases];
		try {
			await this.ready;
			if (this.unavailable || this.client.failure) { this.closed = true; this.event("closed", { stats: this.stats, degraded: this.unavailable ?? this.client.failure?.message }); return; }
			await this.alone(async () => {
				this.closed = true;
				await Promise.all(releases);
				await this.publish();
				this.latest = await this.client.stats(this.session).catch(() => undefined) ?? this.latest;
				const lost = await this.client.close(this.session, false) ?? this.take();
				if (lost) this.event("close_lost", { error: lost });
				this.event("closed", { stats: this.stats, specd: this.metrics });
			});
		} catch (error) { this.event("close_failed", { error: error instanceof Error ? error.message : String(error) }); }
		finally { this.closed = true; await Promise.all(this.releases); await this.client?.dispose(); }
	}

	event(type: string, data: Record<string, unknown> = {}): void {
		try { appendFileSync(this.eventsFile, JSON.stringify({ time: Date.now(), type, ...data }, (_, value) => typeof value === "bigint" ? String(value) : value) + "\n", { mode: 0o600 }); } catch { /* Diagnostics only. */ }
	}

	/** Publish the session's state. A LOST specd reports instead is recorded for the Actor, and the flush repeated. */
	private async publish(): Promise<void> {
		try { await this.client.flush(this.session); }
		catch (error) {
			if (!(error instanceof SpecdError && error.code === "lost")) throw error;
			this.event("specd_lost", { error: error.message });
			this.lost ??= error.message;
			await this.client.flush(this.session);
		}
		this.dirty = false;
		this.stats.flushes++;
	}

	/** An Actor call on the session, which a call that detaches it waits for (see alone). */
	private track<Value>(call: Promise<Value>): Promise<Value> {
		this.running.add(call);
		const done = () => this.running.delete(call);
		void call.then(done, done);
		return call;
	}

	/** Run `operation` with no Actor call or speculation starting on the session meanwhile, after those running. */
	private async alone<Value>(operation: () => Promise<Value>): Promise<Value> {
		while (this.exclusive) await this.exclusive;
		const { promise, resolve } = Promise.withResolvers<void>();
		this.exclusive = promise;
		try {
			await Promise.allSettled([...this.running]);
			return await operation();
		} finally { this.exclusive = undefined; resolve(); }
	}

	private async run(kind: "execute" | "speculate", command: string | SpecdTool, cwd: string, options: ExecOptions, after?: SpecdRunId, announced?: () => void): Promise<SpecdRunResult> {
		let pending: Promise<SpecdRunResult>;
		const started = performance.now();
		try {
			let resolvedCwd = path.resolve(this.cwd, cwd);
			let relative = relativeFilesystemPath(this.cwd, resolvedCwd);
			if (relative === undefined) {
				try { resolvedCwd = realpathSync(resolvedCwd); } catch {}
				relative = relativeFilesystemPath(this.cwd, resolvedCwd);
			}
			if (relative === undefined) throw new Error(`specd runs commands inside ${this.cwd}, not in ${cwd}`);
			const request: SpecdCommand = typeof command === "string"
				? { command, cwd: relative, timeoutMs: options.timeout && options.timeout > 0 ? Math.min(Math.round(options.timeout * 1000), MAX_TIMEOUT_MS) : 0 }
				: { command: "", tool: command };
			const handlers = {
				onOutput: (data: Buffer, stderr: boolean) => {
					if (typeof command === "string" || !stderr) options.onData(data);
				},
			};
			this.event("exec_start", { kind, ...(typeof command === "string" ? { tool: "bash" } : { tool: command.name, path: command.path }) });
			pending = kind === "execute" ? this.client.execute(this.session, request, handlers, options.signal)
				: this.client.speculate(this.session, request, after, handlers, options.signal);
		} finally { announced?.(); } // The request is on its way: an Execute sent after it finds it.
		let run: SpecdRunResult;
		try { run = await pending; }
		catch (error) {
			if (kind === "execute" && (!(error instanceof SpecdError) || error.code === "unknown_outcome")) {
				// Cancellation and an uncertain outcome can both leave partial changes.
				this.changes.push(undefined);
				this.dirty = true;
			}
			this.event("exec_failed", { kind, ms: performance.now() - started, error: error instanceof Error ? error.message : String(error) });
			if (options.signal?.aborted) throw new Error("aborted");
			if (error instanceof SpecdError && error.code === "unsupported") throw error; // nothing ran: the caller runs it
			// A missing parent only invalidates its chain. A missing session requires a new
			// Open before the next call. Never replay the Actor's request automatically.
			if (error instanceof SpecdError && error.code === "not_found" && after === undefined) {
				this.unavailable = error.message;
				this.retryAt = 0;
			}
			if (kind === "execute" && error instanceof SpecdError && error.code === "lost")
				throw new Error(lostMessage(error.message, "This command did not run. Check the workspace before trying again."));
			if (kind === "execute" && error instanceof SpecdError && error.code === "unknown_outcome")
				throw new Error(`specd could not confirm how this command ended. Check the workspace before running it again. (${error.message})`);
			if (kind === "execute" && this.client.failure)
				throw new Error(`The connection to specd was lost while this command ran, so how it ended is unknown. Check the workspace before running it again. (${this.client.failure.message})`);
			throw error;
		}
		// A served Execute replays the producer's compute time. Count its serve phases separately.
		if (!run.served && run.producerRunId === run.runId) {
			this.computeMs += run.computeMs;
			for (const key of Object.keys(this.timing) as (keyof typeof this.timing)[]) this.timing[key] += run.timing[key];
		}
		if (run.serve) for (const key of Object.keys(this.serve) as (keyof typeof this.serve)[]) this.serve[key] += run.serve[key];
		this.event("exec_end", { kind, run: run.runId, ...run, ms: performance.now() - started });
		if (run.termination !== "exited") {
			if (kind === "execute") { this.dirty = true; this.changes.push(undefined); }
			if (run.termination === "stopped") throw new Error("aborted");
			if (run.termination === "timed_out") throw new Error(`timeout:${options.timeout}`);
			throw new Error(`specd command ended with ${run.termination}${run.signal ? " " + run.signal : ""}`);
		}
		return run;
	}

	/** The unreported LOST, as the Actor should read it, now reported. */
	private take(): string | undefined {
		const lost = this.lost;
		this.lost = undefined;
		return lost === undefined ? undefined : lostMessage(lost, "Check the workspace before continuing.");
	}

	/** Throw the unreported LOST, once. */
	private report(): void {
		const lost = this.take();
		if (lost) throw new Error(lost);
	}
}

const lostMessage = (reason: string, advice: string) =>
	`specd could not apply an earlier tool result. Its changes may be missing. ${advice} (${reason})`;

const exitCode = (run: SpecdRunResult) => run.termination === "exited" ? run.exitCode ?? 0 : null;

/** specd left a native file tool to the caller (a link out of the workspace, an image, ...): nothing ran. */
const unsupported = (error: unknown) => error instanceof SpecdError && error.code === "unsupported";

/** Whether a file tool's target, as Pi resolves it, is in the workspace (an unknown target counts as in it). */
function targetsWorkspace(tool: string, args: unknown, cwd: string): boolean {
	const given = (args as { path?: unknown } | undefined)?.path || (SEARCH_TOOLS.has(tool) ? "." : undefined);
	if (typeof given !== "string" || !given) return true;
	return relativeFilesystemPath(cwd, resolvePiToolPath(given, cwd)) !== undefined;
}

/** A read Pi would retry under another name when the given one is missing (macOS screenshot names, NFD). */
const READ_VARIANTS = /[^\x00-\x7f]|'| (?:AM|PM)\./i;
/** Images: Pi's read attaches (and may resize) them; specd refuses them, so do not ask. */
const IMAGES = /\.(?:png|jpe?g|gif|webp)$/i;

/**
 * The call to Pi's file tool `tool` as specd runs it natively, or undefined when the client runs it: other tools,
 * targets outside the workspace (home paths included), images, and reads Pi would retry under another name. The path
 * is resolved as Pi's tools resolve it. Speculation and the Actor build it alike, so Execute matches them.
 */
export function nativeTool(tool: string, args: unknown, cwd: string): SpecdTool | undefined {
	if (!NATIVE_TOOLS.has(tool) || typeof args !== "object" || args === null || Array.isArray(args)) return undefined;
	const given = (args as { path?: unknown }).path || (SEARCH_TOOLS.has(tool) ? "." : undefined);
	if (typeof given !== "string" || !given) return undefined;
	if (tool === "read" && (READ_VARIANTS.test(given) || IMAGES.test(given))) return undefined;
	if ((tool === "grep" || tool === "find") && !searchable(tool, args as Record<string, unknown>, cwd)) return undefined;
	const shown = path.resolve(resolvePiToolPath(given, cwd)), relative = relativeFilesystemPath(cwd, shown);
	if (relative === undefined) return undefined;
	const target = relative.split(path.sep).join("/");
	const normalized = sameArguments(tool, args as Record<string, unknown>);
	if (!SEARCH_TOOLS.has(tool)) normalized.path = target || ".";
	if (tool === "grep" && typeof normalized.glob === "string") normalized.glob = canonicalGrepGlob(normalized.glob);
	return { name: tool, args: JSON.stringify(normalized), path: target, shown };
}

/** The arguments Pi's tools default, where giving the default and leaving it out show the same. */
function searchToolDefaults(tool: string): Readonly<Record<string, unknown>> | undefined {
	const { readOffset, grepLimit, findLimit, lsLimit } = speculativeConfig().search;
	if (tool === "read") return { offset: readOffset };
	if (tool === "grep") return { ignoreCase: false, literal: false, context: 0, limit: grepLimit };
	if (tool === "find") return { limit: findLimit };
	if (tool === "ls") return { limit: lsLimit };
	return undefined;
}

/**
 * One spelling of a call's arguments. A speculation's come canonicalized (defaults filled in, the path relative), the
 * Actor's as the model wrote them, and specd serves a call only to equal arguments: drop the defaults, and a search's
 * path, which specd takes from the resolved one (read, write and edit quote theirs).
 */
function sameArguments(tool: string, args: Record<string, unknown>): Record<string, unknown> {
	const defaults = searchToolDefaults(tool);
	return Object.fromEntries(Object.entries(args).filter(([name, value]) =>
		value !== defaults?.[name] && !(name === "path" && SEARCH_TOOLS.has(tool))));
}

/** Whether specd runs this grep or find as Pi would; the arguments it refuses are left to Pi without asking. */
function searchable(tool: string, args: Record<string, unknown>, cwd: string): boolean {
	const optional = (value: unknown, valid: (value: number) => boolean) => value === undefined || value === null || (typeof value === "number" && valid(value));
	if (typeof args.pattern !== "string") return false;
	if (tool === "find") return optional(args.limit, limit => Number.isSafeInteger(limit) && limit >= 1) && !args.pattern.startsWith("/");
	// ripgrep matches a glob with a slash from its working directory, which specd sets to the workspace root.
	if (args.glob && (typeof args.glob !== "string" || (args.glob.includes("/") && path.resolve(process.cwd()) !== path.resolve(cwd)))) return false;
	return optional(args.limit, Number.isFinite) && optional(args.context, context => context <= 0 || (Number.isSafeInteger(context) && context <= 1e6));
}

/** A native file tool's stdout as Pi's settlement; an error result is what Pi's tool would have thrown. */
function nativeSettlement(tool: SpecdTool, stdout: readonly Buffer[], given?: string): ToolSettlement {
	const parsed = JSON.parse(Buffer.concat(stdout).toString("utf8")) as { content: AgentToolResult<unknown>["content"]; details?: unknown; isError?: boolean };
	// Pi quotes the original spelling in mutation receipts and the two patch headers. Never
	// rewrite arbitrary file contents, diff bodies, or paths in OS errors.
	if (given && given !== tool.path && WRITING_TOOLS.has(tool.name)) {
		for (const part of parsed.content) {
			if (part.type !== "text") continue;
			for (const prefix of [" in ", " to ", "file: ", " of "]) {
				const needle = prefix + tool.path;
				if (!part.text.includes(needle)) continue;
				part.text = part.text.replace(needle, () => prefix + given);
				break;
			}
		}
		const details = parsed.details as { patch?: string } | undefined;
		const header = (name: string) => `--- ${name}\n+++ ${name}\n`;
		if (details?.patch?.startsWith(header(tool.path)))
			details.patch = header(given) + details.patch.slice(header(tool.path).length);
	}
	if (!parsed.isError) return { result: { content: parsed.content, details: parsed.details ?? undefined }, isError: false };
	const text = parsed.content.map(part => part.type === "text" ? part.text : "").join("");
	return piToolErrorSettlement(tool.name, new Error(text));
}

function bashTool(cwd: string, settings: SpecdToolSettings, exec: (command: string, cwd: string, options: ExecOptions) => Promise<{ exitCode: number | null }>) {
	return createPiToolDefinitions(cwd, { bash: {
		operations: { exec },
		...(settings.shellPath ? { shellPath: settings.shellPath } : {}),
		...(settings.commandPrefix ? { commandPrefix: settings.commandPrefix } : {}),
	} }).get("bash")!;
}

/** Pi's own tool `tool`, on the real directory. */
function piTool(cwd: string, settings: SpecdToolSettings, tool: string, callID: string, args: unknown, signal: AbortSignal | undefined, onUpdate: AgentToolUpdateCallback<unknown> | undefined): Promise<AgentToolResult<unknown>> {
	const definition = createPiToolDefinitions(cwd, { read: { autoResizeImages: settings.autoResizeImages }, bash: {
		...(settings.shellPath ? { shellPath: settings.shellPath } : {}), ...(settings.commandPrefix ? { commandPrefix: settings.commandPrefix } : {}),
	} }).get(tool);
	if (!definition) throw new Error(`cannot run tool ${tool}`);
	return definition.execute(callID, args as never, signal, onUpdate as never, settings.context()) as Promise<AgentToolResult<unknown>>;
}

/** The Actor's tool call on specd: Bash and native file tools through Execute, the file tool calls specd leaves to Pi on the real directory. */
export function createSpecdActorTool(workspace: SpecdWorkspace, settings: SpecdToolSettings, tool: string) {
	return (callID: string, args: unknown, signal: AbortSignal | undefined, onUpdate: AgentToolUpdateCallback<unknown> | undefined): Promise<AgentToolResult<unknown>> =>
		workspace.actor(async waitMs => {
			// specd is unreachable: work in the real directory, as Pi does without ThinkProcess.
			if (workspace.degraded) return piTool(workspace.cwd, settings, tool, callID, args, signal, onUpdate);
			if (tool === "bash")
				return bashTool(workspace.cwd, settings, (command, cwd, options) => workspace.actorExecute(command, cwd, options, callID))
					.execute(callID, args as never, signal, onUpdate as never, settings.context()) as Promise<AgentToolResult<unknown>>;
			const native = workspace.native(tool, args);
			if (native) {
				const started = performance.now();
				let settlement: ToolSettlement | undefined;
				try { settlement = await workspace.actorTool(native, callID, signal, (args as { path?: string }).path); }
				catch (error) { if (!unsupported(error)) throw error; workspace.refused(tool, error); }
				workspace.event("actor_tool", { tool, waitMs, ms: performance.now() - started, native: settlement ? true : "unsupported", ...(workspace.served(callID) !== undefined ? { served: true } : {}) });
				if (settlement?.isError) throw new Error((settlement.result.content[0] as { text: string }).text);
				if (settlement) return settlement.result;
			}
			const started = performance.now();
			try { return await workspace.outside(tool, args, () => piTool(workspace.cwd, settings, tool, callID, args, signal, onUpdate)); }
			finally { workspace.event("actor_tool", { tool, waitMs, ms: performance.now() - started, outside: true }); }
		});
}

/**
 * Speculation on specd: every speculated call is one specd serves to the Actor through Execute (bash and native file
 * tools); a chained one runs on its parent's result. Results are adopted by specd at Execute, never by the runtime.
 */
export function createSpecdExecutionWorld(workspace: SpecdWorkspace, settings: SpecdToolSettings): SpeculativeAgentExecutionWorld {
	/** Each speculation's run, and the runs of its chain (see SpecdWorkspace.holds). */
	const runs = new WeakMap<WorldCheckpoint, { readonly run: SpecdRun; readonly chain: ReadonlySet<string> }>();
	let lineage = 0;
	const world: SpeculativeAgentExecutionWorld = {
		id: SPECD_WORLD_ID,
		scope: "runtime",
		isolation: "runtime_sandbox",
		speculation: {
			capabilities: "all",
			tools: SPECD_SPECULATION_TOOLS,
			servesActor: (tool, args) => workspace.serves(tool, args),
			servedActor: (callID) => workspace.served(callID) !== undefined,
			fingerprint: () => SPECD_WORLD_ID,
			prepare: () => workspace.prepare(),
			acceptsCheckpoint: (checkpoint) => checkpoint.backend === SPECD_WORLD_ID && runs.has(checkpoint),
			diagnostics: async ({ refresh }) => {
				if (refresh) {
					await workspace.prepare();
					await Promise.all([workspace.statistics(), workspace.refreshPackage()]);
				}
				return workspace.diagnostics();
			},
			execute: async (context) => {
				const began = performance.now(), tool = context.toolName;
				const native = tool === "bash" ? undefined : workspace.native(tool, context.args);
				if (tool !== "bash" && !native) throw new Error(`specd does not run this ${tool} call: the Actor's call goes to Pi`);
				const chained = context.parentCheckpoint ? runs.get(context.parentCheckpoint) : undefined;
				if (context.parentCheckpoint && !chained) throw new Error("specd parent checkpoint is unknown");
				const parent = chained?.run, since = workspace.changed;
				// From here until specd has the request, the Actor's Execute waits for it (see SpecdWorkspace.actorExecute).
				let announced: (() => void) | undefined = workspace.announcing();
				let speculated: Awaited<ReturnType<SpecdWorkspace["speculate"]>> | undefined;
				let output!: ToolSettlement;
				try {
					context.signal.throwIfAborted();
					if (native) {
						const stdout: Buffer[] = [];
						try { speculated = await workspace.speculate(native, ".", parent, { onData: data => stdout.push(data), signal: context.signal }, announced); }
						catch (error) { if (unsupported(error)) workspace.refused(tool, error); throw error; }
						finally { announced = undefined; }
						output = nativeSettlement(native, stdout, (context.args as { path?: string }).path);
					} else {
						// Pi's bash tool reports a failed run as the command's error: a speculation that did not run is no result.
						let failure: { readonly error: unknown } | undefined;
						const definition = bashTool(workspace.cwd, settings, async (command, cwd, options) => {
							const pending = workspace.speculate(command, cwd, parent, options, announced);
							announced = undefined;
							try { speculated = await pending; }
							catch (error) { failure = { error }; throw error; }
							return speculated;
						});
						try { output = { result: await definition.execute(context.callID, context.args as never, context.signal, undefined, settings.context()) as AgentToolResult<unknown>, isError: false }; }
						catch (error) { context.signal.throwIfAborted(); if (failure) throw failure.error; output = piToolErrorSettlement(tool, error); }
					}
					context.signal.throwIfAborted();
					if (!speculated) throw new Error("specd speculation produced no run");
				} catch (error) {
					if (speculated) workspace.release(speculated.ref);
					throw error;
				} finally { announced?.(); }
				const { run, ref } = speculated;
				workspace.event("speculated", { tool, ...(native ? { native: true } : {}), run: run.runId, parent: parent?.id, writes: run.writes.length, ignored: run.ignored.length,
					isError: output.isError, ms: performance.now() - began, timing: run.timing, readSetComplete: run.readSetComplete });
				const checkpoint: WorldCheckpoint = Object.freeze({ backend: SPECD_WORLD_ID, id: runKey(ref), lineage: String(++lineage), depth: 0 });
				const chain = new Set(chained ? [...chained.chain, runKey(chained.run)] : []);
				runs.set(checkpoint, { run: ref, chain });
				return branch(output, context.action, run, ref, checkpoint, () => workspace.serves(tool, context.args) && workspace.holds(since, chain));
			},
		},
		dispose: () => workspace.close(),
	};

	return registerExecutionWorld(world, {
		operations: ["speculation"],
		verify: async ({ cwd }) => {
			if (path.resolve(cwd) !== workspace.cwd && realpathSync(cwd) !== workspace.cwd) throw new Error("specd workspace mismatch");
			await workspace.available();
			return { fingerprint: SPECD_WORLD_ID, externalEffects: "excluded" };
		},
	});

	function branch(output: ToolSettlement, action: Parameters<NonNullable<WorldBranch<ToolSettlement>["reconstruct"]>>[0]["action"], run: SpecdRunResult, ref: SpecdRun,
		checkpoint: WorldCheckpoint, holds: () => boolean): WorldBranch<ToolSettlement> {
		let released = false;
		return {
			// What serving it changes: a run that touched only ignored caches leaves the session as it was. The runtime
			// retires running speculations these paths may affect.
			output, backend: SPECD_WORLD_ID, capturedBytes: 0, checkpoint,
			resources: run.writes.length ? Object.freeze([...run.writes, ...run.ignored].map(changed => path.join(workspace.cwd, changed))) : Object.freeze([]),
			executionMetrics: Object.freeze({}),
			compatibility: Object.freeze({ status: "compatible" as const, backend: SPECD_WORLD_ID, executionFingerprint: action.executionFingerprint }),
			// specd decides at Execute whether the result holds. Another prediction of the call shares it while it is
			// likely to (see SpecdWorkspace.holds), and runs afresh once the session moved under it.
			validate: async (): Promise<ResourceValidation> => holds()
				? { status: "valid", metrics: zeroValidationMetrics() }
				: { status: "indeterminate", cause: cause("freshness", "specd_session_moved", "the session changed since this speculation started, or specd no longer serves the call"), metrics: zeroValidationMetrics() },
			// Only specd adopts a result, when it serves the Actor's call (Execute; see servesActor). A call it does not
			// serve (specd unreachable, or it stopped running grep and find) goes to the Actor's tool instead.
			commit: async () => {
				const reason = "specd adopts speculations only by serving the Actor's call";
				throw effectCommitFailure(new Error(reason), "recoverable", undefined, cause("commit", "specd_serves_through_execute", reason));
			},
			servedTo: (callID) => workspace.served(callID)?.has(runKey(ref)) ?? false,
			dispose: () => {
				if (released) return;
				released = true;
				workspace.release(ref);
			},
		};
	}
}

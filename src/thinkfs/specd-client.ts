import http2 from "node:http2";
import net from "node:net";

/**
 * Client of specd's public interface (`thinkspec.v2.Specd`, gRPC over a Unix socket; see specd's docs/interface.md).
 * Hand-written protobuf and gRPC framing keep the package free of runtime dependencies; only the messages of
 * `specd.proto` are covered.
 */

export const ON_DIVERGED = { refuse: 0, publish: 1, discard: 2 } as const;
export type OnDiverged = keyof typeof ON_DIVERGED;

export const WORKTREES = { auto: 0, fuse: 1, native: 2 } as const;
/** Use a bigint for a wire id outside JS's exact integer range. */
export type SpecdRunId = number | bigint;

export interface SpecdOpenRequest {
	readonly workspace: string;
	readonly mounts?: readonly string[];
	readonly env?: Readonly<Record<string, string>>;
	readonly network?: boolean;
	readonly maxSpeculations?: number;
	readonly onDiverged?: OnDiverged;
	readonly shadow?: boolean;
	readonly shell?: readonly string[];
	readonly worktree?: keyof typeof WORKTREES;
	readonly readOnly?: boolean;
	readonly protected?: readonly string[];
	readonly shadowFiles?: boolean;
}

export interface SpecdSessionInfo { readonly session: string; readonly reattached: boolean; readonly replay: boolean; }

export interface SpecdRefreshRequest {
	readonly nativeWrite?: SpecdRunId;
	readonly observed?: readonly SpecdRunId[];
}

export interface SpecdRefreshReply {
	readonly changed: boolean;
	readonly captureMs: number;
	/** Older daemons omit this field. Fall back to changed. */
	readonly contentChanged: boolean;
	readonly nativeConfirmed: boolean;
	readonly stale: readonly SpecdRunId[];
}

/** A bash command (the -c argument of /usr/bin/bash, its cwd relative to the workspace root, a timeout, 0: none), or a file tool. */
export interface SpecdCommand { readonly command: string; readonly cwd?: string; readonly timeoutMs?: number; readonly tool?: SpecdTool; }
/**
 * One of Pi's file tools (read, ls, grep, find, write, edit) for specd to run itself instead of a command. Its stdout
 * is Pi's tool result as JSON ({ content, details, isError }); specd refuses with "unsupported" what the caller must
 * run itself.
 */
export interface SpecdTool {
	readonly name: string;
	/** The call's arguments, as JSON. */
	readonly args: string;
	/** The target, relative to the workspace root ("" for the root). */
	readonly path: string;
	/** The target as Pi's messages show it: absolute, in the real directory. */
	readonly shown: string;
}

export const TERMINATIONS = ["unspecified", "exited", "signaled", "timed_out", "output_limit", "stopped", "task_limit"] as const;
export type SpecdTermination = typeof TERMINATIONS[number];

export interface SpecdRunResult {
	readonly runId: SpecdRunId;
	readonly termination: SpecdTermination;
	readonly exitCode?: number;
	readonly signal?: number;
	readonly truncated: boolean;
	/** Execute: a speculation served the call (`runId` is that speculation's). */
	readonly served?: true;
	// Diagnostics only (specd's `Details`).
	/** Changed paths that count as results, and changed caches, relative to the workspace root. */
	readonly writes: readonly string[];
	readonly ignored: readonly string[];
	readonly timing: { readonly forkUs: number; readonly execUs: number; readonly sealUs: number; readonly diffUs: number };
	/** specd knows everything the run read. */
	readonly readSetComplete: boolean;
	/** Execute, served: waiting for the speculation, deciding it holds, and replaying its output, in microseconds. */
	readonly serve?: { readonly waitUs: number; readonly decideUs: number; readonly replayUs: number };
	/** Execute: speculations of the call that could not serve it, and why. */
	readonly rejected?: readonly { readonly runId: SpecdRunId; readonly reason: string }[];
	/** How the result was reused ("unspecified" from an older specd). */
	readonly reuse: SpecdReuse;
	/** Milliseconds the call's own computation took: the serving speculation's run, or this run. */
	readonly computeMs: number;
	/** Milliseconds the replayed sub-processes took in their recorded runs. */
	readonly reusedMs: number;
	/** The run that executed and produced this result (another speculation, or an Actor call, when this one merged into it). */
	readonly producerRunId: SpecdRunId;
	/** Execute, served: every speculation this result counts as a hit for (`runId` is one of them). */
	readonly servedRunIds: readonly SpecdRunId[];
	readonly declined: boolean;
	readonly declineReason: string;
}

export const REUSES = ["unspecified", "not_reused", "exact", "near", "subprocess"] as const;
export type SpecdReuse = typeof REUSES[number];
export const PRIORITIES = ["unspecified", "off", "nice", "cgroup"] as const;

export interface SpecdExecHandlers {
	readonly onRunId?: (runId: SpecdRunId) => void;
	readonly onOutput?: (data: Buffer, stderr: boolean) => void;
}

/** Counters since the session was opened in this daemon, for diagnostics. */
export interface SpecdStatistics {
	readonly speculations: number;
	/** Execute calls a speculation served, those a near speculation served, and the call's own speculations stopped then. */
	readonly served: number; readonly nearServed: number; readonly stopped: number;
	/** Execute calls specd ran itself. */
	readonly actorRuns: number;
	readonly pointerMoves: number; readonly merges: number; readonly outputOnly: number;
	readonly rejected: number; readonly stale: number;
	/** Kept results dropped to stay within the session's limit, and results handed out but not applied (LOST). */
	readonly evicted: number; readonly lost: number;
	readonly observed: number; readonly unobserved: number;
	/** File tools specd ran itself (speculated or for the Actor). */
	readonly toolCalls: number;
	readonly captures: number; readonly reopens: number; readonly discarded: number;
	/** Sub-process reuse ([experimental.reuse]): served sub-processes, the speculation time they saved, and why others ran. */
	readonly reused: number; readonly reusedMs: number; readonly reusedOutput: number; readonly reuseHookUs: number;
	readonly reuseStale: number; readonly reuseNoisy: number; readonly reuseRefused: number; readonly reuseGone: number;
	readonly reuseFailed: number; readonly reuseRejected: number; readonly reuseUnavailable: number;
	readonly reuseUnstable: number; readonly reuseTmp: number; readonly reuseNetwork: number;
	readonly reuseRecorded: number; readonly reuseEligible: number;
	/** Gauges, now: kept results, FUSE mounts in use (every session), the data directory's bytes, and this session's garbage collections. */
	readonly keptResults: number; readonly mountsInUse: number; readonly storageBytes: number; readonly garbageCollections: number;
	/** Speculations merged into an equivalent one instead of running, and Actor results kept for speculations of the same call. */
	readonly merged: number; readonly actorKept: number;
	/** Sub-process reuse inside speculations, and the recorded time it saved. */
	readonly reusedInSpeculations: number; readonly reusedInSpeculationsMs: number;
	/** How speculations yield to the Actor, and (daemon-wide) how often that was applied, undone or failed, and its cost. */
	readonly priority: typeof PRIORITIES[number];
	readonly speculationsLowered: number; readonly speculationsRaised: number; readonly priorityFailed: number; readonly priorityUs: number;
	/** Execute calls that stopped waiting for a speculation and ran, and waited-for speculations stopped as stuck. */
	readonly waitAbandoned: number; readonly speculationsStalled: number;
	/** Speculations that waited for a place, and those that never got one. */
	readonly speculationsQueued: number; readonly queueDropped: number;
	readonly declined: number; readonly refreshes: number; readonly refreshMs: number;
	readonly shadowServed: number; readonly fingerprintUs: number;
}

export const SPEC_ERROR_CODES = ["unspecified", "unknown_outcome", "busy", "unsupported", "resource_exhausted", "not_found", "failed", "invalid_argument", "diverged", "cancelled", "lost"] as const;
export type SpecErrorCode = typeof SPEC_ERROR_CODES[number];

/** A failed call: the gRPC status and, when specd sent one, its `SpecError` code. */
export class SpecdError extends Error {
	readonly grpcStatus: number;
	readonly code: SpecErrorCode;
	constructor(grpcStatus: number, code: SpecErrorCode, message: string) {
		super(`specd ${code === "unspecified" ? `status ${grpcStatus}` : code.toUpperCase()}: ${message}`);
		this.name = "SpecdError"; this.grpcStatus = grpcStatus; this.code = code;
	}
}

// ---- protobuf wire format -------------------------------------------------------------------------------------

type Value = bigint | Uint8Array;
type Fields = Map<number, Value[]>;

function readVarint(bytes: Uint8Array, cursor: { offset: number }): bigint {
	let result = 0n;
	for (let shift = 0n; ; shift += 7n) {
		const byte = bytes[cursor.offset++];
		if (byte === undefined) throw new Error("protobuf: truncated varint");
		if (shift === 63n && byte > 1) throw new Error("protobuf: varint too long");
		result |= BigInt(byte & 127) << shift;
		if (!(byte & 128)) return result;
	}
}

function unsigned(value: number | bigint | boolean): bigint {
	if (typeof value === "number" && !Number.isSafeInteger(value)) throw new RangeError("protobuf: invalid uint64");
	const result = BigInt(value);
	if (result < 0n || result >= (1n << 64n)) throw new RangeError("protobuf: invalid uint64");
	return result;
}

function varint(value: bigint): number[] {
	const bytes: number[] = [];
	let rest = value;
	while (rest >= 0x80n) { bytes.push(Number(rest & 0x7fn) | 0x80); rest >>= 7n; }
	bytes.push(Number(rest));
	return bytes;
}

/** Proto3 encoding: scalar defaults are left out, `always` keeps one (for optional fields). */
export class ProtoWriter {
	private readonly chunks: Uint8Array[] = [];
	uint(field: number, value: number | bigint | boolean | undefined, always = false): this {
		if (value === undefined) return this;
		const number = unsigned(value);
		if (number === 0n && !always) return this;
		this.chunks.push(Buffer.from([...varint(BigInt(field * 8)), ...varint(number)]));
		return this;
	}
	packed(field: number, values: readonly SpecdRunId[]): this {
		return values.length ? this.bytesField(field, Buffer.from(values.flatMap(value => varint(unsigned(value))))) : this;
	}
	bytesField(field: number, value: Uint8Array | undefined): this {
		if (value === undefined) return this;
		this.chunks.push(Buffer.from([...varint(BigInt(field * 8 + 2)), ...varint(BigInt(value.length))]), value);
		return this;
	}
	string(field: number, value: string | undefined): this { return value ? this.bytesField(field, Buffer.from(value, "utf8")) : this; }
	message(field: number, value: ProtoWriter | undefined): this { return value ? this.bytesField(field, value.finish()) : this; }
	finish(): Uint8Array { return Buffer.concat(this.chunks); }
}

/** Every field by number, in order; unknown fields of every wire type are kept and ignored by the readers. */
export function decodeFields(buffer: Uint8Array): Fields {
	const fields: Fields = new Map();
	const cursor = { offset: 0 };
	const read = () => readVarint(buffer, cursor);
	const take = (length: number) => {
		if (cursor.offset + length > buffer.length) throw new Error("protobuf: truncated field");
		const slice = buffer.subarray(cursor.offset, cursor.offset + length);
		cursor.offset += length;
		return slice;
	};
	while (cursor.offset < buffer.length) {
		const key = read(), field = Number(key >> 3n), wire = Number(key & 7n);
		if (!field || field > 0x1fffffff) throw new Error("protobuf: invalid field");
		let value: Value;
		if (wire === 0) value = read();
		else if (wire === 1) value = take(8);
		else if (wire === 2) value = take(Number(read()));
		else if (wire === 5) value = take(4);
		else throw new Error(`protobuf: unsupported wire type ${wire}`);
		const list = fields.get(field);
		if (list) list.push(value); else fields.set(field, [value]);
	}
	return fields;
}

const last = (fields: Fields, field: number) => fields.get(field)?.at(-1);
const has = (fields: Fields, field: number) => fields.has(field);
const uint = (fields: Fields, field: number): number => { const value = last(fields, field); return typeof value === "bigint" ? Number(value) : 0; };
const int32 = (fields: Fields, field: number): number => { const value = last(fields, field); return typeof value === "bigint" ? Number(BigInt.asIntN(32, value)) : 0; };
const bool = (fields: Fields, field: number) => uint(fields, field) !== 0;
const bytes = (fields: Fields, field: number): Uint8Array => { const value = last(fields, field); return value instanceof Uint8Array ? value : new Uint8Array(); };
const string = (fields: Fields, field: number) => Buffer.from(bytes(fields, field)).toString("utf8");
const strings = (fields: Fields, field: number) => (fields.get(field) ?? []).flatMap(value => value instanceof Uint8Array ? [Buffer.from(value).toString("utf8")] : []);
const messages = (fields: Fields, field: number): Fields[] => (fields.get(field) ?? []).flatMap(value => value instanceof Uint8Array ? [decodeFields(value)] : []);
const message = (fields: Fields, field: number): Fields | undefined => has(fields, field) ? decodeFields(bytes(fields, field)) : undefined;
const named = <Name extends string>(names: readonly Name[], value: number): Name => names[value] ?? names[0]!;
const exactId = (value: bigint): SpecdRunId => value <= Number.MAX_SAFE_INTEGER ? Number(value) : value;
function runId(fields: Fields, field: number): SpecdRunId {
	const value = last(fields, field);
	return typeof value === "bigint" ? exactId(value) : 0;
}
/** Repeated uint64 accepts packed and unpacked fields, even interleaved. */
function ids(fields: Fields, field: number): SpecdRunId[] {
	const result: SpecdRunId[] = [];
	for (const value of fields.get(field) ?? []) {
		if (typeof value === "bigint") result.push(exactId(value));
		else {
			const cursor = { offset: 0 };
			while (cursor.offset < value.length) result.push(exactId(readVarint(value, cursor)));
		}
	}
	return result;
}

/** `Call`: a bash command (field 1) or a file tool (field 2). */
const callMessage = (command: SpecdCommand) => command.tool
	? new ProtoWriter().message(2, new ProtoWriter().string(1, command.tool.name).string(2, command.tool.args).string(3, command.tool.path).string(4, command.tool.shown))
	: new ProtoWriter().message(1, new ProtoWriter().string(1, command.command).string(2, command.cwd).uint(3, command.timeoutMs));

export function readRunResult(fields: Fields): SpecdRunResult {
	const details = message(fields, 7) ?? new Map();
	const rejected = messages(details, 11);
	const served = bool(fields, 6), servedRunIds = ids(fields, 12);
	return {
		runId: runId(fields, 1),
		termination: named(TERMINATIONS, uint(fields, 2)),
		...(has(fields, 3) ? { exitCode: int32(fields, 3) } : {}),
		...(has(fields, 4) ? { signal: int32(fields, 4) } : {}),
		truncated: bool(fields, 5),
		...(served ? { served: true as const } : {}),
		writes: strings(details, 1), ignored: strings(details, 2),
		timing: { forkUs: uint(details, 3), execUs: uint(details, 4), sealUs: uint(details, 5), diffUs: uint(details, 6) },
		readSetComplete: bool(details, 7),
		...(served ? { serve: { waitUs: uint(details, 8), decideUs: uint(details, 9), replayUs: uint(details, 10) } } : {}),
		...(rejected.length ? { rejected: rejected.map(fields => ({ runId: runId(fields, 1), reason: string(fields, 2) })) } : {}),
		reuse: named(REUSES, uint(fields, 8)), computeMs: uint(fields, 9), reusedMs: uint(fields, 10),
		// An older specd reports neither: the run produced its own result, and a served one counts for itself.
		producerRunId: has(fields, 11) ? runId(fields, 11) : runId(fields, 1),
		servedRunIds: served && !servedRunIds.length ? [runId(fields, 1)] : servedRunIds,
		declined: bool(fields, 13), declineReason: string(fields, 14),
	};
}

export function readSpecError(details: Uint8Array): { code: SpecErrorCode; message: string } {
	const fields = decodeFields(details);
	return { code: named(SPEC_ERROR_CODES, uint(fields, 1)), message: string(fields, 2) };
}

// ---- gRPC framing ---------------------------------------------------------------------------------------------

/** Length-prefixed messages; a message may span chunks and a chunk may hold several. */
export class GrpcFrames {
	private readonly header = Buffer.alloc(5);
	private readonly parts: Uint8Array[] = [];
	private headerBytes = 0;
	private remaining = 0;

	push(chunk: Uint8Array): Uint8Array[] {
		const messages: Uint8Array[] = [];
		while (chunk.length) {
			if (this.headerBytes < 5) {
				const size = Math.min(5 - this.headerBytes, chunk.length);
				this.header.set(chunk.subarray(0, size), this.headerBytes);
				this.headerBytes += size;
				chunk = chunk.subarray(size);
				if (this.headerBytes < 5) break;
				if (this.header[0] !== 0) throw new Error("specd: compressed gRPC messages are not supported");
				this.remaining = this.header.readUInt32BE(1);
			}
			// A large message split across DATA frames needs only one copy.
			const size = Math.min(this.remaining, chunk.length);
			this.parts.push(chunk.subarray(0, size));
			chunk = chunk.subarray(size);
			this.remaining -= size;
			if (this.remaining === 0) {
				messages.push(this.parts.length === 1 ? this.parts[0] : Buffer.concat(this.parts));
				this.parts.length = 0;
				this.headerBytes = 0;
			}
		}
		return messages;
	}
	get empty(): boolean { return this.headerBytes === 0; }
}

export function frame(message: Uint8Array): Buffer {
	const header = Buffer.alloc(5);
	header.writeUInt32BE(message.length, 1);
	return Buffer.concat([header, message]);
}

/** The status of a finished call; `grpc-message` is percent-encoded, details are (unpadded) base64 `SpecError`. */
export function callStatus(headers: http2.IncomingHttpHeaders): SpecdError | undefined {
	const raw = headers["grpc-status"];
	if (raw === undefined) return undefined;
	const status = Number(raw);
	if (status === 0) return undefined;
	let text = String(headers["grpc-message"] ?? "");
	try { text = decodeURIComponent(text); } catch { /* Keep the raw text. */ }
	const details = headers["grpc-status-details-bin"];
	if (typeof details === "string" && details) {
		try {
			const error = readSpecError(Buffer.from(details, "base64"));
			return new SpecdError(status, error.code, error.message || text);
		} catch { /* Fall back to the status alone. */ }
	}
	return new SpecdError(status, "unspecified", text);
}

const SERVICE = "/thinkspec.v2.Specd/";

/** specd's default socket, as the daemon picks it: `$XDG_RUNTIME_DIR/specd.sock`, else `/tmp/specd-<uid>/specd.sock`. */
export function defaultSpecdSocket(env: NodeJS.ProcessEnv = process.env): string {
	return `${env.XDG_RUNTIME_DIR || `/tmp/specd-${process.getuid?.() ?? 0}`}/specd.sock`;
}

/**
 * One HTTP/2 connection for the whole Pi session: a specd session belongs to the connection that opened it, and
 * closing the connection makes specd publish and detach it. The connection only keeps Node alive while a call
 * is in flight.
 */
export class SpecdClient {
	private connection?: http2.ClientHttp2Session;
	private broken?: Error;
	private readonly socket: string;
	private readonly timeoutMs: number;
	private readonly pending = new Set<(reason: Error) => void>();

	/** Bound control RPCs, handshakes and final trailers. Bash without a tool timeout may run indefinitely. */
	constructor(socket: string, timeoutMs = 30_000) {
		this.socket = socket;
		this.timeoutMs = timeoutMs;
	}

	get failure(): Error | undefined { return this.broken; }

	reset(): void {
		const old = this.connection;
		this.connection = undefined;
		this.broken = undefined;
		for (const cancel of this.pending) cancel(new Error("specd connection reset"));
		old?.destroy();
	}

	private connect(): http2.ClientHttp2Session {
		if (this.broken) throw this.broken;
		if (this.connection) {
			if (this.connection.closed || this.connection.destroyed) {
				this.broken = new Error("specd connection closed");
				throw this.broken;
			}
			return this.connection;
		}
		const connection = http2.connect("http://localhost", { createConnection: () => net.connect(this.socket) });
		const handshake = setTimeout(() => connection.destroy(new Error("specd handshake timed out")), this.timeoutMs);
		connection.once("remoteSettings", () => clearTimeout(handshake));
		connection.once("close", () => clearTimeout(handshake));
		const failed = (error: Error) => {
			// A delayed close or error from a reset session must never poison its replacement.
			if (this.connection !== connection) return;
			this.broken ??= error;
			for (const cancel of this.pending) cancel(this.broken);
		};
		connection.on("error", error => failed(new Error(`specd connection failed: ${error.message}`)));
		connection.on("close", () => failed(new Error("specd connection closed")));
		connection.on("goaway", () => failed(new Error("specd connection draining")));
		this.connection = connection;
		return connection;
	}

	/** Returning true from onMessage marks the result and starts the final trailer deadline. */
	private call(method: string, request: ProtoWriter, onMessage: (fields: Fields) => boolean | void,
		signal?: AbortSignal, timeoutMs = this.timeoutMs): Promise<void> {
		return new Promise((resolve, reject) => {
			if (signal?.aborted) return reject(new Error("aborted"));
			const data = frame(request.finish());
			const connection = this.connect();
			const stream = connection.request({ ":method": "POST", ":path": SERVICE + method, "content-type": "application/grpc", te: "trailers" });
			connection.ref();
			const frames = new GrpcFrames();
			let status: SpecdError | null | undefined;
			let timer: NodeJS.Timeout | undefined;
			const finish = (error?: Error) => {
				if (!this.pending.delete(cancel)) return;
				clearTimeout(timer);
				signal?.removeEventListener("abort", abort);
				if (!this.pending.size && !connection.destroyed) connection.unref();
				if (error) reject(error);
				else resolve();
			};
			const cancel = (error: Error) => {
				finish(error);
				if (!stream.closed && !stream.destroyed) stream.close(http2.constants.NGHTTP2_CANCEL);
			};
			const abort = () => cancel(new Error("aborted"));
			const deadline = (ms: number) => {
				clearTimeout(timer);
				if (ms > 0) timer = setTimeout(() => cancel(new Error(`specd ${method} timed out`)), ms);
			};
			const settle = (headers: http2.IncomingHttpHeaders) => {
				if (headers["grpc-status"] !== undefined) status = callStatus(headers) ?? null;
			};
			this.pending.add(cancel);
			signal?.addEventListener("abort", abort, { once: true });
			deadline(timeoutMs);
			stream.on("response", headers => {
				const code = Number(headers[":status"]);
				if (code !== 200) return cancel(new Error(`specd ${method}: HTTP ${code}`));
				settle(headers);
			});
			stream.on("trailers", settle);
			stream.on("data", (chunk: Buffer) => {
				try {
					for (const bytes of frames.push(chunk)) {
						if (!this.pending.has(cancel)) break;
						if (onMessage(decodeFields(bytes))) {
							signal?.removeEventListener("abort", abort);
							deadline(this.timeoutMs);
						}
					}
				} catch (error) { cancel(error instanceof Error ? error : new Error(String(error))); }
			});
			stream.on("error", finish);
			stream.on("close", () => {
				if (status) finish(status);
				else if (status === undefined) finish(this.broken ?? new Error(`specd ${method}: the stream closed without a status (code ${stream.rstCode})`));
				else if (!frames.empty) finish(new Error(`specd ${method}: truncated response`));
				else finish();
			});
			stream.end(data);
		});
	}

	async unary(method: string, request: ProtoWriter, signal?: AbortSignal): Promise<Fields> {
		let reply: Fields | undefined;
		await this.call(method, request, fields => { reply = fields; }, signal);
		if (!reply) throw new Error(`specd ${method}: no reply`);
		return reply;
	}

	async open(request: SpecdOpenRequest): Promise<SpecdSessionInfo> {
		if (request.maxSpeculations !== undefined && request.maxSpeculations > 0xffff_ffff)
			throw new RangeError("specd maxSpeculations must fit uint32");
		const writer = new ProtoWriter().string(1, request.workspace);
		for (const mount of request.mounts ?? []) writer.bytesField(2, Buffer.from(mount, "utf8"));
		for (const [key, value] of Object.entries(request.env ?? {})) writer.message(3, new ProtoWriter().string(1, key).string(2, value));
		writer.uint(4, request.network).uint(5, request.maxSpeculations).uint(6, ON_DIVERGED[request.onDiverged ?? "refuse"]);
		writer.uint(7, request.shadow);
		for (const arg of request.shell ?? []) writer.bytesField(8, Buffer.from(arg));
		writer.uint(9, WORKTREES[request.worktree ?? "auto"]).uint(10, request.readOnly);
		for (const prefix of request.protected ?? []) writer.bytesField(11, Buffer.from(prefix));
		writer.uint(12, request.shadowFiles);
		const reply = await this.unary("Open", writer);
		if (!string(reply, 1)) throw new Error("specd Open: missing session");
		return { session: string(reply, 1), reattached: bool(reply, 2), replay: bool(reply, 3) };
	}

	async refresh(session: string, request: SpecdRefreshRequest = {}): Promise<SpecdRefreshReply> {
		const observed = request.observed ?? [];
		if (observed.length > 64) throw new RangeError("specd Refresh supports up to 64 observations");
		const reply = await this.unary("Refresh", new ProtoWriter().string(1, session)
			.uint(2, request.nativeWrite, true).packed(3, observed));
		const changed = bool(reply, 1);
		return {
			changed, captureMs: uint(reply, 2), contentChanged: has(reply, 3) ? bool(reply, 3) : changed,
			nativeConfirmed: bool(reply, 4), stale: ids(reply, 5),
		};
	}

	/** Publish the session's state to the workspace and keep the session. */
	async flush(session: string): Promise<void> {
		await this.unary("Flush", new ProtoWriter().string(1, session));
	}

	/** Publish and remove the session (`flush`), or detach it. Returns a LOST result no later call would report, if any. */
	async close(session: string, flush: boolean): Promise<string | undefined> {
		return string(await this.unary("Close", new ProtoWriter().string(1, session).uint(2, flush)), 1) || undefined;
	}

	/**
	 * The Actor's call: specd serves it from a speculation whose result holds (see SpecdRunResult.served), else runs it
	 * on the session's current state. Resolves with the result event: specd may still be applying it, and orders
	 * every later call after that.
	 */
	execute(session: string, command: SpecdCommand, handlers: SpecdExecHandlers = {}, signal?: AbortSignal): Promise<SpecdRunResult> {
		return this.exec("Execute", new ProtoWriter().string(1, session).message(2, callMessage(command)), handlers, signal, command.tool ? undefined : command.timeoutMs ?? 0);
	}

	/** Shadow mode uses Execute with decline=true. A miss sends only a result event. */
	executeOrDecline(session: string, command: SpecdCommand, maxWaitMs?: number, handlers: SpecdExecHandlers = {}, signal?: AbortSignal): Promise<SpecdRunResult> {
		const request = new ProtoWriter().string(1, session).message(2, callMessage(command)).uint(3, true).uint(4, maxWaitMs, true);
		return this.exec("Execute", request, handlers, signal, maxWaitMs || undefined);
	}

	/**
	 * A predicted call, run in its own branch on the session's current state, or on the result of speculation `after`.
	 * It counts for Execute from the moment specd receives it.
	 */
	speculate(session: string, command: SpecdCommand, after: SpecdRunId | undefined, handlers: SpecdExecHandlers, signal?: AbortSignal): Promise<SpecdRunResult> {
		const request = new ProtoWriter().string(1, session).message(2, callMessage(command)).uint(3, after, true);
		return this.exec("Speculate", request, handlers, signal, command.tool ? undefined : command.timeoutMs ?? 0);
	}

	/** A speculation will not be needed: specd stops it or drops its result. Idempotent for ids it issued. */
	async release(session: string, runId: SpecdRunId): Promise<void> {
		await this.unary("Release", new ProtoWriter().string(1, session).uint(2, runId));
	}

	async stats(session: string): Promise<SpecdStatistics> {
		const reply = await this.unary("Stats", new ProtoWriter().string(1, session));
		return { speculations: uint(reply, 1), served: uint(reply, 2), nearServed: uint(reply, 3), stopped: uint(reply, 4),
			actorRuns: uint(reply, 5), pointerMoves: uint(reply, 6), merges: uint(reply, 7), outputOnly: uint(reply, 8),
			rejected: uint(reply, 9), stale: uint(reply, 10), evicted: uint(reply, 11), lost: uint(reply, 12),
			observed: uint(reply, 13), unobserved: uint(reply, 14), toolCalls: uint(reply, 15),
			captures: uint(reply, 16), reopens: uint(reply, 17), discarded: uint(reply, 18),
			reused: uint(reply, 23), reusedMs: uint(reply, 24), reusedOutput: uint(reply, 25), reuseHookUs: uint(reply, 26),
			reuseStale: uint(reply, 27), reuseNoisy: uint(reply, 28), reuseRefused: uint(reply, 29), reuseGone: uint(reply, 30),
			reuseFailed: uint(reply, 31), reuseRejected: uint(reply, 32), reuseUnavailable: uint(reply, 33),
			reuseUnstable: uint(reply, 34), reuseTmp: uint(reply, 35), reuseNetwork: uint(reply, 36),
			reuseRecorded: uint(reply, 37), reuseEligible: uint(reply, 38),
			keptResults: uint(reply, 19), mountsInUse: uint(reply, 20), storageBytes: uint(reply, 21), garbageCollections: uint(reply, 22),
			merged: uint(reply, 39), actorKept: uint(reply, 40), reusedInSpeculations: uint(reply, 41), reusedInSpeculationsMs: uint(reply, 42),
			priority: named(PRIORITIES, uint(reply, 43)),
			speculationsLowered: uint(reply, 44), speculationsRaised: uint(reply, 45), priorityFailed: uint(reply, 46), priorityUs: uint(reply, 47),
			waitAbandoned: uint(reply, 48), speculationsStalled: uint(reply, 49), speculationsQueued: uint(reply, 50), queueDropped: uint(reply, 51),
			declined: uint(reply, 52), refreshes: uint(reply, 53), refreshMs: uint(reply, 54),
			shadowServed: uint(reply, 55), fingerprintUs: uint(reply, 56) };
	}

	/** Closing the connection publishes and detaches every session opened on it. */
	dispose(): Promise<void> {
		const connection = this.connection;
		this.broken ??= new Error("specd client disposed");
		if (!connection || connection.closed || connection.destroyed) return Promise.resolve();
		return new Promise(resolve => {
			const timer = setTimeout(() => { connection.destroy(); resolve(); }, 5_000);
			connection.ref();
			connection.close(() => { clearTimeout(timer); resolve(); });
		});
	}

	/** Execute answers on the result event. Always drain and observe the stream, even after answering. */
	private exec(method: "Execute" | "Speculate", request: ProtoWriter, handlers: SpecdExecHandlers,
		signal?: AbortSignal, runTimeoutMs?: number): Promise<SpecdRunResult> {
		const answer = Promise.withResolvers<SpecdRunResult>();
		let result: SpecdRunResult | undefined;
		const timeout = runTimeoutMs === 0 ? 0 : Math.min(2_147_483_647, (runTimeoutMs ?? 0) + this.timeoutMs);
		void this.call(method, request, fields => {
			if (has(fields, 1)) handlers.onRunId?.(runId(fields, 1));
			else if (has(fields, 2)) handlers.onOutput?.(Buffer.from(bytes(fields, 2)), false);
			else if (has(fields, 3)) handlers.onOutput?.(Buffer.from(bytes(fields, 3)), true);
			else if (has(fields, 4)) {
				result = readRunResult(decodeFields(bytes(fields, 4)));
				if (method === "Execute") answer.resolve(result);
				return true;
			}
		}, signal, timeout).then(() => {
			if (result) answer.resolve(result);
			else answer.reject(new Error(`specd ${method}: the stream ended without a result`));
		}, answer.reject);
		return answer.promise;
	}
}

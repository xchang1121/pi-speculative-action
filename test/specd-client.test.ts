import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai";
import { createFixtureSession, printMode } from "../bench/sdk-session.ts";
import { createSpeculativeActionExtension, type ExecutionRoutesSnapshot, type SpeculativeActionMetrics } from "../src/extension.ts";
import { createSpeculativeActionHost, type SpeculativeActionHost } from "../src/agent-integration.ts";
import { toolUse } from "./model.ts";
import http2 from "node:http2";
import net from "node:net";
import { duplexPair } from "node:stream";
import { mkdtempSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { callStatus, decodeFields, defaultSpecdSocket, frame, GrpcFrames, ProtoWriter, readRunResult, SpecdClient, SpecdError } from "../src/thinkfs/specd-client.ts";
import { nativeTool, SpecdWorkspace } from "../src/thinkfs/specd-world.ts";

const specError = (code: number, message: string) => Buffer.from(new ProtoWriter().uint(1, code).string(2, message).finish()).toString("base64").replace(/=+$/u, "");
/** A RunResult as specd encodes it. */
const runResult = (runId: number, fields: (writer: ProtoWriter) => ProtoWriter = writer => writer.uint(2, 1).uint(3, 0, true)) => fields(new ProtoWriter().uint(1, runId));

describe("specd protobuf", () => {
	it("round-trips a run result, including a negative exit code, its details and 64-bit timings", () => {
		const encoded = new ProtoWriter()
			.uint(1, 7).uint(2, 1).uint(3, BigInt.asUintN(64, -2n), true).uint(5, true).uint(6, true)
			.message(7, new ProtoWriter().bytesField(1, Buffer.from("src/out")).bytesField(1, Buffer.from("b")).uint(3, 2n ** 40n).uint(6, 3).uint(7, true)
				.uint(8, 11).uint(9, 12).uint(10, 13).message(11, new ProtoWriter().uint(1, 5).string(2, "stale: a.txt")))
			.bytesField(99, Buffer.from("unknown")).uint(98, 5)
			.finish();
		const run = readRunResult(decodeFields(encoded));
		expect(run).toMatchObject({ runId: 7, termination: "exited", exitCode: -2, writes: ["src/out", "b"], ignored: [], truncated: true, served: true,
			readSetComplete: true, serve: { waitUs: 11, decideUs: 12, replayUs: 13 }, rejected: [{ runId: 5, reason: "stale: a.txt" }] });
		expect(run.timing).toEqual({ forkUs: 2 ** 40, execUs: 0, sealUs: 0, diffUs: 3 });
		expect(run.signal).toBeUndefined();
	});

	it("keeps an explicit zero for optional fields and leaves proto3 defaults out", () => {
		expect([...new ProtoWriter().uint(1, 0).string(2, "").uint(3, false).finish()]).toEqual([]);
		expect(readRunResult(decodeFields(new ProtoWriter().uint(3, 0, true).finish())).exitCode).toBe(0);
		expect(readRunResult(decodeFields(new ProtoWriter().uint(1, 3).finish()))).toMatchObject({ runId: 3, termination: "unspecified", writes: [], readSetComplete: false });
	});

	it("splits gRPC messages across and within chunks", () => {
		const frames = new GrpcFrames();
		const one = frame(Buffer.from("first")), two = frame(Buffer.from("second"));
		const joined = Buffer.concat([one, two]);
		expect(frames.push(joined.subarray(0, 3))).toEqual([]);
		expect(frames.push(joined.subarray(3, one.length + 2)).map(bytes => Buffer.from(bytes).toString())).toEqual(["first"]);
		expect(frames.push(joined.subarray(one.length + 2)).map(bytes => Buffer.from(bytes).toString())).toEqual(["second"]);
		expect(frames.empty).toBe(true);
	});

	it("reads the SpecError code from unpadded base64 details and a percent-encoded message", () => {
		const error = callStatus({ "grpc-status": "9", "grpc-message": "busy%20now", "grpc-status-details-bin": specError(8, "workspace diverged") });
		expect(error).toBeInstanceOf(SpecdError);
		expect(error).toMatchObject({ grpcStatus: 9, code: "diverged", message: "specd DIVERGED: workspace diverged" });
		expect(callStatus({ "grpc-status": "0" })).toBeUndefined();
	});
});

describe("specd transport", () => {
	const cleanup: (() => Promise<void> | void)[] = [];
	afterEach(async () => { for (const step of cleanup.splice(0).reverse()) await step(); });
	/** The socket of the last `serve`. */
	let socket = "";

	/** A gRPC server on a Unix socket; `handle` answers each call by method name. */
	async function serve(handle: (method: string, stream: http2.ServerHttp2Stream, request: Uint8Array) => void) {
		const directory = mkdtempSync(path.join(os.tmpdir(), "specd-client-"));
		socket = path.join(directory, "specd.sock");
		const server = http2.createServer();
		server.on("stream", (stream, headers) => {
			const frames = new GrpcFrames(), chunks: Uint8Array[] = [];
			stream.on("data", (chunk: Buffer) => chunks.push(...frames.push(chunk)));
			stream.on("end", () => handle(String(headers[":path"]).split("/").pop()!, stream, chunks[0] ?? new Uint8Array()));
			stream.on("error", () => undefined);
		});
		cleanup.push(() => rmSync(directory, { recursive: true, force: true }));
		try {
			await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(socket, resolve); });
			cleanup.push(() => new Promise<void>(resolve => server.close(() => resolve())));
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "EPERM") throw error;
			// Sandboxed test hosts can forbid Unix listeners. Keep real Node HTTP/2 sessions,
			// streams, trailers and cancellation, replacing just the socket with a duplex pair.
			const connect = vi.spyOn(net, "connect").mockImplementation(((file: string) => {
				if (file !== socket) throw new Error("Unexpected endpoint " + file);
				const [local, remote] = duplexPair();
				server.emit("connection", remote);
				return local;
			}) as typeof net.connect);
			cleanup.push(() => { connect.mockRestore(); });
		}
		const client = new SpecdClient(socket);
		cleanup.push(() => client.dispose());
		return client;
	}

	const reply = (stream: http2.ServerHttp2Stream, ...messages: ProtoWriter[]) => {
		stream.respond({ ":status": 200, "content-type": "application/grpc" }, { waitForTrailers: true });
		stream.on("wantTrailers", () => stream.sendTrailers({ "grpc-status": "0" }));
		for (const message of messages) stream.write(frame(message.finish()));
		stream.end();
	};

	const fail = (stream: http2.ServerHttp2Stream, grpc: number, code: number, message: string) =>
		stream.respond({ ":status": 200, "content-type": "application/grpc", "grpc-status": String(grpc), "grpc-message": encodeURIComponent(message),
			"grpc-status-details-bin": specError(code, message) }, { endStream: true });

	/** A SpecdWorkspace on the last `serve`'s socket, in a fresh directory. */
	function workspace() {
		const directory = mkdtempSync(path.join(os.tmpdir(), "specd-workspace-"));
		cleanup.push(() => rmSync(directory, { recursive: true, force: true }));
		const workspace = new SpecdWorkspace({ socket, cwd: directory, eventsFile: path.join(directory, "events.jsonl") });
		cleanup.push(() => workspace.close());
		return { workspace, directory };
	}

	it("opens a session with the request specd expects, on thinkspec.v2", async () => {
		let request: ReturnType<typeof decodeFields> | undefined, called = "";
		const client = await serve((method, stream, bytes) => {
			called = method;
			request = decodeFields(bytes);
			reply(stream, new ProtoWriter().string(1, "s1").uint(2, true));
		});
		const info = await client.open({ workspace: "/w", mounts: ["/opt/node"], env: { PATH: "/usr/bin" }, network: true, onDiverged: "publish" });
		expect(called).toBe("Open");
		expect(info).toEqual({ session: "s1", reattached: true, replay: false });
		const entry = decodeFields(request!.get(3)![0] as Uint8Array);
		expect(Buffer.from(request!.get(1)![0] as Uint8Array).toString()).toBe("/w");
		expect(Buffer.from(entry.get(2)![0] as Uint8Array).toString()).toBe("/usr/bin");
		expect(request!.get(6)).toEqual([1n]);
	});

	it("encodes a bash call, a file tool call and a chain's parent", async () => {
		const requests: ReturnType<typeof decodeFields>[] = [];
		const client = await serve((_method, stream, bytes) => { requests.push(decodeFields(bytes)); reply(stream, new ProtoWriter().message(4, runResult(1))); });
		await client.speculate("s1", { command: "make", cwd: "src", timeoutMs: 5000 }, undefined, {});
		await client.speculate("s1", { command: "", tool: { name: "read", args: "{\"path\":\"a\"}", path: "a", shown: "/w/a" } }, 0, {});
		await client.execute("s1", { command: "ls" }, {});
		const call = (index: number) => decodeFields(requests[index]!.get(2)![0] as Uint8Array);
		const bash = decodeFields(call(0).get(1)![0] as Uint8Array);
		expect(Buffer.from(bash.get(1)![0] as Uint8Array).toString()).toBe("make");
		expect(Buffer.from(bash.get(2)![0] as Uint8Array).toString()).toBe("src");
		expect(bash.get(3)).toEqual([5000n]);
		expect(requests[0]!.has(3)).toBe(false);
		const tool = decodeFields(call(1).get(2)![0] as Uint8Array);
		expect([1, 2, 3, 4].map(field => Buffer.from(tool.get(field)![0] as Uint8Array).toString())).toEqual(["read", "{\"path\":\"a\"}", "a", "/w/a"]);
		expect(requests[1]!.get(3)).toEqual([0n]); // `after` is optional: an explicit 0 is sent
		expect(call(2).has(1)).toBe(true);
	});

	it("sends shadow Open options and Execute(decline) and accepts a result-only miss", async () => {
		const requests: { method: string; fields: ReturnType<typeof decodeFields> }[] = [];
		const client = await serve((method, stream, bytes) => {
			requests.push({ method, fields: decodeFields(bytes) });
			if (method === "Open") return reply(stream, new ProtoWriter().string(1, "shadow").uint(3, true));
			reply(stream, new ProtoWriter().message(4, new ProtoWriter().uint(13, true).string(14, "no-match")));
		});
		expect(await client.open({
			workspace: "/w", shadow: true, shell: ["/bin/zsh", "-lc"], worktree: "native", readOnly: true,
			protected: [".git", "src"], shadowFiles: true, maxSpeculations: 17,
		})).toEqual({ session: "shadow", reattached: false, replay: true });
		expect(await client.executeOrDecline("shadow", { command: "make" }, 0))
			.toMatchObject({ runId: 0, declined: true, declineReason: "no-match", servedRunIds: [] });
		expect(requests.map(r => r.method)).toEqual(["Open", "Execute"]);
		const open = requests[0].fields;
		expect([5, 7, 9, 10, 12].map(field => open.get(field)?.[0])).toEqual([17n, 1n, 2n, 1n, 1n]);
		const strings = (n: number) => open.get(n)?.map(arg => Buffer.from(arg as Uint8Array).toString());
		expect(strings(8)).toEqual(["/bin/zsh", "-lc"]);
		expect(strings(11)).toEqual([".git", "src"]);
		expect(requests[1].fields.get(3)).toEqual([1n]);
		expect(requests[1].fields.get(4)).toEqual([0n]);
	});

	it("encodes Refresh probes and preserves optional false, native confirmation and stale IDs", async () => {
		const requests: ReturnType<typeof decodeFields>[] = [];
		const client = await serve((_method, stream, bytes) => {
			requests.push(decodeFields(bytes));
			const result = new ProtoWriter().uint(1, true).uint(2, 15);
			if (requests.length === 1) result.uint(3, false, true).uint(4, true).packed(5, [1, 129]).uint(5, 7);
			reply(stream, result);
		});
		expect(await client.refresh("s1", { nativeWrite: 0, observed: [1, 129] })).toEqual({
			changed: true, captureMs: 15, contentChanged: false, nativeConfirmed: true, stale: [1, 129, 7],
		});
		expect(requests[0].get(2)).toEqual([0n]);
		expect(requests[0].get(3)).toEqual([Buffer.from([1, 129, 1])]);
		expect((await client.refresh("s1")).contentChanged).toBe(true);
		await expect(client.refresh("s1", { observed: Array(65).fill(1) })).rejects.toThrow("64");
	});

	it("decodes all reuse counters and shadow statistics from the current field numbers", async () => {
		const client = await serve((_method, stream) => {
			const stats = new ProtoWriter();
			for (let field = 1; field <= 56; field++) stats.uint(field, field === 43 ? 3 : field);
			reply(stream, stats);
		});
		const stats = await client.stats("s1");
		expect(Object.keys(stats)).toHaveLength(56);
		expect(stats).toMatchObject({
			speculations: 1, served: 2, nearServed: 3, actorRuns: 5, stale: 10, storageBytes: 21,
			reused: 23, reusedMs: 24, reusedOutput: 25, reuseHookUs: 26, reuseStale: 27, reuseNoisy: 28,
			reuseRefused: 29, reuseGone: 30, reuseFailed: 31, reuseRejected: 32, reuseUnavailable: 33,
			reuseUnstable: 34, reuseTmp: 35, reuseNetwork: 36, reuseRecorded: 37, reuseEligible: 38,
			merged: 39, actorKept: 40, reusedInSpeculations: 41, reusedInSpeculationsMs: 42,
			priority: "cgroup", speculationsLowered: 44, speculationsRaised: 45, priorityFailed: 46,
			priorityUs: 47, waitAbandoned: 48, speculationsStalled: 49, speculationsQueued: 50,
			queueDropped: 51, declined: 52, refreshes: 53, refreshMs: 54, shadowServed: 55, fingerprintUs: 56,
		});
	});

	it("credits merged runs and preserves 64-bit producer and release IDs", async () => {
		const big = 2n ** 63n + 3n;
		let released: unknown;
		const client = await serve((method, stream, bytes) => {
			if (method === "Release") {
				released = decodeFields(bytes).get(2);
				return reply(stream, new ProtoWriter());
			}
			const details = new ProtoWriter().string(1, "out").string(2, "x.pyc").uint(7, true).uint(9, 8);
			const result = runResult(7).uint(6, true).message(7, details).uint(8, 3).uint(9, 123)
				.uint(10, 57).uint(11, big).packed(12, [7, 129, big]).uint(12, 42);
			reply(stream, new ProtoWriter().message(4, result));
		});
		const run = await client.execute("s", { command: "echo hello" });
		expect(run).toMatchObject({ runId: 7, served: true, reuse: "near", computeMs: 123, reusedMs: 57,
			producerRunId: big, servedRunIds: [7, 129, big, 42], readSetComplete: true, ignored: ["x.pyc"],
			writes: ["out"], serve: { decideUs: 8 } });
		await client.release("s", run.producerRunId);
		expect(released).toEqual([big]);
	});

	it("cancels stuck control RPCs and ignores the old connection closing after reset", async () => {
		await serve((method, stream) => {
			if (method === "Open") reply(stream, new ProtoWriter().string(1, "new"));
		});
		const client = new SpecdClient(socket, 300);
		cleanup.push(() => client.dispose());
		await expect(client.stats("hung")).rejects.toThrow("timed out");
		const cancelled = expect(client.execute("s", { command: "wait" })).rejects.toThrow("reset");
		client.reset();
		await cancelled;
		expect(await client.open({ workspace: "/w" })).toMatchObject({ session: "new" });
		expect(client.failure).toBeUndefined();
	});

	it("reattaches after the session is lost without reusing run IDs or replaying the failed call", async () => {
		const methods: string[] = [];
		let opens = 0;
		await serve((method, stream) => {
			methods.push(method);
			if (method === "Open") return reply(stream, new ProtoWriter().string(1, "s" + ++opens));
			if (method === "Execute" && opens === 1) return fail(stream, 5, 5, "session missing");
			if (method === "Execute") return reply(stream, new ProtoWriter().message(4, runResult(1)));
			reply(stream, new ProtoWriter());
		});
		const { workspace: specd } = workspace();
		const call = (id: string) => specd.actor(() => specd.actorExecute("make", ".", { onData: () => {} }, id));
		await expect(call("before")).rejects.toMatchObject({ code: "not_found" });
		expect(methods).toEqual(["Open", "Execute"]);
		await expect(call("after")).resolves.toEqual({ exitCode: 0 });
		specd.release({ open: 1, id: 1 });
		await specd.close();
		expect(methods).toEqual(["Open", "Execute", "Open", "Execute", "Flush", "Stats", "Close"]);
	});

	it("never retries an Actor call with an unknown outcome", async () => {
		const calls: string[] = [];
		await serve((method, stream) => {
			calls.push(method);
			if (method === "Execute") return fail(stream, 2, 1, "store failure");
			reply(stream, new ProtoWriter().string(1, method === "Open" ? "s" : ""));
		});
		const { workspace: specd } = workspace();
		await specd.prepare();
		await expect(specd.actorExecute("make", ".", { onData: () => {} }, "id")).rejects.toThrow(/Check the workspace/);
		expect(calls).toEqual(["Open", "Execute"]);
	});

	it("restores only Pi's mutation receipt and patch headers for canonicalized paths", async () => {
		await serve((method, stream) => {
			if (method !== "Execute") return reply(stream, new ProtoWriter().string(1, method === "Open" ? "s" : ""));
			const receipt = { content: [{ type: "text", text: "Successfully replaced 1 block(s) in a." }],
				details: { patch: "--- a\n+++ a\n@@ -1 +1 @@\n-a\n+./a\n" } };
			reply(stream, new ProtoWriter().string(2, JSON.stringify(receipt)), new ProtoWriter().message(4, runResult(9)));
		});
		const { workspace: specd } = workspace();
		await specd.prepare();
		const tool = nativeTool("edit", { path: "./a" }, specd.cwd)!;
		expect(await specd.actorTool(tool, "edit", undefined, "./a")).toMatchObject({ result: {
			content: [{ text: "Successfully replaced 1 block(s) in ./a." }],
			details: { patch: "--- ./a\n+++ ./a\n@@ -1 +1 @@\n-a\n+./a\n" },
		} });
	});

	it("routes the default extension through specd, flushes on agent_settled and publishes daemon metrics", async () => {
		const methods: string[] = [];
		const requests: Uint8Array[] = [];
		await serve((method, stream, bytes) => {
			methods.push(method);
			if (method === "Open") return reply(stream, new ProtoWriter().string(1, "s").uint(3, true));
			if (method === "Stats") return reply(stream, new ProtoWriter().uint(1, 1).uint(2, 1).uint(23, 2)
				.uint(24, 30).uint(39, 3).uint(41, 4).uint(42, 50));
			if (method === "Speculate" || method === "Execute") {
				requests.push(decodeFields(bytes).get(2)![0] as Uint8Array);
				const result = runResult(7).uint(9, 20).uint(10, 10).message(7,
					new ProtoWriter().uint(4, 19_000).uint(7, true).uint(8, 11).uint(9, 12).uint(10, 13));
				if (method === "Execute") result.uint(6, true).uint(8, 2).packed(12, [7, 9]);
				else result.uint(8, 4);
				return reply(stream, new ProtoWriter().uint(1, 7), new ProtoWriter().string(2, "from daemon\n"),
					new ProtoWriter().message(4, result));
			}
			reply(stream, new ProtoWriter());
		});
		const dir = path.dirname(socket), cwd = path.join(dir, "project");
		mkdirSync(cwd);
		vi.stubEnv("PI_SPEC_SPECD", socket);
		vi.stubEnv("PI_CODING_AGENT_DIR", dir);
		cleanup.push(() => { vi.unstubAllEnvs(); });
		// A sandbox may have supplied an in-memory socket for this suite.
		if (vi.isMockFunction(net.connect)) {
			const probe = vi.spyOn(net, "createConnection").mockImplementation(() => {
				const socket = new net.Socket();
				queueMicrotask(() => socket.emit("connect"));
				return socket;
			});
			cleanup.push(() => { probe.mockRestore(); });
		}
		writeFileSync(path.join(dir, "speculative-action.json"), JSON.stringify({
			enabled: true, drafterEnabled: false, patternAware: { enabled: false }, selfSpeculation: { enabled: false },
		}));
		let metrics: SpeculativeActionMetrics | undefined, routes: ExecutionRoutesSnapshot | undefined;
		let host!: SpeculativeActionHost, turn!: Parameters<typeof host.startTurn>[0];
		const extension = createSpeculativeActionExtension({
			createHost(id, options) {
				host = createSpeculativeActionHost(id, options);
				return { ...host, startTurn(input, signal) {
					turn = input;
					return host.startTurn(input, signal);
				} };
			},
			onMetrics(m, r) { metrics = m; routes = r; },
		});
		const actor = fauxProvider({ provider: "daemon-test", models: [{ id: "actor" }], tokensPerSecond: 4000 });
		const { session } = await createFixtureSession(cwd, dir, actor, ["bash"], [extension]);
		try {
			await session.bindExtensions(printMode);
			const args = { command: "echo native" };
			actor.setResponses([async () => {
				const run = await host.previewActorCall({ turnID: turn.turnID, tools: turn.tools, tool: "bash", id: "id", args });
				expect(await run?.completion).toMatchObject({ status: "completed" });
				return toolUse("bash", args, { id: "id" });
			}, fauxAssistantMessage("done")]);
			await session.prompt("Run the test command.");
			expect(session.messages.find(m => m.role === "toolResult")).toMatchObject({
				isError: false, content: [{ text: "from daemon\n" }],
			});
			expect(methods).toContain("Flush");
			expect(requests).toHaveLength(2);
			expect(requests[1]).toEqual(requests[0]);
		} finally {
			await session.extensionRunner.emit({ type: "session_shutdown", reason: "quit" });
			session.dispose();
		}
		expect(methods.at(-1)).toBe("Close");
		expect(routes?.worlds.map(w => w.id)).toEqual(["specd"]);
		expect(metrics?.actorPreviews).toBe(1);
		expect(metrics?.specd).toMatchObject({ served: 1, speculations: 1, merged: 3, reused: 2, reusedMs: 30,
			reusedInSpeculations: 4, reusedInSpeculationsMs: 50, timing: { execUs: 19000 }, computeMs: 20,
			serve: { waitUs: 11, decideUs: 12, replayUs: 13 }, replay: true });
		const logs = path.join(dir, "speculative-action", "thinkfs");
		const events = readFileSync(path.join(logs, readdirSync(logs)[0]), "utf8").trim().split("\n").map(line => JSON.parse(line));
		expect(events.find(e => e.type === "task")?.specd).toMatchObject({ served: 1, reusedMs: 30, merged: 3 });
		expect(events.find(e => e.type === "exec_end" && e.served)).toMatchObject({
			reuse: "exact", reusedMs: 10, servedRunIds: [7, 9], readSetComplete: true,
		});
	});

	it("rejects with the SpecError of a trailers-only response", async () => {
		const client = await serve((_method, stream) => fail(stream, 14, 2, "the session is busy"));
		await expect(client.stats("s1")).rejects.toMatchObject({ code: "busy", grpcStatus: 14 });
	});

	it("answers Execute with its result event, before specd ends the stream", async () => {
		let end!: () => void;
		const client = await serve((_method, stream) => {
			stream.respond({ ":status": 200, "content-type": "application/grpc" }, { waitForTrailers: true });
			stream.on("wantTrailers", () => stream.sendTrailers({ "grpc-status": "0" }));
			stream.write(frame(new ProtoWriter().uint(1, 3, true).finish()));
			stream.write(frame(new ProtoWriter().message(4, runResult(3, writer => writer.uint(2, 1).uint(3, 0, true).uint(6, true))).finish()));
			end = () => stream.end(); // specd is still applying it
		});
		const run = await client.execute("s1", { command: "make" }, {});
		expect(run).toMatchObject({ runId: 3, served: true, exitCode: 0 });
		end();
	});

	it("reports a LOST at Flush once, through flush, and a LOST at Execute to the Actor without running the call", async () => {
		const calls: string[] = [];
		const lose = new Set(["Flush", "Execute"]);
		await serve((method, stream) => {
			calls.push(method);
			if (method === "Open") return reply(stream, new ProtoWriter().string(1, "s1"));
			if (lose.delete(method)) return fail(stream, 15, 10, `the pointer move of run 7 failed (${method})`);
			if (method === "Execute") return reply(stream, new ProtoWriter().uint(1, 8, true), new ProtoWriter().message(4, runResult(8)));
			reply(stream, new ProtoWriter()); // an empty reply message
		});
		const { workspace: specd, directory } = workspace();
		await specd.prepare();
		expect(specd.degraded).toBeUndefined();
		const first = await specd.flush();
		expect(first.lost).toContain("the pointer move of run 7 failed (Flush)");
		expect(calls.slice(1)).toEqual(["Flush", "Flush"]);
		expect((await specd.flush()).lost).toBeUndefined();
		const run = () => specd.actorExecute("make", directory, { onData: () => undefined }, "call-1");
		await expect(run()).rejects.toThrow(/run 7 failed \(Execute\).*|This command did not run/);
		expect(await run()).toEqual({ exitCode: 0 });
		expect(specd.served("call-1")).toBeUndefined();
	});

	it("runs a file tool specd leaves to Pi on the real directory: a read after a flush, a write with the session detached", async () => {
		const calls: string[] = [];
		await serve((method, stream, bytes) => {
			calls.push(method === "Close" ? `Close(${decodeFields(bytes).get(2)?.[0] === 1n})` : method);
			if (method === "Open") return reply(stream, new ProtoWriter().string(1, "s1"));
			reply(stream, new ProtoWriter()); // an empty reply message
		});
		const { workspace: specd } = workspace();
		await specd.prepare();
		const ran: string[] = [];
		expect(await specd.actor(() => specd.outside("read", { path: "photo.png" }, async () => { ran.push(calls.at(-1)!); return "read"; }))).toBe("read");
		expect(await specd.actor(() => specd.outside("write", { path: "a.txt", content: "x" }, async () => { ran.push(calls.at(-1)!); return "wrote"; }))).toBe("wrote");
		expect(await specd.actor(() => specd.outside("write", { path: "/tmp/elsewhere.txt", content: "x" }, async () => { ran.push(calls.at(-1)!); return "outside"; }))).toBe("outside");
		expect(ran).toEqual(["Flush", "Close(false)", "Open"]);
		expect(calls).toEqual(["Open", "Flush", "Flush", "Close(false)", "Open"]);
		// specd numbers runs afresh after the Open: a release of an earlier run is not sent.
		specd.release({ open: 1, id: 4 });
		await specd.close();
		expect(calls.slice(5)).toEqual(["Flush", "Stats", "Close(false)"]);
	});

	it("runs concurrent SDK callbacks in a single detached workspace and then reopens", async () => {
		const methods: string[] = [];
		await serve((method, stream) => {
			methods.push(method);
			reply(stream, new ProtoWriter().string(1, method === "Open" ? "s" : ""));
		});
		const { workspace: specd } = workspace();
		const second = Promise.withResolvers<void>();
		await Promise.all([
			specd.callback(async () => { await second.promise; expect(methods.at(-1)).toBe("Close"); }),
			specd.callback(async () => { second.resolve(); }),
		]);
		expect(methods).toEqual(["Open", "Flush", "Close", "Open"]);
	});

	it.each([2, 8])("does not bypass an ownership or divergence conflict (SpecError %i)", async code => {
		await serve((_method, stream) => fail(stream, code === 2 ? 14 : 9, code, "conflict"));
		const { workspace: specd } = workspace();
		const native = vi.fn(async () => "native");
		await expect(specd.actor(native)).rejects.toThrow(/conflict/);
		expect(native).not.toHaveBeenCalled();
	});

	it("streams output before the result and cancels the stream on abort", async () => {
		let cancelled!: () => void;
		const closed = new Promise<void>(resolve => { cancelled = resolve; });
		const client = await serve((method, stream) => {
			stream.respond({ ":status": 200, "content-type": "application/grpc" });
			stream.write(frame(new ProtoWriter().uint(1, 4, true).finish()));
			stream.write(frame(new ProtoWriter().bytesField(2, Buffer.from("partial")).finish()));
			if (method === "Speculate") stream.on("close", cancelled);
		});
		const output: string[] = [], controller = new AbortController();
		const running = client.speculate("s1", { command: "sleep 30" }, undefined, {
			onRunId: id => output.push(`run ${id}`),
			onOutput: data => { output.push(data.toString()); controller.abort(); },
		}, controller.signal);
		await expect(running).rejects.toThrow("aborted");
		expect(output).toEqual(["run 4", "partial"]);
		await closed;
	});

	it("returns the run result after streamed output", async () => {
		const client = await serve((_method, stream) => reply(stream,
			new ProtoWriter().uint(1, 9, true),
			new ProtoWriter().bytesField(3, Buffer.from("warn")),
			new ProtoWriter().message(4, new ProtoWriter().uint(1, 9).uint(2, 2).uint(4, 15, true))));
		const errors: string[] = [];
		const run = await client.speculate("s1", { command: "kill -15 $$" }, undefined, { onOutput: (data, stderr) => { if (stderr) errors.push(data.toString()); } });
		expect(run).toMatchObject({ runId: 9, termination: "signaled", signal: 15 });
		expect(errors).toEqual(["warn"]);
	});
});

describe("specd's default socket", () => {
	it("is where the daemon puts it: under XDG_RUNTIME_DIR, else under /tmp per user", () => {
		expect(defaultSpecdSocket({ XDG_RUNTIME_DIR: "/run/user/7" })).toBe("/run/user/7/specd.sock");
		expect(defaultSpecdSocket({})).toBe(`/tmp/specd-${process.getuid!()}/specd.sock`);
	});
});

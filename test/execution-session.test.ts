import { execFile } from "node:child_process";
import { aborted, promisify } from "node:util";
import { cp, link, mkdtemp, open, readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { afterEach, expect, test, vi } from "vitest";
import { fauxText, fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai";
import { createEditTool, createReadTool, createWriteTool } from "@earendil-works/pi-coding-agent";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { LocalExecutionSession } from "../src/runtime-engine.ts";
import type { ExecutionCall } from "../src/execution-session.ts";
import { registerExecutionWorld, ToolExecutionGateway, WORKSPACE_PATH_MUTATION_EFFECTS } from "../src/execution-world.ts";
import { RuntimeLifecycleLane } from "../src/runtime-lifecycle.ts";
import type { SpeculativeExecutionRoute, WorldBranch, ToolInvocation, ToolSettlement } from "../src/execution-world.ts";
import { createActorForkPlanSource } from "../src/self-speculation.ts";
import { classifyObservedSpecialPath } from "../src/linux-process-effects.ts";
import { extractOutputRegularFiles, PATTERN_AWARE_DEFAULTS, patternAwareActionSemantics, PatternAwareStore } from "../src/pattern-aware.ts";
import { cause, zeroValidationMetrics } from "../src/settlement.ts";
import { resourceWorld, systemHost } from "./agent-system-fixture.ts";
import { WorkspaceSandboxService } from "../src/workspace-sandbox.ts";
import { createSerializablePreparationBinding } from "../src/resource-version.ts";
import { toolUse } from "./model.ts";
import { temporaryDirectories } from "./filesystem.ts";
import { disposable, gated } from "./async.ts";
import { resolvePiToolInvocation } from "../src/pi-tool-invocation.ts";
import {
	createPromotableTask,
	resourceBudgetError,
	waitForForegroundIdle,
	waitForForegroundDrain,
	withForegroundPriority,
	withoutForegroundPriority,
} from "../src/primitives.ts";

const read = (name: string): ExecutionCall => ({ tool: "read", input: { path: name } });
const shared: SpeculativeExecutionRoute = { backend: "memory", fingerprint: "memory", scope: "fallback", isolation: "resource_snapshot", reuse: "shared_result" };
const exclusive: SpeculativeExecutionRoute = { ...shared, isolation: "workspace_branch", reuse: "exclusive_branch" };

function capturedText(output: string, readCurrent: () => Promise<string>): WorldBranch<string> {
	return {
		backend: shared.backend, output, resources: [], capturedBytes: Buffer.byteLength(output), executionMetrics: {},
		compatibility: { status: "compatible", backend: shared.backend, executionFingerprint: shared.fingerprint },
		validate: async () => (await readCurrent()) === output
			? { status: "valid", metrics: zeroValidationMetrics() }
			: { status: "stale", cause: cause("freshness", "changed"), metrics: zeroValidationMetrics() },
		commit: async () => output, dispose() {},
	};
}

const directories = temporaryDirectories("pi-session-contract-");
afterEach(directories.dispose);

test("joins independent handles at capacity, admits an Actor, and validates retained work across detours in both directions", async () => {
	const gate = gated();
	const cwd = await directories.create();
	const reader = createReadTool(cwd);
	for (const file of ["A", "B", "actor-first", ...Array.from({ length: 12 }, (_, i) => String(i))])
		await writeFile(path.join(cwd, file), file === "A" ? "original" : file);
	const readDisk = async (call: ExecutionCall) => {
		const output = await reader.execute("disk", { path: String(call.input.path) });
		return (output.content[0] as { text: string }).text;
	};
	const key = async (call: ExecutionCall) =>
		PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, cwd, "disk", { fingerprint: shared.fingerprint });
	const capture = (call: ExecutionCall, output: string) => capturedText(output, () => readDisk(call));
	let forks = 0;
	const captureGate = gated();
	const actorGate = gated();
	const native = vi.fn(async (call: ExecutionCall) => {
		if (call.input.path === "actor-first") await actorGate.wait();
		return readDisk(call);
	});
	const session = new LocalExecutionSession<string>({
		settings: () => ({ enabled: true, maxConcurrentActions: 1, resourceCacheMaxEntries: 32 }),
		key,
		route: async () => ({ ...shared, reserveOnMiss: true }),
		authorize: async () => ({ ok: true }),
		fork: async (call, _key, _route, _id, _signal, resources) => {
			if (call.input.path === "0") return capture(call, "0");
			await resources.acquireExecution!();
			forks++;
			await gate.wait();
			return capture(call, await readDisk(call));
		},
		capture: async (call) => {
			if (call.input.path === "actor-first") await captureGate.wait();
			return { route: shared, seal: async (output) => capture(call, output!), dispose() {} };
		},
		native,
	});
	try {
		const first = session.speculate(read("A")); const second = session.speculate(read("A")); await gate.entered;
		// The only slot is in use. A cached result from the execution world remains available.
		expect(await session.speculate(read("0")).completion).toMatchObject({ status: "completed", output: "0" });
		expect(await session.speculate(read("B")).completion).toMatchObject({ status: "rejected", reason: "concurrency_limit" });
		expect(await session.speculate(read("dependent"), { after: first.runID }).completion).toMatchObject({ status: "rejected", reason: "concurrency_limit" });
		session.release(first.runID); session.release(first.runID);
		expect(await first.completion).toMatchObject({ status: "cancelled" });
		expect(await session.execute(read("B"))).toMatchObject({ served: false });
		const actor = session.execute(read("A")); gate.release();
		expect(await second.completion).toMatchObject({ status: "completed", output: "original" });
		const produced = await actor;
		expect(produced).toMatchObject({ served: true, reuseKind: "exact", output: "original" });
		session.release(second.runID);
		for (let i = 0; i < 12; i++) await session.execute(read(String(i)));
		expect(await session.execute(read("A"))).toMatchObject({ served: true, producerRunID: produced.producerRunID });
		expect(await session.speculate(read("B")).completion).toMatchObject({ status: "completed", served: true, reuseKind: "exact" });
		const authoritative = session.execute(read("actor-first")); await captureGate.entered;
		const secondActor = session.execute(read("actor-first"));
		const follower = session.speculate(read("actor-first"));
		captureGate.release(); await actorGate.entered; actorGate.release();
		expect(await authoritative).toMatchObject({ served: false });
		expect(await secondActor).toMatchObject({ served: true, reuseKind: "exact" });
		expect(native.mock.calls.filter(([call]) => call.input.path === "actor-first")).toHaveLength(1);
		expect(await follower.completion).toMatchObject({ status: "completed", served: true, reuseKind: "exact" });
		expect(forks).toBe(1);
		await writeFile(path.join(cwd, "A"), "changed");
		expect(await session.execute(read("A"))).toMatchObject({ served: false, output: "changed" });
		expect(await session.speculate(read("A")).completion).toMatchObject({ status: "completed", served: true, output: "changed" });
	} finally { gate.release(); captureGate.release(); actorGate.release(); await session.close(); }
});

test("one reconstruction serves concurrent and later reads of an input-only capture, each with its own proof", async () => {
	const cwd = await directories.create();
	const gate = gated(), late = gated(), commit = vi.fn(async () => "unproven");
	let current = "first";
	const validate = vi.fn(async () => current);
	const reconstruct = vi.fn(async () => {
		const output = current;
		await gate.wait();
		return { output, validate: capturedText(output, validate).validate };
	});
	const session = new LocalExecutionSession<string>({
		settings: () => ({ enabled: true, maxConcurrentActions: 1, resourceCacheMaxEntries: 1 }),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, cwd, "disk", { fingerprint: shared.fingerprint }),
		effect: () => "observation",
		route: async () => shared,
		authorize: async () => ({ ok: true }),
		fork: async () => { throw new Error("unexpected fork"); },
		native: async () => "native",
		capture: async () => ({
			route: shared, inputsOnly: true, dispose() {},
			seal: async () => ({
				backend: shared.backend, inputsOnly: true, resources: [], capturedBytes: 0, executionMetrics: {},
				compatibility: { status: "compatible", backend: shared.backend, executionFingerprint: shared.fingerprint },
				reconstructionScope: "current_action", reconstruct, commit, dispose() {},
			}),
		}),
	});
	try {
		const call = read("file");
		expect((await session.execute(call)).served).toBe(false);
		const producer = session.speculate(call);
		await gate.entered;
		const consumer = session.execute(call);
		await new Promise<void>((resolve) => setImmediate(resolve));
		gate.release();
		expect(await producer.completion).toMatchObject({ status: "completed", output: "first" });
		expect(await consumer).toMatchObject({ served: true, output: "first", reuseKind: "inputs", reusedInterval: true });
		expect(await session.execute(call)).toMatchObject({ output: "first", reusedInterval: true });
		expect(reconstruct).toHaveBeenCalledTimes(1);
		expect(validate).toHaveBeenCalledTimes(3);
		validate.mockImplementationOnce(async () => {
			const seen = current;
			await late.wait();
			return seen;
		});
		const old = session.execute(call);
		await late.entered;
		current = "changed";
		expect(await session.execute(call)).toMatchObject({ output: current, reusedInterval: false });
		late.release();
		await old;
		expect(await session.execute(call)).toMatchObject({ output: current, reusedInterval: true });
		expect(reconstruct).toHaveBeenCalledTimes(2);
		expect(commit).not.toHaveBeenCalled();
	} finally { gate.release(); late.release(); await session.close(); }
});
test("closing a session drains late Actor acquisitions and finalizes shared resources once", async () => {
	const acquire = gated(2);
	const release = gated();
	const events: string[] = [];
	const cwd = await directories.create();
	for (const file of ["a", "b"]) await writeFile(path.join(cwd, file), file);
	const journal = await open(path.join(cwd, "actor.log"), "wx");
	const recorded = Promise.withResolvers<void>();
	let writes = 0;
	const capture = {
		route: shared,
		seal: async (output: string | undefined): Promise<WorldBranch<string>> => ({
			...capturedText(output!, () => readFile(path.join(cwd, output!), "utf8")),
			dispose: async () => {
				events.push("release-" + output);
				await release.wait();
				await writeFile(path.join(cwd, "released-" + output), output!);
				events.push("end-" + output);
			},
		}),
		dispose: async () => {
			events.push("capture");
			await journal.close();
			throw new Error("publisher cleanup failed after close");
		},
	};
	const session = new LocalExecutionSession<string>({
		settings: () => ({ resourceCacheMaxEntries: 8 }),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, cwd, "memory", { fingerprint: "memory" }),
		route: async () => shared, authorize: async () => ({ ok: true }),
		fork: async () => { throw new Error("unrequested speculation"); },
		capture: async () => {
			await acquire.wait();
			return capture;
		},
		native: async (call) => {
			const value = await readFile(path.join(cwd, String(call.input.path)), "utf8");
			await journal.write(value, value === "a" ? 0 : 1);
			if (++writes === 2) recorded.resolve();
			await recorded.promise;
			return value;
		},
	});
	const jobs = ["a", "b"].map((file) => session.execute(read(file)));
	try {
		await acquire.entered;
		const closed = session.close();
		expect(session.close()).toBe(closed);
		await expect(session.execute(read("late"))).rejects.toThrow("closed");
		acquire.release();
		expect((await Promise.all(jobs)).map((result) => result.output)).toEqual(["a", "b"]);
		await release.entered;
		const finished = closed.then(() => events.push("closed"));
		expect(await readFile(path.join(cwd, "actor.log"), "utf8")).toHaveLength(2);
		expect(events).not.toContain("closed");
		release.release();
		await finished;
		expect(events.filter((event) => event === "capture")).toHaveLength(1);
		expect(events.slice(0, -1).sort()).toEqual(["capture", "end-a", "end-b", "release-a", "release-b"]);
		expect(events.at(-1)).toBe("closed");
		expect((await readFile(path.join(cwd, "actor.log"), "utf8")).split("").sort()).toEqual(["a", "b"]);
		for (const key of ["a", "b"]) expect(await readFile(path.join(cwd, "released-" + key), "utf8")).toBe(key);
	} finally {
		acquire.release();
		release.release();
		await session.close();
	}
});

test("the gateway retires file leases acquired during failing cleanup before finalizing its world", async () => {
	const cwd = await directories.create();
	const lifetime = new RuntimeLifecycleLane();
	const cleanup = Promise.withResolvers<void>(), draining = Promise.withResolvers<void>();
	const last = Promise.withResolvers<void>(), queued = Promise.withResolvers<void>();
	const events: string[] = [];
	const gateway = new ToolExecutionGateway([{ ...resourceWorld(), dispose: async () => { events.push("world-closed"); } }], undefined, lifetime);
	await gateway.executeAuthoritative({ tool: "write", input: { path: "journal" } }, async () => {
		const file = await open(path.join(cwd, "journal"), "wx");
		await file.write("actor");
		const lease = { dispose() {
			events.push("lease");
			lifetime.own({ dispose: async () => {
				draining.resolve();
				await cleanup.promise;
				const suffix = await readFile(path.join(cwd, "handoff"), "utf8");
				lifetime.own({ dispose: async () => {
					queued.resolve();
					await last.promise;
					try { await file.write(suffix); } finally { await file.close(); }
					events.push("file-closed");
				} });
			} });
			throw new Error("backend release failed after transferring the file lease");
		} };
		lifetime.own(lease);
		lifetime.own(lease);
	});
	const closing = gateway.dispose();
	try {
		await draining.promise;
		await writeFile(path.join(cwd, "handoff"), "-closed");
		cleanup.resolve();
		await queued.promise;
		expect(await readFile(path.join(cwd, "journal"), "utf8")).toBe("actor");
	} finally {
		cleanup.resolve();
		last.resolve();
		await closing;
	}
	expect(events).toEqual(["lease", "file-closed", "world-closed"]);
	expect(await readFile(path.join(cwd, "journal"), "utf8")).toBe("actor-closed");
});

test("authoritative writes seal once, return their settled output and transfer one readable receipt", async () => {
	const cwd = await directories.create();
	const tool = createWriteTool(cwd);
	const receipts: string[] = [], closed: string[] = [];
	const commit = vi.fn(async () => { throw new Error("unexpected second commit"); });
	const world = registerExecutionWorld({
		id: "journal", scope: "fallback" as const, isolation: "workspace_branch" as const,
		observation: { capabilities: WORKSPACE_PATH_MUTATION_EFFECTS.capabilities, capture: async ({ args }: { args: unknown }) => {
			const file = path.join(cwd, String((args as { path: string }).path));
			const descriptor = {
				backend: "journal", resources: [file], capturedBytes: 0, executionMetrics: {},
				compatibility: { status: "indeterminate", backend: "journal", code: "native" } as const,
			};
			return { dispose() {}, seal: async (output?: ToolSettlement) => {
				const owner = await open(file, "r");
				return {
					...descriptor, output: output!, commit,
					validate: async () => ({ status: "valid" as const, metrics: zeroValidationMetrics() }),
					takeCommittedInputs: async () => {
						receipts.push(await owner.readFile("utf8"));
						const receipt = await open(file, "r");
						return { ...descriptor, inputsOnly: true as const, inputSource: receipt, commit, dispose: () => receipt.close() };
					},
					dispose: async () => { await owner.close(); closed.push(file); },
				};
			} };
		} },
	}, { operations: ["observation"], verify: async () => ({ fingerprint: cwd, externalEffects: "excluded" }) });
	await using host = disposable(systemHost(cwd, [tool], { executionWorlds: [world] }));
	await host.start();
	for (const content of ["first", "second"]) {
		await host.execute("write", { path: "A", content });
		expect(await readFile(path.join(cwd, "A"), "utf8")).toBe(content);
		expect(host.actors.at(-1)?.cache.branchEntries).toBe(0);
	}
	await expect(host.execute("write", { path: path.join("A", "child"), content: "unwritten" })).rejects.toThrow();
	expect(await readFile(path.join(cwd, "A"), "utf8")).toBe("second");
	expect(host.fallbacks).toEqual(["write", "write", "write"]);
	expect(closed).toEqual([path.join(cwd, "A"), path.join(cwd, "A")]);
	expect(receipts).toEqual(["first", "second"]);

	const args = { path: "journal", content: "actor\n" };
	const action = PI_ACTION_SEMANTICS.buildKey("write", args, cwd, "sdk")!;
	await using gateway = disposable(new ToolExecutionGateway([world]));
	const observed = await gateway.captureAuthoritativeResult(
		{ action, effect: "workspace_mutation", requirements: WORKSPACE_PATH_MUTATION_EFFECTS }, { cwd }, { args },
	);
	if (observed?.route.reuse !== "exclusive_branch") throw new Error("missing exclusive capture");
	const output = await gateway.executeAuthoritative({ tool: "write", input: args }, async () => ({
		result: await tool.execute("actor", args), isError: false,
	}));
	const branch = await observed.capture.seal(output);
	try {
		expect((await branch.validate!()).status).toBe("valid");
		expect(await Promise.all([branch.commit(), branch.commit()])).toEqual([output, output]);
		const inputs = await branch.takeCommittedInputs!(1024);
		if (!inputs) throw new Error("lost committed inputs");
		await using receipt = disposable(inputs);
		expect(await (receipt.inputSource as Awaited<ReturnType<typeof open>>).readFile("utf8")).toBe(args.content);
		expect(await branch.takeCommittedInputs!(1024)).toBeUndefined();
	} finally {
		await branch.dispose();
	}
	expect(await branch.commit()).toBe(output);
	expect(await readFile(path.join(cwd, "journal"), "utf8")).toBe(args.content);
	expect(commit).not.toHaveBeenCalled();
});

test("independent effects can commit out of order without exposing their pending parent to a reader", async () => {
	const dir = await directories.create();
	for (const file of ["a", "b"]) await writeFile(path.join(dir, file), "old\n");
	const sandbox = new WorkspaceSandboxService();
	await using f = disposable(systemHost(dir, [createEditTool(dir), createReadTool(dir)], {
		executionWorlds: [sandbox.createExecutionWorld(), resourceWorld()],
	}));
	await f.start();
	const edit = (path: string) => ({ path, edits: [{ oldText: "old", newText: path }] });
	for (const name of ["a", "b"])
		expect(await (await f.preview("edit", edit(name)))?.completion).toMatchObject({ status: "completed" });
	const readA = { path: "a" };
	expect(await (await f.preview("read", readA))?.completion).toMatchObject({
		status: "completed", output: { result: { content: [fauxText("a\n")] } },
	});
	await f.execute("edit", edit("b"));
	expect(f.fallbacks).toEqual([]);
	expect(await readFile(path.join(dir, "b"), "utf8")).toBe("b\n");
	expect((await f.execute("read", readA)).content).toEqual([fauxText("old\n")]);
	await f.execute("edit", edit("a"));
	expect((await f.execute("read", readA)).content).toEqual([fauxText("a\n")]);
	expect(f.actors.at(-1)?.settlement.provider).toMatchObject({ origin: "preview" });
	await f.finish(true);
});
test("retiring a checkpoint preserves the complete workspace of its existing descendants", async () => {
	const cwd = await directories.create();
	await using sandbox = disposable(new WorkspaceSandboxService());
	const world = sandbox.createExecutionWorld().speculation;
	const fork = async (call: ExecutionCall, parent?: WorldBranch<ToolSettlement>) => {
		const { tool: toolName, input: args } = call;
		const action = PI_ACTION_SEMANTICS.buildKey(toolName, args, cwd, "stock", {
			fingerprint: "stock", context: resolvePiToolInvocation(toolName, args, { cwd, environment: {} }),
		})!;
		return world.execute({
			action, cwd, callID: toolName + args.path, signal: new AbortController().signal, parentCheckpoint: parent?.checkpoint,
			tool: toolName === "read" ? createReadTool(cwd) : createWriteTool(cwd), toolName, args,
		});
	};
	const write = (name: string) => ({ tool: "write", input: { path: name, content: name } });
	for (const name of ["A", "B", "C"]) await writeFile(path.join(cwd, name), "before");
	await using a = disposable(await fork(write("A")));
	await using b = disposable(await fork(write("B"), a));
	await using c = disposable(await fork(write("C"), b));
	b.retireCheckpoint!();
	expect(sandbox.acceptsCheckpoint(b.checkpoint!, cwd)).toBe(false);
	await using result = disposable(await fork(read("A"), c));
	expect(result.output).toMatchObject({ result: { content: [fauxText("A")] } });
	expect(await readFile(path.join(cwd, "A"), "utf8")).toBe("before");
});
test("after reads private writes; only a proved Actor adoption exposes their effects", async () => {
	const cwd = await directories.create();
	const readTool = createReadTool(cwd);
	const writeTool = createWriteTool(cwd);
	const sandbox = new WorkspaceSandboxService();
	const forkSpy = vi.spyOn(sandbox, "fork");
	const branches = sandbox.createExecutionWorld();
	const inputs = resourceWorld();
	const target = path.join(cwd, "A");
	await writeFile(target, "before");
	const delivery = gated();
	const independent = { tool: "write", input: { path: "B", content: "changed" } };
	await writeFile(path.join(cwd, "B"), "original");
	const released: string[] = [];
	const parents: (string | undefined)[] = [];
	const write = { tool: "write", input: { path: "A", content: "after" } };
	const session = new LocalExecutionSession<ToolSettlement>({
		settings: () => ({ maxConcurrentActions: 2, resourceCacheMaxEntries: 16 }),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, cwd, "stock", {
			fingerprint: "stock", context: resolvePiToolInvocation(call.tool, call.input, { cwd, environment: {} }),
		}),
		route: async (call, _key, _signal, parent) => call.tool === "write" || parent
			? { ...exclusive, backend: branches.id, acceptsCheckpoint: (checkpoint) => branches.speculation.acceptsCheckpoint!(checkpoint, cwd) }
			: { ...shared, backend: inputs.id },
		effect: key => PI_ACTION_SEMANTICS.effect(key),
		authorize: async (call, _key, _route, _signal, recheck) => {
			if (recheck && call === independent) delivery.release();
			return { ok: true };
		},
		fork: async (call, action, route, runID, signal, resources, parent) => {
			parents.push(parent?.checkpoint?.id);
			const world = route.backend === branches.id ? branches : inputs;
			const branch = await world.speculation!.execute({
				...resources, action, cwd, callID: runID, signal, parentCheckpoint: parent?.checkpoint,
				tool: call.tool === "read" ? readTool : writeTool, toolName: call.tool, args: call.input,
			});
			if (call === independent) await delivery.wait();
			return { ...branch, dispose: async () => { released.push(runID); await branch.dispose(); } };
		},
		capture: async () => undefined,
		native: async (call, _key, signal) => ({
			result: await (call.tool === "read" ? readTool : writeTool).execute("actor", call.input as never, signal),
			isError: false,
		}),
	});
	try {
		const parent = session.speculate(write);
		const child = session.speculate(read("A"), { after: parent.runID });
		const content = (value: string) => ({ result: { content: [fauxText(value)] } });
		expect(await child.completion).toMatchObject({ status: "completed", output: content("after") });
		const before = await session.execute(read("A"));
		expect(before.output).toMatchObject(content("before"));
		if (before.served) expect(before.reuseKind).toBe("inputs");
		expect(await readFile(target, "utf8")).toBe("before");
		expect(await session.execute(write)).toMatchObject({ served: true });
		expect(await readFile(target, "utf8")).toBe("after");
		expect(released).toContain(parent.runID);
		expect(await session.execute(read("A"))).toMatchObject({ served: true, output: content("after") });
		expect(session.snapshot()).toMatchObject({ branchEntries: 0, exclusiveCandidates: 0 });
		await writeFile(path.join(cwd, "late"), "later");
		const late = session.speculate(read("late"), { after: parent.runID });
		expect(await late.completion).toMatchObject({ status: "completed", output: content("later") });
		expect(parents).toEqual([undefined, expect.any(String), undefined]);
		expect(released).toEqual([parent.runID, child.runID]);
		expect(forkSpy).not.toHaveBeenCalled();

		// Chained in-place edits and reads stay in memory; hardlinked targets fall back to a private workspace.
		const e1 = session.speculate({ tool: "write", input: { path: "A", content: "v2" } });
		const e2 = session.speculate({ tool: "write", input: { path: "A", content: "v3" } }, { after: e1.runID });
		expect(await e2.completion).toMatchObject({ status: "completed" });
		const r2 = session.speculate(read("A"), { after: e2.runID });
		expect(await r2.completion).toMatchObject({ status: "completed", output: content("v3") });
		expect(forkSpy).not.toHaveBeenCalled();
		expect(await session.execute({ tool: "write", input: { path: "A", content: "v2" } })).toMatchObject({ served: true });
		expect(await session.execute({ tool: "write", input: { path: "A", content: "v3" } })).toMatchObject({ served: true });
		// Releasing an adopted reparented child handle still allows successors (`after: e2`) to run on the committed live workspace.
		session.release(e2.runID);
		const afterE2 = session.speculate(read("A"), { after: e2.runID });
		expect(await afterE2.completion).toMatchObject({ status: "completed", output: content("v3") });
		session.release(afterE2.runID);
		expect(await session.execute(read("A"))).toMatchObject({ served: true, output: content("v3") });
		expect(await readFile(target, "utf8")).toBe("v3");
		// An exact child with its own live base is deliverable even if its parent is still pending.
		const pendingParent = session.speculate({ tool: "write", input: { path: "A", content: "pending" } });
		const other = session.speculate(independent, { after: pendingParent.runID });
		try {
			await delivery.entered;
			expect(await session.execute(independent)).toMatchObject({ served: true, producerRunID: other.runID });
			expect(await readFile(path.join(cwd, "B"), "utf8")).toBe("changed");
			expect(await readFile(target, "utf8")).toBe("v3");
		} finally {
			delivery.release();
			session.release(other.runID);
			session.release(pendingParent.runID);
		}
		await link(target, path.join(cwd, "A-alias"));
		const linked = session.speculate({ tool: "write", input: { path: "A", content: "v4" } });
		expect(await linked.completion).toMatchObject({ status: "completed" });
		expect(forkSpy).toHaveBeenCalledTimes(1);
		session.release(linked.runID);

		await using host = disposable(systemHost(cwd, [readTool], { executionSession: session }));
		await host.start("producer");
		const preview = await host.preview("read", { path: "late" });
		expect(await preview?.completion).toMatchObject({ status: "completed" });
		await host.finish();
		const forks = parents.length;
		expect(session.snapshot().resultEntries).toBeGreaterThan(0);
		await host.start("consumer");
		expect((await host.execute("read", { path: "late" })).content).toEqual([fauxText("later")]);
		expect(parents).toHaveLength(forks);
		expect(host.fallbacks).toEqual([]);

		// Branch-scoped prepare honors invocation.filesystemRoot (e.g. captured grep checking ancestor .git above cwd).
		const fsRoot = path.parse(cwd).root;
		const rootProbe = createSerializablePreparationBinding({ namespace: "test.root-probe" }, (v) => typeof v === "boolean");
		const probeInvocation: ToolInvocation = {
			executor: "probe",
			filesystemRoot: fsRoot,
			filesystem: async (view) => {
				const found = await view.prepare!(
					rootProbe,
					"root-git",
					async (inputs) => ({ value: await inputs.exists!(path.join(fsRoot, ".git")), bytes: 1, dispose() {} }),
					async (value) => value,
				);
				return { result: { content: [fauxText(String(found))], details: {} }, isError: false };
			},
		};
		const probeAction = PI_ACTION_SEMANTICS.buildKey("read", { path: "late" }, cwd, "probe", {
			fingerprint: "probe",
			context: probeInvocation,
		})!;
		const probeBranch = await branches.speculation.execute({
			action: probeAction, cwd, callID: "probe-root", signal: new AbortController().signal,
			tool: readTool, toolName: "read", args: { path: "late" },
		});
		try {
			expect((probeBranch.output!.result as { content: { text: string }[] }).content[0]?.text).toMatch(/^(true|false)$/);
		} finally {
			await probeBranch.dispose();
		}
	} finally {
		await session.close();
		await sandbox.dispose();
	}
});

test("releasing caller handles withdraws caller wait without aborting independent in-flight cache fills", async () => {
	const gates = { old: gated(), shared: gated(), fresh: gated(), opening: gated() };
	const keyFor = (command: string) => PI_ACTION_SEMANTICS.buildKey("bash", { command }, process.cwd(), "m", { fingerprint: exclusive.fingerprint })!;
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 1 << 20 }),
		key: async (c) => keyFor(String(c.input.command)),
		route: async (call) => call.input.command === "opening" ? gates.opening.wait().then(() => exclusive) : exclusive,
		authorize: async () => ({ ok: true }),
		capture: async () => undefined,
		native: async (c) => String(c.input.command),
		fork: async (c, _k, _r, _id, sig) => {
			const cmd = String(c.input.command) as keyof typeof gates;
			await Promise.race([gates[cmd].wait(), aborted(sig, gates[cmd])]);
			sig.throwIfAborted();
			return capturedText(cmd, async () => cmd);
		},
	});
	try {
		const rOld = session.speculate({ tool: "bash", input: { command: "old" } });
		const rShared = session.speculate({ tool: "bash", input: { command: "shared" } });
		const rFresh = session.speculate({ tool: "bash", input: { command: "fresh" } });
		await Promise.all([gates.old.entered, gates.shared.entered, gates.fresh.entered]);
		const rCoOwner = session.speculate({ tool: "bash", input: { command: "shared" } });
		const waiting = session.speculate({ tool: "bash", input: { command: "shared" } });
		await new Promise((resolve) => setImmediate(resolve));
		session.release(rOld.runID);
		const key = keyFor("shared");
		const opening = session.speculate({ tool: "bash", input: { command: "opening" } });
		await gates.opening.entered;
		expect(session.fulfill(opening.runID, key)).toBe(false);
		expect(session.fulfill(opening.runID, keyFor("opening"))).toBe(true);
		gates.opening.release();
		expect(await opening.completion).toMatchObject({ status: "cancelled" });
		expect(session.fulfill(rFresh.runID, key)).toBe(false);
		expect(session.fulfill(waiting.runID, key)).toBe(true);
		expect(session.fulfill(rShared.runID, key)).toBe(true);
		expect(session.fulfill(rShared.runID, key)).toBe(false);
		expect(await waiting.completion).toMatchObject({ status: "cancelled" });
		expect(await rOld.completion).toMatchObject({ status: "cancelled" });
		expect(await rShared.completion).toMatchObject({ status: "cancelled" });
		for (const gate of Object.values(gates)) gate.release();
		expect(await rCoOwner.completion).toMatchObject({ status: "completed", output: "shared" });
		expect(session.fulfill(rCoOwner.runID, key)).toBe(false);
		expect(await rFresh.completion).toMatchObject({ status: "completed", output: "fresh" });
		await session.flush();
		expect(await session.execute({ tool: "bash", input: { command: "old" } })).toMatchObject({ served: true, output: "old" });
	} finally {
		for (const g of Object.values(gates)) g.release();
		await session.close();
	}
});

test("handles unadoptable exclusive branches, preserves active parent branches, and enforces coalesced-handle and cache-admission invariants", async () => {
	const unadoptable: SpeculativeExecutionRoute = { ...exclusive, adoptable: () => false };
	const disposed: string[] = [];
	const cwd = await directories.create();
	const snapshots = await directories.create();
	const root = (name: string) => path.join(cwd, name);
	const sourceFiles: Record<string, string> = {
		"oversize-flight.txt": "x".repeat(32768), "oversize.txt": "z".repeat(32768),
		"derived-small.txt": "small derived file", "huge-view.txt": "v".repeat(32768),
		"small-1.txt": "small original", "snap-good.txt": "captured", "snap-exhausted.txt": "over budget",
	};
	await Promise.all(Object.entries(sourceFiles).map(([name, value]) => writeFile(root(name), value)));
	await writeFile(root("report.cjs"), 'require("node:fs").writeFileSync("ran.txt", "ran"); process.stdout.write("ran")');
	const runCommand = async (workspace: string) =>
		(await promisify(execFile)(process.execPath, [root("report.cjs")], { cwd: workspace })).stdout;
	let maxEntries = 8;
	let flightBuilds = 0;
	let bash = gated();
	const flightGate = gated(), authGate = gated();
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: maxEntries, resourceCacheMaxBytes: 4096 }),
		effect: (key) => PI_ACTION_SEMANTICS.effect(key),
		adoptable: (call) => call.tool !== "bash",
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, cwd, "files", { fingerprint: shared.fingerprint }),
		route: async (call) => call.tool === "bash" ? unadoptable : call.tool === "write" ? exclusive : shared,
		authorize: async (call, _key, _route, _signal, actor) => {
			if (actor && call.input.path === "oversize-flight.txt") await authGate.wait();
			return { ok: true };
		},
		capture: async () => undefined,
		native: async (call) => {
			if (call.tool === "bash") return runCommand(cwd);
			if (call.input.path === "oversize-flight.txt") flightBuilds++;
			return readFile(root(String(call.input.path)), "utf8");
		},
		fork: async (call, _key, route, runID, signal, _resources, parent) => {
			const name = String(call.input.path ?? "ran.txt");
			if (call.tool === "bash") {
				await Promise.race([bash.wait(), aborted(signal, bash)]);
				signal.throwIfAborted();
			}
			if (name === "oversize-flight.txt") {
				flightBuilds++;
				await flightGate.wait();
			}
			const workspace = await mkdtemp(path.join(snapshots, "branch-"));
			if (parent?.checkpoint) await cp(parent.checkpoint.id, workspace, { recursive: true });
			let output: string;
			if (call.tool === "bash") {
				output = await runCommand(workspace);
			} else if (call.tool === "write") {
				await writeFile(path.join(workspace, name), String(call.input.content));
				output = await readFile(path.join(workspace, name), "utf8");
			} else {
				await cp(root(name), path.join(workspace, name));
				output = await readFile(path.join(workspace, name), "utf8");
			}
			const staged = path.join(workspace, name);
			const snapshot = name.startsWith("snap-");
			if (snapshot) {
				for (const file of ["derived-small.txt", "huge-view.txt"]) await cp(root(file), path.join(workspace, file));
			}
			return {
				...capturedText(output, () => readFile(call.tool === "read" ? root(name) : staged, "utf8")),
				resources: [root(name)],
				checkpoint: { id: workspace, backend: route.backend, lineage: workspace, depth: (parent?.checkpoint?.depth ?? 0) + 1 },
				commit: async () => { if (call.tool === "write") await cp(staged, root(name)); return output; },
				dispose: async () => { await rm(workspace, { recursive: true, force: true }); disposed.push(runID); },
				...(snapshot ? {
					reconstructionScope: "current_action" as const,
					inputResources: [{ path: cwd, descendants: true }],
					reconstruct: async (req: { args: unknown }) => {
						if (name === "snap-exhausted.txt") throw resourceBudgetError("resource_snapshot_budget_exceeded", true);
						const target = String((req.args as { path: string }).path);
						if (target !== "huge-view.txt" && target !== "derived-small.txt") return undefined;
						const bytes = await readFile(path.join(workspace, target));
						if (!bytes.equals(await readFile(root(target)))) return undefined;
						return { output: bytes.toString(), capturedBytes: bytes.byteLength };
					},
				} : {}),
			};
		},
	});
	try {
		for (const withChild of [false, true]) {
			bash = gated();
			const parent = session.speculate({ tool: "bash", input: { command: `node report.cjs ${withChild}` } });
			const child = withChild ? session.speculate({ tool: "write", input: { path: "out.txt", content: "next" } }, { after: parent.runID }) : undefined;
			await bash.entered;
			expect(await session.execute({ tool: "bash", input: { command: `node report.cjs ${withChild}` } })).toMatchObject({ output: "ran", served: false });
			expect(await readFile(root("ran.txt"), "utf8")).toBe("ran");
			bash.release();
			if (withChild) {
				expect(await parent.completion).toMatchObject({ status: "completed", output: "ran" });
				expect(await child!.completion).toMatchObject({ status: "completed", output: "next" });
				session.release(child!.runID);
			} else expect(await parent.completion).toMatchObject({ status: "rejected", reason: "candidate_failed" });
			session.release(parent.runID);
		}
		await session.flush(); disposed.length = 0; maxEntries = 1;
		const h1 = session.speculate({ tool: "write", input: { path: "shared.txt", content: "v1" } });
		expect((await h1.completion).status).toBe("completed");
		const h2 = session.speculate({ tool: "write", input: { path: "shared.txt", content: "v1" } });
		expect(await h2.completion).toMatchObject({ status: "completed", served: true });
		const detour = session.speculate({ tool: "write", input: { path: "detour.txt", content: "v1" } });
		expect((await detour.completion).status).toBe("completed");
		expect(session.snapshot().branchEntries).toBe(1); expect(disposed).not.toContain(detour.runID);
		const fromDetour = session.speculate({ tool: "write", input: { path: "detour-2.txt", content: "v2" } }, { after: detour.runID });
		expect(await fromDetour.completion).toMatchObject({ status: "completed", output: "v2" });
		const childFromFirst = session.speculate({ tool: "write", input: { path: "shared.txt", content: "v2" } }, { after: h1.runID });
		expect(await childFromFirst.completion).toMatchObject({ status: "completed", output: "v2" });
		for (const h of [fromDetour, detour]) session.release(h.runID);
		await session.flush(); expect(disposed).toContain(detour.runID);
		for (const h of [childFromFirst, h1, h2]) session.release(h.runID);
		await session.flush();
		const flight = session.speculate(read("oversize-flight.txt")); await flightGate.entered;
		const joined = session.execute(read("oversize-flight.txt")); await authGate.entered;
		flightGate.release(); expect((await flight.completion).status).toBe("completed");
		session.release(flight.runID); expect(session.snapshot()).toMatchObject({ resultEntries: 0, resultBytes: 0 });
		authGate.release(); expect(await joined).toMatchObject({ output: "x".repeat(32768), served: true });
		expect(flightBuilds).toBe(1);
		expect((await session.execute(read("oversize-flight.txt"))).served).toBe(false);
		expect(flightBuilds).toBe(2);
		maxEntries = 4;
		for (const p of ["small-1.txt", "snap-good.txt", "snap-exhausted.txt"]) {
			await session.speculate(read(p)).completion;
			expect((await session.execute(read(p))).served).toBe(true);
		}
		expect(await session.execute(read("derived-small.txt"))).toMatchObject({ output: "small derived file", served: true });
		expect((await session.execute(read("huge-view.txt"))).served).toBe(true);
		const bigSpec = session.speculate(read("oversize.txt")); await bigSpec.completion; session.release(bigSpec.runID);
		expect(await session.execute(read("small-1.txt"))).toMatchObject({ output: "small original", served: true });
		expect(await session.execute(read("derived-small.txt"))).toMatchObject({ output: "small derived file", served: true, reusedInterval: true });
	} finally { bash.release(); flightGate.release(); authGate.release(); await session.close(); }

	const dir = await directories.create();
	const names = ["alpha", "beta"];
	for (const name of names) await writeFile(path.join(dir, name), name[0]!.repeat(32768));
	await writeFile(path.join(dir, "small.txt"), "hello\n");
	let hostCap = 1;
	let hostBytes = 8192;
	let useDrafter = false;
	const spiedRead = createReadTool(dir);
	const readSpy = vi.spyOn(spiedRead, "execute");
	const sandbox = new WorkspaceSandboxService();
	const fork = createActorForkPlanSource();
	const host = systemHost(
		dir,
		[createWriteTool(dir), spiedRead],
		{
			actorForkPlanSource: fork,
			executionWorlds: [sandbox.createExecutionWorld(), resourceWorld()],
			complete: async (_model, context) => {
				const results = context.messages.filter((m) => m.role === "toolResult");
				if (!results.length) return toolUse("write", { path: "dep.txt", content: "chained\n" }, { id: "dw" });
				if (results.length === 1) return toolUse("read", { path: "dep.txt" }, { id: "dr" });
				return fauxAssistantMessage("done");
			},
			getSettings: () => ({
				enabled: true, drafterEnabled: useDrafter, drafterMaxDepth: 1, candidateLimit: 2, maxConcurrentActions: 2,
				resourceCacheMaxEntries: hostCap, resourceCacheMaxBytes: hostBytes,
				patternAware: { enabled: false }, prepareObservedOperations: false,
				selfSpeculation: { enabled: true, forkEnabled: true, forkActionEnabled: true, forkTransport: "sidecar" },
			}),
		},
	);
	try {
		await host.start("turn-1");
		const previewSignal = new AbortController();
		for (const name of names) expect((await (await host.preview("read", { path: name }, previewSignal.signal, `p-${name}`))?.completion)?.status).toBe("completed");
		previewSignal.abort(); await host.finish();
		expect(host.events.at(-1)?.cache).toMatchObject({ resultEntries: 0, resultBytes: 0 });
		await host.start("turn-2");
		for (const name of names) await host.execute("read", { path: name }, undefined, `a-${name}`);
		expect(host.fallbacks).toHaveLength(2); await host.finish();
		hostBytes = 65536; readSpy.mockClear(); host.fallbacks.length = 0;
		fork.startTurn("t-wr"); await host.start("t-wr");
		const write = { id: "w", index: 0, tool: "write", input: { path: "note.txt", content: "fresh\n" } };
		fork.emit("t-wr", [{ id: "g1", probeAttempt: 1, calls: [write] }]);
		await host.ready(["note.txt"]);
		fork.publish("t-wr", [{ id: "g2", probeAttempt: 2, calls: [write] }]);
		await host.execute("write", { path: "note.txt", content: "fresh\n" }, undefined, "aw");
		expect((await host.execute("read", { path: "note.txt" }, undefined, "ar")).content[0]).toMatchObject({ type: "text", text: expect.stringContaining("fresh") });
		expect(readSpy).not.toHaveBeenCalled();
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "inputs" } });
		expect(host.materialized.filter(c => c.turnID === "t-wr" && c.source === "self-speculation")).toHaveLength(1);
		await host.finish();
		hostCap = 512; fork.startTurn("t-roots"); await host.start("t-roots");
		fork.publish("t-roots", [{ id: "roots", calls: [
			{ id: "w1", index: 0, tool: "write", input: { path: "r1.txt", content: "one\n" } },
			{ id: "w2", index: 1, tool: "write", input: { path: "r2.txt", content: "two\n" } },
		] }]);
		await host.ready(["r1.txt", "r2.txt"]);
		await host.execute("write", { path: "r1.txt", content: "one\n" }, undefined, "aw1");
		expect((await (await host.preview("read", { path: "small.txt" }, undefined, "ps"))?.completion)?.status).toBe("completed");
		await host.finish();
		expect(host.events.at(-1)?.cache).toMatchObject({ branchEntries: 1, resultEntries: 3 });
		await host.start("t-roots-2");
		await host.execute("read", { path: "small.txt" }, undefined, "as");
		await host.execute("write", { path: "r2.txt", content: "two\n" }, undefined, "aw2");
		expect(host.fallbacks).toEqual([]);
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "exact" } });
		await host.finish();
		useDrafter = true; await host.start("t-dep"); await host.ready(2, "drafter"); await host.finish();
		expect(host.events.at(-1)?.cache.branchEntries).toBe(2);
		useDrafter = false; await host.start("t-dep-2");
		await host.execute("write", { path: "dep.txt", content: "chained\n" }, undefined, "adw");
		await host.execute("read", { path: "dep.txt" }, undefined, "adr");
		expect(host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "speculative", match: { kind: "exact" } });
		expect(host.actors.at(-1)?.computation?.hiddenComputeMs).toBeGreaterThan(0);
	} finally { await host.dispose(); await sandbox.dispose(); }
});
test("exclusive_branch skips in-flight unbounded runs without aborting producers, adopts settled runs with timeout checks, joins workspace_mutation in-flight, and keeps transient lock conflicts unpoisoned", async () => {
	const route: SpeculativeExecutionRoute = {
		backend: "linux_process_reuse",
		fingerprint: "sandbox",
		scope: "runtime",
		isolation: "runtime_sandbox",
		reuse: "exclusive_branch",
	};
	const gates = { running: gated(), live: gated(), write: gated(), unadopt: gated(), transient: gated(), sealing: gated() };
	const rejections: string[] = [];
	const boostEvents: string[] = [];
	let transientAttempts = 0;
	const joined = Promise.withResolvers<void>();
	const runningBad = Promise.withResolvers<{ signal: AbortSignal; invalidate(): void; release(): void }>();
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, { fingerprint: "sandbox" }),
		effect: (key) => PI_ACTION_SEMANTICS.effect(key),
		route: async () => route,
		authorize: async (call, _key, _route, _signal, reuse) => {
			if (reuse && call.input.command === "bad") joined.resolve();
			return { ok: true };
		},
		capture: async () => undefined,
		native: async (call) => `native:${call.tool}:${(call.input as { command?: string; path?: string }).command ?? (call.input as { path?: string }).path}`,
		fork: async (call, _key, _route, _runID, signal, resources) => {
			const cmd = (call.input as { command?: string }).command;
			if (call.tool === "write") {
				const off = resources.lease?.onBoost((boosted) => {
					boostEvents.push(boosted ? "start:true" : "stop");
				});
				try {
					await Promise.race([gates.write.wait(), aborted(signal, gates.write)]);
				} finally {
					off?.();
				}
			} else if (cmd === "running") {
				await Promise.race([gates.running.wait(), aborted(signal, gates.running)]);
			} else if (cmd === "started_live") {
				resources.lease?.markProcess("started", performance.now());
				const off = resources.lease?.onBoost((boosted) => {
					boostEvents.push(boosted ? "bash:start" : "bash:stop");
				});
				try {
					await Promise.race([gates.live.wait(), aborted(signal, gates.live)]);
				} finally {
					off?.();
				}
			} else if (cmd === "settled_slow" || cmd === "publishing") {
				const start = performance.now();
				resources.lease?.markProcess("started", start);
				resources.lease?.markProcess("exited", start + 2_500);
				if (cmd === "publishing") {
					const off = resources.lease?.onBoost((boosted) => { if (boosted) gates.sealing.release(); });
					try {
						await gates.sealing.wait();
					} finally {
						off?.();
					}
				}
			} else if (cmd === "bad") {
				const release = resources.lease?.retain() ?? (() => {});
				runningBad.resolve({
					signal,
					invalidate: () => resources.onUnadoptable?.("mutable_host_input"),
					release,
				});
				await Promise.race([gates.unadopt.wait(), aborted(signal, gates.unadopt)]);
			} else if (cmd === "transient_lock") {
				if (++transientAttempts === 1) {
					resources.onUnadoptable?.("taint:ipc", { transient: true });
					await Promise.race([gates.transient.wait(), aborted(signal, gates.transient)]);
				}
			}
			signal.throwIfAborted();
			return {
				...capturedText("spec", async () => "spec"),
				backend: route.backend,
				compatibility: { status: "compatible", backend: route.backend, executionFingerprint: route.fingerprint },
				resources: [],
				commit: async () => "spec",
				dispose: async () => {},
			};
		},
		rejection: (_call, r) => { rejections.push(r.cause.code); },
	});
	try {
		// Unstarted root exclusive_branch transfers launch ownership to Actor on the same entry; peers & continuations follow.
		const runCall: ExecutionCall = { tool: "bash", input: { command: "running" } };
		const h1 = session.speculate(runCall);
		await gates.running.entered;
		const h1Peer = session.speculate(runCall);
		const afterTaken = session.speculate({ tool: "bash", input: { command: "settled" } }, { after: h1.runID });
		expect(await session.execute(runCall)).toMatchObject({ output: "native:bash:running", served: true, reuseKind: "exact", producerRunID: h1.runID });
		expect(await h1.completion).toMatchObject({ status: "completed", output: "native:bash:running", producerRunID: h1.runID });
		expect(await h1Peer.completion).toMatchObject({ status: "completed", output: "native:bash:running", served: true, producerRunID: h1.runID });
		expect(await afterTaken.completion).toMatchObject({ status: "completed", output: "spec" });
		expect(boostEvents).toEqual([]);

		// Already-launched root exclusive_branch retains speculative ownership and joins with foreground priority boost.
		const startedCall: ExecutionCall = { tool: "bash", input: { command: "started_live" } };
		const hLive = session.speculate(startedCall);
		await gates.live.entered;
		setTimeout(() => gates.live.release(), 25);
		expect(await session.execute(startedCall)).toMatchObject({ output: "spec", served: true, producerRunID: hLive.runID });
		expect(await hLive.completion).toMatchObject({ status: "completed", output: "spec" });
		expect(boostEvents).toEqual(["bash:start", "bash:stop"]);
		boostEvents.length = 0;

		// Settled exclusive_branch is adopted immediately from cache, while sealed timeout budget is still enforced.
		const settledCall: ExecutionCall = { tool: "bash", input: { command: "settled" } };
		expect(await session.speculate(settledCall).completion).toMatchObject({ status: "completed" });
		expect(await session.execute(settledCall)).toMatchObject({ output: "spec", served: true });

		const slowCall: ExecutionCall = { tool: "bash", input: { command: "settled_slow" } };
		expect(await session.speculate(slowCall).completion).toMatchObject({ status: "completed" });
		expect(await session.execute({ tool: "bash", input: { command: "settled_slow", timeout: 1 } })).toMatchObject({
			output: "native:bash:settled_slow",
			served: false,
		});
		expect(rejections).toContain("timeout_budget_exceeded");

		const publishing = { tool: "bash", input: { command: "publishing" } };
		const seal = session.speculate(publishing);
		await gates.sealing.entered;
		const limited = await session.execute({ tool: "bash", input: { command: "publishing", timeout: 1 } });
		expect(limited.served).toBe(false);
		expect(await session.execute(publishing)).toMatchObject({ served: true, producerRunID: seal.runID });
		// In-process workspace_mutation exclusive_branch joins in-flight with priority boost and deduplicates peers.
		const writeCall: ExecutionCall = { tool: "write", input: { path: "in-flight.txt", content: "hi" } };
		const hw1 = session.speculate(writeCall);
		const hw2 = session.speculate(writeCall);
		await gates.write.entered;
		setTimeout(() => gates.write.release(), 25);
		expect(await session.execute(writeCall)).toMatchObject({ output: "spec", served: true });
		await Promise.all([hw1.completion, hw2.completion]);
		expect(boostEvents).toEqual(["start:true", "stop"]);

		const badCall: ExecutionCall = { tool: "bash", input: { command: "bad" } };
		const h3 = session.speculate(badCall);
		const running = await runningBad.promise;
		const peer = session.speculate(badCall);
		await joined.promise;
		running.invalidate();
		for (const handle of [h3, peer])
			expect(await handle.completion).toMatchObject({ status: "rejected", reason: "process_provenance_indeterminate" });
		expect(running.signal.aborted).toBe(false);
		running.release();
		expect(running.signal.aborted).toBe(true);
		const h3Dup = session.speculate(badCall);
		expect(await h3Dup.completion).toMatchObject({ status: "rejected", reason: "process_provenance_indeterminate" });
		const t0 = performance.now();
		expect(await session.execute(badCall)).toMatchObject({ output: "native:bash:bad", served: false });
		expect(performance.now() - t0).toBeLessThan(150);
		expect(rejections).toContain("process_provenance_indeterminate");

		// Transient lock conflict rejects the current run without poisoning repeat speculation on the same key.
		const lockCall: ExecutionCall = { tool: "bash", input: { command: "transient_lock" } };
		const hLock1 = session.speculate(lockCall);
		await gates.transient.entered;
		expect(await hLock1.completion).toMatchObject({ status: "rejected", reason: "process_provenance_indeterminate" });
		expect(await session.speculate(lockCall).completion).toMatchObject({ status: "completed", output: "spec" });
	} finally {
		gates.sealing.release();
		gates.running.release();
		gates.live.release();
		gates.write.release();
		gates.unadopt.release();
		gates.transient.release();
		await session.close();
	}
});
test("joining an already parked producer wakes only that producer during foreground work", async () => {
	let unrelatedFinished = false;
	const unrelated = await withForegroundPriority(async () => {
		const background = createPromotableTask(() => waitForForegroundIdle().then(() => { unrelatedFinished = true; }));
		const needed = createPromotableTask(() => waitForForegroundIdle());
		await needed.join();
		expect(unrelatedFinished).toBe(false);
		return background;
	});
	await unrelated.promise;
	expect(unrelatedFinished).toBe(true);
});
test("foreground joining a background promotable task inherits priority without deadlocking on waitForForegroundDrain", async () => {
	const started = gated();
	const shared = createPromotableTask(async () => {
		await started.wait();
		await waitForForegroundDrain();
		return "promoted-ok";
	});
	await started.entered;
	const res = await withForegroundPriority(async () => {
		started.release();
		const value = await shared.join();
		// Non-promotable background cleanup drained inside withoutForegroundPriority also completes without deadlock.
		const drained = await withoutForegroundPriority(() => waitForForegroundDrain().then(() => "drained-ok"));
		return [value, drained];
	});
	expect(res).toEqual(["promoted-ok", "drained-ok"]);
});
test("pattern_aware preheats observation file-input coverage across multi-tool batches without heuristic suppression", () => {
	const cwd = process.cwd();
	const store = new PatternAwareStore(PATTERN_AWARE_DEFAULTS, patternAwareActionSemantics(PI_ACTION_SEMANTICS, cwd));
	for (const [turn, file, extra] of [
		["t1", "a.ts", {}],
		["t2", "b.ts", { offset: 120, limit: 60 }],
		["t3", "c.ts", { offset: 10, limit: 50 }],
	] as const) {
		store.observe({ sessionID: "s1", turnID: turn + "a", tool: "bash", input: { command: "grep " + file }, outcome: "success", outputPaths: [file] });
		store.observe({ sessionID: "s1", turnID: turn + "b", tool: "read", input: { path: file, ...extra }, outcome: "success" });
	}
	store.observeBatch([
		{ sessionID: "s1", turnID: "t4a", tool: "bash", input: { command: "grep d.ts" }, outcome: "success", outputPaths: ["d.ts"] },
		{ sessionID: "s1", turnID: "t4a", tool: "grep", input: { pattern: "x" }, outcome: "success", outputPaths: ["g.ts"] },
	]);
	expect(store.predict("s1")).toMatchObject([
		{ tool: "read", input: { path: "d.ts" }, inputCoverage: true, horizon: 0, depth: 1 },
		{ tool: "read", input: { path: "g.ts" }, inputCoverage: true, horizon: 0, depth: 1 },
	]);
	const [afterCand] = store.predictAfterBatch("s1", [
		{ sessionID: "s1", turnID: "t5a", tool: "bash", input: { command: "grep e.ts" }, outcome: "success", outputPaths: ["e.ts"] },
		{ sessionID: "s1", turnID: "t5a", tool: "grep", input: { pattern: "y" }, outcome: "success" },
	]);
	expect(afterCand).toMatchObject({ tool: "read", input: { path: "e.ts" }, horizon: 1, latestHorizon: 1, inputCoverage: true, depth: 1 });
	// Already-read file is not re-emitted until a mutation invalidates readFiles.
	store.observe({ sessionID: "s1", turnID: "t5b", tool: "bash", input: { command: "grep a.ts" }, outcome: "success", outputPaths: ["a.ts"] });
	expect(store.predict("s1")).toEqual([]);
	store.observe({ sessionID: "s1", turnID: "t5c", tool: "edit", input: { path: "a.ts" }, outcome: "success" });
	store.observe({ sessionID: "s1", turnID: "t5d", tool: "bash", input: { command: "grep a.ts" }, outcome: "success", outputPaths: ["a.ts"] });
	expect(store.predict("s1")[0]).toMatchObject({ tool: "read", input: { path: "a.ts" } });
	const fork = createActorForkPlanSource();
	fork.startTurn("t-defer");
	fork.bindActorRequest("t-defer");
	// Single-slot backpressure probes immediately on delta arrival and coalesces deltas while a probe is in flight.
	const first = fork.observeActorDelta("t-defer", { type: "thinking_delta", contentIndex: 0, delta: "Check foo.py", partial: {} as never });
	expect(first).toMatchObject({ attempt: 1, outputChunks: 1, reasoning: "Check foo.py" });
	expect(fork.observeActorDelta("t-defer", { type: "thinking_delta", contentIndex: 0, delta: " next step", partial: {} as never })).toBeUndefined();
	expect(fork.finishProbe("t-defer")).toBe(false);
	expect(fork.claimPendingProbe("t-defer")).toMatchObject({ attempt: 2, outputChunks: 2, reasoning: "Check foo.py next step" });
	expect(fork.finishProbe("t-defer")).toBe(false);
	expect(fork.claimPendingProbe("t-defer")).toBeUndefined();
});
test("hard concurrency limits apply equally without source preemption and adopted root writes allow post-release continuation", async () => {
	const slowGate = gated();
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 1, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 1 << 20 }),
		effect: (k) => (k.tool === "write" ? "workspace_mutation" : "observation"),
		key: async (c) => PI_ACTION_SEMANTICS.buildKey(c.tool, c.input, process.cwd(), "memory", { fingerprint: shared.fingerprint }),
		route: async (c) => (c.tool === "write" ? exclusive : shared),
		authorize: async () => ({ ok: true }),
		fork: async (c, _k, _r, _id, sig) => {
			if (c.input.path === "slow") {
				await Promise.race([slowGate.wait(), aborted(sig, slowGate)]);
				sig.throwIfAborted();
			}
			return capturedText(String(c.input.path), async () => String(c.input.path));
		},
		capture: async () => undefined,
		native: async (c) => String(c.input.path),
	});
	try {
		const spec = session.speculate({ tool: "read", input: { path: "slow" }, id: "guess" });
		await slowGate.entered;
		expect(await session.speculate({ tool: "read", input: { path: "other" }, id: "preview" }).completion).toMatchObject({
			status: "rejected",
			reason: "concurrency_limit",
		});
		// Releasing the handle withdraws caller interest while the running root fill completes into cache.
		session.release(spec.runID);
		expect(await spec.completion).toMatchObject({ status: "cancelled" });
		slowGate.release();
		expect(await session.execute({ tool: "read", input: { path: "slow" } })).toMatchObject({ served: true, output: "slow" });
		const prev = session.speculate({ tool: "write", input: { path: "w", content: "1" }, id: "preview" });
		expect(await prev.completion).toMatchObject({ status: "completed", output: "w" });
		expect((await session.execute({ tool: "write", input: { path: "w", content: "1" } })).served).toBe(true);
		session.release(prev.runID);
		const cont = session.speculate({ tool: "read", input: { path: "next" }, id: "cont" }, { after: prev.runID });
		expect(await cont.completion).toMatchObject({ status: "completed", output: "next" });
	} finally {
		slowGate.release();
		await session.close();
	}
});
test("effect-free exclusive branches unwind dependent continuations to root while mutating branches preserve parent isolation", async () => {
	const started = gated();
	const output = Promise.withResolvers<void>();
	let retiring: AbortSignal | undefined;
	let childForks = 0;
	let nativeCalls = 0;
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 1 << 20 }),
		effect: (k) => (k.tool === "bash" ? "unbounded" : "observation"),
		key: async (c) => PI_ACTION_SEMANTICS.buildKey(c.tool, c.input, process.cwd(), "memory", { fingerprint: exclusive.fingerprint }),
		route: async () => exclusive,
		authorize: async () => ({ ok: true }),
		fork: async (c, _k, _r, id, signal, resources, parent) => {
			if (c.input.command === "partial") {
				retiring = signal;
				resources.onUnadoptable?.("lost_root", { pendingOutputs: [output.promise] });
				await aborted(signal, output);
				signal.throwIfAborted();
			}
			if (c.input.command === "successor") await started.wait();
			if (c.input.command === "child") childForks++;
			const effectFree = c.input.command !== "mutate";
			return {
				...capturedText(String(c.input.command), async () => String(c.input.command)),
				effectFree,
				checkpoint: { id, backend: exclusive.backend, lineage: id, depth: (parent?.checkpoint?.depth ?? -1) + 1 },
			};
		},
		capture: async () => undefined,
		native: async (c) => (nativeCalls++, `native:${String(c.input.command)}`),
	});
	try {
		const ro1 = session.speculate({ tool: "bash", input: { command: "ro1" } });
		const ro2 = session.speculate({ tool: "bash", input: { command: "ro2" } });
		expect(await ro1.completion).toMatchObject({ status: "completed", effectFree: true });
		expect(await ro2.completion).toMatchObject({ status: "completed", effectFree: true });
		// Continuations after distinct effect-free exclusive branches unwind to root, deduplicate, and adopt out of order.
		const c1 = session.speculate({ tool: "bash", input: { command: "child" } }, { after: ro1.runID });
		const c2 = session.speculate({ tool: "bash", input: { command: "child" } }, { after: ro2.runID });
		expect(await c1.completion).toMatchObject({ status: "completed", output: "child" });
		expect(await c2.completion).toMatchObject({ status: "completed", output: "child", served: true });
		expect(childForks).toBe(1);
		expect(await session.execute({ tool: "bash", input: { command: "child" } })).toMatchObject({ served: true, output: "child" });
		// A mutating exclusive branch stays isolated; its child cannot be adopted out of order without adopting the parent.
		const mut = session.speculate({ tool: "bash", input: { command: "mutate" } });
		expect(await mut.completion).toMatchObject({ status: "completed", effectFree: false });
		// A child producer may seal its own output even when the enclosing fork cannot be delivered.
		const partial = session.speculate({ tool: "bash", input: { command: "partial" } }, { after: mut.runID });
		expect(await partial.completion).toMatchObject({ status: "rejected", reason: "process_provenance_indeterminate" });
		expect(retiring?.aborted).toBe(false);
		output.resolve();
		await session.flush();
		expect(retiring?.aborted).toBe(true);
		const underMut = session.speculate({ tool: "bash", input: { command: "after-mut" } }, { after: mut.runID });
		expect(await underMut.completion).toMatchObject({ status: "completed", output: "after-mut" });
		expect(await session.execute({ tool: "bash", input: { command: "after-mut" } })).toMatchObject({ served: false, output: "native:after-mut" });
		expect(nativeCalls).toBe(1);
		const successor = { tool: "bash", input: { command: "successor" } };
		const offer = session.speculate(successor, { after: mut.runID });
		await started.entered;
		session.release(offer.runID);
		expect(await offer.completion).toMatchObject({ status: "cancelled" });
		expect((await session.execute({ tool: "bash", input: { command: "mutate" } })).served).toBe(true);
		started.release();
		await session.flush();
		expect(await session.execute(successor)).toMatchObject({ served: true, output: "successor", producerRunID: offer.runID });
		// Verify EffectTransaction sealing preserves effectFree through the ToolExecutionGateway boundary.
		const gw = new ToolExecutionGateway([
			{
				id: "ef-world",
				scope: "fallback" as const,
				isolation: "workspace_branch" as const,
				speculation: {
					capabilities: WORKSPACE_PATH_MUTATION_EFFECTS.capabilities,
					execute: async () => ({ ...capturedText("ok", async () => "ok"), effectFree: true }),
				},
			},
		]);
		const gwRoute: SpeculativeExecutionRoute = { backend: "ef-world", fingerprint: "ef-fp", scope: "fallback", isolation: "workspace_branch", reuse: "exclusive_branch" };
		const tx = await gw.executeSpeculative({ tool: "bash", callID: "ef-1", input: { command: "ls" } }, gwRoute, {});
		expect(tx.effectFree).toBe(true);
		await gw.dispose();
	} finally { started.release(); await session.close(); }
});
test("a revised streamed argument uses the final call's observation for the next decision", async () => {
	const dir = await directories.create();
	for (const file of ["a", "b"]) await writeFile(path.join(dir, file), "from-" + file);
	const observations: string[] = [];
	await using host = disposable(systemHost(dir, [createReadTool(dir)], {
		complete: async (_model, context, options) => {
			if (!options?.continuation) {
				options?.onToolCall?.(fauxToolCall("read", { path: "a" }, { id: "x" }));
				return fauxAssistantMessage(fauxToolCall("read", { path: "b" }, { id: "x" }), { stopReason: "toolUse" });
			}
			for (const message of context.messages) {
				if (message.role === "toolResult" && message.content[0]?.type === "text")
					observations.push(message.content[0].text);
			}
			return fauxAssistantMessage("done");
		},
	}, { drafterEnabled: true, drafterMaxDepth: 1 }));
	await host.start();
	await expect.poll(() => observations).toEqual(["from-b"]);
	await host.execute("read", { path: "b" });
	expect(host.fallbacks).toEqual([]);
	await host.finish(true);
});
test("finishTurn aborts refuted partial continuations while keeping exact-matching batch continuations alive", async () => {
	const dir = await directories.create();
	await writeFile(path.join(dir, "a.txt"), "alpha\n");
	await writeFile(path.join(dir, "b.txt"), "beta\n");
	const reader = createReadTool(dir);
	const signals: { readonly turn: string; readonly calls: number; readonly signal: AbortSignal }[] = [];
	const host = systemHost(dir, [reader], {
		executionWorlds: [resourceWorld()],
		getSettings: () => ({ enabled: true, drafterEnabled: true, drafterMaxDepth: 1, candidateLimit: 1, patternAware: { enabled: false } }),
		complete: async (_model, context, opts) => {
			const last = context.messages.at(-1);
			if (opts?.continuation && last?.role === "toolResult") {
				const turnCount = context.messages.filter((m) => m.role === "toolResult").length;
				signals.push({ turn: String(context.messages.length), calls: turnCount, signal: opts.signal! });
				await new Promise<void>((resolve) => {
					if (opts.signal?.aborted) resolve();
					else opts.signal?.addEventListener("abort", () => resolve(), { once: true });
				});
			}
			return fauxAssistantMessage("ok");
		},
	});
	try {
		await host.start("t1");
		const p1 = await host.preview("read", { path: "a.txt" });
		await p1?.completion;
		await host.execute("read", { path: "a.txt" });
		await host.execute("read", { path: "b.txt" });
		expect(signals).toHaveLength(1);
		expect(signals[0]!.signal.aborted).toBe(false);
		await host.finish();
		// Partial [a.txt] continuation is refuted because t1 actually executed [a.txt, b.txt].
		expect(signals[0]!.signal.aborted).toBe(true);
		await host.start("t2");
		const p2 = await host.preview("read", { path: "a.txt" });
		await p2?.completion;
		await host.execute("read", { path: "a.txt" });
		expect(signals).toHaveLength(2);
		await host.finish();
		// Exact-matching [a.txt] continuation survives finishTurn into t3.
		expect(signals[1]!.signal.aborted).toBe(false);
		// reconcileActorOutput withdraws handle references without aborting running root fills; terminal task end stops detached work.
		const abortedTurns: string[] = [];
		const activeGate = gated();
		const writer = createWriteTool(dir);
		const baseWorld = resourceWorld();
		const slowHost = systemHost(dir, [reader, writer], {
			executionWorlds: [
				registerExecutionWorld({
					...baseWorld,
					speculation: {
						...baseWorld.speculation!,
						execute: async ({ args, signal }) => {
							const targetPath = String((args as { path?: string }).path ?? "");
							signal.addEventListener("abort", () => { abortedTurns.push(targetPath); activeGate.release(); }, { once: true });
							await activeGate.wait();
							throw new Error("aborted");
						},
					},
				}, { operations: ["speculation"], verify: async () => ({ fingerprint: dir, externalEffects: "excluded" }) }),
			],
			complete: async () => toolUse("read", { path: "a.txt" }),
			getSettings: () => ({ enabled: true, drafterEnabled: true, drafterMaxDepth: 0, candidateLimit: 1, patternAware: { enabled: false } }),
		});
		try {
			await slowHost.start("t3");
			await activeGate.entered;
			await slowHost.host.reconcileActorOutput?.("t3", [{ tool: "write", args: { path: "b.txt", content: "next" } }], [reader, writer]);
			await new Promise((resolve) => setImmediate(resolve));
			expect(abortedTurns).toEqual([]);
			await slowHost.finish(true);
			await expect.poll(() => abortedTurns.length, { timeout: 5_000 }).toBe(1);
		} finally {
			activeGate.release();
			await slowHost.dispose();
		}
	} finally { await host.dispose(); }
});

test("special procfs/sysfs paths classify as clock, binary files skip pattern preheating, and unreferenced partial slots drain on capacity", async () => {
	expect(classifyObservedSpecialPath("/proc/tty/drivers")).toBe("clock");
	expect(classifyObservedSpecialPath("/sys/devices/system/cpu/online")).toBe("clock");
	expect(classifyObservedSpecialPath("/proc/mounts")).toBe("confinement_observation");
	const dir = await directories.create();
	await writeFile(path.join(dir, "ok.txt"), "hello world\n");
	await writeFile(path.join(dir, "app.bin"), Buffer.from([0x7f, 0x45, 0x4c, 0x46, 0x00, 0x01]));
	expect(extractOutputRegularFiles({ content: [{ type: "text", text: "app.bin ok.txt" }] }, { path: "." }, dir)).toEqual(["ok.txt"]);

	const emptyGate = gated();
	const slotGate = gated();
	let emptySignal: AbortSignal | undefined;
	let partialSignal: AbortSignal | undefined;
	let attempts = 0;
	const pendingChild = Promise.withResolvers<void>();
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 1, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 1 << 20 }),
		key: async (c) => PI_ACTION_SEMANTICS.buildKey(c.tool, c.input, dir, "memory", { fingerprint: exclusive.fingerprint }),
		route: async () => exclusive,
		authorize: async () => ({ ok: true }),
		fork: async (c, _k, _r, _id, sig, resources) => {
			if (c.input.command === "empty" && !attempts++) {
				emptySignal = sig;
				resources.onUnadoptable?.("stale_receipt", { pendingOutputs: [] });
				await Promise.race([emptyGate.wait(), aborted(sig, emptyGate)]);
				sig.throwIfAborted();
			} else if (c.input.command === "stale") {
				partialSignal = sig;
				resources.onUnadoptable?.("stale_receipt", { pendingOutputs: [pendingChild.promise] });
				await Promise.race([slotGate.wait(), aborted(sig, slotGate)]);
				sig.throwIfAborted();
			}
			return capturedText(String(c.input.command), async () => String(c.input.command));
		},
		capture: async () => undefined,
		native: async (c) => String(c.input.command),
	});
	try {
		// Without registered child outputs or external consumers, a failed root retires immediately even if its handle stays open.
		const empty = session.speculate({ tool: "bash", input: { command: "empty" } });
		expect(await empty.completion).toMatchObject({ status: "rejected", reason: "process_provenance_indeterminate" });
		expect(emptySignal?.aborted).toBe(true);
		session.release(empty.runID);
expect(await session.speculate({ tool: "bash", input: { command: "empty" } }).completion).toMatchObject({ status: "completed" });

		// With a registered child output, the branch stays alive until displaced for capacity (or until the child settles).
		const stale = session.speculate({ tool: "bash", input: { command: "stale" } });
		await slotGate.entered;
		expect(partialSignal?.aborted).toBe(false);
		expect(await stale.completion).toMatchObject({ status: "rejected", reason: "process_provenance_indeterminate" });
		expect(await session.speculate({ tool: "bash", input: { command: "stale" } }).completion).toMatchObject({ status: "rejected", reason: "process_provenance_indeterminate" });
		expect(partialSignal?.aborted).toBe(false);
		expect(await session.speculate({ tool: "bash", input: { command: "bg" } }, { detached: true }).completion).toMatchObject({ status: "rejected", reason: "concurrency_limit" });
		expect(partialSignal?.aborted).toBe(false);
		const fresh = session.speculate({ tool: "bash", input: { command: "fresh" } });
		expect(await fresh.completion).toMatchObject({ status: "completed", output: "fresh" });
		expect(partialSignal?.aborted).toBe(true);
		session.release(stale.runID);
	} finally {
		pendingChild.resolve();
		emptyGate.release();
		slotGate.release();
		await session.close();
	}
	// Concurrent foreground callers reclaim distinct detached slots in parallel without detached callers stealing draining slots.
	const gates = { d1: gated(), d2: gated(), drain1: gated(), drain2: gated() };
	const abortedDetached: string[] = [];
	const s2 = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 2, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 1 << 20 }),
		key: async (c) => PI_ACTION_SEMANTICS.buildKey(c.tool, c.input, dir, "memory", { fingerprint: exclusive.fingerprint }),
		route: async () => exclusive, authorize: async () => ({ ok: true }), capture: async () => undefined, native: async (c) => String(c.input.command),
		fork: async (c, _k, _r, _id, sig, res) => {
			const cmd = String(c.input.command);
			if (cmd === "d1" || cmd === "d2") {
				const gate = cmd === "d1" ? gates.d1 : gates.d2;
				const drain = cmd === "d1" ? gates.drain1 : gates.drain2;
				res.onExternalReleased?.(drain.wait());
				sig.addEventListener("abort", () => abortedDetached.push(cmd), { once: true });
				await Promise.race([gate.wait(), aborted(sig, gate)]);
				if (sig.aborted) await drain.wait();
				sig.throwIfAborted();
			}
			return capturedText(cmd, async () => cmd);
		},
	});
	try {
		s2.speculate({ tool: "bash", input: { command: "d1" } }, { detached: true });
		s2.speculate({ tool: "bash", input: { command: "d2" } }, { detached: true });
		await Promise.all([gates.d1.entered, gates.d2.entered]);
		const f1 = s2.speculate({ tool: "bash", input: { command: "f1" } });
		const f2 = s2.speculate({ tool: "bash", input: { command: "f2" } });
		await expect.poll(() => abortedDetached).toEqual(["d1", "d2"]);
		gates.drain1.release();
		expect(await s2.speculate({ tool: "bash", input: { command: "d3" } }, { detached: true }).completion).toMatchObject({ status: "rejected", reason: "concurrency_limit" });
		gates.drain2.release();
		expect(await Promise.all([f1.completion, f2.completion])).toMatchObject([{ status: "completed", output: "f1" }, { status: "completed", output: "f2" }]);
	} finally {
		for (const g of Object.values(gates)) g.release();
		await s2.close();
	}
});

test("blocks late previews for already-launched callIDs and late exact proposals after finalized calls launch", async () => {
	const cwd = await directories.create();
	await writeFile(path.join(cwd, "a.txt"), "hello\n");
	const reader = createReadTool(cwd);
	const fork = createActorForkPlanSource();
	const host = systemHost(
		cwd,
		[reader],
		{
			actorForkPlanSource: fork,
		},
		{
			enabled: true,
			selfSpeculation: { enabled: true, forkEnabled: true, forkActionEnabled: true, forkTransport: "sidecar" },
		},
	);
	try {
		fork.startTurn("t1");
		await host.start("t1");
		// Execute call-1 first, then deliver a late preview for the same callID: must not launch a zombie run.
		await host.execute("read", { path: "a.txt" }, undefined, "call-1");
		const beforeLatePreview = host.events.filter((e) => e.type === "candidate").length;
		expect(await host.preview("read", { path: "a.txt" }, undefined, "call-1")).toBeUndefined();
		expect(host.events.filter((e) => e.type === "candidate").length).toBe(beforeLatePreview);

		// Reconcile finalized outputs containing a single call for a.txt (which already launched above);
		// a late exact-matching self-speculation proposal for a.txt must not spawn a duplicate run.
		await host.host.reconcileActorOutput?.("t1", [{ tool: "read", args: { path: "a.txt" } }], [reader]);
		fork.publish("t1", [{ id: "late", calls: [{ id: "late-1", index: 0, tool: "read", input: { path: "a.txt" } }] }]);
		await new Promise((resolve) => setTimeout(resolve, 40));
		expect(host.events.filter((e) => e.type === "candidate").length).toBe(beforeLatePreview);
	} finally {
		await host.dispose();
	}
});

test("speculate retries cleanly on a new workspace generation after joining a dying prior-generation producer", async () => {
	const route: SpeculativeExecutionRoute = {
		backend: "linux_process_reuse",
		fingerprint: "sandbox",
		scope: "runtime",
		isolation: "runtime_sandbox",
		reuse: "exclusive_branch",
	};
	const firstGate = gated();
	const secondGate = gated();
	let forks = 0;
	let failFirst: ((transient: boolean) => void) | undefined;
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, { fingerprint: "sandbox" }),
		effect: (key) => PI_ACTION_SEMANTICS.effect(key),
		route: async () => route,
		authorize: async () => ({ ok: true }),
		capture: async () => undefined,
		native: async () => "native",
		fork: async (_call, _key, _route, _runID, signal, resources) => {
			const attempt = ++forks;
			if (attempt === 1) {
				failFirst = (transient) => resources.onUnadoptable?.("input_changed:src/a.rs", { transient });
				await Promise.race([firstGate.wait(), aborted(signal, firstGate)]);
			} else {
				await Promise.race([secondGate.wait(), aborted(signal, secondGate)]);
			}
			signal.throwIfAborted();
			return {
				...capturedText(`spec:${attempt}`, async () => `spec:${attempt}`),
				backend: route.backend,
				compatibility: { status: "compatible", backend: route.backend, executionFingerprint: route.fingerprint },
				resources: [],
				commit: async () => `spec:${attempt}`,
				dispose: async () => {},
			};
		},
	});
	try {
		const cmd: ExecutionCall = { tool: "bash", input: { command: "cargo build -p ruff_linter" } };
		const oldRun = session.speculate(cmd);
		await firstGate.entered;
		// Workspace changes to a new generation while the old-generation producer is still running.
		session.invalidateWorkspace({ writtenPaths: [path.join(process.cwd(), "src/a.rs")] });
		const next1 = session.speculate(cmd);
		const next2 = session.speculate(cmd);
		// Let both new-generation peers join the dying old-generation producer before it fails.
		await new Promise((resolve) => setTimeout(resolve, 20));
		failFirst!(false);
		firstGate.release();
		expect(await oldRun.completion).toMatchObject({ status: "rejected", reason: "process_provenance_indeterminate" });
		await secondGate.entered;
		secondGate.release();
		const [r1, r2] = await Promise.all([next1.completion, next2.completion]);
		expect(r1).toMatchObject({ status: "completed", output: "spec:2" });
		expect(r2).toMatchObject({ status: "completed", output: "spec:2" });
		expect(forks).toBe(2);
	} finally {
		firstGate.release();
		secondGate.release();
		await session.close();
	}
});

test("exited sealing frees execution slots while foreground handles failed work and exact capacity deficit without batch preemption", async () => {
	const route: SpeculativeExecutionRoute = {
		...exclusive,
		fingerprint: "sandbox",
	};
	const gates = { idle1: gated(), idle2: gated(), failed: gated(), active: gated(), sealing: gated(), native: gated(), mutation: gated(), prelaunch: gated(), spare: gated(),
		drain: gated(), delivery: gated(), left: gated(), right: gated() };
	const signals: Record<string, AbortSignal> = {};
	const pendingOut = gated();
	let maxConcurrentActions = 3;
	const session = new LocalExecutionSession<string>({
		settings: () => ({ maxConcurrentActions, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 4096 }),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, process.cwd(), undefined, { fingerprint: "sandbox" }),
		effect: (key) => PI_ACTION_SEMANTICS.effect(key),
		route: async () => route,
		authorize: async () => ({ ok: true }),
		capture: async () => undefined,
		native: async (call) => {
			if (call.input.command === "prelaunch") await gates.delivery.wait();
			if (call.input.command === "fg-over" || call.input.command === "fg-under") await gates.native.wait();
			return `native:${String(call.input.command)}`;
		},
		fork: async (call, _key, _route, _runID, signal, resources) => {
			const cmd = (call.tool === "write" ? "mutation" : call.input.command) as keyof typeof gates;
			if (cmd === "mutation") resources.lease?.onBoost((boosted) => { if (boosted) gates.mutation.release(); });
			signals[cmd] = signal;
			if (cmd === "sealing" || cmd === "active") {
				resources.lease?.markProcess("started", 0);
				if (cmd === "sealing") resources.lease?.markProcess("exited", 10);
			}
			if (cmd === "failed") resources.onUnadoptable?.("external_write:cache", { pendingOutputs: [pendingOut.wait()] });
			await Promise.race([gates[cmd].wait(), aborted(signal, gates[cmd])]);
			if (cmd === "prelaunch") await gates.drain.wait();
			signal.throwIfAborted();
			return {
				...capturedText(cmd, async () => cmd),
				backend: route.backend,
				compatibility: { status: "compatible", backend: route.backend, executionFingerprint: route.fingerprint },
			};
		},
	});
	try {
		// Exited sealing frees its execution slot immediately so 3 live entries still fit in maxConcurrentActions=3.
		const hSealing = session.speculate({ tool: "bash", input: { command: "sealing" } });
		await gates.sealing.entered;
		session.release(hSealing.runID);
		const hFailed = session.speculate({ tool: "bash", input: { command: "failed" } });
		const hIdle1 = session.speculate({ tool: "bash", input: { command: "idle1" } });
		await Promise.all([gates.failed.entered, gates.idle1.entered]);
		session.release(hIdle1.runID);
		expect(await hFailed.completion).toMatchObject({ status: "rejected", reason: "process_provenance_indeterminate" });
		// Below capacity (2 live + 1 fg = 3 <= 3): foreground retires already-failed pendingOutputs, preserves valid idle1 & exited sealing.
		const under = session.execute({ tool: "bash", input: { command: "fg-under" } });
		await gates.native.entered;
		expect(signals.failed!.aborted).toBe(true);
		expect(signals.idle1!.aborted).toBe(false);
		expect(signals.sealing!.aborted).toBe(false);
		gates.native.release();
		expect(await under).toMatchObject({ served: false, output: "native:fg-under" });
		// A delivery that owns no process does not displace an unrelated producer.
		const write = { tool: "write", input: { path: "delta.txt", content: "1" } };
		const mutation = session.speculate(write);
		await gates.mutation.entered;
		expect(await session.execute(write)).toMatchObject({ served: true, producerRunID: mutation.runID });
		expect(signals.idle1!.aborted).toBe(false);
		// At capacity (3 live + 1 fg = 4 > 3): foreground evicts exact 1-slot deficit (idle1), never batch-kills idle2, active, or sealing.
		const hIdle2 = session.speculate({ tool: "bash", input: { command: "idle2" } });
		const hActive = session.speculate({ tool: "bash", input: { command: "active" } });
		await Promise.all([gates.idle2.entered, gates.active.entered]);
		session.release(hIdle2.runID);
		const over = session.execute({ tool: "bash", input: { command: "fg-over" } });
		expect(await over).toMatchObject({ served: false, output: "native:fg-over" });
		expect(signals.idle1!.aborted).toBe(true);
		expect(signals.idle2!.aborted).toBe(false);
		expect(signals.active!.aborted).toBe(false);
		expect(signals.sealing!.aborted).toBe(false);
		// Foreground boosted exclusive_branch retires contending unreferenced executing sibling (idle2), never exited sealing.
		const adoptedActive = session.execute({ tool: "bash", input: { command: "active" } });
		await vi.waitFor(() => expect(signals.idle2!.aborted).toBe(true));
		expect(signals.sealing!.aborted).toBe(false);
		gates.active.release();
		expect(await adoptedActive).toMatchObject({ served: true, output: "active" });
		expect(await hActive.completion).toMatchObject({ status: "completed", output: "active" });
		// Taking over an unstarted launch reclaims the same contention as a launched producer.
		const call = { tool: "bash", input: { command: "prelaunch" } };
		const takeover = session.speculate(call);
		const spare = session.speculate({ tool: "bash", input: { command: "spare" } });
		await Promise.all([gates.prelaunch.entered, gates.spare.entered]);
		session.release(spare.runID);
		expect(signals.spare!.aborted).toBe(false);
		const delivery = session.execute(call);
		await Promise.all([gates.delivery.entered, gates.drain.entered]);
		// One transferred launch and two live producers fit, even while the old preparation drains.
		const left = session.speculate({ tool: "bash", input: { command: "left" } });
		await gates.left.entered;
		const right = session.speculate({ tool: "bash", input: { command: "right" } });
		expect(await Promise.race([gates.right.entered.then(() => "admitted"), right.completion])).toBe("admitted");
		gates.drain.release();
		expect(await session.speculate({ tool: "bash", input: { command: "extra" } }, { detached: true }).completion)
			.toMatchObject({ status: "rejected", reason: "concurrency_limit" });
		gates.delivery.release();
		expect(await delivery).toMatchObject({ served: true, producerRunID: takeover.runID, output: "native:prelaunch" });
		// A two-slot shortfall with only one unclaimed slot still retires that one producer.
		session.release(left.runID);
		expect(signals.left!.aborted).toBe(false);
		maxConcurrentActions = 1;
		await session.execute({ tool: "bash", input: { command: "fg-partial" } });
		expect(signals.left!.aborted).toBe(true);
		expect(signals.right!.aborted).toBe(false);
		gates.left.release();
		gates.right.release();
		await Promise.all([left.completion, right.completion]);
		expect(signals.spare!.aborted).toBe(true);
		expect(signals.sealing!.aborted).toBe(false);
		// Released sealing entry still completes into cache via independent cache reference and serves Actor.
		gates.sealing.release();
		await session.flush();
		expect(await session.execute({ tool: "bash", input: { command: "sealing" } })).toMatchObject({ served: true, output: "sealing" });

		// Fallback native process launch reports authoritative process lifecycle on its unified lease without preempting spare capacity.
		const fbIdle = gated(), fbNative = gated();
		let fbIdleSig: AbortSignal | undefined;
		let nativeLeaseSeen: { owner?: string; started?: number; exited?: number } | undefined;
		const fbSession = new LocalExecutionSession<string>({
			settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 1 << 20 }),
			effect: () => "unbounded",
			key: async (c) => PI_ACTION_SEMANTICS.buildKey(c.tool, c.input, process.cwd(), "memory", { fingerprint: exclusive.fingerprint }),
			route: async () => exclusive,
			authorize: async () => ({ ok: true }),
			fork: async (c, _k, _r, _id, sig, res) => {
				res.lease?.markProcess("started");
				if (c.input.command === "fb-idle") { fbIdleSig = sig; await Promise.race([fbIdle.wait(), aborted(sig, fbIdle)]); sig.throwIfAborted(); }
				res.lease?.markProcess("exited");
				return capturedText(String(c.input.command), async () => String(c.input.command));
			},
			capture: async () => undefined,
			native: async (c, _k, _s, ctx) => {
				ctx.lease?.markProcess("started", 101, "authoritative");
				await fbNative.wait();
				ctx.lease?.markProcess("exited", 202, "authoritative");
				nativeLeaseSeen = { owner: ctx.lease?.launchOwner, started: ctx.lease?.processStartedAt, exited: ctx.lease?.processExitedAt };
				return `native:${String(c.input.command)}`;
			},
		});
		try {
			const h1 = fbSession.speculate({ tool: "bash", input: { command: "fb-idle" } });
			await fbIdle.entered;
			fbSession.release(h1.runID);
			const runFb = fbSession.execute({ tool: "bash", input: { command: "fb-miss" } });
			await fbNative.entered;
			expect(fbIdleSig!.aborted).toBe(false);
			fbNative.release();
			expect(await runFb).toMatchObject({ served: false, output: "native:fb-miss" });
			expect(nativeLeaseSeen).toEqual({ owner: "authoritative", started: 101, exited: 202 });
			fbIdle.release();
			await h1.completion;
		} finally {
			fbIdle.release(); fbNative.release();
			await fbSession.close();
		}
	} finally {
		pendingOut.release();
		for (const gate of Object.values(gates)) gate.release();
		await session.close();
	}
});

import { createBashTool } from "@earendil-works/pi-coding-agent";
import { afterEach, expect, test } from "vitest";
import type { SpeculativeAgentExecutionWorld } from "../src/agent-execution-world.ts";
import { deferred, gated, onExit } from "./async.ts";
import { fauxAssistantMessage } from "@earendil-works/pi-ai";
import { temporaryDirectories } from "./filesystem.ts";
import { registerExecutionWorld } from "../src/execution-world.ts";
import { toolUse } from "./model.ts";
import { systemHost } from "./agent-system-fixture.ts";

const directories = temporaryDirectories("pi-backend-served-");
afterEach(async () => { await directories.dispose(); });

/**
 * A backend that serves the Actor's Bash itself, the way specd's Execute does: the Actor's call takes the result of a
 * speculation of the same command (waiting for it if it still runs) and runs the command only when there is none.
 */
function servingBackend(cwd: string) {
	const executing = deferred();
	const gates = new Map<string, ReturnType<typeof deferred<void>>>();
	const speculations = new Map<string, { readonly finished: Promise<string>; readonly servedTo: Set<string> }>();
	const served = new Set<string>(), ran: string[] = [], speculated: string[] = [];
	const world: SpeculativeAgentExecutionWorld = {
		id: "serving", scope: "runtime", isolation: "runtime_sandbox",
		speculation: {
			capabilities: "all",
			servesActor: tool => tool === "bash",
			servedActor: callID => served.has(callID),
			execute: async ({ args, signal, action }) => {
				const command = (args as { command: string }).command, servedTo = new Set<string>();
				speculated.push(command);
				const finished = Promise.resolve(gates.get(command)?.promise).then(() => `ran ${command}`);
				speculations.set(command, { servedTo, finished });
				const text = await finished;
				signal.throwIfAborted();
				return {
					output: { result: { content: [{ type: "text", text }], details: undefined }, isError: false },
					backend: "serving", resources: [], capturedBytes: 0, executionMetrics: {},
					compatibility: { status: "compatible", backend: "serving", executionFingerprint: action.executionFingerprint },
					servedTo: id => servedTo.has(id),
					commit: async () => { throw new Error("the runtime must never commit a served call"); },
					dispose: () => { speculations.delete(command); },
				};
			},
		},
	};
	const bash = {
		...createBashTool(cwd),
		execute: async (callID: string, input: unknown) => {
			const { command } = input as { command: string };
			executing.resolve();
			const speculation = speculations.get(command);
			if (speculation) {
				const text = await speculation.finished;
				speculation.servedTo.add(callID); served.add(callID);
				return { content: [{ type: "text" as const, text }], details: undefined };
			}
			ran.push(command);
			return { content: [{ type: "text" as const, text: `ran ${command}` }], details: undefined };
		},
	};
	return {
		world: registerExecutionWorld(world, {
			operations: ["speculation"],
			verify: async () => ({ externalEffects: "excluded", fingerprint: "serving" }),
		}), bash, gates, ran, speculated, speculations, executing,
	};
}

function host(cwd: string, backend: ReturnType<typeof servingBackend>) {
	return systemHost(cwd, [backend.bash], {
		exclusiveExecutionWorlds: true, executionWorlds: [backend.world],
		resolveInvocation: async () => ({ executor: "forking.pi", identity: { executor: "forking.pi", cwd } }),
	}, { maxConcurrentActions: 3, candidateLimit: 3 });
}

const providers = (f: ReturnType<typeof host>) => f.actors.map(({ settlement: { provider } }) => "origin" in provider ? provider.origin : provider.kind);

test("delivery replaces only its own unadmitted preview and still supplies the observed tool result", async () => {
	const cwd = await directories.create(), backend = servingBackend(cwd), binding = gated();
	let first = true;
	const observed: string[] = [];
	await using f = systemHost(cwd, [backend.bash], {
		exclusiveExecutionWorlds: true, executionWorlds: [backend.world],
		resolveInvocation: async () => {
			if (first) {
				first = false;
				await binding.wait();
			}
			return { executor: "serving", identity: { cwd } };
		},
		complete: async (_model, context, options) => {
			const last = context.messages.at(-1);
			if (options?.continuation && last?.role === "toolResult" && last.content[0]?.type === "text")
				observed.push(last.content[0].text);
			return fauxAssistantMessage("done");
		},
	}, { drafterEnabled: true, drafterMaxDepth: 1 });
	await using _release = onExit(async () => binding.release());
	await f.start();
	const args = { command: "same" };
	const preview = f.preview("bash", args, undefined, "first");
	await binding.entered;
	await Promise.all(["first", "second"].map((id) => f.execute("bash", args, undefined, id)));
	binding.release();
	expect(await (await preview)?.completion).toMatchObject({ status: "cancelled", reason: "admission_withdrawn" });
	await expect.poll(() => observed).toEqual(["ran same"]);
	expect(backend.speculated).toEqual([]);
	expect(backend.ran).toEqual(["same", "same"]);
	expect(providers(f)).toEqual(["fallback", "fallback"]);
	await f.finish(true);
});
test("credits the preview the backend served the Actor's call from, and runs nothing again", { timeout: 20_000 }, async () => {
	const cwd = await directories.create(), backend = servingBackend(cwd), gate = deferred();
	backend.gates.set("slow a", gate);
	const f = host(cwd, backend);
	let preview: ReturnType<typeof f.preview> | undefined;
	await using _cleanup = onExit(async () => { gate.resolve(); await preview?.catch(() => undefined); await f.dispose(); });
	await f.start();
	preview = f.preview("bash", { command: "slow a" }, undefined, "call-0");
	await expect.poll(() => backend.speculated).toEqual(["slow a"]);
	const actor = f.execute("bash", { command: "slow a" }, undefined, "call-0");
	await backend.executing.promise;
	// The served call is not preempted by its own Actor demand: the preview keeps running and finishes.
	gate.resolve();
	await expect(actor).resolves.toMatchObject({ content: [{ text: "ran slow a" }] });
	await expect.poll(() => providers(f)).toEqual(["preview"]);
	expect(backend.ran).toEqual([]);
	expect(backend.speculated).toEqual(["slow a"]);
});

test("records a call the backend ran itself as the Actor's own", { timeout: 20_000 }, async () => {
	const cwd = await directories.create(), backend = servingBackend(cwd);
	const f = host(cwd, backend);
	await using _cleanup = onExit(() => f.dispose());
	await f.start();
	await expect(f.execute("bash", { command: "fresh" }, undefined, "call-1")).resolves.toMatchObject({ content: [{ text: "ran fresh" }] });
	await expect.poll(() => providers(f)).toEqual(["fallback"]);
	expect(backend.ran).toEqual(["fresh"]);
});

test("credits a speculation that finished before the Actor's call", { timeout: 20_000 }, async () => {
	const cwd = await directories.create(), backend = servingBackend(cwd);
	const f = host(cwd, backend);
	await using _cleanup = onExit(() => f.dispose());
	await f.start();
	const preview = f.preview("bash", { command: "quick" }, undefined, "call-2");
	await f.ready(1, "actor_preview");
	await expect(f.execute("bash", { command: "quick" }, undefined, "call-2")).resolves.toMatchObject({ content: [{ text: "ran quick" }] });
	await preview;
	await expect.poll(() => providers(f)).toEqual(["preview"]);
	expect(backend.ran).toEqual([]);
});

test("lets the backend validate repeated reads and reject a previously served branch", async () => {
	const cwd = await directories.create(), backend = servingBackend(cwd);
	await using f = host(cwd, backend);
	await f.start();
	const args = { command: "cat input" };
	await f.preview("bash", args, undefined, "first");
	await f.ready(1, "actor_preview");
	await f.execute("bash", args, undefined, "first");
	await f.execute("bash", args, undefined, "second");
	backend.speculations.clear();
	await f.execute("bash", args, undefined, "stale");
	expect(providers(f)).toEqual(["preview", "preview", "fallback"]);
	expect(backend.ran).toEqual(["cat input"]);
});

test("attributes a Drafter hit across a timeout change to the actual serving prediction", async () => {
	const cwd = await directories.create(), backend = servingBackend(cwd);
	await using f = systemHost(cwd, [backend.bash], {
		exclusiveExecutionWorlds: true, executionWorlds: [backend.world],
		resolveInvocation: async () => ({ executor: "serving", identity: { cwd } }),
		complete: async () => toolUse("bash", { command: "make", timeout: 10 }),
	}, { drafterEnabled: true, drafterMaxDepth: 0 });
	await f.start();
	await f.ready(1, "drafter");
	await f.execute("bash", { command: "make", timeout: 30 });
	expect(providers(f)).toEqual(["speculative"]);
	expect(f.actors[0]?.settlement.matchedPredictions).toHaveLength(1);
	expect(backend.ran).toEqual([]);
});

test("retains exact-match attribution when a Drafter prediction fails before Actor finishes", async () => {
	const cwd = await directories.create(), backend = servingBackend(cwd), failGate = deferred();
	const failingWorld = registerExecutionWorld({
		id: "failing-spec", scope: "runtime", isolation: "runtime_sandbox",
		speculation: {
			capabilities: "all",
			execute: async () => {
				await failGate.promise;
				throw new Error("speculative failure");
			},
		},
	}, { operations: ["speculation"], verify: async () => ({ externalEffects: "excluded", fingerprint: "failing-spec" }) });
	await using f = systemHost(cwd, [backend.bash], {
		exclusiveExecutionWorlds: true, executionWorlds: [failingWorld],
		resolveInvocation: async () => ({ executor: "failing-spec", identity: { cwd } }),
		complete: async () => toolUse("bash", { command: "echo hi" }),
	}, { drafterEnabled: true, drafterMaxDepth: 0 });
	await f.start();
	await expect.poll(() => f.events.some((e) => e.type === "candidate" && e.state.status === "running")).toBe(true);
	failGate.resolve();
	await expect.poll(() => f.events.some((e) => e.type === "candidate" && e.state.status === "failed")).toBe(true);
	await f.execute("bash", { command: "echo hi" });
	expect(f.actors[0]?.settlement.matchedPredictions).toHaveLength(1);
	const settled = f.events.filter((e) => e.type === "prediction" && e.settlement.prediction.source === "drafter");
	expect(settled).toHaveLength(1);
	expect(settled[0]?.type === "prediction" && settled[0].settlement).toMatchObject({
		observation: "observed",
		match: { matched: true, relation: { kind: "exact" }, adoption: { status: "rejected" } },
	});
});

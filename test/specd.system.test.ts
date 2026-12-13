import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { mkdir } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import { fileURLToPath } from "node:url";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { createPiToolDefinitions } from "../src/pi-tool-invocation.ts";
import { createSpecdActorTool, createSpecdExecutionWorld, SpecdWorkspace } from "../src/thinkfs/specd-world.ts";

/** A specd binary; each test starts its own daemon on a private socket and store under TMPDIR (use a filesystem supporting fs-verity for observer tests). */
const binary = process.env.PI_SPEC_SPECD_BINARY;
/** The read-set observer directory (specd's observer/build.sh DIR --caps); the observed tests need it. */
const observerPath = process.env.PI_SPEC_SPECD_OBSERVER;
const observer = observerPath && (path.basename(observerPath) === "observe" ? path.dirname(observerPath) : observerPath);
const context = { model: { input: [] }, sessionManager: { getSessionId: () => "specd-test", getSessionFile: () => undefined } } as unknown as ExtensionContext;
const settings = { autoResizeImages: false, context: () => context };

function removeRoot(root: string) {
	for (const line of readFileSync("/proc/mounts", "utf8").split("\n")) {
		const mount = line.split(" ")[1];
		if (mount?.startsWith(root)) spawnSync("fusermount3", ["-uz", mount]);
	}
	spawnSync("chmod", ["-R", "u+rwx", root]);
	rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
}

async function stop(daemon: ChildProcess) {
	if (daemon.exitCode !== null || daemon.signalCode !== null) return;
	const exited = new Promise(resolve => daemon.once("exit", resolve));
	daemon.kill("SIGTERM");
	await Promise.race([exited, new Promise(resolve => setTimeout(resolve, 15_000))]);
	if (daemon.exitCode === null && daemon.signalCode === null) daemon.kill("SIGKILL");
}

describe.skipIf(!binary || process.platform !== "linux")("specd backend", { timeout: 120_000 }, () => {
	const cleanup: (() => Promise<void> | void)[] = [];
	afterEach(async () => { for (const step of cleanup.splice(0).reverse()) await step(); });

	const daemons: ChildProcess[] = [];
	async function daemon(root: string, options: readonly string[]) {
		const socket = path.join(root, "specd.sock");
		rmSync(socket, { force: true });
		const child = spawn(binary!, ["--socket", socket, "--data", path.join(root, "data"), ...options], { stdio: ["ignore", "ignore", "inherit"] });
		daemons.push(child);
		cleanup.push(() => stop(child));
		for (let i = 0; i < 200 && !existsSync(socket); i++) await new Promise(resolve => setTimeout(resolve, 50));
		expect(existsSync(socket)).toBe(true);
		return socket;
	}
	/** Kill the last daemon started, as a crash (SIGKILL) or a shutdown (SIGTERM publishes first). */
	async function kill(signal: NodeJS.Signals) {
		const child = daemons.at(-1)!;
		const exited = new Promise(resolve => child.once("exit", resolve));
		child.kill(signal);
		await exited;
	}

	async function fixture(options: { readonly observe?: boolean; readonly merge?: boolean; readonly config?: string } = {}) {
		const root = mkdtempSync(path.join(os.tmpdir(), ".specd-test-"));
		cleanup.push(() => removeRoot(root));
		if (options.config) writeFileSync(path.join(root, "specd.toml"), options.config);
		const flags = [...(options.observe ? ["--observer", observer!] : []), ...(options.merge ? ["--merge"] : []), ...(options.config ? ["--config", path.join(root, "specd.toml")] : [])];
		const socket = await daemon(root, flags);
		const cwd = path.join(root, "project");
		await mkdir(cwd);
		writeFileSync(path.join(cwd, "a.txt"), "one\n");
		const open = () => {
			const workspace = new SpecdWorkspace({ socket, cwd, eventsFile: path.join(root, "events.jsonl"), reconnectMs: 200 });
			cleanup.push(() => workspace.close());
			return workspace;
		};
		const workspace = open();
		const world = createSpecdExecutionWorld(workspace, settings);
		const speculate = (toolName: string, args: unknown, parentCheckpoint?: never, signal = new AbortController().signal) => world.speculation.execute({
			toolName, args, callID: `call-${toolName}`, signal, cwd, tool: undefined as never,
			action: { resources: [], executionFingerprint: "fp" } as never, ...(parentCheckpoint ? { parentCheckpoint } : {}),
		});
		const actor = (tool: string, args: unknown, on = workspace, callID = "call") => createSpecdActorTool(on, settings, tool)(callID, args, undefined, undefined);
		const text = (result: { content: readonly { type: string; text?: string }[] }) => result.content.map(item => item.text ?? "").join("");
		const events = () => readFileSync(path.join(root, "events.jsonl"), "utf8").split("\n").filter(Boolean).map(line => JSON.parse(line) as Record<string, unknown>);
		await workspace.prepare();
		const restart = () => daemon(root, flags);
		return { root, socket, cwd, workspace, world, open, speculate, actor, text, events, restart };
	}

	it("serves the Actor's Bash from a matching speculation through Execute, and publishes only on flush", async () => {
		const { cwd, workspace, world, speculate, actor, text } = await fixture();
		const other = await speculate("bash", { command: "echo other" });
		const branch = await speculate("bash", { command: "echo spec > b.txt; pwd" });
		expect(text(branch.output!.result as never)).toContain(cwd);
		expect(world.speculation.servesActor?.("bash", { command: "true" })).toBe(true);
		expect(text(await actor("bash", { command: "echo spec > b.txt; pwd" }))).toContain(cwd);
		expect(world.speculation.servedActor?.("call")).toBe(true);
		expect(branch.servedTo?.("call")).toBe(true);
		expect(other.servedTo?.("call")).toBe(false);
		expect(text(await actor("read", { path: path.join(cwd, "b.txt") }))).toContain("spec");
		expect(workspace.stats.switches).toBe(1);
		expect(existsSync(path.join(cwd, "b.txt"))).toBe(false);
		// The same command again finds no speculation left (specd retired the one it served) and runs.
		expect(text(await actor("bash", { command: "echo spec > b.txt; pwd" }))).toContain(cwd);
		const stats = await workspace.statistics();
		expect([stats?.served, stats?.actorRuns, stats?.pointerMoves]).toEqual([1, 2, 1]);
		await Promise.all([branch.dispose(), other.dispose()]);
		expect((await workspace.flush()).merged).toBe(true);
		expect(readFileSync(path.join(cwd, "b.txt"), "utf8")).toBe("spec\n");
	});

	it("adopts nothing itself: a commit outside Execute fails recoverably, so Pi runs the call", async () => {
		const { workspace, speculate, actor, text } = await fixture();
		const branch = await speculate("bash", { command: "echo x > x.txt" });
		// Shared with another prediction of the call while specd serves it; adopted only by specd.
		expect((await branch.validate!()).status).toBe("valid");
		await expect(branch.commit()).rejects.toMatchObject({ disposition: "recoverable" });
		expect(text(await actor("bash", { command: "ls" }))).not.toContain("x.txt");
		expect(workspace.stats.switches).toBe(0);
		await branch.dispose();
	});

	it("lets another prediction share a speculation until the session moved under it, except by serving its chain", async () => {
		const { speculate, actor } = await fixture();
		const status = async (branch: { validate?: () => Promise<{ status: string }> }) => (await branch.validate!()).status;
		const parent = await speculate("bash", { command: "echo 1 > d.txt" });
		const child = await speculate("bash", { command: "cat d.txt" }, parent.checkpoint as never);
		const other = await speculate("bash", { command: "cat a.txt" });
		expect([await status(parent), await status(child), await status(other)]).toEqual(["valid", "valid", "valid"]);
		// Serving the parent moves the session to what the child started from; the unchained one runs afresh next time.
		await actor("bash", { command: "echo 1 > d.txt" });
		expect(parent.servedTo?.("call")).toBe(true);
		expect([await status(child), await status(other)]).toEqual(["valid", "indeterminate"]);
		// An Actor write specd ran itself moves it under every speculation; one that wrote nothing moves nothing.
		await actor("bash", { command: "cat a.txt" });
		expect(await status(child)).toBe("valid");
		await actor("bash", { command: "echo 2 > e.txt" });
		expect(await status(child)).toBe("indeterminate");
		await Promise.all([parent.dispose(), child.dispose(), other.dispose()]);
	});

	it("names what a run changed as the branch's resources, none when it touched only ignored caches", async () => {
		const { cwd, speculate } = await fixture();
		const root = realpathSync(cwd);
		const wrote = await speculate("bash", { command: "echo x > b.txt; mkdir -p __pycache__; echo c > __pycache__/m.pyc" });
		expect(wrote.resources).toContain(path.join(root, "b.txt"));
		expect(wrote.resources).toContain(path.join(root, "__pycache__/m.pyc"));
		const cache = await speculate("bash", { command: "mkdir -p __pycache__; echo c > __pycache__/n.pyc" });
		expect(cache.resources).toEqual([]);
		const read = await speculate("bash", { command: "cat a.txt" });
		expect(read.resources).toEqual([]);
		expect(new Set([wrote, cache, read].map(branch => branch.checkpoint!.id)).size).toBe(3);
		await Promise.all([wrote.dispose(), cache.dispose(), read.dispose()]);
	});

	it("runs the Actor's call itself when a speculation's result no longer holds, keeping the Actor's writes", async () => {
		const { cwd, workspace, speculate, actor, text } = await fixture();
		const write = await speculate("bash", { command: "echo spec > c.txt; cat a.txt" });
		await actor("edit", { path: path.join(cwd, "a.txt"), edits: [{ oldText: "one", newText: "two" }] });
		// Without an observer the run has no read set: once the session moved, specd cannot use it.
		expect(text(await actor("bash", { command: "echo spec > c.txt; cat a.txt" }))).toContain("two");
		expect(write.servedTo?.("call")).toBe(false);
		expect(await workspace.statistics()).toMatchObject({ served: 0, rejected: 1 });
		expect(readFileSync(path.join(cwd, "a.txt"), "utf8")).toBe("one\n");
		await workspace.flush();
		expect(readFileSync(path.join(cwd, "a.txt"), "utf8")).toBe("two\n");
		expect(readFileSync(path.join(cwd, "c.txt"), "utf8")).toBe("spec\n");
		await write.dispose();
	});

	it("serves the Actor's Bash from a speculation with a shorter budget it ended within, and stops the call's own", async () => {
		const { cwd, workspace, world, speculate, actor, text } = await fixture();
		// The call's own speculation runs on a result where it sleeps; the near one (a budget) already finished.
		const command = "if [ -e slow ]; then sleep 30; fi; echo spec > b.txt; echo fast";
		const near = await speculate("bash", { command, timeout: 10 });
		const slow = await speculate("bash", { command: "touch slow" });
		const own = speculate("bash", { command }, slow.checkpoint as never).then(() => "finished", (error: unknown) => String(error));
		for (let i = 0; i < 200 && (await workspace.statistics())?.speculations !== 3; i++) await new Promise(resolve => setTimeout(resolve, 25));
		const started = performance.now();
		expect(text(await actor("bash", { command }))).toContain("fast");
		expect(near.servedTo?.("call")).toBe(true);
		expect(world.speculation.servedActor?.("call")).toBe(true);
		// The runtime waits for a pinned candidate to end; the redundant one ends at once, as a failed speculation.
		expect(await own).not.toBe("finished");
		expect(performance.now() - started).toBeLessThan(5_000);
		const stats = await workspace.statistics();
		expect([stats?.served, stats?.nearServed, stats?.stopped, stats?.actorRuns, stats?.pointerMoves]).toEqual([1, 1, 1, 0, 1]);
		expect(text(await actor("read", { path: path.join(cwd, "b.txt") }))).toContain("spec");
		await Promise.all([near.dispose(), slow.dispose()]);
		expect((await workspace.flush()).merged).toBe(true);
		expect(readFileSync(path.join(cwd, "b.txt"), "utf8")).toBe("spec\n");
		expect(existsSync(path.join(cwd, "slow"))).toBe(false);
	});

	it("runs read, ls, write and edit in specd, served to the Actor with Pi's results, and leaves the rest to Pi on the published workspace", async () => {
		const { root, cwd, workspace, world, speculate, actor, text } = await fixture();
		// Pi's own tools on a copy of the workspace, for the results specd must reproduce.
		const copy = path.join(root, "copy");
		await mkdir(copy);
		writeFileSync(path.join(copy, "a.txt"), "one\n");
		const pi = async (tool: string, args: Record<string, unknown>) => {
			const definition = createPiToolDefinitions(copy, { read: { autoResizeImages: false } }).get(tool)!;
			const local = { ...args, ...(typeof args.path === "string" && path.isAbsolute(args.path) ? { path: args.path.replace(cwd, copy) } : {}) };
			try { const result = await definition.execute("pi", local as never, undefined, undefined as never, context) as { content: never; details?: unknown }; return { text: text(result).replaceAll(copy, cwd), details: result.details === undefined ? undefined : JSON.parse(JSON.stringify(result.details).replaceAll(copy, cwd)) }; }
			catch (error) { return { error: (error as Error).message.replaceAll(copy, cwd) }; }
		};
		const native = async (tool: string, args: Record<string, unknown>) => {
			try { const result = await actor(tool, args) as { content: never; details?: unknown }; return { text: text(result), details: result.details }; }
			catch (error) { return { error: (error as Error).message }; }
		};
		const serves = (tool: string, args: unknown) => world.speculation.servesActor?.(tool, args);
		expect([serves("read", { path: "a.txt" }), serves("edit", { path: "a.txt", edits: [] }), serves("bash", { command: "x" })]).toEqual([true, true, true]);
		// Calls specd does not run natively are neither speculated nor served.
		expect([serves("read", { path: "../x" }), serves("read", { path: "~/x" }), serves("read", { path: "a.png" }), serves("ls", {})]).toEqual([false, false, false, true]);
		await expect(speculate("read", { path: "a.png" })).rejects.toThrow("does not run");

		// A read speculated on the session's state, then served to the Actor's identical call.
		const read = await speculate("read", { path: path.join(cwd, "a.txt") });
		expect(text(read.output!.result as never)).toBe((await pi("read", { path: "a.txt" })).text);
		expect(await native("read", { path: "a.txt" })).toEqual(await pi("read", { path: "a.txt" }));
		expect([world.speculation.servedActor?.("call"), read.servedTo?.("call")]).toEqual([true, true]);

		// An edit speculated on a branch: serving it moves the session to what it wrote.
		const edit = { path: path.join(cwd, "a.txt"), edits: [{ oldText: "one", newText: "two" }] };
		const edited = await speculate("edit", { ...edit, path: "./a.txt" });
		expect(await native("edit", edit)).toEqual(await pi("edit", edit));
		expect(edited.servedTo?.("call")).toBe(true);
		for (const args of [{ path: "a.txt" }, { path: "a.txt", offset: 9 }, { path: "missing.txt" }])
			expect(await native("read", args)).toEqual(await pi("read", args));
		expect(await native("edit", edit)).toEqual(await pi("edit", edit)); // the text is gone now: an error, as in Pi

		// Not speculated: the Actor's calls run in specd.
		const write = { path: "./dir/b.txt", content: "bee\n" };
		const written = await speculate("write", { ...write, path: "dir/b.txt" });
		expect(await native("write", write)).toEqual(await pi("write", write));
		expect(written.servedTo?.("call")).toBe(true);
		await written.dispose();
		for (const args of [{}, { path: "dir" }, { path: "nowhere" }]) expect(await native("ls", args)).toEqual(await pi("ls", args));
		const stats = await workspace.statistics();
		expect([stats?.served, stats?.toolCalls]).toEqual([3, 10]);

		// What specd leaves to Pi runs on the real directory once the session is published: a name Pi would retry under
		// another (never sent to specd), and a link out of the workspace (UNSUPPORTED).
		await actor("bash", { command: "echo quoted > \"it's.txt\"; ln -s /etc/hostname out" });
		expect(text(await actor("read", { path: "it's.txt" }))).toBe("quoted\n");
		expect(text(await actor("read", { path: "out" }))).toBe(readFileSync("/etc/hostname", "utf8"));
		await expect(speculate("read", { path: "out" })).rejects.toThrow("UNSUPPORTED");
		// A write through a link: Pi writes the real directory with the session detached, and specd starts from it again.
		await actor("bash", { command: "ln -s a.txt alias" });
		await expect(speculate("write", { path: "alias", content: "three\n" })).rejects.toThrow("UNSUPPORTED");
		expect(text(await actor("write", { path: "alias", content: "three\n" }))).toBe("Successfully wrote 6 bytes to alias");
		expect(text(await actor("bash", { command: "cat a.txt" }))).toContain("three");
		expect(workspace.stats.outside).toBe(3);
		await Promise.all([read.dispose(), edited.dispose()]);
		await workspace.flush();
		expect(readFileSync(path.join(cwd, "a.txt"), "utf8")).toBe("three\n");
		expect(readFileSync(path.join(cwd, "dir/b.txt"), "utf8")).toBe("bee\n");
	});

	it("serves file tools speculated with canonical arguments to the Actor's own spelling of them", async () => {
		const { cwd, world, speculate, actor, text } = await fixture();
		await actor("write", { path: "long.txt", content: Array.from({ length: 2100 }, (_, i) => `line ${i + 1}`).join("\n") });
		// The Actor's arguments, and others that mean another call.
		const calls: [string, Record<string, unknown>, Record<string, unknown>][] = [
			["read", { path: "long.txt" }, { path: "long.txt", offset: 2 }],
			["read", { path: "long.txt", limit: 3 }, { path: "long.txt", limit: 4 }],
			["read", { path: "long.txt", offset: 1, limit: 5 }, { path: "long.txt", offset: 2, limit: 5 }],
			["grep", { pattern: "one" }, { pattern: "one", ignoreCase: true }],
			["grep", { pattern: "one", path: path.join(cwd, "a.txt"), limit: 100 }, { pattern: "one", path: "long.txt" }],
			["find", { pattern: "*.txt" }, { pattern: "*.txt", limit: 1 }],
			["ls", {}, { limit: 1 }], ["ls", { path: cwd, limit: 2 }, { path: cwd, limit: 1 }],
		];
		for (const [i, [tool, args, other]] of calls.entries()) {
			const canonical = PI_ACTION_SEMANTICS.buildKey(tool, args, cwd, "fp")!.input;
			const branch = await speculate(tool, canonical);
			await actor(tool, other, undefined, `other-${i}`);
			expect(branch.servedTo?.(`other-${i}`), JSON.stringify([tool, other])).toBe(false);
			const result = await actor(tool, args, undefined, `call-${i}`);
			expect(branch.servedTo?.(`call-${i}`), JSON.stringify([tool, args])).toBe(true);
			// What it shows is what the Actor's call shows when nothing is speculated.
			expect(result, JSON.stringify([tool, args])).toEqual(await actor(tool, { ...args, unused: i }, undefined, `alone-${i}`));
			expect(world.speculation.servedActor?.(`alone-${i}`)).not.toBe(true);
			expect(text(result)).not.toBe("");
			await branch.dispose();
		}
	});

	it.skipIf(!observer)("runs grep and find with Pi's ripgrep and fd, shows what Pi shows, and serves a speculated search", async () => {
		const { root, cwd, workspace, world, speculate, actor, text, events } = await fixture({ observe: true });
		// The same files in specd's session and in a copy for Pi's own tools: a repository that skips skip/.
		const setup = [
			"mkdir -p .git/info src/skip deep/er", "printf 'skip/\\n' > .gitignore", "printf 'one\\n' > a.txt",
			"printf 'def visit_a():\\n    pass\\r\\n' > src/a.py", "printf 'def %0600d\\n' 0 >> src/a.py",
			"printf 'def visit_c():\\n' > src/skip/c.py", "printf 'def hidden():\\n' > src/.hidden.py",
			"printf 'def\\0binary\\n' > src/bin.dat", "printf 'DEF upper\\n' > src/Upper.PY", "printf 'def deep\\n' > deep/er/x.py",
		].join(" && ");
		const copy = path.join(root, "copy");
		await mkdir(copy);
		expect(spawnSync("bash", ["-c", setup], { cwd: copy }).status).toBe(0);
		await actor("bash", { command: setup });
		// ripgrep and fd walk in parallel: compare results line by line, in any order.
		const sorted = (result: Record<string, unknown>) => typeof result.text === "string" ? { ...result, text: result.text.split("\n").sort() } : result;
		const pi = async (tool: string, args: Record<string, unknown>) => {
			const definition = createPiToolDefinitions(copy).get(tool)!;
			const local = { ...args, ...(typeof args.path === "string" && path.isAbsolute(args.path) ? { path: args.path.replace(cwd, copy) } : {}) };
			try { const result = await definition.execute("pi", local as never, undefined, undefined as never, context) as { content: never; details?: unknown }; return sorted({ text: text(result).replaceAll(copy, cwd), details: result.details }); }
			catch (error) { return { error: (error as Error).message.replaceAll(copy, cwd) }; }
		};
		const native = async (tool: string, args: Record<string, unknown>) => {
			try { const result = await actor(tool, args) as { content: never; details?: unknown }; return sorted({ text: text(result), details: result.details }); }
			catch (error) { return { error: (error as Error).message }; }
		};
		const serves = (tool: string, args: unknown) => world.speculation.servesActor?.(tool, args);
		// Arguments specd would refuse are left to Pi: a glob with a slash from another working directory, a fractional
		// context, a limit fd cannot take, an absolute path pattern.
		expect([serves("grep", { pattern: "x" }), serves("find", { pattern: "*.py" }), serves("grep", { pattern: "x", glob: "src/*.py" }), serves("grep", { pattern: "x", context: 1.5 }),
			serves("find", { pattern: "*", limit: 0 }), serves("find", { pattern: "/x/*" }), serves("grep", { pattern: 1 })]).toEqual([true, true, process.cwd() === cwd, false, false, false, false]);

		const greps: Record<string, unknown>[] = [
			{ pattern: "def" }, { pattern: "def", path: "src" }, { pattern: "def", path: path.join(cwd, "src") }, { pattern: "DEF", ignoreCase: true },
			{ pattern: "def", glob: "*.py" }, { pattern: "visit_(", literal: true }, { pattern: "visit_(" }, { pattern: "pass", context: 1, path: "src/a.py" },
			{ pattern: "def", limit: 1, path: "src/a.py" }, { pattern: "def", path: "src/a.py" }, { pattern: "x", path: "nope" }, { pattern: "def", path: "src/skip" },
		];
		for (const args of greps) expect(await native("grep", args), JSON.stringify(args)).toEqual(await pi("grep", args));
		const finds: Record<string, unknown>[] = [
			{ pattern: "*.py" }, { pattern: "*.py", path: "src" }, { pattern: "src/**/*.py" }, { pattern: "*.PY" }, { pattern: "er" },
			{ pattern: "*.py", limit: 1, path: "deep" }, { pattern: "x", path: "a.txt" }, { pattern: "x", path: "nope" }, { pattern: "nothing" },
		];
		for (const args of finds) expect(await native("find", args), JSON.stringify(args)).toEqual(await pi("find", args));

		// A search speculated on the session's state, then served to the Actor's identical call. A command observed
		// meanwhile keeps a complete read set: the ripgrep specd runs for the searches is not taken for one of its own.
		const search = { pattern: "def", path: "src", limit: 50 };
		const [searched, observed, ...others] = await Promise.all([speculate("grep", search), speculate("bash", { command: "sleep 0.3; cat a.txt" }),
			...[51, 52, 53].map(limit => speculate("grep", { pattern: "def", limit }))]);
		expect(sorted({ text: text(searched.output!.result as never), details: (searched.output!.result as { details?: unknown }).details })).toEqual(await pi("grep", search));
		expect(await native("grep", search)).toEqual(await pi("grep", search));
		expect(searched.servedTo?.("call")).toBe(true);
		expect(events().filter(event => event.type === "speculated" && event.tool === "bash").map(event => event.readSetComplete)).toEqual([true]);
		// specd ran every one of them (a refusal would have fallen back to Pi): the Actor's calls and four speculations.
		const stats = await workspace.statistics();
		expect([stats?.served, stats?.toolCalls]).toEqual([1, greps.length + finds.length + 4]);
		await Promise.all([searched, observed, ...others].map(branch => branch.dispose()));
	});

	it("leaves grep and find to Pi for a session where specd would refuse them all", async () => {
		const { root, workspace, world, actor, text } = await fixture();
		// An ignore file above the workspace: ripgrep and fd read it, and specd's tree has none there.
		writeFileSync(path.join(root, ".ignore"), "nothing\n");
		const serves = (tool: string, args: unknown) => world.speculation.servesActor?.(tool, args);
		expect([serves("grep", { pattern: "one" }), serves("find", { pattern: "*" }), serves("read", { path: "a.txt" })]).toEqual([false, false, true]);
		expect(text(await actor("grep", { pattern: "one" }))).toBe("a.txt:1: one");
		expect((await workspace.statistics())?.toolCalls).toBe(0);
		// A refusal that holds for the whole session stops the asking too.
		const other = new SpecdWorkspace({ socket: path.join(root, "none.sock"), cwd: os.tmpdir(), eventsFile: path.join(root, "other.jsonl") });
		expect(other.native("grep", { pattern: "x" })).toBeDefined();
		other.refused("grep", new Error("specd UNSUPPORTED: ripgrep is not installed"));
		expect([other.native("grep", { pattern: "x" }), other.native("read", { path: "a" })]).toEqual([undefined, expect.anything()]);
	});

	it.skipIf(!observer)("serves a failed command as the Actor would have seen it, and merges a writer from before the Actor's write", async () => {
		const { cwd, workspace, speculate, actor, text } = await fixture({ merge: true, observe: true });
		const failed = await speculate("bash", { command: "echo nope; exit 3" });
		expect(failed.output!.isError).toBe(true);
		const writer = await speculate("bash", { command: "echo spec > b.txt; echo wrote" });
		await expect(actor("bash", { command: "echo nope; exit 3" })).rejects.toThrow(/nope[\s\S]*3/);
		await actor("write", { path: path.join(cwd, "c.txt"), content: "actor\n" });
		// The session moved past the writer's base: specd answers at once and merges after; the next call sees it.
		expect(text(await actor("bash", { command: "echo spec > b.txt; echo wrote" }))).toContain("wrote");
		expect(text(await actor("read", { path: path.join(cwd, "b.txt") }))).toContain("spec");
		expect(text(await actor("read", { path: path.join(cwd, "c.txt") }))).toContain("actor");
		const stats = await workspace.statistics();
		expect([stats?.served, stats?.merges]).toEqual([2, 1]);
		await Promise.all([failed.dispose(), writer.dispose()]);
	});

	it("chains a child on a parent speculation, served one after the other", async () => {
		const { cwd, workspace, speculate, actor } = await fixture();
		const parent = await speculate("bash", { command: "echo 1 > d.txt" });
		const child = await speculate("bash", { command: "cat d.txt; echo 2 >> d.txt" }, parent.checkpoint as never);
		expect(JSON.stringify(child.output)).toContain("1");
		await actor("bash", { command: "echo 1 > d.txt" }, workspace, "first");
		await actor("bash", { command: "cat d.txt; echo 2 >> d.txt" }, workspace, "second");
		expect([parent.servedTo?.("first"), child.servedTo?.("second")]).toEqual([true, true]);
		// A child of a parent already served runs on the session's state, which holds the parent's result.
		const late = await speculate("bash", { command: "cat d.txt" }, parent.checkpoint as never);
		expect(JSON.stringify(late.output)).toContain("1\\n2");
		expect(await workspace.statistics()).toMatchObject({ served: 2, actorRuns: 0 });
		await workspace.flush();
		expect(readFileSync(path.join(cwd, "d.txt"), "utf8")).toBe("1\n2\n");
		await Promise.all([parent.dispose(), child.dispose(), late.dispose()]);
	});

	it("keeps more results than specd runs at once, as Pi's reuse cache does", async () => {
		const { cwd, workspace, speculate, actor, text } = await fixture();
		// specd allows 16 runs in progress; finished runs give their place back, so the 40 kept here never exhaust it.
		const kept = [];
		for (let i = 0; i < 40; i++) kept.push(await (i % 3 === 0 ? speculate("read", { path: path.join(cwd, "a.txt") })
			: i % 3 === 1 ? speculate("bash", { command: `cat a.txt; echo ${i}` }) : speculate("bash", { command: `echo ${i} > w${i}.txt` })));
		expect(kept.every(branch => branch.output && !branch.output.isError)).toBe(true);
		// A kept writer still serves by moving the pointer (one past the 16th re-acquires its mount: specd's tests/session.rs).
		await actor("bash", { command: "echo 38 > w38.txt" });
		expect(kept[38]!.servedTo?.("call")).toBe(true);
		expect(text(await actor("read", { path: path.join(cwd, "w38.txt") }))).toContain("38");
		expect(workspace.stats.switches).toBe(1);
		await Promise.all(kept.map(branch => branch.dispose()));
	});

	it("stops a speculation whose signal aborts", async () => {
		const { workspace, speculate } = await fixture();
		const controller = new AbortController();
		const running = speculate("bash", { command: "sleep 30" }, undefined, controller.signal);
		for (let i = 0; i < 200 && (await workspace.statistics())?.speculations !== 1; i++) await new Promise(resolve => setTimeout(resolve, 25));
		const started = performance.now();
		controller.abort();
		await expect(running).rejects.toThrow();
		expect(performance.now() - started).toBeLessThan(5_000);
	});

	it.skipIf(!observer)("reuses a speculation's declared sub-process in another command of the Actor", async () => {
		const { speculate, actor, text, workspace, events } = await fixture({ observe: true, config: `[experimental.reuse]
enabled = true
replay = true

[[experimental.reuse.command]]
name = "python"
executables = ["/usr/bin/python3"]
argv_prefix = ["-m"]
env = { mode = "denylist", keys = ["_", "SHLVL", "OLDPWD"] }
output = "capture"
writes = "observed"
` });
		const branch = await speculate("bash", { command: "python3 -m tokenize a.txt | tail -5" });
		expect(text(await actor("bash", { command: "echo first; python3 -m tokenize a.txt | tail -3" }))).toMatch(/^first\n.*NAME +'one'/s);
		expect(await workspace.statistics()).toMatchObject({ served: 0, reused: 1 });
		expect(events().filter(event => event.type === "exec_end" && event.reuse === "subprocess")).toHaveLength(1);
		await branch.dispose();
	});

	it("streams and aborts Actor Bash, keeping what it wrote", async () => {
		const { cwd, workspace, actor, text } = await fixture();
		const updates: string[] = [];
		const controller = new AbortController();
		const pending = createSpecdActorTool(workspace, settings, "bash")("call", { command: "echo started > e.txt; echo started; sleep 30" }, controller.signal,
			((update: unknown) => { updates.push(JSON.stringify(update)); if (updates.at(-1)?.includes("started")) controller.abort(); }) as never);
		const started = performance.now();
		await expect(pending).rejects.toThrow();
		expect(performance.now() - started).toBeLessThan(10_000);
		expect(updates.join("")).toContain("started");
		expect(text(await actor("read", { path: path.join(cwd, "e.txt") }))).toContain("started");
	});

	it("reattaches the next session without a capture and keeps unpublished work", async () => {
		const { cwd, workspace, open, actor, text, events } = await fixture();
		await actor("write", { path: path.join(cwd, "f.txt"), content: "kept\n" });
		await workspace.close();
		expect(readFileSync(path.join(cwd, "f.txt"), "utf8")).toBe("kept\n");
		const next = open();
		await next.prepare();
		expect(text(await actor("read", { path: path.join(cwd, "f.txt") }, next))).toContain("kept");
		expect(events().filter(event => event.type === "prepared").map(event => event.reattached)).toEqual([false, true]);
	});

	it("caps a timeout specd would refuse, for speculation and Actor alike", async () => {
		const { workspace, speculate, actor, text } = await fixture();
		const branch = await speculate("bash", { command: "echo capped", timeout: 120_000 });
		expect(text(await actor("bash", { command: "echo capped", timeout: 120_000 }, workspace, "capped"))).toContain("capped");
		expect(branch.servedTo?.("capped")).toBe(true);
		await branch.dispose();
	});

	it("credits every equivalent speculation the served result counts for", async () => {
		const { workspace, speculate, actor, text } = await fixture();
		const [first, second] = await Promise.all([speculate("bash", { command: "cat a.txt" }), speculate("bash", { command: "cat a.txt" })]);
		expect(text(await actor("bash", { command: "cat a.txt" }, workspace, "both"))).toContain("one");
		expect([first.servedTo?.("both"), second.servedTo?.("both")]).toEqual([true, true]);
		expect(await workspace.statistics()).toMatchObject({ speculations: 1, merged: 1, served: 1 });
		await Promise.all([first.dispose(), second.dispose()]);
	});

	it.skipIf(!observer)("serves an observed read-only command across unrelated Actor writes, and not across its inputs", async () => {
		const { cwd, workspace, speculate, actor, text } = await fixture({ observe: true });
		const other = await speculate("bash", { command: "cat a.txt" });
		const listing = await speculate("bash", { command: "ls; cat a.txt" });
		expect(text(other.output!.result as never)).toContain("one");
		await actor("edit", { path: path.join(cwd, "a.txt"), edits: [{ oldText: "one", newText: "two" }] });
		expect(text(await actor("bash", { command: "cat a.txt" }, workspace, "stale"))).toContain("two");
		expect(other.servedTo?.("stale")).toBe(false);
		const reader = await speculate("bash", { command: "cat a.txt" });
		await actor("write", { path: path.join(cwd, "notes", "n.txt"), content: "n\n" });
		expect(text(await actor("bash", { command: "cat a.txt" }, workspace, "valid"))).toContain("two");
		expect(reader.servedTo?.("valid")).toBe(true);
		expect(text(await actor("bash", { command: "ls; cat a.txt" }, workspace, "listing"))).toContain("notes");
		expect(listing.servedTo?.("listing")).toBe(false);
		// The reader merges into the Actor's kept "cat a.txt" (shortcuts.actor_results), so only two speculations run.
		expect(await workspace.statistics()).toMatchObject({ speculations: 2, merged: 1, observed: 2, unobserved: 0, served: 1, stale: 2, outputOnly: 1 });
		await Promise.all([other.dispose(), listing.dispose(), reader.dispose()]);
	});

	it("speculates file tools natively and serves those whose reads still hold after the Actor moved on", async () => {
		const { cwd, workspace, speculate, actor, text } = await fixture({ merge: true });
		const read = await speculate("read", { path: "a.txt" });
		expect(text(read.output!.result as never)).toContain("one");
		const grep = await speculate("grep", { pattern: "one" });
		expect(text(grep.output!.result as never)).toContain("a.txt");
		const edit = await speculate("edit", { path: path.join(cwd, "a.txt"), edits: [{ oldText: "one", newText: "edited" }] });
		expect(JSON.stringify(edit.output)).toContain(path.join(cwd, "a.txt"));
		const missing = await speculate("read", { path: "later.txt" });
		expect(missing.output!.isError).toBe(true);
		await actor("write", { path: path.join(cwd, "later.txt"), content: "now\n" });
		// read and edit depend on a.txt only; grep lists the root, and missing read later.txt's absence.
		expect(text(await actor("read", { path: "a.txt" }, workspace, "read"))).toContain("one");
		expect(text(await actor("read", { path: "later.txt" }, workspace, "missing"))).toContain("now");
		expect(text(await actor("grep", { pattern: "one" }, workspace, "grep"))).toContain("a.txt");
		await actor("edit", { path: path.join(cwd, "a.txt"), edits: [{ oldText: "one", newText: "edited" }] }, workspace, "edit");
		expect([read, missing, grep, edit].map((branch, i) => branch.servedTo?.(["read", "missing", "grep", "edit"][i]!))).toEqual([true, false, false, true]);
		expect(text(await actor("read", { path: path.join(cwd, "a.txt") }))).toContain("edited");
		await Promise.all([read.dispose(), grep.dispose(), edit.dispose(), missing.dispose()]);
		await workspace.flush();
		expect(readFileSync(path.join(cwd, "a.txt"), "utf8")).toBe("edited\n");
		expect(await workspace.statistics()).toMatchObject({ served: 2, merges: 1 });
	});

	it("reattaches after specd crashed and came back, keeping the Actor's unpublished work", async () => {
		const { cwd, actor, text, restart, speculate } = await fixture();
		await actor("write", { path: path.join(cwd, "kept.txt"), content: "kept\n" });
		await kill("SIGKILL");
		await restart();
		// The first call after the crash finds the connection gone and reconnects; the store kept the session.
		expect(text(await actor("read", { path: path.join(cwd, "kept.txt") }))).toContain("kept");
		expect(existsSync(path.join(cwd, "kept.txt"))).toBe(false);
		const run = await speculate("bash", { command: "cat kept.txt" });
		expect(text(run.output!.result as never)).toContain("kept");
		await run.dispose();
	});

	it("works in the real directory while specd is down and returns to specd when it is back", async () => {
		const { cwd, workspace, actor, text, restart, speculate, events } = await fixture();
		await actor("write", { path: path.join(cwd, "before.txt"), content: "before\n" });
		await kill("SIGTERM"); // a shutdown publishes the session
		expect(readFileSync(path.join(cwd, "before.txt"), "utf8")).toBe("before\n");
		await actor("write", { path: path.join(cwd, "down.txt"), content: "down\n" });
		expect(workspace.degraded).toBeDefined();
		expect(readFileSync(path.join(cwd, "down.txt"), "utf8")).toBe("down\n");
		await expect(speculate("bash", { command: "true" })).rejects.toThrow("unavailable");
		await restart();
		await new Promise(resolve => setTimeout(resolve, 300));
		expect(text(await actor("bash", { command: "cat down.txt before.txt" }))).toContain("down");
		expect(workspace.degraded).toBeUndefined();
		const types = events().map(event => event.type);
		expect(types).toContain("degraded");
		expect(types).toContain("reconnect");
	});

	it("publishes what a killed Pi process left in its session", async () => {
		const { root, socket, cwd, workspace } = await fixture();
		await workspace.close();
		const script = path.join(root, "crash.mts");
		writeFileSync(script, `
			import path from "node:path";
			import { SpecdWorkspace } from ${JSON.stringify(fileURLToPath(new URL("../src/thinkfs/specd-world.ts", import.meta.url)))};
			const workspace = new SpecdWorkspace({ socket: ${JSON.stringify(socket)}, cwd: ${JSON.stringify(cwd)}, eventsFile: ${JSON.stringify(path.join(root, "crash.jsonl"))} });
			await workspace.prepare();
			await workspace.actorExecute("echo unpublished > crash.txt", ${JSON.stringify(cwd)}, { onData: () => undefined }, "crash");
			console.log("ready");
			setInterval(() => undefined, 1000);
		`);
		// Node itself, not the tsx wrapper: SIGKILL must end the process that holds the connection.
		const child = spawn(process.execPath, ["--import", "tsx", script], { cwd: fileURLToPath(new URL("..", import.meta.url)), stdio: ["ignore", "pipe", "inherit"] });
		cleanup.push(() => { child.kill("SIGKILL"); });
		await new Promise<void>((resolve, reject) => {
			child.stdout!.on("data", (data: Buffer) => { if (data.toString().includes("ready")) resolve(); });
			child.once("exit", code => reject(new Error(`the Pi stand-in exited early (${code})`)));
		});
		expect(existsSync(path.join(cwd, "crash.txt"))).toBe(false);
		child.kill("SIGKILL");
		for (let i = 0; i < 100 && !existsSync(path.join(cwd, "crash.txt")); i++) await new Promise(resolve => setTimeout(resolve, 100));
		expect(readFileSync(path.join(cwd, "crash.txt"), "utf8")).toBe("unpublished\n");
	});
});

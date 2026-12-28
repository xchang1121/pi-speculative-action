import { disposable } from "./async.ts";
import { execFileSync, spawn } from "node:child_process";
import fs from "node:fs";
import { once } from "node:events";
import { json } from "node:stream/consumers";
import { lutimes, mkdir, mkdtemp, open, readFile, readdir, realpath, rename, rm, stat, symlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { ResourceInputSession } from "../src/resource-version.ts";
import { FilesystemReadView, settledFilesystemStat } from "../src/filesystem-evidence.ts";
import { readContent } from "../src/content-chunks.ts";
import { fileURLToPath } from "node:url";
import { executionDomainCollector, executionDomainProof, resolveLinuxExecHelper } from "../src/linux-held-exec.ts";
import * as observer from "../src/execution-observer.ts";
import { executionRecords, observeExecution, traceTail } from "../src/execution-observer.ts";
import { createReadTool } from "@earendil-works/pi-coding-agent";
import { createResourceSnapshotExecutionWorld } from "../src/agent-execution-world.ts";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { afterEach, expect, test, vi } from "vitest";
import * as processContext from "../src/process-context.mjs";

afterEach(() => vi.restoreAllMocks());
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/index.ts";
import { createDomainFactBacking, HostFactCache, LinuxProcessReuseBackend } from "../src/linux-process-backend.ts";
import { createLinuxProcessExecutionWorld } from "../src/linux-process-world.ts";
import { resolvePiToolInvocation } from "../src/pi-tool-invocation.ts";
import { SubcomputeService } from "../src/subcompute.ts";
import { WorkspaceSandboxService } from "../src/workspace-sandbox.ts";
import { systemHost } from "./agent-system-fixture.ts";
import { bindBashFixture, createLinuxProcessBenchmark, textOutput } from "./linux-process-fixture.ts";

const linux = test.skipIf(process.platform !== "linux");
const BASE_TAINTS = ["clock", "random", "pid_observation", "descriptor_observation"] as const;
const openBench = async (
	prefix: string,
	opts: Omit<NonNullable<Parameters<typeof systemHost>[2]>, "executionWorlds" | "resolveInvocation"> & {
		extraTools?: Parameters<typeof systemHost>[1];
		extraWorlds?: NonNullable<Parameters<typeof systemHost>[2]>["executionWorlds"];
		resolveInvocation?: NonNullable<Parameters<typeof systemHost>[2]>["resolveInvocation"];
	} = {},
	settings?: Parameters<typeof systemHost>[3],
) => {
	const fixture = await createLinuxProcessBenchmark(prefix, "in_memory", {}, os.homedir());
	const host = systemHost(fixture.workspace, [fixture.tool, ...(opts.extraTools ?? [])], {
		...opts,
		executionWorlds: [fixture.world, ...(opts.extraWorlds ?? [])],
		resolveInvocation: opts.resolveInvocation ?? ((_t, input) => fixture.invocation(input as Record<string, unknown>)),
	}, settings);
	return {
		fixture, host,
		run: (command: string) => host.execute("bash", { command }).then(textOutput),
		async [Symbol.asyncDispose]() { await host.dispose(); await fixture.dispose(); },
	};
};

linux.each([
	["quota", "execution_record_limit"], ["orphan", "no matching entry"], ["truncated", "truncated execution record"],
])("%s trace failure returns native Actor output without publishing partial evidence", async (fault, diagnostic) => {
	const decode = observer.executionRecords;
	if (fault !== "quota") vi.spyOn(observer, "executionRecords").mockImplementation((read, upper) => decode(function* () {
		const bytes = Buffer.concat([...read()]);
		if (!bytes.length) return;
		yield bytes;
		if (fault === "truncated") yield bytes.subarray(0, 47);
		else {
			const orphan = Buffer.from(bytes.subarray(0, 48));
			orphan.writeBigUInt64LE(0xffffffffffffffffn, 24);
			orphan.writeBigUInt64LE(20n, 32);
			orphan.fill(0, 40);
			yield orphan;
		}
	}, upper));
	await using b = await openBench("pi-actor-trace-budget-", {
		config: fault === "quota" ? { processReuse: { maxTraceRecords: 2 } } : {},
	}, { enabled: false });
	await b.fixture.write("input", "original");
	await b.fixture.prepare();
	await b.host.start();
	for (let i = 0; i < 2; i++) expect(await b.run("cat input; printf :done")).toBe("original:done");
	expect(await b.run("printf x >> marker; cat input")).toBe("original");
	expect(await readFile(path.join(b.fixture.workspace, "marker"), "utf8")).toBe("x");
	await b.fixture.backend.flushActorPublications();
	expect(b.fixture.backend.actorMetrics()).toMatchObject({
		hits: 0, wholeCommandHits: 0, published: 0, wholeCommandPublished: 0,
		lastError: expect.stringContaining(diagnostic!),
	});
});

linux("an incomplete private output tree cannot certify its child", async () => {
	const settled = Promise.withResolvers<void>();
	await using b = await openBench("pi-private-quota-", {
		config: { processReuse: { privateTreeBytes: 4 } },
		onEvent(event) {
			if (event.type === "candidate" && (event.state.status === "failed" || event.state.status === "succeeded"))
				settled.resolve();
		},
	}, {});
	const external = path.join(b.fixture.root, "external");
	await mkdir(external);
	await b.fixture.compile("write-ext", {
		code: "#include <fcntl.h>\n#include <unistd.h>\nint main(int n, char **v) { int fd = n == 2 ? open(v[1], O_CREAT | O_WRONLY | O_TRUNC, 0600) : -1; if (fd < 0) return 1; ssize_t w = write(fd, \"0123456789\", 10); close(fd); return w != 10; }",
	});
	await b.fixture.prepare();
	await b.host.start();
	const command = `./write-ext '${external}/done'; :`;
	await b.host.preview("bash", { command });
	await settled.promise;
	expect(b.host.events).toContainEqual(expect.objectContaining({
		type: "candidate", state: expect.objectContaining({
			status: "failed", cause: expect.objectContaining({ detail: expect.stringContaining("external_effects:snapshot_limit") }),
		}),
	}));
	expect(await readdir(external)).toEqual([]);
	expect(b.fixture.backend.metrics().published).toBe(0);
	await b.host.execute("bash", { command });
	expect(await readdir(external)).toEqual(["done"]);
	expect(b.fixture.backend.actorMetrics().hits).toBe(0);
}, 60000);

linux("captured external input images do not trigger snapshot_limit when a speculative command also writes externally", async () => {
	const settled = Promise.withResolvers<string>();
	await using b = await openBench("pi-private-input-links-", {
		config: { processReuse: { replayAcceptedTaints: [...BASE_TAINTS] } },
		onEvent(event) {
			if (event.type === "candidate" && (event.state.status === "failed" || event.state.status === "succeeded"))
				settled.resolve(event.state.status);
		},
	}, {});
	const external = path.join(b.fixture.root, "external");
	const [inputFile, outputFile] = [path.join(external, "config.txt"), path.join(external, "result.txt")];
	await mkdir(external);
	await writeFile(inputFile, "hello-external\n");
	await b.fixture.compile("copy-ext", {
		code: `#include <fcntl.h>\n#include <unistd.h>\nint main(int c, char **v) {\n  if (c != 3) return 2;\n  int i = open(v[1], O_RDONLY), o = open(v[2], O_WRONLY|O_CREAT|O_TRUNC, 0600);\n  if (i < 0 || o < 0) return 3;\n  char b[64]; ssize_t n = read(i, b, sizeof(b));\n  if (n <= 0 || write(o, b, n) != n || write(1, b, n) != n) return 4;\n  return close(i) || close(o);\n}`,
	});
	await b.fixture.prepare();
	await b.host.start();
	const command = `./copy-ext '${inputFile}' '${outputFile}'`;
	await b.host.preview("bash", { command });
	expect(await settled.promise).toBe("succeeded");
	expect(await b.run(command)).toBe("hello-external\n");
	expect(await readFile(outputFile, "utf8")).toBe("hello-external\n");
	expect(b.host.fallbacks).toEqual([]);
}, 60000);

linux.for((["none", "provenance"] as const).flatMap((actorObservationMode) => (["bytes", "metadata", "alias"] as const).map((mode) => ({ actorObservationMode, mode }))))(
	"public process replay projects stdout only when the program observes bytes ($actorObservationMode, $mode)",
	{ timeout: 60000 },
	async ({ mode, actorObservationMode }) => {
		await using b = await openBench("pi-stream-contract-", {
			config: { processReuse: { actorObservationMode, environmentMode: "allowlist", environmentKeys: ["PATH", "HOME", "LANG", "PWD", "SHELL"], replayAcceptedTaints: [...BASE_TAINTS] } },
		}, {});
		await b.fixture.write("input.txt", "first\nsecond\n");
		await b.fixture.compile("emit", {
			code: `#include <fcntl.h>\n#include <unistd.h>\n#include <sys/stat.h>\n#include <string.h>\nint main(int c, char **v) {\n  if (c != 3) return 2;\n  struct stat s;\n  if (!strcmp(v[2], "metadata") && fstat(1, &s)) return 3;\n  if (!strcmp(v[2], "alias")) { int a = dup(1); if (a < 0 || fstat(a, &s)) return 4; close(a); }\n  int i = open(v[1], O_RDONLY); if (i < 0) return 5;\n  char b[256]; ssize_t n = read(i, b, sizeof(b)); close(i);\n  return (n < 0 || write(1, b, n) != n) ? 6 : 0;\n}`,
		});
		await b.fixture.prepare();
		await b.host.start();
		const command = `./emit input.txt ${mode}`;
		await b.host.preview("bash", { command });
		await b.host.ready();
		expect(await b.run(command)).toBe("first\nsecond\n");
		const before = b.fixture.backend.actorMetrics().hits;
		expect(await b.run(`${command} | head -n 1`)).toBe("first\n");
		expect(b.fixture.backend.actorMetrics().hits - before, b.fixture.backend.actorMetrics().lastError).toBe(mode === "bytes" ? 1 : 0);
		if (mode === "bytes") expect(b.host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
		if (mode === "bytes" && actorObservationMode === "provenance") {
			await b.fixture.compile("silent-copy", {
				code: `#include <fcntl.h>\n#include <unistd.h>\nint main(int c, char **v) {\n  if (c != 3) return 2;\n  int i = open(v[1], O_RDONLY), o = open(v[2], O_WRONLY|O_CREAT|O_TRUNC, 0600);\n  if (i < 0 || o < 0) return 3;\n  char b[64]; ssize_t n = read(i, b, sizeof(b));\n  return (n <= 0 || write(o, b, n) != n || close(i) || close(o)) ? 4 : 0;\n}`,
			});
			await b.host.preview("bash", { command: "./silent-copy input.txt copied.txt 2>&1 | cat; printf P" });
			await b.host.ready(2);
			const beforeSilentWrite = b.fixture.backend.actorMetrics().hits;
			expect(await b.run("./silent-copy input.txt copied.txt 2>/dev/null; printf Q")).toBe("Q");
			expect(b.fixture.backend.actorMetrics().hits - beforeSilentWrite, b.fixture.backend.actorMetrics().lastError).toBe(1);
			expect(await readFile(path.join(b.fixture.workspace, "copied.txt"), "utf8")).toBe("first\nsecond\n");
		}
	},
);

test.skipIf(process.platform !== "linux")(
	"attributes unsupported calls across fork and detects inherited fd writes",
	async () => {
		const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
		const collector = await executionDomainCollector(binary);
		const root = await mkdtemp(path.join(os.homedir(), "pi-domain-observer-"));
		const probe = path.join(root, "probe");
		try {
			execFileSync("cc", [
				"-O2",
				fileURLToPath(new URL("./execution-observer-fixture.c", import.meta.url)),
				"-o",
				probe,
			]);
			await using inherited = await open(path.join(root, "inherited"), "w+");
			await inherited.truncate(4096);
			for (const mode of ["private", "shared", "shared-pkey", "shared-futex", "remove", "unknown", "unknown", "fd"]) {
				await using domain = disposable(collector.open());
				const read = domain.trace();
				const [launch, ...args] = domain.launch([probe, mode]);
				execFileSync(launch, args, { stdio: ["ignore", "pipe", "pipe", inherited.fd] });
				const definitions: number[] = [];
				const numbers = [254, 301, 241, 244, 129, 297, 444, 70000];
				const records = executionRecords(() => {
					const bytes = Buffer.concat([...read()]);
					for (let offset = 0; offset < bytes.length; ) {
						const size = bytes.readUInt32LE(offset + 40);
						if (bytes.readBigUInt64LE(offset + 32) === 26n)
							definitions.push(Number(bytes.readBigUInt64LE(offset + 48)));
						offset += (48 + size + 7) & ~7;
					}
					return [bytes];
				});
				await using tail = traceTail(records, root);
				const observation = await observeExecution(tail, probe, root);
				expect(new Set(definitions).size).toBe(definitions.length);
				if (mode === "fd") {
					expect(observation.complete).toBe(false);
					expect(observation.taints).toContain("untracked_fd");
					expect(observation.incompleteReasons).toContain("unresolved_fd_write");
					continue;
				}
				expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
				if (mode === "private") {
					expect(observation.taints).not.toContain("unsupported_syscall");
				} else if (mode !== "unknown") {
					expect(observation.taints).toContain("unsupported_syscall");
					const diagnostic = mode === "shared-futex" ? "futex" : mode === "remove" ? "madvise" : "mprotect";
					expect(observation.unsupportedSyscalls).toEqual([diagnostic]);
				} else {
					expect(definitions).toEqual(expect.arrayContaining(numbers));
					expect(observation.taints).toContain("unsupported_syscall");
					expect(observation.unsupportedSyscalls).toContain("syscall_70000");
					for (const pid of observation.pids!) {
						const uses = records.journal.filter((r) => r.pid === pid && r.unsupported?.name === "syscall_70000");
						expect(uses).toHaveLength(1);
					}
				}
			}
		} finally {
			await rm(root, { recursive: true, force: true });
		}
	},
);

test.skipIf(process.platform !== "linux")(
	"records ordered writes through a redirected stdout alias and bounds repeated regular reads",
	async () => {
		const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
		const domain = (await executionDomainCollector(binary)).open();
		const root = await mkdtemp(path.join(os.tmpdir(), "pi-binary-observation-"));
		const input = path.join(root, "input");
		try {
			await writeFile(input, "data");
			await using directory = await open(root);
			const inode = (await stat(input, { bigint: true })).ino;
			const records = executionRecords(domain.trace());
			await using tail = traceTail(records, root);
			const program = [
				"import os",
				"assert 'input' in os.listdir(4)",
				"fd = os.open('input', os.O_RDONLY)",
				"for _ in range(1500):",
				"    os.read(fd, 1)",
				"    os.pread(fd, 1, 0)",
				"os.close(fd)",
				"out = os.dup(1)",
				"os.dup2(os.open('/dev/null', os.O_WRONLY), 1)",
				"os.write(out, b'one')",
				"child = os.fork()",
				"if not child:",
				"    os.write(2, b'two')",
				"    os._exit(0)",
				"os.waitpid(child, 0)",
				"os.write(out, b'three')",
			].join("\n");
			const [launch, ...args] = domain.launch(["/usr/bin/python3", "-I", "-S", "-c", program]);
			const child = spawn(binary, ["--output-channel=3", launch, ...args], {
				cwd: root,
				stdio: ["ignore", "pipe", "pipe", "pipe", directory.fd],
			});
			const completed = once(child, "close");
			child.stdout!.resume();
			child.stderr!.resume();
			const channel = child.stdio[3] as import("node:stream").Duplex;
			let header = Buffer.alloc(0);
			try {
				for await (const chunk of channel) {
					header = Buffer.concat([header, chunk]);
					if (header.length === 16) channel.end("R");
					if (header.length > 16) throw new Error("invalid output channel header");
				}
				expect((await completed)[0]).toBe(0);
			} finally {
				if (child.exitCode === null && child.signalCode === null) child.kill();
			}
			const outputEndpoints = [0, 8].map((offset) => "socket:[" + header.readBigUInt64LE(offset) + "]");
			const result = await observeExecution(tail, "/usr/bin/python3", root, {
				captureOutput: true,
				outputEndpoints: [outputEndpoints[0]!, outputEndpoints[1]!],
			});
			expect(result.complete, result.incompleteReasons.join(",")).toBe(true);
			expect(result.tracedProcesses).toBe(2);
			expect(result.paths).toContainEqual({ path: root, role: "input", listed: true });
			expect(result.output?.map(({ fd, data }) => [fd, data.toString()])).toEqual([
				[1, "one"],
				[2, "two"],
				[1, "three"],
			]);
			expect(
				records.journal.filter(
					(event) => ["descriptor_read", "pread64"].includes(event.name) && event.anchors[0]?.inode === inode,
				),
			).toHaveLength(1);
		} finally {
			domain.close();
			await rm(root, { recursive: true, force: true });
		}
	},
);

test.skipIf(process.platform !== "linux")("native Actor children feed later Bash calls across command keys", { timeout: 60000 }, async () => {
	await using fixture = disposable(await createLinuxProcessBenchmark("pi-native-child-", "in_memory", {}, os.homedir()));
	await using host = disposable(systemHost(fixture.workspace, [fixture.tool], {
		executionWorlds: [fixture.world],
		resolveInvocation: (_tool, input) => fixture.invocation(input as Record<string, unknown>),
		config: { processReuse: { environmentMode: "allowlist", environmentKeys: ["PATH", "LANG", "HOME"],
			replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation"] } },
	}, { enabled: false }));
	await fixture.write("source.txt", "one\n");
	await fixture.read("source.txt");
	await fixture.prepare();
	await host.start();
	const run = (command: string) => host.execute("bash", { command }).then(textOutput);
	expect(await run("cat source.txt; printf A")).toBe("one\nA");
	await fixture.backend.flushActorPublications();
	const first = fixture.backend.actorMetrics();
	expect(first.published, first.lastError).toBeGreaterThan(0);
	expect(await run("cat source.txt; printf B")).toBe("one\nB");
	const second = fixture.backend.actorMetrics();
	expect(second.hits, second.lastError).toBeGreaterThan(first.hits);
	expect(second.wholeCommandHits).toBe(first.wholeCommandHits);
	expect(host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
	await fixture.write("source.txt", "two\n");
	expect(await run("cat source.txt; printf C")).toBe("two\nC");
	expect(fixture.backend.actorMetrics().hits).toBe(second.hits);
});

linux("uses the actual held process signal state for both publication and reuse", async () => {
	await using b = await openBench("pi-held-context-", {
		config: { processReuse: { replayAcceptedTaints: [...BASE_TAINTS] } },
	}, {});
	await b.fixture.compile("disposition", {
		code: `#include <signal.h>
#include <stdio.h>
int main(void) {
    struct sigaction sa;
    if (sigaction(SIGUSR1, NULL, &sa)) return 1;
    puts(sa.sa_handler == SIG_IGN ? "ignored" : "default");
}`,
	});
	await b.fixture.prepare();
	await b.host.start();
	await b.host.preview("bash", { command: "trap '' USR1; ./disposition; printf preview" });
	await b.host.ready();
	expect(await b.run("trap '' USR1; ./disposition; printf same")).toBe("ignored\nsame");
	expect(b.fixture.backend.actorMetrics().hits).toBe(1);
	expect(await b.run("./disposition; printf different")).toBe("default\ndifferent");
	expect(b.fixture.backend.actorMetrics().hits).toBe(1);
});

linux("Actor provenance reuses execve chains, /dev/null redirects, subtrees, and 2>&1 streams without cross-stream aliasing", { timeout: 60000 }, async () => {
	const fixture = await createLinuxProcessBenchmark("pi-actor-expanded-", "in_memory", {}, os.homedir());
	const external = path.join(fixture.root, "external.txt");
	await using _f = disposable(fixture);
	await using host = disposable(systemHost(fixture.workspace, [fixture.tool], {
		executionWorlds: [fixture.world],
		resolveInvocation: (_t, input) => fixture.invocation(input as Record<string, unknown>),
		config: { processReuse: { environmentMode: "allowlist", environmentKeys: ["PATH", "LANG", "HOME"], stableDevices: ["/dev/null", "/dev/tty", "/dev/zero", "/dev/full", external], replayAcceptedTaints: [...BASE_TAINTS] } },
	}, { enabled: false }));
	await fixture.write("source.txt", "hello\n");
	await fixture.write("check.sh", "cat source.txt | wc -c\n");
	execFileSync("cc", ["-x", "c", "-", "-o", path.join(fixture.workspace, "emit")], { input: '#include <unistd.h>\nint main(void) { return write(1, "hello\\n", 6) != 6; }\n' });
	await symlink("/bin/sh", path.join(fixture.workspace, "script-shell"));
	await lutimes(path.join(fixture.workspace, "script-shell"), new Date(Date.now() + 60_000), new Date(0));
	await readFile(path.join(fixture.workspace, "emit"));
	await fixture.read("source.txt");
	await fixture.read("check.sh");
	await fixture.prepare();
	await host.start();
	const run = (command: string) => host.execute("bash", { command }).then(textOutput);
	const plans = vi.spyOn(fixture.backend.planner, "plan");
	const expectChild = async (command: string, executable: string) => {
		plans.mockClear();
		const before = fixture.backend.actorMetrics().hits;
		const output = await run(command);
		const served = (await Promise.all(plans.mock.results.map((c) => c.value))).flatMap((p) => p.kind === "completed_replay" ? [p.certificate.prototype.executablePath] : []);
		expect(served).toEqual([await realpath(executable)]);
		expect(fixture.backend.actorMetrics().hits).toBe(before + 1);
		return output;
	};
	expect(await run("cat source.txt 2>/dev/null")).toBe("hello\n");
	await fixture.backend.flushActorPublications();
	const afterWholeNull = fixture.backend.actorMetrics();
	expect(afterWholeNull.wholeCommandPublished, afterWholeNull.lastError).toBeGreaterThan(0);
	expect(await run("cat source.txt 2>/dev/null")).toBe("hello\n");
	expect(fixture.backend.actorMetrics().wholeCommandHits).toBeGreaterThan(afterWholeNull.wholeCommandHits);
	expect(await run('out=$(/usr/bin/env ./emit 2>/dev/null); printf "%s:A" "$out"')).toBe("hello:A");
	await fixture.backend.flushActorPublications();
	expect(await expectChild("/usr/bin/env ./emit 2>/dev/null; printf B", "/usr/bin/env")).toBe("hello\nB");
	const beforeSubtree = fixture.backend.actorMetrics();
	expect((await run("./script-shell check.sh; printf A")).replace(/\s+/g, "")).toBe("6A");
	await fixture.backend.flushActorPublications();
	expect(fixture.backend.actorMetrics().published).toBeGreaterThan(beforeSubtree.published);
	expect((await expectChild("./script-shell check.sh; printf B", "/bin/sh")).replace(/\s+/g, "")).toBe("6B");
	await fixture.write("source.txt", "updated-text\n");
	const afterMutate = fixture.backend.actorMetrics();
	expect((await run("./script-shell check.sh; printf C")).replace(/\s+/g, "")).toBe("13C");
	expect(fixture.backend.actorMetrics().hits).toBe(afterMutate.hits);
	const beforeMerged = fixture.backend.actorMetrics();
	expect(await run("sh -c 'printf out; printf err >&2' 2>&1; printf A")).toBe("outerrA");
	await fixture.backend.flushActorPublications();
	const afterMergedPublish = fixture.backend.actorMetrics();
	expect(afterMergedPublish.published, afterMergedPublish.lastError).toBeGreaterThan(beforeMerged.published);
	expect(await run("sh -c 'printf out; printf err >&2' 2>&1; printf B")).toBe("outerrB");
	expect(fixture.backend.actorMetrics().hits, fixture.backend.actorMetrics().lastError).toBeGreaterThan(afterMergedPublish.hits);
	expect(await run("sh -c 'printf out; printf err >&2' 2>/dev/null; printf C")).toBe("outC");
	expect(await run('out=$(sh -c \'printf out; printf err >&2\'); printf "<%s>" "$out"')).toBe("err<out>");
	// Distinct observed silent stderr reuses across 2>/dev/null and 2>&1, while non-empty stderr never aliases.
	expect(await run("./emit; printf S1")).toBe("hello\nS1");
	await fixture.backend.flushActorPublications();
	expect(await expectChild("./emit 2>/dev/null; printf S2", path.join(fixture.workspace, "emit"))).toBe("hello\nS2");
	expect(await expectChild("./emit 2>&1; printf S3", path.join(fixture.workspace, "emit"))).toBe("hello\nS3");
	await fixture.read("source.txt");
	expect(await run("python3 -B -c 'print(open(\"source.txt\").read(), end=\"\")'; printf A")).toBe("updated-text\nA");
	await fixture.backend.flushActorPublications();
	const afterPythonPublish = fixture.backend.actorMetrics();
	expect(await run("python3 -B -c 'print(open(\"source.txt\").read(), end=\"\")'; printf B")).toBe("updated-text\nB");
	expect(fixture.backend.actorMetrics().hits, fixture.backend.actorMetrics().lastError).toBeGreaterThan(afterPythonPublish.hits);
	const redirect = "printf written > ../external.txt";
	await writeFile(external, "first");
	await run(redirect);
	await writeFile(external, "reset");
	await run(redirect);
	expect(await readFile(external, "utf8")).toBe("written");
});

linux("ordinary Python Bash calls consume compilation across producers with default taints", { timeout: 60000 }, async () => {
	await using b = await openBench("pi-python-input-", { config: { processReuse: { replayAcceptedTaints: [] } } });
	const counts = () => b.host.events.reduce((sum, event) => {
		const steps = event.subcomputations?.["python.source_to_code"];
		return { hits: sum.hits + (steps?.hits ?? 0), misses: sum.misses + (steps?.misses ?? 0) };
	}, { hits: 0, misses: 0 });
	const command = (suffix: string) => ({ command: `python3 -B -c 'import feature, sys; print(feature.result, sys.argv[1])' ${suffix}` });
	await b.fixture.write("feature.py", "result = 123\n");
	await b.fixture.prepare();
	await b.host.start();
	await b.host.preview("bash", command("preview"));
	await b.host.ready();
	expect(counts().misses).toBeGreaterThan(0);
	const before = counts();
	expect(textOutput(await b.host.execute("bash", command("first")))).toBe("123 first\n");
	expect(counts().hits).toBeGreaterThan(before.hits);
	expect(b.host.actors.at(-1)?.computation?.hiddenComputeMs).toBeGreaterThan(0);
	const first = counts();
	expect(textOutput(await b.host.execute("bash", command("second")))).toBe("123 second\n");
	expect(counts().hits).toBeGreaterThan(first.hits);
	await b.fixture.write("feature.py", "result = 456\n");
	const previous = counts();
	expect(textOutput(await b.host.execute("bash", command("changed")))).toBe("456 changed\n");
	expect(counts().misses).toBeGreaterThan(previous.misses);
	const changed = counts();
	await b.host.preview("bash", command("later-preview"));
	await b.host.ready(2);
	expect(counts().hits).toBeGreaterThan(changed.hits);
	expect(b.fixture.backend.actorMetrics().wholeCommandHits).toBe(0);
});

linux("a Bash write preserves independent file inputs for other tools", { timeout: 60000 }, async () => {
	await using fixture = disposable(await createLinuxProcessBenchmark("pi-actor-input-", "in_memory", {}, os.homedir()));
	const reader = createResourceSnapshotExecutionWorld(PI_ACTION_SEMANTICS, { maxBytes: () => 1024 * 1024, persistentInputs: { store: fixture.backend.store, internalCache: true } });
	await using host = disposable(systemHost(fixture.workspace, [fixture.tool, createReadTool(fixture.workspace)], {
		executionWorlds: [fixture.world, reader],
		resolveInvocation: (tool, input) => tool === "bash" ? fixture.invocation(input as Record<string, unknown>) : resolvePiToolInvocation(tool, input, { cwd: fixture.workspace, environment: {} }),
		config: { processReuse: { replayAcceptedTaints: [] } },
	}));
	await using session = disposable(new ResourceInputSession({ store: fixture.backend.store, internalCache: true }, 1024 * 1024));
	await fixture.write("header.h", "original\n");
	await fixture.write("from-tool.h", "previewed\n");
	await fixture.prepare();
	await host.start();
	expect(textOutput(await host.execute("bash", { command: "cat header.h; printf created > generated" }))).toBe("original\n");
	await fixture.backend.flushActorPublications();
	expect(fixture.backend.actorMetrics().wholeCommandPublished).toBe(0);
	const target = path.join(fixture.workspace, "header.h");
	const inputs: string[] = [];
	for await (const token of session.reader(path.parse(target).root, new AbortController().signal)(target)) {
		const file = token.view?.snapshotInput(target);
		if (file && "content" in file) inputs.push((await readContent(file.content)).toString());
	}
	expect(inputs).toEqual(["original\n"]);
	const first = fixture.backend.actorMetrics();
	expect(first.fileInputsPublished).toBeGreaterThan(0);
	await expect.poll(async () => settledFilesystemStat(await stat(target, { bigint: true }), Date.now(), target), { timeout: 10000 }).toBe(true);
	expect(textOutput(await host.execute("bash", { command: "printf next-; cat header.h" }))).toBe("next-original\n");
	await fixture.backend.flushActorPublications();
	expect(fixture.backend.actorMetrics().fileInputHits).toBeGreaterThan(first.fileInputHits);
	expect(fixture.backend.actorMetrics().hits).toBe(0);
	await host.preview("read", { path: "from-tool.h" });
	await host.ready();
	const before = fixture.backend.actorMetrics().fileInputHits;
	expect(textOutput(await host.execute("bash", { command: "cat from-tool.h" }))).toBe("previewed\n");
	await fixture.backend.flushActorPublications();
	expect(fixture.backend.actorMetrics().fileInputHits).toBeGreaterThan(before);
	const previous = fixture.backend.metrics().fileInputHits;
	await host.preview("bash", { command: "cat from-tool.h; printf speculative" });
	await host.ready(2);
	expect(fixture.backend.metrics().fileInputHits).toBeGreaterThan(previous);
});

linux.for([false, true])("public Actor persists and replays provenance (exact environment with subcompute=%s)", { timeout: 60000 }, async (exposeToControlledProcesses) => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-provenance-public-"));
	const [cwd, storeRoot] = [path.join(root, "workspace"), path.join(root, "cache")];
	await mkdir(cwd);
	await writeFile(path.join(cwd, "input.txt"), "first\n");
	if (exposeToControlledProcesses)
		execFileSync("cc", [fileURLToPath(new URL("./subcompute-process.c", import.meta.url)), "-o", path.join(cwd, "subcompute-process")]);
	let environment = { PATH: "/usr/bin:/bin", HOME: os.homedir(), LANG: "C", DECLARED: "one", UNOBSERVED: "initial" };
	const open = (configField?: "debug" | "release") => {
		const backend = new LinuxProcessReuseBackend({ storeRoot });
		const { coordinator, tool } = bindBashFixture(backend, cwd, () => environment);
		const world = createLinuxProcessExecutionWorld({ backend, coordinator, storeRoot, tools: ["bash"] });
		const host = systemHost(cwd, [tool], {
			executionWorlds: [world],
			trustedSteps: configField ? [{
				namespace: "config.parse", implementation: configField,
				build: async ({ input }) => Buffer.from(JSON.parse((await input()).toString())[configField] + "\n"),
			}] : [],
			resolveInvocation: (_tool, input) => resolvePiToolInvocation("bash", input, { cwd, shellPath: "/bin/bash", environment }),
			config: {
				storage: { root: storeRoot },
				processReuse: {
					actorObservationMode: "provenance",
					environmentMode: exposeToControlledProcesses ? "exact" : "allowlist",
					environmentKeys: ["PATH", "HOME", "LANG", "DECLARED"], replayAcceptedTaints: [...BASE_TAINTS],
				},
				runtime: { resourceCacheMaxEntries: configField ? 8 : 0 },
				subcomputation: { exposeToControlledProcesses },
			},
		}, { enabled: false, resourceCacheMaxEntries: configField ? 8 : 0 });
		return Object.assign(host, { backend });
	};
	let host = open();
	try {
		const ready = await host.backend.check(true, cwd);
		expect(ready.state, ready.detail).toBe("ready");
		await host.start();
		const command = exposeToControlledProcesses ? "./subcompute-process" : "cat input.txt";
		expect(textOutput(await host.execute("bash", { command }))).toBe("first\n");
		expect(textOutput(await host.execute("bash", { command }))).toBe("first\n");
		await host.backend.flushActorPublications();
		expect(host.backend.actorMetrics().wholeCommandPublished, host.backend.actorMetrics().lastError).toBeGreaterThan(0);
		const database = new DatabaseSync(path.join(storeRoot, "metadata.sqlite"), { readOnly: true });
		try {
			expect(Number(database.prepare("SELECT COUNT(*) AS count FROM certificates").get()!.count)).toBeGreaterThan(0);
		} finally {
			database.close();
		}
		await host.dispose();
		if (!exposeToControlledProcesses) environment = { ...environment, UNOBSERVED: "changed" };
		host = open();
		await host.start();
		for (let i = 0; i < 2; i++) expect(textOutput(await host.execute("bash", { command }))).toBe("first\n");
		expect(host.backend.actorMetrics().wholeCommandHits, host.backend.actorMetrics().lastError).toBe(2);
		expect(host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
		await writeFile(path.join(cwd, "input.txt"), "changed\n");
		expect(textOutput(await host.execute("bash", { command }))).toBe("changed\n");
		expect(host.backend.actorMetrics().wholeCommandHits).toBe(2);
		environment = { ...environment, DECLARED: "two" };
		expect(textOutput(await host.execute("bash", { command }))).toBe("changed\n");
		expect(host.backend.actorMetrics().wholeCommandHits).toBe(2);
		if (exposeToControlledProcesses) {
			const run = (suffix: string) => host.execute("bash", { command: "./subcompute-process --trusted; printf " + suffix }).then(textOutput);
			for (const [index, field] of (["debug", "debug", "release"] as const).entries()) {
				await host.dispose();
				host = open(field);
				await host.start();
				const expected = field === "debug" ? "first" : "second";
				expect(await run("A")).toBe(expected + "\nA");
				expect(await run("B")).toBe(expected + "\nB");
				await host.backend.flushActorPublications();
				if (index === 1) expect(host.backend.actorMetrics().wholeCommandHits).toBeGreaterThan(0);
				if (field === "release") expect(host.backend.actorMetrics().wholeCommandHits).toBe(0);
			}
		}
	} finally {
		await host.dispose();
		await rm(root, { recursive: true, force: true });
	}
});

linux.for([false, true])("public speculative execution survives memory eviction and replays SQLite L2 (subcompute=%s)", { timeout: 60000 }, async (exposeToControlledProcesses) => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-speculative-l2-"));
	const [cwd, storeRoot] = [path.join(root, "workspace"), path.join(root, "cache")];
	await mkdir(cwd);
	await writeFile(path.join(cwd, "input.txt"), "published by speculation\n");
	if (exposeToControlledProcesses)
		execFileSync("cc", [fileURLToPath(new URL("./subcompute-process.c", import.meta.url)), "-o", path.join(cwd, "subcompute-process")]);
	const environment = { PATH: "/usr/bin:/bin", HOME: os.homedir(), LANG: "C", PWD: cwd };
	const config = resolveSpeculativeConfig({
		storage: { root: storeRoot }, runtime: { completedProcesses: 1, resourceCacheMaxEntries: 1 },
		subcomputation: { exposeToControlledProcesses }, processReuse: { replayAcceptedTaints: [...BASE_TAINTS] },
	});
	const backend = withSpeculativeConfig(config, () => new LinuxProcessReuseBackend({ storeRoot }));
	const invocation = (command: string) => resolvePiToolInvocation("bash", { command }, { cwd, environment, shellPath: "/bin/bash" })!;
	const { coordinator, tool } = bindBashFixture(backend, cwd, () => environment, (req) => invocation(req.command).process);
	const world = createLinuxProcessExecutionWorld({ backend, coordinator, storeRoot, tools: ["bash"] });
	const host = systemHost(cwd, [tool], {
		config, executionWorlds: [world], resolveInvocation: (_tool, input) => invocation((input as { command: string }).command),
	}, { resourceCacheMaxEntries: 1 });
	try {
		await host.start();
		const command = exposeToControlledProcesses ? "./subcompute-process" : "cat input.txt";
		expect(textOutput(await host.execute("bash", { command }))).toBe("published by speculation\n");
		const nativeCalls = host.fallbacks.length;
		await host.preview("bash", { command }); await host.ready();
		expect(textOutput(await host.execute("bash", { command }))).toBe("published by speculation\n");
		expect(host.fallbacks.length, JSON.stringify(host.events)).toBe(nativeCalls);
		await host.preview("bash", { command: "printf second" }); await host.ready(2);
		expect(textOutput(await host.execute("bash", { command: "printf second" }))).toBe("second");
		await world.storage!.maintain("gc");
		const database = new DatabaseSync(path.join(storeRoot, "metadata.sqlite"), { readOnly: true });
		try {
			const rows = database.prepare("SELECT value FROM certificates").all();
			expect(rows.length).toBeGreaterThan(0);
			expect(rows.some((row) => JSON.parse(String(row.value)).producer.execution.authority === "speculative")).toBe(true);
		} finally { database.close(); }
		const before = backend.actorMetrics().wholeCommandHits;
		expect(textOutput(await host.execute("bash", { command }))).toBe("published by speculation\n");
		expect(backend.actorMetrics().wholeCommandHits, backend.actorMetrics().lastError).toBe(before + 1);
		expect(host.actors.at(-1)?.computation?.reusedComputeMs).toBeGreaterThan(0);
	} finally { await host.dispose(); await rm(root, { recursive: true, force: true }); }
});

linux("session seal revalidates subcompute channels and blocks unproven root publication", { timeout: 60000 }, async () => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-subcompute-seal-"));
	const [cwd, storeRoot] = [path.join(root, "workspace"), path.join(root, "cache")];
	await mkdir(cwd);
	await writeFile(path.join(cwd, "input.txt"), "before\n");
	execFileSync("cc", [fileURLToPath(new URL("./subcompute-process.c", import.meta.url)), "-o", path.join(cwd, "subcompute-process")]);
	const config = resolveSpeculativeConfig({
		storage: { root: storeRoot },
		subcomputation: { exposeToControlledProcesses: true },
		processReuse: { replayAcceptedTaints: [...BASE_TAINTS] },
	});
	const backend = withSpeculativeConfig(config, () => new LinuxProcessReuseBackend({ storeRoot }));
	const sandbox = withSpeculativeConfig(config, () => new WorkspaceSandboxService(backend.store));
	const subcompute = withSpeculativeConfig(config, () => new SubcomputeService(cwd, backend.store, () => 4 * 1024 * 1024));
	try {
		const baseEnv = { PATH: "/usr/bin:/bin", HOME: os.homedir(), LANG: "C", PWD: cwd };
		const subEnv = await withSpeculativeConfig(config, () => subcompute.controlledEnvironment(baseEnv));
		const environment = { ...baseEnv, ...subEnv };
		const command = "./subcompute-process";
		const invocation = resolvePiToolInvocation("bash", { command }, { cwd, environment, shellPath: "/bin/bash" })!.process!;
		await withSpeculativeConfig(config, () =>
			sandbox.withWorkspace(cwd, async (workspace) => {
				const session = await backend.open({ sourceRoot: cwd, workspace, adoptable: true, invocation });
				try {
					const out: Buffer[] = [];
					const res = await session.executor.execute({
						command, cwd, environment,
						onData: (chunk) => out.push(Buffer.from(chunk)),
					});
					expect(res.exitCode).toBe(0);
					expect(Buffer.concat(out).toString()).toBe("before\n");
					// Revoke the subcompute scope after child exit but before session seal.
					await subcompute.dispose();
					await session.seal();
					expect(session.delivery.unadoptable?.()).toBe(true);
					expect(session.delivery.metrics().wholeCommandPublished).toBe(0);
				} finally {
					await session.close();
				}
			}),
		);
	} finally {
		await subcompute.dispose();
		await backend.dispose();
		await sandbox.dispose();
		await rm(root, { recursive: true, force: true });
	}
});

linux("samples mutable self memory nodes, isolates concurrent child scheduling probes, and matches kernel SCHED_BATCH reset-on-fork inheritance", async () => {
	const realReadFileSync = fs.readFileSync.bind(fs);
	let simulatedMems = "0";
	vi.spyOn(fs, "readFileSync").mockImplementation(((target: unknown, ...rest: unknown[]) =>
		target === "/proc/self/status" || target === `/proc/${process.pid}/status`
			? String(realReadFileSync(target as string, "utf8")).replace(/^Mems_allowed_list:\s*.*$/m, `Mems_allowed_list:\t${simulatedMems}`)
			: (realReadFileSync as (...args: unknown[]) => unknown)(target, ...rest)
	) as typeof fs.readFileSync);
	expect((await processContext.captureProcessScheduling(process.pid)).memoryNodes).toBe("0");
	simulatedMems = "1";
	expect((await processContext.captureProcessScheduling(process.pid)).memoryNodes).toBe("1");
	vi.restoreAllMocks();
	const baseNice = (await processContext.captureProcessScheduling(process.pid)).nice;
	const forkProbe = "import json, os, sys\nos.nice(int(sys.argv[1]))\nos.sched_setscheduler(0, os.SCHED_BATCH | os.SCHED_RESET_ON_FORK, os.sched_param(0))\npid = os.fork()\nif pid == 0:\n print(json.dumps({'policy': os.sched_getscheduler(0), 'nice': os.getpriority(os.PRIO_PROCESS, 0)}), flush=True)\n os._exit(0)\nos.close(1)\nos.waitpid(pid, 0)\nsys.stdin.buffer.read()";
	const parents = [2, 9].map((delta) => {
		const child = spawn("python3", ["-c", forkProbe, String(delta)], { stdio: ["pipe", "pipe", "inherit"] });
		return { child, closed: once(child, "close") };
	});
	try {
		const forks = await Promise.all(parents.map(({ child }) => json(child.stdout)));
		const sampleParent = ({ child }: (typeof parents)[number]) => processContext.captureProcessScheduling(child.pid!);
		const serial = [];
		for (const parent of parents) serial.push(await sampleParent(parent));
		const concurrent = await Promise.all(parents.map(sampleParent));
		expect(serial.map((s) => s.nice)).toEqual([baseNice + 2, baseNice + 9]);
		expect(concurrent.map((s) => s.nice)).toEqual([baseNice + 2, baseNice + 9]);
		for (const [index, parent] of serial.entries()) {
			expect(parent.policy).toBe(3 | 0x40000000);
			expect(forks[index]).toEqual({ policy: 3, nice: parent.nice });
			const { policy, nice } = processContext.forkedProcessScheduling(parent);
			expect({ policy, nice }).toEqual(forks[index]);
		}
	} finally {
		for (const { child } of parents) child.stdin.end();
		await Promise.all(parents.map(({ closed }) => closed));
	}
});

linux("replays adjacent stdout writes with a one-event budget", async () => {
	await using b = await openBench("pi-coalesce-events-", {
		config: { processReuse: { maxOutputEvents: 1, replayAcceptedTaints: [...BASE_TAINTS] } },
	}, { enabled: false });
	await b.fixture.compile("emit-pair", { arguments: ["-static"], code: '#include <unistd.h>\nint main(void) { return write(1, "A", 1) != 1 || usleep(20000) || write(1, "B", 1) != 1; }' });
	await b.fixture.read("emit-pair");
	await b.fixture.prepare();
	await b.host.start();
	expect(await b.run("./emit-pair")).toBe("AB");
	await b.fixture.backend.flushActorPublications();
	const first = b.fixture.backend.actorMetrics();
	expect(first.wholeCommandPublished, first.lastError).toBeGreaterThan(0);
	expect(await b.run("./emit-pair")).toBe("AB");
	expect(b.fixture.backend.actorMetrics().wholeCommandHits).toBe(first.wholeCommandHits + 1);
});

linux("replays output status flag changes onto the caller shared OFD across pipe tails", async () => {
	await using b = await openBench("pi-output-flags-", {
		config: { processReuse: { replayAcceptedTaints: [...BASE_TAINTS] } },
	}, { enabled: false });
	await b.fixture.compile("set-nb", {
		arguments: ["-static"],
		code: '#include <fcntl.h>\n#include <unistd.h>\nint main(void) { int f = fcntl(1, F_GETFL); if (f < 0 || fcntl(1, F_SETFL, f | O_NONBLOCK) < 0) return 1; return write(1, "line1\\nline2\\n", 12) != 12; }',
	});
	await b.fixture.read("set-nb");
	await b.fixture.prepare();
	await b.host.start();
	const probe = `sh -c './set-nb; python3 -c "import fcntl, os; print(\\\"NB=\\\" + str(bool(fcntl.fcntl(1, fcntl.F_GETFL) & os.O_NONBLOCK)))"'`;
	expect(await b.run(`${probe} | head -3`)).toBe("line1\nline2\nNB=True\n");
	await b.fixture.backend.flushActorPublications();
	const first = b.fixture.backend.actorMetrics();
	expect(first.published, first.lastError).toBeGreaterThan(0);
	expect(await b.run(`${probe} | tail -2`)).toBe("line2\nNB=True\n");
	expect(b.fixture.backend.actorMetrics().hits, b.fixture.backend.actorMetrics().lastError).toBeGreaterThan(first.hits);
});

linux("replays Actor subtrees whose only writes are exclusively created and removed ephemeral paths", async () => {
	await using b = await openBench("pi-ephemeral-writes-", {
		config: { processReuse: { replayAcceptedTaints: [...BASE_TAINTS] } },
	}, { enabled: false });
	await b.fixture.write("preexisting.tmp", "keep\n");
	await b.fixture.prepare();
	// Prime workspace directory atime before test so Python's initial os.listdir/stat does not trigger relatime drift.
	fs.readdirSync(b.fixture.workspace);
	await b.host.start();
	const ephemeralScript =
		"python3 -B -c '" +
		'import os, tempfile; ' +
		'd = tempfile.mkdtemp(prefix="pi_eph_"); ' +
		'p = os.path.join(d, "a.txt"); ' +
		'fd = os.open(p, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600); ' +
		'os.write(fd, b"ok"); os.close(fd); ' +
		'os.unlink(p); os.rmdir(d); ' +
		'print("L1\\nL2")' +
		"'";
	expect(await b.run(`${ephemeralScript} | head -1`)).toBe("L1\n");
	await b.fixture.backend.flushActorPublications();
	const afterFirst = b.fixture.backend.actorMetrics();
	expect(afterFirst.published, afterFirst.lastError).toBeGreaterThan(0);
	expect(await b.run(`${ephemeralScript} | tail -1`)).toBe("L2\n");
	expect(b.fixture.backend.actorMetrics().hits, b.fixture.backend.actorMetrics().lastError).toBeGreaterThan(afterFirst.hits);
	// Soundness: a surviving write or a non-exclusive write to an existing file must not publish.
	await b.fixture.backend.flushActorPublications();
	const beforeUnsafe = b.fixture.backend.actorMetrics();
	expect(await b.run(`python3 -B -c 'open("survive.tmp", "w").write("x"); print("S")' | head -1`)).toBe("S\n");
	expect(await b.run(`python3 -B -c 'import os; open("preexisting.tmp", "w").write("y"); os.unlink("preexisting.tmp"); print("D")' | head -1`)).toBe("D\n");
	await b.fixture.backend.flushActorPublications();
	expect(b.fixture.backend.actorMetrics().published).toBe(beforeUnsafe.published);
});

linux("allows pidfd_send_signal and waitid(P_PIDFD) on traced child processes without ipc taint", async () => {
	await using b = await openBench("pi-pidfd-", {
		config: { processReuse: { replayAcceptedTaints: [...BASE_TAINTS] } },
	}, { enabled: false });
	await b.fixture.compile("pidfd-probe", {
		arguments: ["-static"],
		code: [
			"#define _GNU_SOURCE",
			"#include <sys/syscall.h>",
			"#include <sys/wait.h>",
			"#include <unistd.h>",
			"int main(void) {",
			"  pid_t child = fork();",
			"  if (child < 0) return 1;",
			"  if (child == 0) _exit(0);",
			"  int fd = (int)syscall(SYS_pidfd_open, child, 0);",
			"  if (fd < 0) return 2;",
			"  if (syscall(SYS_pidfd_send_signal, fd, 0, 0, 0) < 0 && 0) return 3;",
			"  siginfo_t info = {0};",
			"  int wr = (int)syscall(SYS_waitid, 3 /* P_PIDFD */, fd, &info, WEXITED, 0);",
			"  close(fd);",
			"  return wr < 0 ? 4 : 0;",
			"}",
		].join("\n"),
	});
	await b.fixture.read("pidfd-probe");
	await b.fixture.prepare();
	await b.host.start();
	expect(await b.run("./pidfd-probe && echo OK")).toBe("OK\n");
	await b.fixture.backend.flushActorPublications();
	const first = b.fixture.backend.actorMetrics();
	expect(first.wholeCommandPublished, first.lastError).toBeGreaterThan(0);
	expect(await b.run("./pidfd-probe && echo OK")).toBe("OK\n");
	expect(b.fixture.backend.actorMetrics().wholeCommandHits).toBe(first.wholeCommandHits + 1);
});

test("executionRecords retires calls safely across out-of-order interrupt and return frames", () => {
	const makeHeader = (id: bigint, kind: number, size: number, error = 0, pid = 42) => {
		const buf = Buffer.alloc(48 + size);
		buf.writeBigUInt64LE(1n, 0);
		buf.writeBigUInt64LE((BigInt(pid) << 32n) | BigInt(pid), 8);
		buf.writeBigUInt64LE(1000n, 16);
		buf.writeBigUInt64LE(id, 24);
		buf.writeBigUInt64LE(BigInt(kind), 32);
		buf.writeUInt32LE(size, 40);
		buf.writeInt32LE(error, 44);
		return buf;
	};
	const call = (id: bigint, nr: number) => {
		const f = makeHeader(id, 16, 104);
		f.writeUInt32LE(nr, 48);
		return f;
	};
	const ret = (id: bigint, result = 0n) => {
		const f = makeHeader(id, 20, 64);
		f.writeBigInt64LE(result, 48);
		return f;
	};
	const chunks: Buffer[] = [
		// kind 9 (interrupted) arrives before kind 20 (PI_RETURN)
		call(2n, 257 /* openat */),
		makeHeader(2n, 9, 0),
		ret(2n, -2n),
	];
	const reader = observer.executionRecords(() => chunks.splice(0));
	expect(() => reader.read()).not.toThrow();
	expect(reader.journal.some((r) => r.incomplete === "interrupted_execution_call:openat")).toBe(true);
});

linux("directory-entry absence continuity ignores sibling churn and rejects target create/unlink or rename", async () => {
	const root = await mkdtemp(path.join(os.tmpdir(), "pi-entry-absence-"));
	const dir = path.join(root, "ext");
	await mkdir(dir, { recursive: true });
	const target = path.join(dir, "missing.conf");
	const sibling = path.join(dir, "sibling.tmp");
	const other = path.join(dir, "other.tmp");
	const helper = await resolveLinuxExecHelper();
	const collector = await executionDomainCollector(helper);
	const proof = executionDomainProof(collector, root);
	try {
		const verifySibling = proof.seal([{ kind: "absence", path: target }], (p: string) => p);
		await writeFile(sibling, "x");
		await rm(sibling);
		expect(verifySibling()).toBe(true);

		const proof2 = proof.snapshot();
		const verifyTarget = proof2.seal([{ kind: "absence", path: target }], (p: string) => p);
		await writeFile(target, "created");
		await rm(target);
		expect(verifyTarget()).toBe(false);

		const proof3 = proof.snapshot();
		const verifyRename = proof3.seal([{ kind: "absence", path: target }], (p: string) => p);
		await writeFile(other, "src");
		await rename(other, target);
		await rm(target);
		expect(verifyRename()).toBe(false);
	} finally {
		proof.close();
		await rm(root, { recursive: true, force: true });
	}
});

linux("strips kernel-proven pure relatime advance on external symlinks at session seal", { timeout: 60000 }, async () => {
	const settled = Promise.withResolvers<void>();
	await using b = await openBench("pi-symlink-relatime-", {
		config: { processReuse: { environmentMode: "allowlist", environmentKeys: ["PATH", "LANG", "HOME"], replayAcceptedTaints: [...BASE_TAINTS, "confinement_observation"] } },
		onEvent(event) {
			if (event.type === "candidate" && event.state.status !== "running") settled.resolve();
		},
	}, {});
	const extDir = await mkdtemp(path.join(os.homedir(), ".pi-ext-symlink-"));
	try {
		const target = path.join(extDir, "real-file");
		const link = path.join(extDir, "link-file");
		await writeFile(target, "hello-relatime\n");
		await symlink("real-file", link);
		const mtime = new Date(Date.now() - 48 * 3600 * 1000);
		const atime = new Date(Date.now() - 36 * 3600 * 1000);
		await lutimes(target, atime, mtime);
		await lutimes(link, atime, mtime);
		await b.fixture.prepare();
		await b.host.start();
		const command = `stat -c %F '${link}' && cat '${link}'`;
		await b.host.preview("bash", { command });
		await settled.promise;
		const finished = b.host.events.find((ev) => ev.type === "candidate" && ev.state.status !== "running");
		expect(finished && finished.type === "candidate" ? finished.state.status : undefined, JSON.stringify(finished)).toBe("succeeded");
		expect(await b.run(command)).toContain("hello-relatime");
		expect(b.host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "actor", origin: "preview" });
	} finally {
		await rm(extDir, { recursive: true, force: true });
	}
});

linux("allows .. ascent through a self-created non-symlink workspace dir while failing closed on created symlinks", async () => {
	let settled = Promise.withResolvers<void>();
	await using b = await openBench("pi-ascend-created-dir-", {
		config: { processReuse: { environmentMode: "allowlist", environmentKeys: ["PATH", "LANG", "HOME"], replayAcceptedTaints: [...BASE_TAINTS, "confinement_observation"] } },
		onEvent(event) {
			if (event.type === "candidate" && event.state.status !== "running") settled.resolve();
		},
	}, {});
	await mkdir(path.join(b.fixture.workspace, "src"), { recursive: true });
	await mkdir(path.join(b.fixture.workspace, "deep", "sub"), { recursive: true });
	await writeFile(path.join(b.fixture.workspace, "src", "input.txt"), "payload-ok\n");
	await writeFile(path.join(b.fixture.workspace, "deep", "secret.txt"), "deep-secret\n");
	await b.fixture.prepare();
	await b.host.start();
	const goodCmd = `node -e 'const fs=require("fs");fs.mkdirSync("ylwrap_tmp");process.stdout.write(fs.readFileSync("ylwrap_tmp/../src/input.txt","utf8"));fs.rmdirSync("ylwrap_tmp")'`;
	await b.host.preview("bash", { command: goodCmd });
	await settled.promise;
	const goodDone = b.host.events.find((ev) => ev.type === "candidate" && ev.state.status !== "running");
	expect(goodDone && goodDone.type === "candidate" ? goodDone.state.status : undefined, JSON.stringify(goodDone)).toBe("succeeded");
	expect(await b.run(goodCmd)).toContain("payload-ok");
	expect(b.host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "actor", origin: "preview" });
	await b.host.finish();

	// Negative soundness check: ascending .. through a newly created symlink in the same process MUST fail closed.
	settled = Promise.withResolvers<void>();
	await b.host.start();
	const badCmd = `node -e 'const fs=require("fs");fs.symlinkSync("deep/sub","link_tmp");process.stdout.write(fs.readFileSync("link_tmp/../secret.txt","utf8"));fs.unlinkSync("link_tmp")'`;
	await b.host.preview("bash", { command: badCmd });
	await settled.promise;
	const badEvents = b.host.events.filter((ev) => ev.type === "candidate" && ev.state.status !== "running");
	const badDone = badEvents.at(-1);
	expect(badDone && badDone.type === "candidate" ? badDone.state.status : undefined, JSON.stringify(badDone)).toBe("failed");
});

linux("keeps raw statx truth on concurrent fork COW -EFAULT without unreadable_execution_record", async () => {
	const dir = await mkdtemp(path.join(os.tmpdir(), "pi-statx-cow-"));
	const src = path.join(dir, "repro.c");
	const bin = path.join(dir, "repro");
	try {
		await writeFile(src, [
			"#define _GNU_SOURCE",
			"#include <fcntl.h>",
			"#include <pthread.h>",
			"#include <string.h>",
			"#include <sys/stat.h>",
			"#include <sys/syscall.h>",
			"#include <sys/wait.h>",
			"#include <unistd.h>",
			"static volatile int stop = 0; static const char *target = 0;",
			"static void *forker(void *a){(void)a;for(int i=0;i<250&&!stop;i++){pid_t p=fork();if(p==0)_exit(0);if(p>0)waitpid(p,0,0);}stop=1;return 0;}",
			"static void *statter(void *a){(void)a;struct statx sx;while(!stop)syscall(SYS_statx,AT_FDCWD,target,0,STATX_BASIC_STATS,&sx);return 0;}",
			"int main(int c,char **v){target=v[1];if(c>2&&!strcmp(v[2],\"--self\")){int fd=open(target,O_CREAT|O_WRONLY|O_TRUNC,0644);if(fd>=0){if(write(fd,\"x\",1)<0){}close(fd);}}",
			"pthread_t f,s[4];for(int i=0;i<4;i++)pthread_create(&s[i],0,statter,0);pthread_create(&f,0,forker,0);pthread_join(f,0);for(int i=0;i<4;i++)pthread_join(s[i],0);return 0;}",
		].join("\n"));
		try { execFileSync("gcc", ["-O2", "-pthread", src, "-o", bin], { stdio: "ignore" }); } catch { return; }
		let settled = Promise.withResolvers<void>();
		await using b = await openBench("pi-statx-cow-ws-", {
			config: { processReuse: { environmentMode: "allowlist", environmentKeys: ["PATH", "LANG", "HOME"], replayAcceptedTaints: [...BASE_TAINTS, "confinement_observation"] } },
			onEvent(event) {
				if (event.type === "candidate" && event.state.status !== "running") settled.resolve();
			},
		}, {});
		await writeFile(path.join(b.fixture.workspace, "probe.txt"), "hello\n");
		await b.fixture.prepare();
		await b.host.start();
		const selfCmd = `'${bin}' self_new.txt --self`;
		await b.host.preview("bash", { command: selfCmd });
		await settled.promise;
		const selfDone = b.host.events.filter((ev) => ev.type === "candidate" && ev.state.status !== "running").at(-1);
		expect(selfDone && selfDone.type === "candidate" ? selfDone.state.status : undefined, JSON.stringify(selfDone)).toBe("succeeded");
		await b.run(selfCmd);
		expect(b.host.actors.at(-1)?.settlement.provider).toMatchObject({ kind: "actor", origin: "preview" });
		await b.host.finish();

		// Pre-existing workspace file must never emit unreadable_execution_record; if physical metadata leaked, seal must fail closed.
		settled = Promise.withResolvers<void>();
		await b.host.start();
		const preCmd = `'${bin}' probe.txt`;
		await b.host.preview("bash", { command: preCmd });
		await settled.promise;
		const preDone = b.host.events.filter((ev) => ev.type === "candidate" && ev.state.status !== "running").at(-1);
		expect(JSON.stringify(preDone)).not.toContain("unreadable_execution_record");
		await b.run(preCmd);
	} finally {
		await rm(dir, { recursive: true, force: true });
	}
}, 60000);

linux("keeps HostFactCache shared slots version-owned across in-flight entry, chain, and direct proof writebacks", async () => {
	const root = await mkdtemp(path.join(os.tmpdir(), "pi-host-fact-ver-"));
	const workspace = path.join(root, "ws");
	const hostDir = path.join(root, "host");
	const file = path.join(hostDir, "probe.txt");
	await mkdir(workspace, { recursive: true });
	await mkdir(hostDir, { recursive: true });
	await writeFile(file, "v1");
	try {
		const backing = createDomainFactBacking(workspace);
		backing.version = 1n;
		const makeFakeStat = (blocks: bigint, ino = 1001n, isDir = false): fs.BigIntStats =>
			({
				dev: 42n, ino, mode: isDir ? 0o040755n : 0o100644n, nlink: 1n,
				uid: BigInt(process.getuid?.() ?? 0), gid: BigInt(process.getgid?.() ?? 0), rdev: 0n,
				size: blocks * 512n, blksize: 4096n, blocks,
				atimeNs: 1n, mtimeNs: blocks, ctimeNs: blocks, birthtimeNs: 1n,
				atimeMs: 0n, mtimeMs: 0n, ctimeMs: 0n, birthtimeMs: 0n,
				atime: new Date(0), mtime: new Date(0), ctime: new Date(0), birthtime: new Date(0),
				isFile: () => !isDir, isDirectory: () => isDir, isSymbolicLink: () => false,
				isBlockDevice: () => false, isCharacterDevice: () => false, isFIFO: () => false, isSocket: () => false,
			}) as fs.BigIntStats;
		const gateV1 = Promise.withResolvers<void>();
		const v1Stat = makeFakeStat(8n);
		const v2Stat = makeFakeStat(16n);
		const dirStat = makeFakeStat(8n, 2000n, true);
		const rootStat = makeFakeStat(8n, 1n, true);
		const makeView = (fileStat: fs.BigIntStats, delayFile?: Promise<void>) =>
			({
				stat: async (p: string) => {
					if (p === file) { if (delayFile) await delayFile; return fileStat; }
					return p === "/" ? rootStat : dirStat;
				},
				statWithPathSync: () => undefined,
				statWithPath: async (p: string) => {
					if (p === file) { if (delayFile) await delayFile; return { stat: fileStat, resolvedPath: p }; }
					return { stat: p === "/" ? rootStat : dirStat, resolvedPath: p };
				},
				readlink: async () => { throw Object.assign(new Error("EINVAL"), { code: "EINVAL" }); },
			}) as unknown as FilesystemReadView;

		// 1. File changes while v1 entry/chain is in flight: v2 consumer must get blocks=16, not stale v1 promise.
		const cacheV1 = new HostFactCache({ view: makeView(v1Stat, gateV1.promise), sourceRoot: workspace, deniedPaths: [], backing });
		const pendingV1Entry = cacheV1.entry(file);
		const pendingV1Chain = cacheV1.walkQualifiedChain(file);

		backing.version = 2n;
		const cacheV2 = new HostFactCache({ view: makeView(v2Stat), sourceRoot: workspace, deniedPaths: [], backing });
		const entryV2 = await cacheV2.entry(file);
		expect(entryV2.info.blocks).toBe(16n);
		const chainV2 = await cacheV2.walkQualifiedChain(file);
		expect(chainV2?.entry.info.blocks).toBe(16n);
		expect(backing.paths.get(file)?.resolvedEntry?.info.blocks).toBe(16n);
		expect(backing.paths.get(file)?.resolvedChain?.entry.info.blocks).toBe(16n);

		// 2. Releasing stale v1 entry/chain must not pollute v2 slot.
		gateV1.resolve();
		const entryV1 = await pendingV1Entry;
		const chainV1 = await pendingV1Chain;
		expect(entryV1.info.blocks).toBe(8n);
		expect(chainV1?.entry.info.blocks).toBe(8n);
		expect(backing.paths.get(file)?.resolvedEntry?.info.blocks).toBe(16n);
		expect(backing.paths.get(file)?.resolvedChain?.entry.info.blocks).toBe(16n);

		// 3. Direct proof recorded by stale v1 consumer must not overwrite v2's capturedChain proof (blocks=16).
		await cacheV1.initRootNode();
		await cacheV2.initRootNode();
		const parts = path.posix.dirname(file).split("/").filter(Boolean);
		const stack = parts.map((_, idx) => ({
			kind: "directory" as const,
			path: `/${parts.slice(0, idx + 1).join("/")}`,
			repository: `/${parts.slice(0, idx + 1).join("/")}`,
			info: dirStat,
		}));
		const makeWalked = (leafInfo: fs.BigIntStats) => ({
			path: file, hops: 0, links: [], leafInfo, stack, hostComplete: true,
		});
		const dep = {
			kind: "file" as const, path: file, role: "input" as const,
			contentDigest: "sha256:0000000000000000000000000000000000000000000000000000000000000000" as const,
			metadataDigest: "sha256:0000000000000000000000000000000000000000000000000000000000000000" as const,
		};
		cacheV2.capturedChains.delete(file);
		cacheV2.recordDirectProof(makeWalked(v2Stat), dep);
		const v2Proof = backing.paths.get(file)?.capturedChain;
		expect(v2Proof?.kind).toBe("object");
		expect(v2Proof?.kind === "object" ? v2Proof.chain[0]?.blocks : undefined).toBe(16n);

		cacheV1.capturedChains.delete(file);
		cacheV1.recordDirectProof(makeWalked(v1Stat), dep);
		const afterStaleDirect = backing.paths.get(file)?.capturedChain;
		expect(afterStaleDirect?.kind).toBe("object");
		expect(afterStaleDirect?.kind === "object" ? afterStaleDirect.chain[0]?.blocks : undefined).toBe(16n);
		// Stale consumer still retains its own local proof without corrupting shared backing.
		const localV1 = cacheV1.capturedChains.get(file);
		expect(localV1?.kind === "object" ? localV1.chain[0]?.blocks : undefined).toBe(8n);
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

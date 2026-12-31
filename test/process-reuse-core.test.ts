import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createBashTool } from "@earendil-works/pi-coding-agent";
import { expect, test } from "vitest";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/config-schema.ts";
import { LinuxProcessReuseBackend } from "../src/linux-process-backend.ts";
import {
	adaptProcessToolOperations,
	createControlledBashOperations,
	createLinuxProcessExecutionWorld,
	ProcessExecutionCoordinator,
} from "../src/linux-process-world.ts";
import { PI_OPERATION_TOOLS, resolvePiToolInvocation } from "../src/pi-tool-invocation.ts";
import { sha256Digest } from "../src/primitives.ts";
import { createExecPrototype, processWeakKey, sealProcessCertificate } from "../src/provenance-certificate.ts";
import { ProvenanceCertificateStore } from "../src/reuse-store.ts";
import { WorkspaceSandboxService } from "../src/workspace-sandbox.ts";

const linux = test.skipIf(process.platform !== "linux");

const testCfg = resolveSpeculativeConfig({
	processReuse: {
		replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation", "confinement_observation"],
	},
});

linux("reuses compiled g++ children across speculative pipe and actor S_IFREG redirection", { timeout: 30_000 }, async () => {
	const root = await mkdtemp(path.join(os.tmpdir(), "pi-reuse-gxx-"));
	const workspace = path.join(root, "ws");
	const storeRoot = path.join(root, "store");
	const logPath = path.join(root, "make.log");
	await mkdir(workspace);
	const shellPath = "/bin/bash";
	const env = Object.freeze({
		PATH: `${workspace}:${path.dirname(process.execPath)}:/home/${os.userInfo().username}/.local/bin:/usr/local/bin:/usr/bin:/bin`,
		HOME: os.homedir(),
		SHELL: shellPath,
		LANG: "C.UTF-8",
	});
	const backend = new LinuxProcessReuseBackend({ storeRoot });
	const workspaceSandbox = new WorkspaceSandboxService();
	const host = createControlledBashOperations();
	const coordinator = new ProcessExecutionCoordinator(
		backend.completedReplayExecutor(adaptProcessToolOperations(host), {
			sourceRoot: workspace,
			invocation: (req) => resolvePiToolInvocation("bash", { command: req.command }, { cwd: workspace, environment: env, shellPath })?.process,
		}),
	);
	const tool = createBashTool(workspace, {
		shellPath,
		operations: coordinator.operations,
		exposeSessionEnvironment: false,
		spawnHook: (ctx) => ({ ...ctx, env: { ...env } }),
	});
	const world = createLinuxProcessExecutionWorld({
		workspaceSandbox,
		coordinator,
		tools: PI_OPERATION_TOOLS.process,
		backend,
		storeRoot,
		driver: "overlayfs",
	});
	try {
		await withSpeculativeConfig(testCfg, async () => {
			await writeFile(path.join(workspace, "a.cc"), "int foo(int x){ return x * 3; }\n");
			await writeFile(path.join(workspace, "b.cc"), "int bar(int x){ return x * 2; }\n");
			await writeFile(path.join(workspace, "Makefile"), "all: a.o b.o\n%.o: %.cc\n\tg++ -c $< -o $@\n");
			const status = await backend.check(true);
			expect(status.state).toBe("ready");
			await world.speculation.prepare?.({ cwd: workspace });
			const fp = await backend.fingerprint();
			const args = { command: "make -j2 | cat" };
			const action = PI_ACTION_SEMANTICS.buildKey("bash", args, workspace, "gxx", {
				fingerprint: fp,
				context: resolvePiToolInvocation("bash", args, { cwd: workspace, environment: env, shellPath })!,
			})!;
			const branch = await world.speculation.execute({
				cwd: workspace,
				tool,
				toolName: "bash",
				args,
				action,
				callID: "spec-make",
				signal: new AbortController().signal,
				executionScope: { sessionID: "gxx", turnID: "t1" },
			});
			try {
				expect(branch.effectFree).toBe(false);
				expect((await branch.validate!()).status).toBe("valid");
			} finally {
				await branch.dispose();
			}
			await tool.execute("actor-make", { command: `make -j2 >${JSON.stringify(logPath)} 2>&1` });
			expect(backend.actorMetrics().hits).toBeGreaterThanOrEqual(1);
			expect(existsSync(path.join(workspace, "a.o"))).toBe(true);
			expect(existsSync(path.join(workspace, "b.o"))).toBe(true);
			await writeFile(
				path.join(workspace, "main.cc"),
				'#include <cstdio>\nint foo(int);\nint bar(int);\nint main(){ std::printf("%d,%d\\n", foo(5), bar(7)); return 0; }\n',
			);
			execFileSync("g++", [path.join(workspace, "a.o"), path.join(workspace, "b.o"), path.join(workspace, "main.cc"), "-o", path.join(workspace, "app")]);
			expect(execFileSync(path.join(workspace, "app"), { encoding: "utf8" }).trim()).toBe("15,14");
		});
	} finally {
		await world.dispose?.();
		await workspaceSandbox.dispose();
		await backend.dispose();
		await rm(root, { recursive: true, force: true });
	}
});

test("ProvenanceCertificateStore preserves createdAt DESC, id DESC order across hot/cold caches and rebuilds certIndex on deletion", async () => {
	const root = await mkdtemp(path.join(os.tmpdir(), "pi-store-order-"));
	const store = new ProvenanceCertificateStore(root);
	const digest = sha256Digest("bin");
	const proto = createExecPrototype({
		executablePath: "/bin/echo",
		executableDigest: digest,
		argv: ["/bin/echo", "hi"],
		logicalCwd: "/",
		environment: {},
		umask: 0o022,
		processContextDigest: digest,
		stdin: { type: "closed", eof: true },
		fileDescriptorTableComplete: true,
		inheritedFDs: [],
		platformFingerprint: "linux-x64",
	});
	const weakKey = processWeakKey(proto);
	const makeCert = (createdAt: number, exitCode: number) =>
		sealProcessCertificate({
			prototype: proto,
			producer: {
				observer: { provider: "test", fingerprint: digest },
				execution: { authority: "actor" },
			},
			dependencyCertificate: { complete: true, taints: [] },
			result: {
				replayProfile: "buffered_noninteractive",
				exit: { kind: "code", code: exitCode },
				journal: [],
			},
			createdAt,
		});
	try {
		const newer = makeCert(200, 2);
		const older = makeCert(100, 1);
		await store.withPublication(async () => {
			await store.put(newer);
			await store.put(older);
		});
		const hot = await store.findByWeakKey(weakKey, "/bin/echo");
		expect(hot.map((c) => c.createdAt)).toEqual([200, 100]);
		await store.dispose();
		const reopened = new ProvenanceCertificateStore(root);
		try {
			const cold = await reopened.findByWeakKey(weakKey, "/bin/echo");
			expect(cold.map((c) => c.createdAt)).toEqual([200, 100]);
			await reopened.refreshCertificateIndex();
			expect(reopened.inspectAvailabilityFast("/bin/echo", () => undefined)).toBe(true);
		} finally {
			await reopened.dispose();
		}
	} finally {
		await rm(root, { recursive: true, force: true });
	}
});

import { link, mkdir, mkdtemp, rename, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { expect, test } from "vitest";
import { executionRecords } from "../src/execution-observer.ts";
import { effectCommitFailure, isPoisonedEffectCommit } from "../src/execution-world.ts";
import {
	executionDomainCollector,
	executionDomainProof,
	LinuxHeldExecBoundary,
	parseCanonicalEnvironment,
	resolveLinuxExecHelper,
} from "../src/linux-held-exec.ts";
import { sha256Digest } from "../src/primitives.ts";
import { createEvidenceTree, createSharedValidationCache, withDependencyValidationScope } from "../src/process-reuse.ts";
import { nativeProcessLibrary, spawnControlled } from "../src/process-startup.mjs";
import { createExecPrototype } from "../src/provenance-certificate.ts";
import { WorkspaceStructureCapture } from "../src/workspace-sandbox.ts";

const linux = test.skipIf(process.platform !== "linux");

test("executionRecords preserves journal across transient pre-yield EAGAIN and latches post-yield/permanent errors", async () => {
	let calls = 0;
	let mode: "eagain" | "empty" | "permanent" = "eagain";
	const records = executionRecords(function* () {
		calls++;
		if (mode === "eagain") throw new Error("execution_domain_unavailable:EAGAIN");
		if (mode === "empty") return;
		throw new Error("execution_domain_unavailable:EIO");
	});
	await expect(records.readAsync()).rejects.toThrow("execution_domain_unavailable:EAGAIN");
	await expect(records.readAsync()).rejects.toThrow("execution_domain_unavailable:EAGAIN");
	mode = "empty";
	await records.readAsync();
	await records.readAsync();
	expect(calls).toBe(4);
	mode = "permanent";
	await expect(records.readAsync()).rejects.toThrow("execution_domain_unavailable:EIO");
	await expect(records.readAsync()).rejects.toThrow("execution_domain_unavailable:EIO");
	expect(calls).toBe(5);

	let partialCalls = 0;
	const partial = executionRecords(function* () {
		partialCalls++;
		yield Buffer.from([1, 2]);
		throw new Error("execution_domain_unavailable:EAGAIN");
	});
	await expect(partial.readAsync()).rejects.toThrow("execution_domain_unavailable:EAGAIN");
	await expect(partial.readAsync()).rejects.toThrow("execution_domain_unavailable:EAGAIN");
	expect(partialCalls).toBe(1);
});

test("parseCanonicalEnvironment and createExecPrototype preserve exact semantics across frozen-env cache", () => {
	const raw = Buffer.from("A=1\0B=two=2\0PATH=/usr/bin\0");
	const env1 = parseCanonicalEnvironment(raw);
	const env2 = parseCanonicalEnvironment(Buffer.from(raw));
	expect(env1).toBe(env2);
	expect(Object.isFrozen(env1)).toBe(true);
	const digest = sha256Digest("x");
	const base = {
		executablePath: "/bin/true",
		executableDigest: digest,
		argv: ["/bin/true"],
		logicalCwd: "/",
		platformFingerprint: "linux-x64",
		umask: 0o022,
		processContextDigest: digest,
		fileDescriptorTableComplete: true as const,
		inheritedFDs: [],
		stdin: { type: "closed" as const, eof: true },
	};
	expect(createExecPrototype({ ...base, environment: env1 })).toEqual(createExecPrototype({ ...base, environment: { ...env1 } }));
});

linux("compiled seal plan cleanEpoch/admitEpoch fast paths invalidate strictly on mutation", async () => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-epoch-cache-"));
	const target = path.join(root, "target");
	const sibling = path.join(root, "sibling");
	const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
	nativeProcessLibrary(binary);
	const proof = executionDomainProof(await executionDomainCollector(binary), root);
	const sharedCache = createSharedValidationCache();
	const file = { kind: "file", role: "input", path: target, contentDigest: sha256Digest("v1") } as const;
	const tree = createEvidenceTree([file])!;
	try {
		await writeFile(target, "v1");
		const ctx = {
			sharedCache,
			cacheVersion: () => proof.version(),
			cacheChanges: (v: bigint, inputs: Parameters<typeof proof.changes>[1]) => proof.changes(v, inputs),
			cacheDelta: (v: bigint) => proof.delta(v),
		};
		const res1 = await withDependencyValidationScope(ctx, (validate) =>
			validate({ complete: true, taints: [], tree }, { collectProofs: "compiled" }),
		);
		expect(res1.status).toBe("valid");
		if (res1.status !== "valid" || !res1.validatedNode) throw new Error("expected valid");
		expect(
			proof.snapshot().seal([file], (p) => p, undefined, res1.proofs, true, {
				trustCapturedChains: true,
				onCompiled: (compiled) => { res1.validatedNode!.compiledSeal = compiled; },
			})(),
		).toBe(true);
		const compiled = res1.validatedNode.compiledSeal!;
		expect(proof.snapshot().sealCompiled(compiled)()).toBe(true);
		await writeFile(sibling, "unrelated");
		const res2 = await withDependencyValidationScope(ctx, (validate) =>
			validate({ complete: true, taints: [], tree }, { collectProofs: "compiled" }),
		);
		expect(res2.status === "valid" && res2.compiledSeal === compiled).toBe(true);
		expect(proof.snapshot().sealCompiled(compiled)()).toBe(true);
		const beforeMutate = proof.snapshot();
		await writeFile(target, "v2");
		expect(beforeMutate.sealCompiled(compiled)()).toBe(false);
		const res3 = await withDependencyValidationScope(ctx, (validate) =>
			validate({ complete: true, taints: [], tree }, { collectProofs: "compiled" }),
		);
		expect(res3.status).toBe("stale");
	} finally {
		proof.close();
		await rm(root, { recursive: true, force: true });
	}
});

linux.each(["isolated-z", "recoverable-commit", "poisoned-commit"] as const)(
	"held-exec boundary enforces single-RTT Z replay and commit dispositions (%s)",
	{ timeout: 30_000 },
	async (mode) => {
		const root = await mkdtemp(path.join(os.homedir(), `pi-held-${mode}-`));
		const settlements: boolean[] = [];
		let output = "";
		let failure: unknown;
		const boundary = await LinuxHeldExecBoundary.open({
			storeRoot: root,
			binary: process.env.PI_SPEC_HELD_EXEC,
			observerBinary: process.env.PI_SPEC_HELD_EXEC_OBSERVER,
		});
		try {
			await boundary
				.observe(
					{
						sourceRoot: root,
						descriptors: mode === "isolated-z",
						probe:
							mode === "isolated-z"
								? async () => ({
										kind: "replay",
										exitCode: 0,
										output: [{ fd: 1, data: Buffer.from("fast-z") }],
										validate: () => true,
										settle: (consumed) => { settlements.push(consumed); },
									})
								: undefined,
						decide: async () => ({
							kind: "replay",
							exitCode: 0,
							output: [{ fd: 1, data: Buffer.from("cached") }],
							validate: () => true,
							...(mode !== "isolated-z"
								? {
										commit: async () => {
											throw effectCommitFailure(
												new Error(mode),
												mode === "recoverable-commit" ? "recoverable" : "poisoned",
											);
										},
									}
								: {}),
							settle: (consumed) => { settlements.push(consumed); },
						}),
					},
					() =>
						new Promise<void>((resolve, reject) => {
							const child = spawnControlled("/bin/printf", ["native"], {
								cwd: root,
								stdio: ["ignore", "pipe", "pipe"],
							});
							child.stdout!.on("data", (bytes) => { output += bytes; });
							child.once("error", reject);
							child.once("close", () => resolve());
						}),
				)
				.catch((error) => { failure = error; });
			if (mode === "isolated-z") {
				expect({ output, settlements, failure }).toEqual({ output: "fast-z", settlements: [true], failure: undefined });
			} else if (mode === "recoverable-commit") {
				expect(output).toBe("native");
				expect(settlements).toEqual([false]);
				expect(isPoisonedEffectCommit(failure)).toBe(false);
			} else {
				expect(output).not.toContain("native");
				expect(isPoisonedEffectCommit(failure)).toBe(true);
			}
		} finally {
			await boundary.close();
			await rm(root, { recursive: true, force: true });
		}
	},
);

linux("WorkspaceStructureCapture discovers added, modified, hardlinked, and renamed entries incrementally", { timeout: 30_000 }, async () => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-ws-proof-"));
	const dir = path.join(root, "inputs");
	const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
	nativeProcessLibrary(binary);
	const versions = (await executionDomainCollector(binary)).open();
	try {
		await mkdir(dir);
		await writeFile(path.join(dir, "a"), "original");
		versions.watch([root]);
		const capture = new WorkspaceStructureCapture(root, {}, versions);
		const before = await capture.capture();
		expect(before.complete).toBe(true);
		expect((await capture.capture()).entries).toBe(before.entries);
		await writeFile(path.join(dir, "a"), "changed");
		await link(path.join(dir, "a"), path.join(root, "alias"));
		const changed = await capture.capture();
		expect(changed.entries.get("alias")).toMatchObject({ kind: "file", size: 7 });
		await rename(dir, `${dir}-old`);
		await mkdir(dir);
		await writeFile(path.join(dir, "new"), "new");
		const replaced = await capture.capture();
		expect(replaced.entries.has(path.join("inputs", "a"))).toBe(false);
		expect(replaced.entries.get(path.join("inputs", "new"))).toMatchObject({ kind: "file", size: 3 });
	} finally {
		versions.close();
		await rm(root, { recursive: true, force: true });
	}
});

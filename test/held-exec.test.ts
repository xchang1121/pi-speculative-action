import { execFileSync } from "node:child_process";
import { chmod, link, mkdir, mkdtemp, readFile, rename, rm, stat, symlink, utimes, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { expect, test } from "vitest";
import { executionDomainCollector, executionDomainProof, LinuxHeldExecBoundary, resolveLinuxExecHelper } from "../src/linux-held-exec.ts";
import { effectCommitFailure, isPoisonedEffectCommit } from "../src/execution-world.ts";
import { nativeProcessLibrary, spawnControlled } from "../src/process-startup.mjs";
import { sha256Digest } from "../src/primitives.ts";
import { createEvidenceTree, createSharedValidationCache, withDependencyValidationScope } from "../src/process-reuse.ts";
import { WorkspaceStructureCapture } from "../src/workspace-sandbox.ts";

const linux = test.skipIf(process.platform !== "linux");

linux.each(["replay", "cancel", "extra-fd"])("settles the staged native handoff (%s)", { timeout: 30_000 }, async (mode) => {
	const cancel = mode === "cancel", root = await mkdtemp(path.join(os.homedir(), "pi-staged-cancel-"));
	const controller = new AbortController(), settlements: boolean[] = [];
	let offers = 0, validated = false, commits = 0, output = "", failure: unknown;
	const boundary = await LinuxHeldExecBoundary.open({
		storeRoot: root, binary: process.env.PI_SPEC_HELD_EXEC, observerBinary: process.env.PI_SPEC_HELD_EXEC_OBSERVER,
	});
	try {
		await boundary.observe({
			sourceRoot: root, signal: controller.signal,
			decide: async () => {
				offers++;
				return {
					kind: "replay", exitCode: 0, output: [{ fd: 1, data: Buffer.from("cached") }],
					validate: () => { validated = true; if (cancel) controller.abort(new Error("cancelled after staging")); return true; },
					commit: async () => { commits++; },
					settle: (consumed) => { settlements.push(consumed); },
				};
			},
		}, () => new Promise<void>((resolve, reject) => {
			const child = spawnControlled("/bin/printf", ["native"], {
				cwd: root, signal: controller.signal,
				stdio: mode === "extra-fd" ? ["ignore", "pipe", "pipe", "pipe"] : ["ignore", "pipe", "pipe"],
			});
			child.stdout!.on("data", (bytes) => { output += bytes; });
			child.once("error", reject);
			child.once("close", () => resolve());
		})).catch((error) => { failure = error; });
		if (mode === "extra-fd") {
			// Untouched extra inherited pipe descriptors (fd >= 3) are intercepted cleanly; actual reads/writes are tainted by execution-observer.
			expect({ offers, validated, commits, settlements, output, failure }).toEqual({
				offers: 1,
				validated: true,
				commits: 1,
				settlements: [true],
				output: "cached",
				failure: undefined,
			});
			return;
		}
		expect({ offers, validated, commits, settlements }).toEqual({ offers: 1, validated: true, commits: Number(!cancel), settlements: [!cancel] });
		if (cancel) expect(output).not.toContain("cached");
		else { expect(output).toBe("cached"); expect(failure).toBeUndefined(); }
		expect(isPoisonedEffectCommit(failure)).toBe(false);
	} finally {
		await boundary.close();
		await rm(root, { recursive: true, force: true });
	}
});

linux.each(["recoverable", "poisoned"] as const)("handles %s commit failure in staged held-exec handoff", { timeout: 30_000 }, async (disposition) => {
	const root = await mkdtemp(path.join(os.homedir(), `pi-staged-${disposition}-`));
	const settlements: boolean[] = [];
	let output = "", failure: unknown;
	const boundary = await LinuxHeldExecBoundary.open({
		storeRoot: root, binary: process.env.PI_SPEC_HELD_EXEC, observerBinary: process.env.PI_SPEC_HELD_EXEC_OBSERVER,
	});
	try {
		await boundary.observe({
			sourceRoot: root,
			decide: async () => ({
				kind: "replay", exitCode: 0, output: [{ fd: 1, data: Buffer.from("cached") }],
				validate: () => true,
				commit: async () => { throw effectCommitFailure(new Error(`simulated ${disposition}`), disposition); },
				settle: (consumed) => { settlements.push(consumed); },
			}),
		}, () => new Promise<void>((resolve, reject) => {
			const child = spawnControlled("/bin/printf", ["native"], { cwd: root, stdio: ["ignore", "pipe", "pipe"] });
			child.stdout!.on("data", (bytes) => { output += bytes; });
			child.once("error", reject);
			child.once("close", () => resolve());
		})).catch((error) => { failure = error; });
		expect(settlements).toEqual([disposition === "poisoned"]);
		if (disposition === "recoverable") {
			expect(failure).toBeUndefined();
			expect(output).toBe("native");
		} else {
			expect(isPoisonedEffectCommit(failure)).toBe(true);
			expect(output).toBe("");
		}
	} finally {
		await boundary.close();
		await rm(root, { recursive: true, force: true });
	}
});

linux("probes non-matching execs without descriptor barrier and acquires barrier on potential hits", { timeout: 30_000 }, async () => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-held-probe-"));
	const boundary = await LinuxHeldExecBoundary.open({
		storeRoot: root, binary: process.env.PI_SPEC_HELD_EXEC, observerBinary: process.env.PI_SPEC_HELD_EXEC_OBSERVER,
	});
	const barriers: string[] = [];
	let decides = 0;
	try {
		for (const allow of [false, true]) {
			let output = "";
			await boundary.observe({
				sourceRoot: root,
				descriptors: true,
				probe: () =>
					allow
						? undefined
						: {
								kind: "continue",
								observeTiming: (timing) => { barriers.push(timing.barrier); },
							},
				decide: async () => {
					decides++;
					return {
						kind: "replay",
						exitCode: 0,
						output: [{ fd: 1, data: Buffer.from("cached") }],
						validate: () => true,
						commit: async () => {},
						observeTiming: (timing) => { barriers.push(timing.barrier); },
					};
				},
			}, () => new Promise<void>((resolve, reject) => {
				const child = spawnControlled("/bin/printf", ["native"], { cwd: root, stdio: ["ignore", "pipe", "pipe"] });
				child.stdout!.on("data", (bytes) => { output += bytes; });
				child.once("error", reject);
				child.once("close", () => resolve());
			}));
			expect(output).toBe(allow ? "cached" : "native");
		}
		expect(decides).toBe(1);
		expect(barriers).toEqual(["none", "descriptors"]);
	} finally {
		await boundary.close();
		await rm(root, { recursive: true, force: true });
	}
});

linux("skips descriptor barrier for isolated effect-free probe hits while keeping barrier for effectful hits", { timeout: 30_000 }, async () => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-held-isolated-"));
	const boundary = await LinuxHeldExecBoundary.open({
		storeRoot: root, binary: process.env.PI_SPEC_HELD_EXEC, observerBinary: process.env.PI_SPEC_HELD_EXEC_OBSERVER,
	});
	const barriers: string[] = [];
	const verified: boolean[] = [];
	try {
		for (const effectful of [false, true]) {
			let output = "";
			let didVerify = false;
			await boundary.observe({
				sourceRoot: root,
				descriptors: true,
				probe: async () => ({
					kind: "replay",
					exitCode: 0,
					output: [{ fd: 1, data: Buffer.from(effectful ? "effectful" : "isolated") }],
					verifyAfterBarrier: () => { didVerify = true; return true; },
					validate: () => true,
					...(effectful ? { commit: async () => {} } : {}),
					observeTiming: (timing) => { barriers.push(timing.barrier); },
				}),
				decide: async () => ({ kind: "continue" }),
			}, () => new Promise<void>((resolve, reject) => {
				const child = spawnControlled("/bin/printf", ["native"], { cwd: root, stdio: ["ignore", "pipe", "pipe"] });
				child.stdout!.on("data", (bytes) => { output += bytes; });
				child.once("error", reject);
				child.once("close", () => resolve());
			}));
			expect(output).toBe(effectful ? "effectful" : "isolated");
			verified.push(didVerify);
		}
		expect(barriers).toEqual(["none", "descriptors"]);
		expect(verified).toEqual([false, true]);
	} finally {
		await boundary.close();
		await rm(root, { recursive: true, force: true });
	}
});

linux("reports a settled change once and rechecks later observers from the original boundary", async () => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-track-")), target = path.join(root, "input");
	const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
	nativeProcessLibrary(binary);
	const proof = executionDomainProof(await executionDomainCollector(binary), root);
	try {
		await writeFile(target, "old");
		await utimes(target, 0, 0);
		const before = await stat(target, { bigint: true });
		const key = `${before.dev}:${before.ino}`;
		const since = proof.version()!;
		const tracker = proof.createTracker(since);
		tracker.trackStat(target, true, true, "first");
		tracker.checkChanges();
		await readFile(target);
		const accessed = tracker.checkChanges();
		if ((await stat(target, { bigint: true })).atimeNs !== before.atimeNs) {
			expect(accessed.kind === "changed" && accessed.pureAtime.has(key)).toBe(true);
			expect(tracker.checkChanges().kind).toBe("clean");
			tracker.trackStat(target, true, true, "second");
			const repeated = tracker.checkChanges();
			expect(repeated.kind === "changed" && repeated.pureAtime.has(key)).toBe(true);
		}
		await writeFile(target, "new");
		const changed = tracker.checkChanges();
		expect(changed.kind === "changed" && changed.objects.has(key)).toBe(true);
		const current = proof.changes(since, [{ dev: before.dev, ino: before.ino, contents: true, atime: true }])!;
		expect(tracker.checkChanges().kind).toBe(current.unstable.has(key) ? "changed" : "clean");
	} finally {
		proof.close();
		await rm(root, { recursive: true, force: true });
	}
});

linux("rebinds missing names when only their unregistered ancestors change", async () => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-rebind-")), parent = path.join(root, "parent");
	const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
	nativeProcessLibrary(binary);
	const proof = executionDomainProof(await executionDomainCollector(binary), root);
	const sharedCache = createSharedValidationCache();
	const file = { kind: "file", role: "input", path: path.join(root, "known"), contentDigest: sha256Digest("known") } as const;
	const absent = { kind: "absence", path: path.join(parent, "dir/missing/leaf") } as const;
	const check = async () => {
		const snapshot = proof.snapshot();
		const result = await withDependencyValidationScope({
			sharedCache, cacheVersion: () => proof.version(), cacheChanges: (v, inputs) => proof.changes(v, inputs),
		}, validate => validate({ complete: true, taints: [], tree: createEvidenceTree([file, absent]) }, { collectProofs: true }));
		expect(result.status === "valid" && snapshot.seal([absent], p => p, undefined, result.proofs, true)()).toBe(true);
	};
	try {
		await writeFile(file.path, "known");
		await mkdir(path.join(parent, "dir"), { recursive: true });
		await check();
		const missing = path.dirname(absent.path);
		const negative = proof.snapshot().seal([absent], p => p);
		expect(negative()).toBe(true);
		await writeFile(path.join(parent, "dir", "sibling"), "unrelated");
		expect(negative()).toBe(true);
		await mkdir(missing);
		await rm(missing, { recursive: true });
		expect(negative()).toBe(false);
		await rename(parent, parent + "-old");
		await mkdir(path.join(parent, "dir"), { recursive: true });
		await check();
		await rename(parent, parent + "-new");
		await symlink(parent + "-old", parent);
		await check();
	} finally {
		proof.close();
		await rm(root, { recursive: true, force: true });
	}
});

linux("caches non-ephemeral absence in validatedNodes and compiledSeal and invalidates on creation or parent digest change", async () => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-abs-cache-")), dir = path.join(root, "dir");
	const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
	nativeProcessLibrary(binary);
	const proof = executionDomainProof(await executionDomainCollector(binary), root);
	const sharedCache = createSharedValidationCache();
	const file = { kind: "file", role: "input", path: path.join(root, "known"), contentDigest: sha256Digest("known") } as const;
	const absent = { kind: "absence", path: path.join(dir, "missing") } as const;
	const tree = createEvidenceTree([file, absent])!;
	try {
		await writeFile(file.path, "known");
		await mkdir(dir);
		// 1. First validation populates validatedNodes and compiles seal plan.
		const snap1 = proof.snapshot();
		const res1 = await withDependencyValidationScope({
			sharedCache, cacheVersion: () => proof.version(), cacheChanges: (v, inputs) => proof.changes(v, inputs),
		}, validate => validate({ complete: true, taints: [], tree }, { collectProofs: "compiled" }));
		expect(res1.status).toBe("valid");
		if (res1.status !== "valid") throw new Error("expected valid");
		expect(res1.validatedNode).toBeDefined();
		let compiledPlan: unknown;
		const seal1 = snap1.seal([file, absent], p => p, undefined, res1.proofs, true, {
			trustCapturedChains: true,
			onCompiled: (compiled) => {
				compiledPlan = compiled;
				res1.validatedNode!.compiledSeal = compiled;
			},
		});
		expect(seal1()).toBe(true);
		expect(compiledPlan).toBeDefined();
		// 2. Repeat validation hits O(1) compiledSeal without rebuilding proofs.
		const res2 = await withDependencyValidationScope({
			sharedCache, cacheVersion: () => proof.version(), cacheChanges: (v, inputs) => proof.changes(v, inputs),
		}, validate => validate({ complete: true, taints: [], tree }, { collectProofs: "compiled" }));
		expect(res2.status).toBe("valid");
		if (res2.status !== "valid") throw new Error("expected valid");
		expect(res2.compiledSeal).toBe(compiledPlan);
		expect(proof.snapshot().sealCompiled(res2.compiledSeal!)()).toBe(true);
		// 3. Creating the previously absent file evicts validatedNodes/compiledSeal and returns stale.
		await writeFile(absent.path, "appeared");
		const res3 = await withDependencyValidationScope({
			sharedCache, cacheVersion: () => proof.version(), cacheChanges: (v, inputs) => proof.changes(v, inputs),
		}, validate => validate({ complete: true, taints: [], tree }, { collectProofs: "compiled" }));
		expect(res3.status).toBe("stale");
		expect(sharedCache.validatedNodes.has(tree.id)).toBe(false);
		// 4. Absence with parentEntriesDigest must fail seal when an unrelated sibling is added to dir.
		await rm(absent.path);
		const parentDigestDep = {
			kind: "absence", path: absent.path, parentEntriesDigest: sha256Digest("[]"),
		} as const;
		const snap4 = proof.snapshot();
		const sealParent = snap4.seal([parentDigestDep], p => p);
		expect(sealParent()).toBe(true);
		await writeFile(path.join(dir, "sibling"), "x");
		expect(sealParent()).toBe(false);
	} finally {
		proof.close();
		await rm(root, { recursive: true, force: true });
	}
});
linux.each([1, 1366])("keeps continuous input proof across %s dependencies", { timeout: 30_000 }, async (count) => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-input-proof-")), directory = path.join(root, "inputs");
	const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
	nativeProcessLibrary(binary);
	const collector = await executionDomainCollector(binary);
	const dependencies = Array.from({ length: count }, (_, i) => ({
		kind: "file" as const, role: "input" as const, path: path.join(directory, String(i)), contentDigest: sha256Digest("original"),
	}));
	const proofs: ReturnType<typeof executionDomainProof>[] = [];
	const fresh = (inputs = dependencies) => {
		const proof = executionDomainProof(collector, root);
		proofs.push(proof);
		return proof.seal(inputs, (target) => target);
	};
	try {
		await mkdir(directory, { mode: 0o700 });
		for (const input of dependencies) await writeFile(input.path, "original");
		const beforeProbe = fresh();
		execFileSync("python3", ["-c", [
			"import errno, os, sys",
			"with open(sys.argv[1]) as f:",
			"    try: os.tcgetpgrp(f.fileno())",
			"    except OSError as e: assert e.errno == errno.ENOTTY",
			"    else: raise AssertionError('expected a regular file')",
		].join("\n"), dependencies[0]!.path]);
		expect(beforeProbe()).toBe(false);
		expect(fresh()()).toBe(true);
		await symlink("inputs", path.join(root, "linked"));
		const linked = fresh(dependencies.map((i) => ({ ...i, path: path.join(root, "linked", path.basename(i.path)) })));
		const unchanged = fresh();
		expect(unchanged()).toBe(true); expect(linked()).toBe(true);
		await writeFile(path.join(directory, "unrelated"), "sibling");
		expect(unchanged()).toBe(true);
		const last = dependencies.at(-1)!.path;
		await writeFile(last, "changed"); await writeFile(last, "original");
		expect(unchanged()).toBe(false); expect(linked()).toBe(false);
		const moved = fresh();
		expect(moved()).toBe(true);
		await rename(directory, directory + "-moved"); await rename(directory + "-moved", directory);
		expect(moved()).toBe(false);
		const permissions = fresh();
		expect(permissions()).toBe(true);
		await chmod(directory, 0o500); await chmod(directory, 0o700);
		expect(permissions()).toBe(false); expect(fresh()()).toBe(true);
	} finally {
		for (const proof of proofs) proof.close();
		await rm(root, { recursive: true, force: true });
	}
});

linux("discovers new and replaced workspace entries through retained directory versions", { timeout: 30_000 }, async () => {
	const root = await mkdtemp(path.join(os.homedir(), "pi-workspace-proof-")), directory = path.join(root, "inputs");
	const binary = await resolveLinuxExecHelper(process.env.PI_SPEC_HELD_EXEC);
	nativeProcessLibrary(binary);
	const versions = (await executionDomainCollector(binary)).open();
	try {
		await mkdir(directory);
		for (let i = 0; i < 1366; i++) await writeFile(path.join(directory, String(i)), "original");
		versions.watch([root]);
		const capture = new WorkspaceStructureCapture(root, {}, versions);
		const before = await capture.capture();
		expect(before.complete).toBe(true);
		expect((await capture.capture()).entries).toBe(before.entries);
		await writeFile(path.join(directory, "1365"), "changed");
		await link(path.join(directory, "1365"), path.join(root, "alias"));
		const changed = await capture.capture();
		expect(changed.complete).toBe(true);
		expect(changed.entries.get(path.join("inputs", "1365"))).not.toEqual(before.entries.get(path.join("inputs", "1365")));
		expect(changed.entries.get("alias")).toMatchObject({ kind: "file", size: 7 });
		await rename(directory, directory + "-old");
		await mkdir(directory);
		await writeFile(path.join(directory, "new"), "new");
		const replaced = await capture.capture();
		expect(replaced.complete).toBe(true);
		expect(replaced.entries.has(path.join("inputs", "1365"))).toBe(false);
		expect(replaced.entries.get(path.join("inputs", "new"))).toMatchObject({ kind: "file", size: 3 });
		expect(replaced.entries.has(path.join("inputs-old", "1365"))).toBe(true);
	} finally {
		versions.close();
		await rm(root, { recursive: true, force: true });
	}
});

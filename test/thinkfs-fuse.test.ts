import { execHostText, sha256Digest } from "../src/primitives.ts";
import { ThinkfsCapabilityRegistry, ThinkfsStoreManager } from "../src/thinkfs-fuse.ts";
import {
	directoryEntriesDigest,
	workspaceInputDigest,
	workspaceInputEntry,
	WorkspaceSandboxService,
} from "../src/workspace-sandbox.ts";
import { onExit } from "./async.ts";
import { readText } from "./filesystem.ts";
import { chmod, link, lstat, mkdir, mkdtemp, readFile, readlink, rename, rm, symlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";

describe("ThinkFS FUSE + identity-blocks fallback driver", () => {
	it("falls back automatically to native backend when thinkfs binary is missing", async () => {
		const sandbox = new WorkspaceSandboxService();
		await using _cleanup = onExit(async () => sandbox.dispose());
		const qualified = await sandbox.qualify({
			driver: "thinkfs",
			thinkfsBinary: "/nonexistent/thinkfs-missing-binary",
		});
		expect(qualified.driver === "overlayfs" || qualified.driver === "in_memory").toBe(true);
	});

	it("mounts FUSE worktree, preserves host identity-blocks, tracks diffChanges, and isolates writes", async ({
		skip,
	}) => {
		const registry = new ThinkfsCapabilityRegistry();
		const manager = new ThinkfsStoreManager(registry);
		await using _cleanup = onExit(async () => {
			await manager.dispose();
			registry.dispose();
		});
		const cap = await registry.capability();
		if (!cap.available) {
			console.warn("THINKFS_CAP_UNAVAILABLE:", cap.detail);
			return skip(cap.detail);
		}

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-unit-"));
		const sourceRoot = path.join(root, "source");
		const privateRoot = path.join(root, "private");
		await Promise.all([mkdir(sourceRoot), mkdir(privateRoot)]);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));

		await chmod(sourceRoot, 0o755);
		await writeFile(path.join(sourceRoot, "lower.txt"), "hello-lower\n", "utf8");
		const srcStat = await lstat(path.join(sourceRoot, "lower.txt"), { bigint: true });

		const mounted = await manager.mountBranch({
			sourceRoot,
			privateRoot,
			needsInit: true,
		});
		await using _mount = onExit(async () => mounted.close());

		const tfsStat = await lstat(path.join(mounted.root, "lower.txt"), { bigint: true });
		expect(tfsStat.size).toBe(srcStat.size);
		expect(tfsStat.mtimeNs).toBe(srcStat.mtimeNs);
		expect(await mounted.diffChanges()).toEqual([]);

		await writeFile(path.join(mounted.root, "created.txt"), "isolated\n", "utf8");
		await writeFile(path.join(mounted.root, "lower.txt"), "modified\n", "utf8");
		expect(await readText(sourceRoot, "lower.txt")).toBe("hello-lower\n");
		expect(await readText(mounted.root, "created.txt")).toBe("isolated\n");

		const diffs = await mounted.diffChanges();
		expect(diffs.some((d) => d.path === "created.txt" && d.kind === "added")).toBe(true);
		expect(diffs.some((d) => d.path === "lower.txt")).toBe(true);

		await mounted.close();
		const mounts = await readFile("/proc/self/mountinfo", "utf8");
		expect(mounts.includes(mounted.root)).toBe(false);
		expect(await readText(sourceRoot, "lower.txt")).toBe("hello-lower\n");

		// Strict CLI diff contract: preserves root "" metadata changes and fails closed on non-UTF-8 paths.
		const privateRoot2 = path.join(root, "private2");
		await mkdir(privateRoot2);
		const mounted2 = await manager.mountBranch({
			sourceRoot,
			privateRoot: privateRoot2,
			needsInit: false,
		});
		await using _mount2 = onExit(async () => mounted2.close());
		await chmod(mounted2.root, 0o700);
		const rootDiffs = await mounted2.diffChanges();
		expect(rootDiffs.some((d) => d.path === "" && d.kind === "modified")).toBe(true);
		await writeFile(Buffer.concat([Buffer.from(mounted2.root), Buffer.from("/bad"), Buffer.from([0xff]), Buffer.from("name")]), "x");
		await expect(mounted2.diffChanges()).rejects.toThrow(/unrepresentable path/);
	});

	it("integrates with WorkspaceSandboxService git status capture without host mutation", async ({ skip }) => {
		const sandbox = new WorkspaceSandboxService();
		await using _cleanup = onExit(async () => sandbox.dispose());
		const qualified = await sandbox.qualify({ driver: "thinkfs" });
		if (qualified.driver !== "thinkfs") return skip("ThinkFS FUSE driver unavailable in this environment");

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-ws-"));
		const repo = path.join(root, "repo");
		await mkdir(repo);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));
		await execHostText("git", ["init", "-q"], { cwd: repo });
		await execHostText("git", ["config", "user.email", "test@example.com"], { cwd: repo });
		await execHostText("git", ["config", "user.name", "Test"], { cwd: repo });
		await writeFile(path.join(repo, "main.txt"), "v1\n", "utf8");
		await execHostText("git", ["add", "main.txt"], { cwd: repo });
		await execHostText("git", ["commit", "-q", "-m", "init"], { cwd: repo });

		await sandbox.prepare(repo, { driver: "thinkfs", liveLower: true });
		const snap = await sandbox.capture({
			cwd: repo,
			driver: "thinkfs",
			liveLower: true,
			execute: async (ws) => {
				expect(ws.sourceRoot).toBe(repo);
				const out = await execHostText("git", ["status", "--short"], { cwd: ws.sandboxRoot });
				expect(out.trim()).toBe("");
				await writeFile(path.join(ws.sandboxRoot, "extra.txt"), "new\n", "utf8");
				return { result: { content: [], details: {} }, isError: false };
			},
		});
		expect(snap.changes.some((c) => c.resource === "extra.txt")).toBe(true);
		await snap.dispose?.();
	});

	it("refreshes hardlink sibling aliases and commits symlink transactions cleanly on ThinkFS", async ({ skip }) => {
		const sandbox = new WorkspaceSandboxService();
		await using _cleanup = onExit(async () => sandbox.dispose());
		const qualified = await sandbox.qualify({ driver: "thinkfs" });
		if (qualified.driver !== "thinkfs") return skip("ThinkFS FUSE driver unavailable in this environment");

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-links-"));
		const repo = path.join(root, "repo");
		await mkdir(repo);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));
		await writeFile(path.join(repo, "base.o"), "object-bytes\n", "utf8");

		await sandbox.prepare(repo, { driver: "thinkfs", liveLower: true });
		const snap = await sandbox.capture({
			cwd: repo,
			driver: "thinkfs",
			liveLower: true,
			execute: async (ws) => {
				await link(path.join(ws.sandboxRoot, "base.o"), path.join(ws.sandboxRoot, "hard.o"));
				await symlink("base.o", path.join(ws.sandboxRoot, "link.o"));
				return { result: { content: [], details: {} }, isError: false };
			},
		});
		expect(snap.changes.some((c) => c.resource === "hard.o")).toBe(true);
		expect(snap.changes.some((c) => c.resource === "link.o" && c.kind === "symlink")).toBe(true);
		await sandbox.commitDelta({ changes: snap.changes, output: snap.output });
		await snap.dispose?.();

		const [stBase, stHard] = await Promise.all([lstat(path.join(repo, "base.o")), lstat(path.join(repo, "hard.o"))]);
		expect(stBase.ino).toBe(stHard.ino);
		expect(stBase.nlink).toBe(2);
		expect(await readlink(path.join(repo, "link.o"))).toBe("base.o");
	});

	it("isolates concurrent ThinkFS baseline generations and proves frozen files, dir listings, and symlink boundaries", async ({
		skip,
	}) => {
		const registry = new ThinkfsCapabilityRegistry();
		const manager = new ThinkfsStoreManager(registry);
		await using _cleanup = onExit(async () => {
			await manager.dispose();
			registry.dispose();
		});
		const cap = await registry.capability();
		if (!cap.available) return skip(cap.detail);

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-gen-"));
		const sourceRoot = path.join(root, "source");
		const p1 = path.join(root, "p1");
		const p2 = path.join(root, "p2");
		await Promise.all([mkdir(path.join(sourceRoot, "dir"), { recursive: true }), mkdir(p1), mkdir(p2)]);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));

		await writeFile(path.join(sourceRoot, "dir", "x.txt"), "AAAA", "utf8");
		await symlink("/nonexistent-thinkfs-outside", path.join(sourceRoot, "dir", "escape"));

		const gen1 = await manager.syncBaseline(sourceRoot);
		await using _g1 = onExit(async () => gen1.release());

		// Host mutates in-place (same length) and renames directory entry before gen2 is synced.
		await writeFile(path.join(sourceRoot, "dir", "x.txt"), "BBBB", "utf8");
		await rename(path.join(sourceRoot, "dir", "x.txt"), path.join(sourceRoot, "dir", "y.txt"));
		const gen2 = await manager.syncBaseline(sourceRoot);
		await using _g2 = onExit(async () => gen2.release());

		// Mounting from gen1 still forks gen1@0 cleanly without clobbering gen2.
		const m1 = await manager.mountBranch({ sourceRoot, privateRoot: p1, needsInit: false, baselineGeneration: gen1 });
		await using _m1 = onExit(() => m1.close());
		const m2 = await manager.mountBranch({ sourceRoot, privateRoot: p2, needsInit: false, baselineGeneration: gen2 });
		await using _m2 = onExit(() => m2.close());

		expect(await readText(m1.root, "dir/x.txt")).toBe("AAAA");
		expect(await readText(m2.root, "dir/y.txt")).toBe("BBBB");

		// Frozen root handle sees gen1@0 even after m1 mutates dir/x.txt and host renamed it.
		await writeFile(path.join(m1.root, "dir", "x.txt"), "CCCC", "utf8");
		const frozenContent = await gen1.withFrozenRoot(async (frozen) => {
			expect(frozen.fd).toBeGreaterThanOrEqual(0);
			return readFile(path.join(frozen.root, "dir", "x.txt"), "utf8");
		});
		expect(frozenContent).toBe("AAAA");

		// Workspace transaction input proofs serve frozen F bytes/dir listing and refuse symlink traversal.
		const sandbox = new WorkspaceSandboxService();
		await using _sb = onExit(() => sandbox.dispose());
		await writeFile(path.join(sourceRoot, "dir", "y.txt"), "1111", "utf8");
		const snap = await sandbox.capture({
			cwd: sourceRoot,
			driver: "thinkfs",
			execute: async (ws) => {
				// Mutate host AFTER branch creation: workspace proof must remain pinned to its own generation.
				await writeFile(path.join(sourceRoot, "dir", "y.txt"), "2222", "utf8");
				await rename(path.join(sourceRoot, "dir", "y.txt"), path.join(sourceRoot, "dir", "z.txt"));
				const tx = await ws.transactions.begin();
				try {
					const delta = await tx.finish();
					expect(delta.complete).toBe(true);
					if (!delta.complete) throw new Error(delta.reason);
					const dirEntry = await workspaceInputEntry(delta.before, "dir", { listed: true });
					expect(dirEntry?.kind).toBe("directory");
					if (dirEntry?.kind === "directory") {
						const typeEntry = (name: string, kind: "file" | "symlink") => ({
							name,
							isDirectory: () => false,
							isFile: () => kind === "file",
							isSymbolicLink: () => kind === "symlink",
							isBlockDevice: () => false,
							isCharacterDevice: () => false,
							isFIFO: () => false,
							isSocket: () => false,
						});
						const expectedDirDigest = directoryEntriesDigest([
							typeEntry("escape", "symlink"),
							typeEntry("y.txt", "file"),
						]);
						expect(dirEntry.entriesDigest).toBe(expectedDirDigest);
					}
					expect(await workspaceInputDigest(delta.before, "dir/y.txt")).toBe(sha256Digest("1111"));
					expect(await workspaceInputEntry(delta.before, "dir/z.txt", { listed: false })).toBeUndefined();
					await expect(workspaceInputEntry(delta.before, "dir/escape/leaf", { listed: false })).rejects.toThrow(
						/symlink/,
					);
				} finally {
					await ws.transactions.dispose();
				}
				return { result: { content: [], details: {} }, isError: false };
			},
		});
		await snap.dispose?.();
	});

	it("catches host same-inode renames between ThinkFS import and snapshot and drains frozen readers on dispose", async ({
		skip,
	}) => {
		const registry = new ThinkfsCapabilityRegistry();
		const manager = new ThinkfsStoreManager(registry);
		await using _cleanup = onExit(async () => {
			await manager.dispose();
			registry.dispose();
		});
		const cap = await registry.capability();
		if (!cap.available) return skip(cap.detail);

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-rename-"));
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));

		// 1. Anchored frozen view rejects root escapes and manager.dispose() drains in-flight readers before closing fd.
		const drainSrc = path.join(root, "drain-src");
		await mkdir(path.join(drainSrc, "dir"), { recursive: true });
		await writeFile(path.join(drainSrc, "dir", "x.txt"), "AAAA", "utf8");
		const drainGen = await manager.syncBaseline(drainSrc);
		let disposeResolved = false;
		let disposePromise!: Promise<void>;
		await drainGen.withFrozenRoot(async (frozen) => {
			expect(frozen.view.isNativeFastStat).toBe(true);
			const st = await frozen.view.stat(path.join(frozen.root, "dir", "x.txt"), false);
			expect(st.dev).toBe(frozen.dev);
			await expect(frozen.view.stat("/etc/passwd", false)).rejects.toThrow(/escapes root/);

			disposePromise = manager.dispose().then(() => {
				disposeResolved = true;
			});
			await new Promise((resolve) => setTimeout(resolve, 40));
			expect(disposeResolved).toBe(false);
			await expect(drainGen.withFrozenRoot(async () => "nope")).rejects.toThrow(/disposed|released/);
			// In-flight reader still owns the open anchored fd until callback exits.
			const stWhileDraining = await frozen.view.stat(path.join(frozen.root, "dir", "x.txt"), false);
			expect(stWhileDraining.dev).toBe(frozen.dev);
		});
		await disposePromise;
		expect(disposeResolved).toBe(true);

		// 2. Host renames dir/x.txt -> dir/y.txt (same inode) right after ThinkFS imports F and before host scan G.
		const cases = [
			{ name: "fast-live", liveLower: true, keepFirst: true, expectFastPath: true },
			{ name: "slow-live", liveLower: true, keepFirst: false, expectFastPath: false },
			{ name: "non-live", liveLower: false, keepFirst: true, expectFastPath: false },
		] as const;
		for (const tc of cases) {
			const repo = path.join(root, tc.name);
			await mkdir(path.join(repo, "dir"), { recursive: true });
			if (tc.keepFirst) await writeFile(path.join(repo, "a-keep.txt"), "keep", "utf8");
			await writeFile(path.join(repo, "dir", "x.txt"), "AAAA", "utf8");

			const sandbox = new WorkspaceSandboxService();
			await using _sb = onExit(() => sandbox.dispose());
			const originalSync = ThinkfsStoreManager.prototype.syncBaseline;
			let injected = false;
			ThinkfsStoreManager.prototype.syncBaseline = async function (...args) {
				const gen = await originalSync.apply(this, args);
				if (!injected && path.resolve(args[0]) === path.resolve(repo)) {
					injected = true;
					await rename(path.join(repo, "dir", "x.txt"), path.join(repo, "dir", "y.txt"));
				}
				return gen;
			};
			try {
				let executed = false;
				const capturePromise = sandbox.capture({
					cwd: repo,
					driver: "thinkfs",
					liveLower: tc.liveLower,
					execute: async (ws) => {
						const tx = await ws.transactions.begin();
						try {
							await writeFile(path.join(ws.sandboxRoot, "dir", "x.txt"), "BBBB", "utf8");
							const after = await ws.structure.capture();
							expect(after.entries.get(path.join("dir", "x.txt"))?.kind).toBe("file");
							expect(after.entries.get(path.join("dir", "y.txt"))).toBeUndefined();
							const delta = await tx.finish();
							expect(delta.complete).toBe(true);
							if (delta.complete && !delta.observationOnly) {
								if (tc.expectFastPath) {
									// Fast path synthesized before from G (dir/y.txt) while F had dir/x.txt.
									expect(delta.before.entries.get(path.join("dir", "y.txt"))?.kind).toBe("file");
									expect(delta.before.entries.get(path.join("dir", "x.txt"))).toBeUndefined();
								} else {
									// Slow/non-live paths captured real F structure (dir/x.txt).
									expect(delta.before.entries.get(path.join("dir", "x.txt"))?.kind).toBe("file");
									expect(delta.before.entries.get(path.join("dir", "y.txt"))).toBeUndefined();
								}
								expect(delta.changes.some((d) => d.relativePath === path.join("dir", "x.txt"))).toBe(true);
							}
							executed = true;
						} finally {
							await ws.transactions.dispose();
						}
						return { result: { content: [], details: {} }, isError: false };
					},
				});
				if (tc.expectFastPath) {
					await expect(capturePromise).rejects.toThrow(/workspace effects are incomplete: delta_before_type:/);
				} else {
					const snap = await capturePromise;
					expect(snap.changes.some((c) => c.resource === "dir/x.txt")).toBe(true);
					await snap.dispose?.();
				}
				expect(executed).toBe(true);
			} finally {
				ThinkfsStoreManager.prototype.syncBaseline = originalSync;
			}
			expect(injected).toBe(true);
		}
	});
});

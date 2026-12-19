import { execHostText } from "../src/primitives.ts";
import { ThinkfsCapabilityRegistry, ThinkfsStoreManager } from "../src/thinkfs-fuse.ts";
import { WorkspaceSandboxService } from "../src/workspace-sandbox.ts";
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

	it("parses ThinkFS shared/journal directly and falls back cleanly on directory rename", async ({ skip }) => {
		const registry = new ThinkfsCapabilityRegistry();
		const manager = new ThinkfsStoreManager(registry);
		await using _cleanup = onExit(async () => {
			await manager.dispose();
			registry.dispose();
		});
		const cap = await registry.capability();
		if (!cap.available) return skip(cap.detail);

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-journal-"));
		const sourceRoot = path.join(root, "source");
		const privateRoot = path.join(root, "private");
		await Promise.all([mkdir(path.join(sourceRoot, "sub"), { recursive: true }), mkdir(privateRoot)]);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));
		await writeFile(path.join(sourceRoot, "a.txt"), "v1\n", "utf8");
		await writeFile(path.join(sourceRoot, "sub", "b.txt"), "v1\n", "utf8");

		const byHostIno = new Map<bigint, { readonly paths: string[]; readonly isDir: boolean }>();
		for (const rel of ["", "sub", "a.txt", "sub/b.txt"]) {
			const st = await lstat(rel ? path.join(sourceRoot, rel) : sourceRoot, { bigint: true });
			byHostIno.set(st.ino, { paths: [rel], isDir: st.isDirectory() });
		}
		const mounted = await manager.mountBranch({ sourceRoot, privateRoot, needsInit: true });
		await using _mount = onExit(async () => mounted.close());

		await writeFile(path.join(mounted.root, "a.txt"), "v2\n", "utf8");
		await writeFile(path.join(mounted.root, "new.txt"), "created\n", "utf8");
		await symlink("new.txt", path.join(mounted.root, "sym.txt"));
		const fast = await mounted.diffChanges({ byHostIno });
		const fastPaths = new Set(fast.map((item) => item.path));
		expect(fastPaths.has("a.txt")).toBe(true);
		expect(fastPaths.has("new.txt")).toBe(true);
		expect(fastPaths.has("sym.txt")).toBe(true);

		// Renaming a baseline directory forces CLI diff fallback so descendant paths are enumerated completely.
		const { rename } = await import("node:fs/promises");
		await rename(path.join(mounted.root, "sub"), path.join(mounted.root, "sub2"));
		const afterRename = await mounted.diffChanges({ byHostIno });
		const renamePaths = new Set(afterRename.map((item) => item.path));
		expect(renamePaths.has("sub/b.txt")).toBe(true);
		expect(renamePaths.has("sub2/b.txt")).toBe(true);
	});

	it("syncs ThinkFS baseline incrementally via checkpoint and reflects edits in new branches", async ({ skip }) => {
		const sandbox = new WorkspaceSandboxService();
		await using _cleanup = onExit(async () => sandbox.dispose());
		const qualified = await sandbox.qualify({ driver: "thinkfs" });
		if (qualified.driver !== "thinkfs") return skip("ThinkFS FUSE driver unavailable in this environment");

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-inc-"));
		const repo = path.join(root, "repo");
		await mkdir(repo);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));
		await writeFile(path.join(repo, "keep.txt"), "keep\n", "utf8");
		await writeFile(path.join(repo, "edit.txt"), "v1\n", "utf8");
		await writeFile(path.join(repo, "drop.txt"), "gone\n", "utf8");

		await sandbox.prepare(repo, { driver: "thinkfs", liveLower: true });
		const snap1 = await sandbox.capture({
			cwd: repo,
			driver: "thinkfs",
			liveLower: true,
			execute: async (ws) => {
				expect(await readText(ws.sandboxRoot, "edit.txt")).toBe("v1\n");
				return { result: { content: [], details: {} }, isError: false };
			},
		});
		await snap1.dispose?.();

		// Mutate host workspace (edit, add, delete) and verify incremental ThinkFS checkpoint catches all three.
		await writeFile(path.join(repo, "edit.txt"), "v2-updated\n", "utf8");
		await writeFile(path.join(repo, "added.txt"), "brand-new\n", "utf8");
		await rm(path.join(repo, "drop.txt"));

		const snap2 = await sandbox.capture({
			cwd: repo,
			driver: "thinkfs",
			liveLower: true,
			execute: async (ws) => {
				expect(await readText(ws.sandboxRoot, "keep.txt")).toBe("keep\n");
				expect(await readText(ws.sandboxRoot, "edit.txt")).toBe("v2-updated\n");
				expect(await readText(ws.sandboxRoot, "added.txt")).toBe("brand-new\n");
				await expect(lstat(path.join(ws.sandboxRoot, "drop.txt"))).rejects.toThrow();
				await writeFile(path.join(ws.sandboxRoot, "edit.txt"), "v3-spec\n", "utf8");
				return { result: { content: [], details: {} }, isError: false };
			},
		});
		expect(snap2.changes.some((c) => c.resource === "edit.txt")).toBe(true);
		await sandbox.commitDelta({ changes: snap2.changes, output: snap2.output });
		await snap2.dispose?.();
		expect(await readText(repo, "edit.txt")).toBe("v3-spec\n");
	});

	it("tails ThinkFS branch deltas incrementally across creates, in-place writes, chmod, and unlinks", async ({ skip }) => {
		const registry = new ThinkfsCapabilityRegistry();
		const manager = new ThinkfsStoreManager(registry);
		await using _cleanup = onExit(async () => {
			await manager.dispose();
			registry.dispose();
		});
		const cap = await registry.capability();
		if (!cap.available) return skip(cap.detail);

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-delta-"));
		const sourceRoot = path.join(root, "source");
		const privateRoot = path.join(root, "private");
		await Promise.all([mkdir(sourceRoot), mkdir(privateRoot)]);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));
		await writeFile(path.join(sourceRoot, "base.txt"), "base\n", "utf8");

		const byHostIno = new Map<bigint, { readonly paths: string[]; readonly isDir: boolean }>();
		for (const rel of ["", "base.txt"]) {
			const st = await lstat(rel ? path.join(sourceRoot, rel) : sourceRoot, { bigint: true });
			byHostIno.set(st.ino, { paths: [rel], isDir: st.isDirectory() });
		}
		const mounted = await manager.mountBranch({ sourceRoot, privateRoot, needsInit: true });
		await using _mount = onExit(async () => mounted.close());
		const tracker = mounted.createDeltaTracker();

		// 1. Untouched branch reports unchanged.
		expect(await tracker.poll({ byHostIno })).toEqual({ kind: "unchanged" });

		// 2. Creating a new file yields only the created delta (no deletions).
		await writeFile(path.join(mounted.root, "created.txt"), "v1\n", "utf8");
		const d1 = await tracker.poll({ byHostIno });
		expect(d1.kind).toBe("delta");
		if (d1.kind === "delta") {
			expect(d1.hasDeletions).toBe(false);
			expect(d1.paths).toContain("created.txt");
		}
		expect(await tracker.poll({ byHostIno })).toEqual({ kind: "unchanged" });

		// 3. In-place overwrite & chmod on already-materialized file surface via backing inode tracking.
		await writeFile(path.join(mounted.root, "created.txt"), "v2-longer-content\n", "utf8");
		const d2 = await tracker.poll({ byHostIno });
		expect(d2.kind).toBe("delta");
		if (d2.kind === "delta") {
			expect(d2.paths).toContain("created.txt");
		}
		const { chmod } = await import("node:fs/promises");
		await chmod(path.join(mounted.root, "created.txt"), 0o755);
		const d3 = await tracker.poll({ byHostIno });
		expect(d3.kind).toBe("delta");
		if (d3.kind === "delta") {
			expect(d3.paths).toContain("created.txt");
		}

		// 4. Unlink reports hasDeletions=true and removes the deleted file.
		await rm(path.join(mounted.root, "created.txt"));
		const d4 = await tracker.poll({ byHostIno });
		expect(d4.kind).toBe("delta");
		if (d4.kind === "delta") {
			expect(d4.hasDeletions).toBe(true);
			expect(d4.paths).toContain("created.txt");
		}
		expect(await tracker.poll({ byHostIno })).toEqual({ kind: "unchanged" });
	});

	it("returns false from syncBaselineIncremental when delta reaches baseline size", async ({ skip }) => {
		const registry = new ThinkfsCapabilityRegistry();
		const manager = new ThinkfsStoreManager(registry);
		await using _cleanup = onExit(async () => {
			await manager.dispose();
			registry.dispose();
		});
		const cap = await registry.capability();
		if (!cap.available) return skip(cap.detail);

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-inc-"));
		const sourceRoot = path.join(root, "source");
		await mkdir(sourceRoot);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));
		await writeFile(path.join(sourceRoot, "a.txt"), "a\n", "utf8");
		await manager.syncBaseline(sourceRoot);
		const fellBack = await manager.syncBaselineIncremental(sourceRoot, {}, {
			changed: new Set(["a.txt", "b.txt"]),
			removed: new Set(),
			baselineEntryCount: 2,
		});
		expect(fellBack).toBe(false);
	});

	it("tracks descendants and hardlink siblings across new-directory renames in ThinkFS", async ({ skip }) => {
		const registry = new ThinkfsCapabilityRegistry();
		const manager = new ThinkfsStoreManager(registry);
		await using _cleanup = onExit(async () => {
			await manager.dispose();
			registry.dispose();
		});
		const cap = await registry.capability();
		if (!cap.available) return skip(cap.detail);

		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-mvdir-"));
		const sourceRoot = path.join(root, "source");
		const privateRoot = path.join(root, "private");
		await Promise.all([mkdir(sourceRoot), mkdir(privateRoot)]);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));
		await writeFile(path.join(sourceRoot, "base.txt"), "base\n", "utf8");

		const byHostIno = new Map<bigint, { readonly paths: string[]; readonly isDir: boolean }>();
		for (const rel of ["", "base.txt"]) {
			const st = await lstat(rel ? path.join(sourceRoot, rel) : sourceRoot, { bigint: true });
			byHostIno.set(st.ino, { paths: [rel], isDir: st.isDirectory() });
		}
		const mounted = await manager.mountBranch({ sourceRoot, privateRoot, needsInit: true });
		await using _mount = onExit(async () => mounted.close());
		const tracker = mounted.createDeltaTracker();
		expect(await tracker.poll({ byHostIno })).toEqual({ kind: "unchanged" });

		await mkdir(path.join(mounted.root, "staging"));
		await writeFile(path.join(mounted.root, "artifact.rmeta"), "meta\n", "utf8");
		await link(path.join(mounted.root, "artifact.rmeta"), path.join(mounted.root, "staging", "linked.rmeta"));
		await rename(path.join(mounted.root, "staging"), path.join(mounted.root, "final"));

		const delta = await tracker.poll({ byHostIno });
		expect(delta.kind).toBe("delta");
		if (delta.kind === "delta") {
			expect(delta.paths).toContain("artifact.rmeta");
			expect(delta.paths).toContain("final/linked.rmeta");
		}
	});
});

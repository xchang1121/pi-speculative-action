import { execHostText } from "../src/primitives.ts";
import { ThinkfsCapabilityRegistry, ThinkfsStoreManager } from "../src/thinkfs-fuse.ts";
import { WorkspaceSandboxService } from "../src/workspace-sandbox.ts";
import { onExit } from "./async.ts";
import { readText } from "./filesystem.ts";
import { chmod, link, lstat, mkdir, mkdtemp, readFile, readlink, rm, symlink, writeFile } from "node:fs/promises";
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
});

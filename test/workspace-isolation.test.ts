import { chmod, lstat, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { SpeculativeConfiguration } from "../src/config-schema.ts";
import { cachedCapture, fileIdentity, rememberCapture } from "../src/filesystem-evidence.ts";
import { execHostText, sha256Digest } from "../src/primitives.ts";
import { ThinkfsCapabilityRegistry, ThinkfsStoreManager } from "../src/thinkfs-fuse.ts";
import { WorkspaceSandboxService } from "../src/workspace-sandbox.ts";

describe("Workspace isolation (ThinkFS + OverlayFS)", () => {
	it("falls back automatically when thinkfs binary is unavailable", async () => {
		const sandbox = new WorkspaceSandboxService();
		try {
			const qualified = await sandbox.qualify({ driver: "thinkfs", thinkfsBinary: "/nonexistent/thinkfs-missing" });
			expect(qualified.driver === "overlayfs" || qualified.driver === "in_memory").toBe(true);
		} finally {
			await sandbox.dispose();
		}
	});

	it("mounts ThinkFS worktree, isolates writes, tracks diffChanges, and unmounts cleanly", async ({ skip }) => {
		const registry = new ThinkfsCapabilityRegistry();
		const manager = new ThinkfsStoreManager(registry);
		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-iso-"));
		const sourceRoot = path.join(root, "source");
		const privateRoot = path.join(root, "private");
		try {
			const cap = await registry.capability();
			if (!cap.available) return skip(cap.detail);
			await Promise.all([mkdir(sourceRoot), mkdir(privateRoot)]);
			await chmod(sourceRoot, 0o755);
			await writeFile(path.join(sourceRoot, "lower.txt"), "hello-lower\n", "utf8");
			const srcStat = await lstat(path.join(sourceRoot, "lower.txt"), { bigint: true });
			const mounted = await manager.mountBranch({ sourceRoot, privateRoot });
			try {
				const tfsStat = await lstat(path.join(mounted.root, "lower.txt"), { bigint: true });
				expect(tfsStat.size).toBe(srcStat.size);
				expect(tfsStat.mtimeNs).toBe(srcStat.mtimeNs);
				expect(await mounted.diffChanges()).toEqual([]);
				await writeFile(path.join(mounted.root, "created.txt"), "isolated\n", "utf8");
				await writeFile(path.join(mounted.root, "lower.txt"), "modified\n", "utf8");
				expect(await readFile(path.join(sourceRoot, "lower.txt"), "utf8")).toBe("hello-lower\n");
				const diffs = await mounted.diffChanges();
				expect(diffs.some((d) => d.path === "created.txt" && d.kind === "added")).toBe(true);
				expect(diffs.some((d) => d.path === "lower.txt")).toBe(true);
			} finally {
				await mounted.close();
			}
			const mounts = await readFile("/proc/self/mountinfo", "utf8");
			expect(mounts.includes(mounted.root)).toBe(false);
		} finally {
			await manager.dispose();
			registry.dispose();
			await rm(root, { recursive: true, force: true });
		}
	});

	it("captures ThinkFS workspace mutations and rejects unsettled timestamp digest reuse", async ({ skip }) => {
		const sandbox = new WorkspaceSandboxService();
		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-cap-"));
		const repo = path.join(root, "repo");
		try {
			if ((await sandbox.qualify({ driver: "thinkfs" })).driver !== "thinkfs") return skip("ThinkFS unavailable");
			await mkdir(repo);
			await execHostText("git", ["init", "-q"], { cwd: repo });
			await execHostText("git", ["config", "user.email", "test@example.com"], { cwd: repo });
			await execHostText("git", ["config", "user.name", "Test"], { cwd: repo });
			await writeFile(path.join(repo, "input"), "before", "utf8");
			await execHostText("git", ["add", "input"], { cwd: repo });
			await execHostText("git", ["commit", "-q", "-m", "init"], { cwd: repo });

			const config = new SpeculativeConfiguration({ filesystem: { timestampQuietMs: 60_000, timestampQuietByFilesystem: {} } });
			await sandbox.prepare(repo, { driver: "thinkfs", liveLower: true });
			const snap = await sandbox.capture({
				cwd: repo,
				driver: "thinkfs",
				liveLower: true,
				execute: async (ws) => {
					const stat = ws.hostBaseline!.stats.get("input")!;
					const identity = fileIdentity(stat);
					const fakeHash = sha256Digest("second").slice("sha256:".length);
					rememberCapture({ identity, hash: fakeHash }, Number.MAX_SAFE_INTEGER);
					const tx = await ws.transactions.begin();
					try {
						await config.run(async () => {
							expect(cachedCapture(stat, path.join(repo, "input"))?.hash).toBe(fakeHash);
							expect(ws.hostBaseline!.settled(stat)).toBe(false);
							expect(await tx.before!.digest("input")).toBe(sha256Digest("before"));
						});
					} finally {
						rememberCapture({ identity, hash: sha256Digest("before").slice("sha256:".length) }, 0);
						await tx.abort();
					}
					await writeFile(path.join(ws.sandboxRoot, "extra.txt"), "new\n", "utf8");
					return { result: { content: [], details: {} }, isError: false };
				},
			});
			try {
				expect(snap.changes.some((c) => c.resource === "extra.txt")).toBe(true);
				expect(await readFile(path.join(repo, "input"), "utf8")).toBe("before");
			} finally {
				await snap.dispose?.();
			}
		} finally {
			await sandbox.dispose();
			await rm(root, { recursive: true, force: true });
		}
	});
});

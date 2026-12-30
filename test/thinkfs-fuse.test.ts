import { SpeculativeConfiguration } from "../src/config-schema.ts";
import { cachedCapture, fileIdentity, rememberCapture } from "../src/filesystem-evidence.ts";
import { execHostText, sha256Digest } from "../src/primitives.ts";
import {
	createThinkfsBranchDeltaTracker,
	ThinkfsCapabilityRegistry,
	ThinkfsStoreManager,
	type ThinkfsJournalBaselineIndex,
	type ThinkfsObjectVersions,
} from "../src/thinkfs-fuse.ts";
import {
	directoryEntriesDigest,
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

	it("ignores a later host digest with a stamp that was unsettled at the ThinkFS freeze", async ({ skip }) => {
		const sandbox = new WorkspaceSandboxService();
		await using _cleanup = onExit(() => sandbox.dispose());
		if ((await sandbox.qualify({ driver: "thinkfs" })).driver !== "thinkfs") return skip("ThinkFS unavailable");
		const repo = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-stamp-"));
		await using _rm = onExit(() => rm(repo, { recursive: true, force: true }));
		const target = path.join(repo, "input");
		await writeFile(target, "before");
		const config = new SpeculativeConfiguration({ filesystem: { timestampQuietMs: 60_000, timestampQuietByFilesystem: {} } });
		await sandbox.prepare(repo, { driver: "thinkfs", liveLower: true });
		const snap = await sandbox.capture({
			cwd: repo, driver: "thinkfs", liveLower: true,
			execute: async (ws) => {
				const stat = ws.hostBaseline!.stats.get("input")!;
				const identity = fileIdentity(stat);
				// Model two same-stamp writes without relying on the host clock tick.
				const hash = sha256Digest("second").slice("sha256:".length);
				rememberCapture({ identity, hash }, Number.MAX_SAFE_INTEGER);
				await using _restore = onExit(async () => rememberCapture({ identity, hash: sha256Digest("before").slice("sha256:".length) }, 0));
				const tx = await ws.transactions.begin();
				await using _abort = onExit(() => tx.abort());
				await config.run(async () => {
					expect(cachedCapture(stat, target)?.hash).toBe(hash);
					expect(ws.hostBaseline!.settled(stat)).toBe(false);
					expect(await tx.before!.digest("input")).toBe(sha256Digest("before"));
				});
				return { result: { content: [], details: {} }, isError: false };
			},
		});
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
		const m1 = await manager.mountBranch({ sourceRoot, privateRoot: p1, baselineGeneration: gen1 });
		await using _m1 = onExit(() => m1.close());
		const m2 = await manager.mountBranch({ sourceRoot, privateRoot: p2, baselineGeneration: gen2 });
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
					const dirEntry = await delta.before.entry("dir");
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
					expect(await delta.before.digest("dir/y.txt")).toBe(sha256Digest("1111"));
					expect(await delta.before.entry("dir/z.txt")).toBeUndefined();
					await expect(delta.before.entry("dir/escape/leaf")).rejects.toThrow(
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

	it("preserves full version coverage across newly materialized and subset-verified backing inodes", async () => {
		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-tracker-"));
		const dataDir = path.join(root, "data");
		const journalPath = path.join(root, "journal");
		await mkdir(dataDir);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));

		const encodeRecord = (rec: object): Buffer => {
			const payload = Buffer.from(JSON.stringify(rec), "utf8");
			const frame = Buffer.alloc(4 + payload.length + 32);
			frame.writeUInt32LE(payload.length, 0);
			payload.copy(frame, 4);
			return frame;
		};
		const header = Buffer.from("thinkfs-shared-4\nmeta\nheader\n", "ascii");
		await writeFile(journalPath, header);

		// Base inodes: 1 -> a.txt (hostIno=101), 2 -> b.txt (hostIno=102)
		const hostInodes = new BigUint64Array([101n, 102n]);
		const baselineIndex: ThinkfsJournalBaselineIndex = {
			byHostIno: new Map([
				[101n, { paths: ["a.txt"], isDir: false }],
				[102n, { paths: ["b.txt"], isDir: false }],
			]),
		};

		const tracker = createThinkfsBranchDeltaTracker({
			journalPath,
			dataDir,
			loadHostInodes: async () => hostInodes,
			cliDiff: async () => {
				throw new Error("unexpected cli fallback");
			},
		});

		const calls: Array<{ readonly since: bigint; readonly count: number }> = [];
		let currentVersion = 1n;
		let nextChanges: (
			since: bigint,
			objects: readonly { readonly dev: bigint; readonly ino: bigint }[],
		) => { readonly version: bigint; readonly objects: ReadonlySet<string>; readonly unstable: ReadonlySet<string> } = (
			_since,
		) => ({ version: currentVersion, objects: new Set(), unstable: new Set() });

		const versions: ThinkfsObjectVersions = {
			version: () => currentVersion,
			changes: (since, objects) => {
				calls.push({ since, count: objects.length });
				return nextChanges(since, objects);
			},
		};

		// Initial poll with materialized inode 1 (a.txt) establishes lastVersion = 1n.
		await writeFile(path.join(dataDir, "i-1"), "v1");
		await writeFile(journalPath, Buffer.concat([header, encodeRecord({ materialized: 1 })]));
		const p1 = await tracker.poll(baselineIndex, versions);
		expect(p1.delta).toEqual({ kind: "delta", paths: ["a.txt"], hasDeletions: false });
		p1.commit();

		// Poll 2: journal materializes inode 2 (b.txt). First changes(1n) returns snapVersion = 10n (clean);
		// subset verifyQuiescent(10n, [dataDir, i-2]) returns recovered = 15n (quiet on i-2, NOT checking i-1!).
		// Tracker MUST advance lastVersion only to snapVersion (10n), NEVER to recovered (15n).
		await writeFile(path.join(dataDir, "i-2"), "b1");
		await writeFile(journalPath, Buffer.concat([header, encodeRecord({ materialized: 1 }), encodeRecord({ materialized: 2 })]));
		calls.length = 0;
		nextChanges = (since) =>
			since === 1n
				? { version: 10n, objects: new Set(), unstable: new Set() }
				: { version: 15n, objects: new Set(), unstable: new Set() };
		const p2 = await tracker.poll(baselineIndex, versions);
		expect(p2.delta).toEqual({ kind: "delta", paths: ["b.txt"], hasDeletions: false });
		p2.commit();
		expect(calls.map((c) => c.since)).toEqual([1n, 10n]);

		// Poll 3: a write to i-1 occurred at version 12n (between snapVersion=10n and recovered=15n).
		// Because lastVersion stayed at 10n, poll 3 queries since=10n and catches the change to a.txt!
		await writeFile(path.join(dataDir, "i-1"), "v2-longer");
		const st1 = await lstat(path.join(dataDir, "i-1"), { bigint: true });
		calls.length = 0;
		nextChanges = (since) => {
			const changed = since < 12n ? new Set([`${st1.dev}:${st1.ino}`]) : new Set<string>();
			return { version: 20n, objects: changed, unstable: new Set() };
		};
		const p3 = await tracker.poll(baselineIndex, versions);
		expect(calls[0]?.since).toBe(10n);
		expect(p3.delta).toEqual({ kind: "delta", paths: ["a.txt"], hasDeletions: false });
		p3.commit();

		// Poll 4: newly materialized inode 3 (c.txt) is unstable during verifyQuiescent -> must retain lastVersion=20n
		// and force unconditional re-stat on poll 5 even if kernel reports empty changes for i-3.
		const hostInodes3 = new BigUint64Array([101n, 102n, 103n]);
		const baselineIndex3: ThinkfsJournalBaselineIndex = {
			byHostIno: new Map([
				[101n, { paths: ["a.txt"], isDir: false }],
				[102n, { paths: ["b.txt"], isDir: false }],
				[103n, { paths: ["c.txt"], isDir: false }],
			]),
		};
		const tracker2 = createThinkfsBranchDeltaTracker({
			journalPath,
			dataDir,
			loadHostInodes: async () => hostInodes3,
			cliDiff: async () => {
				throw new Error("unexpected cli fallback");
			},
		});
		currentVersion = 1n;
		nextChanges = () => ({ version: 1n, objects: new Set(), unstable: new Set() });
		(await tracker2.poll(baselineIndex3, versions)).commit();

		await writeFile(path.join(dataDir, "i-3"), "c1");
		const st3 = await lstat(path.join(dataDir, "i-3"), { bigint: true });
		await writeFile(
			journalPath,
			Buffer.concat([header, encodeRecord({ materialized: 1 }), encodeRecord({ materialized: 2 }), encodeRecord({ materialized: 3 })]),
		);
		calls.length = 0;
		nextChanges = (since) =>
			since === 1n
				? { version: 30n, objects: new Set(), unstable: new Set() }
				: { version: 31n, objects: new Set(), unstable: new Set([`${st3.dev}:${st3.ino}`]) };
		const p4 = await tracker2.poll(baselineIndex3, versions);
		expect(p4.delta).toEqual({ kind: "delta", paths: ["c.txt"], hasDeletions: false });
		p4.commit();

		await writeFile(path.join(dataDir, "i-3"), "c2-mutated");
		calls.length = 0;
		nextChanges = () => ({ version: 35n, objects: new Set(), unstable: new Set() });
		const p5 = await tracker2.poll(baselineIndex3, versions);
		expect(calls[0]?.since).toBe(1n);
		expect(p5.delta).toEqual({ kind: "delta", paths: ["c.txt"], hasDeletions: false });
		p5.commit();
	});

	it("consumes version tracking in isClean and fails closed on changed, unstable, or discontinuous versions", async () => {
		const root = await mkdtemp(path.join(os.tmpdir(), "pi-thinkfs-clean-"));
		const dataDir = path.join(root, "data");
		const journalPath = path.join(root, "journal");
		await mkdir(dataDir);
		await using _rm = onExit(async () => rm(root, { recursive: true, force: true }));
		const header = Buffer.from("thinkfs-shared-4\nmeta\nheader\n", "ascii");
		await writeFile(journalPath, header);

		let ver: bigint | undefined = 10n;
		const changeCalls: bigint[] = [];
		let mode: "clean" | "changed" | "unstable" | "discontinuity" = "clean";
		const versions: ThinkfsObjectVersions = {
			version: () => ver,
			changes: (since, objects) => {
				changeCalls.push(since);
				if (mode === "discontinuity") return undefined;
				ver = (ver ?? 0n) + 1n;
				return {
					version: ver,
					objects: mode === "changed" ? new Set(objects.map((o) => `${o.dev}:${o.ino}`)) : new Set(),
					unstable: mode === "unstable" ? new Set(objects.map((o) => `${o.dev}:${o.ino}`)) : new Set(),
				};
			},
		};
		const makeTracker = () =>
			createThinkfsBranchDeltaTracker({
				journalPath,
				dataDir,
				loadHostInodes: async () => new BigUint64Array([]),
				cliDiff: async () => [],
			});

		// 1. Fallback path fails closed when versions report unstable, discontinuity, version()===undefined, or changed.
		const probeTracker = makeTracker();
		mode = "unstable";
		expect(probeTracker.isClean(versions)).toBe(false);
		mode = "discontinuity";
		expect(probeTracker.isClean(versions)).toBe(false);
		ver = undefined;
		mode = "clean";
		expect(probeTracker.isClean(versions)).toBe(false);
		// Recovers cleanly once version tracking becomes stable again (unstable/discontinuity did not latch dirty).
		ver = 10n;
		expect(probeTracker.isClean(versions)).toBe(true);
		// Fallback reporting changed on fresh tracker fails closed AND latches dirty permanently.
		const dirtyFallbackTracker = makeTracker();
		mode = "changed";
		expect(dirtyFallbackTracker.isClean(versions)).toBe(false);
		mode = "clean";
		expect(dirtyFallbackTracker.isClean(versions)).toBe(false);

		// 2. Fast path advances purely through eBPF versions after poll commit and latches dirty on mutation.
		const tracker = makeTracker();
		const init = await tracker.poll({ byHostIno: new Map() }, versions);
		expect(init.delta).toEqual({ kind: "full", changes: [] });
		init.commit();
		changeCalls.length = 0;

		expect(tracker.isClean(versions)).toBe(true);
		expect(tracker.isClean(versions)).toBe(true);
		expect(changeCalls.length).toBe(2);
		expect(changeCalls[1]).toBe(changeCalls[0]! + 1n);

		mode = "unstable";
		expect(tracker.isClean(versions)).toBe(false);
		mode = "clean";
		expect(tracker.isClean(versions)).toBe(true);

		mode = "changed";
		expect(tracker.isClean(versions)).toBe(false);
		const callsAfterDirty = changeCalls.length;
		mode = "clean";
		expect(tracker.isClean(versions)).toBe(false);
		expect(changeCalls.length).toBe(callsAfterDirty);
	});
});

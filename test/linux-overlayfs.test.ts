import { readText } from "./filesystem.ts";
import { execHostText } from "../src/primitives.ts";
import { onExit } from "./async.ts";
import { chmod, link, mkdir, mkdtemp, open, readdir, rename, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { LinuxOverlayfsCapabilityRegistry, mountLinuxOverlayfs } from "../src/linux-overlayfs.ts";

const shellQuote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;

describe("Linux OverlayFS workspace substrate", () => {
	it.for(["normal", "recovered"])(
		"proves copy-on-write isolation and namespace visibility through %s unmount",
		async (mode, { skip }) => {
			const capabilityRegistry = new LinuxOverlayfsCapabilityRegistry();
			await using _registry = onExit(async () => capabilityRegistry.dispose());
			const capability = await capabilityRegistry.capability();
			if (!capability.available) return skip(capability.detail);
			const root = await mkdtemp(path.join(os.tmpdir(), "pi-overlayfs-test-"));
			const lowerRoot = path.join(root, "lower");
			const privateRoot = path.join(root, "private");
			await Promise.all([mkdir(lowerRoot), mkdir(privateRoot)]);
			await writeFile(path.join(lowerRoot, "value.txt"), "lower\n", "utf8");
			await mkdir(path.join(lowerRoot, "aliases"));
			const aliases = ["alias.txt", "aliases/second.txt", "aliases/third.txt"];
			for (const alias of aliases) await link(path.join(lowerRoot, "value.txt"), path.join(lowerRoot, alias));
			const wrapper = path.join(root, "fusermount-transient-failure");
			const options = mode === "recovered" ? { fusermountBinary: wrapper } : {};
			if (mode === "recovered") {
				const probeUnmounted = path.join(root, "probe-unmounted");
				const failureInjected = path.join(root, "failure-injected");
				await writeFile(
					wrapper,
					`#!/bin/sh\nif [ ! -e ${shellQuote(probeUnmounted)} ]; then\n  : > ${shellQuote(probeUnmounted)}\n  exec ${shellQuote(capability.fusermountBinary)} "$@"\nfi\nif [ ! -e ${shellQuote(failureInjected)} ]; then\n  : > ${shellQuote(failureInjected)}\n  exit 42\nfi\nexec ${shellQuote(capability.fusermountBinary)} "$@"\n`,
					"utf8",
				);
				await chmod(wrapper, 0o755);
				const probed = await capabilityRegistry.capability(options);
				expect(probed.available).toBe(true);
			}
			const mounted = await mountLinuxOverlayfs({
				lowerRoot,
				privateRoot,
				options,
				capabilityRegistry,
			});
			await using _mounted = onExit(async () => {
				await mounted.close();
				await rm(root, { recursive: true, force: true });
			});
			const held = await open(path.join(mounted.root, "value.txt"));
			try {
				const identity = await held.stat();
				expect(identity.nlink).toBe(4);
				await chmod(path.join(mounted.root, aliases[2]!), 0o600);
				await rename(path.join(mounted.root, "value.txt"), path.join(mounted.root, aliases[0]!));
				await writeFile(path.join(mounted.root, "value.txt"), "copy-up\n", "utf8");
				expect(await readText(lowerRoot, "value.txt")).toBe("lower\n");
				expect(
					await execHostText("unshare", [
						"--user",
						"--map-root-user",
						"--mount",
						"--pid",
						"--fork",
						"--mount-proc",
						"--",
						"cat",
						path.join(mounted.root, "value.txt"),
					]),
				).toBe("copy-up\n");
				for (let index = 0; index < aliases.length; index++) {
					expect(await readText(mounted.root, aliases[index]!)).toBe("copy-up\n");
					await rm(path.join(mounted.root, aliases[index]!));
					expect(await held.stat()).toMatchObject({
						dev: identity.dev,
						ino: identity.ino,
						mode: 0o100600,
						nlink: 3 - index,
					});
				}
				await rm(path.join(mounted.root, "value.txt"));
				expect(await held.stat()).toMatchObject({
					dev: identity.dev,
					ino: identity.ino,
					nlink: 0,
				});
				expect(await held.readFile("utf8")).toBe("copy-up\n");
			} finally {
				await held.close();
			}
			await mounted.close();
			if (mode === "recovered") {
				const demoted = await capabilityRegistry.capability(options);
				expect(demoted.available).toBe(false);
				expect(demoted.detail).toMatch(/unmount/i);
				expect(await readText(lowerRoot, "value.txt")).toBe("lower\n");
			}
		},
	);
});

it("closing the driver during mount admission leaves the private directory empty and lower files intact", async () => {
	const root = await mkdtemp(path.join(os.tmpdir(), "pi-overlay-admission-"));
	await using _cleanup = onExit(() => rm(root, { recursive: true, force: true }));
	const lowerRoot = path.join(root, "lower");
	const privateRoot = path.join(root, "private");
	await Promise.all([mkdir(lowerRoot), mkdir(privateRoot)]);
	await writeFile(path.join(lowerRoot, "original"), "private input");
	const registry = new LinuxOverlayfsCapabilityRegistry();
	const mount = () => mountLinuxOverlayfs({
		lowerRoot, privateRoot, capabilityRegistry: registry,
		options: { overlayfsBinary: path.join(root, "absent-overlayfs") },
	}).then((mounted) => mounted.close());
	const pending = mount();
	registry.dispose();
	await expect(pending).rejects.toThrow("registry is disposed");
	await expect(mount()).rejects.toThrow("registry is disposed");
	expect(await readdir(privateRoot)).toEqual([]);
	expect(await readText(lowerRoot, "original")).toBe("private input");
});

it("keeps live overlay metadata projection exact across staged overlays, shield reads, and host atime advances", async ({ skip }) => {
	const { lstatSync, readFileSync, utimesSync } = await import("node:fs");
	const { WorkspaceSandboxService } = await import("../src/workspace-sandbox.ts");
	const { filesystemObservationDigest } = await import("../src/filesystem-evidence.ts");
	const capabilityRegistry = new LinuxOverlayfsCapabilityRegistry();
	await using _registry = onExit(async () => capabilityRegistry.dispose());
	const capability = await capabilityRegistry.capability();
	if (!capability.available) return skip(capability.detail);
	const wsDir = await mkdtemp(path.join(os.tmpdir(), "pi-overlay-atime-"));
	await using _cleanup = onExit(() => rm(wsDir, { recursive: true, force: true }));
	const f1 = path.join(wsDir, "a_untouched.c");
	const f2 = path.join(wsDir, "z_target.c");
	await Promise.all([writeFile(f1, "int a;\n"), writeFile(f2, "int z;\n")]);
	const past = (Date.now() - 60_000) / 1000;
	utimesSync(f1, past, past);
	utimesSync(f2, past, past);
	const svc = new WorkspaceSandboxService();
	await using _svc = onExit(() => svc.dispose());
	// Run 1 reads z_target.c inside the shared shield overlay (bumping shield atime) and triggers background overlay staging.
	await svc.capture({
		cwd: wsDir, driver: "overlayfs", liveLower: true,
		execute: async (ws) => {
			readFileSync(path.join(ws.sandboxRoot, "z_target.c"));
			return { output: { result: {}, isError: false } as never, changes: [] };
		},
	});
	// Wait briefly so background staged overlays finish, then read host file to advance host atime past shield atime.
	await new Promise((r) => setTimeout(r, 1100));
	readFileSync(f2);
	const hostDigest = filesystemObservationDigest(lstatSync(f2, { bigint: true }));
	for (let run = 0; run < 4; run++) {
		await svc.capture({
			cwd: wsDir, driver: "overlayfs", liveLower: true,
			execute: async (ws) => {
				const ovlStat = lstatSync(path.join(ws.sandboxRoot, "z_target.c"), { bigint: true });
				expect(filesystemObservationDigest(ws.projectMetadata!(ovlStat))).toBe(hostDigest);
				return { output: { result: {}, isError: false } as never, changes: [] };
			},
		});
	}
	// Verify prewarm() evicts and re-stages pooled overlays whose root atime drifted (without write events) so claims stay prefinalized.
	await svc.prepare(wsDir, { driver: "overlayfs", liveLower: true });
	const internal = svc as unknown as { stagedOverlays: Map<string, { finalizedRootAtimeNs?: bigint }[]> };
	const resolvedWs = path.resolve(wsDir);
	await expect
		.poll(() => {
			const entries = internal.stagedOverlays.get(resolvedWs);
			return Boolean(entries?.length && entries.every((entry) => entry.finalizedRootAtimeNs !== undefined));
		}, { timeout: 10_000 })
		.toBe(true);
	const expectedRootAtime = lstatSync(wsDir, { bigint: true }).atimeNs;
	for (const entry of internal.stagedOverlays.get(resolvedWs)!) entry.finalizedRootAtimeNs = 0n;
	svc.prewarm(wsDir);
	await expect
		.poll(
			() => {
				const entries = internal.stagedOverlays.get(resolvedWs);
				return Boolean(entries?.length && entries.every((entry) => entry.finalizedRootAtimeNs === expectedRootAtime));
			},
			{ timeout: 10_000 },
		)
		.toBe(true);
	// Verify dual-inode metadata projection across a large shielded directory where fuse-overlayfs may expose source.ino after readdir.
	const bigDir = path.join(wsDir, "many");
	await mkdir(bigDir, { recursive: true });
	const names = Array.from({ length: 220 }, (_, i) => `file_${String(i).padStart(3, "0")}.txt`);
	await Promise.all(names.map((n) => writeFile(path.join(bigDir, n), `${n}\n`)));
	for (const n of names) utimesSync(path.join(bigDir, n), past, past);
	utimesSync(bigDir, past, past);
	// Build shield, then advance host atime across all 220 files.
	await svc.capture({ cwd: wsDir, driver: "overlayfs", liveLower: true, execute: async () => ({ output: { result: {}, isError: false } as never, changes: [] }) });
	for (const n of names) readFileSync(path.join(bigDir, n));
	await svc.capture({
		cwd: wsDir, driver: "overlayfs", liveLower: true,
		execute: async (ws) => {
			await readdir(path.join(ws.sandboxRoot, "many"));
			for (const n of names) {
				readFileSync(path.join(ws.sandboxRoot, "many", n));
				const hostD = filesystemObservationDigest(lstatSync(path.join(bigDir, n), { bigint: true }));
				const ovlD = filesystemObservationDigest(ws.projectMetadata!(lstatSync(path.join(ws.sandboxRoot, "many", n), { bigint: true })));
				expect(ovlD).toBe(hostD);
			}
			return { output: { result: {}, isError: false } as never, changes: [] };
		},
	});
});

it("allows read-only external hardlinks under live overlayfs while rejecting mutations to them", async ({ skip }) => {
	const { lstatSync, readFileSync, utimesSync, writeFileSync } = await import("node:fs");
	const { WorkspaceSandboxService } = await import("../src/workspace-sandbox.ts");
	const { filesystemObservationDigest } = await import("../src/filesystem-evidence.ts");
	const capabilityRegistry = new LinuxOverlayfsCapabilityRegistry();
	await using _registry = onExit(async () => capabilityRegistry.dispose());
	const capability = await capabilityRegistry.capability();
	if (!capability.available) return skip(capability.detail);
	const root = await mkdtemp(path.join(os.tmpdir(), "pi-overlay-extlink-"));
	await using _cleanup = onExit(() => rm(root, { recursive: true, force: true }));
	const storeFile = path.join(root, "store.txt");
	const storeMulti = path.join(root, "store-multi.txt");
	const wsDir = path.join(root, "ws");
	await mkdir(wsDir);
	await Promise.all([writeFile(storeFile, "shared-from-store\n"), writeFile(storeMulti, "shared-multi\n")]);
	const linkedPath = path.join(wsDir, "linked.txt");
	const multiA = path.join(wsDir, "multi-a.txt");
	const multiB = path.join(wsDir, "multi-b.txt");
	await Promise.all([link(storeFile, linkedPath), link(storeMulti, multiA), link(storeMulti, multiB)]);
	const past = (Date.now() - 60_000) / 1000;
	for (const p of [linkedPath, multiA]) {
		utimesSync(p, past, past);
		readFileSync(p);
	}
	const svc = new WorkspaceSandboxService();
	await using _svc = onExit(() => svc.dispose());
	// 1. Live overlayfs allows read-only access to externally hardlinked files (1 or 2 internal aliases) with exact metadata projection.
	const readCaptured = await svc.capture({
		cwd: wsDir,
		driver: "overlayfs",
		liveLower: true,
		execute: async (ws) => {
			for (const [name, hostPath, expected] of [
				["linked.txt", linkedPath, "shared-from-store\n"],
				["multi-a.txt", multiA, "shared-multi\n"],
			] as const) {
				const sandFile = path.join(ws.sandboxRoot, name);
				expect(readFileSync(sandFile, "utf8")).toBe(expected);
				const hostStat = lstatSync(hostPath, { bigint: true });
				const projStat = ws.projectMetadata!(lstatSync(sandFile, { bigint: true }));
				expect(projStat.nlink).toBe(hostStat.nlink);
				expect(filesystemObservationDigest(projStat)).toBe(filesystemObservationDigest(hostStat));
			}
			return { result: {}, isError: false } as never;
		},
	});
	expect(readCaptured.changes).toEqual([]);
	// 2. Mutating an externally hardlinked file inside live overlayfs is soundly rejected as unproven_aliases.
	await expect(
		svc.capture({
			cwd: wsDir,
			driver: "overlayfs",
			liveLower: true,
			execute: async (ws) => {
				writeFileSync(path.join(ws.sandboxRoot, "linked.txt"), "mutated\n");
				return { result: {}, isError: false } as never;
			},
		}),
	).rejects.toThrow(/unproven_aliases:linked\.txt/);
	expect(readFileSync(storeFile, "utf8")).toBe("shared-from-store\n");
	// 3. Non-live in-memory mode still rejects external hardlinks.
	await expect(
		svc.capture({
			cwd: wsDir,
			driver: "in_memory",
			execute: async () => ({ result: {}, isError: false } as never),
		}),
	).rejects.toThrow(/exceeds configured limits/i);
});

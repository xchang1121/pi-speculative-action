import { execFileSync } from "node:child_process";
import { existsSync, lstatSync, type BigIntStats } from "node:fs";
import { appendFile, chmod, mkdir, mkdtemp, open, readFile, rename, rm, symlink, unlink, utimes, writeFile } from "node:fs/promises";
import path from "node:path";
import { afterEach, expect, onTestFinished, test, vi } from "vitest";
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/config-schema.ts";
import { sha256Digest } from "../src/process-reuse.ts";
import { monotonicMs } from "../src/primitives.ts";
import {
	cachedCapture,
	captureFileDigest,
	captureStableFile,
	FilesystemCaptureChangedError,
	FilesystemReadView,
	hashExecutableFile,
	settledFilesystemStat,
} from "../src/filesystem-evidence.ts";
import * as observer from "../src/execution-observer.ts";
import os from "node:os";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { loadOutputEvents, mergeDynamicDependency, replayFilesystemEffects, sensitivePaths } from "../src/linux-process-effects.ts";
import { diffWorkspaceStructures, ExecutionPathProjection, WorkspaceSandboxService } from "../src/workspace-sandbox.ts";
import { SessionWriteIndex } from "../src/linux-process-backend.ts";
import { systemHost } from "./agent-system-fixture.ts";
import { createLinuxProcessBenchmark, textOutput } from "./linux-process-fixture.ts";
import { executionRecords, observeExecution, selectExecutionSubtree, watchExecutionInputs, traceTail, writesWithin, type ExecutionObservation } from "../src/execution-observer.ts";
import { disposable, gated } from "./async.ts";
import { temporaryDirectories } from "./filesystem.ts";
import { ComputationLease, effectCommitFailure } from "../src/execution-world.ts";
import {
	collectEvidenceNodes,
	createEvidenceTree,
	mergeEvidenceTrees,
	type DynamicDependency,
} from "../src/provenance-certificate.ts";
import {
	ProcessHandoffRegistry,
	ProcessReusePlanner,
	createSharedValidationCache,
	captureAbsenceDependency,
	captureFileDependency,
	validateDynamicDependencyCertificate,
	withDependencyValidationScope,
	ProvenanceCertificateStore,
	digestObject,
	processWeakKey,
	sealProcessCertificate,
	type ProcessResultRecord,
} from "../src/process-reuse.ts";
import { forkedProcessScheduling } from "../src/process-context.mjs";
import { isForegroundPriority, runDetachedBackground, waitForForegroundIdle, withForegroundPriority, withPromotablePriority } from "../src/primitives.ts";
import { TimelineInterval } from "../src/task-timing.ts";
import { PROCESS_CERTIFICATE } from "./process-fixture.ts";

const directories = temporaryDirectories("pi-reuse-system-");
const contract = { sink: "buffered" as const, orderedJournal: true, transactionalEffects: true };
afterEach(async () => {
	vi.restoreAllMocks();
	await directories.dispose();
});

test("only complete exit outcomes can be published and recovered from the process store", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	const planner = new ProcessReusePlanner({ store });
	const publish = async (exit: unknown) => planner.publishCompleted(sealProcessCertificate({
		...PROCESS_CERTIFICATE, result: { ...PROCESS_CERTIFICATE.result, exit } as ProcessResultRecord,
	}));
	const request = { weakKey: PROCESS_CERTIFICATE.weakKey, executablePath: PROCESS_CERTIFICATE.prototype.executablePath,
		contract };
	for (const exit of [
		{ kind: "code", code: -1 },
		{ kind: "code", code: 256 },
		{ kind: "signal", signal: 0, coreDumped: false },
		{ kind: "signal", signal: 65, coreDumped: false },
		{ kind: "signal", signal: 9 },
		{ kind: "unknown", code: 0 },
	])
		await expect(publish(exit)).rejects.toThrow("invalid process exit outcome");
	expect(await planner.plan(request)).toMatchObject({ kind: "miss" });
	expect((await store.stats()).certificates).toBe(0);
	for (const exit of [{ kind: "code", code: 255 }, { kind: "signal", signal: 64, coreDumped: true }]) {
		expect(await publish(exit)).toBe(true);
		const plan = await planner.plan(request);
		try {
			expect(plan).toMatchObject({ kind: "completed_replay", certificate: { result: { exit } } });
		} finally {
			if (plan.kind === "completed_replay") await plan.artifacts.dispose();
		}
		await store.clear();
	}
});

function executionTrace() {
	const frames: Buffer[] = [];
	const native = executionRecords(() => frames.splice(0), "/private");
	const tail = traceTail(native, "/work");
	onTestFinished(() => tail[Symbol.asyncDispose]());
	let id = 0;
	let stamp = 0;
	const u64 = (n: number | bigint, len = 8, off = 0) => { const b = Buffer.alloc(len); b.writeBigUInt64LE(BigInt(n), off); return b; };
	const frame = (kind: number, key: number, data: Buffer, pid = 101) => {
		const record = Buffer.alloc((48 + data.length + 7) & ~7);
		record.writeBigUInt64LE(1n); record.writeBigUInt64LE(BigInt(pid), 8);
		record.writeBigUInt64LE(BigInt(++stamp) * 1000n, 16); record.writeBigUInt64LE(BigInt(key), 24);
		record.writeBigUInt64LE(BigInt(kind), 32); record.writeUInt32LE(data.length, 40);
		data.copy(record, 48); frames.push(record);
	};
	const begin = (nr: number, layout: number, args: number[], paths: string[], anchor: number | { inode: number; mode: number; flags?: number } = 0, pid = 101) => {
		const key = ++id, data = Buffer.alloc(104);
		data.writeUInt32LE(nr); data.writeUInt32LE(layout, 4);
		args.forEach((arg, i) => data.writeBigInt64LE(BigInt(arg), 8 + 8 * i));
		if (anchor) {
			const { inode, mode } = typeof anchor === "number" ? { inode: anchor, mode: 0xc000 } : anchor;
			data.writeBigUInt64LE(BigInt(inode), 56); data.writeUInt16LE(mode, 68);
			if (typeof anchor !== "number") data.writeUInt32LE(anchor.flags ?? 0, 72);
		}
		frame(16, key, data, pid);
		paths.forEach((p, i) => frame(17 + i, key, Buffer.from(p + "\0"), pid));
		return key;
	};
	const finish = (key: number, result: number, pid = 101, inode = 0, mode = 0, lock = 0, flags = 0) => {
		const data = Buffer.alloc(64);
		data.writeBigInt64LE(BigInt(result)); data.writeBigUInt64LE(BigInt(inode), 8);
		data.writeUInt16LE(mode, 20); data.writeInt32LE(lock, 56);
		data.writeUInt32LE(flags, 24);
		frame(20, key, data, pid);
	};
	const image = (name: string, pid = 101) => {
		const head = Buffer.alloc(32); head.writeUInt32LE(pid, 24);
		frame(14, ++id, Buffer.concat([head, Buffer.from(name + "\0")]), pid);
	};
	const forkChild = (childPid: number, key = 41, pid = 101) => {
		const b = Buffer.alloc(16); b.writeUInt32LE(childPid, 0); b.writeUInt32LE(childPid, 4); frame(13, key, b, pid);
	};
	const exit = (pid = 101) => frame(15, ++id, Buffer.alloc(4), pid);
	return { u64, frame, frames, source: native, tail, begin, finish, image, forkChild, exit };
}

/** Feed additional fault evidence into the native Actor, preserving its entire observed execution. */
async function verifyActorDenial(fault: ExecutionObservation, reason: string) {
	if (process.platform !== "linux") return;
	await using fixture = disposable(await createLinuxProcessBenchmark("pi-wire-refusal-", "in_memory", {}, os.homedir()));
	await using host = disposable(systemHost(fixture.workspace, [fixture.tool], {
		executionWorlds: [fixture.world],
		config: { processReuse: { replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation"] } },
		resolveInvocation: (_tool, input) => fixture.invocation(input as Record<string, unknown>),
	}, { enabled: false }));
	const observe = observer.observeExecution;
	const injected = vi.spyOn(observer, "observeExecution").mockImplementation(async (...args) => {
		const native = await observe(...args);
		return {
			...native, complete: native.complete && fault.complete,
			incompleteReasons: [...native.incompleteReasons, ...fault.incompleteReasons],
			taints: [...native.taints, ...fault.taints], paths: [...native.paths, ...fault.paths],
			written: [...native.written ?? [], ...fault.written ?? []],
			metadataChanges: [...native.metadataChanges ?? [], ...fault.metadataChanges ?? []],
		};
	});
	try {
		await fixture.prepare();
		await host.start();
		for (let iteration = 0; iteration < 2; iteration++)
			expect(textOutput(await host.execute("bash", { command: "printf native" }))).toBe("native");
		await fixture.backend.flushActorPublications();
		expect(fixture.backend.actorMetrics()).toMatchObject({
			wholeCommandPublished: 0, wholeCommandHits: 0, lastError: expect.stringContaining(reason),
		});
	} finally {
		injected.mockRestore();
	}
}
/** External read-only worker fixture. Its only filesystem input is its installed image. */
async function consumeObservedProcess(image: string, observed: ExecutionObservation) {
	expect(observed.paths).toEqual([{ path: image, role: "executable" }]);
	for (const effects of [observed.written, observed.external, observed.locks, observed.metadataChanges])
		expect(effects ?? []).toHaveLength(0);
	const root = await directories.create();
	const executable = path.join(root, "program");
	await writeFile(executable, "wire fixture");
	const { dependency } = await captureFileDependency(executable, image, "executable");
	await using store = disposable(new ProvenanceCertificateStore(path.join(root, "receipts")));
	const planner = new ProcessReusePlanner({ store });
	const journal = await Promise.all((observed.output ?? []).map(async ({ fd, data }, sequence) => ({
		kind: "output" as const, sequence, fd, data: await store.artifacts.put(data),
	})));
	const prototype = { ...PROCESS_CERTIFICATE.prototype, executablePath: image, executableDigest: dependency.contentDigest };
	const certificate = sealProcessCertificate({
		...PROCESS_CERTIFICATE, prototype, dependencyCertificate: {
			complete: observed.complete, dependencies: [dependency], taints: observed.taints,
		},
		result: { ...PROCESS_CERTIFICATE.result, streamMetadataObserved: observed.streamMetadataObserved, journal },
	});
	const accepted = ["clock", "random"] as const;
	return await withSpeculativeConfig(resolveSpeculativeConfig({ processReuse: { replayAcceptedTaints: [...accepted] } }), async () => {
		const published = await planner.publishCompleted(certificate, accepted);
		const plan = await planner.plan({
			weakKey: certificate.weakKey, executablePath: image,
			contract,
			validation: { acceptedTaints: [...accepted], resolvePath: name => name === image ? executable : undefined },
		});
		if (plan.kind !== "completed_replay") return { published, served: false };
		await using artifacts = disposable(plan.artifacts);
		return { published, served: true, output: loadOutputEvents(artifacts, plan.certificate.result.journal) };
	});
}
test("follows pending reads across image boundaries without folding in other intervals", async () => {
	const { tail, image, begin, finish } = executionTrace();
	image("/tools/first");
	finish(begin(257, 0x1021, [-100, 0, 0], ["prefix"]), 3);
	const start = (await tail.read()).byPid.get(101)!.length;
	image("/tools/next");
	const poll = watchExecutionInputs({ pid: 101, start }, []);
	const pending = begin(257, 0x1021, [-100, 0, 0], ["late"]);
	finish(begin(257, 0x1021, [-100, 0, 0], ["first"]), 4);
	finish(begin(257, 0x1021, [-100, 0, 0], ["foreign"], 0, 102), 5, 102);
	expect(poll(await tail.read()).readPaths).toEqual(new Set(["/work/first"]));
	finish(pending, 3);
	// Subtree writes appear in the child's live probe without folding in sibling PID writes.
	finish(begin(257, 0x1021, [-100, 0, 0o102], ["/cache/child.out"], 0, 101), 6, 101);
	finish(begin(257, 0x1021, [-100, 0, 0o102], ["/cache/sibling.out"], 0, 102), 7, 102);
	// ENOENT lookups also enter observed so cross-baseline handoff waits detect absent-vs-present conflicts immediately.
	finish(begin(257, 0x1021, [-100, 0, 0], ["missing.mk"], 0, 101), -2, 101);
	const after = poll(await tail.read());
	expect(after.readPaths).toEqual(new Set(["/work/first", "/work/late"]));
	expect(after.observed).toContain("/work/missing.mk");
	expect(after.writes.flatMap((w) => w.paths ?? [])).toEqual(["/cache/child.out"]);
	expect(after.writtenPaths?.has("/cache/sibling.out")).toBe(false);
});

test("attributes domain-interned syscalls to each image that uses them", async () => {
	const { u64, tail, frame, image, exit } = executionTrace();
	image("/tools/launcher");
	for (const nr of [10, 329, 70000]) frame(26, nr, u64(nr));
	image("/tools/child", 102);
	expect((await selectExecutionSubtree(await tail.read(), { pid: 102, start: 0 }))!.unsafe).toBe(false);
	for (const id of [10, 70000, 70001]) frame(27, id, Buffer.alloc(0), 102);
	frame(26, 70001, u64(70001)); exit(102);
	expect((await selectExecutionSubtree(await tail.read(), { pid: 102, start: 0 }))!.unsafe).toBe(true);
	const result = await observeExecution(tail, "/tools/child", "/work", { execution: { pid: 102, start: 0 } });
	expect(result.complete, result.incompleteReasons.join(",")).toBe(true);
	expect(result.taints).toContain("unsupported_syscall");
	expect(result.unsupportedSyscalls).toEqual(["mprotect", "syscall_70000", "syscall_70001"]);
	expect(await consumeObservedProcess("/tools/child", result)).toEqual({ published: false, served: false });
});

test("matches the observed uname bytes against the replay platform", async () => {
	const { tail, frame, image, begin, exit } = executionTrace();
	image("/tools/shell");
	const uts = Buffer.alloc(390); uts.write("Linux");
	const ret = Buffer.alloc(32 + uts.length); ret.writeBigUInt64LE(63n); ret.writeUInt32LE(uts.length, 24); uts.copy(ret, 32);
	frame(6, begin(63, 1, [0], []), ret); exit();
	const observe = (platformFingerprint: string) => observeExecution(tail, "/tools/shell", "/work", { platformFingerprint });
	const exact = await observe(sha256Digest(uts));
	expect(exact.taints).not.toContain("unsupported_syscall");
	expect(await consumeObservedProcess("/tools/shell", exact)).toMatchObject({ published: true, served: true });
	uts[65] = 1;
	const different = await observe(sha256Digest(uts));
	expect(different.unsupportedSyscalls).toEqual(["uname"]);
	expect(await consumeObservedProcess("/tools/shell", different)).toEqual({ published: false, served: false });
});

test.for([false, true])("resolves fd writes bound to a prior open (read early=%s)", { timeout: 60000 }, async (early) => {
	const { tail, frame, image, begin, finish, exit } = executionTrace();
	image("/tools/writer");
	const opening = begin(257, 0x1021, [-100, 0, 0], ["marker"]);
	finish(opening, 7, 101, 71, 0x8000); await tail.read();
	const use = Buffer.alloc(32); use.writeBigUInt64LE(71n); use.writeUInt16LE(0x8000, 12); use.writeUInt32LE(7, 24); use.writeUInt32LE(1, 28);
	frame(24, 100, use); if (early) await tail.read();
	exit();
	const observation = await observeExecution(tail, "/tools/writer", "/work", { guardFilesystemSemanticsWithin: ["/work"] });
	expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
	expect(observation.written).toEqual(["marker"]);
	expect(observation.taints).not.toContain("untracked_fd");
	await verifyActorDenial(observation, "unsealed_writes");
});

test("ties anonymous file writes to their creating interval across inode reuse", async () => {
	const { tail, image, begin, finish, forkChild, exit } = executionTrace();
	const tmp = 0o20200002, exclusive = 0o200, file = { inode: 71, mode: 0x8000, flags: tmp };
	image("/tools/creator");
	finish(begin(257, 0x1021, [-100, 0, tmp | exclusive], ["scratch"]), 7, 101, file.inode, file.mode, 0, tmp);
	forkChild(102); image("/tools/child", 102);
	finish(begin(77, 0x1001, [7, 21], [], file, 102), 0, 102); exit(102);
	finish(begin(257, 0x1021, [-100, 0, 0], ["visible"]), 8, 101, file.inode, file.mode);
	finish(begin(77, 0x1001, [8, 2], [], { ...file, flags: 0 }), 0);
	finish(begin(257, 0x1021, [-100, 0, tmp], ["linkable"]), 9, 101, 72, file.mode, 0, tmp);
	exit();
	const observe = (tool: string) => observeExecution(tail, tool, "/work", { guardFilesystemSemanticsWithin: ["/work"] });
	const root = await observe("/tools/creator");
	expect(root.complete, root.incompleteReasons.join(",")).toBe(true);
	expect(root.written).toEqual(["linkable", "visible"]);
	expect(root.paths).toContainEqual(expect.objectContaining({ path: "/work/scratch", role: "input" }));
	expect((await observe("/tools/child")).incompleteReasons).toContain("unowned_anonymous_file");
});
test.for([[77, "ftruncate"], [91, "fchmod"], [93, "fchown"], [280, "utimensat"], [9, "mmap"]] as const)(
	"requires a resolved path for a successful inherited fd mutation (%s)", { timeout: 60000 }, async ([nr]) => {
	const { tail, image, begin, finish, exit } = executionTrace();
	image("/tools/writer");
	const layout = nr === 9 ? 0x5001 : nr === 280 ? 0x1021 : 0x1001;
	const args = nr === 9 ? [0, 4096, 2, 1, 7, 0] : [7, 0, 0, 0];
	const operands = nr === 280 ? [""] : [], inherited = { mode: 0x8000, inode: 71 };
	finish(begin(nr, layout, args, operands, inherited), -9);
	finish(begin(nr, layout, args, operands, { mode: 0x1000, inode: 72 }), 0);
	finish(begin(257, 0x1021, [-100, 0, 0], ["known"]), 8, 101, 73, 0x8000);
	finish(begin(nr, layout, args, operands, { mode: 0x8000, inode: 73 }), 0);
	const options = { guardFilesystemSemanticsWithin: ["/work"] };
	const before = await observeExecution(tail, "/tools/writer", "/work", options);
	expect(before.incompleteReasons).not.toContain("unresolved_fd_write");
	expect(before.taints).not.toContain("untracked_fd"); expect(before.written).toEqual(["known"]);
	finish(begin(nr, layout, args, operands, inherited), 0); exit();
	const after = await observeExecution(tail, "/tools/writer", "/work", options);
	expect(after.complete).toBe(false); expect(after.taints).toContain("untracked_fd");
	expect(after.incompleteReasons).toEqual(["unresolved_fd_write"]);
	await verifyActorDenial(after, "unresolved_fd_write");
});

test.for([undefined, "/tmp/other/socket", "/tmp/pi-step-test/socket"])(
	"only the authenticated subcompute endpoint bypasses socket taint (%s)", async (controlledSocket) => {
		const { frame, tail, begin, finish, image, exit } = executionTrace();
		image("/tools/client"); finish(begin(41, 1, [1, 1], []), 3);
		const connect = begin(42, 0x1001, [3], [], 31);
		frame(22, connect, Buffer.concat([Buffer.from([1, 0]), Buffer.from("/tmp/pi-step-test/socket\0")]));
		finish(connect, 0); finish(begin(1, 0x1001, [3], [], 31), 7); finish(begin(0, 0x1001, [3], [], 31), 5); exit();
		const observation = await observeExecution(tail, "/tools/client", "/work", { controlledSocket });
		const authenticated = controlledSocket === "/tmp/pi-step-test/socket";
		expect(observation.taints.includes("network")).toBe(!authenticated);
		expect(await consumeObservedProcess("/tools/client", observation)).toMatchObject({ published: authenticated, served: authenticated });
		if (authenticated) {
			expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
			expect(observation.paths.some((input) => input.path.includes("pi-step-test"))).toBe(false);
		}
	},
);

test("unconnected socket probes avoid network taint while netlink marks confinement_observation and inet connect marks network", async () => {
	// 1. JVM-style socket(AF_INET6) + setsockopt(SO_REUSEPORT) without connect/bind/IO
	{
		const { tail, begin, finish, image, exit } = executionTrace();
		image("/tools/probe");
		const sock = begin(41, 1, [10, 1, 0], []); // socket(AF_INET6, SOCK_STREAM, 0)
		finish(sock, 6, 101, 41, 0xc000);
		finish(begin(54, 0x1001, [6, 1, 15], [], 41), 0); // setsockopt(6, SOL_SOCKET, SO_REUSEPORT)
		exit();
		const live = await tail.read();
		expect(live.blockingTaints?.has("network")).toBe(false);
		const obs = await observeExecution(tail, "/tools/probe", "/work");
		expect(obs.taints).not.toContain("network");
	}
	// 2. Kernel-local AF_NETLINK interface query marks confinement_observation, not external network
	{
		const { frame, tail, begin, finish, image, exit } = executionTrace();
		image("/tools/netlink");
		const sock = begin(41, 1, [16, 3, 0], []); // socket(AF_NETLINK, SOCK_RAW, NETLINK_ROUTE)
		finish(sock, 7, 101, 42, 0xc000);
		const bind = begin(49, 0x1001, [7], [], 42);
		frame(22, bind, Buffer.from([16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]));
		finish(bind, 0);
		finish(begin(44, 0x1001, [7], [], 42), 20); // sendto
		exit();
		const live = await tail.read();
		expect(live.blockingTaints?.has("network")).toBe(false);
		const obs = await observeExecution(tail, "/tools/netlink", "/work");
		expect(obs.taints).not.toContain("network");
		expect(obs.taints).toContain("confinement_observation");
	}
	// 3. Actual AF_INET connect still taints network in both live tail and final observation
	{
		const { frame, tail, begin, finish, image, exit } = executionTrace();
		image("/tools/client");
		const sock = begin(41, 1, [2, 1, 0], []); // socket(AF_INET, SOCK_STREAM, 0)
		finish(sock, 8, 101, 43, 0xc000);
		const conn = begin(42, 0x1001, [8], [], 43);
		frame(22, conn, Buffer.from([2, 0, 1, 187, 1, 1, 1, 1]));
		finish(conn, 0);
		exit();
		const live = await tail.read();
		expect(live.blockingTaints?.has("network")).toBe(true);
		const obs = await observeExecution(tail, "/tools/client", "/work");
		expect(obs.taints).toContain("network");
	}
});

test("distinguishes adding a sibling from removing and restoring a pathname binding", async () => {
	const { tail, begin, finish, image, frame, exit } = executionTrace();
	finish(begin(257, 0x1021, [-100, 0, 0], ["input"]), 3); finish(begin(257, 0x1021, [-100, 0, 65], ["output"]), 4);
	expect((await tail.read()).unsafe).toBe(false);
	expect(writesWithin(tail.writes, new Set(["/work/input"]), 0, Infinity)).toBe(false);
	expect(writesWithin(tail.writes, new Set(["/work/output"]), 0, Infinity)).toBe(true);
	finish(begin(82, 0x211, [], ["/work", "/held"]), -13); expect((await tail.read()).unsafe).toBe(false);
	finish(begin(82, 0x211, [], ["/work", "/held"]), 0); finish(begin(82, 0x211, [], ["/held", "/work"]), 0);
	expect((await tail.read()).writes).toHaveLength(3);
	expect(writesWithin(tail.writes, new Set(["/work"]), 0, Infinity)).toBe(true);

	image("/tools/parent"); image("/tools/child", 102);
	const childInterval = { pid: 102, start: 1 };
	finish(begin(257, 0x1021, [-100, 0, 65], ["foreign"]), 5);
	const data = Buffer.alloc(70_000, "x");
	const writing = begin(1, 0x1001, [1, 0, data.length], [], 21, 102);
	expect((await selectExecutionSubtree(await tail.read(), childInterval))!.unsafe).toBe(true);
	for (let offset = 0; offset < data.length; offset += 4096) frame(21, writing, data.subarray(offset, offset + 4096), 102);
	finish(writing, data.length, 102); finish(begin(257, 0x1021, [-100, 0, 65], ["owned"], 0, 102), 5, 102); exit(102);
	const observation = await observeExecution(tail, "/tools/child", "/work", {
		execution: childInterval, captureOutput: true,
		outputEndpoints: ["socket:[21]", "socket:[23]"], guardFilesystemSemanticsWithin: ["/work"],
	});
	expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
	expect(observation.output).toEqual([{ fd: 1, data }]); expect(observation.written).toEqual(["owned"]);
	const settled = (await selectExecutionSubtree(await tail.read(), childInterval))!;
	expect(settled.unsafe).toBe(false);
	expect(writesWithin(settled.writes, new Set(["/work/foreign"]), 0, Infinity)).toBe(false);
	await verifyActorDenial(observation, "unsealed_writes");
}, 60000);

test.each([
	{ reason: "unmodeled_metadata:getdents64:101" },
	{ reason: "unparsed_metadata:stat:101" },
	{ reason: "metadata_changed:/work/input", metadata: { mask: 512, offset: 40 } },
	{ reason: "metadata_changed:/work/accessed", metadata: { mask: 32, offset: 64 } },
])("retains incomplete traces and metadata conflicts for transaction qualification ($reason)", async ({ reason, metadata }) => {
	const { tail, frame, image, begin, finish, exit } = executionTrace();
	image("/tools/worker");
	for (const result of [-512, -2]) finish(begin(262, 0x1021, [-100, 0, 0, 0], ["/tools/missing"]), result);
	if (metadata) {
		for (const value of [1, 2]) {
			const key = begin(332, 0x1021, [-100, 0, 0, metadata.mask], [reason.slice("metadata_changed:".length)]);
			const ret = Buffer.alloc(288); ret.writeBigUInt64LE(332n); ret.writeUInt32LE(256, 24);
			ret.writeUInt32LE(metadata.mask, 32); ret.writeBigUInt64LE(BigInt(value), 32 + metadata.offset); frame(6, key, ret);
		}
	} else finish(reason.includes("getdents64") ? begin(217, 0x1001, [3], []) : begin(4, 0x11, [], ["/work/input"]), 0);
	exit();
	const observed = await observeExecution(tail, "/tools/worker", "/work");
	expect(observed.paths).toContainEqual({ path: "/tools/missing", role: "input", lookupFailure: "ENOENT" });
	if (metadata) { expect(observed.metadataChanges).toEqual([reason.slice("metadata_changed:".length)]); expect(observed.complete).toBe(true); }
	else { expect(observed.incompleteReasons).toContain(reason); expect(observed.complete).toBe(false); expect(observed.taints).toContain("trace_incomplete"); }
	await verifyActorDenial(observed, metadata ? "metadata_changed" : reason);
}, 60000);

test("drops atimeNs only for relatime-armed self-opened files while preserving strict atimeNs otherwise", async () => {
	const { tail, frame, image, begin, finish, exit } = executionTrace();
	image("/tools/reader");
	for (const [target, atime, mtime, open] of [
		["/work/armed", 10n, 10n, true],
		["/work/primed", 20n, 10n, true],
		["/work/unopened", 10n, 10n, false],
	] as const) {
		const key = begin(332, 0x1021, [-100, 0, 0, 0x7ff], [target]);
		const ret = Buffer.alloc(288); ret.writeBigUInt64LE(332n); ret.writeUInt32LE(256, 24);
		ret.writeUInt32LE(0x7ff, 32); ret.writeBigUInt64LE(atime, 32 + 64); ret.writeBigUInt64LE(mtime, 32 + 112); ret.writeBigUInt64LE(mtime, 32 + 96);
		frame(6, key, ret);
		if (open) finish(begin(257, 0x1021, [-100, 0, 0], [target]), 3, 101, 50, 0x8000);
	}
	exit();
	const observed = await observeExecution(tail, "/tools/reader", "/work");
	const meta = (p: string) =>
		observed.paths.find((x): x is Extract<typeof x, { role: "metadata" }> => x.role === "metadata" && x.path === p);
	expect(meta("/work/armed")?.fields?.includes("atimeNs")).toBe(false);
	expect(meta("/work/primed")?.fields).toBeUndefined();
	expect(meta("/work/unopened")?.fields).toBeUndefined();
});

test("keeps lookup errno, cwd and the forked child's exit proof in one journal", async () => {
	const { tail, begin, finish, image, forkChild, exit } = executionTrace();
	image("/tools/walk");
	finish(begin(80, 0x11, [], ["/work/inside"]), 0);
	finish(begin(257, 0x1021, [-100], ["subdirectory"]), 3, 101, 41, 0x4000);
	forkChild(102, 41);
	finish(begin(262, 0x1021, [3, 0, 0, 0], ["regular/missing"], { inode: 41, mode: 0x4000 }, 102), -20, 102);
	finish(begin(316, 0x3142, [-100, 0, -100, 0, 0], ["src", "regular/dst"], 0, 102), -20, 102);
	finish(begin(262, 0x1021, [-100, 0, 0, 0], ["absent"], 0, 102), -2, 102);
	finish(begin(247, 0x1, [1, 102, 0, 4, 0], []), 0); exit();
	const pending = await observeExecution(tail, "/tools/walk", "/work");
	expect(pending.incompleteReasons).toContain("process_exit_unproven:102");
	exit(102);
	const complete = await observeExecution(tail, "/tools/walk", "/work");
	expect(complete.complete).toBe(true);
	expect(complete.taints).toContain("pid_observation");
	expect(complete.taints).not.toContain("unsupported_syscall");
	expect(complete.taints).not.toContain("ipc");
	expect(complete.paths).toEqual(expect.arrayContaining([
		{ path: "/work/inside/subdirectory/regular/missing", role: "input", lookupFailure: "ENOTDIR" },
		{ path: "/work/inside/regular/dst", role: "input", lookupFailure: "ENOTDIR", followSymlinks: false },
		{ path: "/work/inside/absent", role: "input", lookupFailure: "ENOENT" },
	]));
	const root = await directories.create(), resolve = (name: string) => path.join(root, name.slice(1));
	const regular = "/work/inside/subdirectory/regular";
	await mkdir(path.dirname(resolve(regular)), { recursive: true }); await writeFile(resolve(regular), "blocks traversal");
	const negative = complete.paths.filter(input => input.role !== "metadata" && input.lookupFailure);
	const absent = negative.find(input => input.path.endsWith("/absent"))!;
	const absentProof = await captureAbsenceDependency(resolve(absent.path), absent.path, false);
	if (!absentProof) throw new Error("expected a missing file");
	const blocked = negative.find(input => input.path.endsWith("/regular/missing"))!, blocker = path.posix.dirname(blocked.path);
	const { dependency: blockerProof } = await captureFileDependency(resolve(blocker), blocker, "input");
	const validateReceipts = () => validateDynamicDependencyCertificate({ complete: true, dependencies: [absentProof, blockerProof], taints: [] }, { resolvePath: resolve });
	expect((await validateReceipts()).status).toBe("valid");
	await writeFile(resolve(absent.path), "now present");
	expect(await validateReceipts()).toMatchObject({ status: "stale", changed: [absent.path] });
	await unlink(resolve(absent.path)); await unlink(resolve(blocker)); await mkdir(resolve(blocker));
	await writeFile(resolve(blocked.path), "now reachable");
	expect((await validateReceipts()).status).not.toBe("valid");
	await verifyActorDenial(pending, "process_exit_unproven:102");
}, 60000);

test("marks a successful unmodeled file ioctl as unsupported even when it returns a value", async () => {
	const { tail, begin, finish, image, exit } = executionTrace();
	image("/tools/device"); finish(begin(16, 0x1001, [3, 0x1234], [], { inode: 51, mode: 0x8000 }), 1); exit();
	const observation = await observeExecution(tail, "/tools/device", "/work");
	expect(observation.taints).toContain("unsupported_syscall"); expect(observation.unsupportedSyscalls).toEqual(["ioctl"]);
	expect(await consumeObservedProcess("/tools/device", observation)).toEqual({ published: false, served: false });
	expect((await tail.read()).unsafe).toBe(true);
});

test("models default fallocate(mode=0) on newly created or ephemeral files while rejecting non-zero modes and pre-existing files", async () => {
	// 1. Newly created directory + file with fallocate(fd, 0, 0, size): soundly modeled as write, no unsupported_syscall.
	const created = executionTrace();
	created.image("/tools/link");
	created.finish(created.begin(258, 0x1021, [-100, 0, 0o755], ["/tmp/go-build-1"]), 0);
	created.finish(created.begin(257, 0x1021, [-100, 0, 0o102 | 0o1000], ["/tmp/go-build-1/out.test"]), 3, 101, 71, 0x8000);
	created.finish(created.begin(285, 0x1001, [3, 0, 0, 4096], [], { inode: 71, mode: 0x8000 }), 0);
	created.exit();
	const createdObs = await observeExecution(created.tail, "/tools/link", "/work");
	expect(createdObs.taints).not.toContain("unsupported_syscall");
	expect(createdObs.external).toContain("/tmp/go-build-1/out.test");
	expect((await created.tail.read()).blockingTaints?.has("unsupported_syscall")).toBe(false);
	// 2. Non-zero mode (FALLOC_FL_KEEP_SIZE = 1): always unsupported_syscall even on a newly created file.
	const keepSize = executionTrace();
	keepSize.image("/tools/link");
	keepSize.finish(keepSize.begin(257, 0x1021, [-100, 0, 0o302], ["/work/new.bin"]), 3, 101, 72, 0x8000);
	keepSize.finish(keepSize.begin(285, 0x1001, [3, 1, 0, 4096], [], { inode: 72, mode: 0x8000 }), 0);
	keepSize.exit();
	const keepSizeObs = await observeExecution(keepSize.tail, "/tools/link", "/work");
	expect(keepSizeObs.taints).toContain("unsupported_syscall");
	expect(keepSizeObs.unsupportedSyscalls).toEqual(["fallocate"]);
	expect((await keepSize.tail.read()).blockingTaints?.has("unsupported_syscall")).toBe(true);
	// 3. Pre-existing file (opened without O_CREAT|O_EXCL outside created dir): still rejected for sparse-block soundness.
	const existing = executionTrace();
	existing.image("/tools/link");
	existing.finish(existing.begin(257, 0x1021, [-100, 0, 0o2], ["/work/existing.bin"]), 3, 101, 73, 0x8000);
	existing.finish(existing.begin(285, 0x1001, [3, 0, 0, 4096], [], { inode: 73, mode: 0x8000 }), 0);
	existing.exit();
	const existingObs = await observeExecution(existing.tail, "/tools/link", "/work");
	expect(existingObs.taints).toContain("unsupported_syscall");
	expect(existingObs.unsupportedSyscalls).toEqual(["fallocate"]);
});

test("findEphemeralSubtreeWrites accepts intra-subtree regular-file renames and rejects escaping renames", async () => {
	const intra = executionTrace();
	intra.image("/tools/go");
	intra.finish(intra.begin(258, 0x1021, [-100, 0, 0o755], ["/tmp/go-build-2"]), 0);
	intra.finish(intra.begin(257, 0x1021, [-100, 0, 0o102 | 0o1000], ["/tmp/go-build-2/pkg.tmp"]), 3, 101, 81, 0x8000);
	intra.finish(intra.begin(82, 0x211, [], ["/tmp/go-build-2/pkg.tmp", "/tmp/go-build-2/pkg.a"]), 0);
	intra.finish(intra.begin(263, 0x1021, [-100, 0, 0], ["/tmp/go-build-2/pkg.a"]), 0);
	intra.finish(intra.begin(263, 0x1021, [-100, 0, 0x200], ["/tmp/go-build-2"]), 0);
	intra.exit();
	const intraPaths = await observer.findEphemeralSubtreeWrites(await intra.tail.read(), []);
	expect(intraPaths).toEqual(new Set(["/tmp/go-build-2", "/tmp/go-build-2/pkg.tmp", "/tmp/go-build-2/pkg.a"]));
	const interval = { pid: 101, start: 0 };
	expect(await observer.findEphemeralSubtreeWrites(await intra.tail.read(), [], interval)).toEqual(intraPaths);
	// A failed access by a different process still observes the temporary name.
	intra.finish(intra.begin(257, 0x1021, [-100, 0, 0], ["/tmp/go-build-2/pkg.a"], 0, 102), -2, 102);
	expect(await observer.findEphemeralSubtreeWrites(await intra.tail.read(), [], interval)).toBeUndefined();

	const escape = executionTrace();
	escape.image("/tools/go");
	escape.finish(escape.begin(258, 0x1021, [-100, 0, 0o755], ["/tmp/go-build-3"]), 0);
	escape.finish(escape.begin(257, 0x1021, [-100, 0, 0o102 | 0o1000], ["/tmp/go-build-3/pkg.tmp"]), 3, 101, 82, 0x8000);
	escape.finish(escape.begin(82, 0x211, [], ["/tmp/go-build-3/pkg.tmp", "/tmp/escaped.a"]), 0);
	escape.finish(escape.begin(263, 0x1021, [-100, 0, 0], ["/tmp/escaped.a"]), 0);
	escape.finish(escape.begin(263, 0x1021, [-100, 0, 0x200], ["/tmp/go-build-3"]), 0);
	escape.exit();
	expect(await observer.findEphemeralSubtreeWrites(await escape.tail.read(), [])).toBeUndefined();
});

test("findEphemeralSubtreeWrites accepts POSIX link/unlink and unlinked-fd ftruncate on exclusively created files, and merges ephemeral absence conservatively", async () => {
	// glibc sem_open / Python multiprocessing pattern: O_CREAT|O_EXCL -> link(src, dst) -> unlink(src) -> unlink(dst)
	// plus O_CREAT|O_EXCL -> unlink -> ftruncate(fd) on the unlinked inode.
	const sem = executionTrace();
	sem.image("/tools/python");
	sem.finish(sem.begin(257, 0x1021, [-100, 0, 0o302], ["/dev/shm/sem.tmp"]), 3, 101, 91, 0x8000);
	sem.finish(sem.begin(86, 0x211, [], ["/dev/shm/sem.tmp", "/dev/shm/sem.dst"]), 0);
	sem.finish(sem.begin(263, 0x1021, [-100, 0, 0], ["/dev/shm/sem.tmp"]), 0);
	sem.finish(sem.begin(263, 0x1021, [-100, 0, 0], ["/dev/shm/sem.dst"]), 0);
	sem.finish(sem.begin(257, 0x1021, [-100, 0, 0o302], ["/dev/shm/pym-1"]), 4, 101, 92, 0x8000);
	sem.finish(sem.begin(263, 0x1021, [-100, 0, 0], ["/dev/shm/pym-1"]), 0);
	sem.finish(sem.begin(77, 0x1001, [4, 4096], [], 92), 0, 101, 92, 0x8000);
	sem.exit();
	expect(await observer.findEphemeralSubtreeWrites(await sem.tail.read(), [])).toEqual(
		new Set(["/dev/shm/sem.tmp", "/dev/shm/sem.dst", "/dev/shm/pym-1"]),
	);

	// Linking a pre-existing (uncreated) source must still be rejected.
	const badLink = executionTrace();
	badLink.image("/tools/python");
	badLink.finish(badLink.begin(86, 0x211, [], ["/dev/shm/preexisting", "/dev/shm/dst"]), 0);
	badLink.finish(badLink.begin(263, 0x1021, [-100, 0, 0], ["/dev/shm/dst"]), 0);
	badLink.exit();
	expect(await observer.findEphemeralSubtreeWrites(await badLink.tail.read(), [])).toBeUndefined();

	const eph = { kind: "absence" as const, path: "/tmp/x", ephemeral: true as const };
	const nonEph = { kind: "absence" as const, path: "/tmp/x" };
	expect(mergeDynamicDependency(eph, eph)).toEqual(eph);
	expect(mergeDynamicDependency(eph, nonEph)).toEqual(nonEph);
	expect(mergeDynamicDependency(nonEph, eph)).toEqual(nonEph);
});

test("uses the kernel order and returned length for writes through output aliases", async () => {
	const { frame, tail, begin, finish, image, exit } = executionTrace();
	image("/tools/emit");
	for (const [socket, fd, bytes] of [[21, 7, "one"], [23, 2, "two"], [21, 1, "three"]] as const) {
		const key = begin(20, 0x1001, [fd], [], socket); frame(21, key, Buffer.from(bytes)); finish(key, bytes.length);
	}
	exit();
	const result = await observeExecution(tail, "/tools/emit", "/work", { captureOutput: true, outputEndpoints: ["socket:[21]", "socket:[23]"] });
	expect(result.complete).toBe(true);
	const delivered = await consumeObservedProcess("/tools/emit", result);
	expect(delivered).toMatchObject({ published: true, served: true });
	expect(delivered.output?.map(({ fd, data }) => [fd, data.toString()])).toEqual([[1, "one"], [2, "two"], [1, "three"]]);
});

test.for(["quota", "orphan", "truncated"])("consumes a fragmented exit then rejects all observations after %s", async (fault) => {
	const { image, exit, frame, frames, source, tail } = executionTrace();
	image("/child");
	exit();
	const packet = frames.pop()!;
	frames.push(packet.subarray(0, 9), packet.subarray(9, 49), packet.subarray(49));
	await withSpeculativeConfig(resolveSpeculativeConfig({ processReuse: { maxTraceRecords: fault === "quota" ? 2 : 4 } }), async () => {
		const observe = () => observeExecution(tail, "/child", "/work");
		const whole = await observe();
		expect(whole).toMatchObject({ complete: true, tracedProcesses: 1 });
		expect(await consumeObservedProcess("/child", whole)).toMatchObject({ published: true, served: true });
		if (fault === "quota") exit();
		else {
			frame(20, 9, Buffer.alloc(0));
			if (fault === "truncated") frames.push(frames.pop()!.subarray(0, 47));
		}
		const diagnostic = fault === "quota" ? "execution_record_limit"
			: fault === "orphan" ? "no matching entry" : "truncated execution record";
		const consume = async () => consumeObservedProcess("/child", await observe());
		await expect(consume()).rejects.toThrow(diagnostic);
		expect(source.journal).toHaveLength(0);
		expect(() => source.read()).toThrow(diagnostic);
		await expect(consume()).rejects.toThrow(diagnostic);
	});
});

test("keeps file admission and change detection after a digest is cached", async () => {
	const input = path.join(await directories.create(), "input");
	await writeFile(input, "original");
	const bytes = await captureStableFile(input, 1024, true, { digest: false });
	expect(bytes.content?.toString()).toBe("original");
	expect(cachedCapture(bytes.stat, input)).toBeUndefined();
	await expect.poll(() => settledFilesystemStat(bytes.stat, Date.now(), input), { timeout: 10000 }).toBe(true);
	const captured = await captureStableFile(input, 1024);
	expect(await captureFileDigest(input)).toMatchObject({
		hash: captured.hash,
		shared: true,
	});
	if (process.platform === "linux") {
		const alias = `${input}-alias`;
		await symlink(input, alias);
		await expect(captureFileDigest(alias)).rejects.toThrow("not_regular_file");
		expect(await hashExecutableFile(alias)).toBe(`sha256:${captured.hash}`);
	}
	await writeFile(input, "modified");
	expect((await captureFileDigest(input)).hash).toBe(sha256Digest("modified").slice("sha256:".length));
	await expect(captureFileDigest(input, 7)).rejects.toThrow("file_too_large");
	await expect(captureFileDigest(input, 1024, AbortSignal.abort(new Error("cancelled")))).rejects.toThrow(
		"cancelled",
	);
});

async function publishOutput(
	store: ProvenanceCertificateStore, registry: ProcessHandoffRegistry, text: string, suffix = "",
) {
	const data = await store.artifacts.put(text);
	const journal = [{ kind: "output" as const, sequence: 0, fd: 1 as const, data }];
	if (suffix) journal.push({ ...journal[0]!, sequence: 1, data: await store.artifacts.put(suffix) });
	const certificate = sealProcessCertificate({
		...PROCESS_CERTIFICATE,
		prototype: { ...PROCESS_CERTIFICATE.prototype, argvDigest: sha256Digest(text + suffix) },
		result: { ...PROCESS_CERTIFICATE.result, journal },
	});
	const scope = { sessionID: "s1", turnID: "t1" };
	const key = certificate.weakKey;
	const work = await registry.acquire({
		key, scope, lookup: async () => undefined,
		producer: { executablePath: certificate.prototype.executablePath, lease: new ComputationLease() },
	});
	if (work.kind !== "work") throw new Error("expected a new producer");
	expect(
		await registry.admitCompleted({
			key,
			handoff: work.work,
			executablePath: certificate.prototype.executablePath,
			input: certificate,
			computation: new TimelineInterval(work.work.startedAt, performance.now()),
		}),
	).toBe(true);
	const planner = new ProcessReusePlanner({ store });
	return async (onValidate?: () => Promise<void>) => {
		const hit = await registry.acquire({
			key, scope, join: false,
			lookup: async (candidates, _excluded, artifacts) => {
				if (!candidates?.length) return;
				await onValidate?.();
				const plan = await planner.plan({
					weakKey: key, executablePath: certificate.prototype.executablePath,
					contract,
					live: { certificate: candidates, acceptedTaints: [], artifacts },
				});
				if (plan.kind === "completed_replay") return plan;
			},
		});
		if (hit.kind !== "hit" || !hit.producer) throw new Error("expected a validated live handoff");
		const event = hit.plan.certificate.result.journal[0];
		if (event?.kind !== "output") throw new Error("expected a buffered output");
		return { owner: hit.producer.lease, output: hit.plan.artifacts.read(event.data), settle: hit.settle };
	};
}

test("a sealed dirty handoff stays readable across flush without keeping a separate writer queue", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	const planner = new ProcessReusePlanner({ store });
	const { weakKey, prototype: { executablePath } } = await store.withPublication(async () => {
		const data = await store.artifacts.put("output");
		const certificate = sealProcessCertificate({
			...PROCESS_CERTIFICATE,
			result: { ...PROCESS_CERTIFICATE.result, journal: [{ kind: "output", sequence: 0, fd: 1, data }] },
		});
		expect(
			await registry.admitCompleted({
				key: certificate.weakKey,
				executablePath: certificate.prototype.executablePath,
				input: certificate,
				sealed: certificate,
				computation: new TimelineInterval(0, 1),
				persist: true,
			}),
		).toBe(true);
		return certificate;
	}, true, registry.residentArtifacts);
	const lookup = async () => {
		const hit = await registry.acquire({
			key: weakKey,
			join: false,
			lookup: async (candidates, excluded, artifacts, includeStore) => {
				const plan = await planner.plan({
					weakKey,
					executablePath,
					contract,
					excludedCertificates: excluded,
					...(candidates?.length ? { live: { certificate: candidates, acceptedTaints: [], artifacts } } : {}),
					includeStore,
				});
				if (plan.kind === "completed_replay") return plan;
			},
		});
		if (hit.kind !== "hit") throw new Error("publication gap");
		return hit;
	};
	const resume = Promise.withResolvers<void>(), written = Promise.withResolvers<void>();
	const persist = registry.flushDirty(
		async (entries, signal) => {
			const saved = await store.putBatch(entries, signal).finally(written.resolve);
			await resume.promise;
			return saved;
		},
		() => true,
	);
	const during = await Promise.race([written.promise, persist]).then(lookup).finally(resume.resolve);
	await persist;
	for (const hit of [during, await lookup()]) {
		const event = hit.plan.certificate.result.journal[0]!;
		if (event.kind !== "output") throw new Error("missing output");
		expect(hit.plan.artifacts.read(event.data).toString()).toBe("output");
		hit.settle?.(true);
		await hit.plan.artifacts.dispose();
	}
});
test("overlapping process results share bytes while keeping independent claims", async () => {
	const text = "shared", suffix = "+";
	await using store = disposable(new ProvenanceCertificateStore(await directories.create(), {
		maxBytes: Buffer.byteLength(text + suffix),
	}));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	const publish = (tail?: string) => store.withPublication(
		() => publishOutput(store, registry, text, tail), true, registry.residentArtifacts,
	);
	const first = await publish();
	const second = await publish(suffix);
	const a = await first();
	expect(a.output.toString()).toBe(text);
	a.settle?.(true);
	const b = await second();
	expect(b.owner).not.toBe(a.owner);
	expect(b.output.toString()).toBe(text);
	b.settle?.(true);
});
test("whole process ownership keeps sink commit exclusive and recovers on recoverable failure", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	const sink = path.join(await directories.create(), "stdout");
	await writeFile(sink, "");
	const consume = await publishOutput(store, registry, "42");
	const { owner, output, settle } = await consume();
	await expect(
		owner.claimCommit(async () => {
			throw effectCommitFailure(new Error("stale"), "recoverable");
		}),
	).rejects.toThrow();
	expect(await readFile(sink, "utf8")).toBe("");
	const result = Promise.withResolvers<void>();
	const apply = async () => {
		await result.promise;
		await appendFile(sink, output);
		return Number(output.toString());
	};
	const runs = [owner.claimCommit(apply), owner.claimCommit(apply)];
	await expect(owner.claimCommit(async () => 0)).rejects.toThrow("already claimed");
	result.resolve();
	expect(await Promise.all(runs)).toEqual([42, 42]);
	expect(await readFile(sink, "utf8")).toBe("42");
	expect(owner.wholeClaimed).toBe(true);
	settle?.(true);
});

test("a consumer with the inherited scheduling context finds its producer's persisted stdout", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	const planner = new ProcessReusePlanner({ store });
	const base = { cpus: "0", memoryNodes: "0" };
	for (const policy of [0x40000003, 0x40000000, 0x40000001, 0x40000002]) {
		const parent = { ...base, policy, priority: policy & 3 ? 10 : 0, nice: -5 };
		const prototype = { ...PROCESS_CERTIFICATE.prototype, argvDigest: sha256Digest(String(policy)),
			processContextDigest: digestObject(forkedProcessScheduling(parent)) };
		const data = await store.artifacts.put(String(policy));
		await planner.publishCompleted(sealProcessCertificate({ ...PROCESS_CERTIFICATE, prototype,
			result: { ...PROCESS_CERTIFICATE.result, journal: [{ sequence: 0, kind: "output", fd: 1, data }] } }));
		const effective = { ...base, policy: policy === 0x40000003 ? 3 : 0, priority: 0, nice: 0 };
		const consume = (state: typeof parent) => planner.plan({
			weakKey: processWeakKey({ ...prototype, processContextDigest: digestObject(state) }),
			executablePath: prototype.executablePath, contract,
		});
		expect(await consume(parent)).toMatchObject({ kind: "miss" });
		const plan = await consume(effective);
		if (plan.kind !== "completed_replay") throw new Error("inherited scheduling context did not match");
		await using artifacts = disposable(plan.artifacts);
		expect(artifacts.read(data).toString()).toBe(String(policy));
	}
});

test("observed scheduler requests determine which process results can be published", async () => {
	for (const [nr, targetPid, result, lock, scheduling, childPid, expected] of [
		[143, 0, 0, 0, { policy: 0, priority: 0 }, 101, ["clock", "random"]],
		[145, 0, 3, -1, { policy: 3, priority: 0 }, 101, ["clock", "random"]],
		[145, 0, 3, -1, { policy: 0, priority: 0 }, 101, ["clock", "random", "unsupported_syscall"]],
		[143, 0, 0, -1, { policy: 0, priority: 0 }, 101, ["clock", "random", "unsupported_syscall"]],
		[145, 0, 0, -1, undefined, 101, ["clock", "random", "unsupported_syscall"]],
		[145, 999, -3, -1, { policy: 0, priority: 0 }, 101, ["clock", "ipc", "pid_observation", "random"]],
		[145, 0, 3, -1, { policy: 0x40000003, priority: 0 }, 102, ["clock", "random"]],
		[145, 0, 0, -1, { policy: 0x40000003, priority: 0 }, 102, ["clock", "random", "unsupported_syscall"]],
	] as const) {
		const { tail, begin, finish, image, forkChild, exit } = executionTrace();
		image("/usr/bin/python3", 101);
		if (childPid !== 101) forkChild(childPid, 900);
		finish(begin(nr, 0, [targetPid, 0, 0, 0, 0, 0], [], 0, childPid), result, childPid, 0, 0, lock);
		if (childPid !== 101) exit(childPid);
		exit(101);
		const observed = await observeExecution(tail, "/usr/bin/python3", "/work", { scheduling });
		expect(observed.taints).toEqual([...expected]);
		const replayable = expected.every((taint) => taint === "clock" || taint === "random");
		expect(await consumeObservedProcess("/usr/bin/python3", observed)).toMatchObject({ published: replayable, served: replayable });
	}
});

test("a consumer can deliver verified output when a competing handoff fills the cache during validation", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	registry.configure(1);
	const consumeA = await publishOutput(store, registry, "first");
	const lookup = gated();
	const acquiringA = consumeA(lookup.wait);
	await lookup.entered;
	await publishOutput(store, registry, "second");
	lookup.release();
	const hitA = await acquiringA;
	expect(hitA.output.toString()).toBe("first");
	hitA.settle?.(true);
});

test("multi-key planner lookup shares dependency observations and fails fast across stale certificates", async () => {
	const root = await directories.create();
	const shared = path.join(root, "shared.txt");
	const other = path.join(root, "other.txt");
	await writeFile(shared, "v1");
	await writeFile(other, "base");
	const v1Dep = (await captureFileDependency(shared, "/work/shared.txt")).dependency;
	const otherDep = (await captureFileDependency(other, "/work/other.txt")).dependency;
	await writeFile(shared, "v2");
	const v2Dep = (await captureFileDependency(shared, "/work/shared.txt")).dependency;
	await using store = disposable(new ProvenanceCertificateStore(path.join(root, "store")));
	const planner = new ProcessReusePlanner({ store });
	const out1 = await store.artifacts.put("old");
	const out2 = await store.artifacts.put("new");
	const exactProto = { ...PROCESS_CERTIFICATE.prototype, argvDigest: sha256Digest("exact") };
	const bytesProto = { ...PROCESS_CERTIFICATE.prototype, argvDigest: sha256Digest("bytes") };
	const staleExact = sealProcessCertificate({
		...PROCESS_CERTIFICATE, prototype: exactProto,
		dependencyCertificate: { complete: true, dependencies: [v1Dep, otherDep], taints: [] },
		result: { ...PROCESS_CERTIFICATE.result, journal: [{ kind: "output", sequence: 0, fd: 1, data: out1 }] },
	});
	const staleBytes = sealProcessCertificate({
		...PROCESS_CERTIFICATE, prototype: bytesProto,
		dependencyCertificate: { complete: true, dependencies: [v1Dep, otherDep], taints: [] },
		result: { ...PROCESS_CERTIFICATE.result, journal: [{ kind: "output", sequence: 0, fd: 1, data: out1 }] },
	});
	const freshBytes = sealProcessCertificate({
		...PROCESS_CERTIFICATE, prototype: bytesProto,
		dependencyCertificate: { complete: true, dependencies: [v2Dep, otherDep], taints: [] },
		result: { ...PROCESS_CERTIFICATE.result, journal: [{ kind: "output", sequence: 0, fd: 1, data: out2 }] },
	});
	await planner.publishCompleted(staleExact);
	await planner.publishCompleted(freshBytes);
	await planner.publishCompleted(staleBytes);
	const resolvePath = (p: string) => (p === "/work/shared.txt" ? shared : p === "/work/other.txt" ? other : undefined);
	const plan = await planner.plan({
		weakKey: staleExact.weakKey,
		weakKeys: [staleExact.weakKey, staleBytes.weakKey],
		executablePath: exactProto.executablePath,
		contract,
		validation: { resolvePath },
	});
	if (plan.kind !== "completed_replay") throw new Error("expected replay across shared lookup scope");
	await using artifacts = disposable(plan.artifacts);
	expect(plan.weakKey).toBe(freshBytes.weakKey);
	expect(artifacts.read(out2).toString()).toBe("new");
	// Shared observation cache must never re-read shared.txt across staleExact, staleBytes, and freshBytes.
	expect(plan.lookup.filesRead).toBeLessThanOrEqual(2);
});


test("sensitivePaths omits absent configured credential paths while preserving existing and explicit denied paths", async () => {
	const root = await directories.create();
	const existingCred = path.join(root, "existing-cred");
	const absentCred = path.join(root, "absent-cred");
	const explicitMissing = path.join(root, "explicit-missing");
	const storeRoot = path.join(root, "store");
	await writeFile(existingCred, "secret");
	const cfg = resolveSpeculativeConfig({
		processReuse: {
			sensitivePaths: [existingCred, absentCred],
		},
	});
	const denied = withSpeculativeConfig(cfg, () => sensitivePaths(storeRoot, [explicitMissing]));
	expect(denied).toContain(path.resolve(storeRoot));
	expect(denied).toContain(path.resolve(existingCred));
	expect(denied).toContain(path.resolve(explicitMissing));
	expect(denied).not.toContain(path.resolve(absentCred));
});

test("observeExecution marks stat on a parent directory after child mutation as afterWrite", async () => {
	const root = "/work/repo";
	const journal: any[] = [
		{
			pid: 42,
			name: "mkdirat",
			args: [-100n, 0n, 0o755n],
			result: 0,
			at: 1,
			operands: ["sub/target"],
			anchors: [],
			resolved: [],
			layout: 0,
			paths: ["/work/repo/sub/target"],
		},
		{
			pid: 42,
			name: "newfstatat",
			args: [-100n, 0n, 0n, 0n],
			result: 0,
			at: 2,
			operands: ["sub"],
			anchors: [],
			resolved: [],
			layout: 0,
			paths: ["/work/repo/sub"],
			stat: {
				digest: sha256Digest("post-mkdir-stat"),
				nonAtimeDigest: sha256Digest("post-mkdir-nonatime"),
				atimeNs: 200n,
				fields: ["mode", "uid", "gid", "size", "mtimeNs", "ctimeNs"],
			},
		},
	];
	const fakeTrace: any = {
		read: async () => ({ byPid: new Map([[42, journal]]), parents: new Map(), replaced: new Set() }),
	};
	const obs = await observeExecution(fakeTrace, "/bin/sh", root, {
		execution: { pid: 42, start: 0 },
	});
	const subMeta = obs.paths.find((entry) => entry.role === "metadata" && entry.path === "/work/repo/sub");
	expect(subMeta).toBeDefined();
	expect(subMeta && "afterWrite" in subMeta && subMeta.afterWrite).toBe(true);
});

test.skipIf(process.platform !== "linux")(
	"speculative bash resolves .. across mounted workspace boundary and validates parent stat after child mkdir",
	async () => {
		const fixture = await createLinuxProcessBenchmark("pi-dotdot-", "in_memory", {}, os.homedir());
		onTestFinished(() => fixture.dispose());
		await mkdir(path.join(fixture.workspace, "sub"), { recursive: true });
		await writeFile(path.join(fixture.workspace, "WORKSPACE_MARKER"), "ok");
		const cfg = resolveSpeculativeConfig({
			processReuse: {
				replayAcceptedTaints: [
					"clock",
					"random",
					"pid_observation",
					"descriptor_observation",
					"confinement_observation",
				],
			},
		});
		await withSpeculativeConfig(cfg, async () => {
			const { executionFingerprint } = await fixture.prepare();
			const runRaw = async (command: string, id: string) => {
				const args = { command };
				const action = PI_ACTION_SEMANTICS.buildKey("bash", args, fixture.workspace, "dotdot", {
					fingerprint: executionFingerprint,
					context: fixture.invocation(args),
				})!;
				return fixture.world.speculation.execute({
					cwd: fixture.workspace,
					tool: fixture.tool,
					toolName: "bash",
					args,
					action,
					callID: id,
					signal: new AbortController().signal,
					executionScope: { sessionID: "dotdot", turnID: id },
				});
			};
			const dotdot = await runRaw("stat ../WORKSPACE_MARKER 2>&1 || true", "dotdot-1");
			try {
				const out = JSON.stringify((dotdot as any).output);
				expect(out).toContain("No such file or directory");
				const v = await dotdot.validate!();
				expect(v.status, JSON.stringify(v)).toBe("valid");
			} finally {
				await dotdot.dispose();
			}
			const childDir = await runRaw("mkdir -p sub/out && stat sub >/dev/null", "dotdot-2");
			try {
				const v = await childDir.validate!();
				expect(v.status, JSON.stringify(v)).toBe("valid");
			} finally {
				await childDir.dispose();
			}
			const symAndLoopback = await runRaw(
				`ln -s WORKSPACE_MARKER marker_link && python3 -c 'import http.server, threading, urllib.request
class H(http.server.BaseHTTPRequestHandler):
  def do_GET(self): self.send_response(200); self.end_headers(); self.wfile.write(b"ok")
  def log_message(self, *a): pass
s = http.server.HTTPServer(("127.0.0.1", 0), H)
t = threading.Thread(target=s.handle_request); t.start()
assert urllib.request.urlopen(f"http://127.0.0.1:{s.server_port}/").read() == b"ok"
t.join()'`,
				"dotdot-3",
			);
			try {
				const v = await symAndLoopback.validate!();
				expect(v.status, JSON.stringify(v)).toBe("valid");
			} finally {
				await symAndLoopback.dispose();
			}
		});
	},
);

test("non-UTF-8 POSIX pathnames fail-closed per record without crashing trace decoding, and hermetic CLONE_NEWNET allows self-bound loopback only", async () => {
	// 1. Non-UTF-8 pathname marks only the affected process incomplete without aborting traceTail
	{
		const { frame, tail, begin, finish, image, forkChild, exit } = executionTrace();
		image("/tools/parent");
		forkChild(102, 41);
		image("/tools/clean", 102);
		finish(begin(257, 0x1021, [-100, 0, 0], ["/work/ok"], 0, 102), 3, 102, 50, 0x8000);
		exit(102);
		const badOpen = begin(257, 0x1021, [-100, 0, 0], []);
		frame(17, badOpen, Buffer.from([0x2f, 0x74, 0x6d, 0x70, 0x2f, 0xff, 0x00]));
		finish(badOpen, -2);
		exit();
		const parentObs = await observeExecution(tail, "/tools/parent", "/work");
		expect(parentObs.complete).toBe(false);
		expect(parentObs.incompleteReasons.some((r) => r.startsWith("non_utf8_pathname:"))).toBe(true);
		const childObs = await observeExecution(tail, "/tools/clean", "/work", { execution: { pid: 102, start: 0 } });
		expect(childObs.complete, childObs.incompleteReasons.join(",")).toBe(true);
	}
	// 2. Hermetic CLONE_NEWNET: self-bound loopback avoids network taint, unbound/external still taints network
	{
		const { frame, tail, begin, finish, image, exit } = executionTrace();
		image("/tools/server");
		const srv = begin(41, 1, [2, 1, 0], []);
		finish(srv, 6, 101, 41, 0xc000);
		const bind = begin(49, 0x1001, [6], [], 41);
		frame(22, bind, Buffer.from([2, 0, 0x1f, 0x90, 127, 0, 0, 1])); // 127.0.0.1:8080
		const bindRet = Buffer.alloc(64);
		bindRet.writeBigInt64LE(0n, 0);
		bindRet.writeInt32LE(-1, 56);
		bindRet.writeUInt32LE(8080, 60);
		frame(20, bind, bindRet);
		finish(begin(50, 0x1001, [6, 128], [], 41), 0); // listen
		const cli = begin(41, 1, [2, 1, 0], []);
		finish(cli, 7, 101, 42, 0xc000);
		const conn = begin(42, 0x1001, [7], [], 42);
		frame(22, conn, Buffer.from([2, 0, 0x1f, 0x90, 127, 0, 0, 1])); // 127.0.0.1:8080
		finish(conn, 0);
		exit();
		const obs = await observeExecution(tail, "/tools/server", "/work", { hermeticNetwork: true });
		expect(obs.taints).not.toContain("network");
		expect(obs.hermeticFixedPorts).toEqual([8080]);
	}
	{
		const { frame, tail, begin, finish, image, exit } = executionTrace();
		image("/tools/unbound");
		const cli = begin(41, 1, [2, 1, 0], []);
		finish(cli, 7, 101, 43, 0xc000);
		const conn = begin(42, 0x1001, [7], [], 43);
		frame(22, conn, Buffer.from([2, 0, 0x27, 0x0f, 127, 0, 0, 1])); // 127.0.0.1:9999 (never bound!)
		finish(conn, -115);
		exit();
		const obs = await observeExecution(tail, "/tools/unbound", "/work", { hermeticNetwork: true });
		expect(obs.taints).toContain("network");
	}
});

test.skipIf(process.platform !== "linux")(
	"kernel overlayfs tracks upperdir writes, reuses g++ across pipe->S_IFREG stdio with ephemeral /tmp cleanup, and preserves nested /tmp writes",
	async () => {
		const fixture = await createLinuxProcessBenchmark("pi-ovl-gxx-", "overlayfs", {}, os.homedir());
		// Creating the redirected log must leave the compiler's observed temporary directory unchanged.
		const logPath = path.join(fixture.root, "actor.log");
		const nestedTmpPath = path.join(os.tmpdir(), `pi-nested-tmp-${process.pid}-${Date.now()}.txt`);
		onTestFinished(async () => {
			await rm(nestedTmpPath, { force: true }).catch(() => {});
			await fixture.dispose();
		});
		await writeFile(
			path.join(fixture.workspace, "a.cc"),
			"#include <vector>\nint foo(int x) { std::vector<int> v(10, x); return (int)v.size() + x; }\n",
		);
		await writeFile(path.join(fixture.workspace, "b.cc"), "int bar(int x) { return x * 2; }\n");
		await writeFile(path.join(fixture.workspace, "Makefile"), "all: a.o b.o\n%.o: %.cc\n\tg++ -O2 -c $< -o $@\n");
		const cfg = resolveSpeculativeConfig({
			processReuse: {
				replayAcceptedTaints: [
					"clock",
					"random",
					"pid_observation",
					"descriptor_observation",
					"confinement_observation",
				],
			},
		});
		await withSpeculativeConfig(cfg, async () => {
			const { executionFingerprint } = await fixture.prepare();
			const runSpec = async (command: string, id: string) => {
				const args = { command };
				const action = PI_ACTION_SEMANTICS.buildKey("bash", args, fixture.workspace, "ovl-gxx", {
					fingerprint: executionFingerprint,
					context: fixture.invocation(args),
				})!;
				return fixture.world.speculation.execute({
					cwd: fixture.workspace,
					tool: fixture.tool,
					toolName: "bash",
					args,
					action,
					callID: id,
					signal: new AbortController().signal,
					executionScope: { sessionID: "ovl-gxx", turnID: id },
				});
			};
			// 1. Speculate `make -j2 | cat` under kernel overlayfs and verify workspace effects + cross-stdio >log reuse.
			const b1 = await runSpec("make -j2 | cat", "spec-make");
			try {
				expect(b1.effectFree).toBe(false);
				const v1 = await b1.validate!();
				expect(v1.status, JSON.stringify(v1)).toBe("valid");
			} finally {
				await b1.dispose();
			}
			await fixture.tool.execute("actor-make", { command: `make -j2 >${JSON.stringify(logPath)} 2>&1` });
			expect(fixture.backend.actorMetrics().hits).toBeGreaterThanOrEqual(1);
			expect(existsSync(path.join(fixture.workspace, "a.o"))).toBe(true);
			expect(existsSync(path.join(fixture.workspace, "b.o"))).toBe(true);
			await writeFile(
				path.join(fixture.workspace, "main.cc"),
				'#include <cstdio>\nint foo(int);\nint bar(int);\nint main(){ std::printf("%d,%d\\n", foo(5), bar(7)); return 0; }\n',
			);
			execFileSync("g++", [
				path.join(fixture.workspace, "a.o"),
				path.join(fixture.workspace, "b.o"),
				path.join(fixture.workspace, "main.cc"),
				"-o",
				path.join(fixture.workspace, "app"),
			]);
			expect(execFileSync(path.join(fixture.workspace, "app"), { encoding: "utf8" }).trim()).toBe("15,14");

			// 2. Nested child writing to /tmp while parent shell is active must preserve /tmp write in its journal.
			const pyCmd = `python3 -c 'open(${JSON.stringify(nestedTmpPath)}, "w").write("nested-ok")'`;
			const b2 = await runSpec(`${pyCmd} && true`, "spec-nested-tmp");
			try {
				const v2 = await b2.validate!();
				expect(v2.status, JSON.stringify(v2)).toBe("valid");
			} finally {
				await b2.dispose();
			}
			expect(existsSync(nestedTmpPath)).toBe(false);
			const hitsBefore = fixture.backend.actorMetrics().hits;
			await fixture.tool.execute("actor-nested-tmp", { command: `${pyCmd} && echo done` });
			expect(fixture.backend.actorMetrics().hits).toBeGreaterThan(hitsBefore);
			expect(await readFile(nestedTmpPath, "utf8")).toBe("nested-ok");

			// 3. An Actor pipeline child reading bash's pipe (e.g. `head`) must not poison future speculative pipelines via unadoptableWeakKeys.
			await fixture.tool.execute("actor-pipe", { command: "printf 'a\\nb\\n' | head -5" });
			await fixture.backend.flushActorPublications();
			const unadoptReasons: string[] = [];
			const pipeArgs = { command: "printf 'c\\nd\\n' | head -5" };
			const pipeAction = PI_ACTION_SEMANTICS.buildKey("bash", pipeArgs, fixture.workspace, "ovl-gxx", {
				fingerprint: executionFingerprint,
				context: fixture.invocation(pipeArgs),
			})!;
			const b3 = await fixture.world.speculation.execute({
				cwd: fixture.workspace,
				tool: fixture.tool,
				toolName: "bash",
				args: pipeArgs,
				action: pipeAction,
				callID: "spec-pipe",
				signal: new AbortController().signal,
				executionScope: { sessionID: "ovl-gxx", turnID: "spec-pipe" },
				onUnadoptable: (reason: string) => unadoptReasons.push(reason),
			});
			try {
				const v3 = await b3.validate!();
				expect(unadoptReasons).toEqual([]);
				expect(v3.status, JSON.stringify(v3)).toBe("valid");
			} finally {
				await b3.dispose();
			}

			// 4. Traversing /tmp (without listing /tmp) must remain valid even if an unrelated host /tmp file is created concurrently.
			const hostNoise = path.join(os.tmpdir(), `pi-host-tmp-noise-${process.pid}-${Date.now()}.txt`);
			const tmpTarget = path.join(os.tmpdir(), `pi-spec-tmp-probe-${process.pid}-${Date.now()}.txt`);
			await writeFile(tmpTarget, "tmp-input", "utf8");
			try {
				const noiseTimer = setTimeout(() => {
					void writeFile(hostNoise, "concurrent-noise", "utf8").catch(() => undefined);
				}, 50);
				const b4 = await runSpec(`sleep 0.15 && cat ${JSON.stringify(tmpTarget)}`, "spec-tmp-traversal");
				clearTimeout(noiseTimer);
				try {
					const v4 = await b4.validate!();
					expect(v4.status, JSON.stringify(v4)).toBe("valid");
				} finally {
					await b4.dispose();
				}
			} finally {
				await rm(hostNoise, { force: true }).catch(() => undefined);
				await rm(tmpTarget, { force: true }).catch(() => undefined);
			}

			// 5. Unified workspace continuity proof validates untouched workspace reads with zero re-reads and catches instant mutations.
			const b5 = await runSpec("cat a.cc", "spec-ws-sealed-valid");
			try {
				const v5 = await b5.validate!();
				expect(v5.status, JSON.stringify(v5)).toBe("valid");
				expect(v5.metrics.filesRead).toBe(0);
			} finally {
				await b5.dispose();
			}
			const b6 = await runSpec("cat a.cc", "spec-ws-sealed-stale");
			try {
				await writeFile(path.join(fixture.workspace, "a.cc"), "int foo(int x){ return x * 4; }\n");
				const v6 = await b6.validate!();
				expect(v6.status, JSON.stringify(v6)).toBe("stale");
			} finally {
				await b6.dispose();
			}

			// 6. Repeated direct-host subcomputation hits reuse CompiledSealPlan without re-reading inputs, and invalidate on mutation.
			const textOf = (res: { readonly content: readonly { readonly type: string; readonly text?: string }[] }) =>
				res.content.map((c) => c.text ?? "").join("");
			await fixture.tool.execute("actor-cseal-warm", { command: "cat a.cc && echo warm" });
			await fixture.backend.flushActorPublications();
			const hits1 = fixture.backend.actorMetrics().hits;
			const r1 = await fixture.tool.execute("actor-cseal-hit1", { command: "cat a.cc && echo hit1" });
			expect(textOf(r1)).toContain("x * 4");
			expect(fixture.backend.actorMetrics().hits).toBeGreaterThan(hits1);
			const hits2 = fixture.backend.actorMetrics().hits;
			const filesBefore2 = fixture.backend.actorMetrics().validationFilesRead;
			const r2 = await fixture.tool.execute("actor-cseal-hit2", { command: "cat a.cc && echo hit2" });
			expect(textOf(r2)).toContain("x * 4");
			expect(fixture.backend.actorMetrics().hits).toBeGreaterThan(hits2);
			expect(fixture.backend.actorMetrics().validationFilesRead).toBe(filesBefore2);
			await writeFile(path.join(fixture.workspace, "a.cc"), "int foo(int x){ return x * 5; }\n");
			const r3 = await fixture.tool.execute("actor-cseal-mutated", { command: "cat a.cc && echo hit3" });
			expect(textOf(r3)).toContain("x * 5");
		});
	},
);

test("a consumer declining an incompatible input version can run without withdrawing the producer", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, store.limits.maxBytes));
	const { weakKey: key, prototype: { executablePath } } = PROCESS_CERTIFICATE;
	const scope = { sessionID: "same", turnID: "turn" };
	const producer = () => ({ executablePath, lease: new ComputationLease() });
	const source = registry.begin({ key, scope }, producer());
	const decision = Promise.withResolvers<() => void>();
	registry.observeRunning(key, source, async wait => {
		decision.resolve(wait!.decline);
		return true;
	});
	const pending = registry.acquire({ key, scope, producer: producer(), lookup: async () => undefined });
	(await decision.promise)();
	const fresh = await pending;
	if (fresh.kind !== "work") throw new Error("incompatible wait prevented independent production");
	expect(fresh.work).not.toBe(source);
	registry.withdraw(fresh.work);
	expect(
		await registry.admitCompleted({
			key,
			handoff: source,
			executablePath: PROCESS_CERTIFICATE.prototype.executablePath,
			input: PROCESS_CERTIFICATE,
			computation: new TimelineInterval(source.startedAt, performance.now()),
		}),
	).toBe(true);
	const compatible = await registry.acquire({
		key, scope, lookup: async candidates => candidates?.length ? { certificate: candidates[0]! } : undefined,
	});
	if (compatible.kind !== "hit") throw new Error("consumer withdrew another producer");
	expect(compatible.producer).toBe(source);
	compatible.settle?.(true);
});
test.each(["history lookup", "execution admission"])("a peer arriving during %s is discovered before reserving work", async stage => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	const { weakKey: key, prototype: { executablePath } } = PROCESS_CERTIFICATE;
	const scope = { sessionID: "same", turnID: "turn" };
	const commandKey = "pending";
	const owner = new ComputationLease();
	let started = false;
	const start = () => {
		if (started) throw new Error("publication lost");
		started = true;
		const work = registry.begin({ key, scope }, {
			executablePath, commandKey, lease: owner,
			advance: () =>
				registry.admitCompleted({
					key,
					handoff: work,
					executablePath,
					input: PROCESS_CERTIFICATE,
					computation: new TimelineInterval(work.startedAt, performance.now()),
				}),
		});
	};
	const hit = await registry.acquire({
		key, scope, producer: { executablePath, commandKey, lease: new ComputationLease() },
		lookup: async (live) => {
			if (live?.length) return { certificate: live[0]! };
			if (stage === "history lookup") start();
		},
		acquireExecution: async () => {
			if (stage === "history lookup") throw new Error("a cache hit requested capacity");
			start();
		},
	});
	if (hit.kind !== "hit") throw new Error("duplicate execution");
	expect(hit.joined).toBe(true);
	expect(hit.producer?.lease).toBe(owner);
	hit.settle?.(true);
});

test("retireCommand wakes in-flight waiters and stops joining unstable commands without affecting other commands", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	const scope = { sessionID: "s1", turnID: "t1" };
	const flakyKey = sha256Digest("flaky-key");
	const otherKey = sha256Digest("other-key");
	const flakyCmd = "/bin/tool\0flaky";
	const otherCmd = "/bin/tool\0other";
	// Publish a completed certificate for an unrelated command under the same executable.
	const otherData = await store.artifacts.put("other-ok");
	const otherCert = sealProcessCertificate({
		...PROCESS_CERTIFICATE,
		prototype: { ...PROCESS_CERTIFICATE.prototype, executablePath: "/bin/tool", argvDigest: sha256Digest("other") },
		result: { ...PROCESS_CERTIFICATE.result, journal: [{ kind: "output", sequence: 0, fd: 1, data: otherData }] },
	});
	expect(
		await registry.admitCompleted({
			key: otherKey,
			executablePath: "/bin/tool",
			commandKey: otherCmd,
			scope,
			input: otherCert,
			computation: { startedAt: 0, completedAt: 1 },
			sealed: otherCert,
		}),
	).toBe(true);
	const request = () => ({
		key: flakyKey, scope, lookup: async () => undefined,
		producer: { lease: new ComputationLease(), executablePath: "/bin/tool", commandKey: flakyCmd },
	});
	for (const delivered of [false, true]) {
		const producer = await registry.acquire(request());
		if (producer.kind !== "work") throw new Error("expected initial producer work");
		const joined = Promise.withResolvers<void>();
		registry.observeRunning(flakyKey, producer.work, async () => {
			joined.resolve();
			return true;
		});
		const owner = new AbortController();
		let stable = true;
		const waiter = registry.acquire({
			...request(), signal: owner.signal, join: () => stable,
			onRetryAfterDelivery: () => owner.abort(),
		});
		await joined.promise;
		if (delivered) {
			registry.delivered(producer.work);
			expect(registry.complete(flakyKey, producer.work)).toBe(true);
			await expect(waiter).rejects.toMatchObject({ name: "AbortError" });
			expect(owner.signal.aborted).toBe(true);
			expect(registry.mayHaveCommand(flakyCmd, "/bin/tool")).toBe(false);
		} else {
			stable = false;
			registry.retireCommand(flakyCmd);
			const acquired = await waiter;
			expect(acquired.kind).toBe("work");
			expect(registry.complete(flakyKey, producer.work)).toBe(true);
			if (acquired.kind === "work") expect(registry.complete(flakyKey, acquired.work)).toBe(true);
		}
	}
	// Unrelated command under the same executable remains intact in memory.
	expect(registry.mayHaveCommand(otherCmd, "/bin/tool", true)).toBe(true);
	// A subsequent caller with stable=false proceeds directly to work without waiting on a running producer.
	const prodC = await registry.acquire({ ...request(), join: false });
	if (prodC.kind !== "work") throw new Error("expected producer C");
	const directD = await registry.acquire({ ...request(), join: false });
	expect(directD.kind).toBe("work");
	expect(directD.joined).toBe(false);
	expect(registry.complete(flakyKey, prodC.work)).toBe(true);
	if (directD.kind === "work") expect(registry.complete(flakyKey, directD.work)).toBe(true);
});

test("handoff registry rejects same-owner self-joins and cross-owner wait-for cycles without deadlocking", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	const scope = { sessionID: "s-cycle", turnID: "t1" };
	const keyA = sha256Digest("cycle-key-a");
	const keyB = sha256Digest("cycle-key-b");
	const cmdA = "/bin/tool\0cmdA";
	const ownerA = new ComputationLease();
	const ownerB = new ComputationLease();

	// 1. Same-owner waiterLease (without producer) must skip its own in-flight handoff.
	const runningA = registry.begin(
		{ key: keyA, scope },
		{ lease: ownerA, executablePath: "/bin/tool", commandKey: cmdA },
	);
	const selfRead = await registry.acquire({
		key: keyA,
		commandKey: cmdA,
		scope,
		join: true,
		waiterLease: ownerA,
		lookup: async () => undefined,
	});
	expect(selfRead.kind).toBe("miss");
	expect(selfRead.joined).toBe(false);
	registry.withdraw(runningA);

	// 2. Cross-owner cycle: A owns keyA, B owns keyB; A waits on keyB; B attempting keyA must break the cycle.
	const workA = registry.begin({ key: keyA, scope }, { lease: ownerA, executablePath: "/bin/tool", commandKey: cmdA });
	const workB = registry.begin({ key: keyB, scope }, { lease: ownerB, executablePath: "/bin/tool", commandKey: "/bin/tool\0cmdB" });
	const aWaitingOnB = Promise.withResolvers<void>();
	registry.observeRunning(keyB, workB, async () => {
		aWaitingOnB.resolve();
		return true;
	});
	const waitAbort = new AbortController();
	const aAcquiresB = registry.acquire({
		key: keyB,
		scope,
		signal: waitAbort.signal,
		lookup: async () => undefined,
		producer: { lease: ownerA, executablePath: "/bin/tool", commandKey: "/bin/tool\0cmdB" },
	});
	await aWaitingOnB.promise;

	// Owner B now requests keyA (owned by A, which is currently waiting on B): must immediately reserve/miss without deadlocking.
	const bAcquiresA = await registry.acquire({
		key: keyA,
		scope,
		lookup: async () => undefined,
		producer: { lease: ownerB, executablePath: "/bin/tool", commandKey: cmdA },
	});
	expect(bAcquiresA.kind).toBe("work");
	expect(bAcquiresA.joined).toBe(false);
	if (bAcquiresA.kind === "work") registry.withdraw(bAcquiresA.work);

	// Once A stops waiting on B, wait edge is cleaned up and B can wait on A normally.
	waitAbort.abort();
	await aAcquiresB;
	const bJoinedA = Promise.withResolvers<void>();
	registry.observeRunning(keyA, workA, async () => {
		bJoinedA.resolve();
		return true;
	});
	const bRetry = registry.acquire({
		key: keyA,
		scope,
		lookup: async () => undefined,
		producer: { lease: ownerB, executablePath: "/bin/tool", commandKey: cmdA },
	});
	await bJoinedA.promise;
	registry.withdraw(workA);
	const bResult = await bRetry;
	expect(bResult.kind).toBe("work");
	expect(bResult.joined).toBe(true);
	if (bResult.kind === "work") registry.withdraw(bResult.work);
	registry.withdraw(workB);
});

test.skipIf(process.platform !== "linux")(
	"conflicting exit status disables top-level replay and invalidates existing plans for that commandKey only",
	async () => {
		const fixture = await createLinuxProcessBenchmark("pi-unstable-cmd-", "overlayfs", {}, os.homedir());
		onTestFinished(async () => {
			await fixture.dispose();
		});
		const cfg = resolveSpeculativeConfig({
			processReuse: {
				persistCompletedCertificates: true,
				replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation", "confinement_observation"],
			},
		});
		await withSpeculativeConfig(cfg, async () => {
			await fixture.prepare();
			const stableArgs = { command: "echo stable-ok" };
			const flakyArgs = { command: "echo flaky-ok" };
			const internal = fixture.backend as unknown as {
				recordObservedStability: (
					commandKey: string,
					prototype: (typeof PROCESS_CERTIFICATE)["prototype"],
					weakKey: string,
					cert: typeof PROCESS_CERTIFICATE & { weakKey: string; id: string },
				) => boolean;
				plan: (
					keys: { weakKeys: readonly string[]; executablePath: string; commandKey: string },
					consumer: { projection: { toPhysical: (p: string) => string; sourceRoot: string } },
				) => Promise<
					| {
							certificate: typeof PROCESS_CERTIFICATE & { weakKey: string; id: string };
							validate: () => boolean;
							artifacts: { dispose: () => Promise<void> };
					  }
					| undefined
				>;
			};
			const recorded: Array<{
				commandKey: string;
				prototype: (typeof PROCESS_CERTIFICATE)["prototype"];
				weakKey: string;
				cert: typeof PROCESS_CERTIFICATE & { weakKey: string; id: string };
			}> = [];
			const origRecord = internal.recordObservedStability.bind(internal);
			const spy = vi.spyOn(internal, "recordObservedStability").mockImplementation((commandKey, prototype, weakKey, cert) => {
				recorded.push({ commandKey, prototype, weakKey, cert });
				return origRecord(commandKey, prototype, weakKey, cert);
			});
			// Prime both commands into L1 and L2 via real actor execution.
			await fixture.tool.execute("actor-stable-1", stableArgs);
			await fixture.backend.flushActorPublications();
			const stableEntry = recorded.find(
				(entry) => entry.cert.result.exit.kind === "code" && entry.cert.result.exit.code === 0,
			);
			expect(stableEntry).toBeDefined();
			const stableRecordedCount = recorded.length;
			await fixture.tool.execute("actor-flaky-1", flakyArgs);
			await fixture.backend.flushActorPublications();
			spy.mockRestore();
			const flakyEntry = recorded.slice(stableRecordedCount).find(
				(entry) => entry.cert.result.exit.kind === "code" && entry.cert.result.exit.code === 0,
			);
			expect(flakyEntry).toBeDefined();
			const { commandKey: flakyCmdKey, cert: flakyCert } = flakyEntry!;
			const beforeStableHits = fixture.backend.actorMetrics().wholeCommandHits;
			await fixture.tool.execute("actor-stable-2", stableArgs);
			expect(fixture.backend.actorMetrics().wholeCommandHits).toBe(beforeStableHits + 1);
			// Verify flakyArgs hits before conflict, and capture an already-planned replay's validate() gate.
			const beforeFlakyHits = fixture.backend.actorMetrics().wholeCommandHits;
			await fixture.tool.execute("actor-flaky-2", flakyArgs);
			expect(fixture.backend.actorMetrics().wholeCommandHits).toBe(beforeFlakyHits + 1);
			const prePlan = await internal.plan(
				{ weakKeys: [flakyCert.weakKey], executablePath: flakyCert.prototype.executablePath, commandKey: flakyCmdKey },
				{ projection: { toPhysical: (p: string) => p, sourceRoot: fixture.workspace } },
			);
			expect(prePlan).toBeDefined();
			expect(prePlan!.validate()).toBe(true);
			try {
				// Record conflicting exit code for the exact same weakKey + dependencyCertificate.
				const conflicting = {
					...flakyCert,
					result: { ...flakyCert.result, exit: { kind: "code" as const, code: 1 } },
				};
				expect(internal.recordObservedStability(flakyCmdKey, flakyEntry!.prototype, flakyEntry!.weakKey, conflicting)).toBe(false);
				// Already-planned replay must now fail final validate().
				expect(prePlan!.validate()).toBe(false);
			} finally {
				await prePlan!.artifacts.dispose();
			}
			// Subsequent plan() and top-level completedReplayExecutor must NOT reuse the old L1/L2 certificate.
			const postPlan = await internal.plan(
				{ weakKeys: [flakyCert.weakKey], executablePath: flakyCert.prototype.executablePath, commandKey: flakyCmdKey },
				{ projection: { toPhysical: (p: string) => p, sourceRoot: fixture.workspace } },
			);
			expect(postPlan).toBeUndefined();
			const hitsAfterConflict = fixture.backend.actorMetrics().wholeCommandHits;
			const missesAfterConflict = fixture.backend.actorMetrics().wholeCommandMisses;
			await fixture.tool.execute("actor-flaky-3", flakyArgs);
			expect(fixture.backend.actorMetrics().wholeCommandHits).toBe(hitsAfterConflict);
			expect(fixture.backend.actorMetrics().wholeCommandMisses).toBeGreaterThan(missesAfterConflict);
			// Unrelated command under the same executable (/bin/bash) must STILL hit cleanly!
			const stableHitsAfter = fixture.backend.actorMetrics().wholeCommandHits;
			await fixture.tool.execute("actor-stable-3", stableArgs);
			expect(fixture.backend.actorMetrics().wholeCommandHits).toBe(stableHitsAfter + 1);
			// Persistent store must have revoked the conflicting certificate (and projections) across backend rebuilds,
			// while keeping unrelated stable commands intact.
			await fixture.backend.flushActorPublications();
			const reopenedStore = disposable(new ProvenanceCertificateStore(fixture.storeRoot));
			try {
				expect(await reopenedStore.findByWeakKey(flakyCert.weakKey, flakyCert.prototype.executablePath)).toEqual([]);
				expect(
					(await reopenedStore.findByWeakKey(stableEntry!.cert.weakKey, stableEntry!.cert.prototype.executablePath)).length,
				).toBeGreaterThan(0);
			} finally {
				await reopenedStore[Symbol.asyncDispose]();
			}
		});
	},
);

test.skipIf(process.platform !== "linux")(
	"execution domain isolates /dev/shm with MAP_SHARED futex proof, replays multiprocessing.Lock + SharedMemory, and preserves leftover /dev/shm writes",
	async () => {
		const fixture = await createLinuxProcessBenchmark("pi-shm-parity-", "overlayfs", {}, os.homedir());
		const leftoverPath = `/dev/shm/pi-shm-leftover-${process.pid}-${Date.now()}`;
		onTestFinished(async () => {
			await rm(leftoverPath, { force: true }).catch(() => {});
			await fixture.dispose();
		});
		const cfg = resolveSpeculativeConfig({
			processReuse: {
				replayAcceptedTaints: [
					"clock",
					"random",
					"pid_observation",
					"descriptor_observation",
					"confinement_observation",
				],
			},
		});
		await withSpeculativeConfig(cfg, async () => {
			const { executionFingerprint } = await fixture.prepare();
			const runSpec = async (command: string, id: string) => {
				const args = { command };
				const action = PI_ACTION_SEMANTICS.buildKey("bash", args, fixture.workspace, "shm-parity", {
					fingerprint: executionFingerprint,
					context: fixture.invocation(args),
				})!;
				return fixture.world.speculation.execute({
					cwd: fixture.workspace,
					tool: fixture.tool,
					toolName: "bash",
					args,
					action,
					callID: id,
					signal: new AbortController().signal,
					executionScope: { sessionID: "shm-parity", turnID: id },
				});
			};
			// 1. Ephemeral /dev/shm semaphore + SharedMemory must succeed in sandbox (exit 0, no futex taint) and replay on Actor.
			const shmScript = [
				"import multiprocessing as mp",
				"from multiprocessing import shared_memory",
				"lk = mp.Lock()",
				"with lk:",
				"    s = shared_memory.SharedMemory(create=True, size=64)",
				"    s.buf[:6] = b\"shm-ok\"",
				"    out = bytes(s.buf[:6]).decode()",
				"    s.close()",
				"    s.unlink()",
				"print(out)",
			].join("\n");
			const shmCmd = `python3 -c '${shmScript}'`;
			const b1 = await runSpec(shmCmd, "spec-shm-ephemeral");
			try {
				const v1 = await b1.validate!();
				expect(v1.status, JSON.stringify(v1)).toBe("valid");
				expect(b1.output ? textOutput(b1.output.result).trim() : "").toBe("shm-ok");
			} finally {
				await b1.dispose();
			}
			const wholeHitsBefore = fixture.backend.actorMetrics().wholeCommandHits;
			const actorOut = await fixture.tool.execute("actor-shm-ephemeral", { command: shmCmd });
			expect(textOutput(actorOut)).toContain("shm-ok");
			expect(
				fixture.backend.actorMetrics().wholeCommandHits,
				JSON.stringify({ specReuse: b1.executionMetrics.reuse, actorMetrics: fixture.backend.actorMetrics() }),
			).toBeGreaterThan(wholeHitsBefore);
			expect(b1.executionMetrics.reuse?.wholeCommandPublished).toBeGreaterThanOrEqual(1);

			// 2. Leftover /dev/shm write must stay isolated before adoption and commit cleanly on replay (never dropped).
			const leftoverCmd = `python3 -c 'open(${JSON.stringify(leftoverPath)}, "w").write("leftover-shm")'`;
			const b2 = await runSpec(`${leftoverCmd} && true`, "spec-shm-leftover");
			try {
				const v2 = await b2.validate!();
				expect(v2.status, JSON.stringify(v2)).toBe("valid");
			} finally {
				await b2.dispose();
			}
			expect(existsSync(leftoverPath)).toBe(false);
			const hitsBeforeLeftover = fixture.backend.actorMetrics().hits;
			await fixture.tool.execute("actor-shm-leftover", { command: `${leftoverCmd} && echo done` });
			expect(fixture.backend.actorMetrics().hits).toBeGreaterThan(hitsBeforeLeftover);
			expect(await readFile(leftoverPath, "utf8")).toBe("leftover-shm");
		});
	},
);

test.skipIf(process.platform !== "linux")(
	"overlayfs ancestor copy-up and ENOENT create-path parent absence validate soundly and reject host interference",
	async () => {
		const fixture = await createLinuxProcessBenchmark("pi-ovl-enoent-", "overlayfs", {}, os.homedir());
		const extRoot = await mkdtemp(path.join(os.homedir(), ".pi-ovl-ancestor-test-"));
		const subDir = path.join(extRoot, "sub");
		await mkdir(subDir, { recursive: true });
		// Settle host directory timestamps before session start.
		await new Promise((r) => setTimeout(r, 30));
		onTestFinished(async () => {
			await rm(extRoot, { recursive: true, force: true }).catch(() => {});
			await fixture.dispose();
		});
		const cfg = resolveSpeculativeConfig({
			processReuse: {
				replayAcceptedTaints: [
					"clock",
					"random",
					"pid_observation",
					"descriptor_observation",
					"confinement_observation",
				],
			},
		});
		await withSpeculativeConfig(cfg, async () => {
			const { executionFingerprint } = await fixture.prepare();
			const runSpec = async (command: string, id: string) => {
				const args = { command };
				const action = PI_ACTION_SEMANTICS.buildKey("bash", args, fixture.workspace, "ovl-enoent", {
					fingerprint: executionFingerprint,
					context: fixture.invocation(args),
				})!;
				return fixture.world.speculation.execute({
					cwd: fixture.workspace,
					tool: fixture.tool,
					toolName: "bash",
					args,
					action,
					callID: id,
					signal: new AbortController().signal,
					executionScope: { sessionID: "ovl-enoent", turnID: id },
				});
			};

			// 1. Deep write copies up extRoot on OverlayFS; stat(extRoot) before and after must validate cleanly,
			//    and mutating extRoot on the host must invalidate adoption.
			const deepScript = [
				"import os",
				`root = ${JSON.stringify(extRoot)}`,
				`leaf = ${JSON.stringify(path.join(subDir, "item.txt"))}`,
				"s1 = os.stat(root)",
				'open(leaf, "w").write("deep-ok")',
				"s2 = os.stat(root)",
				'print("deep", s1.st_mode == s2.st_mode)',
			].join("\n");
			const deepCmd = `python3 -c '${deepScript}'`;
			const b1 = await runSpec(deepCmd, "spec-ovl-ancestor");
			try {
				const v1 = await b1.validate!();
				expect(v1.status, JSON.stringify(v1)).toBe("valid");
				expect(b1.output ? textOutput(b1.output.result).trim() : "").toBe("deep True");
				// Mutate extRoot directly on host: validation must now reject!
				await writeFile(path.join(extRoot, "host-interference"), "x");
				const v1After = await b1.validate!();
				expect(v1After.status).not.toBe("valid");
			} finally {
				await b1.dispose();
			}

			// 2. Optimistic O_CREAT|O_EXCL in a missing parent directory fails with ENOENT, then mkdir + create succeeds.
			//    Must validate while missingDir is absent on host, and reject if missingDir is created on host.
			const missingDir = path.join(extRoot, "newbucket");
			const createScript = [
				"import errno, os",
				`d = ${JSON.stringify(missingDir)}`,
				'p1 = os.path.join(d, "tmp_obj_first")',
				"try:",
				"    fd = os.open(p1, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)",
				"    os.close(fd)",
				'    print("created-directly")',
				"except OSError as e:",
				"    assert e.errno == errno.ENOENT",
				"    os.mkdir(d)",
				'    p2 = os.path.join(d, "final_obj")',
				"    fd = os.open(p2, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)",
				'    os.write(fd, b"obj-ok")',
				"    os.close(fd)",
				'    print("created-after-mkdir")',
			].join("\n");
			const createCmd = `python3 -c '${createScript}'`;
			const b2 = await runSpec(createCmd, "spec-enoent-create");
			try {
				const v2 = await b2.validate!();
				expect(v2.status, JSON.stringify(v2)).toBe("valid");
				expect(b2.output ? textOutput(b2.output.result).trim() : "").toBe("created-after-mkdir");
				// If the missing parent directory appears on host before replay, validation MUST reject (soundness!).
				await mkdir(missingDir, { recursive: true });
				const v2After = await b2.validate!();
				expect(v2After.status).not.toBe("valid");
			} finally {
				await b2.dispose();
			}
		});
	},
);

test("EvidenceTree shares sibling subtrees across single-file diffs, persists compactly, and refcounts resident bytes", async () => {
	const root = await directories.create();
	const storeDir = await directories.create();
	const dirA = path.join(root, "pkgA");
	const dirB = path.join(root, "pkgB");
	await mkdir(dirA, { recursive: true });
	await mkdir(dirB, { recursive: true });
	const depsA: DynamicDependency[] = [];
	for (let i = 0; i < 6; i++) {
		const fA = path.join(dirA, `a${i}.txt`);
		const fB = path.join(dirB, `b${i}.txt`);
		await writeFile(fA, `A-${i}`);
		await writeFile(fB, `B-${i}`);
		depsA.push((await captureFileDependency(fA, fA)).dependency);
		depsA.push((await captureFileDependency(fB, fB)).dependency);
	}
	// Mutate 1 file in pkgA; pkgB subtree must keep identical content-addressed node IDs.
	const changedFile = path.join(dirA, "a0.txt");
	await writeFile(changedFile, "A-0-updated");
	const updatedDep = (await captureFileDependency(changedFile, changedFile)).dependency;
	const depsB = depsA.map((dep) => (dep.kind === "file" && dep.path === changedFile ? updatedDep : dep));
	const tree1 = createEvidenceTree(depsA)!;
	const tree2 = createEvidenceTree(depsB)!;
	expect(tree1.id).not.toBe(tree2.id);
	const nodes1 = new Map(collectEvidenceNodes(tree1).map((n) => [n.id, n]));
	const nodes2 = new Map(collectEvidenceNodes(tree2).map((n) => [n.id, n]));
	const sharedIds = [...nodes1.keys()].filter((id) => nodes2.has(id));
	expect(sharedIds.length).toBeGreaterThan(0);
	// Compositional merge of tree1 + tree2's pkgB subtree must preserve canonical tree1.id.
	const pkgBNodeId = sharedIds.find((id) => nodes2.get(id)!.own.some((d) => d.path.startsWith(dirB)));
	expect(pkgBNodeId).toBeDefined();
	expect(mergeEvidenceTrees(tree1, nodes2.get(pkgBNodeId!))).toBe(tree1);

	// Persist both certificates and confirm cold hydration restores exact EvidenceTree without flat re-expansion.
	await using store = disposable(new ProvenanceCertificateStore(storeDir));
	const cert1 = sealProcessCertificate({
		...PROCESS_CERTIFICATE,
		prototype: { ...PROCESS_CERTIFICATE.prototype, argvDigest: digestObject(["tree-test", "1"]) },
		dependencyCertificate: { complete: true, tree: tree1, taints: [] },
	});
	const cert2 = sealProcessCertificate({
		...PROCESS_CERTIFICATE,
		prototype: { ...PROCESS_CERTIFICATE.prototype, argvDigest: digestObject(["tree-test", "2"]) },
		dependencyCertificate: { complete: true, tree: tree2, taints: [] },
	});
	await store.put(cert1);
	await store.put(cert2);
	const hydrated: string[] = [];
	for await (const c of store.candidatesByWeakKey(cert2.weakKey, cert2.prototype.executablePath)) {
		hydrated.push(c.dependencyCertificate.tree?.id ?? "");
	}
	expect(hydrated).toContain(tree2.id);

	// Refcounted resident accounting: admitting two certs sharing sibling nodes charges shared nodes once.
	const registry = new ProcessHandoffRegistry(store, 4 * 1024 * 1024);
	try {
		const c1 = new TimelineInterval(0, 1);
		const ok1 = await registry.admitCompleted({
			key: cert1.weakKey, executablePath: cert1.prototype.executablePath,
			commandKey: "cmd1", input: cert1, sealed: cert1, computation: c1, persist: true,
		});
		expect(ok1).toBe(true);
		const sharedBytes = sharedIds.reduce((sum, id) => sum + nodes1.get(id)!.ownBytes, 0);
		const afterOne = (registry as unknown as { retainedBytes: number }).retainedBytes;
		const ok2 = await registry.admitCompleted({
			key: cert2.weakKey, executablePath: cert2.prototype.executablePath,
			commandKey: "cmd2", input: cert2, sealed: cert2, computation: c1, persist: true,
		});
		expect(ok2).toBe(true);
		const afterTwo = (registry as unknown as { retainedBytes: number }).retainedBytes;
		expect(afterTwo).toBeLessThan(afterOne * 2);
		expect(afterOne + afterOne - afterTwo).toBeGreaterThanOrEqual(sharedBytes - 64);

		// O(depth) subtree validation cache: validating tree2 caches pkgB, and mutating a0.txt does not drop pkgB validation.
		const cache = createSharedValidationCache();
		let ver = 1n;
		const vOk = await validateDynamicDependencyCertificate(cert2.dependencyCertificate, {
			sharedCache: cache, cacheVersion: () => ver, cacheChanges: () => ({ version: ver, objects: new Set() }),
		});
		expect(vOk.status).toBe("valid");
		expect(cache.validatedNodes.has(tree2.id)).toBe(true);
		expect(cache.validatedNodes.has(pkgBNodeId!)).toBe(true);
	} finally {
		await registry.dispose();
	}
});

test.skipIf(process.platform !== "linux")(
	"completed speculative child survives parent retirement and sandbox disposal to hit Actor",
	async () => {
		const fixture = await createLinuxProcessBenchmark("pi-detach-spec-", "overlayfs", {}, os.homedir());
		onTestFinished(async () => fixture.dispose());
		await writeFile(path.join(fixture.workspace, "input.txt"), "detached-spec-input\n");
		const cfg = resolveSpeculativeConfig({
			processReuse: {
				replayAcceptedTaints: [
					"clock",
					"random",
					"pid_observation",
					"descriptor_observation",
					"confinement_observation",
				],
			},
		});
		await withSpeculativeConfig(cfg, async () => {
			const { executionFingerprint } = await fixture.prepare();
			const runSpec = (command: string, id: string, signal: AbortSignal) => {
				const args = { command };
				const action = PI_ACTION_SEMANTICS.buildKey("bash", args, fixture.workspace, "detach-spec", {
					fingerprint: executionFingerprint,
					context: fixture.invocation(args),
				})!;
				return fixture.world.speculation.execute({
					cwd: fixture.workspace,
					tool: fixture.tool,
					toolName: "bash",
					args,
					action,
					callID: id,
					signal,
					executionScope: { sessionID: "detach-spec", turnID: id },
				});
			};
			// 1. Child publishes independently while parent shell is still sleeping, then parent aborts and disposes.
			const childCmd1 = `python3 -c 'import pathlib; print("SPEC1:" + pathlib.Path("input.txt").read_text().strip())'`;
			const c1 = new AbortController();
			const pubBefore = fixture.backend.metrics().published;
			const specRun1 = runSpec(`${childCmd1} && sleep 30`, "spec-retire-mid", c1.signal);
			const deadline = Date.now() + 10_000;
			while (fixture.backend.metrics().published <= pubBefore && Date.now() < deadline) {
				await new Promise((r) => setTimeout(r, 25));
			}
			expect(fixture.backend.metrics().published).toBeGreaterThan(pubBefore);
			c1.abort(new Error("parent_retired_mid_command"));
			const settled1 = await specRun1.catch((err) => err);
			if (settled1 && typeof settled1 === "object" && "dispose" in settled1 && typeof settled1.dispose === "function") {
				await settled1.dispose();
			}
			await fixture.backend.flushActorPublications();
			const hitsBefore1 = fixture.backend.actorMetrics().hits;
			const actorOut1 = await fixture.tool.execute("actor-after-retire", { command: `${childCmd1} && echo ok` });
			expect(textOutput(actorOut1)).toContain("SPEC1:detached-spec-input");
			expect(fixture.backend.actorMetrics().hits).toBeGreaterThan(hitsBefore1);

			// 2. Parent crashes immediately after child exits and disposes sandbox; detached Stage 2 still publishes.
			const childCmd2 = `python3 -c 'import pathlib; print("SPEC2:" + pathlib.Path("input.txt").read_text().strip().upper())'`;
			const b2 = await runSpec(`${childCmd2} && kill -9 $$`, "spec-crash-after-child", new AbortController().signal).catch(() => undefined);
			if (b2) await b2.dispose();
			await fixture.backend.flushActorPublications();
			const hitsBefore2 = fixture.backend.actorMetrics().hits;
			const actorOut2 = await fixture.tool.execute("actor-after-crash", { command: `${childCmd2} && echo ok` });
			expect(textOutput(actorOut2)).toContain("SPEC2:DETACHED-SPEC-INPUT");
			expect(fixture.backend.actorMetrics().hits).toBeGreaterThan(hitsBefore2);
		});
	},
);

test.skipIf(process.platform !== "linux")(
	"Actor mid-command abort preserves already-exited child and background daemon does not block return",
	async () => {
		const fixture = await createLinuxProcessBenchmark("pi-detach-actor-", "overlayfs", {}, os.homedir());
		onTestFinished(async () => fixture.dispose());
		await writeFile(path.join(fixture.workspace, "data.txt"), "detached-actor-input\n");
		const readyMarker = path.join(fixture.root, "actor-child-done");
		const cfg = resolveSpeculativeConfig({
			processReuse: {
				replayAcceptedTaints: [
					"clock",
					"random",
					"pid_observation",
					"descriptor_observation",
					"confinement_observation",
				],
			},
		});
		await withSpeculativeConfig(cfg, async () => {
			await fixture.prepare();
			const childCmd = `python3 -c 'import pathlib; print("ACTOR:" + pathlib.Path("data.txt").read_text().strip())'`;
			const controller = new AbortController();
			const first = fixture.tool.execute(
				"actor-abort-mid",
				{ command: `${childCmd} && touch ${JSON.stringify(readyMarker)} && sleep 30` },
				controller.signal,
			);
			const deadline = Date.now() + 10_000;
			while (!existsSync(readyMarker) && Date.now() < deadline) await new Promise((r) => setTimeout(r, 25));
			expect(existsSync(readyMarker)).toBe(true);
			controller.abort(new Error("actor_aborted_mid_command"));
			await first.catch(() => undefined);
			await fixture.backend.flushActorPublications();
			const hitsBefore = fixture.backend.actorMetrics().hits;
			const second = await fixture.tool.execute("actor-reuse-after-abort", { command: `${childCmd} && echo ok` });
			expect(textOutput(second)).toContain("ACTOR:detached-actor-input");
			expect(fixture.backend.actorMetrics().hits).toBeGreaterThan(hitsBefore);

			// Background daemon must receive C\n on shell exit and never block Actor command return.
			const started = performance.now();
			const bgOut = await fixture.tool.execute("actor-bg-daemon", {
				command: `nohup sleep 3 </dev/null >/dev/null 2>&1 & echo BG_DONE`,
			});
			const elapsedMs = performance.now() - started;
			expect(textOutput(bgOut)).toContain("BG_DONE");
			expect(elapsedMs).toBeLessThan(2000);
		});
	},
);

test("delivered handoffs are visible cross-turn, joinable on boost, and ignored while still running", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	const turn1 = { sessionID: "s-deliv", turnID: "t1" };
	const turn2 = { sessionID: "s-deliv", turnID: "t2" };
	const key = sha256Digest("delivered-cross-turn-key");
	const cmdKey = "/bin/tool\0delivered";
	const cert = sealProcessCertificate({ ...PROCESS_CERTIFICATE });
	const producerLease = new ComputationLease();
	let producerBoosted = false;
	const stopBoostTrack = producerLease.onBoost((b) => { if (b) producerBoosted = true; });
	const work = registry.begin(
		{ key, scope: turn1 },
		{ executablePath: "/bin/tool", commandKey: cmdKey, lease: producerLease },
	);
	expect(registry.mayHaveExecutable("/bin/tool", true)).toBe(false);
	expect(registry.mayHaveAnyKey([key], true)).toBe(false);
	expect(registry.mayHaveCommand(cmdKey, "/bin/tool", true)).toBe(false);
	const skipped = await registry.acquire({
		key, scope: turn2, join: "delivered", lookup: async () => undefined,
	});
	expect(skipped.kind).toBe("miss");
	expect(skipped.joined).toBe(false);

	registry.delivered(work);
	expect(registry.mayHaveExecutable("/bin/tool", true)).toBe(true);
	expect(registry.mayHaveAnyKey([key], true)).toBe(true);
	expect(registry.mayHaveCommand(cmdKey, "/bin/tool", true)).toBe(true);
	expect(registry.completedFilter().executables.has("/bin/tool")).toBe(true);

	const consumerLease = new ComputationLease();
	const releaseBoost = consumerLease.retain({ boosted: true });
	const crossTurnWaiter = registry.acquire({
		key, scope: turn2, waiterLease: consumerLease, join: "delivered",
		lookup: async (live) => live?.length
			? { certificate: live[0]!, source: "live" as const }
			: undefined,
	});
	await new Promise((r) => setImmediate(r));
	expect(producerBoosted).toBe(true);
	expect(await registry.admitCompleted({
		key, handoff: work, executablePath: "/bin/tool", commandKey: cmdKey,
		lease: producerLease, scope: turn1, input: cert, sealed: cert,
		computation: new TimelineInterval(0, 50),
	})).toBe(true);
	const hit = await crossTurnWaiter;
	expect(hit.kind).toBe("hit");
	expect(hit.joined).toBe(true);
	if (hit.kind === "hit") hit.settle?.(true);
	releaseBoost();
	stopBoostTrack();

	// Circular-deadlock regression: foreground consumer joining a delivered handoff parked on waitForForegroundIdle
	// must wake and promote work.demand immediately, while boosting producerLease directly (branch adoption) must not.
	const key2 = sha256Digest("delivered-root-deadlock-key");
	const branchLease = new ComputationLease();
	const work2 = registry.begin(
		{ key: key2, scope: turn1 },
		{ executablePath: "/bin/tool", commandKey: "/bin/tool\0root", lease: branchLease },
	);
	registry.delivered(work2);
	const releaseBranchBoost = branchLease.retain({ boosted: true });
	expect(work2.demand.activeConsumers).toBe(0);
	expect(work2.demand.isBoosted).toBe(false);
	releaseBranchBoost();

	let publisherWoke = false;
	let promotedDuringPublish = false;
	const fgHit = await withForegroundPriority(async () => {
		const publisher = runDetachedBackground(() =>
			withPromotablePriority(async (setBoosted) => {
				const stop = work2.demand.onBoost(setBoosted);
				try {
					const wake = new AbortController();
					const stopDemand = work2.demand.onDemand(() => wake.abort());
					try {
						await waitForForegroundIdle(undefined, wake.signal);
					} finally {
						stopDemand();
					}
					publisherWoke = true;
					promotedDuringPublish = isForegroundPriority();
					await registry.admitCompleted({
						key: key2, handoff: work2, executablePath: "/bin/tool", commandKey: "/bin/tool\0root",
						lease: branchLease, scope: turn1, input: cert, sealed: cert,
						computation: new TimelineInterval(0, 50),
					});
				} finally {
					stop();
				}
			}),
		);
		await new Promise((r) => setImmediate(r));
		expect(publisherWoke).toBe(false);
		const hit = await registry.acquire({
			key: key2, scope: turn2, join: "delivered",
			lookup: async (live) => live?.length ? { certificate: live[0]!, source: "live" as const } : undefined,
		});
		await publisher;
		return hit;
	});
	expect(publisherWoke).toBe(true);
	expect(fgHit.kind).toBe("hit");
	expect(fgHit.joined).toBe(true);
	expect(promotedDuringPublish).toBe(true);
	if (fgHit.kind === "hit") fgHit.settle?.(true);
});

test.skipIf(process.platform !== "linux")(
	"foreground actor child immediately joins and promotes an exited Native sibling parked on background sealing",
	async () => {
		const fixture = await createLinuxProcessBenchmark("pi-fg-native-join-", "overlayfs", {}, os.homedir());
		onTestFinished(async () => fixture.dispose());
		await writeFile(path.join(fixture.workspace, "seed.txt"), "fg-native-seed\n");
		const cfg = resolveSpeculativeConfig({
			processReuse: {
				replayAcceptedTaints: [
					"clock",
					"random",
					"pid_observation",
					"descriptor_observation",
					"confinement_observation",
				],
			},
		});
		await withSpeculativeConfig(cfg, async () => {
			await fixture.prepare();
			const childCmd = `python3 -B -c 'import pathlib; print("FGJOIN:" + pathlib.Path("seed.txt").read_text().strip())'`;
			await withForegroundPriority(async () => {
				const out1 = await fixture.backend.observeBindings(
					{ sessionID: "fg-native", turnID: "t1" },
					() => fixture.tool.execute("fg-native-1", { command: `${childCmd} && echo ONE` }),
					() => {},
				);
				expect(textOutput(out1)).toContain("FGJOIN:fg-native-seed");
				// Stay in foreground priority so childStage2 remains parked at yieldPublication while cold resolve completes.
				await new Promise((r) => setTimeout(r, 150));
				expect(fixture.backend.metrics().published).toBe(0);
				const out2 = await fixture.backend.observeBindings(
					{ sessionID: "fg-native", turnID: "t2" },
					() => fixture.tool.execute("fg-native-2", { command: `${childCmd} && echo TWO` }),
					() => {},
				);
				expect(textOutput(out2)).toContain("FGJOIN:fg-native-seed");
			});
			const m = fixture.backend.actorMetrics();
			expect(m.hits).toBeGreaterThanOrEqual(1);
			expect(m.joinedHits).toBeGreaterThanOrEqual(1);
		});
	},
);

test.skipIf(process.platform !== "linux")(
	"FilesystemReadView.fromBaseline enforces Linux VFS ENOTDIR, trailing slash, symlink/ELOOP, excludes, and verify()",
	async () => {
		const root = await directories.create();
		await mkdir(path.join(root, "sub"), { recursive: true });
		await mkdir(path.join(root, ".git"), { recursive: true });
		await writeFile(path.join(root, "file.txt"), "hello-baseline");
		await writeFile(path.join(root, "sub", "nested.txt"), "nested");
		await writeFile(path.join(root, ".git", "HEAD"), "ref: refs/heads/main\n");
		await symlink("sub", path.join(root, "link-dir"));
		await symlink("file.txt", path.join(root, "link-file"));
		await symlink("no-such-target", path.join(root, "link-dangling"));
		await symlink("loop-b", path.join(root, "loop-a"));
		await symlink("loop-a", path.join(root, "loop-b"));

		const stats = new Map<string, BigIntStats>();
		const links = new Map<string, string>([
			["link-dir", "sub"],
			["link-file", "file.txt"],
			["link-dangling", "no-such-target"],
			["loop-a", "loop-b"],
			["loop-b", "loop-a"],
		]);
		for (const rel of ["", "sub", "file.txt", "sub/nested.txt", "link-dir", "link-file", "link-dangling", "loop-a", "loop-b"]) {
			stats.set(rel, lstatSync(rel ? path.join(root, rel) : root, { bigint: true }));
		}
		let clean = true;
		await using fallback = FilesystemReadView.ambient();
		await using view = FilesystemReadView.fromBaseline({
			root,
			excludes: [".git"],
			statRel: (rel) => stats.get(rel),
			readlinkRel: (rel) => links.get(rel),
			readdirRel: () => undefined,
			isClean: () => clean,
			fallback,
		});

		// 1. Genuine ENOENT returns empty lookup and validates absence.
		expect(view.statIfExistsSync(path.join(root, "absent.txt"))).toEqual({});
		expect(view.statIfExistsSync(path.join(root, "absent-dir", "child"))).toEqual({});
		const validAbs = await validateDynamicDependencyCertificate(
			{ complete: true, dependencies: [{ kind: "absence", path: path.join(root, "absent.txt") }], taints: [] },
			{ readView: () => view },
		);
		expect(validAbs.status).toBe("valid");

		// 2. ENOTDIR under regular file, trailing slash, and trailing /. must throw ENOTDIR and NEVER validate absence.
		for (const badPath of [
			path.join(root, "file.txt", "child"),
			`${path.join(root, "file.txt")}/`,
			`${path.join(root, "file.txt")}/.`,
			`${path.join(root, "file.txt")}/..`,
		]) {
			expect(() => view.statIfExistsSync(badPath, false)).toThrow(/ENOTDIR/);
		}
		const enotdirAbs = await validateDynamicDependencyCertificate(
			{ complete: true, dependencies: [{ kind: "absence", path: path.join(root, "file.txt", "child") }], taints: [] },
			{ readView: () => view },
		);
		expect(enotdirAbs.status).toBe("indeterminate");

		// 3. Symlink follow, nofollow, trailing slash on symlink-to-dir, dangling, and ELOOP.
		expect(view.statWithPathSync(path.join(root, "link-file"), false)?.stat.isSymbolicLink()).toBe(true);
		expect(view.statWithPathSync(path.join(root, "link-file"), true)?.stat.isFile()).toBe(true);
		expect(view.readlinkSync(path.join(root, "link-file"))).toBe("file.txt");
		expect(view.statWithPathSync(`${path.join(root, "link-dir")}/`, false)?.stat.isDirectory()).toBe(true);
		expect(view.statWithPathSync(path.join(root, "link-dangling"), false)?.stat.isSymbolicLink()).toBe(true);
		expect(view.statIfExistsSync(path.join(root, "link-dangling"), true)).toEqual({});
		expect(() => view.statIfExistsSync(path.join(root, "loop-a"), true)).toThrow(/ELOOP/);

		// 4. Excluded segment (.git) delegates to fallback rather than returning false ENOENT.
		const gitHead = view.statWithPathSync(path.join(root, ".git", "HEAD"), false);
		expect(gitHead?.stat.isFile()).toBe(true);

		// 5. Post-mutation verify() through function readView in withDependencyValidationScope throws FilesystemCaptureChangedError.
		await expect(
			withDependencyValidationScope({ readView: () => view }, async (validate) => {
				const res = await validate({
					complete: true,
					tree: createEvidenceTree([{ kind: "absence", path: path.join(root, "absent.txt") }]),
					taints: [],
				});
				expect(res.status).toBe("valid");
				clean = false;
				return res;
			}),
		).rejects.toThrow(FilesystemCaptureChangedError);
	},
);

test(
	"host-only certificates survive dirty workspace baseline and post-load verify rejections leak zero artifact leases",
	{ skip: process.platform !== "linux" },
	async () => {
		const wsRoot = await directories.create();
		const hostDir = await directories.create();
		const storeDir = await directories.create();
		const wsFile = path.join(wsRoot, "ws.txt");
		const hostFile = path.join(hostDir, "host.txt");
		await writeFile(wsFile, "ws-v1");
		await writeFile(hostFile, "host-v1");

		await using store = disposable(new ProvenanceCertificateStore(storeDir));
		const planner = new ProcessReusePlanner({ store });
		const outPayload = await store.artifacts.put(Buffer.from("replayed-output\n"));
		const wsDep = (await captureFileDependency(wsFile, wsFile, "input")).dependency;
		const hostDep = (await captureFileDependency(hostFile, hostFile, "input")).dependency;

		const hostCert = sealProcessCertificate({
			...PROCESS_CERTIFICATE,
			createdAt: 100,
			dependencyCertificate: { complete: true, dependencies: [hostDep], taints: [] },
			result: {
				replayProfile: "buffered_noninteractive",
				journal: [{ sequence: 0, kind: "output", fd: 1, data: outPayload }],
				exit: { kind: "code", code: 0 },
			},
		});
		const wsCert = sealProcessCertificate({
			...PROCESS_CERTIFICATE,
			createdAt: 200,
			dependencyCertificate: { complete: true, dependencies: [wsDep], taints: [] },
			result: {
				replayProfile: "buffered_noninteractive",
				journal: [{ sequence: 0, kind: "output", fd: 1, data: outPayload }],
				exit: { kind: "code", code: 0 },
			},
		});
		await planner.publishCompleted(hostCert);
		await planner.publishCompleted(wsCert);

		const wsStat = lstatSync(wsFile, { bigint: true });
		const wsRootStat = lstatSync(wsRoot, { bigint: true });
		const makeWsView = (isClean: () => boolean) =>
			FilesystemReadView.fromBaseline({
				root: wsRoot,
				excludes: [],
				statRel: (rel) => (rel === "" ? wsRootStat : rel === "ws.txt" ? wsStat : undefined),
				readlinkRel: () => undefined,
				readdirRel: () => undefined,
				readFileRel: async (rel) => (rel === "ws.txt" ? { hash: wsDep.contentDigest.slice(7), bytesRead: 5 } : undefined),
				isClean,
				fallback: FilesystemReadView.ambient(),
			});

		// 1. Host-only certificate hits even when workspace turns dirty during lookup (and after wsCert misses).
		let clean = true;
		await using wsView1 = makeWsView(() => clean);
		await writeFile(wsFile, "ws-v2");
		clean = false;
		const hit = await planner.plan({
			weakKey: hostCert.weakKey,
			executablePath: hostCert.prototype.executablePath,
			contract,
			validation: { readView: (p) => (p.startsWith(wsRoot) ? wsView1 : undefined) },
		});
		expect(hit.kind).toBe("completed_replay");
		if (hit.kind === "completed_replay") {
			expect(hit.certificate.id).toBe(hostCert.id);
			await hit.artifacts.dispose();
		}

		// 2. Three consecutive post-load verify() rejections (both function readView and borrowed readView) leak 0 artifact leases.
		await writeFile(wsFile, "ws-v1");
		const origLoad = store.loadArtifacts.bind(store);
		const readerSet = (store.artifacts as unknown as { readonly readers: ReadonlySet<unknown> }).readers;
		expect(readerSet.size).toBe(0);
		for (let round = 0; round < 3; round++) {
			let roundClean = true;
			await using roundView = makeWsView(() => roundClean);
			vi.spyOn(store, "loadArtifacts").mockImplementationOnce(async (...args) => {
				const loaded = await origLoad(...args);
				roundClean = false;
				return loaded;
			});
			const useBorrowed = round === 2;
			const missed = await planner.plan({
				weakKey: wsCert.weakKey,
				executablePath: wsCert.prototype.executablePath,
				excludedCertificates: new Set([hostCert.id]),
				contract,
				validation: {
					readView: useBorrowed ? roundView : (p) => (p.startsWith(wsRoot) ? roundView : undefined),
				},
			});
			expect(missed.kind).toBe("miss");
			expect(readerSet.size).toBe(0);
		}
	},
);

test("SessionWriteIndex uses single-transition spans without O(N^2) parent re-settling or O(children * writes) scans", async () => {
	const root = "/virtual-ws";
	const mkFile = (name: string) => ({
		kind: "file" as const, metadataDigest: sha256Digest(name), changeDigest: name, changeTimeMs: 1,
		mode: 0o644, size: 4, links: 1, object: `1:${name}`, modified: "1", ownership: "0:0:0",
	});
	const mkDir = (name: string) => ({
		kind: "directory" as const, entriesDigest: sha256Digest(name), metadataDigest: sha256Digest(name),
		changeDigest: name, changeTimeMs: 1, mode: 0o755, uid: 0, gid: 0,
	});
	const mkSym = (target: string) => ({
		kind: "symlink" as const, target, targetDigest: sha256Digest(target), changeDigest: target, changeTimeMs: 1,
	});
	const baseEntries = new Map<string, any>([
		["", mkDir("")],
		["dir", mkDir("dir")],
		["dirA", mkDir("dirA")],
		["other", mkDir("other")],
		["regular.txt", mkFile("regular.txt")],
		["dir/sym", mkSym("../other/target.txt")],
		["other/target.txt", mkFile("other/target.txt")],
	]);
	const snap = { root, entries: baseEntries, complete: true };
	const idx = new SessionWriteIndex({ sandboxRoot: root, sourceRoot: root, initialStructure: snap });

	// 1. Register 10,000 open historical writes + plain-file .tmp -> .o renames; close by child then re-close by parent (Defect #3 probe).
	const openHistWrites: Array<{ at: number; endAt: number; opened: boolean; pid: number; paths: string[]; followFinal?: boolean[]; naming?: "rename" | "symlink" | "link" }> = [];
	for (let i = 0; i < 5000; i++) {
		openHistWrites.push({ at: 100 + i, endAt: 100 + i, opened: false, pid: 1000 + (i % 16), paths: [`${root}/pkg_${i % 64}/f_${i}.tmp`, `${root}/pkg_${i % 64}/f_${i}.o`], followFinal: [false, false], naming: "rename" });
		openHistWrites.push({ at: 100 + i, endAt: 100 + i, opened: true, pid: 1000 + (i % 16), paths: [`${root}/pkg_${i % 64}/out_${i}.bin`], followFinal: [true] });
	}
	const histWriter: any = { id: "hist-1", order: 1, owner: "sess-a", startedAt: 100, endedAt: 6000, pids: [1000], written: ["pkg_0/out_0.bin"], traceSettled: true };
	idx.register(histWriter, openHistWrites);
	// Child settles all 5,000 opened writes at 5500, then parent re-settles all 10,000 at 6000 (must skip in O(N), never O(N^2)!).
	idx.closeOpenedWrites(openHistWrites, 100, 5500);
	const tReclose = performance.now();
	idx.closeOpenedWrites(openHistWrites, 100, 6000);
	expect(performance.now() - tReclose).toBeLessThan(100);

	// 2. 32 unrelated children query across full [100, 6000] window: 0 walkBothEndpoints & 0 collectIntervalNamingMutations calls.
	let walkCalls = 0;
	let namingCalls = 0;
	const emptyNaming = { symlinkMutated: new Set<string>(), dirRenamed: new Set<string>() };
	for (let c = 0; c < 32; c++) {
		const hit = await idx.hasWorkspaceInterference(new Set([`child-${c}`]), "sess-a", new Set([9000 + c]), 100, {
			from: 100,
			maxDeadline: 6000,
			pathDeadlines: new Map([[`unrelated/child_${c}.txt`, 6000]]),
			directoryDeadlines: new Map([[`unrelated_dir_${c}`, 6000]]),
			before: snap,
			after: snap,
			changedSymlinks: new Set(),
			ownWrites: [],
			ownNamingState: emptyNaming,
			walkBothEndpoints: () => { walkCalls++; return { unprovable: false, resolved: [] }; },
			collectIntervalNamingMutations: () => { namingCalls++; return emptyNaming; },
		});
		expect(hit).toBe(false);
	}
	expect(walkCalls).toBe(0);
	expect(namingCalls).toBe(0);

	// 3. Out-of-order narrowing: parent closes open write at 6000 first, child later narrows to 300 without re-sorting bucket.closed.
	const openWrite = { at: 200, endAt: 200, opened: true, pid: 2001, paths: [`${root}/hot.txt`], followFinal: [true] };
	const openWriter: any = { id: "open-1", order: 2, owner: "sess-a", startedAt: 200, endedAt: undefined, pids: [2001], traceSettled: true };
	idx.register(openWriter, [openWrite]);
	const checkHot = (from: number, until: number, byDir = false) => idx.hasWorkspaceInterference(new Set(["reader"]), "sess-a", new Set([9999]), from, {
		from, maxDeadline: until,
		pathDeadlines: byDir ? new Map() : new Map([["hot.txt", until]]),
		directoryDeadlines: byDir ? new Map([["", until]]) : new Map(),
		before: snap, after: snap, changedSymlinks: new Set(), ownWrites: [], ownNamingState: emptyNaming,
		walkBothEndpoints: () => ({ unprovable: false, resolved: [] }),
		collectIntervalNamingMutations: () => emptyNaming,
	});
	expect(await checkHot(500, 600, false)).toBe(true);
	idx.closeOpenedWrites([openWrite], 190, 6000); // parent closes first at 6000
	expect(await checkHot(500, 600, false)).toBe(true);
	expect(await checkHot(6500, 6600, false)).toBe(false);
	idx.closeOpenedWrites([openWrite], 190, 300); // child narrows later to 300
	expect(await checkHot(500, 600, false)).toBe(false);
	expect(await checkHot(500, 600, true)).toBe(false);
	expect(await checkHot(250, 600, false)).toBe(true);
	expect(await checkHot(250, 600, true)).toBe(true);

	// 4. ENOTDIR file-prefix write (`regular.txt/sub`) conflicts with `regular.txt` and trailing slash routes through specialWs.
	const enotdirWriter: any = { id: "enotdir-1", order: 3, owner: "sess-a", startedAt: 400, endedAt: 450, pids: [2002], written: ["regular.txt/sub"], traceSettled: true };
	idx.register(enotdirWriter, [
		{ at: 420, endAt: 420, opened: false, pid: 2002, paths: [`${root}/regular.txt/sub`], followFinal: [true] },
		{ at: 430, endAt: 430, opened: false, pid: 2002, paths: [`${root}/slash-dir/`], followFinal: [true] },
	]);
	expect(await idx.hasWorkspaceInterference(new Set(["reader"]), "sess-a", new Set([9999]), 400, {
		from: 400, maxDeadline: 500, pathDeadlines: new Map([["regular.txt", 500]]), directoryDeadlines: new Map(),
		before: snap, after: snap, changedSymlinks: new Set(), ownWrites: [], ownNamingState: emptyNaming,
		walkBothEndpoints: () => ({ unprovable: false, resolved: [] }),
		collectIntervalNamingMutations: () => emptyNaming,
	})).toBe(true);
	let sawTrailingSlash = false;
	expect(await idx.hasWorkspaceInterference(new Set(["reader"]), "sess-a", new Set([9999]), 400, {
		from: 400, maxDeadline: 500, pathDeadlines: new Map([["slash-dir", 500]]), directoryDeadlines: new Map(),
		before: snap, after: snap, changedSymlinks: new Set(), ownWrites: [], ownNamingState: emptyNaming,
		walkBothEndpoints: (raw) => { if (raw === "slash-dir/") sawTrailingSlash = true; return { unprovable: false, resolved: [raw.replace(/\/$/, "")] }; },
		collectIntervalNamingMutations: () => emptyNaming,
	})).toBe(true);
	expect(sawTrailingSlash).toBe(true);

	// 5. Symlink followFinal precision: open("dir/sym", O_WRONLY) targets `other/target.txt`, NOT `dir` listing!
	const symWriter: any = { id: "sym-1", order: 4, owner: "sess-a", startedAt: 700, endedAt: 750, pids: [2003], written: ["dir/sym"], traceSettled: true };
	idx.register(symWriter, [{ at: 720, endAt: 720, opened: false, pid: 2003, paths: [`${root}/dir/sym`], followFinal: [true] }]);
	expect(await idx.hasWorkspaceInterference(new Set(["reader"]), "sess-a", new Set([9999]), 700, {
		from: 700, maxDeadline: 800, pathDeadlines: new Map(), directoryDeadlines: new Map([["dir", 800]]),
		before: snap, after: snap, changedSymlinks: new Set(), ownWrites: [], ownNamingState: emptyNaming,
		walkBothEndpoints: (raw, follow) => ({ unprovable: false, resolved: [raw === "dir/sym" && follow ? "other/target.txt" : raw] }),
		collectIntervalNamingMutations: () => emptyNaming,
	})).toBe(false);
	expect(await idx.hasWorkspaceInterference(new Set(["reader"]), "sess-a", new Set([9999]), 700, {
		from: 700, maxDeadline: 800, pathDeadlines: new Map(), directoryDeadlines: new Map([["other", 800]]),
		before: snap, after: snap, changedSymlinks: new Set(), ownWrites: [], ownNamingState: emptyNaming,
		walkBothEndpoints: (raw, follow) => ({ unprovable: false, resolved: [raw === "dir/sym" && follow ? "other/target.txt" : raw] }),
		collectIntervalNamingMutations: () => emptyNaming,
	})).toBe(true);

	// 6. Existing directory rename (`dirA` -> `dirB`) and excluded `.git` mixed rename trigger naming fixed-point.
	const dirRenameWriter: any = { id: "dirren-1", order: 5, owner: "sess-a", startedAt: 900, endedAt: 950, pids: [2004], written: ["dirA", "dirB"], traceSettled: true };
	idx.register(dirRenameWriter, [
		{ at: 920, endAt: 920, opened: false, pid: 2004, paths: [`${root}/dirA`, `${root}/dirB`], followFinal: [false, false], naming: "rename" },
		{ at: 960, endAt: 960, opened: false, pid: 2004, paths: [`${root}/.git/tmp`, `${root}/tracked.txt`], followFinal: [false, false], naming: "rename" },
	]);
	let dirRenameSeen = false;
	expect(await idx.hasWorkspaceInterference(new Set(["reader"]), "sess-a", new Set([9999]), 900, {
		from: 900, maxDeadline: 940, pathDeadlines: new Map([["dirB/inside.txt", 940]]), directoryDeadlines: new Map(),
		before: snap, after: snap, changedSymlinks: new Set(), ownWrites: [], ownNamingState: emptyNaming,
		walkBothEndpoints: () => ({ unprovable: true, resolved: [] }),
		collectIntervalNamingMutations: (writes) => {
			if (writes.some((w) => w.naming === "rename" && w.operands[0]?.path === "dirA")) dirRenameSeen = true;
			return { unprovable: true };
		},
	})).toBe(true);
	expect(dirRenameSeen).toBe(true);
	let mixedGitSeen = false;
	expect(await idx.hasWorkspaceInterference(new Set(["reader"]), "sess-a", new Set([9999]), 955, {
		from: 955, maxDeadline: 980, pathDeadlines: new Map([["tracked.txt", 980]]), directoryDeadlines: new Map(),
		before: snap, after: snap, changedSymlinks: new Set(), ownWrites: [], ownNamingState: emptyNaming,
		walkBothEndpoints: () => ({ unprovable: false, resolved: [] }),
		collectIntervalNamingMutations: (writes) => {
			if (writes.some((w) => w.externalPeer && w.operands.some((o) => o.path === "tracked.txt"))) mixedGitSeen = true;
			return { unprovable: true };
		},
	})).toBe(true);
	expect(mixedGitSeen).toBe(true);
});

test(
	"set_metadata preserves inode while replace_metadata produces a new inode with 0 CAS blobs and clean 0o000 rollback",
	{ skip: process.platform !== "linux" },
	async () => {
		const root = await directories.create();
		const storeDir = await directories.create();
		const roFile = path.join(root, "cache-ro.bin");
		const zeroFile = path.join(root, "cache-zero.bin");
		const repFile = path.join(root, "cache-replace.bin");
		const payload = Buffer.alloc(64 * 1024, 0x5a);
		await writeFile(roFile, payload);
		await writeFile(zeroFile, payload);
		await writeFile(repFile, payload);
		await utimes(roFile, new Date(1_700_000_000_000), new Date(1_700_000_000_000));
		await utimes(zeroFile, new Date(1_700_000_000_000), new Date(1_700_000_000_000));
		await utimes(repFile, new Date(1_700_000_000_000), new Date(1_700_000_000_000));
		await chmod(roFile, 0o444);
		await chmod(zeroFile, 0o444);
		await chmod(repFile, 0o444);
		onTestFinished(async () => {
			await chmod(roFile, 0o644).catch(() => {});
			await chmod(zeroFile, 0o644).catch(() => {});
			await chmod(repFile, 0o644).catch(() => {});
		});

		// 0. Defect #1 structural invariant: diffWorkspaceStructures rejects set_metadata when object identity changed, and accepts replace_metadata.
		const digest = sha256Digest(payload);
		const mkStructFile = (object: string, mode: number, modified: string) => ({
			kind: "file" as const, metadataDigest: sha256Digest(`${object}:${mode}:${modified}`),
			changeDigest: `${object}:${mode}:${modified}`, changeTimeMs: 1,
			mode, size: payload.byteLength, links: 1, object, modified, ownership: "0:0:0",
		});
		const rootEntry = {
			kind: "directory" as const, metadataDigest: sha256Digest("root"),
			changeDigest: "root:1", changeTimeMs: 1, mode: 0o755, ownership: "0:0:0",
		};
		const proj = new ExecutionPathProjection({ sourceRoot: root, workspaceRoot: root });
		const snapBefore = { root, entries: new Map<string, any>([["", rootEntry], ["a.bin", mkStructFile("1:100", 0o644, "1000")]]), complete: true };
		const snapReplaced = { root, entries: new Map<string, any>([["", rootEntry], ["a.bin", mkStructFile("1:200", 0o644, "2000")]]), complete: true };
		const snapInPlace = { root, entries: new Map<string, any>([["", rootEntry], ["a.bin", mkStructFile("1:100", 0o644, "2000")]]), complete: true };
		const badDiff = diffWorkspaceStructures(snapBefore, snapReplaced, [{
			relativePath: "a.bin", operation: "set_metadata", contentDigest: digest, contentSize: payload.byteLength,
			beforeMode: 0o644, beforeModified: "1000", afterMode: 0o644, afterModified: "2000",
		}], proj);
		expect(badDiff.complete).toBe(false);
		expect(badDiff.reason).toBe("delta_metadata_object:a.bin");
		const badReplaceDiff = diffWorkspaceStructures(snapBefore, snapInPlace, [{
			relativePath: "a.bin", operation: "replace_metadata", contentDigest: digest, contentSize: payload.byteLength,
			beforeMode: 0o644, beforeModified: "1000", afterMode: 0o644, afterModified: "2000",
		}], proj);
		expect(badReplaceDiff.complete).toBe(false);
		expect(badReplaceDiff.reason).toBe("delta_metadata_object:a.bin");
		const goodDiff = diffWorkspaceStructures(snapBefore, snapReplaced, [{
			relativePath: "a.bin", operation: "replace_metadata", contentDigest: digest, contentSize: payload.byteLength,
			beforeMode: 0o644, beforeModified: "1000", afterMode: 0o644, afterModified: "2000",
		}], proj);
		expect(goodDiff.complete).toBe(true);
		const goodInPlaceDiff = diffWorkspaceStructures(snapBefore, snapInPlace, [{
			relativePath: "a.bin", operation: "set_metadata", contentDigest: digest, contentSize: payload.byteLength,
			beforeMode: 0o644, beforeModified: "1000", afterMode: 0o644, afterModified: "2000",
		}], proj);
		expect(goodInPlaceDiff.complete).toBe(true);
		// Gap 1A invariant: renaming existing B over same-content A (`mv b.bin a.bin`) inherits B's object and MUST NOT be encoded as replace_metadata.
		const snapRenameBefore = {
			root,
			entries: new Map<string, any>([["", rootEntry], ["a.bin", mkStructFile("1:100", 0o644, "1000")], ["b.bin", mkStructFile("1:200", 0o644, "1000")]]),
			complete: true,
		};
		const snapRenameAfter = {
			root,
			entries: new Map<string, any>([["", rootEntry], ["a.bin", mkStructFile("1:200", 0o644, "1000")]]),
			complete: true,
		};
		const badInheritedReplace = diffWorkspaceStructures(snapRenameBefore, snapRenameAfter, [
			{ relativePath: "a.bin", operation: "replace_metadata", contentDigest: digest, contentSize: payload.byteLength, beforeMode: 0o644, beforeModified: "1000", afterMode: 0o644, afterModified: "1000" },
			{ relativePath: "b.bin", before: payload, beforeMode: 0o644 },
		], proj);
		expect(badInheritedReplace.complete).toBe(false);
		expect(badInheritedReplace.reason).toBe("delta_metadata_object:a.bin");

		const roBefore = lstatSync(roFile, { bigint: true });
		const zeroBefore = lstatSync(zeroFile, { bigint: true });
		const repBefore = lstatSync(repFile, { bigint: true });
		const targetMtimeNs = "1700001234567890123";

		await using store = disposable(new ProvenanceCertificateStore(storeDir));
		await using sandbox = disposable(new WorkspaceSandboxService(store));

		// Hold an open fd on repFile to prove replace_metadata preserves POSIX open-fd isolation (unlink+rename semantics).
		const heldOldFd = await open(repFile, "r");
		onTestFinished(async () => { await heldOldFd.close().catch(() => {}); });

		// 1. Replay stores 0 CAS blobs; set_metadata preserves inode, replace_metadata creates a brand-new inode (even at 0o000!).
		const cert = sealProcessCertificate({
			...PROCESS_CERTIFICATE,
			result: {
				replayProfile: "buffered_noninteractive",
				journal: [
					{
						sequence: 0, kind: "workspace", path: roFile, operation: "set_metadata",
						before: { kind: "file_metadata", contentDigest: digest, size: payload.byteLength, mode: 0o444, modified: String(roBefore.mtimeNs) },
						after: { kind: "file_metadata", contentDigest: digest, size: payload.byteLength, mode: 0o644, modified: targetMtimeNs },
					},
					{
						sequence: 1, kind: "workspace", path: zeroFile, operation: "set_metadata",
						before: { kind: "file_metadata", contentDigest: digest, size: payload.byteLength, mode: 0o444, modified: String(zeroBefore.mtimeNs) },
						after: { kind: "file_metadata", contentDigest: digest, size: payload.byteLength, mode: 0o000, modified: targetMtimeNs },
					},
					{
						sequence: 2, kind: "workspace", path: repFile, operation: "replace_metadata",
						before: { kind: "file_metadata", contentDigest: digest, size: payload.byteLength, mode: 0o444, modified: String(repBefore.mtimeNs) },
						after: { kind: "file_metadata", contentDigest: digest, size: payload.byteLength, mode: 0o640, modified: targetMtimeNs },
					},
				],
				exit: { kind: "code", code: 0 },
			},
		});
		expect(await store.put(cert)).toBe(true);
		expect((await store.stats()).artifacts).toBe(0);
		const artifacts = await store.loadArtifacts(cert);
		expect(artifacts).toBeDefined();
		try {
			await replayFilesystemEffects(
				sandbox, store, artifacts!, cert.result.journal,
				new ExecutionPathProjection({ sourceRoot: root, workspaceRoot: root }),
			);
		} finally {
			await artifacts!.dispose();
		}
		const roAfter = lstatSync(roFile, { bigint: true });
		const zeroAfter = lstatSync(zeroFile, { bigint: true });
		const repAfter = lstatSync(repFile, { bigint: true });
		expect(roAfter.ino).toBe(roBefore.ino);
		expect(zeroAfter.ino).toBe(zeroBefore.ino);
		expect(repAfter.ino).not.toBe(repBefore.ino);
		expect((await heldOldFd.stat({ bigint: true })).ino).toBe(repBefore.ino);
		expect(Number(roAfter.mode & 0o777n)).toBe(0o644);
		expect(Number(zeroAfter.mode & 0o777n)).toBe(0o000);
		expect(Number(repAfter.mode & 0o777n)).toBe(0o640);
		expect(String(roAfter.mtimeNs)).toBe(targetMtimeNs);
		expect(String(zeroAfter.mtimeNs)).toBe(targetMtimeNs);
		expect(String(repAfter.mtimeNs)).toBe(targetMtimeNs);
		expect((await readFile(repFile)).equals(payload)).toBe(true);

		// 2. Rollback recovers set_metadata (0o444 -> 0o000) in place AND replace_metadata (0o444 -> 0o000) atomically without poisoning!
		await chmod(roFile, 0o444);
		await chmod(zeroFile, 0o444);
		await chmod(repFile, 0o444);
		const roSnap = lstatSync(roFile, { bigint: true });
		const zeroSnap = lstatSync(zeroFile, { bigint: true });
		const repSnap = lstatSync(repFile, { bigint: true });
		const nextMtimeNs = "1700009999111222333";
		const nonEmpty = path.join(root, "nonempty");
		await mkdir(nonEmpty);
		await writeFile(path.join(nonEmpty, "keep"), "x");
		const dirStat = lstatSync(nonEmpty, { bigint: true });
		await expect(
			sandbox.commitDelta({
				output: { result: { content: [], details: {} }, isError: false },
				changes: [
					{
						root, target: roFile, resource: "cache-ro.bin", operation: "set_metadata",
						contentDigest: digest, contentSize: payload.byteLength,
						beforeMode: 0o444, beforeModified: String(roSnap.mtimeNs), afterMode: 0o644, afterModified: nextMtimeNs,
					},
					{
						root, target: zeroFile, resource: "cache-zero.bin", operation: "set_metadata",
						contentDigest: digest, contentSize: payload.byteLength,
						beforeMode: 0o444, beforeModified: String(zeroSnap.mtimeNs), afterMode: 0o000, afterModified: nextMtimeNs,
					},
					{
						root, target: repFile, resource: "cache-replace.bin", operation: "replace_metadata",
						contentDigest: digest, contentSize: payload.byteLength,
						beforeMode: 0o444, beforeModified: String(repSnap.mtimeNs), afterMode: 0o000, afterModified: nextMtimeNs,
					},
					{
						root, target: nonEmpty, resource: "nonempty", kind: "directory",
						before: { entriesDigest: digestObject(["file\0keep"]), mode: Number(dirStat.mode & 0o777n), uid: Number(dirStat.uid), gid: Number(dirStat.gid) },
					},
				],
			}),
		).rejects.toMatchObject({ disposition: "recoverable" });
		const roRestored = lstatSync(roFile, { bigint: true });
		const zeroRestored = lstatSync(zeroFile, { bigint: true });
		const repRestored = lstatSync(repFile, { bigint: true });
		expect(roRestored.ino).toBe(roSnap.ino);
		expect(zeroRestored.ino).toBe(zeroSnap.ino);
		expect(Number(roRestored.mode & 0o777n)).toBe(0o444);
		expect(Number(zeroRestored.mode & 0o777n)).toBe(0o444);
		expect(Number(repRestored.mode & 0o777n)).toBe(0o444);
		expect(String(roRestored.mtimeNs)).toBe(String(roSnap.mtimeNs));
		expect(String(zeroRestored.mtimeNs)).toBe(String(zeroSnap.mtimeNs));
		expect(String(repRestored.mtimeNs)).toBe(String(repSnap.mtimeNs));
		expect((await readFile(repFile)).equals(payload)).toBe(true);

		// 3. Unit proof of Hole 3 in collectPrivateInPlaceProof: indirect host-symlink rename resolves to canonical target, and createdSymlinks + rename fails closed.
		const extCacheDir = await directories.create();
		const aliasBase = await directories.create();
		const aliasDir = path.join(aliasBase, "alias-cache");
		await symlink(extCacheDir, aliasDir);
		const extFile1 = path.join(extCacheDir, "cached-mtime.bin");
		const extFile2 = path.join(extCacheDir, "cached-chmod.bin");
		const extFile3 = path.join(extCacheDir, "cached-replace.bin");
		const extFile4 = path.join(extCacheDir, "cached-alias-replace.bin");
		for (const f of [extFile1, extFile2, extFile3, extFile4]) {
			await writeFile(f, payload);
			await utimes(f, new Date(1_700_000_000_000), new Date(1_700_000_000_000));
		}
		{
			const idx = new SessionWriteIndex({ sandboxRoot: root, sourceRoot: root });
			const w: any = { id: "w1", owner: "s", order: 0, startedAt: 1, endedAt: 10, pid: 1 };
			idx.register(w, [
				{ at: 2, endAt: 3, opened: false, naming: "rename", replacesEntry: true, paths: [path.join(aliasBase, "tmp"), path.join(aliasDir, "cached-alias-replace.bin")] },
				{ at: 4, endAt: 5, opened: false, metadataOnly: true, paths: [extFile1] },
			]);
			const proof = await idx.collectPrivateInPlaceProof([w]);
			expect(proof).toBeDefined();
			expect(proof!.isCanonicalHostDir(extCacheDir)).toBe(true);
			expect(proof!.isCanonicalHostDir(aliasDir)).toBe(false);
			expect(proof!.replacedIndex.hasAncestorOrSelf(extFile4)).toBe(true);
			expect(proof!.replacedIndex.hasAncestorOrSelf(extFile1)).toBe(false);
			expect(proof!.contentMutatedIndex?.hasAncestorOrSelf(extFile1)).toBe(false);
			// Sandbox-created symlink + rename fails closed (returns undefined).
			const w2: any = { id: "w2", owner: "s", order: 1, startedAt: 11, endedAt: 20, pid: 2 };
			idx.register(w2, [
				{ at: 12, endAt: 13, opened: false, naming: "symlink", replacesEntry: true, paths: [path.join(aliasBase, "dyn-sym")] },
			]);
			expect(await idx.collectPrivateInPlaceProof([w, w2])).toBeUndefined();
		}

		// 4. End-to-end speculative bash: in-place touch/chmod prove set_metadata (preserving st_ino);
		// Gap 1B: same-content + same-mode + same-mtime `cp -p && mv` still emits replace_metadata (new st_ino);
		// Gap 1A: workspace `mv ws-b.bin ws-a.bin` (identical content) preserves ws-b.bin's exact st_ino via object inheritance.
		await chmod(roFile, 0o644);
		await using fixture = disposable(await createLinuxProcessBenchmark("pi-meta-e2e-", "overlayfs", {}, os.homedir()));
		const wsFileA = path.join(fixture.workspace, "ws-a.bin");
		const wsFileB = path.join(fixture.workspace, "ws-b.bin");
		await writeFile(wsFileA, payload);
		await writeFile(wsFileB, payload);
		await utimes(wsFileA, new Date(1_700_000_000_000), new Date(1_700_000_000_000));
		await utimes(wsFileB, new Date(1_700_000_000_000), new Date(1_700_000_000_000));
		const wsBeforeA = lstatSync(wsFileA, { bigint: true });
		const wsBeforeB = lstatSync(wsFileB, { bigint: true });
		const extBefore1 = lstatSync(extFile1, { bigint: true });
		const extBefore2 = lstatSync(extFile2, { bigint: true });
		const extBefore3 = lstatSync(extFile3, { bigint: true });
		const { executionFingerprint } = await fixture.prepare();
		const cfg = resolveSpeculativeConfig({
			processReuse: { replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation", "confinement_observation"] },
		});
		await withSpeculativeConfig(cfg, async () => {
			const tmp3 = path.join(extCacheDir, "cached-replace.tmp");
			const args = {
				command: [
					`touch -d @1700005555 ${JSON.stringify(extFile1)}`,
					`chmod 0640 ${JSON.stringify(extFile2)}`,
					`cp -p ${JSON.stringify(extFile3)} ${JSON.stringify(tmp3)} && mv ${JSON.stringify(tmp3)} ${JSON.stringify(extFile3)}`,
					`mv ws-b.bin ws-a.bin`,
				].join(" && "),
			};
			const action = PI_ACTION_SEMANTICS.buildKey("bash", args, fixture.workspace, "meta-e2e", {
				fingerprint: executionFingerprint,
				context: fixture.invocation(args),
			})!;
			const branch = await fixture.world.speculation.execute({
				cwd: fixture.workspace, tool: fixture.tool, toolName: "bash", args, action, callID: "meta-e2e-1",
				signal: new AbortController().signal, executionScope: { sessionID: "meta-e2e", turnID: "1" },
			});
			try {
				const v = await branch.validate!();
				expect(v.status, JSON.stringify(v)).toBe("valid");
				await branch.commit!();
			} finally {
				await branch.dispose();
			}
		});
		const wsAfterA = lstatSync(wsFileA, { bigint: true });
		expect(existsSync(wsFileB)).toBe(false);
		expect(wsAfterA.ino).toBe(wsBeforeB.ino);
		expect(wsAfterA.ino).not.toBe(wsBeforeA.ino);
		const extAfter1 = lstatSync(extFile1, { bigint: true });
		const extAfter2 = lstatSync(extFile2, { bigint: true });
		const extAfter3 = lstatSync(extFile3, { bigint: true });
		expect(extAfter1.ino).toBe(extBefore1.ino);
		expect(extAfter2.ino).toBe(extBefore2.ino);
		expect(extAfter3.ino).not.toBe(extBefore3.ino);
		expect(extAfter3.mtimeNs).toBe(extBefore3.mtimeNs);
		expect(Number(extAfter3.mode & 0o777n)).toBe(Number(extBefore3.mode & 0o777n));
		expect(extAfter1.mtimeNs).toBe(1700005555000000000n);
		expect(Number(extAfter2.mode & 0o777n)).toBe(0o640);
		for (const f of [extFile1, extFile2, extFile3]) {
			expect((await readFile(f)).equals(payload)).toBe(true);
		}
		// Inspect the published bash certificate directly: all 3 files must be sealed as 0-blob file_metadata events with exact object-identity operations (unaffected by child `cp`'s detached tmp3 cert).
		const { DatabaseSync } = await import("node:sqlite");
		const db = new DatabaseSync(path.join(fixture.storeRoot, "metadata.sqlite"));
		try {
			const rows = db.prepare("SELECT value FROM certificates WHERE executable = '/bin/bash'").all() as { value: string }[];
			const bashCert = rows.map((r) => JSON.parse(r.value)).find((c) =>
				(c.result?.journal ?? []).some((e: any) => e.path === extFile1),
			);
			expect(bashCert).toBeDefined();
			const byPath = new Map<string, any>((bashCert.result.journal as any[]).map((e) => [e.path, e]));
			expect(byPath.get(extFile1)).toMatchObject({ operation: "set_metadata", before: { kind: "file_metadata", contentDigest: digest }, after: { kind: "file_metadata", contentDigest: digest } });
			expect(byPath.get(extFile2)).toMatchObject({ operation: "set_metadata", before: { kind: "file_metadata", contentDigest: digest }, after: { kind: "file_metadata", contentDigest: digest } });
			expect(byPath.get(extFile3)).toMatchObject({ operation: "replace_metadata", before: { kind: "file_metadata", contentDigest: digest }, after: { kind: "file_metadata", contentDigest: digest } });
		} finally {
			db.close();
		}
	},
);

test(
	"writing child in a pipeline publishes its standalone certificate and replays across different pipeline consumers",
	{ timeout: 60_000 },
	async () => {
		await using fixture = disposable(await createLinuxProcessBenchmark("pi-pipe-child-", "overlayfs", {}, os.homedir()));
		await fixture.write(
			"writer.py",
			[
				"import pathlib, sys",
				"pathlib.Path('artifact.out').write_text('built-once\\n')",
				"sys.stdout.write('line1\\nerror: match\\nline3\\n')",
				"sys.exit(0)",
			].join("\n") + "\n",
		);
		const { executionFingerprint } = await fixture.prepare();
		const cfg = resolveSpeculativeConfig({
			processReuse: { replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation", "confinement_observation"] },
		});
		await withSpeculativeConfig(cfg, async () => {
			// Speculative pipeline where the consumer outlives the writer child (`sleep 0.05` stays alive while writer.py seals).
			const specArgs = { command: "python3 writer.py 2>&1 | (cat; sleep 0.05)" };
			const action = PI_ACTION_SEMANTICS.buildKey("bash", specArgs, fixture.workspace, "pipe-child", {
				fingerprint: executionFingerprint,
				context: fixture.invocation(specArgs),
			})!;
			const branch = await fixture.world.speculation.execute({
				cwd: fixture.workspace, tool: fixture.tool, toolName: "bash", args: specArgs, action, callID: "pipe-1",
				signal: new AbortController().signal, executionScope: { sessionID: "pipe-child", turnID: "1" },
			});
			try {
				const v = await branch.validate!();
				expect(v.status, JSON.stringify(v)).toBe("valid");
			} finally {
				await branch.dispose();
			}
			// Actor runs the SAME writing child with a DIFFERENT pipeline consumer (`grep error`); must replay the child certificate.
			const result = await fixture.tool.execute("actor-pipe", { command: "python3 writer.py 2>&1 | grep error" });
			expect(textOutput(result)).toContain("error: match");
			expect(fixture.backend.actorMetrics().hits).toBeGreaterThanOrEqual(1);
			expect(await fixture.read("artifact.out")).toBe("built-once\n");
		});
	},
);

test("SessionWriteIndex prunes settled directory renames and open/dropped spans in O(active)", async () => {
	const root = "/tmp/pi-swi-prune";
	const entries = new Map<string, any>([[ "", { kind: "directory" } ], [ "target.txt", { kind: "file" } ]]);
	const histWrites: any[] = [];
	const N = 10_000;
	for (let i = 0; i < N; i++) {
		const d1 = `hist/d${i}`;
		const d2 = `hist/d${i}_new`;
		entries.set(d1, { kind: "directory" });
		histWrites.push({
			at: 10,
			endAt: 20,
			opened: false,
			naming: "rename",
			paths: [`${root}/${d1}`, `${root}/${d2}`],
			followFinal: [false, false],
		});
	}
	const snap: any = { root, entries, complete: true };
	const idx = new SessionWriteIndex({ sandboxRoot: root, sourceRoot: root, initialStructure: snap });
	const histWriter: any = { id: "hist", owner: "s", order: 0, startedAt: 1, endedAt: 30, pid: 1 };
	idx.register(histWriter, histWrites);

	const emptyNames = new Set<string>();
	let walkCalls = 0;
	const makeCheck = (from: number, maxDeadline: number): any => ({
		from,
		maxDeadline,
		pathDeadlines: new Map([["target.txt", maxDeadline]]),
		directoryDeadlines: new Map([["", maxDeadline]]),
		before: snap,
		after: snap,
		changedSymlinks: emptyNames,
		changedDirs: emptyNames,
		ownWrites: [],
		ownNamingState: { symlinkMutated: emptyNames, dirRenamed: emptyNames },
		walkBothEndpoints: (raw: string) => {
			walkCalls++;
			return { wBefore: {}, wAfter: {}, unprovable: false, resolved: [raw] };
		},
		collectIntervalNamingMutations: () => ({ symlinkMutated: emptyNames, dirRenamed: emptyNames }),
	});

	// 1. All 10,000 historical renames settled at t=20; queries at [100, 110] must fast-exit in O(1).
	const t0 = performance.now();
	for (let q = 0; q < 50; q++) {
		expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 100, makeCheck(100, 110))).toBe(false);
	}
	expect(walkCalls).toBe(0);

	// 2. Add 1 active open write on an unrelated file; must still ignore all 10,000 settled renames via subMax/allNaming.
	const openWrite: any = { at: 105, opened: true, pid: 2, paths: [`${root}/other/file.txt`], followFinal: [true] };
	const activeWriter: any = { id: "active", owner: "s", order: 1, startedAt: 100, pid: 2 };
	idx.register(activeWriter, [openWrite]);
	for (let q = 0; q < 50; q++) {
		expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 100, makeCheck(100, 110))).toBe(false);
	}
	expect(walkCalls).toBe(0);
	expect(performance.now() - t0).toBeLessThan(250);

	// 3. Open write on target.txt is caught while open, then pruned once closed before next interval.
	const targetOpen: any = { at: 105, opened: true, pid: 3, paths: [`${root}/target.txt`], followFinal: [true] };
	const wTarget: any = { id: "target", owner: "s", order: 2, startedAt: 100, pid: 3 };
	idx.register(wTarget, [targetOpen]);
	expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 100, makeCheck(100, 110))).toBe(true);
	expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 200, makeCheck(200, 210))).toBe(true);
	idx.closeOpenedWrites([targetOpen], 100, 120);
	expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 200, makeCheck(200, 210))).toBe(false);
	expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 100, makeCheck(100, 110))).toBe(true);

	// 4. Unregistering an active writer releases its open span counters cleanly so wsTrie returns to subOpen === 0.
	idx.unregister(activeWriter, true);
	expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 200, makeCheck(200, 210))).toBe(false);

	// 5. settleWrites drops old open spans before re-ingesting closed writes.
	const settleOpen: any = { at: 300, opened: true, pid: 4, paths: [`${root}/target.txt`], followFinal: [true] };
	const wSettle: any = { id: "settle", owner: "s", order: 3, startedAt: 300, pid: 4 };
	idx.register(wSettle, [settleOpen]);
	expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 400, makeCheck(400, 410))).toBe(true);
	idx.settleWrites(wSettle, [{ at: 300, endAt: 310, opened: false, pid: 4, paths: [`${root}/target.txt`], followFinal: [true] }]);
	expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 400, makeCheck(400, 410))).toBe(false);
	expect(await idx.hasWorkspaceInterference(new Set(["self"]), "s", new Set(), 300, makeCheck(300, 310))).toBe(true);
});

test("monotonic trace, transaction boundary, and SessionWriteIndex reject post-exit foreign rename across wall-clock jumps", async () => {
	const realDateNow = Date.now;
	let wallOffsetMs = 0;
	const nowSpy = vi.spyOn(Date, "now").mockImplementation(() => realDateNow() + wallOffsetMs);
	try {
		for (const jumpMs of [0, 150, 1400, -500]) {
			wallOffsetMs = 0;
			const root = await mkdtemp(path.join(os.tmpdir(), "pi-mono-clock-"));
			const storeRoot = await mkdtemp(path.join(os.tmpdir(), "pi-mono-store-"));
			onTestFinished(async () => {
				await rm(root, { recursive: true, force: true });
				await rm(storeRoot, { recursive: true, force: true });
			});
			await writeFile(path.join(root, "out.txt"), "v0\n");
			await using store = disposable(new ProvenanceCertificateStore(storeRoot));
			await using sandbox = disposable(new WorkspaceSandboxService(store));

			await sandbox.withWorkspace(root, async (ws) => {
				// 1. Initialize trace parser BEFORE the wall-clock jump (simulating long session before NTP/Hyper-V step).
				const frames: Buffer[] = [];
				const native = executionRecords(() => frames.splice(0));
				const tail = traceTail(native, ws.sandboxRoot);
				onTestFinished(() => tail[Symbol.asyncDispose]());
				let seqId = 0;
				const emitFrame = (kind: number, key: number, data: Buffer, pid: number, ktimeNs = process.hrtime.bigint()) => {
					const record = Buffer.alloc((48 + data.length + 7) & ~7);
					record.writeBigUInt64LE(1n);
					record.writeBigUInt64LE(BigInt(pid), 8);
					record.writeBigUInt64LE(ktimeNs, 16);
					record.writeBigUInt64LE(BigInt(key), 24);
					record.writeBigUInt64LE(BigInt(kind), 32);
					record.writeUInt32LE(data.length, 40);
					data.copy(record, 48);
					frames.push(record);
				};
				const emitCall = (nr: number, args: number[], paths: string[], pid: number) => {
					const key = ++seqId;
					const data = Buffer.alloc(104);
					data.writeUInt32LE(nr);
					args.forEach((arg, i) => data.writeBigInt64LE(BigInt(arg), 8 + 8 * i));
					emitFrame(16, key, data, pid);
					paths.forEach((p, i) => emitFrame(17 + i, key, Buffer.from(p + "\0"), pid));
					const ret = Buffer.alloc(64);
					ret.writeBigInt64LE(0n);
					emitFrame(20, key, ret, pid);
				};

				const idx = new SessionWriteIndex({ sandboxRoot: ws.sandboxRoot, sourceRoot: ws.sourceRoot });
				const rootWriter: any = { id: "root", owner: "sess", order: 1, startedAt: monotonicMs(), tail, traceSettled: false };
				idx.register(rootWriter);

				// 2. Step wall-clock forward (+150ms / +1400ms) or backward (-500ms) AFTER executionRecords initialized!
				wallOffsetMs = jumpMs;

				const tx = await ws.transactions.begin();
				const cp = tx.checkpoint!()!;

				// 3. Child (pid 201) writes out.txt and exits.
				const childStart = monotonicMs();
				const outPath = path.join(ws.sandboxRoot, "out.txt");
				const tmpPath = path.join(ws.sandboxRoot, "tmp.txt");
				await writeFile(outPath, "child-content\n");
				emitCall(257, [-100, 0, 0o1101], [outPath], 201); // openat O_WRONLY|O_CREAT|O_TRUNC
				const childEnd = monotonicMs();
				const childWriter: any = { id: "child", owner: "sess", order: 2, startedAt: childStart, endedAt: childEnd, pid: 201, pids: [201], written: ["out.txt"], traceSettled: true };
				idx.register(childWriter);

				// 4. Foreign writer (pid 202, same session, live) renames tmp.txt -> out.txt AFTER child exit, before extractInterval.
				await writeFile(tmpPath, "foreign-content\n");
				await rename(tmpPath, outPath);
				emitCall(82, [0, 0], [tmpPath, outPath], 202); // rename

				const excludeChild = new Set(["child"]);
				const childPids = new Set([201]);
				const delta = await tx.extractInterval!(cp, async () => ({
					writes: [{ operands: [{ path: "out.txt", followFinal: true }] }],
					observed: new Map(),
					startedAt: childStart,
					endedAt: childEnd,
					hasForeignWriters: (from, until) => idx.hasForeignWriters(excludeChild, from, until),
					interfered: (check) => idx.hasWorkspaceInterference(excludeChild, "sess", childPids, childStart, check),
				}));
				expect(delta.complete, `jumpMs=${jumpMs} must reject post-exit foreign rename`).toBe(false);
				if (!delta.complete) expect(delta.reason).toContain("overlapping_workspace_write");

				// 5. Negative control: clean child write without foreign interference still succeeds under wall-clock jump.
				const cpClean = tx.checkpoint!()!;
				const cleanStart = monotonicMs();
				const cleanPath = path.join(ws.sandboxRoot, "clean.txt");
				await writeFile(cleanPath, "clean-child\n");
				emitCall(257, [-100, 0, 0o1101], [cleanPath], 203);
				const cleanEnd = monotonicMs();
				const cleanWriter: any = { id: "clean", owner: "sess", order: 3, startedAt: cleanStart, endedAt: cleanEnd, pid: 203, pids: [203], written: ["clean.txt"], traceSettled: true };
				idx.register(cleanWriter);
				const cleanDelta = await tx.extractInterval!(cpClean, async () => ({
					writes: [{ operands: [{ path: "clean.txt", followFinal: true }] }],
					observed: new Map(),
					startedAt: cleanStart,
					endedAt: cleanEnd,
					hasForeignWriters: (from, until) => idx.hasForeignWriters(new Set(["clean"]), from, until),
					interfered: (check) => idx.hasWorkspaceInterference(new Set(["clean"]), "sess", new Set([203]), cleanStart, check),
				}));
				expect(cleanDelta.complete, `jumpMs=${jumpMs} clean write should succeed`).toBe(true);
				if (cleanDelta.complete) await cleanDelta.release?.();
				await tx.abort();
			});
		}
	} finally {
		nowSpy.mockRestore();
	}
});

test.skipIf(process.platform !== "linux")(
	"native takeover re-binds live umask instead of reusing speculative preparation identity",
	async () => {
		const fixture = await createLinuxProcessBenchmark("pi-reuse-takeover-umask-");
		onTestFinished(async () => fixture.dispose());
		const originalUmask = process.umask();
		try {
			await fixture.prepare();
			const seed = path.join(fixture.workspace, "seed.txt");
			await writeFile(seed, "v1\n");
			const cfg = resolveSpeculativeConfig({
				processReuse: {
					replayAcceptedTaints: [
						"clock",
						"random",
						"pid_observation",
						"descriptor_observation",
						"confinement_observation",
					],
				},
			});
			await withSpeculativeConfig(cfg, async () => {
				const cmd = "cat seed.txt && umask";
				// 1. Publish a valid certificate under umask 022 with seed.txt = "v1\n".
				process.umask(0o22);
				const warm = await fixture.backend.observeBindings(
					{ sessionID: "umask-takeover", turnID: "t1" },
					() => fixture.tool.execute("u-warm", { command: cmd }),
					() => {},
				);
				expect(textOutput(warm)).toContain("0022");
				await expect.poll(() => fixture.backend.actorMetrics().wholeCommandPublished, { timeout: 10_000 }).toBeGreaterThanOrEqual(1);

				// 2. Temporarily dirty seed.txt so prepareProcess(umask=022) misses the cert and reserves work on lease.
				await writeFile(seed, "v2\n");
				const lease = new ComputationLease();
				const prepared = await fixture.backend.prepareProcess(
					{
						sourceRoot: fixture.workspace,
						invocation: fixture.invocation({ command: cmd }).process!,
						scope: { sessionID: "umask-takeover", turnID: "t2" },
						lease,
					},
					{ command: cmd, cwd: fixture.workspace, environment: fixture.environment, onData: () => {} },
				);
				expect(prepared?.kind).toBe("work");

				// 3. Restore seed.txt so the 022 cert is valid again, change live umask to 077, and take over on the same lease.
				await writeFile(seed, "v1\n");
				process.umask(0o77);
				expect(lease.claimLaunch("authoritative")).toBe(true);
				if (prepared?.kind === "work") prepared.release();
				const takeover = await fixture.backend.observeBindings(
					{ sessionID: "umask-takeover", turnID: "t2" },
					() => fixture.tool.execute("u-takeover", { command: cmd }),
					() => {},
					undefined,
					true,
					lease,
				);
				expect(textOutput(takeover)).toContain("0077");
				expect(textOutput(takeover)).not.toContain("0022");

				// 4. Verify the 077 takeover execution was NOT sealed under stale 022 identity (no cache poisoning).
				await expect.poll(() => fixture.backend.actorMetrics().wholeCommandPublished, { timeout: 10_000 }).toBeGreaterThanOrEqual(2);
				process.umask(0o22);
				const verify022 = await fixture.backend.observeBindings(
					{ sessionID: "umask-takeover", turnID: "t3" },
					() => fixture.tool.execute("u-verify-022", { command: cmd }),
					() => {},
				);
				expect(textOutput(verify022)).toContain("0022");
				expect(textOutput(verify022)).not.toContain("0077");
			});
		} finally {
			process.umask(originalUmask);
		}
	},
);

test.skipIf(process.platform !== "linux")(
	"captureFileDigest coalesces concurrent settled reads with abort and error isolation",
	async () => {
		const root = await directories.create();
		const big = path.join(root, "binary.bin");
		// Larger than chunkBytes (256KB) so captureStableFile goes through async streaming read.
		const payload = Buffer.alloc(1024 * 1024, 0x5a);
		await writeFile(big, payload);
		// Settle mtime/ctime well into the past so settledFilesystemStat returns true.
		const past = new Date(Date.now() - 60_000);
		await utimes(big, past, past);
		const stat = lstatSync(big, { bigint: true });
		// Wait past ctime quiet window (utimes updates ctime).
		const quietMs = resolveSpeculativeConfig().filesystem.timestampQuietMs;
		await new Promise((r) => setTimeout(r, quietMs + 50));

		// 1. Concurrent callers share one in-flight read and isolate leader abort.
		const link = path.join(root, "binary-alias");
		await symlink(big, link);
		const leaderAbort = new AbortController();
		const calls = Array.from({ length: 12 }, (_, i) =>
			captureFileDigest(
				i % 2 === 0 ? big : link,
				Infinity,
				i === 0 ? leaderAbort.signal : undefined,
				false,
				undefined,
				stat,
			),
		);
		leaderAbort.abort(new Error("caller-0-cancelled"));
		const settled = await Promise.allSettled(calls);
		expect(settled[0]!.status).toBe("rejected");
		const expectedHash = sha256Digest(payload).slice("sha256:".length);
		for (let i = 1; i < settled.length; i++) {
			const entry = settled[i]!;
			expect(entry.status).toBe("fulfilled");
			if (entry.status === "fulfilled") {
				expect(entry.value.hash).toBe(expectedHash);
				expect(entry.value.bytesRead).toBe(payload.length);
				expect(entry.value.shared).toBe(true);
			}
		}

		// 2. Leader failure on an invalid alias path must not fail followers on the valid path.
		const big2 = path.join(root, "binary2.bin");
		const payload2 = Buffer.alloc(512 * 1024, 0x3c);
		await writeFile(big2, payload2);
		await utimes(big2, past, past);
		const stat2 = lstatSync(big2, { bigint: true });
		await new Promise((r) => setTimeout(r, quietMs + 50));
		const missingPath = path.join(root, "gone-alias");
		const [badRes, goodRes1, goodRes2] = await Promise.allSettled([
			captureFileDigest(missingPath, Infinity, undefined, false, undefined, stat2),
			captureFileDigest(big2, Infinity, undefined, false, undefined, stat2),
			captureFileDigest(big2, Infinity, undefined, false, undefined, stat2),
		]);
		expect(badRes.status).toBe("rejected");
		expect(goodRes1.status).toBe("fulfilled");
		expect(goodRes2.status).toBe("fulfilled");
		if (goodRes1.status === "fulfilled" && goodRes2.status === "fulfilled") {
			const h2 = sha256Digest(payload2).slice("sha256:".length);
			expect(goodRes1.value.hash).toBe(h2);
			expect(goodRes2.value.hash).toBe(h2);
		}
	},
);

test.skipIf(process.platform !== "linux")(
	"completed adoption, in-flight join, and replay-backed speculative delivery all reject stale dynamic umask",
	async () => {
		const { LocalExecutionSession } = await import("../src/runtime-engine.ts");
		const { ToolExecutionGateway } = await import("../src/execution-world.ts");
		const fixture = await createLinuxProcessBenchmark("pi-reuse-delivery-umask-");
		onTestFinished(async () => fixture.dispose());
		const originalUmask = process.umask();
		try {
			const { executionFingerprint } = await fixture.prepare();
			const cfg = resolveSpeculativeConfig({
				processReuse: {
					replayAcceptedTaints: [
						"clock",
						"random",
						"pid_observation",
						"descriptor_observation",
						"confinement_observation",
					],
				},
			});
			await withSpeculativeConfig(cfg, async () => {
				const gateway = new ToolExecutionGateway([fixture.world]);
				const def = PI_ACTION_SEMANTICS.definition("bash")!;
				let onNextForkStarted: (() => void) | undefined;
				const buildKey = (command: string) =>
					PI_ACTION_SEMANTICS.buildKey("bash", { command }, fixture.workspace, "umask-delivery-schema", {
						fingerprint: executionFingerprint,
						context: fixture.invocation({ command }),
					})!;
				type BashOutput = Awaited<ReturnType<typeof gateway.fork>>["output"];
				const readTextOut = (out: BashOutput) => (out ? textOutput(out.result as Parameters<typeof textOutput>[0]) : "");
				const session = new LocalExecutionSession<BashOutput>({
					settings: () => ({ maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 64 << 20 }),
					effect: () => "unbounded",
					key: async (call) => buildKey(String((call.input as { command: string }).command)),
					route: async (_call, key, signal) =>
						gateway.resolve(
							{ tool: "bash", action: key, effect: def.effect, requirements: def.requirements },
							{ cwd: fixture.workspace, signal },
						),
					authorize: async () => ({ ok: true }),
					fork: async (call, key, resolvedRoute, id, signal, res, parent) => {
						const notify = onNextForkStarted;
						if (notify) {
							onNextForkStarted = undefined;
							res.lease?.onProcessTiming((ev) => {
								if (ev === "started") notify();
							});
						}
						return gateway.fork(resolvedRoute, {
							cwd: fixture.workspace,
							tool: fixture.tool,
							toolName: call.tool,
							args: call.input,
							action: key,
							callID: id,
							signal,
							executionScope: { sessionID: "umask-delivery", turnID: id },
							parentCheckpoint: parent?.checkpoint,
							...res,
						});
					},
					capture: async () => undefined,
					native: async (call, key, signal, res) => {
						const result = await gateway.observeOperations(
							key,
							{ sessionID: "umask-delivery", turnID: String(call.id ?? "actor") },
							() => fixture.tool.execute(String(call.id ?? "actor"), call.input as never, signal),
							() => {},
							res.inputs,
							{ cwd: fixture.workspace, signal, lease: res.lease },
						);
						return { result, isError: false };
					},
				});
				try {
					// 1. Completed speculative result direct adoption must reject when umask changes 022 -> 077.
					process.umask(0o22);
					const cmdDone = "umask && echo DONE_PATH";
					const hDone = session.speculate({ tool: "bash", input: { command: cmdDone } });
					await hDone.completion;
					process.umask(0o77);
					const resDone = await session.execute({ tool: "bash", input: { command: cmdDone }, id: "act-done" });
					expect(resDone.served).toBe(false);
					expect(readTextOut(resDone.output)).toContain("0077");
					expect(readTextOut(resDone.output)).not.toContain("0022");

					// 2. Joining an in-flight undelivered speculative branch must reject when umask changes 022 -> 077.
					process.umask(0o22);
					const cmdJoin = "sleep 0.35 && umask && echo JOIN_PATH";
					const joinStarted = Promise.withResolvers<void>();
					onNextForkStarted = joinStarted.resolve;
					const hJoin = session.speculate({ tool: "bash", input: { command: cmdJoin } });
					await joinStarted.promise;
					process.umask(0o77);
					const resJoin = await session.execute({ tool: "bash", input: { command: cmdJoin }, id: "act-join" });
					expect(resJoin.served).toBe(false);
					expect(readTextOut(resJoin.output)).toContain("0077");
					expect(readTextOut(resJoin.output)).not.toContain("0022");
					await hJoin.completion;

					// 3. Replay-backed prepareProcess hit completed under umask 022 must reject when umask changes 022 -> 077.
					process.umask(0o22);
					const cmdReplay = "umask && echo REPLAY_PATH";
					const resWarm = await session.execute({ tool: "bash", input: { command: cmdReplay }, id: "act-warm" });
					expect(readTextOut(resWarm.output)).toContain("0022");
					await expect.poll(() => fixture.backend.actorMetrics().wholeCommandPublished, { timeout: 10_000 }).toBeGreaterThanOrEqual(1);
					const hReplay = session.speculate({ tool: "bash", input: { command: cmdReplay } });
					await hReplay.completion;
					process.umask(0o77);
					const resReplay = await session.execute({ tool: "bash", input: { command: cmdReplay }, id: "act-replay" });
					expect(resReplay.served).toBe(false);
					expect(readTextOut(resReplay.output)).toContain("0077");
					expect(readTextOut(resReplay.output)).not.toContain("0022");
				} finally {
					await session.close();
				}
			});
		} finally {
			process.umask(originalUmask);
		}
	},
);

test.skipIf(process.platform !== "linux")(
	"liveLower overlayfs enforces preservesLowerAtime capability without heuristic shield",
	async () => {
		const svc = new WorkspaceSandboxService();
		onTestFinished(async () => svc.dispose());
		const internal = svc as unknown as {
			thinkfsCapabilities: { capability: () => Promise<unknown> };
			overlayfsCapabilities: { capability: () => Promise<unknown> };
		};
		vi.spyOn(internal.thinkfsCapabilities, "capability").mockResolvedValue({
			available: false,
			detail: "thinkfs disabled in test",
		});
		vi.spyOn(internal.overlayfsCapabilities, "capability").mockResolvedValue({
			available: true,
			driver: "fuse",
			preservesLowerAtime: false,
			preservesHardlinks: false,
			binary: "/usr/bin/fuse-overlayfs",
			fusermountBinary: "/usr/bin/fusermount3",
			fingerprint: "fuse-test",
			detail: "ready (fuse-overlayfs)",
		});
		await expect(svc.qualify({ driver: "overlayfs", liveLower: true })).rejects.toThrow(/lower atime isolation/i);
		expect((await svc.qualify({ driver: "auto", liveLower: true })).driver).toBe("in_memory");
		expect((await svc.qualify({ driver: "overlayfs", liveLower: false })).driver).toBe("overlayfs");
	},
);

import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { appendFile, mkdir, mkdtemp, readFile, rm, symlink, unlink, writeFile } from "node:fs/promises";
import path from "node:path";
import { afterEach, expect, onTestFinished, test, vi } from "vitest";
import { resolveSpeculativeConfig, withSpeculativeConfig } from "../src/config-schema.ts";
import { sha256Digest } from "../src/process-reuse.ts";
import {
	cachedCapture,
	captureFileDigest,
	captureStableFile,
	hashExecutableFile,
	settledFilesystemStat,
} from "../src/filesystem-evidence.ts";
import * as observer from "../src/execution-observer.ts";
import os from "node:os";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { loadOutputEvents, sensitivePaths } from "../src/linux-process-effects.ts";
import { systemHost } from "./agent-system-fixture.ts";
import { createLinuxProcessBenchmark, textOutput } from "./linux-process-fixture.ts";
import { executionRecords, observeExecution, traceTail, writesWithin, type ExecutionObservation } from "../src/execution-observer.ts";
import { disposable, gated } from "./async.ts";
import { temporaryDirectories } from "./filesystem.ts";
import { effectCommitFailure } from "../src/execution-world.ts";
import {
	ProcessHandoffOwnership,
	ProcessHandoffRegistry,
	ProcessReusePlanner,
	captureAbsenceDependency,
	captureFileDependency,
	validateDynamicDependencyCertificate,
	ProvenanceCertificateStore,
	digestObject,
	processWeakKey,
	sealProcessCertificate,
	type ProcessResultRecord,
} from "../src/process-reuse.ts";
import { forkedProcessScheduling } from "../src/process-context.mjs";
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
	const begin = (nr: number, layout: number, args: number[], paths: string[], anchor: number | { inode: number; mode: number } = 0, pid = 101) => {
		const key = ++id, data = Buffer.alloc(104);
		data.writeUInt32LE(nr); data.writeUInt32LE(layout, 4);
		args.forEach((arg, i) => data.writeBigInt64LE(BigInt(arg), 8 + 8 * i));
		if (anchor) {
			const { inode, mode } = typeof anchor === "number" ? { inode: anchor, mode: 0xc000 } : anchor;
			data.writeBigUInt64LE(BigInt(inode), 56); data.writeUInt16LE(mode, 68);
		}
		frame(16, key, data, pid);
		paths.forEach((p, i) => frame(17 + i, key, Buffer.from(p + "\0"), pid));
		return key;
	};
	const finish = (key: number, result: number, pid = 101, inode = 0, mode = 0, lock = 0) => {
		const data = Buffer.alloc(64);
		data.writeBigInt64LE(BigInt(result)); data.writeBigUInt64LE(BigInt(inode), 8);
		data.writeUInt16LE(mode, 20); data.writeInt32LE(lock, 56);
		frame(20, key, data, pid);
	};
	const image = (name: string, pid = 101) => {
		const head = Buffer.alloc(32); head.writeUInt32LE(pid, 24);
		frame(14, ++id, Buffer.concat([head, Buffer.from(name + "\0")]), pid);
	};
	const brokerReq = (key: number, nr: number, pid = 101) => {
		const req = Buffer.alloc(80); req.writeUInt32LE(pid, 8); req.writeInt32LE(nr, 16); frame(0, key, req, pid);
	};
	const forkChild = (childPid: number, key = 41, pid = 101) => {
		const b = Buffer.alloc(16); b.writeUInt32LE(childPid, 0); b.writeUInt32LE(childPid, 4); frame(13, key, b, pid);
	};
	const exit = (pid = 101) => frame(15, ++id, Buffer.alloc(4), pid);
	return { u64, frame, frames, source: native, tail, begin, finish, image, brokerReq, forkChild, exit };
}

/** Feed additional fault evidence into the native Actor, preserving its entire observed execution. */
async function verifyActorDenial(fault: ExecutionObservation, reason: string) {
	if (process.platform !== "linux") return;
	await using fixture = disposable(await createLinuxProcessBenchmark("pi-wire-refusal-", "in_memory", {}, os.homedir()));
	await using host = disposable(systemHost(fixture.workspace, [fixture.tool], {
		executionWorlds: [fixture.world],
		config: { processReuse: { replayAcceptedTaints: ["clock", "random", "pid_observation", "descriptor_observation"] } },
		resolveInvocation: (_tool, input) => fixture.invocation(input as Record<string, unknown>),
	}, { enabled: false, prepareObservedOperations: false }));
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
test("attributes domain-interned syscalls to each image that uses them", async () => {
	const { u64, tail, frame, image, exit } = executionTrace();
	image("/tools/launcher");
	for (const nr of [10, 329, 70000]) frame(26, nr, u64(nr));
	image("/tools/child", 102);
	await using child = traceTail(tail, "/work", { execution: { pid: 102, start: 0 } });
	expect((await child.read()).unsafe).toBe(false);
	for (const id of [10, 70000, 70001]) frame(27, id, Buffer.alloc(0), 102);
	frame(26, 70001, u64(70001)); exit(102);
	expect((await child.read()).unsafe).toBe(true);
	const result = await observeExecution(child, "/tools/child", "/work");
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

test.for([false, true])("resolves fd writes when the broker confirms the open later (read early=%s)", { timeout: 60000 }, async (early) => {
	const { tail, frame, image, begin, finish, brokerReq, exit } = executionTrace();
	image("/tools/writer");
	const opening = begin(257, 0x1021, [-100, 0, 0], ["marker"]);
	brokerReq(opening, 257); finish(opening, 7, 101, 71, 0x8000); await tail.read();
	const use = Buffer.alloc(32); use.writeBigUInt64LE(71n); use.writeUInt16LE(0x8000, 12); use.writeUInt32LE(7, 24); use.writeUInt32LE(1, 28);
	frame(24, 100, use); if (early) await tail.read();
	const reply = Buffer.alloc(24); reply.writeBigInt64LE(7n, 8); frame(4, opening, reply); exit();
	const observation = await observeExecution(tail, "/tools/writer", "/work", { guardFilesystemSemanticsWithin: ["/work"] });
	expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
	expect(observation.written).toEqual(["marker"]);
	expect(observation.taints).not.toContain("untracked_fd");
	await verifyActorDenial(observation, "unsealed_writes");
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
	await using child = traceTail(tail, "/work", { execution: { pid: 102, start: 1 } });
	finish(begin(257, 0x1021, [-100, 0, 65], ["foreign"]), 5);
	const data = Buffer.alloc(70_000, "x");
	const writing = begin(1, 0x1001, [1, 0, data.length], [], 21, 102);
	expect((await child.read()).unsafe).toBe(true);
	for (let offset = 0; offset < data.length; offset += 4096) frame(21, writing, data.subarray(offset, offset + 4096), 102);
	finish(writing, data.length, 102); finish(begin(257, 0x1021, [-100, 0, 65], ["owned"], 0, 102), 5, 102); exit(102);
	const observation = await observeExecution(child, "/tools/child", "/work", {
		execution: { pid: 102, start: 0 }, captureOutput: true,
		outputEndpoints: ["socket:[21]", "socket:[23]"], guardFilesystemSemanticsWithin: ["/work"],
	});
	expect(observation.complete, observation.incompleteReasons.join(",")).toBe(true);
	expect(observation.output).toEqual([{ fd: 1, data }]); expect(observation.written).toEqual(["owned"]);
	expect((await child.read()).unsafe).toBe(false);
	expect(writesWithin(child.writes, new Set(["/work/foreign"]), 0, Infinity)).toBe(false);
	await verifyActorDenial(observation, "unsealed_writes");
}, 60000);

test.each([
	{ reason: "unmodeled_metadata:getdents64:101" },
	{ reason: "unparsed_metadata:stat:101" },
	{ reason: "metadata_changed:/work/input", metadata: { mask: 512, offset: 40 } },
	{ reason: "metadata_changed:/work/accessed", metadata: { mask: 32, offset: 64 } },
])("retains incomplete traces and metadata conflicts for transaction qualification ($reason)", async ({ reason, metadata }) => {
	const { tail, frame, image, begin, finish, brokerReq, exit } = executionTrace();
	image("/tools/worker");
	for (const result of [-512, -2]) finish(begin(262, 0x1021, [-100, 0, 0, 0], ["/tools/missing"]), result);
	if (metadata) {
		for (const value of [1, 2]) {
			const key = begin(332, 0x1021, [-100, 0, 0, metadata.mask], ["/work/alias"]);
			brokerReq(key, 332); frame(1, key, Buffer.from(reason.slice("metadata_changed:".length))); frame(4, key, Buffer.alloc(24));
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
	const { tail, frame, image, begin, finish, brokerReq, exit } = executionTrace();
	image("/tools/reader");
	for (const [target, atime, mtime, open] of [
		["/work/armed", 10n, 10n, true],
		["/work/primed", 20n, 10n, true],
		["/work/unopened", 10n, 10n, false],
	] as const) {
		const key = begin(332, 0x1021, [-100, 0, 0, 0x7ff], [target]);
		brokerReq(key, 332); frame(1, key, Buffer.from(target)); frame(4, key, Buffer.alloc(24));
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
		{ path: "/work/inside/regular/dst", role: "input", lookupFailure: "ENOTDIR" },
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
		expect(() => source.inputs).toThrow(diagnostic);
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
	store: ProvenanceCertificateStore, registry: ProcessHandoffRegistry, text: string,
) {
	const data = await store.artifacts.put(text);
	const certificate = sealProcessCertificate({
		...PROCESS_CERTIFICATE,
		prototype: { ...PROCESS_CERTIFICATE.prototype, argvDigest: sha256Digest(text) },
		result: { ...PROCESS_CERTIFICATE.result, journal: [{ kind: "output", sequence: 0, fd: 1, data }] },
	});
	const scope = { sessionID: "s1", turnID: "t1" };
	const key = certificate.weakKey;
	const work = await registry.acquire({
		key, scope, lookup: async () => undefined,
		producer: { executablePath: certificate.prototype.executablePath, ownership: new ProcessHandoffOwnership() },
	});
	if (work.kind !== "work") throw new Error("expected a new producer");
	expect(await registry.publish(key, work.work, certificate)).toBe(true);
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
		return { owner: hit.producer.ownership, output: hit.plan.artifacts.read(event.data), settle: hit.settle };
	};
}

test("shared child claims hold a replayed whole output until exactly one sink commit succeeds", async () => {
	await using store = disposable(new ProvenanceCertificateStore(await directories.create()));
	await using registry = disposable(new ProcessHandoffRegistry(store, 1024 * 1024));
	const sink = path.join(await directories.create(), "stdout");
	await writeFile(sink, "");
	const consume = await publishOutput(store, registry, "42");
	const { owner, output, settle } = await consume();
	const first = owner.claimChild()!;
	const second = owner.claimChild()!;
	first(false);
	first(true);
	await expect(owner.commit(async () => 0)).rejects.toThrow("already claimed");
	second(false);
	await expect(
		owner.commit(async () => {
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
	const runs = [owner.commit(apply), owner.commit(apply)];
	expect(owner.claimChild()).toBeUndefined();
	expect(owner.pendingWhole).toBeDefined();
	result.resolve();
	expect(await Promise.all(runs)).toEqual([42, 42]);
	expect(await readFile(sink, "utf8")).toBe("42");
	expect(owner.pendingWhole).toBeUndefined();
	expect(owner.wholeClaimed).toBe(true);
	settle?.(true);
	const partial = await (await publishOutput(store, registry, "partial"))();
	partial.owner.claimChild()!(true);
	await expect(partial.owner.commit(apply)).rejects.toThrow("partially consumed");
	expect(await readFile(sink, "utf8")).toBe("42");
	partial.settle?.(false);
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
		records: [{ pid: 42, lines: journal }],
		journal: () => journal,
		read: async () => ({
			records: [{ pid: 42, lines: journal }],
			writes: [],
			blockingTaints: [],
			metadataChangedPaths: [],
			readPaths: new Set(),
			listedPaths: new Set(),
			writtenPaths: new Set(),
			unsafe: false,
			complete: true,
		}),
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
		const logPath = path.join(os.tmpdir(), `pi-ovl-gxx-${process.pid}-${Date.now()}.log`);
		const nestedTmpPath = path.join(os.tmpdir(), `pi-nested-tmp-${process.pid}-${Date.now()}.txt`);
		onTestFinished(async () => {
			await rm(logPath, { force: true }).catch(() => {});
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
			const runSpec = async (command: string, id: string, extra?: Record<string, unknown>) => {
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
					...extra,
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
			await fixture.tool.execute("actor-make", { command: `make -j2 >${logPath} 2>&1` });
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

			// 5. Intra-tree non-blocking flock(-EAGAIN) on an ephemeral file created & locked inside the same
			//    process tree (e.g. parent/child JVM hsperfdata) must remain adoptable without false taint:ipc.
			const intraLockCmd = [
				"python3 - <<'PY'",
				"import errno, fcntl, os, subprocess, sys, tempfile",
				"fd, p = tempfile.mkstemp(prefix='pi-intratree-lock-')",
				"child_code = 'import errno, fcntl, sys\\nf = open(sys.argv[1], \"rb\")\\ntry:\\n    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)\\n    sys.exit(2)\\nexcept OSError as e:\\n    assert e.errno in (errno.EAGAIN, errno.EWOULDBLOCK)\\nf.close()'",
				"try:",
				"    fcntl.flock(fd, fcntl.LOCK_EX)",
				"    subprocess.run([sys.executable, '-c', child_code, p], check=True)",
				"    print('intratree-ok')",
				"finally:",
				"    os.close(fd)",
				"    os.unlink(p)",
				"PY",
			].join("\n");
			const b5 = await runSpec(intraLockCmd, "spec-intratree-lock");
			try {
				expect(b5.output?.isError, JSON.stringify(b5.output)).toBe(false);
				expect(b5.effectFree).toBe(true);
				const v5 = await b5.validate!();
				expect(v5.status, JSON.stringify(v5)).toBe("valid");
			} finally {
				await b5.dispose();
			}

			// 6. Non-O_EXCL O_CREAT inside an already-existing /tmp directory (private overlay) with parent/child
			//    flock(-EAGAIN) and unlink before exit must stay adoptable, while unlinking a pre-existing host /tmp
			//    file via the same flags must not be treated as ephemeral.
			const existingTmpDir = await mkdtemp(path.join(os.tmpdir(), "pi-nonexcl-tmp-"));
			const preExistingHostFile = path.join(existingTmpDir, "preexisting.dat");
			await writeFile(preExistingHostFile, "host-data\n", "utf8");
			try {
				const nonExclNewTarget = path.join(existingTmpDir, `new-${process.pid}.dat`);
				const nonExclCmd = [
					"python3 - <<'PY'",
					"import errno, fcntl, os, subprocess, sys",
					`p = ${JSON.stringify(nonExclNewTarget)}`,
					"child_code = 'import errno, fcntl, sys\\nf = open(sys.argv[1], \"rb\")\\ntry:\\n    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)\\n    sys.exit(2)\\nexcept OSError as e:\\n    assert e.errno in (errno.EAGAIN, errno.EWOULDBLOCK)\\nf.close()'",
					"fd = os.open(p, os.O_RDWR | os.O_CREAT, 0o600)",
					"try:",
					"    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)",
					"    subprocess.run([sys.executable, '-c', child_code, p], check=True)",
					"    print('nonexcl-ok')",
					"finally:",
					"    os.close(fd)",
					"    os.unlink(p)",
					"PY",
				].join("\n");
				const b6 = await runSpec(nonExclCmd, "spec-nonexcl-tmp-lock");
				try {
					expect(b6.output?.isError, JSON.stringify(b6.output)).toBe(false);
					expect(b6.effectFree).toBe(true);
					const v6 = await b6.validate!();
					expect(v6.status, JSON.stringify(v6)).toBe("valid");
				} finally {
					await b6.dispose();
				}

				const preExistingCmd = [
					"python3 - <<'PY'",
					"import os",
					`p = ${JSON.stringify(preExistingHostFile)}`,
					"fd = os.open(p, os.O_RDWR | os.O_CREAT, 0o600)",
					"os.close(fd)",
					"os.unlink(p)",
					"print('removed-preexisting')",
					"PY",
				].join("\n");
				const b7 = await runSpec(preExistingCmd, "spec-preexisting-tmp-unlink");
				try {
					expect(b7.output?.isError, JSON.stringify(b7.output)).toBe(false);
					const v7 = await b7.validate!();
					expect(b7.effectFree, JSON.stringify({ v7, output: b7.output })).toBe(false);
					expect(v7.status, JSON.stringify(v7)).toBe("valid");
					await b7.commit();
					expect(existsSync(preExistingHostFile)).toBe(false);
				} finally {
					await b7.dispose();
				}
			} finally {
				await rm(existingTmpDir, { recursive: true, force: true }).catch(() => undefined);
			}

			// 8. Ephemeral /tmp writes followed by stat("/tmp") in the same or a subsequent child process must not
			//    fail with metadata_after_write or stale /tmp mtime from the private mount-namespace overlay.
			const b8a = await runSpec(
				`python3 -c 'import os, tempfile; p=tempfile.mkdtemp(dir="/tmp"); os.rmdir(p); os.stat("/tmp")'`,
				"spec-tmp-stat-after-mkdtemp",
			);
			try {
				expect(b8a.output?.isError, JSON.stringify(b8a.output)).toBe(false);
				const v8a = await b8a.validate!();
				expect(v8a.status, JSON.stringify(v8a)).toBe("valid");
			} finally {
				await b8a.dispose();
			}
			const b8b = await runSpec(
				`python3 -c 'import os, tempfile; p=tempfile.mkdtemp(dir="/tmp"); os.rmdir(p)' && python3 -c 'import os; os.stat("/tmp")'`,
				"spec-tmp-stat-in-next-child",
			);
			try {
				expect(b8b.output?.isError, JSON.stringify(b8b.output)).toBe(false);
				const v8b = await b8b.validate!();
				expect(v8b.status, JSON.stringify(v8b)).toBe("valid");
			} finally {
				await b8b.dispose();
			}

			// 9. Parallel children writing workspace files inside an enclosing shell pipeline must not leak an
			//    isolated child's pipe taint:ipc into the enclosing command whose own trace owns the pipeline.
			const b9 = await runSpec(
				`(python3 -c 'open("p1.txt","w").write("a")' & python3 -c 'open("p2.txt","w").write("b")' & wait; echo done) | cat`,
				"spec-parallel-pipeline-no-ipc-leak",
			);
			try {
				expect(b9.output?.isError, JSON.stringify(b9.output)).toBe(false);
				const v9 = await b9.validate!();
				expect(v9.status, JSON.stringify(v9)).toBe("valid");
			} finally {
				await b9.dispose();
			}
			// 10. Irrevocable excluded-directory write to a path absent on host (e.g. .git/config.lock or another
			//     excluded dir created without O_EXCL / renamed) must trigger live online onUnadoptable before exit,
			//     whereas an exclusive O_CREAT|O_EXCL + unlink cycle inside an excluded dir must not false-positive.
			await mkdir(path.join(fixture.workspace, ".excluded_dir"), { recursive: true });
			const excludedCfg = resolveSpeculativeConfig({
				filesystem: { excludes: [...cfg.filesystem.excludes, ".excluded_dir"] },
				processReuse: cfg.processReuse,
			});
			await withSpeculativeConfig(excludedCfg, async () => {
				const onlineReasons: string[] = [];
				let onlineHitAt: number | undefined;
				let stopWatch10: (() => void) | undefined;
				const watchSignal10 = new AbortController();
				const b10Start = performance.now();
				const b10a = await runSpec(
					`python3 -c 'import os, time; fd = os.open(".excluded_dir/custom.lock", os.O_WRONLY | os.O_CREAT, 0o600); os.write(fd, b"x"); os.close(fd); time.sleep(0.35); os.unlink(".excluded_dir/custom.lock")'`,
					"spec-excluded-online-irrevocable",
					{
						onUnadoptable: (reason: string) => {
							if (onlineHitAt === undefined) onlineHitAt = performance.now() - b10Start;
							onlineReasons.push(reason);
						},
						onActorWait: (watch: (s: AbortSignal, o?: { readonly boost?: boolean }) => (() => void) | void) => {
							stopWatch10 = watch(watchSignal10.signal) ?? undefined;
						},
					},
				);
				const b10Total = performance.now() - b10Start;
				try {
					watchSignal10.abort();
					stopWatch10?.();
					expect(b10a.output?.isError, JSON.stringify(b10a.output)).toBe(false);
					expect(
						onlineReasons.some((r) => r.startsWith("top_evidence:mutable:") && r.endsWith(".excluded_dir/custom.lock")),
						`onlineReasons=${JSON.stringify(onlineReasons)} hitAt=${onlineHitAt} total=${b10Total}`,
					).toBe(true);
					expect(onlineHitAt).toBeLessThan(b10Total - 50);
				} finally {
					await b10a.dispose();
				}
				const onlineReasonsExcl: string[] = [];
				let stopWatch10b: (() => void) | undefined;
				const watchSignal10b = new AbortController();
				const b10b = await runSpec(
					`python3 -c 'import os, time; fd = os.open(".excluded_dir/ephemeral.lock", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600); os.write(fd, b"x"); os.close(fd); time.sleep(0.15); os.unlink(".excluded_dir/ephemeral.lock")'`,
					"spec-excluded-online-ephemeral-ok",
					{
						onUnadoptable: (reason: string) => onlineReasonsExcl.push(reason),
						onActorWait: (watch: (s: AbortSignal, o?: { readonly boost?: boolean }) => (() => void) | void) => {
							stopWatch10b = watch(watchSignal10b.signal) ?? undefined;
						},
					},
				);
				try {
					watchSignal10b.abort();
					stopWatch10b?.();
					expect(b10b.output?.isError, JSON.stringify(b10b.output)).toBe(false);
					expect(onlineReasonsExcl).toEqual([]);
					const v10b = await b10b.validate!();
					expect(v10b.status, JSON.stringify(v10b)).toBe("valid");
				} finally {
					await b10b.dispose();
				}
			});
		});
	},
);

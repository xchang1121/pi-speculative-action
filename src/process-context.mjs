// @ts-check

import fs from "node:fs";
import { readFile } from "node:fs/promises";
import { speculativeConfig } from "./config-schema.ts";
import { ensureNativeFilesystem, nativeFilesystem } from "./process-startup.mjs";
/** @typedef {import("./provenance-certificate.js").InheritedFileDescriptor["type"]} DescriptorType */
/** @type {Readonly<Record<string, RegExp>>} */
const STATUS_FIELD_PATTERNS = {
	Uid: /^Uid:\s*(.*)$/m,
	Gid: /^Gid:\s*(.*)$/m,
	Groups: /^Groups:\s*(.*)$/m,
	SigBlk: /^SigBlk:\s*(.*)$/m,
	SigIgn: /^SigIgn:\s*(.*)$/m,
	Umask: /^Umask:\s*(.*)$/m,
	Cpus_allowed_list: /^Cpus_allowed_list:\s*(.*)$/m,
	Mems_allowed_list: /^Mems_allowed_list:\s*(.*)$/m,
};
/** @param {string} status @param {keyof typeof STATUS_FIELD_PATTERNS} name */
function statusField(status, name) {
	const value = STATUS_FIELD_PATTERNS[name].exec(status)?.[1];
	if (value === undefined) throw new Error(`held process status lacks ${name}`);
	return value.trim();
}
/** @type {ReadonlyMap<bigint, DescriptorType>} */
const descriptorTypes = new Map([
	[0o010000n, "pipe"],
	[0o140000n, "socket"],
	[0o020000n, "device"],
	[0o100000n, "regular"],
]);
/** @typedef {{
 * readonly policy: number, readonly priority: number, readonly nice: number,
 * readonly cpus: string, readonly memoryNodes: string, readonly resetOnFork?: "unprobed"
 * }} ProcessSchedulingContext */
/** @typedef {{
 * readonly key: string, readonly umask: number,
 * readonly scheduling: ProcessSchedulingContext,
 * readonly descriptorTypes: readonly [DescriptorType, DescriptorType, DescriptorType],
 * readonly outputEndpoints: readonly [string, string]
 * }} ProcessExecutionContext */
/** @typedef {{ readonly outputRoute: readonly [0 | 1 | 2, 0 | 1 | 2], readonly closeStdin?: boolean,
 * readonly outputPipes?: readonly [boolean, boolean], readonly outputFlags?: readonly [number, number], readonly stackLimit?: string }} ProcessLaunchOptions */
/** @typedef {Record<"dev" | "ino" | "mode" | "uid" | "gid" | "rdev", string>} RawStat */
/** @typedef {readonly string[] & { readonly _checked?: readonly (readonly [import("node:fs").BigIntStats, string, DescriptorType] | undefined)[] }} CheckedDescriptors */
/**
 * Verify that `/proc/<pid>/fd` holds only replayable stdio descriptors before any heavier inspection or store lookup.
 * @param {number} pid
 * @param {readonly string[]} [inheritedDescriptors]
 * @returns {CheckedDescriptors}
 */
export function checkReplayableDescriptors(pid, inheritedDescriptors = fs.readdirSync(`/proc/${pid}/fd`)) {
	if (
		inheritedDescriptors.some((name) => !/^\d+$/.test(name)) ||
		!inheritedDescriptors.includes("1") ||
		!inheritedDescriptors.includes("2")
	)
		throw new Error("held process has unmodeled inherited descriptors");
	const root = `/proc/${pid}`;
	const maxEndpoint = speculativeConfig().processReuse.endpointCharacters;
	/** @type {(readonly [import("node:fs").BigIntStats, string, DescriptorType] | undefined)[]} */
	const checked = [undefined, undefined, undefined];
	for (const fd of [0, 1, 2]) {
		if (fd === 0 && !inheritedDescriptors.some((name) => Number(name) === 0)) continue;
		const metadata = fs.statSync(`${root}/fd/${fd}`, { bigint: true });
		const type = descriptorTypes.get(metadata.mode & 0o170000n) ?? "other";
		const endpoint = fs.readlinkSync(`${root}/fd/${fd}`);
		if (fd === 0) {
			if (type !== "device" && type !== "pipe" && type !== "socket")
				throw new Error("held process descriptors are not replayable");
		} else if (
			endpoint.length > maxEndpoint ||
			(type !== "pipe" && type !== "socket" && type !== "regular" && !(type === "device" && endpoint === "/dev/null"))
		)
			throw new Error("held process descriptors are not replayable");
		checked[fd] = [metadata, endpoint, type];
	}
	return Object.assign([...inheritedDescriptors], { _checked: checked });
}
/** @param {import("node:fs").BigIntStats} metadata @returns {RawStat} */
function rawStatFields(metadata) {
	return /** @type {RawStat} */ (
		Object.fromEntries(
			["dev", "ino", "mode", "uid", "gid", "rdev"].map((name) => [
				name,
				String(metadata[/** @type {keyof typeof metadata} */ (name)]),
			]),
		)
	);
}
/**
 * Shared context builder guaranteeing bit-for-bit identical `JSON.stringify(semantic)` key order
 * across `/proc/<pid>` inspection and kernel `PI_EXEC_CONTEXT` decoding.
 * @param {{
 *   rlimits: string[][],
 *   credentials: { uid: number, euid: number, gid: number, egid: number, groups: number[] },
 *   systemMetadata: RawStat,
 *   signals: { blocked: string, ignored: string },
 *   scheduling: ProcessSchedulingContext,
 *   descriptors: { fd: number, type: DescriptorType, flags: number, alias: string | number, endpoint?: string }[],
 *   umask: number,
 *   outputEndpoints: readonly [string, string],
 * }} raw
 * @returns {ProcessExecutionContext}
 */
function buildProcessContextFromRaw(raw) {
	const semantic = {
		executionDomain: "ptrace",
		rlimits: raw.rlimits,
		credentials: raw.credentials,
		systemMetadata: raw.systemMetadata,
		signals: raw.signals,
		scheduling: raw.scheduling,
		descriptors: raw.descriptors,
	};
	return {
		...contextKeys(semantic),
		scheduling: raw.scheduling,
		umask: raw.umask,
		outputEndpoints: raw.outputEndpoints,
	};
}
const RLIM_NAMES = [
	"Max cpu time", "Max file size", "Max data size", "Max stack size",
	"Max core file size", "Max resident set", "Max processes", "Max open files",
	"Max locked memory", "Max address space", "Max file locks", "Max pending signals",
	"Max msgqueue size", "Max nice priority", "Max realtime priority", "Max realtime timeout",
];
const RLIM_INF = 0xffffffffffffffffn;
/** @param {string} sysfsPath @returns {number | undefined} */
function readPossibleBitLimit(sysfsPath) {
	try {
		const text = fs.readFileSync(sysfsPath, "utf8").trim();
		if (!text) return undefined;
		const last = text.split(",").at(-1)?.split("-").at(-1);
		const maxId = last !== undefined ? Number(last) : NaN;
		return Number.isSafeInteger(maxId) && maxId >= 0 ? maxId + 1 : undefined;
	} catch {
		return undefined;
	}
}
/** @type {{ readonly cpus?: number, readonly nodes?: number } | undefined} */
let cachedBitLimits;
function kernelMaskBitLimits() {
	return (cachedBitLimits ??= {
		cpus: readPossibleBitLimit("/sys/devices/system/cpu/possible"),
		nodes: readPossibleBitLimit("/sys/devices/system/node/possible"),
	});
}
/** @param {number} sdev @returns {bigint} */
export function unpackKernelDevice(sdev) {
	const maj = BigInt(sdev >>> 20);
	const min = BigInt(sdev & 0xfffff);
	return ((maj & 0xfffn) << 8n) | (min & 0xffn) | ((min & ~0xffn) << 12n) | ((maj & ~0xfffn) << 32n);
}
/**
 * Build an exact `ProcessExecutionContext` from kernel `PI_EXEC_CONTEXT` data without stopping the child.
 * @param {{
 *   fds: readonly (readonly [bigint, number, number, number] | undefined)[],
 *   flags: number, umask: number, uid: number, euid: number, gid: number, egid: number,
 *   groups: readonly number[], sigBlk: bigint, sigIgn: bigint, rlim: readonly bigint[],
 *   policy: number, priority: number, nice: number, cpumask: Buffer, nodemask: Buffer,
 * }} raw
 * @param {import("node:fs").BigIntStats} devNullStat
 * @param {import("node:fs").BigIntStats} [shellStat]
 * @returns {ProcessExecutionContext | undefined}
 */
export function buildKernelExecContext(raw, devNullStat, shellStat = fs.statSync("/bin/sh", { bigint: true })) {
	if ((raw.policy & ~0x40000000) === 6 || raw.rlim.length !== 32) return undefined;
	/** @type {[string, string]} */
	const outputEndpoints = ["", ""];
	const descriptors = [];
	for (const fd of [0, 1, 2]) {
		const info = raw.fds[fd];
		if (!info) {
			if (fd !== 0) return undefined;
			descriptors.push({ fd: 0, type: /** @type {DescriptorType} */ ("closed"), flags: 0, alias: "closed:0" });
			continue;
		}
		const [ino, sdev, mode, fflags] = info;
		const dev = unpackKernelDevice(sdev);
		const type = descriptorTypes.get(BigInt(mode & 0o170000)) ?? "other";
		const parsedFlags = (fflags >>> 0) & ~0o2000000;
		let endpoint;
		if (type === "pipe") endpoint = `pipe:[${ino}]`;
		else if (type === "socket") endpoint = `socket:[${ino}]`;
		else if (type === "device" && (raw.flags & (1 << fd)) !== 0 && dev === devNullStat.dev && ino === devNullStat.ino)
			endpoint = "/dev/null";
		else return undefined;
		if (fd) outputEndpoints[fd - 1] = endpoint;
		descriptors.push({
			fd,
			type,
			flags: parsedFlags,
			alias: type === "device" ? "/dev/null" : `${dev}:${ino}`,
			...(type === "device" ? { endpoint } : {}),
		});
	}
	const rlimits = RLIM_NAMES.map((name, i) => {
		const soft = raw.rlim[i * 2] === RLIM_INF ? "unlimited" : String(raw.rlim[i * 2]);
		const hard = raw.rlim[i * 2 + 1] === RLIM_INF ? "unlimited" : String(raw.rlim[i * 2 + 1]);
		if (i === 4) return [name, soft];
		return soft.length >= 20 ? [name, `${soft} ${hard}`] : [name, soft, hard];
	});
	const groups = [...raw.groups];
	if (!groups.includes(raw.egid)) groups.push(raw.egid);
	groups.sort((a, b) => a - b);
	const limits = kernelMaskBitLimits();
	const scheduling = {
		policy: raw.policy,
		priority: raw.priority,
		nice: raw.nice,
		cpus: formatCpuList(raw.cpumask, limits.cpus),
		memoryNodes: raw.nodemask.length ? formatCpuList(raw.nodemask, limits.nodes) : "0",
	};
	return buildProcessContextFromRaw({
		rlimits,
		credentials: { uid: raw.uid, euid: raw.euid, gid: raw.gid, egid: raw.egid, groups },
		systemMetadata: rawStatFields(shellStat),
		signals: {
			blocked: raw.sigBlk.toString(16).padStart(16, "0"),
			ignored: raw.sigIgn.toString(16).padStart(16, "0"),
		},
		scheduling,
		descriptors,
		umask: raw.umask,
		outputEndpoints,
	});
}
/**
 * Synchronous implementation of {@link captureProcessContext} once native scheduling probing is initialized.
 * @param {number} pid
 * @param {CheckedDescriptors} inheritedDescriptors
 * @param {boolean} [requireReplayable]
 * @param {typeof nativeFilesystem} [native]
 * @param {string} [statusText]
 * @returns {ProcessExecutionContext}
 */
export function captureProcessContextSync(
	pid,
	inheritedDescriptors,
	requireReplayable = false,
	native = nativeFilesystem,
	statusText,
) {
	if (requireReplayable) inheritedDescriptors = checkReplayableDescriptors(pid, inheritedDescriptors);
	else if (
		inheritedDescriptors.some((name) => !/^\d+$/.test(name)) ||
		!inheritedDescriptors.includes("1") ||
		!inheritedDescriptors.includes("2")
	) {
		throw new Error("held process has unmodeled inherited descriptors");
	}
	const root = `/proc/${pid}`;
	const checked = inheritedDescriptors._checked;
	/** @type {[string, string]} */
	const outputEndpoints = ["", ""];
	const descriptors = [0, 1, 2].map((fd) => {
		if (fd === 0 && !inheritedDescriptors.some((name) => Number(name) === 0))
			return { fd, type: /** @type {DescriptorType} */ ("closed"), flags: 0, alias: "closed:0" };
		const cached = checked?.[fd];
		const metadata = cached ? cached[0] : fs.statSync(`${root}/fd/${fd}`, { bigint: true });
		const endpoint = cached ? cached[1] : fs.readlinkSync(`${root}/fd/${fd}`);
		const type = cached ? cached[2] : (descriptorTypes.get(metadata.mode & 0o170000n) ?? "other");
		const fdinfo = fs.readFileSync(`${root}/fdinfo/${fd}`, "utf8");
		const flags = /^flags:\s*([0-7]+)/m.exec(fdinfo)?.[1];
		if (!flags) throw new Error(`held descriptor ${fd} flags unavailable`);
		const parsedFlags = Number.parseInt(flags, 8) & ~0o2000000;
		if ((!fd && type === "device" && endpoint !== "/dev/null") ||
			(fd > 0 && type === "regular" && (parsedFlags & 3) === 0))
			throw new Error("held process descriptors are not replayable");
		if (fd) outputEndpoints[fd - 1] = endpoint;
		return {
			fd,
			type,
			flags: parsedFlags,
			alias: type === "device" && endpoint === "/dev/null" ? endpoint : `${metadata.dev}:${metadata.ino}`,
			...(type === "device" ? { endpoint } : {}),
		};
	});
	const status = statusText ?? fs.readFileSync(`${root}/status`, "utf8");
	const limits = fs.readFileSync(`${root}/limits`, "utf8");
	const processStat = fs.readFileSync(`${root}/stat`, "utf8");
	const shell = fs.statSync("/bin/sh", { bigint: true });
	const uid = numbers(statusField(status, "Uid"));
	const gid = numbers(statusField(status, "Gid"));
	const groups = numbers(statusField(status, "Groups"));
	if (uid.length !== 4 || gid.length !== 4) throw new Error("held process credentials are incomplete");
	if (!groups.includes(gid[1])) groups.push(gid[1]);
	groups.sort((left, right) => left - right);
	const scheduling = parseProcessScheduling(pid, status, processStat, native);
	return buildProcessContextFromRaw({
		// Core's hard cap is confinement; observing it is guarded by the trace.
		rlimits: limits
			.trim()
			.split("\n")
			.slice(1)
			.map((line) =>
				line
					.trim()
					.split(/\s{2,}/)
					.slice(0, line.startsWith("Max core file size") ? 2 : 3),
			),
		credentials: {
			uid: uid[0],
			euid: uid[1],
			gid: gid[0],
			egid: gid[1],
			groups,
		},
		systemMetadata: rawStatFields(shell),
		signals: { blocked: statusField(status, "SigBlk"), ignored: statusField(status, "SigIgn") },
		scheduling,
		descriptors,
		umask: Number.parseInt(statusField(status, "Umask"), 8),
		outputEndpoints,
	});
}
/**
 * Read the kernel context while the Actor image is stopped or its dispatcher waits for the owner.
 * The caller owns the inherited table: ptrace observes it after exec. Endpoint aliases below describe
 * buffered stdio routing, not general open-file-description identity.
 * @param {number} pid
 * @param {CheckedDescriptors} inheritedDescriptors
 * @param {boolean} [requireReplayable]
 * @param {string} [statusText]
 * @returns {Promise<ProcessExecutionContext>}
 */
export async function captureProcessContext(pid, inheritedDescriptors, requireReplayable = false, statusText) {
	const native = nativeFilesystem ?? (await ensureNativeFilesystem().catch(() => undefined));
	return captureProcessContextSync(pid, inheritedDescriptors, requireReplayable, native, statusText);
}
/**
 * @param {number} pid
 * @param {string} status
 * @param {string} processStat
 * @param {typeof nativeFilesystem} native
 * @returns {ProcessSchedulingContext}
 */
function parseProcessScheduling(pid, status, processStat, native) {
	const statFields = processStat.slice(processStat.lastIndexOf(") ") + 2).trim().split(/\s+/);
	const nice = Number(statFields[16]);
	const statPriority = Number(statFields[37]);
	const statPolicy = Number(statFields[38]);
	if (
		!Number.isSafeInteger(nice) ||
		!Number.isSafeInteger(statPriority) ||
		statPriority < 0 ||
		!Number.isSafeInteger(statPolicy) ||
		statPolicy < 0
	) {
		throw new Error("held process scheduling metadata is invalid");
	}
	let policy = statPolicy;
	let priority = statPriority;
	let probed = false;
	if (native) {
		try {
			const sample = probeNativeScheduling(native, pid);
			if (sample) {
				policy = sample.policy;
				priority = sample.priority;
				probed = true;
			}
		} catch {
			// Fall back to procfs scheduling fields when the native helper lacks the probe.
		}
	}
	if ((policy & ~0x40000000) === 6) {
		throw new Error("held process has unmodeled deadline scheduler");
	}
	return {
		policy,
		priority,
		nice,
		cpus: statusField(status, "Cpus_allowed_list"),
		memoryNodes: statusField(status, "Mems_allowed_list"),
		...(probed ? {} : { resetOnFork: /** @type {const} */ ("unprobed") }),
	};
}
const schedProbeBuffer = Buffer.alloc(2064);
/**
 * Synchronously probe and copy kernel scheduling attributes before any async suspension.
 * @param {NonNullable<typeof nativeFilesystem>} native
 * @param {number} targetPid
 */
function probeNativeScheduling(native, targetPid) {
	schedProbeBuffer.writeInt32LE(targetPid, 0);
	if (native(-17, schedProbeBuffer) !== 0) return undefined;
	const maskLen = schedProbeBuffer.readInt32LE(12);
	return {
		policy: schedProbeBuffer.readInt32LE(0),
		priority: schedProbeBuffer.readInt32LE(4),
		nice: schedProbeBuffer.readInt32LE(8),
		cpus: formatCpuList(schedProbeBuffer.subarray(16, 16 + maskLen)),
	};
}
/**
 * Format an active CPU or NUMA mask into canonical list notation matching procfs `*_allowed_list`.
 * @param {Buffer} mask
 * @param {number} [maxBits]
 * @returns {string}
 */
function formatCpuList(mask, maxBits) {
	/** @type {string[]} */
	const ranges = [];
	let rangeStart = -1;
	const rawBits = mask.length * 8;
	const totalBits = maxBits !== undefined ? Math.min(rawBits, maxBits) : rawBits;
	for (let bit = 0; bit <= totalBits; bit++) {
		const set = bit < totalBits && (mask[bit >> 3] & (1 << (bit & 7))) !== 0;
		if (set && rangeStart < 0) rangeStart = bit;
		else if (!set && rangeStart >= 0) {
			ranges.push(rangeStart === bit - 1 ? `${rangeStart}` : `${rangeStart}-${bit - 1}`);
			rangeStart = -1;
		}
	}
	return ranges.join(",");
}
/** @param {string} status */
function extractMemoryNodes(status) {
	return /^Mems_allowed_list:\s*(.*)$/m.exec(status)?.[1]?.trim() ?? "";
}
/**
 * @param {number} pid
 * @returns {Promise<ProcessSchedulingContext>}
 */
export async function captureProcessScheduling(pid) {
	const native = nativeFilesystem ?? (await ensureNativeFilesystem().catch(() => undefined));
	if (native) {
		try {
			const sample = probeNativeScheduling(native, pid === process.pid ? 0 : pid);
			if (sample) {
				if ((sample.policy & ~0x40000000) === 6) {
					throw new Error("held process has unmodeled deadline scheduler");
				}
				const status =
					pid === process.pid
						? fs.readFileSync("/proc/self/status", "utf8")
						: await readFile(`/proc/${pid}/status`, "utf8");
				return {
					...sample,
					memoryNodes: extractMemoryNodes(status),
				};
			}
		} catch (error) {
			if (error instanceof Error && error.message.includes("deadline scheduler")) throw error;
		}
	}
	const root = `/proc/${pid}`;
	const [status, processStat] = await Promise.all([
		readFile(`${root}/status`, "utf8"),
		readFile(`${root}/stat`, "utf8"),
	]);
	return parseProcessScheduling(pid, status, processStat, native);
}
/**
 * @template {{ readonly policy: number, readonly priority: number, readonly nice?: number }} T
 * @param {T} scheduling
 * @returns {T}
 */
export function forkedProcessScheduling(scheduling) {
	if (!(scheduling.policy & 0x40000000)) return scheduling;
	const basePolicy = scheduling.policy & ~0x40000000;
	const resetsPolicy = basePolicy === 1 || basePolicy === 2;
	return {
		...scheduling,
		policy: resetsPolicy ? 0 : basePolicy,
		priority: 0,
		...(typeof scheduling.nice === "number" ? { nice: Math.max(0, scheduling.nice) } : {}),
	};
}
/** Status flags a launcher sets again on a target's routed outputs (its parent's own, like make's O_APPEND); the rest pin the stream. */
const OUTPUT_STATUS_FLAGS = 0o2000 | 0o4000;
/** @param {ProcessExecutionContext} context @returns {ProcessLaunchOptions} */
export function processLaunchOptions(context) {
	const semantic = JSON.parse(context.key);
	const [, output, error] = semantic.descriptors;
	const flags = /** @type {[number, number]} */ ([
		output.flags & OUTPUT_STATUS_FLAGS,
		error.flags & OUTPUT_STATUS_FLAGS,
	]);
	const pipes = /** @type {[boolean, boolean]} */ (
		context.outputEndpoints.map((endpoint) => /^pipe:\[\d+\]$/.test(endpoint))
	);
	const [stdout, stderr] = context.outputEndpoints;
	return {
		outputRoute: [stdout === "/dev/null" ? 0 : 1, stderr === "/dev/null" ? 0 : stderr === stdout ? 1 : 2],
		closeStdin: context.descriptorTypes[0] === "closed",
		...(pipes.some(Boolean) ? { outputPipes: pipes } : {}),
		...(flags.some(Boolean) ? { outputFlags: flags } : {}),
		stackLimit: semantic.rlimits.find(
			/** @param {string[]} limit */ /** @param {string[]} limit */ (limit) => limit[0] === "Max stack size",
		)[1],
	};
}
/** @param {unknown} value @returns {value is ProcessExecutionContext} */
export function validProcessContext(value) {
	if (!value || typeof value !== "object" || Array.isArray(value)) return false;
	const context = /** @type {Partial<ProcessExecutionContext>} */ (value);
	const types = context.descriptorTypes;
	return (
		typeof context.key === "string" &&
		context.key.length > 0 &&
		Buffer.byteLength(context.key) <= speculativeConfig().processReuse.contextKeyBytes &&
		typeof context.umask === "number" &&
		Number.isSafeInteger(context.umask) &&
		context.umask >= 0 &&
		context.umask <= 0o777 &&
		Array.isArray(types) &&
		types.length === 3 &&
		["device", "closed", "pipe", "socket"].includes(types[0]) &&
		Array.isArray(context.outputEndpoints) &&
		context.outputEndpoints.length === 2 &&
		// Output reaches a stream or writable regular file, or is discarded into /dev/null.
		context.outputEndpoints.every(
			(endpoint, index) =>
				typeof endpoint === "string" &&
				endpoint.length <= speculativeConfig().processReuse.endpointCharacters &&
				(["pipe", "socket", "regular"].includes(types[index + 1]) ||
					(types[index + 1] === "device" && endpoint === "/dev/null")),
		)
	);
}
/** @param {{ credentials: Record<string, unknown>, descriptors: readonly { type: DescriptorType, alias: unknown }[], [key: string]: unknown }} semantic */
function contextKeys(semantic) {
	const aliases = new Map();
	for (const descriptor of semantic.descriptors) {
		if (!aliases.has(descriptor.alias)) aliases.set(descriptor.alias, aliases.size);
		descriptor.alias = aliases.get(descriptor.alias);
	}
	return {
		key: JSON.stringify(semantic),
		descriptorTypes: /** @type {[DescriptorType, DescriptorType, DescriptorType]} */ (
			semantic.descriptors.map(({ type }) => type)
		),
	};
}
/** @param {string} value */
function numbers(value) {
	const result = value ? value.split(/\s+/).map(Number) : [];
	if (result.some((item) => !Number.isSafeInteger(item) || item < 0))
		throw new Error("invalid held process status numbers");
	return result;
}
/** @param {Pick<ProcessExecutionContext, "key">} context */
export function byteStreamContextKey(context) {
	const semantic = JSON.parse(context.key);
	const sigpipe = 1n << 12n;
	if ((BigInt("0x" + semantic.signals.blocked) | BigInt("0x" + semantic.signals.ignored)) & sigpipe) return;
	for (const descriptor of semantic.descriptors)
		if (descriptor.fd === 1 || descriptor.fd === 2) {
			if (descriptor.type === "device" && descriptor.endpoint === "/dev/null") continue;
			if (!["pipe", "socket", "regular"].includes(descriptor.type)) return;
			if (descriptor.type === "regular" && (descriptor.flags & 3) === 0) return;
			descriptor.type = "byte-stream";
			descriptor.flags &= ~(3 | 0x8000 | 0o4000);
			delete descriptor.endpoint;
		}
	return JSON.stringify(semantic);
}
/**
 * Byte-stream context with fd 2 normalized away; valid only for producers with a distinct observed stderr stream
 * that emitted zero bytes on fd 2 and never inspected stream metadata.
 * @param {Pick<ProcessExecutionContext, "key">} context
 */
export function silentStderrContextKey(context) {
	const key = byteStreamContextKey(context);
	if (!key) return;
	const semantic = JSON.parse(key);
	const stderr = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 2);
	if (!stderr) return;
	if (stderr.type !== "byte-stream" && !(stderr.type === "device" && stderr.endpoint === "/dev/null")) return;
	stderr.type = "silent-stderr";
	stderr.flags = 0;
	stderr.alias = "silent-stderr";
	delete stderr.endpoint;
	return JSON.stringify(semantic);
}
/** True only when fd 2 is a distinct observed pipe/socket (neither /dev/null nor aliased to fd 1). @param {Pick<ProcessExecutionContext, "key">} context */
export function hasDistinctObservedStderr(context) {
	const semantic = JSON.parse(context.key);
	const stdout = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 1);
	const stderr = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 2);
	return Boolean(stdout && stderr && ["pipe", "socket", "regular"].includes(stderr.type) && stderr.alias !== stdout.alias);
}
/** True when both fd 1 and fd 2 are observed pipes/sockets/files (neither /dev/null), so zero output events prove zero writes to both streams. @param {Pick<ProcessExecutionContext, "key">} context */
export function hasObservedOutputStreams(context) {
	const semantic = JSON.parse(context.key);
	const stdout = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 1);
	const stderr = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 2);
	return Boolean(
		stdout &&
			stderr &&
			["pipe", "socket", "regular"].includes(stdout.type) &&
			["pipe", "socket", "regular"].includes(stderr.type),
	);
}

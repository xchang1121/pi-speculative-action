// @ts-check

import fs from "node:fs";
import os from "node:os";
import { speculativeConfig } from "./config-schema.ts";
import { sha256Digest } from "./primitives.ts";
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
 * readonly byteStreamKey?: string, readonly silentStderrKey?: string,
 * readonly distinctStderr: boolean, readonly observedOutputs: boolean,
 * readonly launch: ProcessLaunchOptions,
 * readonly scheduling: ProcessSchedulingContext,
 * readonly descriptorTypes: readonly [DescriptorType, DescriptorType, DescriptorType],
 * readonly outputEndpoints: readonly [string, string]
 * }} ProcessExecutionContext */
/** @typedef {{ readonly outputRoute: readonly [0 | 1 | 2, 0 | 1 | 2], readonly closeStdin?: boolean,
 * readonly outputPipes?: readonly [boolean, boolean], readonly outputFlags?: readonly [number, number], readonly stackLimit?: string }} ProcessLaunchOptions */
/** @typedef {Record<"dev" | "ino" | "mode" | "uid" | "gid" | "rdev", string>} RawStat */
/** @typedef {readonly string[] & { readonly _checked?: readonly (readonly [import("node:fs").BigIntStats, string, DescriptorType] | undefined)[] }} CheckedDescriptors */
/** @typedef {{
 * readonly limits?: Buffer,
 * readonly fdinfo?: readonly (string | undefined)[],
 * readonly scheduling?: ProcessSchedulingContext
 * }} PrefetchedProcessContext */
/**
 * Verify that `/proc/<pid>/fd` holds only replayable stdio descriptors before any heavier inspection or store lookup.
 * @param {number} pid
 * @param {readonly string[]} [inheritedDescriptors]
 * @returns {CheckedDescriptors}
 */
export function checkReplayableDescriptors(pid, inheritedDescriptors) {
	const names = inheritedDescriptors ?? fs.readdirSync(`/proc/${pid}/fd`);
	if (
		names.some((name) => !/^\d+$/.test(name)) ||
		!names.includes("1") ||
		!names.includes("2")
	)
		throw new Error("held process has unmodeled inherited descriptors");
	const root = `/proc/${pid}`;
	const maxEndpoint = speculativeConfig().processReuse.endpointCharacters;
	/** @type {(readonly [import("node:fs").BigIntStats, string, DescriptorType] | undefined)[]} */
	const checked = [undefined, undefined, undefined];
	for (const fd of [0, 1, 2]) {
		if (fd === 0 && !names.some((name) => Number(name) === 0)) continue;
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
	return Object.assign([...names], { _checked: checked });
}
/**
 * Synchronous process execution context capture once native scheduling probing is initialized.
 * @param {number} pid
 * @param {CheckedDescriptors} inheritedDescriptors
 * @param {boolean} [requireReplayable]
 * @param {typeof nativeFilesystem} [native]
 * @param {string} [statusText]
 * @param {PrefetchedProcessContext} [prefetched]
 * @returns {ProcessExecutionContext}
 */
export function captureProcessContextSync(
	pid,
	inheritedDescriptors,
	requireReplayable = false,
	native = nativeFilesystem,
	statusText,
	prefetched,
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
		const fdinfo = prefetched?.fdinfo?.[fd] ?? fs.readFileSync(`${root}/fdinfo/${fd}`, "utf8");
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
	/** @param {Readonly<Record<"dev" | "ino" | "mode" | "uid" | "gid" | "rdev", bigint>>} metadata @returns {RawStat} */
	const fields = (metadata) =>
		/** @type {RawStat} */ (
			Object.fromEntries(
				["dev", "ino", "mode", "uid", "gid", "rdev"].map((name) => [
					name,
					String(metadata[/** @type {keyof typeof metadata} */ (name)]),
				]),
			)
		);
	const status = statusText ?? fs.readFileSync(`${root}/status`, "utf8");
	const rlimits = parseProcessLimitsBuffer(prefetched?.limits ?? fs.readFileSync(`${root}/limits`));
	const shell = fs.statSync("/bin/sh", { bigint: true });
	const uid = numbers(statusField(status, "Uid"));
	const gid = numbers(statusField(status, "Gid"));
	const groups = numbers(statusField(status, "Groups"));
	if (uid.length !== 4 || gid.length !== 4) throw new Error("held process credentials are incomplete");
	if (!groups.includes(gid[1])) groups.push(gid[1]);
	groups.sort((left, right) => left - right);
	const scheduling = prefetched?.scheduling ?? resolveProcessScheduling(pid, status, native, () => fs.readFileSync(`${root}/stat`, "utf8"));
	const semantic = {
		executionDomain: "ptrace",
		// Core's hard cap is confinement; observing it is guarded by the trace.
		rlimits,
		credentials: {
			uid: uid[0],
			euid: uid[1],
			gid: gid[0],
			egid: gid[1],
			groups,
		},
		systemMetadata: fields(shell),
		signals: { blocked: statusField(status, "SigBlk"), ignored: statusField(status, "SigIgn") },
		scheduling,
		descriptors,
	};
	return {
		...contextKeys(semantic, outputEndpoints),
		scheduling,
		umask: Number.parseInt(statusField(status, "Umask"), 8),
		outputEndpoints,
	};
}
/** @type {Buffer | undefined} */
let lastLimitsRaw;
/** @type {readonly (readonly string[])[] | undefined} */
let lastLimits;
/** @param {Buffer} raw */
function parseProcessLimitsBuffer(raw) {
	if (lastLimitsRaw && lastLimits && raw.length === lastLimitsRaw.length && raw.equals(lastLimitsRaw)) return lastLimits;
	const rlimits = Object.freeze(
		raw
			.toString("utf8")
			.trim()
			.split("\n")
			.slice(1)
			.map((line) =>
				Object.freeze(
					line
						.trim()
						.split(/\s{2,}/)
						.slice(0, line.startsWith("Max core file size") ? 2 : 3),
				),
			),
	);
	lastLimitsRaw = Buffer.from(raw);
	lastLimits = rlimits;
	return rlimits;
}
/**
 * @param {number} pid
 * @param {string} status
 * @param {typeof nativeFilesystem} native
 * @param {() => string} readStatFallback
 * @returns {ProcessSchedulingContext}
 */
function resolveProcessScheduling(pid, status, native, readStatFallback) {
	if (native) {
		try {
			const sample = probeNativeScheduling(native, pid === process.pid ? 0 : pid);
			if (sample) {
				if ((sample.policy & ~0x40000000) === 6)
					throw new Error("held process has unmodeled deadline scheduler");
				return {
					...sample,
					memoryNodes: /^Mems_allowed_list:\s*(.*)$/m.exec(status)?.[1]?.trim() ?? "",
				};
			}
		} catch (error) {
			if (error instanceof Error && error.message.includes("deadline scheduler")) throw error;
		}
	}
	const processStat = readStatFallback();
	const statFields = processStat.slice(processStat.lastIndexOf(") ") + 2).trim().split(/\s+/);
	const nice = Number(statFields[16]);
	const priority = Number(statFields[37]);
	const policy = Number(statFields[38]);
	if (
		!Number.isSafeInteger(nice) ||
		!Number.isSafeInteger(priority) ||
		priority < 0 ||
		!Number.isSafeInteger(policy) ||
		policy < 0
	) {
		throw new Error("held process scheduling metadata is invalid");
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
		resetOnFork: /** @type {const} */ ("unprobed"),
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
 * Format an active CPU affinity mask into canonical list notation matching procfs Cpus_allowed_list.
 * @param {Buffer} mask
 * @returns {string}
 */
function formatCpuList(mask) {
	/** @type {string[]} */
	const ranges = [];
	let rangeStart = -1;
	const totalBits = mask.length * 8;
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
/**
 * @param {number} pid
 * @param {typeof nativeFilesystem} [native]
 * @param {string} [statusText]
 * @returns {ProcessSchedulingContext}
 */
export function captureProcessSchedulingSync(pid, native = nativeFilesystem, statusText = undefined) {
	const root = pid === process.pid ? "/proc/self" : `/proc/${pid}`;
	const status = statusText ?? fs.readFileSync(`${root}/status`, "utf8");
	return resolveProcessScheduling(pid, status, native, () => fs.readFileSync(`${root}/stat`, "utf8"));
}
/**
 * Canonical dynamic execution identity of the host process for top-level process computations.
 * @param {ProcessSchedulingContext} [scheduling]
 */
export function captureHostProcessIdentitySync(
	scheduling = process.platform === "linux" ? forkedProcessScheduling(captureProcessSchedulingSync(process.pid)) : undefined,
) {
	return {
		umask: process.umask(),
		...(process.platform === "linux" ? { limits: sha256Digest(fs.readFileSync("/proc/self/limits")) } : {}),
		credentials: {
			uid: process.getuid?.(),
			euid: process.geteuid?.(),
			gid: process.getgid?.(),
			egid: process.getegid?.(),
			groups: process.getgroups?.(),
		},
		...(scheduling ? { scheduling } : {}),
		cpuCount: os.availableParallelism(),
		signals: /** @type {const} */ ("node-default"),
	};
}
/**
 * Async variant ensuring the Linux native scheduling helper is loaded before sampling.
 * @param {ProcessSchedulingContext} [scheduling]
 */
export async function captureHostProcessIdentity(scheduling) {
	if (!scheduling && process.platform === "linux") await ensureNativeFilesystem().catch(() => undefined);
	return captureHostProcessIdentitySync(scheduling);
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
const SIGPIPE_BIT = 1n << 12n;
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
/**
 * @param {{
 *   rlimits: readonly (readonly string[])[],
 *   credentials: Record<string, unknown>,
 *   signals: { readonly blocked: string, readonly ignored: string },
 *   descriptors: { fd: number, type: string, flags: number, alias: unknown, endpoint?: string }[],
 *   [key: string]: unknown
 * }} semantic
 * @param {readonly [string, string]} outputEndpoints
 */
function contextKeys(semantic, outputEndpoints) {
	const aliases = new Map();
	for (const descriptor of semantic.descriptors) {
		if (!aliases.has(descriptor.alias)) aliases.set(descriptor.alias, aliases.size);
		descriptor.alias = aliases.get(descriptor.alias);
	}
	const key = JSON.stringify(semantic);
	const descriptorTypes = /** @type {[DescriptorType, DescriptorType, DescriptorType]} */ (
		semantic.descriptors.map(({ type }) => type)
	);
	const [, stdout, stderr] = semantic.descriptors;
	const [stdoutEp, stderrEp] = outputEndpoints;
	const flags = /** @type {[number, number]} */ ([
		stdout.flags & OUTPUT_STATUS_FLAGS,
		stderr.flags & OUTPUT_STATUS_FLAGS,
	]);
	const pipes = /** @type {[boolean, boolean]} */ (
		outputEndpoints.map((endpoint) => /^pipe:\[\d+\]$/.test(endpoint))
	);
	const stackRow = semantic.rlimits.find((limit) => limit[0] === "Max stack size");
	/** @type {ProcessLaunchOptions} */
	const launch = {
		outputRoute: [stdoutEp === "/dev/null" ? 0 : 1, stderrEp === "/dev/null" ? 0 : stderrEp === stdoutEp ? 1 : 2],
		closeStdin: descriptorTypes[0] === "closed",
		...(pipes.some(Boolean) ? { outputPipes: pipes } : {}),
		...(flags.some(Boolean) ? { outputFlags: flags } : {}),
		stackLimit: stackRow?.[1],
	};
	const isStream = (/** @type {string} */ type) => type === "pipe" || type === "socket" || type === "regular";
	const distinctStderr = Boolean(stdout && stderr && isStream(stderr.type) && stderr.alias !== stdout.alias);
	const observedOutputs = Boolean(stdout && stderr && isStream(stdout.type) && isStream(stderr.type));
	/** @type {string | undefined} */
	let byteStreamKey;
	/** @type {string | undefined} */
	let silentStderrKey;
	if (!((BigInt("0x" + semantic.signals.blocked) | BigInt("0x" + semantic.signals.ignored)) & SIGPIPE_BIT)) {
		let valid = true;
		const normalized = semantic.descriptors.map((descriptor) => {
			if (descriptor.fd !== 1 && descriptor.fd !== 2) return descriptor;
			if (descriptor.type === "device" && descriptor.endpoint === "/dev/null") return descriptor;
			if (!isStream(descriptor.type) || (descriptor.type === "regular" && (descriptor.flags & 3) === 0)) {
				valid = false;
				return descriptor;
			}
			const { endpoint: _endpoint, ...rest } = descriptor;
			return { ...rest, type: "byte-stream", flags: descriptor.flags & ~(3 | 0x8000 | 0o4000) };
		});
		if (valid) {
			semantic.descriptors = normalized;
			byteStreamKey = JSON.stringify(semantic);
			const bsStderr = normalized[2];
			if (bsStderr && (bsStderr.type === "byte-stream" || (bsStderr.type === "device" && bsStderr.endpoint === "/dev/null"))) {
				const { endpoint: _stderrEndpoint, ...stderrRest } = bsStderr;
				normalized[2] = { ...stderrRest, type: "silent-stderr", flags: 0, alias: "silent-stderr" };
				silentStderrKey = JSON.stringify(semantic);
			}
		}
	}
	return { key, descriptorTypes, launch, distinctStderr, observedOutputs, byteStreamKey, silentStderrKey };
}
/** @param {string} value */
function numbers(value) {
	const result = value ? value.split(/\s+/).map(Number) : [];
	if (result.some((item) => !Number.isSafeInteger(item) || item < 0))
		throw new Error("invalid held process status numbers");
	return result;
}

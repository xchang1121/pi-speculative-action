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
 * readonly key: string, readonly launchKey: string, readonly umask: number,
 * readonly scheduling: ProcessSchedulingContext,
 * readonly descriptorTypes: readonly [DescriptorType, DescriptorType, DescriptorType],
 * readonly outputEndpoints: readonly [string, string]
 * }} ProcessExecutionContext */
/** @typedef {{ readonly outputRoute: readonly [0 | 1 | 2, 0 | 1 | 2], readonly closeStdin?: boolean,
 * readonly outputPipes?: readonly [boolean, boolean], readonly outputFlags?: readonly [number, number], readonly stackLimit?: string }} ProcessLaunchOptions */
/** @typedef {Record<"dev" | "ino" | "mode" | "uid" | "gid" | "rdev", string>} RawStat */
/** Status flags a launcher sets again on a target's routed outputs (its parent's own, like make's O_APPEND); the rest pin the stream. */
export const OUTPUT_STATUS_FLAGS = 0o2000 | 0o4000;
const FILE_ACCESS_MODE_MASK = 3;
const FILE_WRONLY_MODE = 1;
const FILE_LARGEFILE_FLAG = 0x8000;
const FILE_CLOEXEC_FLAG = 0o2000000;
const REPLAYABLE_FILE_FLAGS =
	FILE_ACCESS_MODE_MASK | FILE_LARGEFILE_FLAG | OUTPUT_STATUS_FLAGS | FILE_CLOEXEC_FLAG;
/** @param {number} flags */
const isReplayableOutputFileFlags = (flags) =>
	(flags & FILE_ACCESS_MODE_MASK) === FILE_WRONLY_MODE && (flags & ~REPLAYABLE_FILE_FLAGS) === 0;
const kcmpPairBuffer = Buffer.allocUnsafe(12);
const eofPipeBuffer = Buffer.allocUnsafe(8);
/**
 * Prove via Linux kcmp(KCMP_FILE) that two fds in `pid` share one kernel open file description.
 * @param {typeof nativeFilesystem} native
 * @param {number} pid
 * @param {number} fd1
 * @param {number} fd2
 * @returns {boolean}
 */
function sameOpenFileDescription(native, pid, fd1, fd2) {
	if (!native) return false;
	kcmpPairBuffer.writeInt32LE(pid, 0);
	kcmpPairBuffer.writeInt32LE(fd1, 4);
	kcmpPairBuffer.writeInt32LE(fd2, 8);
	try {
		return native(-20, kcmpPairBuffer) === 1;
	} catch {
		return false;
	}
}
/**
 * Prove an inherited fd in `pid` is a read-only anonymous pipe with zero writers (POLLHUP) and zero buffered bytes.
 * @param {typeof nativeFilesystem} native
 * @param {number} pid
 * @param {number} fd
 * @returns {boolean}
 */
function isEofPipe(native, pid, fd) {
	if (!native) return false;
	eofPipeBuffer.writeInt32LE(pid, 0);
	eofPipeBuffer.writeInt32LE(fd, 4);
	try {
		return native(-21, eofPipeBuffer) === 1;
	} catch {
		return false;
	}
}
/** @typedef {readonly string[] & { readonly _checked?: readonly (readonly [import("node:fs").BigIntStats, string, DescriptorType, number | undefined] | undefined)[] }} CheckedDescriptors */
/**
 * Verify that `/proc/<pid>/fd` holds only replayable stdio descriptors before any heavier inspection or store lookup.
 * @param {number} pid
 * @param {readonly string[]} [inheritedDescriptors]
 * @param {typeof nativeFilesystem} [native]
 * @returns {CheckedDescriptors}
 */
export function checkReplayableDescriptors(
	pid,
	inheritedDescriptors = fs.readdirSync(`/proc/${pid}/fd`),
	native = nativeFilesystem,
) {
	if (
		inheritedDescriptors.some((name) => !/^\d+$/.test(name) || Number(name) > 2) ||
		!inheritedDescriptors.includes("1") ||
		!inheritedDescriptors.includes("2")
	)
		throw new Error("held process has unmodeled inherited descriptors");
	const root = `/proc/${pid}`;
	const maxEndpoint = speculativeConfig().processReuse.endpointCharacters;
	/** @type {(readonly [import("node:fs").BigIntStats, string, DescriptorType, number | undefined] | undefined)[]} */
	const checked = [undefined, undefined, undefined];
	for (const fd of [0, 1, 2]) {
		if (fd === 0 && !inheritedDescriptors.some((name) => Number(name) === 0)) continue;
		const metadata = fs.statSync(`${root}/fd/${fd}`, { bigint: true });
		const type = descriptorTypes.get(metadata.mode & 0o170000n) ?? "other";
		const endpoint = fs.readlinkSync(`${root}/fd/${fd}`);
		/** @type {number | undefined} */
		let parsedFlags;
		if (fd === 0) {
			if (type !== "device" && !(type === "pipe" && isEofPipe(native, pid, 0)))
				throw new Error("held process descriptors are not replayable");
		} else if (type === "regular") {
			if (endpoint.length > maxEndpoint) throw new Error("held process descriptors are not replayable");
			const fdinfo = fs.readFileSync(`${root}/fdinfo/${fd}`, "utf8");
			const match = /^flags:\s*([0-7]+)/m.exec(fdinfo)?.[1];
			if (!match) throw new Error(`held descriptor ${fd} flags unavailable`);
			parsedFlags = Number.parseInt(match, 8);
			if (!isReplayableOutputFileFlags(parsedFlags)) throw new Error("held process descriptors are not replayable");
		} else if (
			endpoint.length > maxEndpoint ||
			(type !== "pipe" && type !== "socket" && !(type === "device" && endpoint === "/dev/null"))
		)
			throw new Error("held process descriptors are not replayable");
		checked[fd] = [metadata, endpoint, type, parsedFlags];
	}
	if (
		checked[1]?.[2] === "regular" &&
		checked[2]?.[2] === "regular" &&
		checked[1][0].dev === checked[2][0].dev &&
		checked[1][0].ino === checked[2][0].ino &&
		!sameOpenFileDescription(native, pid, 1, 2)
	)
		throw new Error("held process has independent offsets on shared output file");
	return Object.assign([...inheritedDescriptors], { _checked: checked });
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
	if (requireReplayable) inheritedDescriptors = checkReplayableDescriptors(pid, inheritedDescriptors, native);
	else if (
		inheritedDescriptors.some((name) => !/^\d+$/.test(name) || Number(name) > 2) ||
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
		let rawFlags = cached?.[3];
		if (rawFlags === undefined) {
			const fdinfo = fs.readFileSync(`${root}/fdinfo/${fd}`, "utf8");
			const flags = /^flags:\s*([0-7]+)/m.exec(fdinfo)?.[1];
			if (!flags) throw new Error(`held descriptor ${fd} flags unavailable`);
			rawFlags = Number.parseInt(flags, 8);
		}
		const outputEndpoint = type === "regular" ? `file:${metadata.dev}:${metadata.ino}` : endpoint;
		if (fd) outputEndpoints[fd - 1] = outputEndpoint;
		const eofPipe = fd === 0 && type === "pipe" && (Boolean(cached) || isEofPipe(native, pid, 0));
		return {
			fd,
			type,
			flags: rawFlags & ~FILE_CLOEXEC_FLAG,
			alias:
				type === "device" && endpoint === "/dev/null"
					? endpoint
					: eofPipe
						? "eof-pipe:0"
						: `${metadata.dev}:${metadata.ino}`,
			...(type === "device"
				? { endpoint }
				: eofPipe
					? { endpoint: "eof-pipe" }
					: type === "regular"
						? { endpoint: outputEndpoint }
						: {}),
		};
	});
	if (
		descriptors[1].type === "regular" &&
		descriptors[2].type === "regular" &&
		outputEndpoints[0] === outputEndpoints[1] &&
		!sameOpenFileDescription(native, pid, 1, 2)
	)
		throw new Error("held process has independent offsets on shared output file");
	/** @param {import("node:fs").BigIntStats} metadata @returns {RawStat} */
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
	const semantic = {
		executionDomain: "ptrace",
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
		systemMetadata: fields(shell),
		signals: { blocked: statusField(status, "SigBlk"), ignored: statusField(status, "SigIgn") },
		scheduling,
		descriptors,
	};
	return {
		...contextKeys(semantic),
		scheduling,
		umask: Number.parseInt(statusField(status, "Umask"), 8),
		outputEndpoints,
	};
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
/** Reproducible launch state, shared by held-child dispatch and learned bindings. @param {ProcessExecutionContext} context @param {readonly string[]} [endpoints] @returns {ProcessLaunchOptions | undefined} */
export function processLaunchOptions(context, endpoints) {
	if (context.descriptorTypes[0] === "pipe" || context.descriptorTypes[1] === "regular" || context.descriptorTypes[2] === "regular") return;
	const semantic = JSON.parse(context.key);
	const [, output, error] = semantic.descriptors;
	const flags = /** @type {[number, number]} */ ([
		output.flags & OUTPUT_STATUS_FLAGS,
		error.flags & OUTPUT_STATUS_FLAGS,
	]);
	const pipes = /** @type {[boolean, boolean]} */ (
		context.outputEndpoints.map(
			(endpoint) => /^pipe:\[\d+\]$/.test(endpoint) && !endpoints?.includes(endpoint),
		)
	);
	const outlets = endpoints ?? context.outputEndpoints;
	/** @param {string} endpoint @param {1 | 2} fd */
	const route = (endpoint, fd) => {
		if (endpoint === "/dev/null") return 0;
		if (pipes[fd - 1]) return fd === 2 && endpoint === context.outputEndpoints[0] ? 1 : fd;
		if (endpoint === outlets[0]) return 1;
		if (endpoint === outlets[1]) return 2;
	};
	const stdout = route(context.outputEndpoints[0], 1);
	const stderr = route(context.outputEndpoints[1], 2);
	if (stdout === undefined || stderr === undefined) return;
	return {
		outputRoute: [stdout, stderr],
		closeStdin: context.descriptorTypes[0] === "closed",
		...(pipes.some(Boolean) ? { outputPipes: pipes } : {}),
		...(flags.some(Boolean) ? { outputFlags: flags } : {}),
		stackLimit: semantic.rlimits.find(
			/** @param {string[]} limit */ /** @param {string[]} limit */ (limit) => limit[0] === "Max stack size",
		)[1],
	};
}
/** The launch's identity after restoring its streams and stack limit. @param {ProcessExecutionContext} context @param {ProcessLaunchOptions} launch @param {ProcessSchedulingContext} [scheduling] */
export function routedProcessIdentity(
	context,
	{ outputRoute: route, closeStdin, outputPipes, outputFlags, stackLimit },
	scheduling,
) {
	const semantic = JSON.parse(context.key);
	if (
		!semantic.credentials ||
		!semantic.signals ||
		![semantic.signals.blocked, semantic.signals.ignored].every(
			(value) => typeof value === "string" && /^[0-9a-f]+$/i.test(value),
		) ||
		!Array.isArray(semantic.descriptors) ||
		semantic.descriptors.length !== 3
	)
		throw new Error("invalid probed execution context");
	// Aliases number identities by first use; as in capture, every unproven null device shares one.
	const descriptors = [0, ...route].map((outlet, fd) => {
		const descriptor =
			!fd && closeStdin
				? { fd, type: "closed", flags: 0, alias: 0 }
				: fd && !outlet
					? {
							fd,
							type: "device",
							flags: discardFlags(),
							alias: 0,
							endpoint: "/dev/null",
						}
					: semantic.descriptors[outlet];
		const entry = {
			...descriptor,
			fd,
			alias:
				descriptor.type === "device" && descriptor.endpoint === "/dev/null"
					? "/dev/null"
					: fd
						? `outlet:${outlet}`
						: 0,
		};
		if (fd && outputPipes?.[fd - 1]) Object.assign(entry, { type: "pipe", flags: 1 });
		if (fd && outputFlags)
			entry.flags = (entry.flags & ~OUTPUT_STATUS_FLAGS) | (outputFlags[fd - 1] & OUTPUT_STATUS_FLAGS);
		return entry;
	});
	// libuv resets the signal mask and dispositions for every spawned target.
	const signals = {
		blocked: semantic.signals.blocked.replace(/[0-9a-f]/gi, "0"),
		ignored: semantic.signals.ignored.replace(/[0-9a-f]/gi, "0"),
	};
	if (stackLimit !== undefined)
		semantic.rlimits.find(
			/** @param {string[]} limit */ /** @param {string[]} limit */ (limit) => limit[0] === "Max stack size",
		)[1] = stackLimit;
	const effectiveScheduling = scheduling ?? semantic.scheduling;
	return {
		...contextKeys({
			...semantic,
			executionDomain: "ptrace",
			signals,
			scheduling: effectiveScheduling,
			descriptors,
		}),
		scheduling: effectiveScheduling,
		umask: context.umask,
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
		typeof context.launchKey === "string" &&
		context.launchKey.length > 0 &&
		Buffer.byteLength(context.launchKey) <= speculativeConfig().processReuse.contextKeyBytes &&
		typeof context.umask === "number" &&
		Number.isSafeInteger(context.umask) &&
		context.umask >= 0 &&
		context.umask <= 0o777 &&
		Array.isArray(types) &&
		types.length === 3 &&
		(types[0] === "device" ||
			types[0] === "closed" ||
			(types[0] === "pipe" &&
				(() => {
					try {
						return JSON.parse(context.key)?.descriptors?.[0]?.endpoint === "eof-pipe";
					} catch {
						return false;
					}
				})())) &&
		Array.isArray(context.outputEndpoints) &&
		context.outputEndpoints.length === 2 &&
		// Output reaches a stream, or is discarded into /dev/null.
		context.outputEndpoints.every(
			(endpoint, index) =>
				typeof endpoint === "string" &&
				endpoint.length <= speculativeConfig().processReuse.endpointCharacters &&
				(["pipe", "socket", "regular"].includes(types[index + 1]) ||
					(types[index + 1] === "device" && endpoint === "/dev/null")),
		)
	);
}
/** @type {number | undefined} */
let nullOutputFlags;
/** Status flags of a write-only /dev/null, as `2>/dev/null` and the dispatcher's discard route open it. */
function discardFlags() {
	if (nullOutputFlags === undefined) {
		const fd = fs.openSync("/dev/null", "w");
		let flags;
		try {
			flags = /^flags:\s*([0-7]+)/m.exec(fs.readFileSync(`/proc/self/fdinfo/${fd}`, "utf8"))?.[1];
		} finally {
			fs.closeSync(fd);
		}
		if (!flags) throw new Error("null device flags unavailable");
		nullOutputFlags = Number.parseInt(flags, 8) & ~0o2000000;
	}
	return nullOutputFlags;
}
/** @param {{ credentials: Record<string, unknown>, descriptors: readonly { type: DescriptorType, alias: unknown }[], [key: string]: unknown }} semantic */
function contextKeys(semantic) {
	const aliases = new Map();
	for (const descriptor of semantic.descriptors) {
		if (!aliases.has(descriptor.alias)) aliases.set(descriptor.alias, aliases.size);
		descriptor.alias = aliases.get(descriptor.alias);
	}
	const launch = {
		...semantic,
		credentials: { ...semantic.credentials, groups: "broker-preserved" },
		signals: "broker-normalized",
	};
	return {
		key: JSON.stringify(semantic),
		launchKey: JSON.stringify(launch),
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
			if (!["pipe", "socket"].includes(descriptor.type) && !(descriptor.type === "regular" && isReplayableOutputFileFlags(descriptor.flags))) return;
			descriptor.type = "byte-stream";
			descriptor.flags &= ~(FILE_ACCESS_MODE_MASK | FILE_LARGEFILE_FLAG);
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
/**
 * Context preserving fd 1 exactly while normalizing fd 2 away; valid only for producers with a distinct observed
 * stderr stream that emitted zero bytes on fd 2, did not alter output status flags, and never inspected fd 2 metadata.
 * @param {Pick<ProcessExecutionContext, "key">} context
 */
export function exactStdoutSilentStderrContextKey(context) {
	const semantic = JSON.parse(context.key);
	const stdin = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 0);
	const stderr = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 2);
	if (!stderr) return;
	if (stdin && stderr.alias === stdin.alias) return;
	if (
		!["pipe", "socket"].includes(stderr.type) &&
		!(stderr.type === "regular" && isReplayableOutputFileFlags(stderr.flags)) &&
		!(stderr.type === "device" && stderr.endpoint === "/dev/null")
	)
		return;
	stderr.type = "silent-stderr";
	stderr.flags = 0;
	stderr.alias = "silent-stderr";
	delete stderr.endpoint;
	return JSON.stringify(semantic);
}
/** True only when fd 2 is a distinct observed output stream (neither /dev/null nor aliased to fd 1). @param {Pick<ProcessExecutionContext, "key">} context */
export function hasDistinctObservedStderr(context) {
	const semantic = JSON.parse(context.key);
	const stdout = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 1);
	const stderr = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 2);
	return Boolean(stdout && stderr && ["pipe", "socket", "regular"].includes(stderr.type) && stderr.alias !== stdout.alias);
}
/** True when both fd 1 and fd 2 are observed output streams (neither /dev/null), so zero output events prove zero writes to both streams. @param {Pick<ProcessExecutionContext, "key">} context */
export function hasObservedOutputStreams(context) {
	const semantic = JSON.parse(context.key);
	const stdout = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 1);
	const stderr = semantic.descriptors.find(/** @param {{ fd: number }} d */ (d) => d.fd === 2);
	return Boolean(stdout && stderr && ["pipe", "socket", "regular"].includes(stdout.type) && ["pipe", "socket", "regular"].includes(stderr.type));
}

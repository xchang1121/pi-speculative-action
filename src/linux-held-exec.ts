import { AsyncResource } from "node:async_hooks";
import { isUtf8 } from "node:buffer";
import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { on, once } from "node:events";
import type { BigIntStats } from "node:fs";
import {
	closeSync,
	constants,
	fstatSync,
	ftruncateSync,
	lstatSync,
	openSync,
	readdirSync,
	readFileSync,
	readlinkSync,
	readSync,
	realpathSync,
	statSync,
	writeSync,
} from "node:fs";
import { chmod, mkdir, readFile, rm } from "node:fs/promises";
import net from "node:net";
import path from "node:path";
import { getSystemErrorName } from "node:util";
import { nativeBuildDefinitions, speculativeConfig } from "./config-schema.ts";
import {
	EffectCommitFailure,
	effectCommitFailure,
	isPoisonedEffectCommit,
	snapshotExecutionScope,
	type ExecutionScope,
} from "./execution-world.ts";
import { errorMessage, isSafeCount, sha256Digest } from "./primitives.ts";
const PI_CHANGE_QUERY_VERSION = 1;
const PI_CHANGE_QUERY_BINDING = 2;
const PI_CHANGE_QUERY_NON_ATIME = 4;
const PI_CHANGE_QUERY_ENTRY = 8n;
const FNV1A64_MASK = 0xffffffffffffffffn;
const FNV1A64_OFFSET = 0xcbf29ce484222325n;
const FNV1A64_PRIME = 0x100000001b3n;
function fnv1a64(bytes: Uint8Array): bigint {
	let hash = FNV1A64_OFFSET;
	for (let i = 0; i < bytes.length; i++) hash = ((hash ^ BigInt(bytes[i]!)) * FNV1A64_PRIME) & FNV1A64_MASK;
	return hash;
}
export function entryNameHash64(name: string): bigint | undefined {
	const bytes = Buffer.from(name, "utf8");
	if (!bytes.length || bytes.length > 255) return undefined;
	return fnv1a64(bytes) & ~0xfn;
}
export interface DomainChangeQuery {
	readonly dev: bigint;
	readonly ino: bigint;
	readonly contents?: boolean;
	readonly atime?: boolean;
	readonly entryName?: string;
}
export interface CompiledSealPlan {
	readonly inputs: readonly DomainChangeQuery[];
	readonly objects: readonly {
		readonly dev: bigint;
		readonly ino: bigint;
		readonly path: string;
		readonly blocks?: bigint;
		readonly blksize?: bigint;
	}[];
	readonly labels: ReadonlyMap<string, string>;
	readonly objectPaths: ReadonlyMap<string, string>;
}
import {
	captureProcessContextSync,
	captureProcessSchedulingSync,
	type CheckedDescriptors,
	type PrefetchedProcessContext,
	type ProcessExecutionContext,
	type ProcessLaunchOptions,
} from "./process-context.mjs";
import {
	nativeFilesystem,
	nativeProcessLibrary,
	qualifyNativeStartup,
	resolveLinuxExecHelper,
	startupScope,
} from "./process-startup.mjs";
import {
	dependencyContinuityStrength,
	OUTPUT_STATUS_FLAG_MASK,
	type DependencyContinuityStrength,
	type DynamicDependency,
} from "./provenance-certificate.ts";
import { PendingTasks } from "./runtime-lifecycle.ts";
export { resolveLinuxExecHelper } from "./process-startup.mjs";
const PI_DOMAIN_OVERLAY_MOUNT = 15;
const PI_DOMAIN_OVERLAY_UMOUNT = 16;
const PI_DOMAIN_PRIORITY = 17;
const PI_DOMAIN_NOTIFY = 20;
const PI_DOMAIN_DELTA = 21;
export interface KernelOverlayControl {
	mount(lowerRoot: string, upperRoot: string, workRoot: string, mergedRoot: string): bigint;
	umount(id: bigint): void;
}
function createDomainRpcClient(
	socket: string,
	capacities: ReturnType<typeof speculativeConfig>["nativeBuild"],
	errorPrefix: string,
	limitError: string,
	formatError?: (operation: number, code: string) => string | undefined,
) {
	const packet = Buffer.concat([Buffer.alloc(16 + capacities.domainValues * 8), Buffer.from(`${socket}\0`)]);
	return (operation: number, domain = 0n, values: readonly (number | bigint)[] | Buffer = []) => {
		const count = Buffer.isBuffer(values) ? Math.ceil(values.length / 8) : values.length;
		if (count > capacities.domainValues) throw new Error(limitError);
		packet.writeUInt32LE(operation, 0);
		packet.writeUInt32LE(count, 4);
		packet.writeBigUInt64LE(domain, 8);
		if (Buffer.isBuffer(values)) {
			values.copy(packet, 16);
			const end = 16 + values.length;
			const padded = 16 + count * 8;
			if (end < padded) packet.fill(0, end, padded);
		} else {
			for (let index = 0; index < values.length; index++)
				packet.writeBigUInt64LE(BigInt(values[index]!), 16 + index * 8);
		}
		const status = nativeFilesystem?.(-15, packet);
		if (status !== 0) {
			const code = typeof status === "number" && status < 0 ? getSystemErrorName(status) : "EPROTO";
			throw new Error(formatError?.(operation, code) || `${errorPrefix}:${code}`);
		}
		return packet;
	};
}
/** Request kernel OverlayFS mount/umount through the active execution domain daemon when available. */
export async function kernelOverlayControl(): Promise<KernelOverlayControl | undefined> {
	const socket = process.env.PI_SPEC_DOMAIN_SOCKET;
	if (!socket) return undefined;
	try {
		if (!nativeFilesystem) nativeProcessLibrary(await resolveLinuxExecHelper());
	} catch {
		return undefined;
	}
	const exchange = createDomainRpcClient(
		socket,
		speculativeConfig().nativeBuild,
		"kernel_overlay_unavailable",
		"overlay mount request exceeds domain packet limit",
	);
	return {
		mount(lowerRoot: string, upperRoot: string, workRoot: string, mergedRoot: string): bigint {
			const payload = Buffer.from(`${lowerRoot}\0${upperRoot}\0${workRoot}\0${mergedRoot}\0`);
			return exchange(PI_DOMAIN_OVERLAY_MOUNT, 0n, payload).readBigUInt64LE(8);
		},
		umount(id: bigint): void {
			exchange(PI_DOMAIN_OVERLAY_UMOUNT, id);
		},
	};
}
/** Kernel collection shares the execution owner's lifetime, not its privileges. */
export async function executionDomainCollector(binary: string) {
	const capacities = speculativeConfig().nativeBuild;
	const changeBatch = Math.floor((capacities.domainValues - 1) / 3);
	const socket = process.env.PI_SPEC_DOMAIN_SOCKET;
	if (!socket)
		throw new Error(
			"execution_domain_missing: start Pi through pi-speculative-domain --user <uid>; cgroup v2, kernel BTF and eBPF hooks are required",
		);
	if (!nativeFilesystem) nativeProcessLibrary(binary);
	const rootErrors: Record<string, string> = {
		EACCES: "root_permissions: root must be caller-owned and not group/other writable",
		E2BIG: `root_depth_limit: at most ${capacities.domainAncestors} levels and distinct parent directories`,
		ENOSPC: `root_count_limit: at most ${capacities.domainRoots} roots`,
		ENAMETOOLONG: "root_path_limit: path must fit PATH_MAX",
		EINVAL: "root_not_canonical: use the resolved absolute directory",
	};
	const request = createDomainRpcClient(
		socket,
		capacities,
		"execution_domain_unavailable",
		"execution domain query exceeds its batch limit",
		(operation, code) => (operation === 5 ? rootErrors[code] : undefined),
	);
	const fingerprint = sha256Digest(
		Buffer.concat([
			...(await Promise.all(
				["c", "h"].map((extension) =>
					readFile(new URL(`../src/linux-execution-domain.${extension}`, import.meta.url)),
				),
			)),
			Buffer.from(JSON.stringify(nativeBuildDefinitions())),
		]),
	);
	const expectedBuild = Buffer.from(fingerprint.slice(7), "ascii");
	const check = (root?: string): void => {
		const hello = request(0);
		if (hello.readUInt32LE(4) !== 8 || !hello.subarray(16, 80).equals(expectedBuild))
			throw new Error("execution domain collector changed; rebuild the Linux backend");
		if (root !== undefined) {
			const domain = collector.open();
			try {
				const reason = domain.watch([root]);
				if (reason || domain.version() === undefined)
					throw new Error(reason || domain.failure || "observer_unavailable");
			} finally {
				domain.close();
			}
		}
	};
	const collector = {
		fingerprint,
		socket,
		check,
		open: () => {
			const id = request(1).readBigUInt64LE(8);
			let phase: "open" | "watching" | "closed" = "open";
			let descriptor: number | undefined;
			let notifySocket: net.Socket | undefined;
			const traceListeners = new Set<() => void>();
			const populatedZeroListeners = new Set<() => void>();
			let populatedZeroFired = false;
			let failure: string | undefined;
			const firePopZero = () => {
				if (populatedZeroFired) return;
				populatedZeroFired = true;
				for (const fn of [...populatedZeroListeners]) fn();
				populatedZeroListeners.clear();
			};
			const ensureNotify = () => {
				if (notifySocket || phase === "closed") return;
				const sock = new net.Socket({ fd: Number(request(PI_DOMAIN_NOTIFY, id).readBigUInt64LE(16)), readable: true, writable: false });
				sock.unref();
				sock.on("data", (chunk: Buffer) => {
					if (chunk.includes(1)) for (const fn of [...traceListeners]) fn();
					if (chunk.includes(2)) firePopZero();
				});
				sock.on("close", firePopZero);
				sock.on("error", () => {});
				notifySocket = sock;
			};
			const admittedObjects = new Map<
				string,
				{ readonly dev: bigint; readonly ino: bigint; version: bigint; blocks?: bigint; blksize?: bigint }
			>();
			const admittedDevs = new Set<bigint>();
			let cleanEpoch = 0;
			let admitEpoch = 0;
			const cleanInputEpochs = new WeakMap<readonly DomainChangeQuery[], number>();
			const admittedPlans = new WeakMap<readonly unknown[], number>();
			let cleanAt: bigint | undefined;
			const verifiedClean = new Map<string, { mask: number; names?: Set<string> }>();
			const verifiedDevs = new Set<bigint>();
			const resetVerifiedClean = () => { cleanAt = undefined; cleanEpoch++; admitEpoch++; verifiedClean.clear(); verifiedDevs.clear(); };
			const queryVersion = () => {
				if (phase !== "watching") return;
				const answer = request(6, id);
				const global = answer.readBigUInt64LE(24);
				const domain = answer.readBigUInt64LE(32);
				failure = global || domain
					? `observer_history_incomplete:global=0x${global.toString(16)},domain=0x${domain.toString(16)}`
					: undefined;
				return failure ? undefined : answer.readBigUInt64LE(16);
			};
			const objectQueryMask = (input: DomainChangeQuery) =>
				input.contents === false
					? PI_CHANGE_QUERY_BINDING
					: (input.atime === false ? PI_CHANGE_QUERY_NON_ATIME : PI_CHANGE_QUERY_VERSION) | PI_CHANGE_QUERY_BINDING;
			const cleanBit = (input: DomainChangeQuery, record: boolean) =>
				input.contents === false ? 1 : input.atime === false ? (record ? 3 : 2) : record ? 7 : 4;
			const queryChanges = (since: bigint, inputs: readonly DomainChangeQuery[]) => {
				if (failure?.startsWith("seal_admit:")) failure = undefined;
				if (phase !== "watching") return;
				const objects = new Set<string>(), unstable = new Set<string>(), pureAtime = new Set<string>(), bindingChanged = new Set<string>();
				let version: bigint | undefined;
				try {
					for (let start = 0; start < Math.max(1, inputs.length); start += changeBatch) {
						const batch = inputs.slice(start, start + changeBatch);
						const values: (number | bigint)[] = [since];
						for (const input of batch) {
							if (input.entryName !== undefined) {
								const hash = entryNameHash64(input.entryName);
								values.push(input.dev, input.ino, hash !== undefined ? hash | PI_CHANGE_QUERY_ENTRY : PI_CHANGE_QUERY_NON_ATIME | PI_CHANGE_QUERY_BINDING);
							} else {
								values.push(input.dev, input.ino, objectQueryMask(input));
							}
						}
						const answer = request(7, id, values);
						if (answer.readUInt32LE(4) !== values.length) return;
						version ??= answer.readBigUInt64LE(16);
						for (const [index, input] of batch.entries()) {
							const flags = answer.readBigUInt64LE(40 + index * 24);
							const key = input.entryName !== undefined ? `${input.dev}:${input.ino}:${input.entryName}` : `${input.dev}:${input.ino}`;
							if (flags & 1n) objects.add(key);
							if (flags & 2n) unstable.add(key);
							if (flags & 4n) pureAtime.add(key);
							if (flags & 8n) bindingChanged.add(key);
						}
					}
					return { version: version!, objects, unstable, pureAtime, bindingChanged };
				} catch {
					return;
				}
			};
			let deltaExpiredThrough: bigint | undefined;
			const queryDelta = (since: bigint) => {
				if (failure?.startsWith("seal_admit:")) failure = undefined;
				if (phase !== "watching") return;
				if (deltaExpiredThrough !== undefined && since <= deltaExpiredThrough) return;
				try {
					const answer = request(PI_DOMAIN_DELTA, id, [since]);
					const count = answer.readUInt32LE(4);
					if (count < 2 || (count - 2) % 2 !== 0) {
						if (deltaExpiredThrough === undefined || since > deltaExpiredThrough) deltaExpiredThrough = since;
						return;
					}
					const version = answer.readBigUInt64LE(16);
					const memfdDev = answer.readBigUInt64LE(24) || undefined;
					const objects = new Map<string, readonly [bigint, bigint]>();
					for (let index = 2; index < count; index += 2) {
						const dev = answer.readBigUInt64LE(16 + index * 8);
						const ino = answer.readBigUInt64LE(16 + (index + 1) * 8);
						objects.set(`${dev}:${ino}`, [dev, ino]);
					}
					return { version, objects, memfdDev };
				} catch (error) {
					if (error instanceof Error && error.message.endsWith(":ERANGE") && (deltaExpiredThrough === undefined || since > deltaExpiredThrough))
						deltaExpiredThrough = since;
					return;
				}
			};
			const recordClean = (inputs: readonly DomainChangeQuery[], checked: NonNullable<ReturnType<typeof queryChanges>>): boolean => {
				if (cleanAt === undefined) cleanAt = checked.version;
				if (checked.version < cleanAt) return false;
				let allClean = true;
				for (const input of inputs) {
					const key = `${input.dev}:${input.ino}`;
					const target = input.entryName === undefined ? key : `${key}:${input.entryName}`;
					if (checked.objects.has(target) || checked.unstable.has(target)) {
						verifiedClean.delete(key);
						if (admittedObjects.delete(key)) admitEpoch++;
						cleanEpoch++;
						allClean = false;
						continue;
					}
					let row = verifiedClean.get(key);
					if (!row) verifiedClean.set(key, (row = { mask: 0 }));
					if (input.entryName === undefined) row.mask |= cleanBit(input, true);
					else (row.names ??= new Set()).add(input.entryName);
					verifiedDevs.add(input.dev);
				}
				return allClean;
			};
			const advanceClean = (targetVersion: bigint, knownSince?: bigint, knownDelta?: ReturnType<typeof queryDelta>) => {
				if (cleanAt === undefined) { cleanAt = targetVersion; return; }
				if (cleanAt >= targetVersion) return;
				const step = knownSince === cleanAt ? knownDelta : queryDelta(cleanAt);
				if (!step || (step.memfdDev && verifiedDevs.has(step.memfdDev))) resetVerifiedClean();
				else {
					if (step.memfdDev && admittedDevs.has(step.memfdDev)) admitEpoch++;
					for (const key of step.objects.keys()) {
						if (verifiedClean.delete(key)) cleanEpoch++;
						if (admittedObjects.delete(key)) admitEpoch++;
					}
					cleanAt = step.version;
				}
			};
			const queryUnchanged = (since: bigint, inputs: readonly DomainChangeQuery[]) => {
				const delta = queryDelta(since);
				if (!delta || (delta.memfdDev && inputs.some((input) => input.dev === delta.memfdDev))) {
					const full = queryChanges(since, inputs);
					if (full) {
						advanceClean(full.version);
						if (recordClean(inputs, full) && cleanAt !== undefined) cleanInputEpochs.set(inputs, cleanEpoch);
					}
					return full;
				}
				advanceClean(delta.version, since, delta);
				if (cleanAt !== undefined && cleanInputEpochs.get(inputs) === cleanEpoch) {
					let hit = false;
					if (delta.objects.size) {
						for (const input of inputs) {
							if (delta.objects.has(`${input.dev}:${input.ino}`)) { hit = true; break; }
						}
					}
					if (!hit)
						return { version: delta.version, objects: new Set<string>(), unstable: new Set<string>(), pureAtime: new Set<string>(), bindingChanged: new Set<string>() };
				}
				const suspect: DomainChangeQuery[] = [];
				for (const input of inputs) {
					const key = `${input.dev}:${input.ino}`, row = verifiedClean.get(key);
					// Entry events invalidate the entire parent; coverage belongs only to the queried name.
					if (!row || delta.objects.has(key) || (input.entryName !== undefined
						? !row.names?.has(input.entryName)
						: !(row.mask & cleanBit(input, false)))) suspect.push(input);
				}
				if (!suspect.length) {
					if (cleanAt !== undefined) cleanInputEpochs.set(inputs, cleanEpoch);
					return { version: delta.version, objects: new Set<string>(), unstable: new Set<string>(), pureAtime: new Set<string>(), bindingChanged: new Set<string>() };
				}
				const checked = queryChanges(since, suspect);
				if (checked) {
					if (recordClean(suspect, checked) && cleanAt !== undefined) cleanInputEpochs.set(inputs, cleanEpoch);
					// Objects omitted from the precise query are covered only through the delta.
					checked.version = delta.version;
				}
				return checked;
			};
			return {
				get closed() {
					return phase === "closed";
				},
				get failure() {
					return failure;
				},
				trace: (speculative = false) => {
					if (phase === "closed" || descriptor !== undefined)
						throw new Error("execution record owner is unavailable");
					descriptor = Number(request(11, id, [speculative ? 1 : 0]).readBigUInt64LE(16));
					let offset = 0;
					return function* () {
						if (phase === "closed" || descriptor === undefined)
							throw new Error("execution record owner is closed");
						const fence = request(12, id, [offset]);
						const length = Number(fence.readBigUInt64LE(16));
						const lost = fence.readBigUInt64LE(32);
						if (
							fence.readUInt32LE(4) !== 4 ||
							lost ||
							fence.readBigUInt64LE(24) > fence.readBigUInt64LE(40) ||
							!Number.isSafeInteger(length) ||
							length < offset ||
							length - offset > capacities.domainTraceBytes
						)
							throw new Error(`execution records are incomplete (lost=0x${lost.toString(16)},bytes=${length})`);
						if (offset === length) return;
						// One fence owns a contiguous input view, including across a ring wrap.
						const bytes = Buffer.allocUnsafe(length - offset);
						for (let pos = 0; pos < bytes.length;) {
							const ringPos = (offset + pos) % capacities.domainTraceBytes;
							const chunk = Math.min(bytes.length - pos, capacities.domainTraceBytes - ringPos);
							if (readSync(descriptor, bytes, pos, chunk, ringPos) !== chunk)
								throw new Error("execution records changed while reading");
							pos += chunk;
						}
						offset = length;
						yield bytes;
					};
				},
				launch: (command: readonly [string, ...string[]]): readonly [string, ...string[]] => [
					binary,
					"--execution-domain",
					String(id),
					socket,
					...command,
				],
				launchNamespace: (specPath: string, command: readonly [string, ...string[]]): readonly [string, ...string[]] => [
					binary,
					"--execution-domain-ns",
					String(id),
					socket,
					specPath,
					...command,
				],
				watch: (roots: readonly string[]) => {
					if (phase === "closed") return "execution record owner is closed";
					admittedObjects.clear();
					admittedDevs.clear();
					resetVerifiedClean();
					deltaExpiredThrough = undefined;
					try {
						request(5, id, Buffer.from(`${roots.join("\0")}\0`));
						phase = "watching";
					} catch (error) {
						phase = "open";
						return (error as Error).message;
					}
				},
				admit: (
					objects: readonly {
						readonly dev: bigint;
						readonly ino: bigint;
						readonly path: string;
						readonly blocks?: bigint;
						readonly blksize?: bigint;
					}[],
					verifiedCleanAt?: bigint,
				) => {
					if (failure?.startsWith("seal_admit:")) failure = undefined;
					if (phase !== "watching") return false;
					if (
						verifiedCleanAt !== undefined &&
						cleanAt !== undefined &&
						cleanAt >= verifiedCleanAt &&
						admittedPlans.get(objects) === admitEpoch
					)
						return "cached" as const;
					type AdmitItem = (typeof objects)[number];
					const cached: Array<{ readonly key: string; readonly info: AdmitItem }> = [];
					const fresh: AdmitItem[] = [];
					for (const info of objects) {
						const key = `${info.dev}:${info.ino}`;
						const rec = admittedObjects.get(key);
						if (
							rec &&
							(info.blocks === undefined || rec.blocks === info.blocks) &&
							(info.blksize === undefined || rec.blksize === info.blksize)
						) {
							cached.push({ key, info });
						} else {
							fresh.push(info);
						}
					}
					if (cached.length) {
						const buckets: Array<{ items: typeof cached; min?: bigint; forceFull: boolean }> = [
							{ items: [], forceFull: true },
							{ items: [], forceFull: false },
						];
						for (const item of cached) {
							const v = admittedObjects.get(item.key)!.version;
							const b = buckets[deltaExpiredThrough !== undefined && v <= deltaExpiredThrough ? 0 : 1]!;
							b.items.push(item);
							if (b.min === undefined || v < b.min) b.min = v;
						}
						for (const { items, min, forceFull } of buckets) {
							if (!items.length) continue;
							const queries = items.map(({ info }) => ({ dev: info.dev, ino: info.ino, contents: true, atime: false }));
							const checked = forceFull ? queryChanges(min!, queries) : queryUnchanged(min!, queries);
							if (forceFull && checked) advanceClean(checked.version);
							for (const { key, info } of items) {
								if (!checked || checked.objects.has(key) || checked.unstable.has(key)) {
									if (admittedObjects.delete(key)) admitEpoch++;
									fresh.push(info);
								} else {
									const rec = admittedObjects.get(key);
									if (rec && rec.version < checked.version) rec.version = checked.version;
								}
							}
						}
					}
					if (!fresh.length) {
						if (cleanAt !== undefined) admittedPlans.set(objects, admitEpoch);
						return "cached" as const;
					}
					const preVersion = queryVersion();
					try {
						for (let index = 0; index < fresh.length; index += changeBatch) {
							const batch = fresh.slice(index, index + changeBatch);
							const descriptors: number[] = [];
							const values: (number | bigint)[] = [];
							try {
								for (const info of batch) {
									const descriptor = openSync(info.path, 0x200000 | constants.O_NOFOLLOW);
									descriptors.push(descriptor);
									values.push(descriptor, info.dev, info.ino);
								}
								request(13, id, values);
								for (let i = 0; i < batch.length; i++) {
									const info = batch[i]!;
									if (info.blocks === undefined && info.blksize === undefined) continue;
									const live = fstatSync(descriptors[i]!, { bigint: true });
									if (
										live.dev !== info.dev ||
										live.ino !== info.ino ||
										(info.blocks !== undefined && live.blocks !== info.blocks) ||
										(info.blksize !== undefined && live.blksize !== info.blksize)
									) {
										failure = `seal_admit:metadata_changed:${info.path}`;
										return false;
									}
								}
							} finally {
								for (const descriptor of descriptors) closeSync(descriptor);
							}
						}
						if (preVersion !== undefined) {
							for (const info of fresh) {
								const key = `${info.dev}:${info.ino}`;
								const prev = admittedObjects.get(key);
								if (
									prev &&
									((info.blocks !== undefined && prev.blocks !== undefined && prev.blocks !== info.blocks) ||
										(info.blksize !== undefined && prev.blksize !== undefined && prev.blksize !== info.blksize))
								)
									admitEpoch++;
								admittedObjects.set(key, {
									dev: info.dev,
									ino: info.ino,
									version: preVersion,
									blocks: info.blocks ?? prev?.blocks,
									blksize: info.blksize ?? prev?.blksize,
								});
								admittedDevs.add(info.dev);
							}
							if (cleanAt === undefined) cleanAt = preVersion;
						}
						return "admitted" as const;
					} catch {
						return false as const;
					}
				},
				version: queryVersion,
				changes: queryUnchanged,
				delta: queryDelta,
				kill: (): { readonly ok: boolean; readonly populated?: number } => {
					if (phase === "closed") return { ok: true, populated: 0 };
					try {
						const answer = request(14, id);
						const count = answer.readUInt32LE(4);
						return {
							ok: true,
							...(count >= 1 ? { populated: Number(answer.readBigUInt64LE(16)) } : {}),
						};
					} catch {
						return { ok: false };
					}
				},
				priority: (boost: boolean) => {
					if (phase === "closed") return;
					try {
						request(PI_DOMAIN_PRIORITY, id, [boost ? 1n : 0n]);
					} catch {
						/* Best-effort domain priority hint. */
					}
				},
				onTrace: (listener: () => void): (() => void) => {
					if (phase === "closed") return () => {};
					ensureNotify();
					traceListeners.add(listener);
					return () => {
						traceListeners.delete(listener);
					};
				},
				onPopulatedZero: (listener: () => void): (() => void) => {
					if (populatedZeroFired || phase === "closed") {
						listener();
						return () => {};
					}
					ensureNotify();
					populatedZeroListeners.add(listener);
					return () => {
						populatedZeroListeners.delete(listener);
					};
				},
				close: () => {
					if (phase === "closed") return;
					phase = "closed";
					admittedObjects.clear();
					resetVerifiedClean();
					traceListeners.clear();
					populatedZeroListeners.clear();
					if (notifySocket) {
						notifySocket.destroy();
						notifySocket = undefined;
					}
					try {
						request(4, id);
					} finally {
						if (descriptor !== undefined) closeSync(descriptor);
					}
				},
			};
		},
	};
	check();
	return collector;
}
/** Bind a lookup to the collector's continuous history. The final check runs only
 * after the native consumer has staged its immutable bytes and before it is armed.
 * Note: `admit` is an end-of-interval active-writer snapshot and historical 4/16/32
 * flags are ignored when `version <= since`, so a pre-existing writable MAP_SHARED
 * mapping that unmaps before `admit` is outside kernel proof coverage. */
export interface CapturedBindingNode {
	readonly dev: bigint;
	readonly ino: bigint;
	readonly isSymlink?: boolean;
	readonly blocks?: bigint;
	readonly blksize?: bigint;
}
export type CapturedPathProof = {
	readonly chain: readonly CapturedBindingNode[];
	readonly resolvedPath?: string;
	readonly resolvedChain?: readonly CapturedBindingNode[];
	readonly resolvedMode?: "follow" | "parent";
} & ({ readonly kind: "object" } | {
	readonly kind: "absence";
	readonly existingPrefix: string;
	readonly firstMissing: string;
});
export function bindExecutionDomainProof(
	domain: ReturnType<Awaited<ReturnType<typeof executionDomainCollector>>["open"]>,
	root: string,
	initReason = "",
	options: {
		readonly owned?: boolean;
		readonly namespace?: BigIntStats;
	} = {},
) {
	const namespace = options.namespace ?? statSync("/proc/self/ns/mnt", { bigint: true });
	const createBindingSet = (invalidate?: (key: string, query: DomainChangeQuery) => void) => {
		const bindings = new Map<string, { dev: bigint; ino: bigint; contents: boolean; atime: boolean }>();
		const entryBindings = new Map<string, { dev: bigint; ino: bigint; entryName: string }>();
		const labels = new Map<string, string>();
		const addObject = (
			dev: bigint, ino: bigint, leafContents: boolean, leafAtime: boolean, label?: string, isLeaf = false, ancestorPath?: string,
		): boolean => {
			const key = `${dev}:${ino}`, prev = bindings.get(key);
			const nextContents = Boolean(prev?.contents || leafContents), nextAtime = Boolean(prev?.atime || leafAtime);
			const changed = !prev || prev.contents !== nextContents || prev.atime !== nextAtime;
			if (changed) bindings.set(key, { dev, ino, contents: nextContents, atime: nextAtime });
			// A new observer of an existing binding still needs its full history.
			invalidate?.(key, bindings.get(key)!);
			if (label !== undefined && (isLeaf ? (!labels.has(key) || (leafAtime && !prev?.atime) || (leafContents && !nextAtime)) : !labels.has(key)))
				labels.set(key, ancestorPath !== undefined ? `${ancestorPath}[ancestor_of:${label}]` : label);
			return changed;
		};
		const addEntry = (dev: bigint, ino: bigint, entryName: string, label: string): boolean => {
			const key = `${dev}:${ino}:${entryName}`;
			const added = !entryBindings.has(key);
			if (added) entryBindings.set(key, { dev, ino, entryName });
			invalidate?.(key, entryBindings.get(key)!);
			if (!labels.has(key)) labels.set(key, label);
			return added;
		};
		const addChainNode = (
			dev: bigint, ino: bigint, isLeaf: boolean, strength: DependencyContinuityStrength, leafLabel: string, ancestorPath: string,
		) =>
			addObject(
				dev, ino, isLeaf && strength !== "binding", isLeaf && strength === "version",
				leafLabel, isLeaf, isLeaf ? undefined : ancestorPath,
			);
		return {
			labels,
			addObject,
			addEntry,
			addChainNode,
			query: (key: string) => bindings.get(key) ?? entryBindings.get(key),
			queries: (): DomainChangeQuery[] => [...bindings.values(), ...entryBindings.values()],
		};
	};
	const directMissingEntryName = (existingPrefix: string, firstMissing: string): string | undefined => {
		if (path.dirname(firstMissing) !== existingPrefix) return undefined;
		const entryName = path.basename(firstMissing);
		return entryName && entryNameHash64(entryName) !== undefined ? entryName : undefined;
	};
	const resolveMissingPrefix = (
		target: string,
		lookedUp: ReadonlyMap<string, unknown>,
		missingResolved: Map<string, { readonly existingPrefix: string; readonly firstMissing: string }>,
		statLookup?: (target: string) => BigIntStats | undefined,
	): { existingPrefix: string; firstMissing: string } => {
		let firstMissing = target, dir = path.dirname(target);
		const walkedMissing: string[] = [];
		for (;;) {
			if (lookedUp.has(dir)) break;
			const cached = missingResolved.get(dir);
			if (cached !== undefined) { dir = cached.existingPrefix; firstMissing = cached.firstMissing; break; }
			try {
				const st = statLookup ? statLookup(dir) : lstatSync(dir, { bigint: true, throwIfNoEntry: false });
				if (st) {
					if (!st.isDirectory()) firstMissing = target;
					break;
				}
				if (dir === path.dirname(dir)) break;
				walkedMissing.push(dir);
				firstMissing = dir;
				dir = path.dirname(dir);
			} catch (error) {
				const code = (error as NodeJS.ErrnoException).code ?? "";
				if (!["ENOENT", "ENOTDIR"].includes(code) || dir === path.dirname(dir)) throw error;
				if (code === "ENOENT") { walkedMissing.push(dir); firstMissing = dir; }
				dir = path.dirname(dir);
			}
		}
		const resolved = { existingPrefix: dir, firstMissing };
		for (const missingDir of walkedMissing) missingResolved.set(missingDir, resolved);
		return resolved;
	};
	const isMissingNow = (target: string): boolean => {
		try {
			return lstatSync(target, { throwIfNoEntry: false }) === undefined;
		} catch {
			return false;
		}
	};
	const bind = (since: bigint | undefined, initialReason: string, owned: boolean) => {
		let reason = initialReason;
		if (since === undefined) reason ||= domain.failure || "observer_unavailable";
		const buildSealValidator = (
			compiled: CompiledSealPlan,
			initialSupported: boolean,
			ephemeralCheckedNames?: ReadonlySet<string>,
			locks?: readonly { readonly path: string; readonly exclusive: boolean }[],
			freePorts?: readonly number[],
		): () => boolean => {
			let verifiedAt: bigint | undefined;
			const unchanged = (stage: "seal_changes" | "seal_post_admit") => {
				const changes = domain.changes(since!, compiled.inputs);
				if (changes && !changes.objects.size) {
					verifiedAt = !changes.unstable.size ? changes.version : undefined;
					return true;
				}
				verifiedAt = undefined;
				const firstKey = changes?.objects.values().next().value;
				reason = firstKey
					? `input_changed:${stage}:${compiled.labels.get(firstKey) ?? compiled.objectPaths.get(firstKey) ?? firstKey}`
					: (domain.failure || "observer_discontinuity");
				return false;
			};
			const failLive = (message: string): false => { reason = message; return false; };
			let admitted = compiled.objects.length === 0;
			return () => {
				try {
					if (!initialSupported || domain.closed) return false;
					if (admitted && verifiedAt !== undefined) {
						const current = domain.version();
						if (current === undefined) return failLive(domain.failure || "observer_discontinuity");
						if (current !== verifiedAt && !unchanged("seal_changes")) return false;
					} else if (!unchanged("seal_changes")) {
						return false;
					}
					if (compiled.objects.length && !admitted) {
						const admitResult = domain.admit(compiled.objects, verifiedAt);
						if (!admitResult) return failLive(domain.failure || "seal_admit:input_census_unstable_or_unsupported");
						if (admitResult !== "cached" && !unchanged("seal_post_admit")) return false;
						admitted = true;
					}
					if (ephemeralCheckedNames?.size)
						for (const missingName of ephemeralCheckedNames)
							if (!isMissingNow(missingName)) return failLive(`input_changed:seal_chain:absence_present:${missingName}`);
					if (locks?.length) {
						const lines = readFileSync("/proc/locks", "utf8").split("\n");
						for (const lock of locks) {
							const info = lstatSync(lock.path, { bigint: true });
							if (!info.isFile()) return failLive("lock_target_changed");
							if (isFileLockHeldSync(info, lock.exclusive, lines)) return failLive("lock_held");
						}
					}
					if (freePorts?.length) {
						const occupied = readOccupiedHostPortsSync();
						for (const port of freePorts) if (occupied.has(port)) return failLive(`port_occupied:${port}`);
					}
					return statSync("/proc/self/ns/mnt", { bigint: true }).ino === namespace.ino || failLive("mount_namespace_changed");
				} catch (error) {
					return failLive(`observer_error:${(error as Error).message}`);
				}
			};
		};
		return {
			root,
			get reason() {
				return reason;
			},
			version() {
				return domain.closed ? undefined : domain.version();
			},
			changes(since: bigint, inputs: readonly DomainChangeQuery[]) {
				return domain.closed ? undefined : domain.changes(since, inputs);
			},
			delta(since: bigint) {
				return domain.closed ? undefined : domain.delta(since);
			},
			pureAtime(sinceOverride = since) {
				const noop = (_items: Iterable<{ readonly dev: bigint; readonly ino: bigint }>) => {};
				const empty = { empty: true, needsPrefetch: false, has: (_dev: bigint, _ino: bigint) => false, prefetch: noop };
				if (domain.closed || sinceOverride === undefined) return empty;
				const memo = new Map<string, boolean>();
				const queryOne = (dev: bigint, ino: bigint) => {
					const key = `${dev}:${ino}`;
					let hit = memo.get(key);
					if (hit === undefined) {
						hit = Boolean(domain.changes(sinceOverride, [{ dev, ino, contents: true, atime: true }])?.pureAtime.has(key));
						memo.set(key, hit);
					}
					return hit;
				};
				const delta = domain.delta(sinceOverride);
				if (delta) {
					const set = delta.objects.size
						? domain.changes(sinceOverride, [...delta.objects.values()].map(([dev, ino]) => ({ dev, ino, contents: true, atime: true })))?.pureAtime
						: new Set<string>();
					if (!set || (!set.size && !delta.memfdDev)) return empty;
					return {
						empty: !set.size, needsPrefetch: false, prefetch: noop,
						has: (dev: bigint, ino: bigint) => (delta.memfdDev && dev === delta.memfdDev ? queryOne(dev, ino) : set.has(`${dev}:${ino}`)),
					};
				}
				if (!domain.changes(sinceOverride, [])) return empty;
				return {
					empty: false, needsPrefetch: true, has: queryOne,
					prefetch: (items: Iterable<{ readonly dev: bigint; readonly ino: bigint }>) => {
						const batch: DomainChangeQuery[] = [];
						const keys: string[] = [];
						const seen = new Set<string>();
						for (const { dev, ino } of items) {
							const key = `${dev}:${ino}`;
							if (memo.has(key) || seen.has(key)) continue;
							seen.add(key);
							keys.push(key);
							batch.push({ dev, ino, contents: true, atime: true });
						}
						if (!batch.length) return;
						const checked = domain.changes(sinceOverride, batch);
						for (const key of keys) memo.set(key, Boolean(checked?.pureAtime.has(key)));
					},
				};
			},
			snapshot() { return this.at(domain.version()); },
			at(customSince: bigint | undefined) {
				if (domain.closed) return bind(undefined, "execution record owner is closed", false);
				return bind(customSince, initReason, false);
			},
			createTracker(trackSince: bigint | undefined = since) {
				const missingResolved = new Map<string, { readonly existingPrefix: string; readonly firstMissing: string }>();
				const lookedUp = new Map<string, true>();
				const tracked = new Map<string, { names?: Set<string>; bindingTarget?: string; entryTarget?: string; readTarget?: string; statKeys?: Set<string> }>();
				const dirty = new Set<string>();
				const devices = new Set<bigint>();
				let through: bigint | undefined;
				const slotFor = (key: string) => {
					let entry = tracked.get(key);
					if (!entry) tracked.set(key, (entry = {}));
					return entry;
				};
				const bindingSet = createBindingSet((key, query) => {
					dirty.add(key);
					devices.add(query.dev);
					if (query.entryName !== undefined)
						(slotFor(`${query.dev}:${query.ino}`).names ??= new Set()).add(key);
				});
				const trackObject = (kind: "read" | "stat", target: string, follow: boolean, atime: boolean, statKey?: string) => {
					try {
						const st = follow ? statSync(target, { bigint: true }) : lstatSync(target, { bigint: true });
						bindingSet.addObject(st.dev, st.ino, true, atime, target, true);
						const slot = slotFor(`${st.dev}:${st.ino}`);
						if (kind === "read") slot.readTarget ??= target;
						if (statKey) (slot.statKeys ??= new Set()).add(statKey);
					} catch { /* Verified at seal time. */ }
				};
				return {
					trackRead: (target: string) => trackObject("read", target, true, false),
					trackStat: (target: string, follow: boolean, atime: boolean, statKey: string) => trackObject("stat", target, follow, atime, statKey),
					trackAbsence(target: string): void {
						try {
							const { existingPrefix, firstMissing } = resolveMissingPrefix(target, lookedUp, missingResolved);
							const dirStat = lstatSync(existingPrefix, { bigint: true });
							lookedUp.set(existingPrefix, true);
							if (!dirStat.isDirectory()) return;
							const dirKey = `${dirStat.dev}:${dirStat.ino}`;
							const entryName = directMissingEntryName(existingPrefix, firstMissing);
							if (entryName) {
								bindingSet.addObject(dirStat.dev, dirStat.ino, false, false, existingPrefix);
								slotFor(dirKey).bindingTarget ??= existingPrefix;
								bindingSet.addEntry(dirStat.dev, dirStat.ino, entryName, firstMissing);
								slotFor(`${dirKey}:${entryName}`).entryTarget ??= firstMissing;
							} else {
								bindingSet.addObject(dirStat.dev, dirStat.ino, true, false, existingPrefix);
								slotFor(dirKey).readTarget ??= existingPrefix;
							}
						} catch { /* Verified at seal time. */ }
					},
					checkChanges() {
						const active = !domain.closed && trackSince !== undefined;
						// DELTA checks the same continuity flags as VERSION and includes its own fence.
						const delta = active && through !== undefined ? domain.delta(through) : undefined;
						const hostVersion = delta?.version ?? (active ? domain.version() : undefined);
						if (hostVersion === undefined) return { kind: "discontinuity" as const, reason: domain.failure || "observer_discontinuity" };
						const full = !delta || (delta.memfdDev !== undefined && devices.has(delta.memfdDev));
						if (!full) {
							for (const key of delta.objects.keys()) {
								if (bindingSet.query(key)) dirty.add(key);
								for (const name of tracked.get(key)?.names ?? []) dirty.add(name);
							}
							if (!dirty.size) {
								through = hostVersion;
								return { kind: "clean" as const };
							}
						}
						const queries = full ? bindingSet.queries() : Array.from(dirty, (key) => bindingSet.query(key)!);
						const checked = domain.changes(trackSince!, queries);
						if (checked) {
							// A batch may validate the last object after another object changed.
							// Only the version observed before the batch covers every binding.
							through = hostVersion;
							dirty.clear();
							// Stable changes are delivered once. Active writers must be polled until they settle.
							for (const key of checked.unstable) dirty.add(key);
						}
						return checked
							? { kind: "changed" as const, objects: checked.objects, pureAtime: checked.pureAtime, bindingChanged: checked.bindingChanged, tracked }
							: { kind: "discontinuity" as const, reason: domain.failure || "observer_discontinuity" };
					},
				};
			},
			sealCompiled(compiled: CompiledSealPlan): () => boolean {
				return buildSealValidator(compiled, since !== undefined);
			},
			seal(
				dependencies: Iterable<DynamicDependency>,
				resolve: (target: string) => string | undefined,
				ephemeralAbsences?: ReadonlySet<string>,
				capturedProofs?: Pick<ReadonlyMap<string, CapturedPathProof>, "get" | "size">,
				requireAllCapturedProofs = false,
				sealOptions?: {
					readonly trustCapturedChains?: boolean;
					readonly onCompiled?: (compiled: CompiledSealPlan) => void;
					readonly statLookup?: (target: string) => BigIntStats | undefined;
				},
			): () => boolean {
				const objects = new Map<
					string,
					{ dev: bigint; ino: bigint; path: string; blocks?: bigint; blksize?: bigint }
				>();
				const bindingSet = createBindingSet();
				const lookedUp = new Map<
					string,
					{ dev: bigint; ino: bigint; isSymlink: boolean; isDirectory: boolean; hasSymlink: boolean; blocks?: bigint; blksize?: bigint }
				>();
				let supported = since !== undefined;
				const fail = (message: string): false => {
					if (supported) reason = message;
					supported = false;
					return false;
				};
				const canTrustDirectChain = (proof: CapturedPathProof): boolean =>
					sealOptions?.trustCapturedChains === true &&
					!proof.resolvedPath &&
					proof.chain.length > 0 &&
					proof.chain.every((node) => node.isSymlink === false);
				const admitObject = (
					dev: bigint,
					ino: bigint,
					objPath: string,
					reqBlocks = false,
					reqBlksize = false,
					node?: CapturedBindingNode,
				) => {
					const key = `${dev}:${ino}`;
					let entry = objects.get(key);
					if (!entry) {
						entry = { dev, ino, path: objPath };
						objects.set(key, entry);
					}
					for (const [req, field] of [
						[reqBlocks, "blocks"],
						[reqBlksize, "blksize"],
					] as const) {
						if (!req) continue;
						const next = node?.[field];
						if (next === undefined) {
							if (requireAllCapturedProofs) fail(`missing_validation_proof:${field}:${objPath}`);
						} else if (entry[field] !== undefined && entry[field] !== next) {
							fail(`input_changed:seal_chain:${field}:${objPath}`);
						} else {
							entry[field] = next;
						}
					}
				};
				const observe = (
					target: string,
					strength: DependencyContinuityStrength,
					admitLeaf: boolean,
					label = target,
					reqBlocks = false,
					reqBlksize = false,
				): boolean => {
					let first = true;
					const visited: Array<{ path: string; dev: bigint; ino: bigint; isSymlink: boolean; isDirectory: boolean; blocks?: bigint; blksize?: bigint }> = [];
					let ancestorHasSymlink = false;
					const recordTarget = (dev: bigint, ino: bigint, node?: CapturedBindingNode) => {
						bindingSet.addChainNode(dev, ino, first, strength, label, target);
						if (first && admitLeaf) admitObject(dev, ino, target, reqBlocks, reqBlksize, node);
					};
					for (;;) {
						const previous = lookedUp.get(target);
						if (previous) {
							recordTarget(previous.dev, previous.ino, previous);
							ancestorHasSymlink = previous.hasSymlink;
							break;
						}
						try {
							const info = sealOptions?.statLookup ? sealOptions.statLookup(target) : lstatSync(target, { bigint: true });
							if (!info) {
								ancestorHasSymlink = true;
							} else {
								recordTarget(info.dev, info.ino, info);
								visited.push({
									path: target,
									dev: info.dev,
									ino: info.ino,
									isSymlink: info.isSymbolicLink(),
									isDirectory: info.isDirectory(),
									blocks: info.blocks,
									blksize: info.blksize,
								});
							}
						} catch (error) {
							if (!["ENOENT", "ENOTDIR"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
							ancestorHasSymlink = true;
						}
						const parent = path.dirname(target);
						if (target === parent) break;
						target = parent;
						first = false;
					}
					let hasSymlink = ancestorHasSymlink;
					for (let index = visited.length - 1; index >= 0; index--) {
						const item = visited[index]!;
						hasSymlink = hasSymlink || item.isSymlink;
						lookedUp.set(item.path, {
							dev: item.dev,
							ino: item.ino,
							isSymlink: item.isSymlink,
							isDirectory: item.isDirectory,
							hasSymlink,
							blocks: item.blocks,
							blksize: item.blksize,
						});
					}
					return hasSymlink;
				};
				const resolveEndpointPath = (lookupTarget: string, parentOnly: boolean) =>
					path.resolve(
						parentOnly
							? path.join(realpathSync.native(path.dirname(lookupTarget)), path.basename(lookupTarget))
							: realpathSync.native(lookupTarget),
					);
				const verifyExactChain = (
					checkRoot: string,
					expected: readonly CapturedBindingNode[],
					failTarget: string,
				): boolean => {
					let checkPath = checkRoot;
					let idx = 0;
					for (;;) {
						const current = lookedUp.get(checkPath);
						const node = expected[idx];
						if (
							!current ||
							!node ||
							current.isSymlink !== Boolean(node.isSymlink) ||
							current.dev !== node.dev ||
							current.ino !== node.ino
						)
							return fail(`input_changed:seal_chain:${failTarget}`);
						idx++;
						const parent = path.dirname(checkPath);
						if (parent === checkPath) break;
						checkPath = parent;
					}
					return idx === expected.length || fail(`input_changed:seal_chain:${failTarget}`);
				};
				const verifyCapturedProof = (
					checkPath: string,
					proof: CapturedPathProof,
					strength: DependencyContinuityStrength,
					admitLeaf: boolean,
					targetLabel: string,
					failTarget: string,
				) => {
					verifyExactChain(checkPath, proof.chain, failTarget);
					if (!proof.resolvedPath || !proof.resolvedChain) return;
					let currentResolved: string;
					try {
						currentResolved = resolveEndpointPath(checkPath, proof.resolvedMode === "parent");
					} catch {
						return void fail(`input_changed:seal_chain:${failTarget}`);
					}
					if (currentResolved !== proof.resolvedPath) return void fail(`input_changed:seal_chain:${failTarget}`);
					observe(proof.resolvedPath, strength, admitLeaf, targetLabel);
					verifyExactChain(proof.resolvedPath, proof.resolvedChain, failTarget);
				};
				const seenTrustedAncestors = new Set<string>();
				const recordTrustedChain = (
					chain: readonly CapturedBindingNode[],
					leafPath: string,
					strength: DependencyContinuityStrength,
					admitLeaf: boolean,
					targetLabel: string,
					reqBlocks = false,
					reqBlksize = false,
				) => {
					const leaf = chain[0]!;
					bindingSet.addChainNode(leaf.dev, leaf.ino, true, strength, targetLabel, leafPath);
					for (let i = 1; i < chain.length; i++) {
						const node = chain[i]!;
						const key = `${node.dev}:${node.ino}`;
						if (seenTrustedAncestors.has(key)) continue;
						seenTrustedAncestors.add(key);
						bindingSet.addChainNode(node.dev, node.ino, false, strength, targetLabel, leafPath);
					}
					if (admitLeaf) admitObject(leaf.dev, leaf.ino, leafPath, reqBlocks, reqBlksize, leaf);
				};
				const locks: Array<{ readonly path: string; readonly exclusive: boolean }> = [];
				const freePorts: number[] = [];
				const missingResolved = new Map<string, { readonly existingPrefix: string; readonly firstMissing: string }>();
				const checkedNames = new Set<string>();
				const ephemeralCheckedNames = new Set<string>();
				const checkedPrefixes = new Map<string, { proof: CapturedPathProof; strength: DependencyContinuityStrength; admit: boolean }>();
				const observedMasks = new Map<string, number>();
				const ensureMissingChecked = (firstMissing: string, ephemeral: boolean): boolean => {
					if (ephemeral) ephemeralCheckedNames.add(firstMissing);
					if (checkedNames.has(firstMissing)) return true;
					let missingNow = false;
					if (sealOptions?.statLookup) {
						try { missingNow = sealOptions.statLookup(firstMissing) === undefined; } catch { missingNow = false; }
					} else {
						missingNow = isMissingNow(firstMissing);
					}
					if (!missingNow) return fail(`input_changed:seal_chain:absence_present:${firstMissing}`);
					checkedNames.add(firstMissing);
					return true;
				};
				try {
					for (const input of dependencies) {
						if (input.kind === "free_port") {
							freePorts.push(input.port);
							continue;
						}
						if (input.kind === "lock") {
							const target = resolve(input.path);
							if (!target) { fail("unmapped_path"); continue; }
							const normTarget = path.resolve(target);
							observe(normTarget, "non_atime", true);
							const lockProof = capturedProofs?.get(normTarget);
							if (lockProof?.kind === "object") verifyCapturedProof(normTarget, lockProof, "non_atime", true, normTarget, normTarget);
							else if (requireAllCapturedProofs) fail(`missing_validation_proof:${normTarget}`);
							locks.push({ path: normTarget, exclusive: input.exclusive });
							continue;
						}
						for (const logical of [input.path, ...(input.kind === "file" ? (input.aliases ?? []) : [])]) {
							let target = resolve(logical);
							if (!target) { fail("unmapped_path"); continue; }
							target = path.resolve(target);
							const ephemeralAbsence = input.kind === "absence" && Boolean(input.ephemeral || ephemeralAbsences?.has(logical));
							const strength = dependencyContinuityStrength(input, ephemeralAbsence);
							const admitLeaf = !ephemeralAbsence;
							if (input.kind === "absence") {
								const wantEntryProof = admitLeaf && strength !== "binding" && input.parentEntriesDigest === undefined;
								const absenceLabel = (p: string) => `absence(${logical})->${p}`;
								const absenceProof = capturedProofs?.get(target);
								if (absenceProof?.kind === "absence") {
									const { firstMissing, existingPrefix: prefix } = absenceProof;
									if (!ensureMissingChecked(firstMissing, ephemeralAbsence)) continue;
									const entryName = wantEntryProof ? directMissingEntryName(prefix, firstMissing) : undefined;
									const dirNode = absenceProof.resolvedChain?.[0] ?? absenceProof.chain[0];
									const useEntryProof = Boolean(entryName && dirNode);
									const prefixStrength: DependencyContinuityStrength = useEntryProof ? "binding" : strength;
									if (useEntryProof) bindingSet.addEntry(dirNode!.dev, dirNode!.ino, entryName!, absenceLabel(firstMissing));
									const prior = checkedPrefixes.get(prefix);
									if (prior?.strength === prefixStrength && prior.admit === admitLeaf && prior.proof.chain === absenceProof.chain &&
										prior.proof.resolvedPath === absenceProof.resolvedPath && prior.proof.resolvedChain === absenceProof.resolvedChain && prior.proof.resolvedMode === absenceProof.resolvedMode) continue;
									checkedPrefixes.set(prefix, { proof: absenceProof, strength: prefixStrength, admit: admitLeaf });
									const label = absenceLabel(prefix);
									if (admitLeaf && strength !== "binding" && canTrustDirectChain(absenceProof)) {
										recordTrustedChain(absenceProof.chain, prefix, prefixStrength, true, label);
									} else {
										observe(prefix, prefixStrength, admitLeaf, label);
										verifyCapturedProof(prefix, absenceProof, prefixStrength, admitLeaf, label, target);
									}
									continue;
								}
								if (requireAllCapturedProofs) { fail(`missing_validation_proof:${target}`); continue; }
								const { firstMissing, existingPrefix } = resolveMissingPrefix(target, lookedUp, missingResolved, sealOptions?.statLookup);
								target = existingPrefix;
								if (ephemeralAbsence) ephemeralCheckedNames.add(firstMissing);
								const entryName = wantEntryProof ? directMissingEntryName(target, firstMissing) : undefined;
								if (entryName) {
									const mayHaveSymlink = observe(target, "binding", true, absenceLabel(target));
									const dirInfo = lookedUp.get(target);
									if (dirInfo && !mayHaveSymlink && dirInfo.isDirectory) {
										if (ensureMissingChecked(firstMissing, false)) bindingSet.addEntry(dirInfo.dev, dirInfo.ino, entryName, absenceLabel(firstMissing));
										continue;
									}
								}
							}
							const objProof = capturedProofs?.get(target);
							if (requireAllCapturedProofs && objProof?.kind !== "object") {
								fail(`missing_validation_proof:${target}`);
								continue;
							}
							const targetLabel =
								input.kind === "absence"
									? `absence(${logical})->${target}`
									: input.kind === "metadata"
										? `metadata(${strength === "version" ? "atime" : "non_atime"}):${target}`
										: target;
							const noFollowLeaf =
								input.kind === "symlink" || (input.kind === "metadata" && !input.followSymlinks);
							const reqBlocks = input.kind === "metadata" && (!input.fields || input.fields.includes("blocks"));
							const reqBlksize = input.kind === "metadata" && (!input.fields || input.fields.includes("blksize"));
							const obsMask =
								(strength !== "binding" ? 1 : 0) |
								(strength === "version" ? 2 : 0) |
								(admitLeaf ? 4 : 0) |
								(objProof?.kind === "object" && objProof.resolvedPath ? 8 : 0) |
								(!noFollowLeaf ? 16 : 0) |
								32 |
								(reqBlocks ? (noFollowLeaf ? 64 : 256) : 0) |
								(reqBlksize ? (noFollowLeaf ? 128 : 512) : 0);
							const prevMask = observedMasks.get(target) ?? 0;
							if ((prevMask & obsMask) === obsMask) continue;
							const trustedDirectChain =
								input.kind !== "absence" &&
								input.kind !== "symlink" &&
								objProof?.kind === "object" &&
								canTrustDirectChain(objProof) &&
								(!admitLeaf ||
									((!reqBlocks || objProof.chain[0]!.blocks !== undefined) &&
										(!reqBlksize || objProof.chain[0]!.blksize !== undefined)));
							if (trustedDirectChain) {
								recordTrustedChain(objProof.chain, target, strength, admitLeaf, targetLabel, reqBlocks, reqBlksize);
								observedMasks.set(target, prevMask | obsMask);
								continue;
							}
							const hasObjProof = objProof?.kind === "object";
							const reqB = !hasObjProof && reqBlocks, reqS = !hasObjProof && reqBlksize;
							const mayHaveSymlink = observe(target, strength, admitLeaf, targetLabel, reqB, reqS);
							const needsResolve = noFollowLeaf ? Boolean(lookedUp.get(path.dirname(target))?.hasSymlink) : mayHaveSymlink;
							let symlinkResolved = true;
							if (hasObjProof) {
								verifyCapturedProof(target, objProof, strength, admitLeaf, targetLabel, target);
								if (admitLeaf && (reqBlocks || reqBlksize)) {
									const followedTerminal = !noFollowLeaf && objProof.resolvedPath && objProof.resolvedChain && objProof.resolvedMode === "follow";
									const terminalNode = followedTerminal ? objProof.resolvedChain![0] : objProof.chain[0];
									if (terminalNode)
										admitObject(terminalNode.dev, terminalNode.ino, followedTerminal ? objProof.resolvedPath! : target, reqBlocks, reqBlksize, terminalNode);
								}
							} else if (capturedProofs?.size && input.kind === "symlink") {
								const parentProof = capturedProofs.get(path.dirname(target));
								if (parentProof?.kind === "object") verifyExactChain(path.dirname(target), parentProof.chain, target);
							}
							// Preserve symlink lookup ancestors as well as the resolved object's ancestors.
							if (needsResolve && !(hasObjProof && objProof.resolvedPath && objProof.resolvedChain)) {
								try {
									const resolved = resolveEndpointPath(target, noFollowLeaf);
									if (resolved !== target) {
										observe(resolved, strength, admitLeaf, targetLabel, reqB, reqS);
										const resolvedProof = !hasObjProof ? capturedProofs?.get(resolved) : undefined;
										if (resolvedProof?.kind === "object") verifyExactChain(resolved, resolvedProof.chain, target);
									}
								} catch (error) {
									if (input.kind !== "symlink" || (error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
									symlinkResolved = false;
								}
							}
							if (symlinkResolved) observedMasks.set(target, prevMask | obsMask);
						}
					}
				} catch (error) {
					reason = `input_lookup:${(error as Error).message}`;
					supported = false;
				}
				const compiled: CompiledSealPlan = {
					inputs: bindingSet.queries(),
					objects: [...objects.values()],
					labels: bindingSet.labels,
					objectPaths: new Map([...objects].map(([k, v]) => [k, v.path])),
				};
				if (
					sealOptions?.onCompiled &&
					supported &&
					!locks.length &&
					!freePorts.length &&
					!ephemeralCheckedNames.size
				)
					sealOptions.onCompiled(compiled);
				return buildSealValidator(compiled, supported, ephemeralCheckedNames, locks, freePorts);
			},
			close() {
				if (!owned) return;
				try {
					domain.close();
				} catch {
					/* A lost owner already revoked its evidence. */
				}
			},
		};
	};
	return bind(domain.version(), initReason, options.owned ?? false);
}
export function executionDomainProof(
	collector: Awaited<ReturnType<typeof executionDomainCollector>>,
	root: string,
) {
	const namespace = statSync("/proc/self/ns/mnt", { bigint: true });
	const domain = collector.open();
	const initReason = domain.watch([root]) ?? "";
	return bindExecutionDomainProof(domain, root, initReason, { owned: true, namespace });
}
export interface HeldExecProcess {
	readonly pid: number;
	readonly sourceRoot: string;
	readonly scope?: ExecutionScope;
	readonly signal?: AbortSignal;
	readonly statusText?: string;
}
export interface HeldExecSnapshot extends Partial<ProcessLaunchOptions> {
	readonly executable: string;
	readonly invocation?: readonly [path: string, comm: string];
	readonly argv: readonly string[];
	readonly cwd: string;
	readonly environment: Readonly<Record<string, string>>;
	readonly context: Pick<
		ProcessExecutionContext,
		"key" | "umask" | "descriptorTypes" | "byteStreamKey" | "silentStderrKey" | "distinctStderr" | "observedOutputs"
	>;
}
/** Same-process transport clocks. */
export interface HeldExecTiming {
	readonly requestedAt: number;
	readonly completedAt: number;
	readonly barrier: "none" | "descriptors";
	readonly outcome: "continued" | "adopted" | "declined" | "failed";
}
export type HeldExecDecision = {
	readonly observeTiming?: (timing: HeldExecTiming) => void;
} &
	/** Continue only this held launch; a later launch must observe candidates available then. */
	(| {
				readonly kind: "continue";
		  }
		| {
				readonly kind: "replay";
				/** Re-verify mutable process context after acquiring the descriptor barrier on pre-barrier plans. */
				readonly verifyAfterBarrier?: () => boolean | Promise<boolean>;
				/** Final proof after staging, while declining still leaves native execution intact. */
				readonly validate: () => boolean | Promise<boolean>;
				/** Release a reservation only when the native peer has definitely performed no adoption effects. */
				readonly settle?: (consumed: boolean) => void | Promise<void>;
				readonly output: readonly {
					readonly fd: 1 | 2;
					readonly data: Buffer;
				}[];
				/** Called only after the native tracer has made original execution impossible. */
				readonly commit?: () => Promise<void>;
				readonly adopted?: () => void;
				readonly exitCode: number;
				readonly outputStatusFlags?: readonly [number, number];
		  }
	);
export interface LinuxHeldExecOptions {
	readonly storeRoot: string;
	readonly reservedRoot?: boolean;
	readonly binary?: string;
	readonly observerBinary?: string;
	readonly signal?: AbortSignal;
}
type ActiveExecution = ReturnType<LinuxHeldExecBoundary["createAttachment"]>;
export interface HeldObservation {
	readonly sourceRoot: string;
	readonly scope?: ExecutionScope;
	readonly signal?: AbortSignal;
	/** Non-barrier pre-check before acquiring the stop-the-world descriptor barrier. */
	readonly probe?: (process: HeldExecProcess) => HeldExecDecision | Promise<HeldExecDecision | undefined> | undefined;
	readonly decide: (process: HeldExecProcess) => Promise<HeldExecDecision>;
	readonly descriptors?: boolean;
	readonly skipRoot?: boolean;
	readonly useFilter?: boolean;
	readonly coldLimit?: number;
}
export interface HeldExecAttachment {
	readonly pid?: number;
	readonly completion: Promise<void>;
	readonly retire: () => void;
}
interface WireRequest {
	readonly token: string;
	readonly execution: string;
	readonly pid: number;
	readonly tracer: number;
	readonly probe?: 1 | 2;
}
const HELD_FILTER_BYTES = 65536;
const HELD_FILTER_HEADER = 24;
const SHA256_PREFIX = "sha256:";

function commandKeyTag(commandKey: string): bigint | undefined {
	const sep = commandKey.indexOf("\0");
	if (sep <= 0) return undefined;
	const digest = commandKey.slice(sep + 1);
	if (!digest.startsWith(SHA256_PREFIX) || digest.length !== SHA256_PREFIX.length + 64) return undefined;
	const prefixHex = digest.slice(SHA256_PREFIX.length, SHA256_PREFIX.length + 16);
	if (!/^[0-9a-f]{16}$/i.test(prefixHex)) return undefined;
	const exe = commandKey.slice(0, sep);
	return (fnv1a64(Buffer.from(exe, "utf8")) ^ BigInt(`0x${prefixHex}`)) & FNV1A64_MASK;
}

/** A two-phase held-exec transport: arm the exit stub before committing reusable effects. */
export class LinuxHeldExecBoundary {
	private readonly token = randomBytes(32).toString("hex");
	private readonly active = new Map<string, ActiveExecution>();
	private readonly calls = new Set<
		PromiseWithResolvers<void> & {
			readonly controller: AbortController;
		}
	>();
	private readonly server: net.Server;
	private readonly sockets = new Set<net.Socket>();
	private readonly socketPath: string;
	private readonly filterPath: string;
	private filterFd?: number;
	private filterSeq = 0;
	private readonly filterBuf = Buffer.alloc(HELD_FILTER_BYTES);
	get endpoint() {
		return this.socketPath;
	}
	private closing?: Promise<void>;
	private readonly startup: (operation: number) => number;
	private readonly observerBinary: string;
	private constructor(socketPath: string, native: Awaited<ReturnType<typeof qualifyNativeStartup>>) {
		this.startup = native.startup;
		this.observerBinary = native.observer;
		this.socketPath = socketPath;
		this.filterPath = `${socketPath}.filter`;
		this.server = net.createServer({ allowHalfOpen: true }, (socket) => {
			this.sockets.add(socket);
			socket.on("error", () => socket.destroy());
			socket.once("close", () => this.sockets.delete(socket));
			void this.serve(socket);
		});
	}
	/** Publish exact candidate executables and sorted 64-bit command tags via seqlock-guarded shared memory. */
	updateFilter(executables?: Iterable<string>, commands?: Iterable<string>): void {
		const fd = this.filterFd;
		if (fd === undefined) return;
		// 0 = known table complete; 2 = intercept all (table unavailable/overflow).
		let mode = executables === undefined ? 2 : 0;
		let count = 0;
		let usedBytes = 0;
		let commandsComplete = 0;
		let cmdCount = 0;
		let payloadEnd = HELD_FILTER_HEADER;
		if (executables !== undefined) {
			const seen = new Set<string>();
			let offset = HELD_FILTER_HEADER;
			for (const exe of executables) {
				if (!exe || seen.has(exe)) continue;
				seen.add(exe);
				const len = Buffer.byteLength(exe);
				if (offset + len + 1 > HELD_FILTER_BYTES) {
					mode = 2;
					count = 0;
					usedBytes = 0;
					break;
				}
				this.filterBuf.write(exe, offset, len, "utf8");
				this.filterBuf[offset + len] = 0;
				offset += len + 1;
				count++;
			}
			if (mode !== 2) {
				usedBytes = offset - HELD_FILTER_HEADER;
				payloadEnd = offset;
				if (commands !== undefined) {
					const tagSet = new Set<bigint>();
					let valid = true;
					for (const key of commands) {
						const tag = commandKeyTag(key);
						if (tag === undefined) {
							valid = false;
							break;
						}
						tagSet.add(tag);
					}
					const tagsOffset = (HELD_FILTER_HEADER + usedBytes + 7) & ~7;
					if (valid && tagsOffset + tagSet.size * 8 <= HELD_FILTER_BYTES) {
						const tags = [...tagSet].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
						for (let pad = offset; pad < tagsOffset; pad++) this.filterBuf[pad] = 0;
						for (let i = 0; i < tags.length; i++) {
							this.filterBuf.writeBigUInt64LE(tags[i]!, tagsOffset + i * 8);
						}
						commandsComplete = 1;
						cmdCount = tags.length;
						payloadEnd = tagsOffset + tags.length * 8;
					}
				}
			}
		}
		const odd = (this.filterSeq + 1) >>> 0;
		this.filterBuf.writeUInt32LE(odd, 0);
		writeSync(fd, this.filterBuf, 0, 4, 0);
		this.filterBuf.writeUInt32LE(mode, 4);
		this.filterBuf.writeUInt32LE(count, 8);
		this.filterBuf.writeUInt32LE(usedBytes, 12);
		this.filterBuf.writeUInt32LE(commandsComplete, 16);
		this.filterBuf.writeUInt32LE(cmdCount, 20);
		writeSync(fd, this.filterBuf, 4, payloadEnd - 4, 4);
		const even = (odd + 1) >>> 0;
		this.filterSeq = even;
		this.filterBuf.writeUInt32LE(even, 0);
		writeSync(fd, this.filterBuf, 0, 4, 0);
	}
	static async open(options: LinuxHeldExecOptions): Promise<LinuxHeldExecBoundary> {
		if (process.platform !== "linux" || process.arch !== "x64") throw new Error("x86-64 Linux required");
		options.signal?.throwIfAborted();
		const binary = await resolveLinuxExecHelper(options.binary);
		let native: Awaited<ReturnType<typeof qualifyNativeStartup>>;
		try {
			native = await startupScope.exit(() =>
				qualifyNativeStartup(binary, {
					observer: options.observerBinary,
					signal: options.signal,
				}),
			);
		} catch (error) {
			options.signal?.throwIfAborted();
			throw new Error(
				`held-exec functional probe failed${await inheritedTracer()}: ${error instanceof Error ? error.message : error}`,
				{ cause: error },
			);
		}
		if (!options.reservedRoot) await mkdir(options.storeRoot, { recursive: true, mode: 0o700 });
		await chmod(options.storeRoot, 0o700);
		const candidate = path.join(
			options.storeRoot,
			`held-${process.pid}-${randomBytes(6).toString("hex")}.sock`,
		);
		const socketPath =
			Buffer.byteLength(candidate) < 104
				? candidate
				: path.join(
						"/tmp",
						`pi-held-${process.getuid?.() ?? 0}-${process.pid}-${randomBytes(6).toString("hex")}.sock`,
					);
		const boundary = new LinuxHeldExecBoundary(socketPath, native);
		await once(boundary.server.listen(socketPath), "listening");
		try {
			await chmod(socketPath, 0o600);
			const filterFd = openSync(
				boundary.filterPath,
				constants.O_CREAT | constants.O_RDWR | constants.O_TRUNC | constants.O_NOFOLLOW,
				0o600,
			);
			ftruncateSync(filterFd, HELD_FILTER_BYTES);
			boundary.filterFd = filterFd;
			boundary.updateFilter();
			options.signal?.throwIfAborted();
			return boundary;
		} catch (error) {
			await boundary.close();
			throw error;
		}
	}
	/** An existing whole-command adapter already owns its root; descendants still expose their operations. */
	static command<Value>(execute: () => Promise<Value>): Promise<Value> {
		const scope = startupScope.getStore();
		return scope ? startupScope.run({ ...scope, skipRoot: true }, execute) : execute();
	}
	/** The callback owns admission; each actual native child owns a distinct ticket and observer. */
	async observe<Value>(options: HeldObservation, execute: () => Promise<Value>): Promise<Value> {
		if (this.closing || options.signal?.aborted) return execute();
		const controller = new AbortController();
		const launches = new Map<ChildProcess, HeldExecAttachment>();
		const signal = AbortSignal.any([controller.signal, ...(options.signal ? [options.signal] : [])]);
		const snapshot = {
			...options,
			scope: snapshotExecutionScope(options.scope),
			signal,
		};
		let closed = false;
		const call = { controller, ...Promise.withResolvers<void>() };
		this.calls.add(call);
		try {
			return await startupScope.run(
				{
					skipRoot: options.skipRoot,
					launch: (start) => {
						if (closed || signal.aborted) return start();
						let gate = -1;
						let attachment: HeldExecAttachment | undefined;
						try {
							gate = this.startup(0);
							if (!Number.isInteger(gate) || gate < 0) throw new Error("native startup gate unavailable");
							attachment = this.attach({ ...snapshot, skipRoot: startupScope.getStore()?.skipRoot }, gate);
							if (!attachment.pid || this.startup(attachment.pid) !== 0)
								throw new Error("native observer unavailable");
						} catch {
							if (gate >= 0) this.startup(-1);
							try {
								attachment?.retire();
							} catch {
								/* The native launch still owns its result. */
							}
							return start();
						}
						let child: ChildProcess | undefined;
						try {
							child = start();
							return child;
						} finally {
							this.startup(-1);
							if (child?.pid) launches.set(child, attachment);
							else attachment.retire();
						}
					},
				},
				execute,
			);
		} finally {
			closed = true;
			for (const [child, attachment] of launches)
				if (child.exitCode === null && child.signalCode === null) attachment.retire();
			const settled = await Promise.allSettled([...launches.values()].map((attachment) => attachment.completion));
			this.calls.delete(call);
			call.resolve();
			for (const result of settled) if (result.status === "rejected") throw result.reason;
		}
	}
	/** The gate belongs to the launching thread; an observer may serve it from another worker. */
	attach(options: HeldObservation, gate: number): HeldExecAttachment {
		const { observer, completion, retire } = this.createAttachment(options, gate);
		return { pid: observer.pid, completion, retire };
	}
	private createAttachment(options: HeldObservation, gate: number) {
		if (this.closing) throw new Error("native observation is closing");
		const execution = randomBytes(24).toString("hex");
		const controller = new AbortController();
		const canonicalSourceRoot = (() => {
			if (!options.sourceRoot) return undefined;
			try {
				return realpathSync(options.sourceRoot);
			} catch {
				return path.resolve(options.sourceRoot);
			}
		})();
		const observer = startupScope.exit(() =>
			spawn(this.observerBinary, ["--attach"], {
				stdio: ["pipe", "pipe", "ignore", gate],
				env: {
					PI_SPEC_DOMAIN_SOCKET: process.env.PI_SPEC_DOMAIN_SOCKET,
					PI_SPEC_HELD_EXEC_SOCKET: this.socketPath,
					PI_SPEC_HELD_EXEC_TOKEN: this.token,
					PI_SPEC_HELD_EXEC_ID: execution,
					...(options.descriptors ? { PI_SPEC_HELD_EXEC_DESCRIPTORS: "1" } : {}),
					...(options.skipRoot ? { PI_SPEC_HELD_EXEC_ROOT: "skip" } : {}),
					...(canonicalSourceRoot ? { PI_SPEC_HELD_EXEC_SOURCE_ROOT: canonicalSourceRoot } : {}),
					...(options.useFilter === true && this.filterFd !== undefined
						? { PI_SPEC_HELD_EXEC_FILTER: this.filterPath }
						: {}),
					...(options.coldLimit && options.coldLimit > 0
						? { PI_SPEC_HELD_EXEC_COLD_LIMIT: String(options.coldLimit) }
						: {}),
				},
			}),
		);
		observer.on("error", () => {});
		observer.stdin?.on("error", () => {});
		observer.unref();
		const done = new Promise<void>((resolve) => {
			observer.once("close", () => resolve());
			observer.stdout!.once("data", (data) => {
				if (data.toString() === "R") {
					observer.stdout!.destroy();
					resolve();
				}
			});
		});
		const signal: AbortSignal = AbortSignal.any([
			controller.signal,
			...(options.signal ? [options.signal] : []),
		]);
		const retire = (): void => {
			if (!controller.signal.aborted) controller.abort(new Error("native observation retired"));
			observer.stdin?.end();
			for (const socket of active.sockets) socket.destroy();
		};
		const active = {
			...options,
			signal,
			observer,
			retire,
			failure: undefined as Error | undefined,
			probe: options.probe && startupScope.exit(() => AsyncResource.bind(options.probe!)),
			decide: startupScope.exit(() => AsyncResource.bind(options.decide)),
			barrier: (options.descriptors ? "descriptors" : "none") as HeldExecTiming["barrier"],
			pending: new PendingTasks(),
			sockets: new Set<net.Socket>(),
			completion: done.then(async (): Promise<void> => {
				this.active.delete(execution);
				await active.pending.drain();
				signal.removeEventListener("abort", retire);
				if (active.failure) throw active.failure;
			}),
		};
		active.completion.catch(() => undefined);
		this.active.set(execution, active);
		signal.addEventListener("abort", retire, { once: true });
		return active;
	}
	/** Attach at the controlled launch gate before the kernel installs its first image. */
	trace<Value>(options: HeldObservation, execute: () => Promise<Value>): Promise<Value> {
		return this.observe({ ...options, skipRoot: true }, execute);
	}
	close(): Promise<void> {
		return (this.closing ??= Promise.resolve().then(async () => {
			const stopped = new Promise<void>((resolve) => this.server.close(() => resolve()));
			for (const call of this.calls) call.controller.abort(new Error("held-exec boundary disposed"));
			const active = [...this.active.values()];
			for (const execution of active) execution.retire();
			for (const socket of this.sockets) socket.destroy();
			await Promise.allSettled([
				stopped,
				...[...this.calls].map((call) => call.promise),
				...active.map((execution) => execution.completion),
			]);
			if (this.filterFd !== undefined) {
				const fd = this.filterFd;
				this.filterFd = undefined;
				try { closeSync(fd); } catch {}
			}
			await rm(this.filterPath, { force: true }).catch(() => undefined);
			await rm(this.socketPath, { force: true }).catch(() => undefined);
		}));
	}
	private async serve(socket: net.Socket): Promise<void> {
		const requestedAt = performance.now();
		let prepared = false;
		let active: ActiveExecution | undefined;
		let decision: HeldExecDecision | undefined;
		let completedAt: number | undefined;
		let barrierUsed: HeldExecTiming["barrier"] | undefined;
		let outcome: HeldExecTiming["outcome"] = "declined";
		const { promise: pending, resolve: release } = Promise.withResolvers<void>();
		try {
			const request = parseRequest(await readLine(socket));
			active = request?.token === this.token ? this.active.get(request.execution) : undefined;
			active?.pending.track(pending);
			active?.sockets.add(socket);
			const statusText = request && active ? heldBy(request, active.observer) : undefined;
			if (!request || !active || !statusText) {
				return void socket.end("C\n");
			}
			active.signal.throwIfAborted();
			const heldProcess: HeldExecProcess = {
				pid: request.pid,
				sourceRoot: active.sourceRoot,
				scope: active.scope,
				signal: active.signal,
				statusText,
			};
			barrierUsed = request.probe ? "none" : active.barrier;
			let deferredBarrier = false;
					if (request.probe) {
						const fast = await active.probe?.(heldProcess);
						active.signal.throwIfAborted();
						if (fast?.kind === "continue") {
							decision = fast;
						} else if (fast?.kind === "replay") {
							decision = fast;
							deferredBarrier = true;
						} else {
							await writeProcessChannel(socket, Buffer.from("B\n"));
							if ((await readLine(socket)) !== "R") return void socket.end();
							barrierUsed = active.barrier;
							active.signal.throwIfAborted();
							decision = await active.decide(heldProcess);
						}
					} else {
						decision = await active.decide(heldProcess);
					}
					active.signal.throwIfAborted();
					if (decision.kind === "continue") {
						completedAt = performance.now();
						outcome = "continued";
						return void socket.end("C\n");
					}
			const code = decision.exitCode;
			const flags = decision.outputStatusFlags;
			const total = decision.output.reduce((sum, event) => sum + event.data.length, 0);
			if (
				!isSafeCount(code, 0, 255) ||
				decision.output.length > speculativeConfig().processReuse.maxOutputEvents ||
				total > speculativeConfig().processReuse.maxCaptureBytes ||
				decision.output.some((event) => ![1, 2].includes(event.fd) || !Buffer.isBuffer(event.data)) ||
				(flags !== undefined &&
					(flags.length !== 2 ||
						flags.some((v) => !isSafeCount(v, 0, OUTPUT_STATUS_FLAG_MASK) || (v & ~OUTPUT_STATUS_FLAG_MASK) !== 0)))
			)
				return void socket.end("C\n");
			const isolated = (!active.descriptors || (deferredBarrier && request.probe === 2)) && !decision.commit && !flags;
			if (isolated) {
				if (!(await decision.validate())) return void socket.end("C\n");
				active.signal.throwIfAborted();
			}
			const header = isolated ? "Z" : deferredBarrier ? "Q" : "P";
			const chunks: Buffer[] = [
				Buffer.from(
					flags
						? `${header} ${code} ${decision.output.length} ${total} ${flags[0]} ${flags[1]}\n`
						: `${header} ${code} ${decision.output.length} ${total}\n`,
				),
			];
			for (const event of decision.output) {
				chunks.push(Buffer.from(`O ${event.fd} ${event.data.length}\n`), event.data);
			}
			await writeProcessChannel(socket, chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks));
			if (isolated) {
				const done = await readLine(socket);
				if (done === "N") return void socket.end();
				prepared = true;
				if (done !== "D") throw new Error("held-exec adoption completion is unknown");
			} else {
				const acknowledgement = await readLine(socket);
				if (deferredBarrier) barrierUsed = active.barrier;
				if (acknowledgement === "N" || (deferredBarrier && acknowledgement === undefined)) return void socket.end();
				if (acknowledgement !== "S") throw new Error("held-exec staging was not acknowledged");
				active.signal.throwIfAborted();
				if (deferredBarrier && decision.verifyAfterBarrier && !(await decision.verifyAfterBarrier()))
					return void socket.end("C\n");
				if (!(await decision.validate())) return void socket.end("C\n");
				active.signal.throwIfAborted();
				// This grant owns the observed snapshot. Later source changes cannot alter the staged bytes.
				// Commit effects before arming the tracee's exit stub ("G") so a proven-recoverable pre-write
				// conflict (e.g. concurrent sibling mutation) cleanly falls back to native execution ("C").
				const expectAck = async (cmd: string, expected: string, message: string) => {
					await writeProcessChannel(socket, Buffer.from(cmd));
					if ((await readLine(socket)) !== expected) throw new Error(message);
				};
				if (decision.commit) {
					try {
						await decision.commit();
					} catch (error) {
						if (error instanceof EffectCommitFailure && error.disposition === "recoverable") throw error;
						prepared = true;
						// Effects may have mutated the workspace: arm the tracee's exit(125) stub before "F" so it never runs natively.
						try { await writeProcessChannel(socket, Buffer.from("G\n")); await readLine(socket); } catch {}
						throw error;
					}
					prepared = true;
					await expectAck("G\n", "A", "held-exec adoption was not acknowledged");
					await expectAck("R\n", "D", "held-exec adoption completion is unknown");
				} else {
					prepared = true;
					await expectAck("X\n", "D", "held-exec adoption completion is unknown");
				}
			}
			completedAt = performance.now();
			outcome = "adopted";
			try {
				decision.adopted?.();
			} catch {
				/* Feedback cannot poison a completed handoff. */
			}
			socket.end();
		} catch (error) {
			completedAt ??= performance.now();
			outcome = "failed";
			if (active && (prepared || isPoisonedEffectCommit(error))) {
				// The logical call, not just the held child, owns an irreversible handoff.
				active.failure ??= effectCommitFailure(
					new Error(`held-exec handoff failed: ${errorMessage(error)}`, { cause: error }),
					"poisoned",
				);
			}
			if (!socket.destroyed) socket.end(active?.failure ? "F\n" : "C\n");
		} finally {
			if (decision?.kind === "replay") {
				try {
					await decision.settle?.(prepared);
				} catch {
					/* A failed durable settlement leaves the claim unavailable. */
				}
			}
			if (active && decision?.observeTiming)
				try {
					decision.observeTiming({
						requestedAt,
						completedAt: completedAt ?? performance.now(),
						barrier: barrierUsed ?? active.barrier,
						outcome,
					});
				} catch {
					/* Timing evidence cannot replace the process outcome. */
				}
			active?.sockets.delete(socket);
			release();
		}
	}
}
let invocationPathBuf: Buffer | undefined;
function readInvokedPathSync(pid: number): string {
	const root = `/proc/${pid}`;
	const maxLen = speculativeConfig().processReuse.invocationPathBytes;
	const auxiliary = readFileSync(`${root}/auxv`);
	const memFd = openSync(`${root}/mem`, constants.O_RDONLY);
	try {
		if (!invocationPathBuf || invocationPathBuf.length < maxLen) invocationPathBuf = Buffer.allocUnsafe(maxLen);
		for (let at = 0; at + 16 <= auxiliary.length; at += 16) {
			if (auxiliary.readBigUInt64LE(at) === 31n) {
				const bytesRead = readSync(memFd, invocationPathBuf, 0, maxLen, Number(auxiliary.readBigUInt64LE(at + 8)));
				const end = invocationPathBuf.subarray(0, bytesRead).indexOf(0);
				if (end >= 0) return invocationPathBuf.subarray(0, end).toString();
				break;
			}
		}
	} finally {
		closeSync(memFd);
	}
	throw new Error("held process invocation name is unavailable");
}
export interface DeferredProcRaw extends PrefetchedProcessContext {
	readonly cmdline?: Buffer;
	readonly environ: Buffer;
	readonly status: string;
	readonly comm: string;
	readonly invokedPath: string;
}
export function captureDeferredProcSync(
	pid: number,
	descriptors: CheckedDescriptors,
	statusText?: string,
	hasArgv = false,
): DeferredProcRaw {
	const root = `/proc/${pid}`;
	const checked = descriptors._checked;
	const status = statusText ?? readFileSync(`${root}/status`, "utf8");
	return {
		...(hasArgv ? {} : { cmdline: readFileSync(`${root}/cmdline`) }),
		environ: readFileSync(`${root}/environ`),
		status,
		limits: readFileSync(`${root}/limits`),
		comm: readFileSync(`${root}/comm`, "utf8").replace(/\n$/, ""),
		invokedPath: readInvokedPathSync(pid),
		fdinfo: [0, 1, 2].map((fd) => (checked?.[fd] ? readFileSync(`${root}/fdinfo/${fd}`, "utf8") : undefined)),
		scheduling: captureProcessSchedulingSync(pid, undefined, status),
	};
}
/** Inspect the installed, stopped image synchronously once native scheduling probing is initialized. */
export function inspectHeldExecProcessSync(
	pid: number,
	executable: string,
	requireReplayable = false,
	descriptorNames?: readonly string[],
	prefetched?: {
		readonly cwd?: string;
		readonly argv?: readonly string[];
		readonly statusText?: string;
		readonly raw?: DeferredProcRaw;
	},
) {
	const root = `/proc/${pid}`;
	const raw = prefetched?.raw;
	const descriptors = descriptorNames ?? readdirSync(`${root}/fd`);
	const context = captureProcessContextSync(
		pid,
		descriptors,
		requireReplayable && !descriptorNames,
		nativeFilesystem,
		raw?.status ?? prefetched?.statusText,
		raw,
	);
	const cwd = prefetched?.cwd ?? readlinkSync(`${root}/cwd`);
	const argv = prefetched?.argv
		? [...prefetched.argv]
		: decodeNullFields(raw?.cmdline ?? readFileSync(`${root}/cmdline`));
	if (!argv.length) throw new Error("held process argv is empty");
	const environment = parseCanonicalEnvironment(raw?.environ ?? readFileSync(`${root}/environ`));
	const invokedPath = raw?.invokedPath ?? readInvokedPathSync(pid);
	return {
		executable,
		...context.launch,
		argv,
		cwd,
		environment,
		context,
		invocation: [invokedPath, raw?.comm ?? readFileSync(`${root}/comm`, "utf8").replace(/\n$/, "")] as const,
	};
}
export function readHeldExecArgv(pid: number): string[] | undefined {
	try {
		const argv = decodeNullFields(readFileSync(`/proc/${pid}/cmdline`));
		return argv.length ? argv : undefined;
	} catch {
		return undefined;
	}
}
export function decodeNullFields(bytes: Buffer): string[] {
	if (!isUtf8(bytes)) throw new Error("held process metadata is not valid UTF-8");
	const fields = bytes.toString("utf8").split("\0");
	if (fields.at(-1) === "") fields.pop();
	return fields;
}
let lastEnvRaw: Buffer | undefined;
let lastEnv: Record<string, string> | undefined;
export function parseCanonicalEnvironment(bytes: Buffer): Record<string, string> {
	if (lastEnvRaw && lastEnv && bytes.length === lastEnvRaw.length && bytes.equals(lastEnvRaw)) return lastEnv;
	const environment: Record<string, string> = Object.create(null);
	for (const entry of decodeNullFields(bytes)) {
		const separator = entry.indexOf("=");
		if (separator < 1 || Object.hasOwn(environment, entry.slice(0, separator)))
			throw new Error("held process environment is not canonical");
		environment[entry.slice(0, separator)] = entry.slice(separator + 1);
	}
	Object.freeze(environment);
	lastEnvRaw = Buffer.from(bytes);
	lastEnv = environment;
	return environment;
}
const TRACER_PID_RE = /^TracerPid:\s*(\d+)$/m;
const STATE_TRACED_RE = /^State:\s+t\b/m;
function parseRequest(line: string): WireRequest | undefined {
	try {
		const value = JSON.parse(line) as Partial<WireRequest>;
		const hasProbe = value.probe !== undefined;
		return /^[0-9a-f]{64}$/.test(value.token ?? "") &&
			/^[0-9a-f]{48}$/.test(value.execution ?? "") &&
			isSafeCount(value.pid, 1) &&
			isSafeCount(value.tracer, 1) &&
			Object.keys(value).length === 4 + (hasProbe ? 1 : 0) &&
			(!hasProbe || value.probe === 1 || value.probe === 2)
			? Object.freeze(value as WireRequest)
			: undefined;
	} catch {
		return undefined;
	}
}
export async function inheritedTracer(): Promise<string> {
	const tracer = TRACER_PID_RE.exec(await readFile("/proc/self/status", "utf8").catch(() => ""))?.[1];
	return tracer && tracer !== "0" ? `: processes here are already traced by pid ${tracer}` : "";
}
function heldBy({ pid, tracer }: WireRequest, observer: ChildProcess): string | undefined {
	const alive = () => observer.pid === tracer && observer.exitCode === null && observer.signalCode === null;
	if (!alive()) return undefined;
	try {
		const status = readFileSync(`/proc/${pid}/status`, "utf8");
		return alive() && Number(TRACER_PID_RE.exec(status)?.[1]) === tracer && STATE_TRACED_RE.test(status)
			? status
			: undefined;
	} catch {
		return undefined;
	}
}
async function readLine(socket: net.Socket): Promise<string> {
	const chunks = on(socket, "data", { close: ["end", "close"] });
	let body = "";
	try {
		socket.resume();
		for await (const [chunk] of chunks) {
			body += chunk.toString("utf8");
			const newline = body.indexOf("\n");
			if (newline >= 0) return body.slice(0, newline);
			if (Buffer.byteLength(body) > speculativeConfig().processReuse.maxRequestBytes)
				throw new Error("held-exec message too large");
		}
		throw new Error("held-exec peer closed");
	} finally {
		socket.pause();
	}
}
export function writeProcessChannel(channel: NodeJS.WritableStream, data: Buffer): Promise<void> {
	return new Promise((resolve, reject) =>
		channel.write(data, (error) => (error ? reject(error) : resolve())),
	);
}
export function isFileLockHeldSync(
	info: BigIntStats,
	exclusive: boolean,
	lines = readFileSync("/proc/locks", "utf8").split("\n"),
): boolean {
	const { dev } = info;
	const hex = (value: bigint) => value.toString(16).padStart(2, "0");
	const object = `${hex(((dev >> 8n) & 0xfffn) | ((dev >> 32n) & ~0xfffn))}:${hex((dev & 0xffn) | ((dev >> 12n) & ~0xffn))}:${info.ino}`;
	return lines.some((line) => {
		const [, access, locked] = /^\d+:\s+\w+\s+\w+\s+(READ|WRITE)\s+\S+\s+(\S+)\s/.exec(line) ?? [];
		return locked === object && (exclusive || access === "WRITE");
	});
}
export function readOccupiedHostPortsSync(): ReadonlySet<number> {
	const occupied = new Set<number>();
	for (const table of ["/proc/net/tcp", "/proc/net/tcp6", "/proc/net/udp", "/proc/net/udp6"]) {
		let content = "";
		try {
			content = readFileSync(table, "utf8");
		} catch {
			continue;
		}
		const lines = content.split("\n");
		for (let i = 1; i < lines.length; i++) {
			const local = lines[i]!.trim().split(/\s+/)[1];
			if (!local) continue;
			const colon = local.lastIndexOf(":");
			if (colon < 0) continue;
			const port = Number.parseInt(local.slice(colon + 1), 16);
			if (port > 0 && port <= 65535) occupied.add(port);
		}
	}
	return occupied;
}

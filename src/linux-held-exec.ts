import { AsyncResource } from "node:async_hooks";
import { isUtf8 } from "node:buffer";
import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { on, once } from "node:events";
import {
	closeSync,
	constants,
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
	effectCommitFailure,
	isPoisonedEffectCommit,
	snapshotExecutionScope,
	type ExecutionScope,
} from "./execution-world.ts";
import { immutableSnapshot, isSafeCount, sha256Digest } from "./primitives.ts";
import {
	captureProcessContext,
	captureProcessContextSync,
	processLaunchOptions,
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
import { OUTPUT_STATUS_FLAG_MASK, type DynamicDependency } from "./provenance-certificate.ts";
import { PendingTasks } from "./runtime-lifecycle.ts";
export { resolveLinuxExecHelper } from "./process-startup.mjs";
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
	const packetBodyBytes = 16 + capacities.domainValues * 8;
	const packet = Buffer.concat([Buffer.alloc(packetBodyBytes), Buffer.from(`${socket}\0`)]);
	const request = (operation: number, domain = 0n, values: readonly (number | bigint)[] | Buffer = []) => {
		const count = Buffer.isBuffer(values) ? Math.ceil(values.length / 8) : values.length;
		if (count > capacities.domainValues) throw new Error("execution domain query exceeds its batch limit");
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
			const reason =
				operation === 5 &&
				(
					{
						EACCES: "root_permissions: root must be caller-owned and not group/other writable",
						E2BIG: `root_depth_limit: at most ${capacities.domainAncestors} levels and distinct parent directories`,
						ENOSPC: `root_count_limit: at most ${capacities.domainRoots} roots`,
						ENAMETOOLONG: "root_path_limit: path must fit PATH_MAX",
						EINVAL: "root_not_canonical: use the resolved absolute directory",
					} as Record<string, string>
				)[code];
			throw new Error(reason || `execution_domain_unavailable:${code}`);
		}
		return packet;
	};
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
	const admitted = new Map<string, bigint>();
	const collector = {
		fingerprint,
		check,
		admitted,
		open: () => {
			const id = request(1).readBigUInt64LE(8);
			let phase: "open" | "watching" | "closed" = "open";
			let descriptor: number | undefined;
			let failure: string | undefined;
			return {
				get closed() {
					return phase === "closed";
				},
				get failure() {
					return failure;
				},
				trace: (broker = "") => {
					if (phase === "closed" || descriptor !== undefined)
						throw new Error("execution record owner is unavailable");
					descriptor = Number(request(11, id, Buffer.from(`${broker}\0`)).readBigUInt64LE(16));
					let offset = 0;
					return function* () {
						if (phase === "closed" || descriptor === undefined)
							throw new Error("execution record owner is closed");
						const fence = request(12, id);
						const length = Number(fence.readBigUInt64LE(16));
						if (
							fence.readUInt32LE(4) !== 4 ||
							fence.readBigUInt64LE(32) ||
							fence.readBigUInt64LE(24) > fence.readBigUInt64LE(40) ||
							!isSafeCount(length, offset, capacities.domainTraceBytes)
						)
							throw new Error("execution records are incomplete");
						while (offset < length) {
							const bytes = Buffer.allocUnsafe(Math.min(length - offset, 64 * 1024));
							if (readSync(descriptor, bytes, 0, bytes.length, offset) !== bytes.length)
								throw new Error("execution records changed while reading");
							offset += bytes.length;
							yield bytes;
						}
					};
				},
				launch: (command: readonly [string, ...string[]]): readonly [string, ...string[]] => [
					binary,
					"--execution-domain",
					String(id),
					socket,
					...command,
				],
				watch: (roots: readonly string[]) => {
					if (phase === "closed") return "execution record owner is closed";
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
					}[],
				) => {
					if (phase !== "watching") return false;
					try {
						for (let index = 0; index < objects.length; index += changeBatch) {
							const descriptors: number[] = [];
							const values: (number | bigint)[] = [];
							try {
								for (const info of objects.slice(index, index + changeBatch)) {
									const descriptor = openSync(info.path, 0x200000 | constants.O_NOFOLLOW);
									descriptors.push(descriptor);
									values.push(descriptor, info.dev, info.ino);
								}
								request(13, id, values);
							} finally {
								for (const descriptor of descriptors) closeSync(descriptor);
							}
						}
						return true;
					} catch {
						return false;
					}
				},
				version: () => {
					if (phase !== "watching") return;
					const answer = request(6, id);
					const global = answer.readBigUInt64LE(24);
					const domain = answer.readBigUInt64LE(32);
					failure = global || domain
						? `observer_history_incomplete:global=0x${global.toString(16)},domain=0x${domain.toString(16)}`
						: undefined;
					return failure ? undefined : answer.readBigUInt64LE(16);
				},
				changes: (
					since: bigint,
					inputs: readonly {
						readonly dev: bigint;
						readonly ino: bigint;
						readonly contents?: boolean;
						readonly atime?: boolean;
					}[],
				) => {
					if (phase !== "watching") return;
					const DOMAIN_CHANGE_MODIFIED = 1n;
					const DOMAIN_CHANGE_UNSTABLE = 2n;
					const DOMAIN_CHANGE_OPENED_WRITE = 4n;
					const DOMAIN_QUERY_VERSION = 1;
					const DOMAIN_QUERY_BINDING = 2;
					const DOMAIN_QUERY_NON_ATIME = 4;
					const objects = new Set<string>();
					const unstable = new Set<string>();
					const openedWrite = new Set<string>();
					let version: bigint | undefined;
					try {
						for (let start = 0; start < Math.max(1, inputs.length); start += changeBatch) {
							const batch = inputs.slice(start, start + changeBatch);
							const values: (number | bigint)[] = [since];
							for (const input of batch) {
								const queryFlags =
									input.contents === false
										? DOMAIN_QUERY_BINDING
										: (input.atime === false ? DOMAIN_QUERY_NON_ATIME : DOMAIN_QUERY_VERSION) |
											DOMAIN_QUERY_BINDING;
								values.push(input.dev, input.ino, queryFlags);
							}
							const answer = request(7, id, values);
							if (answer.readUInt32LE(4) !== values.length) return;
							version ??= answer.readBigUInt64LE(16);
							for (const [index, input] of batch.entries()) {
								const flags = answer.readBigUInt64LE(40 + index * 24);
								const key = `${input.dev}:${input.ino}`;
								if (flags & DOMAIN_CHANGE_MODIFIED) objects.add(key);
								if (flags & DOMAIN_CHANGE_UNSTABLE) unstable.add(key);
								if (flags & DOMAIN_CHANGE_OPENED_WRITE) openedWrite.add(key);
							}
						}
						return { version: version!, objects, unstable, openedWrite };
					} catch {
						return;
					}
				},
				freeze: (lowPriority: boolean) => {
					if (phase === "closed") return false;
					try {
						request(14, id, [lowPriority ? 1 : 0]);
						return true;
					} catch {
						return false;
					}
				},
				activity: (): { readonly cpuUsec: bigint; readonly processCount: number } | undefined => {
					if (phase === "closed") return undefined;
					try {
						const answer = request(15, id);
						if (answer.readUInt32LE(4) < 2) return undefined;
						return {
							cpuUsec: answer.readBigUInt64LE(16),
							processCount: Number(answer.readBigUInt64LE(24)),
						};
					} catch {
						return undefined;
					}
				},
				close: () => {
					if (phase === "closed") return;
					phase = "closed";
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
 * after the native consumer has staged its immutable bytes and before it is armed. */
export function executionDomainProof(
	collector: Awaited<ReturnType<typeof executionDomainCollector>>,
	root: string,
) {
	const namespace = statSync("/proc/self/ns/mnt", { bigint: true });
	const domain = collector.open();
	const initReason = domain.watch([root]) ?? "";
	const admitted = collector.admitted;
	const pathCache = new Map<
		string,
		{ dev: bigint; ino: bigint; isSymlink: boolean; hasSymlink: boolean; at: bigint }
	>();
	const bind = (since: bigint | undefined, initialReason: string, owned: boolean) => {
		let reason = initialReason;
		if (since === undefined) reason ||= domain.failure || "observer_unavailable";
		return {
			root,
			get reason() {
				return reason;
			},
			version() {
				return domain.closed ? undefined : domain.version();
			},
			snapshot() {
				if (domain.closed) return bind(undefined, "execution record owner is closed", false);
				return bind(domain.version(), initReason, false);
			},
			verifySince(
				sinceVersion: bigint | undefined,
				dependencies: readonly DynamicDependency[],
				resolve: (target: string) => string | undefined,
			): { readonly valid: boolean; readonly reason?: string } {
				if (domain.closed) return { valid: false, reason: "execution record owner is closed" };
				const view = bind(sinceVersion, initReason, false);
				const valid = view.seal(dependencies, resolve)();
				return { valid, reason: valid ? undefined : view.reason };
			},
			seal(
				dependencies: readonly DynamicDependency[],
				resolve: (target: string) => string | undefined,
				ephemeralAbsences?: ReadonlySet<string>,
			): () => boolean {
				type ObservedObject = { dev: bigint; ino: bigint; path: string };
				type ObservedBinding = { dev: bigint; ino: bigint; contents: boolean; atime: boolean };
				type ObservedPath = { path: string; dev: bigint; ino: bigint; isSymlink: boolean; hasSymlink: boolean };
				let objects = new Map<string, ObservedObject>();
				let bindings = new Map<string, ObservedBinding>();
				let locks: Array<{ readonly path: string; readonly exclusive: boolean }> = [];
				let inputs: ObservedBinding[] = [];
				let observedPaths: ObservedPath[] = [];
				let usedCachedPaths = false;
				let minPathAt: bigint | undefined;
				let supported = since !== undefined;
				const collect = (useCache: boolean) => {
					objects = new Map();
					bindings = new Map();
					locks = [];
					observedPaths = [];
					usedCachedPaths = false;
					minPathAt = undefined;
					supported = since !== undefined;
					const lookedUp = new Map<string, { dev: bigint; ino: bigint; hasSymlink: boolean }>();
					const observe = (target: string, contents: boolean, atime = false): boolean => {
						let first = true;
						const visited: Array<{ path: string; dev: bigint; ino: bigint; isSymlink: boolean }> = [];
						let ancestorHasSymlink = false;
						const recordTarget = (dev: bigint, ino: bigint) => {
							const key = `${dev}:${ino}`;
							const prev = bindings.get(key);
							const leafContents = first && contents;
							bindings.set(key, {
								dev,
								ino,
								contents: prev?.contents || leafContents,
								atime: prev?.atime || (leafContents && atime),
							});
							if (leafContents) objects.set(key, { dev, ino, path: target });
						};
						for (;;) {
							const previous = lookedUp.get(target);
							if (previous) {
								recordTarget(previous.dev, previous.ino);
								ancestorHasSymlink = previous.hasSymlink;
								break;
							}
							const cached = useCache ? pathCache.get(target) : undefined;
							if (cached) {
								usedCachedPaths = true;
								if (minPathAt === undefined || cached.at < minPathAt) minPathAt = cached.at;
								recordTarget(cached.dev, cached.ino);
								visited.push({ path: target, dev: cached.dev, ino: cached.ino, isSymlink: cached.isSymlink });
							} else {
								try {
									const info = lstatSync(target, { bigint: true });
									recordTarget(info.dev, info.ino);
									visited.push({ path: target, dev: info.dev, ino: info.ino, isSymlink: info.isSymbolicLink() });
								} catch (error) {
									if (!["ENOENT", "ENOTDIR"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
									ancestorHasSymlink = true;
								}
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
							lookedUp.set(item.path, { dev: item.dev, ino: item.ino, hasSymlink });
							observedPaths.push({ ...item, hasSymlink });
						}
						return hasSymlink;
					};
					try {
						for (const input of dependencies) {
							if (input.kind === "lock") {
								const target = resolve(input.path);
								if (!target) {
									reason = "unmapped_path";
									supported = false;
									continue;
								}
								observe(target, true);
								locks.push({ path: target, exclusive: input.exclusive });
								continue;
							}
							for (const logical of [input.path, ...(input.kind === "file" ? (input.aliases ?? []) : [])]) {
								let target = resolve(logical);
								if (!target) {
									reason = "unmapped_path";
									supported = false;
									continue;
								}
								const ephemeralAbsence = input.kind === "absence" && Boolean(ephemeralAbsences?.has(logical));
								if (input.kind === "absence") {
									target = path.dirname(target);
									for (;;) {
										if (useCache && pathCache.has(target)) break;
										try {
											lstatSync(target);
											break;
										} catch (error) {
											if (
												!["ENOENT", "ENOTDIR"].includes((error as NodeJS.ErrnoException).code ?? "") ||
												target === path.dirname(target)
											)
												throw error;
											target = path.dirname(target);
										}
									}
								}
								const needsAtime = input.kind === "metadata" && (!input.fields || input.fields.includes("atimeNs"));
								const mayHaveSymlink = observe(target, !ephemeralAbsence, needsAtime);
								// Preserve symlink lookup ancestors as well as the resolved object's ancestors.
								if (mayHaveSymlink || target.includes("/.") || target.includes("//")) {
									try {
										const resolved = realpathSync.native(target);
										if (resolved !== target) observe(resolved, !ephemeralAbsence, needsAtime);
									} catch (error) {
										if (input.kind !== "symlink" || (error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
									}
								}
							}
						}
					} catch (error) {
						reason = `input_lookup:${(error as Error).message}`;
						supported = false;
					}
					inputs = [...bindings.values()];
				};
				collect(true);
				const recordPaths = (at: bigint) => {
					for (const item of observedPaths)
						pathCache.set(item.path, {
							dev: item.dev,
							ino: item.ino,
							isSymlink: item.isSymlink,
							hasSymlink: item.hasSymlink,
							at,
						});
					if (usedCachedPaths) minPathAt = at;
				};
				const describeDiscontinuity = (changed?: ReadonlySet<string>): string => {
					if (!changed || changed.size === 0) return domain.failure || "observer_discontinuity";
					const firstKey = changed.values().next().value!;
					const targetPath =
						objects.get(firstKey)?.path ??
						observedPaths.find((item) => `${item.dev}:${item.ino}` === firstKey)?.path ??
						firstKey;
					return `input_changed:${targetPath}`;
				};
				return () => {
					try {
						if (!supported || domain.closed) return false;
						let checkSince = since!;
						if (usedCachedPaths && minPathAt !== undefined && minPathAt < checkSince) checkSince = minPathAt;
						for (const key of objects.keys()) {
							const at = admitted.get(key);
							if (at !== undefined && at < checkSince) checkSince = at;
						}
						let initial = domain.changes(checkSince, inputs);
						const verifiedAdmitted = new Set<string>();
						let preVersion: bigint;
						if (!initial) {
							admitted.clear();
							pathCache.clear();
							if (checkSince < since!) {
								if (usedCachedPaths) {
									collect(false);
									if (!supported) return false;
								}
								initial = domain.changes(since!, inputs);
							}
							if (!initial || initial.objects.size) {
								reason = describeDiscontinuity(initial?.objects);
								return false;
							}
							preVersion = initial.version;
							recordPaths(preVersion);
						} else {
							for (const key of objects.keys()) {
								if (!admitted.has(key)) continue;
								if (initial.objects.has(key) || initial.openedWrite.has(key)) {
									admitted.delete(key);
								} else {
									admitted.set(key, initial.version);
									verifiedAdmitted.add(key);
								}
							}
							if (initial.objects.size) {
								if (usedCachedPaths) {
									pathCache.clear();
									collect(false);
									if (!supported) return false;
									const fresh = domain.changes(since!, inputs);
									if (!fresh || fresh.objects.size) {
										reason = describeDiscontinuity(fresh?.objects);
										return false;
									}
									for (const key of fresh.openedWrite) {
										verifiedAdmitted.delete(key);
										admitted.delete(key);
									}
									preVersion = fresh.version;
									recordPaths(preVersion);
								} else if (checkSince === since!) {
									reason = describeDiscontinuity(initial.objects);
									return false;
								} else {
									const changedInputs = inputs.filter((input) => initial!.objects.has(`${input.dev}:${input.ino}`));
									const recheck = domain.changes(since!, changedInputs);
									if (!recheck || recheck.objects.size) {
										reason = describeDiscontinuity(recheck?.objects);
										return false;
									}
									for (const key of recheck.openedWrite) {
										verifiedAdmitted.delete(key);
										admitted.delete(key);
									}
									preVersion = recheck.version;
									recordPaths(preVersion);
								}
							} else {
								preVersion = initial.version;
								recordPaths(preVersion);
							}
						}
						const toAdmit: ObservedObject[] = [];
						for (const [key, obj] of objects) if (!verifiedAdmitted.has(key)) toAdmit.push(obj);
						if (toAdmit.length) {
							if (!domain.admit(toAdmit)) {
								reason = "input_census_unstable_or_unsupported";
								return false;
							}
							const post = domain.changes(since!, inputs);
							if (!post || post.objects.size) {
								reason = describeDiscontinuity(post?.objects);
								return false;
							}
							for (const obj of toAdmit) admitted.set(`${obj.dev}:${obj.ino}`, preVersion);
						}
						if (locks.length) {
							const lines = readFileSync("/proc/locks", "utf8").split("\n");
							const hex = (value: bigint) => value.toString(16).padStart(2, "0");
							for (const lock of locks) {
								const info = lstatSync(lock.path, { bigint: true });
								if (!info.isFile()) {
									reason = "lock_target_changed";
									return false;
								}
								const { dev } = info;
								const object = `${hex(((dev >> 8n) & 0xfffn) | ((dev >> 32n) & ~0xfffn))}:${hex((dev & 0xffn) | ((dev >> 12n) & ~0xffn))}:${info.ino}`;
								const held = lines.some((line) => {
									const [, access, locked] = /^\d+:\s+\w+\s+\w+\s+(READ|WRITE)\s+\S+\s+(\S+)\s/.exec(line) ?? [];
									return locked === object && (lock.exclusive || access === "WRITE");
								});
								if (held) {
									reason = "lock_held";
									return false;
								}
							}
						}
						if (statSync("/proc/self/ns/mnt", { bigint: true }).ino !== namespace.ino) {
							reason = "mount_namespace_changed";
							return false;
						}
						return true;
					} catch (error) {
						reason = `observer_error:${(error as Error).message}`;
						return false;
					}
				};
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
	return bind(domain.version(), initReason, true);
}
export interface HeldExecProcess {
	/** Host-owned launch identity and ordered exec event; never a reusable bare PID. */
	readonly id: string;
	readonly sequence: number;
	readonly pid: number;
	readonly tracerPid: number;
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
	readonly context: Pick<ProcessExecutionContext, "key" | "umask" | "descriptorTypes">;
}
export interface HeldExecClock {
	readonly startedAt: number;
	readonly completedAt: number;
}
/** Same-process transport clocks; native completion exists only when the existing decision requested it. */
export interface HeldExecTiming {
	readonly requestedAt: number;
	readonly completedAt: number;
	readonly committedAt?: number;
	readonly barrier: "none" | "descriptors";
	readonly outcome: "continued" | "adopted" | "declined" | "failed";
	readonly native?: HeldExecClock;
}
export type HeldExecDecision = {
	readonly observeTiming?: (timing: HeldExecTiming) => void;
} &
	/** Continue only this held launch; a later launch must observe candidates available then. */
	(| {
				readonly kind: "continue";
				readonly observeCompletion?: (
					durationMs: number | undefined,
					clock?: HeldExecClock,
				) => void | Promise<void>;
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
				readonly commit: () => Promise<void>;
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
	readonly execRoutePrefix?: string;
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
	readonly probe?: 1;
}
const HELD_FILTER_BYTES = 65536;
const HELD_FILTER_HEADER = 24;
const FNV1A_64_OFFSET = 0xcbf29ce484222325n;
const FNV1A_64_PRIME = 0x100000001b3n;
const U64_MASK = 0xffffffffffffffffn;
const SHA256_PREFIX = "sha256:";

function fnv1a64(bytes: Uint8Array): bigint {
	let hash = FNV1A_64_OFFSET;
	for (let i = 0; i < bytes.length; i++) {
		hash = ((hash ^ BigInt(bytes[i]!)) * FNV1A_64_PRIME) & U64_MASK;
	}
	return hash;
}
function commandKeyTag(commandKey: string): bigint | undefined {
	const sep = commandKey.indexOf("\0");
	if (sep <= 0) return undefined;
	const digest = commandKey.slice(sep + 1);
	if (!digest.startsWith(SHA256_PREFIX) || digest.length !== SHA256_PREFIX.length + 64) return undefined;
	const prefixHex = digest.slice(SHA256_PREFIX.length, SHA256_PREFIX.length + 16);
	if (!/^[0-9a-f]{16}$/i.test(prefixHex)) return undefined;
	const exe = commandKey.slice(0, sep);
	return (fnv1a64(Buffer.from(exe, "utf8")) ^ BigInt(`0x${prefixHex}`)) & U64_MASK;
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
	updateFilter(interceptAll: boolean, executables?: Iterable<string>, commands?: Iterable<string>): void {
		const fd = this.filterFd;
		if (fd === undefined) return;
		let effectiveAll = interceptAll;
		let count = 0;
		let usedBytes = 0;
		let commandsComplete = 0;
		let cmdCount = 0;
		let payloadEnd = HELD_FILTER_HEADER;
		if (!effectiveAll && executables) {
			const seen = new Set<string>();
			let offset = HELD_FILTER_HEADER;
			for (const exe of executables) {
				if (!exe || seen.has(exe)) continue;
				seen.add(exe);
				const len = Buffer.byteLength(exe);
				if (offset + len + 1 > HELD_FILTER_BYTES) {
					effectiveAll = true;
					count = 0;
					usedBytes = 0;
					break;
				}
				this.filterBuf.write(exe, offset, len, "utf8");
				this.filterBuf[offset + len] = 0;
				offset += len + 1;
				count++;
			}
			if (!effectiveAll) {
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
		this.filterBuf.writeUInt32LE(effectiveAll ? 1 : 0, 4);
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
			boundary.updateFilter(true);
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
					...(options.useFilter && this.filterFd !== undefined ? { PI_SPEC_HELD_EXEC_FILTER: this.filterPath } : {}),
					...(options.execRoutePrefix ? { PI_SPEC_HELD_EXEC_ROUTE_PREFIX: options.execRoutePrefix } : {}),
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
			sequence: 0,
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
		let native: HeldExecClock | undefined;
		let completedAt: number | undefined;
		let committedAt: number | undefined;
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
				id: `${request.execution}:${++active.sequence}`,
				sequence: active.sequence,
				pid: request.pid,
				tracerPid: request.tracer,
				sourceRoot: active.sourceRoot,
				scope: active.scope,
				signal: active.signal,
				statusText,
			};
			barrierUsed = request.probe ? "none" : active.barrier;
			if (request.probe) {
				const fast = await active.probe?.(heldProcess);
				active.signal.throwIfAborted();
				if (fast && fast.kind === "continue") {
					decision = fast;
					completedAt = performance.now();
					outcome = "continued";
					if (!fast.observeCompletion) return void socket.end("C\n");
					native = await observeCompletion(socket, fast.observeCompletion);
					if (native) completedAt = native.startedAt;
					return;
				}
				if (fast?.kind === "replay") {
					decision = fast;
					await writeProcessChannel(socket, Buffer.from("B\n"));
					if ((await readLine(socket)) !== "R") return void socket.end();
					barrierUsed = active.barrier;
					active.signal.throwIfAborted();
					if (fast.verifyAfterBarrier && !(await fast.verifyAfterBarrier())) {
						return void socket.end("C\n");
					}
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
				if (!decision.observeCompletion) return void socket.end("C\n");
				native = await observeCompletion(socket, decision.observeCompletion);
				if (native) completedAt = native.startedAt;
				return;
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
			const stageHeader = Buffer.from(
				flags
					? `P ${code} ${decision.output.length} ${total} ${flags[0]} ${flags[1]}\n`
					: `P ${code} ${decision.output.length} ${total}\n`,
			);
			if (!decision.output.length) {
				await writeProcessChannel(socket, stageHeader);
			} else {
				const frames: Buffer[] = [stageHeader];
				for (const event of decision.output) {
					frames.push(Buffer.from(`O ${event.fd} ${event.data.length}\n`), event.data);
				}
				await writeProcessChannel(socket, Buffer.concat(frames));
			}
			const acknowledgement = await readLine(socket);
			if (acknowledgement === "N") return void socket.end();
			if (acknowledgement !== "S") throw new Error("held-exec staging was not acknowledged");
			if (!(await decision.validate())) return void socket.end("C\n");
			active.signal.throwIfAborted();
			// This grant owns the observed snapshot. Later source changes cannot alter the staged bytes.
			// From this point a lost ACK may mean the peer has already armed its exit stub.
			prepared = true;
			await writeProcessChannel(socket, Buffer.from("G\n"));
			if ((await readLine(socket)) !== "A") throw new Error("held-exec adoption was not acknowledged");
			active.signal.throwIfAborted();
			await decision.commit();
			committedAt = performance.now();
			await writeProcessChannel(socket, Buffer.from("R\n"));
			if ((await readLine(socket)) !== "D") throw new Error("held-exec adoption completion is unknown");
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
					new Error("held-exec handoff failed", { cause: error }),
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
				completedAt ??= performance.now();
			}
			if (active && decision?.observeTiming)
				try {
					decision.observeTiming({
						requestedAt,
						completedAt: completedAt ?? performance.now(),
						barrier: barrierUsed ?? active.barrier,
						outcome,
						...(committedAt !== undefined ? { committedAt } : {}),
						...(native ? { native } : {}),
					});
				} catch {
					/* Timing evidence cannot replace the process outcome. */
				}
			active?.sockets.delete(socket);
			release();
		}
	}
}
async function observeCompletion(
	socket: net.Socket,
	observe: (durationMs: number | undefined, clock?: HeldExecClock) => void | Promise<void>,
): Promise<HeldExecClock | undefined> {
	const startedAt = performance.now();
	let clock: HeldExecClock | undefined;
	try {
		await writeProcessChannel(socket, Buffer.from("O\n"));
		if ((await readLine(socket)) === "D")
			clock = Object.freeze({ startedAt, completedAt: performance.now() });
	} finally {
		try {
			await observe(clock && Math.max(0, clock.completedAt - clock.startedAt), clock);
		} catch {
			// Drain optional observation without replacing the already-authorized process outcome.
		}
		socket.end();
	}
	return clock;
}
function finishInspectHeldExec(
	pid: number,
	executable: string,
	context: ProcessExecutionContext,
	prefetched?: { readonly cwd?: string; readonly argv?: readonly string[] },
) {
	const root = `/proc/${pid}`;
	const cwd = prefetched?.cwd ?? readlinkSync(`${root}/cwd`);
	const argv = prefetched?.argv ? [...prefetched.argv] : decodeNullFields(readFileSync(`${root}/cmdline`));
	const environmentBytes = readFileSync(`${root}/environ`);
	if (!argv.length) throw new Error("held process argv is empty");
	const environment: Record<string, string> = Object.create(null);
	for (const entry of decodeNullFields(environmentBytes)) {
		const separator = entry.indexOf("=");
		if (separator < 1 || Object.hasOwn(environment, entry.slice(0, separator)))
			throw new Error("held process environment is not canonical");
		environment[entry.slice(0, separator)] = entry.slice(separator + 1);
	}
	let invokedPath: string | undefined;
	const auxiliary = readFileSync(`${root}/auxv`);
	const memFd = openSync(`${root}/mem`, constants.O_RDONLY);
	try {
		for (let at = 0; at + 16 <= auxiliary.length; at += 16)
			if (auxiliary.readBigUInt64LE(at) === 31n) {
				const bytes = Buffer.alloc(speculativeConfig().processReuse.invocationPathBytes);
				const bytesRead = readSync(
					memFd,
					bytes,
					0,
					bytes.length,
					Number(auxiliary.readBigUInt64LE(at + 8)),
				);
				const end = bytes.subarray(0, bytesRead).indexOf(0);
				if (end >= 0) invokedPath = bytes.subarray(0, end).toString();
				break;
			}
	} finally {
		closeSync(memFd);
	}
	if (!invokedPath) throw new Error("held process invocation name is unavailable");
	return {
		executable,
		...processLaunchOptions(context),
		argv,
		cwd,
		environment,
		context,
		invocation: [invokedPath, readFileSync(`${root}/comm`, "utf8").replace(/\n$/, "")] as const,
	};
}
/** Inspect the installed, stopped image synchronously once native scheduling probing is initialized. */
export function inspectHeldExecProcessSync(
	pid: number,
	executable: string,
	requireReplayable = false,
	descriptorNames?: readonly string[],
	prefetched?: { readonly cwd?: string; readonly argv?: readonly string[]; readonly statusText?: string },
) {
	if (!nativeFilesystem) return undefined;
	const descriptors = descriptorNames ?? readdirSync(`/proc/${pid}/fd`);
	const context = captureProcessContextSync(pid, descriptors, requireReplayable && !descriptorNames, nativeFilesystem, prefetched?.statusText);
	return finishInspectHeldExec(pid, executable, context, prefetched);
}
/** Inspect the installed, stopped image and its complete inherited descriptor table. */
export async function inspectHeldExecProcess(
	pid: number,
	executable: string,
	requireReplayable = false,
	descriptorNames?: readonly string[],
	prefetched?: { readonly cwd?: string; readonly argv?: readonly string[]; readonly statusText?: string },
) {
	const sync = inspectHeldExecProcessSync(pid, executable, requireReplayable, descriptorNames, prefetched);
	if (sync) return sync;
	const descriptors = descriptorNames ?? readdirSync(`/proc/${pid}/fd`);
	const context = await captureProcessContext(pid, descriptors, requireReplayable && !descriptorNames, prefetched?.statusText);
	return finishInspectHeldExec(pid, executable, context, prefetched);
}
export function readHeldExecArgv(pid: number): string[] | undefined {
	try {
		const argv = decodeNullFields(readFileSync(`/proc/${pid}/cmdline`));
		return argv.length ? argv : undefined;
	} catch {
		return undefined;
	}
}
function decodeNullFields(bytes: Buffer): string[] {
	if (!isUtf8(bytes)) throw new Error("held process metadata is not valid UTF-8");
	const fields = bytes.toString("utf8").split("\0");
	if (fields.at(-1) === "") fields.pop();
	return fields;
}
function parseRequest(line: string): WireRequest | undefined {
	try {
		const value = JSON.parse(line) as Partial<WireRequest>;
		const keys = Object.keys(value).length;
		return /^[0-9a-f]{64}$/.test(value.token ?? "") &&
			/^[0-9a-f]{48}$/.test(value.execution ?? "") &&
			isSafeCount(value.pid, 1) &&
			isSafeCount(value.tracer, 1) &&
			(keys === 4 || (keys === 5 && value.probe === 1))
			? immutableSnapshot(value as WireRequest)
			: undefined;
	} catch {
		return undefined;
	}
}
export async function inheritedTracer(): Promise<string> {
	const tracer = /^TracerPid:\s*([1-9]\d*)$/m.exec(
		await readFile("/proc/self/status", "utf8").catch(() => ""),
	)?.[1];
	return tracer ? `: processes here are already traced by pid ${tracer}` : "";
}
function heldBy({ pid, tracer }: WireRequest, observer: ChildProcess): string | undefined {
	const alive = () => observer.pid === tracer && observer.exitCode === null && observer.signalCode === null;
	if (!alive()) return undefined;
	try {
		const status = readFileSync(`/proc/${pid}/status`, "utf8");
		return alive() && new RegExp(`^TracerPid:\\s*${tracer}$`, "m").test(status) && /^State:\s+t\b/m.test(status)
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

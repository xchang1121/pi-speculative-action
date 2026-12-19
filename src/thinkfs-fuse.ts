import { createHash, randomUUID } from "node:crypto";
import { constants as fsConstants, lstatSync, type BigIntStats } from "node:fs";
import { access, chmod, copyFile, lstat, mkdir, mkdtemp, open, readdir, readFile, readlink, realpath, rm, symlink, utimes } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { speculativeConfig } from "./config-schema.ts";
import { hashExecutableFile, invalidateSharedFilesystemReadView, mapFilesystem } from "./filesystem-evidence.ts";
import { BoundedRecencyMap, errorMessage, execHostFile, execHostText, resolveHostExecutable, speculativeTempDir } from "./primitives.ts";

const THINKFS_EPOCH = "thinkfs-fuse-identity-blocks-v1";
const THINKFS_PROBE_CONTENT = "packed-zstd";
const THINKFS_PROBE_DURABILITY = "disposable";
const THINKFS_DEFAULT_STORE_FALLBACK = "/mnt/verity/tmp";
const THINKFS_SHORT_HASH_CHARS = 12;

export interface ThinkfsCapabilityOptions {
	readonly thinkfsBinary?: string;
	readonly thinkfsStoreDir?: string;
	readonly fusermountBinary?: string;
}

export type ThinkfsCapability =
	| {
			readonly available: true;
			readonly binary: string;
			readonly fusermountBinary: string;
			readonly storeBaseDir: string;
			readonly fingerprint: string;
			readonly detail: string;
	  }
	| {
			readonly available: false;
			readonly detail: string;
	  };

export interface ThinkfsDiffChange {
	readonly kind: string;
	readonly path: string;
}

export interface ThinkfsJournalBaselineIndex {
	readonly byHostIno: ReadonlyMap<bigint, { readonly paths: readonly string[]; readonly isDir: boolean }>;
}

export interface ThinkfsVersionSource {
	readonly version: () => bigint | undefined;
	readonly changes: (
		since: bigint,
		inputs: readonly { readonly dev: bigint; readonly ino: bigint; readonly atime?: boolean }[],
	) => { readonly version: bigint; readonly objects: ReadonlySet<string> } | undefined;
}

export type ThinkfsBranchDelta =
	| { readonly kind: "unchanged" }
	| { readonly kind: "delta"; readonly paths: readonly string[]; readonly hasDeletions: boolean }
	| { readonly kind: "full"; readonly changes: readonly ThinkfsDiffChange[] };

export interface ThinkfsDeltaTracker {
	readonly poll: (
		baselineIndex?: ThinkfsJournalBaselineIndex,
		versions?: ThinkfsVersionSource,
	) => Promise<ThinkfsBranchDelta>;
}

export interface ThinkfsMount {
	readonly root: string;
	readonly upperRoot: string;
	readonly workRoot: string;
	readonly sharedDir: string;
	readonly driver: "thinkfs";
	readonly branchName: string;
	readonly branchId: string;
	readonly preservesLowerAtime: true;
	readonly preservesHardlinks: boolean;
	readonly adjustedPaths?: ReadonlySet<string>;
	readonly createDeltaTracker: () => ThinkfsDeltaTracker;
	readonly diffChanges: (baselineIndex?: ThinkfsJournalBaselineIndex) => Promise<readonly ThinkfsDiffChange[]>;
	readonly close: () => Promise<void>;
}

interface ThinkfsCacheEntry {
	readonly pending: Promise<ThinkfsCapability>;
	expiresAt?: number;
}

interface ThinkfsJsonOutcome<T = Record<string, unknown>> {
	readonly ok?: boolean;
	readonly error?: { readonly kind?: string; readonly message?: string } | null;
	readonly result?: T | null;
}

function thinkfsStoreArgs(store: Pick<ManagedThinkfsStore, "storeRoot" | "sourceRoot">, ...rest: readonly string[]): string[] {
	return ["--store", store.storeRoot, "-C", store.sourceRoot, "--runtime", "auto", "--json", ...rest];
}

function parseThinkfsJson<T = Record<string, unknown>>(raw: string, action: string): T {
	const trimmed = raw.trim();
	const parsed = JSON.parse(trimmed) as ThinkfsJsonOutcome<T>;
	if (!parsed || parsed.ok !== true || !parsed.result) {
		const msg = parsed?.error?.message || trimmed || "unknown ThinkFS error";
		throw new Error(`thinkfs ${action} failed: ${msg}`);
	}
	return parsed.result;
}

async function execThinkfsText(
	binary: string,
	args: readonly string[],
	cwd?: string,
	signal?: AbortSignal,
): Promise<string> {
	try {
		const { stdout } = await execHostFile(binary, args, {
			...(cwd ? { cwd } : {}),
			...(signal ? { signal } : {}),
			encoding: "utf8",
			maxBuffer: speculativeConfig().filesystem.utilityOutputBytes,
		});
		return stdout;
	} catch (error) {
		if (signal?.aborted) throw error;
		const execError = error as NodeJS.ErrnoException & { stderr?: string; stdout?: string };
		const detail = execError.stderr?.trim() || execError.stdout?.trim() || errorMessage(error);
		throw new Error(`${binary} failed: ${detail}`, { cause: error });
	}
}

async function execThinkfsJson<T = Record<string, unknown>>(
	binary: string,
	args: readonly string[],
	action: string,
	cwd?: string,
	signal?: AbortSignal,
): Promise<T> {
	const stdout = await execThinkfsText(binary, args, cwd, signal);
	return parseThinkfsJson<T>(stdout, action);
}

function decodeMountInfoPath(value: string): string {
	return value.replace(/\\([0-7]{3})/g, (_match, octal: string) =>
		String.fromCharCode(Number.parseInt(octal, 8)),
	);
}

async function mountedAsThinkfs(root: string): Promise<boolean> {
	const target = path.resolve(root);
	const mountInfo = await readFile("/proc/self/mountinfo", "utf8");
	for (const line of mountInfo.split("\n")) {
		const separator = line.indexOf(" - ");
		if (separator === -1) continue;
		const left = line.slice(0, separator).split(" ");
		const right = line.slice(separator + 3).split(" ");
		if (decodeMountInfoPath(left[4] ?? "") !== target) continue;
		return right[0] === "fuse.thinkfs";
	}
	return false;
}

async function waitForThinkfsMount(
	mountRoot: string,
	mounted: boolean,
	timeoutMs: number,
	signal?: AbortSignal,
): Promise<boolean> {
	const deadline = performance.now() + timeoutMs;
	for (;;) {
		signal?.throwIfAborted();
		if ((await mountedAsThinkfs(mountRoot)) === mounted) return true;
		if (performance.now() >= deadline) return false;
		await new Promise<void>((resolve) => setTimeout(resolve, speculativeConfig().filesystem.overlayPollMs));
	}
}

async function unmountThinkfsPath(mountRoot: string, fusermountBinary: string): Promise<void> {
	const deadline = performance.now() + speculativeConfig().filesystem.overlayExitMs;
	let delay = speculativeConfig().filesystem.overlayPollMs;
	for (;;) {
		if (!(await mountedAsThinkfs(mountRoot))) return;
		try {
			await execHostText(fusermountBinary, ["-u", mountRoot], {
				maxBuffer: speculativeConfig().filesystem.utilityOutputBytes,
			});
			return;
		} catch (error) {
			const busy = /device or resource busy|ebusy/i.test(errorMessage(error));
			if (busy && performance.now() < deadline) {
				const remaining = deadline - performance.now();
				await new Promise<void>((resolve) => setTimeout(resolve, Math.min(delay, remaining)));
				delay *= 2;
				continue;
			}
			if (busy) {
				try {
					await execHostText(fusermountBinary, ["-uz", mountRoot], {
						maxBuffer: speculativeConfig().filesystem.utilityOutputBytes,
					});
					return;
				} catch {
					/* Fall through to rethrow original error if lazy unmount fails too. */
				}
			}
			throw error;
		}
	}
}

async function resolveThinkfsStoreCandidates(explicitDir?: string): Promise<string[]> {
	const configured = explicitDir || speculativeConfig().filesystem.thinkfsStoreDir || process.env.PI_SPEC_THINKFS_STORE_DIR;
	const raw = [configured, speculativeTempDir(), THINKFS_DEFAULT_STORE_FALLBACK].filter(
		(candidate): candidate is string => Boolean(candidate && path.isAbsolute(candidate)),
	);
	const resolved: string[] = [];
	const seen = new Set<string>();
	for (const candidate of raw) {
		try {
			const canonical = await realpath(candidate);
			if (seen.has(canonical)) continue;
			await access(canonical, fsConstants.R_OK | fsConstants.W_OK | fsConstants.X_OK);
			const info = await lstat(canonical);
			if (!info.isDirectory()) continue;
			seen.add(canonical);
			resolved.push(canonical);
		} catch {
			/* Ignore unavailable candidate base directory. */
		}
	}
	return resolved;
}

async function probeThinkfsStoreRoot(binary: string, candidateBase: string): Promise<string | undefined> {
	const probeRoot = await mkdtemp(path.join(candidateBase, "pi-thinkfs-probe-"));
	const store = path.join(probeRoot, "store");
	try {
		const result = await execThinkfsJson<{
			readonly fuse?: { readonly Ok?: null; readonly Err?: string };
			readonly sandbox?: { readonly Ok?: null; readonly Err?: string };
		}>(
			binary,
			["--store", store, "--json", "setup", "--content", THINKFS_PROBE_CONTENT, "--durability", THINKFS_PROBE_DURABILITY],
			"setup",
		);
		if (result.fuse && "Ok" in result.fuse && result.sandbox && "Ok" in result.sandbox) {
			return candidateBase;
		}
		return undefined;
	} catch {
		return undefined;
	} finally {
		await rm(probeRoot, { recursive: true, force: true }).catch(() => undefined);
	}
}

const THINKFS_JOURNAL_HEADER = "thinkfs-shared-4";
const THINKFS_HOST_INODES_MAGIC = "THINKHI1";
const THINKFS_JOURNAL_CHECKSUM_BYTES = 32;

interface ThinkfsJournalEdit {
	readonly parent: number;
	readonly name: readonly number[];
	readonly before: number | null;
	readonly after: number | null;
}

interface ThinkfsJournalRecord {
	readonly materialized: number | null;
	readonly new_node: readonly [number, { readonly entry?: { readonly kind?: string } }] | null;
	readonly edits?: readonly ThinkfsJournalEdit[];
}

async function readThinkfsHostInodes(hostInodesPath: string): Promise<BigUint64Array | undefined> {
	try {
		const buf = await readFile(hostInodesPath);
		if (buf.length < 16 || buf.subarray(0, 8).toString("ascii") !== THINKFS_HOST_INODES_MAGIC) return undefined;
		const count = Number(buf.readBigUInt64LE(8));
		if (!Number.isSafeInteger(count) || count < 0 || buf.length !== 16 + count * 8) return undefined;
		const inodes = new BigUint64Array(count);
		for (let i = 0; i < count; i++) inodes[i] = buf.readBigUInt64LE(16 + i * 8);
		return inodes;
	} catch {
		return undefined;
	}
}

function thinkfsDataFileStamp(st: BigIntStats): string {
	return `${st.ino}:${st.size}:${st.mode}:${st.mtimeNs}:${st.ctimeNs}`;
}

interface TrackedDataInode {
	readonly path: string;
	readonly dev: bigint;
	readonly ino: bigint;
	stamp: string;
}

/**
 * Incrementally tracks ThinkFS branch mutations by tailing `shared/journal` from its last parsed
 * byte offset and checking already-materialized `shared/data/i-<ino>` backing files via kernel
 * eBPF VFS versions (when available) or targeted `lstat` fallback.
 */
function createThinkfsBranchDeltaTracker(input: {
	readonly treeRoot: string;
	readonly journalPath: string;
	readonly dataDir: string;
	readonly loadHostInodes: () => Promise<BigUint64Array | undefined>;
	readonly adjustedPaths?: ReadonlySet<string>;
	readonly cliDiff: () => Promise<readonly ThinkfsDiffChange[]>;
}): ThinkfsDeltaTracker {
	const { treeRoot, journalPath, dataDir, loadHostInodes, adjustedPaths, cliDiff } = input;
	let initialized = false;
	let journalIno: bigint | undefined;
	let journalOffset = 0;
	let dataDirObj: { readonly dev: bigint; readonly ino: bigint } | undefined;
	let lastVersion: bigint | undefined;
	let fallbackOnly = false;
	let lastFullStamp: string | undefined;
	const inoToPaths = new Map<number, Set<string>>();
	const knownDirs = new Set<number>();
	const materialized = new Map<number, TrackedDataInode>();

	const resetIncrementalState = () => {
		initialized = false;
		journalIno = undefined;
		journalOffset = 0;
		dataDirObj = undefined;
		lastVersion = undefined;
		inoToPaths.clear();
		knownDirs.clear();
		materialized.clear();
	};

	const readFullStamp = async (): Promise<string | undefined> => {
		try {
			const [jStat, dStat, names] = await Promise.all([
				lstat(journalPath, { bigint: true }),
				lstat(dataDir, { bigint: true }),
				readdir(dataDir),
			]);
			const base = `${jStat.ino}:${jStat.size}:${jStat.mtimeNs}:${jStat.ctimeNs}|${dStat.ino}:${dStat.mtimeNs}:${dStat.ctimeNs}`;
			if (names.length === 0) return base;
			names.sort();
			const entries = await Promise.all(
				names.map(async (name) => {
					const st = await lstat(path.join(dataDir, name), { bigint: true });
					return `${name}=${thinkfsDataFileStamp(st)}`;
				}),
			);
			return `${base}|${entries.join(",")}`;
		} catch {
			return undefined;
		}
	};

	const fallbackToCli = async (): Promise<ThinkfsBranchDelta> => {
		const stampBefore = await readFullStamp();
		if (stampBefore !== undefined && lastFullStamp !== undefined && lastFullStamp === stampBefore) {
			return { kind: "unchanged" };
		}
		const changes = await cliDiff();
		if (stampBefore !== undefined) {
			const stampAfter = await readFullStamp();
			if (stampAfter === stampBefore) lastFullStamp = stampAfter;
			else lastFullStamp = undefined;
		} else {
			lastFullStamp = undefined;
		}
		return { kind: "full", changes };
	};

	const readJournalSlice = async (fromOffset: number, size: number): Promise<Buffer | undefined> => {
		if (size <= fromOffset) return Buffer.alloc(0);
		if (fromOffset === 0) {
			return readFile(journalPath).catch(() => undefined);
		}
		let handle;
		try {
			handle = await open(journalPath, "r");
			const length = size - fromOffset;
			const buf = Buffer.allocUnsafe(length);
			let filled = 0;
			while (filled < length) {
				const { bytesRead } = await handle.read(buf, filled, length - filled, fromOffset + filled);
				if (bytesRead <= 0) break;
				filled += bytesRead;
			}
			return filled === length ? buf : buf.subarray(0, filled);
		} catch {
			return undefined;
		} finally {
			await handle?.close().catch(() => {});
		}
	};

	return {
		poll: async (baselineIndex, versions): Promise<ThinkfsBranchDelta> => {
			if (fallbackOnly || !baselineIndex) {
				return fallbackToCli();
			}
			const hostInodes = await loadHostInodes();
			if (!hostInodes) {
				fallbackOnly = true;
				return fallbackToCli();
			}

			// Snapshot kernel version BEFORE reading journal / statting newly materialized backing files
			// so any concurrent mutation after this point is guaranteed to surface on the next poll.
			let snapVersion: bigint | undefined;
			let kernelChangedObjects: ReadonlySet<string> | undefined;
			if (versions) {
				if (initialized && lastVersion !== undefined && dataDirObj) {
					const query: { readonly dev: bigint; readonly ino: bigint; readonly atime?: boolean }[] = [
						{ dev: dataDirObj.dev, ino: dataDirObj.ino },
					];
					for (const item of materialized.values()) {
						query.push({ dev: item.dev, ino: item.ino });
					}
					const res = versions.changes(lastVersion, query);
					if (res) {
						snapVersion = res.version;
						kernelChangedObjects = res.objects;
					} else {
						snapVersion = versions.version();
					}
				} else {
					snapVersion = versions.version();
				}
			}

			let jStat: BigIntStats;
			let dStat: BigIntStats;
			try {
				[jStat, dStat] = await Promise.all([
					lstat(journalPath, { bigint: true }),
					lstat(dataDir, { bigint: true }),
				]);
			} catch {
				return fallbackToCli();
			}
			const jSize = Number(jStat.size);
			if (!Number.isSafeInteger(jSize) || jSize < 0) {
				fallbackOnly = true;
				return fallbackToCli();
			}

			if (initialized && (jStat.ino !== journalIno || jSize < journalOffset)) {
				resetIncrementalState();
				fallbackOnly = true;
				return fallbackToCli();
			}

			// Fast O(1) path: kernel eBPF proves no tracked backing file or shared/data directory changed,
			// and shared/journal has not grown.
			if (
				initialized &&
				kernelChangedObjects &&
				kernelChangedObjects.size === 0 &&
				jSize === journalOffset
			) {
				lastVersion = snapVersion;
				return { kind: "unchanged" };
			}

			const deltaPaths = new Set<string>();
			const newlyTouchedInos = new Set<number>();
			let hasDeletions = false;
			const baseCount = hostInodes.length;

			const resolvePaths = (ino: number): Set<string> | undefined => {
				const cached = inoToPaths.get(ino);
				if (cached) return cached;
				if (ino < 1 || ino > baseCount) return undefined;
				const hostIno = hostInodes[ino - 1]!;
				if (hostIno === 0n) return undefined;
				const mapped = baselineIndex.byHostIno.get(hostIno);
				if (!mapped || mapped.paths.length === 0) return undefined;
				if (adjustedPaths?.size) {
					for (const rel of mapped.paths) {
						if (!adjustedPaths.has(rel)) continue;
						try {
							const st = lstatSync(rel ? path.join(treeRoot, rel) : treeRoot, { bigint: true });
							if (st.ino !== hostIno) return undefined;
						} catch {
							return undefined;
						}
					}
				}
				const set = new Set(mapped.paths);
				inoToPaths.set(ino, set);
				if (mapped.isDir) knownDirs.add(ino);
				return set;
			};

			// 1. Parse only newly appended bytes of shared/journal.
			const needJournalRead = !initialized || jSize > journalOffset;
			if (needJournalRead) {
				const slice = await readJournalSlice(journalOffset, jSize);
				if (!slice) return fallbackToCli();
				let pos = 0;
				let baseOffset = journalOffset;
				if (!initialized) {
					const nl1 = slice.indexOf(0x0a);
					if (nl1 < 0 || slice.subarray(0, nl1).toString("ascii") !== THINKFS_JOURNAL_HEADER) {
						fallbackOnly = true;
						return fallbackToCli();
					}
					const nl2 = slice.indexOf(0x0a, nl1 + 1);
					if (nl2 < 0) {
						fallbackOnly = true;
						return fallbackToCli();
					}
					const nl3 = slice.indexOf(0x0a, nl2 + 1);
					if (nl3 < 0) {
						fallbackOnly = true;
						return fallbackToCli();
					}
					pos = nl3 + 1;
					journalIno = jStat.ino;
					dataDirObj = { dev: dStat.dev, ino: dStat.ino };
					baseOffset = 0;
				}
				while (pos < slice.length) {
					if (pos + 4 > slice.length) {
						// Mid-write partial record: fall back for this poll without poisoning future polls.
						lastVersion = undefined;
						return fallbackToCli();
					}
					const len = slice.readUInt32LE(pos);
					const recordEnd = pos + 4 + len + THINKFS_JOURNAL_CHECKSUM_BYTES;
					if (recordEnd > slice.length) {
						lastVersion = undefined;
						return fallbackToCli();
					}
					let rec: ThinkfsJournalRecord;
					try {
						rec = JSON.parse(slice.subarray(pos + 4, pos + 4 + len).toString("utf8")) as ThinkfsJournalRecord;
					} catch {
						lastVersion = undefined;
						return fallbackToCli();
					}
					if (rec.new_node) {
						const [newIno, meta] = rec.new_node;
						if (typeof newIno !== "number") {
							fallbackOnly = true;
							return fallbackToCli();
						}
						inoToPaths.set(newIno, new Set());
						if (meta?.entry?.kind === "directory") knownDirs.add(newIno);
						newlyTouchedInos.add(newIno);
					}
					if (typeof rec.materialized === "number") {
						const paths = resolvePaths(rec.materialized);
						if (!paths) {
							fallbackOnly = true;
							return fallbackToCli();
						}
						newlyTouchedInos.add(rec.materialized);
						for (const p of paths) deltaPaths.add(p);
					}
					if (rec.edits?.length) {
						const removedDirPaths = new Map<number, string>();
						for (const edit of rec.edits) {
							const parentPaths = resolvePaths(edit.parent);
							if (!parentPaths || parentPaths.size === 0) {
								fallbackOnly = true;
								return fallbackToCli();
							}
							const name = Buffer.from(edit.name).toString("utf8");
							if (!name) {
								fallbackOnly = true;
								return fallbackToCli();
							}
							newlyTouchedInos.add(edit.parent);
							for (const pp of parentPaths) deltaPaths.add(pp);
							const childPaths = [...parentPaths].map((pp) => (pp ? `${pp}/${name}` : name));
							if (typeof edit.before === "number") {
								hasDeletions = true;
								const beforePaths = resolvePaths(edit.before);
								if (!beforePaths) {
									fallbackOnly = true;
									return fallbackToCli();
								}
								if (knownDirs.has(edit.before) && childPaths.length === 1) {
									removedDirPaths.set(edit.before, childPaths[0]!);
								}
								for (const cp of childPaths) beforePaths.delete(cp);
								if (beforePaths.size === 0) {
									materialized.delete(edit.before);
								} else if (!knownDirs.has(edit.before)) {
									// POSIX unlink() updates st_nlink/st_ctime on all remaining hardlink siblings.
									for (const sibling of beforePaths) deltaPaths.add(sibling);
								}
							}
							if (typeof edit.after === "number") {
								const afterPaths = resolvePaths(edit.after);
								if (!afterPaths) {
									fallbackOnly = true;
									return fallbackToCli();
								}
								if (knownDirs.has(edit.after)) {
									const movedFrom = removedDirPaths.get(edit.after);
									// Moving a baseline or multi-path directory requires CLI diff to enumerate descendants.
									if (edit.after <= baseCount || afterPaths.size > 0 || (movedFrom !== undefined && childPaths.length !== 1)) {
										fallbackOnly = true;
										return fallbackToCli();
									}
									if (movedFrom !== undefined) {
										const movedTo = childPaths[0]!;
										const oldPrefix = `${movedFrom}/`;
										const newPrefix = `${movedTo}/`;
										for (const trackedPaths of inoToPaths.values()) {
											const remapped: string[] = [];
											for (const tracked of trackedPaths) {
												if (!tracked.startsWith(oldPrefix)) continue;
												remapped.push(tracked);
											}
											for (const oldPath of remapped) {
												const newPath = `${newPrefix}${oldPath.slice(oldPrefix.length)}`;
												trackedPaths.delete(oldPath);
												trackedPaths.add(newPath);
												deltaPaths.add(oldPath);
												deltaPaths.add(newPath);
											}
										}
									}
								}
								for (const cp of childPaths) afterPaths.add(cp);
								if (!knownDirs.has(edit.after) && afterPaths.size > 1) {
									// POSIX link() updates st_nlink/st_ctime on all hardlink siblings sharing the inode.
									for (const sibling of afterPaths) deltaPaths.add(sibling);
								}
								newlyTouchedInos.add(edit.after);
							}
							for (const cp of childPaths) deltaPaths.add(cp);
						}
					}
					pos = recordEnd;
				}
				journalOffset = baseOffset + pos;
			}

			// 2. Detect in-place writes / truncates / chmod / utimes on already-materialized backing files.
			const checkBackingInos: number[] = [];
			if (kernelChangedObjects) {
				for (const [tfsIno, item] of materialized) {
					if (kernelChangedObjects.has(`${item.dev}:${item.ino}`)) {
						checkBackingInos.push(tfsIno);
					}
				}
			} else if (initialized) {
				for (const tfsIno of materialized.keys()) {
					checkBackingInos.push(tfsIno);
				}
			}
			if (checkBackingInos.length > 0) {
				await Promise.all(
					checkBackingInos.map(async (tfsIno) => {
						const item = materialized.get(tfsIno);
						if (!item) return;
						const paths = inoToPaths.get(tfsIno);
						if (!paths || paths.size === 0) {
							materialized.delete(tfsIno);
							return;
						}
						try {
							const st = await lstat(item.path, { bigint: true });
							const nextStamp = thinkfsDataFileStamp(st);
							if (nextStamp !== item.stamp) {
								item.stamp = nextStamp;
								for (const p of paths) deltaPaths.add(p);
							}
						} catch {
							materialized.delete(tfsIno);
							for (const p of paths) deltaPaths.add(p);
						}
					}),
				);
			}

			// 3. Register newly materialized shared/data/i-<ino> backing files so future in-place writes are tracked.
			if (newlyTouchedInos.size > 0) {
				await Promise.all(
					[...newlyTouchedInos].map(async (tfsIno) => {
						if (materialized.has(tfsIno)) return;
						const paths = inoToPaths.get(tfsIno);
						if (!paths || paths.size === 0) return;
						const backingPath = path.join(dataDir, `i-${tfsIno}`);
						try {
							const st = await lstat(backingPath, { bigint: true });
							materialized.set(tfsIno, {
								path: backingPath,
								dev: st.dev,
								ino: st.ino,
								stamp: thinkfsDataFileStamp(st),
							});
						} catch {
							/* Symlinks or not-yet-materialized nodes have no backing file in shared/data. */
						}
					}),
				);
			}

			const wasInitialized = initialized;
			initialized = true;
			dataDirObj = { dev: dStat.dev, ino: dStat.ino };
			lastVersion = snapVersion;

			if (deltaPaths.size === 0 && !hasDeletions) {
				return { kind: "unchanged" };
			}
			// On the very first poll against a non-empty journal (e.g. a fresh tracker created mid-branch),
			// all paths recorded since branch creation are returned as delta against the branch baseline.
			void wasInitialized;
			return { kind: "delta", paths: [...deltaPaths], hasDeletions };
		},
	};
}

/** Bounded ThinkFS FUSE + fs-verity capability registry with automatic quarantine on failure. */
export class ThinkfsCapabilityRegistry {
	private readonly cache = new BoundedRecencyMap<string, ThinkfsCacheEntry>(speculativeConfig().filesystem.overlayRequests);
	private readonly degraded = new Map<string, string>();
	private disabled?: string | Error;

	private get disabledDetail(): string | undefined {
		if (this.disabled instanceof Error) throw this.disabled;
		return this.disabled;
	}

	async capability(options: ThinkfsCapabilityOptions = {}): Promise<ThinkfsCapability> {
		const configuredBinary = options.thinkfsBinary || speculativeConfig().filesystem.thinkfsBinary || process.env.PI_SPEC_THINKFS;
		const configuredStore = options.thinkfsStoreDir || speculativeConfig().filesystem.thinkfsStoreDir || process.env.PI_SPEC_THINKFS_STORE_DIR;
		const key = `${configuredBinary ?? "auto"}\0${configuredStore ?? "auto"}\0${options.fusermountBinary ?? "auto"}`;
		const disabled = this.disabledDetail;
		if (disabled) return { available: false, detail: disabled };

		const now = Date.now();
		const existing = this.cache.get(key);
		let pending: Promise<ThinkfsCapability>;
		if (existing && (existing.expiresAt === undefined || existing.expiresAt > now)) {
			pending = existing.pending;
		} else {
			if (existing) this.cache.delete(key);
			const entry: ThinkfsCacheEntry = {
				pending: Promise.resolve().then(() => this.probe(options, configuredBinary, configuredStore)),
			};
			this.cache.set(key, entry);
			void entry.pending.then(
				(cap) => {
					if (!cap.available) entry.expiresAt = Date.now() + speculativeConfig().filesystem.overlayNegativeMs;
				},
				() => {
					entry.expiresAt = Date.now() + speculativeConfig().filesystem.overlayNegativeMs;
				},
			);
			pending = entry.pending;
		}

		const cap = await pending;
		const quarantined = cap.available ? this.degraded.get(cap.fingerprint) : undefined;
		return quarantined ? { available: false, detail: quarantined } : cap;
	}

	markDegraded(fingerprint: string, detail: string): void {
		if (this.disabled) return;
		const limit = speculativeConfig().filesystem.overlayRequests;
		if (!this.degraded.has(fingerprint) && this.degraded.size >= limit) {
			this.disabled = `thinkfs driver disabled after ${limit + 1} degradations`;
			return;
		}
		this.degraded.set(fingerprint, `thinkfs driver disabled: ${detail}`);
	}

	dispose(): void {
		if (!(this.disabled instanceof Error)) {
			this.disabled = new Error("ThinkFS capability registry is disposed");
		}
		this.cache.clear();
		this.degraded.clear();
	}

	private async probe(
		options: ThinkfsCapabilityOptions,
		configuredBinary?: string,
		configuredStore?: string,
	): Promise<ThinkfsCapability> {
		if (process.platform !== "linux") {
			return { available: false, detail: "Linux host required for ThinkFS FUSE" };
		}
		try {
			let binary: string;
			if (configuredBinary) {
				await access(configuredBinary, fsConstants.X_OK);
				binary = configuredBinary;
			} else {
				binary = await resolveHostExecutable(undefined, "thinkfs", [
					path.join(os.homedir(), ".local", "bin", "thinkfs"),
				]);
			}
			const fusermountBinary = await resolveHostExecutable(options.fusermountBinary, "fusermount3", [], ["fusermount"]);
			const [version, kernel, binaryDigest, candidates] = await Promise.all([
				execThinkfsText(binary, ["--version"]),
				readFile("/proc/sys/kernel/osrelease", "utf8"),
				hashExecutableFile(binary),
				resolveThinkfsStoreCandidates(configuredStore),
			]);
			let storeBaseDir: string | undefined;
			for (const candidate of candidates) {
				storeBaseDir = await probeThinkfsStoreRoot(binary, candidate);
				if (storeBaseDir) break;
			}
			if (!storeBaseDir) {
				return {
					available: false,
					detail: "ThinkFS FUSE + fs-verity capability unavailable on candidate store filesystems",
				};
			}
			const fingerprint = [
				THINKFS_EPOCH,
				process.arch,
				kernel.trim(),
				version.trim().replaceAll(/\s+/g, " "),
				binaryDigest,
			].join(":");
			return {
				available: true,
				binary,
				fusermountBinary,
				storeBaseDir,
				fingerprint,
				detail: `ready (${version.trim()} on ${storeBaseDir})`,
			};
		} catch (error) {
			return { available: false, detail: errorMessage(error) };
		}
	}
}

interface ManagedThinkfsStore {
	readonly sourceRoot: string;
	readonly storeRoot: string;
	readonly parentTempRoot: string;
	readonly binary: string;
	readonly fusermountBinary: string;
	readonly fingerprint: string;
	branchSequence: number;
	initialized: boolean;
	initPromise?: Promise<void>;
	baselineBranch?: string;
	baselineBranchId?: string;
	baselineTreeRoot?: string;
	baselineMounted: boolean;
	baselineCheckpoint: number;
	baselineAdjustedPaths: Set<string>;
	baselineToken?: object;
	chain: Promise<void>;
	readonly backgroundTasks: Set<Promise<unknown>>;
	readonly activeMounts: Set<{ readonly branchName: string; readonly mountRoot: string; readonly close: () => Promise<void> }>;
}

/** Owns per-workspace ThinkFS FUSE stores, persistent runtimes, and branch mount lifecycles. */
export class ThinkfsStoreManager {
	private readonly stores = new Map<string, Promise<ManagedThinkfsStore>>();
	private readonly capabilities: ThinkfsCapabilityRegistry;
	private disposed = false;

	constructor(capabilities: ThinkfsCapabilityRegistry) {
		this.capabilities = capabilities;
	}

	private serialize<T>(store: ManagedThinkfsStore, op: () => Promise<T>): Promise<T> {
		const next = store.chain.then(op, op);
		store.chain = next.then(() => undefined, () => undefined);
		return next;
	}

	private async openStore(sourceRoot: string, options: ThinkfsCapabilityOptions): Promise<ManagedThinkfsStore> {
		const cap = await this.capabilities.capability(options);
		if (!cap.available) throw new Error(cap.detail);
		const sourceKey = createHash("sha256").update(sourceRoot).digest("hex").slice(0, THINKFS_SHORT_HASH_CHARS);
		const parentTempRoot = await mkdtemp(path.join(cap.storeBaseDir, `pi-thinkfs-${sourceKey}-`));
		const storeRoot = path.join(parentTempRoot, "store");
		const runtimeCfg = speculativeConfig().filesystem;
		try {
			await execThinkfsJson(
				cap.binary,
				["--store", storeRoot, "--json", "setup", "--content", THINKFS_PROBE_CONTENT, "--durability", THINKFS_PROBE_DURABILITY],
				"setup",
			);
			await execThinkfsJson(
				cap.binary,
				[
					"--store",
					storeRoot,
					"-C",
					sourceRoot,
					"--json",
					"runtime",
					"start",
					"--idle-ttl-ms",
					String(runtimeCfg.thinkfsIdleTtlMs),
					"--max-hot-branches",
					String(runtimeCfg.thinkfsMaxHotBranches),
					"--max-fuse-mounts",
					String(runtimeCfg.thinkfsMaxFuseMounts),
				],
				"runtime start",
			);
			return {
				sourceRoot,
				storeRoot,
				parentTempRoot,
				binary: cap.binary,
				fusermountBinary: cap.fusermountBinary,
				fingerprint: cap.fingerprint,
				branchSequence: 0,
				initialized: false,
				baselineMounted: false,
				baselineCheckpoint: 0,
				baselineAdjustedPaths: new Set(),
				chain: Promise.resolve(),
				backgroundTasks: new Set(),
				activeMounts: new Set(),
			};
		} catch (error) {
			await execThinkfsText(cap.binary, ["--store", storeRoot, "-C", sourceRoot, "--json", "runtime", "stop"]).catch(() => {});
			await rm(parentTempRoot, { recursive: true, force: true }).catch(() => {});
			throw error;
		}
	}

	private getStore(sourceRoot: string, options: ThinkfsCapabilityOptions): Promise<ManagedThinkfsStore> {
		if (this.disposed) return Promise.reject(new Error("ThinkFS store manager is disposed"));
		const key = path.resolve(sourceRoot);
		let pending = this.stores.get(key);
		if (!pending) {
			pending = this.openStore(key, options).catch((error) => {
				if (this.stores.get(key) === pending) this.stores.delete(key);
				throw error;
			});
			this.stores.set(key, pending);
		}
		return pending;
	}

	private trackStoreBackground(store: ManagedThinkfsStore, task: Promise<unknown>): void {
		const tracked = task.then(() => undefined, () => undefined);
		store.backgroundTasks.add(tracked);
		void tracked.finally(() => {
			store.backgroundTasks.delete(tracked);
		});
	}

	private removeBranch(store: ManagedThinkfsStore, branchName: string): Promise<string> {
		return execThinkfsText(store.binary, thinkfsStoreArgs(store, "branch", "rm", branchName));
	}

	private async createFuseBranchLocked(
		store: ManagedThinkfsStore,
		branchName: string,
		fromSnapshot?: string,
		signal?: AbortSignal,
	): Promise<void> {
		const args = thinkfsStoreArgs(
			store,
			"branch",
			"create",
			branchName,
			...(fromSnapshot ? ["--from", fromSnapshot] : []),
			"--worktree",
			"fuse",
		);
		let created: {
			readonly worktrees?: ReadonlyArray<{ readonly name: string; readonly worktree: string; readonly worktree_fallback?: string | null }>;
		};
		try {
			created = await execThinkfsJson(store.binary, args, "branch create", undefined, signal);
		} catch (error) {
			if (signal?.aborted) this.trackStoreBackground(store, this.removeBranch(store, branchName));
			throw error;
		}
		const info = created.worktrees?.[0];
		if (!info || info.worktree !== "fuse") {
			await this.removeBranch(store, branchName).catch(() => {});
			const reason = info?.worktree_fallback ?? "ThinkFS FUSE worktree fell back to native";
			this.capabilities.markDegraded(store.fingerprint, reason);
			throw new Error(reason);
		}
	}

	private lookupBranchId(storeRoot: string, branchName: string): string {
		const db = new DatabaseSync(path.join(storeRoot, "catalog.db"), { readOnly: true });
		try {
			const row = db.prepare("SELECT id FROM branches WHERE name = ?").get(branchName) as
				| { readonly id?: string }
				| undefined;
			if (!row?.id) throw new Error(`Unable to determine ThinkFS branch id for ${branchName}`);
			return row.id;
		} finally {
			db.close();
		}
	}

	private async removeBranchAndUnmount(store: ManagedThinkfsStore, branchName: string, treeRoot?: string): Promise<void> {
		await this.removeBranch(store, branchName).catch(() => {});
		if (treeRoot) await unmountThinkfsPath(treeRoot, store.fusermountBinary).catch(() => {});
	}

	private async ensureBaselineLocked(
		store: ManagedThinkfsStore,
		baselineToken?: object,
		force = false,
		signal?: AbortSignal,
	): Promise<{ readonly branch: string | undefined; readonly checkpoint: number; readonly adjustedPaths: ReadonlySet<string>; readonly created: boolean }> {
		let created = false;
		if (!store.initialized) {
			await execThinkfsJson(store.binary, thinkfsStoreArgs(store, "init"), "init", undefined, signal);
			store.initialized = true;
			created = true;
		}
		if (!force) {
			if (baselineToken && store.baselineBranch && store.baselineToken === baselineToken) {
				return {
					branch: store.baselineBranch,
					checkpoint: store.baselineCheckpoint,
					adjustedPaths: new Set(store.baselineAdjustedPaths),
					created,
				};
			}
			if (!baselineToken && store.baselineBranch && store.baselineToken === undefined) {
				return {
					branch: store.baselineBranch,
					checkpoint: store.baselineCheckpoint,
					adjustedPaths: new Set(store.baselineAdjustedPaths),
					created,
				};
			}
		}
		const previous = store.baselineBranch;
		const previousTree = store.baselineTreeRoot;
		const baseName = `base-${++store.branchSequence}-${randomUUID().slice(0, 8)}`;
		await this.createFuseBranchLocked(store, baseName, undefined, signal);
		const branchId = this.lookupBranchId(store.storeRoot, baseName);
		store.baselineBranch = baseName;
		store.baselineBranchId = branchId;
		store.baselineTreeRoot = path.join(store.storeRoot, "branches", branchId, "tree");
		store.baselineMounted = false;
		store.baselineCheckpoint = 0;
		store.baselineAdjustedPaths = new Set();
		store.baselineToken = baselineToken;
		if (previous) this.trackStoreBackground(store, this.removeBranchAndUnmount(store, previous, previousTree));
		return { branch: baseName, checkpoint: 0, adjustedPaths: new Set(), created: true };
	}

	private async ensureBaselineMountedLocked(store: ManagedThinkfsStore, signal?: AbortSignal): Promise<string> {
		if (!store.baselineBranch || !store.baselineTreeRoot) {
			throw new Error("ThinkFS baseline branch is unavailable");
		}
		if (store.baselineMounted && (await mountedAsThinkfs(store.baselineTreeRoot))) {
			return store.baselineTreeRoot;
		}
		await execThinkfsJson(
			store.binary,
			thinkfsStoreArgs(store, "exec", store.baselineBranch, "--", "/bin/true"),
			"exec mount baseline",
			undefined,
			signal,
		);
		const mounted = await waitForThinkfsMount(
			store.baselineTreeRoot,
			true,
			speculativeConfig().filesystem.overlayReadyMs,
			signal,
		);
		if (!mounted) throw new Error(`ThinkFS baseline mount did not appear at ${store.baselineTreeRoot}`);
		store.baselineMounted = true;
		invalidateSharedFilesystemReadView();
		return store.baselineTreeRoot;
	}

	async syncBaselineIncremental(
		sourceRoot: string,
		options: ThinkfsCapabilityOptions = {},
		delta: {
			readonly changed: ReadonlySet<string>;
			readonly removed: ReadonlySet<string>;
			readonly baselineEntryCount?: number;
		},
		baselineToken?: object,
		signal?: AbortSignal,
	): Promise<boolean> {
		if (
			delta.baselineEntryCount !== undefined &&
			delta.changed.size + delta.removed.size >= delta.baselineEntryCount
		) {
			return false;
		}
		const store = await this.getStore(sourceRoot, options);
		return this.serialize(store, async () => {
			signal?.throwIfAborted();
			if (!store.initialized || !store.baselineBranch || !store.baselineTreeRoot) return false;
			try {
				const baseTree = await this.ensureBaselineMountedLocked(store, signal);
				const removedList = [...delta.removed].filter((rel) => Boolean(rel));
				const changedList = [...delta.changed].filter((rel) => Boolean(rel));
				const touchedParents = new Set<string>();
				const recordParents = (rel: string) => {
					for (let cur = path.posix.dirname(rel); cur && cur !== "."; cur = path.posix.dirname(cur)) {
						touchedParents.add(cur);
					}
				};
				const statResults = await mapFilesystem(
					changedList,
					async (rel) => {
						const srcPath = path.join(sourceRoot, rel);
						try {
							const srcStat = await lstat(srcPath, { bigint: true });
							return { rel, srcPath, srcStat, missing: false as const };
						} catch (error) {
							if ((error as NodeJS.ErrnoException)?.code === "ENOENT") {
								return { rel, srcPath, srcStat: undefined, missing: true as const };
							}
							throw error;
						}
					},
					signal,
				);
				for (const entry of statResults) {
					if (entry.missing) continue;
					const { srcStat } = entry;
					if (
						(srcStat.isFile() && srcStat.nlink > 1n) ||
						(!srcStat.isFile() && !srcStat.isDirectory() && !srcStat.isSymbolicLink())
					) {
						return false;
					}
				}
				let dirty = false;
				const dropDirtyBaseline = () => {
					const previous = store.baselineBranch;
					const previousTree = store.baselineTreeRoot;
					store.baselineBranch = undefined;
					store.baselineBranchId = undefined;
					store.baselineTreeRoot = undefined;
					store.baselineMounted = false;
					store.baselineCheckpoint = 0;
					store.baselineAdjustedPaths = new Set();
					store.baselineToken = undefined;
					if (previous) this.trackStoreBackground(store, this.removeBranchAndUnmount(store, previous, previousTree));
				};
				const runByDepth = async <T>(
					items: readonly T[],
					relOf: (item: T) => string,
					descending: boolean,
					fn: (item: T) => Promise<void>,
				) => {
					const byDepth = new Map<number, T[]>();
					for (const item of items) {
						const depth = relOf(item).split("/").length;
						let bucket = byDepth.get(depth);
						if (!bucket) byDepth.set(depth, (bucket = []));
						bucket.push(item);
					}
					for (const [, bucket] of [...byDepth.entries()].sort((a, b) => (descending ? b[0] - a[0] : a[0] - b[0]))) {
						await mapFilesystem(bucket, fn, signal);
					}
				};
				try {
					const allRemoved = [...removedList, ...statResults.filter((entry) => entry.missing).map((entry) => entry.rel)];
					await runByDepth(allRemoved, (rel) => rel, true, async (rel) => {
						dirty = true;
						await rm(path.join(baseTree, rel), { recursive: true, force: true });
						store.baselineAdjustedPaths.delete(rel);
						recordParents(rel);
					});
					const dirEntries = statResults.filter((entry) => !entry.missing && entry.srcStat.isDirectory());
					await runByDepth(dirEntries, (entry) => entry.rel, false, async (entry) => {
						const dstPath = path.join(baseTree, entry.rel);
						dirty = true;
						const dstStat = await lstat(dstPath, { bigint: true }).catch(() => undefined);
						if (dstStat && !dstStat.isDirectory()) await rm(dstPath, { recursive: true, force: true });
						await mkdir(dstPath, { recursive: true });
						await chmod(dstPath, Number(entry.srcStat!.mode & 0o7777n));
						store.baselineAdjustedPaths.add(entry.rel);
						recordParents(entry.rel);
					});
					const leafEntries = statResults.filter((entry) => !entry.missing && !entry.srcStat.isDirectory());
					const leafParents = [...new Set(leafEntries.map((entry) => path.posix.dirname(entry.rel)).filter((p) => p && p !== "."))];
					await runByDepth(leafParents, (rel) => rel, false, async (rel) => {
						dirty = true;
						await mkdir(path.join(baseTree, rel), { recursive: true });
					});
					await mapFilesystem(
						leafEntries,
						async (entry) => {
							const dstPath = path.join(baseTree, entry.rel);
							const srcStat = entry.srcStat!;
							dirty = true;
							if (srcStat.isFile()) {
								const dstStat = await lstat(dstPath, { bigint: true }).catch(() => undefined);
								if (dstStat && !dstStat.isFile()) await rm(dstPath, { recursive: true, force: true });
								await copyFile(entry.srcPath, dstPath);
								await chmod(dstPath, Number(srcStat.mode & 0o7777n));
								await utimes(dstPath, Number(srcStat.atimeNs) / 1e9, Number(srcStat.mtimeNs) / 1e9);
							} else {
								await rm(dstPath, { recursive: true, force: true });
								await symlink(await readlink(entry.srcPath), dstPath);
							}
							store.baselineAdjustedPaths.add(entry.rel);
							recordParents(entry.rel);
						},
						signal,
					);
					await mapFilesystem(
						[...touchedParents],
						async (parent) => {
							const dstStat = await lstat(path.join(baseTree, parent), { bigint: true }).catch(() => undefined);
							if (dstStat) store.baselineAdjustedPaths.add(parent);
						},
						signal,
					);
					const ckpt = await execThinkfsJson<{ readonly checkpoint?: { readonly number?: number } }>(
						store.binary,
						thinkfsStoreArgs(store, "checkpoint", store.baselineBranch, "-m", "delta"),
						"checkpoint",
						undefined,
						signal,
					);
					const nextNumber = ckpt.checkpoint?.number;
					if (typeof nextNumber !== "number" || !Number.isInteger(nextNumber) || nextNumber <= store.baselineCheckpoint) {
						if (dirty) dropDirtyBaseline();
						return false;
					}
					store.baselineCheckpoint = nextNumber;
					store.baselineToken = baselineToken;
					return true;
				} catch (error) {
					if (dirty) dropDirtyBaseline();
					if (signal?.aborted) throw error;
					return false;
				}
			} catch (error) {
				if (signal?.aborted) throw error;
				return false;
			}
		});
	}

	async bindBaselineToken(sourceRoot: string, baselineToken?: object): Promise<void> {
		const pending = this.stores.get(path.resolve(sourceRoot));
		if (!pending) return;
		const store = await pending.catch(() => undefined);
		if (store && store.baselineBranch) store.baselineToken = baselineToken;
	}

	async syncBaseline(
		sourceRoot: string,
		options: ThinkfsCapabilityOptions = {},
		baselineToken?: object,
		force = false,
		signal?: AbortSignal,
	): Promise<boolean> {
		const store = await this.getStore(sourceRoot, options);
		return this.serialize(store, async () => {
			const { created } = await this.ensureBaselineLocked(store, baselineToken, force, signal);
			return created;
		});
	}

	async mountBranch(input: {
		readonly sourceRoot: string;
		readonly privateRoot: string;
		readonly needsInit: boolean;
		readonly baselineToken?: object;
		readonly options?: ThinkfsCapabilityOptions;
		readonly signal?: AbortSignal;
	}): Promise<ThinkfsMount> {
		input.signal?.throwIfAborted();
		const store = await this.getStore(input.sourceRoot, input.options ?? {});
		const upperRoot = path.join(input.privateRoot, "upper");
		const workRoot = path.join(input.privateRoot, "work");
		await Promise.all([
			mkdir(upperRoot, { recursive: true }),
			mkdir(workRoot, { recursive: true }),
		]);

		const { branchName, branchId, treeRoot, adjustedPaths } = await this.serialize(store, async () => {
			input.signal?.throwIfAborted();
			const {
				branch: baselineBranch,
				checkpoint: baselineCheckpoint,
				adjustedPaths: baseAdjusted,
			} = await this.ensureBaselineLocked(store, input.baselineToken, false, input.signal);
			input.signal?.throwIfAborted();
			const branchName = `b-${++store.branchSequence}-${randomUUID().slice(0, 8)}`;
			try {
				await this.createFuseBranchLocked(
					store,
					branchName,
					baselineBranch ? `${baselineBranch}@${baselineCheckpoint}` : undefined,
					input.signal,
				);
			} catch (error) {
				if (!input.signal?.aborted && baselineBranch && store.baselineBranch === baselineBranch) {
					store.baselineBranch = undefined;
					store.baselineBranchId = undefined;
					store.baselineTreeRoot = undefined;
					store.baselineMounted = false;
					store.baselineCheckpoint = 0;
					store.baselineAdjustedPaths = new Set();
					store.baselineToken = undefined;
				}
				throw error;
			}
			const branchId = this.lookupBranchId(store.storeRoot, branchName);
			const treeRoot = path.join(store.storeRoot, "branches", branchId, "tree");
			return { branchName, branchId, treeRoot, adjustedPaths: baseAdjusted };
		});

		input.signal?.throwIfAborted();
		// Materialize the FUSE worktree mount in the store's persistent runtime pool outside the branch-create lock.
		try {
			await execThinkfsJson(
				store.binary,
				thinkfsStoreArgs(store, "exec", branchName, "--", "/bin/true"),
				"exec mount",
				undefined,
				input.signal,
			);
			const mounted = await waitForThinkfsMount(treeRoot, true, speculativeConfig().filesystem.overlayReadyMs, input.signal);
			if (!mounted) throw new Error(`ThinkFS FUSE mount did not appear at ${treeRoot}`);
			invalidateSharedFilesystemReadView();
		} catch (error) {
			this.trackStoreBackground(store, this.removeBranch(store, branchName));
			throw error;
		}
		await readdir(treeRoot);
		const sharedDir = path.join(store.storeRoot, "branches", branchId, "shared");
		const journalPath = path.join(sharedDir, "journal");
		const hostInodesPath = path.join(sharedDir, "host-inodes");
		const dataDir = path.join(sharedDir, "data");
		let hostInodesCache: Promise<BigUint64Array | undefined> | undefined;
		const loadHostInodes = () => (hostInodesCache ??= readThinkfsHostInodes(hostInodesPath));

		const cliDiff = async (): Promise<readonly ThinkfsDiffChange[]> => {
			const res = await execThinkfsJson<{
				readonly comparisons?: ReadonlyArray<{
					readonly changes?: ReadonlyArray<{ readonly kind: string; readonly path?: { readonly utf8?: string } }>;
				}>;
			}>(
				store.binary,
				[
					"--store",
					store.storeRoot,
					"-C",
					store.sourceRoot,
					"--runtime",
					"auto",
					"--json",
					"diff",
					"--stat",
					`${branchName}@0`,
					branchName,
				],
				"diff",
			);
			return (res.comparisons?.[0]?.changes ?? [])
				.map((entry) => ({
					kind: entry.kind,
					path: entry.path?.utf8 ?? "",
				}))
				.filter((entry) => Boolean(entry.path));
		};

		const createDeltaTracker = (): ThinkfsDeltaTracker =>
			createThinkfsBranchDeltaTracker({
				treeRoot,
				journalPath,
				dataDir,
				loadHostInodes,
				adjustedPaths: adjustedPaths.size ? adjustedPaths : undefined,
				cliDiff,
			});

		let closing: Promise<void> | undefined;
		const close = (): Promise<void> =>
			(closing ??= (async () => {
				try {
					// Ephemeral sandbox branches are removed directly without `branch deactivate`:
					// saving a dirty FUSE head into ThinkFS's persistent runtime causes synthetic
					// branch inodes and stale ctimes to leak into future baseline branches.
					await execThinkfsText(store.binary, [
						"--store",
						store.storeRoot,
						"-C",
						store.sourceRoot,
						"--runtime",
						"auto",
						"--json",
						"branch",
						"rm",
						branchName,
					]).catch(() => {});
					await unmountThinkfsPath(treeRoot, store.fusermountBinary).catch(() => {});
					if (!(await waitForThinkfsMount(treeRoot, false, speculativeConfig().filesystem.overlayReadyMs))) {
						throw new Error(`ThinkFS mount remained active at ${treeRoot}`);
					}
					invalidateSharedFilesystemReadView();
				} finally {
					store.activeMounts.delete(record);
				}
			})());

		const record = { branchName, mountRoot: treeRoot, close };
		store.activeMounts.add(record);

		const cumulativeTracker = createDeltaTracker();
		const cumulativePaths = new Set<string>();
		let cumulativeFull: readonly ThinkfsDiffChange[] | undefined;

		const diffChanges = async (baselineIndex?: ThinkfsJournalBaselineIndex): Promise<readonly ThinkfsDiffChange[]> => {
			const delta = await cumulativeTracker.poll(baselineIndex);
			if (delta.kind === "unchanged") {
				return cumulativeFull ?? [...cumulativePaths].map((p) => ({ kind: "modified", path: p }));
			}
			if (delta.kind === "full") {
				cumulativeFull = delta.changes;
				cumulativePaths.clear();
				for (const item of delta.changes) cumulativePaths.add(item.path);
				return delta.changes;
			}
			cumulativeFull = undefined;
			for (const p of delta.paths) {
				if (p) cumulativePaths.add(p);
			}
			return [...cumulativePaths].map((p) => ({ kind: "modified", path: p }));
		};

		return {
			root: treeRoot,
			upperRoot,
			workRoot,
			sharedDir,
			driver: "thinkfs",
			branchName,
			branchId,
			preservesLowerAtime: true,
			preservesHardlinks: false,
			...(adjustedPaths.size ? { adjustedPaths } : {}),
			createDeltaTracker,
			diffChanges,
			close,
		};
	}

	async dispose(): Promise<void> {
		this.disposed = true;
		const pending = [...this.stores.values()];
		this.stores.clear();
		await Promise.allSettled(
			pending.map(async (storePromise) => {
				const store = await storePromise.catch(() => undefined);
				if (!store) return;
				await Promise.allSettled([...store.activeMounts].map((entry) => entry.close()));
				await Promise.allSettled([...store.backgroundTasks]);
				await execThinkfsText(store.binary, [
					"--store",
					store.storeRoot,
					"-C",
					store.sourceRoot,
					"--json",
					"runtime",
					"stop",
				]).catch(() => {});
				const branchesDir = path.join(store.storeRoot, "branches");
				for (const id of await readdir(branchesDir).catch(() => [] as string[])) {
					await unmountThinkfsPath(path.join(branchesDir, id, "tree"), store.fusermountBinary).catch(() => {});
				}
				await rm(store.parentTempRoot, { recursive: true, force: true }).catch(() => {});
			}),
		);
	}
}

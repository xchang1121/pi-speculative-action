import { createHash, randomUUID } from "node:crypto";
import { closeSync, constants as fsConstants, fstatSync, lstatSync, openSync, type BigIntStats } from "node:fs";
import { access, lstat, mkdir, mkdtemp, open, readdir, readFile, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { speculativeConfig } from "./config-schema.ts";
import { FilesystemReadView, hashExecutableFile, invalidateSharedFilesystemReadView } from "./filesystem-evidence.ts";
import { BoundedRecencyMap, errorMessage, execHostFile, execHostText, resolveHostExecutable, speculativeTempDir } from "./primitives.ts";

const THINKFS_EPOCH = "thinkfs-fuse-identity-blocks-v1";
const THINKFS_PROBE_CONTENT = "packed-zstd";
const THINKFS_PROBE_DURABILITY = "disposable";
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
	readonly getHostIno: (hostIno: bigint) => { readonly paths: readonly string[]; readonly isDir: boolean } | undefined;
	readonly prepareHostInos?: (hostInos: ReadonlySet<bigint>) => Promise<void>;
}

export interface ThinkfsObjectVersions {
	version(): bigint | undefined;
	changes(
		since: bigint,
		objects: readonly { readonly dev: bigint; readonly ino: bigint; readonly atime?: boolean }[],
	): { readonly version: bigint; readonly objects: ReadonlySet<string>; readonly unstable: ReadonlySet<string> } | undefined;
	dirChanges?(
		since: bigint,
		dir: { readonly dev: bigint; readonly ino: bigint },
	): { readonly version: bigint; readonly objects: ReadonlySet<string> } | undefined;
}

export type ThinkfsBranchDelta =
	| { readonly kind: "unchanged" }
	| { readonly kind: "delta"; readonly paths: readonly string[]; readonly hasDeletions: boolean }
	| { readonly kind: "full"; readonly changes: readonly ThinkfsDiffChange[] };

export interface ThinkfsDeltaBatch {
	readonly delta: ThinkfsBranchDelta;
	readonly commit: () => void;
}

export interface ThinkfsDeltaTracker {
	poll(baselineIndex?: ThinkfsJournalBaselineIndex, versions?: ThinkfsObjectVersions): Promise<ThinkfsDeltaBatch>;
	reset(): void;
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
	readonly createDeltaTracker: () => ThinkfsDeltaTracker;
	readonly diffChanges: () => Promise<readonly ThinkfsDiffChange[]>;
	readonly close: () => Promise<void>;
}

export interface ThinkfsFrozenRoot {
	readonly root: string;
	readonly dev: bigint;
	readonly fd: number;
	readonly view: FilesystemReadView;
}

export interface ThinkfsBaselineGeneration {
	readonly storeRoot: string;
	readonly sourceRoot: string;
	readonly branchName: string;
	readonly branchId: string;
	/** Borrow a pinned, verified FUSE mount handle for `branchName@0` across the duration of `op`. */
	readonly withFrozenRoot: <T>(op: (frozen: ThinkfsFrozenRoot) => Promise<T>, signal?: AbortSignal) => Promise<T>;
	/** Acquire an independent refcount lease keeping `branchName` alive until released. */
	readonly retain: () => ThinkfsBaselineGeneration;
	/** Release one lease (idempotent). Once unreferenced, `branchName` is unmounted and removed. */
	readonly release: () => void;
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
	const raw = [configured, speculativeTempDir()].filter(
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

interface TrackedDataInode {
	readonly path: string;
	readonly dev: bigint;
	readonly ino: bigint;
	stamp: string;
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

/**
 * Incrementally tracks ThinkFS branch mutations by tailing `shared/journal` from its last parsed
 * byte offset and checking materialized `shared/data/i-<ino>` backing files via kernel eBPF VFS
 * versions (covering both changed and unstable objects) or targeted `lstat` fallback.
 */
function createThinkfsBranchDeltaTracker(input: {
	readonly journalPath: string;
	readonly dataDir: string;
	readonly loadHostInodes: () => Promise<BigUint64Array | undefined>;
	readonly cliDiff: () => Promise<readonly ThinkfsDiffChange[]>;
}): ThinkfsDeltaTracker {
	const { journalPath, dataDir, loadHostInodes, cliDiff } = input;
	let hasCommitted = false;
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
	const backingKeyToIno = new Map<string, number>();
	const pendingUnstable = new Set<number>();

	const clearIncremental = () => {
		initialized = false;
		journalIno = undefined;
		journalOffset = 0;
		dataDirObj = undefined;
		lastVersion = undefined;
		inoToPaths.clear();
		knownDirs.clear();
		materialized.clear();
		backingKeyToIno.clear();
		pendingUnstable.clear();
	};

	const reset = () => {
		clearIncremental();
		hasCommitted = false;
		fallbackOnly = false;
		lastFullStamp = undefined;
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

	const fallbackToCli = async (mode: "keep" | "reset" | "permanent" = "keep"): Promise<ThinkfsDeltaBatch> => {
		const stampBefore = await readFullStamp();
		if (hasCommitted && stampBefore !== undefined && lastFullStamp !== undefined && lastFullStamp === stampBefore) {
			return { delta: { kind: "unchanged" }, commit: () => {} };
		}
		const changes = await cliDiff();
		const stampAfter = stampBefore !== undefined ? await readFullStamp() : undefined;
		const nextStamp = stampBefore !== undefined && stampAfter === stampBefore ? stampAfter : undefined;
		return {
			delta: { kind: "full", changes },
			commit: () => {
				if (mode === "permanent") {
					clearIncremental();
					fallbackOnly = true;
				} else if (mode === "reset") {
					clearIncremental();
				}
				hasCommitted = true;
				lastFullStamp = nextStamp;
			},
		};
	};

	const readJournalSlice = async (fromOffset: number, size: number): Promise<Buffer | undefined> => {
		if (size <= fromOffset) return Buffer.alloc(0);
		if (fromOffset === 0) return readFile(journalPath).catch(() => undefined);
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
		reset,
		poll: async (baselineIndex, versions): Promise<ThinkfsDeltaBatch> => {
			if (fallbackOnly || !baselineIndex) return fallbackToCli();
			const hostInodes = await loadHostInodes();
			if (!hostInodes) return fallbackToCli("permanent");

			let snapVersion: bigint | undefined;
			let dirChangedObjects: ReadonlySet<string> | undefined;
			let kernelChangedObjects: ReadonlySet<string> | undefined;
			let kernelUnstableObjects: ReadonlySet<string> | undefined;
			if (versions) {
				if (initialized && lastVersion !== undefined && dataDirObj) {
					const dirRes = versions.dirChanges?.(lastVersion, dataDirObj);
					if (dirRes) {
						snapVersion = dirRes.version;
						dirChangedObjects = dirRes.objects;
					} else {
						const query: { readonly dev: bigint; readonly ino: bigint; readonly atime: boolean }[] = [
							{ dev: dataDirObj.dev, ino: dataDirObj.ino, atime: false },
						];
						for (const item of materialized.values()) query.push({ dev: item.dev, ino: item.ino, atime: false });
						const res = versions.changes(lastVersion, query);
						if (res && res.unstable !== undefined) {
							snapVersion = res.version;
							kernelChangedObjects = res.objects;
							kernelUnstableObjects = res.unstable;
						} else {
							snapVersion = versions.version();
						}
					}
				} else {
					snapVersion = versions.version();
				}
			}

			let jStat: BigIntStats;
			let dStat: BigIntStats;
			try {
				[jStat, dStat] = await Promise.all([lstat(journalPath, { bigint: true }), lstat(dataDir, { bigint: true })]);
			} catch {
				return fallbackToCli();
			}
			const jSize = Number(jStat.size);
			if (!Number.isSafeInteger(jSize) || jSize < 0) return fallbackToCli("permanent");
			if (initialized && (jStat.ino !== journalIno || jSize < journalOffset)) return fallbackToCli("permanent");

			// True O(1) unchanged path: kernel dir-change log (or verified non-atime object query) proves
			// zero mutations in shared/data, no previously unstable objects remain, and shared/journal has not grown.
			if (
				hasCommitted &&
				initialized &&
				pendingUnstable.size === 0 &&
				jSize === journalOffset &&
				((dirChangedObjects && dirChangedObjects.size === 0) ||
					(kernelChangedObjects && kernelChangedObjects.size === 0 && kernelUnstableObjects!.size === 0))
			) {
				const nextVersion = snapVersion;
				return {
					delta: { kind: "unchanged" },
					commit: () => {
						lastVersion = nextVersion;
					},
				};
			}

			const stagedPaths = new Map<number, Set<string>>();
			const stagedDirs = new Set<number>();
			const stagedMat = new Map<number, TrackedDataInode | null>();
			let nextJournalIno = journalIno;
			let nextJournalOffset = journalOffset;
			const nextDataDirObj = { dev: dStat.dev, ino: dStat.ino };
			const deltaPaths = new Set<string>();
			const newlyTouchedInos = new Set<number>();
			let hasDeletions = false;
			const baseCount = hostInodes.length;

			const isDir = (ino: number) => stagedDirs.has(ino) || knownDirs.has(ino);
			const getMat = (ino: number) => (stagedMat.has(ino) ? (stagedMat.get(ino) ?? undefined) : materialized.get(ino));
			const readPaths = (ino: number) => stagedPaths.get(ino) ?? inoToPaths.get(ino);
			const resolvePaths = (ino: number): Set<string> | undefined => {
				const staged = stagedPaths.get(ino);
				if (staged) return staged;
				const committed = inoToPaths.get(ino);
				if (committed) {
					const copy = new Set(committed);
					stagedPaths.set(ino, copy);
					return copy;
				}
				if (ino < 1 || ino > baseCount) return undefined;
				const hostIno = hostInodes[ino - 1]!;
				if (hostIno === 0n) return undefined;
				const mapped = baselineIndex.getHostIno(hostIno);
				if (!mapped || mapped.paths.length === 0) return undefined;
				const set = new Set(mapped.paths);
				stagedPaths.set(ino, set);
				if (mapped.isDir) stagedDirs.add(ino);
				return set;
			};

			if (!initialized || jSize > journalOffset) {
				const slice = await readJournalSlice(journalOffset, jSize);
				if (!slice) return fallbackToCli();
				let pos = 0;
				let baseOffset = journalOffset;
				if (!initialized) {
					const nl1 = slice.indexOf(0x0a);
					if (nl1 < 0 || slice.subarray(0, nl1).toString("ascii") !== THINKFS_JOURNAL_HEADER) return fallbackToCli("permanent");
					const nl2 = slice.indexOf(0x0a, nl1 + 1);
					const nl3 = nl2 >= 0 ? slice.indexOf(0x0a, nl2 + 1) : -1;
					if (nl3 < 0) return fallbackToCli("permanent");
					pos = nl3 + 1;
					nextJournalIno = jStat.ino;
					baseOffset = 0;
				}
				const records: ThinkfsJournalRecord[] = [];
				while (pos < slice.length) {
					if (pos + 4 > slice.length) return fallbackToCli();
					const len = slice.readUInt32LE(pos);
					const recordEnd = pos + 4 + len + THINKFS_JOURNAL_CHECKSUM_BYTES;
					if (recordEnd > slice.length) return fallbackToCli();
					let rec: ThinkfsJournalRecord;
					try {
						rec = JSON.parse(slice.subarray(pos + 4, pos + 4 + len).toString("utf8")) as ThinkfsJournalRecord;
					} catch {
						return fallbackToCli();
					}
					records.push(rec);
					pos = recordEnd;
				}
				if (baselineIndex.prepareHostInos && records.length > 0) {
					const missingHostInos = new Set<bigint>();
					const collectMissing = (ino: number | null | undefined) => {
						if (typeof ino !== "number" || ino < 1 || ino > baseCount || inoToPaths.has(ino)) return;
						const hostIno = hostInodes[ino - 1]!;
						if (hostIno !== 0n && baselineIndex.getHostIno(hostIno) === undefined) missingHostInos.add(hostIno);
					};
					for (const rec of records) {
						collectMissing(rec.materialized);
						if (rec.edits) {
							for (const edit of rec.edits) {
								collectMissing(edit.parent);
								collectMissing(edit.before);
								collectMissing(edit.after);
							}
						}
					}
					if (missingHostInos.size > 0) await baselineIndex.prepareHostInos(missingHostInos);
				}
				for (const rec of records) {
					if (rec.new_node) {
						const [newIno, meta] = rec.new_node;
						if (typeof newIno !== "number") return fallbackToCli("permanent");
						stagedPaths.set(newIno, new Set());
						if (meta?.entry?.kind === "directory") stagedDirs.add(newIno);
						newlyTouchedInos.add(newIno);
					}
					if (typeof rec.materialized === "number") {
						const paths = resolvePaths(rec.materialized);
						if (!paths) return fallbackToCli("permanent");
						newlyTouchedInos.add(rec.materialized);
						for (const p of paths) deltaPaths.add(p);
					}
					if (rec.edits?.length) {
						const removedDirPaths = new Map<number, string>();
						for (const edit of rec.edits) {
							const parentPaths = resolvePaths(edit.parent);
							if (!parentPaths || parentPaths.size === 0) return fallbackToCli("permanent");
							const rawName = Buffer.from(edit.name);
							const name = rawName.toString("utf8");
							if (
								!name ||
								name === "." ||
								name === ".." ||
								name.includes("/") ||
								name.includes("\0") ||
								!Buffer.from(name).equals(rawName)
							) {
								return fallbackToCli("permanent");
							}
							newlyTouchedInos.add(edit.parent);
							for (const pp of parentPaths) deltaPaths.add(pp);
							const childPaths = [...parentPaths].map((pp) => (pp ? `${pp}/${name}` : name));
							if (typeof edit.before === "number") {
								hasDeletions = true;
								const beforePaths = resolvePaths(edit.before);
								if (!beforePaths) return fallbackToCli("permanent");
								if (isDir(edit.before) && childPaths.length === 1) removedDirPaths.set(edit.before, childPaths[0]!);
								for (const cp of childPaths) beforePaths.delete(cp);
								if (beforePaths.size === 0) stagedMat.set(edit.before, null);
								else if (!isDir(edit.before)) {
									for (const sibling of beforePaths) deltaPaths.add(sibling);
								}
							}
							if (typeof edit.after === "number") {
								const afterPaths = resolvePaths(edit.after);
								if (!afterPaths) return fallbackToCli("permanent");
								if (isDir(edit.after)) {
									const movedFrom = removedDirPaths.get(edit.after);
									if (
										edit.after <= baseCount ||
										afterPaths.size > 0 ||
										(movedFrom !== undefined && childPaths.length !== 1)
									) {
										return fallbackToCli("permanent");
									}
									if (movedFrom !== undefined) {
										const movedTo = childPaths[0]!;
										const oldPrefix = `${movedFrom}/`;
										const newPrefix = `${movedTo}/`;
										const allInos = new Set<number>([...inoToPaths.keys(), ...stagedPaths.keys()]);
										for (const candidateIno of allInos) {
											const cur = readPaths(candidateIno);
											if (!cur) continue;
											const remapped = [...cur].filter((t) => t.startsWith(oldPrefix));
											if (!remapped.length) continue;
											const mutable = resolvePaths(candidateIno)!;
											for (const oldPath of remapped) {
												const newPath = `${newPrefix}${oldPath.slice(oldPrefix.length)}`;
												mutable.delete(oldPath);
												mutable.add(newPath);
												deltaPaths.add(oldPath);
												deltaPaths.add(newPath);
											}
										}
									}
								}
								for (const cp of childPaths) afterPaths.add(cp);
								if (!isDir(edit.after) && afterPaths.size > 1) {
									for (const sibling of afterPaths) deltaPaths.add(sibling);
								}
								newlyTouchedInos.add(edit.after);
							}
							for (const cp of childPaths) deltaPaths.add(cp);
						}
					}
				}
				nextJournalOffset = baseOffset + pos;
			}

			// Independent proof that a fresh untouched branch truly has no backing files in shared/data.
			if (!initialized && deltaPaths.size === 0 && newlyTouchedInos.size === 0) {
				try {
					if ((await readdir(dataDir)).length > 0) return fallbackToCli("permanent");
				} catch {
					return fallbackToCli();
				}
			}

			let backingError = false;
			const stagedKeyToIno = new Map<string, number>();
			if (newlyTouchedInos.size > 0) {
				await Promise.all(
					[...newlyTouchedInos].map(async (tfsIno) => {
						if (getMat(tfsIno)) return;
						const paths = readPaths(tfsIno);
						if (!paths || paths.size === 0) return;
						const backingPath = path.join(dataDir, `i-${tfsIno}`);
						try {
							const st = await lstat(backingPath, { bigint: true });
							const tracked: TrackedDataInode = {
								path: backingPath,
								dev: st.dev,
								ino: st.ino,
								stamp: thinkfsDataFileStamp(st),
							};
							stagedMat.set(tfsIno, tracked);
							stagedKeyToIno.set(`${st.dev}:${st.ino}`, tfsIno);
						} catch (error) {
							if ((error as NodeJS.ErrnoException)?.code !== "ENOENT") backingError = true;
						}
					}),
				);
			}
			if (backingError) return fallbackToCli();

			const checkBackingSet = new Set<number>(pendingUnstable);
			const nextPendingUnstable = new Set<number>();
			let didFullBackingScan = false;
			if (dirChangedObjects) {
				const dataDirKey = `${dStat.dev}:${dStat.ino}`;
				for (const key of dirChangedObjects) {
					if (key === dataDirKey || stagedKeyToIno.has(key)) continue;
					const tfsIno = backingKeyToIno.get(key);
					if (tfsIno === undefined) return fallbackToCli("reset");
					checkBackingSet.add(tfsIno);
				}
			} else if (kernelChangedObjects) {
				for (const [tfsIno, item] of materialized) {
					const key = `${item.dev}:${item.ino}`;
					const unstable = kernelUnstableObjects!.has(key);
					if (unstable) nextPendingUnstable.add(tfsIno);
					if (unstable || kernelChangedObjects.has(key)) checkBackingSet.add(tfsIno);
				}
			} else if (initialized) {
				didFullBackingScan = true;
				for (const tfsIno of materialized.keys()) checkBackingSet.add(tfsIno);
			}
			const checkBackingInos = [...checkBackingSet];
			if (checkBackingInos.length > 0) {
				await Promise.all(
					checkBackingInos.map(async (tfsIno) => {
						const item = getMat(tfsIno);
						if (!item) return;
						const paths = readPaths(tfsIno);
						if (!paths || paths.size === 0) {
							stagedMat.set(tfsIno, null);
							return;
						}
						try {
							const st = await lstat(item.path, { bigint: true });
							const nextStamp = thinkfsDataFileStamp(st);
							if (st.dev !== item.dev || st.ino !== item.ino || nextStamp !== item.stamp) {
								stagedMat.set(tfsIno, { path: item.path, dev: st.dev, ino: st.ino, stamp: nextStamp });
								for (const p of paths) deltaPaths.add(p);
							}
						} catch (error) {
							if ((error as NodeJS.ErrnoException)?.code === "ENOENT") {
								stagedMat.set(tfsIno, null);
								for (const p of paths) deltaPaths.add(p);
							} else {
								backingError = true;
							}
						}
					}),
				);
			}
			if (backingError) return fallbackToCli();

			// Recoverable cursor policy:
			// 1. Clean dirChanges or zero-unstable changes -> advance cursor to snapVersion & clear pendingUnstable.
			// 2. Transient unstable objects -> retain last proven cursor & track pendingUnstable so next quiet poll recovers O(1).
			// 3. Full backing scan or initial build -> verify zero writes across the scan via dirChanges(snapVersion) before advancing.
			let nextLastVersion: bigint | undefined;
			if (dirChangedObjects !== undefined || (kernelChangedObjects !== undefined && kernelUnstableObjects!.size === 0)) {
				nextLastVersion = snapVersion;
			} else if (kernelChangedObjects !== undefined && kernelUnstableObjects!.size > 0) {
				// Distinguish history-gap unstable objects (e.g. binding > old cursor after ring overflow) from active in-flight writes:
				// if a fresh [snapVersion, now] check proves both dataDir and the staged unstable backing objects are quiescent, advance.
				let recovered: bigint | undefined;
				if (versions && snapVersion !== undefined) {
					const verifiedDir = versions.dirChanges?.(snapVersion, nextDataDirObj);
					if (verifiedDir && verifiedDir.objects.size === 0) {
						const unstableQuery: { readonly dev: bigint; readonly ino: bigint; readonly atime: boolean }[] = [
							{ dev: nextDataDirObj.dev, ino: nextDataDirObj.ino, atime: false },
						];
						for (const tfsIno of nextPendingUnstable) {
							const item = getMat(tfsIno);
							if (item) unstableQuery.push({ dev: item.dev, ino: item.ino, atime: false });
						}
						const verifiedObjs = versions.changes(snapVersion, unstableQuery);
						if (verifiedObjs && verifiedObjs.objects.size === 0 && verifiedObjs.unstable.size === 0) {
							recovered = verifiedDir.version < verifiedObjs.version ? verifiedDir.version : verifiedObjs.version;
						}
					}
				}
				if (recovered !== undefined) {
					nextLastVersion = recovered;
					nextPendingUnstable.clear();
				} else {
					nextLastVersion = lastVersion;
				}
			} else if (versions && snapVersion !== undefined && (!initialized || didFullBackingScan)) {
				const verified = versions.dirChanges?.(snapVersion, nextDataDirObj);
				if (verified && verified.objects.size === 0) {
					nextLastVersion = verified.version;
					nextPendingUnstable.clear();
				} else if (!initialized) {
					nextLastVersion = snapVersion;
				}
			}
			const commit = () => {
				for (const [ino, paths] of stagedPaths) inoToPaths.set(ino, paths);
				for (const ino of stagedDirs) knownDirs.add(ino);
				for (const [ino, item] of stagedMat) {
					const prev = materialized.get(ino);
					if (prev) backingKeyToIno.delete(`${prev.dev}:${prev.ino}`);
					if (item) {
						materialized.set(ino, item);
						backingKeyToIno.set(`${item.dev}:${item.ino}`, ino);
					} else {
						materialized.delete(ino);
					}
				}
				pendingUnstable.clear();
				for (const ino of nextPendingUnstable) {
					if (materialized.has(ino)) pendingUnstable.add(ino);
				}
				initialized = true;
				hasCommitted = true;
				journalIno = nextJournalIno;
				journalOffset = nextJournalOffset;
				dataDirObj = nextDataDirObj;
				lastVersion = nextLastVersion;
				lastFullStamp = undefined;
			};

			if (deltaPaths.size === 0 && !hasDeletions) {
				return {
					delta: hasCommitted ? { kind: "unchanged" } : { kind: "full", changes: [] },
					commit,
				};
			}
			return { delta: { kind: "delta", paths: [...deltaPaths], hasDeletions }, commit };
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

interface ManagedThinkfsGeneration {
	readonly branchName: string;
	readonly branchId: string;
	readonly treeRoot: string;
	refs: number;
	activeReaders: number;
	destroying: boolean;
	frozenDev?: bigint;
	pinnedRootFd?: number;
	mounting?: Promise<void>;
	readonly readerDrainWaiters: (() => void)[];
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
	readonly generations: Set<ManagedThinkfsGeneration>;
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
				generations: new Set(),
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

	private maybeDestroyGeneration(store: ManagedThinkfsStore, gen: ManagedThinkfsGeneration): void {
		if (gen.refs > 0 || gen.activeReaders > 0 || gen.destroying) return;
		gen.destroying = true;
		gen.frozenDev = undefined;
		if (gen.pinnedRootFd !== undefined) {
			try {
				closeSync(gen.pinnedRootFd);
			} catch {}
			gen.pinnedRootFd = undefined;
		}
		store.generations.delete(gen);
		this.trackStoreBackground(
			store,
			(async () => {
				await gen.mounting?.catch(() => undefined);
				await this.removeBranch(store, gen.branchName).catch(() => {});
				await unmountThinkfsPath(gen.treeRoot, store.fusermountBinary).catch(() => {});
				await waitForThinkfsMount(gen.treeRoot, false, speculativeConfig().filesystem.overlayReadyMs).catch(() => {});
				invalidateSharedFilesystemReadView();
			})(),
		);
	}

	private async pinGenerationFrozenRoot(store: ManagedThinkfsStore, gen: ManagedThinkfsGeneration): Promise<void> {
		if (gen.pinnedRootFd !== undefined && gen.frozenDev !== undefined) return;
		if (gen.mounting) {
			await gen.mounting;
			if (gen.pinnedRootFd !== undefined && gen.frozenDev !== undefined) return;
		}
		const pending = (async () => {
			if (gen.pinnedRootFd !== undefined && gen.frozenDev !== undefined) return;
			const openDirFlags = fsConstants.O_RDONLY | fsConstants.O_DIRECTORY | fsConstants.O_NOFOLLOW;
			if (gen.frozenDev !== undefined) {
				let fd = -1;
				try {
					fd = openSync(gen.treeRoot, openDirFlags);
					const st = fstatSync(fd, { bigint: true });
					if (st.isDirectory() && st.dev === gen.frozenDev) {
						gen.pinnedRootFd = fd;
						fd = -1;
						return;
					}
				} catch {
					/* Fall through to remount if runtime evicted the idle FUSE mount. */
				} finally {
					if (fd >= 0) {
						try {
							closeSync(fd);
						} catch {}
					}
				}
				gen.frozenDev = undefined;
			}
			let backingDev: bigint | undefined;
			try {
				backingDev = lstatSync(gen.treeRoot, { bigint: true }).dev;
			} catch {
				backingDev = undefined;
			}
			const trueBin = await resolveHostExecutable(undefined, "true", ["/bin/true", "/usr/bin/true"]).catch(
				() => "/bin/true",
			);
			await execThinkfsJson(
				store.binary,
				thinkfsStoreArgs(store, "exec", gen.branchName, "--", trueBin),
				"exec baseline mount",
			);
			const mounted = await waitForThinkfsMount(
				gen.treeRoot,
				true,
				speculativeConfig().filesystem.overlayReadyMs,
			);
			if (!mounted) throw new Error(`ThinkFS baseline FUSE mount did not appear at ${gen.treeRoot}`);
			let fd = openSync(gen.treeRoot, openDirFlags);
			try {
				const st = fstatSync(fd, { bigint: true });
				if (
					!st.isDirectory() ||
					(backingDev !== undefined && st.dev === backingDev) ||
					!(await mountedAsThinkfs(gen.treeRoot))
				) {
					throw new Error(`ThinkFS baseline FUSE root could not be confirmed at ${gen.treeRoot}`);
				}
				await readdir(gen.treeRoot);
				gen.frozenDev = st.dev;
				gen.pinnedRootFd = fd;
				fd = -1;
				invalidateSharedFilesystemReadView();
			} finally {
				if (fd >= 0) {
					try {
						closeSync(fd);
					} catch {}
				}
			}
		})().finally(() => {
			if (gen.mounting === pending) gen.mounting = undefined;
		});
		gen.mounting = pending;
		await pending;
	}

	private async withGenerationFrozenRoot<T>(
		store: ManagedThinkfsStore,
		gen: ManagedThinkfsGeneration,
		op: (frozen: ThinkfsFrozenRoot) => Promise<T>,
		signal?: AbortSignal,
	): Promise<T> {
		signal?.throwIfAborted();
		if (gen.destroying) throw new Error(`ThinkFS baseline generation is disposed: ${gen.branchName}`);
		gen.refs++;
		gen.activeReaders++;
		let borrowedView: FilesystemReadView | undefined;
		try {
			await this.pinGenerationFrozenRoot(store, gen);
			signal?.throwIfAborted();
			if (gen.destroying || gen.pinnedRootFd === undefined || gen.frozenDev === undefined) {
				throw new Error(`ThinkFS baseline frozen root unavailable: ${gen.branchName}`);
			}
			borrowedView = await FilesystemReadView.anchored(gen.pinnedRootFd, gen.treeRoot);
			signal?.throwIfAborted();
			if (gen.destroying || gen.pinnedRootFd === undefined || gen.frozenDev === undefined) {
				throw new Error(`ThinkFS baseline frozen root unavailable: ${gen.branchName}`);
			}
			return await op({ root: gen.treeRoot, dev: gen.frozenDev, fd: gen.pinnedRootFd, view: borrowedView });
		} finally {
			if (borrowedView) void borrowedView.close();
			gen.activeReaders = Math.max(0, gen.activeReaders - 1);
			if (gen.activeReaders === 0) {
				if (gen.pinnedRootFd !== undefined) {
					try {
						closeSync(gen.pinnedRootFd);
					} catch {}
					gen.pinnedRootFd = undefined;
				}
				if (gen.readerDrainWaiters.length > 0) {
					for (const resolve of gen.readerDrainWaiters.splice(0)) resolve();
				}
			}
			gen.refs = Math.max(0, gen.refs - 1);
			this.maybeDestroyGeneration(store, gen);
		}
	}

	private createGenerationHandle(store: ManagedThinkfsStore, gen: ManagedThinkfsGeneration): ThinkfsBaselineGeneration {
		let released = false;
		return {
			storeRoot: store.storeRoot,
			sourceRoot: store.sourceRoot,
			branchName: gen.branchName,
			branchId: gen.branchId,
			withFrozenRoot: <T>(op: (frozen: ThinkfsFrozenRoot) => Promise<T>, signal?: AbortSignal) => {
				if (released || gen.destroying)
					return Promise.reject(new Error(`ThinkFS baseline generation is released: ${gen.branchName}`));
				return this.withGenerationFrozenRoot(store, gen, op, signal);
			},
			retain: () => {
				if (released || gen.destroying)
					throw new Error(`ThinkFS baseline generation is released: ${gen.branchName}`);
				gen.refs++;
				return this.createGenerationHandle(store, gen);
			},
			release: () => {
				if (released) return;
				released = true;
				gen.refs = Math.max(0, gen.refs - 1);
				this.maybeDestroyGeneration(store, gen);
			},
		};
	}

	private async ensureInitializedLocked(store: ManagedThinkfsStore, signal?: AbortSignal): Promise<void> {
		if (store.initialized) return;
		await execThinkfsJson(store.binary, thinkfsStoreArgs(store, "init"), "init", undefined, signal);
		store.initialized = true;
	}

	async syncBaseline(
		sourceRoot: string,
		options: ThinkfsCapabilityOptions = {},
		signal?: AbortSignal,
	): Promise<ThinkfsBaselineGeneration> {
		const store = await this.getStore(sourceRoot, options);
		return this.serialize(store, async () => {
			await this.ensureInitializedLocked(store, signal);
			const baseName = `base-${++store.branchSequence}-${randomUUID().slice(0, 8)}`;
			await this.createFuseBranchLocked(store, baseName, undefined, signal);
			let branchId: string;
			try {
				branchId = this.lookupBranchId(store.storeRoot, baseName);
			} catch (error) {
				this.trackStoreBackground(store, this.removeBranch(store, baseName));
				throw error;
			}
			const gen: ManagedThinkfsGeneration = {
				branchName: baseName,
				branchId,
				treeRoot: path.join(store.storeRoot, "branches", branchId, "tree"),
				refs: 1,
				activeReaders: 0,
				destroying: false,
				readerDrainWaiters: [],
			};
			store.generations.add(gen);
			return this.createGenerationHandle(store, gen);
		});
	}

	async mountBranch(input: {
		readonly sourceRoot: string;
		readonly privateRoot: string;
		readonly needsInit: boolean;
		readonly baselineGeneration?: ThinkfsBaselineGeneration;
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

		const { branchName, branchId, treeRoot } = await this.serialize(store, async () => {
			input.signal?.throwIfAborted();
			await this.ensureInitializedLocked(store, input.signal);
			const branchName = `b-${++store.branchSequence}-${randomUUID().slice(0, 8)}`;
			if (input.baselineGeneration) {
				if (input.baselineGeneration.storeRoot !== store.storeRoot) {
					throw new Error(`ThinkFS baseline generation belongs to a different store: ${input.baselineGeneration.branchName}`);
				}
				const found = [...store.generations].find(
					(item) =>
						item.branchName === input.baselineGeneration!.branchName &&
						item.branchId === input.baselineGeneration!.branchId,
				);
				if (!found || found.destroying) {
					throw new Error(`ThinkFS baseline generation is unavailable: ${input.baselineGeneration.branchName}`);
				}
				const leasedHandle = input.baselineGeneration.retain();
				try {
					input.signal?.throwIfAborted();
					await this.createFuseBranchLocked(store, branchName, `${found.branchName}@0`, input.signal);
				} finally {
					leasedHandle.release();
				}
			} else {
				input.signal?.throwIfAborted();
				await this.createFuseBranchLocked(store, branchName, undefined, input.signal);
			}
			const branchId = this.lookupBranchId(store.storeRoot, branchName);
			const treeRoot = path.join(store.storeRoot, "branches", branchId, "tree");
			return { branchName, branchId, treeRoot };
		});

		input.signal?.throwIfAborted();
		// Materialize the FUSE worktree mount in the store's persistent runtime pool outside the branch-create lock.
		const trueBin = await resolveHostExecutable(undefined, "true", ["/bin/true", "/usr/bin/true"]).catch(() => "/bin/true");
		try {
			await execThinkfsJson(
				store.binary,
				thinkfsStoreArgs(store, "exec", branchName, "--", trueBin),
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
					readonly base?: string;
					readonly head?: string;
					readonly changes?: ReadonlyArray<{
						readonly kind?: string;
						readonly path?: { readonly utf8?: string; readonly base64?: string };
					}>;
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
			if (!Array.isArray(res.comparisons) || res.comparisons.length !== 1) {
				throw new Error(`thinkfs diff returned incomplete comparison for ${branchName}`);
			}
			const comparison = res.comparisons[0]!;
			if (
				comparison.base !== `${branchName}@0` ||
				comparison.head !== branchName ||
				!Array.isArray(comparison.changes)
			) {
				throw new Error(`thinkfs diff returned invalid comparison for ${branchName}`);
			}
			const changes: ReadonlyArray<{
				readonly kind?: string;
				readonly path?: { readonly utf8?: string; readonly base64?: string };
			}> = comparison.changes;
			return changes.map((entry) => {
				if (typeof entry.kind !== "string" || !entry.kind) {
					throw new Error(`thinkfs diff returned entry without kind for ${branchName}`);
				}
				if (typeof entry.path?.utf8 !== "string" || entry.path.utf8.includes("\0")) {
					throw new Error(`thinkfs diff contains unrepresentable path for ${branchName}`);
				}
				return { kind: entry.kind, path: entry.path.utf8 };
			});
		};
		const createDeltaTracker = (): ThinkfsDeltaTracker =>
			createThinkfsBranchDeltaTracker({ journalPath, dataDir, loadHostInodes, cliDiff });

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
			createDeltaTracker,
			diffChanges: cliDiff,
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
				for (const gen of store.generations) {
					gen.destroying = true;
				}
				await Promise.allSettled([...store.generations].map((gen) => gen.mounting));
				await Promise.allSettled(
					[...store.generations].map((gen) =>
						gen.activeReaders === 0
							? Promise.resolve()
							: new Promise<void>((resolve) => gen.readerDrainWaiters.push(resolve)),
					),
				);
				for (const gen of store.generations) {
					gen.frozenDev = undefined;
					if (gen.pinnedRootFd !== undefined) {
						try {
							closeSync(gen.pinnedRootFd);
						} catch {}
						gen.pinnedRootFd = undefined;
					}
				}
				store.generations.clear();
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

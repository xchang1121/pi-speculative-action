import { createHash, randomUUID } from "node:crypto";
import { constants as fsConstants, lstatSync, type BigIntStats } from "node:fs";
import { access, chmod, copyFile, lstat, mkdir, mkdtemp, readdir, readFile, readlink, realpath, rm, symlink, utimes } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { speculativeConfig } from "./config-schema.ts";
import { hashExecutableFile, invalidateSharedFilesystemReadView } from "./filesystem-evidence.ts";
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

export interface ThinkfsMount {
	readonly root: string;
	readonly upperRoot: string;
	readonly workRoot: string;
	readonly driver: "thinkfs";
	readonly branchName: string;
	readonly branchId: string;
	readonly preservesLowerAtime: true;
	readonly preservesHardlinks: boolean;
	readonly adjustedPaths?: ReadonlySet<string>;
	readonly mutationStamp: () => Promise<string | undefined>;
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

async function readThinkfsJournalDiff(
	journalPath: string,
	treeRoot: string,
	hostInodes: BigUint64Array,
	baselineIndex: ThinkfsJournalBaselineIndex,
	adjustedPaths?: ReadonlySet<string>,
): Promise<readonly ThinkfsDiffChange[] | undefined> {
	let buf: Buffer;
	try {
		buf = await readFile(journalPath);
	} catch {
		return undefined;
	}
	const nl1 = buf.indexOf(0x0a);
	if (nl1 < 0 || buf.subarray(0, nl1).toString("ascii") !== THINKFS_JOURNAL_HEADER) return undefined;
	const nl2 = buf.indexOf(0x0a, nl1 + 1);
	if (nl2 < 0) return undefined;
	const nl3 = buf.indexOf(0x0a, nl2 + 1);
	if (nl3 < 0) return undefined;

	const inoToPaths = new Map<number, Set<string>>();
	const knownDirs = new Set<number>();
	const changedPaths = new Set<string>();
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

	let pos = nl3 + 1;
	while (pos < buf.length) {
		if (pos + 4 > buf.length) return undefined;
		const len = buf.readUInt32LE(pos);
		pos += 4;
		if (pos + len + THINKFS_JOURNAL_CHECKSUM_BYTES > buf.length) return undefined;
		let rec: ThinkfsJournalRecord;
		try {
			rec = JSON.parse(buf.subarray(pos, pos + len).toString("utf8")) as ThinkfsJournalRecord;
		} catch {
			return undefined;
		}
		pos += len + THINKFS_JOURNAL_CHECKSUM_BYTES;

		if (rec.new_node) {
			const [newIno, meta] = rec.new_node;
			if (typeof newIno !== "number") return undefined;
			inoToPaths.set(newIno, new Set());
			if (meta?.entry?.kind === "directory") knownDirs.add(newIno);
		}
		if (typeof rec.materialized === "number") {
			const paths = resolvePaths(rec.materialized);
			if (!paths) return undefined;
			for (const p of paths) {
				if (p) changedPaths.add(p);
			}
		}
		if (rec.edits?.length) {
			for (const edit of rec.edits) {
				const parentPaths = resolvePaths(edit.parent);
				if (!parentPaths || parentPaths.size === 0) return undefined;
				const name = Buffer.from(edit.name).toString("utf8");
				if (!name) return undefined;
				const childPaths = [...parentPaths].map((pp) => (pp ? `${pp}/${name}` : name));
				if (typeof edit.before === "number") {
					const beforePaths = resolvePaths(edit.before);
					if (!beforePaths) return undefined;
					for (const cp of childPaths) beforePaths.delete(cp);
				}
				if (typeof edit.after === "number") {
					const afterPaths = resolvePaths(edit.after);
					if (!afterPaths) return undefined;
					// Moving a directory that may already have unenumerated children requires CLI diff to list descendants.
					if (knownDirs.has(edit.after) && (edit.after <= baseCount || afterPaths.size > 0)) {
						return undefined;
					}
					for (const cp of childPaths) afterPaths.add(cp);
				}
				for (const cp of childPaths) changedPaths.add(cp);
			}
		}
	}
	return [...changedPaths].map((p) => ({ kind: "modified", path: p }));
}

async function readThinkfsBranchMutationStamp(journalPath: string, dataDir: string): Promise<string | undefined> {
	try {
		const [journalStat, dataNames] = await Promise.all([lstat(journalPath, { bigint: true }), readdir(dataDir)]);
		const header = `${journalStat.ino}:${journalStat.size}:${journalStat.mtimeNs}:${journalStat.ctimeNs}`;
		if (dataNames.length === 0) return header;
		dataNames.sort();
		const entries = await Promise.all(
			dataNames.map(async (name) => {
				const st = await lstat(path.join(dataDir, name), { bigint: true });
				return `${name}=${st.ino}:${st.size}:${st.mode}:${st.mtimeNs}:${st.ctimeNs}`;
			}),
		);
		return `${header}|${entries.join(",")}`;
	} catch {
		return undefined;
	}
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
		delta: { readonly changed: ReadonlySet<string>; readonly removed: ReadonlySet<string> },
		baselineToken?: object,
		signal?: AbortSignal,
	): Promise<boolean> {
		const store = await this.getStore(sourceRoot, options);
		return this.serialize(store, async () => {
			signal?.throwIfAborted();
			if (!store.initialized || !store.baselineBranch || !store.baselineTreeRoot) return false;
			try {
				const baseTree = await this.ensureBaselineMountedLocked(store, signal);
				const removedSorted = [...delta.removed]
					.filter((rel) => Boolean(rel))
					.sort((a, b) => b.split("/").length - a.split("/").length);
				const changedSorted = [...delta.changed]
					.filter((rel) => Boolean(rel))
					.sort((a, b) => a.split("/").length - b.split("/").length);
				const touchedParents = new Set<string>();
				const recordParents = (rel: string) => {
					for (let cur = path.posix.dirname(rel); cur && cur !== "."; cur = path.posix.dirname(cur)) {
						touchedParents.add(cur);
					}
				};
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
				try {
					for (const rel of removedSorted) {
						signal?.throwIfAborted();
						const dst = path.join(baseTree, rel);
						dirty = true;
						await rm(dst, { recursive: true, force: true });
						store.baselineAdjustedPaths.delete(rel);
						recordParents(rel);
					}
					for (const rel of changedSorted) {
						signal?.throwIfAborted();
						const srcPath = path.join(sourceRoot, rel);
						const dstPath = path.join(baseTree, rel);
						let srcStat: BigIntStats;
						try {
							srcStat = await lstat(srcPath, { bigint: true });
						} catch (error) {
							if ((error as NodeJS.ErrnoException)?.code === "ENOENT") {
								dirty = true;
								await rm(dstPath, { recursive: true, force: true });
								store.baselineAdjustedPaths.delete(rel);
								recordParents(rel);
								continue;
							}
							throw error;
						}
						if (srcStat.isFile()) {
							if (srcStat.nlink > 1n) {
								if (dirty) dropDirtyBaseline();
								return false;
							}
							dirty = true;
							await mkdir(path.dirname(dstPath), { recursive: true });
							const dstStat = await lstat(dstPath, { bigint: true }).catch(() => undefined);
							if (dstStat && !dstStat.isFile()) await rm(dstPath, { recursive: true, force: true });
							await copyFile(srcPath, dstPath);
							await chmod(dstPath, Number(srcStat.mode & 0o7777n));
							await utimes(dstPath, Number(srcStat.atimeNs) / 1e9, Number(srcStat.mtimeNs) / 1e9);
						} else if (srcStat.isDirectory()) {
							dirty = true;
							const dstStat = await lstat(dstPath, { bigint: true }).catch(() => undefined);
							if (dstStat && !dstStat.isDirectory()) await rm(dstPath, { recursive: true, force: true });
							await mkdir(dstPath, { recursive: true });
							await chmod(dstPath, Number(srcStat.mode & 0o7777n));
						} else if (srcStat.isSymbolicLink()) {
							dirty = true;
							await mkdir(path.dirname(dstPath), { recursive: true });
							await rm(dstPath, { recursive: true, force: true });
							await symlink(await readlink(srcPath), dstPath);
						} else {
							if (dirty) dropDirtyBaseline();
							return false;
						}
						store.baselineAdjustedPaths.add(rel);
						recordParents(rel);
					}
					for (const parent of touchedParents) {
						const dstStat = await lstat(path.join(baseTree, parent), { bigint: true }).catch(() => undefined);
						if (dstStat) store.baselineAdjustedPaths.add(parent);
					}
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
		const mutationStamp = () => readThinkfsBranchMutationStamp(journalPath, dataDir);
		const initialStamp = await mutationStamp();
		let cachedDiff:
			| { readonly stamp: string; readonly changes: readonly ThinkfsDiffChange[] }
			| undefined = initialStamp !== undefined ? { stamp: initialStamp, changes: [] } : undefined;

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

		const diffChanges = async (baselineIndex?: ThinkfsJournalBaselineIndex): Promise<readonly ThinkfsDiffChange[]> => {
			const stampBefore = await mutationStamp();
			if (stampBefore !== undefined && cachedDiff && cachedDiff.stamp === stampBefore) {
				return cachedDiff.changes;
			}
			if (baselineIndex) {
				const hostInodes = await loadHostInodes();
				if (hostInodes) {
					const fastChanges = await readThinkfsJournalDiff(
						journalPath,
						treeRoot,
						hostInodes,
						baselineIndex,
						adjustedPaths.size ? adjustedPaths : undefined,
					);
					if (fastChanges) {
						if (stampBefore !== undefined) {
							const stampAfter = await mutationStamp();
							if (stampAfter === stampBefore) cachedDiff = { stamp: stampAfter, changes: fastChanges };
						}
						return fastChanges;
					}
				}
			}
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
			const changes = (res.comparisons?.[0]?.changes ?? [])
				.map((entry) => ({
					kind: entry.kind,
					path: entry.path?.utf8 ?? "",
				}))
				.filter((entry) => Boolean(entry.path));
			if (stampBefore !== undefined) {
				const stampAfter = await mutationStamp();
				if (stampAfter === stampBefore) cachedDiff = { stamp: stampAfter, changes };
			}
			return changes;
		};

		return {
			root: treeRoot,
			upperRoot,
			workRoot,
			driver: "thinkfs",
			branchName,
			branchId,
			preservesLowerAtime: true,
			preservesHardlinks: false,
			...(adjustedPaths.size ? { adjustedPaths } : {}),
			mutationStamp,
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

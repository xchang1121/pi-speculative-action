import { createHash, randomUUID } from "node:crypto";
import { constants as fsConstants } from "node:fs";
import { access, lstat, mkdir, mkdtemp, readdir, readFile, realpath, rm } from "node:fs/promises";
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

export interface ThinkfsMount {
	readonly root: string;
	readonly upperRoot: string;
	readonly workRoot: string;
	readonly driver: "thinkfs";
	readonly branchName: string;
	readonly branchId: string;
	readonly preservesLowerAtime: true;
	readonly preservesHardlinks: boolean;
	readonly mutationStamp: () => Promise<string | undefined>;
	readonly diffChanges: () => Promise<readonly ThinkfsDiffChange[]>;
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

	private async ensureBaselineLocked(
		store: ManagedThinkfsStore,
		baselineToken?: object,
		force = false,
		signal?: AbortSignal,
	): Promise<{ readonly branch: string | undefined; readonly created: boolean }> {
		let created = false;
		if (!store.initialized) {
			await execThinkfsJson(store.binary, thinkfsStoreArgs(store, "init"), "init", undefined, signal);
			store.initialized = true;
			created = true;
		}
		if (!force) {
			if (baselineToken && store.baselineBranch && store.baselineToken === baselineToken) {
				return { branch: store.baselineBranch, created };
			}
			if (!baselineToken && store.baselineBranch && store.baselineToken === undefined) {
				return { branch: store.baselineBranch, created };
			}
		}
		const previous = store.baselineBranch;
		const baseName = `base-${++store.branchSequence}-${randomUUID().slice(0, 8)}`;
		await this.createFuseBranchLocked(store, baseName, undefined, signal);
		store.baselineBranch = baseName;
		store.baselineToken = baselineToken;
		if (previous) this.trackStoreBackground(store, this.removeBranch(store, previous));
		return { branch: baseName, created: true };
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

		const { branchName, branchId, treeRoot } = await this.serialize(store, async () => {
			input.signal?.throwIfAborted();
			const { branch: baselineBranch } = await this.ensureBaselineLocked(store, input.baselineToken, false, input.signal);
			input.signal?.throwIfAborted();
			const branchName = `b-${++store.branchSequence}-${randomUUID().slice(0, 8)}`;
			try {
				await this.createFuseBranchLocked(
					store,
					branchName,
					baselineBranch ? `${baselineBranch}@0` : undefined,
					input.signal,
				);
			} catch (error) {
				if (!input.signal?.aborted && baselineBranch && store.baselineBranch === baselineBranch) {
					store.baselineBranch = undefined;
					store.baselineToken = undefined;
				}
				throw error;
			}
			const branchId = this.lookupBranchId(store.storeRoot, branchName);
			const treeRoot = path.join(store.storeRoot, "branches", branchId, "tree");
			return { branchName, branchId, treeRoot };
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
		const dataDir = path.join(sharedDir, "data");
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

		const diffChanges = async (): Promise<readonly ThinkfsDiffChange[]> => {
			const stampBefore = await mutationStamp();
			if (stampBefore !== undefined && cachedDiff && cachedDiff.stamp === stampBefore) {
				return cachedDiff.changes;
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

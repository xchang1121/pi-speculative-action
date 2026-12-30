import { createHash, randomUUID } from "node:crypto";
import {
	closeSync,
	constants,
	fstatSync,
	lstatSync,
	openSync,
	read,
	readdirSync,
	readFileSync,
	readSync,
	readlinkSync,
	realpathSync,
	statSync,
	statfsSync,
	type BigIntStats,
	type Stats,
} from "node:fs";
import fs, { type FileHandle } from "node:fs/promises";
import path from "node:path";
import { getSystemErrorName } from "node:util";
import { speculativeConfig } from "./config-schema.ts";
import {
	containsFilesystemPath,
	createEventLoopSlice,
	errorMessage,
	execHostText,
	isNormalizedAbsolutePosix,
	sha256Digest,
	slash,
	type Sha256Digest,
} from "./primitives.ts";
import { ensureNativeFilesystem, nativeFilesystem } from "./process-startup.mjs";
import { RuntimeLifecycleLane, SharedAbortScope, waitForCompletion } from "./runtime-lifecycle.ts";
import { TimelineInterval } from "./task-timing.ts";
/** An unaccepted observation crossed an object version and may be captured again as a whole. */
export class FilesystemCaptureChangedError extends Error {}
export interface FilesystemTypeEvidence extends Readonly<
	Pick<
		Stats,
		| "isFile"
		| "isDirectory"
		| "isSymbolicLink"
		| "isSocket"
		| "isFIFO"
		| "isCharacterDevice"
		| "isBlockDevice"
	>
> {}
export interface FilesystemMetadataEvidence extends Readonly<
	Pick<Stats | BigIntStats, "mode" | "uid" | "gid" | "size" | "nlink">
> {}
/** Native metadata images use this field order. */
export const FILESYSTEM_METADATA_FIELDS = [
	"dev",
	"ino",
	"mode",
	"nlink",
	"uid",
	"gid",
	"rdev",
	"size",
	"blksize",
	"blocks",
	"atimeNs",
	"mtimeNs",
	"ctimeNs",
	"birthtimeNs",
] as const;
/** Every field returned by stat is observable, including access time changed by reads. */
export const FILESYSTEM_OBSERVATION_FIELDS = Object.freeze(
	FILESYSTEM_METADATA_FIELDS.filter((field) => field !== "birthtimeNs"),
);
/** All stat observation fields except access time, used for relatime-tolerant comparisons. */
export const FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS = Object.freeze(
	FILESYSTEM_OBSERVATION_FIELDS.filter((field) => field !== "atimeNs"),
);
const SORTED_FILESYSTEM_OBSERVATION_FIELDS = Object.freeze([...FILESYSTEM_OBSERVATION_FIELDS].sort());
export type FilesystemObservationField = (typeof FILESYSTEM_OBSERVATION_FIELDS)[number];
export type FilesystemObservationEvidence = {
	readonly [Field in FilesystemObservationField]: bigint;
};
export function filesystemEntryType(entry: FilesystemTypeEvidence): string {
	if (entry.isFile()) return "file";
	if (entry.isDirectory()) return "directory";
	if (entry.isSymbolicLink()) return "symlink";
	if (entry.isSocket()) return "socket";
	if (entry.isFIFO()) return "fifo";
	if (entry.isCharacterDevice()) return "char";
	if (entry.isBlockDevice()) return "block";
	return "other";
}
class DirectoryTypeEntry implements FilesystemTypeEvidence {
	readonly name: string;
	readonly kind: number;
	readonly #inode: bigint;
	constructor(name: string, kind: number, inode: bigint) {
		this.#inode = inode;
		this.name = name;
		this.kind = kind;
	}
	get inode(): bigint {
		return this.#inode;
	}
	isFile(): boolean {
		return this.kind === 8;
	}
	isDirectory(): boolean {
		return this.kind === 4;
	}
	isSymbolicLink(): boolean {
		return this.kind === 10;
	}
	isSocket(): boolean {
		return this.kind === 12;
	}
	isFIFO(): boolean {
		return this.kind === 1;
	}
	isCharacterDevice(): boolean {
		return this.kind === 2;
	}
	isBlockDevice(): boolean {
		return this.kind === 6;
	}
}
/** Directory inode numbers describe entries on the directory's own filesystem. */
export function sameDirectoryBinding(parent: BigIntStats, name: FilesystemTypeEvidence, prior?: BigIntStats) {
	return name instanceof DirectoryTypeEntry && name.inode !== 0n && prior?.dev === parent.dev &&
		name.inode === prior.ino && filesystemEntryType(name) === filesystemEntryType(prior);
}
export const composeUnixTimestampNs = (sec: bigint, nsec: number | bigint): bigint =>
	sec * 1_000_000_000n + BigInt(nsec);
const nsToMs = (ns: bigint): bigint => ns / 1_000_000n;
const nsToDate = (ns: bigint): Date => new Date(Number(ns / 1_000_000n));
export class NativeBigIntStats implements BigIntStats {
	readonly dev: bigint;
	readonly ino: bigint;
	readonly mode: bigint;
	readonly nlink: bigint;
	readonly uid: bigint;
	readonly gid: bigint;
	readonly rdev: bigint;
	readonly size: bigint;
	readonly blksize: bigint;
	readonly blocks: bigint;
	readonly atimeNs: bigint;
	readonly mtimeNs: bigint;
	readonly ctimeNs: bigint;
	readonly birthtimeNs: bigint;
	readonly unsettledFrozen: boolean;
	constructor(
		dev: bigint, ino: bigint, mode: bigint, nlink: bigint, uid: bigint, gid: bigint,
		rdev: bigint, size: bigint, blksize: bigint, blocks: bigint,
		atimeNs: bigint, mtimeNs: bigint, ctimeNs: bigint, birthtimeNs: bigint,
		unsettledFrozen = false,
	) {
		this.dev = dev; this.ino = ino; this.mode = mode; this.nlink = nlink;
		this.uid = uid; this.gid = gid; this.rdev = rdev; this.size = size;
		this.blksize = blksize; this.blocks = blocks;
		this.atimeNs = atimeNs; this.mtimeNs = mtimeNs; this.ctimeNs = ctimeNs; this.birthtimeNs = birthtimeNs;
		this.unsettledFrozen = unsettledFrozen;
	}
	static fromNativeBuffer(u64: BigUint64Array, secI64: BigInt64Array, nsecU32: Uint32Array): NativeBigIntStats {
		return new NativeBigIntStats(
			u64[0]!, u64[1]!, u64[2]!, u64[3]!, u64[4]!, u64[5]!, u64[6]!, u64[7]!, u64[8]!, u64[9]!,
			composeUnixTimestampNs(secI64[0]!, nsecU32[0]!), composeUnixTimestampNs(secI64[1]!, nsecU32[1]!),
			composeUnixTimestampNs(secI64[2]!, nsecU32[2]!), composeUnixTimestampNs(secI64[3]!, nsecU32[3]!), false,
		);
	}
	static fromStat(src: FilesystemObservationEvidence, birthtimeNs = src.ctimeNs, unsettledFrozen = false): NativeBigIntStats {
		return new NativeBigIntStats(
			src.dev, src.ino, src.mode, src.nlink, src.uid, src.gid, src.rdev, src.size,
			src.blksize, src.blocks, src.atimeNs, src.mtimeNs, src.ctimeNs, birthtimeNs, unsettledFrozen,
		);
	}
	get atimeMs(): bigint { return nsToMs(this.atimeNs); }
	get mtimeMs(): bigint { return nsToMs(this.mtimeNs); }
	get ctimeMs(): bigint { return nsToMs(this.ctimeNs); }
	get birthtimeMs(): bigint { return nsToMs(this.birthtimeNs); }
	get atime(): Date { return nsToDate(this.atimeNs); }
	get mtime(): Date { return nsToDate(this.mtimeNs); }
	get ctime(): Date { return nsToDate(this.ctimeNs); }
	get birthtime(): Date { return nsToDate(this.birthtimeNs); }
	isFile(): boolean { return (this.mode & 0o170000n) === 0o100000n; }
	isDirectory(): boolean { return (this.mode & 0o170000n) === 0o040000n; }
	isSymbolicLink(): boolean { return (this.mode & 0o170000n) === 0o120000n; }
	isBlockDevice(): boolean { return (this.mode & 0o170000n) === 0o060000n; }
	isCharacterDevice(): boolean { return (this.mode & 0o170000n) === 0o020000n; }
	isFIFO(): boolean { return (this.mode & 0o170000n) === 0o010000n; }
	isSocket(): boolean { return (this.mode & 0o170000n) === 0o140000n; }
}
/** Advance a component-by-component POSIX path walk across one symlink target without normalizing `..` first. */
function expandPosixSymlink(pending: string[], target: string, current: string): string {
	const segments = target.split("/").filter((segment) => segment.length > 0 && segment !== ".");
	if (segments.length) pending.unshift(...segments);
	return target.startsWith("/") ? "/" : current;
}
/** Shared component-by-component POSIX path-resolution cursor tracking entered directory frames across symlink expansions and `..` ascents. */
export class PosixPathCursor<Frame> {
	readonly pending: string[];
	readonly stack: Frame[];
	current: string;
	requireDir: boolean;
	hops = 0;

	constructor(rawPath: string, startCurrent = "/", initialStack: readonly Frame[] = [], initialHops = 0) {
		this.pending = rawPath.split("/").filter((segment) => segment.length > 0 && segment !== ".");
		this.current = startCurrent;
		this.stack = initialStack.length ? [...initialStack] : [];
		this.requireDir = rawPath.length > 1 && (rawPath.endsWith("/") || rawPath.endsWith("/.") || rawPath.endsWith("/.."));
		this.hops = initialHops;
	}

	next(): string | undefined {
		for (;;) {
			const segment = this.pending.shift();
			if (segment !== ".") return segment;
		}
	}

	shouldFollowLeaf(followFinal: boolean): boolean {
		return this.pending.length > 0 || followFinal || this.requireDir;
	}

	enter(nextPath: string, frame: Frame): void {
		if (path.posix.dirname(nextPath) !== this.current) this.stack.length = 0;
		this.current = nextPath;
		this.stack.push(frame);
	}

	ascend(): { readonly popped?: Frame; readonly atRoot: boolean } {
		if (this.current === "/") return { atRoot: true };
		const popped = this.stack.pop();
		this.current = path.posix.dirname(this.current);
		return { popped, atRoot: false };
	}

	follow(target: string, maxDepth: number): boolean {
		if (++this.hops > maxDepth) return false;
		if (!this.pending.length && target.length > 1 && (target.endsWith("/") || target.endsWith("/.") || target.endsWith("/.."))) {
			this.requireDir = true;
		}
		this.current = expandPosixSymlink(this.pending, target, this.current);
		if (target.startsWith("/")) this.stack.length = 0;
		return true;
	}
}
const NATIVE_PATH_OFFSET = 128;
const NATIVE_IO_BYTES = 65536;
const nativeIoBuffer = Buffer.alloc(NATIVE_IO_BYTES);
const nativeStatU64 = new BigUint64Array(nativeIoBuffer.buffer, nativeIoBuffer.byteOffset, 10);
const nativeStatSecI64 = new BigInt64Array(nativeIoBuffer.buffer, nativeIoBuffer.byteOffset + 80, 4);
const nativeStatNsecU32 = new Uint32Array(nativeIoBuffer.buffer, nativeIoBuffer.byteOffset + 112, 4);
function compareUtf8Names(left: string, right: string): number {
	const limit = Math.min(left.length, right.length);
	for (let index = 0; index < limit; index++) {
		const a = left.charCodeAt(index);
		const b = right.charCodeAt(index);
		if (a !== b) {
			return a < 0xd800 && b < 0xd800
				? a - b
				: Buffer.compare(Buffer.from(left), Buffer.from(right));
		}
	}
	return left.length - right.length;
}
export function filesystemModeType(mode: number | bigint) {
	switch (Number(mode) & 0o170000) {
		case 0o100000:
			return "file";
		case 0o040000:
			return "directory";
		case 0o120000:
			return "symlink";
		default:
			return "other";
	}
}
export function filesystemMetadataDigest(stat: FilesystemMetadataEvidence): Sha256Digest {
	const mode = Number(stat.mode);
	const type = mode & 0o170000;
	const gid = Number(stat.gid);
	const uid = Number(stat.uid);
	if (type === 0o100000) {
		return sha256Digest(
			`{"gid":${gid},"links":${Number(stat.nlink)},"mode":${mode},"size":${Number(stat.size)},"type":"file","uid":${uid}}`,
		);
	}
	return sha256Digest(`{"gid":${gid},"mode":${mode},"type":"${filesystemModeType(mode)}","uid":${uid}}`);
}
export function filesystemObservationDigest(
	stat: Partial<FilesystemObservationEvidence>,
	fields: readonly FilesystemObservationField[] = FILESYSTEM_OBSERVATION_FIELDS,
): Sha256Digest {
	if (fields === FILESYSTEM_OBSERVATION_FIELDS) {
		return sha256Digest(
			`{"atimeNs":"${String(stat.atimeNs)}","blksize":"${String(stat.blksize)}","blocks":"${String(stat.blocks)}","ctimeNs":"${String(stat.ctimeNs)}","dev":"${String(stat.dev)}","gid":"${String(stat.gid)}","ino":"${String(stat.ino)}","mode":"${String(stat.mode)}","mtimeNs":"${String(stat.mtimeNs)}","nlink":"${String(stat.nlink)}","rdev":"${String(stat.rdev)}","size":"${String(stat.size)}","uid":"${String(stat.uid)}"}`,
		);
	}
	if (fields === FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS) {
		return sha256Digest(
			`{"blksize":"${String(stat.blksize)}","blocks":"${String(stat.blocks)}","ctimeNs":"${String(stat.ctimeNs)}","dev":"${String(stat.dev)}","gid":"${String(stat.gid)}","ino":"${String(stat.ino)}","mode":"${String(stat.mode)}","mtimeNs":"${String(stat.mtimeNs)}","nlink":"${String(stat.nlink)}","rdev":"${String(stat.rdev)}","size":"${String(stat.size)}","uid":"${String(stat.uid)}"}`,
		);
	}
	let body = "{";
	let sep = "";
	for (let index = 0; index < SORTED_FILESYSTEM_OBSERVATION_FIELDS.length; index++) {
		const field = SORTED_FILESYSTEM_OBSERVATION_FIELDS[index]!;
		if (fields.includes(field)) {
			body += `${sep}"${field}":"${String(stat[field])}"`;
			sep = ",";
		}
	}
	return sha256Digest(`${body}}`);
}
const IDENTITY_FIELDS = [
	"dev",
	"ino",
	"mode",
	"nlink",
	"uid",
	"gid",
	"rdev",
	"size",
	"mtimeNs",
	"ctimeNs",
] as const;
type FilesystemIdentity = Pick<BigIntStats, (typeof IDENTITY_FIELDS)[number]>;
export type FilesystemObjectHandle = {
	readonly fd: number;
	stat(options: { bigint: true }): Promise<BigIntStats>;
	close(): Promise<void>;
	read?(
		buffer: Buffer,
		offset: number,
		length: number,
		position: number,
	): Promise<{
		readonly bytesRead: number;
	}>;
};
/** Open an unnamed regular inode in private backing storage without exposing a control path. */
export async function openAnonymousFilesystemFile(root: string): Promise<FileHandle> {
	if (process.platform !== "linux") throw new Error("anonymous filesystem files require Linux");
	return withFilesystemReadView(
		undefined,
		async (view) => {
			const { ancestor } = await resolveFilesystemDestination(root, view);
			return fs.open(ancestor, constants.O_WRONLY | 0o20200000, 0o600); // __O_TMPFILE | O_DIRECTORY
		},
		(handle) => handle.close(),
	);
}
async function openRawArtifactImageFd(): Promise<number> {
	const reader = nativeFilesystem ?? (await ensureNativeFilesystem());
	const fd = reader!(-13, Buffer.alloc(0), (native) => adoptFilesystemDescriptor(native, constants.O_RDWR));
	if (!Number.isInteger(fd) || fd < 0)
		throw new Error("immutable artifact images unavailable; rebuild the Linux backend");
	return fd;
}
/** Kernel-sealed content versions are independent of both mutable names and their producers. */
export async function openArtifactImage(): Promise<FileHandle> {
	const fd = await openRawArtifactImageFd();
	try {
		return await fs.open(`/proc/self/fd/${fd}`, "r+");
	} finally {
		closeSync(fd);
	}
}
export function sealArtifactImage(fd: number, seal = false): boolean {
	const request = Buffer.alloc(8);
	request.writeInt32LE(fd);
	request.writeInt32LE(Number(seal), 4);
	return nativeFilesystem?.(-14, request) === 1;
}
/** Resolve a proposed destination through its existing ancestors without creating any names. */
export async function resolveFilesystemDestination(
	target: string,
	view: FilesystemReadView,
): Promise<{
	path: string;
	ancestor: string;
}> {
	target = path.resolve(target);
	let ancestor = target;
	for (;;) {
		try {
			const resolved = await view.realpath(ancestor);
			return {
				path: path.resolve(resolved, path.relative(ancestor, target)),
				ancestor: resolved,
			};
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT" || ancestor === path.dirname(ancestor))
				throw error;
			ancestor = path.dirname(ancestor);
		}
	}
}
/** Synchronous Linux pin without async/Promise overhead; caller owns the returned lease. */
export function pinFilesystemObjectSync(target: string): {
	readonly stat: BigIntStats;
	close(): Promise<void>;
} {
	const fd = openSync(path.resolve(target), 0x200000 | constants.O_NOFOLLOW);
	let closed = false;
	try {
		return {
			stat: fstatSync(fd, { bigint: true }),
			close: async () => {
				if (!closed) {
					closed = true;
					closeSync(fd);
				}
			},
		};
	} catch (error) {
		closeSync(fd);
		throw error;
	}
}
/** Retain identity without retaining a pathname or copying bytes. The caller owns the returned lease. */
export async function pinFilesystemObject(target: string): Promise<{
	readonly stat: BigIntStats;
	close(): Promise<void>;
}> {
	target = path.resolve(target);
	if (process.platform === "linux") return pinFilesystemObjectSync(target);
	const handle = await fs.open(target, constants.O_RDONLY);
	try {
		return {
			stat: await handle.stat({ bigint: true }),
			close: () => handle.close(),
		};
	} catch (error) {
		await handle.close();
		throw error;
	}
}
export interface BaselineFilesystemSource {
	readonly root: string;
	readonly excludes: readonly string[];
	readonly statRel: (relative: string) => BigIntStats | undefined;
	readonly readlinkRel: (relative: string) => string | undefined;
	readonly readdirRel: (relative: string) => readonly (FilesystemTypeEvidence & { readonly name: string })[] | undefined;
	readonly readFileRel?: (
		relative: string,
		maxBytes: number,
		retainContent: boolean,
		signal?: AbortSignal,
	) => Promise<{ readonly content?: Buffer; readonly hash: string; readonly bytesRead: number } | undefined>;
	readonly isClean: () => boolean;
	readonly fallback: FilesystemReadView;
	readonly projectFallbackStat?: (stat: BigIntStats, physicalPath: string) => BigIntStats;
}
type BaselineWalkResult =
	| { readonly kind: "entry"; readonly rel: string; readonly resolvedPath: string; readonly stat: BigIntStats }
	| { readonly kind: "enoent" | "enotdir" | "eloop" | "delegate" };
const errnoCodeError = (message: string, code: "ENOENT" | "ENOTDIR" | "ELOOP" | "EINVAL"): NodeJS.ErrnoException =>
	Object.assign(new Error(`${message}: ${code}`), { code });
const isBaselineExcludedSegment = (segment: string, excludes: readonly string[]): boolean =>
	excludes.includes(segment) ||
	(segment.startsWith(".pi-speculative-") && (segment.endsWith(".tmp") || segment.endsWith(".lnk")));
/** One capture owns one detached read-only root. Cloning changes mount identity, never inode identity. */
export class FilesystemReadView {
	private descriptor: number | "ambient" | "baseline" | "closed";
	private readonly mounts: string;
	private readonly observed = new Set<string>();
	private readonly reader: typeof nativeFilesystem;
	private readonly borrowed: boolean;
	private readonly baseline?: BaselineFilesystemSource;
	private readonly baselineRoot?: string;
	private baselineState: "unused" | "clean" | "dirty" = "unused";
	private constructor(
		descriptor: number | "ambient" | "baseline",
		mounts: string,
		reader = nativeFilesystem,
		borrowed = false,
		baseline?: BaselineFilesystemSource,
	) {
		this.descriptor = descriptor;
		this.mounts = mounts;
		this.reader = reader;
		this.borrowed = borrowed;
		this.baseline = baseline;
		this.baselineRoot = baseline ? path.resolve(baseline.root) : undefined;
	}
	/** Unified read view backed by a clean frozen/live workspace baseline with projected live fallback. */
	static fromBaseline(source: BaselineFilesystemSource): FilesystemReadView {
		return new FilesystemReadView("baseline", "", undefined, true, source);
	}
	/** Lightweight per-caller view sharing the detached mount tree fd with isolated observed-path tracking. */
	forkScope(): FilesystemReadView {
		if (this.descriptor === "closed") throw new Error("read-only filesystem view is closed");
		return new FilesystemReadView(this.descriptor, this.mounts, this.reader, true, this.baseline);
	}
	get mountInfo(): string {
		return this.mounts;
	}
	private get ambient(): boolean {
		if (this.descriptor === "closed") throw new Error("read-only filesystem view is closed");
		return this.descriptor === "ambient";
	}
	get hasNativeOpen(): boolean {
		return typeof this.descriptor === "number" && !!this.reader;
	}
	/** True when stat/realpath run synchronously in-kernel or from an in-memory baseline without libuv workers. */
	get isNativeFastStat(): boolean {
		return this.hasNativeOpen || this.baseline !== undefined;
	}
	static ambient(): FilesystemReadView {
		return new FilesystemReadView("ambient", "");
	}
	static async open(): Promise<FilesystemReadView> {
		const reader = await ensureNativeFilesystem();
		if (!reader) return FilesystemReadView.ambient();
		const mounts = readFileSync("/proc/self/mountinfo", "utf8");
		const descriptor = reader(-5, Buffer.alloc(0), (fd) => adoptFilesystemDescriptor(fd, 0x200000));
		if (!Number.isInteger(descriptor)) throw new Error("native read-only filesystem view unavailable");
		if (descriptor < 0) throw filesystemReadError("read-only filesystem view unavailable", descriptor);
		const view = new FilesystemReadView(descriptor, mounts, reader);
		try {
			await view.verify(["/"], false);
			return view;
		} catch (error) {
			await view.close();
			throw error;
		}
	}
	private inBaselineRoot(target: string): boolean {
		const root = this.baselineRoot;
		return root !== undefined && (target === root || target.startsWith(`${root}/`));
	}
	projectStat(stat: BigIntStats, target: string): BigIntStats {
		if (!this.baseline?.projectFallbackStat) return stat;
		const absolute = path.isAbsolute(target) ? target : `${process.cwd()}/${target}`;
		return this.inBaselineRoot(absolute) ? this.baseline.projectFallbackStat(stat, absolute) : stat;
	}
	private assertOpen(): void {
		if (this.descriptor === "closed") throw new Error("read-only filesystem view is closed");
	}
	private resolveBaseline(target: string, follow: boolean): BaselineWalkResult {
		this.assertOpen();
		const spec = this.baseline!;
		if (this.baselineState === "dirty") return { kind: "delegate" };
		const raw = path.isAbsolute(target) ? target : `${process.cwd()}/${target}`;
		if (raw.includes("\0")) throw new Error("invalid filesystem pathname");
		const rootNorm = this.baselineRoot!;
		if (!this.inBaselineRoot(raw)) return { kind: "delegate" };
		const ensureClean = (): boolean => {
			if (this.baselineState === "unused") this.baselineState = spec.isClean() ? "clean" : "dirty";
			return this.baselineState === "clean";
		};
		const cursor = new PosixPathCursor<undefined>(raw.length === rootNorm.length ? "" : raw.slice(rootNorm.length + 1), rootNorm);
		if (raw.length > 1 && (raw.endsWith("/") || raw.endsWith("/.") || raw.endsWith("/.."))) cursor.requireDir = true;
		const maxDepth = speculativeConfig().filesystem.maxSymlinkDepth;
		const finish = (resolvedPath: string, rel: string, st: BigIntStats | undefined): BaselineWalkResult =>
			!st ? { kind: "enoent" } : cursor.requireDir && !st.isDirectory() ? { kind: "enotdir" } : { kind: "entry", rel, resolvedPath, stat: st };
		for (;;) {
			const segment = cursor.next();
			if (segment === undefined) break;
			if (segment === "..") { cursor.ascend(); if (!this.inBaselineRoot(cursor.current)) return { kind: "delegate" }; continue; }
			if (isBaselineExcludedSegment(segment, spec.excludes)) return { kind: "delegate" };
			if (!ensureClean()) return { kind: "delegate" };
			const next = cursor.current === "/" ? `/${segment}` : `${cursor.current}/${segment}`, rel = next.slice(rootNorm.length + 1);
			const st = spec.statRel(rel);
			if (!st) return { kind: "enoent" };
			if (st.isSymbolicLink() && cursor.shouldFollowLeaf(follow)) {
				const link = spec.readlinkRel(rel);
				if (link === undefined) return { kind: "delegate" };
				if (!cursor.follow(link, maxDepth)) return { kind: "eloop" };
				if (!this.inBaselineRoot(cursor.current)) return { kind: "delegate" };
				continue;
			}
			if (cursor.pending.length === 0) return finish(next, rel, st);
			if (!st.isDirectory()) return { kind: "enotdir" };
			cursor.enter(next, undefined);
		}
		if (!this.inBaselineRoot(cursor.current)) return { kind: "delegate" };
		if (!ensureClean()) return { kind: "delegate" };
		const rel = cursor.current === rootNorm ? "" : cursor.current.slice(rootNorm.length + 1);
		return finish(cursor.current, rel, spec.statRel(rel));
	}
	private walkBaseline<T>(
		target: string,
		follow: boolean,
		onEntry: (entry: Extract<BaselineWalkResult, { kind: "entry" }>) => T,
		onDelegate: () => T,
		onMissing?: (kind: "enoent" | "enotdir") => T,
	): T {
		const walked = this.resolveBaseline(target, follow);
		if (walked.kind === "entry") return onEntry(walked);
		if (walked.kind === "delegate") return onDelegate();
		if (onMissing && walked.kind !== "eloop") return onMissing(walked.kind);
		throw errnoCodeError(`filesystem lookup failed: ${target}`, walked.kind === "enoent" ? "ENOENT" : walked.kind === "enotdir" ? "ENOTDIR" : "ELOOP");
	}
	private resolveNativeTarget(target: string): string {
		if (typeof this.descriptor !== "number" || !this.reader)
			throw new Error("read-only filesystem view is closed or unavailable");
		const absolute = path.isAbsolute(target) ? target : `${process.cwd()}/${target}`;
		if (absolute.includes("\0")) throw new Error("invalid filesystem pathname");
		return absolute;
	}
	/** Without a synchronous observer, Node adopts and owns the returned descriptor. */
	open(
		target: string,
		flags: number,
		observe: (fd: number, resolved: string) => number = (fd) => adoptFilesystemDescriptor(fd, flags),
	): number {
		const absolute = this.resolveNativeTarget(target);
		this.observed.add(absolute);
		const request = Buffer.alloc(9 + Buffer.byteLength(absolute));
		request.writeInt32LE(this.descriptor as number);
		request.writeUInt32LE(flags, 4);
		request.write(absolute, 8);
		const descriptor = this.reader!(-6, request, (fd) => {
			const resolved = readlinkSync(`/proc/self/fd/${fd}`);
			this.observed.add(resolved);
			return observe(fd, resolved);
		});
		if (!Number.isInteger(descriptor)) throw new Error("native filesystem open unavailable");
		if (descriptor < 0)
			throw filesystemReadError(`filesystem open failed: ${target} (flags=${flags})`, descriptor);
		return descriptor;
	}
	private observe<Value>(target: string, follow: boolean, read: (fd: number, resolved: string) => Value): Value {
		let value!: Value;
		this.open(target, 0x200000 | (follow ? 0 : constants.O_NOFOLLOW), (fd, resolved) => {
			value = read(fd, resolved);
			return 0;
		});
		return value;
	}
	private fastStatOrPath(
		target: string,
		follow: boolean,
		needStat: boolean,
		ignoreEnoent = false,
	): { readonly stat?: BigIntStats; readonly resolved?: string; readonly missing?: true } | undefined {
		const absolute = this.resolveNativeTarget(target);
		const pathBytes = Buffer.byteLength(absolute);
		if (NATIVE_PATH_OFFSET + pathBytes + 1 > NATIVE_IO_BYTES - 512) return undefined;
		this.observed.add(absolute);
		const flags = 0x200000 | (follow ? 0 : constants.O_NOFOLLOW);
		nativeIoBuffer.writeInt32LE(this.descriptor as number, 0);
		nativeIoBuffer.writeUInt32LE(flags, 4);
		nativeIoBuffer.writeUInt32LE(needStat ? 1 : 0, 8);
		nativeIoBuffer.writeUInt32LE(pathBytes, 12);
		nativeIoBuffer.write(absolute, NATIVE_PATH_OFFSET, pathBytes, "utf8");
		nativeIoBuffer[NATIVE_PATH_OFFSET + pathBytes] = 0;
		const rlen = this.reader!(-18, nativeIoBuffer);
		if (!Number.isInteger(rlen)) throw new Error("native filesystem stat unavailable");
		if (rlen < 0) {
			if (ignoreEnoent && getSystemErrorName(rlen) === "ENOENT") return { missing: true };
			throw filesystemReadError(`filesystem open failed: ${target} (flags=${flags})`, rlen);
		}
		const resolved = nativeIoBuffer.toString("utf8", NATIVE_PATH_OFFSET, NATIVE_PATH_OFFSET + rlen);
		this.observed.add(resolved);
		return needStat
			? { stat: NativeBigIntStats.fromNativeBuffer(nativeStatU64, nativeStatSecI64, nativeStatNsecU32), resolved }
			: { resolved };
	}
	async pin(target: string, follow = false): Promise<FilesystemObjectHandle> {
		if (this.baseline) {
			const handle = await this.baseline.fallback.pin(target, follow);
			return this.baseline.projectFallbackStat
				? { ...handle, stat: async () => this.projectStat(await handle.stat({ bigint: true }), target) }
				: handle;
		}
		if (this.ambient) {
			if (process.platform === "linux")
				return filesystemDescriptorHandle(openSync(target, 0x200000 | (follow ? 0 : constants.O_NOFOLLOW)));
			return fs.open(target, 0x200000 | (follow ? 0 : constants.O_NOFOLLOW));
		}
		const descriptor = this.open(target, 0x200000 | (follow ? 0 : constants.O_NOFOLLOW));
		return filesystemDescriptorHandle(descriptor);
	}
	async stat(target: string, follow = false): Promise<BigIntStats> {
		return (await this.statWithPath(target, follow)).stat;
	}
	statWithPathSync(target: string, follow = false): { readonly stat: BigIntStats; readonly resolvedPath?: string } | undefined {
		if (this.baseline) {
			return this.walkBaseline(target, follow, ({ stat, resolvedPath }) => ({ stat, resolvedPath }), () => {
				const res = this.baseline!.fallback.statWithPathSync(target, follow);
				return res ? { stat: this.projectStat(res.stat, target), resolvedPath: res.resolvedPath } : undefined;
			});
		}
		if (this.ambient) return process.platform === "linux" ? { stat: (follow ? statSync : lstatSync)(target, { bigint: true }) } : undefined;
		const fast = this.fastStatOrPath(target, follow, true);
		return fast?.resolved ? { stat: fast.stat!, resolvedPath: fast.resolved.endsWith(" (deleted)") ? undefined : fast.resolved } : undefined;
	}
	statIfExistsSync(target: string, follow = false): { readonly stat?: BigIntStats } | undefined {
		if (this.baseline) {
			return this.walkBaseline(
				target, follow, ({ stat }) => ({ stat }),
				() => {
					const res = this.baseline!.fallback.statIfExistsSync(target, follow);
					return res ? (res.stat ? { stat: this.projectStat(res.stat, target) } : {}) : undefined;
				},
				(kind) => { if (kind === "enoent") return {}; throw errnoCodeError(`filesystem lookup failed: ${target}`, "ENOTDIR"); },
			);
		}
		if (this.ambient) {
			if (process.platform !== "linux") return undefined;
			try { return { stat: (follow ? statSync : lstatSync)(target, { bigint: true }) }; }
			catch (error) { if ((error as NodeJS.ErrnoException | undefined)?.code === "ENOENT") return {}; throw error; }
		}
		const fast = this.fastStatOrPath(target, follow, true, true);
		return fast ? (fast.missing ? {} : { stat: fast.stat! }) : undefined;
	}
	readlinkSync(target: string): string | undefined {
		if (this.baseline) {
			return this.walkBaseline(
				target, false,
				({ rel, stat }) => { if (!stat.isSymbolicLink()) throw errnoCodeError(`readlink failed: ${target}`, "EINVAL"); return this.baseline!.readlinkRel(rel); },
				() => this.baseline!.fallback.readlinkSync(target),
			);
		}
		return this.ambient && process.platform === "linux" ? readlinkSync(target) : undefined;
	}
	directoryEntriesSync(target: string): readonly (FilesystemTypeEvidence & { readonly name: string })[] | undefined {
		if (!this.baseline) return undefined;
		return this.walkBaseline(
			target, true,
			({ rel, stat }) => { if (!stat.isDirectory()) throw errnoCodeError(`readdir failed: ${target}`, "ENOTDIR"); return this.baseline!.readdirRel(rel); },
			() => undefined,
		);
	}
	async readBaselineFile(
		target: string,
		maxBytes: number,
		retainContent: boolean,
		verifyPath: boolean,
		observedStat?: BigIntStats,
		signal?: AbortSignal,
	): Promise<StableFilesystemCapture | undefined> {
		if (!this.baseline?.readFileRel) return undefined;
		const walked = this.walkBaseline(target, !verifyPath, (entry) => entry, () => undefined);
		if (!walked) return undefined;
		const st = walked.stat;
		if (!st.isFile()) throw new Error("not_regular_file");
		if (observedStat && !sameFilesystemIdentity(observedStat, st))
			throw new FilesystemCaptureChangedError("file_changed_during_capture");
		if (Number.isFinite(maxBytes) && st.size > BigInt(Math.floor(maxBytes)))
			throw new Error(`file_too_large:${st.size}`);
		const takenAtMs = Date.now();
		const startedAt = performance.now();
		const read = await this.baseline.readFileRel(walked.rel, maxBytes, retainContent, signal);
		if (!read) return undefined;
		if (!this.baseline.isClean())
			throw new FilesystemCaptureChangedError("workspace_baseline_changed_during_capture");
		const result: StableFilesystemCapture = {
			hash: read.hash,
			bytesRead: read.bytesRead,
			stat: st,
			...(read.content ? { content: read.content } : {}),
			realPath: walked.resolvedPath,
			computation: new TimelineInterval(startedAt, performance.now()),
		};
		if (!(st instanceof NativeBigIntStats && st.unsettledFrozen)) rememberCapture(result, takenAtMs);
		return result;
	}
	async statWithPath(
		target: string,
		follow = false,
	): Promise<{
		readonly stat: BigIntStats;
		readonly resolvedPath?: string;
	}> {
		const sync = this.statWithPathSync(target, follow);
		if (sync) return sync;
		if (this.baseline) {
			const res = await this.baseline.fallback.statWithPath(target, follow);
			return { stat: this.projectStat(res.stat, target), resolvedPath: res.resolvedPath };
		}
		if (this.ambient) return { stat: await (follow ? fs.stat : fs.lstat)(target, { bigint: true }) };
		return this.observe(target, follow, (fd, resolved) => ({
			stat: fstatSync(fd, { bigint: true }),
			resolvedPath: resolved.endsWith(" (deleted)") ? undefined : resolved,
		}));
	}
	async realpath(target: string): Promise<string> {
		if (this.baseline) return this.walkBaseline<string | Promise<string>>(target, true, ({ resolvedPath }) => resolvedPath, () => this.baseline!.fallback.realpath(target));
		if (this.ambient) return process.platform === "linux" ? realpathSync(target) : fs.realpath(target);
		const fast = this.fastStatOrPath(target, true, false);
		return fast?.resolved ?? this.observe(target, true, (_fd, resolved) => resolved);
	}
	async readlink(target: string): Promise<string> {
		const sync = this.readlinkSync(target);
		if (sync !== undefined) return sync;
		if (this.baseline) return this.baseline.fallback.readlink(target);
		if (this.ambient) return fs.readlink(target);
		return this.observe(target, false, (fd) => {
			for (
				let capacity = Math.min(
					speculativeConfig().filesystem.directoryReadBytes,
					speculativeConfig().filesystem.directoryMetadataBytes,
				);
				capacity <= speculativeConfig().filesystem.directoryMetadataBytes;
				capacity *= 2
			) {
				const buffer = Buffer.allocUnsafe(capacity + 4);
				buffer.writeInt32LE(fd);
				const count = this.reader!(-7, buffer);
				if (!Number.isInteger(count) || count > capacity)
					throw new Error("native read-only filesystem readlink unavailable");
				if (count < 0) throw filesystemReadError("read-only filesystem readlink failed", count);
				if (count < capacity) {
					const bytes = buffer.subarray(4, 4 + count);
					const link = bytes.toString("utf8");
					if (!Buffer.from(link).equals(bytes)) throw new Error("unrepresentable_symlink_target");
					return link;
				}
			}
			throw new Error("filesystem symlink target is too large");
		});
	}
	scanDirectoryEntries(target: string): DirectoryTypeEntry[] {
		if (this.baseline) return this.baseline.fallback.scanDirectoryEntries(target);
		if (this.ambient) {
			let fd: number;
			try {
				fd = openSync(target, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOATIME);
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "EPERM") throw error;
				fd = openSync(target, constants.O_RDONLY | constants.O_DIRECTORY);
			}
			try {
				return drainGetdents(fd, nativeFilesystem!);
			} finally {
				closeSync(fd);
			}
		}
		const absolute = this.resolveNativeTarget(target);
		const pathBytes = Buffer.byteLength(absolute);
		if (NATIVE_PATH_OFFSET + pathBytes + 1 <= NATIVE_IO_BYTES - 512) {
			this.observed.add(absolute);
			nativeIoBuffer.writeInt32LE(this.descriptor as number, 0);
			nativeIoBuffer.writeUInt32LE(pathBytes, 4);
			nativeIoBuffer.write(absolute, NATIVE_PATH_OFFSET, pathBytes, "utf8");
			nativeIoBuffer[NATIVE_PATH_OFFSET + pathBytes] = 0;
			const status = this.reader!(-19, nativeIoBuffer);
			if (!Number.isInteger(status)) throw new Error("native directory scan unavailable");
			if (status < 0)
				throw filesystemReadError(
					`filesystem open failed: ${target} (flags=${constants.O_RDONLY | constants.O_DIRECTORY})`,
					status,
				);
			if (status === 1) {
				const rlen = nativeIoBuffer.readUInt32LE(0);
				const start = nativeIoBuffer.readUInt32LE(4);
				const used = nativeIoBuffer.readUInt32LE(8);
				this.observed.add(nativeIoBuffer.toString("utf8", NATIVE_PATH_OFFSET, NATIVE_PATH_OFFSET + rlen));
				return directoryImage(nativeIoBuffer.subarray(start, start + used), undefined, false);
			}
		}
		let entries: DirectoryTypeEntry[] = [];
		const openDetachedDir = (observe: (fd: number) => number) => {
			try {
				return this.open(target, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOATIME, observe);
			} catch (error) {
				if ((error as NodeJS.ErrnoException).code !== "EPERM") throw error;
				return this.open(target, constants.O_RDONLY | constants.O_DIRECTORY, observe);
			}
		};
		openDetachedDir((fd) => {
			entries = drainGetdents(fd, this.reader!);
			return 0;
		});
		return entries;
	}
	/** Observe lookup ancestors by default; explicit roots also include mounts below them. */
	async verify(targets?: Iterable<string>, includeDescendants = targets !== undefined): Promise<void> {
		if (this.baseline) {
			if (this.descriptor === "closed") throw new Error("read-only filesystem view is closed");
			if (this.baselineState === "clean" && !this.baseline.isClean())
				throw new FilesystemCaptureChangedError("workspace_baseline_changed_during_capture");
			await this.baseline.fallback.verify(targets, includeDescendants);
			return;
		}
		if (this.ambient || (!targets && !this.observed.size)) return;
		// /proc/self/mountinfo is a small kernel procfs pseudo-file (~3KB in RAM); reading synchronously
		// avoids saturating libuv's 4-thread pool under high concurrent verification load.
		const current = readFileSync("/proc/self/mountinfo", "utf8");
		if (mountTopologyChanged(this.mounts, current, targets ?? this.observed, includeDescendants))
			throw new Error("filesystem mount topology changed during capture");
	}
	closeNow(): void {
		const descriptor = this.descriptor;
		this.descriptor = "closed";
		if (!this.borrowed && typeof descriptor === "number") closeSync(descriptor);
	}
	async close(): Promise<void> {
		this.closeNow();
	}
	[Symbol.asyncDispose](): Promise<void> {
		return this.close();
	}
}
function drainGetdents(fd: number, read: (fd: number, buf: Buffer) => number): DirectoryTypeEntry[] {
	const entries: DirectoryTypeEntry[] = [];
	for (;;) {
		const count = read(fd, nativeIoBuffer);
		if (!Number.isInteger(count) || count > nativeIoBuffer.length) throw new Error("invalid_directory_read");
		if (count < 0) throw filesystemReadError("directory read failed", count);
		if (!count) break;
		entries.push(...directoryImage(nativeIoBuffer.subarray(0, count), undefined, false));
	}
	return entries;
}
function mountPointFromLine(line: string): string {
	return decodeMountInfoPath(line.split(" ")[4] ?? "");
}
export function decodeMountInfoPath(raw: string): string {
	return raw.indexOf("\\") === -1
		? raw
		: raw.replace(/\\([0-7]{3})/g, (_match, octal: string) => String.fromCharCode(Number.parseInt(octal, 8)));
}
export function mountInfoEntries(info: string) {
	return info.trimEnd().split("\n").flatMap((line) => {
		const separator = line.indexOf(" - ");
		if (separator < 0) return [];
		const [id, , , , point] = line.slice(0, separator).split(" ");
		const [type, , options] = line.slice(separator + 3).split(" ");
		return [{ id, point: decodeMountInfoPath(point ?? ""), type, options }];
	});
}
export function mountState(...types: string[]) {
	const mounted = async (root: string) => {
		const target = path.resolve(root);
		const match = mountInfoEntries(await fs.readFile("/proc/self/mountinfo", "utf8")).find((row) => row.point === target);
		return !!match?.type && types.includes(match.type);
	};
	const wait = async (root: string, expected: boolean, timeout: number, pending?: () => void, signal?: AbortSignal) => {
		const deadline = performance.now() + timeout;
		for (;;) {
			signal?.throwIfAborted();
			if ((await mounted(root)) === expected) return true;
			pending?.();
			if (performance.now() >= deadline) return false;
			await new Promise<void>((resolve) => setTimeout(resolve, speculativeConfig().filesystem.overlayPollMs));
		}
	};
	const unmount = async (root: string, fusermountBinary: string, retryBusy = true): Promise<void> => {
		const deadline = retryBusy ? performance.now() + speculativeConfig().filesystem.overlayExitMs : 0;
		let delay = speculativeConfig().filesystem.overlayPollMs;
		const maxBuffer = speculativeConfig().filesystem.utilityOutputBytes;
		for (;;) {
			if (!(await mounted(root))) return;
			try {
				await execHostText(fusermountBinary, ["-u", root], { maxBuffer });
				return;
			} catch (error) {
				const busy = /device or resource busy|ebusy/i.test(errorMessage(error));
				if (retryBusy && busy && performance.now() < deadline) {
					await new Promise<void>((resolve) => setTimeout(resolve, Math.min(delay, deadline - performance.now())));
					delay *= 2;
					continue;
				}
				if (retryBusy && busy) {
					try {
						await execHostText(fusermountBinary, ["-uz", root], { maxBuffer });
						return;
					} catch { /* Fall through to rethrow the original EBUSY error. */ }
				}
				throw error;
			}
		}
	};
	return { mounted, wait, unmount };
}
function fastMountContains(parent: string, target: string, posix: boolean): boolean {
	if (!posix) return containsFilesystemPath(parent, target);
	if (parent === "/") return target === "/" || isNormalizedAbsolutePosix(target) || containsFilesystemPath(parent, target);
	if (isNormalizedAbsolutePosix(parent) && (target === "/" || isNormalizedAbsolutePosix(target)))
		return target === parent || (target.startsWith(parent) && target.charCodeAt(parent.length) === 47);
	return containsFilesystemPath(parent, target);
}
const EMPTY_CHANGED_MOUNTS: readonly string[] = Object.freeze([]);
/** Returns mount points whose mountinfo lines were added or removed between two snapshots. */
export function changedMountPoints(before: string, after: string): readonly string[] {
	if (before === after) return EMPTY_CHANGED_MOUNTS;
	const beforeLines = new Set(before.split("\n"));
	const afterLines = new Set(after.split("\n"));
	const changedMounts: string[] = [];
	for (const line of beforeLines) {
		if (!afterLines.has(line)) {
			const mount = mountPointFromLine(line);
			if (mount) changedMounts.push(mount);
		}
	}
	for (const line of afterLines) {
		if (!beforeLines.has(line)) {
			const mount = mountPointFromLine(line);
			if (mount) changedMounts.push(mount);
		}
	}
	return changedMounts;
}
/** Fast exact equivalence check for whether any mount affecting `paths` changed between two mountinfo snapshots. */
export function mountTopologyChanged(
	before: string,
	after: string,
	paths: Iterable<string>,
	descendants = false,
): boolean {
	const changedMounts = changedMountPoints(before, after);
	if (!changedMounts.length) return false;
	const posix = path.sep === "/";
	for (const target of paths) {
		const resolved = posix && (target === "/" || isNormalizedAbsolutePosix(target)) ? target : path.resolve(target);
		for (let i = 0; i < changedMounts.length; i++) {
			const mount = changedMounts[i]!;
			if (
				fastMountContains(mount, resolved, posix) ||
				(descendants && fastMountContains(resolved, mount, posix))
			)
				return true;
		}
	}
	return false;
}
function filesystemDescriptorHandle(fd: number, readable = false): FilesystemObjectHandle {
	let closed = false;
	const assertOpen = () => {
		if (closed) throw filesystemReadError("filesystem object lease is closed", -9);
	};
	return {
		fd,
		stat: async () => {
			assertOpen();
			return fstatSync(fd, { bigint: true });
		},
		read: readable
			? (buffer, offset, length, position) =>
					new Promise((resolve, reject) => {
						assertOpen();
						read(fd, buffer, offset, length, position, (error, bytesRead) =>
							error ? reject(error) : resolve({ bytesRead }),
						);
					})
			: undefined,
		close: async () => {
			if (!closed) {
				closed = true;
				closeSync(fd);
			}
		},
	};
}
/** Node owns the adopted descriptor, including worker teardown. The native callback closes its
 * temporary descriptor before returning, including when this callback throws. Reopening a fresh
 * OFD here loses no read offset, and following the proc magic link keeps an O_PATH link. */
export function adoptFilesystemDescriptor(nativeDescriptor: number, flags: number): number {
	let descriptor: number | undefined;
	try {
		descriptor = openSync(`/proc/self/fd/${nativeDescriptor}`, flags & ~constants.O_NOFOLLOW);
		// The native descriptor pins this inode. Mutable metadata belongs to the caller's
		// capture validation; a concurrent write cannot turn this reopened descriptor into another object.
		const native = fstatSync(nativeDescriptor, { bigint: true });
		const adopted = fstatSync(descriptor, { bigint: true });
		if (
			native.dev !== adopted.dev ||
			native.ino !== adopted.ino ||
			(native.mode & 61440n) !== (adopted.mode & 61440n)
		)
			throw new Error("filesystem descriptor adoption changed identity");
	} catch (error) {
		if (descriptor !== undefined) {
			closeSync(descriptor);
			descriptor = undefined;
		}
		throw error;
	}
	return descriptor;
}
function filesystemReadError(message: string, error: number): NodeJS.ErrnoException {
	const code = getSystemErrorName(error);
	return Object.assign(new Error(`${message}: ${code}`), { code });
}
export const openFilesystemReadView = () => FilesystemReadView.open();
interface SharedReadViewEntry {
	view: Promise<FilesystemReadView>;
	resolved?: FilesystemReadView;
	references: number;
	retired?: boolean;
}
let sharedReadView: SharedReadViewEntry | undefined;
let sharedReadViewExitHook = false;
function closeSharedReadView(entry: SharedReadViewEntry): void {
	if (entry.resolved) entry.resolved.closeNow();
	else void entry.view.then((view) => view.closeNow(), () => {});
}
/** Release any cached detached mount tree synchronously when idle, or on last borrower exit. */
export function invalidateSharedFilesystemReadView(): void {
	const current = sharedReadView;
	if (!current) return;
	sharedReadView = undefined;
	current.retired = true;
	if (current.references === 0) closeSharedReadView(current);
}
/** Sequential and overlapping captures share one detached mount tree until mount topology changes. */
export async function withFilesystemReadView<T>(
	view: FilesystemReadView | undefined,
	capture: (view: FilesystemReadView) => Promise<T>,
	discard?: (result: T) => Promise<unknown>,
): Promise<T> {
	if (view) return capture(view);
	if (sharedReadView?.resolved) {
		const mounts = sharedReadView.resolved.mountInfo;
		if (mounts && readFileSync("/proc/self/mountinfo", "utf8") !== mounts) invalidateSharedFilesystemReadView();
	}
	if (!sharedReadViewExitHook) {
		sharedReadViewExitHook = true;
		process.once("beforeExit", invalidateSharedFilesystemReadView);
	}
	const shared = (sharedReadView ??= (() => {
		const entry: SharedReadViewEntry = {
			view: openFilesystemReadView().then(
				(opened) => {
					entry.resolved = opened;
					if (entry.retired && entry.references === 0) opened.closeNow();
					return opened;
				},
				(error) => {
					if (sharedReadView === entry) sharedReadView = undefined;
					entry.retired = true;
					throw error;
				},
			),
			references: 0,
		};
		return entry;
	})());
	shared.references++;
	try {
		const owned = await shared.view;
		const callerView = owned.forkScope();
		const result = await capture(callerView);
		try {
			await callerView.verify();
			return result;
		} catch (error) {
			if (sharedReadView === shared) invalidateSharedFilesystemReadView();
			try {
				await discard?.(result);
			} finally {
				throw error;
			}
		}
	} finally {
		if (!--shared.references && (shared.retired || sharedReadView !== shared)) closeSharedReadView(shared);
	}
}
/** Bound independent filesystem work and drain every admitted operation before propagating failure. */
export async function mapFilesystem<Input, Output>(
	values: ReadonlyArray<Input>,
	run: (value: Input) => Promise<Output>,
	signal?: AbortSignal,
) {
	const slice = createEventLoopSlice(signal);
	const output: Output[] = [];
	let cursor = 0;
	const pending = Array.from(
		{
			length: Math.min(speculativeConfig().filesystem.concurrency, values.length),
		},
		async () => {
			for (;;) {
				const pause = slice();
				if (pause) await pause;
				signal?.throwIfAborted();
				const index = cursor++;
				if (index >= values.length) break;
				output[index] = await run(values[index]);
			}
		},
	);
	try {
		await Promise.all(pending);
		signal?.throwIfAborted();
	} catch (error) {
		cursor = values.length;
		await Promise.allSettled(pending);
		throw error;
	}
	return output;
}
/** Bound independent teardown work, attempting every item before reporting the first failure. */
export async function settleFilesystem<Input>(
	values: ReadonlyArray<Input>,
	run: (value: Input) => Promise<unknown>,
): Promise<void> {
	let cursor = 0;
	let failure: unknown;
	await Promise.all(
		Array.from(
			{
				length: Math.min(speculativeConfig().filesystem.concurrency, values.length),
			},
			async () => {
				while (cursor < values.length) {
					const index = cursor++;
					try {
						await run(values[index]);
					} catch (error) {
						failure ??= error;
					}
				}
			},
		),
	);
	if (failure !== undefined) throw failure;
}
export type StableFilesystemCapture = {
	readonly computation?: TimelineInterval;
	readonly hash: string;
	readonly bytesRead: number;
	readonly realPath: string;
	readonly stat: BigIntStats;
	readonly content?: Buffer;
	/** Directory names use the same byte order as libuv scandir; content retains the kernel image. */
	readonly entries?: readonly string[];
	/** Content bytes came from another capture's retained buffer; bytesRead still describes logical size. */
	readonly shared?: true;
};
/** Kernel-object ownership is independent of content and observation proofs. Loans only cross this process's thread boundary. */
export class FilesystemObjectLease {
	private readonly lifetime = new RuntimeLifecycleLane();
	readonly handle: FilesystemObjectHandle;
	constructor(
		handle: FilesystemObjectHandle,
		_identity: Readonly<Pick<BigIntStats, "dev" | "ino">>,
		_readable = false,
	) {
		this.handle = handle;
	}
	borrow<T>(consume: (handle: FilesystemObjectHandle) => Promise<T>): Promise<T> {
		return this.lifetime.admit(() => consume(this.handle));
	}
	dispose(): Promise<void> {
		return this.lifetime.dispose(() => this.handle.close());
	}
}
export function sameFilesystemIdentity(left: FilesystemIdentity, right: FilesystemIdentity): boolean {
	return IDENTITY_FIELDS.every((field) => left[field] === right[field]);
}
/** Fence workspace timestamps with a private descriptor; elapsed budgets must not use wall time. */
export async function advanceFilesystemClock(
	clock: FileHandle,
	boundary: number,
	identity: Pick<Stats, "dev" | "ino" | "nlink">,
): Promise<void> {
	let deadline: number | undefined;
	const stamp = async () => {
		const current = await clock.stat();
		if (
			!current.isFile() ||
			current.dev !== identity.dev ||
			current.ino !== identity.ino ||
			current.nlink !== identity.nlink
		) {
			throw new Error("workspace transaction clock identity changed");
		}
		return current.ctimeMs;
	};
	for (let sequence = 0; ; sequence++) {
		await stamp();
		await clock.truncate(0);
		await clock.write(`${sequence}\n`, 0, "utf8");
		const current = await stamp();
		if (current > boundary) return;
		deadline ??= performance.now() + speculativeConfig().filesystem.clockAdvanceTimeoutMs;
		if (performance.now() >= deadline)
			throw new Error(`filesystem change clock did not advance: boundary=${boundary}, clock=${current}`);
		await new Promise<void>((resolve) => setTimeout(resolve, 1));
	}
}
/** File digests by kernel identity and change times (userspace cannot set a ctime). An entry is trusted once the file's last change
 * precedes its digest by more than one timestamp tick, so a same-size rewrite inside that tick cannot reuse it (the racy-git rule). */
const fileDigests = new Map<
	string,
	{
		readonly hash: string;
		readonly takenAtMs: number;
	}
>();
const directoryEntries = new Map<
	string,
	{
		readonly entries: Awaited<ReturnType<typeof readFilesystemDirectory>>;
		readonly takenAtMs: number;
	}
>();
export function cachedDirectoryEntries(stat: BigIntStats, realPath: string) {
	if (stat instanceof NativeBigIntStats && stat.unsettledFrozen) return undefined;
	const cached = stat.isDirectory() ? directoryEntries.get(fileIdentity(stat)) : undefined;
	return cached && settledFilesystemStat(stat, cached.takenAtMs, realPath) ? cached.entries : undefined;
}
function rememberDirectoryEntries(
	stat: BigIntStats,
	entries: Awaited<ReturnType<typeof readFilesystemDirectory>>,
	takenAtMs: number,
): void {
	if (!stat.isDirectory()) return;
	directoryEntries.set(fileIdentity(stat), { entries, takenAtMs });
	if (directoryEntries.size > speculativeConfig().filesystem.maxDigestEntries)
		directoryEntries.delete(directoryEntries.keys().next().value!);
}
export const fileObjectKey = ({ dev, ino }: Pick<BigIntStats, "dev" | "ino">) => `${dev}:${ino}`;
export const fileIdentity = (stat: BigIntStats) =>
	`${fileObjectKey(stat)}:${stat.size}:${stat.mtimeNs}:${stat.ctimeNs}`;
export const identifiesFileObject = (version: string | undefined, stat: BigIntStats) =>
	version?.startsWith(fileObjectKey(stat) + ":") === true;
const filesystemTypes = new Map<bigint, bigint>();
/** A capture standing for re-reading this file, by its identity. */
export function cachedCapture(stat: BigIntStats, realPath: string): StableFilesystemCapture | undefined {
	if (stat instanceof NativeBigIntStats && stat.unsettledFrozen) return undefined;
	const cached = stat.isFile() ? fileDigests.get(fileIdentity(stat)) : undefined;
	if (!cached || !settledFilesystemStat(stat, cached.takenAtMs, realPath)) return undefined;
	return {
		hash: cached.hash,
		bytesRead: Number(stat.size),
		realPath,
		stat,
		shared: true,
	};
}
/** A timestamp can stand for a read only if it had already settled when that read began. */
export function settledFilesystemStat(stat: BigIntStats, takenAtMs: number, realPath: string): boolean {
	if (!stat.isFile() && !stat.isDirectory()) return false;
	let filesystemType = filesystemTypes.get(stat.dev);
	if (
		filesystemType === undefined &&
		Object.keys(speculativeConfig().filesystem.timestampQuietByFilesystem).length
	) {
		try {
			filesystemType = statfsSync(realPath, { bigint: true }).type;
			filesystemTypes.set(stat.dev, filesystemType);
		} catch {
			return false;
		}
	}
	return timestampsSettled(stat, takenAtMs, filesystemType);
}
let quietByFsSource: Record<string, number> | undefined;
let quietByFsLookup: Map<bigint, number> | undefined;
function timestampQuietForFilesystem(
	overrides: Record<string, number>,
	filesystemType: bigint,
): number | undefined {
	if (quietByFsSource !== overrides) {
		quietByFsSource = overrides;
		quietByFsLookup = new Map(Object.entries(overrides).map(([type, ms]) => [BigInt(type), ms]));
	}
	return quietByFsLookup!.get(filesystemType);
}
function timestampsSettled(stat: BigIntStats, takenAtMs: number, filesystemType?: bigint): boolean {
	const settings = speculativeConfig().filesystem;
	const override =
		filesystemType === undefined
			? undefined
			: timestampQuietForFilesystem(settings.timestampQuietByFilesystem, filesystemType);
	const latest = stat.mtimeNs > stat.ctimeNs ? stat.mtimeNs : stat.ctimeNs;
	return Number.isFinite(takenAtMs) &&
		(BigInt(Math.floor(takenAtMs)) - BigInt(override ?? settings.timestampQuietMs)) * 1_000_000n >= latest;
}
/** `takenAtMs`: when the read began. An identity string stands for bytes already hashed once timestamps have settled. */
export function rememberCapture(
	capture:
		| StableFilesystemCapture
		| {
				readonly identity: string;
				readonly hash: string;
		  },
	takenAtMs: number,
): void {
	fileDigests.set("identity" in capture ? capture.identity : fileIdentity(capture.stat), {
		hash: capture.hash,
		takenAtMs,
	});
	if (fileDigests.size > speculativeConfig().filesystem.maxDigestEntries)
		fileDigests.delete(fileDigests.keys().next().value!);
}
/** Follow executable aliases (including /proc/PID/exe), then hash the complete pinned image. */
export async function hashExecutableFile(target: string, signal?: AbortSignal): Promise<`sha256:${string}`> {
	return `sha256:${(await captureFileDigest(target, Infinity, signal, false)).hash}`;
}
interface InflightFileDigest {
	readonly scope: SharedAbortScope;
	promise: Promise<
		| { readonly ok: true; readonly result: StableFilesystemCapture }
		| { readonly ok: false; readonly error: unknown }
	>;
}
const inflightFileDigests = new Map<string, InflightFileDigest>();
/** A dependency's content digest: an unchanged file validates by its identity (a runtime's image and libraries on every reuse). */
export async function captureFileDigest(
	target: string,
	maxBytes = Number.POSITIVE_INFINITY,
	signal?: AbortSignal,
	verifyPath = true,
	view?: FilesystemReadView,
	knownStat?: BigIntStats,
): Promise<StableFilesystemCapture> {
	view ??= FilesystemReadView.ambient();
	signal?.throwIfAborted();
	const stat = knownStat ?? (await view.stat(target, !verifyPath));
	const cached = Number(stat.size) <= maxBytes ? cachedCapture(stat, target) : undefined;
	signal?.throwIfAborted();
	if (cached) return cached.stat === stat ? cached : { ...cached, stat, realPath: target };
	const eligible =
		stat.isFile() &&
		stat.nlink > 0n &&
		!(stat instanceof NativeBigIntStats && stat.unsettledFrozen) &&
		(!Number.isFinite(maxBytes) || stat.size <= BigInt(Math.floor(maxBytes))) &&
		settledFilesystemStat(stat, Date.now(), target);
	if (!eligible) return captureStableFile(target, maxBytes, false, { stat, verifyPath, view }, signal);
	const id = fileIdentity(stat);
	for (let attempt = 0; attempt < 2; attempt++) {
		signal?.throwIfAborted();
		const cachedNow = Number(stat.size) <= maxBytes ? cachedCapture(stat, target) : undefined;
		if (cachedNow) return cachedNow.stat === stat ? cachedNow : { ...cachedNow, stat, realPath: target };
		let entry = inflightFileDigests.get(id);
		const isLeader = !entry || entry.scope.signal.aborted;
		let release: (() => void) | undefined;
		if (isLeader) {
			const scope = new SharedAbortScope();
			release = scope.acquire(signal);
			const leaderLimit = Number.isSafeInteger(Number(stat.size)) ? Number(stat.size) : maxBytes;
			const created: InflightFileDigest = { scope, promise: Promise.resolve({ ok: false as const, error: undefined }) };
			created.promise = captureStableFile(target, leaderLimit, false, { stat, verifyPath, view }, scope.signal)
				.then(
					(result) => ({ ok: true as const, result }),
					(error) => ({ ok: false as const, error }),
				)
				.finally(() => {
					if (inflightFileDigests.get(id) === created) inflightFileDigests.delete(id);
				});
			inflightFileDigests.set(id, created);
			entry = created;
		} else {
			release = entry!.scope.acquire(signal);
		}
		let settled;
		try {
			settled = await waitForCompletion(entry!.promise, signal);
		} finally {
			release();
		}
		signal?.throwIfAborted();
		if (settled.status !== "completed") continue;
		const outcome = settled.value;
		if (outcome.ok) {
			if (isLeader) return outcome.result;
			return {
				hash: outcome.result.hash,
				bytesRead: Number(stat.size),
				realPath: target,
				stat,
				shared: true,
			};
		}
		if (isLeader) throw outcome.error;
	}
	return captureStableFile(target, maxBytes, false, { stat, verifyPath, view }, signal);
}
function directoryImage(
	content: Buffer,
	cursor?: {
		cookie: bigint;
	},
	sort = true,
) {
	const entries: DirectoryTypeEntry[] = [];
	for (let offset = 0; offset < content.length;) {
		if (content.length - offset < 24) throw new Error("invalid_directory_image");
		const length = content.readUInt16LE(offset + 16);
		const end = offset + length;
		const zero = content.indexOf(0, offset + 19);
		if (length < 24 || length % 8 || end > content.length || zero < offset + 20 || zero >= end)
			throw new Error("invalid_directory_image");
		const name = content.subarray(offset + 19, zero);
		const decoded = name.toString("utf8");
		if (decoded.includes("/") || (decoded.includes("\ufffd") && !Buffer.from(decoded).equals(name)))
			throw new Error("unrepresentable_directory_name");
		if (cursor) {
			const cookie = content.readBigInt64LE(offset + 8);
			if (cookie <= cursor.cookie) throw new Error("invalid_directory_image");
			cursor.cookie = cookie;
			content.fill(0, zero + 1, end);
		}
		const type = content[offset + 18]!;
		if (decoded !== "." && decoded !== "..") entries.push(new DirectoryTypeEntry(decoded, type, content.readBigUInt64LE(offset)));
		offset = end;
	}
	return sort ? entries.sort((a, b) => compareUtf8Names(a.name, b.name)) : entries;
}
/** Observe a directory through an independent OFD without advancing owned input access times. */
export async function readFilesystemDirectory(
	target: string,
	view?: FilesystemReadView,
): Promise<
	(FilesystemTypeEvidence & {
		readonly name: string;
	})[]
> {
	view ??= FilesystemReadView.ambient();
	const baselineEntries = view.directoryEntriesSync(target);
	if (baselineEntries) return [...baselineEntries];
	if (!nativeFilesystem) return fs.readdir(target, { withFileTypes: true });
	const raw = view.scanDirectoryEntries(target);
	let hasUnknown = false;
	for (let i = 0; i < raw.length; i++) {
		if (raw[i]!.kind === 0) {
			hasUnknown = true;
			break;
		}
	}
	if (!hasUnknown) return raw.sort((a, b) => compareUtf8Names(a.name, b.name));
	const resolved = await mapFilesystem(raw, async (entry) =>
		entry.kind === 0
			? Object.assign(await view.stat(path.join(target, entry.name)), {
					name: entry.name,
				})
			: entry,
	);
	return resolved.sort((a, b) => compareUtf8Names(a.name, b.name));
}
/** Open an independent reader on one regular inode without changing owned inputs' access times. */
export async function openFilesystemFile(
	target: string,
	verifyPath = true,
	view?: FilesystemReadView,
): Promise<{
	handle: FileHandle;
	binding: FilesystemObjectHandle | undefined;
	stat: BigIntStats;
}> {
	view ??= FilesystemReadView.ambient();
	// O_PATH pins even executable aliases without admitting I/O on a raced-in FIFO or device.
	const binding =
		process.platform === "linux" && (process.arch === "x64" || process.arch === "arm64")
			? await view.pin(target, !verifyPath)
			: undefined;
	let handle: FileHandle | undefined;
	try {
		const before = binding ? await binding.stat({ bigint: true }) : await view.stat(target, !verifyPath);
		if (!before.isFile()) throw new Error("not_regular_file");
		handle = await fs.open(
			binding ? `/proc/self/fd/${binding.fd}` : target,
			constants.O_RDONLY |
				(binding || !verifyPath ? 0 : (constants.O_NOFOLLOW ?? 0)) |
				(constants.O_NONBLOCK ?? 0) |
				(binding && before.uid === BigInt(process.getuid!()) ? constants.O_NOATIME : 0),
		);
		if (!sameFilesystemIdentity(before, view.projectStat(await handle.stat({ bigint: true }), target)))
			throw new FilesystemCaptureChangedError("file_changed_during_capture");
		return { handle, binding, stat: before };
	} catch (error) {
		try {
			await handle?.close();
		} finally {
			await binding?.close();
		}
		throw error;
	}
}
function pinnedCanonicalPathLinux(fd: number): string | undefined {
	if (process.platform !== "linux") return undefined;
	try {
		const resolved = readlinkSync(`/proc/self/fd/${fd}`);
		return resolved && !resolved.endsWith(" (deleted)") ? resolved : undefined;
	} catch {
		return undefined;
	}
}
function verifyPinnedPathLinux(target: string): { readonly stat: BigIntStats; readonly resolvedPath: string } | undefined {
	if (process.platform !== "linux") return undefined;
	let fd: number | undefined;
	try {
		fd = openSync(target, 0x200000 | constants.O_NOFOLLOW);
		const resolvedPath = pinnedCanonicalPathLinux(fd);
		if (!resolvedPath) return undefined;
		return { stat: fstatSync(fd, { bigint: true }), resolvedPath };
	} finally {
		if (fd !== undefined) closeSync(fd);
	}
}
/** Pin and hash one file, verifying its final identity before cache publication or transfer. */
export async function captureStableFile(
	target: string,
	maxBytes = Number.POSITIVE_INFINITY,
	retainContent = false,
	observed?: Partial<Pick<StableFilesystemCapture, "stat" | "realPath">> & {
		readonly digest?: false;
		readonly verifyPath?: boolean;
		readonly view?: FilesystemReadView;
		readonly onChunk?: (bytes: Buffer) => Promise<void>;
		readonly recordTiming?: boolean;
	},
	signal?: AbortSignal,
): Promise<StableFilesystemCapture> {
	const view = observed?.view ?? FilesystemReadView.ambient();
	if (retainContent && observed?.onChunk) throw new Error("content capture requires one storage strategy");
	signal?.throwIfAborted();
	const takenAtMs = Date.now();
	const verifyPath = observed?.verifyPath !== false;
	if (!observed?.onChunk && !observed?.recordTiming && observed?.digest !== false) {
		const fromBase = await view.readBaselineFile(target, maxBytes, retainContent, verifyPath, observed?.stat, signal);
		if (fromBase) return fromBase;
	}
	const syncMaxBytes = BigInt(speculativeConfig().filesystem.chunkBytes);
	const prepareCapture = async (before: BigIntStats, binding: FilesystemObjectHandle | undefined) => {
		if (observed?.stat && !sameFilesystemIdentity(observed.stat, before))
			throw new FilesystemCaptureChangedError("file_changed_during_capture");
		if (Number.isFinite(maxBytes) && before.size > BigInt(Math.floor(maxBytes)))
			throw new Error(`file_too_large:${before.size}`);
		return verifyPath
			? (observed?.realPath ?? (binding ? pinnedCanonicalPathLinux(binding.fd) : undefined) ?? (await view.realpath(target)))
			: target;
	};
	const finalizeCapture = async (
		before: BigIntStats,
		after: BigIntStats,
		bytesRead: number,
		beforePath: string,
		hashHex: string,
		startedAt: number,
		endedAt: number,
		content: Buffer | undefined,
		syncChunk?: Buffer,
	): Promise<StableFilesystemCapture> => {
		signal?.throwIfAborted();
		if (bytesRead !== Number(before.size) || !sameFilesystemIdentity(before, after))
			throw new FilesystemCaptureChangedError("file_changed_during_capture");
		if (syncChunk && observed?.onChunk && bytesRead > 0) await observed.onChunk(syncChunk);
		if (verifyPath) {
			const { stat: pathStat, resolvedPath } = view.isNativeFastStat
				? await view.statWithPath(target, false)
				: (verifyPinnedPathLinux(target) ?? { stat: await view.stat(target), resolvedPath: undefined });
			const afterPath = resolvedPath ?? (await view.realpath(target));
			if (beforePath !== afterPath || !sameFilesystemIdentity(after, pathStat))
				throw new FilesystemCaptureChangedError("file_changed_during_capture");
		}
		const computation = new TimelineInterval(startedAt, endedAt);
		const result = {
			hash: hashHex,
			bytesRead,
			stat: after,
			...(content ? { content } : {}),
			realPath: beforePath,
			computation: observed?.recordTiming ? TimelineInterval.own(computation) : computation,
		};
		if (observed?.digest !== false && !(after instanceof NativeBigIntStats && after.unsettledFrozen))
			rememberCapture(result, takenAtMs);
		return result;
	};
	if (
		view.hasNativeOpen &&
		process.platform === "linux" &&
		(process.arch === "x64" || process.arch === "arm64") &&
		(!observed?.stat || (observed.stat.isFile() && observed.stat.size <= syncMaxBytes))
	) {
		let binding: FilesystemObjectHandle | undefined = await view.pin(target, !verifyPath);
		let dataFd: number | undefined;
		try {
			const before = fstatSync(binding.fd, { bigint: true });
			if (!before.isFile()) throw new Error("not_regular_file");
			if (before.size <= syncMaxBytes) {
				const beforePath = await prepareCapture(before, binding);
				const expectedSize = Number(before.size);
				const flags =
					constants.O_RDONLY |
					(constants.O_NONBLOCK ?? 0) |
					(before.uid === BigInt(process.getuid!()) ? constants.O_NOATIME : 0);
				const syncStartedAt = performance.now();
				dataFd = openSync(`/proc/self/fd/${binding.fd}`, flags);
				if (!sameFilesystemIdentity(before, fstatSync(dataFd, { bigint: true })))
					throw new FilesystemCaptureChangedError("file_changed_during_capture");
				const buf = Buffer.allocUnsafe(expectedSize + 1);
				let bytesRead = 0;
				for (;;) {
					const n = readSync(dataFd, buf, bytesRead, buf.length - bytesRead, null);
					if (n === 0) break;
					bytesRead += n;
					if (bytesRead > maxBytes) throw new Error(`file_too_large:${bytesRead}`);
					if (bytesRead > expectedSize)
						throw new FilesystemCaptureChangedError("file_changed_during_capture");
				}
				const after = fstatSync(dataFd, { bigint: true });
				closeSync(dataFd);
				dataFd = undefined;
				const payload = buf.subarray(0, bytesRead);
				const hashHex = observed?.digest !== false ? createHash("sha256").update(payload).digest("hex") : "";
				return await finalizeCapture(
					before, after, bytesRead, beforePath, hashHex, syncStartedAt, performance.now(),
					retainContent ? payload : undefined, payload,
				);
			}
		} catch (error) {
			signal?.throwIfAborted();
			throw error;
		} finally {
			if (dataFd !== undefined) closeSync(dataFd);
			await binding?.close();
		}
	}
	let { handle, binding, stat: before } = await openFilesystemFile(target, verifyPath, view);
	try {
		const beforePath = await prepareCapture(before, binding);
		// Another pending read may precede a same-tick rewrite; read under this identity.
		const hash = observed?.digest !== false ? createHash("sha256") : undefined;
		const content = retainContent ? Buffer.allocUnsafe(Number(before.size)) : undefined;
		const buffer = Buffer.allocUnsafe(
			content ? 1 : Math.max(1, Math.min(Number(before.size), speculativeConfig().filesystem.chunkBytes)),
		);
		const readStartedAt = performance.now();
		let bytesRead = 0;
		for (;;) {
			signal?.throwIfAborted();
			const chunk = content && bytesRead < content.length ? content.subarray(bytesRead) : buffer;
			const { bytesRead: size } = await handle.read(chunk);
			if (size === 0) break;
			bytesRead += size;
			if (bytesRead > maxBytes) throw new Error(`file_too_large:${bytesRead}`);
			if (bytesRead > Number(before.size))
				throw new FilesystemCaptureChangedError("file_changed_during_capture");
			hash?.update(chunk.subarray(0, size));
			if (observed?.onChunk) await observed.onChunk(chunk.subarray(0, size));
		}
		const hashHex = hash?.digest("hex") ?? "";
		const readEndedAt = performance.now();
		const after = view.projectStat(await handle.stat({ bigint: true }), target);
		return await finalizeCapture(before, after, bytesRead, beforePath, hashHex, readStartedAt, readEndedAt, content);
	} catch (error) {
		signal?.throwIfAborted();
		throw error;
	} finally {
		try {
			await handle.close();
		} finally {
			await binding?.close();
		}
	}
}
/** Observe children inside the same directory capture. I/O admission never spans the child traversal. */
export async function captureFilesystemDirectory<Value = undefined>(
	target: string,
	options: {
		readonly view?: FilesystemReadView;
		readonly stat?: BigIntStats;
		readonly io?: <Result>(read: () => Promise<Result>) => Promise<Result>;
		readonly recordTiming?: boolean;
		readonly visit?: (
			entries: readonly (FilesystemTypeEvidence & {
				readonly name: string;
			})[],
		) => Promise<Value>;
	} = {},
) {
	return withFilesystemReadView(options.view, async (view) => {
		const io = options.io ?? (<Result>(read: () => Promise<Result>) => read());
		const before = options.stat ?? (await io(() => view.stat(target)));
		if (!before.isDirectory()) throw new Error("not_directory");
		if (!options.visit) {
			const cached = cachedDirectoryEntries(before, target);
			if (cached) {
				const now = options.recordTiming ? performance.now() : 0;
				return {
					info: before,
					entries: cached,
					computation: options.recordTiming ? TimelineInterval.own(new TimelineInterval(now, now)) : new TimelineInterval(0, 0),
					value: undefined as Value,
				};
			}
		}
		const takenAtMs = Date.now();
		const { entries, computation } = await io(async () => {
			const startedAt = options.recordTiming ? performance.now() : 0;
			const listed = await readFilesystemDirectory(target, view);
			return {
				entries: listed,
				computation: options.recordTiming
					? TimelineInterval.own(new TimelineInterval(startedAt, performance.now()))
					: new TimelineInterval(0, 0),
			};
		});
		const identity = (
			entry: FilesystemTypeEvidence & {
				readonly name: string;
			},
		) => `${filesystemEntryType(entry)}\0${entry.name}`;
		const image = entries.map(identity);
		const value = await options.visit?.(entries);
		const afterEntries = await io(() => readFilesystemDirectory(target, view));
		const info = await io(() => view.stat(target));
		if (
			!info.isDirectory() ||
			!sameFilesystemIdentity(before, info) ||
			image.length !== afterEntries.length ||
			image.some((entry, index) => {
				const before = entries[index]!, after = afterEntries[index]!;
				return entry !== identity(after) ||
					(before instanceof DirectoryTypeEntry && after instanceof DirectoryTypeEntry && before.inode !== after.inode);
			})
		) {
			const reason = !info.isDirectory()
				? "not_directory"
				: !sameFilesystemIdentity(before, info)
					? "stat"
					: "entries";
			throw new FilesystemCaptureChangedError(`directory_changed_during_capture:${target}:${reason}`);
		}
		rememberDirectoryEntries(info, entries, takenAtMs);
		return { info, entries, computation, value };
	});
}
/** Own a directory listing or link target together with its stable entry identity. */
export async function captureFilesystemEntry(
	target: string,
	read?: "directory" | "identity",
	view?: FilesystemReadView,
	recordTiming = false,
): Promise<{
	info: BigIntStats;
	link: string | undefined;
	entries: Awaited<ReturnType<typeof readFilesystemDirectory>> | undefined;
	resolvedPath?: string;
	computation: TimelineInterval;
}> {
	view ??= FilesystemReadView.ambient();
	const startedAt = recordTiming ? performance.now() : 0;
	const syncStat = view.statWithPathSync(target);
	const { stat: before, resolvedPath } = syncStat ?? (await view.statWithPath(target));
	if (read === "directory" && before.isDirectory()) {
		const { info, entries, computation } = await captureFilesystemDirectory(target, { view, stat: before, recordTiming });
		return { info, entries, link: undefined, resolvedPath, computation };
	}
	const link = before.isSymbolicLink() ? await view.readlink(target) : undefined;
	const needsRecheck = link !== undefined || (read !== undefined && before.isDirectory());
	const info = needsRecheck
		? (view.statWithPathSync(target)?.stat ?? (await view.stat(target)))
		: before;
	const endedAt = recordTiming ? performance.now() : 0;
	if (!sameFilesystemIdentity(before, info))
		throw new FilesystemCaptureChangedError(
			`${link !== undefined ? "symlink" : "directory"}_changed_during_capture`,
		);
	return {
		info,
		link,
		entries: undefined,
		resolvedPath: link === undefined ? resolvedPath : undefined,
		computation: recordTiming
			? TimelineInterval.own(new TimelineInterval(startedAt, endedAt))
			: new TimelineInterval(0, 0),
	};
}
/** Resolve link targets within the caller's view; its owner verifies the completed capture. */
export async function* walkFilesystemPath(
	target: string,
	options: {
		readonly start?: string;
		readonly followFinal?: boolean;
		readonly capture?: typeof captureFilesystemEntry;
		readonly view?: FilesystemReadView;
	} = {},
) {
	await using owned = options.view ? undefined : FilesystemReadView.ambient();
	const view = options.view ?? owned!;
	const start = options.start ?? path.parse(target).root;
	let current = start;
	let links = 0;
	const pending = target.slice(start.length).split(path.sep).filter(Boolean);
	for (;;) {
		let captured: Awaited<ReturnType<typeof captureFilesystemEntry>> | undefined;
		try {
			captured = await (options.capture ?? captureFilesystemEntry)(current, undefined, view);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
		}
		const { info, link } = captured ?? {};
		const terminal = pending.length === 0 && (link === undefined || options.followFinal === false);
		if (links && (!info || terminal)) {
			// Magic links name kernel handles; their displayed pathname need not identify that object.
			const actual = await view
				.stat(target, options.followFinal !== false)
				.catch((error: NodeJS.ErrnoException) => {
					if (error.code !== "ENOENT") throw error;
				});
			if (info ? !actual || !sameFilesystemIdentity(info, actual) : actual)
				throw new Error("filesystem_link_resolution_changed");
		}
		yield { path: current, info, link, terminal };
		if (!info || terminal) return;
		if (link !== undefined) {
			if (++links > speculativeConfig().filesystem.maxSymlinkDepth) throw new Error(`resource_symlink_cycle:${target}`);
			const root = path.parse(link).root;
			pending.unshift(...link.slice(root.length).split(path.sep));
			current = root || path.dirname(current);
			continue;
		}
		const component = pending.shift();
		if (component === undefined) return;
		if (!info.isDirectory()) throw new Error("filesystem path component is not a directory");
		current = path.resolve(current, component);
	}
}
/** Walks taken at one moment share the entries they pass: each is captured once. */
export function sharedWalk<Capture, Input = string>(
	capture: (target: Input) => Capture,
	key: (target: Input) => string = String,
) {
	const walked = new Map<string, Capture>();
	return (target: Input) => {
		const name = key(target);
		return walked.get(name) ?? walked.set(name, capture(target)).get(name)!;
	};
}
function verifyNoSymlinkEntry(resolvedRoot: string, current: string, info: BigIntStats | undefined): boolean {
	const first = current === resolvedRoot;
	if (!info) {
		if (first) throw new Error(`sandbox workspace root does not exist: ${resolvedRoot}`);
		return false;
	}
	if (first && (info.isSymbolicLink() || !info.isDirectory()))
		throw new Error("sandbox workspace root must be a real directory");
	if (info.isSymbolicLink())
		throw new Error(`sandbox path contains symlink: ${slash(path.relative(resolvedRoot, current))}`);
	if (!info.isFile() && !info.isDirectory()) throw new Error("sandbox path contains a special file");
	return true;
}
export async function assertNoSymlinkPath(
	root: string,
	target: string,
	capture?: typeof captureFilesystemEntry,
	view?: FilesystemReadView,
): Promise<string | undefined> {
	const resolvedRoot = path.resolve(root);
	const resolvedTarget = path.resolve(target);
	if (!containsFilesystemPath(resolvedRoot, resolvedTarget))
		throw new Error(`sandbox path escapes workspace: ${resolvedTarget}`);
	if (!capture && view?.isNativeFastStat) {
		const components = resolvedTarget.slice(resolvedRoot.length).split(path.sep).filter(Boolean);
		let current = resolvedRoot;
		let fellBack = false;
		for (let i = 0; i <= components.length; i++) {
			const observed = view.statIfExistsSync(current, false);
			if (!observed) {
				fellBack = true;
				break;
			}
			if (!verifyNoSymlinkEntry(resolvedRoot, current, observed.stat)) return current;
			if (i < components.length) {
				if (!observed.stat!.isDirectory()) throw new Error("filesystem path component is not a directory");
				current = path.resolve(current, components[i]!);
			}
		}
		if (!fellBack) return undefined;
	}
	for await (const entry of walkFilesystemPath(resolvedTarget, {
		start: resolvedRoot,
		...(capture ? { capture } : view ? { view } : {}),
	})) {
		if (!verifyNoSymlinkEntry(resolvedRoot, entry.path, entry.info)) return entry.path;
	}
	return undefined;
}
/** Publish an owned JSON stage without deleting the previous snapshot on failure. */
export async function writeJsonFile(
	file: string,
	value: unknown,
	space?: number,
	mode?: number,
	reservedRoot = false,
): Promise<void> {
	if (value === undefined) return fs.rm(file, { force: true });
	if (!reservedRoot) await fs.mkdir(path.dirname(file), { recursive: true });
	const temporary = `${file}.${randomUUID()}.tmp`;
	const handle = await fs.open(temporary, "wx", mode);
	try {
		try {
			await handle.writeFile(`${JSON.stringify(value, null, space)}\n`, "utf8");
		} finally {
			await handle.close();
		}
		await fs.rename(temporary, file);
	} finally {
		await fs.rm(temporary, { force: true }).catch(() => undefined);
	}
}
export interface CleanWorkspaceVersionSource {
	version(): bigint | undefined;
	changes(
		since: bigint,
		objects: readonly { readonly dev: bigint; readonly ino: bigint; readonly atime?: boolean }[],
	): { readonly version: bigint; readonly objects: ReadonlySet<string>; readonly unstable?: ReadonlySet<string> } | undefined;
}
/** Shared clean-state gate for ThinkFS (`data` + `journal`) and OverlayFS (`upper`) backed by eBPF versions and settled dir stats. */
export function createCleanWorkspaceGate(
	emptyDir: string,
	extra?: { readonly path: string; readonly verifyInitial: (stat: BigIntStats) => "ok" | "dirty" | "retry" },
) {
	let dirty = false;
	let dirState: { readonly dev: bigint; readonly ino: bigint; readonly mtimeNs: bigint; readonly ctimeNs: bigint; settled: boolean } | undefined;
	let extraState: { readonly dev: bigint; readonly ino: bigint; readonly size: bigint } | undefined;
	let cleanVersion: bigint | undefined;
	const watched = (d: { readonly dev: bigint; readonly ino: bigint }, e?: { readonly dev: bigint; readonly ino: bigint }) => [
		...(e ? [{ dev: e.dev, ino: e.ino, atime: false }] : []),
		{ dev: d.dev, ino: d.ino, atime: false },
	];
	return {
		markDirty(): void { dirty = true; cleanVersion = undefined; },
		seed(
			dStat: BigIntStats,
			eStat: { readonly dev: bigint; readonly ino: bigint; readonly size: bigint } | undefined,
			version: bigint | undefined,
			checkedAtMs: number,
		): void {
			if (dirty) return;
			dirState = { dev: dStat.dev, ino: dStat.ino, mtimeNs: dStat.mtimeNs, ctimeNs: dStat.ctimeNs, settled: settledFilesystemStat(dStat, checkedAtMs, emptyDir) };
			if (eStat) extraState = eStat;
			cleanVersion = version;
		},
		isClean(versions?: CleanWorkspaceVersionSource): boolean {
			if (dirty) return false;
			if (dirState && (!extra || extraState) && versions && cleanVersion !== undefined) {
				const ch = versions.changes(cleanVersion, watched(dirState, extraState));
				if (ch && ch.objects.size === 0 && !ch.unstable?.size) { cleanVersion = ch.version; return true; }
				if (ch && ch.objects.size > 0) { dirty = true; cleanVersion = undefined; return false; }
				cleanVersion = undefined;
			}
			try {
				const verBefore = versions?.version(), checkedAtMs = Date.now();
				if (versions && verBefore === undefined) { cleanVersion = undefined; return false; }
				let eStat: BigIntStats | undefined;
				if (extra) {
					eStat = lstatSync(extra.path, { bigint: true });
					if (!extraState) {
						const check = extra.verifyInitial(eStat);
						if (check === "dirty") { dirty = true; cleanVersion = undefined; return false; }
						if (check === "retry") return false;
					} else if (eStat.dev !== extraState.dev || eStat.ino !== extraState.ino || eStat.size !== extraState.size) {
						dirty = true;
						cleanVersion = undefined;
						return false;
					}
				}
				const dStat = lstatSync(emptyDir, { bigint: true });
				let nextDirState = dirState;
				let nextExtraState = extraState;
				let becameSettled = false;
				if (!nextDirState) {
					if (readdirSync(emptyDir).length !== 0) { dirty = true; cleanVersion = undefined; return false; }
					nextDirState = { dev: dStat.dev, ino: dStat.ino, mtimeNs: dStat.mtimeNs, ctimeNs: dStat.ctimeNs, settled: settledFilesystemStat(dStat, checkedAtMs, emptyDir) };
					if (eStat) nextExtraState = { dev: eStat.dev, ino: eStat.ino, size: eStat.size };
				} else {
					if (dStat.dev !== nextDirState.dev || dStat.ino !== nextDirState.ino || dStat.mtimeNs !== nextDirState.mtimeNs || dStat.ctimeNs !== nextDirState.ctimeNs) {
						dirty = true;
						cleanVersion = undefined;
						return false;
					}
					if (readdirSync(emptyDir).length !== 0) { dirty = true; cleanVersion = undefined; return false; }
					if (!nextDirState.settled && settledFilesystemStat(dStat, checkedAtMs, emptyDir)) becameSettled = true;
				}
				let nextVersion: bigint | undefined;
				if (versions) {
					const verified = versions.changes(verBefore!, watched(nextDirState, nextExtraState));
					if (!verified || verified.unstable?.size) { cleanVersion = undefined; return false; }
					if (verified.objects.size > 0) { dirty = true; cleanVersion = undefined; return false; }
					nextVersion = verified.version;
				}
				dirState = nextDirState;
				extraState = nextExtraState;
				if (becameSettled) dirState.settled = true;
				cleanVersion = nextVersion;
				return true;
			} catch {
				return false;
			}
		},
	};
}

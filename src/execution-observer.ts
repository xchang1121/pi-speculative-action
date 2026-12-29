import { constants as fsFlags, type BigIntStats } from "node:fs";
import { lstat } from "node:fs/promises";
import path from "node:path";
import { DEFAULT_SPECULATIVE_CONFIG, speculativeConfig } from "./config-schema.ts";
import {
	composeUnixTimestampNs,
	FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS,
	FILESYSTEM_OBSERVATION_FIELDS,
	type FilesystemObservationField,
	filesystemObservationDigest,
} from "./filesystem-evidence.ts";
import { type Sha256Digest, containsLogicalPath, createEventLoopSlice, isNormalizedAbsolutePosix, sha256Digest } from "./primitives.ts";
import { forkedProcessScheduling } from "./process-context.mjs";
import { type DependencyRole, type ProvenanceTaint } from "./provenance-certificate.ts";
// Linux new_utsname contains six 65-byte fields, including their padding.
export const UTSNAME_BYTES = 6 * 65;
import { OUTPUT_STATUS_FLAG_MASK } from "./provenance-certificate.ts";

export type ObservedProcessPath =
	/** `listed` when its entries reached the run: it read them, or a removal or rename found some. */
	| {
			readonly path: string;
			readonly role: DependencyRole;
			readonly listed?: true;
			/** False when every non-metadata observation of this path targeted the parent directory entry without following a final symlink. */
			readonly followSymlinks?: false;
			/** Uniform non-writing lookup error; the dependency walker must independently prove the failing component. */
			readonly lookupFailure?: "ENOENT" | "ENOTDIR";
	  }
	| ({
			readonly path: string;
			readonly role: "metadata";
			readonly followSymlinks: boolean;
			readonly afterWrite?: true;
	  } & StatObservation);
/** One workspace write operand with final-symlink semantics and optional kernel operation-time proof. */
export interface WorkspaceWriteOperand {
	readonly path: string;
	readonly followFinal: boolean;
	/** Kernel operation-time resolved canonical workspace path (`bpf_d_path` on this syscall), when proven. */
	readonly resolvedPath?: string;
	/** Kernel operation-time target object identity (`${stat.dev}:${stat.ino}`) on this syscall, when proven. */
	readonly targetObject?: string;
}
/** One workspace write operation with per-operand final-symlink semantics and naming-mutation role. */
export interface WorkspaceWriteRecord {
	readonly operands: readonly WorkspaceWriteOperand[];
	readonly naming?: "symlink" | "rename" | "link";
	/** True when this call removes a directory entry (`unlink*`/`rmdir`). */
	readonly unlinked?: true;
	/** True when a multi-operand `rename`/`link` had its peer operand outside the workspace roots. */
	readonly externalPeer?: true;
}
/** Unambiguous NUL-delimited dedup key for a `WorkspaceWriteRecord` preserving optional-field presence. */
export function workspaceWriteRecordKey(record: WorkspaceWriteRecord): string {
	return [
		record.naming ?? "",
		record.externalPeer ? "1" : "0",
		record.unlinked ? "1" : "0",
		...record.operands.flatMap((o) => [
			o.followFinal ? "1" : "0",
			o.path,
			o.resolvedPath === undefined ? "0" : `1${o.resolvedPath}`,
			o.targetObject === undefined ? "0" : `1${o.targetObject}`,
		]),
	].join("\0");
}
/** Single-target kernel operation-time resolution for observations of one `(raw, follow)` workspace key. */
export interface ObservedResolution {
	readonly path?: string;
	readonly object?: string;
	readonly unresolved?: true;
}
/** Merge two operation-time resolution summaries; any conflict or missing proof marks the key unresolved. */
export function mergeObservedResolution(
	prev: ObservedResolution | undefined,
	next: ObservedResolution | undefined,
): ObservedResolution | undefined {
	if (!prev) return next;
	if (!next) return prev;
	if (prev.unresolved || next.unresolved) return { unresolved: true };
	const resolvedPath =
		prev.path !== undefined && next.path !== undefined ? (prev.path === next.path ? prev.path : null) : (prev.path ?? next.path);
	const object =
		prev.object !== undefined && next.object !== undefined
			? prev.object === next.object
				? prev.object
				: null
			: (prev.object ?? next.object);
	if (resolvedPath === null || object === null) return { unresolved: true };
	return {
		...(resolvedPath !== undefined ? { path: resolvedPath } : {}),
		...(object !== undefined ? { object } : {}),
	};
}
export interface ExecutionObservation {
	readonly streamMetadataObserved?: boolean;
	/** Final O_APPEND | O_NONBLOCK status flags on [stdout, stderr] when altered during execution. */
	readonly outputStatusFlags?: readonly [number, number];
	/** True when any traced process attempted to connect to the host subcomputation channel. */
	readonly controlledSocketUsed?: boolean;
	readonly output?: readonly {
		readonly fd: 1 | 2;
		readonly data: Buffer;
	}[];
	readonly complete: boolean;
	readonly paths: readonly ObservedProcessPath[];
	readonly taints: readonly ProvenanceTaint[];
	readonly tracedProcesses: number;
	/** Every process its trace holds, a brokered run's launcher among them. */
	readonly pids?: readonly number[];
	readonly incompleteReasons: readonly string[];
	/** Conflicting observations require an enclosing transaction to prove the private object vanished. */
	readonly metadataChanges?: readonly string[];
	/** Subset of `metadataChanges` whose only observed delta was a `relatime`-armed `atime` advance. */
	readonly relatimeMetadataChanges?: readonly string[];
	/** Paths opened or executed by traced processes (`open*`/`creat`/`exec*`). */
	readonly opened?: readonly string[];
	/** Bounded diagnostic names only; never dependency evidence or a completeness condition. */
	readonly unsupportedSyscalls?: readonly string[];
	readonly unsupportedSyscallsTruncated?: true;
	/** Workspace paths, relative to it, the traced processes created, removed, renamed or opened to write. */
	readonly written?: readonly string[];
	/** Per-call workspace write operations preserving multi-operand association, follow semantics, and naming role. */
	readonly workspaceWrites?: readonly WorkspaceWriteRecord[];
	/** Transient in-memory last return wall-clock ms per raw workspace-relative path (`Infinity` when unbounded); never persisted. */
	readonly observedAt?: ReadonlyMap<string, number>;
	/** Transient in-memory kernel operation-time resolved target keyed by `${follow ? 1 : 0}\0${raw}`; never persisted. */
	readonly observedResolved?: ReadonlyMap<string, ObservedResolution>;
	/** Paths outside the workspace it wrote, which a private branch took. */
	readonly external?: readonly string[];
	/** Top-level paths proven exclusively created and removed by this execution with no prior observation. */
	readonly ephemeralAbsences?: readonly string[];
	/** Parent directories outside the workspace mutated by creating/removing/renaming children in the sandbox. */
	readonly externalWrittenParents?: readonly string[];
	/** Locks it took without waiting, or found free: each holds while no one else holds one. */
	readonly locks?: readonly {
		readonly path: string;
		readonly exclusive: boolean;
	}[];
	/** Fixed loopback/wildcard ports bound inside an isolated CLONE_NEWNET (must be free on host). */
	readonly hermeticFixedPorts?: readonly number[];
	/** True when the only `ipc` taint observed came from a transient external lock contention. */
	readonly transientIpcOnly?: true;
	/** First syscall/path that introduced an `ipc` taint (diagnostic only). */
	readonly ipcDetail?: string;
}
export interface SealedChildInterval {
	readonly start: number;
	readonly startOrder: number;
	readonly pids: readonly number[];
	readonly skipAll: boolean;
}
export interface ExecutionObservationOptions {
	/** Authenticated host subcomputation channel; its input evidence is imported by the caller. */
	readonly controlledSocket?: string;
	readonly dispatcherSocket?: string;
	readonly platformFingerprint?: string;
	readonly scheduling?: {
		readonly policy: number;
		readonly priority: number;
		readonly resetOnFork?: "unprobed";
	};
	/** A native exec boundary in this trace; the original execution owns all records. */
	readonly execution?: {
		readonly pid: number;
		readonly start: number;
	};
	readonly captureOutput?: true;
	/** Original output OFDs stay in the domain; their observed status must end as it began. */
	readonly outputFlags?: readonly [number, number];
	/** Exact root launch alias; the prototype separately binds the installed executable bytes. */
	readonly launchPath?: string;
	/** Writes owned by a brokered launcher and its descendants: relative workspace names or absolute external paths. */
	readonly brokeredWrites?: (pid: number) => readonly string[] | undefined;
	/** Already-sealed descendant intervals whose read evidence (or entire subtree when effect/output-isolated) is imported directly. */
	readonly sealedChildren?: ReadonlyMap<number, SealedChildInterval>;
	/** The session's private branch, where a descriptor on a copy shows the copy: it stands for the host path it shadows. */
	readonly privateUpper?: string;
	/**
	 * Workspace roots whose driver-specific unsupported errors must invalidate adoption. This keeps
	 * a COW substrate from changing a command result when the Actor filesystem supports the syscall.
	 */
	readonly guardFilesystemSemanticsWithin?: readonly string[];
	/** Subtrees mounted as isolated private overlays inside a guarded root: mutations route to `external`, not workspace `written`. */
	readonly externalRoots?: readonly string[];
	/** The capture sockets serving the traced command's output (`socket:[inode]`): naming them reveals no outside peer. */
	readonly outputEndpoints?: readonly string[];
	/** Paths proven to be exclusively created and removed within this execution with zero net host effect. */
	readonly ephemeralPaths?: ReadonlySet<string>;
	/** True when the execution runs inside a private CLONE_NEWNET with only isolated loopback (lo) up. */
	readonly hermeticNetwork?: boolean;
	/** Preselected subtree view for the exact same drained sealing boundary and execution root. */
	readonly subtree?: ExecutionSubtreeSelection;
}
// Linux x86-64 syscall numbers carried by the collector ABI.
// Each row starts at its first Linux x86-64 syscall number. Gaps have no entry.
const syscallNames: Readonly<Record<number, string>> = Object.fromEntries(
	`0 read write open close stat fstat lstat
8 lseek mmap mprotect
16 ioctl pread64 pwrite64 readv writev access pipe
26 msync
28 madvise shmget shmat shmctl dup dup2
39 getpid sendfile socket connect accept sendto recvfrom sendmsg recvmsg
48 shutdown bind listen getsockname getpeername socketpair setsockopt getsockopt
56 clone fork vfork execve
61 wait4 kill uname
64 semget semop semctl shmdt msgget msgsnd msgrcv msgctl fcntl flock fsync fdatasync
76 truncate ftruncate getdents
80 chdir fchdir rename mkdir rmdir creat link unlink symlink readlink chmod
91 fchmod chown fchown lchown
97 getrlimit getrusage sysinfo
101 ptrace
105 setuid setgid
110 getppid getpgrp
113 setreuid setregid
116 setgroups setresuid
119 setresgid
121 getpgid setfsuid setfsgid getsid capget capset
132 utime mknod
135 personality
137 statfs fstatfs
143 sched_getparam
145 sched_getscheduler
155 pivot_root
157 prctl
160 setrlimit chroot
163 acct
165 mount umount2 swapon swapoff reboot sethostname setdomainname
175 init_module delete_module
179 quotactl
186 gettid
188 setxattr lsetxattr fsetxattr getxattr lgetxattr fgetxattr listxattr
195 llistxattr flistxattr removexattr lremovexattr fremovexattr tkill
202 futex
204 sched_getaffinity
206 io_setup
209 io_submit
212 lookup_dcookie
217 getdents64
220 semtimedop fadvise64
234 tgkill utimes
240 mq_open
242 mq_timedsend mq_timedreceive
246 kexec_load waitid
248 add_key request_key keyctl
257 openat mkdirat mknodat fchownat futimesat newfstatat unlinkat renameat linkat
266 symlinkat readlinkat fchmodat faccessat
272 unshare
275 splice tee
278 vmsplice
280 utimensat
285 fallocate
288 accept4
292 dup3 pipe2
295 preadv pwritev
298 perf_event_open recvmmsg
302 prlimit64 name_to_handle_at open_by_handle_at
307 sendmmsg setns
310 process_vm_readv process_vm_writev
313 finit_module
316 renameat2 seccomp
321 bpf execveat userfaultfd
326 copy_file_range
327 preadv2 pwritev2 pkey_mprotect
332 statx
424 pidfd_send_signal io_uring_setup io_uring_enter io_uring_register open_tree
429 move_mount fsopen fsconfig fsmount fspick pidfd_open clone3 close_range
437 openat2 pidfd_getfd faccessat2
442 mount_setattr
452 fchmodat2`
		.split("\n")
		.flatMap((row) => {
			const [first, ...names] = row.split(" ");
			return names.map((name, i) => [Number(first) + i, name]);
		}),
);

interface FileIdentity {
	inode: bigint;
	device: number;
	mode: number;
	flags: number;
}
function identity(data: Buffer, offset: number): FileIdentity | undefined {
	const inode = data.readBigUInt64LE(offset);
	if (!inode) return;
	return {
		inode,
		device: data.readUInt32LE(offset + 8),
		mode: data.readUInt16LE(offset + 12),
		flags: data.readUInt32LE(offset + 16),
	};
}
function objectKey(file?: FileIdentity) {
	return file && file.device + ":" + file.inode;
}
/** A descriptor may refer to an unnamed open instead of a path. */
class FileBindings extends Map<string, string | FileIdentity | undefined> {
	private readonly directories = new Set<string>();
	readonly created = new Set<string>();
	observe(record: BinaryRecord, resolve?: (key: string) => string | undefined) {
		const { name, args, paths, file, unnamed } = record;
		if (name === "mkdir" || name === "mkdirat") {
			for (const target of paths ?? []) this.directories.add(target);
		} else if (name === "rmdir" || (name === "unlinkat" && (Number(args[2] ?? 0n) & LINUX_AT_REMOVEDIR) !== 0)) {
			for (const target of paths ?? []) this.directories.delete(target);
		} else if (isOpen(name) && file) {
			const key = objectKey(file)!;
			const target = paths?.[0];
			this.set(key, unnamed ?? resolve?.(key) ?? target);
			if (unnamed) this.created.delete(key);
			if (!target || unnamed) return;
			const flags = openFlagsOf(record);
			if ((flags & LINUX_O_CREAT_EXCL) === LINUX_O_CREAT_EXCL ||
				((name === "creat" || (flags & LINUX_O_CREAT) !== 0) && this.directories.has(path.posix.dirname(target))))
				this.created.add(key);
		}
	}
	path(file?: FileIdentity) {
		const value = this.get(objectKey(file) ?? "");
		return typeof value === "string" ? value : undefined;
	}
}
function endpoint(file?: FileIdentity) {
	const type = file && file.mode & 0xf000;
	if (type === 0x1000 || type === 0xc000)
		return (type === 0x1000 ? "pipe" : "socket") + ":[" + file!.inode + "]";
}
type BinaryRecord = {
	pid: number;
	at: number;
	endAt?: number;
	start: number;
	order: number;
	name: string;
	args: readonly bigint[];
	layout: number;
	operands: (string | undefined)[];
	anchors: readonly (FileIdentity | undefined)[];
	resolved: { path?: string; file?: FileIdentity }[];
	result?: number;
	file?: FileIdentity;
	second?: FileIdentity;
	lock?: number;
	/** Undefined until interpreted, null when no pathname could be resolved. */
	paths?: string[] | null;
	child?: number;
	childTgid?: number;
	parentTgid?: number;
	sharedFiles?: boolean;
	sharedFS?: boolean;
	previous?: number;
	image?: string;
	socket?: string;
	addressFamily?: number;
	socketPort?: number;
	socketLoopback?: boolean;
	socketWildcard?: boolean;
	boundPort?: number;
	output?: Buffer[];
	stat?: StatObservation;
	nullDevice?: boolean;
	capabilityTarget?: number;
	statusFlags?: number;
	pathErrors?: number;
	incomplete?: string;
	pending?: boolean;
	returned?: boolean;
	descriptorPath?: string;
	unsupported?: { name?: string };
	utsFingerprint?: Sha256Digest;
	beforeExec?: BinaryRecord;
	exec?: boolean;
	/** Identity of the creating open, distinct even across inode reuse. */
	unnamed?: FileIdentity;
	tracedWrite?: TracedWrite;
	unsafeRecord?: true;
	blockingTaint?: readonly [ProvenanceTaint, string];
	lockConflict?: LiveLockConflict;
};
type StatObservation = {
	readonly digest: Sha256Digest;
	readonly fields?: readonly FilesystemObservationField[];
	readonly atimeNs?: bigint;
	readonly nonAtimeDigest?: Sha256Digest;
	readonly relatimeArmed?: boolean;
};
const RELATIME_DAY_NS = 86_400_000_000_000n;
const ATIME_FIELD_INDEX = FILESYSTEM_OBSERVATION_FIELDS.indexOf("atimeNs");
const ATIME_FIELD_BIT = 1 << ATIME_FIELD_INDEX;
const FULL_FIELDS_MASK = (1 << FILESYSTEM_OBSERVATION_FIELDS.length) - 1;
const FULL_NON_ATIME_MASK = FULL_FIELDS_MASK & ~ATIME_FIELD_BIT;

class LazyStatObservation implements StatObservation {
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
	readonly fieldsMask: number;
	readonly fullFields: readonly FilesystemObservationField[];
	readonly nonAtimeFields: readonly FilesystemObservationField[] | undefined;
	readonly fields: readonly FilesystemObservationField[] | undefined;
	readonly relatimeArmed: boolean | undefined;
	private cachedDigest: Sha256Digest | undefined;
	private cachedNonAtimeDigest: Sha256Digest | undefined;

	constructor(bytes: Buffer, extended: boolean) {
		let sel: StatxFieldSelection;
		if (extended) {
			this.dev = linuxDevice(BigInt(bytes.readUInt32LE(136)), BigInt(bytes.readUInt32LE(140)));
			this.ino = bytes.readBigUInt64LE(32);
			this.mode = BigInt(bytes.readUInt16LE(28));
			this.nlink = BigInt(bytes.readUInt32LE(16));
			this.uid = BigInt(bytes.readUInt32LE(20));
			this.gid = BigInt(bytes.readUInt32LE(24));
			this.rdev = linuxDevice(BigInt(bytes.readUInt32LE(128)), BigInt(bytes.readUInt32LE(132)));
			this.size = bytes.readBigUInt64LE(40);
			this.blksize = BigInt(bytes.readUInt32LE(4));
			this.blocks = bytes.readBigUInt64LE(48);
			this.atimeNs = composeUnixTimestampNs(bytes.readBigInt64LE(64), bytes.readUInt32LE(72));
			this.mtimeNs = composeUnixTimestampNs(bytes.readBigInt64LE(112), bytes.readUInt32LE(120));
			this.ctimeNs = composeUnixTimestampNs(bytes.readBigInt64LE(96), bytes.readUInt32LE(104));
			sel = statxFieldSelection(bytes.readUInt32LE(0));
		} else {
			this.dev = bytes.readBigUInt64LE(0);
			this.ino = bytes.readBigUInt64LE(8);
			this.mode = BigInt(bytes.readUInt32LE(24));
			this.nlink = bytes.readBigUInt64LE(16);
			this.uid = BigInt(bytes.readUInt32LE(28));
			this.gid = BigInt(bytes.readUInt32LE(32));
			this.rdev = bytes.readBigUInt64LE(40);
			this.size = bytes.readBigInt64LE(48);
			this.blksize = bytes.readBigInt64LE(56);
			this.blocks = bytes.readBigInt64LE(64);
			this.atimeNs = composeUnixTimestampNs(bytes.readBigInt64LE(72), bytes.readBigUInt64LE(80));
			this.mtimeNs = composeUnixTimestampNs(bytes.readBigInt64LE(88), bytes.readBigUInt64LE(96));
			this.ctimeNs = composeUnixTimestampNs(bytes.readBigInt64LE(104), bytes.readBigUInt64LE(112));
			sel = FULL_STAT_SELECTION;
		}
		this.fieldsMask = sel.fieldsMask;
		this.fullFields = sel.fields;
		this.nonAtimeFields = sel.nonAtimeFields;
		this.fields = sel.fields.length < FILESYSTEM_OBSERVATION_FIELDS.length ? sel.fields : undefined;
		this.relatimeArmed = sel.nonAtimeFields ? this.atimeNs <= this.mtimeNs || this.atimeNs <= this.ctimeNs : undefined;
		this.cachedDigest = undefined;
		this.cachedNonAtimeDigest = undefined;
	}

	get digest(): Sha256Digest {
		return (this.cachedDigest ??= filesystemObservationDigest(this, this.fullFields));
	}

	get nonAtimeDigest(): Sha256Digest | undefined {
		if (!this.nonAtimeFields) return undefined;
		return (this.cachedNonAtimeDigest ??= filesystemObservationDigest(this, this.nonAtimeFields));
	}

	sameNonAtime(other: LazyStatObservation): boolean {
		const mask = this.fieldsMask & ~ATIME_FIELD_BIT;
		if (mask !== (other.fieldsMask & ~ATIME_FIELD_BIT)) return false;
		if (mask === FULL_NON_ATIME_MASK) {
			return (
				this.dev === other.dev && this.ino === other.ino && this.mode === other.mode &&
				this.nlink === other.nlink && this.uid === other.uid && this.gid === other.gid &&
				this.rdev === other.rdev && this.size === other.size && this.blksize === other.blksize &&
				this.blocks === other.blocks && this.mtimeNs === other.mtimeNs && this.ctimeNs === other.ctimeNs
			);
		}
		for (let i = 0; i < this.fullFields.length; i++) {
			const field = this.fullFields[i]!;
			if (field === "atimeNs") continue;
			if (this[field] !== other[field]) return false;
		}
		return true;
	}

	equals(other: LazyStatObservation): boolean {
		if (this.fieldsMask !== other.fieldsMask) return false;
		if ((this.fieldsMask & ATIME_FIELD_BIT) !== 0 && this.atimeNs !== other.atimeNs) return false;
		return this.sameNonAtime(other);
	}
}

function statAtimeNs(stat: StatObservation): bigint | undefined {
	return stat instanceof LazyStatObservation ? (stat.nonAtimeFields ? stat.atimeNs : undefined) : stat.atimeNs;
}
function statHasNonAtime(stat: StatObservation): boolean {
	return stat instanceof LazyStatObservation ? stat.nonAtimeFields !== undefined : stat.nonAtimeDigest !== undefined;
}
function statEquals(left: StatObservation, right: StatObservation): boolean {
	if (left === right) return true;
	if (left instanceof LazyStatObservation && right instanceof LazyStatObservation) return left.equals(right);
	return left.digest === right.digest;
}
function statSameNonAtime(left: StatObservation, right: StatObservation): boolean {
	if (left instanceof LazyStatObservation && right instanceof LazyStatObservation)
		return left.nonAtimeFields !== undefined && right.nonAtimeFields !== undefined && left.sameNonAtime(right);
	return left.nonAtimeDigest !== undefined && left.nonAtimeDigest === right.nonAtimeDigest;
}
function statSelfRelatime(
	before: StatObservation,
	after: StatObservation,
	selfOpened: boolean,
	beforeAtimeOverride?: bigint,
): boolean {
	if (before instanceof LazyStatObservation && after instanceof LazyStatObservation) {
		if (!before.nonAtimeFields || !after.nonAtimeFields) return false;
		const beforeAtime = beforeAtimeOverride ?? before.atimeNs;
		const afterAtime = after.atimeNs;
		return (
			afterAtime > beforeAtime &&
			(selfOpened || afterAtime - beforeAtime >= RELATIME_DAY_NS) &&
			before.sameNonAtime(after)
		);
	}
	return isSelfRelatimeAdvance(
		beforeAtimeOverride !== undefined ? { atimeNs: beforeAtimeOverride, nonAtimeDigest: before.nonAtimeDigest } : before,
		after,
		selfOpened,
	);
}

class LiveStatEntry implements LiveStatObservation {
	readonly stat: StatObservation;
	readonly target: string;
	readonly follow: boolean;
	readonly mutated: true | undefined;

	constructor(stat: StatObservation, target: string, follow: boolean, mutated: true | undefined) {
		this.stat = stat;
		this.target = target;
		this.follow = follow;
		this.mutated = mutated;
	}

	get digest(): Sha256Digest { return this.stat.digest; }
	get fields(): readonly FilesystemObservationField[] | undefined { return this.stat.fields; }
	get atimeNs(): bigint | undefined { return statAtimeNs(this.stat); }
	get nonAtimeDigest(): Sha256Digest | undefined { return this.stat.nonAtimeDigest; }
	get relatimeArmed(): boolean | undefined { return this.stat.relatimeArmed; }
}

class ObservedMetadataEntry {
	readonly path: string;
	readonly role = "metadata" as const;
	readonly followSymlinks: boolean;
	readonly afterWrite: true | undefined;
	readonly stat: StatObservation;
	relatimeArmed: boolean | undefined;
	stripped: boolean;
	overrideAtimeNs: bigint | undefined;

	constructor(
		targetPath: string,
		followSymlinks: boolean,
		stat: StatObservation,
		relatimeArmed: boolean | undefined,
		afterWrite: true | undefined,
		stripped: boolean,
		overrideAtimeNs: bigint | undefined,
	) {
		this.path = targetPath;
		this.followSymlinks = followSymlinks;
		this.afterWrite = afterWrite;
		this.stat = stat;
		this.relatimeArmed = relatimeArmed;
		this.stripped = stripped;
		this.overrideAtimeNs = overrideAtimeNs;
	}

	get fields(): readonly FilesystemObservationField[] | undefined {
		if (this.stripped) {
			return this.stat instanceof LazyStatObservation
				? this.stat.nonAtimeFields
				: (this.stat.fields ?? FILESYSTEM_OBSERVATION_FIELDS).filter((f) => f !== "atimeNs");
		}
		return this.stat.fields;
	}

	get digest(): Sha256Digest {
		return this.stripped ? this.stat.nonAtimeDigest! : this.stat.digest;
	}

	get atimeNs(): bigint | undefined {
		return this.stripped ? this.overrideAtimeNs : statAtimeNs(this.stat);
	}

	get nonAtimeDigest(): Sha256Digest | undefined {
		return this.stat.nonAtimeDigest;
	}
}

export function isSelfRelatimeAdvance(
	before: Pick<StatObservation, "atimeNs" | "nonAtimeDigest">,
	after: Pick<StatObservation, "atimeNs" | "nonAtimeDigest">,
	selfOpened: boolean,
): boolean {
	return (
		before.nonAtimeDigest !== undefined &&
		before.nonAtimeDigest === after.nonAtimeDigest &&
		before.atimeNs !== undefined &&
		after.atimeNs !== undefined &&
		after.atimeNs > before.atimeNs &&
		// Linux fs/inode.c relatime_need_update(): updates atime if atime <= mtime/ctime (selfOpened) or >= 24h old.
		(selfOpened || after.atimeNs - before.atimeNs >= RELATIME_DAY_NS)
	);
}
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
function tryPathname(bytes: Buffer): string | undefined {
	const trimmed = bytes.at(-1) === 0 ? bytes.subarray(0, -1) : bytes;
	if (trimmed.includes(0)) throw new Error("invalid execution pathname");
	try {
		return decoder.decode(trimmed);
	} catch {
		return undefined;
	}
}
function classifyInetAddress(body: Buffer, family: number): {
	readonly port: number;
	readonly loopback: boolean;
	readonly wildcard: boolean;
} | undefined {
	if (family === 2 && body.length >= 8) {
		return {
			port: body.readUInt16BE(2),
			loopback: body[4] === 127,
			wildcard: body[4] === 0 && body[5] === 0 && body[6] === 0 && body[7] === 0,
		};
	}
	if (family === 10 && body.length >= 24) {
		let allZero = true;
		let zeroPrefix15 = true;
		let v4MappedPrefix = true;
		for (let i = 0; i < 16; i++) {
			const b = body[8 + i]!;
			if (b !== 0) allZero = false;
			if (i < 15 && b !== 0) zeroPrefix15 = false;
			if (i < 10 && b !== 0) v4MappedPrefix = false;
		}
		const isV6Loopback = zeroPrefix15 && body[23] === 1;
		const isV4MappedLoopback = v4MappedPrefix && body[18] === 0xff && body[19] === 0xff && body[20] === 127;
		return {
			port: body.readUInt16BE(2),
			loopback: isV6Loopback || isV4MappedLoopback,
			wildcard: allZero,
		};
	}
	return undefined;
}
class HermeticNetworkTracker {
	readonly boundPorts = new Set<number>();
	readonly fixedPorts = new Set<number>();
	readonly boundUnixSockets = new Set<string>();
	readonly listeners = new Set<string>();
	/** Classify bind/listen/accept/connect inside a private CLONE_NEWNS + CLONE_NEWNET sandbox. */
	classify(record: BinaryRecord, privateChannels: Set<string>): "hermetic" | "network" {
		const { name, result } = record;
		const ok = result !== undefined && result >= 0;
		const ep = endpoint(record.anchors[0]);
		const af = record.addressFamily;
		if (name === "bind") {
			if (af === 1 && record.socket) {
				if (ok) {
					this.boundUnixSockets.add(record.socket);
					if (ep) {
						this.listeners.add(ep);
						privateChannels.add(ep);
					}
					return "hermetic";
				}
				if (result === -2 || result === -20) return "hermetic";
			}
			if ((af === 2 || af === 10) && (record.socketLoopback || record.socketWildcard)) {
				if (ok) {
					const assigned = record.boundPort || record.socketPort || 0;
					if (assigned > 0) this.boundPorts.add(assigned);
					if (record.socketPort && record.socketPort > 0) this.fixedPorts.add(record.socketPort);
					if (ep) {
						this.listeners.add(ep);
						privateChannels.add(ep);
					}
					return "hermetic";
				}
				if (result === -98 && record.socketPort && this.boundPorts.has(record.socketPort)) return "hermetic";
			}
			return "network";
		}
		if (name === "listen") {
			return ok && ep && this.listeners.has(ep) ? "hermetic" : "network";
		}
		if (name === "accept" || name === "accept4") {
			if (ep && this.listeners.has(ep)) {
				if (ok) {
					const accepted = endpoint(record.file);
					if (accepted) privateChannels.add(accepted);
					return "hermetic";
				}
				if (result === -11) return "hermetic";
			}
			return "network";
		}
		if (name === "connect") {
			if (af === 1 && record.socket && this.boundUnixSockets.has(record.socket) && (ok || result === -115)) {
				if (ep) privateChannels.add(ep);
				return "hermetic";
			}
			if (
				(af === 2 || af === 10) &&
				record.socketLoopback &&
				record.socketPort &&
				this.boundPorts.has(record.socketPort) &&
				(ok || result === -115)
			) {
				if (ep) privateChannels.add(ep);
				return "hermetic";
			}
			return "network";
		}
		return "network";
	}
}
function isStat(name: string) {
	return name === "stat" || name === "lstat" || name === "fstat" || name === "newfstatat" || name === "statx";
}
function isOpen(name: string) {
	return name === "open" || name === "openat" || name === "openat2" || name === "creat";
}
function isExec(name: string) {
	return name === "execve" || name === "execveat";
}
function physicalName(value: string, upper?: string) {
	return upper && value.startsWith(upper + "/") ? value.slice(upper.length) : value;
}
function appendGrouped<K, V>(map: Map<K, V[]>, key: K, value: V) {
	const values = map.get(key);
	if (values) values.push(value);
	else map.set(key, [value]);
}
// The kernel envelope contains five u64 fields followed by size and error.
const FRAME_HEADER_BYTES = 48;
const FRAME_ALIGNMENT = BigUint64Array.BYTES_PER_ELEMENT;
const EMPTY_ARGS: readonly bigint[] = Object.freeze([]);
const EMPTY_ANCHORS: readonly (FileIdentity | undefined)[] = Object.freeze([]);
const EMPTY_OPERANDS = Object.freeze([]) as unknown as (string | undefined)[];
const EMPTY_RESOLVED = Object.freeze([]) as unknown as { path: string; file?: FileIdentity }[];
const LINK_QUERY_CALLS = new Set(["readlink", "readlinkat", "access", "faccessat", "faccessat2"]);
const STAT_QUERY_CALLS = new Set(["stat", "lstat", "fstat", "newfstatat", "statx"]);
const DATA_ONLY_WRITES = new Set([
	"truncate",
	"ftruncate",
	"utime",
	"utimes",
	"utimensat",
	"futimesat",
	"descriptor_write",
	"write",
	"writev",
	"pwrite64",
	"pwritev",
	"pwritev2",
	"fallocate",
	"sendfile",
	"copy_file_range",
	"splice",
	"tee",
	"mmap",
]);
const METADATA_MUTATORS = new Set(["setxattr", "lsetxattr", "fsetxattr", "removexattr", "lremovexattr", "fremovexattr"]);
let liveTraceRecords = 0;
const traceRecordFinalizer = new FinalizationRegistry<{ count: number }>((token) => {
	if (token.count) {
		liveTraceRecords = Math.max(0, liveTraceRecords - token.count);
		token.count = 0;
	}
});
export function executionRecords(read: () => Iterable<Buffer>, privateUpper?: string) {
	const journal: BinaryRecord[] = [];
	const accounting = { count: 0 };
	const releaseAccounting = () => {
		if (accounting.count) {
			liveTraceRecords = Math.max(0, liveTraceRecords - accounting.count);
			accounting.count = 0;
		}
	};
	const unsupportedCalls = new Map<bigint, { name?: string }>();
	const calls = new Map<bigint, BinaryRecord>();
	const retired = new Map<bigint, BinaryRecord>();
	const lastDedupIdByPid = new Map<number, bigint>();
	const dedupRetiredById = new Map<bigint, BinaryRecord>();
	const deferred = new Set<BinaryRecord>();
	const seenStatsByPid = new Map<number, Map<string, BinaryRecord>>();
	const seenLinksByPid = new Map<number, Map<string, BinaryRecord>>();
	const seenMissingLinksByPid = new Map<number, Map<string, BinaryRecord>>();
	const invalidateQueries = (record: BinaryRecord) => {
		if (record.name === "chdir" || record.name === "fchdir") {
			seenStatsByPid.clear();
			seenLinksByPid.clear();
			seenMissingLinksByPid.clear();
			return;
		}
		if (!writesFile(record) && !METADATA_MUTATORS.has(record.name)) return;
		seenStatsByPid.clear();
		const createsPath =
			record.name === "creat" ||
			(isOpen(record.name) && (Number(record.args[record.name === "open" ? 1 : 2] ?? 0n) & LINUX_O_CREAT) !== 0);
		if (!DATA_ONLY_WRITES.has(record.name) && !isOpen(record.name)) {
			seenLinksByPid.clear();
			seenMissingLinksByPid.clear();
		} else if (createsPath) {
			seenMissingLinksByPid.clear();
		}
	};
	const clearPidQueries = (pid: number) => {
		seenStatsByPid.delete(pid);
		seenLinksByPid.delete(pid);
		seenMissingLinksByPid.delete(pid);
	};
	const executing = new Map<number, BinaryRecord>();
	const epoch = Date.now() - Number(process.hrtime.bigint()) / 1e6;
	let failure: Error | undefined;
	let domain: bigint | undefined;
	let activeRead: Promise<void> | undefined;
	const fences: { bytes: Buffer; view: DataView; offset: number }[] = [];
	const enqueueBatch = () => {
		const chunks = [...read()];
		if (!chunks.length) return;
		const bytes = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks);
		if (bytes.length) fences.push({ bytes, view: new DataView(bytes.buffer, bytes.byteOffset, bytes.length), offset: 0 });
	};
	const materialize = (
		record: BinaryRecord,
		processReuse: ReturnType<typeof speculativeConfig>["processReuse"],
	) => {
		const target = append(record.pid, record.start, record.name, processReuse);
		const { at: _at, start: _start, pid: _pid, name: _name, ...rest } = record;
		Object.assign(target, rest);
		return target;
	};
	const complete = (
		id: bigint,
		record: BinaryRecord,
		processReuse: ReturnType<typeof speculativeConfig>["processReuse"],
	) => {
		if (!record.returned) return;
		record.pending = false;
		calls.delete(id);
		invalidateQueries(record);
		if (!deferred.delete(record)) {
			retired.set(id, record);
			return;
		}
		const isStatCall = STAT_QUERY_CALLS.has(record.name);
		const canDedup =
			!record.incomplete &&
			!record.unsupported &&
			!record.nullDevice &&
			(record.pathErrors ?? 0) === 0 &&
			(isStatCall
				? record.name === "fstat" || !record.descriptorPath
				: !record.descriptorPath && LINK_QUERY_CALLS.has(record.name));
		if (canDedup) {
			const dirArg =
				record.name === "fstat"
					? `${record.args[0] ?? 0n}:${objectKey(record.anchors[0]) ?? ""}:${record.descriptorPath ?? ""}`
					: record.operands[0]?.startsWith("/")
						? ""
						: `${(record.layout >> 12) & 15}:${objectKey(record.anchors[0]) ?? ""}`;
			const resolvedKey = record.resolved.length
				? record.resolved.map((item) => `${item.path ?? ""}\0${objectKey(item.file) ?? ""}`).join("\0")
				: "";
			const fieldsKey =
				record.stat instanceof LazyStatObservation
					? String(record.stat.fieldsMask)
					: (record.stat?.fields?.join(",") ?? "");
			const queryKey = [
				record.name,
				operandFollowsFinal(record, 0) ? "1" : "0",
				dirArg,
				record.operands.join("\0"),
				String(record.result ?? ""),
				fieldsKey,
				resolvedKey,
			].join("\x01");
			const bucket = isStatCall
				? seenStatsByPid
				: record.result === -2
					? seenMissingLinksByPid
					: seenLinksByPid;
			let seen = bucket.get(record.pid);
			const first = seen?.get(queryKey);
			const sameStat =
				first !== undefined &&
				(first.stat === record.stat ||
					(first.stat !== undefined && record.stat !== undefined && statEquals(first.stat, record.stat)));
			if (first && sameStat) {
				const endAt = Math.max(record.at, record.endAt ?? record.at);
				if (endAt > (first.endAt ?? first.at)) first.endAt = endAt;
				const previous = lastDedupIdByPid.get(record.pid);
				if (previous !== undefined) dedupRetiredById.delete(previous);
				lastDedupIdByPid.set(record.pid, id);
				dedupRetiredById.set(id, record);
				return;
			}
			if (!seen) bucket.set(record.pid, (seen = new Map()));
			const materialized = materialize(record, processReuse);
			seen.set(queryKey, materialized);
			retired.set(id, materialized);
			return;
		}
		retired.set(id, materialize(record, processReuse));
	};
	const reset = () => {
		journal.length = 0;
		releaseAccounting();
		unsupportedCalls.clear();
		calls.clear();
		retired.clear();
		lastDedupIdByPid.clear();
		dedupRetiredById.clear();
		deferred.clear();
		seenStatsByPid.clear();
		seenLinksByPid.clear();
		seenMissingLinksByPid.clear();
		executing.clear();
		fences.length = 0;
	};
	const fail = (error: unknown): never => {
		reset();
		throw (failure = error instanceof Error ? error : new Error(String(error)));
	};
	const append = (
		pid: number,
		stamp: number,
		name: string,
		processReuse: ReturnType<typeof speculativeConfig>["processReuse"],
	): BinaryRecord => {
		const globalTraceRecordLimit =
			Math.max(processReuse.maxTraceRecords, DEFAULT_SPECULATIVE_CONFIG.processReuse.maxTraceRecords) *
			Math.max(1, speculativeConfig().runtime.maxConcurrentActions);
		if (journal.length >= processReuse.maxTraceRecords || liveTraceRecords >= globalTraceRecordLimit) {
			const counts = new Map<string, number>();
			for (const entry of journal) counts.set(entry.name, (counts.get(entry.name) ?? 0) + 1);
			const top = [...counts.entries()]
				.sort((a, b) => b[1] - a[1])
				.slice(0, 3)
				.map(([k, v]) => `${k}:${v}`)
				.join(",");
			throw new Error(`execution_record_limit:${journal.length}/${liveTraceRecords}:${top}`);
		}
		const record: BinaryRecord = {
			pid,
			start: stamp,
			order: stamp,
			at: epoch + stamp,
			name,
			layout: 0,
			args: EMPTY_ARGS,
			anchors: EMPTY_ANCHORS,
			operands: EMPTY_OPERANDS,
			resolved: EMPTY_RESOLVED,
		};
		journal.push(record);
		accounting.count++;
		liveTraceRecords++;
		return record;
	};
	const finishReturn = (
		id: bigint,
		record: BinaryRecord,
		stamp: number,
		active: BinaryRecord | undefined,
		processReuse: ReturnType<typeof speculativeConfig>["processReuse"],
	) => {
		record.returned = true;
		record.order = stamp;
		record.endAt = Math.max(record.endAt ?? record.at, epoch + stamp);
		if (active) complete(id, record, processReuse);
	};
	const processFrame = (
		view: DataView, start: number, body: Buffer,
		processReuse: ReturnType<typeof speculativeConfig>["processReuse"],
	) => {
		const owner = view.getBigUint64(start, true);
		const task = view.getBigUint64(start + 8, true);
		const stamp = Number(view.getBigUint64(start + 16, true)) / 1e6;
		const id = view.getBigUint64(start + 24, true);
		const kind = Number(view.getBigUint64(start + 32, true));
		const size = body.length;
		const error = view.getInt32(start + 44, true);
		domain ??= owner;
		if (!id || !task || owner !== domain) throw new Error("invalid execution record envelope");
		const pid = Number(task & 0xffffffffn);
		if (kind === 26 || kind === 27) {
			if (error || size !== (kind === 26 ? 8 : 0)) throw new Error("invalid unsupported syscall record");
			let call = unsupportedCalls.get(id);
			if (!call) unsupportedCalls.set(id, (call = {}));
			if (kind === 26) {
				if (call.name) throw new Error("duplicate unsupported syscall definition");
				const nr = body.readBigUInt64LE();
				call.name = syscallNames[Number(nr)] ?? "syscall_" + nr;
			}
			append(pid, stamp, "unsupported_syscall", processReuse).unsupported = call;
			return;
		}
		if (kind === 24 && !error && size === 32) {
			const record = append(pid, stamp, body.readUInt32LE(28) ? "descriptor_write" : "descriptor_read", processReuse);
			record.anchors = [identity(body, 0)];
			record.args = [BigInt(body.readUInt32LE(24))];
			record.result = 0;
			invalidateQueries(record);
			return;
		}
		if (kind === 13 || kind === 14 || kind === 15 || kind === 12) {
			if (error) throw new Error("unreadable execution lifecycle record");
			if (kind === 13 && size === 16) {
				const event = append(pid, stamp, "forked", processReuse);
				event.child = body.readUInt32LE();
				clearPidQueries(event.child);
				event.parentTgid = Number(task >> 32n);
				event.childTgid = body.readUInt32LE(4);
				event.sharedFiles = Boolean(body.readUInt32LE(12));
				event.sharedFS = Boolean(body.readUInt32LE(8));
			} else if (kind === 14 && size > 32) {
				const event = append(pid, stamp, "image", processReuse);
				event.file = identity(body, 0);
				event.previous = body.readUInt32LE(24);
				clearPidQueries(pid);
				clearPidQueries(event.previous);
				const imagePath = tryPathname(body.subarray(32));
				if (imagePath === undefined) event.incomplete = "non_utf8_pathname:image";
				else event.image = physicalName(imagePath, privateUpper);
				event.beforeExec = executing.get(event.previous);
				if (event.beforeExec) {
					event.beforeExec.exec = true;
					event.incomplete = event.beforeExec.incomplete;
				}
				executing.delete(event.previous);
			} else if (kind === 15 && size === 4) {
				clearPidQueries(pid);
				append(pid, stamp, "terminated", processReuse).result = body.readInt32LE();
				executing.delete(pid);
			} else if (kind === 12 && size === 16) {
				const name = syscallNames[Number(body.readBigUInt64LE())];
				if (!name) throw new Error("unknown PID observation");
				append(pid, stamp, name, processReuse).result = Number(body.readBigInt64LE(8));
			} else throw new Error("invalid execution lifecycle record");
			return;
		}
		if (kind === 16) {
			if (error || size !== 104 || calls.has(id)) throw new Error("invalid execution call");
			const name = syscallNames[body.readUInt32LE()];
			if (!name) throw new Error("unknown execution syscall " + body.readUInt32LE());
			const args = [
				body.readBigUInt64LE(8),
				body.readBigUInt64LE(16),
				body.readBigUInt64LE(24),
				body.readBigUInt64LE(32),
				body.readBigUInt64LE(40),
				body.readBigUInt64LE(48),
			];
			const defer = LINK_QUERY_CALLS.has(name) || STAT_QUERY_CALLS.has(name);
			const record: BinaryRecord = defer
				? {
						pid,
						at: epoch + stamp,
						start: stamp,
						order: journal.length,
						name,
						args: EMPTY_ARGS,
						layout: 0,
						operands: EMPTY_OPERANDS,
						anchors: EMPTY_ANCHORS,
						resolved: EMPTY_RESOLVED,
					}
				: append(pid, stamp, name, processReuse);
			if (defer) deferred.add(record);
			record.pending = true;
			record.layout = body.readUInt32LE(4);
			record.args = args;
			record.anchors = [identity(body, 56), identity(body, 80)];
			calls.set(id, record);
			if (isExec(name)) executing.set(pid, record);
			invalidateQueries(record);
			return;
		}
		const active = calls.get(id);
		let record = active ?? retired.get(id);
		if (!record) {
			const dedup = dedupRetiredById.get(id);
			if (!dedup) throw new Error("execution record has no matching entry");
			if (kind === 9 && dedup.returned) return;
			dedupRetiredById.delete(id);
			if (lastDedupIdByPid.get(dedup.pid) === id) lastDedupIdByPid.delete(dedup.pid);
			record = materialize(dedup, processReuse);
			retired.set(id, record);
		}
		if (error) {
			if (kind === 17 || kind === 18) {
				record.pathErrors = (record.pathErrors ?? 0) | (1 << (kind - 17));
				return;
			}
			record.incomplete = `unreadable_execution_record:${record.name}:${kind}:${error}`;
			if (kind === 20 || kind === 6) finishReturn(id, record, stamp, active, processReuse);
			return;
		}
		if (kind === 17 || kind === 18) {
			if (record.operands === EMPTY_OPERANDS) record.operands = [];
			const op = tryPathname(body);
			if (op === undefined) record.incomplete ??= "non_utf8_pathname:" + record.name;
			else record.operands[kind - 17] = op;
			record.pathErrors = (record.pathErrors ?? 0) & ~(1 << (kind - 17));
		} else if (kind === 23 && size >= 24) {
			if (record.resolved === EMPTY_RESOLVED) record.resolved = [];
			const file = identity(body, 0);
			if (size > 24) {
				const resolvedPath = tryPathname(body.subarray(24));
				if (resolvedPath === undefined) record.incomplete ??= "non_utf8_pathname:" + record.name;
				else
					record.resolved.push({
						path: physicalName(resolvedPath, privateUpper),
						file,
					});
			} else if (file) {
				record.resolved.push({ file });
			}
		} else if (kind === 22 && size >= 2) {
			record.addressFamily = body.readUInt16LE();
			if (record.addressFamily === 1) {
				const end = body.indexOf(0, 2);
				const sock = tryPathname(body.subarray(2, end < 0 ? size : end));
				if (sock === undefined) record.incomplete ??= "non_utf8_pathname:" + record.name;
				else record.socket = sock;
			} else {
				const inet = classifyInetAddress(body.subarray(0, size), record.addressFamily);
				if (inet) {
					record.socketPort = inet.port;
					record.socketLoopback = inet.loopback;
					record.socketWildcard = inet.wildcard;
				}
			}
		} else if (kind === 21) (record.output ??= []).push(Buffer.from(body));
		else if (kind === 7) {
			const decoded = tryPathname(body);
			if (decoded === undefined) record.incomplete ??= "non_utf8_pathname:" + record.name;
			else record.descriptorPath = physicalName(decoded, privateUpper);
		} else if (kind === 9) {
			if (!record.returned && !record.exec && !record.incomplete)
				record.incomplete = "interrupted_execution_call:" + record.name;
			record.pending = false;
			record.endAt = Math.max(record.endAt ?? record.at, epoch + stamp);
			if (active) {
				calls.delete(id);
				const target = deferred.delete(record) ? materialize(record, processReuse) : record;
				retired.set(id, target);
			}
		} else if (kind === 20 && size === 64) {
			if (!record.returned) {
				record.result = Number(body.readBigInt64LE());
				record.file = identity(body, 8);
				record.second = identity(body, 32);
				record.lock = body.readInt32LE(56);
				if (record.name === "capget") record.capabilityTarget = body.readUInt32LE(60);
				if (record.name === "ioctl" || record.name === "fcntl")
					record.statusFlags = body.readUInt32LE(60);
				if (record.name === "bind" && record.result === 0)
					record.boundPort = body.readUInt32LE(60);
				finishReturn(id, record, stamp, active, processReuse);
			}
		} else if (
			kind === 6 &&
			size >= 32 &&
			syscallNames[Number(body.readBigUInt64LE())] === record.name &&
			body.readUInt32LE(24) === size - 32
		) {
			if (!record.returned) {
				record.result = Number(body.readBigInt64LE(8));
				if (record.result === 0 && record.name === "uname") {
					if (size !== 32 + UTSNAME_BYTES) throw new Error("invalid uname result");
					record.utsFingerprint = sha256Digest(body.subarray(32));
				}
				if (record.result === 0 && isStat(record.name)) {
					const stat = body.subarray(32);
					const extended = record.name === "statx";
					if (stat.length !== (extended ? 256 : 144)) throw new Error("invalid stat ABI");
					record.stat = new LazyStatObservation(stat, extended);
					record.nullDevice =
						((extended ? stat.readUInt16LE(28) : stat.readUInt32LE(24)) & 0xf000) === 0x2000 &&
						(extended
							? stat.readUInt32LE(128) === 1 && stat.readUInt32LE(132) === 3
							: stat.readBigUInt64LE(40) === 259n);
				}
				finishReturn(id, record, stamp, active, processReuse);
			}
		} else throw new Error("unexpected execution frame " + kind);
	};
	// Sync and yielding consumers drain the same fence in wire order. A partial
	// final record cannot borrow bytes from a later observation.
	const advanceFrame = ({ nativeBuild, processReuse }: ReturnType<typeof speculativeConfig>) => {
		const fence = fences[0];
		if (!fence) return false;
		const { bytes, view, offset } = fence;
		const start = offset + FRAME_HEADER_BYTES;
		if (start > bytes.length) throw new Error("truncated execution record");
		const size = view.getUint32(offset + 40, true);
		if (size > nativeBuild.domainEventBytes) throw new Error("invalid execution record envelope");
		fence.offset = start + Math.ceil(size / FRAME_ALIGNMENT) * FRAME_ALIGNMENT;
		if (fence.offset > bytes.length) throw new Error("truncated execution record");
		if (fence.offset === bytes.length) fences.shift();
		processFrame(view, offset, bytes.subarray(start, start + size), processReuse);
		return true;
	};
	const api = {
		journal,
		read() {
			if (failure) throw failure;
			try {
				const config = speculativeConfig();
				enqueueBatch();
				while (advanceFrame(config)) { /* drain the fence */ }
			} catch (error) {
				fail(error);
			}
		},
		async readAsync() {
			while (activeRead) await activeRead;
			if (failure) throw failure;
			const run = (async () => {
				try {
					const config = speculativeConfig();
					enqueueBatch();
					const slice = createEventLoopSlice();
					while (advanceFrame(config)) {
						const yieldPromise = slice();
						if (yieldPromise) await yieldPromise;
					}
				} catch (error) {
					fail(error);
				}
			})();
			activeRead = run;
			try {
				await run;
			} finally {
				if (activeRead === run) activeRead = undefined;
			}
		},
		clear() {
			reset();
		},
	};
	traceRecordFinalizer.register(api, accounting);
	return api;
}

const STATX_BASIC_STATS_MASK = 0x7ff;
function classifyAdvisoryLock(record: BinaryRecord, allowBlockingFcntl: boolean): { readonly query: boolean } | undefined {
	const cmd = Number(record.args[1] ?? 0n);
	const fcntlLock = record.name === "fcntl" && (allowBlockingFcntl ? [5, 6, 7, 36, 37, 38] : [5, 6, 36, 37]).includes(cmd);
	if (!fcntlLock && record.name !== "flock") return undefined;
	const query = fcntlLock && (cmd === 5 || cmd === 36);
	const release = record.name === "flock" ? !!(cmd & 8) : !query && record.lock === 2;
	if (release || !(record.name === "flock" ? (cmd & 4) !== 0 : cmd !== 7 && cmd !== 38)) return undefined;
	return { query };
}
function isOverlaySemanticFailure(
	record: BinaryRecord,
	enabled: boolean,
	matchesRoot: (target: string) => boolean,
): boolean {
	return (
		enabled &&
		OVERLAY_SEMANTIC_ERRNOS.includes(record.result ?? 0) &&
		Boolean(record.paths?.some(matchesRoot))
	);
}
function evaluateAdvisoryLockFailure(
	record: BinaryRecord,
	ok: boolean,
	allowBlockingFcntl: boolean,
	isEphemeral: (target: string) => boolean,
	createdObjects: ReadonlySet<string>,
): { readonly kind: "conflict"; readonly target: string; readonly result: number; readonly detail: string } | { readonly kind: "fatal"; readonly detail: string } | undefined {
	const lockAttempt = classifyAdvisoryLock(record, allowBlockingFcntl);
	if (!lockAttempt || (ok && (!lockAttempt.query || record.lock === 2))) return undefined;
	const target = record.paths?.[0];
	const file = record.anchors[0];
	const intraTreeOwned = Boolean((target && isEphemeral(target)) || (file && createdObjects.has(objectKey(file) ?? "")));
	const res = record.result ?? 0;
	const nonConflict = (!lockAttempt.query && res !== -11 && res !== -13) || (lockAttempt.query && !ok);
	if (intraTreeOwned && !nonConflict) return undefined;
	const detail = `${record.name}:${res}:${target ?? "unknown"}`;
	return target && !nonConflict ? { kind: "conflict", target, result: res, detail } : { kind: "fatal", detail };
}
function isRestartErrno(result: number | undefined): boolean {
	return result !== undefined && (result === -512 || result === -513 || result === -514 || result === -516);
}
function evaluateUnsupportedTrigger(
	record: BinaryRecord,
	ok: boolean,
	semanticEnabled: boolean,
	matchesSemanticRoot: (target: string) => boolean,
	live: boolean,
): string | undefined {
	if (record.unsupported) return record.unsupported.name ?? "unsupported";
	if (isUnmodeledSyscall(record) && !(live && METADATA_MUTATORS.has(record.name)) && !(record.name === "io_uring_setup" && record.result === -1))
		return record.name;
	if (fileIoctl(record)) return live ? `ioctl:${record.args[1] ?? 0n}` : record.name;
	if (live && ok && unsafeCalls.has(record.name) && !METADATA_MUTATORS.has(record.name)) return record.name;
	if (isOverlaySemanticFailure(record, semanticEnabled, matchesSemanticRoot))
		return live ? `fs_semantics:${record.name}:${record.result}` : record.name;
	return undefined;
}
function isNetlinkOrHermeticCall(
	record: BinaryRecord,
	channel: string | undefined,
	netlinkSockets: ReadonlySet<string>,
	hermetic: HermeticNetworkTracker | undefined,
	privateChannels: Set<string>,
): boolean {
	if (
		Boolean(channel && netlinkSockets.has(channel)) ||
		((record.name === "bind" || record.name === "connect" || record.name === "sendto" || record.name === "sendmsg") &&
			record.addressFamily === 16)
	)
		return true;
	return Boolean(
		hermetic &&
			(record.name === "bind" || record.name === "listen" || record.name === "accept" || record.name === "accept4" || record.name === "connect") &&
			hermetic.classify(record, privateChannels) === "hermetic",
	);
}
async function isVerifiedDiscardDevice(
	sink: BinaryRecord["file"],
	target: string | undefined,
	sinks: Map<string, BigIntStats | undefined>,
): Promise<boolean> {
	if (!sink || (sink.mode & 0xf000) !== 0x2000) return false;
	const stable = speculativeConfig().processReuse.stableDevices;
	const checkOne = async (devPath: string, minor: bigint) => {
		if (!stable.includes(devPath)) return false;
		if (!sinks.has(devPath)) sinks.set(devPath, await lstat(devPath, { bigint: true }).catch(() => undefined));
		const st = sinks.get(devPath);
		return Boolean(st?.isCharacterDevice() && st.rdev === linuxDevice(1n, minor) && sameKernelFile(sink, st));
	};
	if (target !== undefined) {
		const minor = discardDevices.get(target);
		return minor !== undefined && checkOne(target, minor);
	}
	for (const [devPath, minor] of discardDevices) if (await checkOne(devPath, minor)) return true;
	return false;
}
const STATX_KNOWN_STATS_MASK = 0x3ffff;
const STATX_FIELD_MASKS: Partial<Record<FilesystemObservationField, number>> = {
	mode: 3,
	nlink: 4,
	uid: 8,
	gid: 16,
	atimeNs: 32,
	mtimeNs: 64,
	ctimeNs: 128,
	ino: 256,
	size: 512,
	blocks: 1024,
};
interface StatxFieldSelection {
	readonly fieldsMask: number;
	readonly fields: readonly FilesystemObservationField[];
	readonly nonAtimeFields?: readonly FilesystemObservationField[];
}
const FULL_STAT_SELECTION: StatxFieldSelection = {
	fieldsMask: FULL_FIELDS_MASK,
	fields: FILESYSTEM_OBSERVATION_FIELDS,
	nonAtimeFields: FILESYSTEM_NON_ATIME_OBSERVATION_FIELDS,
};
const statxFieldSelectionCache = new Map<number, StatxFieldSelection>();
function statxFieldSelection(mask: number): StatxFieldSelection {
	if (mask & ~STATX_KNOWN_STATS_MASK || (mask & STATX_BASIC_STATS_MASK) === STATX_BASIC_STATS_MASK) {
		return FULL_STAT_SELECTION;
	}
	const basic = mask & STATX_BASIC_STATS_MASK;
	let selection = statxFieldSelectionCache.get(basic);
	if (!selection) {
		let fieldsMask = 0;
		const fieldsList: FilesystemObservationField[] = [];
		for (let i = 0; i < FILESYSTEM_OBSERVATION_FIELDS.length; i++) {
			const name = FILESYSTEM_OBSERVATION_FIELDS[i]!;
			if (basic & (STATX_FIELD_MASKS[name] ?? 0)) {
				fieldsMask |= 1 << i;
				fieldsList.push(name);
			}
		}
		const fields = Object.freeze(fieldsList);
		const nonAtime = (fieldsMask & ATIME_FIELD_BIT) !== 0 ? fields.filter((name) => name !== "atimeNs") : undefined;
		selection = {
			fieldsMask,
			fields,
			nonAtimeFields: nonAtime?.length ? Object.freeze(nonAtime) : undefined,
		};
		statxFieldSelectionCache.set(basic, selection);
	}
	return selection;
}
function linuxDevice(major: bigint, minor: bigint): bigint {
	return ((major & 0xfffn) << 8n) | (minor & 0xffn) | ((minor & ~0xffn) << 12n) | ((major & ~0xfffn) << 32n);
}
function sameKernelFile(file: FileIdentity, stat: Pick<BigIntStats, "dev" | "ino">) {
	return file.inode === stat.ino && linuxDevice(BigInt(file.device >>> 20), BigInt(file.device & 0xfffff)) === stat.dev;
}
function kernelObjectId(file?: FileIdentity): string | undefined {
	if (!file) return undefined;
	const kind = file.mode & 0xf000;
	if (kind !== 0x8000 && kind !== 0x4000) return undefined;
	return `${linuxDevice(BigInt(file.device >>> 20), BigInt(file.device & 0xfffff))}:${file.inode}`;
}
/** Match the kernel's installed image to the file stat taken while this exec was stopped. */
export function installedImageStart(events: readonly BinaryRecord[], image: { dev: bigint; ino: bigint }): number {
	let start = -1;
	for (const [index, { name, file }] of events.entries()) {
		if (name !== "image" || !file || !sameKernelFile(file, image)) continue;
		if (start >= 0) return -1;
		start = index;
	}
	return start;
}
export interface LiveLockConflict {
	readonly path: string;
	readonly syscall: string;
	readonly result: number;
	readonly order: number;
	readonly at: number;
}
export interface TracedWrite {
	readonly paths?: readonly string[];
	/** Per-slot final-symlink follow flags aligned with `paths` when any slot does not follow; omitted means all follow. */
	readonly followFinal?: readonly boolean[];
	/** Directory-entry naming mutation kind (`symlink*`, `rename*`, `link*`). */
	readonly naming?: "symlink" | "rename" | "link";
	readonly at: number;
	/** Syscall return wall-clock ms (upper bound of when a non-open write could take effect). */
	readonly endAt?: number;
	readonly opened: boolean;
	readonly mapped?: true;
	readonly pid?: number;
	/** True when this write cannot be undone as a self-created ephemeral subtree write. */
	readonly irrevocable?: true;
}
export interface ExecutionSubtreeSelection {
	readonly snap: TraceTail;
	readonly root: { readonly pid: number; readonly start: number };
	readonly selected: ReadonlyMap<number, number>;
	readonly ordered: readonly BinaryRecord[];
	readonly incompleteProcesses: readonly string[];
	readonly writes: readonly TracedWrite[];
	readonly unsafe: boolean;
}
export interface LiveStatObservation extends StatObservation {
	readonly target: string;
	readonly follow: boolean;
	readonly mutated?: true;
}
export interface LiveProbeView {
	readonly version: number;
	readonly writes: readonly TracedWrite[];
	readonly blockingTaints?: ReadonlyMap<ProvenanceTaint, string>;
	readonly lockConflicts?: ReadonlyMap<string, LiveLockConflict>;
	readonly liveStats?: ReadonlyMap<string, LiveStatObservation>;
	readonly liveStatsByPath?: ReadonlyMap<string, ReadonlySet<string>>;
	readonly selfRelatimeKeys?: ReadonlySet<string>;
	readonly readPaths?: ReadonlySet<string>;
	readonly listedPaths?: ReadonlySet<string>;
	readonly missingPaths?: ReadonlySet<string>;
	readonly writtenPaths?: ReadonlySet<string>;
}
export interface TraceTail extends AsyncDisposable, LiveProbeView {
	readonly unsafe: boolean;
	/** Occurrences of each resolved operand in exactly this tail, including failed calls and broker records. */
	readonly pathUses: ReadonlyMap<string, number>;
	readonly byPid: ReadonlyMap<number, readonly BinaryRecord[]>;
	readonly parents: ReadonlyMap<number, number>;
	readonly replaced: ReadonlySet<number>;
	read(): Promise<TraceTail>;
}
const NO_FOLLOW_ENTRY_CALLS = new Set([
	"rename",
	"renameat",
	"renameat2",
	"unlink",
	"unlinkat",
	"mkdir",
	"mkdirat",
	"rmdir",
	"symlink",
	"symlinkat",
	"mknod",
	"mknodat",
	"link",
	"lchown",
	"lstat",
	"readlink",
	"readlinkat",
	"lsetxattr",
	"lgetxattr",
	"llistxattr",
	"lremovexattr",
]);
const TRAILING_SLASH_FOLLOW_CALLS = new Set([
	"lstat",
	"newfstatat",
	"fstatat",
	"statx",
	"faccessat2",
	"readlink",
	"readlinkat",
	"fchownat",
	"fchmodat2",
	"utimensat",
]);
function namingKind(name: string): "symlink" | "rename" | "link" | undefined {
	if (name === "symlink" || name === "symlinkat") return "symlink";
	if (name === "rename" || name === "renameat" || name === "renameat2") return "rename";
	if (name === "link" || name === "linkat") return "link";
	return undefined;
}
function openFlagsOf({ name, args }: BinaryRecord) {
	return name === "open" ? Number(args[1] ?? 0n) : name === "openat" ? Number(args[2] ?? 0n) : 0;
}
function temporaryFile(file?: FileIdentity) {
	return file && (file.mode & fsFlags.S_IFMT) === fsFlags.S_IFREG && (file.flags & LINUX_O_TMPFILE) === LINUX_O_TMPFILE;
}
function operandFollowsFinal(record: BinaryRecord, slot = 0): boolean {
	const { name, args } = record;
	if (name === "linkat") return slot === 0 && (Number(args[4] ?? 0n) & 0x400) !== 0;
	const operand = record.operands[slot];
	if (operand && operand.length > 1 && operand.endsWith("/") && TRAILING_SLASH_FOLLOW_CALLS.has(name)) return true;
	if (NO_FOLLOW_ENTRY_CALLS.has(name)) return false;
	if (name === "statx") return (Number(args[2] ?? 0n) & 0x100) === 0;
	if (name === "newfstatat" || name === "fstatat" || name === "faccessat2" || name === "fchmodat2" || name === "utimensat")
		return (Number(args[3] ?? 0n) & 0x100) === 0;
	if (name === "fchownat" || name === "execveat") return (Number(args[4] ?? 0n) & 0x100) === 0;
	if (name === "open" || name === "openat") {
		const flags = openFlagsOf(record);
		return (flags & fsFlags.O_NOFOLLOW) === 0 && (flags & LINUX_O_CREAT_EXCL) !== LINUX_O_CREAT_EXCL;
	}
	return true;
}
function isCreatePathCall(record: BinaryRecord) {
	if (isOpen(record.name)) return record.name === "creat" || (openFlagsOf(record) & LINUX_O_CREAT) !== 0;
	return (
		record.name === "mkdir" ||
		record.name === "mkdirat" ||
		record.name === "mknod" ||
		record.name === "mknodat" ||
		record.name === "symlink" ||
		record.name === "symlinkat"
	);
}
function writesFile(record: BinaryRecord) {
	if (record.unnamed) return false;
	if (record.name === "descriptor_write") return (record.anchors[0]?.mode ?? 0) >> 12 === 8;
	if (isOpen(record.name)) {
		const flags = Number(record.args[record.name === "open" ? 1 : 2] ?? 0n);
		return record.name === "creat" || !!(flags & LINUX_WRITE_OPEN);
	}
	return writeCalls.has(record.name);
}
const OVERLAY_SEMANTIC_ERRNOS: readonly number[] = [-18, -95, -38];
const discardDevices = new Map([["/dev/null", 3n], ["/dev/zero", 5n], ["/dev/full", 7n]]);
const writeCalls = new Set(
	"truncate ftruncate rename renameat renameat2 link linkat symlink symlinkat mknod mknodat unlink unlinkat mkdir mkdirat rmdir utime utimes utimensat futimesat chmod fchmod fchmodat fchmodat2 chown lchown fchown fchownat descriptor_write write writev pwrite64 pwritev pwritev2 fallocate sendfile copy_file_range splice tee mmap".split(
		" ",
	),
);
const socketQueryCalls = new Set(["getsockname", "getpeername", "getsockopt"]);
const streamMetaCalls = new Set(["ioctl", "fcntl", "lseek", "setsockopt", "fadvise64", "fsync", "fdatasync"]);
const privateChannelBlockedCalls = new Set(["connect", "bind", "listen", "accept", "accept4", "sendmmsg"]);
const signalPidCalls = new Set(["kill", "tkill", "tgkill", "pidfd_send_signal"]);
const pidQueryCalls = new Set(["getpid", "getppid", "gettid", "getpgrp", "getsid", "getpgid", "pidfd_open", "pidfd_getfd"]);
const LINUX_FIONREAD = 0x541bn;
const LINUX_FIONCLEX = 0x5450n;
const LINUX_FIOCLEX = 0x5451n;
function fileIoctl(record: BinaryRecord) {
	const command = record.args[1];
	return (
		record.name === "ioctl" &&
		(record.result ?? -1) >= 0 &&
		(record.anchors[0]?.mode ?? 0) >> 12 === 8 &&
		command !== LINUX_FIONREAD &&
		command !== LINUX_FIONCLEX &&
		command !== LINUX_FIOCLEX
	);
}
function filePath(name?: string) {
	return name?.startsWith("/") && !name.startsWith("/memfd:") && !name.endsWith(" (deleted)")
		? name
		: undefined;
}
function lookupPath(name: string, base?: string) {
	const value = name.startsWith("/") ? name : base && base + "/" + name;
	// '..' must be walked against the symlink evidence.
	return (
		value &&
		"/" +
			value
				.split("/")
				.filter((piece) => piece && piece !== ".")
				.join("/")
	);
}
const TWO_FD_COPY_CALLS = new Set(["splice", "tee", "copy_file_range"]);
/** Shared transition step for online irrevocability and seal-time ephemeral subtree classification. */
function stepEphemeralState(
	states: Map<string, "absent" | "file" | "dir">,
	record: BinaryRecord,
	completed?: Set<string>,
	trackedPaths?: ReadonlySet<string>,
	createdObjects?: Set<string>,
): boolean {
	if (!record.paths?.length) return true;
	const ok = record.result !== undefined && record.result >= 0;
	const { name, args } = record;
	if (EPHEMERAL_RENAME_CALLS.has(name)) {
		if (trackedPaths && !record.paths.some((p) => trackedPaths.has(p))) return true;
		if (!ok || (name === "renameat2" && (args[4] ?? 0n) !== 0n) || record.paths.length !== 2) return false;
		const [src, dst] = record.paths as [string, string];
		if (
			(trackedPaths && (!trackedPaths.has(src) || !trackedPaths.has(dst))) ||
			states.get(src) !== "file" ||
			states.get(path.posix.dirname(dst)) !== "dir" ||
			states.get(dst) === "dir"
		)
			return false;
		if (src !== dst) {
			states.set(src, "absent");
			completed?.add(src);
		}
		states.set(dst, "file");
		return true;
	}
	if (EPHEMERAL_LINK_CALLS.has(name)) {
		if (trackedPaths && !record.paths.some((p) => trackedPaths.has(p))) return true;
		if (!ok || (name === "linkat" && (args[4] ?? 0n) !== 0n) || record.paths.length !== 2) return false;
		const [src, dst] = record.paths as [string, string];
		if (
			(trackedPaths && (!trackedPaths.has(src) || !trackedPaths.has(dst))) ||
			states.get(src) !== "file" ||
			(states.get(dst) ?? "absent") !== "absent"
		)
			return false;
		states.set(dst, "file");
		return true;
	}
	const fdAnchor = TWO_FD_COPY_CALLS.has(name) ? record.anchors[1] : record.anchors[0];
	const fdAnchorKey = objectKey(fdAnchor);
	const isFdOnlyOnCreated =
		!isOpen(name) &&
		!isExec(name) &&
		!record.operands.some(Boolean) &&
		fdAnchorKey !== undefined &&
		Boolean(createdObjects?.has(fdAnchorKey));
	for (const target of record.paths) {
		if (trackedPaths && !trackedPaths.has(target)) continue;
		if (EPHEMERAL_ESCAPE_CALLS.has(name)) return false;
		const state = states.get(target) ?? "absent";
		if (!ok) {
			if (state === "absent" && record.result !== -2 && record.result !== -20) return false;
			continue;
		}
		const openFlags = openFlagsOf(record);
		const parentOwnedDir = states.get(path.posix.dirname(target)) === "dir";
		const isExclFileCreate =
			((name === "open" || name === "openat") &&
				((openFlags & LINUX_O_CREAT_EXCL) === LINUX_O_CREAT_EXCL ||
					(parentOwnedDir && (openFlags & LINUX_O_CREAT) !== 0))) ||
			(parentOwnedDir && name === "creat");
		const isDirCreate = name === "mkdir" || name === "mkdirat";
		const isFileRemove =
			name === "unlink" || (name === "unlinkat" && (Number(args[2] ?? 0n) & LINUX_AT_REMOVEDIR) === 0);
		const isDirRemove =
			name === "rmdir" || (name === "unlinkat" && (Number(args[2] ?? 0n) & LINUX_AT_REMOVEDIR) !== 0);
		if (state === "absent") {
			if (isExclFileCreate) {
				states.set(target, "file");
				const createdKey = objectKey(record.file);
				if (createdKey) createdObjects?.add(createdKey);
			} else if (isDirCreate) states.set(target, "dir");
			else if (isFdOnlyOnCreated) continue;
			else return false;
		} else if (state === "file") {
			if (isFileRemove) {
				states.set(target, "absent");
				completed?.add(target);
			} else if (
				((name === "open" || name === "openat") && (openFlags & LINUX_O_CREAT_EXCL) === LINUX_O_CREAT_EXCL) ||
				isDirCreate ||
				isDirRemove
			)
				return false;
		} else {
			if (isDirRemove) {
				states.set(target, "absent");
				completed?.add(target);
			} else if (isExclFileCreate || isDirCreate || isFileRemove) return false;
		}
	}
	return true;
}
function isUnsafePendingRecord(record: BinaryRecord): boolean {
	return writesFile(record) || unsafeCalls.has(record.name) || record.name === "ioctl";
}
function createLiveProbeState(overlayAncestors = false, trackLive = true) {
	const writes: TracedWrite[] = [];
	const blockingTaints = new Map<ProvenanceTaint, string>();
	const lockConflicts = new Map<string, LiveLockConflict>();
	const ephemeralStates = new Map<string, "absent" | "file" | "dir">();
	const ephemeralObjects = new Set<string>();
	const writtenPaths = new Set<string>();
	const copiedUpDirs = new Set<string>();
	const readPaths = new Set<string>();
	const listedPaths = new Set<string>();
	const missingPaths = new Set<string>();
	const liveStats = new Map<string, LiveStatEntry>();
	const liveStatsByPath = new Map<string, Set<string>>();
	const selfRelatimeKeys = new Set<string>();
	const clearPathStats = (target: string) => {
		const keys = liveStatsByPath.get(target);
		if (!keys) return;
		for (const key of keys) {
			liveStats.delete(key);
			selfRelatimeKeys.delete(key);
		}
		liveStatsByPath.delete(target);
	};
	const stepWriteOrAccess = (record: BinaryRecord, targetStarted: boolean): TracedWrite | undefined => {
		const ok = record.result !== undefined && record.result >= 0;
		if (
			ok &&
			writesFile(record) &&
			(record.paths?.length || !endpoint(TWO_FD_COPY_CALLS.has(record.name) ? record.anchors[1] : record.anchors[0]))
		) {
			const ephemeralOk = trackLive
				? stepEphemeralState(ephemeralStates, record, undefined, undefined, ephemeralObjects)
				: true;
			const writePaths = record.paths?.length ? record.paths : undefined;
			const followFlags = writePaths?.map((_, slot) => operandFollowsFinal(record, slot));
			const naming = namingKind(record.name);
			const tracedWrite: TracedWrite = {
				at: record.at,
				endAt: Math.max(record.at, record.endAt ?? record.at),
				pid: record.pid,
				opened: isOpen(record.name) || record.name === "mmap",
				...(record.name === "mmap" ? { mapped: true as const } : {}),
				...(naming ? { naming } : {}),
				...(writePaths ? { paths: writePaths } : {}),
				...(followFlags?.some((follow) => !follow) ? { followFinal: followFlags } : {}),
				...(trackLive && writePaths && !ephemeralOk ? { irrevocable: true as const } : {}),
			};
			writes.push(tracedWrite);
			if (trackLive) {
				for (const target of record.paths ?? []) {
					const dir = path.posix.dirname(target);
					writtenPaths.add(target);
					writtenPaths.add(dir);
					readPaths.delete(target);
					readPaths.delete(dir);
					listedPaths.delete(target);
					listedPaths.delete(dir);
					missingPaths.delete(target);
					missingPaths.delete(dir);
					clearPathStats(target);
					clearPathStats(dir);
					if (overlayAncestors) {
						for (let anc = path.posix.dirname(dir); anc && anc !== "/" && !copiedUpDirs.has(anc); anc = path.posix.dirname(anc)) {
							copiedUpDirs.add(anc);
							clearPathStats(anc);
						}
					}
				}
			}
			return tracedWrite;
		}
		if (!trackLive) return undefined;
		if (
			ok &&
			targetStarted &&
			(isOpen(record.name) || isExec(record.name) || record.name === "getdents" || record.name === "getdents64")
		) {
			const isListing = record.name === "getdents" || record.name === "getdents64";
			for (const target of record.paths ?? []) {
				if (writtenPaths.has(target)) continue;
				if (isListing) listedPaths.add(target);
				else readPaths.add(target);
			}
		} else if (record.result === -2 && targetStarted && isLookupSyscall(record.name)) {
			for (const target of record.paths ?? []) {
				if (!writtenPaths.has(target)) missingPaths.add(target);
			}
		}
		return undefined;
	};
	const stepStat = (record: BinaryRecord) => {
		if (!trackLive) return;
		const ok = record.result !== undefined && record.result >= 0;
		if (!ok || !isStat(record.name) || !record.stat || record.paths?.length !== 1) return;
		const target = record.paths[0]!;
		if (writtenPaths.has(target) || copiedUpDirs.has(target)) return;
		const follow = operandFollowsFinal(record, 0);
		const statKey = `${target}\0${follow ? "1" : "0"}\0${record.stat instanceof LazyStatObservation ? record.stat.fieldsMask : (record.stat.fields?.join(",") ?? "")}`;
		const prev = liveStats.get(statKey);
		if (prev) {
			if (prev.mutated || statEquals(prev.stat, record.stat)) return;
			if (statSelfRelatime(prev.stat, record.stat, readPaths.has(target) || listedPaths.has(target))) {
				selfRelatimeKeys.add(statKey);
				liveStats.set(statKey, new LiveStatEntry(record.stat, target, follow, undefined));
			} else if (!selfRelatimeKeys.has(statKey)) {
				liveStats.set(statKey, new LiveStatEntry(prev.stat, target, follow, true));
			} else {
				liveStats.set(statKey, new LiveStatEntry(record.stat, target, follow, undefined));
			}
		} else {
			liveStats.set(statKey, new LiveStatEntry(record.stat, target, follow, undefined));
		}
		if (!selfRelatimeKeys.has(statKey)) {
			let keys = liveStatsByPath.get(target);
			if (!keys) liveStatsByPath.set(target, (keys = new Set()));
			keys.add(statKey);
		}
	};
	const view = {
		writes, blockingTaints, lockConflicts, liveStats, liveStatsByPath, selfRelatimeKeys,
		readPaths, listedPaths, missingPaths, writtenPaths,
	};
	return {
		...view, view, ephemeralStates, stepWriteOrAccess, stepStat,
		clear() {
			liveStats.clear();
			liveStatsByPath.clear();
			selfRelatimeKeys.clear();
			missingPaths.clear();
		},
	};
}
const isLookupSyscall = (name: string) =>
	isOpen(name) || isExec(name) || isStat(name) ||
	name === "access" || name === "faccessat" || name === "faccessat2" || name === "readlink" || name === "readlinkat";
/** Follow completed live probe facts in one running execution subtree. Unfinished records keep their place until resolved. */
export function watchExecutionInputs(
	root: { pid: number; start: number },
	accepted: readonly ProvenanceTaint[] = [],
	overlayAncestors = true,
) {
	const live = createLiveProbeState(overlayAncestors);
	const positions = new Map([[root.pid, root.start]]);
	const pending = new Set<BinaryRecord>();
	const observedSet = new Set<string>();
	const observed: string[] = [];
	let sourceVersion: number | undefined;
	let version = 0;
	let blockingReason: string | undefined;
	const ready: BinaryRecord[] = [];
	const collect = (record: BinaryRecord) => {
		if (record.child && !positions.has(record.child)) positions.set(record.child, 0);
		if (record.paths === undefined || record.pending) pending.add(record);
		else ready.push(record);
	};
	const apply = (record: BinaryRecord) => {
		live.stepWriteOrAccess(record, true);
		if (!(record.result !== undefined && [-512, -513, -514, -516].includes(record.result))) live.stepStat(record);
		if (record.blockingTaint) {
			const [taint, detail] = record.blockingTaint;
			if (!live.blockingTaints.has(taint)) live.blockingTaints.set(taint, detail);
			if (!accepted.includes(taint)) blockingReason ??= `taint:${detail}`;
		}
		if (record.lockConflict) {
			if (!live.lockConflicts.has(record.lockConflict.path)) live.lockConflicts.set(record.lockConflict.path, record.lockConflict);
			if (!accepted.includes("ipc"))
				blockingReason ??= `taint:ipc:${record.lockConflict.syscall}:${record.lockConflict.result}:${record.lockConflict.path}`;
		}
		if (
			record.result !== undefined &&
			(record.result >= 0 || record.result === -2) &&
			record.paths?.length &&
			(isLookupSyscall(record.name) || record.name === "getdents" || record.name === "getdents64")
		) {
			for (const target of record.paths) {
				if (!observedSet.has(target)) {
					observedSet.add(target);
					observed.push(target);
				}
			}
		}
	};
	const view: LiveProbeView & { readonly observed: readonly string[]; readonly blockingReason: string | undefined } = {
		...live.view,
		get version() { return version; },
		observed,
		get blockingReason() { return blockingReason; },
	};
	return (snap: TraceTail) => {
		if (snap.version !== sourceVersion) {
			sourceVersion = snap.version;
			ready.length = 0;
			for (const record of pending) {
				if (record.pending || record.paths === undefined) continue;
				pending.delete(record);
				if (record.child && !positions.has(record.child)) positions.set(record.child, 0);
				ready.push(record);
			}
			for (const [pid, start] of positions) {
				const lines = snap.byPid.get(pid);
				if (!lines || start >= lines.length) continue;
				for (let i = start; i < lines.length; i++) collect(lines[i]!);
				positions.set(pid, lines.length);
			}
			if (ready.length) {
				ready.sort((a, b) => a.order - b.order);
				for (const record of ready) apply(record);
				version++;
			}
		}
		return view;
	};
}
export function traceTail(
	source: ReturnType<typeof executionRecords>,
	cwd: string,
	options: {
		rootPid?: () => number | undefined;
		launchPath?: string;
		guardFilesystemSemanticsWithin?: readonly string[];
		hermeticNetwork?: boolean;
		overlayAncestors?: boolean;
		liveProbe?: boolean;
	} = {},
): TraceTail {
	const native = source;
	const liveProbeEnabled = options.liveProbe !== false;
	const semanticRoots = (options.guardFilesystemSemanticsWithin ?? []).map((name) => path.posix.resolve(name));
	const ownedPids = new Set<number>();
	const files = new Map<number, BinaryRecord[]>();
	const pathUses = new Map<string, number>();
	const parents = new Map<number, number>();
	const replaced = new Set<number>();
	const live = createLiveProbeState(options.overlayAncestors, liveProbeEnabled);
	const cwds = new Map<number, { value: string }>();
	const names = new FileBindings();
	const members = new Set<number>();
	const pending = new Set<BinaryRecord>();
	const addBlockingTaint = (record: BinaryRecord, taint: ProvenanceTaint, detail: string, onTail = true) => {
		if (!onTail) return;
		if (!live.blockingTaints.has(taint)) live.blockingTaints.set(taint, detail);
		record.blockingTaint ??= [taint, detail];
	};
	const netlinkSockets = new Set<string>();
	const liveHermetic = options.hermeticNetwork ? new HermeticNetworkTracker() : undefined;
	const livePrivateChannels = new Set<string>();
	let targetStarted = Boolean(options.launchPath);
	let offset = 0;
	let version = 0;
	let closed = false;
	let unsafe = false;
	let reading: Promise<TraceTail> | undefined;
	let queued: Promise<TraceTail> | undefined;
	function paths(record: BinaryRecord, current: string): string[] | undefined {
		const anchor = record.anchors[0];
		if (temporaryFile(anchor) && !record.operands.length && !record.pathErrors && !TWO_FD_COPY_CALLS.has(record.name) &&
			(DATA_ONLY_WRITES.has(record.name) || record.name === "descriptor_read" || record.name === "fstat")) {
			const origin = names.get(objectKey(anchor)!);
			if (origin && typeof origin !== "string") {
				record.unnamed = origin;
				return [];
			}
		}
		if (record.name === "descriptor_read" || record.name === "descriptor_write") {
			const name = names.path(anchor);
			return name ? [name] : [];
		}
		if (TWO_FD_COPY_CALLS.has(record.name)) {
			const dst = names.path(record.anchors[1]);
			return dst ? [dst] : [];
		}
		if (record.name === "image")
			return [
				...new Set(
					[...(record.beforeExec ? (paths(record.beforeExec, current) ?? []) : []), record.image].filter(
						(x): x is string => !!filePath(x),
					),
				),
			];
		const found: string[] = [];
		for (let slot = 0; slot < 2; slot++) {
			const name = record.operands[slot];
			const arg = (record.layout >> (12 + 4 * slot)) & 15;
			const fd = arg ? Number(BigInt.asIntN(32, record.args[arg - 1]!)) : -100;
			const key = objectKey(record.anchors[slot]);
			const base = fd === -100 ? current : names.path(record.anchors[slot]);
			if (name) {
				const value = lookupPath(name, base);
				if (!value) {
					if ((record.result ?? -1) < 0 && fd !== -100 && !key) continue;
					return;
				}
				found.push(value);
			} else if (
				arg &&
				(record.name === "fstat" ||
					record.name === "fchdir" ||
					record.name.startsWith("getdents") ||
					isStat(record.name) ||
					isExec(record.name) ||
					writesFile(record) ||
					METADATA_MUTATORS.has(record.name) ||
					record.name === "flock" ||
					record.name === "fcntl")
			) {
				const value =
					(record.name.startsWith("getdents") && base) ||
					filePath(record.descriptorPath) ||
					(fd >= 0 ? base : undefined);
				if (value) found.push(value);
			}
		}
		if (!found.length && writesFile(record) && !isOpen(record.name) && !record.operands.some(Boolean)) {
			for (const anchor of record.anchors) {
				const bound = names.path(anchor);
				if (bound) found.push(bound);
			}
		}
		if (!found.length && record.descriptorPath && filePath(record.descriptorPath))
			found.push(record.descriptorPath);
		return found;
	}
	function consume(record: BinaryRecord) {
		let current = cwds.get(record.pid);
		if (!current) cwds.set(record.pid, (current = { value: cwd }));
		if (record.addressFamily === 1 && record.socket && !record.socket.startsWith("/")) {
			const resolvedSock = lookupPath(record.socket, current.value);
			if (resolvedSock) record.socket = resolvedSock;
		}
		record.paths = paths(record, current.value) ?? null;
		for (const name of record.paths ?? []) pathUses.set(name, (pathUses.get(name) ?? 0) + 1);
		if (record.child) cwds.set(record.child, record.sharedFS ? current : { ...current });
		const ok = record.result !== undefined && record.result >= 0;
		const resolvedCanonicalPath = (expectedKey?: string): string | undefined => {
			let unique: string | undefined;
			for (const entry of record.resolved) {
				if (!entry.path || !filePath(entry.path)) continue;
				if (expectedKey !== undefined && objectKey(entry.file) !== expectedKey) continue;
				if (unique === undefined) unique = entry.path;
				else if (unique !== entry.path) return undefined;
			}
			return unique;
		};
		if (ok && (record.name === "chdir" || record.name === "fchdir")) {
			if (record.paths?.[0]) {
				current.value =
					(record.name === "fchdir" && filePath(record.descriptorPath) ? record.descriptorPath : undefined) ??
					resolvedCanonicalPath() ??
					record.paths[0];
			} else {
				unsafe = true;
				record.unsafeRecord = true;
				if (targetStarted)
					addBlockingTaint(record, "trace_incomplete", `trace_incomplete:probe:chdir_unproven:${record.name}`);
			}
		}
		if (ok) {
			// O_EXCL prevents linking this file. Its directory remains a lookup input.
			if (isOpen(record.name) && temporaryFile(record.file) && !record.pathErrors &&
				record.paths?.length === 1 && (openFlagsOf(record) & LINUX_O_EXCLUSIVE_TMPFILE) === LINUX_O_EXCLUSIVE_TMPFILE)
				record.unnamed = record.file;
			names.observe(record, resolvedCanonicalPath);
		}
		const tracedWrite = live.stepWriteOrAccess(record, targetStarted);
		if (tracedWrite) record.tracedWrite = tracedWrite;
		if (record.unsupported || record.incomplete || (ok && (fileIoctl(record) || unsafeCalls.has(record.name)))) {
			unsafe = true;
			record.unsafeRecord = true;
		}
		if (record.name === "image") targetStarted = true;
		if (liveProbeEnabled && targetStarted && !isRestartErrno(record.result)) {
			if (record.incomplete) addBlockingTaint(record, "trace_incomplete", `trace_incomplete:probe:${record.incomplete}`);
			const unsupportedTrigger = evaluateUnsupportedTrigger(
				record, ok, semanticRoots.length > 0 && !TWO_FD_COPY_CALLS.has(record.name),
				(p) => semanticRoots.some((r) => containsLogicalPath(r, p)), true,
			);
			if (unsupportedTrigger)
				addBlockingTaint(record, "unsupported_syscall", `unsupported_syscall:${unsupportedTrigger}`);
			if (ipcCalls.has(record.name)) addBlockingTaint(record, "ipc", `ipc:${record.name}`);
			const lockFailure = evaluateAdvisoryLockFailure(
				record,
				ok,
				false,
				(target) => live.ephemeralStates.get(target) === "file",
				names.created,
			);
			if (lockFailure) {
				if (lockFailure.kind === "conflict") {
					const conflict: LiveLockConflict = {
						path: lockFailure.target, syscall: record.name, result: lockFailure.result, order: record.order, at: record.at,
					};
					record.lockConflict = conflict;
					if (!live.lockConflicts.has(lockFailure.target)) live.lockConflicts.set(lockFailure.target, conflict);
				}
				addBlockingTaint(record, "ipc", `ipc:${lockFailure.detail}`, lockFailure.kind === "fatal");
			}
			if (ok && record.name === "socket" && record.args[0] === 16n) {
				const ep = endpoint(record.file);
				if (ep) netlinkSockets.add(ep);
			}
			const liveChannel = endpoint(record.anchors[0]);
			if (
				!isNetlinkOrHermeticCall(record, liveChannel, netlinkSockets, liveHermetic, livePrivateChannels) &&
				(((record.name === "connect" || record.name === "bind" || record.name === "sendto" || record.name === "sendmsg") &&
					record.addressFamily !== undefined && record.addressFamily !== 1) ||
					record.name === "listen" || record.name === "accept" || record.name === "accept4")
			) {
				addBlockingTaint(record, "network", "network");
			}
			live.stepStat(record);
		}
	}
	async function advance() {
		if (closed) throw new Error("execution trace closed");
		await native.readAsync();
		const fresh = native.journal.slice(offset);
		offset = native.journal.length;
		const owner = options.rootPid?.();
		if (owner) ownedPids.add(owner);
		const ready: BinaryRecord[] = [];
		const slice = createEventLoopSlice();
		for (const record of fresh) {
			const yieldPromise = slice();
			if (yieldPromise) await yieldPromise;
			if (owner && !ownedPids.has(record.pid)) continue;
			if (owner && record.child) ownedPids.add(record.child);
			if (options.launchPath) {
				if (
					!members.size &&
					record.name === "image" &&
					(record.image === options.launchPath || record.beforeExec?.operands.includes(options.launchPath))
				)
					members.add(record.pid);
				if (!members.has(record.pid)) continue;
				if (record.child) members.add(record.child);
			}
			appendGrouped(files, record.pid, record);
			if (record.child) parents.set(record.child, record.pid);
			if (record.name === "image" && record.previous && record.previous !== record.pid)
				replaced.add(record.previous);
			if (!record.pending) ready.push(record);
			else pending.add(record);
		}
		for (const record of pending)
			if (!record.pending) {
				pending.delete(record);
				ready.push(record);
			}
		ready.sort((a, b) => a.order - b.order);
		for (const record of ready) {
			const yieldPromise = slice();
			if (yieldPromise) await yieldPromise;
			consume(record);
		}
		if (fresh.length > 0 || ready.length > 0) version++;
		return tail;
	}
	const tail: TraceTail = {
		...live.view,
		get version() { return version; },
		get unsafe() { return unsafe || [...pending].some(isUnsafePendingRecord); },
		byPid: files, parents, replaced, pathUses,
		read() {
			if (!reading) {
				const current = advance().finally(() => {
					if (reading === current) reading = undefined;
				});
				return (reading = current);
			}
			return (queued ??= reading.then(
				() => {
					queued = undefined;
					return tail.read();
				},
				(error) => {
					queued = undefined;
					throw error;
				},
			));
		},
		async [Symbol.asyncDispose]() {
			closed = true;
			await reading?.catch(() => undefined);
			await queued?.catch(() => undefined);
			files.clear();
			pathUses.clear();
			parents.clear();
			replaced.clear();
			cwds.clear();
			names.clear();
			members.clear();
			pending.clear();
			live.clear();
		},
	};
	return tail;
}
const unsafeCalls = new Set(
	"mount umount2 move_mount pivot_root chroot setns unshare io_uring_setup io_submit setxattr lsetxattr fsetxattr removexattr lremovexattr fremovexattr".split(
		" ",
	),
);

const networkCalls = new Set(
	"socket socketpair connect bind listen shutdown accept accept4 sendto recvfrom sendmsg recvmsg sendmmsg recvmmsg getsockname getpeername getsockopt setsockopt".split(
		" ",
	),
);
const ipcCalls = new Set(
	"msgget msgsnd msgrcv msgctl semget semctl semop semtimedop shmat shmget shmdt shmctl mq_open mq_timedsend mq_timedreceive".split(
		" ",
	),
);
const confinedCalls = new Set(
	"setuid setgid setreuid setregid setgroups setresuid setresgid setfsuid setfsgid fsopen fsconfig fsmount fspick open_tree mount_setattr seccomp capget capset mount umount2 move_mount pivot_root chroot swapon swapoff reboot sethostname setdomainname kexec_load init_module finit_module delete_module unshare setns perf_event_open bpf userfaultfd keyctl add_key request_key ptrace process_vm_readv process_vm_writev open_by_handle_at name_to_handle_at quotactl acct lookup_dcookie io_setup io_submit io_uring_setup io_uring_enter io_uring_register personality".split(
		" ",
	),
);
const LINUX_ERRNO_ENOENT = -2;
const LINUX_ERRNO_ENOTDIR = -20;
const LINUX_ERRNO_ENODATA = -61;
const LINUX_ERRNO_EOPNOTSUPP = -95;
const READONLY_XATTR_SYSCALLS = new Set(["getxattr", "lgetxattr", "fgetxattr", "listxattr", "llistxattr", "flistxattr"]);
const unmodeled = new Set(
	"fgetxattr flistxattr fremovexattr fsetxattr getxattr lgetxattr listxattr llistxattr lremovexattr lsetxattr removexattr setxattr".split(
		" ",
	),
);
function isUnmodeledSyscall(record: BinaryRecord): boolean {
	if (READONLY_XATTR_SYSCALLS.has(record.name)) {
		if (
			record.result === LINUX_ERRNO_ENODATA ||
			record.result === LINUX_ERRNO_EOPNOTSUPP ||
			record.result === LINUX_ERRNO_ENOENT ||
			record.result === LINUX_ERRNO_ENOTDIR
		) {
			return false;
		}
		if ((record.name === "listxattr" || record.name === "llistxattr" || record.name === "flistxattr") && record.result === 0) {
			return false;
		}
		return true;
	}
	if (METADATA_MUTATORS.has(record.name) && record.result !== undefined && record.result < 0) {
		return false;
	}
	return unmodeled.has(record.name) || (record.name === "fallocate" && (record.args[1] ?? 0n) !== 0n);
}
const LINUX_O_CREAT = fsFlags.O_CREAT;
const LINUX_O_CREAT_EXCL = LINUX_O_CREAT | fsFlags.O_EXCL;
const LINUX_O_TMPFILE = 0o20200000;
const LINUX_O_EXCLUSIVE_TMPFILE = LINUX_O_TMPFILE | fsFlags.O_EXCL;
const LINUX_WRITE_OPEN = fsFlags.O_WRONLY | fsFlags.O_RDWR | LINUX_O_CREAT | fsFlags.O_TRUNC;
const LINUX_AT_REMOVEDIR = 0x200;
const LINUX_F_GETPIPE_SZ = 1032;
const LINUX_P_PID = 1n;
const LINUX_P_PIDFD = 3n;
const LINUX_CLONE_PIDFD = 0x1000n;
const EPHEMERAL_ESCAPE_CALLS = new Set([
	"symlink", "symlinkat", "mknod", "mknodat", "mount", "umount2", "move_mount",
]);
const EPHEMERAL_RENAME_CALLS = new Set(["rename", "renameat", "renameat2"]);
const EPHEMERAL_LINK_CALLS = new Set(["link", "linkat"]);
function isIgnoredDeviceTarget(target: string, stableDevices: readonly string[]): boolean {
	return stableDevices.includes(target) || /^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target);
}
function resolveExecutionRoot(
	byPid: ReadonlyMap<number, readonly BinaryRecord[]>,
	parents: ReadonlyMap<number, number>,
	target: string,
): { readonly pid: number; readonly start: number } | undefined {
	const candidates: { pid: number; start: number; depth: number }[] = [];
	for (const [pid, lines] of byPid) {
		const start = lines.findIndex(
			(record) => record.name === "image" && (record.paths?.includes(target) || record.image === target),
		);
		if (start < 0) continue;
		let parent = pid;
		const visited = new Set<number>();
		while (parents.has(parent) && !visited.has(parent)) {
			visited.add(parent);
			parent = parents.get(parent)!;
		}
		candidates.push({ pid, start, depth: visited.size });
	}
	candidates.sort((a, b) => a.depth - b.depth);
	return candidates[0]?.depth !== candidates[1]?.depth ? candidates[0] : undefined;
}
/** Select and order one resolved execution subtree once at a single drained sealing boundary. */
export async function selectExecutionSubtree(
	snap: TraceTail,
	root: { readonly pid: number; readonly start: number },
	signal?: AbortSignal,
	sealedChildren?: ReadonlyMap<number, SealedChildInterval>,
): Promise<ExecutionSubtreeSelection | undefined> {
	const { byPid, replaced } = snap;
	if (!byPid.has(root.pid)) return undefined;
	const slice = createEventLoopSlice(signal);
	const selected = new Map([[root.pid, root.start]]);
	const skippedPids = new Set<number>();
	const ordered: BinaryRecord[] = [];
	const incompleteProcesses: string[] = [];
	let unsafe = false;
	for (const [pid, start] of selected) {
		if (skippedPids.has(pid)) continue;
		const lines = byPid.get(pid);
		const sealed = sealedChildren?.get(pid);
		const skipAt =
			sealed?.skipAll && (pid !== root.pid ? sealed.start >= start : sealed.start > start)
				? sealed.start
				: -1;
		let terminated = false;
		if (lines) {
			for (let i = start; i < lines.length; i++) {
				if (i === skipAt) {
					for (const descPid of sealed!.pids) {
						if (descPid !== pid && !selected.has(descPid)) {
							selected.set(descPid, 0);
							skippedPids.add(descPid);
						}
					}
					terminated = true;
					break;
				}
				const yieldPromise = slice();
				if (yieldPromise) await yieldPromise;
				const record = lines[i]!;
				if (record.name === "terminated") terminated = true;
				if (record.child && !selected.has(record.child)) selected.set(record.child, 0);
				if (record.pending ? isUnsafePendingRecord(record) : record.unsafeRecord) unsafe = true;
				ordered.push(record);
			}
		}
		if (!replaced.has(pid) && !terminated) incompleteProcesses.push("process_exit_unproven:" + pid);
	}
	if (ordered.length > 1) ordered.sort((a, b) => a.order - b.order);
	const writes: TracedWrite[] = [];
	for (const record of ordered) if (!record.pending && record.tracedWrite) writes.push(record.tracedWrite);
	return { snap, root, selected, ordered, incompleteProcesses, writes, unsafe };
}
/**
 * Prove whether every non-device write in an execution subtree only touched paths that were
 * exclusively created, never escaped via rename/link, never touched outside the subtree, and
 * removed before exit. Caller must still confirm returned top-level paths are ENOENT on disk.
 */
export async function findEphemeralSubtreeWrites(
	snap: TraceTail,
	stableDevices: readonly string[],
	execution?: { readonly pid: number; readonly start: number },
	signal?: AbortSignal,
	pathFilter?: (target: string) => boolean,
	preselected?: ExecutionSubtreeSelection,
): Promise<Set<string> | undefined> {
	const { byPid } = snap;
	const slice = createEventLoopSlice(signal);
	let ordered: readonly BinaryRecord[] | undefined;
	let sourceWrites: readonly TracedWrite[] = snap.writes;
	if (execution) {
		const view =
			preselected?.snap === snap &&
			preselected.root.pid === execution.pid &&
			preselected.root.start === execution.start
				? preselected
				: await selectExecutionSubtree(snap, execution, signal);
		if (!view) return undefined;
		ordered = view.ordered;
		sourceWrites = view.writes;
	}
	const writtenPaths = new Set<string>();
	for (const write of sourceWrites) {
		if (!write.paths?.length) return undefined;
		for (const target of write.paths) {
			if (!isIgnoredDeviceTarget(target, stableDevices) && (!pathFilter || pathFilter(target)))
				writtenPaths.add(target);
		}
	}
	if (!writtenPaths.size) return writtenPaths;
	let relevant: readonly BinaryRecord[];
	if (ordered) {
		relevant = ordered;
	} else {
		const matched: BinaryRecord[] = [];
		for (const lines of byPid.values()) {
			for (const record of lines) {
				const yieldPromise = slice();
				if (yieldPromise) await yieldPromise;
				if (!record.paths?.length) {
					if (record.incomplete || record.unsupported || record.pending) return undefined;
					continue;
				}
				if (record.paths.some((p) => writtenPaths.has(p))) matched.push(record);
			}
		}
		if (matched.length > 1) matched.sort((a, b) => a.order - b.order);
		relevant = matched;
	}
	const states = new Map<string, "absent" | "file" | "dir">();
	const completed = new Set<string>();
	const createdObjects = new Set<string>();
	// A subtree owns all observations of a temporary name iff its count matches the full trace.
	const localUses = execution ? new Map<string, number>() : undefined;
	for (const record of relevant) {
		const yieldPromise = slice();
		if (yieldPromise) await yieldPromise;
		let touches = false;
		if (record.paths?.length) {
			for (const name of record.paths) {
				if (writtenPaths.has(name)) {
					touches = true;
					if (localUses) localUses.set(name, (localUses.get(name) ?? 0) + 1);
				}
			}
		}
		if (record.incomplete || record.unsupported || record.pending) {
			if (!record.paths?.length || touches) return undefined;
			continue;
		}
		if (!touches) continue;
		if (!stepEphemeralState(states, record, completed, writtenPaths, createdObjects)) return undefined;
	}
	for (const target of writtenPaths) {
		if (states.get(target) !== "absent" || !completed.has(target)) return undefined;
		if (localUses && localUses.get(target) !== snap.pathUses.get(target)) return undefined;
	}
	return writtenPaths;
}
/** Keep raw operands intact. A symlink may change the meaning of a following '..'. */
export function workspaceOperand(roots: readonly string[]) {
	const prefixes = roots.map((root) => root.length > 1 && root.endsWith("/") ? root.slice(0, -1) : root);
	return (name: string): string | undefined => {
		for (const root of prefixes) {
			if (name === root) return "";
			const prefix = root === "/" ? root : root + "/";
			if (name.startsWith(prefix)) return name.slice(prefix.length);
		}
	};
}
export async function observeExecution(
	source: Pick<TraceTail, "read">,
	executable: string,
	cwd: string,
	options: ExecutionObservationOptions = {},
): Promise<ExecutionObservation> {
	const preselected = options.subtree;
	const snap = preselected ? preselected.snap : await source.read();
	const { byPid, parents } = snap;
	const target = options.launchPath ?? path.posix.resolve(cwd, executable);
	const root = options.execution ?? resolveExecutionRoot(byPid, parents, target);
	if (!root || !byPid.has(root.pid))
		return {
			complete: false,
			paths: [],
			taints: ["trace_incomplete"],
			tracedProcesses: 0,
			incompleteReasons: [root ? "execution_trace_missing" : "target_exec_not_found"],
		};
	const view =
		preselected && preselected.root.pid === root.pid && preselected.root.start === root.start
			? preselected
			: (await selectExecutionSubtree(snap, root, undefined, options.sealedChildren))!;
	let sealedReadOrder: Map<number, number> | undefined;
	if (options.sealedChildren?.size) {
		for (const [childPid, info] of options.sealedChildren) {
			if (info.skipAll) continue;
			sealedReadOrder ??= new Map();
			const prev = sealedReadOrder.get(childPid);
			if (prev === undefined || info.startOrder < prev) sealedReadOrder.set(childPid, info.startOrder);
			for (const descPid of info.pids) if (descPid !== childPid) sealedReadOrder.set(descPid, 0);
		}
	}
	const slice = createEventLoopSlice();
	const { selected, ordered } = view;
	const incomplete = new Set<string>();
	for (const reason of view.incompleteProcesses) incomplete.add(reason);
	const taints = new Set<ProvenanceTaint>(["clock", "random"]);
	const diagnostics = new Set<string>();
	let truncated = false;
	const unsupported = (name: string) => {
		taints.add("unsupported_syscall");
		if (diagnostics.size < speculativeConfig().processReuse.diagnosticSyscalls)
			diagnostics.add(name.slice(0, speculativeConfig().processReuse.syscallNameCharacters));
		else if (!diagnostics.has(name)) truncated = true;
	};
	const roots = (options.guardFilesystemSemanticsWithin ?? []).map((name) => path.posix.resolve(name));
	const operand = workspaceOperand(roots);
	const externalRoots = (options.externalRoots ?? []).map((name) => path.posix.resolve(name));
	const externalOperand = workspaceOperand(externalRoots);
	const inExternalRoot = (name: string) =>
		externalRoots.length > 0 &&
		(externalOperand(name) !== undefined ||
			(!isNormalizedAbsolutePosix(name) && externalRoots.some((rootPath) => containsLogicalPath(rootPath, name))));
	const relative = (name: string) => {
		if (inExternalRoot(name)) return undefined;
		const matchedRoot = roots.find((rootPath) => containsLogicalPath(rootPath, name));
		if (matchedRoot === undefined) return undefined;
		if (isNormalizedAbsolutePosix(matchedRoot) && isNormalizedAbsolutePosix(name)) {
			if (matchedRoot === "/") return name === "/" ? "" : name.slice(1);
			return name === matchedRoot ? "" : name.slice(matchedRoot.length + 1);
		}
		return path.posix.relative(matchedRoot, name);
	};
	const rawRelativeCache = new Map<string, string | undefined>();
	const rawRelative = (name: string): string | undefined => {
		if (rawRelativeCache.has(name)) return rawRelativeCache.get(name);
		let res: string | undefined;
		const raw = operand(name);
		if (raw !== undefined) res = inExternalRoot(name) ? undefined : raw;
		else if (!isNormalizedAbsolutePosix(name)) res = relative(name);
		rawRelativeCache.set(name, res);
		return res;
	};
	const written = new Set<string>();
	const workspaceWrites = new Map<string, WorkspaceWriteRecord>();
	const observedAt = new Map<string, number>();
	const observedResolved = new Map<string, ObservedResolution>();
	const recordObservedAt = (target: string, bound: number) => {
		const rawLocal = rawRelative(target);
		if (rawLocal === undefined) return;
		const prev = observedAt.get(rawLocal);
		if (prev === Infinity) return;
		observedAt.set(rawLocal, bound === Infinity ? Infinity : Math.max(prev ?? 0, bound));
	};
	const recordResolution = (
		record: BinaryRecord,
		slot: number,
	): { readonly resolvedAbs?: string; readonly targetObject?: string } => {
		if (record.unnamed || namingKind(record.name) || slot !== 0) return {};
		if (isOpen(record.name)) {
			const key = objectKey(record.file);
			const matched = [
				...new Set(
					record.resolved
						.filter((e) => e.path && filePath(e.path) && objectKey(e.file) === key)
						.map((e) => e.path!),
				),
			];
			const targetObject = kernelObjectId(record.file);
			return {
				...(matched.length === 1 ? { resolvedAbs: matched[0] } : {}),
				...(targetObject ? { targetObject } : {}),
			};
		}
		if (record.resolved.length === 1) {
			const entry = record.resolved[0]!;
			const resolvedAbs = entry.path && filePath(entry.path) ? entry.path : undefined;
			const targetObject = kernelObjectId(entry.file);
			return { ...(resolvedAbs ? { resolvedAbs } : {}), ...(targetObject ? { targetObject } : {}) };
		}
		if (
			(isStat(record.name) || record.name === "getdents" || record.name === "getdents64") &&
			record.descriptorPath &&
			filePath(record.descriptorPath)
		)
			return { resolvedAbs: record.descriptorPath };
		const targetObject =
			record.anchors[0] &&
			(record.name.startsWith("descriptor_") ||
				record.name === "mmap" ||
				record.name.startsWith("write") ||
				record.name.startsWith("pwrite"))
				? kernelObjectId(record.anchors[0])
				: undefined;
		return targetObject ? { targetObject } : {};
	};
	const recordObservedFollow = (
		target: string,
		ok: boolean,
		resolution: { readonly resolvedAbs?: string; readonly targetObject?: string },
		follow = true,
	) => {
		const rawLocal = rawRelative(target);
		if (rawLocal === undefined) return;
		const key = `${follow ? 1 : 0}\0${rawLocal}`;
		const resolvedLocal = ok && resolution.resolvedAbs ? rawRelative(resolution.resolvedAbs) : undefined;
		const next: ObservedResolution =
			resolvedLocal !== undefined
				? { path: resolvedLocal }
				: ok && !resolution.resolvedAbs && resolution.targetObject
					? { object: resolution.targetObject }
					: { unresolved: true };
		observedResolved.set(key, mergeObservedResolution(observedResolved.get(key), next)!);
	};
	const external = new Set<string>();
	const sinks = new Map<string, BigIntStats | undefined>();
	const nonMetadata = new Map<
		string,
		{
			readonly path: string;
			role: DependencyRole;
			readonly follow: boolean;
			listed?: true;
			failure: "ENOENT" | "ENOTDIR" | undefined;
		}
	>();
	const listed = new Set<string>();
	const changed = new Set<string>();
	const nonRelatimeChanged = new Set<string>();
	const metadata = new Map<string, ObservedMetadataEntry>();
	const locks = new Map<string, boolean>();
	const privateChannels = new Set<string>();
	const unconnectedSockets = new Set<string>();
	const netlinkSockets = new Set<string>();
	const hermeticNet = options.hermeticNetwork ? new HermeticNetworkTracker() : undefined;
	const opened = new FileBindings();
	const openedPaths = new Set<string>();
	const recordOpened = (name: string) => {
		if (openedPaths.has(name)) return;
		openedPaths.add(name);
		// A descriptor can still be read until the owner exits, even across exec.
		const raw = operand(name);
		if (raw !== undefined) observedAt.set(raw, Infinity);
	};
	const output: { fd: 1 | 2; data: Buffer }[] = [];
	let outputBytes = 0;
	let lastOutputEnd = -Infinity;
	let streamMetadataObserved = false;
	const ephemeral = options.ephemeralPaths;
	const add = (name: string, role: DependencyRole, failure?: "ENOENT" | "ENOTDIR", follow = true) => {
		const key = `${follow ? 1 : 0}\0${name}`;
		const existing = nonMetadata.get(key);
		if (!existing) {
			nonMetadata.set(key, { path: name, role, follow, failure });
		} else {
			if (existing.role !== "executable") existing.role = role;
			if (existing.failure !== failure) existing.failure = undefined;
		}
	};
	const markListed = (name: string, follow = true) => {
		listed.add(name);
		const existing = nonMetadata.get(`${follow ? 1 : 0}\0${name}`);
		if (existing) existing.listed = true;
	};
	const writtenParents = new Set<string>();
	const copiedUpAncestors = new Set<string>();
	const markParent = (name: string) => {
		const dir = path.posix.dirname(name);
		writtenParents.add(dir);
		const localDir = relative(dir);
		if (localDir !== undefined) writtenParents.add(localDir);
		else if (options.privateUpper) {
			for (let anc = path.posix.dirname(dir); anc && anc !== "/" && !copiedUpAncestors.has(anc); anc = path.posix.dirname(anc)) {
				if (relative(anc) !== undefined) break;
				copiedUpAncestors.add(anc);
			}
		}
	};
	const recordWorkspaceWrite = (
		operands: readonly WorkspaceWriteOperand[],
		naming?: "symlink" | "rename" | "link",
		externalPeer?: true,
		unlinked?: true,
	) => {
		if (!operands.length) return;
		const record: WorkspaceWriteRecord = {
			operands,
			...(naming ? { naming } : {}),
			...(unlinked ? { unlinked } : {}),
			...(externalPeer ? { externalPeer } : {}),
		};
		const key = workspaceWriteRecordKey(record);
		if (!workspaceWrites.has(key)) workspaceWrites.set(key, record);
	};
	const mutation = (
		name: string,
		followFinal = true,
		resolution?: { readonly resolvedAbs?: string; readonly targetObject?: string },
	): WorkspaceWriteOperand | "external" | undefined => {
		markParent(name);
		if (ephemeral?.has(name)) return undefined;
		const local = relative(name);
		if (local !== undefined) {
			written.add(local);
			const resolvedPath =
				followFinal && resolution?.resolvedAbs ? rawRelative(resolution.resolvedAbs) : undefined;
			if (followFinal && resolution?.resolvedAbs && resolvedPath === undefined) {
				external.add(resolution.resolvedAbs);
			}
			const targetObject =
				followFinal && !(resolution?.resolvedAbs && resolvedPath === undefined)
					? resolution?.targetObject
					: undefined;
			return {
				path: rawRelative(name) ?? local,
				followFinal,
				...(resolvedPath !== undefined ? { resolvedPath } : {}),
				...(targetObject !== undefined ? { targetObject } : {}),
			};
		}
		external.add(name);
		return "external";
	};
	const controls = new Set([options.controlledSocket, options.dispatcherSocket].filter(Boolean));
	let controlledSocketUsed = false;
	let hasLocalPidfd = false;
	let hasExternalPidfd = false;
	let ipcFromLock = false;
	let ipcFromOther = false;
	let ipcDetail: string | undefined;
	const addNonLockIpc = (detail?: string) => {
		ipcFromOther = true;
		ipcDetail ??= detail;
		taints.add("ipc");
	};
	const streamFlags = new Map(options.outputEndpoints?.map((name, i) => [name, options.outputFlags?.[i]]));
	for (const record of ordered) {
		const yieldPromise = slice();
		if (yieldPromise) await yieldPromise;
		const { name, args, pid, result, anchors } = record;
		const ok = result !== undefined && result >= 0;
		const recordBound = record.endAt !== undefined ? Math.max(record.at, record.endAt) : Infinity;
		if (roots.length) {
			if (record.paths?.length) for (const target of record.paths) recordObservedAt(target, recordBound);
			if (record.socket?.startsWith("/")) recordObservedAt(record.socket, recordBound);
		}
		if (record.unsupported) {
			if (!record.unsupported.name) incomplete.add("unresolved_syscall_reference");
			unsupported(record.unsupported.name ?? "unresolved_syscall_reference");
			continue;
		}
		const emptyPathStat =
			(name === "statx" || name === "newfstatat") &&
			result === 0 &&
			record.pathErrors === 1 &&
			!record.operands[0] &&
			((args[name === "statx" ? 2 : 3] ?? 0n) & 0x1000n) !== 0n &&
			Boolean(record.descriptorPath) &&
			Boolean(record.anchors[0]) &&
			record.resolved.length === 0;
		if (record.pathErrors && !emptyPathStat)
			incomplete.add("unreadable_path:" + name);
		if (record.incomplete || (record.pending && !record.exec)) {
			incomplete.add(record.incomplete ?? "unfinished:" + name);
			continue;
		}
		if (isRestartErrno(result)) continue;
		if (record.exec || name === "forked" || name === "terminated") continue;
		if (name === "image") {
			if (record !== byPid.get(root.pid)?.[root.start] || !options.launchPath) {
				const targetObject = kernelObjectId(record.file);
				for (const file of record.paths ?? []) {
					recordObservedFollow(file, true, targetObject ? { targetObject } : {});
					add(file, "executable");
					recordOpened(file);
				}
			}
			continue;
		}
		const fd = Number(BigInt.asIntN(32, args[0] ?? 0n));
		const file = anchors[0];
		if (record.unnamed && !isOpen(name) && opened.get(objectKey(file)!) !== record.unnamed)
			incomplete.add("unowned_anonymous_file");
		if (TWO_FD_COPY_CALLS.has(name)) {
			const src = anchors[0];
			const dst = anchors[1];
			if (ok) {
				const srcEp = endpoint(src);
				if (srcEp) {
					const srcDest = options.outputEndpoints?.indexOf(srcEp) ?? -1;
					if (!privateChannels.has(srcEp) && srcDest < 0) {
						if ((src!.mode & 0xf000) === 0xc000) taints.add("network");
						else addNonLockIpc(`copy_src:${name}`);
					}
				} else if (src && (src.mode & 0xf000) === 0x8000) {
					const srcPath = opened.path(src);
					if (!srcPath) taints.add("untracked_fd");
					else if (!ephemeral?.has(srcPath)) {
						if (roots.length) recordObservedAt(srcPath, recordBound);
						const targetObject = kernelObjectId(src);
						recordObservedFollow(srcPath, true, targetObject ? { targetObject } : {});
						add(srcPath, "input");
					}
				}
				const dstEp = endpoint(dst);
				if (dstEp) {
					const dstDest = options.outputEndpoints?.indexOf(dstEp) ?? -1;
					if (dstDest >= 0) {
						if (options.captureOutput && result > 0) incomplete.add("output_bytes_unproven");
					} else if (!privateChannels.has(dstEp)) {
						if ((dst!.mode & 0xf000) === 0xc000) taints.add("network");
						else addNonLockIpc(`copy_dst:${name}`);
					}
				} else if (result > 0) {
					const dstPath = opened.path(dst) ?? record.paths?.[0];
					if (!dstPath) {
						taints.add("untracked_fd");
						incomplete.add("unresolved_fd_write");
					} else {
						const isDiscard = await isVerifiedDiscardDevice(dst, dstPath, sinks);
						if (!isDiscard) {
							const targetObject = kernelObjectId(dst);
							const op = mutation(dstPath, true, targetObject ? { targetObject } : undefined);
							if (op && op !== "external") recordWorkspaceWrite([op]);
						}
					}
				}
			}
			continue;
		}
		// A broker can confirm an earlier open after a live reader has consumed the fd use.
		const writes = writesFile(record);
		const bound =
			(writes || METADATA_MUTATORS.has(name)) &&
			!isOpen(name) &&
			!record.operands.some(Boolean) &&
			opened.path(file);
		const paths = record.paths?.length || !bound ? record.paths : [bound];
		if (bound && !record.paths?.length && roots.length) recordObservedAt(bound, recordBound);
		if (
			ok &&
			((writes && !((name === "splice" || name === "tee") && result === 0)) ||
				(name === "descriptor_write" && paths?.length))
		) {
			if (!paths?.length && !endpoint(file)) {
				taints.add("untracked_fd");
				incomplete.add("unresolved_fd_write");
			}
			const callOperands: WorkspaceWriteOperand[] = [];
			let sawExternal = false;
			const naming = namingKind(name);
			const unlinked =
				name === "unlink" || name === "unlinkat" || name === "rmdir" ? (true as const) : undefined;
			for (let slot = 0; slot < (paths?.length ?? 0); slot++) {
				const target = paths![slot]!;
				const sink = isOpen(name) ? record.file : ["descriptor_write", "write", "writev"].includes(name) ? file : undefined;
				if (await isVerifiedDiscardDevice(sink, target, sinks)) continue;
				// Reopening /dev/fd/N or /proc/*/fd/N writes to the referenced kernel object (e.g. a jobserver pipe), not a host path.
				if (sink && /^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target)) {
					const kind = sink.mode & 0xf000;
					if (kind === 0x1000 || kind === 0xc000) {
						const ep = endpoint(sink);
						if (!ep || (!privateChannels.has(ep) && !(options.outputEndpoints?.includes(ep) ?? false))) {
							if (kind === 0xc000) taints.add("network");
							else addNonLockIpc(`proc_fd:${name}:${target}`);
						}
						continue;
					}
					if (await isVerifiedDiscardDevice(sink, undefined, sinks)) continue;
				}
				const followFinal = operandFollowsFinal(record, slot);
				const resolution = followFinal && !naming ? recordResolution(record, slot) : undefined;
				const op = mutation(target, followFinal, resolution);
				if (op === "external") sawExternal = true;
				else if (op) callOperands.push(op);
			}
			recordWorkspaceWrite(callOperands, naming, naming && sawExternal ? true : undefined, unlinked);
		}
		const channel = endpoint(file) ?? (isStat(name) ? record.descriptorPath : undefined);
		const destination = channel ? (options.outputEndpoints?.indexOf(channel) ?? -1) : -1;
		const inheritedRegularOutput =
			(fd === 1 || fd === 2) &&
			Boolean(file && (file.mode & 0xf000) === 0x8000 && !opened.has(objectKey(file) ?? ""));
		if (name === "descriptor_read" || name === "descriptor_write") {
			if (channel) unconnectedSockets.delete(channel);
			if (
				name === "descriptor_read" &&
				(destination >= 0 || inheritedRegularOutput || (!options.outputEndpoints && (fd === 1 || fd === 2)))
			)
				streamMetadataObserved = true;
			if (channel && netlinkSockets.has(channel)) {
				taints.add("confinement_observation");
				continue;
			}
			if (
				channel &&
				!privateChannels.has(channel) &&
				destination < 0 &&
				(options.outputEndpoints ? true : fd === 0 || fd > 2)
			) {
				if ((file!.mode & 0xf000) === 0xc000) taints.add("network");
				else addNonLockIpc(`fd:${name}:fd=${fd}`);
			} else if (file && (file.mode & 0xf000) === 0x8000 && !opened.has(objectKey(file)!)) {
				taints.add("untracked_fd");
			}
			continue;
		}
		const socketQuery = socketQueryCalls.has(name);
		// Non-tty ioctl probes (isatty/TCGETS/TIOCGWINSZ returning -ENOTTY) yield identical results across pipes, sockets, regular files, and /dev/null.
		const nonTtyProbe =
			name === "ioctl" &&
			result === -25 &&
			(args[1] === 0x5401n || args[1] === 0x5413n || args[1] === 0x802c542an);
		if (
			!nonTtyProbe &&
			(destination >= 0 || inheritedRegularOutput || (!options.outputEndpoints && (fd === 1 || fd === 2))) &&
			(isStat(name) || streamMetaCalls.has(name) || socketQuery || result === -11)
		)
			streamMetadataObserved = true;
		if (ok) opened.observe(record);
		if (ok && isOpen(name) && !record.unnamed) for (const entry of paths ?? []) recordOpened(entry);
		if (isExec(name) && ok) for (const target of paths ?? []) recordOpened(target);
		if ((name === "pipe" || name === "pipe2" || name === "socketpair") && ok)
			for (const file of [record.file, record.second]) {
				const key = endpoint(file);
				if (key) privateChannels.add(key);
			}
		if (name === "connect" && record.addressFamily === 1 && record.socket?.startsWith("/")) {
			if (options.controlledSocket && record.socket === options.controlledSocket) controlledSocketUsed = true;
			if (ok && controls.has(record.socket) && channel) {
				privateChannels.add(channel);
				continue;
			}
			if (result === -2 || result === -111 || result === -13) {
				recordObservedFollow(record.socket, false, {});
				add(record.socket, "input", result === -2 ? "ENOENT" : undefined);
				continue;
			}
		}
		if (name === "socket" && ok) {
			const created = endpoint(record.file);
			if (created) {
				unconnectedSockets.add(created);
				if (args[0] === 16n) netlinkSockets.add(created);
			}
		}
		if (networkCalls.has(name) && name !== "socket") {
			const isOptionProbe =
				(name === "setsockopt" || name === "getsockopt") && Boolean(channel && unconnectedSockets.has(channel));
			if (!isOptionProbe && channel) unconnectedSockets.delete(channel);
			if (name === "bind" && record.addressFamily === 1 && record.socket?.startsWith("/") && (result === -2 || result === -20)) {
				recordObservedFollow(record.socket, false, {});
				add(record.socket, "input", result === -2 ? "ENOENT" : "ENOTDIR");
			}
			if (isOptionProbe) {
				/* Probing/configuring an unconnected socket descriptor performs no network communication. */
			} else if (isNetlinkOrHermeticCall(record, channel, netlinkSockets, hermeticNet, privateChannels)) {
				taints.add("confinement_observation");
			} else if (
				!(name === "socketpair" && args[0] === 1n) &&
				!(socketQuery && (destination >= 0 || (result === -88 && file))) &&
				!(
					channel &&
					privateChannels.has(channel) &&
					!privateChannelBlockedCalls.has(name) &&
					(name !== "sendto" || (args[4] === 0n && args[5] === 0n)) &&
					(name !== "sendmsg" || args[5] === 0n)
				)
			) {
				taints.add("network");
			}
		}
		if (ipcCalls.has(name)) addNonLockIpc(`syscall:${name}`);
		if (signalPidCalls.has(name)) {
			taints.add("pid_observation");
			if (name === "pidfd_send_signal") {
				const pidfd = Number(BigInt.asIntN(32, args[0] ?? -1n));
				if (!hasLocalPidfd || hasExternalPidfd || pidfd <= 2) addNonLockIpc(`signal:${name}`);
			} else if (!selected.has(Number(BigInt.asIntN(32, args[0]!)))) {
				addNonLockIpc(`signal:${name}:${Number(BigInt.asIntN(32, args[0]!))}`);
			}
		}
		if (name === "pidfd_open" && ok) {
			const target = Number(BigInt.asIntN(32, args[0] ?? -1n));
			if (target > 0 && selected.has(target)) hasLocalPidfd = true;
			else {
				hasExternalPidfd = true;
				addNonLockIpc(`pidfd_open:${target}`);
			}
		}
		if (name === "pidfd_getfd" && ok) {
			hasExternalPidfd = true;
			addNonLockIpc("pidfd_getfd");
		}
		if ((name === "clone" || name === "clone3") && ok && ((args[0] ?? 0n) & LINUX_CLONE_PIDFD) !== 0n)
			hasLocalPidfd = true;
		if ((name === "clone" || name === "clone3") && (args[0] ?? 0n) & 0x7e020080n)
			taints.add("confinement_observation");
		if (pidQueryCalls.has(name))
			taints.add("pid_observation");
		if (name === "wait4" && ok && result > 0) {
			taints.add("pid_observation");
			if (!selected.has(result)) addNonLockIpc(`wait4:${result}`);
		}
		if (name === "waitid" && ok) {
			taints.add("pid_observation");
			if (args[4] && args[4] !== 0n) taints.add("clock");
			if (args[0] === LINUX_P_PIDFD) {
				const pidfd = Number(BigInt.asIntN(32, args[1] ?? -1n));
				if (!hasLocalPidfd || hasExternalPidfd || pidfd <= 2) addNonLockIpc("waitid:pidfd");
			} else {
				const target = args[0] === LINUX_P_PID ? Number(BigInt.asIntN(32, args[1]!)) : 0;
				if (target <= 0 || !selected.has(target)) addNonLockIpc(`waitid:${target}`);
			}
		}
		if (
			name === "uname" &&
			ok &&
			(!options.platformFingerprint || record.utsFingerprint !== options.platformFingerprint)
		)
			unsupported(name);
		// The same live memory, load and CPU counters are exposed through procfs and sysfs.
		const schedRead =
			name === "sched_getaffinity" || name === "sched_getparam" || name === "sched_getscheduler";
		if (name === "sysinfo" || name === "getrusage" || schedRead) taints.add("clock");
		if (schedRead && args[0] !== 0n) {
			taints.add("pid_observation");
			if (!selected.has(Number(BigInt.asIntN(32, args[0]!)))) addNonLockIpc(`sched:${name}`);
		}
		if ((name === "sched_getscheduler" || name === "sched_getparam") && ok) {
			const target = args[0] === 0n ? pid : Number(BigInt.asIntN(32, args[0]!));
			const sched = options.scheduling;
			const expected = sched ? (target === root.pid ? sched : forkedProcessScheduling(sched)) : undefined;
			const schedProven =
				expected !== undefined &&
				selected.has(target) &&
				(sched!.policy & ~0x40000000) !== 6 &&
				!(sched!.resetOnFork === "unprobed" && target !== root.pid);
			if (
				!schedProven ||
				(name === "sched_getscheduler"
					? result !== expected.policy
					: record.lock === undefined || record.lock < 0 || record.lock !== expected.priority)
			)
				unsupported(name);
		}
		if (
			(name === "fadvise64" ||
				name === "fsync" ||
				name === "fdatasync" ||
				(name === "ioctl" && args[1] === LINUX_FIONREAD && (file?.mode ?? 0) >> 12 === 8)) &&
			!opened.has(objectKey(file) ?? "") &&
			!(channel && (fd <= 2 || privateChannels.has(channel)))
		)
			taints.add("untracked_fd");
		if (record.capabilityTarget && record.capabilityTarget !== pid) taints.add("pid_observation");
		if (name === "io_uring_setup" && result === -1) continue;
		if (
			!(name === "capget" && record.lock === 0 && ok) &&
			(confinedCalls.has(name) ||
				result === -1 ||
				result === -13 ||
				result === -30 ||
				(name === "prctl" && args[0] !== 15n && args[0] !== 16n && args[0] !== 0x53564d41n) ||
				((name === "prlimit64" || name === "getrlimit") && args[name === "prlimit64" ? 1 : 0] === 4n && ok))
		)
			taints.add("confinement_observation");
		const ephemeralXattr = METADATA_MUTATORS.has(name) && ok && Boolean(paths?.length && paths.every((target) => ephemeral?.has(target)));
		if (
			(!ephemeralXattr && evaluateUnsupportedTrigger(record, ok, false, () => false, false)) ||
			(name === "fallocate" && ok && !(paths?.length && (paths.every((target) => ephemeral?.has(target)) || opened.created.has(objectKey(file) ?? ""))))
		)
			unsupported(name);
		if (isOverlaySemanticFailure(record, roots.length > 0, (x) => relative(x) !== undefined)) {
			unsupported(name);
			incomplete.add("filesystem_semantics:" + name + ":" + pid);
		}
		if (
			options.captureOutput &&
			destination >= 0 &&
			ok &&
			result > 0 &&
			["write", "writev", "sendto", "sendmsg", "sendfile", "splice", "vmsplice"].includes(name)
		) {
			if (record.start < lastOutputEnd) incomplete.add("concurrent_output_order_unproven");
			lastOutputEnd = Math.max(lastOutputEnd, record.order);
			const chunks = record.output ?? [];
			const bytes = chunks.reduce((sum, b) => sum + b.length, 0);
			if (bytes !== result || (outputBytes += bytes) > speculativeConfig().processReuse.traceOutputBytes)
				incomplete.add("output_bytes_unproven");
			else
				output.push({
					fd: destination === 0 ? 1 : 2,
					data: chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks),
				});
		}
		const cmd = Number(args[1] ?? 0n);
		const lockCommand = name === "fcntl" && [5, 6, 7, 36, 37, 38].includes(cmd);
		const lockAttempt = classifyAdvisoryLock(record, true);
		if (lockAttempt) {
			const target = paths?.[0];
			if (ok && target && (!lockAttempt.query || record.lock === 2)) {
				if (!ephemeral?.has(target))
					locks.set(target, !!locks.get(target) || (name === "flock" ? !!(cmd & 2) : record.lock !== 0));
			} else {
				const lockFailure = evaluateAdvisoryLockFailure(record, ok, true, (p) => Boolean(ephemeral?.has(p)), opened.created);
				if (lockFailure) {
					if (lockFailure.kind === "conflict") ipcFromLock = true;
					else ipcFromOther = true;
					ipcDetail ??= lockFailure.detail;
					taints.add("ipc");
				}
			}
		}
		if (destination >= 0 && channel && ok && name === "ioctl" && cmd === 0x5421)
			streamFlags.set(channel, record.statusFlags);
		if (name === "fcntl" && !lockCommand && ![0, 1, 2, 1030].includes(cmd)) {
			const privatePipe = Boolean(channel && privateChannels.has(channel));
			if (cmd === LINUX_F_GETPIPE_SZ && privatePipe) {
				taints.add("descriptor_observation");
				taints.add("confinement_observation");
			} else {
				const known = opened.has(objectKey(file) ?? "") || fd <= 2 || destination >= 0 || privatePipe;
				if (![3, 4].includes(cmd) || !known) unsupported(name);
			}
			if (destination >= 0 && channel && ok) {
				const flags = streamFlags.get(channel);
				if (cmd === 3 && flags !== undefined && (flags & OUTPUT_STATUS_FLAG_MASK) !== (result & OUTPUT_STATUS_FLAG_MASK))
					incomplete.add("output_status_changed_outside_execution");
				if (cmd === 4) streamFlags.set(channel, record.statusFlags);
			}
		}
		if (name === "getdents" || name === "getdents64") {
			if (ok && paths?.length) {
				if (!ephemeral?.has(paths[0]!)) {
					recordObservedFollow(paths[0]!, true, recordResolution(record, 0));
					add(paths[0]!, "input");
					markListed(paths[0]!, true);
					taints.add("descriptor_observation");
				}
			} else if (ok) {
				unsupported(name);
				incomplete.add("unmodeled_metadata:" + name + ":" + pid);
			}
			continue;
		}
		const sealedFrom = sealedReadOrder?.get(pid);
		if (sealedFrom !== undefined && record.order >= sealedFrom) continue;
		if (isStat(name) && ok) {
			if (
				record.nullDevice || (record.unnamed && record.stat) ||
				(!paths?.length && file && (file.mode & 0xf000) !== 0x8000 && (file.mode & 0xf000) !== 0x4000)
			) {
				taints.add("descriptor_observation");
				continue;
			}
			if (!record.stat || !paths?.length) {
				unsupported(name);
				incomplete.add("unparsed_metadata:" + name + ":" + pid);
				continue;
			}
			const followSymlinks = operandFollowsFinal(record, 0);
			const statResolution = recordResolution(record, 0);
			for (const path of paths) {
				if (ephemeral?.has(path)) continue;
				recordObservedFollow(path, true, statResolution, followSymlinks);
				const key = [path, followSymlinks, record.stat.fields?.join(",")].join("\0");
				const relPath = relative(path);
				const afterWrite =
					external.has(path) ||
					(relPath !== undefined && written.has(relPath)) ||
					writtenParents.has(path) ||
					(relPath !== undefined && writtenParents.has(relPath)) ||
					copiedUpAncestors.has(path);
				const before = metadata.get(key);
				if (afterWrite && before) {
					if (copiedUpAncestors.has(path) && (before.stripped || !statEquals(before.stat, record.stat))) {
						taints.add("clock");
						taints.add("confinement_observation");
					}
					continue;
				}
				const alreadyNonAtime = before !== undefined && before.stripped;
				const nextAtime = statAtimeNs(record.stat);
				const sameMetadata =
					before !== undefined &&
					(alreadyNonAtime
						? statSameNonAtime(before.stat, record.stat) &&
							(nextAtime === undefined || before.atimeNs === undefined || nextAtime >= before.atimeNs)
						: statEquals(before.stat, record.stat));
				let relatimeAdvance = false;
				if (before && !sameMetadata) {
					if (statSelfRelatime(before.stat, record.stat, openedPaths.has(path) || listed.has(path), before.atimeNs)) {
						taints.add("clock");
						metadata.set(
							key,
							new ObservedMetadataEntry(
								path, followSymlinks, before.stat, undefined,
								afterWrite ? true : undefined, true, nextAtime,
							),
						);
						continue;
					}
					changed.add(path);
					relatimeAdvance = statSelfRelatime(before.stat, record.stat, before.relatimeArmed === true, before.atimeNs);
					if (!relatimeAdvance) {
						nonRelatimeChanged.add(path);
					}
				}
				if (alreadyNonAtime && sameMetadata) {
					before.overrideAtimeNs = nextAtime ?? before.overrideAtimeNs;
					continue;
				}
				metadata.set(
					key,
					new ObservedMetadataEntry(
						path, followSymlinks, record.stat,
						relatimeAdvance ? true : record.stat.relatimeArmed,
						afterWrite ? true : undefined, false, undefined,
					),
				);
			}
			continue;
		}
		if (record.operands.length && !paths) incomplete.add("unresolved_pathname:" + name + ":" + pid);
		const createPath = writesFile(record) && isCreatePathCall(record);
		const failure =
			result === -20
				? "ENOTDIR"
				: paths?.length === 1 && result === -2 && !createPath
					? "ENOENT"
					: undefined;
		if (name === "fcntl" || name === "flock" || name === "fsync" || name === "fdatasync" || name === "statfs" || name === "fstatfs") continue;
		if (
			result === -2 &&
			paths?.length === 1 &&
			createPath &&
			paths[0]!.startsWith("/") &&
			paths[0]! !== "/" &&
			!paths[0]!.endsWith("/") &&
			!paths[0]!.endsWith("/..")
		) {
			// A create-if-absent syscall failing with ENOENT proves the parent directory is absent.
			const parent = path.posix.dirname(paths[0]!);
			if (!ephemeral?.has(parent)) {
				recordObservedFollow(parent, false, {}, true);
				add(parent, "input", "ENOENT", true);
			}
			continue;
		}
		for (let slot = 0; slot < (paths?.length ?? 0); slot++) {
			const file = paths![slot]!;
			if (ephemeral?.has(file)) continue;
			const obsFollow = operandFollowsFinal(record, slot);
			recordObservedFollow(file, ok, ok ? recordResolution(record, slot) : {}, obsFollow);
			add(file, isExec(name) ? "executable" : "input", failure, obsFollow);
			if (
				(result === -39 || result === -17) &&
				["rmdir", "unlinkat", "rename", "renameat", "renameat2"].includes(name)
			)
				markListed(file, obsFollow);
		}
	}
	let outputStatusFlags: readonly [number, number] | undefined;
	if (options.outputFlags && options.outputEndpoints?.length === 2) {
		const finalFlags: number[] = [];
		for (const name of options.outputEndpoints) {
			const flags = streamFlags.get(name);
			if (flags === undefined) {
				incomplete.add("output_status_changed_during_execution");
				break;
			}
			finalFlags.push(flags & OUTPUT_STATUS_FLAG_MASK);
		}
		if (
			finalFlags.length === 2 &&
			(finalFlags[0] !== (options.outputFlags[0] & OUTPUT_STATUS_FLAG_MASK) ||
				finalFlags[1] !== (options.outputFlags[1] & OUTPUT_STATUS_FLAG_MASK))
		)
			outputStatusFlags = [finalFlags[0]!, finalFlags[1]!];
	}
	for (const pid of selected.keys())
		for (const item of options.brokeredWrites?.(pid) ?? []) {
			if (ephemeral?.has(item)) continue;
			if (path.posix.isAbsolute(item)) external.add(item);
			else written.add(item);
		}
	const ephemeralAbsences: string[] = [];
	if (ephemeral?.size) {
		for (const target of ephemeral) {
			if (!ephemeral.has(path.posix.dirname(target))) {
				recordObservedFollow(target, false, {});
				add(target, "input", "ENOENT");
				ephemeralAbsences.push(target);
			}
		}
	}
	// Only recorded metadata changes need to be classified against writes.
	const clearChanged = (name: string) => {
		changed.delete(name);
		changed.delete(path.posix.dirname(name));
	};
	if (changed.size) for (const name of external) clearChanged(name);
	if (changed.size && copiedUpAncestors.size) {
		for (const anc of copiedUpAncestors) {
			if (changed.delete(anc)) {
				taints.add("clock");
				taints.add("confinement_observation");
			}
		}
	}
	if (changed.size && ephemeral) for (const name of ephemeral) clearChanged(name);
	for (const name of written) {
		if (!changed.size) break;
		for (const root of roots) clearChanged(path.posix.join(root, name));
	}
	const metadataChanges = [...changed].sort();
	const relatimeMetadataChanges = metadataChanges.filter((name) => !nonRelatimeChanged.has(name));
	const metadataPaths: Extract<ObservedProcessPath, { role: "metadata" }>[] = [];
	for (const entry of metadata.values()) {
		if (entry.relatimeArmed && statHasNonAtime(entry.stat) && (openedPaths.has(entry.path) || listed.has(entry.path))) {
			taints.add("clock");
			entry.stripped = true;
			entry.relatimeArmed = undefined;
			entry.overrideAtimeNs = undefined;
		}
		metadataPaths.push(entry);
	}
	if (incomplete.size) taints.add("trace_incomplete");
	return {
		complete: !incomplete.size,
		paths: [
			...[...nonMetadata.values()].map((entry) => ({
				path: entry.path,
				role: sharedObjectRole(entry.path, entry.role),
				...(entry.listed ? { listed: true as const } : {}),
				...(!entry.follow ? { followSymlinks: false as const } : {}),
				...(entry.failure ? { lookupFailure: entry.failure } : {}),
			})),
			...metadataPaths,
		].sort((a, b) => a.path.localeCompare(b.path)),
		taints: [...taints].sort(),
		pids: [...selected.keys()],
		tracedProcesses: selected.size,
		incompleteReasons: [...incomplete].sort(),
		streamMetadataObserved,
		...(outputStatusFlags ? { outputStatusFlags } : {}),
		...(controlledSocketUsed ? { controlledSocketUsed: true } : {}),
		...(options.captureOutput ? { output } : {}),
		...(diagnostics.size ? { unsupportedSyscalls: [...diagnostics].sort() } : {}),
		...(truncated ? { unsupportedSyscallsTruncated: true } : {}),
		...(metadataChanges.length ? { metadataChanges } : {}),
		...(relatimeMetadataChanges.length ? { relatimeMetadataChanges } : {}),
		...(openedPaths.size ? { opened: [...openedPaths].sort() } : {}),
		written: [...written].sort(),
		...(workspaceWrites.size ? { workspaceWrites: [...workspaceWrites.values()] } : {}),
		...(observedAt.size ? { observedAt } : {}),
		...(observedResolved.size ? { observedResolved } : {}),
		external: [...external].sort(),
		...(ephemeralAbsences.length ? { ephemeralAbsences: ephemeralAbsences.sort() } : {}),
		...(() => {
			const parents = [...new Set([...writtenParents, ...copiedUpAncestors])]
				.filter((dir) => dir.startsWith("/") && relative(dir) === undefined)
				.sort();
			return parents.length ? { externalWrittenParents: parents } : {};
		})(),
		locks: [...locks].map(([path, exclusive]) => ({ path, exclusive })),
		...(hermeticNet?.fixedPorts.size
			? { hermeticFixedPorts: [...hermeticNet.fixedPorts].sort((a, b) => a - b) }
			: {}),
		...(ipcFromLock && !ipcFromOther ? { transientIpcOnly: true as const } : {}),
		...(ipcDetail ? { ipcDetail } : {}),
	};
}

/** Whether writes reached `targets` within [since, until], or held one open to write by `until`. An unresolvable write counts. */
export function writesWithin(
	writes: readonly TracedWrite[],
	targets: ReadonlySet<string>,
	since: number,
	until: number,
): boolean {
	return writes.some(
		({ paths, at, endAt, opened }) =>
			at <= until && (opened || (endAt ?? at) >= since) && (!paths || paths.some((target) => targets.has(target))),
	);
}
function sharedObjectRole(observedPath: string, role: DependencyRole): DependencyRole {
	return role === "input" && /(?:^|\/)lib[^/]*\.so(?:\.|$)/.test(observedPath) ? "shared_object" : role;
}

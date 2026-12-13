import type { BigIntStats } from "node:fs";
import { lstat } from "node:fs/promises";
import path from "node:path";
import { speculativeConfig } from "./config-schema.ts";
import {
	composeUnixTimestampNs,
	FILESYSTEM_OBSERVATION_FIELDS,
	NON_ATIME_OBSERVATION_FIELDS,
	type FilesystemObservationField,
	filesystemObservationDigest,
} from "./filesystem-evidence.ts";
import { type Sha256Digest, containsLogicalPath, createEventLoopSlice, sha256Digest, stableEqual } from "./primitives.ts";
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
			/** Uniform non-writing lookup error; the dependency walker must independently prove the failing component. */
			readonly lookupFailure?: "ENOENT" | "ENOTDIR" | "EACCES";
	  }
	| ({
			readonly path: string;
			readonly role: "metadata";
			readonly followSymlinks: boolean;
			readonly afterWrite?: true;
	  } & StatObservation);
export interface ExecutionObservation {
	readonly streamMetadataObserved?: boolean;
	readonly stderrMetadataObserved?: boolean;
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
	/** Bounded diagnostic names only; never dependency evidence or a completeness condition. */
	readonly unsupportedSyscalls?: readonly string[];
	readonly unsupportedSyscallsTruncated?: true;
	/** Workspace paths, relative to it, the traced processes created, removed, renamed or opened to write. */
	readonly written?: readonly string[];
	/** Paths outside the workspace it wrote, which a private branch took. */
	readonly external?: readonly string[];
	/** Locks it took without waiting, or found free: each holds while no one else holds one. */
	readonly locks?: readonly {
		readonly path: string;
		readonly exclusive: boolean;
	}[];
	/** Successful xattr writes whose surviving files must be proven xattr-free (e.g. minimal POSIX ACL -> mode only). */
	readonly deferredXattrWrites?: readonly {
		readonly name: string;
		readonly target: string;
		readonly follow: boolean;
	}[];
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
	/** These original records already belong to child evidence imported by the caller. */
	readonly fileEvidence?: (record: object) => boolean;
	/** The session's private branch, where a descriptor on a copy shows the copy: it stands for the host path it shadows. */
	readonly privateUpper?: string;
	/** Bounded prefix lookup for running work; its evidence is always incomplete. */
	readonly previewBytes?: number;
	/**
	 * Workspace roots whose driver-specific unsupported errors must invalidate adoption. This keeps
	 * a COW substrate from changing a command result when the Actor filesystem supports the syscall.
	 */
	readonly guardFilesystemSemanticsWithin?: readonly string[];
	/** The capture sockets serving the traced command's output (`socket:[inode]`): naming them reveals no outside peer. */
	readonly outputEndpoints?: readonly string[];
	/** Paths proven to be exclusively created and removed within this execution with zero net host effect. */
	readonly ephemeralPaths?: ReadonlySet<string>;
	/** Per-exec AT_EXECFN restoration proofs recorded by held-exec, keyed by broker seccomp notification ID. */
	readonly restoredExecs?: ReadonlyMap<bigint, { readonly pid: number; readonly previous: number; readonly conflict?: boolean }>;
	/** Directories created earlier in the enclosing session trace (proving O_CREAT targets inside them are new). */
	readonly enclosingCreatedDirs?: ReadonlySet<string>;
}
// Linux x86-64 syscall numbers carried by the collector ABI.
// Each row starts at its first Linux x86-64 syscall number. Gaps have no entry.
const syscallNames: Readonly<Record<number, string>> = Object.fromEntries(
	`0 read write open close stat fstat lstat
8 lseek mmap mprotect
16 ioctl pread64 pwrite64 readv writev access pipe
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
function endpoint(file?: FileIdentity) {
	const type = file && file.mode & 0xf000;
	if (type === 0x1000 || type === 0xc000)
		return (type === 0x1000 ? "pipe" : "socket") + ":[" + file!.inode + "]";
}
function outputEndpoint(file?: FileIdentity) {
	const stream = endpoint(file);
	if (stream) return stream;
	if (file && (file.mode & 0xf000) === 0x8000)
		return "file:" + linuxDevice(BigInt(file.device >>> 20), BigInt(file.device & 0xfffff)) + ":" + file.inode;
}
type BinaryRecord = {
	pid: number;
	at: number;
	start: number;
	order: number;
	name: string;
	args: bigint[];
	layout: number;
	operands: (string | undefined)[];
	anchors: (FileIdentity | undefined)[];
	resolved: { path: string; file?: FileIdentity }[];
	result?: number;
	file?: FileIdentity;
	second?: FileIdentity;
	lock?: number;
	paths?: string[];
	child?: number;
	childTgid?: number;
	parentTgid?: number;
	sharedFiles?: boolean;
	sharedFS?: boolean;
	previous?: number;
	broker?: boolean;
	image?: string;
	socket?: string;
	addressFamily?: number;
	output?: Buffer[];
	stat?: StatObservation;
	nullDevice?: boolean;
	capabilityTarget?: number;
	statusFlags?: number;
	pathErrors?: number;
	incomplete?: string;
	pending?: boolean;
	notified?: boolean;
	response?: { readonly valid: boolean; readonly expected?: number };
	returned?: boolean;
	virtual?: string;
	descriptorPath?: string;
	unsupported?: { name?: string };
	utsFingerprint?: Sha256Digest;
	beforeExec?: BinaryRecord;
	exec?: boolean;
	projectedElf?: boolean;
	projectedExecId?: bigint;
};
type TraceFile = { pid: number; lines: BinaryRecord[] };
type StatObservation = {
	readonly digest: Sha256Digest;
	readonly fields?: readonly FilesystemObservationField[];
	readonly atimeNs?: bigint;
	readonly nonAtimeDigest?: Sha256Digest;
	readonly relatimeArmed?: boolean;
	readonly nonSymlink?: boolean;
};
function isSelfRelatimeAdvance(
	before: Pick<StatObservation, "atimeNs" | "nonAtimeDigest">,
	after: Pick<StatObservation, "atimeNs" | "nonAtimeDigest">,
	selfOpened: boolean,
): boolean {
	return (
		selfOpened &&
		before.nonAtimeDigest !== undefined &&
		before.nonAtimeDigest === after.nonAtimeDigest &&
		before.atimeNs !== undefined &&
		after.atimeNs !== undefined &&
		after.atimeNs > before.atimeNs
	);
}
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
function pathname(bytes: Buffer) {
	const value = decoder.decode(bytes.at(-1) === 0 ? bytes.subarray(0, -1) : bytes);
	if (value.includes("\0")) throw new Error("invalid execution pathname");
	return value;
}
function isKernelRestartErrno(result: number | undefined): boolean {
	return result === -512 || result === -513 || result === -514 || result === -516;
}
function isStat(name: string) {
	return name === "fstat" || name === "newfstatat" || name === "statx" || name === "stat" || name === "lstat";
}
function isOpen(name: string) {
	return name === "openat" || name === "open" || name === "openat2" || name === "creat";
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
/** One kernel fence ends on a record boundary. Individual file reads can split either header or body. */
function* executionFrames(chunks: Iterable<Buffer>, maxBody: number) {
	let carry: Buffer | undefined;
	for (const chunk of chunks) {
		const bytes: Buffer = carry ? Buffer.concat([carry, chunk]) : chunk;
		let start = 0;
		while (bytes.length - start >= 48) {
			const size = bytes.readUInt32LE(start + 40);
			if (size > maxBody) throw new Error("invalid execution record envelope");
			const end = start + Math.ceil((48 + size) / 8) * 8;
			if (end > bytes.length) break;
			yield bytes.subarray(start, end);
			start = end;
		}
		carry = start === bytes.length ? undefined : Buffer.from(bytes.subarray(start));
	}
	if (carry) throw new Error("truncated execution record");
}
export function executionRecords(read: () => Iterable<Buffer>, privateUpper?: string) {
	const journal: BinaryRecord[] = [];
	const unsupportedCalls = new Map<bigint, { name?: string }>();
	const calls = new Map<bigint, BinaryRecord>();
	const executing = new Map<number, BinaryRecord>();
	const inputs = new Map<
		string,
		{ image?: string; sealed: boolean; links: readonly (readonly [string, string])[] }
	>();
	const inputFrames = new Map<bigint, { chunks: Buffer[]; bytes: number }>();
	const epoch = Date.now() - Number(process.hrtime.bigint()) / 1e6;
	let failure: Error | undefined;
	let domain: bigint | undefined;
	let activeRead: Promise<void> | undefined;
	const complete = (id: bigint, record: BinaryRecord) => {
		if (!record.returned || (record.notified && !record.response)) return;
		if (
			record.response &&
			(!record.response.valid ||
				(record.response.expected !== undefined && record.result !== record.response.expected))
		)
			record.incomplete = "native_metadata_response_changed";
		record.pending = false;
		calls.delete(id);
	};
	const fail = (error: unknown): never => {
		journal.length = 0;
		unsupportedCalls.clear();
		calls.clear();
		executing.clear();
		inputs.clear();
		inputFrames.clear();
		throw (failure = error instanceof Error ? error : new Error(String(error)));
	};
	const processFrame = (
		frame: Buffer,
		nativeBuild: ReturnType<typeof speculativeConfig>["nativeBuild"],
		processReuse: ReturnType<typeof speculativeConfig>["processReuse"],
	) => {
		const owner = frame.readBigUInt64LE(0);
		const task = frame.readBigUInt64LE(8);
		const stamp = Number(frame.readBigUInt64LE(16)) / 1e6;
		const id = frame.readBigUInt64LE(24);
		const kind = Number(frame.readBigUInt64LE(32));
		const size = frame.readUInt32LE(40);
		const error = frame.readInt32LE(44);
		domain ??= owner;
		if (!id || !task || owner !== domain) throw new Error("invalid execution record envelope");
		const body = frame.subarray(48, 48 + size);
		const pid = Number(task & 0xffffffffn);
		if (kind === 10 || kind === 11 || kind === 138 || kind === 139) {
			let pendingFrame = inputFrames.get(id);
			if (error || !size || !!pendingFrame !== ((kind & 127) === 11))
				throw new Error("invalid native input frame");
			if (!pendingFrame) inputFrames.set(id, (pendingFrame = { chunks: [], bytes: 0 }));
			pendingFrame.bytes += size;
			pendingFrame.chunks.push(Buffer.from(body));
			if (
				pendingFrame.bytes > nativeBuild.domainInputBytes ||
				inputFrames.size > nativeBuild.domainInputFrames
			)
				throw new Error("native input record exceeds its bound");
			if (!(kind & 128)) return;
			const row = JSON.parse(decoder.decode(Buffer.concat(pendingFrame.chunks))) as {
				path: string;
				image?: string;
				sealed?: boolean;
				ambiguous?: boolean;
				links?: [string, string][];
			};
			inputFrames.delete(id);
			if (typeof row.path !== "string" || !path.posix.isAbsolute(row.path) || row.path.includes("\0"))
				throw new Error("invalid native input pathname");
			const previous = inputs.get(row.path);
			if (row.ambiguous === true) {
				if (previous) inputs.set(row.path, { sealed: false, links: [] });
				return;
			}
			if (
				typeof row.image !== "string" ||
				!/^[0-9a-f]{16}$/.test(row.image) ||
				typeof row.sealed !== "boolean" ||
				!Array.isArray(row.links) ||
				row.links.length > speculativeConfig().filesystem.maxSymlinkDepth ||
				row.links.some(
					(link) =>
						!Array.isArray(link) ||
						link.length !== 2 ||
						typeof link[0] !== "string" ||
						!path.posix.isAbsolute(link[0]) ||
						typeof link[1] !== "string" ||
						link.some((value) => value.includes("\0")),
				)
			)
				throw new Error("invalid native input index");
			if (!previous && inputs.size >= processReuse.maxObservedInputs)
				throw new Error("native input index exceeds its bound");
			const agreeing = previous?.image === row.image && stableEqual(previous.links, row.links);
			if (agreeing && previous!.sealed === row.sealed) return;
			inputs.set(
				row.path,
				previous && !agreeing
					? { sealed: false, links: [] }
					: { image: row.image, sealed: row.sealed, links: row.links },
			);
			return;
		}
		const append = (name: string): BinaryRecord => {
			if (journal.length >= processReuse.maxTraceRecords) throw new Error("execution_record_limit");
			const record: BinaryRecord = {
				pid,
				start: stamp,
				order: stamp,
				at: epoch + stamp,
				name,
				layout: 0,
				args: [],
				anchors: [],
				operands: [],
				resolved: [],
			};
			journal.push(record);
			return record;
		};
		if (kind === 26 || kind === 27) {
			if (error || size !== (kind === 26 ? 8 : 0)) throw new Error("invalid unsupported syscall record");
			let call = unsupportedCalls.get(id);
			if (!call) unsupportedCalls.set(id, (call = {}));
			if (kind === 26) {
				if (call.name) throw new Error("duplicate unsupported syscall definition");
				const nr = body.readBigUInt64LE();
				call.name = syscallNames[Number(nr)] ?? "syscall_" + nr;
			}
			append("unsupported_syscall").unsupported = call;
			return;
		}
		if (kind === 24 && !error && size === 32) {
			const record = append(body.readUInt32LE(28) ? "descriptor_write" : "descriptor_read");
			record.anchors = [identity(body, 0)];
			record.args = [BigInt(body.readUInt32LE(24))];
			record.result = 0;
			return;
		}
		if (kind === 13 || kind === 14 || kind === 15 || kind === 12) {
			if (error) throw new Error("unreadable execution lifecycle record");
			if (kind === 13 && size === 16) {
				const event = append("forked");
				event.child = body.readUInt32LE();
				event.parentTgid = Number(task >> 32n);
				event.childTgid = body.readUInt32LE(4);
				event.sharedFiles = Boolean(body.readUInt32LE(12));
				event.sharedFS = Boolean(body.readUInt32LE(8));
			} else if (kind === 14 && size > 32) {
				const event = append("image");
				event.file = identity(body, 0);
				event.previous = body.readUInt32LE(24);
				event.broker = Boolean(body.readUInt32LE(28));
				event.image = physicalName(pathname(body.subarray(32)), privateUpper);
				event.beforeExec = executing.get(event.previous);
				if (event.beforeExec) {
					event.beforeExec.exec = true;
					event.incomplete = event.beforeExec.incomplete;
				}
				executing.delete(event.previous);
			} else if (kind === 15 && size === 4) {
				append("terminated").result = body.readInt32LE();
				executing.delete(pid);
			} else if (kind === 12 && size === 16) {
				const name = syscallNames[Number(body.readBigUInt64LE())];
				if (!name) throw new Error("unknown PID observation");
				append(name).result = Number(body.readBigInt64LE(8));
			} else throw new Error("invalid execution lifecycle record");
			return;
		}
		if (kind === 16) {
			if (error || size !== 104 || calls.has(id)) throw new Error("invalid execution call");
			const name = syscallNames[body.readUInt32LE()];
			if (!name) throw new Error("unknown execution syscall " + body.readUInt32LE());
			const record = append(name);
			record.pending = true;
			record.layout = body.readUInt32LE(4);
			record.args = [
				body.readBigUInt64LE(8),
				body.readBigUInt64LE(16),
				body.readBigUInt64LE(24),
				body.readBigUInt64LE(32),
				body.readBigUInt64LE(40),
				body.readBigUInt64LE(48),
			];
			record.anchors = [identity(body, 56), identity(body, 80)];
			calls.set(id, record);
			if (isExec(name)) executing.set(pid, record);
			return;
		}
		const record = calls.get(id);
		if (!record) throw new Error("execution record has no matching entry");
		if (error) {
			if (kind === 17 || kind === 18) {
				record.pathErrors = (record.pathErrors ?? 0) | (1 << (kind - 17));
				return;
			}
			record.incomplete = "unreadable_execution_record:" + record.name;
			if (kind === 20 || kind === 6) {
				record.returned = true;
				complete(id, record);
			}
			return;
		}
		if (kind === 17 || kind === 18) {
			record.operands[kind - 17] = pathname(body);
			record.pathErrors = (record.pathErrors ?? 0) & ~(1 << (kind - 17));
		} else if (kind === 23 && size > 24)
			record.resolved.push({
				path: physicalName(pathname(body.subarray(24)), privateUpper),
				file: identity(body, 0),
			});
		else if (kind === 22 && size >= 2) {
			record.addressFamily = body.readUInt16LE();
			if (record.addressFamily === 1) {
				const end = body.indexOf(0, 2);
				record.socket = pathname(body.subarray(2, end < 0 ? size : end));
			}
		} else if (kind === 21) (record.output ??= []).push(Buffer.from(body));
		else if (kind === 25 && isExec(record.name)) {
			if (size === 9 && body[0] === 1) {
				record.projectedElf = true;
				record.projectedExecId = body.readBigUInt64LE(1);
			} else if (!size) record.incomplete = "exec_projection_unproven";
			else throw new Error("unexpected execution frame " + kind);
		}
		else if (
			kind === 0 &&
			size === 80 &&
			body.readUInt32LE(8) === record.pid &&
			syscallNames[body.readUInt32LE(16)] === record.name &&
			!record.notified
		)
			record.notified = true;
		else if (kind === 1 || kind === 7) {
			const value = physicalName(pathname(body), privateUpper);
			if (kind === 1) record.virtual = value;
			else record.descriptorPath = value;
		} else if (kind === 4 && size === 24 && !record.response) {
			const flags = body.readUInt32LE(20);
			const responseError = body.readInt32LE(16);
			record.response =
				flags > 1 || responseError > 0
					? { valid: false }
					: flags & 1
						? { valid: true }
						: { valid: true, expected: responseError || Number(body.readBigInt64LE(8)) };
			complete(id, record);
		} else if (kind === 5 || kind === 9) {
			if (kind === 5) {
				if (!(record.returned && isKernelRestartErrno(record.result)))
					record.incomplete = "native_metadata_rejected";
			} else if (!record.exec) record.incomplete = "interrupted_execution_call:" + record.name;
			record.pending = false;
			calls.delete(id);
		} else if (kind === 20 && size === 64 && !record.returned) {
			record.result = Number(body.readBigInt64LE());
			record.file = identity(body, 8);
			record.second = identity(body, 32);
			record.lock = body.readInt32LE(56);
			if (record.name === "capget") record.capabilityTarget = body.readUInt32LE(60);
			if (record.name === "ioctl" || record.name === "fcntl")
				record.statusFlags = body.readUInt32LE(60);
			record.returned = true;
			record.order = stamp;
			complete(id, record);
		} else if (
			kind === 6 &&
			size >= 32 &&
			!record.returned &&
			syscallNames[Number(body.readBigUInt64LE())] === record.name &&
			body.readUInt32LE(24) === size - 32
		) {
			record.result = Number(body.readBigInt64LE(8));
			if (record.result === 0 && record.name === "uname") {
				if (size !== 32 + UTSNAME_BYTES) throw new Error("invalid uname result");
				record.utsFingerprint = sha256Digest(body.subarray(32));
			}
			if (record.result === 0 && isStat(record.name)) {
				const stat = body.subarray(32);
				const extended = record.name === "statx";
				if (stat.length !== (extended ? 256 : 144)) throw new Error("invalid stat ABI");
				record.stat = nativeStatObservation(stat, extended);
				record.nullDevice =
					((extended ? stat.readUInt16LE(28) : stat.readUInt32LE(24)) & 0xf000) === 0x2000 &&
					(extended
						? stat.readUInt32LE(128) === 1 && stat.readUInt32LE(132) === 3
						: stat.readBigUInt64LE(40) === 259n);
			}
			record.returned = true;
			record.order = stamp;
			complete(id, record);
		} else throw new Error("unexpected execution frame " + kind);
	};
	return {
		journal,
		get inputs(): ReadonlyMap<string, ReturnType<typeof inputs.get>> {
			if (failure) throw failure;
			if (inputFrames.size) throw new Error("incomplete execution input record");
			return inputs;
		},
		read() {
			if (failure) throw failure;
			try {
				const { nativeBuild, processReuse } = speculativeConfig();
				for (const frame of executionFrames(read(), nativeBuild.domainEventBytes))
					processFrame(frame, nativeBuild, processReuse);
			} catch (error) {
				fail(error);
			}
		},
		async readAsync() {
			while (activeRead) await activeRead;
			if (failure) throw failure;
			const run = (async () => {
				try {
					const { nativeBuild, processReuse } = speculativeConfig();
					const chunks = [...read()];
					const slice = createEventLoopSlice();
					for (const frame of executionFrames(chunks, nativeBuild.domainEventBytes)) {
						const yieldPromise = slice();
						if (yieldPromise) await yieldPromise;
						processFrame(frame, nativeBuild, processReuse);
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
			journal.length = 0;
			unsupportedCalls.clear();
			calls.clear();
			executing.clear();
			inputs.clear();
			inputFrames.clear();
		},
	};
}

const LINUX_STATX_TYPE_MASK = 1;
const LINUX_S_IFMT = 0o170000n;
const LINUX_S_IFLNK = 0o120000n;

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

function nativeStatObservation(bytes: Buffer, extended: boolean): StatObservation {
	const values = extended
		? {
				dev: linuxDevice(BigInt(bytes.readUInt32LE(136)), BigInt(bytes.readUInt32LE(140))),
				ino: bytes.readBigUInt64LE(32),
				mode: BigInt(bytes.readUInt16LE(28)),
				nlink: BigInt(bytes.readUInt32LE(16)),
				uid: BigInt(bytes.readUInt32LE(20)),
				gid: BigInt(bytes.readUInt32LE(24)),
				rdev: linuxDevice(BigInt(bytes.readUInt32LE(128)), BigInt(bytes.readUInt32LE(132))),
				size: bytes.readBigUInt64LE(40),
				blksize: BigInt(bytes.readUInt32LE(4)),
				blocks: bytes.readBigUInt64LE(48),
				atimeNs: composeUnixTimestampNs(bytes.readBigInt64LE(64), BigInt(bytes.readUInt32LE(72))),
				mtimeNs: composeUnixTimestampNs(bytes.readBigInt64LE(112), BigInt(bytes.readUInt32LE(120))),
				ctimeNs: composeUnixTimestampNs(bytes.readBigInt64LE(96), BigInt(bytes.readUInt32LE(104))),
			}
		: {
				dev: bytes.readBigUInt64LE(0),
				ino: bytes.readBigUInt64LE(8),
				nlink: bytes.readBigUInt64LE(16),
				mode: BigInt(bytes.readUInt32LE(24)),
				uid: BigInt(bytes.readUInt32LE(28)),
				gid: BigInt(bytes.readUInt32LE(32)),
				rdev: bytes.readBigUInt64LE(40),
				size: bytes.readBigInt64LE(48),
				blksize: bytes.readBigInt64LE(56),
				blocks: bytes.readBigInt64LE(64),
				atimeNs: composeUnixTimestampNs(bytes.readBigInt64LE(72), bytes.readBigUInt64LE(80)),
				mtimeNs: composeUnixTimestampNs(bytes.readBigInt64LE(88), bytes.readBigUInt64LE(96)),
				ctimeNs: composeUnixTimestampNs(bytes.readBigInt64LE(104), bytes.readBigUInt64LE(112)),
			};
	const mask = extended ? bytes.readUInt32LE(0) : 0x7ff;
	const fields =
		mask & ~0x3ffff || (mask & 0x7ff) === 0x7ff
			? FILESYSTEM_OBSERVATION_FIELDS
			: FILESYSTEM_OBSERVATION_FIELDS.filter((name) => mask & (STATX_FIELD_MASKS[name] ?? 0));
	const nonAtimeFields =
		fields === FILESYSTEM_OBSERVATION_FIELDS
			? NON_ATIME_OBSERVATION_FIELDS
			: fields.includes("atimeNs")
				? fields.filter((name) => name !== "atimeNs")
				: undefined;
	const nonSymlink = (mask & LINUX_STATX_TYPE_MASK) !== 0 && (values.mode & LINUX_S_IFMT) !== LINUX_S_IFLNK;
	return {
		digest: filesystemObservationDigest(values, fields),
		...(fields.length < FILESYSTEM_OBSERVATION_FIELDS.length ? { fields } : {}),
		...(nonSymlink ? { nonSymlink: true } : {}),
		...(nonAtimeFields?.length
			? {
					atimeNs: values.atimeNs,
					nonAtimeDigest: filesystemObservationDigest(values, nonAtimeFields),
					relatimeArmed: values.atimeNs <= values.mtimeNs || values.atimeNs <= values.ctimeNs,
				}
			: {}),
	};
}
function linuxDevice(major: bigint, minor: bigint): bigint {
	return ((major & 0xfffn) << 8n) | (minor & 0xffn) | ((minor & ~0xffn) << 12n) | ((major & ~0xfffn) << 32n);
}
function sameKernelFile(file: FileIdentity, stat: Pick<BigIntStats, "dev" | "ino">) {
	return file.inode === stat.ino && linuxDevice(BigInt(file.device >>> 20), BigInt(file.device & 0xfffff)) === stat.dev;
}
/** Match the kernel's installed image to the file stat taken while this exec was stopped. */
export function installedImageStart(events: readonly BinaryRecord[], image: { dev: bigint; ino: bigint }): number {
	let start = -1;
	for (const [index, { name, broker, file }] of events.entries()) {
		if (name !== "image" || broker || !file || !sameKernelFile(file, image)) continue;
		if (start >= 0) return -1;
		start = index;
	}
	return start;
}
export interface TracedWrite {
	readonly paths?: readonly string[];
	readonly at: number;
	readonly opened: boolean;
	readonly mapped?: true;
	readonly pid?: number;
}
export interface TraceTailIndex {
	readonly byPid: ReadonlyMap<number, readonly BinaryRecord[]>;
	readonly parents: ReadonlyMap<number, number>;
	readonly replaced: ReadonlySet<number>;
}
export interface TraceTail extends AsyncDisposable {
	readonly writes: readonly TracedWrite[];
	readonly seen: ReadonlyMap<string, number>;
	readonly unsafe: boolean;
	readonly blockingTaints?: ReadonlySet<ProvenanceTaint>;
	readonly unsupportedSyscalls?: ReadonlySet<string>;
	readonly incompleteReasons?: ReadonlySet<string>;
	readonly metadataChangedPaths?: ReadonlySet<string>;
	readonly readPaths?: ReadonlySet<string>;
	readonly listedPaths?: ReadonlySet<string>;
	readonly writtenPaths?: ReadonlySet<string>;
	readonly createdDirs?: ReadonlySet<string>;
	readonly projectedExecIds?: ReadonlySet<bigint>;
	readonly records: readonly TraceFile[];
	readonly index?: TraceTailIndex;
	journal(pid: number): readonly BinaryRecord[] | undefined;
	read(): Promise<TraceTail>;
}
function writesFile(record: BinaryRecord) {
	if (record.name === "descriptor_write") return (record.anchors[0]?.mode ?? 0) >> 12 === 8;
	if (isOpen(record.name)) {
		const flags = Number(record.args[record.name === "open" ? 1 : 2] ?? 0n);
		return record.name === "creat" || !!(flags & (3 | 64 | 512));
	}
	return writeCalls.has(record.name);
}
const OVERLAY_SEMANTIC_ERRNOS: readonly number[] = [-18, -95, -38];
const discardDevices = new Map([["/dev/null", 3n], ["/dev/zero", 5n], ["/dev/full", 7n]]);
const writeCalls = new Set(
	"truncate ftruncate rename renameat renameat2 link linkat symlink symlinkat mknod mknodat unlink unlinkat mkdir mkdirat rmdir utime utimes utimensat futimesat chmod fchmod fchmodat fchmodat2 chown lchown fchown fchownat setxattr lsetxattr fsetxattr descriptor_write write writev pwrite64 pwritev pwritev2 fallocate sendfile copy_file_range splice tee mmap".split(
		" ",
	),
);
function fileIoctl(record: BinaryRecord) {
	return (
		record.name === "ioctl" &&
		(record.result ?? -1) >= 0 &&
		(record.anchors[0]?.mode ?? 0) >> 12 === 8 &&
		![0x5450n, 0x5451n].includes(record.args[1]!)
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
export function traceTail(
	source: ReturnType<typeof executionRecords> | TraceTail,
	cwd: string,
	options: {
		execution?: { pid: number; start: number };
		rootPid?: () => number | undefined;
		launchPath?: string;
		outputEndpoints?: readonly string[];
		outputFlags?: readonly [number, number];
		guardFilesystemSemanticsWithin?: readonly string[];
	} = {},
): TraceTail {
	const semanticRoots = (options.guardFilesystemSemanticsWithin ?? []).map((name) => path.posix.resolve(name));
	const streamFlags = new Map<string, number | undefined>(
		options.outputEndpoints?.map((name, i) => [name, options.outputFlags?.[i]]),
	);
	const positions = new Map<number, number>();
	const files = new Map<number, BinaryRecord[]>();
	const parents = new Map<number, number>();
	const replaced = new Set<number>();
	const seen = new Map<string, number>();
	const writes: TracedWrite[] = [];
	const cwds = new Map<number, { value: string }>();
	const names = new Map<string, string>();
	const members = new Set<number>();
	const pending = new Set<BinaryRecord>();
	const blockingTaints = new Set<ProvenanceTaint>();
	const unsupportedSyscalls = new Set<string>();
	const incompleteReasons = new Set<string>();
	const writtenPaths = new Set<string>();
	const createdDirs = new Set<string>();
	const projectedExecIds = new Set<bigint>();
	const readPaths = new Set<string>();
	const listedPaths = new Set<string>();
	const liveStats = new Map<string, StatObservation>();
	const liveStatsByPath = new Map<string, Set<string>>();
	const selfRelatimeKeys = new Set<string>();
	const metadataChangedPaths = new Set<string>();
	const clearPathStats = (target: string) => {
		const keys = liveStatsByPath.get(target);
		if (!keys) return;
		for (const key of keys) {
			liveStats.delete(key);
			selfRelatimeKeys.delete(key);
		}
		liveStatsByPath.delete(target);
	};
	let targetStarted = Boolean(options.execution || options.launchPath);
	let offset = 0;
	let closed = false;
	let unsafe = false;
	let reading: Promise<TraceTail> | undefined;
	let queued: Promise<TraceTail> | undefined;
	if (options.execution) positions.set(options.execution.pid, options.execution.start);
	function paths(record: BinaryRecord, current: string): string[] | undefined {
		if (record.name === "descriptor_read" || record.name === "descriptor_write") {
			const name = names.get(objectKey(record.anchors[0]) ?? "");
			return name ? [name] : [];
		}
		if (record.name === "image")
			return [
				...new Set(
					[...(record.beforeExec ? (paths(record.beforeExec, current) ?? []) : []), record.image].filter(
						(x): x is string => !!filePath(x),
					),
				),
			];
		if (record.virtual && !(record.layout & 0xf00))
			return filePath(record.virtual) ? [lookupPath(record.virtual)!] : [];
		const found: string[] = [];
		for (let slot = 0; slot < 2; slot++) {
			const name = record.operands[slot];
			const arg = (record.layout >> (12 + 4 * slot)) & 15;
			const fd = arg ? Number(BigInt.asIntN(32, record.args[arg - 1]!)) : -100;
			const key = objectKey(record.anchors[slot]);
			const base = fd === -100 ? current : key && names.get(key);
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
				const bound = names.get(objectKey(anchor) ?? "");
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
		if (Array.isArray(source.journal)) record.paths = paths(record, current.value);
		if (record.child) cwds.set(record.child, record.sharedFS ? current : { ...current });
		const ok = record.result !== undefined && record.result >= 0;
		if (ok && (record.name === "chdir" || record.name === "fchdir")) {
			if (record.paths?.[0]) current.value = record.paths[0];
			else {
				unsafe = true;
				if (targetStarted && !record.broker) {
					blockingTaints.add("trace_incomplete");
					if (incompleteReasons.size < speculativeConfig().processReuse.diagnosticReasons)
						incompleteReasons.add("unresolved_chdir");
				}
			}
		}
		if (ok && isOpen(record.name)) {
			const key = objectKey(record.file);
			const value =
				record.paths?.[0] ??
				record.resolved.find((entry) => filePath(entry.path) && objectKey(entry.file) === key)?.path;
			if (key && value) names.set(key, value);
		}
		for (const name of record.paths ?? []) seen.set(name, Math.max(seen.get(name) ?? 0, record.at));
		const anchorOutput = outputEndpoint(record.anchors[0]);
		const isTrackedOutput = Boolean(anchorOutput && options.outputEndpoints?.includes(anchorOutput));
		const isInheritedOutput = Boolean(isTrackedOutput && (record.name === "write" || record.name === "writev"));
		const isOutputFileSeek = Boolean(
			ok && record.name === "lseek" && isTrackedOutput && anchorOutput!.startsWith("file:"),
		);
		if (ok && isTrackedOutput && record.name === "ioctl" && Number(record.args[1] ?? 0n) === 0x5421)
			streamFlags.set(anchorOutput!, record.statusFlags);
		let isOutputFileFlagMutation = false;
		if (ok && isTrackedOutput && record.name === "fcntl" && Number(record.args[1] ?? 0n) === 4) {
			const prevFlags = streamFlags.get(anchorOutput!);
			isOutputFileFlagMutation =
				anchorOutput!.startsWith("file:") &&
				(prevFlags === undefined ||
					record.statusFlags === undefined ||
					(prevFlags & 0o2000) !== (record.statusFlags & 0o2000));
			streamFlags.set(anchorOutput!, record.statusFlags);
		}
		if (ok && (record.name === "mkdir" || record.name === "mkdirat")) {
			for (const target of record.paths ?? []) createdDirs.add(target);
		}
		if (
			ok &&
			(record.name === "rmdir" ||
				(record.name === "unlinkat" && (Number(record.args[2] ?? 0n) & LINUX_AT_REMOVEDIR) !== 0))
		) {
			for (const target of record.paths ?? []) createdDirs.delete(target);
		}
		if (ok && writesFile(record) && !isInheritedOutput && (record.paths?.length || !endpoint(record.anchors[0]))) {
			writes.push({
				paths: record.paths?.length ? record.paths : undefined,
				at: record.at,
				pid: record.pid,
				opened: isOpen(record.name) || record.name === "mmap",
				...(record.name === "mmap" ? { mapped: true } : {}),
			});
			for (const target of record.paths ?? []) {
				const dir = path.posix.dirname(target);
				writtenPaths.add(target);
				writtenPaths.add(dir);
				readPaths.delete(target);
				readPaths.delete(dir);
				listedPaths.delete(target);
				listedPaths.delete(dir);
				metadataChangedPaths.delete(target);
				metadataChangedPaths.delete(dir);
				clearPathStats(target);
				clearPathStats(dir);
			}
		} else if (
			ok &&
			targetStarted &&
			!record.broker &&
			(isOpen(record.name) || isExec(record.name) || record.name === "getdents" || record.name === "getdents64")
		) {
			const isListing = record.name === "getdents" || record.name === "getdents64";
			for (const target of record.paths ?? []) {
				if (writtenPaths.has(target)) continue;
				if (isListing) listedPaths.add(target);
				else readPaths.add(target);
			}
		}
		unsafe ||=
			!!record.unsupported ||
			!!record.incomplete ||
			(ok && (fileIoctl(record) || unsafeCalls.has(record.name)));
		if (record.name === "image" && !record.broker) targetStarted = true;
		if (targetStarted && !record.broker && !isKernelRestartErrno(record.result)) {
			if (record.incomplete || isOutputFileSeek || isOutputFileFlagMutation) {
				blockingTaints.add("trace_incomplete");
				if (incompleteReasons.size < speculativeConfig().processReuse.diagnosticReasons)
					incompleteReasons.add(
						record.incomplete ??
							(isOutputFileSeek ? "output_seek_unproven" : "output_status_changed_during_execution"),
					);
			}
			if (
				record.unsupported ||
				(isUnmodeledSyscall(record) &&
					!(record.name === "io_uring_setup" && record.result === -1) &&
					!isSafeEmptyXattrRead(record) &&
					!isDeferrableXattrWrite(record)) ||
				fileIoctl(record) ||
				(ok && unsafeCalls.has(record.name)) ||
				(semanticRoots.length > 0 &&
					OVERLAY_SEMANTIC_ERRNOS.includes(record.result ?? 0) &&
					Boolean(record.paths?.some((p) => semanticRoots.some((r) => containsLogicalPath(r, p)))))
			) {
				blockingTaints.add("unsupported_syscall");
				if (unsupportedSyscalls.size < speculativeConfig().processReuse.diagnosticSyscalls)
					unsupportedSyscalls.add(record.unsupported?.name ?? record.name);
			}
			if (ipcCalls.has(record.name)) blockingTaints.add("ipc");
			if (
				(record.name === "socket" && record.args[0] !== 1n) ||
				(record.name === "connect" && record.addressFamily !== undefined && record.addressFamily !== 1)
			)
				blockingTaints.add("network");
			if (ok && isStat(record.name) && record.stat && record.paths?.length === 1) {
				const target = record.paths[0]!;
				if (!writtenPaths.has(target)) {
					const follow = record.name !== "lstat" && !(Number(record.args[record.name === "statx" ? 2 : 3] ?? 0n) & 0x100);
					const statKey = `${target}\0${follow ? "1" : "0"}\0${record.stat.fields?.join(",") ?? ""}`;
					const prev = liveStats.get(statKey);
					const selfRelatime =
						prev !== undefined &&
						prev.digest !== record.stat.digest &&
						isSelfRelatimeAdvance(prev, record.stat, readPaths.has(target) || listedPaths.has(target));
					if (selfRelatime) {
						selfRelatimeKeys.add(statKey);
					} else if (prev !== undefined && prev.digest !== record.stat.digest && !selfRelatimeKeys.has(statKey)) {
						metadataChangedPaths.add(target);
					}
					liveStats.set(statKey, record.stat);
					if (!selfRelatimeKeys.has(statKey)) {
						let keys = liveStatsByPath.get(target);
						if (!keys) liveStatsByPath.set(target, (keys = new Set()));
						keys.add(statKey);
					}
				}
			}
		}
	}
	async function advance() {
		if (closed) throw new Error("execution trace closed");
		let fresh: BinaryRecord[];
		if (Array.isArray(source.journal)) {
			const native = source as ReturnType<typeof executionRecords>;
			await native.readAsync();
			fresh = native.journal.slice(offset);
			offset = native.journal.length;
		} else {
			const parent = await (source as TraceTail).read();
			fresh = [];
			for (const [pid, start] of positions) {
				const items = parent.journal(pid)?.slice(start) ?? [];
				positions.set(pid, start + items.length);
				for (const record of items) {
					fresh.push(record);
					if (record.child && !positions.has(record.child)) positions.set(record.child, 0);
				}
			}
			fresh.sort((a, b) => a.start - b.start);
		}
		const owner = options.rootPid?.();
		if (owner && !positions.has(owner)) positions.set(owner, 0);
		const ready: BinaryRecord[] = [];
		const slice = createEventLoopSlice();
		for (const record of fresh) {
			const yieldPromise = slice();
			if (yieldPromise) await yieldPromise;
			if (owner && !positions.has(record.pid)) continue;
			if (owner && record.child) positions.set(record.child, 0);
			if (options.launchPath) {
				if (
					!members.size &&
					!record.broker &&
					record.name === "image" &&
					(record.image === options.launchPath || record.beforeExec?.operands.includes(options.launchPath))
				)
					members.add(record.pid);
				if (!members.has(record.pid)) continue;
				if (record.child) members.add(record.child);
			}
			appendGrouped(files, record.pid, record);
			if (record.name === "image" && record.beforeExec?.projectedElf && record.beforeExec.projectedExecId !== undefined)
				projectedExecIds.add(record.beforeExec.projectedExecId);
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
		return tail;
	}
	const tail: TraceTail = {
		writes,
		seen,
		blockingTaints,
		unsupportedSyscalls,
		incompleteReasons,
		metadataChangedPaths,
		readPaths,
		listedPaths,
		writtenPaths,
		createdDirs,
		projectedExecIds,
		get unsafe() {
			return (
				unsafe ||
				[...pending].some(
					(record) => writesFile(record) || unsafeCalls.has(record.name) || record.name === "ioctl",
				)
			);
		},
		get records() {
			return [...files].map(([pid, lines]) => ({ pid, lines }));
		},
		index: { byPid: files, parents, replaced },
		journal(pid) {
			return files.get(pid);
		},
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
		},
	};
	return tail;
}
const unsafeCalls = new Set(
	"mount umount2 move_mount pivot_root chroot setns unshare io_uring_setup io_submit removexattr lremovexattr fremovexattr".split(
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
const unmodeled = new Set(
	"splice tee fgetxattr flistxattr fremovexattr fsetxattr getxattr lgetxattr listxattr llistxattr lremovexattr lsetxattr removexattr setxattr".split(
		" ",
	),
);
const XATTR_LIST_CALLS = new Set(["listxattr", "llistxattr", "flistxattr"]);
const XATTR_GET_CALLS = new Set(["getxattr", "lgetxattr", "fgetxattr"]);
const XATTR_SET_CALLS = new Set(["setxattr", "lsetxattr", "fsetxattr"]);
const XATTR_WRITE_CALLS = new Set(["setxattr", "lsetxattr", "fsetxattr", "removexattr", "lremovexattr", "fremovexattr"]);
const XATTR_EMPTY_OR_UNSUPPORTED_RESULTS = new Set([0, -2, -20, -38, -95]);
const XATTR_GET_EMPTY_OR_UNSUPPORTED_RESULTS = new Set([-61, -2, -20, -38, -95]);
function isSafeEmptyXattrRead(record: BinaryRecord): boolean {
	if (record.result === undefined) return false;
	if (XATTR_LIST_CALLS.has(record.name)) return XATTR_EMPTY_OR_UNSUPPORTED_RESULTS.has(record.result);
	if (XATTR_GET_CALLS.has(record.name)) return XATTR_GET_EMPTY_OR_UNSUPPORTED_RESULTS.has(record.result);
	return false;
}
function isDeferrableXattrWrite(record: BinaryRecord): boolean {
	if (record.result === undefined) return false;
	if (record.result === -38 || record.result === -95) return XATTR_WRITE_CALLS.has(record.name);
	return record.result === 0 && XATTR_SET_CALLS.has(record.name);
}
function isUnmodeledSyscall(record: BinaryRecord): boolean {
	return unmodeled.has(record.name) || (record.name === "fallocate" && (record.args[1] ?? 0n) !== 0n);
}
const LINUX_O_CREAT = 0o100;
const LINUX_O_CREAT_EXCL = 0o300;
const LINUX_AT_REMOVEDIR = 0x200;
const LINUX_F_GETPIPE_SZ = 1032;
const LINUX_P_PID = 1n;
const EPHEMERAL_ESCAPE_CALLS = new Set([
	"link", "linkat", "symlink", "symlinkat", "mknod", "mknodat", "mount", "umount2", "move_mount",
]);
const EPHEMERAL_RENAME_CALLS = new Set(["rename", "renameat", "renameat2"]);
function isIgnoredDeviceTarget(target: string, stableDevices: readonly string[]): boolean {
	return stableDevices.includes(target) || /^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target);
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
	outputEndpoints?: readonly [string, string],
	pathFilter?: (target: string) => boolean,
): Promise<Set<string> | undefined> {
	const byPid = snap.index?.byPid;
	if (!byPid) return undefined;
	const slice = createEventLoopSlice(signal);
	const selected = new Map<number, number>();
	const ordered: BinaryRecord[] = [];
	if (execution) {
		if (!byPid.has(execution.pid)) return undefined;
		selected.set(execution.pid, execution.start);
		for (const [pid, start] of selected) {
			const lines = byPid.get(pid);
			if (!lines) continue;
			for (let i = start; i < lines.length; i++) {
				const yieldPromise = slice();
				if (yieldPromise) await yieldPromise;
				const record = lines[i]!;
				if (record.child && !selected.has(record.child)) selected.set(record.child, 0);
				if (!record.broker) ordered.push(record);
			}
		}
	} else {
		for (const [pid, lines] of byPid) {
			selected.set(pid, 0);
			for (const record of lines) {
				const yieldPromise = slice();
				if (yieldPromise) await yieldPromise;
				if (!record.broker) ordered.push(record);
			}
		}
	}
	ordered.sort((a, b) => a.order - b.order);
	const writtenPaths = new Set<string>();
	const openedKeys = new Set<string>();
	for (const record of ordered) {
		const yieldPromise = slice();
		if (yieldPromise) await yieldPromise;
		const ok = record.result !== undefined && record.result >= 0;
		if (ok && isOpen(record.name)) {
			const key = objectKey(record.file);
			if (key) openedKeys.add(key);
		}
		if (!ok || !writesFile(record)) continue;
		const anchorOut = outputEndpoint(record.anchors[0]);
		if (
			anchorOut &&
			outputEndpoints?.includes(anchorOut) &&
			["write", "writev"].includes(record.name) &&
			!openedKeys.has(objectKey(record.anchors[0]) ?? "")
		)
			continue;
		if (!record.paths?.length) {
			if (!endpoint(record.anchors[0])) return undefined;
			continue;
		}
		for (const target of record.paths) {
			if (!isIgnoredDeviceTarget(target, stableDevices) && (!pathFilter || pathFilter(target))) writtenPaths.add(target);
		}
	}
	if (!writtenPaths.size) return writtenPaths;
	if (execution) {
		for (const [pid, lines] of byPid) {
			const cutoff = selected.get(pid);
			const end = cutoff === undefined ? lines.length : cutoff;
			for (let i = 0; i < end; i++) {
				const yieldPromise = slice();
				if (yieldPromise) await yieldPromise;
				for (const target of lines[i]!.paths ?? []) {
					if (writtenPaths.has(target)) return undefined;
				}
			}
		}
	}
	const states = new Map<string, "absent" | "file" | "dir">();
	const completed = new Set<string>();
	for (const record of ordered) {
		const yieldPromise = slice();
		if (yieldPromise) await yieldPromise;
		if (record.incomplete || record.unsupported || record.pending) {
			if (!record.paths?.length || record.paths.some((p) => writtenPaths.has(p))) return undefined;
			continue;
		}
		if (!record.paths?.length) continue;
		const ok = record.result !== undefined && record.result >= 0;
		const { name, args } = record;
		if (EPHEMERAL_RENAME_CALLS.has(name)) {
			if (!record.paths.some((p) => writtenPaths.has(p))) continue;
			if (!ok || (name === "renameat2" && (args[4] ?? 0n) !== 0n) || record.paths.length !== 2) return undefined;
			const [src, dst] = record.paths as [string, string];
			if (
				!writtenPaths.has(src) ||
				!writtenPaths.has(dst) ||
				states.get(src) !== "file" ||
				states.get(path.posix.dirname(dst)) !== "dir" ||
				states.get(dst) === "dir"
			)
				return undefined;
			if (src !== dst) {
				states.set(src, "absent");
				completed.add(src);
			}
			states.set(dst, "file");
			continue;
		}
		for (const target of record.paths) {
			if (!writtenPaths.has(target)) continue;
			if (EPHEMERAL_ESCAPE_CALLS.has(name)) return undefined;
			const state = states.get(target) ?? "absent";
			if (!ok) {
				if (state === "absent" && record.result !== -2 && record.result !== -20) return undefined;
				continue;
			}
			const openFlags = name === "open" ? Number(args[1] ?? 0n) : name === "openat" ? Number(args[2] ?? 0n) : 0;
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
				if (isExclFileCreate) states.set(target, "file");
				else if (isDirCreate) states.set(target, "dir");
				else return undefined;
			} else if (state === "file") {
				if (isFileRemove) {
					states.set(target, "absent");
					completed.add(target);
				} else if (isExclFileCreate || isDirCreate || isDirRemove) return undefined;
			} else {
				if (isDirRemove) {
					states.set(target, "absent");
					completed.add(target);
				} else if (isExclFileCreate || isDirCreate || isFileRemove) return undefined;
			}
		}
	}
	for (const target of writtenPaths) {
		if (states.get(target) !== "absent" || !completed.has(target)) return undefined;
	}
	return writtenPaths;
}
export async function observeExecution(
	source: TraceTail,
	executable: string,
	cwd: string,
	options: ExecutionObservationOptions = {},
): Promise<ExecutionObservation> {
	const snap = await source.read();
	let byPid: ReadonlyMap<number, readonly BinaryRecord[]>;
	let parents: ReadonlyMap<number, number>;
	let replaced: ReadonlySet<number>;
	if (snap.index) {
		({ byPid, parents, replaced } = snap.index);
	} else {
		const builtParents = new Map<number, number>();
		const builtReplaced = new Set<number>();
		byPid = new Map(snap.records.map((file) => [file.pid, file.lines]));
		for (const file of snap.records)
			for (const record of file.lines) {
				if (record.child) builtParents.set(record.child, file.pid);
				if (record.name === "image" && record.previous && record.previous !== record.pid)
					builtReplaced.add(record.previous);
			}
		parents = builtParents;
		replaced = builtReplaced;
	}
	const target = options.launchPath ?? path.posix.resolve(cwd, executable);
	let root = options.execution;
	if (!root) {
		const candidates: { pid: number; start: number; depth: number }[] = [];
		for (const [pid, lines] of byPid) {
			const start = lines.findIndex(
				(record) =>
					record.name === "image" &&
					!record.broker &&
					(record.paths?.includes(target) || record.image === target),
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
		if (candidates[0]?.depth !== candidates[1]?.depth) root = candidates[0];
	}
	if (!root || !byPid.has(root.pid))
		return {
			complete: false,
			paths: [],
			taints: ["trace_incomplete"],
			tracedProcesses: 0,
			incompleteReasons: [root ? "execution_trace_missing" : "target_exec_not_found"],
		};
	const slice = createEventLoopSlice();
	const selected = new Map([[root.pid, root.start]]);
	const incomplete = new Set<string>(options.previewBytes === undefined ? [] : ["preview_only"]);
	const ordered: BinaryRecord[] = [];
	for (const [pid, start] of selected) {
		const lines = byPid.get(pid);
		if (!replaced.has(pid) && !lines?.some((line) => line.name === "terminated"))
			incomplete.add("process_exit_unproven:" + pid);
		if (!lines) continue;
		for (let i = start; i < lines.length; i++) {
			const yieldPromise = slice();
			if (yieldPromise) await yieldPromise;
			const record = lines[i]!;
			if (record.child && !selected.has(record.child)) selected.set(record.child, 0);
			ordered.push(record);
		}
	}
	if (selected.size > 1) ordered.sort((a, b) => a.order - b.order);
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
	const relative = (name: string) => {
		const root = roots.find((root) => containsLogicalPath(root, name));
		return root === undefined ? undefined : path.posix.relative(root, name);
	};
	const written = new Set<string>();
	const external = new Set<string>();
	const sinks = new Map<string, BigIntStats | undefined>();
	const mapped = new Map<string, DependencyRole>();
	const failures = new Map<string, "ENOENT" | "ENOTDIR" | "EACCES" | undefined>();
	const listed = new Set<string>();
	const changed = new Set<string>();
	const metadata = new Map<
		string,
		Extract<ObservedProcessPath, { role: "metadata" }> &
			Pick<StatObservation, "atimeNs" | "nonAtimeDigest" | "relatimeArmed" | "nonSymlink">
	>();
	const locks = new Map<string, boolean>();
	const privateChannels = new Set<string>();
	const opened = new Map<string, string | undefined>();
	const openedPaths = new Set<string>();
	const createdDirs = new Set<string>(options.enclosingCreatedDirs ?? []);
	const createdFiles = new Set<string>();
	const output: { fd: 1 | 2; data: Buffer }[] = [];
	let outputBytes = 0;
	let lastOutputEnd = -Infinity;
	let stdoutMetadataObserved = false;
	let stderrMetadataObserved = false;
	const ephemeral = options.ephemeralPaths;
	const add = (name: string, role: DependencyRole, failure?: "ENOENT" | "ENOTDIR" | "EACCES") => {
		if (mapped.get(name) !== "executable") mapped.set(name, role);
		failures.set(name, failures.has(name) && failures.get(name) !== failure ? undefined : failure);
	};
	const mutation = (name: string) => {
		if (ephemeral?.has(name)) return;
		const local = relative(name);
		if (local !== undefined) written.add(local);
		else external.add(name);
	};
	const controls = new Set([options.controlledSocket, options.dispatcherSocket].filter(Boolean));
	let controlledSocketUsed = false;
	const streamFlags = new Map(options.outputEndpoints?.map((name, i) => [name, options.outputFlags?.[i]]));
	const deferredEmptyXattrs: Array<{ readonly name: string; readonly target: string; readonly follow: boolean }> = [];
	const deferredXattrWrites: Array<{ readonly name: string; readonly target: string; readonly follow: boolean }> = [];
	const projectedPids = new Set<number>();
	const commRenamedPids = new Set<number>();
	const claimedRestoredExecs = new Set<bigint>();
	const checkProjectedProcAccess = (callerPid: number, target: string) => {
		if (!projectedPids.size) return;
		const match = /^\/proc\/(self|thread-self|\d+)\/(comm|auxv|stat|status)$/.exec(target);
		if (!match) return;
		const targetPid = match[1] === "self" || match[1] === "thread-self" ? callerPid : Number(match[1]);
		if (!projectedPids.has(targetPid)) return;
		if (match[2] !== "comm" || !commRenamedPids.has(targetPid)) incomplete.add("exec_projection_unproven");
	};
	for (const record of ordered) {
		const yieldPromise = slice();
		if (yieldPromise) await yieldPromise;
		const { name, args, pid, result, anchors } = record;
		const ok = result !== undefined && result >= 0;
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
		if (record.pathErrors && !emptyPathStat && (!record.virtual || record.layout & 0xf00))
			incomplete.add("unreadable_path:" + name);
		if (record.incomplete || (record.pending && !record.exec)) {
			incomplete.add(record.incomplete ?? "unfinished:" + name);
			continue;
		}
		if (isKernelRestartErrno(result)) continue;
		if (record.exec || name === "terminated") continue;
		if (name === "forked") {
			if (record.child !== undefined && projectedPids.has(pid)) {
				projectedPids.add(record.child);
				if (commRenamedPids.has(pid)) commRenamedPids.add(record.child);
			}
			continue;
		}
		if (name === "image") {
			if (record.beforeExec?.projectedElf) {
				const execId = record.beforeExec.projectedExecId;
				const proof = execId !== undefined ? options.restoredExecs?.get(execId) : undefined;
				const restored = Boolean(
					execId !== undefined &&
						proof &&
						!proof.conflict &&
						!claimedRestoredExecs.has(execId) &&
						proof.pid === pid &&
						(record.previous === undefined || proof.previous === record.previous || proof.previous === pid),
				);
				if (!restored) incomplete.add("exec_projection_unproven");
				else {
					claimedRestoredExecs.add(execId!);
					projectedPids.add(pid);
					commRenamedPids.delete(pid);
				}
			} else {
				projectedPids.delete(pid);
				commRenamedPids.delete(pid);
			}
			if (record !== byPid.get(root.pid)?.[root.start] || !options.launchPath) {
				for (const file of record.paths ?? []) {
					add(file, "executable");
					openedPaths.add(file);
				}
			}
			continue;
		}
		const fd = Number(BigInt.asIntN(32, args[0] ?? 0n));
		const file = anchors[0];
		const channel = endpoint(file) ?? (isStat(name) ? record.descriptorPath : undefined);
		const outputChannel = outputEndpoint(file) ?? channel;
		const destination = outputChannel ? (options.outputEndpoints?.indexOf(outputChannel) ?? -1) : -1;
		const marksStdout = destination === 0 || (!options.outputEndpoints && fd === 1);
		const marksStderr =
			destination === 1 ||
			(destination === 0 && options.outputEndpoints?.[0] === options.outputEndpoints?.[1]) ||
			(!options.outputEndpoints && fd === 2);
		const markStreamMetadata = () => {
			if (marksStdout) stdoutMetadataObserved = true;
			if (marksStderr) stderrMetadataObserved = true;
		};
		const isInheritedOutputWrite =
			destination >= 0 && ["write", "writev"].includes(name) && !opened.has(objectKey(file) ?? "");
		// A broker can confirm an earlier open after a live reader has consumed the fd use.
		const writes = writesFile(record);
		const bound =
			writes && !isOpen(name) && !record.operands.some(Boolean) && opened.get(objectKey(file) ?? "");
		const paths = record.paths?.length || !bound ? record.paths : [bound];
		if (projectedPids.size) {
			if (name === "prctl" && ok && args[0] === 15n) commRenamedPids.add(pid);
			if (name === "prctl" && args[0] === 16n && projectedPids.has(pid) && !commRenamedPids.has(pid))
				incomplete.add("exec_projection_unproven");
			for (const target of paths ?? []) checkProjectedProcAccess(pid, target);
			if (record.virtual) checkProjectedProcAccess(pid, record.virtual);
		}
		if (ok && !isInheritedOutputWrite && (writes || (name === "descriptor_write" && paths?.length))) {
			if (!paths?.length && !endpoint(file)) {
				taints.add("untracked_fd");
				incomplete.add("unresolved_fd_write");
			}
			for (const target of paths ?? []) {
				const sink = isOpen(name) ? record.file : ["descriptor_write", "write", "writev"].includes(name) ? file : undefined;
				const minor = discardDevices.get(target);
				if (sink && (sink.mode & 0xf000) === 0x2000 && minor !== undefined &&
					speculativeConfig().processReuse.stableDevices.includes(target)) {
					if (!sinks.has(target)) sinks.set(target, await lstat(target, { bigint: true }).catch(() => undefined));
					const stat = sinks.get(target);
					if (stat?.isCharacterDevice() && stat.rdev === linuxDevice(1n, minor) && sameKernelFile(sink, stat)) continue;
				}
				// Reopening /dev/fd/N or /proc/*/fd/N writes to the referenced kernel object (e.g. a jobserver pipe), not a host path.
				if (sink && /^\/(?:dev\/fd|proc\/(?:self|thread-self|\d+)\/fd)\/\d+$/.test(target)) {
					const kind = sink.mode & 0xf000;
					if (kind === 0x1000 || kind === 0xc000) {
						const ep = endpoint(sink);
						if (!ep || (!privateChannels.has(ep) && !(options.outputEndpoints?.includes(ep) ?? false)))
							taints.add(kind === 0xc000 ? "network" : "ipc");
						continue;
					}
					if (kind === 0x2000) {
						let matchedDiscard = false;
						for (const [devPath, devMinor] of discardDevices) {
							if (!speculativeConfig().processReuse.stableDevices.includes(devPath)) continue;
							if (!sinks.has(devPath)) sinks.set(devPath, await lstat(devPath, { bigint: true }).catch(() => undefined));
							const stat = sinks.get(devPath);
							if (stat?.isCharacterDevice() && stat.rdev === linuxDevice(1n, devMinor) && sameKernelFile(sink, stat)) {
								matchedDiscard = true;
								break;
							}
						}
						if (matchedDiscard) continue;
					}
				}
				mutation(target);
			}
		}
		if (name === "descriptor_read" || name === "descriptor_write") {
			if (name === "descriptor_read" && (marksStdout || marksStderr)) markStreamMetadata();
			if (name === "descriptor_write" && destination >= 0 && file && (file.mode & 0xf000) === 0x8000) {
				markStreamMetadata();
				taints.add("untracked_fd");
			} else if (channel && !privateChannels.has(channel) && destination < 0 && fd > 2) {
				taints.add((file!.mode & 0xf000) === 0xc000 ? "network" : "ipc");
			} else if (file && (file.mode & 0xf000) === 0x8000 && !opened.has(objectKey(file)!)) {
				taints.add("untracked_fd");
			}
			continue;
		}
		const socketQuery = ["getsockname", "getpeername", "getsockopt"].includes(name);
		if (
			(marksStdout || marksStderr) &&
			(isStat(name) ||
				["ioctl", "fcntl", "lseek", "ftruncate", "fallocate", "setsockopt", "fadvise64", "fsync", "fdatasync"].includes(name) ||
				socketQuery ||
				(!ok &&
					["write", "writev", "pwrite64", "pwritev", "pwritev2", "sendto", "sendmsg", "sendfile", "splice", "vmsplice"].includes(
						name,
					)))
		)
			markStreamMetadata();
		if (ok && name === "lseek" && destination >= 0 && outputChannel?.startsWith("file:"))
			incomplete.add("output_seek_unproven");
		if (ok && (name === "mkdir" || name === "mkdirat")) {
			for (const target of paths ?? []) createdDirs.add(target);
		}
		if (ok && (name === "rmdir" || (name === "unlinkat" && (Number(args[2] ?? 0n) & LINUX_AT_REMOVEDIR) !== 0))) {
			for (const target of paths ?? []) createdDirs.delete(target);
		}
		if (isOpen(name) && ok) {
			const key = objectKey(record.file);
			const target = paths?.[0];
			const openedOut = outputEndpoint(record.file);
			if (openedOut && options.outputEndpoints) {
				if (options.outputEndpoints[0] === openedOut) stdoutMetadataObserved = true;
				if (options.outputEndpoints[1] === openedOut) stderrMetadataObserved = true;
			}
			if (key) {
				opened.set(key, target);
				const openFlags =
					name === "open" ? Number(args[1] ?? 0n) : name === "openat" ? Number(args[2] ?? 0n) : 0;
				if (
					target &&
					((openFlags & LINUX_O_CREAT_EXCL) === LINUX_O_CREAT_EXCL ||
						(createdDirs.has(path.posix.dirname(target)) && (name === "creat" || (openFlags & LINUX_O_CREAT) !== 0)))
				)
					createdFiles.add(key);
			}
			for (const entry of paths ?? []) openedPaths.add(entry);
		}
		if (isExec(name) && ok) for (const target of paths ?? []) openedPaths.add(target);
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
				add(record.socket, "input", result === -2 ? "ENOENT" : undefined);
				continue;
			}
		}
		if (
			networkCalls.has(name) &&
			!((name === "socket" || name === "socketpair") && args[0] === 1n) &&
			!(socketQuery && (destination >= 0 || (result === -88 && file))) &&
			!(
				channel &&
				privateChannels.has(channel) &&
				!["connect", "bind", "listen", "accept", "accept4", "sendmmsg"].includes(name) &&
				(name !== "sendto" || (args[4] === 0n && args[5] === 0n)) &&
				(name !== "sendmsg" || args[5] === 0n)
			)
		)
			taints.add("network");
		if (ipcCalls.has(name)) taints.add("ipc");
		if (["kill", "tkill", "tgkill", "pidfd_send_signal"].includes(name)) {
			taints.add("pid_observation");
			if (name === "pidfd_send_signal" || !selected.has(Number(BigInt.asIntN(32, args[0]!))))
				taints.add("ipc");
		}
		if ((name === "clone" || name === "clone3") && (args[0] ?? 0n) & 0x7e020080n)
			taints.add("confinement_observation");
		if (["getpid", "getppid", "gettid", "getpgrp", "getsid", "getpgid", "pidfd_open", "pidfd_getfd"].includes(name))
			taints.add("pid_observation");
		if (name === "wait4" && ok && result > 0) {
			taints.add("pid_observation");
			if (!selected.has(result)) taints.add("ipc");
		}
		if (name === "waitid" && ok) {
			taints.add("pid_observation");
			if (args[4] && args[4] !== 0n) taints.add("clock");
			const target = args[0] === LINUX_P_PID ? Number(BigInt.asIntN(32, args[1]!)) : 0;
			if (target <= 0 || !selected.has(target)) taints.add("ipc");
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
			if (!selected.has(Number(BigInt.asIntN(32, args[0]!)))) taints.add("ipc");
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
			(name === "fadvise64" || name === "fsync" || name === "fdatasync") &&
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
				(name === "prctl" && ![15n, 16n, 0x53564d41n].includes(args[0]!)) ||
				((name === "prlimit64" || name === "getrlimit") && args[name === "prlimit64" ? 1 : 0] === 4n && ok))
		)
			taints.add("confinement_observation");
		const isXattrList = XATTR_LIST_CALLS.has(name);
		const isXattrGet = XATTR_GET_CALLS.has(name);
		const isUnsupportedXattrWrite = XATTR_WRITE_CALLS.has(name) && (result === -38 || result === -95);
		const isOkXattrSet = XATTR_SET_CALLS.has(name) && ok;
		const xattrWriteTarget =
			isUnsupportedXattrWrite || isOkXattrSet
				? (paths?.[0] ?? (name === "fsetxattr" || name === "fremovexattr" ? opened.get(objectKey(file) ?? "") : undefined))
				: undefined;
		if (isXattrList || isXattrGet) {
			if (result === -2 || result === -20) {
				// Absence / ENOTDIR lookup failure falls through to normal path failure recording.
			} else if (result === -38 || result === -95) {
				// Preserve overlay semantic mismatch check below for workspace paths.
			} else if ((isXattrList && result === 0) || (isXattrGet && result === -61)) {
				const target =
					paths?.[0] ??
					(name === "flistxattr" || name === "fgetxattr" ? opened.get(objectKey(file) ?? "") : undefined);
				const follow = name !== "llistxattr" && name !== "lgetxattr";
				const createdInRun = Boolean(
					target && (ephemeral?.has(target) || createdFiles.has(objectKey(file) ?? "")),
				);
				if (createdInRun) continue;
				if (target) {
					deferredEmptyXattrs.push({ name, target, follow });
					continue;
				}
				unsupported(name);
			} else {
				unsupported(name);
			}
		} else if (isUnsupportedXattrWrite) {
			// A failed ENOSYS/EOPNOTSUPP xattr write leaves filesystem state unchanged; keep the overlay semantic check below.
		} else if (isOkXattrSet) {
			if (!xattrWriteTarget) {
				unsupported(name);
			} else if (!ephemeral?.has(xattrWriteTarget)) {
				// Defer proof until post-execution capture verifies every surviving file is xattr-free (e.g. minimal POSIX ACL -> mode only).
				deferredXattrWrites.push({ name, target: xattrWriteTarget, follow: name !== "lsetxattr" });
			}
		} else if (
			isUnmodeledSyscall(record) ||
			(name === "fallocate" &&
				ok &&
				!(
					paths?.length &&
					(paths.every((target) => ephemeral?.has(target)) || createdFiles.has(objectKey(file) ?? ""))
				)) ||
			fileIoctl(record)
		)
			unsupported(name);
		if (
			roots.length &&
			OVERLAY_SEMANTIC_ERRNOS.includes(result ?? 0) &&
			(paths?.some((x) => relative(x) !== undefined) ||
				(xattrWriteTarget !== undefined && relative(xattrWriteTarget) !== undefined))
		) {
			unsupported(name);
			incomplete.add("filesystem_semantics:" + name + ":" + pid);
		}
		if ((isXattrList || isXattrGet || isUnsupportedXattrWrite) && (result === -38 || result === -95)) continue;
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
		if (lockCommand || name === "flock") {
			const query = lockCommand && (cmd === 5 || cmd === 36);
			const release = name === "flock" ? !!(cmd & 8) : !query && record.lock === 2;
			if (!release && ((name === "flock" && cmd & 4) || (lockCommand && cmd !== 7 && cmd !== 38))) {
				const target = paths?.[0];
				if (ok && target && (!query || record.lock === 2))
					locks.set(target, !!locks.get(target) || (name === "flock" ? !!(cmd & 2) : record.lock !== 0));
				else taints.add("ipc");
			}
		}
		if (destination >= 0 && outputChannel && ok && name === "ioctl" && cmd === 0x5421)
			streamFlags.set(outputChannel, record.statusFlags);
		if (name === "fcntl" && !lockCommand && ![0, 1, 2, 1030].includes(cmd)) {
			const privatePipe = Boolean(channel && privateChannels.has(channel));
			if (cmd === LINUX_F_GETPIPE_SZ && privatePipe) {
				taints.add("descriptor_observation");
				taints.add("confinement_observation");
			} else {
				const known = opened.has(objectKey(file) ?? "") || fd <= 2 || destination >= 0 || privatePipe;
				if (![3, 4].includes(cmd) || !known) unsupported(name);
			}
			if (destination >= 0 && outputChannel && ok) {
				const flags = streamFlags.get(outputChannel);
				if (cmd === 3 && flags !== undefined && (flags & OUTPUT_STATUS_FLAG_MASK) !== (result & OUTPUT_STATUS_FLAG_MASK))
					incomplete.add("output_status_changed_outside_execution");
				if (cmd === 4) {
					if (
						outputChannel.startsWith("file:") &&
						(flags === undefined ||
							record.statusFlags === undefined ||
							(flags & 0o2000) !== (record.statusFlags & 0o2000))
					)
						incomplete.add("output_status_changed_during_execution");
					streamFlags.set(outputChannel, record.statusFlags);
				}
			}
		}
		if (name === "getdents" || name === "getdents64") {
			if (ok && paths?.length) {
				if (!ephemeral?.has(paths[0]!)) {
					listed.add(paths[0]!);
					add(paths[0]!, "input");
					taints.add("descriptor_observation");
				}
			} else if (ok) {
				unsupported(name);
				incomplete.add("unmodeled_metadata:" + name + ":" + pid);
			}
			continue;
		}
		if (options.fileEvidence?.(record)) continue;
		if (isStat(name) && ok) {
			if (
				record.nullDevice ||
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
			const followSymlinks = name !== "lstat" && !(Number(args[name === "statx" ? 2 : 3] ?? 0n) & 0x100);
			for (const path of paths) {
				if (ephemeral?.has(path)) continue;
				const key = [path, followSymlinks, record.stat.fields?.join(",")].join("\0");
				const afterWrite = external.has(path) || written.has(relative(path) ?? "\0");
				const before = metadata.get(key);
				if (afterWrite && before) continue;
				const alreadyNonAtime =
					before !== undefined &&
					before.nonAtimeDigest !== undefined &&
					before.digest === before.nonAtimeDigest;
				const sameMetadata =
					before !== undefined &&
					(alreadyNonAtime
						? record.stat.nonAtimeDigest === before.nonAtimeDigest &&
							(record.stat.atimeNs === undefined ||
								before.atimeNs === undefined ||
								record.stat.atimeNs >= before.atimeNs)
						: before.digest === record.stat.digest);
				if (before && !sameMetadata) {
					if (isSelfRelatimeAdvance(before, record.stat, openedPaths.has(path) || listed.has(path))) {
						taints.add("clock");
						const nonAtimeFields = (before.fields ?? FILESYSTEM_OBSERVATION_FIELDS).filter((f) => f !== "atimeNs");
						metadata.set(key, {
							path,
							role: "metadata",
							followSymlinks,
							digest: before.nonAtimeDigest!,
							fields: nonAtimeFields,
							atimeNs: record.stat.atimeNs,
							nonAtimeDigest: before.nonAtimeDigest,
							...(before.nonSymlink || record.stat.nonSymlink ? { nonSymlink: true } : {}),
							...(afterWrite ? { afterWrite: true } : {}),
						});
						continue;
					}
					changed.add(path);
				}
				if (alreadyNonAtime && sameMetadata) {
					metadata.set(key, { ...before, atimeNs: record.stat.atimeNs ?? before.atimeNs });
					continue;
				}
				metadata.set(key, {
					path,
					role: "metadata",
					followSymlinks,
					...record.stat,
					...(afterWrite ? { afterWrite: true } : {}),
				});
			}
			continue;
		}
		if (record.operands.length && !paths) incomplete.add("unresolved_pathname:" + name + ":" + pid);
		const failure =
			result === -20
				? "ENOTDIR"
				: paths?.length === 1 && !writesFile(record) && result === -2
					? "ENOENT"
					: paths?.length === 1 && (result === -1 || result === -13 || result === -30)
						? "EACCES"
						: undefined;
		if (name === "fcntl" || name === "flock" || name === "fsync" || name === "fdatasync" || name === "statfs" || name === "fstatfs") continue;
		for (const file of paths ?? []) {
			if (ephemeral?.has(file)) continue;
			add(file, isExec(name) ? "executable" : "input", failure);
			if (
				(result === -39 || result === -17) &&
				["rmdir", "unlinkat", "rename", "renameat", "renameat2"].includes(name)
			)
				listed.add(file);
		}
	}
	if (deferredEmptyXattrs.length) {
		const ctimeCoveredKeys = new Set<string>();
		for (const entry of metadata.values()) {
			if (!entry.fields || entry.fields.includes("ctimeNs")) {
				ctimeCoveredKeys.add(`${entry.path}\0${entry.followSymlinks ? 1 : 0}`);
				if (!entry.followSymlinks && entry.nonSymlink) ctimeCoveredKeys.add(`${entry.path}\0${1}`);
			}
		}
		for (const xattr of deferredEmptyXattrs) {
			if (!ctimeCoveredKeys.has(`${xattr.target}\0${xattr.follow ? 1 : 0}`)) unsupported(xattr.name);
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
			if (path.posix.isAbsolute(item)) external.add(item);
			else written.add(item);
		}
	if (ephemeral?.size) {
		for (const target of ephemeral) {
			if (!ephemeral.has(path.posix.dirname(target))) add(target, "input", "ENOENT");
		}
	}
	const touched = new Set(
		[
			...external,
			...(ephemeral ?? []),
			...[...written].flatMap((name) => roots.map((root) => path.posix.join(root, name))),
		].flatMap((name) => [name, path.posix.dirname(name)]),
	);
	const metadataChanges = [...changed].filter((name) => !touched.has(name)).sort();
	const metadataPaths: Extract<ObservedProcessPath, { role: "metadata" }>[] = [];
	for (const { atimeNs: _a, nonAtimeDigest, relatimeArmed, nonSymlink: _n, ...entry } of metadata.values()) {
		if (relatimeArmed && nonAtimeDigest && (openedPaths.has(entry.path) || listed.has(entry.path))) {
			taints.add("clock");
			metadataPaths.push({
				...entry,
				digest: nonAtimeDigest,
				fields: (entry.fields ?? FILESYSTEM_OBSERVATION_FIELDS).filter((field) => field !== "atimeNs"),
			});
		} else {
			metadataPaths.push(entry);
		}
	}
	if (incomplete.size) taints.add("trace_incomplete");
	return {
		complete: !incomplete.size,
		paths: [
			...[...mapped].map(([name, role]) => ({
				path: name,
				role: sharedObjectRole(name, role),
				...(listed.has(name) ? { listed: true as const } : {}),
				...(failures.get(name) ? { lookupFailure: failures.get(name)! } : {}),
			})),
			...metadataPaths,
		].sort((a, b) => a.path.localeCompare(b.path)),
		taints: [...taints].sort(),
		pids: [...selected.keys()],
		tracedProcesses: selected.size,
		incompleteReasons: [...incomplete].sort(),
		streamMetadataObserved: stdoutMetadataObserved || stderrMetadataObserved,
		stderrMetadataObserved,
		...(outputStatusFlags ? { outputStatusFlags } : {}),
		...(controlledSocketUsed ? { controlledSocketUsed: true } : {}),
		...(options.captureOutput ? { output } : {}),
		...(diagnostics.size ? { unsupportedSyscalls: [...diagnostics].sort() } : {}),
		...(truncated ? { unsupportedSyscallsTruncated: true } : {}),
		...(metadataChanges.length ? { metadataChanges } : {}),
		written: [...written].sort(),
		external: [...external].sort(),
		locks: [...locks].map(([path, exclusive]) => ({ path, exclusive })),
		...(deferredXattrWrites.length ? { deferredXattrWrites } : {}),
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
		({ paths, at, opened }) =>
			at <= until && (opened || at >= since) && (!paths || paths.some((target) => targets.has(target))),
	);
}
function sharedObjectRole(observedPath: string, role: DependencyRole): DependencyRole {
	return role === "input" && /(?:^|\/)lib[^/]*\.so(?:\.|$)/.test(observedPath) ? "shared_object" : role;
}

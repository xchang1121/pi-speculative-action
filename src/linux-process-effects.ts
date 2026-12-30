import { lstatSync, type BigIntStats } from "node:fs";
import { lstat, open } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { speculativeConfig } from "./config-schema.ts";
import {
	ContentChunkPool,
	restoreArtifactContent,
} from "./content-chunks.ts";
import {
	filesystemObservationDigest,
	FilesystemReadView,
	settledFilesystemStat,
} from "./filesystem-evidence.ts";
import {
	containsAnyFilesystemPath,
	containsFilesystemPath as pathContains,
	hasErrorCode,
	ignoreMissing,
	slash,
	stableEqual,
} from "./primitives.ts";
import {
	captureAbsenceDependency,
	captureDirectoryDependency,
	captureFileDependency,
} from "./process-reuse.ts";
import type {
	DependencyRole,
	DynamicDependency,
	OrderedEffectEvent,
	ProvenanceTaint,
} from "./provenance-certificate.ts";
import type { ProvenanceCertificateStore, VerifiedArtifactClosure } from "./reuse-store.ts";
import type { SandboxWorkspaceChange, WorkspaceSandboxService } from "./workspace-sandbox.ts";
import {
	ExecutionPathProjection,
	projectDirectoryState,
	projectFileMutation,
	projectSymlinkState,
} from "./workspace-sandbox.ts";

export interface BufferedOutput {
	readonly fd: 1 | 2;
	readonly data: Buffer;
}

export const directoryState = projectDirectoryState;

/** Output events carry the target's own descriptor. */
export function loadOutputEvents(
	artifacts: VerifiedArtifactClosure,
	journal: readonly OrderedEffectEvent[],
): BufferedOutput[] {
	return journal.flatMap((event) =>
		event.kind === "output" ? [{ fd: event.fd, data: artifacts.read(event.data) }] : [],
	);
}

/** Select one surviving commit root per directory for the entire transaction. */
export function hostRootResolver(removals: readonly string[]) {
	const deleted = new Set(removals);
	const roots = new Map<string, Promise<string>>();
	const rootFor = async (directory: string): Promise<string> => {
		if (directory === path.dirname(directory)) return directory;
		if (!deleted.has(directory) && (await lstat(directory).catch(ignoreMissing))?.isDirectory()) return directory;
		return resolve(directory);
	};
	const resolve = (target: string): Promise<string> => {
		const directory = path.dirname(target);
		let root = roots.get(directory);
		if (!root) {
			root = rootFor(directory);
			roots.set(directory, root);
		}
		return root;
	};
	return resolve;
}

export async function replayChanges(
	contents: ContentChunkPool,
	artifacts: VerifiedArtifactClosure,
	journal: readonly OrderedEffectEvent[],
	projection: ExecutionPathProjection,
	externalRoots: readonly string[],
	destinations?: ReadonlyMap<string, ExecutionPathProjection>,
) {
	const changes: SandboxWorkspaceChange[] = [];
	const { workspaceRoot } = projection;
	const roots = externalRoots.map((root) => path.resolve(root));
	const hostRoot = hostRootResolver(journal.flatMap((event) =>
		event.kind === "workspace" && event.before.kind === "directory" && event.after.kind === "absent" ? [event.path] : [],
	));
	for (const event of journal) {
		if (event.kind === "output") continue;
		const mount = destinations?.get(event.path);
		const route = mount ?? projection;
		const authorized = roots.find((root) => pathContains(root, event.path));
		const target = !mount && authorized ? path.resolve(event.path) : route.toPhysical(event.path);
		const inside = !authorized && !!target && pathContains(workspaceRoot, target);
		if (!target || target === workspaceRoot ||
			(mount ? target === mount.workspaceRoot || !pathContains(mount.workspaceRoot, target)
				: !inside && (destinations || (!authorized && pathContains(projection.sourceRoot, target)))))
			throw new Error(`replay effect escapes workspace: ${event.path}`);
		const authorizedMountRoot = authorized ? mount?.workspaceRoot ?? authorized : undefined;
		const root = mount?.workspaceRoot ?? (inside ? workspaceRoot : (authorized ?? (await hostRoot(target))));
		const address = {
			root,
			target,
			resource: slash(path.relative(root, target)),
			...(authorizedMountRoot ? { authorizedMountRoot } : {}),
		};
		if (event.before.kind === "symlink" || event.after.kind === "symlink") {
			if ([event.before, event.after].some((state) => state.kind !== "absent" && state.kind !== "symlink"))
				throw new Error(`unsupported replay type change: ${event.path}`);
			changes.push({
				...address,
				kind: "symlink",
				...(event.before.kind === "symlink" ? { before: projectSymlinkState(event.before) } : {}),
				...(event.after.kind === "symlink" ? { after: projectSymlinkState(event.after) } : {}),
			});
			continue;
		}
		if (event.before.kind === "directory" || event.after.kind === "directory") {
			if ([event.before, event.after].some((state) => state.kind !== "absent" && state.kind !== "directory"))
				throw new Error(`unsupported replay type change: ${event.path}`);
			changes.push({
				...address,
				kind: "directory",
				...(event.before.kind === "directory" ? { before: projectDirectoryState(event.before) } : {}),
				...(event.after.kind === "directory" ? { after: projectDirectoryState(event.after) } : {}),
			});
			continue;
		}
		if (
			(event.operation === "set_metadata" || event.operation === "replace_metadata") &&
			event.before.kind === "file_metadata" &&
			event.after.kind === "file_metadata"
		) {
			changes.push({
				...address,
				operation: event.operation,
				contentDigest: event.before.contentDigest,
				contentSize: event.before.size,
				beforeMode: event.before.mode,
				beforeModified: event.before.modified,
				afterMode: event.after.mode,
				afterModified: event.after.modified,
			});
			continue;
		}
		changes.push({
			...address,
			...projectFileMutation(event, (name) => route.toPhysical(name)!),
			...(event.before.kind === "file"
				? {
						before: await restoreArtifactContent(contents, event.before.data, artifacts),
						beforeMode: event.before.mode,
					}
				: {}),
			...(event.after.kind === "file"
				? {
						after: await restoreArtifactContent(contents, event.after.data, artifacts),
						afterMode: event.after.mode,
						afterModified: event.after.modified,
					}
				: {}),
		});
	}
	return changes;
}

export async function replayFilesystemEffects(
	owner: Pick<WorkspaceSandboxService, "commitDelta">,
	store: ProvenanceCertificateStore,
	artifacts: VerifiedArtifactClosure,
	journal: readonly OrderedEffectEvent[],
	projection: ExecutionPathProjection,
	options?: {
		readonly externalRoots?: readonly string[];
		readonly destinations?: ReadonlyMap<string, ExecutionPathProjection>;
		readonly verifyUnderLocks?: () => string | undefined;
	},
) {
	await using view = options?.destinations ? FilesystemReadView.ambient() : undefined;
	const contents = new ContentChunkPool(store);
	try {
		const changes = await replayChanges(contents, artifacts, journal, projection, options?.externalRoots ?? [], options?.destinations);
		if (changes.length)
			await owner.commitDelta(
				{ changes, output: { result: { content: [], details: {} }, isError: false } },
				view,
				options?.verifyUnderLocks,
			);
	} finally {
		await contents.dispose();
	}
}

/** binfmt_script's interpreter (the first word after `#!`) or a little-endian ELF64's PT_INTERP. */
export async function imageInterpreter(file: string): Promise<string | undefined> {
	await using handle = await open(file, "r").catch(() => undefined);
	const head = Buffer.alloc(256);
	const read = handle ? (await handle.read(head, 0, 256, 0)).bytesRead : 0;
	if (head.subarray(0, 2).toString("latin1") === "#!")
		return /^[ \t]*([^ \t\n\0]+)/.exec(head.subarray(2, read).toString("latin1"))?.[1];
	if (read < 64 || head.readUInt32BE(0) !== 0x7f454c46 || head[4] !== 2 || head[5] !== 1) return undefined;
	const offset = Number(head.readBigUInt64LE(32));
	const size = head.readUInt16LE(54);
	const count = Math.min(head.readUInt16LE(56), speculativeConfig().processReuse.interpreterProgramHeaders);
	const table = Buffer.alloc(size * count);
	await handle!.read(table, 0, table.length, offset);
	for (let entry = 0; size >= 56 && entry < count; entry++) {
		if (table.readUInt32LE(entry * size) !== 3) continue;
		const name = Buffer.alloc(Math.min(Number(table.readBigUInt64LE(entry * size + 32)), 4096));
		await handle!.read(name, 0, name.length, Number(table.readBigUInt64LE(entry * size + 8)));
		return name.toString("latin1").split("\0")[0] || undefined;
	}
}

export async function captureHostObjectDependency(
	physical: string,
	logical: string,
	role: DependencyRole,
	listed: boolean,
	info: BigIntStats | undefined,
	view: FilesystemReadView,
	options?: { signal?: AbortSignal; maxFileBytes?: number },
): Promise<DynamicDependency | undefined> {
	if (!info) return captureAbsenceDependency(physical, logical, false, [], undefined, view);
	if (info.isDirectory())
		return captureDirectoryDependency(physical, logical, true, [], listed, undefined, view, info);
	if (!info.isFile()) return undefined;
	return (await captureFileDependency(physical, logical, role, { ...options, view, includeMetadata: true, knownStat: info })).dependency;
}

export async function captureContentAddressedDependency(
	target: string,
	role: DependencyRole | "metadata",
	view: FilesystemReadView,
	settings = speculativeConfig().processReuse,
): Promise<DynamicDependency | undefined> {
	if (role === "metadata" || !settings.contentAddressedPaths.some((root) => pathContains(root, target))) return;
	const info = await view.stat(target, false).catch(ignoreMissing);
	if (!info?.isFile() || !settledFilesystemStat(info, Date.now(), target)) return;
	const fields = ["dev", "ino", "mode", "size", "mtimeNs", "ctimeNs"] as const;
	return {
		kind: "metadata",
		path: slash(target),
		followSymlinks: false,
		fields,
		digest: filesystemObservationDigest(info, fields),
	};
}

export function mergeDynamicDependency(
	existing: DynamicDependency | undefined,
	incoming: DynamicDependency,
): DynamicDependency | "conflict" {
	if (!existing) return incoming;
	if (
		existing.kind === "file" &&
		incoming.kind === "file" &&
		stableEqual({ ...existing, role: incoming.role }, incoming)
	)
		return existing.role !== "executable" && incoming.role === "executable" ? incoming : existing;
	if (existing.kind === "absence" && incoming.kind === "absence") {
		const { ephemeral: existingEphemeral, ...existingRest } = existing;
		const { ephemeral: incomingEphemeral, ...incomingRest } = incoming;
		if (
			Object.entries(incomingRest).every(
				([key, value]) => !(key in existingRest) || stableEqual(Reflect.get(existingRest, key), value),
			)
		) {
			const merged = { ...existingRest, ...incomingRest } as Extract<DynamicDependency, { kind: "absence" }>;
			return existingEphemeral && incomingEphemeral ? { ...merged, ephemeral: true } : merged;
		}
		return "conflict";
	}
	// A listing adds evidence to reaching the same directory; neither observation may replace conflicting evidence.
	if (
		existing.kind === incoming.kind &&
		incoming.kind === "directory" &&
		Object.entries(incoming).every(
			([key, value]) => !(key in existing) || stableEqual(Reflect.get(existing, key), value),
		)
	)
		return { ...existing, ...incoming };
	return stableEqual(existing, incoming) ? existing : "conflict";
}

/** Also what memory allocators (jemalloc, glibc) read at startup to size their mappings. */
export function classifyObservedSpecialPath(
	observedPath: string,
	settings = speculativeConfig().processReuse,
	includeStableDevices = true,
): "ignored" | ProvenanceTaint | undefined {
	if (
		(includeStableDevices && settings.stableDevices.includes(observedPath)) ||
		containsAnyFilesystemPath(settings.kernelConfigurationPaths, observedPath)
	)
		return "ignored";
	// A process reading its own state, or the host's CPU, sysctl, and cgroup limits, observes this one run like the clock or its pid.
	if (observedPath === "/proc" || observedPath === "/proc/mounts") return "confinement_observation";
	if (/^\/proc\/(?:self|thread-self|\d+)(?:\/|$)/.test(observedPath))
		return /\/(?:limits|mounts|mountinfo|mountstats)$/.test(observedPath)
			? "confinement_observation"
			: "pid_observation";
	// Reopening an inherited descriptor reaches what that descriptor carries, like a jobserver pipe, not a host file.
	if (/^\/dev\/fd\/\d+$/.test(observedPath)) return "descriptor_observation";
	if (/^\/dev\/u?random$/.test(observedPath)) return "random";
	if (/^\/(?:proc|sys)(?:\/|$)/.test(observedPath)) return "clock";
	return undefined;
}

function sensitivePathExistsSync(target: string): boolean {
	try {
		lstatSync(target);
		return true;
	} catch (error) {
		// Fail closed on EACCES/EPERM; only omit paths proven absent (ENOENT/ENOTDIR),
		// which remain guarded by absence dependencies and producer confinement fingerprints.
		return !hasErrorCode(error, "ENOENT") && !hasErrorCode(error, "ENOTDIR");
	}
}

export function sensitivePaths(storeRoot: string, additional: readonly string[] | undefined) {
	const home = os.homedir();
	const credentials = speculativeConfig()
		.processReuse.sensitivePaths.map((name) =>
			name.startsWith("~/") ? path.join(home, name.slice(2)) : path.resolve(name),
		)
		.filter(sensitivePathExistsSync);
	return Object.freeze([
		...new Set(
			[storeRoot, ...credentials, ...(additional ?? [])]
				.filter(path.isAbsolute)
				.map((value) => path.resolve(value)),
		),
	]);
}

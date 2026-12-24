import { AsyncLocalStorage } from "node:async_hooks";
import type { ExecFileOptions } from "node:child_process";
import { execFile } from "node:child_process";
import { hash, webcrypto } from "node:crypto";
import { constants as fsConstants, mkdirSync } from "node:fs";
import { access, realpath } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify, types } from "node:util";
import { speculativeConfig } from "./config-schema.ts";
let runtimeTempDir: string | undefined;
/** Isolated temp root so internal sandbox/cache directories do not mutate /tmp mtime. */
export function speculativeTempDir(): string {
	if (!runtimeTempDir) {
		const uid = typeof process.getuid === "function" ? String(process.getuid()) : "user";
		runtimeTempDir = path.join(os.tmpdir(), `pi-speculative-runtime-${uid}`);
		mkdirSync(runtimeTempDir, { recursive: true, mode: 0o700 });
	}
	return runtimeTempDir;
}
export function errorMessage(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}
export function errorDetail(error: unknown): string {
	return error instanceof Error ? `${error.name}: ${error.message}` : String(error);
}
export function hasErrorCode(error: unknown, code: string): boolean {
	return Boolean(error && typeof error === "object" && "code" in error && error.code === code);
}
export function resourceBudgetError(detail: string, snapshotScoped = false) {
	return Object.assign(new Error(detail), {
		code: "ERR_RESOURCE_BUDGET",
		...(snapshotScoped ? { snapshotScoped: true as const } : {}),
	});
}
export function isMissing(error: unknown): boolean {
	return hasErrorCode(error, "ENOENT");
}
export function ignoreMissing(error: unknown): undefined {
	if (!isMissing(error)) throw error;
}
/** Stable dependency-first traversal. Missing vertices and cycles reject the whole graph. */
export function dependencyOrder<Node>(
	roots: Iterable<Node>,
	dependencies: (node: Node) => Iterable<Node | undefined>,
): Node[] | undefined {
	const states = new Map<Node, boolean>();
	const ordered: Node[] = [];
	for (const root of roots) {
		const pending: Array<readonly [Node | undefined, boolean]> = [[root, false]];
		while (pending.length) {
			const [node, finished] = pending.pop()!;
			if (node === undefined) return undefined;
			if (finished) {
				states.set(node, true);
				ordered.push(node);
				continue;
			}
			const state = states.get(node);
			if (state === true) continue;
			if (state === false) return undefined;
			states.set(node, false);
			pending.push([node, true]);
			const parents = [...dependencies(node)];
			for (let index = parents.length - 1; index >= 0; index--) pending.push([parents[index], false]);
		}
	}
	return ordered;
}
/** Stable, compact identity for structured runtime configuration and schemas. */
export function stableValueHash(value: unknown): string {
	return hash("sha256", stableStringify(value)).slice(0, 32);
}
export type Sha256Digest = `sha256:${string}`;
export function sha256Digest(value: string | Uint8Array): Sha256Digest {
	return `sha256:${hash("sha256", value)}`;
}
/** The same digest; large content is hashed on the thread pool, leaving the event loop free. */
export const sha256DigestAsync = async (value: Uint8Array): Promise<Sha256Digest> =>
	value.byteLength < speculativeConfig().filesystem.directoryReadBytes
		? sha256Digest(value)
		: `sha256:${Buffer.from(await webcrypto.subtle.digest("SHA-256", value)).toString("hex")}`;
export function digestObject(value: unknown): Sha256Digest {
	return sha256Digest(stableStringify(value));
}
export function isSha256Digest(value: unknown): value is Sha256Digest {
	return typeof value === "string" && /^sha256:[0-9a-f]{64}$/.test(value);
}
/** Validate discrete quantities without coercing, rounding or clamping malformed evidence. */
export function isSafeCount(value: unknown, minimum = 0, maximum = Number.MAX_SAFE_INTEGER): value is number {
	return Number.isSafeInteger(value) && (value as number) >= minimum && (value as number) <= maximum;
}
export function isFiniteNumber(value: unknown): value is number {
	return typeof value === "number" && Number.isFinite(value);
}
/** Clamp measured values; non-finite and missing evidence contributes zero. */
export function nonNegativeFinite(value: unknown): number {
	return isFiniteNumber(value) ? Math.max(0, value) : 0;
}
export function nonNegativeCount(value: unknown): number {
	return isFiniteNumber(value) ? Math.max(0, Math.floor(value)) : 0;
}
export function positiveCount(value: unknown): number {
	return isFiniteNumber(value) ? Math.max(1, Math.floor(value)) : 1;
}
export function finiteNumber(value: unknown): number | undefined {
	return isFiniteNumber(value) ? value : undefined;
}
/** Copy and increment own data keys; arbitrary names never address inherited properties. */
export function incrementCounts(
	target: Readonly<Record<string, number>>,
	keys: readonly string[],
): Record<string, number> {
	const counts = {
		...Object.fromEntries(keys.map((key) => [key, 0])),
		...target,
	};
	for (const key of keys) counts[key]!++;
	return counts;
}
export const slash = (value: string, separator = path.sep): string =>
	separator === "/" ? value : value.replaceAll(separator, "/");
/** Normalize a logical resource without folding case. */
export function normalizeLogicalPath(value: string): string {
	const normalized = path.posix.normalize(slash(value));
	return normalized === "/" || /^[A-Za-z]:\/$/.test(normalized) ? normalized : normalized.replace(/\/$/, "");
}
/** Preserve the spelling of a resolved physical path; the backing volume may distinguish case. */
/** An absolute POSIX path without an empty, `.` or `..` segment, or trailing slash (optionally disallowing `\`). */
export function isNormalizedAbsolutePosix(value: string, rejectBackslash = false): boolean {
	const len = value.length;
	if (len === 0 || value.charCodeAt(0) !== 47) return false;
	if (len === 1) return rejectBackslash;
	if (value.charCodeAt(len - 1) === 47) return false;
	if (rejectBackslash && value.indexOf("\\") !== -1) return false;
	if (value.indexOf("//") !== -1) return false;
	let idx = value.indexOf("/.");
	while (idx !== -1) {
		const next = idx + 2;
		if (
			next === len ||
			value.charCodeAt(next) === 47 ||
			(value.charCodeAt(next) === 46 && (next + 1 === len || value.charCodeAt(next + 1) === 47))
		)
			return false;
		idx = value.indexOf("/.", next);
	}
	return true;
}
export function filesystemPathKey(value: string): string {
	if (path.sep === "/" && isNormalizedAbsolutePosix(value, true)) return value;
	return slash(path.resolve(value));
}
/** Windows drive letters never distinguish case; directory names may, so they keep their exact spelling. */
export function sameFilesystemPath(left: string, right: string): boolean {
	const drive = (value: string) =>
		process.platform === "win32" ? value.replace(/^[a-z](?=:)/u, (letter) => letter.toUpperCase()) : value;
	return drive(left) === drive(right);
}
export function relativeFilesystemPath(root: string, target: string): string | undefined {
	if (path.sep === "/") {
		if (root === "/" && (target === "/" || isNormalizedAbsolutePosix(target)))
			return target === "/" ? "" : target.slice(1);
		if (isNormalizedAbsolutePosix(root) && isNormalizedAbsolutePosix(target))
			return target === root
				? ""
				: target.length > root.length && target.charCodeAt(root.length) === 47 && target.startsWith(root)
					? target.slice(root.length + 1)
					: undefined;
	}
	const resolvedRoot = path.resolve(root);
	const resolvedTarget = path.resolve(target);
	const relative = path.relative(resolvedRoot, resolvedTarget);
	if (relative === "") return sameFilesystemPath(resolvedRoot, resolvedTarget) ? "" : undefined;
	if (relative === ".." || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative))
		return undefined;
	return sameFilesystemPath(path.resolve(resolvedRoot, relative), resolvedTarget) ? relative : undefined;
}
export const containsFilesystemPath = (root: string, target: string): boolean =>
	relativeFilesystemPath(root, target) !== undefined;
export interface FilesystemPathIndex {
	readonly visitOverlaps: (names: readonly string[], visit: (path: string, covered: boolean) => void) => void;
	readonly hasExact: (target: string) => boolean;
	readonly hasChildOrSelf: (target: string) => boolean;
	readonly hasDirectChildOrSelf: (target: string) => boolean;
	readonly hasAncestorOrSelf: (target: string) => boolean;
	readonly overlaps: (target: string) => boolean;
}
export const normalizeIndexKey = (value: string): string => {
	const key = filesystemPathKey(value);
	return process.platform === "win32" ? key.replace(/^[a-z](?=:)/u, (letter) => letter.toUpperCase()) : key;
};
const parentIndexKey = (key: string): string | undefined => {
	if (path.sep === "/") {
		if (key === "/") return undefined;
		const sep = key.lastIndexOf("/");
		return sep <= 0 ? "/" : key.slice(0, sep);
	}
	const parent = normalizeIndexKey(path.dirname(key));
	return parent === key ? undefined : parent;
};
const filesystemPathIndices = new WeakMap<readonly string[], FilesystemPathIndex>();
/** Find the first entry in lexical order at or after a complete path or directory prefix. */
function pathLowerBound(names: readonly string[], key: string): number {
	let lo = 0;
	let hi = names.length;
	while (lo < hi) {
		const mid = lo + Math.floor((hi - lo) / 2);
		if (names[mid]! < key) lo = mid + 1;
		else hi = mid;
	}
	return lo;
}
const directoryPrefix = (name: string) => name.endsWith("/") ? name : name + "/";
/** Precomputed O(depth) exact/ancestor/descendant index cached per changed-path array. */
export function filesystemPathIndex(paths: readonly string[]): FilesystemPathIndex {
	const cached = filesystemPathIndices.get(paths);
	if (cached) return cached;
	const exact = new Set<string>();
	const ancestors = new Set<string>();
	const parents = new Set<string>();
	for (const raw of paths) {
		const key = normalizeIndexKey(raw);
		exact.add(key);
		const parent = parentIndexKey(key);
		if (parent !== undefined) parents.add(parent);
		for (let cur: string | undefined = key; cur !== undefined; cur = parentIndexKey(cur)) {
			if (ancestors.has(cur)) break;
			ancestors.add(cur);
		}
	}
	let roots: string[] | undefined;
	const prefixes = () => {
		if (roots) return roots;
		roots = [];
		for (const prefix of [...exact].map(directoryPrefix).sort())
			if (!roots.length || !prefix.startsWith(roots[roots.length - 1]!)) roots.push(prefix);
		return roots;
	};
	const hasAncestorOrSelfKey = (key: string): boolean => {
		const roots = prefixes();
		const index = pathLowerBound(roots, key);
		if (index > 0 && key.startsWith(roots[index - 1]!)) return true;
		return exact.has(key);
	};
	const index: FilesystemPathIndex = {
		/** Visit only observed paths that intersect a change. Directory prefixes are disjoint. */
		visitOverlaps: (names, visit) => {
			for (const key of ancestors) visit(key, exact.has(key));
			for (const prefix of prefixes())
				for (let i = pathLowerBound(names, prefix); i < names.length && names[i]!.startsWith(prefix); i++)
					visit(names[i]!, true);
		},
		hasExact: (target) => exact.has(normalizeIndexKey(target)),
		hasChildOrSelf: (target) => ancestors.has(normalizeIndexKey(target)),
		hasDirectChildOrSelf: (target) => {
			const key = normalizeIndexKey(target);
			return exact.has(key) || parents.has(key);
		},
		hasAncestorOrSelf: (target) => hasAncestorOrSelfKey(normalizeIndexKey(target)),
		overlaps: (target) => {
			const key = normalizeIndexKey(target);
			return ancestors.has(key) || hasAncestorOrSelfKey(key);
		},
	};
	if (paths.every((name) => path.isAbsolute(name))) filesystemPathIndices.set(paths, index);
	return index;
}
export function containsAnyFilesystemPath(roots: readonly string[], target: string): boolean {
	if (!roots.length) return false;
	if (path.sep !== "/") return roots.some((root) => containsFilesystemPath(root, target));
	return filesystemPathIndex(roots).hasAncestorOrSelf(target);
}
export function containsLogicalPath(root: string, target: string): boolean {
	if (isNormalizedAbsolutePosix(root) && isNormalizedAbsolutePosix(target)) {
		if (root === "/") return true;
		return (
			target === root ||
			(target.length > root.length && target.charCodeAt(root.length) === 47 && target.startsWith(root))
		);
	}
	const relative = path.posix.relative(normalizeLogicalPath(root), normalizeLogicalPath(target));
	return (
		relative === "" || (relative !== ".." && !relative.startsWith("../") && !path.posix.isAbsolute(relative))
	);
}
const LAYERED_MAP_TOMBSTONE = Symbol("layered-map-tombstone");
const LAYERED_MAP_MAX_DEPTH = 16;

function asMapIterator<T>(iter: IterableIterator<T>): MapIterator<T> {
	const ctor = (globalThis as { Iterator?: { from<U>(value: Iterable<U>): MapIterator<U> } }).Iterator;
	if (ctor) return ctor.from(iter);
	return Object.assign(iter, { [Symbol.dispose]() { iter.return?.(); } }) as unknown as MapIterator<T>;
}

/** Copy-on-write layered ReadonlyMap with an isolated mutable delta over large immutable baselines. */
export class LayeredMap<Key, Value> implements ReadonlyMap<Key, Value> {
	private readonly base: ReadonlyMap<Key, Value>;
	private readonly delta: Map<Key, Value | typeof LAYERED_MAP_TOMBSTONE>;
	private currentSize: number;
	private readonly depth: number;
	private sealed = false;

	constructor(
		base: ReadonlyMap<Key, Value>,
		delta: Map<Key, Value | typeof LAYERED_MAP_TOMBSTONE> = new Map(),
		size = base.size,
		depth = base instanceof LayeredMap ? base.depth + 1 : 1,
	) {
		this.base = base;
		this.delta = delta;
		this.currentSize = size;
		this.depth = depth;
	}
	static fork<Key, Value>(base: ReadonlyMap<Key, Value>): LayeredMap<Key, Value> {
		const isolatedBase =
			base instanceof LayeredMap
				? base.delta.size === 0
					? base.base
					: base.sealed
						? base
						: new LayeredMap(base.base, new Map(base.delta), base.currentSize, base.depth)
				: base;
		return new LayeredMap(isolatedBase);
	}
	/**
	 * When `left` and `right` share a LayeredMap ancestor, return the exact superset of keys
	 * modified since their lowest common ancestor in O(|delta|) time; otherwise return undefined.
	 */
	static diffKeys<Key, Value>(
		left: ReadonlyMap<Key, Value>,
		right: ReadonlyMap<Key, Value>,
	): Iterable<Key> | undefined {
		if (left === right) return [];
		if (!(left instanceof LayeredMap) && !(right instanceof LayeredMap)) return undefined;
		const leftChain = new Set<ReadonlyMap<Key, Value>>();
		let cur: ReadonlyMap<Key, Value> | undefined = left;
		while (cur) {
			leftChain.add(cur);
			cur = cur instanceof LayeredMap ? cur.base : undefined;
		}
		let lca: ReadonlyMap<Key, Value> | undefined;
		cur = right;
		while (cur) {
			if (leftChain.has(cur)) {
				lca = cur;
				break;
			}
			cur = cur instanceof LayeredMap ? cur.base : undefined;
		}
		if (!lca) return undefined;
		const keys = new Set<Key>();
		for (let node: ReadonlyMap<Key, Value> = left; node !== lca && node instanceof LayeredMap; node = node.base) {
			for (const key of node.delta.keys()) keys.add(key);
		}
		for (let node: ReadonlyMap<Key, Value> = right; node !== lca && node instanceof LayeredMap; node = node.base) {
			for (const key of node.delta.keys()) keys.add(key);
		}
		return keys;
	}
	get size(): number {
		return this.currentSize;
	}
	get(key: Key): Value | undefined {
		if (this.delta.has(key)) {
			const value = this.delta.get(key);
			return value === LAYERED_MAP_TOMBSTONE ? undefined : value;
		}
		return this.base.get(key);
	}
	has(key: Key): boolean {
		if (this.delta.has(key)) return this.delta.get(key) !== LAYERED_MAP_TOMBSTONE;
		return this.base.has(key);
	}
	set(key: Key, value: Value): this {
		if (this.sealed) throw new Error("LayeredMap is sealed");
		const had = this.has(key);
		this.delta.set(key, value);
		if (!had) this.currentSize++;
		return this;
	}
	delete(key: Key): boolean {
		if (this.sealed) throw new Error("LayeredMap is sealed");
		if (!this.has(key)) return false;
		if (this.base.has(key)) this.delta.set(key, LAYERED_MAP_TOMBSTONE);
		else this.delta.delete(key);
		this.currentSize--;
		return true;
	}
	compact(): ReadonlyMap<Key, Value> {
		if (this.delta.size === 0) return this.base;
		if (this.depth >= LAYERED_MAP_MAX_DEPTH || this.delta.size >= this.base.size) return new Map(this);
		this.sealed = true;
		return this;
	}
	private *iterEntries(): IterableIterator<[Key, Value]> {
		for (const [key, value] of this.base) {
			if (!this.delta.has(key)) yield [key, value];
		}
		for (const [key, value] of this.delta) {
			if (value !== LAYERED_MAP_TOMBSTONE) yield [key, value];
		}
	}
	entries(): MapIterator<[Key, Value]> {
		return asMapIterator(this.iterEntries());
	}
	keys(): MapIterator<Key> {
		const self = this;
		return asMapIterator(
			(function* () {
				for (const [key] of self.iterEntries()) yield key;
			})(),
		);
	}
	values(): MapIterator<Value> {
		const self = this;
		return asMapIterator(
			(function* () {
				for (const [, value] of self.iterEntries()) yield value;
			})(),
		);
	}
	[Symbol.iterator](): MapIterator<[Key, Value]> {
		return this.entries();
	}
	forEach(callbackfn: (value: Value, key: Key, map: ReadonlyMap<Key, Value>) => void, thisArg?: unknown): void {
		for (const [key, value] of this.iterEntries()) callbackfn.call(thisArg, value, key, this);
	}
}

/** Fixed-entry LRU map used for derived state that is always safe to recompute. */
export class BoundedRecencyMap<Key, Value> extends Map<Key, Value> {
	private readonly capacity: number | (() => number);
	private readonly evicted?: (value: Value) => void;
	constructor(capacity: number | (() => number), evicted?: (value: Value) => void) {
		super();
		this.capacity = capacity;
		this.evicted = evicted;
	}
	get(key: Key): Value | undefined {
		const value = super.get(key);
		if (value === undefined && !this.has(key)) return undefined;
		super.delete(key);
		super.set(key, value as Value);
		return value;
	}
	set(key: Key, value: Value): this {
		super.delete(key);
		super.set(key, value);
		const limit = Math.max(1, Math.floor(typeof this.capacity === "function" ? this.capacity() : this.capacity));
		while (this.size > limit) {
			const [oldest, removed] = this.entries().next().value!;
			super.delete(oldest);
			this.evicted?.(removed);
		}
		return this;
	}
}
interface CapabilityCacheEntry<Cap> {
	readonly pending: Promise<Cap>;
	expiresAt?: number;
}
/** Shared negative-TTL memoization and quarantine state for filesystem capability registries. */
export class CapabilityMemoizer<Cap extends { readonly available: boolean; readonly detail: string }> {
	private readonly degraded = new Map<string, string>();
	private readonly caches: BoundedRecencyMap<string, CapabilityCacheEntry<Cap>>[] = [];
	private disabled?: string | Error;
	private readonly disposedMessage: string;
	private readonly degradedPrefix: string;
	private readonly limitMessage: (count: number) => string;
	constructor(options: {
		readonly disposedMessage: string;
		readonly degradedPrefix: string;
		readonly limitMessage: (count: number) => string;
	}) {
		this.disposedMessage = options.disposedMessage;
		this.degradedPrefix = options.degradedPrefix;
		this.limitMessage = options.limitMessage;
	}
	createCache(): BoundedRecencyMap<string, CapabilityCacheEntry<Cap>> {
		const cache = new BoundedRecencyMap<string, CapabilityCacheEntry<Cap>>(
			() => speculativeConfig().filesystem.overlayRequests,
		);
		this.caches.push(cache);
		return cache;
	}
	get disabledDetail(): string | undefined {
		if (this.disabled instanceof Error) throw this.disabled;
		return this.disabled;
	}
	memoized(
		cache: BoundedRecencyMap<string, CapabilityCacheEntry<Cap>>,
		key: string,
		load: () => Promise<Cap>,
	): Promise<Cap> {
		const disabled = this.disabledDetail;
		if (disabled) return Promise.resolve({ available: false, detail: disabled } as Cap);
		const now = Date.now();
		const cached = cache.get(key);
		if (cached && (cached.expiresAt === undefined || cached.expiresAt > now)) return cached.pending;
		if (cached) cache.delete(key);
		const entry: CapabilityCacheEntry<Cap> = { pending: Promise.resolve().then(load) };
		cache.set(key, entry);
		void entry.pending.then(
			(cap) => {
				if (!cap.available) entry.expiresAt = Date.now() + speculativeConfig().filesystem.overlayNegativeMs;
			},
			() => {
				entry.expiresAt = Date.now() + speculativeConfig().filesystem.overlayNegativeMs;
			},
		);
		return entry.pending;
	}
	applyQuarantine(capability: Cap, key?: string): Cap {
		const detail = this.disabledDetail ?? (capability.available && key ? this.degraded.get(key) : undefined);
		return detail ? ({ available: false, detail } as Cap) : capability;
	}
	markDegraded(key: string, detail: string): void {
		if (this.disabled) return;
		const limit = speculativeConfig().filesystem.overlayRequests;
		if (!this.degraded.has(key) && this.degraded.size >= limit) {
			this.disable(this.limitMessage(limit + 1));
			return;
		}
		this.degraded.set(key, `${this.degradedPrefix}: ${detail}`);
	}
	dispose(): void {
		if (!(this.disabled instanceof Error)) this.disable(new Error(this.disposedMessage));
	}
	private disable(reason: string | Error): void {
		this.disabled = reason;
		for (const cache of this.caches) cache.clear();
		this.degraded.clear();
	}
}
/** A field-addressable object; this is not a proof of plain or immutable data. */
export function isRecord(value: unknown): value is Record<string, unknown> {
	return isObject(value) && !Array.isArray(value);
}
export function asRecord(value: unknown): Record<string, unknown> | undefined {
	return isRecord(value) ? value : undefined;
}
/** JSON.stringify with UTF-16-ordered named keys, numeric indices first, and no intermediate object tree. */
export function stableStringify(value: unknown): string {
	return serialize(value) as string;
}
/** Structural equality with stableStringify's object/array semantics, without allocating strings. */
export function stableEqual(left: unknown, right: unknown): boolean {
	if (left === right) return true;
	if (!isObject(left) || !isObject(right)) return false;
	return equalObject(left, right);
}
export function deepFreeze<Value>(value: Value): Value {
	if (!value || typeof value !== "object" || Object.isFrozen(value)) return value;
	for (const child of Object.values(value as Record<string, unknown>)) deepFreeze(child);
	return Object.freeze(value);
}
const immutableSnapshots = new WeakSet<object>();
/** Only owned, lossless data trees can carry an immutable execution identity. */
export function isImmutableSnapshot(value: unknown): boolean {
	return isObject(value)
		? immutableSnapshots.has(value)
		: value === undefined ||
				value === null ||
				typeof value === "string" ||
				typeof value === "boolean" ||
				(isFiniteNumber(value) && !Object.is(value, -0));
}
/** Each invocation owns its structured values, including already sealed data. */
export function immutableSnapshot<Value>(value: Value): Value {
	const owned = structuredClone(value);
	const seen = new WeakSet<object>();
	const freeze = (item: unknown): boolean => {
		if (!isObject(item)) return isImmutableSnapshot(item);
		if (seen.has(item)) return false;
		seen.add(item);
		const array = Array.isArray(item);
		const keys = Object.keys(item);
		let immutable = Object.getPrototypeOf(item) === (array ? Array.prototype : Object.prototype);
		if (array && (keys.length !== item.length || keys.some((key) => !isArrayIndex(key)))) immutable = false;
		for (const child of Object.values(item)) if (!freeze(child) || child === undefined) immutable = false;
		Object.freeze(item);
		if (immutable) immutableSnapshots.add(item);
		return immutable;
	};
	freeze(owned);
	return owned;
}
/** Own every enumerable data key, including symbols, without flattening opaque objects or invoking accessors. */
export function cloneSharedData<Value>(value: Value): Value {
	const seen = new WeakMap<object, object>();
	const copy = (item: unknown): unknown => {
		if (typeof item === "function" || typeof item === "symbol") throw new Error("shared_output_not_data");
		if (!isObject(item)) return item;
		if (types.isProxy(item)) throw new Error("shared_output_not_data");
		if (seen.has(item)) return seen.get(item);
		const array = Array.isArray(item);
		if (Object.getPrototypeOf(item) !== (array ? Array.prototype : Object.prototype))
			throw new Error("shared_output_not_data");
		const owned = array ? new Array(item.length) : {};
		seen.set(item, owned);
		for (const key of Reflect.ownKeys(item)) {
			const property = Object.getOwnPropertyDescriptor(item, key)!;
			if (!("value" in property) || (!property.enumerable && !(array && key === "length")))
				throw new Error("shared_output_not_data");
			if (array && key === "length") continue;
			Object.defineProperty(owned, key, {
				value: copy(property.value),
				enumerable: true,
				writable: true,
				configurable: true,
			});
		}
		return owned;
	};
	return copy(value) as Value;
}
function equalObject(left: object, right: object): boolean {
	const leftArray = Array.isArray(left);
	const rightArray = Array.isArray(right);
	if (leftArray || rightArray) {
		if (!leftArray || !rightArray || left.length !== right.length) return false;
		for (let index = 0; index < left.length; index++)
			if (!equalSlot(left[index], right[index], true)) return false;
		return true;
	}
	const leftRecord = left as Record<string, unknown>;
	const rightRecord = right as Record<string, unknown>;
	for (const key of new Set([...Object.keys(leftRecord), ...Object.keys(rightRecord)])) {
		if (!equalSlot(leftRecord[key], rightRecord[key], false)) return false;
	}
	return true;
}
function equalSlot(left: unknown, right: unknown, arraySlot: boolean): boolean {
	if (isObject(left) || isObject(right)) return isObject(left) && isObject(right) && equalObject(left, right);
	return (
		(JSON.stringify(left) ?? (arraySlot ? "null" : undefined)) ===
		(JSON.stringify(right) ?? (arraySlot ? "null" : undefined))
	);
}
function serialize(value: unknown): string | undefined {
	if (!value || typeof value !== "object") return JSON.stringify(value);
	if (Array.isArray(value)) {
		let result = "[";
		for (let index = 0; index < value.length; index++) {
			if (index) result += ",";
			result += serialize(value[index]) ?? "null";
		}
		return `${result}]`;
	}
	const record = value as Record<string, unknown>;
	const keys = Object.keys(record);
	let firstNamed = 0;
	while (firstNamed < keys.length && isArrayIndex(keys[firstNamed]!)) firstNamed++;
	keys.push(...keys.splice(firstNamed).sort());
	let result = "{";
	let first = true;
	for (const key of keys) {
		const item = serialize(record[key]);
		if (item === undefined) continue;
		if (!first) result += ",";
		result += `${JSON.stringify(key)}:${item}`;
		first = false;
	}
	return `${result}}`;
}
function isArrayIndex(value: string) {
	const index = Number(value);
	return isSafeCount(index, 0, 4294967294) && String(index) === value;
}
export function isObject(value: unknown): value is object {
	return value !== null && typeof value === "object";
}
/** Fast approximate byte-size estimator replacing hot-path `v8.serialize(value).byteLength`. */
export function estimateStructuredBytes(value: unknown, seen?: Set<object>): number {
	if (value === null || value === undefined || typeof value === "boolean") return 4;
	if (typeof value === "number" || typeof value === "bigint") return 8;
	if (typeof value === "string") return Buffer.byteLength(value) + 8;
	if (typeof value === "function" || typeof value === "symbol") return Number.MAX_SAFE_INTEGER;
	if (typeof value !== "object") return 8;
	if (types.isProxy(value)) return Number.MAX_SAFE_INTEGER;
	if (ArrayBuffer.isView(value) || value instanceof ArrayBuffer) return value.byteLength + 16;
	if (value instanceof Date) return 16;
	if (value instanceof RegExp) return Buffer.byteLength(value.source) + 16;
	if (value instanceof Error) return Buffer.byteLength(value.message) + 64;
	const active = seen ?? new Set<object>();
	if (active.has(value)) return 8;
	active.add(value);
	let size = 16;
	const add = (n: number) => (n === Number.MAX_SAFE_INTEGER ? ((size = n), false) : ((size += n), true));
	if (Array.isArray(value)) {
		for (let i = 0; i < value.length; i++) if (!add(estimateStructuredBytes(value[i], active))) return size;
	} else if (value instanceof Map) {
		for (const [k, v] of value)
			if (!add(estimateStructuredBytes(k, active)) || !add(estimateStructuredBytes(v, active))) return size;
	} else if (value instanceof Set) {
		for (const v of value) if (!add(estimateStructuredBytes(v, active))) return size;
	} else {
		const record = value as Record<string, unknown>;
		for (const key in record) {
			if (!Object.prototype.hasOwnProperty.call(record, key)) continue;
			if (!add(Buffer.byteLength(key) + 8) || !add(estimateStructuredBytes(record[key], active))) return size;
		}
	}
	return size;
}
export const execHostFile = promisify(execFile);
/** Resolve a trusted host executable from explicit paths before consulting PATH. */
export async function resolveHostExecutable(
	explicit: string | undefined,
	name: string,
	fallbacks: readonly string[] = [],
	alternateNames: readonly string[] = [],
	preserveSymlink = false,
): Promise<string> {
	const directories = (process.env.PATH ?? "").split(path.delimiter).filter(Boolean);
	for (const candidate of [
		explicit,
		...fallbacks,
		...[name, ...alternateNames].flatMap((name) =>
			directories.map((directory) => path.join(directory, name)),
		),
	])
		if (
			candidate &&
			(await access(candidate, fsConstants.X_OK).then(
				() => true,
				() => false,
			))
		)
			return preserveSymlink ? path.resolve(candidate) : realpath(candidate);
	throw new Error(`Executable not found: ${[name, ...alternateNames].join(" or ")}`);
}
/** Run a host utility with bounded output; callers retain their timeout and environment policy. */
export function execHostText(
	executable: string,
	args: readonly string[],
	options: ExecFileOptions = {},
): Promise<string> {
	return execHostFile(executable, args, {
		maxBuffer: speculativeConfig().processReuse.hostOutputBytes,
		...options,
		encoding: "utf8",
	}).then(
		({ stdout, stderr }) => `${stdout}${stderr}`,
		(error) => {
			if (error.stderr === undefined) throw error;
			throw new Error(`${executable} failed: ${error.stderr.trim() || error.message}`, { cause: error });
		},
	);
}

interface PromotedPriority {
	count: number;
	readonly waiters: Set<() => void>;
}
interface ForegroundStore {
	active: boolean;
	readonly setActive?: (active: boolean) => void;
	readonly promoted?: PromotedPriority;
}
export interface PromotableTask<T> {
	readonly promise: Promise<T>;
	join(signal?: AbortSignal): Promise<T>;
}

const EVENT_LOOP_ABORT_CHECK_MASK = 63;
const EVENT_LOOP_YIELD_CHECK_MASK = 31;
const EVENT_LOOP_SLICE_MS = 4;
const yieldEventLoop = () => new Promise<void>((resolve) => setImmediate(resolve));
const backgroundSliceQueue: (() => boolean)[] = [];
let backgroundSliceScheduled = false;

function scheduleBackgroundSliceDrain(): void {
	if (backgroundSliceScheduled || !backgroundSliceQueue.length) return;
	backgroundSliceScheduled = true;
	setImmediate(() => {
		backgroundSliceScheduled = false;
		while (backgroundSliceQueue.length) {
			if (backgroundSliceQueue.shift()!()) break;
		}
		if (backgroundSliceQueue.length) scheduleBackgroundSliceDrain();
	});
}

function yieldBackgroundSlice(signal?: AbortSignal): Promise<void> {
	if (signal?.aborted) return Promise.reject(signal.reason);
	return new Promise<void>((resolve, reject) => {
		let settled = false;
		const onAbort = () => {
			if (settled) return;
			settled = true;
			reject(signal!.reason);
		};
		signal?.addEventListener("abort", onAbort, { once: true });
		backgroundSliceQueue.push(() => {
			if (settled) return false;
			settled = true;
			signal?.removeEventListener("abort", onAbort);
			resolve();
			return true;
		});
		scheduleBackgroundSliceDrain();
	});
}
const foregroundContext = new AsyncLocalStorage<ForegroundStore>();
let foregroundActive = 0;
const foregroundIdleWaiters = new Set<() => void>();

export function isForegroundPriority(): boolean {
	const store = foregroundContext.getStore();
	return store?.active === true || (store?.promoted?.count ?? 0) > 0;
}

function awaitWithSignal<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
	if (!signal) return promise;
	if (signal.aborted) return Promise.reject(signal.reason);
	return new Promise<T>((resolve, reject) => {
		const onAbort = () => reject(signal.reason);
		signal.addEventListener("abort", onAbort, { once: true });
		promise.then(
			(value) => {
				signal.removeEventListener("abort", onAbort);
				resolve(value);
			},
			(error) => {
				signal.removeEventListener("abort", onAbort);
				reject(error);
			},
		);
	});
}

function promotePriority<T>(promoted: PromotedPriority, run: () => Promise<T>): Promise<T> {
	if (!isForegroundPriority()) return run();
	if (++promoted.count === 1) {
		for (const wake of [...promoted.waiters]) wake();
		promoted.waiters.clear();
	}
	return run().finally(() => {
		promoted.count--;
	});
}

/** Run `fn` with a lexical foreground-priority handle so callers can bracket short prepare/commit phases without self-blocking. */
export async function withForegroundScope<T>(fn: (setForeground: (active: boolean) => void) => Promise<T>): Promise<T> {
	if (foregroundContext.getStore()?.active) return fn(() => {});
	const setForeground = (active: boolean) => {
		if (token.active === active) return;
		token.active = active;
		if (active) foregroundActive++;
		else if (--foregroundActive === 0 && foregroundIdleWaiters.size) {
			for (const wake of [...foregroundIdleWaiters]) wake();
			foregroundIdleWaiters.clear();
		}
	};
	const token: ForegroundStore = { active: false, setActive: setForeground };
	try {
		return await foregroundContext.run(token, () => fn(setForeground));
	} finally {
		setForeground(false);
	}
}

/** Prioritize foreground Actor validation/commit over background speculative slicing loops. */
export function withForegroundPriority<T>(fn: () => Promise<T>): Promise<T> {
	return withForegroundScope((setForeground) => {
		setForeground(true);
		return fn();
	});
}

/** Temporarily release foreground priority while awaiting background cleanup drain so it cannot self-deadlock. */
export async function withoutForegroundPriority<T>(fn: () => Promise<T>): Promise<T> {
	const store = foregroundContext.getStore();
	if (!store?.active || !store.setActive) return fn();
	store.setActive(false);
	try {
		return await fn();
	} finally {
		store.setActive(true);
	}
}

/** Run a detached background task outside any inherited foreground priority scope. */
export function runDetachedBackground<T>(fn: () => Promise<T>): Promise<T> {
	return foregroundContext.run({ active: false }, fn);
}

/** Run a background task whose priority can be inherited when a foreground caller boosts it. */
export function withPromotablePriority<T>(
	fn: (setBoosted: (boosted: boolean) => void) => Promise<T>,
): Promise<T> {
	const existing = foregroundContext.getStore();
	if (existing?.active) return fn(() => {});
	const promoted: PromotedPriority = existing?.promoted ?? { count: 0, waiters: new Set() };
	let boostActive = false;
	const setBoosted = (boosted: boolean) => {
		if (boostActive === boosted) return;
		boostActive = boosted;
		if (boosted) {
			if (++promoted.count === 1) {
				for (const wake of [...promoted.waiters]) wake();
				promoted.waiters.clear();
			}
		} else {
			promoted.count = Math.max(0, promoted.count - 1);
		}
	};
	const run = () => fn(setBoosted).finally(() => setBoosted(false));
	return existing?.promoted === promoted
		? run()
		: foregroundContext.run({ active: false, promoted }, run);
}

/** Create a shared background task that inherits foreground priority whenever a foreground caller joins it. */
export function createPromotableTask<T>(run: () => Promise<T>): PromotableTask<T> {
	const promoted: PromotedPriority = { count: 0, waiters: new Set() };
	const promise = foregroundContext.run({ active: false, promoted }, run);
	return {
		promise,
		join: (signal?: AbortSignal) => promotePriority(promoted, () => awaitWithSignal(promise, signal)),
	};
}

/** Cooperatively yield one event-loop turn when unpromoted background work overlaps foreground activity; never hard-blocks. */
export function waitForForegroundDrain(signal?: AbortSignal): Promise<void> {
	if (isForegroundPriority() || foregroundActive === 0) return Promise.resolve();
	return yieldBackgroundSlice(signal);
}

/** True when at least one foreground operation is actively executing. */
export function hasForegroundActivity(): boolean {
	return foregroundActive > 0;
}

/** Yield detached work until idle, promoted by a join, or explicitly needed for delivery or drain. */
export function waitForForegroundIdle(signal?: AbortSignal, demand?: AbortSignal): Promise<void> {
	if (signal?.aborted) return Promise.reject(signal.reason);
	if (foregroundActive === 0 || demand?.aborted || isForegroundPriority()) return Promise.resolve();
	const promoted = foregroundContext.getStore()?.promoted;
	const wake = signal && demand ? AbortSignal.any([signal, demand]) : signal ?? demand;
	return new Promise<void>((resolve, reject) => {
		const done = () => {
			foregroundIdleWaiters.delete(done);
			promoted?.waiters.delete(done);
			wake?.removeEventListener("abort", done);
			if (signal?.aborted) reject(signal.reason);
			else resolve();
		};
		foregroundIdleWaiters.add(done);
		promoted?.waiters.add(done);
		wake?.addEventListener("abort", done, { once: true });
	});
}

/** Cooperative 4ms time-slicing helper to prevent large synchronous loops from starving the event loop. */
export function createEventLoopSlice(signal?: AbortSignal): () => Promise<void> | undefined {
	let sliceStart = performance.now();
	let step = 0;
	return () => {
		const idx = step++;
		if ((idx & EVENT_LOOP_ABORT_CHECK_MASK) === 0) signal?.throwIfAborted();
		if (idx === 0 || (idx & EVENT_LOOP_YIELD_CHECK_MASK) !== 0) return undefined;
		const foreground = isForegroundPriority();
		if ((!foreground && foregroundActive) || performance.now() - sliceStart >= EVENT_LOOP_SLICE_MS) {
			const wait = foreground ? yieldEventLoop() : yieldBackgroundSlice(signal);
			return wait.then(() => {
				signal?.throwIfAborted();
				sliceStart = performance.now();
			});
		}
		return undefined;
	};
}

/** Consume a release callback before invoking it; reentrant or later calls cannot release twice. */
export function releaseOnce<Args extends unknown[], Result>(release: (...args: Args) => Result) {
	let callback: typeof release | undefined = release;
	let result: Result | undefined;
	return (...args: Args) => {
		const run = callback;
		callback = undefined;
		if (run) result = run(...args);
		return result;
	};
}

import { disposable } from "./async.ts";
import { afterEach, expect, test, vi } from "vitest";
import { execFile } from "node:child_process";
import { DatabaseSync } from "node:sqlite";
import { promisify } from "node:util";
import { link, mkdir, mkdtemp, open, lstat, rm, symlink, utimes, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type { ArtifactReference, ContentChunkPool } from "../src/content-chunks.ts";
import { digestObject, filesystemPathKey, monotonicMs, sha256Digest, type Sha256Digest } from "../src/primitives.ts";
import { captureFileContent, CONTENT_CHUNK_BYTES, readContent } from "../src/content-chunks.ts";
import { evaluateResourceQuery, ResourceObjectInputs } from "../src/agent-execution-world.ts";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { SpeculativeConfiguration } from "../src/config-schema.ts";
import { WorkspaceSandboxService, WorkspaceStructureCapture, type WorkspaceTransactionDriver } from "../src/workspace-sandbox.ts";
import { FILESYSTEM_METADATA_FIELDS } from "../src/filesystem-evidence.ts";
import {
	ResourceInputSession,
	ResourceVersionManager,
	createSerializablePreparationBinding,
	type ResourceVersionToken,
} from "../src/resource-version.ts";
import { ArtifactReadView, ProvenanceCertificateStore } from "../src/reuse-store.ts";
import { captureFileDependency, ProcessReusePlanner } from "../src/process-reuse.ts";
import { createExecPrototype, sealProcessCertificate } from "../src/provenance-certificate.ts";
import { runDetachedPublication, TaskTimeline, TimelineInterval } from "../src/task-timing.ts";
import { createClosedSearchProfile } from "../src/pi-tool-invocation.ts";
import { storeMetadata, storePeer } from "./process-fixture.ts";

vi.mock("node:fs/promises", { spy: true });
afterEach(() => vi.restoreAllMocks());
test("detached publication cannot pause the producing tool or spend its inputs", async () => {
	let time = 0;
	vi.spyOn(performance, "now").mockImplementation(() => time);
	const release = Promise.withResolvers<void>();
	let queued: Promise<void> | undefined;
	try {
		const { computation } = await TimelineInterval.measure(async () => {
			time = 1;
			queued = runDetachedPublication(async () => {
				TimelineInterval.use(new TimelineInterval(0, 1));
				await TimelineInterval.outside(() => release.promise);
			});
			time = 2;
			await TimelineInterval.outside(() => { time = 3; });
			time = 4;
		});
		expect(new TaskTimeline(0).recordCall([{ computation }], 0, time)).toMatchObject({
			toolComputeMs: 3, hiddenComputeMs: 0, adoptionWaitMs: 1, subcomputationHits: 0,
		});
	} finally {
		release.resolve();
		await queued;
	}
});
const linux = test.skipIf(process.platform !== "linux" || !process.env.PI_SPEC_HELD_EXEC);
const memoryBudget = 256 * 1024;
const metadata = async (targets: readonly string[]) =>
	Promise.all(
		targets.map(async (target) => {
			const stat = await lstat(target, { bigint: true });
			return FILESYSTEM_METADATA_FIELDS.map((field) => String(stat[field]));
		}),
	);
async function fixture() {
	const base = await mkdtemp(path.join(os.tmpdir(), "pi-persistent-inputs-"));
	const root = path.join(base, "source");
	const cache = path.join(base, "cache");
	await mkdir(root);
	const store = new ProvenanceCertificateStore(cache, { orphanGraceMs: 0 });
	const manager = new ResourceVersionManager(root, {
		watch: false,
		persistentInputs: { store },
	});
	const tokens: ResourceVersionToken[] = [];
	return {
		root,
		cache,
		store,
		manager,
		tokens,
		close: async () => {
			for (const token of tokens) await token.release();
			manager.close();
			await store.dispose();
			await rm(base, { recursive: true, force: true });
		},
	};
}
const searchFixture = async (f: Awaited<ReturnType<typeof fixture>>, mode: string, id = "") =>
	JSON.parse(
		(
			await promisify(execFile)(process.execPath, [
				fileURLToPath(new URL("./persistent-preparation-fixture.ts", import.meta.url)),
				mode,
				f.root,
				f.cache,
				id,
			])
		).stdout,
	);

linux("native workspace captures and filesystem tools exchange independent file versions", async () => {
	await using f = disposable(await fixture());
	const root = path.parse(f.root).root;
	await using tool = disposable(new ResourceVersionManager(root, { watch: false, persistentInputs: { store: f.store, internalCache: true } }));
	const signal = new AbortController().signal;
	const target = path.join(f.root, "header");
	const other = path.join(f.root, "second");
	await writeFile(target, "format_as");
	await writeFile(other, "another input");
	const now = Date.now();
	vi.spyOn(Date, "now").mockReturnValue(now + 3000);
	const source = await tool.capture([{ path: target, scope: "content" }], memoryBudget);
	try {
		await tool.persist(source);
	} finally {
		await source.release();
	}
	await using native = new ResourceObjectInputs(f.root, f.store, signal);
	const borrowed = await native.borrow(target, await lstat(target, { bigint: true }), native.contents);
	expect(borrowed?.shared).toBe(true);
	expect((await readContent(borrowed!.content)).toString()).toBe("format_as");
	expect(borrowed!.computation).toBeDefined();
	for (const name of [target, other])
		await native.remember(name, await captureFileContent(name, memoryBudget, native.contents));
	await writeFile(target, "format_is");
	await native.publish();
	expect(await native.borrow(target, await lstat(target, { bigint: true }), native.contents)).toBeUndefined();
	await using reader = disposable(new ResourceInputSession({ store: f.store, internalCache: true }, memoryBudget));
	const values: string[] = [];
	for await (const token of reader.reader(root, signal)(other)) {
		const input = token.view?.snapshotInput(other);
		if (input && "content" in input) values.push((await readContent(input.content)).toString());
	}
	expect(values).toEqual(["another input"]);
});

test.each([false, true])("a native reader keeps the consumed file's receipt after a sibling changes (merged owners %s)", async (merge) => {
	await using f = disposable(await fixture());
	const root = path.parse(f.root).root;
	await using manager = disposable(new ResourceVersionManager(root, { watch: false, persistentInputs: { store: f.store, internalCache: true } }));
	const signal = new AbortController().signal;
	const target = path.join(f.root, "used");
	const sibling = path.join(f.root, "sibling");
	const second = path.join(f.root, "also-used");
	await writeFile(target, "first");
	await writeFile(sibling, "other");
	await writeFile(second, "second");
	vi.spyOn(Date, "now").mockReturnValue(Date.now() + 3000);
	const source = await manager.capture((merge ? [sibling] : [target, sibling, second]).map((path) => ({ path, scope: "content" })), memoryBudget);
	const other = merge ? await manager.capture([target, second].map((path) => ({ path, scope: "content" })), memoryBudget) : undefined;
	const original = (other ?? source).view!.snapshotInput(target);
	if (!original || !("computation" in original) || !original.computation) throw new Error("missing producer receipt");
	const receipt = TimelineInterval.serialize(original.computation)!.root;
	try {
		await manager.persist(source, other ? [other] : []);
	} finally {
		await source.release();
		await other?.release();
	}
	await writeFile(sibling, "newer");
	await using native = new ResourceObjectInputs(f.root, f.store, signal);
	const fetch = vi.spyOn(f.store, "getInputVersion");
	const borrow = async (file = target) => native.borrow(file, await lstat(file, { bigint: true }), native.contents);
	const hit = await borrow();
	expect(hit?.shared).toBe(true);
	expect((await readContent(hit!.content)).toString()).toBe("first");
	expect(TimelineInterval.serialize(hit!.computation!)?.root).toBe(receipt);
	await native.remember(target, hit!);
	expect(await readContent((await borrow(second))!.content)).toEqual(Buffer.from("second"));
	expect(fetch).toHaveBeenCalledOnce();
	expect(await native.publish()).toBe(0);
	await writeFile(target, "later");
	expect(await borrow()).toBeUndefined();
});

test("a single verified CAS block supplies its file digest without a second read", async () => {
	await using f = disposable(await fixture());
	const target = path.join(f.root, "input");
	const bytes = Buffer.from("one block");
	await writeFile(target, bytes);
	const original = await f.manager.capture([{ path: target, scope: "content" }], memoryBudget);
	const id = await f.manager.persist(original).finally(() => original.release());
	const record = await f.store.getInputVersion(id);
	if (!record) throw new Error("missing persisted file");
	const reads = vi.spyOn(ArtifactReadView.prototype, "readRange");
	const restored = await f.manager.restore(record, memoryBudget);
	if (!restored) throw new Error("cold input restore missed");
	f.tokens.push(restored);
	expect(reads).not.toHaveBeenCalled();
	const input = restored.view!.snapshotInput(target);
	if (!input || !("content" in input)) throw new Error("missing restored content");
	expect(await readContent(input.content)).toEqual(bytes);
	const payload = structuredClone(record.payload) as { entries: [string, { content?: { digest: string } }][] };
	const manifest = payload.entries.find(([key]) => key === filesystemPathKey(target))![1].content!;
	manifest.digest = digestObject("other");
	const corrupted = await f.store.putInputVersion(payload, record.artifacts);
	await expect(f.manager.restore(corrupted, memoryBudget)).rejects.toThrow("integrity");
});

test("an oversize workspace is rechecked without walking it and becomes eligible immediately after shrinking", async () => {
	await using f = disposable(await fixture());
	const config = new SpeculativeConfiguration({ filesystem: { maxTreeBytes: 8 } });
	await using sandbox = disposable(config.run(() => new WorkspaceSandboxService(f.store)));
	const full = vi.spyOn(WorkspaceStructureCapture.prototype, "captureVersions");
	const execute = vi.fn(async () => true);
	await mkdir(path.join(f.root, "nested"));
	await writeFile(path.join(f.root, "a"), "12345");
	await writeFile(path.join(f.root, "nested", "b"), "67890");
	await expect(sandbox.withWorkspace(f.root, execute)).rejects.toThrow("exceeds configured limits");
	const calls = full.mock.calls.length;
	await expect(sandbox.withWorkspace(f.root, execute)).rejects.toThrow("exceeds configured limits");
	expect(full).toHaveBeenCalledTimes(calls);
	expect(execute).not.toHaveBeenCalled();
	await writeFile(path.join(f.root, "nested", "b"), "6");
	expect(await sandbox.withWorkspace(f.root, execute)).toBe(true);
	expect(full.mock.calls.length).toBeGreaterThan(calls);
});

test("an unproved private file cannot certify an overlapping name or invalidate a separate file", async () => {
	const f = await fixture();
	try {
		const dir = path.join(f.root, "dir"), busy = path.join(dir, "busy");
		await mkdir(dir);
		await writeFile(busy, "a");
		await writeFile(path.join(f.root, "other"), "b");
		const content = { maxBytes: memoryBudget, maxFileBytes: memoryBudget };
		const capture = (reject = busy, changed = false) => new WorkspaceStructureCapture(f.root, { content }, {
			watch() {}, version: () => 0n,
			admit: batch => batch.every(item => item.path !== reject),
			changes: (_, batch) => ({ version: 1n, objects: new Set(changed && batch.length ? ["changed"] : []), unstable: new Set() }),
		}).captureVersions();
		const { snapshot, covers } = await capture();
		expect(snapshot.complete).toBe(false);
		expect(["", "dir", "dir/busy", "dir/busy/x", "other"].map(name => covers?.(name))).toEqual([false, false, false, false, true]);
		expect((await capture(dir)).covers).toBeUndefined();
		expect((await capture(busy, true)).covers).toBeUndefined();
		await link(busy, path.join(f.root, "alias"));
		expect((await capture()).covers).toBeUndefined();
	} finally {
		await f.close();
	}
});
test("required workspace snapshots reject excess names and bytes before reading file bodies", async () => {
	const f = await fixture();
	const inputs = new ResourceObjectInputs(f.root, f.store, new AbortController().signal);
	const borrow = vi.spyOn(inputs, "borrow");
	const content = { maxBytes: 8, maxFileBytes: 8, pool: inputs.contents, required: true as const };
	try {
		await writeFile(path.join(f.root, "a"), "1234");
		await writeFile(path.join(f.root, "b"), "56789");
		for (const maxFiles of [1, 2]) {
			const capture = new WorkspaceStructureCapture(f.root, { content, maxFiles });
			await expect(capture.captureVersions(undefined, inputs)).rejects.toThrow("workspace snapshot exceeds configured limits");
			expect(borrow).not.toHaveBeenCalled();
		}
		await writeFile(path.join(f.root, "b"), "5678");
		const captured = await new WorkspaceStructureCapture(f.root, { content }).captureVersions(undefined, inputs);
		expect((await readContent(captured.files.get("b")!.content)).toString()).toBe("5678");
		expect(borrow).toHaveBeenCalledTimes(2);
	} finally {
		await inputs[Symbol.asyncDispose]();
		await f.close();
	}
});

test("a private workspace materializes distinct blocks beyond its open descriptor budget", async () => {
	await using f = disposable(await fixture());
	const configuration = new SpeculativeConfiguration({ filesystem: { maxOpenChunks: 2 } });
	await using sandbox = disposable(configuration.run(() => new WorkspaceSandboxService(f.store)));
	for (let i = 0; i < 8; i++) await writeFile(path.join(f.root, String(i)), String(i));
	await sandbox.withWorkspace(f.root, async (workspace) => {
		const tx = await workspace.transactions.begin();
		try {
			for (let i = 0; i < 8; i++) {
				expect(Buffer.from((await tx.readBefore!(String(i), 1024))!).toString()).toBe(String(i));
			}
			await writeFile(path.join(workspace.sandboxRoot, "7"), "private");
			expect(Buffer.from((await tx.readBefore!("7", 1024))!).toString()).toBe("7");
		} finally {
			await tx.abort();
		}
	});
});

test("preparation lookup uses ordered SQLite keys, exact scopes, and cascading eviction", async () => {
	await using f = disposable(await fixture());
	const put = (root: string, binding: string, key: string, generation: number) =>
		f.store.putInputVersion({ root, preparations: [{ binding, key }], generation }, []);
	const clock = vi.spyOn(Date, "now");
	const now = Date.now();
	clock.mockReturnValue(now);
	const earlier = await put(f.root, "transform", "same", 1);
	await put(f.root, "other", "same", 2);
	await put(f.root, "transform", "different", 3);
	await put(f.root + "-other", "transform", "same", 4);
	clock.mockReturnValue(now + 1);
	const latest = await put(f.root, "transform", "same", 5);
	clock.mockRestore();
	const query = { root: f.root, binding: "transform", prepKey: digestObject("same") };
	const queries = vi.spyOn(DatabaseSync.prototype, "prepare");
	expect(await f.store.findPreparedInputCandidates(query)).toEqual([latest, earlier]);
	expect(await f.store.findPreparedInputCandidates({ ...query, limit: 1 })).toEqual([latest]);
	for await (const candidate of f.store.candidatesInputVersions(f.root, 1)) expect(candidate).toEqual(latest);
	const statements = queries.mock.calls.map(([sql]) => sql);
	queries.mockRestore();
	const join = statements.find((sql) => sql.includes("JOIN input_versions"));
	const byRoot = statements.find((sql) => sql.includes("FROM input_versions WHERE root"));
	expect(join).toBeDefined();
	expect(byRoot).toBeDefined();
	storeMetadata(f.cache, (db) => {
		const plan = db.prepare("EXPLAIN QUERY PLAN " + join).all(f.root, "transform", query.prepKey, 1)
			.map((row) => row.detail).join("\n");
		expect(plan).toMatch(/SEARCH p USING COVERING INDEX input_preparations_recent/);
		expect(plan).toMatch(/SEARCH i USING INDEX/);
		expect(plan).not.toMatch(/SCAN|TEMP B-TREE/);
		expect(db.prepare("EXPLAIN QUERY PLAN " + byRoot).get(f.root, 1)?.detail).toContain("input_versions_root");
	});
	await using collector = disposable(new ProvenanceCertificateStore(f.cache, { maxCertificates: 1 }));
	expect((await collector.gc()).removedInputVersions).toBe(4);
	expect(await f.store.findPreparedInputCandidates(query)).toEqual([latest]);
	await collector.clear();
	expect(await f.store.findPreparedInputCandidates(query)).toEqual([]);
	expect(storeMetadata(f.cache, (db) => db.prepare("SELECT COUNT(*) AS n FROM input_preparations").get()?.n)).toBe(0);
});

test("rejects incompatible SQLite metadata, leaves empty DB untouched, and detects dropped indexes", async () => {
	await using f = disposable(await fixture());
	await mkdir(f.cache);
	storeMetadata(f.cache, () => {});
	const lookup = () => f.store.findPreparedInputCandidates({ root: f.root, binding: "tool", prepKey: "key" });
	expect(await lookup()).toEqual([]);
	expect(storeMetadata(f.cache, (db) => db.prepare("SELECT name FROM sqlite_master").all())).toEqual([]);
	await f.store.putInputVersion({ root: f.root, preparations: [] }, []);
	await f.store.drain();
	expect(await lookup()).toEqual([]);
	storeMetadata(f.cache, (db) => db.exec("DROP INDEX input_preparations_recent"));
	const error = "incompatible provenance store schema";
	await expect(lookup()).rejects.toThrow(error);
	await expect(f.store.stats()).rejects.toThrow(error);
	await expect(f.store.putInputVersion({ root: f.root, preparations: [] }, [])).rejects.toThrow(error);
});

linux("stops persistent recovery after a consumed input and releases its lease", async () => {
	const f = await fixture();
	const session = new ResourceInputSession({ store: f.store }, memoryBudget);
	try {
		for (const name of ["first", "second"]) {
			const file = path.join(f.root, name);
			await writeFile(file, name);
			const token = await f.manager.capture([{ path: file, scope: "content" }], memoryBudget);
			f.tokens.push(token);
			await f.manager.persist(token);
		}
		const restore = vi.spyOn(ResourceVersionManager.prototype, "restore");
		await session.run(async () => {
			for await (const token of session.reader(f.root, new AbortController().signal)()) {
				expect((await token.manager.validate(token)).expired).toBe(false);
				break;
			}
		});
		expect(restore).toHaveBeenCalledTimes(1);
		restore.mockClear();
		for await (const token of session.reader(f.root, new AbortController().signal)(path.join(f.root, "first"))) {
			expect((await token.view!.readFile(path.join(f.root, "first"))).toString()).toBe("first");
		}
		expect(restore).toHaveBeenCalledTimes(1);
		restore.mockClear();
		for await (const _token of session.reader(f.root, new AbortController().signal)(undefined, { key: "absent" }))
			throw new Error("no prepared values were stored");
		expect(restore).not.toHaveBeenCalled();
	} finally {
		await session.dispose();
		await f.close();
	}
	expect(session.contents.closed).toBe(true);
	expect(session.contents.openChunks).toBe(0);
});

test("file candidates filter by path and ancestor aliases before applying history limits across workspaces", async () => {
	await using f = disposable(await fixture());
	const config = new SpeculativeConfiguration({ filesystem: { maxHistoryEntries: 2 } });
	await using store = disposable(config.run(() => new ProvenanceCertificateStore(f.cache, { orphanGraceMs: 0 })));
	const put = (root: string, entries: unknown[]) => store.putInputVersion({ root, entries, preparations: [] }, []);
	const key = (name: string) => filesystemPathKey(path.join(f.root, name));
	const file = [key("file"), { type: "file", content: { digest: "d1" } }];
	const oldest = await put(f.root, [file, [key("old"), { type: "file", content: { digest: "d0" } }]]);
	const alias = await put(f.root, [[key("tree"), { type: "alias" }]]);
	const newest = await put(f.root, [file]);
	await put(f.root, [[key("ws-b-1"), { type: "file", content: { digest: "b1" } }]]);
	await put(f.root, [[key("ws-b-2"), { type: "file", content: { digest: "b2" } }]]);
	await put("different-root", [file]);

	const signal = new AbortController().signal;
	const single = await store.inputPathIndex(f.root, 1, signal);
	expect([...single(key("file"), true)]).toEqual([newest.id]);
	expect([...single(key("tree/leaf"))]).toEqual([alias.id]);
	expect([...single(key("old"), true)]).toEqual([oldest.id]);

	const pair = await store.inputPathIndex(f.root, 2, signal);
	expect([...pair(key("file"), true)]).toEqual([newest.id, oldest.id]);
});

linux("reads one path catalog and restores a shared closure once for concurrent queries", async () => {
	const f = await fixture();
	const session = new ResourceInputSession({ store: f.store }, memoryBudget);
	try {
		const paths = ["a", "b"].map((name) => path.join(f.root, name));
		for (const file of paths) await writeFile(file, file);
		const token = await f.manager.capture(paths.map((path) => ({ path, scope: "content" })), memoryBudget);
		f.tokens.push(token);
		await f.manager.persist(token);
		const catalog = vi.spyOn(f.store, "inputPathIndex");
		const fetch = vi.spyOn(f.store, "getInputVersion");
		const restore = vi.spyOn(ResourceVersionManager.prototype, "restore");
		const read = session.reader(f.root, new AbortController().signal);
		const buffers = await Promise.all([...paths, path.join(f.root, "absent")].map(async (file) => {
			for await (const token of read(file)) return (await token.view!.readFile(file)).toString();
		}));
		expect(buffers).toEqual([...paths, undefined]);
		for (const operation of [catalog, fetch, restore]) expect(operation).toHaveBeenCalledOnce();
		const signal = new AbortController().signal;
		const nextRead = session.reader(f.root, signal);
		const manifest = session.fileContentReader(f.root, signal);
		const first = async <T>(entries: AsyncIterable<T>) => {
			for await (const entry of entries) return entry;
		};
		fetch.mockRejectedValueOnce(new Error("metadata temporarily unavailable"));
		await expect(nextRead(paths[0]).next()).rejects.toThrow("metadata temporarily unavailable");
		expect(await first(nextRead(paths[0]))).toBeDefined();
		fetch.mockRejectedValueOnce(new Error("metadata temporarily unavailable"));
		expect(await first(manifest(paths[0]))).toBeUndefined();
		expect(await first(manifest(paths[0]))).toBeDefined();
	} finally {
		await session.dispose();
		await f.close();
	}
	expect(session.contents.openChunks).toBe(0);
});

linux("a prepared step borrowed from a shared view retains only the inputs it reads", async () => {
	await using f = disposable(await fixture());
	const sibling = path.join(f.root, "sibling");
	const input = path.join(f.root, "input");
	const binding = createSerializablePreparationBinding("fixture.read-one", (value) => typeof value === "string");
	const signal = AbortSignal.timeout(15000);
	const owners: object[] = [];
	await using session = disposable(new ResourceInputSession({ store: f.store }, 8 * 1024 * 1024));
	await writeFile(sibling, "before");
	await writeFile(input, "content");
	let builds = 0;
	const query = async (seed: boolean) => {
		const run = await evaluateResourceQuery(undefined, {
			signal, inputs: () => owners, onInputSource: (owner) => owners.push(owner),
		}, f.root, async (view) => {
			await view.readFile(sibling);
			if (seed) return (await view.readFile(input)).toString();
			return view.prepare(binding, "one", async (inputs) => {
				builds++;
				const value = (await inputs.readFile(input)).toString();
				return { value, bytes: value.length, dispose: () => {} };
			}, async (value) => value, input, signal);
		}, PI_ACTION_SEMANTICS, session.maxBytes, true, "output", undefined, session);
		f.tokens.push(...run!.versions);
		return run!.output;
	};
	await query(true);
	expect(await query(false)).toBe("content");
	await writeFile(sibling, "after");
	expect(await query(false)).toBe("content");
	expect(builds).toBe(1);
	await writeFile(input, "changed");
	expect(await query(false)).toBe("changed");
	expect(builds).toBe(2);
});

linux("cold step reuse validates its own inputs across sibling changes and reads only the selected artifact", async () => {
	await using f = disposable(await fixture());
	const signal = AbortSignal.timeout(15000);
	const files = ["first", "sibling"].map((name) => path.join(f.root, name));
	const binding = createSerializablePreparationBinding("steps.read", (value) => typeof value === "string");
	const prepare = (view: NonNullable<ResourceVersionToken["view"]>, file: string, built: () => void) =>
		view.prepare(binding, file, async (inputs) => {
			built();
			const value = (await inputs.readFile(file)).toString();
			return { value, bytes: Buffer.byteLength(value), dispose() {} };
		}, async (value) => value, file, signal);
	for (const file of files) await writeFile(file, path.basename(file));
	const seed = await f.manager.capture(undefined, memoryBudget);
	f.tokens.push(seed);
	for (const file of files) await prepare(seed.view!, file, () => {});
	seed.view!.seal();
	const record = (await f.store.getInputVersion(await f.manager.persist(seed)))!;
	const { preparations } = record.payload as { preparations: { key: string; value: ArtifactReference }[] };
	expect(preparations).toHaveLength(2);
	// Both the stored record and the live consumer own an unrelated, now stale file.
	const base = await f.manager.capture([{ path: files[1]!, scope: "content" }], memoryBudget);
	f.tokens.push(base);
	base.view!.seal();
	await writeFile(files[1]!, "updated");
	expect(await f.manager.restore(record, memoryBudget)).toBeUndefined();
	const fetch = vi.spyOn(f.store.artifacts, "get");
	const builds = vi.fn();
	const run = async () => {
		await using session = disposable(new ResourceInputSession({ store: f.store }, memoryBudget));
		const result = await evaluateResourceQuery([base], { signal }, f.root,
			(view) => prepare(view, files[0]!, builds), PI_ACTION_SEMANTICS, memoryBudget, false, "output", undefined, session);
		f.tokens.push(...result!.versions);
		return result!.output;
	};
	expect(await run()).toBe("first");
	expect(builds).not.toHaveBeenCalled();
	expect(fetch.mock.calls.map(([ref]) => ref.digest)).toEqual([preparations.find((item) => item.key === files[0])!.value.digest]);
	await writeFile(files[0]!, "other");
	expect(await run()).toBe("other");
	expect(builds).toHaveBeenCalledOnce();
});

linux("rejects incomplete, corrupt, over-budget and stale persistent preparation closures", async () => {
	await using f = disposable(await fixture());
	const file = path.join(f.root, "input");
	await writeFile(file, "one\ntwo\nthree\n");
	const captured = await searchFixture(f, "produce");
	const record = (await f.store.getInputVersion(captured.id))!;
	type Payload = { preparations: { binding: Sha256Digest; key: string; resource?: string; dependencies: string[]; value: ArtifactReference }[] };
	const preparation = (record.payload as Payload).preparations[0]!;
	const [getAgain, enumerate] = [vi.spyOn(f.store, "getInputVersion"), vi.spyOn(f.store, "candidatesInputVersions")];
	const recovered: string[] = [];
	for await (const { id, token } of f.manager.recover(8 * 1024 * 1024, { preparation })) {
		recovered.push(id);
		await token.release();
	}
	expect(recovered).toEqual([record.id]);
	expect(getAgain).not.toHaveBeenCalled();
	expect(enumerate).not.toHaveBeenCalled();
	expect(record.artifacts).toContainEqual(preparation.value);
	await storePeer(f.cache).completed;
	expect(await f.store.artifacts.get(preparation.value)).toBeDefined();
	for (const field of ["dependency", "duplicate", "artifact", "resource", "codec"] as const) {
		const payload = structuredClone(record.payload) as Payload;
		const value = payload.preparations[0]!;
		let artifacts = [...record.artifacts];
		if (field === "dependency") value.dependencies.push("content:unknown");
		else if (field === "duplicate") payload.preparations.push(value);
		else if (field === "resource") value.resource = path.dirname(f.root);
		else {
			artifacts = artifacts.filter((ref) => ref.digest !== value.value.digest);
			if (field === "codec") artifacts.push((value.value = await f.store.artifacts.put('{"x":1,"x":2}')));
		}
		await expect(f.manager.restore(await f.store.putInputVersion(payload, artifacts), 8 * 1024 * 1024), field).rejects.toThrow(/closure|data_invalid/);
	}
	await expect(f.manager.restore(record, 1024)).rejects.toThrow(/budget/);
	const restored = (await f.manager.restore(record, 8 * 1024 * 1024))!;
	f.tokens.push(restored);
	expect(restored.view!.hasPreparedInputs).toBe(true);
	await expect(restored.view!.restorePreparations((record.payload as Payload).preparations, f.store)).rejects.toThrow(/not_capturing/);
	const artifact = f.store.artifacts.artifactPath(preparation.value.digest);
	const original = (await f.store.artifacts.get(preparation.value))!;
	await writeFile(artifact, Buffer.alloc(original.length, 32));
	await expect(f.manager.restore(record, 8 * 1024 * 1024)).rejects.toThrow(/integrity/);
	const oversized = await open(artifact, "r+");
	try { await oversized.truncate(64 * CONTENT_CHUNK_BYTES); } finally { await oversized.close(); }
	const starting = process.memoryUsage().rss;
	let peak = starting;
	const sample = setInterval(() => { peak = Math.max(peak, process.memoryUsage().rss); }, 1);
	try { await expect(f.manager.restore(record, 8 * 1024 * 1024)).rejects.toThrow(/integrity/); } finally { clearInterval(sample); }
	expect(Math.max(peak, process.memoryUsage().rss) - starting).toBeLessThan(32 * CONTENT_CHUNK_BYTES);
	await rm(artifact);
	await expect(f.manager.restore(record, 8 * 1024 * 1024)).rejects.toThrow(/missing/);
	await f.store.artifacts.put(original);
	await writeFile(file, "changed source\n");
	expect(await f.manager.restore(record, 8 * 1024 * 1024)).toBeUndefined();
	expect((await f.manager.validate(restored)).expired).toBe(true);
	await restored.release();
	expect(restored.view!.hasPreparedInputs).toBe(false);
});

linux("a failed file input batch rolls back every row and releases the captured tokens", async () => {
	await using f = disposable(await fixture());
	const abort = new AbortController();
	await using files = new ResourceObjectInputs(f.root, f.store, abort.signal);
	for (const name of ["one", "two"]) {
		const target = path.join(f.root, name);
		await writeFile(target, name);
		await files.remember(target, await captureFileContent(target, memoryBudget, files.contents));
	}
	const capture = ResourceInputSession.prototype.capture;
	const released: ReturnType<typeof vi.fn>[] = [];
	vi.spyOn(ResourceInputSession.prototype, "capture").mockImplementation(async function (this: ResourceInputSession, ...args) {
		const token = await capture.apply(this, args);
		const release = vi.fn(token.release);
		released.push(release);
		if (released.length === 4) abort.abort(new Error("capture cancelled"));
		return { ...token, release };
	});
	const put = f.store.putInputVersion.bind(f.store);
	const overlap = Promise.withResolvers<void>();
	let started = 0;
	let inserted = 0;
	vi.spyOn(f.store, "putInputVersion").mockImplementation(async (...args) => {
		if (++started === 2) overlap.resolve();
		await overlap.promise;
		const record = await put(...args);
		if (++inserted === 2) throw new Error("injected publication failure");
		return record;
	});
	await expect(files.publish()).rejects.toThrow("file input publication failed");
	expect(inserted).toBe(2);
	expect((await f.store.stats()).inputVersions).toBe(0);
	expect(released).toHaveLength(2);
	await expect(files.publish()).rejects.toThrow("capture cancelled");
	expect(released).toHaveLength(4);
	expect(inserted).toBe(2);
	for (const release of released) expect(release).toHaveBeenCalledOnce();
});

linux("borrows persisted file versions on cold start without redundant SQLite writes and batches new publications", async () => {
	await using f = disposable(await fixture());
	const root = path.parse(f.root).root;
	await using tool = disposable(new ResourceVersionManager(root, { watch: false, persistentInputs: { store: f.store, internalCache: true } }));
	const [first, second, third, fourth] = ["first", "second", "third", "fourth"].map((n) => path.join(f.root, n));
	for (const [target, text] of [[first!, "alpha\n"], [second!, "beta\n"], [third!, "gamma\n"], [fourth!, "delta\n"]] as const) {
		await writeFile(target, text);
		await utimes(target, 915148800, 946684800);
	}
	for (const target of [first!, second!]) {
		const token = await tool.capture([{ path: target, scope: "content" }], memoryBudget);
		try { await tool.persist(token); } finally { await token.release(); }
	}
	tool.close();
	await f.manager.close();
	await f.store.dispose();
	const worker = `
		import { DatabaseSync } from 'node:sqlite'; import { lstat, writeFile, utimes } from 'node:fs/promises';
		import { captureFileContent, readContent } from './src/content-chunks.ts'; import { ResourceObjectInputs } from './src/agent-execution-world.ts';
		import { ResourceInputSession } from './src/resource-version.ts'; import { ProvenanceCertificateStore } from './src/reuse-store.ts';
		import { SpeculativeConfiguration } from './src/config-schema.ts';
		const [workspace, cache, first, second, third, fourth] = process.argv.slice(2);
		await new SpeculativeConfiguration({ filesystem: { maxDigestEntries: 0, timestampQuietMs: 0, timestampQuietByFilesystem: {} } }).run(async () => {
		const store = new ProvenanceCertificateStore(cache), signal = new AbortController().signal, exec = DatabaseSync.prototype.exec;
		let commits = 0;
		DatabaseSync.prototype.exec = function (sql, ...rest) { if (sql === 'COMMIT') commits++; return exec.call(this, sql, ...rest); };
		try {
			const beforeStats = await store.stats(), borrowedValues = []; let republished = -1, hits = 0;
			{ await using native = new ResourceObjectInputs(workspace, store, signal);
				for (const target of [first, second]) {
					const b = await native.borrow(target, await lstat(target, { bigint: true }), native.contents);
					if (!b?.shared || !b.computation) throw new Error('cold borrow missed ' + target);
					borrowedValues.push((await readContent(b.content)).toString());
					if (!(await native.remember(target, b))) throw new Error('remember rejected');
				}
				hits = native.hits; republished = await native.publish();
			}
			const afterBorrowStats = await store.stats(), borrowCommits = commits; commits = 0; let batchPublished = 0;
			{ await using native = new ResourceObjectInputs(workspace, store, signal);
				for (const target of [third, fourth]) await native.remember(target, await captureFileContent(target, 262144, native.contents));
				batchPublished = await native.publish();
			}
			const batchCommits = commits; await writeFile(third, 'mutated\\n'); await utimes(third, 915148800, 946684900);
			const session = new ResourceInputSession({ store, internalCache: true }, 262144), surviving = [];
			try { for (const t of [third, fourth]) for await (const tok of session.reader('/', signal)(t)) {
				const item = tok.view?.snapshotInput(t); if (item && 'content' in item) surviving.push([t, (await readContent(item.content)).toString()]);
			} } finally { await session.dispose(); }
			console.log(JSON.stringify({ borrowedValues, hits, republished, addedOnBorrow: afterBorrowStats.inputVersions - beforeStats.inputVersions, borrowCommits, batchPublished, batchCommits, surviving }));
		} finally { await store.dispose(); } });
	`;
	const { stdout } = await promisify(execFile)(process.execPath, ["--input-type=module", "-e", worker, "cold-borrow-worker", f.root, f.cache, first!, second!, third!, fourth!]);
	expect(JSON.parse(stdout)).toEqual({
		borrowedValues: ["alpha\n", "beta\n"], hits: 2, republished: 0, addedOnBorrow: 0, borrowCommits: 0,
		batchPublished: 2, batchCommits: 1, surviving: [[fourth, "delta\n"]],
	});
});

linux("recovers actual input bytes, names, aliases and current proofs in a cold process", async () => {
	await using f = disposable(await fixture());
	const [file, alias] = [path.join(f.root, "input"), path.join(f.root, "alias")];
	await writeFile(file, "immutable input\n");
	await symlink("input", alias);
	for (const target of [f.root, file]) await utimes(target, 915148800, 946684800);
	const before = await metadata([f.root, file, alias]);
	const token = await f.manager.capture([{ path: f.root, scope: "tree_content" }], memoryBudget);
	f.tokens.push(token);
	expect((await token.view!.readFile(alias)).toString()).toBe("immutable input\n");
	const id = await f.manager.persist(token);
	await token.release();
	f.manager.close();
	await f.store.dispose();
	const source = `
		import { ResourceVersionManager } from './src/resource-version.ts'; import { ProvenanceCertificateStore } from './src/reuse-store.ts';
		const [root, cache, id] = process.argv.slice(2), store = new ProvenanceCertificateStore(cache);
		const manager = new ResourceVersionManager(root, { watch: false, persistentInputs: { store } });
		const token = await manager.restore(await store.getInputVersion(id), 262144);
		if (!token) throw new Error('cold input restore missed');
		try { console.log(JSON.stringify({ value: (await token.view.readFile(root + '/alias')).toString(), names: await token.view.readdir(root), expired: (await manager.validate(token)).expired, watching: token.watching })); }
		finally { await token.release(); manager.close(); await store.dispose(); }
	`;
	const { stdout } = await promisify(execFile)(process.execPath, ["--import", "tsx", "--input-type=module", "-e", source, "input-version-worker", f.root, f.cache, id]);
	expect(JSON.parse(stdout)).toEqual({ value: "immutable input\n", names: ["alias", "input"], expired: false, watching: false });
	expect(await metadata([f.root, file, alias])).toEqual(before);
});

linux("binds restored input values to their observations even when a publisher seals inconsistent data", async () => {
	await using f = disposable(await fixture());
	const [file, alias] = [path.join(f.root, "input"), path.join(f.root, "alias")];
	await writeFile(file, "original content");
	await symlink("input", alias);
	const token = await f.manager.capture([{ path: f.root, scope: "tree_content" }], memoryBudget);
	f.tokens.push(token);
	const record = (await f.store.getInputVersion(await f.manager.persist(token)))!;
	for (const field of ["content", "names", "alias", "size", "omitted", "extra"] as const) {
		const payload = structuredClone(record.payload) as { entries: [string, Record<string, any>][] };
		let artifacts = record.artifacts;
		const entry = (target: string) => payload.entries.find(([name]) => name === target)![1];
		if (field === "content") {
			const reference = await f.store.artifacts.put("tampered content");
			entry(file).content = { size: reference.size, digest: reference.digest, chunks: [reference] };
			artifacts = [reference];
		} else if (field === "names") entry(f.root).entries = ["invented"];
		else if (field === "alias") entry(alias).target = path.join(f.root, "invented");
		else if (field === "size") entry(f.root).metadata = { ...entry(f.root).metadata, size: 1 };
		else if (field === "omitted") payload.entries = payload.entries.filter(([name]) => name !== alias);
		else payload.entries.push([path.join(f.root, "invented"), { ...entry(file) }]);
		expect(await f.manager.restore(await f.store.putInputVersion(payload, artifacts), memoryBudget), field).toBeUndefined();
	}
	const restored = await f.manager.restore(record, memoryBudget);
	f.tokens.push(restored!);
	expect((await restored!.view!.readFile(alias)).toString()).toBe("original content");
});

test("ProcessReusePlanner watched failing dependency short-circuits stale certificates and recovers on revert", async () => {
	await using f = disposable(await fixture());
	const files = ["a.txt", "b.txt", "c.txt"].map((name) => path.join(f.root, name));
	for (const [i, file] of files.entries()) await writeFile(file, `body-${i}\n`);
	const deps = await Promise.all(files.map((file) => captureFileDependency(file, file, "input").then((r) => r.dependency)));
	const prototype = createExecPrototype({
		executablePath: "/bin/echo",
		executableDigest: digestObject("echo"),
		argv: ["echo"],
		logicalCwd: f.root,
		environment: {},
		umask: 0o22,
		processContextDigest: digestObject("ctx"),
		stdin: { type: "closed", eof: true },
		fileDescriptorTableComplete: true,
		inheritedFDs: [],
		platformFingerprint: "linux-test",
	});
	const cert = sealProcessCertificate({
		prototype,
		producer: { observer: { provider: "execution_domain", fingerprint: digestObject("obs") }, execution: { authority: "actor" } },
		dependencyCertificate: { complete: true, dependencies: deps, taints: [] },
		result: { replayProfile: "buffered_noninteractive", journal: [], exit: { kind: "code", code: 0 } },
	});
	const planner = new ProcessReusePlanner({ store: f.store });
	await planner.publishCompleted(cert, []);
	const req = { weakKey: cert.weakKey, executablePath: "/bin/echo", contract: { orderedJournal: true, transactionalEffects: true, sink: "buffered" as const } };
	expect((await planner.plan(req)).kind).toBe("completed_replay");
	await writeFile(files[2]!, "mutated-2\n");
	expect((await planner.plan(req)).kind).toBe("miss");
	const lstatSpy = vi.mocked(lstat);
	lstatSpy.mockClear();
	expect((await planner.plan(req)).kind).toBe("miss");
	expect(lstatSpy.mock.calls.filter(([p]) => String(p) === files[0] || String(p) === files[1])).toHaveLength(0);
	await writeFile(files[2]!, "body-2\n");
	expect((await planner.plan(req)).kind).toBe("completed_replay");
});

test("rejects batch publications whose unique artifact closure exceeds the stored-byte budget", async () => {
	await using f = disposable(await fixture());
	f.store.configure({ maxBytes: 4096 });
	await f.store.withPublication(async () => {
		const [first, second] = [await f.store.artifacts.put(Buffer.alloc(3072, 1)), await f.store.artifacts.put(Buffer.alloc(3072, 2))];
		const [singleA, singleB] = [
			await f.store.putInputVersion({ root: f.root, preparations: [], kind: "single-a" }, [first]),
			await f.store.putInputVersion({ root: f.root, preparations: [], kind: "single-b" }, [second]),
		];
		await expect(f.store.putInputVersion({ root: f.root, preparations: [], kind: "oversize" }, [first, second])).rejects.toThrow("artifact stored-byte budget exceeded");
		for (const record of [singleA, singleB]) {
			const loaded = await f.store.loadArtifacts(record.artifacts);
			expect(loaded?.bytes).toBe(3072);
			await loaded?.dispose();
		}
		await expect(f.store.putInputVersion({ root: f.root, preparations: [] }, [{ digest: first.digest, size: 3071 }])).rejects.toThrow("artifact integrity check failed: length");
	});
});

test("isolates oversized file closures during batch input publication and releases cancelled publish leases", async () => {
	await using f = disposable(await fixture());
	const config = new SpeculativeConfiguration({ filesystem: { chunkBytes: 256, maxHistoryEntries: 2, timestampQuietByFilesystem: {} }, storage: { maxRecordBytes: 8192 } });
	const sig = () => AbortSignal.timeout(10000);
	await using store = disposable(config.run(() => new ProvenanceCertificateStore(f.cache, { maxCertificates: 2, orphanGraceMs: 60_000 })));
	const [small, hugeName, fresh] = [path.join(f.root, "small.txt"), path.join(f.root, `${"x".repeat(180)}-oversize.bin`), path.join(f.root, "fresh.txt")];
	await writeFile(small, "abc");
	await writeFile(hugeName, Buffer.alloc(32 * 1024, 7));
	await writeFile(fresh, "fresh\n");
	await config.run(async () => {
		await using inputs = new ResourceObjectInputs(f.root, store, sig());
		for (const file of [small, hugeName]) await inputs.remember(file, await captureFileContent(file, 8 * 1024 * 1024, inputs.contents));
		expect(await inputs.publish()).toBe(1);
		await using session = disposable(new ResourceInputSession({ store, internalCache: true }, memoryBudget));
		const seed = await evaluateResourceQuery(undefined, { signal: sig() }, f.root, async (v) => (await v.readFile(small)).toString(), PI_ACTION_SEMANTICS, memoryBudget, true, "output", undefined, session);
		const controller = new AbortController();
		const origPublish = session.publishBackground.bind(session);
		vi.spyOn(session, "publishBackground").mockImplementation((...args) => { origPublish(...args); controller.abort(new Error("abort_after_publish")); });
		const transfer = vi.fn(() => true);
		await expect(evaluateResourceQuery(seed!.versions, { signal: controller.signal }, f.root, async (v) => `${await v.readFile(small)}:${await v.readFile(fresh)}`, PI_ACTION_SEMANTICS, memoryBudget, true, "output", transfer, session)).rejects.toThrow("abort_after_publish");
		expect(transfer).not.toHaveBeenCalled();
		await Promise.all(seed!.versions.map((v) => v.release()));
		await session.dispose();
		await store.drain();
		expect(session.contents.openChunks).toBe(0);
	});
});

test("target full restore skips unrelated persistent preparations while preserving dedicated preparation recovery", async () => {
	await using f = disposable(await fixture());
	const files = ["a.txt", "b.txt", "c.txt", "d.txt"].map((name) => path.join(f.root, name));
	for (const [i, file] of files.entries()) {
		await writeFile(file, `file-body-${i}\n`);
		await utimes(file, 915148800, 946684800);
	}
	const binding = createSerializablePreparationBinding("test.skip_preps", (value): value is string => typeof value === "string");
	const signal = AbortSignal.timeout(10000);
	const prep = (view: any, file: string, onBuild?: () => void) =>
		view.prepare!(binding, `prep:${path.basename(file)}`, async (scoped: any) => {
			onBuild?.();
			const buf = await scoped.readFile(file);
			return { value: buf.toString("utf8").toUpperCase(), bytes: buf.byteLength, dispose() {} };
		}, async (v: string) => v, file, signal);
	await using writeSession = disposable(new ResourceInputSession({ store: f.store, internalCache: true }, memoryBudget));
	const q = await evaluateResourceQuery(
		undefined, { signal }, f.root,
		async (v) => { for (const file of files) await prep(v, file); return "ok"; },
		PI_ACTION_SEMANTICS, memoryBudget, true, "output", undefined, writeSession,
	);
	expect(q).toBeDefined();
	await Promise.all(q!.versions.map((v) => v.release()));
	const clock = vi.spyOn(Date, "now").mockReturnValue(Date.now() + 5000);
	const getSpy = vi.spyOn(f.store.artifacts, "get");
	try {
		await using readSession = disposable(new ResourceInputSession({ store: f.store, internalCache: true }, memoryBudget));
		const reader = readSession.reader(f.root, signal);
		for (const file of files) {
			const recovered: ResourceVersionToken[] = [];
			for await (const tok of reader(file, undefined, true)) recovered.push(tok);
			expect(recovered).toHaveLength(1);
			expect(await recovered[0]!.view!.readFile(file)).toEqual(Buffer.from(`file-body-${files.indexOf(file)}\n`));
		}
		expect(getSpy).not.toHaveBeenCalled();
		const builds = vi.fn();
		const prepQuery = await evaluateResourceQuery(
			undefined, { signal }, f.root, (v) => prep(v, files[0]!, builds),
			PI_ACTION_SEMANTICS, memoryBudget, false, "output", undefined, readSession,
		);
		expect(prepQuery?.output).toBe("FILE-BODY-0\n");
		expect(builds).not.toHaveBeenCalled();
		expect(getSpy).toHaveBeenCalledTimes(1);
		await Promise.all((prepQuery?.versions ?? []).map((v) => v.release()));
	} finally {
		getSpy.mockRestore();
		clock.mockRestore();
	}
});

linux("sourceBaselines incrementally refreshes edited, added, deleted, and hardlinked files without full tree recapture", async () => {
	await using f = disposable(await fixture());
	await mkdir(path.join(f.root, "sub"));
	const keep = path.join(f.root, "keep.txt");
	const edit = path.join(f.root, "sub", "edit.txt");
	const gone = path.join(f.root, "sub", "gone.txt");
	for (const [file, body] of [[keep, "stay"], [edit, "v1"], [gone, "drop"]] as const) {
		await writeFile(file, body);
		await utimes(file, 915148800, 946684800);
	}
	await utimes(path.join(f.root, "sub"), 915148800, 946684800);
	await utimes(f.root, 915148800, 946684800);
	const clock = vi.spyOn(Date, "now").mockReturnValue(Date.now() + 5000);
	try {
		await using sandbox = disposable(new WorkspaceSandboxService(f.store));
		let sourceCaptures = 0;
		const origCapture = WorkspaceStructureCapture.prototype.captureVersions;
		const fullCapture = vi.spyOn(WorkspaceStructureCapture.prototype, "captureVersions").mockImplementation(function (this: any, ...args) {
			if (this.root === f.root) sourceCaptures++;
			return origCapture.apply(this, args);
		});
		const readTree = () =>
			sandbox.withWorkspace(f.root, async (ws) => {
				const tx = await ws.transactions.begin();
				try {
					const out: Record<string, string | undefined> = {};
					for (const rel of ["keep.txt", "sub/edit.txt", "sub/gone.txt", "sub/added.txt", "sub/alias.txt"]) {
						const b = await tx.readBefore!(rel, 1024);
						out[rel] = b ? Buffer.from(b).toString() : undefined;
					}
					return out;
				} finally {
					await tx.abort();
				}
			});
		expect(await readTree()).toEqual({ "keep.txt": "stay", "sub/edit.txt": "v1", "sub/gone.txt": "drop", "sub/added.txt": undefined, "sub/alias.txt": undefined });
		expect(sourceCaptures).toBe(1);
		await writeFile(edit, "v2");
		await rm(gone);
		await writeFile(path.join(f.root, "sub", "added.txt"), "new");
		await link(keep, path.join(f.root, "sub", "alias.txt"));
		expect(await readTree()).toEqual({ "keep.txt": "stay", "sub/edit.txt": "v2", "sub/gone.txt": undefined, "sub/added.txt": "new", "sub/alias.txt": "stay" });
		expect(sourceCaptures).toBe(1);
		fullCapture.mockRestore();
	} finally {
		clock.mockRestore();
	}
});

test("captured grep prefilter skips disk writes for non-matching files while preserving rg match, Unicode ignoreCase, observation, and error semantics", async () => {
	await using f = disposable(await fixture());
	await writeFile(path.join(f.root, "miss1.txt"), "nothing relevant here\n");
	await writeFile(path.join(f.root, "miss2.txt"), "still unrelated ascii text\n");
	await writeFile(path.join(f.root, "hit.txt"), "def get_foo_display(): pass\n");
	await writeFile(path.join(f.root, "unicode.txt"), "temp = \u212aelvin\n");
	await writeFile(path.join(f.root, "utf8miss.txt"), "docs — 🔥 café\n");
	const profile = await createClosedSearchProfile(f.root);
	const inv = profile.invocations.get("grep");
	if (!inv?.filesystem) {
		await profile.dispose();
		return;
	}
	const manager = new ResourceVersionManager(inv.filesystemRoot ?? f.root, { watch: false });
	try {
		const run = async (args: Record<string, unknown>) => {
			const token = await manager.capture(undefined, 1024 * 1024);
			try {
				const out = await inv.filesystem!(token.view!, { args, callID: "grep-test", signal: new AbortController().signal });
				return { text: out.result.content[0]?.type === "text" ? out.result.content[0].text : "", obs: token.observations.size };
			} finally {
				await token.release();
			}
		};
		const writeSpy = vi.mocked(writeFile);
		writeSpy.mockClear();
		const regex = await run({ pattern: "get_.*_display|_get_FIELD_display", path: f.root, ignoreCase: false, literal: false });
		expect(regex.text).toContain("hit.txt:1: def get_foo_display(): pass");
		expect(regex.obs).toBeGreaterThanOrEqual(5);
		expect(writeSpy).toHaveBeenCalledTimes(1);

		writeSpy.mockClear();
		const escaped = await run({ pattern: "get_foo_display\\(\\)|absent\\(call\\)", path: f.root, ignoreCase: false, literal: false });
		expect(escaped.text).toContain("hit.txt:1: def get_foo_display(): pass");
		expect(writeSpy).toHaveBeenCalledTimes(1);

		writeSpy.mockClear();
		const unicode = await run({ pattern: "kelvin", path: f.root, ignoreCase: true, literal: true });
		expect(unicode.text).toContain("unicode.txt:1:");
		expect(writeSpy).toHaveBeenCalledTimes(1);

		writeSpy.mockClear();
		const zero = await run({ pattern: "absent_word_one|absent_word_two", path: f.root, ignoreCase: true, literal: false });
		expect(zero.text).toBe("No matches found");
		expect(writeSpy).toHaveBeenCalledTimes(0);

		await mkdir(path.join(f.root, "sub"), { recursive: true });
		await mkdir(path.join(f.root, "sub2"), { recursive: true });
		await writeFile(path.join(f.root, "sub", "nested.txt"), "needle_cross_root\n");
		await writeFile(path.join(f.root, "sub2", "other.txt"), "needle_cross_root\n");
		const sharedToken = await manager.capture(undefined, 1024 * 1024);
		try {
			writeSpy.mockClear();
			const subHit = await inv.filesystem!(sharedToken.view!, {
				args: { pattern: "needle_cross_root", path: path.join(f.root, "sub"), limit: 5 },
				callID: "grep-sub",
				signal: new AbortController().signal,
			});
			expect(subHit.result.content[0]?.type === "text" ? subHit.result.content[0].text : "").toContain(
				"nested.txt:1: needle_cross_root",
			);
			expect(writeSpy).toHaveBeenCalledTimes(1);
			writeSpy.mockClear();
			const parentHit = await inv.filesystem!(sharedToken.view!, {
				args: { pattern: "needle_cross_root", path: f.root, limit: 50 },
				callID: "grep-parent",
				signal: new AbortController().signal,
			});
			const parentText = parentHit.result.content[0]?.type === "text" ? parentHit.result.content[0].text : "";
			expect(parentText).toContain("sub/nested.txt:1: needle_cross_root");
			expect(parentText).toContain("sub2/other.txt:1: needle_cross_root");
			expect(writeSpy).toHaveBeenCalledTimes(1);
		} finally {
			await sharedToken.release();
		}

		const g1 = PI_ACTION_SEMANTICS.buildKey("grep", { pattern: "needle", path: ".", glob: "*.go" }, f.root);
		const g2 = PI_ACTION_SEMANTICS.buildKey("grep", { pattern: "needle", path: ".", glob: "**/*.go" }, f.root);
		const g3 = PI_ACTION_SEMANTICS.buildKey("grep", { pattern: "needle", path: ".", glob: "**/sub/*.go" }, f.root);
		const g4 = PI_ACTION_SEMANTICS.buildKey("grep", { pattern: "needle", path: ".", glob: "sub/*.go" }, f.root);
		expect(g1?.key).toBe(g2?.key);
		expect(g3?.key).not.toBe(g4?.key);

		await expect(run({ pattern: "*invalid_prefix", path: f.root, ignoreCase: false, literal: false })).rejects.toThrow();
	} finally {
		manager.close();
		await profile.dispose();
	}
});

linux("retired workspace intervals cannot revive released pins or reclaim another result", async () => {
	await using f = disposable(await fixture());
	await writeFile(path.join(f.root, "input"), "before");
	await using sandbox = disposable(new WorkspaceSandboxService(f.store));
	await sandbox.withWorkspace(f.root, async (ws) => {
		const closing = await ws.transactions.begin();
		const old = closing.checkpoint!()!;
		await expect(old.before.digest("../input")).rejects.toThrow("escapes");
		await expect(closing.readBefore!("../input", 16)).rejects.toThrow("escapes");
		const interrupted = await closing.finish(async () => {
			await closing.abort();
			return { observed: new Map(), writes: [], endedAt: monotonicMs(), hasForeignWriters: () => false, interfered: async () => false };
		});
		expect(interrupted.complete).toBe(false);
		const next = await ws.transactions.begin();
		expect(await next.extractInterval!(old, async () => undefined)).toMatchObject({ complete: false, reason: "workspace_transaction_unavailable" });
		const delta = await next.finish(undefined, undefined, { quiescent: true, terminal: true });
		if (!delta.complete) throw new Error(delta.reason);
		expect((await next.finish()).complete).toBe(false);
		expect(await delta.before.digest("input")).toBe(sha256Digest("before"));
		await delta.release?.();
		await expect(delta.before.digest("input")).rejects.toThrow("unavailable");
		// Concurrent driver disposal mid-extractInterval fails closed instead of throwing.
		const late = await ws.transactions.begin();
		const lateCp = late.checkpoint!()!;
		const disposedExtract = await late.extractInterval!(lateCp, async () => {
			await ws.transactions.dispose();
			return { observed: new Map(), writes: [], endedAt: monotonicMs(), hasForeignWriters: () => false, interfered: async () => false };
		});
		expect(disposedExtract.complete).toBe(false);
	});
});

linux("detached child workspace delta survives parent transaction abort and sandbox disposal while coalescing concurrent exits", async () => {
	await using f = disposable(await fixture());
	await writeFile(path.join(f.root, "alpha.txt"), "alpha-v0\n");
	await writeFile(path.join(f.root, "beta.txt"), "beta-v0\n");
	await writeFile(path.join(f.root, "gamma.txt"), "gamma-v0\n");
	await using sandbox = disposable(new WorkspaceSandboxService(f.store));
	type Delta = Awaited<ReturnType<NonNullable<Awaited<ReturnType<WorkspaceTransactionDriver["begin"]>>["extractInterval"]>>>;
	let detachedA: Delta | undefined;
	let detachedB: Delta | undefined;
	let detachedC: Delta | undefined;
	let contentsPool: ContentChunkPool | undefined;
	try {
		await sandbox.withWorkspace(f.root, async (ws) => {
			contentsPool = ws.contents;
			const tx = await ws.transactions.begin();
			const ownership = (target: string, read: string, startedAt: number, endedAt: number) => async () => ({
				writes: [{ at: endedAt, operands: [{ path: target, followFinal: true }] }],
				observed: new Map([[read, { followAt: endedAt }]]),
				startedAt,
				endedAt,
				interfered: () => Promise.resolve(false),
			});
			const t0 = monotonicMs();
			const cpA = tx.checkpoint!()!;
			await writeFile(path.join(ws.sandboxRoot, "alpha.txt"), "alpha-v1\n");
			const t1 = monotonicMs();
			detachedA = await tx.extractInterval!(cpA, ownership("alpha.txt", "beta.txt", t0, t1));
			// Ledger advances on A's fenced settlement; B and C share the advanced checkpoint and coalesce on concurrent exit.
			const cpBC = tx.checkpoint!()!;
			await writeFile(path.join(ws.sandboxRoot, "beta.txt"), "beta-v1\n");
			await writeFile(path.join(ws.sandboxRoot, "gamma.txt"), "gamma-v1\n");
			const t2 = monotonicMs();
			[detachedB, detachedC] = await Promise.all([
				tx.extractInterval!(cpBC, ownership("beta.txt", "alpha.txt", t1, t2)),
				tx.extractInterval!(cpBC, ownership("gamma.txt", "alpha.txt", t1, t2)),
			]);
			await tx.abort();
		});
		expect(detachedA?.complete).toBe(true);
		expect(detachedB?.complete).toBe(true);
		expect(detachedC?.complete).toBe(true);
		if (detachedA?.complete && detachedB?.complete && detachedC?.complete) {
			expect(await detachedA.before.digest("alpha.txt")).toBe(sha256Digest(Buffer.from("alpha-v0\n")));
			expect(await detachedB.before.digest("alpha.txt")).toBe(sha256Digest(Buffer.from("alpha-v1\n")));
			expect(await detachedB.before.digest("beta.txt")).toBe(sha256Digest(Buffer.from("beta-v0\n")));
			// The second observer owns its own reference after the first observer and the writer retire.
			expect((await detachedA.before.entry("alpha.txt"))?.kind).toBe("file");
			expect((await detachedB.before.entry("beta.txt"))?.kind).toBe("file");
			await detachedA.release?.();
			await detachedB.release?.();
			await expect(detachedB.before.digest("alpha.txt")).rejects.toThrow("unavailable");
			expect(await detachedC.before.digest("alpha.txt")).toBe(sha256Digest(Buffer.from("alpha-v1\n")));
			expect(await detachedC.before.digest("gamma.txt")).toBe(sha256Digest(Buffer.from("gamma-v0\n")));
		}
	} finally {
		if (detachedA?.complete) await detachedA.release?.();
		if (detachedB?.complete) await detachedB.release?.();
		if (detachedC?.complete) await detachedC.release?.();
	}
	await sandbox.dispose();
	if (contentsPool) expect(contentsPool.openChunks).toBe(0);
});

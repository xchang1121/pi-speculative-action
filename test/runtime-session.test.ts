import { expect, test } from "vitest";
import { PI_ACTION_SEMANTICS } from "../src/action-semantics.ts";
import { PatternAwareStore, patternAwareActionSemantics, patternAwareSettings } from "../src/pattern-aware.ts";
import {
	createPromotableTask,
	runDetachedBackground,
	waitForForegroundIdle,
	withForegroundPriority,
	withPromotablePriority,
} from "../src/primitives.ts";
import { LocalExecutionSession } from "../src/runtime-engine.ts";
import { TaskTimeline, TimelineInterval } from "../src/task-timing.ts";

test("withForegroundPriority parks detached work and transitively boosts nested createPromotableTask without deadlock", async () => {
	let detachedWoke = false;
	const taskReady = Promise.withResolvers<void>();
	const retryEntered = Promise.withResolvers<void>();
	const task = createPromotableTask(async () => {
		await taskReady.promise;
		retryEntered.resolve();
		await waitForForegroundIdle();
		return "ok";
	});
	let boostParent!: (b: boolean) => void;
	const parentRun = withPromotablePriority(async (setBoosted) => {
		boostParent = setBoosted;
		return task.join();
	});
	let detached!: Promise<void>;
	await withForegroundPriority(async () => {
		detached = runDetachedBackground(async () => {
			await waitForForegroundIdle();
			detachedWoke = true;
		});
		taskReady.resolve();
		await retryEntered.promise;
		expect(detachedWoke).toBe(false);
		boostParent(true);
		const joined = await parentRun;
		expect(joined).toBe("ok");
		expect(detachedWoke).toBe(false);
	});
	await detached;
	expect(detachedWoke).toBe(true);
});

test("LocalExecutionSession retires abandoned cross-generation exclusive branches while preserving same-generation siblings", async () => {
	const aborted: string[] = [];
	const gates = new Map<string, ReturnType<typeof Promise.withResolvers<void>>>();
	const route = { isolation: "workspace_branch" as const, reuse: "exclusive_branch" as const, scope: "runtime" as const, backend: "test", fingerprint: "fp" };
	const session = new LocalExecutionSession<string>({
		settings: () => ({ reuseEnabled: true, maxConcurrentActions: 4, resourceCacheMaxEntries: 16, resourceCacheMaxBytes: 1024 * 1024 }),
		effect: (key) => (key.tool === "write" ? "workspace_mutation" : "unbounded"),
		key: async (call) => PI_ACTION_SEMANTICS.buildKey(call.tool, call.input, "/ws", "s"),
		route: async () => route,
		authorize: async () => ({ ok: true }),
		fork: async (call, _key, _route, _runID, signal) => {
			const gate = Promise.withResolvers<void>();
			gates.set(String(call.input.command), gate);
			signal.addEventListener("abort", () => {
				aborted.push(String(call.input.command));
				gate.resolve();
			}, { once: true });
			await gate.promise;
			signal.throwIfAborted();
			return {
				backend: "test",
				output: "ok",
				resources: [],
				capturedBytes: 0,
				executionMetrics: {},
				compatibility: { status: "compatible", backend: "test", executionFingerprint: "fp" },
				commit: async () => "ok",
				dispose: () => {},
			};
		},
		capture: async () => undefined,
		native: async () => "native",
	});
	try {
		const stale = await session.speculate({ tool: "bash", input: { command: "stale-cmd" } });
		await expect.poll(() => gates.has("stale-cmd")).toBe(true);
		// Withdraw prediction handle so stale-cmd is unreferenced, then mutate workspace.
		session.release(stale.runID);
		await session.execute({ tool: "write", input: { path: "a.ts", content: "b" } });
		expect(aborted).toContain("stale-cmd");

		// A current-generation branch with an active handle is NOT prematurely aborted.
		const live = await session.speculate({ tool: "bash", input: { command: "live-cmd" } });
		await expect.poll(() => gates.has("live-cmd")).toBe(true);
		expect(aborted).not.toContain("live-cmd");
		gates.get("live-cmd")!.resolve();
		await live.completion;
	} finally {
		await session.close();
	}
});

test("TaskTimeline computes non-overlapping T, H, and W accurately", () => {
	const tl = new TaskTimeline(0);
	const spec = new TimelineInterval(10, 60);
	const timing = tl.recordCall([{ computation: spec, reused: true }], 40, 75);
	expect(timing.toolComputeMs).toBe(50);
	expect(timing.hiddenComputeMs).toBe(30);
	expect(timing.adoptionWaitMs).toBe(15);
});

test("PatternAwareStore preserves causal mutation ordering under queued actor_observed updates", () => {
	const semantics = patternAwareActionSemantics(PI_ACTION_SEMANTICS, "/ws");
	const store = new PatternAwareStore(patternAwareSettings({ enabled: true, maxCandidates: 4 }), semantics);
	store.observe({
		sessionID: "s1",
		turnID: "t1",
		tool: "read",
		input: { path: "/ws/a.ts" },
		outcome: "success",
		outputPaths: ["/ws/a.ts"],
	});
	store.invalidateFiles("s1");
	expect(store.predict("s1")).toEqual([]);
});

import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readFile, realpath, writeFile } from "node:fs/promises";
import net from "node:net";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import {
	parseSpecdManifest, resolveSpecdPackage, resolveSpecdSocket, specdLaunchCommand,
	specdPackageCandidates, startSpecd,
} from "../src/thinkfs/specd-package.ts";
import { createSpecdActorTool, nativeTool, SpecdWorkspace } from "../src/thinkfs/specd-world.ts";
import { toolchainMounts } from "../src/thinkfs/toolchain.ts";
import { temporaryDirectories } from "./filesystem.ts";

const directories = temporaryDirectories("specd-pkg-");
afterEach(async () => {
	vi.restoreAllMocks();
	await directories.dispose();
});

const manifest = { version: "v1.2.3", target: { os: "linux", arch: "aarch64" }, sha256: "a".repeat(64) };

describe("specd release resolution", () => {
	it("orders standalone, release, bundled and user binaries and keeps their matching resources", () => {
		const options = { platform: "linux", arch: "arm64", home: "/user", root: "/pi" };
		const env = { PI_SPEC_SPECD_BINARY: "/test/daemon", PI_SPEC_SPECD_PACKAGE: "/release" };
		const paths = specdPackageCandidates({ ...options, env });
		expect(paths.map(p => p.binary)).toEqual([
			"/test/daemon", "/release/bin/specd", "/pi/vendor/specd/linux-arm64/bin/specd", "/pi/specd-pkg/bin/specd",
			"/user/.local/share/pi-spec-specd/bin/specd", "/user/.local/bin/specd",
		]);
		expect(paths[1]).toMatchObject({
			observer: "/release/libexec/specd-observer/observe", config: "/release/share/specd/default-reuse.toml",
		});
		for (const candidate of specdPackageCandidates({ ...options, env: {
			...env, PI_SPEC_SPECD_OBSERVER: "/tools/observe", PI_SPEC_SPECD_CONFIG: "/policy.toml",
		} })) expect(candidate).toMatchObject({ observer: "/tools/observe", config: "/policy.toml" });
	});

	it("validates the release target, version and digest format before launch", () => {
		const parse = (overrides: Record<string, unknown>) =>
			parseSpecdManifest(JSON.stringify({ ...manifest, ...overrides }), "linux", "arm64");
		expect(parse({})).toEqual({ version: "v1.2.3", target: { os: "linux", arch: "arm64" }, sha256: { "bin/specd": manifest.sha256 } });
		expect(parse({ target: "aarch64-unknown-linux-gnu" }).target.os).toBe("linux");
		for (const bad of [
			{ version: "" }, { target: "darwin-arm64" }, { target: "linux-amd64" }, { target: {} },
			{ sha256: "z".repeat(64) }, { sha256: { "../specd": manifest.sha256 } }, { sha256: {} },
		]) expect(() => parse(bad)).toThrow();
		expect(() => parseSpecdManifest("{")).toThrow();
	});

	it("skips non-executables, verifies actual bytes and selects the package reuse policy", async () => {
		const dir = await directories.create();
		const options = { home: dir, root: dir, platform: "linux", arch: "arm64",
			env: { PI_SPEC_SPECD_BINARY: path.join(dir, "not-executable"), PI_SPEC_SPECD_PACKAGE: dir } };
		const binary = path.join(dir, "bin/specd"), config = path.join(dir, "share/specd/default-reuse.toml");
		await mkdir(path.dirname(binary));
		await mkdir(path.dirname(config), { recursive: true });
		await writeFile(options.env.PI_SPEC_SPECD_BINARY, "noop", { mode: 0o600 });
		await writeFile(binary, "binary", { mode: 0o700 });
		await writeFile(config, "reuse");
		const hash = (value: string) => createHash("sha256").update(value).digest("hex");
		await writeFile(path.join(dir, "manifest.json"), JSON.stringify({ ...manifest,
			sha256: { "bin/specd": hash("binary"), "share/specd/default-reuse.toml": hash("reuse") } }));
		expect(await resolveSpecdPackage(options)).toMatchObject({ binary, config, observer: undefined });
		await writeFile(binary, "tampered");
		await expect(resolveSpecdPackage(options)).rejects.toThrow("checksum mismatch");
	});

	it("prefers the explicit listener, then the default, even when autostart is off", async () => {
		const env = { PI_SPEC_SPECD: "/external", XDG_RUNTIME_DIR: "/runtime", PI_SPEC_SPECD_AUTOSTART: "0" };
		let listener = "/external";
		const probe = vi.spyOn(net, "createConnection").mockImplementation(((file: string) => {
			const socket = new net.Socket();
			queueMicrotask(() => socket.emit(file === listener ? "connect" : "error"));
			return socket;
		}) as typeof net.createConnection);
		expect(await resolveSpecdSocket(env)).toBe("/external");
		expect(probe).toHaveBeenCalledTimes(1);
		listener = "/runtime/specd.sock";
		expect(await resolveSpecdSocket(env)).toBe(listener);
		listener = "";
		await expect(resolveSpecdSocket(env)).rejects.toThrow("disabled");
	});

	it("passes an observer directory and preserves argv under systemd delegation", () => {
		const pkg = { binary: "/release dir/bin/specd", observer: "/obs/observe", config: "/reuse.toml" };
		const command = specdLaunchCommand(pkg, "/socket", "/data dir", true);
		expect(command.args).toEqual(["--user", "--scope", "-p", "Delegate=yes", pkg.binary, "--socket", "/socket",
			"--data", "/data dir", "--observer", "/obs", "--config", "/reuse.toml"]);
		expect(specdLaunchCommand({ binary: pkg.binary }, "/s", "/d", false)).toEqual({
			file: pkg.binary, args: ["--socket", "/s", "--data", "/d"],
		});
	});

	it("collapses toolchain mounts without exposing the home directory, workspace or store", async () => {
		const home = await realpath(await directories.create());
		const entries = ["bin", "sdk/bin", "sdk/lib", "project", "project/bin", ".local/bin", ".local/share"];
		await Promise.all(entries.map(entry => mkdir(path.join(home, entry), { recursive: true })));
		const search = [".", "/usr/bin", ...entries.map(entry => path.join(home, entry))].join(path.delimiter);
		expect(toolchainMounts(search, [path.join(home, "project"), path.join(home, ".local/share/store")], home))
			.toEqual([path.join(home, "bin"), path.join(home, "sdk"), path.join(home, ".local/bin")]);
	});

	it.skipIf(process.platform === "win32")("launches one detached package for concurrent opens with the resolved config", async () => {
		const dir = await directories.create(), binary = path.join(dir, "bin/specd");
		const config = path.join(dir, "share/specd/default-reuse.toml");
		const data = path.join(dir, "pi-spec-specd/data"), socket = path.join(dir, "specd.sock");
		const flags = path.join(data, "flags");
		await mkdir(path.dirname(binary));
		await mkdir(path.dirname(config), { recursive: true });
		await writeFile(config, "");
		// Run an actual child, with its argv receipt standing in for the socket listener.
		await writeFile(binary, '#!/bin/sh\nprintf "%s\\n" "$@" >> flags\n', { mode: 0o700 });
		vi.spyOn(net, "createConnection").mockImplementation(((file: string) => {
			const probe = new net.Socket();
			queueMicrotask(() => probe.emit(file === socket && existsSync(flags) ? "connect" : "error"));
			return probe;
		}) as typeof net.createConnection);
		const env = { XDG_RUNTIME_DIR: dir, XDG_DATA_HOME: dir, PI_SPEC_SPECD_PACKAGE: dir, PI_SPEC_SPECD_SYSTEMD: "0" };
		expect(await Promise.all([resolveSpecdSocket(env), resolveSpecdSocket(env)])).toEqual([socket, socket]);
		expect((await readFile(flags, "utf8")).trim().split("\n")).toEqual(["--socket", socket, "--data", data, "--config", config]);
	});

	it("handles startup failure without leaking an unhandled child error", async () => {
		const dir = await directories.create();
		await expect(startSpecd({ binary: path.join(dir, "missing") }, path.join(dir, "test.sock"),
			{ XDG_DATA_HOME: dir, PI_SPEC_SPECD_SYSTEMD: "0" }, 500)).rejects.toThrow(/ENOENT/);
	});

	it("degrades to real Pi execution with one preparation and no speculation when disconnected", async () => {
		const dir = await directories.create(), eventsFile = path.join(dir, "events.jsonl");
		const workspace = new SpecdWorkspace({ cwd: dir, eventsFile, env: {
			XDG_RUNTIME_DIR: dir, PI_SPEC_SPECD_AUTOSTART: "0",
		} });
		try {
			await Promise.all([workspace.prepare(), workspace.prepare()]);
			expect(workspace.serves("bash", {})).toBe(false);
			await expect(workspace.available()).rejects.toThrow("unavailable");
			const write = createSpecdActorTool(workspace, {
				autoResizeImages: false, context: () => ({} as ExtensionContext),
			}, "write");
			await write("native", { path: "out", content: "native tool" }, undefined, undefined);
			expect(await readFile(path.join(dir, "out"), "utf8")).toBe("native tool");
			expect((await readFile(eventsFile, "utf8")).match(/"type":"degraded"/g)).toHaveLength(1);
		} finally { await workspace.close(); }
	});
});

describe("specd tool identity", () => {
	it.each(["read", "edit", "write"])("normalizes %s arguments as well as the target and display path", tool => {
		const other = tool === "edit" ? { edits: [{ oldText: "a", newText: "./a" }] } : tool === "write" ? { content: "./a" } : {};
		const calls = ["./a", "/workspace/a", "a"].map(file => nativeTool(tool, { path: file, ...other }, "/workspace"));
		expect(calls[0]).toEqual({ name: tool, args: JSON.stringify({ path: "a", ...other }), path: "a", shown: "/workspace/a" });
		expect(calls[1]).toEqual(calls[0]);
		expect(calls[2]).toEqual(calls[0]);
	});
	it("normalizes defaults but preserves meaningful arguments and workspace containment", () => {
		const call = (file: string, offset?: number) => nativeTool("read", { path: file, offset }, "/workspace");
		expect(call("a", 1)).toEqual(call("./a"));
		expect(call("a", 2)).not.toEqual(call("a"));
		expect(call("../a")).toBeUndefined();
		expect(call("/workspace-sibling/a")).toBeUndefined();
		expect(call("..notes")?.path).toBe("..notes");
		expect(nativeTool("ls", { path: ".", limit: 500 }, "/workspace")).toEqual({
			name: "ls", args: "{}", path: "", shown: "/workspace",
		});
	});
});

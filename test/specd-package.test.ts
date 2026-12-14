import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, readdir, readFile, realpath, symlink, unlink, utimes, writeFile } from "node:fs/promises";
import net from "node:net";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import {
	DEFAULT_SPECD_RELEASE, ensureManagedSpecdConfig, installSpecdRelease, managedSpecdDirectory,
	parseSpecdManifest, RECOMMENDED_SPECD_CONFIG, resolveSpecdPackage, resolveSpecdSocket,
	restartManagedSpecd, specdLaunchCommand, specdPackageCandidates, startSpecd,
} from "../src/thinkfs/specd-package.ts";
import { SpecdClient } from "../src/thinkfs/specd-client.ts";
import { createSpecdActorTool, nativeTool, SpecdWorkspace } from "../src/thinkfs/specd-world.ts";
import { toolchainMounts } from "../src/thinkfs/toolchain.ts";
import { temporaryDirectories } from "./filesystem.ts";

const directories = temporaryDirectories("specd-pkg-");
afterEach(async () => {
	vi.restoreAllMocks();
	vi.unstubAllGlobals();
	await directories.dispose();
});

const manifest = { version: "v1.2.3", target: { os: "linux", arch: "aarch64" }, sha256: "a".repeat(64) };

const digest = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
const releaseName = "thinkprocess-speculation-0.2.2-beta-linux-x86_64";
async function officialRelease(dir: string) {
	const files: Record<string, string> = {};
	for (const [file, content] of Object.entries({
		"libexec/specx/specd": `#!/bin/sh
if [ "$1" = "--socket" ]; then printf "%s\\n" "$@" > flags; exit 0; fi
[ "$1" = "--print-config" ] || { [ "$1" = "--config" ] && [ -f "$2" ] && [ "$3" = "--print-config" ]; }
`,
		"libexec/specx/bwrap": "bwrap",
		"libexec/specx/observer/observe": "observe",
		"libexec/specx/observer/observe.bpf.o": "bpf",
		"bin/specx": "specx",
	})) {
		await mkdir(path.dirname(path.join(dir, file)), { recursive: true });
		await writeFile(path.join(dir, file), content, { mode: 0o755 });
		files[file] = digest(content);
	}
	await symlink("../libexec/specx/specd", path.join(dir, "bin/specd"));
	const release = { format_version: 1, name: "thinkprocess-speculation", version: "0.2.2-beta",
		arch: "x86_64", target: "x86_64-unknown-linux-musl", files };
	await mkdir(path.join(dir, "share/specx"), { recursive: true });
	await writeFile(path.join(dir, "share/specx/manifest.json"), JSON.stringify(release));
	return release;
}

function archiveRelease(parent: string) {
	return execFileSync("tar", ["-czf", "-", "-C", parent, releaseName], { env: { ...process.env, COPYFILE_DISABLE: "1" } });
}

describe.skipIf(process.platform === "win32")("official specd release", () => {
	it("verifies all core files and discovers an unprivileged observer under the install.sh prefix", async () => {
		const home = await directories.create(), dir = path.join(home, ".local");
		const release = await officialRelease(dir);
		const options = { env: { HOME: home }, root: home, platform: "linux", arch: "x64" };
		const pkg = await resolveSpecdPackage(options);
		expect(pkg).toMatchObject({
			rootDir: dir, binary: path.join(dir, "bin/specd"), observer: undefined,
			observerCandidate: path.join(dir, "libexec/specx/observer/observe"),
			manifest: { version: release.version, target: { os: "linux", arch: "x64" } },
		});
		const core = Object.keys(release.files).filter(file => file.startsWith("libexec/"));
		expect(Object.keys(pkg!.manifest!.sha256).sort()).toEqual(core.sort());
		await expect(resolveSpecdPackage({ ...options, arch: "arm64" })).rejects.toThrow("Incompatible");
		const parse = (overrides: Record<string, unknown>) => parseSpecdManifest(JSON.stringify({ ...release, ...overrides }), "linux", "x64");
		expect(() => parse({ arch: "aarch64" })).toThrow("Incompatible");
		expect(() => parse({ target: "aarch64-unknown-linux-musl" })).toThrow("Incompatible");
		expect(() => parse({ files: {} })).toThrow("sha256");
		for (const name of core) {
			expect(() => parse({ files: { ...release.files, [name]: "bad" } })).toThrow("sha256");
			const file = path.join(dir, name), original = await readFile(file);
			await writeFile(file, "tampered");
			await expect(resolveSpecdPackage(options)).rejects.toThrow("checksum mismatch");
			await writeFile(file, original);
		}
		await unlink(pkg!.binary);
		await writeFile(pkg!.binary, "substituted launcher", { mode: 0o700 });
		await expect(resolveSpecdPackage(options)).rejects.toThrow("checksum mismatch");
	});

	it("probes the strongest accepted config and leaves a custom policy alone", async () => {
		const dir = await directories.create(), binary = path.join(dir, "specd");
		const env = { XDG_DATA_HOME: dir };
		const file = path.join(dir, "pi-spec-specd/specd.toml");
		await writeFile(binary, '#!/bin/sh\n[ "$1" = "--config" ] && [ "$3" = "--print-config" ] || exit 1\n! grep -q "$REJECT" "$2"\n', { mode: 0o700 });
		expect(await ensureManagedSpecdConfig(binary, { ...env, REJECT: "unknown" })).toBe(file);
		const full = await readFile(file, "utf8");
		expect(full).toBe(RECOMMENDED_SPECD_CONFIG);
		for (const key of ["merge", "actor_bash_cache", "enabled", "replay", "auto_builtins", "persist"])
			expect(full).toContain(key + " = true");
		expect(full).toContain("persist_min_ms = 20");
		for (const [reject, keep] of [["persist", "auto_builtins"], ["actor_bash_cache", "replay"], ["replay", "merge"]]) {
			expect(await ensureManagedSpecdConfig(binary, { ...env, REJECT: reject })).toBe(file);
			const fallback = await readFile(file, "utf8");
			expect(fallback).not.toContain(reject);
			expect(fallback).toContain(keep + " = true");
		}
		expect(await ensureManagedSpecdConfig(binary, { ...env, REJECT: "merge" })).toBeUndefined();
		await writeFile(file, "[adoption]\nmerge = false\n");
		await unlink(binary);
		expect(await ensureManagedSpecdConfig(binary, env)).toBe(file);
		expect(await readFile(file, "utf8")).toBe("[adoption]\nmerge = false\n");
		expect(await readdir(path.dirname(file))).toEqual(["specd.toml"]);
	});

	it("checks the pinned digest, serializes installs, and upgrades only release files", async () => {
		const home = await directories.create(), env = { XDG_DATA_HOME: home };
		const dir = managedSpecdDirectory(env), source = path.join(home, releaseName);
		await officialRelease(source);
		const archive = archiveRelease(home);
		const fetchImpl = vi.fn(async (_url: string | URL | Request) => new Response(archive));
		const options = { env, fetchImpl, platform: "linux", arch: "x64" };
		const lock = path.join(home, ".pi-spec-specd.install.lock");
		await mkdir(lock);
		await utimes(lock, 1, 1);
		await mkdir(path.join(dir, "data"), { recursive: true });
		await writeFile(path.join(dir, "data/keep"), "session");
		await expect(installSpecdRelease(options)).rejects.toThrow(DEFAULT_SPECD_RELEASE.sha256["linux-x64"]);
		expect(fetchImpl.mock.calls[0][0]).toBe(`${DEFAULT_SPECD_RELEASE.baseUrl}/${releaseName}.tar.gz`);
		await expect(installSpecdRelease({ ...options, arch: "arm64" })).rejects.toThrow(DEFAULT_SPECD_RELEASE.sha256["linux-arm64"]);
		expect(fetchImpl.mock.calls[1][0]).toBe(`${DEFAULT_SPECD_RELEASE.baseUrl}/thinkprocess-speculation-0.2.2-beta-linux-aarch64.tar.gz`);
		expect((await readdir(home)).filter(name => name.startsWith(".pi-spec"))).toEqual([]);
		fetchImpl.mockClear();
		const install = { ...options, expectedSha256: digest(archive) };
		const [pkg, concurrent] = await Promise.all([installSpecdRelease(install), installSpecdRelease(install)]);
		expect(fetchImpl).toHaveBeenCalledTimes(1);
		expect(concurrent).toEqual(pkg);
		expect(pkg).toMatchObject({ rootDir: dir, binary: path.join(dir, "bin/specd"),
			manifest: { version: DEFAULT_SPECD_RELEASE.version }, config: path.join(dir, "specd.toml") });
		expect(await readFile(pkg.config!, "utf8")).toBe(RECOMMENDED_SPECD_CONFIG);
		await writeFile(pkg.config!, "# custom");
		await writeFile(path.join(dir, "bin/old"), "obsolete");
		await installSpecdRelease({ ...install, force: true });
		expect(existsSync(path.join(dir, "bin/old"))).toBe(false);
		expect(await readFile(pkg.config!, "utf8")).toBe("# custom");
		expect(await readFile(path.join(dir, "data/keep"), "utf8")).toBe("session");
		// A correct outer digest cannot hide a bad inner manifest. The previous version stays usable.
		await writeFile(path.join(source, "libexec/specx/bwrap"), "changed");
		const bad = archiveRelease(home);
		fetchImpl.mockImplementation(async () => new Response(bad));
		await expect(installSpecdRelease({ ...options, expectedSha256: digest(bad), force: true })).rejects.toThrow("checksum mismatch for libexec/specx/bwrap");
		expect(await readFile(path.join(dir, "libexec/specx/bwrap"), "utf8")).toBe("bwrap");
	});

	it("uses the mirror sidecar, checks HTTP status and rejects unsupported systems before fetching", async () => {
		const home = await directories.create(), env = { HOME: home, PI_SPEC_SPECD_RELEASE_URL: "https://mirror.invalid/" };
		await officialRelease(path.join(home, releaseName));
		const archive = archiveRelease(home), url = `https://mirror.invalid/${releaseName}.tar.gz`;
		const fetchImpl = vi.fn(async (input: string | URL | Request) =>
			new Response(input === url + ".sha256" ? `${digest(archive)}  release.tar.gz\n` : archive));
		const options = { env, platform: "linux", arch: "x64", fetchImpl };
		await expect(installSpecdRelease({ ...options, platform: "darwin" })).rejects.toThrow("Linux");
		await expect(installSpecdRelease({ ...options, arch: "riscv64" })).rejects.toThrow("arm64");
		expect(fetchImpl).not.toHaveBeenCalled();
		await installSpecdRelease(options);
		expect(fetchImpl.mock.calls.map(([address]) => address)).toEqual([url + ".sha256", url]);
		fetchImpl.mockResolvedValue(new Response(null, { status: 404 }));
		await expect(installSpecdRelease({ ...options, force: true })).rejects.toThrow("HTTP 404");
	});

	it("refuses to restart an external socket", async () => {
		vi.spyOn(net, "createConnection").mockImplementation((() => {
			const probe = new net.Socket();
			queueMicrotask(() => probe.emit("connect"));
			return probe;
		}) as typeof net.createConnection);
		await expect(restartManagedSpecd({ PI_SPEC_SPECD: "/external" })).rejects.toThrow("external");
	});

	it("honors download opt-outs and bootstraps one configured daemon from an empty Linux home", async () => {
		const home = await directories.create();
		const env = { HOME: home, XDG_RUNTIME_DIR: home, VITEST: "true", PI_SPEC_SPECD_SYSTEMD: "0",
			PI_SPEC_SPECD_RELEASE_URL: "https://mirror.invalid" };
		const dir = managedSpecdDirectory(env), flags = path.join(dir, "data/flags"), socket = path.join(home, "specd.sock");
		await officialRelease(path.join(home, releaseName));
		const archive = archiveRelease(home);
		const fetch = vi.fn(async (url: string) => new Response(url.endsWith(".sha256") ? digest(archive) : archive));
		vi.stubGlobal("fetch", fetch);
		vi.stubGlobal("process", Object.create(process, { platform: { value: "linux" }, arch: { value: "x64" } }));
		vi.spyOn(net, "createConnection").mockImplementation(((file: string) => {
			const probe = new net.Socket();
			queueMicrotask(() => probe.emit(file === socket && existsSync(flags) ? "connect" : "error"));
			return probe;
		}) as typeof net.createConnection);
		const enabled = { ...env, PI_SPEC_SPECD_AUTODOWNLOAD: "1" };
		for (const disabled of [env, { ...env, VITEST: "", PI_SPEC_SPECD_AUTODOWNLOAD: "0" },
			{ ...enabled, PI_SPEC_SPECD_BINARY: path.join(home, "missing") }, { ...enabled, PI_SPEC_SPECD_PACKAGE: home }])
			await expect(resolveSpecdSocket(disabled)).rejects.toThrow("No executable");
		expect(fetch).not.toHaveBeenCalled();
		expect(await Promise.all([resolveSpecdSocket(enabled), resolveSpecdSocket(enabled)])).toEqual([socket, socket]);
		expect(fetch).toHaveBeenCalledTimes(2);
		expect((await readFile(flags, "utf8")).trim().split("\n")).toEqual([
			"--socket", socket, "--data", path.join(dir, "data"), "--config", path.join(dir, "specd.toml"),
		]);
	});

	it("runs CLI --check without installing, starting, or writing config", async () => {
		const home = await directories.create(), dir = path.join(home, "custom");
		const binary = path.join(dir, "bin/specd");
		await mkdir(path.dirname(binary), { recursive: true });
		await writeFile(binary, '#!/bin/sh\n[ "$1" = "--print-config" ]\n', { mode: 0o755 });
		const env = { HOME: home, XDG_RUNTIME_DIR: home };
		const report = execFileSync(process.execPath, ["./src/thinkfs/setup-specd.mjs", "--check", "--dir", dir], { env, encoding: "utf8" });
		expect(report).toContain("Binary: " + binary);
		expect(report).toContain("not listening");
		expect(await readdir(home)).toEqual(["custom"]);
	});

	it("flushes and detaches before restarting, then opens with the new observer mode", async () => {
		const cwd = await directories.create(), calls: string[] = [];
		const workspace = new SpecdWorkspace({ cwd, socket: "/test", eventsFile: path.join(cwd, "events.jsonl"), env: { HOME: cwd } });
		vi.spyOn(SpecdClient.prototype, "open").mockImplementation(async () => {
			calls.push("open");
			return { session: "session", reattached: false, replay: calls.includes("restart") };
		});
		vi.spyOn(SpecdClient.prototype, "close").mockImplementation(async () => { calls.push("close"); return undefined; });
		vi.spyOn(SpecdClient.prototype, "flush").mockImplementation(async () => { calls.push("flush"); });
		vi.spyOn(SpecdClient.prototype, "stats").mockRejectedValue(new Error("no stats"));
		try {
			await workspace.prepare();
			await workspace.refreshPackage({ binary: "/test", observerCandidate: "/local/observe" });
			expect(workspace.diagnostics().detail).toContain("sudo setcap cap_bpf,cap_perfmon+ep /local/observe");
			await workspace.reconnect(async () => { calls.push("restart"); });
			expect(calls).toEqual(["open", "flush", "close", "restart", "open"]);
			expect(workspace.diagnostics().detail).toContain("replay=on");
			expect(workspace.diagnostics().detail).not.toContain("setcap");
		} finally { await workspace.close(); }
	});
});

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

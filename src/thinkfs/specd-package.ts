import { execFile, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { constants, createReadStream, createWriteStream } from "node:fs";
import { access, lstat, mkdir, mkdtemp, readdir, readFile, readlink, realpath, rename, rm, stat, utimes, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { pipeline } from "node:stream/promises";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { defaultSpecdSocket } from "./specd-client.ts";
export { defaultSpecdSocket };

const BINARY = "bin/specd";
const OBSERVER = "libexec/specd-observer/observe";
const CONFIG = "share/specd/default-reuse.toml";
const SPECX_BINARY = "libexec/specx/specd";
const SPECX_OBSERVER = "libexec/specx/observer/observe";
const SPECX_CORE = [SPECX_BINARY, "libexec/specx/bwrap", SPECX_OBSERVER, "libexec/specx/observer/observe.bpf.o"];
const SHA256 = /^[a-f0-9]{64}$/i;
const run = promisify(execFile);
const packageRoot = fileURLToPath(new URL("../../", import.meta.url));

export const DEFAULT_SPECD_RELEASE = {
	tag: "v0.2.2-spec-beta",
	version: "0.2.2-beta",
	baseUrl: "https://gitcode.com/aideveloper/capsule_public/releases/download/v0.2.2-spec-beta",
	sha256: {
		"linux-x64": "27e74bf252a612d9c542af14d454c467df298ed1a8b0ccc014ec0a5393219c16",
		"linux-arm64": "41c2e24490dd3e4088b92553d6d5c16c8a49e78dcac3291c84239a9687f16509",
	},
} as const;

export function managedSpecdDirectory(env: NodeJS.ProcessEnv = process.env) {
	return path.resolve(env.XDG_DATA_HOME || path.join(env.HOME || os.homedir(), ".local/share"), "pi-spec-specd");
}

export interface SpecdManifest {
	readonly version: string;
	readonly target: { readonly os: string; readonly arch: string };
	readonly sha256: Readonly<Record<string, string>>;
}

const architecture = (name: unknown) => {
	if (name === "aarch64") return "arm64";
	if (name === "x86_64" || name === "amd64") return "x64";
	return name;
};

/** Only interpret known paths, never arbitrary filenames supplied by a manifest. */
export function parseSpecdManifest(json: string, platform: string = process.platform, arch: string = process.arch): SpecdManifest {
	const value = JSON.parse(json);
	if (!value || typeof value !== "object") throw new Error("Invalid specd manifest");
	const { version, target, os, arch: cpu, sha256 } = value;
	if (typeof version !== "string" || !version.trim()) throw new Error("Invalid specd manifest version");
	const parts = typeof target === "string" ? target.split("-") : [];
	if ("format_version" in value || "files" in value) {
		const { files } = value;
		if (value.format_version !== 1 || !files || typeof files !== "object" || Array.isArray(files))
			throw new Error("Invalid specx manifest format");
		const host = architecture(arch);
		if (platform !== "linux" || (host !== "x64" && host !== "arm64") || architecture(cpu) !== host ||
			architecture(parts[0]) !== host || parts[2] !== "linux")
			throw new Error(`Incompatible specd target for ${platform}-${arch}`);
		const hashes: Record<string, string> = {};
		for (const file of SPECX_CORE) {
			if (file !== SPECX_BINARY && !Object.hasOwn(files, file)) continue;
			if (typeof files[file] !== "string" || !SHA256.test(files[file])) throw new Error(`Invalid specd manifest sha256 for ${file}`);
			hashes[file] = files[file];
		}
		return { version, target: { os: platform, arch }, sha256: hashes };
	}
	const targetOS = target?.os ?? os ?? value.target_os ?? parts.find((part: string) => part === platform);
	const targetArch = target?.arch ?? cpu ?? value.target_arch ?? parts.find((part: string) => architecture(part) === architecture(arch));
	if (targetOS !== platform || architecture(targetArch) !== architecture(arch))
		throw new Error(`Incompatible specd target for ${platform}-${arch}`);
	const hashes = typeof sha256 === "string" ? { [BINARY]: sha256 } : sha256;
	if (!hashes?.[BINARY] || Object.entries(hashes).some(([file, hash]) =>
		![BINARY, OBSERVER, CONFIG].includes(file) || typeof hash !== "string" || !SHA256.test(hash)))
		throw new Error("Invalid specd manifest sha256");
	return { version, target: { os: platform, arch }, sha256: hashes };
}

export interface SpecdPackageOptions {
	readonly env?: NodeJS.ProcessEnv;
	readonly root?: string;
	readonly home?: string;
	readonly platform?: string;
	readonly arch?: string;
}

export interface SpecdPackage {
	readonly binary: string;
	readonly rootDir?: string;
	readonly observerCandidate?: string;
	/** Path to the executable. The daemon's --observer flag takes its containing directory. */
	readonly observer?: string;
	readonly config?: string;
	readonly manifest?: SpecdManifest;
}

/** Both src/thinkfs and dist/thinkfs resolve to the same installation root. No filesystem probes here. */
export function specdPackageCandidates({
	env = process.env, root = packageRoot, home = env.HOME || os.homedir(), platform = process.platform, arch = process.arch,
}: SpecdPackageOptions = {}) {
	const bundles = [
		env.PI_SPEC_SPECD_PACKAGE,
		path.join(root, "vendor", "specd", `${platform}-${arch}`),
		path.join(root, "specd-pkg"),
		managedSpecdDirectory({ ...env, HOME: home }),
	];
	const binaries = [
		env.PI_SPEC_SPECD_BINARY,
		...bundles.flatMap(dir => dir ? [path.resolve(dir, BINARY)] : []),
		path.join(home, ".local/bin/specd"),
	];
	return [...new Set(binaries.flatMap(file => file ? [path.resolve(file)] : []))].map(binary => {
		const dir = binary.endsWith(path.sep + BINARY) ? path.dirname(path.dirname(binary)) : undefined;
		const resources = dir || env.PI_SPEC_SPECD_PACKAGE;
		const observer = env.PI_SPEC_SPECD_OBSERVER || (resources && path.join(resources, OBSERVER));
		const config = env.PI_SPEC_SPECD_CONFIG || (resources && path.join(resources, CONFIG));
		return {
			binary, dir,
			observer: observer && path.resolve(observer),
			config: config && path.resolve(config),
		};
	});
}

async function usable(file: string | undefined, mode = constants.X_OK): Promise<boolean> {
	if (!file) return false;
	try {
		await access(file, mode);
		return (await stat(file)).isFile();
	} catch { return false; }
}

function missing(error: NodeJS.ErrnoException) {
	if (error.code !== "ENOENT") throw error;
	return undefined;
}

async function verifyPackage(dir: string, options: SpecdPackageOptions) {
	const json = await readFile(path.join(dir, "manifest.json"), "utf8").catch(missing) ??
		await readFile(path.join(dir, "share/specx/manifest.json"), "utf8").catch(missing);
	if (json === undefined) return; // A standalone install can also use bin/specd.
	const manifest = parseSpecdManifest(json, options.platform, options.arch);
	const hashes = { ...manifest.sha256 };
	if (hashes[SPECX_BINARY]) {
		// A replaced launcher must not bypass the digest of the real libexec binary.
		if (await realpath(path.join(dir, BINARY)) !== await realpath(path.join(dir, SPECX_BINARY)))
			hashes[BINARY] = hashes[SPECX_BINARY];
		for (const file of SPECX_CORE) {
			if (!hashes[file] && await lstat(path.join(dir, file)).catch(missing))
				throw new Error(`Missing specd manifest sha256 for ${file}`);
		}
	}
	for (const [name, expected] of Object.entries(hashes)) {
		const hash = createHash("sha256");
		for await (const chunk of createReadStream(path.join(dir, name))) hash.update(chunk);
		if (hash.digest("hex") !== expected.toLowerCase()) throw new Error(`specd checksum mismatch for ${name}`);
	}
	return manifest;
}

export async function observerCapable(executable: string) {
	if (process.platform !== "linux") return false;
	try {
		const getcap = await usable("/usr/sbin/getcap") ? "/usr/sbin/getcap" : "getcap";
		const { stdout } = await run(getcap, [executable], { timeout: 1000 });
		const enabled = stdout.slice(executable.length).trim().split(/\s+/).flatMap(group => {
			const [caps, flags] = group.split(/[+=]/);
			return flags?.includes("e") && flags.includes("p") ? caps.split(",") : [];
		});
		return enabled.includes("cap_bpf") && enabled.includes("cap_perfmon");
	} catch { return false; }
}

export function shellPath(file: string) {
	return /^[\w./-]+$/.test(file) ? file : `'${file.replaceAll("'", "'\\''")}'`;
}

export function observerSetupCommand(executable: string) {
	return `sudo setcap cap_bpf,cap_perfmon+ep ${shellPath(executable)}`;
}

async function resolveCandidate(candidate: ReturnType<typeof specdPackageCandidates>[number], options: SpecdPackageOptions) {
	const { binary, dir, config } = candidate;
	if (!await usable(binary)) return;
	const manifest = dir ? await verifyPackage(dir, options) : undefined;
	let observer = candidate.observer;
	// Older installations set PI_SPEC_SPECD_OBSERVER to the directory.
	if (observer && await stat(observer).then(info => info.isDirectory(), () => false)) observer = path.join(observer, "observe");
	if (!await usable(observer)) {
		const alternate = dir && !(options.env ?? process.env).PI_SPEC_SPECD_OBSERVER && path.join(dir, SPECX_OBSERVER);
		observer = alternate && await usable(alternate) ? alternate : undefined;
	}
	return {
		binary, manifest, rootDir: dir, observerCandidate: observer,
		observer: observer && await observerCapable(observer) ? observer : undefined,
		config: await usable(config, constants.R_OK) ? config : undefined,
	};
}

export async function resolveSpecdPackage(options: SpecdPackageOptions = {}): Promise<SpecdPackage | undefined> {
	for (const candidate of specdPackageCandidates(options)) {
		const pkg = await resolveCandidate(candidate, options);
		if (pkg) return pkg;
	}
	return undefined;
}

export const RECOMMENDED_SPECD_CONFIG_HEADER = "# Managed by pi-speculative-action";
const mergeConfig = `${RECOMMENDED_SPECD_CONFIG_HEADER} (override with PI_SPEC_SPECD_CONFIG)
[adoption]
merge = true
`;
const reuseConfig = `
[experimental.reuse]
enabled = true
replay = true
`;
const cacheConfig = `${mergeConfig}
[shortcuts]
actor_bash_cache = true
${reuseConfig}auto_builtins = true
`;
export const RECOMMENDED_SPECD_CONFIG = `${cacheConfig}persist = true
persist_min_ms = 20
`;

export async function ensureManagedSpecdConfig(binary: string, env: NodeJS.ProcessEnv): Promise<string | undefined> {
	const dir = managedSpecdDirectory(env), file = path.join(dir, "specd.toml");
	const custom = async () => {
		const content = await readFile(file, "utf8").catch(missing);
		return content !== undefined && !content.startsWith(RECOMMENDED_SPECD_CONFIG_HEADER);
	};
	if (await custom()) return file;
	await mkdir(dir, { recursive: true, mode: 0o700 });
	const tmp = path.join(dir, `.specd-${randomUUID()}.toml`);
	try {
		for (const config of [RECOMMENDED_SPECD_CONFIG, cacheConfig, mergeConfig + reuseConfig, mergeConfig]) {
			await writeFile(tmp, config, { mode: 0o600 });
			try {
				await run(binary, ["--config", tmp, "--print-config"], { env, timeout: 5000 });
			} catch (error) {
				// An old daemon may reject individual keys or have no config support at all.
				if (typeof (error as { code?: unknown }).code === "number") continue;
				return undefined;
			}
			if (!await custom()) await rename(tmp, file);
			return file;
		}
	} finally { await rm(tmp, { force: true }); }
	return undefined;
}

async function withConfig(pkg: SpecdPackage, env: NodeJS.ProcessEnv): Promise<SpecdPackage> {
	if (pkg.config || env.PI_SPEC_SPECD_MANAGED_CONFIG === "0") return pkg;
	return { ...pkg, config: await ensureManagedSpecdConfig(pkg.binary, env) };
}

export interface InstallSpecdOptions {
	readonly env?: NodeJS.ProcessEnv;
	readonly dir?: string;
	readonly version?: string;
	readonly baseUrl?: string;
	readonly expectedSha256?: string;
	readonly platform?: string;
	readonly arch?: string;
	readonly force?: boolean;
	readonly fetchImpl?: (url: string, init: RequestInit) => Promise<Response>;
	readonly onProgress?: (message: string) => void;
	readonly skipSmokeCheck?: boolean;
}

async function downloadRelease(file: string, url: string, expected: string | undefined, fetchImpl: NonNullable<InstallSpecdOptions["fetchImpl"]>) {
	async function request(address: string) {
		const response = await fetchImpl(address, { redirect: "follow", signal: AbortSignal.timeout(120_000) });
		if (!response.ok) {
			await response.body?.cancel();
			throw new Error(`specd download failed: HTTP ${response.status} for ${address}`);
		}
		return response;
	}
	if (expected === undefined) {
		const sidecar = await (await request(url + ".sha256")).text();
		expected = sidecar.match(/\b[a-f0-9]{64}\b/i)?.[0];
	}
	if (!expected || !SHA256.test(expected)) throw new Error(`Invalid SHA-256 for ${url}`);
	const { body } = await request(url);
	if (!body) throw new Error(`Empty response for ${url}`);
	const hash = createHash("sha256");
	await pipeline(body, async function* (chunks) {
		for await (const chunk of chunks) {
			hash.update(chunk);
			yield chunk;
		}
	}, createWriteStream(file, { mode: 0o600 }));
	const actual = hash.digest("hex");
	if (actual !== expected.toLowerCase())
		throw new Error(`specd SHA-256 checksum mismatch for ${url} (expected ${expected}, got ${actual})`);
}

/** Rename a nonempty directory into place: another contender cannot replace it. A stale
 * lock's unique staging name also keeps concurrent cleaners from removing a new owner's files. */
async function withInstallLock<T>(parent: string, install: (staging: string) => Promise<T>): Promise<T> {
	const lock = path.join(parent, ".pi-spec-specd.install.lock");
	const pending = await mkdtemp(path.join(parent, ".pi-spec-specd-"));
	const token = randomUUID();
	const deadline = performance.now() + 150_000;
	try {
		await mkdir(path.join(pending, token), { mode: 0o700 });
		for (;;) {
			if (performance.now() >= deadline) throw new Error(`Timed out waiting for specd install lock ${lock}`);
			const active = await lstat(lock).catch(missing);
			if (active) {
				if (!active.isDirectory()) throw new Error(`Invalid specd install lock ${lock}`);
				if (Date.now() - active.mtimeMs <= 300_000) { await delay(100); continue; }
				const expired = await readdir(lock).catch(missing);
				if (!expired || (await lstat(lock).catch(missing))?.ino !== active.ino) continue;
				for (const name of expired) await rm(path.join(lock, name), { recursive: true, force: true });
			}
			try { await rename(pending, lock); break; }
			catch (error) {
				if (!["ENOTEMPTY", "EEXIST"].includes((error as NodeJS.ErrnoException).code ?? "")) throw error;
			}
		}
		const heartbeat = setInterval(() => {
			const now = new Date();
			void utimes(lock, now, now).catch(() => {});
		}, 60_000).unref();
		try {
			return await install(path.join(lock, token));
		} finally {
			clearInterval(heartbeat);
			await rename(lock, pending);
		}
	} finally { await rm(pending, { recursive: true, force: true }); }
}

/** Publish the launcher last. Roll back a partial upgrade without moving the live store or user config. */
async function replaceRelease(staging: string, extracted: string, dir: string, resolve: () => Promise<SpecdPackage | undefined>) {
	await mkdir(dir, { recursive: true, mode: 0o700 });
	const entries = ["bin", "libexec", "share", "manifest.json"];
	const saved: string[] = [], installed: string[] = [];
	try {
		for (const name of entries) {
			const dest = path.join(dir, name);
			if (await lstat(dest).catch(missing)) {
				await rename(dest, path.join(staging, name));
				saved.push(name);
			}
		}
		for (const name of entries.reverse()) {
			const source = path.join(extracted, name);
			if (await lstat(source).catch(missing)) {
				await rename(source, path.join(dir, name));
				installed.push(name);
			}
		}
		const installedPackage = await resolve();
		if (!installedPackage?.manifest) throw new Error(`No verified specd package installed at ${dir}`);
		return installedPackage;
	} catch (error) {
		for (const name of installed.reverse()) await rename(path.join(dir, name), path.join(extracted, name));
		for (const name of saved.reverse()) await rename(path.join(staging, name), path.join(dir, name));
		throw error;
	}
}

export async function installSpecdRelease(options: InstallSpecdOptions = {}): Promise<SpecdPackage> {
	const { env = process.env, platform = process.platform, onProgress } = options;
	const arch = architecture(options.arch ?? process.arch);
	if (platform !== "linux" || (arch !== "x64" && arch !== "arm64"))
		throw new Error(`specd releases support Linux x64 and arm64 only (got ${platform}-${arch})`);
	const version = (options.version ?? DEFAULT_SPECD_RELEASE.version).replace(/^v/, "").replace("-spec-beta", "-beta");
	if (!/^[\w][\w.-]*$/.test(version)) throw new Error("Invalid specd release version");
	const tag = "v" + version.replace(/-beta$/, "-spec-beta");
	const baseUrl = (options.baseUrl || env.PI_SPEC_SPECD_RELEASE_URL ||
		DEFAULT_SPECD_RELEASE.baseUrl.replace(DEFAULT_SPECD_RELEASE.tag, tag)).replace(/\/+$/, "");
	const url = `${baseUrl}/thinkprocess-speculation-${version}-linux-${arch === "x64" ? "x86_64" : "aarch64"}.tar.gz`;
	const expected = options.expectedSha256 ?? (baseUrl === DEFAULT_SPECD_RELEASE.baseUrl && version === DEFAULT_SPECD_RELEASE.version
		? DEFAULT_SPECD_RELEASE.sha256[`linux-${arch}`] : undefined);
	const managed = managedSpecdDirectory(env);
	const dir = path.resolve(options.dir ?? managed), parent = path.dirname(dir);
	// --dir owns entire release subtrees, so never let it replace a shared installation prefix.
	const home = path.resolve(env.HOME || os.homedir());
	if (dir === parent || dir === home || dir === path.join(home, ".local") || managed.startsWith(dir + path.sep))
		throw new Error("Choose a dedicated specd installation directory");
	// Resolve just this prefix, even when another package or an explicit binary takes precedence in Pi.
	const target = { platform, arch, env: { ...env, PI_SPEC_SPECD_PACKAGE: dir, PI_SPEC_SPECD_BINARY: undefined } };
	const resolveTarget = () => resolveCandidate(specdPackageCandidates(target)[0], target);
	await mkdir(parent, { recursive: true, mode: 0o700 });
	return withInstallLock(parent, async staging => {
		if (!options.force) {
			const existing = await resolveTarget().catch((error: Error) => {
				onProgress?.(`Reinstalling invalid specd package: ${error.message}`);
				return undefined;
			});
			if (existing?.manifest?.version === version) return withConfig(existing, env);
		}
		const archive = path.join(staging, "release.tar.gz"), extracted = path.join(staging, "extracted");
		onProgress?.(`Downloading ${url}`);
		await downloadRelease(archive, url, expected, options.fetchImpl ?? globalThis.fetch);
		onProgress?.("Verifying specd release");
		await mkdir(extracted, { mode: 0o700 });
		await run("tar", ["-xzf", archive, "-C", extracted, "--strip-components=1", "--no-same-owner"], { timeout: 30_000 });
		const manifest = await verifyPackage(extracted, target);
		if (!manifest) throw new Error("Missing specd release manifest");
		if (manifest.version !== version) throw new Error(`Expected specd ${version}, got ${manifest.version}`);
		const binary = path.join(extracted, BINARY);
		if (!await usable(binary)) throw new Error("Missing executable bin/specd in release");
		const root = await realpath(extracted);
		for (const name of new Set([BINARY, ...Object.keys(manifest.sha256)])) {
			if (!(await realpath(path.join(extracted, name))).startsWith(root + path.sep))
				throw new Error(`specd release file escapes the package: ${name}`);
		}
		if (!options.skipSmokeCheck) await run(binary, ["--print-config"], { env, timeout: 5000 });
		const pkg = await replaceRelease(staging, extracted, dir, resolveTarget);
		return withConfig(pkg, env);
	});
}

export function specdListening(socket: string, timeoutMs = 200): Promise<boolean> {
	return new Promise(resolve => {
		let probe: net.Socket;
		try { probe = net.createConnection(socket); }
		catch { resolve(false); return; }
		const finish = (listening: boolean) => { probe.destroy(); resolve(listening); };
		probe.once("connect", () => finish(true));
		probe.once("error", () => finish(false));
		probe.setTimeout(timeoutMs, () => finish(false));
	});
}

export function specdLaunchCommand(pkg: SpecdPackage, socket: string, data: string, systemd: boolean) {
	const args = ["--socket", socket, "--data", data];
	if (pkg.observer) args.push("--observer", path.dirname(pkg.observer));
	if (pkg.config) args.push("--config", pkg.config);
	return systemd
		? { file: "/usr/bin/systemd-run", args: ["--user", "--scope", "-p", "Delegate=yes", pkg.binary, ...args] }
		: { file: pkg.binary, args };
}

export function specdDataDirectory(env: NodeJS.ProcessEnv) {
	return path.join(managedSpecdDirectory(env), "data");
}

/** The daemon is shared between workspaces and survives Pi. Only a failed startup is terminated here. */
export async function startSpecd(pkg: SpecdPackage, socket: string, env: NodeJS.ProcessEnv = process.env, timeoutMs = 5000): Promise<void> {
	pkg = await withConfig(pkg, env);
	const data = specdDataDirectory(env);
	await Promise.all([path.dirname(socket), data].map(dir => mkdir(dir, { recursive: true, mode: 0o700 })));
	const systemd = process.platform === "linux" && env.PI_SPEC_SPECD_SYSTEMD !== "0" && await usable("/usr/bin/systemd-run");
	const deadline = performance.now() + timeoutMs;
	for (const scoped of systemd ? [true, false] : [false]) {
		const { file, args } = specdLaunchCommand(pkg, socket, data, scoped);
		const child = spawn(file, args, { detached: true, stdio: "ignore", env, cwd: data });
		let failure: Error | undefined;
		child.once("error", error => { failure = error; });
		child.once("exit", (code, signal) => { failure = new Error(`${file} exited during startup (${signal ?? code})`); });
		child.unref();
		while (performance.now() < deadline) {
			if (await specdListening(socket)) return;
			if (failure) break;
			await delay(40);
		}
		if (!failure) {
			const exited = new Promise<void>(resolve => child.once("exit", () => resolve()));
			child.kill("SIGTERM");
			await Promise.race([exited, delay(250)]);
			if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
			throw new Error("specd startup timed out");
		}
		if (!scoped) throw failure;
		// systemd-run may be installed without a working user manager.
	}
}

const starting = new Map<string, Promise<void>>();

export async function ensureSpecdPackage(env: NodeJS.ProcessEnv = process.env): Promise<SpecdPackage> {
	const pkg = await resolveSpecdPackage({ env });
	if (pkg) return withConfig(pkg, env);
	if (process.platform === "linux" && env.PI_SPEC_SPECD_AUTODOWNLOAD !== "0" &&
		!env.PI_SPEC_SPECD_BINARY && !env.PI_SPEC_SPECD_PACKAGE && (!env.VITEST || env.PI_SPEC_SPECD_AUTODOWNLOAD === "1"))
		return installSpecdRelease({ env });
	throw new Error("No executable specd package found");
}

/** Explicit and default listeners take precedence over inspecting or spawning any package. */
export async function resolveSpecdSocket(env: NodeJS.ProcessEnv = process.env): Promise<string> {
	const socket = defaultSpecdSocket(env);
	for (const candidate of new Set([env.PI_SPEC_SPECD, socket])) {
		if (candidate && await specdListening(candidate)) return candidate;
	}
	if (env.PI_SPEC_SPECD_AUTOSTART === "0") throw new Error("specd is not listening and autostart is disabled");
	let pending = starting.get(socket);
	if (!pending) {
		pending = (async () => {
			const pkg = await ensureSpecdPackage(env);
			if (!await specdListening(socket)) await startSpecd(pkg, socket, env);
		})().finally(() => starting.delete(socket));
		starting.set(socket, pending);
	}
	await pending;
	return socket;
}

/** The lock may be an empty flock file. Check the kernel's listening socket and the daemon's
 * actual arguments as well, so a stale PID or an unrelated listener cannot be signalled. */
async function managedListener(socket: string, data: string): Promise<number | undefined> {
	if (process.platform !== "linux") return;
	const lock = path.join(data, "specd.lock"), uid = process.getuid!();
	const owner = await lstat(socket), store = await lstat(lock).catch(missing);
	if (!owner.isSocket() || owner.uid !== uid || !store?.isFile() || store.uid !== uid) return;
	const sockets = await readFile("/proc/net/unix", "utf8");
	const listener = sockets.split("\n").find(line => line.endsWith(" " + socket) && line.split(/\s+/)[3] === "00010000");
	if (!listener) return;
	const inode = `socket:[${listener.split(/\s+/)[6]}]`;
	const pid = (await readFile(lock, "utf8")).trim();
	const candidates = /^\d+$/.test(pid) ? [pid] : await readdir("/proc");
	for (const name of candidates) {
		if (!/^\d+$/.test(name) || Number(name) <= 1 || Number(name) === process.pid) continue;
		const proc = "/proc/" + name;
		try {
			if ((await stat(proc)).uid !== uid) continue;
			const args = (await readFile(proc + "/cmdline", "utf8")).split("\0");
			if (!args.some((arg, i) => arg === "--socket" && args[i + 1] === socket) ||
				!args.some((arg, i) => arg === "--data" && args[i + 1] === data)) continue;
			const fds = await readdir(proc + "/fd");
			const links = await Promise.all(fds.map(fd => readlink(proc + "/fd/" + fd).catch(missing)));
			if (links.includes(inode) && (name === pid || links.includes(await realpath(lock)))) return Number(name);
		} catch { /* A process can disappear or be inaccessible while enumerating. */ }
	}
}

export async function restartManagedSpecd(env: NodeJS.ProcessEnv = process.env): Promise<string> {
	const socket = defaultSpecdSocket(env);
	if (env.PI_SPEC_SPECD && env.PI_SPEC_SPECD !== socket && await specdListening(env.PI_SPEC_SPECD))
		throw new Error(`Restart the external specd at ${env.PI_SPEC_SPECD} with its own service manager`);
	while (starting.has(socket)) await starting.get(socket);
	const restart = (async () => {
		const pkg = await ensureSpecdPackage(env);
		if (await specdListening(socket)) {
			const pid = await managedListener(socket, specdDataDirectory(env));
			if (!pid) throw new Error(`Cannot verify ownership of specd at ${socket}. Restart it manually.`);
			process.kill(pid, "SIGTERM");
			const deadline = performance.now() + 15_000;
			while ((await readFile(`/proc/${pid}/cmdline`).catch(missing))?.length || await specdListening(socket)) {
				if (performance.now() >= deadline) throw new Error(`Timed out waiting for specd (PID ${pid}) to exit`);
				await delay(50);
			}
		}
		await startSpecd(pkg, socket, env);
	})().finally(() => starting.delete(socket));
	starting.set(socket, restart);
	await restart;
	return socket;
}

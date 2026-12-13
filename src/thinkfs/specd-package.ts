import { execFile, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { constants, createReadStream } from "node:fs";
import { access, mkdir, readFile, stat } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { defaultSpecdSocket } from "./specd-client.ts";

const BINARY = "bin/specd";
const OBSERVER = "libexec/specd-observer/observe";
const CONFIG = "share/specd/default-reuse.toml";
const packageRoot = fileURLToPath(new URL("../../", import.meta.url));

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

/** A single digest covers bin/specd. A map can additionally authenticate the observer and reuse policy. */
export function parseSpecdManifest(json: string, platform: string = process.platform, arch: string = process.arch): SpecdManifest {
	const value = JSON.parse(json);
	if (!value || typeof value !== "object") throw new Error("Invalid specd manifest");
	const { version, target, os, arch: cpu, sha256 } = value;
	const parts = typeof target === "string" ? target.split("-") : [];
	const targetOS = target?.os ?? os ?? value.target_os ?? parts.find((part: string) => part === platform);
	const targetArch = target?.arch ?? cpu ?? value.target_arch ?? parts.find((part: string) => architecture(part) === architecture(arch));
	if (typeof version !== "string" || !version.trim()) throw new Error("Invalid specd manifest version");
	if (targetOS !== platform || architecture(targetArch) !== architecture(arch))
		throw new Error(`Incompatible specd target for ${platform}-${arch}`);
	const hashes = typeof sha256 === "string" ? { [BINARY]: sha256 } : sha256;
	if (!hashes?.[BINARY] || Object.entries(hashes).some(([file, hash]) =>
		![BINARY, OBSERVER, CONFIG].includes(file) || typeof hash !== "string" || !/^[a-f0-9]{64}$/i.test(hash)))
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
		path.join(home, ".local/share/pi-spec-specd"),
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

async function verifyPackage(dir: string, options: SpecdPackageOptions) {
	const json = await readFile(path.join(dir, "manifest.json"), "utf8").catch((error: NodeJS.ErrnoException) => {
		if (error.code !== "ENOENT") throw error;
	});
	if (json === undefined) return; // A standalone install can also use bin/specd.
	const manifest = parseSpecdManifest(json, options.platform, options.arch);
	for (const [name, expected] of Object.entries(manifest.sha256)) {
		const hash = createHash("sha256");
		for await (const chunk of createReadStream(path.join(dir, name))) hash.update(chunk);
		if (hash.digest("hex") !== expected.toLowerCase()) throw new Error(`specd checksum mismatch for ${name}`);
	}
	return manifest;
}

async function observerCapable(executable: string) {
	if (process.platform !== "linux") return false;
	if (process.getuid?.() === 0) return true;
	try {
		const { stdout } = await promisify(execFile)("/usr/sbin/getcap", [executable], { timeout: 500 });
		return /\bcap_(bpf|sys_admin)\b/.test(stdout) && /[+=]\w*e/.test(stdout);
	} catch { return false; }
}

export async function resolveSpecdPackage(options: SpecdPackageOptions = {}): Promise<SpecdPackage | undefined> {
	for (const candidate of specdPackageCandidates(options)) {
		const { binary, dir, config } = candidate;
		if (!await usable(binary)) continue;
		const manifest = dir ? await verifyPackage(dir, options) : undefined;
		let observer = candidate.observer;
		// Older installations set PI_SPEC_SPECD_OBSERVER to the directory.
		if (observer && await stat(observer).then(info => info.isDirectory(), () => false)) observer = path.join(observer, "observe");
		return {
			binary, manifest,
			observer: observer && await usable(observer) && await observerCapable(observer) ? observer : undefined,
			config: await usable(config, constants.R_OK) ? config : undefined,
		};
	}
	return undefined;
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
	return path.resolve(env.XDG_DATA_HOME || path.join(env.HOME || os.homedir(), ".local/share"), "pi-spec-specd/data");
}

/** The daemon is shared between workspaces and survives Pi. Only a failed startup is terminated here. */
export async function startSpecd(pkg: SpecdPackage, socket: string, env: NodeJS.ProcessEnv = process.env, timeoutMs = 5000): Promise<void> {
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
			const pkg = await resolveSpecdPackage({ env });
			if (!pkg) throw new Error("No executable specd package found");
			if (!await specdListening(socket)) await startSpecd(pkg, socket, env);
		})().finally(() => starting.delete(socket));
		starting.set(socket, pending);
	}
	await pending;
	return socket;
}

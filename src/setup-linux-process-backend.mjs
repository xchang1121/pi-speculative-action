#!/usr/bin/env node
import { createHash } from "node:crypto";
import { constants as fsConstants } from "node:fs";
import { access, chmod, copyFile, mkdir, mkdtemp, readFile, rename, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { qualifyNativeStartup } from "./process-startup.mjs";
import {
	DEFAULT_SPECULATIVE_CONFIG,
	nativeBuildDefinitions,
	resolveSpeculativeConfig,
} from "./config-schema.ts";
const ARCHIVES = {
	overlayfs: {
		target: "fuse-overlayfs",
		url: "https://codeload.github.com/containers/fuse-overlayfs/tar.gz/refs/tags/v1.18",
		sha256: "fdd1896c8de35a15eb14444d7880be81d635fcbbc4ad162d8bc3ccf5627aa8c7",
		patch: "fuse-overlayfs.patch",
		configure: [],
		artifact: "fuse-overlayfs",
		environment: { LDFLAGS: "-static", LIBS: "-ldl" },
	},
};
if (process.platform !== "linux") {
	throw new Error("The process-reuse backend must be installed from Linux or WSL 2.");
}
const localRoot = path.join(os.homedir(), ".local");
const localBin = path.join(localRoot, "bin");
const heldExec = path.join(localBin, "pi-speculative-held-exec");
if (process.argv[1] === fileURLToPath(import.meta.url)) await setup();
async function setup() {
	const configIndex = process.argv.indexOf("--config");
	const config =
		configIndex < 0
			? DEFAULT_SPECULATIVE_CONFIG
			: resolveSpeculativeConfig(JSON.parse(await readFile(process.argv[configIndex + 1], "utf8")));
	await mkdir(localBin, { recursive: true });
	const helper = await optional("Native execution helper", () => installHeldExec(undefined, config));
	const collector = await optional("cgroup/eBPF execution domain", () =>
		installExecutionDomain(undefined, config),
	);
	const held = helper && (await optional("Actor child handoff", () => qualifyNativeStartup(heldExec)));
	const producer = Boolean(helper && collector);
	if (!producer)
		console.warn(
			"Linux process reuse unavailable because its execution domain or native helper is unavailable; tools execute normally.",
		);
	const overlay = await optional("OverlayFS workspace optimization", installFuseOverlayfs);
	console.log(
		`Linux backend setup complete: cgroup/eBPF collector ${collector ? "built" : "unavailable"}; completed child replay ${held ? "ready" : "unavailable"}; speculative producer ${producer ? "ready" : "unavailable"}; OverlayFS ${overlay ? "ready" : "unavailable"}. Process reuse requires an active execution domain.`,
	);
}
export async function installHeldExec(target = heldExec, config = DEFAULT_SPECULATIVE_CONFIG) {
	const source = fileURLToPath(new URL("./linux-held-exec.c", import.meta.url));
	const definitions = nativeBuildDefinitions(config);
	return installNative(
		target,
		sha256(
			"static-pthread+native-startup+authority-observer",
			await readFile(source),
			await readFile(new URL("./linux-execution-domain.h", import.meta.url)),
			JSON.stringify(definitions),
		),
		qualifyHeldExec,
		async (root, temporary) => {
			const compiler = await executable(["cc", "gcc", "clang"]);
			for (const [suffix, flags] of [
				["", ["-static"]],
				[".observer", ["-static", "-DPI_SPEC_AUTHORITY_ONLY=1"]],
				[".node", ["-shared", "-fPIC"]],
			])
				await run(compiler, [
					...definitions,
					...flags,
					"-pthread",
					"-O2",
					"-std=c11",
					"-Wall",
					"-Wextra",
					"-Werror",
					source,
					"-o",
					temporary + suffix,
				]);
		},
		[".node", ".observer", ""],
	);
}
export async function installExecutionDomain(
	target = path.join(localBin, "pi-speculative-domain"),
	config = DEFAULT_SPECULATIVE_CONFIG,
) {
	if (process.arch !== "x64") throw new Error("kernel collection requires x86-64 Linux");
	const source = fileURLToPath(new URL("./linux-execution-domain.c", import.meta.url));
	const definitions = nativeBuildDefinitions(config);
	const digest = sha256(
		await readFile(source),
		await readFile(new URL("./linux-execution-domain.h", import.meta.url)),
		JSON.stringify(definitions),
	);
	return installNative(
		target,
		digest,
		(binary) => run(binary, ["--version"]),
		async (_root, temporary) => {
			const compiler = await executable(["cc", "gcc"]);
			const clang = await executable(["clang"]);
			await run(clang, [
				...definitions,
				"-target",
				"bpf",
				"-DPI_BPF_OBJECT",
				"-g",
				"-O2",
				"-I/usr/include/x86_64-linux-gnu",
				"-c",
				source,
				"-o",
				`${temporary}.bpf.o`,
			]);
			await run(compiler, [
				...definitions,
				"-O2",
				"-Wall",
				"-Wextra",
				"-Werror",
				`-DPI_DOMAIN_BUILD="${digest}"`,
				source,
				"-lbpf",
				"-lelf",
				"-lz",
				"-o",
				temporary,
			]);
		},
		[".bpf.o", ""],
	);
}
async function qualifyHeldExec(binary) {
	await run(binary, ["--exec", "21", "pi-exec-probe", binary, "--probe-clean-fds"]);
	await qualifyNativeStartup(binary, {
		observer: `${binary}.observer`,
		confined: true,
	});
}
async function installFuseOverlayfs() {
	await access("/dev/fuse", fsConstants.R_OK | fsConstants.W_OK);
	await executable(["fusermount3", "fusermount"]);
	return installArchive(ARCHIVES.overlayfs, (binary) => run(binary, ["--version"]));
}
/** Pin both upstream bytes and the local patch, with the same build and replacement lifecycle. */
async function installArchive(specification, qualify) {
	const patch = fileURLToPath(new URL(`../vendor/patches/${specification.patch}`, import.meta.url));
	return installNative(
		path.join(localBin, specification.target),
		sha256(JSON.stringify(specification), await readFile(patch)),
		qualify,
		async (root, temporary) => {
			const [git, tar, make] = await Promise.all(["git", "tar", "make"].map((name) => executable([name])));
			const archive = path.join(root, "source.archive");
			const source = path.join(root, "source");
			await writeFile(archive, await downloadPinned(specification.url, specification.sha256));
			await mkdir(source);
			await run(tar, [
				"-xf",
				archive,
				"-C",
				source,
				"--strip-components=1",
				"--no-same-owner",
				"--no-same-permissions",
			]);
			await run(git, ["-C", source, "apply", "--whitespace=error-all", patch]);
			if (
				!(await access(path.join(source, "configure")).then(
					() => true,
					() => false,
				))
			)
				await run(await executable(["autoreconf"]), ["-fiv"], 0, source);
			await run(
				path.join(source, "configure"),
				specification.configure,
				0,
				source,
				specification.environment,
			);
			await run(
				make,
				["-j", String(Math.min(4, os.availableParallelism()))],
				0,
				source,
				specification.environment,
			);
			await copyFile(path.join(source, specification.artifact), temporary, fsConstants.COPYFILE_EXCL);
		},
	);
}
/** Qualify a complete artifact set before replacement; publish the executable after its libraries. */
async function installNative(target, sourceDigest, qualify, build, suffixes = [""]) {
	const stamp = `${target}.sha256`;
	const digest = async (binary) =>
		sha256(...(await Promise.all(suffixes.map((suffix) => readFile(binary + suffix)))));
	try {
		const current = await digest(target);
		if ((await readFile(stamp, "utf8")).trim() !== `${sourceDigest}:${current}`)
			throw new Error("installation changed");
		await qualify(target);
		console.log(`${path.basename(target)} ready: ${target}`);
		return;
	} catch {
		/* Rebuild the exact pinned source and packaged patch. */
	}
	const root = await mkdtemp(path.join(os.tmpdir(), `${path.basename(target)}-`));
	const temporary = `${target}.${process.pid}.tmp`;
	try {
		await build(root, temporary);
		await chmod(temporary, 0o755);
		await qualify(temporary);
		const installed = await digest(temporary);
		for (const suffix of suffixes) await rename(temporary + suffix, target + suffix);
		await writeFile(stamp, `${sourceDigest}:${installed}\n`, { mode: 0o600 });
	} finally {
		await Promise.all([
			rm(root, { recursive: true, force: true }),
			...suffixes.map((suffix) => rm(temporary + suffix, { force: true })),
		]);
	}
	console.log(`${path.basename(target)} ready: ${target}`);
}
async function executable(candidates) {
	for (const candidate of candidates) {
		const targets = candidate.includes(path.sep)
			? [candidate]
			: (process.env.PATH ?? "")
					.split(path.delimiter)
					.filter(Boolean)
					.map((directory) => path.join(directory, candidate));
		for (const target of targets)
			try {
				await access(target);
				return target;
			} catch {
				/* Continue the same ordered lookup. */
			}
	}
	throw new Error(`Executable not found: ${candidates.join(" or ")}`);
}
async function missingExecutables(candidates) {
	const results = await Promise.all(
		candidates.map((candidate) =>
			executable([candidate]).then(
				() => undefined,
				() => candidate,
			),
		),
	);
	return results.filter(Boolean);
}
async function optional(label, operation) {
	try {
		await operation();
		return true;
	} catch (error) {
		console.warn(`${label} unavailable: ${error instanceof Error ? error.message : String(error)}`);
		return false;
	}
}
function sha256(...values) {
	const hash = createHash("sha256");
	for (const value of values) hash.update(value);
	return hash.digest("hex");
}
async function downloadPinned(url, expected) {
	const response = await fetch(url, { redirect: "follow" });
	if (!response.ok) throw new Error(`download failed (${response.status} ${response.statusText})`);
	const bytes = Buffer.from(await response.arrayBuffer());
	const digest = sha256(bytes);
	if (digest !== expected) throw new Error(`download checksum mismatch: ${digest}`);
	return bytes;
}
async function run(command, args, expected = 0, cwd, environment) {
	const [code, signal] = await once(
		spawn(command, args, {
			stdio: "inherit",
			cwd,
			env: { ...process.env, ...environment },
		}),
		"exit",
	);
	if (code !== expected || signal !== null)
		throw new Error(`${command} failed (${signal ?? code ?? "unknown"})`);
}

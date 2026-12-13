#!/usr/bin/env node
import { execFileSync, spawnSync } from "node:child_process";
import { accessSync, constants, existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

// Node 22.19+ strips types in a source checkout. Published packages run the compiled modules.
const {
	defaultSpecdSocket, installSpecdRelease, managedSpecdDirectory, observerCapable, observerSetupCommand, shellPath,
	resolveSpecdPackage, restartManagedSpecd, specdListening,
} = import.meta.url.includes("/node_modules/")
	? await import("../../dist/thinkfs/specd-package.js")
	: await import("./specd-package.ts");

function accessible(file, mode) {
	try { accessSync(file, mode); return true; }
	catch { return false; }
}

async function setupObserver(candidate, skip) {
	if (!candidate) return "not installed";
	if (!await observerCapable(candidate)) {
		const command = observerSetupCommand(candidate);
		if (!skip) {
			console.log(`Enabling the optional read-set observer with ${command}`);
			spawnSync("sudo", ["setcap", "cap_bpf,cap_perfmon+ep", candidate], { stdio: "inherit" });
		}
		if (skip || !await observerCapable(candidate)) {
			console.warn(`Continuing without the observer. To enable it later, run:\n${command}\nThen use /speculative-action restart.`);
			return "inactive (missing capabilities)";
		}
	}
	return "ready (CAP_BPF + CAP_PERFMON)";
}

async function main() {
	const { values } = parseArgs({ options: {
		check: { type: "boolean" }, force: { type: "boolean" }, help: { type: "boolean", short: "h" },
		"no-observer": { type: "boolean" }, "no-restart": { type: "boolean" },
		version: { type: "string" }, url: { type: "string" }, dir: { type: "string" },
	} });
	if (values.help) {
		console.log("Usage: npm run setup:specd -- [--check] [--force] [--no-observer] [--no-restart] [--version <ver>] [--url <baseUrl>] [--dir <installDir>]");
		return;
	}
	console.log(`Host: ${process.platform}-${process.arch}`);
	if (!values.check && (process.platform !== "linux" || !["x64", "arm64"].includes(process.arch)))
		throw new Error("specd releases support Linux x64 and arm64 only");
	const fuse = accessible("/dev/fuse", constants.R_OK | constants.W_OK);
	const systemd = accessible("/usr/bin/systemd-run", constants.X_OK);
	console.log(`/dev/fuse: ${fuse ? "accessible" : "missing or inaccessible"}\nsystemd-run: ${systemd ? "available" : "missing (direct launch)"}`);

	const env = { ...process.env };
	const dir = path.resolve(values.dir ?? managedSpecdDirectory(env));
	if (!values.check || values.dir) {
		env.PI_SPEC_SPECD_PACKAGE = dir;
		delete env.PI_SPEC_SPECD_BINARY;
	}
	const pkg = values.check ? await resolveSpecdPackage({ env }) : await installSpecdRelease({
		env, dir, force: values.force, version: values.version, baseUrl: values.url, onProgress: console.log,
	});
	if (!pkg || (values.dir && pkg.rootDir !== dir)) throw new Error("specd missing. Run npm run setup:specd");
	let config = pkg.config;
	if (!config && env.PI_SPEC_SPECD_MANAGED_CONFIG !== "0") {
		const managed = path.join(managedSpecdDirectory(env), "specd.toml");
		if (values.check && existsSync(managed)) config = managed;
		if (!values.check) throw new Error("specd rejected all managed config profiles");
	}
	execFileSync(pkg.binary, [...(config ? ["--config", config] : []), "--print-config"], { env, timeout: 5000, stdio: ["ignore", "ignore", "inherit"] });
	const observer = await setupObserver(pkg.observerCandidate, values.check || values["no-observer"]);
	let socket = defaultSpecdSocket(env);
	if (values.check && env.PI_SPEC_SPECD && await specdListening(env.PI_SPEC_SPECD)) socket = env.PI_SPEC_SPECD;
	const restart = !values.check && !values["no-restart"];
	if (restart) await restartManagedSpecd(env);
	const listening = await specdListening(socket);
	const repo = path.resolve(fileURLToPath(new URL("../../", import.meta.url)));
	const prefix = values.dir ? `PI_SPEC_SPECD_PACKAGE=${shellPath(dir)} ` : "";
	console.log([
		`specd: ${pkg.manifest?.version ?? "standalone"}`,
		`Binary: ${pkg.binary}`,
		`Observer: ${observer}`,
		`Config: ${config ?? "daemon defaults"}`,
		`Socket: ${socket} (${listening ? "listening" : "not listening"})`,
		`Next: ${prefix}pi -e ${shellPath(repo)}`,
	].join("\n"));
	if (restart && !listening) throw new Error("specd did not stay up after startup");
}

main().catch(error => {
	console.error(`specd setup failed: ${error.message}`);
	process.exitCode = 1;
});

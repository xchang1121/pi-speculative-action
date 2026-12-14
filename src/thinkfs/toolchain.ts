import { lstatSync, readdirSync, readlinkSync, realpathSync, statSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { containsFilesystemPath as contains } from "../primitives.ts";

const SYSTEM_PREFIXES = ["/usr", "/bin", "/sbin", "/lib", "/etc", "/proc", "/dev"];
const TOOLCHAIN_ENV_DIRS = [
	"CARGO_HOME",
	"RUSTUP_HOME",
	"GOPATH",
	"GOMODCACHE",
	"VIRTUAL_ENV",
	"CONDA_PREFIX",
	"UV_PYTHON_INSTALL_DIR",
	"NVM_DIR",
	"PYENV_ROOT",
	"ASDF_DATA_DIR",
];

/** Map only extra PATH directories and declared toolchain roots. A toolchain's bin directory often needs
 * its sibling libraries or interpreter prefix, while never exposing the whole home directory. */
export function toolchainMounts(
	searchPath: string,
	excluded: readonly string[],
	home = os.homedir(),
	env?: NodeJS.ProcessEnv,
): readonly string[] {
	const roots = new Set<string>();
	const addDirectory = (candidate: string, promoteBin: boolean) => {
		try {
			const resolved = realpathSync(candidate);
			if (SYSTEM_PREFIXES.some(prefix => contains(prefix, resolved)) || !statSync(resolved).isDirectory()) return;
			const parent = path.dirname(resolved);
			const promote = promoteBin && path.basename(resolved) === "bin" && !contains(parent, home) &&
				!excluded.some(other => contains(parent, other));
			const root = promote ? parent : resolved;
			if (contains(root, home) || excluded.some(other => contains(root, other) || contains(other, root))) return;
			roots.add(root);
			return resolved;
		} catch { /* Missing or inaccessible entries do not prevent Open. */ }
		return undefined;
	};
	for (const entry of searchPath.split(path.delimiter)) {
		if (!path.isAbsolute(entry)) continue;
		const resolved = addDirectory(entry, true);
		if (!resolved) continue;
		try {
			for (const child of readdirSync(resolved)) {
				const full = path.join(resolved, child);
				if (!lstatSync(full).isSymbolicLink()) continue;
				const linkTarget = path.resolve(path.dirname(full), readlinkSync(full));
				for (let dir = path.dirname(linkTarget); dir !== path.dirname(dir); dir = path.dirname(dir)) {
					try {
						if (lstatSync(dir).isSymbolicLink()) addDirectory(path.dirname(dir), false);
					} catch { break; }
				}
				const target = realpathSync(full);
				if (contains(resolved, target)) continue;
				addDirectory(statSync(target).isDirectory() ? target : path.dirname(target), true);
			}
		} catch { /* Ignore unreadable bin entries. */ }
	}
	if (env) {
		for (const name of TOOLCHAIN_ENV_DIRS) {
			const value = env[name];
			if (value && path.isAbsolute(value)) addDirectory(value, false);
		}
	}
	const kept: string[] = [];
	for (const root of [...roots].sort((a, b) => a.length - b.length)) {
		if (!kept.some(parent => contains(parent, root))) kept.push(root);
	}
	return kept;
}

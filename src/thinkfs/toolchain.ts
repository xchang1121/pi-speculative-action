import { realpathSync, statSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { containsFilesystemPath as contains } from "../primitives.ts";

const SYSTEM_PREFIXES = ["/usr", "/bin", "/sbin", "/lib", "/etc", "/proc", "/dev"];

/** Map only extra PATH directories. A toolchain's bin directory often needs its sibling libraries,
 * but promoting ~/bin must never expose the whole home directory to a speculative command. */
export function toolchainMounts(searchPath: string, excluded: readonly string[], home = os.homedir()): readonly string[] {
	const roots = new Set<string>();
	for (const entry of searchPath.split(path.delimiter)) {
		if (!path.isAbsolute(entry)) continue;
		try {
			const resolved = realpathSync(entry);
			if (SYSTEM_PREFIXES.some(prefix => contains(prefix, resolved)) || !statSync(resolved).isDirectory()) continue;
			const parent = path.dirname(resolved);
			const promote = path.basename(resolved) === "bin" && !contains(parent, home) &&
				!excluded.some(other => contains(parent, other));
			const root = promote ? parent : resolved;
			if (contains(root, home) || excluded.some(other => contains(root, other) || contains(other, root))) continue;
			roots.add(root);
		} catch { /* Missing or inaccessible PATH entries do not prevent Open. */ }
	}
	const kept: string[] = [];
	for (const root of [...roots].sort((a, b) => a.length - b.length)) {
		if (!kept.some(parent => contains(parent, root))) kept.push(root);
	}
	return kept;
}

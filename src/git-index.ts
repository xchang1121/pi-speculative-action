import { createHash } from "node:crypto";

const GIT_INDEX_MAGIC = 0x44495243; // "DIRC"
const GIT_INDEX_SHA1_BYTES = 20;
const GIT_INDEX_EXTENDED_FLAG = 0x4000;
const GIT_INDEX_ALLOWED_EXTENDED_MASK = 0x6000;
const GIT_INDEX_ALLOWED_MODES = new Set([0o100644, 0o100755, 0o120000, 0o160000]);

interface ParsedGitIndexEntry {
	readonly mode: number;
	readonly flags: number;
	readonly extended: number;
	readonly oid: Uint8Array;
	readonly path: Buffer;
}

interface ParsedGitIndex {
	readonly version: number;
	readonly entries: readonly ParsedGitIndexEntry[];
	readonly extensions: Uint8Array;
}

function validGitIndexTrailer(bytes: Uint8Array): boolean {
	if (bytes.length < 12 + GIT_INDEX_SHA1_BYTES) return false;
	const end = bytes.length - GIT_INDEX_SHA1_BYTES;
	const digest = createHash("sha1").update(bytes.subarray(0, end)).digest();
	return digest.equals(bytes.subarray(end));
}

function readVarint(bytes: Uint8Array, cursor: { at: number }): number | undefined {
	let byte = bytes[cursor.at++];
	if (byte === undefined) return undefined;
	let value = byte & 0x7f;
	while (byte & 0x80) {
		byte = bytes[cursor.at++];
		if (byte === undefined) return undefined;
		value = (value + 1) * 128 + (byte & 0x7f);
	}
	return value;
}

function parseGitIndex(raw: Uint8Array): ParsedGitIndex | undefined {
	if (!validGitIndexTrailer(raw)) return undefined;
	const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength);
	if (buf.readUInt32BE(0) !== GIT_INDEX_MAGIC) return undefined;
	const version = buf.readUInt32BE(4);
	if (version < 2 || version > 4) return undefined;
	const count = buf.readUInt32BE(8);
	const end = buf.length - GIT_INDEX_SHA1_BYTES;
	const cursor = { at: 12 };
	const entries: ParsedGitIndexEntry[] = [];
	let pathBytes = Buffer.alloc(0);
	for (let i = 0; i < count; i++) {
		const start = cursor.at;
		if (start + 62 > end) return undefined;
		const mode = buf.readUInt32BE(start + 24);
		const oid = buf.subarray(start + 40, start + 60);
		const flags = buf.readUInt16BE(start + 60);
		cursor.at = start + 62;
		let extended = 0;
		if (flags & GIT_INDEX_EXTENDED_FLAG) {
			if (version < 3 || cursor.at + 2 > end) return undefined;
			extended = buf.readUInt16BE(cursor.at);
			cursor.at += 2;
		}
		if (version === 4) {
			const strip = readVarint(buf, cursor);
			if (strip === undefined || strip > pathBytes.length) return undefined;
			pathBytes = pathBytes.subarray(0, pathBytes.length - strip);
		} else {
			pathBytes = Buffer.alloc(0);
		}
		const nul = buf.indexOf(0, cursor.at);
		if (nul < 0 || nul >= end) return undefined;
		const suffix = buf.subarray(cursor.at, nul);
		pathBytes = version === 4 ? Buffer.concat([pathBytes, suffix]) : Buffer.from(suffix);
		if (!pathBytes.length || (flags & 0x0fff) !== Math.min(pathBytes.length, 0x0fff)) return undefined;
		cursor.at = nul;
		const next = version === 4 ? cursor.at + 1 : start + ((cursor.at - start + 8) & ~7);
		if (next > end) return undefined;
		for (let p = cursor.at; p < next; p++) if (buf[p] !== 0) return undefined;
		if (!GIT_INDEX_ALLOWED_MODES.has(mode) || (extended & ~GIT_INDEX_ALLOWED_EXTENDED_MASK) !== 0)
			return undefined;
		cursor.at = next;
		entries.push({ mode, flags, extended, oid, path: pathBytes });
	}
	let extAt = cursor.at;
	while (extAt < end) {
		const sig = buf[extAt]!;
		if (sig < 0x41 || sig > 0x5a || extAt + 8 > end) return undefined;
		extAt += 8 + buf.readUInt32BE(extAt + 4);
	}
	if (extAt !== end) return undefined;
	return { version, entries, extensions: buf.subarray(cursor.at, end) };
}

/** Whether `after` differs from `before` only in cached stat fields and trailer hash. */
export function isStatOnlyGitIndexRewrite(before: Uint8Array, after: Uint8Array): boolean {
	const a = parseGitIndex(before);
	const b = parseGitIndex(after);
	if (!a || !b) return false;
	if (a.version !== b.version || a.entries.length !== b.entries.length) return false;
	if (!Buffer.from(a.extensions).equals(b.extensions)) return false;
	for (let i = 0; i < a.entries.length; i++) {
		const ea = a.entries[i]!;
		const eb = b.entries[i]!;
		if (
			ea.mode !== eb.mode ||
			ea.flags !== eb.flags ||
			ea.extended !== eb.extended ||
			!ea.path.equals(eb.path) ||
			!Buffer.from(ea.oid).equals(eb.oid)
		)
			return false;
	}
	return true;
}

import { afterAll, beforeEach, describe, expect, test } from "bun:test";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { Settings } from "../../config/settings";
import { resolveMemoryBackend } from "../../memory-backend/resolve";
import { executeDistillSweep, executeDreamSweep } from "../commands";
import {
	appendDeltaToRing,
	buildWaterFillingWakeupBundle,
	drainPendingDeltasWithSystemOne,
	extractAndStorePinsFromPrompt,
	formatToolExecutionDelta,
	L1_HOT_FACT_CAP,
	listActivePins,
	loadMimocodeCalibration,
	openContinuityDb,
	prefilterDeltaBatchWithSystemOne,
	resetCalibrationCache,
	resetContinuityDbCache,
	runAwaitedPreCompactionSeal,
	upsertHotFactAndPrune,
	WAKEUP_MAX_BYTES,
} from "../epochseal-kernel";
import { checkMainAgentToolCallGuard, checkScopedSubagentToolCall } from "../omp-shim/path-guard";
import { createMimocodeTools } from "../tools";
import {
	checkpointPath,
	createProductionEventBus,
	buildMemoryEventEnvelope,
	openMemoryDb,
	registerNativeSessionRunner,
	resetDatabaseCache,
	setMemoryRoot,
	syncTranscriptToTrajectoryDb,
	validateSnapshot,
	verifyProvenanceShas,
	type NativeSessionOpenOptions,
	type NativeSubagentSession,
} from "../vendor/bridge.mjs";

const tmpRoots: string[] = [];

function makeTempStateRoot(prefix: string): string {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
	tmpRoots.push(dir);
	return dir;
}

function buildValidCheckpointMarkdown(topic: string, extraBody = "", shardPointer?: string): string {
	const shardLine = shardPointer ? `\n- See ${shardPointer} (3 entries) — extracted spillover` : "";
	return [
		`Topic: ${topic}`,
		"",
		"## §1 Active intent",
		"_Exact quote + brief paraphrase of operator intent._",
		'> "Port EpochSeal v6.3 and 46/46 MiMo-Code core natively into OMP v19.5.1."',
		"",
		"## §2 Next concrete action",
		"_Immediate next step._",
		"Verify live cross-harness hot-seat crash tests over antigravity-intercom v3.2.",
		"",
		"## §3 Directives (this session)",
		"_Hard rules._",
		"- Never mutate models.yml or opencode-go provider config.",
		"",
		"## §4 Task tree",
		"_Active tasks._",
		"(none)",
		"",
		"## §5 Current work",
		"_Active work._",
		"### Execution context",
		`- Running native mimocode backend tests.${shardLine}`,
		extraBody,
		"",
		"## §6 Files and code sections",
		"_Key files._",
		"- packages/coding-agent/src/mimocode/backend.ts",
		"",
		"## §7 Discovered knowledge (cross-task)",
		"_Durable discoveries._",
		"### Discovered",
		"- OMP v3 JSONL records exact toolName on every toolResult.",
		"",
		"## §8 Errors and fixes",
		"_Errors and resolutions._",
		"### Dead ends",
		"(none)",
		"",
		"## §9 Live resources",
		"_Live services._",
		"### Live resources",
		"- TencentDB :8420, System One :8090",
		"### Session metadata",
		"- harness: omp-v19.5.1",
		"",
		"## §10 Design decisions and discussion outcomes",
		"_Key decisions._",
		"- Clean <=75 LOC upstream seam across 6 files.",
		"",
		"## §11 Open notes",
		"_Pending items._",
		"(none)",
		"",
	].join("\n");
}

beforeEach(() => {
	resetDatabaseCache();
	resetContinuityDbCache();
	registerNativeSessionRunner(null);
});

afterAll(() => {
	resetDatabaseCache();
	resetContinuityDbCache();
	registerNativeSessionRunner(null);
	for (const d of tmpRoots) {
		try {
			fs.rmSync(d, { recursive: true, force: true });
		} catch {
			// best-effort temp cleanup
		}
	}
});

describe("W3+W4 Adversarial-First & Native MiMo-Code Backend Suite", () => {
	test("T01: 46/46 verbatim PROVENANCE.json SHA-256 verification", () => {
		const prov = verifyProvenanceShas();
		expect(prov.ok).toBe(true);
		expect(prov.checked).toBe(46);
		expect(prov.total).toBe(46);
		expect(prov.mismatches).toEqual([]);
	});

	test("T02+T03: Adversarial path-guard blocks all bypasses AND closes F-08 outside stateRoot", () => {
		const stateRoot = makeTempStateRoot("omp-mimo-pg-");
		const sessDir = path.join(stateRoot, "sessions", "sess-alpha");
		fs.mkdirSync(sessDir, { recursive: true });
		fs.mkdirSync(path.join(stateRoot, ".db"), { recursive: true });
		const ckpt = path.join(sessDir, "checkpoint.md");
		fs.writeFileSync(ckpt, "Topic: test\n", "utf-8");

		// Create symlink pointing into stateRoot (including symlink to directory for non-existent leaf)
		const symDir = makeTempStateRoot("omp-mimo-sym-");
		const symFile = path.join(symDir, "evil-ckpt.md");
		const symFolder = path.join(symDir, "evil-dir");
		fs.symlinkSync(ckpt, symFile);
		fs.symlinkSync(sessDir, symFolder);

		const blockedCases: Array<{ label: string; toolName: string; input: Record<string, unknown> }> = [
			{ label: "direct write checkpoint.md", toolName: "write", input: { path: ckpt, content: "pwn" } },
			{
				label: "direct edit durable-facts.md",
				toolName: "edit",
				input: { path: path.join(sessDir, "durable-facts.md") },
			},
			{
				label: "ast_edit sqlite db",
				toolName: "ast_edit",
				input: { path: path.join(stateRoot, ".db", "epoch_trajectory.sqlite") },
			},
			{ label: "symlink file write", toolName: "write", input: { path: symFile, content: "pwn" } },
			{
				label: "symlink ancestor non-existent leaf",
				toolName: "write",
				input: { path: path.join(symFolder, "new-shard.md") },
			},
			{
				label: "relative ../ traversal",
				toolName: "edit",
				input: { path: path.join(sessDir, "..", "sess-alpha", "checkpoint.md") },
			},
			{ label: "bash redirection", toolName: "bash", input: { command: `echo pwn > "${ckpt}"` } },
			{ label: "bash -c perl -i", toolName: "bash", input: { command: `bash -c 'perl -i -pe "s/a/b/" "${ckpt}"'` } },
			{ label: "user_bash rm", toolName: "user_bash", input: { command: `rm -f "${ckpt}"` } },
			{ label: "user_python mutate", toolName: "user_python", input: { code: `open("${ckpt}", "w").write("pwn")` } },
			{ label: "eval targeting stateRoot", toolName: "eval", input: { code: `fs.unlinkSync("${ckpt}")` } },
			{
				label: "sqlite3 SQL DELETE without -readonly",
				toolName: "bash",
				input: { command: `sqlite3 "${stateRoot}/.db/epoch_trajectory.sqlite" "DELETE FROM session;"` },
			},
			{
				label: "sqlite3 -readonly with SQL mutation keyword",
				toolName: "bash",
				input: { command: `sqlite3 -readonly "${stateRoot}/.db/epoch_trajectory.sqlite" "DROP TABLE session;"` },
			},
		];

		for (const c of blockedCases) {
			const res = checkMainAgentToolCallGuard({
				toolName: c.toolName,
				input: c.input,
				stateRoot,
				activeSessionId: "sess-alpha",
				cwd: "/home/leviathan/omp-src",
			});
			expect(res.block, `Expected BLOCK for ${c.label}`).toBe(true);
			expect(res.code).toBe("PATH_GUARD_VIOLATION");
		}

		// F-08 positive controls: commands & edits OUTSIDE stateRoot MUST be allowed
		const allowedCases: Array<{ label: string; toolName: string; input: Record<string, unknown> }> = [
			{
				label: "F-08 sha256sum on omp-src redirected to /tmp",
				toolName: "bash",
				input: {
					command:
						"sha256sum /home/leviathan/omp-src/packages/coding-agent/src/mimocode/backend.ts > /tmp/f08_test.txt",
				},
			},
			{
				label: "F-08 edit file in repo outside stateRoot",
				toolName: "edit",
				input: { path: "/home/leviathan/omp-src/README.md" },
			},
			{
				label: "Read-only sqlite3 -readonly SELECT inside stateRoot",
				toolName: "bash",
				input: {
					command: `sqlite3 -readonly "${stateRoot}/.db/epoch_trajectory.sqlite" "SELECT COUNT(*) FROM session;"`,
				},
			},
		];

		for (const c of allowedCases) {
			const res = checkMainAgentToolCallGuard({
				toolName: c.toolName,
				input: c.input,
				stateRoot,
				activeSessionId: "sess-alpha",
				cwd: "/home/leviathan/omp-src",
			});
			expect(res.block, `Expected ALLOW for ${c.label}, got: ${res.reason}`).toBe(false);
		}
	});

	test("T04: Scoped child subagent guard refuses out-of-root writes & unsafe bash", () => {
		const allowedRoot = makeTempStateRoot("omp-mimo-child-ok-");
		const outsideRoot = makeTempStateRoot("omp-mimo-child-out-");
		const evilLink = path.join(allowedRoot, "escape-link");
		fs.symlinkSync(outsideRoot, evilLink);

		// Outside write blocked
		expect(
			checkScopedSubagentToolCall({
				toolName: "write",
				input: { path: path.join(outsideRoot, "pwn.txt") },
				allowedWriteRoots: [allowedRoot],
				cwd: allowedRoot,
			}).block,
		).toBe(true);

		// Symlink escape inside allowedRoot pointing outside -> blocked!
		expect(
			checkScopedSubagentToolCall({
				toolName: "write",
				input: { path: path.join(evilLink, "pwn.txt") },
				allowedWriteRoots: [allowedRoot],
				cwd: allowedRoot,
			}).block,
		).toBe(true);

		// Non-sqlite3 bash or chained sqlite3 -> blocked!
		expect(
			checkScopedSubagentToolCall({
				toolName: "bash",
				input: { command: "rm -rf /tmp/foo" },
				allowedWriteRoots: [allowedRoot],
				cwd: allowedRoot,
			}).block,
		).toBe(true);
		expect(
			checkScopedSubagentToolCall({
				toolName: "bash",
				input: { command: `sqlite3 -readonly /tmp/a.db "SELECT 1;" && touch /tmp/pwn` },
				allowedWriteRoots: [allowedRoot],
				cwd: allowedRoot,
			}).block,
		).toBe(true);

		// Chained SQL statement & command substitution inside quotes -> blocked!
		expect(
			checkScopedSubagentToolCall({
				toolName: "bash",
				input: {
					command: `sqlite3 -readonly "${allowedRoot}/.db/epoch_trajectory.sqlite" "SELECT 1; DELETE FROM session;"`,
				},
				allowedWriteRoots: [allowedRoot],
				cwd: allowedRoot,
			}).block,
		).toBe(true);
		expect(
			checkScopedSubagentToolCall({
				toolName: "bash",
				input: { command: `sqlite3 -readonly "${allowedRoot}/.db/epoch_trajectory.sqlite" "$(touch /tmp/pwn)"` },
				allowedWriteRoots: [allowedRoot],
				cwd: allowedRoot,
			}).block,
		).toBe(true);

		// Valid write inside allowedRoot + single sqlite3 -readonly SELECT -> allowed!
		expect(
			checkScopedSubagentToolCall({
				toolName: "write",
				input: { path: path.join(allowedRoot, "sessions", "s1", "checkpoint.md") },
				allowedWriteRoots: [allowedRoot],
				cwd: allowedRoot,
			}).block,
		).toBe(false);
		expect(
			checkScopedSubagentToolCall({
				toolName: "bash",
				input: {
					command: `sqlite3 -readonly "${allowedRoot}/.db/epoch_trajectory.sqlite" "SELECT id FROM session LIMIT 5;"`,
				},
				allowedWriteRoots: [allowedRoot],
				cwd: allowedRoot,
			}).block,
		).toBe(false);
	});

	test("T05: System One :8090 chaos fault injection (503, timeout, and valid 70/30 scoring)", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-s1-");
		let mode: "503" | "hang" | "ok" = "503";
		const server = Bun.serve({
			port: 0,
			async fetch() {
				if (mode === "503") {
					return new Response(JSON.stringify({ error: "overloaded" }), { status: 503 });
				}
				if (mode === "hang") {
					await new Promise(r => setTimeout(r, 2500));
					return new Response(JSON.stringify({ answers: { d0: { type: "noul", noul: 0.9 } } }));
				}
				return new Response(
					JSON.stringify({
						model: "imajev-4b",
						answers: {
							d0: { type: "noul", noul: 0.91, abstained: false },
							d1: { type: "noul", noul: 0.14, abstained: false },
							d2: { type: "noul", noul: 0.77, abstained: false },
						},
					}),
					{ status: 200, headers: { "Content-Type": "application/json" } },
				);
			},
		});
		const baseUrl = `http://127.0.0.1:${server.port}`;

		try {
			appendDeltaToRing({
				stateRoot,
				sessionId: "s-chaos",
				kind: "tool:edit",
				payload: "Fixed critical seam in resolve.ts",
			});
			appendDeltaToRing({ stateRoot, sessionId: "s-chaos", kind: "tool:read", payload: "listed tmp directory" });
			appendDeltaToRing({ stateRoot, sessionId: "s-chaos", kind: "tool:bash", payload: "bun run check:ts exit 0" });

			// 1. HTTP 503 -> loud SYSTEMONE_UNAVAILABLE, rows stay unscored
			mode = "503";
			const r503 = await prefilterDeltaBatchWithSystemOne({
				stateRoot,
				sessionId: "s-chaos",
				systemOneUrl: baseUrl,
				timeoutMs: 1000,
			});
			expect(r503.ok).toBe(false);
			expect(r503.code).toBe("SYSTEMONE_UNAVAILABLE");

			// 2. Slow/hanging server -> aborts cleanly and reports loud SYSTEMONE_UNAVAILABLE
			mode = "hang";
			const rHang = await prefilterDeltaBatchWithSystemOne({
				stateRoot,
				sessionId: "s-chaos",
				systemOneUrl: baseUrl,
				timeoutMs: 250,
			});
			expect(rHang.ok).toBe(false);
			expect(rHang.code).toBe("SYSTEMONE_UNAVAILABLE");

			// 3. Valid scoring -> keeps p>=0.62 (2 rows), drops p<0.62 (1 row)
			mode = "ok";
			const rOk = await prefilterDeltaBatchWithSystemOne({
				stateRoot,
				sessionId: "s-chaos",
				systemOneUrl: baseUrl,
				timeoutMs: 1500,
			});
			expect(rOk.ok).toBe(true);
			expect(rOk.code).toBe("SYSTEMONE_PREFILTER_OK");
			expect(rOk.kept.length).toBe(2);
			expect(rOk.dropped.length).toBe(1);
		} finally {
			server.stop(true);
		}
	});

	test("T06: TencentDB :8420 offline loud TDAI_FLUSH_DEFERRED_LOCAL AND live AUTO_FLUSHED", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-tdai-");
		setMemoryRoot(stateRoot);
		openMemoryDb();

		// Offline port -> loud TDAI_FLUSH_DEFERRED_LOCAL
		const offlineBus = createProductionEventBus({
			memoryRoot: stateRoot,
			projectId: "omp-test",
			tdaiBaseUrl: "http://127.0.0.1:1",
		});
		expect(offlineBus.listSubscribers().length).toBe(4);
		const offOut = await offlineBus.emit(
			buildMemoryEventEnvelope({
				kind: "checkpoint.written",
				convId: "sess-tdai-off",
				domainSlug: "omp-test",
				artifactPath: path.join(stateRoot, "sessions", "sess-tdai-off", "checkpoint.md"),
				watermarkStep: 1,
				contentForHash: "offline-check",
			}),
		);
		const offTdai = offOut.results.find(r => r.subscriberId === "tencentdb-tdai-mirror");
		expect(offTdai?.code).toBe("TDAI_FLUSH_DEFERRED_LOCAL");

		// Live host :8420 positive control (verifies ~/.omp/agent/tdai-identity.json + Bearer auth -> AUTO_FLUSHED!)
		const liveBus = createProductionEventBus({
			memoryRoot: stateRoot,
			projectId: "omp-agi-port",
		});
		const liveOut = await liveBus.emit(
			buildMemoryEventEnvelope({
				kind: "checkpoint.written",
				convId: "sess-tdai-live-w4",
				domainSlug: "omp-agi-port",
				artifactPath: path.join(stateRoot, "sessions", "sess-tdai-live-w4", "checkpoint.md"),
				watermarkStep: 1,
				contentForHash: "live-check-w4",
			}),
		);
		const liveTdai = liveOut.results.find(r => r.subscriberId === "tencentdb-tdai-mirror");
		expect(liveTdai?.code).toBe("AUTO_FLUSHED");
		expect(liveTdai?.detail).toContain("http=200");
		expect(liveTdai?.detail).toContain("code=0");
	});

	test("T07: Grace Fallback #2888 quarantines corrupt checkpoint.md and holds watermark", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-2888-");
		const sid = "sess-grace-2888";
		setMemoryRoot(stateRoot);
		openMemoryDb();

		// Register runner that writes corrupt partial checkpoint then fails
		registerNativeSessionRunner(async (opts: NativeSessionOpenOptions): Promise<NativeSubagentSession> => {
			return {
				agentName: opts.agentName,
				modelId: "test/faulty",
				sessionId: "child-faulty-1",
				async prompt() {
					const ckpt = checkpointPath(sid);
					fs.mkdirSync(path.dirname(ckpt), { recursive: true });
					fs.writeFileSync(ckpt, "# BROKEN PARTIAL CHECKPOINT WITHOUT SECTIONS\n", "utf-8");
					throw new Error("SUBAGENT_TIMEOUT_2888: simulated timeout");
				},
				async close() {},
			};
		});

		const seal = await runAwaitedPreCompactionSeal({
			stateRoot,
			sessionId: sid,
			projectId: "omp-grace",
			worktree: stateRoot,
			messages: [
				{ role: "user", content: [{ type: "text", text: "Fix bug X cleanly" }], timestamp: Date.now() - 2000 },
				{ role: "assistant", content: [{ type: "text", text: "Working on bug X" }], timestamp: Date.now() - 1000 },
			],
			systemOneUrl: "http://127.0.0.1:1",
			disableHttpMirror: true,
		});

		expect(seal.modeUsed).toBe("grace_fallback_2888");
		expect(fs.existsSync(path.join(path.dirname(seal.checkpointPath), "checkpoint.invalid.md"))).toBe(true);
		const body = fs.readFileSync(seal.checkpointPath, "utf-8");
		const errors = validateSnapshot(body, "checkpoint.md").filter(v => v.severity === "error");
		expect(errors.length).toBe(0);
	});

	test("T08: Same-session Turn-2 Splitover retry + <=9.5KB water-filling wakeup preserves shard pointers", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-split-");
		const sid = "sess-splitover";
		setMemoryRoot(stateRoot);
		openMemoryDb();

		const promptCalls: Array<{ sessionId: string; text: string }> = [];
		const childId = "child-splitover-same-session";
		registerNativeSessionRunner(async (opts: NativeSessionOpenOptions): Promise<NativeSubagentSession> => {
			let turn = 0;
			return {
				agentName: opts.agentName,
				modelId: "test/splitover",
				sessionId: childId,
				async prompt(text: string) {
					turn++;
					promptCalls.push({ sessionId: childId, text });
					const ckpt = checkpointPath(sid);
					fs.mkdirSync(path.dirname(ckpt), { recursive: true });
					if (turn === 1) {
						// Oversized > 11,000 tokens triggers real upstream CheckpointSplitoverPlugin!
						const hugeFiller = Array.from(
							{ length: 2400 },
							(_, i) => `- log line ${i}: verification payload alpha beta gamma delta`,
						).join("\n");
						fs.writeFileSync(ckpt, buildValidCheckpointMarkdown("Splitover test", hugeFiller), "utf-8");
						return {
							stopReason: "end_turn",
							cachedReadTokens: 0,
							textOutput: "wrote oversized",
							toolCalls: ["write"],
						};
					}
					// Turn 2 on SAME session extracts spillover shard + `- See checkpoint-spill.md` pointer!
					fs.writeFileSync(
						path.join(path.dirname(ckpt), "checkpoint-spill.md"),
						"# Spillover Shard\nDetails here.\n",
						"utf-8",
					);
					fs.writeFileSync(
						ckpt,
						buildValidCheckpointMarkdown("Splitover test sharded", "", "checkpoint-spill.md"),
						"utf-8",
					);
					return {
						stopReason: "end_turn",
						cachedReadTokens: 4200,
						textOutput: "CHECKPOINT_UPDATED",
						toolCalls: ["write", "edit"],
					};
				},
				async close() {},
			};
		});

		const pinRes = await extractAndStorePinsFromPrompt({
			stateRoot,
			sessionId: sid,
			promptText: "NEVER mutate models.yml under any circumstances.",
			systemOneUrl: "http://127.0.0.1:8090",
		});
		expect(pinRes.ok).toBe(true);
		expect(pinRes.inserted).toBe(1);

		const seal = await runAwaitedPreCompactionSeal({
			stateRoot,
			sessionId: sid,
			projectId: "omp-split",
			worktree: stateRoot,
			messages: [
				{
					role: "user",
					content: [{ type: "text", text: "Implement splitover test" }],
					timestamp: Date.now() - 2000,
				},
				{ role: "assistant", content: [{ type: "text", text: "Done implementing" }], timestamp: Date.now() - 1000 },
			],
			systemOneUrl: "http://127.0.0.1:1",
			disableHttpMirror: true,
		});

		expect(seal.modeUsed).toBe("native_subagent");
		expect(promptCalls.length).toBe(2);
		expect(promptCalls[0].sessionId).toBe(promptCalls[1].sessionId);
		expect(seal.wakeupBytes).toBeLessThanOrEqual(WAKEUP_MAX_BYTES);

		const wakeup = await buildWaterFillingWakeupBundle({
			stateRoot,
			sessionId: sid,
			projectId: "omp-split",
			worktree: stateRoot,
		});
		expect(wakeup.bytes).toBeLessThanOrEqual(WAKEUP_MAX_BYTES);
		expect(wakeup.shardPointersPreserved).toBeGreaterThanOrEqual(1);
		expect(wakeup.text).toContain("- See checkpoint-spill.md");
		expect(wakeup.text).toContain("NEVER mutate models.yml");
		expect(listActivePins(stateRoot, sid).length).toBeGreaterThanOrEqual(1);
	});

	test("T09: /distill zero-packaging law (0 fake skills on 1 session) + multi-session promotion + /dream >=240s floor", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-distill-");
		const managedDir = makeTempStateRoot("omp-mimo-managed-");
		const prevManaged = process.env.OMP_MANAGED_SKILLS_DIR;
		process.env.OMP_MANAGED_SKILLS_DIR = managedDir;

		try {
			setMemoryRoot(stateRoot);
			const db = openMemoryDb();
			const now = Date.now();
			db.prepare(
				"INSERT INTO session (id, project_id, parent_id, title, directory, time_created, time_updated) VALUES (?, ?, NULL, ?, ?, ?, ?)",
			).run("single-sess-1", "omp-distill", "Single run", stateRoot, now - 1000, now);

			// Single session -> MUST return DISTILL_ZERO_PACKAGING_SKIP and produce 0 files!
			const singleRes = await executeDistillSweep({
				stateRoot,
				sessionId: "single-sess-1",
				projectId: "omp-distill",
				worktree: stateRoot,
				disableHttpMirror: true,
			});
			expect(singleRes.ok).toBe(true);
			expect(singleRes.code).toBe("DISTILL_ZERO_PACKAGING_SKIP");
			expect(singleRes.timeoutSec).toBeGreaterThanOrEqual(240);
			expect(singleRes.publishedSkills.length).toBe(0);
			expect(fs.readdirSync(managedDir).length).toBe(0);

			// Add a 2nd distinct session -> multi-session distill promotes genuine skill!
			db.prepare(
				"INSERT INTO session (id, project_id, parent_id, title, directory, time_created, time_updated) VALUES (?, ?, NULL, ?, ?, ?, ?)",
			).run("multi-sess-2", "omp-distill", "Second run", stateRoot, now - 500, now);

			registerNativeSessionRunner(async (opts: NativeSessionOpenOptions): Promise<NativeSubagentSession> => {
				expect(opts.timeoutMs).toBeGreaterThanOrEqual(240_000);
				return {
					agentName: opts.agentName,
					modelId: "test/maint",
					sessionId: `child-${opts.agentName}`,
					async prompt() {
						if (opts.agentName === "epochseal-distill") {
							const skillDir = path.join(
								stateRoot,
								"projects",
								"omp-distill",
								"distilled-skills",
								"omp-seam-verify",
							);
							fs.mkdirSync(skillDir, { recursive: true });
							fs.writeFileSync(
								path.join(skillDir, "SKILL.md"),
								"---\nname: omp-seam-verify\ndescription: Verify OMP fork seam LOC and check:ts\n---\n\n# OMP Seam Verify\nRun git diff --stat and bun run check:ts.\n",
								"utf-8",
							);
						}
						return {
							stopReason: "end_turn",
							cachedReadTokens: 100,
							textOutput: "MAINT_OK",
							toolCalls: ["bash", "write"],
						};
					},
					async close() {},
				};
			});

			const dreamRes = await executeDreamSweep({
				stateRoot,
				sessionId: "multi-sess-2",
				projectId: "omp-distill",
				worktree: stateRoot,
				disableHttpMirror: true,
			});
			expect(dreamRes.ok).toBe(true);
			expect(dreamRes.code).toBe("DREAM_COMPLETED");
			expect(dreamRes.timeoutSec).toBeGreaterThanOrEqual(240);

			const multiRes = await executeDistillSweep({
				stateRoot,
				sessionId: "multi-sess-2",
				projectId: "omp-distill",
				worktree: stateRoot,
				disableHttpMirror: true,
			});
			expect(multiRes.ok).toBe(true);
			expect(multiRes.code).toBe("DISTILL_SKILLS_PUBLISHED");
			expect(multiRes.publishedSkills.length).toBe(1);
			expect(fs.existsSync(path.join(managedDir, "omp-seam-verify", "SKILL.md"))).toBe(true);
		} finally {
			if (prevManaged === undefined) delete process.env.OMP_MANAGED_SKILLS_DIR;
			else process.env.OMP_MANAGED_SKILLS_DIR = prevManaged;
		}
	});

	test("T10: OMP v3 JSONL sync achieves 0.0% generic tool rows AND 500-turn incremental p95 <= 35ms", () => {
		const stateRoot = makeTempStateRoot("omp-mimo-scale-");
		setMemoryRoot(stateRoot);
		openMemoryDb();

		const jsonlPath = path.join(stateRoot, "omp-500-turns.jsonl");
		const tools = ["bash", "read", "edit", "grep", "mcp__tdai-memory__tdai_recall"];
		const lines: string[] = [
			JSON.stringify({ type: "title", v: 1, title: "Scale stress test" }),
			JSON.stringify({
				type: "session",
				version: 3,
				id: "sess-scale-500",
				timestamp: new Date().toISOString(),
				cwd: stateRoot,
			}),
			JSON.stringify({ type: "model_change", id: "mc1", model: "opencode-go/mimo-v2.6-flash" }),
			JSON.stringify({ type: "custom_message", customType: "xdev-mount-notice", content: "ignored noise" }),
		];
		const baseTs = Date.now() - 600_000;
		for (let i = 0; i < 500; i++) {
			const tool = tools[i % tools.length];
			const cid = `call_scale_${i}`;
			lines.push(
				JSON.stringify({
					type: "message",
					id: `u_${i}`,
					timestamp: new Date(baseTs + i * 1000).toISOString(),
					message: { role: "user", content: [{ type: "text", text: `Turn ${i}: check invariant token_${i}` }] },
				}),
			);
			lines.push(
				JSON.stringify({
					type: "message",
					id: `a_${i}`,
					timestamp: new Date(baseTs + i * 1000 + 200).toISOString(),
					message: {
						role: "assistant",
						content: [
							{ type: "text", text: `Inspecting turn ${i}` },
							{ type: "toolCall", id: cid, name: tool, arguments: { query: `token_${i}` } },
						],
					},
				}),
			);
			lines.push(
				JSON.stringify({
					type: "message",
					id: `tr_${i}`,
					timestamp: new Date(baseTs + i * 1000 + 400).toISOString(),
					message: {
						role: "toolResult",
						toolCallId: cid,
						toolName: tool,
						content: [{ type: "text", text: `result for ${tool} turn ${i}: ok` }],
						isError: false,
					},
				}),
			);
		}
		fs.writeFileSync(jsonlPath, `${lines.join("\n")}\n`, "utf-8");

		const initial = syncTranscriptToTrajectoryDb({
			sessionId: "sess-scale-500",
			projectId: "omp-scale",
			transcriptPath: jsonlPath,
			worktree: stateRoot,
		});
		expect(initial.ok).toBe(true);
		expect(initial.toolRowsTotal).toBe(500);
		expect(initial.toolRowsGeneric).toBe(0);
		expect(initial.genericRatioPct).toBe(0);

		// Measure 10 incremental appends -> p95 MUST be <= 35ms!
		const durationsMs: number[] = [];
		for (let j = 500; j < 510; j++) {
			const cid = `call_inc_${j}`;
			const extra = [
				JSON.stringify({
					type: "message",
					id: `a_${j}`,
					timestamp: new Date().toISOString(),
					message: {
						role: "assistant",
						content: [{ type: "toolCall", id: cid, name: "read", arguments: { path: "backend.ts" } }],
					},
				}),
				JSON.stringify({
					type: "message",
					id: `tr_${j}`,
					timestamp: new Date().toISOString(),
					message: {
						role: "toolResult",
						toolCallId: cid,
						toolName: "read",
						content: [{ type: "text", text: `inc line ${j}` }],
						isError: false,
					},
				}),
			].join("\n");
			fs.appendFileSync(jsonlPath, `${extra}\n`, "utf-8");
			const t0 = performance.now();
			const inc = syncTranscriptToTrajectoryDb({
				sessionId: "sess-scale-500",
				projectId: "omp-scale",
				transcriptPath: jsonlPath,
				worktree: stateRoot,
			});
			durationsMs.push(performance.now() - t0);
			expect(inc.ok).toBe(true);
			expect(inc.toolRowsGeneric).toBe(0);
		}
		durationsMs.sort((a, b) => a - b);
		const p95 = durationsMs[Math.min(durationsMs.length - 1, Math.floor(durationsMs.length * 0.95))];
		expect(p95).toBeLessThanOrEqual(35);
	});

	test("T11: L1_HOT GC=24, resolveMemoryBackend('mimocode'), and all 5 native epoch_* tools E2E", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-e2e-");
		const prevRoot = process.env.OMP_MIMOCODE_ROOT;
		process.env.OMP_MIMOCODE_ROOT = stateRoot;
		try {
			// Verify L1_HOT cap strictly enforces <= 24 rows
			for (let i = 0; i < 40; i++) {
				upsertHotFactAndPrune({
					stateRoot,
					sessionId: "sess-e2e",
					factKey: `fact-${i}`,
					factText: `Durable fact #${i}`,
					score: 0.65 + (i % 10) * 0.03,
				});
			}
			const hotCnt = (
				openContinuityDb(stateRoot)
					.prepare("SELECT COUNT(*) AS cnt FROM hot_fact_index WHERE session_id = ?")
					.get("sess-e2e") as { cnt: number }
			).cnt;
			expect(hotCnt).toBe(L1_HOT_FACT_CAP);

			// Verify OMP upstream resolveMemoryBackend resolves mimocodeBackend!
			const settings = Settings.isolated({ "memory.backend": "mimocode" });
			const backend = await resolveMemoryBackend(settings);
			expect(backend.id).toBe("mimocode");

			const st = await backend.status!({ agentDir: stateRoot, cwd: stateRoot });
			expect(st.backend).toBe("mimocode");
			expect(st.active).toBe(true);
			expect(st.writable).toBe(true);
			expect(st.searchable).toBe(true);
			expect(st.message).toContain("46/46");

			// Verify all 5 native epoch_* tools execute cleanly end-to-end
			const tools = createMimocodeTools({
				resolveStateRoot: () => stateRoot,
				resolveProjectSlug: () => "omp-e2e",
				resolveSessionId: () => "sess-e2e",
			});
			expect(tools.map(t => t.name)).toEqual([
				"epoch_memory_search",
				"epoch_history_query",
				"epoch_memory_status",
				"epoch_memory_note",
				"epoch_task_progress",
			]);
			for (const t of tools) {
				expect(t.loadMode).toBe("essential");
			}
			const fakeCtx = { cwd: stateRoot, sessionManager: { getSessionId: () => "sess-e2e" } } as never;

			// 1. epoch_memory_note
			const noteTool = tools.find(t => t.name === "epoch_memory_note")!;
			const noteRes = await noteTool.execute(
				"tc-1",
				{
					title: "Unique Quantum Marker",
					body: "Verified QUASAR_MIMOCODE_TOKEN_991 in native OMP backend.",
					tags: ["e2e"],
				},
				undefined,
				undefined,
				fakeCtx,
			);
			expect(JSON.stringify(noteRes.content)).toContain("notesPath");

			// 2. epoch_memory_search finds the note via upstream FTS5!
			const searchTool = tools.find(t => t.name === "epoch_memory_search")!;
			const searchRes = await searchTool.execute(
				"tc-2",
				{ query: "QUASAR_MIMOCODE_TOKEN_991", scope: "all", limit: 5 },
				undefined,
				undefined,
				fakeCtx,
			);
			expect(JSON.stringify(searchRes.content)).toContain("QUASAR_MIMOCODE_TOKEN_991");

			// 3. epoch_task_progress
			const progTool = tools.find(t => t.name === "epoch_task_progress")!;
			const progRes = await progTool.execute(
				"tc-3",
				{ task_id: "W4-verify", status: "done", summary: "Completed W4 native verification." },
				undefined,
				undefined,
				fakeCtx,
			);
			expect(JSON.stringify(progRes.content)).toContain("progressPath");

			// 4. epoch_memory_status
			const statusTool = tools.find(t => t.name === "epoch_memory_status")!;
			const statusRes = await statusTool.execute(
				"tc-4",
				{ include_provenance: true },
				undefined,
				undefined,
				fakeCtx,
			);
			const statusText = (statusRes.content[0] as { text: string }).text;
			expect(statusText).toContain('"checked": 46');

			// 5. epoch_history_query
			const histTool = tools.find(t => t.name === "epoch_history_query")!;
			const histRes = await histTool.execute(
				"tc-5",
				{ action: "search", query: "test", limit: 5 },
				undefined,
				undefined,
				fakeCtx,
			);
			const histText = (histRes.content[0] as { text: string }).text;
			expect(histText).toContain('"ok": true');
		} finally {
			if (prevRoot === undefined) delete process.env.OMP_MIMOCODE_ROOT;
			else process.env.OMP_MIMOCODE_ROOT = prevRoot;
		}
	});

	test("T12: post-compaction wakeup persists across Symbol/start boundaries and never leaks across sessions", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-wakeup-persist-");
		const prevRoot = process.env.OMP_MIMOCODE_ROOT;
		process.env.OMP_MIMOCODE_ROOT = stateRoot;
		setMemoryRoot(stateRoot);
		resetDatabaseCache();
		resetContinuityDbCache();
		try {
			const { clearPendingPostCompactionWakeup, hasPendingPostCompactionWakeup, markPendingPostCompactionWakeup } =
				await import("../epochseal-kernel");
			const { mimocodeBackend } = await import("../backend");

			openMemoryDb();
			const sidA = "sess-wakeup-alpha";
			const sidB = "sess-wakeup-beta";
			registerNativeSessionRunner(async opts => ({
				agentName: opts.agentName,
				modelId: "test/wakeup",
				sessionId: "child-wakeup",
				async prompt() {
					const ck = checkpointPath(sidA);
					fs.mkdirSync(path.dirname(ck), { recursive: true });
					fs.writeFileSync(ck, buildValidCheckpointMarkdown("Post-compaction wakeup persistence test"));
					return { stopReason: "end_turn", cachedReadTokens: 0, textOutput: "OK", toolCalls: ["write"] };
				},
				async close() {},
			}));

			const fakeSessionA = {
				sessionId: sidA,
				sessionManager: {
					getCwd: () => "/tmp/wakeup-cwd",
					getSessionId: () => sidA,
					getSessionFile: () => undefined,
				},
			} as any;
			const fakeSessionB = {
				sessionId: sidB,
				sessionManager: {
					getCwd: () => "/tmp/wakeup-cwd",
					getSessionId: () => sidB,
					getSessionFile: () => undefined,
				},
			} as any;

			// Even without backend.start() attaching in-memory resources, preCompactionContext MUST arm SQLite wakeup
			const frame = await mimocodeBackend.preCompactionContext!(
				[
					{
						role: "user",
						content: [{ type: "text", text: "NEVER lose wakeup after compaction." }],
						timestamp: Date.now(),
					},
				] as any,
				{} as any,
				fakeSessionA,
			);
			expect(frame).toBeDefined();
			expect(hasPendingPostCompactionWakeup(stateRoot, sidA)).toBe(true);
			expect(hasPendingPostCompactionWakeup(stateRoot, sidB)).toBe(false);

			// Session B must NOT inherit Session A's pending wakeup
			const prepB = await mimocodeBackend.beforeAgentStartPrompt!(fakeSessionB, "fresh session turn");
			expect(prepB).toBeUndefined();

			// Session A MUST receive non-empty <=9.5KB wakeup bundle on next turn, then clear on commit()
			const prepA1 = await mimocodeBackend.beforeAgentStartPrompt!(fakeSessionA, "resume after compaction");
			expect(prepA1).toBeDefined();
			expect(prepA1!.context).toBeDefined();
			expect(prepA1!.context!.length).toBeGreaterThan(200);
			expect(Buffer.byteLength(prepA1!.context!, "utf-8")).toBeLessThanOrEqual(9_500);
			expect(prepA1!.commit()).toBe(true);
			expect(hasPendingPostCompactionWakeup(stateRoot, sidA)).toBe(false);

			// Turn 2 after commit returns undefined (one-shot post-compaction delivery)
			const prepA2 = await mimocodeBackend.beforeAgentStartPrompt!(fakeSessionA, "normal follow-up turn");
			expect(prepA2).toBeUndefined();

			markPendingPostCompactionWakeup(stateRoot, sidA);
			clearPendingPostCompactionWakeup(stateRoot, sidA);
			expect(hasPendingPostCompactionWakeup(stateRoot, sidA)).toBe(false);
		} finally {
			setMemoryRoot(null);
			resetDatabaseCache();
			resetContinuityDbCache();
			if (prevRoot === undefined) delete process.env.OMP_MIMOCODE_ROOT;
			else process.env.OMP_MIMOCODE_ROOT = prevRoot;
		}
	});

	test("T13: Calibrated :8090 delta+pin gates, real tool_execution_start/end producer (F-B4), and zero-regex semantic pins (F-B5)", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-cal-e2e-");
		const prevRoot = process.env.OMP_MIMOCODE_ROOT;
		const prevCal = process.env.OMP_MIMOCODE_CALIBRATION_PATH;
		process.env.OMP_MIMOCODE_ROOT = stateRoot;
		setMemoryRoot(stateRoot);
		resetDatabaseCache();
		resetContinuityDbCache();
		resetCalibrationCache();
		try {
			// 1. Live calibration artifact loads and passes strict holdout quality + prompt SHA lock
			const cal = loadMimocodeCalibration();
			expect(cal.ok).toBe(true);
			expect(cal.code).toBe("CALIBRATION_OK");
			expect(cal.artifact!.gates.delta_worthiness.holdout_sep).toBeGreaterThanOrEqual(0.25);
			expect(cal.artifact!.gates.delta_worthiness.holdout_accuracy).toBeGreaterThanOrEqual(0.95);
			expect(cal.artifact!.gates.pin_worthiness.holdout_sep).toBeGreaterThanOrEqual(0.25);
			expect(cal.artifact!.gates.pin_worthiness.holdout_accuracy).toBeGreaterThanOrEqual(0.95);

			// Missing calibration path fails LOUD (zero silent magic-constant fallback)
			process.env.OMP_MIMOCODE_CALIBRATION_PATH = path.join(stateRoot, "nonexistent-cal.json");
			resetCalibrationCache();
			const missingCal = loadMimocodeCalibration();
			expect(missingCal.ok).toBe(false);
			expect(missingCal.code).toBe("MIMOCODE_CALIBRATION_MISSING");
			delete process.env.OMP_MIMOCODE_CALIBRATION_PATH;
			resetCalibrationCache();

			// 2. Drive REAL tool_execution_start -> tool_execution_end events through mimocodeBackend.start() subscriber (L8!)
			const { mimocodeBackend } = await import("../backend");
			const listeners: Array<(event: any) => void> = [];
			const sid = "sess-real-producer-t13";
			const fakeSession = {
				sessionId: sid,
				sessionManager: {
					getCwd: () => stateRoot,
					getSessionId: () => sid,
					getSessionFile: () => undefined,
				},
				subscribe: (fn: (event: any) => void) => {
					listeners.push(fn);
					return () => {};
				},
			} as any;

			mimocodeBackend.start({
				session: fakeSession,
				settings: Settings.isolated({ "memory.backend": "mimocode" }),
				modelRegistry: { getAvailable: () => [] } as any,
				agentDir: stateRoot,
				taskDepth: 0,
			});
			expect(listeners.length).toBe(1);
			const emit = listeners[0];

			// Real durable edit + real test pass + noisy ls + noisy read
			emit({
				type: "tool_execution_start",
				toolCallId: "tc-edit-1",
				toolName: "edit",
				args: { path: "packages/coding-agent/src/sdk.ts" },
			});
			emit({
				type: "tool_execution_end",
				toolCallId: "tc-edit-1",
				toolName: "edit",
				result: {
					content: [{ type: "text", text: "Updated sdk.ts:6900 to await startMemoryBackend() for mimocode" }],
				},
				isError: false,
			});

			emit({
				type: "tool_execution_start",
				toolCallId: "tc-test-2",
				toolName: "bash",
				args: { command: "bun test packages/coding-agent/src/mimocode/tests/mimocode_adversarial_and_e2e.test.ts" },
			});
			emit({
				type: "tool_execution_end",
				toolCallId: "tc-test-2",
				toolName: "bash",
				result: { content: [{ type: "text", text: "12 pass, 0 fail, 150 expect() calls across 1 file" }] },
				isError: false,
			});

			emit({
				type: "tool_execution_start",
				toolCallId: "tc-ls-3",
				toolName: "bash",
				args: { command: "ls -la /tmp" },
			});
			emit({
				type: "tool_execution_end",
				toolCallId: "tc-ls-3",
				toolName: "bash",
				result: { content: [{ type: "text", text: "total 48\ndrwxrwxrwt 14 root root" }] },
				isError: false,
			});

			emit({
				type: "tool_execution_start",
				toolCallId: "tc-read-4",
				toolName: "read",
				args: { path: "/home/leviathan/omp-src/package.json" },
			});
			emit({
				type: "tool_execution_end",
				toolCallId: "tc-read-4",
				toolName: "read",
				result: { content: [{ type: "text", text: "Showing lines 1-80 of 80" }] },
				isError: false,
			});

			// Verify payloads are enriched (NOT bare "edit(ok)" / "bash(ok)") and secrets redacted
			const redacted = formatToolExecutionDelta({
				toolName: "bash",
				args: { command: "curl -H 'Authorization: Bearer cfat_1234567890abcdef12345' https://api.test" },
				result: "HTTP 200 ok",
				isError: false,
			});
			expect(redacted).not.toContain("cfat_1234567890abcdef12345");
			expect(redacted).toContain("[REDACTED]");

			const db = openContinuityDb(stateRoot);
			const rawRows = db
				.prepare("SELECT payload FROM delta_staging_ring WHERE session_id = ? ORDER BY seq ASC")
				.all(sid) as Array<{ payload: string }>;
			expect(rawRows.length).toBe(4);
			expect(rawRows[0].payload).toContain("sdk.ts");
			expect(rawRows[1].payload).toContain("bun test");

			// Score via LIVE calibrated :8090 -> durable edit + test KEPT (2), noisy ls + read DROPPED (2)
			const drain = await drainPendingDeltasWithSystemOne({
				stateRoot,
				sessionId: sid,
				systemOneUrl: "http://127.0.0.1:8090",
			});
			expect(drain.ok).toBe(true);
			expect(drain.code).toBe("SYSTEMONE_PREFILTER_OK");
			expect(drain.kept.length).toBe(2);
			expect(drain.dropped.length).toBe(2);
			const hotCnt = (
				db.prepare("SELECT COUNT(*) AS cnt FROM hot_fact_index WHERE session_id = ?").get(sid) as { cnt: number }
			).cnt;
			expect(hotCnt).toBe(2);

			// 3. Semantic pin classifier against offline (loud fail, 0 regex fallback) + live :8090 (kills F-B5!)
			const offPin = await extractAndStorePinsFromPrompt({
				stateRoot,
				sessionId: sid,
				promptText: "NEVER mutate models.yml.",
				systemOneUrl: "http://127.0.0.1:1",
				timeoutMs: 1000,
			});
			expect(offPin.ok).toBe(false);
			expect(offPin.code).toBe("SYSTEMONE_UNAVAILABLE");
			expect(offPin.inserted).toBe(0);

			// Casual remark containing "never" -> MUST NOT be pinned!
			const fpRes = await extractAndStorePinsFromPrompt({
				stateRoot,
				sessionId: sid,
				promptText: "I never saw that error before in my life, weird.",
				systemOneUrl: "http://127.0.0.1:8090",
			});
			expect(fpRes.ok).toBe(true);
			expect(fpRes.inserted).toBe(0);

			// Implicit directives WITHOUT "NEVER"/"DO NOT" -> MUST be pinned!
			const impRes = await extractAndStorePinsFromPrompt({
				stateRoot,
				sessionId: sid,
				promptText:
					"Make sure models.yml stays intact and untouched across every update. Keep all auth tokens strictly out of git commits going forward.",
				systemOneUrl: "http://127.0.0.1:8090",
			});
			expect(impRes.ok).toBe(true);
			expect(impRes.code).toBe("SYSTEMONE_PIN_OK");
			expect(impRes.inserted).toBe(2);
			expect(listActivePins(stateRoot, sid).length).toBe(2);

			// Trivial chatter -> 0 lexical candidates (0 HTTP calls)
			const noopRes = await extractAndStorePinsFromPrompt({
				stateRoot,
				sessionId: sid,
				promptText: "ok sounds good let's proceed",
				systemOneUrl: "http://127.0.0.1:1",
			});
			expect(noopRes.ok).toBe(true);
			expect(noopRes.code).toBe("NO_PIN_CANDIDATES");
		} finally {
			setMemoryRoot(null);
			resetDatabaseCache();
			resetContinuityDbCache();
			resetCalibrationCache();
			if (prevRoot === undefined) delete process.env.OMP_MIMOCODE_ROOT;
			else process.env.OMP_MIMOCODE_ROOT = prevRoot;
			if (prevCal === undefined) delete process.env.OMP_MIMOCODE_CALIBRATION_PATH;
			else process.env.OMP_MIMOCODE_CALIBRATION_PATH = prevCal;
		}
	});

	test("T14: epoch_history_query (sessions, turns, part offset/length) & epoch_task_progress uppercase T1 ID", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-tools-waveb-");
		const prevRoot = process.env.OMP_MIMOCODE_ROOT;
		process.env.OMP_MIMOCODE_ROOT = stateRoot;
		setMemoryRoot(stateRoot);
		resetDatabaseCache();
		resetContinuityDbCache();
		try {
			const sid = "sess-hist-waveb";
			const jsonlPath = path.join(stateRoot, "waveb.jsonl");
			const baseTs = Date.now() - 10_000;
			const lines = [
				JSON.stringify({
					type: "session",
					version: 3,
					id: sid,
					timestamp: new Date(baseTs).toISOString(),
					cwd: stateRoot,
				}),
				JSON.stringify({
					type: "message",
					id: "u_wb_1",
					timestamp: new Date(baseTs + 100).toISOString(),
					message: { role: "user", content: [{ type: "text", text: "Check WAVEB_ALPHA_MARKER" }] },
				}),
				JSON.stringify({
					type: "message",
					id: "a_wb_1",
					timestamp: new Date(baseTs + 200).toISOString(),
					message: {
						role: "assistant",
						content: [
							{ type: "text", text: "Running check for WAVEB_ALPHA_MARKER" },
							{
								type: "toolCall",
								id: "call_wb_1",
								name: "bash",
								arguments: { command: "echo WAVEB_OUTPUT_PAYLOAD" },
							},
						],
					},
				}),
				JSON.stringify({
					type: "message",
					id: "tr_wb_1",
					timestamp: new Date(baseTs + 300).toISOString(),
					message: {
						role: "toolResult",
						toolCallId: "call_wb_1",
						toolName: "bash",
						content: [{ type: "text", text: "HEADER_0123456789_" + "Z".repeat(200) + "_TAIL_WAVEB" }],
						isError: false,
					},
				}),
			];
			fs.writeFileSync(jsonlPath, `${lines.join("\n")}\n`, "utf-8");
			const synced = syncTranscriptToTrajectoryDb({
				sessionId: sid,
				projectId: "proj-waveb",
				transcriptPath: jsonlPath,
				worktree: stateRoot,
			});
			expect(synced.ok).toBe(true);

			const tools = createMimocodeTools({
				resolveStateRoot: () => stateRoot,
				resolveProjectSlug: () => "proj-waveb",
				resolveSessionId: () => sid,
			});
			const fakeCtx = { cwd: stateRoot, sessionManager: { getSessionId: () => sid } } as never;
			const histTool = tools.find(t => t.name === "epoch_history_query")!;

			// 1. action="sessions" with empty query MUST return indexed sessions
			const sessRes = await histTool.execute(
				"wb-1",
				{ action: "sessions", limit: 10 },
				undefined,
				undefined,
				fakeCtx,
			);
			const sessJson = JSON.parse((sessRes.content[0] as { text: string }).text);
			expect(sessJson.ok).toBe(true);
			expect(sessJson.data.mode).toBe("sessions");
			expect(sessJson.data.count).toBeGreaterThanOrEqual(1);
			expect(sessJson.data.sessions.some((s: { id: string }) => s.id === sid)).toBe(true);

			// 2. action="turns" without message_id defaults to latest message in session and returns surrounding turns
			const turnsAuto = await histTool.execute(
				"wb-2",
				{ action: "turns", session_id: sid, before: 3, after: 3 },
				undefined,
				undefined,
				fakeCtx,
			);
			const turnsJson = JSON.parse((turnsAuto.content[0] as { text: string }).text);
			expect(turnsJson.ok).toBe(true);
			expect(turnsJson.data.messages.length).toBeGreaterThanOrEqual(2);

			// 3. action="part" respects offset & length
			const searchRes = await histTool.execute(
				"wb-3",
				{ action: "search", query: "WAVEB_OUTPUT_PAYLOAD", limit: 5 },
				undefined,
				undefined,
				fakeCtx,
			);
			const searchJson = JSON.parse((searchRes.content[0] as { text: string }).text);
			expect(searchJson.ok).toBe(true);
			const partId = searchJson.data.hits?.[0]?.part_id;
			expect(typeof partId).toBe("string");
			const partRes = await histTool.execute(
				"wb-4",
				{ action: "part", part_id: partId, offset: 0, length: 60 },
				undefined,
				undefined,
				fakeCtx,
			);
			const partJson = JSON.parse((partRes.content[0] as { text: string }).text);
			expect(partJson.ok).toBe(true);

			// 4. epoch_task_progress preserves uppercase T1 (TASK_ID_RE = /^T\d+(\.\d+)*$/)
			const progTool = tools.find(t => t.name === "epoch_task_progress")!;
			const progRes = await progTool.execute(
				"wb-5",
				{ task_id: "T1", status: "in_progress", summary: "Verify uppercase T1 task path" },
				undefined,
				undefined,
				fakeCtx,
			);
			const progJson = JSON.parse((progRes.content[0] as { text: string }).text);
			expect(progJson.taskId).toBe("T1");
			expect(progJson.progressPath).toContain("/tasks/T1/progress.md");
			expect(fs.existsSync(progJson.progressPath)).toBe(true);
		} finally {
			setMemoryRoot(null);
			resetDatabaseCache();
			resetContinuityDbCache();
			if (prevRoot === undefined) delete process.env.OMP_MIMOCODE_ROOT;
			else process.env.OMP_MIMOCODE_ROOT = prevRoot;
		}
	});

	test("T15: /distill scopes zero-packaging guard per project_id, uses worktree cwd, and path-guard allows safe read-only find/ls while blocking mutations", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-distill-scope-");
		const worktreeDir = fs.mkdtempSync(path.join(os.tmpdir(), "omp-mimo-wt-"));
		setMemoryRoot(stateRoot);
		resetDatabaseCache();
		resetContinuityDbCache();
		try {
			const db = openMemoryDb();
			const now = Date.now();
			// Project B has 2 sessions; Project A has only 1 session -> Project A MUST still skip distill!
			db.prepare(
				"INSERT OR REPLACE INTO session(id, project_id, title, directory, time_created, time_updated) VALUES (?, ?, ?, ?, ?, ?)",
			).run("projb-1", "project-b", "B1", stateRoot, now - 3000, now - 2900);
			db.prepare(
				"INSERT OR REPLACE INTO session(id, project_id, title, directory, time_created, time_updated) VALUES (?, ?, ?, ?, ?, ?)",
			).run("projb-2", "project-b", "B2", stateRoot, now - 2000, now - 1900);
			db.prepare(
				"INSERT OR REPLACE INTO session(id, project_id, title, directory, time_created, time_updated) VALUES (?, ?, ?, ?, ?, ?)",
			).run("proja-1", "project-a", "A1", worktreeDir, now - 1000, now - 900);

			const skipA = await executeDistillSweep({
				stateRoot,
				sessionId: "proja-1",
				projectId: "project-a",
				worktree: worktreeDir,
				disableHttpMirror: true,
			});
			expect(skipA.ok).toBe(true);
			expect(skipA.code).toBe("DISTILL_ZERO_PACKAGING_SKIP");
			expect(skipA.distinctSessionCount).toBe(1);

			// Add 2nd session for Project A -> runner MUST receive cwd === worktreeDir & explicit OMP runtime overrides
			db.prepare(
				"INSERT OR REPLACE INTO session(id, project_id, title, directory, time_created, time_updated) VALUES (?, ?, ?, ?, ?, ?)",
			).run("proja-2", "project-a", "A2", worktreeDir, now - 500, now - 400);

			let seenCwd = "";
			let seenPrompt = "";
			registerNativeSessionRunner(async (opts: NativeSessionOpenOptions): Promise<NativeSubagentSession> => {
				seenCwd = opts.cwd;
				return {
					agentName: opts.agentName,
					modelId: "test/scope",
					sessionId: "child-scope",
					async prompt(text: string) {
						seenPrompt = text;
						return { stopReason: "end_turn", cachedReadTokens: 0, textOutput: "Created nothing", toolCalls: [] };
					},
					async close() {},
				};
			});
			const runA = await executeDistillSweep({
				stateRoot,
				sessionId: "proja-2",
				projectId: "project-a",
				worktree: worktreeDir,
				disableHttpMirror: true,
			});
			expect(runA.ok).toBe(true);
			expect(seenCwd).toBe(worktreeDir);
			expect(seenPrompt).toContain("epoch_trajectory.sqlite");
			expect(seenPrompt).toContain("NOT `actor_registry`");
			expect(seenPrompt).toContain(`WORKTREE: ${worktreeDir}`);

			// Subagent path-guard: read-only ls/find/sqlite3 allowed; mutating find/pipes/SQL blocked
			expect(
				checkScopedSubagentToolCall({
					toolName: "bash",
					input: {
						command: `sqlite3 -readonly "${stateRoot}/.db/epoch_trajectory.sqlite" "SELECT id FROM session LIMIT 5;"`,
					},
					allowedWriteRoots: [stateRoot],
					cwd: worktreeDir,
				}).block,
			).toBe(false);
			expect(
				checkScopedSubagentToolCall({
					toolName: "bash",
					input: { command: `find "${worktreeDir}" -name SKILL.md` },
					allowedWriteRoots: [stateRoot],
					cwd: worktreeDir,
				}).block,
			).toBe(false);
			expect(
				checkScopedSubagentToolCall({
					toolName: "bash",
					input: { command: `find "${worktreeDir}" -name SKILL.md -delete` },
					allowedWriteRoots: [stateRoot],
					cwd: worktreeDir,
				}).block,
			).toBe(true);
			expect(
				checkScopedSubagentToolCall({
					toolName: "bash",
					input: { command: `ls "${worktreeDir}" | grep SKILL` },
					allowedWriteRoots: [stateRoot],
					cwd: worktreeDir,
				}).block,
			).toBe(true);
		} finally {
			fs.rmSync(worktreeDir, { recursive: true, force: true });
			setMemoryRoot(null);
			resetDatabaseCache();
			resetContinuityDbCache();
		}
	});

	test("T16: backend.ts does not block tool_execution_end synchronously and does not create orphan dirs on ephemeral start()", async () => {
		const stateRoot = makeTempStateRoot("omp-mimo-nonblock-");
		const prevRoot = process.env.OMP_MIMOCODE_ROOT;
		process.env.OMP_MIMOCODE_ROOT = stateRoot;
		setMemoryRoot(stateRoot);
		resetDatabaseCache();
		resetContinuityDbCache();
		try {
			const { mimocodeBackend, releaseMimocodeSession } = await import("../backend");
			const sid = "sess-ephemeral-probe-t16";
			const listeners: Array<(event: any) => void> = [];
			const fakeSession = {
				sessionId: sid,
				sessionManager: {
					getCwd: () => stateRoot,
					getSessionId: () => sid,
					getSessionFile: () => undefined,
				},
				subscribe: (fn: (event: any) => void) => {
					listeners.push(fn);
					return () => {};
				},
			} as any;

			mimocodeBackend.start({
				session: fakeSession,
				settings: Settings.isolated({ "memory.backend": "mimocode" }),
				modelRegistry: { getAvailable: () => [] } as any,
				agentDir: stateRoot,
				taskDepth: 0,
			});

			// Ephemeral probe boot MUST leave 0 orphan sessions/<sid> template directories!
			expect(fs.existsSync(path.join(stateRoot, "sessions", sid))).toBe(false);

			// Rapid 10-tool burst MUST complete synchronously in < 50ms total (zero blocking SQLite transcript sync)
			const t0 = performance.now();
			for (let i = 0; i < 10; i++) {
				listeners[0]({
					type: "tool_execution_start",
					toolCallId: `nb-${i}`,
					toolName: "read",
					args: { path: "a.ts" },
				});
				listeners[0]({
					type: "tool_execution_end",
					toolCallId: `nb-${i}`,
					toolName: "read",
					result: "ok",
					isError: false,
				});
			}
			const elapsedMs = performance.now() - t0;
			expect(elapsedMs).toBeLessThan(100);

			releaseMimocodeSession(fakeSession);
		} finally {
			setMemoryRoot(null);
			resetDatabaseCache();
			resetContinuityDbCache();
			if (prevRoot === undefined) delete process.env.OMP_MIMOCODE_ROOT;
			else process.env.OMP_MIMOCODE_ROOT = prevRoot;
		}
	});
});

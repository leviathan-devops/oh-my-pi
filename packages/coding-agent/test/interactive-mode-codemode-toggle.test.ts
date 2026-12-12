/**
 * Contracts: /codemode mode toggle on InteractiveMode. Entering codemode physically
 * removes the direct loop/mutation tools (edit/write/bash/task/…) from the active
 * set while keeping the programmatic surface (eval, read, todo, …); exiting
 * restores the exact pre-codemode toolset. `/codemode on|off` are idempotent
 * set operations, NOT toggles — the bare form toggles.
 *
 * Regression context: the first shipped build forgot `allowArgs: true` on the
 * command registration, so `/codemode on` never matched and fell through as
 * literal prompt text. These tests pin the argument shapes a user actually types.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "bun:test";
import { type } from "@oh-my-pi/omptype";
import { Agent, type AgentTool } from "@oh-my-pi/pi-agent-core";
import { Settings } from "@oh-my-pi/pi-coding-agent/config/settings";
import { InteractiveMode } from "@oh-my-pi/pi-coding-agent/modes/interactive-mode";
import { AgentSession } from "@oh-my-pi/pi-coding-agent/session/agent-session";
import type { AgentSessionConfig } from "@oh-my-pi/pi-coding-agent/session/agent-session-types";
import { SessionManager } from "@oh-my-pi/pi-coding-agent/session/session-manager";
import { isCodemodeBlockedToolName } from "@oh-my-pi/pi-coding-agent/session/session-tools";
import { VIBE_TOOL_NAMES } from "@oh-my-pi/pi-coding-agent/tools/vibe";
import { EventBus } from "@oh-my-pi/pi-coding-agent/utils/event-bus";
import { VibeSessionRegistry } from "@oh-my-pi/pi-coding-agent/vibe/runtime";
import { createModeTerminal } from "./helpers/mode-terminal";
import { useModeHarness } from "./helpers/tcodingagen19";

function stubTool(name: string): AgentTool {
	return {
		name,
		label: name,
		description: `${name} tool`,
		parameters: type({ value: "string" }),
		strict: true,
		async execute() {
			return { content: [{ type: "text", text: `${name} executed` }] };
		},
	};
}

const ALL_TOOLS = ["read", "eval", "todo", "edit", "write", "bash", "task"];
const CODEMODE_KEPT = ["eval", "read", "todo"];

const toolConfig = (tools: string[]): Partial<AgentSessionConfig> => ({
	toolRegistry: new Map(tools.map(name => [name, stubTool(name)])),
	builtInToolNames: tools,
	createVibeTools: () => VIBE_TOOL_NAMES.map(stubTool),
});

interface Fixture {
	session: AgentSession;
	mode: InteractiveMode;
}

describe("InteractiveMode codemode toggle", () => {
	const fixtures: Fixture[] = [];
	const h = useModeHarness({
		eventBus: true,
		sessionManager: dir => SessionManager.create(dir, dir),
		agent: {},
		session: () => toolConfig(ALL_TOOLS),
	});

	beforeEach(() => {
		VibeSessionRegistry.resetGlobalForTests();
		vi.spyOn(h.modelRegistry, "getApiKey").mockResolvedValue("test-key");
	});

	afterEach(async () => {
		while (fixtures.length > 0) await close(fixtures[0]!);
		VibeSessionRegistry.resetGlobalForTests();
	});

	function openMode(tools: string[] = ALL_TOOLS): Fixture {
		const session = new AgentSession({
			agent: new Agent({ initialState: { model: h.model, systemPrompt: ["Test"], tools: [], messages: [] } }),
			sessionManager: SessionManager.create(h.dir, h.dir),
			settings: Settings.isolated(),
			modelRegistry: h.modelRegistry,
			...toolConfig(tools),
		});
		const frame = createModeTerminal().frame;
		const mode = new InteractiveMode(session, "test", undefined, undefined, undefined, new EventBus(), frame);
		const fixture = { session, mode };
		fixtures.push(fixture);
		return fixture;
	}

	async function close(fixture: Fixture): Promise<void> {
		fixtures.splice(fixtures.indexOf(fixture), 1);
		fixture.mode.stop();
		await fixture.session.dispose();
	}

	it("'/codemode on' removes blocked tools, keeps the programmatic surface, and 'off' restores exactly", async () => {
		const { session, mode } = openMode();
		await session.setActiveToolsByName(ALL_TOOLS);
		expect(session.getActiveToolNames().toSorted()).toEqual([...ALL_TOOLS].toSorted());

		await mode.handleCodemodeModeCommand("on");
		expect(mode.codemodeModeEnabled).toBe(true);
		expect(session.getActiveToolNames().toSorted()).toEqual([...CODEMODE_KEPT].toSorted());

		await mode.handleCodemodeModeCommand("off");
		expect(mode.codemodeModeEnabled).toBe(false);
		expect(session.getActiveToolNames().toSorted()).toEqual([...ALL_TOOLS].toSorted());
	});

	it("repeated 'on' is idempotent (not a toggle) and 'off' while off is a no-op", async () => {
		const { session, mode } = openMode();
		await session.setActiveToolsByName(ALL_TOOLS);

		await mode.handleCodemodeModeCommand("off");
		expect(mode.codemodeModeEnabled).toBe(false);
		expect(session.getActiveToolNames().toSorted()).toEqual([...ALL_TOOLS].toSorted());

		await mode.handleCodemodeModeCommand("on");
		await mode.handleCodemodeModeCommand("on");
		expect(mode.codemodeModeEnabled).toBe(true);
		expect(session.getActiveToolNames().toSorted()).toEqual([...CODEMODE_KEPT].toSorted());
	});

	it("bare /codemode toggles on then off, restoring the exact previous set", async () => {
		const { session, mode } = openMode();
		await session.setActiveToolsByName(ALL_TOOLS);

		await mode.handleCodemodeModeCommand();
		expect(mode.codemodeModeEnabled).toBe(true);
		expect(session.getActiveToolNames().toSorted()).toEqual([...CODEMODE_KEPT].toSorted());

		await mode.handleCodemodeModeCommand();
		expect(mode.codemodeModeEnabled).toBe(false);
		expect(session.getActiveToolNames().toSorted()).toEqual([...ALL_TOOLS].toSorted());
	});

	it("refuses to enter while vibe mode is active (toolset unchanged)", async () => {
		const { session, mode } = openMode();
		await session.setActiveToolsByName(ALL_TOOLS);

		await mode.handleVibeModeCommand();
		expect(mode.vibeModeEnabled).toBe(true);
		const vibeTools = session.getActiveToolNames().toSorted();

		await mode.handleCodemodeModeCommand("on");
		expect(mode.codemodeModeEnabled).toBe(false);
		expect(session.getActiveToolNames().toSorted()).toEqual(vibeTools);

		await mode.handleVibeModeCommand();
		expect(mode.vibeModeEnabled).toBe(false);
	});

	it("isCodemodeBlockedToolName classifies exact, substring, and kept names", () => {
		for (const blocked of ["edit", "write", "bash", "task", "wait", "lsp", "memory", "computer", "container-testing"])
			expect(isCodemodeBlockedToolName(blocked)).toBe(true);
		for (const blocked of ["intercom_send", "jarvis_dc_send", "mcp__computer_use_computer", "mcp__serena_find_symbol"])
			expect(isCodemodeBlockedToolName(blocked)).toBe(true);
		for (const kept of ["read", "eval", "todo", "grep", "glob", "find", "ripwire", "jev", "spec-audit", "web_search", "ask", "mcp__psychoscript-runtime__psycho_run"])
			expect(isCodemodeBlockedToolName(kept)).toBe(false);
	});
});

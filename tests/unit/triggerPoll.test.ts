import { beforeEach, describe, expect, mock, test } from "bun:test";
import type { INode, INodeExecutionData } from "n8n-workflow";
import { TickTickTrigger } from "../../nodes/TickTick/TickTickTrigger.node";
import { ENDPOINTS } from "../../nodes/TickTick/helpers/constants";

interface ApiCall {
	method: string;
	endpoint: string;
	qs?: Record<string, unknown>;
}

interface PollMockOptions {
	authentication?:
		| "tickTickTokenApi"
		| "tickTickOAuth2Api"
		| "tickTickSessionApi";
	parameters?: Record<string, unknown>;
	mode?: "manual" | "trigger";
	staticData?: Record<string, unknown>;
	apiResponses?: Record<string, unknown>;
}

function createPollContext(options: PollMockOptions = {}) {
	const {
		authentication = "tickTickTokenApi",
		parameters = {},
		mode = "trigger",
		staticData = {},
		apiResponses = {},
	} = options;

	const calls: ApiCall[] = [];
	const node: INode = {
		id: "trigger-test",
		name: "TickTick Trigger",
		type: "n8n-nodes-ticktick.tickTickTrigger",
		typeVersion: 1,
		position: [0, 0],
		parameters: {},
	};

	const handle = (
		method: string,
		url: string,
		returnFullResponse?: boolean,
		qs?: Record<string, unknown>,
	): unknown => {
		const endpoint = url
			.replace(/^https:\/\/api\.ticktick\.com\/api\/v2/, "")
			.replace(/^https:\/\/api\.ticktick\.com/, "");

		if (endpoint.startsWith("/user/signon")) {
			const body = {
				token: "mock-session-token",
				inboxId: "inbox",
				userId: "mock-user",
			};
			return returnFullResponse
				? { body, headers: { "set-cookie": ["t=mock-session-token; Path=/"] } }
				: body;
		}

		calls.push({ method, endpoint, ...(qs !== undefined ? { qs } : {}) });
		const key = Object.keys(apiResponses).find((k) => endpoint.startsWith(k));
		return key ? apiResponses[key] : {};
	};

	const ctx = {
		getNode: mock(() => node),
		getMode: mock(() => mode),
		getNodeParameter: mock((name: string, fallback?: unknown) => {
			if (name === "authentication") return authentication;
			const v = parameters[name];
			return v !== undefined ? v : fallback;
		}),
		getWorkflowStaticData: mock(() => staticData),
		getCredentials: mock(async () => ({
			username: "test@example.com",
			password: "test",
		})),
		helpers: {
			httpRequest: mock(
				async (req: {
					method: string;
					url: string;
					returnFullResponse?: boolean;
					qs?: Record<string, unknown>;
				}) => handle(req.method, req.url, req.returnFullResponse, req.qs),
			),
			httpRequestWithAuthentication: mock(
				async (_cred: string, req: { method: string; url: string }) =>
					handle(req.method, req.url),
			),
			returnJsonArray: mock((items: unknown[]): INodeExecutionData[] =>
				(items as Record<string, unknown>[]).map((json) => ({ json }))
			),
		},
		_calls: calls,
	};

	return ctx;
}

const trigger = new TickTickTrigger();

describe("TickTickTrigger.poll", () => {
	describe("first poll baseline", () => {
		test("returns null and writes lastCreatedTime when no prior state", async () => {
			const staticData: Record<string, unknown> = {};
			const ctx = createPollContext({
				authentication: "tickTickSessionApi",
				parameters: { event: "taskCreated", options: {} },
				staticData,
				apiResponses: {
					[ENDPOINTS.SYNC]: {
						syncTaskBean: {
							update: [
								{ id: "t1", projectId: "p1", createdTime: "2026-04-20T10:00:00.000+0000" },
								{ id: "t2", projectId: "p1", createdTime: "2026-04-21T10:00:00.000+0000" },
							],
							add: [],
						},
					},
				},
			});

			const result = await trigger.poll.call(ctx as never);

			expect(result).toBeNull();
			expect(staticData.lastCreatedTime).toBe("2026-04-21T10:00:00.000+0000");
		});
	});

	describe("subsequent polls", () => {
		test("emits only tasks newer than lastCreatedTime", async () => {
			const staticData: Record<string, unknown> = {
				lastCreatedTime: "2026-04-20T12:00:00.000+0000",
			};
			const ctx = createPollContext({
				authentication: "tickTickSessionApi",
				parameters: { event: "taskCreated", options: {} },
				staticData,
				apiResponses: {
					[ENDPOINTS.SYNC]: {
						syncTaskBean: {
							update: [
								{ id: "old", projectId: "p1", createdTime: "2026-04-20T10:00:00.000+0000" },
								{ id: "new1", projectId: "p1", createdTime: "2026-04-20T15:00:00.000+0000" },
								{ id: "new2", projectId: "p1", createdTime: "2026-04-21T09:00:00.000+0000" },
							],
							add: [],
						},
					},
				},
			});

			const result = await trigger.poll.call(ctx as never);

			expect(result).not.toBeNull();
			const emitted = result![0].map((i) => i.json.id);
			expect(emitted).toEqual(["new1", "new2"]);
			expect(staticData.lastCreatedTime).toBe("2026-04-21T09:00:00.000+0000");
		});

		test("returns null when no new tasks", async () => {
			const staticData: Record<string, unknown> = {
				lastCreatedTime: "2026-04-25T00:00:00.000+0000",
			};
			const ctx = createPollContext({
				authentication: "tickTickSessionApi",
				parameters: { event: "taskCreated", options: {} },
				staticData,
				apiResponses: {
					[ENDPOINTS.SYNC]: {
						syncTaskBean: {
							update: [
								{ id: "old", projectId: "p1", createdTime: "2026-04-20T10:00:00.000+0000" },
							],
							add: [],
						},
					},
				},
			});

			const result = await trigger.poll.call(ctx as never);
			expect(result).toBeNull();
		});
	});

	describe("flood protection", () => {
		test("caps emission at 500 oldest, advances watermark to last emitted", async () => {
			const baseMs = Date.parse("2026-05-01T00:00:00.000Z");
			const formatTs = (offsetSeconds: number) => {
				const iso = new Date(baseMs + offsetSeconds * 1000).toISOString();
				// Match the +0000 suffix shape used elsewhere in these tests
				return iso.replace("Z", "+0000");
			};
			const tasks = Array.from({ length: 600 }, (_, i) => ({
				id: `t${i}`,
				projectId: "p1",
				createdTime: formatTs(i),
			}));

			const staticData: Record<string, unknown> = {
				lastCreatedTime: "2026-04-30T00:00:00.000+0000",
			};
			const ctx = createPollContext({
				authentication: "tickTickSessionApi",
				parameters: { event: "taskCreated", options: {} },
				staticData,
				apiResponses: {
					[ENDPOINTS.SYNC]: {
						syncTaskBean: {
							update: tasks,
							add: [],
						},
					},
				},
			});

			const result = await trigger.poll.call(ctx as never);

			expect(result).not.toBeNull();
			expect(result![0]).toHaveLength(500);
			const ids = result![0].map((i) => i.json.id);
			expect(ids[0]).toBe("t0");
			expect(ids[499]).toBe("t499");
			expect(staticData.lastCreatedTime).toBe(formatTs(499));
		});
	});

	describe("project filter", () => {
		test("excludes tasks from non-selected projects (V2)", async () => {
			const staticData: Record<string, unknown> = {
				lastCreatedTime: "2026-04-20T00:00:00.000+0000",
			};
			const ctx = createPollContext({
				authentication: "tickTickSessionApi",
				parameters: {
					event: "taskCreated",
					options: {
						projectIds: {
							project: [{ value: { mode: "id", value: "p1" } }],
						},
					},
				},
				staticData,
				apiResponses: {
					[ENDPOINTS.SYNC]: {
						syncTaskBean: {
							update: [
								{ id: "keep", projectId: "p1", createdTime: "2026-04-21T10:00:00.000+0000" },
								{ id: "drop", projectId: "p2", createdTime: "2026-04-21T11:00:00.000+0000" },
							],
							add: [],
						},
					},
				},
			});

			const result = await trigger.poll.call(ctx as never);
			expect(result).not.toBeNull();
			const ids = result![0].map((i) => i.json.id);
			expect(ids).toEqual(["keep"]);
		});
	});

	describe("assignee filter", () => {
		test("matches numeric assignee", async () => {
			const staticData: Record<string, unknown> = {
				lastCreatedTime: "2026-04-20T00:00:00.000+0000",
			};
			const ctx = createPollContext({
				authentication: "tickTickSessionApi",
				parameters: {
					event: "taskCreated",
					options: {
						assigneeIds: {
							assignee: [{ value: { mode: "id", value: "12345" } }],
						},
					},
				},
				staticData,
				apiResponses: {
					[ENDPOINTS.SYNC]: {
						syncTaskBean: {
							update: [
								{ id: "match", projectId: "p1", createdTime: "2026-04-21T10:00:00.000+0000", assignee: 12345 },
								{ id: "miss", projectId: "p1", createdTime: "2026-04-21T11:00:00.000+0000", assignee: 99999 },
								{ id: "none", projectId: "p1", createdTime: "2026-04-21T12:00:00.000+0000" },
							],
							add: [],
						},
					},
				},
			});

			const result = await trigger.poll.call(ctx as never);
			expect(result).not.toBeNull();
			const ids = result![0].map((i) => i.json.id);
			expect(ids).toEqual(["match"]);
		});

		test("matches TaskAssignee object shape", async () => {
			const staticData: Record<string, unknown> = {
				lastCreatedTime: "2026-04-20T00:00:00.000+0000",
			};
			const ctx = createPollContext({
				authentication: "tickTickSessionApi",
				parameters: {
					event: "taskCreated",
					options: {
						assigneeIds: {
							assignee: [{ value: { mode: "id", value: "12345" } }],
						},
					},
				},
				staticData,
				apiResponses: {
					[ENDPOINTS.SYNC]: {
						syncTaskBean: {
							update: [
								{
									id: "match",
									projectId: "p1",
									createdTime: "2026-04-21T10:00:00.000+0000",
									assignee: { userId: 12345, displayName: "Alice" },
								},
							],
							add: [],
						},
					},
				},
			});

			const result = await trigger.poll.call(ctx as never);
			expect(result).not.toBeNull();
			expect(result![0]).toHaveLength(1);
			expect(result![0][0].json.id).toBe("match");
		});
	});

	describe("manual mode", () => {
		test("returns single most-recent task and does not write static data", async () => {
			const staticData: Record<string, unknown> = {};
			const ctx = createPollContext({
				authentication: "tickTickSessionApi",
				mode: "manual",
				parameters: { event: "taskCreated", options: {} },
				staticData,
				apiResponses: {
					[ENDPOINTS.SYNC]: {
						syncTaskBean: {
							update: [
								{ id: "older", projectId: "p1", createdTime: "2026-04-20T10:00:00.000+0000" },
								{ id: "newest", projectId: "p1", createdTime: "2026-04-22T10:00:00.000+0000" },
							],
							add: [],
						},
					},
				},
			});

			const result = await trigger.poll.call(ctx as never);
			expect(result).not.toBeNull();
			expect(result![0]).toHaveLength(1);
			expect(result![0][0].json.id).toBe("newest");
			expect(staticData.lastCreatedTime).toBeUndefined();
		});
	});

	describe("V1 auth", () => {
		test("iterates explicitly-selected projects", async () => {
			const staticData: Record<string, unknown> = {
				lastCreatedTime: "2026-04-20T00:00:00.000+0000",
			};
			const ctx = createPollContext({
				authentication: "tickTickTokenApi",
				parameters: {
					event: "taskCreated",
					options: {
						projectIds: {
							project: [
								{ value: { mode: "id", value: "p1" } },
								{ value: { mode: "id", value: "p2" } },
							],
						},
					},
				},
				staticData,
				apiResponses: {
					[ENDPOINTS.OPEN_V1_PROJECT_DATA("p1")]: {
						tasks: [
							{ id: "a", projectId: "p1", createdTime: "2026-04-21T10:00:00.000+0000" },
						],
					},
					[ENDPOINTS.OPEN_V1_PROJECT_DATA("p2")]: {
						tasks: [
							{ id: "b", projectId: "p2", createdTime: "2026-04-22T10:00:00.000+0000" },
						],
					},
				},
			});

			const result = await trigger.poll.call(ctx as never);
			expect(result).not.toBeNull();
			const ids = result![0].map((i) => i.json.id).sort();
			expect(ids).toEqual(["a", "b"]);

			const endpoints = ctx._calls.map((c) => c.endpoint);
			expect(endpoints).toContain(ENDPOINTS.OPEN_V1_PROJECT_DATA("p1"));
			expect(endpoints).toContain(ENDPOINTS.OPEN_V1_PROJECT_DATA("p2"));
		});

		test("lists all projects when none selected", async () => {
			const staticData: Record<string, unknown> = {
				lastCreatedTime: "2026-04-20T00:00:00.000+0000",
			};
			const ctx = createPollContext({
				authentication: "tickTickTokenApi",
				parameters: { event: "taskCreated", options: {} },
				staticData,
				apiResponses: {
					[ENDPOINTS.OPEN_V1_PROJECT_DATA("p1")]: {
						tasks: [
							{ id: "a", projectId: "p1", createdTime: "2026-04-21T10:00:00.000+0000" },
						],
					},
					[ENDPOINTS.OPEN_V1_PROJECT]: [
						{ id: "p1", name: "P1", closed: false },
						{ id: "p2", name: "P2", closed: true },
					],
				},
			});

			const result = await trigger.poll.call(ctx as never);
			expect(result).not.toBeNull();
			const endpoints = ctx._calls.map((c) => c.endpoint);
			expect(endpoints).toContain(ENDPOINTS.OPEN_V1_PROJECT);
			expect(endpoints).toContain(ENDPOINTS.OPEN_V1_PROJECT_DATA("p1"));
			expect(endpoints).not.toContain(ENDPOINTS.OPEN_V1_PROJECT_DATA("p2"));
		});
	});

	describe("taskCompleted", () => {
		describe("authentication guard", () => {
			test("rejects V1 Token auth without calling TickTick API", async () => {
				const ctx = createPollContext({
					authentication: "tickTickTokenApi",
					parameters: { event: "taskCompleted", options: {} },
				});

				await expect(trigger.poll.call(ctx as never)).rejects.toThrow(
					/Email\/Password \(V2 API\)/,
				);
				expect(ctx._calls).toHaveLength(0);
			});

			test("rejects V1 OAuth2 auth without calling TickTick API", async () => {
				const ctx = createPollContext({
					authentication: "tickTickOAuth2Api",
					parameters: { event: "taskCompleted", options: {} },
				});

				await expect(trigger.poll.call(ctx as never)).rejects.toThrow(
					/Email\/Password \(V2 API\)/,
				);
				expect(ctx._calls).toHaveLength(0);
			});
		});

		describe("first poll baseline", () => {
			test("returns null, writes lastCompletedTime and lastCompletedIds, and queries with empty range", async () => {
				const staticData: Record<string, unknown> = {};
				const ctx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "c2",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T10:00:00.000+0000",
							},
							{
								id: "c1",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-20T10:00:00.000+0000",
							},
							{
								id: "c3",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T10:00:00.000+0000",
							},
						],
					},
				});

				const result = await trigger.poll.call(ctx as never);

				expect(result).toBeNull();
				expect(staticData.lastCompletedTime).toBe(
					"2026-04-21T10:00:00.000+0000",
				);
				expect(staticData.lastCompletedIds).toEqual(["c2", "c3"]);
				expect(ctx._calls).toHaveLength(1);
				expect(ctx._calls[0]).toEqual({
					method: "GET",
					endpoint: ENDPOINTS.PROJECT_ALL_COMPLETED,
					qs: { from: "", to: "", limit: 500 },
				});
			});

			test("initializes watermark on empty first poll so the first subsequent completion fires", async () => {
				const staticData: Record<string, unknown> = {};
				const firstCtx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [],
					},
				});

				const firstResult = await trigger.poll.call(firstCtx as never);
				expect(firstResult).toBeNull();
				expect(typeof staticData.lastCompletedTime).toBe("string");
				expect(Number.isNaN(Date.parse(staticData.lastCompletedTime as string))).toBe(false);
				expect(staticData.lastCompletedIds).toEqual([]);

				const futureCompletedTime = new Date(
					Date.parse(staticData.lastCompletedTime as string) + 60_000,
				)
					.toISOString()
					.replace("Z", "+0000");

				const secondCtx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "first-real",
								projectId: "p1",
								status: 2,
								completedTime: futureCompletedTime,
							},
						],
					},
				});

				const secondResult = await trigger.poll.call(secondCtx as never);
				expect(secondResult).not.toBeNull();
				expect(secondResult![0].map((i) => i.json.id)).toEqual(["first-real"]);
				expect(staticData.lastCompletedTime).toBe(futureCompletedTime);
				expect(staticData.lastCompletedIds).toEqual(["first-real"]);
			});
		});

		describe("subsequent polls", () => {
			test("emits only tasks completed after lastCompletedTime and passes UTC date range", async () => {
				const staticData: Record<string, unknown> = {
					lastCompletedTime: "2026-04-20T12:00:00.000+0000",
					lastCompletedIds: ["prev"],
				};
				const ctx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "new2",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T09:00:00.000+0000",
							},
							{
								id: "old",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-20T10:00:00.000+0000",
							},
							{
								id: "prev",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-20T12:00:00.000+0000",
							},
							{
								id: "new1",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-20T15:00:00.000+0000",
							},
						],
					},
				});

				const result = await trigger.poll.call(ctx as never);

				expect(result).not.toBeNull();
				expect(result![0].map((i) => i.json.id)).toEqual(["new1", "new2"]);
				expect(staticData.lastCompletedTime).toBe(
					"2026-04-21T09:00:00.000+0000",
				);
				expect(staticData.lastCompletedIds).toEqual(["new2"]);

				expect(ctx._calls).toHaveLength(1);
				expect(ctx._calls[0].endpoint).toBe(ENDPOINTS.PROJECT_ALL_COMPLETED);
				expect(ctx._calls[0].qs?.from).toBe("2026-04-20 11:59:59");
				expect(ctx._calls[0].qs?.to).toMatch(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/);
				expect(ctx._calls[0].qs?.limit).toBe(500);
			});

			test("returns null when no new completed tasks", async () => {
				const staticData: Record<string, unknown> = {
					lastCompletedTime: "2026-04-25T00:00:00.000+0000",
					lastCompletedIds: ["old"],
				};
				const ctx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "old",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-25T00:00:00.000+0000",
							},
						],
					},
				});

				const result = await trigger.poll.call(ctx as never);
				expect(result).toBeNull();
			});

			test("emits unseen tasks sharing the watermark timestamp without duplicating seen IDs", async () => {
				const staticData: Record<string, unknown> = {
					lastCompletedTime: "2026-04-20T12:00:00.000+0000",
					lastCompletedIds: ["seen-a"],
				};
				const ctx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "seen-a",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-20T12:00:00.000+0000",
							},
							{
								id: "unseen-b",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-20T12:00:00.000+0000",
							},
						],
					},
				});

				const result = await trigger.poll.call(ctx as never);
				expect(result).not.toBeNull();
				expect(result![0].map((i) => i.json.id)).toEqual(["unseen-b"]);
				expect(staticData.lastCompletedTime).toBe(
					"2026-04-20T12:00:00.000+0000",
				);
				expect(staticData.lastCompletedIds).toEqual(["seen-a", "unseen-b"]);
			});

			test("orders timestamps chronologically across mixed timezone offsets", async () => {
				const staticData: Record<string, unknown> = {
					lastCompletedTime: "2026-04-20T10:00:00.000+0000",
					lastCompletedIds: ["at-watermark"],
				};
				const ctx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "earlier-plus2",
								projectId: "p1",
								status: 2,
								// 09:30 UTC (< 10:00 UTC watermark)
								completedTime: "2026-04-20T11:30:00.000+0200",
							},
							{
								id: "at-watermark",
								projectId: "p1",
								status: 2,
								// 10:00 UTC (same instant as watermark, already seen)
								completedTime: "2026-04-20T12:00:00.000+0200",
							},
							{
								id: "later-minus4",
								projectId: "p1",
								status: 2,
								// 10:30 UTC (> 10:00 UTC watermark)
								completedTime: "2026-04-20T06:30:00.000-0400",
							},
						],
					},
				});

				const result = await trigger.poll.call(ctx as never);
				expect(result).not.toBeNull();
				expect(result![0].map((i) => i.json.id)).toEqual(["later-minus4"]);
			});

			test("handles non-array responses and filters invalid or non-completed items", async () => {
				const staticData: Record<string, unknown> = {
					lastCompletedTime: "2026-04-20T00:00:00.000+0000",
					lastCompletedIds: [],
				};

				const nonArrayCtx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: { unexpected: true },
					},
				});
				expect(await trigger.poll.call(nonArrayCtx as never)).toBeNull();

				const mixedCtx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{ id: "no-time", projectId: "p1", status: 2 },
							{
								id: "empty-time",
								projectId: "p1",
								status: 2,
								completedTime: "",
							},
							{
								id: "not-completed",
								projectId: "p1",
								status: 0,
								completedTime: "2026-04-21T10:00:00.000+0000",
							},
							{
								id: "valid",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T11:00:00.000+0000",
							},
						],
					},
				});

				const result = await trigger.poll.call(mixedCtx as never);
				expect(result).not.toBeNull();
				expect(result![0].map((i) => i.json.id)).toEqual(["valid"]);
			});
		});

		describe("flood protection", () => {
			test("caps emission at 500 oldest and drains remainder on next poll including same-ms boundary", async () => {
				const baseMs = Date.parse("2026-05-01T00:00:00.000Z");
				const formatTs = (offsetSeconds: number) =>
					new Date(baseMs + offsetSeconds * 1000)
						.toISOString()
						.replace("Z", "+0000");

				// Make items 499 and 500 share the exact same timestamp to test boundary safety
				const tasks = Array.from({ length: 600 }, (_, i) => ({
					id: `c${String(i).padStart(3, "0")}`,
					projectId: "p1",
					status: 2,
					completedTime: i === 500 ? formatTs(499) : formatTs(i),
				}));

				const staticData: Record<string, unknown> = {
					lastCompletedTime: "2026-04-30T00:00:00.000+0000",
					lastCompletedIds: [],
				};

				const firstCtx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: tasks,
					},
				});

				const firstResult = await trigger.poll.call(firstCtx as never);
				expect(firstResult).not.toBeNull();
				expect(firstResult![0]).toHaveLength(500);
				expect(firstResult![0][0].json.id).toBe("c000");
				expect(firstResult![0][499].json.id).toBe("c499");
				expect(staticData.lastCompletedTime).toBe(formatTs(499));
				expect(staticData.lastCompletedIds).toEqual(["c499"]);

				const secondCtx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: tasks,
					},
				});

				const secondResult = await trigger.poll.call(secondCtx as never);
				expect(secondResult).not.toBeNull();
				expect(secondResult![0]).toHaveLength(100);
				expect(secondResult![0][0].json.id).toBe("c500");
				expect(secondResult![0][99].json.id).toBe("c599");
				expect(staticData.lastCompletedTime).toBe(formatTs(599));
			});
		});

		describe("filters", () => {
			test("excludes completed tasks from non-selected projects", async () => {
				const staticData: Record<string, unknown> = {
					lastCompletedTime: "2026-04-20T00:00:00.000+0000",
					lastCompletedIds: [],
				};
				const ctx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: {
						event: "taskCompleted",
						options: {
							projectIds: {
								project: [{ value: { mode: "id", value: "p1" } }],
							},
						},
					},
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "keep",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T10:00:00.000+0000",
							},
							{
								id: "drop",
								projectId: "p2",
								status: 2,
								completedTime: "2026-04-21T11:00:00.000+0000",
							},
						],
					},
				});

				const result = await trigger.poll.call(ctx as never);
				expect(result).not.toBeNull();
				expect(result![0].map((i) => i.json.id)).toEqual(["keep"]);
			});

			test("matches numeric assignee and TaskAssignee object shape", async () => {
				const staticData: Record<string, unknown> = {
					lastCompletedTime: "2026-04-20T00:00:00.000+0000",
					lastCompletedIds: [],
				};
				const ctx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: {
						event: "taskCompleted",
						options: {
							assigneeIds: {
								assignee: [{ value: { mode: "id", value: "12345" } }],
							},
						},
					},
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "match-num",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T10:00:00.000+0000",
								assignee: 12345,
							},
							{
								id: "match-obj",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T11:00:00.000+0000",
								assignee: { userId: 12345, displayName: "Alice" },
							},
							{
								id: "miss",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T12:00:00.000+0000",
								assignee: 99999,
							},
							{
								id: "none",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T13:00:00.000+0000",
							},
						],
					},
				});

				const result = await trigger.poll.call(ctx as never);
				expect(result).not.toBeNull();
				expect(result![0].map((i) => i.json.id)).toEqual([
					"match-num",
					"match-obj",
				]);
			});
		});

		describe("manual mode", () => {
			test("returns single most-recent completed task without modifying staticData", async () => {
				const staticData: Record<string, unknown> = {
					lastCompletedTime: "2026-04-25T00:00:00.000+0000",
				};
				const ctx = createPollContext({
					authentication: "tickTickSessionApi",
					mode: "manual",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "older",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-20T10:00:00.000+0000",
							},
							{
								id: "newest",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-22T10:00:00.000+0000",
							},
						],
					},
				});

				const result = await trigger.poll.call(ctx as never);
				expect(result).not.toBeNull();
				expect(result![0]).toHaveLength(1);
				expect(result![0][0].json.id).toBe("newest");
				expect(staticData.lastCompletedTime).toBe(
					"2026-04-25T00:00:00.000+0000",
				);
				expect(ctx._calls[0].qs).toEqual({ from: "", to: "", limit: 500 });
			});
		});

		describe("static data isolation", () => {
			test("preserves lastCreatedTime when polling taskCompleted", async () => {
				const staticData: Record<string, unknown> = {
					lastCreatedTime: "2026-04-19T00:00:00.000+0000",
				};
				const ctx = createPollContext({
					authentication: "tickTickSessionApi",
					parameters: { event: "taskCompleted", options: {} },
					staticData,
					apiResponses: {
						[ENDPOINTS.PROJECT_ALL_COMPLETED]: [
							{
								id: "c1",
								projectId: "p1",
								status: 2,
								completedTime: "2026-04-21T10:00:00.000+0000",
							},
						],
					},
				});

				await trigger.poll.call(ctx as never);
				expect(staticData.lastCreatedTime).toBe("2026-04-19T00:00:00.000+0000");
				expect(staticData.lastCompletedTime).toBe(
					"2026-04-21T10:00:00.000+0000",
				);
			});
		});
	});

	beforeEach(() => {
		// Each test creates its own context, so nothing global to reset.
	});
});

import Fastify, { FastifyInstance } from "fastify";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createHash } from "node:crypto";
import { inspect } from "node:util";
import { DrizzleQueryError } from "drizzle-orm";
import { Api } from "teleproto";
import { MessageRoute } from "../../src/routes/message/MessageRoute";
import { TelegramClientService } from "../../src/telegram/TelegramClientService";

describe("POST /messages/SendMessage session guard", () => {
	let app: FastifyInstance;

	beforeEach(async () => {
		app = Fastify();
		await new MessageRoute().register(app);
	});

	afterEach(async () => {
		await app.close();
		vi.restoreAllMocks();
	});

	function sendMessage() {
		return app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId: "session", peer: "456", message: "hello" },
		});
	}

	function fakeClientService(invoke = vi.fn().mockResolvedValue({})) {
		const destroy = vi.fn().mockResolvedValue(undefined);
		const clientService = {
			captureSentResult: vi.fn(),
			destroy,
			getClient: () => ({
				getInputEntity: vi.fn().mockResolvedValue(new Api.InputPeerSelf()),
				invoke,
			}),
		} as unknown as TelegramClientService;
		return { clientService, invoke, destroy };
	}

	it("passes a Telegram 401 on to the caller without removing the session", async () => {
		const invalidate = vi.spyOn(TelegramClientService, "invalidate").mockResolvedValue(true);
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(true);
		const { clientService } = fakeClientService(
			vi.fn().mockRejectedValue(Object.assign(new Error("AUTH_KEY_UNREGISTERED"), { code: 401 })),
		);
		vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);

		const response = await sendMessage();

		expect(response.statusCode).toBe(401);
		expect(invalidate).not.toHaveBeenCalled();
	});

	it("keeps a client that joined the pool while the session was being looked up", async () => {
		const { clientService, destroy } = fakeClientService();
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValueOnce(false).mockReturnValue(true);
		vi.spyOn(TelegramClientService, "findSessionRecord").mockResolvedValue({
			callback_url: "https://example.com/callback",
			telegram_user_id: "42",
		});
		vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);

		const response = await sendMessage();

		expect(response.statusCode).toBe(200);
		expect(destroy).not.toHaveBeenCalled();
	});

	it("refuses a session this server no longer holds without opening a Telegram client", async () => {
		const { clientService, invoke } = fakeClientService();
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(false);
		vi.spyOn(TelegramClientService, "findSessionRecord").mockResolvedValue(null);
		const initialize = vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);

		const response = await sendMessage();

		expect(response.statusCode).toBe(401);
		expect(response.json().message).toBe(
			"Session not found on this server. Please reconnect the channel.",
		);
		expect(initialize).not.toHaveBeenCalled();
		expect(invoke).not.toHaveBeenCalled();
	});

	it("logs one line with the session hash prefix and never the session string when the session is not found", async () => {
		const sessionId = "distinctive-session-string-7c1d";
		const sessionHashPrefix = createHash("sha256").update(sessionId, "utf8").digest("hex").slice(0, 12);
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(false);
		vi.spyOn(TelegramClientService, "findSessionRecord").mockResolvedValue(null);
		const consoleWarn = vi.spyOn(console, "warn").mockImplementation(() => {});
		const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});

		const response = await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId, peer: "456", message: "hello" },
		});

		expect(response.statusCode).toBe(401);
		expect(consoleWarn).toHaveBeenCalledTimes(1);
		expect(consoleError).not.toHaveBeenCalled();
		const loggedText = inspect(consoleWarn.mock.calls, { depth: 5 });
		expect(loggedText).toContain(sessionHashPrefix);
		expect(loggedText).not.toContain(sessionId);
	});

	it("writes no session-not-found log when the session exists", async () => {
		const { clientService } = fakeClientService();
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(false);
		vi.spyOn(TelegramClientService, "findSessionRecord").mockResolvedValue({
			callback_url: "https://example.com/callback",
			telegram_user_id: "42",
		});
		vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);
		const consoleWarn = vi.spyOn(console, "warn").mockImplementation(() => {});

		const response = await sendMessage();

		expect(response.statusCode).toBe(200);
		expect(consoleWarn).not.toHaveBeenCalled();
	});

	it("answers 503 without the session string when the session lookup fails in the database", async () => {
		const sessionId = "distinctive-session-string-9f3a";
		const { clientService } = fakeClientService();
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(false);
		vi.spyOn(TelegramClientService, "findSessionRecord").mockRejectedValue(
			new DrizzleQueryError(
				'select "callback_url" from "telegram_sessions" where "session_id" = $1 and "server_name" = $2 limit $3',
				[sessionId, "server-a", 1],
				new Error("connect ECONNREFUSED"),
			),
		);
		const initialize = vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);
		const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});

		const response = await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId, peer: "456", message: "hello" },
		});

		expect(response.statusCode).toBe(503);
		expect(response.json().message).toBe("Session lookup failed. Please try again.");
		expect(response.body).not.toContain(sessionId);
		expect(initialize).not.toHaveBeenCalled();
		expect(consoleError).toHaveBeenCalledWith("[BaseRoute] Session lookup failed: connect ECONNREFUSED");
		expect(inspect(consoleError.mock.calls, { depth: 5 })).not.toContain(sessionId);
	});

	it("sends through a temporary client for a stored session that is not pooled, then destroys it", async () => {
		const { clientService, destroy } = fakeClientService();
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(false);
		vi.spyOn(TelegramClientService, "findSessionRecord").mockResolvedValue({
			callback_url: "https://example.com/callback",
			telegram_user_id: "42",
		});
		vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);

		const response = await sendMessage();

		expect(response.statusCode).toBe(200);
		expect(destroy).toHaveBeenCalledTimes(1);
	});

	it("does not look the session up when it is pooled", async () => {
		const { clientService } = fakeClientService();
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(true);
		const findSessionRecord = vi.spyOn(TelegramClientService, "findSessionRecord");
		vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);

		const response = await sendMessage();

		expect(response.statusCode).toBe(200);
		expect(findSessionRecord).not.toHaveBeenCalled();
	});

	describe("a session that is reconnecting", () => {
		it("answers 503 and opens no client for a pooled session", async () => {
			const { clientService, invoke } = fakeClientService();
			vi.spyOn(TelegramClientService, "isReconnecting").mockReturnValue(true);
			vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(true);
			const initialize = vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);

			const response = await sendMessage();

			expect(response.statusCode).toBe(503);
			expect(response.json().message).toBe("Session is reconnecting. Please try again.");
			expect(initialize).not.toHaveBeenCalled();
			expect(invoke).not.toHaveBeenCalled();
		});

		it("answers 503 and opens no temporary client for a stored session that is not pooled", async () => {
			const { clientService, invoke } = fakeClientService();
			vi.spyOn(TelegramClientService, "isReconnecting").mockReturnValue(true);
			vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(false);
			vi.spyOn(TelegramClientService, "findSessionRecord").mockResolvedValue({
				callback_url: "https://example.com/callback",
				telegram_user_id: "42",
			});
			const initialize = vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);

			const response = await sendMessage();

			expect(response.statusCode).toBe(503);
			expect(response.json().message).toBe("Session is reconnecting. Please try again.");
			expect(initialize).not.toHaveBeenCalled();
			expect(invoke).not.toHaveBeenCalled();
		});

		it("still sends through a temporary client for a stored session that is not pooled and not reconnecting, then destroys it", async () => {
			const { clientService, destroy } = fakeClientService();
			vi.spyOn(TelegramClientService, "isReconnecting").mockReturnValue(false);
			vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(false);
			vi.spyOn(TelegramClientService, "findSessionRecord").mockResolvedValue({
				callback_url: "https://example.com/callback",
				telegram_user_id: "42",
			});
			vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);

			const response = await sendMessage();

			expect(response.statusCode).toBe(200);
			expect(destroy).toHaveBeenCalledTimes(1);
		});
	});
});

describe("POST /messages/SendMessage peer from the stored access hash", () => {
	afterEach(() => {
		vi.restoreAllMocks();
	});

	it("sends to the channel built from the hash when the entity cache is empty after a restart", async () => {
		const invoke = vi.fn().mockResolvedValue({});
		const getInputEntity = vi.fn().mockRejectedValue(new Error("Could not find the input entity"));
		const getDialogs = vi.fn();
		const iterDialogs = vi.fn();
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(true);
		vi.spyOn(TelegramClientService, "initialize").mockResolvedValue({
			captureSentResult: vi.fn(),
			getClient: () => ({ getInputEntity, getDialogs, iterDialogs, invoke }),
		} as unknown as TelegramClientService);
		const app = Fastify();
		await new MessageRoute().register(app);

		const response = await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: {
				sessionId: "session",
				peer: "-1001234",
				peerType: "channel",
				accessHash: "-998877",
				message: "hello",
			},
		});
		await app.close();

		expect(response.statusCode).toBe(200);
		const request = invoke.mock.calls[0][0];
		expect(request).toBeInstanceOf(Api.messages.SendMessage);
		expect(request.peer).toBeInstanceOf(Api.InputPeerChannel);
		expect(request.peer.channelId.toString()).toBe("1234");
		expect(request.peer.accessHash.toString()).toBe("-998877");
		expect(getInputEntity).not.toHaveBeenCalled();
		expect(getDialogs).not.toHaveBeenCalled();
		expect(iterDialogs).not.toHaveBeenCalled();
	});
});

describe("POST /messages/SendMessage voice notes", () => {
	let app: FastifyInstance;
	const invoke = vi.fn();

	function sentDurations(): number[] {
		return invoke.mock.calls.map(([request]) => {
			const media = (request as Api.messages.SendMedia).media as Api.InputMediaUploadedDocument;
			return (media.attributes[0] as Api.DocumentAttributeAudio).duration;
		});
	}

	beforeEach(async () => {
		invoke.mockReset().mockResolvedValue({});
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({
				ok: true,
				arrayBuffer: async () => new ArrayBuffer(8),
				headers: new Headers({ "content-type": "audio/ogg" }),
			}),
		);
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(true);
		vi.spyOn(TelegramClientService, "initialize").mockResolvedValue({
			captureSentResult: vi.fn(),
			getClient: () => ({
				getInputEntity: vi.fn().mockResolvedValue(new Api.InputPeerSelf()),
				invoke,
				uploadFile: vi.fn().mockResolvedValue(
					new Api.InputFile({ id: BigInt(1) as never, parts: 1, name: "upload", md5Checksum: "" }),
				),
			}),
		} as unknown as TelegramClientService);

		app = Fastify();
		await new MessageRoute().register(app);
	});

	afterEach(async () => {
		await app.close();
		vi.unstubAllGlobals();
		vi.restoreAllMocks();
	});

	function send(body: Record<string, unknown>) {
		return app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId: "session", peer: "456", ...body },
		});
	}

	it("puts each voiceDurations entry on the voice attribute Telegram receives", async () => {
		const response = await send({
			voices: ["https://s3.test/a.oga", "https://s3.test/b.oga"],
			voiceDurations: [7, 1],
		});

		expect(response.statusCode).toBe(200);
		expect(sentDurations()).toEqual([7, 1]);
	});

	it("sends duration 0 for a caller that posts no voiceDurations", async () => {
		const response = await send({ voices: ["https://s3.test/a.oga"] });

		expect(response.statusCode).toBe(200);
		expect(sentDurations()).toEqual([0]);
	});

	it("rounds a fractional duration", async () => {
		const response = await send({ voices: ["https://s3.test/a.oga"], voiceDurations: [2.6] });

		expect(response.statusCode).toBe(200);
		expect(sentDurations()).toEqual([3]);
	});

	it("accepts the int32 maximum", async () => {
		const response = await send({ voices: ["https://s3.test/a.oga"], voiceDurations: [2147483647] });

		expect(response.statusCode).toBe(200);
		expect(sentDurations()).toEqual([2147483647]);
	});

	it.each([
		["a string entry", ["7"]],
		["a null entry", [null]],
		["a negative entry", [-1]],
		["an entry past int32", [2147483648]],
		["a fraction past int32", [2147483647.6]],
		["a non-array", 7],
		["null", null],
	])("rejects %s before sending anything", async (_label, voiceDurations) => {
		const response = await send({
			voices: ["https://s3.test/a.oga", "https://s3.test/b.oga"],
			voiceDurations: Array.isArray(voiceDurations) ? [1, ...voiceDurations] : voiceDurations,
		});

		expect(response.statusCode).toBe(400);
		expect(invoke).not.toHaveBeenCalled();
	});
});

describe("POST /messages/SendMessage time budget and step log", () => {
	const sessionId = "distinctive-session-string-7c1e";
	let app: FastifyInstance;
	let log: ReturnType<typeof vi.spyOn>;
	let warn: ReturnType<typeof vi.spyOn>;
	const invoke = vi.fn();
	const uploadFile = vi.fn();
	const captureSentResult = vi.fn();

	beforeEach(async () => {
		vi.stubEnv("SEND_DEADLINE_MS", "50");
		invoke.mockReset().mockResolvedValue({});
		captureSentResult.mockReset().mockResolvedValue(undefined);
		uploadFile
			.mockReset()
			.mockResolvedValue(new Api.InputFile({ id: BigInt(1) as never, parts: 1, name: "upload", md5Checksum: "" }));
		vi.stubGlobal(
			"fetch",
			vi.fn().mockResolvedValue({
				ok: true,
				arrayBuffer: async () => new ArrayBuffer(37),
				headers: new Headers({ "content-type": "image/png" }),
			}),
		);
		log = vi.spyOn(console, "log").mockImplementation(() => {});
		warn = vi.spyOn(console, "warn").mockImplementation(() => {});
		vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(true);
		vi.spyOn(TelegramClientService, "telegramUserIdOf").mockReturnValue("42");
		vi.spyOn(TelegramClientService, "initialize").mockResolvedValue({
			captureSentResult,
			getClient: () => ({
				getInputEntity: vi.fn().mockResolvedValue(new Api.InputPeerSelf()),
				invoke,
				uploadFile,
			}),
		} as unknown as TelegramClientService);

		app = Fastify();
		await new MessageRoute().register(app);
	});

	afterEach(async () => {
		await app.close();
		vi.unstubAllGlobals();
		vi.unstubAllEnvs();
		vi.restoreAllMocks();
	});

	function sendPhoto() {
		return app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId, peer: "9154525", message: "help check", photos: ["https://s3.test/a.png"] },
		});
	}

	function logged(): string {
		return [...log.mock.calls, ...warn.mock.calls].map(([line]: unknown[]) => String(line)).join("\n");
	}

	it("answers 504 with a may-have-been-sent message when SendMedia never answers", async () => {
		invoke.mockReturnValue(new Promise(() => {}));

		const response = await sendPhoto();

		expect(response.statusCode).toBe(504);
		expect(response.json().message).toContain("still in SendMedia");
		expect(response.json().message).toContain("may have been sent");
	});

	it("does not call SendMedia when the upload finishes after the deadline", async () => {
		let finishUpload: (file: unknown) => void = () => {};
		uploadFile.mockReturnValue(new Promise((resolve) => { finishUpload = resolve; }));

		const response = await sendPhoto();
		finishUpload(new Api.InputFile({ id: BigInt(1) as never, parts: 1, name: "upload", md5Checksum: "" }));
		await new Promise((resolve) => setTimeout(resolve, 10));

		expect(response.statusCode).toBe(504);
		expect(response.json().message).toContain("still in upload");
		expect(invoke).not.toHaveBeenCalled();
	});

	it("still records a message that Telegram accepted after the deadline", async () => {
		let finishSend: (result: unknown) => void = () => {};
		invoke.mockReturnValue(new Promise((resolve) => { finishSend = resolve; }));

		const response = await sendPhoto();
		finishSend({ updates: [] });
		await new Promise((resolve) => setTimeout(resolve, 10));

		expect(response.statusCode).toBe(504);
		expect(captureSentResult).toHaveBeenCalledTimes(1);
	});

	it("still records a text message that Telegram accepted after the deadline", async () => {
		let finishSend: (result: unknown) => void = () => {};
		invoke.mockReturnValue(new Promise((resolve) => { finishSend = resolve; }));

		const response = await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId, peer: "9154525", message: "hello" },
		});
		finishSend({ updates: [] });
		await new Promise((resolve) => setTimeout(resolve, 10));

		expect(response.statusCode).toBe(504);
		expect(captureSentResult).toHaveBeenCalledTimes(1);
	});

	it("cancels the S3 fetch at the deadline", async () => {
		await sendPhoto();

		expect(fetch).toHaveBeenCalledWith("https://s3.test/a.png", { signal: expect.any(AbortSignal) });
		const { signal } = vi.mocked(fetch).mock.calls[0][1] as { signal: AbortSignal };
		expect(signal.aborted).toBe(false);
	});

	it("sends the first voice note and skips the second once the deadline passes during it", async () => {
		let finishSecondUpload: (file: unknown) => void = () => {};
		uploadFile
			.mockResolvedValueOnce(new Api.InputFile({ id: BigInt(1) as never, parts: 1, name: "upload", md5Checksum: "" }))
			.mockReturnValueOnce(new Promise((resolve) => { finishSecondUpload = resolve; }));

		const response = await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId, peer: "9154525", voices: ["https://s3.test/a.oga", "https://s3.test/b.oga"] },
		});
		finishSecondUpload(new Api.InputFile({ id: BigInt(2) as never, parts: 1, name: "upload", md5Checksum: "" }));
		await new Promise((resolve) => setTimeout(resolve, 10));

		expect(response.statusCode).toBe(504);
		expect(response.json().message).toContain("still in upload 2/2");
		expect(invoke).toHaveBeenCalledTimes(1);
		expect(captureSentResult).toHaveBeenCalledTimes(1);
		expect(log.mock.calls.map(([line]: unknown[]) => String(line))).toContain(
			"[Send] user=42 peer=9154525 step=SendMedia 1/2 start",
		);
	});

	it("keeps a presigned URL's query out of a failed fetch", async () => {
		vi.mocked(fetch).mockResolvedValue({ ok: false, status: 403, statusText: "Forbidden" } as Response);

		const response = await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId, peer: "9154525", photos: ["https://s3.test/a.png?X-Amz-Signature=secret-sig"] },
		});

		expect(response.statusCode).toBe(400);
		expect(response.json().message).toContain('"https://s3.test/a.png"');
		expect(response.body).not.toContain("secret-sig");
		expect(logged()).not.toContain("secret-sig");
	});

	it("logs entity building as a step when the caption carries entities", async () => {
		const response = await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: {
				sessionId,
				peer: "9154525",
				message: "help check",
				entities: [{ type: "bold", offset: 0, length: 4 }],
				photos: ["https://s3.test/a.png"],
			},
		});

		expect(response.statusCode).toBe(200);
		expect(log.mock.calls.map(([line]: unknown[]) => String(line))).toContain(
			"[Send] user=42 peer=9154525 step=entities start",
		);
	});

	it("logs each step of a photo send with the account and chat, never the session string", async () => {
		const response = await sendPhoto();

		expect(response.statusCode).toBe(200);
		const lines = log.mock.calls.map(([line]: unknown[]) => String(line));
		for (const step of ["resolve", "fetch", "upload", "SendMedia", "capture"]) {
			expect(lines).toContain(`[Send] user=42 peer=9154525 step=${step} start`);
		}
		expect(lines).toContainEqual(expect.stringMatching(/step=fetch done \d+ms bytes=37$/));
		expect(logged()).not.toContain(sessionId);
	});

	it("keeps a text send out of the step log", async () => {
		const response = await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId, peer: "9154525", message: "hello" },
		});

		expect(response.statusCode).toBe(200);
		expect(log).not.toHaveBeenCalled();
	});

	it("names album parts in the step log", async () => {
		invoke.mockImplementation(async (request: unknown) =>
			request instanceof Api.messages.UploadMedia
				? new Api.MessageMediaPhoto({
						photo: new Api.Photo({
							id: BigInt(1) as never,
							accessHash: BigInt(2) as never,
							fileReference: Buffer.alloc(0),
							date: 0,
							sizes: [],
							dcId: 5,
						}),
					})
				: {},
		);

		const response = await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: { sessionId, peer: "9154525", photos: ["https://s3.test/a.png", "https://s3.test/b.png"] },
		});

		expect(response.statusCode).toBe(200);
		const lines = log.mock.calls.map(([line]: unknown[]) => String(line));
		for (const step of ["fetch 1/2", "fetch 2/2", "upload 2/2", "UploadMedia 1/2", "SendMultiMedia"]) {
			expect(lines).toContain(`[Send] user=42 peer=9154525 step=${step} start`);
		}
	});
});

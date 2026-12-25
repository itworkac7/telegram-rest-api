import Fastify, { FastifyInstance } from "fastify";
import http from "node:http";
import { AddressInfo } from "node:net";
import { inspect } from "node:util";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import bigInt from "big-integer";
import { Api } from "teleproto";
import { MessageRoute } from "../../src/routes/message/MessageRoute";
import { TelegramClientService } from "../../src/telegram/TelegramClientService";
import { S3UploadService, UploadSink } from "../../src/services/S3UploadService";
import { ErrorResponse, SuccessResponse } from "../../src/http/ApiResponse";
import { deliver, fakeUploadStream } from "../tester/DownloadHarness";

const SESSION = "distinctive-session-string-7c1e";
/** Shaped like a real session string: base64 characters change under URL encoding. */
const B64_SESSION = "1BVtsOKs+9fQ/z7Lk2==";
const B64_FORMS = [B64_SESSION, encodeURIComponent(B64_SESSION), encodeURIComponent(B64_SESSION).replace(/%2F/g, "/")];
const URL_ON_S3 = "https://cdn.example.com/telegram-media/456/77_doc_77.pdf";
const ACCESS_HASH = "7340128855512903347";

type DownloadOptions = {
	signal: AbortSignal;
	outputFile?: UploadSink;
	progressCallback?: (downloaded: bigInt.BigInteger, total: bigInt.BigInteger) => void;
};
type DownloadFn = (location: unknown, options: DownloadOptions) => Promise<Buffer>;

function documentMessage(id = 77): Api.Message {
	return new Api.Message({
		id,
		peerId: new Api.PeerUser({ userId: bigInt(456) }),
		date: 0,
		message: "",
		media: new Api.MessageMediaDocument({
			document: new Api.Document({
				id: bigInt(id),
				accessHash: bigInt(1),
				fileReference: Buffer.from([1]),
				date: 0,
				mimeType: "application/pdf",
				size: bigInt(2048),
				dcId: 2,
				attributes: [new Api.DocumentAttributeFilename({ fileName: "a.pdf" })],
			}),
		}),
	});
}

/** A photo Telegram ships inline (a cached size only), so storing it needs no download. */
function cachedPhotoMessage(id: number): Api.Message {
	return new Api.Message({
		id,
		peerId: new Api.PeerUser({ userId: bigInt(456) }),
		date: 0,
		message: "",
		media: new Api.MessageMediaPhoto({
			photo: new Api.Photo({
				id: bigInt(id),
				accessHash: bigInt(1),
				fileReference: Buffer.from([1]),
				date: 0,
				sizes: [new Api.PhotoCachedSize({ type: "m", w: 10, h: 10, bytes: Buffer.from([0xff, 0xd8]) })],
				dcId: 2,
			}),
		}),
	});
}

function fakeTelegram(downloadFile: DownloadFn, balances = new Map<string, unknown>()) {
	const download = vi.fn(async (location: unknown, options: DownloadOptions) =>
		deliver(await downloadFile(location, options), options.outputFile),
	);
	const invoke = vi.fn(
		async (request: { id: Api.InputMessageID[] }): Promise<unknown> =>
			new Api.messages.Messages({
				messages: request.id.map((entry) => documentMessage(entry.id)),
				topics: [],
				chats: [],
				users: [],
			}),
	);
	const tc = {
		getInputEntity: vi.fn().mockResolvedValue(new Api.InputPeerSelf()),
		getDialogs: vi.fn(),
		invoke,
		downloadFile: download,
		_media: { _balances: balances },
	};
	const clientService = { getClient: () => tc, destroy: vi.fn() } as unknown as TelegramClientService;
	vi.spyOn(TelegramClientService, "isPooled").mockReturnValue(true);
	vi.spyOn(TelegramClientService, "initialize").mockResolvedValue(clientService);
	return { download, invoke, balances, tc };
}

/** Hangs until aborted, then resolves with partial bytes the way teleproto does. */
function hangingDownload() {
	const signals: AbortSignal[] = [];
	let markStarted!: () => void;
	const started = new Promise<void>((resolve) => {
		markStarted = resolve;
	});
	const fn: DownloadFn = (_location, { signal }) => {
		signals.push(signal);
		markStarted();
		return new Promise((resolve) => {
			signal.addEventListener("abort", () => resolve(Buffer.from("partial")), { once: true });
		});
	};
	return { fn, signals, started };
}

function abortedWithin(signal: AbortSignal, ms: number): Promise<boolean> {
	if (signal.aborted) return Promise.resolve(true);
	return new Promise((resolve) => {
		const timer = setTimeout(() => resolve(false), ms);
		signal.addEventListener("abort", () => {
			clearTimeout(timer);
			resolve(true);
		});
	});
}

describe("download attachment routes", () => {
	let app: FastifyInstance;
	let upload: ReturnType<typeof vi.spyOn>;
	let exists: ReturnType<typeof vi.spyOn>;
	let logs: ReturnType<typeof vi.spyOn>[];

	beforeEach(async () => {
		app = Fastify();
		await new MessageRoute().register(app);
		vi.spyOn(S3UploadService, "isConfigured").mockReturnValue(true);
		exists = vi.spyOn(S3UploadService, "exists").mockResolvedValue(null);
		upload = vi.spyOn(S3UploadService, "upload").mockResolvedValue(URL_ON_S3);
		fakeUploadStream();
		logs = [
			vi.spyOn(console, "log").mockImplementation(() => {}),
			vi.spyOn(console, "warn").mockImplementation(() => {}),
		];
	});

	afterEach(async () => {
		for (const log of logs) {
			expect(inspect(log.mock.calls, { depth: 5 })).not.toContain(SESSION);
		}
		await app.close();
		vi.unstubAllEnvs();
		vi.restoreAllMocks();
	});

	const downloadAttachments = () =>
		app.inject({
			method: "POST",
			url: "/messages/DownloadAttachments",
			payload: { sessionId: SESSION, peer: "456", messageIds: [77] },
		});
	const start = (body: Record<string, unknown> = {}) =>
		app.inject({
			method: "POST",
			url: "/messages/StartDownloadAttachments",
			payload: { sessionId: SESSION, peer: "456", messageId: 77, ...body },
		});
	const status = (jobId?: string) =>
		app.inject({ method: "POST", url: "/messages/GetDownloadStatus", payload: { jobId } });

	async function statusWhenSettled(jobId: string) {
		for (let i = 0; i < 100; i++) {
			const body = (await status(jobId)).json();
			if (body.data.status !== "running") return body;
			await new Promise((resolve) => setTimeout(resolve, 10));
		}
		throw new Error("job never settled");
	}

	describe("POST /messages/DownloadAttachments", () => {
		it("keeps the success response shape", async () => {
			fakeTelegram(async () => Buffer.from("pdf"));

			const response = await downloadAttachments();

			expect(response.statusCode).toBe(200);
			expect(response.json()).toEqual({
				success: true,
				message: "Attachments downloaded and uploaded successfully",
				data: [
					{
						messageId: 77,
						attachments: [{ file_unique_id: "doc_77", file_type: "document", url: URL_ON_S3 }],
					},
				],
			});
		});

		it("aborts the download and answers 504 when the budget runs out", async () => {
			vi.stubEnv("DOWNLOAD_ATTACHMENTS_BUDGET_MS", "50");
			const hanging = hangingDownload();
			fakeTelegram(hanging.fn);

			const response = await downloadAttachments();

			expect(response.statusCode).toBe(504);
			expect(response.json().message).toBe("DownloadAttachments did not finish within 50 ms");
			expect(hanging.signals[0].aborted).toBe(true);
			expect(upload).not.toHaveBeenCalled();
		});

		it("answers 429 with the flood wait seconds when a flood wait holds the download", async () => {
			vi.stubEnv("DOWNLOAD_ATTACHMENTS_BUDGET_MS", "50");
			const balances = new Map<string, unknown>();
			const hanging = hangingDownload();
			fakeTelegram((location, options) => {
				balances.set("2:download", { floodWaitUntil: Date.now() + 42_000 });
				return hanging.fn(location, options);
			}, balances);

			const response = await downloadAttachments();

			expect(response.statusCode).toBe(429);
			expect(response.json().message).toContain("FLOOD_WAIT_42");
			expect(upload).not.toHaveBeenCalled();
		});

		it("sends no error reply to a caller that already left", async () => {
			fakeTelegram(async () => Buffer.from("pdf"));
			const sendError = vi.spyOn(ErrorResponse.prototype, "send");
			app.addHook("preHandler", async (_request, reply) => {
				reply.raw.destroy();
			});

			await downloadAttachments().catch(() => undefined);

			expect(sendError).not.toHaveBeenCalled();
		});

		it("starts no work for a caller that left before the handler ran", async () => {
			const { download, invoke } = fakeTelegram(async () => Buffer.from("pdf"));
			app.addHook("preHandler", async (_request, reply) => {
				reply.raw.destroy();
			});

			await downloadAttachments().catch(() => undefined);

			expect(TelegramClientService.initialize).not.toHaveBeenCalled();
			expect(invoke).not.toHaveBeenCalled();
			expect(download).not.toHaveBeenCalled();
		});

		it("aborts the download when the caller disconnects", async () => {
			const hanging = hangingDownload();
			fakeTelegram(hanging.fn);
			await app.listen({ port: 0, host: "127.0.0.1" });
			const { port } = app.server.address() as AddressInfo;

			const request = http.request({
				host: "127.0.0.1",
				port,
				method: "POST",
				path: "/messages/DownloadAttachments",
				headers: { "content-type": "application/json" },
			});
			request.on("error", () => {});
			request.end(JSON.stringify({ sessionId: SESSION, peer: "456", messageIds: [77] }));
			await hanging.started;
			request.destroy();

			expect(await abortedWithin(hanging.signals[0], 2_000)).toBe(true);
			expect(upload).not.toHaveBeenCalled();
		});
	});

	describe("POST /messages/StartDownloadAttachments and GetDownloadStatus", () => {
		it("reuses the running job for a repeat start and reports the URLs once done", async () => {
			vi.stubEnv("DOWNLOAD_START_GRACE_MS", "20");
			let finish!: (buffer: Buffer) => void;
			const { download } = fakeTelegram(
				() => new Promise<Buffer>((resolve) => {
					finish = resolve;
				}),
			);

			const first = (await start()).json();
			const second = (await start()).json();

			expect(first.data).toEqual({ status: "running", jobId: expect.any(String), messageId: 77 });
			expect(second.data.jobId).toBe(first.data.jobId);
			expect(download).toHaveBeenCalledTimes(1);

			finish(Buffer.from("pdf"));
			const done = await statusWhenSettled(first.data.jobId);

			expect(done.data).toEqual({
				status: "done",
				jobId: first.data.jobId,
				messageId: 77,
				attachments: [{ file_unique_id: "doc_77", file_type: "document", url: URL_ON_S3 }],
			});
		});

		it("answers done at once when the file is already on S3", async () => {
			exists.mockResolvedValue(URL_ON_S3);
			const { download } = fakeTelegram(async () => Buffer.from("pdf"));

			const response = await start();

			expect(response.statusCode).toBe(200);
			expect(response.json().data).toMatchObject({
				status: "done",
				attachments: [{ file_unique_id: "doc_77", file_type: "document", url: URL_ON_S3 }],
			});
			expect(download).not.toHaveBeenCalled();
		});

		it("fails the job with 429 and retryAfter when the session is under a flood wait", async () => {
			const { download } = fakeTelegram(
				async () => Buffer.from("pdf"),
				new Map([["2:download", { floodWaitUntil: Date.now() + 30_000 }]]),
			);

			const response = await start();

			expect(response.json().data).toMatchObject({
				status: "failed",
				error: { code: 429, retryAfter: 30, message: expect.stringContaining("FLOOD_WAIT_30") },
			});
			expect(download).not.toHaveBeenCalled();
		});

		it("stops a background download when no bytes arrive within the stall limit", async () => {
			vi.stubEnv("DOWNLOAD_JOB_STALL_MS", "50");
			const hanging = hangingDownload();
			fakeTelegram(hanging.fn);

			const response = await start();

			expect(response.json().data).toMatchObject({
				status: "failed",
				error: { code: 504, message: "Download made no progress for 50 ms" },
			});
			expect(hanging.signals[0].aborted).toBe(true);
			expect(upload).not.toHaveBeenCalled();
		});

		it("starts a new download after a failed job", async () => {
			const { download } = fakeTelegram(async () => Buffer.from("pdf"));
			download.mockRejectedValueOnce(
				Object.assign(new Error("400: FILE_REFERENCE_EXPIRED"), {
					code: 400,
					errorMessage: "FILE_REFERENCE_EXPIRED",
				}),
			);

			const failed = (await start()).json();
			const retried = (await start()).json();

			expect(failed.data).toMatchObject({ status: "failed", error: { code: 400 } });
			expect(retried.data).toMatchObject({ status: "done" });
			expect(retried.data.jobId).not.toBe(failed.data.jobId);
			expect(download).toHaveBeenCalledTimes(2);
		});

		it("keeps the session string out of a failed job's message and its log line", async () => {
			const { invoke } = fakeTelegram(async () => Buffer.from("pdf"));
			invoke.mockRejectedValue(new Error(`lookup failed for ${B64_SESSION}`));

			const job = (await start({ sessionId: B64_SESSION })).json();

			expect(job.data.status).toBe("failed");
			expect(job.data.error.message).toMatch(/^lookup failed for <session [0-9a-f]{8}>$/);
			const seen = inspect(logs.map((log) => log.mock.calls), { depth: 5 });
			for (const form of B64_FORMS) expect(seen).not.toContain(form);
		});

		it("fails a job on a session error with the code and message the sync route answers", async () => {
			const { invoke } = fakeTelegram(async () => Buffer.from("pdf"));
			invoke.mockRejectedValue(
				Object.assign(new Error("401: AUTH_KEY_UNREGISTERED"), {
					code: 401,
					errorMessage: "AUTH_KEY_UNREGISTERED",
				}),
			);

			const sync = (await downloadAttachments()).json();
			const job = (await start()).json();

			expect(job.data.error).toEqual({ code: 401, message: sync.message });
		});

		it("keeps the job running but sends nothing when the start caller left during the grace", async () => {
			vi.stubEnv("DOWNLOAD_START_GRACE_MS", "10");
			const hanging = hangingDownload();
			fakeTelegram(hanging.fn);
			const sendSuccess = vi.spyOn(SuccessResponse.prototype, "send");
			app.addHook("preHandler", async (_request, reply) => {
				reply.raw.destroy();
			});

			await start().catch(() => undefined);
			await hanging.started;
			// The injected request settles on destroy; the handler is still in its grace wait.
			await new Promise((resolve) => setTimeout(resolve, 50));

			expect(sendSuccess).not.toHaveBeenCalled();
			expect(hanging.signals[0].aborted).toBe(false);
		});

		it("keeps jobs apart for the same message with and without a channel", async () => {
			vi.stubEnv("DOWNLOAD_START_GRACE_MS", "10");
			const hanging = hangingDownload();
			const { download } = fakeTelegram(hanging.fn);

			const direct = (await start()).json();
			const viaChannel = (await start({ channel: "-100123" })).json();

			expect(viaChannel.data.jobId).not.toBe(direct.data.jobId);
			expect(download).toHaveBeenCalledTimes(2);
		});

		it("answers 404 for an unknown job id and 400 without one", async () => {
			expect((await status("no-such-job")).statusCode).toBe(404);
			expect((await status()).statusCode).toBe(400);
		});

		it("rejects a start without a numeric messageId", async () => {
			const response = await app.inject({
				method: "POST",
				url: "/messages/StartDownloadAttachments",
				payload: { sessionId: SESSION, peer: "456" },
			});

			expect(response.statusCode).toBe(400);
		});
	});

	describe("channel access hash on the download routes", () => {
		const channelInvalid = () =>
			Object.assign(new Error("400: CHANNEL_INVALID"), { code: 400, errorMessage: "CHANNEL_INVALID" });

		/** A session whose entity cache and dialog list both lack the channel. */
		function uncachedChannel() {
			const fake = fakeTelegram(async () => Buffer.from("pdf"));
			fake.tc.getInputEntity.mockRejectedValue(new Error("Could not find the input entity"));
			fake.tc.getDialogs.mockResolvedValue([]);
			return fake;
		}

		const channelsOf = (invoke: ReturnType<typeof vi.fn>) =>
			invoke.mock.calls.map(([request]) => (request as { channel?: unknown }).channel);

		it.each(["-100123", "123"])(
			"fetches the message through the supplied hash when the cache lacks channel %s",
			async (channel) => {
				const { tc, invoke } = uncachedChannel();

				const response = await start({ peer: channel, channel, accessHash: ACCESS_HASH });

				expect(response.json().data).toMatchObject({ status: "done" });
				expect(channelsOf(invoke)).toEqual([
					new Api.InputChannel({ channelId: bigInt(123), accessHash: bigInt(ACCESS_HASH) }),
				]);
				expect(tc.getInputEntity).not.toHaveBeenCalled();
				expect(tc.getDialogs).not.toHaveBeenCalled();
			},
		);

		it("fetches through the supplied hash on the sync route too", async () => {
			const { tc } = uncachedChannel();

			const response = await app.inject({
				method: "POST",
				url: "/messages/DownloadAttachments",
				payload: {
					sessionId: SESSION,
					peer: "-100123",
					channel: "-100123",
					messageIds: [77],
					accessHash: ACCESS_HASH,
				},
			});

			expect(response.statusCode).toBe(200);
			expect(response.json().data).toHaveLength(1);
			expect(tc.getInputEntity).not.toHaveBeenCalled();
		});

		it("resolves the channel from the cache as before without a hash", async () => {
			const { tc, invoke } = fakeTelegram(async () => Buffer.from("pdf"));

			const response = await start({ peer: "-100123", channel: "-100123" });

			expect(response.json().data).toMatchObject({ status: "done" });
			expect(tc.getInputEntity.mock.calls).toEqual([["-100123"], ["-100123"]]);
			expect(channelsOf(invoke)).toEqual([new Api.InputPeerSelf()]);
		});

		it.each(["", "abc", "1e5", "12.5", "99999999999999999999"])(
			"ignores the unusable hash %j and resolves the channel as before",
			async (accessHash) => {
				const { tc, invoke } = fakeTelegram(async () => Buffer.from("pdf"));

				const response = await start({ peer: "-100123", channel: "-100123", accessHash });

				expect(response.json().data).toMatchObject({ status: "done" });
				expect(tc.getInputEntity).toHaveBeenCalledWith("-100123");
				expect(channelsOf(invoke)).toEqual([new Api.InputPeerSelf()]);
			},
		);

		it("falls back to the cache once when Telegram rejects the hash, without logging it", async () => {
			const { tc, invoke } = fakeTelegram(async () => Buffer.from("pdf"));
			invoke.mockRejectedValueOnce(channelInvalid());

			const response = await start({ peer: "-100123", channel: "-100123", accessHash: ACCESS_HASH });

			expect(response.json().data).toMatchObject({ status: "done" });
			expect(channelsOf(invoke)).toEqual([
				new Api.InputChannel({ channelId: bigInt(123), accessHash: bigInt(ACCESS_HASH) }),
				new Api.InputPeerSelf(),
			]);
			expect(tc.getInputEntity).toHaveBeenCalledWith("-100123");
			for (const log of logs) {
				expect(inspect(log.mock.calls, { depth: 5 })).not.toContain(ACCESS_HASH);
			}
		});

		it("fails after one fallback when the cache path is rejected too", async () => {
			const { invoke } = fakeTelegram(async () => Buffer.from("pdf"));
			invoke.mockRejectedValue(channelInvalid());

			const response = await start({ peer: "-100123", channel: "-100123", accessHash: ACCESS_HASH });

			expect(response.json().data).toMatchObject({ status: "failed", error: { code: 400 } });
			expect(invoke).toHaveBeenCalledTimes(2);
		});

		it("reports Telegram's rejection when the fallback cannot find the channel either", async () => {
			const { tc, invoke } = uncachedChannel();
			invoke.mockRejectedValueOnce(
				Object.assign(new Error("400: CHANNEL_PRIVATE"), { code: 400, errorMessage: "CHANNEL_PRIVATE" }),
			);

			const response = await start({ peer: "-100123", channel: "-100123", accessHash: ACCESS_HASH });

			const { data } = response.json();
			expect(data).toMatchObject({ status: "failed", error: { code: 400 } });
			expect(data.error.message).toContain("CHANNEL_PRIVATE");
			expect(data.error.message).not.toContain("Could not find");
			expect(tc.getDialogs).toHaveBeenCalledTimes(1);
			expect(invoke).toHaveBeenCalledTimes(1);
		});

		it("reports the fallback's own Telegram error over the rejection", async () => {
			const { invoke } = fakeTelegram(async () => Buffer.from("pdf"));
			invoke
				.mockRejectedValueOnce(channelInvalid())
				.mockRejectedValueOnce(
					Object.assign(new Error("400: MSG_ID_INVALID"), { code: 400, errorMessage: "MSG_ID_INVALID" }),
				);

			const response = await start({ peer: "-100123", channel: "-100123", accessHash: ACCESS_HASH });

			const { data } = response.json();
			expect(data.status).toBe("failed");
			expect(data.error.message).toContain("MSG_ID_INVALID");
			expect(invoke).toHaveBeenCalledTimes(2);
		});

		it.each([
			["123", "-100123"],
			["-100123", "123"],
		])("uses the hash when peer %s and channel %s name the same channel", async (peer, channel) => {
			const { tc, invoke } = uncachedChannel();

			const response = await start({ peer, channel, accessHash: ACCESS_HASH });

			expect(response.json().data).toMatchObject({ status: "done" });
			expect(channelsOf(invoke)).toEqual([
				new Api.InputChannel({ channelId: bigInt(123), accessHash: bigInt(ACCESS_HASH) }),
			]);
			expect(tc.getInputEntity).not.toHaveBeenCalled();
		});

		it.each(["-100999", "999", "@somechannel", "other/prefix"])(
			"ignores the hash and checks peer %s as before when it is not the channel",
			async (peer) => {
				const { tc, invoke } = uncachedChannel();

				const response = await start({ peer, channel: "-100123", accessHash: ACCESS_HASH });

				expect(response.json().data).toMatchObject({ status: "failed" });
				expect(tc.getInputEntity).toHaveBeenCalledWith(peer);
				expect(invoke).not.toHaveBeenCalled();
				expect(upload).not.toHaveBeenCalled();
			},
		);

		it("does not fall back on an error that says nothing about the hash", async () => {
			const { tc, invoke } = fakeTelegram(async () => Buffer.from("pdf"));
			invoke.mockRejectedValue(
				Object.assign(new Error("400: MSG_ID_INVALID"), { code: 400, errorMessage: "MSG_ID_INVALID" }),
			);

			const response = await start({ peer: "-100123", channel: "-100123", accessHash: ACCESS_HASH });

			expect(response.json().data).toMatchObject({ status: "failed" });
			expect(invoke).toHaveBeenCalledTimes(1);
			expect(tc.getInputEntity).not.toHaveBeenCalled();
		});

		it("joins one job whether or not a repeat start carries the hash", async () => {
			vi.stubEnv("DOWNLOAD_START_GRACE_MS", "10");
			const hanging = hangingDownload();
			const { download } = fakeTelegram(hanging.fn);
			const body = { peer: "-100123", channel: "-100123" };

			const withHash = (await start({ ...body, accessHash: ACCESS_HASH })).json();
			const without = (await start(body)).json();
			const otherHash = (await start({ ...body, accessHash: "42" })).json();

			expect(without.data.jobId).toBe(withHash.data.jobId);
			expect(otherHash.data.jobId).toBe(withHash.data.jobId);
			expect(download).toHaveBeenCalledTimes(1);
		});
	});

	describe("POST /messages/GetMessages with downloadMedia", () => {
		it("answers 504 within the budget even when the message fetch hangs", async () => {
			vi.stubEnv("DOWNLOAD_ATTACHMENTS_BUDGET_MS", "50");
			const { invoke } = fakeTelegram(async () => Buffer.from("pdf"));
			invoke.mockImplementation(() => new Promise(() => {}));

			const response = await app.inject({
				method: "POST",
				url: "/messages/GetMessages",
				payload: { sessionId: SESSION, id: [77], downloadMedia: true },
			});

			expect(response.statusCode).toBe(504);
			expect(response.json().message).toBe("GetMessages media download did not finish within 50 ms");
		});

		it("keeps the session string out of logs and the reply when an S3 error quotes the object key", async () => {
			fakeTelegram(async () => Buffer.from("pdf"));
			upload.mockRejectedValue(
				Object.assign(
					new Error(
						`User is not authorized to perform s3:PutObject on resource "arn:aws:s3:::media/telegram-media/${B64_SESSION}/77_doc_77.pdf" (key ${encodeURIComponent(B64_SESSION)})`,
					),
					{ name: "AccessDenied" },
				),
			);

			const response = await app.inject({
				method: "POST",
				url: "/messages/GetMessages",
				payload: { sessionId: B64_SESSION, id: [77], downloadMedia: true },
			});

			expect(response.statusCode).toBe(400);
			expect(response.json().message).toContain("s3:PutObject");
			const seen = response.body + inspect(logs.map((log) => log.mock.calls), { depth: 5 });
			expect(logs[1]).toHaveBeenCalled();
			for (const form of B64_FORMS) expect(seen).not.toContain(form);
		});

		it("starts no work and sends nothing for a caller that left before the handler ran", async () => {
			const { invoke } = fakeTelegram(async () => Buffer.from("pdf"));
			const sendError = vi.spyOn(ErrorResponse.prototype, "send");
			const sendSuccess = vi.spyOn(SuccessResponse.prototype, "send");
			app.addHook("preHandler", async (_request, reply) => {
				reply.raw.destroy();
			});

			await app
				.inject({
					method: "POST",
					url: "/messages/GetMessages",
					payload: { sessionId: SESSION, id: [77], downloadMedia: true },
				})
				.catch(() => undefined);

			expect(TelegramClientService.initialize).not.toHaveBeenCalled();
			expect(invoke).not.toHaveBeenCalled();
			expect(sendError).not.toHaveBeenCalled();
			expect(sendSuccess).not.toHaveBeenCalled();
		});

		it("aborts the media download when the caller disconnects", async () => {
			const hanging = hangingDownload();
			fakeTelegram(hanging.fn);
			await app.listen({ port: 0, host: "127.0.0.1" });
			const { port } = app.server.address() as AddressInfo;

			const request = http.request({
				host: "127.0.0.1",
				port,
				method: "POST",
				path: "/messages/GetMessages",
				headers: { "content-type": "application/json" },
			});
			request.on("error", () => {});
			request.end(JSON.stringify({ sessionId: SESSION, id: [77], downloadMedia: true }));
			await hanging.started;
			request.destroy();

			expect(await abortedWithin(hanging.signals[0], 2_000)).toBe(true);
			expect(upload).not.toHaveBeenCalled();
		});
	});

	describe("documents above DOWNLOAD_MAX_FILE_BYTES", () => {
		// The fixture document is 2048 bytes.
		const TOO_LARGE = {
			success: false,
			message: "Document is too large to download: FILE_TOO_LARGE (2048 bytes, limit 2047 bytes)",
			data: [],
		};

		it("answers 413 FILE_TOO_LARGE on the sync route without downloading", async () => {
			vi.stubEnv("DOWNLOAD_MAX_FILE_BYTES", "2047");
			const { download } = fakeTelegram(async () => Buffer.from("pdf"));

			const response = await downloadAttachments();

			expect(response.statusCode).toBe(413);
			expect(response.json()).toEqual(TOO_LARGE);
			expect(download).not.toHaveBeenCalled();
			expect(upload).not.toHaveBeenCalled();
			expect(inspect(logs[1].mock.calls)).toMatch(/file=doc_77 .*outcome=failed code=413 .*FILE_TOO_LARGE/);
		});

		it("downloads a document exactly at the limit as before", async () => {
			vi.stubEnv("DOWNLOAD_MAX_FILE_BYTES", "2048");
			const { download } = fakeTelegram(async () => Buffer.from("pdf"));

			const response = await downloadAttachments();

			expect(response.statusCode).toBe(200);
			expect(download).toHaveBeenCalledTimes(1);
			expect(upload).toHaveBeenCalledTimes(1);
		});

		it("still serves an oversized document that is already on S3", async () => {
			vi.stubEnv("DOWNLOAD_MAX_FILE_BYTES", "2047");
			exists.mockResolvedValue(URL_ON_S3);
			const { download } = fakeTelegram(async () => Buffer.from("pdf"));

			const response = await downloadAttachments();

			expect(response.statusCode).toBe(200);
			expect(response.json().data).toEqual([
				{
					messageId: 77,
					attachments: [{ file_unique_id: "doc_77", file_type: "document", url: URL_ON_S3 }],
				},
			]);
			expect(download).not.toHaveBeenCalled();
		});

		it("fails the job with 413 inside the start grace, holding no session slot", async () => {
			vi.stubEnv("DOWNLOAD_MAX_FILE_BYTES", "2047");
			vi.stubEnv("DOWNLOAD_JOB_SESSION_CONCURRENCY", "1");
			const { download } = fakeTelegram(async () => Buffer.from("pdf"));

			const refused = (await start()).json();

			expect(refused.data).toEqual({
				status: "failed",
				jobId: expect.any(String),
				messageId: 77,
				error: { code: 413, message: TOO_LARGE.message },
			});
			expect(download).not.toHaveBeenCalled();

			// A leaked slot would leave this job queued (running) at limit 1.
			vi.stubEnv("DOWNLOAD_MAX_FILE_BYTES", "4096");
			const next = (await start({ messageId: 78 })).json();
			expect(next.data.status).toBe("done");
			expect(download).toHaveBeenCalledTimes(1);
		});

		it("skips the document on GetMessages with downloadMedia and still answers 200", async () => {
			vi.stubEnv("DOWNLOAD_MAX_FILE_BYTES", "2047");
			const { download } = fakeTelegram(async () => Buffer.from("pdf"));

			const response = await app.inject({
				method: "POST",
				url: "/messages/GetMessages",
				payload: { sessionId: SESSION, id: [77], downloadMedia: true },
			});

			expect(response.statusCode).toBe(200);
			expect(response.json().data.messages[0].attachments).toBeUndefined();
			expect(download).not.toHaveBeenCalled();
			expect(upload).not.toHaveBeenCalled();
			expect(inspect(logs[0].mock.calls)).toMatch(/file=doc_77 .*outcome=skipped code=413 .*FILE_TOO_LARGE/);
		});
	});

	describe("background job limits on a fake clock", () => {
		beforeEach(() => {
			vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval", "Date"] });
		});

		afterEach(() => {
			vi.useRealTimers();
		});

		/** Moves the fake clock in small steps until the injected request is answered. */
		async function settled(pending: ReturnType<typeof status>, maxMs = 4_000) {
			let done = false;
			void pending.finally(() => {
				done = true;
			});
			for (let ms = 0; ms < maxMs && !done; ms += 100) await vi.advanceTimersByTimeAsync(100);
			return pending;
		}

		const answered = async (pending: ReturnType<typeof status>) => (await settled(pending)).json().data;

		const startOnClock = (body: Record<string, unknown> = {}) => answered(start(body));
		const statusOnClock = (jobId: string) => answered(status(jobId));

		function controllableDownloads() {
			const calls: Array<{ docId: number; progress(bytes: number): void; finish(): void }> = [];
			const fn: DownloadFn = (location, { signal, progressCallback }) =>
				new Promise<Buffer>((resolve) => {
					signal.addEventListener("abort", () => resolve(Buffer.from("partial")), { once: true });
					calls.push({
						docId: (location as { id: bigInt.BigInteger }).id.toJSNumber(),
						progress: (bytes) => progressCallback?.(bigInt(bytes), bigInt(10_000)),
						finish: () => resolve(Buffer.from("pdf")),
					});
				});
			return { fn, calls };
		}

		describe("flood waits", () => {
			/** Sleeps through the recorded wait before the first part, as teleproto's scheduler does. */
			function sleepsThroughFloodWait(balances: Map<string, unknown>): DownloadFn {
				return (_location, { signal }) =>
					new Promise<Buffer>((resolve) => {
						const until = (balances.get("2:download") as { floodWaitUntil: number }).floodWaitUntil;
						const timer = setTimeout(() => resolve(Buffer.from("pdf")), until - Date.now());
						signal.addEventListener("abort", () => {
							clearTimeout(timer);
							resolve(Buffer.from("partial"));
						}, { once: true });
					});
			}

			function floodedTelegram(waitMs: number) {
				const balances = new Map<string, unknown>([["2:download", { floodWaitUntil: Date.now() + waitMs }]]);
				return fakeTelegram(sleepsThroughFloodWait(balances), balances);
			}

			it("completes a new sync download through a 5 s wait", async () => {
				const { download } = floodedTelegram(5_000);

				const response = await settled(downloadAttachments(), 8_000);

				expect(response.statusCode).toBe(200);
				expect(response.json().data).toEqual([
					{ messageId: 77, attachments: [{ file_unique_id: "doc_77", file_type: "document", url: URL_ON_S3 }] },
				]);
				expect(download).toHaveBeenCalledTimes(1);
			});

			it("completes a new background job through a 5 s wait", async () => {
				floodedTelegram(5_000);

				const job = await startOnClock();
				expect(job.status).toBe("running");
				await vi.advanceTimersByTimeAsync(4_000);

				expect((await statusOnClock(job.jobId)).status).toBe("done");
			});

			it("still refuses a sync download under a 60 s wait with 429 FLOOD_WAIT_60", async () => {
				const { download } = floodedTelegram(60_000);

				const response = await settled(downloadAttachments());

				expect(response.statusCode).toBe(429);
				expect(response.json().message).toContain("FLOOD_WAIT_60");
				expect(download).not.toHaveBeenCalled();
			});

			it("still fails a background job under a 60 s wait with 429 and retryAfter", async () => {
				const { download } = floodedTelegram(60_000);

				expect(await startOnClock()).toMatchObject({
					status: "failed",
					error: { code: 429, retryAfter: 60, message: expect.stringContaining("FLOOD_WAIT_60") },
				});
				expect(download).not.toHaveBeenCalled();
			});

			it("goes through a wait of exactly DOWNLOAD_FLOOD_WAIT_THRESHOLD_SECONDS and refuses one just above", async () => {
				const atThreshold = floodedTelegram(10_000);
				const accepted = await startOnClock({ messageId: 77 });
				await vi.advanceTimersByTimeAsync(10_000);
				expect((await statusOnClock(accepted.jobId)).status).toBe("done");
				expect(atThreshold.download).toHaveBeenCalledTimes(1);

				const aboveThreshold = floodedTelegram(10_500);
				expect(await startOnClock({ messageId: 78 })).toMatchObject({
					status: "failed",
					error: { code: 429, retryAfter: 11 },
				});
				expect(aboveThreshold.download).not.toHaveBeenCalled();
			});

			it("fails a job with 429 when a long wait on its own DC stalls it, even with seconds left", async () => {
				const downloads = controllableDownloads();
				const { balances } = fakeTelegram(downloads.fn);

				const job = await startOnClock();
				balances.set("2:download", { floodWaitUntil: Date.now() + 35_000 });
				await vi.advanceTimersByTimeAsync(30_000);
				const after = await statusOnClock(job.jobId);

				expect(after).toMatchObject({ status: "failed", error: { code: 429 } });
				expect(after.error.retryAfter).toBeGreaterThanOrEqual(1);
				expect(after.error.retryAfter).toBeLessThanOrEqual(10);
			});

			it("reports a stall as 504, not as a short flood wait on another DC", async () => {
				const downloads = controllableDownloads();
				const { balances } = fakeTelegram(downloads.fn);

				const job = await startOnClock();
				await vi.advanceTimersByTimeAsync(25_000);
				balances.set("4:download", { floodWaitUntil: Date.now() + 8_000 });
				await vi.advanceTimersByTimeAsync(5_000);

				expect(await statusOnClock(job.jobId)).toMatchObject({
					status: "failed",
					error: { code: 504, message: "Download made no progress for 30000 ms" },
				});
			});
		});

		it.each([
			["GetMessages", "invoke"],
			["the session connect", "initialize"],
		])("fails a job stuck in %s with 504 once the stall limit passes", async (_step, hang) => {
			const { invoke, download } = fakeTelegram(async () => Buffer.from("pdf"));
			if (hang === "invoke") invoke.mockImplementation(() => new Promise(() => {}));
			else vi.mocked(TelegramClientService.initialize).mockImplementation(() => new Promise(() => {}));

			const job = await startOnClock();
			await vi.advanceTimersByTimeAsync(26_000);
			expect((await statusOnClock(job.jobId)).status).toBe("running");

			await vi.advanceTimersByTimeAsync(3_000);
			const after = await statusOnClock(job.jobId);

			expect(after).toMatchObject({
				status: "failed",
				error: { code: 504, message: "Download made no progress for 30000 ms" },
			});
			expect(download).not.toHaveBeenCalled();
		});

		it("keeps a download alive past the stall limit while bytes keep arriving", async () => {
			const downloads = controllableDownloads();
			fakeTelegram(downloads.fn);

			const job = await startOnClock();
			for (let second = 20; second <= 120; second += 20) {
				await vi.advanceTimersByTimeAsync(20_000);
				downloads.calls[0].progress(second * 10);
			}
			expect((await statusOnClock(job.jobId)).status).toBe("running");

			downloads.calls[0].finish();
			await vi.advanceTimersByTimeAsync(1);

			expect((await statusOnClock(job.jobId)).status).toBe("done");
		});

		it("does not fail a job queued behind slow but progressing downloads on the same session", async () => {
			vi.stubEnv("DOWNLOAD_JOB_SESSION_CONCURRENCY", "1");
			const downloads = controllableDownloads();
			fakeTelegram(downloads.fn);

			const first = await startOnClock({ messageId: 77 });
			const queued = await startOnClock({ messageId: 78 });
			for (let second = 20; second <= 80; second += 20) {
				await vi.advanceTimersByTimeAsync(20_000);
				downloads.calls[0].progress(second * 10);
			}

			expect(downloads.calls.map((call) => call.docId)).toEqual([77]);
			expect((await statusOnClock(queued.jobId)).status).toBe("running");

			downloads.calls[0].finish();
			await vi.advanceTimersByTimeAsync(1);
			expect((await statusOnClock(first.jobId)).status).toBe("done");
			expect(downloads.calls.map((call) => call.docId)).toEqual([77, 78]);

			await vi.advanceTimersByTimeAsync(20_000);
			expect((await statusOnClock(queued.jobId)).status).toBe("running");
			downloads.calls[1].finish();
			await vi.advanceTimersByTimeAsync(1);

			expect((await statusOnClock(queued.jobId)).status).toBe("done");
		});

		it("does not count a 60 s upload as a stall", async () => {
			const downloads = controllableDownloads();
			fakeTelegram(downloads.fn);
			upload.mockImplementation(
				() => new Promise((resolve) => setTimeout(() => resolve(URL_ON_S3), 60_000)),
			);

			const job = await startOnClock();
			downloads.calls[0].finish();
			await vi.advanceTimersByTimeAsync(45_000);
			expect((await statusOnClock(job.jobId)).status).toBe("running");

			await vi.advanceTimersByTimeAsync(15_000);

			expect((await statusOnClock(job.jobId)).status).toBe("done");
		});

		it("keeps the session slot until the upload settles", async () => {
			vi.stubEnv("DOWNLOAD_JOB_SESSION_CONCURRENCY", "1");
			const downloads = controllableDownloads();
			fakeTelegram(downloads.fn);
			let finishUpload!: () => void;
			upload.mockImplementationOnce(
				() => new Promise((resolve) => {
					finishUpload = () => resolve(URL_ON_S3);
				}),
			);

			const first = await startOnClock({ messageId: 77 });
			const queued = await startOnClock({ messageId: 78 });
			downloads.calls[0].finish();
			await vi.advanceTimersByTimeAsync(40_000);

			expect(upload).toHaveBeenCalledTimes(1);
			expect(downloads.calls.map((call) => call.docId)).toEqual([77]);

			finishUpload();
			await vi.advanceTimersByTimeAsync(1);

			expect((await statusOnClock(first.jobId)).status).toBe("done");
			expect(downloads.calls.map((call) => call.docId)).toEqual([77, 78]);
			expect((await statusOnClock(queued.jobId)).status).toBe("running");
		});

		it("holds the session slot for an inline photo upload too", async () => {
			vi.stubEnv("DOWNLOAD_JOB_SESSION_CONCURRENCY", "1");
			const { invoke, download } = fakeTelegram(async () => Buffer.from("pdf"));
			invoke.mockImplementation(
				async (request: { id: Api.InputMessageID[] }) =>
					new Api.messages.Messages({
						messages: request.id.map((entry) => cachedPhotoMessage(entry.id)),
						topics: [],
						chats: [],
						users: [],
					}),
			);
			let finishUpload!: () => void;
			upload.mockImplementationOnce(
				() => new Promise((resolve) => {
					finishUpload = () => resolve(URL_ON_S3);
				}),
			);

			const first = await startOnClock({ messageId: 77 });
			const second = await startOnClock({ messageId: 78 });
			await vi.advanceTimersByTimeAsync(40_000);

			expect(upload).toHaveBeenCalledTimes(1);

			finishUpload();
			await vi.advanceTimersByTimeAsync(1);

			expect(upload).toHaveBeenCalledTimes(2);
			expect((await statusOnClock(first.jobId)).status).toBe("done");
			expect((await statusOnClock(second.jobId)).status).toBe("done");
			expect(download).not.toHaveBeenCalled();
		});

		it("aborts the upload of a job that reaches the cap and frees its slot", async () => {
			vi.stubEnv("DOWNLOAD_JOB_SESSION_CONCURRENCY", "1");
			vi.stubEnv("DOWNLOAD_JOB_MAX_MS", "120000");
			const downloads = controllableDownloads();
			fakeTelegram(downloads.fn);
			const uploadSignals: AbortSignal[] = [];
			upload.mockImplementationOnce(
				(_buffer: unknown, _name: unknown, _type: unknown, _subPath: unknown, abortSignal?: AbortSignal) =>
					new Promise((_resolve, reject) => {
						uploadSignals.push(abortSignal as AbortSignal);
						abortSignal?.addEventListener("abort", () => reject(new Error("Request aborted")));
					}),
			);

			const first = await startOnClock({ messageId: 77 });
			await startOnClock({ messageId: 78 });
			downloads.calls[0].finish();
			await vi.advanceTimersByTimeAsync(110_000);
			expect((await statusOnClock(first.jobId)).status).toBe("running");

			await vi.advanceTimersByTimeAsync(10_000);

			expect(await statusOnClock(first.jobId)).toMatchObject({
				status: "failed",
				error: { code: 504, message: "Download did not finish within 120000 ms" },
			});
			expect(uploadSignals[0].aborted).toBe(true);
			expect(downloads.calls.map((call) => call.docId)).toEqual([77, 78]);
		});
	});
});

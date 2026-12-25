import http from "node:http";
import type { AddressInfo, Socket } from "node:net";
import type { FastifyInstance } from "fastify";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const clientConfigs = vi.hoisted(() => [] as Array<Record<string, unknown>>);

vi.mock("@aws-sdk/client-s3", async (importOriginal) => {
	const actual = await importOriginal<typeof import("@aws-sdk/client-s3")>();
	class RecordingS3Client extends actual.S3Client {
		constructor(...args: ConstructorParameters<typeof actual.S3Client>) {
			super(...args);
			clientConfigs.push(args[0] as Record<string, unknown>);
		}
	}
	return { ...actual, S3Client: RecordingS3Client };
});

type Mode = "silent" | "ok" | "slow-read";

/** Loopback stand-in for S3: never answers, answers at once, or reads uploads slowly but steadily. */
async function startFakeS3() {
	const sockets = new Set<Socket>();
	const state = { mode: "silent" as Mode, puts: 0 };
	const server = http.createServer((req, res) => {
		if (state.mode === "silent") return;
		if (req.method === "HEAD") {
			res.writeHead(404).end();
			return;
		}
		state.puts++;
		const done = () => res.writeHead(200, { ETag: '"etag"' }).end();
		if (state.mode === "ok") {
			req.resume().on("end", done);
			return;
		}
		req.pause();
		const timer = setInterval(() => {
			while (req.read(256 * 1024) !== null);
		}, 10);
		req.on("end", () => {
			clearInterval(timer);
			done();
		});
	});
	server.on("connection", (socket) => {
		sockets.add(socket);
		socket.on("close", () => sockets.delete(socket));
	});
	await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
	const { port } = server.address() as AddressInfo;
	return {
		state,
		endpoint: `http://127.0.0.1:${port}`,
		close: () =>
			new Promise<void>((resolve) => {
				for (const socket of sockets) socket.destroy();
				server.close(() => resolve());
			}),
	};
}

function stubS3Env(endpoint = "http://127.0.0.1:1") {
	vi.stubEnv("S3_BUCKET", "bucket");
	vi.stubEnv("S3_ACCESS_KEY_ID", "key");
	vi.stubEnv("S3_SECRET_ACCESS_KEY", "secret");
	vi.stubEnv("S3_ENDPOINT", endpoint);
	vi.stubEnv("S3_PUBLIC_URL", "");
}

/** Fresh modules, so the endpoint (read at import) and the cached client follow the stubbed env. */
async function loadS3UploadService() {
	vi.resetModules();
	return (await import("../../src/services/S3UploadService")).S3UploadService;
}

async function elapsed<T>(work: Promise<T>): Promise<{ result: PromiseSettledResult<T>; ms: number }> {
	const startedAt = Date.now();
	const [result] = await Promise.allSettled([work]);
	return { result, ms: Date.now() - startedAt };
}

afterEach(() => {
	vi.unstubAllEnvs();
	vi.restoreAllMocks();
	clientConfigs.length = 0;
});

describe("S3 client timeouts", () => {
	it("builds the client with a 5 s connect and a 30 s socket-idle timeout by default", async () => {
		stubS3Env();
		vi.stubEnv("S3_CONNECT_TIMEOUT_MS", "");
		vi.stubEnv("S3_SOCKET_TIMEOUT_MS", "");
		const S3UploadService = await loadS3UploadService();

		S3UploadService["getClient"]();

		expect(clientConfigs.at(-1)?.requestHandler).toEqual({
			connectionTimeout: 5_000,
			socketTimeout: 30_000,
		});
	});

	it("takes both timeouts from the environment", async () => {
		stubS3Env();
		vi.stubEnv("S3_CONNECT_TIMEOUT_MS", "1234");
		vi.stubEnv("S3_SOCKET_TIMEOUT_MS", "5678");
		const S3UploadService = await loadS3UploadService();

		S3UploadService["getClient"]();

		expect(clientConfigs.at(-1)?.requestHandler).toEqual({
			connectionTimeout: 1_234,
			socketTimeout: 5_678,
		});
	});

	it("falls back to the defaults for 0 or garbage", async () => {
		stubS3Env();
		vi.stubEnv("S3_CONNECT_TIMEOUT_MS", "0");
		vi.stubEnv("S3_SOCKET_TIMEOUT_MS", "soon");
		const S3UploadService = await loadS3UploadService();

		S3UploadService["getClient"]();

		expect(clientConfigs.at(-1)?.requestHandler).toEqual({
			connectionTimeout: 5_000,
			socketTimeout: 30_000,
		});
	});
});

describe("S3 calls against an endpoint that stops answering", () => {
	let fakeS3: Awaited<ReturnType<typeof startFakeS3>>;

	beforeEach(async () => {
		fakeS3 = await startFakeS3();
		stubS3Env(fakeS3.endpoint);
		vi.stubEnv("S3_SOCKET_TIMEOUT_MS", "200");
	});

	afterEach(async () => {
		await fakeS3.close();
	});

	it("fails an upload once the socket goes quiet, after the SDK's retries", async () => {
		const S3UploadService = await loadS3UploadService();

		const { result, ms } = await elapsed(S3UploadService.upload(Buffer.from("x"), "a.pdf"));

		expect(result.status).toBe("rejected");
		const error = (result as PromiseRejectedResult).reason as Error;
		expect(error.name).toBe("TimeoutError");
		expect(error.message).toMatch(/200 ms of inactivity/);
		expect(ms).toBeLessThan(3_000);
	});

	it("does not cut an upload that runs longer than the timeout while bytes keep moving", async () => {
		fakeS3.state.mode = "slow-read";
		vi.stubEnv("S3_SOCKET_TIMEOUT_MS", "500");
		const S3UploadService = await loadS3UploadService();

		const { result, ms } = await elapsed(
			S3UploadService.upload(Buffer.alloc(64 * 1024 * 1024), "big.bin"),
		);

		expect(result).toEqual({ status: "fulfilled", value: expect.stringContaining("big.bin") });
		expect(fakeS3.state.puts).toBe(1);
		expect(ms).toBeGreaterThan(1_000);
	}, 20_000);

	describe("download routes", () => {
		let app: FastifyInstance;
		let harness: typeof import("../tester/DownloadHarness");

		beforeEach(async () => {
			vi.stubEnv("DOWNLOAD_JOB_SESSION_CONCURRENCY", "1");
			vi.stubEnv("DOWNLOAD_START_GRACE_MS", "50");
			vi.spyOn(console, "log").mockImplementation(() => {});
			vi.spyOn(console, "warn").mockImplementation(() => {});
			vi.resetModules();
			harness = await import("../tester/DownloadHarness");
			app = await harness.buildApp();
		});

		afterEach(async () => {
			await app.close();
		});

		async function post(url: string, body: object) {
			return (await app.inject({ method: "POST", url, payload: body })).json();
		}

		async function runJob(messageId: number) {
			const startedAt = Date.now();
			let view = (await post("/messages/StartDownloadAttachments", {
				sessionId: "sess-s3",
				peer: "456",
				messageId,
			})).data;
			while (view.status === "running" && Date.now() - startedAt < 5_000) {
				await new Promise((resolve) => setTimeout(resolve, 50));
				view = (await post("/messages/GetDownloadStatus", { jobId: view.jobId })).data;
			}
			return { view, ms: Date.now() - startedAt };
		}

		it("fails a background job on a hung upload and frees its session slot", async () => {
			harness.installTelegram({
				messages: [harness.documentMessage(7), harness.documentMessage(8)],
				autoFinish: true,
			});

			const failed = await runJob(7);

			expect(failed.view.status).toBe("failed");
			expect(failed.view.error.code).toBe(400);
			expect(failed.view.error.message).toMatch(/200 ms of inactivity/);
			expect(failed.ms).toBeLessThan(5_000);
			expect(console.warn).toHaveBeenCalledWith(
				expect.stringMatching(/job=.* outcome=failed code=400 .*inactivity/),
			);

			// The session allows one download at a time, so this runs only if the slot came back.
			fakeS3.state.mode = "ok";
			const next = await runJob(8);
			expect(next.view.status).toBe("done");
		}, 15_000);

		it("answers the sync route's error on a hung upload, well inside its budget", async () => {
			harness.installTelegram({ messages: [harness.documentMessage(7)], autoFinish: true });

			const startedAt = Date.now();
			const res = await app.inject({
				method: "POST",
				url: "/messages/DownloadAttachments",
				payload: { sessionId: "sess-s3", peer: "456", messageIds: [7] },
			});

			expect(res.statusCode).toBe(400);
			expect(res.json().message).toMatch(/200 ms of inactivity/);
			expect(Date.now() - startedAt).toBeLessThan(5_000);
		}, 15_000);
	});
});

describe("streamed document download", () => {
	const MIB = 1024 * 1024;
	const TELEGRAM_PART = 512 * 1024;
	let app: FastifyInstance;
	let harness: typeof import("../tester/DownloadHarness");
	let sent: Array<{ command: string; bodyBytes?: number }>;

	beforeEach(async () => {
		stubS3Env();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		vi.resetModules();
		harness = await import("../tester/DownloadHarness");
		const { S3UploadService } = await import("../../src/services/S3UploadService");
		sent = [];
		vi.spyOn(S3UploadService["getClient"](), "send").mockImplementation((async (command: {
			constructor: { name: string };
			input: { Body?: Uint8Array };
		}) => {
			const name = command.constructor.name;
			sent.push({ command: name, bodyBytes: command.input.Body?.byteLength });
			if (name === "HeadObjectCommand") throw Object.assign(new Error("NotFound"), { name: "NotFound" });
			if (name === "CreateMultipartUploadCommand") return { UploadId: "upload-1" };
			if (name === "UploadPartCommand") return { ETag: '"etag"' };
			return {};
		}) as never);
		app = await harness.buildApp();
	});

	afterEach(async () => {
		await app.close();
	});

	/** Streams `parts` Telegram-sized parts to outputFile, then settles with `end`. */
	function streamingTelegram(parts: number, end: () => Promise<void> = async () => {}) {
		const tg = harness.installTelegram({ messages: [harness.documentMessage(7)] });
		tg.downloadFile.mockImplementation((async (_location: unknown, opts: { outputFile?: { write(b: Buffer): Promise<void> } }) => {
			if (!opts.outputFile) throw new Error("downloadFile was asked for the whole file in one Buffer");
			for (let i = 0; i < parts; i++) await opts.outputFile.write(Buffer.alloc(TELEGRAM_PART, i));
			await end();
		}) as never);
	}

	const downloadAttachments = () =>
		app.inject({
			method: "POST",
			url: "/messages/DownloadAttachments",
			payload: { sessionId: "sess-s3", peer: "456", messageIds: [7] },
		});

	it("document download is never held whole in memory", async () => {
		streamingTelegram(24);

		const response = await downloadAttachments();

		expect(response.statusCode).toBe(200);
		const parts = sent.filter((s) => s.command === "UploadPartCommand").map((s) => s.bodyBytes ?? 0);
		expect(parts.length).toBeGreaterThan(1);
		for (const bytes of parts) expect(bytes).toBeLessThanOrEqual(5 * MIB + TELEGRAM_PART);
		expect(parts.reduce((a, b) => a + b, 0)).toBe(12 * MIB);
		expect(sent.some((s) => s.command === "PutObjectCommand")).toBe(false);
		expect(sent.at(-1)?.command).toBe("CompleteMultipartUploadCommand");
	});

	it("aborts the multipart upload and completes nothing when the download fails midway", async () => {
		streamingTelegram(12, async () => {
			throw Object.assign(new Error("400: FILE_REFERENCE_EXPIRED"), { code: 400, errorMessage: "FILE_REFERENCE_EXPIRED" });
		});

		const response = await downloadAttachments();

		expect(response.statusCode).toBe(400);
		await vi.waitFor(() => expect(sent.map((s) => s.command)).toContain("AbortMultipartUploadCommand"));
		expect(sent.map((s) => s.command)).toContain("UploadPartCommand");
		expect(sent.map((s) => s.command)).not.toContain("CompleteMultipartUploadCommand");
	});

	it("reports S3's own reason when it refuses a part while the download is still sending", async () => {
		const { S3UploadService } = await import("../../src/services/S3UploadService");
		const send = vi.mocked(S3UploadService["getClient"]().send);
		const answer = send.getMockImplementation() as unknown as (command: object) => Promise<unknown>;
		send.mockImplementation((async (command: object) => {
			const reply = await answer(command);
			if (command.constructor.name === "UploadPartCommand") {
				throw Object.assign(new Error("Access Denied by bucket policy"), { name: "AccessDenied" });
			}
			// The upload rejects only after this round trip; an instant answer would hide the body closing first.
			if (command.constructor.name === "AbortMultipartUploadCommand") {
				await new Promise((resolve) => setTimeout(resolve, 20));
			}
			return reply;
		}) as never);
		streamingTelegram(24);

		const response = await downloadAttachments();

		expect(response.statusCode).toBe(400);
		expect(response.json().message).toContain("Access Denied by bucket policy");
		expect(sent.map((s) => s.command)).toContain("AbortMultipartUploadCommand");
		expect(sent.map((s) => s.command)).not.toContain("CompleteMultipartUploadCommand");
	});
});

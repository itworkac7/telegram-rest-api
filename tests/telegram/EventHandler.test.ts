import bigInt from "big-integer";
import Fastify from "fastify";
import { createHash } from "node:crypto";
import { Api, errors, TelegramClient } from "teleproto";
import { LogLevel } from "teleproto/extensions/Logger";
import { StringSession } from "teleproto/sessions";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ChannelRoute } from "../../src/routes/channels/ChannelRoute";
import { MessageRoute } from "../../src/routes/message/MessageRoute";
import { DatabaseClient } from "../../src/database/DatabaseClient";
import { DeliveryDispatcher } from "../../src/services/DeliveryDispatcher";
import { EventHandler } from "../../src/telegram/EventHandler";
import { TelegramClientService } from "../../src/telegram/TelegramClientService";
import { TelegramSessionWatchdog } from "../../src/telegram/TelegramSessionWatchdog";
import { S3UploadService } from "../../src/services/S3UploadService";
import { UpdatePositionStore, type UpdateManagerInternals } from "../../src/telegram/UpdatePositionStore";

beforeEach(() => {
	vi.spyOn(UpdatePositionStore, "load").mockResolvedValue(null);
	vi.spyOn(UpdatePositionStore, "save").mockResolvedValue(undefined);
});

describe("outgoing Telegram replies", () => {
	it("forwards a text reply target into sent-message reconstruction", async () => {
		const app = Fastify();
		const route = new MessageRoute();
		const routeWithSession = route as unknown as {
			withTelegramSession: (
				sessionId: string,
				operation: (client: unknown) => Promise<unknown>,
			) => Promise<unknown>;
		};
		const captureSentResult = vi.fn().mockResolvedValue(undefined);
		const client = {
			getInputEntity: vi.fn().mockResolvedValue(
				new Api.InputPeerChat({ chatId: bigInt(5409940124) }),
			),
			invoke: vi.fn().mockResolvedValue(
				new Api.UpdateShortSentMessage({
					id: 3599,
					pts: 1,
					ptsCount: 1,
					date: 1785738169,
					out: true,
				}),
			),
		};

		vi.spyOn(routeWithSession, "withTelegramSession").mockImplementation(
			async (_sessionId, operation) =>
				operation({ getClient: () => client, captureSentResult } as never),
		);
		await route.register(app);

		await app.inject({
			method: "POST",
			url: "/messages/SendMessage",
			payload: {
				sessionId: "session-1",
				peer: "5409940124",
				message: "hahaha",
				replyToMsgId: 9152,
			},
		});

		expect(captureSentResult).toHaveBeenCalledWith(
			expect.any(Api.UpdateShortSentMessage),
			expect.objectContaining({ replyToMessageId: 9152 }),
		);
		await app.close();
	});

	it("reconstructs a compact basic-group acknowledgement with a reply header", () => {
		const handler = new EventHandler({} as never, "7920216818", "session-1");
		const updates = (
			handler as unknown as {
				buildSentUpdates: (result: unknown, context: unknown) => Api.TypeUpdate[];
			}
		).buildSentUpdates(
			new Api.UpdateShortSentMessage({
				id: 3599,
				pts: 1,
				ptsCount: 1,
				date: 1785738169,
				out: true,
			}),
			{
				peer: new Api.InputPeerChat({ chatId: bigInt(5409940124) }),
				message: "hahaha",
				replyToMessageId: 9152,
			},
		);

		const message = (updates[0] as Api.UpdateNewMessage).message as Api.Message;
		expect(message.replyTo?.replyToMsgId).toBe(9152);
	});

	it("preserves the reply header supplied by a full supergroup update", () => {
		const handler = new EventHandler({} as never, "7920216818", "session-1");
		const message = new Api.Message({
			id: 3599,
			peerId: new Api.PeerChannel({ channelId: bigInt(5409940124) }),
			message: "hahaha",
			date: 1785738169,
			out: true,
			replyTo: new Api.MessageReplyHeader({ replyToMsgId: 9152 }),
		});
		const update = new Api.UpdateNewChannelMessage({
			message,
			pts: 1,
			ptsCount: 1,
		});
		const updates = (
			handler as unknown as {
				buildSentUpdates: (result: unknown, context: unknown) => Api.TypeUpdate[];
			}
		).buildSentUpdates(
			new Api.Updates({
				updates: [update],
				users: [],
				chats: [],
				date: 1785738169,
				seq: 1,
			}),
			{},
		);

		expect(((updates[0] as Api.UpdateNewChannelMessage).message as Api.Message).replyTo?.replyToMsgId).toBe(9152);
	});
});

/**
 * Telegram never pushes an edit back to the session that made it, so an edit
 * sent through this API only reaches the editor's own channel if the RPC
 * response is captured, the same way a send is.
 */
describe("outgoing Telegram edits", () => {
	function editUpdates(edit: Api.TypeUpdate) {
		return new Api.Updates({ updates: [edit], users: [], chats: [], date: 1785738200, seq: 1 });
	}

	it("captures the EditMessage response for the editing session", async () => {
		const app = Fastify();
		const route = new MessageRoute();
		const routeWithSession = route as unknown as {
			withTelegramSession: (
				sessionId: string,
				operation: (client: unknown) => Promise<unknown>,
			) => Promise<unknown>;
		};
		const captureSentResult = vi.fn().mockResolvedValue(undefined);
		const peer = new Api.InputPeerChat({ chatId: bigInt(5409940124) });
		const response = editUpdates(
			new Api.UpdateEditMessage({
				message: new Api.Message({
					id: 3599,
					peerId: new Api.PeerChat({ chatId: bigInt(5409940124) }),
					message: "edited",
					date: 1785738169,
					editDate: 1785738200,
					out: true,
				}),
				pts: 1,
				ptsCount: 1,
			}),
		);
		const client = {
			getInputEntity: vi.fn().mockResolvedValue(peer),
			invoke: vi.fn().mockResolvedValue(response),
		};

		vi.spyOn(routeWithSession, "withTelegramSession").mockImplementation(
			async (_sessionId, operation) =>
				operation({ getClient: () => client, captureSentResult } as never),
		);
		await route.register(app);

		await app.inject({
			method: "POST",
			url: "/messages/EditMessage",
			payload: { sessionId: "session-1", peer: "5409940124", id: 3599, message: "edited" },
		});

		expect(captureSentResult).toHaveBeenCalledWith(response, { peer });
		await app.close();
	});

	it.each([
		["basic group", (message: Api.Message) => new Api.UpdateEditMessage({ message, pts: 1, ptsCount: 1 })],
		["supergroup", (message: Api.Message) => new Api.UpdateEditChannelMessage({ message, pts: 1, ptsCount: 1 })],
	])("keeps the %s edit update from the response", (_label, buildEdit) => {
		const handler = new EventHandler({} as never, "7920216818", "session-1");
		const edit = buildEdit(
			new Api.Message({
				id: 3599,
				peerId: new Api.PeerChat({ chatId: bigInt(5409940124) }),
				message: "edited",
				date: 1785738169,
				editDate: 1785738200,
				out: true,
			}),
		);

		const updates = (
			handler as unknown as {
				buildSentUpdates: (result: unknown, context: unknown) => Api.TypeUpdate[];
			}
		).buildSentUpdates(editUpdates(edit), {});

		expect(updates).toEqual([edit]);
	});
});

/**
 * Telegram never pushes a delete back to the session that made it, and the
 * delete RPCs return only AffectedMessages, so the delete update is rebuilt
 * from the request ids.
 */
describe("outgoing Telegram deletes", () => {
	const affected = new Api.messages.AffectedMessages({ pts: 10, ptsCount: 1 });

	function mockSession(route: unknown, client: unknown, captureSentResult: unknown) {
		const routeWithSession = route as {
			withTelegramSession: (
				sessionId: string,
				operation: (client: unknown) => Promise<unknown>,
			) => Promise<unknown>;
		};
		vi.spyOn(routeWithSession, "withTelegramSession").mockImplementation(
			async (_sessionId, operation) =>
				operation({ getClient: () => client, captureSentResult } as never),
		);
	}

	it("captures the messages.DeleteMessages response with the deleted ids", async () => {
		const app = Fastify();
		const route = new MessageRoute();
		const captureSentResult = vi.fn().mockResolvedValue(undefined);
		mockSession(route, { invoke: vi.fn().mockResolvedValue(affected) }, captureSentResult);
		await route.register(app);

		await app.inject({
			method: "POST",
			url: "/messages/DeleteMessages",
			payload: { sessionId: "session-1", id: ["9465"], revoke: true },
		});

		expect(captureSentResult).toHaveBeenCalledWith(affected, { peer: undefined, deletedIds: [9465] });
		await app.close();
	});

	it("captures the channels.DeleteMessages response with the channel peer", async () => {
		const app = Fastify();
		const route = new ChannelRoute();
		const captureSentResult = vi.fn().mockResolvedValue(undefined);
		mockSession(route, { invoke: vi.fn().mockResolvedValue(affected) }, captureSentResult);
		await route.register(app);

		await app.inject({
			method: "POST",
			url: "/channels/DeleteMessages",
			payload: { sessionId: "session-1", channelId: "1234567890", accessHash: "42", id: [9465] },
		});

		const [, context] = captureSentResult.mock.calls[0];
		expect(captureSentResult.mock.calls[0][0]).toBe(affected);
		expect(context.deletedIds).toEqual([9465]);
		expect(context.peer).toBeInstanceOf(Api.InputChannel);
		await app.close();
	});

	function build(context: unknown) {
		const handler = new EventHandler({} as never, "7920216818", "session-1");
		return (
			handler as unknown as {
				buildSentUpdates: (result: unknown, context: unknown) => Api.TypeUpdate[];
			}
		).buildSentUpdates(affected, context);
	}

	it("rebuilds UpdateDeleteMessages for a private chat or basic group", () => {
		const [update] = build({ peer: undefined, deletedIds: [9465] }) as Api.UpdateDeleteMessages[];

		expect(update).toBeInstanceOf(Api.UpdateDeleteMessages);
		expect(update.messages).toEqual([9465]);
	});

	it("rebuilds UpdateDeleteChannelMessages for a supergroup or channel", () => {
		const peer = new Api.InputChannel({ channelId: bigInt(1234567890), accessHash: bigInt(42) });
		const [update] = build({ peer, deletedIds: [9465] }) as Api.UpdateDeleteChannelMessages[];

		expect(update).toBeInstanceOf(Api.UpdateDeleteChannelMessages);
		expect(update.channelId.toString()).toBe("1234567890");
		expect(update.messages).toEqual([9465]);
	});
});

describe("forwarded update payload", () => {
	function stubPersistence() {
		const inserted: { raw_payload: string }[] = [];
		const d = {
			select: () => ({
				from: () => ({
					where: () => ({
						limit: () => [{ id: 7n, telegram_user_id: "7920216818" }],
					}),
				}),
			}),
			insert: () => ({
				values: (row: { raw_payload: string }) => {
					inserted.push(row);
				},
			}),
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: async (fn: (db: unknown) => unknown) => fn(d),
		} as never);
		vi.spyOn(DeliveryDispatcher, "wake").mockImplementation(() => undefined);
		return inserted;
	}

	const sessionString =
		"1BQANOTEuMTA4LjU2LjE1MgG7Ae4qk2Xr0vYwF9pLz3mHcQ8sJtNbKdWuVyEaRgTiOhPnMfCxZlBj5o7D1e6S2r4U0w9q8YkAv3hGxLsNpQmIcRtJbFuWyEzKdVa" +
		"Hg2Oi4Pn6Mf8Cx0Zl1Bj3o5D7e9S1r3U5w7q9YkAv1hGxLsNpQmIcRtJbFuWyEzKdVaHg2Oi4Pn6Mf8Cx0Zl1Bj3o5D7e9S1r3U5w7q9Yk=";
	const sessionHash = createHash("sha256").update(sessionString, "utf8").digest("hex");

	afterEach(() => vi.restoreAllMocks());

	it("stamps the receiving session hash on a realtime update", async () => {
		const inserted = stubPersistence();
		const handler = new EventHandler({ updateManager: { channels: new Map() } } as never, "7920216818", sessionString);

		(handler as unknown as { handleRawUpdate: (u: Api.TypeUpdate) => void }).handleRawUpdate(
			new Api.UpdateDeleteMessages({ messages: [9465], pts: 1, ptsCount: 1 }),
		);

		await vi.waitFor(() => expect(inserted).toHaveLength(1));
		const payload = JSON.parse(inserted[0].raw_payload);
		expect(payload.sessionHash).toBe(sessionHash);
		expect(payload).not.toHaveProperty("sessionId");
		expect(inserted[0].raw_payload).not.toContain(sessionString);
		expect(payload.receiverId).toEqual({ userId: "7920216818", className: "PeerUser" });
	});

	it("stamps the sending session hash on a captured sent message", async () => {
		const inserted = stubPersistence();
		const handler = new EventHandler({ updateManager: { channels: new Map() } } as never, "7920216818", sessionString);

		await handler.captureSentResult(
			new Api.UpdateShortSentMessage({ id: 3599, pts: 1, ptsCount: 1, date: 1785738169, out: true }),
			{ peer: new Api.InputPeerChat({ chatId: bigInt(5409940124) }), message: "hi" },
		);

		expect(inserted).toHaveLength(1);
		expect(JSON.parse(inserted[0].raw_payload).sessionHash).toBe(sessionHash);
		expect(inserted[0].raw_payload).not.toContain(sessionString);
	});
});

/**
 * A small photo lists [m, stripped i]; getFile with the trailing "i" fails, so
 * ingest and DownloadAttachments must both ask for "m".
 */
describe("small photo download", () => {
	afterEach(() => {
		vi.restoreAllMocks();
	});

	const smallPhoto = () =>
		new Api.Photo({
			id: bigInt(6170),
			accessHash: bigInt(42),
			fileReference: Buffer.from([7]),
			date: 1785738169,
			sizes: [
				new Api.PhotoSize({ type: "m", w: 85, h: 79, size: 2883 }),
				new Api.PhotoStrippedSize({ type: "i", bytes: Buffer.from([1, 40, 37, 0xaa]) }),
			],
			dcId: 5,
		});
	const photoMessage = (photo: Api.Photo) =>
		new Api.Message({
			id: 9200,
			peerId: new Api.PeerUser({ userId: bigInt(5409940124) }),
			message: "",
			date: 1785738169,
			media: new Api.MessageMediaPhoto({ photo }),
		});

	type HandlerInternals = {
		extractMediaFromUpdate: (update: unknown, all: boolean) => Array<{ rawInputJson: string }>;
		downloadFile: (rawInput: unknown) => Promise<Buffer>;
	};

	it("ingests the real size and downloads it with that thumbSize", async () => {
		const client = { downloadFile: vi.fn().mockResolvedValue(Buffer.from([0xff, 0xd8])) };
		const handler = new EventHandler(client as never, "7920216818", "session-1") as unknown as HandlerInternals;
		const update = new Api.UpdateNewMessage({ message: photoMessage(smallPhoto()), pts: 1, ptsCount: 1 });

		const [media] = handler.extractMediaFromUpdate(update, false);
		const rawInput = JSON.parse(media.rawInputJson);
		await handler.downloadFile(rawInput);

		expect(rawInput.thumbSize).toBe("m");
		expect(rawInput.inlineJpegBase64).toBeUndefined();
		const [location] = client.downloadFile.mock.calls[0];
		expect(location).toBeInstanceOf(Api.InputPhotoFileLocation);
		expect(location.thumbSize).toBe("m");
	});

	it("serves an inline-only photo from rawInput without calling Telegram", async () => {
		const client = { downloadFile: vi.fn() };
		const handler = new EventHandler(client as never, "7920216818", "session-1") as unknown as HandlerInternals;
		const photo = smallPhoto();
		photo.sizes = [photo.sizes[1]];
		const update = new Api.UpdateNewMessage({ message: photoMessage(photo), pts: 1, ptsCount: 1 });

		const [media] = handler.extractMediaFromUpdate(update, false);
		const buffer = await handler.downloadFile(JSON.parse(media.rawInputJson));

		expect(client.downloadFile).not.toHaveBeenCalled();
		expect([...buffer.subarray(0, 2)]).toEqual([0xff, 0xd8]);
	});

	async function downloadAttachments(downloadFile: ReturnType<typeof vi.fn>) {
		const app = Fastify();
		const route = new MessageRoute();
		const routeWithSession = route as unknown as {
			withTelegramSession: (
				sessionId: string,
				operation: (client: unknown) => Promise<unknown>,
			) => Promise<unknown>;
		};
		const client = {
			getInputEntity: vi.fn().mockResolvedValue(new Api.InputPeerUser({ userId: bigInt(5409940124), accessHash: bigInt(1) })),
			invoke: vi.fn().mockResolvedValue(
				new Api.messages.Messages({ messages: [photoMessage(smallPhoto())], chats: [], users: [], topics: [] }),
			),
			downloadFile,
		};
		vi.spyOn(routeWithSession, "withTelegramSession").mockImplementation(
			async (_sessionId, operation) => operation({ getClient: () => client } as never),
		);
		vi.spyOn(S3UploadService, "isConfigured").mockReturnValue(true);
		vi.spyOn(S3UploadService, "exists").mockResolvedValue(null);
		const upload = vi.spyOn(S3UploadService, "upload").mockResolvedValue("https://s3.test/photo.jpg");
		await route.register(app);

		const response = await app.inject({
			method: "POST",
			url: "/messages/DownloadAttachments",
			payload: { sessionId: "session-1", peer: "5409940124", messageIds: [9200] },
		});
		await app.close();
		return { response, upload };
	}

	it("DownloadAttachments fetches the real size", async () => {
		const downloadFile = vi.fn().mockResolvedValue(Buffer.from([0xff, 0xd8]));

		const { response, upload } = await downloadAttachments(downloadFile);

		expect(response.statusCode).toBe(200);
		expect(downloadFile.mock.calls[0][0].thumbSize).toBe("m");
		expect(upload).toHaveBeenCalledOnce();
	});

	it("DownloadAttachments reports the thumbSize it tried and keeps the Telegram code", async () => {
		const rpcError = Object.assign(new Error("FILE_REFERENCE_EXPIRED"), { code: 400 });
		const downloadFile = vi.fn().mockRejectedValue(rpcError);

		const { response } = await downloadAttachments(downloadFile);

		expect(response.statusCode).toBe(400);
		expect(response.json().message).toBe("photo 6170 thumbSize m: FILE_REFERENCE_EXPIRED");
	});
});

interface OfflineClient {
	client: TelegramClient;
	requests: unknown[];
}

function createOfflineClient(
	respond: (request: unknown, requestNumber: number) => unknown,
): OfflineClient {
	const client = new TelegramClient(new StringSession(""), 1, "hash", {});
	const requests = attachOfflineSender(client, respond);
	const updateManager = client.updateManager as unknown as {
		state: unknown;
		globalPts: { init: (pts: number) => void };
	};
	updateManager.state = { pts: 100, qts: 0, date: 1, seq: 0 };
	updateManager.globalPts.init(100);
	return { client, requests };
}

function attachOfflineSender(
	client: TelegramClient,
	respond: (request: unknown, requestNumber: number) => unknown,
): unknown[] {
	const requests: unknown[] = [];
	const internals = client as unknown as {
		_sender: unknown;
		_selfInputPeer: unknown;
		_connectedDeferred: { resolve: () => void };
		updateManager: { start: () => void };
	};
	internals._sender = {
		userDisconnected: false,
		isConnected: () => true,
		disconnect: async () => {},
		addStateToQueue: (state: {
			request: unknown;
			resolve: (value: unknown) => void;
			reject: (reason: unknown) => void;
		}) => {
			requests.push(state.request);
			void Promise.resolve(respond(state.request, requests.length)).then(
				state.resolve,
				state.reject,
			);
		},
	};
	internals._selfInputPeer = new Api.InputPeerUser({
		userId: bigInt(1),
		accessHash: bigInt(0),
	});
	internals._connectedDeferred.resolve();
	internals.updateManager.start();
	return requests;
}

function incomingShortMessage(pts: number): Api.UpdateShortMessage {
	return new Api.UpdateShortMessage({
		id: pts,
		userId: bigInt(5),
		message: "hello",
		pts,
		ptsCount: 1,
		date: 1,
	});
}

const emptyDialogs = new Api.messages.Dialogs({
	dialogs: [],
	messages: [],
	chats: [],
	users: [],
});

async function startHandler(
	client: TelegramClient,
	reportSessionProblem: ConstructorParameters<typeof EventHandler>[3] = vi.fn(),
): Promise<EventHandler> {
	const handler = new EventHandler(client, "7920216818", "session-1", reportSessionProblem);
	const started = handler.start();
	await vi.advanceTimersByTimeAsync(5000);
	await started;
	return handler;
}

function spyOnPersist(): Api.TypeUpdate[] {
	const persisted: Api.TypeUpdate[] = [];
	vi.spyOn(
		EventHandler.prototype as unknown as {
			persistUpdate: (update: Api.TypeUpdate) => Promise<void>;
		},
		"persistUpdate",
	).mockImplementation(async (update) => {
		persisted.push(update);
	});
	return persisted;
}

describe("catch-up deadline", () => {
	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	function catchUpRequests(requests: unknown[]): unknown[] {
		return requests.filter((request) => request instanceof Api.updates.GetDifference);
	}

	it("delivers a message again after a lost catch-up reply times out", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const persisted = spyOnPersist();
		const { client, requests } = createOfflineClient((request) => {
			if (request instanceof Api.updates.GetDifference) {
				return catchUpRequests(requests).length === 1
					? new Promise(() => {})
					: new Api.updates.DifferenceEmpty({ date: 2, seq: 0 });
			}
			return emptyDialogs;
		});
		const handler = await startHandler(client);

		void client.updateManager.catchUp();
		await vi.advanceTimersByTimeAsync(1000);
		client.updateManager.onUpdates(incomingShortMessage(101));
		await vi.advanceTimersByTimeAsync(1000);
		expect(persisted).toHaveLength(0);

		await vi.advanceTimersByTimeAsync(125_000);
		client.updateManager.onUpdates(incomingShortMessage(101));
		await vi.advanceTimersByTimeAsync(1000);

		expect(persisted).toHaveLength(1);
		expect(catchUpRequests(requests)).toHaveLength(2);
		handler.stop();
	});

	it("leaves a catch-up reply that arrives in time untouched", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client, requests } = createOfflineClient((request) =>
			request instanceof Api.updates.GetDifference
				? new Api.updates.DifferenceEmpty({ date: 2, seq: 0 })
				: emptyDialogs,
		);
		const handler = await startHandler(client);

		await client.updateManager.catchUp();
		await vi.advanceTimersByTimeAsync(300_000);

		expect(catchUpRequests(requests)).toHaveLength(1);
		expect(warnSpy).not.toHaveBeenCalled();
		handler.stop();
	});

	it("ignores a reply that arrives after the deadline", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const unhandled = vi.fn();
		process.on("unhandledRejection", unhandled);
		let answerLate: (reply: unknown) => void = () => {};
		const { client, requests } = createOfflineClient((request) => {
			if (request instanceof Api.updates.GetDifference) {
				return catchUpRequests(requests).length === 1
					? new Promise((resolve) => {
							answerLate = resolve;
						})
					: new Api.updates.DifferenceEmpty({ date: 2, seq: 0 });
			}
			return emptyDialogs;
		});
		const handler = await startHandler(client);

		void client.updateManager.catchUp();
		await vi.advanceTimersByTimeAsync(125_000);
		answerLate(new Api.updates.DifferenceEmpty({ date: 3, seq: 0 }));
		await vi.advanceTimersByTimeAsync(5000);

		expect(catchUpRequests(requests)).toHaveLength(2);
		expect(unhandled).not.toHaveBeenCalled();
		process.off("unhandledRejection", unhandled);
		handler.stop();
	});

	it("passes other requests through without a deadline", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client } = createOfflineClient((request) =>
			request instanceof Api.updates.GetState
				? new Promise(() => {})
				: emptyDialogs,
		);
		const handler = await startHandler(client);

		void client.api.updates.getState();
		await vi.advanceTimersByTimeAsync(300_000);

		expect(warnSpy).not.toHaveBeenCalled();
		handler.stop();
	});

	it("logs one line when the catch-up reply is lost", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client } = createOfflineClient((request) =>
			request instanceof Api.updates.GetDifference
				? new Promise(() => {})
				: emptyDialogs,
		);
		const handler = await startHandler(client);

		void client.updateManager.catchUp();
		await vi.advanceTimersByTimeAsync(125_000);

		expect(warnSpy).toHaveBeenCalledTimes(1);
		expect(warnSpy).toHaveBeenCalledWith(
			"[EventHandler] Catch-up reply lost for user 7920216818 after 120000ms — retrying",
		);
		handler.stop();
	});

	it("logs a repeated lost catch-up reply once per ten minutes", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client, requests } = createOfflineClient((request) =>
			request instanceof Api.updates.GetDifference
				? new Promise(() => {})
				: emptyDialogs,
		);
		const handler = await startHandler(client);

		for (let attempt = 0; attempt < 3; attempt++) {
			void client.updateManager.catchUp();
			await vi.advanceTimersByTimeAsync(125_000);
		}

		expect(catchUpRequests(requests).length).toBeGreaterThan(2);
		expect(warnSpy).toHaveBeenCalledTimes(1);

		await vi.advanceTimersByTimeAsync(10 * 60_000);
		void client.updateManager.catchUp();
		await vi.advanceTimersByTimeAsync(125_000);

		expect(warnSpy).toHaveBeenCalledTimes(2);
		handler.stop();
	});

	it("reports a lost catch-up after the second reply in a row is lost, not after the first", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const reportSessionProblem = vi.fn();
		const { client } = createOfflineClient((request) =>
			request instanceof Api.updates.GetDifference ? new Promise(() => {}) : emptyDialogs,
		);
		const handler = await startHandler(client, reportSessionProblem);

		void client.updateManager.catchUp();
		await vi.advanceTimersByTimeAsync(121_000);

		expect(reportSessionProblem).not.toHaveBeenCalled();

		await vi.advanceTimersByTimeAsync(124_000);

		expect(reportSessionProblem).toHaveBeenCalledTimes(1);
		expect(reportSessionProblem).toHaveBeenCalledWith(
			"catch_up_lost",
			expect.objectContaining({ message: "Catch-up reply lost 2 times in a row" }),
			"updates.GetDifference",
		);
		handler.stop();
	});

	it("starts counting lost catch-up replies again after a reply arrives in time", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const reportSessionProblem = vi.fn();
		const { client, requests } = createOfflineClient((request) => {
			if (!(request instanceof Api.updates.GetDifference)) return emptyDialogs;
			return catchUpRequests(requests).length === 2
				? new Api.updates.DifferenceEmpty({ date: 2, seq: 0 })
				: new Promise(() => {});
		});
		const handler = await startHandler(client, reportSessionProblem);

		void client.updateManager.catchUp();
		await vi.advanceTimersByTimeAsync(140_000);
		void client.updateManager.catchUp();
		await vi.advanceTimersByTimeAsync(121_000);

		expect(catchUpRequests(requests).length).toBeGreaterThanOrEqual(3);
		expect(reportSessionProblem).not.toHaveBeenCalled();
		handler.stop();
	});

	it("reports again after two more lost catch-up replies following a report", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const reportSessionProblem = vi.fn();
		const { client } = createOfflineClient((request) =>
			request instanceof Api.updates.GetDifference ? new Promise(() => {}) : emptyDialogs,
		);
		const handler = await startHandler(client, reportSessionProblem);

		void client.updateManager.catchUp();
		await vi.advanceTimersByTimeAsync(365_000);

		expect(reportSessionProblem).toHaveBeenCalledTimes(1);

		await vi.advanceTimersByTimeAsync(125_000);

		expect(reportSessionProblem).toHaveBeenCalledTimes(2);
		handler.stop();
	});

	it("restores the client functions on stop", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const { client } = createOfflineClient(() => emptyDialogs);
		const originalInvoke = client.invoke;
		const handler = await startHandler(client);
		expect(client.invoke).not.toBe(originalInvoke);

		handler.stop();

		expect(client.invoke).toBe(originalInvoke);
	});
});

describe("supergroup lookup", () => {
	const GROUP_ID = 1234567890;
	const OTHER_GROUP_ID = 987654321;

	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	function supergroup(channelId: number): Api.Channel {
		return new Api.Channel({
			id: bigInt(channelId),
			accessHash: bigInt(777),
			title: "group",
			photo: new Api.ChatPhotoEmpty(),
			date: 1,
			megagroup: true,
		});
	}

	function createClientWithUnknownGroups(
		knownAfterReload: number[],
		respondChannelDifference: (requestNumber: number) => unknown = () =>
			new Api.updates.ChannelDifferenceEmpty({ final: true, pts: 20 }),
	): OfflineClient {
		const offline = createOfflineClient((request) => {
			if (request instanceof Api.messages.GetDialogs) {
				return new Api.messages.Dialogs({
					dialogs: [],
					messages: [],
					chats:
						offline.requests.filter((sent) => sent instanceof Api.messages.GetDialogs)
							.length > 1
							? knownAfterReload.map(supergroup)
							: [],
					users: [],
				});
			}
			if (request instanceof Api.channels.GetChannels) {
				return Promise.reject(
					Object.assign(new Error("CHANNEL_INVALID"), {
						errorMessage: "CHANNEL_INVALID",
					}),
				);
			}
			if (request instanceof Api.updates.GetChannelDifference) {
				return respondChannelDifference(
					offline.requests.filter(
						(sent) => sent instanceof Api.updates.GetChannelDifference,
					).length,
				);
			}
			return emptyDialogs;
		});
		offline.client.setLogLevel(LogLevel.NONE);
		return offline;
	}

	async function triggerChannelDifference(
		client: TelegramClient,
		channelId: number,
		firstPts: number,
	): Promise<void> {
		client.updateManager.onUpdates(
			new Api.UpdateShort({
				update: new Api.UpdateChannelTooLong({ channelId: bigInt(channelId), pts: firstPts }),
				date: 1,
			}),
		);
		client.updateManager.onUpdates(
			new Api.UpdateShort({
				update: new Api.UpdateChannelTooLong({
					channelId: bigInt(channelId),
					pts: firstPts + 10,
				}),
				date: 1,
			}),
		);
		await vi.advanceTimersByTimeAsync(1000);
	}

	function sent(requests: unknown[], requestClass: new (...args: never[]) => unknown): number {
		return requests.filter((request) => request instanceof requestClass).length;
	}

	it("resolves a supergroup after reloading dialogs", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const { client, requests } = createClientWithUnknownGroups([GROUP_ID]);
		const handler = await startHandler(client);

		await triggerChannelDifference(client, GROUP_ID, 10);

		expect(sent(requests, Api.channels.GetChannels)).toBe(1);
		expect(sent(requests, Api.messages.GetDialogs)).toBe(2);
		expect(sent(requests, Api.updates.GetChannelDifference)).toBe(1);
		handler.stop();
	});

	it("reloads dialogs once per group per interval", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client, requests } = createClientWithUnknownGroups([]);
		const handler = await startHandler(client);

		await triggerChannelDifference(client, GROUP_ID, 10);
		await triggerChannelDifference(client, GROUP_ID, 30);
		expect(sent(requests, Api.messages.GetDialogs)).toBe(2);

		await vi.advanceTimersByTimeAsync(11 * 60_000);
		await triggerChannelDifference(client, GROUP_ID, 50);
		expect(sent(requests, Api.messages.GetDialogs)).toBe(3);
		handler.stop();
	});

	it("runs one dialog reload at a time for the account", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		let finishReload: () => void = () => {};
		const { client, requests } = createOfflineClient((request) => {
			if (request instanceof Api.messages.GetDialogs) {
				return sent(requests, Api.messages.GetDialogs) > 1
					? new Promise((resolve) => {
							finishReload = () => resolve(emptyDialogs);
						})
					: emptyDialogs;
			}
			if (request instanceof Api.channels.GetChannels) {
				return Promise.reject(
					Object.assign(new Error("CHANNEL_INVALID"), {
						errorMessage: "CHANNEL_INVALID",
					}),
				);
			}
			return emptyDialogs;
		});
		client.setLogLevel(LogLevel.NONE);
		const handler = await startHandler(client);

		await triggerChannelDifference(client, GROUP_ID, 10);
		await triggerChannelDifference(client, OTHER_GROUP_ID, 10);
		finishReload();
		await vi.advanceTimersByTimeAsync(1000);

		expect(sent(requests, Api.messages.GetDialogs)).toBe(2);
		handler.stop();
	});

	it("resolves two unknown groups with one dialog reload", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		let finishReload: () => void = () => {};
		const { client, requests } = createOfflineClient((request) => {
			if (request instanceof Api.messages.GetDialogs) {
				return sent(requests, Api.messages.GetDialogs) > 1
					? new Promise((resolve) => {
							finishReload = () =>
								resolve(
									new Api.messages.Dialogs({
										dialogs: [],
										messages: [],
										chats: [supergroup(GROUP_ID), supergroup(OTHER_GROUP_ID)],
										users: [],
									}),
								);
						})
					: emptyDialogs;
			}
			if (request instanceof Api.channels.GetChannels) {
				return Promise.reject(
					Object.assign(new Error("CHANNEL_INVALID"), {
						errorMessage: "CHANNEL_INVALID",
					}),
				);
			}
			if (request instanceof Api.updates.GetChannelDifference) {
				return new Api.updates.ChannelDifferenceEmpty({ final: true, pts: 20 });
			}
			return emptyDialogs;
		});
		client.setLogLevel(LogLevel.NONE);
		const handler = await startHandler(client);

		await triggerChannelDifference(client, GROUP_ID, 10);
		await triggerChannelDifference(client, OTHER_GROUP_ID, 10);
		finishReload();
		await vi.advanceTimersByTimeAsync(1000);

		expect(sent(requests, Api.messages.GetDialogs)).toBe(2);
		expect(sent(requests, Api.updates.GetChannelDifference)).toBe(2);
		handler.stop();
	});

	it("logs once when the group stays unresolved", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client } = createClientWithUnknownGroups([]);
		const handler = await startHandler(client);

		await triggerChannelDifference(client, GROUP_ID, 10);
		await triggerChannelDifference(client, GROUP_ID, 30);

		expect(warnSpy).toHaveBeenCalledTimes(1);
		expect(warnSpy).toHaveBeenCalledWith(
			`[EventHandler] Supergroup ${GROUP_ID} not resolvable for user 7920216818 — updates of this group are skipped`,
		);
		handler.stop();
	});

	it("logs the unresolved line once per group within ten minutes, including groups that joined a running reload", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		const thirdGroupId = 555555555;
		let finishReload: () => void = () => {};
		const { client, requests } = createOfflineClient((request) => {
			if (request instanceof Api.messages.GetDialogs) {
				return sent(requests, Api.messages.GetDialogs) === 2
					? new Promise((resolve) => {
							finishReload = () => resolve(emptyDialogs);
						})
					: emptyDialogs;
			}
			if (request instanceof Api.channels.GetChannels) {
				return Promise.reject(
					Object.assign(new Error("CHANNEL_INVALID"), {
						errorMessage: "CHANNEL_INVALID",
					}),
				);
			}
			return emptyDialogs;
		});
		client.setLogLevel(LogLevel.NONE);
		const handler = await startHandler(client);
		const groupIds = [GROUP_ID, OTHER_GROUP_ID, thirdGroupId];

		for (const groupId of groupIds) await triggerChannelDifference(client, groupId, 10);
		finishReload();
		await vi.advanceTimersByTimeAsync(1000);
		for (const groupId of groupIds) await triggerChannelDifference(client, groupId, 30);

		for (const groupId of groupIds) {
			const groupLines = warnSpy.mock.calls.filter(([line]) =>
				String(line).includes(`Supergroup ${groupId} not resolvable`),
			);
			expect(groupLines).toHaveLength(1);
		}
		handler.stop();
	});

	it("does not reload dialogs or log when a route request cannot find a supergroup", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client, requests } = createClientWithUnknownGroups([]);
		const handler = await startHandler(client);

		await expect(
			client.getEntity(new Api.PeerChannel({ channelId: bigInt(GROUP_ID) })),
		).rejects.toThrow();

		expect(sent(requests, Api.messages.GetDialogs)).toBe(1);
		expect(warnSpy).not.toHaveBeenCalled();
		handler.stop();
	});

	it("logs one line when the dialog reload fails", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const warnSpy = vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client, requests } = createOfflineClient((request) => {
			if (request instanceof Api.messages.GetDialogs) {
				return sent(requests, Api.messages.GetDialogs) > 1
					? Promise.reject(new Error("reload exploded"))
					: emptyDialogs;
			}
			if (request instanceof Api.channels.GetChannels) {
				return Promise.reject(
					Object.assign(new Error("CHANNEL_INVALID"), {
						errorMessage: "CHANNEL_INVALID",
					}),
				);
			}
			return emptyDialogs;
		});
		client.setLogLevel(LogLevel.NONE);
		const handler = await startHandler(client);

		await triggerChannelDifference(client, GROUP_ID, 10);
		await triggerChannelDifference(client, GROUP_ID, 30);

		expect(sent(requests, Api.messages.GetDialogs)).toBe(2);
		expect(warnSpy).toHaveBeenCalledTimes(1);
		expect(warnSpy).toHaveBeenCalledWith(
			"[EventHandler] Dialog reload failed for user 7920216818: reload exploded",
		);
		handler.stop();
	});

	it("allows another dialog reload after a reload that never answers times out", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client, requests } = createOfflineClient((request) => {
			if (request instanceof Api.messages.GetDialogs) {
				return sent(requests, Api.messages.GetDialogs) === 2
					? new Promise(() => {})
					: emptyDialogs;
			}
			if (request instanceof Api.channels.GetChannels) {
				return Promise.reject(
					Object.assign(new Error("CHANNEL_INVALID"), {
						errorMessage: "CHANNEL_INVALID",
					}),
				);
			}
			return emptyDialogs;
		});
		client.setLogLevel(LogLevel.NONE);
		const handler = await startHandler(client);

		await triggerChannelDifference(client, GROUP_ID, 10);
		await triggerChannelDifference(client, OTHER_GROUP_ID, 10);
		expect(sent(requests, Api.messages.GetDialogs)).toBe(2);

		await vi.advanceTimersByTimeAsync(125_000);
		await triggerChannelDifference(client, OTHER_GROUP_ID, 30);

		expect(sent(requests, Api.messages.GetDialogs)).toBe(3);
		handler.stop();
	});

	it("delivers a later supergroup message after a lost channel difference reply times out", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const persisted = spyOnPersist();
		const { client, requests } = createClientWithUnknownGroups(
			[GROUP_ID],
			(requestNumber) =>
				requestNumber === 1
					? new Promise(() => {})
					: new Api.updates.ChannelDifference({
							final: true,
							pts: 30,
							newMessages: [
								new Api.Message({
									id: 55,
									peerId: new Api.PeerChannel({ channelId: bigInt(GROUP_ID) }),
									message: "hello",
									date: 1,
								}),
							],
							otherUpdates: [],
							chats: [supergroup(GROUP_ID)],
							users: [],
						}),
		);
		const handler = await startHandler(client);

		await triggerChannelDifference(client, GROUP_ID, 10);
		expect(sent(requests, Api.updates.GetChannelDifference)).toBe(1);
		expect(persisted).toHaveLength(0);

		await vi.advanceTimersByTimeAsync(125_000 + 120_000);
		await triggerChannelDifference(client, GROUP_ID, 50);

		expect(sent(requests, Api.updates.GetChannelDifference)).toBeGreaterThan(1);
		expect(persisted).toHaveLength(1);
		handler.stop();
	});

	it("restores the supergroup lookup on stop and never replaces the client lookup", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const { client } = createOfflineClient(() => emptyDialogs);
		const updateManager = client.updateManager as unknown as { resolveChannel: unknown };
		const originalGetInputEntity = client.getInputEntity;
		const originalResolveChannel = updateManager.resolveChannel;
		const handler = await startHandler(client);
		expect(updateManager.resolveChannel).not.toBe(originalResolveChannel);
		expect(client.getInputEntity).toBe(originalGetInputEntity);

		handler.stop();

		expect(updateManager.resolveChannel).toBe(originalResolveChannel);
		expect(client.getInputEntity).toBe(originalGetInputEntity);
	});
});

describe("session problems found on an API call", () => {
	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	function telegramError(errorMessage: string, code: number): Error {
		return Object.assign(new Error(`RPCError ${code}: ${errorMessage}`), { errorMessage, code });
	}

	function sendMessageRequest(): Api.messages.SendMessage {
		return new Api.messages.SendMessage({ peer: new Api.InputPeerSelf(), message: "hello" });
	}

	async function startReportingHandler(answer: (request: unknown, dcId?: number) => Promise<unknown>) {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const { client } = createOfflineClient(() => emptyDialogs);
		const invoke = vi.fn((request: unknown, dcId?: number) =>
			request instanceof Api.messages.GetDialogs ? Promise.resolve(emptyDialogs) : answer(request, dcId),
		);
		client.invoke = invoke as never;
		const reportSessionProblem = vi.fn();
		const handler = new EventHandler(client, "7920216818", "session-1", reportSessionProblem);
		const started = handler.start();
		await vi.advanceTimersByTimeAsync(5000);
		await started;
		return { client, handler, invoke, reportSessionProblem };
	}

	it("reports a logged out session once with the request name and hands the caller the same rejection", async () => {
		const error = telegramError("SESSION_REVOKED", 401);
		const { client, handler, reportSessionProblem } = await startReportingHandler(() => Promise.reject(error));

		const rejection = await client.invoke(sendMessageRequest()).catch((caught: unknown) => caught);
		await vi.advanceTimersByTimeAsync(0);

		expect(rejection).toBe(error);
		expect(reportSessionProblem).toHaveBeenCalledTimes(1);
		expect(reportSessionProblem).toHaveBeenCalledWith("logged_out", error, "messages.SendMessage");
		handler.stop();
	});

	it("reports a frozen account", async () => {
		const error = telegramError("FROZEN_METHOD_INVALID", 420);
		const { client, handler, reportSessionProblem } = await startReportingHandler(() => Promise.reject(error));

		const rejection = await client.invoke(sendMessageRequest()).catch((caught: unknown) => caught);
		await vi.advanceTimersByTimeAsync(0);

		expect(rejection).toBe(error);
		expect(reportSessionProblem).toHaveBeenCalledWith("frozen", error, "messages.SendMessage");
		handler.stop();
	});

	it("does not report an error that says nothing about the account", async () => {
		const error = telegramError("PEER_ID_INVALID", 400);
		const { client, handler, reportSessionProblem } = await startReportingHandler(() => Promise.reject(error));

		await expect(client.invoke(sendMessageRequest())).rejects.toBe(error);
		await vi.advanceTimersByTimeAsync(0);

		expect(reportSessionProblem).not.toHaveBeenCalled();
		handler.stop();
	});

	it("does not report a call that succeeds", async () => {
		const { client, handler, reportSessionProblem } = await startReportingHandler(() => Promise.resolve({}));

		await expect(client.invoke(sendMessageRequest())).resolves.toEqual({});
		await vi.advanceTimersByTimeAsync(0);

		expect(reportSessionProblem).not.toHaveBeenCalled();
		handler.stop();
	});

	it("does not report a call sent to another data center", async () => {
		const error = telegramError("SESSION_REVOKED", 401);
		const { client, handler, invoke, reportSessionProblem } = await startReportingHandler(() =>
			Promise.reject(error),
		);

		await expect(client.invoke(sendMessageRequest(), 2)).rejects.toBe(error);
		await vi.advanceTimersByTimeAsync(0);

		expect(invoke).toHaveBeenCalledWith(expect.any(Api.messages.SendMessage), 2);
		expect(reportSessionProblem).not.toHaveBeenCalled();
		handler.stop();
	});

	it("leaves no unhandled rejection behind when the call is rejected", async () => {
		const unhandled = vi.fn();
		process.on("unhandledRejection", unhandled);
		const error = telegramError("SESSION_REVOKED", 401);
		const { client, handler, reportSessionProblem } = await startReportingHandler(() => Promise.reject(error));

		await client.invoke(sendMessageRequest()).catch(() => {});
		await vi.advanceTimersByTimeAsync(1000);

		expect(reportSessionProblem).toHaveBeenCalledTimes(1);
		expect(unhandled).not.toHaveBeenCalled();
		process.off("unhandledRejection", unhandled);
		handler.stop();
	});

	it("keeps the caller's rejection when the report itself throws", async () => {
		const unhandled = vi.fn();
		process.on("unhandledRejection", unhandled);
		const error = telegramError("SESSION_REVOKED", 401);
		const { client, handler, reportSessionProblem } = await startReportingHandler(() => Promise.reject(error));
		reportSessionProblem.mockImplementation(() => {
			throw new Error("listener broke");
		});

		await expect(client.invoke(sendMessageRequest())).rejects.toBe(error);
		await vi.advanceTimersByTimeAsync(1000);

		expect(unhandled).not.toHaveBeenCalled();
		process.off("unhandledRejection", unhandled);
		handler.stop();
	});

	function floodWait(seconds: number): Error {
		return new errors.FloodWaitError({ request: sendMessageRequest(), capture: seconds });
	}

	function rateLimitLines(warnSpy: ReturnType<typeof vi.spyOn>): string[] {
		return warnSpy.mock.calls.map(([line]) => String(line)).filter((line) => line.includes("Rate limited"));
	}

	it("logs one line with the user, the request and the seconds when a call is rate limited, and hands the caller the same rejection", async () => {
		const error = floodWait(200);
		const { client, handler, reportSessionProblem } = await startReportingHandler(() => Promise.reject(error));
		const warnSpy = vi.spyOn(console, "warn");

		const rejection = await client.invoke(sendMessageRequest()).catch((caught: unknown) => caught);
		await vi.advanceTimersByTimeAsync(0);

		expect(rejection).toBe(error);
		expect(rateLimitLines(warnSpy)).toEqual([
			"[EventHandler] Rate limited user=7920216818 request=messages.SendMessage seconds=200",
		]);
		expect(JSON.stringify(warnSpy.mock.calls)).not.toContain("session-1");
		expect(reportSessionProblem).not.toHaveBeenCalled();
		handler.stop();
	});

	it("logs a line for each rate limited call", async () => {
		const { client, handler } = await startReportingHandler(() => Promise.reject(floodWait(90)));
		const warnSpy = vi.spyOn(console, "warn");

		await client.invoke(sendMessageRequest()).catch(() => {});
		await client.invoke(sendMessageRequest()).catch(() => {});
		await vi.advanceTimersByTimeAsync(0);

		expect(rateLimitLines(warnSpy)).toHaveLength(2);
		handler.stop();
	});

	it("logs no rate limit line for a call sent to another data center", async () => {
		const { client, handler } = await startReportingHandler(() => Promise.reject(floodWait(200)));
		const warnSpy = vi.spyOn(console, "warn");

		await client.invoke(sendMessageRequest(), 2).catch(() => {});
		await vi.advanceTimersByTimeAsync(0);

		expect(rateLimitLines(warnSpy)).toHaveLength(0);
		handler.stop();
	});

	it("logs no rate limit line for an error that is not a rate limit", async () => {
		const { client, handler } = await startReportingHandler(() =>
			Promise.reject(telegramError("PEER_ID_INVALID", 400)),
		);
		const warnSpy = vi.spyOn(console, "warn");

		await client.invoke(sendMessageRequest()).catch(() => {});
		await vi.advanceTimersByTimeAsync(0);

		expect(rateLimitLines(warnSpy)).toHaveLength(0);
		handler.stop();
	});

	it("logs no rate limit line for a 420 error that is not a FloodWaitError", async () => {
		const { client, handler } = await startReportingHandler(() =>
			Promise.reject(telegramError("FLOOD_WAIT_200", 420)),
		);
		const warnSpy = vi.spyOn(console, "warn");

		await client.invoke(sendMessageRequest()).catch(() => {});
		await vi.advanceTimersByTimeAsync(0);

		expect(rateLimitLines(warnSpy)).toHaveLength(0);
		handler.stop();
	});

	it("does not report a call made after the handler stopped", async () => {
		const error = telegramError("SESSION_REVOKED", 401);
		const { client, handler, reportSessionProblem } = await startReportingHandler(() => Promise.reject(error));

		handler.stop();
		await expect(client.invoke(sendMessageRequest())).rejects.toBe(error);
		await vi.advanceTimersByTimeAsync(0);

		expect(reportSessionProblem).not.toHaveBeenCalled();
	});
});

describe("update position", () => {
	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	function deferred() {
		let resolve!: () => void;
		let reject!: (error: unknown) => void;
		const promise = new Promise<void>((settle, fail) => {
			resolve = settle;
			reject = fail;
		});
		return { promise, resolve, reject };
	}

	function holdPersists() {
		const pending: ReturnType<typeof deferred>[] = [];
		vi.spyOn(
			EventHandler.prototype as unknown as { persistUpdate: () => Promise<void> },
			"persistUpdate",
		).mockImplementation(() => {
			const persist = deferred();
			pending.push(persist);
			return persist.promise;
		});
		return pending;
	}

	it("saves the position only once the updates before it are stored", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const pending = holdPersists();
		const { client } = createOfflineClient(() => emptyDialogs);
		const handler = await startHandler(client);

		client.updateManager.onUpdates(incomingShortMessage(101));
		client.updateManager.onUpdates(incomingShortMessage(102));
		await vi.advanceTimersByTimeAsync(10);
		expect(pending).toHaveLength(2);

		pending[0].resolve();
		await vi.advanceTimersByTimeAsync(10);
		expect(UpdatePositionStore.save).not.toHaveBeenCalled();

		pending[1].resolve();
		await vi.advanceTimersByTimeAsync(10);
		expect(UpdatePositionStore.save).toHaveBeenLastCalledWith(
			"session-1",
			expect.objectContaining({ pts: 102 }),
		);
		handler.stop();
	});

	it("does not save the position past an update that failed to store", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "error").mockImplementation(() => {});
		const pending = holdPersists();
		const { client } = createOfflineClient(() => emptyDialogs);
		const handler = await startHandler(client);

		client.updateManager.onUpdates(incomingShortMessage(101));
		await vi.advanceTimersByTimeAsync(10);
		pending[0].reject(new Error("database down"));
		await vi.advanceTimersByTimeAsync(10);
		expect(UpdatePositionStore.save).not.toHaveBeenCalled();

		client.updateManager.onUpdates(incomingShortMessage(102));
		await vi.advanceTimersByTimeAsync(10);
		pending[1].resolve();
		await vi.advanceTimersByTimeAsync(10);
		expect(UpdatePositionStore.save).toHaveBeenCalledTimes(1);
		handler.stop();
	});

	it("drains by waiting for the updates in flight and then saving the position", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const pending = holdPersists();
		const { client } = createOfflineClient(() => emptyDialogs);
		const handler = await startHandler(client);
		client.updateManager.onUpdates(incomingShortMessage(101));
		await vi.advanceTimersByTimeAsync(10);

		let drained = false;
		void handler.drain().then(() => {
			drained = true;
		});
		await vi.advanceTimersByTimeAsync(10);
		expect(drained).toBe(false);

		pending[0].resolve();
		await vi.advanceTimersByTimeAsync(10);
		expect(drained).toBe(true);
		expect(UpdatePositionStore.save).toHaveBeenCalledWith(
			"session-1",
			expect.objectContaining({ pts: 101 }),
		);
	});

	it("stores a group read receipt and saves the position again when the read participants reply is lost", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const inserted: { raw_payload: string }[] = [];
		const d = {
			select: () => ({
				from: () => ({ where: () => ({ limit: () => [{ id: 7n, telegram_user_id: "7920216818" }] }) }),
			}),
			insert: () => ({
				values: (row: { raw_payload: string }) => {
					inserted.push(row);
				},
			}),
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: async (fn: (db: unknown) => unknown) => fn(d),
		} as never);
		vi.spyOn(DeliveryDispatcher, "wake").mockImplementation(() => undefined);
		const { client, requests } = createOfflineClient((request) =>
			request instanceof Api.messages.GetMessageReadParticipants
				? new Promise(() => {})
				: emptyDialogs,
		);
		const handler = await startHandler(client);

		client.updateManager.onUpdates(
			new Api.UpdateShort({
				update: new Api.UpdateReadHistoryOutbox({
					peer: new Api.PeerChat({ chatId: bigInt(5409940124) }),
					maxId: 3599,
					pts: 101,
					ptsCount: 1,
				}),
				date: 1,
			}),
		);
		await vi.advanceTimersByTimeAsync(119_000);
		expect(
			requests.some((request) => request instanceof Api.messages.GetMessageReadParticipants),
		).toBe(true);
		expect(inserted).toHaveLength(0);

		await vi.advanceTimersByTimeAsync(2_000);
		expect(inserted).toHaveLength(1);
		expect(JSON.parse(inserted[0].raw_payload)).not.toHaveProperty("readParticipants");

		client.updateManager.onUpdates(incomingShortMessage(102));
		await vi.advanceTimersByTimeAsync(10);
		expect(inserted).toHaveLength(2);
		expect(UpdatePositionStore.save).toHaveBeenLastCalledWith(
			"session-1",
			expect.objectContaining({ pts: 102 }),
		);
		handler.stop();
	});

	it("fetches a supergroup gap that a getDifference answer reports", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		spyOnPersist();
		const { client } = createOfflineClient(() => emptyDialogs);
		const handler = await startHandler(client);
		const updateManager = client.updateManager as unknown as UpdateManagerInternals;
		updateManager.getOrCreateChannel("1234567890").pts.init(50);
		const fetchChannelDifference = vi
			.spyOn(updateManager, "fetchChannelDifference")
			.mockResolvedValue(undefined);

		(handler as unknown as { handleRawUpdate: (u: Api.TypeUpdate) => void }).handleRawUpdate(
			new Api.UpdateChannelTooLong({ channelId: bigInt(1234567890), pts: 60 }),
		);

		expect(fetchChannelDifference).toHaveBeenCalledWith("1234567890");
		handler.stop();
	});

	it("catches up from the stored position when the handler starts", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.mocked(UpdatePositionStore.load).mockResolvedValue({
			pts: 40,
			qts: 0,
			date: 1,
			seq: 0,
			channels: {},
		});
		const { client, requests } = createOfflineClient((request) =>
			request instanceof Api.updates.GetDifference
				? new Api.updates.DifferenceEmpty({ date: 2, seq: 0 })
				: emptyDialogs,
		);

		const handler = await startHandler(client);

		const catchUps = requests.filter(
			(request): request is Api.updates.GetDifference => request instanceof Api.updates.GetDifference,
		);
		expect(catchUps.map((request) => request.pts)).toEqual([40]);
		handler.stop();
	});

	it("fetches each stored supergroup's difference when the handler starts", async () => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.mocked(UpdatePositionStore.load).mockResolvedValue({
			pts: 40,
			qts: 0,
			date: 1,
			seq: 0,
			channels: { "1234567890": 70 },
		});
		const { client } = createOfflineClient((request) =>
			request instanceof Api.updates.GetDifference
				? new Api.updates.DifferenceEmpty({ date: 2, seq: 0 })
				: emptyDialogs,
		);
		const fetchChannelDifference = vi
			.spyOn(client.updateManager as unknown as UpdateManagerInternals, "fetchChannelDifference")
			.mockResolvedValue(undefined);

		const handler = await startHandler(client);

		expect(fetchChannelDifference).toHaveBeenCalledWith("1234567890");
		handler.stop();
	});

	it("fetches a message missed before the rebuild from the stored position after two lost catch-up replies", async () => {
		vi.useFakeTimers();
		vi.stubEnv("TELEGRAM_API_ID", "1");
		vi.stubEnv("TELEGRAM_API_HASH", "hash");
		vi.stubEnv("SERVER_NAME", "test-server");
		vi.stubEnv("WATCHDOG_INTERVAL_SECONDS", "60");
		vi.spyOn(console, "log").mockImplementation(() => {});
		vi.spyOn(console, "warn").mockImplementation(() => {});
		const persisted = spyOnPersist();
		let stored = { pts: 100, qts: 0, date: 1, seq: 0, channels: {} };
		vi.mocked(UpdatePositionStore.load).mockImplementation(async () => stored);
		vi.mocked(UpdatePositionStore.save).mockImplementation(async (_sessionId, position) => {
			stored = position as typeof stored;
		});
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: async () => [
				{ id: 7n, session_id: "", telegram_user_id: "42", callback_url: null, status: "active", disconnect_reason: null },
			],
		} as never);

		let serverPts = 100;
		let firstClientLosesCatchUps = false;
		const connections: { client: TelegramClient; requests: unknown[] }[] = [];
		const answer = (request: unknown, connection: number): unknown => {
			const state = new Api.updates.State({ pts: serverPts, qts: 0, date: 1, seq: 0, unreadCount: 0 });
			if (request instanceof Api.updates.GetState) return state;
			if (!(request instanceof Api.updates.GetDifference)) return emptyDialogs;
			if (connection === 0 && firstClientLosesCatchUps) return new Promise(() => {});
			if (request.pts >= serverPts) return new Api.updates.DifferenceEmpty({ date: 1, seq: 0 });
			return new Api.updates.Difference({
				newMessages: [
					new Api.Message({ id: serverPts, peerId: new Api.PeerUser({ userId: bigInt(5) }), message: "missed", date: 1 }),
				],
				newEncryptedMessages: [],
				otherUpdates: [],
				chats: [],
				users: [],
				state,
			});
		};
		vi.spyOn(TelegramClient.prototype, "connect").mockImplementation(async function (this: TelegramClient) {
			const connection = connections.length;
			connections.push({
				client: this,
				requests: attachOfflineSender(this, (request) => answer(request, connection)),
			});
			// The library does this on connect: a client without a position starts at the server's current one.
			await this.updateManager.ensureState();
			return true;
		});
		const catchUpPositions = (connection: number) =>
			connections[connection].requests
				.filter((request): request is Api.updates.GetDifference => request instanceof Api.updates.GetDifference)
				.map((request) => request.pts);

		const watchdog = new TelegramSessionWatchdog();
		try {
			const service = TelegramClientService.create("");
			await service.connect();
			TelegramClientService.addToPool("", service, "42");
			watchdog.start();
			await vi.advanceTimersByTimeAsync(10_000);

			serverPts = 101;
			connections[0].client.updateManager.onUpdates(incomingShortMessage(101));
			await vi.advanceTimersByTimeAsync(10);
			expect(stored.pts).toBe(101);
			expect(persisted).toHaveLength(1);

			serverPts = 102;
			firstClientLosesCatchUps = true;
			await vi.advanceTimersByTimeAsync(6 * 60_000);

			expect(catchUpPositions(0)).toEqual([100, 101, 101]);
			expect(connections).toHaveLength(2);
			expect(TelegramClientService.getFromPool("")?.getClient()).toBe(connections[1].client);
			expect(catchUpPositions(1)).toEqual([101]);
			expect(persisted).toHaveLength(2);
			expect(persisted[1]).toMatchObject({ message: { id: 102, message: "missed" } });
		} finally {
			watchdog.stop();
			const pooled = TelegramClientService.getFromPool("");
			if (pooled) TelegramClientService.removeFromPool("", pooled);
			vi.unstubAllEnvs();
		}
	});
});

describe("update gap too long to replay", () => {
	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	const getDifference = () => new Api.updates.GetDifference({ pts: 1, date: 1, qts: 0 });
	const getChannelDifference = () =>
		new Api.updates.GetChannelDifference({
			channel: new Api.InputChannel({ channelId: bigInt(1), accessHash: bigInt(1) }),
			filter: new Api.ChannelMessagesFilterEmpty(),
			pts: 1,
			limit: 100,
		});
	const invalidTimestamp = () =>
		Object.assign(new Error("RPCError 400: PERSISTENT_TIMESTAMP_INVALID"), {
			errorMessage: "PERSISTENT_TIMESTAMP_INVALID",
			code: 400,
		});

	it.each([
		["DifferenceTooLong", getDifference, () => Promise.resolve(new Api.updates.DifferenceTooLong({ pts: 9 }))],
		[
			"ChannelDifferenceTooLong",
			getChannelDifference,
			() =>
				Promise.resolve(
					new Api.updates.ChannelDifferenceTooLong({
						dialog: {} as never,
						messages: [],
						chats: [],
						users: [],
					}),
				),
		],
		["PERSISTENT_TIMESTAMP_INVALID", getDifference, () => Promise.reject(invalidTimestamp())],
	])("stores one gap row and wakes delivery on %s", async (_name, request, answer) => {
		vi.useFakeTimers();
		vi.spyOn(console, "log").mockImplementation(() => {});
		const inserted: { session_id: bigint; raw_payload: string }[] = [];
		const d = {
			select: () => ({
				from: () => ({ where: () => ({ limit: () => [{ id: 7n, telegram_user_id: "7920216818" }] }) }),
			}),
			insert: () => ({
				values: (row: { session_id: bigint; raw_payload: string }) => {
					inserted.push(row);
				},
			}),
		};
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: async (fn: (db: unknown) => unknown) => fn(d),
		} as never);
		const wake = vi.spyOn(DeliveryDispatcher, "wake").mockImplementation(() => undefined);
		const { client } = createOfflineClient(() => emptyDialogs);
		client.invoke = ((sent: unknown) =>
			sent instanceof Api.messages.GetDialogs ? Promise.resolve(emptyDialogs) : answer()) as never;
		const handler = await startHandler(client);

		await client.invoke(request() as never).catch(() => {});
		await vi.advanceTimersByTimeAsync(10);

		expect(inserted).toHaveLength(1);
		expect(JSON.parse(inserted[0].raw_payload)).toEqual({
			event: "telegram_updates_too_long",
			sessionHash: createHash("sha256").update("session-1", "utf8").digest("hex"),
			receiverId: { userId: "7920216818", className: "PeerUser" },
		});
		expect(wake).toHaveBeenCalledWith(7n);
		handler.stop();
	});
});

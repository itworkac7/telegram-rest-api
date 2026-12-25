import { afterEach, describe, expect, it, vi } from "vitest";

const drain = vi.hoisted(() => {
	let finish!: () => void;
	const promise = new Promise<void>((resolve) => {
		finish = resolve;
	});
	return { promise, finish, drainAll: vi.fn(() => promise) };
});

vi.mock("../src/app", () => ({
	Application: class {
		registerPublicRoutes() {
			return this;
		}
		registerMiddleware() {
			return this;
		}
		registerRoutes() {
			return this;
		}
		start = vi.fn().mockResolvedValue(undefined);
		stop = vi.fn().mockResolvedValue(undefined);
	},
}));
vi.mock("../src/telegram/TelegramClientService", () => ({
	TelegramClientService: { restoreFromDatabase: vi.fn().mockResolvedValue(undefined), drainAll: drain.drainAll },
}));
vi.mock("../src/telegram/TelegramSessionWatchdog", () => ({
	TelegramSessionWatchdog: class {
		start() {}
		stop() {}
	},
}));
vi.mock("../src/services/TenantForwardingScheduler", () => ({
	TenantForwardingScheduler: class {
		start() {}
		stop() {}
	},
}));
vi.mock("../src/services/HeapPressureGuard", () => ({
	HeapPressureGuard: class {
		start() {}
		stop() {}
	},
}));
vi.mock("../src/services/S3UploadService", () => ({ S3UploadService: { isConfigured: () => true } }));
vi.mock("../src/services/DeliveryDispatcher", () => ({
	DeliveryDispatcher: { discardStrandedMessages: vi.fn().mockResolvedValue(undefined) },
}));

describe("server shutdown", () => {
	const listenersBefore = process.listeners("SIGTERM");

	afterEach(() => {
		for (const signal of ["SIGTERM", "SIGINT"] as const) {
			for (const listener of process.listeners(signal)) {
				if (!listenersBefore.includes(listener)) process.off(signal, listener);
			}
		}
		vi.restoreAllMocks();
	});

	it("exits with 0 on SIGTERM only after the sessions have drained", async () => {
		vi.spyOn(console, "log").mockImplementation(() => {});
		const exit = vi.spyOn(process, "exit").mockImplementation((() => undefined) as never);
		await import("../src/server");
		await vi.waitFor(() => expect(process.listeners("SIGTERM").length).toBeGreaterThan(listenersBefore.length));

		process.emit("SIGTERM");
		process.emit("SIGTERM");
		await vi.waitFor(() => expect(drain.drainAll).toHaveBeenCalledTimes(1));
		await new Promise((resolve) => setImmediate(resolve));
		expect(exit).not.toHaveBeenCalled();

		drain.finish();
		await vi.waitFor(() => expect(exit).toHaveBeenCalledWith(0));
	});
});

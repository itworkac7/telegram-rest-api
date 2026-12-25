import { afterEach, describe, expect, it, vi } from "vitest";
import { drizzle } from "drizzle-orm/node-postgres";
import { DatabaseClient } from "../../src/database/DatabaseClient";
import { UpdatePositionStore } from "../../src/telegram/UpdatePositionStore";

describe("UpdatePositionStore.save", () => {
	afterEach(() => vi.restoreAllMocks());

	it("keeps the stored supergroup entries when the client tracks none at the moment", async () => {
		let query: { toSQL(): { sql: string; params: unknown[] } } | undefined;
		vi.spyOn(DatabaseClient, "getInstance").mockReturnValue({
			execute: async (operation: (db: unknown) => unknown) => {
				query = operation(drizzle.mock()) as typeof query;
			},
		} as never);

		await UpdatePositionStore.save("session-1", { pts: 40, qts: 3, date: 5, seq: 2, channels: {} });

		const { sql, params } = query!.toSQL();
		const merged = sql.match(
			/"update_state" = jsonb_set\(\$(\d+)::jsonb, '\{channels\}', coalesce\("telegram_sessions"\."update_state"->'channels', '\{\}'::jsonb\) \|\| \$(\d+)::jsonb\)/,
		);
		expect(merged).not.toBeNull();
		expect(JSON.parse(params[Number(merged![1]) - 1] as string)).toEqual({
			pts: 40,
			qts: 3,
			date: 5,
			seq: 2,
			channels: {},
		});
		expect(params[Number(merged![2]) - 1]).toBe("{}");
	});
});

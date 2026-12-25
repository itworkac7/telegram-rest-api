import { eq, sql } from "drizzle-orm";
import { DatabaseClient } from "../database/DatabaseClient";
import { telegramSessions, type UpdatePosition } from "../database/schema";

interface ChannelTracker {
	pts: { inited(): boolean; current(): number; init(pts: number): void };
}

/** The private parts of teleproto's UpdateManager this gateway relies on. */
export interface UpdateManagerInternals {
	state?: { pts: number; qts: number; date: number; seq: number };
	channels: Map<string, ChannelTracker>;
	recentMessageKeys: Set<string>;
	recentMessageQueue: string[];
	getOrCreateChannel(channelId: string): ChannelTracker;
	refreshFromState(state: { pts: number; qts: number; date: number; seq: number }): void;
	fetchChannelDifference(channelId: string): Promise<void>;
}

export class UpdatePositionStore {
	static async load(sessionId: string): Promise<UpdatePosition | null> {
		const rows = await DatabaseClient.getInstance().execute((d) =>
			d
				.select({ update_state: telegramSessions.update_state })
				.from(telegramSessions)
				.where(eq(telegramSessions.session_id, sessionId))
				.limit(1),
		);
		return rows[0]?.update_state ?? null;
	}

	/** Stored supergroup entries stay unless the new position carries them: the library clears its trackers on every disconnect. */
	static async save(sessionId: string, position: UpdatePosition): Promise<void> {
		await DatabaseClient.getInstance().execute((d) =>
			d
				.update(telegramSessions)
				.set({
					update_state: sql`jsonb_set(${JSON.stringify(position)}::jsonb, '{channels}', coalesce(${telegramSessions.update_state}->'channels', '{}'::jsonb) || ${JSON.stringify(position.channels)}::jsonb)`,
				})
				.where(eq(telegramSessions.session_id, sessionId)),
		);
	}

	static seed(updateManager: UpdateManagerInternals, position: UpdatePosition): void {
		const { pts, qts, date, seq } = position;
		updateManager.refreshFromState({ pts, qts, date, seq });
		for (const [channelId, channelPts] of Object.entries(position.channels)) {
			updateManager.getOrCreateChannel(channelId).pts.init(channelPts);
		}
	}
}

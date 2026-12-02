import { afterAll, beforeAll, describe, expect, it } from "vitest";
import init, {
    Context,
    TestUser,
    cleanup_test_db,
    create_test_context,
} from "../bindings/pkg/ankurah_tests_wasm_bindings.js";

describe("transaction peer synchronization", () => {
    let ctx: Context;
    const dbName = `test_peer_sync_${Date.now()}`;

    beforeAll(async () => {
        await init();
        ctx = await create_test_context(dbName);
    });

    afterAll(async () => {
        await cleanup_test_db(dbName);
    });

    it("retains a readable delivery signal after commit consumes the transaction", async () => {
        const trx = ctx.begin();
        const peerSync = trx.peerSync();
        const changes: unknown[] = [];
        const guard = peerSync.subscribe((status) => changes.push(status));
        const unsubscribedChanges: unknown[] = [];
        const removed = peerSync.subscribe((status) => unsubscribedChanges.push(status));
        removed.free();
        expect(peerSync.get()).toEqual({ status: "not_started" });

        const created = await TestUser.create(trx, { name: "Alice" });
        await trx.commit();

        // This node has no peers, so the first delivery attempt completes locally.
        expect(changes).toEqual([{ status: "pending" }, { status: "complete" }]);
        expect(unsubscribedChanges).toEqual([]);
        expect(peerSync.get()).toEqual({ status: "complete" });
        expect(created.read().name).toBe("Alice");
        expect((await TestUser.get(ctx, created.id)).name).toBe("Alice");
        guard.free();
        peerSync.free();
    });
});

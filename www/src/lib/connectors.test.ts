import { describe, expect, it } from "vitest";
import { CONNECTORS, filterConnectors } from "./connectors";

describe("17 pure-Rust connectors dataset & filter", () => {
  it("contains all 17 documented pure-Rust engines", () => {
    expect(CONNECTORS).toHaveLength(17);
    const ids = new Set(CONNECTORS.map((c) => c.id));
    expect(ids.size).toBe(17);
  });

  it("filters by category accurately", () => {
    expect(
      filterConnectors(
        CONNECTORS,
        { category: "rdbms", capability: "all", query: "" },
        "zh",
      ),
    ).toHaveLength(6);

    expect(
      filterConnectors(
        CONNECTORS,
        { category: "olap", capability: "all", query: "" },
        "en",
      ),
    ).toHaveLength(4);

    expect(
      filterConnectors(
        CONNECTORS,
        { category: "search-nosql", capability: "all", query: "" },
        "en",
      ),
    ).toHaveLength(3);

    expect(
      filterConnectors(
        CONNECTORS,
        { category: "mq-storage", capability: "all", query: "" },
        "en",
      ),
    ).toHaveLength(4);
  });

  it("filters by capability flags accurately", () => {
    const atomic = filterConnectors(
      CONNECTORS,
      { category: "all", capability: "atomicSwap", query: "" },
      "zh",
    );
    expect(atomic.map((c) => c.id)).toEqual([
      "mysql",
      "postgres",
      "kingbase",
      "doris",
      "clickhouse",
    ]);

    const autoCreate = filterConnectors(
      CONNECTORS,
      { category: "all", capability: "autoCreate", query: "" },
      "en",
    );
    expect(autoCreate.every((c) => c.autoCreateTable)).toBe(true);
    expect(autoCreate.length).toBeGreaterThanOrEqual(8);

    const realtime = filterConnectors(
      CONNECTORS,
      { category: "all", capability: "realtime", query: "" },
      "en",
    );
    expect(realtime.every((c) => c.realtimeSource || c.realtimeSink)).toBe(true);

    const reconcile = filterConnectors(
      CONNECTORS,
      { category: "all", capability: "reconcile", query: "" },
      "en",
    );
    expect(reconcile.every((c) => c.reconcile)).toBe(true);
  });

  it("supports bilingual keyword search across name, protocol, and highlights", () => {
    const doris = filterConnectors(
      CONNECTORS,
      { category: "all", capability: "all", query: "2PC" },
      "zh",
    );
    expect(doris.map((c) => c.id)).toEqual(["doris"]);

    const pg = filterConnectors(
      CONNECTORS,
      { category: "all", capability: "all", query: "pgoutput" },
      "en",
    );
    expect(pg.map((c) => c.id)).toEqual(["postgres"]);

    const chineseQuery = filterConnectors(
      CONNECTORS,
      { category: "all", capability: "all", query: "人大金仓" },
      "zh",
    );
    expect(chineseQuery.map((c) => c.id)).toEqual(["kingbase"]);

    const none = filterConnectors(
      CONNECTORS,
      { category: "all", capability: "all", query: "nonexistent-db-xyz" },
      "en",
    );
    expect(none).toHaveLength(0);
  });
});

import { describe, expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  duckdbCliArgs,
  listFilesByExtensionRecursively,
  outputStemFromRelativePath,
  sqlPath,
  sqlStringLiteral,
} from "./pipeline-utils";

describe("sqlStringLiteral", () => {
  test("escapes embedded single quotes by doubling them", () => {
    expect(sqlStringLiteral("o'brien")).toBe("o''brien");
    expect(sqlStringLiteral("plain")).toBe("plain");
    expect(sqlStringLiteral("")).toBe("");
  });
});

describe("sqlPath", () => {
  test("normalizes backslashes to forward slashes and escapes quotes", () => {
    expect(sqlPath("data\\pgn\\a'b.pgn")).toBe("data/pgn/a''b.pgn");
  });
});

describe("outputStemFromRelativePath", () => {
  test("strips extension and flattens nested directories", () => {
    const stem = outputStemFromRelativePath(
      "in",
      join("in", "sub", "dir", "game.pgn"),
      ".pgn",
    );
    expect(stem).toBe("sub__dir__game");
  });

  test("extension strip is case-insensitive", () => {
    expect(outputStemFromRelativePath("in", "in/GAME.PGN", ".pgn")).toBe(
      "GAME",
    );
  });
});

describe("listFilesByExtensionRecursively", () => {
  test("finds matching files recursively, case-insensitively", () => {
    const dir = mkdtempSync(join(tmpdir(), "lakehouse-test-"));
    try {
      mkdirSync(join(dir, "sub"), { recursive: true });
      writeFileSync(join(dir, "a.pgn"), "");
      writeFileSync(join(dir, "sub", "b.PGN"), "");
      writeFileSync(join(dir, "c.txt"), "");
      const found = listFilesByExtensionRecursively(dir, ".pgn").sort();
      expect(found).toHaveLength(2);
      expect(found[0]).toContain("a.pgn");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("duckdbCliArgs", () => {
  test("returns an array without throwing when params.yaml matches the CLI", () => {
    const args = duckdbCliArgs();
    expect(Array.isArray(args)).toBe(true);
  });
});

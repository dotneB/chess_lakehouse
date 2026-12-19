# chess-lakehouse

Bun/DVC pipeline that builds the chess openings/games lakehouse (published to
the Hugging Face dataset `dotneB/chess_lakehouse`).

## Version pins (params.yaml)

- `chess_ext_version` — community-extensions build of the chess extension.
- `duckdb_cli_version` — must exactly match the DuckDB version that build was
  built for (loadable-extension ABI is exact-version). The pipeline checks
  this on startup (`src/lib/pipeline-utils.ts`) and fails fast on mismatch.
  Bump both together when moving to a new chess release.

## Dataset releases

Dataset snapshots are tagged `data-YYYY-MM-DD` (the lumbras scan date), e.g.
`data-2026-05-10`. `dvc.lock` at the tag records the exact inputs/outputs.

# chess-lakehouse

Bun/DVC pipeline that builds the chess games lakehouse from Lumbras Gigabase
PGN dumps, enriched with ECO/opening data and the `chess` DuckDB extension,
and published as Parquet to the Hugging Face dataset
[`dotneB/chess_lakehouse`](https://huggingface.co/datasets/dotneB/chess_lakehouse).

## Pipeline stages (dvc.yaml)

| Stage            | Script                     | What it does                                                                                                                                              |
| ---------------- | -------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `openings_db`    | duckdb CLI                 | Downloads Lichess chess-openings Parquet into `data/openings.duckdb`.                                                                                     |
| `download`       | `mega-get`                 | Downloads each Lumbras source archive listed in `params.yaml` (`sources:`).                                                                               |
| `unzip`          | `7z`                       | Extracts PGN files per source.                                                                                                                            |
| `read_pgn`       | `src/read-pgn.ts`          | Loads the `chess` extension, runs `read_pgn(...)` per file into per-source DuckDB files, adds `clean_movetext`/`clean_timecontrol`, reports parse errors. |
| `find_openings`  | `src/find-openings.ts`     | Copies each DB and enriches `eco`/`Opening` by longest-prefix match against the openings DB, tagging `DataSource`.                                        |
| `export_parquet` | `src/export-to-parquet.ts` | Merges into `combined`, filters null/out-of-range dates, exports partitioned Parquet (`DataSource/year/month`).                                           |

Refresh sources with `bun run src/scrape-lumbras.ts` (prints YAML to paste
under `sources:` in `params.yaml`).

## Version pins (params.yaml)

- `chess_ext_version` — community-extensions build of the chess extension.
- `duckdb_cli_version` — must exactly match the DuckDB version that build was
  built for (loadable-extension ABI is exact-version). The pipeline checks
  this on startup (`assertDuckdbCliVersion` in `src/lib/pipeline-utils.ts`)
  and fails fast on mismatch. Bump both together when moving to a new chess
  release. Currently: chess 0.7.0 / DuckDB 2.0.1.

## Run

```sh
bun install
dvc repro            # full pipeline (downloads ~hundreds of GB on first run)
bun run check        # biome lint/format check + tsc --noEmit
bun test             # unit tests (src/lib)
```

Tools: bun, duckdb CLI (pinned version above), dvc (`uv tool install dvc`),
megacmd (`mega-get`), 7z. Local dev notes and ad-hoc queries: `WORKBENCH.md`
(gitignored, local only).

## Dataset releases

Snapshots are tagged `data-YYYY-MM-DD` (the lumbras scan date), e.g.
`data-2026-05-10`. `dvc.lock` at the tag records exact inputs/outputs; the
published artifact lives in the HF dataset repo.

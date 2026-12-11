# Galaxy wrapper download + EDAM MCP annotation

One command downloads the Galaxy tool wrappers listed in [`curated_tools.tsv`](https://github.com/hechth/galaxy_codex/blob/c46bcc40216d3b7cada87822f738933b24d7a6e4/communities/workflow4metabolomics/resources/curated_tools.tsv)
(XML + macros only), detects which wrappers lack EDAM annotation, sends their
text to the **EDAM MCP server** (`map_to_edam_concept_tool`) and writes the
annotations as CSV/JSON.

```mermaid
flowchart LR
    A[curated_tools.tsv] --> B[1. Download<br/>XML + macros only]
    B --> C[tools/&lt;suite&gt;/...]
    C --> D[2. Scan wrappers<br/>expand macros, find EDAM]
    D -->|no EDAM| E[3. MCP stdio client<br/>map_to_edam_concept_tool]
    D -->|has EDAM| F[skip]
    E --> G[4. results/<br/>CSV + JSON + cache]
```

## Requirements

- Python 3.10+ with `fastmcp` and `PyYAML`. The EDAM MCP server virtualenv has
  both; `./run_workflow.sh` finds it automatically.
- The EDAM MCP server checkout (`edam-mcp`, i.e. the folder containing the
  `edam_mcp/` package and its `.venv`). It is auto-detected from
  `$EDAM_MCP_DIR`, `./edammcp`, `../edammcp`, `~/edammcp`, or an `edam-mcp`
  executable on `PATH`. Otherwise set `mcp.server_dir` in `config.yaml`.
- Network access to GitHub (codeload / api.github.com) and to the EDAM MCP
  server (local process, no network needed once the ontology is cached).

## Quick start

```bash
cd /path/to/Biohackathon_Workflow

# 1. (optional) edit config.yaml - see the comments inside
# 2. run everything
./run_workflow.sh
```

The first run creates `config.yaml` if it does not exist, prints the resolved
configuration, downloads the wrappers, starts the MCP server, annotates every
wrapper without EDAM and writes the results. The very first MCP call takes
~1 minute because the server builds the EDAM embeddings; later calls are fast.

Typical first tweak:

```bash
# stricter threshold, fewer terms, only 5 wrappers for a test run
./run_workflow.sh --threshold 0.45 --per-type 'Topic=5,Operation=5,Data=3,Format=3' --limit 5
```

## Configuration (`config.yaml`)

All relative paths are resolved against the folder containing `config.yaml`.

| Key | Meaning | Default |
| --- | --- | --- |
| `curated_tools_tsv` | Curated tool-suite TSV (columns `Suite ID`, `Suite source`, `Suite parsed folder`) | `curated_tools.tsv` |
| `tools_dir` | Where wrapper XMLs/macros are written | `tools` |
| `results_dir` | Where reports are written | `results` |
| `cache_dir` | Tarball / GitHub API cache (safe to delete) | `.cache` |
| `github.mode` | `auto`, `tarball` or `api` | `auto` |
| `github.token` | Optional GitHub token (raises API limit 60/h -> 5000/h) | `""` |
| `github.exclude_dirs` | Directories never extracted/scanned | `test-data`, `test_data` |
| `github.keep_tarballs` | Keep repository archives in `cache_dir/tarballs` | `false` |
| `mcp.command` | Server command (`auto` = resolved from `server_dir`) | `auto` |
| `mcp.server_dir` | edam-mcp checkout folder (empty = auto-detect) | `""` |
| `mcp.python` | Interpreter for `-m edam_mcp.main` | `auto` |
| `mcp.env` | Extra env vars for the server process | `{}` |
| `mcp.tool` | MCP tool to call | `map_to_edam_concept_tool` |
| `mcp.timeout` | Seconds per MCP call | `900` |
| `annotation.min_confidence` | Minimum confidence reported by the MCP tool | `0.39` |
| `annotation.max_results` | Matches requested per tool (MCP max 20) | `20` |
| `annotation.per_type` | Terms kept per EDAM concept type | `Topic 7, Operation 7, Data 5, Format 5` |
| `annotation.include_identifier` | Also keep `Identifier` matches | `false` |
| `annotation.skip_tools_with_edam` | Annotate only wrappers without EDAM | `true` |

Every key has a CLI counterpart: `--curated-tools`, `--tools-dir`,
`--results-dir`, `--cache-dir`, `--github-mode`, `--github-token`,
`--keep-tarballs`, `--mcp-command`, `--mcp-server-dir`, `--mcp-tool`,
`--threshold`, `--per-type`, `--max-results`, `--include-identifier`,
`--annotate-all`. See `./run_workflow.sh --help`.

## Outputs

```
tools/<suite>/...                     wrapper XML + macros, original structure
results/
  download_report.tsv                 per-suite download status
  tools_inventory.csv                 every wrapper, EDAM present, state
  edam_annotations.csv                one row per kept EDAM term
  edam_annotations.json               full MCP matches per tool + description used
  run_summary.json                    counts, parameters, failures
  .edam_cache.json                    MCP responses (re-used on re-runs)
```

`edam_annotations.csv` columns: `Suite ID, Tool ID, Tool path, EDAM type,
EDAM label, EDAM URI, Confidence`. A wrapper with no match above the threshold
keeps a single row with empty EDAM fields, so every processed tool is traceable.

## Download behaviour

- **No git clone.** Tarball mode streams the repository archive and writes only
  `*.xml` files of the tool folder to disk; API mode lists the tree and fetches
  only the XML blobs.
- The tool folder structure is preserved inside `tools/<suite>/`, so relative
  `<include>`/macro paths keep working.
- `test-data/` (configurable) is never extracted or scanned.
- Duplicate `Suite ID` rows get a `-<repo owner>` suffix (e.g.
  `gcms2isocor-genouest`), matching the curated reference layout.
- If the path from `Suite source` is missing in the repository, the alternate
  path from `Suite parsed folder` is tried automatically.
- Re-runs reuse `tools/` and the tarball cache; use `--force-download` to
  refresh.
- Repository archives are deleted after the download stage by default (each
  repo is downloaded once per run and shared by all its suites). Set
  `github.keep_tarballs: true` or pass `--keep-tarballs` to keep them.

## Annotation behaviour

- The text mapped is the wrapper `<name>` + `<description>` (help text only
  when the description is very short). Macros are expanded locally, so EDAM
  terms defined inside `macros.xml` are detected too.
- The MCP response is cached by `sha1(description) + max_results +
  min_confidence`. Changing `per_type` or rerunning with `--skip-annotation`
  therefore never queries the server again; `--refresh-annotation` does.
- Up to `max_results` matches come back per tool; they are bucketed by
  `concept_type` and the best N per type are kept, in
  Topic -> Operation -> Data -> Format (-> Identifier) order.

## Common runs

```bash
# wrappers already downloaded, re-annotate with a new threshold
./run_workflow.sh --skip-download --threshold 0.42

# ignore the cache and ask the server again
./run_workflow.sh --skip-download --refresh-annotation

# annotate every wrapper, including those that already have EDAM
./run_workflow.sh --skip-download --annotate-all

# a different EDAM MCP checkout / explicit launch command
./run_workflow.sh --mcp-server-dir /data/edammcp
./run_workflow.sh --mcp-command /data/edammcp/.venv/bin/edam-mcp

# GitHub API mode (needs a token for more than 60 requests/hour)
./run_workflow.sh --github-mode api --github-token "$GITHUB_TOKEN"
```

## Troubleshooting

| Symptom | Fix |
| --- | --- |
| `Could not locate the EDAM MCP server` | Set `mcp.server_dir` in `config.yaml` (folder containing `edam_mcp/`) or pass `--mcp-server-dir`. |
| `No Python interpreter with both 'fastmcp' and 'PyYAML'` | `WORKFLOW_PYTHON=<edammcp>/.venv/bin/python ./run_workflow.sh` |
| GitHub API `HTTP 403` | Rate limit: set `github.token` or use `--github-mode tarball`. |
| First MCP call seems hung | The server is building EDAM embeddings (~1 min); raise `mcp.timeout` if needed. |
| A suite is `FAILED` in `download_report.tsv` | Check the `notes` column; the repo may have moved or use a different branch/path. |

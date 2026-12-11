#!/usr/bin/env python3
"""End-to-end Galaxy tool-wrapper workflow: download XML/macros -> EDAM annotation.

One command performs the whole pipeline:

  1. DOWNLOAD  Read the curated tool-suite TSV ("Suite ID", "Suite source",
               "Suite parsed folder"), resolve the (owner, repo, branch, subpath)
               of every suite and put ONLY the *.xml files of that tool folder
               into  <tools_dir>/<suite>/  - no git clone, no test data, no
               scripts.  Repository tarballs are streamed and selectively
               extracted (tarball mode) or only the XML blobs are fetched
               through the REST API (api mode).
  2. SCAN      Walk the downloaded wrappers, keep files whose root element is
               <tool>, expand macros locally to detect existing EDAM terms
               (<edam_topic>/<edam_operation>) and build the text that will be
               mapped (tool name + description, help as fallback).
  3. ANNOTATE  Start the EDAM MCP server over stdio, call
               `map_to_edam_concept_tool` for every wrapper without EDAM and
               keep the best N terms per concept type.  Responses are cached,
               so re-runs and tweaks of per-type counts are free.
  4. REPORT    Write inventory + annotation CSV/JSON and a run summary.

Everything is configured in config.yaml (paths, MCP command, thresholds).
See README.md for the full description.

Examples
--------
    # first run: creates config.yaml if missing, uses auto-detection
    ./run_workflow.sh

    # tweak without touching the wrappers or the MCP server
    ./run_workflow.sh --threshold 0.45 --per-type Topic=5,Data=3
    ./run_workflow.sh --skip-download --refresh-annotation
    ./run_workflow.sh --mcp-server-dir /path/to/edammcp --limit 5
"""

from __future__ import annotations

import argparse
import asyncio
import copy
import csv
import hashlib
import json
import os
import re
import shutil
import sys
import tarfile
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG = SCRIPT_DIR / "config.yaml"

UA = {"User-Agent": "biohackathon-galaxy-wrapper-workflow/1.0"}
TYPE_ORDER = ("Topic", "Operation", "Data", "Format")

DEFAULTS: dict[str, Any] = {
    "curated_tools_tsv": "curated_tools.tsv",
    "tools_dir": "tools",
    "results_dir": "results",
    "cache_dir": ".cache",
    "github": {
        "mode": "auto",
        "token": "",
        "exclude_dirs": ["test-data", "test_data"],
        "keep_tarballs": False,
    },
    "mcp": {
        "command": "auto",
        "args": [],
        "server_dir": "",
        "python": "auto",
        "env": {},
        "tool": "map_to_edam_concept_tool",
        "timeout": 900,
    },
    "annotation": {
        "min_confidence": 0.39,
        "max_results": 20,
        "per_type": {"Topic": 7, "Operation": 7, "Data": 5, "Format": 5,
                     "Identifier": 5},
        "include_identifier": False,
        "skip_tools_with_edam": True,
    },
}

CONFIG_TEMPLATE = """\
# ===========================================================================
# End-to-end Galaxy wrapper download + EDAM annotation workflow
#
# Every relative path in this file is resolved against the folder that
# contains this file, so the whole workflow folder can be moved anywhere.
# CLI flags override the values below (run with --help to see them).
# ===========================================================================

# TSV exported from the Galaxy tool-suite curation.
# Required columns: "Suite ID", "Suite source", "Suite parsed folder".
curated_tools_tsv: curated_tools.tsv

# Output locations (created automatically).
tools_dir: tools
results_dir: results
# Cache for repository tarballs / GitHub API replies.
# Safe to delete; a re-run re-downloads only what is missing.
cache_dir: .cache

github:
  # auto    : REST API when github.token is set, tarball stream otherwise
  # tarball : stream the repository tarball, write ONLY *.xml files to disk
  #           (no git clone, nothing else is extracted)
  # api     : list the repository tree with the REST API and download only
  #           the *.xml files (needs a token for more than 60 requests/hour)
  mode: auto
  token: ""            # optional, raises the API rate limit 60/h -> 5000/h
  exclude_dirs:        # never extracted or scanned for tool XMLs
    - test-data
    - test_data
  # Keep the downloaded repository archives in cache_dir/tarballs after the
  # download stage. false keeps the folder small: archives are shared by all
  # suites of the same repository during the run and deleted at the end.
  keep_tarballs: false

mcp:
  # Command that starts the EDAM MCP server over stdio.
  # "auto" -> resolved from server_dir: the venv console script first, then
  #           "<python> -m edam_mcp.main".
  command: auto
  args: []             # extra args, only used with an explicit command
  # edam-mcp checkout (the folder that contains the edam_mcp/ package).
  # Leave empty to auto-detect: $EDAM_MCP_DIR, ./edammcp, ../edammcp,
  # ~/edammcp, or the virtualenv owning an 'edam-mcp' executable on PATH.
  server_dir: ""
  # Interpreter for "-m edam_mcp.main"; "auto" -> <server_dir>/.venv/bin/python
  python: auto
  env: {}              # extra environment variables for the server process
  tool: map_to_edam_concept_tool
  timeout: 900         # seconds per MCP call (first call builds embeddings)

annotation:
  # Minimum confidence reported by the MCP mapping tool.
  min_confidence: 0.39
  # Matches requested per tool (the MCP tool accepts 1-20).
  max_results: 20
  # Terms kept per EDAM concept type, best first.
  per_type:
    Topic: 7
    Operation: 7
    Data: 5
    Format: 5
  include_identifier: false
  # true  -> only wrappers without any EDAM term in their XML are annotated
  # false -> every wrapper is sent to the MCP server
  skip_tools_with_edam: true
"""


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def log(msg: str = "") -> None:
    print(msg, flush=True)


def lname(tag: str) -> str:
    """Local XML tag name (namespace stripped)."""
    return tag.split("}")[-1]


def clean_text(text: str | None) -> str:
    """Collapse whitespace and drop RST markup noise from wrapper texts."""
    if not text:
        return ""
    text = re.sub(r"\.\. _[^:]*:", " ", text)      # RST link targets
    text = re.sub(r"\|[^\n|]*\|", " ", text)       # RST simple tables
    text = re.sub(r"[*`]+", "", text)              # emphasis / literals
    return re.sub(r"\s+", " ", text).strip()


def deep_merge(base: dict, override: dict) -> dict:
    """Recursively merge `override` into a copy of `base`."""
    out = copy.deepcopy(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value)
        else:
            out[key] = value
    return out


def resolve_path(value: str | Path, base: Path) -> Path:
    """Resolve a config path; relative values are relative to `base`."""
    path = Path(os.path.expandvars(os.path.expanduser(str(value))))
    return path if path.is_absolute() else (base / path)


def display_path(path: Path, base: Path) -> str:
    """Path relative to the workflow folder when possible."""
    try:
        return str(path.resolve().relative_to(base.resolve()))
    except ValueError:
        return str(path.resolve())


def sha1(text: str) -> str:
    return hashlib.sha1(text.encode("utf-8")).hexdigest()


def dump_model(value: Any) -> Any:
    """Turn pydantic / FastMCP generated models into plain JSON types."""
    if isinstance(value, dict):
        return {str(k): dump_model(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [dump_model(v) for v in value]
    if hasattr(value, "model_dump"):
        return value.model_dump()
    if hasattr(value, "__dict__"):
        return {str(k): dump_model(v) for k, v in vars(value).items()}
    return value


def short_uri(uri: str) -> str:
    """http://edamontology.org/operation_3801 -> operation_3801"""
    return (uri or "").rstrip("/").rsplit("/", 1)[-1]


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=1, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
def write_config_template(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(CONFIG_TEMPLATE, encoding="utf-8")


def load_config(path: Path) -> dict:
    """Load config.yaml and merge it over the built-in defaults."""
    try:
        import yaml
    except ImportError as exc:  # pragma: no cover - environment problem
        sys.exit("PyYAML is required: pip install pyyaml (or run ./run_workflow.sh)")
    if not path.exists():
        write_config_template(path)
        log(f"[config] created {path} - edit it if auto-detection is not enough")
        return copy.deepcopy(DEFAULTS)
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except Exception as exc:  # noqa: BLE001
        sys.exit(f"cannot parse {path}: {exc}")
    if not isinstance(raw, dict):
        sys.exit(f"{path} must contain a YAML mapping")
    return deep_merge(DEFAULTS, raw)


def parse_per_type(value: Any) -> dict[str, int]:
    """Parse per-type counts: an int for all types, or 'Topic=7,Data=5'."""
    allowed = list(TYPE_ORDER) + ["Identifier"]
    per_type = {t: 0 for t in allowed}
    if value is None or value == "":
        return per_type
    if isinstance(value, dict):
        pairs = value.items()
    elif isinstance(value, (int, float)):
        pairs = ((t, value) for t in allowed)
    else:
        text = str(value).strip()
        if "=" not in text:
            pairs = ((t, text) for t in allowed)
        else:
            pairs = (part.partition("=")[::2] for part in text.split(",") if part.strip())
    for key, raw_count in pairs:
        ctype = str(key).strip().capitalize()
        if ctype not in allowed:
            raise SystemExit(f"unknown EDAM type {key!r}; use one of {', '.join(allowed)}")
        try:
            per_type[ctype] = int(raw_count)
        except (TypeError, ValueError):
            raise SystemExit(f"invalid count {raw_count!r} for {ctype}") from None
    return per_type


# ---------------------------------------------------------------------------
# Stage 1 - resolve and download Galaxy wrapper XMLs
# ---------------------------------------------------------------------------
@dataclass
class Suite:
    suite_id: str
    folder: str
    owner: str
    repo: str
    branch: str | None
    subpath: str
    alt_subpath: str | None = None
    source_column: str = ""

    @property
    def repo_full(self) -> str:
        return f"{self.owner}/{self.repo}"


def parse_github_url(url: str | None) -> tuple[str, str, str | None, str] | None:
    """Parse a GitHub URL -> (owner, repo, branch_or_None, subpath)."""
    url = (url or "").strip()
    if not url or "github.com" not in url:
        return None
    if "//" not in url:
        url = "https://" + url
    try:
        path = urlparse(url).path
    except ValueError:
        return None
    parts = [p for p in path.split("/") if p]
    if len(parts) < 2:
        return None
    owner, repo = parts[0], re.sub(r"\.git$", "", parts[1])
    branch, sub = None, []
    rest = parts[2:]
    if rest and rest[0] in ("tree", "blob"):
        if len(rest) >= 2:
            branch = rest[1]
            sub = rest[2:]
    else:
        sub = rest
    return owner, repo, branch, "/".join(sub).strip("/")


def read_suites(tsv_path: Path) -> list[Suite]:
    """Read the curated TSV and resolve one download spec per suite."""
    if not tsv_path.exists():
        sys.exit(
            f"curated tools TSV not found: {tsv_path}\n"
            f"Set 'curated_tools_tsv' in config.yaml or pass --curated-tools."
        )
    with open(tsv_path, encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh, delimiter="\t")
        try:
            header = [h.strip() for h in next(reader)]
        except StopIteration:
            sys.exit(f"{tsv_path} is empty")
        rows = [dict(zip(header, row)) for row in reader if row and row[0].strip()]

    suites: list[Suite] = []
    used: set[str] = set()
    unresolved: list[str] = []

    for index, row in enumerate(rows, 1):
        src = parse_github_url(row.get("Suite source"))
        parsed = parse_github_url(row.get("Suite parsed folder"))

        if src and src[3]:
            chosen, origin = src, "Suite source"
        elif parsed and parsed[3]:
            chosen, origin = parsed, "Suite parsed folder"
        else:
            chosen, origin = None, None

        if not chosen:
            unresolved.append(
                row.get("Suite ID") or row.get("Suite source") or f"row {index}"
            )
            continue

        # Alternate tool-folder path from the other column (same repo); this
        # rescues hyphen/underscore mismatches between the two exports.
        alt_sub = None
        if src and parsed and src[3] and parsed[3] and src[3] != parsed[3] \
                and (src[0], src[1]) == (parsed[0], parsed[1]):
            alt_sub = parsed[3] if chosen is src else src[3]

        owner, repo, branch, subpath = chosen
        suite_id = (row.get("Suite ID") or "").strip() or Path(subpath).name or f"row{index}"
        folder = suite_id
        if folder in used:
            candidate = f"{suite_id}-{owner}"
            suffix = 2
            while candidate in used:
                candidate = f"{suite_id}-{owner}{suffix}"
                suffix += 1
            folder = candidate
        used.add(folder)

        suites.append(Suite(
            suite_id=suite_id,
            folder=folder,
            owner=owner,
            repo=repo,
            branch=branch,
            subpath=subpath,
            alt_subpath=alt_sub,
            source_column=origin,
        ))

    if unresolved:
        log(f"[download] {len(unresolved)} row(s) without a GitHub tool-folder link: "
            f"{', '.join(unresolved)}")
    return suites


def fetch_tarball(owner: str, repo: str, branch: str, cache_dir: Path,
                  timeout: int = 600) -> Path | None:
    """Download (and cache) a branch tarball. None when the branch is absent."""
    cache = cache_dir / "tarballs"
    cache.mkdir(parents=True, exist_ok=True)
    final = cache / f"{owner}.{repo}.{branch}.tar.gz"
    if final.exists() and final.stat().st_size:
        return final
    url = f"https://codeload.github.com/{owner}/{repo}/tar.gz/refs/heads/{branch}"
    tmp = final.with_name(final.name + ".part")
    last_error = None
    for _attempt in range(3):
        try:
            req = urllib.request.Request(url, headers=UA)
            with urllib.request.urlopen(req, timeout=timeout) as response:
                data = response.read()
            if not data:
                raise OSError("empty response")
            tmp.write_bytes(data)
            tmp.replace(final)
            return final
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            last_error = f"HTTP {exc.code}"
        except Exception as exc:  # noqa: BLE001
            last_error = str(exc)
    raise RuntimeError(f"cannot download {owner}/{repo}@{branch}: {last_error}")


def extract_xml_from_tarball(tar_path: Path, subpath: str, dest: Path,
                             exclude_dirs: set[str]) -> tuple[int, str | None]:
    """Write only *.xml files of `subpath` from the tarball into `dest`."""
    subpath = subpath.strip("/")
    with tarfile.open(tar_path, "r:gz") as tf:
        members = [m for m in tf.getmembers() if m.isfile()]
        if not members:
            return 0, None
        top = members[0].name.split("/")[0]
        pairs: list[tuple[tarfile.TarInfo, str]] = []
        for member in members:
            if not member.name.startswith(top + "/"):
                continue
            rel = member.name[len(top) + 1:]
            if rel:
                pairs.append((member, rel))

        chosen: list[tuple[tarfile.TarInfo, str]] = []
        how: str | None = None
        for case_insensitive in (False, True):
            probe = subpath.lower() if case_insensitive else subpath
            for member, rel in pairs:
                compare = rel.lower() if case_insensitive else rel
                if compare == probe or compare.startswith(probe.rstrip("/") + "/"):
                    chosen.append((member, rel))
            if chosen:
                how = "case-insensitive" if case_insensitive else "exact"
                break

        if not chosen:
            return 0, None

        written = 0
        for member, rel in chosen:
            tail = rel[len(subpath):].lstrip("/")
            if not tail:
                continue
            parts = [part for part in tail.split("/") if part not in ("", ".")]
            if not parts or any(part == ".." for part in parts):
                continue
            if any(part.lower() in exclude_dirs for part in parts[:-1]):
                continue
            if not parts[-1].lower().endswith(".xml"):
                continue
            out = dest.joinpath(*parts)
            out.parent.mkdir(parents=True, exist_ok=True)
            stream = tf.extractfile(member)
            if stream is None:
                continue
            out.write_bytes(stream.read())
            written += 1
    return written, how


def github_api(url: str, token: str) -> tuple[Any, int]:
    """GET a GitHub API URL -> (json_or_None, status)."""
    headers = {**UA, "Accept": "application/vnd.github+json",
               "X-GitHub-Api-Version": "2022-11-28"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers),
                                    timeout=90) as response:
            return json.load(response), response.status
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None, 404
        if exc.code in (403, 429):
            reset = exc.headers.get("X-RateLimit-Reset")
            hint = f" (limit resets at {reset})" if reset else ""
            raise RuntimeError(
                f"GitHub API refused the request (HTTP {exc.code}){hint}. "
                f"Set github.token in config.yaml, or use github.mode: tarball."
            ) from None
        raise RuntimeError(f"GitHub API error HTTP {exc.code}") from None
    except urllib.error.URLError as exc:
        raise RuntimeError(f"GitHub API unreachable: {exc.reason}") from None


def download_suite_via_api(suite: Suite, dest: Path, exclude_dirs: set[str],
                           token: str) -> tuple[int, str | None, str | None]:
    """Fetch only the XML blobs of one suite through the REST API.

    Returns (files written, match kind, error). error == "branch-unavailable"
    when the branch/ref does not exist.
    """
    tree_seen = False
    for subpath, how in ((suite.subpath, "exact"),
                         (suite.alt_subpath, "alternate")):
        if not subpath:
            continue
        tree, status = github_api(
            f"https://api.github.com/repos/{suite.owner}/{suite.repo}"
            f"/git/trees/{quote(suite.branch or 'HEAD', safe='')}?recursive=1",
            token,
        )
        if tree is None:
            return 0, None, "branch-unavailable" if status == 404 else "tree-listing-failed"
        tree_seen = True
        if tree.get("truncated"):
            log(f"    ! {suite.repo_full}: tree listing truncated by GitHub")

        probe = subpath.strip("/").lower()
        depth = len(probe.split("/"))
        wanted: list[str] = []
        for item in tree.get("tree", []):
            if item.get("type") != "blob":
                continue
            path = item["path"]
            lower = path.lower()
            if not lower.endswith(".xml"):
                continue
            if not (lower == probe or lower.startswith(probe + "/")):
                continue
            rel_parts = path.split("/")[depth:]
            if any(part.lower() in exclude_dirs for part in rel_parts[:-1]):
                continue
            wanted.append(path)

        written = 0
        for repo_path in wanted:
            url = (f"https://raw.githubusercontent.com/{suite.owner}/{suite.repo}/"
                   f"{quote(suite.branch or 'HEAD', safe='')}/{quote(repo_path, safe='/')}")
            headers = {**UA, "Authorization": f"Bearer {token}"} if token else UA
            try:
                with urllib.request.urlopen(
                        urllib.request.Request(url, headers=headers), timeout=90) as response:
                    data = response.read()
            except urllib.error.HTTPError as exc:
                log(f"    ! {suite.repo_full}: cannot fetch {repo_path} (HTTP {exc.code})")
                continue
            tail = repo_path.split("/")[depth:]
            if not tail:
                continue
            out = dest.joinpath(*tail)
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_bytes(data)
            written += 1
        if written:
            return written, how, None
    return 0, None, None if tree_seen else "tree-listing-failed"


def analyze_download(dest: Path, exclude_dirs: set[str]) -> tuple[int, int, bool]:
    """-> (xml files, macros files, has a <tool> root)."""
    n_files = n_macros = 0
    has_tool = False
    for path in dest.rglob("*.xml"):
        rel_parts = path.relative_to(dest).parts
        if any(part.lower() in exclude_dirs for part in rel_parts[:-1]):
            continue
        n_files += 1
        if path.name.lower().startswith(("macros", "macro")):
            n_macros += 1
        if not has_tool:
            try:
                if lname(ET.parse(path).getroot().tag) == "tool":
                    has_tool = True
            except ET.ParseError:
                pass
    return n_files, n_macros, has_tool


def branch_candidates(suite: Suite) -> list[str]:
    candidates = ["master", "main"]
    if suite.branch and suite.branch not in candidates:
        candidates.insert(0, suite.branch)
    return candidates


def download_suite(suite: Suite, tools_dir: Path, cache_dir: Path,
                   github_cfg: dict, force: bool) -> dict:
    """Download one suite and return its report row."""
    exclude_dirs = {str(d).lower() for d in github_cfg.get("exclude_dirs", [])}
    dest = tools_dir / suite.folder
    mode = github_cfg.get("mode", "auto")
    token = github_cfg.get("token") or ""
    if mode == "auto":
        mode = "api" if token else "tarball"

    if dest.is_dir() and not force:
        n_files, n_macros, has_tool = analyze_download(dest, exclude_dirs)
        if n_files:
            return {
                "suite_id": suite.suite_id, "folder": suite.folder,
                "status": "cached", "repo": suite.repo_full, "branch": "",
                "subpath": suite.subpath, "files": n_files,
                "macros_files": n_macros, "tool_xml_found": has_tool,
                "notes": "already downloaded (use --force-download to refresh)",
            }

    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True, exist_ok=True)

    notes: list[str] = []
    branch_used = subpath_used = None
    written = 0
    how = None
    last_error = ""

    for branch in branch_candidates(suite):
        try:
            if mode == "api":
                written, how, error = download_suite_via_api(
                    Suite(**{**suite.__dict__, "branch": branch}), dest,
                    exclude_dirs, token)
                if error == "branch-unavailable":
                    notes.append(f"branch '{branch}' unavailable")
                    continue
            else:
                tar_path = fetch_tarball(suite.owner, suite.repo, branch, cache_dir)
                if tar_path is None:
                    notes.append(f"branch '{branch}' unavailable")
                    continue
                written, how = extract_xml_from_tarball(
                    tar_path, suite.subpath, dest, exclude_dirs)
                if written:
                    subpath_used = suite.subpath
                elif suite.alt_subpath:
                    got, got_how = extract_xml_from_tarball(
                        tar_path, suite.alt_subpath, dest, exclude_dirs)
                    if got:
                        written, how = got, got_how
                        subpath_used = suite.alt_subpath
                        notes.append(
                            f"'{suite.subpath}' missing; used alternate "
                            f"'{suite.alt_subpath}'")
        except RuntimeError as exc:
            last_error = str(exc)
            break

        if written:
            branch_used = branch
            if subpath_used is None:
                subpath_used = suite.subpath
            break
        notes.append(f"'{suite.subpath}' not found on branch '{branch}'")

    if not written:
        shutil.rmtree(dest, ignore_errors=True)
        return {
            "suite_id": suite.suite_id, "folder": suite.folder, "status": "FAILED",
            "repo": suite.repo_full, "branch": "", "subpath": suite.subpath,
            "files": 0, "macros_files": 0, "tool_xml_found": False,
            "notes": "; ".join(notes) or last_error or "no XML files found",
        }

    n_files, n_macros, has_tool = analyze_download(dest, exclude_dirs)
    status = "OK" if has_tool else "PARTIAL"
    if not has_tool:
        notes.append(f"{n_files} XML file(s) but no <tool> root")
    return {
        "suite_id": suite.suite_id, "folder": suite.folder, "status": status,
        "repo": suite.repo_full, "branch": branch_used or "",
        "subpath": subpath_used or "", "files": n_files,
        "macros_files": n_macros, "tool_xml_found": has_tool,
        "notes": "; ".join(notes),
    }


def stage_download(suites: list[Suite], tools_dir: Path, cache_dir: Path,
                   results_dir: Path, github_cfg: dict, force: bool) -> list[dict]:
    tools_dir.mkdir(parents=True, exist_ok=True)
    results_dir.mkdir(parents=True, exist_ok=True)
    report: list[dict] = []
    log(f"\n[1/4] DOWNLOAD  {len(suites)} suites -> {tools_dir}")
    try:
        for index, suite in enumerate(suites, 1):
            row = download_suite(suite, tools_dir, cache_dir, github_cfg, force)
            report.append(row)
            detail = row["notes"]
            if row["status"] in ("OK", "cached"):
                detail = f"{row['files']} XML, {row['macros_files']} macros"
            log(f"  [{index:>2}/{len(suites)}] {suite.folder:<38} {row['status']:<8} {detail}")
    finally:
        if not github_cfg.get("keep_tarballs"):
            tarballs = cache_dir / "tarballs"
            if tarballs.is_dir():
                shutil.rmtree(tarballs, ignore_errors=True)
                log("  (repository archives deleted - set github.keep_tarballs: true "
                    "to keep them)")

    report_path = results_dir / "download_report.tsv"
    fieldnames = list(report[0].keys()) if report else [
        "suite_id", "folder", "status", "repo", "branch", "subpath",
        "files", "macros_files", "tool_xml_found", "notes"]
    with open(report_path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, delimiter="\t")
        writer.writeheader()
        writer.writerows(report)

    counts = {status: sum(r["status"] == status for r in report)
              for status in ("OK", "cached", "PARTIAL", "FAILED")}
    log(f"  -> OK {counts['OK']}, cached {counts['cached']}, "
        f"PARTIAL {counts['PARTIAL']}, FAILED {counts['FAILED']}")
    return report


# ---------------------------------------------------------------------------
# Stage 2 - scan wrappers, detect EDAM, build the text sent to the MCP server
# ---------------------------------------------------------------------------
@dataclass
class ToolRecord:
    suite_id: str
    suite_folder: str
    tool_id: str
    path: Path
    description: str
    existing_edam: list[str] = field(default_factory=list)
    needs_annotation: bool = True

    @property
    def key(self) -> str:
        return str(self.path)


def find_child(element: ET.Element, name: str) -> ET.Element | None:
    for child in element:
        if lname(child.tag) == name:
            return child
    return None


def macro_definition_files(tool_path: Path, suite_root: Path) -> list[Path]:
    """macros*.xml next to the wrapper, then in its parent folders."""
    files: list[Path] = []
    seen: set[Path] = set()
    folder = tool_path.parent
    while True:
        for pattern in ("macros*.xml", "macro*.xml"):
            for candidate in sorted(folder.glob(pattern)):
                if candidate.resolve() not in seen and candidate.resolve() != tool_path.resolve():
                    seen.add(candidate.resolve())
                    files.append(candidate)
        if folder == suite_root or suite_root not in folder.parents:
            break
        folder = folder.parent
    return files


def load_macro_definitions(tool_path: Path, suite_root: Path) -> dict[str, ET.Element]:
    """Collect macro blocks from the wrapper and its macros files.

    Galaxy knows two reusable block forms inside <macros>:
    <macro name="..."> (text with @TOKEN@ substitution) and
    <xml name="..."> (a raw XML fragment). Both are referenced by
    <expand macro="..."/>.
    """
    roots: list[ET.Element] = []
    try:
        roots.append(ET.parse(tool_path).getroot())
    except ET.ParseError:
        pass
    for macro_file in macro_definition_files(tool_path, suite_root):
        try:
            roots.append(ET.parse(macro_file).getroot())
        except ET.ParseError:
            continue
    definitions: dict[str, ET.Element] = {}
    for root in roots:
        for element in root.iter():
            if lname(element.tag) in ("macro", "xml"):
                name = element.get("name")
                if name and name not in definitions:
                    definitions[name] = element
    return definitions


def render_text(element: ET.Element | None, definitions: dict[str, ET.Element],
                seen: frozenset[str] = frozenset()) -> str:
    """Text of an element, expanding <expand macro="..."/> references."""
    if element is None:
        return ""
    parts = [element.text or ""]
    for child in element:
        if lname(child.tag) == "expand":
            name = child.get("macro")
            if name in definitions and name not in seen:
                parts.append(render_text(definitions[name], definitions, seen | {name}))
        else:
            parts.append(render_text(child, definitions, seen))
        parts.append(child.tail or "")
    return " ".join(parts)


TOKEN_RE = re.compile(r"@[A-Za-z0-9_]+@")


def load_token_definitions(tool_path: Path, suite_root: Path) -> dict[str, str]:
    """Collect <token name="@X@">value</token> substitutions."""
    roots: list[ET.Element] = []
    try:
        roots.append(ET.parse(tool_path).getroot())
    except ET.ParseError:
        pass
    for macro_file in macro_definition_files(tool_path, suite_root):
        try:
            roots.append(ET.parse(macro_file).getroot())
        except ET.ParseError:
            continue
    tokens: dict[str, str] = {}
    for root in roots:
        for element in root.iter():
            if lname(element.tag) == "token":
                name = element.get("name")
                if name and name not in tokens:
                    tokens[name] = clean_text("".join(element.itertext()))
    return tokens


def substitute_tokens(text: str, tokens: dict[str, str], rounds: int = 3) -> str:
    """Replace @TOKEN@ placeholders, including tokens inside token values."""
    if not text:
        return ""
    for _ in range(rounds):
        changed = False
        for name, value in tokens.items():
            if name in text:
                text = text.replace(name, value)
                changed = True
        if not changed:
            break
    return text


def collect_edam_terms(root: ET.Element,
                       definitions: dict[str, ET.Element]) -> list[str]:
    """EDAM term URIs found in the wrapper after macro expansion.

    The <macros> block is skipped while walking: it only holds definitions, and
    an EDAM term there counts only when the wrapper actually expands it.
    """
    terms: set[str] = set()
    stack: list[tuple[ET.Element, frozenset[str]]] = [(root, frozenset())]
    while stack:
        element, seen = stack.pop()
        if lname(element.tag) in ("edam_topic", "edam_operation"):
            text = (element.text or "").strip()
            if text:
                terms.add(text)
        if lname(element.tag) == "macros":
            continue
        for child in element:
            if lname(child.tag) == "expand":
                name = child.get("macro")
                if name in definitions and name not in seen:
                    stack.append((definitions[name], seen | {name}))
            else:
                stack.append((child, seen))
    return sorted(terms)


def build_description(root: ET.Element, definitions: dict[str, ET.Element],
                      tokens: dict[str, str]) -> str:
    """Tool name + description; short helpers fall back to the help text."""
    name = clean_text(substitute_tokens(root.get("name") or "", tokens))
    description = clean_text(substitute_tokens(
        render_text(find_child(root, "description"), definitions), tokens))
    if len(description) < 40:
        description += " " + clean_text(substitute_tokens(
            render_text(find_child(root, "help"), definitions), tokens))[:400]
    return clean_text(" ".join(part for part in (name, description) if part))


def collect_tools(tools_dir: Path, exclude_dirs: set[str],
                  skip_tools_with_edam: bool) -> list[ToolRecord]:
    tools: list[ToolRecord] = []
    if not tools_dir.is_dir():
        return tools
    for suite_dir in sorted(p for p in tools_dir.iterdir() if p.is_dir()):
        for path in sorted(suite_dir.rglob("*.xml")):
            rel_parts = path.relative_to(suite_dir).parts
            if any(part.lower() in exclude_dirs for part in rel_parts[:-1]):
                continue
            try:
                root = ET.parse(path).getroot()
            except ET.ParseError:
                continue
            if lname(root.tag) != "tool":
                continue

            definitions = load_macro_definitions(path, suite_dir)
            tokens = load_token_definitions(path, suite_dir)
            existing = collect_edam_terms(root, definitions)
            tool_id = clean_text(substitute_tokens(root.get("id") or "", tokens))
            if not tool_id or TOKEN_RE.search(tool_id):
                tool_id = path.stem
            tools.append(ToolRecord(
                suite_id=suite_dir.name,
                suite_folder=suite_dir.name,
                tool_id=tool_id,
                path=path,
                description=build_description(root, definitions, tokens),
                existing_edam=existing,
                needs_annotation=(not existing) if skip_tools_with_edam else True,
            ))
    return tools


def stage_scan(tools_dir: Path, exclude_dirs: set[str],
               skip_tools_with_edam: bool) -> list[ToolRecord]:
    tools = collect_tools(tools_dir, exclude_dirs, skip_tools_with_edam)
    with_edam = sum(1 for tool in tools if tool.existing_edam)
    log(f"\n[2/4] SCAN      {len(tools)} wrapper(s) in {tools_dir}: "
        f"{with_edam} already have EDAM, {len(tools) - with_edam} without")
    return tools


# ---------------------------------------------------------------------------
# Stage 3 - EDAM annotation through the MCP server
# ---------------------------------------------------------------------------
def is_edam_server_dir(path: Path) -> bool:
    return (path / "edam_mcp" / "main.py").is_file() or \
           (path / ".venv" / "bin" / "edam-mcp").is_file()


def resolve_mcp(cfg: dict, base: Path) -> dict:
    """Resolve how to launch the EDAM MCP server (no hardcoded paths)."""
    mcp = cfg["mcp"]
    command = str(mcp.get("command") or "auto")
    args = [str(a) for a in (mcp.get("args") or [])]
    server_dir_raw = str(mcp.get("server_dir") or "")
    token_python = str(mcp.get("python") or "auto")
    cwd: str | None = None

    server_dir: Path | None = None
    if server_dir_raw:
        server_dir = resolve_path(server_dir_raw, base)
        if not is_edam_server_dir(server_dir):
            sys.exit(
                f"mcp.server_dir does not look like an edam-mcp checkout: {server_dir}\n"
                f"Expected <dir>/edam_mcp/main.py or <dir>/.venv/bin/edam-mcp."
            )
    else:
        candidates = [
            os.environ.get("EDAM_MCP_DIR"),
            str(SCRIPT_DIR / "edammcp"),
            str(SCRIPT_DIR.parent / "edammcp"),
            str(Path.home() / "edammcp"),
        ]
        for candidate in candidates:
            if candidate and is_edam_server_dir(Path(os.path.expanduser(candidate))):
                server_dir = Path(os.path.expanduser(candidate))
                break

    if command == "auto":
        venv_script = server_dir / ".venv" / "bin" / "edam-mcp" if server_dir else None
        module = server_dir / "edam_mcp" / "main.py" if server_dir else None
        if venv_script and venv_script.is_file():
            command, cwd = str(venv_script), str(server_dir)
        elif module and module.is_file():
            python = token_python
            if python == "auto":
                venv_python = server_dir / ".venv" / "bin" / "python"
                python = str(venv_python) if venv_python.is_file() else \
                    (shutil.which("python3") or sys.executable)
            command, args, cwd = python, ["-m", "edam_mcp.main"], str(server_dir)
        else:
            on_path = shutil.which("edam-mcp")
            if on_path:
                command = on_path
                resolved = Path(on_path).resolve()
                if resolved.parent.name == "bin" and (resolved.parent.parent / "edam_mcp").is_dir():
                    cwd = str(resolved.parent.parent)
            else:
                sys.exit(
                    "Could not locate the EDAM MCP server.\n"
                    "Set mcp.server_dir in config.yaml (folder containing the "
                    "edam_mcp package) or pass --mcp-server-dir, e.g.\n"
                    "  mcp:\n"
                    "    server_dir: /path/to/edammcp"
                )
    else:
        expanded = os.path.expanduser(command)
        if os.sep in expanded and not os.path.isabs(expanded):
            command = str(resolve_path(expanded, base))

    env = os.environ.copy()
    env.update({str(k): str(v) for k, v in (mcp.get("env") or {}).items()})
    if "EDAM_CACHE_DIR" not in env and server_dir and (server_dir / ".cache").is_dir():
        env["EDAM_CACHE_DIR"] = str(server_dir / ".cache")
    if cwd:
        env.setdefault("PYTHONPATH", cwd)

    return {
        "command": command,
        "args": args,
        "cwd": cwd,
        "env": env,
        "tool": str(mcp.get("tool") or "map_to_edam_concept_tool"),
        "timeout": float(mcp.get("timeout") or 900),
        "server_dir": str(server_dir) if server_dir else "",
    }


def cache_key(text: str, max_results: int, min_confidence: float) -> str:
    return f"{max_results}|{min_confidence:.4f}|{sha1(text)}"


def load_annotation_cache(path: Path) -> dict:
    if path.exists():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("entries"), dict):
                return data
        except json.JSONDecodeError:
            pass
    return {"version": 1, "entries": {}}


def keep_per_type(matches: list[dict], per_type: dict[str, int],
                  include_identifier: bool) -> list[dict]:
    """Best N matches per concept type, in a stable type order."""
    types = list(TYPE_ORDER) + (["Identifier"] if include_identifier else [])
    buckets: dict[str, list[dict]] = {t: [] for t in types}
    for match in sorted(matches, key=lambda m: -float(m.get("confidence", 0))):
        ctype = match.get("concept_type")
        if ctype in buckets and len(buckets[ctype]) < per_type.get(ctype, 0):
            buckets[ctype].append(match)
    kept: list[dict] = []
    for ctype in types:
        for match in buckets[ctype]:
            kept.append({
                "type": ctype,
                "label": match.get("concept_label", ""),
                "uri": short_uri(match.get("concept_uri", "")),
                "confidence": round(float(match.get("confidence", 0)), 3),
            })
    return kept


async def annotate_candidates(tools: list[ToolRecord], cfg: dict, mcp: dict,
                              cache_path: Path, results_dir: Path,
                              refresh: bool, limit: int) -> dict[str, dict]:
    """Call the MCP mapping tool for every tool that needs annotation."""
    candidates = [tool for tool in tools if tool.needs_annotation]
    if limit:
        candidates = candidates[:limit]
    if not candidates:
        log("\n[3/4] ANNOTATE  nothing to do (no wrapper without EDAM)")
        return {}

    annotation = cfg["annotation"]
    max_results = int(annotation["max_results"])
    min_confidence = float(annotation["min_confidence"])
    per_type = parse_per_type(annotation["per_type"])
    include_identifier = bool(annotation.get("include_identifier"))

    cache = load_annotation_cache(cache_path)
    entries = cache["entries"]
    results: dict[str, dict] = {}
    pending: list[ToolRecord] = []

    for tool in candidates:
        if not tool.description:
            results[tool.key] = {"tool": tool, "status": "failed",
                                 "error": "empty description", "kept": [], "raw": None}
            continue
        key = cache_key(tool.description, max_results, min_confidence)
        if not refresh and key in entries:
            raw = entries[key]
            results[tool.key] = {
                "tool": tool, "status": "cached", "error": "",
                "kept": keep_per_type([dump_model(m) for m in raw.get("matches", [])],
                                      per_type, include_identifier),
                "raw": raw,
            }
        else:
            pending.append(tool)

    log(f"\n[3/4] ANNOTATE  {len(candidates)} wrapper(s): "
        f"{len(results)} from cache, {len(pending)} to query")
    if not pending:
        log("  annotation cache covers everything - MCP server not started")
        log("  (use --refresh-annotation to query the server again)")
        return results

    try:
        from fastmcp import Client
        from fastmcp.client.transports import StdioTransport
    except ImportError:
        sys.exit(
            "The workflow needs the 'fastmcp' package to talk to the MCP server.\n"
            "Run it with the server virtualenv, e.g.\n"
            f"  {mcp['server_dir']}/.venv/bin/python run_workflow.py\n"
            "or use ./run_workflow.sh, which finds a suitable interpreter."
        )

    log(f"  MCP: {mcp['command']} {' '.join(mcp['args'])}  (tool {mcp['tool']})")
    log("  first call may take ~1 min while the server builds EDAM embeddings")

    dirty = 0
    started = time.monotonic()
    transport = StdioTransport(command=mcp["command"], args=mcp["args"],
                               env=mcp["env"], cwd=mcp["cwd"])
    try:
        async with Client(transport, timeout=mcp["timeout"]) as client:
            available = {tool.name for tool in await client.list_tools()}
            if mcp["tool"] not in available:
                sys.exit(f"MCP server has no tool {mcp['tool']!r}; available: "
                         f"{', '.join(sorted(available))}")

            for index, tool in enumerate(pending, 1):
                try:
                    response = await client.call_tool(
                        mcp["tool"],
                        {"request": {
                            "description": tool.description,
                            "max_results": max_results,
                            "min_confidence": min_confidence,
                        }},
                    )
                    raw = dump_model(response.data)
                    if not isinstance(raw, dict):
                        raise RuntimeError(f"unexpected MCP payload: {type(raw)!r}")
                    entries[cache_key(tool.description, max_results, min_confidence)] = raw
                    status = "annotated"
                    dirty += 1
                except Exception as exc:  # noqa: BLE001 - keep the run going
                    results[tool.key] = {"tool": tool, "status": "failed",
                                         "error": str(exc), "kept": [], "raw": None}
                    log(f"  [{index:>3}/{len(pending)}] {tool.suite_folder}/"
                        f"{tool.tool_id}: FAILED {exc}")
                    continue

                matches = [dump_model(m) for m in raw.get("matches", [])]
                kept = keep_per_type(matches, per_type, include_identifier)
                results[tool.key] = {"tool": tool, "status": status, "error": "",
                                     "kept": kept, "raw": raw}
                if dirty % 10 == 0:
                    write_json(cache_path, cache)
                counts = ", ".join(f"{t}={sum(1 for k in kept if k['type'] == t)}"
                                   for t in TYPE_ORDER)
                log(f"  [{index:>3}/{len(pending)}] {tool.suite_folder}/"
                    f"{tool.tool_id}: {len(matches)} matches, kept {len(kept)} "
                    f"({counts})")
    finally:
        write_json(cache_path, cache)

    elapsed = time.monotonic() - started
    log(f"  -> queried {sum(r['status'] == 'annotated' for r in results.values())}, "
        f"cached {sum(r['status'] == 'cached' for r in results.values())}, "
        f"failed {sum(r['status'] == 'failed' for r in results.values())} "
        f"in {elapsed:.0f}s")
    return results


# ---------------------------------------------------------------------------
# Stage 4 - write inventory, annotations and summary
# ---------------------------------------------------------------------------
ANNOTATION_FIELDS = ["Suite ID", "Tool ID", "Tool path", "EDAM type",
                     "EDAM label", "EDAM URI", "Confidence"]
INVENTORY_FIELDS = ["Suite ID", "Suite folder", "Tool ID", "Tool path",
                    "Has EDAM", "Existing EDAM terms", "Annotated",
                    "Kept terms", "Status"]


def write_outputs(tools: list[ToolRecord], results: dict[str, dict],
                  download_report: list[dict], cfg: dict, paths: dict,
                  mcp: dict, base: Path) -> dict:
    tools_dir: Path = paths["tools_dir"]
    results_dir: Path = paths["results_dir"]
    results_dir.mkdir(parents=True, exist_ok=True)

    suite_map = {row["folder"]: row["suite_id"] for row in download_report}
    # Duplicate Suite IDs (same id in two repositories) keep the disambiguated
    # folder name, e.g. gcms2isocor-genouest, so rows stay distinguishable.
    id_counts: dict[str, int] = {}
    for row in download_report:
        id_counts[row["suite_id"]] = id_counts.get(row["suite_id"], 0) + 1
    for row in download_report:
        if id_counts.get(row["suite_id"], 0) > 1:
            suite_map[row["folder"]] = row["folder"]

    inventory_rows: list[dict] = []
    annotation_rows: list[list] = []
    json_tools: list[dict] = []
    type_counts = {t: 0 for t in TYPE_ORDER}
    total_kept = 0

    for tool in tools:
        suite_id = suite_map.get(tool.suite_folder, tool.suite_id)
        tool_path = display_path(tool.path, base)
        result = results.get(tool.key)

        if result is None:
            if tool.needs_annotation:
                state = "not run"
            else:
                state = "skipped (has EDAM)"
        elif result["status"] == "failed":
            state = f"failed: {result['error']}"
        elif result["status"] == "cached":
            state = "cached"
        else:
            state = "annotated"

        kept = result["kept"] if result else []
        processed = bool(result) and result["status"] in ("annotated", "cached")
        inventory_rows.append({
            "Suite ID": suite_id,
            "Suite folder": tool.suite_folder,
            "Tool ID": tool.tool_id,
            "Tool path": tool_path,
            "Has EDAM": "yes" if tool.existing_edam else "no",
            "Existing EDAM terms": "; ".join(tool.existing_edam),
            "Annotated": "yes" if processed else "no",
            "Kept terms": len(kept),
            "Status": state,
        })

        if result is None:
            continue

        if not kept:
            annotation_rows.append([suite_id, tool.tool_id, tool_path, "", "", "", ""])
        for term in kept:
            annotation_rows.append([suite_id, tool.tool_id, tool_path,
                                    term["type"], term["label"], term["uri"],
                                    f"{term['confidence']:.3f}"])
            type_counts[term["type"]] = type_counts.get(term["type"], 0) + 1
            total_kept += 1

        json_tools.append({
            "suite_id": suite_id,
            "suite_folder": tool.suite_folder,
            "tool_id": tool.tool_id,
            "path": tool_path,
            "existing_edam": tool.existing_edam,
            "description": tool.description,
            "status": result["status"],
            "error": result["error"],
            "kept": kept,
            "matches": [dump_model(m) for m in (result["raw"] or {}).get("matches", [])],
        })

    inventory_path = results_dir / "tools_inventory.csv"
    with open(inventory_path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=INVENTORY_FIELDS)
        writer.writeheader()
        writer.writerows(inventory_rows)

    annotations_path = results_dir / "edam_annotations.csv"
    with open(annotations_path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(ANNOTATION_FIELDS)
        writer.writerows(annotation_rows)

    annotations_json_path = results_dir / "edam_annotations.json"
    include_identifier = bool(cfg["annotation"].get("include_identifier"))
    per_type = parse_per_type(cfg["annotation"]["per_type"])
    active_types = list(TYPE_ORDER) + (["Identifier"] if include_identifier else [])
    write_json(annotations_json_path, {
        "generated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "annotation_parameters": {
            "tool": mcp["tool"],
            "min_confidence": cfg["annotation"]["min_confidence"],
            "max_results": cfg["annotation"]["max_results"],
            "per_type": {t: per_type.get(t, 0) for t in active_types},
            "include_identifier": include_identifier,
            "skip_tools_with_edam": bool(cfg["annotation"].get("skip_tools_with_edam")),
        },
        "tools": json_tools,
    })

    download_counts = {status: sum(r["status"] == status for r in download_report)
                       for status in ("OK", "cached", "PARTIAL", "FAILED")}
    annotation_counts = {
        "annotated": sum(r["status"] == "annotated" for r in results.values()),
        "cached": sum(r["status"] == "cached" for r in results.values()),
        "failed": sum(r["status"] == "failed" for r in results.values()),
    }
    summary = {
        "generated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "config_file": str(paths["config"]),
        "curated_tools_tsv": str(paths["curated_tools"]),
        "github_mode": cfg["github"]["mode"],
        "mcp": {"command": mcp["command"], "args": mcp["args"],
                "cwd": mcp["cwd"], "tool": mcp["tool"]},
        "download": download_counts,
        "tools_total": len(tools),
        "tools_with_edam": sum(1 for tool in tools if tool.existing_edam),
        "tools_without_edam": sum(1 for tool in tools if not tool.existing_edam),
        "annotation": annotation_counts,
        "terms_kept": total_kept,
        "terms_per_type": type_counts,
        "outputs": {
            "tools_dir": str(paths["tools_dir"]),
            "download_report": str(results_dir / "download_report.tsv"),
            "inventory": str(inventory_path),
            "annotations_csv": str(annotations_path),
            "annotations_json": str(annotations_json_path),
            "annotation_cache": str(results_dir / ".edam_cache.json"),
        },
        "download_failures": [
            {"suite": row["folder"], "notes": row["notes"]}
            for row in download_report if row["status"] in ("FAILED", "PARTIAL")
        ],
        "annotation_failures": [
            {"suite": result["tool"].suite_folder,
             "tool_id": result["tool"].tool_id, "error": result["error"]}
            for result in results.values() if result["status"] == "failed"
        ],
    }
    summary_path = results_dir / "run_summary.json"
    write_json(summary_path, summary)

    log("\n[4/4] REPORT")
    log(f"  wrappers      : {len(tools)} ({summary['tools_with_edam']} with EDAM, "
        f"{summary['tools_without_edam']} without)")
    log(f"  annotated     : {annotation_counts['annotated']} new, "
        f"{annotation_counts['cached']} from cache, {annotation_counts['failed']} failed")
    log(f"  EDAM terms    : {total_kept} "
        f"({', '.join(f'{t} {n}' for t, n in type_counts.items())})")
    log(f"  results       : {results_dir}")
    for name in ("download_report.tsv", "tools_inventory.csv",
                 "edam_annotations.csv", "edam_annotations.json", "run_summary.json"):
        log(f"    - {results_dir / name}")
    return summary


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG,
                        help=f"YAML configuration (default: {DEFAULT_CONFIG})")
    parser.add_argument("--write-config", action="store_true",
                        help="write the config template and exit")
    parser.add_argument("--curated-tools", type=Path,
                        help="override curated_tools_tsv")
    parser.add_argument("--tools-dir", type=Path, help="override tools_dir")
    parser.add_argument("--results-dir", type=Path, help="override results_dir")
    parser.add_argument("--cache-dir", type=Path, help="override cache_dir")
    parser.add_argument("--github-mode", choices=["auto", "tarball", "api"],
                        help="override github.mode")
    parser.add_argument("--github-token", help="override github.token")
    parser.add_argument("--keep-tarballs", action="store_true", default=None,
                        help="keep downloaded repository archives in cache_dir/tarballs")
    parser.add_argument("--mcp-command", help="override mcp.command")
    parser.add_argument("--mcp-server-dir", type=Path,
                        help="folder of the edam-mcp checkout")
    parser.add_argument("--mcp-tool", help="override mcp.tool")
    parser.add_argument("--threshold", type=float,
                        help="override annotation.min_confidence")
    parser.add_argument("--per-type",
                        help="terms per EDAM type: '5' or 'Topic=7,Data=5'")
    parser.add_argument("--max-results", type=int,
                        help="override annotation.max_results (1-20)")
    parser.add_argument("--include-identifier", action="store_true", default=None,
                        help="also keep Identifier matches")
    parser.add_argument("--annotate-all", action="store_true",
                        help="annotate wrappers that already have EDAM too")
    parser.add_argument("--limit", type=int, default=0,
                        help="annotate only the first N wrappers (testing)")
    parser.add_argument("--force-download", action="store_true",
                        help="re-download wrappers even if present")
    parser.add_argument("--refresh-annotation", action="store_true",
                        help="ignore the annotation cache and query again")
    parser.add_argument("--skip-download", action="store_true")
    parser.add_argument("--skip-annotation", action="store_true")
    return parser


def apply_cli(cfg: dict, args: argparse.Namespace) -> None:
    if args.curated_tools:
        cfg["curated_tools_tsv"] = str(args.curated_tools)
    if args.tools_dir:
        cfg["tools_dir"] = str(args.tools_dir)
    if args.results_dir:
        cfg["results_dir"] = str(args.results_dir)
    if args.cache_dir:
        cfg["cache_dir"] = str(args.cache_dir)
    if args.github_mode:
        cfg["github"]["mode"] = args.github_mode
    if args.github_token is not None:
        cfg["github"]["token"] = args.github_token
    if args.keep_tarballs:
        cfg["github"]["keep_tarballs"] = True
    if args.mcp_command:
        cfg["mcp"]["command"] = args.mcp_command
    if args.mcp_server_dir:
        cfg["mcp"]["server_dir"] = str(args.mcp_server_dir)
    if args.mcp_tool:
        cfg["mcp"]["tool"] = args.mcp_tool
    if args.threshold is not None:
        cfg["annotation"]["min_confidence"] = args.threshold
    if args.per_type:
        current = parse_per_type(cfg["annotation"]["per_type"])
        text = str(args.per_type).strip()
        if "=" not in text:
            current.update({t: int(text) for t in TYPE_ORDER})
        else:
            for part in text.split(","):
                if not part.strip():
                    continue
                key, _, count = part.partition("=")
                ctype = key.strip().capitalize()
                if ctype not in TYPE_ORDER + ("Identifier",):
                    raise SystemExit(f"unknown EDAM type {key!r}")
                current[ctype] = int(count)
        cfg["annotation"]["per_type"] = current
    if args.max_results is not None:
        if not 1 <= args.max_results <= 20:
            raise SystemExit("--max-results must be between 1 and 20 (MCP limit)")
        cfg["annotation"]["max_results"] = args.max_results
    if args.include_identifier:
        cfg["annotation"]["include_identifier"] = True
    if args.annotate_all:
        cfg["annotation"]["skip_tools_with_edam"] = False


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config_path = Path(os.path.expanduser(args.config)).resolve()

    if args.write_config:
        if config_path.exists():
            log(f"{config_path} already exists - not overwritten")
            return 1
        write_config_template(config_path)
        log(f"wrote {config_path}")
        return 0

    cfg = load_config(config_path)
    apply_cli(cfg, args)
    base = config_path.parent

    paths = {
        "config": config_path,
        "base": base,
        "curated_tools": resolve_path(cfg["curated_tools_tsv"], base),
        "tools_dir": resolve_path(cfg["tools_dir"], base),
        "results_dir": resolve_path(cfg["results_dir"], base),
        "cache_dir": resolve_path(cfg["cache_dir"], base),
    }
    if not paths["curated_tools"].exists() and not args.skip_download:
        sys.exit(
            f"curated tools TSV not found: {paths['curated_tools']}\n"
            f"Put curated_tools.tsv next to config.yaml, set 'curated_tools_tsv', "
            f"or pass --curated-tools."
        )

    mcp = resolve_mcp(cfg, base)
    per_type = parse_per_type(cfg["annotation"]["per_type"])
    max_results = int(cfg["annotation"]["max_results"])
    if not 1 <= max_results <= 20:
        sys.exit(f"annotation.max_results must be between 1 and 20 (MCP limit), "
                 f"got {max_results}")
    github_mode = str(cfg["github"]["mode"]).lower()
    if github_mode == "auto":
        github_mode = "api" if cfg["github"].get("token") else "tarball"
    if github_mode not in ("tarball", "api"):
        sys.exit(f"github.mode must be auto, tarball or api, got {github_mode!r}")
    cfg["github"]["mode"] = github_mode

    log("=" * 78)
    log("Galaxy wrapper download + EDAM MCP annotation")
    log("=" * 78)
    log(f"  config        : {config_path}")
    log(f"  curated TSV   : {paths['curated_tools']}")
    log(f"  tools dir     : {paths['tools_dir']}")
    log(f"  results dir   : {paths['results_dir']}")
    log(f"  github mode   : {github_mode}")
    log(f"  MCP server    : {mcp['command']} {' '.join(mcp['args'])}")
    log(f"  MCP cwd       : {mcp['cwd'] or '(inherit)'}")
    log(f"  MCP tool      : {mcp['tool']}")
    active_types = list(TYPE_ORDER) + (
        ["Identifier"] if cfg["annotation"].get("include_identifier") else [])
    log(f"  annotation    : threshold {cfg['annotation']['min_confidence']}, "
        f"max {cfg['annotation']['max_results']}, "
        + ", ".join(f"{t}={per_type.get(t, 0)}" for t in active_types)
        + f", skip wrappers with EDAM="
          f"{cfg['annotation']['skip_tools_with_edam']}")

    suites: list[Suite] = []
    if not args.skip_download:
        suites = read_suites(paths["curated_tools"])
        download_report = stage_download(
            suites, paths["tools_dir"], paths["cache_dir"], paths["results_dir"],
            {**cfg["github"], "mode": github_mode}, args.force_download)
    else:
        report_path = paths["results_dir"] / "download_report.tsv"
        if report_path.exists():
            with open(report_path, encoding="utf-8", newline="") as fh:
                download_report = list(csv.DictReader(fh, delimiter="\t"))
            for row in download_report:
                row["files"] = int(row.get("files") or 0)
            log(f"\n[1/4] DOWNLOAD  skipped, reusing {report_path}")
        else:
            download_report = []
            log("\n[1/4] DOWNLOAD  skipped")

    exclude_dirs = {str(d).lower() for d in cfg["github"].get("exclude_dirs", [])}
    tools = stage_scan(paths["tools_dir"], exclude_dirs,
                       bool(cfg["annotation"]["skip_tools_with_edam"]))

    results: dict[str, dict] = {}
    if not args.skip_annotation:
        results = asyncio.run(annotate_candidates(
            tools, cfg, mcp, paths["results_dir"] / ".edam_cache.json",
            paths["results_dir"], args.refresh_annotation, args.limit))
    else:
        log("\n[3/4] ANNOTATE  skipped")

    summary = write_outputs(tools, results, download_report, cfg, paths, mcp, base)

    failures = summary["download"]["FAILED"] + summary["annotation"]["failed"]
    if failures:
        log(f"\nDONE with {failures} failure(s) - see run_summary.json")
        return 1
    log("\nDONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())

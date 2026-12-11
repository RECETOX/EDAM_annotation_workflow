#!/usr/bin/env bash
# Thin launcher for run_workflow.py.
#
# The workflow needs a Python with both 'fastmcp' (MCP client) and 'PyYAML'.
# The EDAM MCP server virtualenv already has them, so this script looks for an
# interpreter in this order:
#   1. $WORKFLOW_PYTHON
#   2. ./.venv/bin/python
#   3. the virtualenv that owns the 'edam-mcp' executable on PATH
#   4. $EDAM_MCP_DIR/.venv/bin/python
#   5. python3 on PATH
# The first one that can import fastmcp and yaml is used.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
candidates=()

if [[ -n "${WORKFLOW_PYTHON:-}" ]]; then
  candidates+=("$WORKFLOW_PYTHON")
fi
if [[ -x "$HERE/.venv/bin/python" ]]; then
  candidates+=("$HERE/.venv/bin/python")
fi
if command -v edam-mcp >/dev/null 2>&1; then
  exe="$(readlink -f "$(command -v edam-mcp)")"
  if [[ -x "$(dirname "$exe")/python" ]]; then
    candidates+=("$(dirname "$exe")/python")
  fi
fi
if [[ -n "${EDAM_MCP_DIR:-}" && -x "${EDAM_MCP_DIR}/.venv/bin/python" ]]; then
  candidates+=("${EDAM_MCP_DIR}/.venv/bin/python")
fi
# Same server-dir fallbacks as run_workflow.py (auto-detection, not required).
for server_dir in "$HERE/edammcp" "$HERE/../edammcp" "$HOME/edammcp"; do
  if [[ -x "$server_dir/.venv/bin/python" ]]; then
    candidates+=("$server_dir/.venv/bin/python")
  fi
done
if command -v python3 >/dev/null 2>&1; then
  candidates+=("$(command -v python3)")
fi

for py in "${candidates[@]}"; do
  if "$py" -c 'import fastmcp, yaml' >/dev/null 2>&1; then
    exec "$py" "$HERE/run_workflow.py" "$@"
  fi
done

echo "No Python interpreter with both 'fastmcp' and 'PyYAML' was found." >&2
if ((${#candidates[@]})); then
  echo "Tried: ${candidates[*]}" >&2
else
  echo "Tried: none" >&2
fi
cat >&2 <<'EOF'

Options:
  - run with the EDAM MCP server virtualenv:
      <edammcp>/.venv/bin/python run_workflow.py
  - or set WORKFLOW_PYTHON to such an interpreter and re-run:
      WORKFLOW_PYTHON=/path/to/python ./run_workflow.sh
EOF
exit 1

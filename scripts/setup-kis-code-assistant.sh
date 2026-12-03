#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
tool_directory="$repo_root/tools/kis-code-assistant"
uv_path="${UV_PATH:-$(command -v uv || true)}"
if [[ -z "$uv_path" && -x "$HOME/.local/bin/uv" ]]; then
    uv_path="$HOME/.local/bin/uv"
fi
if [[ -z "$uv_path" || ! -x "$uv_path" ]]; then
    echo 'Install uv or set UV_PATH to its absolute executable path.' >&2
    exit 1
fi
node_path="$(command -v node)"
command -v npm >/dev/null
command -v codex >/dev/null
"$uv_path" --version

cd -- "$tool_directory"
npm ci --ignore-scripts
package_directory="$tool_directory/node_modules/@koreainvestment/kis-code-assistant-mcp"
cd -- "$package_directory"
"$uv_path" sync --frozen
codex mcp add kis-code-assistant --env "UV_PATH=$uv_path" -- \
    "$node_path" "$package_directory/bin/cli.js"
echo 'KIS Code Assistant registered. Reopen Codex to load the MCP tools.'

#!/usr/bin/env python3
"""Translate a versioned local-model plan into one remote operator command."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


ID = r"[0-9a-f]{32}"
UINT = r"(?:0|[1-9][0-9]{0,19})"
# Public capability names are independent of the model adapter and have no shell syntax.
ACTIONS = {
    "health": ("admin_tool", "health", {}),
    "topology": ("admin_tool", "topology", {}),
    "disks": ("admin_tool", "disks", {}),
    "disk": ("admin_tool", "disk", {"node-id": ID, "disk-id": ID}),
    "inventory": ("admin_tool", "inventory", {"node-id": ID, "disk-id": ID}),
    "metrics": ("admin_tool", "metrics", {"endpoint": r"[a-zA-Z0-9.-]+:[0-9]{1,5}"}),
    "chunk-info": ("admin_tool", "chunk-info", {"node-id": ID, "disk-id": ID, "chunk": UINT}),
    "chunk-verify": ("admin_tool", "chunk-verify",
                     {"node-id": ID, "disk-id": ID, "chunk": UINT, "offset": UINT, "length": UINT}),
    "blob-stat": ("blob_tool", "stat", {"id": ID}),
}


def catalog():
    return {"version": 1, "actions": {k: list(v[2]) for k, v in ACTIONS.items()}}


def command(plan):
    if (not isinstance(plan, dict) or set(plan) != {"version", "action", "args"} or
            type(plan["version"]) is not int or plan["version"] != 1 or
            not isinstance(plan["action"], str) or plan["action"] not in ACTIONS):
        raise ValueError("expected version 1 and a listed action")
    tool, operation, fields = ACTIONS[plan["action"]]
    args = plan["args"]
    if not isinstance(args, dict) or args.keys() != fields.keys():
        raise ValueError(f"expected argument keys {list(fields)}")
    argv = [tool, operation]
    for key, pattern in fields.items():
        value = args[key]
        if not isinstance(value, str) or not re.fullmatch(pattern, value):
            raise ValueError(f"invalid {key}")
        if pattern == UINT and int(value) >= 1 << 64:
            raise ValueError(f"{key} exceeds uint64")
        argv.extend(["--" + key, value])
    if operation == "chunk-verify" and not 0 < int(args["length"]) <= 16 << 20:
        raise ValueError("verify length must be 1..16777216 bytes")
    return argv


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    sub.add_parser("capabilities")
    ask = sub.add_parser("ask", help="ask a local adapter for a proposed plan")
    ask.add_argument("--adapter", type=Path, required=True)
    ask.add_argument("question")
    for name in ("plan", "run"):
        p = sub.add_parser(name)
        p.add_argument("json", help="one versioned JSON object, or - for stdin")
        if name == "run":
            p.add_argument("--coordinator", default=os.environ.get("KYTE_COORDINATOR_ENDPOINTS"))
            p.add_argument("--tools-dir", type=Path)
            p.add_argument("--timeout", type=int, default=15)
    opts = parser.parse_args()
    if opts.mode == "capabilities":
        print(json.dumps(catalog()))
        return 0
    if opts.mode == "ask":
        request = {"question": opts.question, "capabilities": catalog()}
        with tempfile.TemporaryFile(mode="w+") as response:
            subprocess.run([opts.adapter.resolve()], input=json.dumps(request), text=True,
                           stdout=response, check=True, timeout=30)
            response.seek(0)
            raw = response.read(65537)
    else:
        raw = sys.stdin.read(65537) if opts.json == "-" else opts.json
    if len(raw) > 65536:
        raise ValueError("plan exceeds 64 KiB")
    plan = json.loads(raw)
    argv = command(plan)
    if opts.mode != "run":
        print(json.dumps(plan, sort_keys=True))
        return 0
    if not opts.coordinator or not 1 <= opts.timeout <= 300:
        raise ValueError("specify Coordinator seeds and a 1..300 second timeout")
    prefix = Path(__file__).resolve().parent.parent
    tool_dir = opts.tools_dir or (prefix / "tools" if (prefix / "tools" / argv[0]).is_file() else prefix / "bin")
    return subprocess.run([tool_dir.resolve() / argv[0], *argv[1:], "--coordinator", opts.coordinator], timeout=opts.timeout).returncode


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, subprocess.SubprocessError) as e:
        sys.exit(f"aiops: {e}")

"""Offline controls must neither initialize a client nor enable mutations."""
import json
import subprocess
import sys


def run(*args, expected=0):
    p = subprocess.run([sys.argv[1], *args], capture_output=True, text=True, timeout=5)
    assert p.returncode == expected, (args, p)
    return p.stdout


def settings(*args):
    rows = json.loads(run(seed, "--dump-config=json", *args))["settings"]
    return {row["name"]: row for row in rows}


seed = "--coordinator=127.0.0.1:1"
assert "--namespace" in run("--help")
assert "memory-mib" in run("--generate-config")
run(seed, "--check-config")
auto = settings()
assert auto["max-inodes"]["source"] == "derived"
assert auto["namespace"]["value"] == "1"
small = settings("--memory-mib=512", "--namespace=14", "--cpus=1")
assert small["namespace"]["value"] == "14"
assert 0 < int(small["max-inodes"]["value"]) <= int(auto["max-inodes"]["value"])
for args in ((), (seed, seed), (seed, "--namespace=0"), (seed, "--cpus=0"),
             (seed, "--memory-mib=1"), (seed, "--repair=on"), (seed, "--max-inodes=5")):
    run("--check-config", *args, expected=2)

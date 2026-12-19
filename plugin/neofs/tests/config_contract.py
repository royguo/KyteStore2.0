"""Budget planning and schema inspection require no live KyteStore services."""
import json
import subprocess
import sys


def run(*args, ok=True):
    result = subprocess.run([sys.argv[1], *args], capture_output=True, text=True, timeout=5)
    assert (result.returncode == 0) == ok, (args, result)
    return result.stdout


def report(*args):
    doc = json.loads(run(*args, "--dump-config=json"))
    assert doc["version"] == 1
    return {row["name"]: row for row in doc["settings"]}


base = ["--coordinator=127.0.0.1:1", "--cpus=1", "--memory-mib=1024"]
assert "--commit-items" in run("--help")
assert "capacity-bytes" in run("mkfs", "--generate-config")
auto = report(*base, "--shards=8", "--nm-id=1", "--nm-count=2")
assert auto["shard"]["value"] == "1,3,5,7"
assert auto["cache-pages"]["source"] == "derived"
assert auto["cache-pages"]["dependencies"] == ["cpus", "memory-mib"]
assert auto["segment-bytes"]["source"] == "superblock"
assert auto["segment-bytes"]["value"] == "at mount"
explicit = report(*base, "--cache-pages=0", "--blob-io-threads=1", "--commit-items=128")
assert explicit["cache-pages"]["requested"] == explicit["cache-pages"]["value"] == "0"
assert explicit["blob-io-threads"]["source"] == "command-line"
assert explicit["commit-items"]["value"] == "128"
assert report("mkfs", *base, "--capacity-bytes=8192")["capacity-bytes"]["value"] == "8192"
for invalid in (["--cache-pages=1", "--cache-pages=2"], ["--cache-pages=4294967295"],
                ["--read-parallelism=2"], ["--nm-id=3", "--nm-count=3"], ["--shard=0,0"],
                ["--shard=2", "--shards=2"], ["--rpc-merge-filesize-upper-limit=1024",
                                                "--rpc_merge_filesize_upper_limit=2048"]):
    run(*base, "--check-config", *invalid, ok=False)

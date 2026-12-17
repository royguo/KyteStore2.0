"""Check both public families against the versioned dynamic symbol table."""

from pathlib import Path
import re
import subprocess
import sys


def main(nm, library):
    include = Path(__file__).resolve().parents[2] / "include/neofs/c"
    declarations = set()
    for header, hdfs in (("sdk.h", False), ("hdfs.h", True)):
        text = (include / header).read_text()
        text = re.sub(r"//.*", "", text)
        names = re.findall(r"^(?!typedef\b)[^()\n]*?\b(neofs_\w+)\s*\(", text, re.M)
        if not names or len(names) != len(set(names)):
            raise SystemExit(f"Missing or duplicate function declarations in {header}")
        if any(name.startswith("neofs_hdfs_") != hdfs for name in names):
            raise SystemExit(f"Wrong C function prefix in {header}")
        declarations.update(names)
    output = subprocess.check_output([nm, "-D", "--defined-only", library], text=True)
    names = {line.split()[-1] for line in output.splitlines() if line.strip()}
    expected = {"NEOFS_1"} | {name + "@@NEOFS_1" for name in declarations}
    if names != expected:
        raise SystemExit(f"Missing exports {sorted(expected - names)}, unexpected exports {sorted(names - expected)}")


if __name__ == "__main__":
    main(*sys.argv[1:])

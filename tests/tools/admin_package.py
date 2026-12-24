"""Build the console independently and exercise the two packaged deployment paths."""

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile


def verify(source):
    version = (source / "adminserver/VERSION").read_text().strip()
    assert re.search(r"project\(KyteStore2 VERSION " + re.escape(version) + r" ", (source / "CMakeLists.txt").read_text())
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        shutil.copytree(source / "adminserver", root / "adminserver",
                        ignore=shutil.ignore_patterns("build*", "admin-data", "admin.json"))
        shutil.copy2(source / "build_admin_server.sh", root)
        # Supply only the shared wire sources and packaging helpers. No server build,
        # third-party checkout, generated SDK or parent Git repository is available.
        shared = ["cmake/ClangLibcxx.cmake", "scripts/package-release.py", "plugin/common/neofs_inspection.h"]
        shared += [f"src/common/{name}.cc" for name in ("control_frame", "control_socket", "coordinator_rpc", "membership")]
        shared += [p.relative_to(source) for folder in ("src", "include") for p in (source / folder).rglob("*.h")]
        for entry in shared:
            (root / entry).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source / entry, root / entry)
        # A deployment watcher may consume the checksum immediately on creation.
        # It must never see a zero-length file while a large archive is being hashed.
        with subprocess.Popen([root / "build_admin_server.sh", "--output", root / "packages"], cwd=root) as build:
            while build.poll() is None:
                for ready in (root / "packages").glob("*.tar.gz.sha256"):
                    assert len(ready.read_text().split()) == 2, "published an incomplete checksum"
                try:
                    build.wait(timeout=0.05)
                except subprocess.TimeoutExpired:
                    pass
            assert build.returncode == 0, "standalone AdminServer build failed"
        archive, = (root / "packages").glob("*.tar.gz")
        checksum = Path(str(archive) + ".sha256").read_text().split()
        assert checksum == [hashlib.sha256(archive.read_bytes()).hexdigest(), archive.name]
        destination = root / "installed"
        destination.mkdir()
        subprocess.run(["tar", "-xzf", archive, "-C", destination], check=True)
        home, = destination.iterdir()
        binary = home / "bin/kytestore-admin"
        assert subprocess.check_output([binary, "version"], text=True).strip() == version
        assert all((home / name).is_file() for name in ("licenses/Boost.txt", "libs/libpq.so.5", "libs/libcurl.so.4", "LICENSE"))
        targets = root / "state/plugin-targets/kitecache.json"
        command = [binary, "plugin-targets", "--state", root / "state", "--plugin", "kitecache"]
        subprocess.run([*command, "10.0.0.8:9108"], check=True)
        assert json.loads(targets.read_text()) == [{"targets": ["10.0.0.8:9108"]}]
        subprocess.run([*command, "--clear"], check=True)
        assert json.loads(targets.read_text()) == []
        cfg = home / "admin.json"
        password = "test-credential-must-stay-private"
        uri = f"postgres://test:{password}@127.0.0.1:5432/expected"
        env = os.environ.copy()
        env.pop("KYTE_ADMIN_PG", None)
        subprocess.run([home / "deploy.sh", "--configure-only"], text=True,
                       input="127.0.0.1:9700\n" + uri + "\n\nno\n", env=env, check=True)
        assert json.loads(cfg.read_text())["postgres"] == uri
        env["KYTE_ADMIN_PG"] = uri
        previous = cfg.read_bytes()

        def check_deploy(*options, succeeds=False):
            result = subprocess.run([home / "deploy.sh", *options], text=True, env=env,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=8)
            assert password not in result.stdout, "deployment printed the PostgreSQL credential"
            assert (result.returncode == 0) == succeeds
            assert cfg.read_bytes() == previous, "failed deployment replaced the working configuration"
            return result.stdout

        assert "KYTE_ADMIN_PG" in check_deploy("--help", succeeds=True)
        assert "not defined" in check_deploy("--unknown-option")
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            probe.listen()
            listen = f"127.0.0.1:{probe.getsockname()[1]}"
            assert "address already in use" in check_deploy("--coordinator", "coordinator-a:9700", "--listen", listen)
        assert "--with-monitoring" in check_deploy("--coordinator", "coordinator-a:9700", "--listen", listen, "--monitoring")
        with socket.socket() as closed:
            closed.bind(("127.0.0.1", 0))
            invalid = uri.replace("5432", str(closed.getsockname()[1]))
            assert "catalog unavailable" in check_deploy("--coordinator", "coordinator-a:9700", "--listen", listen, "--pg", invalid)
        # Pause the deployment at PostgreSQL preflight, after the shell
        # has exec'd the long-lived server, then reject the connection.
        with socket.socket() as pg:
            pg.bind(("127.0.0.1", 0))
            pg.listen()
            pg.settimeout(8)
            dsn = uri.replace("5432", str(pg.getsockname()[1]))
            for option in (["--pg", dsn], ["--pg=" + dsn]):
                command = [home / "deploy.sh", "--coordinator", "coordinator-a:9700", "--listen", listen, *option]
                with subprocess.Popen(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as child:
                    conn, _ = pg.accept()
                    with conn:
                        argv = Path(f"/proc/{child.pid}/cmdline").read_bytes()
                    output, _ = child.communicate(timeout=8)
                    assert child.returncode and cfg.read_bytes() == previous
                    assert password.encode() not in argv + output, "credential retained by the server command"
        # Offline configuration can target a different machine with the full bundle.
        subprocess.run([home / "deploy.sh", "--coordinator", "coordinator-a:9700,coordinator-b:9700", "--listen", listen,
                        "--configure-only", "--monitoring"],
                       env=env, check=True)
        value = json.loads(cfg.read_text())
        assert value["monitoring"] and value["coordinators"] == ["coordinator-a:9700", "coordinator-b:9700"]
        assert cfg.stat().st_mode & 0o777 == 0o600
        result = subprocess.run([binary, "serve", "--config", cfg, "--state", root / "state"], text=True,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=5)
        assert result.returncode and "--with-monitoring" in result.stdout and uri not in result.stdout


if __name__ == "__main__":
    verify(Path(sys.argv[1]).resolve())

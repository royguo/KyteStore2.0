"""Build selected Java clients and exercise them on a disposable multi-NM filesystem."""
import argparse
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import xml.etree.ElementTree as xml

import commit_faults

HERE = Path(__file__).resolve().parent
PLUGIN = HERE.parents[1]
ROOT = PLUGIN.parents[1]
SUITES = ("parquet", "orc", "iceberg", "flink", "paimon", "spark", *commit_faults.JOINT)
FLINK_SUITES = ("flink", "flink-paimon")
DEPENDENCIES = "org.apache.maven.plugins:maven-dependency-plugin:3.8.1:build-classpath"


def select(value):
    if value == "all":
        return SUITES
    names = value.split(",")
    if not set(names) <= set(SUITES) or len(set(names)) != len(names):
        raise argparse.ArgumentTypeError("choose distinct suites from " + ", ".join(SUITES))
    return names


def options():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", type=select, default="all", metavar="LIST",
                        help="all (default) or a comma-separated subset of " + ", ".join(SUITES))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--build-only", action="store_true", help="resolve and compile only, without starting servers")
    mode.add_argument("--test-only", action="store_true", help="use previously compiled tests without Maven or javac")
    parser.add_argument("--offline", action="store_true", help="resolve dependencies from the local Maven cache")
    parser.add_argument("--core-build", type=Path, default=ROOT / "build-release-libcxx-ut")
    parser.add_argument("--neofs-root", type=Path, default=os.getenv("NEOFS_ROOT", ROOT / "output/neofs"))
    sdk = ROOT / "output/release/sdk"
    if not sdk.exists() and (ROOT / "output/debug/sdk").exists():
        sdk = ROOT / "output/debug/sdk"
    parser.add_argument("--sdk-root", type=Path, default=os.getenv("KYTESTORE_SDK_ROOT", sdk),
                        help="installed KyteStore Blob SDK prefix for runtime linking")
    parser.add_argument("--build-dir", type=Path, default=PLUGIN / "build-ecosystem")
    parser.add_argument("--timeout", type=int, default=180, help="seconds per JVM (default 180)")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("timeout must be positive")
    args.build_dir = args.build_dir.resolve()
    args.neofs_root = args.neofs_root.resolve()
    args.core_build = args.core_build.resolve()
    args.sdk_root = args.sdk_root.resolve()
    return args


def class_name(suite):
    return commit_faults.JOINT.get(suite, suite.capitalize() + "Case")


def prepare(args, suite):
    folder = args.build_dir / suite
    folder.mkdir(parents=True, exist_ok=True)
    jar = args.neofs_root / "java/neofs-hadoop.jar"
    inputs = [HERE / "pom.xml", HERE / "Harness.java", HERE / (class_name(suite) + ".java"), jar]
    extra = [HERE / "CommitProbe.java"] if suite in commit_faults.JOINT else []
    inputs.extend(extra)
    if suite in FLINK_SUITES:
        # Only this classpath loads the optional FileSystemFactory. Never bundle Flink in the Hadoop JAR.
        src = PLUGIN / "bindings/flink/src/main"
        adapter = folder / "neofs-flink.jar"
        sources = sorted((src / "java").rglob("*.java"))
        inputs.extend([*sources, src / "resources/META-INF/services/org.apache.flink.core.fs.FileSystemFactory"])
    signature = hashlib.sha256(b"".join(f.read_bytes() for f in inputs)).hexdigest()
    stamp, cp = folder / "compiled", folder / "classpath"
    if not args.test_only:
        stamp.unlink(missing_ok=True)
        cp.unlink(missing_ok=True)
        command = ["mvn", "-B", "-ntp", "-f", inputs[0], "-P" + suite, DEPENDENCIES,
                   "-Dmdep.outputFile=" + str(cp)]
        if args.offline:
            command.append("-o")
        subprocess.run(command, check=True)
    if not cp.exists() or not all(Path(f).is_file() for f in cp.read_text().strip().split(os.pathsep)):
        raise RuntimeError(f"{suite}: missing dependencies, run --build-only first")
    dependencies = os.pathsep.join([str(jar), cp.read_text().strip()])
    if suite in FLINK_SUITES:
        if not args.test_only:
            with tempfile.TemporaryDirectory(dir=folder) as tmp:
                subprocess.run(["javac", "--release", "17", "-encoding", "UTF-8", "-proc:none", "-Xlint:all",
                                "-Werror", "-cp", dependencies, "-d", tmp, *sources], check=True)
                subprocess.run(["jar", "--create", "--file", adapter, "-C", tmp, ".",
                                "-C", src / "resources", "."], check=True)
            print(f"Flink adapter: {adapter}", flush=True)
        if not adapter.is_file():
            raise RuntimeError("missing NeoFS Flink adapter, run --build-only for the selected suite first")
        dependencies += os.pathsep + str(adapter)
    classes = folder / "classes"
    if not args.test_only:
        classes.mkdir(exist_ok=True)
        subprocess.run(["javac", "--release", "17", "-encoding", "UTF-8", "-proc:none", "-cp", dependencies,
                        "-d", classes, inputs[1], inputs[2], *extra], check=True)
        stamp.write_text(signature)
    if not stamp.exists() or stamp.read_text() != signature or not (classes / (class_name(suite) + ".class")).exists():
        raise RuntimeError(f"{suite}: missing or stale tests, run --build-only again")
    return os.pathsep.join([str(classes), dependencies])


def failure_message(exc):
    # A full Spark classpath can fill the terminal and obscure the actual failure.
    if isinstance(exc, subprocess.CalledProcessError):
        return f"{Path(exc.cmd[0]).name} exited with status {exc.returncode}"
    if isinstance(exc, subprocess.TimeoutExpired):
        return f"{Path(exc.cmd[0]).name} timed out after {exc.timeout:.2f} s"
    return str(exc)


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


@contextmanager
def filesystem(args, logs):
    # Never attach a destructive test to the operator's cluster. Disks and the
    # private database live only until every JVM and server has shut down.
    sys.path[:0] = [str(ROOT / "tests/chaos"), str(ROOT / "tests/ut/integration")]
    from cluster_chaos import Cluster
    from postgres_fixture import private_database
    from temporary_postgres import TemporaryPostgres
    with ExitStack() as stack:
        scratch = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="neofs-ecosystem-")))
        pg = stack.enter_context(TemporaryPostgres())
        env = stack.enter_context(private_database(pg.env))
        cluster = Cluster(args.core_build, env, scratch, logs, default_chunks=True, disk_count=4,
                          image_mib=512, second_metaserver=False)
        stack.callback(cluster.close)
        cluster.bootstrap()
        server = args.neofs_root / "bin/neofs_metaserver"
        base = ["--coordinator=" + cluster.address, "--cpus=2", "--memory-mib=1024"]
        with (logs / "mkfs.log").open("w") as log:
            subprocess.run([server, "mkfs", *base, "--shards=4", "--capacity-bytes=1073741824"],
                           stdout=log, stderr=log, env=env, timeout=45, check=True)
        if any(s in commit_faults.JOINT for s in args.suite):
            pair = commit_faults.Publications(stack, server, base, env, logs, stop)

            def check_cluster():
                cluster.check_live()
                pair.healthy()

            yield cluster.address, scratch, check_cluster, pair
            return
        servers = []
        for index in range(2):
            log = stack.enter_context((logs / f"nm-{index}.log").open("w"))
            proc = subprocess.Popen([server, *base, "--nm-count=2", f"--nm-id={index}", "--takeover=off",
                                     "--space-report-ms=1000", "--trace-every=1"],
                                    stdout=log, stderr=log, env=env)
            stack.callback(stop, proc)
            servers.append((proc, Path(log.name)))

        def healthy():
            cluster.check_live()
            for proc, path in servers:
                if proc.poll() is not None:
                    raise RuntimeError(f"NM stopped, see {path}")

        deadline = time.monotonic() + 60
        while True:
            healthy()
            if all(path.read_bytes().count(b"NeoFS ready namespace=") == 2 for _, path in servers):
                break
            if time.monotonic() > deadline:
                raise RuntimeError(f"timed out mounting four shards, see {logs}")
            time.sleep(0.1)
        yield cluster.address, scratch, healthy, None


def configure(work, address, probe=False):
    # Flink and Paimon can construct Hadoop configurations inside their own
    # classloaders. Make the same private endpoint available to those clients.
    values = {"fs.neofs.impl": "io.kytestore.neofs.NeoFileSystem", "fs.neofs.coordinator": address,
              "fs.neofs.cpu.cores": "2", "fs.neofs.memory.mib": "192", "fs.neofs.namespace.id": "1",
              "fs.defaultFS": "file:///"}
    if probe:
        values["fs.neofs.impl"] = "CommitProbe"
    conf = xml.Element("configuration")
    for key, value in values.items():
        prop = xml.SubElement(conf, "property")
        xml.SubElement(prop, "name").text = key
        xml.SubElement(prop, "value").text = value
    xml.ElementTree(conf).write(work / "core-site.xml", encoding="UTF-8")


def run(args, clients):
    logs = Path(tempfile.mkdtemp(prefix="run-", dir=args.build_dir))
    print(f"Logs at {logs}", flush=True)
    results = {}
    lib = next((root for root in (args.neofs_root / "lib", args.neofs_root / "lib64")
                if (root / "libneofs_java.so").is_file()), None)
    if not lib:
        raise RuntimeError("install NeoFS with --with-java before running the tests")
    # Both the NM and JNI load the installed Blob SDK. Keep any caller-supplied
    # paths for the C++ runtime and the KyteStore test binaries.
    paths = [lib, args.sdk_root / "lib", args.sdk_root / "lib64"]
    search = [str(path) for path in paths if path.is_dir()]
    if os.environ.get("LD_LIBRARY_PATH"):
        search.append(os.environ["LD_LIBRARY_PATH"])
    os.environ["LD_LIBRARY_PATH"] = os.pathsep.join(search)
    with filesystem(args, logs) as (address, scratch, healthy, pair):
        for suite, cp in clients.items():
            work = scratch / suite
            work.mkdir()
            configure(work, address)
            java = ["java", "-ea", "-Xmx1536m", "-XX:ActiveProcessorCount=4", "-Djava.net.preferIPv4Stack=true",
                    "-Djava.library.path=" + str(lib), "-Djava.io.tmpdir=" + str(work),
                    "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn"]
            if suite in ("spark", "flink", *commit_faults.JOINT):
                for module in ("java.lang", "java.nio", "java.util", "sun.nio.ch"):
                    java.append(f"--add-opens=java.base/{module}=ALL-UNNAMED")
            java.extend(["-cp", str(work) + os.pathsep + cp, class_name(suite), address])
            start = time.monotonic()
            log = logs / f"{suite}.log"
            print(f"Running {suite}", flush=True)
            limitations = []
            error = None
            try:
                with log.open("w") as output:
                    env = dict(os.environ, HADOOP_CONF_DIR=str(work), SPARK_LOCAL_IP="127.0.0.1",
                               SPARK_LOCAL_DIRS=str(work), TMPDIR=str(work))
                    if suite in commit_faults.JOINT:
                        commit_faults.exercise(pair, suite, java, work, env, output, args.timeout,
                                               lambda probe: configure(work, address, probe))
                    else:
                        subprocess.run(java, stdout=output, stderr=output, cwd=work, env=env,
                                       check=True, timeout=args.timeout)
                lines = log.read_text(errors="replace").splitlines()
                limitations = [line[len("LIMITATION "):] for line in lines if line.startswith("LIMITATION ")]
                if f"PASS {suite}" not in lines:
                    raise RuntimeError("JVM exited before verification")
                status = "PASS"
            except (subprocess.SubprocessError, RuntimeError) as failure:
                error = failure_message(failure)
                print(f"{suite}: {error} (see {log})", file=sys.stderr)
                status = "FAIL"
            results[suite] = {"status": status, "seconds": round(time.monotonic() - start, 2)}
            if error:
                results[suite]["error"] = error
            if limitations:
                results[suite]["limitations"] = limitations
                for item in limitations:
                    print(f"LIMITATION {item}", flush=True)
            print(f"{status} {suite} ({results[suite]['seconds']} s)", flush=True)
            (logs / "results.json").write_text(json.dumps(results, indent=2) + "\n")
            healthy()
        if pair and all(r["status"] == "PASS" for r in results.values()):
            row = pair.check_storage()
            print(f"PASS fsck ({row['checked']} shards, {row['files']} files)", flush=True)
    return int(any(r["status"] != "PASS" for r in results.values()))


def main():
    args = options()
    if not (args.neofs_root / "java/neofs-hadoop.jar").is_file():
        raise RuntimeError("run ./build_plugins.sh --plugin neofs --with-java or set --neofs-root")
    required = [] if args.test_only else ["mvn", "javac"]
    if set(FLINK_SUITES).intersection(args.suite) and not args.test_only:
        required.append("jar")
    if not args.build_only:
        required.append("java")
        if not (args.neofs_root / "bin/neofs_metaserver").is_file():
            raise RuntimeError(f"missing neofs_metaserver under {args.neofs_root}, set --neofs-root")
        if any(s in commit_faults.JOINT for s in args.suite) and not (args.neofs_root / "bin/neofs_fsck").is_file():
            raise RuntimeError("install neofs_fsck for the joint commit suites")
        for role in ("coordinator", "metaserver", "chunkserver"):
            if not (args.core_build / ("kytestore_" + role)).is_file():
                raise RuntimeError(f"missing core test binaries under {args.core_build}, set --core-build")
    for program in required:
        if not shutil.which(program):
            raise RuntimeError(f"missing {program} on PATH, see plugin/neofs/tests/ecosystem/README.md")
    clients = {name: prepare(args, name) for name in args.suite}
    return 0 if args.build_only else run(args, clients)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        sys.exit(main())
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        sys.exit(f"NeoFS ecosystem tests failed: {failure_message(exc)}")

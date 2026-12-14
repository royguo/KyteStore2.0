#!/usr/bin/env python3
"""Build, verify and publish one matching Linux server and SDK package pair."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile


HOST_LIBS = {"libc.so.6", "libm.so.6", "libdl.so.2", "libpthread.so.0", "librt.so.1",
             "libresolv.so.2", "libutil.so.1", "libanl.so.1", "libmvec.so.1"}
CLEAN_ENV = {k: v for k, v in os.environ.items() if k not in ("LD_LIBRARY_PATH", "LD_PRELOAD", "LD_AUDIT")}
CLEAN_ENV["LC_ALL"] = "C"
SERVERS = ("kytestore_chunkserver", "kytestore_metaserver", "kytestore_coordinator")
ROLES = ("server", "sdk")
AGENT_GUIDE = "aiops/skills.md"
DOCS_INDEX = "docs/README.md"
STDLIB = {"libcxx": "libc++.so.1", "libstdcxx": "libstdc++.so.6"}
PROFILE = {"debug": "dbg", "release": "rel"}


def output(*args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def archive_member(info):
    # A portable installation does not depend on the build account's identity.
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    return info


def cache_values(build):
    pairs = re.findall(r"^(\w+):\w+=(.*)$", (build / "CMakeCache.txt").read_text(), re.M)
    return dict(pairs)


def archive_name(role, profile, version, arch, stdlib):
    if role not in ROLES or stdlib not in STDLIB:
        raise ValueError(f"Invalid distribution: {role} {stdlib}")
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError(f"Invalid product version: {version}")
    return f"kytestore-{role}-{PROFILE[profile]}-v{version}-{arch}-{stdlib}"


def is_elf(path):
    if not path.is_file() or path.is_symlink():
        return False
    with path.open("rb") as stream:
        return stream.read(4) == b"\x7fELF"


def dependencies(binary, env, stdlib):
    data = output("ldd", binary, env=env)
    for line in data.splitlines():
        if "not found" in line:
            raise RuntimeError(f"{binary.name}: unresolved dependency: {line.strip()}")
        match = re.fullmatch(r"\s*(\S+) => (.+) \(0x[0-9a-f]+\)\s*", line)
        if match:
            name, library = match.groups()
            if name in STDLIB.values() and name != STDLIB[stdlib]:
                raise RuntimeError(f"{binary.name} loads {name} in a {stdlib} build")
            if name not in HOST_LIBS:
                yield name, Path(library).resolve()
        elif "=>" in line:
            raise RuntimeError(f"Unrecognized loader output: {line}")


def binaries(stage):
    for directory in ("bin", "tools", "tools/bench_tool", "libs"):
        subdir = stage / directory
        if subdir.is_dir():
            yield from filter(is_elf, sorted(subdir.iterdir()))


def bundle_libraries(build, stage, profile, stdlib):
    lib = stage / "libs"
    roots = list(binaries(stage))
    own = {p.resolve() for p in lib.iterdir() if p.is_file()}
    copied = {}
    for root in roots:
        if profile == "release":
            subprocess.run(["objcopy", "--strip-debug", root], check=True)
        # The build tree still has the search paths for private dependency prefixes.
        for name, source in dependencies(build / root.name, dict(os.environ, LC_ALL="C"), stdlib):
            target = lib / name
            if target.resolve() in own:
                continue
            if name in copied and copied[name] != source:
                raise RuntimeError(f"Two different libraries provide {name}")
            if name not in copied:
                real = lib / source.name
                if real.exists() and digest(real) != digest(source):
                    raise RuntimeError(f"Conflicting library file {source.name}")
                shutil.copy2(source, real)
                if target != real:
                    target.symlink_to(real.name)
                copied[name] = source
    for binary in binaries(stage):
        relative = "$ORIGIN" if binary.parent == lib else "$ORIGIN/" + os.path.relpath(lib, binary.parent)
        if output("patchelf", "--print-rpath", binary) != relative:
            subprocess.run(["patchelf", "--set-rpath", relative, binary], check=True)
    return copied


def verify_stdlib(binary, stdlib):
    needed = set(re.findall(r"\(NEEDED\).*?\[([^\]]+)\]", output("readelf", "-d", binary, env=CLEAN_ENV)))
    runtimes = needed.intersection(STDLIB.values())
    if runtimes != {STDLIB[stdlib]}:
        raise RuntimeError(f"{binary.name}: expected C++ runtime {STDLIB[stdlib]}, found {sorted(runtimes)}")


def verify(stage, role, version, stdlib):
    lib = (stage / "libs").resolve()
    versions = set()
    for binary in binaries(stage):
        for name, path in dependencies(binary, CLEAN_ENV, stdlib):
            if path.parent != lib:
                raise RuntimeError(f"{binary.name} resolves {name} outside the bundle: {path}")
        versions.update(tuple(map(int, s.split("."))) for s in
                        re.findall(r"\bGLIBC_(\d+(?:\.\d+)+)\b", output("readelf", "-V", binary)))
    for root in ("libkytestore_sdk.so", "libkytestore_client.so"):
        verify_stdlib(lib / root, stdlib)
    minimum = ".".join(map(str, max(versions)))
    if role == "sdk":
        if any((stage / d).exists() for d in ("bin", "tools", "benchmarks", "aiops", "docs")):
            raise RuntimeError("Server dependencies in the public SDK package")
        header = (stage / "include/kytestore/version.h").read_text()
        if f'#define KYTESTORE_VERSION_STRING "{version}"' not in header:
            raise RuntimeError("Installed SDK header has a different product version")
        return minimum
    for guide in ("README.md", DOCS_INDEX, AGENT_GUIDE):
        if not (stage / guide).is_file():
            raise RuntimeError(f"Missing server documentation: {guide}")
    for program in [stage / "tools/chunk_tools", *(stage / "bin" / name for name in SERVERS)]:
        verify_stdlib(program, stdlib)
        if output(program, "--version", env=CLEAN_ENV) != f"{program.name} {version}":
            raise RuntimeError(f"{program.name}: installed product version mismatch")
    for tool in ("blob_tool", "admin_tool"):
        subprocess.run([stage / "tools" / tool, "--help"], env=CLEAN_ENV, check=True)
    for name in ("chunk_fio", "blob_fio"):
        subprocess.run([stage / "tools" / name, "--parse-only", "--name=engine-load", "--filename=check",
                        "--size=4k", "--rw=read"], env=CLEAN_ENV, check=True)
    for name in ("chunk_bench", "ms_bench", "coordinator_bench", "blob_bench"):
        subprocess.run([stage / "tools/bench_tool" / name, "--help"], env=CLEAN_ENV, check=True)
    subprocess.run([stage / "aiops/aiops", "capabilities"], env=CLEAN_ENV, check=True)
    if (stage / "bin/kytestore_coordinator").is_file():
        subprocess.run([stage / "bin/kytestore_coordinator", "--help"], env=CLEAN_ENV, check=True)
    return minimum


def sdk_isal_archive(cache):
    library = cache.get("KYTE_ISAL_LIBRARY", "")
    headers = cache.get("KYTE_ISAL_INCLUDE_DIR", "")
    if (cache.get("KYTE_ENABLE_ISAL", "").upper() in ("ON", "TRUE", "1", "YES", "Y") and
            headers and not headers.endswith("-NOTFOUND") and library.endswith(".a")):
        return Path(library)
    return None


def notices(stage, cache, libs, role):
    dest = stage / ("licenses" if role == "adminserver" else "share/licenses")
    provided = Path(os.environ["KYTE_LICENSE_DIR"]) if os.environ.get("KYTE_LICENSE_DIR") else None
    def notice(name, *candidates):
        folder = dest / name
        if folder.is_dir() and any(p.is_file() for p in folder.rglob("*")):
            return
        if provided and (provided / name).is_dir():
            shutil.copytree(provided / name, folder, dirs_exist_ok=True)
            return
        for p in candidates:
            if p.is_file():
                folder.mkdir(exist_ok=True)
                shutil.copy2(p, folder / p.name)
                return
        raise RuntimeError(f"Supply upstream notices in KYTE_LICENSE_DIR/{name}/")

    doc = Path("/usr/share/doc")
    if role != "adminserver":
        photon = Path(cache["PHOTON_ROOT"])
        photon_src = Path(cache_values(photon)["CMAKE_HOME_DIRECTORY"]) if (photon / "CMakeCache.txt").exists() else photon
        notice("PhotonLibOS", photon_src / "LICENSE", photon / "LICENSE")
        if cache["KYTE_YAML_LIBRARY"].endswith(".a"):
            notice("LibYAML", doc / "libyaml-0-2/copyright")
    if role == "server":
        spdk = Path(cache["SPDK_ROOT"])
        notice("SPDK", spdk / "LICENSE")
        shutil.copytree(spdk / "dpdk/license", dest / "DPDK", dirs_exist_ok=True)
        for name in ("isa-l", "isa-l-crypto"):
            if (spdk / name / "LICENSE").exists():
                notice(name, spdk / name / "LICENSE")
        notice("protobuf", Path(cache["Protobuf_INCLUDE_DIR"]).parent / "LICENSE", doc / "libprotobuf32/copyright")
        notice("snappy", Path(cache["SNAPPY_INCLUDE_DIR"]).parent / "share/doc/snappy/COPYING",
               doc / "libsnappy1v5/copyright")
    archive = sdk_isal_archive(cache)
    if archive and (role == "sdk" or archive.resolve() != (spdk / "isa-l/.libs/libisal.a").resolve()):
        notice("SDK-ISA-L", archive.parent.parent / "LICENSE", doc / "libisal-dev/copyright")
    if role != "adminserver" and cache["LIBAIO_LIBRARY"].endswith(".a"):
        notice("libaio", Path(cache["LIBAIO_LIBRARY"]).parent.parent / "share/doc/libaio/COPYING",
               doc / "libaio1/copyright")
    packages = {}
    for soname, source in libs.items():
        if provided and (provided / soname).is_dir():
            notice(soname)
            packages[soname] = soname
            continue
        llvm = re.search(r"(.*/usr)/lib/llvm-(\d+)/", str(source))
        if llvm and soname in ("libc++.so.1", "libc++abi.so.1", "libunwind.so.1"):
            prefix = {"libc++.so.1": "libc++1", "libc++abi.so.1": "libc++abi1", "libunwind.so.1": "libunwind"}[soname]
            base = f"{prefix}-{llvm[2]}"
            docs = Path(llvm[1]) / "share/doc"
            # Ubuntu 24.04 renamed the runtime packages during the time64 transition.
            package = next((name for name in (base, base + "t64") if (docs / name / "copyright").is_file()
                            or (provided and (provided / name).is_dir())), base)
            notice(package, docs / package / "copyright")
        else:
            package = ""
            if shutil.which("dpkg-query"):
                for path in (str(source), str(source).removeprefix("/usr"), "*/" + source.name):
                    query = subprocess.run(["dpkg-query", "-S", path], capture_output=True, text=True)
                    if query.returncode == 0:
                        package = query.stdout.splitlines()[0].split(":")[0]
                        break
            if not package:
                raise RuntimeError(f"Supply upstream notices in KYTE_LICENSE_DIR/{soname}/")
            notice(package, doc / package / "copyright")
        packages[soname] = package
    if Path("/usr/share/common-licenses").is_dir():
        shutil.copytree("/usr/share/common-licenses", dest / "common-licenses", dirs_exist_ok=True)
    return packages


def revision(root, build, out):
    def git(*args):
        return subprocess.check_output(["git", "-C", root, *args])
    if not (root / ".git").exists():
        return None, None  # Source releases still carry the product version from project().
    commit = git("rev-parse", "HEAD").decode().strip()
    changes = git("diff", "--binary", "HEAD")
    extra = git("ls-files", "--others", "--exclude-standard", "-z").split(b"\0")
    h = hashlib.sha256(changes)
    dirty = bool(changes)
    for name in filter(None, extra):
        path = root / os.fsdecode(name)
        if any(p != root and path.is_relative_to(p) for p in (build, out)):
            continue
        kind = path.lstat().st_mode
        if stat.S_ISLNK(kind):
            value = os.fsencode(os.readlink(path))
        elif stat.S_ISREG(kind):
            value = digest(path).encode()
        else:
            continue
        h.update(name + b"\0" + value)
        dirty = True
    return commit, h.hexdigest() if dirty else None


def static_inputs(cache, role):
    files = {"PhotonLibOS": Path(cache["PHOTON_ROOT"]) / "output/libphoton.a"}
    sdk_archive = sdk_isal_archive(cache)
    if sdk_archive:
        files["SDK-ISA-L"] = sdk_archive
    if cache["KYTE_YAML_LIBRARY"].endswith(".a"):
        files["LibYAML"] = Path(cache["KYTE_YAML_LIBRARY"])
    if cache["LIBAIO_LIBRARY"].endswith(".a"):
        files["libaio"] = Path(cache["LIBAIO_LIBRARY"])
    if role == "server":
        spdk = Path(cache["SPDK_ROOT"])
        files["SPDK"] = spdk / "build/lib/libspdk_blob.a"
        flags = (spdk / "build/include/spdk/config.h").read_text()
        for option, name, archive in (("ISAL", "isa-l", "libisal.a"), ("ISAL_CRYPTO", "isa-l-crypto", "libisal_crypto.a")):
            if re.search(rf"^#define SPDK_CONFIG_{option} 1$", flags, re.M):
                files[name] = spdk / name / ".libs" / archive
        if sdk_archive and files.get("isa-l") == sdk_archive:
            del files["SDK-ISA-L"]
        for key, name in (("Protobuf_LIBRARY", "protobuf"), ("SNAPPY_LIBRARY", "snappy")):
            if cache[key].endswith(".a"):
                files[name] = Path(cache[key])
    result = {name: {"archive": path.name, "sha256": digest(path)} for name, path in files.items()}
    if role == "server":
        if match := re.search(r"^#define SPDK_CONFIG_ARCH (\S+)$", flags, re.M):
            result["SPDK"]["target_arch"] = match[1]
        result["DPDK"] = {"version": (spdk / "dpdk/VERSION").read_text().strip()}
        for name, path in (("SPDK", spdk), ("DPDK", spdk / "dpdk")):
            if (path / ".git").exists():
                result[name]["git_commit"] = output("git", "-C", path, "rev-parse", "HEAD")
    return result


def write_installer(template, stage, manifest):
    role, stdlib, arch = (manifest[k] for k in ("package", "cxx_runtime", "architecture"))
    links = manifest["symlinks"]
    fields = {"@PACKAGE@": archive_name(role, manifest["profile"], manifest["version"], arch, stdlib),
              "@ROLE@": role, "@STDLIB@": stdlib, "@ARCH@": arch, "@GLIBC@": manifest["required_glibc"],
              "@LOADER@": manifest["elf_interpreter"],
              "@LINKS@": "\n".join(f"{path}\t{target}" for path, target in sorted(links.items()))}
    script = template.read_text()
    for key, value in fields.items():
        script = script.replace(key, value)
    installer = stage / "install.sh"
    installer.write_text(script)
    installer.chmod(0o755)


def stage_package(build, cache, stage, role, version, profile, arch, stdlib, source):
    # The fleet tools need both runtime DSOs. Development headers and CMake exports belong to the SDK.
    components = ("Runtime", "SDK") if role == "sdk" else ("Runtime", "Unspecified", "ServerDocs")
    for component in components:
        subprocess.run(["cmake", "--install", build, "--prefix", stage, "--component", component], check=True)
    libs = bundle_libraries(build, stage, profile, stdlib)
    minimum = verify(stage, role, version, stdlib)
    manifest = {
        "package": role, "version": version, "profile": profile, "cxx_runtime": stdlib,
        "git_commit": source[0], "working_tree_changes_sha256": source[1], "platform": platform.system(),
        "architecture": arch, "required_glibc": minimum, "installer": "install.sh",
        "elf_interpreter": output("patchelf", "--print-interpreter", build / "kytestore_chunkserver"),
        "compiler": output(cache.get("CMAKE_CXX_COMPILER") or cache["KYTE_CLANGXX"], "--version").splitlines()[0],
        "static_components": static_inputs(cache, role), "runtime_libraries": notices(stage, cache, libs, role),
        "symlinks": {str(p.relative_to(stage)): os.readlink(p) for p in sorted(stage.rglob("*")) if p.is_symlink()},
    }
    if role == "server":
        manifest.update(backend="spdk-aio", tools=sorted(p.name for p in (stage / "tools").iterdir() if p.is_file() and os.access(p, os.X_OK)),
                        benchmarks=sorted(p.name for p in (stage / "tools/bench_tool").iterdir() if p.is_file() and os.access(p, os.X_OK)),
                        aiops="aiops/aiops", agent_guide=AGENT_GUIDE, documentation=DOCS_INDEX,
                        servers=list(SERVERS), demos=["kyte_chunk_demo", "kyte_spdk_demo"],
                        runtime_data={"openssl_config_for_minimal_hosts": "share/kytestore/openssl.cnf",
                                      "https_trust_store": "deployment"})
    else:
        manifest["bindings"] = sorted(set(filter(None, cache.get("KYTE_BINDINGS", "").split(";"))))
    (stage / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    write_installer(Path(cache["CMAKE_HOME_DIRECTORY"]) / "cmake/release/install.sh.in", stage, manifest)
    listing = stage / "SHA256SUMS"
    listing.write_text("".join(f"{digest(p)}  {p.relative_to(stage)}\n" for p in sorted(stage.rglob("*"))
                               if p.is_file() and not p.is_symlink()))
    subprocess.run([stage / "install.sh", "--check"], env=CLEAN_ENV, check=True)
    name = archive_name(role, profile, version, arch, stdlib)
    # Create the tar outside the installed tree so it cannot contain itself or its transport checksum.
    archive = stage.parent / (name + ".tar.gz")
    with tarfile.open(archive, "w:gz", compresslevel=5) as tar:
        tar.add(stage, arcname=name, filter=archive_member)
    archive = archive.rename(stage / archive.name)
    (stage / (archive.name + ".sha256")).write_text(f"{digest(archive)}  {archive.name}\n")
    return digest(listing)


def publish_pair(out, pair, version, profile, arch, stdlib, identity):
    # Both archives, manifests and checksums exist before the profile pointer is switched.
    with (out / ".package.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        current = out / profile
        if current.exists() and not current.is_symlink():
            raise RuntimeError(f"Cannot replace a user-managed directory: {current}")
        target = out / ".bundles" / f"{profile}-v{version}-{arch}-{stdlib}-{identity}"
        target.parent.mkdir(exist_ok=True)
        if target.exists():
            for role in ROLES:
                dest = target / role
                if (dest / "SHA256SUMS").read_bytes() != (pair / role / "SHA256SUMS").read_bytes():
                    raise RuntimeError(f"Existing {role} payload differs: {dest}")
                name = archive_name(role, profile, version, arch, stdlib)
                for check in ("SHA256SUMS", name + ".tar.gz.sha256"):
                    subprocess.run(["sha256sum", "--quiet", "-c", check], cwd=dest, check=True)
                manifest = json.loads((dest / "manifest.json").read_text())
                links = {str(p.relative_to(dest)): os.readlink(p) for p in dest.rglob("*") if p.is_symlink()}
                if links != manifest["symlinks"]:
                    raise RuntimeError(f"Existing {role} payload has different library links: {dest}")
        else:
            pair.rename(target)
        link = pair.parent / "current"
        link.symlink_to(target.relative_to(out), target_is_directory=True)
        link.replace(current)


def package(root, build, out):
    cache = cache_values(build)
    version, profile, arch = cache["CMAKE_PROJECT_VERSION"], cache["CMAKE_BUILD_TYPE"].lower(), platform.machine()
    stdlib = cache["KYTE_CXX_STDLIB"]
    if stdlib not in STDLIB:
        raise ValueError(f"Unsupported C++ standard library: {stdlib}")
    source = revision(root, build, out)
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".stage-", dir=out) as tmp:
        pair = Path(tmp) / "pair"
        keys = [stage_package(build, cache, pair / role, role, version, profile, arch, stdlib, source) for role in ROLES]
        identity = hashlib.sha256("".join(keys).encode()).hexdigest()[:16]
        publish_pair(out, pair, version, profile, arch, stdlib, identity)
    for role in ROLES:
        print(f"Archive: {out / profile / role / (archive_name(role, profile, version, arch, stdlib) + '.tar.gz')}")


def package_adminserver(build, stage):
    """Ship the console with the same relocatable runtime closure as the native distributions."""
    binary = stage / "bin/kytestore-admin"
    shutil.copy2(build / binary.name, binary)
    (stage / "libs").mkdir()
    linkage = output("readelf", "-d", binary, env=CLEAN_ENV)
    stdlib = "libcxx" if STDLIB["libcxx"] in linkage else "libstdcxx"
    verify_stdlib(binary, stdlib)
    libs = bundle_libraries(build, stage, "release", stdlib)
    notices(stage, {}, libs, "adminserver")
    for name, path in dependencies(binary, CLEAN_ENV, stdlib):
        if path.parent != stage / "libs":
            raise RuntimeError(f"AdminServer resolves {name} outside its package: {path}")
    subprocess.run([binary, "version"], env=CLEAN_ENV, check=True, stdout=subprocess.DEVNULL)


def verify_host_install(build):
    stdlib = cache_values(build)["KYTE_CXX_STDLIB"]
    env = dict(os.environ, LC_ALL="C")
    for entry in (build / "install_manifest.txt").read_text().splitlines():
        path = Path(entry)
        if is_elf(path):
            if path.name in SERVERS or path.name.startswith(("libkytestore_client.so.", "libkytestore_sdk.so.")):
                verify_stdlib(path, stdlib)
            list(dependencies(path, env, stdlib))


if __name__ == "__main__":
    try:
        if len(sys.argv) == 3 and sys.argv[1] == "--check-install":
            verify_host_install(Path(sys.argv[2]))
        elif len(sys.argv) == 4 and sys.argv[1] == "--adminserver":
            package_adminserver(Path(sys.argv[2]).resolve(), Path(sys.argv[3]).resolve())
        else:
            package(*(Path(arg).resolve() for arg in sys.argv[1:]))
    except (OSError, KeyError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        sys.exit(f"Packaging failed: {error}")

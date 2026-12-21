"""Quote, approve and execute parameterized experiments on private Alibaba Cloud nodes."""

import base64
from concurrent.futures import ThreadPoolExecutor, as_completed
import gzip
import hashlib
import ipaddress
import json
import math
from pathlib import Path
import re
import select
import sys
import tarfile
from threading import Event
import time
import uuid

from cli_setup import DEFAULT_PROFILE, cli_profile_name
from cloud import CloudError
from dev import rdma_report
from dev_cloud import DEV_SUBNET, DevCloud, batches
from lifecycle import load, lock, save
from topology import IMAGE_ID, REGION, ZONE, money, stamp, validate_settings

HERE = Path(__file__).resolve().parent
PRESETS = HERE / "dev"
NAME = re.compile(r"[a-z][a-z0-9_-]{0,30}")
SKU = re.compile(r"ecs\.[a-zA-Z0-9.-]+")
DEFAULTS = dict(image_id=IMAGE_ID, boot_gib=40, ttl_minutes=60)
FIO_DEFAULTS = dict(block_bytes=65536, size_mib=1024, rounds=1, port=18515)


def arguments(parser, state):
    action = parser.add_mutually_exclusive_group()
    for key in ("describe", "preview"):
        action.add_argument("--" + key, action="store_true", help="offline plan" if key == "describe" else "read-only ECS quote")
    for key in ("approve", "status", "release"):
        action.add_argument("--" + key, metavar="RUN_ID")
    preset = parser.add_mutually_exclusive_group()
    preset.add_argument("--experiment", choices=("inventory", "runtime-five", "fio-rdma", "rdma-link", "sdk-transport"))
    preset.add_argument("--spec", type=Path, help="experiment JSON with roles, parameters and ordered guest scripts")
    parser.add_argument("--bundle", type=Path, help="local binary archive to send to the private nodes")
    parser.add_argument("--interactive", action="store_true",
                        help="review RDMA measurements and run follow-ups on the same pair until finish or expiry")
    parser.add_argument("--role", action="append", metavar="NAME=COUNT@SKU", help="add or replace a node group")
    parser.add_argument("--rdma-role", action="append", metavar="NAME", help="request a primary elastic RDMA interface")
    parser.add_argument("--param", action="append", metavar="KEY=VALUE", help="experiment parameter passed as data to guests")
    for key in ("region", "zone", "image-id", "budget"):
        parser.add_argument("--" + key)
    for key in ("ttl-minutes", "boot-gib"):
        parser.add_argument("--" + key, type=int)
    parser.add_argument("--state-dir", type=Path, default=state)


def integer(value, lo, hi, key):
    if isinstance(value, bool) or not re.fullmatch(r"[0-9]+", str(value)) or not lo <= int(value) <= hi:
        raise ValueError(f"{key} must be an integer between {lo} and {hi}")
    return int(value)


def link_params(params):
    if set(params) != {"size_mib", "suite"} or params["suite"] not in ("full", "send-depth"):
        raise ValueError("rdma-link accepts size_mib and suite=full or send-depth")
    return {"suite": params["suite"], "size_mib": integer(params["size_mib"], 16, 4096, "size_mib")}


def spec_from(args):
    source = args.spec or PRESETS / ((args.experiment or "inventory") + ".json")
    spec = load(source)
    if not isinstance(spec, dict) or set(spec) - {"name", "roles", "params", "steps", "modules", *DEFAULTS}:
        raise ValueError("unknown dev spec field")
    modules = spec.get("modules", [])
    if not isinstance(modules, list) or any(not isinstance(m, str) or not re.fullmatch(r"[a-z][a-z0-9_]*\.py", m)
                                           for m in modules):
        raise ValueError("modules must list adjacent Python module filenames")
    if "modules" in spec:
        spec["modules"] = {m: (source.parent / m).read_text() for m in modules}
    for key, default in DEFAULTS.items():
        spec[key] = getattr(args, key) if getattr(args, key) is not None else spec.get(key, default)
    if not isinstance(spec.get("name"), str) or not NAME.fullmatch(spec["name"]):
        raise ValueError("invalid experiment name")
    roles = spec.get("roles")
    if not isinstance(roles, dict):
        raise ValueError("roles must be an object keyed by role name")
    for override in args.role or []:
        match = re.fullmatch(r"([a-z][a-z0-9_-]{0,30})=([0-9]+)@(ecs\.[a-zA-Z0-9.-]+)", override)
        if not match:
            raise ValueError("--role expects NAME=COUNT@ecs.INSTANCE_TYPE")
        name, count, sku = match.groups()
        if name in roles and not isinstance(roles[name], dict):
            raise ValueError("invalid dev role " + name)
        roles[name] = {**roles.get(name, {}), "count": int(count), "sku": sku}
    for role in args.rdma_role or []:
        if role not in roles or not isinstance(roles[role], dict):
            raise ValueError("unknown RDMA role " + role)
        roles[role]["erdma"] = True
    if not roles:
        raise ValueError("declare at least one dev node")
    for name, role in roles.items():
        if not NAME.fullmatch(name) or not isinstance(role, dict) or set(role) - {"count", "sku", "erdma"}:
            raise ValueError("invalid dev role " + name)
        if not isinstance(role.get("sku"), str) or not SKU.fullmatch(role["sku"]):
            raise ValueError("invalid ECS instance type for " + name)
        role["count"] = integer(role.get("count"), 1, 4092, name + ".count")
        if not isinstance(role.setdefault("erdma", False), bool):
            raise ValueError("erdma must be a boolean")
    if sum(r["count"] for r in roles.values()) > 4092:
        raise ValueError("dev topology exceeds the available addresses in its private /20 subnet")
    spec["ttl_minutes"] = integer(spec["ttl_minutes"], 30, 3 * 365 * 1440, "ECS auto-release time in minutes")
    spec["boot_gib"] = integer(spec["boot_gib"], 20, 2048, "ESSD boot size in GiB")
    if not isinstance(spec["image_id"], str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", spec["image_id"]):
        raise ValueError("invalid image ID")
    params = spec.setdefault("params", {})
    if not isinstance(params, dict):
        raise ValueError("params must be a JSON object")
    for override in args.param or []:
        key, sep, value = override.partition("=")
        if not sep or not NAME.fullmatch(key):
            raise ValueError("--param expects KEY=VALUE")
        params[key] = value
    link_preset = source.resolve() == (PRESETS / "rdma-link.json").resolve()
    sdk_preset = source.resolve() == (PRESETS / "sdk-transport.json").resolve()
    if sdk_preset:
        if set(roles) != {"client", "server"} or any(g["count"] != 1 or not g["erdma"] for g in roles.values()):
            raise ValueError("sdk-transport requires one client and one server, both with an ERI")
        bounds = {"rounds": (1, 4), "concurrency": (1, 8), "batch_pages": (1, 256), "small_mib": (1, 16), "large_mib": (1, 256)}
        flags = {k: str(params[k]).lower() for k in ("compare_baseline", "wire_trace", "cpu_profile")}
        if set(params) != {*bounds, *flags} or any(v not in ("true", "false") for v in flags.values()):
            raise ValueError("sdk-transport expects rounds, concurrency, batch_pages, small_mib, large_mib and boolean compare_baseline, wire_trace, cpu_profile")
        spec["params"] = {k: integer(params[k], *v, k) for k, v in bounds.items()}
        spec["params"].update({k: v == "true" for k, v in flags.items()})
        total = spec["params"]
        if total["large_mib"] % total["concurrency"] or total["small_mib"] * 256 % total["concurrency"]:
            raise ValueError("each independent SDK job must receive a whole number of blocks at both sizes")
    if args.interactive:
        if not (link_preset or sdk_preset):
            raise ValueError("--interactive requires the rdma-link or sdk-transport preset")
        spec["interactive"] = True
    if link_preset:
        if set(roles) != {"client", "server"} or any(g["count"] != 1 or not g["erdma"] for g in roles.values()):
            raise ValueError("rdma-link requires one client and one server, both with an ERI")
        spec["params"] = link_params(params)
    if source.resolve() == (PRESETS / "fio-rdma.json").resolve():
        if not all(roles.get(r, {}).get("erdma") for r in ("client", "server")):
            raise ValueError("fio-rdma requires client and server roles with ERIs")
        if set(params) - FIO_DEFAULTS.keys():
            raise ValueError("unknown fio-rdma parameter")
        for k, bounds in dict(block_bytes=(1, 16 << 20), size_mib=(1, 1 << 20), rounds=(1, 50), port=(1024, 65535)).items():
            params[k] = integer(params.get(k, FIO_DEFAULTS[k]), *bounds, k)
        if params["size_mib"] * (1 << 20) % params["block_bytes"]:
            raise ValueError("the transfer size must contain whole blocks")
        if params["port"] + (roles["client"]["count"] - 1) // roles["server"]["count"] > 65535:
            raise ValueError("fio listener ports exceed 65535")
    steps = spec.get("steps")
    if not isinstance(steps, list) or not steps:
        raise ValueError("declare at least one experiment step")
    names = set()
    for step in steps:
        if (not isinstance(step, dict) or set(step) != {"name", "role", "script"}
                or not isinstance(step["name"], str) or not NAME.fullmatch(step["name"])
                or step["name"] in names or not isinstance(step["role"], str) or step["role"] not in {*roles, "*"}
                or not isinstance(step["script"], str)):
            raise ValueError("invalid or duplicate dev step")
        names.add(step["name"])
        path = source.parent / step.pop("script")
        code = path.read_text()
        if not code.startswith("#!") or "\x00" in code:
            raise ValueError(f"{path} needs an executable script with a shebang")
        step["code"] = code
    if source.resolve() == (PRESETS / "fio-rdma.json").resolve():
        by_name = {s["name"]: s for s in steps}
        expanded = [by_name["preflight"]]
        for i in range(1, params["rounds"] + 1):
            for engine in (("rdma", "tcp") if i % 2 else ("tcp", "rdma")):
                for action in ("listen", "run", "finish"):
                    step = by_name[action + "-" + engine]
                    expanded.append(dict(step, name=step["name"] + "-" + str(i)))
        spec["steps"] = [*expanded, by_name["compare"]]
    if sdk_preset and spec["params"]["compare_baseline"]:
        prepare, *phases = spec["steps"]
        spec["steps"] = [prepare, *(dict(step, name=step["name"] + "-" + variant)
                                    for variant in ("baseline", "candidate") for step in phases)]
    if sdk_preset and spec["params"]["wire_trace"]:
        # Trace one candidate I/O per direction after the timed workloads have finished.
        verify = steps[-1]
        spec["steps"].extend(dict(verify, name=name, role=role)
                             for name, role in (("diagnose", "client"), ("collect", "server")))
    if sdk_preset and spec["params"]["cpu_profile"]:
        template = steps[-1]
        for kind in ("tcp", "rdma"):
            spec["steps"].extend(dict(template, name=action + "-" + kind, role=role) for action, role in
                                 (("cpustart", "server"), ("cpuwork", "client"), ("cpuend", "server")))
    return spec


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def controller():
    return digest({p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(HERE.glob("*.py"))})


def guest_script(plan, addresses, role, index, step):
    payload = dict(source=step["code"], modules=plan["spec"].get("modules", {}), environment={
        "KYTE_LAB_RUN": plan["run"], "KYTE_LAB_ROLE": role, "KYTE_LAB_INDEX": str(index),
        "KYTE_LAB_STEP": step["name"], "KYTE_LAB_HOSTS": json.dumps(addresses),
        "KYTE_LAB_PARAMS": json.dumps(plan["spec"]["params"]), "KYTE_LAB_EXPIRY": str(plan.get("expiry", 0))})
    if "session_pass" in plan:
        # Separate intentional repeats from retries of an identical Cloud Assistant request.
        payload["environment"]["KYTE_LAB_PASS"] = str(plan["session_pass"])
    if plan.get("bundle"):
        payload["environment"].update(KYTE_LAB_BUNDLE_SHA256=plan["bundle"]["sha256"],
                                      KYTE_LAB_BUNDLE_BYTES=str(plan["bundle"]["bytes"]))
    encoded = base64.b64encode(gzip.compress(json.dumps(payload).encode(), mtime=0)).decode()
    # Only Base64 and the generated run ID enter shell source. Role names, addresses and parameters remain data.
    script = f"""#!/bin/bash
set -eu
umask 077
mkdir -p /var/tmp/kyte-dev-{plan['run']}
cd /var/tmp/kyte-dev-{plan['run']}
python3 - <<'KYTE_DEV'
import base64, gzip, json, os
from pathlib import Path
job = json.loads(gzip.decompress(base64.b64decode('{encoded}')))
for name, content in job['modules'].items():
    Path(name).write_text(content)
path = Path('step-' + job['environment']['KYTE_LAB_STEP']).resolve()
path.write_text(job['source'])
path.chmod(0o700)
os.execve(path, [str(path)], dict(os.environ, **job['environment']))
KYTE_DEV"""
    if len(base64.b64encode(script.encode())) > 24 * 1024:
        raise ValueError("dev guest command exceeds the Cloud Assistant limit")
    return script


def run_step(plan, path, cloud, addresses, step):
    selected = [(r, i, h) for r, hosts in plan["hosts"].items() if step["role"] in ("*", r)
                for i, h in enumerate(hosts)]
    cancelled = Event()

    def run_host(role, index, host):
        if cancelled.is_set():
            return
        remaining = min(86400, int(plan["expiry"] - time.time()) - 15)
        if remaining < 1:
            raise CloudError("insufficient dev instance lifetime")
        script = guest_script(plan, addresses, role, index, step)
        output = cloud.run_script(host, step["name"], script, remaining, cancelled)
        try:
            output = json.loads(output)
        except json.JSONDecodeError:
            pass  # Custom scripts may return plain text.
        label = f"{role}-{index}"
        save(path.parent / "results" / step["name"] / (label + ".json"), {"host": label, "output": output})

    # All selected hosts finish this step before any host begins the next step.
    with ThreadPoolExecutor(min(16, len(selected))) as pool:
        futures = [pool.submit(run_host, *target) for target in selected]
        try:
            for future in as_completed(futures):
                future.result()
        except BaseException:
            cancelled.set()
            for future in futures:
                future.cancel()
            raise


def next_link_measurement(expiry):
    while True:
        # Guest cases reserve 90 s for teardown and need at least 40 s to start a measurement.
        remaining = expiry - time.time() - 130
        if remaining <= 0:
            return None
        print("Same ECS pair. Enter 'full MiB', 'send-depth MiB', or 'finish' to release: ", end="", flush=True)
        if not select.select([sys.stdin], [], [], remaining)[0]:
            return None
        line = sys.stdin.readline()
        if not line or line.strip() == "finish":
            return None
        fields = line.split()
        if len(fields) == 2:
            try:
                return link_params({"suite": fields[0], "size_mib": fields[1]})
            except ValueError as error:
                print(error)


def run_link_session(p, path, cloud, addresses):
    steps = {s["name"]: s for s in p["spec"]["steps"]}
    for name in ("prepare", "smc-probe"):
        run_step(p, path, cloud, addresses, steps[name])
    p["passes"] = []
    params = p["spec"]["params"]
    while params is not None:
        number = len(p["passes"]) + 1
        folder = path.parent if number == 1 else path.parent / "passes" / str(number)
        attempt = dict(p, session_pass=number, spec=dict(p["spec"], params=params))
        if number > 1:
            save(folder / "state.json", {"run": p["run"], "session_pass": number, "spec": {"params": params}})
        receipt = {"pass": number, "params": params, "results": str((folder / "results").relative_to(path.parent)),
                   "outcome": "running"}
        p["passes"].append(receipt)
        save(path, p)
        # Wait for both guests before starting another case. An interrupted round ends the session.
        for name in ("round-1", "round-2", "round-3"):
            run_step(attempt, folder / "state.json", cloud, addresses, steps[name])
        try:
            run_step(attempt, folder / "state.json", cloud, addresses, steps["verify"])
            print(rdma_report.table(rdma_report.samples(folder)))
            receipt["outcome"] = "complete"
        except (CloudError, ValueError) as error:
            # All measurement processes have finished. Preserve failed samples and allow a fresh pass.
            receipt.update(outcome="failed", error=str(error))
            print(f"Pass {number} failed verification: {error}")
        save(path, p)
        print(f"Pass {number} results: {folder / 'results'}", flush=True)
        params = next_link_measurement(p["expiry"])
    if receipt["outcome"] == "failed":
        raise CloudError(receipt["error"])


def sdk_session_step(name, action, expiry):
    # A retry operates on the allocated pair, including if a provider fails during binary transfer.
    while True:
        try:
            return action()
        except CloudError as error:
            print(f"{name} failed: {error}", flush=True)
            print("Same ECS pair. Enter 'retry' after correcting the failure or 'finish' to release.", flush=True)
            end = expiry - 45
            while time.time() < end and select.select([sys.stdin], [], [], max(0, end - time.time()))[0]:
                response = sys.stdin.readline().strip()
                if response == "retry":
                    break
                if not response or response == "finish":
                    raise
            else:
                raise


def run_sdk_session(p, path, cloud, addresses):
    for step in p["spec"]["steps"]:
        sdk_session_step(step["name"], lambda: run_step(p, path, cloud, addresses, step), p["expiry"])


def execute(p, path, cloud):
    spec = p["spec"]
    if p.get("bundle"):
        bundle = Path(p["bundle"]["path"])
        if file_digest(bundle) != p["bundle"]["sha256"]:
            raise ValueError("binary archive differs from the preview")
    p["stage"] = "network"
    save(path, p)
    network = cloud.create_network()
    save(path, p)
    dry_expiry = (math.ceil(time.time() / 60) + spec["ttl_minutes"]) * 60
    for role, group in spec["roles"].items():
        for offset, count in batches(group["count"]):
            cloud.launch_batch(role, offset, count, network, dry_expiry, True)

    p.update(stage="allocation", requested={}, expiry=(math.ceil(time.time() / 60) + spec["ttl_minutes"]) * 60)
    save(path, p)
    for role, group in spec["roles"].items():
        ids = p["requested"][role] = []
        for offset, count in batches(group["count"]):
            ids.extend(cloud.launch_batch(role, offset, count, network, p["expiry"], False))
            save(path, p)
    p.update(stage="experiment", hosts=cloud.hosts(p["expiry"]))
    save(path, p)
    addresses = {r: [h["ip"] for h in hosts] for r, hosts in p["hosts"].items()}
    if p.get("bundle"):
        if spec.get("interactive") and spec["name"] == "sdk-transport":
            sdk_session_step("upload", lambda: cloud.send_bundle(bundle, p["hosts"]), p["expiry"])
        else:
            cloud.send_bundle(bundle, p["hosts"])
    if spec.get("interactive"):
        if spec["name"] == "sdk-transport":
            run_sdk_session(p, path, cloud, addresses)
        else:
            run_link_session(p, path, cloud, addresses)
    else:
        for step in spec["steps"]:
            run_step(p, path, cloud, addresses, step)
    p["outcome"] = "complete"


def quote_digest(plan):
    fields = ("run", "stack", "settings", "profile", "account", "spec", "budget", "quote", "quoted_at", "controller")
    return digest({**{key: plan[key] for key in fields}, "bundle": plan.get("bundle")})


def file_digest(path):
    result = hashlib.sha256()
    with path.open("rb") as archive:
        for part in iter(lambda: archive.read(1 << 20), b""):
            result.update(part)
    return result.hexdigest()


def check_payload_size(plan):
    # Detect oversized manifests before quoting or provisioning. Guests repeat the check with actual addresses.
    spec = plan["spec"]
    subnet = ipaddress.ip_network(DEV_SUBNET)
    addresses = iter(subnet.hosts())
    hosts = {r: [str(next(addresses)) for _ in range(g["count"])] for r, g in spec["roles"].items()}
    role = max(hosts, key=len)
    for step in spec["steps"]:
        guest_script(plan, hosts, role, len(hosts[role]) - 1, step)


def run(args):
    run_id = args.approve or args.release or args.status
    root = args.state_dir.expanduser().resolve() / "dev-runs"
    if run_id:
        if not re.fullmatch("[0-9a-f]{32}", run_id):
            raise ValueError("invalid dev run ID")
        overrides = ("spec", "experiment", "region", "zone", "image_id", "budget", "ttl_minutes", "boot_gib",
                     "role", "rdma_role", "param", "bundle")
        if args.interactive or any(getattr(args, arg) is not None for arg in overrides):
            raise ValueError("approve, status and release use exactly the saved dev plan")
        path = root / run_id / "state.json"
        if not path.is_file():
            raise ValueError("unknown dev run ID")
        if args.status:
            print(json.dumps({k: v for k, v in load(path).items() if k in
                              ("run", "stage", "outcome", "quote", "expiry", "hosts", "error", "passes", "verified_gone")}, indent=2))
            return
        with lock(path.parent / "execution.lock"):
            p = load(path)
            if p["run"] != run_id:
                raise ValueError("dev run ID differs from the saved receipt")
            cloud = DevCloud(p)
            if cloud.account() != p["account"]:
                raise ValueError("the CLI account differs from the preview")
            if args.release:
                if p["stage"] in ("released", "quoted"):
                    print("No active dev resources for this run.")
                    return
            else:
                if (p["stage"] != "quoted" or not 0 <= time.time() - p["quoted_at"] <= 900
                        or p["controller"] != controller() or p["quote_digest"] != quote_digest(p)):
                    raise ValueError("dev quote expired, changed or already consumed; preview again")
                if p["spec"].get("interactive") and not sys.stdin.isatty():
                    raise ValueError("use a terminal for this interactive RDMA session")
                fresh = cloud.quote()
                if money(fresh["hourly_cny"]) > money(p["quote"]["hourly_cny"]):
                    raise CloudError("price rose above the approved quote; preview again")
                try:
                    execute(p, path, cloud)
                except BaseException as error:
                    p.update(outcome="failed", error=str(error))
                    if p.get("passes") and p["passes"][-1]["outcome"] == "running":
                        p["passes"][-1].update(outcome="failed", error=str(error))
                    raise
                finally:
                    release(p, path, cloud)
                print("Experiment results:", path.parent if p["spec"].get("interactive") else path.parent / "results")
                return
            release(p, path, cloud)
        return

    spec = spec_from(args)
    settings = load(args.settings) if args.settings.is_file() else {"region": REGION, "zone": ZONE}
    settings["region"] = args.region or settings["region"]
    settings["zone"] = args.zone or settings["zone"]
    validate_settings(settings)
    budget = str(money(args.budget if args.budget is not None else "52"))
    if not money(budget):
        raise ValueError("budget must be positive")
    p = dict(run=uuid.uuid4().hex, spec=spec, settings=settings, profile=cli_profile_name(settings.get("profile", DEFAULT_PROFILE)),
             stage="quoted", budget=budget, controller=controller())
    p["stack"] = "kyte-dev-" + p["run"]
    if args.bundle:
        bundle = args.bundle.expanduser().resolve(strict=True)
        p["bundle"] = {"path": str(bundle), "bytes": bundle.stat().st_size, "sha256": file_digest(bundle)}
        if not p["bundle"]["bytes"]:
            raise ValueError("the binary archive is empty")
        if spec["name"] == "sdk-transport" and spec["params"].get("compare_baseline"):
            try:
                with tarfile.open(bundle, "r:gz") as archive:
                    files = {m.name for m in archive if m.isfile()}
            except (tarfile.TarError, OSError) as error:
                raise ValueError("invalid SDK experiment archive") from error
            if "baseline/bin/kytestore_chunkserver" not in files or not any(
                    re.fullmatch(r"baseline/lib/libkytestore_client[.]so[.][0-9]+", name) for name in files):
                raise ValueError("compare_baseline requires the baseline server and client library in the SDK archive")
    elif args.preview and (args.experiment in ("rdma-link", "sdk-transport") or
                           (args.spec and args.spec.resolve() in (PRESETS / "rdma-link.json", PRESETS / "sdk-transport.json"))):
        raise ValueError(f"{spec['name']} preview requires --bundle with the locally built tools")
    check_payload_size(p)
    print(f"{spec['name']} in {settings['region']}/{settings['zone']}, {spec['image_id']}, {spec['boot_gib']} GiB ESSD per node, "
          f"{spec['ttl_minutes']} minute auto-release, CNY {budget} budget")
    for name, r in spec["roles"].items():
        print(f"  {name}: {r['count']} x {r['sku']}" + (" with primary ERI" if r["erdma"] else ""))
    print("Parameters:", json.dumps(spec["params"], ensure_ascii=False))
    print("Steps:", " -> ".join(s["name"] + "@" + s["role"] for s in spec["steps"]))
    if spec.get("interactive"):
        if spec["name"] == "sdk-transport":
            print("All SDK phases share this pair. Failed stages can retry until expiry. Completion releases the pair.")
        else:
            print("Follow-ups reuse this pair and its original auto-release deadline. Enter finish to release.")
    if not args.preview:
        return
    cloud = DevCloud(p)
    p["account"] = cloud.account()
    print("Billing account ending in", p["account"][-4:])
    cloud.discover_group()
    p["quote"] = cloud.quote()
    p["quoted_at"] = int(time.time())
    p["quote_digest"] = quote_digest(p)
    save(root / p["run"] / "state.json", p)
    print(json.dumps(p["quote"], indent=2))
    print(f"Preview only. Confirm this plan before running: python3 deploy/aliyun/lab.py dev --approve {p['run']}")


def release(p, path, cloud):
    p["stage"] = "releasing"
    save(path, p)
    cloud.release()
    p.update(stage="released", verified_gone=stamp())
    save(path, p)

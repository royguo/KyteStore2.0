"""Fixed placement, workload, price ceilings and the private benchmark network."""

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING
import re


@dataclass(frozen=True)
class Role:
    name: str               # Role prefix used in receipts, resource names and topology discovery.
    count: int              # Number of separate ECS instances of this role.
    sku: str                # Fixed x86 ECS instance type for repeatable performance comparisons.
    vcpu: int               # Virtual CPUs per instance.
    memory_gib: int         # RAM provisioned per instance, in GiB.
    network_gbps: int       # Sustained VPC network rate per instance, in decimal Gbit/s.
    spot_bid: str           # Maximum compute-only hourly spot bid in CNY, or empty for normal pay-as-you-go.
    local_nvme_gib: int = 0 # Nominal capacity of the single included local NVMe, zero for cloud-boot-only hosts.


CONTROL = Role("control", 1, "ecs.g8i.4xlarge", 16, 64, 12, "0.900")
CLIENT = Role("client", 4, "ecs.c9ae.24xlarge", 96, 192, 50, "7.500")
CS = Role("cs", 8, "ecs.i5.2xlarge", 8, 64, 20, "", 1788)
SOLO = Role("single", 1, "ecs.i4r.4xlarge", 16, 128, 8, "", 894)
MODE = "mini-cluster"
RUN_FORMAT_VERSION = 4
REGIONS = {"cn-hangzhou": "Hangzhou", "cn-beijing": "Beijing"}
REGION, ZONE = "cn-hangzhou", "cn-hangzhou-b"
IMAGE_ID = "ubuntu_24_04_x64_20G_alibase_20261123.vhd"
BOOT_GIB, AIO_GIB, PG_TMPFS_GIB = 40, 1024, 16
DATA, PARITY, STRIPE = 4, 2, 512 << 10
WALL_MINUTES = 45
ROUND_SECONDS = 900
HOURLY_LIMIT, ROUND_BUDGET, CAMPAIGN_LIMIT = map(Decimal, ("66", "52", "100"))
ALLOWANCE = Decimal("2")
TAG = "kytestore-lab-run"
CIDR = "172.27.1.0/24"


@dataclass(frozen=True)
class Phase:
    name: str       # Receipt and telemetry key for this measurement.
    operation: str  # Public SDK operation exercised by the guest.
    start: int      # Seconds from the shared UTC origin until new calls can start.
    seconds: int    # Common wall-clock interval for counting validated completions.
    io_bytes: int   # Logical bytes per successful SDK call.


@dataclass(frozen=True)
class Tuning:
    lanes_per_client: int      # Synchronous application lanes shared across all SDKs on one load host.
    sdk_workers: int           # Network I/O threads owned by each SDK instance.
    aio_completion: str        # SPDK AIO completion delivery on each CS owner thread, either poll or eventfd.
    connections_per_disk: int = 8  # Maximum data connections per SDK to one target disk.
    sdk_rpc_depth: int = 64    # Maximum concurrent physical RPCs across one SDK's target disks.
    sdk_memory_mib: int = 512  # Managed memory shared by all handles in one SDK, in MiB.
    cs_memory_percent: int = 50  # Percent of effective host RAM for CS, including its RSS allowance.
    io_depth: int = 32         # Maximum outstanding backend data I/Os per CS process.


@dataclass(frozen=True)
class Profile:
    mode: str           # Stable name quoted and recorded in receipts.
    baseline_zone: str  # Default zone for this preset in the baseline region.
    storage: Role       # Physical machines that host a ChunkServer and local NVMe.
    control: Role       # Physical machine that hosts Coordinator, MS and temporary PostgreSQL.
    load: Role          # Physical machines on which application lanes run.
    sdks: int           # Independent SDK instances per load host.
    image_gib: int      # Preallocated SPDK AIO image size per storage host in GiB.
    replica_count: int  # One for single-copy replication, zero for the EC_UAW preset.
    phases: tuple[Phase, ...]  # Ordered SDK measurement windows with time for publishing between phases.
    tuning: Tuning      # Resource settings applied unless overridden before quoting.

    @property
    def roles(self):
        # The single preset co-locates the three logical roles on one billable host.
        return tuple(dict.fromkeys((self.storage, self.control, self.load)))

    @property
    def network(self):
        return self.load != self.storage

    @property
    def protection(self):
        return "replica1" if self.replica_count else "ec-uaw-4-2"


def workload(append_start, append_seconds, first_read):
    return (Phase("append", "append", append_start, append_seconds, STRIPE),
            Phase("pread_4k", "pread", first_read, 120, 4 << 10),
            Phase("pread_32k", "pread", first_read + 155, 120, 32 << 10))


NET_START, NET_END = 10, 75
MINI = Profile(MODE, ZONE, CS, CONTROL, CLIENT, 4, AIO_GIB, 0, workload(90, 300, 455),
               Tuning(lanes_per_client=32, sdk_workers=2, aio_completion="poll", sdk_memory_mib=768))
SINGLE = Profile("single", "cn-hangzhou-j", SOLO, SOLO, SOLO, 1, 768, 1, workload(10, 120, 175),
                 Tuning(lanes_per_client=16, sdk_workers=2, aio_completion="eventfd", sdk_rpc_depth=32))
PROFILES = {p.mode: p for p in (MINI, SINGLE)}


def stamp(epoch=None):
    return datetime.fromtimestamp(epoch, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if epoch is not None else datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def release_deadline(now):
    # Four or more vCPUs have a two-minute billing minimum in the last hourly bucket. Preserve the
    # full wall-time allowance unless expiry in that bucket would exceed 45 billed minutes.
    deadline = (int(now) // 60 + WALL_MINUTES) * 60
    hour = deadline // 3600 * 3600
    if 0 < deadline - hour < 120 and (hour - now + 120) > WALL_MINUTES * 60:
        return hour
    return deadline


def money(value):
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        raise ValueError("invalid cost") from None
    if not number.is_finite() or number < 0:
        raise ValueError("cost must be finite and nonnegative")
    return number


def cents(value):
    return money(value).quantize(Decimal("0.01"), rounding=ROUND_CEILING)


def labels(role):
    return [f"{role.name}{index + 1}" for index in range(role.count)]


def layout(profile=MINI, tuning=None):
    ec = not profile.replica_count
    return dict(mode=profile.mode, roles=[asdict(r) for r in profile.roles], replica_count=profile.replica_count,
                data_units=DATA if ec else 0, parity_units=PARITY if ec else 0, redo_units=PARITY if ec else 0,
                stripe_bytes=STRIPE if ec else 0, chunk_bytes=64 << 20, blob_bytes=4 << 30, aio_gib=profile.image_gib,
                pg_tmpfs_gib=PG_TMPFS_GIB, boot_gib=BOOT_GIB, phases=[asdict(phase) for phase in profile.phases],
                round_seconds=ROUND_SECONDS, resource_ttl_minutes=WALL_MINUTES,
                sdks_per_client=profile.sdks, tuning=asdict(tuning or profile.tuning))


def selected_zone(profile, settings, override=None):
    zone = settings["zone"]
    return override or (profile.baseline_zone if settings["region"] == REGION and zone == ZONE else zone)


def validate_settings(s):
    if not re.fullmatch(r"[a-z][a-z0-9-]{2,30}", s["region"]) or not s["zone"].startswith(s["region"] + "-"):
        raise ValueError("choose a matching ECS region and zone")
    if s.get("bucket") and not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", s["bucket"]):
        raise ValueError("invalid OSS bucket name")
    if s.get("resource_group") and not re.fullmatch(r"rg-[a-zA-Z0-9]+", s["resource_group"]):
        raise ValueError("invalid resource group")


def price_summary(rows, budget, roles):
    if [r["role"] for r in rows] != [r.name for r in roles]:
        raise ValueError("incomplete role prices")
    current = sum(r.count * money(row["hourly"]) for r, row in zip(roles, rows))
    ceiling = sum(r.count * money(row["ceiling"]) for r, row in zip(roles, rows))
    estimate = cents(ceiling * WALL_MINUTES / 60 + ALLOWANCE)
    if current > ceiling or ceiling > HOURLY_LIMIT or estimate > money(budget):
        raise ValueError(f"live price exceeds approved ceilings: hourly={current}, bounded hourly={ceiling}, round={estimate}")
    return dict(currency="CNY", roles=rows, hourly=str(current), hourly_ceiling=str(ceiling), round_ceiling=str(estimate),
                max_minutes=WALL_MINUTES, allowance=str(ALLOWANCE))


def network_template(run, settings):
    ref = lambda name: {"Ref": name}
    tags = [{"Key": TAG, "Value": run}]
    resources = {}
    def add(name, kind, **props):
        resources[name] = {"Type": "ALIYUN::ECS::" + kind, "Properties": props}
    add("Vpc", "VPC", VpcName="kyte-lab-" + run, ResourceGroupId=settings["resource_group"],
        CidrBlock="172.27.0.0/16", Tags=tags)
    add("Subnet", "VSwitch", VpcId=ref("Vpc"), ZoneId=settings["zone"], CidrBlock=CIDR, Tags=tags)
    add("Group", "SecurityGroup", VpcId=ref("Vpc"), SecurityGroupName="kyte-lab-" + run,
        ResourceGroupId=settings["resource_group"], Tags=tags,
        SecurityGroupIngress=[dict(IpProtocol="tcp", PortRange=f"{port}/{port}", SourceCidrIp=CIDR)
                              for port in (9700, 9800, 19000, 19001, 19100)])
    return {"ROSTemplateFormatVersion": "2015-09-01", "Resources": resources,
            "Outputs": {name: {"Value": ref(name)} for name in ("Subnet", "Group")}}

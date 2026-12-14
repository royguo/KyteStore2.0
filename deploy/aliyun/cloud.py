"""Alibaba Cloud ECS, ROS and OSS calls used by the cloud benchmark controller."""

import base64
from datetime import datetime
import gzip
import hashlib
import ipaddress
import json
from pathlib import Path
import re
import shlex
import subprocess
import time
from urllib.parse import urlsplit
from xml.etree import ElementTree

from cli_setup import INSTALL_HELP, cli_environment, find_cli
from topology import BOOT_GIB, CIDR, IMAGE_ID, TAG, from_layout, labels, money, network_template, price_summary, stamp


class CloudError(RuntimeError):
    pass


def wait(check, seconds, label, pause=3):
    end = time.monotonic() + seconds
    while True:
        result = check()
        if result is not None:
            return result
        left = end - time.monotonic()
        if left <= 0:
            raise CloudError("timed out waiting for " + label)
        time.sleep(min(left, pause))


class AliyunApi:
    def __init__(self, settings, profile):
        self.s = settings
        self.cli_profile = profile
        self.cli = find_cli() or "aliyun"
        self.flags = ["--profile", profile, "--region", self.s["region"]]

    def command(self, args, timeout=75):
        try:
            result = subprocess.run([self.cli, *args, *self.flags], capture_output=True, text=True, timeout=timeout,
                                    env=cli_environment(self.cli_profile))
        except FileNotFoundError:
            raise CloudError(INSTALL_HELP) from None
        except subprocess.TimeoutExpired:
            raise CloudError("timeout calling " + " ".join(args[:2])) from None
        if result.returncode:
            # Remote commands contain short-lived, private download links.
            msg = result.stderr.strip()[-1100:]
            if args[0] == "ecs" and args[1] in ("RunCommand", "SendFile"):
                # The CLI sometimes appends the rejected Base64 content. Keep only a structured provider code.
                code = re.search(r"""(?im)["']?(?:ErrorCode|Code)["']?\s*[:=]\s*["']?([A-Za-z][A-Za-z0-9_.-]{0,95})""",
                                 result.stderr)
                msg = "Cloud Assistant " + (code[1] if code else "request failed")
            raise CloudError(" ".join(args[:2]) + ": " + msg)
        return result.stdout

    def api(self, service, operation, **params):
        if service not in ("sts", "ram", "resourcemanager"):
            params["RegionId"] = self.s["region"]
        args = [service, operation]
        for k, v in params.items():
            args += ["--" + k, str(v)]
        return json.loads(self.command(args))

    def require_available(self, resource, value, **params):
        zone_id = self.s["zone"]
        inventory = self.api("ecs", "DescribeAvailableResource", DestinationResource=resource,
                             InstanceChargeType="PostPaid", ZoneId=zone_id, **params)
        entries = (entry for zone in inventory.get("AvailableZones", {}).get("AvailableZone", [])
                   if zone["ZoneId"] == zone_id
                   for group in zone.get("AvailableResources", {}).get("AvailableResource", [])
                   for entry in group.get("SupportedResources", {}).get("SupportedResource", []))
        if not any(e["Value"] == value and e["Status"] == "Available" for e in entries):
            raise CloudError(f"{resource} {value} is unavailable in {zone_id}. Select another --zone and preview again.")

    def hourly_price(self, amount=1, **params):
        row = self.api("ecs", "DescribePrice", ZoneId=self.s["zone"], PriceUnit="Hour", Period=1,
                       Amount=amount, **params)["PriceInfo"]["Price"]
        if row["Currency"] != "CNY":
            raise CloudError("this quote requires a CNY account")
        return money(row["TradePrice"])


def interface_options(network, erdma):
    if erdma:
        # The primary ERI carries TCP and RDMA. ECS forbids mixing these with top-level network fields.
        return {"NetworkInterface.1.InstanceType": "Primary",
                "NetworkInterface.1.NetworkInterfaceTrafficMode": "HighPerformance",
                "NetworkInterface.1.VSwitchId": network["Subnet"],
                "NetworkInterface.1.SecurityGroupId": network["Group"]}
    return dict(VSwitchId=network["Subnet"], SecurityGroupId=network["Group"])


def fdb_disk(role):
    if not role.fdb_gib:
        return {}
    return {"DataDisk.1.Category": "cloud_essd", "DataDisk.1.Size": role.fdb_gib,
            "DataDisk.1.PerformanceLevel": "PL2"}


class Cloud(AliyunApi):
    def __init__(self, plan):
        super().__init__(plan["settings"], plan["profile"])
        self.p = plan

    @property
    def profile(self):
        return from_layout(self.p["layout"])

    def network_template(self):
        return network_template(self.p["run"], self.s, self.profile)

    def discover(self):
        self.p["account"] = str(self.api("sts", "GetCallerIdentity")["AccountId"])
        if not self.s.get("resource_group"):
            groups = self.api("resourcemanager", "ListResourceGroups")["ResourceGroups"]["ResourceGroup"]
            self.s["resource_group"] = next(g["Id"] for g in groups if g["Name"] == "default")
        if not self.s.get("bucket"):
            key = hashlib.sha256((self.p["account"] + self.s["region"]).encode()).hexdigest()[:14]
            self.s["bucket"] = "kytestore-bench-" + key + "-" + self.s["region"]
        rows = self.api("ecs", "DescribeImages", ImageOwnerAlias="system", Architecture="x86_64", OSType="linux",
                        ImageId=IMAGE_ID, Status="Available")["Images"]["Image"]
        if not any(image["ImageId"] == IMAGE_ID for image in rows):
            raise CloudError(f"benchmark image {IMAGE_ID} is unavailable in {self.s['region']}")
        self.s["image_id"] = IMAGE_ID

        for role in self.profile.roles:
            opts = {"SpotStrategy": "SpotAsPriceGo"} if role.spot_bid else {}
            self.require_available("InstanceType", role.sku, InstanceType=role.sku, **opts)
            if self.profile.metadata:
                rows = self.api("ecs", "DescribeInstanceTypes", **{"InstanceTypes.1": role.sku})["InstanceTypes"]["InstanceType"]
                spec = next((v for v in rows if v["InstanceTypeId"] == role.sku), {})
                if (not spec or spec.get("LocalStorageAmount", 0) != role.nvme_count
                        or spec.get("LocalStorageCapacity", 0) != role.local_nvme_gib):
                    raise CloudError("unexpected NVMe specifications for " + role.sku)
                if self.profile.needs_eri(role) and not spec.get("EriQuantity", 0):
                    raise CloudError("missing eRDMA capability on " + role.sku)
                if role.fdb_gib:
                    self.require_available("DataDisk", "cloud_essd", InstanceType=role.sku, NetworkCategory="vpc")

    def quote(self, limit):
        boot = self.hourly_price(ResourceType="disk", **{"DataDisk.1.Category": "cloud_essd", "DataDisk.1.Size": BOOT_GIB,
                                                        "DataDisk.1.PerformanceLevel": "PL1"})
        rows = []
        for r in self.profile.roles:
            options = {"SpotStrategy": "SpotAsPriceGo", "SpotDuration": 1} if r.spot_bid else {}
            amount = r.count if self.profile.metadata else 1
            actual = self.hourly_price(amount=amount, InstanceType=r.sku, ImageId=self.s["image_id"],
                                       InternetMaxBandwidthOut=0, **fdb_disk(r),
                                       **{"SystemDisk.Category": "cloud_essd", "SystemDisk.Size": BOOT_GIB,
                                          "SystemDisk.PerformanceLevel": "PL1"}, **options) / amount
            if actual <= 0:
                raise CloudError("missing ECS price for " + r.sku)
            ceiling = money(r.spot_bid) + boot if r.spot_bid else actual
            if actual > ceiling:
                raise CloudError("spot price exceeds bid for " + r.sku)
            rows.append(dict(role=r.name, sku=r.sku, count=r.count, hourly=str(actual), ceiling=str(ceiling)))
        return price_summary(rows, limit, self.profile.roles, self.profile.limits[0])

    def net(self, create=False):
        if self.p.get("stack_id"):
            try:
                obj = self.api("ros", "GetStack", StackId=self.p["stack_id"])
            except CloudError as e:
                if "StackNotFound" in str(e):
                    return None
                raise
        else:
            rows = self.api("ros", "ListStacks", ResourceGroupId=self.s["resource_group"],
                            **{"StackName.1": self.p["stack"]})["Stacks"]
            rows = [r for r in rows if r["StackName"] == self.p["stack"] and r["Status"] != "DELETE_COMPLETE"]
            if not rows:
                if create:
                    self.p["stack_id"] = self.api("ros", "CreateStack", StackName=self.p["stack"],
                        ClientToken=self.p["run"], ResourceGroupId=self.s["resource_group"],
                        TemplateBody=json.dumps(self.network_template()), DisableRollback="false",
                        TimeoutInMinutes=10, **{"Tags.1.Key": TAG, "Tags.1.Value": self.p["run"]})["StackId"]
                return None
            self.p["stack_id"] = rows[0]["StackId"]
            return self.net()
        # ROS drops the resource-group and tags on its deleted stack tombstone. Only accept that terminal
        # state for an exact stack ID and run-specific name already selected by ownership checks.
        if (obj["Status"] == "DELETE_COMPLETE" and obj.get("StackId") == self.p.get("stack_id")
                and obj.get("StackName") == self.p["stack"]):
            return None
        if (obj["StackName"] != self.p["stack"] or obj.get("ResourceGroupId") != self.s["resource_group"]
                or not any(t["Key"] == TAG and t["Value"] == self.p["run"] for t in obj["Tags"])):
            raise CloudError("network stack ownership mismatch")
        return obj

    def create_network(self):
        self.net(create=True)
        def ready():
            obj = self.net()
            if not obj or obj["Status"] == "CREATE_IN_PROGRESS":
                return None
            if obj["Status"] != "CREATE_COMPLETE":
                raise CloudError("network creation: " + str(obj.get("StatusReason", obj["Status"])))
            return {r["OutputKey"]: r["OutputValue"] for r in obj["Outputs"]}
        return wait(ready, 240, "private VPC")

    def launch(self, r, network, release_at, dry_run):
        options = {"SpotStrategy": "SpotWithPriceLimit", "SpotDuration": 1, "SpotPriceLimit": r.spot_bid} if r.spot_bid else {}
        token = hashlib.sha256(f"{self.p['run']}-{r.name}-{dry_run}".encode()).hexdigest()
        args = {"SystemDisk.Category": "cloud_essd", "SystemDisk.Size": BOOT_GIB, "SystemDisk.PerformanceLevel": "PL1",
                "Tag.1.Key": TAG, "Tag.1.Value": self.p["run"], "Tag.2.Key": "kytestore-role", "Tag.2.Value": r.name}
        args.update(interface_options(network, self.profile.needs_eri(r)))
        if r.fdb_gib:
            args.update(fdb_disk(r))
            args["DataDisk.1.DeleteWithInstance"] = "true"
        try:
            reply = self.api("ecs", "RunInstances", DryRun=str(dry_run).lower(), InstanceType=r.sku,
                Amount=1 if dry_run else r.count, MinAmount=1 if dry_run else r.count, ImageId=self.s["image_id"], InstanceChargeType="PostPaid",
                ZoneId=self.s["zone"],
                InstanceName=f"kyte-{r.name}-{self.p['run'][:10]}", InternetMaxBandwidthOut=0,
                ResourceGroupId=self.s["resource_group"], AutoReleaseTime=stamp(release_at), ClientToken=token, **args, **options)
        except CloudError as e:
            if dry_run and re.search(r"\bDryRunOperation\b", str(e)):
                return []
            raise
        if dry_run:
            if reply.get("InstanceIdSets", {}).get("InstanceIdSet"):
                raise CloudError("unexpected allocation in a dry run")
            return []
        ids = reply["InstanceIdSets"]["InstanceIdSet"]
        if len(set(ids)) != r.count:
            raise CloudError("incomplete allocation for " + r.name)
        return ids

    def instances(self):
        result = []
        page = 1
        while True:
            reply = self.api("ecs", "DescribeInstances", ResourceGroupId=self.s["resource_group"], PageSize=100,
                             PageNumber=page, **{"Tag.1.Key": TAG, "Tag.1.Value": self.p["run"]})
            rows = reply["Instances"]["Instance"]
            result.extend(rows)
            if len(result) >= int(reply.get("TotalCount", len(result))):
                return result
            if not rows:
                raise CloudError("incomplete ECS instance listing")
            page += 1

    @staticmethod
    def check_disks(role, disks):
        boots = [d for d in disks if d["Type"] == "system"]
        data = [d for d in disks if d["Type"] == "data"]
        if (len(boots) != 1 or boots[0]["Category"] != "cloud_essd" or boots[0]["Size"] != BOOT_GIB
                or boots[0].get("PerformanceLevel") != "PL1" or boots[0].get("DeleteWithInstance") is not True):
            raise CloudError("unexpected cloud boot disk or release policy")
        nvme = [d for d in data if d["Category"] == "local_ssd_pro" and d["Size"] == role.local_nvme_gib]
        extra = [d for d in data if d["Category"] == "cloud_essd"]
        if (len(nvme) != role.nvme_count or len(extra) != bool(role.fdb_gib) or len(data) != len(nvme) + len(extra)
                or len(disks) != len(data) + 1):
            raise CloudError("unexpected data disk count, category or size for " + role.name)
        if extra and (extra[0]["Size"] != role.fdb_gib or extra[0].get("PerformanceLevel") != "PL2"
                      or extra[0].get("DeleteWithInstance") is not True):
            raise CloudError("unexpected FDB disk size, performance level or release policy")
        return boots[0]["DiskId"]

    def inventory(self):
        want = {r.name: r for r in self.profile.roles}
        def ready():
            rows = self.instances()
            if len(rows) != sum(r.count for r in self.profile.roles) or any(x["Status"] != "Running" for x in rows):
                return None
            groups = {name: [] for name in want}
            for row in rows:
                tags = {t["TagKey"]: t["TagValue"] for t in row["Tags"]["Tag"]}
                role = want[tags["kytestore-role"]]
                ip = row["VpcAttributes"]["PrivateIpAddress"]["IpAddress"][0]
                if row["InstanceType"] != role.sku or ipaddress.ip_address(ip) not in ipaddress.ip_network(CIDR):
                    raise CloudError("unexpected private address or instance type")
                actual = datetime.fromisoformat(row.get("AutoReleaseTime", "").replace("Z", "+00:00"))
                expected = datetime.fromisoformat(self.p["release_at"].replace("Z", "+00:00"))
                if actual != expected:
                    raise CloudError("instance auto-release time differs from the approved deadline")
                disks = self.api("ecs", "DescribeDisks", InstanceId=row["InstanceId"])["Disks"]["Disk"]
                boot = self.check_disks(role, disks)
                if self.p.get("requested") and row["InstanceId"] not in self.p["requested"][role.name]:
                    raise CloudError("instance was not allocated for this role")
                attached = [d["DiskId"] for d in disks if d["Category"] == "cloud_essd"]
                groups[role.name].append(dict(id=row["InstanceId"], ip=ip, boot=boot, attached=attached))
            if any(len(groups[r.name]) != r.count for r in self.profile.roles):
                raise CloudError("wrong number of hosts per role")
            return {name: v for r in self.profile.roles for name, v in zip(labels(r), sorted(groups[r.name], key=lambda h: h["ip"]))}
        hosts = wait(ready, 240, "running instances")
        self.p["disk_ids"] = [disk for h in hosts.values() for disk in h["attached"]]
        ids = {h["id"] for h in hosts.values()}
        def online():
            args = {f"InstanceId.{i}": v for i, v in enumerate(ids, 1)}
            rows = self.api("ecs", "DescribeCloudAssistantStatus", **args)["InstanceCloudAssistantStatusSet"]["InstanceCloudAssistantStatus"]
            return True if {x["InstanceId"] for x in rows if str(x["CloudAssistantStatus"]).lower() == "true"} == ids else None
        wait(online, 210, "Cloud Assistant")
        return hosts

    def bucket(self):
        bucket = self.s["bucket"]
        opts = ["--bucket", bucket]
        try:
            raw = self.command(["ossutil", "api", "get-bucket-info", *opts, "--output-format", "raw"])
        except CloudError as e:
            if "NoSuchBucket" not in str(e):
                raise
            self.command(["ossutil", "api", "put-bucket", *opts, "--acl", "private", "--create-bucket-configuration", json.dumps(dict(StorageClass="Standard", DataRedundancyType="LRS"))])
            raw = self.command(["ossutil", "api", "get-bucket-info", *opts, "--output-format", "raw"])
        info = ElementTree.fromstring(raw[raw.index("<"):]).find("Bucket")
        if (info is None or info.findtext("Name") != bucket or info.findtext("Location") != "oss-" + self.s["region"]
                or info.findtext("AccessControlList/Grant") != "private" or info.findtext("Versioning") in ("Enabled", "Suspended")):
            raise CloudError("the result bucket must be private, unversioned and in the selected region")

    def prefix(self):
        return "oss://" + self.s["bucket"] + "/kytestore-lab/" + self.p["run"] + "/"

    def upload(self, path, name):
        self.command(["ossutil", "cp", str(path), self.prefix() + name, "-f"], timeout=240)

    def remove_inputs(self, names):
        for name in names:
            self.command(["ossutil", "api", "delete-object", "--bucket", self.s["bucket"],
                          "--key", "kytestore-lab/" + self.p["run"] + "/" + name])

    def signed(self, name):
        host = f"oss-{self.s['region']}-internal.aliyuncs.com"
        out = self.command(["ossutil", "presign", self.prefix() + name, "--expires-duration", "35m", "--endpoint", "https://" + host])
        for word in out.split():
            url = urlsplit(word)
            if (url.scheme == "https" and url.netloc == self.s["bucket"] + "." + host and url.query
                    and url.path == f"/kytestore-lab/{self.p['run']}/{name}"):
                return word
        raise CloudError("unable to sign the exact private run object")

    def guest(self, host, stage, *args, seconds=180):
        script = Path(__file__).with_name("guest.sh").read_bytes()
        encoded = base64.b64encode(gzip.compress(script, mtime=0)).decode()
        work = "/var/lib/" + self.p["stack"]
        lines = ["#!/bin/bash", "set -eu", "umask 077", f"mkdir -p {work}; cd {work}"]
        if stage == "install":
            lines += [f"echo {encoded} | base64 -d | gzip -d > guest.sh.tmp", "mv guest.sh.tmp guest.sh"]
        lines += [f"echo '{hashlib.sha256(script).hexdigest()}  guest.sh' | sha256sum --status -c -",
                  shlex.join(["bash", "guest.sh", stage, self.p["run"], *map(str, args)])]
        return self.run_script(host, stage, "\n".join(lines), seconds)

    def run_script(self, host, stage, script, seconds, cancelled=None):
        body = base64.b64encode(script.encode()).decode()
        if len(body) > 24 * 1024:
            raise CloudError("guest command exceeds Cloud Assistant size limit")
        # Retries of the same request must share a token. Two PRead windows have different commands.
        identity = json.dumps([self.p["run"], host["id"], seconds, body], separators=(",", ":")).encode()
        nonce = hashlib.sha256(identity).hexdigest()
        result = self.api("ecs", "RunCommand", **{"InstanceId.1": host["id"]}, Type="RunShellScript", Timeout=seconds,
                          Name="kyte-" + stage, ClientToken=nonce, KeepCommand="false", ContentEncoding="Base64", CommandContent=body)
        def poll():
            if cancelled is not None and cancelled.is_set():
                raise CloudError("dev step cancelled")
            rows = self.api("ecs", "DescribeInvocationResults", InvokeId=result["InvokeId"], InstanceId=host["id"])["Invocation"]["InvocationResults"]["InvocationResult"]
            for row in rows:
                if row["InvocationStatus"] in ("Pending", "Scheduled", "Running", "Stopping"):
                    continue
                output = base64.b64decode(row.get("Output", "")).decode(errors="replace")
                if row["InvocationStatus"] == "Success" and row.get("ExitCode") == 0 and not int(row.get("Dropped", 0) or 0):
                    return output
                raise CloudError(f"{stage} {row['InvocationStatus']}, exit={row.get('ExitCode')}: {output[-1200:]}")
            return None
        return wait(poll, seconds + 30, stage, pause=8 if seconds > 300 else 3)

    def release(self):
        seen = set(self.p.get("disk_ids", []))
        def empty():
            rows = self.instances()
            if not rows:
                return True
            for row in rows:
                iid = row["InstanceId"]
                for d in self.api("ecs", "DescribeDisks", InstanceId=iid)["Disks"]["Disk"]:
                    if d.get("Type") == "system" or d.get("Category") == "cloud_essd":
                        seen.add(d["DiskId"])
                if row["Status"] == "Running" or row["Status"] == "Stopped":
                    try:
                        self.api("ecs", "DeleteInstance", InstanceId=iid, Force="true")
                    except CloudError as e:
                        if not any(s in str(e) for s in ("IncorrectInstanceStatus", "InvalidInstanceId.NotFound")):
                            raise
            return None
        wait(empty, 240, "release of run-tagged ECS")
        self.p["disk_ids"] = sorted(seen)
        if seen:
            disks = sorted(seen)
            for start in range(0, len(disks), 100):
                batch = json.dumps(disks[start:start + 100])
                wait(lambda: True if not self.api("ecs", "DescribeDisks", DiskIds=batch)["TotalCount"] else None,
                     150, "release of system and FDB disks")
        obj = self.net()
        if obj and obj["Status"] != "DELETE_COMPLETE":
            self.api("ros", "DeleteStack", StackId=obj["StackId"], RetainAllResources="false")
            def gone():
                obj = self.net()
                if obj and obj["Status"] == "DELETE_FAILED":
                    raise CloudError("private network deletion failed")
                return True if not obj or obj["Status"] == "DELETE_COMPLETE" else None
            wait(gone, 300, "release of private network")

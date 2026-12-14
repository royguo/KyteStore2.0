"""Private ECS resources and read-only pricing for a configurable developer experiment."""

import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import hashlib
import ipaddress
from itertools import islice
import re
import time

from cloud import Cloud, CloudError, interface_options, wait
from topology import TAG, cents, money, network_template, stamp

DEV_SUBNET = "172.27.0.0/20"


class DevCloud(Cloud):
    def send_bundle(self, bundle, hosts):
        # SendFile caps the Base64 payload at 32 KiB. Every paired node receives identical numbered parts.
        ids = [host["id"] for group in hosts.values() for host in group]
        directory = "/var/tmp/kyte-dev-" + self.p["run"] + "/parts"
        def send(task):
            number, data, group = task
            token = hashlib.sha256((directory + str(number) + ",".join(group)).encode() + data).hexdigest()
            for attempt in range(7):
                try:
                    reply = self.api("ecs", "SendFile", Name=f"part-{number:05}", TargetDir=directory,
                                     ContentType="Base64", Content=base64.b64encode(data).decode(), FileMode="0600",
                                     Overwrite="true", Timeout=90, ClientToken=token,
                                     **{f"InstanceId.{n}": iid for n, iid in enumerate(group, 1)})
                    if not reply.get("InvokeId"):
                        raise CloudError("Cloud Assistant did not accept the bundle part")
                    return
                except CloudError as error:
                    permanent = ("Forbidden", "Denied", "InvalidParameter", "InvalidAccessKey", "NotFound")
                    if attempt == 6 or any(code in str(error) for code in permanent):
                        raise CloudError(f"bundle part {number}: {error}") from error
                    time.sleep(min(2 ** attempt, 12))
        with bundle.open("rb") as archive, ThreadPoolExecutor(max_workers=4) as pool:
            tasks = ((n, data, ids[i:i + 50]) for n, data in enumerate(iter(lambda: archive.read(23 * 1024), b""))
                     for i in range(0, len(ids), 50))
            while group := list(islice(tasks, 8)):
                list(pool.map(send, group))

    def network_template(self):
        template = network_template(self.p['run'], self.s)
        resources = template["Resources"]
        resources["Subnet"]["Properties"]["CidrBlock"] = DEV_SUBNET
        resources["Group"]["Properties"]["SecurityGroupIngress"] = [
            dict(IpProtocol="all", PortRange="-1/-1", SourceCidrIp=DEV_SUBNET)]
        return template

    def account(self):
        return str(self.api("sts", "GetCallerIdentity")["AccountId"])

    def discover_group(self):
        if not self.s.get("resource_group"):
            groups = self.api("resourcemanager", "ListResourceGroups")["ResourceGroups"]["ResourceGroup"]
            self.s["resource_group"] = next(g["Id"] for g in groups if g["Name"] == "default")

    def quote(self):
        spec = self.p["spec"]
        disk = {"SystemDisk.Category": "cloud_essd", "SystemDisk.Size": spec["boot_gib"],
                "SystemDisk.PerformanceLevel": "PL1"}
        prices, hourly = [], money(0)
        for role, group in spec["roles"].items():
            sku = group["sku"]
            images = self.api("ecs", "DescribeImages", ImageId=spec["image_id"], InstanceType=sku,
                              OSType="linux", Status="Available")["Images"]["Image"]
            if not any(row["ImageId"] == spec["image_id"] for row in images):
                raise CloudError(f"image {spec['image_id']} is unavailable for {sku}")
            for kind, value in (("InstanceType", sku), ("SystemDisk", "cloud_essd")):
                self.require_available(kind, value, InstanceType=sku, NetworkCategory="vpc")
            if group["erdma"]:
                types = self.api("ecs", "DescribeInstanceTypes", **{"InstanceTypes.1": sku})["InstanceTypes"]["InstanceType"]
                if not any(t["InstanceTypeId"] == sku and int(t.get("EriQuantity", 0)) > 0 for t in types):
                    raise CloudError(f"{sku} does not advertise an elastic RDMA interface")
            opts = dict(ResourceType="instance", InstanceType=sku, ImageId=spec["image_id"],
                        InternetMaxBandwidthOut=0, SpotStrategy="NoSpot", **disk)
            # Requests use batches of the same size when launching, preserving quantity discounts and rounding.
            subtotal = money(0)
            for _, count in batches(group["count"]):
                price = self.hourly_price(amount=count, **opts)
                if price <= 0:
                    raise CloudError(f"missing CNY pay-as-you-go price for {sku}")
                subtotal += price
            prices.append(dict(role=role, sku=sku, count=group["count"], hourly_cny=str(subtotal)))
            hourly += subtotal
        # Allow the final hourly billing bucket's two-minute minimum plus minute rounding at auto-release.
        estimate = cents(hourly * (spec["ttl_minutes"] + 3) / 60)
        if estimate > money(self.p["budget"]):
            raise CloudError(f"quoted CNY {estimate} exceeds the requested CNY {self.p['budget']} budget")
        return dict(currency="CNY", roles=prices, hourly_cny=str(hourly), estimated_max_cny=str(estimate))

    def launch_batch(self, role, offset, count, network, expiry, dry_run):
        spec = self.p["spec"]
        group = spec["roles"][role]
        options = {"SystemDisk.Category": "cloud_essd", "SystemDisk.Size": spec["boot_gib"],
                   "SystemDisk.PerformanceLevel": "PL1", "Tag.1.Key": TAG, "Tag.1.Value": self.p["run"],
                   "Tag.2.Key": "kytestore-role", "Tag.2.Value": role}
        options.update(interface_options(network, group["erdma"]))
        token = hashlib.sha256(f"{self.p['run']}/{role}/{offset}/{dry_run}".encode()).hexdigest()
        try:
            result = self.api("ecs", "RunInstances", ImageId=spec["image_id"], ZoneId=self.s["zone"],
                              InstanceType=group["sku"], Amount=count, MinAmount=count,
                              InstanceChargeType="PostPaid", SpotStrategy="NoSpot", InternetMaxBandwidthOut=0,
                              InstanceName=f"kyte-dev-{role}-{self.p['run'][:8]}",
                              AutoReleaseTime=stamp(expiry), ClientToken=token, ResourceGroupId=self.s["resource_group"],
                              DryRun=str(dry_run).lower(), **options)
        except CloudError as error:
            if dry_run and re.search(r"\bDryRunOperation\b", str(error)):
                return []
            raise
        ids = result.get("InstanceIdSets", {}).get("InstanceIdSet", [])
        if len(set(ids)) != (0 if dry_run else count):
            raise CloudError(f"unexpected allocation for dev role {role}")
        return ids

    def hosts(self, expiry):
        want = self.p["requested"]
        spec = self.p["spec"]
        def running():
            rows = {row["InstanceId"]: row for row in self.instances()}
            if set(rows) != {iid for ids in want.values() for iid in ids}:
                return None
            hosts = {}
            for role, ids in want.items():
                hosts[role] = []
                for iid in ids:
                    row = rows[iid]
                    if row["Status"] != "Running":
                        return None
                    ip = row["VpcAttributes"]["PrivateIpAddress"]["IpAddress"][0]
                    tags = {tag["TagKey"]: tag["TagValue"] for tag in row["Tags"]["Tag"]}
                    auto = datetime.fromisoformat(row["AutoReleaseTime"].replace("Z", "+00:00")).timestamp()
                    if (tags.get("kytestore-role") != role or row["InstanceType"] != spec["roles"][role]["sku"]
                            or row["ZoneId"] != self.s["zone"] or auto != expiry
                            or ipaddress.ip_address(ip) not in ipaddress.ip_network(DEV_SUBNET)):
                        raise CloudError(f"unexpected role, instance type, zone, address or expiry on {iid}")
                    hosts[role].append(dict(id=iid, ip=ip))
            return hosts
        hosts = wait(running, min(300, max(1, expiry-time.time())), "dev instances")
        flat = [host["id"] for group in hosts.values() for host in group]
        def assistant_ready():
            for offset in range(0, len(flat), 50):
                batch = flat[offset:offset + 50]
                rows = self.api("ecs", "DescribeCloudAssistantStatus",
                                **{f"InstanceId.{i}": iid for i, iid in enumerate(batch, 1)})
                online = {x["InstanceId"] for x in rows["InstanceCloudAssistantStatusSet"]["InstanceCloudAssistantStatus"]
                          if str(x["CloudAssistantStatus"]).lower() == "true"}
                if online != set(batch):
                    return None
            return True
        wait(assistant_ready, min(240, max(1, expiry-time.time())), "Cloud Assistant on dev nodes")
        return hosts


def batches(count):
    # RunInstances accepts at most 100 instances per request.
    for offset in range(0, count, 100):
        yield offset, min(100, count - offset)

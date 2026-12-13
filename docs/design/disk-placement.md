# Disk placement and administrative isolation

Coordinator owns the durable operator policy for each (cluster ID, disk ID). CS reports its own readiness and capacity. MS selects placement and replacement targets using both. SDKs continue to send data directly to the selected CS.

| Mode | New Chunk allocation or repair installation | Existing data and lifecycle operations |
| --- | --- | --- |
| `active` | Eligible while the lease, disk health and capacity permit it | Served under the current CS lease |
| `no-allocate` | Excluded from every new placement. CS also rejects Create from earlier private grants | Existing Chunks continue to serve Read, Append, Seal and deletion |
| `offline` | Excluded | CS rejects new data and lifecycle RPCs with `Unavailable`, including on warm connections. MS checks affected bindings and relocates recoverable sealed units |

## Operating a disk

Configure every Coordinator with the same private token file using `--disk-admin-token-file=PATH` or `KYTE_COORDINATOR_DISK_ADMIN_TOKEN_FILE`. A file contains 32 lowercase hex digits and an optional newline. Set mode 0600 and provision it over the trusted management network used by the Coordinator control protocol. Disk administration is disabled when the server has no token. The ordinary SDK does not need the token.

```sh
admin_tool disks --coordinator "$Coordinator" --limit 64
admin_tool disks --coordinator "$Coordinator" --restricted 1 --limit 64
admin_tool disk-policy --coordinator "$Coordinator" --disk "$DISK" --ip "$IP" --token-file "$TOKEN"
admin_tool disk-policy --coordinator "$Coordinator" --disk "$DISK" --ip "$IP" --token-file "$TOKEN" --mode no-allocate
admin_tool disk-policy --coordinator "$Coordinator" --disk "$DISK" --ip "$IP" --token-file "$TOKEN" --mode offline --revision 1
admin_tool disk-policy --coordinator "$Coordinator" --disk "$DISK" --node "$NODE" --token-file "$TOKEN" --mode active
```

A disk keeps its stable policy across address changes, service restarts and membership expiry. IP and node are identity assertions. Supply either or both. The node selector also works after an old address has been unbound. The command reads the current revision and uses compare-and-set for changes. An explicit revision lets an operator act on an earlier observation. A conflicting decision returns `Conflict`. Coordinator logs each changed revision after PostgreSQL commits it.

The command reports the desired mode, its revision and `prior_lease_remaining_us`. The latter is a conservative upper bound on admission under the previous lease. Use `--wait-ms N` to wait for the previous admission lease to expire. Wait expiry leaves the committed restriction in force. A connected CS normally applies the change at its next heartbeat. A disconnected CS stops admitting operations when its lease expires. An operation already executing can finish. During the prior lease interval, resolving an offline disk returns `Busy`. After the interval it returns `Unavailable`. CS keeps renewing the control-plane heartbeat so an operator can reactivate it.

## Group placement

Placement first filters live, eligible disks, then chooses distinct nodes for the slots of each Group. The optional grant-local preference applies within one writer grant to reduce the number of target disks used by consecutive Groups. MS samples fresh candidates for the next grant. Repair and retries with failed targets use the eligible directory.

| MS startup option | Default | Effect |
| --- | --- | --- |
| `--writer-group-disk-reuse` | 0 | Set to 1 to enable grant-local rotation |
| `--placement-preferred-percent` | 50 | Percentage of Group slots drawn from the preferred pool, rounded down, range 1–75 |
| `--placement-candidates-per-slot` | 4 | Size of the candidate pool per slot, range 2–16, capped at 64 distinct nodes |

The preferred pool is used only when at least twice the Group width is available and the grant is large enough to rotate through it. Existing placement and writer grants retain their recorded bindings. After CS applies a restriction, a stale grant cannot allocate a new local Chunk there.

## Recovery

MS collects offline disk identities during ordinary Coordinator placement refreshes. PostgreSQL finds candidate Groups using the existing lifecycle tickets and a covering index on `(cluster_id, disk_id, group_id)`. MS also pages through open writer ownership to find active Groups without a ticket. Each MVCC page examines at most 64 Groups, with up to 16 indexed disk ranges per query. Backends without a target index use a bounded Group walk. One catalog cursor covers all offline disks in the cluster. It is shared by MS instances and advances in the same transaction as the inspection tickets. Only matching Groups are rechecked under a write lock. The scan yields to foreground work. A changed restriction set initiates a new sweep. A repeat pass after ten minutes picks up Groups published from older private grants. In the absence of offline disks this scan issues no catalog queries.

The usual incident worker confirms the loss, isolates the bound slot and waits for the configured missing-Chunk grace period. Active Groups follow writer fencing and seal decisions. For a sealed recoverable unit, MS chooses an eligible spare, CS reconstructs and seals the data, and MS verifies the new binding before publishing it. Placement prefers a different node. If only the administratively excluded disk failed, a healthy sibling disk on its node is eligible when the other slots retain distinct nodes. Returning a disk to `active` cannot reinstate a superseded Chunk. Stale physical units are eligible for ordinary cleanup when the disk is reachable.

Relocation requires sufficient verified sources for the layout, an eligible spare and free space. Nonempty historical UAW redo ordinals without an exact source and EC units with unsupported discard projections stay isolated for inspection. The public read path can use remaining eligible data under the layout's normal read rules.

Monitor `kytestore_metaserver_offline_disk_scan_pages_total`, `kytestore_metaserver_offline_disk_checks_total`, physical work outcomes and replica route changes. Coordinator logs `disk_policy`, CS logs `disk_policy_applied` and MS logs bounded `disk_isolation_scan` progress.

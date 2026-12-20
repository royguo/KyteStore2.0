#!/usr/bin/env bash
# Invoked by Cloud Assistant inside a newly provisioned, private lab instance.
set -euo pipefail
stage=$1 run=$2
shift 2
[[ $run =~ ^[0-9a-f]{32}$ ]]
work="/var/lib/kyte-lab-$run"
pkg="/opt/kyte-lab-$run"
mount_dir=/mnt/kyte-lab-data
export PATH="$pkg/bin:$pkg/tools:$PATH"
export LD_LIBRARY_PATH="$pkg/libs:$pkg/lib"
cd "$work"

download() {
    curl --fail --silent --show-error --retry 2 --max-time 300 --output "$1.tmp" "$3"
    echo "$2  $1.tmp" | sha256sum -c -
    mv "$1.tmp" "$1"
}

unit() {
    local name=$1 user=$2 mounts=$3 memory_mib=$4 memory_line=
    shift 4
    if (( memory_mib > 0 )); then memory_line="MemoryMax=${memory_mib}M"; fi
    local backend="KYTE_PG_PORT=55432 KYTE_PG_HOST=/var/run/postgresql KYTE_PG_DATABASE=kyte_lab KYTE_PG_USER=kyte_lab KYTE_METASTORE_BACKEND=postgres"
    if [[ -n ${KYTE_FDB_CLUSTER_FILE:-} ]]; then
        backend="KYTE_METASTORE_BACKEND=fdb KYTE_FDB_CLUSTER_FILE=$KYTE_FDB_CLUSTER_FILE"
    fi
    # These arguments are paths, ports or IPs from the validated plan.
    cat > "/etc/systemd/system/kyte-lab-$name.service" <<EOF
[Unit]
After=network-online.target
RequiresMountsFor=$mounts
[Service]
User=$user
Environment=LD_LIBRARY_PATH=$pkg/libs:$pkg/lib
Environment=$backend
ExecStart=$*
LimitNOFILE=65536
LimitMEMLOCK=infinity
${KYTE_LAB_CPUS:+CPUAffinity=$KYTE_LAB_CPUS}
$memory_line
[Install]
WantedBy=multi-user.target
EOF
    systemctl daemon-reload
    systemctl enable --now "kyte-lab-$name.service"
}

retry() {
    local attempts=$1
    shift
    for ((i=0; i<attempts; i++)); do
        if "$@"; then return 0; fi
        sleep 2
    done
    return 1
}

local_nvme_device() {
    # Inventory has already verified this SKU has one local data disk and no attached cloud data disks.
    # Ubuntu may expose the boot disk as NVMe too. Exclude every root ancestor and require a unique size match.
    local gib=$1 root disks boot candidates dev
    root=$(findmnt -nro MAJ:MIN --target /) || return 1
    [[ $root =~ ^[0-9]+:[0-9]+$ ]] || return 1
    boot=$(lsblk -snrpo NAME "/dev/block/$root") || return 1
    disks=$(lsblk -dnbrpo NAME,TYPE,SIZE) || return 1
    candidates=$(awk -v gib="$gib" -v boot="$boot" '
        BEGIN {n=split(boot, names, "\n"); for (i=1;i<=n;i++) exclude[names[i]]=1}
        $1 ~ /^\/dev\/nvme[0-9]+n[0-9]+$/ && $2=="disk" && !($1 in exclude) &&
          $3 >= (gib-1)*1073741824 && $3 <= (gib+1)*1073741824 {print $1}' <<< "$disks") || return 1
    if [[ -z $candidates || $candidates == *$'\n'* ]]; then
        echo "Expected one non-boot NVMe data device of approximately $gib GiB" >&2
        return 1
    fi
    printf '%s\n' "$candidates"
}

mount_test_disk() {
    local id=$1 dev
    udevadm settle
    [[ $id =~ ^local-nvme-([1-9][0-9]*)$ ]]
    dev=$(local_nvme_device "${BASH_REMATCH[1]}")
    mount_device "$dev" "kyte${run:0:12}"
}

mount_device() {
    local dev=$1 label=$2 fs uuid mount_unit
    [[ $(lsblk -nrpo NAME "$dev" | wc -l) -eq 1 ]]
    [[ -z $(ls -A "/sys/class/block/${dev##*/}/holders") ]]
    fs=$(blkid -o value -s TYPE "$dev" || :)
    if [[ $fs == ext4 && $(blkid -o value -s LABEL "$dev") == "$label" ]]; then
        : # A retry can only reuse the filesystem initialized by this run.
    else
        [[ -z $fs && -z $(wipefs -n --noheadings -o TYPE "$dev") && -z $(lsblk -nro MOUNTPOINT "$dev") ]]
        mkfs.ext4 -q -L "$label" "$dev"
    fi
    uuid=$(blkid -o value -s UUID "$dev")
    [[ -n $uuid ]]
    mkdir -p "$mount_dir"
    mount_unit=$(systemd-escape --path --suffix=mount "$mount_dir")
    cat > "/etc/systemd/system/$mount_unit" <<EOF
[Unit]
Description=KyteStore disposable lab disk
[Mount]
What=/dev/disk/by-uuid/$uuid
Where=$mount_dir
Type=ext4
Options=noatime
[Install]
WantedBy=multi-user.target
EOF
    systemctl daemon-reload
    systemctl enable --now "$mount_unit"
    [[ $(findmnt -n -o UUID --target "$mount_dir") == "$uuid" ]]
}


case "$stage" in
    install)
        download server.tar.gz "$1" "$4"
        download mini_cluster_bench "$2" "$5"
        download observe.py "$3" "$6"
        install -d -m 0755 "$pkg"
        (umask 022; tar -xzf server.tar.gz --no-same-owner --strip-components=1 -C "$pkg")
        # A private build umask can leave release directories at 0700. CO and MS run
        # as kyte_lab and need to traverse bin and load the packaged shared libraries.
        chmod 755 "$pkg"
        for runtime in "$pkg/bin" "$pkg/libs" "$pkg/lib"; do
            if [[ -d $runtime ]]; then chmod -R a+rX "$runtime"; fi
        done
        chmod 755 mini_cluster_bench
        if (( $# == 8 )); then
            download cluster.tar.gz "$7" "$8"
            tar -xzf cluster.tar.gz --no-same-owner
            install -m 755 fdbserver fdbcli "$pkg/bin/"
            rm -f fdbserver fdbcli cluster.tar.gz
        fi
        ;;
    cluster)
        exec python3 cluster_guest.py "$run" "$pkg" "$@"
        ;;
    cluster-unit)
        unit "$@"
        ;;
    cluster-disk)
        # cluster_guest has already checked the entire inventory, including the boot ancestors.
        [[ $1 =~ ^/dev/(nvme[0-9]+n[0-9]+|vd[a-z]+|sd[a-z]+)$ && $2 =~ ^(fdb|data-[0-3])$ ]]
        mount_dir="/mnt/kyte-lab-$2"
        mount_device "$1" "kyte${run:0:10}${2: -1}"
        ;;
    control)
        ip=$1 cluster=$2 pg_gib=$3
        [[ $pg_gib =~ ^[0-9]+$ ]]
        id -u kyte_lab >/dev/null 2>&1 || useradd --system --no-create-home kyte_lab
        # Use the ECS Ubuntu VPC mirror. There is no public IP or NAT gateway in this lab.
        if [[ ! -x /usr/lib/postgresql/16/bin/postgres ]]; then
            mkdir -p /run/kyte-apt/empty
            echo 'deb http://mirrors.cloud.aliyuncs.com/ubuntu/ noble main universe' >/run/kyte-apt/sources.list
            opts=(-o Dir::Etc::sourcelist=/run/kyte-apt/sources.list -o Dir::Etc::sourceparts=/run/kyte-apt/empty
                  -o Acquire::Retries=1 -o Acquire::http::Timeout=15 -o Dpkg::Lock::Timeout=30)
            DEBIAN_FRONTEND=noninteractive apt-get -qq "${opts[@]}" update >apt.log 2>&1 &&
                DEBIAN_FRONTEND=noninteractive apt-get -qq "${opts[@]}" --no-install-recommends install -y postgresql-16 >>apt.log 2>&1 ||
                { tail -10 apt.log >&2; exit 1; }
        fi
        ver=16
        pgdir=/mnt/kyte-lab-pg
        mkdir -p "$pgdir"
        mountpoint -q "$pgdir" || mount -t tmpfs -o "size=${pg_gib}G,mode=0755" tmpfs "$pgdir"
        [[ $(findmnt -n -o FSTYPE --target "$pgdir") == tmpfs ]]
        if [[ ! -e "$pgdir/data/PG_VERSION" ]]; then
            pg_createcluster "$ver" kyte --datadir="$pgdir/data" --port=55432 --start-conf=manual >>pg.log
            pg_conftool "$ver" kyte set shared_buffers 4GB
            pg_conftool "$ver" kyte set max_connections 256
            pg_conftool "$ver" kyte set listen_addresses ''
            pg_ctlcluster "$ver" kyte start
        fi
        # The Ubuntu package can start an empty default cluster. Only the named tmpfs primary serves this lab.
        if pg_lsclusters --no-header | awk '$2=="main" && $4=="online" {found=1} END {exit !found}'; then
            pg_ctlcluster "$ver" main stop
        fi
        runuser -u postgres -- psql -p 55432 -v ON_ERROR_STOP=1 -X -d postgres >pg-init.log <<'SQL'
SELECT 'CREATE ROLE kyte_lab LOGIN' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='kyte_lab') \gexec
SELECT 'CREATE DATABASE kyte_lab OWNER kyte_lab' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname='kyte_lab') \gexec
SQL
        schema() {
            runuser -u kyte_lab -- env KYTE_METASTORE_BACKEND=postgres KYTE_PG_HOST=/var/run/postgresql \
                KYTE_PG_PORT=55432 KYTE_PG_DATABASE=kyte_lab KYTE_PG_USER=kyte_lab LD_LIBRARY_PATH="$LD_LIBRARY_PATH" "$@"
        }
        schema "$pkg/bin/kytestore_coordinator" schema apply "--cluster-id=$cluster" >>schema.log 2>&1
        unit coordinator kyte_lab "$pkg" 0 "$pkg/bin/kytestore_coordinator" serve "--listen=$ip" --port=9700 "--cluster-id=$cluster"
        retry 90 schema "$pkg/bin/kytestore_metaserver" schema apply "--coordinator-endpoints=$ip:9700" >>schema.log 2>&1
        unit ms kyte_lab "$pkg" 0 "$pkg/bin/kytestore_metaserver" serve "--listen=$ip" --port=9800 "--coordinator-endpoints=$ip:9700" --unit-capacity-bytes=67108864
        ;;
    storage)
        ip=$1 control=$2 image_gib=$4 io_depth=$5
        [[ $image_gib =~ ^[1-9][0-9]*$ ]]
        cpus=$(/usr/bin/python3 "$work/observe.py" cs-cpus "${11:-1}")
        if [[ $io_depth != auto ]]; then
            [[ $io_depth =~ ^[1-9][0-9]*$ && $io_depth -le 256 ]]
            # Even with an explicit shallow queue every RTC needs one slot.
            if (( cpus > io_depth + 1 )); then cpus=$((io_depth + 1)); fi
        fi
        case "$6" in
            poll) aio_interrupts=false ;;
            eventfd) aio_interrupts=true ;;
            *) exit 2 ;;
        esac
        read -r managed_mib envelope_mib < <(/usr/bin/python3 "$work/observe.py" cs-memory "$7" "${11:-1}")
        name=cs port=19000 node=$mount_dir/node seeds=$control:9700 transport=
        if (( $# == 7 )); then
            mount_test_disk "$3"
        else
            # One shared node identity, separate images and per-disk service endpoints.
            name=cs-$8 port=$9 node=$work/node seeds=$control
            mount_dir=/mnt/kyte-lab-data-$8
            mountpoint -q "$mount_dir"
            if [[ ${10} != 0 ]]; then
                transport="--listen-transports=tcp,rdma --rdma-port=${10} --rdma-buffer-budget-mib=${12}"
            fi
        fi
        mkdir -p "$mount_dir/data" "$mount_dir/meta" "$node"
        image=$mount_dir/data/device.img
        if [[ ! -e $image ]]; then
            # The partition files share one physical disk budget. Never resize an existing image.
            /usr/bin/python3 - "$image" "$image_gib" <<'PY_IMAGE'
import sys
with open(sys.argv[1], "xb") as image:
    image.truncate(int(sys.argv[2]) << 30)
PY_IMAGE
            touch "$mount_dir/initial-format"
        fi
        cat >"$name-start" <<EOF
#!/bin/bash
set -eu
mountpoint -q $mount_dir
format=()
if mv $mount_dir/initial-format $mount_dir/consumed 2>/dev/null; then format=(--format-spdk); fi
exec "$pkg/bin/kytestore_chunkserver" $port --listen-address=$ip --advertise-address=$ip --admin-port=$((port+1)) $transport \
 --disk-data-dir=$mount_dir/data --disk-meta-dir=$mount_dir/meta --node-config-dir=$node \
 --coordinator-endpoints=$seeds --read-mib-per-second=0 --write-mib-per-second=0 \
 --cpus=$cpus --memory-limit-mib=$managed_mib --deployment-memory-mib=$envelope_mib --rss-headroom-mib=$((envelope_mib-managed_mib)) --fiber-stack-kib=1024 --io-depth=$io_depth --spdk-aio-interrupts=$aio_interrupts \
 --metrics-sample-every=64 "\${format[@]}"
EOF
        chmod 700 "$name-start"
        unit "$name" root "$mount_dir" "$envelope_mib" "$work/$name-start"
        ;;
    ready)
        coordinator=$1 ready_seconds=$2
        shift 2
        [[ $ready_seconds =~ ^[1-9][0-9]*$ ]]
        ready() {
            admin_tool topology --coordinator "$coordinator" >topology.log || return 1
            grep -Fqx "ms=${coordinator%:*}:9800" topology.log || return 1
            [[ $(awk '$1 ~ /^disk=/ && / placement=1( |$)/ {print $2}' topology.log | sort -u | wc -l) -eq $# ]] || return 1
            for ip in "$@"; do grep -F "cs=$ip:19000 " topology.log | grep -q ' placement=1' || return 1; done
        }
        # A fresh image must be zeroed before its CS can register. The controller reserves time for all I/O windows.
        end=$((SECONDS + ready_seconds))
        until ready "$@"; do
            (( SECONDS < end )) || { echo "Disk registration exceeded the remaining setup window" >&2; exit 1; }
            sleep 2
        done
        ;;
    observe)
        systemd-run --quiet --unit="kyte-observe-$run" --working-directory="$work" /usr/bin/python3 "$work/observe.py" sample "$@"
        ;;
    net-server)
        systemd-run --quiet --unit="kyte-net-$run" /usr/bin/python3 "$work/observe.py" listen "$1"
        ;;
    net)
        python3 observe.py send "$@" | tee net.json
        ;;
    append|pread)
        [[ $7 =~ ^[0-9]+$ ]]
        receipt="$stage-$7"
        if [[ ${14:-tcp} == rdma ]]; then ulimit -l unlimited; fi
        set +e
        ./mini_cluster_bench "$stage" "$@" >"$receipt.json" 2>"$receipt.log"
        rc=$?
        set -e
        if [[ ! -s $receipt.json ]]; then tail -c 1200 "$receipt.log" >&2; exit 1; fi
        if [[ -f cluster_guest.py ]]; then
            python3 cluster_guest.py "$run" "$pkg" verify-transport "$receipt" "${14}"
        fi
        cat "$receipt.json"
        exit "$((rc > 1 ? rc : 0))"
        ;;
    sample-result)
        if [[ -f cluster_guest.py ]]; then
            # Cloud Assistant truncates large replies. The per-device histories compress well.
            gzip -c telemetry.json | base64 -w0
        else
            cat telemetry.json
        fi
        ;;
    diagnostics)
        for name in fdb coordinator ms cs cs-{0..3}; do journalctl -u "kyte-lab-$name" -n 5 --no-pager -o cat; done | tail -c 2200
        ;;
    *) exit 2 ;;
esac

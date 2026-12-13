"""Build synthetic Coordinator registrations for the paginated directory tests."""


def disk_directory_sql(backend, scope, disk_count):
    # Each group of 16 disks belongs to one node. A new registration has active policy,
    # no revision or fence, and an empty dashboard route until the process advertises one.
    statements = []
    if backend == "postgres":
        source = f"generate_series(0,{disk_count - 1}) numbers(i)"
        node = "decode(lpad(to_hex(1+i/16),32,'0'),'hex')"
        disk = "decode(lpad(to_hex(1+i),32,'0'),'hex')"
        ip = "convert_to(host(inet '10.0.0.1'+i/16),'UTF8')"
        now_us = "EXTRACT(EPOCH FROM statement_timestamp())*1000000"
    else:
        statements = ["CREATE TABLE numbers(i INT UNSIGNED PRIMARY KEY)", "INSERT INTO numbers VALUES (0)"]
        for bit in range((disk_count - 1).bit_length()):
            step = 1 << bit
            statements.append(f"INSERT INTO numbers SELECT i+{step} FROM numbers WHERE i+{step}<{disk_count}")
        source = "numbers"
        node = "UNHEX(LPAD(HEX(1+(i DIV 16)),32,'0'))"
        disk = "UNHEX(LPAD(HEX(1+i),32,'0'))"
        ip = "INET_NTOA(167772161+(i DIV 16))"
        now_us = "CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)"
    statements.extend([
        f"INSERT INTO rs_nodes(cluster_id,node_id) SELECT DISTINCT {scope},{node} FROM {source}",
        "INSERT INTO rs_disks(cluster_id,disk_id,node_id,ip,port,session,renewals,heartbeat_sn,period_s,"
        "expires_us,accepts_new_groups,access_mode,access_revision,access_fence_us,dashboard) "
        f"SELECT {scope},{disk},{node},{ip},5000+i%16,1+i,1,1,60,{now_us}+120000000,1,0,0,0,'' FROM {source}",
    ])
    return ";".join(statements)

"""
TC-CS-001 / IBMCEPH-19218 — Cascading CephFS mirroring (Site A → Site B → Site C).

Topology 2:
  Site A (ceph1) — origin; creates snapshots only
  Site B (ceph2) — dual role; receives snaps from A, mirrors onward to C
  Site C (ceph3) — sink

Snaps are created only on A for Phases A–D. A→B copies them to B; B→C then
propagates the same snap names to C (no operator-created local snaps on B).
Phase E peer_removes A→B and uses B as the new origin for B→C.
"""

import random
import string
import time
import traceback

from ceph.ceph import CommandFailed
from tests.cephfs.cephfs_mirroring.cephfs_mirroring_utils import CephfsMirroringUtils
from tests.cephfs.cephfs_utilsV1 import FsUtils
from utility.log import Log
from utility.retry import retry

log = Log(__name__)

MD5SUM_SCRIPT = "tests/cephfs/cephfs_mirror_upgrade/md5sum_script.sh"


def _upload_md5(clients):
    for client in clients:
        client.upload_file(sudo=True, src=MD5SUM_SCRIPT, dst="/root/md5sum_script.sh")


def _block_site_c_from_b(mirror_node, mon_ips):
    """Drop traffic between Site B mirror node and Site C mons (iptables)."""
    log.info("Blocking Site C mon IPs from Site B mirror node: %s", mon_ips)
    for ip in mon_ips:
        mirror_node.exec_command(sudo=True, cmd="iptables -A OUTPUT -d %s -j DROP" % ip)
        mirror_node.exec_command(sudo=True, cmd="iptables -A INPUT -s %s -j DROP" % ip)


def _unblock_site_c_from_b(mirror_node):
    log.info("Flushing iptables on Site B mirror node to restore B→C")
    mirror_node.exec_command(sudo=True, cmd="iptables -F", check_ec=False)


def _restart_mirror_daemon(client, mirror_nodes, ceph_cluster):
    """Restart cephfs-mirror via orch and wait until the daemon is running."""
    log.info("Restarting cephfs-mirror daemon")
    client.exec_command(sudo=True, cmd="ceph orch restart cephfs-mirror")
    CephfsMirroringUtils.wait_for_daemon_running(
        client, mirror_nodes, ceph_cluster=ceph_cluster
    )


def _join_fs_path(*parts):
    """Join mount/fs path segments without introducing double slashes."""
    if not parts:
        return "/"
    joined = "/" + "/".join(str(p).strip("/") for p in parts if p is not None)
    return joined.rstrip("/") or "/"


def _create_snap(client, mount_dir, mirror_path, snap_name):
    snap_dir = _join_fs_path(mount_dir, mirror_path, ".snap", snap_name)
    client.exec_command(sudo=True, cmd="mkdir %s" % snap_dir)


def _write_payload(client, mount_dir, mirror_path, label):
    """Write a small unique payload so each snap has a delta.

    Prefer plain dd/touch over smallfile — fuse mounts often trip smallfile's
    starting-gate timeout ("only 0 threads reached starting gate within 3 sec").
    """
    top = _join_fs_path(mount_dir, mirror_path, label)
    client.exec_command(sudo=True, cmd="mkdir -p %s" % top)
    client.exec_command(
        sudo=True,
        cmd=(
            "for i in $(seq 1 5); do "
            "dd if=/dev/urandom of=%s/file_$i bs=4K count=1 status=none; "
            "done" % top
        ),
    )


def _mirror_ids(utils, mirror_nodes, client, fs_name):
    """Collect fsid / asok / filesystem_id / peer_uuid for sync waits."""
    fsid = utils.get_fsid(mirror_nodes[0])
    daemon_names = utils.get_daemon_name(client)
    asok_files = utils.get_asok_file_with_connectivity_check(
        mirror_nodes, fsid, daemon_names
    )
    filesystem_id = utils.get_filesystem_id_by_name(client, fs_name)
    peer_uuid = utils.get_peer_uuid_by_name(client, fs_name)
    for node in mirror_nodes:
        node.exec_command(
            sudo=True, cmd="dnf install -y ceph-common --nogpgcheck", check_ec=False
        )
    return fsid, asok_files, filesystem_id, peer_uuid


def _wait_snap_synced(utils, mirror_nodes, fs_name, snap_name, ids):
    fsid, asok_files, filesystem_id, peer_uuid = ids
    return utils.validate_snapshot_sync_status(
        mirror_nodes,
        fs_name,
        snap_name,
        fsid,
        asok_files,
        filesystem_id,
        peer_uuid,
    )


def _verify_checksum(
    utils, target_client, source_client, source_mount, path, target_fs
):
    ok, msg = utils.list_and_verify_remote_snapshots_and_data_checksum(
        target_client,
        "client.admin",
        path,
        source_client,
        source_mount,
        target_fs,
    )
    if not ok:
        raise CommandFailed("Checksum mismatch: %s" % msg)
    log.info("Checksum OK: %s", msg)


@retry(CommandFailed, tries=20, delay=30, backoff=1)
def _wait_snap_on_mount(client, mount_dir, mirror_path, snap_name):
    """Poll .snap listing on a mounted path until snap_name appears."""
    snap_root = _join_fs_path(mount_dir, mirror_path, ".snap")
    out, _ = client.exec_command(sudo=True, cmd="ls %s" % snap_root)
    snaps = out.strip().split()
    log.info("Snaps on mount: %s", snaps)
    if snap_name not in snaps:
        raise CommandFailed("Snapshot %s not yet on mount" % snap_name)
    return snaps


def run(ceph_cluster, **kw):
    """TC-CS-001 — 3-hop cascading pipeline endurance."""
    config = kw.get("config") or {}
    if CephfsMirroringUtils.skip_if_rhcs_below(config, min_version="10.0"):
        log.info("Skipping: requires RHCS >= 10.0 (rhbuild=%s)", config.get("rhbuild"))
        return -1

    ceph_cluster_dict = kw.get("ceph_cluster_dict")
    test_data = kw.get("test_data")
    if not ceph_cluster_dict or not all(
        k in ceph_cluster_dict for k in ("ceph1", "ceph2", "ceph3")
    ):
        log.error("Requires ceph1 (A), ceph2 (B), and ceph3 (C) clusters")
        return 1

    site_a = ceph_cluster_dict["ceph1"]
    site_b = ceph_cluster_dict["ceph2"]
    site_c = ceph_cluster_dict["ceph3"]

    fs_util_a = FsUtils(site_a, test_data=test_data)
    fs_util_b = FsUtils(site_b, test_data=test_data)
    fs_util_c = FsUtils(site_c, test_data=test_data)
    mirror_ab = CephfsMirroringUtils(site_a, site_b)
    mirror_bc = CephfsMirroringUtils(site_b, site_c)

    build = config.get("build", config.get("rhbuild"))
    disconnect_secs = int(config.get("downstream_disconnect_secs", 180))
    rapid_interval = int(config.get("rapid_snap_interval", 20))
    rapid_count = int(config.get("rapid_snap_count", 5))

    clients_a = site_a.get_ceph_objects("client")
    clients_b = site_b.get_ceph_objects("client")
    clients_c = site_c.get_ceph_objects("client")
    mirrors_a = site_a.get_ceph_objects("cephfs-mirror")
    mirrors_b = site_b.get_ceph_objects("cephfs-mirror")

    fs_name = "cephfs"
    mount_a = mount_b = mount_c = None
    mirror_path = None
    peer_uuid_ab = None
    iptables_blocked = False

    try:
        if not clients_a or not clients_b or not clients_c:
            log.error("Need at least 1 client on ceph1, ceph2, and ceph3")
            return 1
        if not mirrors_a or not mirrors_b:
            log.error("Need cephfs-mirror on Site A (ceph1) and Site B (ceph2)")
            return 1

        client_a, client_b, client_c = clients_a[0], clients_b[0], clients_c[0]

        log.info("Preparing clients on A, B, C")
        fs_util_a.prepare_clients(clients_a, build)
        fs_util_b.prepare_clients(clients_b, build)
        fs_util_c.prepare_clients(clients_c, build)
        fs_util_a.auth_list(clients_a)
        fs_util_b.auth_list(clients_b)
        fs_util_c.auth_list(clients_c)

        for util, client in (
            (fs_util_a, client_a),
            (fs_util_b, client_b),
            (fs_util_c, client_c),
        ):
            if not util.get_fs_info(client, fs_name):
                util.create_fs(client, fs_name)
                util.wait_for_mds_process(client, fs_name)

        # ---- Cascade peer setup: A→B and B→C ----
        log.info("Deploying A→B mirroring")
        mirror_ab.deploy_cephfs_mirroring(
            fs_name, client_a, fs_name, client_b, "mirror_remote_b", "site_b"
        )
        log.info("Deploying B→C mirroring")
        mirror_bc.deploy_cephfs_mirroring(
            fs_name, client_b, fs_name, client_c, "mirror_remote_c", "site_c"
        )

        rand = "".join(
            random.choice(string.ascii_lowercase + string.digits) for _ in range(8)
        )
        # Trailing slash kept for mirror CLI path; host paths go through _join_fs_path.
        mirror_path = "/cascade_%s/" % rand
        mount_a = "/mnt/cephfs_a_%s" % rand
        mount_b = "/mnt/cephfs_b_%s" % rand
        mount_c = "/mnt/cephfs_c_%s" % rand

        log.info("Mounting %s on A, B, C and creating mirror path", mirror_path)
        fs_util_a.fuse_mount(
            [client_a], mount_a, extra_params=" --client_fs %s" % fs_name
        )
        fs_util_b.fuse_mount(
            [client_b], mount_b, extra_params=" --client_fs %s" % fs_name
        )
        fs_util_c.fuse_mount(
            [client_c], mount_c, extra_params=" --client_fs %s" % fs_name
        )
        for client, mount in (
            (client_a, mount_a),
            (client_b, mount_b),
            (client_c, mount_c),
        ):
            client.exec_command(
                sudo=True, cmd="mkdir -p %s" % _join_fs_path(mount, mirror_path)
            )

        mirror_ab.add_path_for_mirroring(client_a, fs_name, mirror_path)
        mirror_bc.add_path_for_mirroring(client_b, fs_name, mirror_path)
        _upload_md5([client_a, client_b, client_c])

        ids_ab = _mirror_ids(mirror_ab, mirrors_a, client_a, fs_name)
        ids_bc = _mirror_ids(mirror_bc, mirrors_b, client_b, fs_name)
        peer_uuid_ab = ids_ab[3]

        def snap_and_wait_both_hops(snap_name, payload_label):
            _write_payload(client_a, mount_a, mirror_path, payload_label)
            _create_snap(client_a, mount_a, mirror_path, snap_name)
            log.info("Waiting A→B sync for %s", snap_name)
            _wait_snap_synced(mirror_ab, mirrors_a, fs_name, snap_name, ids_ab)
            _wait_snap_on_mount(client_b, mount_b, mirror_path, snap_name)
            log.info("Waiting B→C sync for %s", snap_name)
            _wait_snap_synced(mirror_bc, mirrors_b, fs_name, snap_name, ids_bc)
            _wait_snap_on_mount(client_c, mount_c, mirror_path, snap_name)

        # ==================== Phase A — basic pipeline ====================
        log.info("=" * 60)
        log.info("Phase A — basic pipeline S_1, S_2, S_3")
        log.info("=" * 60)
        for i in (1, 2, 3):
            snap_and_wait_both_hops("S_%s" % i, "phase_a_%s" % i)

        _verify_checksum(mirror_ab, client_b, client_a, mount_a, mirror_path, fs_name)
        _verify_checksum(mirror_ab, client_c, client_a, mount_a, mirror_path, fs_name)
        log.info("Phase A passed")

        # ==================== Phase B — rapid ingestion ====================
        log.info("=" * 60)
        log.info("Phase B — rapid snaps every %ss x %s", rapid_interval, rapid_count)
        log.info("=" * 60)
        rapid_snaps = []
        for i in range(1, rapid_count + 1):
            snap = "S_rapid_%s" % i
            rapid_snaps.append(snap)
            _write_payload(client_a, mount_a, mirror_path, "phase_b_%s" % i)
            _create_snap(client_a, mount_a, mirror_path, snap)
            log.info("Created %s; sleeping %ss before next", snap, rapid_interval)
            if i < rapid_count:
                time.sleep(rapid_interval)

        # validate_snapshot_sync_status matches last_synced_snap only. After a
        # rapid burst the daemon may already be past earlier snaps, so wait for
        # the newest snap via asok and confirm every snap name on the mounts.
        latest_rapid = rapid_snaps[-1]
        log.info("Draining A→B until last_synced=%s", latest_rapid)
        status_b = mirror_ab.get_fs_mirror_peer_status_using_asok(
            mirrors_a, client_a, fs_name
        )
        log.info("Site A peer status during rapid drain: %s", status_b)
        _wait_snap_synced(mirror_ab, mirrors_a, fs_name, latest_rapid, ids_ab)
        for snap in rapid_snaps:
            _wait_snap_on_mount(client_b, mount_b, mirror_path, snap)

        log.info("Draining B→C until last_synced=%s", latest_rapid)
        status_b = mirror_bc.get_fs_mirror_peer_status_using_asok(
            mirrors_b, client_b, fs_name
        )
        log.info("Site B peer status during rapid drain: %s", status_b)
        _wait_snap_synced(mirror_bc, mirrors_b, fs_name, latest_rapid, ids_bc)
        for snap in rapid_snaps:
            _wait_snap_on_mount(client_c, mount_c, mirror_path, snap)

        _verify_checksum(mirror_ab, client_c, client_a, mount_a, mirror_path, fs_name)
        log.info("Phase B passed — rapid snaps present on B and C")

        # ==================== Phase C — downstream disconnect ====================
        log.info("=" * 60)
        log.info("Phase C — block B→C for %ss while A→B continues", disconnect_secs)
        log.info("=" * 60)
        mon_ips_c = fs_util_c.get_mon_node_ips()
        _block_site_c_from_b(mirrors_b[0], mon_ips_c)
        iptables_blocked = True

        disconnect_snaps = []
        deadline = time.time() + disconnect_secs
        idx = 0
        while time.time() < deadline:
            idx += 1
            snap = "S_disc_%s" % idx
            disconnect_snaps.append(snap)
            _write_payload(client_a, mount_a, mirror_path, "phase_c_%s" % idx)
            _create_snap(client_a, mount_a, mirror_path, snap)
            _wait_snap_synced(mirror_ab, mirrors_a, fs_name, snap, ids_ab)
            _wait_snap_on_mount(client_b, mount_b, mirror_path, snap)
            # B→C must NOT complete while blocked; brief poll then continue
            time.sleep(min(30, max(5, disconnect_secs // 6)))

        _unblock_site_c_from_b(mirrors_b[0])
        iptables_blocked = False
        # Refresh B→C ids in case peer status churned during outage
        ids_bc = _mirror_ids(mirror_bc, mirrors_b, client_b, fs_name)

        if not disconnect_snaps:
            raise CommandFailed("Phase C created no snapshots during disconnect window")
        latest_disc = disconnect_snaps[-1]
        log.info(
            "Post-restore B→C catch-up until last_synced=%s (%s snaps queued)",
            latest_disc,
            len(disconnect_snaps),
        )
        _wait_snap_synced(mirror_bc, mirrors_b, fs_name, latest_disc, ids_bc)
        for snap in disconnect_snaps:
            _wait_snap_on_mount(client_c, mount_c, mirror_path, snap)

        _verify_checksum(mirror_ab, client_c, client_a, mount_a, mirror_path, fs_name)
        log.info(
            "Phase C passed — C caught up without re-bootstrap (%s snaps)",
            len(disconnect_snaps),
        )

        # ==================== Phase D — dual-role restart on B ====================
        log.info("=" * 60)
        log.info("Phase D — restart cephfs-mirror on Site B during dual sync")
        log.info("=" * 60)
        _write_payload(client_a, mount_a, mirror_path, "phase_d_pre")
        _create_snap(client_a, mount_a, mirror_path, "S_d_pre")
        # Kick A→B; do not wait for full B→C before restart
        _wait_snap_synced(mirror_ab, mirrors_a, fs_name, "S_d_pre", ids_ab)

        _restart_mirror_daemon(client_b, mirrors_b, site_b)
        ids_bc = _mirror_ids(mirror_bc, mirrors_b, client_b, fs_name)

        _write_payload(client_a, mount_a, mirror_path, "phase_d_post")
        _create_snap(client_a, mount_a, mirror_path, "S_d_post")
        for snap in ("S_d_pre", "S_d_post"):
            _wait_snap_synced(mirror_ab, mirrors_a, fs_name, snap, ids_ab)
            _wait_snap_on_mount(client_b, mount_b, mirror_path, snap)
            _wait_snap_synced(mirror_bc, mirrors_b, fs_name, snap, ids_bc)
            _wait_snap_on_mount(client_c, mount_c, mirror_path, snap)

        _verify_checksum(mirror_ab, client_c, client_a, mount_a, mirror_path, fs_name)
        log.info("Phase D passed — B recovered incoming and outgoing sync")

        # ==================== Phase E — failover: peer_remove A ====================
        log.info("=" * 60)
        log.info("Phase E — peer_remove A→B; B becomes origin for B→C")
        log.info("=" * 60)
        if not mirror_ab.remove_snapshot_mirror_peer(client_a, fs_name, peer_uuid_ab):
            raise CommandFailed("Failed to peer_remove A→B (uuid=%s)" % peer_uuid_ab)
        peer_uuid_ab = None

        for i in (1, 2):
            snap = "S_failover_%s" % i
            _write_payload(client_b, mount_b, mirror_path, "phase_e_%s" % i)
            _create_snap(client_b, mount_b, mirror_path, snap)
            _wait_snap_synced(mirror_bc, mirrors_b, fs_name, snap, ids_bc)
            _wait_snap_on_mount(client_c, mount_c, mirror_path, snap)

        _verify_checksum(mirror_bc, client_c, client_b, mount_b, mirror_path, fs_name)
        log.info("Phase E passed — B→C continues after A peer_remove")

        log.info("TC-CS-001 cascading setup: ALL PHASES PASSED")
        return 0

    except Exception as e:
        log.error("Cascading setup test failed: %s\n%s", e, traceback.format_exc())
        return 1

    finally:
        try:
            if iptables_blocked and mirrors_b:
                _unblock_site_c_from_b(mirrors_b[0])
        except Exception as e:
            log.warning("iptables cleanup failed: %s", e)

        for client, mount in (
            (clients_a[0] if clients_a else None, mount_a),
            (clients_b[0] if clients_b else None, mount_b),
            (clients_c[0] if clients_c else None, mount_c),
        ):
            if not client or not mount:
                continue
            try:
                client.exec_command(sudo=True, cmd="umount %s" % mount, check_ec=False)
                client.exec_command(sudo=True, cmd="rm -rf %s" % mount, check_ec=False)
            except Exception as e:
                log.warning("Mount cleanup failed on %s: %s", mount, e)

        try:
            if mirror_path and clients_a and clients_b:
                mirror_ab.remove_path_from_mirroring(clients_a[0], fs_name, mirror_path)
                mirror_bc.remove_path_from_mirroring(clients_b[0], fs_name, mirror_path)
        except Exception as e:
            log.warning("Path remove cleanup failed: %s", e)

        try:
            if peer_uuid_ab and clients_a:
                mirror_ab.remove_snapshot_mirror_peer(
                    clients_a[0], fs_name, peer_uuid_ab
                )
        except Exception as e:
            log.warning("A→B peer cleanup failed: %s", e)

        try:
            if clients_b:
                peer_bc = mirror_bc.get_peer_uuid_by_name(clients_b[0], fs_name)
                if peer_bc:
                    mirror_bc.remove_snapshot_mirror_peer(
                        clients_b[0], fs_name, peer_bc
                    )
        except Exception as e:
            log.warning("B→C peer cleanup failed: %s", e)

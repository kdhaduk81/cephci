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
from tests.cephadm.cephadm_agent.helpers import ensure_packet_filter_cli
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
    """Drop traffic between Site B mirror node and Site C mons (iptables).

    RHEL 10 images often ship without iptables; install/resolve via
    ensure_packet_filter_cli (iptables or iptables-nft).
    """
    iptables = ensure_packet_filter_cli(mirror_node)
    log.info(
        "[Site B] Blocking hop B→C: %s DROP to/from Site C mon IPs %s "
        "on Site B mirror node (A→B must stay up)",
        iptables,
        mon_ips,
    )
    for ip in mon_ips:
        mirror_node.exec_command(
            sudo=True, cmd="%s -A OUTPUT -d %s -j DROP" % (iptables, ip)
        )
        mirror_node.exec_command(
            sudo=True, cmd="%s -A INPUT -s %s -j DROP" % (iptables, ip)
        )


def _unblock_site_c_from_b(mirror_node):
    iptables = ensure_packet_filter_cli(mirror_node)
    log.info(
        "[Site B] Restoring hop B→C: flushing rules via %s on Site B mirror node",
        iptables,
    )
    mirror_node.exec_command(sudo=True, cmd="%s -F" % iptables, check_ec=False)


def _restart_mirror_daemon(client, mirror_nodes, ceph_cluster, site_label="Site B"):
    """Restart cephfs-mirror via orch and wait until the daemon is running."""
    log.info(
        "[%s] Restarting cephfs-mirror daemon (dual-role hop A→B inbound / B→C outbound)",
        site_label,
    )
    client.exec_command(sudo=True, cmd="ceph orch restart cephfs-mirror")
    CephfsMirroringUtils.wait_for_daemon_running(
        client, mirror_nodes, ceph_cluster=ceph_cluster
    )
    log.info("[%s] cephfs-mirror daemon is running again", site_label)


def _join_fs_path(*parts):
    """Join mount/fs path segments without introducing double slashes."""
    if not parts:
        return "/"
    joined = "/" + "/".join(str(p).strip("/") for p in parts if p is not None)
    return joined.rstrip("/") or "/"


def _create_snap(client, mount_dir, mirror_path, snap_name, site_label="Site A"):
    snap_dir = _join_fs_path(mount_dir, mirror_path, ".snap", snap_name)
    log.info("[%s] Creating snapshot %s under %s", site_label, snap_name, snap_dir)
    client.exec_command(sudo=True, cmd="mkdir %s" % snap_dir)


def _write_payload(client, mount_dir, mirror_path, label, site_label="Site A"):
    """Write a small unique payload so each snap has a delta.

    Prefer plain dd/touch over smallfile — fuse mounts often trip smallfile's
    starting-gate timeout ("only 0 threads reached starting gate within 3 sec").
    """
    top = _join_fs_path(mount_dir, mirror_path, label)
    log.info("[%s] Writing payload under %s (label=%s)", site_label, top, label)
    client.exec_command(sudo=True, cmd="mkdir -p %s" % top)
    client.exec_command(
        sudo=True,
        cmd=(
            "for i in $(seq 1 5); do "
            "dd if=/dev/urandom of=%s/file_$i bs=4K count=1 status=none; "
            "done" % top
        ),
    )


def _mirror_ids(utils, mirror_nodes, client, fs_name, hop_label=""):
    """Collect fsid / asok / filesystem_id / peer_uuid for sync waits."""
    log.info("[%s] Collecting mirror daemon ids (fsid/asok/peer_uuid)", hop_label)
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
    log.info(
        "[%s] fsid=%s filesystem_id=%s peer_uuid=%s",
        hop_label,
        fsid,
        filesystem_id,
        peer_uuid,
    )
    return fsid, asok_files, filesystem_id, peer_uuid


def _wait_snap_synced(utils, mirror_nodes, fs_name, snap_name, ids, hop_label=""):
    """Wait until source-site asok reports last_synced_snap == snap_name."""
    log.info(
        "[%s] Validating asok last_synced_snap == %s on source of this hop",
        hop_label,
        snap_name,
    )
    fsid, asok_files, filesystem_id, peer_uuid = ids
    result = utils.validate_snapshot_sync_status(
        mirror_nodes,
        fs_name,
        snap_name,
        fsid,
        asok_files,
        filesystem_id,
        peer_uuid,
    )
    log.info(
        "[%s] asok sync OK for %s (duration=%s, snaps_synced=%s)",
        hop_label,
        snap_name,
        result.get("sync_duration"),
        result.get("snaps_synced"),
    )
    return result


def _verify_checksum(
    utils,
    target_client,
    source_client,
    source_mount,
    path,
    target_fs,
    source_site="Site A",
    target_site="Site B",
):
    log.info(
        "[%s → %s] Validating md5 checksum of path %s (source mount %s)",
        source_site,
        target_site,
        path,
        source_mount,
    )
    ok, msg = utils.list_and_verify_remote_snapshots_and_data_checksum(
        target_client,
        "client.admin",
        path,
        source_client,
        source_mount,
        target_fs,
    )
    if not ok:
        raise CommandFailed(
            "[%s → %s] Checksum mismatch for %s: %s"
            % (source_site, target_site, path, msg)
        )
    log.info("[%s → %s] Checksum OK: %s", source_site, target_site, msg)


@retry(CommandFailed, tries=20, delay=30, backoff=1)
def _wait_snap_on_mount(client, mount_dir, mirror_path, snap_name, site_label="Site B"):
    """Poll .snap listing on a mounted path until snap_name appears."""
    snap_root = _join_fs_path(mount_dir, mirror_path, ".snap")
    log.info(
        "[%s] Validating snapshot %s is present under %s",
        site_label,
        snap_name,
        snap_root,
    )
    out, _ = client.exec_command(sudo=True, cmd="ls %s" % snap_root)
    snaps = out.strip().split()
    log.info("[%s] Snapshots currently listed: %s", site_label, snaps)
    if snap_name not in snaps:
        raise CommandFailed(
            "[%s] Snapshot %s not yet on mount %s" % (site_label, snap_name, snap_root)
        )
    log.info("[%s] Snapshot %s confirmed on mount", site_label, snap_name)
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

        log.info(
            "Topology: Site A=ceph1 (origin), Site B=ceph2 (dual-role), "
            "Site C=ceph3 (sink)"
        )
        log.info("[Site A/B/C] Preparing clients and auth")
        fs_util_a.prepare_clients(clients_a, build)
        fs_util_b.prepare_clients(clients_b, build)
        fs_util_c.prepare_clients(clients_c, build)
        fs_util_a.auth_list(clients_a)
        fs_util_b.auth_list(clients_b)
        fs_util_c.auth_list(clients_c)

        for site_label, util, client in (
            ("Site A", fs_util_a, client_a),
            ("Site B", fs_util_b, client_b),
            ("Site C", fs_util_c, client_c),
        ):
            if not util.get_fs_info(client, fs_name):
                log.info("[%s] Creating filesystem %s", site_label, fs_name)
                util.create_fs(client, fs_name)
                util.wait_for_mds_process(client, fs_name)

        # ---- Cascade peer setup: A→B and B→C ----
        log.info("[Hop A→B] Deploying peer: Site A source → Site B target")
        mirror_ab.deploy_cephfs_mirroring(
            fs_name, client_a, fs_name, client_b, "mirror_remote_b", "site_b"
        )
        log.info("[Hop B→C] Deploying peer: Site B source → Site C target")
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

        log.info(
            "[Site A/B/C] Fuse-mounting fs=%s path=%s mounts A=%s B=%s C=%s",
            fs_name,
            mirror_path,
            mount_a,
            mount_b,
            mount_c,
        )
        fs_util_a.fuse_mount(
            [client_a], mount_a, extra_params=" --client_fs %s" % fs_name
        )
        fs_util_b.fuse_mount(
            [client_b], mount_b, extra_params=" --client_fs %s" % fs_name
        )
        fs_util_c.fuse_mount(
            [client_c], mount_c, extra_params=" --client_fs %s" % fs_name
        )
        for site_label, client, mount in (
            ("Site A", client_a, mount_a),
            ("Site B", client_b, mount_b),
            ("Site C", client_c, mount_c),
        ):
            path_on_host = _join_fs_path(mount, mirror_path)
            log.info("[%s] Creating mirror directory %s", site_label, path_on_host)
            client.exec_command(sudo=True, cmd="mkdir -p %s" % path_on_host)

        log.info("[Hop A→B] Adding mirrored path %s on Site A", mirror_path)
        mirror_ab.add_path_for_mirroring(client_a, fs_name, mirror_path)
        log.info("[Hop B→C] Adding mirrored path %s on Site B", mirror_path)
        mirror_bc.add_path_for_mirroring(client_b, fs_name, mirror_path)
        log.info("[Site A/B/C] Uploading md5sum helper")
        _upload_md5([client_a, client_b, client_c])

        ids_ab = _mirror_ids(
            mirror_ab, mirrors_a, client_a, fs_name, hop_label="Hop A→B"
        )
        ids_bc = _mirror_ids(
            mirror_bc, mirrors_b, client_b, fs_name, hop_label="Hop B→C"
        )
        peer_uuid_ab = ids_ab[3]

        def snap_and_wait_both_hops(snap_name, payload_label):
            log.info(
                "----- Snap %s: write on Site A, then validate A→B and B→C -----",
                snap_name,
            )
            _write_payload(
                client_a, mount_a, mirror_path, payload_label, site_label="Site A"
            )
            _create_snap(client_a, mount_a, mirror_path, snap_name, site_label="Site A")
            _wait_snap_synced(
                mirror_ab,
                mirrors_a,
                fs_name,
                snap_name,
                ids_ab,
                hop_label="Hop A→B",
            )
            _wait_snap_on_mount(
                client_b, mount_b, mirror_path, snap_name, site_label="Site B"
            )
            _wait_snap_synced(
                mirror_bc,
                mirrors_b,
                fs_name,
                snap_name,
                ids_bc,
                hop_label="Hop B→C",
            )
            _wait_snap_on_mount(
                client_c, mount_c, mirror_path, snap_name, site_label="Site C"
            )
            log.info(
                "Snap %s validated end-to-end: Site A → Site B → Site C", snap_name
            )

        # ==================== Phase A — basic pipeline ====================
        log.info("=" * 60)
        log.info(
            "Phase A — basic pipeline on Sites A→B→C "
            "(create S_1..S_3 on Site A only)"
        )
        log.info("=" * 60)
        for i in (1, 2, 3):
            snap_and_wait_both_hops("S_%s" % i, "phase_a_%s" % i)

        _verify_checksum(
            mirror_ab,
            client_b,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site B",
        )
        _verify_checksum(
            mirror_ab,
            client_c,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site C",
        )
        log.info("Phase A PASSED — checksums Site A↔B and Site A↔C OK")

        # ==================== Phase B — rapid ingestion ====================
        log.info("=" * 60)
        log.info(
            "Phase B — rapid snaps on Site A every %ss x %s "
            "(validate drain on Site B then Site C)",
            rapid_interval,
            rapid_count,
        )
        log.info("=" * 60)
        rapid_snaps = []
        for i in range(1, rapid_count + 1):
            snap = "S_rapid_%s" % i
            rapid_snaps.append(snap)
            _write_payload(
                client_a,
                mount_a,
                mirror_path,
                "phase_b_%s" % i,
                site_label="Site A",
            )
            _create_snap(client_a, mount_a, mirror_path, snap, site_label="Site A")
            log.info(
                "[Site A] Created rapid snap %s; sleeping %ss before next",
                snap,
                rapid_interval,
            )
            if i < rapid_count:
                time.sleep(rapid_interval)

        # validate_snapshot_sync_status matches last_synced_snap only. After a
        # rapid burst the daemon may already be past earlier snaps, so wait for
        # the newest snap via asok and confirm every snap name on the mounts.
        latest_rapid = rapid_snaps[-1]
        log.info(
            "[Hop A→B] Drain: wait Site A asok last_synced=%s, then list snaps on Site B",
            latest_rapid,
        )
        status_ab = mirror_ab.get_fs_mirror_peer_status_using_asok(
            mirrors_a, client_a, fs_name
        )
        log.info("[Hop A→B] Site A peer status during rapid drain: %s", status_ab)
        _wait_snap_synced(
            mirror_ab,
            mirrors_a,
            fs_name,
            latest_rapid,
            ids_ab,
            hop_label="Hop A→B",
        )
        for snap in rapid_snaps:
            _wait_snap_on_mount(
                client_b, mount_b, mirror_path, snap, site_label="Site B"
            )

        log.info(
            "[Hop B→C] Drain: wait Site B asok last_synced=%s, then list snaps on Site C",
            latest_rapid,
        )
        status_bc = mirror_bc.get_fs_mirror_peer_status_using_asok(
            mirrors_b, client_b, fs_name
        )
        log.info("[Hop B→C] Site B peer status during rapid drain: %s", status_bc)
        _wait_snap_synced(
            mirror_bc,
            mirrors_b,
            fs_name,
            latest_rapid,
            ids_bc,
            hop_label="Hop B→C",
        )
        for snap in rapid_snaps:
            _wait_snap_on_mount(
                client_c, mount_c, mirror_path, snap, site_label="Site C"
            )

        _verify_checksum(
            mirror_ab,
            client_c,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site C",
        )
        log.info(
            "Phase B PASSED — rapid snaps present on Site B and Site C; "
            "checksum Site A↔C OK"
        )

        # ==================== Phase C — downstream disconnect ====================
        log.info("=" * 60)
        log.info(
            "Phase C — block hop B→C for %ss on Site B while hop A→B continues",
            disconnect_secs,
        )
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
            log.info(
                "[Site A] Disconnect-window snap %s (A→B must sync; B→C blocked)",
                snap,
            )
            _write_payload(
                client_a,
                mount_a,
                mirror_path,
                "phase_c_%s" % idx,
                site_label="Site A",
            )
            _create_snap(client_a, mount_a, mirror_path, snap, site_label="Site A")
            _wait_snap_synced(
                mirror_ab,
                mirrors_a,
                fs_name,
                snap,
                ids_ab,
                hop_label="Hop A→B",
            )
            _wait_snap_on_mount(
                client_b, mount_b, mirror_path, snap, site_label="Site B"
            )
            # B→C must NOT complete while blocked; brief poll then continue
            time.sleep(min(30, max(5, disconnect_secs // 6)))

        _unblock_site_c_from_b(mirrors_b[0])
        iptables_blocked = False
        # Refresh B→C ids in case peer status churned during outage
        ids_bc = _mirror_ids(
            mirror_bc, mirrors_b, client_b, fs_name, hop_label="Hop B→C"
        )

        if not disconnect_snaps:
            raise CommandFailed(
                "[Phase C] No snapshots created on Site A during disconnect window"
            )
        latest_disc = disconnect_snaps[-1]
        log.info(
            "[Hop B→C] Post-restore catch-up on Site C: wait last_synced=%s "
            "(%s snaps queued while B→C was blocked)",
            latest_disc,
            len(disconnect_snaps),
        )
        _wait_snap_synced(
            mirror_bc,
            mirrors_b,
            fs_name,
            latest_disc,
            ids_bc,
            hop_label="Hop B→C",
        )
        for snap in disconnect_snaps:
            _wait_snap_on_mount(
                client_c, mount_c, mirror_path, snap, site_label="Site C"
            )

        _verify_checksum(
            mirror_ab,
            client_c,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site C",
        )
        log.info(
            "Phase C PASSED — Site C caught up without re-bootstrap (%s snaps); "
            "checksum Site A↔C OK",
            len(disconnect_snaps),
        )

        # ==================== Phase D — dual-role restart on B ====================
        log.info("=" * 60)
        log.info(
            "Phase D — restart cephfs-mirror on Site B while hops A→B and B→C are active"
        )
        log.info("=" * 60)
        _write_payload(
            client_a, mount_a, mirror_path, "phase_d_pre", site_label="Site A"
        )
        _create_snap(client_a, mount_a, mirror_path, "S_d_pre", site_label="Site A")
        # Kick A→B; do not wait for full B→C before restart
        _wait_snap_synced(
            mirror_ab,
            mirrors_a,
            fs_name,
            "S_d_pre",
            ids_ab,
            hop_label="Hop A→B",
        )

        _restart_mirror_daemon(client_b, mirrors_b, site_b, site_label="Site B")
        ids_bc = _mirror_ids(
            mirror_bc, mirrors_b, client_b, fs_name, hop_label="Hop B→C"
        )

        _write_payload(
            client_a, mount_a, mirror_path, "phase_d_post", site_label="Site A"
        )
        _create_snap(client_a, mount_a, mirror_path, "S_d_post", site_label="Site A")
        for snap in ("S_d_pre", "S_d_post"):
            log.info("[Phase D] Validating snap %s after Site B daemon restart", snap)
            _wait_snap_synced(
                mirror_ab,
                mirrors_a,
                fs_name,
                snap,
                ids_ab,
                hop_label="Hop A→B",
            )
            _wait_snap_on_mount(
                client_b, mount_b, mirror_path, snap, site_label="Site B"
            )
            _wait_snap_synced(
                mirror_bc,
                mirrors_b,
                fs_name,
                snap,
                ids_bc,
                hop_label="Hop B→C",
            )
            _wait_snap_on_mount(
                client_c, mount_c, mirror_path, snap, site_label="Site C"
            )

        _verify_checksum(
            mirror_ab,
            client_c,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site C",
        )
        log.info(
            "Phase D PASSED — Site B recovered inbound A→B and outbound B→C; "
            "checksum Site A↔C OK"
        )

        # ==================== Phase E — failover: peer_remove A ====================
        log.info("=" * 60)
        log.info(
            "Phase E — peer_remove hop A→B on Site A; Site B becomes origin for B→C"
        )
        log.info("=" * 60)
        log.info(
            "[Hop A→B] Removing peer uuid=%s on Site A (Site B becomes new origin)",
            peer_uuid_ab,
        )
        if not mirror_ab.remove_snapshot_mirror_peer(client_a, fs_name, peer_uuid_ab):
            raise CommandFailed(
                "[Hop A→B] Failed to peer_remove on Site A (uuid=%s)" % peer_uuid_ab
            )
        peer_uuid_ab = None
        log.info("[Hop A→B] Peer removed; validating Site B → Site C only")

        for i in (1, 2):
            snap = "S_failover_%s" % i
            log.info(
                "[Site B] Failover snap %s (new origin); validate hop B→C to Site C",
                snap,
            )
            _write_payload(
                client_b, mount_b, mirror_path, "phase_e_%s" % i, site_label="Site B"
            )
            _create_snap(client_b, mount_b, mirror_path, snap, site_label="Site B")
            _wait_snap_synced(
                mirror_bc,
                mirrors_b,
                fs_name,
                snap,
                ids_bc,
                hop_label="Hop B→C",
            )
            _wait_snap_on_mount(
                client_c, mount_c, mirror_path, snap, site_label="Site C"
            )

        _verify_checksum(
            mirror_bc,
            client_c,
            client_b,
            mount_b,
            mirror_path,
            fs_name,
            source_site="Site B",
            target_site="Site C",
        )
        log.info(
            "Phase E PASSED — Site B→Site C continues after A peer_remove; "
            "checksum Site B↔C OK"
        )

        log.info(
            "TC-CS-001 cascading setup ALL PHASES PASSED "
            "(Sites A=ceph1, B=ceph2, C=ceph3)"
        )
        return 0

    except Exception as e:
        log.error("Cascading setup test failed: %s\n%s", e, traceback.format_exc())
        return 1

    finally:
        log.info("[Cleanup] Starting cascading setup teardown on Sites A/B/C")
        try:
            if iptables_blocked and mirrors_b:
                _unblock_site_c_from_b(mirrors_b[0])
        except Exception as e:
            log.warning("[Site B] iptables cleanup failed: %s", e)

        for site_label, client, mount in (
            ("Site A", clients_a[0] if clients_a else None, mount_a),
            ("Site B", clients_b[0] if clients_b else None, mount_b),
            ("Site C", clients_c[0] if clients_c else None, mount_c),
        ):
            if not client or not mount:
                continue
            try:
                log.info("[%s] Unmounting %s", site_label, mount)
                client.exec_command(sudo=True, cmd="umount %s" % mount, check_ec=False)
                client.exec_command(sudo=True, cmd="rm -rf %s" % mount, check_ec=False)
            except Exception as e:
                log.warning("[%s] Mount cleanup failed on %s: %s", site_label, mount, e)

        try:
            if mirror_path and clients_a and clients_b:
                log.info("[Hop A→B] Removing mirrored path %s on Site A", mirror_path)
                mirror_ab.remove_path_from_mirroring(clients_a[0], fs_name, mirror_path)
                log.info("[Hop B→C] Removing mirrored path %s on Site B", mirror_path)
                mirror_bc.remove_path_from_mirroring(clients_b[0], fs_name, mirror_path)
        except Exception as e:
            log.warning("[Cleanup] Path remove failed: %s", e)

        try:
            if peer_uuid_ab and clients_a:
                log.info("[Hop A→B] Removing leftover peer uuid=%s", peer_uuid_ab)
                mirror_ab.remove_snapshot_mirror_peer(
                    clients_a[0], fs_name, peer_uuid_ab
                )
        except Exception as e:
            log.warning("[Hop A→B] Peer cleanup failed: %s", e)

        try:
            if clients_b:
                peer_bc = mirror_bc.get_peer_uuid_by_name(clients_b[0], fs_name)
                if peer_bc:
                    log.info("[Hop B→C] Removing peer uuid=%s on Site B", peer_bc)
                    mirror_bc.remove_snapshot_mirror_peer(
                        clients_b[0], fs_name, peer_bc
                    )
        except Exception as e:
            log.warning("[Hop B→C] Peer cleanup failed: %s", e)

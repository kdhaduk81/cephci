"""
TC-CP-004 / CEPH-83633200 — Multi-daemon directory work rebalancing.

IBMCEPH-18307 / tracker #79010

Deploy 3 cephfs-mirror daemons with many mirrored paths, confirm roughly even
assignment, stop one daemon and verify redistribution, restart it and confirm
it reassumes a share, then SHA256-verify a path that moved during the cycle.
"""

import json
import random
import string
import time
import traceback

from ceph.ceph import CommandFailed
from tests.cephfs.cephfs_mirroring.cephfs_mirroring_utils import (
    CephfsMirroringUtils,
    wait_for_idle,
)
from tests.cephfs.cephfs_utilsV1 import FsUtils
from utility.log import Log

log = Log(__name__)

DEFAULT_PATH_COUNT = 30
DEFAULT_REBALANCE_WAIT = 310
# Consistent hashing is rarely exact; allow ±5 around path_count/3.
BALANCE_SLACK = 5
# Seconds to wait for a specific restarted daemon's container.
DAEMON_START_TIMEOUT = 300
# Seconds to wait for target marker to appear after sync.
TARGET_MARKER_TIMEOUT = 120


def _rand_suffix(length=6):
    return "".join(
        random.choice(string.ascii_lowercase + string.digits) for _ in range(length)
    )


def _sha256(client, path):
    out, _ = client.exec_command(sudo=True, cmd="sha256sum '%s'" % path)
    return out.strip().split()[0]


def _list_mirror_daemons(client):
    """Return list of {daemon_name, hostname} for cephfs-mirror from orch ps."""
    out, _ = client.exec_command(
        sudo=True, cmd="ceph orch ps --daemon_type cephfs-mirror -f json"
    )
    data = json.loads(out or "[]")
    daemons = []
    for entry in data:
        name = entry.get("daemon_name")
        host = entry.get("hostname")
        if name and host:
            daemons.append({"daemon_name": name, "hostname": host})
    return daemons


def _normalize_path(path):
    return (path or "").rstrip("/")


def _collect_daemon_paths(
    fs_mirroring_utils,
    mirror_nodes_by_host,
    fsid,
    asok_files,
    fs_name,
    expected_paths,
):
    """
    Map hostname -> set of this test's mirrored paths from perf dump.

    Only paths in ``expected_paths`` are returned so leftover suite labels
    from prior HA tests do not pollute the assignment view.
    """
    expected = {_normalize_path(p) for p in expected_paths}
    assignment = {}
    for hostname, asok_info in asok_files.items():
        node = mirror_nodes_by_host.get(hostname) or asok_info[0]
        counters = fs_mirroring_utils.get_directory_counters(
            [node],
            fsid,
            {hostname: asok_info},
            fs_name=fs_name,
        )
        paths = {
            _normalize_path(e.get("labels", {}).get("directory"))
            for e in counters
            if e.get("labels", {}).get("directory")
        }
        assignment[hostname] = {p for p in paths if p in expected}
    return assignment


def _assignment_stats(assignment):
    counts = {host: len(paths) for host, paths in assignment.items()}
    union = set()
    overlap = set()
    for paths in assignment.values():
        overlap |= union.intersection(paths)
        union |= paths
    return counts, union, overlap


def _wait_for_path_assignment(
    fs_mirroring_utils,
    mirror_nodes_by_host,
    fsid,
    get_asok_files,
    fs_name,
    expected_paths,
    active_hosts,
    timeout,
    require_all_hosts=True,
    min_per_host=1,
):
    """
    Poll until expected paths are partitioned across ``active_hosts``.

    ``get_asok_files`` is a callable so callers can refresh sockets after
    daemon stop/start.
    """
    expected = {_normalize_path(p) for p in expected_paths}
    active = set(active_hosts)
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        asok_files = get_asok_files()
        last = _collect_daemon_paths(
            fs_mirroring_utils,
            mirror_nodes_by_host,
            fsid,
            asok_files,
            fs_name,
            expected,
        )
        # Ignore stopped hosts that still appear briefly in asok discovery.
        filtered = {h: last.get(h, set()) for h in active}
        counts, union, overlap = _assignment_stats(filtered)
        missing = expected - union
        log.info(
            "Assignment poll active=%s counts=%s missing=%d overlap=%s",
            sorted(active),
            counts,
            len(missing),
            overlap or "{}",
        )
        hosts_ok = True
        if require_all_hosts:
            hosts_ok = all(counts.get(h, 0) >= min_per_host for h in active)
        if not missing and not overlap and hosts_ok:
            return filtered
        time.sleep(15)
    counts, union, overlap = _assignment_stats({h: last.get(h, set()) for h in active})
    raise CommandFailed(
        "Path assignment did not stabilize within %ds for hosts %s "
        "(counts=%s missing=%s overlap=%s)"
        % (
            timeout,
            sorted(active),
            counts,
            sorted(expected - union),
            sorted(overlap),
        )
    )


def _assert_roughly_balanced(assignment, path_count, slack=BALANCE_SLACK):
    ideal = path_count // max(len(assignment), 1)
    low = max(1, ideal - slack)
    high = ideal + slack
    for host, paths in assignment.items():
        n = len(paths)
        if n < low or n > high:
            raise AssertionError(
                "Daemon %s has %d paths; expected roughly %d (±%d) among %d "
                "paths across %d daemons (range %d-%d). assignment=%s"
                % (
                    host,
                    n,
                    ideal,
                    slack,
                    path_count,
                    len(assignment),
                    low,
                    high,
                    {h: len(p) for h, p in assignment.items()},
                )
            )


def _wait_for_host_mirror_running(mirror_node, hostname, timeout=DAEMON_START_TIMEOUT):
    """Poll podman until cephfs-mirror is running on a specific host."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        out, _ = mirror_node.exec_command(
            sudo=True,
            cmd="podman ps --format '{{.Names}}' --filter name=cephfs-mirror",
            check_ec=False,
        )
        running = bool(out and "cephfs-mirror" in out)
        log.info("Waiting for mirror on %s running=%s", hostname, running)
        if running:
            return
        time.sleep(10)
    raise CommandFailed(
        "cephfs-mirror on %s did not become running within %ds" % (hostname, timeout)
    )


def _resolve_snap_marker(client, snap_root, snap_name, fallback_path):
    """Return marker path under a .snap entry matching snap_name (prefix-safe)."""
    out, _ = client.exec_command(
        sudo=True, cmd="ls -1 '%s'" % snap_root, check_ec=False
    )
    for entry in (out or "").split():
        if snap_name in entry:
            return "%s/%s/rebalance_marker.dat" % (snap_root, entry)
    return fallback_path


def run(ceph_cluster, **kw):
    """
    CEPH-83633200 / TC-CP-004 — multi-daemon directory rebalancing.

    Config knobs (optional):
      path_count: number of mirrored directories (default 30)
      rebalance_wait: seconds to wait for redistribute after stop (default 310)
    """
    config = kw.get("config") or {}
    if CephfsMirroringUtils.skip_if_rhcs_below(config, min_version="10.0"):
        log.info(
            "Skipping: requires RHCS >= 10.0 (rhbuild=%s)",
            config.get("rhbuild"),
        )
        return -1

    path_count = int(config.get("path_count", DEFAULT_PATH_COUNT))
    rebalance_wait = int(config.get("rebalance_wait", DEFAULT_REBALANCE_WAIT))

    ceph_cluster_dict = kw.get("ceph_cluster_dict")
    test_data = kw.get("test_data")
    source_cluster = ceph_cluster_dict.get("ceph1")
    target_cluster = ceph_cluster_dict.get("ceph2")
    fs_util_ceph1 = FsUtils(source_cluster, test_data=test_data)
    fs_util_ceph2 = FsUtils(target_cluster, test_data=test_data)
    fs_mirroring_utils = CephfsMirroringUtils(source_cluster, target_cluster)

    build = config.get("build", config.get("rhbuild"))
    source_clients = source_cluster.get_ceph_objects("client")
    target_clients = target_cluster.get_ceph_objects("client")
    cephfs_mirror_nodes = list(source_cluster.get_ceph_objects("cephfs-mirror") or [])

    source_fs = "cephfs"
    target_fs = "cephfs"
    target_user = "mirror_remote"
    target_site_name = "remote_site"
    suffix = _rand_suffix()
    base_dir_name = "mirror_rebalance_%s" % suffix
    fuse_mount = "/mnt/cephfs_rebalance_%s" % suffix
    base_path = None
    target_fuse_mount = None
    mirrored_paths = []
    scaled_placement = False
    original_placement_hosts = []
    stopped_daemon_name = None
    peer_uuid = None

    try:
        if not source_clients or not target_clients:
            log.error("Need at least 1 client on both ceph1 and ceph2")
            return 1

        src = source_clients[0]
        tgt = target_clients[0]

        fs_util_ceph1.prepare_clients(source_clients, build)
        fs_util_ceph2.prepare_clients(target_clients, build)
        fs_util_ceph1.auth_list(source_clients)
        fs_util_ceph2.auth_list(target_clients)

        # ------------------------------------------------------------------
        # Always pin to exactly 3 cephfs-mirror daemons (closed-world).
        # ------------------------------------------------------------------
        daemons = _list_mirror_daemons(src)
        original_placement_hosts = sorted({d["hostname"] for d in daemons})
        log.info("Existing cephfs-mirror daemons: %s", daemons)

        mirror_hosts = [n.node.hostname for n in cephfs_mirror_nodes]
        mds_hosts = [
            n.node.hostname for n in (source_cluster.get_ceph_objects("mds") or [])
        ]
        placement_hosts = []
        for host in mirror_hosts + mds_hosts:
            if host not in placement_hosts:
                placement_hosts.append(host)
            if len(placement_hosts) >= 3:
                break
        if len(placement_hosts) < 3:
            log.error(
                "Need 3 hosts for cephfs-mirror placement; found %s",
                placement_hosts,
            )
            return 1

        desired_hosts = sorted(placement_hosts[:3])
        current_hosts = sorted({d["hostname"] for d in daemons})
        if current_hosts != desired_hosts or len(daemons) != 3:
            placement = "3 %s" % " ".join(desired_hosts)
            log.info("Pinning cephfs-mirror placement to: %s", placement)
            src.exec_command(
                sudo=True,
                cmd="ceph orch apply cephfs-mirror --placement='%s'" % placement,
            )
            scaled_placement = True
            fs_util_ceph1.validate_services(src, "cephfs-mirror")
            for node in source_cluster.get_ceph_objects("mds") or []:
                if node.node.hostname in desired_hosts:
                    if node not in cephfs_mirror_nodes:
                        cephfs_mirror_nodes.append(node)
            time.sleep(20)
            daemons = _list_mirror_daemons(src)

        if len(daemons) < 3:
            log.error(
                "TC-CP-004 requires 3 cephfs-mirror daemons; found %d: %s",
                len(daemons),
                daemons,
            )
            return 1

        host_to_daemon = {}
        for d in daemons:
            host_to_daemon.setdefault(d["hostname"], d)
        if len(host_to_daemon) < 3:
            log.error(
                "Need 3 distinct mirror hosts; got %s",
                sorted(host_to_daemon.keys()),
            )
            return 1
        # Deterministic D1/D2/D3 across runs.
        selected_hosts = sorted(host_to_daemon.keys())[:3]
        d1_host, d2_host, d3_host = selected_hosts
        d3_daemon_name = host_to_daemon[d3_host]["daemon_name"]
        log.info(
            "Using daemons D1=%s D2=%s D3=%s (%s)",
            d1_host,
            d2_host,
            d3_host,
            d3_daemon_name,
        )

        # Map hostname -> CephObject for asok/perf queries (mirror, else any role).
        mirror_nodes_by_host = {}
        for node in cephfs_mirror_nodes:
            mirror_nodes_by_host[node.node.hostname] = node
        for role_name in ("mds", "mon", "osd", "mgr"):
            for obj in source_cluster.get_ceph_objects(role_name) or []:
                host = obj.node.hostname
                if host in selected_hosts and host not in mirror_nodes_by_host:
                    mirror_nodes_by_host[host] = obj

        missing_nodes = [h for h in selected_hosts if h not in mirror_nodes_by_host]
        if missing_nodes:
            raise CommandFailed(
                "No CephNode objects for mirror hosts: %s" % missing_nodes
            )

        active_mirror_nodes = [mirror_nodes_by_host[h] for h in selected_hosts]

        fs_mirroring_utils.deploy_cephfs_mirroring(
            source_fs, src, target_fs, tgt, target_user, target_site_name
        )
        peer_uuid = fs_mirroring_utils.get_peer_uuid_by_name(src, source_fs)

        # ------------------------------------------------------------------
        # Create path_count mirrored directories under one fuse mount
        # ------------------------------------------------------------------
        src.exec_command(sudo=True, cmd="mkdir -p '%s'" % fuse_mount)
        fs_util_ceph1.fuse_mount(
            [src],
            fuse_mount,
            extra_params=" --client_fs %s" % source_fs,
        )
        base_path = "%s/%s" % (fuse_mount, base_dir_name)
        src.exec_command(sudo=True, cmd="mkdir -p '%s'" % base_path)

        for i in range(1, path_count + 1):
            name = "dir_%03d" % i
            abs_dir = "%s/%s" % (base_path, name)
            mirror_path = "/%s/%s/" % (base_dir_name, name)
            src.exec_command(sudo=True, cmd="mkdir -p '%s'" % abs_dir)
            src.exec_command(
                sudo=True,
                cmd=(
                    "dd if=/dev/urandom of='%s/seed.dat' "
                    "bs=64K count=1 status=none" % abs_dir
                ),
            )
            fs_mirroring_utils.add_path_for_mirroring(src, source_fs, mirror_path)
            mirrored_paths.append(mirror_path)
            src.exec_command(
                sudo=True,
                cmd="mkdir '%s/.snap/snap_init'" % abs_dir,
                check_ec=False,
            )

        log.info("Registered %d mirrored paths under %s", path_count, base_dir_name)

        fsid = fs_mirroring_utils.get_fsid(active_mirror_nodes[0])
        daemon_names = fs_mirroring_utils.get_daemon_name(src)

        def refresh_asok():
            CephfsMirroringUtils.wait_for_daemon_running(
                src, active_mirror_nodes, ceph_cluster=source_cluster
            )
            asok = fs_mirroring_utils.get_asok_file_with_connectivity_check(
                active_mirror_nodes, fsid, daemon_names
            )
            if not asok:
                raise CommandFailed("No accessible cephfs-mirror asok found")
            return asok

        refresh_asok()

        # Wait for a sample of paths to finish initial sync before assignment.
        sample_paths = mirrored_paths[:: max(1, path_count // 5)][:5]
        for p in sample_paths:
            wait_for_idle(
                fs_mirroring_utils,
                active_mirror_nodes,
                src,
                source_fs,
                p,
                timeout=300,
            )
        time.sleep(20)

        # ------------------------------------------------------------------
        # Step 2: ~path_count/3 paths per daemon
        # ------------------------------------------------------------------
        log.info("=== Step 2: verify initial ~even assignment across 3 daemons ===")
        initial = _wait_for_path_assignment(
            fs_mirroring_utils,
            mirror_nodes_by_host,
            fsid,
            refresh_asok,
            source_fs,
            mirrored_paths,
            selected_hosts,
            timeout=rebalance_wait,
            require_all_hosts=True,
            min_per_host=1,
        )
        _assert_roughly_balanced(initial, path_count)
        log.info(
            "Initial assignment OK: %s",
            {h: len(p) for h, p in initial.items()},
        )

        d3_before = set(initial.get(d3_host, set()))
        if not d3_before:
            raise AssertionError("D3 (%s) has no paths before stop" % d3_host)
        moved_candidate = sorted(d3_before)[0]
        log.info("Tracking path owned by D3 before stop: %s", moved_candidate)

        # ------------------------------------------------------------------
        # Step 3: stop D3 → redistribute to D1 + D2
        # ------------------------------------------------------------------
        log.info("=== Step 3: stop D3 (%s / %s) ===", d3_host, d3_daemon_name)
        src.exec_command(sudo=True, cmd="ceph orch daemon stop %s" % d3_daemon_name)
        stopped_daemon_name = d3_daemon_name

        surviving = [d1_host, d2_host]

        def refresh_asok_survivors():
            survivor_nodes = [mirror_nodes_by_host[h] for h in surviving]
            asok = fs_mirroring_utils.get_asok_file_with_connectivity_check(
                survivor_nodes, fsid, daemon_names
            )
            if not asok:
                raise CommandFailed("No asok on surviving mirror daemons")
            return asok

        after_stop = _wait_for_path_assignment(
            fs_mirroring_utils,
            mirror_nodes_by_host,
            fsid,
            refresh_asok_survivors,
            source_fs,
            mirrored_paths,
            surviving,
            timeout=rebalance_wait,
            require_all_hosts=True,
            min_per_host=1,
        )
        # after_stop is survivor-only; absorption check is sufficient.
        missing_from_survivors = d3_before - (after_stop[d1_host] | after_stop[d2_host])
        if missing_from_survivors:
            raise AssertionError(
                "After stopping D3, former D3 paths not on D1/D2: %s"
                % sorted(missing_from_survivors)
            )
        log.info(
            "Redistribution OK after D3 stop: %s (former D3 paths absorbed)",
            {h: len(p) for h, p in after_stop.items()},
        )

        # ------------------------------------------------------------------
        # Step 4: start D3 → reassume a share
        # ------------------------------------------------------------------
        log.info("=== Step 4: start D3 and wait for rebalance ===")
        src.exec_command(sudo=True, cmd="ceph orch daemon start %s" % d3_daemon_name)
        stopped_daemon_name = None
        # wait_for_daemon_running(..., ceph_cluster=) returns when *any* mirror
        # is up; wait for D3's host specifically.
        _wait_for_host_mirror_running(
            mirror_nodes_by_host[d3_host], d3_host, timeout=DAEMON_START_TIMEOUT
        )
        time.sleep(15)
        daemon_names = fs_mirroring_utils.get_daemon_name(src)

        after_start = _wait_for_path_assignment(
            fs_mirroring_utils,
            mirror_nodes_by_host,
            fsid,
            refresh_asok,
            source_fs,
            mirrored_paths,
            selected_hosts,
            timeout=rebalance_wait,
            require_all_hosts=True,
            min_per_host=1,
        )
        if not after_start.get(d3_host):
            raise AssertionError(
                "D3 (%s) did not reassume any directories after restart" % d3_host
            )
        _assert_roughly_balanced(after_start, path_count)
        log.info(
            "D3 reassumed share: %s",
            {h: len(p) for h, p in after_start.items()},
        )

        # ------------------------------------------------------------------
        # Step 5: snap + SHA256-verify a path that moved in the cycle
        # ------------------------------------------------------------------
        log.info("=== Step 5: sync + SHA256 verify moved path %s ===", moved_candidate)
        # Prefer a path that was on D3 and is not on D3 after restart, else any
        # former D3 path (still proves sync after redistribution).
        moved_paths = d3_before - after_start.get(d3_host, set())
        verify_path = sorted(moved_paths or d3_before)[0]
        verify_name = verify_path.rstrip("/").split("/")[-1]
        verify_abs = "%s/%s" % (base_path, verify_name)
        marker = "%s/rebalance_marker.dat" % verify_abs
        src.exec_command(
            sudo=True,
            cmd=("dd if=/dev/urandom of='%s' bs=1M count=2 status=none" % marker),
        )
        src_digest = _sha256(src, marker)
        snap_name = "snap_rebalance_verify"
        src.exec_command(sudo=True, cmd="mkdir '%s/.snap/%s'" % (verify_abs, snap_name))

        wait_for_idle(
            fs_mirroring_utils,
            active_mirror_nodes,
            src,
            source_fs,
            verify_path if verify_path.endswith("/") else verify_path + "/",
            expected_snap_name=snap_name,
            timeout=300,
        )

        target_fuse_mount = "/mnt/cephfs_rebalance_tgt_%s" % suffix
        tgt.exec_command(sudo=True, cmd="mkdir -p '%s'" % target_fuse_mount)
        fs_util_ceph2.fuse_mount(
            [tgt],
            target_fuse_mount,
            extra_params=" --client_fs %s" % target_fs,
        )
        tgt_marker = "%s/%s/%s/rebalance_marker.dat" % (
            target_fuse_mount,
            base_dir_name,
            verify_name,
        )
        tgt_snap_root = "%s/%s/%s/.snap" % (
            target_fuse_mount,
            base_dir_name,
            verify_name,
        )
        tgt_snap_marker = "%s/%s/rebalance_marker.dat" % (tgt_snap_root, snap_name)

        deadline = time.time() + TARGET_MARKER_TIMEOUT
        tgt_digest = None
        while time.time() < deadline:
            try:
                tgt_digest = _sha256(tgt, tgt_marker)
                break
            except Exception as live_exc:
                log.info("Live target marker not ready (%s): %s", tgt_marker, live_exc)
                try:
                    resolved = _resolve_snap_marker(
                        tgt, tgt_snap_root, snap_name, tgt_snap_marker
                    )
                    tgt_digest = _sha256(tgt, resolved)
                    break
                except Exception as snap_exc:
                    log.info(
                        "Snap target marker not ready (%s): %s",
                        tgt_snap_marker,
                        snap_exc,
                    )
                    time.sleep(10)
        if not tgt_digest:
            raise CommandFailed(
                "Target marker not found for %s (tried live and snap paths)"
                % verify_path
            )
        if src_digest != tgt_digest:
            raise AssertionError(
                "SHA256 mismatch for moved path %s: source=%s target=%s"
                % (verify_path, src_digest, tgt_digest)
            )
        log.info(
            "SHA256 verified for %s (digest=%s)",
            verify_path,
            src_digest,
        )
        log.info("TC-CP-004 / CEPH-83633200 PASSED")
        return 0

    except Exception as exc:
        log.error("TC-CP-004 failed: %s", exc)
        log.error(traceback.format_exc())
        return 1

    finally:
        log.info("Cleaning up TC-CP-004 resources")
        try:
            src = source_clients[0] if source_clients else None
            tgt = target_clients[0] if target_clients else None

            if stopped_daemon_name and src:
                src.exec_command(
                    sudo=True,
                    cmd="ceph orch daemon start %s" % stopped_daemon_name,
                    check_ec=False,
                )

            if src and mirrored_paths:
                for path in mirrored_paths:
                    try:
                        fs_mirroring_utils.remove_path_from_mirroring(
                            src, source_fs, path
                        )
                    except Exception as rm_exc:
                        log.warning("remove_path_from_mirroring %s: %s", path, rm_exc)

            if src and peer_uuid:
                try:
                    fs_mirroring_utils.destroy_cephfs_mirroring(
                        source_fs,
                        src,
                        target_fs,
                        tgt,
                        target_user,
                        peer_uuid,
                    )
                except Exception as destroy_exc:
                    log.warning("destroy_cephfs_mirroring: %s", destroy_exc)

            if src:
                if base_path:
                    src.exec_command(
                        sudo=True,
                        cmd="rm -rf '%s'" % base_path,
                        check_ec=False,
                    )
                src.exec_command(
                    sudo=True, cmd="umount -l '%s'" % fuse_mount, check_ec=False
                )
                src.exec_command(
                    sudo=True, cmd="rm -rf '%s'" % fuse_mount, check_ec=False
                )
            if tgt and target_fuse_mount:
                tgt.exec_command(
                    sudo=True,
                    cmd="umount -l '%s'" % target_fuse_mount,
                    check_ec=False,
                )
                tgt.exec_command(
                    sudo=True,
                    cmd="rm -rf '%s'" % target_fuse_mount,
                    check_ec=False,
                )

            # Restore prior placement if we changed it.
            if scaled_placement and src and original_placement_hosts:
                if len(original_placement_hosts) >= 2:
                    restore = "%d %s" % (
                        len(original_placement_hosts),
                        " ".join(original_placement_hosts),
                    )
                else:
                    restore = "label:cephfs-mirror"
                log.info("Restoring cephfs-mirror placement: %s", restore)
                src.exec_command(
                    sudo=True,
                    cmd="ceph orch apply cephfs-mirror --placement='%s'" % restore,
                    check_ec=False,
                )
        except Exception as cleanup_exc:
            log.warning("Cleanup error: %s", cleanup_exc)

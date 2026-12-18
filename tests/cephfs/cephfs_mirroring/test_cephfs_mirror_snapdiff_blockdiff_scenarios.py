"""
test_cephfs_mirror_snapdiff_blockdiff_scenarios.py

CEPH-83633198 — validate_snapdiff_blockdiff_scenarios

Snapdiff / blockdiff incremental-sync regressions (RHCS >= 10.0).

Ported from upstream qa/tasks/cephfs/test_mirroring.py:

1. test_cephfs_mirror_blockdiff_pure_truncate (PR #70923 / #79156)
   Size-only truncate / sparse grow must update remote size when blockdiff
   returns zero changed extents.

2. test_cephfs_mirror_blockdiff_empty_clones (PR #73531 / #82726,
   IBMCEPH-21571)
   Blockdiff must handle objects that are empty on both sides of a snapshot
   (adjacent size-0 LIST_SNAPS entries) without crashing the MDS.

3. test_cephfs_mirror_sparse_file_sync (PR #70780 / #78964)
   Incremental blockdiff over a sparse file with absent hole objects must
   treat holes as -ENOENT (not -EIO) and complete sync.

4. test_cephfs_mirror_incremental_sync_with_directory_rename (PR #70757)
   Unchanged descendants survive same-parent rename, cross-parent rename,
   and same-name directory replacement across snapdiff sync.

ON_QA blockdiff / snapdiff fixes (files are larger than the 16 MiB blockdiff
threshold so the daemon takes the blockdiff path):

5. IBMCEPH-23403 / tracker 79753 / PR #71921
   Same steps as LibCephFS.BlockDiffPartialTruncateThenSparseRegrow:
   four 4 MiB random writes (16 MiB), snap1, truncate to 5 MiB, truncate
   back to 16 MiB, snap2. The peer tail [5 MiB, 16 MiB) must be zeros.
   The mirror daemon full-copies files at or below
   cephfs_mirror_blockdiff_min_file_size, so this case lowers that knob
   below 16 MiB for the scenario and restores it. Upstream calls
   file_blockdiff directly and does not need the knob.

6. IBMCEPH-19433 / tracker 79011 / PR #70901
   An object that does not exist in the older snapshot and is written
   before the newer snapshot must be copied in full.

7. IBMCEPH-23400 / tracker 82368 / PR #73279
   Same steps as LibCephFS.HugeSnapDiffSmallDelta: 10000 unchanged
   ``fileN`` entries plus aaaa/zzzz create, delete, and rewrite between
   snap1 and snap2. Peer snap2 must match that delta.

8. IBMCEPH-22969 / trackers 80635, 80639, 80640, 81447, 81506 / PR #71920
   Snapdiff must apply a deleted name, a created name, and a new hardlink
   in one incremental sync.

Uses ceph-fuse mounts. No asok — waits via
``ceph fs snapshot mirror status`` and verifies with md5sum_script helper.
"""

import json
import random
import string
import time
import traceback

from ceph.ceph import CommandFailed
from tests.cephfs.cephfs_mirroring.cephfs_mirroring_utils import CephfsMirroringUtils
from tests.cephfs.cephfs_utilsV1 import FsUtils
from utility.log import Log

log = Log(__name__)

# Defaults match cephfs-mirror option cephfs_mirror_blockdiff_min_file_size (16 MiB).
_BLOCKDIFF_MIN_SIZE = 16 * 1024 * 1024
_OBJECT_SIZE = 4 * 1024 * 1024  # default CephFS object size
_NUM_OBJECTS = 8  # 32 MiB with default 4 MiB layout
_CLONE_WAIT_TIMEOUT = 120
_CLONE_WAIT_INTERVAL = 2
# TODO(BZ-tracker#74984): pin mtimes so snapdiff reports truncated/regrown files.
_MTIME_SNAP_A = "2020-01-01 00:00:00 UTC"
_MTIME_SNAP_B = "2020-01-01 00:00:02 UTC"
_CASES = [
    # (file_name, initial_size_mb, final_size_mb)
    ("object_boundary_shrink", 64, 32),
    ("partial_object_shrink", 64, 33),
    ("same_object_shrink", 19, 18),
    ("sparse_grow", 20, 40),
]
_MD5SUM_SCRIPT = "md5sum_script.sh"
_MD5SUM_DST = f"/root/{_MD5SUM_SCRIPT}"
_MD5SUM_SRC = "tests/cephfs/cephfs_mirror_upgrade/md5sum_script.sh"


def _scenario_dirs(suffix):
    """Return unique top-level dir names for this run (avoid remount collisions)."""
    return {
        "pure": f"d0_{suffix}",
        "empty": f"empty_clones_{suffix}",
        "sparse": f"sparse_sync_{suffix}",
        "rename": f"directory_rename_{suffix}",
        "sparse_file": "sparse",
        "shrink": f"intra_shrink_{suffix}",
        "hole": f"hole_fill_{suffix}",
        "split": f"dirfrag_split_{suffix}",
        "names": f"name_delta_{suffix}",
    }


def _scenario_dir_names(dirs):
    """Top-level dirs created by this module (cleanup + mirror remove)."""
    return [
        dirs["pure"],
        dirs["empty"],
        dirs["sparse"],
        dirs["rename"],
        dirs["shrink"],
        dirs["hole"],
        dirs["split"],
        dirs["names"],
    ]


def _write_file(client, path, content):
    """Write exact content (no added newline)."""
    parent = path.rsplit("/", 1)[0]
    client.exec_command(sudo=True, cmd=f"mkdir -p {parent}")
    escaped = content.replace("'", "'\"'\"'")
    client.exec_command(sudo=True, cmd=f"printf '%s' '{escaped}' > {path}")


def _read_file(client, path):
    out, _ = client.exec_command(sudo=True, cmd=f"cat {path}")
    return out


def _path_exists(client, path):
    try:
        client.exec_command(sudo=True, cmd=f"test -e {path}", check_ec=True)
        return True
    except CommandFailed:
        return False


def _list_dir(client, path):
    out, _ = client.exec_command(sudo=True, cmd=f"ls {path}")
    return out.strip().split() if out.strip() else []


def _snapshot_file_state(client, path):
    """Return (file_type, size_bytes, sha256) for path — matches upstream."""
    stat_out, _ = client.exec_command(sudo=True, cmd=f"stat -c '%F:%s' {path}")
    file_type, size = stat_out.strip().rsplit(":", 1)
    sha_out, _ = client.exec_command(sudo=True, cmd=f"sha256sum {path}")
    digest = sha_out.strip().split()[0]
    return file_type, int(size), digest


def _list_snaps(client, dir_path):
    """Return snapshot names under ``dir_path/.snap`` (empty if none)."""
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"ls -1 {dir_path}/.snap 2>/dev/null || true",
        check_ec=False,
    )
    return [name for name in (out or "").splitlines() if name.strip()]


def _remove_all_snaps(client, dir_path):
    """``rmdir`` every CephFS snapshot under ``dir_path/.snap``."""
    for snap in _list_snaps(client, dir_path):
        client.exec_command(
            sudo=True,
            cmd=f"rmdir {dir_path}/.snap/{snap}",
            check_ec=False,
        )


def _cleanup_scenario_dirs(
    client,
    mount_base,
    dir_names,
    fs_mirroring_utils=None,
    source_fs=None,
    remove_from_mirror=False,
):
    """Clear leftover scenario dirs so re-runs do not hit 'snap File exists'.

    Order: demirror path (optional) → remove all snaps → ``rm -rf`` the dir.
    """
    if not client or not mount_base:
        return
    base = mount_base.rstrip("/")
    for dir_name in dir_names:
        dir_path = f"{base}/{dir_name}"
        mirror_path = f"/{dir_name}"
        if (
            remove_from_mirror
            and fs_mirroring_utils is not None
            and source_fs is not None
        ):
            try:
                fs_mirroring_utils.remove_path_from_mirroring(
                    client, source_fs, mirror_path
                )
                log.info("Removed leftover mirror path %s", mirror_path)
            except Exception as exc:
                log.debug("remove_path_from_mirroring %s skipped: %s", mirror_path, exc)
        try:
            _remove_all_snaps(client, dir_path)
            # Second pass in case a snap was created while demirroring
            _remove_all_snaps(client, dir_path)
            client.exec_command(sudo=True, cmd=f"rm -rf {dir_path}", check_ec=False)
            log.info("Cleaned scenario dir %s", dir_path)
        except Exception as exc:
            log.warning("Cleanup of %s failed: %s", dir_path, exc)


def _safe_umount_and_rm(client, mnt):
    """Lazy-umount then remove the mountpoint only if it is no longer mounted."""
    if not client or not mnt:
        return
    client.exec_command(sudo=True, cmd=f"umount -l {mnt}", check_ec=False)
    # Avoid ``rm -rf`` on a still-mounted path (would delete CephFS contents).
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"mountpoint -q {mnt}; echo $?",
        check_ec=False,
    )
    still_mounted = (out or "").strip().splitlines()
    rc = still_mounted[-1] if still_mounted else "1"
    if rc == "0":
        log.warning("Skipping rm -rf %s — still a mountpoint after umount -l", mnt)
        return
    client.exec_command(sudo=True, cmd=f"rm -rf {mnt}", check_ec=False)


def _nonzero_span(client, path, offset, length):
    """Count non-zero bytes in ``path[offset:offset+length]``."""
    script = (
        "import pathlib\n"
        f"data = pathlib.Path({path!r}).read_bytes()\n"
        f"span = data[{offset}:{offset + length}]\n"
        "print(sum(byte != 0 for byte in span))\n"
    )
    out, _ = client.exec_command(sudo=True, cmd=f"python3 -c {json.dumps(script)}")
    return int(out.strip())


def _blockdiff_min_file_size(client):
    out, _ = client.exec_command(
        sudo=True,
        cmd=(
            "ceph config get client.cephfs-mirror "
            "cephfs_mirror_blockdiff_min_file_size"
        ),
    )
    return int(out.strip())


def _set_blockdiff_min_file_size(client, value):
    client.exec_command(
        sudo=True,
        cmd=(
            "ceph config set client.cephfs-mirror "
            f"cephfs_mirror_blockdiff_min_file_size {value}"
        ),
    )
    log.info("Set cephfs_mirror_blockdiff_min_file_size=%s", value)


def _assert_no_new_crashes(fs_util, client, context):
    """Fail if ``ceph crash ls-new`` is non-empty (call after ``crash archive-all``)."""
    crashes = fs_util.get_crash_ls_new(client)
    if crashes:
        log.error("New crashes after %s: %s", context, json.dumps(crashes, default=str))
        raise CommandFailed(f"Unexpected ceph crash(es) during {context}: {crashes}")
    log.info("No new ceph crashes (%s)", context)


def _wait_for_object_clone_sizes(
    client,
    data_pool,
    oid,
    expected_sizes,
    deadline=None,
    interval=_CLONE_WAIT_INTERVAL,
):
    """Wait until rados listsnaps clone sizes match expected_sizes.

    ``deadline`` is a ``time.monotonic()`` absolute; when omitted a fresh
    ``_CLONE_WAIT_TIMEOUT`` window is used.
    """
    if deadline is None:
        deadline = time.monotonic() + _CLONE_WAIT_TIMEOUT
    last_sizes = None
    while time.monotonic() < deadline:
        out, err = client.exec_command(
            sudo=True,
            cmd=f"rados -p {data_pool} listsnaps {oid} --format=json",
            check_ec=False,
        )
        try:
            clones = json.loads(out).get("clones", [])
            last_sizes = [clone.get("size") for clone in clones]
            log.info(
                "listsnaps %s: sizes=%s (want %s)", oid, last_sizes, expected_sizes
            )
            if last_sizes == expected_sizes:
                return
        except (json.JSONDecodeError, TypeError, AttributeError) as exc:
            log.warning(
                "listsnaps parse for %s failed: %s (err=%s out=%r)",
                oid,
                exc,
                err,
                out,
            )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(interval, remaining))
    raise CommandFailed(
        f"listsnaps {oid}: expected sizes {expected_sizes}, last seen {last_sizes}"
    )


def _run_pure_truncate(
    fs_mirroring_utils, src, tgt, src_base, tgt_base, source_fs, target_fs, dirs
):
    """Scenario 1 — upstream test_cephfs_mirror_blockdiff_pure_truncate."""
    pure_dir = dirs["pure"]
    mirror_path = f"/{pure_dir}"
    log.info("=" * 60)
    log.info("SCENARIO 1: blockdiff pure truncate")
    log.info("=" * 60)

    src.exec_command(sudo=True, cmd=f"mkdir -p {src_base}/{pure_dir}")
    fs_mirroring_utils.add_path_for_mirroring(src, source_fs, mirror_path)

    for file_name, initial_mb, _ in _CASES:
        src.exec_command(
            sudo=True,
            cmd=(
                f"dd if=/dev/zero of={src_base}/{pure_dir}/{file_name} "
                f"bs=1M count={initial_mb} conv=fsync"
            ),
        )

    log.info("snap_a baseline full sync")
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=pure_dir,
        snap_name="snap_a",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    log.info("Size-only truncate / sparse grow")
    for file_name, initial_mb, final_mb in _CASES:
        src.exec_command(
            sudo=True,
            cmd=f"truncate -s {final_mb}M {src_base}/{pure_dir}/{file_name}",
        )
        if final_mb > initial_mb:
            src.exec_command(
                sudo=True,
                cmd=f"touch -m {src_base}/{pure_dir}/{file_name}",
            )

    log.info("snap_b size-only incremental sync")
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=pure_dir,
        snap_name="snap_b",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    if not _path_exists(tgt, f"{tgt_base}/{pure_dir}/.snap/snap_b"):
        raise CommandFailed("snap_b missing on secondary (pure truncate)")

    mismatches = []
    for file_name, _, final_mb in _CASES:
        src_path = f"{src_base}/{pure_dir}/.snap/snap_b/{file_name}"
        tgt_path = f"{tgt_base}/{pure_dir}/.snap/snap_b/{file_name}"
        source_state = _snapshot_file_state(src, src_path)
        dest_state = _snapshot_file_state(tgt, tgt_path)
        expected_size = final_mb * 1024 * 1024
        log.info(
            "pure truncate case %s: source=%s destination=%s expected_size=%s",
            file_name,
            source_state,
            dest_state,
            expected_size,
        )
        if source_state != dest_state:
            mismatches.append((file_name, source_state, dest_state))
        if dest_state[1] != expected_size:
            mismatches.append(
                (
                    file_name,
                    f"expected_size={expected_size}",
                    f"dest_size={dest_state[1]}",
                )
            )
    if mismatches:
        raise CommandFailed(f"pure truncate snap_b mismatches: {mismatches}")

    log.info("SCENARIO 1 PASSED: blockdiff pure truncate")
    return mirror_path


def _run_empty_clones(
    fs_mirroring_utils, fs_util_ceph1, src, tgt, src_base, source_fs, target_fs, dirs
):
    """Scenario 2 — IBMCEPH-21571 / upstream empty-clones blockdiff."""
    empty_dir = dirs["empty"]
    mirror_path = f"/{empty_dir}"
    file_path = f"{src_base}/{empty_dir}/f"

    log.info("=" * 60)
    log.info("SCENARIO 2: IBMCEPH-21571 blockdiff empty clones")
    log.info("=" * 60)

    fs_info = fs_util_ceph1.get_fs_info(src, source_fs)
    data_pool = fs_info.get("data_pool_name")
    if not data_pool:
        raise CommandFailed(f"Could not resolve data pool for {source_fs}")
    log.info("Data pool for listsnaps: %s", data_pool)

    src.exec_command(sudo=True, cmd=f"mkdir -p {src_base}/{empty_dir}")
    fs_mirroring_utils.add_path_for_mirroring(src, source_fs, mirror_path)

    src.exec_command(
        sudo=True,
        cmd=f"dd if=/dev/urandom of={file_path} bs=1M count=32 conv=fsync",
    )
    ino_out, _ = src.exec_command(sudo=True, cmd=f"stat -c %i {file_path}")
    ino = int(ino_out.strip())
    oids = [f"{ino:x}.{objno:08x}" for objno in range(_NUM_OBJECTS)]
    log.info("File inode=%s oids=%s", ino, oids)

    def regrow_file(mtime):
        # Write last object only; leave others empty. Pin mtime for snapdiff.
        src.exec_command(
            sudo=True,
            cmd=(
                f"dd if=/dev/urandom of={file_path} bs=1M seek=31 count=1 "
                f"conv=notrunc,fsync"
            ),
        )
        src.exec_command(sudo=True, cmd=f"touch -m -d '{mtime}' {file_path}")

    # No snapshots yet: truncate leaves empty objects without clones
    src.exec_command(sudo=True, cmd=f"truncate -s 0 {file_path}")
    empty_deadline = time.monotonic() + _CLONE_WAIT_TIMEOUT
    for oid in oids:
        _wait_for_object_clone_sizes(src, data_pool, oid, [0], deadline=empty_deadline)

    regrow_file(_MTIME_SNAP_A)
    log.info("empty_clones snap_a")
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=empty_dir,
        snap_name="snap_a",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    # Truncating under snap_a clones the empty objects: [clone 0, head 0]
    src.exec_command(sudo=True, cmd=f"truncate -s 0 {file_path}")
    clone_deadline = time.monotonic() + _CLONE_WAIT_TIMEOUT
    for oid in oids[:-1]:
        _wait_for_object_clone_sizes(
            src, data_pool, oid, [0, 0], deadline=clone_deadline
        )
    _wait_for_object_clone_sizes(
        src, data_pool, oids[-1], [_OBJECT_SIZE, 0], deadline=clone_deadline
    )

    # Direct crash check (not MDS gid proxy): archive then assert no new crashes.
    log.info("Archiving pre-existing crash records before empty-clones snap_b")
    src.exec_command(sudo=True, cmd="ceph crash archive-all", check_ec=False)

    regrow_file(_MTIME_SNAP_B)
    log.info("empty_clones snap_b (incremental — must not crash MDS)")
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=empty_dir,
        snap_name="snap_b",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    _assert_no_new_crashes(fs_util_ceph1, src, "empty-clones snap_b incremental sync")
    log.info("SCENARIO 2 PASSED: blockdiff empty clones")
    return mirror_path


def _run_sparse_file_sync(
    fs_mirroring_utils, src, tgt, src_base, source_fs, target_fs, dirs
):
    """Scenario 3 — upstream test_cephfs_mirror_sparse_file_sync."""
    sparse_dir = dirs["sparse"]
    sparse_file = dirs["sparse_file"]
    mirror_path = f"/{sparse_dir}"
    file_path = f"{src_base}/{sparse_dir}/{sparse_file}"

    log.info("=" * 60)
    log.info("SCENARIO 3: sparse file sync (hole objects)")
    log.info("=" * 60)

    src.exec_command(sudo=True, cmd=f"mkdir -p {src_base}/{sparse_dir}")
    # 64MB sparse: 1MB data at 0, 32MB, 60MB; other 4MB objects are holes
    src.exec_command(sudo=True, cmd=f"truncate -s 64M {file_path}")
    src.exec_command(
        sudo=True,
        cmd=f"dd if=/dev/zero of={file_path} bs=1M count=1 conv=notrunc",
    )
    src.exec_command(
        sudo=True,
        cmd=f"dd if=/dev/zero of={file_path} bs=1M seek=32 count=1 conv=notrunc",
    )
    src.exec_command(
        sudo=True,
        cmd=f"dd if=/dev/zero of={file_path} bs=1M seek=60 count=1 conv=notrunc",
    )
    # TODO(BZ-tracker#74984): pin mtime so snapdiff reports the file
    src.exec_command(
        sudo=True,
        cmd=f"touch -m -d '{_MTIME_SNAP_A}' {file_path}",
    )

    fs_mirroring_utils.add_path_for_mirroring(src, source_fs, mirror_path)

    log.info("sparse_sync snap_a full sync")
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=sparse_dir,
        snap_name="snap_a",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    log.info("Rewrite 1 MiB at offset 32 MiB (incremental blockdiff path)")
    src.exec_command(
        sudo=True,
        cmd=f"dd if=/dev/urandom of={file_path} bs=1M seek=32 count=1 conv=notrunc",
    )
    src.exec_command(
        sudo=True,
        cmd=f"touch -m -d '{_MTIME_SNAP_B}' {file_path}",
    )

    log.info("sparse_sync snap_b incremental sync over sparse holes")
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=sparse_dir,
        snap_name="snap_b",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    log.info("SCENARIO 3 PASSED: sparse file sync")
    return mirror_path


def _run_directory_rename(
    fs_mirroring_utils, src, tgt, src_base, tgt_base, source_fs, target_fs, dirs
):
    """Scenario 4 — upstream incremental sync with directory rename."""
    rename_dir = dirs["rename"]
    mirror_path = f"/{rename_dir}"
    old_dir = f"{rename_dir}/dirB"
    new_dir = f"{rename_dir}/dirB-renamed"
    renamed_file = "sub/deeper/unchanged"
    renamed_contents = "unchanged across directory rename"
    cross_old = f"{rename_dir}/d1/X"
    cross_new = f"{rename_dir}/d2/Y"
    cross_file = "sub/deeper/unchanged"
    cross_contents = "unchanged across parent directory rename"
    replacement_src = f"{rename_dir}/replace/A"
    replacement_dst = f"{rename_dir}/replace/B"
    replacement_file = "sub/deeper/unchanged"
    replacement_contents = "unchanged across same-name directory replacement"

    log.info("=" * 60)
    log.info("SCENARIO 4: incremental sync with directory rename")
    log.info("=" * 60)

    src.exec_command(
        sudo=True,
        cmd=(
            f"mkdir -p {src_base}/{old_dir}/sub/deeper "
            f"{src_base}/{cross_old}/sub/deeper "
            f"{src_base}/{rename_dir}/d2 "
            f"{src_base}/{replacement_src}/sub/deeper "
            f"{src_base}/{replacement_dst}"
        ),
    )
    _write_file(src, f"{src_base}/{old_dir}/{renamed_file}", renamed_contents)
    _write_file(src, f"{src_base}/{cross_old}/{cross_file}", cross_contents)
    _write_file(
        src,
        f"{src_base}/{replacement_src}/{replacement_file}",
        replacement_contents,
    )
    _write_file(src, f"{src_base}/{replacement_dst}/old-only", "stale data")

    fs_mirroring_utils.add_path_for_mirroring(src, source_fs, mirror_path)

    log.info("directory_rename snap0 baseline")
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=rename_dir,
        snap_name="snap0",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    log.info("directory_rename snap1 same-parent rename dirB → dirB-renamed")
    src.exec_command(
        sudo=True,
        cmd=f"mv {src_base}/{old_dir} {src_base}/{new_dir}",
    )
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=rename_dir,
        snap_name="snap1",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    remote_snap1 = f"{tgt_base}/{rename_dir}/.snap/snap1"
    entries = _list_dir(tgt, remote_snap1)
    if "dirB" in entries:
        raise CommandFailed(
            f"Old name dirB still present on secondary snap1: {entries}"
        )
    if _path_exists(tgt, f"{remote_snap1}/dirB"):
        raise CommandFailed("Old name dirB still exists on secondary snap1")
    content = _read_file(tgt, f"{remote_snap1}/dirB-renamed/{renamed_file}").rstrip(
        "\n"
    )
    if content != renamed_contents:
        raise CommandFailed(
            f"Renamed nested content mismatch: expected={renamed_contents!r} "
            f"got={content!r}"
        )
    log.info("PASS: same-parent rename nested content preserved")

    log.info("directory_rename snap2 cross-parent rename d1/X → d2/Y")
    src.exec_command(
        sudo=True,
        cmd=f"mv {src_base}/{cross_old} {src_base}/{cross_new}",
    )
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=rename_dir,
        snap_name="snap2",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    content = _read_file(
        tgt, f"{tgt_base}/{rename_dir}/.snap/snap2/d2/Y/{cross_file}"
    ).rstrip("\n")
    if content != cross_contents:
        raise CommandFailed(
            f"Cross-rename nested content mismatch: expected={cross_contents!r} "
            f"got={content!r}"
        )
    log.info("PASS: cross-parent rename nested content preserved")

    log.info("directory_rename snap3 same-name replace rm B; mv A B")
    src.exec_command(sudo=True, cmd=f"rm -rf {src_base}/{replacement_dst}")
    src.exec_command(
        sudo=True,
        cmd=f"mv {src_base}/{replacement_src} {src_base}/{replacement_dst}",
    )
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=rename_dir,
        snap_name="snap3",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    remote_repl = f"{tgt_base}/{rename_dir}/.snap/snap3/replace/B"
    repl_entries = _list_dir(tgt, remote_repl)
    if "old-only" in repl_entries:
        raise CommandFailed(
            f"Stale old-only still present after replace: {repl_entries}"
        )
    content = _read_file(tgt, f"{remote_repl}/{replacement_file}").rstrip("\n")
    if content != replacement_contents:
        raise CommandFailed(
            f"Replace nested content mismatch: expected={replacement_contents!r} "
            f"got={content!r}"
        )
    log.info("PASS: same-name replace — new content present, old-only gone")
    log.info("SCENARIO 4 PASSED: directory rename incremental sync")
    return mirror_path


def _run_intra_object_shrink(
    fs_mirroring_utils, src, tgt, src_base, tgt_base, source_fs, target_fs, dirs
):
    """IBMCEPH-23403 — LibCephFS.BlockDiffPartialTruncateThenSparseRegrow.

    Four 4 MiB random writes, snap1, truncate to 5 MiB, truncate back to
    16 MiB, snap2. Upstream asserts file_blockdiff reports [5 MiB, 16 MiB).
    Mirror compares that tail on the peer. The daemon full-copies a file
    whose size is <= cephfs_mirror_blockdiff_min_file_size (default 16 MiB),
    so the knob is lowered for this scenario and restored afterwards.
    """
    shrink_dir = dirs["shrink"]
    mirror_path = f"/{shrink_dir}"
    file_name = "fileA"
    file_path = f"{src_base}/{shrink_dir}/{file_name}"
    full_size = 16 * 1024 * 1024
    shrunk_size = 5 * 1024 * 1024
    tail = full_size - shrunk_size
    previous_min = None

    log.info("=" * 60)
    log.info("SCENARIO 5: IBMCEPH-23403 BlockDiffPartialTruncateThenSparseRegrow")
    log.info("=" * 60)

    try:
        previous_min = _blockdiff_min_file_size(src)
        # Size check is ``<= threshold`` → full copy. 1 byte keeps 16 MiB on
        # the blockdiff path that the libcephfs test calls directly.
        _set_blockdiff_min_file_size(src, 1)

        src.exec_command(sudo=True, cmd=f"mkdir -p {src_base}/{shrink_dir}")
        src.exec_command(
            sudo=True,
            cmd=f"dd if=/dev/urandom of={file_path} bs=4M count=1 conv=fsync",
        )
        for seek in (1, 2, 3):
            src.exec_command(
                sudo=True,
                cmd=(
                    f"dd if=/dev/urandom of={file_path} bs=4M count=1 "
                    f"seek={seek} conv=notrunc,fsync"
                ),
            )
        fs_mirroring_utils.add_path_for_mirroring(src, source_fs, mirror_path)

        fs_mirroring_utils.sync_and_verify_snapshot(
            source_client=src,
            target_client=tgt,
            source_mount=src_base,
            dir_name=shrink_dir,
            snap_name="snap1",
            source_fs=source_fs,
            target_fs=target_fs,
            mirror_path=mirror_path,
        )

        src.exec_command(sudo=True, cmd=f"truncate -s {shrunk_size} {file_path}")
        src.exec_command(sudo=True, cmd=f"truncate -s {full_size} {file_path}")
        src.exec_command(sudo=True, cmd="sync")

        fs_mirroring_utils.sync_and_verify_snapshot(
            source_client=src,
            target_client=tgt,
            source_mount=src_base,
            dir_name=shrink_dir,
            snap_name="snap2",
            source_fs=source_fs,
            target_fs=target_fs,
            mirror_path=mirror_path,
        )

        src_snap = f"{src_base}/{shrink_dir}/.snap/snap2/{file_name}"
        tgt_snap = f"{tgt_base}/{shrink_dir}/.snap/snap2/{file_name}"
        source_state = _snapshot_file_state(src, src_snap)
        dest_state = _snapshot_file_state(tgt, tgt_snap)
        src_tail = _nonzero_span(src, src_snap, shrunk_size, tail)
        tgt_tail = _nonzero_span(tgt, tgt_snap, shrunk_size, tail)
        log.info(
            "partial truncate regrow: source=%s dest=%s src_tail_nz=%s tgt_tail_nz=%s",
            source_state,
            dest_state,
            src_tail,
            tgt_tail,
        )
        if source_state != dest_state or dest_state[1] != full_size:
            raise CommandFailed(
                "IBMCEPH-23403 size/digest mismatch: "
                f"source={source_state} dest={dest_state}"
            )
        if src_tail != 0 or tgt_tail != 0:
            raise CommandFailed(
                f"IBMCEPH-23403 stale tail: source_nonzero={src_tail} "
                f"peer_nonzero={tgt_tail} over [{shrunk_size},{full_size})"
            )
        log.info("SCENARIO 5 PASSED: IBMCEPH-23403 partial truncate then regrow")
        return mirror_path
    finally:
        if previous_min is not None:
            try:
                _set_blockdiff_min_file_size(src, previous_min)
            except Exception as exc:
                log.warning(
                    "Failed to restore cephfs_mirror_blockdiff_min_file_size: %s",
                    exc,
                )


def _run_hole_object_create(
    fs_mirroring_utils, src, tgt, src_base, tgt_base, source_fs, target_fs, dirs
):
    """IBMCEPH-19433 — object created in a hole between snapshots."""
    hole_dir = dirs["hole"]
    mirror_path = f"/{hole_dir}"
    file_name = "hole.bin"
    file_path = f"{src_base}/{hole_dir}/{file_name}"
    chunk_off = 32 * 1024 * 1024
    chunk_len = 1024 * 1024

    log.info("=" * 60)
    log.info("SCENARIO 6: IBMCEPH-19433 object created between snapshots")
    log.info("=" * 60)

    src.exec_command(sudo=True, cmd=f"mkdir -p {src_base}/{hole_dir}")
    src.exec_command(sudo=True, cmd=f"truncate -s 64M {file_path}")
    src.exec_command(
        sudo=True,
        cmd=f"dd if=/dev/urandom of={file_path} bs=1M count=1 conv=notrunc,fsync",
    )
    src.exec_command(sudo=True, cmd=f"touch -m -d '{_MTIME_SNAP_A}' {file_path}")
    fs_mirroring_utils.add_path_for_mirroring(src, source_fs, mirror_path)

    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=hole_dir,
        snap_name="snap_a",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    src.exec_command(
        sudo=True,
        cmd=(
            f"dd if=/dev/urandom of={file_path} bs=1M seek=32 count=1 "
            f"conv=notrunc,fsync"
        ),
    )
    src.exec_command(sudo=True, cmd=f"touch -m -d '{_MTIME_SNAP_B}' {file_path}")

    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=hole_dir,
        snap_name="snap_b",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    src_snap = f"{src_base}/{hole_dir}/.snap/snap_b/{file_name}"
    tgt_snap = f"{tgt_base}/{hole_dir}/.snap/snap_b/{file_name}"
    source_state = _snapshot_file_state(src, src_snap)
    dest_state = _snapshot_file_state(tgt, tgt_snap)
    src_chunk = _nonzero_span(src, src_snap, chunk_off, chunk_len)
    tgt_chunk = _nonzero_span(tgt, tgt_snap, chunk_off, chunk_len)
    log.info(
        "hole fill: source=%s dest=%s src_chunk_nz=%s tgt_chunk_nz=%s",
        source_state,
        dest_state,
        src_chunk,
        tgt_chunk,
    )
    if source_state != dest_state:
        raise CommandFailed(
            f"IBMCEPH-19433 digest mismatch: source={source_state} dest={dest_state}"
        )
    if src_chunk == 0 or tgt_chunk != src_chunk:
        raise CommandFailed(
            f"IBMCEPH-19433 missing new object: source_nonzero={src_chunk} "
            f"peer_nonzero={tgt_chunk} at [{chunk_off},{chunk_off + chunk_len})"
        )
    log.info("SCENARIO 6 PASSED: IBMCEPH-19433 hole object create")
    return mirror_path


def _seed_huge_snapdiff(client, directory):
    """LibCephFS.prepareHugeSnapDiff seed: 6 edge names + file0..file9999."""
    script = (
        "import pathlib\n"
        f"root = pathlib.Path({directory!r})\n"
        "root.mkdir(parents=True, exist_ok=True)\n"
        "payload = b'hello world'\n"
        "for name in ('aaaaA', 'aaaaB', 'aaaaD', 'zzzzA', 'zzzzB', 'zzzzD'):\n"
        "    (root / name).write_bytes(payload)\n"
        "for index in range(10000):\n"
        "    (root / f'file{index}').write_bytes(payload)\n"
        "print('seeded', 10006)\n"
    )
    client.exec_command(sudo=True, cmd=f"python3 -c {json.dumps(script)}")


def _assert_huge_snapdiff_snap2(client, snap_dir):
    """Peer/primary snap2 must match HugeSnapDiffSmallDelta's expected tree."""
    script = (
        "import pathlib\n"
        f"root = pathlib.Path({snap_dir!r})\n"
        "names = {path.name for path in root.iterdir()}\n"
        "bulk = [name for name in names if name.startswith('file')]\n"
        "unchanged = b'hello world'\n"
        "changed = b'hello world2'\n"
        "problems = []\n"
        "if 'aaaaB' in names or 'zzzzB' in names:\n"
        "    problems.append('deleted name still present')\n"
        "for name in ('aaaaA', 'zzzzA', 'file0', 'file9999'):\n"
        "    if name not in names:\n"
        "        problems.append(f'missing {name}')\n"
        "    elif (root / name).read_bytes() != unchanged:\n"
        "        problems.append(f'{name} content')\n"
        "for name in ('aaaaC', 'aaaaD', 'zzzzC', 'zzzzD'):\n"
        "    if name not in names:\n"
        "        problems.append(f'missing {name}')\n"
        "    elif (root / name).read_bytes() != changed:\n"
        "        problems.append(f'{name} content')\n"
        "if len(bulk) != 10000:\n"
        "    problems.append(f'bulk count {len(bulk)}')\n"
        "if len(names) != 10006:\n"
        "    problems.append(f'name count {len(names)}')\n"
        "print('OK' if not problems else '; '.join(problems))\n"
    )
    out, _ = client.exec_command(sudo=True, cmd=f"python3 -c {json.dumps(script)}")
    result = (out or "").strip().splitlines()[-1]
    if result != "OK":
        raise CommandFailed(
            f"HugeSnapDiffSmallDelta snap2 mismatch at {snap_dir}: {result}"
        )
    log.info("HugeSnapDiffSmallDelta snap2 OK at %s", snap_dir)


def _run_dirfrag_split(
    fs_mirroring_utils,
    fs_util_ceph1,
    src,
    tgt,
    src_base,
    tgt_base,
    source_fs,
    target_fs,
    dirs,
):
    """IBMCEPH-23400 — LibCephFS.HugeSnapDiffSmallDelta.

    10000 unchanged bulk files. Between snap1 and snap2: unlink aaaaB and
    zzzzB, create aaaaC and zzzzC, rewrite aaaaD and zzzzD. The bug was a
    client readdir loop on that small delta once the directory was
    fragmented. Sync must reach idle and snap2 must match on the peer.
    """
    split_dir = dirs["split"]
    mirror_path = f"/{split_dir}"
    abs_dir = f"{src_base}/{split_dir}"

    log.info("=" * 60)
    log.info("SCENARIO 7: IBMCEPH-23400 HugeSnapDiffSmallDelta")
    log.info("=" * 60)

    _seed_huge_snapdiff(src, abs_dir)
    fs_mirroring_utils.add_path_for_mirroring(src, source_fs, mirror_path)
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=split_dir,
        snap_name="snap1",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
        timeout=1800,
    )

    src.exec_command(sudo=True, cmd=f"rm -f {abs_dir}/aaaaB {abs_dir}/zzzzB")
    _write_file(src, f"{abs_dir}/aaaaC", "hello world2")
    _write_file(src, f"{abs_dir}/aaaaD", "hello world2")
    _write_file(src, f"{abs_dir}/zzzzC", "hello world2")
    _write_file(src, f"{abs_dir}/zzzzD", "hello world2")

    src.exec_command(sudo=True, cmd="ceph crash archive-all", check_ec=False)
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=split_dir,
        snap_name="snap2",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
        timeout=1800,
    )
    _assert_no_new_crashes(fs_util_ceph1, src, "IBMCEPH-23400 HugeSnapDiffSmallDelta")

    _assert_huge_snapdiff_snap2(src, f"{abs_dir}/.snap/snap2")
    _assert_huge_snapdiff_snap2(tgt, f"{tgt_base}/{split_dir}/.snap/snap2")
    log.info("SCENARIO 7 PASSED: IBMCEPH-23400 HugeSnapDiffSmallDelta")
    return mirror_path


def _run_name_delta(
    fs_mirroring_utils,
    fs_util_ceph1,
    src,
    tgt,
    src_base,
    tgt_base,
    source_fs,
    target_fs,
    dirs,
):
    """IBMCEPH-22969 — deleted name, created name, and new hardlink."""
    names_dir = dirs["names"]
    mirror_path = f"/{names_dir}"
    abs_dir = f"{src_base}/{names_dir}"
    src_bytes = "keep-me\n"

    log.info("=" * 60)
    log.info("SCENARIO 8: IBMCEPH-22969 snapdiff delete, create, hardlink")
    log.info("=" * 60)

    src.exec_command(sudo=True, cmd=f"mkdir -p {abs_dir}/keep")
    _write_file(src, f"{abs_dir}/a", "gone\n")
    _write_file(src, f"{abs_dir}/b", "b\n")
    _write_file(src, f"{abs_dir}/c", "c\n")
    _write_file(src, f"{abs_dir}/keep/src", src_bytes)
    fs_mirroring_utils.add_path_for_mirroring(src, source_fs, mirror_path)
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=names_dir,
        snap_name="snap_a",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )

    src.exec_command(sudo=True, cmd=f"rm -f {abs_dir}/a")
    _write_file(src, f"{abs_dir}/d", "created\n")
    src.exec_command(sudo=True, cmd=f"ln {abs_dir}/keep/src {abs_dir}/link")

    src.exec_command(sudo=True, cmd="ceph crash archive-all", check_ec=False)
    fs_mirroring_utils.sync_and_verify_snapshot(
        source_client=src,
        target_client=tgt,
        source_mount=src_base,
        dir_name=names_dir,
        snap_name="snap_b",
        source_fs=source_fs,
        target_fs=target_fs,
        mirror_path=mirror_path,
    )
    _assert_no_new_crashes(fs_util_ceph1, src, "IBMCEPH-22969 name-delta snap_b")

    peer_snap = f"{tgt_base}/{names_dir}/.snap/snap_b"
    peer_names = set(_list_dir(tgt, peer_snap))
    expected = {"b", "c", "d", "keep", "link"}
    if peer_names != expected:
        raise CommandFailed(
            f"IBMCEPH-22969 peer names {sorted(peer_names)} != {sorted(expected)}"
        )
    if _path_exists(tgt, f"{peer_snap}/a"):
        raise CommandFailed("IBMCEPH-22969 deleted name 'a' still on peer snap_b")
    linked = _read_file(tgt, f"{peer_snap}/link")
    if linked != src_bytes:
        raise CommandFailed(
            f"IBMCEPH-22969 hardlink content {linked!r} != {src_bytes!r}"
        )
    log.info("SCENARIO 8 PASSED: IBMCEPH-22969 name delta")
    return mirror_path


def run(ceph_cluster, **kw):
    """
    validate_snapdiff_blockdiff_scenarios (CEPH-83633198)

    Validate pure-truncate, empty-clones (IBMCEPH-21571), sparse-file,
    directory-rename, intra-object shrink (IBMCEPH-23403), hole-object
    create (IBMCEPH-19433), dirfrag split (IBMCEPH-23400), and snapdiff
    name delta (IBMCEPH-22969).

    Returns:
        0 on success, 1 on failure, -1 if skipped (RHCS < 10.0).
    """
    log.info("POLARION  : CEPH-83633198")
    log.info("TESTCASE : validate_snapdiff_blockdiff_scenarios")
    config = kw.get("config") or {}
    if CephfsMirroringUtils.skip_if_rhcs_below(config, "10.0"):
        log.info(
            "Skipping test: requires Ceph version >= 10.0 (rhbuild=%s)",
            config.get("rhbuild"),
        )
        return -1

    source_clients = None
    target_clients = None
    source_fs = None
    target_fs = None
    fuse_src = None
    fuse_tgt = None
    fs_mirroring_utils = None
    peer_uuid = None
    target_user = "mirror_remote"
    target_site_name = "remote_site"
    mirroring_paths = []
    dirs = None
    md5_clients = []

    try:
        ceph_cluster_dict = kw.get("ceph_cluster_dict")
        test_data = kw.get("test_data")
        erasure = (
            FsUtils.get_custom_config_value(test_data, "erasure")
            if test_data
            else False
        )

        fs_util_ceph1 = FsUtils(ceph_cluster_dict.get("ceph1"), test_data=test_data)
        fs_util_ceph2 = FsUtils(ceph_cluster_dict.get("ceph2"), test_data=test_data)
        fs_mirroring_utils = CephfsMirroringUtils(
            ceph_cluster_dict.get("ceph1"), ceph_cluster_dict.get("ceph2")
        )

        build = config.get("build", config.get("rhbuild"))
        source_clients = ceph_cluster_dict.get("ceph1").get_ceph_objects("client")
        target_clients = ceph_cluster_dict.get("ceph2").get_ceph_objects("client")

        if not source_clients or not target_clients:
            log.error(
                "This test requires at least 1 client node on both ceph1 and ceph2."
            )
            return 1

        fs_util_ceph1.prepare_clients(source_clients, build)
        fs_util_ceph2.prepare_clients(target_clients, build)
        fs_util_ceph1.auth_list(source_clients)
        fs_util_ceph2.auth_list(target_clients)

        source_fs = "cephfs" if not erasure else "cephfs-ec"
        target_fs = "cephfs" if not erasure else "cephfs-ec"
        for fs_util, client, fs_name in [
            (fs_util_ceph1, source_clients[0], source_fs),
            (fs_util_ceph2, target_clients[0], target_fs),
        ]:
            if not fs_util.get_fs_info(client, fs_name):
                fs_util.create_fs(client, fs_name)
            fs_util.wait_for_mds_process(client, fs_name)

        log.info("Deploy CephFS mirroring")
        token = fs_mirroring_utils.deploy_cephfs_mirroring(
            source_fs,
            source_clients[0],
            target_fs,
            target_clients[0],
            target_user,
            target_site_name,
        )
        if not token:
            raise CommandFailed(
                "CephFS mirroring deploy failed (no bootstrap token returned)"
            )
        peer_uuid = fs_mirroring_utils.get_peer_uuid_by_name(
            source_clients[0], source_fs
        )

        # Soft check: default is 16 MiB; cluster may override — log, don't hard-fail.
        out, _ = source_clients[0].exec_command(
            sudo=True,
            cmd=(
                "ceph config get client.cephfs-mirror "
                "cephfs_mirror_blockdiff_min_file_size"
            ),
        )
        actual_min = int(out.strip())
        if actual_min != _BLOCKDIFF_MIN_SIZE:
            log.warning(
                "cephfs_mirror_blockdiff_min_file_size is %s (expected default %s); "
                "continuing with cluster value",
                actual_min,
                _BLOCKDIFF_MIN_SIZE,
            )
        else:
            log.info(
                "Verified cephfs_mirror_blockdiff_min_file_size=%s (16 MiB)",
                actual_min,
            )

        mounting_dir = "".join(
            random.choice(string.ascii_lowercase + string.digits) for _ in range(10)
        )
        dir_suffix = "".join(
            random.choice(string.ascii_lowercase + string.digits) for _ in range(6)
        )
        dirs = _scenario_dirs(dir_suffix)
        scenario_dir_names = _scenario_dir_names(dirs)
        fuse_src = f"/mnt/cephfs_fuse{mounting_dir}_primary/"
        fuse_tgt = f"/mnt/cephfs_fuse{mounting_dir}_secondary/"

        log.info("FUSE-mount primary and secondary")
        source_clients[0].exec_command(sudo=True, cmd=f"mkdir -p {fuse_src}")
        target_clients[0].exec_command(sudo=True, cmd=f"mkdir -p {fuse_tgt}")
        fs_util_ceph1.fuse_mount(
            [source_clients[0]],
            fuse_src,
            extra_params=f" --client_fs {source_fs}",
        )
        fs_util_ceph2.fuse_mount(
            [target_clients[0]],
            fuse_tgt,
            extra_params=f" --client_fs {target_fs}",
        )

        src = source_clients[0]
        tgt = target_clients[0]
        src_base = fuse_src.rstrip("/")
        tgt_base = fuse_tgt.rstrip("/")

        for client in (src, tgt):
            client.upload_file(
                sudo=True,
                src=_MD5SUM_SRC,
                dst=_MD5SUM_DST,
            )
            md5_clients.append(client)

        # Run all scenarios; collect per-scenario failures instead of aborting early.
        scenario_failures = []
        scenarios = [
            (
                "pure_truncate",
                lambda: _run_pure_truncate(
                    fs_mirroring_utils,
                    src,
                    tgt,
                    src_base,
                    tgt_base,
                    source_fs,
                    target_fs,
                    dirs,
                ),
            ),
            (
                "empty_clones",
                lambda: _run_empty_clones(
                    fs_mirroring_utils,
                    fs_util_ceph1,
                    src,
                    tgt,
                    src_base,
                    source_fs,
                    target_fs,
                    dirs,
                ),
            ),
            (
                "sparse_file_sync",
                lambda: _run_sparse_file_sync(
                    fs_mirroring_utils,
                    src,
                    tgt,
                    src_base,
                    source_fs,
                    target_fs,
                    dirs,
                ),
            ),
            (
                "directory_rename",
                lambda: _run_directory_rename(
                    fs_mirroring_utils,
                    src,
                    tgt,
                    src_base,
                    tgt_base,
                    source_fs,
                    target_fs,
                    dirs,
                ),
            ),
            (
                "intra_object_shrink",
                lambda: _run_intra_object_shrink(
                    fs_mirroring_utils,
                    src,
                    tgt,
                    src_base,
                    tgt_base,
                    source_fs,
                    target_fs,
                    dirs,
                ),
            ),
            (
                "hole_object_create",
                lambda: _run_hole_object_create(
                    fs_mirroring_utils,
                    src,
                    tgt,
                    src_base,
                    tgt_base,
                    source_fs,
                    target_fs,
                    dirs,
                ),
            ),
            (
                "huge_snapdiff_small_delta",
                lambda: _run_dirfrag_split(
                    fs_mirroring_utils,
                    fs_util_ceph1,
                    src,
                    tgt,
                    src_base,
                    tgt_base,
                    source_fs,
                    target_fs,
                    dirs,
                ),
            ),
            (
                "name_delta",
                lambda: _run_name_delta(
                    fs_mirroring_utils,
                    fs_util_ceph1,
                    src,
                    tgt,
                    src_base,
                    tgt_base,
                    source_fs,
                    target_fs,
                    dirs,
                ),
            ),
        ]
        for name, runner in scenarios:
            try:
                mirroring_paths.append(runner())
            except Exception as exc:
                log.error("Scenario %s FAILED: %s", name, exc)
                log.error(traceback.format_exc())
                scenario_failures.append((name, str(exc)))

        if scenario_failures:
            summary = "; ".join(f"{n}: {e}" for n, e in scenario_failures)
            raise CommandFailed(f"Scenario failures: {summary}")

        log.info("=" * 60)
        log.info(
            "ALL SNAPDIFF/BLOCKDIFF SCENARIOS PASSED "
            "(truncate + empty-clones/21571 + sparse + directory-rename + "
            "23403 + 19433 + 23400 + 22969)"
        )
        log.info("=" * 60)
        return 0

    except Exception as e:
        log.error(e)
        log.error(traceback.format_exc())
        return 1

    finally:
        for client in md5_clients:
            try:
                client.exec_command(
                    sudo=True, cmd=f"rm -f {_MD5SUM_DST}", check_ec=False
                )
            except Exception as exc:
                log.debug("md5sum_script cleanup skipped: %s", exc)

        if config.get("cleanup", True):
            log.info("Cleanup")
            scenario_dir_names = _scenario_dir_names(dirs) if dirs else []
            try:
                if source_clients and fuse_src and scenario_dir_names:
                    _cleanup_scenario_dirs(
                        source_clients[0],
                        fuse_src,
                        scenario_dir_names,
                        fs_mirroring_utils=fs_mirroring_utils,
                        source_fs=source_fs,
                        remove_from_mirror=True,
                    )
            except Exception as exc:
                log.warning("Primary scenario-dir cleanup failed: %s", exc)

            try:
                if target_clients and fuse_tgt and scenario_dir_names:
                    _cleanup_scenario_dirs(
                        target_clients[0],
                        fuse_tgt,
                        scenario_dir_names,
                        remove_from_mirror=False,
                    )
            except Exception as exc:
                log.warning("Secondary scenario-dir cleanup failed: %s", exc)

            try:
                if fs_mirroring_utils and source_clients and source_fs:
                    paths = list(mirroring_paths) or [
                        f"/{name}" for name in scenario_dir_names
                    ]
                    for mpath in paths:
                        try:
                            fs_mirroring_utils.remove_path_from_mirroring(
                                source_clients[0], source_fs, mpath
                            )
                        except Exception as exc:
                            log.debug(
                                "Mirror path removal for %s skipped: %s", mpath, exc
                            )
            except Exception as exc:
                log.warning("Mirror path cleanup failed: %s", exc)

            # Use cached peer_uuid only — get_peer_uuid_by_name retries ~4 minutes.
            try:
                if (
                    fs_mirroring_utils
                    and source_clients
                    and target_clients
                    and source_fs
                    and target_fs
                    and peer_uuid
                ):
                    fs_mirroring_utils.destroy_cephfs_mirroring(
                        source_fs,
                        source_clients[0],
                        target_fs,
                        target_clients[0],
                        target_user,
                        peer_uuid,
                    )
            except Exception as exc:
                log.warning("Destroy mirroring failed: %s", exc)

            for client, mnt in [
                (source_clients[0] if source_clients else None, fuse_src),
                (target_clients[0] if target_clients else None, fuse_tgt),
            ]:
                try:
                    _safe_umount_and_rm(client, mnt)
                except Exception as exc:
                    log.warning("Unmount/cleanup %s failed: %s", mnt, exc)

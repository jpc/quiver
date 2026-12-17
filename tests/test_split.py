"""pack splits files bigger than frame_cap into frames that stay one tar member."""
import io, os, subprocess, tarfile

import blake3
import polars as pl
import pytest

import quiver
from quiver.exec import blocks

CAP = 1 << 20


@pytest.fixture(scope="module")
def bvm():
    return blocks.default_bvm()


def _tree(root):
    os.makedirs(f"{root}/d")
    half = os.urandom(300_000)
    want = {"d/big": (half + b"x" * 300_000) * 20 + b"tail",        # mixed, odd size
            "huge": os.urandom(9 * CAP),                            # incompressible, exact multiple
            "a" * 120: b"long name " * 400_000,                     # GNU longname header
            "edge": b"e" * CAP, "edge1": b"f" * (CAP + 1)}
    want.update({f"d/s{i:03d}": b"%d" % i * (i * 50) for i in range(300)})
    for p, b in want.items():
        with open(f"{root}/{p}", "wb") as f:
            f.write(b)
    os.link(f"{root}/huge", f"{root}/d/zlink"); want["d/zlink"] = want["huge"]
    os.symlink("huge", f"{root}/sy")
    return want


def _read(root, paths):
    return {p: open(f"{root}/{p}", "rb").read() for p in paths}


@pytest.mark.parametrize("tar", [True, False])
@pytest.mark.parametrize("j", [1, 16])
def test_split_roundtrip(bvm, tmp_path, tar, j):
    root, nk, un = (str(tmp_path / x) for x in ("t", "a.nock", "un"))
    want = _tree(root)
    blocks.pack_fs_c(root, nk, nk + ".wal", bvm, nworkers=j, frame_cap=CAP, tar_compat=tar)
    blocks.unpack_c(nk, un, bvm, nworkers=8)
    assert _read(un, want) == want and os.readlink(f"{un}/sy") == "huge"

    rows = {r["path"]: r for r in blocks.scan_nock(nk).iter_rows(named=True)}
    split = {p for p, r in rows.items() if r["frame"] == -4}
    assert split == {"d/big", "d/zlink", "a" * 120, "edge1"}         # d/zlink < huge: it is the file
    for p in split:                                                # digest of the WHOLE file
        assert rows[p]["digest"] == int.from_bytes(blake3.blake3(want[p]).digest(length=8), "little", signed=True)
    v = blocks.verify(nk)
    assert (v["checked"], v["mismatched"], v["undigested"], v["bad_frames"]) == (len(want) - 1, 0, 0, 0)

    a = quiver.open(nk)
    assert a.read("d/big") == want["d/big"]
    assert a.read("d/big", CAP - 10, 30) == want["d/big"][CAP - 10:CAP + 20]
    d = blocks.diff_trees(("fs", root), ("nock", nk), bvm)
    assert not d["changed"] and not d["added"] and not split & set(d["removed"])
    if tar:                                                        # plain tools see one ordinary tar
        data = subprocess.run(["zstd", "-dcq", nk], capture_output=True).stdout   # (exits 1: the index trailer)
        with tarfile.open(fileobj=io.BytesIO(data)) as tf:
            got = {m.name: tf.extractfile(m).read() for m in tf if not m.isdir() and not m.issym()}
        assert got == want


def test_split_incremental(bvm, tmp_path):
    root, nk, un = (str(tmp_path / x) for x in ("t", "a.nock", "un"))
    want = _tree(root)
    def pack():
        return blocks.pack_fs_c(root, nk, nk + ".wal", bvm, nworkers=8, frame_cap=CAP)
    assert pack()["packed"] == len(want) - 1
    r = pack()
    assert (r["packed"], r["unchanged"]) == (0, len(want) - 1)
    want["d/big"] = os.urandom(3 * CAP + 7)
    with open(f"{root}/d/big", "wb") as f:
        f.write(want["d/big"])
    r = pack()
    assert (r["packed"], r["unchanged"]) == (1, len(want) - 2)
    blocks.unpack_c(nk, un, bvm, nworkers=8)
    assert _read(un, want) == want
    assert blocks.verify(nk)["mismatched"] == 0


def test_verify_catches_damage_in_split_files(bvm, tmp_path):
    root, nk = str(tmp_path / "t"), str(tmp_path / "a.nock")
    _tree(root)
    blocks.pack_fs_c(root, nk, nk + ".wal", bvm, nworkers=8, frame_cap=CAP)
    r = blocks.scan_nock(nk).filter(pl.col("path") == "d/zlink").row(0, named=True)
    coff, clen = blocks._parse_extents(r["extents"])[4][:2]
    with open(nk, "r+b") as f:
        f.seek(coff + clen // 2); c = f.read(1); f.seek(-1, 1); f.write(bytes([c[0] ^ 1]))
    v = blocks.verify(nk)
    assert v["mismatched"] + v["bad_frames"] == 1 and v["bad"] == ["d/zlink"]


def test_verify_backup_split_files(bvm, tmp_path):
    """backup's split files carry chunk hashes instead of a whole-file digest."""
    root, out = str(tmp_path / "t"), str(tmp_path / "b.nock")
    want = _tree(root)
    blocks.backup(root, out, bvm, nworkers=8, shards=2, frame_cap=CAP)
    v = blocks.verify(out)
    assert (v["checked"], v["mismatched"], v["undigested"], v["bad_frames"]) == (len(want) - 1, 0, 0, 0)


def test_tight_memory_budget_does_not_deadlock(bvm, tmp_path, monkeypatch):
    monkeypatch.setenv("BVM_PACK_BUDGET_MB", "20")
    root, nk = str(tmp_path / "t"), str(tmp_path / "a.nock")
    _tree(root)
    for _ in range(3):
        blocks.pack_fs_c(root, nk, str(tmp_path / f"w{_}"), bvm, nworkers=32, frame_cap=CAP)
    assert blocks.verify(nk)["mismatched"] == 0


def test_zserve_split_member(bvm, tmp_path):
    from quiver.nock.zserve import Archive
    root, nk = str(tmp_path / "t"), str(tmp_path / "a.nock")
    want = _tree(root)
    blocks.pack_fs_c(root, nk, nk + ".wal", bvm, nworkers=8, frame_cap=CAP)
    a = Archive(nk)
    i = a.idx.filter(pl.col("path") == "d/big")["id"][0]
    assert a.member(i)[0] == want["d/big"]

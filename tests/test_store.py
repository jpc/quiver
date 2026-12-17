"""Store archives: `quiver pack --codec store`, --files-from, --max-bytes."""
import hashlib, os, random, signal, subprocess, sys, tarfile, time

import polars as pl
import pytest

from quiver.exec import blocks

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ENV = {**os.environ, "PYTHONPATH": REPO}


def _run(*args, ok=True, **kw):
    r = subprocess.run([sys.executable, "-m", "quiver.cli", *map(str, args)], capture_output=True,
                       text=True, env=ENV, **kw)
    assert (r.returncode == 0) == ok, f"{args}: rc={r.returncode}\n{r.stdout}\n{r.stderr}"
    return r.stdout + r.stderr


def _tree(root):
    """path -> (kind, content, mode, mtime): everything an archive must bring back."""
    d = {}
    for dp, dns, fns in os.walk(root):
        for n in dns + fns:
            p = os.path.join(dp, n); s = os.lstat(p); r = os.path.relpath(p, root)
            if os.path.islink(p):
                d[r] = ("l", os.readlink(p))
            elif os.path.isdir(p):
                d[r] = ("d", s.st_mode & 0o7777)
            else:
                d[r] = ("f", hashlib.md5(open(p, "rb").read()).hexdigest(), s.st_mode & 0o7777, int(s.st_mtime))
    return d


def _write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)


@pytest.fixture
def tree(tmp_path):
    rnd = random.Random(7)
    t = str(tmp_path / "tree")
    for n in (0, 1, 511, 512, 513, 4096, 300_000):
        _write(f"{t}/sizes/s{n}", rnd.randbytes(n))
    _write(f"{t}/big/a.bin", rnd.randbytes(9_000_001))            # streamed: over one window
    _write(f"{t}/big/b.bin", rnd.randbytes(4 << 20))
    for i in range(40):                                           # batched: one frame, many files
        _write(f"{t}/many/f{i:03d}", rnd.randbytes(50 + i * 731))
    _write(f"{t}/" + "long/" * 30 + "name.bin", b"L" * 900)       # > 100 bytes: GNU longname
    _write(f"{t}/żółć/日本.txt", "zażółć".encode())
    _write(f"{t}/packed.zst", b"\x28\xb5\x2f\xfd" + rnd.randbytes(5 << 20))   # looks like a zstd frame
    _write(f"{t}/small.zst", b"\x28\xb5\x2f\xfd" + b"not really")
    os.makedirs(f"{t}/emptydir")
    os.symlink("../big/a.bin", f"{t}/sizes/link")
    os.link(f"{t}/big/b.bin", f"{t}/hard.bin")
    os.chmod(f"{t}/sizes/s513", 0o755)
    return t


def _files(nk):
    return sorted(blocks.scan_nock(str(nk)).filter(pl.col("frame") >= 0)["path"].to_list())


@pytest.mark.parametrize("cap", [None, "12M"])
def test_store_roundtrip(bvm, tmp_path, tree, cap):
    nk = str(tmp_path / "o.nock")
    _run("pack", tree, nk, "--codec", "store", *(["--max-bytes", cap] if cap else []))
    files = blocks.store_files(nk)
    assert (len(files) > 1) == os.path.exists(nk + ".footer") == bool(cap)
    if cap:
        assert all(os.path.getsize(p) <= 12_000_000 for p in files)
    _run("unpack", nk, tmp_path / "un")
    assert _tree(tmp_path / "un") == _tree(tree)
    assert "'checked': " in _run("verify", nk)
    os.makedirs(tmp_path / "tar")                                 # stock tar, every piece on its own
    for p in files:
        subprocess.run(["tar", "xf", p, "-C", str(tmp_path / "tar")], check=True)
    assert _tree(tmp_path / "tar") == _tree(tree)
    assert not [p for p in os.listdir(tmp_path) if "partial" in p]


def test_store_verify_catches_damage(bvm, tmp_path, tree):
    nk = str(tmp_path / "o.nock")
    _run("pack", tree, nk, "--codec", "store")
    with tarfile.open(nk) as t:
        off = t.getmember("big/a.bin").offset_data
    with open(nk, "r+b") as f:
        f.seek(off + 5_000_000); b = f.read(1); f.seek(-1, 1); f.write(bytes([b[0] ^ 1]))
    r = blocks.verify(nk)
    assert r["mismatched"] == 1 and r["bad"] == ["big/a.bin"]


def test_store_changed_and_missing_files(bvm, tmp_path, tree):
    """A file that moves on between scan and copy: not indexed, and the archive is not published."""
    stat = blocks.select_tree(tree, bvm)
    _write(f"{tree}/many/f001", b"shorter")
    _write(f"{tree}/big/a.bin", b"x" * 9_000_001)                 # same size, new mtime
    os.remove(f"{tree}/sizes/s4096")
    os.rename(f"{tree}/big/b.bin", f"{tree}/big/gone"); os.remove(f"{tree}/hard.bin")
    nk = str(tmp_path / "o.nock")
    r = blocks.pack_store(tree, nk, bvm, stat=stat)
    bad = {"many/f001", "big/a.bin", "sizes/s4096", "big/b.bin", "hard.bin"}
    assert set(r["failed"]) == bad, r["failed"]
    assert not os.path.exists(nk) and r["out"] == nk + ".partial"
    _run("unpack", r["out"], tmp_path / "un")                     # what did work is all there
    want = {k: v for k, v in _tree(tree).items() if k not in bad | {"big/gone"}}
    assert _tree(tmp_path / "un") == want


def test_store_unreadable_exit_code(bvm, tmp_path, tree):
    if os.geteuid() == 0:
        pytest.skip("root reads everything")
    os.chmod(f"{tree}/many/f003", 0)
    out = _run("pack", tree, tmp_path / "o.nock", "--codec", "store", ok=False)
    assert "many/f003: Permission denied" in out and "Traceback" not in out
    os.chmod(f"{tree}/many/f003", 0o644)
    _run("pack", tree, tmp_path / "o.nock", "--codec", "store")   # a rerun replaces the .partial
    assert not os.path.exists(tmp_path / "o.nock.partial")


def test_replacing_stores_of_other_shapes(bvm, tmp_path, tree):
    """Same OUT, different layout each time: nothing of the previous store may survive."""
    nk = str(tmp_path / "o.nock"); want = _tree(tree)
    for k, args in enumerate((["--codec", "store", "--max-bytes", "12M"], ["--codec", "store"], [],
                              ["--codec", "store", "--max-bytes", "12M"], [], ["--codec", "store"], [])):
        _run("pack", tree, nk, *args)
        _run("unpack", nk, tmp_path / f"u{k}")
        assert _tree(tmp_path / f"u{k}") == want, args


def test_max_bytes_errors(bvm, tmp_path, tree):
    out = _run("pack", tree, tmp_path / "o.nock", "--codec", "store", "--max-bytes", "5M", ok=False)
    assert "big/a.bin" in out and "Traceback" not in out
    assert "--codec store" in _run("pack", tree, tmp_path / "o.nock", "--max-bytes", "5G", ok=False)
    from quiver.cli import _nbytes
    assert [_nbytes(s) for s in ("7", "1.5K", "120G", "128GiB", "2MB")] == [7, 1500, 120 * 10**9, 128 << 30, 2 * 10**6]


@pytest.mark.parametrize("codec", ["store", "zstd"])
def test_files_from(bvm, tmp_path, tree, codec):
    lst = tmp_path / "list"
    lst.write_text("many\nsizes/s513\nmany/f001\n./żółć/日本.txt\nsizes/s513\n" + f"{tree}/hard.bin\n")
    _run("pack", tree, tmp_path / "o.nock", "--codec", codec, "--files-from", lst)
    _run("unpack", tmp_path / "o.nock", tmp_path / "un")
    full = _tree(tree)
    want = {k: v for k, v in full.items()
            if k in ("many", "sizes", "sizes/s513", "żółć", "żółć/日本.txt", "hard.bin") or k.startswith("many/")}
    assert _tree(tmp_path / "un") == want


def test_files_from_inputs(bvm, tmp_path, tree):
    pl.DataFrame({"path": ["sizes/s1"], "size": [123456]}).write_parquet(tmp_path / "l.parquet")
    _run("pack", tree, tmp_path / "a.nock", "--codec", "store", "--files-from", tmp_path / "l.parquet")
    _run("pack", tree, tmp_path / "b.nock", "--codec", "store", "-0", "--files-from", "-", input="sizes/s1\0big\0")
    assert _files(tmp_path / "a.nock") == ["sizes/s1"]
    assert _files(tmp_path / "b.nock") == ["big/a.bin", "big/b.bin", "sizes/s1"]
    for bad in ("nope", "../etc/passwd", "/etc/passwd"):
        (tmp_path / "bad").write_text(bad + "\n")
        out = _run("pack", tree, tmp_path / "c.nock", "--files-from", tmp_path / "bad", ok=False)
        assert bad in out and "Traceback" not in out
    (tmp_path / "bad").write_text("")                             # an empty list is an empty archive
    _run("pack", tree, tmp_path / "e.nock", "--codec", "store", "--files-from", tmp_path / "bad")
    assert _files(tmp_path / "e.nock") == []


def test_dereference_matches_tar(bvm, tmp_path, tree):
    """A tree of absolute symlinks (to files, to directories, nested) == tar -ch of it."""
    links = tmp_path / "links"
    os.makedirs(links / "set")
    os.symlink(f"{tree}/many", links / "set/many")
    os.symlink(f"{tree}/sizes", links / "sizes")                  # contains a link of its own
    os.symlink(f"{tree}/big/a.bin", links / "set/a.bin")
    subprocess.run(f"tar chf {tmp_path}/t.tar -C {links} . && mkdir {tmp_path}/t && tar xf {tmp_path}/t.tar -C {tmp_path}/t",
                   shell=True, check=True)
    for codec in ("store", "zstd"):
        _run("pack", links, tmp_path / f"{codec}.nock", "--codec", codec, "--dereference")
        _run("unpack", tmp_path / f"{codec}.nock", tmp_path / codec)
        assert _tree(tmp_path / codec) == _tree(tmp_path / "t")
    os.symlink(links, links / "set/loop")
    assert "loop" in _run("pack", links, tmp_path / "l.nock", "--codec", "store", "--dereference", ok=False)


def test_serve_store(bvm, tmp_path, tree):
    from quiver.nock.zserve import Archive
    _run("pack", tree, tmp_path / "o.nock", "--codec", "store", "--max-bytes", "12M")
    a = Archive(str(tmp_path / "o.nock"))
    for i in range(a.idx.height):
        data, r = a.member(i)
        assert data == open(os.path.join(tree, r["path"]), "rb").read()


def test_store_ctrl_c_publishes_nothing(bvm, tmp_path):
    os.makedirs(tmp_path / "t")
    with open(tmp_path / "t/huge", "wb") as f:
        f.truncate(40 << 30)                                      # sparse: seconds of work, no disk yet
    p = subprocess.Popen([sys.executable, "-m", "quiver.cli", "pack", str(tmp_path / "t"), str(tmp_path / "o.nock"),
                          "--codec", "store"], env=ENV, stderr=subprocess.PIPE, text=True)
    end = time.time() + 60
    part = tmp_path / "o.nock.partial"
    while time.time() < end and not (part.exists() and part.stat().st_blocks > 0):
        time.sleep(0.02)
    p.send_signal(signal.SIGINT)
    err = p.communicate(timeout=20)[1]
    assert p.returncode == -signal.SIGINT and "Traceback" not in err
    assert not (tmp_path / "o.nock").exists()

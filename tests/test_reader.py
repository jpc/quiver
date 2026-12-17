"""quiver.open: reading files inside archives without unpacking them."""
import os, pickle, random, sqlite3

import pytest

import quiver
from test_store import _run, tree                                 # noqa: F401  (tree is a fixture)


def _archives(bvm, tmp_path, tree):
    _run("pack", tree, tmp_path / "store.nock", "--codec", "store")
    _run("pack", tree, tmp_path / "parts.nock", "--codec", "store", "--max-bytes", "12M")
    _run("pack", tree, tmp_path / "zstd.nock")
    _run("backup", tree, tmp_path / "split.nock", "--frame-cap-mb", "1")          # EXTENT members
    return [tmp_path / f"{k}.nock" for k in ("store", "parts", "zstd", "split")]


class _Remote:
    """Bytes behind read_at/size only, as an object store would offer."""
    def __init__(self, path):
        with open(path, "rb") as f:
            self._b = f.read()
        self.size, self.calls = len(self._b), 0

    def read_at(self, offset, length):
        self.calls += 1
        return self._b[offset:offset + length]


def test_reader(bvm, tmp_path, tree):
    rnd = random.Random(1)
    want = {os.path.relpath(os.path.join(d, f), tree): open(os.path.join(d, f), "rb").read()
            for d, _, fs in os.walk(tree) for f in fs if not os.path.islink(os.path.join(d, f))}
    for nk in _archives(bvm, tmp_path, tree):
        for src in (None, _Remote):
            with quiver.open(nk, source=src) as a:
                for p, data in want.items():
                    assert p in a and bytes(a.buffer(p)) == data == a.read(p), (nk, p)
                    for _ in range(5):
                        o, n = rnd.randrange(len(data) + 2), rnd.randrange(2_000_000)
                        assert a.read(p, o, n) == data[o:o + n], (nk, p, o, n)
                with pytest.raises(FileNotFoundError, match="nope"):
                    a.read("nope")
        a = quiver.open(nk, prefix="many/")
        assert a.files["path"].to_list() == sorted(k for k in want if k.startswith("many/"))
        assert pickle.loads(pickle.dumps(a)).read("many/f007") == want["many/f007"]


def test_reader_one_request_per_read(bvm, tmp_path, tree):
    _run("pack", tree, tmp_path / "s.nock", "--codec", "store")
    opened = []
    a = quiver.open(tmp_path / "s.nock", source=lambda p: opened.append(_Remote(p)) or opened[-1])
    a.read("big/a.bin", 0, 10)                                    # settles the codec
    n = opened[-1].calls
    a.read("big/a.bin", 7_000_000, 100_000)
    assert opened[-1].calls == n + 1


def test_reader_glob_and_buffer(bvm, tmp_path, tree):
    pa = pytest.importorskip("pyarrow")
    t = pa.table({"x": list(range(100_000))})
    os.makedirs(tmp_path / "t2")
    with pa.ipc.new_file(str(tmp_path / "t2/x.wsds"), t.schema) as w:
        w.write_table(t)
    _run("pack", tmp_path / "t2", tmp_path / "set0.nock", "--codec", "store")
    _run("pack", tree, tmp_path / "set1.nock", "--codec", "store", "--max-bytes", "12M")
    a = quiver.open(str(tmp_path / "set*"))                       # also matches .1, .footer
    assert len(a.paths) == 2 and "big/a.bin" in a
    before = pa.total_allocated_bytes()
    got = pa.ipc.open_file(a.buffer("x.wsds")).read_all()
    assert got.equals(t) and pa.total_allocated_bytes() - before < 100_000      # a view, not a copy


def test_reader_extract_sqlite(bvm, tmp_path):
    os.makedirs(tmp_path / "db/set")
    c = sqlite3.connect(tmp_path / "db/set/index.sqlite3")
    c.execute("create table t(x)"); c.executemany("insert into t values(?)", [(i,) for i in range(300_000)])
    c.commit(); c.close()
    for codec in ("store", "zstd"):
        _run("pack", tmp_path / "db", tmp_path / f"{codec}.nock", "--codec", codec)
        a = quiver.open(tmp_path / f"{codec}.nock")
        p = a.extract("set/index.sqlite3", str(tmp_path / f"cache-{codec}"))
        assert sqlite3.connect(p).execute("select count(*), sum(x) from t").fetchone() == (300_000, 299_999 * 150_000)
        ino = os.stat(p).st_ino
        assert a.extract("set/index.sqlite3", str(tmp_path / f"cache-{codec}")) == p and os.stat(p).st_ino == ino
        assert os.listdir(tmp_path / f"cache-{codec}/set") == ["index.sqlite3"]

"""quiver.nock.reader — read files inside archives without unpacking them.

    import quiver
    a = quiver.open("out.nock", prefix="speech/")      # a path, a glob, or a list of either
    a.files                                              # polars frame: path, size, mtime_ns
    a.buffer("speech/a.wsds")                          # store archive: zero-copy mmap view
    a.read("speech/a.wsds", offset, length)            # any archive: just these bytes
    a.extract("speech/index.sqlite3", "/local/cache")  # a real file, copied once

Store archives (`quiver pack --codec store`) keep every file as one contiguous range, so `buffer`
costs nothing and `read` is a single range request. Compressed archives work too: the frames
covering the range are decoded and kept in a byte-bounded cache.

REMOTE: pass `source`, a function path -> object with `size` and `read_at(offset, length)`, which
raises FileNotFoundError for a path that does not exist. Globs need a local filesystem.
"""
from __future__ import annotations

import mmap
import os
import threading
from collections import OrderedDict

import polars as pl

_ZMAGIC = b"\x28\xb5\x2f\xfd"
_WIN = 8 << 20


class LocalFile:
    """The default source: pread for ranges, one shared read-only mmap for `view`."""

    def __init__(self, path):
        self._fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
        self.size = os.fstat(self._fd).st_size
        self._mm = None
        self._lock = threading.Lock()

    def read_at(self, offset, length):
        out = []
        while length > 0:                                # one pread stops at 2 GB
            b = os.pread(self._fd, length, offset)
            if not b:
                break
            out.append(b); offset += len(b); length -= len(b)
        return out[0] if len(out) == 1 else b"".join(out)

    def view(self, offset, length):
        if not length:
            return memoryview(b"")
        with self._lock:
            if self._mm is None:
                self._mm = mmap.mmap(self._fd, self.size, prot=mmap.PROT_READ)
        return memoryview(self._mm)[offset:offset + length]

    def close(self):                                     # the mmap lives while a view of it does
        fd, self._fd = self._fd, -1
        if fd >= 0:
            os.close(fd)

    def __del__(self):
        if getattr(self, "_fd", -1) >= 0:
            self.close()


class _File:
    """seek/read over a source, for the footer code and the streaming decoder."""

    def __init__(self, src, start=0, end=None):
        self.src, self.start, self.pos = src, start, start
        self.end = src.size if end is None else end

    def seek(self, off, whence=0):
        self.pos = (self.start if whence == 0 else self.end) + off
        return self.pos - self.start

    def read(self, n=-1):
        n = self.end - self.pos if n < 0 else min(n, self.end - self.pos)
        b = self.src.read_at(self.pos, n) if n > 0 else b""
        self.pos += len(b)
        return b


class Archive:
    """See the module docstring. Safe to share between threads and to use after fork."""

    def __init__(self, paths, prefix=None, source=None, cache_bytes=256 << 20):
        import glob
        import zstandard
        if isinstance(paths, (str, os.PathLike)):
            paths = [paths]
        self._args = ([os.fspath(p) for p in paths], prefix, source, cache_bytes)
        self._zstd = zstandard
        self._open = source or LocalFile
        self._src, self._raw, self.paths = {}, {}, []
        self._cache, self._held, self._cap = OrderedDict(), 0, cache_bytes
        self._lock = threading.Lock()
        for p in self._args[0]:
            if source is not None or not glob.has_magic(p):
                self.paths.append(p); continue
            hit = sorted(glob.glob(p))                   # the pieces of a sharded store are not stores
            self.paths += [h for h in hit if not h.endswith((".footer", ".wal", ".partial"))
                           and not (h.rpartition(".")[2].isdigit() and h.rpartition(".")[0] in hit)]
        if not self.paths:
            raise FileNotFoundError(f"no archive matches {', '.join(self._args[0])}")
        self._load(prefix)

    def __reduce__(self):                                # spawn-started workers reopen it
        return Archive, self._args

    def _source(self, arch, shard):
        key = (arch, shard)
        with self._lock:
            s = self._src.get(key)
            if s is None:
                p = self.paths[arch]
                s = self._src[key] = self._open(p if shard == 0 else f"{p}.{shard}")
            return s

    def _footer(self, path):
        try:
            return self._open(path + ".footer")          # a sharded store keeps its index here
        except FileNotFoundError:
            return self._open(path)

    def _load(self, prefix):
        from . import nockidx
        keep, ext, hard = [], [], {}
        cols = ["path", "size", "mtime_ns", "coff", "clen", "in_off", "shard", "arch"]
        for k, p in enumerate(self.paths):
            for b in nockidx.iter_batches(_File(self._footer(p))):
                if prefix:
                    b = b.filter(pl.col("path").str.starts_with(prefix))
                if not b.height:
                    continue
                b = b.rename({"frame_coff": "coff", "frame_clen": "clen"}, strict=False)
                if "shard" not in b.columns:
                    b = b.with_columns(shard=pl.lit(0, pl.Int64))
                b = b.with_columns(arch=pl.lit(k, pl.Int64))
                fr = b["frame"]
                keep.append(b.filter(fr >= 0).select(cols))
                if (fr == -4).any():
                    ext.append(b.filter(fr == -4).select(cols + ["extents"]))
                if (fr == -3).any():
                    h = b.filter(fr == -3)
                    hard.update(zip(h["path"].to_list(), h["link"].to_list()))
        self._ext = {}
        for e in ext:
            self._ext.update(zip(e["path"].to_list(), e["extents"].to_list()))
            keep.append(e.select(cols))
        self._hard = hard
        ix = pl.concat(keep) if keep else pl.DataFrame(
            schema={c: pl.Utf8 if c == "path" else pl.Int64 for c in cols})
        self._ix = ix.unique(subset="path", keep="last").sort("path")
        self._path = self._ix["path"]

    @property
    def files(self):
        """Every regular file: path, size, mtime_ns (sorted by path)."""
        return self._ix.select("path", "size", "mtime_ns")

    def __len__(self):
        return self._ix.height

    def _find(self, path):
        i = self._path.search_sorted(path) if self._ix.height else 0
        if i < self._ix.height and self._path[i] == path:
            return self._ix.row(i, named=True)
        return None

    def __contains__(self, path):
        return self._find(path) is not None or path in self._hard

    def _row(self, path):
        r = self._find(path)
        if r is None and path in self._hard:
            r = self._find(self._hard[path])
        if r is None:
            raise FileNotFoundError(f"{path}: not a file in {', '.join(self.paths)}")
        return r

    def _is_raw(self, r):
        """One codec per archive, so the first bytes of any one frame settle it."""
        a = r["arch"]
        if a not in self._raw:
            self._raw[a] = self._source(a, r["shard"]).read_at(r["coff"], 4) != _ZMAGIC
        return self._raw[a]

    def _frame(self, arch, shard, coff, clen):
        key = (arch, shard, coff)
        with self._lock:
            if key in self._cache:
                self._cache.move_to_end(key)
                return self._cache[key]
        comp = self._source(arch, shard).read_at(coff, clen)
        raw = self._zstd.ZstdDecompressor().decompress(comp)
        with self._lock:
            if key not in self._cache and len(raw) <= self._cap:
                self._cache[key] = raw; self._held += len(raw)
                while self._held > self._cap:
                    self._held -= len(self._cache.popitem(last=False)[1])
        return raw

    def _extents(self, r):
        from ..exec.blocks import _parse_extents
        return _parse_extents(self._ext[r["path"]])

    def read(self, path, offset=0, length=None):
        """bytes [offset, offset+length) of a file, cut at its end like a normal read."""
        r = self._row(path)
        if offset < 0:
            raise ValueError("negative offset")
        n = max(0, r["size"] - offset)
        if length is not None:
            n = min(n, length)
        if n <= 0:
            return b""
        if r["path"] in self._ext:
            out = []
            for coff, clen, in_off, ln, out_off, shard in sorted(self._extents(r), key=lambda e: e[4]):
                a, b = max(offset, out_off), min(offset + n, out_off + ln)
                if a < b:
                    f = self._frame(r["arch"], shard, coff, clen)
                    out.append(f[in_off + a - out_off: in_off + b - out_off])
            data = b"".join(out)
        elif self._is_raw(r):
            data = self._source(r["arch"], r["shard"]).read_at(r["coff"] + r["in_off"] + offset, n)
        else:
            f = self._frame(r["arch"], r["shard"], r["coff"], r["clen"])
            data = f[r["in_off"] + offset: r["in_off"] + offset + n]
        if len(data) != n:
            raise EOFError(f"{path}: got {len(data)} of {n} bytes at {offset}; truncated archive?")
        return data

    def buffer(self, path):
        """The whole file as a read-only buffer. Local store archives: a view of the mmapped
        archive, no copy (pyarrow.ipc.open_file takes it directly). Otherwise the bytes."""
        r = self._row(path)
        if r["path"] not in self._ext and r["size"] and self._is_raw(r):
            s = self._source(r["arch"], r["shard"])
            if hasattr(s, "view"):
                v = s.view(r["coff"] + r["in_off"], r["size"])
                if len(v) != r["size"]:
                    raise EOFError(f"{path}: the archive is truncated")
                return v
        return memoryview(self.read(path))

    def _chunks(self, r):
        if r["path"] in self._ext or self._is_raw(r):
            for o in range(0, r["size"], _WIN):
                yield self.read(r["path"], o, _WIN)
            return
        z = self._zstd.ZstdDecompressor().stream_reader(     # a frame may exceed memory: stream it
            _File(self._source(r["arch"], r["shard"]), r["coff"], r["coff"] + r["clen"]))
        skip, left = r["in_off"], r["size"]
        while left:
            b = z.read(min(_WIN, skip + left))
            if not b:
                raise EOFError(f"{r['path']}: the archive is truncated")
            if skip:
                d = min(skip, len(b)); skip -= d; b = b[d:]
            left -= len(b)
            yield b

    def extract(self, path, cache_dir):
        """Copy one file to cache_dir/path and return that path, for readers that need a real file
        (sqlite3). An existing copy with the same size and mtime is reused; concurrent callers are
        safe because the copy is renamed into place when complete."""
        r = self._row(path)
        if os.path.isabs(path) or ".." in path.split("/"):
            raise ValueError(f"{path}: refusing to write outside {cache_dir}")
        dst = os.path.join(cache_dir, path)
        try:
            s = os.stat(dst)
            if s.st_size == r["size"] and s.st_mtime_ns == r["mtime_ns"]:
                return dst
        except FileNotFoundError:
            pass
        os.makedirs(os.path.dirname(dst) or ".", exist_ok=True)
        tmp = f"{dst}.{os.getpid()}.{threading.get_ident()}.tmp"
        try:
            with open(tmp, "wb") as f:
                for b in self._chunks(r):
                    f.write(b)
            os.utime(tmp, ns=(r["mtime_ns"], r["mtime_ns"]))
            os.replace(tmp, dst)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)
        return dst

    def close(self):
        for s in self._src.values():
            if hasattr(s, "close"):
                s.close()
        self._src.clear(); self._cache.clear(); self._held = 0

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()

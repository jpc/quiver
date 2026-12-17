"""quiver CLI — the BLOCKS engine (docs/BLOCKS.md, docs/DATAFLOW.md).

One persistent C executor (bvm: SCAN / DECODE / COPY, built on demand from bvm.c) driven
by a Python planner (blocks.py). Verbs:

    recompress OUT IN...     foreign .tar/.tar.zstd... -> one chunked nock (multi-source)
    pack ROOT OUT            filesystem tree -> nock, incremental via a WAL; --codec store writes a
                             plain tar whose files can be read in place (quiver.open)
    unpack ARCHIVE DEST      nock -> filesystem (--glob subset, --workers frame-parallel)
    extract ARCHIVE DEST     unpack restricted to --glob (random-access member subset)
    diff A B                 streaming tree diff (fs/fs, or tar:/nock: specs)
    sync SRC DST             rsync — local, or networked+encrypted (--host/--ctrl/--data)
    scan PATH                nock: member count/listing; dir: du summary
    du PATH                  apparent size + file count
    dust [PATH]              largest dirs/files as a tree with usage bars (like du-dust)
    rm PATH                  parallel delete
    cp SRC DST               parallel recursive copy (mode+mtime preserved)
    serve ARCHIVE            browse a nock over HTTP

Ctrl-C stops quietly; set QUIVER_DEBUG=1 to see where every thread was.
"""
import argparse
import os
import sys

from . import interrupt                 # polars & co. load inside _main: they take a while, and
                                        # Ctrl-C has to be handled by then


def _spec(s):
    """'tar:PATH' | 'nock:PATH' | 'fs:PATH' | PATH -> (kind, path); bare path = fs/nock."""
    for k in ("tar", "nock", "fs"):
        if s.startswith(k + ":"):
            return (k, s[len(k) + 1:])
    return ("nock" if s.endswith((".nock", ".tar.zstd")) and os.path.isfile(s) else "fs", s)


def _expand(pattern):
    """A nock 'set' is just a glob: expand PATTERN to the matching nock files (sorted).
    Replaces the .nockset manifest — several nocks are unioned by reading their footers."""
    import glob
    return sorted(glob.glob(pattern)) or ([pattern] if os.path.exists(pattern) else [])


def _nbytes(s):
    """'500', '120G' (decimal), '128GiB' (binary) -> bytes."""
    import re
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([KMGT]?)(i?)B?", s.strip(), re.I)
    if not m or (m[3] and not m[2]):
        raise argparse.ArgumentTypeError(f"not a size: {s!r} (try 120G or 128GiB)")
    n = int(float(m[1]) * (1024 if m[3] else 1000) ** " KMGT".index(m[2].upper() or " "))
    if n < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return n


def _shard_ex(out, n):
    from .exec.blocks import shard_paths
    ps = shard_paths(out, n)                            # one STORE: out, out.1, ... + sidecar
    return f"{ps[0]} .. {ps[-1]} + {out}.footer" if n > 1 else ps[0]


def _du(path, cmd="du", xdev=False):
    from .dust import check_root, report_errors
    from .exec import blocks
    from .progress import Progress
    check_root(cmd, path)
    errors = []
    with Progress(os.path.abspath(path)) as pg:             # draws only when stderr is a terminal
        nb, nf = blocks.du(path, progress=pg, xdev=xdev, errors=errors)
    print(f"{nf:,} files  {nb/1e9:.3f} GB")
    if report_errors(cmd, errors):                          # a partial total, but still a total
        sys.exit(1)


def main(argv=None):
    interrupt.install()
    try:
        return _main(argv)
    finally:
        interrupt.uninstall()


def _main(argv=None):
    import polars as pl
    from .exec import blocks
    p = argparse.ArgumentParser(prog="quiver", description="BLOCKS archive/sync engine",
                                epilog="QUIVER_DEBUG=1: show thread tracebacks on Ctrl-C")
    p.add_argument("-j", "--workers", type=int, default=16)
    sub = p.add_subparsers(dest="cmd", required=True)

    a = sub.add_parser("recompress", help="foreign tar(.zstd) -> chunked nock")
    a.add_argument("out"); a.add_argument("inputs", nargs="+")
    a.add_argument("-L", "--level", type=int, default=6)
    a.add_argument("--frame-mb", type=float, default=1.0)
    a.add_argument("--no-tar-headers", action="store_true",
                   help="strip tar headers (smaller; data section is no longer a tar)")
    a.add_argument("--shards", type=int, metavar="N",
                   help="fan frames round-robin into N shard nocks (OUT: {shard}/%%d, else .i)")
    a.add_argument("--wal", metavar="PATH",
                   help="crash-resumable recompress (one input); rerun with the same --wal")
    a.add_argument("--glob", action="append", metavar="PAT", help="keep only members matching PAT")
    a.add_argument("--exclude", action="append", metavar="PAT", help="drop members matching PAT")
    a.add_argument("--min-size", type=int, default=0, help="drop members smaller than N bytes")
    a = sub.add_parser("pack", help="fs tree -> nock (incremental via --wal)")
    a.add_argument("root"); a.add_argument("out"); a.add_argument("--wal")
    a.add_argument("-L", "--level", type=int, default=6)
    a.add_argument("--no-tar-headers", action="store_true",
                   help="strip tar headers (smaller; data section is no longer a tar)")
    a.add_argument("--glob", action="append", metavar="PAT", help="keep only files matching PAT")
    a.add_argument("--exclude", action="append", metavar="PAT", help="drop files matching PAT")
    a.add_argument("--min-size", type=int, default=0, help="drop files smaller than N bytes")
    a.add_argument("--codec", choices=("zstd", "store"), default="zstd",
                   help="store: no compression, a plain tar; files can be mmapped in place")
    a.add_argument("--files-from", metavar="LIST",
                   help="pack only these paths (relative to ROOT, one per line, '-' = stdin; or a "
                        ".parquet with a `path` column); a directory means everything under it")
    a.add_argument("-0", "--null", action="store_true", help="--files-from LIST is NUL-separated")
    a.add_argument("--dereference", action="store_true", help="pack what symlinks point to (tar -h)")
    a.add_argument("--max-bytes", type=_nbytes, metavar="N",
                   help="with --codec store: split into OUT, OUT.1, ... + OUT.footer, no file over N "
                        "(e.g. 120G, 128GiB)")
    a = sub.add_parser("unpack", help="nock(s) -> fs; ARCHIVE may be a glob (a 'nockset')")
    a.add_argument("archive"); a.add_argument("dest"); a.add_argument("--glob", action="append")
    a.add_argument("--shuffle", action="store_true", help="randomize frame order (less WEKA dir-lock contention)")
    a.add_argument("--no-mtime", action="store_true", help="skip mtime restore (~35%% faster on WEKA; metadata-op-bound)")
    a = sub.add_parser("extract", help="unpack a --glob member subset")
    a.add_argument("archive"); a.add_argument("dest")
    a.add_argument("--glob", action="append", required=True)
    a = sub.add_parser("diff", help="streaming tree diff")
    a.add_argument("a"); a.add_argument("b")
    a = sub.add_parser("sync", help="rsync (local or networked)")
    a.add_argument("src"); a.add_argument("dst"); a.add_argument("-n", type=int, default=4)
    a.add_argument("--host"); a.add_argument("--ctrl", type=int); a.add_argument("--data", type=int)
    a.add_argument("--serve", action="store_true", help="run the receiver on DST (dst=local)")
    a = sub.add_parser("scan", help="nock(s) member count (glob ok) / fs du")
    a.add_argument("path"); a.add_argument("--glob", action="append")
    a = sub.add_parser("find", help="parallel find over the fs scanner")
    a.add_argument("root"); a.add_argument("-name", "--name", dest="name")
    a.add_argument("--min-size", type=int); a.add_argument("--max-size", type=int)
    a.add_argument("--newer", help="match files modified after this reference file")
    a = sub.add_parser("backup", help="append-only incremental snapshot: fs -> nock chain")
    a.add_argument("root"); a.add_argument("out")
    a.add_argument("-L", "--level", type=int, default=6)
    a.add_argument("--exclude", action="append", metavar="PAT",
                   help="extra .quiverignore-style pattern (repeatable)")
    a.add_argument("--frame-cap-mb", type=int, metavar="MB",
                   help="split members bigger than this across frames (bounds pack memory). "
                        "Default 64: chosen on write throughput, not ratio (which is "
                        "flat from 16 MB to 4 GB) — see bench/framecap and DEFAULT_FRAME_CAP")
    a.add_argument("--sinks", type=int, default=1, metavar="N",
                   help="write data across N sink files (out, out.1, ...); parallel "
                        "filesystems serialize concurrent writes to one inode")
    a = sub.add_parser("stats", help="where a store's bytes went: compression ratio histogram")
    a.add_argument("archive")
    a = sub.add_parser("snapshots", help="list a backup chain's snapshots")
    a.add_argument("archive")
    a = sub.add_parser("restore", help="restore a snapshot (default: latest)")
    a.add_argument("archive"); a.add_argument("dest")
    a.add_argument("--snapshot", type=int, default=0, metavar="K", help="0=latest, 1=previous, ...")
    a = sub.add_parser("push", help="replicate a backup chain to s3://... or file://...")
    a.add_argument("archive"); a.add_argument("url")
    a = sub.add_parser("pull", help="fetch a replicated backup chain")
    a.add_argument("url"); a.add_argument("archive")
    a = sub.add_parser("gc", help="compact a backup chain under a retention policy")
    a.add_argument("archive")
    a.add_argument("--last", type=int); a.add_argument("--daily", type=int)
    a.add_argument("--weekly", type=int); a.add_argument("--monthly", type=int)
    a.add_argument("--yearly", type=int)
    a = sub.add_parser("verify", help="re-hash member bodies against footer digests")
    a.add_argument("archive"); a.add_argument("--sample", type=int, metavar="N",
                   help="check only N random frames")
    a.add_argument("--merkle", action="store_true", help="authenticate the footer Merkle tree only")
    a.add_argument("--complete", metavar="ROOT", nargs="?", const="",
                   help="completeness: footer member set vs ROOT tree (catches DROPPED members)")
    a = sub.add_parser("du", help="apparent size + file count"); a.add_argument("path")
    a.add_argument("-x", "--one-file-system", action="store_true",
                   help="skip directories on other filesystems")
    a = sub.add_parser("dust", help="largest dirs/files as a tree with usage bars")
    a.add_argument("path", nargs="?", default=".")
    a.add_argument("-n", "--lines", type=int, metavar="N",
                   help="show the N largest entries (default: what fits the terminal)")
    a.add_argument("-d", "--depth", type=int, metavar="D", help="show at most D levels")
    a.add_argument("-s", "--apparent-size", action="store_true",
                   help="file lengths instead of allocated blocks")
    a.add_argument("-f", "--filecount", action="store_true", help="count files instead of bytes")
    a.add_argument("-D", "--only-dir", action="store_true", help="directories only")
    a.add_argument("-r", "--reverse", action="store_true", help="biggest at the top")
    a.add_argument("-x", "--one-file-system", action="store_true",
                   help="skip directories on other filesystems")
    a.add_argument("-w", "--width", type=int, help="output width (default: the terminal's)")
    a.add_argument("-c", "--no-colors", action="store_true")
    a = sub.add_parser("rm"); a.add_argument("path")
    a.add_argument("--procs", type=int, default=1, help="fork N bvm unlinker processes (separate WEKA clients)")
    a = sub.add_parser("cp"); a.add_argument("src"); a.add_argument("dst")
    a = sub.add_parser("serve"); a.add_argument("archive"); a.add_argument("--port", type=int, default=8756)
    args = p.parse_args(argv)
    j = args.workers
    fb = args.frame_mb * (1 << 20) if getattr(args, "frame_mb", None) else 1 << 20

    if args.cmd == "recompress":
        bvm = blocks.default_bvm()
        tc = not args.no_tar_headers
        pred = blocks._member_filter(args.glob, args.exclude, args.min_size)
        if args.shards:
            n = blocks.recompress_shards(args.inputs, args.out, bvm, args.shards, nworkers=j,
                                         level=args.level, frame_bytes=int(fb), tar_compat=tc,
                                         predicate=pred)
            print(f"{n:,} members -> {args.shards} shards ({_shard_ex(args.out, args.shards)})")
        elif args.wal:
            if len(args.inputs) != 1:
                sys.exit("--wal takes exactly one input")
            n = blocks.recompress_c(args.inputs[0], args.out, bvm, nworkers=j, level=args.level,
                                    frame_bytes=int(fb), tar_compat=tc, wal_path=args.wal, predicate=pred)
            print(f"{n:,} members -> {args.out}")
        else:
            n = blocks.recompress_multi(args.inputs, args.out, bvm, nworkers=j, level=args.level,
                                        frame_bytes=int(fb), tar_compat=tc, predicate=pred)
            print(f"{n:,} members -> {args.out}")
    elif args.cmd == "pack":
        bvm = blocks.default_bvm()
        pred = blocks._member_filter(args.glob, args.exclude, args.min_size)
        store = args.codec == "store"
        if store and (args.wal or args.no_tar_headers):
            sys.exit("quiver pack: --codec store is always a whole tar: no --wal or --no-tar-headers")
        if args.max_bytes and not store:
            sys.exit("quiver pack: --max-bytes needs --codec store (compressed sizes are not known ahead)")
        stat = None
        if store or args.files_from or args.dereference:
            try:
                lst = blocks.read_file_list(args.files_from, args.null) if args.files_from else None
                stat = blocks.select_tree(args.root, bvm, lst, args.dereference, j)
            except (OSError, ValueError) as e:
                sys.exit(f"quiver pack: {e}")
        if store:
            try:
                r = blocks.pack_store(args.root, args.out, bvm, nworkers=j, stat=stat,
                                      predicate=pred, max_bytes=args.max_bytes)
            except (ValueError, RuntimeError) as e:
                sys.exit(f"quiver pack: {e}")
            where = _shard_ex(r["out"], r["shards"])
            print(f"{r['packed']:,} files  {r['bytes']/1e9:.3f} GB -> {where}")
            if r["failed"]:
                for f, why in sorted(r["failed"].items())[:20]:
                    print(f"quiver pack: {f}: {why}", file=sys.stderr)
                sys.exit(f"quiver pack: {len(r['failed']):,} file(s) not packed; the rest is in "
                         f"{r['out']}, not renamed to {args.out}")
            return
        r = blocks.pack_fs_c(args.root, args.out, args.wal or args.out + ".wal", bvm,
                             nworkers=j, level=args.level, tar_compat=not args.no_tar_headers,
                             predicate=pred, stat=stat)
        print(r)
    elif args.cmd in ("unpack", "extract"):
        bvm = blocks.default_bvm()
        paths = _expand(args.archive)
        if not paths:
            sys.exit(f"no nock matches {args.archive!r}")
        pred = blocks._glob_pred(args.glob)
        shuf = getattr(args, "shuffle", False)
        if getattr(args, "no_mtime", False):                  # metadata-op-bound: shedding mtime ~35% faster
            os.environ["BVM_SCATTER_META"] = "0"
        if len(paths) > 1:                                    # join all frames + shuffle across sources
            n = blocks.unpack_set(paths, args.dest, bvm, nworkers=j, predicate=pred, shuffle=True)
        else:
            n = blocks.unpack_c(paths[0], args.dest, bvm, nworkers=j, predicate=pred, shuffle=shuf)
        print(f"{n:,} files from {len(paths)} nock(s) -> {args.dest}")
    elif args.cmd == "diff":
        bvm = blocks.default_bvm()
        ka, kb = _spec(args.a), _spec(args.b)
        d = (blocks.diff_stream(ka[1], kb[1], bvm, j) if ka[0] == "fs" == kb[0]
             else blocks.diff_trees(ka, kb, bvm))
        for k in ("added", "removed", "changed", "unchanged"):
            print(f"{k:9s} {len(d.get(k, []))}")
    elif args.cmd == "sync":
        bvm = blocks.default_bvm()
        if args.host:
            print(blocks.rsync_push(args.src, bvm, args.host, args.ctrl, args.data, args.n, j))
        elif args.serve:
            print("deleted", blocks.rsync_serve(args.dst, bvm, args.ctrl, args.data, args.n, j))
        else:
            print(blocks.rsync(args.src, args.dst, bvm, args.n, j))
    elif args.cmd == "scan":
        if os.path.isdir(args.path):
            _du(args.path, "scan")
        else:
            paths = _expand(args.path)
            if not paths:
                sys.exit(f"no nock matches {args.path!r}")
            pred = blocks._glob_pred(args.glob)
            tot_m = tot_b = 0
            for p in paths:
                files = blocks.scan_nock(p).filter((pl.col("frame") >= 0) | (pl.col("frame") == -4))   # -4: split
                if pred is not None:
                    files = files.filter(pred)
                tot_m += files.height; tot_b += int(files["size"].sum())
                if len(paths) > 1:
                    print(f"  {os.path.basename(p):40s} {files.height:>10,}  {files['size'].sum()/1e9:8.3f} GB")
            print(f"{tot_m:,} members  {tot_b/1e9:.3f} GB uncompressed"
                  + (f"  across {len(paths)} nocks" if len(paths) > 1 else ""))
    elif args.cmd == "find":
        bvm = blocks.default_bvm()
        newer_ns = os.stat(args.newer).st_mtime_ns if args.newer else None
        res = blocks.find(args.root, bvm, name=args.name, min_size=args.min_size,
                          max_size=args.max_size, newer_than_ns=newer_ns, nworkers=j)
        for pth in res:
            print(pth)
        print(f"# {len(res):,} matches", file=sys.stderr)
    elif args.cmd == "backup":
        r = blocks.backup(args.root, args.out, blocks.default_bvm(), nworkers=j, level=args.level,
                          excludes=args.exclude, shards=args.sinks,
                          frame_cap=(args.frame_cap_mb << 20) if args.frame_cap_mb else None)
        perf = r.pop("perf", ({}, []))
        print(r)
        for line in perf[1]:
            print("  •", line)
    elif args.cmd == "stats":
        st = blocks.store_stats(args.archive)
        print(f"{st['frames']:,} frames   payload {st['payload']/1e12:.3f} TB -> "
              f"stored {st['stored']/1e12:.3f} TB   ratio {st['ratio']:.4f}")
        if st["bogus_frames"]:
            print(f"  !! {st['bogus_frames']} frame(s) too small to hold the "
                  f"{st['bogus_payload']/1e12:.3f} TB the footer assigns them — run `verify`")
        print(f"  median frame {st['median_frame_ratio']:.4f}  (payload-weighted "
              f"{st['ratio']:.4f} — tune on the weighted one)")
        tot = st["payload"] or 1
        for h in st["hist"]:
            lab = f"{h['lo']:.2f}-{h['hi']:.2f}" if h["hi"] <= 1.001 else ">1.00 raw"
            print(f"  {lab:<12}{h['frames']:>9,}{h['payload']/1e12:>10.3f} TB"
                  f"{100*h['payload']/tot:>7.1f}%  " + "#" * int(50 * h["payload"] / tot))
    elif args.cmd == "snapshots":
        from .nock import nockidx
        snaps = nockidx.snapshots(args.archive)
        import datetime
        for i, sn in enumerate(snaps):
            ts = (datetime.datetime.fromtimestamp(sn["time_ns"] / 1e9).isoformat(" ", "seconds")
                  if sn["time_ns"] else "?")
            cm = (sn.get("commit") or "")[:16]
            print(f"  [{i}] {ts}  end={sn['at']:,}  commit={cm}")
        print(f"{len(snaps)} snapshot(s)")
    elif args.cmd == "restore":
        from .nock import nockidx
        snaps = nockidx.snapshots(args.archive)
        at = snaps[args.snapshot]["at"] if args.snapshot else None
        n = blocks.unpack_c(args.archive, args.dest, blocks.default_bvm(), nworkers=j, at=at)
        print(f"{n:,} entries -> {args.dest}")
    elif args.cmd == "push":
        print(blocks.push(args.archive, args.url))
    elif args.cmd == "pull":
        print(blocks.pull(args.url, args.archive))
    elif args.cmd == "gc":
        print(blocks.gc(args.archive, last=args.last, daily=args.daily,
                        weekly=args.weekly, monthly=args.monthly, yearly=args.yearly))
    elif args.cmd == "verify":
        if args.complete is not None:
            r = blocks.verify_complete(args.archive, root=args.complete or None)
            ok = not r["bad_locators"] and not r["missing"]
            print(("OK " if ok else "FAIL ") + str(r)); sys.exit(0 if ok else 1)
        if args.merkle:
            r = blocks.verify_merkle(args.archive)
            ok = r["bad"] is not None and not r["bad"] and r["root"]
            print(("OK " if ok else "FAIL ") + str(r)); sys.exit(0 if ok else 1)
        r = blocks.verify(args.archive, sample=args.sample, workers=j)
        ok = r["mismatched"] == 0 and r["bad_frames"] == 0
        print(("OK " if ok else "FAIL ") + str(r))
        if not ok:
            sys.exit(1)
    elif args.cmd == "du":
        _du(args.path, xdev=args.one_file_system)
    elif args.cmd == "dust":
        from . import dust
        dust.main(args)
    elif args.cmd == "rm":
        print(f"{blocks.rm(args.path, j, bvm_exe=blocks.default_bvm(), procs=args.procs):,} removed")
    elif args.cmd == "cp":
        print(f"{blocks.cp(args.src, args.dst, j):,} copied -> {args.dst}")
    elif args.cmd == "serve":
        from .nock import zserve
        interrupt.uninstall()                               # Ctrl-C is how a server is stopped
        zserve.main([args.archive, "--port", str(args.port)])


if __name__ == "__main__":
    main()

"""dust.py — `quiver dust`: where the space went, drawn the way du-dust draws it.

The scan is folded as it streams. Only two things are kept: one row per directory, and the N
largest files seen so far. That is enough because a directory is never smaller than anything
in it, so the N largest nodes of the tree always hang together as a tree, and a file outside
the top N files cannot be among the top N nodes. 100M files cost the memory of their
directories.

Sizes follow dust: allocated blocks by default (symlinks are 0, a hard-linked inode counts
once), or file lengths with `apparent`.
"""
import os
import stat
import sys
import unicodedata

import numpy as np
import polars as pl

from .progress import human

SHADES = "█▓▒░ "
# size desc, then shallower first (a directory ties with its only child: keep the parent),
# then name desc, which is how dust breaks ties between siblings
_ORDER = dict(by=["size", "depth", "path"], descending=[True, False, True])
_SCHEMA = {"path": pl.Utf8, "size": pl.Int64, "depth": pl.Int32, "mode": pl.Int32}


def _parent(col="path"):
    return pl.col(col).str.replace(r"/?[^/]*$", "")


def _largest(parts, n):
    df = pl.concat(parts)
    if n is None:
        return df
    if 0 < n < df.height:                             # cheap cut first: the sort is the cost
        df = df.filter(pl.col("size") >= pl.col("size").top_k(n).min())
    return df.sort(**_ORDER).head(n)


def usage(root, top=20, depth=None, apparent=False, filecount=False, only_dir=False,
          workers=32, bvm_exe=None, progress=None, xdev=False):
    """Scan `root`; return (nodes, errors). `nodes` is a frame of path (relative, "" = root),
    size, depth, mode: the root plus its `top` largest descendants (None = all of them) no
    deeper than `depth`. `xdev` stays on root's filesystem. `errors` is [(path, -errno)] for what could not be read."""
    from .exec.blocks import _Bvm, _stat_df, default_bvm
    sess = _Bvm(bvm_exe or default_bvm(), workers, qmax=64)    # we only read(): bounded is safe
    sess.strict = False                                        # unreadable dirs are reported
    sess.scan_dirs(0, os.path.abspath(root), xdev=xdev)
    if progress:
        progress.attach(sess)

    isdir = pl.col("is_dir") == 1
    islnk = (pl.col("mode") & 0o170000) == stat.S_IFLNK
    if filecount:
        size = pl.when(isdir | islnk).then(0).otherwise(1)
    elif apparent:
        size = pl.col("size")
    else:
        size = pl.when(islnk).then(0).otherwise(pl.col("blocks") * 512)
    if not apparent:                                  # in_off=1 on a file: a repeated hard link
        size = pl.when(~isdir & (pl.col("in_off") == 1)).then(0).otherwise(size)

    none = pl.DataFrame(schema=_SCHEMA)
    own, dirs, files, held = [], [], [none], 0
    try:
        while True:
            t, pld = sess.read()
            if t is None or t == 1:
                break
            if t != 0:
                continue
            df = _stat_df(pld)[2].select("path", "depth", "mode", "is_dir",
                                         size=size.cast(pl.Int64),
                                         run=isdir.rle_id().cast(pl.Int64))
            if progress:
                progress.add(df.height, 0 if filecount else int(df["size"].sum() or 0))
            dirs.append(df.filter(isdir).select(*_SCHEMA))
            f = df.filter(~isdir)
            # SCAN_DIRS sends a directory's files in one run behind its own row, so a run of
            # files has ONE parent: sum by run and derive that path once per directory. In
            # numpy, because a polars group_by per batch burns CPU waking its thread pool.
            if f.height:
                at = np.flatnonzero(np.diff(f["run"].to_numpy(), prepend=-1))
                own.append(pl.DataFrame({"path": f["path"].gather(at),
                                         "size": np.add.reduceat(f["size"].to_numpy(), at)})
                           .select(_parent(), "size"))
            f = f.select(*_SCHEMA)
            if only_dir:
                continue
            if depth is not None:
                f = f.filter(pl.col("depth") <= depth)
            files.append(_largest([f], top)); held += files[-1].height
            if top is not None and held > max(50_000, 4 * top):
                files = [_largest(files, top)]; held = files[0].height
    except BaseException:
        sess.p.kill()                                 # Ctrl-C: don't sit through the rest
        raise
    sess.finish()

    if progress:
        progress.phase = "summing"
    d = pl.concat(dirs) if dirs else none
    total = _rollup(d, own)
    d = d.drop("size").join(total, on="path", how="left").select(*_SCHEMA)
    if depth is not None:
        d = d.filter(pl.col("depth") <= depth)
    rest = _largest([d.filter(pl.col("depth") > 0), _largest(files, top)], top)
    return pl.concat([d.filter(pl.col("depth") == 0), rest]), sess.errors


def _rollup(dirs, own):
    """Per-directory totals (path, size) including everything below, deepest level first."""
    df = (pl.concat([dirs.select("path", "size"), *own]).group_by("path").agg(pl.col("size").sum())
          .with_columns(d=pl.when(pl.col("path") == "").then(0)
                        .otherwise(pl.col("path").str.count_matches("/", literal=True) + 1)
                        .cast(pl.Int32)))
    by = {k[0]: v.drop("d") for k, v in df.partition_by("d", as_dict=True).items()}
    out, up = [], None
    for lv in range(max(by, default=-1), -1, -1):
        cur = [x for x in (by.get(lv), up) if x is not None]
        if not cur:
            continue
        cur = pl.concat(cur).group_by("path").agg(pl.col("size").sum())
        out.append(cur)
        up = cur.group_by(_parent()).agg(pl.col("size").sum())
    return pl.concat(out) if out else pl.DataFrame(schema={"path": pl.Utf8, "size": pl.Int64})


# ------------------------------------------------------------------ drawing
def _width(s):
    return sum(0 if unicodedata.combining(c) else
               2 if unicodedata.east_asian_width(c) in "WF" else 1 for c in s)


def _clean(name):
    return "".join(c if c.isprintable() else c.encode("unicode_escape").decode() for c in name)


def _fit(name, room):
    """Trim to `room` columns, ending in '..' when something was cut."""
    if _width(name) <= room:
        return name
    while name and _width(name) > room - 2:
        name = name[:-1]
    return name + ".."


def _ls_colors():
    c = {"di": "01;34", "ln": "01;36", "ex": "01;32"}
    c.update(kv.split("=", 1) for kv in os.environ.get("LS_COLORS", "").split(":") if "=" in kv)
    return c


def _style(name, mode, colors):
    if stat.S_ISDIR(mode):
        return colors["di"]
    if stat.S_ISLNK(mode):                            # "target" = color as the target; we have
        return "" if colors["ln"] == "target" else colors["ln"]            # not looked it up
    if mode & 0o111:
        return colors["ex"]
    ext = os.path.splitext(name)[1]
    return colors.get("*" + ext, "") if ext else ""


def render(nodes, name, width=80, color=False, biggest_first=False, filecount=False):
    """Lines of the tree for `nodes` as returned by usage(); `name` labels the root."""
    kids, root = {}, None
    for path, size, depth, mode in nodes.select(*_SCHEMA).iter_rows():
        if depth == 0:
            root = (path, size, mode)
        else:
            kids.setdefault(path.rpartition("/")[0], []).append((path, size, mode))
    if root is None:
        return []
    for v in kids.values():
        v.sort(key=lambda r: (r[1], r[0]), reverse=biggest_first)
    num = (lambda n: f"{n:,}") if filecount else human
    colors = _ls_colors()

    rows = []                                         # (path, size, mode, label, level)

    def collect(nd, level):
        rows.append((*nd, _clean(name if level == 0 else nd[0].rpartition("/")[2]), level))
        for k in kids.get(nd[0], ()):
            collect(k, level + 1)
    collect(root, 0)
    left = max(len(num(r[1])) for r in rows)
    avail = max(width - left - 2, 12)
    namew = min(max(_width(r[3]) + 4 + 2 * r[4] for r in rows), avail)   # indent + name
    barw = max(avail - namew - 7, 0)
    base = root[1]
    out = []

    def bar(size, level, parent):
        """Own share solid; the rest shows the parent's bar, a shade lighter per level."""
        n = min(int(barw * size / base) + 1 if base else 1, barw)
        shade = SHADES[5 - min(max(level, 1), 4)]
        return "█" * n + parent[n:].replace("█", shade)

    def draw(nd, level, indent, parent, last, biggest):
        path, size, mode = nd
        ch = kids.get(path, [])
        if biggest_first:
            mark = ("└─" if last else "├─") + ("┬" if ch else "─")
        else:
            mark = ("┌─" if last else "├─") + ("┴" if ch else "─")
        label = _clean(name if level == 0 else path.rpartition("/")[2])
        room = namew - len(indent) - 4
        label = _fit(label, max(room, 3))
        b = bar(size, level, parent)
        tail = ""
        if barw:
            tail = f"│{b} │ {f'{100 * size / base if base else 0:.0f}%':>4}"
            label += " " * (room - _width(label))
        num_s = num(size).rjust(left)
        if color:
            if biggest:
                num_s = f"\x1b[31m{num_s}\x1b[0m"
            st = _style(path, mode, colors)
            if st:
                label = f"\x1b[{st}m{label}\x1b[0m"
        me = f"{num_s} {indent}{mark} {label}{tail}"
        below = indent + ("  " if last else "│ ")
        if biggest_first:
            out.append(me)
        end = len(ch) - 1
        for i, k in enumerate(ch):
            draw(k, level + 1, below, b,
                 i == (end if biggest_first else 0), i == (0 if biggest_first else end))
        if not biggest_first:
            out.append(me)
    draw(root, 0, "", "█" * barw, True, True)
    return out


def check_root(cmd, path):
    """Exit with a message if `path` cannot be listed: bvm reports such a root as empty."""
    try:
        os.scandir(path).close()
    except OSError as e:
        sys.exit(f"quiver {cmd}: {path}: {e.strerror}")


def report_errors(cmd, errors):
    """Warn on stderr about what the scan could not read. True if there was anything."""
    if errors:
        print(f"quiver {cmd}: {len(errors):,} path(s) could not be read, sizes are incomplete:",
              file=sys.stderr)
        for p, e in errors[:5]:
            print(f"  {_clean(p)}: {os.strerror(-e)}", file=sys.stderr)
        if len(errors) > 5:
            print(f"  ... and {len(errors) - 5:,} more", file=sys.stderr)
    return bool(errors)


def main(args):
    import shutil
    from .progress import Progress
    root = os.path.abspath(args.path)
    check_root("dust", args.path)
    term = shutil.get_terminal_size((80, 30))
    # as dust: asking for a depth means "show me that level", not "that level, if it fits"
    top = args.lines if args.lines is not None else (
        None if args.depth is not None else max(term.lines, 30) - 10)
    with Progress(root) as pg:
        nodes, errors = usage(root, top=top, depth=args.depth, apparent=args.apparent_size,
                              filecount=args.filecount, only_dir=args.only_dir, progress=pg,
                              xdev=args.one_file_system)
    color = sys.stdout.isatty() and not args.no_colors and "NO_COLOR" not in os.environ
    for ln in render(nodes, os.path.basename(root) or "/", width=args.width or term.columns,
                     color=color, biggest_first=args.reverse, filecount=args.filecount):
        print(ln)
    if report_errors("dust", errors):
        sys.exit(1)

# Store archives: a plain tar plus an index, read in place

    quiver pack /data out.nock --codec store
    quiver pack /data out.nock --codec store --files-from run.txt --max-bytes 120G
    quiver pack tree  out.nock --codec store --dereference        # a tree of symlinks

    import quiver
    a = quiver.open("out.nock", prefix="set7/")
    pa.ipc.open_file(a.buffer("set7/vad/00001.arrow"))            # mmap: no copy, no Python in the way
    a.read("set7/vad/00001.arrow", offset, length)                # one range read, local or remote
    sqlite3.connect(a.extract("set7/index.sqlite3", "/local/cache"))

Nothing is compressed. `tar x` reads the archive, and every file is one contiguous byte range at an
offset the footer records. Use it for files that are compressed inside already (Arrow with zstd
buffers, media, model weights), where a second codec gains nothing and costs random access.

## Layout

Without a codec all sizes are known after the scan, so the planner computes the whole layout first:

    slot(file)   = tar header + size + padding to 512
    offset(file) = running sum of slots

The executor is only told where each frame goes (`STORE_FILES`, op 18). Workers write in any order,
files still land contiguous, and no file is ever held in memory: a 20 GB file packs and unpacks
with under 10 MB of executor RSS.

**The footer format is unchanged.** A frame is raw when it does not start with the zstd magic. That is
unambiguous because a store frame starts with a tar header, so with a path, and the magic is not valid
UTF-8. The codec is per archive: a mix could be read by neither `tar x` nor `zstd -dc | tar x`.

**`--max-bytes N`** cuts the layout, at file boundaries, into the same sharded store that
`recompress --shards` writes: `OUT`, `OUT.1`, ... and the index in `OUT.footer`. It is one store:
`unpack`, `verify` and `quiver.open` take `OUT`. Each piece is also a tar of its own, but hardlinks
sit in the last piece, so extract all of them in order. Sizes take `G` (decimal) or `GiB`.

## Selecting files

`--files-from LIST`: paths relative to ROOT, one per line (`-0`: NUL-separated; `-`: stdin), or a
`.parquet` with a `path` column. A directory means everything under it. Parent directories are added,
duplicates dropped, a missing path is an error, and sizes are always read again. Listed paths ignore
`.quiverignore`. `--dereference` packs what symlinks point to, like `tar -h`. Both work with either codec.

## Failures

The archive is written as `OUT.partial` and renamed when it is complete. A file that cannot be read,
or whose size or mtime changed since the scan, is left out of the index and listed on stderr; the
exit code is non-zero and the archive stays `.partial`, because `tar x` would still extract that
file's slot with incomplete contents.

## Why a buffer and not splice

Each worker copies through one 4 MB buffer, hashing on the way, so `verify` works. A file moved by
`splice` or `copy_file_range` is never seen by user space and could not be hashed. It would not be
faster either: 8 threads, 8 x 2 GB into one file on WEKA, a shared node, three runs, fresh files each:

| method | GB/s incl. fsync | process RSS |
|---|---|---|
| 4 MB buffer | 1.06, 0.84, 0.73 | 31 MB |
| 4 MB buffer + BLAKE3 | 0.99, 0.80, 0.72 | 31 MB |
| `splice` through a pipe | 0.76, 0.64, 0.65 | 1 MB |
| `copy_file_range` | 0.24, 0.21, 0.21 | 1 MB |

## Reader

`quiver.open(paths, prefix=, source=, cache_bytes=)` reads any quiver archive. For compressed ones it
decodes the frames covering a range and caches them; `backup --frame-cap-mb` bounds how much that is
for large files, while `pack` keeps each large file in one frame.

- **Index cost:** 2M files are ~48 MB on disk. Loading every column took ~390 MB; with `prefix` only
  the matching rows are kept (3.4 MB for 50k files). Pass it in multi-worker loaders.
- **Remote:** `source` is a function `path -> object` with `size` and `read_at(offset, length)`, raising
  FileNotFoundError for a missing path.

## Limits

No `--wal` (incremental) or `--no-tar-headers` with store. One file is copied by one worker. At most
1024 pieces. Bodies are 512-byte aligned, which Arrow accepts; there is no page-alignment option.

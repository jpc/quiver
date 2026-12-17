"""quiver — set-at-a-time file tools and self-indexing archives (docs/STORE.md, README.md)."""


def open(paths, prefix=None, source=None, cache_bytes=256 << 20):
    """Open archive(s) for reading files in place: see quiver.nock.reader."""
    from .nock.reader import Archive
    return Archive(paths, prefix=prefix, source=source, cache_bytes=cache_bytes)

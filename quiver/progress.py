"""progress.py — one-line live status for long scans, on stderr and only at a terminal.

The entry count comes from bvm's once-a-second counter sample (`_Bvm.perf_series`), NOT from
counting the rows that arrive: each walker holds up to 20,000 rows before it flushes a batch,
so with 32 walkers a slow filesystem can be 600k entries in before the first batch shows up.
Bytes are only known from batches, so that figure trails the entry count and stays hidden
until there is something to say.
"""
import os
import shutil
import sys
import threading
import time


def human(n):
    """dust's size format: 1024-based, one decimal below 10, truncated above."""
    for i, u in enumerate("TGMK"):
        m = 1024 ** (4 - i)
        if n >= m:
            return f"{n / m:.1f}{u}" if n // m < 10 else f"{n // m}{u}"
    return f"{n}B"


class Progress:
    """`with Progress(path) as p:` — attach(sess) / add(rows, nbytes) / phase = "...".
    Does nothing unless `stream` (stderr) is an interactive terminal."""
    DELAY, TICK = 0.3, 0.1                              # quick scans never flash a status line

    def __init__(self, label, stream=None, enabled=None):
        self.stream = stream or sys.stderr
        self.enabled = (self.stream.isatty() and os.environ.get("TERM") != "dumb"
                        if enabled is None else enabled)
        self.label, self.phase = label, "scanning"
        self.rows = self.nbytes = 0
        self._sess, self._drawn = None, False
        self._stop = threading.Event()

    def __enter__(self):
        self._t0 = time.monotonic()
        if self.enabled:
            self._th = threading.Thread(target=self._run, daemon=True)
            self._th.start()
        return self

    def __exit__(self, *exc):
        if self.enabled:
            self._stop.set(); self._th.join()
            if self._drawn:
                self.stream.write("\r\x1b[K"); self.stream.flush()

    def attach(self, sess):
        self._sess = sess

    def add(self, rows, nbytes):
        self.rows += rows; self.nbytes += nbytes

    def line(self, tick=0, width=80):
        s = self._sess.perf_series[-5:] if self._sess else []     # rate over the last ~4 s
        n, rate = self.rows, ""
        if s:
            n = max(n, s[-1]["scan_entries"])
            dt = (s[-1]["wall_ns"] - s[0]["wall_ns"]) / 1e9
            if dt > 0 and self.phase == "scanning":
                rate = f"  {(s[-1]['scan_entries'] - s[0]['scan_entries']) / dt:,.0f}/s"
        el = int(time.monotonic() - self._t0)
        tail = (f"  {n:,} entries{rate}" + (f"  {human(self.nbytes)}" if self.nbytes else "")
                + f"  {el // 60}:{el % 60:02d}")
        head = f"{'|/-' + chr(92)}"[tick % 4] + f" {self.phase} "
        room = width - 1 - len(head) - len(tail)          # the path gives way, not the numbers
        lab = self.label.encode("unicode_escape").decode()      # no control bytes to the terminal
        if len(lab) > room:
            lab = "..." + lab[-(room - 3):] if room > 3 else ""
        return (head + lab + tail)[:width - 1]

    def _run(self):
        tick, wait = 0, self.DELAY
        while not self._stop.wait(wait):
            w = shutil.get_terminal_size().columns
            self.stream.write("\r" + self.line(tick, w) + "\x1b[K"); self.stream.flush()
            self._drawn = True
            tick += 1; wait = self.TICK

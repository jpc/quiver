"""interrupt.py — Ctrl-C for the CLI: stop the executors, say so in one line, die.

It ends the process instead of raising KeyboardInterrupt. Unwinding has nothing to offer here
(every `finally` only closes files) and does harm: finish() waits for executors, a
ThreadPoolExecutor's `with` waits for every copy still queued, and each thread left holding a
dead pipe prints a traceback of its own.

A watcher thread does the work, woken through signal.set_wakeup_fd, because a Python signal
handler only runs once the MAIN thread gets back to bytecode, and ours is usually parked in
queue.get() waiting for an executor. Where Python's locks are condvar-based a signal does not
interrupt that, so a planner whose executor had gone silent ignored Ctrl-C altogether.

QUIVER_DEBUG=1 also prints where every thread was.
"""
import ctypes
import faulthandler
import os
import signal
import sys
import threading
import weakref

CHILDREN = weakref.WeakSet()                          # executor Popens, added by blocks._Bvm
_wfd = None


def _noop(sig, frame):
    """Python only writes to the wakeup fd for signals that have a Python handler."""


def _watch(rfd):
    while True:
        b = os.read(rfd, 1)
        if not b:                                     # uninstalled
            os.close(rfd)
            return
        if b[0] == signal.SIGINT:
            _die()


def _die():
    # signal.signal() is main-thread only, hence libc. First, so that a second Ctrl-C kills us
    # whatever happens below.
    ctypes.CDLL(None).signal(int(signal.SIGINT), ctypes.c_void_p(0))      # SIG_DFL
    # The terminal signals the whole process group, but `kill -INT <pid>` reaches only us, and
    # an orphaned bvm would go on working through its queue (deleting files, if this is `rm`).
    for p in list(CHILDREN):
        try:
            p.terminate()
        except OSError:
            pass
    try:
        sys.stdout.flush()                            # results already printed, e.g. by `find`
    except Exception:
        pass
    try:                                              # at a terminal, over the status line / ^C
        os.write(2, (b"\r\x1b[K" if os.isatty(2) else b"") + b"quiver: interrupted\n")
        if _debug():
            faulthandler.dump_traceback(file=2, all_threads=True)
    except OSError:
        pass
    os.kill(os.getpid(), signal.SIGINT)               # die OF the signal: shell loops stop too
    os._exit(130)


def _debug():
    return os.environ.get("QUIVER_DEBUG", "0") not in ("", "0")


def install():
    """Leaves alone a SIGINT that is ignored (a script's `cmd &`) or already handled by whoever
    imported us."""
    global _wfd
    if (threading.current_thread() is not threading.main_thread()
            or signal.getsignal(signal.SIGINT) is not signal.default_int_handler):
        return
    rfd, _wfd = os.pipe()
    os.set_blocking(_wfd, False)
    signal.set_wakeup_fd(_wfd, warn_on_full_buffer=False)
    signal.signal(signal.SIGINT, _noop)
    threading.Thread(target=_watch, args=(rfd,), daemon=True).start()


def uninstall():
    global _wfd
    if _wfd is not None:
        signal.signal(signal.SIGINT, signal.default_int_handler)
        signal.set_wakeup_fd(-1)
        os.close(_wfd); _wfd = None

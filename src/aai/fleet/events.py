"""Filesystem events wake local owners. Remote mounts also have a bounded rescan."""

import ctypes
import os
import select


class Changes:
    def __init__(self):
        self.lib = ctypes.CDLL(None, use_errno=True)
        self.fd = self.lib.inotify_init1(os.O_CLOEXEC | os.O_NONBLOCK)
        if self.fd < 0:
            raise OSError(ctypes.get_errno(), "event registration")
        self.paths = set()

    def watch(self, paths):
        # IN_CLOSE_WRITE, IN_MOVED_TO, IN_CREATE, IN_DELETE. One watch per lane.
        for path in paths:
            if (
                path not in self.paths
                and path.is_dir()
                and self.lib.inotify_add_watch(self.fd, os.fsencode(path), 0x388) >= 0
            ):
                self.paths.add(path)

    def wait(self, seconds, completion=None, *, consume=True):
        watched = [self.fd] if completion is None else [self.fd, completion]
        ready = select.select(watched, [], [], seconds)[0]
        if self.fd in ready:
            os.read(self.fd, 65536)
        # A result pipe is read by its owner. Only drain the notification counter.
        if consume and completion in ready:
            os.eventfd_read(completion)

    def close(self):
        os.close(self.fd)

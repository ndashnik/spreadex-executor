"""Open local secrets with the same filesystem policy."""

import os
import stat
import tempfile
from pathlib import Path


def open_private_file(path: Path, *, binary: bool = False):
    def checked_open(filename, flags):
        # Validate the descriptor we read. Nonblocking open also lets us
        # reject a FIFO before waiting for a writer.
        fd = os.open(filename, flags | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise RuntimeError(f"private file must be a regular file: {path}")
            if info.st_mode & (stat.S_IRWXG | stat.S_IRWXO):
                raise RuntimeError(f"private file permissions must exclude group and other users: {path}")
            if info.st_uid not in (0, os.geteuid()):
                raise RuntimeError(f"private file must belong to root or the current user: {path}")
        except BaseException:
            os.close(fd)
            raise
        return fd

    return open(path, "rb" if binary else "r", encoding=None if binary else "utf-8", opener=checked_open)


def publish_private_file(path: Path, data: bytes) -> None:
    """Publish a complete new secret without replacing an existing file."""
    fd, temporary = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(data)
            file.flush()
            os.fchmod(file.fileno(), 0o400)
            os.fsync(file.fileno())
        os.link(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)

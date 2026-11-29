"""Read-only WAL frame accounting.

SQLite does not expose "how many frames did my last commit write" through a
PRAGMA.  The WAL file itself does: its 32-byte header carries a generation
salt, and every frame header records the salt it belongs to.  The first frame
of a transaction whose page count is non-zero is a commit frame.

Taking a snapshot of that header/frame table immediately before and after a
commit therefore gives the frames written by exactly that commit, provided a
single process serialises writes and checkpoints (which this app does with
``Store._write_lock``).

A checkpoint can change the accounting in two ways:

* ``TRUNCATE`` empties the file, so the next commit starts a new generation
  and its frames are counted from frame 1;
* ``RESTART`` keeps the file size but causes the next writer to reuse the file
  from frame 1 under a new salt.  Comparing salts is what prevents "the file
  is the same size, so the commit must be large" from being reported.

Nothing here writes to the database or runs a checkpoint: it only reads the
WAL file, so measuring a commit cannot alter what the operator is observing.
"""

from __future__ import annotations

import os
import struct
from dataclasses import dataclass
from pathlib import Path

WAL_MAGIC_LE = 0x377F0682
WAL_MAGIC_BE = 0x377F0683
WAL_HEADER_SIZE = 32
FRAME_HEADER_SIZE = 24


@dataclass(frozen=True)
class WalSnapshot:
    """One consistent read of the WAL file's header and frame table."""

    size: int
    page_size: int | None
    salt: tuple[int, int] | None
    frames: int
    commit_frame: int

    @property
    def salt_text(self) -> str | None:
        if self.salt is None:
            return None
        return f"{self.salt[0]:08x}-{self.salt[1]:08x}"

    def as_dict(self) -> dict:
        return {
            "size": self.size,
            "page_size": self.page_size,
            "salt": list(self.salt) if self.salt is not None else None,
            "salt_text": self.salt_text,
            "frames": self.frames,
            "commit_frame": self.commit_frame,
        }


def read_wal_snapshot(path: str | os.PathLike[str]) -> WalSnapshot | None:
    """Read the WAL file's current generation and last commit frame.

    Returns ``None`` when the file cannot be parsed (truncated header, magic
    mismatch, I/O error).  Callers treat ``None`` as "unmeasured" and still
    keep the already committed transaction.  A missing or zero-length file is
    a valid empty snapshot, not a failure.
    """

    wal = Path(path)
    try:
        with open(wal, "rb") as handle:
            size = os.fstat(handle.fileno()).st_size
            header = handle.read(WAL_HEADER_SIZE)
    except FileNotFoundError:
        return WalSnapshot(size=0, page_size=None, salt=None, frames=0, commit_frame=0)
    except OSError:
        return None

    if size == 0:
        return WalSnapshot(size=0, page_size=None, salt=None, frames=0, commit_frame=0)
    if len(header) < WAL_HEADER_SIZE:
        return None

    try:
        magic, _version, page_size, _checkpoint_seq, salt1, salt2 = struct.unpack(
            ">6I", header[:24]
        )
    except struct.error:
        return None
    if magic not in (WAL_MAGIC_LE, WAL_MAGIC_BE):
        return None
    # Page size 1 is the encoding for 65536 bytes.
    page_size = 65536 if page_size == 1 else page_size
    if page_size < 512 or page_size > 65536 or page_size & (page_size - 1):
        return None

    frame_size = FRAME_HEADER_SIZE + page_size
    frame_capacity = max(0, (size - WAL_HEADER_SIZE) // frame_size)
    salt = (salt1, salt2)

    try:
        with open(wal, "rb") as handle:
            def frame_meta(index: int) -> tuple[int, int] | None:
                handle.seek(WAL_HEADER_SIZE + index * frame_size)
                frame_header = handle.read(FRAME_HEADER_SIZE)
                if len(frame_header) < FRAME_HEADER_SIZE:
                    return None
                page_no, db_size, frame_salt1, frame_salt2 = struct.unpack(
                    ">4I", frame_header[:16]
                )
                if page_no == 0 or (frame_salt1, frame_salt2) != salt:
                    return None
                return page_no, db_size

            # Frames of the current generation form a prefix of the file; after
            # RESTART/TRUNCATE reuse, the rest still holds stale frames from the
            # previous generation.  The prefix/suffix property lets us binary
            # search the boundary instead of reading every header on each commit.
            low, high = 0, frame_capacity
            while low < high:
                mid = (low + high) // 2
                if frame_meta(mid) is not None:
                    low = mid + 1
                else:
                    high = mid
            frames = low

            # The last commit is the last frame in the generation carrying a
            # non-zero database size; a crash can leave uncommitted frames
            # after it, so walk back instead of assuming the last frame wins.
            # Commits carry at most a handful of frames (the app writes a few
            # pages), so this backward walk is bounded in practice.
            commit_frame = 0
            for index in range(frames - 1, -1, -1):
                meta = frame_meta(index)
                if meta is None:
                    return None
                if meta[1]:
                    commit_frame = index + 1
                    break
    except OSError:
        return None

    return WalSnapshot(
        size=size,
        page_size=page_size,
        salt=salt,
        frames=frames,
        commit_frame=commit_frame,
    )


def frames_between(before: WalSnapshot | None, after: WalSnapshot | None) -> int | None:
    """Return frames written by one commit, or ``None`` if not measurable.

    ``before`` is read immediately before ``BEGIN IMMEDIATE`` and ``after``
    immediately after ``COMMIT`` while the store's write lock is held, so no
    other write or checkpoint can interleave.  A new salt means SQLite started
    a fresh generation (after TRUNCATE or RESTART) and the commit's frames are
    counted from frame 1 of that generation.  The same salt means frames were
    appended, so the difference between the two commit frames is this
    commit's frame count.
    """

    if before is None or after is None:
        return None
    if after.salt is None or after.commit_frame <= 0:
        # No committed frame in the WAL after a successful commit: don't claim
        # a number we cannot prove.
        return None
    if before.salt is None or before.salt != after.salt:
        return after.commit_frame
    if after.commit_frame >= before.commit_frame:
        return after.commit_frame - before.commit_frame
    # Frames moved backwards without a new generation.  Not expected from a
    # serialised writer; report "unmeasured" rather than a misleading count.
    return None

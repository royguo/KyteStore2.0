"""Linux shared writable mappings on ordinary write-through NeoFS mounts."""

import mmap
import os


def check_mapped_writes(left, right):
    file, peer = left / "mapped-write", right / "mapped-write"
    page = mmap.PAGESIZE
    expected = bytearray((i * 13) % 251 for i in range(4 * page + 77))
    file.write_bytes(expected)
    alias = file.with_name("mapped-link")
    os.link(file, alias)
    # Hold an alias open to exercise coherent access to a single Linux inode.
    with alias.open("rb", buffering=0) as reader:
        for flags in (os.O_RDWR, os.O_RDWR | os.O_APPEND):
            fd = os.open(file, flags)
            try:
                with mmap.mmap(fd, 0, access=mmap.ACCESS_WRITE) as view:
                    assert view[:] == expected
                    edit = bytes([23 if flags & os.O_APPEND else 62]) * 9
                    view[page - 3:page + 6] = edit
                    expected[page - 3:page + 6] = edit
                    view[-1] ^= 43
                    expected[-1] ^= 43
                    assert os.pread(reader.fileno(), 9, page - 3) == edit
                    view.flush()
                    os.fsync(fd)
                    assert peer.stat().st_size == len(expected) and peer.read_bytes() == expected
                    # A positioned write must also update an existing shared mapping.
                    if not flags & os.O_APPEND:
                        assert os.pwrite(fd, b"1234", 0) == 4
                        expected[:4] = b"1234"
                        assert view[:] == expected
            finally:
                os.close(fd)
            assert peer.read_bytes() == expected
    with alias.open("r+b", buffering=0) as tmp:
        old = mmap.mmap(tmp.fileno(), 0, access=mmap.ACCESS_WRITE)
    with old:
        file.unlink()
        file.write_bytes(b"replacement")
        old[3:7] = b"prev"
        expected[3:7] = b"prev"
        old.flush()
        assert peer.read_bytes() == b"replacement"
        assert (right / alias.name).read_bytes() == expected
    with alias.open("r+b") as tmp, mmap.mmap(tmp.fileno(), 0, access=mmap.ACCESS_COPY) as private:
        private[:4] = b"copy"
        private.flush()
    assert (right / alias.name).read_bytes() == expected
    alias.unlink()
    file.unlink()
    print("TEST writable mmap, append handle, unaligned EOF, hard link, replace, private COW PASS", flush=True)

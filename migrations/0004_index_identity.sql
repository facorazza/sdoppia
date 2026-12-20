-- Device and inode identify a filesystem object, and a renumber moves every
-- path sharing them. Without this index the refresh's
-- `WHERE dev = ? AND ino = ?` scans the whole table once per cached file, so a
-- rescan of a large library whose device number changed is quadratic.
CREATE INDEX idx_identity ON hashes(dev, ino);

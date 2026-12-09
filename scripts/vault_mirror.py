"""Mirror the OneDrive vault into a local folder (called by vault_guard.sh snapshot).

launchd's /bin/bash is denied access to ~/Library/CloudStorage by macOS privacy controls, but the
venv python has been granted it, so the read side of the snapshot runs here.
Copies new/changed files (size or mtime), removes files gone from the vault. Skips .obsidian/ and .trash/.
Usage: python vault_mirror.py <vault> <mirror>
"""
import os
import shutil
import sys

SKIP = {".obsidian", ".trash"}


def main(src: str, dst: str) -> None:
    seen = set()
    for root, dirs, files in os.walk(src):
        dirs[:] = [d for d in dirs if d not in SKIP]
        rel = os.path.relpath(root, src)
        os.makedirs(os.path.join(dst, rel), exist_ok=True)
        for f in files:
            s, d = os.path.join(root, f), os.path.join(dst, rel, f)
            seen.add(os.path.normpath(os.path.join(rel, f)))
            st = os.stat(s)
            if os.path.exists(d):
                dt = os.stat(d)
                if dt.st_size == st.st_size and int(dt.st_mtime) == int(st.st_mtime):
                    continue
            # new inode via rename: snapshots hard-link to mirror files, so never overwrite in place
            shutil.copy2(s, d + ".tmp")
            os.replace(d + ".tmp", d)
    for root, dirs, files in os.walk(dst, topdown=False):
        rel = os.path.relpath(root, dst)
        for f in files:
            if os.path.normpath(os.path.join(rel, f)) not in seen:
                os.remove(os.path.join(root, f))
        if root != dst and not os.listdir(root):
            os.rmdir(root)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])

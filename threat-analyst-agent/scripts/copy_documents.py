"""Copy document files from the bundle into a UC volume.

Runs as a task of the `load_documents` job (serverless), where both the bundle files
(/Workspace/...) and the volume (/Volumes/...) are mounted as local paths. A file is
copied when it is missing in the destination or its size is different. README.md files
are not copied, because they describe the folder and are not documents.

    python copy_documents.py --src <dir> --dst /Volumes/<catalog>/<schema>/<volume> [...]
"""
import argparse
import os
import shutil
import sys

SKIP = {"README.md"}


def copy_tree(src: str, dst: str) -> int:
    """Copy new or changed files from src to dst; return the number of copied files."""
    copied = 0
    for root, _dirs, files in os.walk(src):
        rel = os.path.relpath(root, src)
        for name in files:
            if name in SKIP or name.startswith("."):
                continue
            s = os.path.join(root, name)
            d = os.path.normpath(os.path.join(dst, rel, name))
            if os.path.exists(d) and os.path.getsize(d) == os.path.getsize(s):
                continue
            os.makedirs(os.path.dirname(d), exist_ok=True)
            shutil.copyfile(s, d)
            copied += 1
    return copied


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--src", action="append", required=True, help="source folder (repeatable)")
    p.add_argument("--dst", action="append", required=True, help="destination volume path, one per --src")
    args = p.parse_args(argv)
    if len(args.src) != len(args.dst):
        p.error("give one --dst for each --src")
    for s, d in zip(args.src, args.dst):
        n = copy_tree(s, d)
        print(f"{s} -> {d}: {n} file(s) copied")
    return 0


if __name__ == "__main__":
    # Job runners treat SystemExit(0) as a failure, so exit only on an error code.
    if code := main():
        sys.exit(code)

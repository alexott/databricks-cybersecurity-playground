import importlib.util
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "copy_documents", Path(__file__).parent.parent / "scripts" / "copy_documents.py")
cd = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cd)


def test_copy_tree_skips_same_size_and_readme(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "sub").mkdir(parents=True)
    (src / "a.pdf").write_bytes(b"aaaa")
    (src / "sub" / "b.pdf").write_bytes(b"bb")
    (src / "README.md").write_text("list")
    assert cd.copy_tree(str(src), str(dst)) == 2
    assert (dst / "sub" / "b.pdf").read_bytes() == b"bb"
    assert not (dst / "README.md").exists()
    # second run copies nothing; a changed size is copied again
    assert cd.copy_tree(str(src), str(dst)) == 0
    (src / "a.pdf").write_bytes(b"aaaaaa")
    assert cd.copy_tree(str(src), str(dst)) == 1

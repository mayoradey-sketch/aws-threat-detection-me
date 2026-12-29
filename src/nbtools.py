"""Build and execute the analysis notebooks (cells tagged 'shot' are captured as figures)."""
import nbformat, sys, time
from nbclient import NotebookClient


def build(path, cells, kernel="python3"):
    nb = nbformat.v4.new_notebook()
    nb.metadata["kernelspec"] = {"name": kernel, "display_name": "Python 3", "language": "python"}
    for c in cells:
        if isinstance(c, tuple):            # (tag, source) -> code cell with a figure tag
            tag, src = c
            cell = nbformat.v4.new_code_cell(src.strip("\n"))
            cell.metadata["tags"] = [f"shot:{tag}"]
        elif c.startswith("#md"):
            cell = nbformat.v4.new_markdown_cell(c[3:].strip("\n"))
        else:
            cell = nbformat.v4.new_code_cell(c.strip("\n"))
        nb.cells.append(cell)
    nbformat.write(nb, path)


def run(path, timeout=7200, cwd=None):
    nb = nbformat.read(path, as_version=4)
    t = time.time()
    NotebookClient(nb, timeout=timeout, kernel_name="python3",
                   resources={"metadata": {"path": cwd or "."}}).execute()
    nbformat.write(nb, path)
    print(f"executed {path} in {time.time()-t:.0f}s")


if __name__ == "__main__":
    run(sys.argv[1], cwd=sys.argv[2] if len(sys.argv) > 2 else None)

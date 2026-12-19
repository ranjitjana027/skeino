"""Verify that Python and skeino belong to this worktree."""

import importlib.util
import pathlib
import sys


def main() -> None:
    """Reject shared environments and foreign editable installations."""
    root = pathlib.Path(__file__).resolve().parents[1]
    environment = root / ".venv"
    if environment.is_symlink():
        raise SystemExit("Refusing a symlinked .venv.")
    if pathlib.Path(sys.prefix).resolve() != environment:
        raise SystemExit(f"Wrong virtualenv: {sys.prefix}")
    spec = importlib.util.find_spec("skeino")
    origin = spec.origin if spec is not None else None
    if (
        origin is None
        or pathlib.Path(origin).resolve() != root / "src/skeino/__init__.py"
    ):
        raise SystemExit(f"Wrong skeino checkout: {origin}")
    print(f"Ready: {sys.prefix}\nImports: {origin}")  # noqa: T201


if __name__ == "__main__":
    main()

from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile


EXCLUDED_DIR_NAMES = {
    ".venv",
    "venv",
    "__pycache__",
    ".pytest_cache",
}

EXCLUDED_FILE_NAMES = {
    ".env",
    "env",
    "gunicorn.ctl",
}

EXCLUDED_SUFFIXES = {
    ".pyc",
    ".pyo",
    ".pyd",
}


def _should_exclude(path: Path, source_path: Path) -> bool:
    rel = path.relative_to(source_path)
    parts = rel.parts

    if any(part in EXCLUDED_DIR_NAMES for part in parts):
        return True
    if path.name in EXCLUDED_FILE_NAMES:
        return True
    if path.suffix in EXCLUDED_SUFFIXES:
        return True
    return False


def zip_directory_contents(
    source_dir: str | Path,
    output_dir: str | Path | None = None,
    archive_name: str = "code.zip",
) -> Path:
    """Zip files inside source_dir without including the source_dir folder itself."""
    source_path = Path(source_dir).expanduser().resolve()
    if not source_path.exists():
        raise FileNotFoundError(f"Source directory does not exist: {source_path}")
    if not source_path.is_dir():
        raise NotADirectoryError(f"Source path is not a directory: {source_path}")

    target_output_dir = (
        Path(output_dir).expanduser().resolve()
        if output_dir is not None
        else (Path(__file__).resolve().parent / "export")
    )
    target_output_dir.mkdir(parents=True, exist_ok=True)

    archive_path = target_output_dir / archive_name

    with ZipFile(archive_path, mode="w", compression=ZIP_DEFLATED) as zf:
        for path in source_path.rglob("*"):
            if path.is_file() and not _should_exclude(path, source_path):
                zf.write(path, arcname=path.relative_to(source_path))

    return archive_path

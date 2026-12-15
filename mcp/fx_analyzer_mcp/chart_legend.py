"""Read the operator-maintained chart legend alongside the runtime config."""

from pathlib import Path


def read_chart_legend(path: Path | None) -> str | None:
    if path is None:
        return None
    try:
        with path.open("rb") as stream:
            data = stream.read(16385)
        if len(data) <= 16384:
            return data.decode("utf-8-sig").strip() or None
    except (OSError, UnicodeError):
        pass
    return None

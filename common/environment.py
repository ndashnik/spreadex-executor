"""Standalone executor configuration and process environment reads."""
import os
from pathlib import Path

_APP_ROOT = Path(os.environ.get("NDA_APP_ROOT") or Path(__file__).resolve().parents[2]).expanduser().resolve()


def _strip_wrapping_quotes(value: str) -> str:
    if len(value) >= 2 and (
        (value.startswith('"') and value.endswith('"'))
        or (value.startswith("'") and value.endswith("'"))
    ):
        return value[1:-1]
    return value


def apply_env(lines, *, override: bool) -> None:
    for raw_line in lines:
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        key, separator, value = line.partition("=")
        key = key.strip()
        if separator and key and (override or key not in os.environ):
            os.environ[key] = _strip_wrapping_quotes(value.strip())


def load_executor_env(path: str | None = None) -> None:
    """Read the standalone configuration once, before runtime imports."""
    from executor.common.private_file import open_private_file

    configured = path if path is not None else os.environ.get("NDA_ENV_FILE")
    selected = Path(configured if configured is not None else _APP_ROOT / "executor" / ".env")
    selected = selected.expanduser()
    selected = selected.parent.resolve() / selected.name
    try:
        with open_private_file(selected) as file:
            apply_env(file.readlines(), override=path is not None)
    except FileNotFoundError:
        if configured is not None:
            raise RuntimeError(f"executor environment file does not exist: {selected}") from None
    except RuntimeError as exc:
        raise RuntimeError(f"executor environment file rejected: {exc}") from None
    except (OSError, ValueError):
        # Decode errors and unexpected input can carry configuration contents.
        raise RuntimeError(f"cannot read executor environment file: {selected}") from None
    os.environ["NDA_ENV_FILE"] = str(selected)


def get_env_str(name: str, default: str) -> str:
    value = os.getenv(name)
    return (value.strip() or default) if value is not None else default

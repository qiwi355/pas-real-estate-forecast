from __future__ import annotations

import csv
import hashlib
import json
import os
import uuid
from pathlib import Path
from typing import Any, Iterable


MISSING_TOKENS = {"", "NA", "N/A", "NULL", "NONE", "-"}


def is_missing(value: Any) -> bool:
    return value is None or str(value).strip().upper() in MISSING_TOKENS


def clean_text(value: Any) -> str:
    return "" if value is None else str(value).strip()


def normalized_name(value: Any) -> str:
    return " ".join(clean_text(value).split()).casefold()


def decimal_text(value: Any) -> str:
    """Возвращает каноническое decimal-представление без NaN и бесконечностей."""
    from decimal import Decimal, InvalidOperation

    if is_missing(value):
        return ""
    try:
        number = Decimal(clean_text(value).replace(",", "."))
    except InvalidOperation as exc:
        raise ValueError(f"Ожидалось число, получено {value!r}") from exc
    if not number.is_finite():
        raise ValueError(f"Недопустимое число {value!r}")
    text = format(number.normalize(), "f")
    return "0" if text in {"-0", ""} else text


def integer_text(value: Any) -> str:
    from decimal import Decimal, InvalidOperation

    text = decimal_text(value)
    if text == "":
        return ""
    try:
        number = Decimal(text)
    except InvalidOperation as exc:
        raise ValueError(f"Ожидалось целое число, получено {value!r}") from exc
    if number != number.to_integral_value():
        raise ValueError(f"Ожидалось целое число, получено {value!r}")
    return str(int(number))


def file_checksum(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def content_checksum(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def stable_hash(value: Any) -> str:
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return content_checksum(encoded)


def read_csv_rows(path: str | Path) -> tuple[list[str], list[dict[str, str]]]:
    with Path(path).open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        headers = list(reader.fieldnames or [])
        rows = [dict(row) for row in reader]
    return headers, rows


def atomic_write_bytes(path: str | Path, content: bytes) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + f".partial-{uuid.uuid4().hex}")
    try:
        with partial.open("wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(partial, target)
    finally:
        partial.unlink(missing_ok=True)


def atomic_write_csv(path: str | Path, headers: list[str], rows: Iterable[dict[str, Any]]) -> int:
    import io

    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=headers, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    count = 0
    for row in rows:
        writer.writerow({key: "" if row.get(key) is None else row.get(key, "") for key in headers})
        count += 1
    atomic_write_bytes(path, output.getvalue().encode("utf-8"))
    return count


def atomic_write_json(path: str | Path, value: Any) -> None:
    content = json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8") + b"\n"
    atomic_write_bytes(path, content)


def checksums_for(paths: Iterable[str | Path]) -> dict[str, str]:
    return {str(path): file_checksum(path) for path in paths}


def remove_partial_files(directory: str | Path) -> None:
    root = Path(directory)
    if root.exists():
        for path in root.rglob("*.partial-*"):
            path.unlink(missing_ok=True)

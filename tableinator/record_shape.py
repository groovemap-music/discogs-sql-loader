"""The parts of a record's shape the stored document's readers rely on.

The producer (`discogs-ingestion`) writes `artists`, `labels`, `genres` and `styles` as non-empty
arrays or leaves the key out, and `sha256` as a hex SHA-256 digest. Its JSON schema for a data
event does not say so (any extra property is allowed), but the normalizer that builds every event
can produce nothing else. A record that breaks this is a producer defect. Storing it would hand
`data->'artists'` to readers as something they cannot iterate, while the graph writer quietly
derived no edges from it, so it is dead-lettered instead.

- A missing key is valid: it is how the producer says "none".
- A JSON `null` is not: the producer never writes one, and `jsonb_array_elements` fails on it
  exactly as it does on a string.
- The items of a list are not checked. The derivation already skips an item it cannot read.
"""

from __future__ import annotations

import re
from typing import Any, Final


# The terminal error type of a record refused for its shape.
INVALID_SHAPE: Final = "invalid_shape"
LIST_FIELDS: Final[tuple[str, ...]] = ("artists", "labels", "genres", "styles")
_SHA256 = re.compile(r"[0-9a-fA-F]{64}")


def shape_defects(data: dict[str, Any]) -> list[str]:
    """Return the fields of `data` whose shape is wrong, or an empty list.

    Field names only, so a caller can log them without quoting the record.
    """
    defects = [field for field in LIST_FIELDS if field in data and not isinstance(data[field], list)]
    sha256 = data.get("sha256")
    if not isinstance(sha256, str) or not _SHA256.fullmatch(sha256):
        defects.append("sha256")
    return defects

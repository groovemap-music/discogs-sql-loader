"""Content hashes for test records: a readable label, in the shape the producer writes."""

from hashlib import sha256


def content_hash(label: object) -> str:
    """Return the 64-hex-character digest standing in for the content hash named `label`."""
    return sha256(str(label).encode()).hexdigest()

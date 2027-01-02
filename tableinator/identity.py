"""Map a Discogs entity table onto the native identity vocabulary (ADR 0009, ADR 0011).

Every row this loader writes carries the native catalog item its Discogs identifier
maps to. ``common.identity`` keys that mapping on ``(provider, entity_kind,
external_id)``, and the entity kind is the singular of the table name, so the one
translation both write paths need lives here rather than twice.

A release additionally carries a canonical ``identifiers`` block (ADR 0011), and the
barcode, catalogue-number, and matrix identifiers in it become provider aliases on the
release's native id so lookup by printed value resolves to the same item. Turning a
batch of release payloads into those aliases, and attaching them, is the second
translation both write paths need, so it lives here beside the first.
"""

from __future__ import annotations

from collections import Counter
from typing import TYPE_CHECKING, Any, Final, NamedTuple

from common.identifiers import alias_refs_for_release
from common.identity import AliasRef, attach_aliases


if TYPE_CHECKING:
    import uuid
    from collections.abc import Iterable, Sequence

    from psycopg import AsyncConnection


__all__ = [
    "DISCOGS_PROVIDER",
    "ENTITY_KIND_BY_DATA_TYPE",
    "AliasClaim",
    "AliasSummary",
    "AliasTally",
    "alias_claims",
    "alias_ref",
    "attach_alias_targets",
]

DISCOGS_PROVIDER: Final = "discogs"

# The promoted catalog-events contract admits exactly these four tables, so a data type
# outside the mapping is a contract violation rather than a data error and must raise.
ENTITY_KIND_BY_DATA_TYPE: Final[dict[str, str]] = {
    "artists": "artist",
    "labels": "label",
    "masters": "master",
    "releases": "release",
}

# Only releases carry an identifiers block, so only releases mint identifier aliases.
ALIAS_BEARING_DATA_TYPE: Final = "releases"


def alias_ref(data_type: str, data_id: str) -> AliasRef:
    """Return the provider alias key for one Discogs row.

    Raises:
        KeyError: If ``data_type`` is not one of the four contract entity tables.
    """
    return AliasRef(DISCOGS_PROVIDER, ENTITY_KIND_BY_DATA_TYPE[data_type], data_id)


class AliasClaim(NamedTuple):
    """One release's claim on one identifier alias."""

    ref: AliasRef
    native_id: uuid.UUID
    dump_version: str | None


class AliasSummary(NamedTuple):
    """What one import's committed records claimed, as counted by this process."""

    records: int = 0
    aliases: int = 0
    conflicts: int = 0


class AliasTally:
    """Count alias claims per import and record type, until the type finishes.

    Kept in memory only, so a restart starts again from zero: the summary then covers the
    records committed since the restart, which its record count shows.
    """

    def __init__(self) -> None:
        self._counts: dict[tuple[str, str | None], AliasSummary] = {}

    def add(
        self,
        data_type: str,
        record_versions: Iterable[str | None],
        claims: Iterable[AliasClaim],
        conflicts: Iterable[AliasClaim],
    ) -> None:
        """Count one committed write. Call it after the commit, so a retried batch counts once.

        Args:
            data_type: The entity table written.
            record_versions: The ``dump_version`` of each record written, one entry per record.
            claims: The claims :func:`alias_claims` built for those records.
            conflicts: The claims :func:`attach_alias_targets` returned.
        """
        if data_type != ALIAS_BEARING_DATA_TYPE:
            return
        records = Counter(record_versions)
        claimed = Counter(claim.dump_version for claim in claims)
        lost = Counter(claim.dump_version for claim in conflicts)
        for version, count in records.items():
            held = self._counts.get((data_type, version), AliasSummary())
            self._counts[data_type, version] = AliasSummary(held.records + count, held.aliases + claimed[version], held.conflicts + lost[version])

    def finish(self, data_type: str, version: str | None) -> AliasSummary | None:
        """Return and forget one import's counts, or None for a table that mints no aliases.

        Records with no ``dump_version`` name no import, so they count toward the one finishing.
        """
        if data_type != ALIAS_BEARING_DATA_TYPE:
            return None
        parts = [self._counts.pop((data_type, key), AliasSummary()) for key in {version, None}]
        return AliasSummary(*(sum(column) for column in zip(*parts, strict=True)))


def alias_claims(
    data_type: str,
    payloads: Iterable[tuple[dict[str, Any], uuid.UUID, str | None]],
) -> list[AliasClaim]:
    """Return the identifier aliases a set of release payloads claims, in batch order.

    The ``identifiers`` block is additive within catalog-events v1, so a payload without
    one — every non-release row, and every release produced before ADR 0011 landed —
    contributes nothing rather than failing. A block that is present but carries no
    alias-bearing item likewise contributes nothing.

    Two payloads can claim the same barcode or catalogue number. Both claims are returned;
    :func:`attach_alias_targets` decides which one holds.

    Args:
        data_type: The entity table the payloads belong to.
        payloads: The record payload, the native id it resolved to, and its
            ``dump_version``, in batch order.

    Returns:
        One claim per release and alias; empty for a non-release table.

    Raises:
        common.identifiers.IdentifierValidationError: If a payload carries a malformed
            identifiers block. A block that does not match the promoted contract is a
            producer defect, and the ``ValueError`` it subclasses is classified as a
            deterministic failure rather than retried as an outage.
    """
    if data_type != ALIAS_BEARING_DATA_TYPE:
        return []
    return [
        AliasClaim(ref, native_id, dump_version)
        for data, native_id, dump_version in payloads
        if (block := data.get("identifiers"))
        for ref in alias_refs_for_release(block)
    ]


async def attach_alias_targets(
    conn: AsyncConnection[Any],
    claims: Sequence[AliasClaim],
    logger: Any,
    data_type: str,
) -> list[AliasClaim]:
    """Attach identifier aliases on the caller's transaction and return the claims that lost.

    The alias table holds one native id per ref. Within ``claims`` the first claim is the one
    offered, and ``attach_aliases`` never overwrites an alias that is already present: it
    returns the native id the existing alias points at. So the first release committed with a
    value keeps it, and every other release that prints the value loses its claim.

    Losing is normal, because many releases share a barcode or a catalogue number. It is
    logged at debug and counted for the import's one summary line (:class:`AliasTally`).

    Args:
        conn: A psycopg ``AsyncConnection`` already inside the caller's transaction.
        claims: The claims :func:`alias_claims` built.
        logger: The structured logger of the calling write path.
        data_type: The entity table, for the log line.

    Returns:
        The claims whose alias points at a different native id.
    """
    if not claims:
        return []

    targets: dict[AliasRef, uuid.UUID] = {}
    for claim in claims:
        targets.setdefault(claim.ref, claim.native_id)
    attached = await attach_aliases(conn, targets)
    # A ref absent from the result had its alias closed between the insert and the
    # re-select; nothing is known to conflict there, so it is not counted as one.
    conflicts = [claim for claim in claims if attached.get(claim.ref, claim.native_id) != claim.native_id]

    logger.debug(
        "🏷️ Attached identifier aliases",
        data_type=data_type,
        aliases=len(claims),
        alias_conflicts=len(conflicts),
    )
    return conflicts

"""The two helper steps of README.md's "Run it locally": apply the schema, publish one record.

    uv run python scripts/local-stack.py schema           # or: just local-schema
    uv run python scripts/local-stack.py publish-sample   # or: just local-publish-sample

Both read the loader's own configuration (`TableinatorConfig.from_env`), so a variable the
loader requires is required here too, and a missing one is reported in the same words.

`schema` applies the PostgreSQL half of the pinned `database-schema` revision (the dev
dependency `just setup` installs). The `database-schema` command from that package also
applies the Neo4j schema and fails when there is no Neo4j, which this loader never uses.

`publish-sample` publishes one artist, built from the promoted catalog-event contract's
fixture payload, to the exchange the running loader declared. Start the loader first:
until it has declared its exchange and bound its queue there is nowhere for the record to go.

Both refuse a PostgreSQL or RabbitMQ host that is not loopback: they are for the throwaway
containers in the README, never for a shared stack. Neither prints a credential.
"""

import argparse
import asyncio
import hashlib
import ipaddress
import json
import sys
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import aio_pika
from common import AsyncPostgreSQLPool, parse_postgres_host_port
from groovemap_schema.postgres import create_postgres_schema

from tableinator.catalog_contract import exchange_name
from tableinator.config import TableinatorConfig


CONTRACT = Path(__file__).resolve().parents[1] / "contracts" / "catalog-events" / "v1" / "contract.json"
SAMPLE_ENTITY = "artists"
SAMPLE_ID = "1"


def sample_record() -> dict[str, Any]:
    """Return the one record `publish-sample` sends: the contract's artist fixture, keyed and hashed."""
    payload = json.loads(CONTRACT.read_text())["fixture_payloads"]["discogs"][SAMPLE_ENTITY]
    record: dict[str, Any] = {"id": SAMPLE_ID, **payload}
    record["sha256"] = hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()
    return record


def is_loopback(host: str) -> bool:
    """Return whether `host` names this machine, without resolving it."""
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host.strip("[]")).is_loopback
    except ValueError:
        return False


def postgres_params(config: TableinatorConfig) -> dict[str, Any]:
    """Build the loader's PostgreSQL connection parameters, refusing a non-loopback host."""
    host, port = parse_postgres_host_port(config.postgres_host)
    if not is_loopback(host):
        raise SystemExit(f"POSTGRES_HOST must be loopback for the local stack, got {host!r}")
    return {
        "host": host,
        "port": port,
        "dbname": config.postgres_database,
        "user": config.postgres_username,
        "password": config.postgres_password,
        "connect_timeout": 10,
    }


def amqp_host(config: TableinatorConfig) -> str:
    """Return the RabbitMQ host the loader connects to, refusing a non-loopback one."""
    host = urlsplit(config.amqp_connection).hostname or ""
    if not is_loopback(host):
        raise SystemExit(f"RABBITMQ_HOST must be loopback for the local stack, got {host!r}")
    return host


async def apply_schema(config: TableinatorConfig) -> int:
    """Apply database-schema's PostgreSQL definitions; return how many statements failed."""
    pool = AsyncPostgreSQLPool(
        connection_params=postgres_params(config),
        min_connections=1,
        max_connections=5,
        max_retries=5,
        health_check_interval=3600,
    )
    await pool.initialize()
    try:
        return await create_postgres_schema(pool)
    finally:
        await pool.close()


async def publish_sample(config: TableinatorConfig) -> dict[str, Any]:
    """Publish `sample_record()` to the loader's artists exchange and wait for the broker's confirm."""
    amqp_host(config)
    record = sample_record()
    connection = await aio_pika.connect(config.amqp_connection)
    try:
        # on_return_raises: an exchange with no queue bound returns the record; fail instead.
        channel = await connection.channel(on_return_raises=True)
        exchange = await channel.get_exchange(exchange_name(SAMPLE_ENTITY))
        message = aio_pika.Message(
            json.dumps(record).encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await exchange.publish(message, routing_key="")
    finally:
        await connection.close()
    return record


def main(argv: list[str] | None = None) -> int:
    """Run one step and return the process status."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=["schema", "publish-sample"])
    args = parser.parse_args(argv)
    try:
        config = TableinatorConfig.from_env()
    except ValueError as error:
        print(f"{error}. Export the variables from README.md's 'Run it locally' first.", file=sys.stderr)
        return 2

    if args.step == "schema":
        failures = asyncio.run(apply_schema(config))
        if failures:
            print(f"{failures} PostgreSQL schema statements failed", file=sys.stderr)
            return 1
        print(f"Applied the database-schema PostgreSQL definitions to {config.postgres_database}")
        return 0

    try:
        record = asyncio.run(publish_sample(config))
    except (aio_pika.exceptions.ChannelNotFoundEntity, aio_pika.exceptions.DeliveryError) as error:
        print(
            f"{type(error).__name__}: {exchange_name(SAMPLE_ENTITY)} has no queue bound. Start the loader first (uv run discogs-sql-loader).",
            file=sys.stderr,
        )
        return 1
    print(f"Published to {exchange_name(SAMPLE_ENTITY)}: {json.dumps(record)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

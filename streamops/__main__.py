"""Local diagnostics, replay and data reset."""

import argparse
import asyncio
import json
import os
import shutil
import time
from pathlib import Path

from .context import ContextStore, Event
from .inference import context_server

SERVICE = "order-processor"


def database_path():
    path = Path(os.getenv("STREAMOPS_DB", ".streamops/context.sqlite"))
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def seed_replay(store):
    now = time.time()
    for index, lag in enumerate([0, 6, 45, 70, 100, 130]):
        store.apply(Event(id=f"replay-{index}-{now}", service=SERVICE, timestamp=now - 6 + index,
                          kind="metric", lag=lag, producer_rate=20), now=now)
    return store.query(SERVICE, now=now)


async def doctor(db):
    from confluent_kafka.admin import AdminClient

    from .inference import CONTEXT_TOOLS, infrastructure_server

    print("Docker CLI:", shutil.which("docker") or "unavailable")
    print("Node.js:", shutil.which("node") or "unavailable")
    print("OpenAI live:", "configured" if os.getenv("STREAMOPS_LIVE") == "1" and os.getenv("OPENAI_API_KEY") else "disabled")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    try:
        brokers = AdminClient({"bootstrap.servers": bootstrap}).list_topics(timeout=3).brokers
        print("Kafka brokers:", sorted(brokers))
    except Exception as error:
        print("Kafka unavailable. Start the project broker.", error)
    async with context_server(db) as server:
        tools = [tool.name for tool in await server.list_tools()]
        if set(tools) != set(CONTEXT_TOOLS):
            raise RuntimeError(f"Unexpected context tools: {tools}")
        await server.call_tool("get_service_health", {"service": SERVICE})
        print("SQLite and context MCP:", ", ".join(tools))
    upstream = infrastructure_server()
    if upstream:
        async with upstream:
            tools = [tool.name for tool in await upstream.list_tools()]
            print("Confluent MCP:", ", ".join(tools))
            if "list-topics" in tools:
                result = await upstream.call_tool("list-topics", {})
                if result.isError:
                    raise RuntimeError(str(result.content))
                print("Confluent list-topics:", result.content[0].text)
    else:
        print("Confluent MCP: disabled")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["doctor", "replay", "reset"])
    args = parser.parse_args()
    path = database_path()
    if args.command == "doctor":
        ContextStore(path)
        asyncio.run(doctor(path))
    elif args.command == "replay":
        context = seed_replay(ContextStore(path.with_name("replay.sqlite")))
        print(json.dumps({"mode": "replay", "context": context}, indent=2))
    else:
        ContextStore(path).reset()


if __name__ == "__main__":
    main()

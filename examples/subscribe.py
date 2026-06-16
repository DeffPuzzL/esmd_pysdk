import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from esmd_pysdk import Claim, Config, new_consumer


async def handle_messages(queue: asyncio.Queue) -> None:
    while True:
        msg = await queue.get()
        print(
            f"received message, topic({msg.topic}), rows({msg.rows}), msg_no({msg.msg_no})"
        )
        for unit in msg.msg:
            print(f"\tdata:{unit.data!r}")
        await msg.ack()


async def main() -> None:
    url = "esmd://deffpuzzl:123456@127.0.0.1:8610"
    consumer, err = await new_consumer(url, Config())
    if err:
        print(f"initial client({url}), err:{err}")
        return

    claim = Claim(topics=["fcheck_sharepv"], handle=handle_messages)
    await consumer.kso_subscribe(claim)


if __name__ == "__main__":
    asyncio.run(main())

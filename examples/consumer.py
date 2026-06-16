import asyncio
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from esmd_pysdk import Claim, Config, DelayMode, new_consumer


async def handle_messages(queue: asyncio.Queue) -> None:
    while True:
        msg = await queue.get()
        print(
            f"received message, topic({msg.topic}), rows({msg.rows}), msg_no({msg.msg_no})"
        )
        for unit in msg.msg:
            print(f"\tindex:{unit.index}, data:{unit.data!r}")
        await msg.ack(False)


async def main() -> None:
    url = "esmd://deffpuzzl:123456@127.0.0.1:8610"
    conf = Config(logger=logging.getLogger("esmd").info, session_pool=10)
    consumer, err = await new_consumer(url, conf)
    if err:
        print(f"initial client({url}), err:{err}")
        return

    claim = Claim(topics=["fcheck_sharepv"], handle=handle_messages)
    # BaseServer（默认推荐）: 由服务端时间基线控制消费延迟
    claim.set_delay(DelayMode.BASE_SERVER)
    # IgnoreDelay: 立即消费，不考虑 delay
    # claim.set_delay(DelayMode.IGNORE_DELAY)
    # TimeDelay: 指定延迟窗口（单位毫秒），例如 5 秒
    # claim.set_delay(DelayMode.TIME_DELAY, 5000)
    claim.set_pop_limiter(1)

    await consumer.kso_pop(claim)


if __name__ == "__main__":
    asyncio.run(main())

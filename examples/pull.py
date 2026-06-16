import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from esmd_pysdk import Claim, new_consumer


async def main() -> None:
    url = "esmd://deffpuzzl:123456@127.0.0.1:8610"
    consumer, err = await new_consumer(url)
    if err:
        print(f"initial client({url}), err:{err}")
        return

    claim = Claim(topics=[], handle=None)
    msg, err = await consumer.kso_pull("fcheck_sharepv", claim)
    if err or not msg:
        print(f"pull failure: {err}")
        return
    for unit in msg.msg:
        print(f"data:{unit.data!r}")
    await msg.ack()


if __name__ == "__main__":
    asyncio.run(main())

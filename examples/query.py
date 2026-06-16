import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from esmd_pysdk import Claim, Config, new_consumer


async def main() -> None:
    url = "esmd://deffpuzzl:123456@127.0.0.1:8610"
    consumer, err = await new_consumer(url, Config())
    if err:
        print(f"initial client({url}), err:{err}")
        return

    claim = Claim(topics=[], handle=None)
    claim.try_filter({"biz": "docerv2", "scene": "2222", "fileid": 1})
    claim.set_max_load(10)

    msg, err = await consumer.kso_query("fcheck_sharepv", claim)
    if err or not msg:
        print(f"query failure: {err}")
        await consumer.close()
        return

    print(f"query success, rows:{msg.rows}, msg_no:{msg.msg_no}")
    for unit in msg.msg:
        print(f"\tindex:{unit.index}, data:{unit.data!r}")

    await consumer.close()


if __name__ == "__main__":
    asyncio.run(main())

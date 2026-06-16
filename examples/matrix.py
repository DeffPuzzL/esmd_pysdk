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

    matrix, err = await consumer.kso_matrix("fcheck_sharepv", claim)
    if err:
        print(f"matrix failure: {err}")
        await consumer.close()
        return

    print(f"matrix success, result:{matrix}")
    await consumer.close()


if __name__ == "__main__":
    asyncio.run(main())

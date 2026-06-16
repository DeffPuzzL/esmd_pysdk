import asyncio
import logging
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from esmd_pysdk import Config, ScheduleMode, new_producer, new_producer_message


async def main() -> None:
    url = "esmd://deffpuzzl:123456@127.0.0.1:8610"
    conf = Config(session_pool=10, logger=logging.getLogger("esmd").info)
    producer, err = await new_producer(url, conf)
    if err:
        print(f"initial client({url}), err:{err}")
        return
    producer.keep_retry()

    # DelayTime: 2 秒后投递（单位：毫秒）
    delay_msg = new_producer_message("fcheck_sharepv", b"{'mode':'delay'}")
    delay_msg.index = {"biz": "docerv2", "scene": "delay-demo", "fileid": 1001}
    delay_msg.set_schedule(ScheduleMode.DELAY_TIME, 2000)
    resp, err = await producer.kso_push(delay_msg)
    if err:
        print(f"[delay] resp:{resp}, err:{err}")
    else:
        print("[delay] push success")

    # Punctual: 在未来 5 秒的绝对时间点投递（单位：Unix 毫秒时间戳）
    punctual_msg = new_producer_message("fcheck_sharepv", b"{'mode':'punctual'}")
    punctual_msg.index = {"biz": "docerv2", "scene": "punctual-demo", "fileid": 1002}
    punctual_msg.set_schedule(ScheduleMode.PUNCTUAL, int(time.time() * 1000) + 5000)
    resp, err = await producer.kso_push(punctual_msg)
    if err:
        print(f"[punctual] resp:{resp}, err:{err}")
    else:
        print("[punctual] push success")

    await producer.close()


if __name__ == "__main__":
    asyncio.run(main())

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

    msg = new_producer_message("fcheck_sharepv", b"{'hello': 'world'}")
    msg.index = {
        "biz": "docerv2", 
        "scene": "2222",
        "fileid": 1
    }

    msg.add_header("_KCS_INNER", 9121)
    msg.add_header("proxy", "esmdProxy:101,2")
    # msg.set_frame([1, 2, 3])
    # ServerTime（默认）: 可显式声明，也可不设置
    msg.set_schedule(ScheduleMode.SERVER_TIME)

    # 其它可选演示（默认注释）：
    # DelayTime: msg.set_schedule(ScheduleMode.DELAY_TIME, 2000)  # 延迟 2 秒
    # Punctual: msg.set_schedule(ScheduleMode.PUNCTUAL, int(time.time() * 1000) + 5000)  # 5 秒后绝对时间

    resp, err = await producer.kso_push(msg)
    if err:
        print(f"resp:{resp}, err:{err}")
    else:
        print("push success")

    await producer.close()


if __name__ == "__main__":
    asyncio.run(main())

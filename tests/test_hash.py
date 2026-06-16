from esmd_pysdk.utils import hash_cond


def test_hash_cond_stable():
    cond = {"biz": "docerv2", "scene": "2222", "fileid": 1}
    assert hash_cond(cond) == 16208479835997970785

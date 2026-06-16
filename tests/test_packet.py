from esmd_pysdk.packet import decode_header, encode_header


def test_packet_header_roundtrip():
    header = encode_header(0, 23, 5)
    decoded = decode_header(header)
    assert decoded.zip_type == 0
    assert decoded.mid == 23
    assert decoded.size == 5

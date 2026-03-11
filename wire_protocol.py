#!/usr/bin/env python3
"""Wire protocol — binary message framing and serialization.

One file. Zero deps. Does one thing well.

Implements length-prefixed framing, request/response multiplexing,
and a simple RPC protocol. Foundation of gRPC, database drivers, game networking.
"""
import struct, sys, io, hashlib

# Message types
MSG_REQUEST = 0x01
MSG_RESPONSE = 0x02
MSG_PING = 0x03
MSG_PONG = 0x04
MSG_ERROR = 0x05

class Message:
    """Wire format: [magic:2][version:1][type:1][id:4][length:4][checksum:4][payload]"""
    MAGIC = b'\xCA\xFE'
    VERSION = 1
    HEADER_SIZE = 16

    def __init__(self, msg_type, msg_id, payload=b''):
        self.msg_type = msg_type
        self.msg_id = msg_id
        self.payload = payload if isinstance(payload, bytes) else payload.encode()

    def encode(self):
        checksum = struct.unpack('<I', hashlib.md5(self.payload).digest()[:4])[0]
        header = struct.pack('<2sBBIII',
            self.MAGIC, self.VERSION, self.msg_type,
            self.msg_id, len(self.payload), checksum)
        return header + self.payload

    @classmethod
    def decode(cls, data):
        if len(data) < cls.HEADER_SIZE:
            return None, data
        magic, version, msg_type, msg_id, length, checksum = struct.unpack_from('<2sBBIII', data)
        if magic != cls.MAGIC:
            raise ValueError(f"Bad magic: {magic}")
        if version != cls.VERSION:
            raise ValueError(f"Unsupported version: {version}")
        total = cls.HEADER_SIZE + length
        if len(data) < total:
            return None, data  # Incomplete
        payload = data[cls.HEADER_SIZE:total]
        actual_checksum = struct.unpack('<I', hashlib.md5(payload).digest()[:4])[0]
        if actual_checksum != checksum:
            raise ValueError("Checksum mismatch")
        return cls(msg_type, msg_id, payload), data[total:]

    def __repr__(self):
        type_names = {1: 'REQ', 2: 'RSP', 3: 'PING', 4: 'PONG', 5: 'ERR'}
        tn = type_names.get(self.msg_type, f'0x{self.msg_type:02x}')
        return f"Msg({tn}, id={self.msg_id}, {len(self.payload)}B)"


class FrameBuffer:
    """Accumulates bytes and yields complete messages."""
    def __init__(self):
        self.buffer = b''

    def feed(self, data):
        self.buffer += data
        messages = []
        while True:
            msg, self.buffer = Message.decode(self.buffer)
            if msg is None:
                break
            messages.append(msg)
        return messages


class RPCCodec:
    """Simple RPC: method + args encoded in payload."""
    @staticmethod
    def encode_request(method, args=None):
        parts = [method.encode()]
        for arg in (args or []):
            ab = arg.encode() if isinstance(arg, str) else str(arg).encode()
            parts.append(ab)
        return b'\x00'.join(parts)

    @staticmethod
    def decode_request(payload):
        parts = payload.split(b'\x00')
        method = parts[0].decode()
        args = [p.decode() for p in parts[1:]]
        return method, args

    @staticmethod
    def encode_response(result, error=None):
        if error:
            return b'\x01' + error.encode()
        return b'\x00' + (result.encode() if isinstance(result, str) else result)

    @staticmethod
    def decode_response(payload):
        if payload[0:1] == b'\x01':
            return None, payload[1:].decode()
        return payload[1:].decode(), None


def main():
    print("=== Wire Protocol ===\n")

    # Encode/decode
    msg = Message(MSG_REQUEST, 1, b"hello world")
    encoded = msg.encode()
    print(f"Original:  {msg}")
    print(f"Encoded:   {len(encoded)} bytes: {encoded.hex()[:40]}...")

    decoded, rest = Message.decode(encoded)
    print(f"Decoded:   {decoded}")
    print(f"Payload:   {decoded.payload}")
    assert rest == b''

    # Frame buffer with fragmented delivery
    print("\n=== Frame Buffer (simulated network) ===")
    msgs = [Message(MSG_REQUEST, i, f"request-{i}".encode()) for i in range(5)]
    wire = b''.join(m.encode() for m in msgs)

    fb = FrameBuffer()
    # Simulate chunked delivery
    chunks = [wire[i:i+10] for i in range(0, len(wire), 10)]
    total_received = 0
    for chunk in chunks:
        received = fb.feed(chunk)
        total_received += len(received)
        if received:
            print(f"  Chunk {len(chunk):2d}B → {len(received)} message(s): {received}")
    print(f"Total: {total_received} messages from {len(chunks)} chunks")

    # RPC
    print("\n=== RPC Codec ===")
    req = RPCCodec.encode_request("get_user", ["42"])
    method, args = RPCCodec.decode_request(req)
    print(f"Request: method={method}, args={args}")

    resp = RPCCodec.encode_response('{"id": 42, "name": "Rogue"}')
    result, err = RPCCodec.decode_response(resp)
    print(f"Response: result={result}, error={err}")

if __name__ == "__main__":
    main()

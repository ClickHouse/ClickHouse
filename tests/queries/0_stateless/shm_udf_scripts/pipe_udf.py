#!/usr/bin/python3

# Return the same rows as `shm_udf.py` so the two transports' counters can be compared.
import sys

for row in sys.stdin.buffer:
    sys.stdout.buffer.write(b"Key " + row)
    sys.stdout.buffer.flush()

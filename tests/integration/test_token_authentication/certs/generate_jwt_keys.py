#!/usr/bin/env python3
"""Regenerate the JWT signing key material for test_token_authentication.

Produces two committed, static artifacts:
  - jwt-private-key.pem : RSA private key the test signs JWTs with.
  - jwks.json           : the matching public key as a JWKS, mounted into the
                          server and referenced by configs/token_processors.xml
                          via <static_jwks_file>.

These are test-only keys with no security value; they are checked in so the
config is fully static. Re-run this script only if you need to rotate them:

    python3 generate_jwt_keys.py
"""
import base64
import json
import os

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

KID = "test-key-1"
SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))


def _b64url_uint(value: int) -> str:
    raw = value.to_bytes((value.bit_length() + 7) // 8, "big")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def main() -> None:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    private_pem = private_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )

    numbers = private_key.public_key().public_numbers()
    jwks = {
        "keys": [
            {
                "kty": "RSA",
                "use": "sig",
                "alg": "RS256",
                "kid": KID,
                "n": _b64url_uint(numbers.n),
                "e": _b64url_uint(numbers.e),
            }
        ]
    }

    with open(os.path.join(SCRIPT_DIR, "jwt-private-key.pem"), "wb") as f:
        f.write(private_pem)
    with open(os.path.join(SCRIPT_DIR, "jwks.json"), "w", encoding="utf-8") as f:
        json.dump(jwks, f, indent=2)
        f.write("\n")

    print("wrote jwt-private-key.pem and jwks.json (kid=%s)" % KID)


if __name__ == "__main__":
    main()

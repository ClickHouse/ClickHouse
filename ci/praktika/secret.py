import dataclasses
import json
import os
from typing import List, Union


class SecretFetchFailed(RuntimeError):
    """The request for a secret's value did not complete, so the value is unknown. A
    caller that can run without the secret may treat this as a transient lapse."""


class SecretMisconfigured(RuntimeError):
    """A secret's value is absent, empty or unusable: the request reached the store and
    was answered, so retrying or tolerating it would hide a real misconfiguration."""


# AWS client-error codes that mean the store answered and the secret simply is not
# there. Absence is a misconfiguration, not a transient fetch failure, so these are
# mapped to `SecretMisconfigured` while every other boto error stays `SecretFetchFailed`.
_SECRET_NOT_FOUND_ERROR_CODES = frozenset(
    {
        "ParameterNotFound",
        "ParameterVersionNotFound",
        "ResourceNotFoundException",
    }
)


def _classify_aws_error(e, message):
    """Return the typed exception for a boto failure: `SecretMisconfigured` when the
    store reported the secret as not found, `SecretFetchFailed` otherwise."""
    from botocore.exceptions import ClientError

    code = ""
    if isinstance(e, ClientError):
        code = e.response.get("Error", {}).get("Code", "")
    if code in _SECRET_NOT_FOUND_ERROR_CODES:
        return SecretMisconfigured(f"{message}: {e}")
    return SecretFetchFailed(f"{message}: {e}")


def _extract_secret_json_value(secret_string, root, key):
    """Return the non-empty string at ``key`` in a JSON-object secret blob.

    One broad guard on purpose: anything that isn't a plain, non-empty string
    becomes ``SecretMisconfigured`` — invalid JSON, a non-object top level
    (``[]``/``null`` -> ``TypeError``), a missing key, or an empty/null/non-string
    value. That leaves no parse/extract edge case un-handled, so both the single
    and batched accessors stay a one-liner."""
    try:
        value = json.loads(secret_string)[key]
    except Exception as e:
        raise SecretMisconfigured(
            f"Secret [{root}] is missing key [{key}] or is not a valid JSON object: {e}"
        ) from e
    if not isinstance(value, str) or not value:
        raise SecretMisconfigured(
            f"Secret [{root}] key [{key}] is empty or not a string value"
        )
    return value


class Secret:

    class Type:
        AWS_SSM_PARAMETER = "aws parameter"
        AWS_SSM_SECRET = "aws secret"
        GH_SECRET = "gh secret"
        GH_VAR = "gh var"

    @dataclasses.dataclass
    class Config:
        name: Union[List[str], str]
        type: str
        region: str = ""

        def is_gh_secret(self):
            return self.type == Secret.Type.GH_SECRET

        def is_gh_var(self):
            return self.type == Secret.Type.GH_VAR

        def _resolve_region(self):
            from .settings import Settings

            return (
                self.region
                or getattr(Settings, "AWS_REGION", "")
                or os.environ.get("AWS_DEFAULT_REGION", "")
                or os.environ.get("AWS_REGION", "")
            )

        def _boto3_client(self, service):
            import boto3

            region = self._resolve_region()
            if not region:
                raise RuntimeError(
                    f"AWS region is not set for secret [{self.name}]"
                )
            return boto3.client(service, region_name=region)

        def get_value(self):
            if self.type == Secret.Type.AWS_SSM_PARAMETER:
                if isinstance(self.name, list):
                    return self.get_aws_ssm_parameters()
                else:
                    return self.get_aws_ssm_parameter()
            if self.type == Secret.Type.AWS_SSM_SECRET:
                if isinstance(self.name, list):
                    return self.get_aws_ssm_secrets_batched()
                else:
                    return self.get_aws_ssm_secret()
            elif self.type in (Secret.Type.GH_SECRET, Secret.Type.GH_VAR):
                if isinstance(self.name, list):
                    res = []
                    for name in self.name:
                        res.append(Secret.Config(name=name, type=self.type).get_value())
                    return res
                else:
                    return self.get_gh_secret()
            else:
                assert False, f"Not supported secret type, secret [{self}]"

        def get_aws_ssm_parameter(self):
            from botocore.exceptions import BotoCoreError, ClientError

            try:
                # Client creation fetches credentials, an infra failure; a missing region is a config error (`RuntimeError`), kept fatal.
                client = self._boto3_client("ssm")
                res = client.get_parameter(
                    Name=self.name,
                    WithDecryption=True,
                )
            except (BotoCoreError, ClientError) as e:
                raise _classify_aws_error(
                    e, f"Failed to fetch parameter [{self.name}]"
                ) from e
            value = res.get("Parameter", {}).get("Value", "")
            if not value:
                raise SecretMisconfigured(f"Empty value for parameter [{self.name}]")
            return value

        def get_aws_ssm_parameters(self):
            """
            Request multiple parameters at once to avoid rate limiting
            """
            from botocore.exceptions import BotoCoreError, ClientError

            assert isinstance(self.name, list)
            try:
                # Client creation fetches credentials, an infra failure; a missing region is a config error (`RuntimeError`), kept fatal.
                client = self._boto3_client("ssm")
                res = client.get_parameters(
                    Names=self.name,
                    WithDecryption=True,
                )
            except (BotoCoreError, ClientError) as e:
                raise _classify_aws_error(
                    e, f"Failed to fetch parameters {self.name}"
                ) from e
            name_to_value = {
                parameter.get("Name", ""): parameter.get("Value", "")
                for parameter in res.get("Parameters", [])
            }

            for n in self.name:
                if n not in name_to_value:
                    raise SecretMisconfigured(f"Failed to get value for parameter [{n}]")
                if not name_to_value[n]:
                    raise SecretMisconfigured(f"Empty value for parameter [{n}]")

            return [name_to_value[name] for name in self.name]

        def get_aws_ssm_secret(self):
            from botocore.exceptions import BotoCoreError, ClientError

            name, secret_key_name = self.name, ""
            if "." in self.name:
                name, secret_key_name = self.name.split(".", 1)
            try:
                client = self._boto3_client("secretsmanager")
                res = client.get_secret_value(SecretId=name)
            except (BotoCoreError, ClientError) as e:
                raise _classify_aws_error(e, f"Failed to fetch secret [{name}]") from e
            secret_string = res.get("SecretString", "")
            if not secret_string:
                raise SecretMisconfigured(f"Empty value for secret [{name}]")
            if secret_key_name:
                return _extract_secret_json_value(secret_string, name, secret_key_name)
            return secret_string

        def get_aws_ssm_secrets_batched(self):
            """
            Fetch multiple secrets efficiently, making one CLI call per unique root
            secret. Secrets sharing the same root (e.g. "vault.key1" and "vault.key2")
            are resolved from a single get_secret_value response parsed in Python,
            which correctly handles multi-line values such as PEM keys.
            """
            assert isinstance(self.name, list)

            # Parse each name into (root, key); key is None when there is no dot
            parsed = [(n.split(".", 1) if "." in n else (n, None)) for n in self.name]

            # Group indices by root, preserving insertion order
            root_to_indices: dict = {}
            for i, (root, _) in enumerate(parsed):
                root_to_indices.setdefault(root, []).append(i)

            results = [None] * len(self.name)
            from botocore.exceptions import BotoCoreError, ClientError

            try:
                client = self._boto3_client("secretsmanager")
            except (BotoCoreError, ClientError) as e:
                raise _classify_aws_error(
                    e, "Failed to create secretsmanager client"
                ) from e

            for root, indices in root_to_indices.items():
                try:
                    res = client.get_secret_value(SecretId=root)
                except (BotoCoreError, ClientError) as e:
                    raise _classify_aws_error(e, f"Failed to fetch secret [{root}]") from e
                secret_string = res.get("SecretString", "")
                if not secret_string:
                    raise SecretMisconfigured(f"Empty value for secret [{root}]")
                # Keyed entries validate+extract via the shared helper; keyless
                # entries return the raw (already non-empty) secret string, so a
                # root requested without any key never needs to be valid JSON.
                for idx, key in zip(indices, [parsed[idx][1] for idx in indices]):
                    results[idx] = (
                        _extract_secret_json_value(secret_string, root, key)
                        if key is not None
                        else secret_string
                    )

            return results

        def get_gh_secret(self):
            res = os.getenv(f"{self.name}")
            if not res:
                raise RuntimeError(
                    f"Failed to get GH_SECRET [{self.name}]: env var is unset or empty"
                )
            return res

        def join_with(self, other):
            """
            Join secrets of the same type and region, to allow requesting all at once and save on api calls if applicable
            """
            assert self.type == other.type or all(
                type_ in (Secret.Type.GH_SECRET, Secret.Type.GH_VAR)
                for type_ in (self.type, other.type)
            ), f"Secrets must have the same type [{self.type}] and [{other.type}]"
            assert (
                self.region == other.region
            ), f"Secrets must have the same region [{self.region}] and [{other.region}]"
            assert (
                self.name != other.name
            ), f"Secrets must have different names [{self.name}] and [{other.name}]"
            assert isinstance(
                other.name, str
            ), f"Secret [{other.name}] must be single name"

            names = list(self.name) if isinstance(self.name, list) else [self.name]
            names.append(other.name)
            return Secret.Config(name=names, type=self.type, region=self.region)

        def __repr__(self):
            return self.name

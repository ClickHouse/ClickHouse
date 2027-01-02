import dataclasses
import functools
import hashlib
import json
import os
import re
from hashlib import md5
from pathlib import Path
from typing import List

from .docker import Docker
from .info import Info
from .job import Job
from .settings import Settings
from .utils import Shell, Utils


def _is_local_run():
    """Check if running locally. Returns False if can't determine (e.g., during workflow generation)."""
    try:
        return Info().is_local_run
    except Exception:
        # During workflow generation, Info can't be initialized - treat as CI mode
        return False


class Digest:
    def __init__(self):
        self.digest_cache = {}
        self.file_digest_cache = {}

    @staticmethod
    def _hash_digest_config(digest_config: Job.CacheDigestConfig) -> str:
        data_dict = dataclasses.asdict(digest_config)
        hash_obj = md5()
        hash_obj.update(str(data_dict).encode())
        hash_string = hash_obj.hexdigest()
        return hash_string

    @classmethod
    def get_null_digest(cls):
        return "f" * Settings.CACHE_DIGEST_LEN

    def calc_job_digest(self, job_config: Job.Config, docker_digests, artifact_configs):
        config = job_config.digest_config
        if not config:
            return self.get_null_digest()

        cache_key = self._hash_digest_config(config)

        if cache_key in self.digest_cache:
            print(
                f"calc digest for job [{job_config.name}]: hash_key [{cache_key}] - from cache"
            )
            digest = self.digest_cache[cache_key]
        else:
            included_files = Utils.traverse_paths(
                job_config.digest_config.include_paths,
                job_config.digest_config.exclude_paths,
                sorted=True,
                dir_links=True,
            )
            print(
                f"calc digest for job [{job_config.name}]: hash_key [{cache_key}], include [{len(included_files)}] files"
            )

            hash_md5 = hashlib.md5()
            for file_path in included_files:
                hash_md5.update(os.fsencode(os.path.normpath(file_path)) + b"\0")
                hash_md5.update(self._file_digest(file_path))
            submodules_shas = Digest.get_submodule_shas(config)
            if submodules_shas:
                hash_md5.update(submodules_shas.encode())
            digest = hash_md5.hexdigest()[: Settings.CACHE_DIGEST_LEN]

        self.digest_cache[cache_key] = digest

        if (
            job_config.run_in_docker
            and ":" not in job_config.run_in_docker.split("+")[0]
        ):  # if : in image name - there is a tag, thus it's not managed by praktika e.g.: ubuntu:22.04
            # respect docker digest in the job digest
            docker_digest = docker_digests[job_config.run_in_docker.split("+")[0]]
            digest = "-".join([docker_digest, digest])

        job_config_dict = dataclasses.asdict(job_config)

        drop_fields = [
            "requires",
            "enable_commit_status",
            "allow_failure",
            "force_success",
            "digest_config",
        ]
        filtered_job_dict = {
            k: v for k, v in job_config_dict.items() if k not in drop_fields
        }
        # add Articat.Configs list to the job config dict so that changed Articat.Config object affects job digest
        job_provides_artifact_configs = []
        for a in job_config.provides:
            if a in artifact_configs:
                job_provides_artifact_configs.append(
                    dataclasses.asdict(artifact_configs[a])
                )
        filtered_job_dict["provides"] = job_provides_artifact_configs
        # Docker memory-limit flags and the memory budgets derived from them are
        # computed from the physical memory of the host that evaluates the job
        # configs. The digest is calculated in "Config Workflow", whose runner is
        # not the job's one and has a slightly different amount of memory from run
        # to run, so these values would give the job a new digest - and a cache
        # miss - on every run, including a rerun of the same commit. The job applies
        # the limits of its own runner anyway. Mask the byte count of the memory
        # flags and of memory-budget env vars (names ending in MEM/LIMIT/BUDGET,
        # e.g. CI_DIND_JOB_MEM), so that unrelated numeric values (e.g. a revision
        # in an env var) keep affecting the digest.
        if filtered_job_dict.get("run_in_docker"):
            masked = re.sub(
                r"(--(?:memory|memory-reservation|memory-swap|kernel-memory)=)\d+",
                r"\1<bytes>",
                filtered_job_dict["run_in_docker"],
            )
            masked = re.sub(
                r"(--env=\w*(?:MEM|LIMIT|BUDGET)=)\d+",
                r"\1<bytes>",
                masked,
            )
            filtered_job_dict["run_in_docker"] = masked

        config_digest = hashlib.md5(
            json.dumps(filtered_job_dict, sort_keys=True).encode()
        ).hexdigest()[: min(Settings.CACHE_DIGEST_LEN // 4, 4)]
        return digest + "-" + config_digest

    def calc_docker_digest(
        self,
        docker_config: Docker.Config,
        dependency_configs: List[Docker.Config],
        hash_md5=None,
    ):
        """

        :param hash_md5:
        :param dependency_configs: list of Docker.Config(s) that :param docker_config: depends on
        :param docker_config: Docker.Config to calculate digest for
        :return:
        """
        if not _is_local_run():
            print(f"Calculate digest for docker [{docker_config.name}]")
        paths = Utils.traverse_path(docker_config.path, sorted=True)
        if not hash_md5:
            hash_md5 = hashlib.md5()

        dependencies = []
        for dependency_name in docker_config.depends_on:
            for dependency_config in dependency_configs:
                if dependency_config.name == dependency_name:
                    if not _is_local_run():
                        print(
                            f"Add docker [{dependency_config.name}] as dependency for docker [{docker_config.name}] digest calculation"
                        )
                    dependencies.append(dependency_config)

        for dependency in dependencies:
            _ = self.calc_docker_digest(dependency, dependency_configs, hash_md5)

        for path in paths:
            _ = self._calc_file_digest(path, hash_md5=hash_md5)

        return hash_md5.hexdigest()[: Settings.CACHE_DIGEST_LEN]

    @staticmethod
    def get_submodule_shas(digest_config=None):
        """
        Returns the SHAs of all submodules, one per line, or only of those affecting the job
        with :param digest_config:
        """
        if digest_config is None:
            return Shell.get_output(
                "git submodule | awk '{print $1}' | sed 's/^[+-]//'", verbose=True
            )
        return "\n".join(
            sha
            for sha, path in Digest._get_submodules()
            if digest_config.is_affected_by_submodule(path)
        )

    @staticmethod
    def get_submodule_shas_for_jobs(jobs):
        """
        Returns the SHAs of the submodules affecting at least one of :param jobs:, one per line.
        A job without a digest config is affected by all submodules.
        """
        return "\n".join(
            sha
            for sha, path in Digest._get_submodules()
            if any(
                job.digest_config is None
                or job.digest_config.is_affected_by_submodule(path)
                for job in jobs
            )
        )

    @staticmethod
    @functools.cache
    def _get_submodules():
        """Returns the list of (sha, path) of all submodules"""
        return [
            tuple(line.split(" ", 1))
            for line in Shell.get_output(
                "git submodule | awk '{print $1, $2}' | sed 's/^[+-]//'", verbose=True
            ).splitlines()
        ]

    def _file_digest(self, file_path):
        digest = self.file_digest_cache.get(file_path)
        if digest is None:
            if os.path.isdir(file_path):  # a symlink to a directory, see `dir_links`
                digest = hashlib.md5(os.fsencode(os.readlink(file_path))).digest()
                digest += b"l"
            else:
                digest = self._calc_file_digest(file_path, hashlib.md5()).digest()
                digest += b"x" if os.access(file_path, os.X_OK) else b"-"
            self.file_digest_cache[file_path] = digest
        return digest

    @staticmethod
    def _calc_file_digest(file_path, hash_md5):
        # Resolve file path if it's a symbolic link
        resolved_path = file_path
        if Path(file_path).is_symlink():
            resolved_path = os.path.realpath(file_path)
            if not Path(resolved_path).is_file():
                print(
                    f"WARNING: No valid file resolved by link {file_path} -> {resolved_path} - skipping digest calculation"
                )
                return hash_md5

        with open(resolved_path, "rb") as f:
            for chunk in iter(lambda: f.read(4096), b""):
                hash_md5.update(chunk)

        return hash_md5

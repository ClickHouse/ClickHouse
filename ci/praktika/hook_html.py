import dataclasses
import json
from pathlib import Path
from typing import List

from ._environment import _Environment
from .info import Info
from .parser import WorkflowConfigParser
from .result import Result, ResultInfo, _ResultS3
from .runtime import RunConfig
from .s3 import S3
from .settings import Settings
from .host_metrics import HostMetricsCollector
from .usage import ComputeUsage, PipelineUtilization, StorageUsage
from .utils import Utils


@dataclasses.dataclass
class GitCommit:
    sha: str
    message: str = ""
    # date: str

    @staticmethod
    def from_json(file) -> List["GitCommit"]:
        commits = []
        json_data = None
        try:
            with open(file, "r", encoding="utf-8") as f:
                json_data = json.load(f)
            commits = [
                GitCommit(
                    message=commit["message"],
                    sha=commit["sha"],
                )
                for commit in json_data
            ]
        except Exception as e:
            print(f"ERROR: Failed to deserialize commit's data [{json_data}], ex: [{e}]")

        return commits

    @classmethod
    def update_s3_data(cls):
        env = _Environment.get()
        sha = env.SHA
        if not sha:
            print("WARNING: Failed to retrieve commit sha")
            return
        commits = cls.pull_from_s3()
        for commit in commits:
            if sha == commit.sha:
                print(f"INFO: Sha already present in commits data [{sha}] - skip data update")
                return
        commits.append(GitCommit(sha=sha, message=env.COMMIT_MESSAGE))
        commits = commits[-20:]  # limit maximum number of commits from the past to show in the report
        cls.push_to_s3(commits)
        return

    @classmethod
    def dump(cls, commits):
        commits_ = []
        for commit in commits:
            commits_.append(dataclasses.asdict(commit))
        with open(cls.file_name(), "w", encoding="utf8") as f:
            json.dump(commits_, f)

    @classmethod
    def get_s3_path(cls):
        env = _Environment.get()
        if env.PR_NUMBER:
            s3suffix = f"PRs/{env.PR_NUMBER}"
        else:
            assert env.BRANCH
            s3suffix = f"REFs/{env.BRANCH}"
        # Scope the commits list by workflow so that branch-sharing workflows
        # (push vs. cron vs. dispatch on main/master) each keep their own sha
        # selector, instead of clobbering a single per-branch commits.json.
        assert env.WORKFLOW_NAME
        s3suffix += f"/{Utils.normalize_string(env.WORKFLOW_NAME)}"
        return f"{Settings.S3_REPORT_BUCKET}/{s3suffix}"

    @classmethod
    def pull_from_s3(cls):
        local_path = Path(cls.file_name())
        file_name = local_path.name
        s3_path = f"{cls.get_s3_path()}/{file_name}"
        if not S3.copy_file_from_s3(s3_path=s3_path, local_path=local_path, no_strict=True):
            print(f"WARNING: failed to cp file [{s3_path}] from s3")
            return []
        return cls.from_json(local_path)

    @classmethod
    def push_to_s3(cls, commits):
        print(f"INFO: push commits data to s3, commits num [{len(commits)}]")
        cls.dump(commits)
        local_path = Path(cls.file_name())
        file_name = local_path.name
        s3_path = f"{cls.get_s3_path()}/{file_name}"
        if not S3.copy_file_to_s3(s3_path=s3_path, local_path=local_path, text=True, no_strict=True):
            print(f"WARNING: failed to cp file [{local_path}] to s3")

    @classmethod
    def file_name(cls):
        return f"{Settings.TEMP_DIR}/commits.json"


class HtmlRunnerHooks:
    @classmethod
    def _build_pending_summary(cls, _workflow, config_job_running):
        """Build the initial workflow report summary: every job PENDING, the
        summary RUNNING with a fresh start_time and the standard header ext keys.
        Returns ``(summary_result, report_url)``.

        ``config_job_running`` reads the Config job's live Result from fs — true
        when this runs *inside* the Config job (GitHub Actions). The orchestrator
        creates the summary before the Config job runs and passes False, so the
        Config job is seeded PENDING like every other job."""
        env = _Environment.get()
        results = []
        for job in _workflow.jobs:
            if config_job_running and job.name == Settings.CI_CONFIG_JOB_NAME:
                # fetch running status with start_time for current job
                result = Result.from_fs(job.name)
            else:
                result = Result.create_new(job.name, Result.Status.PENDING)
            results.append(result)
        summary_result = Result.create_new(_workflow.name, Result.Status.RUNNING, results=results)
        summary_result.start_time = Utils.timestamp()
        # Job dependency graph (job name -> list of jobs it needs to finish),
        # kept on the summary ext so the report timeline can show it on hover.
        # Lives on the summary (not per-job rows, which get replaced as jobs
        # complete), so it survives every subsequent report update. Use the
        # parsed workflow `needs` (resolved to job names) rather than the raw
        # `requires`, which lists artifact names — those would never match a
        # timeline row.
        parsed_jobs = WorkflowConfigParser(_workflow).parse().workflow_yaml_config.job_to_config
        job_requires = {
            job.name: list(parsed_jobs[job.name].needs)
            for job in _workflow.jobs
            if job.name in parsed_jobs
        }
        summary_result.add_ext_key_value("job_requires", job_requires)
        # Job chains (jobs colocated on one runner, run back-to-back in
        # order). Each entry is an ordered [head, m2, ..., tail] job-name list.
        # Kept on the summary ext — like job_requires — so the report timeline
        # can highlight a whole chain when any member is hovered. Empty list
        # when the workflow declares no job chains (native engine only).
        job_chains = _workflow.get_job_chains()
        summary_result.add_ext_key_value("job_chains", job_chains)
        info = Info()
        report_url_current_sha = info.get_report_url(latest=False)
        summary_result.add_ext_key_value("pr_title", info.pr_title).add_ext_key_value("git_branch", info.git_branch).add_ext_key_value("report_url", report_url_current_sha).add_ext_key_value(
            "commit_sha", env.SHA
        ).add_ext_key_value("commit_message", env.COMMIT_MESSAGE).add_ext_key_value("repo_name", env.REPOSITORY).add_ext_key_value("pr_number", env.PR_NUMBER).add_ext_key_value(
            "run_url", env.RUN_URL
        ).add_ext_key_value("change_url", env.CHANGE_URL).add_ext_key_value("commit_url", env.COMMIT_URL).add_ext_key_value("workflow_name", env.WORKFLOW_NAME).add_ext_key_value("base_branch", env.BASE_BRANCH)
        return summary_result, report_url_current_sha

    @classmethod
    def _write_summary_to_s3(cls, summary_result, report_url_current_sha):
        summary_result.dump()
        # version=0 is a destructive create/reset; only a single exclusive writer
        # may issue it. GitHub Actions: the Config job, once at workflow start.
        # Native: the orchestrator, once at fresh-run start (see
        # WorkflowState.create_initial_report / orchestrator/REPORT_OWNERSHIP.md).
        assert _ResultS3.copy_result_to_s3_with_version(summary_result, version=0)
        print(f"CI Status page url [{report_url_current_sha}]")
        GitCommit.update_s3_data()

    @classmethod
    def push_pending_ci_report(cls, _workflow):
        # Native path: the orchestrator OWNS the workflow report end to end — it
        # creates the initial summary (WorkflowState.create_initial_report) and
        # re-asserts every finished job's row each loop. The Config job must not
        # touch the summary, or its version=0 write would race/wipe the
        # orchestrator's rows. GitHub Actions has no orchestrator, so there the
        # Config job stays the sole creator. See orchestrator/REPORT_OWNERSHIP.md.
        env = _Environment.get()
        if env.ORCHESTRATOR_OWNS_REPORT:
            print("Skip pending CI report push — orchestrator owns the report")
            return
        summary_result, url = cls._build_pending_summary(
            _workflow, config_job_running=True
        )
        cls._write_summary_to_s3(summary_result, url)

    @classmethod
    def create_initial_report(cls, _workflow):
        """Orchestrator-owned creation of the initial report summary (native
        path). Mirrors push_pending_ci_report but seeds the Config job PENDING
        (it has not run yet); called once by the orchestrator at fresh-run start,
        after which publish_report re-asserts each job row every loop."""
        summary_result, url = cls._build_pending_summary(
            _workflow, config_job_running=False
        )
        cls._write_summary_to_s3(summary_result, url)

    @classmethod
    def configure(cls, _workflow):
        # Generate initial Results for all jobs in the workflow
        # Native path: Orchestrator is the single report writer
        if _Environment.get().ORCHESTRATOR_OWNS_REPORT:
            print("Skip configure SKIPPED-row write — orchestrator owns the report")
            return
        # GH Actions path:
        if _workflow.enable_cache:
            workflow_config = RunConfig.from_fs(_workflow.name)
            skipped_jobs = workflow_config.cache_success
            filtered_job_and_reason = workflow_config.filtered_jobs
            job_cache_records = workflow_config.cache_jobs
            results = []
            info = Info()
            for skipped_job in skipped_jobs:
                if skipped_job not in filtered_job_and_reason:
                    cache_record = job_cache_records[skipped_job]
                    report_link = info.get_specific_report_url(
                        pr_number=cache_record.pr_number,
                        branch=cache_record.branch,
                        sha=cache_record.sha,
                        job_name=skipped_job,
                        workflow_name=cache_record.workflow,
                    )
                    result = Result.create_new(
                        skipped_job,
                        Result.Status.SKIPPED,
                        [report_link],
                        "reused from cache",
                    )
                else:
                    result = Result.create_new(
                        skipped_job,
                        Result.Status.SKIPPED,
                        info=filtered_job_and_reason[skipped_job],
                    )
                results.append(result)
            if results:
                assert _ResultS3.update_workflow_results(_workflow.name, new_sub_results=results) is None, "Workflow status supposed to remain 'running'"

    @classmethod
    def pre_run(cls, _workflow, _job):
        if _Environment.get().ORCHESTRATOR_OWNS_REPORT:
            # Native path: the orchestrator owns the workflow summary. It emits
            # this job's RUNNING row and clears a re-run job's stale workflow-level
            # messages itself (see WorkflowState.publish_report), so the runner
            # must not write the summary here — doing so would race the
            # orchestrator's version-CAS.
            return
        result = Result.from_fs(_job.name)
        # Clear stale workflow-level report messages from this job's previous
        # run so that resolved warnings/errors don't persist after a rerun.
        _ResultS3.update_workflow_results(
            workflow_name=_workflow.name,
            new_sub_results=result,
            clear_report_sources=[_job.name],
        )

    @classmethod
    def run(cls, _workflow, _job):
        pass

    @classmethod
    def post_run(cls, _workflow, _job):
        result = Result.from_fs(_job.name)
        env = _Environment.get()
        if env.WORKFLOW_JOB_DATA:
            result.add_ext_key_value("run_url", Info().get_job_url())
        _ResultS3.upload_result_files_to_s3(result).dump()
        storage_usage = None
        if StorageUsage.exist():
            StorageUsage.add_uploaded(result.file_name())  # add Result file beforehand to upload actual storage usage data
            print("Storage usage data found - add to Result")
            storage_usage = StorageUsage.from_fs()
            result.ext["storage_usage"] = storage_usage
        # Accumulate the whole-pipeline utilization KPI from this job's host
        # metrics, but only for jobs substantial enough to be worth right-sizing.
        pipeline_utilization = None
        job_metrics = result.ext.get("metrics")
        if job_metrics and HostMetricsCollector.qualifies(job_metrics):
            pipeline_utilization = PipelineUtilization.from_job_metrics(job_metrics)

        report_messages = env.REPORT_MESSAGES
        _ResultS3.append_report_messages(result, report_messages)
        _ResultS3.copy_result_to_s3(result)

        if env.ORCHESTRATOR_OWNS_REPORT:
            # Native path: the orchestrator is the sole writer of the workflow
            # summary — each drive loop it re-asserts every job row, the
            # dependee-DROPPED cascade, usage, and the workflow-level report
            # messages (read from this job's final.json, which carries the ext
            # warnings/errors/notes appended just above). The runner contributes
            # nothing to the summary and does not read it: the report-derived side
            # effects (GH summary comment, CIDB workflow-usage, automerge, Slack)
            # run in the orchestrator after the DAG is terminal (see
            # WorkflowState.run_native_finalizers), so nothing on the runner needs
            # a finalized local summary.
            return None

        new_sub_results = [result]

        if not result.is_ok() and not result.do_not_block_pipeline_on_failure():
            print("Current job failed - find dependee jobs in the workflow and set their statuses to dropped")
            workflow_config_parsed = WorkflowConfigParser(_workflow).parse()

            dependees = set()

            def add_dependees(job_name):
                for dependee_job in workflow_config_parsed.workflow_yaml_config.jobs:
                    # GitHub still starts this job after a failed dependency, so
                    # marking it DROPPED would overwrite a result it is about to
                    # produce.
                    if dependee_job.always_run:
                        continue
                    if job_name in dependee_job.needs and dependee_job.name not in dependees:
                        dependees.add(dependee_job.name)
                        add_dependees(dependee_job.name)

            add_dependees(_job.name)

            for dependee in dependees:
                print(f"NOTE: Set job [{dependee}] status to [{Result.Status.DROPPED}] due to current failure")
                dropped_result = Result(
                    name=dependee,
                    status=Result.Status.DROPPED,
                    start_time=Utils.timestamp(),
                    duration=0,
                )
                dropped_result.add_note(ResultInfo.DROPPED_DUE_TO_PREVIOUS_FAILURE + f" [{_job.name}]")
                new_sub_results.append(dropped_result)

        compute_usage = ComputeUsage().set_usage(
            runner_str="_".join(_job.runs_on),
            duration=result.duration,
            job_name=_job.name,
        )
        updated_status = _ResultS3.update_workflow_results(
            new_sub_results=new_sub_results,
            workflow_name=_workflow.name,
            storage_usage=storage_usage,
            compute_usage=compute_usage,
            pipeline_utilization=pipeline_utilization,
            report_messages=report_messages,
        )
        return updated_status

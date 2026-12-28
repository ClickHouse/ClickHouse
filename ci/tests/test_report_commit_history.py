import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from praktika.hook_html import GitCommit, S3, Settings, _Environment


def test_reports_keep_separate_branch_histories(tmp_path, monkeypatch):
    env = SimpleNamespace(PR_NUMBER=0, BRANCH="master", COMMIT_MESSAGE="message")
    monkeypatch.setattr(_Environment, "get", lambda: env)
    monkeypatch.setattr(Settings, "TEMP_DIR", str(tmp_path))
    monkeypatch.setattr(Settings, "S3_REPORT_BUCKET", "reports")
    objects = {}

    def download(s3_path, local_path, **kwargs):
        if s3_path not in objects:
            return False
        local_path.write_bytes(objects[s3_path])
        return True

    def upload(s3_path, local_path, **kwargs):
        objects[s3_path] = local_path.read_bytes()
        return True

    monkeypatch.setattr(S3, "copy_file_from_s3", download)
    monkeypatch.setattr(S3, "copy_file_to_s3", upload)
    for env.WORKFLOW_NAME, env.SHA in [
        ("Nightly Fuzzers", "a"),
        ("MasterCI", "a"),
        ("MasterCI", "b"),
        ("MasterCI", "b"),
    ]:
        GitCommit.update_s3_data()

    env.WORKFLOW_NAME = "Nightly Fuzzers"
    assert [c.sha for c in GitCommit.pull_from_s3()] == ["a"]
    env.WORKFLOW_NAME = "MasterCI"
    assert [c.sha for c in GitCommit.pull_from_s3()] == ["a", "b"]
    env.PR_NUMBER = 42
    assert GitCommit.get_s3_path() == "reports/PRs/42"

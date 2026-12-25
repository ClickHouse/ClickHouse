from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict


class ReportPage:

    @dataclass
    class Config:
        """An HTML report page uploaded to S3 on deploy.

        Reads the file at `path`, uploads it to Settings.S3_REPORT_BUCKET
        compressed with gzip. The uploaded object name is the fixed
        Settings.HTML_PAGE_NAME (e.g. "report.html"), not the source filename.

        Idempotent: re-uploading overwrites the existing file.
        """

        path: str
        region: str = ""
        bucket_name: str = ""
        ext: Dict[str, Any] = field(default_factory=dict)

        def deploy(self, is_test: bool = False):
            import os

            from ..s3 import S3
            from ..settings import Settings
            from ..utils import Utils

            # Resolve the source at deploy time (project settings + cwd in effect):
            # the component's explicit path, else the project's HTML_PAGE_FILE,
            # else the praktika.html bundled with the installed package.
            source = self.path or Settings.HTML_PAGE_FILE
            if not os.path.isfile(source):
                source = str(Path(__file__).parent.parent / "praktika.html")
            print(f"ReportPage source resolved to: {source}")

            page_file = source
            if is_test:
                page_file = source.removesuffix(".html") + "_test.html"
                import shutil
                shutil.copy(source, page_file)

            with open(page_file, "r", encoding="utf-8") as f:
                html = f.read()

            compressed = Utils.compress_gz(page_file)

            bucket_name = self.bucket_name or Settings.S3_REPORT_BUCKET

            page_name = Settings.HTML_PAGE_NAME
            if is_test:
                page_name = page_name.removesuffix(".html") + "_test.html"

            S3.copy_file_to_s3(
                s3_path=str(Path(bucket_name) / page_name),
                local_path=compressed,
                content_type="text/html",
                content_encoding="gzip",
                with_rename=True,
            )
            print(f"Uploaded report page '{page_name}' to s3://{bucket_name}")

            # Optional per-project favicon. The report page loads "favicon.png"
            # from the bucket root next to itself and falls back to a generated
            # icon when it's absent, so uploading it here is all a project needs.
            favicon_file = Path(Settings.SETTINGS_DIRECTORY) / "favicon.png"
            if favicon_file.is_file():
                S3.copy_file_to_s3(
                    s3_path=str(Path(bucket_name) / "favicon.png"),
                    local_path=str(favicon_file),
                    content_type="image/png",
                    with_rename=True,
                )
                print(f"Uploaded favicon 'favicon.png' to s3://{bucket_name}")

            with open(page_file, "w", encoding="utf-8") as f:
                f.write(html)

            return self

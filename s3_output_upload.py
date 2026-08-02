from pathlib import Path

from src.s3_manager import upload_pipeline_outputs


PROJECT_ROOT = Path(__file__).resolve().parent

PROCESSED_DIRECTORY = (
    PROJECT_ROOT
    / "data"
    / "processed"
)

REPORTS_DIRECTORY = (
    PROJECT_ROOT
    / "reports"
)


def main() -> None:
    upload_pipeline_outputs(
        processed_directory=PROCESSED_DIRECTORY,
        reports_directory=REPORTS_DIRECTORY,
    )


if __name__ == "__main__":
    main()

from unittest.mock import MagicMock

import pytest

from retail_pipeline import object_storage


@pytest.fixture
def mock_storage(monkeypatch, tmp_path):

    mock_s3 = MagicMock()

    mock_s3.head_object.return_value = {
        "ContentLength": 100
    }

    monkeypatch.setattr(
        object_storage,
        "get_s3_client",
        lambda: mock_s3
    )

    monkeypatch.setenv(
        "S3_BUCKET",
        "retailstream-test"
    )

    monkeypatch.setenv(
        "REPORT_DIR",
        str(tmp_path)
    )

    return mock_s3, tmp_path


def test_upload_all_reports(mock_storage):

    mock_s3, report_dir = mock_storage

    for filename in object_storage.REPORT_FILES:
        (report_dir / filename).write_text(
            "column1,column2\n1,2\n",
            encoding="utf-8"
        )

    uploaded = object_storage.upload_reports()

    expected_keys = [
        f"reports/{filename}"
        for filename in object_storage.REPORT_FILES
    ]

    assert uploaded == expected_keys

    assert mock_s3.upload_file.call_count == 5
    assert mock_s3.head_object.call_count == 5

    mock_s3.head_bucket.assert_called_once_with(
        Bucket="retailstream-test"
    )


def test_missing_report(mock_storage):

    mock_s3, report_dir = mock_storage

    with pytest.raises(FileNotFoundError):
        object_storage.upload_reports()

    mock_s3.upload_file.assert_not_called()


def test_bucket_connection_failure(mock_storage):

    mock_s3, report_dir = mock_storage

    mock_s3.head_bucket.side_effect = ConnectionError(
        "Storage unavailable"
    )

    with pytest.raises(ConnectionError):
        object_storage.upload_reports()

    mock_s3.upload_file.assert_not_called()

"""The data key that every write to the project bucket and every write of a project secret names.

The bucket default stays SSE-S3, so a write that names nothing is stored SSE-S3, and the bucket policy denies it. Each writer therefore sends SSE-KMS with the
data key of the storage stack (its output ``data_key_arn``, passed to the writer as ``DATA_KEY_ARN``) on every put, every start of a multipart upload and every
copy. A writer without the key refuses to write: ``data_key`` raises, so no write goes out unencrypted by the key. One exception is asked for by name: an owner
command that writes a secret takes ``MANAGED_KEY`` as the setting while the secrets stay on the AWS managed key (``secret_store.key_arguments``).

One function per way a writer sends the key, each with the property names of the installed library (checked by ``tests/test_data_key_writes.py``):

- ``put_arguments``: the keyword arguments of boto3 ``put_object``, ``create_multipart_upload`` and ``copy_object`` (botocore 1.35.99 service-2 members
  ``ServerSideEncryption``, ``SSEKMSKeyId`` and ``BucketKeyEnabled`` of ``PutObjectRequest``, ``CreateMultipartUploadRequest`` and ``CopyObjectRequest``).
- ``upload_extra_args``: the ``ExtraArgs`` of ``upload_file`` (s3transfer ``manager.py`` ``ALLOWED_UPLOAD_ARGS`` holds ``ServerSideEncryption`` and
  ``SSEKMSKeyId`` and not ``BucketKeyEnabled``, so the transfer manager cannot request the Bucket Key).
- ``cli_arguments``: the options of ``aws s3api put-object`` and ``aws s3 cp`` (AWS CLI 2.43.4: ``--server-side-encryption``, ``--ssekms-key-id`` and
  ``--bucket-key-enabled``).
- ``mlflow_upload_extra_args``: the value of ``MLFLOW_S3_UPLOAD_EXTRA_ARGS`` (MLflow 3.18.0 ``store/artifact/s3_artifact_repo.py`` passes the JSON object as the
  ``ExtraArgs`` of ``upload_file`` and of its multipart calls).
- ``iceberg_spark_properties``: the catalog properties of Iceberg 1.11.0's ``S3FileIO``. ``S3FileIOProperties`` of iceberg-spark-runtime-4.1_2.13-1.11.0.jar
  (``javap -constants``) holds ``SSE_TYPE`` = ``s3.sse.type``, ``SSE_TYPE_KMS`` = ``kms`` and ``SSE_KEY`` = ``s3.sse.key``, and no Bucket Key property.
- ``fsspec_properties``: the catalog properties of pyiceberg 0.12.0's ``FsspecFileIO`` (``s3.server-side-encryption`` and ``s3.sse-kms-key-id`` of
  ``pyiceberg/io/__init__.py``; the PyArrow FileIO reads neither).
- ``parameter_arguments``: the keyword argument of boto3 ``put_parameter`` for a SecureString (``KeyId`` of ``PutParameterRequest``). Parameter Store puts a
  secret that is written without it on the AWS managed key ``aws/ssm``, also one that was on the data key.
"""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping
from typing import Any

VARIABLE = "DATA_KEY_ARN"
MANAGED_KEY = "alias/aws/ssm"  # the AWS managed key of Parameter Store, by its alias
ENCRYPTION = "aws:kms"
KEY_ARN = re.compile(r"arn:aws:kms:[a-z0-9-]+:[0-9]{12}:key/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


class DataKeyError(RuntimeError):
    """The data key is not set to the ARN of a KMS key: the write is refused."""


def data_key(environ: Mapping[str, str] | None = None) -> str:
    """The ARN in ``DATA_KEY_ARN``, or a refusal. An alias, a bare key ID and an empty value are refused: the bucket policy compares the exact key ARN."""
    value = (os.environ if environ is None else environ).get(VARIABLE, "")
    if not KEY_ARN.fullmatch(value):
        raise DataKeyError(f"{VARIABLE} is not set to the ARN of the data key (arn:aws:kms:REGION:ACCOUNT:key/KEY_ID): the write is refused")
    return value


def put_arguments(environ: Mapping[str, str] | None = None) -> dict[str, Any]:
    """The keyword arguments that make a boto3 put, a multipart upload start or a copy name the data key, with the S3 Bucket Key requested."""
    return {"ServerSideEncryption": ENCRYPTION, "SSEKMSKeyId": data_key(environ), "BucketKeyEnabled": True}


def parameter_arguments(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """The keyword argument that makes a boto3 ``put_parameter`` of a SecureString name the data key."""
    return {"KeyId": data_key(environ)}


def upload_extra_args(environ: Mapping[str, str] | None = None) -> dict[str, Any]:
    """The ``ExtraArgs`` of a boto3 ``upload_file``. The transfer manager accepts no ``BucketKeyEnabled``, so the Bucket Key is not requested."""
    return {"ServerSideEncryption": ENCRYPTION, "SSEKMSKeyId": data_key(environ)}


def cli_arguments(environ: Mapping[str, str] | None = None) -> list[str]:
    """The options that make an ``aws s3api put-object`` or ``aws s3 cp`` call name the data key, with the S3 Bucket Key requested."""
    return ["--server-side-encryption", ENCRYPTION, "--ssekms-key-id", data_key(environ), "--bucket-key-enabled"]


def mlflow_upload_extra_args(environ: Mapping[str, str] | None = None) -> str:
    """The value of ``MLFLOW_S3_UPLOAD_EXTRA_ARGS``: a JSON object, so the server names the data key on every artifact upload."""
    return json.dumps(upload_extra_args(environ), sort_keys=True, separators=(",", ":"))


def fsspec_properties(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """The pyiceberg catalog properties that make its fsspec S3 FileIO name the data key. They hold only with ``py-io-impl`` set to that FileIO."""
    return {
        "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
        "s3.server-side-encryption": ENCRYPTION,
        "s3.sse-kms-key-id": data_key(environ),
    }


def iceberg_spark_properties(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """The Spark catalog properties (after ``spark.sql.catalog.<name>.``) that make Iceberg's ``S3FileIO`` write each file with SSE-KMS under the key."""
    return {"s3.sse.type": "kms", "s3.sse.key": data_key(environ)}

"""
Storage abstraction: open_uri(uri) returns a binary file-like object.

Supported schemes:
  file://   local filesystem
  gs://     Google Cloud Storage (requires google-cloud-storage)
  s3://     AWS S3 (boto3 must be installed; implementation is a documented stub)

Callers never import cloud SDKs — they only call open_uri().
Adding a new scheme is a single elif, not a rewrite.
"""

import io
import os
from typing import BinaryIO
from urllib.parse import urlparse


def open_uri(uri: str) -> BinaryIO:
    parsed = urlparse(uri)
    scheme = parsed.scheme.lower()

    if scheme == "file":
        path = parsed.path
        return open(path, "rb")

    if scheme == "gs":
        return _open_gcs(parsed.netloc, parsed.path.lstrip("/"))

    if scheme == "s3":
        return _open_s3(parsed.netloc, parsed.path.lstrip("/"))

    raise ValueError(f"Unsupported URI scheme: {scheme!r} in {uri!r}")


def _open_gcs(bucket_name: str, blob_name: str) -> BinaryIO:
    from google.cloud import storage as gcs  # type: ignore

    # In GKE/Cloud Run, Workload Identity is used automatically — no credential
    # file needed. GOOGLE_APPLICATION_CREDENTIALS is the local-dev fallback.
    client = gcs.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    buf = io.BytesIO()
    blob.download_to_file(buf)
    buf.seek(0)
    return buf


def _open_s3(bucket_name: str, key: str) -> BinaryIO:
    # Production: use IAM role attached to the compute instance (EC2, ECS task,
    # Lambda). boto3 picks up credentials from the instance metadata service
    # automatically — no embedded credentials needed.
    #
    # To enable: pip install boto3, then uncomment the block below.
    #
    # import boto3
    # s3 = boto3.client("s3")
    # buf = io.BytesIO()
    # s3.download_fileobj(bucket_name, key, buf)
    # buf.seek(0)
    # return buf
    raise NotImplementedError(
        "S3 support is designed but not wired: install boto3 and uncomment _open_s3."
    )

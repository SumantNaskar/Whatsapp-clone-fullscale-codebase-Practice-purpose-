import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from app.config import (
    MINIO_ENDPOINT, MINIO_PUBLIC_ENDPOINT, 
    MINIO_ACCESS_KEY, MINIO_SECRET_KEY, MINIO_BUCKET
)

# Short timeouts: a request that waits for storage holds a database connection meanwhile
_common_config = Config(signature_version = "s3v4", s3 = {"addressing_style": "path"},
                        connect_timeout = 2, read_timeout = 5, retries = {"total_max_attempts": 1})

_internal_client = boto3.client(
    "s3",
    endpoint_url = "http://" + MINIO_ENDPOINT,
    aws_access_key_id = MINIO_ACCESS_KEY,
    aws_secret_access_key = MINIO_SECRET_KEY,
    config = _common_config,
    region_name = "us-east-1"    
)

_public_client = boto3.client(
    "s3",
    endpoint_url = "http://" + MINIO_PUBLIC_ENDPOINT,
    aws_access_key_id = MINIO_ACCESS_KEY,
    aws_secret_access_key = MINIO_SECRET_KEY,
    config = _common_config,
    region_name = "us-east-1"
)

def ensure_bucket_exists():
    try:
        _internal_client.head_bucket(Bucket=MINIO_BUCKET)
    except ClientError:
        try:
            _internal_client.create_bucket(Bucket=MINIO_BUCKET)
        except _internal_client.exceptions.BucketAlreadyOwnedByYou:
            pass  # Another gateway created it between the check and now

def generate_upload_url(object_key:str, content_type:str, expire_in=3600):
    return _public_client.generate_presigned_url(
        "put_object",
        Params = {"Bucket":MINIO_BUCKET, "Key":object_key, "ContentType":content_type},
        ExpiresIn = expire_in
    )

def generate_download_url(object_key:str, expire_in=3600):
    return _public_client.generate_presigned_url(
        "get_object",
        Params = {"Bucket":MINIO_BUCKET, "Key":object_key},
        ExpiresIn = expire_in
    )


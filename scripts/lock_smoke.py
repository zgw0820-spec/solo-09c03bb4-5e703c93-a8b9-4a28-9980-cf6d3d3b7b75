"""Smoke test: does the backing S3 service really enforce object lock?"""
import datetime as dt

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

s3 = boto3.client(
    "s3", endpoint_url="http://127.0.0.1:5000",
    aws_access_key_id="test", aws_secret_access_key="test",
    region_name="us-east-1",
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
)

s3.create_bucket(Bucket="locktest", ObjectLockEnabledForBucket=True)
s3.put_bucket_versioning(Bucket="locktest",
                         VersioningConfiguration={"Status": "Enabled"})
r = s3.put_object(Bucket="locktest", Key="a", Body=b"v1")
vid = r["VersionId"]
s3.put_object_retention(
    Bucket="locktest", Key="a",
    Retention={"Mode": "COMPLIANCE",
               "RetainUntilDate": dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=24)},
)
s3.put_object(Bucket="locktest", Key="a", Body=b"v2")
s3.put_object_legal_hold(Bucket="locktest", Key="a", LegalHold={"Status": "ON"})

# Try deleting both protected versions.
try:
    s3.delete_objects(Bucket="locktest", Delete={"Objects": [
        {"Key": "a", "VersionId": vid},
    ]})
    print("COMPLIANCE delete: NO ENFORCEMENT (moto does not block)")
except ClientError as e:
    print("COMPLIANCE batch-level error:", e.response["Error"])

resp = s3.delete_objects(Bucket="locktest", Delete={"Objects": [
    {"Key": "a", "VersionId": v["VersionId"]}
    for v in s3.list_object_versions(Bucket="locktest", Prefix="a")["Versions"]
]})
print("Per-version errors:", resp.get("Errors"))
print("Remaining versions:",
      [v["VersionId"] for v in s3.list_object_versions(Bucket="locktest", Prefix="a").get("Versions", [])])

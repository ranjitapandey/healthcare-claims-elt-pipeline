"""AWS Lambda: check the name of each new file in raw/ and move bad files to quarantine/."""

import logging
import re
from urllib.parse import unquote_plus

import boto3

ALLOWED_PATTERNS = [
    r"^DE1_0_\d{4}_Beneficiary_Summary_File_Sample_\d+\.csv$",
    r"^DE1_0_\d{4}_to_\d{4}_(Inpatient|Outpatient)_Claims_Sample_\d+\.csv$",
    r"^icd9_descriptions\.json$",
]
QUARANTINE_FOLDER = "quarantine/"

log = logging.getLogger()
log.setLevel(logging.INFO)

s3 = boto3.client("s3")


def is_valid_name(file_name):
    """Return True if the file name matches one of the allowed patterns."""
    return any(re.match(pattern, file_name) for pattern in ALLOWED_PATTERNS)


def quarantine(bucket, key, file_name):
    """Move one file from raw/ to quarantine/ (copy it, then delete the original)."""
    new_key = QUARANTINE_FOLDER + file_name
    s3.copy_object(Bucket=bucket, Key=new_key, CopySource={"Bucket": bucket, "Key": key})
    s3.delete_object(Bucket=bucket, Key=key)
    return new_key


def lambda_handler(event, context):
    """AWS calls this function every time a new file lands in raw/."""
    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key = unquote_plus(record["s3"]["object"]["key"])
        file_name = key.split("/")[-1]

        if is_valid_name(file_name):
            log.info("ACCEPTED %s", key)
        else:
            new_key = quarantine(bucket, key, file_name)
            log.warning("REJECTED %s: name does not match any allowed pattern. Moved to %s", key, new_key)

    return {"status": "done"}
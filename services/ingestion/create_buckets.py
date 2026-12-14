from botocore.exceptions import ClientError
from ingest import s3_client

BUCKETS = ['bronze', 'silver', 'gold','quarantine']

def create_buckets():
    for bucket in BUCKETS:
        try:
            s3_client().create_bucket(Bucket=bucket)
            print(f"Bucket {bucket} created successfully")
        except ClientError as e:
            code = e.response['Error']['Code']
            if code in ('BucketAlreadyExists', 'BucketAlreadyOwnedByYou'):
                print(f"Bucket {bucket} already exists")
            else:
                raise e 

if __name__ == "__main__":
    create_buckets()
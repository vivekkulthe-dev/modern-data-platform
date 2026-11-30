import boto3, os
from dotenv import load_dotenv
load_dotenv()

s3 = boto3.client(
    's3',
    aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
    aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY')
)
bucket = os.getenv('AWS_S3_BUCKET')
loc = s3.get_bucket_location(Bucket=bucket)['LocationConstraint']
region = loc if loc else 'us-east-1'
print('>>> YOUR EXACT BUCKET REGION IS:', region)
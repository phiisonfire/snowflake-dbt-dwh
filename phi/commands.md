cd /home/phinguyen/snowflake-dbt-dwh
uv sync --locked

export AWS_PROFILE='atdp-terraform'
export AWS_REGION='ap-southeast-2'
export AWS_DEFAULT_REGION="$AWS_REGION"
export SYNTHETIC_WAREHOUSE='s3://phi-medplum-synthetic/medplum-synthetic/'

aws sts get-caller-identity
aws s3 ls "$SYNTHETIC_WAREHOUSE"
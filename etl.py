import time
import pandas as pd
import sqlalchemy as sa
from pymongo import MongoClient
import boto3
from botocore.exceptions import ClientError

# ── 1. Read from Postgres ────────────────────────────────────────────────────
PG_URL = "postgresql+psycopg2://myuser:mypassword@localhost:5432/etl_source"
engine = sa.create_engine(PG_URL)

with engine.connect() as conn:
    pg_df = pd.read_sql_table("ml_users", conn)

print(f"Postgres rows: {len(pg_df)}")

# ── 2. Read from MongoDB ─────────────────────────────────────────────────────
MONGO_URI = "mongodb+srv://damodara2006:9994damo@cluster0.pcacg.mongodb.net"
client = MongoClient(MONGO_URI)
docs = list(client["ml_source"]["user_activity"].find({}, {"_id": 0}))
mongo_df = pd.DataFrame(docs)
client.close()

print(f"MongoDB docs: {len(mongo_df)}")

# ── 3. Merge on user_id ──────────────────────────────────────────────────────
merged_df = pd.merge(pg_df, mongo_df, on="user_id", how="inner")

# ── 4. Clean – drop rows with any missing values ─────────────────────────────
cleaned_df = merged_df.dropna()
print(f"Cleaned rows: {len(cleaned_df)}")

# ── 5. Connect to LocalStack DynamoDB ───────────────────────────────────────
dynamodb = boto3.resource(
    "dynamodb",
    endpoint_url="http://localhost:4566",
    region_name="us-east-1",
    aws_access_key_id="test",
    aws_secret_access_key="test",
)

TABLE_NAME = "Cleaned_ML_Data"

# ── 6. Create DynamoDB table (retry on transient InternalFailure) ────────────
def create_table_with_retry(dynamodb, table_name, retries=5, delay=3):
    for attempt in range(1, retries + 1):
        try:
            t = dynamodb.create_table(
                TableName=table_name,
                KeySchema=[{"AttributeName": "user_id", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "user_id", "AttributeType": "S"}],
                ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            )
            t.wait_until_exists()
            print(f"DynamoDB table '{table_name}' created and ready")
            return t
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code == "ResourceInUseException":
                t = dynamodb.Table(table_name)
                t.wait_until_exists()
                print(f"DynamoDB table '{table_name}' already exists, reusing")
                return t
            if code == "InternalFailure" and attempt < retries:
                print(f"  Transient error on attempt {attempt}, retrying in {delay}s...")
                time.sleep(delay)
                continue
            raise

table = create_table_with_retry(dynamodb, TABLE_NAME)

# ── 7. Upload cleaned data ───────────────────────────────────────────────────
with table.batch_writer() as batch:
    for row in cleaned_df.to_dict(orient="records"):
        # DynamoDB requires Decimal for numbers; cast bool and int/float safely
        item = {}
        for k, v in row.items():
            if isinstance(v, float):
                from decimal import Decimal
                item[k] = Decimal(str(v))
            elif isinstance(v, bool):
                item[k] = v
            else:
                item[k] = str(v) if not isinstance(v, (int, str)) else v
        batch.put_item(Item=item)

print(f"Uploaded {len(cleaned_df)} items to DynamoDB table '{TABLE_NAME}'")

# ── 8. Verify: list LocalStack DynamoDB tables ───────────────────────────────
dynamo_client = boto3.client(
    "dynamodb",
    endpoint_url="http://localhost:4566",
    region_name="us-east-1",
    aws_access_key_id="test",
    aws_secret_access_key="test",
)
tables = dynamo_client.list_tables()["TableNames"]
print(f"\nLocalStack DynamoDB tables: {tables}")
print("\nETL pipeline completed successfully.")

import sqlalchemy as sa
from pymongo import MongoClient

# ── Postgres ────────────────────────────────────────────────────────────────
PG_URL = "postgresql+psycopg2://myuser:mypassword@localhost:5432/etl_source"

engine = sa.create_engine(PG_URL)

metadata = sa.MetaData()
ml_users = sa.Table(
    "ml_users", metadata,
    sa.Column("user_id", sa.String, primary_key=True),
    sa.Column("age",     sa.Integer),
    sa.Column("gender",  sa.String),
)

with engine.begin() as conn:
    metadata.drop_all(conn)
    metadata.create_all(conn)
    conn.execute(ml_users.insert(), [
        {"user_id": "U001", "age": 28, "gender": "Male"},
        {"user_id": "U002", "age": 34, "gender": "Female"},
        {"user_id": "U003", "age": 45, "gender": "Male"},
        {"user_id": "U004", "age": 22, "gender": "Female"},
        {"user_id": "U005", "age": 39, "gender": "Male"},
    ])

print("Postgres: ml_users seeded (5 rows)")

# ── MongoDB ──────────────────────────────────────────────────────────────────
MONGO_URI = "mongodb+srv://damodara2006:9994damo@cluster0.pcacg.mongodb.net"

client = MongoClient(MONGO_URI)
db = client["ml_source"]
collection = db["user_activity"]

collection.drop()
collection.insert_many([
    {"user_id": "U001", "credit_score": 720, "loan_approved": True},
    {"user_id": "U002", "credit_score": 650, "loan_approved": False},
    {"user_id": "U003", "credit_score": 780, "loan_approved": True},
    {"user_id": "U004", "credit_score": 590, "loan_approved": False},
    {"user_id": "U005", "credit_score": 810, "loan_approved": True},
])

print("MongoDB: user_activity seeded (5 documents)")
client.close()

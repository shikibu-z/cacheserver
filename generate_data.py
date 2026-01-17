import argparse
import json
from io import BytesIO

import numpy as np
import pyarrow as arrow
import pyarrow.parquet as parquet
from google.cloud import storage
from tqdm import tqdm


def generate_column(num_rows=1024 * 1024, seed=42):
    rng = np.random.RandomState(seed)
    return [rng.randint(0, 100000, dtype=np.int64) for _ in range(int(num_rows))]


def generate_data(num_blocks=256, num_rows=1024 * 1024):
    config = json.load(open("config.json"))
    client = storage.Client(project=config["project_id"])
    bucket = client.bucket(bucket_name=config["bucket_name"])

    # if bucket.exists():
    #     for blob in bucket.list_blobs():
    #         blob.delete()

    for i in tqdm(range(num_blocks)):
        name = f"D{i:03d}"

        # if bucket.blob(f"{name}").exists():
        #     # print(f"Object {i} already exists in bucket, skipping...")
        #     continue

        table = arrow.table([generate_column(num_rows=num_rows, seed=i)], ["column_0"])
        print(table.nbytes / 1024 / 1024)

        buffer = BytesIO()
        parquet.write_table(table, buffer)
        buffer.seek(0)

        blob = bucket.blob(f"{name}")
        blob.upload_from_file(buffer, timeout=60)
        del table, buffer


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--num_blocks", type=int, default=1)
    parser.add_argument("--num_rows", type=int, default=1024 * 1024)
    args = parser.parse_args()
    generate_data(num_blocks=args.num_blocks, num_rows=args.num_rows)

    # # duplicate data
    # bucket_name = json.load(open("config.json"))["bucket_name"]
    # for i in range(15000):
    #         new_key = f"{25000+i}"
    #         cmd = f"gsutil cp gs://{bucket_name}/{i} gs://{bucket_name}/{new_key}"
    #         CMD(cmd)

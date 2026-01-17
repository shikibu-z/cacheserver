import hashlib
import json
import time
from collections import defaultdict
from math import ceil

import numpy as np
import requests
from pyheaven import TQDM
from pyarrow import parquet as pq

with open("package/etc/coordinator.json", "r") as f:
    config = json.load(f)


def Hash(key, salt=None):
    return int(
        hashlib.md5((f"{key}" if salt is None else f"{key}|{salt}").encode("utf-8")).hexdigest(),
        16,
    )


def get_lodate(num_data, B=7):
    bucket_size = num_data // B
    bucket = [[] for _ in range(B)]

    for data_id in range(num_data):
        bucket_index = min(int(data_id / bucket_size), 6)
        bucket[bucket_index].append(data_id)

    return bucket


def generate_workload(
    mode="ycsb",
    num_time_steps=40,
    num_queries_per_time_step=500,
    num_data=3000,
    skewness=1.3,
    seed=42,
):
    np.random.seed(seed)
    data = list()
    query_id = 0
    lodate = get_lodate(num_data, B=7)
    N = num_queries_per_time_step * num_time_steps
    time_steps = [0 for _ in range(num_time_steps)]

    for t in range(N):
        time_steps[np.random.randint(num_time_steps)] += 1

    for t in range(num_time_steps):
        num_queries = time_steps[t]
        data_time_step = list()

        if mode == "uniform":
            data_ids = np.random.choice(num_data, num_queries, replace=True)

        elif mode == "ycsb":
            data_ids = [Hash(x) % num_data for x in np.random.zipf(skewness, num_queries)]

        elif mode == "ssb":
            bucket_ids = [Hash(x) % 7 for x in np.random.zipf(skewness, num_queries)]
            all_data_ids = [
                np.random.choice(lodate[bucket_id])
                for bucket_id in bucket_ids
                for _ in range(max(ceil(0.2 * len(lodate[bucket_id])), 1))
            ]
            data_ids = np.random.choice(all_data_ids, num_queries, replace=False)

        for i in range(num_queries):
            # compute partitions
            part_start = data_ids[i] * 8
            partitions = [part_start + j for j in range(8)]
            content = list()

            op = np.random.choice(["sum", "mean", "max", "min"])
            for j in range(len(partitions)):
                content.append({"id": j, "data_id": partitions[j], "op": op})

            query = {
                "id": query_id,
                "user_id": f"U{np.random.randint(1, 4):02d}",
                "content": content,
            }
            data_time_step.append(json.dumps(query))
            query_id += 1

        data.append(data_time_step)

    return data


def generate_workload_redset(
    mode="ycsb",
    num_time_steps=40,
    num_queries_per_time_step=500,
    num_data=3000,
    skewness=1.3,
    seed=42,
):
    np.random.seed(seed)

    data = pq.read_table("sample_0.01.parquet")
    samp_size = num_time_steps * num_queries_per_time_step
    samp_indx = np.random.choice(data.num_rows, size=samp_size, replace=False)
    data = data.take(samp_indx)

    workload = list()
    ops = ["sum", "mean", "min", "max"]

    for i in range(num_time_steps):
        batch = list()

        for j in range(num_queries_per_time_step):
            qid = i * num_queries_per_time_step + j
            qitem = data.take([qid])
            raw = qitem["read_table_ids"][0].as_py()
            if raw is None:
                continue

            content = list()
            op = np.random.choice(ops)
            subq_idx = 0
            for did in raw.split(","):
                mapped_did = int(did) % num_data
                part_start = mapped_did * 8
                partitions = [part_start + x for x in range(8)]

                for k in range(len(partitions)):
                    content.append({"id": subq_idx * 8 + k, "data_id": partitions[k], "op": op})

                subq_idx += 1

            query = {
                "id": qid,
                "user_id": f"U{qitem['user_id'][0].as_py() % 3 + 1:02d}",
                "content": content,
            }

            batch.append(json.dumps(query))

        workload.append(batch)

    return workload


if __name__ == "__main__":
    workload = generate_workload()
    # workload = generate_workload_redset()

    address = "http://127.0.0.1:9998/query"
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    result = list()

    for _, quereis in enumerate(TQDM(workload)):
        stat = defaultdict(int)

        for query in quereis:
            stat[json.loads(query)["content"][0]["data_id"]] += 1
        hotkeys = sorted(stat, key=stat.get, reverse=True)[:1]

        for i in range(len(quereis)):
            if json.loads(quereis[i])["content"][0]["data_id"] in hotkeys:
                quereis[i] = quereis[i][:1] + '"hot": true, ' + quereis[i][1:]
            else:
                quereis[i] = quereis[i][:1] + '"hot": false, ' + quereis[i][1:]

        for query in quereis:
            squery = f"query={query}"
            # print(len(config["worker_ip"]) == 20)
            # exit(0)
            response = requests.post(address, headers=headers, data=squery)
            result.append(response.status_code)

        time.sleep(20)

    requests.get("http://127.0.0.1:9998/info", headers=headers)

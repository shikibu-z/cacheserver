import json
import logging
import socket
import time
from collections import OrderedDict
from io import BytesIO
from threading import Lock

import gen_query
import pyarrow.flight as flight
import pyarrow.parquet as parquet
from google.cloud import storage

config = json.load(open("config.json"))
logging.basicConfig(
    filename=config["log_file"],
    filemode=config["log_mode"],
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)

# TIMEOUT = 5
# NUM_REPLICAS = 0
LRU_LENGTH = config["lru_length"]

client = storage.Client(project=config["project_id"])
bucket = client.bucket(config["bucket_name"])


class LRUCache:
    """
    A simple thread-safe LRU cache implementation using OrderedDict.
    """

    def __init__(self, capacity):
        self.lock = Lock()
        self.capacity = capacity
        self.cache = OrderedDict()

    def get(self, key):
        if key not in self.cache:
            return None
        else:
            with self.lock:
                self.cache.move_to_end(key)
                return self.cache[key]

    def put(self, key, value):
        with self.lock:
            self.cache[key] = value
            if len(self.cache) > self.capacity:
                self.cache.popitem(last=False)
            self.cache.move_to_end(key)

    def is_full(self):
        return len(self.cache) >= self.capacity


class FlightServer(flight.FlightServerBase):
    """
    The cache server build on top of Arrow Flight.
    """

    def __init__(self, host="0.0.0.0", port=9992):
        # the in-mem cache using ordereddict for lru
        self.cache = LRUCache(LRU_LENGTH)
        host_ip = socket.gethostbyname(socket.gethostname())
        self.cserv_id = config["cserv_ips"].index(host_ip)
        self.num_cservs = len(config["cserv_ips"])
        self.location = flight.Location.for_grpc_tcp(host, port)
        super().__init__(self.location)

    @staticmethod
    def fetch_data(key):
        # download data from cloud storage
        return parquet.read_table(BytesIO(bucket.blob(f"{key}").download_as_bytes()))

    def warmup_cache(self):
        workload = gen_query.generate_workload(num_data=64)
        for _, queries in enumerate(workload):
            for query in queries:
                for subquery in json.loads(query)["content"]:
                    if not self.cache.is_full():
                        data_id = str(subquery["data_id"])
                        # warm up cache server
                        if (
                            subquery["data_id"] % self.num_cservs == self.cserv_id
                            and self.cache.get(data_id) is None
                        ):
                            data = self.fetch_data(data_id)
                            self.cache.put(data_id, data)
                            logging.info(f"Cache server warm up: {data_id}, ")

                    else:
                        return

    def do_get(self, context, ticket):
        # decode client request, need caution: cid is *STRING* here
        cid = ticket.ticket.decode("utf-8")
        # cache server response
        log_msg = f"Cache request: {cid}, "
        data = self.cache.get(cid)
        if data:
            log_msg += "Cache hit: cache"
            logging.info(log_msg)
            return flight.RecordBatchStream(data)
        else:
            start = time.time()
            data = self.fetch_data(cid)
            dtime = time.time() - start
            log_msg += f"Cache miss: none, download time: {dtime}"
            self.cache.put(cid, data)
            logging.info(log_msg)
            return flight.RecordBatchStream(data)


if __name__ == "__main__":
    server = FlightServer()
    # server.warmup_cache()
    server.serve()

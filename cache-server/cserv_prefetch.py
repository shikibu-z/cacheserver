import datetime
import json
import logging
import socket
import time
from collections import OrderedDict
from dataclasses import dataclass
from io import BytesIO
from threading import Lock, Thread

import gen_query
import pyarrow as arrow
import pyarrow.flight as flight
import pyarrow.ipc as ipc
import pyarrow.parquet as parquet
from google.cloud import storage

# set up config and logging
config = json.load(open("config.json"))
gcp_client = storage.Client(project=config["project_id"])
gcp_bucket = gcp_client.bucket(config["bucket_name"])

logging.basicConfig(
    level=logging.INFO,
    filemode=config["log_mode"],
    filename=config["log_file"],
    format="%(asctime)s %(levelname)s %(message)s",
)


@dataclass
class CacheObj:
    data: arrow.Table
    last_used: datetime.datetime
    in_use: bool = False
    use_count: int = 0


class Cache:
    def __init__(self, capacity: int):
        self.lock = Lock()
        self._capacity = capacity
        # self._cache_struct: dict[str, CacheObj] = dict()
        self._cache_struct: OrderedDict[str, CacheObj] = OrderedDict()

    def __getitem__(self, key: str) -> arrow.Table:
        return self._cache_struct[key].data

    def __contains__(self, key: str) -> bool:
        return key in self._cache_struct

    def __setitem__(self, key: str, value: arrow.Table):
        with self.lock:
            self._cache_struct[key] = CacheObj(data=value, last_used=datetime.datetime.now())

    def is_full(self) -> bool:
        return self._capacity <= len(self._cache_struct)

    def is_in_use(self, key: str) -> bool:
        if key not in self._cache_struct:
            return False

        return self._cache_struct[key].in_use

    def set_in_use(self, key: str, in_use: bool) -> None:
        with self.lock:
            self._cache_struct[key].in_use = in_use

            if in_use:
                self._cache_struct[key].use_count += 1
                self._cache_struct[key].last_used = datetime.datetime.now()
                self._cache_struct.move_to_end(key)

    def evict(
        self,
        for_prefetch: bool = False,
        prefetch_ids: list[str] = list(),
        reuse_dist: dict[str, int] = dict(),
    ) -> str:
        candidate_id = str()
        max_reuse_dist = 0
        min_use_count = float("inf")
        min_last_used = datetime.datetime.max

        log_msg = str()

        with self.lock:
            if len(self._cache_struct) >= len(reuse_dist):
                for data_id, cache_obj in self._cache_struct.items():
                    # avoid data within prefetch distance
                    if data_id in prefetch_ids:
                        continue

                    # avoid data that is currently in use
                    if cache_obj.in_use:
                        continue

                    if cache_obj.use_count < min_use_count or (
                        cache_obj.use_count == min_use_count and cache_obj.last_used < min_last_used
                    ):
                        candidate_id = data_id
                        min_use_count = cache_obj.use_count
                        min_last_used = cache_obj.last_used

                # evict for prefetch, only when there's a candidate
                if for_prefetch:
                    if candidate_id != "":
                        del self._cache_struct[candidate_id]
                        # log_msg += (
                        #     f"Evicting {candidate_id} for prefetch, reuse len {len(reuse_dist)}, "
                        # )
                        # logging.info(log_msg)
                        return candidate_id

                # evict for cache management, should always evict regardless of candidate
                else:
                    if candidate_id == "":
                        candidate_id = self._cache_struct.popitem(last=False)[0]

                    del self._cache_struct[candidate_id]
                    return candidate_id

                # candidate_id is "" if reach here
                return candidate_id

            else:
                for data_id, cache_obj in self._cache_struct.items():
                    # avoid data that is currently in use
                    if cache_obj.in_use:
                        continue

                    if data_id not in reuse_dist:
                        # continue
                        candidate_id = data_id
                        break

                    if reuse_dist[data_id] > max_reuse_dist:
                        max_reuse_dist = reuse_dist[data_id]
                        candidate_id = data_id

                # evict for prefetch, only when there's a candidate
                if for_prefetch:
                    if candidate_id != "":
                        del self._cache_struct[candidate_id]
                        # log_msg += f"Evicting {candidate_id} for prefetch, reuse len {len(reuse_dist)}, reuse dist {max_reuse_dist}, "
                        # cserv_prefetch.info(log_msg)
                        return candidate_id

                # evict for cache management, should always evict regardless of candidate
                else:
                    if candidate_id == "":
                        # candidate_id = next(reversed(self._cache_struct))
                        candidate_id = self._cache_struct.popitem(last=False)[0]

                    del self._cache_struct[candidate_id]
                    return candidate_id

                # candidate_id is "" if reach here
                return candidate_id


class PrefetchClient:
    def __init__(self, host: str, port: int):
        # define which cache this server should handle, currently simply modulo id
        host_ip = socket.gethostbyname(socket.gethostname())
        self.cserv_id = config["cserv_ips"].index(host_ip)
        self.num_cservs = len(config["cserv_ips"])
        self.prefetch_batch = 0

        # set up the flight client
        self.location = flight.Location.for_grpc_tcp(host, port)
        self.connection = flight.FlightClient(self.location)
        self.connection.wait_for_available()

    def prefetch(self) -> tuple[list[str], dict[str, int]]:
        peek_ids = list()
        reuse_dist = dict()
        # TODO: should consider include prefetch distance info here
        buf = arrow.py_buffer(b"")
        action = flight.Action("prefetch", buf)

        # peek undispatched queries on coordinator
        for result in self.connection.do_action(action):
            if result and result.body:
                query_string = result.body.to_pybytes().decode()
                queries = json.loads(query_string)

                for query in queries:
                    if (
                        query["data_id"] % self.num_cservs == self.cserv_id
                        # and str(query["data_id"]) not in peek_ids
                    ):
                        peek_ids.append(str(query["data_id"]))

                # compute reuse distance
                if len(peek_ids) > 0:
                    for idx, data_id in enumerate(peek_ids):
                        if data_id not in reuse_dist:
                            reuse_dist[data_id] = idx + 1

                return peek_ids, reuse_dist

        return peek_ids, reuse_dist


class FlightServer(flight.FlightServerBase):
    def __init__(self, host="0.0.0.0", port=9992):
        # data structures for caching
        self.cache: Cache = Cache(config["lru_length"])
        self.peek_ids: list = list()
        self.reuse_dist: dict = dict()

        # set up the flight server
        self.location = flight.Location.for_grpc_tcp(host, port)
        super().__init__(self.location)
        self.start_prefetch()

    @staticmethod
    def fetch_data(key: str) -> arrow.Table:
        try:
            data = parquet.read_table(BytesIO(gcp_bucket.blob(f"{key}").download_as_bytes()))
            return data

        except Exception as e:
            logging.error(f"Fail to fetch data from GCP for key {key}: {e}")
            # return an empty fallback table in case of failure
            return arrow.table([[]], ["column_0"])

    def warmup_cache(self, pref_client: PrefetchClient) -> None:
        workload = gen_query.generate_workload(
            num_time_steps=40, num_queries_per_time_step=500, num_data=3000, skewness=1.3
        )
        # workload = gen_query.generate_workload_redset()
        workload = [workload[i] for i in range(2)]
        for _, queries in enumerate(workload):
            for query in queries:
                for subquery in json.loads(query)["content"]:
                    if not self.cache.is_full():
                        data_id = str(subquery["data_id"])
                        # warm up cache server
                        if (
                            subquery["data_id"] % pref_client.num_cservs == pref_client.cserv_id
                            and data_id not in self.cache
                        ):
                            data = self.fetch_data(data_id)
                            self.cache[data_id] = data
                            self.cache.set_in_use(data_id, True)
                            logging.info(f"Cache server warm up: {data_id}, ")

        logging.info("Cache server warm up done!")

    def do_get(self, context, ticket):
        cid = ticket.ticket
        # try to decode client request, need caution: cid is *STRING* here
        try:
            cid = cid.decode("utf-8")
        except Exception as e:
            logging.error(f"Fail to decode ticket: {ticket.ticket}: {e}")

        # cache server response
        data = None
        log_msg = f"Cache request: {cid}, "

        if cid in self.cache:
            log_msg += "Cache hit: "
            if self.cache.is_in_use(cid):
                log_msg += "prefetch, "
            else:
                log_msg += "cache, "

            self.cache.set_in_use(cid, True)
            data = self.cache[cid]
            logging.info(log_msg)

        else:
            # cache miss: fetch data from cloud storage, cache it and return
            log_msg += "Cache miss: "
            if self.cache.is_in_use(cid) or cid in self.peek_ids:
                log_msg += "late prefetch, "
            else:
                log_msg += "none, "

            # TODO: if late prefetch, this double fetch data
            start = time.time()
            data = self.fetch_data(cid)
            dtime = time.time() - start
            log_msg += f"Cache download time: {dtime}, "

            # evict cache by LRU
            if self.cache.is_full():
                # TODO: consider writing to local disk
                evict_id = self.cache.evict(for_prefetch=False)
                log_msg += f"Evict: {evict_id}, "

            self.cache[cid] = data
            self.cache.set_in_use(cid, True)
            logging.info(log_msg)

        self.cache.set_in_use(cid, False)
        return flight.RecordBatchStream(data, ipc.IpcWriteOptions(compression="lz4"))

    def start_prefetch(self) -> None:
        pref_client = PrefetchClient(config["coor_ip"], config["coor_pport"])
        pref_t = Thread(target=self.prefetch_routine, args=(pref_client,))
        # first warm up cache server
        self.warmup_cache(pref_client)
        # start the prefetch thread
        pref_t.start()

    def prefetch_routine(self, pref_client: PrefetchClient) -> None:
        while True:
            peek_ids, reuse_dist = pref_client.prefetch()

            if len(peek_ids) == 0:
                # logging.info("Can't peek any more queries, ")
                time.sleep(config["pref_sleep"] / 1000)
                continue

            self.peek_ids = peek_ids
            self.reuse_dist = reuse_dist
            prefetched = 0

            for data_id in self.peek_ids:
                if data_id not in self.cache:
                    # prefetch the data and cache it when there's free space
                    if not self.cache.is_full():
                        log_msg = f"Prefetch: {data_id}, batch: {pref_client.prefetch_batch}, "
                        start = time.time()
                        data = self.fetch_data(data_id)
                        dtime = time.time() - start
                        log_msg += f"Prefetch download time: {dtime}, "
                        self.cache[data_id] = data
                        self.cache.set_in_use(data_id, True)
                        logging.info(log_msg)
                        prefetched += 1

                    # if there's no free space, evaluate cache eviction
                    else:
                        # TODO: consider updating prefetch distance
                        log_msg = f"Prefetch: {data_id}, batch: {pref_client.prefetch_batch}, "
                        evicted_id = self.cache.evict(
                            for_prefetch=True,
                            prefetch_ids=self.peek_ids,
                            reuse_dist=self.reuse_dist,
                        )

                        # if we find a candidate to evict, we can prefetch the data
                        if evicted_id != "":
                            start = time.time()
                            data = self.fetch_data(data_id)
                            dtime = time.time() - start
                            log_msg += f"Prefetch download time: {dtime}, "
                            log_msg += f"Evict: {evicted_id}, "
                            self.cache[data_id] = data
                            self.cache.set_in_use(data_id, True)
                            logging.info(log_msg)
                            prefetched += 1

                        else:
                            logging.info(log_msg + "Fail to evict for prefetch, ")
                            break

                if prefetched > 2:
                    break

            pref_client.prefetch_batch += 1
            if prefetched == 0:
                # logging.info(
                #     f"Batch: {pref_client.prefetch_batch}, all peek ids in cache: {peek_ids}, "
                # )
                time.sleep(config["pref_sleep"] / 1000)


if __name__ == "__main__":
    server = FlightServer()
    server.serve()

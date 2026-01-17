import sys
import threading
import time

from pyheaven import CMD

zone = "us-west2-a"
py_env_prefix = "source ~/.env/bin/activate"
src_path_prefix = "~/Documents/phd/project/cserv"
gcp_exec_prefix = f"gcloud compute ssh --zone={zone}"
gcp_scp_prefix = f"gcloud compute scp --recurse --zone={zone}"


def activate(hosts):
    CMD(f"gcloud compute instances start {hosts} --zone {zone}")


def shutdown(hosts):
    CMD(f"gcloud compute instances stop {hosts} --zone {zone}")


def stop_worker(hosts):
    # stop and clean old woodb code
    CMD(f"{gcp_exec_prefix} {hosts} --command='rm -fr woodb*'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='pkill -f \"/bin/bash ./run.sh\"'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='pkill -f \"./woodb\"'")

    # stop and clean old cache server code
    CMD(f"{gcp_exec_prefix} {hosts} --command='rm -fr *.py'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='rm -fr *.json'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='rm -fr *.log'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='rm -fr pocket'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='pkill -f \"python cserv_prefetch_new.py\"'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='pkill -f \"python cserv_prefetch.py\"'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='pkill -f \"python cache_server.py\"'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='pkill -f \"/bin/bash ./run.sh\"'")
    CMD(f"{gcp_exec_prefix} {hosts} --command='pkill -f \"./cserv-go\"'")


def start_woodb(hosts):
    # copy and start new worker code
    CMD(f"{gcp_scp_prefix} {src_path_prefix}/woodb {hosts}:~")
    CMD(f"{gcp_exec_prefix} {hosts} --command='cd woodb && ./run.sh' &")


def start_cache(hosts, cserv=True):
    # copy and start new cache server code
    CMD(f"{gcp_scp_prefix} {src_path_prefix}/cache-server/cserv_prefetch_new.py {hosts}:~")
    CMD(f"{gcp_scp_prefix} {src_path_prefix}/cache-server/cserv_prefetch.py {hosts}:~")
    CMD(f"{gcp_scp_prefix} {src_path_prefix}/cache-server/cache_server.py {hosts}:~")
    CMD(f"{gcp_scp_prefix} {src_path_prefix}/cache-server/gen_query.py {hosts}:~")
    CMD(f"{gcp_scp_prefix} {src_path_prefix}/cache-server/config.json {hosts}:~")
    CMD(f"{gcp_scp_prefix} {src_path_prefix}/cache-server/pocket {hosts}:~")

    # start cache server
    if cserv:
        CMD(f"{gcp_exec_prefix} {hosts} --command='{py_env_prefix} && python cserv_prefetch.py' &")

    # start pocket server
    else:
        CMD(f"{gcp_exec_prefix} {hosts} --command='cd pocket && /bin/bash ./run.sh' &")


def main():
    if len(sys.argv) != 3:
        print("Usage: python 03-reset_exp.py <action> <vm_number>")
        print("<action>: activate | shutdown | woodb | cserv | pocket")
        print("<vm_number>: 1-20")
        sys.exit(1)

    if sys.argv[1] not in ["activate", "shutdown", "woodb", "cserv", "pocket"]:
        print("Invalid action. Choose from: activate | shutdown | woodb | cserv | pocket")
        sys.exit(1)

    if sys.argv[2] not in [str(i) for i in range(1, 21)]:
        print("Invalid vm_number. Choose from: 1-20")
        sys.exit(1)

    # activate all cserv-*-*
    if sys.argv[1] == "activate":
        threads = list()
        for i in range(1, 21):
            host = f"cserv-engine-{i:02d}"
            threads.append(threading.Thread(target=activate, args=(host,)))
            threads[-1].start()

        for i in range(1, 11):
            host = f"cserv-cache-{i:02d}"
            threads.append(threading.Thread(target=activate, args=(host,)))
            threads[-1].start()

        for t in threads:
            t.join()

        time.sleep(30)
        print("[LOG] All VMs activated...")

    # shutdown all cserv-*-*
    if sys.argv[1] == "shutdown":
        threads = list()
        for i in range(1, 21):
            host = f"cserv-engine-{i:02d}"
            threads.append(threading.Thread(target=shutdown, args=(host,)))
            threads[-1].start()

        for i in range(1, 11):
            host = f"cserv-cache-{i:02d}"
            threads.append(threading.Thread(target=shutdown, args=(host,)))
            threads[-1].start()

        for t in threads:
            t.join()

        time.sleep(30)
        print("[LOG] All VMs shutdown...")

    # start vm_number woodb workers from 20 cserv-engine-*
    if sys.argv[1] == "woodb":
        threads = list()
        for i in range(1, 21):
            host = f"cserv-engine-{i:02d}"
            threads.append(threading.Thread(target=stop_worker, args=(host,)))
            threads[-1].start()

        for t in threads:
            t.join()

        time.sleep(10)
        print("[LOG] All workers stopped...")

        threads = list()
        for i in range(1, int(sys.argv[2]) + 1):
            host = f"cserv-engine-{i:02d}"
            threads.append(threading.Thread(target=start_woodb, args=(host,)))
            threads[-1].start()

        for t in threads:
            t.join()

        time.sleep(10)
        print("[LOG] All woodb workers started...")

    # start vm_number cserv workers from 10 cserv-cache-*
    if sys.argv[1] == "cserv" or sys.argv[1] == "pocket":
        threads = list()
        for i in range(1, 11):
            host = f"cserv-cache-{i:02d}"
            threads.append(threading.Thread(target=stop_worker, args=(host,)))
            threads[-1].start()

        for t in threads:
            t.join()

        time.sleep(10)
        print("[LOG] All cserv workers stopped...")

        threads = list()
        for i in range(1, int(sys.argv[2]) + 1):
            host = f"cserv-cache-{i:02d}"

            if sys.argv[1] == "cserv":
                threads.append(threading.Thread(target=start_cache, args=(host, True)))

            else:
                threads.append(threading.Thread(target=start_cache, args=(host, False)))

            threads[-1].start()

        for t in threads:
            t.join()

        time.sleep(10)
        print("[LOG] All cserv workers started...")


if __name__ == "__main__":
    main()

from pyspark import SparkContext, SparkConf
import socket
import time

conf = SparkConf().setAppName("MultiVM-Cluster-Test")
sc = SparkContext(conf=conf)
sc.setLogLevel("WARN")

def process(index, iterator):
    hostname = socket.gethostname()
    values = list(iterator)

    time.sleep(3)

    yield (index, hostname, sum(values))

rdd = sc.parallelize(range(100), 8)
result = rdd.mapPartitionsWithIndex(process).collect()

print("\n===== Partition Distribution =====")

for partition, host, value in sorted(result):
    print(f"Partition {partition} | {host} | Sum = {value}")

total = sum(item[2] for item in result)
hosts = {item[1] for item in result}

print(f"Total = {total}")
print(f"Workers involved: {hosts}")

assert total == 4950
assert len(hosts) == 2

print("Multi-VM Cluster Test Passed!")

time.sleep(60)
sc.stop()

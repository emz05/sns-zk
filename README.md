# Fault Tolerant Distributed Social Network Service

Extension of a multi cluster Social Networking Service (SNS) with full fault tolerance and high availability. Each cluster runs a master/slave server pair with automatic leader election via **Apache ZooKeeper** and asynchronous cross cluster state propagation via **RabbitMQ** message queues.


## Components

### `tsd.cc` server

Each server process reads a `.ini` configuration file at startup that specifies its cluster ID, server ID, and port

1. Creates its data directory at `./cluster_<clusterID>/<serverID>/`
2. Registers an **ephemeral ZooKeeper znode** at `/nodes/cluster<C>_server<S>` containing its port
3. Races to create the ephemeral master znode at `/clusters/cluster<C>/master` 
4. Starts a background thread (`monitorMasterRole`) that polls every second and promotes the slave to master if the master znode disappears

**Master behavior:** Handles all client RPCs. After every mutating operation (Connect, Follow, Unfollow, Timeline post), it opens a fresh gRPC stream to the slave and mirrors the operation

**Slave behavior:** Receives mirrored RPCs from the master and writes them to its own local files. Does not serve client traffic

**Concurrency:** Named POSIX semaphores guard all file writes

**Heartbeat:** A detached monitor thread marks clients as disconnected after 3 seconds without a heartbeat. Clients send a `Heartbeat` RPC every second with their username in gRPC metadata

---

### `tsc.cc` client

Clients are assigned to clusters by `cluster_id = ((client_id - 1) % 3) + 1`

On startup the client:
1. Connects to ZooKeeper at the provided host and port
2. Reads `/clusters/cluster<C>/master` to discover the current master's port
3. Opens a gRPC channel to that address and calls `Connect`
4. Starts a detached heartbeat thread that fires every second

If the master is unavailable, the client returns an error. Running the client again after a failover will route to the new master automatically.

**Commands:**

| Command | Description |
|---|---|
| `LIST` | Display all users and your current followers |
| `FOLLOW <username>` | Follow another user |
| `UNFOLLOW <username>` | Unfollow a user |
| `TIMELINE` | Enter streaming timeline mode |

**Usage:**
```bash
./tsc -h <zookeeper_host> -u <username> -k <zookeeper_port>
```

---

### `synchronizer.cc` cross cluster synchronizer

Six synchronizer processes run concurrently (one pair per cluster). Synchronizers 1–3 are masters and 4–6 are slaves

Each synchronizer checks ZooKeeper every 5 second cycle to determine whether its paired server is currently master. If yes, it publishes. If no or failover, it only consumes. Slave synchronizer detects the role change through ZooKeeper and begins publishing in the next cycle.

**Three independent RabbitMQ queues per synchronizer** 

| Queue | Name pattern | Purpose |
|---|---|---|
| Users | `synch<ID>_users_queue` | Broadcasts new user registrations to all other clusters |
| Relations | `synch<ID>_clients_relations_queue` | Propagates follower/following relationships across clusters |
| Timelines | `synch<ID>_timeline_queue` | Delivers new timeline posts to followers in other clusters |

---

## Dependencies
```
libgoogle-glog-dev libgflags-dev librabbitmq-dev libjsoncpp-dev libzookeeper-mt-dev rabbitmq-server
```

## Ports Used

- ZooKeeper: `2181`
- RabbitMQ: `5672`
- Synchronizers: `9001` to `9006`
- Servers:
  - cluster 1: `10000`, `10001`
  - cluster 2: `20000`, `20001`
  - cluster 3: `30000`, `30001`


## ZooKeeper
- uses default configuration

## Config Files

- `master1_config.ini`, `slave1_config.ini`
- `master2_config.ini`, `slave2_config.ini`
- `master3_config.ini`, `slave3_config.ini`
- `synch1_config.ini` - `synch6_config.ini`

## Commands

client sample run where k is zookeeper port (no coordinator)

```
./tsc -h localhost -k 2181 -u 1
```



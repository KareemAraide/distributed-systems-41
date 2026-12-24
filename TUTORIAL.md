# 41 implementation and live demonstration

## Part II foundations

Start in this repository in WSL. The implementation follows sections 5-9 of the
Part II assignment. The official PDFs and template are in `grades.cs/` locally.

## 1. Contracts and commands

Read `proto/game/v1/game.proto` first: four RPCs, public Game, private hand reads,
and actions. Then read `sm.proto`: the stored state has private hands; commands
carry only what Execute needs. The API never accepts a deck from a client.

`internal/grpcsvc/convert.go` maps requests to these commands. For StartDeal it
chooses the deck once before submission. Result codes become gRPC status here;
`internal/httpapi` maps them to HTTP.

```sh
make gen-proto
make gen-rest
```

`make gen` creates `gen/` from the contracts before build and test.

## 2. State transitions

Read `internal/sm/sm.go` and `game.go`. Execute dispatches reads directly.
For writes it copies State, runs every action on that copy, and commits only
on success. Helpers can modify the working copy; no other layer owns State.

`read.go` creates public views, derives team/minimum-bid/card-count fields, and
sorts hands. Public results are detached from the stored game.
`snapshot.go` checks startup invariants. TakeSnapshot/Restore copy protobuf data.

## 3. Pure tests

`internal/sm/testdata/*.txtpb` are fixed states: waiting, ready, bidding, playing,
and the final trick. Tests load a fresh state for every case and use proto.Equal.

```sh
go test ./internal/sm
```

In `sm_test.go` each row gives a command, result code, and expected state.
An empty expected-state name means unchanged. Other tests cover all 52 plays,
every scoring band, rollback, determinism, snapshots and detached responses.

## 4. Executor

`internal/executor/executor.go` owns the queue and live state.
A request has its command and a capacity-one reply channel. Submit waits to enqueue, then waits for its own result. Both waits
observe cancellation and the stopped channel.

One Run goroutine takes requests in FIFO queue order and calls Execute.
It counts all executed commands, including reads and failed commands.
Canceling a caller after enqueue does not remove its command from the queue.

```sh
go test -race ./internal/executor
```

The tests compare direct and queued execution, create 200 games concurrently,
claim a shared seat, join different seats of one game without losing updates,
and exercise timeout/full-queue/shutdown behavior.

## 5. Service and end-to-end checks

`cmd/server/main.go` reads the initial snapshot and starts the gRPC service.
`internal/grpcsvc/server.go` starts the executor with the process context.
RPC handlers convert, submit, wait and convert back.

`internal/httpapi/validation.go` validates requests against OpenAPI.
The generated HTTP handlers decode requests; our handlers call gRPC.
GetGames and GetHand must receive fin before the HTTP response can succeed.

```sh
make check
```

This includes build/vet, all race tests, real n1/n2 forwarding, a full deal,
concurrency, capacity and snapshot restart. Transport error/stream fault
injection is covered by the Go HTTP tests rather than special production routes.

For manual exploration, run `make run`, visit `/docs`, then `make run2` in
another terminal. `./etc/demo.sh` creates its own games each time.

## 6. From one game service to many replicas

Follow `joinCluster` in `cmd/server/main.go` before socket binding. `-etcd` or
`ETCD_ENDPOINTS` enables membership. Identity comes from `-id` or `NODE_ID`.
`etc/cluster.sh` writes application and server schemas with `smrctl`, including
the path to the common snapshot and overrides for local processes.

* In III-A, `pkg/cluster/cluster.go` claims a stable slot with create-only
  transactions. Address fields change together. A lease keeps liveness and
  readiness current. `Members` returns the current view and `Subscribe` provides
  a stream of changes.
* `useSequencer` and `grpcsvc.NewLogExecutor` pair a request with its origin
  and reply channel. Reconnect resumes at the first undelivered index.
* In III-B, `cmd/server/uselog.go` supplies the game adapter in
  `internal/grpcsvc/smrapp.go` to `smr.StartOn`. Compare `pkg/smr/replica.go`
  and `pkg/smr/resubmit.go` with the local queue. Acceptance means a proposal
  was taken. Execution of the committed entry produces the result.
* In III-C, the same code registers the local log and Paxos peer API.
  `pkg/cluster/omega.go` combines leased membership with direct responses and
  decision progress. The lowest eligible slot has priority. A node can be
  alive in etcd while unreachable by its peers.
* `pkg/rlog/impl/consensus/storage.go` recovers the vote journal. `paxos.go`
  chooses a unique ballot, adopts the highest accepted value and waits for
  majority acceptance. `log.go` exposes the contiguous prefix. `peers.go`
  repairs missed decisions and recovers previous instances after a crash.

## 7. Live demonstration

Start a fresh cluster with `etc/cluster.sh up 3 --rlog=paxos`. Check for
`paxos` and an empty sequencer address. See [docker/README.md](docker/README.md)
for the optional dashboard.

```sh
etc/cluster.sh status
curl -fsS localhost:8081/status
curl -fsS localhost:8081/v1/games/game-1
curl -fsS -H 'Content-Type: application/json' -d '{"name":"Dealer"}' localhost:8081/v1/games
```

On a fresh snapshot the created ID is `game-2`. If there were earlier writes,
use the ID in the returned game.

```sh
curl -fsS -H 'Content-Type: application/json' -d '{"name":"East","seat":1}' localhost:8082/v1/games/game-2/players
curl -fsS localhost:8083/v1/games/game-2
GAME_CLUSTER=1 etc/demo.sh http://localhost:8081 http://localhost:8083
etc/check-cluster.sh 3
python3 etc/failover.py
etc/check-cluster.sh
etc/cluster.sh down
```

The demo checks all nine REST operations and plays a full deal. The failover
script identifies the actual leader, pauses it during writes, restarts a follower
and then the leader, isolates and heals a Docker node, and verifies private
hands and every acknowledged creation. On five nodes it crashes two replicas
together. The argument `3` to the checker selects checks 1–3 regardless of size.

## 8. Debugging

- `etc/cluster.sh logs n2` shows recovery and leader changes.
- `etc/cluster.sh etcd get --prefix /smr/` inspects configuration and health.
- `etc/cluster.sh pause n2` pairs with `unpause n2`. `kill n2` pairs with
  `restart n2`. `isolate n2` pairs with `heal n2` in Docker.
- If tests skip etcd, start a cluster and set `ETCD_TEST_ENDPOINT` as shown
  in the README. Test namespaces are independent of the live game.
- If Compose cannot connect, check `docker info` in the same WSL shell. If
  ports conflict, stop the previous assignment cluster first.
- Run `make clean` after shutdown to delete regenerated bindings and binaries.

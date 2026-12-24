#!/usr/bin/env python3
"""Exercise a running Paxos cluster. Stop only replicas of this test cluster."""
import concurrent.futures
import json
from pathlib import Path
import subprocess
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
MODE, SIZE = (ROOT / "deploy/state").read_text().split()
NODES = ["n%d" % i for i in range(1, int(SIZE) + 1)]


def request(node, path="/status", data=None, timeout=7):
    url = "http://127.0.0.1:%d%s" % (8080 + int(node[1:]), path)
    req = urllib.request.Request(url, None if data is None else json.dumps(data).encode(),
                                 {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        result = json.load(response)
    if path != "/status":
        assert result["nodeId"] == node
    return result


def control(action, node):
    subprocess.run(["etc/cluster.sh", action, node], cwd=ROOT, check=True)


def agreement(nodes, excluded=None):
    end = time.monotonic() + 25
    states = []
    required = set(nodes)
    while time.monotonic() < end:
        try:
            states = [request(n, timeout=1) for n in nodes]
            leaders = {s.get("leader") for s in states}
            # A healed replica can answer HTTP while its expired lease is
            # still being restored. Check the other watchers' views too.
            views = [{m["ID"] for m in s["nodes"] if m["Alive"] and m["Ready"]}
                     for s in states]
            if (len(leaders) == 1 and leaders.pop() in nodes
                    and states[0].get("leader") != excluded
                    and all(required <= view for view in views)
                    and all(s["ready"] and s["consensus"]["algorithm"] == "paxos"
                            for s in states)):
                return states[0]["leader"]
        except (OSError, ValueError):
            pass
        time.sleep(.15)
    raise AssertionError("no agreement: %s" % states)


def new_game(node, tag):
    return request(node, "/v1/games", {"name": tag})["game"]


def check_game(nodes, game):
    for node in nodes:
        assert request(node, "/v1/games/" + game["id"])["game"] == game


def hand_test():
    game = new_game("n1", "dealer")
    path = "/v1/games/" + game["id"]
    for i in (1, 2, 3):
        game = request(NODES[i % len(NODES)], path + "/players",
                       {"seat": i, "name": "player %d" % i})["game"]
    game = request("n2", path + "/deals", {"playerId": game["players"][0]["id"]})["game"]
    check_game(NODES, game)
    hands = {}
    for p in game["players"]:
        assert "hand" not in p
        hand_path = path + "/players/" + p["id"] + "/hand"
        hands[hand_path] = request("n1", hand_path)["cards"]
    assert len({c for cards in hands.values() for c in cards}) == 52
    return hands


def disruption(action, restore, targets):
    before = agreement(NODES)
    live = [n for n in NODES if n not in targets]
    games = []
    stopped = []
    print("Testing", action, targets, "leader", before, flush=True)

    def writes():
        for i in range(16):
            games.append(new_game(live[i % len(live)], "%s-%d" % (action, i)))
            time.sleep(.035)

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(writes)
            time.sleep(.09)
            start = time.monotonic()
            for n in targets:
                control(action, n)
                stopped.append(n)
            after = agreement(live, before if before in targets else None)
            print("Survivors chose", after, "after %.2fs" % (time.monotonic() - start), flush=True)
            future.result()
            assert len({g["id"] for g in games}) == len(games)
            check_game(live, games[-1])
            # Also exercise lease expiry while a process remains paused.
            time.sleep(max(0, 3.3 - (time.monotonic() - start)))
    finally:
        for node in stopped:
            control(restore, node)
    agreement(NODES)
    ids = "&".join("ids=" + g["id"] for g in games)
    for node in NODES:
        assert request(node, "/v1/games?" + ids)["games"] == games
    print("PASS", action, "all", len(games), "acknowledged games restored", flush=True)


if __name__ == "__main__":
    assert len(NODES) >= 3
    leader = agreement(NODES)
    hands = hand_test()
    disruption("pause", "unpause", [leader])
    leader = agreement(NODES)
    disruption("kill", "restart", [next(n for n in NODES if n != leader)])
    leader = agreement(NODES)
    victims = [leader] + [n for n in NODES if n != leader][:(len(NODES)-1)//2-1]
    disruption("kill", "restart", victims)
    if MODE == "docker":
        disruption("isolate", "heal", [agreement(NODES)])
    for path, cards in hands.items():
        for node in NODES:
            assert cards == request(node, path)["cards"]
    print("PASS replicated private hands remain identical after failover")

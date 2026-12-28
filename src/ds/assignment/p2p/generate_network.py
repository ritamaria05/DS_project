import random
import sys
from pathlib import Path
# essential parts of the docker compose file
TOP = """x-common: &common
  build:
    context: ../../../..
    dockerfile: Dockerfile
  image: ds-project
  networks: [connections]
  environment:
    LAMBDA: "${LAMBDA:-2.0}"

services:
"""

BOTTOM = """networks:
  connections:
"""


def build_graph(n):
    """Each peer (except p1) picks one random peer that already exists."""
    graph = {"p1": []} # p1 has no neighbours
    for i in range(2, n + 1):
        neighbour = random.randint(1, i - 1) # pick a random peer that already exists
        graph[f"p{i}"] = [f"p{neighbour}"] # add the neighbour to the graph
    return graph


def service_text(name, neighbours):
    """The compose lines for one peer."""
    # Determine the value for the peer
    value = "1" if name == "p1" else "0"
    args = ["ds.assignment.p2p.Peer", value]
    if neighbours:
        args.append(",".join(neighbours))
    command = ", ".join(f'"{a}"' for a in args) # add as an array of strings to the command
    return (
        f"  {name}:\n"
        f"    <<: *common\n"
        f"    hostname: {name}\n"
        f"    command: [{command}]\n\n" # the command is an array of strings , next to args, so that the peer can parse it easily
    )

# write the docker compose file for the graph
def write_compose(graph, path):
    with open(path, "w") as f:
        f.write(TOP)
        for name, neighbours in graph.items():
            f.write(service_text(name, neighbours))
        f.write(BOTTOM)


def main():
    # check command line arguments
    if len(sys.argv) != 2 or not sys.argv[1].isdigit() or int(sys.argv[1]) < 2:
        print("usage: python3 generate_network.py <N>   (N >= 2)")
        sys.exit(1)

    n = int(sys.argv[1]) # number of peers
    graph = build_graph(n)
    for name, neighbours in graph.items():
        print(name, "->", neighbours)

    path = Path(__file__).parent / "docker-compose-convergence.yml"
    write_compose(graph, path)
    print("written to", path)


if __name__ == "__main__":
    main()
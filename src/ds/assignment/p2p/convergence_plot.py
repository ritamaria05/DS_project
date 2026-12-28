import csv
import os
import re
import subprocess
import time
from pathlib import Path

import matplotlib.pyplot as plt

import generate_network

FOLDER = Path(__file__).parent
COMPOSE_FILE = FOLDER / "docker-compose-convergence.yml"
CSV_FILE = FOLDER / "convergence.csv"
PLOT_FILE = FOLDER / "convergence.png"

SIZES = [5, 10, 15, 20]   # values of N
RUNS = 5                  # random networks per N
TOLERANCE = 0.05          # converged = every peer within 5% of 1/N
REAL_LAMBDA = 2           # syncs per minute in the assignment
FAST_LAMBDA = 60          # syncs per minute in the experiments
TIMEOUT = 600             # give up on a run after this many seconds

# "p3-1  | VALUE 0.25"  ->  p3, 0.25
VALUE_LINE = re.compile(r"^(p\d+)-1\s*\|\s*VALUE (\S+)")
# logged by register(), once per link
LINK_LINE = re.compile(r"INFO: Peer p\d+ registered")


def compose(*args):
    """Run a docker compose command and wait for it to finish."""
    env = dict(os.environ, LAMBDA=str(FAST_LAMBDA))
    subprocess.run(["docker", "compose", "-f", str(COMPOSE_FILE), *args],
                   env=env, check=True, capture_output=True, text=True)


def measure(n):
    """Read the logs until all n peers are close to 1/n. Return the seconds it took."""
    target = 1 / n
    values = {}      # latest value of each peer
    links = 0        # links registered so far
    start = None     # when the network was complete
    deadline = time.monotonic() + TIMEOUT

    logs = subprocess.Popen(
        ["docker", "compose", "-f", str(COMPOSE_FILE), "logs", "-f", "--no-color"],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        for line in logs.stdout:
            now = time.monotonic()
            if now > deadline:
                return None

            if LINK_LINE.search(line):
                links += 1
            match = VALUE_LINE.match(line)
            if match:
                values[match.group(1)] = float(match.group(2))

            if start is None and links == n - 1 and len(values) == n:
                start = now
            if start is not None and all(
                    abs(v - target) <= TOLERANCE * target for v in values.values()):
                return now - start
        return None
    finally:
        logs.kill()
        logs.wait()


def run_once(n):
    """One experiment: new random network, start, measure, stop."""
    graph = generate_network.build_graph(n)
    generate_network.write_compose(graph, COMPOSE_FILE)
    try:
        compose("up", "-d")
        return measure(n)
    finally:
        compose("down", "-t", "1", "--remove-orphans")


def run_all():
    """Run every experiment. Return {n: [minutes, minutes, ...]}."""
    results = {n: [] for n in SIZES}
    with open(CSV_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["n", "run", "minutes"])
        for n in SIZES:
            for run in range(1, RUNS + 1):
                seconds = run_once(n)
                if seconds is None:
                    print(f"N={n} run {run}: did not converge, ignored")
                    continue
                # time is proportional to 1/lambda: convert to the real rate
                minutes = seconds / 60 * FAST_LAMBDA / REAL_LAMBDA
                results[n].append(minutes)
                writer.writerow([n, run, round(minutes, 2)])
                f.flush()
                print(f"N={n} run {run}: {seconds:.1f} s -> {minutes:.1f} min at the real rate")
    return results


def draw_plot(results):
    sizes = [n for n in results if results[n]]
    averages = [sum(results[n]) / len(results[n]) for n in sizes]

    for n in sizes:
        plt.scatter([n] * len(results[n]), results[n], color="lightgray")
    plt.plot(sizes, averages, marker="o", label="average")
    plt.xticks(sizes)
    plt.ylim(bottom=0)
    plt.xlabel("Number of peers (N)")
    plt.ylabel(f"Convergence time (minutes, {REAL_LAMBDA} syncs/min)")
    plt.title(f"Time until every peer is within {TOLERANCE:.0%} of 1/N")
    plt.legend()
    plt.savefig(PLOT_FILE, dpi=150)


def main():
    generate_network.write_compose(generate_network.build_graph(2), COMPOSE_FILE)
    print("building the image...")
    compose("build")
    results = run_all()
    draw_plot(results)
    print("written to", CSV_FILE, "and", PLOT_FILE)


if __name__ == "__main__":
    main()
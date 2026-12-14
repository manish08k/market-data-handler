#!/bin/bash
# Mac/Linux host helper. Usage:
#   docker/run.sh                       # full demo (tests, replay, multi-thread sweep, UDP scenarios)
#   CPUS=8 N=8000000 docker/run.sh      # more cores / a bigger synthetic day
#   docker/run.sh bash                  # shell inside the container
cd "$(dirname "$0")/.."
docker build -t fh-demo . || exit 1
docker run --rm -it --cap-add NET_ADMIN --cpus="${CPUS:-4}" -e N="${N:-2000000}" fh-demo "${@:-tools/docker_demo.sh}"

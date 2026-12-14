# Linux build of the feed handler (native on Apple Silicon: arm64 container, no emulation).
FROM gcc:13
RUN apt-get update && apt-get install -y --no-install-recommends make python3 && rm -rf /var/lib/apt/lists/*
WORKDIR /fh
COPY . .
RUN make clean && make MARCH=          # generic flags: image stays portable across CPUs
CMD ["tools/docker_demo.sh"]

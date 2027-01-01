# Guest image for the MemShard kill-test.
# Package installation happens only at image build time. The running harness
# never pulls packages and never talks to a registry.
#
# Build (from the repository root, after `cargo build --release -p memshard-guest`):
#   docker build -f guest/Dockerfile -t memshard-guest:killtest .
#
# The default harness path does not require this image: it boots
# docker.io/library/debian:bookworm-slim, starts `/bin/sleep infinity`, and
# copies the guest binary in with the virtax fs API. Use this image when you
# prefer a pre-baked guest.

FROM docker.io/library/debian:bookworm-slim

# No extra packages. The guest binary is statically sufficient on this glibc
# image; isolation probes and smaps live in the binary itself.
COPY target/release/memshard-guest /usr/local/bin/memshard-guest
RUN chmod 0755 /usr/local/bin/memshard-guest

WORKDIR /var/lib/memshard
CMD ["sleep", "infinity"]

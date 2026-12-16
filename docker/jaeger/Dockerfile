# Jaeger 2's image has no shell and no HTTP client, so Compose cannot curl its
# health port from inside the container. BusyBox is a static binary. Copying it
# in is enough to probe http://127.0.0.1:13133/status.
# uClibc BusyBox is a static binary. The glibc tag is dynamically linked, and
# Jaeger's image has no dynamic linker, so exec would fail with "not found".
FROM busybox:1.37.0-uclibc AS busybox
FROM jaegertracing/jaeger:2.23.0
USER root
COPY --from=busybox /bin/busybox /busybox
USER 10001

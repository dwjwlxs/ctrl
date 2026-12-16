# Runtime-only image: binaries are cross-built outside (CI build job /
# `GOOS=linux GOARCH=... go build`), mirroring the release tar layout.
# Alpine base pinned to 3.23 (musl 1.2.5): floating -alpine tags drift to
# musl 1.2.6 whose pwritev2 syscall gets EPERM on CentOS7 hosts with old
# docker/seccomp (same incident class as nginx:1.30-alpine, see ai_ecer_go).
FROM alpine:3.23

RUN apk add --no-cache bash curl ca-certificates

ARG TARGETARCH
WORKDIR /app
COPY dist/linux-${TARGETARCH}/ctrl /app/ctrl
COPY dist/linux-${TARGETARCH}/webui-server /app/webui-server
COPY dist/linux-${TARGETARCH}/webui /app/webui

# Agent role by default; central = same binary with IS_CENTRAL_* env.
CMD ["/app/ctrl"]

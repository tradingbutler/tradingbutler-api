# Builds the four service images (docker/Dockerfile) and the builder base
# they compile in (docker/base/Dockerfile).
#
#   docker buildx bake                       # build every service, both arches
#   docker buildx bake collector             # one service
#   docker buildx bake base --load           # just the builder toolchain
#   VERSION=0.1.34 docker buildx bake --push # what CI's release does
#
# Multi-platform builds need a docker-container builder
# (`docker buildx create --use`).

variable "VERSION" {
  default = "dev"
}

variable "REGISTRY" {
  default = "dimitrmok"
}

# Builder toolchain. Only ever used as a build stage on the build host (the
# services cross-compile from it), so it is built for amd64 alone.
target "base" {
  context    = "."
  dockerfile = "docker/base/Dockerfile"
  platforms  = ["linux/amd64"]
}

# Filled in by docker/metadata-action in CI (OCI labels); empty locally.
target "docker-metadata-action" {}

target "service" {
  name       = svc
  matrix     = { svc = ["collector", "json-writer", "rate-streamer", "admin-api"] }
  inherits   = ["docker-metadata-action"]
  context    = "."
  dockerfile = "docker/Dockerfile"
  target     = svc
  contexts   = { tradingbutler-base = "target:base" }
  platforms  = ["linux/amd64", "linux/arm64"]
  tags = [
    "${REGISTRY}/tradingbutler-${svc}:${VERSION}",
    "${REGISTRY}/tradingbutler-${svc}:latest",
  ]
}

group "default" {
  targets = ["service"]
}

IMAGE_REPO ?= ghcr.io/housegate/housegate
TAG ?= $(shell git rev-parse --short HEAD)
IMAGE := $(IMAGE_REPO):$(TAG)

.PHONY: build test docker push

all: build docker

build:
	bazel build //cmd:housegate

test:
	bazel test //pkg/proxy:proxy_test

docker:
	bazel build --extra_toolchains=@zig_sdk//toolchain:linux_amd64_gnu.2.31 --platforms=@rules_go//go/toolchain:linux_amd64 --@rules_go//go/config:static=true //cmd:housegate
	cp -f bazel-bin/cmd/housegate_/housegate housegate
	docker build -f deploy/Dockerfile -t $(IMAGE) .
	rm -f housegate

push:
	docker push $(IMAGE)

# Integration test: stream replay from remote ClickHouse query_log to local proxy
# Usage: make test-stream-replay POD=clickhouse-user-part-a-0-0-0 [NS=clickhouse] [SINCE="1 hour"] [N=0]
NS ?= clickhouse
N ?= 0
SINCE ?= 1 hour

test-stream-replay:
ifndef POD
	@echo "Error: Please specify POD=<pod-name>"
	@echo "Usage: make test-stream-replay POD=clickhouse-user-part-a-0-0-0 [NS=clickhouse] [SINCE='1 hour'] [N=0]"
	@exit 1
endif
	@./tools/run_stream_replay.sh "$(POD)" "$(NS)" "$(SINCE)" "$(N)"

test-forwarding:
	@./tools/run_tests.sh $(N)

# Part III-A: one image for every node and for the ordering service
# (etc/cluster.sh up N builds it from the repo root:
#   docker build -f docker/Dockerfile -t game41-node .). A node needs only etcd and its id:
#   docker run game41-node -etcd URL -id n1
#   docker run --entrypoint /app/sequencer game41-node -etcd URL
# gen/ must exist (make build): protoc is not in the build image.

# Shown in the assignment PDF: §VI.1, p. VI.1

FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/ ./cmd/server ./cmd/sequencer

FROM alpine:3
WORKDIR /app
COPY --from=build /out/server /out/sequencer /app/
COPY etc/sample-snapshot.txtpb /app/etc/
ENTRYPOINT ["/app/server"]

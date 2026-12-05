module github.com/abhijit-dev82/chronorank/examples/flowrank

go 1.22

require (
	github.com/abhijit-dev82/chronorank v0.0.0
	github.com/abhijit-dev82/chronorank/adapters/protobuf v0.0.0
	github.com/lib/pq v1.10.9
	github.com/segmentio/kafka-go v0.4.47
	google.golang.org/protobuf v1.36.6
)

require (
	github.com/klauspost/compress v1.15.9 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
)

replace github.com/abhijit-dev82/chronorank => ../..

replace github.com/abhijit-dev82/chronorank/adapters/protobuf => ../../adapters/protobuf

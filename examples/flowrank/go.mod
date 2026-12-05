module github.com/abhijit-dev82/chronorank/examples/flowrank

go 1.26.0

require (
	github.com/abhijit-dev82/chronorank v0.0.0
	github.com/abhijit-dev82/chronorank/adapters/protobuf v0.0.0
	github.com/abhijit-dev82/chronorank/services v0.0.0
	github.com/lib/pq v1.10.9
	github.com/segmentio/kafka-go v0.4.47
	google.golang.org/grpc v1.85.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/klauspost/compress v1.15.9 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1 // indirect
)

replace github.com/abhijit-dev82/chronorank => ../..

replace github.com/abhijit-dev82/chronorank/adapters/protobuf => ../../adapters/protobuf

replace github.com/abhijit-dev82/chronorank/services => ../../services

module github.com/cinemaabyss/microservices/events

go 1.22

require (
	github.com/cinemaabyss/pkg v0.0.0
	github.com/google/uuid v1.6.0
	github.com/segmentio/kafka-go v0.4.47
)

require (
	github.com/klauspost/compress v1.15.9 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
)

replace github.com/cinemaabyss/pkg => ../../pkg

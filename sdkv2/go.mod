module github.com/scylladb/alternator-client-golang/sdkv2

go 1.26.0

require (
	github.com/aws/aws-sdk-go-v2 v1.49.1
	github.com/aws/aws-sdk-go-v2/credentials v1.21.11
	github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue v1.21.29
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.75.1
	github.com/aws/smithy-go v1.29.0
	github.com/google/go-cmp v0.7.0
	github.com/klauspost/compress v1.20.5
	github.com/scylladb/alternator-client-golang/shared v1.1.0
)

require (
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.16 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.16 // indirect
	github.com/aws/aws-sdk-go-v2/service/dynamodbstreams v1.49.1 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.28 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.13.16 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.28.0 // indirect
)

replace github.com/scylladb/alternator-client-golang/shared => ../shared

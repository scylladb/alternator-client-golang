module github.com/scylladb/alternator-client-golang/sdkv2

go 1.26.0

require (
	github.com/aws/aws-sdk-go-v2 v1.51.5
	github.com/aws/aws-sdk-go-v2/credentials v1.22.6
	github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue v1.21.36
	github.com/aws/aws-sdk-go-v2/service/dynamodb v1.76.6
	github.com/aws/smithy-go v1.33.1
	github.com/google/go-cmp v0.7.0
	github.com/klauspost/compress v1.20.5
	github.com/scylladb/alternator-client-golang/shared v1.1.0
)

require (
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.23 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.23 // indirect
	github.com/aws/aws-sdk-go-v2/service/dynamodbstreams v1.50.6 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.34 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/endpoint-discovery v1.13.23 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.28.0 // indirect
)

replace github.com/scylladb/alternator-client-golang/shared => ../shared

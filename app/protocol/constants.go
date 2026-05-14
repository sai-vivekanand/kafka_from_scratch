package protocol

import "io"

type ApiKey int16

const (
	ApiKeyProduce                 ApiKey = 0
	ApiKeyFetch                   ApiKey = 1
	ApiKeyApiVersions             ApiKey = 18
	ApiKeyDescribeTopicPartitions ApiKey = 75
)

func ReadApiKey(r io.Reader) (ApiKey, error) {
	v, err := ReadInt16(r)
	if err != nil {
		return 0, err
	}
	return ApiKey(v), nil
}

func (k ApiKey) Encode() []byte {
	return EncodeInt16(int16(k))
}

type ErrorCode int16

const (
	ErrorNone                    ErrorCode = 0
	ErrorUnknownTopicOrPartition ErrorCode = 3
	ErrorUnsupportedVersion      ErrorCode = 35
	ErrorUnknownTopicID          ErrorCode = 100
)

func (e ErrorCode) Encode() []byte {
	return EncodeInt16(int16(e))
}

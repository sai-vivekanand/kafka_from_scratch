package record

import (
	"fmt"
	"io"

	"github.com/codecrafters-io/kafka-starter-go/app/protocol"
)

type Header struct {
	Key   string
	Value []byte
	Null  bool
}

func ReadHeader(r io.Reader) (Header, error) {
	keyLen, err := protocol.ReadVarint(r, true)
	if err != nil {
		return Header{}, err
	}
	if keyLen < 0 {
		return Header{}, fmt.Errorf("header key size cannot be negative")
	}
	keyBytes, err := protocol.ReadExactly(r, int(keyLen))
	if err != nil {
		return Header{}, err
	}
	valueLen, err := protocol.ReadVarint(r, true)
	if err != nil {
		return Header{}, err
	}
	if valueLen < 0 {
		return Header{Key: string(keyBytes), Null: true}, nil
	}
	value, err := protocol.ReadExactly(r, int(valueLen))
	if err != nil {
		return Header{}, err
	}
	return Header{Key: string(keyBytes), Value: value}, nil
}

type Record struct {
	Length         int64
	Attributes     int8
	TimestampDelta int64
	OffsetDelta    int64
	Key            []byte
	KeyNull        bool
	Value          []byte
	ValueNull      bool
	Headers        []Header
}

func ReadRecord(r io.Reader) (Record, error) {
	length, err := protocol.ReadVarint(r, true)
	if err != nil {
		return Record{}, err
	}
	attributes, err := protocol.ReadInt8(r)
	if err != nil {
		return Record{}, err
	}
	timestampDelta, err := protocol.ReadVarlong(r, true)
	if err != nil {
		return Record{}, err
	}
	offsetDelta, err := protocol.ReadVarlong(r, true)
	if err != nil {
		return Record{}, err
	}
	keyLen, err := protocol.ReadVarint(r, true)
	if err != nil {
		return Record{}, err
	}
	var key []byte
	keyNull := false
	if keyLen < 0 {
		keyNull = true
	} else {
		key, err = protocol.ReadExactly(r, int(keyLen))
		if err != nil {
			return Record{}, err
		}
	}
	valueLen, err := protocol.ReadVarint(r, true)
	if err != nil {
		return Record{}, err
	}
	var value []byte
	valueNull := false
	if valueLen < 0 {
		valueNull = true
	} else {
		value, err = protocol.ReadExactly(r, int(valueLen))
		if err != nil {
			return Record{}, err
		}
	}
	headersCount, err := protocol.ReadVarint(r, true)
	if err != nil {
		return Record{}, err
	}
	if headersCount < 0 {
		return Record{}, fmt.Errorf("number of record headers cannot be negative")
	}
	headers := make([]Header, 0, headersCount)
	for i := int64(0); i < headersCount; i++ {
		h, err := ReadHeader(r)
		if err != nil {
			return Record{}, err
		}
		headers = append(headers, h)
	}
	return Record{
		Length:         length,
		Attributes:     attributes,
		TimestampDelta: timestampDelta,
		OffsetDelta:    offsetDelta,
		Key:            key,
		KeyNull:        keyNull,
		Value:          value,
		ValueNull:      valueNull,
		Headers:        headers,
	}, nil
}

type Batch struct {
	BaseOffset           int64
	BatchLength          int32
	PartitionLeaderEpoch int32
	Magic                int8
	CRC                  uint32
	Attributes           int16
	LastOffsetDelta      int32
	BaseTimestamp        int64
	MaxTimestamp         int64
	ProducerID           int64
	ProducerEpoch        int16
	BaseSequence         int32
	Records              []Record
}

func ReadBatch(r io.Reader) (Batch, error) {
	baseOffset, err := protocol.ReadInt64(r)
	if err != nil {
		return Batch{}, err
	}
	batchLength, err := protocol.ReadInt32(r)
	if err != nil {
		return Batch{}, err
	}
	partitionLeaderEpoch, err := protocol.ReadInt32(r)
	if err != nil {
		return Batch{}, err
	}
	magic, err := protocol.ReadInt8(r)
	if err != nil {
		return Batch{}, err
	}
	crc, err := protocol.ReadUint32(r)
	if err != nil {
		return Batch{}, err
	}
	attributes, err := protocol.ReadInt16(r)
	if err != nil {
		return Batch{}, err
	}
	lastOffsetDelta, err := protocol.ReadInt32(r)
	if err != nil {
		return Batch{}, err
	}
	baseTimestamp, err := protocol.ReadInt64(r)
	if err != nil {
		return Batch{}, err
	}
	maxTimestamp, err := protocol.ReadInt64(r)
	if err != nil {
		return Batch{}, err
	}
	producerID, err := protocol.ReadInt64(r)
	if err != nil {
		return Batch{}, err
	}
	producerEpoch, err := protocol.ReadInt16(r)
	if err != nil {
		return Batch{}, err
	}
	baseSequence, err := protocol.ReadInt32(r)
	if err != nil {
		return Batch{}, err
	}
	recordsCount, err := protocol.ReadInt32(r)
	if err != nil {
		return Batch{}, err
	}
	if recordsCount < 0 {
		return Batch{}, fmt.Errorf("number of records cannot be negative")
	}
	records := make([]Record, 0, recordsCount)
	for i := int32(0); i < recordsCount; i++ {
		rec, err := ReadRecord(r)
		if err != nil {
			return Batch{}, err
		}
		records = append(records, rec)
	}
	return Batch{
		BaseOffset:           baseOffset,
		BatchLength:          batchLength,
		PartitionLeaderEpoch: partitionLeaderEpoch,
		Magic:                magic,
		CRC:                  crc,
		Attributes:           attributes,
		LastOffsetDelta:      lastOffsetDelta,
		BaseTimestamp:        baseTimestamp,
		MaxTimestamp:         maxTimestamp,
		ProducerID:           producerID,
		ProducerEpoch:        producerEpoch,
		BaseSequence:         baseSequence,
		Records:              records,
	}, nil
}

package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
)

type UUID [16]byte

func ReadExactly(r io.Reader, n int) ([]byte, error) {
	data := make([]byte, n)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, fmt.Errorf("not enough bytes: %w", err)
	}
	return data, nil
}

func ReadInt8(r io.Reader) (int8, error) {
	b, err := ReadExactly(r, 1)
	if err != nil {
		return 0, err
	}
	return int8(b[0]), nil
}

func EncodeInt8(n int8) []byte {
	return []byte{byte(n)}
}

func ReadInt16(r io.Reader) (int16, error) {
	b, err := ReadExactly(r, 2)
	if err != nil {
		return 0, err
	}
	return int16(binary.BigEndian.Uint16(b)), nil
}

func EncodeInt16(n int16) []byte {
	b := make([]byte, 2)
	binary.BigEndian.PutUint16(b, uint16(n))
	return b
}

func ReadInt32(r io.Reader) (int32, error) {
	b, err := ReadExactly(r, 4)
	if err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(b)), nil
}

func EncodeInt32(n int32) []byte {
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(n))
	return b
}

func ReadInt64(r io.Reader) (int64, error) {
	b, err := ReadExactly(r, 8)
	if err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

func EncodeInt64(n int64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(n))
	return b
}

func ReadUint32(r io.Reader) (uint32, error) {
	b, err := ReadExactly(r, 4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

func EncodeBoolean(flag bool) []byte {
	if flag {
		return []byte{1}
	}
	return []byte{0}
}

func ReadVarint(r io.Reader, signed bool) (int64, error) {
	var n uint64
	var shamt uint
	for {
		b, err := ReadExactly(r, 1)
		if err != nil {
			return 0, err
		}
		c := b[0]
		n |= uint64(c&0x7f) << shamt
		if c&0x80 == 0 {
			break
		}
		shamt += 7
		if shamt >= 28 {
			return 0, fmt.Errorf("too many bytes in varint")
		}
	}
	if signed {
		return int64(n>>1) ^ -int64(n&1), nil
	}
	return int64(n), nil
}

func EncodeVarint(n int64, signed bool) ([]byte, error) {
	var val uint64
	if signed {
		val = uint64((n << 1) ^ (n >> 31))
	} else {
		val = uint64(n)
	}
	if val >= (uint64(1) << 32) {
		return nil, fmt.Errorf("%d is out of range for varint", n)
	}
	var data []byte
	for val&0xffffff80 != 0 {
		data = append(data, byte((val&0x7f)|0x80))
		val >>= 7
	}
	data = append(data, byte(val))
	return data, nil
}

func ReadVarlong(r io.Reader, signed bool) (int64, error) {
	var n uint64
	var shamt uint
	for {
		b, err := ReadExactly(r, 1)
		if err != nil {
			return 0, err
		}
		c := b[0]
		n |= uint64(c&0x7f) << shamt
		if c&0x80 == 0 {
			break
		}
		shamt += 7
		if shamt >= 63 {
			return 0, fmt.Errorf("too many bytes in varlong")
		}
	}
	if signed {
		return int64(n>>1) ^ -int64(n&1), nil
	}
	return int64(n), nil
}

func ReadUUID(r io.Reader) (UUID, error) {
	var u UUID
	b, err := ReadExactly(r, 16)
	if err != nil {
		return u, err
	}
	copy(u[:], b)
	return u, nil
}

func EncodeUUID(u UUID) []byte {
	return u[:]
}

// ReadString reads a regular (non-compact) string.
// Returns (str, isNull, error). When isNull is true, the string was null and only allowed if allowNone.
func ReadString(r io.Reader, allowNone bool) (string, bool, error) {
	length, err := ReadInt16(r)
	if err != nil {
		return "", false, err
	}
	if length < 0 {
		if allowNone {
			return "", true, nil
		}
		return "", false, fmt.Errorf("non-optional string has null value")
	}
	b, err := ReadExactly(r, int(length))
	if err != nil {
		return "", false, err
	}
	return string(b), false, nil
}

// ReadCompactString reads a compact string.
// Returns (str, isNull, error).
func ReadCompactString(r io.Reader, allowNone bool) (string, bool, error) {
	length, err := ReadVarint(r, false)
	if err != nil {
		return "", false, err
	}
	length--
	if length < 0 {
		if allowNone {
			return "", true, nil
		}
		return "", false, fmt.Errorf("non-optional compact string has null value")
	}
	b, err := ReadExactly(r, int(length))
	if err != nil {
		return "", false, err
	}
	return string(b), false, nil
}

// EncodeCompactString encodes a compact string. Pass isNull=true to encode a null string.
func EncodeCompactString(s string, isNull bool) []byte {
	if isNull {
		v, _ := EncodeVarint(0, false)
		return v
	}
	v, _ := EncodeVarint(int64(len(s)+1), false)
	return append(v, []byte(s)...)
}

// ReadCompactBytes reads compact bytes.
// Returns (bytes, isNull, error).
func ReadCompactBytes(r io.Reader, allowNone bool) ([]byte, bool, error) {
	length, err := ReadVarint(r, false)
	if err != nil {
		return nil, false, err
	}
	length--
	if length < 0 {
		if allowNone {
			return nil, true, nil
		}
		return nil, false, fmt.Errorf("non-optional compact bytes has null value")
	}
	b, err := ReadExactly(r, int(length))
	if err != nil {
		return nil, false, err
	}
	return b, false, nil
}

// EncodeCompactBytes encodes compact bytes. Pass nil for null.
func EncodeCompactBytes(data []byte, isNull bool) []byte {
	if isNull {
		v, _ := EncodeVarint(0, false)
		return v
	}
	v, _ := EncodeVarint(int64(len(data)+1), false)
	return append(v, data...)
}

// ReadCompactArray reads a compact array using readFn for each element.
// Returns (length, isNull, error). The caller is responsible for calling readFn `length` times.
func ReadCompactArrayLen(r io.Reader, allowNone bool) (int, bool, error) {
	length, err := ReadVarint(r, false)
	if err != nil {
		return 0, false, err
	}
	length--
	if length < 0 {
		if allowNone {
			return 0, true, nil
		}
		return 0, false, fmt.Errorf("non-optional compact array has null value")
	}
	return int(length), false, nil
}

// EncodeCompactArrayLen returns the prefix for a compact array of given length.
// Pass isNull=true to encode a null array.
func EncodeCompactArrayLen(length int, isNull bool) []byte {
	if isNull {
		v, _ := EncodeVarint(0, false)
		return v
	}
	v, _ := EncodeVarint(int64(length+1), false)
	return v
}

func EncodeCompactArrayInt32(arr []int32, isNull bool) []byte {
	out := EncodeCompactArrayLen(len(arr), isNull)
	if isNull {
		return out
	}
	for _, v := range arr {
		out = append(out, EncodeInt32(v)...)
	}
	return out
}

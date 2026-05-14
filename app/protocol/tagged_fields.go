package protocol

import (
	"fmt"
	"io"
)

func ReadTaggedFields(r io.Reader) error {
	b, err := ReadExactly(r, 1)
	if err != nil {
		return err
	}
	if b[0] != 0x00 {
		return fmt.Errorf("unexpected tagged fields")
	}
	return nil
}

func EncodeTaggedFields() []byte {
	return []byte{0x00}
}

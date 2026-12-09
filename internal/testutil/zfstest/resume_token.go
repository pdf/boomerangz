package zfstest

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"encoding/hex"
	"fmt"
)

// ResumeTokenFields is what ResumeToken encodes. Zero GUIDs and an empty name
// are left out of the token, as OpenZFS leaves out fields it has no value for.
type ResumeTokenFields struct {
	FromGUID uint64
	ToGUID   uint64
	ToName   string
}

// ResumeToken encodes a receive_resume_token in the format OpenZFS writes
// (get_receive_resume_token_impl): a little-endian native nvlist, zlib
// compressed, prefixed with version 1, the first fletcher-4 word and the
// packed length. Real tokens carry object, offset and stream flags as well;
// those are written too, so a reader is shown fields it must skip.
func ResumeToken(fields ResumeTokenFields) string {
	var packed bytes.Buffer
	packed.Write([]byte{0, 1, 0, 0}) // native encoding, little endian
	_ = binary.Write(&packed, binary.LittleEndian, int32(0))
	_ = binary.Write(&packed, binary.LittleEndian, uint32(1)) // NV_UNIQUE_NAME
	if fields.FromGUID != 0 {
		writeUint64Pair(&packed, "fromguid", fields.FromGUID)
	}
	writeUint64Pair(&packed, "object", 1)
	writeUint64Pair(&packed, "offset", 4096)
	writeUint64Pair(&packed, "bytes", 8192)
	if fields.ToGUID != 0 {
		writeUint64Pair(&packed, "toguid", fields.ToGUID)
	}
	if fields.ToName != "" {
		value := append([]byte(fields.ToName), 0)
		writePair(&packed, "toname", 9, 1, value)
	}
	writePair(&packed, "embedok", 1, 0, nil)
	_ = binary.Write(&packed, binary.LittleEndian, int32(0))

	var compressed bytes.Buffer
	writer, _ := zlib.NewWriterLevel(&compressed, 6)
	_, _ = writer.Write(packed.Bytes())
	_ = writer.Close()
	var checksum uint64
	data := compressed.Bytes()
	for offset := 0; offset+4 <= len(data); offset += 4 {
		checksum += uint64(binary.LittleEndian.Uint32(data[offset:]))
	}
	return fmt.Sprintf("1-%x-%x-%s", checksum, packed.Len(), hex.EncodeToString(data))
}

func writeUint64Pair(buffer *bytes.Buffer, name string, value uint64) {
	encoded := make([]byte, 8)
	binary.LittleEndian.PutUint64(encoded, value)
	writePair(buffer, name, 8, 1, encoded)
}

// writePair writes one nvpair as OpenZFS lays it out in memory: a 16-byte
// header, the NUL-terminated name, then the value, each padded to 8 bytes.
func writePair(buffer *bytes.Buffer, name string, kind, elements int32, value []byte) {
	nameSize := len(name) + 1
	head := align(16 + nameSize)
	size := head + align(len(value))
	pair := make([]byte, size)
	binary.LittleEndian.PutUint32(pair[0:], uint32(size))
	binary.LittleEndian.PutUint16(pair[4:], uint16(nameSize))
	binary.LittleEndian.PutUint32(pair[8:], uint32(elements))
	binary.LittleEndian.PutUint32(pair[12:], uint32(kind))
	copy(pair[16:], name)
	copy(pair[head:], value)
	buffer.Write(pair)
}

func align(n int) int {
	return (n + 7) &^ 7
}

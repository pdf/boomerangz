package zfs

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// ResumeToken is what a receive_resume_token says about the stream it
// resumes. A resumed send carries only the snapshot the token names, never
// the rest of the stream it interrupted, so ToGUID is the one snapshot a
// resume brings.
type ResumeToken struct {
	// FromGUID is the incremental base, zero for a full stream.
	FromGUID uint64
	ToGUID   uint64
	ToName   string
}

// resumeTokenVersion is the only token version OpenZFS produces or accepts.
const resumeTokenVersion = 1

// maxResumeTokenPacked bounds the decompressed nvlist; a real token holds a
// handful of short fields.
const maxResumeTokenPacked = 64 << 10

// nvlist data types read from a token, from OpenZFS include/sys/nvpair.h.
const (
	nvTypeUint64 = 8
	nvTypeString = 9
)

// ParseResumeToken decodes a receive_resume_token as OpenZFS writes it
// (get_receive_resume_token_impl): "<version>-<checksum>-<packed length>-<hex>",
// where the hex is a zlib-compressed native-encoded nvlist and the checksum is
// the first fletcher-4 word over the compressed bytes.
func ParseResumeToken(token string) (ResumeToken, error) {
	fields := strings.SplitN(token, "-", 4)
	if len(fields) != 4 {
		return ResumeToken{}, fmt.Errorf("resume token is malformed")
	}
	version, err := strconv.ParseUint(fields[0], 10, 32)
	if err != nil || version != resumeTokenVersion {
		return ResumeToken{}, fmt.Errorf("resume token version %q is not supported", fields[0])
	}
	checksum, checksumErr := strconv.ParseUint(fields[1], 16, 64)
	packedLength, lengthErr := strconv.ParseUint(fields[2], 16, 64)
	compressed, hexErr := hex.DecodeString(fields[3])
	if checksumErr != nil || lengthErr != nil || hexErr != nil || len(compressed) == 0 {
		return ResumeToken{}, fmt.Errorf("resume token is malformed")
	}
	if packedLength == 0 || packedLength > maxResumeTokenPacked {
		return ResumeToken{}, fmt.Errorf("resume token length %d is out of range", packedLength)
	}
	// The checksum sums 32-bit words in the producing host's byte order, which
	// only the compressed nvlist inside records, so either order is accepted.
	if fletcher4First(compressed, binary.LittleEndian) != checksum && fletcher4First(compressed, binary.BigEndian) != checksum {
		return ResumeToken{}, fmt.Errorf("resume token checksum does not match")
	}
	reader, err := zlib.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return ResumeToken{}, fmt.Errorf("resume token payload: %w", err)
	}
	packed, err := io.ReadAll(io.LimitReader(reader, int64(packedLength)+1))
	if err != nil {
		return ResumeToken{}, fmt.Errorf("resume token payload: %w", err)
	}
	if uint64(len(packed)) != packedLength {
		return ResumeToken{}, fmt.Errorf("resume token payload is %d bytes, want %d", len(packed), packedLength)
	}
	return parseResumeNVList(packed)
}

// fletcher4First returns the first fletcher-4 word: the 64-bit wrapping sum
// of every whole 32-bit word. Trailing bytes are not summed.
func fletcher4First(data []byte, order binary.ByteOrder) uint64 {
	var sum uint64
	for offset := 0; offset+4 <= len(data); offset += 4 {
		sum += uint64(order.Uint32(data[offset:]))
	}
	return sum
}

// parseResumeNVList reads a native-encoded nvlist (OpenZFS nvpair.c
// nvs_native_*): a 4-byte header naming the encoding and byte order, the
// list's version and flags, then each pair as stored in memory, ended by a
// zero size.
func parseResumeNVList(packed []byte) (ResumeToken, error) {
	malformed := errors.New("resume token nvlist is malformed")
	if len(packed) < 12 || packed[0] != 0 {
		return ResumeToken{}, malformed
	}
	var order binary.ByteOrder
	switch packed[1] {
	case 1:
		order = binary.LittleEndian
	case 0:
		order = binary.BigEndian
	default:
		return ResumeToken{}, malformed
	}
	var token ResumeToken
	var haveGUID bool
	for offset := 12; ; {
		if offset+4 > len(packed) {
			return ResumeToken{}, malformed
		}
		size := int(int32(order.Uint32(packed[offset:])))
		if size == 0 {
			break
		}
		if size < 16 || size%8 != 0 || offset+size > len(packed) {
			return ResumeToken{}, malformed
		}
		pair := packed[offset : offset+size]
		offset += size
		nameSize := int(int16(order.Uint16(pair[4:])))
		elements := int32(order.Uint32(pair[8:]))
		kind := int32(order.Uint32(pair[12:]))
		if nameSize < 1 || 16+nameSize > len(pair) || pair[16+nameSize-1] != 0 {
			return ResumeToken{}, malformed
		}
		name := string(pair[16 : 16+nameSize-1])
		value := pair[align8(16+nameSize):]
		switch {
		case kind == nvTypeUint64 && elements == 1 && len(value) >= 8:
			switch name {
			case "toguid":
				token.ToGUID, haveGUID = order.Uint64(value), true
			case "fromguid":
				token.FromGUID = order.Uint64(value)
			}
		case kind == nvTypeString && elements == 1 && name == "toname":
			end := bytes.IndexByte(value, 0)
			if end < 0 {
				return ResumeToken{}, malformed
			}
			token.ToName = string(value[:end])
		}
	}
	if !haveGUID || token.ToGUID == 0 {
		return ResumeToken{}, fmt.Errorf("resume token names no snapshot GUID")
	}
	return token, nil
}

func align8(n int) int {
	return (n + 7) &^ 7
}

package archive_extractor

import (
	"errors"
	"fmt"
	"io"
	"strconv"
)

// Layout of an ar archive, the container format of a .deb: a global header, then for each member a
// fixed-size text header followed by its data, padded to an even length.
const (
	arGlobalHeaderSize = 8
	arMemberHeaderSize = 60
)

// ErrInvalidArMemberSize is returned for a negative member size, which would move the reader backwards.
var ErrInvalidArMemberSize = errors.New("invalid ar member size")

type arMember struct {
	name    string
	modTime int64
	size    int64
}

// arReader walks the members of an ar archive. Read returns the data of the current member.
// It is tolerant on purpose: strict ar readers reject packages that dpkg-deb accepts, such as ones with
// trailing bytes or a malformed uid.
type arReader struct {
	source    io.ReadSeeker
	remaining int64 // unread data bytes of the current member
	padding   int64 // bytes between the end of that data and the next header
}

func newArReader(source io.ReadSeeker) *arReader {
	return &arReader{source: source, padding: arGlobalHeaderSize}
}

// next moves to the following member. It returns io.EOF at the end of the archive, also when the last
// member is cut short, and io.ErrUnexpectedEOF when the archive ends inside a header.
func (r *arReader) next() (arMember, error) {
	if _, err := r.source.Seek(r.remaining+r.padding, io.SeekCurrent); err != nil {
		return arMember{}, err
	}
	r.remaining, r.padding = 0, 0

	var header [arMemberHeaderSize]byte
	if _, err := io.ReadFull(r.source, header[:]); err != nil {
		return arMember{}, err
	}
	// The uid, gid, mode and terminator fields are not used, so they are not validated either.
	member := arMember{
		name:    arString(header[0:16]),
		modTime: arNumber(header[16:28]),
		size:    arNumber(header[48:58]),
	}
	if member.size < 0 {
		return arMember{}, fmt.Errorf("failed to read ar member header name:%q, size:%d: %w", member.name, member.size, ErrInvalidArMemberSize)
	}
	r.remaining, r.padding = member.size, member.size%2
	return member, nil
}

// Read returns io.EOF at the end of the member, or of the file if that comes first, so the available
// part of a truncated member is still indexed.
func (r *arReader) Read(b []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if int64(len(b)) > r.remaining {
		b = b[:r.remaining]
	}
	n, err := r.source.Read(b)
	r.remaining -= int64(n)
	return n, err
}

// arString trims the space padding of a header field, keeping one byte of an all-blank field.
func arString(field []byte) string {
	end := len(field)
	for end > 1 && field[end-1] == ' ' {
		end--
	}
	return string(field[:end])
}

// arNumber parses a decimal header field. A malformed field counts as 0.
func arNumber(field []byte) int64 {
	number, err := strconv.ParseInt(arString(field), 10, 64)
	if err != nil {
		return 0
	}
	return number
}

//go:build tests_group_all

package archive_extractor

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const arMagic = "!<arch>\n"

// arMemberBytes builds an ar member with raw header fields, so a test can write malformed ones.
func arMemberBytes(name, modTime, uid, mode, size, data string) string {
	return fmt.Sprintf("%-16s%-12s%-6s%-6s%-8s%-10s`\n", name, modTime, uid, "0", mode, size) + data
}

func writeDebFixture(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.deb")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func TestDebArchiverMalformedArchives(t *testing.T) {
	first := arMemberBytes("debian-binary", "7", "0", "100644", "4", "2.0\n")
	odd := arMemberBytes("control.tar", "8", "0", "100644", "3", "abc") + "\n"
	last := arMemberBytes("data.tar", "9", "0", "100644", "4", "data")
	valid := []string{"debian-binary 7 4 2.0\n", "control.tar 8 3 abc", "data.tar 9 4 data"}

	tests := []struct {
		name        string
		content     string
		expected    []string
		expectedErr error
	}{
		{name: "valid archive with an odd-sized member", content: arMagic + first + odd + last, expected: valid},
		{name: "damaged magic", content: "XXXXXXXX" + first + odd + last, expected: valid},
		{name: "empty file", content: ""},
		{name: "shorter than a member header", content: "not an ar archive", expectedErr: io.ErrUnexpectedEOF},
		{name: "partial header at the end", content: arMagic + first + odd + last + "junk", expected: valid, expectedErr: io.ErrUnexpectedEOF},
		{
			name:     "header-sized junk at the end",
			content:  arMagic + first + odd + last + strings.Repeat("J", arMemberHeaderSize),
			expected: append(append([]string{}, valid...), strings.Repeat("J", 16)+" 0 0 "),
		},
		{
			name:     "malformed uid and modification time",
			content:  arMagic + arMemberBytes("control.tar", "x", "x", "100644", "4", "data"),
			expected: []string{"control.tar 0 4 data"},
		},
		{
			name:     "blank mode",
			content:  arMagic + arMemberBytes("control.tar", "8", "0", "", "4", "data"),
			expected: []string{"control.tar 8 4 data"},
		},
		{
			name:     "truncated member keeps the available data",
			content:  arMagic + first + arMemberBytes("data.tar", "9", "0", "100644", "100", "partial"),
			expected: []string{"debian-binary 7 4 2.0\n", "data.tar 9 100 partial"},
		},
		{name: "negative member size", content: arMagic + arMemberBytes("control.tar", "8", "0", "100644", "-60", "data"), expectedErr: ErrInvalidArMemberSize},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var actual []string
			err := DebArchiver{}.ExtractArchive(writeDebFixture(t, tc.content), func(header *ArchiveHeader, _ map[string]interface{}) error {
				data, err := io.ReadAll(header.ArchiveReader)
				actual = append(actual, fmt.Sprintf("%s %d %d %s", header.Name, header.ModTime, header.Size, data))
				return err
			}, nil)

			require.ErrorIs(t, err, tc.expectedErr)
			require.Equal(t, tc.expected, actual)
		})
	}
}

func TestDebArchiverSkipsUnreadMemberData(t *testing.T) {
	path := writeDebFixture(t, arMagic+arMemberBytes("control.tar", "8", "0", "100644", "3", "abc")+"\n"+arMemberBytes("data.tar", "9", "0", "100644", "4", "data"))

	var names []string
	err := DebArchiver{}.ExtractArchive(path, func(header *ArchiveHeader, _ map[string]interface{}) error {
		names = append(names, header.Name)
		return nil
	}, nil)

	require.NoError(t, err)
	require.Equal(t, []string{"control.tar", "data.tar"}, names)
}

func TestDebArchiver(t *testing.T) {
	za := &DebArchiver{}
	funcParams := params()
	if err := za.ExtractArchive("./fixtures/test.deb", processingFunc, funcParams); err != nil {
		fmt.Print(err.Error())
		t.Fatal(err)
	}
	ad := funcParams["archiveData"].(*ArchiveData)
	assert.Equal(t, ad.Name, "data.tar.xz")
	assert.Equal(t, ad.ModTime, int64(1485714631))
	assert.Equal(t, ad.IsFolder, false)
	assert.Equal(t, ad.Size, int64(42284))
}

func TestDebArchiverLimitNumberOfEntries(t *testing.T) {
	za := &DebArchiver{
		MaxNumberOfEntries: 1,
	}
	err := za.ExtractArchive("./fixtures/test.deb", processingReadingFunc, params())
	assert.EqualError(t, err, ErrTooManyEntries.Error())
}

func TestDebArchiverLimitNumberOfEntriesNotReached(t *testing.T) {
	za := &DebArchiver{
		MaxNumberOfEntries: 10,
	}
	err := za.ExtractArchive("./fixtures/test.deb", processingReadingFunc, params())
	assert.NoError(t, err)
}

func TestDebArchiverMaxRatioNotReached(t *testing.T) {
	za := &DebArchiver{
		MaxCompressRatio: 1,
	}
	err := za.ExtractArchive("./fixtures/test.deb", processingReadingFunc, params())
	assert.NoError(t, err)
}

func TestDebArchiverSkipFoldersCheck(t *testing.T) {
	za := &DebArchiver{
		MaxCompressRatio:   1,
		MaxNumberOfEntries: 3,
	}
	paramsMap := params()

	var entries []string
	processor := func(header *ArchiveHeader, params map[string]interface{}) error {
		entries = append(entries, header.Name)
		return nil
	}

	archivePath := "./fixtures/testslashesinentrynames.deb"

	// Default behaviour, skip entries that look like folders
	err := za.ExtractArchive(archivePath, processor, paramsMap)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(entries))

	// Explicitly skip entries that look like folders
	paramsMap[DebArchiverSkipFoldersCheckParamsKey] = false
	err = za.ExtractArchive(archivePath, processor, paramsMap)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(entries))

	// Don't skip entries that look like folders
	paramsMap[DebArchiverSkipFoldersCheckParamsKey] = true
	err = za.ExtractArchive(archivePath, processor, paramsMap)
	assert.NoError(t, err)
	assert.Equal(t, 3, len(entries))
}

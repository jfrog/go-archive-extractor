package archive_extractor

import (
	"errors"
	"io"
	"os"

	"github.com/jfrog/go-archive-extractor/utils"
)

type DebArchiver struct {
	MaxCompressRatio   int64
	MaxNumberOfEntries int
}

const DebArchiverSkipFoldersCheckParamsKey = "DebArchiverSkipFoldersCheckParamsKey"

func (da DebArchiver) ExtractArchive(path string,
	processingFunc func(*ArchiveHeader, map[string]interface{}) error, params map[string]interface{}) error {
	maxBytesLimit, err := maxBytesLimit(path, da.MaxCompressRatio)
	if err != nil {
		return err
	}
	provider := LimitAggregatingReadCloserProvider{
		Limit: maxBytesLimit,
	}
	debFile, err := os.Open(path)
	if err != nil {
		return err
	}
	defer debFile.Close()
	rc := newArReader(debFile)

	entriesCount := 0
	for {
		if da.MaxNumberOfEntries != 0 && entriesCount > da.MaxNumberOfEntries {
			return ErrTooManyEntries
		}
		entriesCount++
		archiveEntry, err := rc.next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			// Not wrapped: callers compare the text of the "unexpected EOF" error.
			return err
		}
		if skipFolderCheck(params) || !utils.IsFolder(archiveEntry.name) {
			limitingReader := provider.CreateLimitAggregatingReadCloser(rc)
			archiveHeader := NewArchiveHeader(limitingReader, archiveEntry.name, archiveEntry.modTime, archiveEntry.size)
			err = processingFunc(archiveHeader, params)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func skipFolderCheck(params map[string]interface{}) bool {
	value, found := params[DebArchiverSkipFoldersCheckParamsKey]
	if !found {
		return false
	}
	boolValue, ok := value.(bool)
	return ok && boolValue
}

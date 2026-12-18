package qparser

import (
	"strings"

	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
)

// isSpace reports ASCII whitespace only: bytes of multibyte UTF-8 characters
// (e.g. 0xA0 in "à") must not be treated as spaces.
func isSpace(c byte) bool {
	return c == ' ' || (c >= '\t' && c <= '\r')
}

/*
key: value[, key1: value1...]
*/
func ParseComment(comm string) (map[string]string, error) {
	opts := make(map[string]string)

	for i := 0; i < len(comm); {
		if isSpace(comm[i]) {
			// skip initial spaces
			i++
			continue
		}
		// opts are in form opt: val, reject all other format

		// now we are looking at *probably* first char of opt name
		j := i
		for ; j < len(comm) && comm[j] != ':' && !isSpace(comm[j]); j++ {
		}
		optargEnd := j - 1

		// colon symbol not found
		if j == len(comm) {
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format")
		}
		optargLen := optargEnd - i + 1

		if optargLen == 0 {
			// empty opt name
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format: empty option name")
		}

		// skip spaces after colon
		for ; j < len(comm) && isSpace(comm[j]); j++ {
		}

		if j == len(comm) || comm[j] != ':' {
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format: expected colon after option name")
		}
		// skip colon symbol
		j++

		//skip spaces after colon
		for ; j < len(comm) && isSpace(comm[j]); j++ {
		}

		if j == len(comm) {
			// empty opt name
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format: empty option values")
		}

		// now we are looking at first char of opt value
		optvalPos := j
		for j+1 < len(comm) && !isSpace(comm[j+1]) && comm[j+1] != ',' {
			j++
		}

		optvalEnd := j

		optName := comm[i : optargEnd+1]
		if after, ok := strings.CutPrefix(optName, "__spqr__."); ok {
			optName = "__spqr__" + after
		}

		opts[optName] = comm[optvalPos : optvalEnd+1]

		j++
		// skip spaces after value
		for ; j < len(comm) && isSpace(comm[j]); j++ {
		}
		if j < len(comm) && comm[j] != ',' {
			// empty opt name
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format: expected comma after not-last key-value pair")
		}
		// skip comma
		j++
		i = j
	}

	return opts, nil
}

package qparser

import (
	"strings"
	"unicode"

	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
)

/*
key: value[, key1: value1...]
*/
func ParseComment(comm string) (map[string]string, error) {
	opts := make(map[string]string)

	for i := 0; i < len(comm); {
		i = skipCommentSpaces(comm, i)
		if i == len(comm) {
			break
		}

		// opts are in form opt: val, reject all other format

		// now we are looking at *probably* first char of opt name
		j := len(comm)
		for offset, r := range comm[i:] {
			if r == ':' || unicode.IsSpace(r) {
				j = i + offset
				break
			}
		}
		optargEnd := j

		// colon symbol not found
		if j == len(comm) {
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format")
		}
		optargLen := optargEnd - i

		if optargLen == 0 {
			// empty opt name
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format: empty option name")
		}

		// skip spaces after colon
		j = skipCommentSpaces(comm, j)

		if j == len(comm) || comm[j] != ':' {
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format: expected colon after option name")
		}
		// skip colon symbol
		j++

		//skip spaces after colon
		j = skipCommentSpaces(comm, j)

		if j == len(comm) {
			// empty opt name
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format: empty option values")
		}

		// now we are looking at first char of opt value
		optvalPos := j
		optvalEnd := len(comm)
		firstRune := true
		for offset, r := range comm[optvalPos:] {
			if !firstRune && (unicode.IsSpace(r) || r == ',') {
				optvalEnd = optvalPos + offset
				break
			}
			firstRune = false
		}

		optName := comm[i:optargEnd]
		if after, ok := strings.CutPrefix(optName, "__spqr__."); ok {
			optName = "__spqr__" + after
		}

		opts[optName] = comm[optvalPos:optvalEnd]

		// skip spaces after value
		j = skipCommentSpaces(comm, optvalEnd)
		if j < len(comm) && comm[j] != ',' {
			// empty opt name
			return nil, spqrerror.Newf(spqrerror.SPQR_UNEXPECTED, "invalid comment format: expected comma after not-last key-value pair")
		}
		// skip comma
		if j < len(comm) {
			j++
		}
		i = j
	}

	return opts, nil
}

func skipCommentSpaces(comm string, i int) int {
	for offset, r := range comm[i:] {
		if !unicode.IsSpace(r) {
			return i + offset
		}
	}
	return len(comm)
}

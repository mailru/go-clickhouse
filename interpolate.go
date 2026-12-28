package clickhouse

import (
	"database/sql/driver"
	"strings"
)

func placeholders(query string) []int {
	var index []int
	var quote byte
	for i := 0; i < len(query); i++ {
		if query[i] == '\\' {
			i++
			continue
		}
		if quote != 0 {
			if query[i] == quote {
				quote = 0
			}
			continue
		}
		switch query[i] {
		case '\'', '"', '`':
			quote = query[i]
		case '-':
			if strings.HasPrefix(query[i:], "--") {
				end := strings.IndexByte(query[i:], '\n')
				if end < 0 {
					return index
				}
				i += end
			}
		case '/':
			if strings.HasPrefix(query[i:], "/*") {
				end := strings.Index(query[i+2:], "*/")
				if end < 0 {
					return index
				}
				i += end + 3
			}
		case '?':
			index = append(index, i)
		}
	}
	return index
}

func interpolateParams(query string, params []driver.Value) (string, error) {
	return interpolateParams2(query, params, placeholders(query))
}

func interpolateParams2(query string, params []driver.Value, index []int) (string, error) {
	if len(index) != len(params) {
		return "", ErrPlaceholderCount
	}
	if len(params) == 0 {
		return query, nil
	}

	var (
		queryRaw      = []byte(query)
		paramsEncoded = make([][]byte, len(params))
		n             = len(queryRaw) - len(index) // do not count number of placeholders
	)
	for i, v := range params {
		paramsEncoded[i], _ = textEncode.Encode(v)
		n += len(paramsEncoded[i])
	}
	buf := make([]byte, n)
	i := 0
	k := 0
	for j, idx := range index {
		copy(buf[k:], queryRaw[i:idx])
		k += idx - i
		copy(buf[k:], paramsEncoded[j])
		i = idx + 1
		k += len(paramsEncoded[j])
	}
	copy(buf[k:], query[i:])
	return string(buf), nil
}

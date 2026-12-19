package focus

import "unicode/utf8"

const hexDigits = "0123456789abcdef"

// AppendLine appends the row's canonical line: the RFC 8785 array of its values,
// each a string or null, ending "\n".
func AppendLine(b []byte, row Row) []byte {
	b = append(b, '[')
	for i := range row {
		if i > 0 {
			b = append(b, ',')
		}
		if row[i].Null {
			b = append(b, "null"...)
			continue
		}
		b = appendString(b, row[i].Text)
	}
	return append(b, ']', '\n')
}

// appendString is RFC 8785's string: only '"', '\\' and U+0000–U+001F escaped.
func appendString(b []byte, s string) []byte {
	b = append(b, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf || c >= 0x20 && c != '"' && c != '\\' {
			b = append(b, c)
			continue
		}
		switch c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\b':
			b = append(b, '\\', 'b')
		case '\t':
			b = append(b, '\\', 't')
		case '\n':
			b = append(b, '\\', 'n')
		case '\f':
			b = append(b, '\\', 'f')
		case '\r':
			b = append(b, '\\', 'r')
		default:
			b = append(b, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
		}
	}
	return append(b, '"')
}

package config

import (
	"fmt"
	"strconv"
	"strings"
)

type Size int64

func (u *Size) UnmarshalText(text []byte) error {
	var err error
	var s int64

	value := strings.ToLower(string(text))
	last := len(value) - 1
	suffix := value[last]
	switch suffix {
	case 'k':
		s, err = strconv.ParseInt(value[0:last], 10, 64)
		s *= 1024
	case 'm':
		s, err = strconv.ParseInt(value[0:last], 10, 64)
		s *= 1024 * 1024
	case 'g':
		s, err = strconv.ParseInt(value[0:last], 10, 64)
		s *= 1024 * 1024 * 1024
	default:
		s, err = strconv.ParseInt(value, 10, 64)
	}

	if s < 0 {
		err = fmt.Errorf("size must be greater than 0")
	}
	*u = Size(s)
	return err
}

func (u *Size) Value() int64 {
	return int64(*u)
}

// MarshalText writes the size in bytes, using k/m/g suffixes for round
// numbers so it round-trips through UnmarshalText.
func (u Size) MarshalText() ([]byte, error) {
	v := u.Value()
	switch {
	case v >= 1<<30 && v%(1<<30) == 0:
		return []byte(fmt.Sprintf("%dg", v>>30)), nil
	case v >= 1<<20 && v%(1<<20) == 0:
		return []byte(fmt.Sprintf("%dm", v>>20)), nil
	case v >= 1<<10 && v%(1<<10) == 0:
		return []byte(fmt.Sprintf("%dk", v>>10)), nil
	default:
		return []byte(strconv.FormatInt(v, 10)), nil
	}
}

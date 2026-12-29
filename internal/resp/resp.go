// Package resp reads the protocol Valkey speaks: whole commands from clients,
// and whole replies from the server, copied through as they come.
package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// What a client may send at most, as Valkey has it by default.
const (
	maxArgs = 1 << 20
	maxBulk = 512 << 20
	maxLine = 64 << 10
)

// ErrProtocol is what a peer that does not speak the protocol gets.
var ErrProtocol = errors.New("Protocol error")

// Command is one command of a client: its words, and the bytes it came as.
type Command struct {
	Raw  []byte
	Args [][]byte

	ends []int
}

// Name is the command's first word in lower case, in buf when it fits.
func (c *Command) Name(buf []byte) []byte {
	buf = buf[:0]
	for _, b := range c.Args[0] {
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		buf = append(buf, b)
	}
	return buf
}

// ReadCommand reads the next command into c, whose memory it uses again.
func ReadCommand(r *bufio.Reader, c *Command) error {
	for {
		c.Raw, c.Args, c.ends = c.Raw[:0], c.Args[:0], c.ends[:0]
		line, err := readLine(r)
		if err != nil {
			return err
		}
		if len(line) == 0 {
			continue
		}
		if line[0] != '*' {
			return inline(line, c)
		}
		count, err := number(line[1:])
		if err != nil || count > maxArgs {
			return fmt.Errorf("%w: invalid multibulk length", ErrProtocol)
		}
		if count <= 0 {
			continue
		}
		c.Raw = append(append(c.Raw, line...), '\r', '\n')
		for range count {
			line, err := readLine(r)
			if err != nil {
				return unexpected(err)
			}
			if len(line) == 0 || line[0] != '$' {
				return fmt.Errorf("%w: expected '$'", ErrProtocol)
			}
			size, err := number(line[1:])
			if err != nil || size < 0 || size > maxBulk {
				return fmt.Errorf("%w: invalid bulk length", ErrProtocol)
			}
			c.Raw = append(append(c.Raw, line...), '\r', '\n')
			at := len(c.Raw)
			if c.Raw, err = appendN(r, c.Raw, size+2); err != nil {
				return unexpected(err)
			}
			c.ends = append(c.ends, at, at+size)
		}
		// The words are cut only now: Raw may have moved as it grew.
		for i := 0; i < len(c.ends); i += 2 {
			c.Args = append(c.Args, c.Raw[c.ends[i]:c.ends[i+1]:c.ends[i+1]])
		}
		return nil
	}
}

// inline takes a command typed as a line of words. Quotes are not read, as no
// client library sends any.
func inline(line []byte, c *Command) error {
	words := bytes.Fields(append([]byte(nil), line...))
	if len(words) == 0 {
		return fmt.Errorf("%w: empty command", ErrProtocol)
	}
	c.Raw = Encode(c.Raw, words...)
	c.Args = append(c.Args, words...)
	return nil
}

// Encode appends a command made of words to dst.
func Encode(dst []byte, words ...[]byte) []byte {
	dst = append(dst, '*')
	dst = strconv.AppendInt(dst, int64(len(words)), 10)
	dst = append(dst, '\r', '\n')
	for _, word := range words {
		dst = AppendBulk(dst, word)
	}
	return dst
}

// AppendBulk appends one bulk string to dst.
func AppendBulk(dst, word []byte) []byte {
	dst = append(dst, '$')
	dst = strconv.AppendInt(dst, int64(len(word)), 10)
	dst = append(dst, '\r', '\n')
	dst = append(dst, word...)
	return append(dst, '\r', '\n')
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		long := append([]byte(nil), line...)
		for err == bufio.ErrBufferFull {
			if len(long) > maxLine {
				return nil, fmt.Errorf("%w: too big a line", ErrProtocol)
			}
			line, err = r.ReadSlice('\n')
			long = append(long, line...)
		}
		line = long
	}
	if err != nil {
		if err == io.EOF && len(line) > 0 {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	line = line[:len(line)-1]
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line, nil
}

func appendN(r *bufio.Reader, dst []byte, n int) ([]byte, error) {
	for n > 0 {
		if r.Buffered() == 0 {
			if _, err := r.Peek(1); err != nil {
				return dst, err
			}
		}
		chunk, _ := r.Peek(min(n, r.Buffered()))
		dst = append(dst, chunk...)
		n -= len(chunk)
		if _, err := r.Discard(len(chunk)); err != nil {
			return dst, err
		}
	}
	return dst, nil
}

func number(text []byte) (int, error) {
	if len(text) == 0 {
		return 0, ErrProtocol
	}
	negative := text[0] == '-'
	if negative {
		text = text[1:]
	}
	if len(text) == 0 || len(text) > 18 {
		return 0, ErrProtocol
	}
	n := 0
	for _, b := range text {
		if b < '0' || b > '9' {
			return 0, ErrProtocol
		}
		n = n*10 + int(b-'0')
	}
	if negative {
		n = -n
	}
	return n, nil
}

func unexpected(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// Reader reads replies of a server.
type Reader struct{ R *bufio.Reader }

// Copy passes one whole reply on to w, whatever it nests, and gives its first
// line, of which the first byte says its kind. A push message of RESP3 is no
// reply to anything: it is passed on, and the one after it is read.
func (r Reader) Copy(w *bufio.Writer) (first []byte, err error) {
	for {
		first, push, err := r.one(w, nil)
		if err != nil || !push {
			return first, err
		}
	}
}

// Next reads one whole reply into dst.
func (r Reader) Next(dst []byte) ([]byte, error) {
	for {
		at := len(dst)
		_, push, err := r.one(nil, &dst)
		if err != nil || !push {
			return dst, err
		}
		dst = dst[:at]
	}
}

func (r Reader) one(w *bufio.Writer, into *[]byte) (first []byte, push bool, err error) {
	put := func(data []byte) error {
		if into != nil {
			*into = append(*into, data...)
			return nil
		}
		_, err := w.Write(data)
		return err
	}
	// How many values are still to come at the levels above.
	left := 1
	for left > 0 {
		left--
		line, err := r.R.ReadSlice('\n')
		if err != nil {
			if err == bufio.ErrBufferFull {
				err = fmt.Errorf("%w: too long a line in a reply", ErrProtocol)
			}
			return nil, false, err
		}
		if len(line) < 3 || line[len(line)-2] != '\r' {
			return nil, false, fmt.Errorf("%w: a reply's line is %q", ErrProtocol, line)
		}
		if first == nil {
			first = append([]byte(nil), line[:len(line)-2]...)
			push = first[0] == '>'
		}
		kind, text := line[0], line[1:len(line)-2]
		size := 0
		switch kind {
		case '$', '=', '!', '*', '%', '~', '>', '|':
			if size, err = number(text); err != nil {
				return nil, false, fmt.Errorf("%w: a reply's length is %q", ErrProtocol, text)
			}
		case '+', '-', ':', '_', ',', '#', '(':
		default:
			return nil, false, fmt.Errorf("%w: a reply begins with %q", ErrProtocol, kind)
		}
		if err := put(line); err != nil {
			return nil, false, err
		}
		switch kind {
		case '$', '=', '!':
			if size < 0 {
				continue
			}
			for n := size + 2; n > 0; {
				if r.R.Buffered() == 0 {
					if _, err := r.R.Peek(1); err != nil {
						return nil, false, unexpected(err)
					}
				}
				chunk, _ := r.R.Peek(min(n, r.R.Buffered()))
				if err := put(chunk); err != nil {
					return nil, false, err
				}
				n -= len(chunk)
				_, _ = r.R.Discard(len(chunk))
			}
		case '*', '~', '>':
			left += max(size, 0)
		case '%':
			left += 2 * max(size, 0)
		case '|':
			// An attribute goes before the value it speaks of.
			left += 2*max(size, 0) + 1
		}
	}
	return first, push, nil
}

// Value is a reply read whole, as control connections want it.
type Value struct {
	Kind  byte
	Text  string
	Int   int64
	Null  bool
	Items []Value
}

// Err is the error the reply is, or nil.
func (v Value) Err() error {
	if v.Kind == '-' || v.Kind == '!' {
		return errors.New(v.Text)
	}
	return nil
}

// Parse reads one reply into a value.
func Parse(r *bufio.Reader) (Value, error) {
	line, err := readLine(r)
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, fmt.Errorf("%w: an empty line", ErrProtocol)
	}
	v := Value{Kind: line[0], Text: string(line[1:])}
	switch v.Kind {
	case '+', '-', ',', '(', '#':
	case '_':
		v.Null = true
	case ':':
		v.Int, err = strconv.ParseInt(v.Text, 10, 64)
		return v, err
	case '$', '=', '!':
		size, err := strconv.Atoi(v.Text)
		if err != nil {
			return Value{}, ErrProtocol
		}
		if size < 0 {
			return Value{Kind: v.Kind, Null: true}, nil
		}
		data, err := appendN(r, nil, size+2)
		if err != nil {
			return Value{}, unexpected(err)
		}
		v.Text = string(data[:size])
	case '*', '~', '>', '%':
		count, err := strconv.Atoi(v.Text)
		if err != nil {
			return Value{}, ErrProtocol
		}
		if count < 0 {
			return Value{Kind: v.Kind, Null: true}, nil
		}
		if v.Kind == '%' {
			count *= 2
		}
		v.Text = ""
		v.Items = make([]Value, 0, min(count, 4096))
		for range count {
			item, err := Parse(r)
			if err != nil {
				return Value{}, unexpected(err)
			}
			v.Items = append(v.Items, item)
		}
	default:
		return Value{}, fmt.Errorf("%w: a reply begins with %q", ErrProtocol, v.Kind)
	}
	return v, nil
}

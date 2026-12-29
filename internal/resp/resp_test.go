package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestCommandsAreReadWholeHoweverTheyArrive(t *testing.T) {
	big := strings.Repeat("x", 100_000)
	var wire []byte
	wire = Encode(wire, []byte("SET"), []byte("k"), []byte(big))
	wire = append(wire, "\r\nPING hello\r\n"...)
	wire = Encode(wire, []byte("GET"), []byte("a\r\nb"))
	for _, read := range []io.Reader{bytes.NewReader(wire), iotest.OneByteReader(bytes.NewReader(wire))} {
		r := bufio.NewReaderSize(read, 64)
		var c Command
		want := [][]string{{"SET", "k", big}, {"PING", "hello"}, {"GET", "a\r\nb"}}
		for _, words := range want {
			if err := ReadCommand(r, &c); err != nil {
				t.Fatal(err)
			}
			if len(c.Args) != len(words) {
				t.Fatalf("%d words, want %d", len(c.Args), len(words))
			}
			for i, word := range words {
				if string(c.Args[i]) != word {
					t.Fatalf("word %d is %.20q, want %.20q", i, c.Args[i], word)
				}
			}
			again := Encode(nil, c.Args...)
			if !bytes.Equal(again, c.Raw) {
				t.Fatalf("what is passed on, %.40q, is not what came", c.Raw)
			}
		}
		if err := ReadCommand(r, &c); err != io.EOF {
			t.Fatalf("after the last: %v", err)
		}
	}
}

func TestWhatIsNoCommandIsRefused(t *testing.T) {
	for _, wire := range []string{"*1\r\n:1\r\n", "*1\r\n$-5\r\n", "*99999999\r\n", "*1\r\n$x\r\n", "*1\r\n$4\r\nPI"} {
		var c Command
		err := ReadCommand(bufio.NewReader(strings.NewReader(wire)), &c)
		if !errors.Is(err, ErrProtocol) && !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%q: %v", wire, err)
		}
	}
}

func TestRepliesPassThroughAsTheyAre(t *testing.T) {
	replies := []string{
		"+OK\r\n", "-MOVED 1 a:1\r\n", ":12\r\n", "$-1\r\n", "$5\r\nab\r\nc\r\n", "*-1\r\n", "*0\r\n",
		"*3\r\n$1\r\na\r\n*2\r\n:1\r\n+b\r\n$-1\r\n", "%2\r\n+a\r\n:1\r\n+b\r\n*1\r\n#t\r\n", "_\r\n", ",3.5\r\n",
		"|1\r\n+ttl\r\n:3\r\n$1\r\nv\r\n", "~2\r\n:1\r\n:2\r\n", "=6\r\ntxt:ab\r\n",
	}
	push := ">2\r\n+invalidate\r\n*1\r\n$1\r\nk\r\n"
	all := strings.Join(replies, push)
	for _, read := range []io.Reader{strings.NewReader(all), iotest.OneByteReader(strings.NewReader(all))} {
		r := Reader{bufio.NewReaderSize(read, 64)}
		var out bytes.Buffer
		w := bufio.NewWriter(&out)
		for i, reply := range replies {
			first, err := r.Copy(w)
			if err != nil {
				t.Fatalf("reply %d, %q: %v", i, reply, err)
			}
			if line, _, _ := strings.Cut(reply, "\r\n"); string(first) != line {
				t.Fatalf("reply %d begins with %q, want %q", i, first, line)
			}
		}
		_ = w.Flush()
		if out.String() != all {
			t.Fatalf("passed on %q\nwant %q", out.String(), all)
		}
	}
	r := Reader{bufio.NewReader(strings.NewReader(push + "+OK\r\n"))}
	if got, err := r.Next(nil); err != nil || string(got) != "+OK\r\n" {
		t.Fatalf("a push was taken for a reply: %q %v", got, err)
	}
}

func FuzzCopyIsParse(f *testing.F) {
	f.Add([]byte("*2\r\n$1\r\na\r\n:1\r\n"))
	f.Add([]byte("%1\r\n+a\r\n$-1\r\n"))
	f.Fuzz(func(t *testing.T, wire []byte) {
		var out bytes.Buffer
		w := bufio.NewWriter(&out)
		_, err := Reader{bufio.NewReader(bytes.NewReader(wire))}.Copy(w)
		_ = w.Flush()
		if err == nil && !bytes.HasPrefix(wire, out.Bytes()) {
			t.Fatalf("%q came out as %q", wire, out.Bytes())
		}
	})
}

func BenchmarkReadCommand(b *testing.B) {
	wire := bytes.Repeat(Encode(nil, []byte("SET"), []byte("key:000000001234"), bytes.Repeat([]byte("v"), 100)), 1000)
	r := bufio.NewReaderSize(nil, 64<<10)
	var c Command
	b.SetBytes(int64(len(wire)) / 1000)
	for i := 0; b.Loop(); i++ {
		if i%1000 == 0 {
			r.Reset(bytes.NewReader(wire))
		}
		if err := ReadCommand(r, &c); err != nil {
			b.Fatal(err)
		}
	}
}

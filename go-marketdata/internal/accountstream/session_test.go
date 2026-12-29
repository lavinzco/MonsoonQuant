package accountstream

import (
	"bytes"
	"io"
	"os"
	"testing"
)

func TestGoRustCapture(t *testing.T) {
	session, err := os.ReadFile("testdata/session.txt")
	if err != nil {
		t.Fatal(err)
	}
	gold, err := os.ReadFile("testdata/batch.txt")
	if err != nil {
		t.Fatal(err)
	}
	for _, epoch := range []uint64{1, 2} {
		var out bytes.Buffer
		if err := Session(bytes.NewReader(bytes.Repeat(session, 2)), &out, epoch); err != nil {
			t.Fatal(err)
		}
		want := bytes.ReplaceAll(gold, []byte("\r\n"), []byte("\n"))
		if epoch == 2 {
			want = bytes.Replace(want, []byte(`"epoch":1`), []byte(`"epoch":2`), 1)
		}
		if !bytes.Equal(out.Bytes(), append(want, bytes.Replace(want, []byte(`"seq":1`), []byte(`"seq":2`), 1)...)) {
			t.Fatal("capture mismatch")
		}
	}
}

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }
func TestBrokenSource(t *testing.T) {
	session, err := os.ReadFile("testdata/session.txt")
	if err != nil {
		t.Fatal(err)
	}
	for _, data := range [][]byte{nil, session[:bytes.IndexByte(session, '\n')], bytes.Replace(session, []byte("ondo"), []byte("arcus"), 1), bytes.Repeat([]byte("1"), maxBatch+1)} {
		var out bytes.Buffer
		if Session(bytes.NewReader(data), &out, 1) == nil || out.Len() != 0 {
			t.Fatal("partial capture escaped")
		}
	}
	if Session(bytes.NewReader(session), shortWriter{}, 1) != io.ErrShortWrite {
		t.Fatal("short write")
	}
}

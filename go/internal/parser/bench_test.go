package parser

import (
	"context"
	"io"
	"strings"
	"testing"
)

func BenchmarkParser(b *testing.B) {
	data := schema + "\n" + strings.Repeat(good+"\n", 256)
	for i := 0; i < b.N; i++ {
		r, err := New(strings.NewReader(data), 0, nil)
		if err != nil {
			b.Fatal(err)
		}
		for {
			_, err = r.Next(context.Background())
			if err == io.EOF {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}

package idgen_test

import (
	"fmt"
	"os"
	"path/filepath"

	idgen "distributed-id-generator"
)

func Example() {
	// A fake clock makes the example deterministic; production code passes
	// idgen.SystemClock().
	clock := idgen.NewFakeClockAtOffset(1000)
	registry := idgen.NewMemoryRegistry(clock)

	dir, err := os.MkdirTemp("", "idgen-example-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	gen, err := idgen.New(idgen.Options{
		Clock:     clock,
		Registry:  registry,
		StatePath: filepath.Join(dir, "state.bin"),
	})
	if err != nil {
		panic(err)
	}
	defer gen.Close()

	id, err := gen.Next()
	if err != nil {
		panic(err)
	}
	offset, node, seq := id.Decode()
	fmt.Printf("id=%s offset=%d node=%d seq=%d\n", id.String(), offset, node, seq)

	parsed, err := idgen.ParseID(id.String())
	if err != nil {
		panic(err)
	}
	fmt.Printf("parsed=%d equal=%v\n", parsed.Int64(), parsed == id)

	// Output:
	// id=4194304000 offset=1000 node=0 seq=0
	// parsed=4194304000 equal=true
}

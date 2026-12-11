package skynetcluster

import (
	"fmt"
	"strings"
	"testing"

	"github.com/fanyh/meshion/meshion"
)

var skynetBenchBytes []byte
var skynetBenchValues []any

func skynetBenchFixtures() map[string]Args {
	out := map[string]Args{
		"Small":     {"echo", "hello", int64(42), true},
		"Blob1MiB":  {"echo", strings.Repeat("x", 1<<20)},
		"Bytes1MiB": {"echo", []byte(strings.Repeat("x", 1<<20))},
	}
	for _, n := range []int{128, 8192} {
		arrays, maps := make([]any, n), make([]any, n)
		for i := 0; i < n; i++ {
			id, name, level, score, online := int64(100000+i), fmt.Sprintf("player-%06d", i), int64(1+i%100), 1234.5+float64(i), i%3 != 0
			arrays[i] = []any{id, name, level, score, online}
			maps[i] = map[string]any{"ID": id, "Name": name, "Level": level, "Score": score, "Online": online}
		}
		out[fmt.Sprintf("Array%d", n)] = Args{"sync", arrays}
		out[fmt.Sprintf("Map%d", n)] = Args{"sync", maps}
	}
	return out
}

func BenchmarkSkynetCodec(b *testing.B) {
	for name, args := range skynetBenchFixtures() {
		b.Run(name, func(b *testing.B) {
			data, err := packSkynet(args...)
			if err != nil {
				b.Fatal(err)
			}
			for _, operation := range []string{"Encode", "Decode", "RoundTrip"} {
				b.Run(operation, func(b *testing.B) {
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						switch operation {
						case "Encode":
							skynetBenchBytes, err = packSkynet(args...)
						case "Decode":
							skynetBenchValues, err = unpackSkynet(data)
						case "RoundTrip":
							skynetBenchBytes, err = packSkynet(args...)
							if err == nil {
								skynetBenchValues, err = unpackSkynet(skynetBenchBytes)
							}
						}
						if err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(len(data)), "encoded_B")
				})
			}
		})
	}
}

func BenchmarkSkynetRequest(b *testing.B) {
	for _, name := range []string{"Small", "Blob1MiB", "Bytes1MiB"} {
		args := skynetBenchFixtures()[name]
		b.Run(name, func(b *testing.B) {
			r := Request{Target: meshion.Handle(123), Session: 1, Msg: args}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var err error
				skynetBenchBytes, err = Protocol.EncodeRequest(r)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(skynetBenchBytes)), "encoded_B")
		})
	}
}
